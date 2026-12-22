"""Run one release step on a dedicated, mutually authenticated Docker host."""

import hashlib
import json
import os
import re
import subprocess
import sys
import uuid
from pathlib import Path
from tempfile import TemporaryDirectory

from thesis_ingest.storage.local import restore_output_acl

from . import runtime


def _mount(source: Path, target: str, *, writable=False) -> list[str]:
    path = source.absolute()
    if path.resolve(strict=True) != path or any(c in str(path) for c in ',"\r\n'):
        raise ValueError("Unsafe task mount")
    mode = "" if writable else ",readonly"
    return [
        "--mount",
        f"type=bind,src={path},dst={target},bind-recursive=disabled{mode}",
    ]


def _secrets(project: str, step: str) -> list[str]:
    if "PIPELINE_SECRETS_DIR" not in os.environ:
        return []
    root = Path(os.environ["PIPELINE_SECRETS_DIR"])
    if not root.is_absolute() or not root.is_dir():
        raise ValueError("Invalid secrets directory")
    folder = root / project / step
    if not folder.exists():
        return []
    mount = _mount(folder, "/run/secrets")
    if any(p.is_symlink() or not p.is_file() for p in folder.iterdir()):
        raise ValueError("Expected regular secret files")
    return mount


def _launch(mounts: list[str], payload: dict) -> None:
    image = os.getenv("PIPELINE_TASK_IMAGE", "")
    host = os.getenv("DOCKER_HOST", "")
    certs = Path(os.getenv("DOCKER_CERT_PATH", ""))
    if not re.fullmatch(r"[a-z0-9][a-z0-9.:_/-]*@sha256:[a-f0-9]{64}", image):
        raise ValueError("Set PIPELINE_TASK_IMAGE to a pinned image digest")
    if (
        not re.fullmatch(r"tcp://[A-Za-z0-9.-]+:[0-9]+", host)
        or os.getenv("DOCKER_TLS_VERIFY") != "1"
        or not certs.is_absolute()
        or not all((certs / f).is_file() for f in ("ca.pem", "cert.pem", "key.pem"))
    ):
        raise ValueError("A remote Docker host with mutual TLS is required")
    uid = os.geteuid()
    if not uid:
        raise PermissionError("The project launcher must run as non-root")
    env = {
        "PATH": os.environ["PATH"],
        "DOCKER_HOST": host,
        "DOCKER_TLS_VERIFY": "1",
        "DOCKER_CERT_PATH": str(certs),
    }
    name = "pipeline-" + uuid.uuid4().hex
    command = [
        "docker",
        "run",
        "--rm",
        "-i",
        "--name",
        name,
        "--pull=never",
        "--user",
        f"{uid}:{os.getegid()}",
        "--network=none",
        "--read-only",
        "--cap-drop=ALL",
        "--security-opt=no-new-privileges",
        "--log-driver=none",
        "--cpus=2",
        "--memory=4g",
        "--memory-swap=4g",
        "--pids-limit=256",
        "--ulimit",
        "nofile=1024:1024",
        "--ulimit",
        "core=0:0",
        "--tmpfs",
        "/tmp:rw,nosuid,nodev,size=1g,mode=1777",
        *mounts,
        image,
    ]
    options = {"env": env, "stdout": subprocess.DEVNULL, "stderr": subprocess.DEVNULL}
    try:
        subprocess.run(
            command,
            input=json.dumps(payload).encode(),
            timeout=900,
            check=True,
            **options,
        )
    except (subprocess.SubprocessError, OSError):
        subprocess.run(["docker", "rm", "-f", name], check=False, timeout=30, **options)
        raise RuntimeError("Isolated project task failed or timed out") from None


def _worker() -> None:
    request = json.load(sys.stdin)
    try:
        runtime.execute(Path("/release"), **request)
    except runtime.QualityError:
        # The runtime has already persisted the quarantine record.
        pass


def _check_tree(path: Path) -> None:
    if path.is_symlink():
        raise ValueError("Unexpected symlink")
    if path.is_dir():
        for child in path.iterdir():
            _check_tree(child)
    elif not path.is_file() or path.stat().st_nlink != 1:
        raise ValueError("Expected an ordinary file")


def _publish(stage: Path, destination: Path, lineage: dict) -> None:
    # Treat worker metadata as untrusted. Only promote one artifact and rebuild lineage.
    _check_tree(stage)
    relative = (
        Path("projects")
        / lineage["project_id"]
        / destination.parent.name
        / lineage["step_id"]
    )
    folder = stage / relative
    record = folder / "artifact.json"
    if record.stat().st_size > 1024 * 1024:
        raise ValueError("Oversized task metadata")
    report = json.loads(record.read_text())
    metrics = report["metrics"]
    rejected = bool(metrics["failures"])
    section = "quarantine" if rejected else "data"
    name = runtime._component(Path(report["uri"]).name)
    if Path(report["uri"]) != Path("/output") / relative / section / name:
        raise ValueError("Invalid worker artifact path")
    path = folder / section / name
    checksum, size = runtime._fingerprint(path)
    if checksum != report["sha256"] or size != metrics["bytes"]:
        raise ValueError("Invalid worker artifact checksum or size")
    result = {
        **lineage,
        "uri": str(destination / section / name),
        "metrics": metrics,
        "sha256": checksum,
        "quarantined": rejected,
    }
    with TemporaryDirectory(dir=destination.parent) as temp:
        clean = Path(temp)
        (clean / section).mkdir()
        path.rename(clean / section / name)
        (clean / "artifact.json").write_text(json.dumps(result, allow_nan=False))
        restore_output_acl(clean)
        try:
            clean.rename(destination)
        except OSError:
            if not (destination / "artifact.json").is_file():
                raise


def execute(
    directory: Path,
    manifest: dict,
    step_id: str,
    run_id: str,
    inputs: list[dict],
    roots: dict[str, str],
    spark_master: str | None = None,
) -> dict:
    project = runtime._component(manifest["id"])
    steps = {runtime._component(s["id"]): s for s in manifest["steps"]}
    spec = steps[step_id]
    if spec.get("compute_profile") == "spark_cluster" or (
        spark_master and not re.fullmatch(r"local(?:\[(?:\*|[12])\])?", spark_master)
    ):
        raise ValueError("Shared tasks require local Spark")

    run_key = hashlib.sha256(run_id.encode()).hexdigest()

    def location(step):
        root = Path(roots[steps[step]["layer"]]).resolve()
        path = root / "projects" / project / run_key / step
        if path.resolve() != path:
            raise ValueError("Unsafe project path")
        return path

    destination = location(step_id)
    mounts = _mount(directory, "/release")
    if any(p.is_symlink() or not p.is_file() for p in directory.iterdir()):
        raise ValueError("Expected a flat release")
    parents, mapped = [], []
    for dep, item in zip(spec.get("depends_on", []), inputs, strict=True):
        path = Path(item["uri"])
        if (
            path.parent != location(dep) / "data"
            or item.get("quarantined")
            or item.get("step_id", dep) != dep
        ):
            raise ValueError("Invalid project dependency")
        if not re.fullmatch(r"[a-z][a-z0-9_]{0,47}", dep):
            raise ValueError("Invalid dependency name")
        target = f"/inputs/{dep}/{path.name}"
        mounts += _mount(path, target)
        runtime._verify(item)
        parents.append({"step_id": dep, "uri": str(path), "sha256": item["sha256"]})
        mapped.append({**item, "uri": target})
    layer = spec["layer"]
    lineage = {
        "project_id": project,
        "version": manifest["version"],
        "digest": manifest.get("digest"),
        "step_id": step_id,
        "run_id": run_id,
        "layer": layer,
        "inputs": parents,
        "sample": manifest.get("sample", False),
    }
    if not destination.exists():
        destination.parent.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(dir=destination.parent) as temp:
            stage = Path(temp)
            mounts += _secrets(project, step_id)
            mounts += _mount(stage, "/output", writable=True)
            _launch(
                mounts,
                {
                    "manifest": manifest,
                    "step_id": step_id,
                    "run_id": run_id,
                    "inputs": mapped,
                    "roots": {layer: "/output"},
                    "spark_master": "local[2]",
                },
            )
            _publish(stage, destination, lineage)
    result = json.loads((destination / "artifact.json").read_text())
    if any(result[key] != value for key, value in lineage.items()):
        raise ValueError("Existing artifact has different lineage")
    runtime._verify(result)
    if result["quarantined"]:
        raise runtime.QualityError(result)
    return result


if __name__ == "__main__":
    _worker()
