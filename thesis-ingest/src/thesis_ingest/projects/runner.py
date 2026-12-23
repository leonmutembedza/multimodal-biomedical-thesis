"""Execution bridge between Airflow, project runtimes and catalog attempts."""

import hashlib
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from . import registry, runtime


def _master(step):
    if step["runtime"] == "python":
        return None
    if step.get("compute_profile") != "spark_cluster":
        return "local[2]"
    from thesis_ingest.config import get_settings
    from thesis_ingest.processing.distributed import validate_spark_master

    master = validate_spark_master(get_settings().spark_master)
    if not master.startswith("spark://"):
        raise ValueError("spark_cluster requires a configured remote SPARK_MASTER")
    return master


def run_step(manifest, step_id, run_id, attempt, inputs):
    from thesis_ingest.config import get_settings
    from thesis_ingest.storage import preferred_root

    from . import builtins, catalog, isolation

    key = manifest["id"]
    dataset_name = manifest.get("config", {}).get("dataset_name", key)
    if not isinstance(dataset_name, str) or not dataset_name:
        raise ValueError("Published pipeline has no dataset name")
    os.environ["PIPELINE_DATASET_NAME"] = dataset_name
    digest = manifest["digest"]
    # Re-resolve the exact release, including older versions during a retry.
    release = next(
        (m for m in registry.releases() if m["id"] == key and m["digest"] == digest),
        None,
    )
    if release is None:
        raise ValueError("No matching release for this deployment")
    step = next(s for s in release["steps"] if s["id"] == step_id)
    shared = os.getenv("PIPELINE_SHARED") == "1"
    if release.get("builtin"):
        catalog.register(release)
    catalog.record(release, step_id, run_id, attempt, inputs)
    start = time.monotonic()
    try:
        if release.get("builtin"):
            output = builtins.execute(release, step_id)
        else:
            registry.snapshot(key, digest)
            if shared and (
                not release.get("task_image")
                or release["task_image"] != os.getenv("PIPELINE_TASK_IMAGE")
            ):
                raise ValueError("Shared task image differs from the published release")
            roots = {
                layer: str(preferred_root(get_settings(), layer).resolve())
                for layer in ("bronze", "silver", "gold")
            }
            execute = isolation.execute if shared else runtime.execute
            namespace = hashlib.sha256(f"{digest}:{run_id}".encode()).hexdigest()
            output = execute(
                registry.release_dir(key, digest),
                release,
                step_id,
                namespace,
                inputs,
                roots,
                _master(step),
            )
        output["metrics"]["duration_s"] = time.monotonic() - start
        output["metrics"]["runtime"] = step["runtime"]
    except Exception as exc:
        failed = exc.artifact if isinstance(exc, runtime.QualityError) else None
        catalog.record(
            release,
            step_id,
            run_id,
            attempt,
            inputs,
            output=failed,
            error=type(exc).__name__
            if shared
            else str(exc)[:1500] or type(exc).__name__,
        )
        raise
    catalog.record(release, step_id, run_id, attempt, inputs, output=output)
    return output


def test_project(files):
    """Run trusted code in a fresh process with temporary storage and a timeout."""
    if os.getenv("PIPELINE_SHARED") == "1":
        raise PermissionError("Shared projects require isolated execution")
    manifest = registry.validate(files)
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp)
        for name, source in files.items():
            (folder / name).write_bytes(source.encode())
        try:
            proc = subprocess.run(
                [sys.executable, "-m", __name__, tmp],
                input=json.dumps(manifest),
                text=True,
                capture_output=True,
                timeout=120,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise ValueError("Sample timed out after 120 seconds") from exc
        if proc.returncode:
            raise ValueError(proc.stderr[-1500:] or "Sample failed")
        return json.loads((folder / "result.json").read_text())


def _sample(folder, manifest):
    roots = {key: str(folder / key) for key in ("bronze", "silver", "gold")}
    results = {}
    for step in manifest["steps"]:
        inputs = [results[d] for d in step["depends_on"]]
        results[step["id"]] = runtime.execute(
            folder,
            dict(manifest, sample=True),
            step["id"],
            "sample",
            inputs,
            roots,
            "local[2]",
        )
    (folder / "result.json").write_text(
        json.dumps(
            {
                k: {"sha256": v["sha256"], "metrics": v["metrics"]}
                for k, v in results.items()
            }
        )
    )


if __name__ == "__main__":
    _sample(Path(sys.argv[1]), json.load(sys.stdin))
