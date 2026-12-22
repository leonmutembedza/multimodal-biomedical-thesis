"""Synchronous, explicitly authorized GCP training."""
import json
import os
import re
import subprocess
import time
from collections.abc import Callable
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

# Run the same standalone worker on the Dataproc driver and Vertex replica.
_LAUNCHER = """
import json, os, subprocess, sys, tempfile
from pathlib import Path
from google.cloud import storage

bucket = storage.Client().bucket(sys.argv[1])
prefix = sys.argv[2]
with tempfile.TemporaryDirectory() as tmp:
    src, dst = Path(tmp)/"input", Path(tmp)/"output"
    src.mkdir()
    dst.mkdir()
    for name in ("config.json", "data.csv"):
        bucket.blob(prefix+"/input/"+name).download_to_filename(str(src/name))
    os.environ.update(ML_INPUT_DIR=str(src), ML_OUTPUT_DIR=str(dst))
    subprocess.run([sys.executable, "/app/worker.py"], check=True)
    names = []
    for path in dst.rglob("*"):
        if path.is_file() and not path.is_symlink() and path.resolve().is_relative_to(dst):
            name = path.relative_to(dst).as_posix()
            bucket.blob(prefix+"/output/"+name).upload_from_filename(str(path))
            names.append(name)
    bucket.blob(prefix+"/manifest.json").upload_from_string(json.dumps(names))
"""


def _required(key: str) -> str:
    value = os.getenv(key, "").strip()
    if not value:
        raise ValueError(f"Missing {key}")
    return value


def _gcloud(*args: str, timeout: int = 600) -> str:
    result = subprocess.run(["gcloud", "--quiet", *args], capture_output=True,
                            text=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError(f"gcloud failed: {result.stderr[-2000:]}")
    return result.stdout.strip()


def _vertex(job, image, account, flags, bucket, prefix, tmp, log):
    spec = tmp / "job.json"
    spec.write_text(json.dumps({
        "serviceAccount": account,
        "scheduling": {"timeout": "3600s"},
        "workerPoolSpecs": [{
            "machineSpec": {"machineType": "n1-standard-4"},
            "replicaCount": 1,
            "containerSpec": {"imageUri": image, "command": ["python", "-c", _LAUNCHER],
                              "args": [bucket, prefix]},
        }],
    }))
    name = _gcloud("ai", "custom-jobs", "create", *flags, f"--display-name={job}",
                   f"--config={spec}", "--format=value(name)")
    if not name:
        raise RuntimeError(f"No Vertex job ID returned for {job}")
    log(name)
    deadline = time.monotonic() + 7200
    while time.monotonic() < deadline:
        info = json.loads(_gcloud("ai", "custom-jobs", "describe", name, *flags, "--format=json"))
        state = info["state"]
        if state == "JOB_STATE_SUCCEEDED":
            return
        if state not in {"JOB_STATE_QUEUED", "JOB_STATE_PENDING", "JOB_STATE_RUNNING",
                         "JOB_STATE_UPDATING"}:
            raise RuntimeError(f"{name}: {state} {info.get('error', '')}")
        time.sleep(15)
    raise TimeoutError(f"Check Vertex job {name}, it may still be running")


def submit(runtime: str, run_dir: Path, config: dict, log: Callable[[str], None]) -> None:
    if config.get("confirm_cloud") is not True or os.getenv("ML_ALLOW_CLOUD") != "1":
        raise PermissionError("Requires confirm_cloud=true and ML_ALLOW_CLOUD=1")
    if runtime not in {"dataproc", "vertex"}:
        raise ValueError("Unsupported cloud runtime")
    project = _required("ML_GCP_PROJECT")
    region = _required("ML_GCP_REGION")
    account = _required("ML_GCP_SERVICE_ACCOUNT")
    bucket = _required("ML_GCS_BUCKET")
    image = _required(f"ML_{runtime.upper()}_IMAGE")
    if not re.fullmatch(r"[a-z0-9][a-z0-9._-]+[a-z0-9]", bucket):
        raise ValueError("ML_GCS_BUCKET must be a bucket name")
    src, dst = run_dir / "input", run_dir / "output"
    files = [src / "config.json", src / "data.csv"]
    if src.is_symlink() or any(p.is_symlink() or not p.is_file() for p in files):
        raise ValueError("Expected regular config.json and data.csv")
    if dst.is_symlink() or (dst.exists() and any(dst.iterdir())):
        raise ValueError("Expected empty output directory")
    job = "ml-" + uuid4().hex
    prefix = "runs/" + job
    uri = f"gs://{bucket}/{prefix}"
    flags = [f"--project={project}", f"--region={region}"]
    log(f"Staging {runtime} job {job} at {uri}")
    with TemporaryDirectory(dir=run_dir) as work:
        tmp = Path(work)
        for path in files:
            _gcloud("storage", "cp", str(path.resolve()), f"{uri}/input/{path.name}")
        if runtime == "dataproc":
            script = tmp / "launch.py"
            script.write_text(_LAUNCHER)
            _gcloud("storage", "cp", str(script.resolve()), uri + "/launch.py")
            _gcloud("dataproc", "batches", "submit", "pyspark", uri + "/launch.py",
                    *flags, f"--batch={job}", f"--container-image={image}",
                    f"--service-account={account}", "--ttl=1h", "--", bucket, prefix, timeout=7200)
        else:
            _vertex(job, image, account, flags, bucket, prefix, tmp, log)
        names = json.loads(_gcloud("storage", "cat", uri + "/manifest.json"))
        if not isinstance(names, list) or "result.json" not in names:
            raise RuntimeError("Missing worker result.json")
        output = tmp / "output"
        for name in names:
            if not isinstance(name, str) or not re.fullmatch(r"[\w.-]+(?:/[\w.-]+)*", name) or set(name.split("/")) & {".", ".."}:
                raise ValueError("Invalid worker artifact path")
            target = output / name
            target.parent.mkdir(parents=True, exist_ok=True)
            _gcloud("storage", "cp", f"{uri}/output/{name}", str(target.resolve()))
        if not isinstance(json.loads((output / "result.json").read_text()), dict):
            raise ValueError("Invalid worker result")
        output.replace(dst)
