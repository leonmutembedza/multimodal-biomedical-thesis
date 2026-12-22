"""Local experiment tracking, isolated training and model registry."""

import base64
import hashlib
import json
import math
import os
import re
import shutil
import subprocess
import threading
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

from thesis_ingest.config import PROJECT_ROOT, get_settings
from thesis_ingest.ml import data
from thesis_ingest.storage import make_layer_storage

ROOT = PROJECT_ROOT / ".runtime" / "ml"
ALGORITHMS = ["logistic", "forest", "xgboost", "svm", "kmeans", "isolation", "linear", "custom"]
PARAMETER_SCHEMA = {
    "logistic": [
        {"key": "max_iter", "label": "Maximum iterations", "type": "number", "default": 1000, "min": 50, "max": 10000, "step": 50},
        {"key": "C", "label": "Regularization strength (C)", "type": "number", "default": 1.0, "min": 0.001, "max": 1000, "step": 0.1},
    ],
    "forest": [
        {"key": "task", "label": "Task", "type": "select", "default": "classification", "options": ["classification", "regression"]},
        {"key": "n_estimators", "label": "Trees", "type": "number", "default": 100, "min": 10, "max": 1000, "step": 10},
        {"key": "max_depth", "label": "Maximum depth (0 = unlimited)", "type": "number", "default": 0, "min": 0, "max": 100, "step": 1},
        {"key": "min_samples_split", "label": "Minimum samples to split", "type": "number", "default": 2, "min": 2, "max": 100, "step": 1},
        {"key": "max_features", "label": "Features per split", "type": "select", "default": "sqrt", "options": ["sqrt", "log2", "all"]},
    ],
    "xgboost": [
        {"key": "task", "label": "Task", "type": "select", "default": "classification", "options": ["classification", "regression"]},
        {"key": "n_estimators", "label": "Boosting rounds", "type": "number", "default": 100, "min": 10, "max": 1000, "step": 10},
        {"key": "max_depth", "label": "Maximum tree depth", "type": "number", "default": 6, "min": 1, "max": 20, "step": 1},
        {"key": "learning_rate", "label": "Learning rate", "type": "number", "default": 0.1, "min": 0.001, "max": 0.5, "step": 0.01},
        {"key": "subsample", "label": "Row sample fraction", "type": "number", "default": 1.0, "min": 0.1, "max": 1, "step": 0.05},
    ],
    "svm": [
        {"key": "task", "label": "Task", "type": "select", "default": "classification", "options": ["classification", "regression"]},
        {"key": "C", "label": "Regularization strength (C)", "type": "number", "default": 1.0, "min": 0.001, "max": 1000, "step": 0.1},
        {"key": "kernel", "label": "Kernel", "type": "select", "default": "rbf", "options": ["linear", "rbf", "poly"]},
    ],
    "kmeans": [
        {"key": "n_clusters", "label": "Clusters", "type": "number", "default": 2, "min": 2, "max": 50, "step": 1},
        {"key": "max_iter", "label": "Maximum iterations", "type": "number", "default": 300, "min": 50, "max": 5000, "step": 50},
        {"key": "n_init", "label": "Initializations", "type": "number", "default": 10, "min": 1, "max": 50, "step": 1},
    ],
    "isolation": [
        {"key": "contamination", "label": "Expected outlier fraction", "type": "number", "default": 0.1, "min": 0.01, "max": 0.5, "step": 0.01},
        {"key": "n_estimators", "label": "Trees", "type": "number", "default": 100, "min": 10, "max": 1000, "step": 10},
    ],
    "linear": [
        {"key": "task", "label": "Task", "type": "select", "default": "regression", "options": ["regression", "classification"]},
        {"key": "max_iter", "label": "Maximum iterations (classification)", "type": "number", "default": 1000, "min": 50, "max": 10000, "step": 50},
        {"key": "C", "label": "Regularization strength (classification)", "type": "number", "default": 1.0, "min": 0.001, "max": 1000, "step": 0.1},
        {"key": "fit_intercept", "label": "Fit intercept", "type": "select", "default": "true", "options": ["true", "false"]},
    ],
}
_lock = threading.Lock()


def _validated_params(algorithm, supplied):
    if algorithm == "custom":
        return {}
    if not isinstance(supplied, dict):
        raise ValueError("Algorithm parameters must be an object")
    fields = PARAMETER_SCHEMA[algorithm]
    allowed = {field["key"] for field in fields}
    if set(supplied) - allowed:
        raise ValueError("Unknown parameter for " + algorithm)
    result = {field["key"]: field["default"] for field in fields}
    result.update(supplied)
    for field in fields:
        key, value, kind = field["key"], result[field["key"]], field["type"]
        if kind == "number":
            integer = type(field["default"]) is int
            if (type(value) not in ((int,) if integer else (int, float))
                    or (type(value) is float and not math.isfinite(value))
                    or not field["min"] <= value <= field["max"]):
                raise ValueError(f"{field['label']} must be from {field['min']} to {field['max']}")
        elif value not in field["options"]:
            raise ValueError(f"Choose a valid {field['label'].lower()}")
    return result


def _read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def _write(path, value):
    tmp = path.with_suffix(path.suffix + ".part")
    tmp.write_text(json.dumps(value, allow_nan=False, indent=2), encoding="utf-8")
    os.replace(tmp, path)


def _package_dir(dataset, version, runtime, packages):
    package_key = ",".join(sorted(p.lower() for p in packages))
    key = hashlib.sha256(f"{dataset}:{version}:{runtime}:{package_key}".encode()).hexdigest()[:24]
    return ROOT / "packages" / key


def _install_packages(packages, dataset, version, runtime):
    if not packages:
        return []
    settings = get_settings()
    image = settings.ml_task_image_gpu if runtime == "cuda" else settings.ml_task_image
    if not image or not shutil.which("docker"):
        raise RuntimeError("Package installation needs Docker and a configured ML worker image")
    target = _package_dir(dataset, version, runtime, packages)
    marker = target / ".installed"
    if marker.is_file():
        return packages
    if target.exists():
        shutil.rmtree(target)
    target.mkdir(parents=True)
    command = ["docker", "run", "--rm", "--pull=never", "--network=bridge", "--read-only",
               "--cap-drop=ALL", "--security-opt=no-new-privileges", "--pids-limit=128",
               "--memory=2g", "--cpus=1", "--tmpfs", "/tmp:rw,nosuid,nodev,size=512m",
               "--user", f"{os.getuid()}:{os.getgid()}",
               "--mount", f"type=bind,src={target},dst=/packages",
               "--entrypoint", "python", image, "-c",
               "import subprocess,venv; venv.EnvBuilder(system_site_packages=True,with_pip=True).create('/packages/venv'); "
               "subprocess.run(['/packages/venv/bin/python','-m','pip','install','--upgrade','--disable-pip-version-check','--no-input','--no-compile',*__import__('sys').argv[1:]],check=True)",
               *packages]
    try:
        result = subprocess.run(command, check=True, timeout=300, capture_output=True, text=True)
    except subprocess.CalledProcessError as exc:
        detail = (exc.stderr or exc.stdout or "Package installer failed")[-2000:]
        raise RuntimeError(detail) from exc
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError("Package installation timed out after 5 minutes") from exc
    marker.write_text("installed\n", encoding="utf-8")
    return [p for p in packages]


def _run_path(run_id):
    if not re.fullmatch(r"[0-9a-f]{32}", run_id):
        raise ValueError("Invalid run ID")
    return ROOT / "runs" / run_id


def _safe_artifact(root, name):
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", name):
        raise ValueError("Invalid artifact name")
    base, path = (root / "output").resolve(), (root / "output" / name)
    if path.is_symlink() or not path.resolve().is_relative_to(base) or not path.is_file():
        raise FileNotFoundError("Artifact unavailable")
    return path


def _set_status(folder, status, **updates):
    with _lock:
        run = _read(folder / "run.json")
        run.update(status=status, updated_at=datetime.now(UTC).isoformat(), **updates)
        if status in {"succeeded", "failed"}:
            run["duration_s"] = round(time.time() - run["_started"], 3)
            run.pop("_started", None)
        _write(folder / "run.json", run)


def _execute(run_id):
    folder = _run_path(run_id)
    run = _read(folder / "run.json")
    log_path = folder / "run.log"
    try:
        _set_status(folder, "running")
        config = run["config"]
        if config["runtime"] in {"dataproc", "vertex"}:
            from thesis_ingest.ml.cloud import submit
            with log_path.open("a", encoding="utf-8") as log:
                submit(config["runtime"], folder, config, lambda line: log.write(line + "\n"))
        else:
            gpu = config["runtime"] == "cuda"
            settings = get_settings()
            image = settings.ml_task_image_gpu if gpu else settings.ml_task_image
            if not image or not shutil.which("docker"):
                variable = "ML_TASK_IMAGE_GPU" if gpu else "ML_TASK_IMAGE"
                target = "gpu" if gpu else "worker"
                raise RuntimeError(f"Local training needs Docker and {variable}. Build Dockerfile.ml --target {target} and configure {variable}.")
            command = ["docker", "run", "--rm", "--pull=never", "--network=none", "--read-only",
                       "--cap-drop=ALL", "--security-opt=no-new-privileges", "--pids-limit=256",
                       "--memory=4g", "--cpus=2", "--tmpfs", "/tmp:rw,nosuid,nodev,size=512m",
                       "--user", f"{os.getuid()}:{os.getgid()}",
                       "-e", "ML_INPUT_DIR=/input", "-e", "ML_OUTPUT_DIR=/output",
                       "--mount", f"type=bind,src={folder / 'input'},dst=/input,readonly",
                       "--mount", f"type=bind,src={folder / 'output'},dst=/output", image]
            if config.get("packages"):
                packages_dir = _package_dir(config["dataset"], config["version"], config["runtime"], config["packages"])
                _install_packages(config["packages"], config["dataset"], config["version"], config["runtime"])
                command[-1:-1] = ["--mount", f"type=bind,src={packages_dir},dst=/packages,readonly", "--entrypoint", "/packages/venv/bin/python"]
                command.append("/app/worker.py")
            if gpu:
                if config.get("algorithm") != "custom" or not config.get("code"):
                    raise ValueError("GPU (CUDA) runs require a custom notebook cell written with PyTorch")
                command[2:2] = ["--gpus", f"device={settings.ml_cuda_device}"]
            with log_path.open("a", encoding="utf-8") as log:
                subprocess.run(command, check=True, timeout=3600, stdout=log, stderr=subprocess.STDOUT)
        result = _read(folder / "output" / "result.json")
        run = _read(folder / "run.json")
        artifacts = sorted(p.name for p in (folder / "output").iterdir() if p.is_file() and not p.is_symlink())
        run.update(metrics=result.get("metrics", {}), charts=result.get("charts", {}), resources=result.get("resources", {}), artifacts=artifacts)
        if os.getenv("MLFLOW_TRACKING_URI"):
            from thesis_ingest.ml.tracking import track
            run["mlflow_id"] = track(folder, run)
        _write(folder / "run.json", run)
        _set_status(folder, "succeeded", logs=log_path.read_text(encoding="utf-8", errors="replace")[-20000:])
    except Exception as exc:
        message = f"{type(exc).__name__}: {exc}"
        worker_error = folder / "output" / "error.txt"
        if isinstance(exc, subprocess.CalledProcessError) and worker_error.is_file():
            details = worker_error.read_text(encoding="utf-8", errors="replace").splitlines()
            if details and details[0].strip():
                message = details[0].strip()[:1000]
        with log_path.open("a", encoding="utf-8") as log:
            log.write("\n" + message + "\n")
        _set_status(folder, "failed", error=message, logs=log_path.read_text(encoding="utf-8", errors="replace")[-20000:])


def _model_path(model_id):
    if not isinstance(model_id, str) or not re.fullmatch(r"[0-9a-f]{32}", model_id):
        raise ValueError("Invalid model ID")
    folder = ROOT / "models" / model_id
    return folder, folder / "model.json"


def handle(method, path, body=None):
    body = body or {}
    if not isinstance(body, dict):
        raise ValueError("AI/ML request body must be an object")
    ROOT.mkdir(parents=True, exist_ok=True)
    bits = path.strip("/").split("/")
    if method == "GET" and bits == ["datasets"]:
        return {"datasets": data.datasets(), "runtimes": ["cpu", "cuda"], "algorithms": ALGORITHMS,
                "parameters": PARAMETER_SCHEMA}
    if method == "GET" and bits == ["explore"]:
        return data.explore(body["dataset"], body["version"])
    if method == "POST" and bits == ["packages"]:
        dataset, version, runtime = body.get("dataset"), body.get("version"), body.get("runtime", "cpu")
        packages = body.get("packages")
        if not isinstance(dataset, str) or not dataset or not isinstance(version, str) or not version:
            raise ValueError("Choose a dataset and version for notebook packages")
        if runtime not in {"cpu", "cuda"}:
            raise ValueError("Choose CPU or GPU (CUDA) for package installation")
        if not isinstance(packages, list) or not 1 <= len(packages) <= 20 or any(
                not isinstance(p, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,99}", p) for p in packages):
            raise ValueError("Enter between 1 and 20 package names")
        if len({p.lower() for p in packages}) != len(packages):
            raise ValueError("Each package can only be added once")
        _install_packages(packages, dataset, version, runtime)
        return {"installed": packages}
    if method == "POST" and bits == ["packages", "remove"]:
        dataset, version, runtime = body.get("dataset"), body.get("version"), body.get("runtime", "cpu")
        packages, removed = body.get("packages"), body.get("remove")
        if not isinstance(dataset, str) or not dataset or not isinstance(version, str) or not version:
            raise ValueError("Choose a dataset and version for notebook packages")
        if runtime not in {"cpu", "cuda"} or not isinstance(packages, list) or not isinstance(removed, str):
            raise ValueError("Invalid package removal request")
        if any(not isinstance(p, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,99}", p) for p in packages):
            raise ValueError("Invalid notebook package list")
        old_set = [*packages, removed]
        if len(old_set) > 20 or len({p.lower() for p in old_set}) != len(old_set):
            raise ValueError("Invalid notebook package list")
        old_dir = _package_dir(dataset, version, runtime, old_set)
        if old_dir.is_dir():
            shutil.rmtree(old_dir)
        _install_packages(packages, dataset, version, runtime)
        return {"removed": removed, "installed": packages}
    if method == "GET" and bits == ["labels"]:
        from thesis_ingest.ml.labeling import list_view
        return list_view(ROOT, body["dataset"], body["version"], body.get("target", ""),
                         body.get("offset", 0), body.get("limit", 50), body.get("q", ""))
    if method == "POST" and bits == ["labels", "schemes"]:
        from thesis_ingest.ml.labeling import create_scheme
        return create_scheme(ROOT, body.get("dataset", ""), body.get("version", ""),
                             body.get("name"), body.get("values"))
    if method == "POST" and bits == ["labels", "assign"]:
        from thesis_ingest.ml.labeling import assign
        return assign(ROOT, body.get("scheme_id"), body.get("record_id"), body.get("value"))
    if method == "GET" and bits == ["runs"]:
        runs = [_read(path) for path in (ROOT / "runs").glob("*/run.json")] if (ROOT / "runs").is_dir() else []
        # Older notebook runs predate the cell_execution flag.
        runs = [run for run in runs if run["config"].get("algorithm") != "custom"
                or (run["status"] == "succeeded" and "model.joblib" in run.get("artifacts", []))]
        return {"runs": sorted(runs, key=lambda x: x["created_at"], reverse=True)}
    if method == "POST" and bits == ["runs"]:
        config = dict(body)
        if not all(isinstance(config.get(key), str) and config[key].strip() for key in ("name", "dataset", "version", "algorithm", "runtime")):
            raise ValueError("Name, dataset, version, algorithm and runtime are required")
        if config["algorithm"] not in ALGORITHMS or config["runtime"] not in {"cpu", "cuda"}:
            raise ValueError("Unsupported algorithm or runtime")
        config["cell_execution"] = config["algorithm"] == "custom" and isinstance(config.get("code"), str)
        if config["runtime"] == "cuda" and (config["algorithm"] != "custom" or not config.get("code")):
            raise ValueError("GPU (CUDA) runs require a custom notebook cell written with PyTorch")
        uploaded = config.pop("files", [])
        if not isinstance(uploaded, list) or len(uploaded) > 20:
            raise ValueError("Attach at most 20 notebook files")
        if uploaded and config["algorithm"] != "custom":
            raise ValueError("Notebook files can only be attached to a custom algorithm")
        decoded_files = []
        total_bytes = 0
        for item in uploaded:
            if not isinstance(item, dict) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,120}", item.get("name", "")) or item["name"] in {".", ".."}:
                raise ValueError("Notebook file names may contain only letters, numbers, dots, underscores, and hyphens")
            if not isinstance(item.get("content"), str):
                raise ValueError("Notebook file content must be base64 text")
            try:
                content = base64.b64decode(item["content"], validate=True)
            except ValueError as exc:
                raise ValueError("Invalid notebook file content") from exc
            total_bytes += len(content)
            if total_bytes > 1_200_000:
                raise ValueError("Notebook attachments must total 1.2 MB or less")
            decoded_files.append((item["name"], content))
        config["workspace_files"] = [name for name, _ in decoded_files]
        package_specs = config.pop("packages", [])
        if not isinstance(package_specs, list) or len(package_specs) > 20 or any(
                not isinstance(spec, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,99}", spec)
                for spec in package_specs):
            raise ValueError("Add at most 20 packages using package names only (letters, numbers, dots, underscores or hyphens)")
        if package_specs and (config["algorithm"] != "custom" or not config.get("code")):
            raise ValueError("Packages can only be installed for custom notebook cells")
        if len(set(p.lower() for p in package_specs)) != len(package_specs):
            raise ValueError("Each notebook package can only be added once")
        config["packages"] = package_specs
        config["params"] = _validated_params(config["algorithm"], config.get("params", {}))
        if config["algorithm"] != "custom":
            features = config.get("features")
            if config["algorithm"] in {"kmeans", "isolation"}:
                config["target"] = ""
            if (not isinstance(features, list) or not features or not all(isinstance(f, str) for f in features)
                    or len(set(features)) != len(features) or config.get("target") in features):
                raise ValueError("Select distinct input features excluding the target")
            if type(config.get("seed")) is not int or not 0 <= config["seed"] <= 4294967295:
                raise ValueError("Choose an integer seed from 0 to 4294967295")
        if config["algorithm"] not in {"kmeans", "isolation", "custom"}:
            target = config.get("target", "")
            if not isinstance(target, str) or not target:
                raise ValueError("Choose a target with labeled training rows, or use an unsupervised algorithm")
            counts = data.target_counts(config["dataset"], config["version"])
            if counts.get(target, {}).get("train", 0) == 0:
                raise ValueError(f"Target {target!r} has no labeled training rows for this Gold dataset. Choose another target, or use K-means / Isolation Forest.")
            task = "classification" if config["algorithm"] == "logistic" else config["params"].get("task", "classification")
            if task == "classification" and len(counts.get(target, {}).get("classes_train", [])) < 2:
                raise ValueError(f"Target {target!r} needs at least two labeled classes in the training split for classification. Add labels in Data Labeling or choose regression / an unsupervised algorithm.")
        if config["runtime"] in {"dataproc", "vertex"} and (config.get("confirm_cloud") is not True or os.getenv("ML_ALLOW_CLOUD") != "1"):
            raise ValueError("Cloud execution is disabled or was not confirmed")
        descriptor = next((d for d in data.datasets() if (d["id"], d["version"]) == (config["dataset"], config["version"])), None)
        if not descriptor:
            raise ValueError("Unknown Gold dataset version")
        folder_id, created = uuid.uuid4().hex, datetime.now(UTC).isoformat()
        folder = ROOT / "runs" / folder_id
        folder.mkdir(parents=True)
        (folder / "input").mkdir(); (folder / "output").mkdir()
        workspace = folder / "input" / "workspace"
        workspace.mkdir()
        for filename, content in decoded_files:
            (workspace / filename).write_bytes(content)
        csv_path = folder / "input" / "data.csv"
        exported = data.export(config["dataset"], config["version"], csv_path)
        if config["algorithm"] != "custom":
            splits = exported["splits"]
            problem = None
            if not set(features).issubset(exported["features"]):
                problem = "Choose input features from the current Gold dataset"
            elif not splits.get("train") or not splits.get("test"):
                problem = "Gold data needs both training and test rows"
            elif config["algorithm"] == "kmeans" and config["params"]["n_clusters"] > splits["train"]:
                problem = "Clusters cannot exceed the number of training rows"
            if problem:
                shutil.rmtree(folder)
                raise ValueError(problem)
        _write(folder / "input" / "config.json", config)
        run = {"id": folder_id, "status": "queued", "created_at": created, "updated_at": created, "config": config,
               "metrics": {}, "charts": {}, "logs": "", "duration_s": 0, "resources": {}, "artifacts": [], "_started": time.time()}
        _write(folder / "run.json", run)
        threading.Thread(target=_execute, args=(folder_id,), daemon=True).start()
        return _read(folder / "run.json")
    if method == "GET" and len(bits) == 2 and bits[0] == "runs":
        run = _read(_run_path(bits[1]) / "run.json")
        run.pop("_started", None)
        return run
    if method == "GET" and len(bits) == 4 and bits[0] == "runs" and bits[2] == "files":
        return {"file": str(_safe_artifact(_run_path(bits[1]), bits[3]))}
    if bits[0] in {"models", "deployments"} or (len(bits) == 3 and bits[0] == "runs" and bits[2] == "predictions"):
        from .registry import handle as registry
        return registry(method, bits, body)
    raise ValueError("Unknown AI/ML route")
