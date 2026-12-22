"""Local versioned registry and on-demand CPU inference."""

import csv
import io
import math
import os
import shutil
import threading
import time
import uuid
from collections import Counter
from datetime import UTC, datetime

from thesis_ingest import ml

_lock = threading.RLock()
_capacity = threading.BoundedSemaphore(2)


def _deployment(family):
    return ml.ROOT / "deployments" / (family + ".json")


def _models():
    models = sorted(
        (ml._read(p) for p in (ml.ROOT / "models").glob("*/model.json")),
        key=lambda m: (m["created_at"], m["id"]),
    )
    families = {}
    for model in models:
        group = families.setdefault(model["name"].casefold(), [])
        group.append(model)
        family = group[0]["id"]
        path = _deployment(family)
        service = ml._read(path) if path.exists() else {}
        model.update(version=len(group), family=family, service=service)
        # Legacy deployments were status labels only.
        if model["status"] == "deployed":
            model["status"] = "approved"
        if service.get("active") == model["id"] and model["status"] == "approved":
            model["status"] = "deployed"
    return models


def _find(models, mid):
    ml._model_path(mid)
    for model in models:
        if model["id"] == mid:
            return model
    raise FileNotFoundError("Model not found")


def _register(body):
    run = ml._read(ml._run_path(body.get("run_id", "")) / "run.json")
    if run["status"] != "succeeded" or "model.joblib" not in run["artifacts"]:
        raise ValueError("Register a completed run with model.joblib")
    name = body.get("name")
    if not isinstance(name, str) or not 1 <= len(name.strip()) <= 120:
        raise ValueError("Model name is required")
    name = name.strip()
    mid = uuid.uuid4().hex
    folder, path = ml._model_path(mid)
    folder.mkdir(parents=True)
    for file in ("model.joblib", "target-encoder.joblib"):
        if file in run["artifacts"]:
            shutil.copyfile(
                ml._safe_artifact(ml._run_path(run["id"]), file), folder / file
            )
    with _lock:
        version = 1 + sum(m["name"].casefold() == name.casefold() for m in _models())
        model = {
            "id": mid,
            "name": name,
            "version": version,
            "run_id": run["id"],
            "status": "experimental",
            "description": body.get("description", ""),
            "created_at": datetime.now(UTC).isoformat(),
            "config": run["config"],
            "metrics": run["metrics"],
        }
        ml._write(path, model)
    if os.getenv("MLFLOW_TRACKING_URI") and run.get("mlflow_id"):
        from .tracking import register

        register(model, run)
    return model


def _status(model, status):
    allowed = {
        "experimental": ("candidate", "archived"),
        "candidate": ("approved", "archived"),
        "approved": ("deployed", "archived"),
        "deployed": ("stopped", "deployed", "archived"),
        "archived": ("unarchive",),
    }
    previous = model["status"]
    if status not in allowed[previous]:
        raise ValueError("Invalid model status transition")
    folder, path = ml._model_path(model["id"])
    service = model.pop("service")
    deployment = _deployment(model.pop("family"))
    if status == "deployed" or previous == "deployed":
        if status == "deployed":
            if model["config"]["runtime"] != "cpu" or not model["config"]["features"]:
                raise ValueError(
                    "Deployment requires a CPU model with declared features"
                )
            if (
                not (folder / "model.joblib").is_file()
                or not ml.get_settings().ml_task_image
            ):
                raise ValueError(
                    "Missing model artifact or CPU worker image configuration"
                )
        deployment.parent.mkdir(exist_ok=True)
        service.update(
            active=model["id"] if status == "deployed" else None,
            last_version=model["id"],
            updated=datetime.now(UTC).isoformat(),
        )
        ml._write(deployment, service)
    if status == "archived":
        model["archived_from"] = "approved" if previous == "deployed" else previous
    if status == "unarchive":
        status = model.pop("archived_from", "experimental")
    model["status"] = "approved" if status in ("deployed", "stopped") else status
    ml._write(path, model)
    return _find(_models(), model["id"])


def _rows(body, features):
    rows = body.get("rows")
    if "csv" in body:
        if rows is not None or not isinstance(body["csv"], str):
            raise ValueError("Provide CSV or rows")
        reader = csv.DictReader(io.StringIO(body["csv"].lstrip("\ufeff")))
        if not reader.fieldnames or len(set(reader.fieldnames)) != len(
            reader.fieldnames
        ):
            raise ValueError("Provide a CSV header with unique feature names")
        rows = list(reader)
    if not isinstance(rows, list) or not 1 <= len(rows) <= 1000:
        raise ValueError("Provide 1 to 1000 rows")
    for i, row in enumerate(rows, 1):
        if not isinstance(row, dict) or set(row) != set(features):
            raise ValueError(f"Row {i} must contain exactly the model input features")
        for key in features:
            try:
                if isinstance(row[key], bool) or not math.isfinite(float(row[key])):
                    raise ValueError
                row[key] = float(row[key])
            except (TypeError, ValueError, OverflowError):
                raise ValueError(f"Row {i} needs a finite number for {key}") from None
    return rows


def _preview(run_id, limit=100):
    path = ml._safe_artifact(ml._run_path(run_id), "predictions.csv")
    with path.open(encoding="utf-8", newline="") as stream:
        rows = []
        total = 0
        for total, row in enumerate(csv.DictReader(stream), 1):
            if total <= limit:
                rows.append(row)
    return {"predictions": rows, "total": total, "run_id": run_id}


def _snapshot(model):
    return ml._run_path(model["run_id"]) / "input" / "data.csv"


def _lineage(model):
    from thesis_ingest.catalog.db import connect
    from thesis_ingest.catalog.repository import CatalogRepository
    from thesis_ingest.core.hashing import sha256

    path = _snapshot(model)
    splits = Counter()
    records, test = set(), set()
    with path.open(encoding="utf-8", newline="") as stream:
        for row in csv.DictReader(stream):
            records.add(row["source_record_id"])
            splits[row["split"]] += 1
            if row["split"] == "test":
                test.add(row["source_record_id"])
    config = model["config"]
    counts = None
    if not config["dataset"].startswith("project:"):
        with connect() as conn:
            inputs = CatalogRepository(conn).gold_split_inputs(
                config["dataset"], config["version"]
            )
        counts = {
            "bronze": len(
                {r for r, _, digest, _, _ in inputs if digest and r in records}
            ),
            "silver": len({r for r, *_ in inputs if r in records}),
            "gold": len(
                {r for r, _, _, _, pk in inputs if pk is not None and r in records}
            ),
        }
    return {
        "splits": splits,
        "records": len(records),
        "test": sorted(test),
        "counts": counts,
        "sha256": sha256(path),
    }


def _predict(model, body, serving):
    if model["status"] == "archived" or model["config"]["runtime"] != "cpu":
        raise ValueError("Choose a non-archived CPU model")
    config = dict(
        model["config"],
        model_id=model["id"],
        action="predict",
        algorithm="custom",
        name=model["name"] + " prediction",
    )
    if any(body.get(k, config[k]) != config[k] for k in ("dataset", "version")):
        raise ValueError("Select the original dataset version")
    record = body.get("record_id", "")
    if not isinstance(record, str) or len(record) > 1024:
        raise ValueError("Enter a record ID")
    features = config["features"]
    rows = _rows(body, features) if serving or "rows" in body or "csv" in body else None
    if rows and record:
        raise ValueError("Choose a record or supply feature rows")
    config["record_id"] = record
    run_id = uuid.uuid4().hex
    folder = ml._run_path(run_id)
    src = folder / "input"
    src.mkdir(parents=True)
    (folder / "output").mkdir()
    try:
        if rows:
            config["target"] = ""
            with (src / "data.csv").open("w", newline="") as stream:
                writer = csv.writer(stream)
                writer.writerow(["source_record_id", "split", *features])
                for i, row in enumerate(rows, 1):
                    writer.writerow([i, "test", *(row[k] for k in features)])
        else:
            if _snapshot(model).exists():
                shutil.copyfile(_snapshot(model), src / "data.csv")
            else:
                ml.data.export(config["dataset"], config["version"], src / "data.csv")
        directory, _ = ml._model_path(model["id"])
        for file in ("model.joblib", "target-encoder.joblib"):
            if file == "model.joblib" or (directory / file).exists():
                shutil.copyfile(directory / file, src / file)
        ml._write(src / "config.json", config)
        now = datetime.now(UTC).isoformat()
        run = {
            "id": run_id,
            "status": "queued",
            "created_at": now,
            "updated_at": now,
            "config": config,
            "metrics": {},
            "charts": {},
            "logs": "",
            "duration_s": 0,
            "resources": {},
            "artifacts": [],
            "_started": time.time(),
        }
        ml._write(folder / "run.json", run)
    except Exception:
        shutil.rmtree(folder)
        raise
    if not serving:
        threading.Thread(target=ml._execute, args=(run_id,), daemon=True).start()
        return run
    ml._execute(run_id)
    result = ml._read(folder / "run.json")
    if result["status"] != "succeeded":
        raise RuntimeError(result.get("error", "Prediction failed"))
    return dict(_preview(run_id, 1000), version=model["version"], model_id=model["id"])


def handle(method, bits, body):
    if (
        method == "GET"
        and len(bits) == 3
        and bits[0] == "models"
        and bits[2] == "lineage"
    ):
        return _lineage(ml._read(ml._model_path(bits[1])[1]))
    if method == "GET" and bits[0] == "runs":
        return _preview(bits[1])
    if bits == ["models"] and method == "POST":
        return _register(body)
    with _lock:
        models = _models()
        if bits == ["models"] and method == "GET":
            return {"models": models[::-1]}
        if method != "POST" or len(bits) != 3:
            raise ValueError("Unknown registry route")
        model = _find(models, bits[1])
        if bits[0] == "models" and bits[2] == "status":
            return _status(model, body.get("status"))
        if bits[2] != "predict":
            raise ValueError("Unknown model action")
        serving = bits[0] == "deployments"
        if serving:
            if model["family"] != bits[1] or not model["service"].get("active"):
                raise ValueError("Deployment is stopped")
            model = _find(models, model["service"]["active"])
    if not serving:
        return _predict(model, body, False)
    if not _capacity.acquire(blocking=False):
        raise RuntimeError("Inference busy. Retry shortly.")
    start = time.monotonic()
    failed = True
    try:
        result = _predict(model, body, True)
        failed = False
        return result
    finally:
        _capacity.release()
        with _lock:
            path = _deployment(model["family"])
            service = ml._read(path)
            service["requests"] = service.get("requests", 0) + 1
            service["errors"] = service.get("errors", 0) + int(failed)
            service["seconds"] = service.get("seconds", 0) + time.monotonic() - start
            ml._write(path, service)
