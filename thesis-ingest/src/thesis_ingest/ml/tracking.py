"""MLflow REST integration for a server with proxied artifact storage."""
import json
import os
import time
from pathlib import Path
from urllib.parse import quote

import httpx

_API = "api/2.0/mlflow/"


def _client():
    token = os.getenv("MLFLOW_TRACKING_TOKEN")
    return httpx.Client(base_url=os.environ["MLFLOW_TRACKING_URI"].rstrip("/") + "/",
                        headers={"Authorization": f"Bearer {token}"} if token else {},
                        timeout=120)


def _post(client, endpoint, **payload):
    response = client.post(_API + endpoint, json=payload)
    response.raise_for_status()
    return response.json()


def _now():
    return time.time_ns() // 1_000_000


def track(run_dir: Path, run: dict) -> str:
    config = run["config"]
    with _client() as client:
        start = _now() - int(run.get("duration_s", 0) * 1000)
        info = _post(client, "runs/create", experiment_id=os.getenv("MLFLOW_EXPERIMENT_ID", "0"),
                     start_time=start, run_name=config["name"],
                     tags=[{"key": "thesis.run_id", "value": run["id"]}])["run"]["info"]
        rid = info["run_id"]
        try:
            params = {k: config[k] for k in ("dataset", "version", "features", "target",
                                               "algorithm", "runtime", "seed") if k in config}
            params.update({f"params.{k}": v for k, v in config.get("params", {}).items()})
            now = _now()
            _post(client, "runs/log-batch", run_id=rid,
                  params=[{"key": k, "value": v if isinstance(v, str) else json.dumps(v)}
                          for k, v in params.items()],
                  metrics=[{"key": k, "value": v, "timestamp": now, "step": 0}
                           for k, v in run["metrics"].items()])
            output = run_dir / "output"
            uri = info["artifact_uri"]
            for path in output.rglob("*"):
                if not path.is_file():
                    continue
                if output.is_symlink() or path.is_symlink() or not path.resolve().is_relative_to(output.resolve()):
                    raise ValueError("Unsafe artifact path")
                if not uri.startswith("mlflow-artifacts:/"):
                    raise ValueError("MLflow must serve proxied artifacts")
                key = uri.removeprefix("mlflow-artifacts:/") + "/" + path.relative_to(output).as_posix()
                with path.open("rb") as stream:
                    client.put("api/2.0/mlflow-artifacts/artifacts/" + quote(key),
                               content=stream, headers={"Content-Length": str(path.stat().st_size),
                                                        "Content-Type": "application/octet-stream"}).raise_for_status()
        except Exception as exc:
            try:
                _post(client, "runs/update", run_id=rid, status="FAILED", end_time=_now())
            except httpx.HTTPError as error:
                exc.add_note(str(error))
            raise
        status = "FAILED" if run["status"].lower() in {"failed", "error"} else "FINISHED"
        _post(client, "runs/update", run_id=rid, status=status, end_time=_now())
        return rid


def register(model: dict, run: dict) -> None:
    name, rid = model["name"], run["mlflow_id"]
    with _client() as client:
        response = client.get(_API + "runs/get", params={"run_id": rid})
        response.raise_for_status()
        info = response.json()["run"]["info"]
        if info["status"] != "FINISHED":
            raise ValueError("Only finished runs can be registered")
        response = client.get(_API + "artifacts/list", params={"run_id": rid})
        response.raise_for_status()
        if not any(f["path"] == "model.joblib" and not f.get("is_dir")
                   for f in response.json().get("files", [])):
            raise ValueError("Missing model.joblib")
        response = client.post(_API + "registered-models/create", json={"name": name})
        if response.is_error and (response.status_code not in (400, 409) or
                                  response.json().get("error_code") != "RESOURCE_ALREADY_EXISTS"):
            response.raise_for_status()
        _post(client, "model-versions/create", name=name, run_id=rid,
              source=info["artifact_uri"].rstrip("/") + "/model.joblib",
              description=model.get("description") or "")
