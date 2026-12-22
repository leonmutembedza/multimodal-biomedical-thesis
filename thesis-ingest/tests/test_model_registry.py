import csv

import pytest

from thesis_ingest import ml


@pytest.fixture
def version(tmp_path, monkeypatch):
    monkeypatch.setattr(ml, "ROOT", tmp_path)
    monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)
    monkeypatch.setattr(ml.get_settings(), "ml_task_image", "thesis-ml-cpu")
    rid = "1" * 32
    folder = ml._run_path(rid)
    (folder / "output").mkdir(parents=True)
    (folder / "output/model.joblib").write_bytes(b"fixture")
    cfg = {
        "runtime": "cpu",
        "dataset": "test",
        "version": "v3",
        "features": ["x"],
        "target": "y",
        "algorithm": "forest",
    }
    ml._write(
        folder / "run.json",
        {
            "id": rid,
            "config": cfg,
            "status": "succeeded",
            "artifacts": ["model.joblib"],
            "metrics": {},
        },
    )

    def register():
        model = ml.handle("POST", "models", {"run_id": rid, "name": "Test"})
        for state in ("candidate", "approved"):
            status(model, state)
        return model

    return register


def status(model, state):
    return ml.handle("POST", f"models/{model['id']}/status", {"status": state})


def test_rollback_and_stop(version, monkeypatch):
    first, second = version(), version()
    assert [first["version"], second["version"]] == [1, 2]
    endpoint = f"deployments/{first['id']}/predict"

    def execute(rid):
        folder = ml._run_path(rid)
        assert (
            next(iter(csv.DictReader((folder / "input/data.csv").open())))["x"] == "2.0"
        )
        (folder / "output/predictions.csv").write_text("prediction\n1\n")
        ml._set_status(folder, "succeeded")

    monkeypatch.setattr(ml, "_execute", execute)
    for model in (second, first):
        status(model, "deployed")
        response = ml.handle("POST", endpoint, {"rows": [{"x": 2}]})
        assert response["version"] == model["version"]
        assert response["predictions"] == [{"prediction": "1"}]
    with pytest.raises(ValueError):
        ml.handle("POST", endpoint, {"csv": "x\nnan"})
    assert status(first, "stopped")["service"]["errors"] == 1
    with pytest.raises(ValueError, match="stopped"):
        ml.handle("POST", endpoint, {"rows": [{"x": 2}]})
    status(first, "archived")
    assert status(first, "unarchive")["status"] == "approved"


def test_preview_and_input_validation(version, monkeypatch):
    model = version()
    path = f"models/{model['id']}/predict"
    monkeypatch.setattr(ml, "_execute", lambda _: None)
    for bad in ["x\ninf", "wrong\n1", "x,x\n1,2"]:
        with pytest.raises(ValueError):
            ml.handle("POST", path, {"csv": bad})
    run = ml.handle("POST", path, {"csv": "x\n1\n2", "features": ["wrong"]})
    assert run["config"]["features"] == ["x"]
    folder = ml._run_path(run["id"])
    (folder / "output/predictions.csv").write_text("prediction\n" + "1\n" * 123)
    preview = ml.handle("GET", f"runs/{run['id']}/predictions")
    assert preview["total"] == 123 and len(preview["predictions"]) == 100
