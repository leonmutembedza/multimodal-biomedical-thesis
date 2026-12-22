import hashlib
import json
from unittest.mock import Mock

import pytest

from thesis_ingest import dashboard_api, projects
from thesis_ingest.projects.api import dispatch

FILES = {"pipeline.yaml": "id: demo", "ingestion.py": "def unfinished("}
RELEASE = {"id": "demo", "version": "1.0", "digest": "a" * 64}
OTHER = {**RELEASE, "id": "other", "digest": "b" * 64}
HEADERS = {"Authorization": "Bearer example"}
ADMIN = {"Authorization": "Bearer admin"}


@pytest.fixture
def registry(monkeypatch):
    monkeypatch.delenv("PIPELINE_SHARED", raising=False)
    monkeypatch.setenv("DASHBOARD_API_HOST", "127.0.0.1")
    registry = Mock()
    registry.projects.return_value = registry.releases.return_value = [RELEASE, OTHER]
    registry.read.return_value = FILES
    monkeypatch.setattr(projects, "registry", registry, raising=False)
    return registry


@pytest.fixture
def shared(tmp_path, monkeypatch):
    grants = tmp_path / "grants.json"
    token = hashlib.sha256(b"example").hexdigest()
    grants.write_text(
        json.dumps(
            {
                token: {"projects": ["demo"], "role": "editor"},
                hashlib.sha256(b"admin").hexdigest(): {
                    "projects": ["demo"],
                    "role": "admin",
                },
            }
        )
    )
    monkeypatch.setenv("PIPELINE_AUTH_FILE", str(grants))
    monkeypatch.setenv("PIPELINE_SHARED", "1")
    monkeypatch.setenv("DASHBOARD_API_HOST", "0.0.0.0")


def test_scoped_reads(registry, shared, monkeypatch):
    catalog = Mock()
    catalog.history.return_value = [{"status": "ok"}]
    monkeypatch.setattr(projects, "catalog", catalog, raising=False)
    assert dispatch("GET", "/api/projects", None, HEADERS) == {"projects": [RELEASE]}
    assert dispatch("GET", "/api/projects/demo", None, HEADERS) == {
        "files": FILES,
        "history": [{"status": "ok"}],
        "releases": [RELEASE],
    }
    catalog.history.assert_called_once_with("demo")


@pytest.mark.parametrize("action", ["save", "validate", "publish"])
def test_file_actions(registry, shared, action):
    operation = getattr(registry, action)
    operation.return_value = RELEASE
    assert dispatch("POST", f"/api/projects/{action}", {"files": FILES}, HEADERS) == {
        "manifest": RELEASE
    }
    operation.assert_called_once_with(FILES)
    if action == "save":
        registry.validate.assert_not_called()


def test_shared_denials_precede_storage(registry, shared):
    with pytest.raises(PermissionError):
        dispatch("GET", "/api/projects", None, {})
    with pytest.raises(PermissionError):
        dispatch("GET", "/api/projects/other", None, HEADERS)
    for action in ("save", "validate", "publish"):
        body = {"id": "demo", "files": {"pipeline.yaml": "id: other"}}
        with pytest.raises(PermissionError):
            dispatch("POST", f"/api/projects/{action}", body, HEADERS)
    for action in ("run", "rollback"):
        with pytest.raises(PermissionError):
            dispatch("POST", f"/api/projects/{action}", OTHER, HEADERS)
    with pytest.raises(PermissionError):
        dispatch("POST", "/api/projects/test", {"files": FILES}, HEADERS)
    assert not registry.mock_calls


def test_sample_requires_loopback(registry, monkeypatch):
    runner = Mock()
    runner.test_project.return_value = {"rows": 2}
    monkeypatch.setattr(projects, "runner", runner, raising=False)
    registry.validate.return_value = RELEASE
    assert dispatch("POST", "/api/projects/test", {"files": FILES}, {}) == {
        "manifest": RELEASE,
        "result": {"rows": 2},
    }
    monkeypatch.setenv("DASHBOARD_API_HOST", "0.0.0.0")
    with pytest.raises(PermissionError):
        dispatch("POST", "/api/projects/test", {"files": FILES}, {})
    runner.test_project.assert_called_once_with(FILES)


def test_release_actions(registry, shared, monkeypatch):
    registry.rollback.return_value = RELEASE
    with pytest.raises(PermissionError):
        dispatch("POST", "/api/projects/rollback", RELEASE, HEADERS)
    assert dispatch("POST", "/api/projects/rollback", RELEASE, ADMIN) == {
        "manifest": RELEASE
    }
    registry.rollback.assert_called_once_with("demo", RELEASE["digest"])
    registry.releases.return_value = [{**RELEASE, "builtin": True}, OTHER]
    for action in ("save", "publish", "rollback"):
        with pytest.raises(PermissionError):
            dispatch(
                "POST", f"/api/projects/{action}", {**RELEASE, "files": FILES}, ADMIN
            )
    airflow = Mock()
    airflow.dag_id.return_value = "demo/release"
    monkeypatch.setattr(projects, "airflow", airflow, raising=False)
    request = Mock(return_value={"dag_run_id": "manual"})
    monkeypatch.setattr(dashboard_api, "_airflow_json_request", request)
    monkeypatch.setattr(
        dashboard_api, "airflow_api_v2_url", lambda: "http://host/api/v2"
    )
    with pytest.raises(ValueError):
        dispatch(
            "POST", "/api/projects/run", {**RELEASE, "digest": OTHER["digest"]}, HEADERS
        )
    assert dispatch("POST", "/api/projects/run", RELEASE, HEADERS) == {
        "dag_run_id": "manual"
    }
    airflow.dag_id.assert_called_once_with({**RELEASE, "builtin": True})
    request.assert_called_once_with(
        "http://host/api/v2/dags/demo%2Frelease/dagRuns",
        b'{"logical_date":null}',
        "POST",
    )


@pytest.mark.parametrize("value", ["../demo", "a" * 49, "Demo", "bad/id"])
def test_invalid_project_id(registry, value):
    with pytest.raises(ValueError):
        dispatch("GET", f"/api/projects/{value}", None, {})
    assert not registry.mock_calls


@pytest.mark.parametrize(
    "body",
    [
        None,
        {"files": []},
        {"files": {"pipeline.yaml": "id: ["}},
        {"files": {"pipeline.yaml": "id: demo", "bad.py": None}},
    ],
)
def test_invalid_drafts_never_reach_storage(registry, body):
    with pytest.raises(ValueError):
        dispatch("POST", "/api/projects/save", body, {})
    assert not registry.mock_calls


def test_shared_draft_round_trip_with_registry(shared, tmp_path, monkeypatch):
    from thesis_ingest.projects import registry as store

    monkeypatch.setattr(store, "ROOT", tmp_path / "projects")
    saved = dispatch("POST", "/api/projects/save", {"files": FILES}, HEADERS)
    assert saved["manifest"]["id"] == "demo"
    assert store.read("demo") == FILES
    assert (
        dispatch("GET", "/api/projects", None, HEADERS)["projects"][0]["id"] == "demo"
    )
