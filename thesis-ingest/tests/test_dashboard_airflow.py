from __future__ import annotations

import io
import json
from types import SimpleNamespace

import pytest

from thesis_ingest import dashboard_api


@pytest.mark.parametrize(
    ("configured", "expected"),
    [
        ("http://localhost:8080", "http://localhost:8080/api/v2"),
        ("http://localhost:8080/", "http://localhost:8080/api/v2"),
        ("http://localhost:8080/api/v2", "http://localhost:8080/api/v2"),
    ],
)
def test_airflow_api_base_accepts_host_or_v2_url(monkeypatch, configured, expected):
    monkeypatch.setattr(
        dashboard_api,
        "get_settings",
        lambda: SimpleNamespace(airflow_api_url=configured),
    )

    assert dashboard_api.airflow_api_v2_url() == expected


def test_trigger_posts_to_normalized_v2_endpoint(monkeypatch):
    captured = {}
    monkeypatch.setattr(
        dashboard_api,
        "get_settings",
        lambda: SimpleNamespace(airflow_api_url="http://airflow:8080"),
    )

    def fake_request(url, payload, method):
        captured.update(url=url, payload=json.loads(payload), method=method)
        return {"dag_run_id": "manual__test"}

    monkeypatch.setattr(dashboard_api, "_airflow_json_request", fake_request)

    result = dashboard_api.airflow_trigger("bidmc", "ingestion")

    assert result["dag_run_id"] == "manual__test"
    assert captured["url"] == "http://airflow:8080/api/v2/dags/thesis_ingestion/dagRuns"
    assert captured["method"] == "POST"
    assert captured["payload"]["conf"] == {
        "dataset": "bidmc",
        "pipeline": "ingestion",
        "executor": "local",
    }


def test_custom_ingestion_dag_must_be_discovered_eligible(monkeypatch):
    monkeypatch.setattr(
        dashboard_api,
        "airflow_dags",
        lambda: {"dags": [{"dag_id": "custom_ingest", "eligible": True}]},
    )
    monkeypatch.setattr(dashboard_api, "_airflow_json_request", lambda *args: {"ok": True})
    monkeypatch.setattr(dashboard_api, "get_settings", lambda: SimpleNamespace(airflow_api_url="http://airflow:8080"))

    assert dashboard_api.airflow_trigger("bidmc", dag_id="custom_ingest") == {"ok": True}
    with pytest.raises(ValueError, match="not an eligible"):
        dashboard_api.airflow_trigger("bidmc", dag_id="unknown")


def test_airflow_dags_filters_by_ingestion_tag(monkeypatch):
    monkeypatch.setattr(dashboard_api, "get_settings", lambda: SimpleNamespace(airflow_api_url="http://airflow:8080"))
    monkeypatch.setattr(dashboard_api, "_airflow_json_request", lambda *_: {"dags": [
        {"dag_id": "thesis_ingestion", "tags": []},
        {"dag_id": "custom_ingest", "description": "Custom ingestion", "tags": [{"name": "pipeline_type=ingestion"}]},
        {"dag_id": "custom_gold", "tags": [{"name": "pipeline_type=gold"}]},
    ]})

    result = dashboard_api.airflow_dags()

    assert [item["dag_id"] for item in result["dags"]] == ["thesis_ingestion", "custom_ingest"]
    assert result["dags"][1]["description"] == "Custom ingestion"


def _handler(body: bytes, endpoint: str = "/api/airflow/runs"):
    handler = dashboard_api.Handler.__new__(dashboard_api.Handler)
    handler.path = endpoint
    handler.headers = {"Content-Length": str(len(body))}
    handler.rfile = io.BytesIO(body)
    handler.response = None
    handler._send = lambda status, payload: setattr(handler, "response", (status, payload))
    return handler


def test_dashboard_reports_airflow_failure_as_bad_gateway(monkeypatch):
    def fail(*_args, **_kwargs):
        raise RuntimeError("Airflow authentication failed: invalid credentials")

    monkeypatch.setattr(dashboard_api, "airflow_trigger", fail)
    handler = _handler(b'{"dataset":"bidmc"}')

    handler.do_POST()

    assert handler.response[0] == 502
    assert "invalid credentials" in handler.response[1]["error"]


def test_dashboard_keeps_invalid_trigger_input_as_bad_request(monkeypatch):
    def fail(*_args, **_kwargs):
        raise ValueError("Unknown dataset")

    monkeypatch.setattr(dashboard_api, "airflow_trigger", fail)
    handler = _handler(b'{"dataset":"unknown"}')

    handler.do_POST()

    assert handler.response == (400, {"error": "Unknown dataset"})


def test_workbook_routes_read_save_validate_publish(monkeypatch, tmp_path):
    monkeypatch.setattr(dashboard_api.workbook, "DAGS_DIR", tmp_path)
    monkeypatch.setattr(dashboard_api.workbook, "DRAFT_DIR", tmp_path / ".drafts")
    monkeypatch.setattr(dashboard_api.workbook, "WORKBOOK_DIR", tmp_path)
    monkeypatch.setattr(dashboard_api.workbook, "api_is_loopback", lambda: True)
    monkeypatch.setattr(
        dashboard_api.workbook,
        "_load_with_airflow",
        lambda _content: {"dag_ids": ["custom_ingest"], "errors": {}},
    )
    source = "from airflow import DAG\ndag = DAG('custom_ingest', tags=['pipeline_type=ingestion'])\n"

    handler = _handler(json.dumps({"path": "custom_ingest.py", "content": source}).encode(), "/api/workbook/files")
    handler.do_POST()
    assert handler.response == (201, {"path": "custom_ingest.py", "draft": True, "published": False})

    handler = _handler(b"", "/api/workbook/files?path=custom_ingest.py")
    handler.path = "/api/workbook/files?path=custom_ingest.py"
    handler.do_GET()
    assert handler.response == (200, {"path": "custom_ingest.py", "content": source})

    handler = _handler(b'{"path":"custom_ingest.py"}', "/api/workbook/validate")
    handler.do_POST()
    assert handler.response == (200, {
        "valid": True,
        "dag_id": "custom_ingest",
        "tags": ["pipeline_type=ingestion"],
        "eligible": True,
        "airflow_loaded": True,
    })

    handler = _handler(b'{"path":"custom_ingest.py"}', "/api/workbook/publish")
    handler.do_POST()
    assert handler.response[0] == 200
    assert handler.response[1]["published"] is True
    assert (tmp_path / "custom_ingest.py").read_text() == source


def test_frontend_workbook_dag_id_routes(monkeypatch, tmp_path):
    monkeypatch.setattr(dashboard_api.workbook, "DAGS_DIR", tmp_path)
    monkeypatch.setattr(dashboard_api.workbook, "DRAFT_DIR", tmp_path / ".drafts")
    monkeypatch.setattr(dashboard_api.workbook, "WORKBOOK_DIR", tmp_path)
    monkeypatch.setattr(dashboard_api.workbook, "api_is_loopback", lambda: True)
    monkeypatch.setattr(
        dashboard_api.workbook,
        "_load_with_airflow",
        lambda _content: {"dag_ids": ["custom_ingest"], "errors": {}},
    )
    source = "from airflow import DAG\ndag = DAG('custom_ingest', description='A test DAG', tags=['pipeline_type=ingestion'])\n"

    handler = _handler(json.dumps({"dag_id": "custom_ingest", "source": source}).encode(), "/api/workbook/dags")
    handler.do_POST()
    assert handler.response == (201, {
        "dag_id": "custom_ingest", "path": "custom_ingest.py", "draft": True, "published": False,
    })

    handler = _handler(b"", "/api/workbook/dags")
    handler.do_GET()
    assert handler.response[1]["dags"] == [{
        "dag_id": "custom_ingest", "path": "custom_ingest.py", "description": "A test DAG",
        "draft": True, "published": False, "status": "draft", "size_bytes": len(source.encode()),
    }]

    handler = _handler(b"", "/api/workbook/dags/custom_ingest")
    handler.do_GET()
    assert handler.response[1]["dag_id"] == "custom_ingest"
    assert handler.response[1]["source"] == source

    updated = source.replace("A test DAG", "Updated DAG")
    handler = _handler(json.dumps({"source": updated}).encode(), "/api/workbook/dags/custom_ingest")
    handler.do_PUT()
    assert handler.response[0] == 200
    assert dashboard_api.workbook.read_dag("custom_ingest")["source"] == updated

    handler = _handler(json.dumps({"source": updated}).encode(), "/api/workbook/dags/custom_ingest/validate")
    handler.do_POST()
    assert handler.response[1]["dag_id"] == "custom_ingest"
    handler = _handler(json.dumps({"source": updated}).encode(), "/api/workbook/dags/custom_ingest/publish")
    handler.do_POST()
    assert handler.response[1]["published"] is True
    assert (tmp_path / "custom_ingest.py").read_text() == updated
    assert (tmp_path / "custom_ingest.py").stat().st_mode & 0o004
    assert not (tmp_path / ".drafts/custom_ingest.py").stat().st_mode & 0o077
    assert dashboard_api.workbook.read_dag("custom_ingest")["status"] == "published"


@pytest.mark.parametrize("name", ["../escape.py", "/tmp/escape.py", "nested/escape.py", "bad name.py", "bad.py.txt"])
def test_workbook_rejects_non_flat_or_non_python_paths(name):
    with pytest.raises(ValueError, match="flat Python filename"):
        dashboard_api.workbook.save_file(name, "x = 1")


def test_workbook_validation_requires_syntax_and_eligibility(monkeypatch, tmp_path):
    monkeypatch.setattr(dashboard_api.workbook, "DAGS_DIR", tmp_path)
    monkeypatch.setattr(dashboard_api.workbook, "DRAFT_DIR", tmp_path / ".drafts")
    monkeypatch.setattr(dashboard_api.workbook, "WORKBOOK_DIR", tmp_path)
    monkeypatch.setattr(dashboard_api.workbook, "_load_with_airflow", lambda _: pytest.fail("must reject before Airflow"))

    with pytest.raises(ValueError, match="syntax error"):
        dashboard_api.workbook.validate_file("draft.py", "def nope(:\n")
    with pytest.raises(ValueError, match="eligibility tag"):
        dashboard_api.workbook.validate_file("draft.py", "from airflow import DAG\ndag = DAG('draft', tags=[])\n")


def test_workbook_rejects_remote_bind(monkeypatch):
    monkeypatch.setenv("DASHBOARD_API_HOST", "0.0.0.0")
    assert not dashboard_api.workbook.api_is_loopback()


def test_workbook_validation_uses_airflow_scheduler_when_host_lacks_airflow(monkeypatch):
    calls = []

    def fake_run(command, **_kwargs):
        assert "test_dag" in _kwargs["input"]
        assert "sys.stdin.buffer.read()" in command[-1]
        calls.append(command)
        if len(calls) == 1:
            return SimpleNamespace(returncode=1, stderr="ModuleNotFoundError: No module named 'airflow'", stdout="")
        return SimpleNamespace(returncode=0, stderr="", stdout='{"dag_ids": ["test_dag"], "errors": {}}\n')

    monkeypatch.setattr(dashboard_api.workbook.subprocess, "run", fake_run)

    loaded = dashboard_api.workbook._load_with_airflow("from airflow import DAG\ndag = DAG('test_dag')")

    assert loaded == {"dag_ids": ["test_dag"], "errors": {}}
    assert calls[1][:6] == [
        "docker", "compose", "-f", str(dashboard_api.workbook.PROJECT_ROOT / "docker-compose.airflow.yml"),
        "exec", "-T",
    ]
    assert calls[1][6] == "airflow-scheduler"


def test_workbook_api_rejects_writes_when_non_loopback(monkeypatch):
    monkeypatch.setattr(dashboard_api.workbook, "api_is_loopback", lambda: False)
    handler = _handler(b'{"path":"x.py","content":"pass"}', "/api/workbook/files")

    handler.do_POST()

    assert handler.response[0] == 403


def test_workbook_lists_and_edits_existing_airflow_dag_file(monkeypatch, tmp_path):
    dags_dir = tmp_path / "dags"
    dags_dir.mkdir()
    source_path = dags_dir / "multimodal_biomedical_pipeline.py"
    source = "from airflow import DAG\n\ndef build():\n    return DAG('thesis_ingestion')\n"
    source_path.write_text(source)
    monkeypatch.setattr(dashboard_api.workbook, "DAGS_DIR", dags_dir)
    monkeypatch.setattr(dashboard_api.workbook, "WORKBOOK_DIR", dags_dir / "workbook")
    monkeypatch.setattr(dashboard_api.workbook, "DRAFT_DIR", tmp_path / "drafts")
    monkeypatch.setattr(
        dashboard_api.workbook,
        "_load_with_airflow",
        lambda _content: {"dag_ids": ["thesis_ingestion", "thesis_silver", "thesis_gold"], "errors": {}},
    )

    listed = dashboard_api.workbook.files()
    assert listed[0]["dag_id"] == "multimodal_biomedical_pipeline"
    assert listed[0]["status"] == "published"
    assert dashboard_api.workbook.read_dag("multimodal_biomedical_pipeline")["source"] == source

    changed = source + "# edit\n"
    dashboard_api.workbook.update_dag("multimodal_biomedical_pipeline", changed)
    assert source_path.read_text() == source
    assert dashboard_api.workbook.read_dag("multimodal_biomedical_pipeline")["source"] == changed
    result = dashboard_api.workbook.publish_file("multimodal_biomedical_pipeline.py")
    assert result["dag_ids"] == ["thesis_ingestion", "thesis_silver", "thesis_gold"]
    assert source_path.read_text() == changed
