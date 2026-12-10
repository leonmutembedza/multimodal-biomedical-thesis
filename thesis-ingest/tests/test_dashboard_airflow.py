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
