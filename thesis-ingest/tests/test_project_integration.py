import io
import json
import os
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import pytest

from thesis_ingest import dashboard_api
from thesis_ingest.config import PROJECT_ROOT
from thesis_ingest.projects import registry, runner


@pytest.mark.integration
def test_postgres_mixed_pipeline(example, tmp_path, monkeypatch):
    """Opt in with a dedicated disposable catalog. Never use the application DSN."""
    dsn = os.getenv("PROJECT_TEST_DSN")
    if not dsn:
        pytest.skip("Set PROJECT_TEST_DSN to an empty test database")
    pytest.importorskip("pyspark")
    from thesis_ingest.catalog.migrate import migrate
    from thesis_ingest.config import get_settings
    from thesis_ingest.projects import catalog

    migrate(dsn)
    monkeypatch.setattr(get_settings(), "catalog_dsn", dsn)
    monkeypatch.setattr(
        "thesis_ingest.storage.preferred_root", lambda settings, layer: tmp_path / layer
    )
    example["tasks.py"] = (
        example["tasks.py"]
        .replace('@task(layer="silver"', '@task(runtime="pyspark", layer="silver"')
        .replace(
            'pa.table({"value": values})',
            'ctx.spark.read.csv(source.uri, header=True, inferSchema=True).selectExpr("2 * value AS value")',
        )
    )
    release = registry.publish(example)
    run_id = str(uuid4())
    inputs = []
    for step in release["steps"]:
        output = runner.run_step(release, step["id"], run_id, 1, inputs)
        inputs = [output]
    assert Path(output["uri"]).read_text() == "mean\n7.0\n"
    history = [row for row in catalog.history(release["id"]) if row["run_id"] == run_id]
    assert history[1]["metrics"]["runtime"] == "pyspark"
    assert history[0]["inputs"][0]["sha256"] == history[1]["output"]["sha256"]


@pytest.fixture
def example(monkeypatch, tmp_path):
    monkeypatch.delenv("PIPELINE_SHARED", raising=False)
    monkeypatch.setattr(registry, "ROOT", tmp_path / "registry")
    return {
        p.name: p.read_text()
        for p in (PROJECT_ROOT / "pipelines/examples/synthetic_ecg").iterdir()
        if p.is_file()
    }


def test_python_graph_sample(example):
    assert runner.test_project(example)["scale"]["metrics"]["rows"] == 2
    example["tasks.py"] = (
        "raise RuntimeError('unexpected import')\n" + example["tasks.py"]
    )
    assert [s["id"] for s in registry.validate(example)["steps"]] == [
        "ingest",
        "scale",
        "summarize",
    ]


def test_publish_pin_retry_rollback(example, tmp_path, monkeypatch):
    from thesis_ingest.projects import catalog

    monkeypatch.setattr(catalog, "register", lambda m: None)
    events = []
    monkeypatch.setattr(catalog, "record", lambda *a, **kw: events.append(kw))
    monkeypatch.setattr(
        "thesis_ingest.storage.preferred_root", lambda settings, layer: tmp_path / layer
    )
    first = registry.publish(example)
    example["tasks.py"] += "\n# second release"
    with pytest.raises(ValueError, match="Increment"):
        registry.publish(example)
    example["pipeline.yaml"] = example["pipeline.yaml"].replace("1.0", "2.0")
    registry.publish(example)
    inputs = []
    for step in first["steps"]:
        result = runner.run_step(first, step["id"], "same", 1, inputs)
        retry = runner.run_step(first, step["id"], "same", 2, inputs)
        assert result["sha256"] == retry["sha256"]
        inputs = [result]
    assert Path(result["uri"]).read_text() == "mean\n7.0\n"
    assert len(events) == 12
    registry.rollback(first["id"], first["digest"])
    assert registry.validate(registry.read(first["id"])) == first
    folder = registry.release_dir(first["id"], first["digest"])
    (folder / "tasks.py").write_text("pass")
    with pytest.raises(ValueError, match="digest"):
        runner.run_step(first, "ingest", "other", 1, [])


@pytest.mark.parametrize("bad", ["../p.py", "a/b.py", ".env", "__init__.txt"])
def test_bad_files(example, bad):
    with pytest.raises(ValueError):
        registry.validate({**example, bad: "pass"})


def test_yaml_cycle(example):
    example["pipeline.yaml"] += (
        "\nsteps:\n  - {id: test, depends_on: [test], layer: gold, entrypoint: 'tasks:ingest'}"
    )
    with pytest.raises(ValueError, match="cycle"):
        registry.validate(example)


def test_http_boundary(example, monkeypatch):
    handler = dashboard_api.Handler.__new__(dashboard_api.Handler)
    handler.path = "/api/projects/validate"
    data = json.dumps({"files": example}).encode()
    handler.headers = {
        "Content-Length": str(len(data)),
        "Content-Type": "application/json",
    }
    handler.rfile = io.BytesIO(data)
    with (
        patch.object(handler, "_send") as send,
        patch.object(dashboard_api.workbook, "api_is_loopback", return_value=True),
    ):
        handler.do_POST()
        assert send.call_args.args[0] == 200
        handler.headers["X-Dashboard-Peer"] = "192.168.1.3"
        handler.do_POST()
        assert send.call_args.args[0] == 403
        monkeypatch.setenv("PIPELINE_SHARED", "1")
        handler.path = "/api/workbook/dags"
        for method in (handler.do_GET, handler.do_POST, handler.do_PUT):
            method()
            assert send.call_args.args[0] == 403


def test_reference_packages(example):
    from thesis_ingest.projects import builtins
    from thesis_ingest.sources.registry import names

    assert {m["id"] for m in registry.releases()} == set(names())
    with (
        patch(
            "thesis_ingest.services.ingestion.ingest_source",
            return_value={"run_id": "test", "status": "succeeded"},
        ) as ingest,
        patch("thesis_ingest.services.processing.process_silver") as silver,
        patch(
            "thesis_ingest.services.processing.process_gold",
            return_value={"run_id": "test"},
        ) as gold,
    ):
        silver.return_value.status = "succeeded"
        silver.return_value.promoted = True
        for manifest in registry.releases():
            for step in manifest["steps"]:
                assert builtins.execute(manifest, step["id"])["layer"] == step["layer"]
            ingest.assert_called_with(manifest["id"])
            silver.assert_called_with(manifest["id"], "v3")
            gold.assert_called_with(manifest["id"], "v3")


def test_reject_unimplemented_step():
    files = {
        "pipeline.yaml": """id: unfinished
version: "1.0"
steps:
  - id: ingest
    entrypoint: source:run
    layer: bronze
""",
        "source.py": "def run(ctx):\n    pass\n",
    }
    with pytest.raises(ValueError, match="implement source:run"):
        registry.validate(files)
