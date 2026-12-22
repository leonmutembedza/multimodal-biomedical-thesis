import os
from contextlib import nullcontext
from types import SimpleNamespace
from uuid import uuid4

import psycopg
import pytest

from thesis_ingest.catalog.migrate import migrate
from thesis_ingest.projects import catalog


@pytest.mark.parametrize("dsn", ["", "sqlite:///:memory:"])
def test_requires_postgres(monkeypatch, dsn):
    monkeypatch.setattr(
        catalog, "get_settings", lambda: SimpleNamespace(catalog_dsn=dsn)
    )
    with pytest.raises(ValueError, match="PostgreSQL"):
        catalog.history("example")


@pytest.fixture
def database(monkeypatch):
    dsn = os.getenv("TEST_CATALOG_DSN")
    if not dsn:
        pytest.skip("TEST_CATALOG_DSN is not set")
    migrate(dsn)
    with psycopg.connect(dsn) as conn, conn.transaction(force_rollback=True):
        monkeypatch.setattr(catalog, "_connect", lambda: nullcontext(conn))
        yield conn


@pytest.fixture
def manifest():
    return {
        "id": f"test_{uuid4().hex}",
        "digest": "a" * 64,
        "version": "1.0",
        "schedule": None,
        "steps": [
            {
                "id": "ingest",
                "layer": "bronze",
                "runtime": "python",
                "entrypoint": "ingestion:run",
                "depends_on": [],
                "quality": [],
            },
            {
                "id": "clean",
                "layer": "silver",
                "runtime": "pyspark",
                "entrypoint": "clean:run",
                "depends_on": ["ingest"],
                "quality": [],
            },
        ],
    }


@pytest.mark.integration
def test_attempt_history_lineage_and_quality(database, manifest):
    project = manifest["id"]
    catalog.register(manifest)
    catalog.register(manifest)
    source = {"uri": "/raw.csv", "sha256": "b" * 64, "metrics": {}}
    cleaned = {"uri": "/clean", "sha256": "c" * 64, "metrics": {"rows": 12}}
    catalog.record(manifest, "ingest", "run", 1, [], source)
    catalog.record(manifest, "clean", "run", 1, [source])
    assert catalog.history(project)[0]["status"] == "running"
    catalog.record(manifest, "clean", "run", 1, [source], error="failed quality check")
    for _ in range(2):
        catalog.record(manifest, "clean", "run", 2, [source], cleaned)
    success, failure, ingest = catalog.history(project)
    assert success["status"] == "succeeded"
    assert success["inputs"] == [ingest["output"]] == [source]
    assert success["output"] == cleaned
    assert failure["status"] == "failed"
    assert failure["error"] == "failed quality check"
    assert catalog.history(project + "_other") == []
    assert database.execute(
        "SELECT input_sha256, output_sha256 FROM catalog.project_lineage WHERE project_id=%s AND attempt=2",
        (project,),
    ).fetchone() == (source["sha256"], cleaned["sha256"])
    assert database.execute(
        "SELECT metric_name, measured_value FROM catalog.project_quality_metric WHERE project_id=%s",
        (project,),
    ).fetchall() == [("rows", 12)]


@pytest.mark.integration
def test_release_and_attempt_integrity(database, manifest):
    catalog.register(manifest)
    with pytest.raises(ValueError, match="different manifest"):
        catalog.register(dict(manifest, version="2.0"))
    other = dict(manifest, digest="d" * 64)
    catalog.register(other)
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        catalog.record(manifest, "unknown", "run", 1, [])
    # The invalid step must have rolled back creation of the run.
    catalog.record(other, "ingest", "run", 1, [], error="unavailable")
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        catalog.record(manifest, "ingest", "run", 2, [])
    with pytest.raises(ValueError, match="Conflicting"):
        catalog.record(other, "ingest", "run", 1, [], error="changed")
    assert catalog.history(manifest["id"])[0]["error"] == "unavailable"
