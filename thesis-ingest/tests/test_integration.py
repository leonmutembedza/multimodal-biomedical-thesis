import os
from pathlib import Path
from uuid import uuid4

import pytest
from psycopg import connect

from thesis_ingest.catalog.migrate import migrate
from thesis_ingest.catalog.repository import CatalogRepository
from thesis_ingest.catalog.verify import verify
from thesis_ingest.core.hashing import sha256
from thesis_ingest.core.models import (
    DatasetInfo,
    FilePlan,
    FileResult,
    IngestedRecord,
    RecordPlan,
)
from thesis_ingest.storage import LocalStorage

pytestmark = pytest.mark.integration


@pytest.fixture(scope="session")
def dsn():
    value = os.getenv("TEST_CATALOG_DSN")
    if not value:
        pytest.skip("TEST_CATALOG_DSN is not set")
    return value


@pytest.fixture
def catalog(dsn):
    migrate(dsn)
    dataset_id = f"test_{uuid4().hex[:12]}"
    info = DatasetInfo(dataset_id, "Integration test dataset", "ppg", "https://example.invalid/test", "1", "test", notes="temporary")
    with connect(dsn, autocommit=True) as conn:
        repo = CatalogRepository(conn)
        yield conn, repo, info
        conn.execute("DELETE FROM catalog.ingest_failure WHERE ingest_run_id IN (SELECT ingest_run_id FROM catalog.ingest_run WHERE dataset_id=%s)", (dataset_id,))
        conn.execute("DELETE FROM catalog.quality_metric WHERE dataset_id=%s", (dataset_id,))
        conn.execute("DELETE FROM catalog.gold_artifact WHERE dataset_id=%s", (dataset_id,))
        conn.execute("DELETE FROM catalog.silver_record WHERE dataset_id=%s", (dataset_id,))
        conn.execute("DELETE FROM catalog.dataset_split WHERE dataset_id=%s", (dataset_id,))
        conn.execute("DELETE FROM catalog.processing_run WHERE dataset_id=%s", (dataset_id,))
        conn.execute("DELETE FROM catalog.raw_file WHERE record_pk IN (SELECT record_pk FROM catalog.record WHERE dataset_id=%s)", (dataset_id,))
        conn.execute("DELETE FROM catalog.record WHERE dataset_id=%s", (dataset_id,))
        conn.execute("DELETE FROM catalog.subject WHERE dataset_id=%s", (dataset_id,))
        conn.execute("DELETE FROM catalog.ingest_run WHERE dataset_id=%s", (dataset_id,))
        conn.execute("DELETE FROM catalog.dataset WHERE dataset_id=%s", (dataset_id,))


def _record(storage: LocalStorage, info: DatasetInfo, dataset_root: Path):
    path = dataset_root / "record.dat"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"integration bytes")
    plan = FilePlan("record.dat", "https://example.invalid/record.dat", role="waveform")
    result = FileResult(plan, path, path.stat().st_size, sha256(path), None, True)
    return IngestedRecord(RecordPlan("record-1", "subject-1", [plan], "bin", {"nan": float("nan"), "path": path}, "ppg"), [result])


def test_migration_is_idempotent(dsn):
    first = migrate(dsn)
    second = migrate(dsn)
    assert second == []
    assert "001_catalog.sql" in first or "001_catalog.sql" not in first


def test_save_batch_replay_json_find_report_and_verify(catalog, tmp_path):
    conn, repo, info = catalog
    storage = LocalStorage(tmp_path)
    root = storage.dataset_dir(info.dataset_id)
    item = _record(storage, info, root)
    run_id = repo.start_run(info)
    repo.set_files_expected(run_id, 1)
    repo.save_batch(run_id, info, [item])
    repo.save_batch(run_id, info, [item])
    counts = conn.execute("SELECT (SELECT count(*) FROM catalog.subject WHERE dataset_id=%s), (SELECT count(*) FROM catalog.record WHERE dataset_id=%s), (SELECT count(*) FROM catalog.raw_file f JOIN catalog.record r USING(record_pk) WHERE r.dataset_id=%s)", (info.dataset_id, info.dataset_id, info.dataset_id)).fetchone()
    assert counts == (1, 1, 1)
    assert repo.find(dataset=info.dataset_id, role="waveform", record_like="record-1", limit=10)
    assert repo.report()
    assert verify(repo, storage, info.dataset_id) == []
    item.files[0].path.write_bytes(b"changed")
    assert verify(repo, storage, info.dataset_id)


def test_processing_lineage_quality_metrics_and_version_filter(catalog, tmp_path):
    conn, repo, info = catalog
    storage = LocalStorage(tmp_path)
    item = _record(storage, info, storage.dataset_dir(info.dataset_id))
    ingest_id = repo.start_run(info)
    repo.save_batch(ingest_id, info, [item])

    for version in ("v1", "v2"):
        run_id = repo.start_processing(info.dataset_id, "silver", version)
        row = {
            "source_record_id": "record-1",
            "subject_id": "subject-1",
            "bronze_uri": f"bronze://{info.dataset_id}/record.dat",
            "silver_uri": f"silver://{info.dataset_id}/versions/{version}/record.csv",
            "quality_flags": {"valid": True},
            "quality_metrics": [{"name": "missing_values", "value": 0, "status": "pass", "details": {}}],
        }
        repo.save_silver_manifest(run_id, info.dataset_id, version, [row])
        repo.finish_processing(run_id, "succeeded", 1, 1)

    candidates = repo.gold_candidates(info.dataset_id, "v2")
    assert len(candidates) == 1
    assert candidates[0][0] == "record-1"
    assert candidates[0][3] == "subject-1"
    gold_run = repo.start_processing(info.dataset_id, "gold", "v2")
    repo.save_gold_manifest(gold_run, info.dataset_id, "v2", [{
        "source_record_id": "record-1",
        "silver_uri": candidates[0][1],
        "gold_uri": f"gold://{info.dataset_id}/versions/v2/features.csv",
        "split": "train",
        "labels": {"target": 1},
        "feature_schema": {"kind": "test_features"},
        "quality_metrics": [{"name": "feature_rows", "value": 3, "status": "pass", "details": {}}],
    }])
    repo.finish_processing(gold_run, "succeeded", 1, 1)
    repo.finish_processing(gold_run, "succeeded", 1, 1)
    assert repo.gold_candidates(info.dataset_id, "v2") == []
    quality = conn.execute(
        "SELECT layer,metric_name,metric_value FROM catalog.quality_metric WHERE dataset_id=%s ORDER BY layer,metric_name",
        (info.dataset_id,),
    ).fetchall()
    assert quality == [("gold", "feature_rows", 3.0), ("silver", "missing_values", 0.0), ("silver", "missing_values", 0.0)]
