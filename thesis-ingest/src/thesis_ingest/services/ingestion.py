"""Reusable source preparation and ingestion entry points for CLI and Airflow."""

from __future__ import annotations

import httpx

from thesis_ingest.catalog.db import connect
from thesis_ingest.catalog.repository import CatalogRepository
from thesis_ingest.config import get_settings
from thesis_ingest.core.pipeline import run_ingest
from thesis_ingest.sources.base import IngestContext
from thesis_ingest.sources.registry import make
from thesis_ingest.storage import make_storage


def prepare_source(dataset: str) -> dict[str, str]:
    """Fetch source manifests and dataset metadata before the ingest task."""
    settings = get_settings()
    source = make(dataset)
    with httpx.Client(
        follow_redirects=True,
        timeout=settings.http_timeout_s,
        headers={"User-Agent": "multimodal-biomedical-pipeline/0.1"},
    ) as client:
        ctx = IngestContext(settings, client, make_storage(settings))
        try:
            source.prepare(ctx)
        except Exception as exc:
            with connect(settings.catalog_dsn) as conn:
                repo = CatalogRepository(conn)
                run_id = repo.start_run(source.info)
                repo.record_failure(run_id, source.info.source_url, repr(exc))
                repo.finish_run(run_id, "failed", str(exc))
            raise
    return {"dataset": dataset, "prepared": "true"}


def ingest_source(dataset: str, limit: int | None = None, workers: int | None = None, prepared: bool = False) -> dict[str, object]:
    """Ingest one prepared dataset and commit its catalog rows."""
    settings = get_settings()
    source = make(dataset)
    with httpx.Client(
        follow_redirects=True,
        timeout=settings.http_timeout_s,
        headers={"User-Agent": "multimodal-biomedical-pipeline/0.1"},
    ) as client, connect(settings.catalog_dsn) as conn:
        ctx = IngestContext(settings, client, make_storage(settings))
        summary = run_ingest(source, ctx, CatalogRepository(conn), limit, workers, prepared=prepared)
    return {
        "dataset": dataset,
        "run_id": summary.run_id,
        "expected": summary.expected,
        "ingested": summary.ingested,
        "failed": summary.failed,
        "status": summary.status,
    }


def reconcile_ingestion(dataset: str) -> dict[str, object]:
    """Read the most recent ingestion result for the selected dataset."""
    with connect(get_settings().catalog_dsn) as conn:
        row = conn.execute(
            """SELECT ingest_run_id::text, status::text, files_expected, files_ingested, files_failed
               FROM catalog.ingest_run WHERE dataset_id=%s
               ORDER BY started_at DESC LIMIT 1""",
            (dataset,),
        ).fetchone()
    if row is None:
        raise RuntimeError(f"No ingestion run was recorded for {dataset}")
    result = {"run_id": row[0], "status": row[1], "expected": row[2], "ingested": row[3], "failed": row[4]}
    if row[1] not in {"succeeded", "partial"}:
        raise RuntimeError(f"Ingestion run {row[0]} finished with status {row[1]}")
    return result
