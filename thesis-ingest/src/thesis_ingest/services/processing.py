"""Reusable Silver and Gold stage services shared by CLI and Airflow."""

import json
import logging
import re
from urllib.parse import urlsplit

from thesis_ingest.catalog.db import connect
from thesis_ingest.catalog.repository import CatalogRepository
from thesis_ingest.config import get_settings
from thesis_ingest.processing.distributed import (
    _gold_worker,
    _silver_worker,
    run_spark_jobs,
    validate_spark_driver_host,
    validate_spark_master,
)
from thesis_ingest.processing.manifest import merge_jsonl, write_jsonl
from thesis_ingest.processing.splits import discover_icbhi_splits
from thesis_ingest.storage import make_storage

logger = logging.getLogger(__name__)


def _catalog_safe_error(error: Exception, settings) -> str:
    message = repr(error)
    roots = [settings.bronze_root, settings.silver_root, settings.gold_root]
    if settings.icbhi_source:
        roots.append(settings.icbhi_source)
    for root in roots:
        absolute_path = str(root.expanduser().resolve())
        if absolute_path not in {".", "/"}:
            message = message.replace(absolute_path, "<configured-data-root>")
        if not root.is_absolute():
            relative_path = root.as_posix().rstrip("/")
            if relative_path:
                message = message.replace(f"{relative_path}/", "<configured-data-root>/")
                message = message.replace(f"{relative_path}\\", "<configured-data-root>/")
    return message


def process_silver(
    dataset: str, version: str = "v2", limit: int | None = None,
    executor: str = "local",
    spark_master: str = "local[*]",
    spark_driver_host: str = "",
    defer_registration: bool = False,
):
    """Normalize and quality-check Bronze records into Silver artifacts."""
    settings = get_settings()
    if not dataset.replace("_", "").isalnum() or dataset.startswith("_"):
        raise ValueError("dataset must be a registered dataset identifier")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", version):
        raise ValueError("version must be a 1–64 character path-safe identifier")
    if executor not in {"local", "spark"}:
        raise ValueError("executor must be local or spark")
    if executor == "spark":
        try:
            spark_master = validate_spark_master(spark_master)
            if spark_master.startswith("spark://"):
                spark_driver_host = validate_spark_driver_host(spark_driver_host)
        except ValueError as exc:
            raise ValueError(str(exc)) from exc
    output = settings.silver_root / dataset / f"records-{version}.jsonl"
    storage = make_storage(settings)
    with connect(settings.catalog_dsn) as conn:
        repo = CatalogRepository(conn)
        modality = repo.dataset_modality(dataset)
        candidates = [row for row in repo.processing_candidates(dataset, version) if row[4] is None]
        source_splits = discover_icbhi_splits(settings.bronze_root / dataset) if dataset == "icbhi" else {}
        if dataset == "icbhi" and not source_splits:
            logger.warning("ICBHI source split manifest not recognized under %s; Gold will use deterministic subject-level splits", settings.bronze_root / dataset)
        if limit is not None:
            candidates = candidates[:max(0, limit)]
        run_id = repo.start_processing(dataset, "silver", version)
        rows, failures = [], []
        split_fallbacks = 0
        try:
            jobs = []
            bronze_files_by_record = {}
            for record_id, *_ in candidates:
                bronze_files = repo.processing_files(dataset, record_id)
                bronze_files_by_record[record_id] = bronze_files
                jobs.append({
                    "dataset": dataset, "record_id": record_id, "modality": modality,
                    "files": [(role, str(storage.path(uri))) for role, uri in bronze_files],
                    "silver_root": str(settings.silver_root), "version": version,
                })
            outcomes = run_spark_jobs(jobs, spark_master, "silver", spark_driver_host) if executor == "spark" else [_silver_worker(job) for job in jobs]
            by_record = {item["record_id"]: item for item in outcomes}
            for record_id, subject_id, attrs, bronze_uri, _ in candidates:
                outcome = by_record.get(record_id, {"error": "worker returned no result"})
                if "error" in outcome:
                    logger.error("Silver processing failed for %s/%s: %s", dataset, record_id, outcome["error"])
                    failures.append({"record_id": record_id, "error": _catalog_safe_error(RuntimeError(outcome["error"]), settings)})
                    continue
                record_attrs = dict(attrs or {})
                source_split = source_splits.get(record_id) if dataset == "icbhi" else None
                if dataset == "circor":
                    for _, uri in bronze_files_by_record[record_id]:
                        parts = [part.lower() for part in urlsplit(uri).path.split("/") if part]
                        if "training" in parts:
                            source_split = "train"
                            break
                        if "testing" in parts:
                            source_split = "test"
                            break
                if source_split:
                    record_attrs["source_split"] = source_split
                elif dataset in {"icbhi", "circor"}:
                    split_fallbacks += 1
                rows.append({
                    "dataset_id": dataset, "source_record_id": record_id,
                    "subject_id": subject_id, "bronze_uri": bronze_uri,
                    "modality": modality, "modality_attrs": record_attrs,
                    "processing_version": version, **outcome["result"],
                })
            merge_jsonl(output, rows)
            if defer_registration:
                _write_deferred("silver", dataset, run_id, rows, len(candidates), failures)
            else:
                repo.save_silver_manifest(run_id, dataset, version, rows)
                status = "succeeded" if not failures else "partial" if rows else "failed"
                notes = _failure_notes(failures)
                repo.finish_processing(run_id, status, len(candidates), len(rows), len(failures), notes)
            if split_fallbacks:
                logger.warning("%s/%s records have no source-provided split; Gold will use subject-level hash splits", dataset, split_fallbacks)
        except Exception as exc:
            repo.finish_processing(run_id, "failed", len(candidates), len(rows), len(failures) + 1, _catalog_safe_error(exc, settings))
            raise
    logger.info("silver transform: %s modality=%s processed=%d/%d failed=%d", dataset, modality, len(rows), len(candidates), len(failures))
    if defer_registration:
        return {"run_id": str(run_id), "dataset": dataset, "version": version, "layer": "silver"}
    if failures:
        raise RuntimeError(f"Silver processing completed with {len(failures)} record failures")
    return {"run_id": str(run_id), "dataset": dataset, "modality": modality,
            "expected": len(candidates), "processed": len(rows), "failed": len(failures),
            "manifest": str(output)}


def process_gold(
    dataset: str, version: str = "v2", limit: int | None = None,
    executor: str = "local",
    spark_master: str = "local[*]",
    spark_driver_host: str = "",
    defer_registration: bool = False,
):
    """Create subject-split Gold features from completed Silver records."""
    settings = get_settings()
    if not dataset.replace("_", "").isalnum() or dataset.startswith("_"):
        raise ValueError("dataset must be a registered dataset identifier")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", version):
        raise ValueError("version must be a 1–64 character path-safe identifier")
    if executor not in {"local", "spark"}:
        raise ValueError("executor must be local or spark")
    if executor == "spark":
        try:
            spark_master = validate_spark_master(spark_master)
            if spark_master.startswith("spark://"):
                spark_driver_host = validate_spark_driver_host(spark_driver_host)
        except ValueError as exc:
            raise ValueError(str(exc)) from exc
    output = settings.gold_root / dataset / f"records-{version}.jsonl"
    with connect(settings.catalog_dsn) as conn:
        repo = CatalogRepository(conn)
        modality = repo.dataset_modality(dataset)
        candidates = repo.gold_candidates(dataset, version)
        if limit is not None:
            candidates = candidates[:max(0, limit)]
        run_id = repo.start_processing(dataset, "gold", version)
        rows, failures = [], []
        try:
            jobs = []
            for record_id, silver_uri, silver_metadata, subject_id in candidates:
                metadata = silver_metadata if isinstance(silver_metadata, dict) else {}
                attrs = metadata.get("modality_attrs", {})
                if not isinstance(attrs, dict):
                    attrs = {}
                jobs.append({
                    "dataset": dataset, "record_id": record_id, "modality": modality,
                    "silver_root": str(settings.silver_root), "gold_root": str(settings.gold_root),
                    "metadata": metadata, "attrs": attrs, "subject_id": subject_id,
                    "silver_uri": silver_uri, "version": version,
                })
            outcomes = run_spark_jobs(jobs, spark_master, "gold", spark_driver_host) if executor == "spark" else [_gold_worker(job) for job in jobs]
            for outcome in outcomes:
                if "error" in outcome:
                    logger.error("Gold processing failed for %s/%s: %s", dataset, outcome["record_id"], outcome["error"])
                    failures.append({"record_id": outcome["record_id"], "error": _catalog_safe_error(RuntimeError(outcome["error"]), settings)})
                else:
                    rows.append(outcome["result"])
            merge_jsonl(output, rows)
            if defer_registration:
                _write_deferred("gold", dataset, run_id, rows, len(candidates), failures)
            else:
                repo.save_gold_manifest(run_id, dataset, version, rows)
                status = "succeeded" if not failures else "partial" if rows else "failed"
                repo.finish_processing(run_id, status, len(candidates), len(rows), len(failures), _failure_notes(failures))
        except Exception as exc:
            repo.finish_processing(run_id, "failed", len(candidates), len(rows), len(failures) + 1, _catalog_safe_error(exc, settings))
            raise
    logger.info("gold transform: %s modality=%s processed=%d/%d failed=%d", dataset, modality, len(rows), len(candidates), len(failures))
    if defer_registration:
        return {"run_id": str(run_id), "dataset": dataset, "version": version, "layer": "gold"}
    if failures:
        raise RuntimeError(f"Gold processing completed with {len(failures)} record failures")
    return {"run_id": str(run_id), "dataset": dataset, "modality": modality,
            "expected": len(candidates), "processed": len(rows), "failed": len(failures),
            "manifest": str(output)}



def _failure_notes(failures: list[dict]) -> str | None:
    if not failures:
        return None
    return json.dumps({"record_failures": failures[:50], "truncated": max(0, len(failures) - 50)})


def _write_deferred(layer: str, dataset: str, run_id, rows: list[dict], expected: int, failures: list[dict]) -> None:
    settings = get_settings()
    root = settings.silver_root if layer == "silver" else settings.gold_root
    run_dir = root / dataset / "airflow_runs" / str(run_id)
    write_jsonl(run_dir / "records.jsonl", rows)
    (run_dir / "run.json").write_text(
        json.dumps({"expected": expected, "processed": len(rows), "failures": failures}, allow_nan=False),
        encoding="utf-8",
    )


def register_deferred_processing(reference: dict[str, str], layer: str) -> dict[str, object]:
    """Commit transform metadata to PostgreSQL after artifacts are durable."""
    import uuid

    dataset = reference["dataset"]
    version = reference["version"]
    run_id = uuid.UUID(reference["run_id"])
    root = get_settings().silver_root if layer == "silver" else get_settings().gold_root
    run_dir = root / dataset / "airflow_runs" / str(run_id)
    metadata = json.loads((run_dir / "run.json").read_text(encoding="utf-8"))
    with (run_dir / "records.jsonl").open(encoding="utf-8") as handle:
        rows = [json.loads(line) for line in handle if line.strip()]
    failures = metadata["failures"]
    status = "succeeded" if not failures else "partial" if rows else "failed"
    try:
        with connect(get_settings().catalog_dsn) as conn:
            repo = CatalogRepository(conn)
            if layer == "silver":
                repo.save_silver_manifest(run_id, dataset, version, rows)
            else:
                repo.save_gold_manifest(run_id, dataset, version, rows)
            repo.finish_processing(run_id, status, metadata["expected"], len(rows), len(failures), _failure_notes(failures))
    except Exception as exc:
        with connect(get_settings().catalog_dsn) as conn:
            CatalogRepository(conn).finish_processing(run_id, "failed", metadata["expected"], len(rows), len(failures) + 1, _catalog_safe_error(exc, get_settings()))
        raise
    return {"run_id": str(run_id), "dataset": dataset, "layer": layer, "status": status,
            "expected": metadata["expected"], "processed": len(rows), "failed": len(failures)}


def register_silver(reference: dict[str, str]) -> dict[str, object]:
    return register_deferred_processing(reference, "silver")


def register_gold(reference: dict[str, str]) -> dict[str, object]:
    return register_deferred_processing(reference, "gold")
