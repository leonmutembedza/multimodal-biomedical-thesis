"""Reusable Silver and Gold stage services shared by CLI and Airflow."""

import json
import logging
import re

from thesis_ingest.catalog.db import connect
from thesis_ingest.catalog.repository import CatalogRepository
from thesis_ingest.config import get_settings
from thesis_ingest.processing.distributed import (
    _gold_worker,
    run_spark_jobs,
    validate_spark_driver_host,
    validate_spark_master,
)
from thesis_ingest.processing.manifest import merge_jsonl, write_jsonl
from thesis_ingest.storage import make_layer_storage, preferred_root

logger = logging.getLogger(__name__)


def _spark_roots(settings, layer: str) -> tuple[str, ...]:
    primary = getattr(settings, f"{layer}_spark_root", "") or str(preferred_root(settings, layer))
    fallback = getattr(settings, f"local_{layer}_spark_root", "") or str(getattr(settings, f"local_{layer}_root"))
    if primary.startswith("gs://") or fallback.startswith("gs://"):
        raise RuntimeError(f"Spark {layer} access requires a filesystem mount; set {layer.upper()}_SPARK_ROOT to a Cloud Storage FUSE path")
    return tuple(dict.fromkeys((primary, fallback)))


def _catalog_safe_error(error: Exception, settings) -> str:
    message = repr(error)
    roots = [
        settings.bronze_root, settings.silver_root, settings.gold_root,
        settings.gcs_bucket_mount, settings.local_bronze_root,
        settings.local_silver_root, settings.local_gold_root,
        settings.bronze_spark_root, settings.silver_spark_root,
        settings.gold_spark_root, settings.local_bronze_spark_root,
        settings.local_silver_spark_root, settings.local_gold_spark_root,
    ]
    if settings.icbhi_source:
        roots.append(settings.icbhi_source)
    for root in roots:
        if root is None:
            continue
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
    dataset: str, version: str = "v3", limit: int | None = None,
    executor: str = "local", spark_master: str = "local[*]",
    spark_driver_host: str = "",
):
    """Use the canonical Silver adapter pipeline for CLI-triggered runs."""
    from thesis_ingest.silver.service import run_silver_pipeline

    return run_silver_pipeline(
        dataset, execution_mode=executor, processing_version=version, limit=limit,
        spark_master=spark_master, spark_driver_host=spark_driver_host,
    )


def process_gold(
    dataset: str, version: str = "v3", limit: int | None = None,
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
    remote_spark = executor == "spark" and not spark_master.startswith("local")
    if remote_spark and (not settings.silver_spark_root or not settings.gold_spark_root):
        raise RuntimeError("Remote Gold Spark requires SILVER_SPARK_ROOT and GOLD_SPARK_ROOT mounted on every worker")
    gold_root = preferred_root(settings, "gold")
    output = gold_root / dataset / f"records-{version}.jsonl"
    silver_storage = make_layer_storage(settings, "silver")
    silver_roots = _spark_roots(settings, "silver") if remote_spark else tuple(str(root) for root in silver_storage.roots)
    worker_gold_root = _spark_roots(settings, "gold")[0] if remote_spark else str(gold_root)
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
                    "silver_root": silver_roots[0], "silver_roots": list(silver_roots),
                    "gold_root": worker_gold_root,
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
    root = preferred_root(settings, layer)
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
    storage = make_layer_storage(get_settings(), layer)
    run_dir_uri = f"{layer}://{dataset}/airflow_runs/{run_id}"
    try:
        run_dir = storage.resolve(run_dir_uri)
    except FileNotFoundError as exc:
        raise FileNotFoundError(f"Missing deferred {layer} run data in bucket and local storage for {dataset}/{run_id}") from exc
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
