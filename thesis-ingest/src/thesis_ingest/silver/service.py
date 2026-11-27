"""End-to-end Silver processing service shared by CLI, API, and Airflow."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import posixpath
import time
from datetime import UTC, datetime
from importlib.resources import files
from pathlib import Path
from typing import Any

import yaml

from thesis_ingest.config import get_settings
from thesis_ingest.silver.adapters.registry import definitions, make_adapter
from thesis_ingest.silver.backends import LocalBackend, SparkBackend
from thesis_ingest.silver.catalog import SilverCatalog
from thesis_ingest.silver.dq import DQEngine
from thesis_ingest.silver.models import BronzeFileRef, BronzeRecord, SilverRunSummary
from thesis_ingest.silver.safety import safe_error
from thesis_ingest.silver.writers import LocalParquetWriter
from thesis_ingest.storage import make_storage

logger = logging.getLogger(__name__)


def dataset_registry() -> list[dict[str, str]]:
    return [{"dataset_id": item.dataset_id, "display_name": item.display_name,
             "modality": item.modality, "adapter": item.adapter} for item in definitions()]


def _dataset_config(dataset_id: str) -> dict[str, Any]:
    resource = files("thesis_ingest.silver.rules").joinpath(f"{dataset_id}.yaml")
    return yaml.safe_load(resource.read_text(encoding="utf-8")) or {}


def _params(dataset_id: str, version: str) -> dict[str, Any]:
    settings = get_settings()
    config = _dataset_config(dataset_id)
    params = dict(config.get("processing") or {})
    params["processing_version"] = version
    if dataset_id in {"bidmc", "butppg", "vitaldb"}:
        params["target_fs"] = settings.silver_target_ppg_fs
        params["min_segment_s"] = settings.silver_min_segment_s
    if dataset_id in {"circor", "icbhi"}:
        params["target_fs"] = settings.silver_target_audio_fs
    return params


def _path_for_uri(uri: str, dataset_id: str, mode: str, spark_master: str | None = None) -> str:
    settings = get_settings()
    if mode == "local" or (spark_master or settings.spark_master).startswith("local"):
        return str(make_storage(settings).path(uri))
    if not settings.bronze_spark_root:
        raise RuntimeError("Remote Spark requires BRONZE_SPARK_ROOT reachable from every worker")
    rel = uri.removeprefix(f"bronze://{dataset_id}/")
    return posixpath.join(settings.bronze_spark_root.rstrip("/"), dataset_id, rel)


def _records(dataset_id: str, mode: str, rows: list[tuple], spark_master: str | None = None) -> list[BronzeRecord]:
    grouped: dict[str, dict[str, Any]] = {}
    for record_id, patient_id, modality, attrs, subject_attrs, file_id, uri, checksum, role in rows:
        item = grouped.setdefault(record_id, {
            "dataset_id": dataset_id, "record_id": record_id,
            "patient_id": str(patient_id) if patient_id is not None else None,
            "modality": modality, "attributes": attrs if isinstance(attrs, dict) else {},
            "subject_attributes": subject_attrs if isinstance(subject_attrs, dict) else {}, "files": [],
        })
        item["files"].append(BronzeFileRef(str(file_id), uri, checksum, role,
                                            _path_for_uri(uri, dataset_id, mode, spark_master)))
    return [BronzeRecord(**{**item, "files": tuple(item["files"])}) for item in grouped.values()]


def _primary_file(record: BronzeRecord):
    roles = {"ppg": {"ppg_waveform", "waveform"}, "audio": {"audio", "waveform"}, "image": {"image"}}[record.modality]
    return next((file for file in record.files if file.role in roles), record.files[0] if record.files else None)


def run_silver_pipeline(
    dataset_id: str,
    execution_mode: str | None = None,
    processing_version: str = "v2",
    workers: int | None = None,
    limit: int | None = None,
    dry_run: bool = False,
    spark_master: str | None = None,
    spark_driver_host: str = "",
    spark_executors: int | None = None,
    spark_partitions: int | None = None,
) -> SilverRunSummary | dict[str, Any]:
    """Transform unprocessed Bronze records, run DQ, quarantine, and gated promote."""
    settings = get_settings()
    mode = execution_mode or settings.execution_mode
    if mode not in {"local", "spark"}:
        raise ValueError("execution_mode must be 'local' or 'spark'")
    adapter = make_adapter(dataset_id)
    if not processing_version or any(char in processing_version for char in "/\\") or ".." in processing_version:
        raise ValueError("processing_version must be a path-safe identifier")
    config = _dataset_config(dataset_id)
    params = _params(dataset_id, processing_version)
    effective_spark_master = spark_master or settings.spark_master
    definition_hash_input = {"processing": params, "definition": config}
    params_hash = hashlib.sha256(json.dumps(definition_hash_input, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()
    with SilverCatalog.open() as conn:
        catalog = SilverCatalog(conn)
        rows = catalog.bronze_rows(dataset_id)
        processed = catalog.processed_bronze_file_ids(dataset_id, processing_version)
    records = adapter.discover(_records(dataset_id, mode, rows, effective_spark_master))
    candidates = [record for record in records if (_primary_file(record) is None or _primary_file(record).file_id not in processed)]
    if limit is not None:
        candidates = candidates[:max(0, limit)]
    if dry_run:
        return {"dataset_id": dataset_id, "execution_mode": mode, "processing_version": processing_version,
                "input_count": len(candidates), "processed_already": len(processed), "params_hash": params_hash}
    started = time.monotonic()
    run_at = datetime.now(UTC).isoformat()
    with SilverCatalog.open() as conn:
        catalog = SilverCatalog(conn)
        run_id = catalog.start_run(dataset_id, mode, processing_version, params_hash)
    spark_root = settings.silver_spark_root or str(settings.silver_root)
    staging_root = (Path(posixpath.join(spark_root.rstrip("/"), "_staging", dataset_id, run_id))
                    if mode == "spark" else settings.silver_root / "_staging" / dataset_id / run_id)
    silver_uri_prefix = f"silver://{dataset_id}/tables/versions/{processing_version}/runs/{run_id}"
    context = {
        "run_id": run_id, "params_hash": params_hash, "processed_at": run_at,
        "processing_version": processing_version, "staging_root": str(staging_root),
        "silver_uri_prefix": silver_uri_prefix,
        "spark_roots_configured": bool(settings.bronze_spark_root and settings.silver_spark_root),
    }
    dq = DQEngine()
    spark_backend = None
    try:
        if mode == "local":
            backend = LocalBackend(workers or settings.silver_workers)
            results = backend.run(candidates, dataset_id, params, context, dq)
            accepted = [entity for result in results if not result.quarantine_reason for entity in result.entities]
            writer = LocalParquetWriter(settings.silver_root)
            stage = writer.stage(dataset_id, run_id, accepted, results)
        else:
            spark_root = settings.silver_spark_root or str(settings.silver_root)
            spark_backend = SparkBackend(effective_spark_master,
                spark_partitions or settings.spark_partitions,
                spark_executors or settings.spark_executors, spark_driver_host)
            dataframe = spark_backend.run(candidates, dataset_id, params, context)
            results, _all_entities, accepted = spark_backend.collect_sidecars(dataframe, dataset_id)
            writer = spark_backend.writer(spark_root)
            stage = writer.stage(dataframe, dataset_id, processing_version, run_id)
        quarantine_count = sum(bool(result.quarantine_reason) for result in results)
        warning_count = sum(1 for result in results for item in result.dq_results if not item.passed and item.severity == "warn")
        error_rate = quarantine_count / max(len(candidates), 1)
        configured_error_rate = (config.get("run") or {}).get("max_error_rate", settings.silver_max_error_rate)
        max_error_rate = float(settings.silver_max_error_rate if "SILVER_MAX_ERROR_RATE" in os.environ else configured_error_rate)
        promoted = error_rate <= max_error_rate
        if promoted:
            if mode == "local":
                writer.promote(stage, dataset_id, processing_version, run_id)
            else:
                writer.promote(spark_backend.spark, stage, dataset_id, processing_version, run_id)
        dq_summary = dq.summarize(results)
        status = "quality_rejected" if not promoted else "partial" if quarantine_count else "succeeded"
        with SilverCatalog.open() as conn:
            catalog = SilverCatalog(conn)
            catalog.save_results(run_id, dataset_id, results, promoted)
            catalog.finish(run_id, dataset_id, len(candidates), len(accepted) if promoted else 0,
                quarantine_count, warning_count, error_rate, time.monotonic() - started,
                promoted, status, dq_summary,
                None if promoted else f"DQ error rate {error_rate:.4f} exceeds configured limit {max_error_rate:.4f}")
        return SilverRunSummary(run_id, dataset_id, mode, len(candidates), len(accepted) if promoted else 0,
            quarantine_count, warning_count, error_rate, promoted, status, time.monotonic() - started, dq_summary)
    except Exception as exc:
        with SilverCatalog.open() as conn:
            SilverCatalog(conn).fail_run(run_id, safe_error(exc, settings))
        raise
    finally:
        if spark_backend is not None:
            spark_backend.close()
