"""Small Airflow-callable task functions that share the CLI's stage services."""

from __future__ import annotations

from thesis_ingest.catalog.db import connect
from thesis_ingest.catalog.repository import CatalogRepository
from thesis_ingest.config import get_settings
from thesis_ingest.services.ingestion import (
    ingest_source,
    prepare_source,
    reconcile_ingestion,
)
from thesis_ingest.services.processing import (
    process_gold,
    register_gold,
    register_silver,
)
from thesis_ingest.silver.service import run_silver_pipeline


def validate_dataset(dataset: str) -> str:
    from thesis_ingest.sources.registry import names

    if dataset not in names():
        raise ValueError(f"Unknown dataset {dataset!r}")
    return dataset


def prepare_bronze_source(dataset: str) -> dict[str, str]:
    validate_dataset(dataset)
    return prepare_source(dataset)


def ingest_bronze_source(dataset: str, limit: int | None = None) -> dict[str, object]:
    validate_dataset(dataset)
    result = ingest_source(dataset, limit=limit)
    if result["status"] not in {"succeeded", "partial"}:
        raise RuntimeError(f"Bronze ingestion for {dataset} ended as {result['status']}")
    return result


def reconcile_bronze(dataset: str) -> dict[str, object]:
    return reconcile_ingestion(dataset)


def discover_silver_inputs(dataset: str, version: str = "v3") -> dict[str, object]:
    validate_dataset(dataset)
    from thesis_ingest.silver.adapters.registry import make_adapter
    from thesis_ingest.silver.catalog import SilverCatalog
    from thesis_ingest.silver.service import _primary_file, _records

    with SilverCatalog.open() as conn:
        repo = SilverCatalog(conn)
        records = make_adapter(dataset).discover(_records(dataset, "local", repo.bronze_rows(dataset)))
        processed = repo.processed_bronze_file_ids(dataset, version)
    candidates = [record for record in records if _primary_file(record) is None or _primary_file(record).file_id not in processed]
    modality = records[0].modality if records else "unknown"
    return {"dataset": dataset, "modality": modality, "version": version, "records": len(candidates)}


def transform_and_quality_check_silver(
    dataset: str, executor: str = "local", spark_master: str = "local[*]",
    spark_driver_host: str = "", version: str = "v3",
) -> dict[str, object]:
    summary = run_silver_pipeline(dataset, execution_mode=executor, processing_version=version,
                                  spark_master=spark_master, spark_driver_host=spark_driver_host)
    if isinstance(summary, dict):
        return {"dataset": dataset, "version": version, "stage": "silver", **summary}
    return {"dataset": dataset, "version": version, "stage": "silver", **summary.__dict__}


def reconcile_silver(dataset: str, version: str = "v3") -> dict[str, object]:
    with connect(get_settings().catalog_dsn) as conn:
        row = conn.execute(
            """SELECT status, input_count, output_count, quarantined_count
               FROM catalog.silver_processing_runs WHERE dataset_id=%s
                 AND processing_version=%s ORDER BY started_at DESC LIMIT 1""",
            (dataset, version),
        ).fetchone()
    if row is None:
        raise RuntimeError(f"No Silver processing run was recorded for {dataset}/{version}")
    result = {"status": row[0], "expected": row[1], "processed": row[2], "failed": row[3]}
    if row[0] not in {"succeeded", "partial"}:
        raise RuntimeError(f"Silver processing for {dataset} ended as {row[0]}")
    return result


def discover_gold_inputs(dataset: str, version: str = "v3") -> dict[str, object]:
    validate_dataset(dataset)
    with connect(get_settings().catalog_dsn) as conn:
        repo = CatalogRepository(conn)
        modality = repo.dataset_modality(dataset)
        candidates = repo.gold_candidates(dataset, version)
    return {"dataset": dataset, "modality": modality, "version": version, "records": len(candidates)}


def create_features_labels_and_splits_gold(
    dataset: str, executor: str = "local", spark_master: str = "local[*]",
    spark_driver_host: str = "", version: str = "v3",
) -> dict[str, object]:
    summary = process_gold(dataset, version, None, executor, spark_master, spark_driver_host, defer_registration=True)
    return {"dataset": dataset, "version": version, "stage": "gold", **summary}


def reconcile_gold(dataset: str, register_task_id: str, version: str = "v3", **context) -> dict[str, object]:
    task_instance = context.get("ti") or context.get("task_instance")
    registered = task_instance.xcom_pull(task_ids=register_task_id) if task_instance else None
    if not isinstance(registered, dict) or registered.get("dataset") != dataset or registered.get("version") != version:
        raise RuntimeError(f"No matching Gold registration result for {dataset}/{version}")
    run_id = registered["run_id"]
    with connect(get_settings().catalog_dsn) as conn:
        row = conn.execute(
            """SELECT status, records_expected, records_processed, records_failed
               FROM catalog.processing_run WHERE dataset_id=%s AND layer='gold'
                 AND processing_version=%s AND processing_run_id=%s""",
            (dataset, version, run_id),
        ).fetchone()
    if row is None:
        raise RuntimeError(f"No Gold processing run was recorded for {dataset}/{version}")
    result = {"run_id": run_id, "status": row[0], "expected": row[1], "processed": row[2], "failed": row[3]}
    if row[0] not in {"succeeded", "partial"}:
        raise RuntimeError(f"Gold processing for {dataset} ended as {row[0]}")
    return result


def register_silver_outputs(dataset: str, transform_task_id: str, **context) -> dict[str, object]:
    task_instance = context.get("ti") or context.get("task_instance")
    reference = task_instance.xcom_pull(task_ids=transform_task_id) if task_instance else None
    if not isinstance(reference, dict) or reference.get("dataset") != dataset:
        raise RuntimeError(f"Silver transform did not return a valid artifact reference for {dataset}")
    return register_silver(reference)


def register_gold_outputs(dataset: str, transform_task_id: str, **context) -> dict[str, object]:
    task_instance = context.get("ti") or context.get("task_instance")
    reference = task_instance.xcom_pull(task_ids=transform_task_id) if task_instance else None
    if not isinstance(reference, dict) or reference.get("dataset") != dataset:
        raise RuntimeError(f"Gold transform did not return a valid artifact reference for {dataset}")
    return register_gold(reference)
