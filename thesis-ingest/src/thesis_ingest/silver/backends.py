"""Local and Spark execution backends for dataset adapters."""

from __future__ import annotations

import json
import logging
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, replace
from functools import partial
from pathlib import Path
from typing import Any

from thesis_ingest.silver.adapters.registry import make_adapter
from thesis_ingest.silver.dq import DQEngine
from thesis_ingest.silver.models import BronzeRecord, DQResult, EntityResult
from thesis_ingest.silver.safety import safe_error

logger = logging.getLogger(__name__)


def _failed_record(record: BronzeRecord, error: Exception) -> EntityResult:
    from hashlib import sha256

    primary = record.files[0] if record.files else None
    entity_id = sha256(f"{record.dataset_id}:{record.record_id}:transform-error".encode()).hexdigest()
    result = EntityResult(
        [], [DQResult(entity_id, "record_transform", "validity", "error", False, safe_error(error))],
        ["record_transform"], bronze_file_id=primary.file_id if primary else None,
        recording_id=record.record_id,
    )
    return result


def _transform_one(record: BronzeRecord, dataset_id: str, params: dict[str, Any],
                   context: dict[str, Any], dq: DQEngine) -> EntityResult:
    adapter = make_adapter(dataset_id)
    try:
        resolved_files = []
        for file in record.files:
            candidates = (file.path, *file.fallback_paths)
            selected = next((Path(candidate) for candidate in candidates if Path(candidate).is_file()), None)
            if selected is None:
                searched = ", ".join(candidates)
                raise FileNotFoundError(f"Missing data for {file.uri}; checked bucket and local paths: {searched}")
            resolved_files.append(replace(file, path=str(selected)))
        record = replace(record, files=tuple(resolved_files))
        result = adapter.transform(record, params, context)
        result.bronze_file_id = result.bronze_file_id or (result.entities[0].bronze_file_id if result.entities else record.files[0].file_id if record.files else None)
        result.recording_id = result.recording_id or record.record_id
        return dq.evaluate(dataset_id, result)
    except Exception as exc:  # per-record failures are persisted in quarantine
        logger.exception("Silver transform failed for %s/%s", dataset_id, record.record_id)
        return dq.evaluate(dataset_id, _failed_record(record, exc))


class LocalBackend:
    mode = "local"

    def __init__(self, workers: int = 4):
        self.workers = max(1, int(workers))

    def run(self, records: list[BronzeRecord], dataset_id: str, params: dict[str, Any],
            context: dict[str, Any], dq: DQEngine) -> list[EntityResult]:
        if not records:
            return []
        worker = partial(_transform_one, dataset_id=dataset_id, params=params, context=context, dq=dq)
        with ThreadPoolExecutor(max_workers=self.workers, thread_name_prefix="silver") as pool:
            return list(pool.map(worker, records))


def _spark_transform_batches(
    batches: Iterator,
    dataset_id: str,
    params_json: str,
    context_json: str,
    output_schema_json: str,
) -> Iterator:
    """Spark mapInPandas adapter; only file descriptors enter the cluster input frame."""
    import pandas as pd
    from pyspark.sql.types import StructType

    params = json.loads(params_json)
    context = json.loads(context_json)
    schema = StructType.fromJson(json.loads(output_schema_json))
    for batch in batches:
        output = []
        for payload in batch["payload"].tolist():
            doc = json.loads(payload)
            record = BronzeRecord(
                doc["dataset_id"], doc["record_id"], doc.get("patient_id"), doc["modality"],
                doc.get("attributes", {}), doc.get("subject_attributes", {}),
                tuple(__import__("thesis_ingest.silver.models", fromlist=["BronzeFileRef"]).BronzeFileRef(**item) for item in doc["files"]),
            )
            result = _transform_one(record, dataset_id, params, context, DQEngine())
            if result.entities:
                for entity in result.entities:
                    entity_id = entity.signal_id or entity.image_id or ""
                    output.append({**_spark_entity(entity),
                        "dq_json": json.dumps([
                            {**asdict(item), "measured_value_json": json.dumps(item.measured_value, allow_nan=False)}
                            for item in result.dq_results if item.entity_id == entity_id
                        ], allow_nan=False),
                        "reasons_json": json.dumps(result.quarantine_reason, allow_nan=False),
                        "attributes_json": json.dumps(result.attributes, allow_nan=False),
                        "annotations_json": json.dumps(result.annotations, allow_nan=False),
                        "error_record": False})
            else:
                file_ref = record.files[0] if record.files else None
                output.append({**_empty_spark_entity(record, file_ref, context),
                    "dq_json": json.dumps([
                        {**asdict(item), "measured_value_json": json.dumps(item.measured_value, allow_nan=False)}
                        for item in result.dq_results
                    ], allow_nan=False),
                    "reasons_json": json.dumps(result.quarantine_reason, allow_nan=False),
                    "attributes_json": "[]", "annotations_json": "[]", "error_record": True})
        yield pd.DataFrame.from_records(output, columns=[field.name for field in schema.fields])


def _spark_entity(entity) -> dict[str, Any]:
    row = asdict(entity)
    row.pop("metadata", None)
    row.pop("metrics", None)
    row["metadata_json"] = json.dumps(entity.metadata, ensure_ascii=False, allow_nan=False)
    row["metrics_json"] = json.dumps(entity.metrics, ensure_ascii=False, allow_nan=False)
    row.update(dq_json="[]", reasons_json="[]", attributes_json="[]", annotations_json="[]", error_record=False)
    return row


def _empty_spark_entity(record, file_ref, context):
    return {"signal_id": None, "image_id": None, "dataset_id": record.dataset_id,
        "modality": record.modality, "patient_id": record.patient_id, "recording_id": record.record_id,
        "fs_original": None, "fs_silver": None, "n_samples": None, "duration_s": None,
        "channel_name": None, "units": None, "qc_status": "fail", "qc_flags": [], "signal": None,
        "silver_path": None, "width": None, "height": None, "bit_depth": None,
        "bronze_file_id": file_ref.file_id if file_ref else None,
        "bronze_sha256": file_ref.sha256 if file_ref else None, "run_id": context["run_id"],
        "processing_version": context["processing_version"], "params_hash": context["params_hash"],
        "processed_at": context["processed_at"], "metadata_json": "{}", "metrics_json": "{}"}


class SparkBackend:
    """Map per-record transforms over Spark executors without collecting samples to the driver."""

    mode = "spark"

    def __init__(self, master: str, partitions: int, executors: int, driver_host: str = ""):
        self.master = master
        self.partitions = max(1, partitions)
        self.executors = max(1, executors)
        self.driver_host = driver_host

    def run(self, records: list[BronzeRecord], dataset_id: str, params: dict[str, Any],
            context: dict[str, Any]):
        from thesis_ingest.processing.distributed import (
            validate_spark_driver_host,
            validate_spark_master,
        )
        master = validate_spark_master(self.master)
        if master.startswith("spark://"):
            validate_spark_driver_host(self.driver_host)
            if not context.get("spark_roots_configured"):
                raise RuntimeError("Remote Spark requires BRONZE_SPARK_ROOT and SILVER_SPARK_ROOT reachable from every worker")
        try:
            import pandas  # noqa: F401
            from pyspark.sql import SparkSession
            from pyspark.sql import types as T
        except ImportError as exc:
            raise RuntimeError("Spark mode requires the 'spark' extra (PySpark, pandas, and PyArrow) on the driver and every worker") from exc
        schema = T.StructType([
            T.StructField("signal_id", T.StringType()), T.StructField("image_id", T.StringType()),
            T.StructField("dataset_id", T.StringType(), False), T.StructField("modality", T.StringType(), False),
            T.StructField("patient_id", T.StringType()), T.StructField("recording_id", T.StringType(), False),
            T.StructField("fs_original", T.DoubleType()), T.StructField("fs_silver", T.DoubleType()),
            T.StructField("n_samples", T.LongType()), T.StructField("duration_s", T.DoubleType()),
            T.StructField("channel_name", T.StringType()), T.StructField("units", T.StringType()),
            T.StructField("qc_status", T.StringType(), False), T.StructField("qc_flags", T.ArrayType(T.StringType()), False),
            T.StructField("signal", T.ArrayType(T.FloatType())), T.StructField("silver_path", T.StringType()),
            T.StructField("width", T.IntegerType()), T.StructField("height", T.IntegerType()), T.StructField("bit_depth", T.IntegerType()),
            T.StructField("bronze_file_id", T.StringType()), T.StructField("bronze_sha256", T.StringType()),
            T.StructField("run_id", T.StringType(), False), T.StructField("processing_version", T.StringType(), False),
            T.StructField("params_hash", T.StringType(), False), T.StructField("processed_at", T.StringType(), False),
            T.StructField("metadata_json", T.StringType(), False), T.StructField("metrics_json", T.StringType(), False),
            T.StructField("dq_json", T.StringType(), False), T.StructField("reasons_json", T.StringType(), False),
            T.StructField("attributes_json", T.StringType(), False), T.StructField("annotations_json", T.StringType(), False),
            T.StructField("error_record", T.BooleanType(), False),
        ])
        spark = SparkSession.builder.master(master).appName(f"multimodal-silver-{dataset_id}").config("spark.executor.instances", str(self.executors)).getOrCreate()
        self.spark = spark
        try:
            input_schema = T.StructType([T.StructField("payload", T.StringType(), False)])
            frame = spark.createDataFrame([(record.json(),) for record in records], input_schema)
            worker = partial(_spark_transform_batches, dataset_id=dataset_id,
                             params_json=json.dumps(params, allow_nan=False),
                             context_json=json.dumps(context, allow_nan=False),
                             output_schema_json=json.dumps(schema.jsonValue()))
            return frame.repartition(self.partitions).mapInPandas(worker, schema)
        except Exception:
            spark.stop()
            raise

    def collect_sidecars(self, dataframe, dataset_id: str):
        """Collect only row metadata and DQ JSON; never collect signal arrays to the driver."""
        from thesis_ingest.silver.models import DQResult, EntityResult, SilverEntity

        results_by_file: dict[str, EntityResult] = {}
        metadata_columns = [name for name in dataframe.columns if name != "signal"]
        for row in dataframe.select(*metadata_columns).toLocalIterator():
            payload = row.asDict(recursive=True)
            file_id = str(payload.get("bronze_file_id") or "")
            result = results_by_file.setdefault(file_id, EntityResult([], [], bronze_file_id=file_id,
                                                                         recording_id=payload.get("recording_id")))
            if not payload.get("error_record") and (payload.get("signal_id") or payload.get("image_id")):
                entity = SilverEntity(**{key: payload.get(key) for key in SilverEntity.__dataclass_fields__ if key in payload})
                entity.metadata = json.loads(payload.get("metadata_json") or "{}")
                entity.metrics = json.loads(payload.get("metrics_json") or "{}")
                result.entities.append(entity)
            for item in json.loads(payload.get("dq_json") or "[]"):
                result.dq_results.append(DQResult(item["entity_id"], item["rule_id"], item["dimension"],
                    item["severity"], item["passed"], json.loads(item.get("measured_value_json", "null")), item.get("details", "")))
            reasons = json.loads(payload.get("reasons_json") or "[]")
            result.quarantine_reason = list(dict.fromkeys([*result.quarantine_reason, *reasons]))
            result.attributes.extend(json.loads(payload.get("attributes_json") or "[]"))
            result.annotations.extend(json.loads(payload.get("annotations_json") or "[]"))
        engine = DQEngine()
        results = [engine.evaluate(dataset_id, result) for result in results_by_file.values()]
        all_entities = [entity for result in results for entity in result.entities]
        accepted = [entity for result in results if not result.quarantine_reason for entity in result.entities]
        return results, all_entities, accepted

    def writer(self, silver_root: str):
        from thesis_ingest.silver.writers import SparkParquetWriter

        return SparkParquetWriter(silver_root)

    def close(self) -> None:
        spark = getattr(self, "spark", None)
        if spark is not None:
            spark.stop()
            self.spark = None
