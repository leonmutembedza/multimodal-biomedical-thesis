"""Parquet table writers and staging promotion for Silver outputs."""

from __future__ import annotations

import json
import os
from dataclasses import asdict
from pathlib import Path
from typing import Any

from thesis_ingest.silver.models import EntityResult, SilverEntity
from thesis_ingest.sources.util import jsonable


def _record_row(entity: SilverEntity) -> dict[str, Any]:
    row = asdict(entity)
    row["metadata_json"] = json.dumps(jsonable(row.pop("metadata")), ensure_ascii=False, allow_nan=False)
    row["metrics_json"] = json.dumps(jsonable(row.pop("metrics")), ensure_ascii=False, allow_nan=False)
    return row


class LocalParquetWriter:
    def __init__(self, silver_root: Path):
        self.silver_root = silver_root

    def stage(self, dataset_id: str, run_id: str, entities: list[SilverEntity], results: list[EntityResult]) -> Path:
        try:
            import pyarrow as pa
            import pyarrow.parquet as pq
        except ImportError as exc:
            raise RuntimeError("Local Silver Parquet output requires PyArrow; install the project dependencies with `uv sync`") from exc
        root = self.silver_root / dataset_id / "_staging" / run_id
        root.mkdir(parents=True, exist_ok=True)
        accepted_image_ids = {entity.image_id for entity in entities if entity.image_id}
        image_root = root / "images"
        if image_root.exists():
            for image_path in image_root.glob("*.png"):
                if image_path.stem not in accepted_image_ids:
                    image_path.unlink()
        record_schema = pa.schema([
            ("signal_id", pa.string()), ("image_id", pa.string()), ("dataset_id", pa.string()),
            ("modality", pa.string()), ("patient_id", pa.string()), ("recording_id", pa.string()),
            ("fs_original", pa.float64()), ("fs_silver", pa.float64()), ("n_samples", pa.int64()),
            ("duration_s", pa.float64()), ("channel_name", pa.string()), ("units", pa.string()),
            ("qc_status", pa.string()), ("qc_flags", pa.list_(pa.string())),
            ("signal", pa.list_(pa.float32())), ("silver_path", pa.string()),
            ("width", pa.int32()), ("height", pa.int32()), ("bit_depth", pa.int32()),
            ("bronze_file_id", pa.string()), ("bronze_sha256", pa.string()), ("run_id", pa.string()),
            ("processing_version", pa.string()), ("params_hash", pa.string()), ("processed_at", pa.string()),
            ("metadata_json", pa.string()), ("metrics_json", pa.string()),
        ])
        rows = [_record_row(entity) for entity in entities]
        table = pa.Table.from_pylist(rows, schema=record_schema)
        pq.write_table(table, root / "silver_records.parquet", compression="zstd")
        dq_rows = []
        quarantine_rows = []
        attribute_rows = []
        annotation_rows = []
        for result in results:
            entity_for_id = {entity.signal_id or entity.image_id: entity for entity in result.entities}
            for dq in result.dq_results:
                entity = entity_for_id.get(dq.entity_id)
                dq_rows.append({"entity_id": dq.entity_id, "bronze_file_id": result.bronze_file_id or (entity.bronze_file_id if entity else None),
                                "rule_id": dq.rule_id, "dimension": dq.dimension, "severity": dq.severity,
                                "passed": dq.passed, "measured_value_json": json.dumps(jsonable(dq.measured_value), allow_nan=False), "details": dq.details})
            if result.quarantine_reason:
                quarantine_rows.append({"bronze_file_id": result.bronze_file_id,
                                        "recording_id": result.recording_id or (result.entities[0].recording_id if result.entities else None),
                                        "reasons_json": json.dumps(jsonable(result.quarantine_reason), allow_nan=False)})
            if not result.quarantine_reason:
                attribute_rows.extend(_attribute_row(row) for row in result.attributes)
                annotation_rows.extend(_annotation_row(row) for row in result.annotations)
        self._write_rows(pq, pa, root / "dq_results.parquet", dq_rows, pa.schema([
            ("entity_id", pa.string()), ("bronze_file_id", pa.string()), ("rule_id", pa.string()),
            ("dimension", pa.string()), ("severity", pa.string()), ("passed", pa.bool_()),
            ("measured_value_json", pa.string()), ("details", pa.string()),
        ]))
        self._write_rows(pq, pa, root / "quarantine.parquet", quarantine_rows, pa.schema([
            ("bronze_file_id", pa.string()), ("recording_id", pa.string()), ("reasons_json", pa.string()),
        ]))
        self._write_rows(pq, pa, root / "dataset_attributes.parquet", attribute_rows, _attribute_schema(pa))
        self._write_rows(pq, pa, root / "annotations.parquet", annotation_rows, pa.schema([
            ("patient_id", pa.string()), ("recording_id", pa.string()), ("cycle_index", pa.int64()),
            ("start_s", pa.float64()), ("end_s", pa.float64()), ("crackles", pa.int8()),
            ("wheezes", pa.int8()), ("cycle_label", pa.string()), ("overlaps_previous", pa.bool_()),
            ("event_index", pa.int64()), ("time_s", pa.float64()), ("event_label", pa.string()),
            ("finding_label", pa.string()), ("bbox_x", pa.float32()), ("bbox_y", pa.float32()),
            ("bbox_width", pa.float32()), ("bbox_height", pa.float32()),
        ]))
        return root

    @staticmethod
    def _write_rows(pq, pa, path: Path, rows: list[dict], schema) -> None:
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), path, compression="zstd")

    def promote(self, stage: Path, dataset_id: str, version: str, run_id: str) -> str:
        version_root = self.silver_root / dataset_id / "tables" / "versions" / version
        final_partition = version_root / "runs" / run_id
        final_partition.parent.mkdir(parents=True, exist_ok=True)
        if not final_partition.exists():
            os.replace(stage, final_partition)
        manifest_path = version_root / "manifest.json"
        manifest = {"dataset_id": dataset_id, "processing_version": version, "format": "parquet", "partitions": []}
        if manifest_path.exists():
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        relative = final_partition.relative_to(self.silver_root).as_posix()
        if relative not in manifest["partitions"]:
            manifest["partitions"].append(relative)
        temporary = manifest_path.with_suffix(".json.part")
        temporary.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        os.replace(temporary, manifest_path)
        return f"silver://{dataset_id}/tables/versions/{version}/runs/{run_id}"


class SparkParquetWriter:
    """Write Spark DataFrames to typed Parquet staging tables, then atomically promote."""

    def __init__(self, spark_root: str):
        if not spark_root:
            raise ValueError("SILVER_SPARK_ROOT must be configured for Spark execution")
        self.spark_root = spark_root.rstrip("/")

    def stage(self, dataframe, dataset_id: str, version: str, run_id: str) -> str:
        from pyspark.sql import functions as F
        from pyspark.sql import types as T

        path = f"{self.spark_root}/{dataset_id}/_staging/{run_id}"
        reason_type = T.ArrayType(T.StringType())
        accepted = dataframe.filter(~F.col("error_record") & (F.size(F.from_json("reasons_json", reason_type)) == 0))
        record_columns = [name for name in dataframe.columns if name not in {
            "dq_json", "reasons_json", "attributes_json", "annotations_json", "error_record"
        }]
        accepted.select(*record_columns).write.mode("overwrite").parquet(f"{path}/silver_records.parquet")

        dq_type = T.ArrayType(T.StructType([
            T.StructField("entity_id", T.StringType()), T.StructField("rule_id", T.StringType()),
            T.StructField("dimension", T.StringType()), T.StructField("severity", T.StringType()),
            T.StructField("passed", T.BooleanType()), T.StructField("measured_value_json", T.StringType()),
            T.StructField("details", T.StringType()),
        ]))
        dataframe.select("bronze_file_id", F.explode_outer(F.from_json("dq_json", dq_type)).alias("dq")) \
            .filter(F.col("dq").isNotNull()) \
            .select("dq.entity_id", "bronze_file_id", "dq.rule_id", "dq.dimension", "dq.severity",
                    "dq.passed", "dq.measured_value_json", "dq.details") \
            .write.mode("overwrite").parquet(f"{path}/dq_results.parquet")

        attribute_type = T.ArrayType(T.StructType([
            T.StructField("patient_id", T.StringType()), T.StructField("recording_id", T.StringType()),
            T.StructField("age", T.StringType()), T.StructField("patient_age", T.StringType()),
            T.StructField("sex", T.StringType()), T.StructField("patient_gender", T.StringType()),
            T.StructField("height_cm", T.StringType()), T.StructField("height", T.StringType()),
            T.StructField("weight_kg", T.StringType()), T.StructField("weight", T.StringType()),
            T.StructField("view_position", T.StringType()), T.StructField("follow_up", T.StringType()),
            T.StructField("quality_label", T.StringType()), T.StructField("reference_hr_bpm", T.StringType()),
            T.StructField("finding_labels", T.ArrayType(T.StringType())),
            T.StructField("finding_multihot", T.ArrayType(T.BooleanType())),
            T.StructField("original_width", T.StringType()), T.StructField("original_height", T.StringType()),
            T.StructField("pixel_spacing_x", T.StringType()), T.StructField("pixel_spacing_y", T.StringType()),
            T.StructField("split", T.StringType()),
            T.StructField("diagnosis", T.StringType()), T.StructField("adult_bmi", T.StringType()),
            T.StructField("child_weight_kg", T.StringType()), T.StructField("child_height_cm", T.StringType()),
        ]))
        attributes = dataframe.select("attributes_json", "bronze_file_id", "recording_id") \
            .select("attributes_json", "bronze_file_id", "recording_id",
                    F.posexplode_outer(F.from_json("attributes_json", attribute_type)).alias("position", "a")) \
            .filter(F.col("a").isNotNull())
        attributes.select(
            F.col("a.patient_id").alias("patient_id"), F.coalesce("a.recording_id", "recording_id").alias("recording_id"),
            F.coalesce(F.col("a.age"), F.col("a.patient_age")).cast("smallint").alias("age"),
            F.coalesce(F.col("a.sex"), F.col("a.patient_gender")).alias("sex"),
            F.coalesce(F.col("a.height_cm"), F.col("a.height")).cast("float").alias("height_cm"),
            F.coalesce(F.col("a.weight_kg"), F.col("a.weight")).cast("float").alias("weight_kg"),
            "a.view_position", F.col("a.follow_up").cast("int").alias("follow_up"),
            F.col("a.quality_label").cast("tinyint").alias("quality_label"),
            F.col("a.reference_hr_bpm").cast("float").alias("reference_hr_bpm"),
            "a.finding_labels", "a.finding_multihot",
            F.col("a.original_width").cast("int").alias("original_width"),
            F.col("a.original_height").cast("int").alias("original_height"),
            F.col("a.pixel_spacing_x").cast("float").alias("pixel_spacing_x"),
            F.col("a.pixel_spacing_y").cast("float").alias("pixel_spacing_y"),
            "a.split", "a.diagnosis",
            F.col("a.adult_bmi").cast("float").alias("adult_bmi"),
            F.col("a.child_weight_kg").cast("float").alias("child_weight_kg"),
            F.col("a.child_height_cm").cast("float").alias("child_height_cm"),
            F.get_json_object("attributes_json", F.concat(F.lit("$["), F.col("position"), F.lit("]"))).alias("attributes_json"),
        ).write.mode("overwrite").parquet(f"{path}/dataset_attributes.parquet")

        annotation_type = T.ArrayType(T.StructType([
            T.StructField("patient_id", T.StringType()), T.StructField("recording_id", T.StringType()),
            T.StructField("cycle_index", T.LongType()), T.StructField("start_s", T.DoubleType()),
            T.StructField("end_s", T.DoubleType()), T.StructField("crackles", T.IntegerType()),
            T.StructField("wheezes", T.IntegerType()), T.StructField("cycle_label", T.StringType()),
            T.StructField("overlaps_previous", T.BooleanType()), T.StructField("event_index", T.LongType()),
            T.StructField("time_s", T.DoubleType()), T.StructField("event_label", T.StringType()),
            T.StructField("finding_label", T.StringType()), T.StructField("bbox_x", T.FloatType()),
            T.StructField("bbox_y", T.FloatType()), T.StructField("bbox_width", T.FloatType()),
            T.StructField("bbox_height", T.FloatType()),
        ]))
        dataframe.select(F.explode_outer(F.from_json("annotations_json", annotation_type)).alias("a")) \
            .filter(F.col("a").isNotNull()) \
            .select("a.*").write.mode("overwrite").parquet(f"{path}/annotations.parquet")

        dataframe.filter(F.size(F.from_json("reasons_json", reason_type)) > 0).select(
            "bronze_file_id", "recording_id", F.to_json(F.from_json("reasons_json", reason_type)).alias("reasons_json")
        ).write.mode("overwrite").parquet(f"{path}/quarantine.parquet")
        return path

    def promote(self, spark, stage: str, dataset_id: str, version: str, run_id: str) -> str:
        from py4j.java_gateway import java_import

        destination = f"{self.spark_root}/{dataset_id}/tables/versions/{version}/runs/{run_id}"
        jvm = spark.sparkContext._jvm
        java_import(jvm, "org.apache.hadoop.fs.Path")
        source_path = jvm.Path(stage)
        destination_path = jvm.Path(destination)
        fs = destination_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
        fs.mkdirs(destination_path.getParent())
        if fs.exists(destination_path):
            raise FileExistsError(f"Silver run partition already exists: {destination}")
        if not fs.rename(source_path, destination_path):
            raise OSError(f"Could not atomically promote Spark Silver staging path {stage}")
        manifest = {
            "dataset_id": dataset_id, "processing_version": version,
            "format": "parquet", "partitions": [],
        }
        manifest_path = jvm.Path(f"{self.spark_root}/{dataset_id}/tables/versions/{version}/manifest.json")
        if fs.exists(manifest_path):
            stream = fs.open(manifest_path)
            try:
                scanner = jvm.java.util.Scanner(stream, "UTF-8").useDelimiter("\\A")
                raw = scanner.next() if scanner.hasNext() else "{}"
                scanner.close()
                manifest = json.loads(raw)
            finally:
                stream.close()
        relative = f"{dataset_id}/tables/versions/{version}/runs/{run_id}"
        if relative not in manifest["partitions"]:
            manifest["partitions"].append(relative)
        temporary = jvm.Path(str(manifest_path) + ".part")
        output = fs.create(temporary, True)
        try:
            output.write(bytearray(json.dumps(manifest, indent=2).encode("utf-8")))
        finally:
            output.close()
        if fs.exists(manifest_path) and not fs.delete(manifest_path, False):
            raise OSError(f"Could not replace Silver manifest {manifest_path}")
        if not fs.rename(temporary, manifest_path):
            raise OSError(f"Could not promote Silver manifest {manifest_path}")
        return f"silver://{dataset_id}/tables/versions/{version}/runs/{run_id}"


def _attribute_row(row: dict[str, Any]) -> dict[str, Any]:
    lower = {str(key).strip().lower().replace(" ", "_"): value for key, value in row.items()}
    subject_info = lower.get("subject_info")
    if isinstance(subject_info, dict):
        lower.update({str(key).strip().lower().replace(" ", "_"): value for key, value in subject_info.items()})
    demographics = lower.get("demographics")
    if isinstance(demographics, (list, tuple)) and len(demographics) >= 5:
        lower.setdefault("age", demographics[0])
        lower.setdefault("sex", demographics[1])
        lower.setdefault("adult_bmi", demographics[2])
        lower.setdefault("child_weight_kg", demographics[3])
        lower.setdefault("child_height_cm", demographics[4])
    return {
        "patient_id": _str(lower.get("patient_id")), "recording_id": _str(lower.get("recording_id")),
        "age": _int(lower.get("age", lower.get("patient_age"))), "sex": _str(lower.get("sex", lower.get("patient_gender"))),
        "height_cm": _float(lower.get("height_cm", lower.get("height"))),
        "weight_kg": _float(lower.get("weight_kg", lower.get("weight"))),
        "view_position": _str(lower.get("view_position")), "follow_up": _int(lower.get("follow_up", lower.get("follow-up_#"))),
        "quality_label": _int(lower.get("quality_label")), "reference_hr_bpm": _float(lower.get("reference_hr_bpm")),
        "finding_labels": _str_list(lower.get("finding_labels")),
        "finding_multihot": lower.get("finding_multihot"),
        "original_width": _int(lower.get("original_width")),
        "original_height": _int(lower.get("original_height")),
        "pixel_spacing_x": _float(lower.get("pixel_spacing_x")),
        "pixel_spacing_y": _float(lower.get("pixel_spacing_y")),
        "split": _str(lower.get("split")), "diagnosis": _str(lower.get("diagnosis")),
        "adult_bmi": _float(lower.get("adult_bmi")),
        "child_weight_kg": _float(lower.get("child_weight_kg")),
        "child_height_cm": _float(lower.get("child_height_cm")),
        "attributes_json": json.dumps(jsonable(row), ensure_ascii=False, default=str, allow_nan=False),
    }


def _attribute_schema(pa):
    return pa.schema([("patient_id", pa.string()), ("recording_id", pa.string()), ("age", pa.int16()),
        ("sex", pa.string()), ("height_cm", pa.float32()), ("weight_kg", pa.float32()),
        ("view_position", pa.string()), ("follow_up", pa.int32()), ("quality_label", pa.int8()),
        ("reference_hr_bpm", pa.float32()), ("finding_labels", pa.list_(pa.string())),
        ("finding_multihot", pa.list_(pa.bool_())), ("original_width", pa.int32()),
        ("original_height", pa.int32()), ("pixel_spacing_x", pa.float32()), ("pixel_spacing_y", pa.float32()),
        ("split", pa.string()), ("diagnosis", pa.string()), ("adult_bmi", pa.float32()),
        ("child_weight_kg", pa.float32()), ("child_height_cm", pa.float32()),
        ("attributes_json", pa.string())])


def _annotation_row(row: dict[str, Any]) -> dict[str, Any]:
    return {key: row.get(key) for key in ("patient_id", "recording_id", "cycle_index", "start_s", "end_s", "crackles", "wheezes", "cycle_label", "overlaps_previous", "event_index", "time_s", "event_label", "finding_label", "bbox_x", "bbox_y", "bbox_width", "bbox_height")}


def _str(value):
    return None if value in (None, "") else str(value)


def _int(value):
    try:
        return int(value) if value not in (None, "", "NA", "nan") else None
    except (TypeError, ValueError):
        return None


def _float(value):
    try:
        return float(value) if value not in (None, "", "NA", "nan") else None
    except (TypeError, ValueError):
        return None


def _str_list(value):
    if value is None:
        return None
    if isinstance(value, list):
        return [str(item) for item in value]
    return [item for item in str(value).split("|") if item]
