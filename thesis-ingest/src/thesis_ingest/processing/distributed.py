"""Optional Spark execution for record-level modality transforms."""

from __future__ import annotations

import re
from typing import Any


def validate_spark_master(master: str) -> str:
    value = master.strip()
    if value == "local[*]" or value == "local":
        return value
    if re.fullmatch(r"spark://[A-Za-z0-9.-]+:\d{1,5}", value):
        port = int(value.rsplit(":", 1)[1])
        if 1 <= port <= 65535:
            return value
    raise ValueError("Spark master must be local[*] or spark://hostname:7077")


def validate_spark_driver_host(host: str) -> str:
    value = host.strip()
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9.-]{0,252}", value):
        raise ValueError("Spark driver host must be a hostname or IPv4 address reachable by every Spark worker")
    return value


def _silver_worker(job: dict[str, Any]) -> dict[str, Any]:
    from pathlib import Path

    from thesis_ingest.processing.modalities import process_silver_record

    try:
        result = process_silver_record(
            job["dataset"], job["record_id"], job["modality"],
            [(role, Path(path)) for role, path in job["files"]],
            Path(job["silver_root"]), job["version"],
        )
        return {"record_id": job["record_id"], "result": result}
    except Exception as exc:  # noqa: BLE001 -- isolate record failures for the driver
        return {"record_id": job["record_id"], "error": repr(exc)}


def _gold_worker(job: dict[str, Any]) -> dict[str, Any]:
    from pathlib import Path

    from thesis_ingest.processing.modalities import build_gold_record
    from thesis_ingest.processing.splits import subject_split

    try:
        result = build_gold_record(
            job["dataset"], job["record_id"], job["modality"],
            Path(job["silver_root"]), Path(job["gold_root"]),
            job["metadata"], job["attrs"], job["subject_id"], job["version"],
        )
        result.update({
            "dataset_id": job["dataset"],
            "source_record_id": job["record_id"],
            "silver_uri": job["silver_uri"],
            "split": job["metadata"].get("modality_attrs", {}).get("source_split")
                     or subject_split(job["subject_id"], job["version"]),
        })
        return {"record_id": job["record_id"], "result": result}
    except Exception as exc:  # noqa: BLE001 -- isolate record failures for the driver
        return {"record_id": job["record_id"], "error": repr(exc)}


def run_spark_jobs(
    jobs: list[dict[str, Any]], master: str, stage: str, driver_host: str = "",
) -> list[dict[str, Any]]:
    """Run picklable record jobs on Spark; workers require shared data paths."""
    if not jobs:
        return []
    master = validate_spark_master(master)
    if master.startswith("spark://"):
        driver_host = validate_spark_driver_host(driver_host)
    try:
        from pyspark.sql import SparkSession
    except ImportError as exc:
        raise RuntimeError(
            "Spark execution requires the optional dependency; install with `uv sync --extra spark`"
        ) from exc

    builder = SparkSession.builder.master(master).appName(f"thesis-{stage}-{jobs[0]['dataset']}")
    builder = builder.config("spark.task.maxFailures", "4")
    if master.startswith("spark://"):
        driver_port = "37100" if stage == "silver" else "37102"
        builder = (
            builder.config("spark.driver.host", driver_host)
            .config("spark.driver.bindAddress", "0.0.0.0")
            .config("spark.driver.port", driver_port)
            .config("spark.blockManager.port", str(int(driver_port) + 1))
        )
    session = builder.getOrCreate()
    try:
        partitions = max(1, min(len(jobs), session.sparkContext.defaultParallelism))
        worker = _silver_worker if stage == "silver" else _gold_worker
        return session.sparkContext.parallelize(jobs, partitions).map(worker).collect()
    finally:
        session.stop()
