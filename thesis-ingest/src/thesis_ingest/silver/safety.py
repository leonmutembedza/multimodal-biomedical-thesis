"""Sanitize Silver error strings before logging them to the remote catalog."""

from __future__ import annotations

from pathlib import Path

from thesis_ingest.config import Settings, get_settings


def safe_error(error: Exception | str, settings: Settings | None = None) -> str:
    settings = settings or get_settings()
    message = str(error)
    for name in (
        "bronze_root", "silver_root", "gold_root", "gcs_bucket_mount",
        "local_bronze_root", "local_silver_root", "local_gold_root",
        "bronze_spark_root", "silver_spark_root", "gold_spark_root",
        "local_bronze_spark_root", "local_silver_spark_root", "local_gold_spark_root",
    ):
        root = getattr(settings, name, None)
        if root is None:
            continue
        value = Path(root).expanduser() if isinstance(root, (str, Path)) and not str(root).startswith("gs://") else None
        paths = {str(root)}
        if value is not None:
            paths.add(str(value.resolve()))
        for path in paths:
            if path and path != ".":
                message = message.replace(path, "<configured-data-root>")
    return message[:4000]
