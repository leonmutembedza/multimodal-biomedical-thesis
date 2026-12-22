import os
from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict

PROJECT_ROOT = Path(__file__).resolve().parents[2]
_ENV_FILE = PROJECT_ROOT / ".env"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        # Compose injects .env values into the container environment. Avoid
        # reopening the host-mounted secrets file as the unprivileged Airflow user.
        env_file=_ENV_FILE if os.access(_ENV_FILE, os.R_OK) else None,
        case_sensitive=False,
        env_ignore_empty=True,
        extra="ignore",
    )
    catalog_dsn: str = "sqlite:///catalog.db"
    catalog_source_dsn: str = ""
    bronze_backend: str = "local"
    bronze_root: Path = Path("bronze")
    silver_root: Path = Path("silver")
    gold_root: Path = Path("gold")
    gcs_bucket_mount: Path | None = None
    local_bronze_root: Path = PROJECT_ROOT / "bronze"
    local_silver_root: Path = PROJECT_ROOT / "silver"
    local_gold_root: Path = PROJECT_ROOT / "gold"
    silver_spark_root: str = ""
    gold_spark_root: str = ""
    local_silver_spark_root: str = ""
    local_gold_spark_root: str = ""
    bronze_spark_root: str = ""
    local_bronze_spark_root: str = ""
    execution_mode: str = "local"
    spark_master: str = "local[*]"
    spark_executors: int = 2
    spark_partitions: int = 8
    silver_workers: int = 4
    silver_target_ppg_fs: float | None = None
    silver_target_audio_fs: float = 4000.0
    silver_min_segment_s: float = 1.0
    silver_max_error_rate: float = 0.05
    http_timeout_s: float = 60.0
    download_workers: int = 6
    batch_size: int = 200
    vitaldb_max_tracks: int = 20
    circor_version: str = "1.0.3"
    icbhi_source: Path | None = None
    nih_archives: int = 1
    nih_keep_archives: bool = False
    airflow_api_url: str = "http://localhost:8080/api/v2"
    airflow_username: str = "leon"
    airflow_password: str = ""
    ml_task_image: str = ""
    ml_task_image_gpu: str = ""
    ml_cuda_device: str = "0"


@lru_cache
def get_settings() -> Settings:
    return Settings()
