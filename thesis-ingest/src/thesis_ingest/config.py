from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", case_sensitive=False, extra="ignore")
    catalog_dsn: str = ""
    bronze_backend: str = "local"
    bronze_root: Path = Path("bronze")
    http_timeout_s: float = 60.0
    download_workers: int = 6
    batch_size: int = 200
    vitaldb_max_tracks: int = 20
    circor_version: str = "1.0.3"
    icbhi_source: Path | None = None
    nih_archives: int = 1
    nih_keep_archives: bool = False


@lru_cache
def get_settings() -> Settings:
    return Settings()
