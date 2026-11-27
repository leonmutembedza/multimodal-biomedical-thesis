from pathlib import Path

from thesis_ingest.cli import _catalog_safe_error
from thesis_ingest.config import Settings
from thesis_ingest.storage import LocalStorage


def test_v_raw_files_storage_uri_column_is_resolvable(tmp_path):
    row = ("bidmc", "ppg", "open", "bidmc01", "01", "wfdb", 125.0, 10.0, {}, "waveform", "bronze://bidmc/bidmc01.dat", 12, "a" * 64)
    uri = row[10]
    assert LocalStorage(Path(tmp_path)).path(uri).name == "bidmc01.dat"


def test_processing_errors_do_not_persist_absolute_data_roots(tmp_path):
    settings = Settings(bronze_root=tmp_path / "bronze", silver_root=tmp_path / "silver")
    error = FileNotFoundError(str(settings.bronze_root / "bidmc" / "missing.hea"))
    message = _catalog_safe_error(error, settings)
    assert str(tmp_path) not in message
    assert "<configured-data-root>" in message
