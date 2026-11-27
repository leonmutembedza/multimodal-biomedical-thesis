import pytest

from thesis_ingest.dashboard_api import layer_file_path, layer_records


@pytest.mark.parametrize("uri", [
    "bronze://bidmc/record.csv",
    "silver://other/versions/v2/record.csv",
    "silver://bidmc/../outside.csv",
    "silver://bidmc/versions%5coutside.csv",
    "silver://bidmc//absolute.csv",
])
def test_layer_file_path_rejects_invalid_uris_before_catalog_access(uri):
    with pytest.raises(ValueError):
        layer_file_path("silver", "bidmc", uri)


def test_layer_file_path_rejects_unknown_layer():
    with pytest.raises(ValueError, match="silver or gold"):
        layer_file_path("bronze", "bidmc", "bronze://bidmc/file.csv")


def test_layer_records_rejects_unknown_layer():
    with pytest.raises(ValueError, match="silver or gold"):
        layer_records("bronze", "bidmc")
