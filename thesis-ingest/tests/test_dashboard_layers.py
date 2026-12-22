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


def test_gold_preview_limits_rows_and_checks_registration(monkeypatch, tmp_path):
    from unittest.mock import MagicMock
    from thesis_ingest import dashboard_api as api

    db = MagicMock()
    monkeypatch.setattr(api, "connect", lambda _: db)
    result = db.__enter__.return_value.execute.return_value
    result.fetchone.return_value = None
    with pytest.raises(ValueError, match="Unknown Gold"):
        api.gold_feature_preview("bidmc", "gold://bidmc/unknown.csv")
    result.fetchone.return_value = ({},)
    path = tmp_path / "features.csv"
    path.write_text('window_index,"mean, mV"\n' + "1,0.25\n" * 51)
    monkeypatch.setattr(api, "layer_file_path", lambda *args: path)
    preview = api.gold_feature_preview("bidmc", "gold://bidmc/features.csv")
    assert preview["columns"] == ["window_index", "mean, mV"]
    assert preview["rows"] == [["1", "0.25"]] * 50
    assert preview["more"]
    with pytest.raises(ValueError, match="Invalid feature segment"):
        api.gold_feature_preview("bidmc", "gold://bidmc/features.csv", -1)
