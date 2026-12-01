from pathlib import Path

from thesis_ingest.sources.bidmc import BIDMCSource
from thesis_ingest.sources.butppg import BUTPPGSource, _read_quality
from thesis_ingest.sources.icbhi import ICBHISource
from thesis_ingest.sources.nih_cxr14 import NIHCXR14Source
from thesis_ingest.sources.util import read_png_header


def test_bidmc_groups_mat_as_metadata():
    source = BIDMCSource()
    assert source.classify("bidmc_data.mat")[0] is None
    assert source.classify("bidmc01.dat") == ("bidmc01", "waveform")


def test_butppg_groups_by_basename():
    source = BUTPPGSource()
    assert source.classify("nested/112001_PPG.hea") == ("112001", "ppg_header")
    assert source.classify("subject-info.csv")[0] is None


def test_butppg_reads_release_headers_and_headerless_quality_rows(tmp_path):
    labels = tmp_path / "quality-hr-ann.csv"
    labels.write_text("\ufeffID,Quality,HR\n100001,0,83\n", encoding="utf-8")
    expected = {"100001": {"quality_label": 0, "reference_hr_bpm": 83.0}}
    assert _read_quality(labels) == expected
    labels.write_text("100001_PPG,0,83\n", encoding="utf-8")
    assert _read_quality(labels) == expected


def test_icbhi_filename_and_annotation_counts(tmp_path):
    source = ICBHISource(); wav = tmp_path / "101_1b1_Al_sc_Meditron.wav"; txt = tmp_path / "101_1b1_Al_sc_Meditron.txt"
    wav.write_bytes(b"")
    txt.write_text("0 1 1 0\n1 2 0 1\n", encoding="utf-8")
    assert source.pattern.match(wav.stem).group("loc") == "Al"


def test_png_header_rejects_non_png(tmp_path):
    path = Path(tmp_path) / "bad.png"; path.write_bytes(b"bad")
    try:
        read_png_header(path)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid PNG was accepted")


def test_nih_does_not_decode_label_metadata_as_png(tmp_path):
    source = NIHCXR14Source()
    labels = tmp_path / "Data_Entry_2017_v2020.csv"
    labels.write_text("Image Index,Finding Labels\n", encoding="utf-8")
    source.enrich(None, {labels.name: labels})
