import gzip
import zipfile
from pathlib import Path

import httpx
import pytest

from thesis_ingest.config import Settings
from thesis_ingest.core.models import RecordPlan
from thesis_ingest.sources.base import IngestContext
from thesis_ingest.sources.bidmc import BIDMCSource
from thesis_ingest.sources.butppg import BUTPPGSource, _read_quality
from thesis_ingest.sources.icbhi import ICBHISource
from thesis_ingest.sources.nih_cxr14 import NIHCXR14Source
from thesis_ingest.sources.util import read_png_header
from thesis_ingest.sources.vitaldb import VitalDBSource
from thesis_ingest.storage import make_storage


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


@pytest.mark.parametrize("encoding", ["utf-8", "utf-8-sig"])
def test_vitaldb_matches_case_metadata(tmp_path, encoding):
    settings = Settings(bronze_root=tmp_path, local_bronze_root=tmp_path, vitaldb_max_tracks=1)
    meta = tmp_path / "vitaldb" / "meta"
    meta.mkdir(parents=True)
    (meta / "cases.csv").write_text("caseid,group\n1,A\n2,B\n", encoding=encoding)
    (meta / "trks.csv").write_text("caseid,tname,tid\n2,SNUADC/PLETH,test\n", encoding=encoding)
    with httpx.Client() as client:
        ctx = IngestContext(settings, client, make_storage(settings))
        source = VitalDBSource()
        source.prepare(ctx)
        _, track = source.plan(ctx)
    assert track.attrs["subject_info"] == {"caseid": "2", "group": "B"}
    assert {ref["role"] for ref in track.attrs["dataset_metadata_sources"]} == {"track_index", "case_metadata"}


@pytest.mark.parametrize("compressed", [False, True])
def test_vitaldb_track_stats_with_sparse_timestamps(tmp_path, compressed):
    path = tmp_path / "track.csv"
    data = b"Time,PLETH\n0,20\n0.1,NaN\n,\n,21\n0.4,22\n"
    path.write_bytes(gzip.compress(data) if compressed else data)
    track = RecordPlan("case1_test", "1", [], "csv")
    VitalDBSource().enrich(track, {"track.csv": path})
    assert track.native_format == ("csv.gz" if compressed else "csv")
    assert track.attrs == {"channels": ["PLETH"], "duration_s": 0.4, "sampling_rate_hz": 10,
                           "n_rows": 5, "n_missing": 2}


def test_icbhi_filename_and_annotation_counts(tmp_path):
    source = ICBHISource()
    wav = tmp_path / "101_1b1_Al_sc_Meditron.wav"
    txt = tmp_path / "101_1b1_Al_sc_Meditron.txt"
    wav.write_bytes(b"")
    txt.write_text("0 1 1 0\n1 2 0 1\n", encoding="utf-8")
    assert source.pattern.match(wav.stem).group("loc") == "Al"
    plan = type("Plan", (), {"attrs": {}})()
    source.enrich(plan, {wav.name: wav, txt.name: txt})
    assert plan.attrs["n_cycles"] == 2
    assert plan.attrs["n_crackle_cycles"] == 1
    assert plan.attrs["n_wheeze_cycles"] == 1


def _icbhi_context(tmp_path, source_path):
    settings = Settings(
        icbhi_source=source_path,
        bronze_root=tmp_path / "bronze",
        local_bronze_root=tmp_path / "bronze",
    )
    return IngestContext(settings, httpx.Client(), make_storage(settings))


def test_icbhi_zip_extracts_flattened_without_touching_input(tmp_path):
    archive_path = tmp_path / "icbhi.zip"
    wav_name = "101_1b1_Al_sc_Meditron.wav"
    annotation_name = "101_1b1_Al_sc_Meditron.txt"
    with zipfile.ZipFile(archive_path, "w") as archive:
        archive.writestr(f"audio/{wav_name}", b"wav-payload")
        archive.writestr(f"annotations/{annotation_name}", "0 1 1 0\n")
        archive.writestr("metadata/diagnosis.txt", "101 COPD\n")
        archive.writestr("metadata/demographic_info.txt", "Patient number,Age,Sex,Adult BMI (kg/m2),Child Weight (kg),Child Height (cm)\n101,63,M,27.5,NA,NA\n")
        archive.writestr("../../outside.wav", b"should be flattened")
    original = archive_path.read_bytes()

    source = ICBHISource()
    source.prepare(_icbhi_context(tmp_path, archive_path))

    bronze = tmp_path / "bronze" / "icbhi"
    assert (bronze / wav_name).read_bytes() == b"wav-payload"
    assert (bronze / "outside.wav").read_bytes() == b"should be flattened"
    assert archive_path.read_bytes() == original
    assert not (tmp_path / "outside.wav").exists()

    records = list(source.plan(_icbhi_context(tmp_path, archive_path)))
    record = next(plan for plan in records if plan.source_record_id == "101_1b1_Al_sc_Meditron")
    assert {file.role for file in record.files} == {"audio", "annotation"}
    assert record.attrs["diagnosis"] == "COPD"
    assert record.attrs["age"] == 63
    assert record.attrs["sex"] == "M"
    assert record.attrs["adult_bmi"] == 27.5
    assert {item["member"] for item in record.attrs["source_file_provenance"]} == {
        f"audio/{wav_name}",
        f"annotations/{annotation_name}",
    }
    assert all(
        item["source"] == "icbhi://input/icbhi.zip"
        and str(tmp_path) not in item["source"]
        for item in record.attrs["source_file_provenance"]
    )
    assert record.attrs["dataset_metadata_sources"][0]["source_member"]["member"] in {
        "metadata/diagnosis.txt",
        "metadata/demographic_info.txt",
    }


def test_icbhi_rejects_empty_source_instead_of_succeeding_with_zero_records(tmp_path):
    source_folder = tmp_path / "empty-icbhi"
    source_folder.mkdir()
    source = ICBHISource()

    with pytest.raises(FileNotFoundError, match="no recording WAVs"):
        source.prepare(_icbhi_context(tmp_path, source_folder))


def test_icbhi_refreshes_same_size_changed_member(tmp_path):
    archive_path = tmp_path / "icbhi.zip"
    stem = "101_1b1_Al_sc_Meditron"
    with zipfile.ZipFile(archive_path, "w") as archive:
        archive.writestr(f"audio/{stem}.wav", b"old")
    ctx = _icbhi_context(tmp_path, archive_path)
    source = ICBHISource()
    source.prepare(ctx)
    assert (tmp_path / "bronze" / "icbhi" / f"{stem}.wav").read_bytes() == b"old"

    with zipfile.ZipFile(archive_path, "w") as archive:
        archive.writestr(f"audio/{stem}.wav", b"new")
    source.prepare(ctx)
    assert (tmp_path / "bronze" / "icbhi" / f"{stem}.wav").read_bytes() == b"new"


def test_icbhi_rejects_windows_illegal_flattened_names():
    with pytest.raises(ValueError, match="unsafe ICBHI archive member"):
        ICBHISource._safe_basename("record:bad.wav")

def test_icbhi_plan_marks_missing_required_partner_as_file_failure(tmp_path):
    archive_path = tmp_path / "icbhi.zip"
    stem = "101_1b1_Al_sc_Meditron"
    with zipfile.ZipFile(archive_path, "w") as archive:
        archive.writestr(f"{stem}.wav", b"wav")
    source = ICBHISource()
    ctx = _icbhi_context(tmp_path, archive_path)
    source.prepare(ctx)

    record = next(plan for plan in source.plan(ctx) if plan.source_record_id == stem)
    missing = next(file for file in record.files if file.rel_path == f"{stem}.txt")
    assert missing.url is None
    assert missing.role == "annotation"
    with pytest.raises(FileNotFoundError):
        ctx.storage.resolve(ctx.storage.uri("icbhi", missing.rel_path))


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
