import csv
import gzip
import hashlib
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest
import soundfile as sf
import wfdb
from PIL import Image

from thesis_ingest.gold.records import _audio_gold, _image_gold, _ppg_gold
from thesis_ingest.silver.adapters.datasets import (
    BIDMCAdapter,
    BUTPPGAdapter,
    ICBHIAdapter,
    VitalDBAdapter,
)
from thesis_ingest.silver.models import BronzeFileRef, BronzeRecord
from thesis_ingest.silver.transforms.audio import preprocess_audio
from thesis_ingest.silver.transforms.images import standardize_grayscale


def _file(path: Path, role: str, file_id: str) -> BronzeFileRef:
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    return BronzeFileRef(file_id, f"bronze://fixture/{path.name}", digest, role, str(path))


def _record(dataset: str, modality: str, record_id: str, patient_id: str | None, files, attrs=None):
    return BronzeRecord(dataset, record_id, patient_id, modality, attrs or {}, {}, tuple(files))


def _context(root: Path):
    return {"run_id": "fixture-run", "params_hash": "a" * 64,
            "processed_at": "2026-01-01T00:00:00+00:00",
            "staging_root": str(root), "silver_uri_prefix": "silver://fixture/run"}


def test_wfdb_ppg_adapter_preserves_source_labels_and_signal_units(tmp_path):
    signal = np.sin(np.arange(1000) * (2 * np.pi * 1.2 / 125))
    wfdb.wrsamp("test", fs=125, units=["mV"], sig_name=["PLETH"],
                p_signal=signal[:, None], write_dir=str(tmp_path))
    files = [_file(tmp_path / "test.hea", "ppg_header", "1"),
             _file(tmp_path / "test.dat", "ppg_waveform", "2")]
    attrs = {"quality_label": 1, "reference_hr_bpm": 72}
    record = replace(
        _record("bidmc", "ppg", "test", "subject1", files, attrs),
        subject_attributes={"quality_label": 0, "reference_hr_bpm": 110},
    )
    params = {"processing_version": "v1", "low_hz": 0.5, "high_hz": 8.0,
              "target_fs": 100, "min_segment_s": 1.0}
    result = BIDMCAdapter().transform(record, params, _context(tmp_path))
    assert result.entities
    assert result.entities[0].units == "mV"
    assert result.entities[0].fs_silver == 100
    assert result.entities[0].metadata["quality_label"] == 1
    assert result.entities[0].metadata["reference_hr_bpm"] == 72


def test_packed_butppg_fingerprint_tracks_decoded_waveform(tmp_path, monkeypatch):
    header = tmp_path / "test.hea"
    payload = tmp_path / "test.dat"
    header.touch()
    payload.write_bytes(b"same digital samples")
    files = [_file(header, "ppg_header", "1"), _file(payload, "ppg_waveform", "2")]
    params = {"processing_version": "v1", "low_hz": 0.5, "high_hz": 8.0,
              "target_fs": None, "min_segment_s": 1.0}
    original = np.sin(np.arange(300) / 5)

    def fingerprint(record_id, values):
        decoded = SimpleNamespace(
            fs=30, sig_name=[""] * 300, units=["a.u."] * 300,
            p_signal=values[None, :], file_name=["test.dat"] * 300,
        )
        monkeypatch.setattr(wfdb, "rdrecord", lambda *args, **kwargs: decoded)
        record = _record("butppg", "ppg", record_id, record_id, files)
        result = BUTPPGAdapter().transform(record, params, _context(tmp_path))
        return result.entities[0].metadata["packed_waveform_sha256"]

    assert fingerprint("a", original) == fingerprint("b", original.copy())
    assert fingerprint("a", original) != fingerprint("b", original * 2)


def test_vitaldb_missing_rows_split_without_collapsing_timestamps(tmp_path):
    path = tmp_path / "track.csv.gz"
    with gzip.open(path, "wt", newline="") as handle:
        handle.write("Time,PLETH\n0,0.2\n0.1,nan\n0.2,0.4\n")
    record = _record("vitaldb", "ppg", "case1_tid1", "1", [_file(path, "waveform", "1")])
    params = {"processing_version": "v1", "low_hz": 0.2, "high_hz": 4.0,
              "target_fs": None, "min_segment_s": 0.05}
    result = VitalDBAdapter().transform(record, params, _context(tmp_path))
    assert len(result.entities) == 2
    assert [entity.metrics["segment_start_s"] for entity in result.entities] == [0.0, 0.2]
    assert all(entity.metrics["source_gap_fraction"] > 0 for entity in result.entities)


def test_vitaldb_waveform_grid_preserves_blank_sample_positions(tmp_path):
    path = tmp_path / "track.csv"
    path.write_text("Time,PLETH\n0,0.2\n0.1,0.3\n,\n,0.4\n0.4,0.5\n", encoding="utf-8")
    record = _record("vitaldb", "ppg", "case1_tid1", "1", [_file(path, "waveform", "1")])
    params = {"processing_version": "v1", "low_hz": 0.2, "high_hz": 4.0,
              "target_fs": None, "min_segment_s": 0.05}
    result = VitalDBAdapter().transform(record, params, _context(tmp_path))
    assert [entity.n_samples for entity in result.entities] == [2, 2]
    np.testing.assert_allclose([entity.metrics["segment_start_s"] for entity in result.entities], [0, 0.3])


def test_audio_preprocessing_preserves_channels_and_amplitude():
    time = np.arange(8000) / 8000
    samples = np.column_stack((0.2 * np.sin(2 * np.pi * 100 * time),
                               0.4 * np.sin(2 * np.pi * 200 * time)))
    output, rate, metrics = preprocess_audio(samples, 8000)
    assert output.shape == samples.shape
    assert rate == 8000
    assert np.max(np.abs(output[:, 0])) == pytest.approx(0.2, abs=1e-5)
    assert np.max(np.abs(output[:, 1])) == pytest.approx(0.4, abs=1e-5)
    assert metrics["normalized"] is False


def test_icbhi_adapter_emits_channels_as_distinct_entities(tmp_path):
    path = tmp_path / "101_1b1_Al_sc_Meditron.wav"
    samples = np.column_stack((np.sin(np.arange(4000) / 10) * 0.2,
                               np.cos(np.arange(4000) / 12) * 0.4)).astype("float32")
    sf.write(path, samples, 4000, subtype="FLOAT")
    annotation = tmp_path / "101_1b1_Al_sc_Meditron.txt"
    annotation.write_text("0 0.5 1 0\n0.5 1 0 1\n", encoding="utf-8")
    record = _record("icbhi", "audio", path.stem,
                     "101", [_file(path, "audio", "1"), _file(annotation, "annotation", "2")])
    params = {"processing_version": "v1", "target_fs": None,
              "low_hz": None, "high_hz": None, "min_segment_s": 0.1}
    result = ICBHIAdapter().transform(record, params, _context(tmp_path))
    assert [entity.channel_name for entity in result.entities] == ["channel_1", "channel_2"]
    assert result.annotations[0]["crackles"] == 1
    assert result.annotations[1]["wheezes"] == 1


def test_palette_and_sixteen_bit_images_decode_without_clipping():
    palette = Image.new("P", (2, 1))
    palette.putdata([0, 1])
    palette.putpalette([0, 0, 0, 255, 255, 255] + [0] * (768 - 6))
    gray, info = standardize_grayscale(palette)
    assert gray.tolist() == [[0, 255]]
    assert info["palette_decoded"] is True
    wide, wide_info = standardize_grayscale(np.array([[0, 65535]], dtype=np.uint16))
    assert wide.dtype == np.uint16
    assert wide_info["bit_depth"] == 16
    assert wide.tolist() == [[0, 65535]]


def test_ppg_gold_keeps_targets_out_of_feature_table(tmp_path):
    artifact = tmp_path / "silver.csv"
    artifact.write_text("timestamp_s,PLETH\n" + "".join(f"{i / 4},{np.sin(i / 4)}\n" for i in range(16)), encoding="utf-8")
    features = tmp_path / "features.csv"
    result = _ppg_gold("record1", artifact, features,
                       {"sampling_rate_hz": 4}, {"quality_label": 1, "reference_hr_bpm": 70}, 1.0)
    with features.open(newline="") as handle:
        rows = list(csv.DictReader(handle))
    with (tmp_path / result["targets_csv"]).open(newline="") as handle:
        targets = list(csv.DictReader(handle))
    assert len(rows) == len(targets) == 4
    assert "quality_label" not in rows[0]
    assert targets[0]["quality_label"] == "1"


def test_audio_and_image_gold_emit_separate_targets_and_box_status(tmp_path):
    audio_path = tmp_path / "audio.wav"
    frames = np.column_stack((np.sin(np.arange(12000) / 10) * 0.2,
                              np.cos(np.arange(12000) / 12) * 0.4)).astype("float32")
    sf.write(audio_path, frames, 4000, subtype="FLOAT")
    annotation_path = tmp_path / "annotations.csv"
    annotation_path.write_text("start_s,end_s,cycle_label,crackles,wheezes\n0,1,,1,0\n", encoding="utf-8")
    result = _audio_gold("audio1", audio_path, tmp_path / "audio-features.csv",
                         {"sampling_rate_hz": 4000, "audio_invalid_intervals": [[1.1, 1.4]]},
                         {"diagnosis": "COPD", "subject_info": {"Murmur": "Unknown", "Outcome": "Normal"}},
                         [{"start_s": 0, "end_s": 1, "crackles": 1, "wheezes": 0}], 1.0)
    with (tmp_path / result["features_csv"]).open(newline="") as handle:
        features = next(csv.DictReader(handle))
    with (tmp_path / result["targets_csv"]).open(newline="") as handle:
        targets, unlabelled = csv.DictReader(handle)
    assert "diagnosis" not in features
    assert "murmur" not in features and "outcome" not in features
    assert len(result["feature_schema"]["features_per_channel"]) == 17
    assert "channel_2_rms" in features
    assert targets["diagnosis"] == "COPD"
    assert targets["murmur"] == "Unknown"
    assert targets["outcome"] == "Normal"
    assert targets["crackle_cycle_count"] == "1"
    assert targets["wheeze_cycle_count"] == "0"
    assert unlabelled["crackle_cycle_count"] == unlabelled["wheeze_cycle_count"] == ""
    with (tmp_path / result["window_validity_csv"]).open(newline="") as handle:
        assert [(row["valid"], row["reason"]) for row in csv.DictReader(handle)] == [
            ("1", ""), ("0", "invalid_source_samples"), ("1", ""),
        ]

    image_path = tmp_path / "image.png"
    Image.fromarray(np.arange(64, dtype=np.uint16).reshape(8, 8) * 1000).save(image_path)
    image_result = _image_gold("image1", image_path, tmp_path / "gold-image",
                               {"bounding_boxes": [{"x": 1, "y": 2, "w": 3, "h": 4, "finding_label": "Nodule"}]},
                               224, "v1")
    assert image_result["mask_artifact"] is None
    assert image_result["mask_status"] == "source_has_boxes_only"
    assert image_result["annotations_csv"] == "bounding-boxes.csv"


def test_gold_boxes_follow_decoded_pixels_and_integer_padding(tmp_path):
    source = tmp_path / "source.png"
    Image.new("L", (8, 5), 255).save(source)
    attrs = {
        "original_width": 2048, "original_height": 1024,
        "bounding_boxes": [
            {"x": 0, "y": 0, "w": 8, "h": 5},
            {"x": -1, "y": 0, "w": 2, "h": 1},
            {"x": float("nan"), "y": 0, "w": 2, "h": 1},
        ],
    }
    gold = tmp_path / "gold"
    result = _image_gold("record", source, gold, attrs, 9, "v1")
    geometry = result["feature_schema"]["geometry"]
    assert geometry["source_size"] == [8, 5]
    assert geometry["resized_size"] == [9, 6]
    assert geometry["padding_origin_xy"] == [0, 1]
    assert result["feature_schema"]["bounding_box_counts"] == {"declared": 3, "accepted": 1, "rejected": 2}
    with Image.open(gold / result["model_image"]) as image:
        assert image.getbbox() == (0, 1, 9, 7)
    with (gold / result["annotations_csv"]).open(newline="") as handle:
        box, = csv.DictReader(handle)
    assert [float(box[key]) for key in ("model_x_px", "model_y_px", "model_width_px", "model_height_px")] == [0, 1, 9, 6]
