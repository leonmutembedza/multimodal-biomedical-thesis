import csv
import gzip
from pathlib import Path

import numpy as np
import soundfile as sf
import wfdb
from PIL import Image

from thesis_ingest.processing.modalities import build_gold_record, process_silver_record


def _wfdb_files(root: Path, record_id: str = "signal01") -> list[tuple[str, Path]]:
    root.mkdir(parents=True, exist_ok=True)
    signal = np.column_stack((np.arange(32), np.sin(np.arange(32)) * 10)).astype(float)
    wfdb.wrsamp(record_id, fs=8, units=["mV", "mV"], sig_name=["PLETH", "RESP"],
                p_signal=signal, write_dir=str(root))
    return [("ppg_header" if path.suffix == ".hea" else "ppg_waveform", path)
            for path in sorted(root.iterdir()) if path.suffix in {".hea", ".dat"}]


def test_wfdb_silver_and_ppg_gold_are_modality_aware(tmp_path):
    bronze = tmp_path / "bronze"
    silver, gold = tmp_path / "silver", tmp_path / "gold"
    files = _wfdb_files(bronze)
    result = process_silver_record("butppg", "signal01", "ppg", files, silver)
    assert result["sampling_rate_hz"] == 8
    assert result["channels"] == ["PLETH", "RESP"]
    assert result["quality_flags"]["valid"] is True
    next_version = process_silver_record("butppg", "signal01", "ppg", files, silver, "v2")
    assert next_version["artifact_path"].startswith("versions/v2/")
    assert (silver / "butppg" / result["artifact_path"]).is_file()
    assert (silver / "butppg" / next_version["artifact_path"]).is_file()
    attrs = {"quality_label": 1, "reference_hr_bpm": 72}
    gold_result = build_gold_record("butppg", "signal01", "ppg", silver, gold,
                                    result, attrs, "subject01", "v1", ppg_window_s=1)
    assert gold_result["window_count"] == 4
    assert gold_result["labels"] == attrs
    with (gold / "butppg" / gold_result["gold_artifact_path"]).open(newline="") as handle:
        rows = list(csv.DictReader(handle))
    assert len(rows) == 4
    assert "PLETH_rms" in rows[0]


def test_butppg_preserves_ppg_ecg_and_acc_as_separate_native_rate_signals(tmp_path):
    bronze = tmp_path / "bronze"
    bronze.mkdir()
    files = []
    for role, suffix, rate in (("ppg", "PPG", 10), ("ecg", "ECG", 20), ("acc", "ACC", 5)):
        record_id = f"123001_{suffix}"
        signal = np.column_stack((np.sin(np.arange(30)), np.cos(np.arange(30))))
        wfdb.wrsamp(record_id, fs=rate, units=["mV", "mV"], sig_name=[f"{role}_x", f"{role}_y"],
                    p_signal=signal, write_dir=str(bronze))
        files.extend([(f"{role}_header", bronze / f"{record_id}.hea"),
                      (f"{role}_waveform", bronze / f"{record_id}.dat")])
    silver, gold = tmp_path / "silver", tmp_path / "gold"
    result = process_silver_record("butppg", "123001", "ppg", files, silver)
    assert set(result["signal_artifacts"]) == {"ppg", "ecg", "acc"}
    assert result["signal_artifacts"]["ecg"]["sampling_rate_hz"] == 20
    gold_result = build_gold_record("butppg", "123001", "ppg", silver, gold,
                                    result, {"quality_label": 1}, "123", "v1", ppg_window_s=1)
    assert set(gold_result["signal_feature_artifacts"]) == {"ppg", "ecg", "acc"}
    for rel in gold_result["signal_feature_artifacts"].values():
        assert (gold / "butppg" / rel).is_file()


def test_vitaldb_gzip_csv_silver_streams_and_counts_missing(tmp_path):
    path = tmp_path / "track.csv"
    with gzip.open(path, "wt", newline="") as handle:
        handle.write("Time,PLETH\n0,0.2\n0.1,nan\n0.2,0.4\n")
    result = process_silver_record("vitaldb", "case1_tid1", "ppg", [("waveform", path)], tmp_path / "silver")
    assert result["n_samples"] == 3
    assert result["n_missing_values"] == 1
    assert result["sampling_rate_hz"] == 10
    assert result["quality_flags"]["valid"] is False


def test_audio_silver_annotations_and_gold_features(tmp_path):
    bronze = tmp_path / "bronze"
    bronze.mkdir()
    wav_path = bronze / "101_1b1_Al_sc_Meditron.wav"
    time = np.arange(2000) / 2000
    sf.write(wav_path, (0.3 * np.sin(2 * np.pi * 120 * time)).astype("float32"), 2000)
    annotation = bronze / "101_1b1_Al_sc_Meditron.txt"
    annotation.write_text("0.0 0.5 1 0\n0.5 1.0 0 1\n", encoding="utf-8")
    files = [("audio", wav_path), ("annotation", annotation)]
    silver, gold = tmp_path / "silver", tmp_path / "gold"
    result = process_silver_record("icbhi", "101_1b1_Al_sc_Meditron", "audio", files, silver)
    assert result["n_annotations"] == 2
    assert result["n_crackle_cycles"] == 1
    assert result["n_wheeze_cycles"] == 1
    attrs = {"diagnosis": "COPD"}
    gold_result = build_gold_record("icbhi", "101_1b1_Al_sc_Meditron", "audio", silver, gold,
                                    result, attrs, "101", "v1", audio_window_s=0.25)
    assert gold_result["window_count"] == 4
    with (gold / "icbhi" / gold_result["gold_artifact_path"]).open(newline="") as handle:
        rows = list(csv.DictReader(handle))
    assert rows[0]["diagnosis"] == "COPD"
    assert "spectral_centroid_hz" in rows[0]


def test_circor_segmentation_and_murmur_targets_reach_gold(tmp_path):
    bronze = tmp_path / "bronze"
    bronze.mkdir()
    wav_path = bronze / "50782_AV.wav"
    sf.write(wav_path, np.zeros(12000, dtype="float32"), 4000)
    annotation = bronze / "50782_AV.txt"
    annotation.write_text("0.0 0.2 1\n0.2 0.5 2\n0.5 0.8 3\n", encoding="utf-8")
    silver, gold = tmp_path / "silver", tmp_path / "gold"
    result = process_silver_record("circor", "50782_AV", "audio",
                                   [("audio", wav_path), ("annotation", annotation)], silver)
    attrs = {"subject_info": {"Murmurs": "Present", "Murmurs_Location": "AV"}}
    gold_result = build_gold_record("circor", "50782_AV", "audio", silver, gold,
                                    result, attrs, "50782", "v1", audio_window_s=0.5)
    assert gold_result["labels"] == {"murmur": "Present", "murmur_location": "AV"}
    with (gold / "circor" / gold_result["gold_artifact_path"]).open(newline="") as handle:
        rows = list(csv.DictReader(handle))
    assert rows[0]["cycle_labels"] == "1|2"


def test_float_audio_keeps_source_precision_in_silver(tmp_path):
    bronze = tmp_path / "bronze"
    bronze.mkdir()
    path = bronze / "float.wav"
    samples = np.linspace(-1.2, 1.2, 1000, dtype=np.float32)
    sf.write(path, samples, 1000, subtype="FLOAT")
    result = process_silver_record("icbhi", "float_record", "audio", [("audio", path)], tmp_path / "silver")
    assert result["artifact_format"] == "wav"
    silver_path = tmp_path / "silver" / "icbhi" / result["artifact_path"]
    assert sf.info(silver_path).subtype == "FLOAT"
    copied, _ = sf.read(silver_path, dtype="float32")
    assert np.allclose(copied, samples)


def test_image_silver_and_gold_preserve_source_and_make_model_input(tmp_path):
    bronze = tmp_path / "bronze"
    bronze.mkdir()
    image_path = bronze / "image.png"
    pixels = np.arange(80, dtype=np.uint8).reshape(8, 10)
    Image.fromarray(pixels).save(image_path)
    silver, gold = tmp_path / "silver", tmp_path / "gold"
    result = process_silver_record("nih_cxr14", "image", "image", [("image", image_path)], silver)
    assert result["width_px"] == 10 and result["height_px"] == 8
    gold_result = build_gold_record("nih_cxr14", "image", "image", silver, gold,
                                    result, {"finding_labels": ["Atelectasis"]}, "subject1", "v1")
    model_image = gold / "nih_cxr14" / gold_result["model_image_path"]
    assert Image.open(model_image).size == (224, 224)
    assert gold_result["labels"] == ["Atelectasis"]
    assert (silver / "nih_cxr14" / result["artifact_path"]).exists()
