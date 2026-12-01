from __future__ import annotations

import importlib.util

import numpy as np
import pytest

from thesis_ingest.silver.adapters.datasets import CirCorAdapter
from thesis_ingest.silver.dq import DQEngine
from thesis_ingest.silver.models import (
    BronzeFileRef,
    BronzeRecord,
    DQResult,
    EntityResult,
)
from thesis_ingest.silver.transforms.audio import preprocess_audio
from thesis_ingest.silver.transforms.images import standardize_grayscale
from thesis_ingest.silver.transforms.signals import preprocess_signal, valid_segments


def test_signal_gap_splitting_and_preprocessing():
    samples = np.sin(np.arange(1250) * (2 * np.pi / 125))
    samples[400:410] = np.nan
    segments = valid_segments(samples, fs=125, min_segment_s=1)
    assert [len(segment) for segment in segments] == [400, 840]
    output = preprocess_signal(samples, 125, target_fs=100, min_segment_s=1)
    assert len(output) == 2
    assert all(fs == 100 and np.isfinite(signal).all() for signal, fs, _ in output)


def test_audio_transform_preserves_channels_amplitude_and_resamples():
    time = np.arange(8000) / 8000
    tone = np.sin(2 * np.pi * 100 * time)
    samples = np.column_stack((0.2 * tone, 0.6 * tone))
    output, rate, metrics = preprocess_audio(samples, 8000, 4000, 50, 1800)
    assert output.shape == (4000, 2)
    assert rate == 4000
    assert metrics["normalized"] is False
    assert metrics["n_channels"] == 2
    np.testing.assert_allclose(output[:, 1], 3 * output[:, 0], atol=1e-6)
    assert np.max(np.abs(output[400:-400, 0])) == pytest.approx(0.2, rel=0.02)


def test_image_transform_produces_gray_uint8():
    pixels = np.zeros((3, 4, 3), dtype=np.uint8)
    pixels[:, :, 0] = 255
    gray, metrics = standardize_grayscale(pixels)
    assert gray.shape == (3, 4)
    assert gray.dtype == np.uint8
    assert metrics["width"] == 4
    assert metrics["bit_depth"] == 8


def test_dq_engine_applies_dataset_rule_dimensions_and_thresholds():
    engine = DQEngine()
    passing = EntityResult([], [DQResult("entity", "sqi_minimum", "accuracy", "warn", True, 0.8)])
    failing = EntityResult([], [DQResult("entity", "sqi_minimum", "accuracy", "warn", True, 0.1)])
    assert engine.evaluate("bidmc", passing).dq_results[0].passed
    evaluated = engine.evaluate("bidmc", failing)
    assert not evaluated.dq_results[0].passed
    assert evaluated.dq_results[0].dimension == "accuracy"
    assert not evaluated.quarantine_reason


@pytest.mark.parametrize("dataset_id", ["bidmc", "butppg", "vitaldb", "circor", "icbhi", "nih_cxr14"])
def test_each_dataset_rule_file_has_unique_valid_rules(dataset_id):
    rules = DQEngine().rules(dataset_id)
    ids = [item["id"] for item in rules]
    assert len(ids) == len(set(ids))
    assert all(item["dimension"] in {"completeness", "validity", "consistency", "uniqueness", "accuracy"} for item in rules)
    assert all(item["severity"] in {"warn", "error"} for item in rules)


def test_error_severity_rule_quarantines_entity():
    result = EntityResult([], [DQResult("entity", "not_flatline", "validity", "error", False, 1.0)])
    evaluated = DQEngine().evaluate("bidmc", result)
    assert evaluated.quarantine_reason == ["not_flatline"]


def test_silver_api_trigger_targets_silver_airflow_dag(monkeypatch):
    from thesis_ingest import dashboard_api

    captured = {}

    def fake_request(url, payload, method):
        captured.update(url=url, body=payload, method=method)
        return {"dag_run_id": "manual__test"}

    monkeypatch.setattr(dashboard_api, "_airflow_json_request", fake_request)
    result = dashboard_api.airflow_trigger("bidmc", "silver", execution_mode="spark", spark_master="local[*]")
    assert result["dag_run_id"] == "manual__test"
    assert captured["url"].endswith("/dags/thesis_silver/dagRuns")
    assert captured["method"] == "POST"
    import json

    conf = json.loads(captured["body"])["conf"]
    assert conf["dataset"] == "bidmc"
    assert conf["executor"] == "spark"
    assert conf["spark_master"] == "local[*]"


def test_audio_discovery_keeps_only_audio_and_merges_circor_patient_txt(tmp_path):
    patient_info = tmp_path / "50782.txt"
    patient_info.write_text("50782 1 4000\n#Murmur: Unknown\n#Outcome: Normal\n#Age: Child\n", encoding="utf-8")
    audio = tmp_path / "50782_AV.wav"
    audio.write_bytes(b"fixture")
    files = (
        BronzeFileRef("1", "bronze://circor/50782.txt", "a" * 64, "annotation", str(patient_info)),
        BronzeFileRef("2", "bronze://circor/50782_AV.wav", "b" * 64, "audio", str(audio)),
    )
    recording = BronzeRecord("circor", "50782_AV", "50782", "audio", {}, {}, files)
    metadata_record = BronzeRecord("circor", "_metadata", None, "audio", {}, {}, (files[0],))
    result = CirCorAdapter().discover([recording, metadata_record])
    assert len(result) == 1
    assert result[0].subject_attributes["murmur"] == "Unknown"
    assert result[0].subject_attributes["outcome"] == "Normal"


@pytest.mark.skipif(
    any(importlib.util.find_spec(name) is None for name in ("pyspark", "pandas", "pyarrow")),
    reason="Spark parity requires the project's spark extra",
)
def test_bidmc_local_and_spark_transform_parity(tmp_path):
    import wfdb

    from thesis_ingest.silver.backends import LocalBackend, SparkBackend

    signal = np.sin(np.arange(2500) * (2 * np.pi * 1.2 / 125)).astype(np.float32)
    wfdb.wrsamp("test", fs=125, units=["mV"], sig_name=["PLETH"], p_signal=signal[:, None], write_dir=str(tmp_path))
    header = tmp_path / "test.hea"
    waveform = tmp_path / "test.dat"
    files = (
        BronzeFileRef("10", "bronze://bidmc/test.hea", "a" * 64, "header", str(header)),
        BronzeFileRef("11", "bronze://bidmc/test.dat", "b" * 64, "waveform", str(waveform)),
    )
    record = BronzeRecord("bidmc", "test", "1", "ppg", {}, {}, files)
    params = {"processing_version": "test", "low_hz": 0.5, "high_hz": 8.0,
              "target_fs": None, "min_segment_s": 1.0}
    context = {"run_id": "test-run", "params_hash": "c" * 64,
               "processed_at": "2026-01-01T00:00:00+00:00"}
    local = LocalBackend(1).run([record], "bidmc", params, context, DQEngine())[0]
    spark = SparkBackend("local[2]", 2, 1)
    try:
        frame = spark.run([record], "bidmc", params, context)
        results, _, _ = spark.collect_sidecars(frame, "bidmc")
        distributed = results[0]
        assert len(local.entities) == len(distributed.entities)
        assert [entity.n_samples for entity in local.entities] == [entity.n_samples for entity in distributed.entities]
        assert [item.rule_id for item in local.dq_results] == [item.rule_id for item in distributed.dq_results]
    finally:
        spark.close()
