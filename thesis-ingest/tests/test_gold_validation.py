import csv

import pytest
from PIL import Image

from thesis_ingest.gold.records import build_gold_record
from thesis_ingest.gold.validation import gold_target_coverage, validate_gold_artifacts
from thesis_ingest.storage import LocalStorage


def test_gold_contract_rejects_misaligned_targets_and_nonfinite_features(tmp_path):
    source = tmp_path / "silver" / "fixture" / "signal.csv"
    source.parent.mkdir(parents=True)
    source.write_text("timestamp_s,PPG\n0,0.2\n0.25,0.3\n0.5,0.4\n0.75,0.5\n")
    root = tmp_path / "gold" / "fixture"
    row = build_gold_record(
        "fixture", "record1", "ppg", tmp_path / "silver", tmp_path / "gold",
        {"artifact_path": "signal.csv", "sampling_rate_hz": 4}, {"quality_label": 1},
        "subject1", "v1", ppg_window_s=1,
    )
    inventory = row["feature_schema"]["artifacts"]
    assert [(item["role"], item["rows"]) for item in inventory] == [
        ("features", 1), ("targets", 1), ("signal_sample_mask", 1),
    ]
    assert all(len(item["sha256"]) == 64 for item in inventory)
    target_path = root / row["targets_artifact_path"]
    original = target_path.read_text()
    target_path.write_text(original.replace("record1,0", "record1,9"))
    with pytest.raises(ValueError, match="rows do not reconcile"):
        validate_gold_artifacts(root, row)
    target_path.write_text(original)

    feature_path = root / row["gold_artifact_path"]
    with feature_path.open(newline="") as handle:
        header, data = list(csv.reader(handle))
    data[-1] = "NaN"
    with feature_path.open("w", newline="") as handle:
        csv.writer(handle).writerows([header, data])
    with pytest.raises(ValueError, match="Nonfinite Gold feature"):
        validate_gold_artifacts(root, row)


def test_target_coverage_counts_binary_zero_and_rejects_invalid_values(tmp_path):
    source = tmp_path / "silver" / "fixture" / "signal.csv"
    source.parent.mkdir(parents=True)
    source.write_text("timestamp_s,PPG\n0,0.2\n0.25,0.3\n0.5,0.4\n0.75,0.5\n")
    root = tmp_path / "gold"
    args = ("fixture", "record1", "ppg", tmp_path / "silver", root,
            {"artifact_path": "signal.csv", "sampling_rate_hz": 4})
    row = build_gold_record(*args, {"quality_label": 0}, "subject1", "v1", ppg_window_s=1)
    coverage = gold_target_coverage(LocalStorage(root, scheme="gold"), "fixture", [("record1", row["feature_schema"])])
    assert coverage["target_rows"] == 1
    assert coverage["targets"]["quality_label"] == {"rows": 1, "populated_rows": 1, "populated_records": 1}
    assert coverage["targets"]["reference_hr_bpm"] == {"rows": 1, "populated_rows": 0, "populated_records": 0}
    with pytest.raises(ValueError, match="Invalid Gold target quality_label"):
        build_gold_record(*args, {"quality_label": 2}, "subject1", "v2", ppg_window_s=1)


def test_gold_resolves_companion_signals_across_roots_and_records_lineage(tmp_path):
    primary = tmp_path / "mount"
    fallback = tmp_path / "local"
    for root, name in ((primary, "a.csv"), (fallback, "b.csv")):
        target = root / "fixture" / name
        target.parent.mkdir(parents=True)
        target.write_text("timestamp_s,PPG\n0,0.2\n0.25,0.3\n0.5,0.4\n0.75,0.5\n")
    sources = [{"uri": "bronze://fixture/input.dat", "role": "waveform", "sha256": "a" * 64}]
    shared = [{"uri": "bronze://fixture/targets.csv", "role": "quality_targets", "sha256": "b" * 64}]
    row = build_gold_record(
        "fixture", "record1", "ppg", primary, tmp_path / "gold",
        {"artifact_path": "a.csv", "sampling_rate_hz": 4,
         "signal_artifacts": {"a": {"artifact_path": "a.csv"}, "b": {"artifact_path": "b.csv"}},
         "silver_run_id": "test-run", "bronze_sources": sources, "dataset_metadata_sources": shared},
        {}, "subject1", "v1", ppg_window_s=1, silver_fallback_roots=(fallback,),
    )
    lineage = row["feature_schema"]["lineage"]
    assert row["window_count"] == 2
    assert [item["uri"] for item in lineage["silver_inputs"]] == ["silver://fixture/a.csv", "silver://fixture/b.csv"]
    assert all(len(item["sha256"]) == 64 for item in lineage["silver_inputs"])
    assert lineage["silver_run_id"] == "test-run"
    assert lineage["bronze_sources"] == sources
    assert lineage["dataset_metadata_sources"] == shared


def test_ppg_sample_mask_accounts_for_fragments_invalid_rows_and_valid_windows(tmp_path):
    source = tmp_path / "silver" / "fixture" / "signal.csv"
    source.parent.mkdir(parents=True)
    source.write_text(
        "timestamp_s,PPG\n0,0.2\n0.25,\n0.5,0.3\n0.75,0.5\n1,0.6\n1.25,0.3\n1.5,0.5\n",
    )
    root = tmp_path / "gold" / "fixture"
    row = build_gold_record(
        "fixture", "record1", "ppg", tmp_path / "silver", tmp_path / "gold",
        {"artifact_path": "signal.csv", "sampling_rate_hz": 4}, {}, "subject1", "v1", ppg_window_s=1,
    )
    mask = row["feature_schema"]["sample_masks"]["ppg"]
    path = root / mask["path"]
    with path.open(newline="") as handle:
        rows = list(csv.DictReader(handle))
    assert [(x["row_start"], x["row_stop"], x["window_index"], x["valid"], x["reason"]) for x in rows] == [
        ("0", "1", "", "0", "short_before_gap"),
        ("1", "2", "", "0", "invalid_sample"),
        ("2", "6", "0", "1", ""),
        ("6", "7", "", "0", "short_tail"),
    ]
    path.write_text(path.read_text().replace("record1,6,7", "record1,5,7"))
    with pytest.raises(ValueError, match="Noncontiguous signal sample mask"):
        validate_gold_artifacts(root, row)


def test_image_validation_rejects_a_misaligned_model_box(tmp_path):
    source = tmp_path / "silver" / "fixture" / "image.png"
    source.parent.mkdir(parents=True)
    Image.new("L", (8, 5), 255).save(source)
    root = tmp_path / "gold" / "fixture"
    row = build_gold_record(
        "fixture", "record1", "image", tmp_path / "silver", tmp_path / "gold",
        {"artifact_path": "image.png"}, {"bounding_boxes": [{"x": 1, "y": 2, "w": 3, "h": 1}]},
        "subject1", "v1", image_size=9,
    )
    path = root / row["annotation_artifact_path"]
    with path.open(newline="") as handle:
        reader = csv.DictReader(handle)
        box, = reader
        columns = reader.fieldnames
    box["model_y_px"] = "0"
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        writer.writerow(box)
    with pytest.raises(ValueError, match="differs from the declared model image transform"):
        validate_gold_artifacts(root, row)
