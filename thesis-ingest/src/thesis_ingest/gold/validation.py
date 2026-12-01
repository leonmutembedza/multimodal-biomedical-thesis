"""Verify Gold data contracts and build the catalogued artifact inventory."""

import csv
import math
from collections import Counter
from collections.abc import Iterable
from itertools import zip_longest
from pathlib import Path
from typing import Any

from PIL import Image

from thesis_ingest.core.hashing import sha256
from thesis_ingest.storage import LocalStorage

WINDOW_COLUMNS = ["start_s", "end_s", "n_samples", "sampling_rate_hz"]
SIGNAL_MASK_COLUMNS = ["source_record_id", "row_start", "row_stop", "window_index", "valid", "reason"]
TARGET_CONTEXT = {"source_record_id", "window_index", *WINDOW_COLUMNS}
COUNT_TARGETS = {"cycle_count", "crackle_cycle_count", "wheeze_cycle_count"}
REQUIRED_TARGETS = {
    "butppg": ("quality_label", "reference_hr_bpm"),
    "circor": ("murmur", "outcome"),
}


def artifact_path(root: Path, relative: str) -> Path:
    path = root / relative
    if Path(relative).is_absolute() or "\\" in relative or ".." in Path(relative).parts:
        raise ValueError(f"Invalid artifact path: {relative}")
    if not path.resolve().is_relative_to(root.resolve()) or not path.is_file():
        raise ValueError(f"Missing artifact or path escapes dataset directory: {relative}")
    return path


def _describe(path: Path, relative: str, role: str, **details: Any) -> dict[str, Any]:
    return {"role": role, "path": relative, "size_bytes": path.stat().st_size,
            "sha256": sha256(path), **details}


def _validate_target(name: str, value: str, relative: str, row_number: int) -> None:
    if not value:
        return
    try:
        if name == "quality_label" and value not in {"0", "1"}:
            raise ValueError
        if name == "reference_hr_bpm" and not (math.isfinite(float(value)) and float(value) > 0):
            raise ValueError
        if name in COUNT_TARGETS and int(value) < 0:
            raise ValueError
        if name == "murmur" and value.lower() not in {"present", "absent", "unknown"}:
            raise ValueError
        if name == "outcome" and value.lower() not in {"normal", "abnormal"}:
            raise ValueError
    except ValueError as exc:
        raise ValueError(f"Invalid Gold target {name}: {relative}, row {row_number}") from exc


def _validate_pair(
    root: Path, record_id: str, feature_rel: str, target_rel: str,
    feature_columns: list[str], target_columns: list[str], kind: str,
) -> tuple[int, list[dict[str, Any]]]:
    feature_path, target_path = artifact_path(root, feature_rel), artifact_path(root, target_rel)
    if feature_path.samefile(target_path):
        raise ValueError("Gold features and targets must occupy distinct files")
    keys = ["source_record_id"] if kind == "image" else ["source_record_id", "window_index"]
    feature_context = ["width_px", "height_px"] if kind == "image" else WINDOW_COLUMNS
    target_context = WINDOW_COLUMNS if kind == "audio" else []
    feature_header = [*keys, *feature_context, *feature_columns]
    target_header = [*keys, *target_context, *target_columns]
    if len(set(feature_header)) != len(feature_header) or set(feature_header) & set(target_columns):
        raise ValueError(f"Gold feature schema has duplicate columns or includes targets: {feature_rel}")

    count, previous_index = 0, -1
    with (
        feature_path.open(newline="", encoding="utf-8") as features_file,
        target_path.open(newline="", encoding="utf-8") as targets_file,
    ):
        features, targets = csv.reader(features_file), csv.reader(targets_file)
        if next(features, None) != feature_header or next(targets, None) != target_header:
            raise ValueError(f"Gold CSV header differs from its declared schema: {feature_rel}")
        join_width = len(keys) + len(target_context)
        for count, (feature, target) in enumerate(zip_longest(features, targets), 1):
            if (feature is None or target is None or len(feature) != len(feature_header)
                    or len(target) != len(target_header) or feature[:join_width] != target[:join_width]
                    or feature[0] != record_id):
                raise ValueError(f"Gold feature/target rows do not reconcile: {feature_rel}, row {count}")
            if not all(math.isfinite(float(value)) for value in feature[len(keys):]):
                raise ValueError(f"Nonfinite Gold feature: {feature_rel}, row {count}")
            for name, value in zip(target_columns, target[join_width:], strict=True):
                _validate_target(name, value.strip(), target_rel, count)
            if len(keys) == 2:
                index = int(feature[1])
                if index <= previous_index:
                    raise ValueError(f"Gold window IDs are duplicated or unordered: {feature_rel}")
                previous_index = index

    return count, [
        _describe(feature_path, feature_rel, "features", rows=count, columns=feature_header),
        _describe(target_path, target_rel, "targets", rows=count, columns=target_header),
    ]


def _validate_signal_mask(root: Path, record_id: str, mask: dict, expected: int) -> dict[str, Any]:
    relative = mask["path"]
    path = artifact_path(root, relative)
    next_row = windows = rows = 0
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.reader(handle)
        if next(reader, None) != SIGNAL_MASK_COLUMNS:
            raise ValueError(f"Invalid signal sample mask header: {relative}")
        for rows, row in enumerate(reader, 1):
            source, start, stop, index, valid, reason = row
            start_row, stop_row = int(start), int(stop)
            if source != record_id or start_row != next_row or stop_row <= start_row:
                raise ValueError(f"Noncontiguous signal sample mask: {relative}, row {rows}")
            length = stop_row - start_row
            if valid == "1" and not reason and index == str(windows) and length == mask["samples_per_window"]:
                windows += 1
            elif valid != "0" or index or reason not in {"invalid_sample", "short_before_gap", "short_tail"}:
                raise ValueError(f"Invalid signal sample mask status: {relative}, row {rows}")
            next_row = stop_row
    if next_row != mask["silver_sample_rows"] or windows != mask["window_count"] or windows != expected:
        raise ValueError(f"Signal sample mask does not reconcile with inputs and features: {relative}")
    return _describe(path, relative, "signal_sample_mask", rows=rows, columns=SIGNAL_MASK_COLUMNS)


def _validate_box_projection(box: dict[str, str], geometry: dict, record_id: str) -> None:
    source_width, source_height = geometry["source_size"]
    scale_x, scale_y = geometry["scale_xy"]
    pad_x, pad_y = geometry["padding_origin_xy"]
    x, y, width, height = (float(box[key]) for key in ("x_px", "y_px", "width_px", "height_px"))
    if (box["source_record_id"] != record_id or
            [int(box["source_width_px"]), int(box["source_height_px"])] != [source_width, source_height] or
            not (0 <= x < x + width <= source_width and 0 <= y < y + height <= source_height)):
        raise ValueError(f"Gold box is outside its source image: {record_id}")
    expected = (x * scale_x + pad_x, y * scale_y + pad_y, width * scale_x, height * scale_y)
    keys = ("model_x_px", "model_y_px", "model_width_px", "model_height_px")
    if not all(math.isclose(float(box[key]), value, abs_tol=1e-8) for key, value in zip(keys, expected, strict=True)):
        raise ValueError(f"Gold box differs from the declared model image transform: {record_id}")


def validate_gold_artifacts(root: Path, row: dict[str, Any]) -> list[dict[str, Any]]:
    schema = row["feature_schema"]
    record_id = row["source_record_id"]
    inventory = []
    if schema["kind"] == "ppg_multisignal":
        count = 0
        signal_counts = {}
        for key, signal in schema["signals"].items():
            rows, files = _validate_pair(
                root, record_id, schema["signal_feature_artifacts"][key],
                schema["target_artifacts"][key], signal["feature_names"], signal["target_columns"], "ppg",
            )
            count += rows
            signal_counts[key] = rows
            inventory.extend(files)
        if (masks := schema.get("sample_masks")) is not None:
            if set(masks) != signal_counts.keys() | set(schema["signals_without_complete_windows"]):
                raise ValueError(f"Signal sample masks are missing or unexpected for {record_id}")
            inventory.extend(
                _validate_signal_mask(root, record_id, mask, signal_counts.get(key, 0))
                for key, mask in masks.items()
            )
    else:
        kind = "image" if "model_image_path" in row else "audio"
        count, inventory = _validate_pair(
            root, record_id, row["gold_artifact_path"], row["targets_artifact_path"],
            schema["features"] if kind == "image" else schema["feature_columns"],
            schema["target_columns"], kind,
        )
    if not count or count != row["window_count"]:
        raise ValueError(f"Gold row count differs from the declared count for {record_id}")

    if relative := row.get("window_validity_artifact_path"):
        path = artifact_path(root, relative)
        columns = ["source_record_id", "window_index", *WINDOW_COLUMNS, "valid", "reason"]
        features_path = artifact_path(root, row["gold_artifact_path"])
        with (
            path.open(newline="", encoding="utf-8") as handle,
            features_path.open(newline="", encoding="utf-8") as feature_handle,
        ):
            validity, features = csv.reader(handle), csv.reader(feature_handle)
            if next(validity, None) != columns:
                raise ValueError(f"Invalid audio window validity header: {relative}")
            next(features)
            rows = 0
            for rows, window in enumerate(validity, 1):
                if len(window) != len(columns) or window[:2] != [record_id, str(rows - 1)]:
                    raise ValueError(f"Invalid audio window validity row {rows}: {relative}")
                if window[-2:] == ["1", ""]:
                    feature = next(features, None)
                    if feature is None or feature[:len(columns) - 2] != window[:-2]:
                        raise ValueError(f"Valid audio window does not match features: {relative}, row {rows}")
                elif window[-2:] != ["0", "invalid_source_samples"]:
                    raise ValueError(f"Invalid audio window flag: {relative}, row {rows}")
            if next(features, None) is not None:
                raise ValueError(f"Audio windows missing validity rows: {relative}")
        inventory.append(_describe(path, relative, "window_validity", rows=rows, columns=columns))

    if model_rel := row.get("model_image_path"):
        model_path = artifact_path(root, model_rel)
        height, width, channels = schema["shape"]
        with Image.open(model_path) as model:
            if model.format != "PNG" or model.mode != "L" or channels != 1 or model.size != (width, height):
                raise ValueError(f"Gold model image differs from its declared schema: {model_rel}")
            model.load()
        inventory.append(_describe(model_path, model_rel, "model_image", shape=schema["shape"]))
    for field, role in (("annotation_artifact_path", "annotations"), ("mask_artifact", "mask")):
        if relative := row.get(field):
            path = artifact_path(root, relative)
            details = {}
            if role == "annotations":
                with path.open(newline="", encoding="utf-8") as handle:
                    reader = csv.reader(handle)
                    columns = next(reader, [])
                    if not columns or len(set(columns)) != len(columns):
                        raise ValueError(f"Invalid Gold annotation columns: {relative}")
                    rows = 0
                    for rows, record in enumerate(reader, 1):
                        if len(record) != len(columns):
                            raise ValueError(f"Invalid Gold annotation row {rows}: {relative}")
                        if geometry := schema.get("geometry"):
                            _validate_box_projection(dict(zip(columns, record, strict=True)), geometry, record_id)
                    details = {"rows": rows, "columns": columns}
                    if (box_counts := schema.get("bounding_box_counts")) and rows != box_counts["accepted"]:
                        raise ValueError(f"Gold bounding box counts do not match annotations: {relative}")
            inventory.append(_describe(path, relative, role, **details))
    return inventory


def verify_gold_inventory(storage: LocalStorage, dataset_id: str, schema: Any) -> list[str]:
    """Recheck recorded size and digest through the configured storage resolver."""
    inventory = schema.get("artifacts") if isinstance(schema, dict) else None
    if not isinstance(inventory, list) or not inventory:
        return ["No Gold artifact inventory is recorded for this version"]
    problems = []
    seen = set()
    for entry in inventory:
        try:
            relative = entry["path"]
            uri = storage.uri(dataset_id, relative)
            if uri in seen:
                raise ValueError(f"Duplicate artifact URI {uri}")
            seen.add(uri)
            path = storage.resolve(uri)
            if path.stat().st_size != entry["size_bytes"] or sha256(path) != entry["sha256"]:
                problems.append(f"Size or SHA-256 mismatch for {uri}")
        except (KeyError, TypeError, ValueError, OSError) as exc:
            problems.append(f"Cannot verify Gold inventory entry: {exc}")
    return problems


def gold_target_coverage(
    storage: LocalStorage, dataset_id: str, records: Iterable[tuple[str, Any]],
) -> dict[str, Any]:
    """Measure labelled rows and recordings from catalogue-backed target files."""
    denominators: Counter[str] = Counter()
    populated: Counter[str] = Counter()
    record_coverage: Counter[str] = Counter()
    record_count = target_files = target_rows = 0
    for record_id, schema in records:
        record_count += 1
        inventory = schema.get("artifacts", []) if isinstance(schema, dict) else []
        if not isinstance(inventory, list) or not all(isinstance(entry, dict) for entry in inventory):
            raise ValueError(f"{record_id}: invalid Gold artifact inventory")
        targets = [entry for entry in inventory if entry.get("role") == "targets"]
        if not targets:
            raise ValueError(f"{record_id}: no catalogued Gold target inventory")
        observed = set()
        for entry in targets:
            uri = storage.uri(dataset_id, entry["path"])
            path = storage.resolve(uri)
            if sha256(path) != entry["sha256"]:
                raise ValueError(f"Gold target SHA-256 mismatch: {uri}")
            target_files += 1
            with path.open(newline="", encoding="utf-8") as handle:
                reader = csv.reader(handle)
                header = next(reader, [])
                if header != entry["columns"]:
                    raise ValueError(f"Gold targets differ from the catalogued header: {uri}")
                columns = [(index, name) for index, name in enumerate(header) if name not in TARGET_CONTEXT]
                count = 0
                for count, values in enumerate(reader, 1):
                    if len(values) != len(header) or values[0] != record_id:
                        raise ValueError(f"Invalid Gold target row: {uri}, row {count}")
                    for index, name in columns:
                        denominators[name] += 1
                        value = values[index].strip()
                        _validate_target(name, value, uri, count)
                        if value:
                            populated[name] += 1
                            observed.add(name)
                if count != entry["rows"]:
                    raise ValueError(f"Gold targets differ from the catalogued row count: {uri}")
                target_rows += count
        record_coverage.update(observed)
    if not record_count:
        raise ValueError(f"No catalogued Gold records for {dataset_id}")
    return {
        "records": record_count, "target_files": target_files, "target_rows": target_rows,
        "targets": {
            name: {"rows": total, "populated_rows": populated[name], "populated_records": record_coverage[name]}
            for name, total in sorted(denominators.items())
        },
    }


def require_complete_targets(report: dict[str, Any], names: Iterable[str]) -> None:
    for name in names:
        target = report["targets"].get(name)
        if not target or target["populated_rows"] != report["target_rows"] or target["populated_records"] != report["records"]:
            raise ValueError(f"Required Gold target has incomplete coverage: {name}")


def verify_gold_publication(storage: LocalStorage, dataset_id: str, records: list[tuple[str, Any]]) -> None:
    if not records:
        raise ValueError(f"No Gold records available to publish for {dataset_id}")
    for record_id, schema in records:
        if problems := verify_gold_inventory(storage, dataset_id, schema):
            raise ValueError(f"{record_id}: {problems[0]}")
    if required := REQUIRED_TARGETS.get(dataset_id):
        require_complete_targets(gold_target_coverage(storage, dataset_id, records), required)
