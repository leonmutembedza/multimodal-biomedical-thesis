"""Gold-layer feature, target, and annotation artifacts by modality."""

from __future__ import annotations

import csv
import math
import re
import shutil
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import numpy as np
import soundfile as sf
from PIL import Image

from thesis_ingest.core.hashing import sha256
from thesis_ingest.gold import AUDIO_WINDOW_S, IMAGE_SIZE, PPG_WINDOW_S
from thesis_ingest.gold.validation import SIGNAL_MASK_COLUMNS, validate_gold_artifacts
from thesis_ingest.storage import LocalStorage


def _safe_id(record_id: str) -> str:
    if not record_id or record_id in {".", ".."} or Path(record_id).name != record_id or "/" in record_id or "\\" in record_id:
        raise ValueError(f"unsafe source record id: {record_id!r}")
    return re.sub(r"[^A-Za-z0-9_.-]", "_", record_id)


def _safe_version(version: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", version):
        raise ValueError(f"unsafe processing version: {version!r}")
    return version


def _atomic_csv(path: Path, header: list[str], rows: Iterable[Iterable[Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    part = path.with_suffix(path.suffix + ".part")
    with part.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(header)
        writer.writerows(rows)
    part.replace(path)


def _metric(name: str, value: float | None, status: str, **details: Any) -> dict[str, Any]:
    return {"name": name, "value": value, "status": status, "details": details}


def _read_annotations(path: Path | None) -> list[dict[str, Any]]:
    if path is None:
        return []
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def _ppg_gold(
    record_id: str, artifact: Path, output: Path, metadata: dict[str, Any], attrs: dict[str, Any],
    window_s: float,
) -> dict[str, Any]:
    with artifact.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        columns = reader.fieldnames or []
        channels = [column for column in columns if column != "timestamp_s"]
        if not channels:
            raise ValueError(f"{record_id}: Silver PPG has no channel columns")
        rate = float(metadata.get("sampling_rate_hz") or 0)
        if rate <= 0 or not math.isfinite(rate):
            raise ValueError(f"{record_id}: invalid PPG sampling rate {rate!r}")
        samples_per_window = max(1, round(rate * window_s))
        output.parent.mkdir(parents=True, exist_ok=True)
        part = output.with_suffix(output.suffix + ".part")
        windows = 0
        base = ["source_record_id", "window_index", "start_s", "end_s", "n_samples", "sampling_rate_hz"]
        feature_names = [f"{channel}_{suffix}" for channel in channels for suffix in ("mean", "std", "rms", "min", "max", "peak_to_peak", "zero_crossing_rate", "peak_count", "peak_rate_bpm", "dominant_rate_bpm")]
        targets_path = output.with_name(f"{output.stem}-targets.csv")
        targets_part = targets_path.with_suffix(targets_path.suffix + ".part")
        mask_path = output.with_name(f"{output.stem}-sample-mask.csv")
        mask_part = mask_path.with_suffix(".csv.part")
        input_rows = next_mask_index = 0
        with (
            part.open("w", newline="", encoding="utf-8") as out_handle,
            targets_part.open("w", newline="", encoding="utf-8") as target_handle,
            mask_part.open("w", newline="", encoding="utf-8") as mask_handle,
        ):
            writer = csv.writer(out_handle)
            writer.writerow([*base, *feature_names])
            target_writer = csv.writer(target_handle)
            target_writer.writerow(["source_record_id", "window_index", "quality_label", "reference_hr_bpm"])
            mask_writer = csv.writer(mask_handle)
            mask_writer.writerow(SIGNAL_MASK_COLUMNS)
            buffer: list[tuple[float, list[float]]] = []
            previous_time: float | None = None

            def mark(count: int, reason: str = "") -> None:
                nonlocal next_mask_index
                if count:
                    mask_writer.writerow([
                        record_id, next_mask_index, next_mask_index + count,
                        windows if not reason else None, int(not reason), reason,
                    ])
                    next_mask_index += count

            def emit(reason: str = "short_before_gap") -> None:
                nonlocal windows
                if len(buffer) != samples_per_window:
                    mark(len(buffer), reason)
                    buffer.clear()
                    return
                values = np.asarray([row[1] for row in buffer], dtype=np.float64)
                features: list[float] = []
                for channel_index in range(len(channels)):
                    series = values[:, channel_index]
                    if not len(series):
                        features.extend([""] * 10)
                        continue
                    zcr = float(np.count_nonzero(np.diff(np.signbit(series))) / max(len(series) - 1, 1))
                    threshold = float(np.median(series) + 0.25 * np.std(series))
                    peaks = [index for index in range(1, len(series) - 1)
                             if series[index] >= threshold and series[index] > series[index - 1]
                             and series[index] >= series[index + 1]]
                    refractory = max(1, round(rate * 0.3))
                    accepted = []
                    for peak in peaks:
                        if not accepted or peak - accepted[-1] >= refractory:
                            accepted.append(peak)
                    peak_rate = 60.0 * (len(accepted) - 1) * rate / (accepted[-1] - accepted[0]) if len(accepted) > 1 else 0.0
                    spectrum = np.abs(np.fft.rfft(series - np.mean(series)))
                    freqs = np.fft.rfftfreq(len(series), d=1.0 / rate) if rate > 0 else np.zeros(len(spectrum))
                    pulse_band = (freqs >= 0.5) & (freqs <= 5.0)
                    dominant_rate = float(freqs[pulse_band][np.argmax(spectrum[pulse_band])] * 60.0) if np.any(pulse_band) else 0.0
                    features.extend([float(np.mean(series)), float(np.std(series)), float(np.sqrt(np.mean(series ** 2))), float(np.min(series)), float(np.max(series)), float(np.ptp(series)), zcr, len(accepted), peak_rate, dominant_rate])
                writer.writerow([record_id, windows, buffer[0][0], buffer[-1][0], len(buffer), rate, *features])
                target_writer.writerow([record_id, windows, attrs.get("quality_label"), attrs.get("reference_hr_bpm")])
                mark(len(buffer))
                windows += 1
                buffer.clear()

            for row in reader:
                input_rows += 1
                try:
                    time_s = float(row["timestamp_s"])
                    values = [float(row[column]) if (row.get(column) or "").strip() else math.nan for column in channels]
                except (TypeError, ValueError, KeyError):
                    emit()
                    mark(1, "invalid_sample")
                    previous_time = None
                    continue
                expected_dt = 1.0 / rate if rate > 0 else 0.0
                if (not math.isfinite(time_s) or not all(math.isfinite(value) for value in values)
                        or (previous_time is not None and (time_s <= previous_time or time_s - previous_time > expected_dt * 1.5))):
                    emit()
                    previous_time = None
                    if not math.isfinite(time_s) or not all(math.isfinite(value) for value in values):
                        mark(1, "invalid_sample")
                        continue
                buffer.append((time_s, values))
                previous_time = time_s
                if len(buffer) >= samples_per_window:
                    emit()
            emit("short_tail")
        mask_part.replace(mask_path)
        if windows:
            part.replace(output)
            targets_part.replace(targets_path)
        else:
            part.unlink()
            targets_part.unlink()
    return {"window_count": windows, "features_csv": output.name, "targets_csv": targets_path.name,
            "sample_mask_csv": mask_path.name, "silver_sample_rows": input_rows,
            "samples_per_window": samples_per_window,
            "feature_schema": {"kind": "ppg_time_windows", "window_s": window_s, "overlap": 0,
                               "feature_names": feature_names, "target_columns": ["quality_label", "reference_hr_bpm"],
                               "target_artifact": targets_path.name}}


def _audio_subject_targets(attrs: dict[str, Any]) -> dict[str, str]:
    subject_info = attrs.get("subject_info")
    values = {**attrs}
    if isinstance(subject_info, dict):
        values.update({str(key).strip().lower().replace(" ", "_"): value
                       for key, value in subject_info.items()})
    aliases = {
        "murmur": ("murmur", "murmurs"),
        "murmur_location": ("murmur_locations", "murmurs_locations", "murmur_location", "murmurs_location"),
        "most_audible": ("most_audible_location", "most_audible"),
        "outcome": ("outcome",),
    }
    labels = {}
    for label, keys in aliases.items():
        for key in (*keys, label):
            value = values.get(key)
            if isinstance(value, str) and value.strip().lower() not in {"", "na", "nan"}:
                labels[label] = value.strip()
                break
    return labels


def _audio_gold(
    record_id: str, artifact: Path, output: Path, metadata: dict[str, Any], attrs: dict[str, Any],
    annotations: list[dict[str, Any]], window_s: float,
) -> dict[str, Any]:
    output.parent.mkdir(parents=True, exist_ok=True)
    part = output.with_suffix(output.suffix + ".part")
    targets_path = output.with_name("targets.csv")
    targets_part = targets_path.with_suffix(targets_path.suffix + ".part")
    validity_path = output.with_name("window-validity.csv")
    validity_part = validity_path.with_suffix(".csv.part")
    windows = 0
    channel_features = [
        "mean", "std", "rms", "peak", "crest_factor", "mean_absolute_amplitude",
        "waveform_length", "zero_crossing_rate", "spectral_centroid_hz",
        "spectral_bandwidth_hz", "spectral_rolloff_85_hz", "spectral_flatness",
        "spectral_entropy", "relative_power_20_150", "relative_power_150_500",
        "relative_power_500_1500", "relative_power_1500_4000",
    ]
    subject_targets = _audio_subject_targets(attrs)
    timed_annotations = [row for row in annotations if not row.get("exclusion_reason")
                         and float(row["end_s"]) > float(row["start_s"])]
    target_columns = ["diagnosis", "murmur", "outcome", "quality_label", "cycle_count",
                      "crackle_cycle_count", "wheeze_cycle_count", "cycle_labels"]
    sampling_rate = int(metadata.get("sampling_rate_hz") or 0)
    invalid_intervals = metadata.get("audio_invalid_intervals") or []
    window_index = 0
    with (
        sf.SoundFile(artifact) as audio,
        part.open("w", newline="", encoding="utf-8") as handle,
        targets_part.open("w", newline="", encoding="utf-8") as target_handle,
        validity_part.open("w", newline="", encoding="utf-8") as validity_handle,
    ):
        sampling_rate = audio.samplerate
        count = max(1, round(window_s * sampling_rate))
        writer = csv.writer(handle)
        target_writer = csv.writer(target_handle)
        validity_writer = csv.writer(validity_handle)
        channel_names = [f"channel_{index + 1}" for index in range(audio.channels)]
        feature_names = [f"{channel}_{feature}" for channel in channel_names for feature in channel_features]
        base_columns = ["source_record_id", "window_index", "start_s", "end_s", "n_samples", "sampling_rate_hz"]
        writer.writerow([*base_columns, *feature_names])
        target_writer.writerow([*base_columns, *target_columns])
        validity_writer.writerow([*base_columns, "valid", "reason"])
        while True:
            block = audio.read(count, dtype="float32", always_2d=True)
            if not len(block):
                break
            start_s = window_index * count / sampling_rate
            end_s = start_s + len(block) / sampling_rate
            row_context = [record_id, window_index, start_s, end_s, len(block), sampling_rate]
            overlaps_gap = any(float(interval[0]) < end_s and float(interval[1]) > start_s
                               for interval in invalid_intervals if len(interval) >= 2)
            validity_writer.writerow([*row_context, int(not overlaps_gap), "invalid_source_samples" if overlaps_gap else ""])
            if overlaps_gap:
                window_index += 1
                continue
            selected = [row for row in timed_annotations if float(row["start_s"]) < end_s and float(row["end_s"]) > start_s]
            cycle_labels = sorted({str(row.get("cycle_label", "")) for row in selected if row.get("cycle_label")})
            respiratory = [row for row in selected if {"crackles", "wheezes"} & row.keys()]
            respiratory_counts = []
            for label in ("crackles", "wheezes"):
                flags = [str(row.get(label)) for row in respiratory]
                respiratory_counts.append(flags.count("1") if flags and all(flag in {"0", "1"} for flag in flags) else None)
            feature_values: list[float] = []
            for channel_index in range(block.shape[1]):
                signal = block[:, channel_index].astype(np.float64)
                mean = float(np.mean(signal))
                centered = signal - mean
                rms = float(np.sqrt(np.mean(signal ** 2)))
                peak = float(np.max(np.abs(signal)))
                absolute_mean = float(np.mean(np.abs(signal)))
                windowed = centered * np.hanning(len(centered))
                power = np.abs(np.fft.rfft(windowed)) ** 2
                frequencies = np.fft.rfftfreq(len(signal), d=1 / sampling_rate)
                total_power = float(np.sum(power))
                if total_power > 0:
                    centroid = float(np.sum(frequencies * power) / total_power)
                    bandwidth = float(np.sqrt(np.sum(((frequencies - centroid) ** 2) * power) / total_power))
                    cumulative = np.cumsum(power)
                    rolloff_index = min(int(np.searchsorted(cumulative, total_power * 0.85)), len(frequencies) - 1)
                    rolloff = float(frequencies[rolloff_index])
                    positive_power = power[power > 0]
                    flatness = float(np.exp(np.mean(np.log(positive_power))) / max(float(np.mean(power)), 1e-15)) if positive_power.size else 0.0
                    probabilities = power / total_power
                    entropy = float(-np.sum(probabilities[probabilities > 0] * np.log(probabilities[probabilities > 0])) / max(math.log(len(probabilities)), 1e-15))
                else:
                    centroid = bandwidth = rolloff = flatness = entropy = 0.0
                energies = [float(np.sum(power[(frequencies >= low) & (frequencies < min(high, sampling_rate / 2))]) / max(total_power, 1e-15))
                            for low, high in ((20, 150), (150, 500), (500, 1500), (1500, 4000))]
                feature_values.extend([
                    mean, float(np.std(signal)), rms, peak, peak / rms if rms else 0.0,
                    absolute_mean, float(np.sum(np.abs(np.diff(signal)))),
                    float(np.count_nonzero(np.diff(np.signbit(signal))) / max(len(signal) - 1, 1)),
                    centroid, bandwidth, rolloff, flatness, entropy, *energies,
                ])
            writer.writerow([*row_context, *feature_values])
            target_writer.writerow([
                *row_context, attrs.get("diagnosis"), subject_targets.get("murmur"),
                subject_targets.get("outcome"), attrs.get("quality_label"),
                len(selected) if timed_annotations else None, *respiratory_counts, "|".join(cycle_labels),
            ])
            windows += 1
            window_index += 1
    part.replace(output)
    targets_part.replace(targets_path)
    validity_part.replace(validity_path)
    if not windows:
        raise ValueError(f"{record_id}: no Gold audio windows could be produced")
    return {"window_count": windows, "features_csv": output.name, "targets_csv": targets_path.name,
            "window_validity_csv": validity_path.name,
            "feature_schema": {"kind": "audio_time_frequency_windows", "window_s": window_s,
                               "overlap": 0, "channel_count": len(channel_names),
                               "feature_count_per_channel": len(channel_features),
                               "features_per_channel": channel_features,
                               "feature_columns": feature_names, "target_columns": target_columns,
                               "target_artifact": targets_path.name,
                               "spectral_bands_hz": [[20, 150], [150, 500], [500, 1500], [1500, 4000]]}}


def _image_gold(record_id: str, artifact: Path, output_dir: Path, attrs: dict[str, Any], image_size: int, version: str) -> dict[str, Any]:
    output_dir.mkdir(parents=True, exist_ok=True)
    image_output = output_dir / "image-224.png"
    part = image_output.with_suffix(".png.part")
    from thesis_ingest.silver.transforms.images import standardize_grayscale

    with Image.open(artifact) as image:
        source_mode = image.mode
        source_pixels, source_metrics = standardize_grayscale(image)
        if source_pixels.dtype == np.uint16:
            model_pixels = np.rint(source_pixels.astype(np.float64) / 257.0).astype(np.uint8)
            model_intensity_policy = "fixed_full_range_uint16_to_uint8"
        else:
            model_pixels = source_pixels
            model_intensity_policy = "preserve_uint8"
        model_image = Image.fromarray(model_pixels)
        source_width, source_height = model_image.size
        scale = min(image_size / source_width, image_size / source_height)
        resized_width = max(1, round(source_width * scale))
        resized_height = max(1, round(source_height * scale))
        pad_x, pad_y = (image_size - resized_width) // 2, (image_size - resized_height) // 2
        scale_x, scale_y = resized_width / source_width, resized_height / source_height
        resized = Image.new("L", (image_size, image_size))
        resized.paste(
            model_image.resize((resized_width, resized_height), Image.Resampling.LANCZOS),
            (pad_x, pad_y),
        )
        pixels = np.asarray(resized, dtype=np.float32) / 255.0
        resized.save(part, format="PNG", optimize=True)
    part.replace(image_output)
    hist, _ = np.histogram(pixels, bins=16, range=(0, 1), density=False)
    hist = (hist / max(int(np.sum(hist)), 1)).tolist()
    labels = attrs.get("finding_labels", [])
    if isinstance(labels, str):
        labels = [label for label in labels.split("|") if label]
    features_path = output_dir / "features.csv"
    header = ["source_record_id", "width_px", "height_px", "pixel_mean_0_1", "pixel_std_0_1", *[f"histogram_{i:02d}" for i in range(16)]]
    _atomic_csv(features_path, header, [[record_id, image_size, image_size, float(np.mean(pixels)), float(np.std(pixels)), *hist]])
    targets_path = output_dir / "targets.csv"
    _atomic_csv(targets_path,
                ["source_record_id", "finding_labels", "patient_age", "patient_gender", "view_position", "follow_up",
                 "pixel_spacing_x", "pixel_spacing_y"],
                [[record_id, "|".join(map(str, labels)), attrs.get("patient_age"), attrs.get("patient_gender"),
                  attrs.get("view_position"), attrs.get("follow_up"), attrs.get("pixel_spacing_x"),
                  attrs.get("pixel_spacing_y")]])
    annotations_path = None
    boxes = attrs.get("bounding_boxes")
    accepted_boxes = 0
    if isinstance(boxes, list) and boxes:
        annotations_path_obj = output_dir / "bounding-boxes.csv"
        normalized_rows = []
        for index, box in enumerate(boxes):
            if not isinstance(box, dict):
                continue
            normalized = {str(key).strip().lower().replace(" ", "_").replace("[", "").replace("]", ""): value for key, value in box.items()}
            try:
                x = float(normalized.get("x", normalized.get("bbox_x")))
                y = float(normalized.get("y", normalized.get("bbox_y")))
                width = float(normalized.get("w", normalized.get("width", normalized.get("bbox_width"))))
                height = float(normalized.get("h", normalized.get("height", normalized.get("bbox_height"))))
            except (TypeError, ValueError):
                continue
            if not all(math.isfinite(value) for value in (x, y, width, height)):
                continue
            if x < 0 or y < 0 or width <= 0 or height <= 0 or x + width > source_width or y + height > source_height:
                continue
            label = next((value for key, value in normalized.items() if "finding" in key or "label" in key), "")
            normalized_rows.append([record_id, index, label, x, y, width, height,
                                    x / source_width, y / source_height,
                                    width / source_width, height / source_height,
                                    source_width, source_height,
                                    x * scale_x + pad_x, y * scale_y + pad_y, width * scale_x, height * scale_y,
                                    image_size, image_size, "source_and_padded_model_pixel_coordinates"])
        if normalized_rows:
            _atomic_csv(annotations_path_obj,
                        ["source_record_id", "annotation_index", "finding_label", "x_px", "y_px", "width_px", "height_px",
                         "x_norm", "y_norm", "width_norm", "height_norm", "source_width_px", "source_height_px",
                         "model_x_px", "model_y_px", "model_width_px", "model_height_px", "model_width", "model_height", "coordinate_space"],
                        normalized_rows)
            annotations_path = annotations_path_obj.name
            accepted_boxes = len(normalized_rows)
    declared_boxes = len(boxes) if isinstance(boxes, list) else 0
    mask_status = (
        "source_has_boxes_only" if accepted_boxes else
        "source_boxes_rejected" if declared_boxes else "no_pixel_level_mask_annotation"
    )
    return {"window_count": 1, "model_image": image_output.name,
            "model_image_path": (Path("versions") / _safe_version(version) / "records" / _safe_id(record_id) / image_output.name).as_posix(),
            "features_csv": features_path.name, "targets_csv": targets_path.name, "labels": labels,
            "annotations_csv": annotations_path,
            "mask_artifact": None,
            "mask_status": mask_status,
            "feature_schema": {"kind": "image_224_grayscale", "shape": [image_size, image_size, 1],
                               "pixel_dtype": "uint8", "pixel_range": [0, 255],
                               "input_scaling": "divide by 255 when loading",
                               "source_mode": source_mode, "source_bit_depth": source_metrics["bit_depth"],
                               "model_intensity_policy": model_intensity_policy,
                               "geometry": {
                                   "source_size": [source_width, source_height],
                                   "resized_size": [resized_width, resized_height],
                                   "scale_xy": [scale_x, scale_y],
                                   "padding_origin_xy": [pad_x, pad_y],
                                   "box_coordinates": "decoded_source_image_pixel_edges",
                               },
                               "bounding_box_counts": {"declared": declared_boxes, "accepted": accepted_boxes,
                                                       "rejected": declared_boxes - accepted_boxes},
                               "target_columns": ["finding_labels", "patient_age", "patient_gender", "view_position", "follow_up", "pixel_spacing_x", "pixel_spacing_y"],
                               "target_artifact": targets_path.name,
                               "annotations_csv": annotations_path,
                               "mask_status": mask_status,
                               "features": header[3:]}}


def build_gold_record(
    dataset_id: str,
    record_id: str,
    modality: str,
    silver_root: Path,
    gold_root: Path,
    metadata: dict[str, Any],
    attrs: dict[str, Any],
    subject_id: str | None,
    version: str,
    ppg_window_s: float = PPG_WINDOW_S,
    audio_window_s: float = AUDIO_WINDOW_S,
    image_size: int = IMAGE_SIZE,
    silver_fallback_roots: tuple[Path, ...] = (),
) -> dict[str, Any]:
    """Create compact, subject-split Gold features appropriate to each modality."""
    safe_id = _safe_id(record_id)
    artifact_rel = metadata.get("artifact_path")
    if not artifact_rel:
        raise ValueError(f"{record_id}: Silver record has no artifact path")
    silver_storage = LocalStorage(silver_root, silver_fallback_roots, scheme="silver")
    silver_inputs: dict[str, dict[str, Any]] = {}

    def resolve_input(relative: str, role: str) -> Path:
        uri = silver_storage.uri(dataset_id, relative)
        path = silver_storage.resolve(uri)
        if uri not in silver_inputs:
            silver_inputs[uri] = {"uri": uri, "role": role, "sha256": sha256(path)}
        return path

    version = _safe_version(version)
    output_dir = gold_root / dataset_id / "versions" / version / "records" / safe_id
    annotation_rel = metadata.get("annotations_path")
    temporal_annotations = (
        resolve_input(annotation_rel, "annotations") if annotation_rel and modality in {"ppg", "audio"} else None
    )
    if modality == "ppg":
        signal_artifacts = metadata.get("signal_artifacts")
        if not isinstance(signal_artifacts, dict) or not signal_artifacts:
            signal_artifacts = {"ppg": {"artifact_path": artifact_rel, "sampling_rate_hz": metadata.get("sampling_rate_hz")}}
        feature_artifacts = {}
        target_artifacts = {}
        per_signal_schema = {}
        sample_masks = {}
        excluded_signals = []
        windows = 0
        primary_result = None
        for signal_role, signal_metadata in signal_artifacts.items():
            if not isinstance(signal_metadata, dict) or not signal_metadata.get("artifact_path"):
                continue
            signal_path = resolve_input(signal_metadata["artifact_path"], "signal")
            output_name = f"features-{_safe_id(str(signal_role))}.csv"
            signal_result = _ppg_gold(
                safe_id, signal_path, output_dir / output_name,
                {**metadata, **signal_metadata}, attrs, ppg_window_s,
            )
            sample_masks[str(signal_role)] = {
                "path": (Path("versions") / version / "records" / safe_id / signal_result["sample_mask_csv"]).as_posix(),
                "silver_sample_rows": signal_result["silver_sample_rows"],
                "window_count": signal_result["window_count"],
                "samples_per_window": signal_result["samples_per_window"],
            }
            if not signal_result["window_count"]:
                excluded_signals.append(str(signal_role))
                continue
            feature_rel = (Path("versions") / version / "records" / safe_id / output_name).as_posix()
            feature_artifacts[str(signal_role)] = feature_rel
            target_artifacts[str(signal_role)] = (Path("versions") / version / "records" / safe_id / signal_result["targets_csv"]).as_posix()
            per_signal_schema[str(signal_role)] = signal_result["feature_schema"]
            windows += signal_result["window_count"]
            if signal_role == "ppg" or primary_result is None:
                primary_result = {**signal_result, "gold_artifact_path": feature_rel}
        if primary_result is None:
            raise ValueError(f"{record_id}: no Silver signal data was available for Gold")
        result = {
            **primary_result,
            "signal_feature_artifacts": feature_artifacts,
            "target_artifacts": target_artifacts,
            "window_count": windows,
            "feature_schema": {"kind": "ppg_multisignal", "window_s": ppg_window_s,
                               "signals": per_signal_schema,
                               "signal_feature_artifacts": feature_artifacts,
                               "target_artifacts": target_artifacts,
                               "sample_masks": sample_masks,
                               "signals_without_complete_windows": excluded_signals},
        }
    elif modality == "audio":
        artifact = resolve_input(artifact_rel, "audio")
        result = _audio_gold(safe_id, artifact, output_dir / "features.csv", metadata, attrs,
                             _read_annotations(temporal_annotations), audio_window_s)
    elif modality == "image":
        artifact = resolve_input(artifact_rel, "image")
        result = _image_gold(safe_id, artifact, output_dir, attrs, image_size, version)
        result["feature_schema"]["model_image_path"] = result["model_image_path"]
    else:
        raise ValueError(f"unsupported modality {modality!r} for {dataset_id}")
    features_rel = (Path("versions") / version / "records" / safe_id / result["features_csv"]).as_posix()
    labels = result.get("labels")
    if labels is None:
        labels = {key: attrs[key] for key in ("quality_label", "reference_hr_bpm", "finding_labels", "diagnosis") if key in attrs}
        if modality == "audio":
            labels.update(_audio_subject_targets(attrs))
    result.update({
        "gold_uri": f"gold://{dataset_id}/{result.get('gold_artifact_path', features_rel)}",
        "gold_artifact_path": result.get("gold_artifact_path", features_rel),
        "source_record_id": safe_id,
        "split": None,
        "subject_id": subject_id,
        "feature_version": version,
        "labels": labels,
        "quality_metrics": [
            _metric("feature_row_count", result["window_count"], "pass" if result["window_count"] else "fail"),
        ],
    })
    if result.get("targets_csv"):
        targets_rel = (Path("versions") / version / "records" / safe_id / result["targets_csv"]).as_posix()
        result["targets_artifact_path"] = targets_rel
        result["feature_schema"]["target_artifact"] = targets_rel
    if temporal_annotations is not None:
        annotations_output = output_dir / "source-annotations.csv"
        annotations_part = annotations_output.with_suffix(".csv.part")
        shutil.copyfile(temporal_annotations, annotations_part)
        annotations_part.replace(annotations_output)
        result["annotations_csv"] = annotations_output.name
    if result.get("annotations_csv"):
        annotations_rel = (Path("versions") / version / "records" / safe_id / result["annotations_csv"]).as_posix()
        result["annotation_artifact_path"] = annotations_rel
        result["feature_schema"]["annotations_csv"] = annotations_rel
    if result.get("window_validity_csv"):
        validity_rel = (Path("versions") / version / "records" / safe_id / result["window_validity_csv"]).as_posix()
        result["window_validity_artifact_path"] = validity_rel
        result["feature_schema"]["window_validity_artifact"] = validity_rel
    inventory = validate_gold_artifacts(gold_root / dataset_id, result)
    result["feature_schema"]["artifacts"] = inventory
    result["feature_schema"]["lineage"] = {
        "silver_inputs": list(silver_inputs.values()),
        "silver_run_id": metadata.get("silver_run_id"),
        "silver_run_provenance_uri": metadata.get("silver_run_provenance_uri"),
        "bronze_sources": metadata.get("bronze_sources", []),
        "dataset_metadata_sources": metadata.get("dataset_metadata_sources", []),
        "primary_bronze_uri": metadata.get("bronze_uri"),
        "packed_waveform_sha256": metadata.get("packed_waveform_sha256"),
    }
    result["quality_metrics"].append(_metric("gold_artifact_contract", len(inventory), "pass"))
    return result
