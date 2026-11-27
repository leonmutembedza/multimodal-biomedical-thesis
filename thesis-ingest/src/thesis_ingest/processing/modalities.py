"""Modality-aware Silver normalization and Gold feature generation."""

from __future__ import annotations

import csv
import gzip
import math
import re
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import numpy as np
import soundfile as sf
import wfdb
from PIL import Image, ImageOps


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


def _input_files(files: list[tuple[str, Path]], suffixes: tuple[str, ...]) -> list[tuple[str, Path]]:
    return [(role, path) for role, path in files if path.suffix.lower() in suffixes and path.is_file()]


def _ppg_header(files: list[tuple[str, Path]]) -> Path | None:
    headers = _input_files(files, (".hea",))
    preferred = [(role, path) for role, path in headers if role in {"ppg_header", "header"} and not path.name.lower().endswith("n.hea")]
    return (preferred or headers)[0][1] if preferred or headers else None


def _process_ppg(
    record_id: str, files: list[tuple[str, Path]], out_dir: Path,
) -> dict[str, Any]:
    header_files = [(role, path) for role, path in _input_files(files, (".hea",))
                    if not path.name.lower().endswith("n.hea")]
    signal_artifacts: dict[str, dict[str, Any]] = {}
    if header_files:
        role_names = {"ppg_header": "ppg", "ecg_header": "ecg", "acc_header": "acc", "header": "ppg"}
        selected_headers = [(role_names[role], path) for role, path in header_files if role in role_names]
        if not selected_headers:
            header = _ppg_header(files)
            if header:
                selected_headers = [("ppg", header)]
        for signal_role, header in selected_headers:
            record = wfdb.rdrecord(str(header.with_suffix("")), physical=False)
            signal = record.d_signal if record.d_signal is not None else record.p_signal
            if signal is None or signal.ndim != 2:
                raise ValueError(f"{record_id}/{signal_role}: WFDB waveform is not a two-dimensional signal")
            sampling_rate = float(record.fs)
            if not math.isfinite(sampling_rate) or sampling_rate <= 0:
                raise ValueError(f"{record_id}/{signal_role}: invalid WFDB sampling rate")
            channels = [str(name or f"channel_{index}") for index, name in enumerate(record.sig_name)]
            artifact = out_dir / "signals" / f"{signal_role}.csv"
            finite_count = missing_count = 0

            def rows(signal=signal, sampling_rate=sampling_rate):
                nonlocal finite_count, missing_count
                for index, values in enumerate(signal):
                    clean = []
                    for value in values:
                        number = float(value)
                        if math.isfinite(number):
                            finite_count += 1
                            clean.append(number)
                        else:
                            missing_count += 1
                            clean.append("")
                    yield [index / sampling_rate, *clean]

            _atomic_csv(artifact, ["timestamp_s", *channels], rows())
            n_samples = int(signal.shape[0])
            signal_artifacts[signal_role] = {
                "artifact_path": artifact.relative_to(out_dir.parents[3]).as_posix(),
                "channels": channels, "sampling_rate_hz": sampling_rate,
                "duration_s": n_samples / sampling_rate, "n_samples": n_samples,
                "n_missing_values": missing_count,
            }
        primary_role = "ppg" if "ppg" in signal_artifacts else next(iter(signal_artifacts), None)
        if primary_role is None:
            raise FileNotFoundError(f"{record_id}: no usable WFDB signal headers found")
        primary = signal_artifacts[primary_role]
        artifact = out_dir.parents[3] / primary["artifact_path"]
        channels = primary["channels"]
        sampling_rate = primary["sampling_rate_hz"]
        n_samples = primary["n_samples"]
        missing_count = sum(item["n_missing_values"] for item in signal_artifacts.values())
        finite_count = sum(item["n_samples"] * len(item["channels"]) - item["n_missing_values"] for item in signal_artifacts.values())
        duration = primary["duration_s"]
    else:
        csv_sources = _input_files(files, (".csv",))
        if not csv_sources:
            raise FileNotFoundError(f"{record_id}: no WFDB header or VitalDB waveform CSV in bronze")
        _, source = next(((role, path) for role, path in csv_sources if role in {"waveform", "waveform_csv", "ppg_waveform"}), csv_sources[0])
        artifact = out_dir / "signals.csv"
        channels: list[str] = []
        n_samples = missing_count = finite_count = 0
        first_time: float | None = None
        last_time: float | None = None
        with source.open("rb") as probe:
            compressed = probe.read(2) == b"\x1f\x8b"
        opener = gzip.open if compressed else open
        part = artifact.with_suffix(".csv.part")
        artifact.parent.mkdir(parents=True, exist_ok=True)
        with opener(source, "rt", encoding="utf-8-sig", errors="replace", newline="") as source_handle, part.open("w", newline="", encoding="utf-8") as output_handle:
            reader = csv.reader(source_handle)
            source_header = next(reader, [])
            channels = [name.strip() or f"channel_{i}" for i, name in enumerate(source_header[1:])]
            writer = csv.writer(output_handle)
            writer.writerow(["timestamp_s", *channels])
            for row in reader:
                if not row:
                    continue
                try:
                    timestamp = float(row[0])
                except (ValueError, IndexError):
                    continue
                if not math.isfinite(timestamp):
                    continue
                first_time = timestamp if first_time is None else first_time
                last_time = timestamp
                values = []
                for cell in row[1:len(channels) + 1]:
                    try:
                        value = float(cell)
                    except ValueError:
                        value = math.nan
                    if math.isfinite(value):
                        finite_count += 1
                        values.append(value)
                    else:
                        missing_count += 1
                        values.append("")
                if len(values) < len(channels):
                    missing_count += len(channels) - len(values)
                    values.extend([""] * (len(channels) - len(values)))
                writer.writerow([timestamp, *values])
                n_samples += 1
        part.replace(artifact)
        duration = max(0.0, (last_time or 0) - (first_time or 0))
        sampling_rate = (n_samples - 1) / duration if n_samples > 1 and duration > 0 else 0.0
        signal_artifacts["ppg"] = {
                "artifact_path": artifact.relative_to(out_dir.parents[3]).as_posix(),
            "channels": channels, "sampling_rate_hz": sampling_rate,
            "duration_s": duration, "n_samples": n_samples,
            "n_missing_values": missing_count,
        }
    if not channels:
        raise ValueError(f"{record_id}: no signal channels were found")
    flags = {
        "modality": "ppg", "valid": n_samples > 0 and missing_count == 0,
        "n_samples": n_samples, "n_missing_values": missing_count,
    }
    return {
            "artifact_path": artifact.relative_to(out_dir.parents[3]).as_posix(),
        "artifact_format": "csv", "channels": channels,
        "signal_artifacts": signal_artifacts,
        "sampling_rate_hz": sampling_rate, "duration_s": duration,
        "n_samples": n_samples, "n_missing_values": missing_count,
        "quality_flags": flags,
        "quality_metrics": [
            _metric("sample_count", n_samples, "pass" if n_samples else "fail"),
            _metric("sampling_rate_hz", sampling_rate, "pass" if sampling_rate > 0 else "fail"),
            _metric("duration_s", duration, "pass" if duration > 0 else "fail"),
            _metric("missing_values", missing_count, "pass" if missing_count == 0 else "fail"),
        ],
    }


def _parse_audio_annotations(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for line in path.read_text(encoding="utf-8-sig", errors="replace").splitlines():
        cells = [cell for cell in re.split(r"[\s,;\t]+", line.strip()) if cell]
        if len(cells) < 3:
            continue
        try:
            start, end = float(cells[0]), float(cells[1])
        except ValueError:
            continue
        if not (math.isfinite(start) and math.isfinite(end) and end >= start):
            continue
        if len(cells) >= 4 and cells[2] in {"0", "1"} and cells[3] in {"0", "1"}:
            rows.append({"start_s": start, "end_s": end, "cycle_label": "", "crackles": int(cells[2]), "wheezes": int(cells[3])})
        else:
            rows.append({"start_s": start, "end_s": end, "cycle_label": cells[2], "crackles": "", "wheezes": ""})
    return rows


def _process_audio(dataset_id: str, record_id: str, files: list[tuple[str, Path]], out_dir: Path) -> dict[str, Any]:
    audios = _input_files(files, (".wav", ".flac"))
    if not audios:
        raise FileNotFoundError(f"{record_id}: no supported WAV source in bronze")
    source = next((path for role, path in audios if role in {"audio", "waveform"}), audios[0][1])
    source_info = sf.info(source)
    source_subtype = source_info.subtype
    if source_subtype in {"PCM_U8", "PCM_S8"}:
        output_format, output_subtype, output_name, read_dtype = "FLAC", "PCM_16", "audio.flac", "float32"
    elif source_subtype in {"PCM_16", "PCM_24"}:
        output_format, output_subtype, output_name, read_dtype = "FLAC", source_subtype, "audio.flac", "float32"
    else:
        output_format, output_subtype, output_name = "WAV", source_subtype, "audio.wav"
        read_dtype = "float64" if source_subtype in {"PCM_32", "DOUBLE"} else "float32"
    artifact = out_dir / output_name
    artifact.parent.mkdir(parents=True, exist_ok=True)
    part = artifact.with_suffix(artifact.suffix + ".part")
    frames = channels = sampling_rate = 0
    peak = square_sum = 0.0
    clipped = nonfinite = 0
    with sf.SoundFile(source) as input_audio:
        sampling_rate, channels = input_audio.samplerate, input_audio.channels
        with sf.SoundFile(part, mode="w", samplerate=sampling_rate, channels=channels,
                          format=output_format, subtype=output_subtype) as output_audio:
            while True:
                block = input_audio.read(65536, dtype=read_dtype, always_2d=True)
                if not len(block):
                    break
                finite = np.isfinite(block)
                nonfinite += int(block.size - np.count_nonzero(finite))
                clean = np.nan_to_num(block, nan=0.0, posinf=0.0, neginf=0.0)
                peak = max(peak, float(np.max(np.abs(clean))))
                square_sum += float(np.sum(clean.astype(np.float64) ** 2))
                if source_subtype.startswith("PCM_"):
                    clipped += int(np.count_nonzero(np.abs(clean) >= 0.999))
                frames += len(clean)
                output_audio.write(clean)
    part.replace(artifact)
    duration = frames / sampling_rate if sampling_rate else 0.0
    annotation_sources = _input_files(files, (".txt", ".tsv", ".csv"))
    annotations = _parse_audio_annotations(annotation_sources[0][1]) if annotation_sources else []
    annotation_path = out_dir / "annotations.csv" if annotations else None
    if annotation_path:
        _atomic_csv(annotation_path, ["start_s", "end_s", "cycle_label", "crackles", "wheezes"], ([row[k] for k in ("start_s", "end_s", "cycle_label", "crackles", "wheezes")] for row in annotations))
    clipping_fraction = clipped / max(frames * channels, 1) if source_subtype.startswith("PCM_") else None
    rms = math.sqrt(square_sum / max(frames * channels, 1))
    flags = {"modality": "audio", "valid": frames > 0 and nonfinite == 0, "n_samples": frames, "n_channels": channels, "n_annotations": len(annotations), "nonfinite_samples": nonfinite}
    result = {
        "artifact_path": artifact.relative_to(out_dir.parents[3]).as_posix(),
        "artifact_format": output_format.lower(), "source_subtype": source_subtype,
        "sampling_rate_hz": sampling_rate,
        "duration_s": duration, "channels": [f"channel_{i + 1}" for i in range(channels)],
        "n_samples": frames, "n_annotations": len(annotations),
        "annotations_path": annotation_path.relative_to(out_dir.parents[3]).as_posix() if annotation_path else None,
        "quality_flags": flags,
        "quality_metrics": [
            _metric("sample_count", frames, "pass" if frames else "fail"),
            _metric("sampling_rate_hz", sampling_rate, "pass" if sampling_rate else "fail"),
            _metric("duration_s", duration, "pass" if duration > 0 else "fail"),
            _metric("nonfinite_samples", nonfinite, "pass" if nonfinite == 0 else "fail"),
            _metric("clipped_sample_fraction", clipping_fraction,
                    "not_applicable" if clipping_fraction is None else "fail" if clipping_fraction > 0.01 else "pass",
                    source_subtype=source_subtype),
            _metric("rms_amplitude", rms, "pass" if rms > 0 else "fail"),
            _metric("annotation_count", len(annotations), "pass" if annotations else "fail"),
        ],
    }
    if dataset_id == "icbhi":
        result["n_crackle_cycles"] = sum(row["crackles"] == 1 for row in annotations)
        result["n_wheeze_cycles"] = sum(row["wheezes"] == 1 for row in annotations)
    return result


def _process_image(record_id: str, files: list[tuple[str, Path]], out_dir: Path) -> dict[str, Any]:
    images = _input_files(files, (".png", ".jpg", ".jpeg", ".tif", ".tiff"))
    if not images:
        raise FileNotFoundError(f"{record_id}: no supported image in bronze")
    source = images[0][1]
    artifact = out_dir / "image.png"
    artifact.parent.mkdir(parents=True, exist_ok=True)
    part = artifact.with_suffix(".png.part")
    with Image.open(source) as image:
        image.load()
        width, height, mode = image.width, image.height, image.mode
        pixels = np.asarray(image)
        if pixels.size == 0:
            raise ValueError(f"{record_id}: image has no pixel data")
        pixel_min, pixel_max = float(np.min(pixels)), float(np.max(pixels))
        pixel_mean, pixel_std = float(np.mean(pixels)), float(np.std(pixels))
        image.save(part, format="PNG", optimize=True)
    part.replace(artifact)
    flags = {"modality": "image", "valid": width > 0 and height > 0 and pixel_std > 0, "width_px": width, "height_px": height, "mode": mode}
    return {
        "artifact_path": artifact.relative_to(out_dir.parents[3]).as_posix(),
        "artifact_format": "png", "width_px": width, "height_px": height,
        "channels": [mode], "pixel_min": pixel_min, "pixel_max": pixel_max,
        "pixel_mean": pixel_mean, "pixel_std": pixel_std,
        "quality_flags": flags,
        "quality_metrics": [
            _metric("image_width_px", width, "pass" if width > 0 else "fail"),
            _metric("image_height_px", height, "pass" if height > 0 else "fail"),
            _metric("pixel_std", pixel_std, "pass" if pixel_std > 0 else "fail"),
            _metric("pixel_mean", pixel_mean, "pass"),
        ],
    }


def process_silver_record(
    dataset_id: str,
    record_id: str,
    modality: str,
    files: list[tuple[str, Path]],
    silver_root: Path,
    version: str = "v1",
) -> dict[str, Any]:
    """Write normalized modality artifacts and return catalog-ready metadata."""
    safe_id = _safe_id(record_id)
    version = _safe_version(version)
    out_dir = silver_root / dataset_id / "versions" / version / "records" / safe_id
    out_dir.mkdir(parents=True, exist_ok=True)
    if modality == "ppg":
        result = _process_ppg(safe_id, files, out_dir)
    elif modality == "audio":
        result = _process_audio(dataset_id, safe_id, files, out_dir)
    elif modality == "image":
        result = _process_image(safe_id, files, out_dir)
    else:
        raise ValueError(f"unsupported modality {modality!r} for {dataset_id}")
    result["silver_uri"] = f"silver://{dataset_id}/{result['artifact_path']}"
    return result


def _read_annotations(silver_root: Path, dataset_id: str, metadata: dict[str, Any]) -> list[dict[str, Any]]:
    rel = metadata.get("annotations_path")
    if not rel:
        return []
    path = silver_root / dataset_id / rel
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
        samples_per_window = max(1, round(rate * window_s))
        output.parent.mkdir(parents=True, exist_ok=True)
        part = output.with_suffix(output.suffix + ".part")
        windows = 0
        base = ["source_record_id", "window_index", "start_s", "end_s", "n_samples", "sampling_rate_hz"]
        label_columns = ["quality_label", "reference_hr_bpm"]
        feature_names = [f"{channel}_{suffix}" for channel in channels for suffix in ("mean", "std", "rms", "min", "max", "peak_to_peak", "zero_crossing_rate", "peak_count", "peak_rate_bpm", "dominant_rate_bpm")]
        with part.open("w", newline="", encoding="utf-8") as out_handle:
            writer = csv.writer(out_handle)
            writer.writerow([*base, *label_columns, *feature_names])
            buffer: list[tuple[float, list[float]]] = []

            def emit() -> None:
                nonlocal windows
                if not buffer:
                    return
                values = np.asarray([row[1] for row in buffer], dtype=np.float64)
                features: list[float] = []
                for channel_index in range(len(channels)):
                    series = values[:, channel_index]
                    series = series[np.isfinite(series)]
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
                writer.writerow([record_id, windows, buffer[0][0], buffer[-1][0], len(buffer), rate, attrs.get("quality_label"), attrs.get("reference_hr_bpm"), *features])
                windows += 1
                buffer.clear()

            for row in reader:
                try:
                    time_s = float(row["timestamp_s"])
                    values = [float(row[column]) if row.get(column, "").strip() else math.nan for column in channels]
                except (ValueError, KeyError):
                    continue
                buffer.append((time_s, values))
                if len(buffer) >= samples_per_window:
                    emit()
            emit()
        part.replace(output)
    if not windows:
        raise ValueError(f"{record_id}: no Gold PPG windows could be produced")
    return {"window_count": windows, "features_csv": output.name, "feature_schema": {"kind": "ppg_time_windows", "window_s": window_s, "overlap": 0, "feature_names": feature_names, "labels": label_columns}}


def _audio_gold(
    record_id: str, artifact: Path, output: Path, metadata: dict[str, Any], attrs: dict[str, Any],
    annotations: list[dict[str, Any]], window_s: float,
) -> dict[str, Any]:
    output.parent.mkdir(parents=True, exist_ok=True)
    part = output.with_suffix(output.suffix + ".part")
    windows = 0
    names = ["rms", "peak", "zero_crossing_rate", "spectral_centroid_hz", "band_20_150", "band_150_500", "band_500_1500", "band_1500_4000"]
    labels = ["diagnosis", "murmur", "quality_label"]
    sampling_rate = int(metadata.get("sampling_rate_hz") or 0)
    with sf.SoundFile(artifact) as audio, part.open("w", newline="", encoding="utf-8") as handle:
        sampling_rate = audio.samplerate
        count = max(1, round(window_s * sampling_rate))
        writer = csv.writer(handle)
        writer.writerow(["source_record_id", "window_index", "start_s", "end_s", "n_samples", "sampling_rate_hz", *labels, "cycle_count", "crackle_cycles", "wheeze_cycles", "cycle_labels", *names])
        while True:
            block = audio.read(count, dtype="float32", always_2d=True)
            if not len(block):
                break
            mono = np.mean(block, axis=1, dtype=np.float64)
            start_s, end_s = windows * window_s, (windows * window_s) + len(block) / sampling_rate
            selected = [row for row in annotations if float(row["start_s"]) < end_s and float(row["end_s"]) > start_s]
            crackle = sum(str(row.get("crackles", "")) == "1" for row in selected)
            wheeze = sum(str(row.get("wheezes", "")) == "1" for row in selected)
            cycle_labels = sorted({str(row.get("cycle_label", "")) for row in selected if row.get("cycle_label")})
            spectrum = np.abs(np.fft.rfft(mono * np.hanning(len(mono))))
            freqs = np.fft.rfftfreq(len(mono), d=1 / sampling_rate)
            total = float(np.sum(spectrum))
            centroid = float(np.sum(freqs * spectrum) / total) if total else 0.0
            energies = []
            for low, high in ((20, 150), (150, 500), (500, 1500), (1500, 4000)):
                energies.append(float(np.sum(spectrum[(freqs >= low) & (freqs < min(high, sampling_rate / 2))] ** 2) / max(np.sum(spectrum ** 2), 1e-12)))
            rms = float(np.sqrt(np.mean(mono ** 2)))
            peak = float(np.max(np.abs(mono)))
            zcr = float(np.count_nonzero(np.diff(np.signbit(mono))) / max(len(mono) - 1, 1))
            subject_info = attrs.get("subject_info")
            if not isinstance(subject_info, dict):
                subject_info = {}
            murmur_label = subject_info.get("murmurs") or subject_info.get("Murmurs")
            writer.writerow([record_id, windows, start_s, end_s, len(block), sampling_rate,
                             attrs.get("diagnosis"), murmur_label,
                             attrs.get("quality_label"), len(selected), crackle, wheeze, "|".join(cycle_labels),
                             rms, peak, zcr, centroid, *energies])
            windows += 1
    part.replace(output)
    if not windows:
        raise ValueError(f"{record_id}: no Gold audio windows could be produced")
    return {"window_count": windows, "features_csv": output.name, "feature_schema": {"kind": "audio_time_frequency_windows", "window_s": window_s, "overlap": 0, "features": names, "labels": labels, "spectral_bands_hz": [[20, 150], [150, 500], [500, 1500], [1500, 4000]]}}


def _image_gold(record_id: str, artifact: Path, output_dir: Path, attrs: dict[str, Any], image_size: int, version: str) -> dict[str, Any]:
    output_dir.mkdir(parents=True, exist_ok=True)
    image_output = output_dir / "image-224.png"
    part = image_output.with_suffix(".png.part")
    with Image.open(artifact) as image:
        source_mode = image.mode
        model_image = image.convert("L")
        resized = ImageOps.pad(model_image, (image_size, image_size), method=Image.Resampling.LANCZOS, color=0)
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
    return {"window_count": 1, "model_image": image_output.name,
            "model_image_path": (Path("versions") / _safe_version(version) / "records" / _safe_id(record_id) / image_output.name).as_posix(),
            "features_csv": features_path.name, "labels": labels,
            "feature_schema": {"kind": "image_224_grayscale", "shape": [image_size, image_size, 1],
                               "pixel_dtype": "uint8", "pixel_range": [0, 255],
                               "input_scaling": "divide by 255 when loading",
                               "source_mode": source_mode, "features": header[3:]}}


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
    ppg_window_s: float = 10.0,
    audio_window_s: float = 5.0,
    image_size: int = 224,
) -> dict[str, Any]:
    """Create compact, subject-split Gold features appropriate to each modality."""
    safe_id = _safe_id(record_id)
    artifact_rel = metadata.get("artifact_path")
    if not artifact_rel:
        raise ValueError(f"{record_id}: Silver record has no artifact path")
    artifact = silver_root / dataset_id / artifact_rel
    if not artifact.is_file():
        raise FileNotFoundError(f"{record_id}: Silver artifact not found: {artifact}")
    version = _safe_version(version)
    output_dir = gold_root / dataset_id / "versions" / version / "records" / safe_id
    if modality == "ppg":
        signal_artifacts = metadata.get("signal_artifacts")
        if not isinstance(signal_artifacts, dict) or not signal_artifacts:
            signal_artifacts = {"ppg": {"artifact_path": artifact_rel, "sampling_rate_hz": metadata.get("sampling_rate_hz")}}
        feature_artifacts = {}
        per_signal_schema = {}
        windows = 0
        primary_result = None
        for signal_role, signal_metadata in signal_artifacts.items():
            if not isinstance(signal_metadata, dict) or not signal_metadata.get("artifact_path"):
                continue
            signal_path = silver_root / dataset_id / signal_metadata["artifact_path"]
            if not signal_path.is_file():
                raise FileNotFoundError(f"{record_id}/{signal_role}: Silver signal artifact missing: {signal_path}")
            output_name = f"features-{_safe_id(str(signal_role))}.csv"
            signal_result = _ppg_gold(
                safe_id, signal_path, output_dir / output_name,
                {**metadata, **signal_metadata}, attrs, ppg_window_s,
            )
            feature_rel = (Path("versions") / version / "records" / safe_id / output_name).as_posix()
            feature_artifacts[str(signal_role)] = feature_rel
            per_signal_schema[str(signal_role)] = signal_result["feature_schema"]
            windows += signal_result["window_count"]
            if signal_role == "ppg" or primary_result is None:
                primary_result = {**signal_result, "gold_artifact_path": feature_rel}
        if primary_result is None:
            raise ValueError(f"{record_id}: no Silver signal data was available for Gold")
        result = {
            **primary_result,
            "signal_feature_artifacts": feature_artifacts,
            "window_count": windows,
            "feature_schema": {"kind": "ppg_multisignal", "window_s": ppg_window_s,
                               "signals": per_signal_schema,
                               "signal_feature_artifacts": feature_artifacts},
        }
    elif modality == "audio":
        result = _audio_gold(safe_id, artifact, output_dir / "features.csv", metadata, attrs,
                             _read_annotations(silver_root, dataset_id, metadata), audio_window_s)
    elif modality == "image":
        result = _image_gold(safe_id, artifact, output_dir, attrs, image_size, version)
        result["feature_schema"]["model_image_path"] = result["model_image_path"]
    else:
        raise ValueError(f"unsupported modality {modality!r} for {dataset_id}")
    features_rel = (Path("versions") / version / "records" / safe_id / result["features_csv"]).as_posix()
    labels = result.get("labels")
    if labels is None:
        labels = {key: attrs[key] for key in ("quality_label", "reference_hr_bpm", "finding_labels", "diagnosis") if key in attrs}
        if modality == "audio":
            subject_info = attrs.get("subject_info")
            if isinstance(subject_info, dict):
                lowered = {str(key).strip().lower().replace(" ", "_"): value for key, value in subject_info.items()}
                for source_key, target_key in (("murmurs", "murmur"), ("murmurs_location", "murmur_location"), ("most_audible", "most_audible")):
                    if lowered.get(source_key) not in (None, ""):
                        labels[target_key] = lowered[source_key]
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
            _metric("feature_artifact_exists", 1, "pass", path=features_rel),
        ],
    })
    return result
