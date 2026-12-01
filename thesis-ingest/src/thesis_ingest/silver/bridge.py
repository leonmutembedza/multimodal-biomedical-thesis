"""Materialize per-record files for Gold and legacy catalog lookups from Silver entities."""

from __future__ import annotations

import csv
import re
from pathlib import Path
from typing import Any

import numpy as np
import soundfile as sf

from thesis_ingest.silver.models import EntityResult


def _safe_component(value: str) -> str:
    if not value or value in {".", ".."} or "/" in value or "\\" in value:
        raise ValueError(f"unsafe record path component: {value!r}")
    return re.sub(r"[^A-Za-z0-9_.-]", "_", value)


def _atomic_csv(path: Path, fields: list[str], rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    part = path.with_suffix(path.suffix + ".part")
    with part.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    part.replace(path)


def materialize_gold_inputs(
    results: list[EntityResult], dataset_id: str, silver_root: Path,
    version: str, run_id: str, source_records: dict[str, Any],
    provenance_uri: str | None = None,
) -> list[dict[str, Any]]:
    """Write stable record-level artifacts and catalog metadata from promoted entities."""
    partition = Path("tables") / "versions" / version / "runs" / run_id
    output_root = silver_root / dataset_id / partition
    rows: list[dict[str, Any]] = []
    for result in results:
        if result.quarantine_reason or not result.entities:
            continue
        record_id = result.recording_id or result.entities[0].recording_id
        safe_id = _safe_component(record_id)
        record_root = output_root / "records" / safe_id
        record_root.mkdir(parents=True, exist_ok=True)
        entities = sorted(result.entities, key=lambda item: (
            item.channel_name or "", float(item.metrics.get("segment_start_s", 0)), item.signal_id or ""
        ))
        modality = entities[0].modality
        signal_artifacts: dict[str, dict[str, Any]] = {}
        metadata: dict[str, Any] = {}
        primary_artifact = ""
        if modality == "image":
            entity = next((item for item in entities if item.silver_path), None)
            if entity is None or not entity.silver_path:
                raise ValueError(f"{dataset_id}/{record_id}: promoted image has no Silver image path")
            primary_artifact = entity.silver_path.removeprefix(f"silver://{dataset_id}/")
            metadata.update(entity.metadata)
            metadata.update({"width_px": entity.width, "height_px": entity.height, "bit_depth": entity.bit_depth})
        elif modality == "ppg":
            signal_dir = record_root / "signals"
            signal_dir.mkdir(parents=True, exist_ok=True)
            for index, entity in enumerate(entities):
                values = entity.signal or []
                if not entity.fs_silver or entity.fs_silver <= 0 or not values:
                    continue
                channel = entity.channel_name or f"channel_{index + 1}"
                key = f"segment_{index + 1}"
                path = signal_dir / f"{key}.csv"
                start_s = float(entity.metrics.get("segment_start_s", 0.0))
                _atomic_csv(path, ["timestamp_s", channel], [
                    {"timestamp_s": start_s + sample_index / entity.fs_silver, channel: value}
                    for sample_index, value in enumerate(values)
                ])
                relative = (partition / "records" / safe_id / "signals" / path.name).as_posix()
                signal_artifacts[key] = {"artifact_path": relative,
                                         "sampling_rate_hz": entity.fs_silver,
                                         "channel_name": channel,
                                         "segment_start_s": start_s}
            if not signal_artifacts:
                raise ValueError(f"{dataset_id}/{record_id}: promoted PPG has no usable signal segments")
            primary_artifact = next(iter(signal_artifacts.values()))["artifact_path"]
            metadata.update(entities[0].metadata)
            metadata.update({"signal_artifacts": signal_artifacts,
                             "sampling_rate_hz": entities[0].fs_silver,
                             "duration_s": sum(item.duration_s or 0 for item in entities),
                             "channels": list(dict.fromkeys(item.channel_name for item in entities if item.channel_name))})
        elif modality == "audio":
            audio_entities = [item for item in entities if item.signal and item.fs_silver]
            if not audio_entities:
                raise ValueError(f"{dataset_id}/{record_id}: promoted audio has no finite signal segments")
            rates = {float(item.fs_silver) for item in audio_entities}
            if len(rates) != 1:
                raise ValueError(f"{dataset_id}/{record_id}: Silver audio channel rates differ")
            rate = rates.pop()
            channel_count = max(int(item.metrics.get("source_channel_count", 1)) for item in audio_entities)
            frame_count = max(round(float(item.metrics.get("segment_start_s", 0)) * rate) + len(item.signal or [])
                              for item in audio_entities)
            samples = np.zeros((frame_count, channel_count), dtype=np.float32)
            valid = np.zeros((frame_count, channel_count), dtype=bool)
            for entity in audio_entities:
                channel_index = int(entity.metrics.get("source_channel_index", 0))
                start = round(float(entity.metrics.get("segment_start_s", 0)) * rate)
                data = np.asarray(entity.signal, dtype=np.float32)
                end = min(frame_count, start + len(data))
                if channel_index >= channel_count or end <= start:
                    continue
                samples[start:end, channel_index] = data[:end - start]
                valid[start:end, channel_index] = True
            audio_path = record_root / "audio.wav"
            audio_part = audio_path.with_suffix(".wav.part")
            sf.write(audio_part, samples, int(rate), format="WAV", subtype="FLOAT")
            audio_part.replace(audio_path)
            invalid = ~np.all(valid, axis=1)
            indices = np.flatnonzero(np.diff(np.r_[False, invalid, False].astype(np.int8)))
            invalid_intervals = [[float(start / rate), float(end / rate)]
                                 for start, end in zip(indices[::2], indices[1::2])]
            primary_artifact = (partition / "records" / safe_id / "audio.wav").as_posix()
            metadata.update(entities[0].metadata)
            metadata.update({"sampling_rate_hz": rate, "duration_s": frame_count / rate,
                             "channels": [f"channel_{i + 1}" for i in range(channel_count)],
                             "audio_invalid_intervals": invalid_intervals,
                             "audio_invalid_sample_count": int(np.count_nonzero(invalid))})
        else:
            raise ValueError(f"unsupported Silver modality {modality!r}")

        annotation_path = None
        if result.annotations:
            annotation_path_obj = record_root / "annotations.csv"
            annotation_fields = list(dict.fromkeys(key for annotation in result.annotations for key in annotation))
            _atomic_csv(annotation_path_obj, annotation_fields, result.annotations)
            annotation_path = (partition / "records" / safe_id / "annotations.csv").as_posix()

        source_record = source_records.get(record_id)
        if source_record is None:
            raise ValueError(f"{dataset_id}/{record_id}: source Bronze record was not found for lineage")
        primary_file = next((item for item in source_record.files if item.file_id == entities[0].bronze_file_id), None)
        if primary_file is None:
            primary_file = source_record.files[0] if source_record.files else None
        if primary_file is None:
            raise ValueError(f"{dataset_id}/{record_id}: no Bronze file is linked to the Silver entity")
        attrs = {**source_record.subject_attributes, **source_record.attributes}
        attrs.update(metadata)
        if annotation_path:
            attrs["annotations_path"] = annotation_path
        attrs["modality_attrs"] = {**source_record.subject_attributes, **source_record.attributes}
        quality_metrics = []
        for item in result.dq_results:
            value = item.measured_value if isinstance(item.measured_value, (int, float)) else None
            quality_metrics.append({"name": item.rule_id, "value": value,
                                    "status": "pass" if item.passed else "fail",
                                    "details": {"dimension": item.dimension, "severity": item.severity,
                                                "measured_value": item.measured_value}})
        rows.append({
            "source_record_id": record_id,
            "subject_id": source_record.patient_id,
            "bronze_uri": primary_file.uri,
            "packed_waveform_sha256": metadata.get("packed_waveform_sha256"),
            "bronze_sources": [
                {"uri": file.uri, "sha256": file.sha256, "role": file.role}
                for file in source_record.files
            ],
            "dataset_metadata_sources": source_record.attributes.get("dataset_metadata_sources", []),
            "silver_run_id": run_id,
            "silver_run_provenance_uri": provenance_uri,
            "silver_uri": f"silver://{dataset_id}/{primary_artifact}",
            "artifact_path": primary_artifact,
            "artifact_format": "png" if modality == "image" else "csv" if modality == "ppg" else "wav",
            "signal_artifacts": signal_artifacts,
            "annotations_path": annotation_path,
            "audio_invalid_intervals": metadata.get("audio_invalid_intervals", []),
            "sampling_rate_hz": metadata.get("sampling_rate_hz"),
            "duration_s": metadata.get("duration_s"),
            "channels": metadata.get("channels", []),
            "quality_flags": {"qc_status": "warn" if any(not item.passed and item.severity == "warn" for item in result.dq_results) else "pass",
                              "qc_flags": list(dict.fromkeys(item.rule_id for item in result.dq_results if not item.passed))},
            "quality_metrics": quality_metrics,
            "modality_attrs": attrs,
            "processing_version": version,
        })
    return rows
