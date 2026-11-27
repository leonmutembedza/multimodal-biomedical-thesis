"""Adapters for the six supported open biomedical datasets."""

from __future__ import annotations

import csv
import gzip
import hashlib
import itertools
import re
from pathlib import Path
from typing import Any

import numpy as np
import soundfile as sf
import wfdb
from PIL import Image

from thesis_ingest.silver.adapters.base import DatasetAdapter
from thesis_ingest.silver.models import (
    BronzeRecord,
    DQResult,
    EntityResult,
    SilverEntity,
)
from thesis_ingest.silver.transforms.audio import preprocess_audio
from thesis_ingest.silver.transforms.images import standardize_grayscale
from thesis_ingest.silver.transforms.signals import preprocess_signal


class PPGAdapter(DatasetAdapter):
    modality = "ppg"
    target_name = "PLETH"

    def discover(self, records: list[BronzeRecord]) -> list[BronzeRecord]:
        return [record for record in records if record.dataset_id == self.dataset_id and any(
            file.role in {"ppg_waveform", "waveform", "ppg_header", "header"}
            for file in record.files
        )]

    def transform(self, record: BronzeRecord, params: dict[str, Any], context: dict[str, Any]) -> EntityResult:
        record_attributes = dict(record.attributes)
        if record.dataset_id == "bidmc":
            fixed = next((Path(file.path) for file in record.files if file.role == "fixed_params"), None)
            if fixed is not None:
                parsed = _parse_fixed_params(fixed)
                record_attributes.update(parsed or {"fixed_params_raw": fixed.read_text(encoding="utf-8-sig", errors="replace")})
        header = next((file for file in record.files if file.path.lower().endswith(".hea") and file.role in {"ppg_header", "header"}), None)
        if header:
            wf_record = wfdb.rdrecord(str(Path(header.path).with_suffix("")), physical=True)
            names = [str(name or "") for name in wf_record.sig_name]
            matches = [index for index, name in enumerate(names) if re.search(r"pleth|ppg|pulse|oxim", name, re.IGNORECASE)]
            if not matches:
                matches = [0]
            fs = float(wf_record.fs)
            units = list(wf_record.units or [])
            samples = wf_record.p_signal
            if samples is None:
                raise ValueError(f"{record.record_id}: WFDB header did not decode physical samples")
            selected = [(names[index] or f"channel_{index}", units[index] if index < len(units) else None, samples[:, index]) for index in matches[:1]]
            primary = next((file for file in record.files if file.role in {"ppg_waveform", "waveform"} and file.path.lower().endswith(".dat")), None)
        else:
            primary = next((file for file in record.files if file.role == "waveform" and file.path.lower().endswith(".csv")), None)
            if primary is None:
                raise FileNotFoundError(f"{record.dataset_id}/{record.record_id}: PPG waveform is missing")
            with open(primary.path, "rb") as probe:
                compressed = probe.read(2) == b"\x1f\x8b"
            opener = gzip.open if compressed else open
            with opener(primary.path, "rt", encoding="utf-8-sig", errors="replace", newline="") as handle:
                reader = csv.reader(handle)
                names = next(reader, [])
                rows = []
                for cells in reader:
                    if len(cells) < 2:
                        continue
                    try:
                        rows.append((float(cells[0]), float(cells[1])))
                    except ValueError:
                        continue
            if not rows:
                raise ValueError(f"{record.record_id}: VitalDB CSV has no numeric samples")
            times = np.asarray([row[0] for row in rows], dtype=np.float64)
            values = np.asarray([row[1] for row in rows], dtype=np.float64)
            fs = float(record.attributes.get("sampling_rate_hz") or ((len(times) - 1) / (times[-1] - times[0]) if len(times) > 1 and times[-1] > times[0] else 0))
            if fs <= 0:
                raise ValueError(f"{record.record_id}: could not infer VitalDB sampling rate")
            selected = [(names[1] if len(names) > 1 else self.target_name, "", values)]
        if primary is None:
            primary = next((file for file in record.files if file.role in {"ppg_waveform", "waveform"}), header)
        if primary is None:
            raise FileNotFoundError(f"{record.record_id}: PPG raw file reference unavailable")
        entities = []
        dq = []
        breath_annotations = _bidmc_breath_annotations(record, fs) if record.dataset_id == "bidmc" else []
        for channel, units, values in selected:
            source_gap_fraction = float(np.count_nonzero(~np.isfinite(values)) / max(len(values), 1))
            for segment_index, (signal, fs_out, metrics) in enumerate(preprocess_signal(
                values, fs, "ppg", float(params.get("low_hz", 0.5)), float(params.get("high_hz", 8.0)),
                params.get("target_fs"), float(params.get("min_segment_s", 1.0)),
            )):
                metrics["source_gap_fraction"] = source_gap_fraction
                entity_id = hashlib.sha256(f"{record.dataset_id}:{primary.file_id}:{params['processing_version']}:{channel}:{segment_index}".encode()).hexdigest()
                entities.append(SilverEntity(
                    signal_id=entity_id, dataset_id=record.dataset_id, modality="ppg",
                    patient_id=record.patient_id, recording_id=record.record_id,
                    fs_original=fs, fs_silver=fs_out, n_samples=len(signal), duration_s=len(signal) / fs_out,
                    channel_name=channel, units=units or None, signal=signal.astype(float).tolist(),
                    bronze_file_id=primary.file_id, bronze_sha256=primary.sha256,
                    run_id=context["run_id"], processing_version=params["processing_version"],
                    params_hash=context["params_hash"], processed_at=context["processed_at"],
                    metadata={**record_attributes, **record.subject_attributes}, metrics=metrics,
                ))
                dq.extend(_results(entity_id, metrics))
                dq.append(DQResult(entity_id, "record_transform", "validity", "error", True, "ok"))
                if record.dataset_id == "bidmc":
                    dq.append(DQResult(entity_id, "breath_annotations_present", "completeness", "warn",
                                       bool(breath_annotations), len(breath_annotations)))
                if record.dataset_id == "butppg":
                    quality_label = record.attributes.get("quality_label")
                    dq.append(DQResult(entity_id, "source_quality_label", "completeness", "warn",
                                       quality_label in (0, 1, "0", "1"), quality_label))
                elif record.dataset_id == "vitaldb":
                    clinical = record.attributes.get("subject_info", record.subject_attributes)
                    dq.append(DQResult(entity_id, "clinical_attributes_present", "completeness", "warn",
                                       bool(clinical), sorted(clinical) if isinstance(clinical, dict) else None))
        if not entities:
            raise ValueError(f"{record.record_id}: no continuous PPG segment meets minimum duration")
        flags = list(dict.fromkeys(result.rule_id for result in dq if not result.passed and result.severity == "warn"))
        for entity in entities:
            entity.qc_flags = flags
            entity.qc_status = "warn" if flags else "pass"
        return EntityResult(entities, dq, [result.rule_id for result in dq if not result.passed and result.severity == "error"],
                            attributes=[_attribute_payload(record, record_attributes)],
                            annotations=breath_annotations)


class BIDMCAdapter(PPGAdapter):
    dataset_id = "bidmc"
    display_name = "BIDMC PPG and Respiration"


class BUTPPGAdapter(PPGAdapter):
    dataset_id = "butppg"
    display_name = "BUT PPG"


class VitalDBAdapter(PPGAdapter):
    dataset_id = "vitaldb"
    display_name = "VitalDB PPG tracks"


class AudioAdapter(DatasetAdapter):
    modality = "audio"
    target_fs_default = 4000

    def discover(self, records: list[BronzeRecord]) -> list[BronzeRecord]:
        patient_info: dict[str, dict[str, Any]] = {}
        for record in records:
            for file in record.files:
                path = Path(file.path)
                if path.suffix.lower() == ".txt" and path.stem.isdigit():
                    patient_info[path.stem] = _parse_patient_info(path)
        selected = []
        for record in records:
            if record.dataset_id != self.dataset_id or not any(
                file.role in {"audio", "waveform"} and file.path.lower().endswith((".wav", ".flac"))
                for file in record.files
            ):
                continue
            if self.dataset_id == "circor" and record.patient_id in patient_info:
                record.subject_attributes.update(patient_info[record.patient_id])
            selected.append(record)
        return selected

    def transform(self, record: BronzeRecord, params: dict[str, Any], context: dict[str, Any]) -> EntityResult:
        source = next((file for file in record.files if file.role in {"audio", "waveform"} and file.path.lower().endswith((".wav", ".flac"))), None)
        if source is None:
            raise FileNotFoundError(f"{record.dataset_id}/{record.record_id}: audio file is missing")
        samples, fs = sf.read(source.path, dtype="float32", always_2d=True)
        target_fs = params.get("target_fs", self.target_fs_default)
        signal, fs_out, metrics = preprocess_audio(samples, float(fs), target_fs,
            float(params.get("low_hz", 25 if self.dataset_id == "circor" else 50)),
            float(params.get("high_hz", 400 if self.dataset_id == "circor" else 1800)))
        entity_id = hashlib.sha256(f"{record.dataset_id}:{source.file_id}:{params['processing_version']}:audio".encode()).hexdigest()
        entity = SilverEntity(
            signal_id=entity_id, dataset_id=record.dataset_id, modality="audio", patient_id=record.patient_id,
            recording_id=record.record_id, fs_original=float(fs), fs_silver=fs_out, n_samples=len(signal),
            duration_s=len(signal) / fs_out, channel_name="mono", units="normalized_float",
            signal=signal.astype(float).tolist(), bronze_file_id=source.file_id, bronze_sha256=source.sha256,
            run_id=context["run_id"], processing_version=params["processing_version"],
            params_hash=context["params_hash"], processed_at=context["processed_at"],
            metadata={**record.attributes, **record.subject_attributes}, metrics=metrics,
        )
        annotations, attr_rows = _audio_metadata(record, source.path)
        dq = [
            DQResult(entity_id, "record_transform", "validity", "error", True, "ok"),
            DQResult(entity_id, "audio_nonempty", "completeness", "error", len(signal) > 0, len(signal)),
            DQResult(entity_id, "audio_not_clipped", "validity", "warn", metrics["peak_before_normalize"] < 1.0, metrics["peak_before_normalize"]),
            DQResult(entity_id, "sampling_rate_positive", "validity", "error", fs > 0, fs),
            DQResult(entity_id, "no_missing_samples", "completeness", "warn", metrics["nonfinite_samples"] == 0, metrics["nonfinite_samples"]),
        ]
        quarantine = []
        if self.dataset_id == "icbhi":
            valid_annotations = all(float(row["start_s"]) >= 0 and float(row["end_s"]) <= entity.duration_s for row in annotations)
            diagnosis = record.attributes.get("diagnosis", record.subject_attributes.get("diagnosis"))
            dq.extend([
                DQResult(entity_id, "annotation_present", "completeness", "error", bool(annotations), len(annotations)),
                DQResult(entity_id, "annotation_within_duration", "consistency", "error", valid_annotations, len(annotations)),
                DQResult(entity_id, "diagnosis_present", "completeness", "warn", bool(diagnosis), diagnosis),
            ])
            if not annotations:
                quarantine.append("annotation_present")
            if not valid_annotations:
                quarantine.append("annotation_within_duration")
        elif self.dataset_id == "circor":
            header = next((Path(file.path) for file in record.files
                           if file.path.lower().endswith(".hea") and Path(file.path).stem == Path(source.path).stem), None)
            header_match: bool | None = None
            if header is not None:
                from thesis_ingest.sources.util import parse_wfdb_header

                parsed_header = parse_wfdb_header(header)
                header_match = (int(parsed_header.get("n_samples", -1)) == len(samples)
                                and np.isclose(float(parsed_header["sampling_rate_hz"]), float(fs)))
            dq.append(DQResult(entity_id, "header_matches_audio", "consistency", "warn",
                               header_match is not False, "header_not_published" if header_match is None else header_match))
            ordered = all(
                float(left["start_s"]) <= float(right["start_s"])
                and float(left["end_s"]) <= float(right["start_s"])
                and float(right["end_s"]) <= entity.duration_s
                for left, right in itertools.pairwise(annotations)
            ) and all(float(row["end_s"]) <= entity.duration_s for row in annotations)
            dq.append(DQResult(entity_id, "segmentation_order", "consistency", "warn", ordered, len(annotations)))
            labels = [int(row["cycle_label"]) for row in annotations
                      if str(row.get("cycle_label", "")).isdigit() and int(row["cycle_label"]) in {1, 2, 3, 4}]
            cycle_order_valid = all(right == (left % 4) + 1 for left, right in itertools.pairwise(labels))
            dq.append(DQResult(entity_id, "segmentation_cycle_order", "consistency", "warn",
                               cycle_order_valid, labels))
            dq.append(DQResult(entity_id, "segmentation_present", "completeness", "error", bool(annotations), len(annotations)))
            attrs_present = bool(record.subject_attributes or record.attributes.get("subject_info"))
            dq.append(DQResult(entity_id, "patient_attributes_present", "completeness", "warn", attrs_present, attrs_present))
        return EntityResult([entity], dq, quarantine_reason=quarantine, attributes=attr_rows, annotations=annotations,
                            bronze_file_id=source.file_id, recording_id=record.record_id)


class CirCorAdapter(AudioAdapter):
    dataset_id = "circor"
    display_name = "CirCor DigiScope"
    target_fs_default = 4000


class ICBHIAdapter(AudioAdapter):
    dataset_id = "icbhi"
    display_name = "ICBHI 2017 respiratory sounds"
    target_fs_default = 4000


class NIHChestXray14Adapter(DatasetAdapter):
    dataset_id = "nih_cxr14"
    display_name = "NIH ChestX-ray14"
    modality = "image"

    def discover(self, records: list[BronzeRecord]) -> list[BronzeRecord]:
        selected = super().discover(records)
        seen: set[str] = set()
        for record in selected:
            image = next((file for file in record.files if file.role == "image"), None)
            if image is None:
                continue
            digest = image.sha256
            record.attributes["duplicate_content"] = digest in seen
            record.attributes["content_sha256"] = digest
            seen.add(digest)
        return selected

    def transform(self, record: BronzeRecord, params: dict[str, Any], context: dict[str, Any]) -> EntityResult:
        source = next((file for file in record.files if file.role == "image" and file.path.lower().endswith(".png")), None)
        if source is None:
            raise FileNotFoundError(f"{record.record_id}: PNG image is missing")
        with Image.open(source.path) as image:
            original_mode, original_width, original_height = image.mode, image.width, image.height
            pixels = np.asarray(image)
        gray, metrics = standardize_grayscale(pixels)
        entity = self.image_entity(record, source, context["run_id"], params["processing_version"], context["params_hash"], context["processed_at"], gray, metrics)
        import os
        from pathlib import Path
        relative = Path("images") / f"{entity.image_id}.png"
        staged_image = Path(context["staging_root"]) / relative
        staged_image.parent.mkdir(parents=True, exist_ok=True)
        temporary = staged_image.with_suffix(".png.part")
        Image.fromarray(gray, mode="L").save(temporary, format="PNG", optimize=True)
        os.replace(temporary, staged_image)
        entity.silver_path = context["silver_uri_prefix"].rstrip("/") + "/" + relative.as_posix()
        entity.metadata.update({"original_mode": original_mode, "original_width": original_width, "original_height": original_height})
        if metrics["blank_or_constant"]:
            entity.qc_status = "warn"
            entity.qc_flags = ["image_near_constant"]
        return EntityResult([entity], [
            DQResult(entity.image_id or "", "record_transform", "validity", "error", True, "ok"),
            DQResult(entity.image_id or "", "image_decodes", "validity", "error", True, True),
            DQResult(entity.image_id or "", "image_nonblank", "validity", "warn", not metrics["blank_or_constant"], metrics["pixel_std"]),
            DQResult(entity.image_id or "", "patient_age_range", "validity", "warn", _age_valid(record.attributes), record.attributes.get("patient_age")),
            DQResult(entity.image_id or "", "patient_sex_valid", "validity", "warn", _sex_valid(record.attributes), record.attributes.get("patient_gender")),
            DQResult(entity.image_id or "", "view_position_valid", "validity", "warn", _view_valid(record.attributes), record.attributes.get("view_position")),
            DQResult(entity.image_id or "", "unique_image_content", "uniqueness", "warn", not record.attributes.get("duplicate_content", False), record.attributes.get("content_sha256")),
        ], [],
        attributes=[_attribute_payload(record)],
        annotations=[_bbox_annotation(record.record_id, record.patient_id, row, index)
                     for index, row in enumerate(record.attributes.get("bounding_boxes", []))],
        bronze_file_id=source.file_id, recording_id=record.record_id)


def _results(entity_id: str, metrics: dict[str, Any]) -> list[DQResult]:
    return [
        DQResult(entity_id, "sampling_rate_positive", "validity", "error", metrics.get("sqi", 0) >= 0 and metrics.get("n_samples", 0) > 0, metrics.get("sqi")),
        DQResult(entity_id, "no_missing_samples", "completeness", "warn", metrics.get("source_gap_fraction", metrics.get("gap_fraction", 0)) == 0 and metrics.get("nonfinite_samples", 0) == 0, metrics.get("source_gap_fraction", metrics.get("gap_fraction", metrics.get("nonfinite_samples", 0)))),
        DQResult(entity_id, "not_flatline", "validity", "error", metrics.get("flatline_fraction", 0) < 0.5, metrics.get("flatline_fraction", 0)),
        DQResult(entity_id, "not_saturated", "validity", "warn", metrics.get("saturation_fraction", 0) <= 0.05, metrics.get("saturation_fraction", 0)),
        DQResult(entity_id, "sqi_minimum", "accuracy", "warn", metrics.get("sqi", 0) >= 0.2, metrics.get("sqi", 0)),
        DQResult(entity_id, "plausible_heart_rate", "validity", "warn", metrics.get("heart_rate_plausible", True), metrics.get("heart_rate_bpm")),
    ]


def _audio_metadata(record: BronzeRecord, audio_path: str):
    annotation_rows = []
    attributes = [_attribute_payload(record)]
    for file in record.files:
        suffix = Path(file.path).suffix.lower()
        if suffix not in {".txt", ".tsv", ".csv"}:
            continue
        if Path(file.path).stem == Path(audio_path).stem:
            for line_number, line in enumerate(Path(file.path).read_text(encoding="utf-8-sig", errors="replace").splitlines(), 1):
                cells = [cell for cell in re.split(r"[\s,;\t]+", line.strip()) if cell]
                try:
                    start, end = float(cells[0]), float(cells[1])
                except (ValueError, IndexError):
                    continue
                if end <= start:
                    raise ValueError(f"{record.record_id}: annotation end must be after start (line {line_number})")
                row = {"recording_id": record.record_id, "cycle_index": len(annotation_rows), "start_s": start, "end_s": end}
                if len(cells) >= 4 and cells[2] in {"0", "1"} and cells[3] in {"0", "1"}:
                    row.update(crackles=int(cells[2]), wheezes=int(cells[3]))
                else:
                    row["cycle_label"] = cells[2] if len(cells) > 2 else None
                annotation_rows.append(row)
        elif record.dataset_id == "circor" and Path(file.path).name.lower().endswith(".txt"):
            parsed = _parse_patient_info(Path(file.path))
            if parsed:
                attributes.append({"patient_id": record.patient_id, **parsed})
    if record.dataset_id == "icbhi" and not annotation_rows:
        # Return an explicit failed DQ outcome in the caller; never discard the recording.
        pass
    for previous, current in itertools.pairwise(annotation_rows):
        if float(current["start_s"]) < float(previous["end_s"]):
            current["overlaps_previous"] = True
    return annotation_rows, attributes


def _parse_patient_info(path: Path) -> dict[str, Any]:
    data = {}
    for line in path.read_text(encoding="utf-8-sig", errors="replace").splitlines():
        parts = re.split(r"[:,\t]", line, maxsplit=1)
        if len(parts) != 2:
            continue
        key, value = parts[0].strip().lower().replace(" ", "_"), parts[1].strip()
        data[key] = None if value.lower() in {"", "na", "n/a", "unknown", "null"} else value
    return data


def _bidmc_breath_annotations(record: BronzeRecord, fs: float) -> list[dict[str, Any]]:
    annotation = next((file for file in record.files if file.role == "annotation" and file.path.lower().endswith(".breath")), None)
    if annotation is None:
        return []
    parsed = wfdb.rdann(str(Path(annotation.path).with_suffix("")), "breath")
    return [
        {"patient_id": record.patient_id, "recording_id": record.record_id,
         "event_index": index, "time_s": float(sample / fs), "event_label": str(symbol)}
        for index, (sample, symbol) in enumerate(zip(parsed.sample, parsed.symbol))
    ]


def _age_valid(attrs: dict[str, Any]) -> bool:
    age = attrs.get("patient_age", attrs.get("age"))
    try:
        return age is None or 0 <= int(age) <= 120
    except (ValueError, TypeError):
        return False


def _sex_valid(attrs: dict[str, Any]) -> bool:
    value = str(attrs.get("patient_gender", attrs.get("sex", ""))).strip().upper()
    return not value or value in {"M", "F"}


def _view_valid(attrs: dict[str, Any]) -> bool:
    value = str(attrs.get("view_position", "")).strip().upper()
    return not value or value in {"AP", "PA"}


def _attribute_payload(record: BronzeRecord, record_attributes: dict[str, Any] | None = None) -> dict[str, Any]:
    attributes = {**record.subject_attributes, **(record_attributes or record.attributes)}
    nested = attributes.get("subject_info")
    if isinstance(nested, dict):
        attributes.update({str(key).strip().lower().replace(" ", "_").replace("-", "_"): value
                           for key, value in nested.items()})
    demographics = attributes.get("demographics")
    if isinstance(demographics, (list, tuple)) and len(demographics) >= 5:
        attributes.setdefault("age", demographics[0])
        attributes.setdefault("sex", demographics[1])
        attributes.setdefault("adult_bmi", demographics[2])
        attributes.setdefault("child_weight_kg", demographics[3])
        attributes.setdefault("child_height_cm", demographics[4])
    return {"patient_id": record.patient_id, **attributes}


def _parse_fixed_params(path: Path) -> dict[str, Any]:
    parsed = {}
    for line in path.read_text(encoding="utf-8-sig", errors="replace").splitlines():
        parts = re.split(r"[:,\t]", line, maxsplit=1)
        if len(parts) != 2:
            continue
        key, value = parts[0].strip(), parts[1].strip()
        if key and value:
            parsed[key.lower().replace(" ", "_")] = None if value.lower() in {"na", "n/a", "unknown", "null"} else value
    return parsed


def _bbox_annotation(record_id: str, patient_id: str | None, source: dict[str, Any], index: int) -> dict[str, Any]:
    normalized = {str(key).strip().lower().replace(" ", "_").replace("]", "").replace("[", ""): value
                  for key, value in source.items()}
    def number(*names: str):
        for name in names:
            try:
                return float(normalized[name])
            except (KeyError, TypeError, ValueError):
                continue
        return None
    label = next((value for key, value in normalized.items() if "finding" in key or "label" in key), None)
    return {"patient_id": patient_id, "recording_id": record_id, "cycle_index": index,
            "finding_label": label, "bbox_x": number("x", "bbox_x"),
            "bbox_y": number("y", "bbox_y"), "bbox_width": number("w", "width", "bbox_width"),
            "bbox_height": number("h", "height", "bbox_height")}
