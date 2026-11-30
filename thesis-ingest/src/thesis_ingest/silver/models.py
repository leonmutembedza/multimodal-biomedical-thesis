"""Typed records passed between Silver adapters, backends, DQ, and writers."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class DatasetDefinition:
    dataset_id: str
    display_name: str
    modality: str
    adapter: str


@dataclass(frozen=True)
class BronzeFileRef:
    file_id: str
    uri: str
    sha256: str
    role: str
    path: str
    fallback_paths: tuple[str, ...] = ()


@dataclass(frozen=True)
class BronzeRecord:
    dataset_id: str
    record_id: str
    patient_id: str | None
    modality: str
    attributes: dict[str, Any]
    subject_attributes: dict[str, Any]
    files: tuple[BronzeFileRef, ...]

    def json(self) -> str:
        import json
        return json.dumps(asdict(self), ensure_ascii=False, allow_nan=False)


@dataclass
class SilverEntity:
    signal_id: str | None = None
    image_id: str | None = None
    dataset_id: str = ""
    modality: str = ""
    patient_id: str | None = None
    recording_id: str = ""
    fs_original: float | None = None
    fs_silver: float | None = None
    n_samples: int | None = None
    duration_s: float | None = None
    channel_name: str | None = None
    units: str | None = None
    qc_status: str = "pass"
    qc_flags: list[str] = field(default_factory=list)
    signal: list[float] | None = None
    silver_path: str | None = None
    width: int | None = None
    height: int | None = None
    bit_depth: int | None = None
    bronze_file_id: str = ""
    bronze_sha256: str = ""
    run_id: str = ""
    processing_version: str = ""
    params_hash: str = ""
    processed_at: str = ""
    metadata: dict[str, Any] = field(default_factory=dict)
    metrics: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class DQResult:
    entity_id: str
    rule_id: str
    dimension: str
    severity: str
    passed: bool
    measured_value: Any
    details: str = ""


@dataclass
class EntityResult:
    entities: list[SilverEntity]
    dq_results: list[DQResult]
    quarantine_reason: list[str] = field(default_factory=list)
    attributes: list[dict[str, Any]] = field(default_factory=list)
    annotations: list[dict[str, Any]] = field(default_factory=list)
    bronze_file_id: str | None = None
    recording_id: str | None = None


@dataclass(frozen=True)
class SilverRunSummary:
    run_id: str
    dataset_id: str
    execution_mode: str
    input_count: int
    output_count: int
    quarantined_count: int
    warning_count: int
    error_rate: float
    promoted: bool
    status: str
    duration_s: float
    dq_summary: dict[str, Any]
