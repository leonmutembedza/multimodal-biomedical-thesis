"""Dataset adapter contract and shared decoding helpers."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any

from thesis_ingest.silver.models import BronzeRecord, EntityResult


class DatasetAdapter(ABC):
    dataset_id: str
    display_name: str
    modality: str

    def discover(self, records: list[BronzeRecord]) -> list[BronzeRecord]:
        return [record for record in records if record.dataset_id == self.dataset_id]

    @abstractmethod
    def transform(self, record: BronzeRecord, params: dict[str, Any], context: dict[str, Any]) -> EntityResult:
        """Decode one bronze recording, transform it, and return typed rows."""

    @staticmethod
    def file_with_suffix(record: BronzeRecord, suffix: str, role: str | None = None):
        return next((file for file in record.files if file.path.lower().endswith(suffix.lower()) and (role is None or file.role == role)), None)

    @staticmethod
    def path(record: BronzeRecord, file_ref) -> str:
        if file_ref is None:
            raise FileNotFoundError(f"{record.dataset_id}/{record.record_id}: expected input file is missing")
        return file_ref.path

    @staticmethod
    def image_entity(record: BronzeRecord, file_ref, run_id: str, version: str, params_hash: str, processed_at: str, image, metrics):
        import hashlib

        from thesis_ingest.silver.models import SilverEntity
        entity_id = hashlib.sha256(f"{record.dataset_id}:{file_ref.file_id}:{version}:image".encode()).hexdigest()
        return SilverEntity(
            image_id=entity_id, dataset_id=record.dataset_id, modality="image",
            patient_id=record.patient_id, recording_id=record.record_id,
            width=metrics["width"], height=metrics["height"], bit_depth=metrics["bit_depth"],
            qc_flags=[], bronze_file_id=file_ref.file_id, bronze_sha256=file_ref.sha256,
            run_id=run_id, processing_version=version, params_hash=params_hash,
            processed_at=processed_at, metadata={**record.attributes, **record.subject_attributes}, metrics=metrics,
        )
