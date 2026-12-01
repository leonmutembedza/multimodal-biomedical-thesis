import csv
import re
import wave
from dataclasses import replace
from pathlib import Path

from thesis_ingest.core.models import DatasetInfo, RecordPlan
from thesis_ingest.sources.physionet import PhysioNetSource
from thesis_ingest.sources.util import read_wav_header


class CirCorSource(PhysioNetSource):
    slug = "circor-heart-sound"
    info = DatasetInfo("circor", "CirCor DigiScope", "audio", "https://physionet.org/content/circor-heart-sound/", None, "Open Data Commons Attribution v1.0")
    _record_stem = re.compile(r"^\d+(?:_\d+)?_?(?:PV|TV|AV|MV|PhC)(?:_\d+)?$", re.IGNORECASE)

    def __init__(self, version="1.0.3"):
        super().__init__()
        self.version = version
        self.info = replace(self.info, source_version=version)
    def prepare(self, ctx):
        super().prepare(ctx); self.patient_info = {}
        for _, rel in self.manifest:
            if Path(rel).name.lower() == "training_data.csv":
                uri = ctx.storage.uri(self.info.dataset_id, rel)
                path = ctx.storage.path(uri)
                if not path.is_file():
                    path = ctx.storage.ensure(uri); response = ctx.client.get(f"https://physionet.org/files/{self.slug}/{self.version}/{rel}"); response.raise_for_status(); path.write_bytes(response.content)
                with path.open(newline="", encoding="utf-8-sig", errors="replace") as f: rows = list(csv.DictReader(f))
                if rows:
                    key = next((k for k in rows[0] if "patient" in k.lower() and "id" in k.lower()), next(iter(rows[0])))
                    self.patient_info = {str(row.get(key, "")): row for row in rows}
                    self.patient_metadata_source = ctx.metadata_reference(self.info.dataset_id, rel, "patient_labels")
                break
    def classify(self, rel_path):
        path = Path(rel_path)
        suffix = path.suffix.lower()
        if self._record_stem.fullmatch(path.stem):
            role = {".wav": "audio", ".hea": "header", ".tsv": "annotation", ".txt": "annotation"}.get(suffix)
            if role:
                return path.stem, role
        if suffix == ".txt" and path.stem.isdigit():
            return path.stem, "patient_info"
        return None, "metadata"
    def build_record(self, record_id, files):
        patient = re.match(r"\d+", record_id)
        return RecordPlan(record_id, patient.group(0) if patient else None, files,
                          "txt" if record_id.isdigit() else "wav", modality="audio")
    def enrich(self, plan, paths):
        audio = next((p for k, p in paths.items() if k.lower().endswith(".wav")), None)
        if audio:
            try: plan.attrs.update(read_wav_header(audio))
            except (OSError, wave.Error) as exc: plan.attrs["wav_error"] = str(exc)
        if plan.subject_id in getattr(self, "patient_info", {}):
            plan.attrs["subject_info"] = self.patient_info[plan.subject_id]
            plan.attrs["dataset_metadata_sources"] = [self.patient_metadata_source]
