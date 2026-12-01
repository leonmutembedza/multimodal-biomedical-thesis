import csv
import logging
import math
import re
from itertools import chain
from pathlib import Path
from urllib.parse import quote

from thesis_ingest.core.download import download
from thesis_ingest.core.models import DatasetInfo, FilePlan, RecordPlan
from thesis_ingest.sources.physionet import PhysioNetSource

logger = logging.getLogger(__name__)
_RECORD_ID = re.compile(r"^(\d{6})(?:[_.].*|$)")


def _read_quality(path: Path) -> dict[str, dict[str, int | float | None]]:
    aliases = (
        {"id", "signal_id", "record_id"}, {"quality", "quality_label"},
        {"hr", "reference_hr_bpm", "reference_hr", "heart_rate"},
    )
    labels = {}
    with path.open(newline="", encoding="utf-8-sig") as handle:
        rows = csv.reader(handle)
        first = next(rows, [])
        if not first:
            raise ValueError("Empty BUT PPG quality and reference heart-rate CSV")
        headerless = bool(_RECORD_ID.fullmatch(first[0].strip()))
        if headerless:
            columns = (0, 1, 2)
            rows = chain([first], rows)
        else:
            normalized = [re.sub(r"\s+", "_", name.strip().lower()) for name in first]
            try:
                columns = tuple(next(i for i, name in enumerate(normalized) if name in group) for group in aliases)
            except RuntimeError as exc:
                raise ValueError("Unrecognized BUT PPG quality and heart-rate columns") from exc
        for line_number, row in enumerate(rows, 1 if headerless else 2):
            if not row:
                continue
            try:
                record, quality, heart_rate = (row[i].strip() for i in columns)
                match = _RECORD_ID.fullmatch(record)
                rate = float(heart_rate) if heart_rate else None
                if not match or quality not in {"", "0", "1"} or (rate is not None and not (math.isfinite(rate) and rate > 0)):
                    raise ValueError("invalid recording ID, binary label or heart rate")
            except (ValueError, IndexError) as exc:
                raise ValueError(f"Invalid BUT PPG quality row at CSV line {line_number}") from exc
            value = {"quality_label": int(quality) if quality else None, "reference_hr_bpm": rate}
            key = match[1]
            if key in labels and labels[key] != value:
                raise ValueError(f"Conflicting BUT PPG annotations for {key}")
            labels[key] = value
    if not labels:
        raise ValueError("BUT PPG quality CSV has no recording rows")
    return labels


class BUTPPGSource(PhysioNetSource):
    slug, version = "butppg", "2.0.0"
    info = DatasetInfo("butppg", "BUT PPG", "ppg", "https://physionet.org/content/butppg/2.0.0/", version, "PhysioNet open access")

    def prepare(self, ctx):
        super().prepare(ctx)
        self.quality = {}
        self.subject_info = {}
        self.metadata_sources = {}
        for checksum, rel in self.manifest:
            name = Path(rel).name.lower()
            if name not in {"quality-hr-ann.csv", "subject-info.csv"}:
                continue
            url = f"https://physionet.org/files/{self.slug}/{self.version}/{quote(rel, safe='/')}"
            path = download(ctx.client, ctx.storage, self.info.dataset_id, FilePlan(rel, url, checksum or None)).path
            if name == "quality-hr-ann.csv":
                self.quality = _read_quality(path)
                self.metadata_sources[name] = ctx.metadata_reference(self.info.dataset_id, rel, "quality_targets")
                continue
            with path.open(newline="", encoding="utf-8-sig") as handle:
                for row in csv.DictReader(handle):
                    key = (next(iter(row.values()), "") or "").strip().split("_")[0]
                    if key:
                        self.subject_info[key] = {k.strip().lower().replace(" ", "_"): v for k, v in row.items() if k}
            self.metadata_sources[name] = ctx.metadata_reference(self.info.dataset_id, rel, "recording_context")
        if not self.quality:
            logger.warning("BUT PPG manifest is missing quality-hr-ann.csv")

    def classify(self, rel_path):
        name = Path(rel_path).name
        match = re.match(r"^(\d{6})[_.]", name)
        if not match:
            return None, "metadata"
        lower = name.lower()
        role = next((r for suffix, r in (("_ppg.dat", "ppg_waveform"), ("_ppg.hea", "ppg_header"), ("_ecg.dat", "ecg_waveform"), ("_ecg.hea", "ecg_header"), ("_acc.dat", "acc_waveform"), ("_acc.hea", "acc_header"), (".qrs", "annotation")) if lower.endswith(suffix)), "data")
        return match.group(1), role

    def build_record(self, record_id, files):
        return RecordPlan(record_id, record_id[:3], files, "wfdb", modality="ppg")

    def enrich(self, plan, paths):
        key = plan.source_record_id
        references = []
        if key in self.quality:
            plan.attrs.update(self.quality[key])
            references.append(self.metadata_sources["quality-hr-ann.csv"])
        if key in self.subject_info:
            plan.attrs["subject_info"] = self.subject_info[key]
            references.append(self.metadata_sources["subject-info.csv"])
        if references:
            plan.attrs["dataset_metadata_sources"] = references
