import csv
import gzip

from thesis_ingest.core.models import DatasetInfo, FilePlan, RecordPlan
from thesis_ingest.sources.base import Source


class VitalDBSource(Source):
    info = DatasetInfo("vitaldb", "VitalDB PPG tracks", "ppg", "https://api.vitaldb.net/", "1.0.0", "open access; see https://physionet.org/content/vitaldb/1.0.0/")
    def prepare(self, ctx):
        root = ctx.storage.dataset_dir("vitaldb") / "meta"; root.mkdir(parents=True, exist_ok=True)
        paths = {}
        for name in ("cases.csv", "trks.csv"):
            uri = ctx.storage.uri("vitaldb", f"meta/{name}")
            dest = ctx.storage.path(uri)
            if not dest.is_file():
                dest = ctx.storage.ensure(uri)
                response = ctx.client.get(f"https://api.vitaldb.net/{name[:-4]}"); response.raise_for_status(); dest.write_bytes(response.content)
            paths[name] = dest
        self.root = root
        self.trks_path = paths["trks.csv"]
        with paths["cases.csv"].open(newline="", encoding="utf-8-sig") as handle:
            self.cases = {row["caseid"]: row for row in csv.DictReader(handle)}
        self.tracks_source = ctx.metadata_reference("vitaldb", "meta/trks.csv", "track_index")
        self.cases_source = ctx.metadata_reference("vitaldb", "meta/cases.csv", "case_metadata")
    def plan(self, ctx):
        meta = [FilePlan("meta/cases.csv", None, role="label"), FilePlan("meta/trks.csv", None, role="label")]
        yield RecordPlan("_metadata", None, meta, "csv", modality="ppg")
        with self.trks_path.open(newline="", encoding="utf-8-sig") as handle:
            rows = list(csv.DictReader(handle))
        rows = sorted((r for r in rows if r.get("tname") == "SNUADC/PLETH"), key=lambda r: (int(r.get("caseid", 0)), r.get("tid", "")))[:ctx.settings.vitaldb_max_tracks]
        for row in rows:
            case, tid = row["caseid"], row["tid"]
            rel = f"tracks/{case}_{tid}.csv"
            sources = [self.tracks_source]
            if case in self.cases:
                sources.append(self.cases_source)
            attrs = {"subject_info": self.cases.get(case, {}), "dataset_metadata_sources": sources}
            yield RecordPlan(f"case{case}_{tid}", case, [FilePlan(rel, f"https://api.vitaldb.net/{tid}", role="waveform")], "csv", attrs=attrs, modality="ppg")
    def enrich(self, plan, paths):
        if plan.source_record_id == "_metadata":
            return
        path = next(iter(paths.values()), None)
        if not path: return
        with path.open("rb") as probe:
            compressed = probe.read(2) == b"\x1f\x8b"
        opener = gzip.open if compressed else open
        plan.native_format = "csv.gz" if compressed else "csv"
        first = last = None
        n_rows = n_missing = 0
        with opener(path, "rt", encoding="utf-8-sig", errors="replace", newline="") as handle:
            reader = csv.reader(handle)
            header = next(reader)
            for n_rows, row in enumerate(reader, 1):
                if row and row[0]:
                    last = float(row[0])
                    if first is None:
                        first = last
                for value in row[1:]:
                    if value.strip().lower() in ("", "nan"):
                        n_missing += 1
        if n_rows and header:
            if first is not None and last > first:
                plan.attrs.update(sampling_rate_hz=(n_rows - 1) / (last - first), duration_s=last - first)
            plan.attrs.update(channels=header[1:], n_rows=n_rows, n_missing=n_missing)
