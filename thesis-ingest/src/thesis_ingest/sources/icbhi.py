import csv
import hashlib
import logging
import os
import re
import shutil
import tempfile
import wave
import zipfile
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import ClassVar

from thesis_ingest.core.hashing import sha256
from thesis_ingest.core.models import DatasetInfo, FilePlan, RecordPlan
from thesis_ingest.sources.base import IngestContext, Source
from thesis_ingest.sources.util import read_wav_header
from thesis_ingest.storage.local import restore_output_acl

log = logging.getLogger(__name__)


class ICBHISource(Source):
    info = DatasetInfo(
        "icbhi",
        "ICBHI 2017 respiratory sounds",
        "audio",
        "https://ai4eu.dei.uc.pt/respiratory-sounds-dataset/",
        "2017",
        "Freely available for research",
        "registered",
    )
    pattern = re.compile(
        r"^(?P<pid>\d+)_(?P<idx>[^_]+)_(?P<loc>[A-Za-z]{2})_"
        r"(?P<mode>sc|mc)_(?P<equip>[^_.]+)$",
        re.IGNORECASE,
    )
    _extensions: ClassVar[set[str]] = {".wav", ".txt", ".csv"}

    def prepare(self, ctx: IngestContext) -> None:
        source = ctx.settings.icbhi_source
        self.file_provenance: dict[str, dict[str, str]] = {}
        source_digest = sha256(source) if source and source.is_file() else None
        if source and source.exists():
            if source.is_file():
                self._copy_zip(ctx, source, source_digest)
            else:
                self._copy_folder(ctx, source)
        elif not any(
            Path(rel).suffix.lower() == ".wav"
            for rel, _ in ctx.storage.dataset_files("icbhi")
        ):
            raise FileNotFoundError(
                "ICBHI_SOURCE must point to the downloaded ZIP or extracted folder; "
                "no ICBHI WAV files were found in Bronze storage. Download the dataset "
                "manually from https://ai4eu.dei.uc.pt/respiratory-sounds-dataset/ "
                "and set ICBHI_SOURCE to its ZIP or extracted directory."
            )

        entries = ctx.storage.dataset_files("icbhi")
        usable_wavs = [
            path
            for _, path in entries
            if path.suffix.lower() == ".wav" and self.pattern.fullmatch(path.stem)
        ]
        if not usable_wavs:
            raise FileNotFoundError(
                "ICBHI input contains no recording WAVs with expected names like "
                "101_1b1_Al_sc_Meditron.wav. Set ICBHI_SOURCE in .env to the "
                "downloaded ZIP or extracted ICBHI folder. In Docker, the source is "
                "mounted into the Airflow scheduler at /data/icbhi-source."
            )
        self.files = [path for _, path in entries]
        self.diagnosis: dict[str, str] = {}
        self.diagnosis_sources: dict[str, dict[str, object]] = {}
        self.demographics: dict[str, dict[str, object]] = {}
        self.demographic_sources: dict[str, dict[str, object]] = {}
        for relative, path in entries:
            lower = path.name.lower()
            if "diagnos" in lower:
                reference = {
                    **ctx.metadata_reference("icbhi", relative, "diagnosis_labels"),
                    "source_member": self.file_provenance.get(path.name, {}),
                }
                for line in path.read_text(errors="replace").splitlines():
                    fields = [part.strip() for part in line.replace(",", " ").split()]
                    if len(fields) >= 2 and fields[0].isdigit():
                        self.diagnosis[fields[0]] = " ".join(fields[1:])
                        self.diagnosis_sources[fields[0]] = reference
            elif "demographic" in lower:
                reference = {
                    **ctx.metadata_reference("icbhi", relative, "demographics"),
                    "source_member": self.file_provenance.get(path.name, {}),
                }
                demographics = self._read_demographics(path)
                self.demographics.update(demographics)
                self.demographic_sources.update(
                    {patient_id: reference for patient_id in demographics}
                )

    @staticmethod
    def _safe_basename(member_name: str) -> str:
        """Flatten a ZIP member using either POSIX or Windows path separators."""
        posix_name = member_name.replace("\\", "/")
        basename = PurePosixPath(posix_name).name
        # Reject empty/dot entries and Windows drive-like names; these are not
        # valid dataset filenames and should never become storage paths.
        invalid_windows_characters = set('<>:"|?*')
        if (
            not basename
            or basename in {".", ".."}
            or PureWindowsPath(basename).drive
            or any(ord(char) < 32 or char in invalid_windows_characters for char in basename)
            or basename.endswith((".", " "))
        ):
            raise ValueError(f"unsafe ICBHI archive member name: {member_name!r}")
        return basename

    @staticmethod
    def _write_atomic(source, destination: Path) -> None:
        destination.parent.mkdir(parents=True, exist_ok=True)
        fd, temp_name = tempfile.mkstemp(
            prefix=f".{destination.name}.", suffix=".part", dir=destination.parent
        )
        try:
            with os.fdopen(fd, "wb") as target:
                shutil.copyfileobj(source, target, length=1024 * 1024)
                target.flush()
                os.fsync(target.fileno())
            restore_output_acl(Path(temp_name))
            os.replace(temp_name, destination)
        except BaseException:
            try:
                os.unlink(temp_name)
            except FileNotFoundError:
                pass
            raise

    @staticmethod
    def _stream_sha256(stream) -> str:
        digest = hashlib.sha256()
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
        stream.seek(0)
        return digest.hexdigest()

    def _copy_member(
        self, ctx: IngestContext, basename: str, stream, size: int, source_digest: str
    ) -> None:
        # A same-size file is not necessarily the same source member. Compare
        # content hashes before skipping, then replace atomically when changed.
        errors: list[str] = []
        for destination in ctx.storage.paths(ctx.storage.uri("icbhi", basename)):
            try:
                destination.parent.mkdir(parents=True, exist_ok=True)
                if (
                    destination.is_file()
                    and destination.stat().st_size == size
                    and sha256(destination) == source_digest
                ):
                    return
                stream.seek(0)
                self._write_atomic(stream, destination)
                return
            except OSError as exc:
                errors.append(f"{destination.parent}: {exc.strerror or exc}")
        raise PermissionError(
            "Cannot copy ICBHI input into any configured Bronze location. "
            f"Checked {'; '.join(errors)}. In Docker, make the host ./bronze directory "
            "writable by the Airflow container user (commonly uid 50000, gid 0)."
        )

    def _copy_zip(self, ctx: IngestContext, source: Path, source_digest: str | None) -> None:
        try:
            with zipfile.ZipFile(source) as archive:
                seen: dict[str, tuple[int, str]] = {}
                for member in archive.infolist():
                    if member.is_dir():
                        continue
                    basename = self._safe_basename(member.filename)
                    if Path(basename).suffix.lower() not in self._extensions:
                        continue
                    previous = seen.get(basename)
                    if previous is not None:
                        raise ValueError(
                            f"ICBHI archive contains duplicate flattened filename "
                            f"{basename!r} ({previous[1]!r} and {member.filename!r}); "
                            "cannot preserve both files in the Bronze layout."
                        )
                    seen[basename] = (member.file_size, member.filename)
                    with archive.open(member, "r") as contents:
                        member_digest = self._stream_sha256(contents)
                    with archive.open(member, "r") as contents:
                        self._copy_member(ctx, basename, contents, member.file_size, member_digest)
                    self.file_provenance[basename] = {
                        "source": f"icbhi://input/{source.name}",
                        "member": member.filename,
                        "source_sha256": source_digest or "",
                        "member_sha256": member_digest,
                    }
        except zipfile.BadZipFile as exc:
            raise ValueError(f"ICBHI_SOURCE is not a readable ZIP archive: {source}") from exc

    def _copy_folder(self, ctx: IngestContext, source: Path) -> None:
        seen: dict[str, Path] = {}
        for path in sorted(source.rglob("*")):
            if not path.is_file() or path.suffix.lower() not in self._extensions:
                continue
            basename = self._safe_basename(path.name)
            previous = seen.get(basename)
            if previous is not None:
                raise ValueError(
                    f"ICBHI input contains duplicate flattened filename {basename!r} "
                    f"({previous} and {path}); cannot preserve both files in Bronze."
                )
            seen[basename] = path
            with path.open("rb") as contents:
                member_digest = self._stream_sha256(contents)
            with path.open("rb") as contents:
                self._copy_member(ctx, basename, contents, path.stat().st_size, member_digest)
            self.file_provenance[basename] = {
                "source": f"icbhi://input/{source.name}",
                "member": path.relative_to(source).as_posix(),
                "source_sha256": "",
                "member_sha256": member_digest,
            }

    @staticmethod
    def _read_demographics(path: Path) -> dict[str, dict[str, object]]:
        fields = (
            "patient_id",
            "age",
            "sex",
            "adult_bmi",
            "child_weight_kg",
            "child_height_cm",
        )
        result: dict[str, dict[str, object]] = {}
        with path.open(newline="", encoding="utf-8-sig", errors="replace") as stream:
            rows = list(csv.reader(stream))
        for row in rows:
            if not row:
                continue
            values = [value.strip() for value in row]
            if not values[0].isdigit():
                continue  # header or non-record row
            attrs: dict[str, object] = {}
            for key, value in zip(fields[1:], values[1:]):
                if not value or value.upper() in {"NA", "N/A", "NAN", "-"}:
                    continue
                if key != "sex":
                    try:
                        number = float(value)
                    except ValueError:
                        attrs[key] = value
                    else:
                        attrs[key] = int(number) if number.is_integer() else number
                else:
                    attrs[key] = value
            result[values[0]] = attrs
        return result

    def plan(self, ctx: IngestContext):
        files = sorted(self.files, key=lambda path: path.name.lower())
        metadata = [
            FilePlan(path.name, None, role="metadata")
            for path in files
            if "diagnos" in path.name.lower()
            or "demographic" in path.name.lower()
            or "train" in path.name.lower()
            or "test" in path.name.lower()
        ]
        yield RecordPlan("_metadata", None, metadata, "csv", modality="audio")

        groups: dict[str, dict[str, Path]] = {}
        for path in files:
            match = self.pattern.fullmatch(path.stem)
            if match is None:
                continue
            suffix = path.suffix.lower()
            if suffix not in {".wav", ".txt"}:
                log.warning("Skipping unsupported ICBHI recording file %s", path.name)
                continue
            groups.setdefault(path.stem, {})[suffix] = path

        for record_id, grouped in sorted(groups.items()):
            match = self.pattern.fullmatch(record_id)
            assert match is not None
            record_files = [
                FilePlan(path.name, None, role="audio" if suffix == ".wav" else "annotation")
                for suffix, path in sorted(grouped.items())
            ]
            for required_suffix, role in ((".wav", "audio"), (".txt", "annotation")):
                if required_suffix not in grouped:
                    missing_name = f"{record_id}{required_suffix}"
                    log.warning("ICBHI record %s is missing required %s file", record_id, missing_name)
                    record_files.append(FilePlan(missing_name, None, role=role))
            patient_id = match.group("pid")
            attrs: dict[str, object] = {
                "location": match.group("loc"),
                "mode": match.group("mode"),
                "equipment": match.group("equip"),
                "source_file_provenance": [
                    self.file_provenance[file_plan.rel_path]
                    for file_plan in record_files
                    if file_plan.rel_path in self.file_provenance
                ],
            }
            if patient_id in self.diagnosis:
                attrs["diagnosis"] = self.diagnosis[patient_id]
            if patient_id in self.demographics:
                attrs.update(self.demographics[patient_id])
            attrs["dataset_metadata_sources"] = [
                references[patient_id]
                for references in (self.diagnosis_sources, self.demographic_sources)
                if patient_id in references
            ]
            yield RecordPlan(record_id, patient_id, record_files, "wav", attrs, "audio")

    def enrich(self, plan: RecordPlan, paths: dict[str, Path]) -> None:
        wav = next((path for path in paths.values() if path.suffix.lower() == ".wav"), None)
        if wav:
            try:
                plan.attrs.update(read_wav_header(wav))
            except (EOFError, OSError, ValueError, wave.Error) as exc:
                plan.attrs["wav_error"] = str(exc)
        annotation = next(
            (path for path in paths.values() if path.suffix.lower() == ".txt"), None
        )
        if annotation:
            rows = [
                line.split()
                for line in annotation.read_text(errors="replace").splitlines()
                if line.strip()
            ]
            valid = [
                row
                for row in rows
                if len(row) >= 4 and row[2] in {"0", "1"} and row[3] in {"0", "1"}
            ]
            plan.attrs.update(
                {
                    "n_cycles": len(valid),
                    "n_crackle_cycles": sum(row[2] == "1" for row in valid),
                    "n_wheeze_cycles": sum(row[3] == "1" for row in valid),
                }
            )
