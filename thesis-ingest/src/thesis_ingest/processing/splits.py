import csv
import hashlib
import re
from collections import defaultdict
from collections.abc import Iterable
from pathlib import Path


def subject_split(subject_id: str | None, version: str = "v1") -> str:
    """Assign a stable subject-level split, unchanged when feature versions change."""
    key = f"subject:{subject_id or 'unknown'}".encode()
    bucket = int.from_bytes(hashlib.sha256(key).digest()[:4], "big") % 100
    if bucket < 70:
        return "train"
    if bucket < 85:
        return "validation"
    return "test"


def audit_gold_splits(
    records: Iterable[tuple[str, str | None, str | None, str | None, int | None]],
) -> dict[str, str]:
    """Return candidate failures and refuse to extend an inconsistent release."""
    failures: dict[str, str] = {}
    existing: set[str] = set()
    by_digest: dict[str, dict[str, set[str]]] = defaultdict(lambda: defaultdict(set))
    for record_id, subject_id, digest, persisted_split, artifact_id in records:
        if artifact_id is not None:
            existing.add(record_id)
        if not subject_id or not subject_id.strip():
            failures[record_id] = "Gold requires a source subject identifier"
            continue
        expected = subject_split(subject_id)
        if artifact_id is not None and persisted_split != expected:
            failures[record_id] = "Existing Gold split differs from the subject split"
        if not digest:
            failures[record_id] = "Gold requires a catalogued Bronze source fingerprint"
            continue
        by_digest[digest][expected].add(record_id)

    for partitions in by_digest.values():
        if len(partitions) > 1:
            existing_partitions = [
                split for split, ids in partitions.items() if ids & existing
            ]
            for split, ids in partitions.items():
                if existing_partitions == [split]:
                    continue
                for record_id in ids:
                    failures[record_id] = "Identical recording content crosses subject splits"
    if existing.intersection(failures):
        raise ValueError(
            "Existing Gold artifacts fail the split audit. Review the release and rebuild "
            "Silver and Gold under a new processing version after correcting source metadata."
        )
    return failures


def discover_icbhi_splits(root: Path) -> dict[str, str]:
    """Read source-provided train/test lists without assuming a fixed filename/layout."""
    discovered: dict[str, str] = {}
    for path in sorted(root.glob("*")):
        if not path.is_file():
            continue
        name = path.name.lower()
        if not any(token in name for token in ("split", "train", "test")):
            continue
        default_split = (
            "test" if "test" in name and "train" not in name
            else "train" if "train" in name and "test" not in name
            else None
        )
        lines = path.read_text(encoding="utf-8-sig", errors="replace").splitlines()
        before = len(discovered)
        has_csv_header = lines and any(token in lines[0].lower() for token in ("record", "filename", "file_name", "split", "partition"))
        if path.suffix.lower() == ".csv" and has_csv_header:
            rows = csv.DictReader(lines)
            for row in rows:
                normalized = {str(key or "").strip().lower().replace(" ", "_"): value for key, value in row.items()}
                record = next((value for key, value in normalized.items() if any(token in key for token in ("record", "filename", "file_name", "sound")) and value), None)
                label = next((value for key, value in normalized.items() if "split" in key or key in {"set", "partition"} if value), None)
                split = _normalize_split(label) or default_split
                if record and split:
                    discovered[Path(record.strip()).stem] = split
            if len(discovered) > before:
                continue
        for line in lines:
            cells = [cell for cell in re.split(r"[\s,;\t]+", line.strip()) if cell]
            if not cells:
                continue
            label = next((_normalize_split(cell) for cell in cells if _normalize_split(cell)), None)
            record = next((cell for cell in cells if re.match(r"^\d+_", Path(cell).name)), None)
            split = label or default_split
            if record and split:
                discovered[Path(record).stem] = split
    return discovered


def _normalize_split(value: str | None) -> str | None:
    normalized = str(value or "").strip().lower()
    if normalized in {"train", "training"}:
        return "train"
    if normalized in {"test", "testing"}:
        return "test"
    if normalized in {"validation", "valid", "val"}:
        return "validation"
    return None
