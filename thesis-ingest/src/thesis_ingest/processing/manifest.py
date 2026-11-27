import json
from pathlib import Path
from typing import Any


def write_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".part")
    with tmp.open("w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False, allow_nan=False) + "\n")
    tmp.replace(path)


def merge_jsonl(path: Path, rows: list[dict[str, Any]]) -> None:
    """Merge completed record rows without erasing earlier incremental batches."""
    merged: dict[str, dict[str, Any]] = {}
    if path.exists():
        with path.open(encoding="utf-8") as handle:
            for line_number, line in enumerate(handle, start=1):
                if not line.strip():
                    continue
                row = json.loads(line)
                record_id = row.get("source_record_id") if isinstance(row, dict) else None
                if not record_id:
                    raise ValueError(f"{path}:{line_number}: manifest row has no source_record_id")
                merged[str(record_id)] = row
    for row in rows:
        record_id = row.get("source_record_id")
        if not record_id:
            raise ValueError("cannot merge a manifest row without source_record_id")
        merged[str(record_id)] = row
    write_jsonl(path, [merged[key] for key in sorted(merged)])
