"""Local record labels that can be included as Gold training targets."""

import json
import re
import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4


def _db(root: Path):
    root.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(root / "labels.sqlite3", timeout=10)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA busy_timeout=10000")
    db.executescript("""
        CREATE TABLE IF NOT EXISTS label_scheme (
            id TEXT PRIMARY KEY, dataset TEXT NOT NULL, version TEXT NOT NULL,
            name TEXT NOT NULL, values_json TEXT NOT NULL, created_at TEXT NOT NULL,
            UNIQUE(dataset, version, name)
        );
        CREATE TABLE IF NOT EXISTS record_label (
            dataset TEXT NOT NULL, version TEXT NOT NULL, target TEXT NOT NULL,
            record_id TEXT NOT NULL, value TEXT NOT NULL, updated_at TEXT NOT NULL,
            PRIMARY KEY(dataset, version, target, record_id)
        );
    """)
    return db


def values_by_record(dataset: str, version: str) -> dict[str, dict[str, str]]:
    # Called by Gold export, so resolve the project-local store from the shared config root.
    from thesis_ingest.config import PROJECT_ROOT

    with closing(_db(PROJECT_ROOT / ".runtime" / "ml")) as db:
        rows = db.execute(
            "SELECT target,record_id,value FROM record_label WHERE dataset=? AND version=?",
            (dataset, version),
        )
        values: dict[str, dict[str, str]] = {}
        for row in rows:
            values.setdefault(row["record_id"], {})[row["target"]] = row["value"]
        return values


def _schemes(db, dataset: str, version: str):
    rows = db.execute(
        "SELECT id,name,values_json,created_at FROM label_scheme WHERE dataset=? AND version=? ORDER BY created_at,name",
        (dataset, version),
    )
    return [dict(id=row["id"], name=row["name"], values=json.loads(row["values_json"]), created_at=row["created_at"])
            for row in rows]


def list_view(root: Path, dataset: str, version: str, target: str = "", offset: int = 0,
              limit: int = 50, search: str = "") -> dict:
    from thesis_ingest.ml import data

    offset, limit = max(0, int(offset)), min(max(1, int(limit)), 100)
    with closing(_db(root)) as db, db:
        schemes = _schemes(db, dataset, version)
    selected = next((item for item in schemes if item["name"] == target), schemes[0] if schemes else None)
    stream = iter(data._stream(dataset, version))
    features, _targets = next(stream)
    records, seen = [], set()
    query = search.casefold().strip()
    for row in stream:
        record_id = row["source_record_id"]
        if record_id in seen:
            continue
        seen.add(record_id)
        if query and query not in record_id.casefold():
            continue
        records.append({
            "id": record_id,
            "split": row["split"],
            "label": row.get(selected["name"]) if selected else None,
            "preview": {name: row.get(name) for name in features[:4]},
        })
    return {
        "schemes": schemes,
        "selected": selected["name"] if selected else "",
        "total": len(records),
        "labeled": sum(record["label"] is not None for record in records),
        "offset": offset,
        "limit": limit,
        "records": records[offset:offset + limit],
    }


def create_scheme(root: Path, dataset: str, version: str, name: str, values: list[str]) -> dict:
    from thesis_ingest.ml import data

    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,62}", name):
        raise ValueError("Label name must start with a letter and contain only letters, numbers, or underscores")
    if not isinstance(values, list):
        raise ValueError("Provide a list of label choices")
    choices = [value.strip() for value in values if isinstance(value, str) and value.strip()]
    if not 2 <= len(choices) <= 30 or len(set(choices)) != len(choices) or any(len(value) > 80 for value in choices):
        raise ValueError("Provide 2–30 unique label choices, each at most 80 characters")
    stream = iter(data._base_stream(dataset, version))
    features, targets = next(stream)
    if name in set(features) | {"source_record_id", "split"}:
        raise ValueError("Label name conflicts with a Gold feature or reserved column")
    if name in targets and any(row.get(name) is not None for row in stream):
        raise ValueError("This Gold target already contains labels; choose another target name")
    item = dict(id=uuid4().hex, dataset=dataset, version=version, name=name, values=choices,
                created_at=datetime.now(UTC).isoformat())
    with closing(_db(root)) as db, db:
        try:
            db.execute("INSERT INTO label_scheme VALUES (?,?,?,?,?,?)",
                       (item["id"], dataset, version, name, json.dumps(choices), item["created_at"]))
        except sqlite3.IntegrityError as exc:
            raise ValueError("A label with that name already exists for this dataset") from exc
    return item


def assign(root: Path, scheme_id: str, record_id: str, value: str) -> dict:
    from thesis_ingest.ml import data

    if not isinstance(scheme_id, str) or not re.fullmatch(r"[0-9a-f]{32}", scheme_id):
        raise ValueError("Invalid label scheme")
    if not isinstance(record_id, str) or not record_id.strip() or len(record_id) > 300:
        raise ValueError("Invalid record ID")
    with _db(root) as db:
        scheme = db.execute("SELECT dataset,version,name,values_json FROM label_scheme WHERE id=?", (scheme_id,)).fetchone()
        if not scheme:
            raise ValueError("Label scheme not found")
        choices = json.loads(scheme["values_json"])
        if value not in choices:
            raise ValueError("Choose one of this label's allowed values")
        stream = iter(data._base_stream(scheme["dataset"], scheme["version"]))
        next(stream)
        if not any(row["source_record_id"] == record_id for row in stream):
            raise ValueError("Record is not part of this Gold dataset version")
        db.execute(
            "INSERT INTO record_label VALUES (?,?,?,?,?,?) ON CONFLICT(dataset,version,target,record_id) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at",
            (scheme["dataset"], scheme["version"], scheme["name"], record_id, value, datetime.now(UTC).isoformat()),
        )
        return {"record_id": record_id, "target": scheme["name"], "value": value}
