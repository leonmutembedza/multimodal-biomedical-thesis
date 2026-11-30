"""Database connections for the local SQLite catalog and legacy PostgreSQL."""

from __future__ import annotations

import json
import re
import sqlite3
from contextlib import contextmanager
from datetime import date, datetime
from pathlib import Path
from typing import Any

import psycopg

from thesis_ingest.config import PROJECT_ROOT

CATALOG_ERRORS = (psycopg.Error, sqlite3.Error)
_JSON_COLUMNS = {
    "attributes", "modality_attrs", "channels", "quality_flags", "metadata", "labels",
    "feature_schema", "details", "dq_summary", "measured_value", "reasons", "qc_flags",
}


def _sqlite_path(dsn: str) -> Path:
    if dsn == "sqlite:///:memory:":
        return Path(":memory:")
    raw = dsn.removeprefix("sqlite:///")
    path = Path(raw)
    return path if path.is_absolute() else PROJECT_ROOT / path


def _json_load(value: Any) -> Any:
    if not isinstance(value, str):
        return value
    try:
        return json.loads(value)
    except (json.JSONDecodeError, TypeError):
        return value


class SQLiteRow(tuple):
    def __new__(cls, values: tuple[Any, ...], names: tuple[str, ...]):
        row = super().__new__(cls, values)
        row._names = names
        return row

    def __getitem__(self, key):
        return super().__getitem__(self._names.index(key) if isinstance(key, str) else key)

    def keys(self):
        return self._names


class SQLiteCursor:
    def __init__(self, connection: SQLiteConnection, cursor: sqlite3.Cursor):
        self.connection = connection
        self.cursor = cursor

    @property
    def description(self):
        return self.cursor.description

    def execute(self, query: str, params=()):
        sql, values = self.connection.prepare(query, params)
        self.cursor.execute(sql, values)
        return self

    def executemany(self, query: str, params):
        sql = _rewrite_sql(query)
        self.cursor.executemany(sql, [self.connection.adapt_params(row) for row in params])
        return self

    def _row(self, raw):
        if raw is None:
            return None
        names = tuple(column[0] for column in self.cursor.description or ())
        values = tuple(
            _json_load(value) if name in _JSON_COLUMNS else value
            for name, value in zip(names, raw, strict=True)
        )
        return SQLiteRow(values, names)

    def fetchone(self):
        return self._row(self.cursor.fetchone())

    def fetchall(self):
        return [self._row(row) for row in self.cursor.fetchall()]

    def fetchmany(self, size=None):
        rows = self.cursor.fetchmany(size) if size is not None else self.cursor.fetchmany()
        return [self._row(row) for row in rows]

    def __iter__(self):
        for row in self.cursor:
            yield self._row(row)


class SQLiteConnection:
    """Small psycopg-shaped wrapper so repositories can share a query path."""

    dialect = "sqlite"

    def __init__(self, database_path: Path):
        self.raw = sqlite3.connect(":memory:", isolation_level=None, check_same_thread=False)
        if str(database_path) == ":memory:":
            self.raw.execute("ATTACH DATABASE ':memory:' AS catalog")
        else:
            database_path.parent.mkdir(parents=True, exist_ok=True)
            self.raw.execute("ATTACH DATABASE ? AS catalog", (str(database_path),))
            self.raw.execute("PRAGMA catalog.journal_mode=WAL")
        self.raw.execute("PRAGMA foreign_keys=ON")
        self.raw.execute("PRAGMA busy_timeout=30000")
        self.raw.create_function("to_regclass", 1, self._to_regclass)
        # PostgreSQL's LEFT(string, length) scalar function is used by the
        # catalog queries to exclude pseudo-records. SQLite uses substr().
        self.raw.create_function("left", 2, self._left)

    @staticmethod
    def _to_regclass(name: str | None):
        if not name:
            return None
        value = str(name).replace('"', "")
        return value if value.startswith("catalog.") else f"catalog.{value}"

    @staticmethod
    def _left(value: Any, length: int | None):
        if value is None or length is None:
            return None
        return str(value)[: int(length)]

    @staticmethod
    def adapt_params(params):
        adapted = []
        for value in params or ():
            if hasattr(value, "obj") and type(value).__module__.startswith("psycopg"):
                value = value.obj
            if isinstance(value, (dict, list, tuple, set)):
                value = json.dumps(sorted(value) if isinstance(value, set) else value, allow_nan=False)
            elif isinstance(value, (datetime, date)):
                value = value.isoformat()
            elif hasattr(value, "hex") and type(value).__module__ == "uuid":
                value = str(value)
            adapted.append(value)
        return tuple(adapted)

    def prepare(self, query: str, params=()):
        sql = query
        values = list(params or ())
        any_match = re.search(r"([\w.]+)\s*=\s*ANY\(%s\)", sql, flags=re.IGNORECASE)
        if any_match:
            candidates = list(values.pop(0) or ())
            placeholders = ",".join("?" for _ in candidates) or "NULL"
            sql = sql[:any_match.start()] + f"{any_match.group(1)} IN ({placeholders})" + sql[any_match.end():]
            values = candidates + values
        return _rewrite_sql(sql), self.adapt_params(values)

    def execute(self, query: str, params=()):
        cursor = self.raw.cursor()
        sql, values = self.prepare(query, params)
        cursor.execute(sql, values)
        return SQLiteCursor(self, cursor)

    def cursor(self):
        return SQLiteCursor(self, self.raw.cursor())

    @contextmanager
    def transaction(self):
        nested = self.raw.in_transaction
        savepoint = "catalog_nested_transaction"
        self.raw.execute(f"SAVEPOINT {savepoint}" if nested else "BEGIN")
        try:
            yield self
        except Exception:
            self.raw.execute(f"ROLLBACK TO {savepoint}" if nested else "ROLLBACK")
            if nested:
                self.raw.execute(f"RELEASE {savepoint}")
            raise
        else:
            self.raw.execute(f"RELEASE {savepoint}" if nested else "COMMIT")

    def close(self):
        self.raw.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        try:
            if exc_type is not None and self.raw.in_transaction:
                self.raw.rollback()
        finally:
            self.close()


def _rewrite_sql(query: str) -> str:
    sql = query.replace("%s", "?")
    sql = re.sub(r"\bILIKE\b", "LIKE", sql, flags=re.IGNORECASE)
    sql = re.sub(r"\bnow\(\)", "CURRENT_TIMESTAMP", sql, flags=re.IGNORECASE)
    sql = re.sub(
        r"::(?:catalog\.[a-z_][\w]*|text\[\]|double precision|smallint|integer|bigint|numeric|real|text|uuid|boolean)",
        "", sql, flags=re.IGNORECASE,
    )
    sql = re.sub(r"jsonb_typeof\(", "json_type(", sql, flags=re.IGNORECASE)
    sql = re.sub(r"json_type\(([^)]+)\)\s*=\s*'number'", r"json_type(\1) IN ('integer','real')", sql, flags=re.IGNORECASE)
    sql = sql.replace("#>> '{}'", "->>'$'")
    sql = re.sub(
        r"attributes\s*=\s*catalog\.subject\.attributes\s*\|\|\s*EXCLUDED\.attributes",
        "attributes=json_patch(attributes, EXCLUDED.attributes)", sql, flags=re.IGNORECASE,
    )
    return sql


def is_sqlite_dsn(dsn: str) -> bool:
    return dsn.startswith("sqlite:")


def connect(dsn: str | None = None):
    if not dsn:
        from thesis_ingest.config import get_settings

        dsn = get_settings().catalog_dsn
    if not dsn:
        raise ValueError("CATALOG_DSN is required")
    if is_sqlite_dsn(dsn):
        return SQLiteConnection(_sqlite_path(dsn))
    return psycopg.connect(dsn, autocommit=True, connect_timeout=10)
