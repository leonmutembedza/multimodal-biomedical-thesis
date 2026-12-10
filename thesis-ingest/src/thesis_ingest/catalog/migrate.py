import json
import sqlite3
import uuid
from importlib.resources import files

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

from .db import connect, is_sqlite_dsn


def _sqlite_statements(script: str):
    """Split a SQLite migration safely, including triggers if they are added later."""
    buffer = ""
    for line in script.splitlines(keepends=True):
        buffer += line
        if sqlite3.complete_statement(buffer):
            if buffer.strip():
                yield buffer
            buffer = ""
    if buffer.strip() and not buffer.lstrip().startswith("--"):
        raise ValueError("incomplete SQL statement in SQLite migration")


def migrate(dsn: str) -> list[str]:
    with connect(dsn) as conn:
        if is_sqlite_dsn(dsn):
            conn.execute("CREATE TABLE IF NOT EXISTS catalog.schema_migrations (version TEXT PRIMARY KEY, applied_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)")
            migration_root = files("thesis_ingest").joinpath("migrations", "sqlite")
            done = {row[0] for row in conn.execute("SELECT version FROM catalog.schema_migrations").fetchall()}
            applied = []
            for resource in sorted(migration_root.iterdir(), key=lambda item: item.name):
                if resource.name.endswith(".sql") and resource.name not in done:
                    with conn.transaction():
                        for statement in _sqlite_statements(resource.read_text(encoding="utf-8")):
                            conn.execute(statement)
                        conn.execute("INSERT INTO catalog.schema_migrations(version) VALUES (%s)", (resource.name,))
                    applied.append(resource.name)
            return applied
        conn.execute("CREATE SCHEMA IF NOT EXISTS catalog")
        conn.execute("CREATE TABLE IF NOT EXISTS catalog.schema_migrations (version text primary key, applied_at timestamptz default now())")
        done = {r[0] for r in conn.execute("SELECT version FROM catalog.schema_migrations").fetchall()}
        applied = []
        for resource in sorted(files("thesis_ingest").joinpath("migrations").iterdir(), key=lambda x: x.name):
            if resource.name.endswith(".sql") and resource.name not in done:
                with conn.transaction(): conn.execute(resource.read_text())
                conn.execute("INSERT INTO catalog.schema_migrations(version) VALUES (%s)", (resource.name,)); applied.append(resource.name)
        return applied


def import_postgres_catalog(source_dsn: str, target_dsn: str) -> dict[str, int]:
    """Copy catalog rows into SQLite without modifying the PostgreSQL source."""
    if is_sqlite_dsn(source_dsn):
        raise ValueError("CATALOG_SOURCE_DSN must point to PostgreSQL")
    if not is_sqlite_dsn(target_dsn):
        raise ValueError("CATALOG_DSN must be a SQLite URI (for example, sqlite:///catalog.db) for this import")
    migrate(target_dsn)
    tables = (
        "dataset", "ingest_run", "ingest_failure", "subject", "record", "raw_file",
        "processing_run", "silver_record", "gold_artifact", "dataset_split", "quality_metric",
        "silver_processing_runs", "silver_entities", "dq_results", "quarantine",
    )
    counts: dict[str, int] = {}
    with connect(source_dsn) as source, connect(target_dsn) as target:
        available = {
            row[0] for row in source.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema='catalog'"
            ).fetchall()
        }
        with target.transaction():
            for table in tables:
                if table not in available:
                    continue
                cursor = source.execute(f'SELECT * FROM catalog."{table}"')
                columns = [column.name for column in cursor.description]
                identifiers = ",".join(f'"{column}"' for column in columns)
                placeholders = ",".join("%s" for _ in columns)
                insert = f'INSERT INTO catalog."{table}" ({identifiers}) VALUES ({placeholders}) ON CONFLICT DO NOTHING'
                copied = 0
                while rows := cursor.fetchmany(1000):
                    target.cursor().executemany(insert, rows)
                    copied += len(rows)
                counts[table] = copied
    return counts


def import_sqlite_catalog(source_path: str, target_dsn: str) -> dict[str, int]:
    """Copy the local SQLite catalog into PostgreSQL without changing its source."""
    if is_sqlite_dsn(target_dsn):
        raise ValueError("CATALOG_DSN must point to PostgreSQL for this import")
    source = sqlite3.connect(f"file:{source_path}?mode=ro", uri=True)
    # SQLite's attached-database view parser rejects cross-schema views in this
    # legacy catalog. writable_schema lets us inspect/copy tables without using views.
    source.execute("PRAGMA writable_schema=ON")
    table_names = {
        row[0] for row in source.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )
    }
    counts: dict[str, int] = {}
    tables = (
        "dataset", "ingest_run", "ingest_failure", "subject", "record", "raw_file",
        "processing_run", "silver_record", "gold_artifact", "dataset_split", "quality_metric",
        "silver_processing_runs", "silver_entities", "dq_results", "quarantine",
    )
    try:
        with psycopg.connect(target_dsn, autocommit=True, connect_timeout=10) as target, target.transaction():
            for table in tables:
                    if table not in table_names:
                        continue
                    source_columns = [row[1] for row in source.execute(
                        f'PRAGMA table_info("{table}")'
                    )]
                    target_columns = [row[0] for row in target.execute(
                        "SELECT column_name FROM information_schema.columns "
                        "WHERE table_schema='catalog' AND table_name=%s ORDER BY ordinal_position",
                        (table,),
                    )]
                    columns = [name for name in source_columns if name in target_columns]
                    if not columns:
                        continue
                    enum_columns = {
                        ("dataset", "modality"): "catalog.modality",
                        ("dataset", "access_tier"): "catalog.access_tier",
                        ("ingest_run", "status"): "catalog.run_status",
                        ("record", "modality"): "catalog.modality",
                    }
                    placeholders = [
                        sql.SQL("%s::{}").format(sql.SQL(enum_columns[(table, name)]))
                        if (table, name) in enum_columns else sql.Placeholder()
                        for name in columns
                    ]
                    query = sql.SQL("INSERT INTO catalog.{} ({}) VALUES ({}) ON CONFLICT DO NOTHING").format(
                        sql.Identifier(table),
                        sql.SQL(",").join(map(sql.Identifier, columns)),
                        sql.SQL(",").join(placeholders),
                    )
                    json_columns = {
                        row[0] for row in target.execute(
                            "SELECT column_name FROM information_schema.columns "
                            "WHERE table_schema='catalog' AND table_name=%s AND data_type='jsonb'",
                            (table,),
                        )
                    }
                    array_columns = {
                        row[0] for row in target.execute(
                            "SELECT column_name FROM information_schema.columns "
                            "WHERE table_schema='catalog' AND table_name=%s AND data_type='ARRAY'",
                            (table,),
                        )
                    }
                    uuid_columns = {
                        row[0] for row in target.execute(
                            "SELECT column_name FROM information_schema.columns "
                            "WHERE table_schema='catalog' AND table_name=%s AND data_type='uuid'",
                            (table,),
                        )
                    }
                    boolean_columns = {
                        row[0] for row in target.execute(
                            "SELECT column_name FROM information_schema.columns "
                            "WHERE table_schema='catalog' AND table_name=%s AND data_type='boolean'",
                            (table,),
                        )
                    }
                    rows = source.execute(
                        f'SELECT {", ".join(chr(34) + name + chr(34) for name in columns)} FROM "{table}"'
                    )
                    copied = 0
                    while True:
                        batch = rows.fetchmany(1000)
                        if not batch:
                            break
                        adapted = []
                        for row in batch:
                            values = []
                            for name, value in zip(columns, row, strict=True):
                                if value is not None and name in json_columns:
                                    value = Jsonb(json.loads(value) if isinstance(value, str) else value)
                                elif value is not None and name in array_columns:
                                    value = json.loads(value) if isinstance(value, str) else value
                                elif value is not None and name in uuid_columns:
                                    value = uuid.UUID(str(value))
                                elif value is not None and name in boolean_columns:
                                    value = bool(value)
                                values.append(value)
                            adapted.append(values)
                        target.cursor().executemany(query, adapted)
                        copied += len(batch)
                    counts[table] = copied
                    if table in {"ingest_failure", "subject", "record", "raw_file", "silver_record", "gold_artifact", "quality_metric", "dq_results", "quarantine"}:
                        pk_column = {
                            "ingest_failure": "failure_pk", "subject": "subject_pk", "record": "record_pk",
                            "raw_file": "file_pk", "silver_record": "silver_pk", "gold_artifact": "gold_pk",
                            "quality_metric": "metric_pk", "dq_results": "dq_result_id", "quarantine": "quarantine_id",
                        }[table]
                        sequence = target.execute(
                            "SELECT pg_get_serial_sequence(%s, %s)", (f"catalog.{table}", pk_column)
                        ).fetchone()[0]
                        if sequence:
                            target.execute(sql.SQL("SELECT setval(%s, COALESCE((SELECT MAX({}) FROM catalog.{}), 1), EXISTS (SELECT 1 FROM catalog.{}))").format(
                                sql.Identifier(pk_column), sql.Identifier(table), sql.Identifier(table)
                            ), (sequence,))
        return counts
    finally:
        source.close()
