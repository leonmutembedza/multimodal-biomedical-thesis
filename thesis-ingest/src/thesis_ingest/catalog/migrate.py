import sqlite3
from importlib.resources import files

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
