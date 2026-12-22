"""PostgreSQL catalog for published pipelines and their task attempts."""

from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from thesis_ingest.catalog.db import connect, is_sqlite_dsn
from thesis_ingest.config import get_settings


def _connect():
    dsn = get_settings().catalog_dsn
    if not dsn or is_sqlite_dsn(dsn):
        raise ValueError("Project catalog requires a PostgreSQL CATALOG_DSN")
    return connect(dsn)


def register(manifest: dict) -> None:
    project_id, digest = manifest["id"], manifest["digest"]
    with _connect() as conn, conn.transaction():
        conn.execute(
            "INSERT INTO catalog.project(project_id) VALUES (%s) ON CONFLICT DO NOTHING",
            (project_id,),
        )
        inserted = conn.execute(
            """INSERT INTO catalog.project_release(project_id, digest, version, manifest)
               VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING RETURNING digest""",
            (project_id, digest, manifest["version"], Jsonb(manifest)),
        ).fetchone()
        if not inserted:
            existing = conn.execute(
                "SELECT manifest FROM catalog.project_release WHERE project_id=%s AND digest=%s",
                (project_id, digest),
            ).fetchone()
            if existing[0] != manifest:
                raise ValueError(
                    "Release digest already registered with a different manifest"
                )
            return
        conn.cursor().executemany(
            """INSERT INTO catalog.project_task(project_id, digest, step_id, definition)
               VALUES (%s, %s, %s, %s)""",
            [
                (project_id, digest, step["id"], Jsonb(step))
                for step in manifest["steps"]
            ],
        )


def record(
    manifest: dict,
    step_id: str,
    run_id: str,
    attempt: int,
    inputs: list[dict],
    output: dict | None = None,
    error: str | None = None,
) -> None:
    """Record a running or completed attempt. Retries use a new attempt number."""
    project_id, digest = manifest["id"], manifest["digest"]
    with _connect() as conn, conn.transaction():
        conn.execute(
            """INSERT INTO catalog.project_run(project_id, run_id, digest)
               VALUES (%s, %s, %s) ON CONFLICT (project_id, run_id) DO NOTHING""",
            (project_id, run_id, digest),
        )
        result = conn.execute(
            """INSERT INTO catalog.project_attempt AS a
                   (project_id, run_id, digest, step_id, attempt, inputs, output, error)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (project_id, run_id, step_id, attempt) DO UPDATE
               SET output=excluded.output, error=excluded.error,
                   recorded_at=CASE WHEN a.status='running' THEN clock_timestamp()
                                    ELSE a.recorded_at END
               WHERE a.digest=excluded.digest AND a.inputs=excluded.inputs
                 AND (a.status='running' OR
                      (a.output IS NOT DISTINCT FROM excluded.output
                       AND a.error IS NOT DISTINCT FROM excluded.error))""",
            (
                project_id,
                run_id,
                digest,
                step_id,
                attempt,
                Jsonb(inputs),
                Jsonb(output) if output is not None else None,
                error,
            ),
        )
        if not result.rowcount:
            raise ValueError("Conflicting record for existing project attempt")


def history(project_id: str) -> list[dict]:
    with _connect() as conn, conn.cursor(row_factory=dict_row) as cursor:
        cursor.execute(
            """SELECT a.project_id, a.digest, r.version, run_id, step_id, attempt, status,
                      inputs, output, output->'metrics' AS metrics, error,
                      a.recorded_at::text AS recorded_at
               FROM catalog.project_attempt a JOIN catalog.project_release r USING (project_id, digest)
               WHERE a.project_id=%s
               ORDER BY a.recorded_at DESC, run_id, step_id, attempt DESC""",
            (project_id,),
        )
        return cursor.fetchall()
