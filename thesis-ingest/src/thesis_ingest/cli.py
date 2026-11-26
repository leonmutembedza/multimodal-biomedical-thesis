import logging

import httpx
import typer

from thesis_ingest.catalog.db import connect
from thesis_ingest.catalog.migrate import migrate
from thesis_ingest.catalog.repository import CatalogRepository
from thesis_ingest.catalog.verify import verify
from thesis_ingest.config import get_settings
from thesis_ingest.sources.base import IngestContext
from thesis_ingest.sources.registry import make, names
from thesis_ingest.storage import make_storage

app = typer.Typer()
db_app = typer.Typer(); app.add_typer(db_app, name="db")

@db_app.command("migrate")
def db_migrate():
    for name in migrate(get_settings().catalog_dsn): typer.echo(name)

@db_app.command("ping")
def db_ping():
    try:
        with connect(get_settings().catalog_dsn) as conn:
            typer.echo(conn.execute("SELECT version()").fetchone()[0])
    except Exception as exc:
        message = str(exc)
        if "getaddrinfo" in message: message = "catalog DNS lookup failed; check the Aiven service hostname and state"
        elif "password" in message or "authentication" in message: message = "catalog authentication failed; check CATALOG_DSN credentials"
        elif "ssl" in message.lower(): message = "catalog TLS connection failed; check sslmode/sslrootcert in CATALOG_DSN"
        raise typer.BadParameter(message) from exc

@app.command("list")
def list_sources():
    for name in names():
        source = make(name); typer.echo(f"{name}\t{source.info.access_tier}\t{source.info.notes or ''}")

@app.command("verify")
def verify_files(source: str, sample: int | None = None):
    settings = get_settings()
    with connect(settings.catalog_dsn) as conn:
        problems = verify(CatalogRepository(conn), make_storage(settings), source, sample)
    for problem in problems: typer.echo(problem, err=True)
    if problems: raise typer.Exit(1)

@app.command()
def report():
    with connect(get_settings().catalog_dsn) as conn:
        for row in CatalogRepository(conn).report(): typer.echo("\t".join(str(value) for value in row))

@app.command()
def find(dataset: str | None = None, modality: str | None = None, role: str | None = None, record: str | None = None, limit: int = 100, resolve: bool = False):
    settings = get_settings()
    with connect(settings.catalog_dsn) as conn:
        rows = CatalogRepository(conn).find(dataset, modality, role, record, limit)
    for row in rows:
        # v_raw_files.storage_uri is the 11th selected column.
        uri = row[10] if len(row) > 10 else row[0]
        typer.echo(f"{uri}\t{make_storage(settings).path(uri) if resolve else ''}".rstrip())

@app.command("run")
def run(sources: list[str], limit: int | None = None, workers: int | None = None):
    settings = get_settings(); selected = names() if "all" in sources else sources
    failed = False
    with httpx.Client(follow_redirects=True, timeout=settings.http_timeout_s, headers={"User-Agent": "thesis-ingest/0.1"}) as client:
        for name in selected:
            try:
                source = make(name); typer.echo(f"running {name}")
                with connect(settings.catalog_dsn) as conn:
                    from thesis_ingest.core.pipeline import run_ingest
                    summary = run_ingest(source, IngestContext(settings, client, make_storage(settings)), CatalogRepository(conn), limit, workers)
                    typer.echo(f"{name}: {summary.status}, {summary.ingested}/{summary.expected} files, {summary.failed} failed records")
                    failed = failed or summary.status != "succeeded"
            except Exception as exc:  # noqa: BLE001 - run all must continue to the next source
                failed = True; typer.echo(f"{name}: failed: {exc}", err=True)
    if failed: raise typer.Exit(1)

def main():
    logging.basicConfig(level=logging.INFO)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    app()
