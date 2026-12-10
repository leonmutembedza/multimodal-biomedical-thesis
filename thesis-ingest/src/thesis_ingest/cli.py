import json
import logging
from typing import Annotated

import typer

from thesis_ingest.catalog.db import connect, is_sqlite_dsn
from thesis_ingest.catalog.migrate import (
    import_postgres_catalog,
    import_sqlite_catalog,
    migrate,
)
from thesis_ingest.catalog.repository import CatalogRepository
from thesis_ingest.catalog.verify import verify
from thesis_ingest.config import get_settings
from thesis_ingest.sources.registry import make, names
from thesis_ingest.storage import make_storage

app = typer.Typer()
db_app = typer.Typer(); app.add_typer(db_app, name="db")
silver_app = typer.Typer(help="Silver-layer preprocessing")
app.add_typer(silver_app, name="silver")
logger = logging.getLogger(__name__)


def _catalog_safe_error(error: Exception, settings=None) -> str:
    """Remove configured storage roots before an exception is written to the catalog."""
    settings = settings or get_settings()
    message = str(error)
    for attribute in (
        "bronze_root", "silver_root", "gold_root", "gcs_bucket_mount",
        "local_bronze_root", "local_silver_root", "local_gold_root",
    ):
        root = getattr(settings, attribute, None)
        if root is None:
            continue
        path = str(root)
        if path:
            message = message.replace(path, "<configured-data-root>")
            try:
                message = message.replace(str(root.resolve()), "<configured-data-root>")
            except OSError:
                pass
    return message


@silver_app.command("list")
def silver_list():
    """List datasets supported by the Silver adapter registry."""
    from thesis_ingest.silver.service import dataset_registry

    for item in dataset_registry():
        typer.echo(f"{item['dataset_id']}\t{item['modality']}\t{item['display_name']}")


@silver_app.command("run")
def silver_run(
    dataset: str = typer.Option(..., "--dataset"),
    mode: str = typer.Option("local", "--mode", help="Execution mode: local or spark"),
    workers: int | None = typer.Option(None, "--workers"),
    limit: int | None = typer.Option(None, "--limit"),
    dry_run: bool = typer.Option(False, "--dry-run"),
    version: str = typer.Option("v3", "--version"),
    spark_master: str | None = typer.Option(None, "--spark-master"),
    spark_driver_host: str = typer.Option("", "--spark-driver-host"),
):
    """Preprocess Bronze data and quality-gate Silver outputs."""
    from dataclasses import asdict

    from thesis_ingest.silver.service import run_silver_pipeline

    try:
        result = run_silver_pipeline(dataset, mode, version, workers, limit, dry_run,
                                     spark_master, spark_driver_host)
    except Exception as exc:
        logger.exception("Silver pipeline failed for %s", dataset)
        typer.echo(f"Silver pipeline failed for {dataset}: {exc}", err=True)
        raise typer.Exit(1) from exc
    payload = result if isinstance(result, dict) else asdict(result)
    for key, value in payload.items():
        typer.echo(f"{key}: {value}")
    if not payload.get("promoted", True):
        raise typer.Exit(1)


def _format_bytes(value) -> str:
    size = float(value or 0)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if size < 1024 or unit == "TiB":
            return f"{size:.1f} {unit}" if unit != "B" else f"{int(size)} B"
        size /= 1024
    return f"{size:.1f} TiB"


def _report_table(rows) -> str:
    headers = ("DATASET", "RECORDS", "FILES", "BYTES", "RUN STATUS", "EXPECTED", "INGESTED", "FAILED")
    values = []
    for row in rows:
        values.append((
            str(row[0]), str(row[1]), str(row[2]), _format_bytes(row[3]),
            str(row[4] or "-"), str(row[5] if row[5] is not None else "-"),
            str(row[6] if row[6] is not None else "-"), str(row[7] if row[7] is not None else "-"),
        ))
    widths = [max(len(headers[i]), *(len(row[i]) for row in values)) for i in range(len(headers))]
    line = "+-" + "-+-".join("-" * width for width in widths) + "-+"
    output = [line, "| " + " | ".join(headers[i].ljust(widths[i]) for i in range(len(headers))) + " |", line]
    for row in values:
        output.append("| " + " | ".join(row[i].rjust(widths[i]) if i > 0 else row[i].ljust(widths[i]) for i in range(len(headers))) + " |")
    output.append(line)
    return "\n".join(output)

@db_app.command("migrate")
def db_migrate():
    for name in migrate(get_settings().catalog_dsn): typer.echo(name)

@db_app.command("import-postgres")
def db_import_postgres():
    """Copy existing PostgreSQL catalog rows into the local SQLite catalog."""
    settings = get_settings()
    if not settings.catalog_source_dsn:
        raise typer.BadParameter("Set CATALOG_SOURCE_DSN in .env to the old PostgreSQL URI")
    try:
        counts = import_postgres_catalog(settings.catalog_source_dsn, settings.catalog_dsn)
    except ValueError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(2) from exc
    except Exception as exc:
        # Never echo the source URI or credentials in CLI output.
        typer.echo(f"Catalog import failed ({type(exc).__name__}); check source connectivity and catalog migrations.", err=True)
        raise typer.Exit(1) from exc
    for table, count in counts.items():
        typer.echo(f"{table}: {count}")

@db_app.command("import-sqlite")
def db_import_sqlite(source_path: str = "catalog.db"):
    """Copy the previous local SQLite catalog into the configured PostgreSQL catalog."""
    settings = get_settings()
    try:
        counts = import_sqlite_catalog(source_path, settings.catalog_dsn)
    except ValueError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(2) from exc
    except Exception as exc:
        typer.echo(f"Catalog import failed ({type(exc).__name__}); check the target catalog and migrations.", err=True)
        raise typer.Exit(1) from exc
    for table, count in counts.items():
        typer.echo(f"{table}: {count}")

@db_app.command("ping")
def db_ping():
    dsn = get_settings().catalog_dsn
    try:
        with connect(dsn) as conn:
            if is_sqlite_dsn(dsn):
                typer.echo(f"SQLite {conn.execute('SELECT sqlite_version()').fetchone()[0]}")
            else:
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
        rows = CatalogRepository(conn).report()
    typer.echo(_report_table(rows) if rows else "No datasets found.")


@app.command("verify-gold")
def verify_gold(dataset: str, version: str = "v3"):
    """Verify all catalogued Gold artifact sizes and SHA-256 digests."""
    from thesis_ingest.gold.validation import verify_gold_inventory
    from thesis_ingest.storage import make_layer_storage

    settings = get_settings()
    storage = make_layer_storage(settings, "gold")
    checked = failed = 0
    with connect(settings.catalog_dsn) as conn:
        for record_id, schema in CatalogRepository(conn).iter_gold_artifacts(dataset, version):
            checked += 1
            problems = verify_gold_inventory(storage, dataset, schema)
            if problems:
                failed += 1
                for problem in problems:
                    typer.echo(f"{record_id}: {_catalog_safe_error(problem, settings)}", err=True)
    if not checked:
        typer.echo(f"No catalogued Gold records for {dataset}/{version}", err=True)
        raise typer.Exit(1)
    typer.echo(f"{dataset}/{version}: checked {checked} Gold records, {failed} failed")
    if failed:
        raise typer.Exit(1)


@app.command("gold-coverage")
def gold_coverage(
    dataset: str, version: str = "v3",
    require: Annotated[
        list[str] | None, typer.Option("--require", help="Target that must be populated in every record and target row."),
    ] = None,
):
    """Measure target coverage from the catalogued Gold files."""
    from thesis_ingest.gold.validation import (
        gold_target_coverage,
        require_complete_targets,
    )
    from thesis_ingest.storage import make_layer_storage

    settings = get_settings()
    try:
        with connect(settings.catalog_dsn) as conn:
            report = gold_target_coverage(
                make_layer_storage(settings, "gold"), dataset,
                CatalogRepository(conn).iter_gold_artifacts(dataset, version),
            )
    except (KeyError, OSError, TypeError, ValueError) as exc:
        typer.echo(_catalog_safe_error(exc, settings), err=True)
        raise typer.Exit(1) from exc
    typer.echo(json.dumps({"dataset": dataset, "version": version, **report}, indent=2))
    try:
        require_complete_targets(report, require or [])
    except ValueError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1) from exc


@app.command("process-silver")
def process_silver(
    dataset: str, version: str = "v3", limit: int | None = None,
    executor: str = typer.Option("local", "--executor"),
    spark_master: str = typer.Option("local[*]", "--spark-master"),
    spark_driver_host: str = typer.Option("", "--spark-driver-host"),
):
    """Normalize bronze records into modality-specific Silver artifacts."""
    from thesis_ingest.services.processing import process_silver as run_stage
    run_stage(dataset, version, limit, executor, spark_master, spark_driver_host)


@app.command("process-gold")
def process_gold(
    dataset: str, version: str = "v3", limit: int | None = None,
    executor: str = typer.Option("local", "--executor"),
    spark_master: str = typer.Option("local[*]", "--spark-master"),
    spark_driver_host: str = typer.Option("", "--spark-driver-host"),
):
    """Create subject-split ML features from completed Silver records."""
    from thesis_ingest.services.processing import process_gold as run_stage
    run_stage(dataset, version, limit, executor, spark_master, spark_driver_host)

@app.command("processing-report")
def processing_report(dataset: str | None = None):
    """Show silver/gold processing runs and completion counts."""
    with connect(get_settings().catalog_dsn) as conn:
        for row in CatalogRepository(conn).processing_report(dataset):
            typer.echo("\t".join(str(value) for value in row))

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
    from thesis_ingest.services.ingestion import ingest_source

    selected = names() if "all" in sources else sources
    failed = False
    for name in selected:
        try:
            typer.echo(f"running {name}")
            summary = ingest_source(name, limit, workers)
            typer.echo(f"{name}: {summary['status']}, {summary['ingested']}/{summary['expected']} files, {summary['failed']} failed records")
            failed = failed or summary["status"] != "succeeded"
        except Exception as exc:  # noqa: BLE001 - run all must continue to the next source
            failed = True
            typer.echo(f"{name}: failed: {exc}", err=True)
    if failed:
        raise typer.Exit(1)

def main():
    logging.basicConfig(level=logging.INFO)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    app()
