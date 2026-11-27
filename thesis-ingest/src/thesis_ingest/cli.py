import json
import logging
import re
from urllib.parse import urlsplit

import httpx
import typer

from thesis_ingest.catalog.db import connect
from thesis_ingest.catalog.migrate import migrate
from thesis_ingest.catalog.repository import CatalogRepository
from thesis_ingest.catalog.verify import verify
from thesis_ingest.config import get_settings
from thesis_ingest.processing.manifest import merge_jsonl
from thesis_ingest.processing.modalities import build_gold_record, process_silver_record
from thesis_ingest.processing.splits import discover_icbhi_splits, subject_split
from thesis_ingest.sources.base import IngestContext
from thesis_ingest.sources.registry import make, names
from thesis_ingest.storage import make_storage

app = typer.Typer()
db_app = typer.Typer(); app.add_typer(db_app, name="db")
logger = logging.getLogger(__name__)


def _catalog_safe_error(error: Exception, settings) -> str:
    message = repr(error)
    roots = [settings.bronze_root, settings.silver_root, settings.gold_root]
    if settings.icbhi_source:
        roots.append(settings.icbhi_source)
    for root in roots:
        absolute_path = str(root.expanduser().resolve())
        if absolute_path not in {".", "/"}:
            message = message.replace(absolute_path, "<configured-data-root>")
        if not root.is_absolute():
            relative_path = root.as_posix().rstrip("/")
            if relative_path:
                message = message.replace(f"{relative_path}/", "<configured-data-root>/")
                message = message.replace(f"{relative_path}\\", "<configured-data-root>/")
    return message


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
        rows = CatalogRepository(conn).report()
    typer.echo(_report_table(rows) if rows else "No datasets found.")

@app.command("process-silver")
def process_silver(dataset: str, version: str = "v2", limit: int | None = None):
    """Normalize bronze records into modality-specific Silver artifacts."""
    settings = get_settings()
    if not dataset.replace("_", "").isalnum() or dataset.startswith("_"):
        raise typer.BadParameter("dataset must be a registered dataset identifier")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", version):
        raise typer.BadParameter("version must be a 1–64 character path-safe identifier")
    output = settings.silver_root / dataset / f"records-{version}.jsonl"
    storage = make_storage(settings)
    with connect(settings.catalog_dsn) as conn:
        repo = CatalogRepository(conn)
        modality = repo.dataset_modality(dataset)
        candidates = [row for row in repo.processing_candidates(dataset, version) if row[4] is None]
        source_splits = discover_icbhi_splits(settings.bronze_root / dataset) if dataset == "icbhi" else {}
        if dataset == "icbhi" and not source_splits:
            logger.warning("ICBHI source split manifest not recognized under %s; Gold will use deterministic subject-level splits", settings.bronze_root / dataset)
        if limit is not None:
            candidates = candidates[:max(0, limit)]
        run_id = repo.start_processing(dataset, "silver", version)
        rows, failures = [], []
        split_fallbacks = 0
        try:
            for record_id, subject_id, attrs, bronze_uri, _ in candidates:
                try:
                    bronze_files = repo.processing_files(dataset, record_id)
                    files = [(role, storage.path(uri)) for role, uri in bronze_files]
                    result = process_silver_record(dataset, record_id, modality, files, settings.silver_root, version)
                    record_attrs = dict(attrs or {})
                    source_split = source_splits.get(record_id) if dataset == "icbhi" else None
                    if dataset == "circor":
                        for _, uri in bronze_files:
                            parts = [part.lower() for part in urlsplit(uri).path.split("/") if part]
                            if "training" in parts:
                                source_split = "train"
                                break
                            if "testing" in parts:
                                source_split = "test"
                                break
                    if source_split:
                        record_attrs["source_split"] = source_split
                    elif dataset in {"icbhi", "circor"}:
                        split_fallbacks += 1
                    item = {
                        "dataset_id": dataset,
                        "source_record_id": record_id,
                        "subject_id": subject_id,
                        "bronze_uri": bronze_uri,
                        "modality": modality,
                        "modality_attrs": record_attrs,
                        "processing_version": version,
                        **result,
                    }
                    rows.append(item)
                except Exception as exc:
                    logger.exception("Silver processing failed for %s/%s", dataset, record_id)
                    failures.append({"record_id": record_id, "error": _catalog_safe_error(exc, settings)})
            merge_jsonl(output, rows)
            repo.save_silver_manifest(run_id, dataset, version, rows)
            status = "succeeded" if not failures else "partial" if rows else "failed"
            if split_fallbacks:
                logger.warning("%s/%s records have no source-provided split; Gold will use subject-level hash splits", dataset, split_fallbacks)
            notes = None if not failures else json.dumps({"record_failures": failures[:50], "truncated": max(0, len(failures) - 50)})
            repo.finish_processing(run_id, status, len(candidates), len(rows), len(failures), notes)
        except Exception as exc:
            repo.finish_processing(run_id, "failed", len(candidates), len(rows), len(failures) + 1, _catalog_safe_error(exc, settings))
            raise
    typer.echo(f"silver: {dataset}, modality={modality}, {len(rows)}/{len(candidates)} records, {len(failures)} failed, {output}")
    if failures:
        raise typer.Exit(1)


@app.command("process-gold")
def process_gold(dataset: str, version: str = "v2", limit: int | None = None):
    """Create subject-split ML features from completed Silver records."""
    settings = get_settings()
    if not dataset.replace("_", "").isalnum() or dataset.startswith("_"):
        raise typer.BadParameter("dataset must be a registered dataset identifier")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", version):
        raise typer.BadParameter("version must be a 1–64 character path-safe identifier")
    output = settings.gold_root / dataset / f"records-{version}.jsonl"
    with connect(settings.catalog_dsn) as conn:
        repo = CatalogRepository(conn)
        modality = repo.dataset_modality(dataset)
        candidates = repo.gold_candidates(dataset, version)
        if limit is not None:
            candidates = candidates[:max(0, limit)]
        run_id = repo.start_processing(dataset, "gold", version)
        rows, failures = [], []
        try:
            for record_id, silver_uri, silver_metadata, subject_id in candidates:
                try:
                    metadata = silver_metadata if isinstance(silver_metadata, dict) else {}
                    attrs = metadata.get("modality_attrs", {})
                    if not isinstance(attrs, dict):
                        attrs = {}
                    result = build_gold_record(
                        dataset, record_id, modality, settings.silver_root, settings.gold_root,
                        metadata, attrs, subject_id, version,
                    )
                    result.update({
                        "dataset_id": dataset,
                        "source_record_id": record_id,
                        "silver_uri": silver_uri,
                        "split": metadata.get("modality_attrs", {}).get("source_split") or subject_split(subject_id, version),
                    })
                    rows.append(result)
                except Exception as exc:
                    logger.exception("Gold processing failed for %s/%s", dataset, record_id)
                    failures.append({"record_id": record_id, "error": _catalog_safe_error(exc, settings)})
            merge_jsonl(output, rows)
            repo.save_gold_manifest(run_id, dataset, version, rows)
            status = "succeeded" if not failures else "partial" if rows else "failed"
            notes = None if not failures else json.dumps({"record_failures": failures[:50], "truncated": max(0, len(failures) - 50)})
            repo.finish_processing(run_id, status, len(candidates), len(rows), len(failures), notes)
        except Exception as exc:
            repo.finish_processing(run_id, "failed", len(candidates), len(rows), len(failures) + 1, _catalog_safe_error(exc, settings))
            raise
    typer.echo(f"gold: {dataset}, modality={modality}, {len(rows)}/{len(candidates)} records, {len(failures)} failed, {output}")
    if failures:
        raise typer.Exit(1)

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
