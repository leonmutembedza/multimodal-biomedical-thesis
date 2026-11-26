# thesis-ingest

Immutable local bronze ingestion for open multimodal biomedical datasets and a PostgreSQL metadata catalog.

## Setup (PowerShell)

```powershell
uv sync
Copy-Item .env.example .env
uv run thesis-ingest db migrate
uv run thesis-ingest db ping
```

Set `CATALOG_DSN` to the Aiven service URI and `BRONZE_ROOT` to the host bronze directory. The catalog stores logical `bronze://dataset/relative/path` URIs, never absolute paths.

## Commands

```powershell
uv run thesis-ingest list
uv run thesis-ingest run bidmc --limit 2
uv run thesis-ingest verify bidmc
uv run thesis-ingest find --dataset bidmc --role waveform --resolve
uv run thesis-ingest report
```

ICBHI requires a manual download because its portal requires login. Set `ICBHI_SOURCE` to the downloaded zip or extracted directory. NIH ChestX-ray14 uses the official Box metadata/archive links; do not use the requester-pays GCS bucket.

Airflow is intended for local Docker Desktop with WSL2. Share the Windows `D:` drive, keep LF line endings, and run `docker compose -f docker-compose.airflow.yml up`.

## Verification

Offline tests: `uv run pytest -q`; lint: `uv run ruff check src tests`. PostgreSQL integration requires `TEST_CATALOG_DSN` and an available database.
