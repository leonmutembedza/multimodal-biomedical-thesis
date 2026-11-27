# Multimodal Biomedical Pipeline

Local-first ingestion and Bronze, Silver, and Gold processing for open multimodal biomedical datasets, with a PostgreSQL metadata catalog.

## Run the dashboard locally

The dashboard uses React, TypeScript and Vite for the frontend, with a small Python JSON API for PostgreSQL and Airflow. Run Airflow in Docker if you want to trigger workflows; run the dashboard itself locally in two terminals:

```bash
# Terminal 1: Python API
uv sync
uv run multimodal-pipeline-api

# Terminal 2: frontend
cd frontend
npm install
npm run dev
```

Open <http://localhost:5173>. The API listens on <http://localhost:8000>; Vite proxies its `/api` requests. Set `CATALOG_DSN` in `.env`; to trigger Airflow, also set `AIRFLOW_PASSWORD` there. Changes to TSX and CSS hot-reload in the browser without rebuilding Docker images.

For image records in the dataset browser, start the local OHIF viewer in another terminal:

```bash
docker compose -f docker-compose.ohif.yml up -d
```

OHIF is available at <http://localhost:3000>. The dashboard opens it inside the record preview and sends local DICOMweb requests to the Python API. NIH ChestX-ray14 images are PNG, so the API serves a temporary DICOM Secondary Capture representation for OHIF; the original bronze PNG and its catalog checksum remain unchanged. Signal previews use interactive Plotly.js charts (loaded from the Plotly CDN).

## Linux desktop app (Tauri)

The frontend can also run in a Tauri 2 desktop window. The Python dashboard API remains a separate local service, and Airflow remains in Docker. Start the API and Airflow first, then run the desktop app from `frontend/`:

```bash
# Install the Tauri Linux build dependencies once (Debian/Ubuntu)
sudo apt update
sudo apt install libwebkit2gtk-4.1-dev build-essential curl wget file libxdo-dev libssl-dev libayatana-appindicator3-dev librsvg2-dev

# Install Rust with rustup if it is not already installed
# Then, from the repository:
cd frontend
npm install
npm run tauri dev
```

Build Linux packages with `npm run tauri build`; output packages are created under `frontend/src-tauri/target/release/bundle/`. Tauri uses the system WebKitGTK runtime, so small rendering differences from Chromium browsers can occur. See the [official Tauri Linux prerequisites](https://v2.tauri.app/start/prerequisites/) and [WebView notes](https://v2.tauri.app/reference/webview-versions/).

Vite ignores `frontend/src-tauri/target/` so Rust build artifacts do not consume file watchers. If Linux still reports `ENOSPC` for file watchers, raise the per-user inotify limit and restart the dev process:

```bash
echo 'fs.inotify.max_user_watches=524288' | sudo tee /etc/sysctl.d/99-tauri-watches.conf
sudo sysctl --system
```

If Cargo reports that `javascriptcoregtk-4.1` is missing, install `libwebkit2gtk-4.1-dev` from the dependency command above. It supplies the WebKitGTK and JavaScriptCore development libraries required by Tauri 2.

## Setup (PowerShell)

```powershell
uv sync
Copy-Item .env.example .env
uv run multimodal-biomedical-pipeline db migrate
uv run multimodal-biomedical-pipeline db ping
```

Set `CATALOG_DSN` to the Aiven service URI and `BRONZE_ROOT` to the host bronze directory. The catalog stores logical `bronze://dataset/relative/path` URIs, never absolute paths.

## Commands

```powershell
uv run multimodal-biomedical-pipeline list
uv run multimodal-biomedical-pipeline run bidmc --limit 2
uv run multimodal-biomedical-pipeline verify bidmc
uv run multimodal-biomedical-pipeline find --dataset bidmc --role waveform --resolve
uv run multimodal-biomedical-pipeline report
```

The former `thesis-ingest` and `thesis-dashboard-api` commands remain compatibility aliases while local environments migrate.

## Silver preprocessing

Silver has a dedicated dataset adapter registry and a shared local/Spark service. Both modes call the same pure modality transforms, run YAML-configured DQ checks, keep rejected rows in quarantine, and stage Parquet outputs before applying the run error-rate gate. Every accepted entity carries Bronze file ID and checksum, deterministic entity ID, processing version, parameter hash, run ID, and processing timestamp. Run/DQ/quarantine lineage is stored in PostgreSQL by migration `005_silver_framework.sql`.

Install the project and migrate the catalog before the first run:

```bash
uv sync
uv run multimodal-biomedical-pipeline db migrate
uv run multimodal-biomedical-pipeline silver list
```

Run Silver from the CLI (the UI submits the same request to the Silver Airflow DAG):

```bash
uv run multimodal-biomedical-pipeline silver run --dataset bidmc --mode local --workers 4 --limit 2 --dry-run
uv run multimodal-biomedical-pipeline silver run --dataset bidmc --mode local --workers 4
uv run multimodal-biomedical-pipeline silver run --dataset nih_cxr14 --mode local
```

Use `--mode spark --spark-master spark://host:7077` to select a configured Spark cluster. Spark is an explicit choice and fails with a configuration error instead of falling back. Remote workers must see matching Bronze and Silver roots; set `BRONZE_SPARK_ROOT` and `SILVER_SPARK_ROOT` to paths mounted on every worker. For local Spark, use `--spark-master 'local[*]'`. Install `uv sync --extra spark` on the Airflow driver and Spark workers.

Configuration is read from `.env` or environment variables: `SILVER_ROOT`, `SILVER_WORKERS`, `SILVER_TARGET_PPG_FS` (empty preserves source rates), `SILVER_TARGET_AUDIO_FS` (4000 Hz), `SILVER_MIN_SEGMENT_S`, `SILVER_MAX_ERROR_RATE`, `EXECUTION_MODE`, `SPARK_MASTER`, `SPARK_EXECUTORS`, `SPARK_PARTITIONS`, `BRONZE_SPARK_ROOT`, and `SILVER_SPARK_ROOT`. Dataset-specific filters and DQ dimensions/severity/thresholds live in `src/thesis_ingest/silver/rules/*.yaml`.

The six adapters normalize PPG (BIDMC, BUT PPG, VitalDB), heart-sound/respiratory audio (CirCor, ICBHI), and NIH PNG images. PPG selects the PPG channel, splits non-finite gaps, filters below Nyquist and computes pulse quality/heart-rate checks. Audio is downmixed, DC-corrected, filtered, resampled and peak-normalized; ICBHI respiratory cycles and CirCor segmentations are retained. NIH images are converted to 8-bit grayscale files while metadata, labels, optional split lists and bounding boxes are stored separately.

Run records are visible in `catalog.silver_processing_runs`, `catalog.silver_entities`, `catalog.dq_results`, and `catalog.quarantine`. Local outputs are versioned as `SILVER_ROOT/<dataset>/tables/versions/<version>/runs/<run_id>/`; `manifest.json` lists promoted Parquet partitions. The Silver catalog browser reads those entities and previews normalized signals/images.

The API and dashboard endpoints are `GET /api/silver/datasets` and `POST /api/silver/runs` with `{ "dataset_id": "bidmc", "execution_mode": "local" }`; the API triggers Airflow DAG `thesis_silver`. The DAG has source selection, Bronze discovery, modality-specific transform/DQ/quality-gate/promotion, and reconciliation tasks.

Gold currently remains on the existing `process-gold` implementation and its existing catalog tables; adapting Gold to consume the new `silver_entities` Parquet contract is a follow-up.

Airflow is intended for local Docker Desktop with WSL2. Share the Windows `D:` drive, keep LF line endings, and run `docker compose -f docker-compose.airflow.yml up`.

For Airflow 3, set distinct random values for `AIRFLOW_API_AUTH_JWT_SECRET` and `AIRFLOW_API_SECRET_KEY` in the untracked `.env` before starting Compose. Generate each with `openssl rand -hex 32`. Compose shares the JWT signing key between the scheduler and API server for task execution, and the API key for signed task-log access.

## Verification

Offline tests: `uv run pytest -q`; lint: `uv run ruff check src tests`. PostgreSQL integration requires `TEST_CATALOG_DSN` and an available database.
