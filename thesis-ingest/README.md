# Multimodal Biomedical Pipeline

Local-first ingestion and Bronze, Silver, and Gold processing for open multimodal biomedical datasets, with a local PostgreSQL metadata catalog.

Use [Workbook projects](docs/pipeline-projects.md) to author Python or PySpark tasks, publish versioned Airflow DAGs, and inspect outputs. Read [shared deployment security](docs/projects-security.md) before granting other users access.

## Run the full local stack

After creating `.env` from `.env.example`, start the local PostgreSQL catalog, Airflow, OHIF, API, and web dashboard together:

```bash
bash scripts/start_all.sh
```

The launcher builds/starts Docker services, starts the API and Vite dashboard in the background, and waits for each service to respond. Open <http://localhost:5173> for the dashboard, <http://localhost:8080> for Airflow, and <http://localhost:3000> for OHIF. The local API health endpoint is <http://localhost:8000/api/health>. Logs and PID files are stored in the ignored `.runtime/` directory.

Use the same script to check or stop the stack:

```bash
bash scripts/start_all.sh status
bash scripts/start_all.sh stop
```

The script requires Docker Compose, `uv`, `curl`, a populated `.env` with `CATALOG_DB_PASSWORD`, and installed frontend dependencies (`cd frontend && npm install` once). For separate frontend development terminals, run the API with `uv run multimodal-pipeline-api` and Vite with `cd frontend && npm run dev`.

The dashboard uses React, TypeScript and Vite for the frontend, with a small Python JSON API for the local PostgreSQL catalog and Airflow. Changes to TSX and CSS hot-reload in the browser without rebuilding Docker images. Set `CATALOG_DSN` and `AIRFLOW_PASSWORD` in `.env` as needed.

The dashboard's AI/ML workspace covers Gold dataset exploration, isolated CPU experiments, model registration, and read-only experiment agents. See [AI/ML workspace setup and scope](docs/ai-ml.md) for worker and optional MLflow configuration.

To open the dashboard from a phone or another computer on the same Wi-Fi, restart Vite and browse to `http://<computer-LAN-IP>:5173` (find the address with `hostname -I`). Vite listens on the computer's network interfaces and proxies API and OHIF DICOM requests to the loopback-only API. If Ubuntu's firewall is enabled, allow the frontend port with `sudo ufw allow 5173/tcp`; do not expose port 8000 for this setup.

For image records in the dataset browser, the launcher starts OHIF. To start it separately:

```bash
docker compose -f docker-compose.ohif.yml up -d
```

OHIF is available at <http://localhost:3000>. The dashboard opens it inside the record preview and sends local DICOMweb requests to the Python API. For another device on the same Wi-Fi, allow the viewer port with `sudo ufw allow 3000/tcp`; the viewer will use the computer's LAN address automatically. NIH ChestX-ray14 images are PNG, so the API serves a temporary DICOM Secondary Capture representation for OHIF; the original bronze PNG and its catalog checksum remain unchanged. Signal previews use interactive Plotly.js charts (loaded from the Plotly CDN).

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

The catalog runs in its own local PostgreSQL 16 Docker service, separate from Airflow's metadata database. The catalog is published only on `127.0.0.1:5434`; Airflow containers connect over the Compose network. Set a private `CATALOG_DB_PASSWORD` and matching `CATALOG_DSN` in `.env`. The catalog stores logical `bronze://dataset/relative/path` URIs, never absolute data paths.

On Linux, install the `acl` package for local bind mounts. The launcher runs `bash scripts/prepare_layers.sh` before Compose starts. Run it yourself before a direct Compose start. It grants the Airflow scheduler (UID 50000) access to host-owned Bronze, Silver and Gold roots and sets inherited permissions for the host user and scheduler. Existing subdirectories retain their own permissions. GCS FUSE uses the mount settings in the [storage guide](docs/gcp-storage.md). Start the catalog and apply schema migrations with:

```bash
docker compose -f docker-compose.airflow.yml up -d catalog-db
uv run multimodal-biomedical-pipeline db migrate
uv run multimodal-biomedical-pipeline db ping
```

When moving an existing local SQLite catalog, keep a backup and run `uv run multimodal-biomedical-pipeline db import-sqlite catalog.db` once after updating `.env` to the PostgreSQL DSN. The import is additive; it does not delete or alter the SQLite source. Airflow's init service applies catalog migrations automatically on startup.

## Commands

```powershell
uv run multimodal-biomedical-pipeline list
uv run multimodal-biomedical-pipeline run bidmc --limit 2
uv run multimodal-biomedical-pipeline verify bidmc
uv run multimodal-biomedical-pipeline find --dataset bidmc --role waveform --resolve
uv run multimodal-biomedical-pipeline report
```

The former `thesis-ingest` and `thesis-dashboard-api` commands remain compatibility aliases while local environments migrate.

## Data lookup across GCS and local storage

The dashboard, ingestion pipeline, and Silver/Gold processing resolve each logical layer URI in this order: mounted GCS bucket, configured layer root, then the matching `LOCAL_*_ROOT`. Airflow tasks use the same resolver. If no copy exists, the UI and task report `Missing data` with the logical URI. New downloads and processed outputs go to the mounted bucket when Cloud Storage FUSE is active; otherwise they use the configured local root. See [docs/gcp-storage.md](docs/gcp-storage.md) for the mount and Airflow setup.

Remote Spark workers use filesystem paths, so mount the bucket through Cloud Storage FUSE at a shared worker path. Set `BRONZE_SPARK_ROOT`, `SILVER_SPARK_ROOT`, and `GOLD_SPARK_ROOT` to those paths, and the optional `LOCAL_*_SPARK_ROOT` values for worker-local fallback copies. `gs://` URIs are not directly readable by the current Python modality adapters.

## GCS-backed Airflow data

To have the local Airflow DAGs read and write the `bronze/`, `silver/`, and `gold/` prefixes in the `extraction_landing_zone` bucket, mount the bucket on the Linux host with Cloud Storage FUSE and start Compose with the GCS overlay. Follow [docs/gcp-storage.md](docs/gcp-storage.md) for IAM, ADC, mount, and startup steps. The standard local Compose setup remains unchanged.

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

Use `--mode spark --spark-master spark://host:7077` to select a configured Spark cluster. Spark is an explicit choice and fails with a configuration error instead of falling back. Remote workers must see matching Bronze, Silver, and Gold roots; set `BRONZE_SPARK_ROOT`, `SILVER_SPARK_ROOT`, and `GOLD_SPARK_ROOT` to paths mounted on every worker. For local Spark, use `--spark-master 'local[*]'`. Install `uv sync --extra spark` on the Airflow driver and Spark workers.

Configuration is read from `.env` or environment variables: `GCS_BUCKET_MOUNT`, `BRONZE_ROOT`, `SILVER_ROOT`, `GOLD_ROOT`, the matching `LOCAL_*_ROOT` fallbacks, `SILVER_WORKERS`, `SILVER_TARGET_PPG_FS` (empty preserves source rates), `SILVER_TARGET_AUDIO_FS` (4000 Hz), `SILVER_MIN_SEGMENT_S`, `SILVER_MAX_ERROR_RATE`, `EXECUTION_MODE`, `SPARK_MASTER`, `SPARK_EXECUTORS`, `SPARK_PARTITIONS`, and the `*_SPARK_ROOT` settings. Dataset-specific filters and DQ dimensions/severity/thresholds live in `src/thesis_ingest/silver/rules/*.yaml`.

The six adapters process PPG (BIDMC, BUT PPG, VitalDB), heart and respiratory audio (CirCor, ICBHI), and NIH PNG images. PPG processing splits on missing samples and timestamp gaps. Audio preserves channels and does not apply peak normalization by default. Silver preserves grayscale pixel depth for NIH images. See the [modality transformation notes](docs/transformations/README.md) for output contracts.

ICBHI requires a manual download. Set `ICBHI_SOURCE` in `.env` to the host path of the dataset ZIP or extracted folder; Docker mounts it read-only at `/data/icbhi-source`. For example, `ICBHI_SOURCE=/home/leon/datasets/icbhi.zip`. The Airflow ingestion task now fails clearly if no correctly named recording WAVs are found instead of reporting a successful zero-file run.

Run records are visible in `catalog.silver_processing_runs`, `catalog.silver_entities`, `catalog.dq_results`, and `catalog.quarantine`. Local outputs are versioned as `SILVER_ROOT/<dataset>/tables/versions/<version>/runs/<run_id>/`; `manifest.json` lists promoted Parquet partitions. The Silver catalog browser reads those entities and previews normalized signals/images.

The API and dashboard endpoints are `GET /api/silver/datasets` and `POST /api/silver/runs` with `{ "dataset_id": "bidmc", "execution_mode": "local" }`; the API triggers Airflow DAG `thesis_silver`. The DAG has source selection, Bronze discovery, modality-specific transform/DQ/quality-gate/promotion, and reconciliation tasks.

After Silver promotion, per-record artifacts are materialized and registered for the matching Gold processing version. Gold uses a deterministic subject split. Source-provided split labels are provenance fields. Records with missing subject IDs or source fingerprints fail the split check. The audit checks for exact duplicates across partitions within a dataset and processing version. Packed BUT PPG uses the decoded waveform as its identity check. See the [split policy and its limits](docs/transformations/README.md#gold-split-policy).

Gold validates feature and target tables before registration and records an inventory with file sizes and SHA-256 digests. Check a registered release with `uv run multimodal-biomedical-pipeline verify-gold bidmc --version v3`. The command exits with an error for missing or changed files, an empty release, or older records without an inventory.

Use `uv run multimodal-biomedical-pipeline gold-coverage butppg --version v3 --require quality_label --require reference_hr_bpm` to check a supervised release. It verifies the target files and reports populated rows and recordings per target. Each required target must be populated in every target row.

Airflow is intended for local Docker Desktop with WSL2. Share the Windows `D:` drive, keep LF line endings, and run `docker compose -f docker-compose.airflow.yml up`. The ingest task reloads the source metadata in its own process after preparation. It reuses cached files and extracted archives.

For Airflow 3, set distinct random values for `AIRFLOW_API_AUTH_JWT_SECRET` and `AIRFLOW_API_SECRET_KEY` in the untracked `.env` before starting Compose. Generate each with `openssl rand -hex 32`. Compose shares the JWT signing key between the scheduler and API server for task execution, and the API key for signed task-log access.

## Verification

Offline tests: `uv run pytest -q`; lint: `uv run ruff check src tests`. PostgreSQL integration tests require `TEST_CATALOG_DSN` and an available database. For local development, use the Docker catalog service and its `CATALOG_DSN` from `.env`.
