# thesis-ingest

Immutable local bronze ingestion for open multimodal biomedical datasets and a PostgreSQL metadata catalog.

## Run the dashboard locally

The dashboard uses React, TypeScript and Vite for the frontend, with a small Python JSON API for PostgreSQL and Airflow. Run Airflow in Docker if you want to trigger workflows; run the dashboard itself locally in two terminals:

```bash
# Terminal 1: Python API
uv sync
uv run thesis-dashboard-api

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

## Silver and Gold processing

Run the catalog migrations first. They create the processing lineage, quality metrics, and model-readiness views used by the dashboard. The modality-aware processors use `v2` by default so records produced by the earlier BIDMC-only/manifest-only `v1` commands are processed into the new versioned layout:

```bash
uv run thesis-ingest db migrate
```

Silver processing makes one modality-aware, reproducible artifact set per real Bronze record. Gold processing produces window-level features or image inputs, keeps labels linked to their source record, and splits records by subject so a patient's records cannot cross train/validation/test partitions.

| Modality and datasets | Silver artifacts | Gold artifacts |
| --- | --- | --- |
| PPG: BIDMC, BUT PPG, VitalDB | Canonical timestamped CSV. VitalDB gzip is streamed. Separate PPG, ECG, and ACC signals remain separate at their native sampling rates when supplied. Quality flags cover sample count, rate, duration, missing values, and validity. | Non-overlapping 10-second CSV windows with per-channel mean, standard deviation, RMS, range, zero-crossing rate, peak count/rate, and dominant pulse-band rate. BUT PPG quality and reference-HR labels are retained. |
| Audio: CirCor and ICBHI | PCM FLAC for integer 8/16/24-bit sources, or source-precision WAV for 32-bit/float formats, at the original sampling rate; normalized cycle annotations are stored when available. Quality checks cover duration, sample rate, non-finite/clipped samples, RMS, and annotation count. | Non-overlapping 5-second CSV windows with RMS, peak, zero-crossing rate, spectral centroid, and four spectral-band energy ratios. Cycle labels, ICBHI crackle/wheeze labels, ICBHI diagnosis, and CirCor murmur labels remain available. |
| Images: NIH ChestX-ray14 | Verified, metadata-free PNG preserving source dimensions and pixel mode; image quality checks include dimensions and pixel variation. | 224×224 grayscale uint8 model input and one-row CSV with normalized pixel summary and 16-bin intensity histogram. Scale image bytes by 1/255 in the model loader. NIH finding labels are retained. |

Artifacts are versioned below `SILVER_ROOT/<dataset>/versions/<version>/records/` and `GOLD_ROOT/<dataset>/versions/<version>/records/`; JSONL manifests are written at each layer root. Catalog rows in `silver_record`, `gold_artifact`, and `quality_metric` link the outputs to Bronze records and processing runs. A new processing version writes to a separate path and preserves earlier outputs.

```bash
# One dataset at a time
uv run thesis-ingest process-silver bidmc
uv run thesis-ingest process-gold bidmc
uv run thesis-ingest processing-report bidmc

# Other ingested datasets use the same commands
uv run thesis-ingest process-silver butppg
uv run thesis-ingest process-gold butppg
```

The Airflow DAG runs ingestion, Silver, and Gold in dependency order. The processing commands can also run directly after ingestion. `--limit N` is useful for a small trial. A record-level error is logged and retained in the processing run notes; successfully processed records are kept, the run is marked `partial` (or `failed` if none succeeded), and the command returns exit code 1. Re-running the same version is idempotent and keeps the complete JSONL manifest; Gold only consumes Silver rows for the same processing version.

CirCor split is inferred from source paths containing `training` or `testing`. ICBHI split lists are discovered from local filenames containing `train`, `test`, or `split`, and their contents are parsed tolerantly. If no source split can be recognized, the command logs a warning and uses a deterministic 70/15/15 subject-level split. Other datasets use the deterministic subject-level split directly. Reuse the same processing version when comparing runs; use a new `--version` when deliberately changing feature or split definitions.

ICBHI requires a manual download because its portal requires login. Set `ICBHI_SOURCE` to the downloaded zip or extracted directory. NIH ChestX-ray14 uses the official Box metadata/archive links; do not use the requester-pays GCS bucket.

Airflow is intended for local Docker Desktop with WSL2. Share the Windows `D:` drive, keep LF line endings, and run `docker compose -f docker-compose.airflow.yml up`.

For Airflow 3, set distinct random values for `AIRFLOW_API_AUTH_JWT_SECRET` and `AIRFLOW_API_SECRET_KEY` in the untracked `.env` before starting Compose. Generate each with `openssl rand -hex 32`. Compose shares the JWT signing key between the scheduler and API server for task execution, and the API key for signed task-log access.

## Verification

Offline tests: `uv run pytest -q`; lint: `uv run ruff check src tests`. PostgreSQL integration requires `TEST_CATALOG_DSN` and an available database.
