# Multimodal Biomedical Pipeline: Codebase Guide

This guide is a quick map of the repository and a preparation aid for discussing the project with a supervisor or professor. It describes the implementation currently in the codebase; it is not a claim of clinical validation.

## The project in one minute

The project is a local-first data engineering pipeline for public multimodal biomedical datasets. It ingests source files into an immutable Bronze layer, transforms them into quality-checked Silver data, then creates Gold artifacts intended for machine-learning workflows. Airflow exposes the processing steps as task graphs. A metadata catalog tracks datasets, runs, files, lineage, and processing outputs; the raw and processed bytes remain in layer storage. The dashboard calls a local Python API to inspect catalog data and interact with Airflow.

The implemented modalities are physiological signals (PPG and related signals), heart/respiratory audio, and chest X-ray images. Supported datasets are BIDMC, BUT PPG, VitalDB, CirCor, ICBHI, and NIH ChestX-ray14. ICBHI requires the user to supply a manually downloaded archive or folder.

## Architecture at a glance

```mermaid
flowchart LR
    User[CLI or dashboard] --> Airflow[Airflow DAGs]
    User --> API[Python dashboard API]
    API --> Airflow
    API --> Catalog[(Metadata catalog)]
    Airflow --> Tasks[Reusable workflow task functions]
    Tasks --> Bronze[Bronze: source files]
    Tasks --> Silver[Silver: normalized and quality-gated data]
    Tasks --> Gold[Gold: features, targets, splits, manifests]
    Bronze --> Storage[(Local paths or mounted GCS)]
    Silver --> Storage
    Gold --> Storage
    Tasks --> Catalog
    API --> Storage
    Web[React + TypeScript dashboard] --> API
```

Airflow's own metadata database is separate from the project's catalog database. In the full local setup, PostgreSQL runs in Docker for the project catalog, while Airflow has its own metadata service. SQLite is also supported as a local catalog option/default in settings.

## Where to find the code

| Area | Main paths | Responsibility |
|---|---|---|
| CLI and configuration | `src/thesis_ingest/cli.py`, `src/thesis_ingest/config.py`, `src/thesis_ingest/__main__.py` | Commands, environment settings, and Python module entry point. |
| Dataset source adapters | `src/thesis_ingest/sources/` | Manifests, dataset-specific file grouping, source metadata, and record enrichment. `registry.py` maps source names to adapters. |
| Ingestion engine | `src/thesis_ingest/core/` | Download/resume/checksum handling, hashing, shared models, progress, and the per-record ingestion orchestration. |
| Storage | `src/thesis_ingest/storage/` | Logical layer URIs and resolution to local or mounted storage roots. |
| Catalog | `src/thesis_ingest/catalog/`, `src/thesis_ingest/migrations/` | Database connection, migrations, repository queries/upserts, and file verification. |
| Reusable services | `src/thesis_ingest/services/` | Python entry points called by CLI and Airflow for ingestion and processing. |
| Airflow tasks and DAGs | `src/thesis_ingest/workflows/airflow_tasks.py`, `dags/multimodal_biomedical_pipeline.py` | Thin DAG task wrappers and the three stage-specific DAG graphs. |
| Silver processing | `src/thesis_ingest/silver/` | Dataset adapters, modality transforms, YAML rules, quality checks, quarantine, and output/catalog writers. |
| Gold processing | `src/thesis_ingest/gold/`, `src/thesis_ingest/processing/` | Per-record features/labels, split assignment, provenance, manifests, and output validation. |
| Dashboard backend | `src/thesis_ingest/dashboard_api.py` | Local HTTP/JSON API for catalog data, previews, and Airflow interaction. |
| Dashboard frontend | `frontend/src/` | React/TypeScript interface, views, components, and API client. `frontend/src-tauri/` provides the optional desktop shell. |
| Workbook | `src/thesis_ingest/workbook.py`, `frontend/src/` workbook components | DAG file listing, editing, validation, and publishing workflow. |
| Tests and operations | `tests/`, `scripts/`, `docker-compose*.yml` | Offline/integration tests, local startup helpers, and service definitions. |
| Transformation notes | `docs/transformations/README.md` and modality SVGs | Current Bronze-to-Silver-to-Gold contracts and design rationale. |

## How a record moves through the system

### 1. Bronze ingestion

1. A user starts ingestion from the CLI or dashboard. The dashboard submits a request to the API, which triggers the Airflow ingestion DAG. The CLI can call the same reusable ingestion service directly.
2. The selected source adapter prepares manifests and required metadata, then groups source files into record plans. Dataset-level files are represented as a metadata pseudo-record.
3. `core/pipeline.py` downloads or fingerprints each planned file. Downloads support resume, checksum/size verification when the source provides it, and atomic promotion from temporary files. Records are processed concurrently; catalog writes stay in the main thread and are saved in batches.
4. The catalog stores dataset/record/subject metadata, file roles, sizes, SHA-256 digests, source URLs/checksum status, logical storage URIs, and run/failure details. Raw bytes are not stored in PostgreSQL.
5. A record failure is recorded while other records continue. A run ends as succeeded, partial, or failed based on the record outcomes.

Source-specific logic lives in `src/thesis_ingest/sources/`. For example, `bidmc.py` groups WFDB and CSV files; `vitaldb.py` reads the cases/tracks listings; `icbhi.py` imports from the configured local source rather than automating its login-protected download.

### 2. Silver transformation

Silver reads Bronze through the configured storage resolver. Dataset adapters feed shared modality transforms. The implementation is versioned (currently v3 by default), applies YAML-configured data-quality rules, records quality results, and retains rejected data in quarantine. Accepted outputs are staged and promoted only after the configured error-rate gate passes. Catalog rows record processing runs and entity lineage back to Bronze fingerprints.

- **PPG/signals:** handles missing samples and timestamp gaps, splits discontinuous segments, and produces normalized tabular signal outputs for downstream work.
- **Audio:** retains channels and source amplitude by default, represents invalid gaps, and computes windowed time/frequency features. Labels and event intervals are carried separately from feature matrices.
- **Images:** preserves source pixel depth through Silver. Later Gold mapping produces a deterministic model-sized image and transforms available source boxes. A box is not a segmentation mask; the code does not create masks from labels or boxes.

Local and Spark execution share the modality transformation logic. Spark is selected explicitly and requires worker-visible filesystem paths (for example, mounted Cloud Storage FUSE paths); the current adapters do not read `gs://` paths directly.

### 3. Gold artifacts

Gold builds per-record feature, target, annotation, and manifest artifacts from published Silver data. It keeps target labels separate from feature tables, applies deterministic subject-level train/validation/test assignment, checks for exact duplicate leakage under the documented policy, and validates output schemas, row/key consistency, finite numeric values, image dimensions, file sizes, and digests before registration.

These are reproducible data-preparation and technical quality checks. They do not establish that the features or models are clinically valid. In particular, the project’s image pipeline handles image inputs and available bounding-box metadata; it does not currently deliver clinically validated lesion segmentation masks.

### 4. Dashboard and data lookup

The React frontend in `frontend/src/` talks to `dashboard_api.py`, a local Python API. The API reads catalog information, requests Airflow actions/status, and resolves layer URIs for previews. Storage lookup can use the configured GCS mount, layer root, and local fallback roots. If no configured copy exists, the expected behavior is to report missing data rather than invent a preview. Signal previews use Plotly.js; image viewing is integrated with the project’s image-viewing path.

## Airflow task graphs

The DAG definitions are in `dags/multimodal_biomedical_pipeline.py`; task callables are in `src/thesis_ingest/workflows/airflow_tasks.py`. There are three manually triggered DAGs:

| DAG | Task sequence for a selected dataset |
|---|---|
| `thesis_ingestion` | Select dataset → validate → prepare source → ingest Bronze → reconcile run |
| `thesis_silver` | Select dataset → discover Bronze inputs → modality-specific transform and quality gate → reconcile |
| `thesis_gold` | Select dataset → discover Silver inputs → modality-specific features/labels/splits → register artifacts → reconcile |

The DAGs define visible orchestration and dependencies. Reusable implementation stays in Python services and processing modules rather than being embedded in the DAG files. The DAGs can select one dataset or a group of datasets by modality. Silver and Gold can receive local or Spark execution settings.

## Key files to open before the interview

Suggested 10-minute code tour:

1. `README.md` — setup, stack, and user-facing commands.
2. `dags/multimodal_biomedical_pipeline.py` — the stage DAGs and dependency graph.
3. `src/thesis_ingest/workflows/airflow_tasks.py` — how DAG tasks call reusable functions.
4. `src/thesis_ingest/services/ingestion.py` — shared ingestion entry point.
5. `src/thesis_ingest/core/pipeline.py` — per-record download/enrich/batch/failure behavior.
6. `src/thesis_ingest/sources/bidmc.py` — a concrete source adapter example.
7. `src/thesis_ingest/silver/service.py` and `src/thesis_ingest/silver/transforms/` — Silver execution and modality transforms.
8. `src/thesis_ingest/gold/records.py` — Gold artifact generation.
9. `src/thesis_ingest/catalog/repository.py` and `src/thesis_ingest/storage/` — metadata and logical storage paths.
10. `docs/transformations/README.md` — transformation contracts, limits, and split policy.

## Running a small demonstration (Linux Bash)

From the repository root:

```bash
uv sync
cp .env.example .env   # then configure the local catalog credentials/settings
bash scripts/start_all.sh
```

The local dashboard is normally at `http://localhost:5173`, the Python API at `http://localhost:8000`, and Airflow at `http://localhost:8080`. To inspect commands and do a small CLI run:

```bash
uv run multimodal-biomedical-pipeline list
uv run multimodal-biomedical-pipeline db ping
uv run multimodal-biomedical-pipeline report
uv run multimodal-biomedical-pipeline run bidmc --limit 2
uv run multimodal-biomedical-pipeline verify bidmc
uv run multimodal-biomedical-pipeline silver run --dataset bidmc --mode local --limit 2 --dry-run
```

A successful demo depends on the local services, environment file, and dataset availability being configured. ICBHI additionally needs `ICBHI_SOURCE` set to the manually downloaded archive or extracted directory. Do not run a full NIH archive ingestion as a quick interview demo; the archive is large.

## Questions a professor may ask

### Why use Bronze, Silver, and Gold?

The layers separate source preservation from harmonization and model-oriented preparation. Bronze provides an auditable copy and checksum trail. Silver applies explicit, versioned modality transformations and data-quality rules. Gold packages features and targets with provenance and split assignments. This separation makes it easier to trace a processed output back to source files and processing parameters.

### Why keep the catalog separate from the raw files?

Large raw files belong in filesystem/object storage; PostgreSQL holds searchable metadata and lineage. Logical URIs avoid tying catalog rows to a developer-specific absolute path and allow a local directory or shared mount to resolve the same object.

### Why Airflow if there is already a CLI?

The CLI is useful for direct local operations and debugging. Airflow provides an observable, retryable task graph with stage and modality-specific steps. The Python services are shared so orchestration does not duplicate transformation logic.

### What does a quality gate prove?

It shows that configured technical checks and error-rate thresholds passed for that processing run. It does not show clinical validity, generalization, or that a model is safe for diagnosis. Those require separate domain review and evaluation protocols.

### What are important limitations?

- The supported dataset set is intentionally limited to six open datasets; ICBHI requires a manual registered download.
- The default NIH archive selection is a subset, not the full ChestX-ray14 collection.
- A successful ingestion or quality gate is engineering evidence, not clinical validation.
- The Gold image path maps images and available boxes; it does not produce validated lesion segmentation masks.
- Distributed Spark workers need compatible software and shared filesystem access to layer files.
- Dataset-specific labels and transformations still need domain review before any clinical interpretation or model-performance claim.

## A concise interview summary

> “I built a local-first, multimodal biomedical data pipeline with separate ingestion, Silver, and Gold stages. Dataset adapters preserve and register source files with checksums in Bronze. Airflow exposes each stage as observable tasks, while reusable Python services implement the work. Silver applies versioned signal, audio, and image transformations with configurable quality checks; Gold creates validated feature and target artifacts with provenance and subject-level splits. The catalog stores metadata and lineage while files stay in layer storage. The current evaluation is technical and reproducibility-focused, not clinical validation.”

When describing results, give the dataset, processing version, run status, record/file counts, failures, and machine/software setup. Avoid calling an output clinically validated unless a separate study has established that.
