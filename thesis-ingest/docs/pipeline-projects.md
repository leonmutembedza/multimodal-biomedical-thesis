# Workbook projects

Projects let trusted local authors add datasets without changing the six original dataset adapters. Each project ID names a dataset and one workflow. The Projects tab shows its releases and task attempts. The original layer browsers still use the biomedical catalog schemas. Custom artifacts appear in project history and the project catalog views.

## Start a trusted deployment

Use the repository root, an existing PostgreSQL catalog, and the same project mount in the API, DAG processor and scheduler. Review the configured catalog before applying migrations. Applying migration 006 creates the project tables and views. Rebuilding the Airflow services can interrupt running work. Use a maintenance window.

```sh
uv sync --extra spark
uv run --extra spark multimodal-biomedical-pipeline db migrate
docker compose -f docker-compose.airflow.yml up -d --build
```

Restart the dashboard API and Vite after updating. Run the API with the Spark extra and Java 17 available for local PySpark tests. Keep the API bound to loopback. Only run code you trust, including when using Test. The child process has the developer's permissions, environment and network access. Shared deployments require [separate isolation and access controls](projects-security.md).

## Try a project

1. Open Workbook → Projects → Python project or Python + Spark. Choose a lowercase ID such as `sensor_demo`. The starters include Python ingestion and a local Python or PySpark transformation. For a Python graph example use the two files in [synthetic_ecg](../pipelines/examples/synthetic_ecg). They exercise the pipeline with invented numbers.
2. Save draft, then Validate. The editor checks filenames, Python syntax, entrypoints, quality rules and dependencies without importing the project. Test executes the full graph with temporary output directories, local Spark and `ctx.sample=True`. Limit external reads and side effects yourself. The sample timeout is 120 seconds.
3. Publish snapshots the files under `.runtime/projects/<id>/releases/<digest>` by default. Use `PIPELINE_PROJECT_ROOT` to change this on all services. Use a POSIX filesystem, a single registry per catalog, and keep drafts private. Airflow must be able to traverse and read published files. Back up this directory alongside the catalog.
4. Allow Airflow to discover the release before clicking Run. Each release has a separate DAG ID `project_<id>__<digest>` so a retry loads the pinned code. Only the active release has a schedule. Use `schedule: null` for manual runs or a quoted preset such as `schedule: "@daily"`. Publishing a scheduled release enables it automatically. Check the Airflow graph and logs for scheduling and execution errors.
5. Refresh history to see attempts, checksums, outputs and failures. Increase the quoted version before publishing edits. Rollback activates an old release and restores its files into the draft. Save any draft you want to keep separately. Rollback leaves existing artifacts intact.

## Authoring contract

Use flat Python modules and one `pipeline.yaml`. The manifest holds `id`, a quoted `version`, optional `schedule`, `config`, and either a list of steps or a graph in Python. Configuration is visible to project readers. Keep secrets out of it.

```yaml
id: sensor_demo
version: "1.0"
schedule: null
steps:
  - id: ingest
    entrypoint: ingestion:run
    layer: bronze
    runtime: python
    quality: [non_empty]
  - id: transform
    entrypoint: transform:run
    layer: silver
    runtime: pyspark
    compute_profile: spark_local
    depends_on: [ingest]
    retries: 1
    quality: [{min_rows: 1}, {required_columns: [value]}]
```

Alternatively omit steps and use the SDK decorators shown in the Python example. The compiler reads a single `@pipeline()` function containing simple assignments and task calls. Each decorated task runs once. Reference earlier results as positional arguments. Use the trusted Airflow DAG editor for imperative orchestration outside this grammar. Native DAGs retain their original publication rules and do not automatically receive project governance.

Each task takes `ctx` followed by one artifact per dependency in declaration order. Read `artifact.uri` as a filesystem path. Return exactly one artifact from `ctx.write_bytes(filename, data)` or `ctx.write_parquet(name, dataframe)`. The context exposes `config`, `sample`, `project_id`, `step_id`, `run_id`, `layer` and, for PySpark, `spark`. The storage run identifier hashes the release and Airflow run ID. Use `ctx.check("name", bool_value)` for custom checks. Built-in checks include non_empty, min_bytes, min_rows, required_columns and not_null. Table checks support CSV and Parquet. Failed checks quarantine the output and fail the task.

Use `spark_cluster` only with a trusted remote Spark master configured via `SPARK_MASTER`. The driver and executors need matching absolute layer mounts, compatible Python environments and network reachability. Python modules are distributed with Spark. Install binary dependencies in managed environments. For local jobs use `spark_local` (two threads). Shared mode rejects remote Spark. The deployed environment and external downloads can change between runs. Keep input snapshots and environment records for reproducibility.

The project catalog records task receipts, attempts, lineage and quality in `catalog.project_attempt`, `catalog.project_lineage` and `catalog.project_quality_metric`. Airflow is authoritative for cancellation and scheduler state. An abrupt worker exit can leave a running attempt in the catalog. Custom artifacts are under each layer's `projects/<id>/<run>/<step>` path. A retry verifies checksums before reusing completed output. External effects in user functions must be idempotent.

Built-in project manifests call the existing ingestion, Silver and Gold services with v3 processing. Their receipts refer to native catalog runs. The receipt digest covers the run summary. Use the native inventories for per-file verification. These services still select candidates from their dataset catalogs. Avoid concurrent original and reference runs on the same dataset.
