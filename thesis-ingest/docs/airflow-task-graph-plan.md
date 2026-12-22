# Airflow task graph: original plan and current implementation

> **Status (2026-12-15):** The task-graph refactor described below has been implemented in the repository. The “original proposal” sections preserve the design rationale and are not a list of remaining work. The current DAG definitions in `dags/multimodal_biomedical_pipeline.py` and callables in `src/thesis_ingest/workflows/airflow_tasks.py` are authoritative.

## Goal

Show the actual Bronze, Silver, and Gold work as callable Python tasks in Airflow. Airflow should orchestrate reusable application functions directly; it should not shell out to a whole-stage CLI command. The CLI remains available as a thin entry point to the same services.

Keep the three existing DAG IDs (`thesis_ingestion`, `thesis_silver`, `thesis_gold`) so Airflow run history, dashboard links, and existing triggers remain valid.

## Original proposal: code boundaries

- `src/thesis_ingest/services/`: stage-level application services, shared by Airflow and the CLI.
- `src/thesis_ingest/processing/`: small, typed modality functions that perform one transform or validation step and return serializable artifact metadata.
- `src/thesis_ingest/workflows/`: Airflow-callable functions. These load settings, open their own database connection, call services, and return small work references.
- `dags/`: TaskFlow DAG declarations, task groups, dependency edges, retry/pool settings, and dataset selection only. No data-processing logic in DAG files.

Processing code should not import Airflow. This keeps it usable from the CLI and unit tests without an Airflow runtime.

## Original proposal: task graph shape

```mermaid
flowchart LR
  subgraph Bronze
    B0[Validate selection and start run] --> B1[Prepare source and metadata]
    B1 --> B2[Discover records and build bounded batches]
    B2 --> B3{Mapped ingest batches}
    B3 --> B4[Reconcile counts and finish run]
  end
  subgraph Silver
    S0[Load Bronze candidates] --> S1{Modality task group}
    S1 --> S2[Mapped decode and normalize]
    S2 --> S3[Mapped modality quality checks]
    S3 --> S4[Write artifacts and register lineage]
  end
  subgraph Gold
    G0[Load Silver candidates] --> G1{Modality task group}
    G1 --> G2[Mapped feature or model-input creation]
    G2 --> G3[Attach labels and subject split]
    G3 --> G4[Write artifacts and register readiness]
  end
```

Within each stage, task dependencies are serial where a later step needs an earlier artifact. The record batches fan out through Airflow dynamic task mapping; a final reconciliation task runs after the mapped work. Batch descriptors and outputs are small references to durable files, not arrays or waveform data in XCom. Batch size, Airflow pools, and `max_active_tasks` bound local CPU and memory use.

## Original proposal: visible modality steps

Use modality-specific TaskGroups with dataset-specific source or processor callables:

- **Bronze / PPG:** source metadata and manifests → record/file plan → mapped download, checksum and header verification → enrich and catalog batch → run reconciliation.
- **Bronze / audio:** source manifest or local-source preparation → recording and annotation plan → mapped download/copy and fingerprint → enrich and catalog batch → run reconciliation.
- **Bronze / images:** label and archive preparation → safe archive extraction / image inventory → mapped PNG fingerprint and metadata registration → run reconciliation.
- **Silver / PPG:** load WFDB or CSV track → canonical timestamped signal output → signal checks → artifact and metrics registration.
- **Silver / audio:** load waveform and annotations → preserve native rate while normalizing the stored representation → audio/annotation checks → artifact and metrics registration.
- **Silver / images:** verify PNG and labels → inspect dimensions/pixel data → preserve the silver image artifact → image checks and registration.
- **Gold / PPG:** load Silver signal → create windows and signal features → attach source labels → subject-level split → write and register.
- **Gold / audio:** load Silver audio/annotations → create windows and acoustic features → attach diagnosis/murmur/cycle labels → subject-level split → write and register.
- **Gold / images:** load Silver image and findings → create the model-sized input and image summary → subject-level split → write and register.

For each modality, name task IDs after the operation (`decode_wfdb_batch`, `signal_quality_batch`, `audio_features_batch`, `image_model_input_batch`, etc.), not after the old CLI command. Branching skips modalities and datasets that are not selected for a run.

## Original proposal: serial and parallel execution

- **Local CPU:** Airflow runs bounded record batches with the configured local executor/workers. Dependencies between steps stay serial; independent batches run in parallel.
- **Spark:** only the computational batch transforms delegate records to Spark. Dataset discovery, catalog transactions, manifest reconciliation, and final status remain in the Airflow driver task. Spark workers need the same Bronze/Silver/Gold paths. Avoid multiplying Airflow batch concurrency by Spark cores without an explicit resource cap.
- Both modes call the same transformation functions and write the same versioned outputs. A processing mode changes execution placement, not data semantics.

## Original proposal: reliability and catalog behavior

- Use existing run IDs, versioned output paths, and idempotent repository methods.
- Write files atomically and never modify Bronze inputs.
- Give every task enough run/dataset/batch context to log actionable errors; raise failures so Airflow retries are visible.
- Record per-record failures and let a finalization task mark the dataset run `partial` when some batches succeed and `failed` when none do.
- Keep DB connections inside task callables. Do not serialize connections, settings objects, record payloads, or raw samples through XCom.
- Preserve source checksum and file verification behavior during the refactor.

## Original implementation sequence (completed)

1. Extract reusable ingestion, Silver, and Gold service entry points from `cli.py`; make CLI commands call these services.
2. Split modality processors into pure, independently callable operations and define stable, serializable batch/result models.
3. Add Airflow task callables that invoke the services and processors directly; implement bounded dynamic mapping and modality TaskGroups.
4. Replace the current BashOperator stage commands with TaskFlow/Python tasks while preserving DAG IDs, dataset selection, dashboard conf fields, Spark selection, retries, and per-run status behavior.
5. Update dashboard task-progress rendering to display the expanded task IDs and maintain processing-branch state.
6. Update docs and CLI migration guidance, then validate DAG parsing, CLI compatibility, a small local run per modality, Airflow retries/finalization, and one Spark-backed processing batch.

The sequence above records the intended rollout order. It is retained as project history; it should not be read as a statement that these extraction and DAG tasks remain undone.

## Implemented task graph

The task-level refactor is now in place. The DAG IDs remain `thesis_ingestion`, `thesis_silver`, and `thesis_gold`, and dashboard trigger configuration is unchanged.

- **Bronze per dataset:** select → validate → prepare source metadata/manifests → ingest (download/copy, checksum, enrich, catalog) → reconcile run counts. Ingestion still uses the existing bounded thread pool inside the ingest task.
- **Silver per modality and dataset:** select → discover Bronze candidates → modality transform and quality checks → register Silver lineage and metrics → reconcile processing counts.
- **Gold per modality and dataset:** select → discover Silver candidates → modality feature/model-input generation, labels, and subject split → register Gold artifacts and metrics → reconcile processing counts.
- Airflow calls functions from `thesis_ingest.workflows.airflow_tasks` and reusable services; no task shells out to the CLI. CLI commands call the same ingestion and processing services.
- Silver/Gold transforms write per-run JSONL and status descriptors under the configured layer root. Registration tasks read those durable files and write catalog rows. XCom contains only the small run reference.
- Local record work remains parallel inside the stage task via the service's worker implementation; Spark mode distributes the transform work to the configured cluster. Airflow task dependencies remain serial between discovery, transform, registration, and reconciliation. Ingestion dataset branches can run concurrently, bounded by DAG `max_active_tasks`.

The record-level worker loop is still managed by the stage service rather than Airflow dynamic task mapping. This keeps Airflow metadata/XCom volume small while exposing the real layer boundaries and registration steps in the DAG. A future change can move bounded batches to dynamic mapping if per-batch Airflow visibility is needed.

### Runtime verification boundary

`thesis/ml-readiness-evidence.md` records successful local Airflow `dags test` executions for the BIDMC Silver and Gold DAGs. These exercise the DAG dependencies and task callables through Airflow's local test runner. They do not establish that a long-running scheduler, API-triggered run, retries under failure, or a deployed Spark cluster has been validated end to end; those remain separate evaluation items.
