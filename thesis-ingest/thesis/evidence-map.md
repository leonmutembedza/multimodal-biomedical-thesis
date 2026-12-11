# Objective-to-evidence map

This map separates current repository evidence from claims that still require execution, measurement, literature support, or supervisor confirmation. Paths are relative to the repository root.

| Thesis objective / claim area | Current evidence in repository | What can be stated now | Evidence still needed |
|---|---|---|---|
| Ingest open multimodal datasets into Bronze and catalog files | `src/thesis_ingest/sources/`, `src/thesis_ingest/core/`, `src/thesis_ingest/catalog/`, `README.md` | The repository contains source adapters, ingestion orchestration, storage abstractions, and a metadata catalog implementation. | Current dataset-by-dataset run reports, checksums/verification results, expected-vs-ingested counts, and reproducible commands. |
| Preserve and locate data through logical layer URIs | `src/thesis_ingest/storage/`, `docs/gcp-storage.md` | Code/documentation describe local and mounted-bucket resolution with logical Bronze/Silver/Gold URIs. | Tests and deployment evidence for lookup precedence, missing data behavior, and cross-environment path resolution. |
| Apply data-quality-aware Silver transformations | `src/thesis_ingest/silver/`, `src/thesis_ingest/silver/rules/`, `docs/transformations/README.md` | The repository implements modality adapters, transforms, quality checks, quarantine, and versioned outputs. | Per-rule rationale and thresholds from literature/domain sources; test/evaluation results; reproducible run IDs and counts. |
| Produce modality-specific Gold data for downstream ML | `src/thesis_ingest/gold/records.py`, `src/thesis_ingest/services/processing.py`, `docs/transformations/` | Gold code creates modality-dependent feature/target/annotation artifacts; image bounding boxes remain boxes and are not represented as pixel masks. | Empirical correctness checks, schema examples, label availability by dataset, validation against independent tools or expert annotations where appropriate. |
| Orchestrate visible, repeatable processing | `dags/`, `src/thesis_ingest/workflows/`, `docs/airflow-task-graph-plan.md`, `docs/spark-processing.md` | Repository contains Airflow DAG definitions and local/Spark execution paths. | Airflow task-run evidence, retry/failure behavior, DAG screenshots/logs, and controlled local-vs-Spark measurements. |
| Evaluate system effectiveness and performance | [ML readiness validation record](ml-readiness-evidence.md) | Scoped local results establish observed file integrity, target transfer, partition assignments, and selected failure recovery. | Fix the final protocol and input cohorts, capture controlled environments and repetitions, and complete pending modality and deployment checks. |
| Establish scientific need and prior art | [Related work synthesis](related-work-biomed-data-engineering.md) and [source ledger](source-ledger.md) | Primary literature motivates distinct quality dimensions, transparent transformation reporting, subject partitioning, and derivation tracking. | Extend dataset-specific and modality-specific coverage before characterizing the wider literature gap. |
| Meet institutional thesis requirements | `AGENTS.md` records that institution/supervisor rules take precedence | No specific thesis formatting regulation is claimed. | Obtain current faculty template, rubric, citation requirements, and supervisor-approved research question. |

## Current implementation snapshot

The repository currently exposes the processing-version default as `v3` in the Silver service, CLI, workflow task functions, and Airflow DAG configuration. The Silver service promotes accepted entities and materializes record-level inputs for Gold through `src/thesis_ingest/silver/bridge.py`; Gold feature construction is implemented in `src/thesis_ingest/gold/records.py`. This is a code-level observation, not evidence that a complete v3 run has succeeded for every dataset. The thesis should report the exact commit, configuration, run identifiers, and counts used for any results.

The current working tree also contains both PostgreSQL and SQLite catalog support. The catalog backend selected for an evaluation must be recorded explicitly, including the migration version and whether the catalog was imported from PostgreSQL. This distinction matters when comparing local reproducibility with the earlier Aiven-backed deployment.

## Preliminary-results provenance

The current draft reports preliminary local results only because they are summarized in the repository's [ML-readiness validation record](ml-readiness-evidence.md). Before publication, each row in the results table must be traceable to the underlying run outputs and code revision:

| Draft claim | Current evidence location | Publication condition |
|---|---|---|
| BIDMC file and recording reconciliation | `thesis/ml-readiness-evidence.md` and the referenced catalog/reconciliation outputs | Preserve the run ID, processing version, catalog backend, and code revision with the result |
| BUT PPG integrity and target coverage | `thesis/ml-readiness-evidence.md` and source annotation replay notes | Retain the source CSV identity and distinguish the corrected replay from the earlier blank-target release |
| CirCor integrity and label agreement | `thesis/ml-readiness-evidence.md` | State the selected-record subset and do not generalize to the full corpus |
| NIH image integrity and bounding-box fixture | `thesis/ml-readiness-evidence.md` | Clearly separate real-image verification from the synthetic geometry fixture |

These are provenance checks for the draft, not additional experimental results. The draft currently treats `thesis/ml-readiness-evidence.md` as the narrative evidence record; the referenced machine-readable outputs are still TODO. Before submission, attach or archive those outputs and verify that each cited count can be reproduced from them.

## Proposed evaluation record

The following minimum record should be created for each reported experiment before results are written into the thesis:

| Record field | Required content |
|---|---|
| Run identity | Dataset, layer, processing version, run ID, code revision, and start/end time |
| Environment | Operating system, Python/package lock state, CPU/RAM, Spark mode and cluster configuration when applicable |
| Inputs | Dataset release, source manifest/checksum, record/file counts, and inclusion/exclusion rules |
| Configuration | Worker count, window sizes, sampling parameters, quality thresholds, and storage/catalog settings with secrets removed |
| Outcomes | Expected, processed, quarantined, failed, and missing counts; elapsed time; throughput and resource measurements where evaluated |
| Artifacts | Catalog report, logs, schemas, quality summary, and reproducible command or DAG run reference |
| Interpretation | Objective addressed, uncertainty/limitations, and whether the criterion passed; no clinical conclusion unless separately validated |

This record is a proposed protocol, not an observed result. TODO: implement or collect the corresponding run artifact for each final evaluation condition.

## Evidence handling rules

- Cite source code and project documents as implementation evidence, with file path and (in the final thesis) commit/revision where available.
- Treat README statements as documentation claims until corroborated by code or run artifacts. The current README contains Silver/Gold descriptions that may be stale relative to transformation docs and code; reconcile before final drafting.
- Treat status tables, logs, screenshots, and measurements as observations only when their run identity, time, configuration, and provenance are recorded.
- No clinical performance or clinical validity claim is currently supported by this map.
