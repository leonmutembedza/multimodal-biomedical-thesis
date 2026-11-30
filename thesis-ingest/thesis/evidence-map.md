# Objective-to-evidence map

This map separates current repository evidence from claims that still require execution, measurement, literature support, or supervisor confirmation. Paths are relative to the repository root.

| Thesis objective / claim area | Current evidence in repository | What can be stated now | Evidence still needed |
|---|---|---|---|
| Ingest open multimodal datasets into Bronze and catalog files | `src/thesis_ingest/sources/`, `src/thesis_ingest/core/`, `src/thesis_ingest/catalog/`, `README.md` | The repository contains source adapters, ingestion orchestration, storage abstractions, and a metadata catalog implementation. | Current dataset-by-dataset run reports, checksums/verification results, expected-vs-ingested counts, and reproducible commands. |
| Preserve and locate data through logical layer URIs | `src/thesis_ingest/storage/`, `docs/gcp-storage.md` | Code/documentation describe local and mounted-bucket resolution with logical Bronze/Silver/Gold URIs. | Tests and deployment evidence for lookup precedence, missing data behavior, and cross-environment path resolution. |
| Apply data-quality-aware Silver transformations | `src/thesis_ingest/silver/`, `src/thesis_ingest/silver/rules/`, `docs/transformations/README.md` | The repository implements modality adapters, transforms, quality checks, quarantine, and versioned outputs. | Per-rule rationale and thresholds from literature/domain sources; test/evaluation results; reproducible run IDs and counts. |
| Produce modality-specific Gold data for downstream ML | `src/thesis_ingest/gold/records.py`, `src/thesis_ingest/services/processing.py`, `docs/transformations/` | Gold code creates modality-dependent feature/target/annotation artifacts; image bounding boxes remain boxes and are not represented as pixel masks. | Empirical correctness checks, schema examples, label availability by dataset, validation against independent tools or expert annotations where appropriate. |
| Orchestrate visible, repeatable processing | `dags/`, `src/thesis_ingest/workflows/`, `docs/airflow-task-graph-plan.md`, `docs/spark-processing.md` | Repository contains Airflow DAG definitions and local/Spark execution paths. | Airflow task-run evidence, retry/failure behavior, DAG screenshots/logs, and controlled local-vs-Spark measurements. |
| Evaluate system effectiveness and performance | No complete evaluation report identified in inspected docs | No numerical effectiveness or performance result is asserted in this draft. | Define protocol, environment, baselines, measures, repetitions, exclusions, and collect run evidence. |
| Establish scientific need and prior art | `docs/transformations/` and architecture materials are design documentation, not a complete literature review | The repository motivates the artifact but does not establish a scholarly research gap by itself. | Search/read primary papers and authoritative dataset, data-quality, lakehouse, and reproducibility sources; synthesize them with accurate citations. |
| Meet institutional thesis requirements | `AGENTS.md` records that institution/supervisor rules take precedence | No specific thesis formatting regulation is claimed. | Obtain current faculty template, rubric, citation requirements, and supervisor-approved research question. |

## Evidence handling rules

- Cite source code and project documents as implementation evidence, with file path and (in the final thesis) commit/revision where available.
- Treat README statements as documentation claims until corroborated by code or run artifacts. The current README contains Silver/Gold descriptions that may be stale relative to transformation docs and code; reconcile before final drafting.
- Treat status tables, logs, screenshots, and measurements as observations only when their run identity, time, configuration, and provenance are recorded.
- No clinical performance or clinical validity claim is currently supported by this map.
