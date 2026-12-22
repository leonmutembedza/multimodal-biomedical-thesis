# Objective-to-evidence map

This map separates current repository evidence from claims that still require execution, measurement, literature support, or supervisor confirmation. Paths are relative to the repository root.

| Thesis objective / claim area | Current evidence in repository | What can be stated now | Evidence still needed |
|---|---|---|---|
| Ingest open multimodal datasets into Bronze and catalog files | `src/thesis_ingest/sources/`, `src/thesis_ingest/core/`, `src/thesis_ingest/catalog/`, `README.md` | The repository contains source adapters, ingestion orchestration, storage abstractions, and a metadata catalog implementation. | Current dataset-by-dataset run reports, checksums/verification results, expected-vs-ingested counts, and reproducible commands. |
| Preserve and locate data through logical layer URIs | `src/thesis_ingest/storage/`, `docs/gcp-storage.md` | Code/documentation describe local and mounted-bucket resolution with logical Bronze/Silver/Gold URIs. | Tests and deployment evidence for lookup precedence, missing data behavior, and cross-environment path resolution. |
| Apply data-quality-aware Silver transformations | `src/thesis_ingest/silver/`, `src/thesis_ingest/silver/rules/`, `docs/transformations/README.md` | The repository implements modality adapters, transforms, quality checks, quarantine, and versioned outputs. | Per-rule rationale and thresholds from literature/domain sources; test/evaluation results; reproducible run IDs and counts. |
| Produce modality-specific Gold data for downstream ML | `src/thesis_ingest/gold/records.py`, `src/thesis_ingest/services/processing.py`, `docs/transformations/` | Gold code creates modality-dependent feature/target/annotation artifacts; image bounding boxes remain boxes and are not represented as pixel masks. | Empirical correctness checks, schema examples, label availability by dataset, validation against independent tools or expert annotations where appropriate. |
| Orchestrate visible, repeatable processing | `dags/`, `src/thesis_ingest/workflows/`, `docs/airflow-task-graph-plan.md`, `thesis/ml-readiness-evidence.md` | The repository contains three stage DAGs. The evidence record documents successful local Airflow `dags test` runs for BIDMC Silver and Gold, including the DAG run IDs and successful states. | Validate normal scheduler/API-triggered execution, retry/failure behavior in the deployed stack, and controlled local-vs-Spark measurements. Preserve run logs and environment details for any thesis claim. |
| Evaluate system effectiveness and performance | [ML readiness validation record](ml-readiness-evidence.md) | Scoped local results establish observed file integrity, target transfer, partition assignments, and selected failure recovery. | Fix the final protocol and input cohorts, capture controlled environments and repetitions, and complete pending modality and deployment checks. |
| Establish scientific need and prior art | [Related work synthesis](related-work-biomed-data-engineering.md) and [source ledger](source-ledger.md) | Primary literature motivates distinct quality dimensions, transparent transformation reporting, subject partitioning, and derivation tracking. | Extend dataset-specific and modality-specific coverage before characterizing the wider literature gap. |
| Meet institutional thesis requirements | Supplied Z3-PU12 formatting guidelines and English PU12 template | The working PDF uses Barlow, bilingual page two, electronic margins and a numbered bibliography. | Confirm faculty applicability, title-page fields, rubric, citation style and research question. |

## Current implementation snapshot

The repository currently exposes the processing-version default as `v3` in the Silver service, CLI, workflow task functions, and Airflow DAG configuration. This was rechecked on 2026-12-21 at revision `778ff67`. The Silver service promotes accepted entities and materializes record-level inputs for Gold through `src/thesis_ingest/silver/bridge.py`; Gold feature construction is implemented in `src/thesis_ingest/gold/records.py`. This is a code-level observation, not evidence that a complete v3 run has succeeded for every dataset. The thesis should report the exact commit, configuration, run identifiers, and counts used for any results.

The supplied PU12 template artifacts are now present in the repository (`FinalProject-PU12(EN)-v20231221/`, `live.main.tex`, and `Z3-PU12 _THESIS FORMATTING GUIDELINES.docx`). They are evidence that a candidate layout is available, not evidence that every local formatting rule is current or programme-mandated. TODO: reconcile the candidate template with the supervisor's current submission requirements before final formatting.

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

## Evaluation readiness status

The current validation record supports a bounded local engineering claim, but not a complete cross-environment evaluation:

| Area | Status supported by current record | Thesis treatment |
|---|---|---|
| Local Bronze/Silver/Gold integrity checks | Completed for selected workloads and documented cohorts | Report as preliminary, with exact scopes and run identifiers |
| Target transfer and release gates | Exercised for BUT PPG and selected records | Describe the earlier blank-target release and corrected replay separately |
| Image geometry handling | Tested with synthetic geometry fixtures; local NIH subset had no box CSV | Do not describe the fixture as clinical segmentation evidence |
| ICBHI coverage | No eligible local records | Report as unavailable for this evaluation, not as a successful zero-result dataset run |
| Airflow, Spark, and GCS evaluation | Local Airflow `dags test` completed the BIDMC Silver and Gold DAGs; normal scheduler/API-triggered deployment, Spark-cluster execution, and GCS-backed processing are not established by the current record | Report the local Airflow test narrowly; keep scheduler/API deployment, Spark, and GCS deployment as open evaluation items |

This status table is an interpretation of the repository evidence and should be updated if new run artifacts supersede the current validation record.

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

## LaTeX draft evidence update, 2026-12-21

The working question in Chapter 1 asks how far a common pipeline preserves lineage and supports repeatable outputs across three modalities. The three objectives consolidate the detailed implementation tasks in the earlier Markdown draft.

| Objective | Demonstration and measure | Evidence and remaining limit |
|---|---|---|
| Retain and locate inputs | Reconcile files against the catalogue and distinguish publisher checksums from local digests. | The [historical run log](ml-readiness-evidence.md) records 27,126 of 27,126 files in the corrected BUT PPG replay. Archive source manifests and check historical release identity separately. |
| Account for transformations and exclusions | Follow sample ranges, audio channels, exclusions and the projected image region. | [Fixture report](evidence/2026-12-21-fixtures.xml) for two selected modules. Synthetic geometry provides no patient-level validation. Full rule outcomes and thresholds remain open. |
| Verify labels and replay | Compare each required target with its source. Compare inventories, digests and partitions for repeated Gold processing. | Table 6.1 and Appendix A refer to the earlier log. Its CirCor selection is a subset. Its nine-record repeat starts from Silver. Independent full reruns are still needed. |

### Fixture execution

On 2026-12-21 the following command selected all tests in both modules, with no deselections. The [saved report](evidence/2026-12-21-fixtures.xml) retains pytest's test names and results with the hostname removed. All 15 passed, with zero skipped, failed or errored. This covers the named tests only.

```sh
.venv/bin/python -m pytest -q tests/test_gold_validation.py tests/test_processing_modalities.py --junitxml=/tmp/thesis-pu12-qa/fixtures.xml
```

The environment was Linux x86-64, Python 3.12.3, pytest 9.2.0, NumPy 2.5.5, SciPy 1.18.1, wfdb 5.3.0, Pillow 13.0.0 and soundfile 0.14.0. HEAD was `778ff6732228c1377dd47405f4979ace9b39b75f`. Both selected modules matched that revision. The working tree contained unrelated edits as well as local changes in the ICBHI source and storage code. This was a functional test run on the working tree. No performance benchmark or new dataset replay was performed.

The workflow extension in Section 5.4 was inspected in the uncommitted files `src/thesis_ingest/projects/{definition,registry,airflow,runner,runtime}.py`, `dags/user_projects.py` and `docs/pipeline-projects.md`. TODO: archive a revision for this extension and evaluate it separately before claiming deployment results.
