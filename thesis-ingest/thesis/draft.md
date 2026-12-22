# Design and Implementation of a Data Quality Pipeline for Multimodal Biomedical Data in a Lakehouse Architecture

**Working draft — evidence-based repository draft; not yet a submission-ready thesis.**

> The institutional template and approved research question are pending. The related work and measured results below are provisional. Open checks are tracked in the evidence map.

## Abstract

TODO: Write after the research question, evaluation protocol, and measured results are approved and complete. The abstract must report the problem, aim, methods, artifact, principal measured results, and bounded conclusion. No results are invented in this draft.

## 1. Introduction

### 1.1 Background and motivation

Biomedical engineering work increasingly depends on datasets whose records differ in modality, file format, sampling characteristics, metadata, and annotation structure. The project repository addresses this engineering problem with a pipeline intended to ingest open biomedical data and organize raw and transformed artifacts into Bronze, Silver, and Gold layers. The implemented source and processing code covers photoplethysmography (PPG), audio recordings, and chest radiographs; the repository also provides a local metadata catalog, Airflow orchestration, and a dashboard for inspecting pipeline and dataset information (project repository, `src/thesis_ingest/sources/`, `src/thesis_ingest/silver/`, `src/thesis_ingest/gold/`, and `dags/`).

For such a system, retaining a file is only one part of the problem. A usable research pipeline must also preserve the relationship between source files and derived outputs, make transformations inspectable, and document quality decisions so that downstream users can distinguish data from its processing history. Research-integrity guidance likewise emphasizes keeping records of data handling and reporting conclusions only to the extent warranted by the evidence (National Academies of Sciences, Engineering, and Medicine, 2026).

Clinical research networks face variation in recording practices, missing values, and data transformations even when their data have been brought into a common system (Kahn et al., 2015). This thesis studies a related engineering problem across three modalities, where provenance and quality reports must carry enough context to explain source-specific acquisition and processing decisions.

### 1.2 Problem statement

The engineering problem addressed by this project is the coordinated handling of heterogeneous biomedical source data through ingestion, quality-aware transformation, and derived-artifact organization while retaining traceability to the source. The repository's intended workflow separates data into Bronze, Silver, and Gold layers and uses dataset-specific adapters and processing services. The exact research gap relative to prior systems has not yet been established.

The provisional research question is whether a common layered pipeline can produce reproducible, traceable artifacts from photoplethysmography, auscultation audio, and chest radiographs while preserving the relationships between each modality's inputs, exclusions, and targets. Data quality is operationalized as conformance, completeness, and plausibility. Section 4 defines how those properties are evaluated. The research question remains subject to supervisor approval.

### 1.3 Aim and objectives

**Working aim:** To design, implement, and evaluate a reproducible data-quality pipeline for organizing and transforming open multimodal biomedical datasets in a layered data architecture.

**Provisional objectives:**

1. Specify requirements for ingesting and locating open PPG, audio, and image data while preserving the original files.
2. Implement dataset-aware ingestion and catalog registration with traceable file metadata.
3. Implement Silver transformations and quality checks for the supported modalities, with documented handling of missingness, signal characteristics, image intensity, and annotations.
4. Produce Gold artifacts with modality-specific features and targets while keeping labels distinct from model input features where appropriate.
5. Orchestrate and observe processing runs, then evaluate the system against predefined correctness, completeness, reproducibility, and performance criteria.

Confirm the objectives with the supervisor before freezing the evaluation protocol. Each objective is mapped to test and run evidence in the [objective-to-evidence map](evidence-map.md).

### 1.4 Scope and boundaries

The repository describes a local-first pipeline with a SQLite catalog and optional use of mounted Google Cloud Storage paths. It includes Bronze ingestion, Silver and Gold processing, Airflow DAGs, optional Spark execution, and a dashboard. Dataset adapters in the source registry are the authoritative implementation inventory; dataset access and licensing constraints must be checked against each dataset's official documentation before the thesis makes a final inclusion claim.

This draft does not claim that derived features are clinically validated, that the system improves model accuracy, or that a segmentation model generates pixel-level lesion masks. The transformation documentation explicitly distinguishes available bounding-box annotations from pixel-level masks (`docs/transformations/README.md`).

TODO: Produce an exact dataset/version/access-tier table from the current source registry and official dataset sources. Reconcile stale statements in the README with current implementation before publication. Confirm whether GCS and Spark are included in the evaluated scope or described as optional architecture paths.

### 1.5 Research approach

The project is an engineering artifact-development effort. A design-science research process is a plausible methodological framing because it treats an artifact as the output of a structured sequence involving a problem, objectives, design and development, demonstration, evaluation, and communication (Peffers et al., 2007). This framing is provisional until the supervisor confirms its fit and the thesis documents the actual research activities and evaluation.

The demonstration uses versioned local runs and selected failure tests. Section 4 describes the evaluation criteria and Section 5 reports preliminary observations. The final protocol and cohort scope remain open for review.

## 2. System overview from repository evidence

The project describes a three-layer data flow. Bronze is the ingestion and raw-data layer; the storage design uses logical layer URIs so catalog references can be resolved against configured storage locations. Silver contains modality-specific transformations and quality checks. Gold contains downstream-oriented feature, target, or annotation artifacts. The repository documents local and optional Spark processing and includes DAG definitions to expose processing stages to Airflow (`README.md`, `docs/transformations/README.md`, and `docs/spark-processing.md`).

The current transformation documentation describes a v3 path. For PPG, it states that gaps and missing samples are retained and that Gold windows do not bridge discontinuities. For audio, it describes channel preservation, finite-segment handling, and per-channel window features. For images, it describes preservation of source bit depth through Silver and model-oriented Gold outputs; available boxes remain box annotations rather than fabricated segmentation masks. These are implementation claims to verify against the exact code revision and tests used for the final thesis.

TODO: Add a system architecture figure derived from the current DAGs and service calls. Cite the exact repository revision and include a concise mapping from each DAG task to the corresponding Python function. Verify which behaviors execute in the current branch; do not rely on outdated README prose.

### 2.1 Current implementation boundary

At the current repository snapshot, the Silver service uses processing version `v3` by default across the service, command-line interface, workflow task functions, and Airflow DAG configuration. Accepted Silver entities are promoted and then passed through `src/thesis_ingest/silver/bridge.py`, which materializes record-level artifacts and registers catalog metadata used by Gold processing. Gold feature construction is implemented in `src/thesis_ingest/gold/records.py`. This establishes the intended software path from Silver outputs to Gold inputs at code level; it does not establish that every registered dataset has completed a successful v3 run.

The repository supports both PostgreSQL and SQLite catalog paths. Consequently, any reported experiment must identify the catalog backend, migration state, processing version, storage roots, execution mode, and run identifiers. A local SQLite result and an Aiven PostgreSQL result should be treated as separate experimental configurations unless their equivalence has been demonstrated.

## 3. Related work

The [related work synthesis](related-work-biomed-data-engineering.md) connects clinical informatics quality frameworks to the artifact's engineering checks. Kahn et al. (2016) distinguish representation, presence, and plausibility and distinguish internal verification from external validation. Applied here, integrity and structural checks establish whether an artifact satisfies its declared contract. Agreement with the source annotations and fitness for a specific downstream task require their own evidence. Kahn et al. (2015) also motivate reporting how values were transformed, what was excluded or missing, and how the evaluation population was defined.

The lakehouse literature motivates keeping directly accessible data files and version metadata (Armbrust et al., 2021). The project evaluates a layered file-and-catalog artifact. The W3C provenance model provides terminology for the relationship between preserved source files, processing runs, and derived data (Moreau & Missier, 2013). Keeping all derived items from one subject in a single partition addresses a risk demonstrated experimentally in brain MRI classification (Yagis et al., 2021). The artifact must test partition isolation independently for its waveform, audio, and chest-radiograph datasets.

## 4. Evaluation design

The evaluation must be designed before its results are interpreted. A suitable plan should define, for every objective, the input datasets and versions, expected counts, software and hardware environment, configuration, success criteria, and evidence artifacts. Candidate evaluation dimensions include:

- **Ingestion integrity:** file counts, catalog completeness, checksum agreement, and verification behavior.
- **Idempotency and recovery:** repeated runs, partial failures, retries, and lineage consistency.
- **Transformation correctness:** deterministic fixtures and domain-appropriate checks for PPG gaps, audio channels/segments, and image pixel ranges/annotations.
- **Quality handling:** rule-level pass, warning, quarantine, and promotion counts with documented thresholds.
- **Performance:** throughput and resource use under a controlled local configuration; compare Spark only with a matched workload and disclosed cluster configuration.
- **Reproducibility:** ability to identify inputs, code/version, parameters, outputs, and run metadata for each reported result.

For the local engineering verification, an accepted run reports the number of input records and accounts for each as promoted, quarantined, or failed. Every published artifact must have a valid schema and an inventory entry that passes a digest check. Required source targets must be present in every applicable target row. Split verification requires zero observed subject or duplicate-content conflicts under the stated identity and fingerprint rules. Controlled replay compares artifact digests for a fixed cohort and processing configuration. Missing source coverage is reported against the available cohort and the intended release separately.

TODO: Confirm final evaluation measures and cohort scope, establish baselines and repetitions, and capture the runtime environment consistently for each measured run.

## 5. Preliminary engineering results

Table 1 summarizes selected local SQLite runs from the [evaluation record](ml-readiness-evidence.md), reviewed against repository revision `468e920`. Published checksums, saved-file integrity, record reconciliation, and target agreement measure distinct properties and are reported separately in that record. The revision identifies the implementation snapshot; run identifiers and configuration details remain the authoritative provenance for each result.

**Table 1. Selected local integrity and target-transfer results.**

| Workload | Scope | Observed outcome |
|---|---|---|
| BIDMC | 484 catalogued Bronze files and 53 recordings | All 484 passed Bronze rehashing. Silver accepted all 53 recordings, and all 53 Gold records passed catalog-backed verification. |
| BUT PPG | 27,126 Bronze files and 3,888 recordings | All 27,126 files were reconciled in the corrected ingestion replay. Silver produced 11,568 entities. All 3,888 Gold records passed integrity verification, with both targets agreeing with the source CSV in all 11,568 target rows. |
| CirCor | 128 selected recordings from 4,105 catalogued | Silver promoted all 128 recordings. The corrected Gold release passed integrity verification and both subject-level labels matched the source in all 636 target rows. |
| NIH ChestX-ray14 | 4,999 locally available radiographs | All 4,999 catalogued images passed Bronze rehashing. Bounding-box geometry was exercised with a synthetic fixture because the local subset had no bounding-box CSV. |

An earlier BUT PPG release passed artifact verification while every required target was blank. Rebuilding the catalog from the source annotation CSV restored target coverage. This finding motivated an explicit publication gate for required targets. A separate BIDMC recovery check detected a deliberately corrupted staged target before publication and allowed registration after the original bytes were restored.

## 6. Limitations and open decisions

The runs in Table 1 support technical claims about file integrity, structural reconciliation, and faithful label transfer for the stated inputs. The local NIH images represent a subset of the full release. One VitalDB track was available, and no ICBHI recordings were locally available. Audio breadth and representative image-label evaluation therefore require additional evidence. Any interpretation of label or feature validity beyond source agreement requires a task-specific external reference. Runtime observations from one local run cannot estimate a performance distribution or the effect of distributed execution.

The NIH geometry result has a narrower interpretation: the synthetic fixture checks the coordinate transformation and padding logic, while the local image subset checks file integrity and decoding. Together they do not demonstrate that the dataset contains correctly localized lesions, nor do they evaluate a segmentation model. The thesis should keep these software-contract checks separate from biomedical annotation validity.

TODO: Confirm the research question and institutional requirements. Verify access and licensing for the dataset versions used. Expand the literature review to the individual signal, audio, and image methods, and report rule-level results with denominators.

## 7. Provisional conclusion

The preliminary evaluation establishes the feasibility of local, traceable Bronze-to-Gold processing for the tested cases. The BUT PPG result illustrates why release acceptance needs both artifact integrity and explicit target-coverage checks. Broader claims about all supported data, comparative performance, model accuracy, and clinical utility require further evidence.

## References cited in this draft

Armbrust, M., Ghodsi, A., Xin, R., & Zaharia, M. (2021). Lakehouse: A new generation of open platforms that unify data warehousing and advanced analytics. *Proceedings of the 11th Annual Conference on Innovative Data Systems Research*. https://www.vldb.org/cidrdb/papers/2021/cidr2021_paper17.pdf

Kahn, M. G., Brown, J. S., Chun, A. T., Davidson, B. N., Meeker, D., Ryan, P. B., Schilling, L. M., Weiskopf, N. G., Williams, A. E., & Zozus, M. N. (2015). Transparent reporting of data quality in distributed data networks. *eGEMs, 3*(1), 1052. https://doi.org/10.13063/2327-9214.1052

Kahn, M. G., Callahan, T. J., Barnard, J., Bauck, A. E., Brown, J., Davidson, B. N., Estiri, H., Goerg, C., Holve, E., Johnson, S. G., Liaw, S.-T., Hamilton-Lopez, M., Meeker, D., Ong, T. C., Ryan, P., Shang, N., Weiskopf, N. G., Weng, C., Zozus, M. N., & Schilling, L. (2016). A harmonized data quality assessment terminology and framework for the secondary use of electronic health record data. *eGEMs, 4*(1), 1244. https://doi.org/10.13063/2327-9214.1244

Moreau, L., & Missier, P. (Eds.). (2013, April 30). *PROV-DM: The PROV data model*. World Wide Web Consortium. https://www.w3.org/TR/2013/REC-prov-dm-20130430/

National Academies of Sciences, Engineering, and Medicine. (2026). *On Being a Scientist: A Guide to the Responsible and Ethical Conduct of Research* (4th ed.). https://doi.org/10.17226/29488

Peffers, K., Tuunanen, T., Rothenberger, M. A., & Chatterjee, S. (2007). A design science research methodology for information systems research. *Journal of Management Information Systems, 24*(3), 45–77. https://doi.org/10.2753/MIS0742-1222240302

Yagis, E., Atnafu, S. W., García Seco de Herrera, A., Marzi, C., Scheda, R., Giannelli, M., Tessa, C., Citi, L., & Diciotti, S. (2021). Effect of data leakage in brain MRI classification using 2D convolutional neural networks. *Scientific Reports, 11*, 22544. https://doi.org/10.1038/s41598-021-01681-w

TODO: Confirm the required university citation style and complete primary-source literature review. Add project-code citations or a project revision identifier in the methods and implementation chapters.
