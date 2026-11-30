# Design and Implementation of a Data Quality Pipeline for Multimodal Biomedical Data in a Lakehouse Architecture

**Working draft — evidence-based repository draft; not yet a submission-ready thesis.**

> Institutional template, approved research question, complete literature review, and empirical evaluation are not yet available. TODO markers are intentional and must be resolved rather than silently removed.

## Abstract

TODO: Write after the research question, evaluation protocol, and measured results are approved and complete. The abstract must report the problem, aim, methods, artifact, principal measured results, and bounded conclusion. No results are invented in this draft.

## 1. Introduction

### 1.1 Background and motivation

Biomedical engineering work increasingly depends on datasets whose records differ in modality, file format, sampling characteristics, metadata, and annotation structure. The project repository addresses this engineering problem with a pipeline intended to ingest open biomedical data and organize raw and transformed artifacts into Bronze, Silver, and Gold layers. The implemented source and processing code covers photoplethysmography (PPG), audio recordings, and chest radiographs; the repository also provides a local metadata catalog, Airflow orchestration, and a dashboard for inspecting pipeline and dataset information (project repository, `src/thesis_ingest/sources/`, `src/thesis_ingest/silver/`, `src/thesis_ingest/gold/`, and `dags/`).

For such a system, retaining a file is only one part of the problem. A usable research pipeline must also preserve the relationship between source files and derived outputs, make transformations inspectable, and document quality decisions so that downstream users can distinguish data from its processing history. Research-integrity guidance likewise emphasizes keeping records of data handling and reporting conclusions only to the extent warranted by the evidence (National Academies of Sciences, Engineering, and Medicine, 2026).

TODO: Add a literature-supported account of the biomedical data-management problem and quantify its significance using appropriate primary sources. Repository documentation is not sufficient evidence for claims about the field as a whole.

### 1.2 Problem statement

The engineering problem addressed by this project is the coordinated handling of heterogeneous biomedical source data through ingestion, quality-aware transformation, and derived-artifact organization while retaining traceability to the source. The repository's intended workflow separates data into Bronze, Silver, and Gold layers and uses dataset-specific adapters and processing services. The exact research gap relative to prior systems has not yet been established.

TODO: Refine this statement into a supervisor-approved research question and support the claimed gap with a comparative literature review. Define precisely what is meant by “data quality” in this thesis and which dimensions are evaluated.

### 1.3 Aim and objectives

**Working aim:** To design, implement, and evaluate a reproducible data-quality pipeline for organizing and transforming open multimodal biomedical datasets in a layered data architecture.

**Provisional objectives:**

1. Specify requirements for ingesting and locating open PPG, audio, and image data while preserving the original files.
2. Implement dataset-aware ingestion and catalog registration with traceable file metadata.
3. Implement Silver transformations and quality checks for the supported modalities, with documented handling of missingness, signal characteristics, image intensity, and annotations.
4. Produce Gold artifacts with modality-specific features and targets while keeping labels distinct from model input features where appropriate.
5. Orchestrate and observe processing runs, then evaluate the system against predefined correctness, completeness, reproducibility, and performance criteria.

TODO: Confirm these objectives and create measurable acceptance criteria before conducting the final evaluation. Do not treat implementation alone as evidence that an objective has been achieved.

### 1.4 Scope and boundaries

The repository describes a local-first pipeline with a SQLite catalog and optional use of mounted Google Cloud Storage paths. It includes Bronze ingestion, Silver and Gold processing, Airflow DAGs, optional Spark execution, and a dashboard. Dataset adapters in the source registry are the authoritative implementation inventory; dataset access and licensing constraints must be checked against each dataset's official documentation before the thesis makes a final inclusion claim.

This draft does not claim that derived features are clinically validated, that the system improves model accuracy, or that a segmentation model generates pixel-level lesion masks. The transformation documentation explicitly distinguishes available bounding-box annotations from pixel-level masks (`docs/transformations/README.md`).

TODO: Produce an exact dataset/version/access-tier table from the current source registry and official dataset sources. Reconcile stale statements in the README with current implementation before publication. Confirm whether GCS and Spark are included in the evaluated scope or described as optional architecture paths.

### 1.5 Research approach

The project is an engineering artifact-development effort. A design-science research process is a plausible methodological framing because it treats an artifact as the output of a structured sequence involving a problem, objectives, design and development, demonstration, evaluation, and communication (Peffers et al., 2007). This framing is provisional until the supervisor confirms its fit and the thesis documents the actual research activities and evaluation.

The available repository currently supports description of the artifact's architecture and implementation. It does not by itself establish measured system effectiveness. Therefore, the evaluation protocol and results remain open work rather than conclusions in this draft.

## 2. System overview from repository evidence

The project describes a three-layer data flow. Bronze is the ingestion and raw-data layer; the storage design uses logical layer URIs so catalog references can be resolved against configured storage locations. Silver contains modality-specific transformations and quality checks. Gold contains downstream-oriented feature, target, or annotation artifacts. The repository documents local and optional Spark processing and includes DAG definitions to expose processing stages to Airflow (`README.md`, `docs/transformations/README.md`, and `docs/spark-processing.md`).

The current transformation documentation describes a v3 path. For PPG, it states that gaps and missing samples are retained and that Gold windows do not bridge discontinuities. For audio, it describes channel preservation, finite-segment handling, and per-channel window features. For images, it describes preservation of source bit depth through Silver and model-oriented Gold outputs; available boxes remain box annotations rather than fabricated segmentation masks. These are implementation claims to verify against the exact code revision and tests used for the final thesis.

TODO: Add a system architecture figure derived from the current DAGs and service calls. Cite the exact repository revision and include a concise mapping from each DAG task to the corresponding Python function. Verify which behaviors execute in the current branch; do not rely on outdated README prose.

## 3. Evaluation plan (not yet executed or evidenced)

The evaluation must be designed before its results are interpreted. A suitable plan should define, for every objective, the input datasets and versions, expected counts, software and hardware environment, configuration, success criteria, and evidence artifacts. Candidate evaluation dimensions include:

- **Ingestion integrity:** file counts, catalog completeness, checksum agreement, and verification behavior.
- **Idempotency and recovery:** repeated runs, partial failures, retries, and lineage consistency.
- **Transformation correctness:** deterministic fixtures and domain-appropriate checks for PPG gaps, audio channels/segments, and image pixel ranges/annotations.
- **Quality handling:** rule-level pass, warning, quarantine, and promotion counts with documented thresholds.
- **Performance:** throughput and resource use under a controlled local configuration; compare Spark only with a matched workload and disclosed cluster configuration.
- **Reproducibility:** ability to identify inputs, code/version, parameters, outputs, and run metadata for each reported result.

TODO: Select and justify final measures; establish baseline and repetitions; identify permissible datasets; run the evaluation; retain logs and machine-readable outputs; report failed and excluded cases with denominators. No numerical results are included until that evidence exists.

## 4. Limitations and open decisions

The repository snapshot is an evolving implementation, and some documentation may not match the current code. The scientific literature review, final research question, evaluation protocol, and evaluation results have not been assembled in this draft. Dataset access and license terms must be verified for the exact versions used. Feature extraction and quality checks must not be presented as clinically validated measurements without suitable independent validation.

TODO: Add a limitations and validity-threat analysis after the evaluation design is fixed, including dataset representativeness, annotation quality, measurement-device variation, missingness, potential leakage, and limits of local/Spark performance comparisons where relevant.

## 5. Provisional conclusion

This draft establishes a repository-based description of the intended artifact and a provisional plan for evaluating it. It does not yet support a conclusion about effectiveness, processing performance, downstream machine-learning benefit, or clinical utility. Those conclusions require the approved research question, verified implementation details, and completed evaluation evidence.

## References cited in this draft

National Academies of Sciences, Engineering, and Medicine. (2026). *On Being a Scientist: A Guide to the Responsible and Ethical Conduct of Research* (4th ed.). https://doi.org/10.17226/29488

Peffers, K., Tuunanen, T., Rothenberger, M. A., & Chatterjee, S. (2007). A design science research methodology for information systems research. *Journal of Management Information Systems, 24*(3), 45–77. https://doi.org/10.2753/MIS0742-1222240302

TODO: Confirm the required university citation style and complete primary-source literature review. Add project-code citations or a project revision identifier in the methods and implementation chapters.
