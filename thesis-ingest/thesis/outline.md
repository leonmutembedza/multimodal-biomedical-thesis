# Thesis outline

**Working title:** Design and Implementation of a Data Quality Pipeline for Multimodal Biomedical Data in a Lakehouse Architecture

**Programme:** Biomedical Engineering, Medical Informatics, Silesian University of Technology

> Draft structure only. Confirm the faculty template, mandatory sections, citation style, page limits, and assessment criteria with the current programme requirements and supervisor.

## Front matter

- Title page — TODO: use the university template and verified student/supervisor details.
- Abstract and keywords — TODO: write after evaluation results are available.
- Contents, lists of figures/tables/abbreviations — generated at final formatting.

## 1. Introduction

1.1 Background and motivation: heterogeneous biomedical signals, audio, and images; the operational problem of preserving, locating, and transforming source data.
1.2 Problem statement and research gap — TODO: support with a focused literature review.
1.3 Aim and measurable objectives — TODO: confirm final research question with supervisor.
1.4 Scope, assumptions, and exclusions: open datasets; local-first Bronze/Silver/Gold pipeline; explicitly state exclusions and current limitations.
1.5 Thesis structure.

## 2. Background and related work

2.1 Biomedical data modalities and dataset characteristics.
2.2 Data lakes/lakehouse concepts and layered data organization.
2.3 Data quality dimensions and quality controls for time series, audio, and images.
2.4 Reproducible computational research and data provenance.
2.5 Design-science research for information systems and engineering artifacts.
2.6 Synthesis: requirements derived from literature and project context — TODO: cite and justify each requirement.

## 3. Research method and requirements

3.1 Research approach and rationale.
3.2 Problem identification, objectives, and stakeholder constraints.
3.3 Functional and non-functional requirements; objective-to-evidence mapping.
3.4 Dataset selection, access, licensing, and inclusion/exclusion rules.
3.5 Evaluation design, baselines, measures, and repeatability — TODO: define before reporting results.
3.6 Ethics, privacy, licensing, and research-integrity considerations.

## 4. System design

4.1 Requirements and architecture overview.
4.2 Bronze ingestion, immutable raw files, logical URIs, and metadata catalog.
4.3 Silver modality adapters, transformations, data-quality checks, quarantine, and lineage.
4.4 Gold modality-specific features, targets, annotations, and subject-aware splits.
4.5 Orchestration, local execution, and optional Spark processing.
4.6 Storage, catalog schema, dashboard, and data-preview design.
4.7 Security, failure handling, and reproducibility controls.

## 5. Implementation

5.1 Software architecture and technology choices, verified from the current repository.
5.2 Dataset adapters and ingestion flow.
5.3 Silver transformations by modality: PPG, audio, and images.
5.4 Gold transformations by modality: signal/audio features and image artifacts.
5.5 Quality checks, lineage, and processing-version management.
5.6 Airflow task graphs, local/Spark execution, and storage resolution.
5.7 Dashboard functionality and preview behavior.
5.8 Known implementation gaps and versioned changes.

## 6. Evaluation and results

6.1 Evaluation environment and protocol — TODO.
6.2 Ingestion completeness, integrity, and idempotency — TODO: provide reproducible run records.
6.3 Transformation correctness and quality-gate evaluation by modality — TODO.
6.4 Runtime/resource measurements for local and Spark execution — TODO; compare only under a controlled protocol.
6.5 Failure/recovery and lineage evaluation — TODO.
6.6 Results with denominators, exclusions, uncertainty, and evidence references — TODO.

The current working evidence record for this chapter is `thesis/ml-readiness-evidence.md`. Report Bronze rehashing, Silver acceptance, Gold artifact verification, target transfer, split audits, and Airflow local-test results as separate evidence classes with their run IDs and denominators.

## 7. Discussion

7.1 Findings relative to each objective.
7.2 Comparison with related work.
7.3 Implications for reproducible multimodal data preparation.
7.4 Limitations, validity threats, and dataset coverage.
7.5 Future work; distinguish proposed work from implemented and evaluated work.

## 8. Conclusion

- Answer the research question using evaluation evidence.
- Summarize verified contributions and limitations.
- Do not claim clinical validity unless separately established by suitable evidence.

## References and appendices

- References in the citation style required by the programme.
- Appendices may include detailed schemas, configuration, evaluation protocols, supplementary results, and reproducibility instructions.

## Decisions to confirm

- TODO: official thesis template, required section names/order, citation style, language, length, title wording, assessment rubric, and submission format.
- TODO: final research question and evaluation acceptance criteria.
- TODO: evaluation runs and datasets that can be used and reported under their licenses and access terms.

## Literature-to-requirement bridge

The related-work chapter should end by converting literature findings into requirements that can be evaluated in the artifact:

| Evidence-led requirement | Design consequence | Planned evaluation evidence |
|---|---|---|
| Report data quality using explicit dimensions and context, rather than a single unexplained score (Kahn2016Harmonized; Kahn2015Transparent) | Keep rule-level quality results, missingness, exclusions, and thresholds attached to processing runs | Rule-level summaries, denominators, and quarantine/reconciliation records |
| Preserve accessible formats and metadata that support analytics (Armbrust2021Lakehouse) | Separate immutable Bronze inputs from versioned Silver and Gold artifacts and retain logical lineage URIs | Repeated lookup and rerun checks, artifact manifests, and schema inspection |
| Represent derivation between entities and processing activities (W3C2013PROV) | Record source-to-derived relationships, processing versions, and run identifiers | Lineage queries that connect a Gold artifact to its Silver and Bronze inputs |
| Prevent subject information leakage in downstream evaluation (Yagis2021Leakage) | Use subject-aware splits and report the split key and version | Split audit and duplicate-subject checks before any model experiment |

This bridge is a planning artifact, not proof that the requirements have been met. TODO: add the final code revision, test/run identifiers, and measured outcomes after the evaluation is executed.
