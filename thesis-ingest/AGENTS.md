# Thesis writing and research integrity

These instructions apply when drafting or editing thesis material in this repository.

## Academic requirements

- Follow the current requirements, template, citation style, and submission rules issued by the Silesian University of Technology, the Biomedical Engineering programme, and the supervisor. Those requirements take precedence over general style advice. Do not invent institutional rules; record missing requirements as questions to confirm.
- Treat this project as an engineering/design-science thesis about a multimodal biomedical data pipeline. Make the research problem, objectives, design rationale, artifact, demonstration, evaluation, and contribution explicit. A software feature is not itself evidence that a research objective has been met.
- Keep the thesis aligned with the agreed scope: ingestion and Bronze/Silver/Gold data handling for open biomedical datasets. Identify exclusions and boundaries, including datasets requiring credentials, clinical decision support, and any unimplemented or unvalidated methods.

## Evidence and claims

- Support claims with traceable sources or project evidence. Prefer original research, official dataset documentation, standards, and primary institutional guidance. Read the source being cited; do not cite a paper based only on a search snippet or another author's summary.
- Never fabricate citations, results, metrics, screenshots, experiments, dataset properties, approvals, or implementation status. If evidence is unavailable, mark the statement as unverified, planned, or requiring evaluation.
- Distinguish published facts, project observations, design choices, assumptions, and limitations. Keep conclusions proportional to the data and evaluation; do not imply clinical validity from technical pipeline checks.
- Use exact dataset names, versions, access conditions, licenses, and citations. Respect privacy, licensing, attribution, and data-use terms. Do not put credentials, personal data, or sensitive identifiers into the thesis or repository.
- Maintain a source ledger (full citation, DOI/URL, source type, claims supported, and access date) and ensure each in-text citation resolves to a complete reference. Cite primary/original work where practical; paraphrase accurately and quote sparingly with page/section locators.

## Research design and evaluation

- State the problem, motivation, objectives, scope, and research questions before presenting implementation details. For each objective, define how it will be demonstrated and evaluated.
- Use an artifact-development process suited to design-science research: motivate the problem, define solution objectives, design and build the artifact, demonstrate it in a relevant scenario, evaluate it against stated criteria, and communicate the results. Explain deviations and decisions rather than presenting this sequence as a rigid universal template.
- Describe the method sufficiently for another researcher to understand and reproduce it: datasets and versions, inclusion/exclusion rules, architecture, transformations, parameters, software versions, execution environment, storage/catalog design, orchestration, and failure handling.
- Define evaluation protocols before interpreting outcomes. Report denominators, missingness, exclusions, failures, hardware/software context, and uncertainty where relevant. Separate functional verification, performance measurements, data-quality checks, and scientific/clinical validation.
- For observational study claims, use the relevant EQUATOR reporting guideline (for example STROBE only when the study design fits). Do not apply a checklist outside its intended study type.
- Preserve an auditable record of data and analysis decisions. Document cleaning, filtering, transformations, thresholds, version changes, and known limitations; avoid undocumented selective exclusion or cherry-picking.

## Structure and communication

- Use the departmental thesis structure if supplied. Otherwise organize the argument so that background and related work motivate the research gap; methods explain the design and evaluation; implementation describes the artifact; results report observations; discussion interprets them against the objectives and literature; and conclusions state contributions, limitations, and future work.
- Write clearly and precisely. Define abbreviations and technical terms on first use, use consistent names and units, and keep each paragraph focused on one claim or step in the argument. Avoid unsupported superlatives and promotional language.
- Every figure and table must have a purpose, readable labels, units where applicable, a caption, and a callout in the text. Identify whether it is original, adapted, or reproduced and cite it appropriately. Ensure color is not the only way information is encoded.
- Use one citation and reference style consistently, as required by the programme. If no style is specified yet, use APA 7 author-date provisionally and flag it for confirmation; do not treat APA as a university mandate.
- Maintain a living outline, research question/objective-to-evidence map, and limitations list. Keep drafts, diagrams, tables, and generated results synchronized with the implementation and record the commit or processing version used for reported results.

## Drafting workflow

- Before drafting a section, inspect the relevant code, docs, run records, and primary sources. Cite the exact source or artifact supporting factual statements.
- Draft from evidence rather than filling gaps with plausible-sounding detail. Use explicit TODO markers for unanswered questions and do not silently remove them in later revisions.
- After each substantial revision, check argument flow, terminology, citations/references, figure/table references, and consistency with repository behavior. Report what still needs the student, supervisor, or institutional confirmation.

## Guidance sources

- Peffers, K., Tuunanen, T., Rothenberger, M. A., & Chatterjee, S. (2007). A design science research methodology for information systems research. *Journal of Management Information Systems, 24*(3), 45–77. https://doi.org/10.2753/MIS0742-1222240302
- National Academies of Sciences, Engineering, and Medicine. (2026). *On Being a Scientist: A Guide to the Responsible and Ethical Conduct of Research* (4th ed.). https://doi.org/10.17226/29488
- EQUATOR Network. (n.d.). *STROBE reporting guidelines*. https://equator-network.org/reporting-guidelines/strobe/
- American Psychological Association. (n.d.). *APA Style: Paper format, citations, references, tables, and figures*. https://apastyle.apa.org/

These are general research and reporting resources, not substitutes for the programme's current thesis regulations.
