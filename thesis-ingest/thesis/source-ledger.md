# Thesis source ledger

Sources checked for the initial writing guidance. This is not yet a full literature review. Add the source's supported claim and access date when each source is used in a thesis section.

| Key | Source | Type | Suitable use | Notes |
|---|---|---|---|---|
| Peffers2007DSRM | Peffers, K., Tuunanen, T., Rothenberger, M. A., & Chatterjee, S. (2007). A design science research methodology for information systems research. *Journal of Management Information Systems, 24*(3), 45–77. https://doi.org/10.2753/MIS0742-1222240302 | Peer-reviewed methodology paper | Justify an artifact-centered design/build/demonstration/evaluation research process, if confirmed as appropriate by the supervisor. | DOI and bibliographic details checked. Read the original article before relying on specific methodological claims. |
| NASEM2026OnBeing | National Academies of Sciences, Engineering, and Medicine. (2026). *On Being a Scientist: A Guide to the Responsible and Ethical Conduct of Research* (4th ed.). https://doi.org/10.17226/29488 | Research-integrity guidance | Record keeping, transparency, responsible data cleaning, reproducibility, and proportional conclusions. | Official National Academies material; consult module sections relevant to research records and responsible conduct. |
| EQUATORSTROBE | EQUATOR Network. (n.d.). *STROBE reporting guidelines*. https://equator-network.org/reporting-guidelines/strobe/ | Reporting checklist | Only if a thesis component reports an observational study within STROBE's intended scope. | Not a general software-engineering thesis checklist. Identify the specific study design before use. |
| APAStyle | American Psychological Association. (n.d.). *APA Style*. https://apastyle.apa.org/ | Style guidance | Provisional citation, reference, table, and figure guidance only when no institutional style has been specified. | Not an asserted Silesian University of Technology requirement. |

## Project evidence inventory to expand

- Implementation: `src/thesis_ingest/` — inspect exact current behavior before describing it.
- Orchestration: `dags/`, `src/thesis_ingest/workflows/`.
- Transformation design: `docs/transformations/`.
- Storage and processing design: `docs/gcp-storage.md`, `docs/spark-processing.md`.
- Existing outputs and run evidence: TODO: locate/identify reliable, shareable artifacts; do not include local secrets or patient data.

## Literature review TODOs

- TODO: identify and read primary sources on data-quality dimensions and biomedical signal/image/audio quality assessment.
- TODO: identify and read primary sources on data lakehouse architecture, provenance, and reproducible data pipelines.
- TODO: review official documentation and citation requirements for every included dataset.
- TODO: record DOI/URL, exact claims supported, and access date for each new source.
