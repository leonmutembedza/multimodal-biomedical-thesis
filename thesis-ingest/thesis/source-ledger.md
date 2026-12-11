# Thesis source ledger

Sources checked for the initial writing guidance. This is not yet a full literature review. Add the source's supported claim and access date when each source is used in a thesis section.

| Key | Source | Type | Suitable use | Notes |
|---|---|---|---|---|
| Peffers2007DSRM | Peffers, K., Tuunanen, T., Rothenberger, M. A., & Chatterjee, S. (2007). A design science research methodology for information systems research. *Journal of Management Information Systems, 24*(3), 45–77. https://doi.org/10.2753/MIS0742-1222240302 | Peer-reviewed methodology paper | Justify an artifact-centered design/build/demonstration/evaluation research process, if confirmed as appropriate by the supervisor. | DOI and bibliographic details checked. Read the original article before relying on specific methodological claims. |
| NASEM2026OnBeing | National Academies of Sciences, Engineering, and Medicine. (2026). *On Being a Scientist: A Guide to the Responsible and Ethical Conduct of Research* (4th ed.). https://doi.org/10.17226/29488 | Research-integrity guidance | Record keeping, transparency, responsible data cleaning, reproducibility, and proportional conclusions. | Official National Academies material; consult module sections relevant to research records and responsible conduct. |
| EQUATORSTROBE | EQUATOR Network. (n.d.). *STROBE reporting guidelines*. https://equator-network.org/reporting-guidelines/strobe/ | Reporting checklist | Only if a thesis component reports an observational study within STROBE's intended scope. | Not a general software-engineering thesis checklist. Identify the specific study design before use. |
| APAStyle | American Psychological Association. (n.d.). *APA Style*. https://apastyle.apa.org/ | Style guidance | Provisional citation, reference, table, and figure guidance only when no institutional style has been specified. | Not an asserted Silesian University of Technology requirement. |

## Verified sources for related work

Read on 2026-12-01; repository evidence was rechecked on 2026-12-03. The locators identify where the claims used in the draft are supported.

| Key | Full citation | Type and locator | Supported claim and limitation |
|---|---|---|---|
| Kahn2016Harmonized | Kahn, M. G., Callahan, T. J., Barnard, J., Bauck, A. E., Brown, J., Davidson, B. N., Estiri, H., Goerg, C., Holve, E., Johnson, S. G., Liaw, S.-T., Hamilton-Lopez, M., Meeker, D., Ong, T. C., Ryan, P., Shang, N., Weiskopf, N. G., Weng, C., Zozus, M. N., & Schilling, L. (2016). A harmonized data quality assessment terminology and framework for the secondary use of electronic health record data. *eGEMs, 4*(1), 1244. [DOI](https://doi.org/10.13063/2327-9214.1244) | Peer-reviewed consensus framework, [full text and Table 1](https://pmc.ncbi.nlm.nih.gov/articles/PMC5051581/) | Conformance, completeness, and plausibility can be assessed with internal verification or external validation. The framework was developed primarily for intrinsic attributes of EHR data. |
| Kahn2015Transparent | Kahn, M. G., Brown, J. S., Chun, A. T., Davidson, B. N., Meeker, D., Ryan, P. B., Schilling, L. M., Weiskopf, N. G., Williams, A. E., & Zozus, M. N. (2015). Transparent reporting of data quality in distributed data networks. *eGEMs, 3*(1), 1052. [DOI](https://doi.org/10.13063/2327-9214.1052) | Peer-reviewed reporting recommendations, [Results and Table 1](https://pmc.ncbi.nlm.nih.gov/articles/PMC4434997/) | Document transformations, test their handling of missing and extreme values, and characterize data relative to the intended analysis. The primary context is observational clinical and administrative data. |
| Armbrust2021Lakehouse | Armbrust, M., Ghodsi, A., Xin, R., & Zaharia, M. (2021). Lakehouse: A new generation of open platforms that unify data warehousing and advanced analytics. *Proceedings of the 11th Annual Conference on Innovative Data Systems Research*. [Proceedings PDF](https://www.vldb.org/cidrdb/papers/2021/cidr2021_paper17.pdf) | Conference paper, Sections 2–3 | Directly accessible open file formats and transactional metadata are part of the described architecture. The paper's system benchmark concerns the authors' platform and workload. |
| W3C2013PROV | Moreau, L., & Missier, P. (Eds.). (2013, April 30). *PROV-DM: The PROV data model*. World Wide Web Consortium. [Recommendation](https://www.w3.org/TR/2013/REC-prov-dm-20130430/) | W3C Recommendation, Sections 2 and 5 | Entities, activities, and derivation relationships provide a conceptual vocabulary. A vocabulary mapping alone leaves format conformance and exchange untested. |
| Yagis2021Leakage | Yagis, E., Atnafu, S. W., García Seco de Herrera, A., Marzi, C., Scheda, R., Giannelli, M., Tessa, C., Citi, L., & Diciotti, S. (2021). Effect of data leakage in brain MRI classification using 2D convolutional neural networks. *Scientific Reports, 11*, 22544. [DOI](https://doi.org/10.1038/s41598-021-01681-w) | Peer-reviewed experiment, [Table 4 and Discussion](https://pmc.ncbi.nlm.nih.gov/articles/PMC8604922/) | Splitting slices can leak subject information and inflate performance. The magnitude observed applies to the reported MRI experiments. |

## Project evidence inventory

The current repository revision is `468e920`, rechecked on 2026-12-11. This revision identifies the implementation snapshot used for the current draft; it does not replace run identifiers or result manifests.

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

## Draft citation coverage audit

The current `thesis/draft.md` cites the seven sources below. Each has a matching ledger entry or full entry in the draft reference list; this is a completeness check, not a judgment that the literature review is sufficient.

| Draft citation | Ledger status | Next check |
|---|---|---|
| Kahn et al. (2015) | Ledger entry present | Confirm the final text does not generalize its distributed clinical-data context beyond the evidence |
| Kahn et al. (2016) | Ledger entry present | Map each adopted quality dimension to the project's actual rule and denominator |
| Armbrust et al. (2021) | Ledger entry present | Use the paper for architecture motivation, not as evidence for this project's performance |
| Moreau and Missier (2013) | Ledger entry present | Explain which provenance concepts are implemented and which are only conceptual mappings |
| Yagis et al. (2021) | Ledger entry present | Keep the leakage finding tied to the reported MRI experiment and justify its relevance to subject splits |
| National Academies (2026) | Guidance entry present | Confirm the exact module locator used for record keeping and transparent data handling |
| Peffers et al. (2007) | Guidance entry present | Confirm the design-science framing with the supervisor before presenting it as the thesis method |

TODO: add dataset-specific primary citations and modality-method sources before the related-work chapter is considered complete.
