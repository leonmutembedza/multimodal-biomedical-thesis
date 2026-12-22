# Thesis source ledger

Sources checked for the initial writing guidance. This is not yet a full literature review. Add the source's supported claim and access date when each source is used in a thesis section.

| Key | Source | Type | Suitable use | Notes |
|---|---|---|---|---|
| Peffers2007DSRM | Peffers, K., Tuunanen, T., Rothenberger, M. A., & Chatterjee, S. (2007). A design science research methodology for information systems research. *Journal of Management Information Systems, 24*(3), 45–77. https://doi.org/10.2753/MIS0742-1222240302 | Peer-reviewed methodology paper | Justify an artifact-centered design/build/demonstration/evaluation research process, if confirmed as appropriate by the supervisor. | DOI and bibliographic details checked. Read the original article before relying on specific methodological claims. |
| NASEM2026OnBeing | National Academies of Sciences, Engineering, and Medicine. (2026). *On Being a Scientist: A Guide to the Responsible and Ethical Conduct of Research* (4th ed.). https://doi.org/10.17226/29488 | Research-integrity guidance | Record keeping, transparency, responsible data cleaning, reproducibility, and proportional conclusions. | Official National Academies material; consult module sections relevant to research records and responsible conduct. |
| EQUATORSTROBE | EQUATOR Network. (n.d.). *STROBE reporting guidelines*. https://equator-network.org/reporting-guidelines/strobe/ | Reporting checklist | Only if a thesis component reports an observational study within STROBE's intended scope. | Not a general software-engineering thesis checklist. Identify the specific study design before use. |
| APAStyle | American Psychological Association. (n.d.). *APA Style*. https://apastyle.apa.org/ | Style guidance | Provisional citation, reference, table, and figure guidance only when no institutional style has been specified. | Not an asserted Silesian University of Technology requirement. |

## Verified sources for related work

Read on 2026-12-01; repository evidence was rechecked on 2026-12-15. The locators identify where the claims used in the draft are supported.

| Key | Full citation | Type and locator | Supported claim and limitation |
|---|---|---|---|
| Kahn2016Harmonized | Kahn, M. G., Callahan, T. J., Barnard, J., Bauck, A. E., Brown, J., Davidson, B. N., Estiri, H., Goerg, C., Holve, E., Johnson, S. G., Liaw, S.-T., Hamilton-Lopez, M., Meeker, D., Ong, T. C., Ryan, P., Shang, N., Weiskopf, N. G., Weng, C., Zozus, M. N., & Schilling, L. (2016). A harmonized data quality assessment terminology and framework for the secondary use of electronic health record data. *eGEMs, 4*(1), 1244. [DOI](https://doi.org/10.13063/2327-9214.1244) | Peer-reviewed consensus framework, [full text and Table 1](https://pmc.ncbi.nlm.nih.gov/articles/PMC5051581/) | Conformance, completeness, and plausibility can be assessed with internal verification or external validation. The framework was developed primarily for intrinsic attributes of EHR data. |
| Kahn2015Transparent | Kahn, M. G., Brown, J. S., Chun, A. T., Davidson, B. N., Meeker, D., Ryan, P. B., Schilling, L. M., Weiskopf, N. G., Williams, A. E., & Zozus, M. N. (2015). Transparent reporting of data quality in distributed data networks. *eGEMs, 3*(1), 1052. [DOI](https://doi.org/10.13063/2327-9214.1052) | Peer-reviewed reporting recommendations, [Results and Table 1](https://pmc.ncbi.nlm.nih.gov/articles/PMC4434997/) | Document transformations, test their handling of missing and extreme values, and characterize data relative to the intended analysis. The primary context is observational clinical and administrative data. |
| Armbrust2021Lakehouse | Armbrust, M., Ghodsi, A., Xin, R., & Zaharia, M. (2021). Lakehouse: A new generation of open platforms that unify data warehousing and advanced analytics. *Proceedings of the 11th Annual Conference on Innovative Data Systems Research*. [Proceedings PDF](https://www.vldb.org/cidrdb/papers/2021/cidr2021_paper17.pdf) | Conference paper, Sections 2–3 | Directly accessible open file formats and transactional metadata are part of the described architecture. The paper's system benchmark concerns the authors' platform and workload. |
| W3C2013PROV | Moreau, L., & Missier, P. (Eds.). (2013, April 30). *PROV-DM: The PROV data model*. World Wide Web Consortium. [Recommendation](https://www.w3.org/TR/2013/REC-prov-dm-20130430/) | W3C Recommendation, Sections 2 and 5 | Entities, activities, and derivation relationships provide a conceptual vocabulary. A vocabulary mapping alone leaves format conformance and exchange untested. |
| Yagis2021Leakage | Yagis, E., Atnafu, S. W., García Seco de Herrera, A., Marzi, C., Scheda, R., Giannelli, M., Tessa, C., Citi, L., & Diciotti, S. (2021). Effect of data leakage in brain MRI classification using 2D convolutional neural networks. *Scientific Reports, 11*, 22544. [DOI](https://doi.org/10.1038/s41598-021-01681-w) | Peer-reviewed experiment, [Table 4 and Discussion](https://pmc.ncbi.nlm.nih.gov/articles/PMC8604922/) | Splitting slices can leak subject information and inflate performance. The magnitude observed applies to the reported MRI experiments. |

## Project evidence inventory

The current repository revision is `778ff67`, rechecked on 2026-12-21. This revision identifies the implementation snapshot used for the current draft; it does not replace run identifiers or result manifests.

- Implementation: `src/thesis_ingest/` — inspect exact current behavior before describing it.
- Orchestration: `dags/`, `src/thesis_ingest/workflows/`.
- Transformation design: `docs/transformations/`.
- Storage and processing design: `docs/gcp-storage.md`, `docs/spark-processing.md`.
- Existing outputs and run evidence: TODO: locate/identify reliable, shareable artifacts; do not include local secrets or patient data.
- Thesis formatting artifacts: `thesis/FinalProject-PU12(EN)-v20231221/`, `thesis/live.main.tex`, and `thesis/Z3-PU12 _THESIS FORMATTING GUIDELINES.docx`, discovered locally on 2026-12-21. These support template reconciliation and layout decisions only. TODO: verify authority, currency, and applicability with the programme/supervisor before treating any formatting rule as mandatory.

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

## Sources for the PU12 LaTeX draft

Accessed 2026-12-21. The eight keys used in the draft resolve to [the BibTeX file](FinalProject-PU12%28EN%29-v20231221/Bibliography.bib). The sources below document the data and their definitions. All local counts and checks come from project records.

| Key | Full citation and original source | Type and supported claim |
|---|---|---|
| Nemcova2024 | Nemcova, A., Smisek, R., Vargova, E., Maršánová, L., Vitek, M., Smital, L., Filipenska, M., Sikorova, P., & Gálík, P. (2024). *Brno University of Technology Smartphone PPG Database (BUT PPG)* (version 2.0.0). PhysioNet. [DOI](https://doi.org/10.13026/tn53-8153) | [Release documentation](https://physionet.org/content/butppg/2.0.0/), Methods, Data Description and Access. Recording-level binary quality and reference heart rate in `quality-hr-ann.csv`. Open access under Creative Commons Attribution 4.0 International. |
| Nemcova2021 | Nemcova, A., Vargova, E., Smisek, R., Marsanova, L., Smital, L., & Vitek, M. (2021). Brno University of Technology Smartphone PPG Database (BUT PPG): Annotated dataset for PPG quality assessment and heart rate estimation. *BioMed Research International, 2021*, 3453007. [DOI](https://doi.org/10.1155/2021/3453007) | [Original paper](https://pmc.ncbi.nlm.nih.gov/articles/PMC8440059/pdf/), annotation method and reference heart rate. Use the versioned release record for the current files. |
| Oliveira2022Data | Oliveira, J., Renna, F., Costa, P., Nogueira, M., Oliveira, A. C., Elola, A., Ferreira, C., Jorge, A., Bahrami Rad, A., Reyna, M., Sameni, R., Clifford, G., & Coimbra, M. (2022). *The CirCor DigiScope Phonocardiogram Dataset* (version 1.0.3). PhysioNet. [DOI](https://doi.org/10.13026/tshs-mw03) | [Release documentation](https://physionet.org/content/circor-heart-sound/1.0.3/), subject data dictionary and Access. Subject-level murmur and outcome fields, several recordings per subject. Open access under Open Data Commons Attribution License v1.0. |
| Oliveira2022Paper | Oliveira, J., Renna, F., Costa, P. D., Nogueira, M., Oliveira, C., Ferreira, C., Jorge, A., Mattos, S., Hatem, T., Tavares, T., Elola, A., Bahrami Rad, A., Sameni, R., Clifford, G. D., & Coimbra, M. T. (2022). The CirCor DigiScope dataset: From murmur detection to murmur classification. *IEEE Journal of Biomedical and Health Informatics, 26*(6), 2524–2535. [DOI](https://doi.org/10.1109/JBHI.2021.3137048) | [Original paper](https://pmc.ncbi.nlm.nih.gov/articles/PMC9253493/pdf/), recording sites and annotation context. Its collection size is distinct from the evaluation subset. |
| Pollard2026 | Pollard, T., Moody, B. E., Lehman, L., Gow, B., Fernandes, C., Xie, C., Johnson, A., Mark, R. G., & Heldt, T. (2026). PhysioNet as a global platform for biomedical research. *Nature Health, 1*(8), 792–795. [DOI](https://doi.org/10.1038/s44360-026-00096-z) | [Platform paper](https://pmc.ncbi.nlm.nih.gov/articles/PMC13641116/), opening section and platform history. Documents hosting and dissemination of biomedical resources. |

The full entries for Kahn2016Harmonized, W3C2013PROV and Armbrust2021Lakehouse are above. On 2026-12-21 the draft used the Kahn framework's three categories, the W3C definition of derivation in sections 2 and 5, and the lakehouse paper's abstract and metadata discussion. These motivate design choices. None measures this project's performance.

### Local and formatting sources checked on 2026-12-21

- Silesian University of Technology. [Z3-PU12 thesis formatting guidelines](Z3-PU12%20_THESIS%20FORMATTING%20GUIDELINES.docx). Supplied English guidelines for electronic margins, text, chapters, bilingual front matter and references. The accompanying [original PU12 files](PU12-original.zip) provided the logo and document structure. Confirm any additional faculty or supervisor requirements.
- The Barlow Project Authors. *Barlow*, version 1.408. [Font files and SIL Open Font License 1.1](https://github.com/google/fonts/tree/main/ofl/barlow). Bundled for compilation from a fresh checkout. The licence is retained in the Fonts folder.
- Project repository, revision `778ff6732228c1377dd47405f4979ace9b39b75f`, and the separately identified working-tree extension. [Evidence map](evidence-map.md), [historical run log](ml-readiness-evidence.md) and [fixture outcomes](evidence/2026-12-21-fixtures.xml). The appendix lists relevant implementation paths and runs. Historical cohort identities, raw run outputs and independent repeatability remain to be verified.
