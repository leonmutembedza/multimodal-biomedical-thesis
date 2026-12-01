# ML readiness validation record

## Acceptance checks

| Layer or modality | Evidence required |
|---|---|
| Bronze | Dataset version and access terms, manifest reconciliation, source checksum coverage, saved-file SHA-256 verification, and unchanged file counts on replay |
| Silver | Reconciled inputs and outputs, rule-level outcomes, reasons for warnings and quarantines, and lineage from each accepted entity to the source |
| PPG Gold | Fixed-size windows within continuous valid segments, sampled time coordinates, feature schema, separate quality and reference targets, and explicit coverage of discarded segments |
| Audio Gold | Channels and source annotations retained, clipping and silence assessed, excluded invalid intervals accounted for, and features joinable to separate targets |
| Image Gold | Decodable images, known pixel depth and orientation policy, reproducible geometry, and separate labels, boxes, and source masks when available |
| Gold release | Unique record and window identifiers, subject isolation, duplicate audit, reconciled denominators, artifact existence and schema verification, and repeat-run comparison |

## Local smoke runs

Processing version `ml-audit-v2` used existing local Bronze files, a copy of the SQLite catalog, and isolated Silver and Gold directories. Each row describes the selected records only. Input ingestion, source checksum verification, timing, and full dataset coverage require separate measurements.

| Dataset | Silver records selected | Silver entities accepted | Gold records generated | Gold catalog run ID |
|---|---:|---:|---:|---|
| BIDMC | 2 | 2 | 2 | `13744776dea3183ee7ad05f13f745f65` |
| BUT PPG | 2 | 2 | 2 | `01e61854a814733d51eea39039ae8d32` |
| VitalDB | 1 | 1 | 1 | `56f18c1665bec8607d10e1d9bbfe400d` |
| CirCor | 2 | 2 | 2 | `2bf3178f171ba59f6410e11201e1d3ca` |
| NIH ChestX-ray14 | 2 | 2 | 2 | `b82638fd31fd082258eb1a05897fab0f` |

For these nine records, a follow-up check found no split conflicts, no remaining Gold candidates at the same version, and both feature and target files at the paths recorded in each manifest. The manifests reported 96 BIDMC windows, 2 BUT PPG windows, 1,154 VitalDB windows, 9 CirCor windows, and 2 NIH image outputs.

Two regenerations from the same promoted Silver inputs into separate temporary roots yielded identical inventories, including file digests, and identical split assignments for all nine records. This exercise covered the local Gold transform. Reproducibility across independent Bronze and Silver runs and across execution environments remains open.

A separate test copied the SQLite catalog and relabelled the Silver references in that copy for an isolated Gold release, `ml-contract-check`. Gold registered all nine records through the normal service. The `verify-gold` command passed all five dataset checks and returned exit code 1 after a BIDMC target table was modified. This exercise verified catalogue persistence and file integrity checking for that sample.

The read-only split audit rejected the existing BIDMC, BUT PPG, and CirCor legacy Gold releases present in the local catalog. Their split policy and primary Bronze references require reconciliation before those releases can be extended with the current policy.

ICBHI had zero eligible records in the copied catalog. A zero-input run provides no evidence of audio artifact generation for that source. The Docker status probe could not access the daemon socket in this session. Airflow, Spark, GCS, full-dataset runs, and recovery measurements remain open.

## Broad local validation

The read-only Bronze inventory below excludes dataset-level metadata files. Published checksum coverage is distinct from rehashing against local catalog hashes. The local NIH data represent the ingested subset, and the VitalDB catalog contains one track. ICBHI audio was absent from the local Bronze folder.

| Dataset | Catalogued records | Distinct source subjects | Record files | Files verified against a published checksum at ingestion |
|---|---:|---:|---:|---:|
| BIDMC | 53 | 53 | 477 | 477 |
| BUT PPG | 3,888 | 50 | 27,120 | 27,120 |
| CirCor | 4,105 | 942 | 10,388 | 10,388 |
| ICBHI | 0 | 0 | 0 | 0 |
| NIH ChestX-ray14 | 4,999 | 1,335 | 4,999 | 0 |
| VitalDB | 1 | 1 | 1 | 0 |

Baseline `ml-full-audit-v1` used an isolated copy of the local SQLite catalog. BIDMC Bronze rehashing passed for all 484 catalogued files, including metadata. Silver accepted all 53 recordings in 10.16 seconds, and Gold registered all 53 in 9.83 seconds. Gold run ID was `bedc20ac78d4b8d46c3df5060df39b40`. BUT PPG Bronze rehashing passed for all 27,126 catalogued files, including metadata. Timings are observations from one local run.

A catalog-backed recheck verified all 53 BIDMC Gold records. The initial SQLite Silver replay selected 53 records despite 53 saved entities because the catalog returned integer IDs and candidate selection expected strings. After normalizing the representation, the same dry run selected zero records. A separate single-record BIDMC run verified that Gold linked one hashed Silver input, its Silver run ID, and nine Bronze file references.

The initial broad BUT PPG Silver run accepted 3,888 recordings and wrote 11,568 entities in 130.44 seconds. Its Gold audit flagged 48 packed waveforms because their digital sample files were byte-identical across subjects. Direct WFDB decoding of the 48 local records found one distinct `.dat` digest and 48 distinct physical sample arrays. The packed layout uses calibration information in the header to decode the digital samples. The revised audit fingerprints the decoded waveform and its sampling rate. The initial Bronze checksum and Silver counts remain valid observations. Gold results for the revised policy require a fresh release run.

A targeted rerun of all 48 packed recordings under `ml-packed-48` accepted all 48 in Silver, found no split conflicts, published all 48 in Gold, and verified every Gold record against its catalogued digests. The Silver and Gold run IDs were `be710f1800696fb132dc8ce1e9795878` and `c23d5162473d0920df33516296e7d1dd`. This was a targeted check of the packed layout.

An isolated run under `ml-annotation-audit` processed two BIDMC and two CirCor recordings through Silver and Gold. All four passed catalog-backed Gold verification. Each record included a separate annotation CSV with at least one row and a SHA-256 digest matching its corresponding Silver annotation. The Gold run IDs were `d1c1adf17ba6ab44edff068f62c60689` and `3b69d04fe9c725f7e6f53511e994207f`. A synthetic respiratory fixture verified that an explicit negative produces zero while missing labels leave the count blank. No ICBHI release was available for that check.

The full revised BUT PPG run under `ml-packed-audit-v1` accepted all 3,888 recordings into 11,568 Silver entities with no quarantines. Its split audit covered 3,888 records, including 48 with decoded waveform fingerprints, and found zero conflicts. The Silver run ID was `b77fe4c30ac8120299ed1789f861ea64`. Gold publication and checksum verification are separate steps.

An additional CirCor run, `ml-window-audit`, verified two Gold records whose validity tables covered three and six windows respectively. Gold run ID was `a98ddd0bd3102f572a4965ad7ee514b5`. The synthetic fixture covered the exclusion branch by placing an invalid interval inside the middle of three windows.

The PPG sample mask was exercised with four actual BUT PPG Silver records under `ml-signal-mask-audit`. The two packed records each accounted for 1,250 Silver rows in one mask. The two multichannel records each accounted for 3,750 Silver rows across three masks. All output inventories passed integrity verification. A separate fixture verified the accounting of an invalid row, a short fragment, a retained window, and a short tail, and rejected a manually corrupted range.

Gold publication for `ml-packed-audit-v1` registered 3,888 recordings and 11,568 windows in 157.14 seconds. All 3,888 passed Gold checksum verification. The train, validation, and test partitions had 32, 11, and 7 subjects and 2,492, 772, and 624 recordings, respectively. A same-version Silver dry run selected zero records. Gold run ID was `3ad89dd4290dcd7aa9c1f21d57538857`. A target coverage audit found zero populated quality or heart-rate targets in this release, so it only supports feature, integrity, and split claims.

The corrected importer parsed 3,888 quality labels and 3,888 reference heart rates from the local source CSV. A four-record isolated ingestion replay, including 26 source files and dataset metadata, recovered the expected target pairs after Silver and Gold. All four records shared one subject, and the targets remained distinct where their source annotations differed. The Gold inventory verified all four records. The ingest, Silver, and Gold run IDs were `0f56d734b7ab1d885c3c9205dbf16dfe`, `c2ff7911226238ea7b933162a912269f`, and `6432a14d25035c2451ae6d01e3e5305f`. Full post-fix target coverage requires a new release run.

The full corrected BUT PPG ingestion replay succeeded with 27,126 of 27,126 files and zero recorded failures in 33.58 seconds. The ingest run ID was `1cbe224e4eeb501b63c9c64459ce1364`. Gold coverage for this rebuilt catalog is assessed separately.

For the local NIH subset, an isolated Bronze rehash verified all 4,999 catalogued images in 27.35 seconds. The local release had no box CSV. The model-coordinate check used a synthetic non-square image with deliberately different acquisition dimensions and odd padding, and compared the projected box against the actual nonzero pixel region of the output. A second fixture corrupted a projected coordinate and verified that the Gold contract rejected it. This establishes behavior for the tested geometry cases.

The `ml-metadata-lineage` checks invoked the functions used by the Airflow prepare and ingest tasks with separate source instances and isolated storage. Two BUT PPG and two NIH records were then processed through Silver and Gold. Their Gold catalog entries carried SHA-256 references to the original BUT PPG target CSV and NIH image-label CSV, respectively. NIH initially failed to register its label file because metadata enrichment tried to decode it as PNG. After the fix, the metadata file was registered and its catalogued digest matched the Gold reference. The Gold run IDs were `60e77bc8597080ef1470b60ac69a1f60` and `2b9ec82175bdcca2329818d606390e48`. These checks exercised the task handlers directly. Airflow scheduler execution remains to be verified.

The `ml-repro-audit` BIDMC run verified that a Gold catalog record resolves both its Gold and Silver provenance documents and that the documents contain the matching run IDs, version, runtime dependencies, and package source fingerprint. The Silver and Gold run IDs were `4fe40b23e98f82354a7b3a34e6c3736f` and `b4bc07fb26acd57e0eb1a072b08ba1b4`. Gold used the deferred registration path with SQLite. Changing the target PPG sampling rate under the same populated Silver version was rejected. This was a local driver check.

The corrected full BUT PPG run under `ml-labelled-full-v1` accepted all 3,888 recordings into 11,568 Silver entities with zero quarantines. The Silver run ID was `eb8cf375b31bd8725b5b88722d45b387`. A read-only catalog query found all 3,888 quality labels and reference heart rates in both Bronze record metadata and the Silver recording bridge. Gold file-level verification is a separate check.

The `gold-coverage` command rehashed the 11,568 target files from the earlier `ml-packed-audit-v1` release and confirmed that neither required target had a populated row. The release failed the required-target check despite passing the artifact integrity check. A regression fixture distinguishes a populated binary zero from an empty field and rejects an out-of-domain label.

A separate `ml-coverage-check` release generated four Gold records from the corrected Silver catalog in an isolated copy. The command passed both required-target checks with four of four records and four of four target rows populated for each target. Gold run ID was `fa1ba9f09d134eb0a49cdc401649ff4c`.

The full corrected BUT PPG Gold run `c76a0ede45173c4c345376cfb09d24b4` registered all 3,888 recordings under `ml-labelled-full-v1` in 325.2 seconds with zero recorded failures. Every one of the 11,568 target rows matched both values in the source annotation CSV for its recording, and all 3,888 registered records passed `verify-gold`. This was a local run against previously downloaded source files in isolated storage.

The BIDMC deferred-publication check corrupted a staged target file and verified that registration failed before creating catalog records or publishing the release manifest. Restoring the original bytes allowed the same registration to succeed. The reconciliation handler returned that run, `e640b94413aad47ea9fe4737b327c4b4`, even after a newer no-op run existed.

An Airflow 3.0.4 test using container SQLite 3.40.1 initially failed in Silver discovery because the query used `left(...)`, parsed as a keyword in that build. The same task handler, rerun against the isolated catalog in the same container after switching the filter to `substr(...)`, found all 53 BIDMC records. The dashboard overview and record browser queries and the Bronze reconciliation handler also completed on that SQLite build. This verifies recovery of those queries. Completion of the full task graph is tracked separately.

An isolated CirCor Bronze rehash returned no mismatches in 22.12 seconds, including catalogued dataset files. The check compares the local files with the catalog digests.

The fresh offline Airflow test completed the BIDMC Silver DAG at version `ml-airflow-local` with state `success` (DAG run `manual__2026-12-01T12:22:49.212996+00:00`). This exercised Airflow's `dags test` execution path with the mounted source and an isolated SQLite catalog.

The matching BIDMC Gold DAG completed with state `success` (DAG run `manual__2026-12-01T12:24:32.704826+00:00`), and the CLI rehashed and verified all 53 registered Gold records in the same container. The test exercised the two DAGs and their task dependencies in Airflow's local test runner. Long-running scheduler and API-trigger behavior still require deployment verification.

CirCor baseline `ml-circor-broad` accepted all 128 selected recordings in Silver with zero quarantines and 94 warning findings across 1,280 rule evaluations. Gold published 128 records and 636 target rows; all 128 passed artifact verification. The target audit found no populated murmur labels because the local v1.0.3 CSV uses the singular `Murmur` header. The official data dictionary also defines `Outcome` as a separate subject-level label. The Gold contract now imports both fields and requires them for CirCor publication. [CirCor v1.0.3 dataset documentation](https://physionet.org/content/circor-heart-sound/1.0.3/)

The corrected CirCor run `ml-circor-targets` promoted 128 of 128 selected recordings. Gold registered and verified all 128 records, and exact comparison against the source found both labels present and matching in 636 of 636 target rows. The Silver and Gold run IDs were `72f28d8d8532e4a4dc7e4a63b4686c82` and `033a7c7f6aa2c1a76b99724ad2184755`. This was a subset of the 4,105 catalogued recordings.

NIH Silver run `8ccc1e36822ebbf1d4ff4145957f9355` under `ml-nih-geometry-audit` promoted all 4,999 locally available images with zero quarantines in 1,742.11 seconds. The candidate split check covered all 4,999 records and found zero conflicts under the configured policy. Gold publication and its catalog-backed integrity check are separate acceptance steps.
