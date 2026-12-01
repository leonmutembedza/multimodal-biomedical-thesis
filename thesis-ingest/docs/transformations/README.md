# Modality transformations

The diagrams document the current versioned Bronze → Silver → Gold design. The code implements the v3 transformation path; source bytes in Bronze remain immutable, modality-specific quality checks run before Silver promotion, and Gold targets remain separate from feature matrices.

- [PPG signals](ppg-transformation.svg)
- [Heart and respiratory audio](audio-transformation.svg)
- [Chest X-ray images](chest-xray-transformation.svg)

## Implemented in v3

- **PPG:** preserve missing samples and timestamp gaps, infer VitalDB rates from timestamp deltas, split discontinuous segments, avoid bridging gaps, and create fixed-length window features with quality labels in a separate targets artifact.
- **Audio:** retain channels and source amplitude in Silver, avoid silent downmix/normalization, preserve invalid gaps, and compute per-channel time/frequency features in fixed windows. Murmur, diagnosis, respiratory cycle, crackle, wheeze, and quality labels are written separately from features.
- **Images:** preserve source pixel depth through Silver, apply a deterministic 224×224 model mapping in Gold, write image labels as targets, and transform available source bounding boxes into model coordinates. A bounding box is not a segmentation mask; the code does not fabricate pixel masks from labels or boxes.

Silver outputs are quality-gated before Gold inputs are materialized and registered. Gold is implemented in `thesis_ingest.gold.records`; the active Silver adapter and bridge live in `thesis_ingest.silver`. Processing defaults to v3 so existing v2 catalog rows are not mistaken for outputs of the new transformations. Explicit `--version` remains available for reproducible reruns.

These transformations produce reproducible preprocessing artifacts and candidate features, not clinically validated measurements. Validate feature definitions and labels with domain experts before using them for clinical claims or model evaluation.

VitalDB waveform CSVs can encode the time axis as three values. Silver reconstructs the sample grid from the first two rows and checks the printed end timestamp within its rounding precision. Empty waveform values remain missing. Earlier BUT PPG files can store consecutive samples in one WFDB frame. The adapter linearizes that layout and retains the channels of ordinary multichannel PPG records. [VitalDB data descriptor](https://www.nature.com/articles/s41597-022-01411-5). [BUT PPG release documentation](https://physionet.org/content/butppg/2.0.0/).

BUT PPG quality and reference heart rate are recording-level targets. Ingestion reads them from the checksum-verified annotation CSV. Silver carries the recording values into Gold even when several recordings share a subject. Catalogs populated before this fix need a BUT PPG ingestion replay followed by Silver and Gold under a fresh processing version to regenerate targets.

## Gold split policy

Gold assigns every eligible subject to train, validation, or test using SHA-256 buckets with nominal proportions of 70%, 15%, and 15%. Assignment is stable across processing versions. Observed proportions can differ from these targets. A source split, when available, is retained as provenance in the manifest. Use a separate evaluation protocol if reproducing an official dataset split.

Before local or Spark transformation, Gold checks the full set of completed Silver records for the dataset and version, including existing Gold records and records outside the current batch limit. Missing subject identifiers and missing catalogued primary Bronze fingerprints are record failures. For exact recording matches across partitions, Gold rejects the new conflicting records. When an existing artifact disagrees with the policy, or existing artifacts already cross partitions for the same fingerprint, Gold refuses to extend the release.

The audit normally compares the primary Bronze file within each dataset and version. For packed BUT PPG, the file of digital samples can be identical across recordings because the header carries per-sample calibration. Silver stores a fingerprint of the decoded physical samples and sampling rate, and Gold uses it for this layout. Older Silver versions require a rebuild to acquire this fingerprint. Cross-dataset subject linkage, near duplicates, and duplicates across differently encoded layouts require separate checks.

## Gold artifact contract

The shared Gold worker verifies declared CSV columns, finite numeric features, matching feature and target keys, unique ordered window indices within each table, and agreement with the declared row count. For images it decodes the rendered PNG and compares its dimensions and mode with the model input schema. The inventory records each file's role, dataset-relative path, byte size, and SHA-256 digest. It also records CSV columns and row counts for feature and target tables. Both the JSONL manifest and catalog `feature_schema` carry the inventory.

`verify-gold` rechecks file digests through the configured Gold storage resolver. Artifacts created before the inventory was introduced can be regenerated under a new processing version for verification.

`gold-coverage` reads and rehashes the catalogued target tables. It reports row counts and the number of records with at least one populated value for each target. Zero is a populated value. Optional missing targets stay empty. The repeatable `--require` option fails when a named target is missing from any published target row.

Gold publication verifies the release artifact inventory before updating the catalog and public manifest. BUT PPG also requires populated quality and reference heart-rate targets. The Airflow Gold branch verifies and registers the staged records in one task. Its reconciliation task uses the exact registered run ID and the selected processing version.

Gold resolves each Silver input independently using the configured storage order. The catalog schema and manifest record the logical URI and SHA-256 of every Silver input used. When Silver was produced with the current bridge, the lineage also includes its run ID and the catalogued Bronze files associated with the recording. The older Silver rows can still be read and may contain only a primary Bronze reference.

Ingestion captures the URI, SHA-256, and role of shared metadata files when an adapter attaches their contents to a record. Gold exposes these in `lineage.dataset_metadata_sources`. They include BUT PPG quality and reference heart-rate annotations, CirCor patient labels, VitalDB case and track tables, ICBHI diagnosis and demographics tables, and applicable NIH label, split, and box rows. To populate these references for a previously catalogued record, replay ingestion and rebuild Silver and Gold under a fresh processing version.

Silver and Gold write a run document at `<layer>://<dataset>/runs/<run-id>/provenance.json`. It includes the effective configuration, execution mode, Python and relevant dependency versions on the driver, a digest of the installed pipeline source, and the Git revision when available. Gold catalog entries link both run documents. Silver compares the current parameter hash against published entities before selecting candidates. Use a new processing version after changing the transformation parameters or quality rules.

Gold publishes available PPG event annotations and audio interval annotations as separate CSV artifacts copied from Silver. For audio windows, respiratory event counts are populated only when overlapping respiratory cycles supply the relevant binary labels. An empty field represents an unknown count. A labelled cycle with no event contributes zero. The annotation file retains the source event boundaries for tasks that need interval labels.

CirCor Gold requires the source subject-level murmur and outcome labels on every published target row. The importer accepts the v1.0.3 `Murmur` header and the older `Murmurs` variant. `Unknown` is a valid murmur annotation. These labels repeat across windows from the same subject and describe the subject-level task. Segment-level heart sound labels stay in the interval annotations. Rebuild older releases under a new processing version for the updated target contract. [CirCor v1.0.3 dataset documentation](https://physionet.org/content/circor-heart-sound/1.0.3/)

Audio also publishes a window validity CSV. It enumerates the original window indices and records exclusions caused by invalid source samples. Validation checks that every retained window matches the coordinates in the feature table and that the validity record accounts for every feature row.

PPG publishes a sample mask for every Silver segment supplied to Gold, including segments with no complete window. The CSV covers zero-based Silver row ranges with an exclusive stop, the retained Gold window index where applicable, and a reason for excluded ranges. Reasons distinguish invalid input rows, short fragments before a discontinuity, and short tails. Validation checks contiguous coverage and reconciles retained ranges with the feature window counts. This mask describes Silver rows. Raw samples removed upstream remain represented by Bronze and Silver quality records.

Gold image boxes use the decoded dataset image grid. The acquisition dimensions reported in the NIH label table are separate metadata. Gold records the source size, integer resize dimensions, axis scales, and padding origin, and uses those same values to project boxes into the model image. It counts rejected nonfinite or out-of-bounds boxes and validates the coordinates of the published ones. [NIH ChestX-ray8 dataset paper](https://openaccess.thecvf.com/content_cvpr_2017/papers/Wang_ChestX-ray8_Hospital-Scale_Chest_CVPR_2017_paper.pdf)
