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
