-- Metadata catalog for raw files across PPG, audio and image datasets.
-- The database stores pointers and metadata only; raw bytes stay in object storage.
-- Requires PostgreSQL 13+ (gen_random_uuid is built in).

CREATE SCHEMA IF NOT EXISTS catalog;

CREATE TYPE catalog.modality AS ENUM ('ppg', 'audio', 'image');
CREATE TYPE catalog.access_tier AS ENUM ('open', 'registered', 'credentialed');
CREATE TYPE catalog.run_status AS ENUM ('running', 'succeeded', 'partial', 'failed');

-- One row per source dataset (BIDMC, VitalDB, BUT PPG, CirCor, ICBHI, ChestX-ray14, ...).
CREATE TABLE catalog.dataset (
    dataset_id      text PRIMARY KEY,                 -- e.g. 'bidmc', 'circor', 'nih_cxr14'
    name            text NOT NULL,
    modality        catalog.modality NOT NULL,
    source_url      text NOT NULL,
    source_version  text,
    license         text NOT NULL,
    access_tier     catalog.access_tier NOT NULL,
    citation        text,
    notes           text
);

-- One row per execution of an ingestion job for a dataset.
CREATE TABLE catalog.ingest_run (
    ingest_run_id   uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    dataset_id      text NOT NULL REFERENCES catalog.dataset (dataset_id),
    started_at      timestamptz NOT NULL DEFAULT now(),
    finished_at     timestamptz,
    status          catalog.run_status NOT NULL DEFAULT 'running',
    files_expected  integer,
    files_ingested  integer NOT NULL DEFAULT 0,
    files_failed    integer NOT NULL DEFAULT 0,
    notes           text
);

-- Files that failed to ingest, kept so failures are visible and retryable.
CREATE TABLE catalog.ingest_failure (
    failure_pk      bigserial PRIMARY KEY,
    ingest_run_id   uuid NOT NULL REFERENCES catalog.ingest_run (ingest_run_id),
    source_url      text,
    error           text NOT NULL,
    failed_at       timestamptz NOT NULL DEFAULT now()
);

-- Subjects/patients as identified by the source (not linked across datasets).
CREATE TABLE catalog.subject (
    subject_pk         bigserial PRIMARY KEY,
    dataset_id         text NOT NULL REFERENCES catalog.dataset (dataset_id),
    source_subject_id  text NOT NULL,
    attributes         jsonb NOT NULL DEFAULT '{}',   -- age, sex, diagnosis as provided by the source
    UNIQUE (dataset_id, source_subject_id)
);

-- One row per logical recording or image (may own several files).
CREATE TABLE catalog.record (
    record_pk           bigserial PRIMARY KEY,
    dataset_id          text NOT NULL REFERENCES catalog.dataset (dataset_id),
    subject_pk          bigint REFERENCES catalog.subject (subject_pk),
    source_record_id    text NOT NULL,
    modality            catalog.modality NOT NULL,
    native_format       text NOT NULL,                -- 'wfdb', 'wav', 'dicom', 'png', ...
    sampling_rate_hz    double precision,             -- signals and audio, as recorded
    duration_s          double precision,
    channels            text[],
    width_px            integer,                      -- images
    height_px           integer,
    modality_attrs      jsonb NOT NULL DEFAULT '{}',  -- e.g. auscultation location, chest site, view position
    ingested_at         timestamptz NOT NULL DEFAULT now(),
    UNIQUE (dataset_id, source_record_id)
);

-- One row per physical raw file in storage. This is the lookup table for raw files.
CREATE TABLE catalog.raw_file (
    file_pk                   bigserial PRIMARY KEY,
    record_pk                 bigint NOT NULL REFERENCES catalog.record (record_pk) ON DELETE CASCADE,
    ingest_run_id             uuid NOT NULL REFERENCES catalog.ingest_run (ingest_run_id),
    file_role                 text NOT NULL,          -- 'waveform', 'header', 'annotation', 'audio', 'image', 'label'
    storage_uri               text NOT NULL UNIQUE,   -- full path of the file in the bronze layer
    size_bytes                bigint NOT NULL,
    sha256                    char(64) NOT NULL,
    source_url                text,
    source_checksum_verified  boolean,                -- NULL when the source publishes no checksum
    ingested_at               timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX idx_record_dataset   ON catalog.record (dataset_id);
CREATE INDEX idx_record_modality  ON catalog.record (modality);
CREATE INDEX idx_record_subject   ON catalog.record (subject_pk);
CREATE INDEX idx_record_attrs     ON catalog.record USING gin (modality_attrs);
CREATE INDEX idx_rawfile_record   ON catalog.raw_file (record_pk);
CREATE INDEX idx_rawfile_sha256   ON catalog.raw_file (sha256);
CREATE INDEX idx_rawfile_run      ON catalog.raw_file (ingest_run_id);

-- Convenience view for lookups: one row per raw file with its dataset and record context.
CREATE VIEW catalog.v_raw_files AS
SELECT
    d.dataset_id,
    d.modality,
    d.access_tier,
    r.source_record_id,
    s.source_subject_id,
    r.native_format,
    r.sampling_rate_hz,
    r.duration_s,
    r.modality_attrs,
    f.file_role,
    f.storage_uri,
    f.size_bytes,
    f.sha256
FROM catalog.raw_file f
JOIN catalog.record r  ON r.record_pk = f.record_pk
JOIN catalog.dataset d ON d.dataset_id = r.dataset_id
LEFT JOIN catalog.subject s ON s.subject_pk = r.subject_pk;

-- Example lookups ----------------------------------------------------------

-- All raw files for one dataset:
--   SELECT storage_uri, file_role FROM catalog.v_raw_files WHERE dataset_id = 'circor';

-- Audio recordings sampled at 4 kHz or below:
--   SELECT dataset_id, source_record_id, storage_uri
--   FROM catalog.v_raw_files
--   WHERE modality = 'audio' AND sampling_rate_hz <= 4000 AND file_role = 'audio';

-- Reconciliation: files ingested per run versus expected:
--   SELECT dataset_id, files_expected, files_ingested, files_failed, status
--   FROM catalog.ingest_run ORDER BY started_at DESC;