CREATE TABLE IF NOT EXISTS catalog.dataset (
    dataset_id TEXT PRIMARY KEY, name TEXT NOT NULL,
    modality TEXT NOT NULL CHECK (modality IN ('ppg','audio','image')),
    source_url TEXT NOT NULL, source_version TEXT, license TEXT NOT NULL,
    access_tier TEXT NOT NULL CHECK (access_tier IN ('open','registered','credentialed')),
    citation TEXT, notes TEXT
);
CREATE TABLE IF NOT EXISTS catalog.ingest_run (
    ingest_run_id TEXT PRIMARY KEY DEFAULT (lower(hex(randomblob(16)))),
    dataset_id TEXT NOT NULL REFERENCES dataset(dataset_id),
    started_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, finished_at TEXT,
    status TEXT NOT NULL DEFAULT 'running' CHECK(status IN ('running','succeeded','partial','failed')),
    files_expected INTEGER, files_ingested INTEGER NOT NULL DEFAULT 0,
    files_failed INTEGER NOT NULL DEFAULT 0, notes TEXT
);
CREATE TABLE IF NOT EXISTS catalog.ingest_failure (
    failure_pk INTEGER PRIMARY KEY AUTOINCREMENT,
    ingest_run_id TEXT NOT NULL REFERENCES ingest_run(ingest_run_id),
    source_url TEXT, error TEXT NOT NULL, failed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS catalog.subject (
    subject_pk INTEGER PRIMARY KEY AUTOINCREMENT,
    dataset_id TEXT NOT NULL REFERENCES dataset(dataset_id), source_subject_id TEXT NOT NULL,
    attributes TEXT NOT NULL DEFAULT '{}', UNIQUE(dataset_id,source_subject_id)
);
CREATE TABLE IF NOT EXISTS catalog.record (
    record_pk INTEGER PRIMARY KEY AUTOINCREMENT,
    dataset_id TEXT NOT NULL REFERENCES dataset(dataset_id), subject_pk INTEGER REFERENCES subject(subject_pk),
    source_record_id TEXT NOT NULL, modality TEXT NOT NULL CHECK(modality IN ('ppg','audio','image')),
    native_format TEXT NOT NULL, sampling_rate_hz REAL, duration_s REAL, channels TEXT,
    width_px INTEGER, height_px INTEGER, modality_attrs TEXT NOT NULL DEFAULT '{}',
    ingested_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, UNIQUE(dataset_id,source_record_id)
);
CREATE TABLE IF NOT EXISTS catalog.raw_file (
    file_pk INTEGER PRIMARY KEY AUTOINCREMENT,
    record_pk INTEGER NOT NULL REFERENCES record(record_pk) ON DELETE CASCADE,
    ingest_run_id TEXT NOT NULL REFERENCES ingest_run(ingest_run_id), file_role TEXT NOT NULL,
    storage_uri TEXT NOT NULL UNIQUE, size_bytes INTEGER NOT NULL, sha256 TEXT NOT NULL,
    source_url TEXT, source_checksum_verified INTEGER, ingested_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS catalog.idx_record_dataset ON record(dataset_id);
CREATE INDEX IF NOT EXISTS catalog.idx_record_modality ON record(modality);
CREATE INDEX IF NOT EXISTS catalog.idx_record_subject ON record(subject_pk);
CREATE INDEX IF NOT EXISTS catalog.idx_rawfile_record ON raw_file(record_pk);
CREATE INDEX IF NOT EXISTS catalog.idx_rawfile_sha256 ON raw_file(sha256);
CREATE INDEX IF NOT EXISTS catalog.idx_rawfile_run ON raw_file(ingest_run_id);
CREATE VIEW IF NOT EXISTS catalog.v_raw_files AS
SELECT d.dataset_id,d.modality,d.access_tier,r.source_record_id,s.source_subject_id,
       r.native_format,r.sampling_rate_hz,r.duration_s,r.modality_attrs,f.file_role,
       f.storage_uri,f.size_bytes,f.sha256
FROM catalog.raw_file f JOIN catalog.record r ON r.record_pk=f.record_pk
JOIN catalog.dataset d ON d.dataset_id=r.dataset_id
LEFT JOIN catalog.subject s ON s.subject_pk=r.subject_pk;
