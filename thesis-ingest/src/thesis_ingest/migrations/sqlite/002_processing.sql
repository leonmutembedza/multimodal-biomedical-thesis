CREATE TABLE IF NOT EXISTS catalog.processing_run (
    processing_run_id TEXT PRIMARY KEY DEFAULT (lower(hex(randomblob(16)))),
    dataset_id TEXT NOT NULL REFERENCES dataset(dataset_id),
    layer TEXT NOT NULL CHECK(layer IN ('silver','gold')),
    source_ingest_run_id TEXT REFERENCES ingest_run(ingest_run_id),
    processing_version TEXT NOT NULL, started_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    finished_at TEXT, status TEXT NOT NULL DEFAULT 'running' CHECK(status IN ('running','succeeded','partial','failed')),
    records_expected INTEGER NOT NULL DEFAULT 0, records_processed INTEGER NOT NULL DEFAULT 0,
    records_failed INTEGER NOT NULL DEFAULT 0, notes TEXT
);
CREATE TABLE IF NOT EXISTS catalog.silver_record (
    silver_pk INTEGER PRIMARY KEY AUTOINCREMENT,
    processing_run_id TEXT NOT NULL REFERENCES processing_run(processing_run_id),
    dataset_id TEXT NOT NULL REFERENCES dataset(dataset_id), source_record_id TEXT NOT NULL,
    subject_pk INTEGER REFERENCES subject(subject_pk), bronze_uri TEXT NOT NULL, silver_uri TEXT NOT NULL,
    processing_version TEXT NOT NULL, status TEXT NOT NULL CHECK(status IN ('complete','failed')),
    quality_flags TEXT NOT NULL DEFAULT '{}', metadata TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(dataset_id,source_record_id,processing_version)
);
CREATE TABLE IF NOT EXISTS catalog.gold_artifact (
    gold_pk INTEGER PRIMARY KEY AUTOINCREMENT,
    processing_run_id TEXT NOT NULL REFERENCES processing_run(processing_run_id),
    dataset_id TEXT NOT NULL REFERENCES dataset(dataset_id), source_record_id TEXT NOT NULL,
    silver_uri TEXT NOT NULL, gold_uri TEXT NOT NULL, feature_version TEXT NOT NULL,
    split TEXT CHECK(split IN ('train','validation','test')),
    labels TEXT NOT NULL DEFAULT '{}', feature_schema TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(dataset_id,source_record_id,feature_version)
);
CREATE TABLE IF NOT EXISTS catalog.dataset_split (
    dataset_id TEXT NOT NULL REFERENCES dataset(dataset_id), source_subject_id TEXT NOT NULL,
    split TEXT NOT NULL CHECK(split IN ('train','validation','test')), split_version TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY(dataset_id,source_subject_id,split_version)
);
CREATE TABLE IF NOT EXISTS catalog.quality_metric (
    metric_pk INTEGER PRIMARY KEY AUTOINCREMENT,
    dataset_id TEXT NOT NULL REFERENCES dataset(dataset_id), source_record_id TEXT,
    layer TEXT NOT NULL CHECK(layer IN ('silver','gold')), metric_name TEXT NOT NULL,
    metric_value REAL, metric_status TEXT, details TEXT NOT NULL DEFAULT '{}',
    processing_run_id TEXT REFERENCES processing_run(processing_run_id),
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(processing_run_id,dataset_id,source_record_id,layer,metric_name)
);
CREATE INDEX IF NOT EXISTS catalog.idx_processing_run_dataset ON processing_run(dataset_id,layer);
CREATE INDEX IF NOT EXISTS catalog.idx_silver_dataset ON silver_record(dataset_id,source_record_id);
CREATE INDEX IF NOT EXISTS catalog.idx_gold_dataset ON gold_artifact(dataset_id,source_record_id);
