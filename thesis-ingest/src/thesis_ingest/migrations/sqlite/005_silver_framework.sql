CREATE TABLE IF NOT EXISTS catalog.silver_processing_runs (
    run_id TEXT PRIMARY KEY DEFAULT (lower(hex(randomblob(16)))),
    dataset_id TEXT NOT NULL REFERENCES dataset(dataset_id),
    execution_mode TEXT NOT NULL CHECK(execution_mode IN ('local','spark')),
    processing_version TEXT NOT NULL, params_hash TEXT NOT NULL,
    input_count INTEGER NOT NULL DEFAULT 0, output_count INTEGER NOT NULL DEFAULT 0,
    quarantined_count INTEGER NOT NULL DEFAULT 0, warning_count INTEGER NOT NULL DEFAULT 0,
    error_rate REAL NOT NULL DEFAULT 0, duration_s REAL, promoted INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL CHECK(status IN ('running','succeeded','partial','quality_rejected','failed')),
    dq_summary TEXT NOT NULL DEFAULT '{}', notes TEXT,
    started_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, finished_at TEXT
);
CREATE TABLE IF NOT EXISTS catalog.silver_entities (
    silver_entity_id TEXT PRIMARY KEY,
    dataset_id TEXT NOT NULL REFERENCES dataset(dataset_id),
    modality TEXT NOT NULL CHECK(modality IN ('ppg','audio','image')),
    bronze_file_id INTEGER NOT NULL REFERENCES raw_file(file_pk), bronze_sha256 TEXT NOT NULL,
    run_id TEXT NOT NULL REFERENCES silver_processing_runs(run_id), processing_version TEXT NOT NULL,
    params_hash TEXT NOT NULL, patient_id TEXT, recording_id TEXT NOT NULL,
    fs_original REAL, fs_silver REAL, n_samples INTEGER, duration_s REAL, channel_name TEXT,
    units TEXT, qc_status TEXT NOT NULL, qc_flags TEXT NOT NULL DEFAULT '[]', silver_path TEXT,
    width INTEGER, height INTEGER, bit_depth INTEGER, processed_at TEXT NOT NULL,
    UNIQUE(dataset_id,silver_entity_id,processing_version)
);
CREATE INDEX IF NOT EXISTS catalog.idx_silver_entities_lookup ON silver_entities(dataset_id,processing_version,recording_id);
CREATE INDEX IF NOT EXISTS catalog.idx_silver_entities_bronze_file ON silver_entities(bronze_file_id,processing_version);
CREATE TABLE IF NOT EXISTS catalog.dq_results (
    dq_result_id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL REFERENCES silver_processing_runs(run_id),
    dataset_id TEXT NOT NULL REFERENCES dataset(dataset_id), entity_id TEXT NOT NULL,
    bronze_file_id INTEGER NOT NULL REFERENCES raw_file(file_pk), rule_id TEXT NOT NULL,
    dimension TEXT NOT NULL CHECK(dimension IN ('completeness','validity','consistency','uniqueness','accuracy')),
    severity TEXT NOT NULL CHECK(severity IN ('error','warn')), passed INTEGER NOT NULL,
    measured_value TEXT, details TEXT, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(run_id,entity_id,rule_id)
);
CREATE INDEX IF NOT EXISTS catalog.idx_dq_results_dataset_rule ON dq_results(dataset_id,rule_id,passed);
CREATE TABLE IF NOT EXISTS catalog.quarantine (
    quarantine_id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL REFERENCES silver_processing_runs(run_id),
    dataset_id TEXT NOT NULL REFERENCES dataset(dataset_id), bronze_file_id INTEGER NOT NULL REFERENCES raw_file(file_pk),
    source_record_id TEXT NOT NULL, reasons TEXT NOT NULL, raw_uri TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, UNIQUE(run_id,bronze_file_id)
);
CREATE VIEW IF NOT EXISTS catalog.v_silver_run_summary AS
SELECT run_id,dataset_id,execution_mode,processing_version,input_count,output_count,quarantined_count,
       warning_count,error_rate,duration_s,promoted,status,dq_summary,started_at,finished_at
FROM catalog.silver_processing_runs;
