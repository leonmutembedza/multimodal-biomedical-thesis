-- Versioned Silver table lineage, DQ results, quarantine, and run summaries.
CREATE TABLE catalog.silver_processing_runs (
    run_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    dataset_id text NOT NULL REFERENCES catalog.dataset(dataset_id),
    execution_mode text NOT NULL CHECK (execution_mode IN ('local', 'spark')),
    processing_version text NOT NULL,
    params_hash char(64) NOT NULL,
    input_count integer NOT NULL DEFAULT 0,
    output_count integer NOT NULL DEFAULT 0,
    quarantined_count integer NOT NULL DEFAULT 0,
    warning_count integer NOT NULL DEFAULT 0,
    error_rate double precision NOT NULL DEFAULT 0,
    duration_s double precision,
    promoted boolean NOT NULL DEFAULT false,
    status text NOT NULL CHECK (status IN ('running', 'succeeded', 'partial', 'quality_rejected', 'failed')),
    dq_summary jsonb NOT NULL DEFAULT '{}',
    notes text,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz
);

CREATE TABLE catalog.silver_entities (
    silver_entity_id text PRIMARY KEY,
    dataset_id text NOT NULL REFERENCES catalog.dataset(dataset_id),
    modality text NOT NULL CHECK (modality IN ('ppg', 'audio', 'image')),
    bronze_file_id bigint NOT NULL REFERENCES catalog.raw_file(file_pk),
    bronze_sha256 char(64) NOT NULL,
    run_id uuid NOT NULL REFERENCES catalog.silver_processing_runs(run_id),
    processing_version text NOT NULL,
    params_hash char(64) NOT NULL,
    patient_id text,
    recording_id text NOT NULL,
    fs_original double precision,
    fs_silver double precision,
    n_samples bigint,
    duration_s double precision,
    channel_name text,
    units text,
    qc_status text NOT NULL,
    qc_flags text[] NOT NULL DEFAULT '{}',
    silver_path text,
    width integer,
    height integer,
    bit_depth integer,
    processed_at timestamptz NOT NULL,
    UNIQUE(dataset_id, silver_entity_id, processing_version)
);
CREATE INDEX idx_silver_entities_lookup ON catalog.silver_entities(dataset_id, processing_version, recording_id);
CREATE INDEX idx_silver_entities_bronze_file ON catalog.silver_entities(bronze_file_id, processing_version);

CREATE TABLE catalog.dq_results (
    dq_result_id bigserial PRIMARY KEY,
    run_id uuid NOT NULL REFERENCES catalog.silver_processing_runs(run_id),
    dataset_id text NOT NULL REFERENCES catalog.dataset(dataset_id),
    entity_id text NOT NULL,
    bronze_file_id bigint NOT NULL REFERENCES catalog.raw_file(file_pk),
    rule_id text NOT NULL,
    dimension text NOT NULL CHECK (dimension IN ('completeness', 'validity', 'consistency', 'uniqueness', 'accuracy')),
    severity text NOT NULL CHECK (severity IN ('error', 'warn')),
    passed boolean NOT NULL,
    measured_value jsonb,
    details text,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE(run_id, entity_id, rule_id)
);
CREATE INDEX idx_dq_results_dataset_rule ON catalog.dq_results(dataset_id, rule_id, passed);

CREATE TABLE catalog.quarantine (
    quarantine_id bigserial PRIMARY KEY,
    run_id uuid NOT NULL REFERENCES catalog.silver_processing_runs(run_id),
    dataset_id text NOT NULL REFERENCES catalog.dataset(dataset_id),
    bronze_file_id bigint NOT NULL REFERENCES catalog.raw_file(file_pk),
    source_record_id text NOT NULL,
    reasons jsonb NOT NULL,
    raw_uri text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE(run_id, bronze_file_id)
);

CREATE VIEW catalog.v_silver_run_summary AS
SELECT run_id, dataset_id, execution_mode, processing_version, input_count, output_count,
       quarantined_count, warning_count, error_rate, duration_s, promoted, status,
       dq_summary, started_at, finished_at
FROM catalog.silver_processing_runs;
