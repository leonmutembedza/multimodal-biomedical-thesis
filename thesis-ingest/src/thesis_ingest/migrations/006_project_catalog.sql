CREATE TABLE catalog.project (
    project_id text PRIMARY KEY,
    registered_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE catalog.project_release (
    project_id text REFERENCES catalog.project,
    digest text,
    version text NOT NULL,
    manifest jsonb NOT NULL,
    registered_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (project_id, digest)
);

CREATE TABLE catalog.project_task (
    project_id text,
    digest text,
    step_id text,
    definition jsonb NOT NULL,
    PRIMARY KEY (project_id, digest, step_id),
    FOREIGN KEY (project_id, digest) REFERENCES catalog.project_release
);

CREATE TABLE catalog.project_run (
    project_id text,
    run_id text,
    digest text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (project_id, run_id),
    UNIQUE (project_id, run_id, digest),
    FOREIGN KEY (project_id, digest) REFERENCES catalog.project_release
);

CREATE TABLE catalog.project_attempt (
    project_id text,
    run_id text,
    digest text NOT NULL,
    step_id text,
    attempt integer CHECK (attempt > 0),
    inputs jsonb NOT NULL CHECK (jsonb_typeof(inputs) = 'array'),
    output jsonb,
    error text,
    status text GENERATED ALWAYS AS (
        CASE WHEN error IS NOT NULL THEN 'failed'
             WHEN output IS NOT NULL THEN 'succeeded' ELSE 'running' END
    ) STORED,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (project_id, run_id, step_id, attempt),
    FOREIGN KEY (project_id, run_id, digest) REFERENCES catalog.project_run(project_id, run_id, digest),
    FOREIGN KEY (project_id, digest, step_id) REFERENCES catalog.project_task,
    CHECK (output IS NULL OR (
        output ?& ARRAY['uri', 'sha256', 'metrics']
        AND jsonb_typeof(output->'uri') = 'string'
        AND jsonb_typeof(output->'sha256') = 'string'
        AND jsonb_typeof(output->'metrics') = 'object'
    ))
);

CREATE VIEW catalog.project_lineage AS
SELECT project_id, digest, run_id, step_id, attempt, i.position,
       i.artifact->>'uri' AS input_uri, i.artifact->>'sha256' AS input_sha256,
       output->>'uri' AS output_uri, output->>'sha256' AS output_sha256
FROM catalog.project_attempt
LEFT JOIN LATERAL jsonb_array_elements(inputs) WITH ORDINALITY AS i(artifact, position) ON true;

CREATE VIEW catalog.project_quality_metric AS
SELECT project_id, digest, run_id, step_id, attempt, m.key AS metric_name, m.value AS measured_value
FROM catalog.project_attempt
CROSS JOIN LATERAL jsonb_each(output->'metrics') AS m;
