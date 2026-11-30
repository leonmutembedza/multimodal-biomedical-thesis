CREATE VIEW IF NOT EXISTS catalog.v_processing_status AS
SELECT dataset_id,layer,processing_version,processing_run_id,status,started_at,finished_at,
       records_expected,records_processed,records_failed,
       CASE WHEN records_expected=0 THEN 0 ELSE round(100.0*records_processed/records_expected,2) END completion_pct
FROM catalog.processing_run;
CREATE VIEW IF NOT EXISTS catalog.v_bronze_to_silver_lineage AS
SELECT s.dataset_id,s.source_record_id,sub.source_subject_id,s.bronze_uri,s.silver_uri,
       s.processing_version,s.status silver_status,s.quality_flags,s.metadata,s.processing_run_id,s.created_at
FROM catalog.silver_record s LEFT JOIN catalog.subject sub ON sub.subject_pk=s.subject_pk;
CREATE VIEW IF NOT EXISTS catalog.v_silver_to_gold_lineage AS
SELECT g.dataset_id,g.source_record_id,s.bronze_uri,g.silver_uri,g.gold_uri,
       s.processing_version silver_version,g.feature_version,g.split,g.labels,g.feature_schema,
       g.processing_run_id,g.created_at
FROM catalog.gold_artifact g JOIN catalog.silver_record s
  ON s.dataset_id=g.dataset_id AND s.source_record_id=g.source_record_id AND s.silver_uri=g.silver_uri;
CREATE VIEW IF NOT EXISTS catalog.v_bronze_needing_silver AS
SELECT r.dataset_id,r.source_record_id,s.source_subject_id,min(f.storage_uri) bronze_uri,count(f.file_pk) bronze_file_count
FROM catalog.record r JOIN catalog.raw_file f ON f.record_pk=r.record_pk
LEFT JOIN catalog.subject s ON s.subject_pk=r.subject_pk
WHERE NOT EXISTS(SELECT 1 FROM catalog.silver_record sr WHERE sr.dataset_id=r.dataset_id
 AND sr.source_record_id=r.source_record_id AND sr.status='complete')
GROUP BY r.dataset_id,r.source_record_id,s.source_subject_id;
CREATE VIEW IF NOT EXISTS catalog.v_ml_ready_records AS
SELECT g.dataset_id,g.source_record_id,sub.source_subject_id,g.gold_uri,g.feature_version,g.split,
       g.labels,g.feature_schema,s.bronze_uri,s.silver_uri
FROM catalog.gold_artifact g JOIN catalog.silver_record s
 ON s.dataset_id=g.dataset_id AND s.source_record_id=g.source_record_id AND s.silver_uri=g.silver_uri
LEFT JOIN catalog.subject sub ON sub.subject_pk=s.subject_pk
WHERE s.status='complete' AND g.split IS NOT NULL;
CREATE VIEW IF NOT EXISTS catalog.v_quality_summary AS
SELECT dataset_id,layer,metric_name,count(*) observations,
       sum(CASE WHEN metric_status='pass' THEN 1 ELSE 0 END) passed,
       sum(CASE WHEN metric_status='fail' THEN 1 ELSE 0 END) failed,
       avg(metric_value) average_value,min(metric_value) minimum_value,max(metric_value) maximum_value
FROM catalog.quality_metric GROUP BY dataset_id,layer,metric_name;
