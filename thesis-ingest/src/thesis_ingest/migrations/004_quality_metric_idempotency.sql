-- Permit one quality observation per record, metric, layer and processing run.
ALTER TABLE catalog.quality_metric
    ADD CONSTRAINT uq_quality_metric_run_record
    UNIQUE (processing_run_id, dataset_id, source_record_id, layer, metric_name);
