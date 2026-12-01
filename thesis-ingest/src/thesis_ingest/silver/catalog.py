"""PostgreSQL persistence for Silver lineage, DQ outcomes, and run summaries."""

from __future__ import annotations

from psycopg.types.json import Jsonb

from thesis_ingest.catalog.db import connect
from thesis_ingest.config import get_settings
from thesis_ingest.silver.models import EntityResult
from thesis_ingest.sources.util import jsonable


class SilverCatalog:
    def __init__(self, connection):
        self.connection = connection

    @classmethod
    def open(cls):
        return connect(get_settings().catalog_dsn)

    def processed_bronze_file_ids(self, dataset_id: str, version: str) -> set[str]:
        rows = self.connection.execute(
            "SELECT DISTINCT bronze_file_id FROM catalog.silver_entities WHERE dataset_id=%s AND processing_version=%s",
            (dataset_id, version),
        ).fetchall()
        return {str(row[0]) for row in rows}

    def published_parameter_hashes(self, dataset_id: str, version: str) -> set[str]:
        rows = self.connection.execute(
            "SELECT DISTINCT params_hash FROM catalog.silver_entities WHERE dataset_id=%s AND processing_version=%s",
            (dataset_id, version),
        ).fetchall()
        return {str(row[0]).strip() for row in rows}

    def start_run(self, dataset_id: str, mode: str, version: str, params_hash: str) -> str:
        return str(self.connection.execute(
            """INSERT INTO catalog.silver_processing_runs(dataset_id,execution_mode,processing_version,params_hash,status)
               VALUES (%s,%s,%s,%s,'running') RETURNING run_id""",
            (dataset_id, mode, version, params_hash),
        ).fetchone()[0])

    def bronze_rows(self, dataset_id: str):
        return self.connection.execute(
            """SELECT r.source_record_id,sub.source_subject_id,r.modality::text,r.modality_attrs,
                      sub.attributes,f.file_pk::text,f.storage_uri,f.sha256,f.file_role
               FROM catalog.raw_file f JOIN catalog.record r ON r.record_pk=f.record_pk
               LEFT JOIN catalog.subject sub ON sub.subject_pk=r.subject_pk
               WHERE r.dataset_id=%s AND substr(r.source_record_id,1,1)<>'_' ORDER BY r.source_record_id,f.file_role,f.storage_uri""",
            (dataset_id,),
        ).fetchall()

    def finish(self, run_id: str, dataset_id: str, input_count: int, output_count: int,
               quarantined_count: int, warning_count: int, error_rate: float,
               duration_s: float, promoted: bool, status: str, dq_summary: dict,
               notes: str | None = None) -> None:
        self.connection.execute(
            """UPDATE catalog.silver_processing_runs SET input_count=%s,output_count=%s,
               quarantined_count=%s,warning_count=%s,error_rate=%s,duration_s=%s,
               promoted=%s,status=%s,dq_summary=%s,notes=%s,finished_at=now() WHERE run_id=%s AND dataset_id=%s""",
            (input_count, output_count, quarantined_count, warning_count, error_rate,
             duration_s, promoted, status, Jsonb(jsonable(dq_summary)), notes, run_id, dataset_id),
        )

    def save_results(self, run_id: str, dataset_id: str, results: list[EntityResult], promoted: bool) -> None:
        entity_rows = []
        dq_rows = []
        quarantine_rows = []
        needed_file_ids: set[int] = set()
        entity_file: dict[str, str] = {}
        for result in results:
            accepted_entities = result.entities if promoted and not result.quarantine_reason else []
            for entity in accepted_entities:
                entity_id = entity.signal_id or entity.image_id
                if entity_id is None or not entity.bronze_file_id:
                    raise ValueError(f"Silver entity for {entity.recording_id} is missing its deterministic ID or Bronze file ID")
                file_id = int(entity.bronze_file_id)
                needed_file_ids.add(file_id)
                entity_file[entity_id] = entity.bronze_file_id
                entity_rows.append((
                    entity_id, dataset_id, entity.modality, file_id, entity.bronze_sha256, run_id,
                    entity.processing_version, entity.params_hash, entity.patient_id, entity.recording_id,
                    entity.fs_original, entity.fs_silver, entity.n_samples, entity.duration_s,
                    entity.channel_name, entity.units, entity.qc_status, entity.qc_flags or [],
                    entity.silver_path, entity.width, entity.height, entity.bit_depth, entity.processed_at,
                ))
            fallback_file_id = result.entities[0].bronze_file_id if result.entities else result.bronze_file_id
            for dq in result.dq_results:
                file_id = entity_file.get(dq.entity_id) or fallback_file_id
                if not file_id:
                    continue
                numeric_file_id = int(file_id)
                needed_file_ids.add(numeric_file_id)
                dq_rows.append((run_id, dataset_id, dq.entity_id, numeric_file_id, dq.rule_id,
                                dq.dimension, dq.severity, dq.passed, Jsonb(jsonable(dq.measured_value)), dq.details))
            if result.quarantine_reason and fallback_file_id:
                numeric_file_id = int(fallback_file_id)
                needed_file_ids.add(numeric_file_id)
                recording_id = result.entities[0].recording_id if result.entities else (result.recording_id or "unknown")
                quarantine_rows.append((run_id, dataset_id, numeric_file_id, recording_id,
                                        Jsonb(jsonable(result.quarantine_reason))))

        with self.connection.transaction():
            if entity_rows:
                self.connection.cursor().executemany(
                    """INSERT INTO catalog.silver_entities
                       (silver_entity_id,dataset_id,modality,bronze_file_id,bronze_sha256,run_id,
                        processing_version,params_hash,patient_id,recording_id,fs_original,fs_silver,
                        n_samples,duration_s,channel_name,units,qc_status,qc_flags,silver_path,
                        width,height,bit_depth,processed_at)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                       ON CONFLICT(silver_entity_id) DO NOTHING""",
                    entity_rows,
                )
            if dq_rows:
                self.connection.cursor().executemany(
                    """INSERT INTO catalog.dq_results(run_id,dataset_id,entity_id,bronze_file_id,
                       rule_id,dimension,severity,passed,measured_value,details)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                       ON CONFLICT(run_id,entity_id,rule_id) DO UPDATE SET passed=EXCLUDED.passed,
                       measured_value=EXCLUDED.measured_value,details=EXCLUDED.details""",
                    dq_rows,
                )
            if quarantine_rows:
                file_ids = list(needed_file_ids)
                uris = {int(file_pk): uri for file_pk, uri in self.connection.execute(
                    "SELECT file_pk,storage_uri FROM catalog.raw_file WHERE file_pk=ANY(%s)", (file_ids,)
                ).fetchall()}
                self.connection.cursor().executemany(
                    """INSERT INTO catalog.quarantine(run_id,dataset_id,bronze_file_id,source_record_id,reasons,raw_uri)
                       VALUES (%s,%s,%s,%s,%s,%s)
                       ON CONFLICT(run_id,bronze_file_id) DO UPDATE SET reasons=EXCLUDED.reasons""",
                    [(*row, uris[row[2]]) for row in quarantine_rows],
                )

    def fail_run(self, run_id: str, error: str) -> None:
        self.connection.execute(
            "UPDATE catalog.silver_processing_runs SET status='failed',notes=%s,finished_at=now() WHERE run_id=%s AND status='running'",
            (error[:4000], run_id),
        )
