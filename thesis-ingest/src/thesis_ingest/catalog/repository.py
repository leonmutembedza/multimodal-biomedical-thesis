
from psycopg.types.json import Jsonb

from thesis_ingest.core.models import DatasetInfo, IngestedRecord
from thesis_ingest.sources.util import jsonable


class CatalogRepository:
    def __init__(self, conn): self.conn = conn
    def upsert_dataset(self, info):
        self.conn.execute("INSERT INTO catalog.dataset VALUES (%s,%s,%s::catalog.modality,%s,%s,%s,%s::catalog.access_tier,%s,%s) ON CONFLICT(dataset_id) DO UPDATE SET name=EXCLUDED.name,source_url=EXCLUDED.source_url,source_version=EXCLUDED.source_version,license=EXCLUDED.license,access_tier=EXCLUDED.access_tier,citation=EXCLUDED.citation,notes=EXCLUDED.notes", (info.dataset_id, info.name, info.modality, info.source_url, info.source_version, info.license, info.access_tier, info.citation, info.notes))
    def start_run(self, info: DatasetInfo):
        self.upsert_dataset(info); return self.conn.execute("INSERT INTO catalog.ingest_run(dataset_id) VALUES (%s) RETURNING ingest_run_id", (info.dataset_id,)).fetchone()[0]
    def set_files_expected(self, run_id, count): self.conn.execute("UPDATE catalog.ingest_run SET files_expected=%s WHERE ingest_run_id=%s", (count, run_id))
    def record_failure(self, run_id, url, error): self.conn.execute("INSERT INTO catalog.ingest_failure(ingest_run_id,source_url,error) VALUES (%s,%s,%s)", (run_id, url, error)); self.conn.execute("UPDATE catalog.ingest_run SET files_failed=files_failed+1 WHERE ingest_run_id=%s", (run_id,))
    def finish_run(self, run_id, status, notes=None): self.conn.execute("UPDATE catalog.ingest_run SET status=%s::catalog.run_status,finished_at=now(),notes=%s WHERE ingest_run_id=%s", (status, notes, run_id))
    def save_batch(self, run_id, info, records: list[IngestedRecord]):
        with self.conn.transaction():
            for item in records:
                subject_pk = None
                if item.plan.subject_id:
                    subject_pk = self.conn.execute("INSERT INTO catalog.subject(dataset_id,source_subject_id,attributes) VALUES (%s,%s,%s) ON CONFLICT(dataset_id,source_subject_id) DO UPDATE SET attributes=catalog.subject.attributes || EXCLUDED.attributes RETURNING subject_pk", (info.dataset_id, item.plan.subject_id, Jsonb(jsonable(item.attrs)))).fetchone()[0]
                row = self.conn.execute("INSERT INTO catalog.record(dataset_id,subject_pk,source_record_id,modality,native_format,sampling_rate_hz,duration_s,channels,width_px,height_px,modality_attrs) VALUES (%s,%s,%s,%s::catalog.modality,%s,%s,%s,%s::text[],%s,%s,%s) ON CONFLICT(dataset_id,source_record_id) DO UPDATE SET subject_pk=EXCLUDED.subject_pk,native_format=EXCLUDED.native_format,sampling_rate_hz=EXCLUDED.sampling_rate_hz,duration_s=EXCLUDED.duration_s,channels=EXCLUDED.channels,width_px=EXCLUDED.width_px,height_px=EXCLUDED.height_px,modality_attrs=EXCLUDED.modality_attrs RETURNING record_pk", (info.dataset_id, subject_pk, item.plan.source_record_id, info.modality, item.plan.native_format, item.sampling_rate_hz, item.duration_s, item.channels or None, item.width_px, item.height_px, Jsonb(jsonable(item.attrs)))).fetchone()
                for f in item.files:
                    self.conn.execute("INSERT INTO catalog.raw_file(record_pk,ingest_run_id,file_role,storage_uri,size_bytes,sha256,source_url,source_checksum_verified) VALUES (%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(storage_uri) DO UPDATE SET record_pk=EXCLUDED.record_pk,ingest_run_id=EXCLUDED.ingest_run_id,file_role=EXCLUDED.file_role,size_bytes=EXCLUDED.size_bytes,sha256=EXCLUDED.sha256,source_url=EXCLUDED.source_url,source_checksum_verified=EXCLUDED.source_checksum_verified,ingested_at=now()", (row[0], run_id, f.plan.role, f"bronze://{info.dataset_id}/{f.plan.rel_path}", f.size_bytes, f.sha256, f.plan.url, f.verified))
            self.conn.execute("UPDATE catalog.ingest_run SET files_ingested=files_ingested+%s WHERE ingest_run_id=%s", (sum(len(r.files) for r in records), run_id))

    def iter_raw_files(self, dataset_id):
        return self.conn.execute("SELECT storage_uri, size_bytes, sha256 FROM catalog.v_raw_files WHERE dataset_id=%s ORDER BY storage_uri", (dataset_id,)).fetchall()

    def find(self, dataset=None, modality=None, role=None, record_like=None, limit=100):
        clauses, params = [], []
        for column, value in (("dataset_id", dataset), ("modality", modality), ("file_role", role)):
            if value: clauses.append(f"{column}=%s"); params.append(value)
        if record_like: clauses.append("source_record_id ILIKE %s"); params.append(f"%{record_like}%")
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        params.append(limit)
        return self.conn.execute("SELECT * FROM catalog.v_raw_files" + where + " ORDER BY storage_uri LIMIT %s", params).fetchall()

    def report(self):
        return self.conn.execute("""SELECT d.dataset_id, count(DISTINCT r.record_pk), count(f.file_pk), coalesce(sum(f.size_bytes),0), latest.status, latest.files_expected, latest.files_ingested, latest.files_failed FROM catalog.dataset d LEFT JOIN catalog.record r ON r.dataset_id=d.dataset_id LEFT JOIN catalog.raw_file f ON f.record_pk=r.record_pk LEFT JOIN LATERAL (SELECT status,files_expected,files_ingested,files_failed FROM catalog.ingest_run x WHERE x.dataset_id=d.dataset_id ORDER BY started_at DESC LIMIT 1) latest ON true GROUP BY d.dataset_id,latest.status,latest.files_expected,latest.files_ingested,latest.files_failed ORDER BY d.dataset_id""").fetchall()
