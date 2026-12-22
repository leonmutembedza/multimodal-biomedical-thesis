"""Small local JSON API for the React dashboard."""

from __future__ import annotations

import csv
import gzip
import io
import ipaddress
from itertools import islice
import json
import logging
import math
import os
import re
import threading
import time
from base64 import urlsafe_b64decode
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, quote, unquote, urlsplit
from urllib.request import Request, urlopen
from uuid import UUID

from thesis_ingest import workbook
from thesis_ingest.catalog.db import CATALOG_ERRORS, connect
from thesis_ingest.config import get_settings
from thesis_ingest import dashboard_settings
from thesis_ingest.storage import make_layer_storage, make_storage

SOURCES = {"bidmc", "butppg", "vitaldb", "circor", "icbhi", "nih_cxr14"}
PIPELINE_DAGS = {"ingestion": "thesis_ingestion", "silver": "thesis_silver", "gold": "thesis_gold"}
logger = logging.getLogger(__name__)
_token_lock = threading.RLock()
_airflow_token = ""
_airflow_token_expiry = 0.0


def airflow_api_root() -> str:
    """Return the Airflow host root, accepting either host or API-v2 URL."""
    configured = dashboard_settings.airflow(get_settings()).airflow_api_url.rstrip("/")
    return configured.removesuffix("/api/v2")


def airflow_api_v2_url() -> str:
    """Normalize configuration to the Airflow 3 stable REST API base."""
    root = airflow_api_root()
    return f"{root}/api/v2"


def airflow_bearer_token() -> str:
    """Get and cache an Airflow 3 JWT until shortly before it expires."""
    global _airflow_token, _airflow_token_expiry
    settings = dashboard_settings.airflow(get_settings())
    if not settings.airflow_password:
        raise RuntimeError("Enter your Airflow password in Settings.")
    now = time.monotonic()
    with _token_lock:
        if _airflow_token and now < _airflow_token_expiry:
            return _airflow_token
        payload = json.dumps({"username": settings.airflow_username,
                              "password": settings.airflow_password}).encode()
        request = Request(f"{airflow_api_root()}/auth/token", payload,
                          {"Content-Type": "application/json"}, method="POST")
        try:
            with urlopen(request, timeout=10) as response:
                body = json.loads(response.read())
        except (HTTPError, URLError, json.JSONDecodeError) as exc:
            detail = exc.read().decode(errors="replace") if isinstance(exc, HTTPError) else str(exc)
            raise RuntimeError(f"Airflow authentication failed: {detail[:400]}") from exc
        token = body.get("access_token")
        if not isinstance(token, str) or not token:
            raise RuntimeError("Airflow /auth/token response did not contain access_token.")
        # Read JWT expiry when available; use a short refresh window as fallback.
        lifetime = 300
        try:
            part = token.split(".")[1]
            claims = json.loads(urlsafe_b64decode(part + "=" * (-len(part) % 4)))
            lifetime = max(30, int(claims.get("exp", time.time() + 300) - time.time() - 60))
        except (IndexError, ValueError, TypeError, json.JSONDecodeError):
            pass
        _airflow_token = token
        _airflow_token_expiry = now + lifetime
        return token


def _invalidate_airflow_token(token: str) -> None:
    global _airflow_token, _airflow_token_expiry
    with _token_lock:
        if _airflow_token == token:
            _airflow_token = ""
            _airflow_token_expiry = 0.0


def _airflow_json_request(url: str, data: bytes | None = None, method: str | None = None) -> Any:
    """Call the Airflow API, refreshing a cached token once after auth rejection."""
    for attempt in range(2):
        with _token_lock:
            if not url.startswith(airflow_api_v2_url() + "/"):
                raise RuntimeError("Airflow connection changed. Retry the request.")
            token = airflow_bearer_token()
        request = Request(
            url,
            data=data,
            headers={
                "Content-Type": "application/json",
            },
            method=method or ("POST" if data is not None else "GET"),
        )
        request.add_unredirected_header("Authorization", f"Bearer {token}")
        try:
            with urlopen(request, timeout=15) as response:
                return json.loads(response.read())
        except HTTPError as exc:
            if exc.code in (401, 403) and attempt == 0:
                _invalidate_airflow_token(token)
                continue
            detail = exc.read().decode(errors="replace")
            raise RuntimeError(f"Airflow API request failed: {detail[:500]}") from exc
        except URLError as exc:
            raise RuntimeError(f"Airflow API request failed: {exc}") from exc
    raise RuntimeError("Airflow API authentication was rejected after refreshing the token.")


def overview() -> dict[str, Any]:
    settings = dashboard_settings.airflow(get_settings())
    with connect(settings.catalog_dsn) as conn:
        if getattr(conn, "dialect", None) == "sqlite":
            # SQLite has no LATERAL join. Rank runs first, then join the latest
            # one per dataset; this keeps the same response shape as PostgreSQL.
            datasets = conn.execute(
                """WITH ranked_runs AS (
                       SELECT dataset_id,status,files_expected,files_ingested,files_failed,started_at,
                              row_number() OVER (PARTITION BY dataset_id ORDER BY started_at DESC) AS run_rank
                       FROM catalog.ingest_run
                   )
                   SELECT d.dataset_id,d.name,d.modality,d.access_tier,d.source_version,
                          count(DISTINCT CASE WHEN substr(r.source_record_id,1,1) <> '_'
                                              THEN r.record_pk END) records,
                          count(f.file_pk) files,coalesce(sum(f.size_bytes),0) bytes,
                          latest.status,latest.files_expected,latest.files_ingested,latest.files_failed,
                          latest.started_at
                   FROM catalog.dataset d
                   LEFT JOIN catalog.record r ON r.dataset_id=d.dataset_id
                   LEFT JOIN catalog.raw_file f ON f.record_pk=r.record_pk
                   LEFT JOIN ranked_runs latest ON latest.dataset_id=d.dataset_id AND latest.run_rank=1
                   GROUP BY d.dataset_id,d.name,d.modality,d.access_tier,d.source_version,latest.status,
                            latest.files_expected,latest.files_ingested,latest.files_failed,latest.started_at
                   ORDER BY d.dataset_id"""
            ).fetchall()
        else:
            datasets = conn.execute(
                """SELECT d.dataset_id,d.name,d.modality,d.access_tier,d.source_version,
                          count(DISTINCT r.record_pk) FILTER (WHERE substr(r.source_record_id,1,1) <> '_') records,
                          count(f.file_pk) files,coalesce(sum(f.size_bytes),0) bytes,
                          latest.status,latest.files_expected,latest.files_ingested,latest.files_failed,
                          latest.started_at
                   FROM catalog.dataset d
                   LEFT JOIN catalog.record r ON r.dataset_id=d.dataset_id
                   LEFT JOIN catalog.raw_file f ON f.record_pk=r.record_pk
                   LEFT JOIN LATERAL (
                       SELECT status,files_expected,files_ingested,files_failed,started_at
                       FROM catalog.ingest_run x WHERE x.dataset_id=d.dataset_id
                       ORDER BY started_at DESC LIMIT 1
                   ) latest ON true
                   GROUP BY d.dataset_id,d.name,d.modality,d.access_tier,d.source_version,latest.status,latest.files_expected,
                            latest.files_ingested,latest.files_failed,latest.started_at
                   ORDER BY d.dataset_id"""
            ).fetchall()
        processing = conn.execute(
            """SELECT * FROM (
                   SELECT dataset_id,layer,status,records_expected,records_processed,records_failed,
                          started_at,processing_version FROM catalog.processing_run
                   UNION ALL
                   SELECT dataset_id,'silver',status,input_count,output_count,quarantined_count,
                          started_at,processing_version FROM catalog.silver_processing_runs
               ) runs ORDER BY started_at DESC LIMIT 100"""
        ).fetchall()
        runs = conn.execute(
            """SELECT r.ingest_run_id,d.dataset_id,r.status,r.files_expected,r.files_ingested,r.files_failed,
                      r.started_at,r.finished_at,r.notes
               FROM catalog.ingest_run r JOIN catalog.dataset d USING(dataset_id)
               ORDER BY r.started_at DESC LIMIT 100"""
        ).fetchall()
        failures = conn.execute(
            """SELECT d.dataset_id,f.source_url,f.error,f.failed_at
               FROM catalog.ingest_failure f JOIN catalog.ingest_run r USING(ingest_run_id)
               JOIN catalog.dataset d USING(dataset_id)
               ORDER BY f.failed_at DESC LIMIT 200"""
        ).fetchall()
        files = conn.execute(
            """SELECT dataset_id,source_record_id,source_subject_id,file_role,storage_uri,
                      size_bytes,sha256,native_format,sampling_rate_hz,duration_s
               FROM (
                   SELECT v.*,row_number() OVER (PARTITION BY dataset_id ORDER BY source_record_id,file_role) row_num
                   FROM catalog.v_raw_files v
               ) ranked WHERE row_num <= 250
               ORDER BY dataset_id,source_record_id,file_role"""
        ).fetchall()
        lineage = conn.execute(
            """SELECT d.dataset_id,
                      (SELECT count(*) FROM catalog.record r WHERE r.dataset_id=d.dataset_id AND substr(r.source_record_id,1,1)<>'_') bronze,
                      (SELECT count(DISTINCT s.recording_id) FROM catalog.silver_entities s WHERE s.dataset_id=d.dataset_id AND s.qc_status<>'fail') silver,
                      (SELECT count(DISTINCT g.source_record_id) FROM catalog.gold_artifact g WHERE g.dataset_id=d.dataset_id AND g.source_record_id<>'_metadata') gold,
                      (SELECT count(DISTINCT m.source_record_id) FROM catalog.v_ml_ready_records m WHERE m.dataset_id=d.dataset_id AND m.source_record_id<>'_metadata') ml_ready
               FROM catalog.dataset d ORDER BY d.dataset_id"""
        ).fetchall()
        quality_view = conn.execute("SELECT to_regclass('catalog.v_quality_summary')").fetchone()[0]
        quality = []
        if quality_view:
            quality = conn.execute(
                """SELECT dataset_id,layer,metric_name,observations,passed,failed,average_value
                   FROM catalog.v_quality_summary ORDER BY dataset_id,layer,metric_name"""
            ).fetchall()
        silver_quality = conn.execute(
            """SELECT dataset_id,'silver',rule_id,count(*),count(*) FILTER (WHERE passed),
                      count(*) FILTER (WHERE NOT passed),
                      avg(CASE WHEN jsonb_typeof(measured_value)='number' THEN (measured_value #>> '{}')::double precision END)
               FROM catalog.dq_results GROUP BY dataset_id,rule_id ORDER BY dataset_id,rule_id"""
        ).fetchall()
        quality.extend(silver_quality)
    def iso(v):
        return v.isoformat() if hasattr(v, "isoformat") else v
    return {
        "datasets": [dict(zip(("id","name","modality","access_tier","version","records","files","bytes","status","expected","ingested","failed","last_run"), [*r[:12], iso(r[12])])) for r in datasets],
        "processing": [dict(zip(("dataset","layer","status","expected","processed","failed","started","version"), [*r[:6], iso(r[6]), r[7]])) for r in processing],
        "runs": [dict(zip(("id","dataset","status","expected","ingested","failed","started","finished","notes"), [*r[:6], iso(r[6]), iso(r[7]), r[8]])) for r in runs],
        "quality": [dict(zip(("dataset","layer","metric","observations","passed","failed","average"), r)) for r in quality],
        "failures": [dict(zip(("dataset","url","error","failed_at"), [*r[:3], iso(r[3])])) for r in failures],
        "files": [dict(zip(("dataset","record","subject","role","uri","bytes","sha256","format","sampling_rate","duration"), r)) for r in files],
        "lineage": [dict(zip(("dataset","bronze","silver","gold","ml_ready"), r)) for r in lineage],
        "config": {**dashboard_settings.pipeline_defaults(), "catalog_configured": bool(settings.catalog_dsn), "bronze_root": str(settings.bronze_root),
                   "airflow_api_url": settings.airflow_api_url, "airflow_auth_configured": bool(settings.airflow_password)},
    }


def airflow_trigger(
    dataset: str, pipeline: str = "ingestion", executor: str = "local", spark_master: str = "",
    spark_driver_host: str = "", execution_mode: str | None = None, dag_id: str | None = None,
) -> dict[str, Any]:
    if execution_mode is not None:
        executor = execution_mode
    if dataset not in SOURCES:
        raise ValueError("Unknown dataset")
    selected_dag = PIPELINE_DAGS.get(pipeline)
    if selected_dag is None:
        raise ValueError("pipeline must be ingestion, silver, or gold")
    if dag_id is not None:
        if pipeline != "ingestion":
            raise ValueError("Custom DAG selection is supported for ingestion only")
        eligible = {item["dag_id"] for item in airflow_dags()["dags"]}
        if dag_id not in eligible:
            raise ValueError("DAG is not an eligible ingestion pipeline")
        selected_dag = dag_id
    if executor not in {"local", "spark"}:
        raise ValueError("executor must be local or spark")
    if pipeline == "ingestion" and executor != "local":
        raise ValueError("Spark execution is available for Silver and Gold processing")
    if executor == "spark":
        from thesis_ingest.processing.distributed import (
            validate_spark_driver_host,
            validate_spark_master,
        )
        spark_master = validate_spark_master(spark_master)
        if spark_master.startswith("spark://"):
            spark_driver_host = validate_spark_driver_host(spark_driver_host)
    base = airflow_api_v2_url()
    # Airflow 3's v2 schema requires logical_date to be present; null means
    # this manually triggered run has no scheduled logical timestamp.
    conf = {"dataset": dataset, "pipeline": pipeline, "executor": executor}
    if executor == "spark":
        conf["spark_master"] = spark_master
        conf["spark_driver_host"] = spark_driver_host
    payload = json.dumps({"logical_date": None, "conf": conf}).encode()
    return _airflow_json_request(f"{base}/dags/{quote(selected_dag, safe='')}/dagRuns", payload, "POST")


def airflow_dags() -> dict[str, Any]:
    """List built-in and explicitly tagged custom ingestion DAGs."""
    result = _airflow_json_request(f"{airflow_api_v2_url()}/dags?limit=1000")
    dags = []
    for item in result.get("dags", []):
        dag_id = item.get("dag_id")
        raw_tags = item.get("tags", [])
        tags = [tag.get("name", "") if isinstance(tag, dict) else str(tag) for tag in raw_tags]
        eligible = dag_id == PIPELINE_DAGS["ingestion"] or workbook.INGESTION_TAG in tags
        if eligible and isinstance(dag_id, str):
            dags.append({
                "dag_id": dag_id,
                "description": item.get("description") or "",
                "eligible": True,
                "tags": tags,
                "is_paused": bool(item.get("is_paused", False)),
            })
    return {"dags": dags}


def airflow_runs() -> dict[str, Any]:
    base = airflow_api_v2_url()
    runs = []
    dag_ids = list(PIPELINE_DAGS.values())
    for item in airflow_dags()["dags"]:
        if item["dag_id"] not in dag_ids:
            dag_ids.append(item["dag_id"])
    for dag_id in dag_ids:
        result = _airflow_json_request(f"{base}/dags/{dag_id}/dagRuns?limit=100")
        runs.extend({**run, "dag_id": dag_id} for run in result.get("dag_runs", []))
    runs.sort(key=lambda run: run.get("start_date") or run.get("logical_date") or "", reverse=True)
    return {"dag_runs": runs[:100]}


def airflow_task_instances(run_id: str, dag_id: str = "thesis_ingestion") -> dict[str, Any]:
    """Return Airflow task states for one run so the dashboard can show DAG progress."""
    if dag_id not in PIPELINE_DAGS.values() and dag_id not in {item["dag_id"] for item in airflow_dags()["dags"]}:
        raise ValueError("Unknown pipeline DAG")
    encoded_run_id = quote(run_id, safe="")
    url = (
        f"{airflow_api_v2_url()}/dags/{dag_id}/"
        f"dagRuns/{encoded_run_id}/taskInstances?limit=100"
    )
    return _airflow_json_request(url)


def dataset_records(dataset_id: str, limit: int = 100, offset: int = 0, search: str = "") -> dict[str, Any]:
    settings = get_settings()
    limit = min(max(limit, 1), 250)
    offset = max(offset, 0)
    with connect(settings.catalog_dsn) as conn:
        dataset = conn.execute(
            "SELECT dataset_id,name,modality,access_tier,source_version FROM catalog.dataset WHERE dataset_id=%s",
            (dataset_id,),
        ).fetchone()
        if not dataset:
            raise ValueError("Dataset not found")
        pattern = f"%{search}%"
        total = conn.execute(
            """SELECT count(*) FROM catalog.record r LEFT JOIN catalog.subject s ON s.subject_pk=r.subject_pk
               WHERE r.dataset_id=%s AND substr(r.source_record_id,1,1)<>'_'
                 AND (%s='' OR r.source_record_id ILIKE %s OR coalesce(s.source_subject_id,'') ILIKE %s)""",
            (dataset_id, search, pattern, pattern),
        ).fetchone()[0]
        records = conn.execute(
            """SELECT r.record_pk,r.source_record_id,s.source_subject_id,r.native_format,r.sampling_rate_hz,
                      r.duration_s,r.width_px,r.height_px,r.modality_attrs,
                      (SELECT count(*) FROM catalog.raw_file f WHERE f.record_pk=r.record_pk) file_count
               FROM catalog.record r LEFT JOIN catalog.subject s ON s.subject_pk=r.subject_pk
               WHERE r.dataset_id=%s AND substr(r.source_record_id,1,1)<>'_'
                 AND (%s='' OR r.source_record_id ILIKE %s OR coalesce(s.source_subject_id,'') ILIKE %s)
               ORDER BY r.source_record_id LIMIT %s OFFSET %s""",
            (dataset_id, search, pattern, pattern, limit, offset),
        ).fetchall()
    return {
        "dataset": dict(zip(("id", "name", "modality", "access_tier", "version"), dataset)),
        "total": total,
        "limit": limit,
        "offset": offset,
        "records": [
            {
                **dict(zip(("id", "subject", "format", "sampling_rate", "duration", "width", "height", "attributes", "file_count"), row[1:])),
                "ohif_study_uid": f"2.25.{row[0]}" if dataset[2] == "image" and row[3] == "png" else None,
            }
            for row in records
        ],
    }


def record_files(dataset_id: str, record_id: str) -> list[dict[str, Any]]:
    with connect(get_settings().catalog_dsn) as conn:
        rows = conn.execute(
            """SELECT file_role,storage_uri,size_bytes,sha256,source_url,source_checksum_verified
               FROM catalog.raw_file f
               JOIN catalog.record r ON r.record_pk=f.record_pk
               WHERE r.dataset_id=%s AND r.source_record_id=%s
               ORDER BY f.file_role,f.storage_uri""",
            (dataset_id, record_id),
        ).fetchall()
    return [dict(zip(("role", "uri", "bytes", "sha256", "source_url", "checksum_verified"), row)) for row in rows]


def layer_records(layer: str, dataset_id: str, limit: int = 100, offset: int = 0, search: str = "") -> dict[str, Any]:
    if layer not in {"silver", "gold"}:
        raise ValueError("Layer must be silver or gold")
    settings = get_settings()
    limit, offset = min(max(limit, 1), 250), max(offset, 0)
    with connect(settings.catalog_dsn) as conn:
        dataset = conn.execute("SELECT name,modality::text FROM catalog.dataset WHERE dataset_id=%s", (dataset_id,)).fetchone()
        if not dataset:
            raise ValueError("Dataset not found")
        if layer == "silver":
            count = conn.execute(
                """SELECT count(*) FROM (
                     SELECT DISTINCT recording_id FROM catalog.silver_entities
                     WHERE dataset_id=%s AND recording_id ILIKE %s AND qc_status<>'fail'
                   ) records""", (dataset_id, f"%{search}%"),
            ).fetchone()[0]
            if getattr(conn, "dialect", None) == "sqlite":
                latest_sql = """WITH ranked AS (
                       SELECT e.recording_id,e.patient_id,e.modality,e.fs_original,e.fs_silver,e.duration_s,
                              e.qc_status,e.qc_flags,e.processing_version,e.run_id,e.silver_path,
                              row_number() OVER (PARTITION BY e.recording_id ORDER BY e.processed_at DESC) AS row_num
                       FROM catalog.silver_entities e
                       WHERE e.dataset_id=%s AND e.recording_id ILIKE %s AND e.qc_status<>'fail'
                   ), latest AS (SELECT * FROM ranked WHERE row_num=1)
                   SELECT l.recording_id,l.patient_id,l.modality,l.fs_original,l.fs_silver,l.duration_s,
                          l.qc_status,l.qc_flags,l.processing_version,l.run_id,l.silver_path,
                          (SELECT f.storage_uri FROM catalog.raw_file f JOIN catalog.record r ON r.record_pk=f.record_pk
                           WHERE r.dataset_id=%s AND r.source_record_id=l.recording_id
                           ORDER BY CASE WHEN f.file_role IN ('image','audio','waveform','ppg_waveform') THEN 0 ELSE 1 END,f.file_role LIMIT 1) bronze_uri,
                          (SELECT g.gold_uri FROM catalog.gold_artifact g WHERE g.dataset_id=%s AND g.source_record_id=l.recording_id ORDER BY g.feature_version DESC LIMIT 1) gold_uri
                   FROM latest l ORDER BY l.recording_id LIMIT %s OFFSET %s"""
            else:
                latest_sql = """WITH latest AS (
                       SELECT DISTINCT ON (e.recording_id) e.recording_id,e.patient_id,e.modality,e.fs_original,
                              e.fs_silver,e.duration_s,e.qc_status,e.qc_flags,e.processing_version,e.run_id,
                              e.silver_path
                       FROM catalog.silver_entities e
                       WHERE e.dataset_id=%s AND e.recording_id ILIKE %s AND e.qc_status<>'fail'
                       ORDER BY e.recording_id,e.processed_at DESC
                   )
                   SELECT l.recording_id,l.patient_id,l.modality,l.fs_original,l.fs_silver,l.duration_s,
                          l.qc_status,l.qc_flags,l.processing_version,l.run_id,l.silver_path,
                          (SELECT f.storage_uri FROM catalog.raw_file f JOIN catalog.record r ON r.record_pk=f.record_pk
                           WHERE r.dataset_id=%s AND r.source_record_id=l.recording_id
                           ORDER BY CASE WHEN f.file_role IN ('image','audio','waveform','ppg_waveform') THEN 0 ELSE 1 END,f.file_role LIMIT 1) bronze_uri,
                          (SELECT g.gold_uri FROM catalog.gold_artifact g WHERE g.dataset_id=%s AND g.source_record_id=l.recording_id ORDER BY g.feature_version DESC LIMIT 1) gold_uri
                   FROM latest l ORDER BY l.recording_id LIMIT %s OFFSET %s"""
            rows = conn.execute(
                latest_sql, (dataset_id, f"%{search}%", dataset_id, dataset_id, limit, offset),
            ).fetchall()
            records = []
            for row in rows:
                record_id, patient_id, _modality, fs_original, fs_silver, duration, qc_status, qc_flags, version, run_id, image_path, bronze_uri, gold_uri = row
                silver_uri = image_path or f"silver://{dataset_id}/tables/versions/{version}/runs/{run_id}/silver_records.parquet"
                records.append({
                    "id": record_id, "subject": patient_id, "silver_uri": silver_uri,
                    "version": version, "metadata": {"sampling_rate_hz": fs_silver,
                        "sampling_rate_original_hz": fs_original, "duration_s": duration,
                        "qc_status": qc_status, "qc_flags": qc_flags},
                    "bronze_uri": bronze_uri, "gold_uri": gold_uri, "gold_image_uri": None,
                    "feature_schema": {},
                })
            return {"dataset": {"id": dataset_id, "name": dataset[0], "modality": dataset[1]},
                    "total": count, "records": records}
        count = conn.execute(
            "SELECT count(DISTINCT source_record_id) FROM catalog.gold_artifact WHERE dataset_id=%s AND source_record_id ILIKE %s AND source_record_id<>'_metadata'",
            (dataset_id, f"%{search}%"),
        ).fetchone()[0]
        rows = conn.execute(
            """SELECT g.source_record_id,s.source_subject_id,g.silver_uri,g.gold_uri,g.feature_version,g.feature_schema,g.labels,g.split,
                      (SELECT f.storage_uri FROM catalog.raw_file f JOIN catalog.record r ON r.record_pk=f.record_pk
                       WHERE r.dataset_id=g.dataset_id AND r.source_record_id=g.source_record_id
                       ORDER BY CASE WHEN f.file_role IN ('image','audio','waveform','ppg_waveform') THEN 0 ELSE 1 END,f.file_role LIMIT 1) bronze_uri
               FROM (SELECT *, row_number() OVER (PARTITION BY source_record_id ORDER BY created_at DESC, gold_pk DESC) AS ranking
                     FROM catalog.gold_artifact WHERE dataset_id=%s AND source_record_id ILIKE %s AND source_record_id<>'_metadata') g LEFT JOIN catalog.silver_record sr
                 ON sr.dataset_id=g.dataset_id AND sr.source_record_id=g.source_record_id AND sr.processing_version=g.feature_version
               LEFT JOIN catalog.subject s ON s.subject_pk=sr.subject_pk
               WHERE g.ranking=1
               ORDER BY g.source_record_id,g.feature_version DESC LIMIT %s OFFSET %s""",
            (dataset_id, f"%{search}%", limit, offset),
        ).fetchall()
        records = []
        for r in rows:
            schema = r[5] if isinstance(r[5], dict) else {}
            model_image = schema.get("model_image_path")
            records.append({"id": r[0], "subject": r[1], "silver_uri": r[2], "gold_uri": r[3], "version": r[4], "feature_schema": schema, "labels": r[6], "split": r[7], "bronze_uri": r[8], "gold_image_uri": f"gold://{dataset_id}/{model_image}" if model_image else None})
    return {"dataset":{"id":dataset_id,"name":dataset[0],"modality":dataset[1]},"total":count,"records":records}


def layer_file_path(layer: str, dataset_id: str, uri: str) -> Path:
    if layer not in {"silver", "gold"}:
        raise ValueError("Layer must be silver or gold")
    parsed = urlsplit(uri)
    decoded_path = unquote(parsed.path)
    if parsed.scheme != layer or parsed.netloc != dataset_id or "\\" in decoded_path or not decoded_path.startswith("/") or decoded_path.startswith("//"):
        raise ValueError("Artifact URI does not match the selected layer and dataset")
    relative = Path(decoded_path[1:])
    if relative.is_absolute() or not relative.parts or any(part in {"", ".", ".."} for part in relative.parts):
        raise ValueError("Invalid artifact path")
    with connect(get_settings().catalog_dsn) as conn:
        if layer == "silver":
            row = conn.execute(
                """SELECT 1 FROM catalog.silver_entities WHERE dataset_id=%s AND silver_path=%s LIMIT 1""",
                (dataset_id, uri),
            ).fetchone()
            if not row:
                row = conn.execute(
                    """SELECT 1 FROM catalog.silver_entities WHERE dataset_id=%s
                       AND 'silver://'||dataset_id||'/tables/versions/'||processing_version||'/runs/'||run_id::text||'/silver_records.parquet'=%s
                       LIMIT 1""", (dataset_id, uri),
                ).fetchone()
        else:
            row = conn.execute("SELECT 1 FROM catalog.gold_artifact WHERE dataset_id=%s AND gold_uri=%s LIMIT 1", (dataset_id, uri)).fetchone()
        if not row and layer == "gold":
            row = conn.execute("SELECT 1 FROM catalog.gold_artifact WHERE dataset_id=%s AND 'gold://'||dataset_id||'/'||(feature_schema->>'model_image_path')=%s LIMIT 1", (dataset_id, uri)).fetchone()
    if not row:
        raise ValueError("Artifact is not registered for this dataset")
    storage = make_layer_storage(get_settings(), layer)
    uri = f"{layer}://{dataset_id}/{relative.as_posix()}"
    path = storage.resolve(uri).resolve(strict=True)
    table_directory = layer == "silver" and path.name == "silver_records.parquet" and path.is_dir()
    if not storage.contains_dataset(path, dataset_id) or (not path.is_file() and not table_directory):
        raise ValueError("Artifact path is outside its configured layer root")
    return path


def layer_signal_preview(dataset_id: str, record_id: str, segment: int = 0) -> dict[str, Any]:
    with connect(get_settings().catalog_dsn) as conn:
        row = conn.execute(
            """SELECT processing_version,run_id,fs_silver,channel_name FROM catalog.silver_entities
               WHERE dataset_id=%s AND recording_id=%s AND modality IN ('ppg','audio') AND qc_status<>'fail'
               ORDER BY processed_at DESC LIMIT 1""",
            (dataset_id, record_id),
        ).fetchone()
    if not row:
        raise ValueError("Silver signal artifact not found")
    uri = f"silver://{dataset_id}/tables/versions/{row[0]}/runs/{row[1]}/silver_records.parquet"
    path = layer_file_path("silver", dataset_id, uri)
    try:
        import pyarrow.dataset as ds
    except ImportError as exc:
        raise RuntimeError("Install project dependencies with `uv sync` to preview Silver Parquet data") from exc
    table = ds.dataset(path, format="parquet").to_table(
        columns=["signal", "channel_name", "fs_silver", "duration_s"],
        filter=ds.field("recording_id") == record_id,
    )
    if table.num_rows == 0:
        raise ValueError("No Silver signal rows were found for this recording")
    if not 0 <= segment < table.num_rows:
        raise ValueError("Invalid signal segment")
    values = table["signal"][segment].values
    fs = float(table["fs_silver"][segment].as_py() or row[2] or 1.0)
    channel = table["channel_name"][segment].as_py() or row[3] or "signal"
    # Preserve consecutive samples so long tracks do not alias into a false waveform.
    samples = [{"t": i / fs, channel: value} for i, value in enumerate(values.slice(0, 2000).to_pylist())]
    return {"format": "parquet", "sampling_rate": fs, "channels": [channel], "samples": samples,
            "segments": table.num_rows, "total": len(values)}


def gold_feature_preview(dataset_id: str, uri: str, segment: int = 0) -> dict[str, Any]:
    with connect(get_settings().catalog_dsn) as conn:
        row = conn.execute("SELECT feature_schema FROM catalog.gold_artifact WHERE dataset_id=%s AND gold_uri=%s",
                           (dataset_id, uri)).fetchone()
    if not row:
        raise ValueError("Unknown Gold artifact")
    schema = row[0] or {}
    files = schema.get("signal_feature_artifacts") or {}
    names = sorted(files, key=lambda key: (len(key), key)) or ["features"]
    if not 0 <= segment < len(names):
        raise ValueError("Invalid feature segment")
    if files:
        relative = files[names[segment]]
        storage = make_layer_storage(get_settings(), "gold")
        path = storage.resolve(storage.uri(dataset_id, relative)).resolve(strict=True)
        if not storage.contains_dataset(path, dataset_id):
            raise ValueError("Invalid feature path")
    else:
        path = layer_file_path("gold", dataset_id, uri)
    if path.suffix.lower() != ".csv":
        raise ValueError("This artifact has no CSV features")
    with path.open(newline="", encoding="utf-8-sig") as handle:
        reader = csv.reader(handle)
        columns = next(reader, [])
        rows = list(islice(reader, 51))
    return {"columns": columns, "rows": rows[:50], "more": len(rows) > 50,
            "segments": len(names), "name": names[segment]}


def _catalog_file_path(dataset_id: str, uri: str) -> tuple[Path, str, str]:
    """Resolve a preview only after confirming that the URI belongs to this catalog dataset."""
    with connect(get_settings().catalog_dsn) as conn:
        row = conn.execute(
            "SELECT native_format,file_role FROM catalog.v_raw_files WHERE dataset_id=%s AND storage_uri=%s",
            (dataset_id, uri),
        ).fetchone()
    if not row:
        raise ValueError("File is not registered for this dataset")
    storage = make_storage(get_settings())
    resolved = storage.resolve(uri).resolve(strict=True)
    if not storage.contains_dataset(resolved, dataset_id):
        raise ValueError("Preview path escapes the configured bronze and fallback roots")
    if not resolved.is_file():
        raise ValueError("Catalog file is not a regular file")
    return resolved, row[0], row[1]


def signal_preview(dataset_id: str, record_id: str) -> dict[str, Any]:
    """Return a bounded signal preview as JSON, decoding WFDB or delimited text files."""
    settings = get_settings()
    vital_track: dict[str, str] | None = None
    vital_case: dict[str, str] | None = None
    if dataset_id == "vitaldb":
        match = re.fullmatch(r"case(?P<case>\d+)_(?P<tid>[^/]+)", record_id)
        if not match:
            raise ValueError("VitalDB record ID does not contain its case and track IDs")
        storage = make_storage(settings)
        trks_uri = storage.uri("vitaldb", "meta/trks.csv")
        try:
            trks_path = storage.resolve(trks_uri)
        except FileNotFoundError as exc:
            raise FileNotFoundError("Missing VitalDB track manifest in bucket and local Bronze storage") from exc
        with trks_path.open(newline="", encoding="utf-8-sig", errors="replace") as stream:
            track_rows = csv.DictReader(stream)
            vital_track = next(
                (item for item in track_rows
                 if item.get("caseid") == match.group("case")
                 and item.get("tid") == match.group("tid")
                 and item.get("tname") == "SNUADC/PLETH"),
                None,
            )
        if vital_track is None:
            raise ValueError(f"VitalDB track {match.group('tid')} for case {match.group('case')} is not listed as SNUADC/PLETH in trks.csv")
        try:
            cases_path = storage.resolve(storage.uri("vitaldb", "meta/cases.csv"))
        except FileNotFoundError:
            cases_path = None
        if cases_path is not None:
            with cases_path.open(newline="", encoding="utf-8-sig", errors="replace") as stream:
                case = next((item for item in csv.DictReader(stream)
                             if item.get("caseid") == match.group("case")), None)
            if case:
                visible_fields = ("age", "sex", "height", "weight", "bmi", "asa", "department", "optype", "approach", "ane_type")
                vital_case = {key: case[key] for key in visible_fields if case.get(key) not in (None, "")}
    with connect(settings.catalog_dsn) as conn:
        row = conn.execute(
            """SELECT r.sampling_rate_hz, r.duration_s
               FROM catalog.record r WHERE r.dataset_id=%s AND r.source_record_id=%s""",
            (dataset_id, record_id),
        ).fetchone()
    if not row:
        raise ValueError("Record not found")
    sampling_rate = float(row[0]) if row[0] is not None else None
    files = record_files(dataset_id, record_id)
    resolved: list[tuple[dict[str, Any], Path]] = []
    storage = make_storage(settings)
    for file in files:
        try:
            path = storage.resolve(file["uri"]).resolve(strict=True)
            if not storage.contains_dataset(path, dataset_id) or not path.is_file():
                raise ValueError("Catalog file is outside configured Bronze and fallback roots")
        except (OSError, ValueError) as exc:
            logger.warning("Preview data is missing for %s/%s: %s", dataset_id, record_id, exc)
            raise FileNotFoundError(f"Missing data for {dataset_id}/{record_id}: {exc}") from exc
        resolved.append((file, path))
    header_roles = ("ppg_header", "header", "ecg_header", "acc_header")
    header = next(
        (p for role in header_roles for f, p in resolved
         if f["role"] == role and p.suffix.lower() == ".hea"),
        None,
    )
    if header:
        try:
            import wfdb

            stem = header.with_suffix("")
            desired_samples = min(3000, max(1, int((sampling_rate or 125) * 20)))
            header_tokens = header.read_text(errors="replace").splitlines()[0].split()
            published_samples = int(header_tokens[3]) if len(header_tokens) > 3 else desired_samples
            sample_count = min(desired_samples, max(1, published_samples))
            record = wfdb.rdrecord(str(stem), sampfrom=0, sampto=sample_count, physical=True)
            channels = list(record.sig_name or [f"channel_{i+1}" for i in range(record.n_sig)])[:8]
            matrix = record.p_signal
            fs = float(record.fs)
            samples = [
                {"t": i / fs, **{channels[j]: _finite(matrix[i][j]) for j in range(len(channels))}}
                for i in range(len(matrix))
            ]
            return {"format": "wfdb", "sampling_rate": fs, "channels": channels,
                    "samples": samples, "signal_role": "ppg" if header.suffix.lower() == ".hea" and any(f["role"] == "ppg_header" and p == header for f, p in resolved) else None}
        except Exception as exc:
            raise ValueError(f"Could not decode WFDB signal preview: {exc}") from exc
    candidates = [(f, p) for f, p in resolved
                  if p.suffix.lower() in {".csv", ".gz", ".txt"}
                  and f["role"] in {"waveform", "waveform_csv", "ppg_waveform"}]
    if vital_track:
        # Use the track ID declared by VitalDB's trks.csv, preferring the
        # registered file whose basename carries that ID.
        candidates.sort(key=lambda item: item[1].stem.endswith(vital_track["tid"]), reverse=True)
    signal_file = candidates[0][1] if candidates else None
    if not signal_file:
        raise ValueError("No supported signal waveform file is available for this record")
    with signal_file.open("rb") as probe:
        compressed = probe.read(2) == b"\x1f\x8b"
    opener = gzip.open if compressed else open
    with opener(signal_file, "rt", newline="", errors="replace") as stream:
        reader = csv.reader(stream)
        first = next(reader, None)
        if not first:
            raise ValueError("Signal file is empty")
        def is_number(value: str) -> bool:
            try:
                return math.isfinite(float(value.strip()))
            except (ValueError, AttributeError):
                return False
        has_header = not any(is_number(value) for value in first)
        names = [value.strip() or f"column_{i+1}" for i, value in enumerate(first)] if has_header else [f"channel_{i+1}" for i in range(len(first))]
        first_row = next(reader, None) if has_header else first
        time_col = next((i for i, name in enumerate(names) if name.lower() in {"time", "timestamp", "seconds", "t"}), None)
        if first_row is None:
            return {"format": "csv", "sampling_rate": sampling_rate, "channels": [], "samples": []}
        numeric_candidates = [i for i, value in enumerate(first_row) if is_number(value) and i != time_col]
        if vital_track and numeric_candidates:
            desired_name = vital_track.get("tname", "").strip().lower()
            matching = [i for i in numeric_candidates if names[i].strip().lower() == desired_name]
            # Each VitalDB track response contains the requested waveform. If
            # its CSV column uses a generic label, keep its first value column.
            candidates = matching or numeric_candidates[:1]
        else:
            candidates = numeric_candidates[:8]
        channels = [names[i] for i in candidates]
        rows: list[dict[str, float | None]] = []
        def append_row(values: list[str], index: int) -> None:
            if not values:
                return
            try:
                t = float(values[time_col]) if time_col is not None and time_col < len(values) else index / (sampling_rate or 1)
            except ValueError:
                t = index / (sampling_rate or 1)
            t = _finite(t)
            if t is None:
                t = index / (sampling_rate or 1)
            point: dict[str, float | None] = {"t": t}
            for col, name in zip(candidates, channels):
                point[name] = _finite(float(values[col])) if col < len(values) and is_number(values[col]) else None
            rows.append(point)
        index = 0
        append_row(first_row, index)
        index += 1
        for values in reader:
            append_row(values, index)
            index += 1
            if index >= 12000:
                break
    stride = max(1, math.ceil(len(rows) / 2000))
    result = {"format": "csv.gz" if compressed else "csv", "sampling_rate": sampling_rate,
              "channels": channels, "samples": rows[::stride]}
    if vital_track:
        result["track_id"] = vital_track["tid"]
        result["track_name"] = vital_track["tname"]
        result["case_id"] = vital_track["caseid"]
        result["case_info"] = vital_case or {}
    return result


def _finite(value: float) -> float | None:
    return value if math.isfinite(value) else None


def _record_pk_from_dicom_uid(value: str) -> int | None:
    match = re.fullmatch(r"2\.25\.(\d+)(?:\.1(?:\.1)?)?", value)
    return int(match.group(1)) if match else None


def _dicom_png_record(study_uid: str) -> dict[str, Any] | None:
    record_pk = _record_pk_from_dicom_uid(study_uid)
    if record_pk is None:
        return None
    with connect(get_settings().catalog_dsn) as conn:
        row = conn.execute(
            """SELECT r.dataset_id,r.source_record_id,s.source_subject_id,r.modality_attrs,
                      f.storage_uri
               FROM catalog.record r
               LEFT JOIN catalog.subject s ON s.subject_pk=r.subject_pk
               JOIN catalog.raw_file f ON f.record_pk=r.record_pk AND f.file_role='image'
               WHERE r.record_pk=%s AND r.dataset_id='nih_cxr14' AND r.native_format='png'
               LIMIT 1""",
            (record_pk,),
        ).fetchone()
    if not row:
        return None
    path, _, _ = _catalog_file_path(row[0], row[4])
    from PIL import Image as PILImage

    with PILImage.open(path) as image:
        grayscale = image.convert("L")
        width, height = grayscale.size
        pixels = grayscale.tobytes()
    study_uid = f"2.25.{record_pk}"
    series_uid = f"{study_uid}.1"
    instance_uid = f"{series_uid}.1"
    from pydicom.dataset import FileDataset, FileMetaDataset
    from pydicom.uid import ExplicitVRLittleEndian, SecondaryCaptureImageStorage

    file_meta = FileMetaDataset()
    file_meta.TransferSyntaxUID = ExplicitVRLittleEndian
    file_meta.MediaStorageSOPClassUID = SecondaryCaptureImageStorage
    file_meta.MediaStorageSOPInstanceUID = instance_uid
    dicom = FileDataset(None, {}, file_meta=file_meta, preamble=b"\0" * 128)
    dicom.SOPClassUID = SecondaryCaptureImageStorage
    dicom.SOPInstanceUID = instance_uid
    dicom.StudyInstanceUID = study_uid
    dicom.SeriesInstanceUID = series_uid
    dicom.PatientID = str(row[2] or "")
    dicom.PatientName = ""
    dicom.Modality = "OT"
    dicom.StudyID = str(row[1])[:16]
    dicom.StudyDescription = "NIH Chest X-ray preview"
    dicom.SeriesNumber = 1
    dicom.SeriesDescription = "PNG image rendered as Secondary Capture"
    dicom.InstanceNumber = 1
    dicom.SamplesPerPixel = 1
    dicom.PhotometricInterpretation = "MONOCHROME2"
    dicom.Rows = height
    dicom.Columns = width
    dicom.BitsAllocated = 8
    dicom.BitsStored = 8
    dicom.HighBit = 7
    dicom.PixelRepresentation = 0
    dicom.PixelData = pixels
    dicom.is_little_endian = True
    dicom.is_implicit_VR = False
    buffer = io.BytesIO()
    dicom.save_as(buffer, enforce_file_format=True)
    metadata = {
        "00080016": {"vr": "UI", "Value": [str(SecondaryCaptureImageStorage)]},
        "00080018": {"vr": "UI", "Value": [instance_uid]},
        "00080060": {"vr": "CS", "Value": ["OT"]},
        "00081030": {"vr": "LO", "Value": ["NIH Chest X-ray preview"]},
        "0008103E": {"vr": "LO", "Value": ["PNG image rendered as Secondary Capture"]},
        "00100010": {"vr": "PN", "Value": [{"Alphabetic": ""}]},
        "00100020": {"vr": "LO", "Value": [str(row[2] or "")]},
        "0020000D": {"vr": "UI", "Value": [study_uid]},
        "00200010": {"vr": "SH", "Value": [str(row[1])[:16]]},
        "0020000E": {"vr": "UI", "Value": [series_uid]},
        "00200011": {"vr": "IS", "Value": ["1"]},
        "00200013": {"vr": "IS", "Value": ["1"]},
        "00201206": {"vr": "IS", "Value": ["1"]},
        "00201208": {"vr": "IS", "Value": ["1"]},
        "00201209": {"vr": "IS", "Value": ["1"]},
        "00280002": {"vr": "US", "Value": [1]},
        "00280004": {"vr": "CS", "Value": ["MONOCHROME2"]},
        "00280008": {"vr": "IS", "Value": ["1"]},
        "00280010": {"vr": "US", "Value": [height]},
        "00280011": {"vr": "US", "Value": [width]},
        "00280030": {"vr": "DS", "Value": ["1", "1"]},
        "00280100": {"vr": "US", "Value": [8]},
        "00280101": {"vr": "US", "Value": [8]},
        "00280102": {"vr": "US", "Value": [7]},
        "00280103": {"vr": "US", "Value": [0]},
        "7FE00010": {"vr": "OB", "BulkDataURI": f"/dicom-web/studies/{study_uid}/series/{series_uid}/instances/{instance_uid}/bulkdata/7FE00010"},
    }
    return {"record_pk": record_pk, "record_id": row[1], "patient_id": row[2], "study_uid": study_uid, "series_uid": series_uid, "instance_uid": instance_uid, "width": width, "height": height, "pixels": pixels, "dicom": buffer.getvalue(), "metadata": metadata}


class Handler(BaseHTTPRequestHandler):
    @staticmethod
    def _json_default(value: Any) -> Any:
        if isinstance(value, Decimal):
            return int(value) if value == value.to_integral_value() else float(value)
        if isinstance(value, UUID):
            return str(value)
        if hasattr(value, "isoformat"):
            return value.isoformat()
        raise TypeError(f"Cannot serialize {type(value).__name__} to JSON")

    def _send(self, status: int, body: Any) -> None:
        data = json.dumps(body, default=self._json_default).encode()
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Access-Control-Allow-Origin", self._cors_origin())
            self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Accept, Content-Type, Range")
            self.end_headers()
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            # Browsers and Vite may close a request during reload/navigation.
            # The client is gone, so there is no error response to send.
            return

    def _send_bytes(self, status: int, body: bytes, content_type: str) -> None:
        try:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Access-Control-Allow-Origin", self._cors_origin())
            self.send_header("Access-Control-Allow-Methods", "GET, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Accept, Content-Type, Range")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            return

    def _cors_origin(self) -> str:
        origin = self.headers.get("Origin", "")
        allowed_origins = {
            "http://localhost:3000",
            "http://127.0.0.1:3000",
            "http://localhost:5173",
            "http://127.0.0.1:5173",
            "tauri://localhost",
            "http://tauri.localhost",
            "https://tauri.localhost",
        }
        if origin in allowed_origins:
            return origin
        # A phone/tablet loading OHIF from the dashboard host's private LAN IP
        # requests DICOM through Vite's proxy. Allow only local HTTP origins on
        # the known frontend/viewer ports; never reflect arbitrary origins.
        try:
            parsed = urlsplit(origin)
            address = ipaddress.ip_address(parsed.hostname or "")
            if parsed.scheme == "http" and address.is_private and parsed.port in {3000, 5173}:
                return origin
        except ValueError:
            pass
        return "null"

    def _send_dicomweb(self, status: int, body: Any) -> None:
        self._send_bytes(status, json.dumps(body, separators=(",", ":")).encode(), "application/dicom+json; charset=utf-8")

    def _handle_dicomweb(self, parsed: Any) -> None:
        parts = [unquote(part) for part in parsed.path.split("/") if part]
        params = parse_qs(parsed.query)
        if len(parts) == 2 and parts[1] == "studies":
            requested_uid = params.get("StudyInstanceUID", [""])[0]
            if not requested_uid:
                self._send_dicomweb(200, [])
                return
            image = _dicom_png_record(requested_uid)
            self._send_dicomweb(200, [image["metadata"]] if image else [])
            return
        if len(parts) < 3 or parts[1] != "studies":
            self._send_dicomweb(404, [])
            return
        image = _dicom_png_record(parts[2])
        if not image:
            self._send_dicomweb(404, [])
            return
        if len(parts) == 4 and parts[3] == "metadata":
            self._send_dicomweb(200, [image["metadata"]])
            return
        if len(parts) == 4 and parts[3] == "series":
            series = {**image["metadata"], "0020000E": {"vr": "UI", "Value": [image["series_uid"]]}}
            self._send_dicomweb(200, [series])
            return
        if len(parts) == 6 and parts[3] == "series" and parts[5] == "instances":
            self._send_dicomweb(200, [image["metadata"]])
            return
        if len(parts) == 7 and parts[3] == "series" and parts[5] == "instances" and parts[6] == image["instance_uid"]:
            self._send_bytes(200, image["dicom"], "application/dicom")
            return
        if len(parts) == 8 and parts[3] == "series" and parts[5] == "instances" and parts[6] == image["instance_uid"] and parts[7] == "metadata":
            self._send_dicomweb(200, [image["metadata"]])
            return
        if len(parts) == 9 and parts[3] == "series" and parts[5] == "instances" and parts[6] == image["instance_uid"]:
            if parts[7] == "frames" and parts[8] == "1":
                boundary = "thesisFrameBoundary"
                location = f"/dicom-web/studies/{image['study_uid']}/series/{image['series_uid']}/instances/{image['instance_uid']}/frames/1"
                payload = (f"--{boundary}\r\nContent-Type: application/octet-stream\r\nContent-Location: {location}\r\n\r\n".encode()
                           + image["pixels"] + f"\r\n--{boundary}--\r\n".encode())
                self._send_bytes(200, payload, f'multipart/related; type="application/octet-stream"; boundary="{boundary}"')
                return
            if parts[7] == "bulkdata" and parts[8] == "7FE00010":
                self._send_bytes(200, image["pixels"], "application/octet-stream")
                return
        self._send_dicomweb(404, [])

    def _send_preview_file(self, path: Path) -> None:
        suffix = path.suffix.lower()
        content_type = {".png": "image/png", ".wav": "audio/wav", ".flac": "audio/flac", ".hea": "text/plain; charset=utf-8", ".txt": "text/plain; charset=utf-8", ".csv": "text/csv; charset=utf-8"}.get(suffix)
        if not content_type:
            self._send(415, {"error": "Dashboard preview supports PNG, WAV, CSV, TXT and WFDB header files."})
            return
        size = path.stat().st_size
        range_header = self.headers.get("Range")
        start, end, status = 0, size - 1, 200
        if range_header and range_header.startswith("bytes="):
            try:
                first, last = range_header[6:].split("-", 1)
                start = int(first) if first else max(0, size - int(last))
                end = int(last) + start if first and last else size - 1
                end = min(end, size - 1)
                if start < 0 or start >= size or end < start:
                    raise ValueError
                status = 206
            except ValueError:
                self.send_response(416)
                self.send_header("Content-Range", f"bytes */{size}")
                self.end_headers()
                return
        length = max(0, end - start + 1)
        try:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(length))
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Cache-Control", "private, max-age=60")
            self.send_header("X-Content-Type-Options", "nosniff")
            if status == 206:
                self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
            self.end_headers()
            with path.open("rb") as stream:
                stream.seek(start)
                remaining = length
                while remaining:
                    chunk = stream.read(min(64 * 1024, remaining))
                    if not chunk:
                        break
                    self.wfile.write(chunk)
                    remaining -= len(chunk)
        except (BrokenPipeError, ConnectionResetError):
            return

    def _send_run_artifact(self, path: Path) -> None:
        content_type = {".json": "application/json", ".joblib": "application/octet-stream",
                        ".csv": "text/csv; charset=utf-8", ".txt": "text/plain; charset=utf-8"}.get(
                            path.suffix.lower(), "application/octet-stream")
        try:
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(path.stat().st_size))
            self.send_header("Content-Disposition", f'attachment; filename="{path.name}"')
            self.send_header("Cache-Control", "private, no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            with path.open("rb") as stream:
                while chunk := stream.read(1024 * 1024):
                    self.wfile.write(chunk)
        except (BrokenPipeError, ConnectionResetError):
            return

    def _project_request(self, method, path):
        from thesis_ingest.projects.api import dispatch

        shared = os.getenv("PIPELINE_SHARED") == "1"
        if not shared and path.startswith(("/api/projects", "/api/workbook", "/api/settings")):
            peer = self.headers.get("X-Dashboard-Peer", "127.0.0.1")
            if peer not in {"127.0.0.1", "::1", "::ffff:127.0.0.1"}:
                self._send(403, {"error": "Code editing requires a local connection"})
                return True
        if (shared or path != "/api/settings") and path != "/api/projects" and not path.startswith("/api/projects/"):
            if shared and path != "/api/health":
                self._send(403, {"error": "Only project routes are enabled in shared mode"})
                return True
            return False
        try:
            if not shared and not workbook.api_is_loopback():
                raise PermissionError("Trusted projects require a loopback API")
            body = {}
            if method == "POST":
                if self.headers.get("Content-Type", "").split(";")[0] != "application/json":
                    raise ValueError("Expected application/json")
                origin = self.headers.get("Origin")
                if origin and not shared and origin not in {
                    "http://localhost:5173", "http://127.0.0.1:5173",
                    "tauri://localhost", "http://tauri.localhost", "https://tauri.localhost",
                }:
                    raise PermissionError("Untrusted project origin")
                length = int(self.headers.get("Content-Length", "0"))
                if not 0 < length <= 2_000_000:
                    raise ValueError("Invalid project request size")
                body = json.loads(self.rfile.read(length))
            if path == "/api/settings":
                with _token_lock:
                    if method == "POST":
                        dashboard_settings.save(body)
                        _invalidate_airflow_token(_airflow_token)
                    result = dashboard_settings.public_settings()
                self._send(200, result)
            else:
                self._send(200, dispatch(method, path, body, self.headers))
        except PermissionError as exc:
            self._send(403, {"error": str(exc)})
        except FileNotFoundError:
            self._send(404, {"error": "Project file unavailable"})
        except (ValueError, RecursionError) as exc:
            self._send(400, {"error": str(exc)})
        except (*CATALOG_ERRORS, RuntimeError, OSError) as exc:
            logger.exception("Project request failed")
            self._send(503, {"error": "Project service unavailable" if shared else str(exc)})
        return True

    def do_GET(self) -> None:
        parsed = urlsplit(self.path)
        if self._project_request("GET", parsed.path):
            return
        query = parse_qs(parsed.query)
        if parsed.path.startswith("/dicom-web/") or parsed.path == "/dicom-web":
            try:
                self._handle_dicomweb(parsed)
            except (*CATALOG_ERRORS, OSError, ValueError) as exc:
                logger.exception("Local DICOMweb image request failed")
                self._send_dicomweb(500, {"error": str(exc)})
        elif parsed.path.startswith("/api/ml/"):
            try:
                from thesis_ingest import ml
                handle = ml.handle
                route = parsed.path.removeprefix("/api/ml/")
                if route == "agents" or route.startswith("agents/"):
                    from thesis_ingest.ml.agents import handle as handle_agents
                    self._send(200, handle_agents("GET", route, {k: v[0] for k, v in query.items()}, ml.ROOT))
                elif route.startswith("runs/") and "/files/" in route:
                    run_id, filename = route.removeprefix("runs/").split("/files/", 1)
                    from thesis_ingest.ml import _run_path, _safe_artifact
                    artifact = _safe_artifact(_run_path(unquote(run_id)), unquote(filename))
                    self._send_run_artifact(artifact)
                else:
                    self._send(200, handle("GET", route, {k: v[0] for k, v in query.items()}))
            except (ValueError, KeyError) as exc:
                self._send(400, {"error": str(exc)})
            except FileNotFoundError as exc:
                self._send(404, {"error": str(exc)})
            except (*CATALOG_ERRORS, RuntimeError, OSError) as exc:
                logger.exception("AI/ML read failed")
                self._send(503, {"error": str(exc)})
        elif parsed.path == "/api/health":
            self._send(200, {"ok": True})
        elif parsed.path == "/api/airflow/dags":
            try:
                self._send(200, airflow_dags())
            except (RuntimeError, OSError, json.JSONDecodeError) as exc:
                self._send(503, {"error": str(exc)})
        elif parsed.path == "/api/workbook/dags":
            if not workbook.api_is_loopback():
                self._send(403, {"error": "Workbook is available only when the dashboard API binds to loopback."})
            else:
                self._send(200, {"dags": workbook.files()})
        elif parsed.path.startswith("/api/workbook/dags/"):
            if not workbook.api_is_loopback():
                self._send(403, {"error": "Workbook is available only when the dashboard API binds to loopback."})
            else:
                try:
                    dag_id = unquote(parsed.path.removeprefix("/api/workbook/dags/").strip("/"))
                    self._send(200, workbook.read_dag(dag_id))
                except FileNotFoundError as exc:
                    self._send(404, {"error": str(exc)})
                except ValueError as exc:
                    self._send(400, {"error": str(exc)})
        elif parsed.path == "/api/workbook/files":
            if not workbook.api_is_loopback():
                self._send(403, {"error": "Workbook is available only when the dashboard API binds to loopback."})
            else:
                try:
                    name = query.get("path", [None])[0]
                    self._send(200, workbook.read_file(name) if name else {"files": workbook.files()})
                except FileNotFoundError as exc:
                    self._send(404, {"error": str(exc)})
                except ValueError as exc:
                    self._send(400, {"error": str(exc)})
        elif parsed.path.startswith("/api/airflow/runs/") and parsed.path.endswith("/tasks"):
            try:
                run_id = unquote(parsed.path.removeprefix("/api/airflow/runs/").removesuffix("/tasks").strip("/"))
                if not run_id:
                    raise ValueError("DAG run ID is required")
                dag_id = query.get("dag_id", ["thesis_ingestion"])[0]
                self._send(200, airflow_task_instances(run_id, dag_id))
            except (RuntimeError, OSError, json.JSONDecodeError, ValueError) as exc:
                self._send(503, {"error": str(exc)})
        elif parsed.path == "/api/airflow/runs":
            try:
                self._send(200, airflow_runs())
            except (RuntimeError, OSError, json.JSONDecodeError) as exc:
                self._send(503, {"error": str(exc)})
        elif parsed.path == "/api/overview":
            try:
                payload = overview()
            except (*CATALOG_ERRORS, ValueError, OSError) as exc:
                self._send(503, {"error": str(exc)})
            else:
                self._send(200, payload)
        elif parsed.path == "/api/silver/datasets":
            from thesis_ingest.silver.service import dataset_registry
            self._send(200, {"datasets": dataset_registry()})
        elif parsed.path.startswith("/api/datasets/"):
            parts = [unquote(part) for part in parsed.path.split("/") if part]
            try:
                if len(parts) == 4 and parts[3] == "records":
                    limit = int(query.get("limit", ["100"])[0])
                    offset = int(query.get("offset", ["0"])[0])
                    search = query.get("q", [""])[0][:120]
                    self._send(200, dataset_records(parts[2], limit, offset, search))
                elif len(parts) == 6 and parts[3] == "records" and parts[5] == "files":
                    self._send(200, {"files": record_files(parts[2], parts[4])})
                else:
                    self._send(404, {"error": "Not found"})
            except (*CATALOG_ERRORS, OSError) as exc:
                self._send(503, {"error": str(exc)})
            except (ValueError, IndexError) as exc:
                self._send(400, {"error": str(exc)})
        elif parsed.path.startswith("/api/layers/"):
            parts = [unquote(part) for part in parsed.path.split("/") if part]
            try:
                if len(parts) == 5 and parts[3] == "datasets" and parts[4]:
                    limit = int(query.get("limit", ["100"])[0])
                    offset = int(query.get("offset", ["0"])[0])
                    search = query.get("q", [""])[0][:120]
                    self._send(200, layer_records(parts[2], parts[4], limit, offset, search))
                else:
                    self._send(404, {"error": "Not found"})
            except (*CATALOG_ERRORS, OSError) as exc:
                self._send(503, {"error": str(exc)})
            except (ValueError, IndexError) as exc:
                self._send(400, {"error": str(exc)})
        elif parsed.path == "/api/preview/layer-file":
            try:
                path = layer_file_path(query.get("layer", [""])[0], query.get("dataset", [""])[0], query.get("uri", [""])[0])
                self._send_preview_file(path)
            except FileNotFoundError as exc:
                self._send(404, {"error": str(exc), "missing_data": True})
            except (*CATALOG_ERRORS, OSError) as exc:
                self._send(404, {"error": f"Layer artifact is unavailable: {exc}"})
            except ValueError as exc:
                self._send(400, {"error": str(exc)})
        elif parsed.path in {"/api/preview/layer-signal", "/api/preview/features"}:
            try:
                dataset = query.get("dataset", [""])[0]
                segment = int(query.get("segment", ["0"])[0])
                if parsed.path.endswith("/features"):
                    self._send(200, gold_feature_preview(dataset, query.get("uri", [""])[0], segment))
                else:
                    self._send(200, layer_signal_preview(dataset, query.get("record", [""])[0], segment))
            except (*CATALOG_ERRORS, OSError) as exc:
                self._send(503, {"error": str(exc)})
            except (RuntimeError, ImportError) as exc:
                self._send(503, {"error": str(exc)})
            except ValueError as exc:
                self._send(422, {"error": str(exc)})
        elif parsed.path == "/api/preview/file":
            try:
                dataset_id = query.get("dataset", [""])[0]
                uri = query.get("uri", [""])[0]
                path, _, _ = _catalog_file_path(dataset_id, uri)
                self._send_preview_file(path)
            except FileNotFoundError as exc:
                self._send(404, {"error": str(exc), "missing_data": True})
            except (*CATALOG_ERRORS, OSError) as exc:
                logger.exception("Dataset preview file lookup failed")
                self._send(404, {"error": f"Preview file is unavailable: {exc}"})
            except ValueError as exc:
                self._send(400, {"error": str(exc)})
        elif parsed.path == "/api/preview/signal":
            try:
                self._send(200, signal_preview(query.get("dataset", [""])[0], query.get("record", [""])[0]))
            except (*CATALOG_ERRORS, OSError) as exc:
                self._send(503, {"error": str(exc)})
            except (ValueError, ImportError) as exc:
                self._send(422, {"error": str(exc)})
        else:
            self._send(404, {"error": "Not found"})

    def do_POST(self) -> None:
        path = urlsplit(self.path).path
        if self._project_request("POST", path):
            return
        workbook_create = path == "/api/workbook/dags"
        workbook_action = re.fullmatch(r"/api/workbook/dags/([^/]+)/(validate|publish)", path)
        if path.startswith("/api/ml/"):
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if not 0 < length <= 2_000_000:
                    raise ValueError("Invalid AI/ML request size")
                from thesis_ingest import ml
                handle = ml.handle
                route = path.removeprefix("/api/ml/")
                if route.startswith(("models/", "deployments/")):
                    peer = self.headers.get("X-Dashboard-Peer", self.client_address[0])
                    if not workbook.api_is_loopback() or peer not in {"127.0.0.1", "::1", "::ffff:127.0.0.1"}:
                        raise PermissionError("Model actions require a local connection")
                    if self.headers.get_content_type() != "application/json":
                        raise ValueError("Send model requests as application/json")
                    if self.headers.get("Origin") not in {None, "http://localhost:5173", "http://127.0.0.1:5173",
                                                          "tauri://localhost", "http://tauri.localhost", "https://tauri.localhost"}:
                        raise PermissionError("Untrusted dashboard origin")
                body = json.loads(self.rfile.read(length))
                if route == "agents" or route.startswith("agents/"):
                    from thesis_ingest.ml.agents import handle as handle_agents
                    result = handle_agents("POST", route, body, ml.ROOT)
                else:
                    result = handle("POST", route, body)
                self._send(201, result)
            except PermissionError as exc:
                self._send(403, {"error": str(exc)})
            except (ValueError, KeyError, json.JSONDecodeError) as exc:
                self._send(400, {"error": str(exc)})
            except FileNotFoundError as exc:
                self._send(404, {"error": str(exc)})
            except (*CATALOG_ERRORS, RuntimeError, OSError) as exc:
                logger.exception("AI/ML operation failed")
                self._send(503, {"error": str(exc)})
            return
        if path not in {"/api/airflow/runs", "/api/silver/runs", "/api/workbook/files", "/api/workbook/validate", "/api/workbook/publish"} and not workbook_create and not workbook_action:
            self._send(404, {"error": "Not found"})
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            raw_body = self.rfile.read(length)
            body = json.loads(raw_body or b"{}")
            if path.startswith("/api/workbook/"):
                if not workbook.api_is_loopback():
                    self._send(403, {"error": "Workbook is available only when the dashboard API binds to loopback."})
                    return
                if workbook_create:
                    self._send(201, workbook.create_dag(body.get("dag_id"), body.get("source")))
                elif workbook_action:
                    dag_id = unquote(workbook_action.group(1))
                    if workbook_action.group(2) == "validate":
                        self._send(200, workbook.validate_file(f"{dag_id}.py", body.get("source")))
                    else:
                        self._send(200, workbook.publish_file(f"{dag_id}.py", body.get("source")))
                elif path == "/api/workbook/files":
                    name = body.get("path")
                    self._send(201, workbook.save_file(name, body.get("content")))
                elif path == "/api/workbook/validate":
                    name = body.get("path")
                    self._send(200, workbook.validate_file(name, body.get("content")))
                else:
                    name = body.get("path")
                    self._send(200, workbook.publish_file(name))
                return
            if path == "/api/silver/runs":
                dataset = str(body.get("dataset_id", ""))
                mode = str(body.get("execution_mode", "local"))
                from thesis_ingest.silver.service import dataset_registry
                if dataset not in {item["dataset_id"] for item in dataset_registry()}:
                    raise ValueError("Unknown Silver dataset")
                self._send(201, airflow_trigger(
                    dataset, "silver", mode,
                    str(body.get("spark_master", "")),
                    str(body.get("spark_driver_host", "")),
                ))
                return
            self._send(201, airflow_trigger(
                str(body.get("dataset", "")),
                str(body.get("pipeline", "ingestion")),
                str(body.get("executor", "local")),
                str(body.get("spark_master", "")),
                str(body.get("spark_driver_host", "")),
                dag_id=str(body["dag_id"]) if body.get("dag_id") is not None else None,
            ))
        except json.JSONDecodeError as exc:
            self._send(400, {"error": f"Invalid JSON request body: {exc}"})
        except ValueError as exc:
            self._send(400, {"error": str(exc)})
        except (RuntimeError, OSError) as exc:
            logger.warning("Airflow rejected or could not receive a dashboard trigger: %s", exc)
            self._send(502, {"error": str(exc)})

    def do_PUT(self) -> None:
        path = urlsplit(self.path).path
        if self._project_request("PUT", path):
            return
        match = re.fullmatch(r"/api/workbook/dags/([^/]+)", path)
        if not match:
            self._send(404, {"error": "Not found"})
            return
        if not workbook.api_is_loopback():
            self._send(403, {"error": "Workbook is available only when the dashboard API binds to loopback."})
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length) or b"{}")
            dag_id = unquote(match.group(1))
            self._send(200, workbook.update_dag(dag_id, body.get("source")))
        except json.JSONDecodeError as exc:
            self._send(400, {"error": f"Invalid JSON request body: {exc}"})
        except FileNotFoundError as exc:
            self._send(404, {"error": str(exc)})
        except ValueError as exc:
            self._send(400, {"error": str(exc)})

    def do_OPTIONS(self) -> None:
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", self._cors_origin())
        self.send_header("Access-Control-Allow-Methods", "GET, POST, PUT, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Accept, Content-Type, Range, Authorization")
        self.send_header("Access-Control-Max-Age", "600")
        self.end_headers()

    def log_message(self, fmt: str, *args: Any) -> None:
        if os.getenv("DASHBOARD_DEBUG"):
            super().log_message(fmt, *args)


def main() -> None:
    address = os.getenv("DASHBOARD_API_HOST", "127.0.0.1")
    port = int(os.getenv("DASHBOARD_API_PORT", "8000"))
    print(f"Dashboard API listening on http://{address}:{port}")
    ThreadingHTTPServer((address, port), Handler).serve_forever()


if __name__ == "__main__":
    main()
