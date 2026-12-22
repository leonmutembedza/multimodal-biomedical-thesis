import hashlib
import os
import shutil
import subprocess
from pathlib import Path

import pytest

from thesis_ingest.projects.runtime import QualityError, execute


@pytest.mark.skipif(not shutil.which("setfacl") or not hasattr(os, "listxattr"), reason="requires POSIX ACLs")
def test_promotion_preserves_layer_acl(job, tmp_path):
    root = tmp_path / "bronze"
    root.mkdir()
    subprocess.run(["setfacl", "-m", f"d:u:{os.getuid()}:rwx,d:g::---,d:o::---", root], check=True)
    artifact = Path(execute(**job)["uri"])
    published = artifact.parent.parent
    assert "system.posix_acl_access" in os.listxattr(published)
    assert published.stat().st_mode & 0o077 == 0o070


@pytest.fixture
def job(tmp_path):
    (tmp_path / "source.py").write_text("""
from thesis_ingest.projects.sdk import task, pipeline, Context, Artifact

@task(layer="bronze")
def ingest(ctx: Context) -> Artifact:
    return ctx.write_bytes("file.csv", ctx.config["csv"].encode() if ctx.sample else b"")

@pipeline()
def graph():
    ingest()
""")
    return {
        "directory": tmp_path,
        "run_id": "scheduled__2026-12-20T00:00:00+00:00",
        "inputs": [],
        "step_id": "ingest",
        "roots": {
            layer: str(tmp_path / layer) for layer in ("bronze", "silver", "gold")
        },
        "manifest": {
            "id": "demo",
            "version": "1.0",
            "digest": "abc",
            "sample": True,
            "config": {"csv": "id,label\n1,x\n2,\n"},
            "steps": [
                {
                    "id": "ingest",
                    "layer": "bronze",
                    "runtime": "python",
                    "entrypoint": "source:ingest",
                    "quality": [
                        "non_empty",
                        {"min_bytes": 4},
                        {"min_rows": 2},
                        {"required_columns": ["label"]},
                        {"not_null": ["id"]},
                    ],
                }
            ],
        },
    }


def test_retry_and_lineage(job, tmp_path):
    first = execute(**job)
    path = Path(first["uri"])
    assert path.is_relative_to(tmp_path / "bronze/projects/demo")
    assert first["sha256"] == hashlib.sha256(path.read_bytes()).hexdigest()
    assert first["metrics"]["rows"] == 2
    (tmp_path / "source.py").unlink()
    assert execute(**job) == first
    job["manifest"]["digest"] = "changed"
    with pytest.raises(ValueError, match="lineage"):
        execute(**job)
    job["manifest"]["digest"] = "abc"
    (tmp_path / "transform.py").write_text("""
from thesis_ingest.projects.sdk import step
import pyarrow.csv as csv

@step()
def run(ctx, source):
    return ctx.write_parquet("data", csv.read_csv(source.uri))
""")
    job["manifest"]["steps"].append(
        {
            "id": "clean",
            "runtime": "python",
            "layer": "silver",
            "depends_on": ["ingest"],
            "entrypoint": "transform:run",
            "quality": [{"min_rows": 2}, {"not_null": ["id"]}],
        }
    )
    job.update(inputs=[first], step_id="clean")
    second = execute(**job)
    assert second["inputs"] == [
        {"step_id": "ingest", "uri": str(path), "sha256": first["sha256"]}
    ]
    assert second["metrics"]["rows"] == 2
    Path(second["uri"]).write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="Checksum"):
        execute(**job)
    path.write_bytes(b"changed")
    job["run_id"] = "other"
    with pytest.raises(ValueError, match="Checksum"):
        execute(**job)


def test_quarantine_survives_retries(job):
    checks = [
        {"min_rows": 3},
        {"required_columns": ["missing"]},
        {"not_null": ["label"]},
    ]
    job["manifest"]["steps"][0]["quality"] = checks
    for _ in range(2):
        with pytest.raises(QualityError) as exc:
            execute(**job)
        artifact = exc.value.artifact
        path = Path(artifact["uri"])
        assert path.parent.name == "quarantine" and path.exists()
        assert artifact["metrics"]["failures"] == checks
        assert not (path.parent.parent / "data").exists()


@pytest.mark.parametrize(
    "body",
    [
        "return ctx.write_bytes('../bad', b'x')",
        "ctx.write_bytes('partial', b'x')",
        "ctx.write_bytes('partial', b'x'); return ctx.write_bytes('again', b'y')",
    ],
)
def test_bad_writer_leaves_no_output(job, tmp_path, body):
    (tmp_path / "source.py").write_text("def ingest(ctx): " + body)
    with pytest.raises(ValueError):
        execute(**job)
    assert not list((tmp_path / "bronze").rglob("*.*"))
    assert not list(tmp_path.rglob("partial"))


def test_sibling_and_custom_checks(job, tmp_path):
    (tmp_path / "helper.py").write_text("ok = False")
    (tmp_path / "source.py").write_text("""
import helper
def ingest(ctx):
    ctx.check("valid", helper.ok)
    ctx.check("valid", True)
    return ctx.write_bytes("file", b"hello")
""")
    job["manifest"]["steps"][0]["quality"] = []
    with pytest.raises(QualityError) as exc:
        execute(**job)
    assert exc.value.artifact["metrics"]["failures"] == ["valid"]


def test_spark(job, tmp_path, monkeypatch):
    pytest.importorskip("pyspark")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("SPARK_LOCAL_IP", "127.0.0.1")
    (tmp_path / "helper.py").write_text("count = 3")
    (tmp_path / "source.py").write_text("""
from helper import count
def ingest(ctx):
    return ctx.write_parquet("data", ctx.spark.range(count))
""")
    job["manifest"]["steps"][0].update(runtime="pyspark", quality=[{"min_rows": 3}])
    result = execute(**job, spark_master="local[1]")
    assert result["metrics"]["rows"] == 3
    assert Path(result["uri"]).is_dir()
    assert execute(**job) == result
