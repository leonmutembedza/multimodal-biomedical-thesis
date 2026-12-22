"""Run one validated project step against local or shared filesystem roots."""

import hashlib
import json
import runpy
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from thesis_ingest.core.hashing import sha256
from thesis_ingest.storage.local import restore_output_acl

from .sdk import Artifact, Context


class QualityError(ValueError):
    def __init__(self, artifact: dict):
        self.artifact = artifact
        super().__init__(
            f"Quality checks failed: {artifact['metrics']['failures']}. "
            f"Quarantined at {artifact['uri']}"
        )


def _component(value: str) -> str:
    if not value or Path(value).name != value or value == ".." or "\\" in value:
        raise ValueError("Invalid path component")
    return value


def _fingerprint(path: Path) -> tuple[str, int]:
    if path.is_symlink():
        raise ValueError("Symlinks are not artifacts")
    if path.is_file():
        return sha256(path), path.stat().st_size
    if not path.is_dir():
        raise FileNotFoundError(path)
    digest = hashlib.sha256()
    size = 0
    for part in sorted(path.rglob("*")):
        if part.is_symlink():
            raise ValueError("Symlinks are not artifacts")
        if part.is_file():
            digest.update(str(part.relative_to(path)).encode() + b"\0")
            digest.update(bytes.fromhex(sha256(part)))
            size += part.stat().st_size
    return digest.hexdigest(), size


def _verify(artifact: dict) -> None:
    if _fingerprint(Path(artifact["uri"]))[0] != artifact["sha256"]:
        raise ValueError(f"Checksum mismatch: {artifact['uri']}")


def _table_metrics(path, fmt, columns):
    if fmt == "csv":
        from pyarrow import csv

        reader = csv.open_csv(
            path, convert_options=csv.ConvertOptions(strings_can_be_null=True)
        )
        batches = reader
    elif fmt == "parquet":
        import pyarrow.dataset as ds

        reader = ds.dataset(path, format="parquet")
        batches = reader.to_batches(
            columns=sorted(columns.intersection(reader.schema.names))
        )
    else:
        raise ValueError("Table checks require CSV or Parquet")
    nulls = dict.fromkeys(columns.intersection(reader.schema.names), 0)
    rows = 0
    for batch in batches:
        rows += batch.num_rows
        for name in nulls:
            nulls[name] += batch.column(name).null_count
    return {"rows": rows, "columns": reader.schema.names, "nulls": nulls}


def _quality(path, checks, metrics):
    import pyarrow as pa

    failures = [name for name, passed in metrics["checks"].items() if not passed]
    metrics["failures"] = failures
    table = [
        c
        for c in checks
        if isinstance(c, dict)
        and c.keys() & {"min_rows", "required_columns", "not_null"}
    ]
    if table:
        columns = {name for check in table for name in check.get("not_null", [])}
        try:
            metrics.update(_table_metrics(path, metrics["format"], columns))
        except (pa.ArrowInvalid, ValueError):
            failures.append("unreadable_table")
            return
    for check in checks:
        if check == "non_empty":
            passed = metrics["bytes"] > 0
        elif isinstance(check, dict) and len(check) == 1:
            key, value = next(iter(check.items()))
            if key in ("min_rows", "min_bytes"):
                passed = metrics[key[4:]] >= value
            elif key == "required_columns":
                passed = set(value).issubset(metrics["columns"])
            elif key == "not_null":
                passed = all(metrics["nulls"].get(name) == 0 for name in value)
            else:
                raise ValueError(f"Unknown quality check: {key}")
        else:
            raise ValueError(f"Invalid quality check: {check}")
        if not passed:
            failures.append(check)


def _run(directory, spec, ctx, inputs, spark_master):
    module, function = spec["entrypoint"].split(":")
    if spec["runtime"] == "pyspark":
        from pyspark.sql import SparkSession

        ctx.spark = (
            SparkSession.builder.master(spark_master or "local[2]")
            .appName(f"{ctx.project_id}-{ctx.step_id}")
            .getOrCreate()
        )
    elif spec["runtime"] != "python":
        raise ValueError("Unknown runtime")
    files = sorted(directory.glob("*.py"))
    cached = {p.stem: sys.modules.pop(p.stem) for p in files if p.stem in sys.modules}
    sys.path.insert(0, str(directory))
    try:
        if ctx.spark is not None:
            for file in files:
                ctx.spark.sparkContext.addPyFile(str(file.resolve()))
        namespace = runpy.run_path(str(directory / (_component(module) + ".py")))
        result = namespace[function](ctx, *inputs)
        if result is None or result is not ctx._output:
            raise ValueError("Return the artifact written by the context")
        return result
    finally:
        sys.path.remove(str(directory))
        for file in files:
            sys.modules.pop(file.stem, None)
        sys.modules.update(cached)
        if ctx.spark is not None:
            ctx.spark.stop()


def execute(
    directory: Path,
    manifest: dict,
    step_id: str,
    run_id: str,
    inputs: list[dict],
    roots: dict[str, str],
    spark_master: str | None = None,
) -> dict:
    spec = next((s for s in manifest["steps"] if s["id"] == step_id), None)
    if spec is None:
        raise ValueError(f"Unknown step: {step_id}")
    dependencies = spec.get("depends_on", [])
    if len(inputs) != len(dependencies):
        raise ValueError("Expected one input per dependency")
    artifacts = []
    parents = []
    for dependency, item in zip(dependencies, inputs):
        if item.get("step_id", dependency) != dependency or item.get("quarantined"):
            raise ValueError(f"Invalid input for {dependency}")
        _verify(item)
        uri = str(Path(item["uri"]).absolute())
        parents.append({"step_id": dependency, "uri": uri, "sha256": item["sha256"]})
        artifacts.append(
            Artifact(
                uri,
                item["sha256"],
                item.get("metrics", {}),
                dependency,
                item.get("layer", ""),
            )
        )

    project = _component(manifest["id"])
    layer = spec["layer"]
    root = Path(roots[layer]).resolve() / "projects"
    run_key = hashlib.sha256(run_id.encode()).hexdigest()
    destination = root / project / run_key / _component(step_id)
    if destination.resolve() != destination:
        raise ValueError("Symlink in project output path")
    lineage = {
        "project_id": project,
        "version": manifest["version"],
        "digest": manifest.get("digest"),
        "step_id": step_id,
        "run_id": run_id,
        "layer": layer,
        "inputs": parents,
        "sample": manifest.get("sample", False),
    }
    record = destination / "artifact.json"
    if not destination.exists():
        destination.parent.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(dir=destination.parent) as temp:
            stage = Path(temp)
            data = stage / "data"
            data.mkdir()
            ctx = Context(
                project,
                run_id,
                step_id,
                layer,
                data,
                config=manifest.get("config", {}),
                sample=lineage["sample"],
            )
            output = _run(directory, spec, ctx, artifacts, spark_master)
            for item in inputs:
                _verify(item)
            path = Path(output.uri)
            checksum, size = _fingerprint(path)
            metrics = {
                "format": path.suffix[1:].lower(),
                "bytes": size,
                "checks": ctx._checks,
                **output.metrics,
            }
            _quality(path, spec.get("quality", []), metrics)
            rejected = bool(metrics["failures"])
            if rejected:
                data = data.rename(stage / "quarantine")
            uri = destination / data.name / path.name
            result = {
                **lineage,
                "uri": str(uri),
                "sha256": checksum,
                "metrics": metrics,
                "quarantined": rejected,
            }
            (stage / record.name).write_text(json.dumps(result, sort_keys=True))
            restore_output_acl(stage)
            # Only a complete directory becomes visible. A concurrent winner is reused below.
            try:
                stage.rename(destination)
            except OSError:
                if not record.is_file():
                    raise

    result = json.loads(record.read_text())
    if any(result[key] != value for key, value in lineage.items()):
        raise ValueError("Existing artifact has different lineage")
    _verify(result)
    if result["quarantined"]:
        raise QualityError(result)
    return result
