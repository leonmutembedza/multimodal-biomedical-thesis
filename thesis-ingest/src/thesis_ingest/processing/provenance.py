"""Reproducibility records for processing runs."""

import hashlib
import json
import platform
import re
import subprocess
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any


def _code_identity() -> dict[str, str | None]:
    package = Path(__file__).resolve().parents[1]
    hasher = hashlib.sha256()
    for path in sorted(package.rglob("*")):
        if path.suffix not in {".py", ".sql", ".yaml", ".yml"} or not path.is_file():
            continue
        hasher.update(path.relative_to(package).as_posix().encode())
        hasher.update(b"\0")
        hasher.update(hashlib.sha256(path.read_bytes()).digest())
    revision = None
    try:
        result = subprocess.run(
            ["git", "-C", str(package), "rev-parse", "--verify", "HEAD"],
            capture_output=True, text=True, timeout=3, check=False,
        )
        if result.returncode == 0 and re.fullmatch(r"[a-f0-9]{40,64}", result.stdout.strip()):
            revision = result.stdout.strip()
    except (OSError, subprocess.TimeoutExpired):
        pass
    return {"git_revision": revision, "package_source_sha256": hasher.hexdigest()}


def write_run_provenance(
    root: Path, layer: str, dataset_id: str, run_id: str, processing_version: str,
    execution_mode: str, configuration: dict[str, Any],
) -> str:
    """Write an immutable run document and return its logical layer URI."""
    relative = Path("runs") / run_id / "provenance.json"
    path = root / dataset_id / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    dependencies = {}
    for name in ("numpy", "scipy", "wfdb", "soundfile", "pillow", "pyarrow", "pyspark"):
        try:
            dependencies[name] = version(name)
        except PackageNotFoundError:
            continue
    payload = {
        "schema_version": 1, "layer": layer, "dataset_id": dataset_id, "run_id": run_id,
        "processing_version": processing_version, "execution_mode": execution_mode,
        "configuration": configuration, "code": _code_identity(),
        "driver_runtime": {
            "python": platform.python_version(), "system": platform.system(),
            "machine": platform.machine(), "dependencies": dependencies,
        },
    }
    part = path.with_suffix(".json.part")
    part.write_text(json.dumps(payload, indent=2, sort_keys=True, allow_nan=False) + "\n", encoding="utf-8")
    part.replace(path)
    return f"{layer}://{dataset_id}/{relative.as_posix()}"
