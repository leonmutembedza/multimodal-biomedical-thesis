"""Local release store shared by the dashboard and Airflow via the project mount."""

import fcntl
import hashlib
import json
import os
import re
import tempfile
from pathlib import Path

import yaml

from thesis_ingest.config import PROJECT_ROOT

from .definition import compile_steps

ROOT = Path(
    os.environ.get("PIPELINE_PROJECT_ROOT", PROJECT_ROOT / ".runtime" / "projects")
)
BUILTINS = PROJECT_ROOT / "pipelines" / "builtin"


def _root(key):
    if not isinstance(key, str) or not re.fullmatch("[a-z][a-z0-9_]{0,47}", key):
        raise ValueError("Invalid project id")
    return ROOT / key


def release_dir(project_id, digest):
    if not re.fullmatch("[a-f0-9]{64}", digest):
        raise ValueError("Invalid digest")
    return _root(project_id) / "releases" / digest


def _digest(files):
    return hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()


def _config(files):
    if (
        not isinstance(files, dict)
        or not 1 <= len(files) <= 64
        or "pipeline.yaml" not in files
        or any(
            not isinstance(k, str)
            or not isinstance(v, str)
            or (k != "pipeline.yaml" and not re.fullmatch(r"[a-zA-Z_]\w{0,79}\.py", k))
            for k, v in files.items()
        )
        or sum(len(s.encode()) for s in files.values()) > 1_000_000
    ):
        raise ValueError("Provide pipeline.yaml and flat Python files (maximum 1 MB)")
    try:
        source = files["pipeline.yaml"]
        if any(isinstance(t, yaml.tokens.AliasToken) for t in yaml.scan(source)):
            raise ValueError("YAML aliases are unsupported")
        cfg = yaml.safe_load(source)
        if not isinstance(cfg, dict):
            raise TypeError("Expected a mapping in pipeline.yaml")
        json.dumps(cfg, allow_nan=False)
    except (yaml.YAMLError, TypeError, RecursionError) as exc:
        raise ValueError("Invalid project YAML") from exc
    _root(cfg.get("id"))
    if (BUILTINS / cfg["id"]).is_dir():
        raise ValueError("Reserved built-in project id")
    return cfg


def validate(files):
    cfg = _config(files)
    extra = set(cfg) - {"id", "version", "schedule", "config", "steps", "description"}
    if extra or not isinstance(cfg.get("config", {}), dict):
        raise ValueError(f"Invalid config or unknown fields: {extra}")
    if not isinstance(cfg.get("version"), str) or not re.fullmatch(
        r"[\w][\w.-]{0,63}", cfg["version"]
    ):
        raise ValueError("Use a quoted version string such as '1.0'")
    config = cfg.get("config", {})
    if not isinstance(config.get("dataset_name", cfg["id"]), str) or not re.fullmatch(
        r"[a-z][a-z0-9_]{0,47}", config.get("dataset_name", cfg["id"])
    ):
        raise ValueError("config.dataset_name must be a lowercase dataset name")
    schedule = cfg.get("schedule")
    if schedule is not None and (
        not isinstance(schedule, str)
        or schedule not in ("@hourly", "@daily", "@weekly", "@monthly", "@yearly")
    ):
        raise ValueError(
            "Use null or an hourly, daily, weekly, monthly or yearly @schedule"
        )
    steps = compile_steps(cfg, files)
    shared = os.getenv("PIPELINE_SHARED") == "1"
    if shared and any(s.get("compute_profile") == "spark_cluster" for s in steps):
        raise ValueError("Shared projects require isolated local compute")
    return {
        **cfg,
        "steps": steps,
        "digest": _digest(files),
        "schedule": schedule,
        "shared": shared,
    }


def _write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as temp:
        json.dump(value, temp, allow_nan=False)
    if path.name == "index.json":
        Path(temp.name).chmod(0o644)
    Path(temp.name).replace(path)


def save(files):
    cfg = _config(files)
    _write(_root(cfg["id"]) / "draft.json", files)
    return {"id": cfg["id"], "version": cfg.get("version")}


def _load(path):
    return json.loads(path.read_text())


def _index(root):
    path = root / "index.json"
    return _load(path) if path.exists() else {"active": None, "versions": {}}


def read(project_id):
    root = _root(project_id)
    if (BUILTINS / project_id).is_dir():
        return {"pipeline.yaml": (BUILTINS / project_id / "pipeline.yaml").read_text()}
    return _load(root / "draft.json")


def snapshot(project_id, digest):
    folder = release_dir(project_id, digest)
    files = {p.name: p.read_bytes().decode() for p in folder.iterdir() if p.is_file()}
    if _digest(files) != digest:
        raise ValueError("Release content differs from published digest")
    return files


def _activate(key, digest, files=None):
    from . import catalog

    root = _root(key)
    root.mkdir(parents=True, exist_ok=True)
    with (root / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        index = _index(root)
        versions = index["versions"]
        if files is not None:
            manifest = validate(files)
            if any(
                m["version"] == manifest["version"] and d != digest
                for d, m in versions.items()
            ):
                raise ValueError(
                    "Version already published. Increment the version first."
                )
            folder = release_dir(key, digest)
            if not folder.exists():
                folder.parent.mkdir(exist_ok=True)
                with tempfile.TemporaryDirectory(dir=root) as tmp:
                    stage = Path(tmp) / "source"
                    stage.mkdir()
                    for name, source in files.items():
                        (stage / name).write_bytes(source.encode())
                    stage.rename(folder)
            if manifest["shared"]:
                image = os.getenv("PIPELINE_TASK_IMAGE", "")
                if not re.fullmatch(
                    r"[a-z0-9][a-z0-9.:_/-]*@sha256:[a-f0-9]{64}", image
                ):
                    raise ValueError(
                        "Set PIPELINE_TASK_IMAGE to a pinned task image before publishing"
                    )
                manifest["task_image"] = image
            versions.setdefault(digest, manifest)
        if digest not in versions:
            raise ValueError("Unknown release")
        manifest = versions[digest]
        if manifest["shared"] != (os.getenv("PIPELINE_SHARED") == "1"):
            raise ValueError("Deployment mode changed. Publish a new version.")
        source = snapshot(key, digest)
        catalog.register(manifest)
        index["active"] = digest
        _write(root / "draft.json", source)
        _write(root / "index.json", index)
        return manifest


def publish(files):
    manifest = validate(files)
    return _activate(manifest["id"], manifest["digest"], files)


def rollback(project_id, digest):
    return _activate(project_id, digest)


def releases():
    shared = os.getenv("PIPELINE_SHARED") == "1"
    result = []
    if not shared:
        for path in sorted(BUILTINS.glob("*/pipeline.yaml")):
            cfg = yaml.safe_load(path.read_text())
            result.append(
                dict(cfg, builtin=True, active=True, digest=_digest(read(cfg["id"])))
            )
    for path in sorted(ROOT.glob("*/index.json")):
        index = _load(path)
        result.extend(
            dict(m, active=d == index["active"])
            for d, m in index["versions"].items()
            if m["shared"] == shared
        )
    return result


def projects():
    items = {
        m["id"]: {k: m.get(k) for k in ("id", "version", "digest", "builtin")}
        for m in releases()
        if m["active"]
    }
    for path in sorted(ROOT.glob("*/draft.json")):
        key = path.parent.name
        if key not in items:
            items[key] = {
                "id": key,
                "version": _config(read(key)).get("version"),
                "digest": None,
            }
    return list(items.values())


def create_project(files):
    cfg = _config(files)
    root = _root(cfg["id"])
    try:
        root.mkdir(parents=True)
    except FileExistsError:
        raise ValueError("That project already exists") from None
    _write(root / "draft.json", files)
    return {"id": cfg["id"]}


def manage_project(key, new_id=None):
    """Retain the original release snapshots when removing a project from discovery."""
    root = _root(key)
    if (BUILTINS / key).exists() or root.is_symlink():
        raise PermissionError("Protected project")
    if not (root / "draft.json").is_file():
        raise FileNotFoundError(key)
    with (root / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if new_id is not None:
            dest = _root(new_id)
            if dest.exists() or dest.is_symlink() or (BUILTINS / new_id).exists():
                raise ValueError("That project already exists")
            files = read(key)
            source = files["pipeline.yaml"]
            mapping = yaml.compose(source)
            node = next(value for field, value in mapping.value if field.value == "id")
            files["pipeline.yaml"] = (
                source[: node.start_mark.index]
                + json.dumps(new_id)
                + source[node.end_mark.index :]
            )
            if _config(files)["id"] != new_id:
                raise ValueError("Cannot update the manifest ID")
        trash = ROOT / ".trash"
        trash.mkdir(exist_ok=True)
        backup = Path(tempfile.mkdtemp(dir=trash)) / key
        root.rename(backup)
        if new_id is not None:
            try:
                create_project(files)
            except Exception:
                backup.rename(root)
                raise
    return {"id": new_id}
