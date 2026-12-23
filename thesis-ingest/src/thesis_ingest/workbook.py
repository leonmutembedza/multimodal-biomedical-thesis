"""Local-only draft storage and validation for user-authored Airflow DAGs."""

from __future__ import annotations

import ast
import ipaddress
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

from thesis_ingest.config import PROJECT_ROOT

DAGS_DIR = PROJECT_ROOT / "dags"
WORKBOOK_DIR = DAGS_DIR / "workbook"
DRAFT_DIR = PROJECT_ROOT / ".runtime" / "workbook-drafts"
_SAFE_FILE = re.compile(r"^[A-Za-z][A-Za-z0-9_-]*\.py$")
INGESTION_TAG = "pipeline_type=ingestion"


def api_is_loopback() -> bool:
    """Workbook source editing is enabled only while the API binds locally."""
    host = os.getenv("DASHBOARD_API_HOST", "127.0.0.1").strip().lower()
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _file_path(name: str, *, draft: bool = True) -> Path:
    if not isinstance(name, str) or not _SAFE_FILE.fullmatch(name):
        raise ValueError("path must be a flat Python filename such as 'custom_ingest.py'")
    root = DRAFT_DIR if draft else _published_path(name).parent
    path = (root / name).resolve()
    if path.parent != root.resolve():
        raise ValueError("Workbook path is outside the permitted directory")
    return path


def _published_path(name: str) -> Path:
    if not isinstance(name, str) or not _SAFE_FILE.fullmatch(name):
        raise ValueError("path must be a flat Python filename such as 'custom_ingest.py'")
    root_path = (DAGS_DIR / name).resolve()
    workbook_path = (WORKBOOK_DIR / name).resolve()
    if root_path.parent != DAGS_DIR.resolve() or workbook_path.parent != WORKBOOK_DIR.resolve():
        raise ValueError("Workbook path is outside the permitted directory")
    if root_path.is_file():
        return root_path
    return workbook_path


def _write_atomic(path: Path, content: str, *, published: bool = False) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".part", dir=path.parent)
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
            stream.write(content)
            if published:
                # The DAG processor runs as a different user on the shared mount.
                os.fchmod(stream.fileno(), 0o644)
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def files() -> list[dict[str, Any]]:
    DRAFT_DIR.mkdir(parents=True, exist_ok=True)
    WORKBOOK_DIR.mkdir(parents=True, exist_ok=True)
    names = sorted(
        {path.name for path in DRAFT_DIR.glob("*.py")}
        | {path.name for path in DAGS_DIR.glob("*.py")}
        | {path.name for path in WORKBOOK_DIR.glob("*.py")}
    )
    result = []
    for name in names:
        draft = _file_path(name)
        published = _published_path(name)
        changed = draft.is_file() and (not published.is_file() or draft.read_bytes() != published.read_bytes())
        primary = draft if changed else published
        result.append({
            "dag_id": Path(name).stem,
            **({"protected": True} if (DAGS_DIR / name).is_file() else {}),
            "path": name,
            "description": _description_from_file(primary),
            "draft": changed,
            "published": published.is_file(),
            "status": "draft" if changed else "published",
            "size_bytes": primary.stat().st_size,
        })
    return result


def _description_from_file(path: Path) -> str:
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "DAG":
                description = next((kw.value for kw in node.keywords if kw.arg == "description"), None)
                value = ast.literal_eval(description) if description is not None else ""
                return value if isinstance(value, str) else ""
    except (OSError, SyntaxError, ValueError, TypeError):
        pass
    return ""


def read_file(name: str) -> dict[str, str]:
    draft = _file_path(name)
    published = _published_path(name)
    path = draft if draft.is_file() else published
    if not path.is_file():
        raise FileNotFoundError(f"Workbook file not found: {name}")
    return {"path": name, "content": path.read_text(encoding="utf-8")}


def save_file(name: str, content: str) -> dict[str, Any]:
    if not isinstance(content, str) or len(content.encode("utf-8")) > 1_000_000:
        raise ValueError("content must be text no larger than 1 MB")
    path = _file_path(name)
    _write_atomic(path, content)
    return {"path": name, "draft": True, "published": _published_path(name).is_file()}


def create_dag(dag_id: str, source: str) -> dict[str, Any]:
    name = _filename(dag_id)
    if _file_path(name).exists() or _published_path(name).exists():
        raise ValueError(f"DAG already exists: {dag_id}")
    return {"dag_id": dag_id, **save_file(name, source)}


def update_dag(dag_id: str, source: str) -> dict[str, Any]:
    name = _filename(dag_id)
    if not _file_path(name).exists() and not _published_path(name).exists():
        raise FileNotFoundError(f"Workbook DAG not found: {dag_id}")
    return {"dag_id": dag_id, **save_file(name, source)}


def _filename(dag_id: str) -> str:
    if not isinstance(dag_id, str) or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_-]*", dag_id):
        raise ValueError("dag_id must contain only letters, numbers, underscores, and hyphens")
    return f"{dag_id}.py"


def read_dag(dag_id: str) -> dict[str, Any]:
    name = _filename(dag_id)
    result = read_file(name)
    metadata = next(item for item in files() if item["path"] == name)
    return {
        "dag_id": dag_id,
        "source": result["content"],
        "status": "draft" if metadata["draft"] else "published",
        **metadata,
    }


def _dag_metadata(content: str, *, require_ingestion: bool = True) -> dict[str, Any]:
    try:
        tree = ast.parse(content)
    except SyntaxError as exc:
        raise ValueError(f"Python syntax error at line {exc.lineno}: {exc.msg}") from exc

    declarations = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Name) or node.func.id != "DAG":
            continue
        dag_id_node = next((kw.value for kw in node.keywords if kw.arg == "dag_id"), None)
        if dag_id_node is None and node.args:
            dag_id_node = node.args[0]
        try:
            dag_id = ast.literal_eval(dag_id_node) if dag_id_node is not None else None
            tags_node = next((kw.value for kw in node.keywords if kw.arg == "tags"), None)
            tags = ast.literal_eval(tags_node) if tags_node is not None else []
        except (ValueError, TypeError):
            continue
        if isinstance(dag_id, str) and isinstance(tags, (list, tuple)) and all(isinstance(tag, str) for tag in tags):
            declarations.append((dag_id, list(tags)))
    if require_ingestion and len(declarations) != 1:
        raise ValueError("DAG must declare exactly one DAG(...) with a literal dag_id and literal tags list")
    if not declarations:
        if require_ingestion:
            raise ValueError("DAG must declare a literal DAG id")
        return {"dag_id": "", "dag_ids": [], "tags": [], "eligible": False}
    dag_id, tags = declarations[0]
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", dag_id):
        raise ValueError("DAG id contains unsupported characters")
    eligible = INGESTION_TAG in tags
    if require_ingestion and not eligible:
        raise ValueError(f"DAG must include the eligibility tag '{INGESTION_TAG}'")
    return {"dag_id": dag_id, "tags": tags, "eligible": eligible}


def _load_with_airflow(content: str) -> dict[str, Any]:
    """Validate with local Airflow, falling back to the Airflow scheduler container."""
    script = (
        "import json, pathlib, sys, tempfile; from airflow.models.dagbag import DagBag; "
        "tmp=tempfile.TemporaryDirectory(); "
        "pathlib.Path(tmp.name, 'candidate.py').write_bytes(sys.stdin.buffer.read()); "
        "bag=DagBag(dag_folder=tmp.name, include_examples=False, safe_mode=False); "
        "print(json.dumps({'dag_ids': sorted(bag.dag_ids), 'errors': "
        "{str(k): str(v) for k,v in bag.import_errors.items()}}))"
    )
    # Create the private candidate in the process that will read it. A host
    # TemporaryDirectory is not traversable by the scheduler's container UID.
    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join(filter(None, (str(PROJECT_ROOT / "src"), env.get("PYTHONPATH", ""))))
    try:
        result = subprocess.run(
            [sys.executable, "-c", script], input=content, capture_output=True,
            text=True, timeout=30, env=env,
        )
        if result.returncode and "No module named 'airflow'" in result.stderr:
            compose_file = PROJECT_ROOT / "docker-compose.airflow.yml"
            result = subprocess.run(
                ["docker", "compose", "-f", str(compose_file), "exec", "-T",
                 "airflow-scheduler", "python", "-c", script],
                input=content, capture_output=True, text=True, timeout=45, env=env,
            )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise ValueError(f"Airflow DAG loading check could not run: {exc}") from exc
    if result.returncode:
        detail = (result.stderr or result.stdout).strip()[-1000:]
        raise ValueError(f"Airflow DAG loading check failed: {detail}")
    try:
        loaded = json.loads(result.stdout.strip().splitlines()[-1])
    except (IndexError, json.JSONDecodeError) as exc:
        raise ValueError("Airflow DAG loading check returned an invalid response") from exc
    return loaded


def validate_file(name: str, content: str | None = None) -> dict[str, Any]:
    draft = _file_path(name)
    if content is None:
        if not draft.is_file():
            raise FileNotFoundError(f"Workbook draft not found: {name}")
        content = draft.read_text(encoding="utf-8")
    is_workbook_dag = _published_path(name).parent == WORKBOOK_DIR.resolve()
    metadata = _dag_metadata(content, require_ingestion=is_workbook_dag)
    if is_workbook_dag and metadata["dag_id"] != Path(name).stem:
        raise ValueError("DAG id in source must match the requested dag_id")
    loaded = _load_with_airflow(content)
    if loaded.get("errors"):
        raise ValueError(f"Airflow import errors: {loaded['errors']}")
    loaded_ids = loaded.get("dag_ids", [])
    if not loaded_ids:
        raise ValueError("Airflow loaded no DAG from this file")
    if is_workbook_dag and metadata["dag_id"] not in loaded_ids:
        raise ValueError("Airflow loaded no DAG matching the declared dag_id")
    result = {"valid": True, **metadata, "airflow_loaded": True}
    if not is_workbook_dag:
        result["dag_ids"] = loaded_ids
    return result


def publish_file(name: str, content: str | None = None) -> dict[str, Any]:
    result = validate_file(name, content)
    if content is None:
        content = _file_path(name).read_text(encoding="utf-8")
    else:
        save_file(name, content)
    _write_atomic(_file_path(name, draft=False), content, published=True)
    return {**result, "path": name, "published": True}


def _renamed_source(source: str, old: str, new: str) -> str:
    """Replace only the DAG declaration, preserving comments and formatting."""
    try:
        tree = ast.parse(source)
    except SyntaxError as exc:
        raise ValueError("Fix the draft syntax before renaming the DAG") from exc
    for call in ast.walk(tree):
        if not isinstance(call, ast.Call) or not isinstance(call.func, ast.Name) or call.func.id != "DAG":
            continue
        node = next((kw.value for kw in call.keywords if kw.arg == "dag_id"), None)
        if node is None and call.args:
            node = call.args[0]
        if isinstance(node, ast.Constant) and node.value == old:
            lines = source.encode().splitlines(keepends=True)
            start = sum(map(len, lines[:node.lineno - 1])) + node.col_offset
            end = sum(map(len, lines[:node.end_lineno - 1])) + node.end_col_offset
            return (source.encode()[:start] + json.dumps(new).encode() + source.encode()[end:]).decode()
    raise ValueError("The DAG must declare its current filename as a literal DAG ID")


def manage_dag(dag_id: str, new_id: str | None = None):
    old = _filename(dag_id)
    if (DAGS_DIR / old).exists():
        raise PermissionError("Built-in DAG files are protected")
    paths = [_file_path(old), _file_path(old, draft=False)]
    if not any(path.is_file() for path in paths):
        raise FileNotFoundError(old)
    if any((root / old).is_symlink() for root in (DRAFT_DIR, WORKBOOK_DIR)):
        raise ValueError("Symlinked DAG files are unsupported")
    replacements = []
    if new_id is not None:
        new = _filename(new_id)
        if any((root / new).exists() or (root / new).is_symlink() for root in (DAGS_DIR, WORKBOOK_DIR, DRAFT_DIR)):
            raise ValueError("That DAG already exists")
        for path in paths:
            if path.exists():
                replacements.append((path.with_name(new), _renamed_source(path.read_text(), dag_id, new_id)))
    trash = PROJECT_ROOT / ".runtime" / "workbook-trash"
    trash.mkdir(parents=True, exist_ok=True)
    backup = Path(tempfile.mkdtemp(dir=trash))
    moved, written = [], []
    try:
        for i, path in enumerate(paths):
            if path.exists():
                saved = backup / f"{i}-{old}"
                path.rename(saved)
                moved.append((saved, path))
        for path, source in replacements:
            _write_atomic(path, source, published=path.parent == WORKBOOK_DIR.resolve())
            written.append(path)
    except OSError:
        for path in written:
            path.unlink(missing_ok=True)
        for saved, path in moved:
            saved.rename(path)
        raise
    return {"dag_id": new_id}
