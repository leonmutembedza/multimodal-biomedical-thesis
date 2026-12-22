"""Bearer-token grants for shared project endpoints."""

import hashlib
import json
import os
import re
from pathlib import Path

_ACTIONS = {
    "viewer": {"read"},
    "operator": {"read", "run"},
    "editor": {"read", "run", "write", "save", "validate", "publish"},
    "admin": {"read", "run", "write", "save", "validate", "publish", "rollback"},
}


def authorize(headers, action: str, project_id: str | None) -> bool:
    values = [v for k, v in headers.items() if k.lower() == "authorization"]
    if len(values) != 1 or not isinstance(values[0], str):
        return False
    match = re.fullmatch(r"(?i:Bearer) ([A-Za-z0-9._~+/-]+=*)", values[0])
    if not match:
        return False
    digest = hashlib.sha256(match[1].encode()).hexdigest()
    try:
        grants = json.loads(Path(os.environ["PIPELINE_AUTH_FILE"]).read_text())
        grant = grants[digest]
        role, projects = grant["role"], grant["projects"]
        if (
            action not in _ACTIONS[role]
            or not isinstance(projects, list)
            or not projects
        ):
            return False
        if projects == ["*"]:
            return role == "admin"
        if not all(
            isinstance(p, str) and re.fullmatch("[a-z][a-z0-9_]{0,47}", p)
            for p in projects
        ):
            return False
        return project_id in projects or (project_id is None and action == "read")
    except (KeyError, TypeError, OSError, ValueError, RecursionError):
        return False


def visible(headers, project_id: str) -> bool:
    return bool(project_id) and authorize(headers, "read", project_id)
