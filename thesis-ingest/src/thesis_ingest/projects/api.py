"""Synchronous dashboard routes for pipeline projects."""

import os
import re
from urllib.parse import quote

import yaml

from thesis_ingest import workbook


def _project_id(value) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[a-z][a-z0-9_]{0,47}", value):
        raise ValueError("Invalid project id")
    return value


def _draft_id(files) -> str:
    if not isinstance(files, dict) or not all(
        isinstance(k, str) and isinstance(v, str) for k, v in files.items()
    ):
        raise ValueError("Expected a map of filenames to source text")
    # Saving unfinished Python must not require a valid pipeline.
    try:
        source = files.get("pipeline.yaml", "")
        if any(
            isinstance(token, yaml.tokens.AliasToken) for token in yaml.scan(source)
        ):
            raise ValueError("YAML aliases are unsupported")
        config = yaml.safe_load(source)
    except (yaml.YAMLError, RecursionError, OverflowError) as exc:
        raise ValueError("Invalid pipeline.yaml") from exc
    return _project_id(config.get("id") if isinstance(config, dict) else None)


def dispatch(method, path, body, headers) -> dict:
    from . import registry

    shared = os.getenv("PIPELINE_SHARED") == "1"
    if shared:
        from . import auth

    if method == "GET" and path == "/api/projects":
        if shared and not auth.authorize(headers, "read", None):
            raise PermissionError("Project access denied")
        return {
            "projects": [
                item
                for item in registry.projects()
                if not shared or auth.visible(headers, item["id"])
            ]
        }

    if not path.startswith("/api/projects/"):
        raise ValueError("Unknown project route")
    action = path.removeprefix("/api/projects/")
    if method == "GET":
        project_id = _project_id(action)
        if shared and not auth.authorize(headers, "read", project_id):
            raise PermissionError("Project access denied")
        from . import catalog

        return {
            "files": registry.read(project_id),
            "history": catalog.history(project_id),
            "releases": [r for r in registry.releases() if r["id"] == project_id],
        }

    if method != "POST" or action not in {
        "save",
        "validate",
        "publish",
        "test",
        "run",
        "rollback",
        "explorer",
    }:
        raise ValueError("Unknown project route")
    if not shared and not workbook.api_is_loopback():
        raise PermissionError("Project writes require a loopback API")
    if shared and action == "test":
        raise PermissionError("Sample testing is disabled in shared mode")
    if not isinstance(body, dict) or not body:
        raise ValueError("Expected a nonempty JSON object")

    if action == "explorer":
        if shared:
            raise PermissionError("Explorer changes require a local dashboard")
        kind, operation = body.get("kind"), body.get("operation")
        key = body.get("id")
        if operation == "create" and kind == "project":
            return registry.create_project(body.get("files"))
        if operation not in ("rename", "delete") or not isinstance(key, str):
            raise ValueError("Invalid explorer action")
        new_id = body.get("name") if operation == "rename" else None
        if operation == "rename" and not isinstance(new_id, str):
            raise ValueError("A new name is required")
        if kind == "dag":
            return workbook.manage_dag(key, new_id)
        if kind == "project":
            return registry.manage_project(key, new_id)
        raise ValueError("Unknown explorer item")

    files = body.get("files")
    release_action = action in {"run", "rollback"}
    project_id = _project_id(body.get("id")) if release_action else _draft_id(files)
    if shared and not auth.authorize(headers, action, project_id):
        raise PermissionError("Project access denied")

    if action in {"validate", "test"}:
        manifest = registry.validate(files)
        if action == "validate" and body.get("dataset_name") is not None:
            if shared:
                raise PermissionError(
                    "Dataset storage setup requires the local dashboard"
                )
            from .setup import prepare

            files, manifest, storage = prepare(files, body["dataset_name"])
            return {"manifest": manifest, "files": files, "storage": storage}
        response = {"manifest": manifest}
        if action == "test":
            from . import runner

            response["result"] = runner.test_project(files)
        return response

    releases = [r for r in registry.releases() if r["id"] == project_id]
    if action != "run" and any(r.get("builtin") for r in releases):
        raise PermissionError("Built-in projects are read-only")
    if release_action:
        digest = body.get("digest")
        if not isinstance(digest, str) or not digest:
            raise ValueError("Expected a release digest")
        manifest = next((r for r in releases if r["digest"] == digest), None)
        if manifest is None:
            raise ValueError("Unknown project release")
        if action == "rollback":
            return {"manifest": registry.rollback(project_id, digest)}

        from thesis_ingest import dashboard_api

        from . import airflow

        dag = quote(airflow.dag_id(manifest), safe="")
        url = f"{dashboard_api.airflow_api_v2_url()}/dags/{dag}/dagRuns"
        return dashboard_api._airflow_json_request(
            url, b'{"logical_date":null}', "POST"
        )

    if action == "save":
        return {"manifest": registry.save(files)}
    return {"manifest": registry.publish(files)}
