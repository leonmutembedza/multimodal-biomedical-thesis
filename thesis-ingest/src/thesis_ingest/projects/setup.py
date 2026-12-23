"""Prepare storage grants before publishing a local Workbook project."""

import os
import re
import subprocess
import tempfile

import yaml

from thesis_ingest.config import get_settings
from thesis_ingest.storage import preferred_root

from . import registry


def prepare(files, name):
    if not isinstance(name, str) or not re.fullmatch(r"[a-z][a-z0-9_]{0,47}", name):
        raise ValueError(
            "Dataset name must start with a lowercase letter and use up to 48 letters, digits or underscores"
        )
    cfg = yaml.safe_load(files["pipeline.yaml"])
    cfg.setdefault("config", {})["dataset_name"] = name
    files = dict(files, **{"pipeline.yaml": yaml.safe_dump(cfg, sort_keys=False)})
    manifest = registry.validate(files)
    cfg["config"]["storage"] = {}
    for layer in ("bronze", "silver", "gold"):
        cfg["config"]["storage"][layer] = str(preferred_root(get_settings(), layer).resolve() / "projects" / cfg["id"])
    files = dict(files, **{"pipeline.yaml": yaml.safe_dump(cfg, sort_keys=False)})
    manifest = registry.validate(files)
    paths = {}
    created = []
    try:
        for layer in ("bronze", "silver", "gold"):
            root = preferred_root(get_settings(), layer).resolve()
            target = root / "projects" / manifest["id"]
            # Use the same namespace as runtime.execute and preserve release/run lineage.
            if target.resolve() != target:
                raise ValueError("Symlink in project storage path")
            if not target.exists():
                target.mkdir(parents=True)
                created.append(target)
            for directory in (target.parent, target):
                subprocess.run(
                    [
                        "setfacl",
                        "-m",
                        f"u:{os.getuid()}:rwx,u:50000:rwx,d:u:{os.getuid()}:rwx,d:u:50000:rwx,d:g::---,d:o::---",
                        str(directory),
                    ],
                    check=True,
                    capture_output=True,
                )
            with tempfile.TemporaryFile(dir=target) as probe:
                probe.write(b"storage check")
            paths[layer] = str(target)
    except Exception:
        for target in reversed(created):
            try:
                target.rmdir()
            except OSError:
                pass
        raise
    return files, manifest, paths
