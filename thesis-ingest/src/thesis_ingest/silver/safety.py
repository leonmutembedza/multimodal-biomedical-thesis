"""Sanitize Silver error strings before logging them to the remote catalog."""

from __future__ import annotations

from thesis_ingest.config import Settings, get_settings


def safe_error(error: Exception | str, settings: Settings | None = None) -> str:
    settings = settings or get_settings()
    message = str(error)
    for name in ("bronze_root", "silver_root", "gold_root"):
        root = getattr(settings, name, None)
        if root is None:
            continue
        for path in {str(root), str(root.resolve())}:
            if path and path != ".":
                message = message.replace(path, "<configured-data-root>")
    return message[:4000]
