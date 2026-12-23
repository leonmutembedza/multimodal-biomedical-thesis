"""Dashboard-only overrides. Credentials stay on the local API host."""
import json
import os
from tempfile import NamedTemporaryFile
from urllib.parse import urlsplit

from thesis_ingest.config import PROJECT_ROOT, get_settings

PROVIDERS = {
    "openai": ("OPENAI_API_KEY", "gpt-4o-mini"),
    "anthropic": ("ANTHROPIC_API_KEY", "claude-sonnet-4-6"),
    "gemini": ("GEMINI_API_KEY", "gemini-2.5-flash"),
    "ollama": (None, "llama3.2"),
}

_FILE = PROJECT_ROOT / ".runtime/dashboard-settings.json"
_values = json.loads(_FILE.read_text()) if _FILE.exists() else {}


def option(name, default=None):
    return _values.get(name, os.getenv(name, default))


def airflow(base):
    overrides = {k: v for k, v in _values.items() if k.startswith("airflow_")}
    return base.model_copy(update=overrides) if overrides else base


def pipeline_defaults():
    return dict(executor=_values.get("executor", "local"),
                spark_master=_values.get("spark_master", get_settings().spark_master),
                spark_driver_host=_values.get("spark_driver_host", os.getenv("SPARK_DRIVER_HOST", "")))


def public_settings():
    cfg = airflow(get_settings())
    return dict(**pipeline_defaults(), airflow_api_url=cfg.airflow_api_url,
                airflow_username=cfg.airflow_username, password_saved=bool(cfg.airflow_password),
                provider=option("provider", "offline"),
                providers={p: dict(model=option(p.upper() + "_MODEL", model),
                                   needs_key=bool(key), key_saved=bool(key and option(key)))
                           for p, (key, model) in PROVIDERS.items()})


def save(body):
    from thesis_ingest.processing.distributed import validate_spark_driver_host, validate_spark_master

    global _values
    if not isinstance(body, dict) or any(not isinstance(v, str) or len(v) > 4096 for v in body.values()):
        raise ValueError("Invalid settings")
    url = body.get("airflow_api_url", "").strip().rstrip("/")
    parsed = urlsplit(url)
    if (parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username is not None
            or parsed.query or parsed.fragment or parsed.port == 0 or any(c.isspace() for c in url)):
        raise ValueError("Enter an HTTP or HTTPS Airflow URL without credentials or query parameters")
    username = body.get("airflow_username", "").strip()
    if not username:
        raise ValueError("Enter an Airflow username")
    current = airflow(get_settings())
    updates = dict(airflow_api_url=url, airflow_username=username)
    if body.get("airflow_password"):
        updates["airflow_password"] = body["airflow_password"]
    elif url != current.airflow_api_url.rstrip("/") or username != current.airflow_username:
        raise ValueError("Re-enter the Airflow password when changing the server or username")
    master = validate_spark_master(body.get("spark_master", ""))
    host = body.get("spark_driver_host", "").strip()
    executor = body.get("executor")
    provider = body.get("provider")
    if executor not in ("local", "spark") or provider not in ("offline", *PROVIDERS):
        raise ValueError("Choose a supported executor and AI provider")
    if host or (executor == "spark" and master.startswith("spark://")):
        validate_spark_driver_host(host)
    updates.update(executor=executor, spark_master=master, spark_driver_host=host, provider=provider)
    if provider in PROVIDERS:
        key, default = PROVIDERS[provider]
        updates[provider.upper() + "_MODEL"] = body.get("model", "").strip() or default
        if key and body.get("api_key", "").strip():
            updates[key] = body["api_key"].strip()
        if key and not (updates.get(key) or option(key)):
            raise ValueError("Enter an API key for this provider")
    values = _values | updates
    _FILE.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile("w", dir=_FILE.parent, delete=False) as tmp:
        os.fchmod(tmp.fileno(), 0o600)
        json.dump(values, tmp)
    os.replace(tmp.name, _FILE)
    _values = values
