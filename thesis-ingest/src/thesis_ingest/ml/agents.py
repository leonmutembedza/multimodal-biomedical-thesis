"""Read-only run analysis with local, review-only follow-up proposals."""

import json
import math
import sqlite3
from collections import Counter
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from statistics import mean
from uuid import uuid4

import httpx

from thesis_ingest.dashboard_settings import PROVIDERS, option

TOOLS = ("status", "metrics", "duration", "algorithms")
BUILTINS = [
    ("health", "Run health", "Check completion and investigate failures", ["status"]),
    ("quality", "Metric review", "Check metric coverage and spread", ["metrics"]),
    ("speed", "Runtime review", "Review elapsed time and slow runs", ["duration"]),
    ("coverage", "Algorithm coverage", "Identify gaps in algorithm coverage", ["algorithms"]),
    ("compare", "Experiment comparison", "Review algorithm coverage and metric comparability", ["algorithms", "metrics"]),
    ("summary", "Project briefing", "Summarize progress and evaluation gaps", list(TOOLS)),
]
METRICS = {
    "accuracy", "precision", "recall", "f1", "f1_macro", "roc_auc", "auc",
    "mae", "mse", "rmse", "r2", "silhouette", "inertia", "outlier_rate",
}


def _field(body, key, limit=2000):
    value = body.get(key)
    if not isinstance(value, str) or not value.strip() or len(value) > limit:
        raise ValueError(f"Invalid {key} (1–{limit} characters required)")
    return value.strip()


def _runs(root):
    for path in (root / "runs").glob("*/run.json"):
        if path.is_symlink() or path.parent.is_symlink():
            continue
        try:
            run = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if isinstance(run, dict) and isinstance(run.get("config"), dict):
            config = run["config"]
            if config.get("algorithm") == "custom" and (
                run.get("status") != "succeeded" or "model.joblib" not in run.get("artifacts", [])
            ):
                continue
            scope = (config.get("dataset"), config.get("version"))
            if all(isinstance(s, str) and s for s in scope):
                yield scope, run


def _number(value):
    return type(value) in (float, int) and abs(value) < 1e100 and math.isfinite(value)


def _summary(values):
    return {"n": len(values), "min": min(values), "mean": mean(values), "max": max(values)}


def _aggregate(runs, tools):
    result = {"runs": len(runs)}
    for tool in tools:
        if tool in ("status", "algorithms"):
            allowed = ("queued", "pending", "running", "completed", "succeeded", "success",
                       "failed", "cancelled", "canceled", "error")
            values = [r.get("status") for r in runs]
            if tool == "algorithms":
                allowed = ("logistic", "forest", "xgboost", "svm", "kmeans", "isolation", "linear", "custom")
                values = [r["config"].get("algorithm") for r in runs]
            result[tool] = dict(Counter(v if v in allowed else "other" for v in values))
        elif tool == "duration":
            seconds = [r["duration_s"] for r in runs if _number(r.get("duration_s")) and r["duration_s"] >= 0]
            result[tool] = {"seconds": _summary(seconds)} if seconds else {}
        elif tool == "metrics":
            metrics = [r["metrics"] for r in runs if isinstance(r.get("metrics"), dict)]
            result[tool] = {
                name: _summary(values) for name in sorted(METRICS)
                if (values := [m[name] for m in metrics if _number(m.get(name))])
            }
    return result


def _offline(data, question):
    if not data["runs"]:
        return "No readable runs in this scope. Record a baseline run before interpreting results."
    lines = [f"Reviewed {data['runs']} runs."]
    for tool, group in data.items():
        if tool == "runs":
            continue
        if not group:
            lines.append(f"No supported {tool} values recorded.")
        for label, value in group.items():
            if isinstance(value, dict):
                key = "max" if "max" in question.lower() else "min" if "min" in question.lower() else "mean"
                lines.append(f"{label} · {key} {value[key]:.4g}, range {value['min']:.4g}–{value['max']:.4g} "
                             f"({value['n']}/{data['runs']} runs)")
            else:
                lines.append(f"{label} · {value} ({value/data['runs']:.1%})")
    if "metrics" in data:
        lines.append("Check that targets and splits match before comparing scores. These summaries pool runs.")
    return "\n".join(lines)


def _generate(provider, prompt, model=None):
    env, default = PROVIDERS[provider]
    key = option(env) if env else None
    if env and not key:
        raise ValueError(f"Configure {env} on the server")
    model = model or option(provider.upper() + "_MODEL", default)
    payload = {"model": model, "messages": [{"role": "user", "content": prompt}]}
    headers = {}
    if provider == "openai":
        url = "https://api.openai.com/v1/chat/completions"
        headers = {"Authorization": f"Bearer {key}"}
    elif provider == "anthropic":
        url = "https://api.anthropic.com/v1/messages"
        headers = {"x-api-key": key, "anthropic-version": "2023-06-01"}
        payload["max_tokens"] = 1024
    elif provider == "gemini":
        if not model.replace("-", "").replace(".", "").isalnum():
            raise ValueError("Invalid Gemini model")
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
        headers = {"x-goog-api-key": key}
        payload = {"contents": [{"parts": [{"text": prompt}]}]}
    else:
        url = "http://127.0.0.1:11434/api/chat"
        payload["stream"] = False
    try:
        response = httpx.post(url, headers=headers, json=payload, timeout=60, trust_env=False)
        data = response.raise_for_status().json()
        if provider == "openai":
            answer = data["choices"][0]["message"]["content"]
        elif provider == "anthropic":
            answer = data["content"][0]["text"]
        elif provider == "gemini":
            answer = data["candidates"][0]["content"]["parts"][0]["text"]
        else:
            answer = data["message"]["content"]
        if isinstance(answer, str) and answer.strip():
            return answer.strip()
    except (httpx.HTTPError, ValueError, KeyError, TypeError, IndexError):
        pass
    raise ValueError(f"{provider} returned no usable answer. Check server settings and availability.")


def handle(method: str, path: str, body: dict, root: Path) -> dict:
    root.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(root / "agents.sqlite3")) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS agents (data TEXT)")
        db.execute("CREATE TABLE IF NOT EXISTS history (id TEXT PRIMARY KEY, data TEXT, decision TEXT)")
        agents = [dict(id=i, name=n, instructions=p, tools=t) for i, n, p, t in BUILTINS]
        agents.extend(json.loads(row[0]) for row in db.execute("SELECT data FROM agents"))
        if (method, path) == ("GET", "agents"):
            scopes = sorted({scope for scope, _ in _runs(root)})
            history = db.execute("SELECT data, decision FROM history ORDER BY rowid DESC")
            return dict(default_provider=option("provider", "offline"), agents=agents, tools=list(TOOLS), providers=["offline", *PROVIDERS],
                        models={p: option(p.upper() + "_MODEL", default)
                                for p, (_, default) in PROVIDERS.items()},
                        scopes=[dict(dataset=d, version=v) for d, v in scopes],
                        history=[dict(json.loads(data), decision=status) for data, status in history])
        if method != "POST" or not isinstance(body, dict):
            raise ValueError("Invalid agent request")
        if path in ("agents", "agents/preview"):
            tools = body.get("tools")
            if not isinstance(tools, list) or not tools or any(t not in TOOLS for t in tools):
                raise ValueError("Select supported read tools")
            agent = dict(id=uuid4().hex, name=_field(body, "name", 80),
                         instructions=_field(body, "instructions"), tools=list(dict.fromkeys(tools)))
            scope = body.get("scope")
            if scope is not None:
                if not isinstance(scope, dict):
                    raise ValueError("Invalid dataset version")
                agent["scope"] = dict(dataset=_field(scope, "dataset"), version=_field(scope, "version"))
            agent["description"] = str(body.get("description", ""))[:180]
            agent["icon"] = str(body.get("icon", "bot"))[:20]
            agent["provider"] = body.get("provider", "offline")
            agent["model"] = str(body.get("model", "")).strip()[:100]
            if agent["provider"] not in ("offline", *PROVIDERS):
                raise ValueError("Unknown provider")
            if path == "agents":
                db.execute("INSERT INTO agents VALUES (?)", (json.dumps(agent),))
                return agent
        elif path == "agents/ask":
            agent = next((a for a in agents if a["id"] == body.get("agent")), None)
        elif path == "agents/decision":
            decision = body.get("decision")
            if decision not in ("approved", "rejected"):
                raise ValueError("Invalid decision")
            updated = db.execute("UPDATE history SET decision=? WHERE id=? AND decision='pending'",
                                 (decision, _field(body, "id")))
            if not updated.rowcount:
                raise ValueError("No pending action found")
            return {"decision": decision}
        else:
            raise ValueError("Unknown agent route")
        provider = body.get("provider", "offline")
        if not agent or provider not in ("offline", *PROVIDERS):
            raise ValueError("Unknown agent or provider")
        if provider != "offline" and body.get("confirmed") is not True:
            raise ValueError("Confirm this provider request first")
        question = _field(body, "question")
        scope = (_field(body, "dataset"), _field(body, "version"))
        if agent.get("scope") and agent["scope"] != dict(dataset=scope[0], version=scope[1]):
            raise ValueError("This agent is limited to its configured dataset version")
        thread = body.get("thread") or uuid4().hex
        if not isinstance(thread, str) or len(thread) > 80:
            raise ValueError("Invalid conversation")
        model = str(body.get("model", "")).strip()[:100]
        runs = [r for s, r in _runs(root) if s == scope]
        data = _aggregate(runs, agent["tools"])
        if provider == "offline":
            answer = _offline(data, question)
        else:
            previous = []
            if path == "agents/ask":
                for (raw,) in db.execute("SELECT data FROM history ORDER BY rowid DESC"):
                    turn = json.loads(raw)
                    if (turn.get("thread") == thread and turn.get("agent_id") == agent["id"]
                            and (turn["dataset"], turn["version"]) == scope and turn["provider"] == provider):
                        previous.append([turn["question"], turn["answer"][:2000]])
                        if len(previous) == 4:
                            break
            answer = _generate(provider, f"Use only these pooled run aggregates. No clinical advice or actions.\n"
                               f"{agent['instructions']}\nPrevious exchanges: {json.dumps(previous[::-1])}\n"
                               f"{question}\n{json.dumps(data)}", model)
        proposal = "Review " + ", ".join(agent["tools"]) + " for this dataset version."
        if any(data.get("status", {}).get(k) for k in ("failed", "error")):
            proposal = "Investigate failed runs before repeating the experiments."
        elif not runs:
            proposal = "Plan a baseline experiment for this dataset version."
        item = dict(id=uuid4().hex, created_at=datetime.now(UTC).isoformat(), agent=agent["name"],
                    dataset=scope[0], version=scope[1], provider=provider, question=question,
                    agent_id=agent["id"], thread=thread, model=model,
                    answer=answer, aggregates=data, proposal=proposal)
        if path == "agents/preview":
            return item
        db.execute("INSERT INTO history VALUES (?, ?, 'pending')", (item["id"], json.dumps(item)))
        return dict(item, decision="pending")
