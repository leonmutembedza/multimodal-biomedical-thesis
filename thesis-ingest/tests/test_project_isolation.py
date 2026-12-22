import hashlib
import json
import subprocess
from pathlib import Path

import pytest

from thesis_ingest.projects import auth, isolation


@pytest.mark.parametrize(
    "role,actions",
    [
        ("viewer", {"read"}),
        ("operator", {"read", "run"}),
        ("editor", {"read", "run", "save", "validate", "publish"}),
        ("admin", {"read", "run", "save", "validate", "publish", "rollback"}),
    ],
)
def test_scopes(monkeypatch, tmp_path, role, actions):
    headers = {"authorization": "Bearer example"}
    digest = hashlib.sha256(b"example").hexdigest()
    path = tmp_path / "grants.json"
    monkeypatch.setenv("PIPELINE_AUTH_FILE", str(path))
    assert not auth.visible(headers, "study")
    for projects in (["study"], ["*"], "study", [], [None]):
        path.write_text(json.dumps({digest: {"role": role, "projects": projects}}))
        wildcard = projects == ["*"] and role == "admin"
        assert auth.visible(headers, "other") == wildcard
        assert not auth.visible({"Authorization": "Bearer wrong"}, "study")
        assert not auth.visible({**headers, "Authorization": "Bearer example"}, "study")
        for action in (
            "read",
            "run",
            "save",
            "validate",
            "publish",
            "rollback",
            "test",
            "unknown",
        ):
            expected = (projects == ["study"] or wildcard) and action in actions
            assert auth.authorize(headers, action, "study") == expected


@pytest.fixture
def remote(tmp_path, monkeypatch):
    for name in ("ca.pem", "cert.pem", "key.pem"):
        (tmp_path / name).touch()
    monkeypatch.setenv("PIPELINE_TASK_IMAGE", "example/task@sha256:" + "a" * 64)
    monkeypatch.setenv("DOCKER_HOST", "tcp://worker.example:2376")
    monkeypatch.setenv("DOCKER_CERT_PATH", str(tmp_path))
    monkeypatch.setenv("DOCKER_TLS_VERIFY", "1")
    monkeypatch.delenv("PIPELINE_SECRETS_DIR", raising=False)
    monkeypatch.setattr(isolation.os, "geteuid", lambda: 50000)
    calls = []
    monkeypatch.setattr(subprocess, "run", lambda args, **kw: calls.append((args, kw)))
    return calls


@pytest.mark.parametrize(
    "key,value",
    [
        ("DOCKER_HOST", "unix:///var/run/docker.sock"),
        ("DOCKER_TLS_VERIFY", "0"),
        ("DOCKER_CERT_PATH", ""),
        ("PIPELINE_TASK_IMAGE", "example/task:latest"),
    ],
)
def test_no_local_fallback(remote, monkeypatch, key, value):
    monkeypatch.setenv(key, value)
    with pytest.raises(ValueError):
        isolation._launch([], {})
    assert not remote


def test_timeout_cleanup(remote, monkeypatch):
    def timeout(args, **kw):
        remote.append(args)
        if args[1] == "run":
            raise subprocess.TimeoutExpired(args, 900)

    monkeypatch.setattr(subprocess, "run", timeout)
    with pytest.raises(RuntimeError):
        isolation._launch([], {})
    run, cleanup = remote
    assert cleanup == ["docker", "rm", "-f", run[run.index("--name") + 1]]


@pytest.mark.parametrize(
    "scenario", ["success", "escape", "symlink", "corrupt", "quarantine"]
)
def test_task_boundary(remote, monkeypatch, tmp_path, scenario):
    source = tmp_path / "source"
    source.mkdir()
    (source / "ingest.py").write_text(
        "def run(ctx): return ctx.write_bytes('file.csv', b'x')"
    )
    manifest = {
        "id": "demo",
        "version": "1.0",
        "steps": [
            {
                "id": "ingest",
                "layer": "bronze",
                "runtime": "python",
                "entrypoint": "ingest:run",
            },
            {
                "id": "clean",
                "layer": "silver",
                "runtime": "python",
                "depends_on": ["ingest"],
            },
        ],
    }
    roots = {"bronze": str(tmp_path / "bronze"), "silver": str(tmp_path / "silver")}
    item = isolation.runtime.execute(source, manifest, "ingest", "r1", [], roots)
    secrets = tmp_path / "secrets" / "demo" / "clean"
    secrets.mkdir(parents=True)
    (secrets / "key").write_text("secret-value")
    monkeypatch.setenv("PIPELINE_SECRETS_DIR", str(tmp_path / "secrets"))
    monkeypatch.setenv("DOCKER_CONTEXT", "local")
    monkeypatch.setenv("CATALOG_DSN", "sensitive")

    def worker(command, **kw):
        remote.append(command)
        assert {
            "--network=none",
            "--read-only",
            "--cap-drop=ALL",
            "--memory=4g",
            "--cpus=2",
            "--pids-limit=256",
            "--security-opt=no-new-privileges",
        } <= set(command)
        assert "DOCKER_CONTEXT" not in kw["env"] and "CATALOG_DSN" not in kw["env"]
        assert b"secret-value" not in kw["input"]
        assert json.loads(kw["input"])["inputs"][0]["uri"] == "/inputs/ingest/file.csv"
        mounts = [v for v in command if v.startswith("type=bind")]
        assert len(mounts) == 4
        assert all(m.endswith(",readonly") for m in mounts[:-1])
        assert f"src={source},dst=/release," in mounts[0]
        assert f"src={item['uri']},dst=/inputs/ingest/file.csv," in mounts[1]
        assert f"src={secrets},dst=/run/secrets," in mounts[2]
        stage = Path(mounts[-1].split("src=")[1].split(",dst=/output")[0])
        section = "quarantine" if scenario == "quarantine" else "data"
        folder = stage / "projects/demo" / hashlib.sha256(b"r1").hexdigest() / "clean"
        path = folder / section / "out.csv"
        path.parent.mkdir(parents=True)
        path.write_bytes(b"x")
        uri = str(Path("/output") / path.relative_to(stage))
        if scenario == "escape":
            uri = "/etc/passwd"
        if scenario == "symlink":
            (folder / "link").symlink_to(tmp_path)
        if scenario == "corrupt":
            path.write_bytes(b"y")
        metrics = {
            "bytes": 1,
            "failures": ["min_bytes"] if scenario == "quarantine" else [],
        }
        (folder / "artifact.json").write_text(
            json.dumps(
                {
                    "uri": uri,
                    "sha256": item["sha256"],
                    "metrics": metrics,
                }
            )
        )

    monkeypatch.setattr(subprocess, "run", worker)
    args = (source, manifest, "clean", "r1", [item], roots)
    with pytest.raises(ValueError):
        isolation.execute(*args, spark_master="spark://cluster")
    with pytest.raises(ValueError):
        isolation.execute(*args[:4], [{**item, "uri": str(secrets / "key")}], roots)
    assert not remote
    if scenario == "success":
        result = isolation.execute(*args)
        assert Path(result["uri"]).read_bytes() == b"x"
        assert result["inputs"][0]["uri"] == item["uri"]
        assert isolation.execute(*args) == result
    elif scenario == "quarantine":
        with pytest.raises(isolation.runtime.QualityError):
            isolation.execute(*args)
    else:
        with pytest.raises(ValueError):
            isolation.execute(*args)
        assert not list((tmp_path / "silver").rglob("artifact.json"))
    assert len(remote) == 1
