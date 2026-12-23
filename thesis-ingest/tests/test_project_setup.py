import subprocess

from thesis_ingest.projects import registry
from thesis_ingest.projects.setup import prepare


def test_setup_saves_dataset_and_prepares_all_layers(tmp_path, monkeypatch):
    monkeypatch.setattr(registry, "ROOT", tmp_path / "projects")
    roots = {layer: tmp_path / layer for layer in ("bronze", "silver", "gold")}
    monkeypatch.setattr(
        "thesis_ingest.projects.setup.preferred_root",
        lambda settings, layer: roots[layer],
    )
    calls = []

    def acl(args, **kwargs):
        calls.append(args)
        return subprocess.CompletedProcess(args, 0)

    monkeypatch.setattr(subprocess, "run", acl)
    files = {
        "pipeline.yaml": 'id: demo\nversion: "1.0"\nconfig: {}\nsteps:\n  - id: ingest\n    entrypoint: source:run\n    layer: bronze\n',
        "source.py": "def run(ctx):\n    return ctx.write_bytes('data.csv', b'x\\n1\\n')\n",
    }
    updated, manifest, paths = prepare(files, "patient_records")
    assert manifest["config"]["dataset_name"] == "patient_records"
    assert all((roots[layer] / "projects/demo").is_dir() for layer in roots)
    assert set(paths) == set(roots)
    assert registry.validate(updated)["config"]["dataset_name"] == "patient_records"
    assert len(calls) == 6


def test_setup_rejects_bad_dataset_name(tmp_path, monkeypatch):
    monkeypatch.setattr(registry, "ROOT", tmp_path)
    for name in ("", "../escape", "Upper", "bad-name"):
        try:
            prepare(
                {
                    "pipeline.yaml": "id: demo\nversion: '1'\nsteps:\n  - id: ingest\n    entrypoint: source:run\n    layer: bronze\n",
                    "source.py": "def run(ctx):\n    return ctx.write_bytes('x', b'x')\n",
                },
                name,
            )
        except ValueError:
            pass
        else:
            raise AssertionError("invalid name was accepted")
