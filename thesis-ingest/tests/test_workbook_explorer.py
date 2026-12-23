import pytest

from thesis_ingest import workbook
from thesis_ingest.projects import api, registry


@pytest.fixture(autouse=True)
def workspace(tmp_path, monkeypatch):
    monkeypatch.delenv("PIPELINE_SHARED", raising=False)
    monkeypatch.setattr(workbook, "api_is_loopback", lambda: True)
    monkeypatch.setattr(workbook, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(workbook, "DAGS_DIR", tmp_path / "dags")
    monkeypatch.setattr(workbook, "WORKBOOK_DIR", tmp_path / "dags/workbook")
    monkeypatch.setattr(workbook, "DRAFT_DIR", tmp_path / "drafts")
    monkeypatch.setattr(registry, "ROOT", tmp_path / "projects")
    monkeypatch.setattr(registry, "BUILTINS", tmp_path / "builtin")


def change(kind, key, new=None):
    return api.dispatch(
        "POST",
        "/api/projects/explorer",
        {
            "kind": kind,
            "id": key,
            "operation": "rename" if new else "delete",
            "name": new,
        },
        {},
    )


def test_dag_rename_preserves_distinct_draft_and_release():
    source = 'PIPELINE_NAME = "demo"\ndag = DAG(dag_id="demo")\n'
    workbook.create_dag("demo", source + "# unfinished\n")
    workbook._write_atomic(workbook.WORKBOOK_DIR / "demo.py", source, published=True)
    change("dag", "demo", "renamed")
    expected = source.replace('dag_id="demo"', 'dag_id="renamed"')
    assert workbook.read_dag("renamed")["source"] == expected + "# unfinished\n"
    assert (workbook.WORKBOOK_DIR / "renamed.py").read_text() == expected
    change("dag", "renamed")
    assert workbook.files() == []


def test_project_rename_preserves_comments_and_prevents_overwrite():
    registry.save({"pipeline.yaml": "id: original # keep\n", "main.py": "pass"})
    registry.save({"pipeline.yaml": "id: existing\n"})
    with pytest.raises(ValueError):
        change("project", "original", "existing")
    change("project", "original", "renamed")
    assert registry.read("renamed") == {
        "pipeline.yaml": 'id: "renamed" # keep\n',
        "main.py": "pass",
    }
    change("project", "renamed")
    assert [p["id"] for p in registry.projects()] == ["existing"]


def test_explorer_protects_system_files_and_shared_projects(monkeypatch):
    workbook.DAGS_DIR.mkdir()
    (workbook.DAGS_DIR / "system.py").write_text("pass")
    with pytest.raises(PermissionError):
        change("dag", "system")
    with pytest.raises(ValueError):
        change("project", "../escape")
    with pytest.raises(ValueError):
        change("dag", "../escape")
    monkeypatch.setenv("PIPELINE_SHARED", "1")
    with pytest.raises(PermissionError):
        change("project", "demo")


def test_create_does_not_replace_an_existing_draft():
    files = {"pipeline.yaml": "id: example\n", "main.py": "pass"}
    registry.create_project(files)
    with pytest.raises(ValueError, match="already exists"):
        registry.create_project({**files, "main.py": "changed"})
    assert registry.read("example") == files
