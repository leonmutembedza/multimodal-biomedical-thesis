import runpy
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from thesis_ingest import projects
from thesis_ingest.projects.airflow import _step_callable, dag_id


def release(digest, schedule="@daily"):
    return {
        "id": "sample",
        "version": "1.0",
        "digest": digest,
        "schedule": schedule,
        "steps": [
            {
                "id": key,
                "entrypoint": "unavailable_project_code:run",
                "runtime": "python",
                "layer": "bronze",
                "depends_on": parents,
                "quality": [],
            }
            for key, parents in [("join", ["b", "a"]), ("a", []), ("b", [])]
        ],
    }


def test_release_identity():
    manifest = release("a" * 64)
    assert dag_id(manifest) == dag_id(dict(manifest, schedule=None))
    assert dag_id(manifest) != dag_id(release("b" * 64))
    assert dag_id(manifest) != dag_id(dict(manifest, id="other"))


def test_step_passes_ordered_artifacts_and_attempt(monkeypatch):
    manifest = release("a" * 64)
    run_step = Mock(return_value={"uri": "/joined"})
    monkeypatch.setitem(
        sys.modules, "thesis_ingest.projects.runner", SimpleNamespace(run_step=run_step)
    )
    ti = Mock(try_number=2)
    ti.xcom_pull.side_effect = lambda task_ids: {"uri": "/" + task_ids}
    execute = _step_callable(manifest, manifest["steps"][0])
    assert execute(ti, "manual__1") == {"uri": "/joined"}
    assert ti.xcom_pull.call_args_list == [call(task_ids="b"), call(task_ids="a")]
    run_step.assert_called_once_with(
        manifest, "join", "manual__1", 2, [{"uri": "/b"}, {"uri": "/a"}]
    )


@pytest.mark.parametrize("schedule", ["@daily", None])
def test_discovery_and_current_schedule(monkeypatch, schedule):
    pytest.importorskip("airflow.sdk")
    current = dict(release("a" * 64, schedule), active=True)
    old = release("b" * 64)
    registry = SimpleNamespace(releases=lambda: [current, old, current])
    monkeypatch.setattr(projects, "registry", registry, raising=False)
    namespace = runpy.run_path(str(Path(__file__).parents[1] / "dags/user_projects.py"))
    assert namespace[dag_id(old)].schedule is None
    dag = namespace[dag_id(current)]
    assert dag.schedule == schedule
    assert dag.is_paused_upon_creation is False
    task = dag.get_task("join")
    assert task.upstream_task_ids == {"a", "b"}
    assert task.retries == 2
    assert task.show_return_value_in_logs is False
    assert "unavailable_project_code" not in sys.modules
