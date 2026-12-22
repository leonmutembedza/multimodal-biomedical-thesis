"""Build Airflow DAGs from published metadata without loading project code."""

from datetime import UTC, datetime


def dag_id(manifest: dict) -> str:
    return f"project_{manifest['id']}__{manifest['digest']}"


def _step_callable(manifest, step):
    # Keep release metadata out of PythonOperator's templated arguments.
    def execute(ti, run_id):
        from thesis_ingest.projects.runner import run_step

        inputs = [ti.xcom_pull(task_ids=key) for key in step["depends_on"]]
        return run_step(manifest, step["id"], run_id, ti.try_number, inputs)

    return execute


def add_project_tasks(dag, manifest):
    """Attach the release's dependency graph to a Workbook or generated DAG."""
    from airflow.providers.standard.operators.python import PythonOperator

    tasks = {
        step["id"]: PythonOperator(
            task_id=step["id"],
            retries=step.get("retries", 2),
            python_callable=_step_callable(manifest, step),
            show_return_value_in_logs=False,
            dag=dag,
        )
        for step in manifest["steps"]
    }
    for step in manifest["steps"]:
        for upstream in step["depends_on"]:
            tasks[upstream] >> tasks[step["id"]]


def build_dags():
    from airflow.sdk import DAG

    from thesis_ingest.projects import registry

    dags = {}
    for manifest in registry.releases():
        key = dag_id(manifest)
        if key in dags:
            continue
        dag = DAG(
            dag_id=key,
            schedule=manifest["schedule"] if manifest.get("active", False) else None,
            start_date=datetime(2024, 1, 1, tzinfo=UTC),
            catchup=False,
            is_paused_upon_creation=False,
            default_args={"retries": 2},
            max_active_runs=1,
        )
        add_project_tasks(dag, manifest)
        dag.validate()
        dags[key] = dag
    return dags
