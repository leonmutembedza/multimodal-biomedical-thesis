from airflow.sdk import DAG
from pendulum import datetime

from thesis_ingest.projects.airflow import add_project_tasks
from thesis_ingest.projects.registry import releases

# Only expose this manual entry point on installations with the sample project.
project = next((r for r in releases() if r["id"] == "mimic_iv" and r.get("active")), None)
if project:
    with DAG(
        dag_id="mimic_dag",
        description="Run the active mimic_iv Workbook project (sample data)",
        start_date=datetime(2026, 1, 1),
        schedule=None,
        catchup=False,
        is_paused_upon_creation=False,
        max_active_runs=1,
        tags=["pipeline_type=ingestion"],
    ) as dag:
        add_project_tasks(dag, project)
