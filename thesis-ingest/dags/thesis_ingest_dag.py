from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

SOURCES = ("bidmc", "butppg", "vitaldb", "circor", "icbhi", "nih_cxr14")

with DAG("thesis_ingestion", start_date=datetime(2024, 1, 1), schedule=None, catchup=False, max_active_tasks=2) as dag:
    for source in SOURCES:
        BashOperator(task_id=f"ingest_{source}", bash_command=f"thesis-ingest run {source}", retries=2)
