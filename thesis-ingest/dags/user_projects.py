"""Expose published project DAGs to Airflow discovery."""

from thesis_ingest.projects.airflow import build_dags

globals().update(build_dags())
