"""Airflow orchestration for the Bronze, Silver, and Gold pipelines."""

from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.python import (
    PythonOperator,
    ShortCircuitOperator,
)

from thesis_ingest.workflows import airflow_tasks as tasks

MODALITY_SOURCES = {
    "ppg": ("bidmc", "butppg", "vitaldb"),
    "audio": ("circor", "icbhi"),
    "image": ("nih_cxr14",),
}
SILVER_STEPS = {"ppg": "transform_quality_gate_and_promote_signal", "audio": "transform_quality_gate_and_promote_audio", "image": "transform_quality_gate_and_promote_image"}
GOLD_STEPS = {"ppg": "build_signal_features_labels_and_splits", "audio": "build_audio_features_labels_and_splits", "image": "build_image_model_input_labels_and_splits"}
PROCESSING_VERSION = "{{ dag_run.conf.get('processing_version', 'v3') }}"


def source_is_selected(source: str, **context: object) -> bool:
    dag_run = context.get("dag_run")
    conf = getattr(dag_run, "conf", None) or {}
    return conf.get("dataset") in (None, "all", source)


def _pipeline_dag(dag_id: str, stage: str) -> DAG:
    dag = DAG(
        dag_id,
        start_date=datetime(2024, 1, 1),
        schedule=None,
        catchup=False,
        max_active_tasks=4 if stage == "ingestion" else 1,
        max_active_runs=1,
        default_args={"retries": 2},
        tags=["multimodal-biomedical-pipeline", stage],
    )
    for modality, sources in MODALITY_SOURCES.items():
        for source in sources:
            task_key = f"{modality}_{source}"
            gate = ShortCircuitOperator(
                task_id=f"select_{task_key}",
                python_callable=source_is_selected,
                op_kwargs={"source": source},
                dag=dag,
            )
            if stage == "ingestion":
                validate = PythonOperator(
                    task_id=f"validate_{task_key}",
                    python_callable=tasks.validate_dataset,
                    op_kwargs={"dataset": source},
                    dag=dag,
                )
                prepare = PythonOperator(
                    task_id=f"prepare_source_{task_key}",
                    python_callable=tasks.prepare_bronze_source,
                    op_kwargs={"dataset": source},
                    dag=dag,
                )
                action = PythonOperator(
                    task_id=f"ingest_{task_key}",
                    python_callable=tasks.ingest_bronze_source,
                    op_kwargs={"dataset": source},
                    dag=dag,
                )
                reconcile = PythonOperator(
                    task_id=f"reconcile_bronze_{task_key}",
                    python_callable=tasks.reconcile_bronze,
                    op_kwargs={"dataset": source},
                    dag=dag,
                )
                gate >> validate >> prepare >> action >> reconcile
            elif stage == "silver":
                discover = PythonOperator(
                    task_id=f"discover_bronze_{task_key}",
                    python_callable=tasks.discover_silver_inputs,
                    op_kwargs={"dataset": source, "version": PROCESSING_VERSION},
                    dag=dag,
                )
                action = PythonOperator(
                    task_id=f"{SILVER_STEPS[modality]}_{task_key}",
                    python_callable=tasks.transform_and_quality_check_silver,
                    op_kwargs={
                        "dataset": source,
                        "executor": "{{ dag_run.conf.get('execution_mode', dag_run.conf.get('executor', 'local')) }}",
                        "spark_master": "{{ dag_run.conf.get('spark_master', 'local[*]') }}",
                        "spark_driver_host": "{{ dag_run.conf.get('spark_driver_host', '') }}",
                        "version": PROCESSING_VERSION,
                    },
                    dag=dag,
                )
                reconcile = PythonOperator(
                    task_id=f"reconcile_silver_{task_key}",
                    python_callable=tasks.reconcile_silver,
                    op_kwargs={"dataset": source, "version": PROCESSING_VERSION},
                    dag=dag,
                )
                gate >> discover >> action >> reconcile
            else:
                discover = PythonOperator(
                    task_id=f"discover_silver_{task_key}",
                    python_callable=tasks.discover_gold_inputs,
                    op_kwargs={"dataset": source, "version": PROCESSING_VERSION},
                    dag=dag,
                )
                action = PythonOperator(
                    task_id=f"{GOLD_STEPS[modality]}_{task_key}",
                    python_callable=tasks.create_features_labels_and_splits_gold,
                    op_kwargs={
                        "dataset": source,
                        "executor": "{{ dag_run.conf.get('execution_mode', dag_run.conf.get('executor', 'local')) }}",
                        "spark_master": "{{ dag_run.conf.get('spark_master', 'local[*]') }}",
                        "spark_driver_host": "{{ dag_run.conf.get('spark_driver_host', '') }}",
                        "version": PROCESSING_VERSION,
                    },
                    dag=dag,
                )
                register = PythonOperator(
                    task_id=f"register_gold_{task_key}",
                    python_callable=tasks.register_gold_outputs,
                    op_kwargs={"dataset": source, "transform_task_id": action.task_id},
                    dag=dag,
                )
                reconcile = PythonOperator(
                    task_id=f"reconcile_gold_{task_key}",
                    python_callable=tasks.reconcile_gold,
                    op_kwargs={"dataset": source, "version": PROCESSING_VERSION, "register_task_id": register.task_id},
                    dag=dag,
                )
                gate >> discover >> action >> register >> reconcile
    return dag


thesis_ingestion = _pipeline_dag("thesis_ingestion", "ingestion")
thesis_silver = _pipeline_dag("thesis_silver", "silver")
thesis_gold = _pipeline_dag("thesis_gold", "gold")
