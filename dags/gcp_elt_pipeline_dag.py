"""Apache Airflow DAG for GCP End-to-End ELT Pipeline."""

from datetime import datetime, timedelta

try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
except ImportError:  # Allows importing/syntax-checking outside an Airflow environment
    DAG = None
    PythonOperator = None

from src.pipeline.config import PipelineConfig
from src.pipeline.runner import run_pipeline


def _run_elt(**context):
    mode = context.get("dag_run").conf.get("mode", "incremental") if context.get("dag_run") else "incremental"
    return run_pipeline(PipelineConfig(source_path="data/sample_orders.csv", mode=mode))


if DAG is not None:
    default_args = {
        "owner": "data-engineering",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    }

    with DAG(
        dag_id="gcp_end_to_end_elt_pipeline",
        default_args=default_args,
        description="Incremental and Full-Refresh ELT pipeline to BigQuery",
        schedule="@daily",
        start_date=datetime(2026, 1, 1),
        catchup=False,
        tags=["gcp", "bigquery", "elt"],
    ) as dag:
        run_elt_task = PythonOperator(
            task_id="run_elt_pipeline",
            python_callable=_run_elt,
        )
