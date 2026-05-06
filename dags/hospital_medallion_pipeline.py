from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_DIR = "/opt/airflow/project"

default_args = {
    "owner": "safdar",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="hospital_medallion_pipeline",
    default_args=default_args,
    description="Hospital Multi Format Medallion Pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="*/2 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["hospital", "pyspark", "csv", "parquet", "delta", "medallion"],
) as dag:

    bronze_layer = BashOperator(
        task_id="run_bronze_layer",
        bash_command=f"cd {PROJECT_DIR} && python3 src/bronze.py",
    )

    silver_layer = BashOperator(
        task_id="run_silver_layer",
        bash_command=f"cd {PROJECT_DIR} && python3 src/silver.py",
    )

    gold_layer = BashOperator(
        task_id="run_gold_layer",
        bash_command=f"cd {PROJECT_DIR} && python3 src/gold.py",
    )

    bronze_layer >> silver_layer >> gold_layer