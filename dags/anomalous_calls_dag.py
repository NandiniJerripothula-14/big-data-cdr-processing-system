from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="anomalous_call_detection_dag",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["cdr", "spark"],
) as dag:
    run_job = BashOperator(
        task_id="run_anomalous_call_detection",
        bash_command=(
            "spark-submit --master spark://spark-master:7077 "
            "/opt/airflow/jobs/anomalous_calls.py "
            "--input /data/cdr_data.csv "
            "--output-root /output/anomalous_call_detection "
            "--run-id '{{ dag_run.run_id }}'"
        ),
    )

    run_job
