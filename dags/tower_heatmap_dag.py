from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="tower_utilization_heatmap_dag",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["cdr", "spark"],
) as dag:
    run_job = BashOperator(
        task_id="run_tower_utilization_heatmap",
        bash_command=(
            "spark-submit --master spark://spark-master:7077 "
            "/opt/airflow/jobs/tower_heatmap.py "
            "--input /data/cdr_data.csv "
            "--output-root /output/tower_utilization_heatmap "
            "--run-id '{{ dag_run.run_id }}'"
        ),
    )

    run_job
