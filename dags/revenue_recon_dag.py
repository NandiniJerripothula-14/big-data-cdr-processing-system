from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="revenue_reconciliation_dag",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["cdr", "spark"],
) as dag:
    run_job = BashOperator(
        task_id="run_revenue_reconciliation",
        bash_command=(
            "spark-submit --master spark://spark-master:7077 "
            "/opt/airflow/jobs/revenue_recon.py "
            "--input /data/cdr_data.csv "
            "--output-root /output/revenue_reconciliation "
            "--run-id '{{ dag_run.run_id }}'"
        ),
    )

    run_job
