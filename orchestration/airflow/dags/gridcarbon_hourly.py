"""The scheduled run, locally: one task calling `gridcarbon run hourly` (specs/006, D-35, D-36).

No logic here (ADR-0003). The command takes the run lock, runs every step and records it; the
Container Apps Job calls the same command. No retries: a failed hour is done again by the next
one. Exit 3 (another command holds the lock) skips the task; any other non-zero exit fails it.
"""

from datetime import timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    dag_id="gridcarbon_hourly",
    schedule="17 * * * *",
    catchup=False,
    max_active_runs=1,
):
    BashOperator(
        task_id="run_hourly",
        # gridcarbon's own environment in the image, not Airflow's.
        bash_command="/opt/gridcarbon/bin/gridcarbon run hourly",
        skip_on_exit_code=[3],
        retries=0,
        execution_timeout=timedelta(minutes=50),
    )
