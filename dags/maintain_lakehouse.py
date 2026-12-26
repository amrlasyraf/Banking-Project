"""Daily housekeeping: checks for late rows, expires old table versions and removes old logs."""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

from pipeline_common import DEFAULT_ARGS, PIPELINE_PYTHON

LOG_RETENTION_DAYS = 30

with DAG(
    dag_id="maintain_lakehouse",
    description="Late-row check, Iceberg snapshot expiry and log cleanup",
    schedule="0 3 * * *",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    default_args=DEFAULT_ARGS,
    tags=["maintenance"],
) as dag:
    late_row_check = BashOperator(
        task_id="late_row_check",
        bash_command=f"{PIPELINE_PYTHON} -m bank_pipeline.maintenance late-rows",
    )
    expire_snapshots = BashOperator(
        task_id="expire_snapshots",
        bash_command=f"{PIPELINE_PYTHON} -m bank_pipeline.maintenance expire-snapshots",
    )
    clean_logs = BashOperator(
        task_id="clean_logs",
        bash_command=f"find /opt/airflow/logs -type f -mtime +{LOG_RETENTION_DAYS} -delete",
    )

    late_row_check >> expire_snapshots >> clean_logs
