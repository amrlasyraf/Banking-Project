"""Copies BNM closing exchange rates into bronze.

BNM publishes the 17:00 rate shortly after the session closes, so the DAG runs at 17:30
and again at 18:30 on weekdays. A daily morning run covers any late publication or outage.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG
from airflow.timetables.trigger import MultipleCronTriggerTimetable

from pipeline_common import BRONZE_FX_RATES, DEFAULT_ARGS, PIPELINE_PYTHON, SKIP_EXIT_CODE

with DAG(
    dag_id="ingest_bnm_fx",
    description="Fetch BNM closing exchange rates to verified bronze batches",
    schedule=MultipleCronTriggerTimetable(
        "30 17,18 * * 1-5",
        "0 8 * * *",
        timezone="Asia/Kuala_Lumpur",
    ),
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    default_args=DEFAULT_ARGS,
    tags=["ingest", "bronze", "fx"],
) as dag:
    extract = BashOperator(
        task_id="extract",
        bash_command=f'{PIPELINE_PYTHON} -m bank_pipeline.extract_fx --scheduled "{{{{ dag_run.run_after }}}}"',
        skip_on_exit_code=SKIP_EXIT_CODE,
    )

    load_bronze = BashOperator(
        task_id="load_bronze",
        bash_command=(
            f"{PIPELINE_PYTHON} -m bank_pipeline.load_bronze "
            "--batch-id \"{{ ti.xcom_pull(task_ids='extract') }}\" --source bnm_fx"
        ),
        outlets=[BRONZE_FX_RATES],
    )

    extract >> load_bronze
