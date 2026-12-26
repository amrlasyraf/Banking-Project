"""Copies changed core-banking rows into bronze.

Each run continues from the end of the last loaded batch, so a missed or failed run
needs no catch-up: the next run picks up everything since. Only one run is active at
a time. To re-extract a past period, trigger the DAG with from_ts and to_ts.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

from pipeline_common import BRONZE_CORE_BANKING, DEFAULT_ARGS, PIPELINE_PYTHON, SKIP_EXIT_CODE

# A manual window must be an ISO date or timestamp, for example 2026-11-18T00:00:00+08:00.
# The trigger form rejects anything else before a run starts.
ISO_TIMESTAMP = r"^\d{4}-\d{2}-\d{2}([T ]\d{2}:\d{2}(:\d{2}(\.\d{1,6})?)?)?(Z|[+-]\d{2}:\d{2})?$"

with DAG(
    dag_id="ingest_core_banking",
    description="Extract changed core-banking rows to verified bronze batches",
    schedule=os.environ.get("BATCH_INTERVAL", "@daily"),
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=2),
    default_args=DEFAULT_ARGS,
    tags=["ingest", "bronze"],
    params={
        "from_ts": Param(
            None, type=["null", "string"], pattern=ISO_TIMESTAMP, description="Manual window start, ISO format, MYT"
        ),
        "to_ts": Param(
            None, type=["null", "string"], pattern=ISO_TIMESTAMP, description="Manual window end, ISO format, MYT"
        ),
    },
) as dag:
    # The manual window reaches the command through environment variables, never as command
    # text, so a value typed into the trigger form cannot change the shell command.
    extract = BashOperator(
        task_id="extract",
        bash_command=(
            f"{PIPELINE_PYTHON} -m bank_pipeline.extract_core "
            '--scheduled "$SCHEDULED" --from-ts "$FROM_TS" --to-ts "$TO_TS"'
        ),
        env={
            "SCHEDULED": "{{ dag_run.run_after }}",
            "FROM_TS": "{{ params.from_ts or '' }}",
            "TO_TS": "{{ params.to_ts or '' }}",
        },
        append_env=True,
        skip_on_exit_code=SKIP_EXIT_CODE,
    )

    load_bronze = BashOperator(
        task_id="load_bronze",
        bash_command=(
            f"{PIPELINE_PYTHON} -m bank_pipeline.load_bronze "
            "--batch-id \"{{ ti.xcom_pull(task_ids='extract') }}\" --source core_banking"
        ),
        outlets=[BRONZE_CORE_BANKING],
    )

    extract >> load_bronze
