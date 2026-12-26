"""Builds silver and gold with dbt, then publishes them to Iceberg.

Runs whenever a new bronze batch is verified. Each step stops the next one on failure, so
analysts keep reading the last good version of the data.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

from pipeline_common import BRONZE_CORE_BANKING, BRONZE_FX_RATES, DEFAULT_ARGS, PIPELINE_PYTHON

DBT = 'cd "$DBT_PROJECT_DIR" && /opt/pipeline-venv/bin/dbt'

# "cautious" runs a test only when every model it reads is part of this step.
BUILD = f"{DBT} build --indirect-selection=cautious --select"

with DAG(
    dag_id="transform_dbt",
    description="Build silver and gold with dbt and publish them to Iceberg",
    schedule=BRONZE_CORE_BANKING | BRONZE_FX_RATES,
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,  # DuckDB allows one writer at a time.
    dagrun_timeout=timedelta(hours=2),
    default_args=DEFAULT_ARGS,
    tags=["transform", "silver", "gold"],
) as dag:
    source_freshness = BashOperator(task_id="source_freshness", bash_command=f"{DBT} source freshness")

    # Stale sources raise an alert, but the data that did arrive is still processed.
    dbt_silver = BashOperator(
        task_id="dbt_silver",
        bash_command=f"{BUILD} path:models/silver",
        trigger_rule="all_done",
    )
    # E1 reads silver and gold, so "cautious" leaves it out of both steps. It is selected by name
    # here, so publish waits for gold to reconcile with silver.
    dbt_gold = BashOperator(
        task_id="dbt_gold",
        bash_command=f"{BUILD} path:models/gold assert_gold_reconciles_to_silver",
    )
    publish_iceberg = BashOperator(
        task_id="publish_iceberg",
        bash_command=f"{PIPELINE_PYTHON} -m bank_pipeline.publish",
    )
    verify_publish = BashOperator(
        task_id="verify_publish",
        bash_command=f"{PIPELINE_PYTHON} -m bank_pipeline.verify_publish",
    )
    dbt_docs = BashOperator(task_id="dbt_docs", bash_command=f"{DBT} docs generate")

    source_freshness >> dbt_silver >> dbt_gold >> publish_iceberg >> verify_publish >> dbt_docs
