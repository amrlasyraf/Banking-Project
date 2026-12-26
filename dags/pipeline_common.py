"""Settings shared by every pipeline DAG."""
from __future__ import annotations

from datetime import timedelta

from airflow.sdk import Asset

from bank_pipeline.alerts import notify_failure

# Pipeline code runs in its own Python environment, so its libraries never clash with Airflow's.
PIPELINE_PYTHON = "/opt/pipeline-venv/bin/python"

# Exit code an extract uses to say "nothing new". Airflow shows the task as skipped.
SKIP_EXIT_CODE = 99

# Published when a batch is verified. The transform DAG runs whenever either one updates.
BRONZE_CORE_BANKING = Asset("bronze_core_banking")
BRONZE_FX_RATES = Asset("bronze_fx_rates")

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": 2.0,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=45),
    "on_failure_callback": notify_failure,
}
