"""Checks that every DAG imports and keeps its safety settings, including safe manual inputs.

Runs with Airflow's own Python, because the pipeline environment does not contain Airflow:
    docker compose exec airflow-scheduler python tests/dag/check_dags.py
"""
from __future__ import annotations

import sys

from airflow.dag_processing.dagbag import DagBag

DAG_FOLDER = "/opt/airflow/dags"
EXPECTED_TASKS = {
    "ingest_core_banking": {"extract", "load_bronze"},
    "ingest_bnm_fx": {"extract", "load_bronze"},
    "transform_dbt": {
        "source_freshness", "dbt_silver", "dbt_gold", "publish_iceberg", "verify_publish", "dbt_docs",
    },
    "maintain_lakehouse": {"late_row_check", "expire_snapshots", "clean_logs"},
}


def find_problems(bag: DagBag) -> list[str]:
    problems = [f"import error in {path}: {error}" for path, error in bag.import_errors.items()]
    for dag_id, tasks in EXPECTED_TASKS.items():
        dag = bag.dags.get(dag_id)
        if dag is None:
            problems.append(f"{dag_id}: missing")
            continue
        if set(dag.task_ids) != tasks:
            problems.append(f"{dag_id}: tasks are {sorted(dag.task_ids)}")
        if dag.catchup:
            problems.append(f"{dag_id}: catchup must stay off")
        if dag.max_active_runs != 1:
            problems.append(f"{dag_id}: only one run may be active")
        for task in dag.tasks:
            if task.retries < 1:
                problems.append(f"{dag_id}.{task.task_id}: no retries")
            if not task.on_failure_callback:
                problems.append(f"{dag_id}.{task.task_id}: no failure alert")
    return problems + manual_window_problems(bag)


def manual_window_problems(bag: DagBag) -> list[str]:
    """The manual window must be a timestamp, and must never be written into the shell command."""
    dag = bag.dags.get("ingest_core_banking")
    if dag is None:
        return []
    problems = []
    extract = dag.get_task("extract")
    if "params" in extract.bash_command:
        problems.append("ingest_core_banking.extract: params are rendered into the shell command")
    for name in ("from_ts", "to_ts"):
        param = dag.params.get_param(name)
        for good in (None, "2026-11-18", "2026-11-18T00:00:00+08:00"):
            try:
                param.resolve(good)
            except Exception:
                problems.append(f"ingest_core_banking.{name}: rejects {good!r}")
        for bad in ('2026-11-18"; rm -rf /tmp/x; echo "', "$(whoami)", "yesterday"):
            try:
                param.resolve(bad)
            except Exception:
                continue
            problems.append(f"ingest_core_banking.{name}: accepts {bad!r}")
    return problems


if __name__ == "__main__":
    # The scheduler adds the DAG folder to the import path. A standalone script must do it itself.
    sys.path.insert(0, DAG_FOLDER)
    found = find_problems(DagBag(dag_folder=DAG_FOLDER))
    for problem in found:
        print(problem)
    print("DAG checks passed" if not found else f"{len(found)} DAG problem(s)")
    sys.exit(1 if found else 0)
