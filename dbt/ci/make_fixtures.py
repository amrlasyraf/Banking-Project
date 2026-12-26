"""Creates empty bronze files and a control database, so dbt can run in CI with no services.

The files hold no rows. They give dbt the column names and types it needs. The business
logic itself is tested by the dbt unit tests, which supply their own rows.
"""
from __future__ import annotations

import os
import shutil
from pathlib import Path

import duckdb

# CI_BUILD_DIR lets a run inside the Airflow container write to /tmp instead of the mounted repository.
BUILD_DIR = Path(os.environ.get("CI_BUILD_DIR", Path(__file__).parent / "build"))

BRONZE_COLUMNS = {
    "core_banking/table=transactions": (
        "event_id", "transaction_id", "account_id", "transaction_dt", "status", "transaction_type",
        "channel", "amount", "currency", "original_amount", "original_currency", "description", "created_dt",
    ),
    "core_banking/table=customers": (
        "customer_id", "full_name", "email", "phone", "birth_date", "state", "segment", "created_dt", "modified_dt",
    ),
    "core_banking/table=accounts": (
        "account_id", "customer_id", "account_type", "currency", "account_status", "created_dt", "modified_dt",
    ),
    "bnm_fx/table=fx_rates": (
        "currency_code", "unit", "rate_date", "buying_rate", "selling_rate", "middle_rate", "session", "last_updated",
    ),
}


def write_bronze(con: duckdb.DuckDBPyConnection) -> None:
    for folder, columns in BRONZE_COLUMNS.items():
        target = BUILD_DIR / "bronze" / folder / "batch_id=ci"
        target.mkdir(parents=True, exist_ok=True)
        select_list = ", ".join(f"cast(null as varchar) as {name}" for name in (*columns, "batch_id", "ingestion_ts"))
        file_path = (target / "part-00000.parquet").as_posix()
        con.execute(f"COPY (SELECT {select_list} WHERE false) TO '{file_path}' (FORMAT parquet)")


def write_control() -> None:
    con = duckdb.connect(str(BUILD_DIR / "control.duckdb"))
    con.execute("CREATE SCHEMA public")
    con.execute(
        """
        CREATE TABLE public.batch_log (
            batch_id varchar, source varchar, status varchar, window_start timestamptz,
            window_end timestamptz, is_manual boolean, loaded_ts timestamptz
        )
        """
    )
    con.close()


if __name__ == "__main__":
    # Start from an empty folder each time. A database left by an earlier run would hold tables
    # with old columns, and the build would then test those instead of the current models.
    shutil.rmtree(BUILD_DIR, ignore_errors=True)
    BUILD_DIR.mkdir(parents=True)
    write_bronze(duckdb.connect())
    write_control()
    print(f"Fixtures written to {BUILD_DIR}")
