"""Extracts changed core-banking rows to bronze Parquet files.

All three tables are read inside one REPEATABLE READ snapshot, so customers, accounts
and transactions are consistent with each other and with the control totals.

Usage:
    python -m bank_pipeline.extract_core --scheduled 2026-11-18T00:00:00+08:00
    python -m bank_pipeline.extract_core --scheduled ... --from-ts ... --to-ts ...

Prints the batch ID as its last line, which Airflow passes to the load task.
Exits with code 99 when there is nothing new, which Airflow shows as skipped.
"""
from __future__ import annotations

import argparse
import logging
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta

import psycopg2
from psycopg2 import extensions

from bank_pipeline import bronze, control
from bank_pipeline.config import MYT, Settings, get_settings
from bank_pipeline.storage import s3_client
from bank_pipeline.windows import Window, plan_window

log = logging.getLogger(__name__)

SOURCE = "core_banking"
BATCH_PREFIX = "core"
FETCH_SIZE = 50_000
SKIP_EXIT_CODE = 99


@dataclass(frozen=True)
class SourceTable:
    name: str
    columns: tuple[str, ...]
    changed_at: str  # SQL expression that decides whether a row belongs to the window
    amount_column: str | None = None


TABLES = (
    SourceTable(
        "customers",
        ("customer_id", "full_name", "email", "phone", "birth_date", "state", "segment", "created_dt", "modified_dt"),
        "coalesce(modified_dt, created_dt)",
    ),
    SourceTable(
        "accounts",
        ("account_id", "customer_id", "account_type", "currency", "account_status", "created_dt", "modified_dt"),
        "coalesce(modified_dt, created_dt)",
    ),
    SourceTable(
        "transactions",
        ("event_id", "transaction_id", "account_id", "transaction_dt", "status", "transaction_type", "channel",
         "amount", "currency", "original_amount", "original_currency", "description", "created_dt"),
        "created_dt",
        "amount",
    ),
)


def control_totals(cur, table: SourceTable, window: Window) -> tuple[int, str | None]:
    """Row count and amount total from the source, used later to verify the load (D9)."""
    amount_sql = f"sum({table.amount_column})" if table.amount_column else "NULL"
    cur.execute(
        f"SELECT count(*), {amount_sql} FROM {table.name} WHERE {table.changed_at} >= %s AND {table.changed_at} < %s",
        (window.start, window.end),
    )
    rows, amount = cur.fetchone()
    return rows, bronze.to_text(amount)


def extract_table(
    cur_factory,
    client,
    settings: Settings,
    table: SourceTable,
    window: Window,
    ingestion_ts: str,
) -> dict:
    """Streams one table to Parquet parts and returns its manifest entry."""
    prefix = bronze.table_prefix(SOURCE, table.name, window.batch_date, window.batch_id)
    bronze.delete_prefix(client, settings.s3_bucket, prefix)

    with cur_factory() as totals_cur:
        expected_rows, expected_amount = control_totals(totals_cur, table, window)

    columns = list(table.columns)
    cursor = cur_factory(name=f"extract_{table.name}")
    cursor.itersize = FETCH_SIZE
    cursor.execute(
        f"SELECT {', '.join(columns)} FROM {table.name} "
        f"WHERE {table.changed_at} >= %s AND {table.changed_at} < %s ORDER BY {table.changed_at}",
        (window.start, window.end),
    )

    part = 0
    while True:
        rows = cursor.fetchmany(FETCH_SIZE)
        if not rows and part > 0:
            break
        # An empty window still writes one empty file, so the schema check has a file to read.
        arrow_table = bronze.rows_to_table(rows, columns, window.batch_id, ingestion_ts)
        bronze.write_parquet(client, settings.s3_bucket, f"{prefix}part-{part:05d}.parquet", arrow_table)
        part += 1
        if len(rows) < FETCH_SIZE:
            break
    cursor.close()

    log.info("%s: %d rows in %d file(s)", table.name, expected_rows, part)
    return {
        "path": f"s3://{settings.s3_bucket}/{prefix}*.parquet",
        "rows": expected_rows,
        "amount_column": table.amount_column,
        "amount_sum": expected_amount,
        "columns": [*columns, "batch_id", "ingestion_ts"],
    }


def run_extract(settings: Settings, window: Window) -> dict:
    """Writes every table and the manifest. Files stay invisible until the load task verifies them."""
    client = s3_client(settings)
    ingestion_ts = datetime.now(MYT).isoformat()

    conn = psycopg2.connect(settings.source_dsn)
    conn.set_session(isolation_level=extensions.ISOLATION_LEVEL_REPEATABLE_READ, readonly=True)
    try:
        tables = {
            table.name: extract_table(conn.cursor, client, settings, table, window, ingestion_ts) for table in TABLES
        }
    finally:
        conn.rollback()
        conn.close()

    manifest = {
        "batch_id": window.batch_id,
        "source": SOURCE,
        "window_start": window.start.isoformat(),
        "window_end": window.end.isoformat(),
        "ingestion_ts": ingestion_ts,
        "tables": tables,
    }
    bronze.write_manifest(client, settings.s3_bucket, bronze.manifest_key(SOURCE, window.batch_id), manifest)
    return manifest


def parse_time(value: str | None) -> datetime | None:
    """Reads an ISO timestamp. A value with no time zone is treated as MYT."""
    if not value or value == "None":
        return None
    parsed = datetime.fromisoformat(value)
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=MYT)


def main() -> int:
    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scheduled", required=True)
    parser.add_argument("--from-ts", default=None)
    parser.add_argument("--to-ts", default=None)
    args = parser.parse_args()

    settings = get_settings()
    window = plan_window(
        BATCH_PREFIX,
        parse_time(args.scheduled),
        control.last_loaded_end(settings, SOURCE),
        timedelta(minutes=settings.extract_overlap_minutes),
        parse_time(args.from_ts),
        parse_time(args.to_ts),
    )
    if window is None:
        log.info("Nothing new to extract for this schedule")
        return SKIP_EXIT_CODE

    log.info("Extracting %s from %s to %s", window.batch_id, window.start, window.end)
    control.start_batch(settings, SOURCE, window)
    try:
        manifest = run_extract(settings, window)
    except Exception as exc:
        control.mark_failed(settings, window.batch_id, str(exc))
        raise
    control.mark_extracted(settings, window.batch_id, {n: t["rows"] for n, t in manifest["tables"].items()})
    print(window.batch_id)
    return 0


if __name__ == "__main__":
    sys.exit(main())
