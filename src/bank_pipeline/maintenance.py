"""Daily housekeeping for the lakehouse.

Usage:
    python -m bank_pipeline.maintenance late-rows
    python -m bank_pipeline.maintenance expire-snapshots
"""
from __future__ import annotations

import argparse
import logging
import sys
from datetime import datetime, timedelta

from pyiceberg.exceptions import NoSuchTableError

from bank_pipeline import alerts, control
from bank_pipeline.config import MYT, Settings, get_settings
from bank_pipeline.extract_core import SOURCE
from bank_pipeline.publish import TABLES
from bank_pipeline.storage import duckdb_connection, iceberg_catalog, postgres_connection

log = logging.getLogger(__name__)

LATE_ROW_LOOKBACK_DAYS = 2


def count_source_events(settings: Settings, start: datetime, end: datetime) -> int:
    with postgres_connection(settings.source_dsn) as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM transactions WHERE created_dt >= %s AND created_dt < %s", (start, end))
        return cur.fetchone()[0]


def loaded_batch_ids(settings: Settings) -> list[str]:
    with control.connect(settings) as conn, conn.cursor() as cur:
        cur.execute("SELECT batch_id FROM batch_log WHERE source = %s AND status = 'loaded'", (SOURCE,))
        return [row[0] for row in cur.fetchall()]


def count_bronze_events(settings: Settings, start: datetime, end: datetime) -> int:
    path = f"s3://{settings.s3_bucket}/bronze/{SOURCE}/table=transactions/**/*.parquet"
    con = duckdb_connection(settings)
    try:
        return con.execute(
            f"""
            SELECT count(DISTINCT event_id)
            FROM read_parquet('{path}', hive_partitioning = false)
            WHERE batch_id IN (SELECT unnest(?))
              AND created_dt::timestamptz >= ? AND created_dt::timestamptz < ?
            """,
            [loaded_batch_ids(settings), start, end],
        ).fetchone()[0]
    finally:
        con.close()


def missing_rows(source_count: int, bronze_count: int) -> int:
    return max(source_count - bronze_count, 0)


def check_late_rows(settings: Settings) -> int:
    """D10: rows that committed after their window was read would be missed. This finds them."""
    end = control.last_loaded_end(settings, SOURCE)
    if end is None:
        log.info("No loaded batch yet, so there is nothing to compare")
        return 0
    start = end - timedelta(days=LATE_ROW_LOOKBACK_DAYS)
    missing = missing_rows(count_source_events(settings, start, end), count_bronze_events(settings, start, end))
    if missing:
        alerts.notify_warning(
            f"D10: {missing} source events between {start} and {end} are not in bronze. "
            "Increase EXTRACT_OVERLAP_MINUTES and re-extract this period."
        )
    else:
        log.info("D10 passed: bronze holds every source event from %s to %s", start, end)
    return missing


def expire_snapshots(settings: Settings) -> None:
    """Removes old table versions. The current version is always kept."""
    catalog = iceberg_catalog(settings)
    cutoff = datetime.now(MYT) - timedelta(days=settings.snapshot_retention_days)
    for table in TABLES:
        try:
            iceberg_table = catalog.load_table(table.identifier)
        except NoSuchTableError:
            continue
        iceberg_table.maintenance.expire_snapshots().older_than(cutoff).commit()
        log.info("%s: expired snapshots older than %s", table.identifier, cutoff.date())


def main() -> int:
    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("task", choices=["late-rows", "expire-snapshots"])
    args = parser.parse_args()

    settings = get_settings()
    if args.task == "late-rows":
        check_late_rows(settings)
    else:
        expire_snapshots(settings)
    return 0


if __name__ == "__main__":
    sys.exit(main())
