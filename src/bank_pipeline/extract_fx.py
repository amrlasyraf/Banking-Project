"""Fetches BNM closing exchange rates and writes them to bronze.

Each run re-fetches from 10 days before the newest rate already held, so rates BNM
publishes late are still picked up and an outage leaves no gap. The first run reaches
back far enough to cover the source system's history.

Usage: python -m bank_pipeline.extract_fx --scheduled 2026-11-18T17:30:00+08:00
Prints the batch ID as its last line, which Airflow passes to the load task.
"""
from __future__ import annotations

import argparse
import logging
import sys
from dataclasses import astuple, fields
from datetime import date, datetime, timedelta

from bank_pipeline import bronze, control
from bank_pipeline.bnm_client import BnmClient, FxRate
from bank_pipeline.config import MYT, Settings, get_settings
from bank_pipeline.extract_core import parse_time
from bank_pipeline.storage import duckdb_connection, s3_client
from bank_pipeline.windows import Window, make_batch_id

log = logging.getLogger(__name__)

SOURCE = "bnm_fx"
TABLE = "fx_rates"
LOOKBACK_DAYS = 10
COLUMNS = [field.name for field in fields(FxRate)]


def months_between(start: date, end: date) -> list[tuple[int, int]]:
    """Every (year, month) touched by the date range."""
    months = []
    year, month = start.year, start.month
    while (year, month) <= (end.year, end.month):
        months.append((year, month))
        year, month = (year + 1, 1) if month == 12 else (year, month + 1)
    return months


def fetch_start(newest_rate: date | None, today: date, history_days: int) -> date:
    """First date to fetch. Reaches back past the history, so day one can forward-fill."""
    anchor = newest_rate if newest_rate is not None else today - timedelta(days=history_days)
    return anchor - timedelta(days=LOOKBACK_DAYS)


def newest_rate_held(settings: Settings) -> date | None:
    """Newest rate date already in bronze, or None on the first run."""
    path = f"s3://{settings.s3_bucket}/bronze/{SOURCE}/table={TABLE}/**/*.parquet"
    con = duckdb_connection(settings)
    try:
        value = con.execute(
            f"SELECT max(rate_date) FROM read_parquet('{path}', hive_partitioning = false)"
        ).fetchone()[0]
    except Exception as exc:  # DuckDB raises an IO error when no file exists yet.
        if "No files found" not in str(exc):
            raise
        return None
    finally:
        con.close()
    return date.fromisoformat(value) if value else None


def fetch_rates(client: BnmClient, currencies: tuple[str, ...], start: date, end: date) -> list[FxRate]:
    rates = []
    for currency in currencies:
        for year, month in months_between(start, end):
            rates.extend(
                rate for rate in client.get_month(currency, year, month)
                if start.isoformat() <= rate.rate_date <= end.isoformat()
            )
    return rates


def run_extract(settings: Settings, window: Window, rates: list[FxRate]) -> dict:
    client = s3_client(settings)
    ingestion_ts = datetime.now(MYT).isoformat()
    prefix = bronze.table_prefix(SOURCE, TABLE, window.batch_date, window.batch_id)
    bronze.delete_prefix(client, settings.s3_bucket, prefix)
    table = bronze.rows_to_table([astuple(rate) for rate in rates], COLUMNS, window.batch_id, ingestion_ts)
    bronze.write_parquet(client, settings.s3_bucket, f"{prefix}part-00000.parquet", table)
    manifest = {
        "batch_id": window.batch_id,
        "source": SOURCE,
        "window_start": window.start.isoformat(),
        "window_end": window.end.isoformat(),
        "ingestion_ts": ingestion_ts,
        "tables": {
            TABLE: {
                "path": f"s3://{settings.s3_bucket}/{prefix}*.parquet",
                "rows": len(rates),
                "amount_column": None,
                "amount_sum": None,
                "columns": [*COLUMNS, "batch_id", "ingestion_ts"],
            }
        },
    }
    bronze.write_manifest(client, settings.s3_bucket, bronze.manifest_key(SOURCE, window.batch_id), manifest)
    return manifest


def main() -> int:
    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scheduled", required=True)
    args = parser.parse_args()

    settings = get_settings()
    scheduled = parse_time(args.scheduled).astimezone(MYT)
    today = scheduled.date()
    start = fetch_start(newest_rate_held(settings), today, settings.history_days)
    window_start = datetime(start.year, start.month, start.day, tzinfo=MYT)
    window = Window(window_start, scheduled, make_batch_id("fx", window_start, scheduled))

    log.info("Fetching %s rates from %s to %s", ",".join(settings.fx_currencies), start, today)
    control.start_batch(settings, SOURCE, window)
    try:
        rates = fetch_rates(BnmClient(settings.bnm_base_url), settings.fx_currencies, start, today)
        run_extract(settings, window, rates)
    except Exception as exc:
        control.mark_failed(settings, window.batch_id, str(exc))
        raise
    control.mark_extracted(settings, window.batch_id, {TABLE: len(rates)})
    log.info("Fetched %d rates", len(rates))
    print(window.batch_id)
    return 0


if __name__ == "__main__":
    sys.exit(main())
