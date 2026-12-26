"""Verifies a written batch against its manifest, then marks it loaded.

Object storage has no multi-file transaction, so batch_log is the commit point. dbt
reads only batches marked loaded, so a failed or partial batch is never used.

Checks: D1 row count, D2 columns (schema drift), D9 amount control total.

Usage: python -m bank_pipeline.load_bronze --batch-id <id> --source core_banking
"""
from __future__ import annotations

import argparse
import logging
import sys
from decimal import Decimal

from bank_pipeline import bronze, control
from bank_pipeline.config import Settings, get_settings
from bank_pipeline.storage import duckdb_connection, s3_client

log = logging.getLogger(__name__)


class BatchVerificationError(RuntimeError):
    """The written files do not match what the source reported."""


def compare_table(name: str, expected: dict, actual_rows: int, actual_columns: list[str], actual_amount) -> list[str]:
    """Returns every difference between the manifest and the files. Empty means a match."""
    problems = []
    if actual_rows != expected["rows"]:
        problems.append(f"{name}: D1 row count {actual_rows} differs from source {expected['rows']}")
    if actual_columns != expected["columns"]:
        problems.append(f"{name}: D2 columns {actual_columns} differ from expected {expected['columns']}")
    if expected.get("amount_column"):
        source_amount = Decimal(expected["amount_sum"] or "0")
        file_amount = Decimal(str(actual_amount or "0"))
        if source_amount != file_amount:
            problems.append(f"{name}: D9 amount total {file_amount} differs from source {source_amount}")
    return problems


def verify_manifest(settings: Settings, manifest: dict) -> list[str]:
    con = duckdb_connection(settings)
    problems: list[str] = []
    for name, expected in manifest["tables"].items():
        # Folder names are not columns here: the check compares only what is inside the files.
        source = f"read_parquet('{expected['path']}', hive_partitioning = false)"
        columns = [row[0] for row in con.execute(f"DESCRIBE SELECT * FROM {source}").fetchall()]
        amount_sql = f"sum({expected['amount_column']}::DECIMAL(38, 2))" if expected.get("amount_column") else "NULL"
        rows, amount = con.execute(f"SELECT count(*), {amount_sql} FROM {source}").fetchone()
        problems.extend(compare_table(name, expected, rows, columns, amount))
    con.close()
    return problems


def run_load(settings: Settings, source: str, batch_id: str) -> None:
    client = s3_client(settings)
    manifest = bronze.read_manifest(client, settings.s3_bucket, bronze.manifest_key(source, batch_id))
    problems = verify_manifest(settings, manifest)
    if problems:
        raise BatchVerificationError("; ".join(problems))
    control.mark_loaded(settings, batch_id)
    log.info("Batch %s verified and loaded: %s", batch_id, {n: t["rows"] for n, t in manifest["tables"].items()})


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--source", required=True, choices=["core_banking", "bnm_fx"])
    args = parser.parse_args()

    settings = get_settings()
    try:
        run_load(settings, args.source, args.batch_id)
    except Exception as exc:
        control.mark_failed(settings, args.batch_id, str(exc))
        raise
    return 0


if __name__ == "__main__":
    sys.exit(main())
