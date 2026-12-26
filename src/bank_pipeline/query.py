"""Runs SQL against the published gold tables, with the analyst's read-only access.

Usage:
    python -m bank_pipeline.query "SELECT * FROM mart_customer_daily_totals LIMIT 10"
    python -m bank_pipeline.query --file docs/example_queries.sql

The analyst key can read only the gold folder, and the analyst database login can see only
gold entries in the catalog.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import duckdb

from bank_pipeline.config import Settings, get_settings
from bank_pipeline.storage import duckdb_connection, postgres_connection


def gold_tables(settings: Settings) -> dict[str, str]:
    """Table name and current metadata file of every published gold table."""
    dsn = (
        f"postgresql://analyst:{settings.analyst_db_password}"
        f"@{settings.platform_host}:{settings.platform_port}/iceberg_catalog"
    )
    with postgres_connection(dsn) as conn, conn.cursor() as cur:
        cur.execute("SELECT table_name, metadata_location FROM gold_catalog")
        return dict(cur.fetchall())


def analyst_connection(settings: Settings) -> duckdb.DuckDBPyConnection:
    con = duckdb_connection(
        settings,
        access_key=settings.s3_analyst_access_key,
        secret_key=settings.s3_analyst_secret_key,
    )
    con.execute("INSTALL iceberg; LOAD iceberg;")
    for name, metadata_location in gold_tables(settings).items():
        con.execute(f"CREATE VIEW {name} AS SELECT * FROM iceberg_scan('{metadata_location}')")
    # This tool runs inside the pipeline container, where the DuckDB build file holds silver
    # with unmasked data. Local files are switched off and the settings locked, so a query can
    # read only the gold tables, over S3 with the analyst's key.
    con.execute("SET disabled_filesystems = 'LocalFileSystem'")
    con.execute("SET lock_configuration = true")
    return con


def split_on_semicolons(sql: str) -> list[str]:
    """Splits on semicolons that end a statement, not those inside quotes or -- comments."""
    pieces, current, quote, in_comment = [], [], None, False
    for index, char in enumerate(sql):
        if in_comment:
            in_comment = char != "\n"
        elif quote:
            quote = None if char == quote else quote
        elif char in ("'", '"'):
            quote = char
        elif char == "-" and sql[index + 1 : index + 2] == "-":
            in_comment = True
        elif char == ";":
            pieces.append("".join(current))
            current = []
            continue
        current.append(char)
    pieces.append("".join(current))
    return pieces


def split_statements(sql: str) -> list[str]:
    """Splits a script into statements and drops comment-only pieces."""
    statements = []
    for piece in split_on_semicolons(sql):
        code_lines = [line for line in piece.splitlines() if line.strip() and not line.strip().startswith("--")]
        if code_lines:
            statements.append(piece.strip())
    return statements


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("sql", nargs="?", help="SQL to run")
    parser.add_argument("--file", help="File of SQL statements to run")
    args = parser.parse_args()
    if not args.sql and not args.file:
        parser.error("give SQL text or --file")

    sql = Path(args.file).read_text(encoding="utf-8") if args.file else args.sql
    con = analyst_connection(get_settings())
    for statement in split_statements(sql):
        print(f"\n{statement}\n")
        try:
            con.sql(statement).show(max_width=200)
        except duckdb.Error as error:
            print(f"Error: {error}", file=sys.stderr)
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
