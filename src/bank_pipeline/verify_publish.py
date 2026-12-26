"""Check E2: every published Iceberg table must hold exactly the rows dbt built.

Every row and every column is compared, not only counts and totals. A corrected value that
leaves the row count and the amount total unchanged, for example an undone reversal on a
day with other activity, is therefore still caught.
"""
from __future__ import annotations

import logging
import sys

import duckdb
import pyarrow as pa

from bank_pipeline.config import get_settings
from bank_pipeline.publish import TABLES, PublishedTable, to_iceberg_types
from bank_pipeline.storage import duckdb_connection, iceberg_catalog

log = logging.getLogger(__name__)


class PublishMismatchError(RuntimeError):
    """The published copy differs from the build."""


def compare_rows(name: str, built: pa.Table, published: pa.Table) -> list[str]:
    """Rows found on one side only. Each changed row counts once on each side."""
    missing_columns = set(published.schema.names) - set(built.schema.names)
    if missing_columns:
        return [f"{name}: E2 published columns are missing from the build: {sorted(missing_columns)}"]
    unpublished_columns = set(built.schema.names) - set(published.schema.names)
    if unpublished_columns:
        return [f"{name}: E2 built columns are missing from Iceberg: {sorted(unpublished_columns)}"]
    built = built.select(published.schema.names).cast(published.schema)

    # A private in-memory database, so the comparison never touches the build file.
    con = duckdb.connect()
    try:
        con.register("built", built)
        con.register("published", published)
        only_built = con.execute("SELECT count(*) FROM (SELECT * FROM built EXCEPT ALL SELECT * FROM published)")
        built_not_published = only_built.fetchone()[0]
        only_published = con.execute("SELECT count(*) FROM (SELECT * FROM published EXCEPT ALL SELECT * FROM built)")
        published_not_built = only_published.fetchone()[0]
    finally:
        con.close()

    problems = []
    if built.num_rows != published.num_rows:
        problems.append(f"{name}: E2 row count {published.num_rows} differs from build {built.num_rows}")
    if built_not_published or published_not_built:
        problems.append(
            f"{name}: E2 {built_not_published} built rows are missing or different in Iceberg, "
            f"and {published_not_built} published rows are not in the build"
        )
    return problems


def check_table(catalog, duck, table: PublishedTable) -> list[str]:
    built = to_iceberg_types(duck.execute(f"SELECT * FROM {table.namespace}.{table.name}").to_arrow_table())
    published = catalog.load_table(table.identifier).scan().to_arrow()
    return compare_rows(table.identifier, built, published)


def main() -> int:
    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    settings = get_settings()
    catalog = iceberg_catalog(settings)
    duck = duckdb_connection(settings, database=settings.duckdb_path, read_only=True)
    try:
        problems = [problem for table in TABLES for problem in check_table(catalog, duck, table)]
    finally:
        duck.close()
    if problems:
        raise PublishMismatchError("; ".join(problems))
    log.info("All %d published tables match the build, row for row", len(TABLES))
    return 0


if __name__ == "__main__":
    sys.exit(main())
