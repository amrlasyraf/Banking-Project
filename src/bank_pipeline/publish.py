"""Publishes the tables dbt built to Apache Iceberg in object storage.

dbt builds in a DuckDB file, which is the pipeline's private workspace. Iceberg is the
published copy that analysts read. Only rows changed since the last publish are written,
keys that left the build are deleted, and the publish_log cursor moves only after a table
has been written successfully, so a failed publish can simply run again.
"""
from __future__ import annotations

import logging
import sys
from dataclasses import dataclass
from datetime import datetime

import psycopg2
import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import And, BooleanExpression, EqualTo, In, Or
from pyiceberg.table import Table
from pyiceberg.transforms import MonthTransform

from bank_pipeline.config import Settings, get_settings
from bank_pipeline.storage import duckdb_connection, iceberg_catalog

log = logging.getLogger(__name__)


class SchemaChangeError(RuntimeError):
    """A published column disappeared from the build, which would break analysts' queries."""


@dataclass(frozen=True)
class PublishedTable:
    namespace: str
    name: str
    keys: tuple[str, ...]
    partition_column: str | None = None
    amount_column: str | None = None
    has_updated_ts: bool = True

    @property
    def identifier(self) -> str:
        return f"{self.namespace}.{self.name}"


# Published in dependency order, so a table is never ahead of the tables it is built from.
TABLES = (
    PublishedTable("silver", "silver_transaction_events", ("event_id",), "created_dt", "amount"),
    PublishedTable("silver", "silver_fx_rates_daily", ("currency_code", "rate_date"), "rate_date"),
    PublishedTable("silver", "silver_customers_history", ("customer_version_id",)),
    PublishedTable("silver", "silver_accounts_history", ("account_version_id",)),
    PublishedTable("silver", "silver_transactions", ("transaction_id",), "transaction_date", "amount_myr"),
    PublishedTable("silver", "silver_dq_batch_summary", ("batch_id",)),
    PublishedTable("gold", "dim_date", ("date_key",), has_updated_ts=False),
    PublishedTable("gold", "dim_customer", ("customer_key",)),
    PublishedTable("gold", "dim_account", ("account_key",)),
    PublishedTable("gold", "fact_transaction", ("transaction_id",), "transaction_date", "amount_myr"),
    PublishedTable(
        "gold", "mart_customer_daily_totals", ("customer_day_key",), "transaction_date", "settled_gross_myr"
    ),
)


def to_iceberg_types(table: pa.Table) -> pa.Table:
    """Iceberg stores time-zone-aware timestamps in UTC. The instant itself does not change."""
    fields = [
        field.with_type(pa.timestamp("us", tz="UTC")) if pa.types.is_timestamp(field.type) and field.type.tz else field
        for field in table.schema
    ]
    return table.cast(pa.schema(fields))


def removed_columns(published: set[str], built: set[str]) -> set[str]:
    return published - built


def read_cursor(conn, table: PublishedTable) -> datetime | None:
    with conn.cursor() as cur:
        cur.execute("SELECT last_updated_ts FROM publish_log WHERE table_name = %s", (table.identifier,))
        row = cur.fetchone()
    return row[0] if row else None


def save_cursor(conn, table: PublishedTable, cursor: datetime | None) -> None:
    with conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO publish_log (table_name, last_updated_ts, published_ts)
            VALUES (%s, %s, now())
            ON CONFLICT (table_name) DO UPDATE
            SET last_updated_ts = EXCLUDED.last_updated_ts, published_ts = now()
            """,
            (table.identifier, cursor),
        )


def read_changes(duck, table: PublishedTable, cursor: datetime | None) -> pa.Table:
    """Rows changed since the last publish. A table without updated_ts is small and sent in full."""
    source = f"{table.namespace}.{table.name}"
    if table.has_updated_ts and cursor is not None:
        result = duck.execute(f"SELECT * FROM {source} WHERE updated_ts > ?", [cursor])
    else:
        result = duck.execute(f"SELECT * FROM {source}")
    return to_iceberg_types(result.to_arrow_table())


def ensure_table(catalog: Catalog, settings: Settings, table: PublishedTable, schema: pa.Schema) -> Table:
    """Loads the table, creating it on first use and adding any new columns."""
    try:
        iceberg_table = catalog.load_table(table.identifier)
    except NoSuchTableError:
        iceberg_table = catalog.create_table(
            table.identifier,
            schema=schema,
            location=f"s3://{settings.s3_bucket}/{table.namespace}/{table.name}",
        )
        if table.partition_column:
            with iceberg_table.update_spec() as spec:
                spec.add_field(table.partition_column, MonthTransform(), f"{table.partition_column}_month")
        return iceberg_table

    published = {field.name for field in iceberg_table.schema().fields}
    missing = removed_columns(published, set(schema.names))
    if missing:
        raise SchemaChangeError(f"{table.identifier}: published columns were removed: {sorted(missing)}")
    if set(schema.names) - published:
        with iceberg_table.update_schema() as update:
            update.union_by_name(schema)
    return iceberg_table


def key_filter(rows: pa.Table, keys: tuple[str, ...]) -> BooleanExpression:
    """An Iceberg filter that matches the published rows with the same keys as these rows."""
    if len(keys) == 1:
        return In(keys[0], set(rows[keys[0]].to_pylist()))
    matches = [And(*(EqualTo(key, row[key]) for key in keys)) for row in rows.select(list(keys)).to_pylist()]
    return matches[0] if len(matches) == 1 else Or(*matches)


def removed_keys(duck, iceberg_table: Table, table: PublishedTable) -> pa.Table:
    """Published keys that are no longer in the build.

    A full refresh can drop rows, for example a customer day left with no activity. Upserts
    only touch keys that are still in the build, so without this the published copy would
    keep such rows forever. Reads only the key columns of both sides.
    """
    keys = list(table.keys)
    published = iceberg_table.scan(selected_fields=tuple(keys)).to_arrow()
    if published.num_rows == 0:
        return published
    built = duck.execute(f"SELECT DISTINCT {', '.join(keys)} FROM {table.namespace}.{table.name}").to_arrow_table()
    return published.join(built.cast(published.schema), keys, join_type="left anti")


def replace_rows(iceberg_table: Table, rows: pa.Table, keys: tuple[str, ...], removed: pa.Table | None = None) -> None:
    """Upserts rows: deletes the published copies of these keys and appends the new rows.
    Keys that left the build are deleted in the same commit.

    All steps are one commit, so a reader sees either the old rows or the new ones.
    PyIceberg's own upsert (0.12.0) is not used: it reads the existing rows with the columns
    of the last snapshot, so it fails on the first publish after a column was added. Delete
    rewrites existing files with the current columns, so older rows get the new column empty.
    """
    with iceberg_table.transaction() as transaction:
        if rows.num_rows:
            transaction.delete(key_filter(rows, keys))
        if removed is not None and removed.num_rows:
            transaction.delete(key_filter(removed, keys))
        if rows.num_rows:
            transaction.append(rows)


def same_rows(iceberg_table: Table, rows: pa.Table, keys: tuple[str, ...]) -> bool:
    """True when the published table already holds exactly these rows. Only for small tables."""
    order = [(key, "ascending") for key in keys]
    published = iceberg_table.scan().to_arrow().select(rows.schema.names)
    return published.sort_by(order).equals(rows.sort_by(order))


def publish_table(catalog: Catalog, duck, conn, settings: Settings, table: PublishedTable) -> int:
    changes = read_changes(duck, table, read_cursor(conn, table))
    iceberg_table = ensure_table(catalog, settings, table, changes.schema)
    target_schema = iceberg_table.schema().as_arrow()
    rows = changes.select(target_schema.names).cast(target_schema)

    if iceberg_table.current_snapshot() is None:
        if rows.num_rows == 0:
            log.info("%s: no changes", table.identifier)
            return 0
        iceberg_table.append(rows)
        removed = rows.slice(0, 0)
    else:
        removed = removed_keys(duck, iceberg_table, table)
        if rows.num_rows == 0 and removed.num_rows == 0:
            log.info("%s: no changes", table.identifier)
            return 0
        if not table.has_updated_ts and removed.num_rows == 0 and same_rows(iceberg_table, rows, table.keys):
            # A small table sent in full is rewritten only when it changed, so table history stays meaningful.
            log.info("%s: no changes", table.identifier)
            return 0
        replace_rows(iceberg_table, rows, table.keys, removed)

    if not table.has_updated_ts:
        save_cursor(conn, table, None)
    elif rows.num_rows:
        save_cursor(conn, table, pc.max(changes["updated_ts"]).as_py())
    log.info("%s: published %d changed rows, removed %d keys", table.identifier, rows.num_rows, removed.num_rows)
    return rows.num_rows + removed.num_rows


def main() -> int:
    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    settings = get_settings()
    catalog = iceberg_catalog(settings)
    duck = duckdb_connection(settings, database=settings.duckdb_path, read_only=True)
    conn = psycopg2.connect(settings.platform_dsn("pipeline"))
    try:
        for table in TABLES:
            publish_table(catalog, duck, conn, settings, table)
    finally:
        duck.close()
        conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
