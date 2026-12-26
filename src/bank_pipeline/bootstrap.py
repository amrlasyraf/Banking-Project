"""One-time platform setup. Safe to run again, because every step checks first.

Creates the storage bucket, the pipeline control tables, the Iceberg namespaces and
the analyst's read-only access to gold entries in the catalog.
"""
from __future__ import annotations

import logging

import psycopg2
from botocore.exceptions import ClientError
from psycopg2 import sql

from bank_pipeline.config import Settings, get_settings
from bank_pipeline.storage import iceberg_catalog, postgres_connection, s3_client

log = logging.getLogger(__name__)

CONTROL_TABLES = """
-- One row per extracted batch. A batch is visible to dbt only when status = 'loaded',
-- which makes this table the commit point for files in object storage.
CREATE TABLE IF NOT EXISTS batch_log (
    batch_id      text PRIMARY KEY,
    source        text NOT NULL,                 -- core_banking or bnm_fx
    status        text NOT NULL CHECK (status IN ('started', 'extracted', 'loaded', 'failed')),
    window_start  timestamptz NOT NULL,
    window_end    timestamptz NOT NULL,
    is_manual     boolean NOT NULL DEFAULT false, -- manual reloads never move the pointer
    row_counts    jsonb,
    error         text,
    started_ts    timestamptz NOT NULL DEFAULT now(),
    loaded_ts     timestamptz
);
CREATE INDEX IF NOT EXISTS batch_log_pointer_idx ON batch_log (source, status, is_manual, window_end);

-- How far each Iceberg table has been published.
CREATE TABLE IF NOT EXISTS publish_log (
    table_name       text PRIMARY KEY,
    last_updated_ts  timestamptz,
    published_ts     timestamptz NOT NULL DEFAULT now()
);
"""


def ensure_bucket(settings: Settings) -> None:
    client = s3_client(settings)
    try:
        client.head_bucket(Bucket=settings.s3_bucket)
    except ClientError:
        client.create_bucket(Bucket=settings.s3_bucket)
        log.info("Created bucket %s", settings.s3_bucket)


def ensure_control_tables(settings: Settings) -> None:
    with postgres_connection(settings.platform_dsn("pipeline")) as conn, conn.cursor() as cur:
        cur.execute(CONTROL_TABLES)


def ensure_catalog(settings: Settings) -> None:
    catalog = iceberg_catalog(settings)
    for namespace in ("silver", "gold"):
        catalog.create_namespace_if_not_exists(namespace)


def ensure_analyst_access(settings: Settings) -> None:
    """Analysts can look up gold tables in the catalog, and nothing else."""
    conn = psycopg2.connect(settings.platform_dsn("iceberg_catalog"))
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_roles WHERE rolname = 'analyst'")
        verb = "ALTER" if cur.fetchone() else "CREATE"
        statement = f"{verb} ROLE analyst LOGIN PASSWORD {{}}"
        cur.execute(sql.SQL(statement).format(sql.Literal(settings.analyst_db_password)))
        cur.execute(
            """
            CREATE OR REPLACE VIEW gold_catalog AS
            SELECT table_namespace, table_name, metadata_location
            FROM iceberg_tables
            WHERE table_namespace = 'gold'
            """
        )
        cur.execute("GRANT SELECT ON gold_catalog TO analyst")
    conn.close()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    settings = get_settings()
    ensure_bucket(settings)
    ensure_control_tables(settings)
    ensure_catalog(settings)
    ensure_analyst_access(settings)
    log.info("Platform setup complete")


if __name__ == "__main__":
    main()
