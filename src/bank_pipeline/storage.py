"""Connections to object storage, Postgres, DuckDB and the Iceberg catalog."""
from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

import boto3
import duckdb
import psycopg2
from psycopg2.extensions import connection as PgConnection
from pyiceberg.catalog import Catalog, load_catalog

from bank_pipeline.config import Settings


def s3_client(settings: Settings):
    return boto3.client(
        "s3",
        endpoint_url=settings.s3_endpoint,
        aws_access_key_id=settings.s3_access_key,
        aws_secret_access_key=settings.s3_secret_key,
        region_name=settings.s3_region,
    )


@contextmanager
def postgres_connection(dsn: str) -> Iterator[PgConnection]:
    """Commits on success and rolls back on error, then always closes the connection.

    psycopg2's own `with conn:` ends the transaction but leaves the connection open.
    """
    conn = psycopg2.connect(dsn)
    try:
        with conn:
            yield conn
    finally:
        conn.close()


def duckdb_connection(
    settings: Settings,
    database: str = ":memory:",
    read_only: bool = False,
    access_key: str | None = None,
    secret_key: str | None = None,
) -> duckdb.DuckDBPyConnection:
    """Opens DuckDB with access to the object store, using the pipeline key by default."""
    con = duckdb.connect(database, read_only=read_only)
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("SET TimeZone = 'Asia/Kuala_Lumpur'")
    con.execute(f"SET s3_endpoint = '{settings.s3_host}'")
    con.execute("SET s3_url_style = 'path'")
    con.execute("SET s3_use_ssl = false")
    con.execute(f"SET s3_region = '{settings.s3_region}'")
    con.execute(f"SET s3_access_key_id = '{access_key or settings.s3_access_key}'")
    con.execute(f"SET s3_secret_access_key = '{secret_key or settings.s3_secret_key}'")
    return con


def iceberg_catalog(settings: Settings) -> Catalog:
    """The Iceberg catalog, stored in Postgres. It plays the role AWS Glue plays in the cloud."""
    return load_catalog(
        "lakehouse",
        **{
            "type": "sql",
            "uri": settings.catalog_uri,
            "warehouse": f"s3://{settings.s3_bucket}",
            "s3.endpoint": settings.s3_endpoint,
            "s3.access-key-id": settings.s3_access_key,
            "s3.secret-access-key": settings.s3_secret_key,
            "s3.region": settings.s3_region,
            "s3.force-virtual-addressing": "false",
        },
    )
