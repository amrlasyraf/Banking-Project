"""Writes and reads bronze files in object storage.

Bronze keeps every column as text. A messy value can then never make a load fail, and
data quality is judged in one place: the silver layer.
"""
from __future__ import annotations

import io
import json
from datetime import date, datetime
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq


def to_text(value) -> str | None:
    """Converts a database value to text without losing precision or the time zone."""
    if value is None:
        return None
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return format(value, "f")
    return str(value)


def rows_to_table(rows: list[tuple], columns: list[str], batch_id: str, ingestion_ts: str) -> pa.Table:
    """Builds an all-text Arrow table, adding the two pipeline columns."""
    data = {name: [to_text(row[index]) for row in rows] for index, name in enumerate(columns)}
    data["batch_id"] = [batch_id] * len(rows)
    data["ingestion_ts"] = [ingestion_ts] * len(rows)
    schema = pa.schema([(name, pa.string()) for name in data])
    return pa.table(data, schema=schema)


def table_prefix(domain: str, table: str, batch_date: str, batch_id: str) -> str:
    return f"bronze/{domain}/table={table}/batch_date={batch_date}/batch_id={batch_id}/"


def manifest_key(domain: str, batch_id: str) -> str:
    return f"bronze/{domain}/_manifests/{batch_id}.json"


def delete_prefix(client, bucket: str, prefix: str) -> None:
    """Removes earlier files of this batch, so a retry starts clean."""
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            client.delete_object(Bucket=bucket, Key=item["Key"])


def write_parquet(client, bucket: str, key: str, table: pa.Table) -> None:
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="zstd")
    client.put_object(Bucket=bucket, Key=key, Body=buffer.getvalue())


def write_manifest(client, bucket: str, key: str, manifest: dict) -> None:
    client.put_object(Bucket=bucket, Key=key, Body=json.dumps(manifest, indent=2).encode("utf-8"))


def read_manifest(client, bucket: str, key: str) -> dict:
    return json.loads(client.get_object(Bucket=bucket, Key=key)["Body"].read())
