"""Reads and writes batch_log, the record of every batch and the commit point for bronze.

Each function commits on its own, so a failed run still leaves a trace.
"""
from __future__ import annotations

from datetime import datetime

from psycopg2.extras import Json

from bank_pipeline.config import Settings
from bank_pipeline.storage import postgres_connection
from bank_pipeline.windows import Window


def connect(settings: Settings):
    """Use as `with connect(settings) as conn:`. The connection is committed and closed at the end."""
    return postgres_connection(settings.platform_dsn("pipeline"))


def last_loaded_end(settings: Settings, source: str) -> datetime | None:
    """End of the newest scheduled batch that loaded. Manual reloads never count."""
    with connect(settings) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT max(window_end) FROM batch_log WHERE source = %s AND status = 'loaded' AND NOT is_manual",
            (source,),
        )
        return cur.fetchone()[0]


def start_batch(settings: Settings, source: str, window: Window) -> None:
    """Marks the batch as started. From here dbt ignores it until it is marked loaded."""
    with connect(settings) as conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO batch_log (batch_id, source, status, window_start, window_end, is_manual)
            VALUES (%s, %s, 'started', %s, %s, %s)
            ON CONFLICT (batch_id) DO UPDATE
            SET status = 'started', error = NULL, row_counts = NULL, loaded_ts = NULL, started_ts = now()
            """,
            (window.batch_id, source, window.start, window.end, window.is_manual),
        )


def mark_extracted(settings: Settings, batch_id: str, row_counts: dict) -> None:
    _set_status(settings, batch_id, "extracted", row_counts=row_counts)


def mark_loaded(settings: Settings, batch_id: str) -> None:
    with connect(settings) as conn, conn.cursor() as cur:
        cur.execute("UPDATE batch_log SET status = 'loaded', loaded_ts = now() WHERE batch_id = %s", (batch_id,))


def mark_failed(settings: Settings, batch_id: str, error: str) -> None:
    _set_status(settings, batch_id, "failed", error=error[:2000])


def _set_status(
    settings: Settings,
    batch_id: str,
    status: str,
    row_counts: dict | None = None,
    error: str | None = None,
) -> None:
    with connect(settings) as conn, conn.cursor() as cur:
        cur.execute(
            "UPDATE batch_log SET status = %s, row_counts = COALESCE(%s, row_counts), error = %s WHERE batch_id = %s",
            (status, Json(row_counts) if row_counts is not None else None, error, batch_id),
        )
