"""Decides which time window a run extracts.

There is no hand-moved watermark and no Airflow catch-up. Each run starts where the
last loaded batch ended, minus a small overlap, and ends at its scheduled time. A
failed run therefore needs no repair: the next run simply covers its window.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

from bank_pipeline.config import MYT

# The first run reads everything in the source.
FIRST_RUN_START = datetime(2000, 1, 1, tzinfo=MYT)


@dataclass(frozen=True)
class Window:
    start: datetime
    end: datetime
    batch_id: str
    is_manual: bool = False

    @property
    def batch_date(self) -> str:
        """Bronze partition date: the MYT date the window ends on."""
        return self.end.astimezone(MYT).date().isoformat()


def make_batch_id(prefix: str, start: datetime, end: datetime, is_manual: bool = False) -> str:
    """Built only from the window, so a retry of the same window reuses the same ID."""
    text_format = "%Y%m%dT%H%M%S"
    label = f"{prefix}_{start.astimezone(MYT).strftime(text_format)}_{end.astimezone(MYT).strftime(text_format)}"
    return f"manual_{label}" if is_manual else label


def plan_window(
    prefix: str,
    scheduled: datetime,
    last_loaded_end: datetime | None,
    overlap: timedelta,
    manual_from: datetime | None = None,
    manual_to: datetime | None = None,
) -> Window | None:
    """Returns the window to extract, or None when this run has nothing new to do."""
    if (manual_from is None) != (manual_to is None):
        raise ValueError("A manual reload needs both from_ts and to_ts")

    if manual_from is not None and manual_to is not None:
        if manual_from >= manual_to:
            raise ValueError("from_ts must be earlier than to_ts")
        return Window(manual_from, manual_to, make_batch_id(prefix, manual_from, manual_to, True), True)

    if last_loaded_end is None:
        return Window(FIRST_RUN_START, scheduled, make_batch_id(prefix, FIRST_RUN_START, scheduled))

    # A rerun of an already loaded schedule must not move the pointer backwards.
    if scheduled <= last_loaded_end:
        return None

    start = last_loaded_end - overlap
    return Window(start, scheduled, make_batch_id(prefix, start, scheduled))
