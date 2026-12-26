"""How each run decides what to extract: first run, retry, failed run and manual reload."""
from datetime import datetime, timedelta

import pytest

from bank_pipeline.config import MYT
from bank_pipeline.windows import FIRST_RUN_START, make_batch_id, plan_window

OVERLAP = timedelta(minutes=5)
NOV_18 = datetime(2026, 11, 18, 0, 0, tzinfo=MYT)
NOV_19 = datetime(2026, 11, 19, 0, 0, tzinfo=MYT)
NOV_20 = datetime(2026, 11, 20, 0, 0, tzinfo=MYT)


def test_first_run_reads_from_the_beginning():
    window = plan_window("core", NOV_18, None, OVERLAP)
    assert window.start == FIRST_RUN_START
    assert window.end == NOV_18
    assert not window.is_manual


def test_next_run_starts_at_last_loaded_end_minus_overlap():
    window = plan_window("core", NOV_19, NOV_18, OVERLAP)
    assert window.start == NOV_18 - OVERLAP
    assert window.end == NOV_19


def test_retry_of_the_same_run_reuses_the_batch_id():
    first = plan_window("core", NOV_19, NOV_18, OVERLAP)
    retry = plan_window("core", NOV_19, NOV_18, OVERLAP)
    assert first.batch_id == retry.batch_id


def test_after_a_failed_run_the_next_run_covers_its_window():
    # The Nov 19 run failed, so the pointer is still at Nov 18.
    window = plan_window("core", NOV_20, NOV_18, OVERLAP)
    assert window.start == NOV_18 - OVERLAP
    assert window.end == NOV_20


def test_rerun_of_a_loaded_schedule_has_nothing_to_do():
    assert plan_window("core", NOV_19, NOV_19, OVERLAP) is None
    assert plan_window("core", NOV_18, NOV_19, OVERLAP) is None


def test_manual_reload_uses_its_own_window_and_batch_id():
    window = plan_window("core", NOV_20, NOV_19, OVERLAP, NOV_18, NOV_19)
    assert (window.start, window.end) == (NOV_18, NOV_19)
    assert window.is_manual
    assert window.batch_id.startswith("manual_core_")


@pytest.mark.parametrize("manual_from, manual_to", [(NOV_18, None), (None, NOV_18)])
def test_manual_reload_needs_both_times(manual_from, manual_to):
    with pytest.raises(ValueError, match="both"):
        plan_window("core", NOV_20, NOV_19, OVERLAP, manual_from, manual_to)


def test_manual_reload_rejects_a_reversed_window():
    with pytest.raises(ValueError, match="earlier"):
        plan_window("core", NOV_20, NOV_19, OVERLAP, NOV_19, NOV_18)


def test_batch_id_is_written_in_myt_whatever_the_input_zone():
    utc_start = NOV_18.astimezone(datetime.now().astimezone().tzinfo)
    assert make_batch_id("core", utc_start, NOV_19) == "core_20261118T000000_20261119T000000"


def test_batch_date_is_the_myt_date_of_the_window_end():
    assert plan_window("core", NOV_19, NOV_18, OVERLAP).batch_date == "2026-11-19"
