"""Bronze file building and the checks that decide whether a batch may be loaded."""
from datetime import date, datetime
from decimal import Decimal

import pyarrow as pa

from bank_pipeline.bronze import rows_to_table, table_prefix, to_text
from bank_pipeline.config import MYT
from bank_pipeline.load_bronze import compare_table

EXPECTED = {
    "rows": 2,
    "columns": ["event_id", "amount", "batch_id", "ingestion_ts"],
    "amount_column": "amount",
    "amount_sum": "30.50",
}
COLUMNS = EXPECTED["columns"]


def test_to_text_keeps_precision_and_time_zone():
    assert to_text(None) is None
    assert to_text(Decimal("10.50")) == "10.50"
    assert to_text(date(2026, 11, 18)) == "2026-11-18"
    assert to_text(datetime(2026, 11, 18, 9, 30, tzinfo=MYT)) == "2026-11-18T09:30:00+08:00"


def test_rows_to_table_makes_every_column_text_and_adds_pipeline_columns():
    table = rows_to_table([("e1", Decimal("1.00"))], ["event_id", "amount"], "b1", "2026-11-18T00:00:00+08:00")
    assert table.column_names == COLUMNS
    assert all(field.type == pa.string() for field in table.schema)
    assert table.to_pylist()[0]["batch_id"] == "b1"


def test_empty_rows_still_produce_the_full_schema():
    table = rows_to_table([], ["event_id", "amount"], "b1", "now")
    assert table.num_rows == 0
    assert table.column_names == COLUMNS


def test_table_prefix_is_partitioned_by_table_date_and_batch():
    assert table_prefix("core_banking", "transactions", "2026-11-18", "b1") == (
        "bronze/core_banking/table=transactions/batch_date=2026-11-18/batch_id=b1/"
    )


def test_matching_batch_has_no_problems():
    assert compare_table("t", EXPECTED, 2, COLUMNS, Decimal("30.50")) == []


def test_row_count_difference_is_reported_as_d1():
    assert "D1" in compare_table("t", EXPECTED, 1, COLUMNS, Decimal("30.50"))[0]


def test_schema_drift_is_reported_as_d2():
    assert "D2" in compare_table("t", EXPECTED, 2, ["event_id"], Decimal("30.50"))[0]


def test_amount_difference_is_reported_as_d9():
    assert "D9" in compare_table("t", EXPECTED, 2, COLUMNS, Decimal("30.49"))[0]


def test_empty_batch_with_null_amount_totals_matches():
    empty = {**EXPECTED, "rows": 0, "amount_sum": None}
    assert compare_table("t", empty, 0, COLUMNS, None) == []
