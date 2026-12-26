"""Publishing rules that can be checked without running services."""
from datetime import UTC, datetime
from decimal import Decimal

import duckdb
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog

from bank_pipeline.maintenance import missing_rows
from bank_pipeline.publish import (
    TABLES,
    PublishedTable,
    removed_columns,
    removed_keys,
    replace_rows,
    same_rows,
    to_iceberg_types,
)
from bank_pipeline.query import split_statements
from bank_pipeline.verify_publish import compare_rows


def test_time_zone_timestamps_become_utc_without_changing_the_instant():
    instant = datetime(2026, 11, 18, 4, 0, tzinfo=UTC)
    table = pa.table({"ts": pa.array([instant], type=pa.timestamp("us", tz="Asia/Kuala_Lumpur"))})
    converted = to_iceberg_types(table)
    assert converted.schema.field("ts").type == pa.timestamp("us", tz="UTC")
    assert converted["ts"][0].as_py() == instant


def test_other_column_types_are_left_alone():
    table = pa.table({"amount": pa.array([Decimal("1.50")], type=pa.decimal128(18, 2))})
    assert to_iceberg_types(table).schema == table.schema


def test_removed_columns_are_detected():
    assert removed_columns({"a", "b"}, {"a", "c"}) == {"b"}


def test_new_columns_are_not_treated_as_removed():
    assert removed_columns({"a"}, {"a", "b"}) == set()


def local_catalog(tmp_path) -> SqlCatalog:
    """A real Iceberg catalog in a temporary folder: SQLite for the catalog, local files for data."""
    catalog = SqlCatalog("test", uri=f"sqlite:///{tmp_path}/catalog.db", warehouse=f"file://{tmp_path}")
    catalog.create_namespace("silver")
    return catalog


def money(*values: str) -> pa.Array:
    return pa.array([Decimal(value) for value in values], type=pa.decimal128(18, 2))


def test_replace_rows_updates_matching_keys_and_adds_new_ones(tmp_path):
    schema = pa.schema([("currency_code", pa.string()), ("rate_date", pa.string()), ("rate", pa.decimal128(18, 2))])
    table = local_catalog(tmp_path).create_table("silver.fx", schema=schema)
    table.append(pa.table({"currency_code": ["USD", "USD"], "rate_date": ["d1", "d2"], "rate": money("4.40", "4.41")}))

    changed = pa.table({"currency_code": ["USD", "SGD"], "rate_date": ["d2", "d2"], "rate": money("4.45", "3.40")})
    replace_rows(table, changed.cast(table.schema().as_arrow()), ("currency_code", "rate_date"))

    rows = table.scan().to_arrow().sort_by([("currency_code", "ascending"), ("rate_date", "ascending")]).to_pylist()
    assert [(row["currency_code"], row["rate_date"], str(row["rate"])) for row in rows] == [
        ("SGD", "d2", "3.40"), ("USD", "d1", "4.40"), ("USD", "d2", "4.45"),
    ]


def test_replace_rows_works_on_the_first_publish_after_a_column_was_added(tmp_path):
    table = local_catalog(tmp_path).create_table(
        "silver.events", schema=pa.schema([("event_id", pa.string()), ("amount", pa.decimal128(18, 2))])
    )
    table.append(pa.table({"event_id": ["e1", "e2"], "amount": money("1.00", "2.00")}))

    changed = pa.table({"event_id": ["e2", "e3"], "amount": money("2.50", "3.00"), "original_currency": ["USD", None]})
    with table.update_schema() as update:
        update.union_by_name(changed.schema)
    replace_rows(table, changed.cast(table.schema().as_arrow()), ("event_id",))

    rows = table.scan().to_arrow().sort_by("event_id").to_pylist()
    assert [(row["event_id"], str(row["amount"]), row["original_currency"]) for row in rows] == [
        ("e1", "1.00", None), ("e2", "2.50", "USD"), ("e3", "3.00", None),
    ]


def test_same_rows_ignores_row_order_but_not_values(tmp_path):
    table = local_catalog(tmp_path).create_table(
        "silver.dates", schema=pa.schema([("date_key", pa.int32()), ("is_weekend", pa.bool_())])
    )
    table.append(pa.table({"date_key": pa.array([1, 2], pa.int32()), "is_weekend": [False, True]}))
    target = table.schema().as_arrow()

    reordered = pa.table({"date_key": pa.array([2, 1], pa.int32()), "is_weekend": [True, False]}).cast(target)
    changed = pa.table({"date_key": pa.array([1, 2], pa.int32()), "is_weekend": [False, False]}).cast(target)
    assert same_rows(table, reordered, ("date_key",))
    assert not same_rows(table, changed, ("date_key",))


def test_replace_rows_deletes_keys_that_left_the_build(tmp_path):
    schema = pa.schema([("customer_day_key", pa.string()), ("booked_net_myr", pa.decimal128(18, 2))])
    table = local_catalog(tmp_path).create_table("silver.mart", schema=schema)
    table.append(pa.table({"customer_day_key": ["C1|d1", "C1|d2"], "booked_net_myr": money("10.00", "0.00")}))

    changed = pa.table({"customer_day_key": ["C1|d1"], "booked_net_myr": money("12.00")}).cast(schema)
    removed = pa.table({"customer_day_key": ["C1|d2"]})
    replace_rows(table, changed, ("customer_day_key",), removed)

    rows = table.scan().to_arrow().to_pylist()
    assert [(row["customer_day_key"], str(row["booked_net_myr"])) for row in rows] == [("C1|d1", "12.00")]


def test_removed_keys_finds_published_keys_missing_from_the_build(tmp_path):
    """After a full refresh the build no longer holds an empty day, so publish must delete it."""
    schema = pa.schema([("customer_day_key", pa.string()), ("booked_net_myr", pa.decimal128(18, 2))])
    table = local_catalog(tmp_path).create_table("silver.mart", schema=schema)
    table.append(pa.table({"customer_day_key": ["C1|d1", "C1|d2"], "booked_net_myr": money("10.00", "0.00")}))

    duck = duckdb.connect()
    duck.execute("CREATE SCHEMA silver")
    duck.execute(
        "CREATE TABLE silver.mart AS SELECT 'C1|d1' AS customer_day_key, 10.00::DECIMAL(18, 2) AS booked_net_myr"
    )
    removed = removed_keys(duck, table, PublishedTable("silver", "mart", ("customer_day_key",)))
    assert removed.column("customer_day_key").to_pylist() == ["C1|d2"]


def test_gold_tables_are_published_after_silver():
    namespaces = [table.namespace for table in TABLES]
    assert namespaces == sorted(namespaces, reverse=True)


def test_mart_is_published_after_the_fact_it_reads():
    names = [table.name for table in TABLES]
    assert names.index("fact_transaction") < names.index("mart_customer_daily_totals")


def mart_rows(*rows: tuple[str, str, str]) -> pa.Table:
    return pa.table({
        "customer_day_key": [row[0] for row in rows],
        "settled_gross_myr": money(*(row[1] for row in rows)),
        "booked_net_myr": money(*(row[2] for row in rows)),
    })


def test_identical_rows_have_no_problems():
    rows = mart_rows(("C1|d1", "100.00", "40.00"), ("C2|d1", "5.00", "-5.00"))
    assert compare_rows("t", rows, rows.take([1, 0])) == []


def test_a_changed_value_is_reported_even_when_count_and_gross_total_match():
    """An undone reversal changes booked_net_myr but neither the row count nor settled_gross_myr."""
    built = mart_rows(("C1|d1", "100.00", "40.00"))
    published = mart_rows(("C1|d1", "100.00", "140.00"))
    problems = compare_rows("t", built, published)
    assert len(problems) == 1
    assert "1 built rows are missing or different" in problems[0]


def test_a_row_only_in_iceberg_is_reported():
    built = mart_rows(("C1|d1", "100.00", "40.00"))
    published = mart_rows(("C1|d1", "100.00", "40.00"), ("C1|d2", "0.00", "0.00"))
    problems = compare_rows("t", built, published)
    assert "row count 2 differs from build 1" in problems[0]
    assert "1 published rows are not in the build" in problems[1]


def test_missing_rows_ignores_rows_only_in_bronze():
    assert missing_rows(10, 8) == 2
    assert missing_rows(8, 10) == 0


def test_a_column_only_in_the_build_is_reported():
    built = mart_rows(("C1|d1", "100.00", "40.00")).append_column("new_column", pa.array([1]))
    published = mart_rows(("C1|d1", "100.00", "40.00"))
    problems = compare_rows("t", built, published)
    assert problems == ["t: E2 built columns are missing from Iceberg: ['new_column']"]


def test_split_statements_drops_comment_only_pieces():
    script = "-- heading\nSELECT 1;\n-- trailing comment\n"
    assert split_statements(script) == ["-- heading\nSELECT 1"]


def test_split_statements_keeps_semicolons_inside_quotes_and_comments():
    script = "SELECT 'A;B' AS label; -- note; still a comment\nSELECT \"x;y\" FROM t;"
    assert split_statements(script) == [
        "SELECT 'A;B' AS label",
        "-- note; still a comment\nSELECT \"x;y\" FROM t",
    ]
