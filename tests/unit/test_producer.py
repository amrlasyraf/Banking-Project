"""Rules the synthetic source data must always follow."""
from datetime import datetime, timedelta

from bank_pipeline.config import MYT
from bank_pipeline.producer.generator import Generator, ProducerConfig

NOW = datetime(2026, 11, 18, 12, 0, tzinfo=MYT)


def build(seed=42, **overrides):
    """A generator with no messy rows and no reversals, unless a test asks for them."""
    settings = {"messy_rate": 0.0, "reversal_rate": 0.0, **overrides}
    return Generator(ProducerConfig(seed=seed, **settings))


def account(generator, currency="MYR"):
    customer = generator.new_customer(NOW - timedelta(days=30))
    return {**generator.new_account(customer, NOW - timedelta(days=20)), "currency": currency}


def test_same_seed_gives_identical_data():
    first, second = build(), build()
    assert first.new_customer(NOW) == second.new_customer(NOW)
    assert first.history_timestamps(NOW) == second.history_timestamps(NOW)


def test_different_seed_gives_different_data():
    assert build(1).new_customer(NOW)["full_name"] != build(2).new_customer(NOW)["full_name"]


def test_lifecycle_runs_open_approved_then_final_in_time_order():
    generator = build()
    for _ in range(200):
        events = generator.lifecycle(account(generator), NOW)
        assert [event["status"] for event in events[:2]] == ["OPEN", "APPROVED"]
        assert events[2]["status"] in ("SETTLED", "FAILED")
        assert events[0]["created_dt"] < events[1]["created_dt"] < events[2]["created_dt"]


def test_status_timing_stays_within_the_agreed_ranges():
    generator = build()
    for _ in range(200):
        opened, approved, final = generator.lifecycle(account(generator), NOW)
        assert 1 <= (approved["created_dt"] - opened["created_dt"]).total_seconds() <= 10
        assert 60 <= (final["created_dt"] - approved["created_dt"]).total_seconds() <= 1800


def test_every_event_of_a_transaction_shares_its_identity():
    generator = build()
    events = generator.lifecycle(account(generator), NOW)
    assert len({event["transaction_id"] for event in events}) == 1
    assert len({event["event_id"] for event in events}) == 3


def test_transaction_uses_the_account_currency():
    generator = build(cross_currency_rate=0.0)
    for currency in ("MYR", "USD", "SGD", "JPY"):
        events = generator.lifecycle(account(generator, currency), NOW)
        assert {event["currency"] for event in events} == {currency}
        assert {event["original_currency"] for event in events} == {None}


def test_foreign_spend_keeps_the_original_amount_and_charges_the_account_in_myr():
    generator = build(cross_currency_rate=1.0)
    foreign = []
    for _ in range(300):
        events = generator.lifecycle(account(generator, "MYR"), NOW)
        if events[0]["original_currency"] is not None:
            foreign.append(events[0])
    assert foreign, "no foreign spend was generated"
    for event in foreign:
        assert event["channel"] == "CARD" and event["transaction_type"] == "DEBIT"
        assert event["currency"] == "MYR"
        assert event["original_currency"] in ("USD", "SGD", "JPY")
        assert event["original_amount"] > 0 and event["amount"] > 0


def test_foreign_currency_accounts_never_get_a_foreign_spend():
    generator = build(cross_currency_rate=1.0)
    for _ in range(100):
        events = generator.lifecycle(account(generator, "USD"), NOW)
        assert {event["original_currency"] for event in events} == {None}


def test_only_settled_transactions_are_reversed_and_only_later():
    generator = build(reversal_rate=1.0, fail_rate=0.2)
    reversed_count = 0
    for _ in range(200):
        events = generator.lifecycle(account(generator), NOW)
        statuses = [event["status"] for event in events]
        if "REVERSED" in statuses:
            reversed_count += 1
            assert statuses == ["OPEN", "APPROVED", "SETTLED", "REVERSED"]
            delay = (events[3]["created_dt"] - events[2]["created_dt"]).total_seconds()
            assert 3600 <= delay <= 3 * 86400
        else:
            assert statuses[2] == "FAILED"
    assert reversed_count > 0


def test_foreign_currency_only_on_fcy_accounts():
    generator = build()
    customer = generator.new_customer(NOW)
    for _ in range(300):
        created = generator.new_account(customer, NOW)
        if created["account_type"] == "FCY_SAVINGS":
            assert created["currency"] in ("USD", "SGD", "JPY")
        else:
            assert created["currency"] == "MYR"


def test_customer_ids_never_repeat_after_a_restart():
    restarted = Generator(ProducerConfig(), next_customer=201, next_account=500)
    customer = restarted.new_customer(NOW)
    assert customer["customer_id"] == "CUST000201"
    assert restarted.new_account(customer, NOW)["account_id"] == "ACC00000500"


def test_each_messy_kind_produces_its_problem():
    generator = build()
    events = generator.lifecycle(account(generator), NOW)
    duplicate = generator.make_messy(events, "duplicate_status")
    assert len(duplicate) == 4
    assert len({event["event_id"] for event in duplicate}) == 4
    assert all(event["amount"] is None for event in generator.make_messy(events, "null_amount"))
    assert all(event["currency"] == "XXX" for event in generator.make_messy(events, "unknown_currency"))
    assert all(event["account_id"] is None for event in generator.make_messy(events, "null_account"))
    assert all(event["currency"] == "USD" for event in generator.make_messy(events, "currency_mismatch"))


def test_messy_rate_is_roughly_respected():
    generator = Generator(ProducerConfig(messy_rate=0.05, reversal_rate=0.0))
    source = account(generator)
    messy = 0
    total = 2000
    for _ in range(total):
        events = generator.lifecycle(source, NOW)
        is_messy = len(events) == 4 or any(
            event["amount"] is None or event["currency"] != "MYR" or event["account_id"] is None for event in events
        )
        messy += is_messy
    assert 0.03 <= messy / total <= 0.07


def test_history_covers_the_requested_days_and_leaves_the_last_hour_free():
    generator = build(history_days=7, txns_per_day=100)
    times = generator.history_timestamps(NOW)
    assert len(times) == 700
    assert times[0] >= NOW - timedelta(days=7)
    assert times[-1] <= NOW - timedelta(hours=1)
