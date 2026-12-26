"""Builds synthetic customers, accounts and transaction events.

This module only creates data and never touches a database, so its rules can be unit
tested. Everything comes from one seeded random generator: the same seed gives the
same data.
"""
from __future__ import annotations

import random
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal

from faker import Faker

SEGMENTS = ("MASS", "AFFLUENT", "PRIVATE")
SEGMENT_WEIGHTS = (75, 20, 5)
STATES = (
    "Johor", "Kedah", "Kelantan", "Melaka", "Negeri Sembilan", "Pahang", "Perak", "Perlis",
    "Pulau Pinang", "Sabah", "Sarawak", "Selangor", "Terengganu", "Kuala Lumpur", "Putrajaya", "Labuan",
)
CHANNELS = ("CARD", "DUITNOW", "FPX", "ATM")
FOREIGN_CURRENCIES = ("USD", "SGD", "JPY")
ACCOUNT_STATUSES = ("ACTIVE", "DORMANT", "CLOSED")

# Typical amount range per currency.
AMOUNT_RANGES = {
    "MYR": (5, 5000),
    "USD": (5, 2000),
    "SGD": (5, 2500),
    "JPY": (500, 200000),
}
# Synthetic card-scheme rates (MYR per unit) for foreign spends on MYR accounts. They only decide
# how much the account is charged. The pipeline's MYR values always come from BNM rates.
CARD_RATES_TO_MYR = {"USD": Decimal("4.45"), "SGD": Decimal("3.40"), "JPY": Decimal("0.0300")}
MESSY_KINDS = ("duplicate_status", "null_amount", "unknown_currency", "null_account", "currency_mismatch")


@dataclass(frozen=True)
class ProducerConfig:
    seed: int = 42
    history_days: int = 7
    n_customers: int = 200
    txns_per_day: int = 500
    messy_rate: float = 0.01
    fail_rate: float = 0.05
    approve_seconds: tuple[int, int] = (1, 10)
    settle_seconds: tuple[int, int] = (60, 1800)
    # Share of card spends on MYR accounts that were paid in a foreign currency.
    cross_currency_rate: float = 0.10
    # Share of settled transactions that are later reversed, and how long after settlement.
    reversal_rate: float = 0.02
    reversal_seconds: tuple[int, int] = (3600, 3 * 86400)


class Generator:
    """Creates records. Sequence numbers can start later, so a restart never reuses an ID."""

    def __init__(self, config: ProducerConfig, next_customer: int = 1, next_account: int = 1):
        self.config = config
        self.rng = random.Random(config.seed)
        self.faker = Faker("en_US")
        self.faker.seed_instance(config.seed)
        self._next_customer = next_customer
        self._next_account = next_account

    def _uuid(self) -> str:
        return str(uuid.UUID(int=self.rng.getrandbits(128), version=4))

    def new_customer(self, created_dt: datetime, force_null_email: bool = False) -> dict:
        customer_id = f"CUST{self._next_customer:06d}"
        self._next_customer += 1
        has_null_email = force_null_email or self.rng.random() < self.config.messy_rate
        return {
            "customer_id": customer_id,
            "full_name": self.faker.name(),
            "email": None if has_null_email else f"{customer_id.lower()}@example.com",
            "phone": f"+601{self.rng.randint(10000000, 99999999)}",
            "birth_date": date(self.rng.randint(1950, 2005), self.rng.randint(1, 12), self.rng.randint(1, 28)),
            "state": self.rng.choice(STATES),
            "segment": self.rng.choices(SEGMENTS, SEGMENT_WEIGHTS)[0],
            "created_dt": created_dt,
            "modified_dt": created_dt,
        }

    def new_account(self, customer: dict, created_dt: datetime, status: str = "ACTIVE") -> dict:
        account_id = f"ACC{self._next_account:08d}"
        self._next_account += 1
        account_type = self.rng.choices(("SAVINGS", "CURRENT", "FCY_SAVINGS"), (55, 25, 20))[0]
        currency = self.rng.choice(FOREIGN_CURRENCIES) if account_type == "FCY_SAVINGS" else "MYR"
        return {
            "account_id": account_id,
            "customer_id": customer["customer_id"],
            "account_type": account_type,
            "currency": currency,
            "account_status": status,
            "created_dt": created_dt,
            "modified_dt": created_dt,
        }

    def accounts_for(self, customer: dict, earliest: datetime, latest: datetime) -> list[dict]:
        """One to three accounts, each opened between the two times given."""
        accounts = []
        for _ in range(self.rng.randint(1, 3)):
            span = max((latest - earliest).total_seconds(), 1)
            created_dt = earliest + timedelta(seconds=self.rng.uniform(0, span))
            status = self.rng.choices(ACCOUNT_STATUSES, (90, 7, 3))[0]
            accounts.append(self.new_account(customer, created_dt, status))
        return accounts

    def _amount(self, currency: str) -> Decimal:
        low, high = AMOUNT_RANGES[currency]
        value = self.rng.uniform(low, high)
        # Yen has no minor unit in practice.
        return Decimal(int(value)) if currency == "JPY" else Decimal(f"{value:.2f}")

    def _amounts(self, account: dict, transaction_type: str, channel: str) -> dict:
        """The account-side amount, plus the original amount when the customer paid in another currency."""
        currency = account["currency"]
        is_foreign_spend = (
            currency == "MYR" and channel == "CARD" and transaction_type == "DEBIT"
            and self.rng.random() < self.config.cross_currency_rate
        )
        if not is_foreign_spend:
            return {"amount": self._amount(currency), "currency": currency,
                    "original_amount": None, "original_currency": None}
        original_currency = self.rng.choice(FOREIGN_CURRENCIES)
        original_amount = self._amount(original_currency)
        charged = (original_amount * CARD_RATES_TO_MYR[original_currency]).quantize(Decimal("0.01"))
        return {"amount": max(charged, Decimal("0.01")), "currency": currency,
                "original_amount": original_amount, "original_currency": original_currency}

    def lifecycle(self, account: dict, transaction_dt: datetime) -> list[dict]:
        """All status events of one transaction: OPEN, APPROVED, then SETTLED or FAILED.

        A settled transaction is sometimes REVERSED later, for example a refunded card spend.
        """
        cfg = self.config
        approved_at = transaction_dt + timedelta(seconds=self.rng.uniform(*cfg.approve_seconds))
        final_at = approved_at + timedelta(seconds=self.rng.uniform(*cfg.settle_seconds))
        final_status = "FAILED" if self.rng.random() < cfg.fail_rate else "SETTLED"
        transaction_type = self.rng.choices(("DEBIT", "CREDIT"), (65, 35))[0]
        channel = self.rng.choice(CHANNELS)

        base = {
            "transaction_id": f"TXN{self._uuid().replace('-', '')[:20].upper()}",
            "account_id": account["account_id"],
            "transaction_dt": transaction_dt,
            "transaction_type": transaction_type,
            "channel": channel,
            **self._amounts(account, transaction_type, channel),
            "description": self.faker.bs().capitalize(),
        }
        steps = [("OPEN", transaction_dt), ("APPROVED", approved_at), (final_status, final_at)]
        if final_status == "SETTLED" and self.rng.random() < cfg.reversal_rate:
            steps.append(("REVERSED", final_at + timedelta(seconds=self.rng.uniform(*cfg.reversal_seconds))))
        events = [
            {**base, "event_id": self._uuid(), "status": status, "created_dt": created_dt}
            for status, created_dt in steps
        ]
        if self.rng.random() < cfg.messy_rate:
            events = self.make_messy(events, self.rng.choice(MESSY_KINDS))
        return events

    def make_messy(self, events: list[dict], kind: str) -> list[dict]:
        """Adds one realistic data problem, so the pipeline's quality checks have work to do."""
        if kind == "duplicate_status":
            copy = {
                **events[1],
                "event_id": self._uuid(),
                "created_dt": events[1]["created_dt"] + timedelta(milliseconds=500),
            }
            return sorted([*events, copy], key=lambda event: event["created_dt"])
        # currency_mismatch: a valid currency that is not the account's own (check A7).
        mismatched = "USD" if events[0]["currency"] == "MYR" else "MYR"
        changes = {
            "null_amount": {"amount": None},
            "unknown_currency": {"currency": "XXX"},
            "null_account": {"account_id": None},
            "currency_mismatch": {"currency": mismatched},
        }[kind]
        return [{**event, **changes} for event in events]

    def history_timestamps(self, now: datetime) -> list[datetime]:
        """Transaction times for the existing history. The last hour is left to live activity."""
        cfg = self.config
        start = now - timedelta(days=cfg.history_days)
        span = (now - timedelta(hours=1) - start).total_seconds()
        count = cfg.txns_per_day * cfg.history_days
        return sorted(start + timedelta(seconds=self.rng.uniform(0, span)) for _ in range(count))
