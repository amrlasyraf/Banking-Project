"""Long-running service that behaves like a live core-banking system.

First start: writes HISTORY_DAYS of existing data.
Afterwards: keeps creating transactions, moving them through their statuses, and
changing customers and accounts, independently of the data pipeline.
"""
from __future__ import annotations

import heapq
import itertools
import logging
import os
import random
import time
from datetime import datetime, timedelta

import psycopg2
from psycopg2.extras import execute_batch

from bank_pipeline.config import MYT, get_settings
from bank_pipeline.producer.generator import SEGMENTS, STATES, Generator, ProducerConfig

log = logging.getLogger("producer")

CUSTOMER_SQL = """
INSERT INTO customers (customer_id, full_name, email, phone, birth_date, state, segment, created_dt, modified_dt)
VALUES (%(customer_id)s, %(full_name)s, %(email)s, %(phone)s, %(birth_date)s, %(state)s, %(segment)s,
        %(created_dt)s, %(modified_dt)s)
"""
ACCOUNT_SQL = """
INSERT INTO accounts (account_id, customer_id, account_type, currency, account_status, created_dt, modified_dt)
VALUES (%(account_id)s, %(customer_id)s, %(account_type)s, %(currency)s, %(account_status)s,
        %(created_dt)s, %(modified_dt)s)
"""
EVENT_SQL = """
INSERT INTO transactions (event_id, transaction_id, account_id, transaction_dt, status, transaction_type,
                          channel, amount, currency, original_amount, original_currency, description, created_dt)
VALUES (%(event_id)s, %(transaction_id)s, %(account_id)s, %(transaction_dt)s, %(status)s, %(transaction_type)s,
        %(channel)s, %(amount)s, %(currency)s, %(original_amount)s, %(original_currency)s, %(description)s,
        %(created_dt)s)
"""
# Schema changes made after the first release. A database created earlier gets them on the next
# start, so no volume has to be reset. Each statement is safe to run again.
SCHEMA_CHANGES = (
    "ALTER TABLE transactions ADD COLUMN IF NOT EXISTS original_amount numeric(18, 2)",
    "ALTER TABLE transactions ADD COLUMN IF NOT EXISTS original_currency text",
)


def load_config() -> ProducerConfig:
    return ProducerConfig(
        seed=int(os.environ.get("PRODUCER_SEED", "42")),
        history_days=int(os.environ.get("HISTORY_DAYS", "7")),
        n_customers=int(os.environ.get("N_CUSTOMERS", "200")),
        txns_per_day=int(os.environ.get("TXNS_PER_DAY", "500")),
        messy_rate=float(os.environ.get("MESSY_RATE", "0.01")),
    )


def now_myt() -> datetime:
    return datetime.now(MYT)


def write_history(conn, generator: Generator, config: ProducerConfig) -> None:
    """Writes the starting data in one transaction, so a crash can never leave half of it."""
    now = now_myt()
    history_start = now - timedelta(days=config.history_days)
    customers, accounts = [], []
    for index in range(config.n_customers):
        created = history_start - timedelta(days=generator.rng.uniform(40, 120))
        # The first customer always has a missing email, so that check always has a case.
        customer = generator.new_customer(created, force_null_email=index == 0)
        customers.append(customer)
        accounts.extend(generator.accounts_for(customer, created + timedelta(days=1), history_start))

    usable = [account for account in accounts if account["account_status"] == "ACTIVE"]
    events = []
    for transaction_dt in generator.history_timestamps(now):
        events.extend(generator.lifecycle(generator.rng.choice(usable), transaction_dt))
    # A reversal can fall after now. History holds only what has already happened.
    events = [event for event in events if event["created_dt"] <= now]

    with conn, conn.cursor() as cur:
        execute_batch(cur, CUSTOMER_SQL, customers, page_size=500)
        execute_batch(cur, ACCOUNT_SQL, accounts, page_size=500)
        execute_batch(cur, EVENT_SQL, events, page_size=1000)
    log.info("History written: %d customers, %d accounts, %d events", len(customers), len(accounts), len(events))


class LiveActivity:
    """Runs one step per second: new transactions, due status changes and profile changes."""

    def __init__(self, conn, generator: Generator, config: ProducerConfig, max_events_per_minute: int):
        self.conn = conn
        self.generator = generator
        self.config = config
        self.rng: random.Random = generator.rng
        self.max_events_per_minute = max_events_per_minute
        self.pending: list[tuple[float, int, dict]] = []
        self.counter = itertools.count()
        self.minute_started = time.monotonic()
        self.written_this_minute = 0
        self.txns_per_second = config.txns_per_day / 86400
        self.changes_per_second = float(os.environ.get("PROFILE_CHANGES_PER_DAY", "48")) / 86400
        self.new_customers_per_second = float(os.environ.get("NEW_CUSTOMERS_PER_DAY", "5")) / 86400

    def _schedule(self, event: dict, due: datetime) -> None:
        heapq.heappush(self.pending, (due.timestamp(), next(self.counter), event))

    def _write_event(self, cur, event: dict) -> None:
        cur.execute(EVENT_SQL, {**event, "created_dt": now_myt()})
        self.written_this_minute += 1

    def _under_rate_cap(self) -> bool:
        if time.monotonic() - self.minute_started >= 60:
            self.minute_started = time.monotonic()
            self.written_this_minute = 0
        return self.written_this_minute < self.max_events_per_minute

    def resume_unfinished(self) -> None:
        """After a restart, finishes transactions that were still in flight."""
        with self.conn, self.conn.cursor() as cur:
            cur.execute(
                """
                SELECT DISTINCT ON (transaction_id) event_id, transaction_id, account_id, transaction_dt, status,
                       transaction_type, channel, amount, currency, original_amount, original_currency, description
                FROM transactions
                WHERE transaction_id IS NOT NULL AND created_dt > now() - interval '1 day'
                ORDER BY transaction_id, created_dt DESC
                """
            )
            columns = [column.name for column in cur.description]
            unfinished = [dict(zip(columns, row, strict=True)) for row in cur.fetchall()]
        now = now_myt()
        for row in unfinished:
            if row["status"] not in ("OPEN", "APPROVED"):
                continue
            if row["status"] == "OPEN":
                self._schedule({**row, "event_id": self.generator._uuid(), "status": "APPROVED"}, now)
            final = "FAILED" if self.rng.random() < self.config.fail_rate else "SETTLED"
            due = now + timedelta(seconds=self.rng.uniform(*self.config.settle_seconds))
            self._schedule({**row, "event_id": self.generator._uuid(), "status": final}, due)

    def _new_transaction(self, cur) -> None:
        cur.execute("SELECT * FROM accounts WHERE account_status = 'ACTIVE' ORDER BY random() LIMIT 1")
        row = cur.fetchone()
        if row is None:
            return
        account = dict(zip([column.name for column in cur.description], row, strict=True))
        now = now_myt()
        events = self.generator.lifecycle(account, now)
        self._write_event(cur, events[0])
        # Later statuses wait in memory until due. A reversal still waiting when the producer
        # restarts is lost, which only makes reversals slightly rarer.
        for event in events[1:]:
            self._schedule(event, event["created_dt"])

    def _change_profile(self, cur) -> None:
        """Applies one in-place change, which modified_dt makes visible to the extract."""
        now = now_myt()
        choice = self.rng.choice(("segment", "state", "account_status"))
        if choice == "segment":
            cur.execute(
                "UPDATE customers SET segment = %s, modified_dt = %s WHERE customer_id = "
                "(SELECT customer_id FROM customers ORDER BY random() LIMIT 1)",
                (self.rng.choice(SEGMENTS), now),
            )
        elif choice == "state":
            cur.execute(
                "UPDATE customers SET state = %s, modified_dt = %s WHERE customer_id = "
                "(SELECT customer_id FROM customers ORDER BY random() LIMIT 1)",
                (self.rng.choice(STATES), now),
            )
        else:
            # Closed is final: a closed account never reopens.
            cur.execute(
                """
                UPDATE accounts
                SET account_status = CASE account_status WHEN 'ACTIVE' THEN %s ELSE 'ACTIVE' END, modified_dt = %s
                WHERE account_id = (SELECT account_id FROM accounts WHERE account_status <> 'CLOSED'
                                    ORDER BY random() LIMIT 1)
                """,
                (self.rng.choice(("DORMANT", "CLOSED")), now),
            )

    def _new_customer(self, cur) -> None:
        now = now_myt()
        customer = self.generator.new_customer(now)
        cur.execute(CUSTOMER_SQL, customer)
        for _ in range(self.rng.randint(1, 3)):
            cur.execute(ACCOUNT_SQL, self.generator.new_account(customer, now))

    def step(self) -> None:
        with self.conn, self.conn.cursor() as cur:
            while self.pending and self.pending[0][0] <= time.time() and self._under_rate_cap():
                _, _, event = heapq.heappop(self.pending)
                self._write_event(cur, event)
            if self.rng.random() < self.txns_per_second and self._under_rate_cap():
                self._new_transaction(cur)
            if self.rng.random() < self.changes_per_second:
                self._change_profile(cur)
            if self.rng.random() < self.new_customers_per_second:
                self._new_customer(cur)


def connect_with_retry(dsn: str):
    for attempt in range(30):
        try:
            return psycopg2.connect(dsn)
        except psycopg2.OperationalError:
            log.info("Waiting for source database (attempt %d)", attempt + 1)
            time.sleep(2)
    raise RuntimeError("Source database did not become available")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    if os.environ.get("PRODUCER_ENABLED", "true").lower() != "true":
        log.info("Producer is switched off (PRODUCER_ENABLED=false)")
        while True:
            time.sleep(3600)

    config = load_config()
    conn = connect_with_retry(get_settings().source_dsn)
    with conn, conn.cursor() as cur:
        for statement in SCHEMA_CHANGES:
            cur.execute(statement)
        cur.execute("SELECT count(*) FROM customers")
        existing_customers = cur.fetchone()[0]
        cur.execute("SELECT count(*) FROM accounts")
        existing_accounts = cur.fetchone()[0]

    if existing_customers == 0:
        generator = Generator(config)
        write_history(conn, generator, config)
    else:
        # A different seed on restart avoids generating IDs that already exist.
        restart_config = ProducerConfig(**{**config.__dict__, "seed": int(time.time())})
        generator = Generator(restart_config, existing_customers + 1, existing_accounts + 1)

    activity = LiveActivity(conn, generator, config, int(os.environ.get("MAX_EVENTS_PER_MINUTE", "120")))
    activity.resume_unfinished()
    log.info("Live activity started: about %d transactions a day", config.txns_per_day)
    while True:
        activity.step()
        time.sleep(1)


if __name__ == "__main__":
    main()
