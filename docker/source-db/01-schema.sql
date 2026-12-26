-- Simulated core-banking database. This plays the bank's operational system.
-- customers and accounts are updated in place, so modified_dt shows what changed.
-- transactions are append-only: every status change is a new row.

CREATE TABLE customers (
    customer_id  text PRIMARY KEY,
    full_name    text NOT NULL,
    email        text,
    phone        text,
    birth_date   date,
    state        text,
    segment      text NOT NULL,
    created_dt   timestamptz NOT NULL,
    modified_dt  timestamptz NOT NULL
);

CREATE TABLE accounts (
    account_id      text PRIMARY KEY,
    customer_id     text NOT NULL REFERENCES customers (customer_id),
    account_type    text NOT NULL,
    currency        text NOT NULL,
    account_status  text NOT NULL,
    created_dt      timestamptz NOT NULL,
    modified_dt     timestamptz NOT NULL
);

-- Foreign keys are deliberately absent here: a raw event feed can carry bad values,
-- and the pipeline must detect them rather than the source rejecting them.
-- amount and currency are what the account was charged or credited, in the account's currency.
-- original_amount and original_currency are set only when the customer paid in another
-- currency, for example a card spend in SGD on a MYR account. Null means the same currency.
-- status goes OPEN -> APPROVED -> SETTLED or FAILED. A SETTLED transaction can later be REVERSED.
CREATE TABLE transactions (
    event_id           text PRIMARY KEY,
    transaction_id     text,
    account_id         text,
    transaction_dt     timestamptz,
    status             text,
    transaction_type   text,
    channel            text,
    amount             numeric(18, 2),
    currency           text,
    original_amount    numeric(18, 2),
    original_currency  text,
    description        text,
    created_dt         timestamptz NOT NULL
);

-- Extraction filters on these columns.
CREATE INDEX customers_changed_idx ON customers (modified_dt);
CREATE INDEX accounts_changed_idx ON accounts (modified_dt);
CREATE INDEX transactions_created_idx ON transactions (created_dt);
CREATE INDEX transactions_lifecycle_idx ON transactions (transaction_id, created_dt);
