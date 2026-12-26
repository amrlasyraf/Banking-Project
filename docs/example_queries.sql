-- Example analyst questions, answered from the published gold tables.
-- Run them all with:
--   docker compose exec airflow-scheduler /opt/pipeline-venv/bin/python -m bank_pipeline.query --file /opt/airflow/docs/example_queries.sql

-- 1. Daily MYR totals across all customers, by transaction date. booked_net_myr is the
--    settlements of transactions made that day plus the reversals booked that day. It is
--    not a posting-date ledger: a transaction that settles after midnight counts on the day
--    it was made.
SELECT
    transaction_date,
    sum(transaction_count) AS transactions,
    sum(settled_credit_myr) AS money_in_myr,
    sum(settled_debit_myr) AS money_out_myr,
    sum(settled_net_myr) AS settled_net_myr,
    sum(reversal_net_myr) AS reversals_myr,
    sum(booked_net_myr) AS booked_net_myr,
    sum(in_flight_myr) AS in_flight_myr,
    bool_or(has_provisional_fx) AS may_still_change
FROM mart_customer_daily_totals
GROUP BY transaction_date
ORDER BY transaction_date DESC
LIMIT 10;

-- 2. The ten most active customers, across all of their accounts
SELECT
    customer.customer_id,
    customer.name_masked,
    customer.segment,
    sum(daily.transaction_count) AS transactions,
    max(daily.accounts_used) AS most_accounts_used_in_a_day,
    sum(daily.settled_gross_myr) AS settled_value_myr
FROM mart_customer_daily_totals AS daily
INNER JOIN dim_customer AS customer
    ON daily.customer_id = customer.customer_id AND customer.is_current
GROUP BY customer.customer_id, customer.name_masked, customer.segment
ORDER BY settled_value_myr DESC
LIMIT 10;

-- 3. Settled value by the currency the customer paid in, and its value in MYR. A card spend
--    abroad on an MYR account counts under the currency spent, for example SGD.
SELECT
    original_currency,
    count(*) AS settled_transactions,
    sum(original_amount) AS amount_paid,
    sum(amount_myr) AS amount_myr
FROM fact_transaction
WHERE is_settled
GROUP BY original_currency
ORDER BY amount_myr DESC;

-- 4. Activity by account type, using the account version true at transaction time
SELECT
    account.account_type,
    count(*) AS transactions,
    count(*) FILTER (WHERE fact.is_settled) AS settled,
    count(*) FILTER (WHERE fact.is_in_flight) AS in_flight,
    count(*) FILTER (WHERE fact.is_failed) AS failed,
    sum(fact.signed_amount_myr) FILTER (WHERE fact.is_settled) AS net_settled_myr
FROM fact_transaction AS fact
INNER JOIN dim_account AS account ON fact.account_key = account.account_key
GROUP BY account.account_type
ORDER BY transactions DESC;
