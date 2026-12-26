{#
    Transaction fact (accumulating snapshot). Grain is one row per transaction, updated as
    the transaction moves through its statuses.

    Dimension keys point to the customer and account versions that were true when the
    transaction happened, so later profile changes never rewrite history.

    Reversals are booked ledger style: the transaction stays settled on transaction_date, and
    the reversal is booked on reversal_date at the same MYR amount (the original FX rate).
#}
{{ config(materialized='incremental', incremental_strategy='merge', unique_key='transaction_id') }}

-- A late, back-dated customer or account version can change which version was true when an
-- already built transaction happened. Those transactions are rebuilt too, so their keys move
-- to the right version. This compares every fact row with the dimensions on each run.
with rekeyed as (
    {% if is_incremental() %}
    select existing.transaction_id
    from {{ this }} as existing
    left join {{ ref('dim_account') }} as accounts
        on existing.account_id = accounts.account_id
        and existing.transaction_dt >= accounts.valid_from_dt
        and (existing.transaction_dt < accounts.valid_to_dt or accounts.valid_to_dt is null)
    left join {{ ref('dim_customer') }} as customers
        on accounts.customer_id = customers.customer_id
        and existing.transaction_dt >= customers.valid_from_dt
        and (existing.transaction_dt < customers.valid_to_dt or customers.valid_to_dt is null)
    where existing.account_key is distinct from accounts.account_key
        or existing.customer_key is distinct from customers.customer_key
    {% else %}
    select cast(null as varchar) as transaction_id where false
    {% endif %}
),

changed_transactions as (
    select *
    from {{ ref('silver_transactions') }}
    {% if is_incremental() %}
    where updated_ts > (select coalesce(max(updated_ts), timestamptz '1970-01-01') from {{ this }})
        or transaction_id in (select transaction_id from rekeyed)
    {% endif %}
),

transactions as (
    select
        *,
        -- Settled includes transactions reversed later: their settlement still happened on
        -- transaction_date. A REVERSED counts only when it reverses a SETTLED state, so a
        -- reversal that follows a failure (A9) is neither settled nor reversed, even when the
        -- transaction had settled before it failed.
        current_status = 'SETTLED' or coalesce(is_reversal_of_settled, false) as is_settled,
        coalesce(is_reversal_of_settled, false) as is_reversed
    from changed_transactions
)

select
    transactions.transaction_id,
    customers.customer_key,
    accounts.account_key,
    cast(strftime(transactions.transaction_date, '%Y%m%d') as integer) as date_key,
    -- A second link to dim_date (a role-playing dimension): the day the reversal was booked.
    -- Set only while a settled transaction is REVERSED, so an invalid sequence (A9) never books a reversal.
    case when transactions.is_reversed
        then cast(strftime({{ myt_date('transactions.reversed_dt') }}, '%Y%m%d') as integer)
    end as reversal_date_key,
    accounts.customer_id,
    transactions.account_id,
    transactions.transaction_date,
    transactions.transaction_dt,
    transactions.opened_dt,
    transactions.approved_dt,
    transactions.completed_dt,
    transactions.settled_dt,
    transactions.reversed_dt,
    case when transactions.is_reversed then {{ myt_date('transactions.reversed_dt') }} end
        as reversal_date,
    transactions.current_status,
    transactions.is_settled,
    transactions.is_reversed,
    transactions.current_status = 'FAILED' as is_failed,
    transactions.current_status in ('OPEN', 'APPROVED') as is_in_flight,
    transactions.transaction_type,
    transactions.channel,
    transactions.currency,
    transactions.amount,
    -- What the customer paid, in the currency they paid in. The same as amount when no conversion happened.
    coalesce(transactions.original_currency, transactions.currency) as original_currency,
    coalesce(transactions.original_amount, transactions.amount) as original_amount,
    coalesce(transactions.original_currency <> transactions.currency, false) as is_cross_currency,
    transactions.fx_rate,
    transactions.fx_rate_status,
    transactions.fx_source_rate_date,
    transactions.amount_myr,
    -- Money in is positive and money out is negative, so totals can simply be added.
    case when transactions.transaction_type = 'DEBIT' then -transactions.amount_myr else transactions.amount_myr end
        as signed_amount_myr,
    transactions.dq_status,
    transactions.dq_issues,
    -- This run's time, so a rebuilt row, including a re-keyed one, always reaches the mart and publish.
    {{ run_ts() }} as updated_ts
from transactions
left join {{ ref('dim_account') }} as accounts
    on transactions.account_id = accounts.account_id
    and transactions.transaction_dt >= accounts.valid_from_dt
    and (transactions.transaction_dt < accounts.valid_to_dt or accounts.valid_to_dt is null)
left join {{ ref('dim_customer') }} as customers
    on accounts.customer_id = customers.customer_id
    and transactions.transaction_dt >= customers.valid_from_dt
    and (transactions.transaction_dt < customers.valid_to_dt or customers.valid_to_dt is null)
