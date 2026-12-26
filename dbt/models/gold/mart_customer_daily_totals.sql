{#
    Daily activity and MYR totals for each customer, across all of their accounts. Grain is
    one row per customer per day with any activity.

    Only SETTLED transactions count towards money totals. OPEN and APPROVED are shown as
    in flight, and FAILED as activity only.

    Reversals are booked ledger style, on the day they happened: the original day keeps its
    settlement, and the reversal day carries the opposite amount. A day can therefore have
    reversals and no transactions. booked_net_myr adds both together.

    Incremental: every day a changed transaction touches or used to touch is recalculated
    whole, for every customer, from the fact: its transaction date, the day of its REVERSED
    event (even when it is no longer REVERSED, so an undone reversal is removed from the day
    it was booked on), and any earlier date its events carried. Recalculating the whole day,
    and not only the current owner's row, means a transaction that moves to another day,
    account or owner (even a correction of the owner on the same account) leaves no old total
    behind. A customer-day left with no activity keeps a row of zeros. A full refresh drops
    such rows, and publish then deletes them from Iceberg.

    updated_ts is the newest change that caused the day to be recalculated, even when that
    change no longer counts for this customer. Publish sends rows newer than its cursor, so
    every recalculated day is published.
#}
{{ config(materialized='incremental', incremental_strategy='merge', unique_key='customer_day_key') }}

with changed_facts as (
    -- reversed_dt is kept after the status moves on, unlike reversal_date.
    select transaction_id, transaction_date, {{ myt_date('reversed_dt') }} as reversed_event_date, updated_ts
    from {{ ref('fact_transaction') }}
    {% if is_incremental() %}
    where updated_ts > (select coalesce(max(updated_ts), timestamptz '1970-01-01') from {{ this }})
    {% endif %}
),

-- Dates a changed transaction had before, read from its events: every transaction date it
-- carried and every day a reversal was booked. The day it left must be recalculated.
earlier_days as (
    select event_days.activity_date, changed_facts.updated_ts
    from (
        select transaction_id, {{ myt_date('transaction_dt') }} as activity_date
        from {{ ref('silver_transaction_events') }}
        where transaction_dt is not null
        union all
        select transaction_id, {{ myt_date('created_dt') }}
        from {{ ref('silver_transaction_events') }}
        where status = 'REVERSED' and created_dt is not null
    ) as event_days
    inner join changed_facts on event_days.transaction_id = changed_facts.transaction_id
),

changed_days as (
    select activity_date, max(updated_ts) as change_ts
    from (
        select transaction_date as activity_date, updated_ts from changed_facts
        union all
        select reversed_event_date, updated_ts from changed_facts where reversed_event_date is not null
        union all
        select activity_date, updated_ts from earlier_days
    ) as days_touched
    where activity_date is not null
    group by activity_date
),

-- Transactions, on the day they happened.
transaction_days as (
    select
        fact.customer_id,
        fact.transaction_date as activity_date,
        cast(count(*) as bigint) as transaction_count,
        cast(count(*) filter (where fact.is_settled) as bigint) as settled_count,
        cast(count(*) filter (where fact.is_in_flight) as bigint) as in_flight_count,
        cast(count(*) filter (where fact.is_failed) as bigint) as failed_count,
        cast(count(distinct fact.account_id) as bigint) as accounts_used,
        sum(fact.amount_myr) filter (where fact.is_settled and fact.transaction_type = 'CREDIT') as settled_credit_myr,
        sum(fact.amount_myr) filter (where fact.is_settled and fact.transaction_type = 'DEBIT') as settled_debit_myr,
        sum(fact.signed_amount_myr) filter (where fact.is_settled) as settled_net_myr,
        sum(fact.amount_myr) filter (where fact.is_settled) as settled_gross_myr,
        sum(fact.amount_myr) filter (where fact.is_in_flight) as in_flight_myr,
        sum(fact.amount_myr) filter (where fact.is_failed) as failed_myr,
        bool_or(fact.fx_rate_status = 'provisional') as has_provisional_fx,
        max(fact.updated_ts) as updated_ts
    from {{ ref('fact_transaction') }} as fact
    inner join changed_days on fact.transaction_date = changed_days.activity_date
    where fact.customer_id is not null
    group by fact.customer_id, fact.transaction_date
),

-- Reversals, on the day they were booked, at the original MYR amount with the opposite sign.
reversal_days as (
    select
        fact.customer_id,
        fact.reversal_date as activity_date,
        cast(count(*) as bigint) as reversed_count,
        sum(fact.amount_myr) as reversed_myr,
        sum(-fact.signed_amount_myr) as reversal_net_myr,
        bool_or(fact.fx_rate_status = 'provisional') as has_provisional_fx,
        max(fact.updated_ts) as updated_ts
    from {{ ref('fact_transaction') }} as fact
    inner join changed_days on fact.reversal_date = changed_days.activity_date
    where fact.is_reversed and fact.customer_id is not null
    group by fact.customer_id, fact.reversal_date
),

-- Every customer-day on a changed day: those with activity now, and, incrementally, those
-- already in the mart, so a customer-day that lost all its activity is overwritten with zeros.
customer_days as (
    select customer_id, activity_date from transaction_days
    union
    select customer_id, activity_date from reversal_days
    {% if is_incremental() %}
    union
    select existing.customer_id, existing.transaction_date
    from {{ this }} as existing
    inner join changed_days on existing.transaction_date = changed_days.activity_date
    {% endif %}
),

days as (
    select
        customer_days.customer_id,
        customer_days.activity_date as transaction_date,
        transaction_days.transaction_count,
        transaction_days.settled_count,
        transaction_days.in_flight_count,
        transaction_days.failed_count,
        transaction_days.accounts_used,
        transaction_days.settled_credit_myr,
        transaction_days.settled_debit_myr,
        transaction_days.settled_net_myr,
        transaction_days.settled_gross_myr,
        transaction_days.in_flight_myr,
        transaction_days.failed_myr,
        reversal_days.reversed_count,
        reversal_days.reversed_myr,
        reversal_days.reversal_net_myr,
        coalesce(transaction_days.has_provisional_fx, false) or coalesce(reversal_days.has_provisional_fx, false)
            as has_provisional_fx,
        -- The newest change behind this day, also when that change left this customer-day (an
        -- undone reversal, or a transaction that moved). It never runs ahead of the fact.
        greatest(transaction_days.updated_ts, reversal_days.updated_ts, changed_days.change_ts) as updated_ts
    from customer_days
    inner join changed_days on customer_days.activity_date = changed_days.activity_date
    left join transaction_days
        on customer_days.customer_id = transaction_days.customer_id
        and customer_days.activity_date = transaction_days.activity_date
    left join reversal_days
        on customer_days.customer_id = reversal_days.customer_id
        and customer_days.activity_date = reversal_days.activity_date
)

select
    customer_id || '|' || cast(transaction_date as varchar) as customer_day_key,
    customer_id,
    transaction_date,
    cast(strftime(transaction_date, '%Y%m%d') as integer) as date_key,
    coalesce(transaction_count, 0) as transaction_count,
    coalesce(settled_count, 0) as settled_count,
    coalesce(in_flight_count, 0) as in_flight_count,
    coalesce(failed_count, 0) as failed_count,
    coalesce(accounts_used, 0) as accounts_used,
    cast(coalesce(settled_credit_myr, 0) as decimal(18, 2)) as settled_credit_myr,
    cast(coalesce(settled_debit_myr, 0) as decimal(18, 2)) as settled_debit_myr,
    cast(coalesce(settled_net_myr, 0) as decimal(18, 2)) as settled_net_myr,
    cast(coalesce(settled_gross_myr, 0) as decimal(18, 2)) as settled_gross_myr,
    cast(coalesce(in_flight_myr, 0) as decimal(18, 2)) as in_flight_myr,
    cast(coalesce(failed_myr, 0) as decimal(18, 2)) as failed_myr,
    coalesce(reversed_count, 0) as reversed_count,
    cast(coalesce(reversed_myr, 0) as decimal(18, 2)) as reversed_myr,
    cast(coalesce(reversal_net_myr, 0) as decimal(18, 2)) as reversal_net_myr,
    -- The day's ledger total: settlements on this day plus reversals booked on this day.
    cast(coalesce(settled_net_myr, 0) + coalesce(reversal_net_myr, 0) as decimal(18, 2)) as booked_net_myr,
    has_provisional_fx,
    updated_ts
from days
