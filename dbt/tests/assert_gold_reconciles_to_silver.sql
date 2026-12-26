-- E1: gold must agree with silver, transaction by transaction and customer day by customer day.
--
-- 1. Every silver transaction is in the fact once, with the same MYR amount and the same money
--    flags. Money moves only for SETTLED, or REVERSED straight after a SETTLED state, so a
--    reversal that follows a failure (A9) is neither settled nor reversed.
-- 2. Every mart row has every count and MYR total that the fact gives for that customer and
--    day, recalculated here in full: counts, accounts used, credit, debit, net and gross
--    settled MYR, in-flight and failed MYR, reversals and booked net. Settlements count on
--    the transaction date, and reversals on the day they were booked. A row of zeros is
--    allowed for a day that lost all its activity in an incremental run.
with silver as (
    select
        transaction_id,
        amount_myr,
        current_status = 'SETTLED' or is_reversal_of_settled as is_settled,
        is_reversal_of_settled as is_reversed
    from {{ ref('silver_transactions') }}
),

fact as (
    select * from {{ ref('fact_transaction') }}
),

transaction_problems as (
    select
        coalesce(silver.transaction_id, fact.transaction_id) as problem_key,
        'transaction' as problem_level
    from silver
    full outer join fact on silver.transaction_id = fact.transaction_id
    where silver.transaction_id is null
        or fact.transaction_id is null
        or silver.amount_myr is distinct from fact.amount_myr
        or silver.is_settled is distinct from fact.is_settled
        or silver.is_reversed is distinct from fact.is_reversed
),

transaction_days as (
    select
        customer_id,
        transaction_date as activity_date,
        count(*) as transaction_count,
        count(*) filter (where is_settled) as settled_count,
        count(*) filter (where is_in_flight) as in_flight_count,
        count(*) filter (where is_failed) as failed_count,
        count(distinct account_id) as accounts_used,
        coalesce(sum(amount_myr) filter (where is_settled and transaction_type = 'CREDIT'), 0) as settled_credit_myr,
        coalesce(sum(amount_myr) filter (where is_settled and transaction_type = 'DEBIT'), 0) as settled_debit_myr,
        coalesce(sum(signed_amount_myr) filter (where is_settled), 0) as settled_net_myr,
        coalesce(sum(amount_myr) filter (where is_settled), 0) as settled_gross_myr,
        coalesce(sum(amount_myr) filter (where is_in_flight), 0) as in_flight_myr,
        coalesce(sum(amount_myr) filter (where is_failed), 0) as failed_myr
    from fact
    where customer_id is not null
    group by customer_id, transaction_date
),

reversal_days as (
    select
        customer_id,
        reversal_date as activity_date,
        count(*) as reversed_count,
        coalesce(sum(amount_myr), 0) as reversed_myr,
        coalesce(sum(-signed_amount_myr), 0) as reversal_net_myr
    from fact
    where is_reversed and customer_id is not null
    group by customer_id, reversal_date
),

expected as (
    select
        coalesce(t.customer_id, r.customer_id) as customer_id,
        coalesce(t.activity_date, r.activity_date) as activity_date,
        coalesce(t.transaction_count, 0) as transaction_count,
        coalesce(t.settled_count, 0) as settled_count,
        coalesce(t.in_flight_count, 0) as in_flight_count,
        coalesce(t.failed_count, 0) as failed_count,
        coalesce(t.accounts_used, 0) as accounts_used,
        coalesce(t.settled_credit_myr, 0) as settled_credit_myr,
        coalesce(t.settled_debit_myr, 0) as settled_debit_myr,
        coalesce(t.settled_net_myr, 0) as settled_net_myr,
        coalesce(t.settled_gross_myr, 0) as settled_gross_myr,
        coalesce(t.in_flight_myr, 0) as in_flight_myr,
        coalesce(t.failed_myr, 0) as failed_myr,
        coalesce(r.reversed_count, 0) as reversed_count,
        coalesce(r.reversed_myr, 0) as reversed_myr,
        coalesce(r.reversal_net_myr, 0) as reversal_net_myr,
        coalesce(t.settled_net_myr, 0) + coalesce(r.reversal_net_myr, 0) as booked_net_myr
    from transaction_days as t
    full outer join reversal_days as r
        on t.customer_id = r.customer_id
        and t.activity_date = r.activity_date
),

mart as (
    select * from {{ ref('mart_customer_daily_totals') }}
),

day_problems as (
    select
        coalesce(expected.customer_id, mart.customer_id) || '|'
            || cast(coalesce(expected.activity_date, mart.transaction_date) as varchar) as problem_key,
        'customer_day' as problem_level
    from expected
    full outer join mart
        on expected.customer_id = mart.customer_id
        and expected.activity_date = mart.transaction_date
    where (expected.customer_id is null
            and (mart.transaction_count is distinct from 0
                 or mart.settled_count is distinct from 0
                 or mart.in_flight_count is distinct from 0
                 or mart.failed_count is distinct from 0
                 or mart.accounts_used is distinct from 0
                 or mart.settled_credit_myr is distinct from 0
                 or mart.settled_debit_myr is distinct from 0
                 or mart.settled_net_myr is distinct from 0
                 or mart.settled_gross_myr is distinct from 0
                 or mart.in_flight_myr is distinct from 0
                 or mart.failed_myr is distinct from 0
                 or mart.reversed_count is distinct from 0
                 or mart.reversed_myr is distinct from 0
                 or mart.reversal_net_myr is distinct from 0
                 or mart.booked_net_myr is distinct from 0))
        or (expected.customer_id is not null and mart.customer_id is null)
        -- A matched customer-day: every total must agree, and NULL counts as a difference.
        or (expected.customer_id is not null and mart.customer_id is not null and (
            expected.transaction_count is distinct from mart.transaction_count
            or expected.settled_count is distinct from mart.settled_count
            or expected.in_flight_count is distinct from mart.in_flight_count
            or expected.failed_count is distinct from mart.failed_count
            or expected.accounts_used is distinct from mart.accounts_used
            or expected.settled_credit_myr is distinct from mart.settled_credit_myr
            or expected.settled_debit_myr is distinct from mart.settled_debit_myr
            or expected.settled_net_myr is distinct from mart.settled_net_myr
            or expected.settled_gross_myr is distinct from mart.settled_gross_myr
            or expected.in_flight_myr is distinct from mart.in_flight_myr
            or expected.failed_myr is distinct from mart.failed_myr
            or expected.reversed_count is distinct from mart.reversed_count
            or expected.reversed_myr is distinct from mart.reversed_myr
            or expected.reversal_net_myr is distinct from mart.reversal_net_myr
            or expected.booked_net_myr is distinct from mart.booked_net_myr
        ))
)

select * from transaction_problems
union all
select * from day_problems
