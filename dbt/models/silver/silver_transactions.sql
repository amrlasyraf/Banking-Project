{#
    One row per transaction, showing its latest status and its value in MYR.

    The latest status is the event with the newest created_dt, then the newest ingestion_ts.
    There is no status ranking.

    Lifecycle: OPEN -> APPROVED -> SETTLED or FAILED. A SETTLED transaction can later be
    REVERSED. The reversal keeps the original FX rate, so the two net to zero in MYR.

    Money moves only when the latest status is SETTLED, or REVERSED straight after a SETTLED
    state. A REVERSED that follows a failure (A9) moves no money. reversed_dt is the first
    reversal after the last settlement: a repeated REVERSED keeps the original day, and a
    transaction reversed, undone and reversed again uses the newest reversal.

    MYR conversion uses the account's currency. By the source contract, amount is always in
    the account's currency, so when the event's currency label disagrees (A7) the label is
    the error. currency is therefore the account's currency, reported_currency keeps the
    label as received, and the row is flagged for review.

    Incremental: only two kinds of transaction are recalculated on each run.
      1. Those with new events.
      2. Those whose FX rate or account version no longer gives the same result: a rate that
         changed, disappeared or now comes from another day, or a back-dated account change
         (currency or CLOSED status).
#}
{{ config(materialized='incremental', incremental_strategy='merge', unique_key='transaction_id') }}

with events as (
    select * from {{ ref('silver_transaction_events') }}
    where dq_status <> 'rejected'
),

fx_rates as (
    select * from {{ ref('silver_fx_rates_daily') }}
),

new_event_ids as (
    select distinct transaction_id
    from events
    {% if is_incremental() %}
    where updated_ts > (select coalesce(max(last_event_updated_ts), timestamptz '1970-01-01') from {{ this }})
    {% endif %}
),

-- A left join, so a rate that disappeared also counts as a change: the transaction is
-- recalculated with no rate, and the missing-amount test stops the run.
restated_ids as (
    {% if is_incremental() %}
    select existing.transaction_id
    from {{ this }} as existing
    left join {{ ref('silver_accounts_history') }} as account_version
        on existing.account_id = account_version.account_id
        and account_version.dq_status <> 'rejected'
        and existing.transaction_dt >= account_version.valid_from_dt
        and (existing.transaction_dt < account_version.valid_to_dt or account_version.valid_to_dt is null)
    left join fx_rates
        on coalesce(account_version.currency, existing.reported_currency) = fx_rates.currency_code
        and existing.transaction_date = fx_rates.rate_date
    where existing.fx_rate is distinct from fx_rates.fx_rate
        or existing.fx_rate_status is distinct from fx_rates.fx_rate_status
        or existing.fx_source_rate_date is distinct from fx_rates.source_rate_date
        or existing.currency is distinct from coalesce(account_version.currency, existing.reported_currency)
        or existing.is_on_closed_account is distinct from coalesce(account_version.account_status = 'CLOSED', false)
        or existing.has_currency_mismatch is distinct from coalesce(existing.reported_currency <> account_version.currency, false)
    {% else %}
    select cast(null as varchar) as transaction_id where false
    {% endif %}
),

touched_ids as (
    select transaction_id from new_event_ids
    union
    select transaction_id from restated_ids
),

-- Every valid event of a touched transaction is read, because events can arrive out of order.
touched_events as (
    select
        events.*,
        case events.status when 'OPEN' then 1 when 'APPROVED' then 2 when 'REVERSED' then 4 else 3 end as status_step
    from events
    inner join touched_ids on events.transaction_id = touched_ids.transaction_id
),

sequenced as (
    select
        *,
        lag(status_step) over event_order as previous_step,
        lag(status) over event_order as previous_status,
        row_number() over event_order as event_seq
    from touched_events
    window event_order as (partition by transaction_id order by created_dt, ingestion_ts, event_id)
),

-- The position of the newest event that is not REVERSED. Only a reversal after it counts.
with_last_state as (
    select
        *,
        coalesce(max(event_seq) filter (where status <> 'REVERSED') over (partition by transaction_id), 0)
            as last_state_seq
    from sequenced
),

lifecycle as (
    select
        transaction_id,
        min(created_dt) filter (where status = 'OPEN') as opened_dt,
        min(created_dt) filter (where status = 'APPROVED') as approved_dt,
        min(created_dt) filter (where status in ('SETTLED', 'FAILED')) as completed_dt,
        min(created_dt) filter (where status = 'SETTLED') as settled_dt,
        -- The first reversal after the last settlement. A repeated REVERSED (A10) keeps the
        -- original reversal day; a reversal undone and booked again moves to the new one.
        -- After an undo there is none, so the newest reversal is kept, and the mart can still
        -- recalculate the day it was booked on.
        coalesce(
            min(created_dt) filter (where status = 'REVERSED' and event_seq > last_state_seq),
            max(created_dt) filter (where status = 'REVERSED')
        ) as reversed_dt,
        -- The state a REVERSED event reverses: the newest status that is not REVERSED.
        arg_max(status, event_seq) filter (where status <> 'REVERSED') as status_before_reversal,
        max(updated_ts) as last_event_updated_ts,
        count(*) as event_count,
        count(*) > count(distinct status) as has_duplicate_status,             -- A10
        coalesce(bool_or(
            previous_step > status_step
            or (previous_step = 3 and status_step = 3 and previous_status <> status)
            -- Only a settled transaction can be reversed. A repeated REVERSED is A10, not A9.
            or (status = 'REVERSED' and coalesce(previous_status, '') not in ('SETTLED', 'REVERSED'))
        ), false) as has_invalid_transition,                                   -- A9
        bool_or(dq_status = 'flagged') as has_flagged_event
    from with_last_state
    group by transaction_id
),

latest_event as (
    select *
    from touched_events
    qualify row_number() over (
        partition by transaction_id
        order by created_dt desc, ingestion_ts desc, event_id desc
    ) = 1
),

joined as (
    select
        latest_event.transaction_id,
        latest_event.account_id,
        latest_event.transaction_dt,
        {{ myt_date('latest_event.transaction_dt') }} as transaction_date,
        latest_event.status as current_status,
        latest_event.transaction_type,
        latest_event.channel,
        latest_event.amount,
        coalesce(account_version.currency, latest_event.currency) as currency,
        latest_event.currency as reported_currency,
        latest_event.original_amount,
        latest_event.original_currency,
        latest_event.description,
        lifecycle.opened_dt,
        lifecycle.approved_dt,
        lifecycle.completed_dt,
        lifecycle.settled_dt,
        lifecycle.reversed_dt,
        coalesce(latest_event.status = 'REVERSED' and lifecycle.status_before_reversal = 'SETTLED', false)
            as is_reversal_of_settled,
        lifecycle.event_count,
        lifecycle.has_duplicate_status,
        lifecycle.has_invalid_transition,
        lifecycle.has_flagged_event,
        lifecycle.last_event_updated_ts,
        fx_rates.fx_rate,
        fx_rates.fx_rate_status,
        fx_rates.source_rate_date as fx_source_rate_date,
        coalesce(account_version.account_status = 'CLOSED', false) as is_on_closed_account,    -- A13
        coalesce(latest_event.currency <> account_version.currency, false) as has_currency_mismatch  -- A7
    from latest_event
    inner join lifecycle on latest_event.transaction_id = lifecycle.transaction_id
    left join {{ ref('silver_accounts_history') }} as account_version
        on latest_event.account_id = account_version.account_id
        and account_version.dq_status <> 'rejected'
        and latest_event.transaction_dt >= account_version.valid_from_dt
        and (latest_event.transaction_dt < account_version.valid_to_dt or account_version.valid_to_dt is null)
    -- The account's currency decides the rate (see A7 above). The event's label is the fallback.
    left join fx_rates
        on coalesce(account_version.currency, latest_event.currency) = fx_rates.currency_code
        and {{ myt_date('latest_event.transaction_dt') }} = fx_rates.rate_date
)

select
    transaction_id,
    account_id,
    transaction_dt,
    transaction_date,
    current_status,
    transaction_type,
    channel,
    amount,
    currency,
    reported_currency,
    original_amount,
    original_currency,
    description,
    opened_dt,
    approved_dt,
    completed_dt,
    settled_dt,
    reversed_dt,
    is_reversal_of_settled,
    event_count,
    fx_rate,
    fx_rate_status,
    fx_source_rate_date,
    cast(round(amount * fx_rate, 2) as decimal(18, 2)) as amount_myr,
    has_duplicate_status,
    has_invalid_transition,
    is_on_closed_account,
    has_currency_mismatch,
    case
        when has_flagged_event or has_duplicate_status or has_invalid_transition or is_on_closed_account
            or has_currency_mismatch
            then 'flagged'
        else 'valid'
    end as dq_status,
    {{ join_issues([
        "case when has_currency_mismatch then 'A7_currency_mismatch' end",
        "case when has_invalid_transition then 'A9_invalid_status_transition' end",
        "case when has_duplicate_status then 'A10_duplicate_status_event' end",
        "case when has_flagged_event then 'A12_created_before_transaction' end",
        "case when is_on_closed_account then 'A13_closed_account' end"
    ]) }} as dq_issues,
    last_event_updated_ts,
    {{ run_ts() }} as updated_ts
from joined
