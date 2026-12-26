{#
    Every transaction status event, typed and checked. Nothing is deleted: a bad row stays
    here with its reason, and later models simply skip rows marked rejected.

    Incremental means dbt adds only new rows instead of rebuilding the table. An event never
    changes at the source, so the first copy received is kept and overlap copies are ignored.
#}
{{ config(materialized='incremental', incremental_strategy='merge', unique_key='event_id') }}

with new_batches as (
    select batch_id, loaded_ts as batch_loaded_ts
    from {{ source('control', 'batch_log') }}
    where source = 'core_banking'
      and status = 'loaded'
    {% if is_incremental() %}
      -- >= so a batch loaded at the same instant as the last one is not skipped. Events
      -- already here are removed by the anti join below.
      and loaded_ts >= (select coalesce(max(batch_loaded_ts), timestamptz '1970-01-01') from {{ this }})
    {% endif %}
),

bronze as (
    select bronze_rows.*, new_batches.batch_loaded_ts
    from {{ source('bronze', 'transactions') }} as bronze_rows
    inner join new_batches on bronze_rows.batch_id = new_batches.batch_id
    {% if is_incremental() %}
    anti join {{ this }} as existing on bronze_rows.event_id = existing.event_id
    {% endif %}
    qualify row_number() over (
        partition by bronze_rows.event_id
        order by new_batches.batch_loaded_ts, bronze_rows.ingestion_ts
    ) = 1
),

typed as (
    select
        event_id,
        transaction_id,
        account_id,
        status,
        transaction_type,
        channel,
        currency,
        original_currency,
        description,
        amount as amount_text,
        original_amount as original_amount_text,
        transaction_dt as transaction_dt_text,
        created_dt as created_dt_text,
        try_cast(amount as decimal(18, 2)) as amount,
        try_cast(original_amount as decimal(18, 2)) as original_amount,
        try_cast(transaction_dt as timestamptz) as transaction_dt,
        try_cast(created_dt as timestamptz) as created_dt,
        batch_id,
        cast(ingestion_ts as timestamptz) as ingestion_ts,
        batch_loaded_ts
    from bronze
),

checked as (
    select
        *,
        -- Critical issues reject the row. Check codes match the data-quality list in the README.
        {{ join_issues([
            "case when transaction_id is null then 'A1_null_transaction_id' end",
            "case when account_id is null then 'A2_null_account_id' end",
            "case when amount_text is null then 'A4_null_amount' end",
            "case when amount <= 0 then 'A5_non_positive_amount' end",
            "case when currency is null or currency not in " ~ sql_list(var('accepted_currencies')) ~ " then 'A6_unknown_currency' end",
            "case when original_currency not in " ~ sql_list(var('accepted_currencies')) ~ " then 'A6_unknown_original_currency' end",
            "case when original_amount <= 0 then 'A5_non_positive_original_amount' end",
            "case when (original_amount_text is null) <> (original_currency is null) then 'A15_incomplete_original_amount' end",
            "case when status is null or status not in " ~ sql_list(var('accepted_statuses')) ~ " then 'A8_unknown_status' end",
            "case when transaction_dt > ingestion_ts + to_minutes(" ~ var('future_tolerance_minutes') ~ ") then 'A11_future_transaction' end",
            "case when (amount_text is not null and amount is null) or (original_amount_text is not null and original_amount is null) or transaction_dt is null or created_dt is null then 'A14_unreadable_value' end",
            "case when transaction_type is null or transaction_type not in " ~ sql_list(var('accepted_transaction_types')) ~ " then 'A16_unknown_transaction_type' end"
        ]) }} as critical_issues,
        -- Warnings keep the row and count it.
        {{ join_issues([
            "case when created_dt < transaction_dt then 'A12_created_before_transaction' end"
        ]) }} as warning_issues
    from typed
)

select
    event_id,
    transaction_id,
    account_id,
    transaction_dt,
    status,
    transaction_type,
    channel,
    amount,
    currency,
    original_amount,
    original_currency,
    description,
    created_dt,
    case
        when critical_issues is not null then 'rejected'
        when warning_issues is not null then 'flagged'
        else 'valid'
    end as dq_status,
    {{ join_issues(['critical_issues', 'warning_issues']) }} as dq_issues,
    batch_id,
    ingestion_ts,
    batch_loaded_ts,
    {{ run_ts() }} as updated_ts
from checked
