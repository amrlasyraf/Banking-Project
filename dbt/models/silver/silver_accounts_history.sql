{#
    Account history (SCD Type 2): one row for each version of an account, with the period
    it was true for. Rebuilt on every run from all loaded batches, because the table is small.
#}
with loaded_batches as (
    select batch_id, loaded_ts
    from {{ source('control', 'batch_log') }}
    where source = 'core_banking' and status = 'loaded'
),

typed as (
    select
        bronze_rows.account_id,
        bronze_rows.customer_id,
        bronze_rows.account_type,
        bronze_rows.currency,
        bronze_rows.account_status,
        try_cast(bronze_rows.created_dt as timestamptz) as created_dt,
        try_cast(bronze_rows.modified_dt as timestamptz) as modified_dt,
        bronze_rows.batch_id,
        cast(bronze_rows.ingestion_ts as timestamptz) as ingestion_ts,
        loaded_batches.loaded_ts
    from {{ source('bronze', 'accounts') }} as bronze_rows
    inner join loaded_batches on bronze_rows.batch_id = loaded_batches.batch_id
),

-- B6: the same version can arrive twice through the extract overlap. Only one copy is kept.
versions as (
    select
        *,
        coalesce(modified_dt, created_dt) as version_dt,
        count(distinct hash(customer_id, account_type, currency, account_status)) over (
            partition by account_id, coalesce(modified_dt, created_dt)
        ) as distinct_copies
    from typed
    qualify row_number() over (
        partition by account_id, coalesce(modified_dt, created_dt)
        order by loaded_ts desc, ingestion_ts desc
    ) = 1
),

checked as (
    select
        *,
        {{ join_issues([
            "case when account_id is null then 'B1_null_account_id' end",
            "case when account_type is null or account_type not in " ~ sql_list(var('accepted_account_types')) ~ " then 'B5_invalid_account_type' end",
            "case when account_status is null or account_status not in " ~ sql_list(var('accepted_account_statuses')) ~ " then 'B5_invalid_account_status' end",
            "case when currency is null or currency not in " ~ sql_list(var('accepted_currencies')) ~ " then 'B5_invalid_currency' end"
        ]) }} as critical_issues,
        {{ join_issues([
            "case when distinct_copies > 1 then 'B6_conflicting_copies' end"
        ]) }} as warning_issues
    from versions
),

usable as (
    select
        *,
        lead(version_dt) over (partition by account_id order by version_dt) as next_version_dt,
        row_number() over (partition by account_id order by version_dt) as version_number
    from checked
    where critical_issues is null
)

select
    md5(account_id || '|' || cast(version_dt as varchar)) as account_version_id,
    account_id,
    customer_id,
    account_type,
    currency,
    account_status,
    created_dt,
    modified_dt,
    -- The first version starts when the account was opened, so older activity still finds it.
    case when version_number = 1 then created_dt else version_dt end as valid_from_dt,
    next_version_dt as valid_to_dt,
    next_version_dt is null as is_current,
    case when warning_issues is not null then 'flagged' else 'valid' end as dq_status,
    warning_issues as dq_issues,
    batch_id,
    ingestion_ts,
    {{ run_ts() }} as updated_ts
from usable

union all

-- Rejected rows stay visible for investigation, but belong to no validity period.
select
    md5(coalesce(account_id, 'null') || '|' || cast(version_dt as varchar)) as account_version_id,
    account_id,
    customer_id,
    account_type,
    currency,
    account_status,
    created_dt,
    modified_dt,
    cast(null as timestamptz) as valid_from_dt,
    cast(null as timestamptz) as valid_to_dt,
    false as is_current,
    'rejected' as dq_status,
    {{ join_issues(['critical_issues', 'warning_issues']) }} as dq_issues,
    batch_id,
    ingestion_ts,
    {{ run_ts() }} as updated_ts
from checked
where critical_issues is not null
