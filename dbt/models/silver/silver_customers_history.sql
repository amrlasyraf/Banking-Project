{#
    Customer history (SCD Type 2): one row for each version of a customer, with the period
    it was true for. Rebuilt on every run from all loaded batches, because the table is small.
#}
with loaded_batches as (
    select batch_id, loaded_ts
    from {{ source('control', 'batch_log') }}
    where source = 'core_banking' and status = 'loaded'
),

typed as (
    select
        bronze_rows.customer_id,
        bronze_rows.full_name,
        bronze_rows.email,
        bronze_rows.phone,
        try_cast(bronze_rows.birth_date as date) as birth_date,
        bronze_rows.state,
        bronze_rows.segment,
        try_cast(bronze_rows.created_dt as timestamptz) as created_dt,
        try_cast(bronze_rows.modified_dt as timestamptz) as modified_dt,
        bronze_rows.batch_id,
        cast(bronze_rows.ingestion_ts as timestamptz) as ingestion_ts,
        loaded_batches.loaded_ts
    from {{ source('bronze', 'customers') }} as bronze_rows
    inner join loaded_batches on bronze_rows.batch_id = loaded_batches.batch_id
),

-- B6: the same version can arrive twice through the extract overlap. Only one copy is kept.
versions as (
    select
        *,
        coalesce(modified_dt, created_dt) as version_dt,
        count(distinct hash(full_name, email, phone, birth_date, state, segment)) over (
            partition by customer_id, coalesce(modified_dt, created_dt)
        ) as distinct_copies
    from typed
    qualify row_number() over (
        partition by customer_id, coalesce(modified_dt, created_dt)
        order by loaded_ts desc, ingestion_ts desc
    ) = 1
),

checked as (
    select
        *,
        {{ join_issues([
            "case when customer_id is null then 'B1_null_customer_id' end"
        ]) }} as critical_issues,
        {{ join_issues([
            "case when email is null or not regexp_full_match(email, '[^@ ]+@[^@ ]+[.][^@ ]+') then 'B2_invalid_email' end",
            "case when birth_date is null or birth_date > " ~ business_today() ~ " or date_sub('year', birth_date, " ~ business_today() ~ ") not between 18 and 120 then 'B3_invalid_birth_date' end",
            "case when distinct_copies > 1 then 'B6_conflicting_copies' end"
        ]) }} as warning_issues
    from versions
),

usable as (
    select
        *,
        lead(version_dt) over (partition by customer_id order by version_dt) as next_version_dt,
        row_number() over (partition by customer_id order by version_dt) as version_number
    from checked
    where critical_issues is null
)

select
    md5(customer_id || '|' || cast(version_dt as varchar)) as customer_version_id,
    customer_id,
    full_name,
    email,
    phone,
    birth_date,
    state,
    segment,
    created_dt,
    modified_dt,
    -- The first version starts when the customer was created, so older activity still finds it.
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
    md5(coalesce(customer_id, 'null') || '|' || cast(version_dt as varchar)) as customer_version_id,
    customer_id,
    full_name,
    email,
    phone,
    birth_date,
    state,
    segment,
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
