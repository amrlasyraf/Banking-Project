{# Account dimension. Grain is one row per account version (SCD Type 2). #}
select
    account_version_id as account_key,
    account_id,
    customer_id,
    account_type,
    currency as account_currency,
    account_status,
    created_dt as account_opened_dt,
    valid_from_dt,
    valid_to_dt,
    is_current,
    updated_ts
from {{ ref('silver_accounts_history') }}
where dq_status <> 'rejected'
