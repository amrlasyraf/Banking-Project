-- B7: two versions of one record may not be valid at the same moment.
-- An overlap would duplicate fact rows when joining to the dimensions.
with versions as (
    select 'customer' as record_type, customer_id as record_id, valid_from_dt, valid_to_dt
    from {{ ref('silver_customers_history') }}
    where dq_status <> 'rejected'
    union all
    select 'account', account_id, valid_from_dt, valid_to_dt
    from {{ ref('silver_accounts_history') }}
    where dq_status <> 'rejected'
)

select earlier.record_type, earlier.record_id
from versions as earlier
inner join versions as later
    on earlier.record_type = later.record_type
    and earlier.record_id = later.record_id
    and earlier.valid_from_dt < later.valid_from_dt
    and (earlier.valid_to_dt is null or earlier.valid_to_dt > later.valid_from_dt)
