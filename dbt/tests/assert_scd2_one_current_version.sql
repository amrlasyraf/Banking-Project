-- B8: every customer and account must have exactly one current version.
select 'customer' as record_type, customer_id as record_id
from {{ ref('silver_customers_history') }}
where dq_status <> 'rejected'
group by customer_id
having count(*) filter (where is_current) <> 1

union all

select 'account', account_id
from {{ ref('silver_accounts_history') }}
where dq_status <> 'rejected'
group by account_id
having count(*) filter (where is_current) <> 1
