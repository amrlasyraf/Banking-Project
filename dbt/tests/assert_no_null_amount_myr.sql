-- A singular test passes when this query returns no rows.
-- Every usable transaction must have a value in MYR.
select transaction_id, currency, transaction_date
from {{ ref('silver_transactions') }}
where amount_myr is null
