-- D5: the newest source event is too old, which points to a stalled source or extract. This one only warns.
{{ config(severity='warn') }}

select newest_created_dt
from (select max(created_dt) as newest_created_dt from {{ ref('silver_transaction_events') }}) as newest
where newest_created_dt < now() - to_hours({{ var('source_lag_warn_hours') }})
