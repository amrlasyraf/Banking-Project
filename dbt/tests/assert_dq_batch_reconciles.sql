-- D3: every row received must be accounted for, so no row can disappear unnoticed.
select batch_id, bronze_rows, new_events, overlap_copies,
       valid_events, flagged_events, rejected_events, duplicate_status_events
from {{ ref('silver_dq_batch_summary') }}
where bronze_rows <> new_events + overlap_copies
   or new_events <> valid_events + flagged_events + rejected_events + duplicate_status_events
