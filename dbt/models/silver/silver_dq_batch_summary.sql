{#
    Data-quality scorecard: one row per core-banking batch.
    It answers "what arrived, what was kept, what was rejected and why".
#}
with batches as (
    select batch_id, window_start, window_end, is_manual, loaded_ts
    from {{ source('control', 'batch_log') }}
    where source = 'core_banking' and status = 'loaded'
),

events as (
    select
        *,
        -- A10: the same status repeated for one transaction under a different event ID.
        dq_status <> 'rejected' and row_number() over (
            partition by transaction_id, status, dq_status = 'rejected'
            order by created_dt, event_id
        ) > 1 as is_duplicate_status
    from {{ ref('silver_transaction_events') }}
),

-- Each bronze row is compared with the batch where its event was first received.
bronze_rows as (
    select
        bronze.batch_id,
        count(*) as bronze_rows,
        count(*) filter (where events.batch_id = bronze.batch_id) as new_events,
        count(*) filter (where events.batch_id <> bronze.batch_id) as overlap_copies     -- D8
    from {{ source('bronze', 'transactions') }} as bronze
    inner join batches on bronze.batch_id = batches.batch_id
    left join events on bronze.event_id = events.event_id
    group by bronze.batch_id
),

event_counts as (
    select
        batch_id,
        count(*) filter (where dq_status = 'valid' and not is_duplicate_status) as valid_events,
        count(*) filter (where dq_status = 'flagged' and not is_duplicate_status) as flagged_events,
        count(*) filter (where dq_status = 'rejected') as rejected_events,
        count(*) filter (where is_duplicate_status) as duplicate_status_events
    from events
    group by batch_id
),

issue_counts as (
    select batch_id, issue, count(*) as issue_count
    from (
        select batch_id, unnest(string_split(dq_issues, ',')) as issue
        from events
        where dq_issues is not null
    ) as issues
    group by batch_id, issue
),

issue_breakdown as (
    select batch_id, cast(json_group_object(issue, issue_count) as varchar) as issue_breakdown
    from issue_counts
    group by batch_id
),

combined as (
    select
        batches.batch_id,
        batches.window_start,
        batches.window_end,
        batches.is_manual,
        batches.loaded_ts,
        coalesce(bronze_rows.bronze_rows, 0) as bronze_rows,
        coalesce(bronze_rows.new_events, 0) as new_events,
        coalesce(bronze_rows.overlap_copies, 0) as overlap_copies,
        coalesce(event_counts.valid_events, 0) as valid_events,
        coalesce(event_counts.flagged_events, 0) as flagged_events,
        coalesce(event_counts.rejected_events, 0) as rejected_events,
        coalesce(event_counts.duplicate_status_events, 0) as duplicate_status_events,
        issue_breakdown.issue_breakdown
    from batches
    left join bronze_rows on batches.batch_id = bronze_rows.batch_id
    left join event_counts on batches.batch_id = event_counts.batch_id
    left join issue_breakdown on batches.batch_id = issue_breakdown.batch_id
)

select
    batch_id,
    window_start,
    window_end,
    is_manual,
    loaded_ts,
    cast(bronze_rows as bigint) as bronze_rows,
    cast(new_events as bigint) as new_events,
    cast(overlap_copies as bigint) as overlap_copies,
    cast(valid_events as bigint) as valid_events,
    cast(flagged_events as bigint) as flagged_events,
    cast(rejected_events as bigint) as rejected_events,
    cast(duplicate_status_events as bigint) as duplicate_status_events,
    cast(rejected_events as bigint) as critical_issue_count,
    cast(flagged_events + duplicate_status_events as bigint) as warning_issue_count,
    issue_breakdown,
    bronze_rows = 0 as is_empty_batch,     -- D6
    coalesce(
        abs(bronze_rows / nullif(avg(bronze_rows) over trailing_batches, 0) - 1) * 100 > {{ var('volume_anomaly_pct') }},
        false
    ) as is_volume_anomaly,                -- D7
    {{ run_ts() }} as updated_ts
from combined
window trailing_batches as (order by window_end rows between 7 preceding and 1 preceding)
