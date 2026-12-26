{#
    One MYR rate per currency for every calendar day.

    BNM publishes no rate at weekends or on public holidays, so those days carry the last
    published rate forward. A rate is 'final' when it can no longer change, and 'provisional'
    when a later BNM rate could still replace it. Transactions on a provisional rate are
    recalculated automatically once the final rate arrives.
#}
with loaded_batches as (
    select batch_id, loaded_ts
    from {{ source('control', 'batch_log') }}
    where source = 'bnm_fx' and status = 'loaded'
),

-- BNM rates are re-fetched on every run, so only the newest copy of each rate is used.
latest_rates as (
    select
        rates.currency_code,
        try_cast(rates.rate_date as date) as rate_date,
        try_cast(rates.unit as integer) as unit,
        try_cast(rates.middle_rate as decimal(18, 6)) as middle_rate,
        try_cast(rates.buying_rate as decimal(18, 6)) as buying_rate,
        try_cast(rates.selling_rate as decimal(18, 6)) as selling_rate
    from {{ source('bronze', 'fx_rates') }} as rates
    inner join loaded_batches on rates.batch_id = loaded_batches.batch_id
    qualify row_number() over (
        partition by rates.currency_code, rates.rate_date
        order by loaded_batches.loaded_ts desc, rates.ingestion_ts desc
    ) = 1
),

-- C1: use the middle rate, or the average of buying and selling when it is missing.
-- JPY is quoted per 100 units, so dividing by unit always gives the rate for one unit.
usable_rates as (
    select
        currency_code,
        rate_date,
        cast(coalesce(middle_rate, (buying_rate + selling_rate) / 2) / unit as decimal(18, 8)) as own_rate,
        middle_rate is null as used_average_rate
    from latest_rates
    -- C2: a rate that is zero or negative, or has an unreadable date or unit, is not used. That
    -- day carries the last good rate forward, and C3 stops the build if this lasts over 7 days.
    -- The rate stays in bronze as received.
    where coalesce(middle_rate, (buying_rate + selling_rate) / 2) > 0
      and unit > 0
      and rate_date is not null
),

calendar as (
    select cast(day as date) as rate_date
    from (select min(rate_date) as first_date from usable_rates) as bounds,
        unnest(generate_series(
            cast(bounds.first_date as timestamp),
            cast({{ business_today() }} as timestamp),
            interval 1 day
        )) as days(day)
),

currency_days as (
    select currencies.currency_code, calendar.rate_date
    from (select distinct currency_code from usable_rates) as currencies
    cross join calendar
),

filled as (
    select
        currency_days.currency_code,
        currency_days.rate_date,
        usable_rates.own_rate,
        coalesce(usable_rates.used_average_rate, false) as used_average_rate,
        last_value(usable_rates.own_rate ignore nulls) over carried_forward as fx_rate,
        last_value(usable_rates.rate_date ignore nulls) over carried_forward as source_rate_date,
        first_value(usable_rates.rate_date ignore nulls) over later_days as next_rate_date
    from currency_days
    left join usable_rates
        on currency_days.currency_code = usable_rates.currency_code
        and currency_days.rate_date = usable_rates.rate_date
    window
        carried_forward as (
            partition by currency_days.currency_code order by currency_days.rate_date
            rows between unbounded preceding and current row
        ),
        later_days as (
            partition by currency_days.currency_code order by currency_days.rate_date
            rows between 1 following and unbounded following
        )
),

classified as (
    select
        currency_code,
        rate_date,
        fx_rate,
        source_rate_date,
        date_diff('day', source_rate_date, rate_date) as days_stale,
        own_rate is null as is_forward_filled,
        used_average_rate,
        case
            when own_rate is not null then 'final'
            when next_rate_date is not null then 'final'   -- A later rate exists, so this gap was a holiday.
            when dayofweek(rate_date) in (0, 6)
                and dayofweek(source_rate_date) = 5
                and date_diff('day', source_rate_date, rate_date) <= 2 then 'final'   -- Weekend after a Friday rate
            else 'provisional'
        end as fx_rate_status,
        -- C4: a large move from the last published rate is kept and flagged for review. The
        -- previous day's fx_rate is that rate, also across a weekend or holiday.
        coalesce(
            abs(own_rate / lag(fx_rate) over (partition by currency_code order by rate_date) - 1) * 100
                > {{ var('fx_outlier_pct') }},
            false
        ) as is_rate_outlier
    from filled
    where fx_rate is not null
),

ringgit as (
    select
        'MYR' as currency_code,
        rate_date,
        cast(1 as decimal(18, 8)) as fx_rate,
        rate_date as source_rate_date,
        cast(0 as bigint) as days_stale,
        false as is_forward_filled,
        false as used_average_rate,
        'final' as fx_rate_status,
        false as is_rate_outlier
    from calendar
)

select *, {{ run_ts() }} as updated_ts from classified
union all
select *, {{ run_ts() }} as updated_ts from ringgit
