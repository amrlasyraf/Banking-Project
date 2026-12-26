{# Calendar dimension. Grain is one row per day covered by the FX calendar. #}
with days as (
    select distinct rate_date as calendar_date
    from {{ ref('silver_fx_rates_daily') }}
)

select
    cast(strftime(calendar_date, '%Y%m%d') as integer) as date_key,
    calendar_date,
    cast(year(calendar_date) as integer) as year_number,
    cast(quarter(calendar_date) as integer) as quarter_number,
    cast(month(calendar_date) as integer) as month_number,
    monthname(calendar_date) as month_name,
    cast(day(calendar_date) as integer) as day_of_month,
    dayname(calendar_date) as day_name,
    dayofweek(calendar_date) in (0, 6) as is_weekend
from days
