-- C3: a rate carried forward for too long means BNM data has stopped arriving.
select currency_code, rate_date, source_rate_date, days_stale
from {{ ref('silver_fx_rates_daily') }}
where days_stale > {{ var('fx_stale_days') }}
