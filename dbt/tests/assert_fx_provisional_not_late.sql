-- C5: a provisional rate should become final within a few days. This one only warns.
{{ config(severity='warn') }}

select currency_code, rate_date, source_rate_date
from {{ ref('silver_fx_rates_daily') }}
where fx_rate_status = 'provisional'
  and rate_date < {{ business_today() }} - {{ var('fx_provisional_max_days') }}
