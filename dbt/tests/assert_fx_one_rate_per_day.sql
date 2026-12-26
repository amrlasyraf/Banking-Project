-- Two rates for one currency and day would duplicate transactions when they are converted.
select currency_code, rate_date
from {{ ref('silver_fx_rates_daily') }}
group by currency_code, rate_date
having count(*) > 1
