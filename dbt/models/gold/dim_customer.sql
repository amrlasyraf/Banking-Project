{#
    Customer dimension. Grain is one row per customer version (SCD Type 2).
    Analysts read gold, so no column here identifies a person on its own: the name keeps only
    initials, email and phone are masked, and the birth date is reduced to the year. The
    real values stay in silver, which only the pipeline can read.
#}
select
    customer_version_id as customer_key,
    customer_id,
    regexp_replace(full_name, '(\S)\S*', '\1***', 'g') as name_masked,
    case
        when email is null then null
        else left(email, 1) || '***@' || split_part(email, '@', 2)
    end as email_masked,
    case when phone is null then null else '***' || right(phone, 4) end as phone_masked,
    cast(year(birth_date) as integer) as birth_year,
    state,
    segment,
    valid_from_dt,
    valid_to_dt,
    is_current,
    updated_ts
from {{ ref('silver_customers_history') }}
where dq_status <> 'rejected'
