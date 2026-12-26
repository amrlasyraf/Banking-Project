{# Uses the folder's schema name as it is (silver, gold) instead of dbt's default main_silver. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ custom_schema_name | trim if custom_schema_name else target.schema }}
{%- endmacro %}


{# One timestamp for the whole dbt run. Publishing uses it to find rows changed by this run. #}
{% macro run_ts() -%}
    cast('{{ run_started_at }}' as timestamptz)
{%- endmacro %}


{# Today in Malaysia. Unit tests fix the date through the as_of_date variable. #}
{% macro business_today() -%}
    {%- if var('as_of_date', none) -%}
        cast('{{ var("as_of_date") }}' as date)
    {%- else -%}
        cast(now() at time zone 'Asia/Kuala_Lumpur' as date)
    {%- endif -%}
{%- endmacro %}


{# Calendar date of a timestamp in Malaysia time. #}
{% macro myt_date(column) -%}
    cast({{ column }} at time zone 'Asia/Kuala_Lumpur' as date)
{%- endmacro %}


{# Turns a list of values into SQL text: ('A', 'B'). #}
{% macro sql_list(values) -%}
    ({%- for value in values -%}'{{ value }}'{{ ", " if not loop.last }}{%- endfor -%})
{%- endmacro %}


{# Joins the issue codes that apply into one comma-separated value, or NULL when there are none. #}
{% macro join_issues(columns) -%}
    nullif(concat_ws(',', {{ columns | join(', ') }}), '')
{%- endmacro %}
