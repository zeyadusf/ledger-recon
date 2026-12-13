{% set min_date = dbt_utils.get_single_value(
    "select min(cast(created_at as date)) from " ~ ref('stg_transaction')
) %}
{% set max_date = dbt_utils.get_single_value(
    "select max(cast(created_at as date)) from " ~ ref('stg_transaction')
) %}

with spine as (
    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="cast('" ~ min_date ~ "' as date)",
        end_date="dateadd(day, 1, cast('" ~ max_date ~ "' as date))"
    ) }}
)
select
    cast(date_day as date)              as date_day,
    year(date_day)                      as year,
    month(date_day)                     as month,
    dayname(date_day)                   as day_name,
    dayofweek(date_day)                 as day_of_week,
    dayname(date_day) in ('Fri', 'Sat') as is_weekend
from spine
