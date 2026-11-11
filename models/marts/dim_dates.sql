{{ config(distributed_replicated=true) }}
with bounds as (
    select
        min(order_date) as min_date,
        max(order_date) as max_date
    from {{ ref('stg_shop__orders') }}
),

days as (
    select gs.day_ts::date as date_day
    from bounds,
        generate_series(bounds.min_date, bounds.max_date, interval '1 day') as gs(day_ts)
)

select
    date_day,
    extract(year from date_day)::int                    as year,
    extract(quarter from date_day)::int                 as quarter,
    extract(month from date_day)::int                   as month,
    extract(isodow from date_day)::int                  as day_of_week,
    extract(isodow from date_day) in (6, 7)             as is_weekend
from days
