-- Сумма подтверждённых покупок в fct_orders совпадает с суммой по источнику.
with successful_payments as (
    select distinct order_id
    from {{ source('shop', 'payments') }}
    where payment_status = 'success'
      and amount > 0
),

source_revenue as (
    select coalesce(sum(o.total_amount), 0) as revenue
    from {{ source('shop', 'orders') }} as o
    join successful_payments as p
        on p.order_id = o.order_id
    where o.status = 'paid'
),

mart_revenue as (
    select coalesce(sum(order_amount), 0) as revenue
    from {{ ref('fct_orders') }}
    where is_confirmed
)

select s.revenue as source_revenue, m.revenue as mart_revenue
from source_revenue as s
cross join mart_revenue as m
where s.revenue <> m.revenue