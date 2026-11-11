with orders as (
    select * from {{ ref('int_orders_with_payments') }}
    where is_confirmed
      and not is_test_order
),

ranked as (
    select
        customer_id,
        order_id,
        ordered_at,
        order_amount,
        row_number() over (partition by customer_id order by ordered_at, order_id) as order_rank
    from orders
)

select
    customer_id,
    max(case when order_rank = 1 then order_id end)     as first_confirmed_order_id,
    min(ordered_at)                                     as first_confirmed_at,
    count(*)                                            as confirmed_orders_count,
    sum(order_amount)                                   as confirmed_revenue
from ranked
group by customer_id
