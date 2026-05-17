-- Gold: daily revenue + new customers + refunds.
-- Mirror target for the Vercel dashboard's "ops" tab.

with o as (select * from {{ ref('orders_current') }} where is_active),
     c as (select * from {{ ref('customers_current') }} where is_active),

revenue as (
    select
        cast(placed_at as date)                          as day,
        count(*)                                          as orders,
        sum(total_cents)                                  as revenue_cents,
        sum(case when status = 'refunded' then total_cents else 0 end) as refunds_cents
    from o
    group by 1
),

signups as (
    select
        cast(signup_at as date) as day,
        count(*)                as new_customers
    from c
    group by 1
)

select
    coalesce(revenue.day, signups.day)            as day,
    coalesce(revenue.orders, 0)                   as orders,
    coalesce(revenue.revenue_cents, 0)            as revenue_cents,
    coalesce(signups.new_customers, 0)            as new_customers,
    coalesce(revenue.refunds_cents, 0)            as refunds_cents
from revenue
full outer join signups using (day)
order by day desc
