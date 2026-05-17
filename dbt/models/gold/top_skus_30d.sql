-- Gold: top-selling SKUs in the last 30 days.
-- Mirror target for the Vercel dashboard's "merch" tab.

with o as (select * from {{ ref('orders_current') }} where is_active and placed_at >= current_date - 30),
     i as (select * from {{ ref('order_items_current') }} where is_active),
     p as (select * from {{ ref('products_current') }} where is_active)

select
    p.sku,
    p.name,
    p.category,
    sum(i.quantity)                                    as units_30d,
    sum(i.quantity * i.unit_price_cents)               as revenue_cents_30d
from i
join o on i.order_id = o.order_id
join p on i.product_id = p.product_id
group by 1, 2, 3
order by units_30d desc
limit 200
