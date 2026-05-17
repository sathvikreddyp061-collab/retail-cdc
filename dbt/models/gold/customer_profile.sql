-- Gold: one row per active customer with lifetime + RFM-style segmentation.
-- This is the surface the reverse-ETL worker upserts into destinations.customer_profile.

with c as (select * from {{ ref('customers_current') }} where is_active),
     o as (select * from {{ ref('orders_current')   }} where is_active),

stats as (
    select
        customer_id,
        count(*)                                          as orders_lifetime,
        sum(total_cents)                                  as ltv_cents,
        max(placed_at)                                    as last_order_at,
        count(*) filter (where placed_at >= current_date - 30) as orders_30d,
        count(*) filter (where placed_at >= current_date - 90) as orders_90d
    from o
    group by 1
)

select
    c.customer_id,
    c.email,
    c.first_name || ' ' || c.last_name        as full_name,
    c.country,
    coalesce(stats.ltv_cents, 0)              as ltv_cents,
    coalesce(stats.orders_lifetime, 0)        as orders_lifetime,
    stats.last_order_at,
    c.marketing_optin,
    case
        when stats.orders_30d >= 3                          then 'champion'
        when stats.orders_90d >= 4                          then 'loyal'
        when stats.last_order_at < current_date - 180       then 'at_risk'
        when stats.last_order_at is null                    then 'never_purchased'
        else                                                     'normal'
    end                                       as rfm_segment,
    current_timestamp                         as refreshed_at
from c
left join stats using (customer_id)
