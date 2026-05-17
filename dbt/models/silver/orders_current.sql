with parsed as (
    select * from {{ ref('stg_orders') }}
),

latest as (
    select *,
        row_number() over (partition by order_id order by source_lsn desc, kafka_offset desc) as rn
    from parsed
)

select
    order_id,
    customer_id,
    status,
    total_cents,
    placed_at,
    case when is_deleted or op = 'd' then false else true end as is_active,
    source_ts as last_updated_at
from latest
where rn = 1
