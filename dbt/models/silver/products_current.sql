with parsed as (
    select * from {{ ref('stg_products') }}
),

latest as (
    select *,
        row_number() over (partition by product_id order by source_lsn desc, kafka_offset desc) as rn
    from parsed
)

select
    product_id,
    sku,
    name,
    category,
    price_cents,
    active,
    case when is_deleted or op = 'd' then false else true end as is_active,
    source_ts as last_updated_at
from latest
where rn = 1
