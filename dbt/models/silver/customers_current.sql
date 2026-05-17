-- Collapse CDC events to the LATEST row per customer_id.
-- Deletes are honored — `is_active=false` rather than dropping the row, so
-- downstream attribution can still query against historic state.
-- This is the SCD2-without-the-history simplification; full SCD2 lives in
-- silver/customers_history.sql if needed.

with parsed as (
    select * from {{ ref('stg_customers') }}
),

latest as (
    select *,
        row_number() over (
            partition by customer_id
            order by source_lsn desc, kafka_offset desc
        ) as rn
    from parsed
)

select
    customer_id,
    email,
    first_name,
    last_name,
    country,
    signup_at,
    last_seen_at,
    marketing_optin,
    case when is_deleted or op = 'd' then false else true end as is_active,
    source_ts as last_updated_at
from latest
where rn = 1
