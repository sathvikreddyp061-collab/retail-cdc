with cdc as (
    select kafka_offset, source_lsn, source_ts, op, ingest_ts, payload_json
    from {{ source('bronze', 'cdc_events') }}
    where source_table = 'products'
)

select
    kafka_offset, source_lsn, source_ts, op, ingest_ts,
    cast(json_extract_string(payload_json, '$.product_id') as bigint) as product_id,
    json_extract_string(payload_json, '$.sku')                        as sku,
    json_extract_string(payload_json, '$.name')                       as name,
    json_extract_string(payload_json, '$.category')                   as category,
    cast(json_extract_string(payload_json, '$.price_cents') as integer) as price_cents,
    cast(json_extract_string(payload_json, '$.active') as boolean)    as active,
    json_extract_string(payload_json, '$.__deleted') = 'true'         as is_deleted
from cdc
