with cdc as (
    select kafka_offset, source_lsn, source_ts, op, ingest_ts, payload_json
    from {{ source('bronze', 'cdc_events') }}
    where source_table = 'order_items'
)

select
    kafka_offset, source_lsn, source_ts, op, ingest_ts,
    cast(json_extract_string(payload_json, '$.order_item_id') as bigint) as order_item_id,
    cast(json_extract_string(payload_json, '$.order_id') as bigint)      as order_id,
    cast(json_extract_string(payload_json, '$.product_id') as bigint)    as product_id,
    cast(json_extract_string(payload_json, '$.quantity') as integer)     as quantity,
    cast(json_extract_string(payload_json, '$.unit_price_cents') as integer) as unit_price_cents,
    json_extract_string(payload_json, '$.__deleted') = 'true'            as is_deleted
from cdc
