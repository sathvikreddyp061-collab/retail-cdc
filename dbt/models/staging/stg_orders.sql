with cdc as (
    select kafka_offset, source_lsn, source_ts, op, ingest_ts, payload_json
    from {{ source('bronze', 'cdc_events') }}
    where source_table = 'orders'
)

select
    kafka_offset, source_lsn, source_ts, op, ingest_ts,
    cast(json_extract_string(payload_json, '$.order_id') as bigint)    as order_id,
    cast(json_extract_string(payload_json, '$.customer_id') as bigint) as customer_id,
    json_extract_string(payload_json, '$.status')                      as status,
    cast(json_extract_string(payload_json, '$.total_cents') as bigint) as total_cents,
    cast(json_extract_string(payload_json, '$.placed_at') as timestamp) as placed_at,
    json_extract_string(payload_json, '$.__deleted') = 'true'          as is_deleted
from cdc
