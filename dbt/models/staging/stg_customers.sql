-- Stage all customer CDC events: parse the JSON payload into typed columns.
-- silver_customers_current collapses to one-per-PK via the latest LSN window.

with cdc as (
    select
        kafka_offset,
        source_lsn,
        source_ts,
        op,
        is_snapshot,
        ingest_ts,
        payload_json
    from {{ source('bronze', 'cdc_events') }}
    where source_table = 'customers'
),

parsed as (
    select
        kafka_offset,
        source_lsn,
        source_ts,
        op,
        is_snapshot,
        ingest_ts,
        cast(json_extract_string(payload_json, '$.customer_id') as bigint) as customer_id,
        json_extract_string(payload_json, '$.email')                       as email,
        json_extract_string(payload_json, '$.first_name')                  as first_name,
        json_extract_string(payload_json, '$.last_name')                   as last_name,
        json_extract_string(payload_json, '$.country')                     as country,
        cast(json_extract_string(payload_json, '$.signup_at') as timestamp) as signup_at,
        cast(json_extract_string(payload_json, '$.last_seen_at') as timestamp) as last_seen_at,
        cast(json_extract_string(payload_json, '$.marketing_optin') as boolean) as marketing_optin,
        json_extract_string(payload_json, '$.__deleted') = 'true' as is_deleted
    from cdc
)

select * from parsed
