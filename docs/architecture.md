# Architecture

## One-line summary

A synthetic e-commerce shop with 100K customers and 500K orders sitting in
Postgres → Debezium streams every INSERT/UPDATE/DELETE to Kafka → PySpark
Structured Streaming lands the change log into Iceberg bronze on MinIO →
dbt-DuckDB collapses to current state and builds gold marts → a custom
reverse-ETL worker UPSERTS the gold into a downstream Postgres and POSTs
identify events to a Segment-style mock CDP. End-to-end exactly-once via
content-hash idempotency + Postgres outbox pattern. Reproducible from
`make` on a laptop.

## Component map

| Layer | Component | Why this choice |
|---|---|---|
| Source DB | **Postgres 16** with `wal_level=logical` | Logical replication is the prerequisite for Debezium. `REPLICA IDENTITY FULL` on every table so UPDATEs carry both BEFORE and AFTER. |
| CDC engine | **Debezium 2.6 Postgres connector** via **Kafka Connect 2.6** | Industry-standard CDC. Captures snapshot first, then streams. The `unwrap` SMT flattens the Debezium envelope so downstream is simple JSON. |
| Transport | **Redpanda** (Kafka API) | Same choice as the sibling repos — single binary, no ZooKeeper. |
| Bronze | **PySpark Structured Streaming** → **Iceberg on MinIO** | Partition by `(source_table, days(ingest_date))`. ZSTD parquet. |
| Silver / Gold | **dbt-duckdb** | Materializes `*_current` (latest LSN per PK) + gold marts. Same profile-swap-to-Snowflake property as the other repos. |
| Idempotency | **Outbox pattern** in source + **content-hash audit** in reverse-ETL | Same business txn writes the change AND the outbox event — Debezium streams both, and the reverse-ETL worker only re-POSTs when the SHA-256 of the row contents has changed. ADR-0002 has the details. |
| Reverse-ETL | Custom Python worker | Reads DuckDB gold marts, UPSERTs into the downstream Postgres, POSTs identify events to the mock CDP. Single-process; production parity would hash-partition the customer space. |
| Mock CDP | Flask listener at :5050 | Accepts POST /v1/track, journals to disk for end-to-end test assertions. Stand-in for Segment / Mixpanel destinations. |
| Vercel mirror | `gold_mirror.*` tables in the downstream Postgres | Same surface pattern as the sibling repos — Vercel reads a hosted Postgres, never DuckDB or MinIO directly. |
| Observability | Prometheus + Grafana | mutator EPS, reverse-ETL idempotent skips, CDC lag. |

## CDC flow (one transaction's journey)

```
INSERT INTO orders (...)               ← business write (source/mutator.py)
INSERT INTO outbox (event_type, ...)   ← in the same Postgres txn

       ↓  (Postgres WAL → pgoutput plugin)

Debezium reads the WAL via the shop_slot replication slot
       ↓
Kafka topics
  shop.public.orders        ← INSERT (op=c)
  shop.public.outbox        ← INSERT (op=c)

       ↓

Spark Structured Streaming consumes both topics, appends to
  lakehouse.bronze.cdc_events   (partitioned by source_table, days(ingest_date))

       ↓ (every 10 sec micro-batch)

dbt staging models parse the JSON payloads
dbt silver/*_current  picks latest LSN per PK
dbt gold/customer_profile etc.

       ↓ (`make rev-etl`)

Reverse-ETL worker:
  · UPSERT destinations.customer_profile      (idempotent on customer_id)
  · POST /v1/track to mock CDP                (skip if content_hash unchanged)
  · TRUNCATE+COPY gold_mirror.{top_skus_30d, revenue_daily}
```

## Idempotency invariants

Documented as tests in `tests/test_reverse_etl_idempotency.py`:

1. **Same row content → same hash** (regardless of dict key order)
2. **`synced_at` / `refreshed_at` excluded from hash** — those timestamps are
   re-write metadata, not business content
3. **A re-run with no source changes → 0 webhook POSTs** (all skipped via
   the audit-table content-hash check)
4. **One row mutated → exactly one re-POST**

The Postgres UPSERTs in `destinations.customer_profile` are idempotent by
construction (PK = customer_id, `ON CONFLICT DO UPDATE`).

## What's deliberately *not* here yet

- **Full SCD2 history** at silver. We emit `*_current` only; `*_history`
  models (one row per PK per LSN range) are a v2 follow-up — the bronze
  table has every event, so reconstructing history is a window function
  away.
- **Tombstone handling at the storage layer** — bronze keeps all delete
  events. Iceberg row-level DELETE compaction is left for the cloud variant.
- **Real CDP destinations** — Segment, Mixpanel, Klaviyo. The mock CDP
  proves the contract; swapping the URL + auth header is the only change
  needed.

See [`docs/adr/`](./adr/) for individual decisions.
