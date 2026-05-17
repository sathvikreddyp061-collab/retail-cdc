# retail-cdc

> End-to-end Postgres CDC → lakehouse → reverse-ETL for a synthetic e-commerce shop.
> Postgres → Debezium → Kafka → PySpark + Iceberg → dbt-DuckDB → reverse-ETL worker.

This is the engineering portfolio companion to my **E-commerce / Retail** case study. The whole pipeline runs on a laptop via `docker compose`. A Next.js merchandising dashboard deploys to Vercel against a downstream Postgres mirror; a mock-Segment webhook listener proves the reverse-ETL round-trip.

## Architecture

```
┌──────────────────┐    ┌──────────────────┐    ┌───────────┐    ┌──────────────────────┐
│  Source Postgres │───▶│ Debezium / Kafka │───▶│ Redpanda  │───▶│ PySpark Structured  │
│  shop.orders     │    │ Connect          │    │ (Kafka)   │    │ Streaming → Iceberg │
│  shop.customers  │    │ (logical decode) │    │ CDC topics│    │ bronze on MinIO     │
│  shop.products   │    └──────────────────┘    └───────────┘    └──────────┬───────────┘
└────────┬─────────┘                                                          │
         │                                                                    ▼
         │  (synthetic generator simulates ongoing INSERTs/UPDATEs/DELETEs)  ┌──────────────────────┐
         │                                                                   │   dbt-DuckDB        │
         │                                                                   │ stg → silver → gold │
         │                                                                   └──────────┬───────────┘
         │                                                                              ▼
         │                                                  ┌───────────────────────────┴───────────────────────┐
         │                                                  ▼                                                    ▼
         │                                          ┌──────────────┐                                  ┌──────────────────┐
         │                                          │ Reverse-ETL  │─── HTTP POST ───▶ Mock Segment   │ Vercel-facing    │
         │                                          │ worker       │                  webhook listen  │ Postgres mirror  │
         │                                          └──────┬───────┘                                  └────────┬─────────┘
         │                                                 │                                                    ▼
         │                                                 ▼                                          ┌──────────────────┐
         │                                          ┌──────────────────────────┐                      │ Next.js merch    │
         └────── outbox pattern (idempotency) ─────▶│ downstream Postgres      │                      │ ops dashboard    │
                                                    │ destinations.customer_   │                      └──────────────────┘
                                                    │ profile · segment_audit  │
                                                    └──────────────────────────┘
```

## Why this repo exists

To prove the claims on my portfolio with code you can run:

| Claim | Backed by |
|---|---|
| End-to-end CDC | Debezium logical-decoding connector + tests asserting INSERT/UPDATE/DELETE all flow |
| Exactly-once semantics | Outbox pattern in `source/outbox.py` + idempotency test in `tests/test_idempotency.py` |
| Schema evolution | `tests/test_schema_evolution.py` adds a column to source, asserts no pipeline break |
| 500K orders / 100K customers | `source/generator.py` + reproducible seed |
| dbt + tests | 30+ contracts on staging/silver/gold |
| Reverse-ETL to CDP | `reverse_etl/worker.py` posts to a Segment-style webhook + Postgres destination |

## Quick start

**Prereqs:** Docker Desktop running, Python **3.11 or 3.12** on `PATH`.

```bash
make up          # boots Postgres source, Redpanda, Connect, MinIO, downstream Postgres, mock CDP
make seed        # writes 100K customers + 50K products + 500K orders into the source DB
make register    # registers the Debezium Postgres connector with Connect
make mutate      # spins a background worker that emits INSERT/UPDATE/DELETE forever
make stream      # submits the Spark bronze ingest job
make dbt         # runs silver + gold dbt models on DuckDB
make rev-etl     # syncs gold marts → mock CDP webhook + downstream Postgres
make test        # runs idempotency + schema-evolution integration tests
make dashboard   # Next.js merch dashboard on :3000
make down        # tears it all down
```

Service URLs after `make up`:

| URL | Purpose |
|---|---|
| http://localhost:8088 | Redpanda Console — browse CDC topics (`shop.public.orders` etc.) |
| http://localhost:8083 | Kafka Connect REST — connectors + status |
| http://localhost:9001 | MinIO Console (`minioadmin` / `minioadmin`) |
| http://localhost:8080 | Spark Master UI |
| http://localhost:5050 | Mock Segment webhook listener (echoes received events) |
| http://localhost:5435 | Source Postgres (`shop`/`shop`) |
| http://localhost:5434 | Downstream Postgres (`destinations`/`destinations`) |
| http://localhost:9090 | Prometheus |
| http://localhost:3001 | Grafana |

## Project layout

```
retail-cdc/
├── source/             # synthetic e-commerce schema + Python generator/mutator + outbox
├── cdc/                # Debezium connector config + Connect bootstrap script
├── streaming/          # PySpark bronze ingest (Debezium → Iceberg)
├── dbt/                # staging / silver / gold marts on dbt-DuckDB
├── reverse_etl/        # worker that pushes gold → mock CDP + Postgres destination
├── infra/              # docker-compose, init scripts, Connect plugin volume
├── airflow/dags/       # end-to-end nightly + replay DAGs
├── dashboard/          # Next.js merch dashboard (Vercel)
├── scripts/            # smoke tests, fixture loaders, mock CDP server
├── tests/              # idempotency, schema evolution, CDC ordering
└── docs/               # ADRs, runbooks
```

## Tech stack

**Source DB:** Postgres 16 with `wal_level=logical` for Debezium
**CDC:** Debezium 2.6 Postgres connector via Kafka Connect 2.6
**Transport:** Redpanda (Kafka API) + Confluent JSON schemas
**Compute:** PySpark 3.5 Structured Streaming + Iceberg 1.5
**Storage:** MinIO (S3 API) for the lake, downstream Postgres for the reverse-ETL targets
**Analytics:** dbt-DuckDB with tests + lineage UI
**Reverse-ETL:** Custom Python worker (Hightouch-pattern), idempotent via outbox + upsert
**Mock CDP:** tiny Flask listener (`scripts/mock_segment.py`) acting as a Segment destination
**Orchestration:** Airflow 2.9 (LocalExecutor) — nightly reconcile + replay DAGs
**Dashboard:** Next.js 14 on Vercel, backed by the downstream Postgres
**Observability:** Prometheus + Grafana

## Roadmap

- [ ] Repo scaffold + docker-compose
- [ ] Synthetic e-commerce schema + 500K-order seed generator
- [ ] Outbox table + mutator worker (ongoing INSERT/UPDATE/DELETE)
- [ ] Debezium Postgres connector + topic creation
- [ ] Spark bronze ingest with Debezium-aware decoding + tombstones
- [ ] dbt-DuckDB silver (customer_360_history via SCD2) + gold marts
- [ ] Reverse-ETL worker → mock CDP webhook + downstream Postgres
- [ ] Idempotency + schema-evolution tests
- [ ] Next.js merch dashboard
- [ ] Airflow reconcile DAG (CDC lag + outbox sweep)

## License

MIT
