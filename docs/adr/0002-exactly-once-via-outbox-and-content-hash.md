# ADR-0002: Exactly-once via outbox + content-hash idempotency

**Status:** Accepted · 2026-05-17

## Context

The portfolio narrative claims "exactly-once semantics" through this
pipeline. Real exactly-once requires two invariants:

1. **Producer side** — every business write must be paired with a CDC event
   that downstream consumers can re-read on replay.
2. **Consumer side** — re-running the consumer with the same input must not
   re-emit duplicate downstream side effects.

## Decision

Two layers, each handling one half:

### Producer: outbox table

The source schema has an `outbox` table. Every mutator transaction that
changes business state also INSERTs a row into `outbox` in the **same SQL
transaction**:

```sql
BEGIN;
INSERT INTO orders (...)               -- business write
INSERT INTO outbox (event_type, ...)   -- audit event in same txn
COMMIT;
```

Debezium streams both into Kafka — atomically, since the `pgoutput` plugin
reads the WAL in commit order. If the business write succeeds and the
outbox INSERT fails (or vice versa), the whole txn rolls back, so we never
have a state-without-event or event-without-state.

### Consumer: content-hash audit

The reverse-ETL worker upserts each `customer_profile` row into the
downstream Postgres (idempotent via `ON CONFLICT (customer_id) DO UPDATE`),
then computes a SHA-256 hash of the row's content (excluding `synced_at`
and `refreshed_at` timestamps). Before POSTing to the mock CDP, it checks
`destinations.segment_audit` — if the most-recent audit row for that
`customer_id` has the same hash, the POST is **skipped**.

This makes a worker re-run a no-op when the upstream gold tables haven't
changed.

## Consequences

- **Re-runs are safe** — `make rev-etl` twice in a row produces zero
  duplicate webhook POSTs.
- **Crash recovery is safe** — if the worker dies after POSTing but before
  writing to `segment_audit`, the next run will re-POST; if the worker dies
  after both, the next run will skip via the content-hash check. Either way,
  the final state on the destination is correct.
- **Outbox is the audit log** — when debugging "did we tell Segment about
  customer X?", the outbox + segment_audit gives you a join key.

`tests/test_reverse_etl_idempotency.py` pins all four invariants.
