# ADR-0001: Debezium via Kafka Connect for Postgres CDC

**Status:** Accepted · 2026-05-17

## Context

The pipeline needs to capture every INSERT/UPDATE/DELETE on the source
Postgres tables and make those events available to a streaming engine. The
portfolio claim is "end-to-end CDC + exactly-once" — the chosen tool has to
make both of those defensible.

## Options considered

1. **Custom WAL listener in Python** (psycopg + logical replication slot).
   Fully scriptable, but every reliability concern (snapshot vs streaming,
   schema evolution, retries, transaction boundaries) becomes our problem.
2. **Polling-based change capture** using `updated_at` watermarks.
   No new infra, but it's *not* CDC — DELETEs go missing, late-arriving
   updates get lost, and tombstone semantics aren't there.
3. **Debezium Postgres connector via Kafka Connect.** Industry-standard
   CDC. Reads the WAL via the `pgoutput` plugin, handles snapshot →
   streaming transition, emits structured events with op-type + LSN + ts.

## Decision

**Debezium 2.6 via Kafka Connect 2.6** (one Connect worker container in
compose). Use the `pgoutput` plugin (no external decoder needed). Apply the
`ExtractNewRecordState` SMT so the downstream consumer sees flat rows
instead of the nested `before/after/source/op` envelope.

## Consequences

- We get **schema evolution handling for free** — `tests/test_schema_evolution.py`
  adds a column to a source table and asserts the pipeline keeps flowing.
- **One Connect REST surface** (`:8083`) lets us register / pause / restart
  the connector via `make register` — same UX as production Connect.
- **Tombstone records** flow when a row is deleted (`__deleted=true` plus a
  null-value Kafka tombstone). Bronze keeps both; silver/*_current honors
  the delete via `is_active=false`.
- The Connect container is the biggest in the compose stack (~600MB pulled
  on first run). We accept the size for the realism win.
