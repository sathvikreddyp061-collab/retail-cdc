-- Downstream Postgres — the reverse-ETL destinations + Vercel-facing mirror.

CREATE SCHEMA IF NOT EXISTS destinations;
CREATE SCHEMA IF NOT EXISTS gold_mirror;

-- A customer 360 view that the reverse-ETL worker upserts into. Idempotent
-- because the primary key is the customer_id.
CREATE TABLE IF NOT EXISTS destinations.customer_profile (
    customer_id        BIGINT PRIMARY KEY,
    email              TEXT NOT NULL,
    full_name          TEXT NOT NULL,
    country            CHAR(2) NOT NULL,
    ltv_cents          BIGINT NOT NULL DEFAULT 0,
    orders_lifetime    INTEGER NOT NULL DEFAULT 0,
    last_order_at      TIMESTAMPTZ,
    marketing_optin    BOOLEAN NOT NULL DEFAULT false,
    rfm_segment        TEXT,                          -- 'champion','loyal','at_risk',...
    synced_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Mock "Segment audit" table — the reverse-ETL worker also POSTs to the
-- mock CDP webhook for each sync; the webhook persists what it received so
-- end-to-end tests can verify exactly-once delivery.
CREATE TABLE IF NOT EXISTS destinations.segment_audit (
    audit_id        BIGSERIAL PRIMARY KEY,
    customer_id     BIGINT NOT NULL,
    event           TEXT NOT NULL,
    payload         JSONB NOT NULL,
    delivered_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    delivery_attempt INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS idx_segment_audit_customer ON destinations.segment_audit(customer_id);

-- gold_mirror — flat copy of the dbt gold marts so Vercel can read without
-- needing direct DuckDB access. Refreshed by reverse_etl/worker.py.
CREATE TABLE IF NOT EXISTS gold_mirror.top_skus_30d (
    sku             TEXT PRIMARY KEY,
    name            TEXT NOT NULL,
    category        TEXT NOT NULL,
    units_30d       INTEGER NOT NULL,
    revenue_cents_30d BIGINT NOT NULL,
    refreshed_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS gold_mirror.revenue_daily (
    day             DATE PRIMARY KEY,
    orders          INTEGER NOT NULL,
    revenue_cents   BIGINT NOT NULL,
    new_customers   INTEGER NOT NULL,
    refunds_cents   BIGINT NOT NULL DEFAULT 0
);
