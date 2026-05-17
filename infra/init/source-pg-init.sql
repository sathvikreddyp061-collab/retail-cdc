-- Source-of-truth schema for the synthetic shop. Debezium captures every
-- INSERT/UPDATE/DELETE on these tables via the publication created below.

CREATE TABLE IF NOT EXISTS customers (
    customer_id    BIGSERIAL PRIMARY KEY,
    email          TEXT NOT NULL UNIQUE,
    first_name     TEXT NOT NULL,
    last_name      TEXT NOT NULL,
    country        CHAR(2) NOT NULL,
    signup_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    marketing_optin BOOLEAN NOT NULL DEFAULT false,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS products (
    product_id     BIGSERIAL PRIMARY KEY,
    sku            TEXT NOT NULL UNIQUE,
    name           TEXT NOT NULL,
    category       TEXT NOT NULL,
    price_cents    INTEGER NOT NULL CHECK (price_cents > 0),
    active         BOOLEAN NOT NULL DEFAULT true,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS orders (
    order_id       BIGSERIAL PRIMARY KEY,
    customer_id    BIGINT NOT NULL REFERENCES customers(customer_id),
    status         TEXT NOT NULL CHECK (status IN ('pending','paid','shipped','delivered','refunded','cancelled')),
    total_cents    INTEGER NOT NULL CHECK (total_cents >= 0),
    placed_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_orders_customer ON orders(customer_id);
CREATE INDEX IF NOT EXISTS idx_orders_placed_at ON orders(placed_at DESC);

CREATE TABLE IF NOT EXISTS order_items (
    order_item_id  BIGSERIAL PRIMARY KEY,
    order_id       BIGINT NOT NULL REFERENCES orders(order_id) ON DELETE CASCADE,
    product_id     BIGINT NOT NULL REFERENCES products(product_id),
    quantity       INTEGER NOT NULL CHECK (quantity > 0),
    unit_price_cents INTEGER NOT NULL CHECK (unit_price_cents > 0)
);
CREATE INDEX IF NOT EXISTS idx_order_items_order ON order_items(order_id);

-- Outbox table — production-grade pattern for exactly-once into downstream
-- systems. The app inserts events into outbox in the same transaction as the
-- business change; Debezium streams the outbox.
CREATE TABLE IF NOT EXISTS outbox (
    outbox_id      BIGSERIAL PRIMARY KEY,
    aggregate_type TEXT NOT NULL,    -- 'order', 'customer', etc.
    aggregate_id   TEXT NOT NULL,
    event_type     TEXT NOT NULL,    -- 'order_paid', 'customer_signed_up', ...
    payload        JSONB NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- REPLICA IDENTITY FULL means UPDATE events carry both the BEFORE and AFTER
-- row state — necessary for downstream consumers to detect what changed.
ALTER TABLE customers   REPLICA IDENTITY FULL;
ALTER TABLE products    REPLICA IDENTITY FULL;
ALTER TABLE orders      REPLICA IDENTITY FULL;
ALTER TABLE order_items REPLICA IDENTITY FULL;
ALTER TABLE outbox      REPLICA IDENTITY FULL;

-- One publication for all tables — Debezium uses pgoutput plugin by default
CREATE PUBLICATION shop_pub FOR TABLE customers, products, orders, order_items, outbox;
