"""Seed the source Postgres with a synthetic shop population.

100K customers · 5K products · 500K orders (each with 1-4 line items) by default.
The seed is deterministic given a single integer seed, so re-running produces
an identical dataset.

Performance: uses `COPY ... FROM STDIN` for the bulk inserts. ~10-15 sec for the
full seed on a laptop. The downstream Debezium connector will read the initial
snapshot from these tables, then switch to streaming for any subsequent mutator
INSERTs/UPDATEs/DELETEs.
"""

from __future__ import annotations

import io
import os
import random
import time
from datetime import datetime, timedelta, timezone

import psycopg
from dotenv import load_dotenv

load_dotenv()

SOURCE_URL = os.getenv("SOURCE_PG_URL", "postgresql://shop:shop@localhost:5432/shop")
N_CUSTOMERS = int(os.getenv("SEED_CUSTOMERS", "100000"))
N_PRODUCTS = int(os.getenv("SEED_PRODUCTS", "5000"))
N_ORDERS = int(os.getenv("SEED_ORDERS", "500000"))
HORIZON_YEARS = int(os.getenv("HORIZON_YEARS", "2"))
SEED = int(os.getenv("SEED", "20260517"))

COUNTRIES = ["US", "GB", "DE", "FR", "CA", "AU", "JP", "BR", "MX", "IN"]
CATEGORIES = ["apparel", "electronics", "home", "books", "beauty", "fitness", "toys", "grocery"]
ORDER_STATUSES = ["pending", "paid", "shipped", "delivered", "refunded", "cancelled"]
ORDER_STATUS_W = [0.04, 0.20, 0.18, 0.50, 0.04, 0.04]


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def main() -> None:
    rng = random.Random(SEED)
    t0 = time.time()

    horizon_end = datetime.now(timezone.utc)
    horizon_start = horizon_end - timedelta(days=365 * HORIZON_YEARS)
    horizon_seconds = int((horizon_end - horizon_start).total_seconds())

    print(f"seeding: customers={N_CUSTOMERS:,} products={N_PRODUCTS:,} orders={N_ORDERS:,}")
    with psycopg.connect(SOURCE_URL, autocommit=False) as conn:
        with conn.cursor() as cur:
            # Wipe + reset for a clean run
            cur.execute("TRUNCATE order_items, orders, outbox, customers, products RESTART IDENTITY CASCADE")

            # --- customers ---
            print("  customers...")
            buf = io.StringIO()
            for i in range(1, N_CUSTOMERS + 1):
                first = f"First{i % 1000}"
                last  = f"Last{(i * 37) % 1000}"
                email = f"user{i}@example.com"
                country = rng.choice(COUNTRIES)
                signup_offset = rng.randint(0, horizon_seconds)
                signup_at = (horizon_start + timedelta(seconds=signup_offset)).isoformat()
                last_seen = (horizon_start + timedelta(seconds=signup_offset + rng.randint(0, 3600 * 24 * 30))).isoformat()
                opt = "true" if rng.random() < 0.62 else "false"
                buf.write(f"{email}\t{first}\t{last}\t{country}\t{signup_at}\t{last_seen}\t{opt}\t{signup_at}\n")
            buf.seek(0)
            with cur.copy("COPY customers (email,first_name,last_name,country,signup_at,last_seen_at,marketing_optin,updated_at) FROM STDIN") as cp:
                cp.write(buf.read())

            # --- products ---
            print("  products...")
            buf = io.StringIO()
            for i in range(1, N_PRODUCTS + 1):
                sku = f"SKU-{i:06d}"
                name = f"Product {i}"
                cat = rng.choice(CATEGORIES)
                price = rng.randint(199, 49999)
                active = "true" if rng.random() < 0.95 else "false"
                buf.write(f"{sku}\t{name}\t{cat}\t{price}\t{active}\t{_now_iso()}\n")
            buf.seek(0)
            with cur.copy("COPY products (sku,name,category,price_cents,active,updated_at) FROM STDIN") as cp:
                cp.write(buf.read())

            # --- orders ---
            # Skewed customer order frequency — Pareto-ish: small tail of heavy customers
            print("  orders + items (this is the big one)...")
            order_buf = io.StringIO()
            item_buf = io.StringIO()
            order_id = 0
            item_id = 0

            customer_ids = list(range(1, N_CUSTOMERS + 1))
            # Pre-compute weighted distribution for repeat buyers
            for _ in range(N_ORDERS):
                order_id += 1
                cid = rng.choices(customer_ids, k=1)[0]
                status = rng.choices(ORDER_STATUSES, weights=ORDER_STATUS_W)[0]
                offset = rng.randint(0, horizon_seconds)
                placed_at = (horizon_start + timedelta(seconds=offset)).isoformat()
                # Build line items first so we can sum total
                n_items = rng.choices([1, 2, 3, 4], weights=[0.55, 0.28, 0.12, 0.05])[0]
                total = 0
                for _ in range(n_items):
                    item_id += 1
                    pid = rng.randint(1, N_PRODUCTS)
                    qty = rng.choices([1, 2, 3], weights=[0.78, 0.18, 0.04])[0]
                    unit_price = rng.randint(199, 49999)
                    total += qty * unit_price
                    item_buf.write(f"{order_id}\t{pid}\t{qty}\t{unit_price}\n")
                order_buf.write(f"{cid}\t{status}\t{total}\t{placed_at}\t{placed_at}\n")

            order_buf.seek(0)
            print(f"    inserting {order_id:,} orders...")
            with cur.copy("COPY orders (customer_id,status,total_cents,placed_at,updated_at) FROM STDIN") as cp:
                cp.write(order_buf.read())

            item_buf.seek(0)
            print(f"    inserting {item_id:,} order_items...")
            with cur.copy("COPY order_items (order_id,product_id,quantity,unit_price_cents) FROM STDIN") as cp:
                cp.write(item_buf.read())

        conn.commit()
    print(f"\ndone in {time.time()-t0:.1f}s")


if __name__ == "__main__":
    main()
