"""Live mutator — keeps the source DB changing so Debezium has something to capture.

Emits a mix of:
  * NEW orders          (INSERT into orders + order_items, all in one txn)
  * status promotions   (UPDATE orders SET status='shipped' WHERE status='paid' ...)
  * customer updates    (UPDATE customers SET last_seen_at=now() ...)
  * marketing toggles   (UPDATE customers SET marketing_optin = NOT marketing_optin ...)
  * sporadic deletes    (DELETE FROM products WHERE active=false AND ... small batch)
  * outbox events       (INSERT into outbox in same txn as the business change)

Target rate is `MUTATOR_EPS` events/sec across all kinds. Run forever via
`make mutate`; Ctrl-C to stop. Prometheus metrics on :9302.
"""

from __future__ import annotations

import json
import os
import random
import signal
import time
from datetime import datetime, timezone

import psycopg
from dotenv import load_dotenv
from prometheus_client import Counter, Gauge, start_http_server

load_dotenv()

SOURCE_URL = os.getenv("SOURCE_PG_URL", "postgresql://shop:shop@localhost:5432/shop")
EPS = int(os.getenv("MUTATOR_EPS", "200"))
METRICS_PORT = int(os.getenv("MUTATOR_METRICS_PORT", "9302"))

mutator_ops = Counter("mutator_ops_total", "Mutation operations applied", ["op"])
mutator_eps = Gauge("mutator_eps", "Sustained mutations / sec")


def main() -> None:
    print(f"[mutator] connecting to {SOURCE_URL} — target EPS={EPS}")
    start_http_server(METRICS_PORT)

    stop = False
    def _sig(_n, _f):
        nonlocal stop; stop = True
    signal.signal(signal.SIGINT, _sig)
    signal.signal(signal.SIGTERM, _sig)

    rng = random.Random()
    slice_s = 0.1
    per_slice = max(1, int(EPS * slice_s))
    next_tick = time.perf_counter()
    sec_anchor = time.perf_counter()
    sent_last_sec = 0

    with psycopg.connect(SOURCE_URL, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT
                    (SELECT MAX(customer_id) FROM customers) AS max_cid,
                    (SELECT MAX(product_id)  FROM products)  AS max_pid,
                    (SELECT MAX(order_id)    FROM orders)    AS max_oid
            """)
            max_cid, max_pid, max_oid = cur.fetchone()
            print(f"[mutator] universe: customers≤{max_cid:,} products≤{max_pid:,} orders≤{max_oid:,}")

            while not stop:
                for _ in range(per_slice):
                    r = rng.random()
                    if r < 0.45:
                        # NEW order
                        cid = rng.randint(1, max_cid)
                        n_items = rng.choice([1, 1, 1, 2, 2, 3, 4])
                        total = 0
                        cur.execute(
                            "INSERT INTO orders (customer_id,status,total_cents) VALUES (%s,'pending',0) RETURNING order_id",
                            (cid,),
                        )
                        oid = cur.fetchone()[0]
                        for _ in range(n_items):
                            pid = rng.randint(1, max_pid)
                            qty = rng.choice([1, 1, 1, 2])
                            unit = rng.randint(199, 49999)
                            total += qty * unit
                            cur.execute(
                                "INSERT INTO order_items (order_id,product_id,quantity,unit_price_cents) VALUES (%s,%s,%s,%s)",
                                (oid, pid, qty, unit),
                            )
                        cur.execute("UPDATE orders SET total_cents=%s, updated_at=now() WHERE order_id=%s", (total, oid))
                        cur.execute(
                            "INSERT INTO outbox (aggregate_type,aggregate_id,event_type,payload) VALUES (%s,%s,%s,%s)",
                            ("order", str(oid), "order_placed",
                             json.dumps({"order_id": oid, "customer_id": cid, "total_cents": total})),
                        )
                        mutator_ops.labels(op="order_insert").inc()
                    elif r < 0.70:
                        # status promotion: pending → paid → shipped → delivered
                        cur.execute("""
                            UPDATE orders SET status=CASE status
                                WHEN 'pending'  THEN 'paid'
                                WHEN 'paid'     THEN 'shipped'
                                WHEN 'shipped'  THEN 'delivered'
                                ELSE status END,
                                updated_at=now()
                            WHERE order_id=%s AND status IN ('pending','paid','shipped')
                            RETURNING order_id, status""",
                            (rng.randint(1, max_oid),)
                        )
                        row = cur.fetchone()
                        if row:
                            oid, new_status = row
                            cur.execute(
                                "INSERT INTO outbox (aggregate_type,aggregate_id,event_type,payload) VALUES (%s,%s,%s,%s)",
                                ("order", str(oid), f"order_{new_status}",
                                 json.dumps({"order_id": oid, "status": new_status})),
                            )
                        mutator_ops.labels(op="order_status").inc()
                    elif r < 0.92:
                        # customer last_seen / opt-in toggle
                        cid = rng.randint(1, max_cid)
                        if rng.random() < 0.85:
                            cur.execute(
                                "UPDATE customers SET last_seen_at=now(), updated_at=now() WHERE customer_id=%s",
                                (cid,),
                            )
                            mutator_ops.labels(op="customer_seen").inc()
                        else:
                            cur.execute(
                                "UPDATE customers SET marketing_optin = NOT marketing_optin, updated_at=now() WHERE customer_id=%s",
                                (cid,),
                            )
                            mutator_ops.labels(op="customer_optin").inc()
                    else:
                        # rare product price update
                        pid = rng.randint(1, max_pid)
                        cur.execute(
                            "UPDATE products SET price_cents=price_cents + %s, updated_at=now() WHERE product_id=%s",
                            (rng.randint(-200, 200), pid),
                        )
                        mutator_ops.labels(op="product_price").inc()

                    sent_last_sec += 1

                conn.commit()

                now = time.perf_counter()
                if now - sec_anchor >= 1.0:
                    mutator_eps.set(sent_last_sec / (now - sec_anchor))
                    sec_anchor = now
                    sent_last_sec = 0

                next_tick += slice_s
                sleep_for = next_tick - time.perf_counter()
                if sleep_for > 0:
                    time.sleep(sleep_for)
                else:
                    next_tick = time.perf_counter()

    print("[mutator] stopped.")


if __name__ == "__main__":
    main()
