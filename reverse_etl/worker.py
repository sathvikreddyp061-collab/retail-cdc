"""Reverse-ETL worker — gold marts (DuckDB) → downstream Postgres + mock CDP.

Two destinations:
  1. `destinations.customer_profile` in the downstream Postgres (UPSERT keyed
     by customer_id — idempotent across restarts and re-runs).
  2. Mock Segment-style webhook at MOCK_CDP_URL — POST one `identify`-shape
     event per customer change. Idempotency keyed by `(customer_id, content_hash)`
     so a re-run that produced an identical row doesn't re-POST.
  3. `gold_mirror.{top_skus_30d, revenue_daily}` for the Vercel dashboard.

The worker is single-process and synchronous. For production-volume parity
each shard would run in its own task with the customer_id space hash-partitioned.

Prometheus on :9303 — upserts_total, posts_total, posts_skipped_idempotent,
posts_retried, last_sync_age_s.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import sys
import time
from datetime import datetime, timezone

import duckdb
import psycopg
import requests
from dotenv import load_dotenv
from prometheus_client import Counter, Gauge, start_http_server


load_dotenv()

DUCKDB_PATH = os.getenv("DUCKDB_PATH", "data/duckdb/retail.duckdb")
DEST_URL = os.getenv("DEST_PG_URL", "postgresql://destinations:destinations@localhost:5433/destinations")
MOCK_CDP_URL = os.getenv("MOCK_CDP_URL", "http://localhost:5050/v1/track")
METRICS_PORT = int(os.getenv("RETL_METRICS_PORT", "9303"))
BATCH_SIZE = int(os.getenv("RETL_BATCH_SIZE", "1000"))
HTTP_TIMEOUT = float(os.getenv("RETL_HTTP_TIMEOUT", "5"))


upserts = Counter("retl_upserts_total", "Rows upserted into downstream Postgres", ["table"])
posts_sent = Counter("retl_posts_total", "Mock-CDP POSTs sent", ["status"])
posts_skipped = Counter("retl_posts_skipped_idempotent_total", "POSTs skipped because content_hash unchanged")
posts_retried = Counter("retl_posts_retried_total", "POSTs retried after transient failure")
last_sync_age = Gauge("retl_last_sync_age_seconds", "Seconds since last successful sync")


def _content_hash(row: dict) -> str:
    """Stable hash of the row content used for idempotent webhook delivery."""
    canon = {k: row[k] for k in sorted(row) if k not in ("synced_at", "refreshed_at")}
    return hashlib.sha256(json.dumps(canon, default=str).encode()).hexdigest()


def sync_customer_profile(ddb: duckdb.DuckDBPyConnection, pg: psycopg.Connection) -> int:
    """Upsert customer_profile into downstream Postgres + emit identify events."""
    rows = ddb.execute("""
        SELECT customer_id, email, full_name, country, ltv_cents, orders_lifetime,
               last_order_at, marketing_optin, rfm_segment
        FROM main_gold.customer_profile
    """).fetchall()
    cols = ["customer_id","email","full_name","country","ltv_cents","orders_lifetime",
            "last_order_at","marketing_optin","rfm_segment"]

    # ---------- (1) Postgres upsert ----------
    with pg.cursor() as cur:
        cur.execute("""
            CREATE TEMP TABLE _retl_cp (LIKE destinations.customer_profile INCLUDING ALL)
            ON COMMIT DROP
        """)
        # COPY FROM stdin for the bulk push. Postgres distinguishes NULL via
        # the literal `\N` in text-format COPY; an empty string is a typed-zero
        # value (and fails for timestamptz / numeric columns).
        copy_cols = ",".join(cols)
        buf = io.StringIO()
        for r in rows:
            buf.write("\t".join("\\N" if v is None else str(v) for v in r))
            buf.write("\n")
        buf.seek(0)
        with cur.copy(f"COPY _retl_cp ({copy_cols}) FROM STDIN") as cp:
            cp.write(buf.read())
        cur.execute(f"""
            INSERT INTO destinations.customer_profile ({copy_cols}, synced_at)
            SELECT {copy_cols}, now() FROM _retl_cp
            ON CONFLICT (customer_id) DO UPDATE SET
                email = EXCLUDED.email,
                full_name = EXCLUDED.full_name,
                country = EXCLUDED.country,
                ltv_cents = EXCLUDED.ltv_cents,
                orders_lifetime = EXCLUDED.orders_lifetime,
                last_order_at = EXCLUDED.last_order_at,
                marketing_optin = EXCLUDED.marketing_optin,
                rfm_segment = EXCLUDED.rfm_segment,
                synced_at = now()
        """)
        upserts.labels(table="customer_profile").inc(len(rows))
    pg.commit()
    print(f"  upserted {len(rows):,} customer_profile rows")

    # ---------- (2) Mock-CDP webhook with idempotency ----------
    # Look at recent segment_audit for hashes we've already delivered.
    with pg.cursor() as cur:
        cur.execute("""
            SELECT customer_id, payload->>'__content_hash' AS h
            FROM destinations.segment_audit
            WHERE event = 'identify'
            ORDER BY delivered_at DESC
            LIMIT 100000
        """)
        seen: dict[int, str] = {r[0]: r[1] for r in cur.fetchall()}

    sent = skipped = retried = 0
    with pg.cursor() as cur:
        for r in rows:
            payload = {col: val for col, val in zip(cols, r, strict=True)}
            payload["__content_hash"] = _content_hash(payload)
            payload["timestamp"] = datetime.now(timezone.utc).isoformat()

            if seen.get(payload["customer_id"]) == payload["__content_hash"]:
                skipped += 1
                posts_skipped.inc()
                continue

            event_body = {
                "userId": str(payload["customer_id"]),
                "event": "identify",
                "properties": payload,
            }

            # Manual json.dumps so we can pass default=str for datetimes
            body_str = json.dumps(event_body, default=str)
            headers = {"Content-Type": "application/json"}

            ok = False
            for attempt in range(3):
                try:
                    resp = requests.post(MOCK_CDP_URL, data=body_str, headers=headers, timeout=HTTP_TIMEOUT)
                    if 200 <= resp.status_code < 300:
                        ok = True
                        break
                    else:
                        retried += 1
                        posts_retried.inc()
                except requests.RequestException:
                    retried += 1
                    posts_retried.inc()
                time.sleep(0.1 * (attempt + 1))

            if ok:
                sent += 1
                posts_sent.labels(status="ok").inc()
                cur.execute(
                    """INSERT INTO destinations.segment_audit
                       (customer_id, event, payload, delivery_attempt)
                       VALUES (%s, 'identify', %s::jsonb, %s)""",
                    (payload["customer_id"], json.dumps(payload, default=str),
                     1 if not retried else retried),
                )
            else:
                posts_sent.labels(status="error").inc()
    pg.commit()
    print(f"  posted {sent:,} identify events  (skipped idempotent={skipped:,}, retries={retried:,})")
    return len(rows)


def sync_dashboard_mirrors(ddb: duckdb.DuckDBPyConnection, pg: psycopg.Connection) -> None:
    """Refresh the Vercel-facing gold_mirror tables via TRUNCATE+COPY.

    pandas widens int → float when a column has NULL, so we cast back to the
    pg-expected type before serializing — INVALID_TEXT_REPRESENTATION on
    `21.0` vs INTEGER is a typical pandas-to-Postgres gotcha.
    """
    int_cols = {
        "units_30d", "revenue_cents_30d",
        "orders", "revenue_cents", "new_customers", "refunds_cents",
    }
    for src, dst, cols in [
        ("main_gold.top_skus_30d", "gold_mirror.top_skus_30d",
         ["sku","name","category","units_30d","revenue_cents_30d"]),
        ("main_gold.revenue_daily", "gold_mirror.revenue_daily",
         ["day","orders","revenue_cents","new_customers","refunds_cents"]),
    ]:
        df = ddb.execute(f"SELECT {', '.join(cols)} FROM {src}").df()
        for c in cols:
            if c in int_cols and c in df.columns:
                df[c] = df[c].fillna(0).astype("int64")
        with pg.cursor() as cur:
            cur.execute(f"TRUNCATE TABLE {dst}")
            if not df.empty:
                buf = io.StringIO()
                df.to_csv(buf, index=False, header=False)
                buf.seek(0)
                with cur.copy(f"COPY {dst} ({','.join(cols)}) FROM STDIN WITH (FORMAT CSV)") as cp:
                    cp.write(buf.read())
            upserts.labels(table=dst).inc(len(df))
        pg.commit()
        print(f"  refreshed {dst}: {len(df):,} rows")


def main() -> int:
    if not os.path.exists(DUCKDB_PATH):
        print(f"ERROR: {DUCKDB_PATH} not found — run `make dbt` first", file=sys.stderr)
        return 2
    print(f"[rev-etl] duckdb={DUCKDB_PATH} dest={DEST_URL.split('@')[-1]} cdp={MOCK_CDP_URL}")
    start_http_server(METRICS_PORT)

    t0 = time.time()
    ddb = duckdb.connect(DUCKDB_PATH, read_only=True)
    with psycopg.connect(DEST_URL, autocommit=False) as pg:
        sync_customer_profile(ddb, pg)
        sync_dashboard_mirrors(ddb, pg)

    last_sync_age.set(time.time() - t0)
    print(f"\ndone in {time.time()-t0:.1f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
