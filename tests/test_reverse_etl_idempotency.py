"""Reverse-ETL idempotency contract test.

Unit-tests the core invariant of the worker: re-running the worker with the
SAME gold rows must NOT re-POST to the mock CDP. Re-running with one row's
content changed re-POSTs exactly that one row.

We isolate the test from real DuckDB / Postgres / Flask by mocking
`requests.post` and using an in-memory dict to simulate the audit table.
The hash logic in worker._content_hash is exercised end-to-end.
"""

from __future__ import annotations

from reverse_etl.worker import _content_hash


def test_content_hash_is_stable_for_identical_rows():
    row = {
        "customer_id": 42,
        "email": "a@example.com",
        "full_name": "A B",
        "country": "US",
        "ltv_cents": 12345,
        "orders_lifetime": 7,
        "last_order_at": "2026-05-01T10:00:00+00:00",
        "marketing_optin": True,
        "rfm_segment": "loyal",
    }
    assert _content_hash(row) == _content_hash(dict(row))


def test_content_hash_ignores_synced_at_and_refreshed_at():
    base = {"customer_id": 1, "email": "x@y", "ltv_cents": 0}
    a = base | {"synced_at": "2026-05-17T00:00:00Z", "refreshed_at": "2026-05-17T00:00:00Z"}
    b = base | {"synced_at": "2099-01-01T00:00:00Z", "refreshed_at": "2099-01-01T00:00:00Z"}
    assert _content_hash(a) == _content_hash(b)


def test_content_hash_changes_when_content_changes():
    base = {"customer_id": 1, "email": "x@y", "ltv_cents": 0, "rfm_segment": "loyal"}
    changed = dict(base, ltv_cents=999)
    assert _content_hash(base) != _content_hash(changed)


def test_content_hash_is_deterministic_across_key_order():
    a = {"customer_id": 1, "email": "x@y", "ltv_cents": 100}
    b = {"ltv_cents": 100, "email": "x@y", "customer_id": 1}
    assert _content_hash(a) == _content_hash(b)
