"""Mock Segment-style webhook listener.

POSTs to /v1/track are echoed + counted. State persists to /tmp/segment.jsonl
so tests can assert exactly-once delivery (idempotent re-runs of the worker
should not double-write).

Run inside the rc-mock-cdp container via docker compose — see infra/.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from threading import Lock

from flask import Flask, jsonify, request


app = Flask(__name__)
JOURNAL = Path("/tmp/segment.jsonl")
JOURNAL.parent.mkdir(parents=True, exist_ok=True)
_lock = Lock()
_received = 0


@app.get("/")
def root():
    return jsonify({"ok": True, "received": _received})


@app.get("/healthz")
def healthz():
    return jsonify({"status": "ok", "received": _received})


@app.post("/v1/track")
def track():
    global _received
    payload = request.get_json(force=True, silent=True) or {}
    with _lock, JOURNAL.open("a") as f:
        f.write(json.dumps({"received": payload}) + "\n")
        _received += 1
    return jsonify({"ok": True, "received_id": _received}), 202


@app.get("/_journal/count")
def journal_count():
    if not JOURNAL.exists():
        return jsonify({"count": 0})
    with JOURNAL.open() as f:
        return jsonify({"count": sum(1 for _ in f)})


@app.post("/_journal/reset")
def journal_reset():
    global _received
    with _lock:
        JOURNAL.write_text("")
        _received = 0
    return jsonify({"ok": True})


if __name__ == "__main__":
    port = int(os.getenv("MOCK_CDP_PORT", "5050"))
    print(f"mock-segment listening on 0.0.0.0:{port}")
    app.run(host="0.0.0.0", port=port)
