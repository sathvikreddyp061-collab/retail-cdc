"""Mock-CDP webhook unit tests — happy path, journaling, reset."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from scripts import mock_segment


@pytest.fixture
def client(tmp_path, monkeypatch):
    # Redirect the journal to a tmp path so tests don't stomp /tmp/segment.jsonl
    monkeypatch.setattr(mock_segment, "JOURNAL", tmp_path / "segment.jsonl")
    mock_segment._received = 0
    mock_segment.app.config["TESTING"] = True
    with mock_segment.app.test_client() as c:
        yield c


def test_post_returns_202_and_journals(client):
    r = client.post("/v1/track", json={"userId": "u1", "event": "identify"})
    assert r.status_code == 202
    body = r.get_json()
    assert body["ok"] is True
    assert body["received_id"] == 1


def test_journal_count_endpoint(client):
    for i in range(3):
        client.post("/v1/track", json={"userId": f"u{i}"})
    r = client.get("/_journal/count")
    assert r.get_json()["count"] == 3


def test_journal_reset_clears(client):
    client.post("/v1/track", json={"userId": "u1"})
    client.post("/_journal/reset")
    r = client.get("/_journal/count")
    assert r.get_json()["count"] == 0
