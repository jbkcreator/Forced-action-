"""R1 1.6 G2: David's outbound GHL calls are imported for every lead type, once each, within a per-run limit.

No network, no database: the GHL reader is a fake and the database a fake that keeps the ``ghl:<message id>`` key
unique the way the real upsert does (a re-seen unchanged call returns no row). The upsert SQL itself is exercised by
the Postgres import tests.
"""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from src.lending import ghl_call_import
from src.lending.ghl_call_import import import_user_calls

NOW = datetime(2026, 12, 2, 20, 0, tzinfo=timezone.utc)
DAVID, JOSH = "user-david", "user-josh"


class FakeDb:
    def __init__(self):
        self.stored: dict[str, dict] = {}

    @contextmanager
    def begin_nested(self):
        yield

    def execute(self, statement, params=None):
        if params is None or "call_id" not in params:
            raise AssertionError("unexpected statement")
        new = params["call_id"] not in self.stored
        self.stored.setdefault(params["call_id"], dict(params))
        return SimpleNamespace(first=lambda: SimpleNamespace(inserted=True) if new else None)


@pytest.fixture(autouse=True)
def no_side_steps(monkeypatch):
    monkeypatch.setattr(ghl_call_import, "adopt_missed_call", lambda *a, **k: None)
    monkeypatch.setattr(ghl_call_import, "_snapshot_if_reached", lambda db, row: None)


def message(mid, *, user=DAVID, direction="outbound", at=NOW - timedelta(hours=1), status="completed"):
    return {"id": mid, "userId": user, "direction": direction, "dateAdded": at.isoformat(),
            "meta": {"call": {"status": status, "duration": 90}}, "conversationId": f"conv-{mid}"}


def reader(conversations, calls=None):
    def read(since, limit):
        if calls is not None:
            calls.append((since, limit))
        return conversations
    return read


def test_davids_outbound_call_to_a_non_lendingflow_lead_is_imported_once():
    db = FakeDb()
    convs = [("contact-1", "(727) 555-0101", [message("m1"), message("m2", user=JOSH),
                                              message("m3", direction="inbound")])]
    stats = import_user_calls(db, reader(convs), user_id=DAVID, now=NOW)
    assert list(db.stored) == ["ghl:m1"] and stats.imported == 1 and stats.contacts == 1
    row = db.stored["ghl:m1"]
    assert (row["direction"], row["source"], row["phone"], row["raw_outcome"]) == (
        "outbound", "ghl", "+17275550101", "ghl:completed")

    again = import_user_calls(db, reader(convs), user_id=DAVID, now=NOW + timedelta(minutes=15))
    assert len(db.stored) == 1 and again.imported == 0 and again.already_recorded == 1


def test_the_read_is_limited_and_looks_back_the_configured_hours():
    calls = []
    convs = [(f"contact-{n}", f"+1727555{n:04d}", [message(f"m{n}")]) for n in range(5)]
    stats = import_user_calls(FakeDb(), reader(convs, calls), user_id=DAVID, now=NOW, limit=3, lookback_hours=24)
    assert calls == [(NOW - timedelta(hours=24), 3)] and stats.contacts == 3


def test_a_call_older_than_the_lookback_is_not_imported():
    db = FakeDb()
    convs = [("contact-1", "+17275550101", [message("old", at=NOW - timedelta(hours=30))])]
    import_user_calls(db, reader(convs), user_id=DAVID, now=NOW, lookback_hours=24)
    assert db.stored == {}


def test_a_failed_read_stores_nothing_and_is_counted():
    def boom(since, limit):
        raise RuntimeError("GHL down")
    db = FakeDb()
    stats = import_user_calls(db, boom, user_id=DAVID, now=NOW)
    assert db.stored == {} and stats.lookup_failures == 1


def test_no_user_id_reads_nothing():
    calls = []
    assert import_user_calls(FakeDb(), reader([], calls), user_id="", now=NOW).contacts == 0 and calls == []


def test_the_reader_walks_recent_conversations_and_reads_each_ones_calls():
    from src.lending.ghl_calls import recent_conversation_calls_reader

    since_ms = int((NOW - timedelta(hours=24)).timestamp() * 1000)
    pages = {"search": {"conversations": [
        {"id": "c1", "contactId": "k1", "phone": "+17275550101", "lastMessageDate": since_ms + 5},
        {"id": "c2", "contactId": None, "phone": "+17275550102", "lastMessageDate": since_ms + 4},
        {"id": "c3", "contactId": "k3", "phone": "+17275550103", "lastMessageDate": since_ms + 3},
        {"id": "c4", "contactId": "k4", "phone": "+17275550104", "lastMessageDate": since_ms - 1}]}}
    requested = []

    def get(url, **kw):
        requested.append(url)
        body = pages["search"] if url.endswith("/conversations/search") else {
            "messages": {"messages": [{"id": f"m-{url.split('/')[-2]}"}], "nextPage": False}}
        return SimpleNamespace(raise_for_status=lambda: None, json=lambda: body)

    read = recent_conversation_calls_reader(SimpleNamespace(api_key="k", location_id="loc"), http=get)
    found = read(NOW - timedelta(hours=24), 1)
    assert [(c, p) for c, p, _ in found] == [("k1", "+17275550101")]
    assert found[0][2] == [{"id": "m-c1", "conversationId": "c1"}]
    assert sum("/messages" in u for u in requested) == 1  # the limit stops the walk before c3 is read
