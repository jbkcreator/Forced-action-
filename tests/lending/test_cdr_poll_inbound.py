"""CDR poll pieces that need no database: the /last response shape and inbound-call consent."""
from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from src.lending import call_pipeline, cdr_poll


def _cdr(cid=1, **over):
    base = {"id": cid, "direction": "out", "callStartTime": "2026-09-29T15:55:00Z", "callEndTime": "2026-09-29T15:56:00Z",
            "did": "8135550100", "customerNumber": "8135550142", "disposition": "ANSWER", "duration": 60,
            "agent": {"id": 7, "firstname": "Sam", "lastname": "C"}, "contact": {"id": 9}, "campaign": {"id": 55, "name": "Inbound"}}
    base.update(over)
    return base


@pytest.fixture(autouse=True)
def campaigns(monkeypatch):
    monkeypatch.setattr(call_pipeline, "get_settings", lambda: SimpleNamespace(lending_dialer_campaign_ids="55"))


def test_last_endpoint_answering_with_a_bare_array_is_read():
    assert cdr_poll.fetch_last(lambda *a, **k: [_cdr(1), _cdr(2)]) == [_cdr(1), _cdr(2)]
    assert cdr_poll.fetch_last(lambda *a, **k: {"items": [_cdr(3)]}) == [_cdr(3)]
    assert cdr_poll.fetch_last(lambda *a, **k: []) == []
    assert cdr_poll.fetch_last(lambda *a, **k: None) == []


def test_answered_inbound_call_grants_consent_once_and_never_regrants_a_later_revocation(monkeypatch):
    db = MagicMock()
    granted = []
    monkeypatch.setattr(cdr_poll, "record_consent", lambda *a, **k: granted.append((a[1:], k)))
    item = _cdr(7, direction="in")

    db.execute.return_value.scalar.return_value = False
    stats = cdr_poll.ingest(db, [item], only_changed=False)
    assert granted[0][0] == ("+18135550142", "inbound_call") and granted[0][1]["call_id"] == "7"
    assert stats.processed == 0  # no call row for a plain inbound call

    granted.clear()
    db.execute.return_value.scalar.return_value = True  # live grant, or revoked after this call
    cdr_poll.ingest(db, [item], only_changed=True)
    assert not granted


def test_unanswered_or_other_campaign_inbound_call_grants_nothing(monkeypatch):
    db = MagicMock()
    db.execute.return_value.scalar.return_value = False
    granted = []
    monkeypatch.setattr(cdr_poll, "record_consent", lambda *a, **k: granted.append(a))
    cdr_poll.ingest(db, [_cdr(8, direction="in", duration=0), _cdr(9, direction="in", campaign={"id": 999})], only_changed=False)
    assert not granted


def test_consent_failure_does_not_stop_ingestion(monkeypatch):
    db = MagicMock()
    db.execute.return_value.scalar.return_value = False
    monkeypatch.setattr(cdr_poll, "record_consent", MagicMock(side_effect=RuntimeError("db")))
    stats = cdr_poll.ingest(db, [_cdr(10, direction="in")], only_changed=False)
    assert stats.seen == 1 and stats.failed == 0
    db.rollback.assert_called()


# ── DNC on a call outside the lending campaigns ──────────────────────────────

@pytest.fixture
def processed(monkeypatch):
    calls = []
    monkeypatch.setattr(cdr_poll, "process_event", lambda db, ev: calls.append(ev.call_id) or SimpleNamespace())
    monkeypatch.setattr(cdr_poll, "follow_up", lambda recorded, run: None)
    return calls


def test_inbound_dnc_from_a_known_lead_is_processed(monkeypatch, processed):
    monkeypatch.setattr(cdr_poll, "known_lead_phones", lambda db, phones: {"+18135550142"})
    item = _cdr(8, direction="in", disposition="DNC_REQUEST", campaign={"id": 999})
    stats = cdr_poll.ingest(MagicMock(), [item], only_changed=False)
    assert processed == ["8"] and stats.processed == 1


def test_inbound_dnc_from_unknown_number_is_still_ignored(monkeypatch, processed):
    monkeypatch.setattr(cdr_poll, "known_lead_phones", lambda db, phones: set())
    cdr_poll.ingest(MagicMock(), [_cdr(8, direction="in", disposition="DNC_REQUEST", campaign={})], only_changed=False)
    assert processed == []


def test_no_lead_lookup_without_an_outside_dnc(monkeypatch, processed):
    lookups = []
    monkeypatch.setattr(cdr_poll, "known_lead_phones", lambda db, phones: lookups.append(phones) or set())
    cdr_poll.ingest(MagicMock(), [_cdr(8, direction="in", campaign={"id": 999})], only_changed=False)
    assert lookups == []


# ── Missed inbound calls for the unified inbox (R1 1.5) ──────────────────────

@pytest.fixture
def missed(monkeypatch, processed):
    recorded = []
    monkeypatch.setattr(cdr_poll, "_record_missed_inbound", lambda db, ev: recorded.append(ev.call_id))
    return recorded


def test_a_known_lead_calling_back_with_no_campaign_and_no_answer_reaches_the_inbox(monkeypatch, missed):
    """Review (PR #488) finding 2: a lead calling back has no campaign; the missed call is still recorded."""
    monkeypatch.setattr(cdr_poll, "known_lead_phones", lambda db, phones: {"+18135550142"})
    cdr_poll.ingest(MagicMock(), [_cdr(8, direction="in", duration=0, campaign={})], only_changed=False)
    assert missed == ["8"]


def test_an_unknown_caller_with_no_lending_campaign_is_not_admitted(monkeypatch, missed):
    monkeypatch.setattr(cdr_poll, "known_lead_phones", lambda db, phones: set())
    cdr_poll.ingest(MagicMock(), [_cdr(8, direction="in", duration=0, campaign={"id": 999})], only_changed=False)
    assert missed == []


def test_a_missed_call_in_a_lending_campaign_needs_no_lead_lookup(monkeypatch, missed):
    lookups = []
    monkeypatch.setattr(cdr_poll, "known_lead_phones", lambda db, phones: lookups.append(phones) or set())
    cdr_poll.ingest(MagicMock(), [_cdr(8, direction="in", duration=0)], only_changed=False)
    assert missed == ["8"] and lookups == []


def test_a_failed_lead_lookup_admits_only_lending_campaign_calls(monkeypatch, missed):
    def broken(db, phones):
        raise RuntimeError("db down")

    monkeypatch.setattr(cdr_poll, "known_lead_phones", broken)
    cdr_poll.ingest(MagicMock(), [_cdr(8, direction="in", duration=0, campaign={}),
                                  _cdr(9, direction="in", duration=0)], only_changed=False)
    assert missed == ["9"]
