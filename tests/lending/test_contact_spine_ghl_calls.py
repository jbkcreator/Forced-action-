"""R1 1.1: a GHL call shows once on the card, whichever GHL call type it is (no database)."""
from __future__ import annotations

from datetime import datetime, timezone

import pytest

from src.lending.spine.timeline import merge_touches
from src.lending.spine.touches import ContactKeys, GhlTouches, Touch

AT = datetime(2026, 11, 17, 15, 6, 31, tzinfo=timezone.utc)
KEYS = ContactKeys(phones=("+18135550122",), emails=(), ghl_contact_ids=("g1",), dialer_contact_ids=(),
                   lendingflow_lead_ids=(), loan_file_ids=())


def _ghl(*messages):
    return GhlTouches(object(), read_messages=lambda contact_id: list(messages), read_notes=lambda contact_id: [],
                      now=AT)


def _imported_call(outcome=None):
    """The call_dispositions row ghl_call_import wrote for GHL message m1 (dialer_call_id "ghl:m1")."""
    return Touch(AT, "ghl", "call", "outbound", outcome, "call:ghl:m1")


@pytest.mark.parametrize("message_type", ["TYPE_CALL", "TYPE_CAMPAIGN_CALL"])
def test_an_imported_ghl_call_appears_once(message_type):
    ghl = _ghl({"id": "m1", "messageType": message_type, "direction": "outbound", "status": "canceled",
                "dateAdded": AT.isoformat()})
    touches = merge_touches([_imported_call("NO_ANSWER")], KEYS, remote=[ghl]).touches
    assert [(t.ref, t.kind, t.outcome) for t in touches] == [("call:ghl:m1", "call", "NO_ANSWER")]


def test_a_call_with_no_disposition_keeps_the_ghl_status():
    ghl = _ghl({"id": "m1", "messageType": "TYPE_CAMPAIGN_CALL", "direction": "outbound", "status": "canceled",
                "dateAdded": AT.isoformat()})
    touches = merge_touches([_imported_call(None)], KEYS, remote=[ghl]).touches
    assert [(t.ref, t.outcome) for t in touches] == [("call:ghl:m1", "canceled")]


def test_a_campaign_call_not_imported_still_shows_as_a_call():
    ghl = _ghl({"id": "m2", "messageType": "TYPE_CAMPAIGN_CALL", "direction": "outbound", "status": "completed",
                "dateAdded": AT.isoformat()})
    touches = merge_touches([], KEYS, remote=[ghl]).touches
    assert [(t.ref, t.kind, t.outcome) for t in touches] == [("call:ghl:m2", "call", "completed")]


def test_a_text_keeps_its_message_ref():
    ghl = _ghl({"id": "m3", "messageType": "TYPE_SMS", "direction": "outbound", "dateAdded": AT.isoformat()})
    assert [t.ref for t in merge_touches([], KEYS, remote=[ghl]).touches] == ["ghl_msg:m3"]
