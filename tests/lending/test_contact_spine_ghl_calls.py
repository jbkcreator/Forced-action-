"""R1 1.1: a GHL call shows once on the card, whichever GHL call type it is (no database)."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from config.lending_contact_spine import GHL_HISTORY_DAYS
from src.lending.spine.card import LoadedCard, finish_card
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


# R1 1.1 gap fix: a cut timeline says how much it did not show

def _touches(n):
    return [Touch(AT - timedelta(hours=i), "batchdialer", "call", "outbound", None, f"call:bd:{i}") for i in range(n)]


def _card_with(n):
    loaded = LoadedCard(contact_id=1, display_name="A", keys=KEYS, phones=[], emails=[], entities=[], sources=[],
                        local=_touches(n))
    return finish_card(loaded, remote=[], limit=50)


def test_a_timeline_over_the_limit_keeps_the_total():
    result = merge_touches(_touches(73), KEYS, remote=[], limit=50)
    assert len(result.touches) == 50 and result.total == 73


def test_the_card_says_how_many_touches_are_not_shown():
    card = _card_with(73)
    assert len(card["timeline"]) == 50 and card["total_touches"] == 73 and card["more_not_shown"] == 23
    assert card["ghl_history_days"] == GHL_HISTORY_DAYS


def test_a_card_under_the_limit_hides_nothing():
    card = _card_with(3)
    assert card["total_touches"] == 3 and card["more_not_shown"] == 0
