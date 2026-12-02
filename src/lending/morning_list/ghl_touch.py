"""R1 1.3 G1: texts and emails GoHighLevel sent (workflows included), for the morning drafts' no-touch check.

The no-touch rule (D16: no outbound text or email in NO_TOUCH_WINDOW) first read only our own sends
(``lending.pending_actions``). A GHL workflow (speed to lead, nurture, missed-call text) also texts leads, so the check
also walks the GHL conversations active since the window start, newest first (``david_activity``'s walk), and returns
the list phones with an outbound SMS or email in that window. Only conversations whose phone is on the list are read
message by message. A failed send ("failed", "undelivered") is not contact.

Fail closed: the caller makes no drafts when this read raises (a GHL outage must never cause a double text).
"""
from __future__ import annotations

from datetime import datetime
from typing import Any, Callable, Mapping, Sequence

from config.lending_dispositions import GHL_FAILED_STATUSES
from src.lending.david_activity import EMAIL, SMS, Get, messages_since, recent_conversations
from src.services.phone_utils import normalize

GhlTouched = Callable[[Sequence[str], datetime], set[str]]  # (list phones, window start) -> phones GHL messaged


def _is_outbound_text(message: Mapping[str, Any]) -> bool:
    return (message.get("direction") == "outbound" and message.get("messageType") in (SMS, EMAIL)
            and str(message.get("status") or "").lower() not in GHL_FAILED_STATUSES)


def ghl_outbound_phones(get: Get, base: str, headers: Mapping[str, str], location_id: str, phones: Sequence[str],
                        since: datetime) -> set[str]:
    """The ``phones`` (normalized) GHL sent an SMS or email to at or after ``since``. Raises on a GHL error."""
    wanted = set(phones)
    found: set[str] = set()
    if not wanted:
        return found
    for conversation in recent_conversations(get, base, headers, location_id, since):
        raw = conversation.get("phone")
        phone = normalize(raw) if raw else None
        if phone not in wanted or phone in found:
            continue
        if any(_is_outbound_text(m) for m in messages_since(get, base, headers, conversation["id"], since)):
            found.add(phone)
    return found


def ghl_touch_reader(account) -> GhlTouched:
    """The live reader on the Next Deal Lending GHL account. With no account it raises on use (fail closed)."""
    if account is None:
        def unavailable(phones: Sequence[str], since: datetime) -> set[str]:
            raise RuntimeError("the Next Deal Lending GHL account is not configured")
        return unavailable

    from src.lending.david_activity import ghl_transport
    from src.services.ghl_webhook import _GHL_BASE

    get, _post, headers = ghl_transport(account.api_key)

    def read(phones: Sequence[str], since: datetime) -> set[str]:
        return ghl_outbound_phones(get, _GHL_BASE, headers, account.location_id, phones, since)

    return read
