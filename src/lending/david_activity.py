"""David's activity for one ET day: calls, voicemails, texts and emails he made in GoHighLevel, his BatchDialer
calls, the day's bookings and show rate, and the leads he flagged for Josh.

BatchDialer calls come from lending.call_dispositions (``call_source = 'batchdialer'``), credited to him by his
BatchDialer agent id (LENDING_DAVID_BD_AGENT_ID, stored as ``caller_seat``). A predictive dial nobody answered has no
agent, so "dials in his campaigns" counts every dial of the campaigns he worked that day; connected calls, talk
time and results are his own. A voicemail a lead left him (inbound GHL call, status voicemail) is a voicemail
received, not talk time.

Calls, texts and emails come from the GHL conversations API (Version 2021-04-15), not lending.call_dispositions:
the GHL call import stores no GHL user, so a GHL call there cannot be credited to David. A message counts as his
when its ``userId`` is LENDING_DAVID_GHL_USER_ID; workflow and campaign messages carry no ``userId`` and are left out.

* conversations are read newest first (``sortBy=last_message_date``) and the walk stops at the first one whose last
  message is before the day; each conversation's messages are read newest first until one is before the day
* call outcome and talk time use ``ghl_calls.call_state`` / ``call_duration_seconds`` (the shapes seen live)
* Booked = today's Booked stage entries in lending.ghl_stage_events (BOOKED_STAGE_KEYS; B1, 2026-11-03: the stage is
  the count David's bonus uses, not the caller-reported BOOKED disposition); Held = today's Held stage entries. Both
  cover every caller. Show rate = Held today / Booked today, as on the scoreboard's Held ÷ Booked (stage)
* flagged leads = contacts carrying LENDING_FLAGGED_TAG now (GHL keeps no date for a tag)

Verified live 2026-10-29: ``userId`` on a hand-sent SMS, email and call, and the tag filter shape of the contact search.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from typing import Any, Callable, Iterator, Mapping, Optional
from zoneinfo import ZoneInfo

from sqlalchemy import text

from config.lending_compliance import DEFAULT_TZ
from config.lending_dispositions import (
    BOOKED_CODE, BOOKED_STAGE_KEYS, GHL_CONNECTED_STATES, GHL_FAILED_STATUSES, GHL_VOICEMAIL_STATES, SHOWED_STAGE_KEYS,
)
from src.lending.ghl_calls import GHL_CONVERSATIONS_VERSION, call_duration_seconds, call_state, message_time

logger = logging.getLogger(__name__)

CONVERSATION_PAGE_SIZE = 100
MAX_CONVERSATION_PAGES = 20   # 2,000 conversations touched in one day: far above the lending volume
MAX_MESSAGE_PAGES = 20
CONTACT_PAGE_SIZE = 100
MAX_CONTACT_PAGES = 5
MAX_FLAGGED_SHOWN = 15

CALL, SMS, EMAIL = "TYPE_CALL", "TYPE_SMS", "TYPE_EMAIL"

Get = Callable[..., Any]   # (url, **kwargs) -> response
Post = Callable[..., Any]


@dataclass(frozen=True)
class FlaggedLead:
    contact_id: str
    name: str


@dataclass
class DavidActivity:
    day: date
    dials: int = 0
    contacts_reached: int = 0
    voicemails: int = 0
    inbound_answered: int = 0
    talk_seconds: int = 0
    texts: int = 0
    emails: int = 0
    booked: int = 0
    held: int = 0
    voicemails_received: int = 0
    flagged: list[FlaggedLead] = field(default_factory=list)
    ghl_read_failed: bool = False
    bd_included: bool = False
    bd_dials: int = 0
    bd_connected: int = 0
    bd_talk_seconds: int = 0
    bd_voicemails_left: int = 0
    bd_callbacks: int = 0
    bd_booked_reported: int = 0
    bd_read_failed: bool = False

    @property
    def show_rate(self) -> Optional[float]:
        """Held today / Booked today; None when nothing was booked. Different calls, not a conversion rate."""
        return self.held / self.booked if self.booked else None


def day_bounds(day: date) -> tuple[datetime, datetime]:
    tz = ZoneInfo(DEFAULT_TZ)
    return datetime.combine(day, time.min, tzinfo=tz), datetime.combine(day + timedelta(days=1), time.min, tzinfo=tz)


def count_messages(activity: DavidActivity, messages: list[Mapping[str, Any]], user_id: str,
                   start: datetime, end: datetime) -> None:
    """Add David's messages dated within [start, end) to ``activity``."""
    for message in messages:
        if not user_id or message.get("userId") != user_id:
            continue
        sent = message_time(message)
        if sent is None or not (start <= sent < end):
            continue
        kind, outbound = message.get("messageType"), message.get("direction") == "outbound"
        if kind == CALL:
            state = (call_state(message) or "").lower()
            if outbound:
                activity.dials += 1
                activity.voicemails += state in GHL_VOICEMAIL_STATES
                activity.contacts_reached += state in GHL_CONNECTED_STATES
            elif state in GHL_VOICEMAIL_STATES:  # a lead left him a voicemail: a callback to return, not talk time
                activity.voicemails_received += 1
                continue
            else:
                activity.inbound_answered += state in GHL_CONNECTED_STATES
            activity.talk_seconds += call_duration_seconds(message) or 0
        elif outbound and kind in (SMS, EMAIL) and str(message.get("status") or "").lower() not in GHL_FAILED_STATUSES:
            if kind == SMS:
                activity.texts += 1
            else:
                activity.emails += 1


def _conversation_ms(conversation: Mapping[str, Any]) -> Optional[int]:
    try:
        return int(conversation.get("lastMessageDate"))
    except (TypeError, ValueError):
        return None


def conversations_since(get: Get, base: str, headers: Mapping[str, str], location_id: str,
                        start: datetime) -> Iterator[str]:
    """Ids of the conversations whose last message is at or after ``start``, newest first, each once (a page
    boundary on a shared timestamp can return a conversation twice)."""
    for conversation in recent_conversations(get, base, headers, location_id, start):
        yield conversation["id"]


def recent_conversations(get: Get, base: str, headers: Mapping[str, str], location_id: str,
                         start: datetime) -> Iterator[Mapping[str, Any]]:
    """The conversations (as GHL returns them: ``id``, ``contactId``, ``phone``, ``lastMessageDate``, ...) whose
    last message is at or after ``start``, newest first, each once. Raises on an HTTP error."""
    start_ms = int(start.timestamp() * 1000)
    cursor: Optional[int] = None
    seen: set[str] = set()
    for _ in range(MAX_CONVERSATION_PAGES):
        params = {"locationId": location_id, "limit": CONVERSATION_PAGE_SIZE, "sortBy": "last_message_date",
                  "sort": "desc", **({"startAfterDate": cursor} if cursor else {})}
        response = get(f"{base}/conversations/search", headers=headers, params=params)
        response.raise_for_status()
        page = (response.json() or {}).get("conversations") or []
        for conversation in page:
            last = _conversation_ms(conversation)
            if last is not None and last < start_ms:
                return
            if conversation["id"] not in seen:
                seen.add(conversation["id"])
                yield conversation
        last_on_page = _conversation_ms(page[-1]) if page else None
        if len(page) < CONVERSATION_PAGE_SIZE or last_on_page is None or last_on_page == cursor:
            return
        cursor = last_on_page
    logger.warning("[david-activity] stopped after %d pages of conversations", MAX_CONVERSATION_PAGES)


def messages_since(get: Get, base: str, headers: Mapping[str, str], conversation_id: str,
                   start: datetime) -> list[dict[str, Any]]:
    """A conversation's messages from ``start`` on (pages are newest first; stops at the first older message)."""
    found: list[dict[str, Any]] = []
    cursor: Optional[str] = None
    for _ in range(MAX_MESSAGE_PAGES):
        params = {"limit": 100, **({"lastMessageId": cursor} if cursor else {})}
        response = get(f"{base}/conversations/{conversation_id}/messages", headers=headers, params=params)
        response.raise_for_status()
        body = response.json() or {}
        listing = body.get("messages") or []
        if isinstance(listing, dict):  # the spec nests the list: {"messages": {"messages": [...], "nextPage": ..}}
            body, listing = listing, listing.get("messages") or []
        batch = [m for m in listing if isinstance(m, dict)]
        for message in batch:
            sent = message_time(message)
            if sent is not None and sent < start:
                return found
            found.append(message)
        next_cursor = body.get("lastMessageId")
        if not (body.get("nextPage") and batch and next_cursor and next_cursor != cursor):
            return found
        cursor = next_cursor
    logger.warning("[david-activity] conversation %s: stopped after %d pages", conversation_id, MAX_MESSAGE_PAGES)
    return found


def flagged_leads(post: Post, base: str, headers: Mapping[str, str], location_id: str, tag: str) -> list[FlaggedLead]:
    """Contacts carrying ``tag`` now (GHL v2 contact search, tags ``contains`` filter)."""
    leads: list[FlaggedLead] = []
    for page in range(1, MAX_CONTACT_PAGES + 1):
        response = post(f"{base}/contacts/search", headers=headers,
                        json={"locationId": location_id, "page": page, "pageLimit": CONTACT_PAGE_SIZE,
                              "filters": [{"field": "tags", "operator": "contains", "value": tag}]})
        response.raise_for_status()
        contacts = (response.json() or {}).get("contacts") or []
        for c in contacts:
            if c.get("id"):
                name = " ".join(p for p in (c.get("firstName"), c.get("lastName")) if p) or c.get("contactName") or "(no name)"
                leads.append(FlaggedLead(c["id"], str(name)))
        if len(contacts) < CONTACT_PAGE_SIZE:
            break
    return leads


def stage_counts(db, day: date) -> tuple[int, int]:
    """(booked, held) stage entries on ``day``. A missing table or failed query reports 0 / 0 rather than losing
    the rest of the summary; the savepoint keeps the outer transaction usable."""
    try:
        with db.begin_nested():
            return read_stage_counts(db, day)
    except Exception as exc:
        logger.warning("[david-activity] stage query failed, reporting 0: %s", type(exc).__name__)
        return 0, 0


def read_stage_counts(db, day: date) -> tuple[int, int]:
    """(booked, held) stage entries on ``day``; raises when the query fails."""
    start, end = day_bounds(day)
    row = db.execute(
        text("SELECT (SELECT count(*) FROM lending.ghl_stage_events WHERE stage_key = ANY(:booked) "
             "AND event_at >= :start AND event_at < :end), "
             "(SELECT count(*) FROM lending.ghl_stage_events WHERE stage_key = ANY(:held) "
             "AND event_at >= :start AND event_at < :end)"),
        {"booked": sorted(BOOKED_STAGE_KEYS), "held": sorted(SHOWED_STAGE_KEYS), "start": start, "end": end},
    ).one()
    return int(row[0] or 0), int(row[1] or 0)


_BD_COUNTS = text("""
    WITH day_calls AS (
        SELECT dialer_campaign_id, caller_seat, talk_duration_sec, disposition FROM lending.call_dispositions
         WHERE call_source = 'batchdialer' AND direction = 'outbound' AND call_ended_at >= :start AND call_ended_at < :end
    ), mine AS (SELECT * FROM day_calls WHERE caller_seat = :agent_id)
    SELECT (SELECT count(*) FROM day_calls WHERE dialer_campaign_id IN (SELECT dialer_campaign_id FROM mine)),
           count(*) FILTER (WHERE coalesce(talk_duration_sec, 0) > 0),
           coalesce(sum(talk_duration_sec), 0),
           count(*) FILTER (WHERE disposition = :voicemail),
           count(*) FILTER (WHERE disposition = :callback),
           count(*) FILTER (WHERE disposition = :booked)
      FROM mine
""")


def batchdialer_counts(db, day: date, agent_id: str) -> dict[str, int]:
    """His BatchDialer numbers for ``day`` in one query (keys = the ``bd_*`` fields of DavidActivity)."""
    start, end = day_bounds(day)
    row = db.execute(_BD_COUNTS, {"start": start, "end": end, "agent_id": agent_id, "voicemail": "LEFT_VOICEMAIL",
                                  "callback": "CALLBACK_REQUESTED", "booked": BOOKED_CODE}).one()
    keys = ("bd_dials", "bd_connected", "bd_talk_seconds", "bd_voicemails_left", "bd_callbacks", "bd_booked_reported")
    return {key: int(value or 0) for key, value in zip(keys, row)}


def _add_batchdialer(db, activity: DavidActivity, agent_id: str) -> None:
    """A failed query marks ``bd_read_failed`` and keeps zeros; the savepoint keeps the outer transaction usable."""
    activity.bd_included = True
    try:
        with db.begin_nested():
            for key, value in batchdialer_counts(db, activity.day, agent_id).items():
                setattr(activity, key, value)
    except Exception as exc:
        activity.bd_read_failed = True
        logger.warning("[david-activity] BatchDialer query failed for %s: %s", activity.day, type(exc).__name__)


def build_activity(db, day: date, *, user_id: str, flagged_tag: str, get: Get, post: Post, base: str,
                   headers: Mapping[str, str], location_id: str, bd_agent_id: str = "") -> DavidActivity:
    """The day's numbers. A failed GHL read marks ``ghl_read_failed`` and keeps whatever was counted. No BatchDialer
    agent id = no BatchDialer section."""
    activity = DavidActivity(day)
    activity.booked, activity.held = stage_counts(db, day)
    if bd_agent_id:
        _add_batchdialer(db, activity, bd_agent_id)
    start, end = day_bounds(day)
    try:
        for conversation_id in conversations_since(get, base, headers, location_id, start):
            count_messages(activity, messages_since(get, base, headers, conversation_id, start), user_id, start, end)
    except Exception as exc:  # class only: GHL errors can echo request detail
        activity.ghl_read_failed = True
        logger.warning("[david-activity] GHL message read failed for %s: %s", day, type(exc).__name__)
    if flagged_tag:
        try:
            activity.flagged = flagged_leads(post, base, headers, location_id, flagged_tag)
        except Exception as exc:
            activity.ghl_read_failed = True
            logger.warning("[david-activity] GHL flagged-lead read failed for %s: %s", day, type(exc).__name__)
    return activity


def ghl_transport(api_key: str) -> tuple[Get, Post, Mapping[str, str]]:
    from src.lending.ghl_account import ghl_headers
    from src.services import ghl_webhook

    return (lambda url, **kw: ghl_webhook._ghl_request("GET", url, **kw),
            lambda url, **kw: ghl_webhook._ghl_request("POST", url, **kw),
            ghl_headers(api_key, GHL_CONVERSATIONS_VERSION))


def _minutes(seconds: int) -> str:
    if seconds < 60:
        return f"{seconds}s"
    return f"{seconds // 60}m" if seconds < 3600 else f"{seconds // 3600}h {seconds % 3600 // 60}m"


def format_slack(a: DavidActivity, contact_url: Callable[[str], Optional[str]] = lambda _id: None) -> str:
    show = f"{a.show_rate:.0%}" if a.show_rate is not None else "–"
    lines = [
        f"*David · end of day · {a.day:%a %b} {a.day.day}, {a.day.year}*",
        f"GHL · Dials {a.dials} · Contacts reached {a.contacts_reached} · Voicemails {a.voicemails} · "
        f"Inbound answered {a.inbound_answered} · Talk time {_minutes(a.talk_seconds)}",
    ]
    if a.bd_included:
        lines.append(
            f"BatchDialer · Dials in his campaigns {a.bd_dials} · Connected {a.bd_connected} · "
            f"Talk time {_minutes(a.bd_talk_seconds)} · Voicemails left {a.bd_voicemails_left} · "
            f"Callbacks {a.bd_callbacks} · Booked (caller-reported) {a.bd_booked_reported}")
    if a.voicemails_received:
        lines.append(f"Voicemails received {a.voicemails_received} _(leads calling back: return these)_")
    lines += [
        f"Texts {a.texts} · Emails {a.emails}",
        f"Booked {a.booked} · Held {a.held} · Show rate {show} _(all callers today)_",
    ]
    if a.flagged:
        lines += ["", f"*Flagged for Josh ({len(a.flagged)})*"]
        for lead in a.flagged[:MAX_FLAGGED_SHOWN]:
            url = contact_url(lead.contact_id)
            name = lead.name.replace("<", "").replace(">", "").replace("|", "")
            lines.append(f"• <{url}|{name}>" if url else f"• {name}")
        if len(a.flagged) > MAX_FLAGGED_SHOWN:
            lines.append(f"... and {len(a.flagged) - MAX_FLAGGED_SHOWN} more")
    else:
        lines += ["", "No leads flagged."]
    if a.ghl_read_failed:
        lines += ["", ":warning: GoHighLevel could not be read in full: the GHL numbers may be low."]
    if a.bd_read_failed:
        lines += ["", ":warning: BatchDialer calls could not be read: the BatchDialer numbers show 0."]
    return "\n".join(lines)
