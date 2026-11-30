"""Poll BatchDialer call records (CDRs) into lending.call_dispositions.

/v2/cdrs/last returns CDRs newer than a server-side watermark for this API key, so it is
the fast path but can lose calls if we die after reading. /v2/cdrs (stateless, by day) is
the safety net: the rescan re-reads today and the previous day(s) and only processes rows that are
new or whose disposition / end time changed.
"""
from __future__ import annotations

import dataclasses
import logging
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable, Iterator, Optional
from urllib.parse import urlencode

from sqlalchemy import text

from config.lending_dispositions import DNC_CODE
from config.lending_unified_inbox import CHANNEL_MISSED_CALL, SOURCE_BATCHDIALER
from src.lending.call_pipeline import follow_up, lending_campaign_ids, process_event
from src.lending.consent import record_consent
from src.lending.dispositions import DialerCallEvent, normalize_code, parse_event
from src.lending.inbox.unified_triage import InboundItem, record_inbound
from src.services.phone_utils import normalize

logger = logging.getLogger(__name__)

Http = Callable[..., Any]


@dataclass
class IngestStats:
    """`seen` counts every fetched item, filtered ones included; the rest count lending outbound calls only."""

    seen: int = 0
    processed: int = 0
    skipped: int = 0
    failed: int = 0

    def __add__(self, other: "IngestStats") -> "IngestStats":
        return IngestStats(self.seen + other.seen, self.processed + other.processed,
                           self.skipped + other.skipped, self.failed + other.failed)


def _path(path: str, **params: Any) -> str:
    query = urlencode({k: v for k, v in params.items() if v is not None})
    return f"{path}?{query}" if query else path


def fetch_last(http: Http) -> list[dict]:
    body = http("GET", "/v2/cdrs/last")
    if isinstance(body, dict):  # /last has answered with a bare array; /v2/cdrs wraps it in {"items": ...}
        return list(body.get("items") or [])
    return list(body or []) if isinstance(body, list) else []


def iter_day(http: Http, day: date, *, max_pages: int = 200) -> Iterator[dict]:
    cursor: Optional[str] = None
    seen_cursors: set[str] = set()
    for _ in range(max_pages):
        # Plain date only: BatchDialer answers callDate=YYYY-MM-DD, but returns an empty list for a
        # timestamp such as YYYY-MM-DDT00:00:00Z (checked live 2026-10-06).
        body = http("GET", _path("/v2/cdrs", callDate=day.isoformat(), pagelength=100, next_page=cursor))
        if not isinstance(body, dict):
            logger.warning("[lending] CDR day scan for %s ended early: non-dict response", day)
            return
        yield from body.get("items") or []
        cursor = body.get("nextPage")
        if not cursor:
            return
        if cursor in seen_cursors:
            logger.warning("[lending] CDR day scan for %s stopped: repeated cursor", day)
            return
        seen_cursors.add(cursor)
    logger.warning("[lending] CDR day scan stopped at %d pages for %s", max_pages, day)


def _changed(db, events: list[DialerCallEvent]) -> list[DialerCallEvent]:
    if not events:
        return events
    rows = db.execute(
        text("SELECT dialer_call_id, raw_event->>'disposition', raw_event->>'callEndTime', raw_event->>'duration', "
             "disposition, opt_out_propagated_at, phone "
             "FROM lending.call_dispositions WHERE dialer_call_id = ANY(:ids)"),
        {"ids": [e.call_id for e in events]},
    ).all()
    stored = {r[0]: (r[1], r[2], r[3]) for r in rows}
    # committed before the opt-out hook failed; a phoneless row cannot be retried, so do not reselect it
    unpropagated_dnc = {r[0] for r in rows if r[4] == DNC_CODE and r[5] is None and r[6] is not None}

    def key(e: DialerCallEvent):
        duration = e.raw.get("duration")
        return (e.raw.get("disposition"), e.raw.get("callEndTime"), None if duration is None else str(duration))

    return [e for e in events if e.call_id in unpropagated_dnc or stored.get(e.call_id) != key(e)]


def _finished(ev: DialerCallEvent) -> DialerCallEvent:
    """Every CDR is a finished dial: make sure it carries an end time so the attempt counts."""
    if ev.ended_at is not None:
        return ev
    end = ev.started_at + timedelta(seconds=ev.duration or 0) if ev.started_at else datetime.now(timezone.utc)
    return dataclasses.replace(ev, ended_at=end)


def _grant_inbound_consent(db, ev: DialerCallEvent) -> None:
    """An answered inbound call is consent to text (client Q27). Inbound calls get no call row, so this
    is the only place the poller sees them. Skipped when a live grant exists or the number opted out
    after this call, so the day rescan never re-grants a revoked consent."""
    phone = normalize(ev.phone) if ev.phone else None
    if not phone:
        return
    at = ev.started_at or ev.ended_at or datetime.now(timezone.utc)
    if db.execute(
        text("SELECT EXISTS (SELECT 1 FROM lending.text_consents WHERE phone = :p AND source = 'inbound_call' "
             "AND (revoked_at IS NULL OR revoked_at >= :at))"),
        {"p": phone, "at": at},
    ).scalar():
        return
    record_consent(db, phone, "inbound_call", call_id=ev.call_id, at=at)
    db.commit()


def _record_missed_inbound(db, ev: DialerCallEvent) -> None:
    """R1 1.5: an inbound call nobody talked to becomes an inbox item (idempotent per CDR). Best effort: a failed
    write is logged and never stops ingestion."""
    phone = normalize(ev.phone) if ev.phone else None
    if not phone:
        return
    try:
        with db.begin_nested():
            record_inbound(db, InboundItem(source=SOURCE_BATCHDIALER, channel=CHANNEL_MISSED_CALL,
                                           dedup_key=f"bd_cdr:{ev.call_id}", phone=phone,
                                           occurred_at=ev.started_at or ev.ended_at))
    except Exception as exc:  # class only: SQL errors embed bound params (phones)
        logger.error("[lending] CDR %s inbox missed call failed: %s", ev.call_id, type(exc).__name__)


def known_lead_phones(db, phones: list[str]) -> set[str]:
    """The phones (normalized) that belong to one of our leads: loaded into the dialer, or a lending contact."""
    if not phones:
        return set()
    rows = db.execute(
        text("SELECT phone FROM lending.dialer_load_records WHERE phone = ANY(:p) "
             "UNION SELECT phone FROM lending.contacts WHERE phone = ANY(:p)"),
        {"p": phones},
    ).all()
    return {row[0] for row in rows}


def _outside_dnc_events(db, parsed: list[DialerCallEvent], campaigns: frozenset[str]) -> list[DialerCallEvent]:
    """DNC results on calls outside the lending campaigns (a lead calling back has no campaign). One from one of our
    leads is kept so the opt-out is honoured; any other number is only logged."""
    outside = [ev for ev in parsed if ev.campaign_id not in campaigns
               and normalize_code(ev.disposition_raw)[0] == DNC_CODE]
    if not outside:
        return []
    phones = {ev.call_id: normalize(ev.phone) if ev.phone else None for ev in outside}
    try:
        known = known_lead_phones(db, sorted({p for p in phones.values() if p}))
    except Exception as exc:  # class only: SQL errors embed bound params (phones)
        db.rollback()
        logger.error("[lending] lead lookup for outside-campaign DNC failed: %s", type(exc).__name__)
        known = set()
    kept = [ev for ev in outside if phones[ev.call_id] in known]
    for ev in outside:
        if ev not in kept:
            logger.warning("[lending] DNC request on CDR %s ignored: campaign %s is not a lending campaign "
                           "and the number is not one of our leads", ev.call_id, ev.campaign_id)
    return kept


def _missed_inbound_events(db, parsed: list[DialerCallEvent], campaigns: frozenset[str],
                           recorded_ids: set[str]) -> list[DialerCallEvent]:
    """R1 1.5: inbound calls nobody talked to that belong in the inbox. A call in a lending campaign always; one with
    no lending campaign (a lead calling back has none) only when the number is one of our leads, so an unrelated
    caller on a shared BatchDialer account is never admitted."""
    missed = [ev for ev in parsed if ev.direction == "inbound" and not (ev.duration or 0)
              and ev.call_id not in recorded_ids]
    outside = [ev for ev in missed if ev.campaign_id not in campaigns]
    if not outside:
        return missed
    phones = {ev.call_id: normalize(ev.phone) if ev.phone else None for ev in outside}
    try:
        known = known_lead_phones(db, sorted({p for p in phones.values() if p}))
    except Exception as exc:  # class only: SQL errors embed bound params (phones)
        db.rollback()
        logger.error("[lending] lead lookup for outside-campaign missed calls failed: %s", type(exc).__name__)
        known = set()
    return [ev for ev in missed if ev.campaign_id in campaigns or phones.get(ev.call_id) in known]


def ingest(db, items: list[dict], *, only_changed: bool) -> IngestStats:
    stats = IngestStats(seen=len(items))
    campaigns = lending_campaign_ids()
    parsed = [ev for ev in (parse_event(i) for i in items) if ev]
    events = [ev for ev in parsed
              if ev.campaign_id in campaigns
              and (ev.direction != "inbound" or normalize_code(ev.disposition_raw)[0] == DNC_CODE)]
    events += _outside_dnc_events(db, parsed, campaigns)
    recorded_ids = {ev.call_id for ev in events}
    for ev in parsed:
        if (ev.campaign_id in campaigns and ev.direction == "inbound" and (ev.duration or 0) > 0
                and ev.call_id not in recorded_ids):
            try:
                _grant_inbound_consent(db, ev)
            except Exception as exc:  # consent capture must never stop ingestion
                db.rollback()
                logger.error("[lending] CDR %s inbound consent failed: %s", ev.call_id, type(exc).__name__)
    for ev in _missed_inbound_events(db, parsed, campaigns, recorded_ids):
        _record_missed_inbound(db, ev)
    if only_changed:
        pending = _changed(db, events)
        stats.skipped = len(events) - len(pending)
        events = pending
    for ev in events:
        try:
            recorded = process_event(db, _finished(ev))
        except Exception as exc:  # class only: SQL errors embed bound params (phones)
            db.rollback()
            stats.failed += 1
            logger.error("[lending] CDR %s failed: %s", ev.call_id, type(exc).__name__)
            continue
        stats.processed += 1
        try:
            follow_up(recorded, lambda fn, *args: fn(*args))
        except Exception as exc:
            logger.error("[lending] CDR %s follow-up failed: %s", ev.call_id, type(exc).__name__)
    return stats


def poll_new(db, http: Http) -> IngestStats:
    return ingest(db, fetch_last(http), only_changed=False)


def rescan_today(db, http: Http, *, now: Optional[datetime] = None, days: int = 2) -> IngestStats:
    today = (now or datetime.now(timezone.utc)).date()
    total = IngestStats()
    for back in range(days):
        day = today - timedelta(days=back)
        total = total + ingest(db, list(iter_day(http, day)), only_changed=True)
    return total
