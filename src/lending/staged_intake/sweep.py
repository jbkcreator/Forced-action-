"""R1 1.8 staged intake: the background lookups (Sunbiz standing, parcel facts, contract reading).

Stage 1 queues one ``lending.intake_lookups`` row per lookup; this sweep (cron every minute,
``src.tasks.lending_intake_sweep``) claims due rows, runs them through their port and stores the answer. Nothing here
blocks the borrower: a failure is retried with backoff up to ``LOOKUP_MAX_ATTEMPTS`` and then left as failed, which the
application shows as "not checked". Paid calls (parcel, contract) stop at a daily cap and wait for the next UTC day.

The Sunbiz search runs here and never in the web server (a browser per search). A Sunbiz or parcel answer is cached by
normalized name / address, so the same LLC or address is not looked up twice inside the cache window.
"""
from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Mapping, Optional

from sqlalchemy import bindparam, text
from sqlalchemy.orm import Session

from config.lending_staged_intake import (
    APPLICATION_STAGES,
    DAILY_CAP,
    GHL_NOTE_GIVE_UP_HOURS,
    GHL_NOTE_WAIT_MINUTES,
    LOOKUP_BACKOFF_MINUTES,
    LOOKUP_CONTRACT,
    LOOKUP_GHL_NOTE,
    LOOKUP_MAX_ATTEMPTS,
    LOOKUP_PARCEL,
    LOOKUP_READY,
    LOOKUP_SKIPPED,
    LOOKUP_STALE_MINUTES,
    LOOKUP_SUNBIZ,
    PARCEL_CACHE_DAYS,
    STANDING_NOT_FOUND,
    SUNBIZ_CACHE_DAYS,
    SUNBIZ_SNAPSHOT_MAX_DAYS,
    SWEEP_BATCH_SIZE,
)
from src.lending.staged_intake import service
from src.lending.staged_intake.ports import (
    ContractReader,
    DealNotePoster,
    LookupFailed,
    ParcelFacts,
    ParcelLookup,
    SunbizLookup,
    SunbizResult,
)
from src.lending.staged_intake.sunbiz_lookup import entity_name, result_from_snapshot, snapshot_from_jsonb
from src.lending.staged_intake.uploads import is_quarantined
from src.services.fa_max_backflip_feed import normalize_entity_name

logger = logging.getLogger(__name__)

_ADDRESS_NOISE = re.compile(r"[^A-Z0-9 ]")
_SPACES = re.compile(r"\s+")


@dataclass
class Ports:
    sunbiz: SunbizLookup
    parcel: Optional[ParcelLookup]  # None until ATTOM is configured: parcel lookups are skipped
    contract: ContractReader
    ghl_note: Optional[DealNotePoster] = None  # None until GHL is configured: notes are skipped


class _OverCap(Exception):
    """Today's paid-call cap is used up: wait for the next UTC day without counting an attempt."""


class _NotYet(Exception):
    """The lead is not in GHL yet: check again later without counting an attempt."""


class _SkipLookup(Exception):
    """The lookup cannot or need not run: stored as skipped with its reason."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


_ELIGIBLE = ("(attempts < :max AND ((status IN ('pending', 'failed') AND (next_attempt_at IS NULL "
             "OR next_attempt_at <= :now)) OR (status = 'running' AND claimed_at < :stale_before)))")
# A run that crashed the process on its last attempt is never claimed again: close it as failed.
_ABANDONED = text("UPDATE lending.intake_lookups SET status = 'failed', last_error = 'abandoned mid-run', "
                  "next_attempt_at = NULL, updated_at = :now "
                  "WHERE status = 'running' AND attempts >= :max AND claimed_at < :stale_before")
# One statement claims the batch; the outer condition is re-checked per row, so a row another sweep claimed in the
# meantime is skipped rather than claimed twice.
_CLAIM_BATCH = text(
    f"UPDATE lending.intake_lookups SET status = 'running', attempts = attempts + 1, claimed_at = :now, "
    f"updated_at = :now WHERE id IN (SELECT id FROM lending.intake_lookups WHERE {_ELIGIBLE} "
    f"ORDER BY updated_at, id LIMIT :limit) AND {_ELIGIBLE} RETURNING id, application_id, kind, attempts, result")
_ANSWERS = text("SELECT id, answers, stage FROM lending.intake_applications WHERE id IN :ids").bindparams(
    bindparam("ids", expanding=True))


EXCLUDED_STAGE = APPLICATION_STAGES[-1]


def _window(now: datetime) -> dict[str, Any]:
    return {"now": now, "max": LOOKUP_MAX_ATTEMPTS, "stale_before": now - timedelta(minutes=LOOKUP_STALE_MINUTES)}


def run_sweep(db: Session, *, ports: Ports, now: Optional[datetime] = None, parcel_enabled: bool,
              post: Callable[[str], Any]) -> int:
    """Run every due lookup; returns how many were claimed. Commits per step; never raises per row."""
    now = now or datetime.now(timezone.utc)
    db.execute(_ABANDONED, _window(now))
    claimed = db.execute(_CLAIM_BATCH, {**_window(now), "limit": SWEEP_BATCH_SIZE}).mappings().all()
    db.commit()
    if not claimed:
        return 0
    application_ids = sorted({int(row["application_id"]) for row in claimed})
    applications = db.execute(_ANSWERS, {"ids": application_ids}).mappings().all()
    answers = {int(row["id"]): json.loads(row["answers"] or "{}") for row in applications}
    excluded = {int(row["id"]) for row in applications if row["stage"] == EXCLUDED_STAGE}
    for row in sorted(claimed, key=lambda r: int(r["id"])):
        _run_one(db, int(row["id"]), row, answers.get(int(row["application_id"]), {}), ports=ports, now=now,
                 parcel_enabled=parcel_enabled, post=post, excluded=int(row["application_id"]) in excluded)
    return len(claimed)


def _run_one(db: Session, lookup_id: int, claimed: Mapping[str, Any], answers: Mapping[str, Any], *, ports: Ports,
             now: datetime, parcel_enabled: bool, post: Callable[[str], Any], excluded: bool = False) -> None:
    application_id, kind = int(claimed["application_id"]), claimed["kind"]
    try:
        if excluded:  # stopped at Stage 1 (owner-occupied): no paid call, no note
            raise _SkipLookup("application excluded")
        if kind == LOOKUP_SUNBIZ:
            result = _sunbiz(db, answers, ports.sunbiz, now)
        elif kind == LOOKUP_PARCEL:
            result = _parcel(db, lookup_id, application_id, answers, ports.parcel if parcel_enabled else None, now)
        elif kind == LOOKUP_CONTRACT:
            result = _contract(db, lookup_id, application_id, claimed, ports.contract, now)
        elif kind == LOOKUP_GHL_NOTE:
            result = _ghl_note(db, application_id, ports.ghl_note, now)
        else:
            raise _SkipLookup(f"unknown lookup kind {kind}")
    except _SkipLookup as skip:
        _finish(db, lookup_id, LOOKUP_SKIPPED, {"reason": skip.reason}, now)
        return
    except _OverCap:
        tomorrow = (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        _release_until(db, lookup_id, tomorrow, now)
        return
    except _NotYet:
        _release_until(db, lookup_id, now + timedelta(minutes=GHL_NOTE_WAIT_MINUTES), now)
        return
    except Exception as exc:  # LookupFailed carries a safe short message; anything else is logged by class only
        reason = str(exc)[:200] if isinstance(exc, LookupFailed) else type(exc).__name__
        _fail(db, lookup_id, int(claimed["attempts"]), reason, now)
        return
    _finish(db, lookup_id, LOOKUP_READY, result, now)
    if kind == LOOKUP_SUNBIZ:
        _attach_standing(db, application_id, answers.get("llc_name"), result, post)


# --------------------------------------------------------------------------- the lookups

def _sunbiz(db: Session, answers: Mapping[str, Any], port: SunbizLookup, now: datetime) -> dict[str, Any]:
    name = (answers.get("llc_name") or "").strip()
    key = normalize_entity_name(name)
    if not key:
        raise _SkipLookup("no LLC name")
    cached = _cached(db, LOOKUP_SUNBIZ, key, now - timedelta(days=SUNBIZ_CACHE_DAYS))
    if cached is not None:
        return cached
    stored = _from_snapshot(db, key, now - timedelta(days=SUNBIZ_SNAPSHOT_MAX_DAYS))
    if stored is not None:  # read afresh each time (not cached), so the snapshot age limit always holds
        return stored.to_json()
    result = port.lookup(name).to_json()
    _cache(db, LOOKUP_SUNBIZ, key, result, now)
    return result


# Only each document's newest usable scrape can answer: a former name of a renamed company never matches.
_SNAPSHOT_CANDIDATES = text(
    "SELECT s.raw_jsonb FROM sunbiz_snapshots s WHERE s.status IN ('ok', 'partial') AND s.scraped_at >= :since "
    "AND upper(s.raw_jsonb ->> 'name') LIKE :pattern "
    "AND s.scraped_at = (SELECT max(n.scraped_at) FROM sunbiz_snapshots n "
    "WHERE n.sunbiz_doc_number = s.sunbiz_doc_number AND n.status IN ('ok', 'partial')) "
    "ORDER BY s.scraped_at DESC")
_NAME_WORDS = re.compile(r"[A-Z0-9]+")
# Legal suffixes are often punctuated ("L.L.C."), so the prefilter never relies on them.
_SUFFIX_WORDS = frozenset({"LLC", "LC", "INC", "CORP", "CO", "LTD", "LP", "LLP", "LLLP", "PLLC", "PA", "PC", "PL"})


def _prefilter(key: str) -> str:
    words = _NAME_WORDS.findall(key)
    distinctive = [word for word in words if word not in _SUFFIX_WORDS] or words
    return f"%{max(distinctive, key=len)}%"


def _from_snapshot(db: Session, key: str, not_before: datetime) -> Optional[SunbizResult]:
    """The newest recent FA Sunbiz scrape whose entity name equals ``key`` exactly (normalized), or None (D7).

    SQL narrows by the name's longest distinctive word; the exact comparison (entity type removed, punctuation
    ignored) happens here."""
    for (raw,) in db.execute(_SNAPSHOT_CANDIDATES, {"since": not_before, "pattern": _prefilter(key)}):
        data = json.loads(raw) if isinstance(raw, str) else raw
        if not isinstance(data, Mapping) or normalize_entity_name(entity_name(data.get("name"))) != key:
            continue
        try:
            result = result_from_snapshot(snapshot_from_jsonb(data))
        except LookupFailed:
            continue
        logger.info("[staged-intake] Sunbiz standing from a stored scrape (doc %s)", result.doc_number)
        return result
    return None


def address_key(address: str) -> str:
    return _SPACES.sub(" ", _ADDRESS_NOISE.sub(" ", address.upper())).strip()


def _parcel(db: Session, lookup_id: int, application_id: int, answers: Mapping[str, Any],
            port: Optional[ParcelLookup], now: datetime) -> dict[str, Any]:
    if port is None:
        raise _SkipLookup("parcel lookup off")
    address = (answers.get("property_address") or "").strip()
    if not address:
        raise _SkipLookup("no property address")
    key = address_key(address)
    cached = _cached(db, LOOKUP_PARCEL, key, now - timedelta(days=PARCEL_CACHE_DAYS))
    if cached is not None:
        return cached
    _spend(db, lookup_id, application_id, LOOKUP_PARCEL, now)
    result: ParcelFacts = port.lookup(address)
    _cache(db, LOOKUP_PARCEL, key, result.to_json(), now)
    return result.to_json()


def _contract(db: Session, lookup_id: int, application_id: int, claimed: Mapping[str, Any], port: ContractReader,
              now: datetime) -> dict[str, Any]:
    upload_id = (json.loads(claimed["result"]) if claimed["result"] else {}).get("upload_id")
    if upload_id is None:
        raise _SkipLookup("no upload")
    if is_quarantined(db, int(upload_id)):
        raise _SkipLookup("quarantined")
    upload = db.execute(text("SELECT stored_path, content_type FROM lending.intake_uploads WHERE id = :id"),
                        {"id": upload_id}).mappings().first()
    if upload is None:
        raise _SkipLookup("upload gone")
    _spend(db, lookup_id, application_id, LOOKUP_CONTRACT, now)
    return port.read(upload["stored_path"], upload["content_type"]).to_json()


_NOTE_TARGET = text(
    "SELECT w.ghl_contact_id, w.ghl_status, a.stage2_at < :give_up AS too_old FROM lending.intake_applications a "
    "JOIN lending.web_leads w ON w.id = a.web_lead_id WHERE a.id = :app")


def _ghl_note(db: Session, application_id: int, port: Optional[DealNotePoster], now: datetime) -> dict[str, Any]:
    """Post the deal details on the lead's GHL contact once the lead is there (its contact id is stored)."""
    if port is None:
        raise _SkipLookup("GHL not configured")
    target = db.execute(_NOTE_TARGET, {"app": application_id,
                                       "give_up": now - timedelta(hours=GHL_NOTE_GIVE_UP_HOURS)}).mappings().first()
    if target is None:
        raise _SkipLookup("no lead")
    if not target["ghl_contact_id"]:
        if target["ghl_status"] == "excluded":
            raise _SkipLookup("lead not sent to GHL")
        if target["too_old"]:
            raise _SkipLookup("lead never reached GHL")
        raise _NotYet()
    application = service.load(db, application_id)
    if application is None:
        raise _SkipLookup("application gone")
    body = service.deal_note(application, service.lookup_results(db, application_id))
    port.post(str(target["ghl_contact_id"]), body)
    return {"posted_at": now.isoformat()}


def _spend(db: Session, lookup_id: int, application_id: int, kind: str, now: datetime) -> None:
    """Record a paid call in the ledger toward today's cap, or raise ``_OverCap`` (cap used) / ``_SkipLookup``
    (application excluded). Committed before the call, so a crash mid-call still counts, and a replaced lookup row
    never hides a call already made."""
    # Eligibility is read again here, not from the batch: the borrower may have answered owner-occupied since the
    # claim. The row lock makes this check and an exclusion take turns; an exclusion committed first stops the call.
    lock = " FOR UPDATE" if db.get_bind().dialect.name == "postgresql" else ""
    stage = db.execute(text(f"SELECT stage FROM lending.intake_applications WHERE id = :app{lock}"),
                       {"app": application_id}).scalar()
    if stage == EXCLUDED_STAGE:
        db.rollback()
        raise _SkipLookup("application excluded")
    day_start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    used = db.execute(text("SELECT count(*) FROM lending.intake_paid_calls WHERE kind = :kind AND called_at >= :day"),
                      {"kind": kind, "day": day_start}).scalar_one()
    if used >= DAILY_CAP.get(kind, 0):
        logger.warning("[staged-intake] daily %s cap (%d) reached: lookup %s waits for tomorrow", kind,
                       DAILY_CAP.get(kind, 0), lookup_id)
        raise _OverCap()
    db.execute(text("INSERT INTO lending.intake_paid_calls (kind, application_id, called_at) VALUES (:kind, :app, :now)"),
               {"kind": kind, "app": application_id, "now": now})
    db.execute(text("UPDATE lending.intake_lookups SET live_call_at = :now WHERE id = :id"), {"now": now, "id": lookup_id})
    db.commit()


# --------------------------------------------------------------------------- cache

def _cached(db: Session, kind: str, key: str, not_before: datetime) -> Optional[dict[str, Any]]:
    raw = db.execute(text("SELECT result FROM lending.intake_lookup_cache WHERE kind = :kind AND cache_key = :key "
                          "AND fetched_at >= :since"), {"kind": kind, "key": key[:250], "since": not_before}).scalar()
    return json.loads(raw) if raw else None


def _cache(db: Session, kind: str, key: str, result: Mapping[str, Any], now: datetime) -> None:
    params = {"kind": kind, "key": key[:250], "result": json.dumps(dict(result)), "now": now}
    db.execute(text("INSERT INTO lending.intake_lookup_cache (kind, cache_key, result, fetched_at) "
                    "VALUES (:kind, :key, :result, :now) ON CONFLICT (kind, cache_key) "
                    "DO UPDATE SET result = excluded.result, fetched_at = excluded.fetched_at"), params)


# --------------------------------------------------------------------------- outcomes

def _finish(db: Session, lookup_id: int, status: str, result: Mapping[str, Any], now: datetime) -> None:
    db.execute(text("UPDATE lending.intake_lookups SET status = :status, result = :result, last_error = NULL, "
                    "next_attempt_at = NULL, updated_at = :now WHERE id = :id AND status = 'running' AND claimed_at = :now"),
               {"status": status, "result": json.dumps(dict(result)), "now": now, "id": lookup_id})
    db.commit()


def _fail(db: Session, lookup_id: int, attempts: int, reason: str, now: datetime) -> None:
    final = attempts >= LOOKUP_MAX_ATTEMPTS
    wait = LOOKUP_BACKOFF_MINUTES[min(attempts, len(LOOKUP_BACKOFF_MINUTES)) - 1]
    db.rollback()
    db.execute(text("UPDATE lending.intake_lookups SET status = 'failed', last_error = :reason, "
                    "next_attempt_at = :next, updated_at = :now WHERE id = :id AND status = 'running' AND claimed_at = :now"),
               {"reason": reason, "next": None if final else now + timedelta(minutes=wait), "now": now,
                "id": lookup_id})
    db.commit()
    logger.log(logging.ERROR if final else logging.WARNING, "[staged-intake] lookup %s failed attempt %d%s: %s",
               lookup_id, attempts, " (giving up)" if final else "", reason)


def _release_until(db: Session, lookup_id: int, when: datetime, now: datetime) -> None:
    db.rollback()
    db.execute(text("UPDATE lending.intake_lookups SET status = 'pending', attempts = attempts - 1, claimed_at = NULL, "
                    "next_attempt_at = :next, updated_at = :now WHERE id = :id AND status = 'running' AND claimed_at = :now"),
               {"next": when, "now": now, "id": lookup_id})
    db.commit()


def _attach_standing(db: Session, application_id: int, llc_name: Optional[str], result: Mapping[str, Any],
                     post: Callable[[str], Any]) -> None:
    """The borrowing entity's Sunbiz standing (``lending.entities.sunbiz_status``, reserved for 1.8 by R1 0.1), then
    one note to the intake channel. Neither may undo the stored lookup."""
    standing = SunbizResult.from_json(dict(result))
    key = normalize_entity_name(llc_name)
    try:
        if key and standing.standing != STANDING_NOT_FOUND:
            with db.begin_nested():
                db.execute(text(
                    "INSERT INTO lending.entities (name_norm, name, state, sunbiz_status, schema_version) "
                    "VALUES (:key, :name, 'FL', :status, 1) "
                    "ON CONFLICT (name_norm) DO UPDATE SET sunbiz_status = excluded.sunbiz_status"),
                    {"key": key, "name": (llc_name or "")[:200], "status": standing.standing})
            db.commit()
    except Exception as exc:
        db.rollback()
        logger.error("[staged-intake] entity standing for application %s not stored (%s)", application_id,
                     type(exc).__name__)
    try:
        doc = f" · doc {standing.doc_number}" if standing.doc_number else ""
        post(f":classical_building: Sunbiz standing attached to intake application {application_id}: "
             f"*{standing.standing}* · {standing.name or llc_name}{doc}")
    except Exception as exc:
        logger.error("[staged-intake] Sunbiz note for application %s not posted (%s)", application_id,
                     type(exc).__name__)
