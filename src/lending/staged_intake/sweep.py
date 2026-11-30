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

from sqlalchemy import text
from sqlalchemy.orm import Session

from config.lending_staged_intake import (
    DAILY_CAP,
    LOOKUP_BACKOFF_MINUTES,
    LOOKUP_CONTRACT,
    LOOKUP_MAX_ATTEMPTS,
    LOOKUP_PARCEL,
    LOOKUP_STALE_MINUTES,
    LOOKUP_SUNBIZ,
    PARCEL_CACHE_DAYS,
    SUNBIZ_CACHE_DAYS,
    SWEEP_BATCH_SIZE,
)
from src.lending.staged_intake.ports import (
    ContractReader,
    LookupFailed,
    ParcelFacts,
    ParcelLookup,
    SunbizLookup,
    SunbizResult,
)
from src.lending.staged_intake.uploads import is_quarantined
from src.services.fa_max_backflip_feed import normalize_entity_name

logger = logging.getLogger(__name__)

READY, FAILED, SKIPPED, PENDING = "ready", "failed", "skipped", "pending"
_ADDRESS_NOISE = re.compile(r"[^A-Z0-9 ]")
_SPACES = re.compile(r"\s+")


@dataclass
class Ports:
    sunbiz: SunbizLookup
    parcel: ParcelLookup
    contract: ContractReader


class _OverCap(Exception):
    """Today's paid-call cap is used up: wait for the next UTC day without counting an attempt."""


class _Skip(Exception):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


_ELIGIBLE = ("(attempts < :max AND ((status IN ('pending', 'failed') AND (next_attempt_at IS NULL "
             "OR next_attempt_at <= :now)) OR (status = 'running' AND claimed_at < :stale_before)))")
# A run that crashed the process on its last attempt is never claimed again: close it as failed.
_ABANDONED = text("UPDATE lending.intake_lookups SET status = 'failed', last_error = 'abandoned mid-run', "
                  "next_attempt_at = NULL, updated_at = :now "
                  "WHERE status = 'running' AND attempts >= :max AND claimed_at < :stale_before")
_DUE = text(f"SELECT id FROM lending.intake_lookups WHERE {_ELIGIBLE} ORDER BY updated_at, id LIMIT :limit")
_CLAIM = text(f"UPDATE lending.intake_lookups SET status = 'running', attempts = attempts + 1, claimed_at = :now, "
              f"updated_at = :now WHERE id = :id AND {_ELIGIBLE} "
              f"RETURNING application_id, kind, attempts, result")


def _window(now: datetime) -> dict[str, Any]:
    return {"now": now, "max": LOOKUP_MAX_ATTEMPTS, "stale_before": now - timedelta(minutes=LOOKUP_STALE_MINUTES)}


def run_sweep(db: Session, *, ports: Ports, now: Optional[datetime] = None, parcel_enabled: bool,
              post: Callable[[str], Any]) -> int:
    """Run every due lookup; returns how many were claimed. Commits per step; never raises per row."""
    now = now or datetime.now(timezone.utc)
    db.execute(_ABANDONED, _window(now))
    ids = db.execute(_DUE, {**_window(now), "limit": SWEEP_BATCH_SIZE}).scalars().all()
    db.commit()
    ran = 0
    for lookup_id in ids:
        claimed = db.execute(_CLAIM, {**_window(now), "id": lookup_id}).mappings().first()
        db.commit()
        if claimed is None:  # another sweep took it
            continue
        ran += 1
        _run_one(db, int(lookup_id), claimed, ports=ports, now=now, parcel_enabled=parcel_enabled, post=post)
    return ran


def _run_one(db: Session, lookup_id: int, claimed: Mapping[str, Any], *, ports: Ports, now: datetime,
             parcel_enabled: bool, post: Callable[[str], Any]) -> None:
    application_id, kind = int(claimed["application_id"]), claimed["kind"]
    try:
        answers = _answers(db, application_id)
        if kind == LOOKUP_SUNBIZ:
            result = _sunbiz(db, answers, ports.sunbiz, now)
        elif kind == LOOKUP_PARCEL:
            result = _parcel(db, lookup_id, answers, ports.parcel, now, enabled=parcel_enabled)
        elif kind == LOOKUP_CONTRACT:
            result = _contract(db, lookup_id, claimed, ports.contract, now)
        else:
            raise _Skip(f"unknown lookup kind {kind}")
    except _Skip as skip:
        _finish(db, lookup_id, SKIPPED, {"reason": skip.reason}, now)
        return
    except _OverCap:
        _release_until_tomorrow(db, lookup_id, now)
        return
    except Exception as exc:  # LookupFailed carries a safe short message; anything else is logged by class only
        reason = str(exc)[:200] if isinstance(exc, LookupFailed) else type(exc).__name__
        _fail(db, lookup_id, int(claimed["attempts"]), reason, now)
        return
    _finish(db, lookup_id, READY, result, now)
    if kind == LOOKUP_SUNBIZ:
        _attach_standing(db, application_id, answers.get("llc_name"), result, post)


def _answers(db: Session, application_id: int) -> dict[str, Any]:
    raw = db.execute(text("SELECT answers FROM lending.intake_applications WHERE id = :id"),
                     {"id": application_id}).scalar()
    return json.loads(raw or "{}")


# --------------------------------------------------------------------------- the lookups

def _sunbiz(db: Session, answers: Mapping[str, Any], port: SunbizLookup, now: datetime) -> dict[str, Any]:
    name = (answers.get("llc_name") or "").strip()
    key = normalize_entity_name(name)
    if not key:
        raise _Skip("no LLC name")
    cached = _cached(db, LOOKUP_SUNBIZ, key, now - timedelta(days=SUNBIZ_CACHE_DAYS))
    if cached is not None:
        return cached
    result = port.lookup(name).to_json()
    _cache(db, LOOKUP_SUNBIZ, key, result, now)
    return result


def address_key(address: str) -> str:
    return _SPACES.sub(" ", _ADDRESS_NOISE.sub(" ", address.upper())).strip()


def _parcel(db: Session, lookup_id: int, answers: Mapping[str, Any], port: ParcelLookup, now: datetime, *,
            enabled: bool) -> dict[str, Any]:
    if not enabled:
        raise _Skip("parcel lookup off")
    address = (answers.get("property_address") or "").strip()
    if not address:
        raise _Skip("no property address")
    key = address_key(address)
    cached = _cached(db, LOOKUP_PARCEL, key, now - timedelta(days=PARCEL_CACHE_DAYS))
    if cached is not None:
        return cached
    _spend(db, lookup_id, LOOKUP_PARCEL, now)
    result: ParcelFacts = port.lookup(address)
    _cache(db, LOOKUP_PARCEL, key, result.to_json(), now)
    return result.to_json()


def _contract(db: Session, lookup_id: int, claimed: Mapping[str, Any], port: ContractReader,
              now: datetime) -> dict[str, Any]:
    upload_id = (json.loads(claimed["result"]) if claimed["result"] else {}).get("upload_id")
    if upload_id is None:
        raise _Skip("no upload")
    if is_quarantined(db, int(upload_id)):
        raise _Skip("quarantined")
    upload = db.execute(text("SELECT stored_path, content_type FROM lending.intake_uploads WHERE id = :id"),
                        {"id": upload_id}).mappings().first()
    if upload is None:
        raise _Skip("upload gone")
    _spend(db, lookup_id, LOOKUP_CONTRACT, now)
    return port.read(upload["stored_path"], upload["content_type"]).to_json()


def _spend(db: Session, lookup_id: int, kind: str, now: datetime) -> None:
    """Count a paid call toward today's cap, or raise ``_OverCap``. Committed first, so a crash mid-call still counts."""
    day_start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    used = db.execute(text("SELECT count(*) FROM lending.intake_lookups WHERE kind = :kind AND live_call_at >= :day"),
                      {"kind": kind, "day": day_start}).scalar_one()
    if used >= DAILY_CAP.get(kind, 0):
        logger.warning("[staged-intake] daily %s cap (%d) reached: lookup %s waits for tomorrow", kind,
                       DAILY_CAP.get(kind, 0), lookup_id)
        raise _OverCap()
    db.execute(text("UPDATE lending.intake_lookups SET live_call_at = :now WHERE id = :id"), {"now": now, "id": lookup_id})
    db.commit()


# --------------------------------------------------------------------------- cache

def _cached(db: Session, kind: str, key: str, not_before: datetime) -> Optional[dict[str, Any]]:
    raw = db.execute(text("SELECT result FROM lending.intake_lookup_cache WHERE kind = :kind AND cache_key = :key "
                          "AND fetched_at >= :since"), {"kind": kind, "key": key[:250], "since": not_before}).scalar()
    return json.loads(raw) if raw else None


def _cache(db: Session, kind: str, key: str, result: Mapping[str, Any], now: datetime) -> None:
    params = {"kind": kind, "key": key[:250], "result": json.dumps(dict(result)), "now": now}
    updated = db.execute(text("UPDATE lending.intake_lookup_cache SET result = :result, fetched_at = :now "
                              "WHERE kind = :kind AND cache_key = :key"), params).rowcount
    if not updated:
        db.execute(text("INSERT INTO lending.intake_lookup_cache (kind, cache_key, result, fetched_at) "
                        "VALUES (:kind, :key, :result, :now)"), params)


# --------------------------------------------------------------------------- outcomes

def _finish(db: Session, lookup_id: int, status: str, result: Mapping[str, Any], now: datetime) -> None:
    db.execute(text("UPDATE lending.intake_lookups SET status = :status, result = :result, last_error = NULL, "
                    "next_attempt_at = NULL, updated_at = :now WHERE id = :id AND status = 'running'"),
               {"status": status, "result": json.dumps(dict(result)), "now": now, "id": lookup_id})
    db.commit()


def _fail(db: Session, lookup_id: int, attempts: int, reason: str, now: datetime) -> None:
    final = attempts >= LOOKUP_MAX_ATTEMPTS
    wait = LOOKUP_BACKOFF_MINUTES[min(attempts, len(LOOKUP_BACKOFF_MINUTES)) - 1]
    db.rollback()
    db.execute(text("UPDATE lending.intake_lookups SET status = 'failed', last_error = :reason, "
                    "next_attempt_at = :next, updated_at = :now WHERE id = :id AND status = 'running'"),
               {"reason": reason, "next": None if final else now + timedelta(minutes=wait), "now": now,
                "id": lookup_id})
    db.commit()
    logger.log(logging.ERROR if final else logging.WARNING, "[staged-intake] lookup %s failed attempt %d%s: %s",
               lookup_id, attempts, " (giving up)" if final else "", reason)


def _release_until_tomorrow(db: Session, lookup_id: int, now: datetime) -> None:
    tomorrow = (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    db.rollback()
    db.execute(text("UPDATE lending.intake_lookups SET status = 'pending', attempts = attempts - 1, claimed_at = NULL, "
                    "next_attempt_at = :next, updated_at = :now WHERE id = :id AND status = 'running'"),
               {"next": tomorrow, "now": now, "id": lookup_id})
    db.commit()


def _attach_standing(db: Session, application_id: int, llc_name: Optional[str], result: Mapping[str, Any],
                     post: Callable[[str], Any]) -> None:
    """The borrowing entity's Sunbiz standing (``lending.entities.sunbiz_status``, reserved for 1.8 by R1 0.1), then
    one note to the intake channel. Neither may undo the stored lookup."""
    standing = SunbizResult.from_json(dict(result))
    key = normalize_entity_name(llc_name)
    try:
        if key and standing.standing != "NOT_FOUND":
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
