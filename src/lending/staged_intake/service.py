"""R1 1.8 staged intake: the application's life from a buyer-link draft or Stage 1 through Stage 2.

Callers (``src/api/lending_intake_router.py``, the Partner Door's "send to buyer") never touch the intake tables
directly. Every function takes the caller's session and the clock and commits nothing. SQL avoids PostgreSQL-only
functions so the same statements run on SQLite in tests.

Stage 1 submit hands the borrower to the existing website-lead path through a ``LeadWriter`` (GoHighLevel delivery,
dedup, consent evidence, the owner-occupied exclusion and the after-hours responder are all reused), then queues the
background lookups. Stage 2 answers are stored on the application and merged into the lead.
"""
from __future__ import annotations

import json
import logging
import re
import secrets
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Mapping, Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

from config.lending_occupancy import OWNER_OCCUPIED, UNKNOWN, occupancy_from_answer
from config.lending_staged_intake import (
    APPLICATION_STAGES,
    BUYER_LINK_DAYS,
    CONTRACT_MIN_CONFIDENCE,
    LOAN_TYPE_BY_PURPOSE,
    LOAN_TYPE_BY_REFI_KIND,
    LOOKUP_CONTRACT,
    LOOKUP_GHL_NOTE,
    LOOKUP_PARCEL,
    LOOKUP_READY,
    LOOKUP_SUNBIZ,
    PURPOSE_REFI,
    PURPOSES,
    RESUME_MAX_WRONG_TRIES,
    RESUME_TOKEN_DAYS,
    SESSION_TOKEN_HOURS,
    STAGE1_FIELDS,
    STAGE2_FIELDS_BY_PURPOSE,
    TOKEN_BYTES,
    TOKEN_PURPOSES,
    Field,
)
from config.lending_web import AI_CALL_CONSENT_TEXT, CALL_CONSENT_TEXT, SMS_CONSENT_TEXT
from src.lending.contracts import LoanType
from src.lending.partners import Upload, hash_token
from src.lending.staged_intake.money import parse_money
from src.lending.staged_intake.ports import ContractReading, LeadOutcome, LeadWriter
from src.lending.staged_intake.uploads import StoredContract, store_contract
from src.lending.web_leads import InvalidWebLead, WebLeadInput, build_input
from src.services.phone_utils import normalize

logger = logging.getLogger(__name__)

RESUME, SESSION, BUYER = TOKEN_PURPOSES
DRAFT, STAGE1, STAGE2, EXCLUDED = APPLICATION_STAGES
_CONTROL = re.compile(r"[\x00-\x1f\x7f]")
_EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
_STATE_AT_END = re.compile(r",\s*([A-Za-z]{2})(?:\s+\d{5}(?:-\d{4})?)?\s*$")
_MAX_TEXT, _MAX_NOTES, _MAX_INT = 200, 2000, 10_000


class InvalidIntake(ValueError):
    """The answers cannot be accepted; ``errors`` are shown on the form as they are."""

    def __init__(self, errors: list[str]) -> None:
        super().__init__("; ".join(errors))
        self.errors = errors


def _new_token() -> str:
    return secrets.token_urlsafe(TOKEN_BYTES)


def loan_type_of(purpose: Optional[str], refi_kind: Optional[str]) -> Optional[LoanType]:
    """The lender-box loan type: a refinance follows its kind (D6), other purposes their own mapping."""
    if purpose == PURPOSE_REFI:
        return LOAN_TYPE_BY_REFI_KIND.get(refi_kind or "")
    return LOAN_TYPE_BY_PURPOSE.get(purpose or "")


# --------------------------------------------------------------------------- answers

def _clean(value: Any, limit: int = _MAX_TEXT) -> Optional[str]:
    if value is None:
        return None
    cleaned = _CONTROL.sub(" ", str(value)).strip()
    return cleaned[:limit] or None


def _parse(spec: Field, raw: Any) -> Any:
    """One answer, or None when blank. Raises ValueError with the copy to show."""
    value = _clean(raw, _MAX_NOTES if spec.kind == "textarea" else _MAX_TEXT)
    if value is None:
        return None
    if spec.kind == "money":
        amount = parse_money(value)
        if amount is None:
            raise ValueError(f"{spec.label}: please enter an amount like $180,000.")
        return amount
    if spec.kind == "int":
        if not value.isdigit() or int(value) > _MAX_INT:
            raise ValueError(f"{spec.label}: please enter a whole number.")
        return int(value)
    if spec.kind == "select":
        if value not in {option for option, _ in spec.options}:
            raise ValueError(f"{spec.label}: please choose one of the options.")
        return value
    if spec.kind == "email":
        if not _EMAIL.match(value):
            raise ValueError("Please check your email address.")
        return value.lower()
    if spec.kind == "tel":
        phone = normalize(value)
        if not phone:
            raise ValueError("Please add a valid mobile number.")
        return phone
    return value


def _parse_fields(specs: tuple[Field, ...], form: Mapping[str, Any], *, require: bool) -> dict[str, Any]:
    answers: dict[str, Any] = {}
    errors: list[str] = []
    for spec in specs:
        try:
            answers[spec.key] = _parse(spec, form.get(spec.key))
        except ValueError as exc:
            errors.append(str(exc))
            continue
        if require and spec.required and answers[spec.key] is None:
            errors.append(f"Please answer: {spec.label}.")
    if errors:
        raise InvalidIntake(errors)
    return answers


def parse_stage1(form: Mapping[str, Any]) -> tuple[dict[str, Any], str]:
    """(answers, occupancy). The occupancy question is always required (1.1.2: business-purpose loans only)."""
    errors: list[str] = []
    try:
        answers = _parse_fields(STAGE1_FIELDS, form, require=True)
    except InvalidIntake as exc:
        answers, errors = {}, list(exc.errors)
    occupancy = occupancy_from_answer(form.get("occupancy"))
    if occupancy == UNKNOWN:
        errors.append("Please tell us whether you or a family member will live in the property.")
    if errors:
        raise InvalidIntake(errors)
    return answers, occupancy


def stage2_fields(purpose: Optional[str]) -> tuple[Field, ...]:
    return STAGE2_FIELDS_BY_PURPOSE.get(purpose or "", ())


def parse_stage2(purpose: Optional[str], form: Mapping[str, Any], *, require: bool) -> dict[str, Any]:
    return _parse_fields(stage2_fields(purpose), form, require=require)


@dataclass(frozen=True)
class RequestEvidence:
    """Where a submission came from, stored with the website lead as consent evidence."""

    ip_address: Optional[str] = None
    user_agent: Optional[str] = None
    page_url: Optional[str] = None


@dataclass(frozen=True)
class Consents:
    sms: bool = False
    call: bool = False
    ai_call: bool = False
    deal_drop: bool = False


def _state_in(address: Optional[str]) -> Optional[str]:
    from src.lending.lendingflow import state_code

    match = _STATE_AT_END.search(address or "")
    return state_code(match.group(1)) if match else None


def _web_lead_input(answers: Mapping[str, Any], occupancy: str, consents: Consents,
                    evidence: RequestEvidence = RequestEvidence()) -> WebLeadInput:
    """The website lead this application is, built by the website form's own validation (``build_input``)."""
    yes = {True: "yes", False: "no"}
    try:
        return build_input({
            "name": answers.get("name"), "phone": answers.get("phone"), "email": answers.get("email"),
            "deal_type": PURPOSES.get(answers.get("purpose") or ""),
            "property_address": answers.get("property_address"),
            "property_state": _state_in(answers.get("property_address")),
            "loan_amount": None if answers.get("loan_amount") is None else str(answers["loan_amount"]),
            "credit_band": answers.get("credit_band"),
            "completed_projects_3y": None if answers.get("completed_projects") is None else str(answers["completed_projects"]),
            "occupancy": {"owner_occupied": "yes", "investment": "no"}.get(occupancy),
            "sms_consent": yes[consents.sms], "call_consent": yes[consents.call],
            "ai_call_consent": yes[consents.ai_call], "deal_drop_optin": yes[consents.deal_drop],
            "consent_text": SMS_CONSENT_TEXT, "call_consent_text": CALL_CONSENT_TEXT,
            "ai_call_consent_text": AI_CALL_CONSENT_TEXT, "page_url": evidence.page_url,
        }, ip_address=evidence.ip_address, user_agent=evidence.user_agent)
    except InvalidWebLead as exc:
        raise InvalidIntake([str(exc)]) from None


# --------------------------------------------------------------------------- the application row

@dataclass(frozen=True)
class Application:
    id: int
    stage: str
    purpose: Optional[str]
    refi_kind: Optional[str]
    answers: dict[str, Any]
    partner_id: Optional[int]
    partner_name: Optional[str]
    web_lead_id: Optional[int]
    consents: Consents = field(default_factory=Consents)
    loan_type: Optional[str] = None
    will_contact: bool = False


_LOAD = text("SELECT a.id, a.stage, a.purpose, a.refi_kind, a.loan_type, a.answers, a.partner_id, a.web_lead_id, "
             "a.will_contact, p.name AS partner FROM lending.intake_applications a "
             "LEFT JOIN lending.partners p ON p.id = a.partner_id WHERE a.id = :id")


def load(db: Session, application_id: int) -> Optional[Application]:
    row = db.execute(_LOAD, {"id": application_id}).mappings().first()
    if row is None:
        return None
    answers = json.loads(row["answers"] or "{}")
    consents = Consents(**{k: bool(v) for k, v in (answers.pop("_consents", None) or {}).items()})
    return Application(int(row["id"]), row["stage"], row["purpose"], row["refi_kind"], answers, row["partner_id"],
                       row["partner"], row["web_lead_id"], consents, row["loan_type"], bool(row["will_contact"]))


class ApplicationClosed(LookupError):
    """The application left the stage this write expected (e.g. submitted from another tab): nothing was written."""


def _write_answers(db: Session, application_id: int, answers: Mapping[str, Any], consents: Consents, now: datetime,
                   *, expect_stage: Optional[str] = None, **columns: Any) -> None:
    """Store the answers. With ``expect_stage`` the row is written only while it is still in that stage (checked in
    the UPDATE itself, so a concurrent submit cannot be overwritten); otherwise ``ApplicationClosed``."""
    stored = {**answers, "_consents": consents.__dict__}
    sets = "".join(f", {name} = :{name}" for name in columns)
    guard = " AND stage = :expect_stage" if expect_stage is not None else ""
    written = db.execute(
        text(f"UPDATE lending.intake_applications SET answers = :answers, updated_at = :now{sets} WHERE id = :id{guard}"),
        {"answers": json.dumps(stored), "now": now, "id": application_id, "expect_stage": expect_stage, **columns},
    ).rowcount
    if expect_stage is not None and written != 1:
        raise ApplicationClosed(application_id)


def _insert_application(db: Session, *, stage: str, answers: Mapping[str, Any], partner_id: Optional[int],
                        now: datetime) -> int:
    return int(db.execute(
        text("INSERT INTO lending.intake_applications (stage, purpose, answers, partner_id, will_contact, is_test, "
             "created_at, updated_at) VALUES (:stage, :purpose, :answers, :partner, :no, :no, :now, :now) RETURNING id"),
        {"stage": stage, "purpose": answers.get("purpose"), "answers": json.dumps(dict(answers)),
         "partner": partner_id, "no": False, "now": now},
    ).scalar_one())


def queue_lookup(db: Session, application_id: int, kind: str, now: datetime, *, status: str = "pending",
                 result: Optional[dict] = None) -> None:
    """One lookup row per application and kind; an existing one is left as it is."""
    db.execute(text("INSERT INTO lending.intake_lookups (application_id, kind, status, attempts, result, updated_at) "
                    "VALUES (:app, :kind, :status, 0, :result, :now) ON CONFLICT (application_id, kind) DO NOTHING"),
               {"app": application_id, "kind": kind, "status": status,
                "result": json.dumps(result) if result is not None else None, "now": now})


def _queue_contract(db: Session, application_id: int, stored: Optional[StoredContract], now: datetime) -> None:
    """The newest contract is the one read: a buyer's upload replaces the wholesaler's. A read already running is
    superseded too: its row goes back to pending (claim cleared), and the sweep drops the old result because its
    claim no longer matches."""
    if stored is None:
        return
    status, result = (("skipped", {"reason": "quarantined"}) if stored.quarantined
                      else ("pending", {"upload_id": stored.upload_id}))
    replaced = db.execute(text(
        "UPDATE lending.intake_lookups SET status = :status, result = :result, attempts = 0, next_attempt_at = NULL, "
        "claimed_at = NULL, last_error = NULL, updated_at = :now "
        "WHERE application_id = :app AND kind = :kind"),
        {"status": status, "result": json.dumps(result), "now": now, "app": application_id,
         "kind": LOOKUP_CONTRACT}).rowcount
    if not replaced:
        queue_lookup(db, application_id, LOOKUP_CONTRACT, now, status=status, result=result)


# --------------------------------------------------------------------------- tokens

def _issue(db: Session, application_id: int, purpose: str, ttl: timedelta, now: datetime) -> str:
    token = _new_token()
    db.execute(text("INSERT INTO lending.intake_tokens (application_id, purpose, token_hash, expires_at, wrong_tries, "
                    "created_at) VALUES (:app, :purpose, :hash, :expires, 0, :now)"),
               {"app": application_id, "purpose": purpose, "hash": hash_token(token), "expires": now + ttl, "now": now})
    return token


_TOKEN = text("SELECT t.id, t.application_id, t.used_at, t.locked_at, t.wrong_tries, a.stage "
              "FROM lending.intake_tokens t JOIN lending.intake_applications a ON a.id = t.application_id "
              "WHERE t.token_hash = :hash AND t.purpose = :purpose AND t.expires_at > :now")


def _live_token(db: Session, token: str, purpose: str, now: datetime) -> Optional[Mapping[str, Any]]:
    if not token:
        return None
    row = db.execute(_TOKEN, {"hash": hash_token(token), "purpose": purpose, "now": now}).mappings().first()
    if row is None or row["locked_at"] is not None or row["used_at"] is not None:
        return None
    return row


def issue_session(db: Session, application_id: int, now: datetime) -> str:
    return _issue(db, application_id, SESSION, timedelta(hours=SESSION_TOKEN_HOURS), now)


def issue_resume(db: Session, application_id: int, now: datetime) -> str:
    return _issue(db, application_id, RESUME, timedelta(days=RESUME_TOKEN_DAYS), now)


def application_for_session(db: Session, token: str, now: datetime) -> Optional[Application]:
    """The application a Stage 2 page belongs to, while its session token is live and Stage 2 is not yet in."""
    row = _live_token(db, token, SESSION, now)
    if row is None or row["stage"] != STAGE1:
        return None
    return load(db, int(row["application_id"]))


def resume_is_live(db: Session, token: str, now: datetime) -> bool:
    row = _live_token(db, token, RESUME, now)
    return row is not None and row["stage"] == STAGE1


class ResumeStatus(str, Enum):
    OK = "ok"
    WRONG = "wrong"
    LOCKED = "locked"  # this answer used the last try
    GONE = "gone"  # unknown, expired, locked or finished


@dataclass(frozen=True)
class ResumeCheck:
    status: ResumeStatus
    session_token: Optional[str] = None
    application: Optional[Application] = None
    tries_left: int = 0


def verify_resume(db: Session, token: str, last4: str, now: datetime) -> ResumeCheck:
    """The last four digits of the application's mobile number open it (D10); the third wrong answer locks the link."""
    row = _live_token(db, token, RESUME, now)
    if row is None or row["stage"] != STAGE1:
        return ResumeCheck(ResumeStatus.GONE)
    application = load(db, int(row["application_id"]))
    phone = (application.answers.get("phone") if application else None) or ""
    if len(phone) >= 4 and secrets.compare_digest(re.sub(r"\D", "", last4 or "")[-4:], phone[-4:]):
        return ResumeCheck(ResumeStatus.OK, issue_session(db, application.id, now), application)
    # One statement counts the try, so simultaneous wrong guesses cannot share a count.
    tries = db.execute(text(
        "UPDATE lending.intake_tokens SET wrong_tries = wrong_tries + 1, "
        "locked_at = CASE WHEN wrong_tries + 1 >= :max THEN :now ELSE locked_at END "
        "WHERE id = :id AND locked_at IS NULL RETURNING wrong_tries"),
        {"max": RESUME_MAX_WRONG_TRIES, "now": now, "id": row["id"]}).scalar()
    if tries is None:
        return ResumeCheck(ResumeStatus.GONE)
    if tries >= RESUME_MAX_WRONG_TRIES:
        logger.warning("[staged-intake] resume link of application %s locked after %d wrong tries",
                       row["application_id"], tries)
        return ResumeCheck(ResumeStatus.LOCKED)
    return ResumeCheck(ResumeStatus.WRONG, tries_left=RESUME_MAX_WRONG_TRIES - int(tries))


# --------------------------------------------------------------------------- wholesaler buyer link (D5)

_CONTRACT_PRICE = Field("purchase_price", "Contract price", "money")


def create_buyer_link(db: Session, partner_id: int, form: Mapping[str, Any], contract: Optional[Upload], *,
                      upload_dir: str, now: datetime) -> tuple[str, Optional[StoredContract]]:
    """A draft application holding the wholesaler's deal, and the one-time link they send their buyer."""
    address = _clean(form.get("property_address"))
    errors = [] if address else ["Please add the property address."]
    price = None
    try:
        price = _parse(_CONTRACT_PRICE, form.get("purchase_price"))
    except ValueError as exc:
        errors.append(str(exc))
    if errors:
        raise InvalidIntake(errors)
    application_id = _insert_application(db, stage=DRAFT, partner_id=partner_id, now=now,
                                         answers={"property_address": address, "purchase_price": price})
    stored = store_contract(db, application_id, contract, upload_dir=upload_dir, now=now) if contract else None
    _queue_contract(db, application_id, stored, now)
    token = _issue(db, application_id, BUYER, timedelta(days=BUYER_LINK_DAYS), now)
    logger.info("[staged-intake] buyer link issued: application %s partner %s", application_id, partner_id)
    return token, stored


def buyer_draft(db: Session, token: str, now: datetime) -> Optional[Application]:
    row = _live_token(db, token, BUYER, now)
    if row is None or row["stage"] != DRAFT:
        return None
    return load(db, int(row["application_id"]))


def _claim_buyer_draft(db: Session, token: str, now: datetime) -> Optional[Application]:
    """Use the link: only one submit can claim it."""
    draft = buyer_draft(db, token, now)
    if draft is None:
        return None
    claimed = db.execute(text("UPDATE lending.intake_tokens SET used_at = :now "
                              "WHERE token_hash = :hash AND purpose = :purpose AND used_at IS NULL"),
                         {"now": now, "hash": hash_token(token), "purpose": BUYER}).rowcount
    return draft if claimed == 1 else None


class LinkGone(LookupError):
    """A buyer link that is unknown, expired or already used."""


# --------------------------------------------------------------------------- Stage 1

@dataclass(frozen=True)
class Stage1Result:
    application_id: int
    lead: LeadOutcome
    session_token: Optional[str]  # None when the application stopped at Stage 1 (owner-occupied)
    contract: Optional[StoredContract]

    @property
    def excluded(self) -> bool:
        return self.session_token is None


def submit_stage1(db: Session, answers: Mapping[str, Any], occupancy: str, consents: Consents, *,
                  writer: LeadWriter, contract: Optional[Upload], buyer_token: Optional[str], upload_dir: str,
                  evidence: RequestEvidence, now: datetime) -> Stage1Result:
    """Create the lead through the website-lead path, store the application and queue its lookups. Raises
    ``InvalidIntake`` (nothing written) or ``LinkGone`` (a buyer link already used).

    An owner-occupied answer (business-purpose loans only, 1.1.2) saves the lead as excluded, as the website does, and
    stops the application there: no Stage 2, no contract stored, no lookups."""
    data = _web_lead_input(answers, occupancy, consents, evidence)
    draft: Optional[Application] = None
    if buyer_token:
        draft = _claim_buyer_draft(db, buyer_token, now)
        if draft is None:
            raise LinkGone()
    # A repeat inside the lead's dedup window (back button, double tap, or someone else typing the same phone) links
    # to the stored lead but always starts a new application: matching a phone proves nothing, so an earlier
    # application's answers and session are never handed out. Its own session and resume link keep working.
    lead = writer.create(db, data, now)
    base = draft.answers if draft is not None else {}
    merged = {**base, **{k: v for k, v in answers.items() if v is not None or k not in base}}
    application_id = draft.id if draft is not None else _insert_application(
        db, stage=DRAFT, answers=merged, partner_id=None, now=now)
    excluded = occupancy == OWNER_OCCUPIED
    will_contact = lead.will_contact
    _write_answers(db, application_id, merged, consents, now, stage=EXCLUDED if excluded else STAGE1,
                   purpose=merged.get("purpose"), web_lead_id=lead.lead_id, will_contact=will_contact,
                   stage1_at=now)
    if excluded:
        # A buyer link may already have queued the wholesaler's contract: nothing runs for a stopped application.
        db.execute(text("UPDATE lending.intake_lookups SET status = 'skipped', result = :reason, next_attempt_at = NULL, "
                        "updated_at = :now WHERE application_id = :app AND status IN ('pending', 'failed')"),
                   {"reason": json.dumps({"reason": "application excluded"}), "now": now, "app": application_id})
        logger.info("[staged-intake] stage 1 in: application %s lead %s owner-occupied, stopped", application_id,
                    lead.lead_id)
        return Stage1Result(application_id, lead, None, None)
    stored = store_contract(db, application_id, contract, upload_dir=upload_dir, now=now) if contract else None
    _queue_contract(db, application_id, stored, now)
    if merged.get("llc_name"):
        queue_lookup(db, application_id, LOOKUP_SUNBIZ, now)
    if merged.get("property_address"):
        queue_lookup(db, application_id, LOOKUP_PARCEL, now)
    session = issue_session(db, application_id, now)
    logger.info("[staged-intake] stage 1 in: application %s lead %s created=%s referred=%s", application_id,
                lead.lead_id, lead.created, bool(buyer_token))
    return Stage1Result(application_id, lead, session, stored)


# --------------------------------------------------------------------------- Stage 2

SUBMIT, SAVE, REFRESH = "submit", "save", "refresh"


@dataclass(frozen=True)
class Stage2Result:
    application: Application
    deliver: bool  # the lead got new details: deliver it to GoHighLevel again


def save_stage2(db: Session, application: Application, form: Mapping[str, Any], action: str, *,
                writer: LeadWriter, now: datetime) -> Stage2Result:
    """Store the Stage 2 answers. ``submit`` checks required answers, closes the application and merges the details
    into the lead; ``save`` / ``refresh`` keep it open. Raises ``InvalidIntake``."""
    submit = action == SUBMIT
    stage2 = parse_stage2(application.purpose, form, require=submit)
    answers = {**application.answers, **stage2}
    columns: dict[str, Any] = {"refi_kind": answers.get("refi_kind")}
    if submit:
        loan_type = loan_type_of(application.purpose, answers.get("refi_kind"))
        columns.update(stage=STAGE2, stage2_at=now, loan_type=loan_type.value if loan_type else None)
    _write_answers(db, application.id, answers, application.consents, now, expect_stage=STAGE1, **columns)
    deliver = False
    if submit and application.web_lead_id is not None:
        if _owns_lead_details(db, application.id, application.web_lead_id, answers.get("property_address")):
            data = _web_lead_input(answers, UNKNOWN, application.consents)
            deliver = writer.merge(db, application.web_lead_id, data)
        else:
            logger.info("[staged-intake] stage 2 in: application %s is for another property than lead %s's first "
                        "application: its details go in its own GHL note only", application.id, application.web_lead_id)
        queue_lookup(db, application.id, LOOKUP_GHL_NOTE, now)  # the full deal details reach GHL as one note
        logger.info("[staged-intake] stage 2 in: application %s details_added=%s", application.id, deliver)
    updated = load(db, application.id)
    if updated is None:
        raise LookupError(f"intake application {application.id} vanished mid-save")
    return Stage2Result(updated, deliver)


def _address_key(address: Optional[str]) -> str:
    return re.sub(r"[^a-z0-9]", "", (address or "").lower())


def _owns_lead_details(db: Session, application_id: int, lead_id: int, address: Optional[str]) -> bool:
    """Stage 2 fills the shared lead's blanks only for the lead's first application, or a later one for the same
    property: two properties under one phone (one lead, inside the dedup window) never mix their figures."""
    first = db.execute(text("SELECT id, answers FROM lending.intake_applications WHERE web_lead_id = :lead "
                            "ORDER BY id LIMIT 1"), {"lead": lead_id}).mappings().first()
    if first is None or int(first["id"]) == application_id:
        return True
    first_address = json.loads(first["answers"] or "{}").get("property_address")
    return _address_key(first_address) == _address_key(address)


def _contract_reading(db: Session, application_id: int) -> Optional[ContractReading]:
    raw = db.execute(text("SELECT result FROM lending.intake_lookups WHERE application_id = :app AND kind = :kind "
                          "AND status = 'ready'"), {"app": application_id, "kind": LOOKUP_CONTRACT}).scalar()
    return ContractReading.from_json(json.loads(raw)) if raw else None


def _confident(reading: ContractReading, key: str) -> Any:
    item = reading.fields.get(key)
    return item.value if item is not None and item.confidence >= CONTRACT_MIN_CONFIDENCE else None


def suggestions(db: Session, application: Application) -> dict[str, Any]:
    """Contract readings shown pre-filled where the borrower has not answered (D9). Never saved by themselves."""
    reading = _contract_reading(db, application.id)
    if reading is None:
        return {}
    keys = {spec.key for spec in stage2_fields(application.purpose)}
    return {key: value for key in keys
            if (value := _confident(reading, key)) is not None and application.answers.get(key) is None}


def _address_key(address: str) -> str:
    return " ".join(re.sub(r"[^A-Z0-9 ]", " ", address.upper()).split())


def contract_address_note(db: Session, application: Application) -> Optional[str]:
    """The address the contract shows, when it differs from the one the borrower typed (Stage 1), for them to check."""
    reading = _contract_reading(db, application.id)
    found = _confident(reading, "property_address") if reading is not None else None
    typed = application.answers.get("property_address") or ""
    if not found or _address_key(str(found)) == _address_key(typed):
        return None
    return str(found)


def _shown(spec: Field, value: Any) -> str:
    if spec.kind == "money" and isinstance(value, (int, float)):
        return f"${int(value):,}"
    if spec.kind == "select":
        return dict(spec.options).get(value, str(value))
    return str(value)


def deal_details(application: Application) -> list[tuple[str, str]]:
    """The Stage 2 answers given so far as (form label, shown value), in form order; unanswered ones left out."""
    answers = application.answers
    return [(spec.label, _shown(spec, answers[spec.key])) for spec in stage2_fields(application.purpose)
            if answers.get(spec.key) not in (None, "")]


def deal_note(application: Application, lookups: Mapping[str, Mapping[str, Any]]) -> str:
    """The GHL note for a completed application: what the lead's own fields cannot hold. Stage 1 contact details are
    already on the contact and are not repeated."""
    answers = application.answers
    lines = [f"Online application {application.id}: deal details from the borrower.",
             f"Loan for: {PURPOSES.get(application.purpose or '', '-')}"
             + (f" ({application.loan_type})" if application.loan_type else "") + "."]
    if answers.get("property_address"):
        lines.append(f"Property: {answers['property_address']}.")
    if application.partner_name:
        lines.append(f"Referred by: {application.partner_name}.")
    if answers.get("llc_name"):
        sunbiz = lookups.get(LOOKUP_SUNBIZ) or {}
        standing = (sunbiz.get("result") or {}).get("standing") if sunbiz.get("status") == LOOKUP_READY else None
        lines.append(f"LLC: {answers['llc_name']} (Sunbiz: {standing or 'not checked yet'}).")
    lines.extend(f"{label}: {value}" for label, value in deal_details(application))
    return "\n".join(lines)


def lookup_results(db: Session, application_id: int) -> dict[str, dict[str, Any]]:
    """Each lookup's status and result, for the confirmation page and the admin view."""
    rows = db.execute(text("SELECT kind, status, result, next_attempt_at FROM lending.intake_lookups "
                           "WHERE application_id = :app"), {"app": application_id}).mappings().all()
    # "retrying": a failed lookup with another attempt scheduled; a failed one without is final
    return {row["kind"]: {"status": row["status"], "result": json.loads(row["result"]) if row["result"] else None,
                          "retrying": row["status"] == "failed" and row["next_attempt_at"] is not None}
            for row in rows}
