"""R1 1.8 staged intake pages, served by ``lending-api`` under ``/api/lending/apply`` (nginx ``/api/lending/`` prefix).

GET  /api/lending/apply                  Stage 1 (mobile first, about 2 minutes)
GET  /api/lending/apply/r/{token}        Stage 1 pre-filled from a wholesaler's one-time buyer link
POST /api/lending/apply                  submit Stage 1 -> the website lead + Stage 2 page
POST /api/lending/apply/stage2           Stage 2: submit / save and finish later / check my contract
GET  /api/lending/apply/resume/{token}   save-and-resume: asks the last 4 digits of the mobile number
POST /api/lending/apply/resume/{token}   check them -> Stage 2

Public and unauthenticated, so every POST is rate limited per IP and Stage 1 carries a honeypot. Tokens travel in
the URL only for the resume and buyer links; Stage 2 carries a short-lived session token in a hidden field. Off
until ``LENDING_STAGED_INTAKE_ENABLED``.
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from typing import Any, Optional

from fastapi import APIRouter, BackgroundTasks, Depends, File, Form, Request, UploadFile
from fastapi.responses import HTMLResponse
from jinja2 import Environment, FileSystemLoader
from sqlalchemy.orm import Session

from config.lending_occupancy import WEB_QUESTION
from config.lending_staged_intake import (
    LOOKUP_CONTRACT,
    LOOKUP_FAILED,
    LOOKUP_PENDING,
    LOOKUP_RUNNING,
    MAX_CONTRACT_BYTES,
    PRIVACY_URL,
    PURPOSES,
    TERMS_URL,
    RATE_LIMIT_PER_WINDOW,
    RATE_LIMIT_SCOPE,
    RATE_LIMIT_WINDOW_SECONDS,
    RESUME_TOKEN_DAYS,
    STAGE1_FIELDS,
)
from config.lending_web import AI_CALL_CONSENT_TEXT, CALL_CONSENT_TEXT, SMS_CONSENT_TEXT
from config.settings import get_settings
from src.lending.db import get_lending_db
from src.lending.staged_intake import service
from src.lending.staged_intake.ports import LeadWriter, ResumeNotifier
from src.lending.staged_intake.service import ResumeStatus
from src.lending.staged_intake.uploads import InvalidUpload, StoredContract, alert_quarantined, validate_contract
from src.lending.staged_intake.web import evidence_of, form_errors, link_base, read_upload
from src.services.rate_limit import enforce_or_429

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/lending/apply", tags=["lending-intake"])

_INTAKE_PAGES = Path(__file__).resolve().parents[1] / "lending" / "staged_intake" / "pages"
_PARTNER_PAGES = Path(__file__).resolve().parents[1] / "lending" / "partner_pages"

# The website's Deal Drop label (forced-action-ui, next-deal-lending-site); it is not a consent to texts or calls.
DEAL_DROP_TEXT = ("Optional: Send me the weekly Next Deal Lending Deal Drop by email, with off-market deals in the "
                  "areas I buy, at the email address above. About one email per week. Unsubscribe any time with the "
                  "link in any email or by emailing optout@nextdeallending.com. Not required to send this form.")
CONSENT_BOXES = (
    {"name": "sms_consent", "text": SMS_CONSENT_TEXT},
    {"name": "call_consent", "text": CALL_CONSENT_TEXT},
    {"name": "ai_call_consent", "text": AI_CALL_CONSENT_TEXT},
    {"name": "deal_drop_optin", "text": DEAL_DROP_TEXT},
)
_YES = {"yes", "on", "true", "1"}


def _money(value: Any) -> str:
    if value is None or value == "":
        return ""
    try:
        return f"${int(value):,}"
    except (TypeError, ValueError):
        return str(value)


@lru_cache(maxsize=1)
def pages() -> Environment:
    env = Environment(loader=FileSystemLoader([str(_INTAKE_PAGES), str(_PARTNER_PAGES)]), autoescape=True)
    env.filters["money"] = _money
    return env


def page(name: str, status_code: int = 200, **context: Any) -> HTMLResponse:
    return HTMLResponse(pages().get_template(name).render(**context), status_code=status_code)


def _gone(status_code: int = 404) -> HTMLResponse:
    return page("inactive.html", status_code=status_code,
                message="This link is no longer active. Please start a new application or call (656) 221-1100.")


def _now() -> datetime:
    return datetime.now(timezone.utc)


# Seams the tests replace.
def lead_writer() -> LeadWriter:
    from src.lending.staged_intake.lead_writer import WebLeadWriter

    return WebLeadWriter()


def resume_notifier() -> ResumeNotifier:
    from src.lending.staged_intake.notify import GhlResumeNotifier

    return GhlResumeNotifier()


def deliver_in_background(lead_id: int) -> None:
    from src.api.lending_web_router import deliver_in_background as deliver

    deliver(lead_id)


def send_alerts_in_background(stored: Optional[StoredContract], night: bool) -> None:
    """After the response: the quarantine alert, and the night responder's first question. Never raises."""
    try:
        alert_quarantined(stored)
    except Exception as exc:
        logger.error("[staged-intake] quarantine alert failed (%s)", type(exc).__name__)
    if night:
        try:
            from src.lending.after_hours_responder import run_send_cycle_now

            run_send_cycle_now()
        except Exception as exc:
            logger.error("[staged-intake] night responder send failed (%s)", type(exc).__name__)


def _enabled() -> bool:
    return bool(get_settings().lending_staged_intake_enabled)


def _stage1_page(values: dict[str, Any], *, errors: Optional[list[str]] = None, buyer_token: Optional[str] = None,
                 referrer: Optional[str] = None, status_code: int = 200) -> HTMLResponse:
    return page("stage1.html", status_code=status_code, fields=STAGE1_FIELDS, values=values, errors=errors or [],
                buyer_token=buyer_token, referrer=referrer, consent_boxes=CONSENT_BOXES,
                occupancy_question=WEB_QUESTION, max_mb=MAX_CONTRACT_BYTES // (1024 * 1024),
                privacy_url=PRIVACY_URL, terms_url=TERMS_URL)


def _stage2_page(db: Session, application: service.Application, session_token: str, *,
                 values: Optional[dict[str, Any]] = None, errors: Optional[list[str]] = None, fresh: bool = False,
                 status_code: int = 200) -> HTMLResponse:
    lookups = service.lookup_results(db, application.id)
    reading = lookups.get(LOOKUP_CONTRACT, {})
    contract = reading.get("status")
    return page("stage2.html", status_code=status_code, fields=service.stage2_fields(application.purpose),
                values=values if values is not None else application.answers, errors=errors or [],
                suggested=service.suggestions(db, application), session=session_token, fresh=fresh,
                purpose_label=PURPOSES.get(application.purpose or "", "Your loan"),
                contract_address=service.contract_address_note(db, application),
                contract_pending=contract in {LOOKUP_PENDING, LOOKUP_RUNNING} or bool(reading.get("retrying")),
                contract_failed=contract == LOOKUP_FAILED and not reading.get("retrying"))


# --------------------------------------------------------------------------- Stage 1

async def form_fields(request: Request) -> dict[str, Any]:
    """The posted text fields (the page's field list comes from config, so they are not declared one by one)."""
    return {key: value for key, value in (await request.form()).items() if isinstance(value, str)}


@router.get("", response_class=HTMLResponse)
def stage1_form() -> HTMLResponse:
    if not _enabled():
        return _gone()
    return _stage1_page({})


@router.get("/r/{token}", response_class=HTMLResponse)
def buyer_link_form(token: str, db: Session = Depends(get_lending_db)) -> HTMLResponse:
    if not _enabled():
        return _gone()
    draft = service.buyer_draft(db, token, _now())
    if draft is None:
        return _gone()
    return _stage1_page({"property_address": draft.answers.get("property_address")}, buyer_token=token,
                        referrer=draft.partner_name)


@router.post("", response_class=HTMLResponse)
def submit_stage1(
    request: Request,
    background_tasks: BackgroundTasks,
    contract: Optional[UploadFile] = File(default=None),
    company_website: str = Form(default=""),  # honeypot: hidden on the page, bots fill it
    buyer_token: str = Form(default=""),
    form: dict[str, Any] = Depends(form_fields),
    db: Session = Depends(get_lending_db),
) -> HTMLResponse:
    if not _enabled():
        return _gone()
    enforce_or_429(request, RATE_LIMIT_SCOPE, RATE_LIMIT_PER_WINDOW, RATE_LIMIT_WINDOW_SECONDS)
    if company_website:
        logger.info("[staged-intake] honeypot tripped: submission dropped")
        return page("done.html", will_contact=False)
    return _stage1(request, background_tasks, db, form, contract, buyer_token or None)


def _stage1(request: Request, background_tasks: BackgroundTasks, db: Session, form: dict[str, Any],
            contract: Optional[UploadFile], buyer_token: Optional[str]) -> HTMLResponse:
    values = {**form, "email": form.get("email")}
    try:
        answers, occupancy = service.parse_stage1(form)
        upload = validate_contract(read_upload(contract))
        ticked = {box["name"]: str(form.get(box["name"], "")).lower() in _YES for box in CONSENT_BOXES}
        consents = service.Consents(sms=ticked["sms_consent"], call=ticked["call_consent"],
                                    ai_call=ticked["ai_call_consent"], deal_drop=ticked["deal_drop_optin"])
        result = service.submit_stage1(
            db, answers, occupancy, consents, writer=lead_writer(), contract=upload, buyer_token=buyer_token,
            upload_dir=get_settings().lending_intake_upload_dir, evidence=evidence_of(request), now=_now())
        db.commit()
    except (service.InvalidIntake, InvalidUpload) as exc:
        db.rollback()
        return _stage1_page(values, errors=form_errors(exc), buyer_token=buyer_token, status_code=400)
    except service.LinkGone:
        db.rollback()
        return _gone()
    except Exception as exc:
        db.rollback()
        logger.error("[staged-intake] stage 1 not saved (%s)", type(exc).__name__)
        return _stage1_page(values, errors=["We could not save your request. Please try again or call us."],
                            buyer_token=buyer_token, status_code=500)
    if result.lead.deliver:
        background_tasks.add_task(deliver_in_background, result.lead.lead_id)
    background_tasks.add_task(send_alerts_in_background, result.contract, result.lead.night_conversation)
    if result.excluded:
        return page("business_only.html")
    application = service.load(db, result.application_id)
    return _stage2_page(db, application, result.session_token, fresh=True)


# --------------------------------------------------------------------------- Stage 2

@router.post("/stage2", response_class=HTMLResponse)
def submit_stage2(request: Request, background_tasks: BackgroundTasks,
                  form: dict[str, Any] = Depends(form_fields),
                  db: Session = Depends(get_lending_db)) -> HTMLResponse:
    if not _enabled():
        return _gone()
    enforce_or_429(request, RATE_LIMIT_SCOPE, RATE_LIMIT_PER_WINDOW, RATE_LIMIT_WINDOW_SECONDS)
    session_token = form.get("session", "")
    now = _now()
    application = service.application_for_session(db, session_token, now)
    if application is None:
        return _gone()
    action = form.get("action") if form.get("action") in {service.SAVE, service.REFRESH} else service.SUBMIT
    try:
        result = service.save_stage2(db, application, form, action, writer=lead_writer(), now=now)
        resume_token = service.issue_resume(db, application.id, now) if action == service.SAVE else None
        db.commit()
    except service.InvalidIntake as exc:
        db.rollback()
        return _stage2_page(db, application, session_token, values={**application.answers, **form},
                            errors=exc.errors, status_code=400)
    except service.ApplicationClosed:
        db.rollback()  # submitted meanwhile (another tab): nothing written, no resume link issued
        return _gone()
    except Exception as exc:
        db.rollback()
        logger.error("[staged-intake] stage 2 of application %s not saved (%s)", application.id, type(exc).__name__)
        return _stage2_page(db, application, session_token, values={**application.answers, **form},
                            errors=["We could not save your details. Please try again or call us."], status_code=500)
    if result.deliver and application.web_lead_id is not None:
        background_tasks.add_task(deliver_in_background, application.web_lead_id)
    if action == service.SUBMIT:
        return page("done.html", will_contact=application.will_contact)
    if resume_token is not None:
        link = f"{link_base(request)}/api/lending/apply/resume/{resume_token}"
        answers = result.application.answers
        background_tasks.add_task(resume_notifier().send, application_id=application.id, link=link,
                                  email=answers.get("email"), phone=answers.get("phone"),
                                  first_name=(answers.get("name") or "").split(" ")[0] or None)
        return page("saved.html", link=link, days=RESUME_TOKEN_DAYS, has_email=bool(answers.get("email")))
    return _stage2_page(db, result.application, session_token)


# --------------------------------------------------------------------------- save and resume

@router.get("/resume/{token}", response_class=HTMLResponse)
def resume_form(token: str, db: Session = Depends(get_lending_db)) -> HTMLResponse:
    if not _enabled() or not service.resume_is_live(db, token, _now()):
        return _gone()
    return page("verify.html", token=token, errors=[])


@router.post("/resume/{token}", response_class=HTMLResponse)
def resume_check(token: str, request: Request, last4: str = Form(default=""),
                 db: Session = Depends(get_lending_db)) -> HTMLResponse:
    if not _enabled():
        return _gone()
    enforce_or_429(request, RATE_LIMIT_SCOPE, RATE_LIMIT_PER_WINDOW, RATE_LIMIT_WINDOW_SECONDS)
    check = service.verify_resume(db, token, last4, _now())
    db.commit()
    if check.status is ResumeStatus.OK:
        return _stage2_page(db, check.application, check.session_token)
    if check.status is ResumeStatus.WRONG:
        return page("verify.html", status_code=400, token=token,
                    errors=[f"Those digits don't match. {check.tries_left} "
                            f"{'try' if check.tries_left == 1 else 'tries'} left."])
    if check.status is ResumeStatus.LOCKED:
        return page("inactive.html", status_code=403,
                    message="Too many tries: this link is now locked. Please start a new application or call "
                            "(656) 221-1100.")
    return _gone()
