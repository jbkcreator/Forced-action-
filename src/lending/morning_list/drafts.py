"""R1 1.3 morning drafts (D8, D16, D18): one SMS (or email without text consent) per eligible list item, in Josh's
voice, held for approval in #approvals. Nothing here sends: ``submit_all`` hands each draft to ``SendGate.submit`` and
the relay runs every send-time check (consent, 8 AM-8 PM window, suppression, halt, recipient re-check).

Eligible: a new warm lead or a callback, more than 24 hours old for a warm lead (speed-to-lead owns the first day),
no outbound message from us or from GHL (workflows included, ``ghl_touch``) in the last 3 days and no open draft for
that phone. The writer (an LLM) sees the first
name and the one-line brief only, never a phone or email. A draft that fails, comes back empty, or quotes a number
(``reply_guard.quotes_numbers``: rates, points, fees, amounts) is replaced by the fixed template.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Callable, Iterable, Optional

from sqlalchemy import bindparam, text
from sqlalchemy.orm import Session

from config.lending_morning_list import (
    CALLBACK, SMS_LINE_TYPES, DRAFT_MIN_LEAD_AGE, DRAFT_REQUESTED_BY, DRAFT_TTL, DRAFTABLE, FALLBACK_EMAIL_BODY,
    FALLBACK_EMAIL_SUBJECT, FALLBACK_SMS, NEW_WARM_LEAD, NO_TOUCH_WINDOW, TEMPLATE_VERSION,
)
from packages.agent_core.send_gate import SendGate
from packages.agent_core.tools import EgressDraft, ToolContext
from src.lending.morning_list.items import ListItem
from src.lending.morning_list.time import et_date
from src.lending.cora_tools import BORROWER_MESSAGE_CHANNELS, borrower_draft_problem

logger = logging.getLogger(__name__)

SMS_MAX_CHARS = 320
WRITER_VERSION = "morning_list_llm_v1"
_CONTACT_REF = {"lf": "lendingflow_lead", "web": "web_lead"}

# Drafts not yet decided or still in flight (agent_core ActionStatus; "held" is 0.4's review state).
_OPEN = ("pending", "revising", "approved", "sending", "held")
# Phones with an open draft, or a borrower message actually sent to them in the no-touch window. CRM updates
# (stage, tag, note, task) and blocked or failed messages are not contact.
_TOUCHED = text("""
    SELECT recipient_phone, status FROM lending.pending_actions
     WHERE recipient_phone IN :phones
       AND (status IN :open
            OR (status = 'sent' AND channel IN :channels AND executed_at >= :since))
""").bindparams(bindparam("phones", expanding=True), bindparam("open", expanding=True),
               bindparam("channels", expanding=True))
_DRAFTED = text("SELECT idempotency_key FROM lending.pending_actions WHERE idempotency_key IN :keys"
                ).bindparams(bindparam("keys", expanding=True))


@dataclass(frozen=True)
class DraftRequest:
    first_name: str
    brief: str
    channel: str  # "sms" or "email"
    reason: str
    examples: tuple[str, ...] = ()  # recent approved Cora texts, for Josh's voice (D8)


DraftWriter = Callable[[DraftRequest], Optional[str]]
LineTypeOf = Callable[[Session, str, datetime], Optional[str]]  # (db, phone, now) -> line type, None when unknown


@dataclass(frozen=True)
class DraftContext:
    now: datetime
    text_consent: Callable[[str], bool]
    recently_contacted: set[str]
    open_drafts: set[str]
    examples: tuple[str, ...] = ()


@dataclass(frozen=True)
class MorningDraft:
    item: ListItem
    draft: EgressDraft
    key: str


def _eligible(item: ListItem, ctx: DraftContext) -> bool:
    if item.reason not in DRAFTABLE or not item.phone:
        return False
    if item.phone in ctx.recently_contacted or item.phone in ctx.open_drafts:
        return False
    if item.reason == NEW_WARM_LEAD:
        return item.received_at is not None and ctx.now - item.received_at >= DRAFT_MIN_LEAD_AGE
    return item.reason == CALLBACK


def _written(writer: DraftWriter, request: DraftRequest) -> Optional[str]:
    try:
        body = (writer(request) or "").strip()
    except Exception as exc:  # any writer failure: the template goes instead
        logger.warning("[morning-list] draft writer failed (%s)", type(exc).__name__)
        return None
    if not body or borrower_draft_problem({"body": body}) or (request.channel == "sms" and len(body) > SMS_MAX_CHARS):
        return None
    return body


def _textable_line(item: ListItem) -> bool:
    """A known landline (any known type but mobile or VoIP) gets an email, never an SMS; an unknown type is left to
    the send gate's own line-type check."""
    known = (item.line_type or "").strip().lower()
    return not known or known == "unknown" or known in SMS_LINE_TYPES


def _draft(item: ListItem, writer: DraftWriter, ctx: DraftContext) -> Optional[EgressDraft]:
    text_ok = ctx.text_consent(item.phone or "") and _textable_line(item)
    if not text_ok and not item.email:
        return None
    channel = "sms" if text_ok else "email"
    first = item.first_name or "there"
    body = _written(writer, DraftRequest(first_name=first, brief=item.brief, channel=channel, reason=item.reason,
                                         examples=ctx.examples))
    version = WRITER_VERSION if body else TEMPLATE_VERSION
    contact_ref = None
    prefix, _, number = item.ref.partition(":")
    if prefix in _CONTACT_REF:
        contact_ref = f"{_CONTACT_REF[prefix]}:{number}"
    if text_ok:
        payload = {"to_phone": item.phone, "body": body or FALLBACK_SMS.format(first_name=first)}
        executor = "ghl_sms"
    else:
        payload = {"to_email": item.email, "to_phone": item.phone, "subject": FALLBACK_EMAIL_SUBJECT,
                   "body": body or FALLBACK_EMAIL_BODY.format(first_name=first)}
        executor = "ghl_email"
    payload["template_version"] = version
    summary = f"🌅 Morning follow-up · {version}\n{item.name or 'Lead'} (…{item.last4}): {item.brief}"[:300]
    return EgressDraft(channel=executor, payload=payload, summary=summary, recipient_phone=item.phone,
                       recipient_email=item.email, contact_ref=contact_ref, deal_ref=None)


def morning_drafts(items: Iterable[ListItem], writer: DraftWriter, ctx: DraftContext) -> list[MorningDraft]:
    """The drafts to hold for approval, in list order."""
    out = []
    for item in items:
        if not _eligible(item, ctx):
            continue
        draft = _draft(item, writer, ctx)
        if draft is not None:
            out.append(MorningDraft(item=item, draft=draft, key=draft_key(ctx.now, item)))
    return out


def with_line_types(db: Session, items: Iterable[ListItem], now: datetime, line_type_of: LineTypeOf
                    ) -> list[ListItem]:
    """R1 1.3 G4: draftable items with a phone and no cached line type get one now (``line_type_of`` is
    ``compliance.line_type_for_list``: cache first, then one Telnyx lookup inside the daily cap). Each lookup runs in
    its own savepoint; a failure leaves the item unknown (the send gate still checks before any text)."""
    out: list[ListItem] = []
    for item in items:
        if item.reason in DRAFTABLE and item.phone and not item.line_type_known:
            try:
                with db.begin_nested():
                    found = line_type_of(db, item.phone, now)
            except Exception as exc:  # class only: the message can carry the number
                logger.warning("[morning-list] line type for %s not read (%s)", item.ref, type(exc).__name__)
                found = None
            if found:
                item = replace(item, line_type=found)
        out.append(item)
    return out


def draft_key(now: datetime, item: ListItem) -> str:
    """One morning draft per item per ET day (the gate's idempotency key)."""
    return f"morning:{et_date(now).isoformat()}:{item.ref}"


def already_drafted(db: Session, keys: list[str]) -> set[str]:
    return set(db.execute(_DRAFTED, {"keys": keys}).scalars()) if keys else set()


def touched_phones(db: Session, phones: list[str], now: datetime) -> tuple[set[str], set[str]]:
    """(phones messaged by us inside the no-touch window, phones with an open draft)."""
    if not phones:
        return set(), set()
    rows = db.execute(_TOUCHED, {"phones": phones, "open": list(_OPEN), "channels": sorted(BORROWER_MESSAGE_CHANNELS),
                                 "since": now - NO_TOUCH_WINDOW}).mappings().all()
    return ({r["recipient_phone"] for r in rows},
            {r["recipient_phone"] for r in rows if r["status"] in _OPEN})


# Recent texts Josh approved without edits through Cora: examples of his voice for the writer (D8).
_EXAMPLES = text("""
    SELECT payload FROM lending.pending_actions
     WHERE channel = 'ghl_sms' AND status = 'sent' AND revised_by IS NULL
     ORDER BY executed_at DESC LIMIT :limit
""")


def voice_examples(db: Session, limit: int = 5) -> tuple[str, ...]:
    bodies = []
    for row in db.execute(_EXAMPLES, {"limit": limit}).mappings():
        payload = row["payload"]
        body = payload.get("body") if isinstance(payload, dict) else None
        if body and not borrower_draft_problem({"body": body}):
            bodies.append(str(body)[:SMS_MAX_CHARS])
    return tuple(bodies)


def submit_all(gate: SendGate, drafts: Iterable[MorningDraft], *, approvals_channel: str) -> int:
    """Hold each draft for approval; its key makes a repeat return the same card, never a second one."""
    count = 0
    for d in drafts:
        context = ToolContext(user_id=DRAFT_REQUESTED_BY, is_approver=False, channel=approvals_channel,
                              thread_ts="", tool_use_id=d.key)
        try:
            gate.submit(d.draft, tool_name=DRAFT_REQUESTED_BY, context=context, ttl=DRAFT_TTL)
            count += 1
        except Exception as exc:  # one refused draft never stops the rest; the line is still in the digest
            logger.error("[morning-list] draft %s not queued (%s)", d.item.ref, type(exc).__name__)
    return count


JOSH_VOICE = (
    "You write one short follow-up message from Josh at Next Deal Lending (private and hard-money loans for "
    "real estate investors), to a borrower who asked about a loan and has not talked to him yet. Plain, friendly, "
    "direct, first person, no emojis, no exclamation marks. Ask for a quick call today. Never state a rate, points, "
    "fee, amount, percentage or approval. Do not add an opt-out line. Return only the message text."
)


def anthropic_writer(messages_client, model: str) -> DraftWriter:
    """An LLM writer on Cora's Anthropic client. Input: first name, brief, channel; output: the message text."""
    def write(request: DraftRequest) -> Optional[str]:
        limit = "under 300 characters, SMS" if request.channel == "sms" else "3 to 5 sentences, email body"
        examples = "".join(f"Example of Josh's style:\n{e}\n\n" for e in request.examples)
        prompt = (f"{examples}Borrower first name: {request.first_name}\n"
                  f"What we know: {request.brief or 'a loan request'}\n"
                  f"Why now: {'they asked for a callback' if request.reason == CALLBACK else 'new lead, not reached'}\n"
                  f"Length: {limit}.")
        response = messages_client.create(model=model, max_tokens=300, system=JOSH_VOICE,
                                          messages=[{"role": "user", "content": prompt}])
        return "".join(getattr(block, "text", "") for block in response.content)
    return write
