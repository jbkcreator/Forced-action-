"""Cora's tools over the lending data (read-only), her standing-rule memory, and gated drafts.

Read tools run inside a ``READ ONLY`` transaction with a statement timeout, so even a bad query
cannot change or stall the shared database. Phone numbers leave as the last four digits only
(the tool registry also masks any long digit run in a result). Draft tools never contact anyone:
they resolve the recipient from the database by ``lead_ref`` (the model never types a phone
number or address) and return an :class:`EgressDraft` for the send gate.
"""
from __future__ import annotations

import json
import logging
import re
from config.lending_standing_sends import CORA_EMAIL_TEMPLATE, CORA_SMS_TEMPLATE
from collections.abc import Callable, Iterator, Mapping
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Literal, Optional, Sequence
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import bindparam, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.orm import Session

from config.lending_compliance import DEFAULT_TZ
from config.lending_contact_spine import TIMELINE_LIMIT, TIMELINE_MAX_LIMIT
from config.lending_instant_quote import MAX_DEAL_AMOUNT as MAX_QUOTE_AMOUNT
from config.lending_reply_agent import QUOTED_NUMBER_PATTERNS
from config.settings import get_settings
from packages.agent_core.governance import SafetyLevel
from packages.agent_core.memory import AgentMemory, MemoryFull
from packages.agent_core.tools import EgressDraft, Tool, ToolContext, ToolInputError
from src.lending.spine.card import finish_card, find_contacts, live_sources, load_card
from src.lending.spine.touches import TouchSource
from src.lending.attempt_log import (
    AttemptLog,
    LeadNotFound,
    MessageReader,
    RecordingCheck,
    attempt_log_for,
    attempt_row,
    load_lead_calls,
    summary,
    to_csv,
)
from src.lending.closing.doc_access import (
    DocumentQuarantined,
    find_document_borrowers,
    issue_view_link,
    latest_upload,
)
from src.lending.closing.doc_chase import open_chase_summaries, start_chase
from src.lending.closing.drafts import Recipient
from src.lending.contracts import BorrowerProfile, LoanRequest
from src.lending.cora_channels import (
    MAX_READ_HOURS,
    MAX_READ_MESSAGES,
    ChannelDirectory,
    ChannelUnavailable,
    SlackChannel,
)
from src.lending.cora_inbox import OPEN_STATUSES, close_item, get_item, open_items, slack_safe
from src.lending.instant_quote import Guarantor, QuoteRequest, quote
from src.lending.instant_quote.engine import BorrowerType, Purpose
from src.lending.instant_quote.store import QuoteStore, SqlQuoteStore, audit_record
from src.lending.lender_fit import evaluate_lender_fit
from src.lending.partner_service import PartnerLinkNotConfigured
from src.lending.security.rbac import (
    CALLER_DB_ROLE,
    INSUFFICIENT_PRIVILEGE,
    SLACK_ISSUER,
    CallerDbRoleUnavailable,
    DocumentAccessDenied,
    Role,
    assume_caller_db_role,
    pg_error_code,
    role_for_slack_user,
)
from src.lending.scoreboard import build_scoreboard
from src.lending.slack_names import name_and_ref, names_by_phone, readable_ref
from src.services.phone_utils import normalize

logger = logging.getLogger(__name__)

STATEMENT_TIMEOUT = "5s"
MAX_ROWS = 50
_TZ = ZoneInfo(DEFAULT_TZ)
_LEAD_REF = re.compile(r"^(web_lead|lendingflow_lead|contact):(\d+)$")
_LEAD_SQL = {
    "web_lead": "SELECT name, phone, email, ghl_contact_id FROM lending.web_leads WHERE id = :id",
    "lendingflow_lead": ("SELECT NULLIF(concat_ws(' ', first_name, last_name), '') AS name, phone, email, "
                         "ghl_contact_id FROM lending.lendingflow_leads WHERE id = :id"),
    "contact": "SELECT NULL AS name, phone, email, NULL AS ghl_contact_id FROM lending.contacts WHERE id = :id",
}

# Free-form SQL guard. The READ ONLY transaction is the hard stop for writes; these checks keep the
# query inside the lending schema and away from server functions.
_SQL_START = re.compile(r"^\s*(select|with)\b", re.IGNORECASE)
_SQL_FORBIDDEN = re.compile(
    r"\b(insert|update|delete|merge|drop|alter|create|grant|revoke|truncate|copy|call|do|vacuum|analyze|"
    r"set|reset|lock|refresh|comment|listen|notify|prepare|execute|discard)\b"
    r"|\bpg_\w+\s*\(|\bdblink\b|\blo_\w+\s*\(|\binto\b"
    # R1 0.2: set_config('role', ...) would switch a caller back from lending_caller, and the *_to_xml functions run
    # a query held in a string, out of sight of the table and schema checks.
    r"|\bset_config\s*\(|\bcurrent_setting\s*\(|\b\w*_to_xml\w*\s*\(",
    re.IGNORECASE,
)
_SQL_JOINED = re.compile(r"\bjoin\s+(?:lateral\s+)?([a-zA-Z_\"][\w\".]*)", re.IGNORECASE)
_SQL_FROM = re.compile(r"\bfrom\b", re.IGNORECASE)
_SQL_PAREN_GROUP = re.compile(r"\([^()]*\)")
_SUBQUERY_MARK = "__group__"
# Where a FROM list ends: the next clause keyword, a join, or the subquery's closing parenthesis.
_SQL_FROM_LIST_END = re.compile(
    r"\b(?:where|group|order|limit|having|union|intersect|except|window|offset|fetch|on|using|join|inner|"
    r"left|right|full|cross|natural)\b|\)",
    re.IGNORECASE,
)

# Verbatim consent wording and certificates stay out of Slack: the yes/no consent fields answer
# every operational question. Named in a query -> refused; picked up by SELECT * -> blanked.
CONSENT_TEXT_COLUMNS = frozenset({"consent_text", "call_consent_text", "raw_certificate", "tcpa_disclosure_text"})
_CONSENT_TEXT = re.compile(r"\b(?:" + "|".join(sorted(CONSENT_TEXT_COLUMNS)) + r")\b", re.IGNORECASE)
CONSENT_TEXT_HIDDEN = "[consent text not shown]"
# R1 0.2: where a borrower's file is stored and link token hashes never reach Slack, even for an admin.
STORAGE_COLUMNS = frozenset({"stored_path", "token_hash"})
_STORAGE_TEXT = re.compile(r"\b(?:" + "|".join(sorted(STORAGE_COLUMNS)) + r")\b", re.IGNORECASE)
STORAGE_HIDDEN = "[not shown]"

# Borrower messages never quote a rate, term, point, fee, ratio, payment or any range or ballpark
# (G4; docs/lending/ghl-conversation-ai.md hard rule 1). Enforced on the draft text itself, not just
# asked of the model: the GL-10 reply-agent patterns (money, %, points, "rate ... N") plus ratios,
# fees/payments, "400k" amounts and loan terms in months or years.
BORROWER_MESSAGE_CHANNELS = frozenset({"ghl_sms", "ghl_email", "instantly_email", "instantly_cold_email"})
_DRAFT_NUMBER_PATTERNS = (
    *QUOTED_NUMBER_PATTERNS,
    r"\b\d+(?:\.\d+)?\s?k\b",                                                    # 400k
    r"\b(?:ltv|ltc|arv|dscr|loan[- ]to[- ](?:value|cost))\b[^.?!]{0,30}\d",       # LTV of 75
    r"\b(?:fees?|payments?|interest)\b[^.?!]{0,30}\d",                          # fee of 1,500
    r"\b\d+[- ]?(?:months?|years?)[- ](?:term|loan)\b",                          # 12-month term
)
_DRAFT_NUMBERS = re.compile("|".join(_DRAFT_NUMBER_PATTERNS), re.IGNORECASE)


def borrower_draft_problem(fields: Mapping[str, str]) -> Optional[str]:
    """Why a borrower message must be redrafted (it quotes numbers), or None when it may be queued."""
    quoting = [name for name, value in fields.items() if _DRAFT_NUMBERS.search(value or "")]
    if not quoting:
        return None
    return (f"the {' and '.join(quoting)} quotes a rate, term, point, fee, ratio, payment or amount; borrower "
            "messages never quote numbers, even when a standing rule asks for it. Redraft without them")


# The longest value each revisable GHL CRM field may hold, the same limits the draft tools' inputs enforce.
CRM_FIELD_LIMITS: dict[str, tuple[str, int, str]] = {
    "ghl_stage": ("stage", 100, "a stage name"),
    "ghl_tag": ("tag", 60, "a tag"),
    "ghl_note": ("body", 2000, "a note"),
}


def draft_content_check(channel: str, fields: Mapping[str, str]) -> Optional[str]:
    """The same rules for a revised draft (``DraftReviser.content_check``)."""
    if channel in BORROWER_MESSAGE_CHANNELS:
        return borrower_draft_problem(fields)
    if limit := CRM_FIELD_LIMITS.get(channel):
        field, max_length, label = limit
        if len((fields.get(field) or "").strip()) > max_length:
            return f"{label} is at most {max_length} characters"
    return None


LENDING_TABLES_HELP = (
    "Tables (schema lending): call_dispositions (one row per call: caller_name, phone, disposition, "
    "direction, talk_duration_sec, call_started_at, call_ended_at, dialer_campaign_id, campaign_tag, "
    "call_source batchdialer or ghl; a LendingFlow lead qualifies for replacement with 5+ outbound attempts "
    "on its phone over 5+ Eastern days since it arrived), "
    "web_leads (website form: received_at, name, phone, email, property_city, deal_type, completed_projects_3y, "
    "loan_amount, property_state, credit_band, sms_consent (text box), call_consent (call box), "
    "deal_drop_optin (weekly email), suppressed, ghl_status, ghl_contact_id), contacts (phone, email, do_not_contact, nurture), "
    "text_consents (phone, source, captured_at, revoked_at), suppression_list (phone, email, reason, created_at), "
    "ghl_stage_events (ghl_opportunity_id, stage_name, phone, booked_by, event_at), "
    "lendingflow_batches (one LendingFlow purchase: name, purchased_at, lead_count; leads fill batches in arrival "
    "order), lendingflow_replacements (lead_id, status requested/credited/denied, requested_at, decided_at), "
    "booking_messages "
    "(booking_ref, kind, send_at, status, first_name, slot_start_utc, booked_by), confirmation_tasks "
    "(booking_ref, assignee, due_date, completed_at, cancelled_at), missed_call_events (phone, event_date_et, status), "
    "pending_actions, agent_memory."
)


QUOTE_CALLER = "cora"  # api_key_label on lending.instant_quotes for a quote Cora ran


class _Input(BaseModel):
    model_config = ConfigDict(extra="forbid")


class DayInput(_Input):
    day: Optional[date] = Field(None, description="Calendar day in Eastern time (YYYY-MM-DD). Defaults to today.")


class CallActivityInput(DayInput):
    caller: Optional[str] = Field(None, max_length=100, description="Filter to callers whose name contains this text.")
    limit: int = Field(20, ge=1, le=MAX_ROWS, description="How many recent calls to list.")


class FindLeadInput(_Input):
    query: str = Field(..., min_length=2, max_length=120, description="A name, phone number or email address.")


class ContactCardInput(_Input):
    query: str = Field(..., min_length=3, max_length=200,
                       description="A phone number, email address, name or lead_ref (e.g. lendingflow_lead:12).")
    limit: int = Field(TIMELINE_LIMIT, ge=1, le=TIMELINE_MAX_LIMIT, description="How many touches to list, newest first.")


class WebLeadsInput(_Input):
    since_days: int = Field(7, ge=1, le=90, description="Look back this many days.")
    ghl_status: Optional[Literal["pending", "synced", "contact_only", "failed", "excluded"]] = None
    limit: int = Field(25, ge=1, le=MAX_ROWS)


class BookingsInput(_Input):
    days: int = Field(2, ge=1, le=14, description="Bookings starting within this many days from now.")


class LenderFitInput(_Input):
    borrower: BorrowerProfile = Field(default_factory=BorrowerProfile)
    loan: LoanRequest


class QuoteGuarantorInput(_Input):
    fico: int = Field(..., ge=300, le=850, description="Soft-pull FICO.")
    completed_deals: int = Field(..., ge=0, description="Completed deals in the last 3 years (ask; never assume 0).")
    exits: int = Field(0, ge=0, description="Completed new-construction exits.")


class InstantQuoteInput(_Input):
    state: str = Field(..., min_length=2, max_length=2, description="Property state, e.g. FL.")
    zip_code: str = Field(..., pattern=r"^\d{5}$", description="Property ZIP code.")
    borrower_type: BorrowerType
    guarantors: list[QuoteGuarantorInput] = Field(..., min_length=1, max_length=10)
    purpose: Purpose
    purchase_price: Decimal = Field(..., gt=0, le=MAX_QUOTE_AMOUNT)
    rehab: Decimal = Field(..., ge=0, le=MAX_QUOTE_AMOUNT)
    arv: Decimal = Field(..., gt=0, le=MAX_QUOTE_AMOUNT, description="After-repair value.")
    existing_debt: Optional[Decimal] = Field(None, ge=0, le=MAX_QUOTE_AMOUNT, description="Refinance only.")
    loan_file_id: Optional[int] = Field(None, ge=1, description="The loan file (lending.loan_files.id) this quote is "
                                                               "for, when known; the quote is then logged on it.")


class AttemptLogInput(_Input):
    lead_id: int = Field(..., ge=1, description="The LendingFlow lead id (lendingflow_leads.id, e.g. 1424).")


class QueryInput(_Input):
    sql: str = Field(..., min_length=8, max_length=4000,
                     description="One read-only SELECT (or WITH ... SELECT) over lending.* tables, always "
                                 "schema-qualified (lending.web_leads). Use date_part()/date_trunc() rather than "
                                 f"EXTRACT(... FROM ...). At most {MAX_ROWS} rows come back. " + LENDING_TABLES_HELP)


class SaveRuleInput(_Input):
    category: str = Field(..., min_length=2, max_length=64, pattern=r"^[a-z][a-z0-9_]*$",
                          description="Short snake_case topic, e.g. messaging, underwriting, scheduling.")
    rule_text: str = Field(..., min_length=5, max_length=500, description="The rule exactly as the approver meant it.")


class NoInput(_Input):
    pass


class DeactivateRuleInput(_Input):
    memory_id: str = Field(..., pattern=r"^[0-9a-fA-F-]{36}$")


class DraftSmsInput(_Input):
    lead_ref: str = Field(..., pattern=_LEAD_REF.pattern, description="From find_lead, e.g. web_lead:12 or lendingflow_lead:56.")
    body: str = Field(..., min_length=1, max_length=600)


class DraftEmailInput(_Input):
    lead_ref: str = Field(..., pattern=_LEAD_REF.pattern)
    subject: str = Field(..., min_length=1, max_length=150)
    body: str = Field(..., min_length=1, max_length=5000)


class DraftPipelineMoveInput(_Input):
    lead_ref: str = Field(..., pattern=r"^web_lead:\d+$", description="Only website leads are in GHL today.")
    stage: str = Field(..., min_length=2, max_length=CRM_FIELD_LIMITS["ghl_stage"][1],
                       description="Target stage name in the Booked Calls pipeline.")


class DraftAddTagInput(_Input):
    lead_ref: str = Field(..., pattern=r"^web_lead:\d+$", description="Only website leads are in GHL today.")
    tag: str = Field(..., min_length=1, max_length=CRM_FIELD_LIMITS["ghl_tag"][1], pattern=r"\S",
                     description="One GoHighLevel tag.")


class DraftAddNoteInput(_Input):
    lead_ref: str = Field(..., pattern=r"^web_lead:\d+$", description="Only website leads are in GHL today.")
    body: str = Field(..., min_length=1, max_length=CRM_FIELD_LIMITS["ghl_note"][1], pattern=r"\S",
                      description="Internal note text.")


class StartChaseInput(_Input):
    lead_ref: str = Field(..., pattern=_LEAD_REF.pattern, description="From find_lead, e.g. web_lead:12.")
    quote_id: Optional[str] = Field(default=None, pattern=r"^[0-9a-fA-F-]{36}$",
                                    description="The borrower's instant quote id, when there is one.")


class SendDocumentLinkInput(_Input):
    borrower: str = Field(..., min_length=2, max_length=120,
                          description="What the user said: a name, the last 4 phone digits, a phone number, or a "
                                      "lead_ref from an earlier list.")
    item_code: str = Field(..., max_length=40, pattern=r"^[a-z_]+$",
                           description="The document: bank_statements, government_id, purchase_agreement, valuation, "
                                       "scope_of_work, entity_docs or interest_reserve_funds.")


class InboxListInput(_Input):
    item_id: Optional[int] = Field(None, ge=1, description="One item by its number (the #41 in a digest). "
                                                           "Omit to list the open items.")


class InboxDismissInput(_Input):
    item_id: int = Field(..., ge=1, description="The item's number, e.g. 41 for #41.")
    note: Optional[str] = Field(None, max_length=500, description="Why it is closed, in the approver's words.")


class InboxRouteInput(_Input):
    item_id: int = Field(..., ge=1, description="The item's number, e.g. 41 for #41.")
    channel: str = Field(..., min_length=1, max_length=80,
                         description="A channel from list_channels, by name (e.g. replies or #replies).")
    note: Optional[str] = Field(None, max_length=500, description="Anything the approver asked to add to the post.")


class ReadChannelInput(_Input):
    channel: str = Field(..., min_length=1, max_length=80, description="A channel from list_channels, by name.")
    hours: int = Field(MAX_READ_HOURS, ge=1, le=MAX_READ_HOURS, description="Look back this many hours.")


@dataclass(frozen=True)
class _Lead:
    ref: str
    name: Optional[str]
    phone: Optional[str]
    email: Optional[str]
    ghl_contact_id: Optional[str]


def _inbox_view(item: Mapping[str, Any]) -> dict[str, Any]:
    """An inbox item as the model sees it: payloads already hold ids and masked values only."""
    return {"id": item["id"], "type": item["event_type"], "summary": item["summary"], "status": item["status"],
            "intended_channel": item["target_channel"], "already_posted_there": item["channel_posted"],
            "routed_to": item["routed_channel"], "decided_by": item["decided_by"],
            "decided_at": _iso(item["decided_at"]), "created_at": _iso(item["created_at"]),
            "details": item["payload"]}


def _slack_time(ts: Optional[str]) -> Optional[str]:
    """A Slack ts as an Eastern-time ISO timestamp."""
    try:
        return datetime.fromtimestamp(float(ts), tz=_TZ).isoformat(timespec="minutes") if ts else None
    except ValueError:
        return None


def _detail_lines(payload: Optional[Mapping[str, Any]]) -> list[str]:
    """The item's payload as "key: value" lines, so the receiving team gets the ids the original alert carried
    (an appointment id, a dialer call id, a message key). Payloads hold ids and masked values only."""
    lines = []
    for key, value in (payload or {}).items():
        if value is None or value == "":
            continue
        shown = json.dumps(value, default=str, ensure_ascii=False) if isinstance(value, (dict, list)) else str(value)
        lines.append(f"{slack_safe(key.replace('_', ' '))}: {slack_safe(shown)}")
    return lines


def _routed_post(item: Mapping[str, Any], note: Optional[str], user_id: str) -> str:
    lines = [f"*{slack_safe(item['summary'] or 'Inbox item')}*", *_detail_lines(item.get("payload"))]
    if note:
        lines.append(slack_safe(note))
    lines.append(f"_Sent by <@{user_id}> via Cora (inbox #{item['id']})_")
    return "\n".join(lines)


def _last4(phone: Optional[str]) -> Optional[str]:
    return f"…{phone[-4:]}" if phone else None


def _who(lead: _Lead) -> str:
    """``Daniel Smith (contact 18008)`` for a draft summary; agent_core escapes the summary when it posts the card."""
    return name_and_ref(lead.name, readable_ref(lead.ref), escape=False)


def _today() -> date:
    return datetime.now(_TZ).date()


def _iso(value: Any) -> Any:
    return value.isoformat() if isinstance(value, (datetime, date)) else value


def _named_relations(statement: str) -> list[str]:
    """Every table name written after FROM (including comma-separated lists) or JOIN.

    A quick, readable first check. The authoritative one is :func:`relations_outside_schema` over
    PostgreSQL's own query plan, which also sees through views and nested subqueries.
    """
    # Peel parenthesised groups innermost-first so each level's FROM list reads as one flat run:
    # "FROM (SELECT ... FROM a) x, b" is scanned as "SELECT ... FROM a" and "FROM <group> x, b".
    pieces, remaining = [], statement
    while (group := _SQL_PAREN_GROUP.search(remaining)) is not None:
        pieces.append(group.group()[1:-1])
        remaining = f"{remaining[:group.start()]} {_SUBQUERY_MARK} {remaining[group.end():]}"
    pieces.append(remaining)

    names: list[str] = []
    for piece in pieces:
        names.extend(_SQL_JOINED.findall(piece))
        for match in _SQL_FROM.finditer(piece):
            rest = piece[match.end():]
            end = _SQL_FROM_LIST_END.search(rest)
            for item in rest[: end.start() if end else len(rest)].split(","):
                words = item.split()
                if words and words[0] != _SUBQUERY_MARK:
                    names.append(words[0])
    return names


def check_read_only_sql(sql: str) -> str:
    """Return the statement to run, or raise ToolInputError explaining why it is refused."""
    statement = sql.strip().rstrip(";").strip()
    if ";" in statement:
        raise ToolInputError("only one statement is allowed")
    if not _SQL_START.match(statement):
        raise ToolInputError("the query must start with SELECT or WITH")
    if _SQL_FORBIDDEN.search(statement):
        raise ToolInputError("the query uses a keyword or function that is not allowed in a read-only lookup")
    if _CONSENT_TEXT.search(statement):
        raise ToolInputError("consent wording and certificates are not shown in Slack; use the yes/no consent "
                             "fields (web_leads.sms_consent, web_leads.call_consent, text_consents) instead")
    if _STORAGE_TEXT.search(statement):
        raise ToolInputError("file locations and link tokens are not shown in Slack; ask for document status "
                             "(doc_chase_items.received_at) instead")
    cte_names = {name.lower() for name in re.findall(r"\b(\w+)\s+as\s*\(", statement, re.IGNORECASE)}
    for relation in _named_relations(statement):
        cleaned = relation.replace('"', "").lower()
        if cleaned in cte_names or cleaned.startswith("lending."):
            continue
        raise ToolInputError(f"only lending.* tables can be queried (found {relation})")
    return statement


def relations_outside_schema(plan: Any, schema: str = "lending") -> set[str]:
    """Tables a PostgreSQL ``EXPLAIN (VERBOSE, FORMAT JSON)`` plan reads outside ``schema``."""
    found: set[str] = set()
    stack = [plan]
    while stack:
        node = stack.pop()
        if isinstance(node, dict):
            if "Relation Name" in node and node.get("Schema") != schema:
                found.add(f"{node.get('Schema')}.{node['Relation Name']}")
            stack.extend(node.values())
        elif isinstance(node, list):
            stack.extend(node)
    return found


def _crm_draft(lead: _Lead, channel: str, fields: dict[str, str], summary: str) -> EgressDraft:
    """A GHL CRM write held for approval, aimed at the lead's GHL contact."""
    return EgressDraft(channel=channel, payload={"lead_ref": lead.ref, "ghl_contact_id": lead.ghl_contact_id, **fields},
                       summary=summary, recipient_phone=lead.phone, recipient_email=lead.email, contact_ref=lead.ref)


_PHONE_FLAGS_SQL = text("""
            SELECT p.phone,
                   -- the send check's rule (consent.has_text_consent): recorded consent, or a LendingFlow lead
                   -- with no revoked consent (client decision Nov 3); never while suppressed or do-not-contact
                   ((EXISTS (SELECT 1 FROM lending.text_consents t WHERE t.phone = p.phone AND t.revoked_at IS NULL)
                     OR (EXISTS (SELECT 1 FROM lending.lendingflow_leads l WHERE l.phone = p.phone)
                         AND NOT EXISTS (SELECT 1 FROM lending.text_consents t
                                          WHERE t.phone = p.phone AND t.revoked_at IS NOT NULL)))
                    AND NOT EXISTS (SELECT 1 FROM lending.suppression_list s WHERE s.phone = p.phone)
                    AND NOT EXISTS (SELECT 1 FROM lending.contacts c WHERE c.phone = p.phone AND c.do_not_contact))
                     AS text_consent,
                   EXISTS (SELECT 1 FROM lending.suppression_list s WHERE s.phone = p.phone) AS suppressed,
                   EXISTS (SELECT 1 FROM lending.contacts c WHERE c.phone = p.phone AND c.do_not_contact) AS do_not_contact,
                   (SELECT json_build_object('ended_at', d.call_ended_at, 'caller', d.caller_name,
                                             'disposition', COALESCE(d.disposition, d.disposition_raw))
                      FROM lending.call_dispositions d WHERE d.phone = p.phone
                     ORDER BY d.call_ended_at DESC NULLS LAST LIMIT 1) AS last_call
              FROM unnest(CAST(:phones AS text[])) AS p(phone)
        """)


def phone_flags(session: Session, phones: list[str]) -> dict[str, Mapping[str, Any]]:
    """Per phone: text consent (the send check's rule), suppressed, do-not-contact and the last call (Postgres)."""
    return {row["phone"]: row for row in session.execute(_PHONE_FLAGS_SQL, {"phones": phones}).mappings()}


def _contact_matches(session: Session, ids: list[int]) -> dict[str, Any]:
    if not ids:
        return {"matches": [], "note": "no contact matched"}
    rows = session.execute(text(
        "SELECT s.id, s.display_name, i.value FROM lending.contact_spine s "
        "LEFT JOIN lending.contact_identifiers i ON i.contact_id = s.id AND i.kind = 'phone' "
        "WHERE s.id IN :ids ORDER BY s.id, i.value").bindparams(bindparam("ids", expanding=True)), {"ids": ids})
    matches: dict[int, dict[str, Any]] = {}
    for contact_id, name, phone in rows:
        match = matches.setdefault(contact_id, {"contact_id": contact_id, "display_name": name, "phones_last4": []})
        if phone:
            match["phones_last4"].append(_last4(phone))
    return {"matches": list(matches.values()), "note": "pick one"}


class CoraToolkit:
    def __init__(self, engine: Engine, memory: AgentMemory,
                 campaign_names: Optional[Mapping[str, str]] = None, *,
                 channels: Optional[ChannelDirectory] = None,
                 inbox_session: Optional[Callable[[], AbstractContextManager[Session]]] = None,
                 attempt_messages: Optional[MessageReader] = None,
                 attempt_recordings: Optional[RecordingCheck] = None,
                 ledger_manifest: Optional[Callable[[], Optional[dict]]] = None,
                 quote_store: Optional[QuoteStore] = None,
                 contact_sources: Optional[Callable[[], Sequence[TouchSource]]] = None) -> None:
        """``channels`` is the channels Cora's bot is in: listed, read and routed to. ``inbox_session``
        overrides where the inbox tools read and write; tests pass their rolled-back session.
        ``attempt_messages`` reads a lead's GHL messages for the attempt log (None: calls only);
        ``attempt_recordings`` checks whether GHL holds a call's recording."""
        self._engine = engine
        self._memory = memory
        self._campaign_names = dict(campaign_names or {})
        self._channels = channels
        self._inbox_session = inbox_session
        self._attempt_messages = attempt_messages
        self._attempt_recordings = attempt_recordings
        self._ledger_manifest = ledger_manifest
        self._quote_store = quote_store
        self._contact_sources = contact_sources or live_sources

    @contextmanager
    def _inbox(self) -> Iterator[Session]:
        """A transaction for the inbox tools: committed on success, rolled back if the tool raises."""
        if self._inbox_session is not None:
            with self._inbox_session() as session:
                yield session
            return
        with Session(self._engine) as session, session.begin():
            session.execute(text(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'"))
            yield session

    @contextmanager
    def _read_only(self, db_role: Optional[str] = None) -> Iterator[Session]:
        """``db_role`` (R1 0.2): run the lookup as that Postgres role, e.g. lending_caller for a non-admin."""
        with Session(self._engine) as session:
            session.execute(text("SET TRANSACTION READ ONLY"))
            session.execute(text(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'"))
            if db_role is not None:
                assume_caller_db_role(session, db_role)
            try:
                yield session
            finally:
                session.rollback()

    # -- read-only -----------------------------------------------------------------------

    def pipeline_summary(self, args: DayInput, _: ToolContext) -> dict[str, Any]:
        day = args.day or _today()
        with self._read_only() as session:
            data = build_scoreboard(session, day, self._campaign_names)

        def rows(items) -> list[dict[str, Any]]:
            return [{"name": r.name, "dials": r.dials, "live": r.live, "gated": r.gated, "booked": r.booked,
                     "showed": r.showed, "nurture": r.nurture} for r in items]

        return {"day": day.isoformat(), "total": rows([data.total])[0], "by_caller": rows(data.by_caller),
                "by_campaign": rows(data.by_campaign),
                "by_number": [{"number": _last4(n.number), "dials": n.dials, "answered": n.answered}
                              for n in data.by_number]}

    def call_activity(self, args: CallActivityInput, _: ToolContext) -> dict[str, Any]:
        day = args.day or _today()
        start = datetime.combine(day, datetime.min.time(), tzinfo=_TZ)
        params = {"start": start, "end": start + timedelta(days=1),
                  "caller": f"%{args.caller}%" if args.caller else None, "limit": args.limit}
        where = ("call_ended_at >= :start AND call_ended_at < :end "
                 "AND (CAST(:caller AS text) IS NULL OR caller_name ILIKE :caller)")
        with self._read_only() as session:
            by_disposition = session.execute(
                text(f"SELECT COALESCE(disposition, disposition_raw, '(none)') AS disposition, count(*) AS calls "
                     f"FROM lending.call_dispositions WHERE {where} GROUP BY 1 ORDER BY calls DESC"), params).all()
            recent = session.execute(
                text(f"SELECT call_ended_at, caller_name, direction, phone, COALESCE(disposition, disposition_raw) AS d, "
                     f"talk_duration_sec FROM lending.call_dispositions WHERE {where} "
                     "ORDER BY call_ended_at DESC LIMIT :limit"), params).all()
        return {"day": day.isoformat(), "by_disposition": [{"disposition": d, "calls": n} for d, n in by_disposition],
                "recent_calls": [{"ended_at": _iso(r[0].astimezone(_TZ) if r[0] else None), "caller": r[1],
                                  "direction": r[2], "phone": _last4(r[3]), "disposition": r[4], "talk_sec": r[5]}
                                 for r in recent]}

    def find_lead(self, args: FindLeadInput, _: ToolContext) -> dict[str, Any]:
        query = args.query.strip()
        digits = re.sub(r"\D", "", query)
        phone = normalize(query) if len(digits) >= 7 else None
        email = query.lower() if "@" in query else None
        name = None if (phone or email) else f"%{query}%"
        with self._read_only() as session:
            leads = session.execute(text("""
                SELECT 'web_lead:' || w.id AS lead_ref, w.name, w.phone, w.email, w.received_at, w.deal_type,
                       w.property_city, w.ghl_status, w.ghl_contact_id IS NOT NULL AS in_ghl
                  FROM lending.web_leads w
                 WHERE (CAST(:phone AS text) IS NOT NULL AND w.phone = :phone)
                    OR (CAST(:email AS text) IS NOT NULL AND w.email = :email)
                    OR (CAST(:name AS text) IS NOT NULL AND w.name ILIKE :name)
                UNION ALL
                SELECT 'lendingflow_lead:' || l.id, NULLIF(concat_ws(' ', l.first_name, l.last_name), ''), l.phone,
                       l.email, l.received_at, l.loan_type, l.property_city, NULL, l.ghl_contact_id IS NOT NULL
                  FROM lending.lendingflow_leads l
                 WHERE (CAST(:phone AS text) IS NOT NULL AND l.phone = :phone)
                    OR (CAST(:email AS text) IS NOT NULL AND lower(l.email) = :email)
                    OR (CAST(:name AS text) IS NOT NULL AND concat_ws(' ', l.first_name, l.last_name) ILIKE :name)
                UNION ALL
                SELECT 'contact:' || c.id, NULL, c.phone, c.email, c.created_at, NULL, NULL, NULL, false
                  FROM lending.contacts c
                 WHERE (CAST(:phone AS text) IS NOT NULL AND c.phone = :phone)
                    OR (CAST(:email AS text) IS NOT NULL AND lower(c.email) = :email)
                 ORDER BY 5 DESC NULLS LAST LIMIT 5
            """), {"phone": phone, "email": email, "name": name}).mappings().all()
            phones = sorted({lead["phone"] for lead in leads if lead["phone"]})
            status = phone_flags(session, phones) if phones else {}
        results = []
        for lead in leads:
            flags = status.get(lead["phone"], {})
            results.append({
                "lead_ref": lead["lead_ref"], "name": lead["name"], "phone": _last4(lead["phone"]),
                "email": lead["email"], "first_seen": _iso(lead["received_at"]), "deal_type": lead["deal_type"],
                "property_city": lead["property_city"], "ghl_status": lead["ghl_status"], "in_ghl": lead["in_ghl"],
                "text_consent": flags.get("text_consent", False), "suppressed": flags.get("suppressed", False),
                "do_not_contact": flags.get("do_not_contact", False), "last_call": flags.get("last_call"),
            })
        return {"matches": results} if results else {"matches": [], "note": "no lead matched"}

    def contact_card(self, args: ContactCardInput, _: ToolContext) -> dict[str, Any]:
        with self._read_only() as session:
            ids = find_contacts(session, args.query)
            if len(ids) != 1:
                return _contact_matches(session, ids)
            loaded = load_card(session, ids[0], flags=phone_flags)
        if loaded is None:
            return {"matches": [], "note": "no contact matched"}
        return finish_card(loaded, remote=self._contact_sources(), limit=args.limit)

    def list_web_leads(self, args: WebLeadsInput, _: ToolContext) -> dict[str, Any]:
        with self._read_only() as session:
            rows = session.execute(text("""
                SELECT id, received_at, name, phone, deal_type, property_city, completed_projects_3y,
                       sms_consent, suppressed, ghl_status, ghl_last_error
                  FROM lending.web_leads
                 WHERE received_at >= now() - make_interval(days => :days)
                   AND (CAST(:status AS text) IS NULL OR ghl_status = :status)
                 ORDER BY received_at DESC LIMIT :limit
            """), {"days": args.since_days, "status": args.ghl_status, "limit": args.limit}).mappings().all()
        return {"web_leads": [{"lead_ref": f"web_lead:{r['id']}", "received_at": _iso(r["received_at"]),
                               "name": r["name"], "phone": _last4(r["phone"]), "deal_type": r["deal_type"],
                               "property_city": r["property_city"], "completed_projects_3y": r["completed_projects_3y"],
                               "sms_consent": r["sms_consent"], "suppressed": r["suppressed"],
                               "ghl_status": r["ghl_status"], "ghl_last_error": r["ghl_last_error"]} for r in rows]}

    def upcoming_bookings(self, args: BookingsInput, _: ToolContext) -> dict[str, Any]:
        with self._read_only() as session:
            bookings = session.execute(text("""
                SELECT booking_ref, max(first_name) AS first_name, max(booked_by) AS booked_by,
                       max(slot_start_utc) AS slot_start,
                       json_object_agg(kind, status) AS messages
                  FROM lending.booking_messages
                 WHERE slot_start_utc >= now() AND slot_start_utc < now() + make_interval(days => :days)
                 GROUP BY booking_ref ORDER BY slot_start LIMIT :limit
            """), {"days": args.days, "limit": MAX_ROWS}).mappings().all()
            tasks = session.execute(text("""
                SELECT booking_ref, assignee, due_date FROM lending.confirmation_tasks
                 WHERE completed_at IS NULL AND cancelled_at IS NULL ORDER BY due_date LIMIT :limit
            """), {"limit": MAX_ROWS}).mappings().all()
        return {"bookings": [{"booking_ref": b["booking_ref"], "first_name": b["first_name"], "booked_by": b["booked_by"],
                              "starts_at": _iso(b["slot_start"].astimezone(_TZ)), "messages": b["messages"]}
                             for b in bookings],
                "open_confirmation_tasks": [{"booking_ref": t["booking_ref"], "assignee": t["assignee"],
                                             "due_date": _iso(t["due_date"])} for t in tasks]}

    def lender_fit(self, args: LenderFitInput, _: ToolContext) -> dict[str, Any]:
        result = evaluate_lender_fit(args.borrower, args.loan)
        return {"internal_only": "Never quote rates, terms or approval to a borrower from this.",
                **result.model_dump(mode="json")}

    def instant_quote(self, args: InstantQuoteInput, _: ToolContext) -> dict[str, Any]:
        """The same quote the instant-quote endpoint gives, saved to the same audit table (caller "cora"), for Josh
        to read before anything reaches a borrower (team decision Q36)."""
        from config.settings import get_settings

        settings = get_settings()
        if not settings.lending_instant_quote_enabled:
            raise ToolInputError("instant quotes are switched off (LENDING_INSTANT_QUOTE_ENABLED)")
        request = QuoteRequest(
            state=args.state.upper(), zip_code=args.zip_code, borrower_type=args.borrower_type,
            guarantors=tuple(Guarantor(g.fico, g.completed_deals, g.exits) for g in args.guarantors),
            purpose=args.purpose, purchase_price=args.purchase_price, rehab=args.rehab, arv=args.arv,
            existing_debt=args.existing_debt)
        result = quote(request, new_construction_exit_rule=settings.lending_instant_quote_exit_rule_enabled)
        try:
            quote_id = (self._quote_store or SqlQuoteStore()).save(audit_record(request, result, QUOTE_CALLER, args.loan_file_id))
        except Exception as exc:  # class only: SQL errors embed bound parameters
            logger.error("[cora-tools] instant quote audit write failed (%s); quote withheld", type(exc).__name__)
            raise ToolInputError("the quote could not be saved, so it is not shown; try again") from None
        return {"internal_only": "For Josh first. Indicative, subject to underwriting: never send it to a borrower "
                                 "as a rate, term or approval.",
                "quote_id": quote_id, "status": result.status, "reason": result.reason,
                "loan_amount": result.loan_amount, "rehab_funding": result.rehab_funding,
                "purchase_advance": result.purchase_advance, "effective_ltc": result.effective_ltc,
                "cuts": [{"reason": c.reason, "pct": c.pct} for c in result.cuts],
                "fee_surcharge_pct": result.fee_surcharge_pct,
                "conditions": [{"code": c.code, "amount": c.amount} for c in result.conditions],
                "borrower_score": result.borrower_score, "unconfirmed": result.unconfirmed,
                "notes": list(result.notes), "disclaimer": result.disclaimer}

    def attempt_log(self, args: AttemptLogInput, context: ToolContext) -> dict[str, Any]:
        with self._read_only() as session:
            try:
                lead_calls = load_lead_calls(session, args.lead_id)
            except LeadNotFound:
                raise ToolInputError(f"no LendingFlow lead {args.lead_id}")
        log, messages_read = attempt_log_for(lead_calls, self._attempt_messages,
                                             self._attempt_recordings)
        result = summary(log, messages_read)
        result["csv_attached"] = self._attach_csv(log, context)
        result["attempt_rows"] = [attempt_row(attempt) for attempt in log.attempts[:MAX_ROWS]]
        return result

    def _attach_csv(self, log: AttemptLog, context: ToolContext) -> bool:
        if self._channels is None:
            return False
        try:
            self._channels.upload(context.channel, context.thread_ts, to_csv(log).encode("utf-8"),
                                  f"attempt-log-lead-{log.lead.lead_id}.csv",
                                  f"Attempt log, LendingFlow lead {log.lead.lead_id}")
        except Exception as exc:  # class only: Slack errors can echo request detail
            logger.warning("[cora-tools] attempt-log CSV upload failed lead=%s: %s", log.lead.lead_id,
                           type(exc).__name__)
            return False
        return True

    def query_lending_data(self, args: QueryInput, context: ToolContext) -> dict[str, Any]:
        statement = check_read_only_sql(args.sql)
        # R1 0.2: a non-admin's lookup runs as lending_caller, which Postgres keeps out of the document tables.
        db_role = None if role_for_slack_user(context.user_id) is Role.ADMIN else CALLER_DB_ROLE
        try:
            with self._read_only(db_role) as session:
                return self._run_query(session, statement)
        except CallerDbRoleUnavailable:
            raise ToolInputError("document access controls are not set up yet; ask an admin")
        except DBAPIError as exc:
            if pg_error_code(exc) == INSUFFICIENT_PRIVILEGE:
                raise ToolInputError("that table holds borrower documents; only an admin can see it")
            raise

    @staticmethod
    def _run_query(session: Session, statement: str) -> dict[str, Any]:
        # EXPLAIN plans without executing; the plan names every table the query would really read.
        plan = session.execute(text(f"EXPLAIN (VERBOSE, FORMAT JSON) {statement}")).scalar()
        outside = relations_outside_schema(json.loads(plan) if isinstance(plan, str) else plan)
        if outside:
            raise ToolInputError(f"only lending.* tables can be queried (the query reads {sorted(outside)})")
        result = session.execute(text(f"SELECT * FROM ({statement}) AS cora_query LIMIT {MAX_ROWS}"))
        columns = list(result.keys())
        hidden = {column: CONSENT_TEXT_HIDDEN for column in columns if column.lower() in CONSENT_TEXT_COLUMNS}
        hidden.update({column: STORAGE_HIDDEN for column in columns if column.lower() in STORAGE_COLUMNS})
        rows = [{column: hidden[column] if column in hidden and value is not None else _iso(value)
                 for column, value in zip(columns, row)} for row in result.all()]
        return {"columns": columns, "rows": rows, "row_count": len(rows), "row_cap": MAX_ROWS}

    # -- memory --------------------------------------------------------------------------

    def save_rule(self, args: SaveRuleInput, context: ToolContext) -> dict[str, Any]:
        try:
            rule, created = self._memory.save_rule(category=args.category, rule_text=args.rule_text,
                                                   source_thread_ts=context.thread_ts)
        except MemoryFull as error:
            raise ToolInputError(f"{error}; list_standing_rules shows them, deactivate_standing_rule removes one") from error
        return {"memory_id": rule.memory_id, "saved": created,
                "note": "saved; confirm it to the user" if created else "an identical active rule already exists"}

    def list_rules(self, _: NoInput, __: ToolContext) -> dict[str, Any]:
        return {"rules": [{"memory_id": r.memory_id, "category": r.category, "rule_text": r.rule_text}
                          for r in self._memory.active_rules()]}

    def deactivate_rule(self, args: DeactivateRuleInput, _: ToolContext) -> dict[str, Any]:
        if not self._memory.deactivate_rule(args.memory_id):
            raise ToolInputError("no active rule has that memory_id")
        return {"memory_id": args.memory_id, "deactivated": True}

    # -- inbox (Cora's digest items) -----------------------------------------------------

    def list_inbox(self, args: InboxListInput, _: ToolContext) -> dict[str, Any]:
        with self._inbox() as session:
            if args.item_id is not None:
                item = get_item(session, args.item_id)
                if item is None:
                    raise ToolInputError(f"there is no inbox item #{args.item_id}")
                return {"items": [_inbox_view(item)]}
            items = open_items(session, MAX_ROWS)
        return {"open_items": [_inbox_view(item) for item in items], "count": len(items)}

    def _open_item(self, session: Session, item_id: int) -> dict[str, Any]:
        item = get_item(session, item_id, for_update=True)
        if item is None:
            raise ToolInputError(f"there is no inbox item #{item_id}")
        if item["status"] not in OPEN_STATUSES:
            by = f" by <@{item['decided_by']}>" if item["decided_by"] else ""
            raise ToolInputError(f"#{item_id} is already {item['status']}{by}; nothing changed")
        return item

    def start_document_chase(self, args: StartChaseInput, context: ToolContext) -> dict[str, Any]:
        if not get_settings().lending_doc_chase_enabled:
            raise ToolInputError("the document chase is switched off (LENDING_DOC_CHASE_ENABLED)")
        lead = self._lead(args.lead_ref)
        first_name = (lead.name or "").split()[0] if (lead.name or "").strip() else None
        recipient = Recipient(first_name, lead.phone, lead.email, lead.ghl_contact_id)
        for attempt in (1, 2):  # a start racing another one for the same borrower gets the chase that won
            try:
                with self._inbox() as session:
                    started = start_chase(session, recipient, lead_ref=lead.ref,
                                          accepted_by=f"slack:{context.user_id}", quote_id=args.quote_id)
                break
            except IntegrityError:
                if attempt == 2:
                    raise
            except (PartnerLinkNotConfigured, ValueError) as error:
                raise ToolInputError(str(error)) from error
        note = ("a chase was already open for this borrower; it carries on" if started.reused else
                "the document request goes to #approvals as a card within a minute; confirm it to the user")
        return {"chase": started.chase_id, "reused": started.reused,
                "documents_requested": list(started.missing), "note": note}

    def document_chases(self, _: NoInput, __: ToolContext) -> dict[str, Any]:
        with self._read_only() as session:
            return {"open_chases": open_chase_summaries(session, datetime.now(timezone.utc))}

    def send_document_link(self, args: SendDocumentLinkInput, context: ToolContext) -> dict[str, Any]:
        """R1 0.2: an admin gets a private 15-minute link to a borrower's newest upload of one document. Several
        matching borrowers -> the list comes back and no link is made. The link never goes back to the model."""
        if role_for_slack_user(context.user_id) is not Role.ADMIN:
            raise ToolInputError("only an admin can open borrower documents")
        if self._channels is None:
            raise ToolInputError("I can't send a private link here")
        now = datetime.now(timezone.utc)
        with self._inbox() as session:
            found = find_document_borrowers(session, args.borrower)
            if found.too_many:
                raise ToolInputError("more than 10 borrowers match; ask for a last name or the last 4 phone digits")
            if not found.matches:
                raise ToolInputError(f"no borrower matching '{args.borrower}' has uploaded documents")
            if len(found.matches) > 1:
                return {"sent_privately": False,
                        "choose_one": [{"lead_ref": m.lead_ref, "borrower": m.display,
                                        "chase_started": m.chase_started.isoformat(),
                                        "has_this_document": args.item_code in m.uploaded_items}
                                       for m in found.matches],
                        "note": "several borrowers match: list them and ask the user which one, then call again "
                                "with that lead_ref; never pick one yourself"}
            match = found.matches[0]
            upload = latest_upload(session, match.lead_ref, args.item_code)
            if upload is None:
                raise ToolInputError(f"{match.display} has not uploaded {args.item_code}")
            upload_id, label, uploaded_at = upload
            try:
                link = issue_view_link(session, upload_id, f"{SLACK_ISSUER}{context.user_id}", now)
            except PartnerLinkNotConfigured:
                raise ToolInputError("document links are not set up (LENDING_PARTNER_LINK_BASE_URL)")
            except DocumentAccessDenied:
                raise ToolInputError("only an admin can open borrower documents")
            except DocumentQuarantined:
                raise ToolInputError("that document is quarantined (suspicious hidden content); an admin must "
                                     "release it before anyone can open it")
        message = (f"{match.display} – {label} (uploaded {uploaded_at:%b %d}). Opens for 15 minutes, only you can "
                   f"see this message: {link.url}")
        try:
            self._channels.post_private(context.channel, context.user_id,
                                        context.thread_ts if context.in_thread else None, message)
        except Exception as exc:  # class only: Slack errors can echo the request
            logger.warning("[cora-tools] private document link not posted (%s)", type(exc).__name__)
            raise ToolInputError("Slack refused the private message; nothing was shared")
        return {"sent_privately": True, "document": label, "borrower": match.display, "expires_in_minutes": 15,
                "note": "tell the user it was sent to them privately; never write a link yourself"}

    def dismiss_inbox(self, args: InboxDismissInput, context: ToolContext) -> dict[str, Any]:
        with self._inbox() as session:
            self._open_item(session, args.item_id)
            close_item(session, args.item_id, status="dismissed", decided_by=context.user_id, note=args.note)
        return {"item_id": args.item_id, "status": "dismissed", "note": "confirm it to the user in one line"}

    def route_inbox(self, args: InboxRouteInput, context: ToolContext) -> dict[str, Any]:
        channel = self._channel(args.channel)
        if channel.id == self._channels.own_channel_id:
            raise ToolInputError("that is my own channel, where the item already is; name a team channel")
        with self._inbox() as session:
            item = self._open_item(session, args.item_id)
            if item["channel_posted"] and channel.id == self._channels.key_id(item["target_channel"]):
                raise ToolInputError(f"#{args.item_id} is already in #{channel.name}; dismiss it if it is handled")
            close_item(session, args.item_id, status="routed", decided_by=context.user_id, note=args.note,
                       routed_channel=channel.name)
            try:  # inside the transaction: a refused post leaves the item open
                self._channels.post(channel, _routed_post(item, args.note, context.user_id))
            except Exception as error:
                raise ToolInputError(f"Slack refused the post ({type(error).__name__}); #{args.item_id} is still "
                                     "open") from error
        return {"item_id": args.item_id, "status": "routed", "channel": f"#{channel.name}",
                "note": "confirm it to the user in one line"}

    # -- channels (the ones Cora's bot is in) ---------------------------------------------

    def _channel(self, reference: str) -> SlackChannel:
        if self._channels is None:
            raise ToolInputError("Slack channels are not configured; nothing changed")
        try:
            channel = self._channels.resolve(reference)
        except ChannelUnavailable as error:
            raise ToolInputError(f"Slack did not return the channel list ({error}); try again shortly") from error
        if channel is None:
            raise ToolInputError(f"I am not in a channel called {reference!r}; list_channels shows the ones I "
                                 "am in, and someone has to invite me to any other")
        return channel

    def list_channels(self, _: NoInput, __: ToolContext) -> dict[str, Any]:
        if self._channels is None:
            raise ToolInputError("Slack channels are not configured")
        try:
            channels = self._channels.channels()
        except ChannelUnavailable as error:
            raise ToolInputError(f"Slack did not return the channel list ({error}); try again shortly") from error
        own = self._channels.own_channel_id
        return {"channels": [{"name": f"#{channel.name}", "purpose": channel.purpose or None,
                              "private": channel.is_private, "is_my_channel": channel.id == own}
                             for channel in channels]}

    def read_channel(self, args: ReadChannelInput, _: ToolContext) -> dict[str, Any]:
        channel = self._channel(args.channel)
        messages = self._channels.read(channel, hours=args.hours)
        return {"channel": f"#{channel.name}", "hours": args.hours, "message_count": len(messages),
                "message_cap": MAX_READ_MESSAGES, "thread_replies_included": False,
                "messages": [{**message, "ts": _slack_time(message["ts"])} for message in messages]}

    # -- drafts (gated) ------------------------------------------------------------------

    def _lead(self, lead_ref: str) -> _Lead:
        match = _LEAD_REF.match(lead_ref)
        if not match:
            raise ToolInputError("lead_ref must look like web_lead:12, lendingflow_lead:56 or contact:34")
        kind, lead_id = match.group(1), int(match.group(2))
        sql = _LEAD_SQL[kind]
        with self._read_only() as session:
            row = session.execute(text(sql), {"id": lead_id}).mappings().first()
            # A contact row has no name: take it from the lead record that holds the same phone.
            name = (row["name"] if row is not None and row["name"]
                    else names_by_phone(session, [row["phone"]]).get(row["phone"]) if row is not None and row["phone"]
                    else None)
        if row is None:
            raise ToolInputError(f"{lead_ref} does not exist; use find_lead first")
        return _Lead(lead_ref, name, normalize(row["phone"]) if row["phone"] else None,
                     (row["email"] or "").strip().lower() or None, row["ghl_contact_id"])

    def draft_sms(self, args: DraftSmsInput, _: ToolContext) -> EgressDraft:
        if problem := borrower_draft_problem({"body": args.body}):
            raise ToolInputError(problem)
        lead = self._lead(args.lead_ref)
        if not lead.phone:
            raise ToolInputError(f"{lead.ref} has no phone number on record")
        return EgressDraft(channel="ghl_sms", payload={"lead_ref": lead.ref, "to_phone": lead.phone, "body": args.body,
                                                       "template_version": CORA_SMS_TEMPLATE},
                           summary=f"Text to {_who(lead)} ({_last4(lead.phone)})",
                           recipient_phone=lead.phone, recipient_email=lead.email, contact_ref=lead.ref)

    def draft_email(self, args: DraftEmailInput, _: ToolContext) -> EgressDraft:
        if problem := borrower_draft_problem({"subject": args.subject, "body": args.body}):
            raise ToolInputError(problem)
        lead = self._lead(args.lead_ref)
        if not lead.email:
            raise ToolInputError(f"{lead.ref} has no email address on record")
        return EgressDraft(channel="ghl_email",
                           payload={"lead_ref": lead.ref, "to_email": lead.email, "to_phone": lead.phone,
                                    "subject": args.subject, "body": args.body,
                                    "template_version": CORA_EMAIL_TEMPLATE},
                           summary=f"Email to {_who(lead)} <{lead.email}>: {args.subject}",
                           recipient_phone=lead.phone, recipient_email=lead.email, contact_ref=lead.ref)

    def draft_pipeline_move(self, args: DraftPipelineMoveInput, _: ToolContext) -> EgressDraft:
        lead = self._lead_in_ghl(args.lead_ref)
        return _crm_draft(lead, "ghl_stage", {"stage": args.stage}, f"Move {_who(lead)} to '{args.stage}' in GoHighLevel")

    def _lead_in_ghl(self, lead_ref: str) -> _Lead:
        lead = self._lead(lead_ref)
        if not lead.ghl_contact_id:
            raise ToolInputError(f"{lead.ref} has not reached GoHighLevel yet, so there is no contact to update")
        return lead

    def draft_add_tag(self, args: DraftAddTagInput, _: ToolContext) -> EgressDraft:
        lead, tag = self._lead_in_ghl(args.lead_ref), args.tag.strip()
        return _crm_draft(lead, "ghl_tag", {"tag": tag}, f"Tag {_who(lead)} with '{tag}' in GoHighLevel")

    def draft_add_note(self, args: DraftAddNoteInput, _: ToolContext) -> EgressDraft:
        lead = self._lead_in_ghl(args.lead_ref)
        return _crm_draft(lead, "ghl_note", {"body": args.body.strip()}, f"Add a note to {_who(lead)} in GoHighLevel")

    def ledger_export_status(self, _: NoInput, __: ToolContext) -> dict[str, Any]:
        """The newest nightly ledger export in Drive (P1.2): its day and the row count of each file."""
        if self._ledger_manifest is None:
            return {"status": "not configured"}
        try:
            found = self._ledger_manifest()
        except Exception as exc:  # Drive errors can embed ids; the class is enough to diagnose
            logger.warning("[cora] ledger manifest read failed (%s)", type(exc).__name__)
            return {"status": "unreadable", "error": type(exc).__name__}
        return {"status": "found", **found} if found else {"status": "no export yet"}

    def tools(self) -> list[Tool]:
        read, write, egress = SafetyLevel.READ_ONLY, SafetyLevel.INTERNAL_WRITE, SafetyLevel.EXTERNAL_EGRESS
        return [
            Tool("get_pipeline_summary", "Calls, live conversations, gated, booked, showed and nurture counts for a "
                 "day, per caller, campaign and outbound number (the 7pm scoreboard numbers).", DayInput, read,
                 self.pipeline_summary),
            Tool("get_call_activity", "Calls on a day grouped by disposition, plus the most recent calls; optionally "
                 "for one caller.", CallActivityInput, read, self.call_activity),
            Tool("find_lead", "Look up a lead by name, phone or email. Returns lead_ref (needed for drafts), last "
                 "call, text consent, opt-out and do-not-contact status.", FindLeadInput, read, self.find_lead),
            Tool("get_contact_card", "One person's unified contact card: phones (last 4), emails, LLCs, which of GHL, "
                 "BatchDialer and Instantly know them, and every touch newest first with no duplicates (GHL: the last "
                 "ghl_history_days days). When more_not_shown is above 0, say how many touches were not shown and "
                 f"offer a higher limit (max {TIMELINE_MAX_LIMIT}). Look up by phone, email, name or lead_ref.", ContactCardInput, read, self.contact_card),
            Tool("list_web_leads", "Recent nextdeallending.com form leads and whether they reached GoHighLevel.",
                 WebLeadsInput, read, self.list_web_leads),
            Tool("list_upcoming_bookings", "Booked calls starting soon with their reminder status, and open "
                 "confirmation-call tasks.", BookingsInput, read, self.upcoming_bookings),
            Tool("check_lender_fit", "Run a borrower and loan through the five-lender rules matrix. Internal "
                 "analysis only: never present it to a borrower as a rate, term or approval.", LenderFitInput, read,
                 self.lender_fit),
            Tool("get_instant_quote", "Indicative instant quote for a deal (state, ZIP, borrower type, guarantor "
                 "FICOs and deal counts, purpose, price, rehab, ARV): loan amount, leverage cuts, conditions. "
                 "Saved for audit. For Josh first: never send it to a borrower as a rate, term or approval.",
                 InstantQuoteInput, write, self.instant_quote, approver_only=True),
            Tool("get_attempt_log", "Every outbound attempt (call, voicemail, text, email) on one LendingFlow lead "
                 "since it arrived, automated or by a person, whether the lead ever replied, and the replacement "
                 "rule result: refund evidence. Attaches the CSV to the thread.", AttemptLogInput, read,
                 self.attempt_log),
            Tool("query_lending_data", "Fallback for questions the other tools cannot answer: one read-only SQL "
                 "SELECT over lending.* tables.", QueryInput, read, self.query_lending_data),
            Tool("save_standing_rule", "Save a standing rule an approver stated, so it applies to every future "
                 "conversation.", SaveRuleInput, write, self.save_rule, approver_only=True),
            Tool("get_ledger_export_status", "The newest nightly ledger export the agents read from Drive (NDL "
                 "Ledger Exports): which day it covers and how many rows each CSV holds.", NoInput, read,
                 self.ledger_export_status),
            Tool("list_standing_rules", "List the standing rules currently in force.", NoInput, read, self.list_rules),
            Tool("deactivate_standing_rule", "Stop applying a standing rule (by memory_id from list_standing_rules).",
                 DeactivateRuleInput, write, self.deactivate_rule, approver_only=True),
            Tool("list_inbox_items", "Items from Cora's digest (lending alerts, numbered like #41): the open ones, "
                 "or one item by number with its status and who closed it.", InboxListInput, read, self.list_inbox),
            Tool("dismiss_inbox_item", "Close a digest item an approver says is handled or not needed. The "
                 "approver's request is the approval.", InboxDismissInput, write, self.dismiss_inbox,
                 approver_only=True),
            Tool("route_inbox_item", "Post a digest item to a team channel I am in (see list_channels) and close it. "
                 "The approver's request is the approval.", InboxRouteInput, write, self.route_inbox,
                 approver_only=True),
            Tool("start_document_chase", "When an approver says a borrower accepted the term sheet: open the document "
                 "chase (the lender's checklist, an upload link, reminders on day 2, 5 and 8, each held for "
                 "approval). The approver's request is the approval.", StartChaseInput, write,
                 self.start_document_chase, approver_only=True),
            Tool("get_document_chases", "Open document chases: what each borrower has uploaded, what is missing, "
                 "and which reminder went last and goes next.", NoInput, read, self.document_chases),
            Tool("send_document_link", "When an admin asks to see a borrower's uploaded document: sends them, "
                 "privately, a link that opens it for 15 minutes. If several borrowers match, it returns them so "
                 "you can ask which one. Never guess, never repeat or invent a link.", SendDocumentLinkInput, write,
                 self.send_document_link, approver_only=True),
            Tool("list_channels", "The Slack channels I am in, with their purpose. Someone has to invite me to a "
                 "channel before I can read or post there.", NoInput, read, self.list_channels),
            Tool("read_channel", f"Recent top-level messages in a channel I am in, bot alerts included, oldest "
                 f"first: at most {MAX_READ_MESSAGES} from the last {MAX_READ_HOURS} hours, no thread replies.",
                 ReadChannelInput, read, self.read_channel),
            Tool("draft_sms", "Draft a text message to a lead. It is held for approval; nothing is sent until an "
                 "approver clicks Approve.", DraftSmsInput, egress, self.draft_sms),
            Tool("draft_email", "Draft an email to a lead. Held for approval; nothing is sent until approved.",
                 DraftEmailInput, egress, self.draft_email),
            Tool("draft_pipeline_move", "Draft moving a website lead to another GoHighLevel pipeline stage. Held for "
                 "approval; nothing changes until approved.", DraftPipelineMoveInput, egress, self.draft_pipeline_move),
            Tool("draft_add_tag", "Draft adding one tag to a website lead's GoHighLevel contact (existing tags are "
                 "kept). Held for approval; nothing changes until approved.", DraftAddTagInput, egress,
                 self.draft_add_tag),
            Tool("draft_add_note", "Draft adding an internal note to a website lead's GoHighLevel contact. Held "
                 "for approval; nothing changes until approved.", DraftAddNoteInput, egress, self.draft_add_note),
        ]
