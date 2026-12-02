"""R1 0.5 / 0.3 (gap grill G1, G4-G6): LendingFlow leads that are in GHL but not in ``lending.lendingflow_leads``.

LendingFlow creates each lead in the NDL GHL sub-account; a GHL intake workflow forwards it to our receiver (client
answer Q17). When that forward fails, GHL is the record. This module reads the LendingFlow contacts GHL added in a
window (the intake workflow's trigger tag, ``LENDING_RECONCILE_LF_GHL_TAG``), finds the ones we do not have (by GHL
contact id, then phone), and rebuilds the intake body from the contact. Used by the 2 AM reconcile (heal) and the
watchdog (alert). Logs and errors carry ids and error classes only.
"""
from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Iterable, Mapping, Optional, Sequence

import requests
from sqlalchemy import bindparam, text

from config.lending_lendingflow import RECONCILE_KEY, RECONCILE_SEARCH_MAX_PAGES, RECONCILE_SEARCH_PAGE_SIZE
from src.lending.ghl_account import GhlAccount, ghl_headers
from src.services import ghl_webhook
from src.services.phone_utils import normalize

logger = logging.getLogger(__name__)

Request = Callable[..., Any]
_TIMEOUT = 30

# Intake body key -> GHL contact field. The body keys are the ones ``parse_lendingflow`` reads.
STANDARD_FIELDS: tuple[tuple[str, str], ...] = (
    ("phone", "phone"), ("email", "email"), ("first_name", "firstName"), ("last_name", "lastName"),
    ("property_address", "address1"), ("property_city", "city"), ("property_state", "state"),
    ("property_zip", "postalCode"),
)


class GapReadError(RuntimeError):
    """GHL could not be read. The message is safe for logs and Slack (HTTP status or error class)."""


@dataclass(frozen=True)
class GhlLead:
    contact_id: str
    phone: Optional[str]
    added_at: Optional[datetime]
    contact: Mapping[str, Any] = field(repr=False)


def parse_time(value: Any) -> Optional[datetime]:
    try:
        moment = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return moment if moment.tzinfo else moment.replace(tzinfo=timezone.utc)  # GHL times are UTC


def _single_attempt(method: str, url: str, **kwargs: Any) -> requests.Response:
    return requests.request(method, url, timeout=_TIMEOUT, **kwargs)


class GhlLendingFlowReader:
    """LendingFlow contacts GHL added since a moment: contact search, tag contains ``tag``, dateAdded >= since."""

    def __init__(self, account: GhlAccount, tag: str, *, request: Optional[Request] = None) -> None:
        self._account, self._tag, self._request = account, tag, request or _single_attempt

    def _search(self, body: dict[str, Any]) -> list[dict[str, Any]]:
        try:
            response = self._request("POST", f"{ghl_webhook._GHL_BASE}/contacts/search",
                                     headers=ghl_headers(self._account.api_key), json=body)
        except Exception as exc:  # class only: the message can carry request detail
            raise GapReadError(f"GHL contact search request error ({type(exc).__name__})") from None
        if response.status_code >= 400:
            raise GapReadError(f"GHL contact search failed: HTTP {response.status_code}")
        try:
            return list((response.json() or {}).get("contacts") or [])
        except ValueError:
            raise GapReadError("GHL contact search returned no JSON") from None

    def contacts_since(self, since: datetime) -> list[GhlLead]:
        gte = since.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        found: list[GhlLead] = []
        for page in range(1, RECONCILE_SEARCH_MAX_PAGES + 1):
            batch = self._search({
                "locationId": self._account.location_id, "page": page, "pageLimit": RECONCILE_SEARCH_PAGE_SIZE,
                "filters": [{"field": "tags", "operator": "contains", "value": self._tag},
                            {"field": "dateAdded", "operator": "range", "value": {"gte": gte}}],
                "sort": [{"field": "dateAdded", "direction": "asc"}],
            })
            found.extend(GhlLead(str(c["id"]), normalize(c.get("phone") or ""), parse_time(c.get("dateAdded")), c)
                         for c in batch if c.get("id"))
            if len(batch) < RECONCILE_SEARCH_PAGE_SIZE:
                return found
        logger.warning("[lendingflow-gap] over %d LendingFlow contacts in the window; the rest were not read",
                       RECONCILE_SEARCH_MAX_PAGES * RECONCILE_SEARCH_PAGE_SIZE)
        return found


_KNOWN = text("""
    SELECT ghl_contact_id, phone FROM lending.lendingflow_leads
     WHERE ghl_contact_id IN :ids OR phone IN :phones
""").bindparams(bindparam("ids", expanding=True), bindparam("phones", expanding=True))


def known_keys(db, leads: Sequence[GhlLead]) -> tuple[set[str], set[str]]:
    """(GHL contact ids, phones) we already hold for these contacts."""
    ids = [lead.contact_id for lead in leads] or [""]
    phones = [lead.phone for lead in leads if lead.phone] or [""]
    rows = db.execute(_KNOWN, {"ids": ids, "phones": phones}).all()
    return {r[0] for r in rows if r[0]}, {r[1] for r in rows if r[1]}  # phones are stored normalized


def missing(leads: Iterable[GhlLead], known_ids: set[str], known_phones: set[str]) -> list[GhlLead]:
    """Contacts with no lead by GHL contact id or by phone (a phone match is a resend, never a new lead). A contact
    without a usable US phone is left out: intake refuses it, so it would fail (or alert) on every run."""
    return [lead for lead in leads
            if lead.phone and lead.contact_id not in known_ids and lead.phone not in known_phones]


def field_map(raw: Optional[str]) -> dict[str, str]:
    """``LENDING_RECONCILE_LF_FIELD_MAP``: JSON {intake body key: GHL custom field id}. Bad JSON -> {} + warning."""
    if not raw or not raw.strip():
        return {}
    try:
        data = json.loads(raw)
    except ValueError:
        logger.warning("[lendingflow-gap] LENDING_RECONCILE_LF_FIELD_MAP is not JSON; standard fields only")
        return {}
    if not isinstance(data, dict):
        logger.warning("[lendingflow-gap] LENDING_RECONCILE_LF_FIELD_MAP is not an object; standard fields only")
        return {}
    return {str(k): str(v) for k, v in data.items() if k and v}


def intake_body(lead: GhlLead, custom_fields: Mapping[str, str]) -> dict[str, Any]:
    """The body the GHL intake workflow would have sent, rebuilt from the GHL contact, plus the reconcile block
    (``RECONCILE_KEY``: the GHL arrival time and contact id) that ``save_lead`` reads as the lead's arrival."""
    contact = lead.contact
    body: dict[str, Any] = {key: contact.get(ghl_key) for key, ghl_key in STANDARD_FIELDS
                            if contact.get(ghl_key) not in (None, "")}
    values = {str(cf.get("id")): cf.get("value") for cf in contact.get("customFields") or ()
              if isinstance(cf, dict) and cf.get("id")}
    for key, cf_id in custom_fields.items():
        if values.get(cf_id) not in (None, ""):
            body[key] = values[cf_id]
    body[RECONCILE_KEY] = {"ghl_contact_id": lead.contact_id,
                           "received_at": lead.added_at.isoformat() if lead.added_at else None}
    return body


def reconcile_received_at(raw: Mapping[str, Any]) -> Optional[datetime]:
    """The arrival time a reconcile body carries, or None for a normal delivery."""
    block = raw.get(RECONCILE_KEY)
    return parse_time(block.get("received_at")) if isinstance(block, dict) else None
