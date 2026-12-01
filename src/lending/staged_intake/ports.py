"""The staged intake's outside world, each behind a small interface with a fake for tests.

- ``LeadWriter``: hands a finished Stage 1 (and later Stage 2 details) to the existing website-lead path.
- ``SunbizLookup`` / ``ParcelLookup`` / ``ContractReader``: the three background lookups the sweep runs.
- ``ResumeNotifier``: sends the borrower their save-and-resume link.

Live sides live in their own modules (``lead_writer``, ``sunbiz_lookup``, ``parcel_lookup``, ``contract_reader``,
``notify``) so importing this module never pulls in Playwright, ATTOM or Anthropic.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Optional, Protocol

from sqlalchemy.orm import Session

from src.lending.web_leads import WebLeadInput


class LookupFailed(RuntimeError):
    """A lookup could not finish (timeout, refused, unreadable answer). The sweep retries it. The message is short and
    holds no personal data."""


# --------------------------------------------------------------------------- the lead

@dataclass(frozen=True)
class LeadOutcome:
    lead_id: int
    created: bool  # False: a repeat inside the web-lead dedup window, merged into the stored lead
    deliver: bool  # True: the lead (new, or with details added) must be delivered to GoHighLevel
    will_contact: bool
    night_conversation: bool  # the after-hours responder opened a conversation: send its first question now


class LeadWriter(Protocol):
    def create(self, db: Session, data: WebLeadInput, now: datetime) -> LeadOutcome: ...

    def merge(self, db: Session, lead_id: int, data: WebLeadInput) -> bool:
        """Fill details the stored lead lacks; True when something was added (deliver again)."""
        ...

    def lead_property(self, db: Session, lead_id: int) -> Optional[str]:
        """The property address stored on the lead (None when it has none)."""
        ...


class FakeLeadWriter:
    def __init__(self, *, start_id: int = 100, duplicate: bool = False) -> None:
        self.created: list[WebLeadInput] = []
        self.merged: list[tuple[int, WebLeadInput]] = []
        self.addresses: dict[int, Optional[str]] = {}  # lead id -> stored property (a website lead may be set first)
        self._next, self._duplicate = start_id, duplicate

    def create(self, db: Session, data: WebLeadInput, now: datetime) -> LeadOutcome:
        self.created.append(data)
        if self._duplicate and len(self.created) > 1:
            return LeadOutcome(self._next, created=False, deliver=False, will_contact=False, night_conversation=False)
        self._next += 1
        self.addresses.setdefault(self._next, data.property_address)
        return LeadOutcome(self._next, created=True, deliver=data.occupancy != "owner_occupied",
                           will_contact=data.sms_consent or data.call_consent, night_conversation=False)

    def merge(self, db: Session, lead_id: int, data: WebLeadInput) -> bool:
        self.merged.append((lead_id, data))
        return True

    def lead_property(self, db: Session, lead_id: int) -> Optional[str]:
        return self.addresses.get(lead_id)


# --------------------------------------------------------------------------- lookups

@dataclass(frozen=True)
class SunbizResult:
    standing: str  # ACTIVE | INACTIVE | NOT_FOUND
    raw_status: Optional[str] = None  # the portal's status line, e.g. "Active", "Inactive / Admin Dissolution ..."
    name: Optional[str] = None
    doc_number: Optional[str] = None
    filing_date: Optional[str] = None  # ISO date
    officers: list[dict[str, Any]] = field(default_factory=list)  # name / title only

    def to_json(self) -> dict[str, Any]:
        return {"standing": self.standing, "raw_status": self.raw_status, "name": self.name,
                "doc_number": self.doc_number, "filing_date": self.filing_date, "officers": self.officers}

    @classmethod
    def from_json(cls, data: dict[str, Any]) -> "SunbizResult":
        return cls(standing=data["standing"], raw_status=data.get("raw_status"), name=data.get("name"),
                   doc_number=data.get("doc_number"), filing_date=data.get("filing_date"),
                   officers=list(data.get("officers") or []))


class SunbizLookup(Protocol):
    def lookup(self, llc_name: str) -> SunbizResult:
        """Exact-name search. NOT_FOUND is an answer, not a failure; raise ``LookupFailed`` to be retried."""
        ...


@dataclass(frozen=True)
class ParcelFacts:
    year_built: Optional[int] = None
    tax_amount: Optional[float] = None
    tax_year: Optional[int] = None
    zoning: Optional[str] = None
    found: bool = True

    def to_json(self) -> dict[str, Any]:
        return {"year_built": self.year_built, "tax_amount": self.tax_amount, "tax_year": self.tax_year,
                "zoning": self.zoning, "found": self.found}

    @classmethod
    def from_json(cls, data: dict[str, Any]) -> "ParcelFacts":
        return cls(year_built=data.get("year_built"), tax_amount=data.get("tax_amount"),
                   tax_year=data.get("tax_year"), zoning=data.get("zoning"), found=bool(data.get("found", True)))


class ParcelLookup(Protocol):
    def lookup(self, address: str) -> ParcelFacts:
        """``found=False`` when the provider has no such address; raise ``LookupFailed`` to be retried."""
        ...


@dataclass(frozen=True)
class FieldReading:
    value: Any
    confidence: float


@dataclass(frozen=True)
class ContractReading:
    fields: dict[str, FieldReading]  # property_address / purchase_price / earnest_money

    def to_json(self) -> dict[str, Any]:
        return {key: {"value": reading.value, "confidence": reading.confidence} for key, reading in self.fields.items()}

    @classmethod
    def from_json(cls, data: dict[str, Any]) -> "ContractReading":
        return cls({key: FieldReading(item.get("value"), float(item.get("confidence") or 0))
                    for key, item in (data or {}).items() if isinstance(item, dict)})


class ContractReader(Protocol):
    def read(self, stored_path: str, content_type: str) -> ContractReading: ...


class DealNotePoster(Protocol):
    """Adds one note to a GoHighLevel contact; raises ``LookupFailed`` (retried) when GHL refuses or is down."""

    def post(self, contact_id: str, body: str) -> None: ...


class FakeSunbiz:
    def __init__(self, results: Optional[dict[str, SunbizResult]] = None, error: Optional[Exception] = None) -> None:
        self.results, self.error, self.calls = results or {}, error, []

    def lookup(self, llc_name: str) -> SunbizResult:
        self.calls.append(llc_name)
        if self.error is not None:
            raise self.error
        return self.results.get(llc_name, SunbizResult(standing="NOT_FOUND"))


class FakeParcel:
    def __init__(self, facts: Optional[ParcelFacts] = None, error: Optional[Exception] = None) -> None:
        self.facts, self.error, self.calls = facts or ParcelFacts(found=False), error, []

    def lookup(self, address: str) -> ParcelFacts:
        self.calls.append(address)
        if self.error is not None:
            raise self.error
        return self.facts


class FakeContractReader:
    def __init__(self, reading: Optional[ContractReading] = None, error: Optional[Exception] = None) -> None:
        self.reading, self.error, self.calls = reading or ContractReading({}), error, []

    def read(self, stored_path: str, content_type: str) -> ContractReading:
        self.calls.append(stored_path)
        if self.error is not None:
            raise self.error
        return self.reading


class FakeDealNote:
    def __init__(self, error: Optional[Exception] = None) -> None:
        self.error, self.posted = error, []

    def post(self, contact_id: str, body: str) -> None:
        if self.error is not None:
            raise self.error
        self.posted.append((contact_id, body))


# --------------------------------------------------------------------------- resume link

class ResumeNotifier(Protocol):
    def send(self, *, application_id: int, link: str, email: Optional[str], phone: Optional[str],
             first_name: Optional[str]) -> None:
        """Best effort, never raises: email when given, else a text only when the number has text consent."""
        ...


class FakeNotifier:
    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []

    def send(self, *, application_id: int, link: str, email: Optional[str], phone: Optional[str],
             first_name: Optional[str]) -> None:
        self.sent.append({"application_id": application_id, "link": link, "email": email, "phone": phone,
                          "first_name": first_name})
