"""R1 1.8 staged intake: the borrower's two-stage application (src/lending/staged_intake/).

Josh changes the question lists here, not in templates (CTO, 30 Nov: rules live in config). The four consent boxes
and the occupancy question are fixed in code and cannot be removed from Stage 1 by editing this file. Defaults follow
client questions 27 and 30 until the client confirms them.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional

from src.lending.contracts import LoanType


@dataclass(frozen=True)
class Field:
    key: str
    label: str
    kind: str  # text | email | tel | money | int | select | textarea
    required: bool = False
    options: tuple[tuple[str, str], ...] = field(default_factory=tuple)  # (value, label) for kind=select
    hint: Optional[str] = None
    refi_kind: Optional[str] = None  # shown only for this refinance kind (the page hides it for the other)


# Purposes the borrower picks; a refinance picks its kind in Stage 2 (decision D6: no new loan type).
PURPOSE_FLIP, PURPOSE_GROUND_UP, PURPOSE_REFI, PURPOSE_OTHER = "flip", "ground_up", "refi", "other"
PURPOSES: dict[str, str] = {
    PURPOSE_FLIP: "Fix and flip",
    PURPOSE_GROUND_UP: "Ground-up construction",
    PURPOSE_REFI: "Refinance",
    PURPOSE_OTHER: "Something else",
}
REFI_RENTAL, REFI_IN_PROGRESS = "rental", "in_progress"
REFI_KINDS: dict[str, str] = {
    REFI_RENTAL: "A finished rental property",
    REFI_IN_PROGRESS: "A flip or build still in progress",
}
# Purpose (+ refinance kind) -> lender-box loan type. "other" is stored and not scored, as on the Partner Door.
LOAN_TYPE_BY_PURPOSE: dict[str, Optional[LoanType]] = {
    PURPOSE_FLIP: LoanType.FIX_AND_FLIP,
    PURPOSE_GROUND_UP: LoanType.GROUND_UP_CONSTRUCTION,
    PURPOSE_OTHER: None,
}
LOAN_TYPE_BY_REFI_KIND: dict[str, LoanType] = {
    REFI_RENTAL: LoanType.DSCR_RENTAL,
    REFI_IN_PROGRESS: LoanType.BRIDGE,
}

CREDIT_BANDS = (("Below 640", "Below 640"), ("640-679", "640-679"), ("680-719", "680-719"),
                ("720-759", "720-759"), ("760+", "760+"))
_EXIT_PLANS = (("sell", "Sell it"), ("refinance", "Refinance and hold"), ("not_sure", "Not sure yet"))
_STATUS = (("done", "Done"), ("in_progress", "In progress"), ("not_started", "Not started"))
_LAND = (("own", "I own the land"), ("buying", "I'm buying the land"))

# Stage 1: under two minutes on a phone. Required: name, mobile, address, purpose. Order = page order.
STAGE1_FIELDS: tuple[Field, ...] = (
    Field("name", "Full name", "text", required=True),
    Field("phone", "Mobile number", "tel", required=True),
    Field("email", "Email (optional)", "email"),
    Field("property_address", "Property address", "text", required=True, hint="Street, city, state, ZIP"),
    Field("purpose", "What is the loan for?", "select", required=True, options=tuple(PURPOSES.items())),
    Field("llc_name", "Your LLC's name (optional)", "text", hint="We check its Florida standing for you."),
)
_MONEY_LOAN = Field("loan_amount", "Loan amount you need", "money")
_CREDIT = Field("credit_band", "Credit range", "select", options=CREDIT_BANDS)
_PROJECTS = Field("completed_projects", "Projects completed in the last 3 years", "int")

STAGE2_FIELDS_BY_PURPOSE: dict[str, tuple[Field, ...]] = {
    PURPOSE_FLIP: (
        Field("purchase_price", "Purchase price", "money"),
        Field("earnest_money", "Earnest money deposit", "money"),
        Field("rehab_budget", "Rehab budget", "money"),
        Field("arv", "After-repair value (ARV)", "money"),
        _MONEY_LOAN,
        Field("exit_plan", "Exit plan", "select", options=_EXIT_PLANS),
        _PROJECTS,
        _CREDIT,
    ),
    PURPOSE_GROUND_UP: (
        Field("land_status", "The land", "select", options=_LAND),
        Field("purchase_price", "Land price (if buying)", "money"),
        Field("earnest_money", "Earnest money deposit", "money"),
        Field("build_budget", "Build budget", "money"),
        Field("arv", "Completed value", "money"),
        Field("plans_status", "Plans", "select", options=_STATUS),
        Field("permits_status", "Permits", "select", options=_STATUS),
        _MONEY_LOAN,
        _PROJECTS,
        _CREDIT,
    ),
    PURPOSE_REFI: (
        Field("refi_kind", "What are you refinancing?", "select", required=True, options=tuple(REFI_KINDS.items())),
        Field("payoff_amount", "Current loan payoff", "money"),
        Field("current_value", "Current value", "money"),
        Field("monthly_rent", "Monthly rent", "money", refi_kind=REFI_RENTAL),
        Field("remaining_budget", "Budget left to finish", "money", refi_kind=REFI_IN_PROGRESS),
        _MONEY_LOAN,
        _CREDIT,
    ),
    PURPOSE_OTHER: (
        _MONEY_LOAN,
        _CREDIT,
        Field("notes", "Tell us about the deal", "textarea"),
    ),
}

# Fields a contract reading may suggest (D9). Address is Stage 1; price and earnest money are Stage 2.
CONTRACT_FIELDS = ("property_address", "purchase_price", "earnest_money")
CONTRACT_MIN_CONFIDENCE = 0.5  # below this a reading is not shown at all

# Tokens (D10, D5). Only the SHA-256 of a token is stored.
TOKEN_BYTES = 24
RESUME_TOKEN_DAYS = 14
SESSION_TOKEN_HOURS = 6  # the hidden token that carries a borrower from Stage 1 (or a verified resume) to Stage 2
BUYER_LINK_DAYS = 14
RESUME_MAX_WRONG_TRIES = 3

# Uploads (D11): one purchase contract per application. No HEIC: the reader cannot open it, and iPhones send a JPEG
# when the page does not accept HEIC.
MAX_CONTRACT_BYTES = 15 * 1024 * 1024
# Shown under the Stage 1 consent boxes, as on the website form (carriers check the opt-in page links them).
PRIVACY_URL = "https://nextdeallending.com/privacy/"
TERMS_URL = "https://nextdeallending.com/terms/"
CONTRACT_TYPES = {
    ".pdf": {"application/pdf"},
    ".jpg": {"image/jpeg"},
    ".jpeg": {"image/jpeg"},
    ".png": {"image/png"},
}

# Public form abuse limits (Partner Door values).
RATE_LIMIT_SCOPE = "lending_staged_intake"
RATE_LIMIT_PER_WINDOW = 20
RATE_LIMIT_WINDOW_SECONDS = 3600

# Background lookups (D4, D7-D9): sweep retry schedule and daily spend caps.
LOOKUP_SUNBIZ, LOOKUP_PARCEL, LOOKUP_CONTRACT = "sunbiz", "parcel", "contract"
# Not a lookup but the same queue: the completed application's deal details posted as one note on the GHL contact.
LOOKUP_GHL_NOTE = "ghl_note"
LOOKUP_KINDS = (LOOKUP_SUNBIZ, LOOKUP_PARCEL, LOOKUP_CONTRACT, LOOKUP_GHL_NOTE)
GHL_NOTE_WAIT_MINUTES = 5  # the lead is not in GHL yet: check again after this, without using an attempt
GHL_NOTE_GIVE_UP_HOURS = 72  # = the web-lead delivery's GHL_GIVE_UP_AFTER_HOURS
LOOKUP_STATUSES = ("pending", "running", "ready", "failed", "skipped")
LOOKUP_MAX_ATTEMPTS = 3
LOOKUP_BACKOFF_MINUTES = (1, 5, 15)
LOOKUP_STALE_MINUTES = 10
SWEEP_BATCH_SIZE = 20
DAILY_CAP = {LOOKUP_PARCEL: 100, LOOKUP_CONTRACT: 100}  # live calls per UTC day; the Sunbiz search is free
SUNBIZ_CACHE_DAYS = 30
# FA's own Sunbiz scrapes (public.sunbiz_snapshots) answer a lookup when this recent; older ones go to the live search
SUNBIZ_SNAPSHOT_MAX_DAYS = 180
PARCEL_CACHE_DAYS = 90

LOOKUP_PENDING, LOOKUP_RUNNING, LOOKUP_READY, LOOKUP_FAILED, LOOKUP_SKIPPED = LOOKUP_STATUSES
PAID_KINDS = (LOOKUP_PARCEL, LOOKUP_CONTRACT)

# Sunbiz standing shown on the application (normalized from the portal's "Status" line).
STANDING_ACTIVE, STANDING_INACTIVE, STANDING_NOT_FOUND = "ACTIVE", "INACTIVE", "NOT_FOUND"

APPLICATION_STAGES = ("draft", "stage1", "stage2", "excluded")  # excluded: owner-occupied, stopped after Stage 1
TOKEN_PURPOSES = ("resume", "session", "buyer")
