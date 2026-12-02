"""R1 1.3 morning list ("Today's list" in Cora's morning digest): reason codes, owners, tiers and limits.

Decisions: release1-task/1.3-GRILL-DECISIONS.md. The list's items are chosen in the fixed tier order below. With
LENDING_FEE_RANKING_ENABLED (G2c, default off) the chosen items below the pinned stuck/active deals are shown by
expected fee per Josh hour (config/lending_money_model.py), labelled as estimates while any input is one.
"""
from __future__ import annotations

from datetime import timedelta

CLOSING_BLOCKER = "CLOSING_BLOCKER"
ACTIVE_DEAL = "ACTIVE_DEAL"
BOOKED_TODAY = "BOOKED_TODAY"
CALLBACK = "CALLBACK"
NEW_WARM_LEAD = "NEW_WARM_LEAD"
COLD_TOP = "COLD_TOP"

# Tier per reason: lower ranks first. Booked calls and callbacks share tier 3.
TIER: dict[str, int] = {
    CLOSING_BLOCKER: 1, ACTIVE_DEAL: 2, BOOKED_TODAY: 3, CALLBACK: 3, NEW_WARM_LEAD: 4, COLD_TOP: 5,
}
REASON_LABELS: dict[str, str] = {
    CLOSING_BLOCKER: "Stuck deal", ACTIVE_DEAL: "Active deal", BOOKED_TODAY: "Booked today", CALLBACK: "Callback",
    NEW_WARM_LEAD: "New lead", COLD_TOP: "Top of queue",
}

JOSH = "josh"
DAVID = "david"
# Owner per reason (D6). A callback's owner is the caller who logged it (callback_owner below).
OWNER: dict[str, str] = {
    CLOSING_BLOCKER: JOSH, ACTIVE_DEAL: JOSH, BOOKED_TODAY: JOSH, CALLBACK: DAVID, NEW_WARM_LEAD: DAVID,
    COLD_TOP: DAVID,
}
# Caller names (lower-cased prefix) whose callbacks belong to Josh; everyone else's go to David.
JOSH_CALLER_PREFIXES: tuple[str, ...] = ("josh",)

# Calling-queue fill must carry a Mobile line type to be listed (D5).
MOBILE_REQUIRED = frozenset({COLD_TOP})
# Warm leads are left out only when their number is KNOWN not to be a mobile. Most LendingFlow numbers have no line
# type (no Tracerfy scrub), so unknown stays listed, flagged; 0.11's send gate still checks before any text.
KNOWN_NON_MOBILE_DROPPED = frozenset({NEW_WARM_LEAD})
MOBILE_LINE_TYPE = "mobile"  # lending.contacts.line_type, compared lower-cased (Tracerfy writes "Mobile")
# Line types a morning draft may go to by SMS (the 0.11 send gate's SMS_LINE_TYPES_ALLOWED); any other known type
# (landline) gets the email draft. R1 1.3 G4: a draftable list lead with no cached type is looked up when the list is
# built (compliance.line_type_for_list: same cache and daily Telnyx cap as the send gate).
SMS_LINE_TYPES = frozenset({"mobile", "voip"})

# Reasons that can get a morning draft (D8): consented warm leads and callbacks only.
DRAFTABLE = frozenset({NEW_WARM_LEAD, CALLBACK})

CALLBACK_WINDOW = timedelta(days=7)        # D17
DRAFT_MIN_LEAD_AGE = timedelta(hours=24)   # D16: speed-to-lead owns the first 24 hours
NO_TOUCH_WINDOW = timedelta(days=3)        # D16: no outbound text/email from us in this window
DRAFT_TTL = timedelta(hours=12)            # approval card expiry
DRAFT_REQUESTED_BY = "morning_list"

# Active loan stages, latest first (D2 tier 2). FUNDED / PAID are done; a closed file is never active.
ACTIVE_STAGES_LATEST_FIRST: tuple[str, ...] = (
    "CLOSING", "TERM_SHEET_ISSUED", "ACCEPTED", "SUBMITTED", "FIT", "INTAKE",
)

BRIEF_MAX_CHARS = 160

# G2c fee ranking: these stay on top in tier order; the rest are shown by expected fee per Josh hour.
FEE_PINNED = frozenset({CLOSING_BLOCKER, ACTIVE_DEAL})
FEE_RANKED_ESTIMATED = "Ranked by estimated fee (estimates, waiting on client confirmation)"
FEE_RANKED_MEASURED = "Ranked by expected fee per Josh hour"

# Template fallback when the LLM draft fails or quotes a number (D18). No rates, points, fees or amounts.
FALLBACK_SMS = ("Hi {first_name}, this is Josh with Next Deal Lending. Following up on your loan request: "
                "do you have a few minutes today to talk through your deal? Reply STOP to opt out.")
FALLBACK_EMAIL_SUBJECT = "Your loan request with Next Deal Lending"
FALLBACK_EMAIL_BODY = ("Hi {first_name},\n\nThis is Josh with Next Deal Lending. I wanted to follow up on your loan "
                       "request. Do you have a few minutes today to talk through your deal?\n\nJosh")
TEMPLATE_VERSION = "morning_list_v1"
