"""T-11 LendingFlow intake: rule values."""
from __future__ import annotations

LEAD_SOURCE = "lendingflow"
MAX_BODY_BYTES = 256 * 1024

GHL_TAG_LENDINGFLOW = "lendingflow"
# Added only for a lead with a consent certificate, in a call of its own after the other tags: it starts the GHL intro-SMS
# workflow (docs/lending/intro-sms.md). The consent decision is made here, never inside GHL.
GHL_TAG_INTRO_READY = "lendingflow-intro-ready"
GHL_SOURCE = "LendingFlow"
# A lead that arrives without a LendingFlow lead id is stored, not rejected (client, Oct 2026): its vendor id is this
# prefix + the phone/email dedupe hash. GHL gets no extra tag for it: LendingFlow must send the id itself.
MISSING_LEAD_ID_PREFIX = "missing:"
# The GHL intake workflow fills its fixed body template with this text for every field LendingFlow did not send;
# any field holding it (any case, surrounding spaces ignored) is read as missing.
NULL_TEXT_VALUES = frozenset({"null", "undefined"})

# R1 0.5 gap fix: a body rebuilt from a GHL contact by the reconcile carries this block (GHL contact id + its GHL
# dateAdded); save_lead takes that time as the arrival, so the 24 h intro hold and alarm rules see the real age.
RECONCILE_KEY = "_reconcile"
RECONCILE_SEARCH_PAGE_SIZE = 100
RECONCILE_SEARCH_MAX_PAGES = 20


def is_missing_lead_id(vendor_lead_id: str) -> bool:
    """True for a lead stored without a LendingFlow lead id (its vendor id was made up from phone + email)."""
    return vendor_lead_id.startswith(MISSING_LEAD_ID_PREFIX)

# The intro text greets the borrower with this contact custom field (LENDING_GHL_CF_INTRO_NAME), never with GHL's own
# first-name merge field, which has no fallback: the field holds the lead's first name, or this word when it has none.
INTRO_NAME_FALLBACK = "there"
# A lead held back for the send window is released only while it is still this fresh, so a lead never gets an intro
# text more than a day late. Must outlast the longest stretch the window can stay closed: with the strictest-zone rule
# a Hawaii phone on an Eastern property is open only 14:00-20:00 ET, i.e. closed 18 h
# (tests/lending/test_text_window.py checks every supported zone combination against this value).
INTRO_SMS_HOLD_MAX_HOURS = 24

# Same schedule shape as config.lending_web: minutes to wait after the Nth failure (last value repeats).
GHL_RETRY_BACKOFF_MINUTES = (1, 2, 5, 15, 60)
GHL_GIVE_UP_AFTER_HOURS = 72
GHL_ALERT_AFTER_MINUTES = 15
GHL_CONFIG_ERROR_STATUS_CODES = (401, 403)
SWEEP_BATCH_SIZE = 50
# A synced lead whose follow-ups are still not done after this long was lost to a crash or a failed
# hand-off, not to the background task that is still running; the sweep redoes them.
FOLLOWUP_RECOVERY_AFTER_MINUTES = 5

# --- LendingFlow -> BatchDialer (src/lending/lendingflow_dialer.py) -------------------------------------------------
DIALER_POOL = "lendingflow"  # config.lending_dialer.POOL_CAMPAIGN_TAGS key -> BatchDialer campaign "LendingFlow"
DIALER_REF_PREFIX = "lendingflow:"  # dialer_load_records.source_record_ref = prefix + lead_uuid
# A lead still not loaded this long after arriving is no longer worth an auto-dial (the 14-day follow-up window).
DIALER_MAX_LEAD_AGE_DAYS = 14
# Wait before retrying a lead the loader turned away for a temporary reason (calling hours, cap, scrub, halt).
DIALER_RETRY_MINUTES = 15
# Unexpected push failures (HTTP errors) before a lead stops retrying and is left as 'failed' for a person.
DIALER_MAX_FAILURES = 5
DIALER_BATCH_SIZE = 25
# One dialer step at a time (transaction advisory lock held for the whole run, next to the other lending lock keys).
DIALER_LOCK_KEY = 7_302_020_810
# Website leads use the same dialer step (LeadSource WEBSITE): their own campaign "Website", only leads who ticked the
# call-consent box, and the Tracerfy DNC scrub (unlike LendingFlow).
WEB_DIALER_POOL = "website"
WEB_DIALER_REF_PREFIX = "web:"
# The website loader shares DIALER_LOCK_KEY with LendingFlow (one inbound loader at a time, never one phone twice). A
# run waits this long for the other source's run before giving up for the cycle (well inside the 5-minute cron).
DIALER_LOCK_WAIT_SECONDS = 240
DIALER_LOCK_POLL_SECONDS = 5
# Loaded leads whose GHL calls are re-read live per sweep (one GHL lookup each), least recently checked first.
DIALER_GHL_RECHECK_BATCH = 50

# Loader reasons (compliance.ReasonCode values + dialer_load reasons) that only mean "not now": the lead stays pending.
# Every other reason blocks the lead for good; an unknown reason is treated as temporary and logged.
DIALER_TEMPORARY_REASONS = frozenset({
    "OUTSIDE_CALL_WINDOW", "ATTEMPT_CAP_REACHED", "NO_FRESH_SCRUB", "SCRUB_FAILED", "NEEDS_SCRUB",
    "BACKFLIP_FEED_STALE", "BACKFLIP_FEED_UNAVAILABLE", "HALTED", "LOAD_REFUSED", "GHL_CHECK_FAILED",
})
DIALER_PERMANENT_REASONS = frozenset({
    "INVALID_PHONE", "NATIONAL_DNC", "STATE_DNC", "LITIGATOR", "SUPPRESSED", "GA_NATURAL_PERSON",
    "HOMESTEAD_OWNER_OCCUPIED", "ATTEMPT_HISTORY_EXCEEDED", "BACKFLIP_CONFLICT", "HANDLED_IN_GHL", "NO_CALL_CONSENT",
    "IN_OTHER_CAMPAIGN",
})

# "Handled in GHL" = booked (GHL appointment webhook) or got through in GHL by the one rule shared by every lead:
# config.lending_compliance REACHED_CODES / REACHED_GHL_STATUSES / REACHED_MIN_TALK_SECONDS.

# --- BatchDialer call results on the GHL contact (src/lending/bd_result_to_ghl.py) ----------------------------------
GHL_TAG_CALLED_IN_BATCHDIALER = "called-in-batchdialer"
GHL_TAG_BD_CONNECTED = "bd-connected"
GHL_TAG_BD_CALLBACK = "bd-callback"
GHL_TAG_BD_BOOKED = "bd-booked"
BD_NOTE_LOOKBACK_HOURS = 24  # calls older than this are no longer written to GHL
BD_NOTE_MAX_ATTEMPTS = 5

# --- GHL call results on the BatchDialer contact card (src/lending/ghl_result_to_bd.py) -----------------------------
# BatchDialer contacts have no tags: the marker is this card custom field (create it in BatchDialer to show it).
BD_CARD_FIELD_GHL_CALL = "card_ghl_call"
GHL_NOTE_LOOKBACK_HOURS = 24  # GHL calls older than this are no longer written to BatchDialer
GHL_NOTE_MAX_ATTEMPTS = 5
