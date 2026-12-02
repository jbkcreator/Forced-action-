"""14-day follow-up: call-attempt tracking and the LendingFlow replacement rule (Runbook § 4.1, Item 1).

The cadence itself is a GoHighLevel workflow (docs/lending/followup-14-day.md). The code side records every call
attempt in lending.call_dispositions, including calls made from GoHighLevel, and reports which LendingFlow leads
qualify for replacement credit.
"""
from __future__ import annotations

# lending.call_dispositions.call_source: where a call record came from.
CALL_SOURCE_BATCHDIALER = "batchdialer"
CALL_SOURCE_GHL = "ghl"

# GHL calls are stored with dialer_call_id "ghl:<message id>" so a re-import never duplicates one.
GHL_CALL_ID_PREFIX = "ghl:"
# Shown as the caller and the campaign "hook" on the scoreboard, so GHL calls form their own line.
GHL_CALLER_SEAT = "ghl"
GHL_CAMPAIGN_TAG = "ghl"

# Leads whose GHL calls are imported: received within the 14-day cadence plus a margin for late calls.
IMPORT_WINDOW_DAYS = 16
# Contacts read per run; each costs one search call plus one call per conversation page. With more eligible
# contacts than this, successive runs take successive slices (newest leads first), so every contact is read
# within ceil(eligible / limit) runs.
IMPORT_CONTACT_LIMIT = 200
# The cron interval of src.lending.ghl_call_import; it numbers the runs that pick the slice.
IMPORT_RUN_INTERVAL_MINUTES = 15
# Callers who are not leads (Q66): the import also reads the GHL conversations whose last message is a call and
# stores their INBOUND calls only (never outbound ones: those are not follow-up attempts). Newest first, one
# search page of at most RECENT_CALLERS_LIMIT conversations per run, looking back INBOUND_LOOKBACK_HOURS.
INBOUND_LOOKBACK_HOURS = 48
RECENT_CALLERS_LIMIT = 100
# R1 1.6 G2: David's own outbound GHL calls, every lead type (LENDING_GHL_CALL_IMPORT_DAVID_ENABLED). Each run walks
# the GHL conversations active in the last DAVID_IMPORT_LOOKBACK_HOURS, newest first, at most
# DAVID_IMPORT_CONTACT_LIMIT of them (one call-message read each), and stores the outbound calls whose userId is
# LENDING_DAVID_GHL_USER_ID. Same ghl:<message id> key, so a call also found by the lead scope is stored once.
DAVID_IMPORT_LOOKBACK_HOURS = 24
DAVID_IMPORT_CONTACT_LIMIT = 100
# Recording links on GHL calls: each run asks GHL whether a stored call has a recording (one request per call,
# newest first, at most RECORDING_CHECK_LIMIT per run; older rows are filled in by later runs). A call with no
# reported talk time is checked, and a "no recording" answer is final, only once the call is
# RECORDING_SETTLE_MINUTES old, so a call still in progress or a recording GHL is still processing is not
# marked "none" too early.
RECORDING_CHECK_LIMIT = 100
RECORDING_SETTLE_MINUTES = 60

# Runbook § 4.1: "leads with 5+ attempts over 5+ days are eligible for replacement credit".
REPLACEMENT_MIN_ATTEMPTS = 5
REPLACEMENT_MIN_CALL_DAYS = 5
# Call days are counted on the Eastern calendar date (the business runs on ET).
REPLACEMENT_DAY_TIMEZONE = "America/New_York"

# A GHL call's outcome (call_dispositions.disposition_raw = "ghl:<status>") in our disposition codes, for the attempt
# log. A connected status (config.lending_alarms.GHL_CONNECTED_STATUSES) has no code: the lead answered.
GHL_CALL_OUTCOME_CODES = {
    "no-answer": "NO_ANSWER",
    "busy": "NO_ANSWER",
    "canceled": "NO_ANSWER",
    "failed": "NO_ANSWER",  # a carrier failure, not a bad number (client 2026-11-03)
    "voicemail": "LEFT_VOICEMAIL",
}
# GHL recordings checked per attempt-log request (one API call each, newest calls first).
GHL_RECORDING_CHECK_LIMIT = 20
