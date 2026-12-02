"""The "reached" rule: a call on which the caller got through to a person. One rule for every report and gate.

A call is reached when its result is a live-conversation code (REACHED_CODES: connected, callback, DNC request,
nurture, booked) or, for a GHL call whose result was never posted, GHL's answered status (REACHED_GHL_STATUSES) with
at least REACHED_MIN_TALK_SECONDS of talk. A voicemail, no answer or a short answered call with no result is not.

Two forms of the same rule, built from the same constants:
- ``REACHED_OUTCOME_SQL`` + ``reached_params()``: a SQL condition on a ``lending.call_dispositions`` row aliased ``d``
  (the dialer ownership rule, ``src/lending/ghl_calling.py``);
- ``is_reached``: the same test on values already read (David's scorecard connects, ``src/lending/dialer/scorecard``).
"""
from __future__ import annotations

from typing import Optional

from config.lending_compliance import REACHED_CODES, REACHED_GHL_STATUSES, REACHED_MIN_TALK_SECONDS

REACHED_OUTCOME_SQL = (
    "(d.disposition = ANY(:codes) "
    " OR (d.disposition IS NULL AND d.disposition_raw = ANY(:statuses) "
    "     AND COALESCE(d.talk_duration_sec, 0) >= :min_talk))"
)


def reached_params() -> dict:
    """The bind parameters ``REACHED_OUTCOME_SQL`` needs."""
    return {"codes": list(REACHED_CODES), "statuses": list(REACHED_GHL_STATUSES), "min_talk": REACHED_MIN_TALK_SECONDS}


def is_reached(disposition: Optional[str], disposition_raw: Optional[str], talk_sec: Optional[int]) -> bool:
    """True when a call with these values got through (see the module docstring)."""
    if disposition is not None:
        return disposition in REACHED_CODES
    return disposition_raw in REACHED_GHL_STATUSES and (talk_sec or 0) >= REACHED_MIN_TALK_SECONDS
