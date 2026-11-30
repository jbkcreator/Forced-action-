"""Whole-dollar amounts as people type them ("$180,000", "250k", "1.5M"), shared by the forms and the contract reader."""
from __future__ import annotations

import re
from typing import Optional

MAX_AMOUNT = 100_000_000
_MONEY = re.compile(r"^\$?\s*(\d{1,3}(?:,\d{3})+|\d+)(\.\d+)?\s*([km])?$", re.IGNORECASE)
_MULTIPLIER = {"k": 1_000, "m": 1_000_000}


def parse_money(raw: object) -> Optional[int]:
    """Whole dollars, or None when ``raw`` is not a positive amount up to ``MAX_AMOUNT``."""
    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
        amount = int(raw)
    else:
        match = _MONEY.match(str(raw or "").strip())
        if not match:
            return None
        digits, fraction, suffix = match.groups()
        amount = int(float(digits.replace(",", "") + (fraction or "")) * _MULTIPLIER.get((suffix or "").lower(), 1))
    return amount if 0 < amount <= MAX_AMOUNT else None
