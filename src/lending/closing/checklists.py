"""R1 1.7 gap fix (client answer Q2/Q5-Q8): the lender document checklists in force.

The code lists (``config.lending_closing.LENDER_CHECKLISTS``) are the safe defaults; ``LENDING_LENDER_CHECKLISTS_JSON``
replaces a lender's whole list without a release: ``{"rcn_capital": [{"code": "operating_agreement",
"label": "Operating agreement"}]}``. A bad setting never breaks packaging: it falls back to the code lists and warns.
"""
from __future__ import annotations

import json
import logging
from typing import Optional

from config.lending_closing import DOCUMENT_TYPES, LENDER_CHECKLISTS, ChecklistItem

logger = logging.getLogger(__name__)

Checklists = dict[str, tuple[ChecklistItem, ...]]


def checklists_from_json(raw: Optional[str]) -> Checklists:
    """The code lists overlaid by ``raw``. Raises ValueError on a bad shape (the caller falls back)."""
    lists: Checklists = dict(LENDER_CHECKLISTS)
    if not raw or not raw.strip():
        return lists
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError("checklists: not a JSON object")
    for lender_key, items in data.items():
        if lender_key not in LENDER_CHECKLISTS:
            logger.warning("[checklists] unknown lender %s in LENDING_LENDER_CHECKLISTS_JSON ignored", lender_key)
            continue
        if not isinstance(items, list) or not items:
            raise ValueError(f"checklists {lender_key}: not a non-empty list")
        parsed = []
        for item in items:
            code = str(item.get("code") or "").strip() if isinstance(item, dict) else ""
            if not code:
                raise ValueError(f"checklists {lender_key}: an item has no code")
            parsed.append(ChecklistItem(code, str(item.get("label") or DOCUMENT_TYPES.get(code) or code).strip()))
        lists[lender_key] = tuple(parsed)
    return lists


def current_checklists(raw: Optional[str] = None) -> Checklists:
    """The checklists in force: ``LENDING_LENDER_CHECKLISTS_JSON`` over the code lists; a bad setting = code lists."""
    if raw is None:
        from config.settings import get_settings

        raw = get_settings().lending_lender_checklists_json
    try:
        return checklists_from_json(raw)
    except (ValueError, AttributeError) as exc:  # json.JSONDecodeError is a ValueError
        logger.warning("[checklists] LENDING_LENDER_CHECKLISTS_JSON ignored (%s); code lists used", type(exc).__name__)
        return dict(LENDER_CHECKLISTS)


def document_types(raw: Optional[str] = None) -> dict[str, str]:
    """Every type a staff member may tag an upload with: the code types plus any the setting adds."""
    types = dict(DOCUMENT_TYPES)
    for items in current_checklists(raw).values():
        for item in items:
            if item.code not in types and not item.label.endswith("[placeholder]"):
                types[item.code] = item.label
    return types
