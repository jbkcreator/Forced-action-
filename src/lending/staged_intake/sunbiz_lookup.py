"""The live ``SunbizLookup`` (D7): one exact-name search on search.sunbiz.org, reusing the FA Sunbiz engine.

The engine's ``_scrape_entity_detail`` (exact normalized-name match in the results table, then the detail page) and
the pure ``parse_sunbiz_detail`` parser are used as they are, so a layout fix there fixes this too. Runs only in the
intake sweep (cron), never inside the web server: each lookup opens its own headless browser. No match is NOT_FOUND
(an answer); a browser error or an unreadable page is ``LookupFailed`` (retried by the sweep).
"""
from __future__ import annotations

import asyncio
import logging
import re
from datetime import date
from typing import Any, Mapping, Optional

from config.lending_staged_intake import STANDING_ACTIVE, STANDING_INACTIVE, STANDING_NOT_FOUND
from src.lending.staged_intake.ports import LookupFailed, SunbizResult
from src.scrappers.sunbiz.parser import Member, SunbizSnapshot

logger = logging.getLogger(__name__)

_PEOPLE_SHOWN = 6
# The detail page's name line starts with the entity type ("Florida Limited Liability Company OAK HOLDINGS, LLC").
_ENTITY_TYPE_PREFIX = re.compile(
    r"^(?:Florida|Foreign)\s+(?:Limited\s+Liability\s+Company|Profit\s+Corporation|Not\s+For\s+Profit\s+Corporation|"
    r"Limited\s+Partnership|General\s+Partnership|Limited\s+Liability\s+Partnership)\s+", re.IGNORECASE)


def _entity_name(raw: Optional[str]) -> Optional[str]:
    return _ENTITY_TYPE_PREFIX.sub("", raw.strip()) if raw else None


def result_from_snapshot(snapshot: Optional[SunbizSnapshot]) -> SunbizResult:
    """The standing for one detail page; None (no exact match in the results) is NOT_FOUND."""
    if snapshot is None:
        return SunbizResult(standing=STANDING_NOT_FOUND)
    if snapshot.status == "parser_failed" or not snapshot.entity_status:
        raise LookupFailed("Sunbiz detail page unreadable")
    raw = snapshot.entity_status.strip()
    standing = STANDING_ACTIVE if raw.upper() == "ACTIVE" else STANDING_INACTIVE
    people = [*snapshot.managing_members, *snapshot.officers][:_PEOPLE_SHOWN]
    return SunbizResult(
        standing=standing, raw_status=raw, name=_entity_name(snapshot.name), doc_number=snapshot.doc_number,
        filing_date=snapshot.formation_date.isoformat() if snapshot.formation_date else None,
        officers=[{"name": person.name, "title": person.title or person.role} for person in people if person.name],
    )


def entity_name(raw: Optional[str]) -> Optional[str]:
    """A stored or scraped entity name without its leading entity type."""
    return _entity_name(raw)


def snapshot_from_jsonb(data: Mapping[str, Any]) -> SunbizSnapshot:
    """A ``sunbiz_snapshots.raw_jsonb`` row (``SunbizSnapshot.to_jsonb``) back into the parser's snapshot."""
    def members(rows: Any) -> list[Member]:
        return [Member(name=row.get("name"), role=row.get("role"), title=row.get("title"))
                for row in rows or [] if isinstance(row, Mapping)]

    formed = data.get("formation_date")
    try:
        formation_date = date.fromisoformat(formed) if formed else None
    except (TypeError, ValueError):
        formation_date = None
    return SunbizSnapshot(doc_number=data.get("doc_number"), name=data.get("name"),
                          entity_status=data.get("entity_status"), formation_date=formation_date,
                          managing_members=members(data.get("managing_members")),
                          officers=members(data.get("officers")), status=data.get("status") or "parser_failed")


async def _search(llc_name: str) -> Optional[SunbizSnapshot]:
    from playwright.async_api import async_playwright

    from src.scrappers.sunbiz.sunbiz_engine import _clean_search_name, _scrape_entity_detail
    from src.utils.http_helpers import STEALTH_ARGS, STEALTH_UA, apply_stealth_to_page

    async with async_playwright() as pw:
        browser = await pw.chromium.launch(headless=True, args=STEALTH_ARGS)
        try:
            context = await browser.new_context(user_agent=STEALTH_UA, viewport={"width": 1920, "height": 1080})
            page = await context.new_page()
            try:
                await apply_stealth_to_page(page)
            except (ModuleNotFoundError, ImportError):
                pass
            _html, snapshot = await _scrape_entity_detail(page, _clean_search_name(llc_name),
                                                          raise_on_detail_error=True)
            return snapshot
        finally:
            await browser.close()


class PlaywrightSunbiz:
    def lookup(self, llc_name: str) -> SunbizResult:
        try:
            snapshot = asyncio.run(_search(llc_name))
        except Exception as exc:  # class only: Playwright errors can carry the page URL with the name in it
            logger.warning("[staged-intake] Sunbiz search failed (%s)", type(exc).__name__)
            raise LookupFailed(f"Sunbiz search failed ({type(exc).__name__})") from None
        return result_from_snapshot(snapshot)
