"""R1 1.6 G1: rebuild David's GHL call list (tag GHL_DAVID_LIST_TAG) each weekday at 6 AM ET.

Up to 50 eligible contacts from the 6 AM queue read, never padded, Josh's deals and booked calls left out; yesterday's
leftovers are untagged first (``src/lending/dialer/david_list.py``). The call gate keeps the list compliant during
the day. A short day is announced by the queue check's replenish alert (``lending_dialer_queue_check``), not here.

Cron fires at 10:05 and 11:05 UTC, Mon-Fri; the one that is 6:xx ET acts (two lines for EST/EDT). A cron retry in the
same hour reruns safely: GHL's tag is the only state, so a finished rebuild changes nothing.

Off until LENDING_DAVID_GHL_LIST_ENABLED=true; while LENDING_DAVID_GHL_LIST_DRY_RUN is true (the default) a run reads
everything, logs what it would change and writes nothing.

    python -m src.tasks.lending_david_ghl_list [--force] [--dry-run]

``--force`` skips the hour and weekday checks. ``--dry-run`` writes nothing and works with the switch off. A failed run
(queue, Josh's items or GHL unreadable, or a tag write refused) returns 1 and alerts ops; phones with no GHL contact
id are reported to ops (last 4 digits only).
"""
from __future__ import annotations

import argparse
import logging
from datetime import datetime, timezone
from typing import Callable, Optional
from zoneinfo import ZoneInfo

from config.lending_compliance import DEFAULT_TZ
from config.lending_dialer_queue import QUEUE_CHECK_HOUR_ET, WORKDAYS
from config.settings import get_settings
from src.lending.dialer.david_list import ListRunResult, run_list, summary
from src.lending.ghl_call_gate import CallListClient

logger = logging.getLogger(__name__)
EXIT_FAILED = 1


def _stuck_deals(db, now: datetime):
    from src.lending.closing.blockers import stuck_deals

    return stuck_deals(db, now)


def _default_client() -> Optional[CallListClient]:
    from src.lending.ghl_account import lending_ghl_account
    from src.lending.ghl_call_gate import GhlCallLists

    account = lending_ghl_account()
    return GhlCallLists(account) if account is not None else None


def _alert(message: str) -> None:
    from src.lending.ops_alerts import post_ops_alert

    if not post_ops_alert(message):
        logger.error("[david-list] ops alert could not be posted")


def main(argv=None, *, now: Optional[datetime] = None, client: Optional[CallListClient] = None,
         session_factory: Optional[Callable] = None, alert: Callable[[str], None] = _alert) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--force", action="store_true", help="run regardless of the ET hour and weekday")
    parser.add_argument("--dry-run", action="store_true", help="read and log the changes; write nothing")
    args = parser.parse_args(argv)
    now = now or datetime.now(timezone.utc)
    now_et = now.astimezone(ZoneInfo(DEFAULT_TZ))
    if not args.force and not (now_et.hour == QUEUE_CHECK_HOUR_ET and now_et.weekday() in WORKDAYS):
        return 0
    s = get_settings()
    if not s.lending_david_ghl_list_enabled and not args.dry_run:
        logger.info("[david-list] off (LENDING_DAVID_GHL_LIST_ENABLED is not true)")
        return 0
    dry_run = args.dry_run or s.lending_david_ghl_list_dry_run
    client = client or _default_client()
    if client is None:
        logger.error("[david-list] not run: the Next Deal Lending GHL account is not configured")
        if not args.dry_run:
            alert(":rotating_light: David's GHL call list was not rebuilt: the GHL account is not configured.")
        return EXIT_FAILED
    if session_factory is None:
        from src.lending.db import lending_session as session_factory
    try:
        with session_factory() as db:
            result: ListRunResult = run_list(
                db, client, now, lead_days=s.lending_morning_list_lead_days,
                autoload_enabled=s.lending_pr_dialer_autoload_enabled, stuck_deals=_stuck_deals, dry_run=dry_run)
    except Exception as exc:  # class only: SQL and GHL errors can carry phone numbers
        logger.error("[david-list] rebuild failed, nothing changed (%s)", type(exc).__name__)
        if not args.dry_run:
            alert(f":rotating_light: David's GHL call list could not be rebuilt ({type(exc).__name__}). His list "
                  "may still hold yesterday's contacts; see the lending logs.")
        return EXIT_FAILED
    line = summary(result)
    logger.info("[david-list] %s", line)
    if not args.dry_run and not result.ok:
        alert(f":warning: {line}. The next run retries; see the lending logs.")
        return EXIT_FAILED
    if not args.dry_run and result.plan.unmapped:
        alert(f":warning: {line}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
