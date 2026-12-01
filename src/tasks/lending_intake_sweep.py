"""Run the staged intake's background lookups (R1 1.8): Sunbiz standing, ATTOM parcel facts, contract reading, and
the completed application's deal-details note on the lead's GHL contact (skipped while GHL is not configured).

Claims due ``lending.intake_lookups`` rows and retries failures with backoff (``config.lending_staged_intake``).
No-op while ``LENDING_STAGED_INTAKE_ENABLED`` is false. Parcel lookups run only with ``LENDING_PARCEL_LOOKUP_ENABLED``
and ``ATTOM_API_KEY``; otherwise they are marked skipped. "Sunbiz standing attached" notes go to
``LENDING_INTAKE_CHANNEL`` when it is set. Cron: every minute (flock: one sweep at a time; each Sunbiz search opens a
browser).

    python -m src.tasks.lending_intake_sweep
"""
from __future__ import annotations

import logging

from config.settings import get_settings
from src.lending.db import lending_session
from src.lending.staged_intake.contract_reader import ClaudeContractReader
from src.lending.staged_intake.ghl_note import default_ghl_note
from src.lending.staged_intake.parcel_lookup import default_parcel
from src.lending.staged_intake.sunbiz_lookup import PlaywrightSunbiz
from src.lending.staged_intake.sweep import Ports, run_sweep

logger = logging.getLogger(__name__)


def post_intake_note(message: str) -> bool:
    """Post to ``LENDING_INTAKE_CHANNEL``; unset = not posted (quietly: the note is optional)."""
    settings = get_settings()
    if not (settings.lending_intake_channel and settings.lending_slack_bot_token):
        logger.debug("[staged-intake] intake channel not set: note not posted")
        return False
    from src.lending.ops_alerts import post_to_channel

    return post_to_channel(settings.lending_intake_channel, "LENDING_INTAKE_CHANNEL", message)


def run() -> int:
    settings = get_settings()
    if not settings.lending_staged_intake_enabled:
        return 0
    parcel = default_parcel()
    ports = Ports(sunbiz=PlaywrightSunbiz(), parcel=parcel, contract=ClaudeContractReader(),
                  ghl_note=default_ghl_note())
    try:
        with lending_session() as db:
            ran = run_sweep(db, ports=ports, parcel_enabled=bool(settings.lending_parcel_lookup_enabled and parcel),
                            post=post_intake_note)
    except Exception as exc:
        logger.error("[staged-intake] sweep crashed: %s", type(exc).__name__)
        return 0
    if ran:
        logger.info("[staged-intake] sweep ran=%d", ran)
    return ran


if __name__ == "__main__":
    run()
