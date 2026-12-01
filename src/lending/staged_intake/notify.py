"""The live ``ResumeNotifier``: the borrower asked for their save-and-resume link (D10).

An email when the application has one (GoHighLevel email sender), and a text only when the number has text
consent (``has_text_consent``). Both senders carry the lending send rails (emergency halt, channel breaker, rate cap,
cold-lead check). Best effort: the link is always shown on screen, so a failed send is logged, never raised.
"""
from __future__ import annotations

import logging
from typing import Optional

from config.lending_staged_intake import RESUME_TOKEN_DAYS

logger = logging.getLogger(__name__)


def _body(link: str, first_name: Optional[str]) -> str:
    hello = f"Hi {first_name}," if first_name else "Hi,"
    return (f"{hello} here is your private link to finish your Next Deal Lending application within "
            f"{RESUME_TOKEN_DAYS} days: {link} We'll ask for the last 4 digits of your mobile number.")


class GhlResumeNotifier:
    def send(self, *, application_id: int, link: str, email: Optional[str], phone: Optional[str],
             first_name: Optional[str]) -> None:
        try:
            if email:
                self._email(application_id, link, email, phone, first_name)
        except Exception as exc:  # class only: GHL errors can echo the recipient
            logger.error("[staged-intake] resume link for application %s not emailed (%s)", application_id,
                         type(exc).__name__)
        try:
            if phone:
                self._text(application_id, link, phone, first_name)
        except Exception as exc:
            logger.error("[staged-intake] resume link for application %s not texted (%s)", application_id,
                         type(exc).__name__)

    @staticmethod
    def _email(application_id: int, link: str, email: str, phone: Optional[str], first_name: Optional[str]) -> None:
        from src.lending.ghl_email import get_email_sender

        sender = get_email_sender()
        if sender is None:
            logger.warning("[staged-intake] resume link for application %s not emailed: GHL email not configured",
                           application_id)
            return
        sender(email, "Finish your Next Deal Lending application", _body(link, first_name), phone=phone,
               first_name=first_name)
        logger.info("[staged-intake] resume link emailed for application %s", application_id)

    @staticmethod
    def _text(application_id: int, link: str, phone: str, first_name: Optional[str]) -> None:
        from src.lending.consent import has_text_consent
        from src.lending.db import lending_session
        from src.lending.ghl_sms import get_sender

        with lending_session() as db:
            consented = has_text_consent(db, phone)
        if not consented:
            logger.info("[staged-intake] resume link for application %s not texted: no text consent", application_id)
            return
        sender = get_sender()
        if sender is None:
            logger.warning("[staged-intake] resume link for application %s not texted: GHL not configured",
                           application_id)
            return
        sender(phone, _body(link, first_name) + " Reply STOP to opt out.")
        logger.info("[staged-intake] resume link texted for application %s", application_id)
