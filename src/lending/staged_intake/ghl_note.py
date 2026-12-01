"""The live ``DealNotePoster``: one note on the lead's GoHighLevel contact, through the website-lead GHL client.

Same Next Deal Lending sub-account and HTTP client as the website-lead delivery (``web_lead_ghl.GhlLeadSink``). A
refused or failed call is ``LookupFailed`` with the step and status only (never the note text), retried by the sweep.
"""
from __future__ import annotations

import logging
from typing import Optional

from src.lending.staged_intake.ports import LookupFailed
from src.lending.web_lead_ghl import GhlLeadSink, get_live_sink
from src.lending.web_leads import DeliveryError


logger = logging.getLogger(__name__)


class GhlDealNote:
    def __init__(self, sink: GhlLeadSink) -> None:
        self._sink = sink

    def post(self, contact_id: str, body: str) -> None:
        """The note's first line names the application: when a note with that line is already on the contact (an
        earlier attempt that GHL saved but whose answer was lost), nothing is posted again."""
        marker = body.split("\n", 1)[0]
        try:
            if any(note.startswith(marker) for note in self._sink.contact_note_bodies(contact_id)):
                return
        except DeliveryError as exc:
            if not exc.config_error:
                raise LookupFailed(str(exc)[:200]) from None
            # The token can create notes but not read them (no contacts.readonly): post without the duplicate check
            # rather than never posting; the note itself is still sent only once.
            logger.warning("[staged-intake] GHL refused the notes read (%s): posting without the duplicate check; "
                           "add contacts.readonly to the lending GHL token", exc)
        try:
            self._sink.add_contact_note_once(contact_id, body)
        except DeliveryError as exc:
            raise LookupFailed(str(exc)[:200]) from None


def default_ghl_note() -> Optional[GhlDealNote]:
    """None while the Next Deal Lending GHL account is not configured (the note is then skipped)."""
    sink = get_live_sink()
    return GhlDealNote(sink) if isinstance(sink, GhlLeadSink) else None
