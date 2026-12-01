"""The live ``LeadWriter``: the website form's own save path (``src.lending.web_leads``), unchanged.

Stage 1 is a website lead: the same dedup window, suppression check, text-consent row, owner-occupied exclusion and
after-hours conversation as ``POST /api/lending/web-leads``. Delivery to GoHighLevel stays the caller's background
task plus the existing retry sweep.
"""
from __future__ import annotations

from datetime import datetime
from typing import Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

from src.lending.staged_intake.ports import LeadOutcome
from src.lending.web_leads import (WebLeadInput, merge_into_existing, open_night_conversation, save_web_lead,
                                   will_be_contacted)


class WebLeadWriter:
    def create(self, db: Session, data: WebLeadInput, now: datetime) -> LeadOutcome:
        lead_id, created = save_web_lead(db, data)
        enriched = False if created else merge_into_existing(db, lead_id, data)
        contact = will_be_contacted(db, lead_id)  # also for a repeat merged into the stored lead
        night = created and open_night_conversation(db, lead_id, data, now)
        return LeadOutcome(lead_id, created=created, deliver=created or enriched, will_contact=contact,
                           night_conversation=night)

    def merge(self, db: Session, lead_id: int, data: WebLeadInput) -> bool:
        return merge_into_existing(db, lead_id, data)

    def lead_property(self, db: Session, lead_id: int) -> Optional[str]:
        return db.execute(text("SELECT property_address FROM lending.web_leads WHERE id = :id"), {"id": lead_id}).scalar()
