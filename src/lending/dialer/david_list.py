"""R1 1.6 G1: David's daily GHL call list, rebuilt each weekday at 6 AM ET (``src/tasks/lending_david_ghl_list.py``).

David dials from a GHL smart list on the tag GHL_DAVID_LIST_TAG. Each morning:

1. ``read_queue`` (the 6 AM queue check's own read) gives the eligible phones in source order;
2. phones the 1.3 morning list gives to Josh (stuck deals, active deals, today's booked calls) are dropped, so Josh
   and David never both call one borrower; a failed read of those fails the run (nothing is written);
3. the first QUEUE_TARGET (50) stay: never padded, a short day is a short list (the queue check names the dry source);
4. each phone is mapped to the GHL contact id we hold (``morning_list.read.ghl_contact_ids``); an unmapped phone is
   reported, not tagged;
5. the tag is removed from every contact that has it and is not in today's set, then added to today's set.

GHL's tag is the only state, so a rerun the same morning changes nothing. No GHL workflow listens to the tag. During
the day the call gate (``ghl_call_gate``) checks David's list each minute like Josh's (STOP, attempt caps, window).
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable, Iterable, Optional, Sequence

from sqlalchemy.orm import Session

from config.lending_compliance import GHL_DAVID_LIST_TAG
from config.lending_dialer_queue import QUEUE_TARGET
from src.lending.dialer.queue_manager import Blocks, QueueReport, compliance_blocks, read_queue
from src.lending.ghl_call_gate import CallListClient, GhlListError
from src.lending.morning_list.read import (
    blockers_from_stuck_deals, ghl_contact_ids, read_active_deals, read_booked_today,
)

logger = logging.getLogger(__name__)

StuckDeals = Callable[[Session, datetime], Sequence[Any]]


@dataclass(frozen=True)
class ListPlan:
    today: tuple[str, ...]            # phones on today's list, in queue order
    unmapped: tuple[str, ...]         # today's phones with no GHL contact id (reported, not tagged)
    josh_skipped: int                 # eligible phones left out because 1.3 gives them to Josh
    to_add: tuple[str, ...]           # GHL contact ids to tag
    to_remove: tuple[str, ...]        # GHL contact ids to untag (on the list yesterday, not today)


@dataclass
class ListRunResult:
    report: QueueReport
    plan: ListPlan
    dry_run: bool
    added: int = 0
    removed: int = 0
    write_failures: int = 0
    failed_ids: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.write_failures


def last4(phone: str) -> str:
    return "…" + "".join(ch for ch in phone if ch.isdigit())[-4:]


def josh_phones(db: Session, now: datetime, stuck_deals: StuckDeals) -> set[str]:
    """Phones of the 1.3 items Josh owns: stuck deals, active deals and today's booked calls. Raises when any of them
    cannot be read: without them David's list could hold a borrower Josh is working."""
    with db.begin_nested():
        items = (blockers_from_stuck_deals(stuck_deals(db, now)) + read_active_deals(db, now)
                 + read_booked_today(db, now))
    return {i.phone for i in items if i.phone}


def pick_today(eligible: Iterable[str], josh: set[str], target: int = QUEUE_TARGET) -> tuple[list[str], int]:
    """(today's phones: the first ``target`` eligible phones Josh does not own, never padded; how many were Josh's)."""
    picked: list[str] = []
    skipped = 0
    for phone in eligible:
        if phone in josh:
            skipped += 1
            continue
        if len(picked) < target:
            picked.append(phone)
    return picked, skipped


def plan_list(today: Sequence[str], ids: dict[str, str], tagged: Iterable[str], josh_skipped: int = 0) -> ListPlan:
    """The tag changes: add to today's mapped contacts that lack the tag, remove from tagged contacts not in today."""
    wanted = list(dict.fromkeys(ids[p] for p in today if p in ids))
    tagged_ids = set(tagged)
    wanted_ids = set(wanted)
    return ListPlan(today=tuple(today), unmapped=tuple(p for p in today if p not in ids), josh_skipped=josh_skipped,
                    to_add=tuple(c for c in wanted if c not in tagged_ids),
                    to_remove=tuple(sorted(tagged_ids - wanted_ids)))


def tagged_contact_ids(client: CallListClient) -> list[str]:
    """Ids of the contacts carrying the David tag now. Raises GhlListError when GHL cannot be read."""
    return [str(c.get("id")).strip() for c in client.contacts_with_tag(GHL_DAVID_LIST_TAG) if c.get("id")]


def apply_plan(client: CallListClient, plan: ListPlan) -> tuple[int, int, list[str]]:
    """Removes yesterday's leftovers first, then tags today's set. Returns (added, removed, failed contact ids); a
    failed write is logged and the rest carry on (the next run reads the tags again)."""
    added = removed = 0
    failed: list[str] = []
    for contact_id in plan.to_remove:
        try:
            client.remove_tag(contact_id, GHL_DAVID_LIST_TAG)
            removed += 1
        except GhlListError as exc:
            failed.append(contact_id)
            logger.error("[david-list] contact %s not untagged: %s", contact_id, exc)
    for contact_id in plan.to_add:
        try:
            client.add_tag(contact_id, GHL_DAVID_LIST_TAG)
            added += 1
        except GhlListError as exc:
            failed.append(contact_id)
            logger.error("[david-list] contact %s not tagged: %s", contact_id, exc)
    return added, removed, failed


def run_list(db: Session, client: CallListClient, now: datetime, *, lead_days: int, autoload_enabled: bool,
             stuck_deals: StuckDeals, dry_run: bool, blocks: Blocks = compliance_blocks,
             target: int = QUEUE_TARGET, read: Optional[Callable[..., QueueReport]] = None) -> ListRunResult:
    """One rebuild. Raises when the queue, Josh's items or the current tag holders cannot be read (nothing written
    then). A dry run reads everything and writes nothing."""
    report = (read or read_queue)(db, now, lead_days=lead_days, autoload_enabled=autoload_enabled, blocks=blocks,
                                  target=target)
    today, skipped = pick_today(report.eligible_phones, josh_phones(db, now, stuck_deals), target)
    plan = plan_list(today, ghl_contact_ids(db, today), tagged_contact_ids(client), skipped)
    result = ListRunResult(report=report, plan=plan, dry_run=dry_run)
    if not dry_run:
        result.added, result.removed, result.failed_ids = apply_plan(client, plan)
        result.write_failures = len(result.failed_ids)
    return result


def summary(result: ListRunResult) -> str:
    """One plain line for the log and the ops notice (last 4 digits only)."""
    plan = result.plan
    mapped = len(plan.today) - len(plan.unmapped)
    added, removed = (len(plan.to_add), len(plan.to_remove)) if result.dry_run else (result.added, result.removed)
    verb = "would " if result.dry_run else ""
    parts = [f"{'Dry run: ' if result.dry_run else ''}David's GHL list has {mapped} of {len(plan.today)} picked "
             f"(target {result.report.target}, {result.report.eligible_total} eligible, "
             f"{plan.josh_skipped} left to Josh)",
             f"{verb}{'add' if verb else 'added'} {added}", f"{verb}{'remove' if verb else 'removed'} {removed}"]
    if plan.unmapped:
        parts.append(f"{len(plan.unmapped)} with no GHL contact id, not tagged: "
                     + ", ".join(last4(p) for p in plan.unmapped))
    if result.write_failures:
        parts.append(f"{result.write_failures} tag change(s) failed")
    return "; ".join(parts)
