"""R1 1.6 G1: David's 6 AM GHL list rebuild (fake GHL tag client with the call gate's protocol; no network, no
database: the queue read, Josh's items and the contact-id mapping are injected or faked)."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import date, datetime, timezone
from types import SimpleNamespace

import pytest

from config.lending_compliance import GHL_CALL_LIST_TAGS, GHL_DAVID_LIST_TAG
from config.lending_dialer_queue import QUEUE_TARGET
from src.lending.dialer import david_list
from src.lending.dialer.david_list import pick_today, plan_list, run_list
from src.lending.dialer.queue_manager import QueueReport, SourceCount
from src.lending.ghl_call_gate import GhlListError
from src.tasks import lending_david_ghl_list as task

# 2026-12-02 is a Wednesday, EST: 11:05 UTC is 6:05 AM ET.
NOW = datetime(2026, 12, 2, 11, 5, tzinfo=timezone.utc)


class FakeTags:
    """The call gate's CallListClient: contacts_with_tag / add_tag / remove_tag."""

    def __init__(self, tagged=(), fail_on=(), unreadable=False):
        self.tagged = set(tagged)
        self.fail_on = set(fail_on)
        self.unreadable = unreadable
        self.writes: list[tuple[str, str, str]] = []

    def contacts_with_tag(self, tag):
        if self.unreadable:
            raise GhlListError("search contacts: HTTP 500")
        assert tag == GHL_DAVID_LIST_TAG
        return [{"id": c} for c in sorted(self.tagged)]

    def add_tag(self, contact_id, tag):
        if contact_id in self.fail_on:
            raise GhlListError("add tag: HTTP 500")
        self.writes.append(("add", contact_id, tag))
        self.tagged.add(contact_id)

    def remove_tag(self, contact_id, tag):
        self.writes.append(("remove", contact_id, tag))
        self.tagged.discard(contact_id)


def phone(n: int) -> str:
    return f"+1727555{n:04d}"


def report(phones) -> QueueReport:
    phones = tuple(phones)
    return QueueReport(day=date(2026, 12, 2), target=QUEUE_TARGET,
                       sources=(SourceCount("wholesalers", len(phones), len(phones), {}),), eligible_phones=phones)


@pytest.fixture
def world(monkeypatch):
    """Josh owns nothing and every phone maps to contact id 'k<n>' unless a test says otherwise."""
    state = SimpleNamespace(josh=set(), unmapped=set())
    monkeypatch.setattr(david_list, "josh_phones", lambda db, now, stuck: set(state.josh))
    monkeypatch.setattr(david_list, "ghl_contact_ids",
                        lambda db, phones: {p: f"k{int(p[-4:])}" for p in phones if p not in state.unmapped})
    return state


def run(client, phones, *, dry_run=False):
    return run_list(object(), client, NOW, lead_days=14, autoload_enabled=False, stuck_deals=lambda db, now: [],
                    dry_run=dry_run, read=lambda *a, **k: report(phones))


def test_the_david_tag_is_on_the_call_gate_lists():
    assert GHL_DAVID_LIST_TAG in GHL_CALL_LIST_TAGS


def test_rebuild_removes_yesterdays_leftovers_and_adds_today(world):
    client = FakeTags(tagged={"k1", "k9"})
    result = run(client, [phone(1), phone(2)])
    assert client.tagged == {"k1", "k2"}
    assert ("remove", "k9", GHL_DAVID_LIST_TAG) in client.writes and ("add", "k2", GHL_DAVID_LIST_TAG) in client.writes
    assert ("add", "k1", GHL_DAVID_LIST_TAG) not in client.writes  # already tagged: no GHL call
    assert client.writes[0][0] == "remove" and (result.added, result.removed, result.ok) == (1, 1, True)


def test_josh_items_are_left_off_davids_list(world):
    world.josh = {phone(2)}
    client = FakeTags()
    result = run(client, [phone(1), phone(2), phone(3)])
    assert client.tagged == {"k1", "k3"} and result.plan.josh_skipped == 1


def test_at_most_fifty_in_queue_order_and_never_padded(world):
    client = FakeTags()
    run(client, [phone(n) for n in range(60)])
    assert client.tagged == {f"k{n}" for n in range(QUEUE_TARGET)}
    short = FakeTags()
    result = run(short, [phone(1), phone(2)])
    assert short.tagged == {"k1", "k2"} and len(result.plan.today) == 2


def test_an_unmapped_phone_is_reported_not_tagged(world):
    world.unmapped = {phone(2)}
    client = FakeTags()
    result = run(client, [phone(1), phone(2)])
    assert client.tagged == {"k1"} and result.plan.unmapped == (phone(2),)
    assert "…0002" in david_list.summary(result) and phone(2) not in david_list.summary(result)


def test_dry_run_writes_nothing(world):
    client = FakeTags(tagged={"k9"})
    result = run(client, [phone(1)], dry_run=True)
    assert client.writes == [] and result.plan.to_add == ("k1",) and result.plan.to_remove == ("k9",)
    assert david_list.summary(result).startswith("Dry run")


def test_a_refused_write_is_counted_and_the_rest_carry_on(world):
    client = FakeTags(fail_on={"k1"})
    result = run(client, [phone(1), phone(2)])
    assert client.tagged == {"k2"} and result.write_failures == 1 and not result.ok


def test_pick_today_and_plan_are_pure():
    picked, skipped = pick_today([phone(1), phone(2), phone(3)], {phone(1)}, target=1)
    assert (picked, skipped) == ([phone(2)], 1)
    plan = plan_list([phone(2)], {phone(2): "k2"}, ["k2", "k7"])
    assert (plan.to_add, plan.to_remove) == ((), ("k7",))


def test_josh_phones_come_from_stuck_active_and_booked(monkeypatch):
    from src.lending.morning_list.items import ListItem

    class Db:
        @contextmanager
        def begin_nested(self):
            yield

    def item(p):
        return ListItem(ref=p, reason="ACTIVE_DEAL", name=None, phone=p, line_type=None)

    monkeypatch.setattr(david_list, "blockers_from_stuck_deals", lambda deals: [item(phone(1))])
    monkeypatch.setattr(david_list, "read_active_deals", lambda db, now: [item(phone(2)), item(None)])
    monkeypatch.setattr(david_list, "read_booked_today", lambda db, now: [item(phone(3))])
    assert david_list.josh_phones(Db(), NOW, lambda db, now: []) == {phone(1), phone(2), phone(3)}


# ── the task ────────────────────────────────────────────────────────────────


class Settings(SimpleNamespace):
    def __init__(self, **kw):
        super().__init__(**{"lending_david_ghl_list_enabled": True, "lending_david_ghl_list_dry_run": False,
                            "lending_morning_list_lead_days": 14, "lending_pr_dialer_autoload_enabled": False, **kw})


@contextmanager
def no_session():
    yield object()


@pytest.fixture
def wired(monkeypatch, world):
    alerts: list[str] = []
    state = SimpleNamespace(alerts=alerts, settings=Settings(), phones=[phone(1)], read_error=None)
    monkeypatch.setattr(task, "get_settings", lambda: state.settings)

    def fake_run_list(db, client, now, **kw):
        if state.read_error:
            raise state.read_error
        return run_list(db, client, now, read=lambda *a, **k: report(state.phones), **kw)

    monkeypatch.setattr(task, "run_list", fake_run_list)
    return state


def call(state, client, argv=(), now=NOW):
    return task.main(list(argv), now=now, client=client, session_factory=no_session, alert=state.alerts.append)


def test_task_acts_only_at_6_et_on_weekdays(wired):
    client = FakeTags()
    assert call(wired, client, now=datetime(2026, 12, 2, 12, 5, tzinfo=timezone.utc)) == 0  # 7:05 ET
    assert call(wired, client, now=datetime(2026, 12, 5, 11, 5, tzinfo=timezone.utc)) == 0  # Saturday
    assert client.writes == []
    assert call(wired, client) == 0 and client.tagged == {"k1"}


def test_task_is_off_by_default_and_a_dry_run_by_default(wired):
    client = FakeTags()
    wired.settings = Settings(lending_david_ghl_list_enabled=False)
    assert call(wired, client) == 0 and client.writes == []
    wired.settings = Settings(lending_david_ghl_list_dry_run=True)
    assert call(wired, client) == 0 and client.writes == [] and wired.alerts == []


def test_a_failed_run_alerts_ops(wired):
    wired.read_error = RuntimeError("queue unreadable")
    assert call(wired, FakeTags()) == task.EXIT_FAILED
    assert len(wired.alerts) == 1 and "could not be rebuilt" in wired.alerts[0]


def test_unreadable_ghl_tags_fail_the_run_and_write_nothing(wired):
    client = FakeTags(unreadable=True)
    assert call(wired, client) == task.EXIT_FAILED and client.writes == [] and wired.alerts


def test_a_refused_write_alerts_and_fails(wired):
    assert call(wired, FakeTags(fail_on={"k1"})) == task.EXIT_FAILED
    assert "failed" in wired.alerts[0]


def test_settings_default_off_and_dry_run():
    from config.settings import AppSettings

    fields = AppSettings.model_fields
    assert fields["lending_david_ghl_list_enabled"].default is False
    assert fields["lending_david_ghl_list_dry_run"].default is True
