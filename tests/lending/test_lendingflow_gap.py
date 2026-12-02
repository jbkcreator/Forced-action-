"""R1 0.5 / 0.3 gap fix: LendingFlow leads in GHL that never reached us (no database, no live GHL).

GHL is a fake contact search; our side (known ids/phones, the journal ingest) is injected.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from config.lending_lendingflow import RECONCILE_KEY
from src.lending.ghl_account import GhlAccount
from src.lending.inbound import lendingflow as lf_inbound
from src.lending.inbound import lendingflow_gap as gap
from src.lending.watchdog import collectors, daemon
from src.tasks import lending_reconciliation as reconcile

ACCOUNT = GhlAccount(api_key="k", location_id="loc-1")
NOW = datetime(2026, 12, 2, 16, 0, tzinfo=timezone.utc)  # Wed 11:00 ET
PHONE_A, PHONE_B = "+18135550147", "+18135550148"


def contact(cid, phone, added, **extra):
    return {"id": cid, "phone": phone, "dateAdded": added.isoformat().replace("+00:00", "Z"), **extra}


class _Ghl:
    def __init__(self, contacts=(), status=200, error=None):
        self.contacts, self.status, self.error, self.bodies = list(contacts), status, error, []

    def __call__(self, method, url, **kwargs):
        assert method == "POST" and url.endswith("/contacts/search")
        self.bodies.append(kwargs["json"])
        if self.error:
            raise self.error
        page, size = kwargs["json"]["page"], kwargs["json"]["pageLimit"]
        batch = self.contacts[(page - 1) * size: page * size]
        return SimpleNamespace(status_code=self.status, json=lambda: {"contacts": batch})


def lead(cid, phone, added):
    return gap.GhlLead(cid, phone, added, contact(cid, phone, added))


# ---- compare + body -------------------------------------------------------------------------------------------

def test_reader_filters_on_the_tag_and_window_and_normalizes_phones():
    ghl = _Ghl([contact("c1", "(813) 555-0147", NOW)])
    leads = gap.GhlLendingFlowReader(ACCOUNT, "lf-intake", request=ghl).contacts_since(NOW - timedelta(hours=4))
    assert [(l.contact_id, l.phone, l.added_at) for l in leads] == [("c1", PHONE_A, NOW)]
    filters = ghl.bodies[0]["filters"]
    assert {"field": "tags", "operator": "contains", "value": "lf-intake"} in filters
    assert filters[1]["value"] == {"gte": "2026-12-02T12:00:00Z"}


def test_reader_raises_a_safe_error_on_http_failure():
    with pytest.raises(gap.GapReadError, match="HTTP 401"):
        gap.GhlLendingFlowReader(ACCOUNT, "t", request=_Ghl(status=401)).contacts_since(NOW)


def test_missing_skips_leads_we_hold_by_contact_id_or_phone():
    leads = [lead("c1", PHONE_A, NOW), lead("c2", PHONE_B, NOW), lead("c3", "+18135550149", NOW), lead("c4", None, NOW)]
    assert [l.contact_id for l in gap.missing(leads, {"c1"}, {PHONE_B})] == ["c3"]


def test_intake_body_has_standard_fields_mapped_custom_fields_and_the_reconcile_block():
    c = contact("c1", PHONE_A, NOW, firstName="Ana", email="", state="FL",
                customFields=[{"id": "cf-amt", "value": "250000"}, {"id": "cf-x", "value": "y"}])
    body = gap.intake_body(gap.GhlLead("c1", PHONE_A, NOW, c), {"loan_amount": "cf-amt", "lead_id": "cf-missing"})
    assert body == {"phone": PHONE_A, "first_name": "Ana", "property_state": "FL", "loan_amount": "250000",
                    RECONCILE_KEY: {"ghl_contact_id": "c1", "received_at": NOW.isoformat()}}
    assert gap.reconcile_received_at(body) == NOW
    assert gap.reconcile_received_at({"phone": PHONE_A}) is None


@pytest.mark.parametrize("raw", ["", "not json", "[1]"])
def test_a_bad_field_map_means_standard_fields_only(raw):
    assert gap.field_map(raw) == {}


def test_the_journal_handler_keeps_the_ghl_arrival_time(monkeypatch):
    seen = {}
    monkeypatch.setattr(lf_inbound, "save_lead", lambda db, parsed, raw, received_at=None: seen.setdefault("now", received_at))
    lf_inbound.handle_lead(None, {"phone": PHONE_A, RECONCILE_KEY: {"received_at": NOW.isoformat()}})
    assert seen["now"] == NOW
    seen.clear()
    lf_inbound.handle_lead(None, {"phone": PHONE_A})
    assert seen["now"] is None


# ---- reconcile slot -------------------------------------------------------------------------------------------

def _slot(ghl, known=(set(), set()), outcome="processed", ingested=None):
    def ingest(body):
        (ingested if ingested is not None else []).append(body)
        return SimpleNamespace(outcome=outcome)
    return reconcile.GhlLendingFlowSlot(ACCOUNT, "lf-intake", {}, request=ghl, known=lambda leads: known,
                                        ingest=ingest, now=lambda: NOW)


def test_slot_is_a_warning_while_the_marker_is_unset():
    slot = reconcile.GhlLendingFlowSlot(ACCOUNT, " ", {}, request=_Ghl())
    report = reconcile.run_slot(slot, NOW, dry_run=False)
    assert report.warning and "not configured" in report.warning and not report.failed


def test_slot_heals_only_missing_leads_and_notes_the_delay():
    added = NOW - timedelta(hours=14)
    ingested = []
    slot = _slot(_Ghl([contact("c1", PHONE_A, added), contact("c2", PHONE_B, added)]),
                 known=({"c2"}, set()), ingested=ingested)
    report = reconcile.run_slot(slot, NOW - timedelta(hours=48), dry_run=False)
    assert (report.found, report.healed, report.notes) == (1, 1, ["lead GHL contact c1 saved, 14.0 h late"])
    assert ingested[0]["phone"] == PHONE_A
    assert "    - lead GHL contact c1 saved, 14.0 h late" in reconcile.format_summary([report], hours=48)


def test_slot_dry_run_heals_nothing():
    ingested = []
    report = reconcile.run_slot(_slot(_Ghl([contact("c1", PHONE_A, NOW)]), ingested=ingested), NOW, dry_run=True)
    assert (report.found, report.healed, ingested) == (1, 0, [])


def test_a_failed_save_is_a_heal_failure():
    report = reconcile.run_slot(_slot(_Ghl([contact("c1", PHONE_A, NOW)]), outcome="failed"), NOW, dry_run=False)
    assert report.heal_failures == 1 and report.failed


def test_a_ghl_error_fails_the_slot_with_a_safe_message():
    report = reconcile.run_slot(_slot(_Ghl(status=500)), NOW, dry_run=False)
    assert report.error == "GHL contact search failed: HTTP 500"


# ---- watchdog gap check ---------------------------------------------------------------------------------------

def test_gap_decision_alerts_only_on_a_lead_missing_past_the_grace():
    old, young = lead("c1", PHONE_A, NOW - timedelta(minutes=12)), lead("c2", PHONE_B, NOW - timedelta(minutes=3))
    assert collectors.lendingflow_gap_decision([old, young], set(), set(), NOW).ok is False
    assert collectors.lendingflow_gap_decision([young], set(), set(), NOW).ok is True
    assert collectors.lendingflow_gap_decision([old], {"c1"}, set(), NOW).ok is True


def test_gap_observation_is_inconclusive_when_ghl_fails():
    obs = collectors.lendingflow_gap_observation(NOW, account=ACCOUNT, tag="t", session_factory=None,
                                                 request=_Ghl(error=TimeoutError()))
    assert obs.ok is None and obs.detail == "inconclusive: GHL contact search request error (TimeoutError)"


@pytest.fixture
def gap_calls(monkeypatch):
    calls = []
    monkeypatch.setattr(daemon, "_lf_gap_cache", None)
    monkeypatch.setattr("src.lending.ghl_account.lending_ghl_account", lambda: ACCOUNT)
    monkeypatch.setattr(daemon, "lendingflow_gap_observation",
                        lambda now, **kw: calls.append(now) or collectors.Observation("lendingflow_gap", True, "ok"))
    return calls


def test_daemon_asks_ghl_at_most_every_15_minutes_and_reuses_the_answer(gap_calls):
    settings = SimpleNamespace(lending_reconcile_lf_ghl_tag="lf-intake")
    for minute in (0, 2, 14, 15):
        assert daemon._lendingflow_gap(NOW + timedelta(minutes=minute), settings).key == "lendingflow_gap"
    assert gap_calls == [NOW, NOW + timedelta(minutes=15)]


def test_daemon_skips_the_gap_check_off_hours_or_unconfigured(gap_calls):
    night = datetime(2026, 12, 3, 4, 0, tzinfo=timezone.utc)
    assert daemon._lendingflow_gap(night, SimpleNamespace(lending_reconcile_lf_ghl_tag="t")) is None
    assert daemon._lendingflow_gap(NOW, SimpleNamespace(lending_reconcile_lf_ghl_tag="")) is None
    assert gap_calls == []


def test_a_naive_ghl_time_is_read_as_utc():
    assert gap.parse_time("2026-12-02T16:00:00") == NOW


def test_the_receiver_drops_a_reconcile_block_from_a_delivered_body():
    from src.lending import lendingflow_webhook
    import inspect
    assert "payload.pop(RECONCILE_KEY, None)" in inspect.getsource(lendingflow_webhook.receive_lendingflow_lead)
