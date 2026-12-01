"""R1 1.8 staged intake background lookups (seam 2): the sweep, driven directly with fake ports and a fixed clock.

In-memory SQLite runs the sweep's real SQL. Prior art: ``test_enrichment.py`` (LendingFlow enrichment sweep).
"""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.orm import Session
from sqlalchemy.pool import StaticPool

from config.lending_staged_intake import DAILY_CAP, LOOKUP_MAX_ATTEMPTS
from src.lending.models import (LendingBase, LendingIntakeApplication, LendingIntakeLookup, LendingIntakeLookupCache, LendingIntakePaidCall,
                                LendingIntakeToken, LendingIntakeUpload)
from src.lending.staged_intake import sweep
from src.lending.staged_intake.ports import (ContractReading, FakeContractReader, FakeParcel, FakeSunbiz, FieldReading,
                                             LookupFailed, ParcelFacts, SunbizResult)

NOW = datetime(2026, 12, 1, 15, 0, tzinfo=timezone.utc)
ENTITIES_DDL = """CREATE TABLE lending.entities (id INTEGER PRIMARY KEY AUTOINCREMENT, name_norm TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL, state TEXT, sunbiz_status TEXT, schema_version INTEGER NOT NULL DEFAULT 1, created_at TIMESTAMP)"""
SNAPSHOTS_DDL = """CREATE TABLE sunbiz_snapshots (id INTEGER PRIMARY KEY AUTOINCREMENT, sunbiz_doc_number TEXT NOT NULL,
    scraped_at TIMESTAMP NOT NULL, raw_html TEXT, raw_jsonb TEXT NOT NULL, parser_version TEXT NOT NULL, status TEXT NOT NULL)"""
OAK = SunbizResult(standing="ACTIVE", raw_status="Active", name="OAK HOLDINGS LLC", doc_number="L23000123456",
                   filing_date="2023-03-14", officers=[{"name": "TORRES, MIKE", "title": "MGR"}])


@pytest.fixture
def engine():
    engine = create_engine("sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False})

    @event.listens_for(engine, "connect")
    def _attach(dbapi_connection, _record):
        dbapi_connection.execute("ATTACH DATABASE ':memory:' AS lending")

    with engine.begin() as conn:
        conn.execute(text(ENTITIES_DDL))
        conn.execute(text("CREATE TABLE lending.partners (id INTEGER PRIMARY KEY, name TEXT)"))
        conn.execute(text(SNAPSHOTS_DDL))
    LendingBase.metadata.create_all(engine, tables=[m.__table__ for m in (
        LendingIntakeApplication, LendingIntakeToken, LendingIntakeLookup, LendingIntakeUpload, LendingIntakePaidCall,
        LendingIntakeLookupCache)])
    yield engine
    engine.dispose()


@pytest.fixture
def ports():
    return sweep.Ports(sunbiz=FakeSunbiz({"Oak Holdings LLC": OAK}),
                       parcel=FakeParcel(ParcelFacts(year_built=1987, tax_amount=3412.0, tax_year=2025,
                                                     zoning="RS-60")),
                       contract=FakeContractReader(ContractReading({"purchase_price": FieldReading(180000, 0.9)})))


def _application(engine, *, llc="Oak Holdings LLC", address="123 Oak St, Tampa, FL 33602", kinds=("sunbiz", "parcel"),
                 upload_quarantined=False) -> int:
    with engine.begin() as conn:
        app_id = conn.execute(text(
            "INSERT INTO lending.intake_applications (stage, purpose, answers, web_lead_id, is_test, created_at, "
            "updated_at) VALUES ('stage1', 'flip', :a, 101, 0, :now, :now) RETURNING id"),
            {"a": json.dumps({"llc_name": llc, "property_address": address}), "now": NOW}).scalar_one()
        for kind in kinds:
            result = None
            if kind == "contract":
                upload_id = conn.execute(text(
                    "INSERT INTO lending.intake_uploads (application_id, original_name, stored_path, content_type, "
                    "size_bytes, quarantine_status, created_at) VALUES (:app, 'c.pdf', '/tmp/c.pdf', "
                    "'application/pdf', 10, :q, :now) RETURNING id"),
                    {"app": app_id, "q": "quarantined" if upload_quarantined else None, "now": NOW}).scalar_one()
                result = json.dumps({"upload_id": upload_id})
            conn.execute(text("INSERT INTO lending.intake_lookups (application_id, kind, status, attempts, result, "
                              "updated_at) VALUES (:app, :kind, 'pending', 0, :r, :now)"),
                         {"app": app_id, "kind": kind, "r": result, "now": NOW})
    return int(app_id)


def _lookups(engine, app_id: int = 1) -> dict[str, dict]:
    with engine.connect() as conn:
        rows = conn.execute(text("SELECT * FROM lending.intake_lookups WHERE application_id = :a"),
                            {"a": app_id}).mappings().all()
    return {row["kind"]: {**row, "result": json.loads(row["result"]) if row["result"] else None} for row in rows}


def _run(engine, ports, *, now=NOW, parcel_enabled=True, posted=None) -> int:
    posts = posted if posted is not None else []
    with Session(engine) as db:
        return sweep.run_sweep(db, ports=ports, now=now, parcel_enabled=parcel_enabled, post=posts.append)


def test_pending_lookups_are_filled_and_sunbiz_attaches_to_the_entity(engine, ports) -> None:
    _application(engine)
    posted: list[str] = []
    assert _run(engine, ports, posted=posted) == 2
    lookups = _lookups(engine)
    assert lookups["sunbiz"]["status"] == "ready" and lookups["sunbiz"]["result"]["standing"] == "ACTIVE"
    assert lookups["sunbiz"]["result"]["doc_number"] == "L23000123456"
    assert lookups["parcel"]["result"] == {"year_built": 1987, "tax_amount": 3412.0, "tax_year": 2025,
                                           "zoning": "RS-60", "found": True}
    with engine.connect() as conn:
        entity = conn.execute(text("SELECT name, sunbiz_status FROM lending.entities")).mappings().one()
    assert entity["sunbiz_status"] == "ACTIVE" and entity["name"] == "Oak Holdings LLC"
    assert len(posted) == 1 and "ACTIVE" in posted[0] and "application 1" in posted[0]
    assert _run(engine, ports) == 0  # nothing left to do


def test_an_unknown_llc_is_not_found_not_a_failure(engine, ports) -> None:
    _application(engine, llc="Oak Holdngs LLC", kinds=("sunbiz",))
    _run(engine, ports)
    sunbiz = _lookups(engine)["sunbiz"]
    assert sunbiz["status"] == "ready" and sunbiz["result"]["standing"] == "NOT_FOUND"


def test_a_failing_lookup_backs_off_and_stops_after_the_last_attempt(engine, ports) -> None:
    ports.sunbiz.error = LookupFailed("timeout")
    _application(engine, kinds=("sunbiz",))
    _run(engine, ports)
    row = _lookups(engine)["sunbiz"]
    assert row["status"] == "failed" and row["attempts"] == 1 and row["last_error"] == "timeout"
    assert _run(engine, ports, now=NOW + timedelta(seconds=30)) == 0  # still backing off
    now = NOW
    for _ in range(LOOKUP_MAX_ATTEMPTS - 1):
        now += timedelta(hours=1)
        _run(engine, ports, now=now)
    assert _lookups(engine)["sunbiz"]["attempts"] == LOOKUP_MAX_ATTEMPTS
    assert _run(engine, ports, now=now + timedelta(days=1)) == 0
    assert len(ports.sunbiz.calls) == LOOKUP_MAX_ATTEMPTS


def test_an_unexpected_error_is_a_failed_attempt_too(engine, ports) -> None:
    ports.parcel.error = RuntimeError("boom")
    _application(engine, kinds=("parcel",))
    _run(engine, ports)
    assert _lookups(engine)["parcel"]["status"] == "failed"
    assert _lookups(engine)["parcel"]["last_error"] == "RuntimeError"


def test_a_claimed_row_is_not_run_twice_and_a_stale_claim_is_recovered(engine, ports) -> None:
    _application(engine, kinds=("sunbiz",))
    with engine.begin() as conn:
        conn.execute(text("UPDATE lending.intake_lookups SET status = 'running', claimed_at = :t, attempts = 1"),
                     {"t": NOW - timedelta(minutes=2)})
    assert _run(engine, ports) == 0 and ports.sunbiz.calls == []
    assert _run(engine, ports, now=NOW + timedelta(minutes=30)) == 1
    assert _lookups(engine)["sunbiz"]["status"] == "ready"


def test_a_run_that_crashed_on_its_last_attempt_is_closed_not_retried_forever(engine, ports) -> None:
    _application(engine, kinds=("sunbiz",))
    with engine.begin() as conn:
        conn.execute(text("UPDATE lending.intake_lookups SET status = 'running', claimed_at = :t, attempts = :n"),
                     {"t": NOW - timedelta(hours=1), "n": LOOKUP_MAX_ATTEMPTS})
    assert _run(engine, ports) == 0 and ports.sunbiz.calls == []
    row = _lookups(engine)["sunbiz"]
    assert row["status"] == "failed" and row["last_error"] == "abandoned mid-run"


def test_parcel_lookup_off_means_no_call(engine, ports) -> None:
    _application(engine, kinds=("parcel",))
    _run(engine, ports, parcel_enabled=False)
    parcel = _lookups(engine)["parcel"]
    assert parcel["status"] == "skipped" and parcel["result"] == {"reason": "parcel lookup off"}
    assert ports.parcel.calls == []


def test_the_daily_cap_holds_paid_calls_until_tomorrow(engine, ports, monkeypatch) -> None:
    monkeypatch.setitem(DAILY_CAP, "parcel", 1)
    _application(engine, kinds=("parcel",), address="1 First St, Tampa, FL")
    _application(engine, kinds=("parcel",), address="2 Second St, Tampa, FL")
    _run(engine, ports)
    assert ports.parcel.calls == ["1 First St, Tampa, FL"]
    second = _lookups(engine, 2)["parcel"]
    assert second["status"] == "pending" and second["attempts"] == 0
    assert _run(engine, ports, now=NOW + timedelta(hours=1)) == 0
    _run(engine, ports, now=NOW + timedelta(days=1))
    assert ports.parcel.calls == ["1 First St, Tampa, FL", "2 Second St, Tampa, FL"]


def test_no_parcel_provider_means_skipped(engine, ports) -> None:
    ports.parcel = None
    _application(engine, kinds=("parcel",))
    _run(engine, ports, parcel_enabled=True)
    assert _lookups(engine)["parcel"]["status"] == "skipped"


def test_a_replaced_contract_still_counts_its_paid_call(engine, ports, monkeypatch) -> None:
    from src.lending.staged_intake import service
    from src.lending.staged_intake.uploads import StoredContract

    monkeypatch.setitem(DAILY_CAP, "contract", 1)
    app_id = _application(engine, kinds=("contract",))
    _run(engine, ports)
    with Session(engine) as db:
        service._queue_contract(db, app_id, StoredContract(upload_id=1, quarantine_reasons=()), NOW)
        db.commit()
    assert _lookups(engine)["contract"]["status"] == "pending"
    _run(engine, ports, now=NOW + timedelta(minutes=5))
    assert len(ports.contract.calls) == 1 and _lookups(engine)["contract"]["status"] == "pending"


def test_a_contract_replaced_while_the_old_one_is_read_is_queued_and_the_old_reading_dropped(engine, ports) -> None:
    from src.lending.staged_intake import service
    from src.lending.staged_intake.uploads import StoredContract

    app_id = _application(engine, kinds=("contract",))

    class ReplacedMidRead(FakeContractReader):
        def read(self, stored_path, content_type):
            with Session(engine) as db:  # the buyer uploads a new contract between claim and completion
                service._queue_contract(db, app_id, StoredContract(upload_id=2, quarantine_reasons=()), NOW)
                db.commit()
            return super().read(stored_path, content_type)

    ports.contract = ReplacedMidRead(ContractReading({"purchase_price": FieldReading(111000, 0.9)}))
    _run(engine, ports)
    contract = _lookups(engine)["contract"]
    assert contract["status"] == "pending" and contract["result"] == {"upload_id": 2}


def test_a_quarantined_contract_is_never_read(engine, ports) -> None:
    _application(engine, kinds=("contract",), upload_quarantined=True)
    _run(engine, ports)
    assert ports.contract.calls == [] and _lookups(engine)["contract"]["status"] == "skipped"


def test_a_clean_contract_is_read(engine, ports) -> None:
    _application(engine, kinds=("contract",))
    _run(engine, ports)
    contract = _lookups(engine)["contract"]
    assert contract["status"] == "ready" and contract["live_call_at"] is not None
    assert contract["result"] == {"purchase_price": {"value": 180000, "confidence": 0.9}}


def test_a_cached_sunbiz_answer_skips_the_live_search(engine, ports) -> None:
    _application(engine, kinds=("sunbiz",))
    _run(engine, ports)
    _application(engine, llc="OAK HOLDINGS, LLC.", kinds=("sunbiz",))
    _run(engine, ports)
    assert ports.sunbiz.calls == ["Oak Holdings LLC"]
    assert _lookups(engine, 2)["sunbiz"]["result"]["standing"] == "ACTIVE"


def test_an_old_cache_entry_is_looked_up_again(engine, ports) -> None:
    _application(engine, kinds=("sunbiz",))
    _run(engine, ports)
    _application(engine, kinds=("sunbiz",))
    _run(engine, ports, now=NOW + timedelta(days=31))
    assert ports.sunbiz.calls == ["Oak Holdings LLC", "Oak Holdings LLC"]


def test_a_failed_slack_post_never_fails_the_lookup(engine, ports) -> None:
    _application(engine, kinds=("sunbiz",))

    def broken(_message: str) -> bool:
        raise RuntimeError("slack down")

    with Session(engine) as db:
        sweep.run_sweep(db, ports=ports, now=NOW, parcel_enabled=True, post=broken)
    assert _lookups(engine)["sunbiz"]["status"] == "ready"


# -- GHL deal-details note --------------------------------------------------------------------------

def _completed(engine, *, contact_id="ghl-c-1", ghl_status="synced", stage2_at=NOW) -> int:
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE IF NOT EXISTS lending.web_leads (id INTEGER PRIMARY KEY, ghl_contact_id TEXT, "
                          "ghl_status TEXT)"))
        conn.execute(text("INSERT INTO lending.web_leads (id, ghl_contact_id, ghl_status) VALUES (101, :c, :s)"),
                     {"c": contact_id, "s": ghl_status})
        app_id = conn.execute(text(
            "INSERT INTO lending.intake_applications (stage, purpose, loan_type, answers, web_lead_id, is_test, "
            "stage2_at, created_at, updated_at) VALUES ('stage2', 'flip', 'FIX_AND_FLIP', :a, 101, 0, :done, :now, "
            ":now) RETURNING id"),
            {"a": json.dumps({"name": "Mike Torres", "phone": "+18135550142", "llc_name": "Oak Holdings LLC",
                              "property_address": "123 Oak St, Tampa, FL 33602", "purchase_price": 180000,
                              "rehab_budget": 45000, "arv": 300000, "exit_plan": "sell"}),
             "done": stage2_at, "now": NOW}).scalar_one()
        conn.execute(text("INSERT INTO lending.intake_lookups (application_id, kind, status, attempts, updated_at) "
                          "VALUES (:app, 'ghl_note', 'pending', 0, :now)"), {"app": app_id, "now": NOW})
    return int(app_id)


def test_the_deal_details_note_goes_on_the_leads_ghl_contact(engine, ports) -> None:
    from src.lending.staged_intake.ports import FakeDealNote

    ports.ghl_note = FakeDealNote()
    _completed(engine)
    _run(engine, ports)
    [(contact, body)] = ports.ghl_note.posted
    assert contact == "ghl-c-1" and _lookups(engine)["ghl_note"]["status"] == "ready"
    for line in ("Online application 1: deal details from the borrower.", "Loan for: Fix and flip (FIX_AND_FLIP).", "Property: 123 Oak St, Tampa, FL 33602.",
                 "LLC: Oak Holdings LLC (Sunbiz: not checked yet).", "Purchase price: $180,000",
                 "Rehab budget: $45,000", "After-repair value (ARV): $300,000", "Exit plan: Sell it"):
        assert line in body, line
    assert "5550142" not in body and "Mike Torres" not in body


def test_the_note_waits_for_the_lead_to_reach_ghl_without_using_attempts(engine, ports) -> None:
    from src.lending.staged_intake.ports import FakeDealNote

    ports.ghl_note = FakeDealNote()
    _completed(engine, contact_id=None, ghl_status="pending")
    _run(engine, ports)
    note = _lookups(engine)["ghl_note"]
    assert ports.ghl_note.posted == [] and note["status"] == "pending" and note["attempts"] == 0
    assert note["next_attempt_at"] is not None


def test_the_note_is_skipped_for_a_lead_never_sent_to_ghl_or_given_up_on(engine, ports) -> None:
    from src.lending.staged_intake.ports import FakeDealNote

    ports.ghl_note = FakeDealNote()
    _completed(engine, contact_id=None, ghl_status="excluded")
    _run(engine, ports)
    assert _lookups(engine)["ghl_note"]["result"] == {"reason": "lead not sent to GHL"}
    with engine.begin() as conn:
        conn.execute(text("UPDATE lending.intake_lookups SET status = 'pending'"))
        conn.execute(text("UPDATE lending.web_leads SET ghl_status = 'failed'"))
    _run(engine, ports, now=NOW + timedelta(hours=73))
    assert _lookups(engine)["ghl_note"]["result"] == {"reason": "lead never reached GHL"}
    assert ports.ghl_note.posted == []


def test_a_refused_note_is_retried_with_backoff(engine, ports) -> None:
    from src.lending.staged_intake.ports import FakeDealNote

    ports.ghl_note = FakeDealNote(error=LookupFailed("note: HTTP 500"))
    _completed(engine)
    _run(engine, ports)
    note = _lookups(engine)["ghl_note"]
    assert note["status"] == "failed" and note["last_error"] == "note: HTTP 500" and note["attempts"] == 1


def test_without_ghl_configured_the_note_is_skipped(engine, ports) -> None:
    _completed(engine)
    _run(engine, ports)
    assert _lookups(engine)["ghl_note"]["result"] == {"reason": "GHL not configured"}


def test_an_excluded_application_runs_no_lookup(engine, ports) -> None:
    app_id = _application(engine, kinds=("contract", "sunbiz"))
    with engine.begin() as conn:
        conn.execute(text("UPDATE lending.intake_applications SET stage = 'excluded' WHERE id = :id"), {"id": app_id})
    _run(engine, ports)
    lookups = _lookups(engine, app_id)
    assert ports.contract.calls == [] and ports.sunbiz.calls == []
    assert {kind: row["result"] for kind, row in lookups.items()} == {
        "contract": {"reason": "application excluded"}, "sunbiz": {"reason": "application excluded"}}


def test_an_application_excluded_after_the_claim_makes_no_paid_call(engine, ports) -> None:
    first = _application(engine, kinds=("sunbiz",))
    second = _application(engine, kinds=("contract",))

    class ExcludesTheOtherApplication(FakeSunbiz):
        def lookup(self, llc_name):  # runs first in the batch: the buyer answers owner-occupied meanwhile
            with engine.begin() as conn:
                conn.execute(text("UPDATE lending.intake_applications SET stage = 'excluded' WHERE id = :id"),
                             {"id": second})
            return super().lookup(llc_name)

    ports.sunbiz = ExcludesTheOtherApplication({"Oak Holdings LLC": OAK})
    _run(engine, ports)
    assert _lookups(engine, first)["sunbiz"]["status"] == "ready"
    assert ports.contract.calls == [] and _lookups(engine, second)["contract"]["result"] == {
        "reason": "application excluded"}
    with engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM lending.intake_paid_calls")).scalar() == 0


# --------------------------------------------------------------------------- FA's own Sunbiz scrapes (D7)

def _stored_scrape(engine, *, name="Florida Limited Liability Company OAK HOLDINGS, LLC", status="ok",
                   entity_status="ACTIVE", scraped_at=NOW - timedelta(days=10), doc="L23000999999") -> None:
    data = {"doc_number": doc, "name": name, "entity_status": entity_status, "formation_date": "2023-03-14",
            "managing_members": [{"name": "TORRES, MIKE", "role": "MGR", "title": "Manager"}], "officers": [],
            "status": status}
    with engine.begin() as conn:
        conn.execute(text("INSERT INTO sunbiz_snapshots (sunbiz_doc_number, scraped_at, raw_jsonb, parser_version, "
                          "status) VALUES (:doc, :at, :data, 'sunbiz-parser/1.0.0', :status)"),
                     {"doc": doc, "at": scraped_at, "data": json.dumps(data), "status": status})


def test_a_recent_stored_scrape_answers_without_the_live_search(engine, ports) -> None:
    _stored_scrape(engine)
    _application(engine, kinds=("sunbiz",))
    _run(engine, ports)
    assert ports.sunbiz.calls == []
    result = _lookups(engine)["sunbiz"]["result"]
    assert result["standing"] == "ACTIVE" and result["name"] == "OAK HOLDINGS, LLC"
    assert result["doc_number"] == "L23000999999" and result["filing_date"] == "2023-03-14"
    assert result["officers"] == [{"name": "TORRES, MIKE", "title": "Manager"}]


def test_a_stored_inactive_entity_is_inactive(engine, ports) -> None:
    _stored_scrape(engine, entity_status="INACTIVE")
    _application(engine, kinds=("sunbiz",))
    _run(engine, ports)
    assert ports.sunbiz.calls == []
    assert _lookups(engine)["sunbiz"]["result"]["standing"] == "INACTIVE"


@pytest.mark.parametrize("scrape", [
    {"scraped_at": NOW - timedelta(days=181)},                                   # too old
    {"name": "Florida Limited Liability Company OAK HOLDINGS GROUP, LLC"},       # another entity
    {"status": "parser_failed"},                                                 # unreadable scrape
])
def test_no_usable_stored_scrape_falls_back_to_the_live_search(engine, ports, scrape) -> None:
    _stored_scrape(engine, **scrape)
    _application(engine, kinds=("sunbiz",))
    _run(engine, ports)
    assert ports.sunbiz.calls == ["Oak Holdings LLC"]
    assert _lookups(engine)["sunbiz"]["result"]["doc_number"] == "L23000123456"


def test_a_former_name_of_a_renamed_company_falls_back_to_the_live_search(engine, ports) -> None:
    _stored_scrape(engine, scraped_at=NOW - timedelta(days=20))
    _stored_scrape(engine, name="Florida Limited Liability Company OAK RENAMED, LLC", entity_status="INACTIVE",
                   scraped_at=NOW - timedelta(days=5))
    _application(engine, kinds=("sunbiz",))
    _run(engine, ports)
    assert ports.sunbiz.calls == ["Oak Holdings LLC"]


def test_a_stored_answer_is_not_reused_past_the_snapshot_age_limit(engine, ports) -> None:
    _stored_scrape(engine, scraped_at=NOW - timedelta(days=179))
    _application(engine, kinds=("sunbiz",))
    _run(engine, ports)
    assert ports.sunbiz.calls == []
    _application(engine, kinds=("sunbiz",))
    _run(engine, ports, now=NOW + timedelta(days=2))
    assert ports.sunbiz.calls == ["Oak Holdings LLC"]


def test_a_punctuated_legal_suffix_still_matches_the_stored_scrape(engine, ports) -> None:
    _stored_scrape(engine, name="Florida Limited Liability Company OAK HOLDINGS L.L.C.")
    _application(engine, llc="Oak Holdings LLC", kinds=("sunbiz",))
    _run(engine, ports)
    assert ports.sunbiz.calls == []
    assert _lookups(engine)["sunbiz"]["result"]["standing"] == "ACTIVE"
