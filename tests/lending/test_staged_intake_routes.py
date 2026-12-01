"""R1 1.8 staged intake through its HTTP routes (seam 1), without the shared database, GHL, Slack or Redis.

In-memory SQLite with an attached ``lending`` schema runs the module's real SQL; the lead writer, the resume-link
notifier and the background delivery are fakes. Prior art: ``test_partner_door.py``.
"""
from __future__ import annotations

import io
import json
import logging
import re
from datetime import datetime, timedelta, timezone

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event, text
from sqlalchemy.orm import Session
from sqlalchemy.pool import StaticPool

from config.lending_web import SMS_CONSENT_TEXT
from config.settings import get_settings
from src.api import lending_intake_router, lending_partner_router
from src.lending import partners
from src.lending.db import get_lending_db
from src.lending.models import (LendingBase, LendingIntakeApplication, LendingIntakeLookup, LendingIntakeLookupCache, LendingIntakePaidCall,
                                LendingIntakeToken, LendingIntakeUpload)
from src.lending.staged_intake import service
from src.lending.staged_intake.ports import ContractReading, FakeLeadWriter, FakeNotifier, FieldReading
from tests.lending.packaging.pdf_fixtures import build_pdf, lines

PARTNERS_DDL = """CREATE TABLE lending.partners (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, company TEXT,
    partner_type TEXT NOT NULL, phone TEXT, email TEXT, states TEXT, agreement_status TEXT NOT NULL DEFAULT 'pending',
    referral_terms TEXT, sms_consent BOOLEAN NOT NULL DEFAULT 0, active BOOLEAN NOT NULL DEFAULT 1, created_by TEXT,
    token_hash TEXT NOT NULL UNIQUE, token_revoked_at TIMESTAMP, is_test BOOLEAN NOT NULL DEFAULT 0,
    created_at TIMESTAMP, updated_at TIMESTAMP)"""
INTAKE_TABLES = [m.__table__ for m in (LendingIntakeApplication, LendingIntakeToken, LendingIntakeLookup, LendingIntakePaidCall,
                                       LendingIntakeUpload, LendingIntakeLookupCache)]

STAGE1 = {
    "name": "Mike Torres", "phone": "(813) 555-0142", "email": "Mike@Example.com",
    "property_address": "123 Oak St, Tampa, FL 33602", "purpose": "flip", "llc_name": "Oak Holdings LLC",
    "occupancy": "no", "sms_consent": "yes", "call_consent": "yes",
}
PDF = build_pdf(lines("AS IS RESIDENTIAL CONTRACT FOR SALE AND PURCHASE", "Purchase price $180,000"))


@pytest.fixture
def engine():
    engine = create_engine("sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False})

    @event.listens_for(engine, "connect")
    def _attach(dbapi_connection, _record):
        dbapi_connection.execute("ATTACH DATABASE ':memory:' AS lending")

    with engine.begin() as conn:
        conn.execute(text(PARTNERS_DDL))
    LendingBase.metadata.create_all(engine, tables=INTAKE_TABLES)
    yield engine
    engine.dispose()


@pytest.fixture
def settings(monkeypatch, tmp_path):
    current = get_settings()
    monkeypatch.setattr(current, "lending_staged_intake_enabled", True)
    monkeypatch.setattr(current, "lending_partner_consent_text", "I have the borrower's permission.")
    monkeypatch.setattr(current, "lending_intake_upload_dir", str(tmp_path / "intake"))
    monkeypatch.setattr(current, "lending_intake_link_base_url", "https://api.example.test")
    return current


@pytest.fixture
def client(engine, settings, monkeypatch):
    app = FastAPI()
    app.include_router(lending_intake_router.router)
    app.include_router(lending_partner_router.router)

    def _db():
        session = Session(engine)
        try:
            yield session
        finally:
            session.close()

    app.dependency_overrides[get_lending_db] = _db
    writer, notifier, delivered = FakeLeadWriter(), FakeNotifier(), []
    monkeypatch.setattr(lending_intake_router, "lead_writer", lambda: writer)
    monkeypatch.setattr(lending_intake_router, "resume_notifier", lambda: notifier)
    monkeypatch.setattr(lending_intake_router, "deliver_in_background", delivered.append)
    monkeypatch.setattr(lending_intake_router, "send_alerts_in_background", lambda *a, **k: None)
    monkeypatch.setattr(lending_intake_router, "enforce_or_429", lambda *a, **k: None)
    monkeypatch.setattr(lending_partner_router, "enforce_or_429", lambda *a, **k: None)
    test_client = TestClient(app)
    test_client.writer, test_client.notifier, test_client.delivered = writer, notifier, delivered
    return test_client


def _rows(engine, table: str) -> list[dict]:
    with engine.connect() as conn:
        return [dict(row) for row in conn.execute(text(f"SELECT * FROM lending.{table} ORDER BY 1")).mappings()]


def _answers(engine, app_id: int = 1) -> dict:
    return json.loads(_rows(engine, "intake_applications")[app_id - 1]["answers"])


def _hidden(page: str, name: str) -> str:
    return re.search(rf'name="{name}" value="([^"]+)"', page).group(1)


def _stage1(client, data=None, files=None):
    return client.post("/api/lending/apply", data=data or STAGE1, files=files)


def _partner(engine) -> tuple[int, str]:
    with Session(engine) as db:
        partner_id, token = partners.create_partner(db, name="Maria Lopez", partner_type="wholesaler",
                                                    company="Sunshine Deals LLC", agreement_status="signed")
        db.commit()
    return partner_id, token


# -- Stage 1 ----------------------------------------------------------------------------------------

def test_stage1_page_shows_the_short_form_and_the_consent_wording(client) -> None:
    page = client.get("/api/lending/apply")
    assert page.status_code == 200
    for name in ("name", "phone", "email", "property_address", "purpose", "llc_name", "occupancy", "contract",
                 "sms_consent", "call_consent", "ai_call_consent", "deal_drop_optin", "company_website"):
        assert f'name="{name}"' in page.text
    assert "loan_amount" not in page.text and "credit_band" not in page.text
    assert "operated by HEU AI LLC" in page.text
    assert 'href="https://nextdeallending.com/privacy/"' in page.text
    assert 'href="https://nextdeallending.com/terms/"' in page.text


def test_stage1_with_only_the_required_fields_creates_one_lead_and_stores_unknowns_as_none(engine, client) -> None:
    page = _stage1(client, {"name": "Mike Torres", "phone": "813-555-0142", "property_address": "123 Oak St Tampa",
                            "purpose": "ground_up", "occupancy": "no"})
    assert page.status_code == 200 and 'name="session"' in page.text
    app = _rows(engine, "intake_applications")[0]
    assert app["stage"] == "stage1" and app["purpose"] == "ground_up" and app["web_lead_id"] == 101
    answers = _answers(engine)
    assert answers["email"] is None and answers["llc_name"] is None and answers["phone"] == "+18135550142"
    lead = client.writer.created[0]
    assert lead.phone == "+18135550142" and lead.deal_type == "Ground-up construction"
    assert lead.property_address == "123 Oak St Tampa" and lead.loan_amount is None and not lead.sms_consent
    assert client.delivered == [101]
    kinds = {row["kind"]: row["status"] for row in _rows(engine, "intake_lookups")}
    assert kinds == {"parcel": "pending"}  # no LLC name, no contract: no Sunbiz or contract lookup


def test_stage1_carries_the_consent_boxes_with_their_wording_and_queues_sunbiz(engine, client) -> None:
    _stage1(client)
    lead = client.writer.created[0]
    assert lead.sms_consent and lead.call_consent and not lead.ai_call_consent and not lead.deal_drop_optin
    assert lead.consent_text == SMS_CONSENT_TEXT and lead.email == "mike@example.com"
    assert lead.property_state == "FL"
    assert {row["kind"] for row in _rows(engine, "intake_lookups")} == {"sunbiz", "parcel"}


@pytest.mark.parametrize("missing", ["name", "phone", "property_address", "purpose", "occupancy"])
def test_a_missing_required_answer_reshows_the_form_with_the_error(engine, client, missing) -> None:
    data = {k: v for k, v in STAGE1.items() if k != missing}
    page = _stage1(client, data)
    assert page.status_code == 400 and 'class="errors"' in page.text
    assert 'value="Mike Torres"' in page.text or missing == "name"
    assert _rows(engine, "intake_applications") == [] and client.writer.created == []


def test_owner_occupied_is_saved_stopped_and_never_looked_up(engine, client) -> None:
    page = _stage1(client, {**STAGE1, "occupancy": "yes"},
                   files={"contract": ("contract.pdf", io.BytesIO(PDF), "application/pdf")})
    assert "business-purpose loans" in page.text and 'name="session"' not in page.text
    assert client.writer.created[0].occupancy == "owner_occupied"
    assert client.delivered == []
    assert _rows(engine, "intake_applications")[0]["stage"] == "excluded"
    assert _rows(engine, "intake_lookups") == [] and _rows(engine, "intake_uploads") == []


def test_the_thank_you_page_promises_contact_only_when_the_lead_will_be_contacted(engine, client) -> None:
    session = _hidden(_stage1(client, {**STAGE1, "sms_consent": "", "call_consent": ""}).text, "session")
    page = client.post("/api/lending/apply/stage2", data={"session": session, "action": "submit"})
    assert "We received your details" in page.text and "in touch" not in page.text
    session = _hidden(_stage1(client, {**STAGE1, "phone": "813-555-0199"}).text, "session")
    page = client.post("/api/lending/apply/stage2", data={"session": session, "action": "submit"})
    assert "in touch" in page.text


def test_a_heic_contract_is_refused_and_the_page_asks_for_pdf_or_photo(engine, client) -> None:
    page = _stage1(client, files={"contract": ("c.heic", io.BytesIO(b"heic"), "image/heic")})
    assert page.status_code == 400 and "PDF, JPG or PNG" in page.text
    assert 'accept=".pdf,.jpg,.jpeg,.png"' in client.get("/api/lending/apply").text


def test_honeypot_drops_the_submission(engine, client) -> None:
    page = _stage1(client, {**STAGE1, "company_website": "http://spam"})
    assert page.status_code == 200 and _rows(engine, "intake_applications") == [] and client.writer.created == []


def test_a_repeat_inside_the_dedup_window_links_to_the_stored_lead_in_a_new_application(engine, client,
                                                                                         monkeypatch) -> None:
    writer = FakeLeadWriter(duplicate=True)
    monkeypatch.setattr(lending_intake_router, "lead_writer", lambda: writer)
    _stage1(client)
    _stage1(client, {**STAGE1, "email": ""})
    apps = _rows(engine, "intake_applications")
    assert len(apps) == 2 and {app["web_lead_id"] for app in apps} == {101} and client.delivered == [101]
    assert _answers(engine, 1)["email"] == "mike@example.com"


def test_a_repeat_with_the_same_phone_never_opens_the_earlier_application(engine, client, monkeypatch) -> None:
    writer = FakeLeadWriter(duplicate=True)
    monkeypatch.setattr(lending_intake_router, "lead_writer", lambda: writer)
    first = _hidden(_stage1(client).text, "session")
    client.post("/api/lending/apply/stage2", data={"session": first, "action": "save", "purchase_price": "180000"})
    page = _stage1(client, {**STAGE1, "name": "Someone Else", "email": "other@example.com"})
    second = _hidden(page.text, "session")
    assert second != first and "180,000" not in page.text
    client.post("/api/lending/apply/stage2", data={"session": second, "action": "save", "purchase_price": "1"})
    assert _answers(engine, 1)["purchase_price"] == 180000 and _answers(engine, 1)["name"] != "Someone Else"


def test_contract_upload_is_stored_scanned_and_queued_for_reading(engine, client) -> None:
    _stage1(client, files={"contract": ("contract.pdf", io.BytesIO(PDF), "application/pdf")})
    upload = _rows(engine, "intake_uploads")[0]
    assert upload["quarantine_status"] is None, upload["quarantine_reason"]
    assert upload["size_bytes"] == len(PDF)
    assert "contract" in {row["kind"] for row in _rows(engine, "intake_lookups")}


def test_a_contract_with_hidden_instructions_is_quarantined_and_never_queued(engine, client, monkeypatch) -> None:
    from src.lending.staged_intake import uploads

    monkeypatch.setattr(uploads, "injection_reasons", lambda path: ("instruction phrase: 'ignore previous'",))
    _stage1(client, files={"contract": ("contract.pdf", io.BytesIO(PDF), "application/pdf")})
    assert _rows(engine, "intake_uploads")[0]["quarantine_status"] == "quarantined"
    contract = [row for row in _rows(engine, "intake_lookups") if row["kind"] == "contract"]
    assert contract[0]["status"] == "skipped"


@pytest.mark.parametrize("name,ctype,size", [("contract.exe", "application/octet-stream", 10),
                                             ("big.pdf", "application/pdf", 15 * 1024 * 1024 + 1)])
def test_bad_uploads_are_refused(engine, client, name, ctype, size) -> None:
    data = PDF + b"0" * max(0, size - len(PDF))
    page = _stage1(client, files={"contract": (name, io.BytesIO(data), ctype)})
    assert page.status_code == 400 and _rows(engine, "intake_applications") == []


def test_feature_off_shows_the_unavailable_page(client, settings) -> None:
    settings.lending_staged_intake_enabled = False
    assert client.get("/api/lending/apply").status_code == 404
    assert _stage1(client).status_code == 404


# -- Stage 2 ----------------------------------------------------------------------------------------

@pytest.mark.parametrize("purpose,present,absent", [
    ("flip", ["rehab_budget", "arv", "exit_plan"], ["build_budget", "refi_kind"]),
    ("ground_up", ["build_budget", "plans_status", "permits_status"], ["rehab_budget", "refi_kind"]),
    ("refi", ["refi_kind", "payoff_amount", "monthly_rent"], ["rehab_budget", "build_budget"]),
    ("other", ["notes", "loan_amount"], ["rehab_budget", "refi_kind"]),
])
def test_stage2_asks_the_questions_for_the_purpose(client, purpose, present, absent) -> None:
    page = _stage1(client, {**STAGE1, "purpose": purpose})
    for name in present:
        assert f'name="{name}"' in page.text
    for name in absent:
        assert f'name="{name}"' not in page.text


@pytest.mark.parametrize("refi_kind,loan_type", [("rental", "DSCR_RENTAL"), ("in_progress", "BRIDGE")])
def test_refinance_maps_to_dscr_or_bridge(engine, client, refi_kind, loan_type) -> None:
    session = _hidden(_stage1(client, {**STAGE1, "purpose": "refi"}).text, "session")
    page = client.post("/api/lending/apply/stage2", data={"session": session, "action": "submit",
                                                           "refi_kind": refi_kind, "payoff_amount": "$150,000"})
    assert page.status_code == 200
    app = _rows(engine, "intake_applications")[0]
    assert app["stage"] == "stage2" and app["refi_kind"] == refi_kind
    assert service.loan_type_of(app["purpose"], app["refi_kind"]).value == loan_type
    assert _answers(engine)["payoff_amount"] == 150000 and app["loan_type"] == loan_type


def test_refinance_rent_and_remaining_budget_belong_to_their_kind(client) -> None:
    page = _stage1(client, {**STAGE1, "purpose": "refi"}).text
    assert 'data-refi-kind="rental"' in page and 'data-refi-kind="in_progress"' in page


def test_refinance_without_its_kind_is_refused(engine, client) -> None:
    session = _hidden(_stage1(client, {**STAGE1, "purpose": "refi"}).text, "session")
    page = client.post("/api/lending/apply/stage2", data={"session": session, "action": "submit"})
    assert page.status_code == 400 and _rows(engine, "intake_applications")[0]["stage"] == "stage1"


def test_stage2_answers_are_merged_into_the_lead(engine, client) -> None:
    session = _hidden(_stage1(client).text, "session")
    client.post("/api/lending/apply/stage2", data={"session": session, "action": "submit", "loan_amount": "250k",
                                                   "credit_band": "680-719", "completed_projects": "4",
                                                   "purchase_price": "180000", "arv": "320,000"})
    lead_id, merged = client.writer.merged[0]
    assert lead_id == 101 and merged.loan_amount == 250000 and merged.credit_band == "680-719"
    assert merged.completed_projects_3y == "4"
    answers = _answers(engine)
    assert answers["arv"] == 320000 and answers["purchase_price"] == 180000
    assert client.delivered == [101, 101]
    assert {row["kind"]: row["status"] for row in _rows(engine, "intake_lookups")}["ghl_note"] == "pending"


def test_a_saved_but_unsubmitted_stage2_queues_no_ghl_note(engine, client) -> None:
    session = _hidden(_stage1(client).text, "session")
    client.post("/api/lending/apply/stage2", data={"session": session, "action": "save", "purchase_price": "180000"})
    assert "ghl_note" not in {row["kind"] for row in _rows(engine, "intake_lookups")}


def test_a_bad_money_value_reshows_stage2(engine, client) -> None:
    session = _hidden(_stage1(client).text, "session")
    page = client.post("/api/lending/apply/stage2", data={"session": session, "action": "submit", "arv": "lots"})
    assert page.status_code == 400 and 'class="errors"' in page.text


def test_stage2_needs_a_live_session_token(engine, client) -> None:
    _stage1(client)
    assert client.post("/api/lending/apply/stage2", data={"session": "made-up", "action": "submit"}).status_code == 404


def test_contract_suggestions_prefill_only_empty_fields(engine, client) -> None:
    session = _hidden(_stage1(client).text, "session")
    client.post("/api/lending/apply/stage2", data={"session": session, "action": "save", "earnest_money": "7000"})
    reading = ContractReading({"purchase_price": FieldReading(180000, 0.9), "earnest_money": FieldReading(5000, 0.8),
                               "property_address": FieldReading("999 Other Rd", 0.95)})
    with engine.begin() as conn:
        conn.execute(text("INSERT INTO lending.intake_lookups (application_id, kind, status, attempts, result, "
                          "updated_at) VALUES (1, 'contract', 'ready', 1, :r, :now)"),
                     {"r": json.dumps(reading.to_json()), "now": datetime.now(timezone.utc)})
    page = client.post("/api/lending/apply/stage2", data={"session": session, "action": "refresh",
                                                          "earnest_money": "7000"})
    assert 'name="purchase_price" value="$180,000"' in page.text and "From your contract" in page.text
    assert 'name="earnest_money" value="$7,000"' in page.text
    assert "999 Other Rd" in page.text  # the contract's address differs from the typed one: shown for checking
    assert _answers(engine)["purchase_price"] is None  # a suggestion is shown, never saved until the borrower submits


# -- save and resume --------------------------------------------------------------------------------

def _save(client, data=None) -> str:
    session = _hidden(_stage1(client, data).text, "session")
    page = client.post("/api/lending/apply/stage2", data={"session": session, "action": "save", "rehab_budget": "45000"})
    assert page.status_code == 200
    return re.search(r"/api/lending/apply/resume/([A-Za-z0-9_\-]+)", page.text).group(1)


def test_save_shows_the_resume_link_and_sends_it_by_email(engine, client) -> None:
    token = _save(client)
    sent = client.notifier.sent[0]
    assert sent["email"] == "mike@example.com" and sent["link"] == f"https://api.example.test/api/lending/apply/resume/{token}"
    stored = [row for row in _rows(engine, "intake_tokens") if row["purpose"] == "resume"][0]
    assert token not in str(stored) and stored["token_hash"] == service.hash_token(token)
    assert _answers(engine)["rehab_budget"] == 45000


def test_resume_asks_for_the_last_four_digits_before_showing_anything(engine, client) -> None:
    token = _save(client)
    page = client.get(f"/api/lending/apply/resume/{token}")
    assert page.status_code == 200 and "45,000" not in page.text and "Oak St" not in page.text
    page = client.post(f"/api/lending/apply/resume/{token}", data={"last4": "0142"})
    assert page.status_code == 200 and 'value="$45,000"' in page.text and 'name="session"' in page.text


def test_three_wrong_tries_lock_the_resume_link(engine, client) -> None:
    token = _save(client)
    codes = [client.post(f"/api/lending/apply/resume/{token}", data={"last4": "9999"}).status_code for _ in range(3)]
    assert codes == [400, 400, 403]
    page = client.post(f"/api/lending/apply/resume/{token}", data={"last4": "0142"})
    assert page.status_code == 404 and "45,000" not in page.text


def test_an_expired_resume_link_is_refused(engine, client) -> None:
    token = _save(client)
    with engine.begin() as conn:
        conn.execute(text("UPDATE lending.intake_tokens SET expires_at = :t WHERE purpose = 'resume'"),
                     {"t": datetime.now(timezone.utc) - timedelta(minutes=1)})
    assert client.get(f"/api/lending/apply/resume/{token}").status_code == 404


def test_resume_link_dies_after_stage2_is_submitted(engine, client) -> None:
    token = _save(client)
    page = client.post(f"/api/lending/apply/resume/{token}", data={"last4": "0142"})
    client.post("/api/lending/apply/stage2", data={"session": _hidden(page.text, "session"), "action": "submit"})
    assert client.get(f"/api/lending/apply/resume/{token}").status_code == 404


def test_the_resume_link_is_passed_to_the_notifier_without_email(engine, client) -> None:
    _save(client, {**STAGE1, "email": ""})
    sent = client.notifier.sent[0]
    assert sent["email"] is None and sent["phone"] == "+18135550142"  # the notifier checks text consent itself


# -- wholesaler buyer link --------------------------------------------------------------------------

def _buyer_link(client, engine, **extra) -> str:
    _, partner_token = _partner(engine)
    page = client.post(f"/api/lending/partners/{partner_token}/buyer-link",
                       data={"property_address": "412 Palm Ave, Tampa, FL 33602", "purchase_price": "$180,000"},
                       **extra)
    assert page.status_code == 200
    return re.search(r"/api/lending/apply/r/([A-Za-z0-9_\-]+)", page.text).group(1)


def test_partner_door_creates_a_buyer_link_and_the_buyer_sees_stage1_prefilled(engine, client) -> None:
    token = _buyer_link(client, engine)
    app = _rows(engine, "intake_applications")[0]
    assert app["stage"] == "draft" and app["partner_id"] == 1
    page = client.get(f"/api/lending/apply/r/{token}")
    assert page.status_code == 200
    assert 'value="412 Palm Ave, Tampa, FL 33602"' in page.text and "Referred by Maria Lopez" in page.text
    assert "180,000" not in page.text  # the price waits for Stage 2


def test_the_buyer_completes_the_wholesaler_draft(engine, client) -> None:
    token = _buyer_link(client, engine)
    page = _stage1(client, {**STAGE1, "buyer_token": token, "property_address": "412 Palm Ave, Tampa, FL 33602"})
    assert 'name="purchase_price" value="$180,000"' in page.text
    apps = _rows(engine, "intake_applications")
    assert len(apps) == 1 and apps[0]["stage"] == "stage1" and apps[0]["web_lead_id"] == 101


def test_the_buyers_own_contract_replaces_the_wholesalers(engine, client) -> None:
    token = _buyer_link(client, engine, files={"contract": ("contract.pdf", io.BytesIO(PDF), "application/pdf")})
    _stage1(client, {**STAGE1, "buyer_token": token},
            files={"contract": ("newer.pdf", io.BytesIO(PDF), "application/pdf")})
    contract = [row for row in _rows(engine, "intake_lookups") if row["kind"] == "contract"]
    assert len(contract) == 1 and json.loads(contract[0]["result"]) == {"upload_id": 2}


def test_a_buyer_link_works_once(engine, client) -> None:
    token = _buyer_link(client, engine)
    _stage1(client, {**STAGE1, "buyer_token": token})
    assert client.get(f"/api/lending/apply/r/{token}").status_code == 404
    page = _stage1(client, {**STAGE1, "buyer_token": token})
    assert page.status_code == 404 and len(_rows(engine, "intake_applications")) == 1


def test_a_buyer_link_needs_a_live_partner_link(engine, client) -> None:
    page = client.post("/api/lending/partners/not-a-partner/buyer-link",
                       data={"property_address": "1 Main St", "purchase_price": "100000"})
    assert page.status_code == 404 and _rows(engine, "intake_applications") == []


def test_a_buyer_link_can_carry_the_contract(engine, client) -> None:
    _buyer_link(client, engine, files={"contract": ("contract.pdf", io.BytesIO(PDF), "application/pdf")})
    assert len(_rows(engine, "intake_uploads")) == 1
    assert [row["kind"] for row in _rows(engine, "intake_lookups")] == ["contract"]


# -- personal data stays out of logs ----------------------------------------------------------------

def test_no_token_or_phone_in_the_logs(engine, client, caplog) -> None:
    caplog.set_level(logging.DEBUG)
    token = _save(client)
    client.post(f"/api/lending/apply/resume/{token}", data={"last4": "0142"})
    logged = " ".join(r.getMessage() for r in caplog.records if r.name != "httpx")  # the test client's own log
    assert token not in logged and "5550142" not in logged and "Oak St" not in logged


def test_the_access_log_filter_hides_intake_tokens() -> None:
    from src.api.lending_doc_upload_router import redact_upload_tokens

    for path in ("/api/lending/apply/resume/abc_DEF-123", "/api/lending/apply/r/abc_DEF-123"):
        assert "abc_DEF-123" not in redact_upload_tokens(f'"POST {path} HTTP/1.1" 200')


def test_a_repeat_submit_keeps_the_will_contact_answer(engine, client, monkeypatch) -> None:
    class RepeatWriter(FakeLeadWriter):
        def create(self, db, data, now):
            outcome = super().create(db, data, now)
            return outcome if outcome.created else outcome.__class__(
                outcome.lead_id, created=False, deliver=False, will_contact=False, night_conversation=False)

    writer = RepeatWriter(duplicate=True)
    monkeypatch.setattr(lending_intake_router, "lead_writer", lambda: writer)
    _stage1(client)
    _stage1(client)
    assert _rows(engine, "intake_applications")[0]["will_contact"] in (True, 1)


def test_the_last_try_is_singular(engine, client) -> None:
    token = _save(client)
    client.post(f"/api/lending/apply/resume/{token}", data={"last4": "9999"})
    page = client.post(f"/api/lending/apply/resume/{token}", data={"last4": "9999"})
    assert "1 try left" in page.text


def test_money_fields_keep_a_typed_suffix_until_the_borrower_leaves_the_field(client) -> None:
    page = _stage1(client).text
    assert 'addEventListener("blur"' in page and '"k" ? 1000' in page
    assert 'addEventListener("input", function () { format' not in page


# -- review round 3 ---------------------------------------------------------------------------------

def test_a_second_property_under_the_same_lead_never_fills_the_leads_details(engine, client, monkeypatch) -> None:
    writer = FakeLeadWriter(duplicate=True)
    monkeypatch.setattr(lending_intake_router, "lead_writer", lambda: writer)
    first = _hidden(_stage1(client).text, "session")
    second = _hidden(_stage1(client, {**STAGE1, "property_address": "9 Other Rd, Tampa, FL 33602"}).text, "session")
    client.post("/api/lending/apply/stage2", data={"session": second, "action": "submit", "loan_amount": "900000"})
    assert writer.merged == []  # the second property's figures stay on its application and its own GHL note
    assert "ghl_note" in {row["kind"] for row in _rows(engine, "intake_lookups") if row["application_id"] == 2}
    client.post("/api/lending/apply/stage2", data={"session": first, "action": "submit", "loan_amount": "250000"})
    assert [lead_id for lead_id, _ in writer.merged] == [101]


def test_a_save_after_a_concurrent_submit_writes_nothing(engine, client) -> None:
    session = _hidden(_stage1(client).text, "session")
    with Session(engine) as db:
        stale = service.application_for_session(db, session, datetime.now(timezone.utc))
    client.post("/api/lending/apply/stage2", data={"session": session, "action": "submit", "purchase_price": "180000"})
    with Session(engine) as db, pytest.raises(service.ApplicationClosed):
        service.save_stage2(db, stale, {"purchase_price": "1"}, service.SAVE, writer=client.writer,
                            now=datetime.now(timezone.utc))
    assert _answers(engine)["purchase_price"] == 180000 and _rows(engine, "intake_tokens")[-1]["purpose"] != "resume"


def test_the_partner_door_pages_link_to_the_buyer_link_form(engine, client) -> None:
    _, token = _partner(engine)
    assert f'href="/api/lending/partners/{token}/buyer-link"' in client.get(f"/api/lending/partners/{token}").text
    template = (lending_partner_router._PAGES_DIR / "dashboard.html").read_text(encoding="utf-8")
    assert "/buyer-link" in template and "buyer_links" in template


def test_an_owner_occupied_buyer_stops_the_wholesalers_queued_contract(engine, client) -> None:
    token = _buyer_link(client, engine, files={"contract": ("contract.pdf", io.BytesIO(PDF), "application/pdf")})
    _stage1(client, {**STAGE1, "buyer_token": token, "occupancy": "yes"})
    contract = [row for row in _rows(engine, "intake_lookups") if row["kind"] == "contract"][0]
    assert contract["status"] == "skipped" and json.loads(contract["result"]) == {"reason": "application excluded"}


def test_save_and_check_skip_the_browsers_required_check(client) -> None:
    page = _stage1(client, {**STAGE1, "purpose": "refi"}).text
    assert 'value="save" class="secondary" formnovalidate' in page


def test_a_contract_that_could_not_be_read_asks_for_the_details(engine, client) -> None:
    session = _hidden(_stage1(client, files={"contract": ("c.pdf", io.BytesIO(PDF), "application/pdf")}).text,
                      "session")
    with engine.begin() as conn:
        conn.execute(text("UPDATE lending.intake_lookups SET status = 'failed', attempts = 3, next_attempt_at = NULL "
                          "WHERE kind = 'contract'"))
    page = client.post("/api/lending/apply/stage2", data={"session": session, "action": "refresh"}).text
    assert "We couldn't read your contract" in page and "Check my contract" not in page


def test_a_website_lead_for_another_property_keeps_its_own_figures(engine, client, monkeypatch) -> None:
    writer = FakeLeadWriter(duplicate=True)
    writer.addresses[101] = "77 Website Ave, Tampa, FL 33602"  # the website inquiry that opened the lead
    monkeypatch.setattr(lending_intake_router, "lead_writer", lambda: writer)
    session = _hidden(_stage1(client).text, "session")
    client.post("/api/lending/apply/stage2", data={"session": session, "action": "submit", "loan_amount": "900000"})
    assert writer.merged == [] and "ghl_note" in {row["kind"] for row in _rows(engine, "intake_lookups")}


def test_the_same_property_on_the_lead_takes_the_stage2_figures(engine, client, monkeypatch) -> None:
    writer = FakeLeadWriter(duplicate=True)
    writer.addresses[101] = "123 OAK ST., Tampa FL 33602"  # same property, typed differently
    monkeypatch.setattr(lending_intake_router, "lead_writer", lambda: writer)
    session = _hidden(_stage1(client).text, "session")
    client.post("/api/lending/apply/stage2", data={"session": session, "action": "submit", "loan_amount": "250000"})
    assert [lead_id for lead_id, _ in writer.merged] == [101]
