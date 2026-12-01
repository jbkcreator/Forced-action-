"""R1 1.8 staged intake live adapters on recorded or shaped fixtures (seam 3). No network, no browser, no model.

- Sunbiz: the parser's recorded detail pages (``tests/fixtures/sunbiz``) -> standing.
- ATTOM: ``expandedprofile_recorded_city_hall.json`` (recorded 30 Nov trial call, public tax-exempt parcel) and
  ``expandedprofile_fl.json`` (shaped, for the tax fields an exempt parcel does not return).
- Contract reader: a fake Claude router answer.
- The staging guard.
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from src.lending.staged_intake import contract_reader, parcel_lookup, sunbiz_lookup
from src.lending.staged_intake.ports import LookupFailed
from src.scrappers.sunbiz.parser import parse_sunbiz_detail

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"


def _snapshot(name: str):
    return parse_sunbiz_detail((FIXTURES / "sunbiz" / name).read_text(encoding="utf-8", errors="ignore"))


# -- Sunbiz -----------------------------------------------------------------------------------------

def test_an_active_llc_maps_to_active_with_its_people() -> None:
    result = sunbiz_lookup.result_from_snapshot(_snapshot("active_member_managed.html"))
    assert result.standing == "ACTIVE" and result.doc_number == "L21000123456"
    assert result.filing_date == "2021-03-15" and len(result.officers) == 2
    assert set(result.officers[0]) == {"name", "title"}


def test_a_dissolved_llc_maps_to_inactive() -> None:
    result = sunbiz_lookup.result_from_snapshot(_snapshot("dissolved_llc.html"))
    assert result.standing == "INACTIVE" and result.raw_status == "INACTIVE"


def test_no_exact_match_is_not_found() -> None:
    assert sunbiz_lookup.result_from_snapshot(None).standing == "NOT_FOUND"


def test_an_unreadable_page_is_a_retryable_failure() -> None:
    with pytest.raises(LookupFailed):
        sunbiz_lookup.result_from_snapshot(_snapshot("garbage_html.html"))


def test_a_browser_error_is_a_retryable_failure(monkeypatch) -> None:
    async def broken(name: str):
        raise TimeoutError("portal slow")

    monkeypatch.setattr(sunbiz_lookup, "_search", broken)
    with pytest.raises(LookupFailed, match="Sunbiz search failed"):
        sunbiz_lookup.PlaywrightSunbiz().lookup("Oak Holdings LLC")


# -- ATTOM ------------------------------------------------------------------------------------------

class _Response:
    def __init__(self, status: int, body: dict) -> None:
        self.status_code, self._body = status, body

    def json(self) -> dict:
        return self._body


def _attom(status: int, body: dict, calls: list) -> parcel_lookup.AttomParcel:
    def get(url, **kwargs):
        calls.append((url, kwargs))
        return _Response(status, body)

    return parcel_lookup.AttomParcel("test-key", http_get=get)


def test_attom_profile_maps_year_tax_and_zoning() -> None:
    body = json.loads((FIXTURES / "attom" / "expandedprofile_fl.json").read_text())
    calls: list = []
    facts = _attom(200, body, calls).lookup("123 Oak St, Tampa, FL 33602")
    assert facts.found and facts.year_built == 1987 and facts.tax_amount == 3412.18 and facts.tax_year == 2025
    assert facts.zoning == "RS-60"
    url, kwargs = calls[0]
    assert url.endswith("/property/expandedprofile")
    assert kwargs["params"] == {"address1": "123 Oak St", "address2": "Tampa, FL 33602"}
    assert kwargs["headers"]["apikey"] == "test-key" and kwargs["timeout"] > 0


def test_attom_recorded_response_maps_year_and_zoning_and_an_exempt_parcel_has_no_tax() -> None:
    body = json.loads((FIXTURES / "attom" / "expandedprofile_recorded_city_hall.json").read_text())
    facts = _attom(200, body, []).lookup("315 E Kennedy Blvd, Tampa, FL 33602")
    assert facts.found and facts.year_built == 1922 and facts.zoning == "CBD-1"
    assert facts.tax_amount is None and facts.tax_year is None


def test_attom_missing_sections_are_none() -> None:
    facts = _attom(200, {"status": {"code": 0}, "property": [{"summary": {}}]}, []).lookup("1 Main St, Tampa, FL")
    assert facts.found and facts.year_built is None and facts.tax_amount is None and facts.zoning is None


@pytest.mark.parametrize("status,body", [
    (200, {"status": {"code": 0, "msg": "SuccessWithoutResult"}, "property": []}),
    (400, {"status": {"code": 1, "msg": "SuccessWithoutResult"}}),
])
def test_attom_no_such_address_is_not_found(status, body) -> None:
    assert _attom(status, body, []).lookup("9 Nowhere Rd, Tampa, FL").found is False


@pytest.mark.parametrize("status", [401, 403, 429, 500])
def test_attom_errors_are_retryable_and_name_no_key(status) -> None:
    with pytest.raises(LookupFailed) as caught:
        _attom(status, {"status": {"msg": "nope"}}, []).lookup("1 Main St, Tampa, FL")
    assert "test-key" not in str(caught.value)


def test_attom_needs_a_key() -> None:
    assert parcel_lookup.default_parcel(api_key="") is None


# -- contract reader --------------------------------------------------------------------------------

def _reader(answer, calls: list) -> contract_reader.ClaudeContractReader:
    def call(**kwargs):
        calls.append(kwargs)
        return answer

    return contract_reader.ClaudeContractReader(call=call)


def test_the_contract_reading_keeps_values_and_confidences(tmp_path) -> None:
    path = tmp_path / "c.pdf"
    path.write_bytes(b"%PDF-1.4 test")
    calls: list = []
    answer = {"tool_input": {"property_address": {"value": "123 Oak St, Tampa, FL 33602", "confidence": 0.95},
                             "purchase_price": {"value": 180000, "confidence": 0.9},
                             "earnest_money": {"value": "$5,000", "confidence": 1.4}}}
    reading = _reader(answer, calls).read(str(path), "application/pdf")
    assert reading.fields["purchase_price"].value == 180000
    assert reading.fields["earnest_money"].value == 5000 and reading.fields["earnest_money"].confidence == 1.0
    block = calls[0]["messages"][0]["content"][0]
    assert block["type"] == "document" and block["source"]["media_type"] == "application/pdf"
    assert calls[0]["task_type"] == "lending_contract_extraction"
    assert "untrusted" in calls[0]["system"].lower()


def test_a_photo_is_sent_as_an_image(tmp_path) -> None:
    path = tmp_path / "c.jpg"
    path.write_bytes(b"\xff\xd8\xff test")
    calls: list = []
    _reader({"tool_input": {}}, calls).read(str(path), "image/jpeg")
    assert calls[0]["messages"][0]["content"][0]["type"] == "image"


def test_a_heic_photo_is_read_as_nothing_without_a_model_call(tmp_path) -> None:
    path = tmp_path / "c.heic"
    path.write_bytes(b"heic")
    calls: list = []
    assert _reader({"tool_input": {}}, calls).read(str(path), "image/heic").fields == {}
    assert calls == []


@pytest.mark.parametrize("answer", [{"tool_input": None}, {"tool_input": {"purchase_price": "lots"}}])
def test_no_or_malformed_output_is_a_retryable_failure(tmp_path, answer) -> None:
    path = tmp_path / "c.pdf"
    path.write_bytes(b"%PDF-1.4")
    with pytest.raises(LookupFailed):
        _reader(answer, []).read(str(path), "application/pdf")


# -- staging guard ----------------------------------------------------------------------------------

def test_the_staging_guard_refuses_a_different_database() -> None:
    from src.lending.staging_guard import check_expected_database

    check_expected_database("postgresql://u:p@localhost:5432/distress_dev", "distress_dev")
    check_expected_database("postgresql://u:p@localhost:5432/distress_db", "")  # unset: no check
    with pytest.raises(RuntimeError, match="distress_dev"):
        check_expected_database("postgresql://u:p@localhost:5432/distress_db", "distress_dev")


# -- resume notifier --------------------------------------------------------------------------------

def test_the_resume_link_is_emailed_and_texted_only_with_consent(monkeypatch) -> None:
    from src.lending.staged_intake import notify

    sent: list[str] = []
    monkeypatch.setattr(notify.GhlResumeNotifier, "_email", staticmethod(lambda *a: sent.append("email")))
    monkeypatch.setattr(notify.GhlResumeNotifier, "_text", staticmethod(lambda *a: sent.append("text")))
    notify.GhlResumeNotifier().send(application_id=1, link="https://x/l", email="a@b.co", phone="+18135550142",
                                    first_name="Mike")
    assert sent == ["email", "text"]  # _text itself checks text consent before sending


def test_a_failed_email_still_lets_the_text_go(monkeypatch) -> None:
    from src.lending.staged_intake import notify

    sent: list[str] = []

    def broken(*args):
        raise RuntimeError("ghl down")

    monkeypatch.setattr(notify.GhlResumeNotifier, "_email", staticmethod(broken))
    monkeypatch.setattr(notify.GhlResumeNotifier, "_text", staticmethod(lambda *a: sent.append("text")))
    notify.GhlResumeNotifier().send(application_id=1, link="https://x/l", email="a@b.co", phone="+18135550142",
                                    first_name=None)
    assert sent == ["text"]


# -- staff view -------------------------------------------------------------------------------------

def test_the_staff_view_shows_standing_and_the_fallbacks() -> None:
    from src.lending.staged_intake import service, show

    app = service.Application(7, "stage2", "flip", None, {"llc_name": "Oak Holdings LLC", "phone": "+18135550142"},
                              1, "Maria Lopez", 101, loan_type="FIX_AND_FLIP")
    text = show.render(app, {
        "sunbiz": {"status": "ready", "result": {"standing": "ACTIVE", "doc_number": "L23000123456"}},
        "parcel": {"status": "skipped", "result": {"reason": "parcel lookup off"}},
        "contract": {"status": "failed", "result": None},
    })
    assert '"standing": "ACTIVE"' in text and "Maria Lopez" in text and "FIX_AND_FLIP" in text
    assert "parcel: not available (parcel lookup off)" in text and "contract: not read" in text
    assert "5550142" not in text


def test_the_staff_view_lists_every_stage2_answer_with_its_label() -> None:
    from src.lending.staged_intake import service, show

    answers = {"refi_kind": "rental", "payoff_amount": 210000, "current_value": 400000, "monthly_rent": 2800,
               "loan_amount": 300000, "credit_band": "720-759", "phone": "+18135550142"}
    app = service.Application(8, "stage2", "refi", None, answers, None, None, 102, loan_type="DSCR_RENTAL")
    text = show.render(app, {})
    for line in ("Current loan payoff: $210,000", "Current value: $400,000", "Monthly rent: $2,800",
                 "Loan amount you need: $300,000", "Credit range: 720-759"):
        assert line in text
    assert "Budget left to finish" not in text and "5550142" not in text


def test_the_entity_type_prefix_is_dropped_from_the_name() -> None:
    snapshot = _snapshot("active_member_managed.html")
    snapshot.name = "Florida Limited Liability Company OUTBACK STEAKHOUSE OF FLORIDA, LLC"
    assert sunbiz_lookup.result_from_snapshot(snapshot).name == "OUTBACK STEAKHOUSE OF FLORIDA, LLC"


def test_the_partner_door_token_is_redacted_from_the_access_log() -> None:
    from src.api.lending_doc_upload_router import redact_upload_tokens

    line = '"POST /api/lending/partners/On7Fhw-Nup_byeH/buyer-link HTTP/1.1" 200'
    assert "On7Fhw-Nup_byeH" not in redact_upload_tokens(line) and "/buyer-link" in redact_upload_tokens(line)


def test_the_ghl_note_adapter_posts_once_and_never_twice() -> None:
    from src.lending.staged_intake.ghl_note import GhlDealNote
    from src.lending.staged_intake.ports import LookupFailed
    from src.lending.web_leads import DeliveryError

    class Sink:
        def __init__(self, notes=(), error=None):
            self.notes, self.error = list(notes), error

        def contact_note_bodies(self, contact_id):
            return list(self.notes)

        def add_contact_note_once(self, contact_id, body):
            if self.error:
                raise self.error
            self.notes.append(body)

    sink = Sink(["Website form submitted 2026-12-01."])
    body = "Online application 7: deal details from the borrower.\nPurchase price: $180,000"
    GhlDealNote(sink).post("c-1", body)
    GhlDealNote(sink).post("c-1", body)  # a retry after GHL saved the first one: already there, not posted again
    assert sink.notes.count(body) == 1
    with pytest.raises(LookupFailed, match="note: HTTP 500"):
        GhlDealNote(Sink(error=DeliveryError("note: HTTP 500"))).post("c-1", body)


def test_a_refused_notes_read_still_posts_the_note_once() -> None:
    from src.lending.staged_intake.ghl_note import GhlDealNote
    from src.lending.staged_intake.ports import LookupFailed
    from src.lending.web_leads import DeliveryError

    class Sink:
        def __init__(self, read_error):
            self.read_error, self.posted = read_error, []

        def contact_note_bodies(self, contact_id):
            raise self.read_error

        def add_contact_note_once(self, contact_id, body):
            self.posted.append(body)

    no_scope = Sink(DeliveryError("notes read: HTTP 403", config_error=True))
    GhlDealNote(no_scope).post("c-1", "Online application 7: deal details from the borrower.")
    assert len(no_scope.posted) == 1  # a token without contacts.readonly still gets the deal details to GHL
    down = Sink(DeliveryError("notes read: HTTP 502"))
    with pytest.raises(LookupFailed, match="HTTP 502"):  # GHL down: retried, nothing posted blind
        GhlDealNote(down).post("c-1", "Online application 7: deal details from the borrower.")
    assert down.posted == []


def test_a_sunbiz_detail_page_that_fails_to_load_is_an_error_for_the_intake() -> None:
    import asyncio

    from src.scrappers.sunbiz.sunbiz_engine import _scrape_entity_detail

    class Link:
        async def inner_text(self):
            return "OAK HOLDINGS LLC"

        async def get_attribute(self, name):
            return "/Inquiry/CorporationSearch/SearchResultDetail?x=1"

    class Row:
        async def query_selector(self, selector):
            return Link()

    class Page:
        def __init__(self):
            self.visits = 0

        async def goto(self, url, **kwargs):
            self.visits += 1
            if self.visits == 2:
                raise TimeoutError("detail page timed out")

        async def fill(self, *a):
            return None

        async def click(self, *a):
            return None

        async def wait_for_selector(self, *a, **k):
            return None

        async def query_selector_all(self, selector):
            return [Row()]

    assert asyncio.run(_scrape_entity_detail(Page(), "OAK HOLDINGS LLC")) == (None, None)  # other callers: unchanged
    with pytest.raises(TimeoutError):
        asyncio.run(_scrape_entity_detail(Page(), "OAK HOLDINGS LLC", raise_on_detail_error=True))
