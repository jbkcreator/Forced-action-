"""R1 1.7 gap fix: LENDING_LENDER_CHECKLISTS_JSON over the code checklists, and the "fit not confirmed" switch."""
from __future__ import annotations

import json

from config.lender_matrix import LENDER_MATRIX, SECONDARY_LENDER_KEYS
from config.lending_closing import LENDER_CHECKLISTS
from src.lending.closing import checklists
from src.lending.packaging.screen import POSSIBLE_OFF_REASON, FileRef, screen_file
from tests.lending.packaging.test_screen import FILE, SECONDARY, _db

RCN = json.dumps({"rcn_capital": [{"code": "operating_agreement", "label": "Operating agreement"},
                                  {"code": "valuation"}]})


def test_empty_setting_keeps_the_code_lists():
    assert checklists.current_checklists("") == LENDER_CHECKLISTS


def test_setting_replaces_one_lenders_list_and_defaults_known_labels():
    lists = checklists.current_checklists(RCN)
    assert [(i.code, i.label) for i in lists["rcn_capital"]] == [
        ("operating_agreement", "Operating agreement"), ("valuation", "Valuation or appraisal")]
    assert lists["corevest"] == LENDER_CHECKLISTS["corevest"]


def test_bad_setting_falls_back_to_the_code_lists():
    for raw in ("not json", "[]", json.dumps({"rcn_capital": []}), json.dumps({"rcn_capital": [{"label": "x"}]})):
        assert checklists.current_checklists(raw) == LENDER_CHECKLISTS


def test_unknown_lender_is_ignored():
    assert checklists.current_checklists(json.dumps({"nobody": [{"code": "x"}]})) == LENDER_CHECKLISTS


def test_a_type_the_setting_adds_can_be_tagged():
    assert checklists.document_types(RCN)["operating_agreement"] == "Operating agreement"
    assert "operating_agreement" not in checklists.document_types("")


def _possible_only():
    return _db(facts={**FILE, "arv": None, "purchase_price": None, "rehab_budget": None})


def test_switch_on_drafts_possible_fits():
    db = _possible_only()
    screen_file(db, FileRef("loan_file", 7), matrix=SECONDARY, rules_version="v1", draft_possible=True)
    assert len(db.ran("INSERT INTO lending.lender_packages")) == len(SECONDARY)


def test_switch_off_drafts_none_and_retires_open_possible_drafts():
    db = _possible_only()
    db.answers["UPDATE lending.lender_packages SET status = 'dismissed'"] = [{"id": 41, "lender_key": "corevest"}]
    screened = screen_file(db, FileRef("loan_file", 7), matrix=SECONDARY, rules_version="v1", draft_possible=False)
    assert db.ran("INSERT INTO lending.lender_packages") == []
    retire = db.ran("UPDATE lending.lender_packages SET status = 'dismissed'")[0]
    assert set(retire["keys"]) == {r.key for r in LENDER_MATRIX if r.key in SECONDARY_LENDER_KEYS}
    assert screened.retired == [41]
    assert db.ran("INSERT INTO lending.deal_audit_events")[0]["detail"].find(POSSIBLE_OFF_REASON) >= 0


def test_switch_off_still_drafts_clear_fits():
    db = _db()
    screen_file(db, FileRef("loan_file", 7), matrix=SECONDARY, rules_version="v1", draft_possible=False)
    assert len(db.ran("INSERT INTO lending.lender_packages")) == len(SECONDARY)
