"""R1 1.6: David's 2:45 PM scorecard: data and Slack blocks (SQLite with an attached ``lending`` schema)."""
from __future__ import annotations

import json
from datetime import date, datetime, timezone

import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.orm import Session
from sqlalchemy.pool import StaticPool

from config.lending_dialer_queue import NOTES_LIST_MAX, NOTES_OPEN_ACTION_ID
from src.lending.dialer import scorecard
from src.lending.dialer.scorecard import (
    Scorecard, ScoredCall, build_scorecard, needs_notes, quality_score, render_notes_thread, render_scorecard,
    top_calls,
)

DAY = date(2026, 11, 25)
AS_OF = datetime(2026, 11, 25, 19, 45, tzinfo=timezone.utc)  # 2:45 PM ET
CALL_AT = datetime(2026, 11, 25, 15, 0, tzinfo=timezone.utc)

_DDL = (
    "CREATE TABLE lending.call_dispositions (dialer_call_id TEXT PRIMARY KEY, phone TEXT, call_source TEXT,"
    " direction TEXT, caller_seat TEXT, caller_name TEXT, dialer_campaign_id TEXT, talk_duration_sec INTEGER, disposition TEXT,"
    " disposition_raw TEXT, call_ended_at TIMESTAMP, recording_status TEXT, recording_disclosure_logged BOOLEAN NOT NULL DEFAULT 0,"
    " dialer_contact_id TEXT)",
    "CREATE TABLE lending.call_extractions (dialer_call_id TEXT PRIMARY KEY, phone TEXT, fields TEXT NOT NULL,"
    " extracted_at TIMESTAMP, source TEXT NOT NULL DEFAULT 'transcript', entered_by TEXT)",
)


def call(cid="c1", *, talk=130, disposition="BOOKED", recorded=True, disclosure=True, contact="B1", ext=None,
         source=None, phone="+18135551234", raw=None, call_source="batchdialer") -> ScoredCall:
    return ScoredCall(dialer_call_id=cid, phone_last4=phone[-4:], talk_sec=talk, disposition=disposition,
                      recorded=recorded, disclosure_logged=disclosure, dialer_contact_id=contact, extraction=ext,
                      notes_source=source, disposition_raw=raw, call_source=call_source)


def card(calls=(), **kw) -> Scorecard:
    base = dict(day=DAY, as_of=AS_OF, dials=0, connects=0, long_conversations=0, booked_stage=0, booked_reported=0,
                calls=tuple(calls), read_failed=False)
    return Scorecard(**{**base, **kw})


def flatten(blocks) -> str:
    return json.dumps(blocks)


def test_quality_score_counts_five_checks():
    full = {"next_action": "send docs", "decision_maker": "owner", "deal_status": "under_contract"}
    assert quality_score(call(disposition="BOOKED", talk=130, ext=full)) == 5
    assert quality_score(call(disposition=None, talk=30, ext={})) == 0
    assert quality_score(call(ext=None)) is None


def test_each_quality_check_is_worth_one_point():
    assert quality_score(call(disposition="BOOKED", talk=10, ext={})) == 1
    assert quality_score(call(disposition=None, talk=120, ext={})) == 1
    assert quality_score(call(disposition=None, talk=10, ext={"next_action": "x"})) == 1
    assert quality_score(call(disposition=None, talk=10, ext={"decision_maker": "x"})) == 1
    for field in ("objection", "kill_reason_verbatim", "deal_status"):
        assert quality_score(call(disposition=None, talk=10, ext={field: "x"})) == 1


def test_top_calls_booked_first_then_talk_time():
    c1 = call("c1", talk=600, disposition="NOT_INTERESTED")
    c2 = call("c2", talk=60, disposition="BOOKED")
    c3 = call("c3", talk=0, disposition="NO_ANSWER")
    assert [c.dialer_call_id for c in top_calls([c1, c2, c3])] == ["c2", "c1"]  # unconnected calls left out


def test_top_calls_ties_break_by_call_id_and_cap_at_n():
    same = [call(f"c{n}", talk=100, disposition="X") for n in (3, 1, 2)]
    assert [c.dialer_call_id for c in top_calls(same, 2)] == ["c1", "c2"]


def test_needs_notes_only_unrecorded_connected_without_notes():
    wanted = call("a", recorded=False, ext=None)
    others = [call("b", recorded=True, ext=None), call("c", recorded=False, ext={"next_action": "x"}),
              call("d", recorded=False, talk=0, ext=None)]
    assert needs_notes([wanted, *others]) == [wanted]


def test_zero_call_day_renders_zeros():
    out = flatten(render_scorecard(card()))
    assert "Dials" in out and "0" in out and "quality" in out.lower()


def test_post_shows_quality_average_and_how_many_calls_have_notes():
    scored = [call("a", ext={"next_action": "x"}), call("b", ext={}), call("c", ext=None)]
    out = flatten(render_scorecard(card(scored, connects=3)))
    assert "provisional" in out and "2 of 3" in out and "1 without notes" in out


def test_recorded_calls_without_a_reported_disclosure_are_counted_and_worded_as_not_reported():
    out = flatten(render_scorecard(card([call("a", disclosure=False), call("b", disclosure=True),
                                         call("c", recorded=False, disclosure=False)])))
    assert "no disclosure reported by the dialer: 1" in out
    assert "GHL disclosure: not checked" in out


# --------------------------------------------------------------------------- connect = the shared reached rule


def test_a_voicemail_is_a_dial_not_a_connect():
    assert not scorecard.is_connect(call(disposition="LEFT_VOICEMAIL", talk=45))
    assert scorecard.is_connect(call(disposition="BOOKED", talk=45))


def test_a_ghl_call_with_no_result_connects_only_when_answered_for_a_minute():
    assert scorecard.is_connect(call(disposition=None, raw="ghl:completed", talk=60, call_source="ghl"))
    assert not scorecard.is_connect(call(disposition=None, raw="ghl:completed", talk=59, call_source="ghl"))
    assert not scorecard.is_connect(call(disposition=None, raw="ghl:voicemail", talk=300, call_source="ghl"))


def test_a_long_conversation_is_strictly_over_two_minutes():
    assert not scorecard.is_long(call(talk=120)) and scorecard.is_long(call(talk=121))


def test_ghl_disclosure_is_not_checked_never_zero():
    numbers = render_scorecard(card())[1]["text"]["text"]
    assert "GHL disclosure: not checked" in numbers and "GHL disclosure: 0" not in numbers


def test_post_shows_booked_by_stage_and_what_he_reported():
    out = flatten(render_scorecard(card(booked_stage=2, booked_reported=3)))
    assert "all callers" in out and "2" in out and "reported 3" in out


def test_notes_thread_gives_every_call_a_button_in_replies_of_at_most_20():
    many = [call(f"c{n:02d}", recorded=False, ext=None) for n in range(NOTES_LIST_MAX + 1)]
    replies = render_notes_thread(card(many))
    buttons = [b["accessory"] for reply in replies for b in reply]
    assert [len(r) for r in replies] == [NOTES_LIST_MAX, 1] and len(buttons) == NOTES_LIST_MAX + 1
    assert buttons[0]["action_id"] == NOTES_OPEN_ACTION_ID
    assert {b["value"] for b in buttons} == {c.dialer_call_id for c in many}


def test_notes_thread_is_empty_when_no_call_needs_notes():
    assert render_notes_thread(card([call(recorded=True)])) == []


def test_no_full_phone_in_blocks():
    calls = [call("a", phone="+18135559876", recorded=False)]
    out = flatten(render_scorecard(card(calls))) + flatten([b for reply in render_notes_thread(card(calls)) for b in reply])
    assert "9876" in out and "8135559876" not in out


@pytest.fixture
def db(monkeypatch):
    eng = create_engine("sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False})

    @event.listens_for(eng, "connect")
    def _attach(dbapi_conn, _):
        dbapi_conn.execute("ATTACH DATABASE ':memory:' AS lending")

    with eng.begin() as conn:
        for statement in _DDL:
            conn.execute(text(statement))
    monkeypatch.setattr(scorecard, "read_stage_counts", lambda db, day: (2, 1))
    with Session(eng) as session:
        yield session
    eng.dispose()


def _insert(db, cid, *, seat="D1", talk=130, disposition="BOOKED", recording="recorded", disclosure=False,
            direction="outbound", source="batchdialer", campaign="K1", ended=CALL_AT, contact="B1", caller=None,
            raw=None):
    db.execute(text(
        "INSERT INTO lending.call_dispositions (dialer_call_id, phone, call_source, direction, caller_seat,"
        " caller_name, dialer_campaign_id, talk_duration_sec, disposition, disposition_raw, call_ended_at,"
        " recording_status, recording_disclosure_logged, dialer_contact_id) VALUES (:c, '+18135551234', :src, :dir,"
        " :seat, :caller, :camp, :talk, :disp, :raw, :ended, :rec, :disc, :contact)"),
        {"c": cid, "src": source, "dir": direction, "seat": seat, "caller": caller, "camp": campaign, "talk": talk,
         "disp": disposition, "raw": raw, "ended": ended, "rec": recording, "disc": disclosure, "contact": contact})


def _ghl(db, cid, *, caller="David Willis", talk=95, direction="outbound", ended=CALL_AT, raw="ghl:completed"):
    _insert(db, cid, seat="ghl", caller=caller, talk=talk, disposition=None, recording="none", direction=direction,
            source="ghl", campaign="ghl", ended=ended, contact=None, raw=raw)


def test_build_scorecard_reads_only_davids_seat(db):
    _insert(db, "mine-1")
    _insert(db, "mine-2", talk=0, disposition="NO_ANSWER", recording="none")
    _insert(db, "theirs", seat="D2")
    _insert(db, "inbound", direction="inbound")
    _insert(db, "yesterday", ended=datetime(2026, 11, 24, 15, 0, tzinfo=timezone.utc))
    result = build_scorecard(db, DAY, agent_id="D1", as_of=AS_OF)
    assert [c.dialer_call_id for c in result.calls] == ["mine-1"]  # connected calls only
    assert (result.dials, result.connects, result.long_conversations) == (3, 1, 1)  # dials = his campaigns' dials
    assert (result.booked_stage, result.booked_reported, result.read_failed) == (2, 1, False)


def test_build_scorecard_counts_connects_and_long_calls_by_the_shared_rules(db):
    _insert(db, "vm", talk=45, disposition="LEFT_VOICEMAIL")
    _insert(db, "edge", talk=120, disposition="CALLBACK_REQUESTED")
    _insert(db, "long", talk=121, disposition="CONNECTED_NOT_INTERESTED")
    _insert(db, "dnc", talk=0, disposition="DNC_REQUEST")  # reached with no talk time recorded
    result = build_scorecard(db, DAY, agent_id="D1", as_of=AS_OF)
    assert sorted(c.dialer_call_id for c in result.calls) == ["dnc", "edge", "long", "vm"]
    assert (result.connects, result.long_conversations) == (3, 1)


def test_build_scorecard_joins_the_extraction_and_its_source(db):
    _insert(db, "c1", recording="none")
    db.execute(text("INSERT INTO lending.call_extractions (dialer_call_id, fields, source)"
                    " VALUES ('c1', '{\"next_action\": \"send docs\"}', 'caller_notes')"))
    (only,) = build_scorecard(db, DAY, agent_id="D1", as_of=AS_OF).calls
    assert only.extraction == {"next_action": "send docs"} and only.notes_source == "caller_notes"
    assert only.phone_last4 == "1234" and not only.recorded and not only.disclosure_logged


def test_failed_read_is_flagged_not_hidden(db):
    db.execute(text("DROP TABLE lending.call_extractions"))
    result = build_scorecard(db, DAY, agent_id="D1", as_of=AS_OF)
    assert result.read_failed and result.calls == ()
    assert "could not be read" in flatten(render_scorecard(result))


def test_failed_booking_read_shows_not_available_not_zero(db, monkeypatch):
    def boom(db, day):
        raise RuntimeError("stage table gone")
    monkeypatch.setattr(scorecard, "read_stage_counts", boom)
    _insert(db, "c1")
    result = build_scorecard(db, DAY, agent_id="D1", as_of=AS_OF)
    assert not result.booked_available and not result.read_failed and result.dials == 1  # BatchDialer reads fine
    text_ = flatten(render_scorecard(result))
    assert "*Booked* (GHL stage, all callers): not available" in text_


# --------------------------------------------------------------------------- his GHL calls

def test_his_ghl_calls_are_counted_with_his_batchdialer_calls(db):
    _insert(db, "bd-1")
    _ghl(db, "ghl:a", talk=150)
    _ghl(db, "ghl:b", talk=0, raw="ghl:no-answer")
    _ghl(db, "ghl:c", caller="david willis", talk=40)  # stored spelling differs only in case; under a minute
    _ghl(db, "ghl:other", caller="Josh Kantor")
    _ghl(db, "ghl:unknown", caller="GHL (unknown)")
    _ghl(db, "ghl:in", direction="inbound")
    result = build_scorecard(db, DAY, agent_id="D1", as_of=AS_OF, ghl_caller="David Willis")
    assert (result.dials, result.connects) == (4, 2) and (result.ghl_dials, result.ghl_connects) == (3, 1)
    assert sorted(c.dialer_call_id for c in result.calls) == ["bd-1", "ghl:a", "ghl:c"]
    assert result.long_conversations == 2 and not result.read_failed


def test_without_his_ghl_user_no_ghl_call_is_counted(db):
    _ghl(db, "ghl:a")
    result = build_scorecard(db, DAY, agent_id="D1", as_of=AS_OF)
    assert (result.dials, result.connects, result.calls, result.ghl_included) == (0, 0, (), False)


def test_post_shows_the_batchdialer_and_ghl_split():
    blocks = render_scorecard(card(dials=57, connects=12, ghl_dials=54, ghl_connects=10, ghl_included=True))
    numbers = blocks[1]["text"]["text"]
    assert "*Dials*: 57 (BatchDialer campaigns 3 · GHL 54)" in numbers
    assert "*Connects*: 12 (BatchDialer 2 · GHL 10)" in numbers


def test_a_ghl_top_call_is_marked_ghl_without_a_batchdialer_link():
    ghl_call = ScoredCall(dialer_call_id="ghl:a", phone_last4="1234", talk_sec=150, disposition=None, recorded=False,
                          disclosure_logged=False, dialer_contact_id=None, extraction=None, notes_source=None,
                          call_source="ghl")
    out = flatten(render_scorecard(card([ghl_call], connects=1)))
    assert "GHL" in out and "BatchDialer \u2197" not in out and "BatchDialer ↗" not in out


def test_recorded_ghl_calls_are_not_counted_as_missing_the_disclosure():
    ghl_recorded = ScoredCall(dialer_call_id="ghl:a", phone_last4="1234", talk_sec=150, disposition=None, recorded=True,
                              disclosure_logged=False, dialer_contact_id=None, extraction=None, notes_source=None,
                              call_source="ghl")
    numbers = render_scorecard(card([ghl_recorded, call("bd", disclosure=False)], ghl_included=True))[1]["text"]["text"]
    assert "BatchDialer recorded calls with no disclosure reported by the dialer: 1" in numbers
    assert "GHL disclosure: not checked" in numbers
