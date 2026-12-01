"""R1 0.9 D9: the shadow-mode section rides in Cora's morning digest. The store is faked: no database, no Slack."""
from __future__ import annotations

from datetime import date, datetime, timezone

import pytest

from src.lending import cora_morning_digest as digest
from src.lending.cora_morning_digest import DigestData, render, shadow_sections

DAY = date(2026, 12, 2)
STARTED = datetime(2026, 11, 30, 12, 56, tzinfo=timezone.utc)  # 7:56 AM ET on 30 Nov


def _row(actual: str, proposed: str = "approve") -> dict:
    created = datetime(2026, 12, 1, 15, 0, tzinfo=timezone.utc)
    return {"proposed": {"decision": proposed}, "actual": actual, "decision_match": proposed == actual,
            "created_at": created, "decided_at": created, "first_name": "Ana", "last4": "1234",
            "channel": "ghl_sms", "send_result": None, "deal_outcome": None}


@pytest.fixture
def store(monkeypatch):
    calls = {"rows": [], "sent": 0}
    classes = [
        {"class_name": "auto-send-judge-baseline", "mode": "off", "started_at": None},
        {"class_name": "auto-send-judge-v1", "mode": "shadow", "started_at": STARTED},
        {"class_name": "fee-ranker", "mode": "off", "started_at": STARTED},
    ]
    rows = {"auto-send-judge-v1": [_row("approve"), _row("edit")], "auto-send-judge-baseline": []}

    def rows_for_digest(db, class_name, since):
        calls["rows"].append((class_name, since))
        return rows[class_name]

    def sent_count(db):
        calls["sent"] += 1
        return 0

    monkeypatch.setattr(digest.shadow_store, "get_all_shadow_classes", lambda db: classes)
    monkeypatch.setattr(digest.shadow_store, "rows_for_digest", rows_for_digest)
    monkeypatch.setattr(digest.shadow_store, "shadow_sent_count", sent_count)
    return {"calls": calls, "classes": classes}


def test_one_section_per_class_in_shadow_mode_since_its_start(store) -> None:
    sections = shadow_sections(None, DAY)
    assert len(sections) == 1
    text = sections[0]
    assert "*Shadow mode — auto-send-judge-v1* (day 2/14)" in text  # started 30 Nov ET, digest of 2 Dec
    assert "Since start: scored 2  |  decided 2" in text
    assert "✅ Sent by shadow: 0" in text
    assert store["calls"]["rows"] == [("auto-send-judge-v1", STARTED), ("auto-send-judge-baseline", STARTED)]
    assert store["calls"]["sent"] == 1


def test_the_baseline_is_a_comparison_row_not_its_own_section(store) -> None:
    store["classes"][0].update(mode="shadow", started_at=STARTED)
    assert len(shadow_sections(None, DAY)) == 1


def test_no_class_in_shadow_mode_means_no_section(store) -> None:
    store["classes"][1].update(mode="off")
    assert shadow_sections(None, DAY) == []
    assert store["calls"]["sent"] == 0


def test_the_first_digest_after_the_start_is_day_1(store) -> None:
    assert "(day 1/14)" in shadow_sections(None, date(2026, 12, 1))[0]


def _empty(**overrides) -> DigestData:
    values = dict(halted=False, halt_reason="", pending_drafts=[], pending_total=0, due_confirmations=[],
                  due_confirmations_total=0, open_inbox=0, new_leads=[], new_leads_total=0, web_leads=0,
                  web_leads_not_in_ghl=0, todays_calls=[], dialer_queues=[])
    values.update(overrides)
    return DigestData(**values)


def _body(blocks: list[dict]) -> str:
    return "\n".join(b["text"]["text"] for b in blocks if b["type"] == "section")


def test_render_adds_the_shadow_section_after_standing_sends(store) -> None:
    body = _body(render(DAY, _empty(shadow_sections=shadow_sections(None, DAY)))[1])
    assert "*Shadow mode: internal test, nothing is sent*" in body
    assert body.index("Standing sends") < body.index("Shadow mode — auto-send-judge-v1")
    assert "Sent by shadow: 0" in body


def test_render_without_shadow_classes_has_no_shadow_section() -> None:
    assert "Shadow mode" not in _body(render(DAY, _empty())[1])
