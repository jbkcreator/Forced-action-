"""R1 1.3 D3 + G2: the money model with labelled estimates (pure: no database)."""
from __future__ import annotations

from decimal import Decimal

import config.lending_money_model as mm
from src.lending.contracts import LoanStage


def test_every_points_slot_is_the_flat_estimate_until_measured() -> None:
    assert set(mm.POINTS) == {(g, p) for g in ("backflip", "other") for p in ("flip", "ground_up", "dscr")}
    assert all(v == mm.Value(Decimal("2.0"), mm.ESTIMATE) for v in mm.POINTS.values())


def test_the_close_rate_ladder_uses_the_real_stage_names() -> None:
    ladder = {stage: v.value for stage, v in mm.CLOSE_RATE_60D.items()}
    assert ladder == {"INTAKE": Decimal("0.05"), "FIT": Decimal("0.15"), "SUBMITTED": Decimal("0.35"),
                      "ACCEPTED": Decimal("0.50"), "TERM_SHEET_ISSUED": Decimal("0.65"), "CLOSING": Decimal("0.85")}
    assert set(ladder) <= {s.value for s in LoanStage}
    assert all(v.source == mm.ESTIMATE for v in mm.CLOSE_RATE_60D.values())


def test_no_loan_file_is_intake() -> None:
    assert mm.close_rate(None) == mm.CLOSE_RATE_60D["INTAKE"]


def test_a_stage_switches_to_its_measured_rate_at_twenty_deals() -> None:
    assert mm.close_rate("SUBMITTED", {"SUBMITTED": (Decimal("0.4"), 19)}).source == mm.ESTIMATE
    assert mm.close_rate("SUBMITTED", {"SUBMITTED": (Decimal("0.4"), 20)}) == mm.Value(Decimal("0.4"), mm.MEASURED)


def test_fee_per_hour_is_labelled_estimated_while_any_input_is_an_estimate() -> None:
    # $300k at 2 points = $6,000 fee; 35% of SUBMITTED files fund in 60 days; equal hours (1).
    fee = mm.expected_fee_per_hour(loan_amount=300_000, product="flip", stage="SUBMITTED", backflip_fits=True)
    assert fee == mm.FeeEstimate(per_hour=Decimal(2100), estimated=True)


def test_measured_inputs_drop_the_estimate_label(monkeypatch) -> None:
    monkeypatch.setitem(mm.POINTS, ("other", "flip"), mm.Value(Decimal(2), mm.MEASURED))
    monkeypatch.setitem(mm.JOSH_HOURS, "flip", mm.Value(Decimal(1), mm.MEASURED))
    fee = mm.expected_fee_per_hour(loan_amount=300_000, product="flip", stage="SUBMITTED", backflip_fits=False,
                                   measured={"SUBMITTED": (Decimal("0.5"), 25)})
    assert fee == mm.FeeEstimate(per_hour=Decimal(3000), estimated=False)


def test_none_safe() -> None:
    assert mm.expected_fee_per_hour(loan_amount=None, product="flip", stage="SUBMITTED", backflip_fits=True) is None
    assert mm.expected_fee_per_hour(loan_amount=0, product="flip", stage=None, backflip_fits=False) is None
    assert mm.expected_fee_per_hour(loan_amount=100_000, product="flip", stage="FUNDED", backflip_fits=False) is None
    unknown = mm.expected_fee_per_hour(loan_amount=100_000, product=None, stage=None, backflip_fits=False)
    assert unknown == mm.FeeEstimate(per_hour=Decimal(100), estimated=True)  # flat 2.0 points x 0.05 INTAKE
