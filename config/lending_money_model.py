"""R1 1.3 money model: expected collected fee inside 60 days per Josh hour (D3).

Ranks the morning list below the pinned stuck/active deals while LENDING_FEE_RANKING_ENABLED is on (G2c; default off
= the fixed tier order). Every value carries a label: MEASURED (computed from NDL's own data) or ESTIMATE (our
assumption, user-approved 2026-12-02 in 1.3-GAP-GRILL-DECISIONS.md G2a-d, waiting on client confirmation: Q35 points,
Q8/Q10). While any value a ranking uses is an estimate, the list header says so.

- POINTS: points NDL earns per loan, by (lender group, product); lender group "backflip" when Backflip fits the deal,
  else "other". Measured = median fee / loan amount of the slot's funded loans, only with >= MIN_FUNDED_PER_SLOT of
  them (one-time calc: ``python -m src.lending.morning_list.money --points``; paste its output here). Every other slot,
  and a product outside the three slots (bridge, unknown), uses the flat DEFAULT_POINTS estimate.
- CLOSE_RATE_60D: share of files at a stage that fund within 60 days. A ladder estimate per real loan stage (G2b); a
  lead with no loan file is at INTAKE. A stage switches to its measured rate once it has MIN_DEALS_PER_STAGE deals
  (the caller passes the measured rates, ``src/lending/morning_list/money.py``).
- JOSH_HOURS: relative time per product; 1 for every product (G2d, client question 10 assumption), so per-hour
  ranking equals fee ranking.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Mapping, Optional

MEASURED = "measured"
ESTIMATE = "estimate"
CONFIRMED = "confirmed"  # a value the client gave (LENDING_MONEY_MODEL_JSON)
SOURCES = (MEASURED, ESTIMATE, CONFIRMED)


@dataclass(frozen=True)
class Value:
    value: Decimal
    source: str  # MEASURED | ESTIMATE


@dataclass(frozen=True)
class FeeEstimate:
    per_hour: Decimal
    estimated: bool  # True when any input was an ESTIMATE


PRODUCTS: tuple[str, ...] = ("flip", "ground_up", "dscr")
LENDER_GROUPS: tuple[str, ...] = ("backflip", "other")
# Lender-box loan type (src.lending.contracts.LoanType value) -> money-model product.
PRODUCT_BY_LOAN_TYPE: dict[str, str] = {
    "FIX_AND_FLIP": "flip", "GROUND_UP_CONSTRUCTION": "ground_up", "DSCR_RENTAL": "dscr",
}

DEFAULT_POINTS = Decimal("2.0")
MIN_FUNDED_PER_SLOT = 3
# The one-time calc found fewer than MIN_FUNDED_PER_SLOT funded loans with a fee in every slot (or has not run yet):
# all slots are the flat estimate.
POINTS: dict[tuple[str, str], Value] = {
    (group, product): Value(DEFAULT_POINTS, ESTIMATE) for group in LENDER_GROUPS for product in PRODUCTS
}

NO_LOAN_FILE_STAGE = "INTAKE"
FUNDED_STAGE = "FUNDED"
CLOSE_RATE_WINDOW_DAYS = 60
CLOSE_RATE_60D: dict[str, Value] = {
    "INTAKE": Value(Decimal("0.05"), ESTIMATE),
    "FIT": Value(Decimal("0.15"), ESTIMATE),
    "SUBMITTED": Value(Decimal("0.35"), ESTIMATE),
    "ACCEPTED": Value(Decimal("0.50"), ESTIMATE),
    "TERM_SHEET_ISSUED": Value(Decimal("0.65"), ESTIMATE),
    "CLOSING": Value(Decimal("0.85"), ESTIMATE),
}
MIN_DEALS_PER_STAGE = 20
JOSH_HOURS: dict[str, Value] = {product: Value(Decimal(1), ESTIMATE) for product in PRODUCTS}
DEFAULT_JOSH_HOURS = Value(Decimal(1), ESTIMATE)

MeasuredRates = Mapping[str, tuple[Decimal, int]]  # stage -> (measured 60-day close rate, deals measured)


@dataclass(frozen=True)
class Tables:
    """The inputs in force: the defaults above, overlaid by LENDING_MONEY_MODEL_JSON (no code release to change)."""
    points: Mapping[tuple[str, str], Value] = field(default_factory=lambda: dict(POINTS))
    close_rates: Mapping[str, Value] = field(default_factory=lambda: dict(CLOSE_RATE_60D))
    josh_hours: Mapping[str, Value] = field(default_factory=lambda: dict(JOSH_HOURS))


def _value(raw: object, where: str) -> Value:
    """A bare number = CONFIRMED; or {"value": n, "source": "measured|estimate|confirmed"}."""
    if isinstance(raw, dict):
        number, source = raw.get("value"), raw.get("source", CONFIRMED)
    else:
        number, source = raw, CONFIRMED
    if source not in SOURCES or isinstance(number, bool) or not isinstance(number, (int, float, str)):
        raise ValueError(f"money model {where}: bad value or source")
    value = Decimal(str(number))
    if value < 0:
        raise ValueError(f"money model {where}: negative")
    return Value(value, source)


def tables_from_json(raw: Optional[str]) -> Tables:
    """Overlay the JSON setting on the defaults. Shape:
    {"points": {"other:flip": 2.5}, "close_rates": {"SUBMITTED": {"value": 0.4, "source": "estimate"}},
     "josh_hours": {"ground_up": 2}}. Raises ValueError on an unknown key or a bad value (the caller falls back)."""
    if not raw or not raw.strip():
        return Tables()
    data = json.loads(raw)
    if not isinstance(data, dict) or set(data) - {"points", "close_rates", "josh_hours"}:
        raise ValueError("money model: unknown top-level key")
    pts, rates, hours = dict(POINTS), dict(CLOSE_RATE_60D), dict(JOSH_HOURS)
    for key, raw_value in (data.get("points") or {}).items():
        group, _, product = str(key).partition(":")
        if group not in LENDER_GROUPS or product not in PRODUCTS:
            raise ValueError(f"money model points: unknown slot {key}")
        pts[(group, product)] = _value(raw_value, f"points {key}")
    for stage, raw_value in (data.get("close_rates") or {}).items():
        if stage not in CLOSE_RATE_60D:
            raise ValueError(f"money model close_rates: unknown stage {stage}")
        rate = _value(raw_value, f"close_rates {stage}")
        if rate.value > 1:
            raise ValueError(f"money model close_rates {stage}: above 1")
        rates[stage] = rate
    for product, raw_value in (data.get("josh_hours") or {}).items():
        if product not in PRODUCTS:
            raise ValueError(f"money model josh_hours: unknown product {product}")
        hours[product] = _value(raw_value, f"josh_hours {product}")
    return Tables(points=pts, close_rates=rates, josh_hours=hours)


def close_rate(stage: Optional[str], measured: Optional[MeasuredRates] = None,
               ladder: Optional[Mapping[str, Value]] = None) -> Optional[Value]:
    """The stage's measured rate once it has MIN_DEALS_PER_STAGE deals, else its ladder estimate; no stage (no loan
    file) = INTAKE. None for a stage with no rate (FUNDED, PAID)."""
    key = stage or NO_LOAN_FILE_STAGE
    given = (CLOSE_RATE_60D if ladder is None else ladder).get(key)
    if given is not None and given.source == CONFIRMED:
        return given  # a client-confirmed rate wins over a measured one
    found = (measured or {}).get(key)
    if found is not None and found[1] >= MIN_DEALS_PER_STAGE:
        return Value(found[0], MEASURED)
    return given


def points(product: Optional[str], backflip_fits: bool,
           table: Optional[Mapping[tuple[str, str], Value]] = None) -> Value:
    return (POINTS if table is None else table).get(("backflip" if backflip_fits else "other", product or ""), Value(DEFAULT_POINTS, ESTIMATE))


def expected_fee_per_hour(*, loan_amount: Optional[int], product: Optional[str], stage: Optional[str],
                          backflip_fits: bool, measured: Optional[MeasuredRates] = None,
                          tables: Optional[Tables] = None) -> Optional[FeeEstimate]:
    """loan amount x points x P(fund within 60 days | stage) / Josh hours, labelled estimated when any input is an
    estimate; None without a positive loan amount or a close rate for the stage."""
    if loan_amount is None or loan_amount <= 0:
        return None
    tables = tables or Tables()
    rate = close_rate(stage, measured, tables.close_rates)
    if rate is None:
        return None
    pts = points(product, backflip_fits, tables.points)
    hours = tables.josh_hours.get(product or "", DEFAULT_JOSH_HOURS)
    if not hours.value:
        return None
    per_hour = Decimal(loan_amount) * pts.value / Decimal(100) * rate.value / hours.value
    return FeeEstimate(per_hour=per_hour, estimated=ESTIMATE in (pts.source, rate.source, hours.source))
