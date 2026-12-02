"""R1 1.3 G2: the money model's inputs from NDL's own data, and the per-item fee for the morning list's ranking.

- ``fee_of``: the per-item expected fee per Josh hour (``config.lending_money_model``), with the stages' measured
  60-day close rates read once (``measured_close_rates``; a failed read keeps the ladder estimates).
- ``points_by_slot``: the one-time POINTS calc: per (lender group, product) slot, the median fee / loan amount (in
  points) of its funded loans when it has at least MIN_FUNDED_PER_SLOT, else the flat estimate. Read-only:

    python -m src.lending.morning_list.money --points

  logs one config line per slot, labelled measured or estimate, to paste into ``config/lending_money_model.py``.

Funded loans: a GHL opportunity entering a funded stage (``FUNDED_STAGE_KEYS``) with a fee (the stage webhook's
``monetary_value``, as in the cohort report), matched to the loan file on the same phone for loan amount and product;
lender group "backflip" when the file's routed lender is named Backflip. A fee with no matching file is not used.
"""
from __future__ import annotations

import argparse
import json
import logging
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from statistics import median
from typing import Any, Callable, Iterable, Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

from config.lending_cohorts import FEE_FIELD, FUNDED_STAGE_KEYS
from config.lending_money_model import (
    CLOSE_RATE_60D, CLOSE_RATE_WINDOW_DAYS, DEFAULT_POINTS, ESTIMATE, FUNDED_STAGE, LENDER_GROUPS, MEASURED,
    MIN_FUNDED_PER_SLOT, PRODUCT_BY_LOAN_TYPE, PRODUCTS, FeeEstimate, MeasuredRates, Tables, Value, expected_fee_per_hour, tables_from_json,
)
from src.lending.lendingflow import loan_type_code
from src.lending.morning_list.items import ListItem

logger = logging.getLogger(__name__)

FeeOf = Callable[[ListItem], Optional[FeeEstimate]]

# Each file's first applied entry into a ladder stage, old enough to judge, and whether it reached FUNDED within the
# window. Test files are left out.
_CLOSE_RATES = text("""
    WITH entries AS (
        SELECT e.loan_file_id, e.to_stage AS stage, min(e.created_at) AS entered
          FROM lending.loan_stage_events e JOIN lending.loan_files f ON f.id = e.loan_file_id
         WHERE e.outcome = 'applied' AND NOT f.is_test AND e.to_stage = ANY(:stages)
         GROUP BY e.loan_file_id, e.to_stage
    )
    SELECT en.stage, count(*) AS deals,
           count(*) FILTER (WHERE EXISTS (
               SELECT 1 FROM lending.loan_stage_events fe
                WHERE fe.loan_file_id = en.loan_file_id AND fe.to_stage = :funded AND fe.outcome = 'applied'
                  AND fe.created_at <= en.entered + make_interval(days => :days))) AS funded
      FROM entries en
     WHERE en.entered <= :matured
     GROUP BY en.stage
""")
_FUNDED_SAMPLES = text("""
    SELECT DISTINCT ON (e.id)
           COALESCE(NULLIF(e.raw_event ->> :fee_field, ''), e.raw_event -> 'customData' ->> :fee_field) AS fee,
           f.loan_amount, f.product, r.current_lender_name AS lender
      FROM lending.ghl_stage_events e
      JOIN lending.loan_files f ON f.borrower_phone = e.phone AND NOT f.is_test
      LEFT JOIN lending.file_routing r ON r.loan_file_id = f.id
     WHERE e.stage_key = ANY(:funded) AND e.phone IS NOT NULL
     ORDER BY e.id, f.created_at DESC
""")
_FEE = re.compile(r"[$,\s]")
BACKFLIP_PREFIX = "backflip"


def money_product(value: Optional[str]) -> Optional[str]:
    """A lead's or file's loan type in any of our spellings ("FIX_AND_FLIP", "Fix and flip", "flip") -> "flip" /
    "ground_up" / "dscr", else None (bridge, unknown)."""
    code = loan_type_code(value)
    return PRODUCT_BY_LOAN_TYPE.get(code) if code else None


def measured_close_rates(db: Session, now: datetime) -> MeasuredRates:
    """stage -> (share of its deals that funded within the window, deals measured), for deals that entered the stage
    at least the window ago."""
    rows = db.execute(_CLOSE_RATES, {"stages": sorted(CLOSE_RATE_60D), "funded": FUNDED_STAGE,
                                     "days": CLOSE_RATE_WINDOW_DAYS,
                                     "matured": now - timedelta(days=CLOSE_RATE_WINDOW_DAYS)}).mappings()
    return {row["stage"]: (Decimal(row["funded"]) / Decimal(row["deals"]), int(row["deals"]))
            for row in rows if row["deals"]}


def current_tables(raw: Optional[str] = None) -> Tables:
    """The money-model inputs in force: LENDING_MONEY_MODEL_JSON over the defaults. A bad setting falls back to the
    defaults (all labelled, so the list still says "estimated") and logs a warning."""
    if raw is None:
        from config.settings import get_settings

        raw = get_settings().lending_money_model_json
    try:
        return tables_from_json(raw)
    except (ValueError, ArithmeticError) as exc:  # json.JSONDecodeError is a ValueError
        logger.warning("[morning-list] LENDING_MONEY_MODEL_JSON ignored (%s); defaults used", type(exc).__name__)
        return Tables()


def fee_of(db: Session, now: datetime) -> FeeOf:
    """The per-item fee for this build. Backflip fit is not known at list time, so every item uses the "other" lender
    group (the same flat estimate today)."""
    try:
        with db.begin_nested():
            measured = measured_close_rates(db, now)
    except Exception as exc:  # class only: SQL errors embed bound parameters
        logger.warning("[morning-list] measured close rates not available (%s); ladder estimates used",
                       type(exc).__name__)
        measured = {}
    tables = current_tables()

    def fee(item: ListItem) -> Optional[FeeEstimate]:
        return expected_fee_per_hour(loan_amount=item.loan_amount, product=item.product, stage=item.stage,
                                     backflip_fits=False, measured=measured, tables=tables)

    return fee


@dataclass(frozen=True)
class FundedSample:
    lender_group: str
    product: str
    fee: Decimal
    loan_amount: Decimal

    @property
    def points(self) -> Decimal:
        return self.fee / self.loan_amount * Decimal(100)


def points_by_slot(samples: Iterable[FundedSample], min_funded: int = MIN_FUNDED_PER_SLOT
                   ) -> dict[tuple[str, str], Value]:
    """Median points per slot with at least ``min_funded`` funded loans (MEASURED), else the flat estimate."""
    by_slot: dict[tuple[str, str], list[Decimal]] = {}
    for sample in samples:
        by_slot.setdefault((sample.lender_group, sample.product), []).append(sample.points)
    out = {}
    for slot in ((g, p) for g in LENDER_GROUPS for p in PRODUCTS):
        found = by_slot.get(slot, [])
        out[slot] = (Value(Decimal(median(found)).quantize(Decimal("0.01")), MEASURED) if len(found) >= min_funded
                     else Value(DEFAULT_POINTS, ESTIMATE))
    return out


def _amount(value: Any) -> Optional[Decimal]:
    try:
        amount = Decimal(_FEE.sub("", str(value))) if value is not None else None
    except InvalidOperation:
        return None
    return amount if amount is not None and amount > 0 else None


def sample_from_row(row: Any) -> Optional[FundedSample]:
    fee, loan, product = _amount(row["fee"]), _amount(row["loan_amount"]), money_product(row["product"])
    if fee is None or loan is None or product is None:
        return None
    group = "backflip" if str(row["lender"] or "").strip().lower().startswith(BACKFLIP_PREFIX) else "other"
    return FundedSample(lender_group=group, product=product, fee=fee, loan_amount=loan)


def read_funded_samples(db: Session) -> list[FundedSample]:
    rows = db.execute(_FUNDED_SAMPLES, {"fee_field": FEE_FIELD, "funded": sorted(FUNDED_STAGE_KEYS)}).mappings()
    return [s for s in (sample_from_row(r) for r in rows) if s is not None]


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="R1 1.3 money model inputs (read-only).")
    parser.add_argument("--points", action="store_true", required=True,
                        help="log the LENDING_MONEY_MODEL_JSON points from funded loans")
    parser.parse_args(argv)
    if not logging.getLogger().handlers:
        logging.basicConfig(level=logging.INFO, format="%(message)s")
    from src.lending.db import lending_session

    with lending_session() as db:
        samples = read_funded_samples(db)
        rates = measured_close_rates(db, datetime.now(timezone.utc))
    logger.info("funded loans with a fee and a loan file: %d", len(samples))
    measured_points = {f"{group}:{product}": {"value": str(value.value), "source": value.source}
                       for (group, product), value in points_by_slot(samples).items() if value.source == MEASURED}
    logger.info("LENDING_MONEY_MODEL_JSON points (measured slots only; the others keep the flat estimate): %s",
                json.dumps({"points": measured_points}))
    for stage, (rate, deals) in sorted(rates.items()):
        logger.info("close rate %s: %.2f over %d deals", stage, rate, deals)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
