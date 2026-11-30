"""Staff view of one staged-intake application (R1 1.8 Done-when: "Sunbiz standing attaches automatically").

Prints the stage, purpose, loan type, referring partner, every Stage 2 answer (labelled as on the form; money with
$ and commas, choices by their label) and every background lookup with its result: Sunbiz
standing ("not checked" after the last failed attempt), parcel facts ("not available" when off or failed) and the
contract reading. No phone number, email or token is printed.

    python -m src.lending.staged_intake.show <application id>
"""
from __future__ import annotations

import argparse
import json
import logging
from typing import Any, Optional

from config.lending_staged_intake import (LOOKUP_CONTRACT, LOOKUP_FAILED, LOOKUP_PARCEL, LOOKUP_PENDING, LOOKUP_READY,
                                         LOOKUP_RUNNING, LOOKUP_SKIPPED, LOOKUP_SUNBIZ, Field)
from src.lending.db import lending_session
from src.lending.staged_intake import service

logger = logging.getLogger(__name__)

_FALLBACK = {LOOKUP_SUNBIZ: "not checked", LOOKUP_PARCEL: "not available", LOOKUP_CONTRACT: "not read"}


def _lookup_line(kind: str, lookup: Optional[dict[str, Any]]) -> str:
    if lookup is None:
        return f"{kind}: not requested"
    status, result = lookup["status"], lookup["result"] or {}
    if status != LOOKUP_READY:
        detail = f" ({result['reason']})" if status == LOOKUP_SKIPPED and "reason" in result else ""
        pending = status in {LOOKUP_PENDING, LOOKUP_RUNNING} or (status == LOOKUP_FAILED and "upload_id" in result)
        return f"{kind}: {'in progress' if pending else _FALLBACK[kind]}{detail}"
    return f"{kind}: {json.dumps(result, default=str)}"


def _answer(spec: Field, value: Any) -> str:
    if spec.kind == "money" and isinstance(value, (int, float)):
        return f"${int(value):,}"
    if spec.kind == "select":
        return dict(spec.options).get(value, str(value))
    return str(value)


def _deal_lines(application: service.Application) -> list[str]:
    """The Stage 2 answers given so far, in form order; unanswered ones are left out."""
    answers = application.answers
    lines = [f"  {spec.label}: {_answer(spec, answers[spec.key])}"
             for spec in service.stage2_fields(application.purpose) if answers.get(spec.key) not in (None, "")]
    return ["deal details:", *lines] if lines else ["deal details: none yet"]


def render(application: service.Application, lookups: dict[str, dict[str, Any]]) -> str:
    answers = application.answers
    lines = [
        f"application {application.id} · stage {application.stage} · purpose {application.purpose or '-'}"
        f" · loan type {application.loan_type or '-'} · web lead {application.web_lead_id or '-'}",
        f"referred by: {application.partner_name or '-'} · LLC: {answers.get('llc_name') or '-'}",
    ]
    lines.extend(_deal_lines(application))
    lines.extend(_lookup_line(kind, lookups.get(kind)) for kind in (LOOKUP_SUNBIZ, LOOKUP_PARCEL, LOOKUP_CONTRACT))
    return "\n".join(lines)


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("application_id", type=int)
    args = parser.parse_args(argv)
    with lending_session() as db:
        application = service.load(db, args.application_id)
        if application is None:
            logger.error("no intake application %s", args.application_id)
            return 1
        logger.info("\n%s", render(application, service.lookup_results(db, application.id)))
    return 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    raise SystemExit(main())
