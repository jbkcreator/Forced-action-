"""R1 0.10 gap fix (plan D5): the synthetic fixture edge states through the 1.7 packet validator (pure, no DB/PDF).

Each fixture document becomes the text a statement would carry (holder name + date); the validator's name and age
checks must flag the expired and cross-borrower states for every loan type and stay quiet on the clean one.
"""
from __future__ import annotations

import pytest

from src.lending.packaging.packet_validator import AgeLimits, FileContext, age_reasons, name_reasons
from tests.fixtures.synthetic_loans import AS_OF, PRODUCTS, loans

ITEM_CODES = {"bank_statement": "bank_statements", "pricing_sheet": "pricing_sheet",
              "purchase_contract": "purchase_agreement"}
LIMITS = AgeLimits(bank_statement_days=60, pricing_sheet_days=30)
OTHER_BORROWER = "Mark Stone"


def _reasons(loan):
    borrower = loan.loan_file.borrower
    entity = loan.loan_file.entity
    ctx = FileContext(persons=(f"{borrower.first_name} {borrower.last_name}",),
                      entities=(entity.name,) if entity else (), other_persons=(OTHER_BORROWER,))
    found = {}
    for doc in loan.documents:
        text = f"Account holder: {doc.owner_name}\nStatement date {doc.dated:%m/%d/%Y}"
        found[doc.kind] = age_reasons(text, ITEM_CODES[doc.kind], AS_OF, LIMITS) + name_reasons(text, ctx)
    return found


@pytest.mark.parametrize("product", PRODUCTS)
def test_clean_documents_raise_no_reason(product):
    (loan,) = loans(product=product, edge_case="clean")
    assert all(reasons == [] for reasons in _reasons(loan).values())


@pytest.mark.parametrize("product", PRODUCTS)
def test_expired_statement_and_pricing_sheet_are_flagged(product):
    (loan,) = loans(product=product, edge_case="expired_documents")
    found = _reasons(loan)
    assert any("75 days old (limit 60)" in r for r in found["bank_statement"])
    assert any("40 days old (limit 30)" in r for r in found["pricing_sheet"])
    assert found["purchase_contract"] == []


@pytest.mark.parametrize("product", PRODUCTS)
def test_another_borrowers_statement_is_flagged(product):
    (loan,) = loans(product=product, edge_case="cross_borrower_document")
    found = _reasons(loan)
    assert any(r.startswith("name not found") for r in found["bank_statement"])
    assert any(r.startswith("names another borrower") for r in found["bank_statement"])
    assert found["purchase_contract"] == []
