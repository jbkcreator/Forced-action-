"""The live ``ParcelLookup`` (D8): ATTOM ``/property/expandedprofile``, one call per address.

Year built, tax amount + year and zoning come back in that one call (trial check, 26 Nov). Off unless
``LENDING_PARCEL_LOOKUP_ENABLED`` and ``ATTOM_API_KEY`` are set; the sweep caps paid calls per day and caches answers by
address. One attempt per call: the sweep owns retry and backoff. The key goes in a header and is never logged.
"""
from __future__ import annotations

import logging
from typing import Any, Callable, Optional

import requests

from config.settings import get_settings
from src.lending.staged_intake.ports import LookupFailed, ParcelFacts

logger = logging.getLogger(__name__)

ATTOM_URL = "https://api.gateway.attomdata.com/propertyapi/v1.0.0/property/expandedprofile"
TIMEOUT_SECONDS = 15
_NO_RESULT = "SUCCESSWITHOUTRESULT"


def _number(value: Any, kind: type) -> Any:
    try:
        return kind(value) if value not in (None, "") else None
    except (TypeError, ValueError):
        return None


def _get(data: Any, *path: str) -> Any:
    for key in path:
        if not isinstance(data, dict):
            return None
        data = data.get(key) if key in data else data.get(key[0].lower() + key[1:].lower())
    return data


def _params(address: str) -> dict[str, str]:
    """``123 Oak St, Tampa, FL 33602`` -> address1 ``123 Oak St`` + address2 ``Tampa, FL 33602``."""
    street, _, rest = address.partition(",")
    if rest.strip():
        return {"address1": street.strip(), "address2": rest.strip()}
    return {"address": address.strip()}


def _single_get(url: str, **kwargs: Any) -> Any:
    """One plain attempt. Deliberately not ``requests_get_with_retry``: it logs the exception text, which holds the
    request URL with the borrower's property address in its query; the sweep owns retry and logs the class only."""
    return requests.get(url, **kwargs)


class AttomParcel:
    def __init__(self, api_key: str, *, http_get: Optional[Callable[..., Any]] = None) -> None:
        self._key = api_key
        self._get = http_get or _single_get

    def lookup(self, address: str) -> ParcelFacts:
        try:
            response = self._get(ATTOM_URL, params=_params(address),
                                 headers={"apikey": self._key, "accept": "application/json"}, timeout=TIMEOUT_SECONDS)
        except Exception as exc:  # class only
            raise LookupFailed(f"ATTOM request failed ({type(exc).__name__})") from None
        try:
            body = response.json()
        except Exception:
            body = {}
        message = str(_get(body, "status", "msg") or "").replace(" ", "").upper()
        if message == _NO_RESULT or (response.status_code == 200 and not (body.get("property") or [])):
            return ParcelFacts(found=False)
        if response.status_code != 200:
            raise LookupFailed(f"ATTOM HTTP {response.status_code}")
        record = body["property"][0]
        lot = _get(record, "lot") or {}
        return ParcelFacts(
            year_built=_number(_get(record, "summary", "yearBuilt"), int),
            tax_amount=_number(_get(record, "assessment", "tax", "taxAmt"), float),
            tax_year=_number(_get(record, "assessment", "tax", "taxYear"), int),
            zoning=(lot.get("siteZoningIdent") or lot.get("zoningType") or None) if isinstance(lot, dict) else None,
        )


def default_parcel(api_key: Optional[str] = None) -> Optional[AttomParcel]:
    """None until ``ATTOM_API_KEY`` is set."""
    key = api_key if api_key is not None else get_settings().attom_api_key.get_secret_value()
    return AttomParcel(key) if key else None
