"""Staging guard (R1 1.8, D12): staging shares the production Postgres server and login, so a wrong ``DATABASE_URL``
in the staging ``.env`` would write test data into production. With ``LENDING_EXPECTED_DATABASE`` set, ``lending-api``
refuses to start unless ``DATABASE_URL`` names exactly that database. Unset (production) = no check.
"""
from __future__ import annotations

from sqlalchemy.engine import make_url


def check_expected_database(database_url: str, expected: str) -> None:
    if not expected:
        return
    actual = make_url(database_url).database
    if actual != expected:
        raise RuntimeError(f"LENDING_EXPECTED_DATABASE is {expected!r} but DATABASE_URL names another database: "
                           "refusing to start")
