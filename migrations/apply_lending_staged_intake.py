"""R1 1.8 staged intake: ``lending.intake_applications``, ``intake_tokens``, ``intake_lookups``, ``intake_uploads`` and
``intake_lookup_cache`` + ``intake_paid_calls``. Models in ``src/lending/models.py`` (``LendingIntake*``). Idempotent; adds no foreign key to
``web_leads`` or ``partners`` so it can run in any order. Apply to the staging database (``distress_dev``) first.

Usage:
    PYTHONPATH=. python migrations/apply_lending_staged_intake.py
"""
from __future__ import annotations

import logging

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Connection, Engine

from config.lending_staged_intake import APPLICATION_STAGES, LOOKUP_KINDS, LOOKUP_STATUSES, TOKEN_PURPOSES
from config.settings import get_settings
from src.lending.models import LENDING_SCHEMA

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def _in(values: tuple[str, ...]) -> str:
    return ", ".join(f"'{value}'" for value in values)


def apply_to(conn: Connection, schema: str = LENDING_SCHEMA) -> None:
    s = f'"{schema}"'
    for ddl in (
        f"CREATE SCHEMA IF NOT EXISTS {s}",
        f"""CREATE TABLE IF NOT EXISTS {s}.intake_applications (
            id          bigserial PRIMARY KEY,
            stage       varchar(10) NOT NULL DEFAULT 'draft'
                        CONSTRAINT ck_lending_intake_applications_stage CHECK (stage IN ({_in(APPLICATION_STAGES)})),
            purpose     varchar(20),
            refi_kind   varchar(20),
            loan_type   varchar(30),
            answers     text        NOT NULL DEFAULT '{{}}',
            partner_id  bigint,
            web_lead_id bigint,
            will_contact boolean    NOT NULL DEFAULT false,
            is_test     boolean     NOT NULL DEFAULT false,
            created_at  timestamptz NOT NULL DEFAULT now(),
            updated_at  timestamptz NOT NULL DEFAULT now(),
            stage1_at   timestamptz,
            stage2_at   timestamptz
        )""",
        f"CREATE INDEX IF NOT EXISTS ix_lending_intake_applications_web_lead_id ON {s}.intake_applications (web_lead_id)",
        f"""CREATE TABLE IF NOT EXISTS {s}.intake_tokens (
            id             bigserial PRIMARY KEY,
            application_id bigint      NOT NULL REFERENCES {s}.intake_applications (id),
            purpose        varchar(10) NOT NULL
                           CONSTRAINT ck_lending_intake_tokens_purpose CHECK (purpose IN ({_in(TOKEN_PURPOSES)})),
            token_hash     varchar(64) NOT NULL UNIQUE,
            expires_at     timestamptz NOT NULL,
            used_at        timestamptz,
            wrong_tries    smallint    NOT NULL DEFAULT 0,
            locked_at      timestamptz,
            created_at     timestamptz NOT NULL DEFAULT now()
        )""",
        f"CREATE INDEX IF NOT EXISTS ix_lending_intake_tokens_application_id ON {s}.intake_tokens (application_id)",
        f"""CREATE TABLE IF NOT EXISTS {s}.intake_lookups (
            id              bigserial PRIMARY KEY,
            application_id  bigint      NOT NULL REFERENCES {s}.intake_applications (id),
            kind            varchar(10) NOT NULL
                            CONSTRAINT ck_lending_intake_lookups_kind CHECK (kind IN ({_in(LOOKUP_KINDS)})),
            status          varchar(10) NOT NULL DEFAULT 'pending'
                            CONSTRAINT ck_lending_intake_lookups_status CHECK (status IN ({_in(LOOKUP_STATUSES)})),
            attempts        smallint    NOT NULL DEFAULT 0,
            next_attempt_at timestamptz,
            claimed_at      timestamptz,
            live_call_at    timestamptz,
            result          text,
            last_error      varchar(200),
            updated_at      timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT uq_lending_intake_lookups_application_kind UNIQUE (application_id, kind)
        )""",
        # The kind list grew after the first apply (ghl_note): replace the check so a re-run brings it up to date.
        f"ALTER TABLE {s}.intake_lookups DROP CONSTRAINT IF EXISTS ck_lending_intake_lookups_kind",
        f"ALTER TABLE {s}.intake_lookups ADD CONSTRAINT ck_lending_intake_lookups_kind "
        f"CHECK (kind IN ({_in(LOOKUP_KINDS)}))",
        f"CREATE INDEX IF NOT EXISTS ix_lending_intake_lookups_due ON {s}.intake_lookups (status, next_attempt_at)",
        f"""CREATE TABLE IF NOT EXISTS {s}.intake_paid_calls (
            id             bigserial PRIMARY KEY,
            kind           varchar(10) NOT NULL,
            application_id bigint      NOT NULL REFERENCES {s}.intake_applications (id),
            called_at      timestamptz NOT NULL
        )""",
        f"CREATE INDEX IF NOT EXISTS ix_lending_intake_paid_calls_kind_called_at ON {s}.intake_paid_calls (kind, called_at)",
        f"""CREATE TABLE IF NOT EXISTS {s}.intake_uploads (
            id                bigserial PRIMARY KEY,
            application_id    bigint       NOT NULL REFERENCES {s}.intake_applications (id),
            original_name     varchar(200) NOT NULL,
            stored_path       varchar(500) NOT NULL,
            content_type      varchar(80)  NOT NULL,
            size_bytes        integer      NOT NULL,
            quarantine_status varchar(12),
            quarantine_reason varchar(300),
            created_at        timestamptz  NOT NULL DEFAULT now()
        )""",
        f"CREATE INDEX IF NOT EXISTS ix_lending_intake_uploads_application_id ON {s}.intake_uploads (application_id)",
        f"""CREATE TABLE IF NOT EXISTS {s}.intake_lookup_cache (
            kind       varchar(10)  NOT NULL,
            cache_key  varchar(250) NOT NULL,
            result     text         NOT NULL,
            fetched_at timestamptz  NOT NULL DEFAULT now(),
            PRIMARY KEY (kind, cache_key)
        )""",
    ):
        conn.execute(text(ddl))


def apply(engine: Engine | None = None, schema: str = LENDING_SCHEMA) -> None:
    engine = engine or create_engine(get_settings().database_url, pool_pre_ping=True)
    with engine.begin() as conn:
        apply_to(conn, schema)
    logger.info("apply_lending_staged_intake complete (schema=%s).", schema)


if __name__ == "__main__":
    apply()
