"""Lending Engine Wave 0 — compliance floor tables (schema ``lending``).

Own ``MetaData`` on purpose: keeps these tables out of ``Base.metadata`` so FA's
SQLite ``create_all`` fixtures never see a schema-qualified table. DDL is applied
by ``migrations/apply_lending_compliance.py`` (ADR 0024); see
lender-engine/dev2-compliance-floor/adr/0001-lending-schema-in-shared-fa-db.md.
"""
from __future__ import annotations

import uuid
from datetime import date, datetime, timezone
from typing import Any, Optional

from sqlalchemy import (
    ARRAY,
    BigInteger,
    Boolean,
    CheckConstraint,
    Date,
    ForeignKey,
    DateTime,
    Index,
    Integer,
    LargeBinary,
    MetaData,
    Numeric,
    SmallInteger,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from config.lending_after_hours_conversation import (CHANNELS as CONVERSATION_CHANNELS,
                                                     OPEN_STATES as CONVERSATION_OPEN_STATES, QUESTION_STATES,
                                                     STATES as CONVERSATION_STATES)
from config.lending_cohorts import REPLACEMENT_REQUESTED, REPLACEMENT_STATUSES
from config.lending_text_back import SLOT_HOLDING_SQL
from config.lending_staged_intake import (APPLICATION_STAGES as INTAKE_APPLICATION_STAGES, LOOKUP_KINDS as INTAKE_LOOKUP_KINDS,
                                         LOOKUP_STATUSES as INTAKE_LOOKUP_STATUSES, TOKEN_PURPOSES as INTAKE_TOKEN_PURPOSES)
from src.lending.contracts import DeclineReason, LoanStage

LENDING_SCHEMA = "lending"


class LendingBase(DeclarativeBase):
    metadata = MetaData(schema=LENDING_SCHEMA)


def _now() -> datetime:
    return datetime.now(timezone.utc)


class LendingSuppression(LendingBase):
    """Permanent opt-outs, litigators, explicit exclusions (spec §3.2)."""

    __tablename__ = "suppression_list"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    phone: Mapped[Optional[str]] = mapped_column(String(20), unique=True)  # phone_utils.normalize
    email: Mapped[Optional[str]] = mapped_column(String(255), unique=True)  # lower-cased
    reason: Mapped[str] = mapped_column(String(30), nullable=False)  # SuppressionReason: OPT_OUT / LITIGATOR / WARM_NETWORK
    source_channel: Mapped[str] = mapped_column(String(30), nullable=False)  # sms / email / dialer / backfill:*
    source_ref: Mapped[Optional[str]] = mapped_column(String(100))
    is_test: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))  # test row: left out of reports, never out of suppression or consent
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        CheckConstraint("phone IS NOT NULL OR email IS NOT NULL", name="ck_lending_suppression_identifier"),
    )


class LendingContact(LendingBase):
    """One dialable phone. ``last_dnc_scrub`` mirrors dnc_phone_checks.checked_at (spec §4.2)."""

    __tablename__ = "contacts"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    phone: Mapped[str] = mapped_column(String(20), nullable=False, unique=True)
    phone_hash: Mapped[Optional[str]] = mapped_column(String(64), index=True)  # joins opt_out_events.phone_hash
    email: Mapped[Optional[str]] = mapped_column(String(255))
    last_dnc_scrub: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    line_type: Mapped[Optional[str]] = mapped_column(String(20))  # Tracerfy phone_type (mobile/landline)
    line_type_source: Mapped[Optional[str]] = mapped_column(String(20))  # telnyx when the 0.11 fallback looked it up
    line_type_checked_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # when telnyx looked it up
    do_not_contact: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    nurture: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))  # phone blocked by DNC; email nurture only
    pinned_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # after-hours voicemail: call first next morning
    pinned_until: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # pin also ends at the first outbound attempt
    is_test: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))  # test traffic: left out of reports and caps, never out of suppression or consent
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))


class LendingOptOutEvent(LendingBase):
    """One opt-out and its per-store propagation timestamps (60 s evidence, spec §3.2)."""

    __tablename__ = "opt_out_events"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    channel: Mapped[str] = mapped_column(String(20), nullable=False)  # sms / email / dialer
    source_ref: Mapped[Optional[str]] = mapped_column(String(100))  # call id / message id
    phone_hash: Mapped[Optional[str]] = mapped_column(String(64))  # never raw phone
    actor: Mapped[Optional[str]] = mapped_column(String(100))  # caller seat
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    suppression_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    sms_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    email_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    dialer_removed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    ghl_dnd_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # GHL do-not-disturb set
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="pending", server_default="pending")  # OptOutStatus
    fa_table: Mapped[Optional[str]] = mapped_column(String(20))  # sms_opt_outs / email_opt_outs (poller origin)
    fa_row_id: Mapped[Optional[int]] = mapped_column(Integer)

    __table_args__ = (
        Index("idx_lending_opt_out_events_received", "received_at"),
        Index("idx_lending_opt_out_events_status", "status"),
        Index("uq_lending_opt_out_events_fa_row", "fa_table", "fa_row_id", unique=True,
              postgresql_where=text("fa_row_id IS NOT NULL")),
    )


class LendingLoadExclusion(LendingBase):
    """Why a pool record was not loaded — proves A2 from stored data."""

    __tablename__ = "load_exclusions"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    run_id: Mapped[str] = mapped_column(String(64), nullable=False)
    phone_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    reason: Mapped[str] = mapped_column(String(40), nullable=False)  # ReasonCode
    detail: Mapped[Optional[dict]] = mapped_column(JSONB)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (Index("idx_lending_load_exclusions_run", "run_id"),)


class LendingDncScrub(LendingBase):
    """Tracerfy results fetched by lending (spec §4.2). FA's dnc_phone_checks is
    read-only for lending (least privilege); both are consulted, freshest wins."""

    __tablename__ = "dnc_scrubs"

    phone: Mapped[str] = mapped_column(String(20), primary_key=True)  # phone_utils.normalize
    national_dnc: Mapped[bool] = mapped_column(Boolean, nullable=False)
    litigator: Mapped[bool] = mapped_column(Boolean, nullable=False)
    state_dnc: Mapped[bool] = mapped_column(Boolean, nullable=False)
    line_type: Mapped[Optional[str]] = mapped_column(String(20))
    checked_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    raw_result: Mapped[Optional[dict]] = mapped_column(JSONB)

    __table_args__ = (Index("idx_lending_dnc_scrubs_checked_at", "checked_at"),)


class LendingDialerHold(LendingBase):
    """A contact lending pulled from the dialer *temporarily* (calling window
    or attempt cap). The sweep restores only open holds, and never a suppressed
    number. Opt-out removals are permanent and never create a hold."""

    __tablename__ = "dialer_holds"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    phone: Mapped[str] = mapped_column(String(20), nullable=False)  # phone_utils.normalize
    reason: Mapped[str] = mapped_column(String(20), nullable=False)  # RemovalReason: call_window / attempt_cap
    held_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    released_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    release_reason: Mapped[Optional[str]] = mapped_column(String(20))  # restored / suppressed

    __table_args__ = (
        Index("uq_lending_dialer_holds_open", "phone", unique=True, postgresql_where=text("released_at IS NULL")),
    )


class LendingDialerLoadRecord(LendingBase):
    """One pool record loaded into the dialer, and what the caller sees for it.

    At most one active row per phone, so a call-time lookup by phone resolves
    to a single record. Earlier loads stay as inactive history; call events
    resolve by dialer_contact_id, or by the latest row loaded before the call.
    """

    __tablename__ = "dialer_load_records"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    run_id: Mapped[str] = mapped_column(String(64), nullable=False)
    pool: Mapped[str] = mapped_column(String(30), nullable=False)
    source_record_ref: Mapped[str] = mapped_column(String(100), nullable=False)
    phone: Mapped[str] = mapped_column(String(20), nullable=False)  # phone_utils.normalize (E.164)
    phone_hash: Mapped[str] = mapped_column(String(64), nullable=False)  # joins load_exclusions / opt_out_events
    campaign_tag: Mapped[Optional[str]] = mapped_column(String(40))
    borrower_name: Mapped[Optional[str]] = mapped_column(Text)
    entity_name: Mapped[Optional[str]] = mapped_column(Text)
    property_address: Mapped[Optional[str]] = mapped_column(Text)
    estimated_loan_value: Mapped[Optional[float]] = mapped_column(Numeric(14, 2))
    recent_permit_details: Mapped[Optional[str]] = mapped_column(Text)
    dialer_contact_id: Mapped[Optional[str]] = mapped_column(String(64))
    active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, server_default=text("true"))
    loaded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    deactivated_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    deactivation_reason: Mapped[Optional[str]] = mapped_column(String(40))
    # GHL contact sync (src/lending/ghl_load_sync.py): NULL status = not yet handled.
    ghl_sync_status: Mapped[Optional[str]] = mapped_column(String(40))  # a ghl_load_sync.SyncStatus value
    ghl_sync_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    ghl_synced_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    ghl_sync_error: Mapped[Optional[str]] = mapped_column(String(200))
    ghl_contact_id: Mapped[Optional[str]] = mapped_column(String(64))  # GHL contact the sync upserted (P1.1 jobs / P1.2 export key)

    __table_args__ = (
        Index("uq_lending_dialer_load_records_active_phone", "phone", unique=True,
              postgresql_where=text("active")),
        Index("idx_lending_dialer_load_records_phone_loaded", "phone", "loaded_at"),
        Index("idx_lending_dialer_load_records_run", "run_id"),
        Index("idx_lending_dialer_load_records_ghl_pending", "id",
              postgresql_where=text("active AND ghl_sync_status IS NULL")),
        Index("idx_lending_dialer_load_records_contact", "dialer_contact_id",
              postgresql_where=text("dialer_contact_id IS NOT NULL")),
        CheckConstraint("active OR deactivated_at IS NOT NULL", name="ck_lending_dialer_load_deactivated_at"),
    )


class LendingDialerUnconfirmedCreate(LendingBase):
    """A dialer create that failed ambiguously (timeout / 5xx): the contact may exist with no
    load row, so an opt-out cannot be reported complete for this phone until someone checks the
    dialer and sets ``resolved_at``."""

    __tablename__ = "dialer_unconfirmed_creates"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    run_id: Mapped[str] = mapped_column(String(64), nullable=False)
    phone: Mapped[str] = mapped_column(String(20), nullable=False)
    phone_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    source_record_ref: Mapped[str] = mapped_column(String(100), nullable=False)
    error_status: Mapped[Optional[int]] = mapped_column()  # HTTP status; NULL for a network error
    attempted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    resolved_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    resolution_note: Mapped[Optional[str]] = mapped_column(Text)

    __table_args__ = (
        Index("idx_lending_dialer_unconfirmed_creates_open", "phone", postgresql_where=text("resolved_at IS NULL")),
    )


class LendingCallDisposition(LendingBase):
    """One dialer call: attempt record, result code and delivery state (spec §4.4).

    Vendor-neutral on purpose: ``dialer_call_id`` / ``dialer_contact_id`` are whatever
    the dialer calls them. The disposition is validated in code (config/lending_dispositions),
    not by a CHECK, so an unknown code is stored raw in ``disposition_raw`` and never dropped.
    """

    __tablename__ = "call_dispositions"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    dialer_call_id: Mapped[str] = mapped_column(String(100), nullable=False, unique=True)
    direction: Mapped[Optional[str]] = mapped_column(String(20))
    phone: Mapped[Optional[str]] = mapped_column(String(20))
    caller_seat: Mapped[Optional[str]] = mapped_column(String(100))
    caller_name: Mapped[Optional[str]] = mapped_column(String(200))
    caller_id_number: Mapped[Optional[str]] = mapped_column(String(50))  # outbound DID shown to the borrower
    campaign_tag: Mapped[Optional[str]] = mapped_column(String(50))
    dialer_contact_id: Mapped[Optional[str]] = mapped_column(String(64))
    disposition: Mapped[Optional[str]] = mapped_column(String(50))  # a config DISPOSITIONS code, else NULL
    disposition_raw: Mapped[Optional[str]] = mapped_column(String(100))  # exactly what the dialer sent
    disposition_list_version: Mapped[Optional[str]] = mapped_column(String(20))
    unfunded_cause: Mapped[Optional[str]] = mapped_column(String(30))
    unfunded_cause_provisional: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    talk_duration_sec: Mapped[Optional[int]] = mapped_column()
    call_started_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    call_ended_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    disposition_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    disposition_missing_alerted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    recording_disclosure_logged: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    recording_ref: Mapped[Optional[str]] = mapped_column(String(500))
    booking_blocked: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    sheet_synced_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    sheet_synced_disposition: Mapped[Optional[str]] = mapped_column(String(50))
    slack_posted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    slack_posted_disposition: Mapped[Optional[str]] = mapped_column(String(50))
    slack_ts: Mapped[Optional[str]] = mapped_column(String(50))
    opt_out_propagated_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    transcript_status: Mapped[Optional[str]] = mapped_column(String(20))  # T-12: NULL pending, done, missing, failed, deferred
    transcript_attempted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # T-12: last not-ready fetch
    transcript_attempts: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=0, server_default=text("0"))  # temporary extraction errors
    raw_event: Mapped[dict] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    # Go Live call log (WP-GL-1)
    queue: Mapped[Optional[str]] = mapped_column(String(30))
    source_tag: Mapped[Optional[str]] = mapped_column(String(40))
    seat_group: Mapped[Optional[str]] = mapped_column(String(10))
    consent_checked_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # last on-call "yes" read
    # recorded | none (BatchDialer, set on ingest). Rows from before 2026-11 may still hold pending/readable/forbidden/missing.
    recording_status: Mapped[Optional[str]] = mapped_column(String(12))
    recording_checked_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # unused since 2026-11 (recording check removed)
    recording_view_url: Mapped[Optional[str]] = mapped_column(String(500))  # where the recording plays (BatchDialer contact / GHL conversation page); recorded calls only
    dialer_campaign_id: Mapped[Optional[str]] = mapped_column(String(64))  # BatchDialer campaign (scoreboard)
    # batchdialer (CDR poller) | ghl (calls made in GoHighLevel, imported for the 14-day follow-up). Dialer-only
    # jobs (delivery, missing-disposition alert, soft approval cards) act on batchdialer rows only.
    call_source: Mapped[str] = mapped_column(String(20), nullable=False, default="batchdialer",
                                             server_default=text("'batchdialer'"))
    # A NURTURE call whose gate check failed (G2: replaces the old GATE_FAILED_NURTURE code); NULL = not reported.
    gate_failed: Mapped[Optional[bool]] = mapped_column(Boolean)
    # BatchDialer result written to the GHL contact (src/lending/bd_result_to_ghl.py); rewritten when the code changes.
    ghl_note_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    ghl_note_disposition: Mapped[Optional[str]] = mapped_column(String(50))
    ghl_note_attempts: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=0, server_default=text("0"))
    # A GHL call's result written to the BatchDialer contact card (src/lending/ghl_result_to_bd.py).
    bd_note_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    bd_note_disposition: Mapped[Optional[str]] = mapped_column(String(50))
    bd_note_attempts: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=0, server_default=text("0"))

    __table_args__ = (
        Index("idx_lending_call_dispositions_phone_ended", "phone", "call_ended_at"),
        Index("idx_lending_call_dispositions_seat_ended", "caller_seat", "call_ended_at"),
        Index("idx_lending_call_dispositions_dialer_campaign_ended", "dialer_campaign_id", "call_ended_at"),
        Index(
            "idx_lending_call_dispositions_undelivered",
            "disposition_at",
            postgresql_where=text(
                "sheet_synced_disposition IS DISTINCT FROM disposition "
                "OR slack_posted_disposition IS DISTINCT FROM disposition"
            ),
        ),
    )


class LendingMissedCallEvent(LendingBase):
    """An unanswered call, queued for the missed-call text (one per contact per ET day).

    #319 only records the event; the sender that consumes ``status='pending'`` is a separate task.
    """

    __tablename__ = "missed_call_events"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    dialer_call_id: Mapped[str] = mapped_column(String(100), nullable=False, unique=True)
    phone: Mapped[str] = mapped_column(String(20), nullable=False)
    event_date_et: Mapped[date] = mapped_column(Date, nullable=False)
    caller_id_number: Mapped[Optional[str]] = mapped_column(String(50))
    property_address: Mapped[Optional[str]] = mapped_column(String(300))
    reason: Mapped[Optional[str]] = mapped_column(String(300))
    status: Mapped[str] = mapped_column(String(24), nullable=False, default="pending", server_default="pending")
    # pending / sending / sent / send_unknown / dry_run / failed / blocked / duplicate_day / skipped_*
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    decided_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    template_key: Mapped[Optional[str]] = mapped_column(String(20))
    provider_message_id: Mapped[Optional[str]] = mapped_column(String(100))

    __table_args__ = (
        Index("uq_lending_missed_call_phone_day", "phone", "event_date_et", unique=True, postgresql_where=text(SLOT_HOLDING_SQL)),
        Index("idx_lending_missed_call_events_pending", "created_at", postgresql_where=text("status = 'pending'")),
    )


class LendingTextConsent(LendingBase):
    """Evidence that a number agreed to automated texts (client Q27). Revoked rows never gate-pass."""

    __tablename__ = "text_consents"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    phone: Mapped[str] = mapped_column(String(20), nullable=False)  # phone_utils.normalize
    source: Mapped[str] = mapped_column(String(20), nullable=False)  # inbound_call / inbound_text / web_form / on_call_yes
    call_id: Mapped[Optional[str]] = mapped_column(String(100))
    captured_by: Mapped[Optional[str]] = mapped_column(String(200))  # caller name for on_call_yes
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    revoked_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    # R1 0.1: ConsentRecord link. No ForeignKey here: apply_lending_pr319_client_feedback.py creates this table from the
    # model, possibly before loan_files exists; apply_lending_loan_state_machine.py adds fk_text_consents_loan_file.
    loan_file_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    schema_version: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=1, server_default=text("1"))

    __table_args__ = (Index("uq_lending_text_consents_phone_source", "phone", "source", unique=True),)


class LendingGhlStageEvent(LendingBase):
    """A GHL opportunity entering a pipeline stage (workflow webhook). One row per opportunity + stage:
    a redelivered webhook is a no-op, so the scoreboard counts each stage entry once."""

    __tablename__ = "ghl_stage_events"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    ghl_opportunity_id: Mapped[str] = mapped_column(String(100), nullable=False)
    pipeline_id: Mapped[Optional[str]] = mapped_column(String(100))
    stage_name: Mapped[str] = mapped_column(String(100), nullable=False)  # as GHL sent it
    stage_key: Mapped[str] = mapped_column(String(100), nullable=False)  # lower-cased, for matching config
    phone: Mapped[Optional[str]] = mapped_column(String(20))  # phone_utils.normalize
    booked_by: Mapped[Optional[str]] = mapped_column(String(200))  # fallback when no BOOKED call matches the phone
    event_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    raw_event: Mapped[dict] = mapped_column(JSONB, nullable=False)

    __table_args__ = (
        Index("uq_lending_ghl_stage_events_opp_stage", "ghl_opportunity_id", "stage_key", unique=True),
        Index("idx_lending_ghl_stage_events_stage_at", "stage_key", "event_at"),
    )


class LendingGhlDispositionEvent(LendingBase):
    """A GHL call outcome posted by the disposition workflow (G3), held until the GHL call import has stored its
    call and src.lending.ghl_disposition_match attaches it (matched_call_id). One row per delivery."""

    __tablename__ = "ghl_disposition_events"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now,
                                                  server_default=text("now()"))
    contact_id: Mapped[Optional[str]] = mapped_column(String(100))  # GHL contact id
    phone: Mapped[Optional[str]] = mapped_column(String(20))  # phone_utils.normalize
    disposition_raw: Mapped[str] = mapped_column(String(100), nullable=False)  # as GHL sent it
    code: Mapped[str] = mapped_column(String(50), nullable=False)  # a config DISPOSITIONS code
    gate_failed: Mapped[Optional[bool]] = mapped_column(Boolean)
    ghl_call_id: Mapped[Optional[str]] = mapped_column(String(100))  # GHL call message id, when the workflow sends it
    caller_name: Mapped[Optional[str]] = mapped_column(String(200))
    called_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    matched_call_id: Mapped[Optional[int]] = mapped_column(Integer, ForeignKey("lending.call_dispositions.id"))
    matched_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    alerted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # unmatched alert posted
    raw_event: Mapped[dict] = mapped_column(JSONB, nullable=False)

    __table_args__ = (
        Index("idx_lending_ghl_disposition_events_pending", "received_at",
              postgresql_where=text("matched_call_id IS NULL")),
    )


class LendingMissedCallText(LendingBase):
    """One decision per unanswered call for the missed-call text (WP-GL-9): sent or why not."""

    __tablename__ = "missed_call_texts"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    dialer_call_id: Mapped[str] = mapped_column(String(100), nullable=False, unique=True)
    phone: Mapped[str] = mapped_column(String(20), nullable=False)  # phone_utils.normalize
    event_date_et: Mapped[datetime] = mapped_column(Date, nullable=False)
    outcome: Mapped[str] = mapped_column(String(30), nullable=False)  # sent / dry_run / skipped_* (incl. skipped_sms_gate)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        Index("uq_lending_missed_call_texts_sent_day", "phone", "event_date_et", unique=True,
              postgresql_where=text("outcome = 'sent'")),
    )


class LendingWebLead(LendingBase):
    """One nextdeallending.com form submission (WP-GL-11), stored before any GHL call.

    ``sms_consent`` (text messages only), ``call_consent`` (calls only) and ``deal_drop_optin`` (the weekly
    Deal Drop by email) are three separate boxes and hold exactly what the visitor ticked, with the label
    text, page URL, IP and timestamp that make it evidence. A later unticked submission never
    edits an earlier row; every submission is its own row. ``ghl_status`` is the delivery
    state: pending -> synced / contact_only (no new-lead stage configured) / failed; ``excluded`` = owner-occupied
    (Chunk 1 Addendum 1.1.2), never delivered.
    """

    __tablename__ = "web_leads"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    phone: Mapped[str] = mapped_column(String(20), nullable=False)  # phone_utils.normalize
    email: Mapped[Optional[str]] = mapped_column(String(255))  # lower-cased
    property_city: Mapped[Optional[str]] = mapped_column(String(80))
    deal_type: Mapped[Optional[str]] = mapped_column(String(60))
    completed_projects_3y: Mapped[Optional[str]] = mapped_column(String(30))
    loan_amount: Mapped[Optional[int]] = mapped_column(BigInteger)  # whole dollars; the form's text is parsed (web_leads._loan_amount)
    property_address: Mapped[Optional[str]] = mapped_column(String(200))
    property_state: Mapped[Optional[str]] = mapped_column(String(40))  # USPS code when recognised, else as sent
    credit_band: Mapped[Optional[str]] = mapped_column(String(20))  # as the form sent it
    sms_consent: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    call_consent: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    deal_drop_optin: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    consent_text: Mapped[Optional[str]] = mapped_column(Text)  # the text box's label the visitor saw, verbatim
    consent_text_matches: Mapped[Optional[bool]] = mapped_column(Boolean)  # equals config.lending_web.SMS_CONSENT_TEXT
    call_consent_text: Mapped[Optional[str]] = mapped_column(Text)  # the call box's label the visitor saw, verbatim
    call_consent_text_matches: Mapped[Optional[bool]] = mapped_column(Boolean)  # equals config.lending_web.CALL_CONSENT_TEXT
    # P2.1 box 4: calls from the AI voice assistant only (the Voice AI gate)
    ai_call_consent: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    ai_call_consent_text: Mapped[Optional[str]] = mapped_column(Text)  # the AI box's label the visitor saw, verbatim
    ai_call_consent_text_matches: Mapped[Optional[bool]] = mapped_column(Boolean)  # equals AI_CALL_CONSENT_TEXT
    page_url: Mapped[Optional[str]] = mapped_column(String(300))
    ip_address: Mapped[Optional[str]] = mapped_column(String(45))
    user_agent: Mapped[Optional[str]] = mapped_column(String(300))
    suppressed: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    suppression_reason: Mapped[Optional[str]] = mapped_column(String(30))  # suppression_list | do_not_contact; NULL when not suppressed
    ghl_status: Mapped[str] = mapped_column(String(20), nullable=False, default="pending", server_default=text("'pending'"))
    ghl_contact_id: Mapped[Optional[str]] = mapped_column(String(64))
    ghl_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    ghl_last_error: Mapped[Optional[str]] = mapped_column(String(200))
    ghl_last_attempt_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    ghl_synced_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    ghl_alerted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # Slack warning sent: not in GHL after the alert wait
    is_test: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))  # test traffic: left out of reports and caps, never out of suppression or consent
    returning_alerted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # 1.2.2 ops alert posted once
    occupancy: Mapped[str] = mapped_column(String(20), nullable=False, default="unknown", server_default=text("'unknown'"))  # config.lending_occupancy
    # Website lead -> BatchDialer "Website" campaign (src/lending/lendingflow_dialer.py, source WEBSITE); same columns
    # and statuses as lendingflow_leads. Leads stored before the migration are 'preexisting' and never loaded.
    dialer_status: Mapped[str] = mapped_column(String(20), nullable=False, default="pending", server_default=text("'pending'"))
    dialer_block_reason: Mapped[Optional[str]] = mapped_column(String(40))
    dialer_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    dialer_failures: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    dialer_last_error: Mapped[Optional[str]] = mapped_column(String(200))
    dialer_claimed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    dialer_next_attempt_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    dialer_loaded_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    dialer_removed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    dialer_ghl_checked_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    duplicate_of: Mapped[Optional[int]] = mapped_column(ForeignKey("lending.web_leads.id"))
    handled_in_ghl_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    handled_in_ghl_reason: Mapped[Optional[str]] = mapped_column(String(30))

    __table_args__ = (
        CheckConstraint("ghl_status IN ('pending', 'synced', 'contact_only', 'failed', 'excluded')", name="ck_lending_web_leads_ghl_status"),
        Index("idx_lending_web_leads_delivery", "ghl_status", "received_at"),
        Index("idx_lending_web_leads_phone", "phone", "received_at"),
    )


class LendingSoftApprovalCard(LendingBase):
    """The Slack card posted for one finished call (T-08): one per call, claimed before posting."""

    __tablename__ = "soft_approval_cards"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    dialer_call_id: Mapped[str] = mapped_column(String(100), nullable=False, unique=True)
    phone: Mapped[str] = mapped_column(String(20), nullable=False)  # phone_utils.normalize
    channel: Mapped[Optional[str]] = mapped_column(String(40))
    message_ts: Mapped[Optional[str]] = mapped_column(String(50))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))


class LendingSoftApproval(LendingBase):
    """The Call-One soft approval for one lead (T-08), keyed by normalized phone.

    Interim "deal record": the Person/Property/Deal tables arrive with T-11. One row per lead; a
    resubmission with changed figures updates it in place and appends the replaced values to ``history``.
    ``pdf`` is NULL unless ``status`` is ``generated``. ``lender_key`` is internal; the PDF never names it.
    ``lead_ref`` is the ``lendingflow_leads.lead_uuid`` the submission assessed (NULL when no lead was found); the
    pre-qual letter is sent for that lead only, never for a newer lead on the same phone.
    """

    __tablename__ = "soft_approvals"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    phone: Mapped[str] = mapped_column(String(20), nullable=False, unique=True)  # phone_utils.normalize
    dialer_call_id: Mapped[str] = mapped_column(String(100), nullable=False)  # call of the latest submission
    lead_ref: Mapped[Optional[str]] = mapped_column(String(36))
    status: Mapped[str] = mapped_column(String(30), nullable=False)
    reason: Mapped[Optional[str]] = mapped_column(String(60))
    lender_key: Mapped[Optional[str]] = mapped_column(String(60))
    facts: Mapped[dict] = mapped_column(JSONB, nullable=False)
    figures: Mapped[Optional[dict]] = mapped_column(JSONB)
    pdf: Mapped[Optional[bytes]] = mapped_column(LargeBinary)
    template_version: Mapped[Optional[str]] = mapped_column(String(20))
    submitted_by: Mapped[Optional[str]] = mapped_column(String(40))  # Slack user id
    history: Mapped[list] = mapped_column(JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        CheckConstraint(
            "status IN ('generated', 'no_fit', 'no_lead', 'out_of_scope', 'terms_unconfirmed', 'render_failed')",
            name="ck_lending_soft_approvals_status",
        ),
    )


class LendingLenderRuleValue(LendingBase):
    """One lender parameter and its status (T-05, Josh A1): one row per lender key and field.

    A row per field, not a column per field, so a field Josh changes his mind about is a new or edited
    row, never a migration. ``value`` is JSON (number, string, list or null); the loader in
    ``src/lending/lender_rules_store.py`` validates it. ``status`` is confirmed / placeholder /
    confirm_at_submission. ``lender_key`` and ``field`` are the names in ``config/lender_matrix.py``.
    """

    __tablename__ = "lender_rule_values"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    lender_key: Mapped[str] = mapped_column(String(60), nullable=False)
    field: Mapped[str] = mapped_column(String(60), nullable=False)
    value: Mapped[Any] = mapped_column(JSONB, nullable=False, server_default=text("'null'::jsonb"))
    status: Mapped[str] = mapped_column(String(30), nullable=False, default="placeholder", server_default=text("'placeholder'"))
    note: Mapped[Optional[str]] = mapped_column(Text)
    updated_by: Mapped[Optional[str]] = mapped_column(String(60))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    # L1: the ET date this value and status take effect; a row dated later is not applied until then.
    effective_from: Mapped[date] = mapped_column(Date, nullable=False, server_default=text("(now() AT TIME ZONE 'America/New_York')::date"))

    __table_args__ = (
        CheckConstraint(
            "status IN ('confirmed', 'placeholder', 'confirm_at_submission')",
            name="ck_lending_lender_rule_values_status",
        ),
        Index("uq_lending_lender_rule_values_key_field", "lender_key", "field", unique=True),
    )


class LendingAgentHaltState(LendingBase):
    """Cora's kill switch: one row, read by every Cora process before it acts (packages/agent_core/halt.py)."""

    __tablename__ = "agent_halt_state"

    id: Mapped[int] = mapped_column(SmallInteger, primary_key=True, autoincrement=False)
    halted: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    reason: Mapped[str] = mapped_column(Text, nullable=False, default="", server_default=text("''"))
    set_by: Mapped[Optional[str]] = mapped_column(String(32))  # Slack user id
    set_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (CheckConstraint("id = 1", name="ck_agent_halt_state_single_row"),)


class LendingAgentMemory(LendingBase):
    """Cora's standing rules, compiled into <standing_rules> on every turn (packages/agent_core/memory.py).

    Columns exactly as the CORA-CORE specification gives them; rules are deactivated, never deleted.
    """

    __tablename__ = "agent_memory"

    memory_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, server_default=text("gen_random_uuid()"))
    category: Mapped[str] = mapped_column(String(64), nullable=False)
    rule_text: Mapped[str] = mapped_column(Text, nullable=False)
    source_thread_ts: Mapped[Optional[str]] = mapped_column(String(64))  # Slack thread the rule was given in
    is_active: Mapped[Optional[bool]] = mapped_column(Boolean, server_default=text("true"))
    created_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), server_default=text("CURRENT_TIMESTAMP"))


class LendingPendingAction(LendingBase):
    """One external send Cora drafted, frozen until an approver clicks (packages/agent_core/pending_actions.py)."""

    __tablename__ = "pending_actions"

    action_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    tool_name: Mapped[str] = mapped_column(String(100), nullable=False)
    channel: Mapped[str] = mapped_column(String(64), nullable=False)  # relay executor key, e.g. ghl_sms
    payload: Mapped[dict] = mapped_column(JSONB, nullable=False)  # exactly what is sent on approval
    summary: Mapped[str] = mapped_column(Text, nullable=False, default="", server_default=text("''"))
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="pending", server_default=text("'pending'"))
    requested_by: Mapped[Optional[str]] = mapped_column(String(32))
    source_channel: Mapped[Optional[str]] = mapped_column(String(32))
    source_thread_ts: Mapped[Optional[str]] = mapped_column(String(64))
    card_channel: Mapped[Optional[str]] = mapped_column(String(32))
    card_ts: Mapped[Optional[str]] = mapped_column(String(64))
    decided_by: Mapped[Optional[str]] = mapped_column(String(32))  # approved or rejected it
    decided_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    revised_by: Mapped[Optional[str]] = mapped_column(String(32))  # opened the last revision
    held_reason: Mapped[Optional[str]] = mapped_column(String(32))  # R1 0.4: why a held action waits for review
    revision_note: Mapped[Optional[str]] = mapped_column(Text)
    revisions: Mapped[list] = mapped_column(JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb"))  # replaced drafts, oldest first
    recipient_phone: Mapped[Optional[str]] = mapped_column(String(20))  # phone_utils.normalize; read by the send-time opt-out check
    recipient_email: Mapped[Optional[str]] = mapped_column(String(255))  # lower-cased
    contact_ref: Mapped[Optional[str]] = mapped_column(String(64))
    deal_ref: Mapped[Optional[str]] = mapped_column(String(64))
    idempotency_key: Mapped[Optional[str]] = mapped_column(String(128))  # e.g. the model's tool_use_id; a repeat returns the same row
    expires_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    executed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    provider_ref: Mapped[Optional[str]] = mapped_column(String(200))
    error: Mapped[Optional[str]] = mapped_column(Text)  # long digit runs masked
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        CheckConstraint(
            "status IN ('pending', 'revising', 'approved', 'rejected', 'sending', 'sent', 'failed', 'blocked', 'expired', 'held')",
            name="ck_pending_actions_status",
        ),
        Index("ix_pending_actions_status", "status", "decided_at"),
        Index("uq_pending_actions_idempotency_key", "idempotency_key", unique=True),
        Index("ix_pending_actions_revised_by", "revised_by", postgresql_where=text("status = 'revising'")),
        Index("ix_pending_actions_expires_at", "expires_at", postgresql_where=text("status IN ('pending', 'revising')")),
    )


class LendingPrequalLetter(LendingBase):
    """One Minute-5 pre-qualification letter per lead (T-07), queued before any render or GHL call.

    The unique (lead_source, lead_ref) key is the once-per-lead guard: a retried or re-delivered
    lead never queues a second letter. The four core fields are kept so a retry can re-render.
    ``status``: pending -> sending (claimed) -> sent / skipped (no fitting lender) / failed (retried);
    a ``sending`` row whose outcome was never saved becomes ``uncertain`` (checked by hand, never resent).
    """

    __tablename__ = "prequal_letters"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    lead_source: Mapped[str] = mapped_column(String(30), nullable=False)  # e.g. lendingflow
    lead_ref: Mapped[str] = mapped_column(String(64), nullable=False)  # the source's own lead id
    ghl_contact_id: Mapped[str] = mapped_column(String(64), nullable=False)
    credit_band: Mapped[str] = mapped_column(String(40), nullable=False)
    loan_amount: Mapped[int] = mapped_column(BigInteger, nullable=False)
    property_state: Mapped[str] = mapped_column(String(20), nullable=False)
    loan_type: Mapped[str] = mapped_column(String(40), nullable=False)
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="pending", server_default=text("'pending'"))
    skip_reason: Mapped[Optional[str]] = mapped_column(String(60))
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    last_attempt_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    last_error: Mapped[Optional[str]] = mapped_column(String(200))
    sent_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))

    __table_args__ = (
        CheckConstraint("status IN ('pending', 'sending', 'sent', 'skipped', 'failed', 'uncertain')",
                        name="ck_lending_prequal_letters_status"),
        Index("uq_lending_prequal_letters_lead", "lead_source", "lead_ref", unique=True),
        Index("idx_lending_prequal_letters_delivery", "status", "created_at"),
    )


class LendingLendingFlowLead(LendingBase):
    """One deduplicated LendingFlow lead (T-11): the Deal record, linked to its Person (``lending.contacts``).

    Two UNIQUE keys enforce dedupe in the database: ``vendor_lead_id`` and ``dedupe_hash``
    (sha256 of normalized phone + lower-cased email). ``ghl_status``: pending -> synced /
    contact_only / failed; ``skipped`` = suppressed number, never pushed. ``event_emitted_at``
    is set once the ``LendingFlowLeadCreated`` event was emitted; ``followup_done_at`` once the event and the
    pre-qual hand-off both succeeded (the sweep redoes a synced lead whose follow-ups never finished). ``raw_payload`` is kept for reparse.
    """

    __tablename__ = "lendingflow_leads"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    lead_uuid: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False, unique=True, default=uuid.uuid4,
                                                 server_default=text("gen_random_uuid()"))
    vendor_lead_id: Mapped[str] = mapped_column(String(100), nullable=False)
    dedupe_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    contact_id: Mapped[Optional[int]] = mapped_column(ForeignKey("lending.contacts.id"))
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    first_name: Mapped[Optional[str]] = mapped_column(String(80))
    last_name: Mapped[Optional[str]] = mapped_column(String(80))
    phone: Mapped[str] = mapped_column(String(20), nullable=False)  # phone_utils.normalize
    email: Mapped[Optional[str]] = mapped_column(String(255))  # lower-cased
    credit_band: Mapped[Optional[str]] = mapped_column(String(40))
    credit_band_min_fico: Mapped[Optional[int]] = mapped_column(Integer)
    loan_amount: Mapped[Optional[int]] = mapped_column(BigInteger)  # = loan_amount_min (event / pre-qual input)
    loan_amount_range: Mapped[Optional[str]] = mapped_column(String(40))  # raw band, e.g. "$500K - $1M"
    loan_amount_min: Mapped[Optional[int]] = mapped_column(BigInteger)
    loan_amount_max: Mapped[Optional[int]] = mapped_column(BigInteger)
    loan_type: Mapped[Optional[str]] = mapped_column(String(40))
    property_state: Mapped[Optional[str]] = mapped_column(String(20))  # USPS code
    property_address: Mapped[Optional[str]] = mapped_column(String(200))
    property_city: Mapped[Optional[str]] = mapped_column(String(80))
    property_zip: Mapped[Optional[str]] = mapped_column(String(10))
    lead_source_campaign: Mapped[Optional[str]] = mapped_column(String(100))  # LendingFlow "Source"
    submitted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # borrower submit time on LendingFlow
    consent_status: Mapped[str] = mapped_column(String(10), nullable=False, default="missing", server_default=text("'missing'"))
    suppressed: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    suppression_reason: Mapped[Optional[str]] = mapped_column(String(30))
    ghl_status: Mapped[str] = mapped_column(String(20), nullable=False, default="pending", server_default=text("'pending'"))
    ghl_contact_id: Mapped[Optional[str]] = mapped_column(String(64))
    ghl_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    ghl_last_error: Mapped[Optional[str]] = mapped_column(String(200))
    ghl_last_attempt_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    ghl_synced_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    ghl_alerted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    event_emitted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    followup_done_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # event emitted AND pre-qual handed off
    intro_sms_tagged_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # T-09: ready tag added (starts the GHL intro text); NULL = not yet, or held for the send window
    duplicate_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    last_duplicate_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    is_test: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))  # test traffic: left out of reports and caps, never out of suppression or consent
    raw_payload: Mapped[Any] = mapped_column(JSONB, nullable=False)
    # LendingFlow -> BatchDialer (src/lending/lendingflow_dialer.py). Leads that existed before the migration are
    # 'preexisting' and never loaded.
    dialer_status: Mapped[str] = mapped_column(String(20), nullable=False, default="pending", server_default=text("'pending'"))
    dialer_block_reason: Mapped[Optional[str]] = mapped_column(String(40))
    dialer_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    dialer_failures: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    dialer_last_error: Mapped[Optional[str]] = mapped_column(String(200))
    dialer_claimed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    dialer_next_attempt_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    dialer_loaded_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    dialer_removed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    dialer_ghl_checked_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    duplicate_of: Mapped[Optional[int]] = mapped_column(ForeignKey("lending.lendingflow_leads.id"))
    handled_in_ghl_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # booked / connected in GHL
    handled_in_ghl_reason: Mapped[Optional[str]] = mapped_column(String(30))

    __table_args__ = (
        CheckConstraint("consent_status IN ('present', 'missing')", name="ck_lending_lendingflow_leads_consent"),
        CheckConstraint(
            "dialer_status IN ('pending', 'loading', 'loaded', 'blocked', 'unconfirmed', 'remove_pending', "
            "'removed', 'duplicate', 'expired', 'failed', 'preexisting')",
            name="ck_lending_lendingflow_leads_dialer_status"),
        Index("idx_lending_lendingflow_leads_dialer_pending", "received_at",
              postgresql_where=text("dialer_status = 'pending'")),
        CheckConstraint("ghl_status IN ('pending', 'synced', 'contact_only', 'failed', 'skipped')",
                        name="ck_lending_lendingflow_leads_ghl_status"),
        Index("uq_lending_lendingflow_leads_vendor", "vendor_lead_id", unique=True),
        Index("uq_lending_lendingflow_leads_dedupe", "dedupe_hash", unique=True),
        Index("idx_lending_lendingflow_leads_delivery", "ghl_status", "received_at"),
        Index("idx_lending_lendingflow_leads_phone", "phone", "received_at"),
    )


class LendingLeadConsentCertificate(LendingBase):
    """Append-only consent evidence for a LendingFlow lead (T-11). ``raw_certificate`` is verbatim.

    ``verified_at`` is the timestamp inside the certificate (``certificate_timestamp``) or, when it
    carries none, the receipt time (``receipt_only``). No third-party verification is claimed.
    """

    __tablename__ = "lead_consent_certificates"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    lead_id: Mapped[int] = mapped_column(ForeignKey("lending.lendingflow_leads.id"), nullable=False, index=True)
    lead_source: Mapped[str] = mapped_column(String(30), nullable=False, default="lendingflow", server_default=text("'lendingflow'"))
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    raw_certificate: Mapped[str] = mapped_column(Text, nullable=False)
    certificate_id: Mapped[Optional[str]] = mapped_column(String(200))
    certificate_url: Mapped[Optional[str]] = mapped_column(String(500))
    verified_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    verification_method: Mapped[str] = mapped_column(String(30), nullable=False)
    client_ip: Mapped[Optional[str]] = mapped_column(String(45))
    source_url: Mapped[Optional[str]] = mapped_column(String(500))
    tcpa_disclosure_text: Mapped[Optional[str]] = mapped_column(Text)
    is_duplicate_delivery: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))

    __table_args__ = (
        CheckConstraint("verification_method IN ('certificate_timestamp', 'receipt_only')",
                        name="ck_lending_lead_consent_certificates_method"),
    )


class LendingLendingFlowEnrichment(LendingBase):
    """Background enrichment card + routing for one LendingFlow lead (T-12), one row per lead.

    ``captured_address`` / ``target_close_date`` come from the call or booking form and win over the
    address LendingFlow sent; ``routing_tag`` is FULL_MACHINE or NURTURE (a DB value only; it is not
    the ``lending.contacts.nurture`` DNC flag and moves no GHL stage). ``card`` and ``fit`` hold what
    was shown to Josh; ``post_signature`` guards the deal-thread post so an unchanged address is never
    posted twice. Re-running updates the row quietly (Josh B3).
    ``status``: pending -> running (claimed) -> ready / failed (retried with backoff, capped).
    """

    __tablename__ = "lendingflow_enrichment"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    lead_id: Mapped[int] = mapped_column(ForeignKey("lending.lendingflow_leads.id"), nullable=False, unique=True)
    status: Mapped[str] = mapped_column(String(10), nullable=False, default="pending", server_default=text("'pending'"))
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    last_attempt_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    last_error: Mapped[Optional[str]] = mapped_column(String(200))
    captured_address: Mapped[Optional[str]] = mapped_column(String(200))
    target_close_date: Mapped[Optional[date]] = mapped_column(Date)
    facts_source: Mapped[Optional[str]] = mapped_column(String(30))  # who last supplied them: booking_form / slack_form
    property_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    match_confidence: Mapped[Optional[int]] = mapped_column(Integer)
    routing_tag: Mapped[Optional[str]] = mapped_column(String(15))
    routing_reason: Mapped[Optional[str]] = mapped_column(String(40))
    closer_priority: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    card: Mapped[Optional[dict]] = mapped_column(JSONB)
    fit: Mapped[Optional[dict]] = mapped_column(JSONB)
    thread_ts: Mapped[Optional[str]] = mapped_column(String(40))
    post_signature: Mapped[Optional[str]] = mapped_column(String(64))  # the card was delivered for this signature
    analysis_signature: Mapped[Optional[str]] = mapped_column(String(64))  # the Street View / comps reply was too
    posted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        CheckConstraint("status IN ('pending', 'running', 'ready', 'failed')", name="ck_lending_lendingflow_enrichment_status"),
        CheckConstraint("routing_tag IS NULL OR routing_tag IN ('FULL_MACHINE', 'NURTURE')",
                        name="ck_lending_lendingflow_enrichment_routing"),
        Index("idx_lending_lendingflow_enrichment_sweep", "status", "last_attempt_at"),
    )


# ── R-1 Overflow Router ───────────────────────────────────────────────────────

class LendingDeclineReasonCode(LendingBase):
    """Decline reason codes supplied by Josh — stored as data so the enum is editable.

    Seeded by ``migrations/apply_lending_lender_routing.py``.
    """

    __tablename__ = "decline_reason_codes"

    code: Mapped[str] = mapped_column(String(50), primary_key=True)
    label: Mapped[str] = mapped_column(String(200), nullable=False)
    active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, server_default=text("true"))


class LendingLenderRoutingRule(LendingBase):
    """One row per lender in the routing waterfall.

    ``is_primary``: at most one row has this flag.  The primary lender gets first look
    and carries the seat cap.  Moving the primary flag to a different lender is a table
    edit (no deploy).

    ``agreement_status``: only rows with status 'signed' are ever routed to.

    ``construction_min_amount``: minimum loan amount for the primary lender's
    ground-up product (rule 1 threshold, currently $500,000 per the addendum spec;
    editable without a deploy).

    ``takes_ground_up``: marks overflow lenders eligible for rule 3 (ground-up below
    the primary's construction minimum).

    OPEN (Q1 / task-analysis): ``monthly_cap`` counts actions in
    ``SEAT_CAP_COUNTED_ACTION`` (default 'funded'); Josh to confirm.
    """

    __tablename__ = "lender_routing_rules"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(100), nullable=False)
    active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, server_default=text("true"))
    is_primary: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    agreement_status: Mapped[str] = mapped_column(String(20), nullable=False, default="pending", server_default=text("'pending'"))
    priority: Mapped[int] = mapped_column(Integer, nullable=False)
    monthly_cap: Mapped[Optional[int]] = mapped_column(Integer)
    construction_min_amount: Mapped[Optional[int]] = mapped_column(BigInteger)
    points_paid_to_broker: Mapped[Optional[float]] = mapped_column(Numeric(5, 4))
    takes_ground_up: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    # T-05 lender keys (config/lender_matrix.py) whose rule values define this lender's eligibility. NULL = the
    # lender's own lender_product_boxes are used (a lender T-05 does not define).
    rule_keys: Mapped[Optional[list[str]]] = mapped_column(ARRAY(String))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        CheckConstraint(
            "agreement_status IN ('signed','pending','none','terminated')",
            name="ck_lender_routing_rules_agreement",
        ),
    )


class LendingLenderProductBox(LendingBase):
    """Per-lender eligibility rules for one product group (e.g. flip, construction, DSCR).

    A lender may have multiple product-box rows.  The router evaluates each box for the
    file's loan type; a file that matches any of the lender's boxes is eligible (subject
    to the lender's agreement_status and active flag).
    """

    __tablename__ = "lender_product_boxes"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    lender_id: Mapped[int] = mapped_column(ForeignKey("lending.lender_routing_rules.id", ondelete="CASCADE"), nullable=False, index=True)
    loan_types: Mapped[list[str]] = mapped_column(ARRAY(String), nullable=False)
    min_loan_amount: Mapped[Optional[int]] = mapped_column(BigInteger)
    max_loan_amount: Mapped[Optional[int]] = mapped_column(BigInteger)
    approved_states: Mapped[Optional[list[str]]] = mapped_column(ARRAY(String))  # NULL = all states
    credit_floor: Mapped[Optional[int]] = mapped_column(Integer)
    max_ltv: Mapped[Optional[float]] = mapped_column(Numeric(5, 4))
    max_ltc: Mapped[Optional[float]] = mapped_column(Numeric(5, 4))
    min_completed_projects: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    requires_ground_up_build: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))


class LendingFileRouting(LendingBase):
    """Current routing state for one file: a LendingFlow lead (``lead_id``) or a partner file (``loan_file_id``).

    Exactly one of the two keys is set. The file is 1:1 with that row.

    ``lenders_tried``: ordered list of lender IDs already offered the file (so
    the decline cascade can skip them on the next pass).
    ``hold_reason``: 'no_match', 'out_of_footprint' (no signed lender takes the state), 'exhausted', 'suppressed'
    or 'consumer_homestead_excluded'.
    """

    __tablename__ = "file_routing"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    lead_id: Mapped[Optional[int]] = mapped_column(ForeignKey("lending.lendingflow_leads.id"), unique=True, index=True)
    loan_file_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("lending.loan_files.id"), unique=True)
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="unrouted", server_default=text("'unrouted'"))
    current_lender_id: Mapped[Optional[int]] = mapped_column(ForeignKey("lending.lender_routing_rules.id"))
    current_lender_name: Mapped[Optional[str]] = mapped_column(String(100))
    route_position: Mapped[Optional[int]] = mapped_column(Integer)
    lenders_tried: Mapped[list[int]] = mapped_column(ARRAY(Integer), nullable=False, default=list, server_default=text("'{}'"))
    is_test: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))  # test traffic: left out of reports and caps, never out of suppression or consent
    hold_reason: Mapped[Optional[str]] = mapped_column(String(30))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        CheckConstraint("status IN ('unrouted','routed','held','exhausted')", name="ck_file_routing_status"),
        CheckConstraint("(lead_id IS NULL) <> (loan_file_id IS NULL)", name="ck_file_routing_one_file"),
        Index("idx_file_routing_sweep", "status", "lead_id"),
    )


class LendingFileRoutingEvent(LendingBase):
    """Append-only routing event log (DELETE and core-field UPDATE blocked by DB trigger).

    ``action``:
      routed   — file offered to a lender.
      declined — lender declined the file.
      approved — lender approved the file.
      funded   — loan funded (used for seat-cap counting — Q1).
      held     — file entered the hold queue (reason in hold_reason on file_routing).

    ``slack_ts`` / ``slack_posted_at``: only these two columns may be updated
    (the immutability trigger permits it for idempotent Slack retry).
    """

    __tablename__ = "file_routing_events"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    lead_id: Mapped[Optional[int]] = mapped_column(ForeignKey("lending.lendingflow_leads.id"), index=True)
    loan_file_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("lending.loan_files.id"), index=True)
    lender_id: Mapped[Optional[int]] = mapped_column(ForeignKey("lending.lender_routing_rules.id"))
    lender_name: Mapped[Optional[str]] = mapped_column(String(100))
    action: Mapped[str] = mapped_column(String(20), nullable=False)
    reason_code: Mapped[Optional[str]] = mapped_column(String(50))
    free_text: Mapped[Optional[str]] = mapped_column(Text)
    actor: Mapped[str] = mapped_column(String(100), nullable=False, default="system", server_default=text("'system'"))
    slack_ts: Mapped[Optional[str]] = mapped_column(String(40))
    slack_posted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    metadata_: Mapped[Optional[dict]] = mapped_column("metadata", JSONB)  # overflow + primary_bypass_reason (1.2.1)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        CheckConstraint("action IN ('routed','declined','approved','funded','held')", name="ck_file_routing_events_action"),
        CheckConstraint("(lead_id IS NULL) <> (loan_file_id IS NULL)", name="ck_fre_one_file"),
        Index("idx_fre_lead_created", "lead_id", "created_at"),
    )


class LendingUncalledAlarm(LendingBase):
    """T-10: one stopwatch per lead, copied from T-11's ``lending.lendingflow_leads`` or from ``lending.web_leads``.

    Exactly one of ``lendingflow_lead_id`` / ``web_lead_id`` is set (a website lead has no ``lead_uuid`` of its
    own, so it is stored as ``web-<id>``). Neither is a foreign key, so this table does not depend on T-11's
    migration order. ``fired_120_at`` / ``fired_300_at`` are claims committed before the send: an alarm fires
    at most once. ``*_status``: sent / retry (definitely not sent, will be retried) / sending (a retry is claimed) /
    send_unknown (may have been sent: never resent) / failed (retries used up) / superseded (no longer needed) /
    not_configured / skipped_late. ``alarm_*_kind``: no_call / not_reached. ``resolved_reason``: connected / escalated / preexisting (existed before T-10 was switched on) / after_hours (due outside working hours: no alarm, on the 08:55 morning list instead).
    """

    __tablename__ = "uncalled_alarms"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    lendingflow_lead_id: Mapped[Optional[int]] = mapped_column(Integer, unique=True)
    web_lead_id: Mapped[Optional[int]] = mapped_column(Integer)
    lead_uuid: Mapped[str] = mapped_column(String(36), nullable=False)
    phone: Mapped[str] = mapped_column(String(20), nullable=False)  # phone_utils.normalize (from T-11)
    arrived_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    fired_120_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    fired_300_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    alarm_120_kind: Mapped[Optional[str]] = mapped_column(String(12))
    alarm_300_kind: Mapped[Optional[str]] = mapped_column(String(12))
    sms_120_status: Mapped[Optional[str]] = mapped_column(String(20))
    sms_300_status: Mapped[Optional[str]] = mapped_column(String(20))
    slack_300_status: Mapped[Optional[str]] = mapped_column(String(20))
    sms_120_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    sms_300_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    slack_300_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    retry_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # next retry of any channel in 'retry'
    claimed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # when a retry send was claimed
    last_error: Mapped[Optional[str]] = mapped_column(String(200))  # exception class only, no PII
    resolved_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    resolved_reason: Mapped[Optional[str]] = mapped_column(String(20))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        CheckConstraint("resolved_reason IN ('connected', 'escalated', 'preexisting', 'after_hours')",
                        name="ck_lending_uncalled_alarms_reason"),
        CheckConstraint("(lendingflow_lead_id IS NULL) <> (web_lead_id IS NULL)", name="ck_lending_uncalled_alarms_one_source"),
        Index("uq_lending_uncalled_alarms_web_lead", "web_lead_id", unique=True),
        Index("idx_lending_uncalled_alarms_open", "arrived_at", postgresql_where=text("resolved_at IS NULL")),
    )


class LendingWebhookFailure(LendingBase):
    """A GHL opt-out or consent webhook call that failed after it was received (for example while the database
    was unavailable). ``payload`` is the body GHL sent, replayed by ``src.lending.webhook_failures`` through the
    same handler until it succeeds; ``gave_up_at`` is set after MAX_RETRY_ATTEMPTS and ops is alerted once.
    ``endpoint``: ghl_opt_out / ghl_text_consent. ``last_error`` is an exception class only, no PII."""

    __tablename__ = "webhook_failures"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    endpoint: Mapped[str] = mapped_column(String(40), nullable=False)
    payload: Mapped[dict] = mapped_column(JSONB, nullable=False)
    ghl_contact_id: Mapped[Optional[str]] = mapped_column(String(64))
    last_error: Mapped[Optional[str]] = mapped_column(String(200))
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default=text("1"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False,
                                                 server_default=text("now()"))
    last_attempt_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    resolved_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    gave_up_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))

    __table_args__ = (
        Index("idx_lending_webhook_failures_open", "created_at",
              postgresql_where=text("resolved_at IS NULL AND gave_up_at IS NULL")),
    )


class LendingInboundEvent(LendingBase):
    """R1 0.5 inbound journal: every journaled webhook body, saved raw before it is processed
    (``src.lending.inbound.journal``). ``(source, dedup_key)`` is unique, so a redelivery is a duplicate.
    ``status``: received -> processed, or failed (the body was saved to ``webhook_failures`` as ``failure_id``;
    a successful replay sets processed). A row still ``received`` after two minutes is run again by the 5-minute
    cron. ``last_error_class`` is an exception class only, no PII; ``raw`` is nulled 30 days after processing."""

    __tablename__ = "inbound_events"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    source: Mapped[str] = mapped_column(String(40), nullable=False)
    dedup_key: Mapped[str] = mapped_column(String(255), nullable=False)
    raw: Mapped[Optional[dict]] = mapped_column(JSONB)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False,
                                                  server_default=text("now()"))
    status: Mapped[str] = mapped_column(String(12), nullable=False, server_default=text("'received'"))
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    processed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    failure_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("lending.webhook_failures.id", ondelete="SET NULL"))
    last_error_class: Mapped[Optional[str]] = mapped_column(String(200))

    __table_args__ = (
        CheckConstraint("status IN ('received', 'processed', 'failed')", name="ck_lending_inbound_events_status"),
        Index("uq_lending_inbound_events_source_key", "source", "dedup_key", unique=True),
        Index("idx_lending_inbound_events_status_received", "status", "received_at"),
        Index("idx_lending_inbound_events_failure", "failure_id", postgresql_where=text("failure_id IS NOT NULL")),
    )


class LendingCoraInboxItem(LendingBase):
    """One event for Cora to raise with the operator in her main thread before it goes to a team channel.

    Jobs add rows through ``src.lending.cora_inbox.add_to_inbox``; ``(event_type, dedup_key)`` is unique so a
    retried job never raises the same event twice. ``status``: new -> surfaced (listed in a digest Cora posted in
    her channel; ``surfaced_channel``/``surfaced_ts`` identify that post, shared by every item it lists, so a reply
    can be matched back) -> routed (posted to
    ``target_channel``) or dismissed. ``target_channel`` is a channel key, not a Slack ID. ``channel_posted_at``
    is set when the raising job already posted the event to its channel itself, so Cora never posts it again.
    ``payload`` holds references and masked values only: no raw phone numbers, emails or consent text."""

    __tablename__ = "cora_inbox"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    event_type: Mapped[str] = mapped_column(String(40), nullable=False)
    dedup_key: Mapped[str] = mapped_column(String(200), nullable=False)
    summary: Mapped[str] = mapped_column(Text, nullable=False, default="", server_default=text("''"))
    payload: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb"))
    target_channel: Mapped[Optional[str]] = mapped_column(String(64))
    channel_posted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="new", server_default=text("'new'"))
    surfaced_channel: Mapped[Optional[str]] = mapped_column(String(32))
    surfaced_ts: Mapped[Optional[str]] = mapped_column(String(64))
    surfaced_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    decided_by: Mapped[Optional[str]] = mapped_column(String(32))  # Slack user who routed or dismissed it
    decided_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    routed_channel: Mapped[Optional[str]] = mapped_column(String(64))  # channel key it was sent to; may differ from target_channel
    decision_note: Mapped[Optional[str]] = mapped_column(Text)  # the approver's note given with the route or dismissal
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        CheckConstraint("status IN ('new', 'surfaced', 'routed', 'dismissed')", name="ck_cora_inbox_status"),
        Index("uq_cora_inbox_event", "event_type", "dedup_key", unique=True),
        Index("ix_cora_inbox_new", "created_at", postgresql_where=text("status = 'new'")),
        Index("ix_cora_inbox_surfaced_post", "surfaced_channel", "surfaced_ts",
              postgresql_where=text("surfaced_ts IS NOT NULL")),
    )


class LendingAgentJob(LendingBase):
    """One agent job file from Drive "NDL Jobs/inbox" (P1.1, ``src.lending.agent_jobs``), keyed by the agent's
    ``job_id`` so a job is acted on at most once even when its file is re-dropped.

    ``state``: held (waiting for not_before or the 8am-8pm window, re-checked at ``release_at``) -> carded (a
    ``pending_actions`` draft exists: ``action_id``) -> done (``result_status`` is final). The receipt is written to
    "NDL Jobs/done/{job_id}.json" from ``result``; ``result_written_at`` is set only once that write succeeded.
    ``job`` holds the parsed file (no phone or email: the recipient is read from GHL). ``rail``: ghl | instantly."""

    __tablename__ = "agent_jobs"

    job_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    drive_file_id: Mapped[str] = mapped_column(String(128), nullable=False, unique=True)
    file_name: Mapped[str] = mapped_column(Text, nullable=False)
    created_by: Mapped[Optional[str]] = mapped_column(String(120))
    job_type: Mapped[Optional[str]] = mapped_column(String(20))
    template_version: Mapped[Optional[str]] = mapped_column(String(80))
    ghl_contact_id: Mapped[Optional[str]] = mapped_column(String(64))
    rail: Mapped[Optional[str]] = mapped_column(String(12))
    job: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb"))
    state: Mapped[str] = mapped_column(String(16), nullable=False)
    held_reason: Mapped[Optional[str]] = mapped_column(String(20))
    release_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    action_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    result_status: Mapped[Optional[str]] = mapped_column(String(20))
    result: Mapped[Optional[dict]] = mapped_column(JSONB)
    result_written_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        CheckConstraint("state IN ('held', 'carded', 'done')", name="ck_agent_jobs_state"),
        Index("ix_agent_jobs_state_release", "state", "release_at"),
        Index("ix_agent_jobs_action", "action_id"),
    )


class LendingCoraMorningDigest(LendingBase):
    """One row per ET day Cora posted her 7:30 AM morning digest (``src.lending.cora_morning_digest``). The row
    is written in the same transaction as the Slack post, so a restart or second sweep never posts twice."""

    __tablename__ = "cora_morning_digests"

    digest_date: Mapped[date] = mapped_column(Date, primary_key=True)
    slack_channel: Mapped[Optional[str]] = mapped_column(String(32))
    slack_ts: Mapped[Optional[str]] = mapped_column(String(64))
    posted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    # R1 1.3: David's thread replies Slack has not accepted yet (JSON list of block lists); NULL when all posted.
    thread_pending: Mapped[Optional[str]] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))


class LendingGlobalHalt(LendingBase):
    """``LENDING_GLOBAL_HALT``: one row (id 1) set by ``@Cora emergency halt`` (``src.lending.global_halt``)."""

    __tablename__ = "global_halt"

    id: Mapped[int] = mapped_column(SmallInteger, primary_key=True)
    halted: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    reason: Mapped[str] = mapped_column(Text, nullable=False, default="", server_default=text("''"))
    set_by: Mapped[Optional[str]] = mapped_column(String(32))
    set_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))

    __table_args__ = (CheckConstraint("id = 1", name="ck_global_halt_single_row"),)


class LendingGhlCallGateState(LendingBase):
    """One row (id 1): when the GHL call-list gate (``src.lending.ghl_call_gate``) last succeeded and since when it
    has been failing. A gate that stops running freezes the do-not-call-now tags, so ops is alerted once
    (``alerted_at``) after GHL_CALL_GATE_ALERT_AFTER_MINUTES of failing; the next success clears both."""

    __tablename__ = "ghl_call_gate_state"

    id: Mapped[int] = mapped_column(SmallInteger, primary_key=True)
    last_success_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    failing_since: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    alerted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))

    __table_args__ = (CheckConstraint("id = 1", name="ck_ghl_call_gate_state_single_row"),)


class LendingGlobalHaltEvent(LendingBase):
    """Every set or clear of the emergency halt, oldest first: who, when, why."""

    __tablename__ = "global_halt_events"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    halted: Mapped[bool] = mapped_column(Boolean, nullable=False)
    reason: Mapped[str] = mapped_column(Text, nullable=False, default="", server_default=text("''"))
    set_by: Mapped[Optional[str]] = mapped_column(String(32))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))


class LendingChannelBreaker(LendingBase):
    """R1 0.4: one circuit breaker per sending channel (``ghl_sms`` / ``ghl_email`` / ``instantly``), shared by every
    sender process (``src.lending.dispatch.circuit_breaker``). Five failures in a row open it; a person reopens it."""

    __tablename__ = "channel_breakers"

    channel: Mapped[str] = mapped_column(String(20), primary_key=True)
    state: Mapped[str] = mapped_column(String(8), nullable=False, default="closed", server_default=text("'closed'"))
    consecutive_failures: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    last_error: Mapped[Optional[str]] = mapped_column(String(100))
    tripped_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    tripped_reason: Mapped[Optional[str]] = mapped_column(String(100))
    reset_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    reset_by: Mapped[Optional[str]] = mapped_column(String(64))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (CheckConstraint("state IN ('closed', 'open')", name="ck_channel_breakers_state"),)


class LendingChannelBreakerEvent(LendingBase):
    """Every trip and reopen of a channel breaker: who, when, what was held."""

    __tablename__ = "channel_breaker_events"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    channel: Mapped[str] = mapped_column(String(20), nullable=False)
    event: Mapped[str] = mapped_column(String(16), nullable=False)  # tripped | reset
    actor: Mapped[str] = mapped_column(String(64), nullable=False)
    detail: Mapped[Optional[dict]] = mapped_column(JSONB)
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (Index("idx_lending_channel_breaker_events_channel", "channel", "occurred_at"),)


class LendingChannelRateCounter(LendingBase):
    """Sends taken in one channel-minute (the per-minute cap, shared by every sender process)."""

    __tablename__ = "channel_rate_counters"

    channel: Mapped[str] = mapped_column(String(20), primary_key=True)
    minute_start: Mapped[datetime] = mapped_column(DateTime(timezone=True), primary_key=True)
    sent: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))


class LendingEmailOptOutMessage(LendingBase):
    """One row per message the opt-out mailbox listener has examined, keyed like the opt-out itself (a hash of
    the Message-ID), so every sweep fetches only messages it has not settled: a burst of other mail can never push
    an unprocessed opt-out out of a sweep. ``outcome``: recorded (an opt-out, new or already known) /
    not_opt_out (not addressed to the opt-out address, or a bounce / auto-reply) / failed (retried until
    MAX_MESSAGE_ATTEMPTS) / gave_up (ops alerted) / unreadable (ops alerted). No addresses or message text."""

    __tablename__ = "email_opt_out_messages"

    message_key: Mapped[str] = mapped_column(String(40), primary_key=True)
    outcome: Mapped[str] = mapped_column(String(20), nullable=False)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default=text("1"))
    opt_out_event_id: Mapped[Optional[int]] = mapped_column(Integer)
    last_error: Mapped[Optional[str]] = mapped_column(String(200))  # exception class only
    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False,
                                                    server_default=text("now()"))
    last_attempt_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False,
                                                      server_default=text("now()"))

    __table_args__ = (
        CheckConstraint("outcome IN ('recorded', 'not_opt_out', 'failed', 'gave_up', 'unreadable')",
                        name="ck_lending_email_opt_out_messages_outcome"),
    )


class LendingFlowBatch(LendingBase):
    """One LendingFlow lead purchase (Runbook § 4.6, Item 6). Delivered leads fill the batches in arrival order,
    oldest batch first (src/lending/cohort_report.py); ``lead_count`` is the number of leads bought."""

    __tablename__ = "lendingflow_batches"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(100), nullable=False, unique=True)
    purchased_at: Mapped[date] = mapped_column(Date, nullable=False)
    lead_count: Mapped[int] = mapped_column(Integer, nullable=False)
    note: Mapped[Optional[str]] = mapped_column(String(500))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=text("now()"))

    __table_args__ = (
        CheckConstraint("lead_count > 0", name="ck_lending_lendingflow_batches_lead_count"),
    )


class LendingFlowReplacement(LendingBase):
    """A replacement request for one LendingFlow lead (Runbook § 4.6): ``requested`` -> ``credited`` / ``denied``.
    Only leads that meet the replacement rule (src/lending/replacement_eligibility.py) are recorded."""

    __tablename__ = "lendingflow_replacements"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    lead_id: Mapped[int] = mapped_column(ForeignKey("lending.lendingflow_leads.id"), nullable=False, unique=True)
    status: Mapped[str] = mapped_column(String(12), nullable=False, default=REPLACEMENT_REQUESTED,
                                        server_default=text(f"'{REPLACEMENT_REQUESTED}'"))
    requested_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=text("now()"))
    decided_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    note: Mapped[Optional[str]] = mapped_column(String(500))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=text("now()"))

    __table_args__ = (
        CheckConstraint(f"status IN ({', '.join(repr(s) for s in REPLACEMENT_STATUSES)})",
                        name="ck_lending_lendingflow_replacements_status"),
    )


class LendingTestDataCleanupLog(LendingBase):
    """One row per row tagged ``is_test`` by src/lending/test_data.py (Q42): which table, which row id and which rule.
    Ids and the rule only (no names, numbers or emails), so the log can be shown to anyone."""

    __tablename__ = "test_data_cleanup_log"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    run_id: Mapped[str] = mapped_column(String(40), nullable=False)
    table_name: Mapped[str] = mapped_column(String(80), nullable=False)
    row_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    rule: Mapped[str] = mapped_column(String(60), nullable=False)
    tagged_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=text("now()"))

    __table_args__ = (
        Index("idx_lending_test_data_cleanup_log_run", "run_id"),
    )


class LendingTestDataDeletedRow(LendingBase):
    """A copy of every row src/lending/test_data.py deleted (Q42), so a deletion can be undone: ``row_data`` is the
    whole row as JSON. Holds test rows only, and test rows can carry test emails and phones."""

    __tablename__ = "test_data_deleted_rows"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    run_id: Mapped[str] = mapped_column(String(40), nullable=False)
    table_name: Mapped[str] = mapped_column(String(80), nullable=False)
    row_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    row_data: Mapped[Any] = mapped_column(JSONB, nullable=False)
    deleted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=text("now()"))

    __table_args__ = (
        Index("idx_lending_test_data_deleted_rows_run", "run_id"),
    )


class LendingLoanFile(LendingBase):
    """One borrower file in the lending pipeline, whatever its source (P-1 creates partner files).

    Columns are the ones any source can fill. The router (R-1) adds its routing columns and moves
    ``status``; source-specific evidence lives in its own table pointing here (``partner_submissions``).
    """

    __tablename__ = "loan_files"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    source: Mapped[str] = mapped_column(String(20), nullable=False)  # partner (LendingFlow joins later)
    partner_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("lending.partners.id"))
    borrower_first_name: Mapped[str] = mapped_column(String(80), nullable=False)
    borrower_last_name: Mapped[str] = mapped_column(String(80), nullable=False)
    borrower_phone: Mapped[Optional[str]] = mapped_column(String(20))  # phone_utils.normalize
    borrower_email: Mapped[Optional[str]] = mapped_column(String(255))  # lower-cased
    product: Mapped[str] = mapped_column(String(20), nullable=False)  # flip / ground_up / dscr / other
    is_test: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))  # test traffic: left out of reports and caps, never out of suppression or consent
    loan_amount: Mapped[Optional[int]] = mapped_column(BigInteger)  # R1 0.1: unknown stays NULL, never 0
    property_address: Mapped[Optional[str]] = mapped_column(String(200))
    property_city: Mapped[Optional[str]] = mapped_column(String(80))
    property_state: Mapped[Optional[str]] = mapped_column(String(2))  # USPS code; R1 0.1: unknown stays NULL
    property_zip: Mapped[Optional[str]] = mapped_column(String(10))
    purchase_price: Mapped[Optional[int]] = mapped_column(BigInteger)
    rehab_budget: Mapped[Optional[int]] = mapped_column(BigInteger)  # rehab or build budget
    arv: Mapped[Optional[int]] = mapped_column(BigInteger)  # ARV or completed value
    completed_projects: Mapped[Optional[int]] = mapped_column(Integer)
    credit_band: Mapped[Optional[str]] = mapped_column(String(20))
    timeline: Mapped[Optional[str]] = mapped_column(String(40))
    occupancy: Mapped[str] = mapped_column(String(20), nullable=False, default="unknown", server_default=text("'unknown'"))  # config.lending_occupancy
    notes: Mapped[Optional[str]] = mapped_column(Text)
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="received", server_default=text("'received'"))
    status_reason: Mapped[Optional[str]] = mapped_column(String(200))
    status_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    lender_fit: Mapped[Optional[dict]] = mapped_column(JSONB)  # evaluate_lender_fit result (internal only)
    prequal_pdf_path: Mapped[Optional[str]] = mapped_column(String(300))  # generated, never sent to the borrower
    funded_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    notice_status: Mapped[Optional[str]] = mapped_column(String(20))  # status whose partner notice is not fully sent
    notice_emailed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    notice_texted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    notice_failed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # retries gave up; Slack alerted
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    # R1 0.1: the 8-stage lifecycle is the source of truth; ``status`` above is derived from it (state_machine.STATUS_FOR_STAGE).
    stage: Mapped[str] = mapped_column(String(24), nullable=False, default=LoanStage.INTAKE.value, server_default=text("'INTAKE'"))
    closed_reason: Mapped[Optional[str]] = mapped_column(String(40))  # a DeclineReason code; the stage freezes where the deal died
    closed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    borrower_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("lending.borrower_profiles.id"))
    property_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("lending.properties.id"))
    entity_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("lending.entities.id"))
    payoff_balance: Mapped[Optional[int]] = mapped_column(BigInteger)  # unknown stays NULL, never 0
    outstanding_balance: Mapped[Optional[int]] = mapped_column(BigInteger)  # payoff_balance minus payments; NULL while payoff is unknown
    # The GHL deal this file is, linked by a person (ghl_stage_bridge --link). Only a linked file takes GHL Funded/Paid.
    ghl_opportunity_id: Mapped[Optional[str]] = mapped_column(String(100))
    schema_version: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=1, server_default=text("1"))

    __table_args__ = (
        CheckConstraint("status IN ('received', 'held', 'routed', 'declined', 'approved', 'funded')",
                        name="ck_lending_loan_files_status"),
        CheckConstraint("stage IN (" + ", ".join(f"'{x.value}'" for x in LoanStage) + ")", name="ck_lending_loan_files_stage"),
        CheckConstraint("closed_reason IS NULL OR closed_reason IN (" + ", ".join(f"'{x.value}'" for x in DeclineReason) + ")",
                        name="ck_lending_loan_files_closed_reason"),
        CheckConstraint("(closed_reason IS NULL) = (closed_at IS NULL)", name="ck_lending_loan_files_closed_pair"),
        Index("uq_lending_loan_files_borrower_property", "borrower_id", "property_id", unique=True,
              postgresql_where=text("borrower_id IS NOT NULL AND property_id IS NOT NULL")),
        Index("idx_lending_loan_files_partner", "partner_id", "created_at"),
        Index("idx_lending_loan_files_status", "status", "status_at"),
        Index("idx_lending_loan_files_borrower_phone", "borrower_phone"),  # Slack name lookup by phone
        Index("uq_lending_loan_files_ghl_opportunity", "ghl_opportunity_id", unique=True,
              postgresql_where=text("ghl_opportunity_id IS NOT NULL")),
    )


class LendingLoanFileStatusEvent(LendingBase):
    """One row per status change of a loan file (``partners.record_status_change``); the nightly ledger export reads
    these, because ``loan_files.status`` and ``status_at`` hold only the latest change."""

    __tablename__ = "loan_file_status_events"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    loan_file_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("lending.loan_files.id", ondelete="CASCADE"), nullable=False)
    status: Mapped[str] = mapped_column(String(20), nullable=False)
    reason: Mapped[Optional[str]] = mapped_column(String(200))
    at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        Index("ix_lending_loan_file_status_events_at", "at"),
        Index("ix_lending_loan_file_status_events_file", "loan_file_id", "at"),
    )


class LendingDealAuditEvent(LendingBase):
    """R1 0.8: one row per thing that happened to a deal, append-only (triggers refuse UPDATE, DELETE and TRUNCATE).
    ``actor`` is ``cora``, ``human:<slack id or name>`` or ``system:<source>``; ``rule_version`` is the lender rule
    snapshot in force (``lender_rule_snapshots.version_no``); ``diff`` is ``{field: {before, after}}`` for the
    fields that changed.  ``dedupe_key`` makes a catch-up pass (card events) idempotent."""

    __tablename__ = "deal_audit_events"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    loan_file_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("lending.loan_files.id"), nullable=False)
    event_type: Mapped[str] = mapped_column(String(32), nullable=False)
    actor: Mapped[str] = mapped_column(String(100), nullable=False)
    rule_version: Mapped[Optional[int]] = mapped_column(Integer)
    diff: Mapped[Any] = mapped_column(JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb"))
    detail: Mapped[Any] = mapped_column(JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb"))
    ref_table: Mapped[Optional[str]] = mapped_column(String(40))
    ref_id: Mapped[Optional[str]] = mapped_column(String(64))
    dedupe_key: Mapped[Optional[str]] = mapped_column(String(160))
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    schema_version: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=1, server_default=text("1"))

    __table_args__ = (
        CheckConstraint("actor ~ '^(cora|human:[^ ]+|system:[^ ]+)$'", name="ck_lending_deal_audit_events_actor"),
        Index("idx_lending_deal_audit_events_file", "loan_file_id", "occurred_at", "id"),
        Index("uq_lending_deal_audit_events_dedupe", "dedupe_key", unique=True, postgresql_where=text("dedupe_key IS NOT NULL")),
    )


class LendingLenderRuleSnapshot(LendingBase):
    """R1 0.7: the full lender rule set after every change, append-only (a trigger refuses UPDATE and DELETE).
    ``version_no`` is the rule version other records name (the audit ledger).  A rollback copies an old snapshot back
    into ``lender_rule_values`` and is itself a new snapshot ("rollback to vN"); history is never rewritten."""

    __tablename__ = "lender_rule_snapshots"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    version_no: Mapped[int] = mapped_column(Integer, nullable=False)
    rules: Mapped[Any] = mapped_column(JSONB, nullable=False)  # [{lender_key, field, value, status, note, updated_by, effective_from}]
    created_by: Mapped[str] = mapped_column(String(80), nullable=False)
    reason: Mapped[str] = mapped_column(String(200), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (Index("uq_lending_lender_rule_snapshots_version", "version_no", unique=True),)


class LendingBorrowerProfile(LendingBase):
    """R1 0.1: one borrower.  Matched on normalized phone, then email (``state_machine.ingest_loan_file``)."""

    __tablename__ = "borrower_profiles"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    first_name: Mapped[str] = mapped_column(String(80), nullable=False)
    last_name: Mapped[str] = mapped_column(String(80), nullable=False)
    phone: Mapped[Optional[str]] = mapped_column(String(20))  # phone_utils.normalize
    email: Mapped[Optional[str]] = mapped_column(String(255))  # lower-cased
    credit_band: Mapped[Optional[str]] = mapped_column(String(20))
    schema_version: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=1, server_default=text("1"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        Index("uq_lending_borrower_profiles_phone", "phone", unique=True, postgresql_where=text("phone IS NOT NULL")),
        Index("uq_lending_borrower_profiles_email", "email", unique=True, postgresql_where=text("email IS NOT NULL")),
    )


class LendingProperty(LendingBase):
    """R1 0.1: one property, unique on its normalized address."""

    __tablename__ = "properties"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    address_norm: Mapped[str] = mapped_column(String(300), nullable=False)
    address: Mapped[str] = mapped_column(String(200), nullable=False)
    city: Mapped[Optional[str]] = mapped_column(String(80))
    state: Mapped[Optional[str]] = mapped_column(String(2))
    zip_code: Mapped[Optional[str]] = mapped_column(String(10))
    schema_version: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=1, server_default=text("1"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (Index("uq_lending_properties_address_norm", "address_norm", unique=True),)


class LendingEntity(LendingBase):
    """R1 0.1: the borrowing LLC, unique on its normalized name.  Sunbiz standing arrives with item 1.8."""

    __tablename__ = "entities"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    name_norm: Mapped[str] = mapped_column(String(200), nullable=False)
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    state: Mapped[Optional[str]] = mapped_column(String(2))
    sunbiz_status: Mapped[Optional[str]] = mapped_column(String(40))
    schema_version: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=1, server_default=text("1"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (Index("uq_lending_entities_name_norm", "name_norm", unique=True),)


class LendingLenderSubmission(LendingBase):
    """R1 0.1: one attempt to place a file with a lender.  A re-submit to the same lender is a new attempt_no."""

    __tablename__ = "lender_submissions"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    loan_file_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("lending.loan_files.id"), nullable=False)
    lender_key: Mapped[str] = mapped_column(String(60), nullable=False)
    attempt_no: Mapped[int] = mapped_column(Integer, nullable=False)
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="submitted", server_default=text("'submitted'"))
    schema_version: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=1, server_default=text("1"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        Index("uq_lending_lender_submissions_attempt", "loan_file_id", "lender_key", "attempt_no", unique=True),
        Index("idx_lending_lender_submissions_file", "loan_file_id"),
    )


class LendingLoanStageEvent(LendingBase):
    """R1 0.1: every stage event a file receives.  ``(source, source_event_id)`` is unique, so replaying an event
    (a GHL retry, a duplicate notification) finds its row and changes nothing.  ``outcome``: applied / noop / rejected."""

    __tablename__ = "loan_stage_events"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    loan_file_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("lending.loan_files.id"), nullable=False)
    source: Mapped[str] = mapped_column(String(40), nullable=False)
    source_event_id: Mapped[Optional[str]] = mapped_column(String(120))
    from_stage: Mapped[Optional[str]] = mapped_column(String(24))
    to_stage: Mapped[str] = mapped_column(String(24), nullable=False)
    actor: Mapped[str] = mapped_column(String(80), nullable=False)
    outcome: Mapped[str] = mapped_column(String(10), nullable=False)
    reason: Mapped[Optional[str]] = mapped_column(String(200))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        CheckConstraint("outcome IN ('applied', 'noop', 'rejected')", name="ck_lending_loan_stage_events_outcome"),
        Index("uq_lending_loan_stage_events_source_event", "source", "source_event_id", unique=True,
              postgresql_where=text("source_event_id IS NOT NULL")),
        Index("idx_lending_loan_stage_events_file", "loan_file_id", "created_at"),
        Index("idx_lending_loan_stage_events_rejected", "created_at", postgresql_where=text("outcome = 'rejected'")),
    )


class LendingLoanPayment(LendingBase):
    """R1 0.1: a payment or payoff on a file.  ``(source, payment_id)`` is unique: a duplicate notification inserts
    nothing and recalculates no balance.  ``amount`` is NULL when the notice carries none (a GHL "Paid" move)."""

    __tablename__ = "loan_payments"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    loan_file_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("lending.loan_files.id"), nullable=False)
    source: Mapped[str] = mapped_column(String(40), nullable=False)
    payment_id: Mapped[str] = mapped_column(String(120), nullable=False)
    amount: Mapped[Optional[int]] = mapped_column(BigInteger)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        Index("uq_lending_loan_payments_source_payment", "source", "payment_id", unique=True),
        Index("idx_lending_loan_payments_file", "loan_file_id"),
    )


class LendingPartner(LendingBase):
    """A wholesaler, broker or referral partner who may submit files through their own link (P-1).

    Only the SHA-256 of the link token is stored; the raw token is shown once when it is issued.
    Revoking sets ``token_revoked_at``; the record and the partner's files are kept.
    """

    __tablename__ = "partners"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    company: Mapped[Optional[str]] = mapped_column(String(160))
    partner_type: Mapped[str] = mapped_column(String(20), nullable=False)
    phone: Mapped[Optional[str]] = mapped_column(String(20))  # phone_utils.normalize
    email: Mapped[Optional[str]] = mapped_column(String(255))
    states: Mapped[Optional[str]] = mapped_column(String(200))  # comma-separated USPS codes
    agreement_status: Mapped[str] = mapped_column(String(20), nullable=False, default="pending", server_default=text("'pending'"))
    referral_terms: Mapped[Optional[str]] = mapped_column(Text)
    sms_consent: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, server_default=text("true"))
    created_by: Mapped[Optional[str]] = mapped_column(String(80))
    token_hash: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    token_revoked_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    is_test: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))  # test traffic: left out of reports and caps, never out of suppression or consent
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        CheckConstraint("partner_type IN ('wholesaler', 'broker', 'referral', 'other')", name="ck_lending_partners_type"),
        CheckConstraint("agreement_status IN ('pending', 'signed', 'terminated')", name="ck_lending_partners_agreement"),
    )


class LendingPartnerSubmission(LendingBase):
    """The partner's consent evidence for one submitted file. Partner consent is never borrower consent."""

    __tablename__ = "partner_submissions"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    file_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("lending.loan_files.id"), nullable=False, unique=True)
    partner_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("lending.partners.id"), nullable=False)
    consent_checked: Mapped[bool] = mapped_column(Boolean, nullable=False)
    consent_text: Mapped[str] = mapped_column(Text, nullable=False)  # exactly what the form showed
    consented_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    ip_address: Mapped[Optional[str]] = mapped_column(String(45))
    page_url: Mapped[Optional[str]] = mapped_column(String(300))  # the link token is removed before storing
    user_agent: Mapped[Optional[str]] = mapped_column(String(300))
    partner_confirmed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # every required channel sent
    partner_emailed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    partner_texted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    josh_notified_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    prequal_sent_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # letter emailed to the partner
    prequal_withheld_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # letters off: never sent
    # Record only (Chunk 1 Addendum 1.1.1): nothing contacts a partner's borrower at intake; set once a live
    # first contact is logged.
    borrower_notified: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    borrower_consent_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # live first contact logged
    confirm_failed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # confirmation gave up; Slack alerted
    schema_version: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=1, server_default=text("1"))  # R1 0.1
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))


class LendingPartnerFileUpload(LendingBase):
    """A document the partner attached (purchase contract, scope, photos). Stored on disk, path recorded here."""

    __tablename__ = "partner_file_uploads"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    file_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("lending.loan_files.id"), nullable=False)
    original_name: Mapped[str] = mapped_column(String(200), nullable=False)
    stored_path: Mapped[str] = mapped_column(String(300), nullable=False)
    content_type: Mapped[str] = mapped_column(String(80), nullable=False)
    size_bytes: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    quarantine_status: Mapped[Optional[str]] = mapped_column(String(20))  # 'quarantined' or 'released'; NULL = clean
    quarantine_reason: Mapped[Optional[str]] = mapped_column(String(300))
    item_code: Mapped[Optional[str]] = mapped_column(String(40))  # set by staff; NULL = unclassified, kept out of packages
    superseded_by: Mapped[Optional[str]] = mapped_column(String(60))  # doc key of the staff-chosen replacement

    __table_args__ = (Index("idx_lending_partner_file_uploads_file", "file_id"),)


_CALLING_LIST_KEYS_SQL = "list_key IN ('verified_maturity', 'cash_buyer', 'wholesaler')"


class LendingPrListPull(LendingBase):
    """One PropertyRadar export run for a calling list (config/lending_calling_lists.py).

    ``exports_consumed`` counts every record PropertyRadar returned (each one is billed), so a
    failed run still shows what was spent. A list and window that already has a ``done`` pull is
    not bought again unless the operator forces it.
    """

    __tablename__ = "pr_list_pulls"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    list_key: Mapped[str] = mapped_column(String(30), nullable=False)
    window_start: Mapped[date] = mapped_column(Date, nullable=False)
    window_end: Mapped[date] = mapped_column(Date, nullable=False)
    criteria: Mapped[Any] = mapped_column(JSONB, nullable=False)  # every criteria set bought, in order
    matching_count: Mapped[int] = mapped_column(Integer, nullable=False)
    exports_consumed: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    records_stored: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    status: Mapped[str] = mapped_column(String(10), nullable=False, default="running", server_default=text("'running'"))
    error: Mapped[Optional[str]] = mapped_column(String(200))
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    finished_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))

    __table_args__ = (
        CheckConstraint(_CALLING_LIST_KEYS_SQL, name="ck_lending_pr_list_pulls_list"),
        CheckConstraint("status IN ('running', 'done', 'failed')", name="ck_lending_pr_list_pulls_status"),
        Index("idx_lending_pr_list_pulls_list_window", "list_key", "window_start", "window_end"),
    )


class LendingPrListRecord(LendingBase):
    """One PropertyRadar property on one calling list. Unique per list and property, so a property
    can be on several lists, apart from the maturity pipeline's public.property_radar_records.

    ``qualifies`` is the post-export check (maturity inside the window, resale within the hold
    limit); a record that fails it is kept with ``exclusion_reason`` for audit and never loaded.
    ``contact_key`` groups the records that reach the same person (the owner, or the seller for
    wholesalers), so each person is traced once.
    """

    __tablename__ = "pr_list_records"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    list_key: Mapped[str] = mapped_column(String(30), nullable=False)
    pull_id: Mapped[int] = mapped_column(BigInteger, ForeignKey(f"{LENDING_SCHEMA}.pr_list_pulls.id"), nullable=False)
    radar_id: Mapped[str] = mapped_column(String(40), nullable=False)
    state: Mapped[Optional[str]] = mapped_column(String(2))
    county: Mapped[Optional[str]] = mapped_column(String(80))
    apn: Mapped[Optional[str]] = mapped_column(String(60))
    property_address: Mapped[Optional[str]] = mapped_column(Text)
    city: Mapped[Optional[str]] = mapped_column(String(80))
    zip: Mapped[Optional[str]] = mapped_column(String(10))
    property_type: Mapped[Optional[str]] = mapped_column(String(20))
    owner_name: Mapped[Optional[str]] = mapped_column(Text)
    ownership_type: Mapped[Optional[str]] = mapped_column(String(30))
    owner_mailing_address: Mapped[Optional[str]] = mapped_column(Text)
    owner_mailing_city: Mapped[Optional[str]] = mapped_column(String(80))
    owner_mailing_state: Mapped[Optional[str]] = mapped_column(String(20))
    owner_mailing_zip: Mapped[Optional[str]] = mapped_column(String(10))
    principal_name: Mapped[Optional[str]] = mapped_column(Text)
    loan_type: Mapped[Optional[str]] = mapped_column(String(30))  # e.g. "Non-Conforming"
    lender_name: Mapped[Optional[str]] = mapped_column(Text)
    loan_recorded_date: Mapped[Optional[date]] = mapped_column(Date)
    loan_amount: Mapped[Optional[float]] = mapped_column(Numeric(14, 2))
    loan_term_years: Mapped[Optional[int]] = mapped_column(SmallInteger)
    est_maturity_date: Mapped[Optional[date]] = mapped_column(Date)
    last_transfer_date: Mapped[Optional[date]] = mapped_column(Date)
    last_transfer_value: Mapped[Optional[float]] = mapped_column(Numeric(14, 2))
    last_transfer_seller: Mapped[Optional[str]] = mapped_column(Text)
    last_transfer_type: Mapped[Optional[str]] = mapped_column(String(40))
    down_payment_pct: Mapped[Optional[float]] = mapped_column(Numeric(6, 2))
    prior_transfer_months: Mapped[Optional[int]] = mapped_column(SmallInteger)
    qualifies: Mapped[bool] = mapped_column(Boolean, nullable=False)
    match_strength: Mapped[Optional[str]] = mapped_column(String(10))  # confirmed / likely, when it qualifies
    exclusion_reason: Mapped[Optional[str]] = mapped_column(String(40))
    contact_key: Mapped[Optional[str]] = mapped_column(String(64))  # sha256 of the normalized person to reach
    raw: Mapped[Any] = mapped_column(JSONB, nullable=False)
    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        CheckConstraint(_CALLING_LIST_KEYS_SQL, name="ck_lending_pr_list_records_list"),
        CheckConstraint("match_strength IS NULL OR match_strength IN ('confirmed', 'likely')",
                        name="ck_lending_pr_list_records_strength"),
        CheckConstraint("qualifies = (exclusion_reason IS NULL)", name="ck_lending_pr_list_records_qualifies"),
        Index("uq_lending_pr_list_records_list_radar", "list_key", "radar_id", unique=True),
        Index("idx_lending_pr_list_records_contact", "list_key", "contact_key"),
    )


class LendingPrListTraceSubject(LendingBase):
    """Who Tracerfy is sent for one person on a calling list whose people come as a name only (Wholesalers),
    and where the name and address came from (src/lending/pr_list_trace_subjects.py). ``source`` 'none' with
    an ``untraceable_reason`` is kept for audit and never sent."""

    __tablename__ = "pr_list_trace_subjects"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    list_key: Mapped[str] = mapped_column(String(30), nullable=False)
    contact_key: Mapped[str] = mapped_column(String(64), nullable=False)
    radar_id: Mapped[str] = mapped_column(String(40), nullable=False)  # the record the subject came from
    subject_name: Mapped[Optional[str]] = mapped_column(Text)
    first_name: Mapped[Optional[str]] = mapped_column(String(80))
    last_name: Mapped[Optional[str]] = mapped_column(String(120))
    address: Mapped[Optional[str]] = mapped_column(Text)
    city: Mapped[Optional[str]] = mapped_column(String(80))
    state: Mapped[Optional[str]] = mapped_column(String(20))
    zip: Mapped[Optional[str]] = mapped_column(String(10))
    source: Mapped[str] = mapped_column(String(20), nullable=False)  # seller_property / sunbiz_member / none
    sunbiz_doc_number: Mapped[Optional[str]] = mapped_column(String(20))
    untraceable_reason: Mapped[Optional[str]] = mapped_column(String(40))
    built_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        CheckConstraint("source IN ('seller_property', 'sunbiz_member', 'none')", name="ck_lending_pr_list_trace_subjects_source"),
        CheckConstraint("(source = 'none') = (untraceable_reason IS NOT NULL)", name="ck_lending_pr_list_trace_subjects_reason"),
        Index("uq_lending_pr_list_trace_subjects_list_contact", "list_key", "contact_key", unique=True),
    )


class LendingInstantlyReply(LendingBase):
    """One reply to an NDL Instantly cold email (P1.3), from ``POST /webhooks/lending/instantly``.

    ``status``: new (waiting for Cora's sweep to classify it, draft an answer and post the triage) -> done, or
    suppressed (a STOP or unsubscribe: no answer is ever drafted; ``suppressed_at`` is set once the opt-out is
    recorded, and the sweep retries one that failed) or failed (gave up after ``attempts``). ``reply_text`` is kept
    so the answer can be drafted; it is never logged or put in the inbox payload. ``action_id`` is the approval card
    in ``pending_actions``; ``triage_posted_at`` the post in the replies channel. ``ghl_handoff_pending_at``: a Deal
    reply whose GHL handoff waited out an R1 0.6 dependency pause; the sweep retries it until it is handed over."""

    __tablename__ = "instantly_replies"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    dedup_key: Mapped[str] = mapped_column(String(200), nullable=False)
    event_type: Mapped[str] = mapped_column(String(40), nullable=False)
    lead_email: Mapped[str] = mapped_column(String(320), nullable=False)  # lower-cased
    first_name: Mapped[Optional[str]] = mapped_column(String(100))
    campaign_id: Mapped[Optional[str]] = mapped_column(String(100))
    campaign_name: Mapped[Optional[str]] = mapped_column(String(200))
    email_account: Mapped[Optional[str]] = mapped_column(String(320))  # our Instantly inbox that received the reply
    reply_to_uuid: Mapped[Optional[str]] = mapped_column(String(100))  # Instantly's id of the reply email
    reply_subject: Mapped[Optional[str]] = mapped_column(String(500))
    reply_text: Mapped[str] = mapped_column(Text, nullable=False, default="", server_default=text("''"))
    stop_request: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="new", server_default=text("'new'"))
    intent: Mapped[Optional[str]] = mapped_column(String(16))
    summary: Mapped[Optional[str]] = mapped_column(String(300))  # one line, no numbers, no contact details
    action_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    opt_out_event_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    suppressed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    triage_posted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    last_error: Mapped[Optional[str]] = mapped_column(String(200))  # exception class or a fixed reason only
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    processed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    ghl_handoff_pending_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))

    __table_args__ = (
        CheckConstraint("status IN ('new', 'suppressed', 'done', 'failed')", name="ck_instantly_replies_status"),
        CheckConstraint("intent IS NULL OR intent IN ('deal', 'question', 'objection', 'dead', 'unsubscribe', 'unclassified')",
                        name="ck_instantly_replies_intent"),
        Index("uq_instantly_replies_dedup", "dedup_key", unique=True),
        Index("ix_instantly_replies_open", "received_at",
              postgresql_where=text("status = 'new' OR (status = 'suppressed' AND suppressed_at IS NULL)")),
        Index("ix_instantly_replies_handoff_pending", "ghl_handoff_pending_at",
              postgresql_where=text("ghl_handoff_pending_at IS NOT NULL")),
    )


class LendingInboxEvent(LendingBase):
    """R1 1.5: one inbound GHL message or missed inbound call waiting for (or past) Cora's triage.

    Written only by ``src.lending.inbox.unified_triage.record_inbound``. ``status``: new -> done, failed (gave up
    after ``attempts``) or skipped_test. ``body`` is kept so the answer can be drafted (NULL for calls); it is never
    logged or put in the inbox payload. ``answered_by`` / ``ai_handoff`` record what the GHL reply agent or a person
    did with a text before Cora's grace period ended. ``action_id`` is the approval card in ``pending_actions``."""

    __tablename__ = "inbox_events"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    dedup_key: Mapped[str] = mapped_column(String(200), nullable=False)
    source: Mapped[str] = mapped_column(String(20), nullable=False)
    channel: Mapped[str] = mapped_column(String(20), nullable=False)
    ghl_contact_id: Mapped[Optional[str]] = mapped_column(String(64))
    phone: Mapped[Optional[str]] = mapped_column(String(20))
    email: Mapped[Optional[str]] = mapped_column(String(320))
    first_name: Mapped[Optional[str]] = mapped_column(String(100))
    subject: Mapped[Optional[str]] = mapped_column(String(500))
    body: Mapped[Optional[str]] = mapped_column(Text)
    occurred_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="new", server_default=text("'new'"))
    intent: Mapped[Optional[str]] = mapped_column(String(16))
    summary: Mapped[Optional[str]] = mapped_column(String(300))
    action_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    josh_pinged: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    answered_by: Mapped[Optional[str]] = mapped_column(String(16))
    answered_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    ai_handoff: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    triage_posted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    processed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    last_error: Mapped[Optional[str]] = mapped_column(String(200))  # exception class or a fixed reason only

    __table_args__ = (
        CheckConstraint("status IN ('new', 'done', 'failed', 'skipped_test')", name="ck_inbox_events_status"),
        CheckConstraint("intent IS NULL OR intent IN ('deal', 'question', 'objection', 'dead', 'stop', 'unclassified')",
                        name="ck_inbox_events_intent"),
        Index("uq_inbox_events_dedup", "dedup_key", unique=True),
        Index("ix_inbox_events_new", "received_at", postgresql_where=text("status = 'new'")),
    )


class LendingCardEdit(LendingBase):
    """P1.4: one Revise on an approval card, as before and after states plus a line diff.

    Written by ``src.lending.standing_sends.record_card_edit`` from Cora's revise handler. ``revision_no`` is the
    revision's position in ``pending_actions.revisions`` (1 = first edit). ``before`` / ``after`` hold only the
    editable message fields (subject, body, stage, tag, title), never recipient details. ``template_version`` is set
    for agent-job drafts and drives the Standing Sends Tracker; other cards are recorded with it NULL."""

    __tablename__ = "card_edits"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    action_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    revision_no: Mapped[int] = mapped_column(Integer, nullable=False)
    template_version: Mapped[Optional[str]] = mapped_column(String(80))
    channel: Mapped[str] = mapped_column(String(64), nullable=False)
    tool_name: Mapped[str] = mapped_column(String(100), nullable=False)
    before: Mapped[dict] = mapped_column(JSONB, nullable=False)
    after: Mapped[dict] = mapped_column(JSONB, nullable=False)
    diff: Mapped[str] = mapped_column(Text, nullable=False, default="", server_default=text("''"))
    instruction: Mapped[Optional[str]] = mapped_column(Text)  # what the approver asked Cora to change
    edited_by: Mapped[Optional[str]] = mapped_column(String(32))  # Slack user id
    edited_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        Index("uq_card_edits_action_revision", "action_id", "revision_no", unique=True),
        Index("ix_card_edits_template", "template_version", postgresql_where=text("template_version IS NOT NULL")),
    )


class LendingTemplateGraduation(LendingBase):
    """P1.4: a template version that graduated to standing auto-send (``config/lending_standing_sends.py``).

    Written once by Cora's sweep the first time the template meets the rule; the counts are the evidence at that
    moment. ``revoked_at`` set = it needs approval cards again (and is never re-graduated automatically)."""

    __tablename__ = "template_graduations"

    template_version: Mapped[str] = mapped_column(String(80), primary_key=True)
    graduated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    approvals: Mapped[int] = mapped_column(Integer, nullable=False)
    edited: Mapped[int] = mapped_column(Integer, nullable=False)
    rejected: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    edit_rate: Mapped[float] = mapped_column(Numeric(5, 4), nullable=False)
    revoked_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    revoked_by: Mapped[Optional[str]] = mapped_column(String(64))


class LendingGhlOpportunityStage(LendingBase):
    """P2.4: the stage each GHL opportunity is in now and since when, kept by ``POST /webhooks/lending/ghl-stage``.
    A redelivered stage keeps ``entered_at``; a move to a different stage resets it (``ghl_stage_events`` keeps
    the first entry per stage only, so it cannot say how long a deal has sat where it is)."""

    __tablename__ = "ghl_opportunity_stage"

    ghl_opportunity_id: Mapped[str] = mapped_column(String(100), primary_key=True)
    stage_name: Mapped[str] = mapped_column(String(100), nullable=False)
    stage_key: Mapped[str] = mapped_column(String(100), nullable=False)
    entered_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    phone: Mapped[Optional[str]] = mapped_column(String(20))  # phone_utils.normalize
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (Index("idx_lending_ghl_opportunity_stage_key", "stage_key", "entered_at"),
                      Index("idx_lending_ghl_opportunity_stage_phone", "phone"))


class LendingDocChase(LendingBase):
    """P2.4: one document chase, started when an approver says the borrower accepted the term sheet. One open chase
    per phone. Its upload links are in ``doc_chase_links``."""

    __tablename__ = "doc_chases"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    lead_ref: Mapped[str] = mapped_column(String(40), nullable=False)
    ghl_contact_id: Mapped[Optional[str]] = mapped_column(String(100))
    ghl_opportunity_id: Mapped[Optional[str]] = mapped_column(String(100))
    loan_file_id: Mapped[Optional[int]] = mapped_column(BigInteger)  # lending.loan_files.id when the phone has one
    first_name: Mapped[Optional[str]] = mapped_column(String(80))
    phone: Mapped[Optional[str]] = mapped_column(String(20))  # phone_utils.normalize
    email: Mapped[Optional[str]] = mapped_column(String(255))
    lender_key: Mapped[str] = mapped_column(String(40), nullable=False)
    quote_id: Mapped[Optional[uuid.UUID]] = mapped_column(UUID(as_uuid=True))
    accepted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    accepted_by: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(12), nullable=False, default="open", server_default=text("'open'"))
    status_reason: Mapped[Optional[str]] = mapped_column(String(120))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        CheckConstraint("status IN ('open', 'complete', 'cancelled')", name="ck_lending_doc_chases_status"),
        Index("uq_lending_doc_chases_open_phone", "phone", unique=True, postgresql_where=text("status = 'open'")),
        Index("uq_lending_doc_chases_open_email", text("lower(email)"), unique=True,
              postgresql_where=text("status = 'open' AND phone IS NULL")),
        Index("idx_lending_doc_chases_opportunity", "ghl_opportunity_id"),
    )


class LendingDocChaseLink(LendingBase):
    """P2.4: one upload link sent in a chase message. Only the SHA-256 of the token is stored. Every link of a chase
    works until it expires or the chase closes, so an older message's link still opens the page."""

    __tablename__ = "doc_chase_links"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    chase_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("lending.doc_chases.id"), nullable=False)
    token_hash: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    revoked_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (Index("idx_lending_doc_chase_links_chase", "chase_id"),)


class LendingDocChaseItem(LendingBase):
    """P2.4: one required document on a chase (lender checklist plus quote conditions)."""

    __tablename__ = "doc_chase_items"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    chase_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("lending.doc_chases.id"), nullable=False)
    item_code: Mapped[str] = mapped_column(String(40), nullable=False)
    label: Mapped[str] = mapped_column(String(200), nullable=False)
    received_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))

    __table_args__ = (Index("uq_lending_doc_chase_items_code", "chase_id", "item_code", unique=True),)


class LendingDocChaseUpload(LendingBase):
    """P2.4: one file a borrower uploaded through the chase link; stored on disk under a generated name."""

    __tablename__ = "doc_chase_uploads"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    chase_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("lending.doc_chases.id"), nullable=False)
    item_code: Mapped[str] = mapped_column(String(40), nullable=False)
    original_name: Mapped[str] = mapped_column(String(255), nullable=False)
    stored_path: Mapped[str] = mapped_column(String(300), nullable=False)
    content_type: Mapped[str] = mapped_column(String(100), nullable=False)
    size_bytes: Mapped[int] = mapped_column(Integer, nullable=False)
    uploaded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    drive_file_id: Mapped[Optional[str]] = mapped_column(String(100))  # set once copied to Josh's folder (doc_copies)
    drive_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    drive_retry_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # next try after a failure
    quarantine_status: Mapped[Optional[str]] = mapped_column(String(20))  # 'quarantined' or 'released'; NULL = clean
    quarantine_reason: Mapped[Optional[str]] = mapped_column(String(300))
    superseded_by: Mapped[Optional[str]] = mapped_column(String(60))  # doc key of the staff-chosen replacement

    __table_args__ = (Index("idx_lending_doc_chase_uploads_chase", "chase_id"),)


class LendingDocViewLink(LendingBase):
    """R1 0.2: a 15-minute link an admin was given to view or download one upload. Only the token's SHA-256 is
    stored. ``issued_to`` is ``slack:<user id>`` or ``token:<staff token id>``. A token link re-checks its token when
    opened; a Slack link is stopped by ``revoked_at``, which Cora sets as soon as its issuer is no longer an approver
    (Cora holds the current approver list; lending-api's copy is only as fresh as its last restart)."""

    __tablename__ = "doc_view_links"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    token_hash: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    upload_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("lending.doc_chase_uploads.id"), nullable=False)
    issued_to: Mapped[str] = mapped_column(String(40), nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    revoked_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (Index("idx_lending_doc_view_links_upload", "upload_id"),)


class LendingStaffApiToken(LendingBase):
    """R1 0.2: a person's token for the staff document API. Only its SHA-256 is stored; the raw token is shown once
    when issued (``python -m src.lending.security.staff_tokens``). Valid until ``expires_at`` (90 days) or revoked."""

    __tablename__ = "staff_api_tokens"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(80), nullable=False)
    role: Mapped[str] = mapped_column(String(10), nullable=False)
    token_hash: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    created_by: Mapped[str] = mapped_column(String(80), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    revoked_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))

    __table_args__ = (CheckConstraint("role IN ('admin', 'caller')", name="ck_lending_staff_api_tokens_role"),)


class LendingDocChaseTouch(LendingBase):
    """P2.4: one chase step (day 0 / 2 / 5 / 8) taken for a chase; ``action_id`` is NULL when no channel was usable."""

    __tablename__ = "doc_chase_touches"

    chase_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("lending.doc_chases.id"), primary_key=True)
    chase_day: Mapped[int] = mapped_column(SmallInteger, primary_key=True)
    action_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))


class LendingClosingBlockerCard(LendingBase):
    """P2.4: one row per ET day the 7 AM closing blocker card was posted (same claim pattern as the morning digest)."""

    __tablename__ = "closing_blocker_cards"

    card_day: Mapped[date] = mapped_column(Date, primary_key=True)
    slack_channel: Mapped[Optional[str]] = mapped_column(String(32))
    slack_ts: Mapped[Optional[str]] = mapped_column(String(64))
    posted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    claimed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), server_default=text("now()"))


class LendingSpeedToLead(LendingBase):
    """P2.1: one row per new lead the speed-to-lead step looked at (``src/lending/speed_to_lead.py``).

    The timings Josh is shown (``python -m src.lending.speed_to_lead --report``): when the lead arrived, when the
    intro-text tag and the call-cascade tag reached GHL, and why either was withheld. The calls themselves are GHL's
    (``call_dispositions`` with ``call_source = 'ghl'``). Unique per lead, so a retried delivery never starts a
    second cascade. No phone or email is stored here."""

    __tablename__ = "speed_to_lead"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    source: Mapped[str] = mapped_column(String(20), nullable=False)  # lendingflow | web
    lead_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    ghl_contact_id: Mapped[Optional[str]] = mapped_column(String(64))
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    text_status: Mapped[Optional[str]] = mapped_column(String(30))
    text_tagged_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    call_status: Mapped[Optional[str]] = mapped_column(String(30))
    call_block_reason: Mapped[Optional[str]] = mapped_column(String(60))
    call_tagged_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    voice_eligible: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    # The call queue: when the lead was queued and why (outside_hours / delayed / waiting_turn / a temporary gate
    # reason), and when the queue worker released it (cascade started) or expired it.
    queued_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    queue_reason: Mapped[Optional[str]] = mapped_column(String(60))
    released_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    recheck_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # a not-now lead waits until then
    alerted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # "left the queue" post sent

    __table_args__ = (
        Index("uq_speed_to_lead_source_lead", "source", "lead_id", unique=True),
        Index("ix_speed_to_lead_held_text", "source", "received_at",
              postgresql_where=text("text_status = 'held_for_window'")),
        Index("ix_speed_to_lead_queued", "received_at", postgresql_where=text("call_status = 'queued'")),
        Index("ix_speed_to_lead_call_tagged_at", "call_tagged_at"),
        CheckConstraint("source IN ('lendingflow', 'web')", name="ck_speed_to_lead_source"),
    )


class LendingSpeedToLeadNotice(LendingBase):
    """P2.1 call queue: one row per queue notice posted to the lead-alerts channel (``kind`` = morning / backlog, one
    per Eastern day), so the minute worker posts each once."""

    __tablename__ = "speed_to_lead_notices"

    kind: Mapped[str] = mapped_column(String(30), primary_key=True)
    day: Mapped[date] = mapped_column(Date, primary_key=True)
    posted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now,
                                                server_default=text("now()"))



class LendingInstantQuote(LendingBase):
    """One instant quote issued by POST /api/lending/instant-quote, indicative or rejected.

    The audit record: the request and result exactly as issued, the rules that fired and whether any
    lender value was a placeholder. ``id`` is the public quote_id. ``api_key_label`` is a hash prefix of
    the caller's key, never the key.
    """

    __tablename__ = "instant_quotes"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4,
                                          server_default=text("gen_random_uuid()"))
    status: Mapped[str] = mapped_column(String(20), nullable=False)
    reason: Mapped[Optional[str]] = mapped_column(String(60))
    request: Mapped[dict] = mapped_column(JSONB, nullable=False)
    result: Mapped[dict] = mapped_column(JSONB, nullable=False)
    rules_fired: Mapped[list] = mapped_column(JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb"))
    unconfirmed: Mapped[bool] = mapped_column(Boolean, nullable=False)
    api_key_label: Mapped[str] = mapped_column(String(16), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        CheckConstraint("status IN ('indicative', 'rejected')", name="ck_lending_instant_quotes_status"),
        Index("ix_lending_instant_quotes_created_at", "created_at"),
    )


class LendingAfterHoursConversation(LendingBase):
    """One after-hours inquiry answered by the night responder (``src/lending/after_hours_conversation.py``): the
    three qualifying questions, then a call slot for the next business morning.

    ``state`` is what the lead is being asked now; ``prompted_state`` is the state whose message has gone out, so a
    message is due while the two differ and a reply counts only once they match. ``contact_key`` is the phone, or
    the lower-cased email for a lead reached by email: one open conversation per contact. ``offered_slots`` and
    ``chosen_slot_start`` are slot start times; ``handled_message_ids`` are the inbound messages already applied (a
    redelivered webhook changes nothing). ``sending_claimed_at`` is set while one worker is sending the due message;
    ``sent_messages`` holds a receipt per send (state, template version, provider message id, status, time).
    Answers are free text from the lead: never logged or posted."""

    __tablename__ = "after_hours_conversations"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    inquiry_key: Mapped[str] = mapped_column(String(200), nullable=False)
    source: Mapped[str] = mapped_column(String(40), nullable=False)
    channel: Mapped[str] = mapped_column(String(8), nullable=False)
    contact_key: Mapped[str] = mapped_column(String(320), nullable=False)
    phone: Mapped[Optional[str]] = mapped_column(String(20))  # phone_utils.normalize
    email: Mapped[Optional[str]] = mapped_column(String(320))  # lower-cased
    ghl_contact_id: Mapped[Optional[str]] = mapped_column(String(64))
    first_name: Mapped[Optional[str]] = mapped_column(String(100))
    state: Mapped[str] = mapped_column(String(16), nullable=False, default=QUESTION_STATES[0],
                                       server_default=text(f"'{QUESTION_STATES[0]}'"))
    prompted_state: Mapped[Optional[str]] = mapped_column(String(16))
    answers: Mapped[list] = mapped_column(JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb"))
    offered_slots: Mapped[list] = mapped_column(JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb"))
    chosen_slot_start: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    slot_reprompts: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=0, server_default=text("0"))
    booking_ref: Mapped[Optional[str]] = mapped_column(String(64))
    closed_reason: Mapped[Optional[str]] = mapped_column(String(16))
    handled_message_ids: Mapped[list] = mapped_column(JSONB, nullable=False, default=list,
                                                      server_default=text("'[]'::jsonb"))
    sending_claimed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    send_attempts: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=0, server_default=text("0"))
    sent_messages: Mapped[list] = mapped_column(JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb"))
    ghl_tagged_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # night tag added in GHL
    ghl_untagged_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # and removed
    opened_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    closed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))

    __table_args__ = (
        CheckConstraint(f"state IN ({', '.join(repr(s) for s in CONVERSATION_STATES)})",
                        name="ck_after_hours_conversations_state"),
        CheckConstraint(f"channel IN ({', '.join(repr(c) for c in CONVERSATION_CHANNELS)})",
                        name="ck_after_hours_conversations_channel"),
        Index("uq_after_hours_conversations_inquiry", "inquiry_key", unique=True),
        Index("uq_after_hours_conversations_open_contact", "contact_key", unique=True,
              postgresql_where=text(f"state IN ({', '.join(repr(s) for s in CONVERSATION_OPEN_STATES)})")),
        Index("ix_after_hours_conversations_ghl_contact", "ghl_contact_id",
              postgresql_where=text("ghl_contact_id IS NOT NULL")),
        Index("ix_after_hours_conversations_open", "updated_at",
              postgresql_where=text(f"state IN ({', '.join(repr(s) for s in CONVERSATION_OPEN_STATES)})")),
    )


class LendingMiloSubmission(LendingBase):
    """One Central Lending Milo application per loan package (P3.3).

    Claimed (``pending``) before anything is sent, so a repeated Slack click or CLI run cannot create a
    second application at Central; only ``--force`` re-sends a package that is ``submitted``.
    ``application`` is the mapped Milo field set that was sent; ``milo_ref`` is Milo's loan id or URL.
    """

    __tablename__ = "milo_submissions"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    package_ref: Mapped[str] = mapped_column(String(80), nullable=False, unique=True)
    status: Mapped[str] = mapped_column(String(20), nullable=False)
    is_test: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    application: Mapped[dict] = mapped_column(JSONB, nullable=False)
    milo_ref: Mapped[Optional[str]] = mapped_column(String(300))
    error: Mapped[Optional[str]] = mapped_column(String(300))
    requested_by: Mapped[Optional[str]] = mapped_column(String(64))
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default=text("1"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        CheckConstraint("status IN ('pending', 'submitted', 'failed')", name="ck_lending_milo_submissions_status"),
    )


class LendingMiloCard(LendingBase):
    """One Slack Confirm / Cancel card for a Milo application (P3.3). ``application`` is exactly what the card showed,
    so Confirm sends that and nothing else. ``status``: open -> confirmed | cancelled; a confirm that sent nothing
    (no filler connected, or the duplicate guard refused) leaves it open."""

    __tablename__ = "milo_cards"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    package_ref: Mapped[str] = mapped_column(String(80), nullable=False)
    application: Mapped[dict] = mapped_column(JSONB, nullable=False)
    is_test: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    channel: Mapped[Optional[str]] = mapped_column(String(32))
    message_ts: Mapped[Optional[str]] = mapped_column(String(64))
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="open", server_default=text("'open'"))
    decided_by: Mapped[Optional[str]] = mapped_column(String(64))
    decided_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        CheckConstraint("status IN ('open', 'confirmed', 'cancelled')", name="ck_lending_milo_cards_status"),
    )


class LendingSunbizLlcContact(LendingBase):
    """The person traced for one new Florida real estate LLC (src/tasks/sunbiz_llc_trace.py): who was looked up (an
    officer or the registered agent) and the phones and emails Tracerfy found. Only LLCs with a hit have a row; a miss
    is ledgered in enrichment_usage_logs, which keeps it from being paid for again. Read by the cold-email step."""

    __tablename__ = "sunbiz_llc_contacts"

    document_number: Mapped[str] = mapped_column(String(12), primary_key=True)
    entity_name: Mapped[str] = mapped_column(String(200), nullable=False)
    subject_role: Mapped[str] = mapped_column(String(10), nullable=False)  # officer | agent
    subject_name: Mapped[str] = mapped_column(String(80), nullable=False)
    phones: Mapped[list[str]] = mapped_column(ARRAY(String), nullable=False, server_default=text("'{}'"))
    emails: Mapped[list[str]] = mapped_column(ARRAY(String), nullable=False, server_default=text("'{}'"))
    traced_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        CheckConstraint("subject_role IN ('officer', 'agent')", name="ck_lending_sunbiz_llc_contacts_role"),
    )


class LendingDependencyHealth(LendingBase):
    """R1 0.6: when each outside service or feed last worked (``src.lending.dependency_health``). One row per
    dependency key from ``config/lending_fallbacks.py``; a success clears ``failing_since``. An opt-out feed whose
    ``last_success_at`` is older than its limit means suppression cannot be verified for the channels it protects."""

    __tablename__ = "dependency_health"

    dependency: Mapped[str] = mapped_column(String(40), primary_key=True)
    last_success_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    failing_since: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    detail: Mapped[Optional[str]] = mapped_column(String(200))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))


class LendingDependencyAlert(LendingBase):
    """R1 0.6: one row per alert episode key (a stale feed, LendingFlow silence), so each episode posts once when it
    starts and once when it clears. The episode is saved before it is posted; ``unposted`` names the post Slack has
    not accepted yet, retried every pass until it is."""

    __tablename__ = "dependency_alerts"

    alert_key: Mapped[str] = mapped_column(String(60), primary_key=True)
    active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    since: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    detail: Mapped[Optional[str]] = mapped_column(String(300))
    unposted: Mapped[Optional[str]] = mapped_column(String(12))  # start(_mon) / clear / clear_missed / clr_miss_mon: Slack has not taken it
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))


class LendingExhaustedPhone(LendingBase):
    """R1 0.6: a phone that reached the total attempt history cap (6 attempts in 10 business days). The mark stays
    after the attempts age out, so the phone never reloads from a calling list; only a new inbound (a LendingFlow lead
    or a website form for that phone) clears it (``cleared_at``)."""

    __tablename__ = "exhausted_phones"

    phone: Mapped[str] = mapped_column(String(20), primary_key=True)
    exhausted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default=text("0"))
    cleared_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    cleared_reason: Mapped[Optional[str]] = mapped_column(String(40))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))


class LendingLenderPackage(LendingBase):
    """A drafted package for one file and one secondary lender; at most one open (not submitted / dismissed) per pair."""

    __tablename__ = "lender_packages"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    source_type: Mapped[str] = mapped_column(String(20), nullable=False)  # loan_file | lf_lead
    source_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    lender_key: Mapped[str] = mapped_column(String(60), nullable=False)
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="draft", server_default=text("'draft'"))
    box_confirmed: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=text("false"))
    fit_result: Mapped[Optional[dict]] = mapped_column(JSONB)
    checklist: Mapped[Optional[list]] = mapped_column(JSONB)
    validator_verdict: Mapped[Optional[dict]] = mapped_column(JSONB)
    overrides: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb"))
    screen_fingerprint: Mapped[Optional[str]] = mapped_column(String(64))
    deal_facts_path: Mapped[Optional[str]] = mapped_column(String(300))
    card_channel: Mapped[Optional[str]] = mapped_column(String(40))
    card_ts: Mapped[Optional[str]] = mapped_column(String(40))
    card_refresh_pending: Mapped[bool] = mapped_column(Boolean, server_default=text("false"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        CheckConstraint("status IN ('draft','blocked','ready','submitted','dismissed')",
                        name="ck_lending_lender_packages_status"),
        CheckConstraint("source_type IN ('loan_file','lf_lead')", name="ck_lending_lender_packages_source_type"),
        Index("idx_lending_lender_packages_source", "source_type", "source_id"),
        Index("uq_lending_lender_packages_open", "source_type", "source_id", "lender_key", unique=True,
              postgresql_where=text("status NOT IN ('submitted','dismissed')")),
    )


class LendingLoanFileGuarantor(LendingBase):
    """A guarantor staff recorded on a loan file; the packet validator accepts their name on the file's documents."""

    __tablename__ = "loan_file_guarantors"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    loan_file_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("lending.loan_files.id", ondelete="CASCADE"),
                                              nullable=False)
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    added_by: Mapped[str] = mapped_column(String(80), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (UniqueConstraint("loan_file_id", "name", name="uq_lending_loan_file_guarantors_name"),)


# ── R1 0.9: Shadow mode ─────────────────────────────────────────────────────────

class LendingShadowClass(LendingBase):
    """One named decision-maker in the shadow harness (R1 0.9).

    ``mode`` = off | shadow | live.  ``live`` is not wired for the auto-send judge in this release.
    ``started_at`` is set when mode transitions to shadow; ``ended_at`` when it moves back to off.
    ``changed_by`` is the CLI operator who ran ``--start`` / ``--stop``.
    """

    __tablename__ = "shadow_classes"

    class_name: Mapped[str] = mapped_column(String(80), primary_key=True)
    mode: Mapped[str] = mapped_column(String(10), nullable=False, default="off", server_default=text("'off'"))
    started_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    ended_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    changed_by: Mapped[Optional[str]] = mapped_column(String(80))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        CheckConstraint("mode IN ('off', 'shadow', 'live')", name="ck_lending_shadow_classes_mode"),
    )


class LendingShadowDecision(LendingBase):
    """One shadow prediction by one class for one card (R1 0.9).

    ``subject_kind`` = pending_action | lead | loan_file.  ``subject_ref`` is the string key
    (e.g. ``"action:42"`` for a pending action with id 42).  Unique on ``(class_name, subject_ref)``
    so sweeps are idempotent.

    ``inputs`` holds references and features only — no phone, email or message body.
    ``proposed`` is the judge's prediction payload (e.g. ``{"decision": "approve"}``) plus optional confidence.
    ``rule_version`` is the lender rule version at card creation; NULL before snapshots exist.

    Match fields (filled in by later sweeps):
    * ``actual`` = approve | edit | reject | no_decision
    * ``decision_match`` = True when proposed == actual
    * ``decision_seconds`` = seconds from card creation to Josh's decision
    * ``edit_distance`` = normalised Levenshtein of first draft vs final text
    * ``send_result`` = sent | failed | held
    * ``deal_outcome`` = funded | paid | declined (only for cards with a deal_ref)
    """

    __tablename__ = "shadow_decisions"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    class_name: Mapped[str] = mapped_column(String(80), nullable=False)
    class_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default=text("1"))
    subject_kind: Mapped[str] = mapped_column(String(20), nullable=False)
    subject_ref: Mapped[str] = mapped_column(String(80), nullable=False)
    inputs: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb"))
    rule_version: Mapped[Optional[int]] = mapped_column(Integer)
    confidence: Mapped[Optional[float]] = mapped_column(Numeric(5, 4))
    proposed: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    # match fields — filled in by later sweeps
    actual: Mapped[Optional[str]] = mapped_column(String(16))
    decision_match: Mapped[Optional[bool]] = mapped_column(Boolean)
    decided_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    decision_seconds: Mapped[Optional[float]] = mapped_column(Numeric(10, 2))
    edit_distance: Mapped[Optional[float]] = mapped_column(Numeric(5, 4))
    send_result: Mapped[Optional[str]] = mapped_column(String(16))
    deal_outcome: Mapped[Optional[str]] = mapped_column(String(20))
    outcome_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))

    __table_args__ = (
        CheckConstraint("subject_kind IN ('pending_action', 'lead', 'loan_file')",
                        name="ck_lending_shadow_decisions_subject_kind"),
        CheckConstraint("actual IN ('approve', 'edit', 'reject', 'no_decision') OR actual IS NULL",
                        name="ck_lending_shadow_decisions_actual"),
        CheckConstraint("send_result IN ('sent', 'failed', 'held') OR send_result IS NULL",
                        name="ck_lending_shadow_decisions_send_result"),
        Index("uq_lending_shadow_decisions_class_ref", "class_name", "subject_ref", unique=True),
        Index("ix_lending_shadow_decisions_created_at", "created_at"),
    )


class LendingClayEnrichment(LendingBase):
    """R1 1.3: one Clay lookup per (morning-list item, field). ``src.lending.morning_list.clay`` writes it; a row inside
    ``LENDING_CLAY_TTL_DAYS`` means the lead is never paid for twice, and today's rows count toward the daily cap."""

    __tablename__ = "clay_enrichments"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    lead_ref: Mapped[str] = mapped_column(String(64), nullable=False)  # morning-list ref, e.g. dlr:99, lf:12
    field: Mapped[str] = mapped_column(String(20), nullable=False)  # email / llc_owner
    run_id: Mapped[Optional[str]] = mapped_column(String(64))  # Clay routine_run_id
    status: Mapped[str] = mapped_column(String(12), nullable=False)  # pending / found / not_found
    value: Mapped[Optional[str]] = mapped_column(String(255))  # found email (lower-cased) or verified owner name
    requested_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    enriched_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))

    __table_args__ = (
        UniqueConstraint("lead_ref", "field", name="uq_lending_clay_enrichments_ref_field"),
        CheckConstraint("status IN ('pending', 'found', 'not_found')", name="ck_lending_clay_enrichments_status"),
        Index("ix_lending_clay_enrichments_requested_at", "requested_at"),
    )


from sqlalchemy import false  # noqa: E402  (R1 1.8 server defaults below)

# R1 1.8: BIGINT in PostgreSQL, INTEGER on SQLite so the intake tests' create_all gets a rowid primary key.
_INTAKE_ID = BigInteger().with_variant(Integer, "sqlite")


def _in_list(values: tuple[str, ...]) -> str:
    return ", ".join(f"'{value}'" for value in values)


def _intake_fk() -> ForeignKey:
    return ForeignKey("lending.intake_applications.id")


class LendingIntakeApplication(LendingBase):
    """R1 1.8: one borrower application through the staged intake (``src.lending.staged_intake``).

    ``answers`` is a JSON object of the Stage 1 and Stage 2 answers (an unknown answer is absent or null). Stage 1
    submit creates the website lead (``web_lead_id``) through the existing web-lead path; a wholesaler's buyer link
    starts the row as a ``draft`` with ``partner_id`` set; an owner-occupied answer stops it as ``excluded``. Times are
    always written by the application, never by the database, so the same SQL runs on SQLite in tests."""

    __tablename__ = "intake_applications"

    id: Mapped[int] = mapped_column(_INTAKE_ID, primary_key=True, autoincrement=True)
    stage: Mapped[str] = mapped_column(String(10), nullable=False, default="draft")
    purpose: Mapped[Optional[str]] = mapped_column(String(20))
    refi_kind: Mapped[Optional[str]] = mapped_column(String(20))
    loan_type: Mapped[Optional[str]] = mapped_column(String(30))  # LoanType value, set at Stage 2 submit
    answers: Mapped[str] = mapped_column(Text, nullable=False, default="{}")
    partner_id: Mapped[Optional[int]] = mapped_column(BigInteger)  # the wholesaler whose buyer link started it
    web_lead_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    will_contact: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=false())  # the lead may be followed up
    is_test: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=false())  # Q35 reporting flag
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now)
    stage1_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    stage2_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))

    __table_args__ = (
        CheckConstraint(f"stage IN ({_in_list(INTAKE_APPLICATION_STAGES)})", name="ck_lending_intake_applications_stage"),
        Index("ix_lending_intake_applications_web_lead_id", "web_lead_id"),
    )


class LendingIntakeToken(LendingBase):
    """R1 1.8: a link token for one application, hash only. ``resume`` = the save-and-resume link (asks the phone's
    last four digits), ``session`` = the hidden token that carries the borrower to Stage 2, ``buyer`` = a wholesaler's
    one-time buyer link."""

    __tablename__ = "intake_tokens"

    id: Mapped[int] = mapped_column(_INTAKE_ID, primary_key=True, autoincrement=True)
    application_id: Mapped[int] = mapped_column(BigInteger, _intake_fk(), nullable=False)
    purpose: Mapped[str] = mapped_column(String(10), nullable=False)
    token_hash: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    used_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    wrong_tries: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=0, server_default=text("0"))
    locked_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now)

    __table_args__ = (
        CheckConstraint(f"purpose IN ({_in_list(INTAKE_TOKEN_PURPOSES)})", name="ck_lending_intake_tokens_purpose"),
        Index("ix_lending_intake_tokens_application_id", "application_id"),
    )


class LendingIntakeLookup(LendingBase):
    """R1 1.8: one background lookup per application and kind (sunbiz / parcel / contract), run by the intake sweep
    with retry and backoff. ``result`` is JSON; ``live_call_at`` marks the row's last paid call."""

    __tablename__ = "intake_lookups"

    id: Mapped[int] = mapped_column(_INTAKE_ID, primary_key=True, autoincrement=True)
    application_id: Mapped[int] = mapped_column(BigInteger, _intake_fk(), nullable=False)
    kind: Mapped[str] = mapped_column(String(10), nullable=False)
    status: Mapped[str] = mapped_column(String(10), nullable=False, default="pending")
    attempts: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=0, server_default=text("0"))
    next_attempt_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    claimed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    live_call_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    result: Mapped[Optional[str]] = mapped_column(Text)
    last_error: Mapped[Optional[str]] = mapped_column(String(200))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now)

    __table_args__ = (
        UniqueConstraint("application_id", "kind", name="uq_lending_intake_lookups_application_kind"),
        CheckConstraint(f"kind IN ({_in_list(INTAKE_LOOKUP_KINDS)})", name="ck_lending_intake_lookups_kind"),
        CheckConstraint(f"status IN ({_in_list(INTAKE_LOOKUP_STATUSES)})", name="ck_lending_intake_lookups_status"),
        Index("ix_lending_intake_lookups_due", "status", "next_attempt_at"),
    )


class LendingIntakePaidCall(LendingBase):
    """R1 1.8: one row per paid lookup call (ATTOM, Claude), written before the call. The daily caps count these, so a
    replaced lookup row can never hide a call already made."""

    __tablename__ = "intake_paid_calls"

    id: Mapped[int] = mapped_column(_INTAKE_ID, primary_key=True, autoincrement=True)
    kind: Mapped[str] = mapped_column(String(10), nullable=False)
    application_id: Mapped[int] = mapped_column(BigInteger, _intake_fk(), nullable=False)
    called_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (Index("ix_lending_intake_paid_calls_kind_called_at", "kind", "called_at"),)


class LendingIntakeUpload(LendingBase):
    """R1 1.8: the purchase contract a borrower (or the wholesaler, on a buyer link) attached. Scanned by the 1.7
    injection scan before any reader opens it; a quarantined file is never sent to the AI reader."""

    __tablename__ = "intake_uploads"

    id: Mapped[int] = mapped_column(_INTAKE_ID, primary_key=True, autoincrement=True)
    application_id: Mapped[int] = mapped_column(BigInteger, _intake_fk(), nullable=False)
    original_name: Mapped[str] = mapped_column(String(200), nullable=False)
    stored_path: Mapped[str] = mapped_column(String(500), nullable=False)
    content_type: Mapped[str] = mapped_column(String(80), nullable=False)
    size_bytes: Mapped[int] = mapped_column(Integer, nullable=False)
    quarantine_status: Mapped[Optional[str]] = mapped_column(String(12))
    quarantine_reason: Mapped[Optional[str]] = mapped_column(String(300))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now)

    __table_args__ = (Index("ix_lending_intake_uploads_application_id", "application_id"),)


class LendingIntakeLookupCache(LendingBase):
    """R1 1.8: a Sunbiz or parcel answer by normalized LLC name / address, so the same LLC or address is never looked
    up twice inside the cache window (``config.lending_staged_intake``)."""

    __tablename__ = "intake_lookup_cache"

    kind: Mapped[str] = mapped_column(String(10), primary_key=True)
    cache_key: Mapped[str] = mapped_column(String(250), primary_key=True)
    result: Mapped[str] = mapped_column(Text, nullable=False)
    fetched_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now)


_SPINE_KINDS_SQL = "kind IN ('phone', 'email', 'entity', 'ghl_contact', 'batchdialer_contact')"


class LendingContactSpine(LendingBase):
    """R1 1.1: one canonical contact per person (``lending.contacts`` stays the per-phone compliance record)."""

    __tablename__ = "contact_spine"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    seed_key: Mapped[str] = mapped_column(String(120), nullable=False, unique=True)  # smallest "source:ref" that created it
    display_name: Mapped[Optional[str]] = mapped_column(String(200))
    merged_into: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("lending.contact_spine.id"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))


class LendingContactIdentifier(LendingBase):
    """A phone / email / LLC / external id of a spine contact. ``merge_key`` false = a known landline (never merges)."""

    __tablename__ = "contact_identifiers"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    contact_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("lending.contact_spine.id"), nullable=False)
    kind: Mapped[str] = mapped_column(String(30), nullable=False)
    value: Mapped[str] = mapped_column(String(320), nullable=False)
    merge_key: Mapped[bool] = mapped_column(Boolean, nullable=False)
    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (
        CheckConstraint(_SPINE_KINDS_SQL, name="ck_lending_contact_identifiers_kind"),
        UniqueConstraint("kind", "value", "contact_id", name="uq_lending_contact_identifiers_kind_value_contact"),
        Index("uq_lending_contact_identifiers_merge_key", "kind", "value", unique=True,
              postgresql_where=text("merge_key"), sqlite_where=text("merge_key")),
        Index("ix_lending_contact_identifiers_contact", "contact_id"),
    )


class LendingContactSource(LendingBase):
    """Which spine contact a source row (``source`` = table name, ``source_ref`` = its row ref) belongs to."""

    __tablename__ = "contact_sources"

    source: Mapped[str] = mapped_column(String(40), primary_key=True)
    source_ref: Mapped[str] = mapped_column(String(100), primary_key=True)  # fits call_dispositions.dialer_call_id
    contact_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("lending.contact_spine.id"), nullable=False)
    seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))

    __table_args__ = (Index("ix_lending_contact_sources_contact", "contact_id"),)


class LendingContactSpineMerge(LendingBase):
    """Append-only merge audit: ids only, never the shared value."""

    __tablename__ = "contact_spine_merges"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    survivor_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    merged_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    merged_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, default=_now, server_default=text("now()"))
