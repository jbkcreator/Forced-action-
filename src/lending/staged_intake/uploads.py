"""The purchase contract attached to an application: check, store, scan (R1 1.7 injection scan), record.

A file the scan quarantines is kept on disk and never opened again by any reader; the scan fails closed (a scan
error quarantines). Same file types as the Partner Door, one file, up to ``MAX_CONTRACT_BYTES``.
"""
from __future__ import annotations

import logging
import re
import uuid
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

from config.lending_partners import UPLOAD_TYPES
from config.lending_staged_intake import MAX_CONTRACT_BYTES
from src.lending.packaging.packet_validator import DocInput, Outcome, validate_injection_only
from src.lending.partners import Upload

logger = logging.getLogger(__name__)

INTAKE_UPLOADS = "intake_uploads"
QUARANTINED = "quarantined"
_SAFE_NAME = re.compile(r"[^A-Za-z0-9._-]")


class InvalidUpload(ValueError):
    """Shown to the borrower as is."""


@dataclass(frozen=True)
class StoredContract:
    upload_id: int
    quarantine_reasons: tuple[str, ...]  # empty: clean

    @property
    def quarantined(self) -> bool:
        return bool(self.quarantine_reasons)


def present(upload: Optional[Upload]) -> Optional[Upload]:
    """The upload, or None for an empty file input. Raises InvalidUpload for a wrong type or an oversize file."""
    if upload is None or not upload.original_name or not upload.data:
        return None
    allowed = UPLOAD_TYPES.get(Path(upload.original_name).suffix.lower())
    if allowed is None or (upload.content_type or "").lower() not in allowed:
        raise InvalidUpload("The contract must be a PDF, JPG, PNG or HEIC file.")
    if len(upload.data) > MAX_CONTRACT_BYTES:
        raise InvalidUpload(f"The contract must be {MAX_CONTRACT_BYTES // (1024 * 1024)} MB or less.")
    return upload


def injection_reasons(stored_path: str) -> tuple[str, ...]:
    """The 1.7 upload-time scan: reasons to quarantine, empty when clean. A scan error is itself a reason."""
    verdict = validate_injection_only(DocInput(0, INTAKE_UPLOADS, None, stored_path))
    return tuple(verdict.reasons) if verdict.outcome is Outcome.QUARANTINE else ()


def store_contract(db: Session, application_id: int, upload: Upload, *, upload_dir: str,
                   now: datetime) -> StoredContract:
    """Write the file, scan it, record the row (quarantined when the scan says so). The caller commits; on a database
    error the file is removed again."""
    folder = Path(upload_dir) / str(application_id)
    folder.mkdir(parents=True, exist_ok=True)
    stored = folder / f"{uuid.uuid4().hex}{Path(upload.original_name).suffix.lower()}"
    stored.write_bytes(upload.data)
    try:
        reasons = injection_reasons(str(stored))
        upload_id = int(db.execute(
            text("INSERT INTO lending.intake_uploads (application_id, original_name, stored_path, content_type, "
                 "size_bytes, quarantine_status, quarantine_reason, created_at) VALUES (:app, :name, :path, :type, "
                 ":size, :q, :reason, :now) RETURNING id"),
            {"app": application_id, "name": _SAFE_NAME.sub("_", upload.original_name)[:200], "path": str(stored),
             "type": upload.content_type[:80], "size": len(upload.data), "q": QUARANTINED if reasons else None,
             "reason": "; ".join(reasons)[:300] or None, "now": now},
        ).scalar_one())
    except Exception:
        stored.unlink(missing_ok=True)
        raise
    if reasons:
        logger.warning("[staged-intake] contract upload %s of application %s quarantined", upload_id, application_id)
    return StoredContract(upload_id, reasons)


def alert_quarantined(stored: Optional[StoredContract]) -> None:
    """One ops alert after the commit, like every other quarantined borrower upload. Never raises."""
    if stored is None or not stored.quarantined:
        return
    from src.lending.packaging.quarantine import alert_quarantine

    alert_quarantine(INTAKE_UPLOADS, stored.upload_id, stored.quarantine_reasons)


def is_quarantined(db: Session, upload_id: int) -> bool:
    """Read again right before a reader opens the file: an admin may quarantine it later, never the other way."""
    status = db.execute(text("SELECT quarantine_status FROM lending.intake_uploads WHERE id = :id"),
                        {"id": upload_id}).scalar()
    return status == QUARANTINED
