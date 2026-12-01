"""Request helpers shared by the intake pages and the Partner Door's "send to buyer" form."""
from __future__ import annotations

from typing import Optional

from fastapi import Request, UploadFile

from config.lending_staged_intake import MAX_CONTRACT_BYTES
from config.settings import get_settings
from src.lending.partners import Upload
from src.lending.staged_intake.service import InvalidIntake, RequestEvidence
from src.lending.staged_intake.uploads import InvalidUpload
from src.services.rate_limit import client_ip


def evidence_of(request: Request) -> RequestEvidence:
    """IP, browser and page of a submission, stored with the website lead as consent evidence."""
    return RequestEvidence(client_ip(request), request.headers.get("user-agent"), str(request.url).split("?")[0])


def link_base(request: Request) -> str:
    """The public host for resume and buyer links (``LENDING_INTAKE_LINK_BASE_URL``, else this request's host)."""
    return (get_settings().lending_intake_link_base_url or str(request.base_url)).rstrip("/")


def read_upload(upload: Optional[UploadFile]) -> Optional[Upload]:
    """The posted file, read one byte past the size limit so an oversize file is caught without reading all of it."""
    if upload is None:
        return None
    data = upload.file.read(MAX_CONTRACT_BYTES + 1)
    return Upload(original_name=upload.filename or "", content_type=upload.content_type or "", data=data)


def form_errors(exc: Exception) -> list[str]:
    """The messages to show on the form for a refused submission (``InvalidIntake`` or ``InvalidUpload``)."""
    if isinstance(exc, InvalidIntake):
        return exc.errors
    if isinstance(exc, InvalidUpload):
        return [str(exc)]
    raise TypeError(type(exc).__name__)
