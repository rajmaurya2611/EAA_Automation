"""Firebase Realtime Database coordination for independent AKTU backends."""
from __future__ import annotations

import hashlib
import os
import socket
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import firebase_admin
from firebase_admin import credentials, db
from dotenv import load_dotenv

# Explicitly load the project-root .env, even when Uvicorn starts elsewhere.
PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")

APP_NAME = os.getenv("FIREBASE_APP_NAME", "aktu-pdf-sync").strip()
COLLECTION = os.getenv("FIREBASE_COLLECTION_PATH", "version12/AKTU/circulars/documents").strip().strip("/")

# Refuse unexpected root writes. Set AKTU_REQUIRED_ROOT to the EXACT
# existing RTDB parent key (case-sensitive). Both backends must match.
REQUIRED_ROOT = os.getenv("AKTU_REQUIRED_ROOT", "version12").strip().strip("/")
if not REQUIRED_ROOT or COLLECTION.split("/", 1)[0] != REQUIRED_ROOT:
    raise RuntimeError(
        f"Unsafe FIREBASE_COLLECTION_PATH={COLLECTION!r}; "
        f"expected a path beneath {REQUIRED_ROOT!r}. "
        "Check project-root .env and restart both backends."
    )

if not APP_NAME:
    raise ValueError("FIREBASE_APP_NAME cannot be empty")
if not COLLECTION or any(
    not part or any(char in part for char in ".#$[]")
    for part in COLLECTION.split("/")
):
    raise ValueError("Invalid FIREBASE_COLLECTION_PATH in .env")

# Sibling of COLLECTION; tracks the newest notice date already seen so a
# download run can stop at that boundary instead of scanning into old backlog.
SYNC_STATE_PATH = COLLECTION.rsplit("/", 1)[0] + "/sync_state"


class ClaimRejected(Exception):
    """Another worker owns a live claim, or the document is already completed."""


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def backend_id() -> str:
    return os.getenv("AKTU_BACKEND_ID", socket.gethostname())


def document_url(url: str) -> str:
    """Stable exact-URL identity (without URL fragments)."""
    parts = urlsplit(url.strip())
    if parts.scheme.lower() not in ("https", "http") or not parts.netloc:
        raise ValueError(f"Invalid PDF URL: {url!r}")
    return urlunsplit((parts.scheme.lower(), parts.netloc.lower(), parts.path,
                       parts.query, ""))


def document_id(url: str) -> str:
    # RTDB child keys cannot contain / . # $ [ ] ; keep the full URL as a value.
    return hashlib.sha256(document_url(url).encode("utf-8")).hexdigest()


def _firebase_app():
    try:
        return firebase_admin.get_app(APP_NAME)
    except ValueError:
        pass
    credentials_path = os.getenv("FIREBASE_CREDENTIALS_PATH")
    database_url = os.getenv("FIREBASE_DATABASE_URL")
    if not credentials_path or not database_url:
        raise RuntimeError(
            "Set FIREBASE_CREDENTIALS_PATH and FIREBASE_DATABASE_URL on each backend."
        )
    service_account = Path(credentials_path).expanduser()
    if not service_account.is_file():
        raise FileNotFoundError(f"Firebase service-account file not found: {service_account}")
    return firebase_admin.initialize_app(
        credentials.Certificate(str(service_account)),
        {"databaseURL": database_url}, name=APP_NAME,
    )


def _reference(doc_id: str):
    return db.reference(f"{COLLECTION}/{doc_id}", app=_firebase_app())


def get_document(doc_id: str) -> dict | None:
    result = _reference(doc_id).get()
    return result if isinstance(result, dict) else None


def delete_document(doc_id: str) -> bool:
    """Removes a document node entirely. Returns False if it didn't exist."""
    ref = _reference(doc_id)
    if ref.get() is None:
        return False
    ref.delete()
    return True


def is_completed(record: dict | None) -> bool:
    return bool(
        isinstance(record, dict)
        and record.get("status") == "completed"
        and isinstance(record.get("ocr"), dict)
        and (record["ocr"].get("text") or "").strip()
    )


def get_latest_known_posted_on() -> str | None:
    value = db.reference(f"{SYNC_STATE_PATH}/latest_posted_on", app=_firebase_app()).get()
    return value if isinstance(value, str) and value else None


def set_latest_known_posted_on(date_iso: str) -> None:
    db.reference(f"{SYNC_STATE_PATH}/latest_posted_on", app=_firebase_app()).set(date_iso)


def _write_with_owner(doc_id: str, token: str, transform):
    def updater(current):
        if not isinstance(current, dict) or current.get("claim_token") != token:
            raise ClaimRejected("Claim expired or another backend took ownership")
        return transform(dict(current))
    return _reference(doc_id).transaction(updater)


def claim_document(pdf: dict) -> tuple[str, str | None, str]:
    """Returns (doc_id, token_or_None, reason). Atomic across both backends."""
    url = document_url(pdf["url"])
    doc_id = document_id(url)
    token = uuid.uuid4().hex
    now = time.time()
    ttl = int(os.getenv("AKTU_DOWNLOAD_LEASE_SECONDS", "172800"))  # 48 hours
    worker = backend_id()

    def updater(current):
        if isinstance(current, dict):
            if is_completed(current):
                raise ClaimRejected("already_completed")
            if current.get("status") == "completed":
                raise ClaimRejected("completed_without_ocr_text_review_required")
            if (current.get("status") in ("claimed", "downloaded", "processing")
                    and float(current.get("lease_until_ts") or 0) > now):
                raise ClaimRejected("another_active_claim")
            if (current.get("status") == "failed"
                    and float(current.get("retry_after_ts") or 0) > now):
                raise ClaimRejected("retry_backoff")
            rec = dict(current)
        else:
            rec = {"created_at": utc_now(), "attempts": 0}
        rec.update({
            "filename": pdf["filename"], "title": pdf["title"],
            "pdf_url": url, "posted_on": pdf.get("posted_on"),
            "status": "claimed", "claimed_by": worker,
            "claim_token": token, "lease_until_ts": now + ttl,
            "attempts": int(rec.get("attempts") or 0) + 1,
            "updated_at": utc_now(), "error": None,
        })
        return rec

    try:
        _reference(doc_id).transaction(updater)
        return doc_id, token, "claimed"
    except ClaimRejected as exc:
        return doc_id, None, str(exc)


def mark_downloaded(doc_id: str, token: str, size_bytes: int) -> None:
    def mutate(rec):
        rec.update({"status": "downloaded", "downloaded_at": utc_now(),
                    "downloaded_size_bytes": size_bytes, "updated_at": utc_now()})
        return rec
    _write_with_owner(doc_id, token, mutate)


def start_extraction(doc_id: str, token: str) -> None:
    now = time.time()
    ttl = int(os.getenv("AKTU_EXTRACT_LEASE_SECONDS", "21600"))  # 6 hours

    def mutate(rec):
        if is_completed(rec):
            raise ClaimRejected("Document already completed")
        if (rec.get("status") == "processing"
                and float(rec.get("lease_until_ts") or 0) > now):
            raise ClaimRejected("This document is already being extracted")
        if rec.get("status") not in ("downloaded", "failed", "processing"):
            raise ClaimRejected(f"Cannot extract document in state {rec.get('status')}")
        rec.update({"status": "processing", "lease_until_ts": now + ttl,
                    "updated_at": utc_now()})
        return rec
    _write_with_owner(doc_id, token, mutate)


def heartbeat(doc_id: str, token: str) -> bool:
    ttl = int(os.getenv("AKTU_EXTRACT_LEASE_SECONDS", "21600"))

    def mutate(rec):
        if rec.get("status") != "processing":
            raise ClaimRejected("No longer processing")
        rec["lease_until_ts"] = time.time() + ttl
        rec["updated_at"] = utc_now()
        return rec
    try:
        _write_with_owner(doc_id, token, mutate)
        return True
    except ClaimRejected:
        return False


def complete_document(doc_id: str, token: str, extracted_text: str,
                      page_count: int, truncated: bool = False) -> None:
    if len(extracted_text.strip()) < 20:
        raise ValueError("OCR produced fewer than 20 meaningful characters")
    byte_count = len(extracted_text.encode("utf-8"))
    max_bytes = int(os.getenv("AKTU_MAX_OCR_TEXT_BYTES", "500000"))
    if byte_count > max_bytes:
        raise ValueError(
            f"OCR text is {byte_count} bytes, above AKTU_MAX_OCR_TEXT_BYTES={max_bytes}. "
            "Keep local JSON and configure shared object storage for large documents; "
            "this run was NOT marked completed."
        )

    def mutate(rec):
        if rec.get("status") != "processing":
            raise ClaimRejected("Document is not in processing state")
        rec.update({
            "status": "completed", "extracted_at": utc_now(),
            "updated_at": utc_now(), "claim_token": None,
            "lease_until_ts": 0, "error": None,
            "ocr": {
                "text": extracted_text, "page_count": page_count,
                "char_count": len(extracted_text), "text_bytes": byte_count,
                "engine": "PPStructureV3", "configured_language": "hi",
                "truncated": truncated,
            },
        })
        rec.setdefault("derived", {})
        rec["derived"].setdefault("notice_board", {"status": "pending"})
        rec["derived"].setdefault("image_prompt", {"status": "pending"})
        return rec
    _write_with_owner(doc_id, token, mutate)


def fail_document(doc_id: str, token: str, error: str) -> None:
    backoff = int(os.getenv("AKTU_RETRY_SECONDS", "300"))

    def mutate(rec):
        rec.update({"status": "failed", "error": str(error)[:1000],
                    "updated_at": utc_now(), "retry_after_ts": time.time() + backoff,
                    "lease_until_ts": 0, "claim_token": None})
        return rec
    try:
        _write_with_owner(doc_id, token, mutate)
    except ClaimRejected:
        # Do not overwrite the new owner's state.
        pass


def reset_for_retry(doc_id: str) -> None:
    """Admin recovery: force-clear a stuck claim/lease/completed-without-OCR
    state so the document can be re-claimed immediately via claim_document(),
    bypassing the lease-expiry/backoff gates that exist to protect against
    *other concurrent workers* -- not against a human asking for a retry.

    Refuses to touch a document that already has real OCR text, so this can
    never discard a good extraction/summary.
    """
    def mutate(rec):
        if not isinstance(rec, dict):
            raise ClaimRejected("Document not found")
        if is_completed(rec):
            raise ClaimRejected("Document already has completed OCR text")
        rec = dict(rec)
        rec.update({
            "status": "failed", "error": "manual_retry_reset",
            "claim_token": None, "lease_until_ts": 0, "retry_after_ts": 0,
            "updated_at": utc_now(),
        })
        return rec
    _reference(doc_id).transaction(mutate)


def save_derived_output(doc_id: str, child: str, data: dict) -> None:
    """Call later from the LLM pipeline; never replace the whole document."""
    if child not in ("notice_board", "image_prompt"):
        raise ValueError("Only notice_board and image_prompt child nodes are supported")
    if not is_completed(get_document(doc_id)):
        raise ValueError("Cannot add generated output before OCR completes")
    if not isinstance(data, dict):
        raise TypeError("Derived output must be a dictionary")
    _reference(doc_id).child("derived").child(child).update(data)
