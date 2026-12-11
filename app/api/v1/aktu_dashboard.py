
"""AKTU Hindi Dashboard API.

Local development:
    AKTU_AUTH_ENABLED=false

Production:
    AKTU_AUTH_ENABLED=true
    AKTU_ADMIN_UIDS=<authorized Firebase user UID>

Mount this router once with the /api/v1 prefix.
"""

from __future__ import annotations

import ipaddress
import os

from fastapi import (
    APIRouter,
    Depends,
    Header,
    HTTPException,
    Query,
    Request,
)
from firebase_admin import auth, db

from app.services import firebase_registry as registry
from app.services import aktu_notice_service as notice
from app.services.aktupdf_news_service import download_top_aktu_pdfs, retry_stuck_document
from app.services.paddle_extraction_service import extract_all_pdfs_with_paddle, extract_one_pdf_with_paddle


router = APIRouter(
    prefix="/aktu/dashboard",
    tags=["AKTU Hindi Dashboard"],
)


# ---------------------------------------------------------
# AUTHENTICATION
# ---------------------------------------------------------

def _auth_enabled() -> bool:
    """Authentication is enabled by default."""

    value = os.getenv(
        "AKTU_AUTH_ENABLED",
        "true",
    ).strip().lower()

    if value in {"true", "1", "yes", "on"}:
        return True

    if value in {"false", "0", "no", "off"}:
        return False

    raise HTTPException(
        status_code=500,
        detail="Invalid AKTU_AUTH_ENABLED value. Use true or false.",
    )


def _is_loopback(request: Request) -> bool:
    """Allow unauthenticated calls only from localhost."""

    if request.client is None:
        return False

    try:
        client_ip = ipaddress.ip_address(
            request.client.host
        )

        if client_ip.is_loopback:
            return True

        if isinstance(client_ip, ipaddress.IPv6Address):
            mapped = client_ip.ipv4_mapped

            if mapped is not None and mapped.is_loopback:
                return True

        return False

    except ValueError:
        return False


def require_admin(
    request: Request,
    authorization: str | None = Header(default=None),
) -> dict:
    """
    LOCAL:
        No Firebase UID or ID token required.
        Only accepts requests originating from localhost.

    PRODUCTION:
        Firebase ID token and allowed UID required.
    """

    if not _auth_enabled():

        if not _is_loopback(request):
            raise HTTPException(
                status_code=403,
                detail=(
                    "Authentication-free mode is only "
                    "available for localhost requests."
                ),
            )

        return {
            "uid": "local-dev",
            "auth_mode": "local",
        }

    allowed_uids = {
        uid.strip()
        for uid in os.getenv(
            "AKTU_ADMIN_UIDS",
            "",
        ).split(",")
        if uid.strip()
    }

    if not allowed_uids:
        raise HTTPException(
            status_code=503,
            detail="AKTU_ADMIN_UIDS is not configured.",
        )

    if not authorization or not authorization.startswith(
        "Bearer "
    ):
        raise HTTPException(
            status_code=401,
            detail="Firebase ID token required.",
        )

    token = authorization.split(" ", 1)[1].strip()

    try:
        claims = auth.verify_id_token(
            token,
            app=registry._firebase_app(),
            check_revoked=True,
        )

    except Exception:
        raise HTTPException(
            status_code=401,
            detail="Invalid or expired Firebase ID token.",
        )

    if claims.get("uid") not in allowed_uids:
        raise HTTPException(
            status_code=403,
            detail="User not authorized.",
        )

    return claims


# ---------------------------------------------------------
# CONFIGURATION
# ---------------------------------------------------------

@router.get("/config")
def get_dashboard_config(
    _user: dict = Depends(require_admin),
):
    """Check runtime Firebase and Gemini configuration."""

    firebase_ref = db.reference(
        registry.COLLECTION,
        app=registry._firebase_app(),
    )

    sample = (
        firebase_ref
        .order_by_key()
        .limit_to_first(1)
        .get()
    )

    return {
        "firebase_node": "/" + registry.COLLECTION,
        "expected_root": getattr(
            registry,
            "REQUIRED_ROOT",
            registry.COLLECTION.split("/", 1)[0],
        ),
        "backend": registry.backend_id(),
        "has_records_at_target": bool(sample),
        "gemini_model": os.getenv(
            "GEMINI_MODEL",
            "gemini-2.5-flash",
        ),
        "auth_enabled": _auth_enabled(),
    }


# ---------------------------------------------------------
# ONE-CLICK SYNC: download -> extract -> summarize, synchronously.
# Each stage's own message explains why the pipeline stopped early
# (e.g. nothing new to download) instead of silently doing nothing.
# ---------------------------------------------------------

@router.post("/sync-latest")
def sync_latest_notices(
    _user: dict = Depends(require_admin),
):
    """
    Download any new circulars, OCR-extract them with PaddleOCR, and
    auto-summarize -- in one synchronous call.

    Stops and reports immediately if there is nothing new to download.
    """

    try:
        download_result = download_top_aktu_pdfs()
    except Exception as exc:
        raise HTTPException(
            status_code=500,
            detail=f"Download step failed: {exc}",
        ) from exc

    downloaded = download_result.get("downloaded_files") or []
    if not downloaded:
        failed = download_result.get("failed_files") or []
        message = (
            f"No new notices downloaded successfully; {len(failed)} failed."
            if failed
            else "Nothing new to download; latest notices are already synced."
        )
        return {
            "message": message,
            "download": download_result,
            "extraction": None,
            "notices": [],
        }

    try:
        extraction_result = extract_all_pdfs_with_paddle()
    except Exception as exc:
        raise HTTPException(
            status_code=500,
            detail=f"Extraction step failed: {exc}",
        ) from exc

    processed = extraction_result.get("processed_files") or []
    notices = [
        result
        for item in processed
        if item.get("status") == "success" and item.get("firebase_document_id")
        and (result := notice.get_notice(item["firebase_document_id"]))
    ]
    summarized = sum(
        1 for n in notices if (n.get(notice.SUMMARY_NODE) or {}).get("status") == "ready"
    )

    return {
        "message": (
            f"Downloaded {len(downloaded)} new notice(s); "
            f"extracted {len(processed)}; summarized {summarized}."
        ),
        "download": download_result,
        "extraction": extraction_result,
        "notices": notices,
    }


# ---------------------------------------------------------
# FETCH ALL NOTICES (PAGINATED)
# ---------------------------------------------------------

@router.get("/notices")
def get_all_notices(
    limit: int = Query(
        default=30,
        ge=1,
        le=100,
    ),
    cursor: str | None = None,
    _user: dict = Depends(require_admin),
):
    """
    Fetch notices from Firebase.

    Uses cursor-based pagination to avoid
    downloading the entire database.
    """

    try:
        return notice.list_notices(
            limit=limit,
            cursor=cursor,
        )

    except ValueError as exc:
        raise HTTPException(
            status_code=400,
            detail=str(exc),
        )


# ---------------------------------------------------------
# FETCH SINGLE NOTICE
# ---------------------------------------------------------

@router.get("/notices/{document_id}")
def get_single_notice(
    document_id: str,
    include_raw: bool = False,
    _user: dict = Depends(require_admin),
):
    """
    Fetch an individual notice.

    include_raw=true also returns original OCR text.
    """

    try:
        result = notice.get_notice(
            document_id,
            include_raw=include_raw,
        )

    except ValueError as exc:
        raise HTTPException(
            status_code=400,
            detail=str(exc),
        )

    if not result:
        raise HTTPException(
            status_code=404,
            detail="Document not found.",
        )

    return result


# ---------------------------------------------------------
# DELETE A SINGLE NOTICE
# ---------------------------------------------------------

@router.delete("/notices/{document_id}")
def delete_single_notice(
    document_id: str,
    _user: dict = Depends(require_admin),
):
    """Permanently remove a notice -- OCR text, summary, everything -- from Firebase."""
    try:
        deleted = notice.delete_notice(document_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    if not deleted:
        raise HTTPException(status_code=404, detail="Document not found.")

    return {"id": document_id, "deleted": True}


# ---------------------------------------------------------
# RETRY A STUCK DOCUMENT: re-download + re-extract + auto-summarize for one
# notice whose OCR never completed (crashed extraction, a dead lease, or it
# has already fallen below the download cycle's posted_on boundary so the
# normal sync will never revisit it).
# ---------------------------------------------------------

@router.post("/notices/{document_id}/retry")
def retry_notice_extraction(
    document_id: str,
    _user: dict = Depends(require_admin),
):
    """
    Recover a notice stuck without completed OCR text.

    Re-downloads the PDF from its stored URL (reusing a local copy if still
    present and valid), force-claims it directly -- bypassing the lease and
    posted_on-boundary gates meant for normal concurrent workers, not for a
    manual retry -- and re-runs OCR extraction + auto-summarize.

    No-ops if OCR has already completed for this document.
    """
    try:
        redownload = retry_stuck_document(document_id)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Retry re-download failed: {exc}")

    if redownload["status"] == "already_completed":
        return {
            "message": "Document already has completed OCR text; nothing to retry.",
            "notice": notice.get_notice(document_id),
        }

    extraction_result = extract_one_pdf_with_paddle(redownload["filename"])
    return {
        "message": extraction_result.get("message"),
        "extraction": extraction_result,
        "notice": notice.get_notice(document_id),
    }


# ---------------------------------------------------------
# SUMMARIZE SINGLE DOCUMENT
# ---------------------------------------------------------

@router.post("/summarize/{document_id}")
def summarize_single_document(
    document_id: str,
    force: bool = False,
    _user: dict = Depends(require_admin),
):
    """
    Generate an English summary of the notice using Gemini.

    Reads OCR from Firebase and writes result under:
    derived/ai_summary

    force=true requests regeneration.
    """

    try:
        return notice.summarize_one(
            document_id,
            force=force,
        )

    except notice.NoOCR as exc:
        raise HTTPException(
            status_code=409,
            detail=str(exc),
        )

    except notice.Busy as exc:
        raise HTTPException(
            status_code=409,
            detail=str(exc),
        )

    except ValueError as exc:
        raise HTTPException(
            status_code=400,
            detail=str(exc),
        )


# ---------------------------------------------------------
# RE-SUMMARIZE WITH AN EXPLICIT PROVIDER (always replaces any existing
# summary, including one generated by the other provider).
# ---------------------------------------------------------

def _summarize_with_provider(document_id: str, provider: str) -> dict:
    """force=True always tries to regenerate, but a failed attempt (429,
    timeout, bad JSON, etc.) never overwrites an existing good summary --
    summarize_one() already restores it untouched. This only needs to turn
    that failure into a clean HTTP error instead of an unhandled 500.
    """
    try:
        return notice.summarize_one(document_id, force=True, provider=provider)
    except notice.NoOCR as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except notice.Busy as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc))
    except Exception as exc:
        raise HTTPException(
            status_code=502,
            detail=f"{provider} summarization failed; previous summary (if any) was kept: {exc}",
        )


@router.post("/summarize/{document_id}/gemini")
def summarize_with_gemini(
    document_id: str,
    _user: dict = Depends(require_admin),
):
    """Regenerate this notice's summary with Gemini, replacing any existing one."""
    return _summarize_with_provider(document_id, notice.PROVIDER_GEMINI)


@router.post("/summarize/{document_id}/openai")
def summarize_with_openai(
    document_id: str,
    _user: dict = Depends(require_admin),
):
    """Regenerate this notice's summary with the OpenAI-compatible endpoint, replacing any existing one."""
    return _summarize_with_provider(document_id, notice.PROVIDER_OPENAI)


# ---------------------------------------------------------
# SUMMARIZE ALL FAILED NOTICES (sequential, backend-managed -- never fires
# concurrent calls at the OpenAI-compatible endpoint, which the dashboard
# can't rely on to handle parallel load).
# ---------------------------------------------------------

def _summarize_all_failed_with_provider(provider: str) -> dict:
    try:
        return notice.summarize_all_failed(provider=provider)
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc))


@router.post("/summarize-failed/gemini")
def summarize_all_failed_gemini(
    _user: dict = Depends(require_admin),
):
    """Retry every notice whose summary last failed, one at a time, with Gemini."""
    return _summarize_all_failed_with_provider(notice.PROVIDER_GEMINI)


@router.post("/summarize-failed/openai")
def summarize_all_failed_openai(
    _user: dict = Depends(require_admin),
):
    """Retry every notice whose summary last failed, one at a time, with the OpenAI-compatible endpoint."""
    return _summarize_all_failed_with_provider(notice.PROVIDER_OPENAI)


# ---------------------------------------------------------
# SUMMARIZE MULTIPLE DOCUMENTS
# ---------------------------------------------------------

@router.post("/summarize-batch")
def summarize_multiple_documents(
    limit: int = Query(
        default=2,
        ge=1,
        le=3,
    ),
    cursor: str | None = None,
    _user: dict = Depends(require_admin),
):
    """
    Generate English summaries for multiple documents.

    No PDF filename required.

    Processes up to 3 documents per request.

    Already summarized documents are skipped.
    """

    return notice.summarize_batch(
        limit=limit,
        cursor=cursor,
    )
