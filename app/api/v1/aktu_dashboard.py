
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
