from app.api.v1.aktu_dashboard import router as aktu_dashboard_router
from fastapi import APIRouter, HTTPException
from app.services.aktupdf_news_service import download_top_aktu_pdfs
from app.services.paddle_extraction_service import (
    extract_all_pdfs_with_paddle,
    extract_one_pdf_with_paddle,
    paddle_extraction_status,
)

router = APIRouter()


@router.post("/download-pdfs")
def download_aktu_pdfs():
    try:
        return download_top_aktu_pdfs()
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/extract-paddle")
def extract_with_paddle():
    try:
        return extract_all_pdfs_with_paddle()
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/extract-paddle/status")
def extract_paddle_status():
    try:
        return paddle_extraction_status()
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/extract-paddle/{file_name}")
def extract_one_with_paddle(file_name: str):
    try:
        return extract_one_pdf_with_paddle(file_name)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


# Dashboard routes are mounted through your EXISTING AKTU router.
# No change in main.py / parent api_router registration is required.
router.include_router(aktu_dashboard_router)
