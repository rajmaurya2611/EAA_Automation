"""Extract AKTU PDF text with PaddleOCR, retaining existing Firebase behaviour.

Workflow:
1. Validate the local PDF and the active Firebase claim.
2. Lazily initialise one PPStructureV3 pipeline per Python process.
3. Extract *every* PDF page, including OCR lines and structured tables.
4. Write a consolidated JSON locally, then acknowledge the text in Firebase.
5. Delete the local PDF/JSON immediately, since Firebase now holds the text.
6. Summarize the doc with Gemini inline (AKTU_AUTO_SUMMARIZE), so a doc that
   finishes extraction already has its derived/ai_summary ready.

No changes to the four existing FastAPI route paths are required.
"""
from __future__ import annotations

import json
import logging
import os
import re
import shutil
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from bs4 import BeautifulSoup
from dotenv import load_dotenv
# Importing paddleocr first matters: paddleocr/paddlex's own internal import
# of paddle (needed to even check paddle.device.*) sets up its native DLLs in
# a way that doesn't collide with paddlex's later modelscope->torch import.
# A bare top-level `import paddle` done *before* this line loads paddle's
# native libraries in a different order and corrupts that later DLL
# resolution, making torch fail with "WinError 127 ... shm.dll" even though
# this app never touches torch directly.
from paddleocr import PPStructureV3
import paddle

from app.services import aktu_notice_service as notice
from app.services import firebase_registry as registry
from app.services.aktupdf_news_service import (
    PDF_DIR, load_local_manifest, remove_from_manifest,
)

load_dotenv()

LOGGER = logging.getLogger("uvicorn.error")
JSON_DIR = Path("downloads/aktu_json")
INDEX_FILE = JSON_DIR / "paddle_extraction_index.json"
RAW_DIR = JSON_DIR / "raw_pages"

_PIPELINE: PPStructureV3 | None = None
_PIPELINE_LOCK = threading.RLock()
_INDEX_LOCK = threading.RLock()


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _ensure_dirs() -> None:
    PDF_DIR.mkdir(parents=True, exist_ok=True)
    JSON_DIR.mkdir(parents=True, exist_ok=True)
    RAW_DIR.mkdir(parents=True, exist_ok=True)


def _load_index() -> dict[str, Any]:
    if not INDEX_FILE.exists():
        return {}
    content = json.loads(INDEX_FILE.read_text(encoding="utf-8"))
    if not isinstance(content, dict):
        raise ValueError("Paddle extraction index must be a JSON object")
    return content


def _write_json_atomically(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(
        json.dumps(payload, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )
    os.replace(tmp, path)


def _record_index(filename: str, **fields: Any) -> None:
    with _INDEX_LOCK:
        index = _load_index()
        current = index.get(filename, {})
        if not isinstance(current, dict):
            current = {}
        current.update({"source_file": filename, "updated_at": _now(), **fields})
        index[filename] = current
        _write_json_atomically(INDEX_FILE, index)


def _env_bool(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None or not value.strip():
        return default
    return value.strip().lower() in {"true", "1", "yes", "on"}


def _best_available_device() -> str:
    """Pick the best backend this exact PaddlePaddle install can actually run,
    without touching the hardware (safe to call even with no GPU/NPU present).

    gpu > npu > cpu. A GPU/NPU only counts if this wheel was compiled with
    that backend AND the device is actually visible -- a GPU requires the
    separate `paddlepaddle-gpu` package, so the common `paddlepaddle` (CPU
    wheel) install always falls through to cpu here, correctly.
    """
    try:
        if paddle.device.is_compiled_with_cuda() and paddle.device.cuda.device_count() > 0:
            return "gpu"
    except Exception:
        pass
    try:
        if "npu" in paddle.device.get_all_custom_device_type():
            return "npu"
    except Exception:
        pass
    return "cpu"


def _resolve_device() -> str:
    """Resolve AKTU_OCR_DEVICE ("auto"/"cpu"/"gpu"/"gpu:0"/"npu") to a backend
    this install can actually use, instead of handing an unusable value
    straight to PPStructureV3 and crashing mid-run.

    Missing CUDA/NPU runtime can fail at the native level rather than raising
    a clean Python exception, so this must rule it out *before* construction
    using paddle's own safe introspection calls, not a try/except around
    PPStructureV3(...) itself.
    """
    requested = (os.getenv("AKTU_OCR_DEVICE", "cpu") or "cpu").strip().lower()
    if requested in ("", "auto"):
        resolved = _best_available_device()
        LOGGER.info("[AKTU OCR] AKTU_OCR_DEVICE=auto -> using %s", resolved)
        return resolved

    backend = requested.split(":", 1)[0]
    if backend == "cpu":
        return requested

    if backend == "gpu":
        usable = False
        try:
            usable = paddle.device.is_compiled_with_cuda() and paddle.device.cuda.device_count() > 0
        except Exception:
            usable = False
        if usable:
            return requested
        fallback = _best_available_device()
        LOGGER.warning(
            "[AKTU OCR] AKTU_OCR_DEVICE=%s requested but no usable GPU was found "
            "(requires the paddlepaddle-gpu package plus a visible CUDA device). "
            "Falling back to %s instead of crashing.", requested, fallback,
        )
        return fallback

    if backend == "npu":
        usable = False
        try:
            usable = "npu" in paddle.device.get_all_custom_device_type()
        except Exception:
            usable = False
        if usable:
            return requested
        fallback = _best_available_device()
        LOGGER.warning(
            "[AKTU OCR] AKTU_OCR_DEVICE=%s requested but no NPU backend is "
            "available on this install. Falling back to %s instead of crashing.",
            requested, fallback,
        )
        return fallback

    # Unrecognised backend (xpu/mlu/ipu/typo/etc.) -- not ours to validate,
    # pass it through as-is rather than guessing.
    return requested


def _build_pipeline(device: str) -> PPStructureV3:
    options = {
        "lang": os.getenv("AKTU_OCR_LANGUAGE", "hi"),
        "ocr_version": "PP-OCRv3",
        "use_doc_orientation_classify": False,
        "use_doc_unwarping": False,
        "use_textline_orientation": False,
        "use_seal_recognition": _env_bool("AKTU_OCR_SEAL_RECOGNITION", False),
        "use_formula_recognition": _env_bool("AKTU_OCR_FORMULA_RECOGNITION", False),
        "use_chart_recognition": _env_bool("AKTU_OCR_CHART_RECOGNITION", False),
        # Preserve exam timetables in AKTU circulars.
        "use_table_recognition": _env_bool("AKTU_OCR_TABLE_RECOGNITION", True),
        "device": device,
        "enable_hpi": False,
    }
    if device.split(":", 1)[0] == "cpu":
        options["cpu_threads"] = max(1, int(os.getenv("AKTU_OCR_CPU_THREADS", "2")))
        # On Windows, the Paddle CPU predictor can fail inside oneDNN/MKLDNN
        # with an unhelpful RuntimeError during text detection. Disable the
        # accelerated kernels by default. Explicitly pass to PPStructureV3
        # (not only an env flag). GPU/NPU backends don't take this option.
        options["enable_mkldnn"] = _env_bool("AKTU_OCR_ENABLE_MKLDNN", False)
    LOGGER.info("[AKTU OCR] Initialising PPStructureV3 with %s", options)
    return PPStructureV3(**options)


def _get_pipeline() -> PPStructureV3:
    """Initialise lazily, once, with nonessential heavy models disabled."""
    global _PIPELINE
    with _PIPELINE_LOCK:
        if _PIPELINE is None:
            started = time.perf_counter()
            device = _resolve_device()
            try:
                _PIPELINE = _build_pipeline(device)
            except Exception:
                if device.split(":", 1)[0] == "cpu":
                    LOGGER.exception("[AKTU OCR] Paddle model initialisation FAILED")
                    raise
                LOGGER.exception(
                    "[AKTU OCR] Paddle initialisation on device=%s failed; "
                    "retrying on cpu instead of crashing", device,
                )
                device = "cpu"
                try:
                    _PIPELINE = _build_pipeline(device)
                except Exception:
                    LOGGER.exception("[AKTU OCR] Paddle model initialisation FAILED (cpu fallback)")
                    raise
            LOGGER.info(
                "[AKTU OCR] Paddle ready in %.1fs (device=%s)",
                time.perf_counter() - started, device,
            )
        return _PIPELINE


def _clean_text(value: Any) -> str:
    result = str(value or "").replace("\u200c", " ").replace("\u200d", " ")
    result = result.replace("\xa0", " ")
    return re.sub(r"[ \t]+", " ", result).strip()


def _table_html_to_text(html: str) -> str:
    """Make recognised HTML tables readable to Gemini and future consumers."""
    soup = BeautifulSoup(html, "html.parser")
    rows: list[str] = []
    for tr in soup.find_all("tr"):
        cells = tr.find_all(["th", "td"], recursive=False)
        values = [
            _clean_text(td.get_text(" ", strip=True)).replace("|", "/")
            for td in cells
        ]
        if values:
            rows.append(" | ".join(values))
    return "\n".join(rows) if rows else _clean_text(soup.get_text(" ", strip=True))


def _normalise_page(raw: dict, page_number: int) -> dict:
    data = raw.get("res", raw)
    if not isinstance(data, dict):
        raise ValueError("Unexpected PPStructureV3 JSON page shape")
    ocr = data.get("overall_ocr_res") or {}
    lines = [_clean_text(x) for x in (ocr.get("rec_texts") or [])]
    lines = [line for line in lines if line]

    tables: list[str] = []
    for table in (data.get("table_res_list") or []):
        html = (table or {}).get("pred_html") or ""
        if html:
            tables.append(_table_html_to_text(html))
    if not tables:
        for block in (data.get("parsing_res_list") or []):
            if (block.get("block_label") or "").lower() == "table":
                html = block.get("block_content") or ""
                if html:
                    tables.append(_table_html_to_text(html))

    sections = ["\n".join(lines)]
    if tables:
        sections.append("STRUCTURED TABLES\n" + "\n\n".join(tables))
    return {
        "page_number": page_number,
        "page_index": data.get("page_index"),
        "text": "\n\n".join(section for section in sections if section).strip(),
        "tables": tables,
        "ocr_line_count": len(lines),
    }


def _cleanup_local_artifacts(file_name: str, pdf_path: Path, output_path: Path) -> None:
    """Delete the local PDF/JSON once Firebase holds the acknowledged OCR text.

    Firebase is the source of truth once complete_document() succeeds, so the
    local PDF, combined JSON, and raw per-page dumps are redundant and would
    otherwise pile up across every run on both backends.
    """
    page_dir = RAW_DIR / pdf_path.stem
    for target in (pdf_path, output_path):
        try:
            if target.is_file():
                target.unlink()
        except OSError:
            LOGGER.warning("[AKTU OCR] Could not delete local file %s", target)
    if page_dir.is_dir():
        try:
            shutil.rmtree(page_dir)
        except OSError:
            LOGGER.warning("[AKTU OCR] Could not delete raw page dir %s", page_dir)
    try:
        remove_from_manifest(file_name)
    except OSError:
        LOGGER.warning("[AKTU OCR] Could not update local manifest for %s", file_name)


def _auto_summarize(doc_id: str, file_name: str) -> str:
    """Summarize right after OCR so a doc is never left with an empty ai_summary.

    Never let a Gemini failure revert or fail the extraction: OCR text is
    already durably saved in Firebase by the time this runs. /summarize/{id}
    and /summarize-batch remain available to retry/force-regenerate.
    """
    if not _env_bool("AKTU_AUTO_SUMMARIZE", True):
        return "disabled"
    try:
        result = notice.summarize_one(doc_id)
        status = result.get("status", "unknown")
        LOGGER.info("[AKTU OCR] Auto-summary %s for %s: %s", status, file_name, doc_id)
        return status
    except Exception:
        LOGGER.exception("[AKTU OCR] Auto-summary FAILED for %s", file_name)
        return "failed"


def _heartbeat_loop(doc_id: str, token: str, stop: threading.Event) -> None:
    while not stop.wait(60):
        try:
            if not registry.heartbeat(doc_id, token):
                LOGGER.warning("[AKTU OCR] Firebase claim lost for %s", doc_id)
                return
        except Exception:
            LOGGER.warning("[AKTU OCR] Heartbeat failed for %s; will retry", doc_id)


def extract_one_pdf_with_paddle(file_name: str) -> dict:
    _ensure_dirs()
    if Path(file_name).name != file_name or not file_name.lower().endswith(".pdf"):
        return {"message": "Invalid PDF filename", "processed_file": None}

    pdf_path = PDF_DIR / file_name
    if not pdf_path.is_file():
        return {"message": f"PDF not found: {file_name}", "processed_file": None}

    item = load_local_manifest().get(file_name)
    if not item or not item.get("claim_token"):
        return {
            "message": "No active Firebase claim for this PDF. Run /download-pdfs first.",
            "processed_file": {"source_file": file_name, "status": "skipped"},
        }

    doc_id, token = item["document_id"], item["claim_token"]
    if registry.is_completed(registry.get_document(doc_id)):
        return {
            "message": "Already extracted in Firebase; cleanup on next download run.",
            "processed_file": {"source_file": file_name, "status": "skipped"},
        }

    try:
        registry.start_extraction(doc_id, token)
    except registry.ClaimRejected as exc:
        return {
            "message": str(exc),
            "processed_file": {"source_file": file_name, "status": "skipped"},
        }

    output_path = JSON_DIR / f"{pdf_path.stem}.json"
    _record_index(
        file_name,
        status="processing",
        source_path=str(pdf_path),
        json_path=str(output_path),
        document_id=doc_id,
        error=None,
    )
    stop = threading.Event()
    worker = threading.Thread(
        target=_heartbeat_loop,
        args=(doc_id, token, stop),
        daemon=True,
    )
    worker.start()
    started = time.perf_counter()
    LOGGER.info("[AKTU OCR] START %s (%d bytes)", file_name, pdf_path.stat().st_size)

    max_extract_chars = int(os.getenv("AKTU_OCR_MAX_EXTRACT_CHARS", "50000"))
    try:
        pages = []
        extracted_chars = 0
        stopped_early = False
        # PPStructureV3 instance isn't guaranteed to be thread-safe.
        # Serialize inference within this Python process.
        with _PIPELINE_LOCK:
            pipeline = _get_pipeline()
            LOGGER.info("[AKTU OCR] Running inference: %s", file_name)
            for page_no, page_result in enumerate(
                pipeline.predict(str(pdf_path)), start=1
            ):
                raw = page_result.json
                page = _normalise_page(raw, page_no)
                pages.append(page)
                extracted_chars += len(page["text"])
                LOGGER.info(
                    "[AKTU OCR] Page %d: %d OCR lines, %d tables (%d chars so far)",
                    page_no, page["ocr_line_count"], len(page["tables"]), extracted_chars,
                )
                page_dir = RAW_DIR / pdf_path.stem
                page_dir.mkdir(parents=True, exist_ok=True)
                page_result.save_to_json(save_path=str(page_dir))
                if max_extract_chars > 0 and extracted_chars >= max_extract_chars:
                    stopped_early = True
                    LOGGER.info(
                        "[AKTU OCR] Stopping after page %d: reached "
                        "AKTU_OCR_MAX_EXTRACT_CHARS=%d (document may have more "
                        "pages; this is already enough text for a summary)",
                        page_no, max_extract_chars,
                    )
                    break

        if not pages:
            raise ValueError("PaddleOCR returned no pages")

        text = "\n\n".join(
            f"--- PAGE {page['page_number']} ---\n{page['text']}"
            for page in pages if page["text"]
        ).strip()
        if len(text) < 20:
            raise ValueError("No meaningful OCR text detected")

        payload = {
            "source_file": file_name,
            "pdf_url": item["url"],
            "page_count": len(pages),
            "truncated": stopped_early,
            "summary_ready_text": text,
            "summary_ready_text_chars": len(text),
            "pages": pages,
            "post_processed_at": _now(),
        }
        _write_json_atomically(output_path, payload)
        LOGGER.info("[AKTU OCR] Local JSON written: %s", output_path)

        # No completed status unless Firebase actually acknowledged the text.
        registry.complete_document(doc_id, token, text, len(pages), truncated=stopped_early)
        LOGGER.info("[AKTU OCR] Firebase acknowledged %s", doc_id)

        _cleanup_local_artifacts(file_name, pdf_path, output_path)
        LOGGER.info("[AKTU OCR] Local PDF/JSON removed for %s (data now lives in Firebase)", file_name)

        summary_status = _auto_summarize(doc_id, file_name)

        record = {
            "source_file": file_name,
            "source_path": None,
            "json_path": None,
            "status": "success",
            "error": None,
            "extracted_text_chars": len(text),
            "page_count": len(pages),
            "truncated": stopped_early,
            "firebase_document_id": doc_id,
            "local_files_removed": True,
            "cleaned_up_at": _now(),
            "summary_status": summary_status,
        }
        _record_index(file_name, **record)
        LOGGER.info(
            "[AKTU OCR] SUCCESS %s: %d pages, %d chars (%.1fs)",
            file_name, len(pages), len(text), time.perf_counter() - started,
        )
        return {"message": f"Extracted and synced: {file_name}", "processed_file": record}

    except Exception as exc:
        LOGGER.exception("[AKTU OCR] FAILED %s", file_name)
        try:
            registry.fail_document(doc_id, token, str(exc))
        except Exception:
            LOGGER.exception("[AKTU OCR] Could not mark Firebase failure for %s", doc_id)
        record = {
            "source_file": file_name,
            "status": "failed",
            "error": str(exc),
            "firebase_document_id": doc_id,
        }
        _record_index(file_name, **record)
        return {"message": f"Extraction failed: {file_name}", "processed_file": record}

    finally:
        stop.set()
        worker.join(timeout=5)


def extract_all_pdfs_with_paddle() -> dict:
    _ensure_dirs()
    started = time.perf_counter()
    processed: list[dict] = []
    skipped: list[dict] = []
    pdfs = sorted(p for p in PDF_DIR.glob("*.pdf") if p.is_file())
    LOGGER.info("[AKTU OCR] Batch started: %d local PDFs", len(pdfs))

    for pdf in pdfs:
        result = extract_one_pdf_with_paddle(pdf.name)
        record = result.get("processed_file")
        if record and record.get("status") in ("success", "failed"):
            processed.append(record)
        else:
            skipped.append({"source_file": pdf.name, "reason": result.get("message", "skipped")})

    LOGGER.info(
        "[AKTU OCR] Batch finished in %.1fs: %d processed, %d skipped",
        time.perf_counter() - started, len(processed), len(skipped),
    )
    return {
        "message": f"Processed {len(processed)} PDFs; skipped {len(skipped)}.",
        "processed_files": processed,
        "skipped_files": skipped,
        "total_found": len(pdfs),
    }


def paddle_extraction_status() -> dict:
    _ensure_dirs()
    return _load_index()
