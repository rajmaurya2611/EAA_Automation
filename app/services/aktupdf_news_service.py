"""Discover -> atomic claim -> local download; cleanup only on next run."""
from __future__ import annotations

import json
import os
import threading
from pathlib import Path

from app.services import firebase_registry as registry
from app.utils.aktupdf_news_utils import (
    download_file, extract_pdf_links_from_circular_page,
    fetch_html, validate_pdf,
)

AKTU_SOURCE_URL = "https://erp.aktu.ac.in/WebPages/Public/Circular/CircularForWebsite.aspx"
PDF_DIR = Path("downloads/aktunews_pdfs")
LOCAL_MANIFEST = PDF_DIR / "_local_claims.json"
LEGACY_METADATA = PDF_DIR / "downloaded_files.json"
_MANIFEST_LOCK = threading.RLock()
_DOWNLOAD_RUN_LOCK = threading.Lock()


def _load_json(path: Path) -> dict:
    if not path.exists():
        return {}
    try:
        val = json.loads(path.read_text(encoding="utf-8"))
        return val if isinstance(val, dict) else {}
    except (ValueError, OSError):
        raise RuntimeError(f"Cannot parse local registry: {path}; do not reset it silently")


def _save_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, path)


def load_local_manifest() -> dict:
    manifest = _load_json(LOCAL_MANIFEST)
    # Compatibility with old already-downloaded files. Do not register legacy
    # files as completed just because they occur in downloaded_files.json.
    for record in _load_json(LEGACY_METADATA).values():
        if not isinstance(record, dict):
            continue
        name, url = record.get("saved_as"), record.get("url")
        if name and url and (PDF_DIR / name).is_file() and name not in manifest:
            manifest[name] = {"url": url, "document_id": registry.document_id(url),
                              "claim_token": None, "legacy": True}
    return manifest


def local_manifest_save(manifest: dict) -> None:
    _save_json(LOCAL_MANIFEST, manifest)


def remove_from_manifest(filename: str) -> None:
    """Drop a claim once its local PDF has been deleted (e.g. post-extraction cleanup)."""
    with _MANIFEST_LOCK:
        manifest = load_local_manifest()
        if filename in manifest:
            manifest.pop(filename, None)
            local_manifest_save(manifest)


def _save_claim(filename: str, record: dict) -> None:
    # Prevent two API requests on one backend from overwriting each other.
    with _MANIFEST_LOCK:
        manifest = load_local_manifest()
        manifest[filename] = record
        local_manifest_save(manifest)


def cleanup_completed_local_pdfs() -> list[str]:
    """Called at START of /download-pdfs; deletes only remote-acknowledged PDFs."""
    manifest = load_local_manifest()
    deleted = []
    changed = False
    for filename, item in list(manifest.items()):
        if Path(filename).name != filename or not filename.lower().endswith(".pdf"):
            continue
        pdf_path = PDF_DIR / filename
        if not pdf_path.is_file():
            manifest.pop(filename, None)
            changed = True
            continue
        record = registry.get_document(item["document_id"])
        if not registry.is_completed(record):
            continue
        # Remote OCR text exists: local copy is redundant.
        pdf_path.unlink()
        deleted.append(filename)
        manifest.pop(filename, None)
        changed = True
    if changed:
        local_manifest_save(manifest)
    return deleted


def _reuse_legacy_pdf(url: str, target: Path) -> bool:
    """Move a previously downloaded title-based PDF to its stable URL basename.

    This avoids downloading the same PDF again during migration. Its old OCR
    JSON is deliberately NOT trusted, since the old extractor kept one page.
    """
    if target.exists():
        return False
    for item in _load_json(LEGACY_METADATA).values():
        if not isinstance(item, dict) or not item.get("url"):
            continue
        if registry.document_url(item["url"]) != registry.document_url(url):
            continue
        old_name = item.get("saved_as")
        if not isinstance(old_name, str) or Path(old_name).name != old_name:
            continue
        old_path = PDF_DIR / old_name
        if old_path.is_file() and validate_pdf(old_path):
            os.replace(old_path, target)
            return True
    return False


def _download_top_aktu_pdfs() -> dict:
    PDF_DIR.mkdir(parents=True, exist_ok=True)
    # If Firebase is unavailable, fail closed: do NOT delete or download.
    removed = cleanup_completed_local_pdfs()
    html = fetch_html(AKTU_SOURCE_URL)
    links = extract_pdf_links_from_circular_page(html, AKTU_SOURCE_URL)
    quota = max(1, int(os.getenv("AKTU_DOWNLOAD_BATCH", "10")))
    downloaded, skipped, failed = [], [], []

    # The site lists notices newest-first. Once we've recorded the posted_on
    # date of the newest notice we've fully synced, nothing older than that
    # needs to be looked at again -- stop there instead of walking the whole
    # historical table to fill the quota with irrelevant backlog.
    high_water = registry.get_latest_known_posted_on()
    quota_hit = False
    stopped_at_boundary = False

    # Batch counts NEW eligible PDFs, not first ten rows that might all be duplicates.
    for pdf in links:
        if len(downloaded) >= quota:
            quota_hit = True
            break
        posted_on = pdf.get("posted_on")
        if high_water and posted_on and posted_on < high_water:
            stopped_at_boundary = True
            break
        doc_id, token, reason = registry.claim_document(pdf)
        if not token:
            skipped.append({"title": pdf["title"], "url": pdf["url"],
                            "reason": reason})
            continue

        filename = pdf["filename"]
        pdf_path = PDF_DIR / filename
        try:
            old_entry = load_local_manifest().get(filename)
            if (pdf_path.is_file() and old_entry
                    and registry.document_url(old_entry["url"]) != registry.document_url(pdf["url"])):
                raise ValueError("Original PDF filename is shared by two different URLs; "
                                 "refusing to overwrite local file")
            migrated = False
            if not pdf_path.exists():
                migrated = _reuse_legacy_pdf(pdf["url"], pdf_path)
            # Reuse only known same-URL PDFs or PDFs just migrated from the
            # previous long-title filename scheme.
            known_match = bool(old_entry and
                registry.document_url(old_entry["url"]) == registry.document_url(pdf["url"]))
            if pdf_path.exists() and validate_pdf(pdf_path) and (known_match or migrated):
                size = pdf_path.stat().st_size
            else:
                size = download_file(pdf["url"], pdf_path)
            registry.mark_downloaded(doc_id, token, size)
            _save_claim(filename, {"url": pdf["url"], "document_id": doc_id,
                                   "claim_token": token, "legacy": False})
            downloaded.append({"title": pdf["title"], "url": pdf["url"],
                               "saved_as": filename, "local_path": str(pdf_path),
                               "document_id": doc_id})
        except Exception as exc:
            registry.fail_document(doc_id, token, str(exc))
            failed.append({"title": pdf["title"], "url": pdf["url"],
                           "error": str(exc)})

    # Only trust this run as having fully drained everything newer than the
    # old high-water mark if it wasn't cut short by the quota -- otherwise
    # the next run must resume from the top to pick up the leftover items.
    newest_posted_on = next((p["posted_on"] for p in links if p.get("posted_on")), None)
    if not quota_hit and newest_posted_on and (not high_water or newest_posted_on > high_water):
        registry.set_latest_known_posted_on(newest_posted_on)
        high_water = newest_posted_on

    return {
        "message": f"Downloaded/recovered {len(downloaded)} PDFs; skipped {len(skipped)}; failed {len(failed)}.",
        "source_url": AKTU_SOURCE_URL,
        "total_found_on_source_page": len(links),
        "max_new_per_run": quota,
        "downloaded_files": downloaded,
        "skipped_files": skipped,
        "failed_files": failed,
        "cleaned_local_pdfs": removed,
        "latest_known_posted_on": high_water,
        "stopped_at_known_boundary": stopped_at_boundary,
    }


def download_top_aktu_pdfs() -> dict:
    # Prevent two overlapping download runs in this Python process.
    with _DOWNLOAD_RUN_LOCK:
        return _download_top_aktu_pdfs()


def retry_stuck_document(doc_id: str) -> dict:
    """Admin recovery for a notice whose OCR never completed -- e.g. the
    extraction worker crashed/was killed mid-run, it's stuck behind a dead
    lease, or it has already fallen below the normal download cycle's
    posted_on high-water mark so that cycle will never look at it again.

    Re-downloads from the record's own pdf_url (reusing a valid local copy if
    one is still on disk) and re-claims it directly via claim_document(),
    independent of the website scrape/boundary. Refreshes the local manifest
    claim_token so a subsequent extract_one_pdf_with_paddle() call succeeds
    even if a stale token from a previous failed attempt was left behind.

    No-ops if OCR has already completed for this document.
    """
    record = registry.get_document(doc_id)
    if not record:
        raise ValueError("Document not found in Firebase")
    if registry.is_completed(record):
        return {"status": "already_completed", "document_id": doc_id}

    pdf_url, filename = record.get("pdf_url"), record.get("filename")
    if not pdf_url or not filename:
        raise ValueError("Document record is missing pdf_url/filename; cannot retry")

    registry.reset_for_retry(doc_id)

    pdf = {"url": pdf_url, "filename": filename,
           "title": record.get("title"), "posted_on": record.get("posted_on")}
    claimed_id, token, reason = registry.claim_document(pdf)
    if not token:
        raise RuntimeError(f"Could not reclaim document for retry: {reason}")

    PDF_DIR.mkdir(parents=True, exist_ok=True)
    pdf_path = PDF_DIR / filename
    try:
        size = (
            pdf_path.stat().st_size if pdf_path.is_file() and validate_pdf(pdf_path)
            else download_file(pdf_url, pdf_path)
        )
        registry.mark_downloaded(claimed_id, token, size)
        _save_claim(filename, {"url": pdf_url, "document_id": claimed_id,
                               "claim_token": token, "legacy": False})
    except Exception as exc:
        registry.fail_document(claimed_id, token, str(exc))
        raise

    return {"status": "redownloaded", "document_id": claimed_id, "filename": filename}
