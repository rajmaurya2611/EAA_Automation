"""Scraper and verified, atomic PDF downloader for AKTU circulars."""
from __future__ import annotations

import os
import re
import tempfile
from pathlib import Path
from urllib.parse import urljoin, urlsplit

import requests
from bs4 import BeautifulSoup

AKTU_HOST_SUFFIX = ".aktu.ac.in"
HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; AKTU-Circular-Indexer/1.0)"}
MAX_PDF_BYTES = int(os.getenv("AKTU_MAX_PDF_BYTES", str(40 * 1024 * 1024)))


def _trusted(url: str) -> bool:
    p = urlsplit(url)
    host = (p.hostname or "").lower()
    return p.scheme.lower() in ("https", "http") and (
        host == "aktu.ac.in" or host.endswith(AKTU_HOST_SUFFIX)
    )


def fetch_html(url: str) -> str:
    if not _trusted(url):
        raise ValueError(f"Untrusted AKTU HTML URL: {url}")
    response = requests.get(url, headers=HEADERS, timeout=(15, 45))
    response.raise_for_status()
    if not _trusted(response.url):
        raise ValueError("AKTU HTML redirected outside trusted domains")
    return response.text


def sanitize_filename(name: str) -> str:
    name = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", name)
    return re.sub(r"\s+", " ", name).strip()[:180] or "document"


def extract_pdf_links_from_circular_page(html: str, base_url: str) -> list[dict]:
    soup = BeautifulSoup(html, "html.parser")
    seen = set()
    results = []
    table = soup.select_one("table#grdStudent")
    rows = table.find_all("tr") if table else soup.find_all("tr")
    for row in rows:
        cells = row.find_all("td", recursive=False)
        if not cells:
            continue
        for anchor in row.select("a[href]"):
            full_url = urljoin(base_url, anchor["href"].strip())
            p = urlsplit(full_url)
            if not _trusted(full_url) or not p.path.lower().endswith(".pdf"):
                continue
            if full_url in seen:
                continue
            title = anchor.get_text(" ", strip=True)
            if not title:
                continue
            seen.add(full_url)
            # AKTU grid layout: image | circular title | posted date.
            posted_on = None
            if len(cells) >= 3:
                candidate = cells[-1].get_text(" ", strip=True)
                if re.fullmatch(r"\d{2}-\d{2}-\d{4}", candidate):
                    from datetime import datetime
                    try:
                        posted_on = datetime.strptime(candidate, "%d-%m-%Y").date().isoformat()
                    except ValueError:
                        pass
            results.append({
                "title": title, "url": full_url,
                "filename": Path(p.path).name, "posted_on": posted_on,
            })
    # Fallback for pages with direct PDF anchors but different markup.
    if not results:
        for anchor in soup.select("a[href]"):
            full_url = urljoin(base_url, anchor["href"].strip())
            p = urlsplit(full_url)
            if not _trusted(full_url) or not p.path.lower().endswith(".pdf") or full_url in seen:
                continue
            seen.add(full_url)
            results.append({
                "title": anchor.get_text(" ", strip=True) or Path(p.path).name,
                "url": full_url, "filename": Path(p.path).name,
                "posted_on": None,
            })
    return results


def validate_pdf(path: Path) -> bool:
    try:
        with path.open("rb") as f:
            return b"%PDF-" in f.read(1024)
    except OSError:
        return False


def download_file(url: str, output_path: Path) -> int:
    if not _trusted(url):
        raise ValueError(f"Untrusted PDF URL: {url}")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temp_name = None
    try:
        with requests.get(url, headers=HEADERS, stream=True,
                          timeout=(15, 90)) as response:
            response.raise_for_status()
            if not _trusted(response.url):
                raise ValueError("PDF redirected outside trusted AKTU domains")
            # NamedTemporaryFile next to destination makes os.replace atomic.
            with tempfile.NamedTemporaryFile(
                mode="wb", dir=output_path.parent,
                prefix=".aktu-", suffix=".part", delete=False
            ) as temp:
                temp_name = temp.name
                size = 0
                for chunk in response.iter_content(chunk_size=64 * 1024):
                    if chunk:
                        size += len(chunk)
                        if size > MAX_PDF_BYTES:
                            raise ValueError("PDF exceeds AKTU_MAX_PDF_BYTES")
                        temp.write(chunk)
        if not validate_pdf(Path(temp_name)):
            raise ValueError(f"Download is not a valid PDF: {url}")
        os.replace(temp_name, output_path)
        temp_name = None
        return size
    finally:
        if temp_name:
            Path(temp_name).unlink(missing_ok=True)
