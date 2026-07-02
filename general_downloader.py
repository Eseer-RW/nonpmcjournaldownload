"""
general_downloader.py — download all 2025 English OA full-text papers.

Three phases (each independently resumable):

  Phase 1  manifest  — cursor-paginate local Solr for English OA 2025 articles;
                        save work_id + doi + venue to manifest.jsonl.

  Phase 2  enrich    — batch-query the OpenAlex API (50 IDs/request) to get
                        open_access.oa_url for each work; write urls.jsonl
                        (only rows that have a usable URL).

  Phase 3  download  — parallel download from oa_url; files organised into
                        per-venue sub-directories.

Skips Frontiers (10.3389/) and PLOS (10.1371/) — those have dedicated scripts.

Usage:
    python3 general_downloader.py --email you@example.com
    python3 general_downloader.py --email you@example.com --limit 500
    python3 general_downloader.py --email you@example.com --workers 6
    python3 general_downloader.py --manifest-only
    python3 general_downloader.py --enrich-only  --email you@example.com
    python3 general_downloader.py --download-only
    python3 general_downloader.py --venue-filter "Nature Communications"
    python3 general_downloader.py --out-dir /data/general
"""

import argparse
import json
import pathlib
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

# ── constants ─────────────────────────────────────────────────────────────
SOLR_URL       = "http://galaxy:8983/solr/openalexWorks/select"
OA_API_URL     = "https://api.openalex.org/works"
PAGE_SIZE      = 1000
OA_BATCH_SIZE  = 50        # OpenAlex supports up to 50 IDs per filter
OA_DELAY       = 6.0       # 35 parallel jobs × (1/6s) ≈ 6 req/sec — within polite pool
DOWNLOAD_DELAY = 0.5
RETRY_MAX      = 3
RETRY_BACKOFF  = 3.0

DEFAULT_OUT_DIR  = pathlib.Path("/home/rwang/journal_downloads/general")
DEFAULT_EMAIL    = "rwang@university.edu"   # override with --email

SKIP_DOI_PREFIXES = ("10.3389/", "10.1371/")   # Frontiers, PLOS

DL_HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; academic-downloader/1.0; "
                  "research use only)"
}


# ── helpers ───────────────────────────────────────────────────────────────

def _slug(text: str) -> str:
    """Turn a journal name into a safe directory name."""
    s = re.sub(r"[^\w\s-]", "", text.lower())
    s = re.sub(r"[\s_-]+", "_", s).strip("_")
    return s[:80] or "unknown"


def _ext_from_url(url: str) -> str:
    """Guess file extension from URL or default to .bin."""
    url_lower = url.lower().split("?")[0]
    if url_lower.endswith(".pdf"):
        return ".pdf"
    if url_lower.endswith(".xml"):
        return ".xml"
    if url_lower.endswith(".html") or url_lower.endswith(".htm"):
        return ".html"
    return ".pdf"   # most OA URLs are PDFs


def _ext_from_response(resp: requests.Response) -> str:
    ct = resp.headers.get("Content-Type", "")
    if "pdf" in ct:
        return ".pdf"
    if "xml" in ct:
        return ".xml"
    if "html" in ct:
        return ".html"
    return ".pdf"


def doi_to_stem(doi: str) -> str:
    """10.1038/s41586-025-12345-6 → 10_1038_s41586-025-12345-6"""
    return doi.replace("/", "_").replace(".", "_")


# ── Phase 1: fetch manifest from local Solr ───────────────────────────────

def fetch_manifest(out_dir: pathlib.Path, year: int = 2025,
                   venue_filter: str = "", limit: int = 0) -> pathlib.Path:
    """
    Query local Solr for all English OA articles in `year`, skipping
    Frontiers and PLOS. Saves manifest.jsonl; resumable.
    """
    manifest_path = out_dir / str(year) / "manifest.jsonl"
    manifest_path.parent.mkdir(parents=True, exist_ok=True)

    if manifest_path.exists():
        count = sum(1 for _ in manifest_path.open())
        print(f"Manifest exists: {manifest_path} ({count:,} entries). "
              "Delete to re-fetch.")
        return manifest_path

    fq = [
        "is_oa:true",
        "language:en",
        f"publication_year:{year}",
        "type:article",
        "-doi:10.3389\\/*",
        "-doi:10.1371\\/*",
    ]
    if venue_filter:
        safe = venue_filter.replace('"', '\\"')
        fq.append(f'venue_name:"{safe}"')

    base_params = {
        "q":          "*:*",
        "fq":         fq,
        "fl":         "id,doi,title,venue_id,venue_name,publication_year",
        "rows":       str(PAGE_SIZE),
        "sort":       "id asc",
        "cursorMark": "*",
        "wt":         "json",
        "facet":      "false",
    }

    cursor    = "*"
    total     = None
    collected = 0
    page      = 0
    label = f'"{venue_filter}"' if venue_filter else "all English OA journals"
    print(f"Phase 1: building manifest for {year} ({label})…")

    with manifest_path.open("w") as fh:
        while True:
            params = dict(base_params)
            params["cursorMark"] = cursor

            try:
                resp = requests.get(SOLR_URL, params=params, timeout=60)
                resp.raise_for_status()
                data = resp.json()
            except Exception as e:
                print(f"\n  Solr error on page {page}: {e}. Retrying in 5s…")
                time.sleep(5)
                continue

            docs = data["response"]["docs"]
            if total is None:
                total = data["response"]["numFound"]
                print(f"  Total: {total:,} papers")

            if not docs:
                break

            for doc in docs:
                doi = doc.get("doi")
                if not doi:
                    continue
                # Extra safety: skip Frontiers/PLOS if they slip through
                if doi.startswith(SKIP_DOI_PREFIXES):
                    continue
                title = doc.get("title", "")
                if isinstance(title, list):
                    title = title[0] if title else ""
                venue = doc.get("venue_name", "")
                if isinstance(venue, list):
                    venue = venue[0] if venue else ""
                venue_id = doc.get("venue_id", "")
                if isinstance(venue_id, list):
                    venue_id = venue_id[0] if venue_id else ""

                fh.write(json.dumps({
                    "work_id":    doc.get("id", ""),
                    "doi":        doi,
                    "title":      title,
                    "venue_id":   venue_id,
                    "venue_name": venue,
                    "year":       doc.get("publication_year"),
                }) + "\n")
                collected += 1
                if limit and collected >= limit:
                    break

            page += 1
            next_cursor = data.get("nextCursorMark", cursor)
            print(f"  Page {page:>5}: {collected:>9,} / {total:,}",
                  end="\r", flush=True)

            if next_cursor == cursor or (limit and collected >= limit):
                break
            cursor = next_cursor

    print(f"\n  Done. {collected:,} entries → {manifest_path}")
    return manifest_path


# ── Phase 2: enrich with OA URLs via OpenAlex API ─────────────────────────

def enrich_oa_urls(manifest_path: pathlib.Path, email: str,
                   limit: int = 0) -> pathlib.Path:
    """
    Batch-query OpenAlex API (50 work IDs/request) to get open_access.oa_url.
    Writes urls.jsonl (only rows with a usable URL). Resumable.
    """
    urls_path = manifest_path.parent / "urls.jsonl"

    # Load already-enriched DOIs for resumability
    done_dois: set[str] = set()
    if urls_path.exists():
        with urls_path.open() as fh:
            for line in fh:
                try:
                    done_dois.add(json.loads(line)["doi"])
                except Exception:
                    pass
        print(f"Enrich: {len(done_dois):,} DOIs already in urls.jsonl. Resuming…")

    # Load manifest
    rows = []
    with manifest_path.open() as fh:
        for line in fh:
            try:
                row = json.loads(line)
            except Exception:
                continue
            if row.get("doi") in done_dois:
                continue
            rows.append(row)
            if limit and len(rows) + len(done_dois) >= limit:
                break

    if not rows:
        print("Enrich: nothing new to enrich.")
        return urls_path

    total   = len(rows)
    found   = 0
    missing = 0
    idx     = 0

    print(f"\nPhase 2: enriching {total:,} works with OA URLs…")
    print(f"  Batch size: {OA_BATCH_SIZE}  |  delay: {OA_DELAY}s/request  |  email: {email}")

    with urls_path.open("a") as fh:
        while idx < len(rows):
            batch = rows[idx: idx + OA_BATCH_SIZE]
            work_ids = "|".join(r["work_id"] for r in batch if r.get("work_id"))
            if not work_ids:
                idx += len(batch)
                continue

            params = {
                "filter":   f"openalex_id:{work_ids}",
                "select":   "id,open_access",
                "per_page": str(OA_BATCH_SIZE),
                "mailto":   email,
            }
            try:
                resp = requests.get(OA_API_URL, params=params, timeout=30)
                resp.raise_for_status()
                api_results = resp.json().get("results", [])
            except Exception as e:
                print(f"\n  OA API error (batch {idx}): {e}. Retrying in 10s…")
                time.sleep(10)
                continue

            # Build map: work_id → oa_url
            oa_map: dict[str, str] = {}
            for item in api_results:
                wid = item.get("id", "").replace("https://openalex.org/", "")
                oa  = item.get("open_access", {})
                url = oa.get("oa_url") or ""
                if url:
                    oa_map[wid] = url

            for row in batch:
                wid     = row.get("work_id", "")
                oa_url  = oa_map.get(wid, "")
                if oa_url:
                    fh.write(json.dumps({
                        "doi":        row["doi"],
                        "work_id":    wid,
                        "venue_id":   row.get("venue_id", ""),
                        "venue_name": row.get("venue_name", ""),
                        "year":       row.get("year"),
                        "oa_url":     oa_url,
                    }) + "\n")
                    found += 1
                else:
                    missing += 1

            idx += len(batch)
            pct = (idx + len(done_dois)) / (total + len(done_dois)) * 100
            print(f"  {idx + len(done_dois):>8,} enriched  "
                  f"found_url={found:,}  no_url={missing:,}  ({pct:.1f}%)",
                  end="\r", flush=True)
            time.sleep(OA_DELAY)

    total_in_file = sum(1 for _ in urls_path.open())
    print(f"\n  Done. {found:,} new URLs added → {urls_path} ({total_in_file:,} total)")
    return urls_path


# ── Phase 3: download from OA URLs ────────────────────────────────────────

def download_one(doi: str, oa_url: str, out_path: pathlib.Path) -> tuple[str, str]:
    """Download one paper. Returns (doi, status)."""
    ext   = _ext_from_url(oa_url)
    fpath = out_path.with_suffix(ext)

    # Also accept if an alternative extension already exists
    for try_ext in (".pdf", ".xml", ".html", ".bin"):
        candidate = out_path.with_suffix(try_ext)
        if candidate.exists() and candidate.stat().st_size > 5_000:
            return doi, "skip"

    for attempt in range(1, RETRY_MAX + 1):
        try:
            resp = requests.get(oa_url, headers=DL_HEADERS,
                                timeout=60, allow_redirects=True)
            if resp.status_code == 200 and len(resp.content) > 5_000:
                # Refine extension from actual content-type
                ext   = _ext_from_response(resp)
                fpath = out_path.with_suffix(ext)
                fpath.write_bytes(resp.content)
                time.sleep(DOWNLOAD_DELAY)
                return doi, "ok"
            elif resp.status_code == 429:
                wait = int(resp.headers.get("Retry-After", 60))
                print(f"\n  Rate-limited → waiting {wait}s…", flush=True)
                time.sleep(wait)
                continue
            else:
                reason = f"HTTP {resp.status_code} size={len(resp.content)}"
        except Exception as e:
            reason = str(e)

        if attempt < RETRY_MAX:
            time.sleep(RETRY_BACKOFF * attempt)

    return doi, f"fail:{reason}"


def download_all(urls_path: pathlib.Path, out_dir: pathlib.Path,
                 workers: int = 3, limit: int = 0):
    """Phase 3: parallel download from urls.jsonl, grouped into venue folders."""
    year_dir    = urls_path.parent
    failed_path = year_dir / "failed_downloads.txt"

    rows = []
    with urls_path.open() as fh:
        for line in fh:
            try:
                rows.append(json.loads(line))
            except Exception:
                continue
            if limit and len(rows) >= limit:
                break

    est_gb = len(rows) * 3 / 1024   # ~3MB/paper average (mix of PDF/XML)
    print(f"\nPhase 3: downloading {len(rows):,} papers → {year_dir}")
    print(f"  Estimated size : ~{est_gb:.1f} GB")
    print(f"  Workers        : {workers}  |  delay: {DOWNLOAD_DELAY}s per worker")

    ok = skip = fail = 0
    failed_rows: list[str] = []

    def _submit(row):
        venue_slug = _slug(row.get("venue_name") or "unknown")
        venue_dir  = year_dir / venue_slug
        venue_dir.mkdir(parents=True, exist_ok=True)
        stem      = doi_to_stem(row["doi"])
        out_path  = venue_dir / stem   # extension added inside download_one
        return download_one(row["doi"], row["oa_url"], out_path)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(_submit, row): row for row in rows}
        for i, fut in enumerate(as_completed(futures), 1):
            doi, status = fut.result()
            if status == "ok":
                ok += 1
            elif status == "skip":
                skip += 1
            else:
                fail += 1
                failed_rows.append(f"{doi}\t{status}")

            if i % 500 == 0 or i == len(rows):
                print(f"  {i:>8,}/{len(rows):,}  "
                      f"ok={ok}  skip={skip}  fail={fail}",
                      end="\r", flush=True)

    print(f"\n\nDone.")
    print(f"  Downloaded : {ok:,}")
    print(f"  Skipped    : {skip:,}  (already existed)")
    print(f"  Failed     : {fail:,}")

    if failed_rows:
        with failed_path.open("a") as fh:
            fh.write("\n".join(failed_rows) + "\n")
        print(f"  Failed list → {failed_path}")


# ── main ──────────────────────────────────────────────────────────────────

def main():
    ap = argparse.ArgumentParser(
        description="Download 2025 English OA full-text papers (general journals)")
    ap.add_argument("--year",          type=int,  default=2025)
    ap.add_argument("--out-dir",       default=str(DEFAULT_OUT_DIR))
    ap.add_argument("--email",         default=DEFAULT_EMAIL,
                    help="Email for OpenAlex polite pool (Phase 2)")
    ap.add_argument("--venue-filter",  default="",
                    help='Restrict to one venue, e.g. "Nature Communications"')
    ap.add_argument("--limit",         type=int,  default=0,
                    help="Cap total papers (0 = all; useful for pilots)")
    ap.add_argument("--workers",       type=int,  default=3)
    ap.add_argument("--manifest-only", action="store_true",
                    help="Run Phase 1 only")
    ap.add_argument("--enrich-only",   action="store_true",
                    help="Run Phase 2 only (manifest must exist)")
    ap.add_argument("--download-only", action="store_true",
                    help="Run Phase 3 only (urls.jsonl must exist)")
    args = ap.parse_args()

    out_dir = pathlib.Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    year_dir      = out_dir / str(args.year)
    manifest_path = year_dir / "manifest.jsonl"
    urls_path     = year_dir / "urls.jsonl"

    # ── Phase 1 ──
    if not args.enrich_only and not args.download_only:
        manifest_path = fetch_manifest(
            out_dir,
            year=args.year,
            venue_filter=args.venue_filter,
            limit=args.limit,
        )

    # ── Phase 2 ──
    if not args.manifest_only and not args.download_only:
        if not manifest_path.exists():
            sys.exit(f"Manifest not found: {manifest_path}")
        urls_path = enrich_oa_urls(manifest_path, args.email, limit=args.limit)

    # ── Phase 3 ──
    if not args.manifest_only and not args.enrich_only:
        if not urls_path.exists():
            sys.exit(f"urls.jsonl not found: {urls_path}\n"
                     "Run Phase 2 first (omit --download-only).")
        download_all(urls_path, out_dir, workers=args.workers, limit=args.limit)


if __name__ == "__main__":
    main()
