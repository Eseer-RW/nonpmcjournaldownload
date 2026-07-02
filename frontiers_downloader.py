"""
frontiers_downloader.py — download all Frontiers 2025 full-text PDFs.

All Frontiers DOIs share the prefix 10.3389/, so one Solr query covers every
Frontiers journal without needing to enumerate them individually.

Phase 1 — fetch manifest: page through the local OpenAlex Solr index with
           cursor pagination; save doi + title + venue to manifest.jsonl.
Phase 2 — download PDFs: one PDF per DOI from frontiersin.org; resumable.

Usage:
    python3 frontiers_downloader.py                      # full 2025 run
    python3 frontiers_downloader.py --journal "Frontiers in Neuroscience"
    python3 frontiers_downloader.py --limit 50           # pilot
    python3 frontiers_downloader.py --workers 4
    python3 frontiers_downloader.py --manifest-only
    python3 frontiers_downloader.py --download-only
    python3 frontiers_downloader.py --out-dir /data/frontiers
"""

import argparse
import json
import pathlib
import time
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

# ── constants ─────────────────────────────────────────────────────────────
SOLR_URL         = "http://galaxy:8983/solr/openalexWorks/select"
FRONTIERS_PDF    = "https://www.frontiersin.org/articles/{doi}/pdf"
PAGE_SIZE        = 1000
DOWNLOAD_DELAY   = 0.5       # seconds between downloads per worker
RETRY_MAX        = 3
RETRY_BACKOFF    = 3.0

DEFAULT_OUT_DIR  = pathlib.Path("/home/rwang/journal_downloads/frontiers")

HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; academic-downloader/1.0; "
                  "research use only)"
}


# ── Phase 1: fetch manifest from local Solr ───────────────────────────────

def fetch_manifest(year: int, out_dir: pathlib.Path,
                   journal_filter: str = "", limit: int = 0) -> pathlib.Path:
    """
    Query local OpenAlex Solr for all Frontiers papers published in `year`.
    Uses cursor-mark pagination. Saves manifest.jsonl; resumable.
    """
    manifest_path = out_dir / str(year) / "manifest.jsonl"
    manifest_path.parent.mkdir(parents=True, exist_ok=True)

    if manifest_path.exists():
        count = sum(1 for _ in manifest_path.open())
        print(f"Manifest exists: {manifest_path} ({count:,} entries). "
              "Delete to re-fetch.")
        return manifest_path

    # Build Solr query — all Frontiers DOIs share the 10.3389/ prefix
    fq_clauses = [
        "doi:10.3389\\/*",     # prefix wildcard: doi:10.3389\/*
        f"publication_year:{year}",
    ]
    if journal_filter:
        safe = journal_filter.replace('"', '\\"')
        fq_clauses.append(f'venue_name:"{safe}"')

    base_params = {
        "q":      "*:*",
        "fq":     fq_clauses,
        "fl":     "id,doi,title,publication_year,venue_name",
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

    label = f'"{journal_filter}"' if journal_filter else "all Frontiers journals"
    print(f"Phase 1: fetching Frontiers {year} manifest from local Solr ({label})…")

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
                print(f"  Total papers: {total:,}")

            if not docs:
                break

            for doc in docs:
                doi = doc.get("doi")
                if not doi:
                    continue
                title = doc.get("title", "")
                if isinstance(title, list):
                    title = title[0] if title else ""
                venue = doc.get("venue_name", "")
                if isinstance(venue, list):
                    venue = venue[0] if venue else ""
                fh.write(json.dumps({
                    "doi":   doi,
                    "title": title,
                    "venue": venue,
                    "year":  doc.get("publication_year"),
                }) + "\n")
                collected += 1
                if limit and collected >= limit:
                    break

            page += 1
            next_cursor = data.get("nextCursorMark", cursor)
            print(f"  Page {page:>4}: {collected:>8,} / {total:,} collected",
                  end="\r", flush=True)

            if next_cursor == cursor or (limit and collected >= limit):
                break
            cursor = next_cursor

    print(f"\n  Done. {collected:,} DOIs saved to {manifest_path}")
    return manifest_path


# ── Phase 2: download PDFs ────────────────────────────────────────────────

def doi_to_filename(doi: str) -> str:
    """10.3389/fnins.2025.1634142 → 10_3389_fnins_2025_1634142.pdf"""
    return doi.replace("/", "_").replace(".", "_") + ".pdf"


def download_one(doi: str, out_dir: pathlib.Path) -> tuple[str, str]:
    fpath = out_dir / doi_to_filename(doi)

    if fpath.exists() and fpath.stat().st_size > 10_000:
        return doi, "skip"

    url = FRONTIERS_PDF.format(doi=doi)

    for attempt in range(1, RETRY_MAX + 1):
        try:
            resp = requests.get(url, headers=HEADERS, timeout=60,
                                allow_redirects=True)
            if resp.status_code == 200 and len(resp.content) > 10_000:
                fpath.write_bytes(resp.content)
                time.sleep(DOWNLOAD_DELAY)
                return doi, "ok"
            elif resp.status_code == 429:
                wait = int(resp.headers.get("Retry-After", 60))
                print(f"\n  Rate-limited — waiting {wait}s…", flush=True)
                time.sleep(wait)
                continue
            else:
                reason = f"HTTP {resp.status_code} size={len(resp.content)}"
        except Exception as e:
            reason = str(e)

        if attempt < RETRY_MAX:
            time.sleep(RETRY_BACKOFF * attempt)

    return doi, f"fail:{reason}"


def download_all(manifest_path: pathlib.Path, out_dir: pathlib.Path,
                 workers: int = 3, limit: int = 0):
    year_dir = manifest_path.parent
    failed_path = year_dir / "failed.txt"

    dois = []
    with manifest_path.open() as fh:
        for line in fh:
            doc = json.loads(line)
            dois.append(doc["doi"])
            if limit and len(dois) >= limit:
                break

    # Estimate size
    est_gb = len(dois) * 0.9 / 1024
    print(f"\nPhase 2: downloading {len(dois):,} PDFs → {year_dir}")
    print(f"  Estimated size: ~{est_gb:.1f} GB")
    print(f"  Workers: {workers}  |  delay: {DOWNLOAD_DELAY}s per worker")

    ok = skip = fail = 0
    failed_dois = []

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(download_one, doi, year_dir): doi
                   for doi in dois}
        for i, fut in enumerate(as_completed(futures), 1):
            doi, status = fut.result()
            if status == "ok":
                ok += 1
            elif status == "skip":
                skip += 1
            else:
                fail += 1
                failed_dois.append(f"{doi}\t{status}")

            if i % 200 == 0 or i == len(dois):
                print(f"  {i:>8,}/{len(dois):,}  "
                      f"ok={ok}  skip={skip}  fail={fail}",
                      end="\r", flush=True)

    print(f"\n\nDone.")
    print(f"  Downloaded : {ok:,}")
    print(f"  Skipped    : {skip:,}  (already existed)")
    print(f"  Failed     : {fail:,}")
    if failed_dois:
        with failed_path.open("w") as fh:
            fh.write("\n".join(failed_dois) + "\n")
        print(f"  Failed DOIs → {failed_path}")


# ── main ──────────────────────────────────────────────────────────────────

def main():
    ap = argparse.ArgumentParser(
        description="Download Frontiers full-text PDFs via local Solr index")
    ap.add_argument("--year",          type=int,  default=2025)
    ap.add_argument("--out-dir",       default=str(DEFAULT_OUT_DIR))
    ap.add_argument("--journal",       default="",
                    help='filter to one journal, e.g. "Frontiers in Neuroscience"')
    ap.add_argument("--limit",         type=int,  default=0)
    ap.add_argument("--workers",       type=int,  default=3)
    ap.add_argument("--manifest-only", action="store_true")
    ap.add_argument("--download-only", action="store_true")
    args = ap.parse_args()

    out_dir = pathlib.Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    manifest_path = out_dir / str(args.year) / "manifest.jsonl"

    if not args.download_only:
        manifest_path = fetch_manifest(
            args.year, out_dir,
            journal_filter=args.journal,
            limit=args.limit,
        )

    if not args.manifest_only:
        if not manifest_path.exists():
            sys.exit(f"Manifest not found: {manifest_path}")
        download_all(manifest_path, out_dir,
                     workers=args.workers, limit=args.limit)


if __name__ == "__main__":
    main()
