"""
plos_downloader.py — download all PLOS ONE full-text XMLs for a given year.

Two phases (run automatically in sequence):
  Phase 1 — fetch manifest: page through the PLOS search API with cursor
             pagination, collect every DOI + metadata, save to manifest.jsonl
  Phase 2 — download XMLs: for each DOI in the manifest, download the JATS
             XML from journals.plos.org; skip files that already exist.

Usage:
    python3 plos_downloader.py                        # year=2025, full run
    python3 plos_downloader.py --year 2024            # different year
    python3 plos_downloader.py --limit 50             # pilot: first 50 papers
    python3 plos_downloader.py --workers 4            # parallel downloads
    python3 plos_downloader.py --manifest-only        # phase 1 only
    python3 plos_downloader.py --download-only        # phase 2 only (manifest exists)
    python3 plos_downloader.py --out-dir /data/plos   # custom output dir
"""

import argparse
import json
import pathlib
import time
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import urlencode, quote

import requests

# ── constants ─────────────────────────────────────────────────────────────
PLOS_SEARCH_URL  = "https://api.plos.org/search"
PLOS_ARTICLE_URL = "https://journals.plos.org/plosone/article/file"
PAGE_SIZE        = 500       # max allowed by PLOS API
DOWNLOAD_DELAY   = 0.3       # seconds between downloads per worker
RETRY_MAX        = 3
RETRY_BACKOFF    = 2.0       # seconds, doubled each retry

DEFAULT_OUT_DIR  = pathlib.Path("/home/rwang/journal_downloads/plos_one")


# ── Phase 1: fetch manifest ───────────────────────────────────────────────

def fetch_manifest(year: int, out_dir: pathlib.Path, limit: int = 0) -> pathlib.Path:
    """
    Page through the PLOS API and collect all DOIs published in `year`.
    Saves manifest.jsonl (one JSON object per line) and returns its path.
    Resumable: if manifest already exists, skips re-fetching.
    """
    manifest_path = out_dir / str(year) / "manifest.jsonl"
    manifest_path.parent.mkdir(parents=True, exist_ok=True)

    if manifest_path.exists():
        count = sum(1 for _ in manifest_path.open())
        print(f"Manifest already exists: {manifest_path} ({count:,} entries). "
              f"Delete it to re-fetch.")
        return manifest_path

    date_lo = f"{year}-01-01T00:00:00Z"
    date_hi = f"{year}-12-31T23:59:59Z"

    base_params = {
        "q":    "*",
        "fq":   [
            'journal:"PLOS ONE"',
            f"publication_date:[{date_lo} TO {date_hi}]",
            "doc_type:full",   # exclude section-level IDs (e.g. /abstract, /body)
        ],
        "fl":   "id,title,publication_date",
        "rows": str(PAGE_SIZE),
        "sort": "id asc",
        "wt":   "json",
    }

    cursor     = "*"
    total      = None
    collected  = 0
    page       = 0

    print(f"Phase 1: fetching PLOS ONE {year} manifest from PLOS API…")

    with manifest_path.open("w") as fh:
        while True:
            params = dict(base_params)
            params["cursorMark"] = cursor

            try:
                resp = requests.get(PLOS_SEARCH_URL, params=params, timeout=30)
                resp.raise_for_status()
                data = resp.json()
            except Exception as e:
                print(f"  API error on page {page}: {e}. Retrying in 5s…")
                time.sleep(5)
                continue

            docs = data["response"]["docs"]
            if total is None:
                total = data["response"]["numFound"]
                print(f"  Total papers to fetch: {total:,}")

            if not docs:
                break

            for doc in docs:
                fh.write(json.dumps(doc) + "\n")
                collected += 1
                if limit and collected >= limit:
                    break

            page += 1
            next_cursor = data.get("nextCursorMark", cursor)
            print(f"  Page {page:>4}: {collected:>7,} / {total:,} collected", end="\r", flush=True)

            if next_cursor == cursor or (limit and collected >= limit):
                break
            cursor = next_cursor

    print(f"\n  Done. {collected:,} DOIs saved to {manifest_path}")
    return manifest_path


# ── Phase 2: download XMLs ────────────────────────────────────────────────

def doi_to_filename(doi: str) -> str:
    """10.1371/journal.pone.0330367 → 10_1371_journal_pone_0330367.xml"""
    return doi.replace("/", "_").replace(".", "_") + ".xml"


def download_one(doi: str, out_dir: pathlib.Path) -> tuple[str, str]:
    """
    Download the JATS XML for one DOI.
    Returns (doi, "ok" | "skip" | "fail:<reason>").
    """
    fname = doi_to_filename(doi)
    fpath = out_dir / fname

    # Skip if already downloaded (and non-empty)
    if fpath.exists() and fpath.stat().st_size > 1000:
        return doi, "skip"

    url = f"{PLOS_ARTICLE_URL}?id={doi}&type=manuscript"

    for attempt in range(1, RETRY_MAX + 1):
        try:
            resp = requests.get(url, timeout=60, allow_redirects=True)
            if resp.status_code == 200 and len(resp.content) > 1000:
                fpath.write_bytes(resp.content)
                time.sleep(DOWNLOAD_DELAY)
                return doi, "ok"
            else:
                reason = f"HTTP {resp.status_code} size={len(resp.content)}"
        except Exception as e:
            reason = str(e)

        if attempt < RETRY_MAX:
            time.sleep(RETRY_BACKOFF * attempt)

    return doi, f"fail:{reason}"


def download_all(manifest_path: pathlib.Path, out_dir: pathlib.Path,
                 workers: int = 3, limit: int = 0):
    """
    Download all XMLs listed in manifest.jsonl.
    Skips files that already exist. Logs failures to failed.txt.
    """
    year_dir = manifest_path.parent
    failed_path = year_dir / "failed.txt"

    # Load manifest
    dois = []
    with manifest_path.open() as fh:
        for line in fh:
            doc = json.loads(line)
            dois.append(doc["id"])
            if limit and len(dois) >= limit:
                break

    print(f"\nPhase 2: downloading {len(dois):,} XMLs → {year_dir}")
    print(f"  Workers: {workers}  |  delay: {DOWNLOAD_DELAY}s per worker")

    ok = skip = fail = 0
    failed_dois = []

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(download_one, doi, year_dir): doi for doi in dois}
        for i, fut in enumerate(as_completed(futures), 1):
            doi, status = fut.result()
            if status == "ok":
                ok += 1
            elif status == "skip":
                skip += 1
            else:
                fail += 1
                failed_dois.append(f"{doi}\t{status}")

            if i % 100 == 0 or i == len(dois):
                print(f"  {i:>7,}/{len(dois):,}  ok={ok}  skip={skip}  fail={fail}",
                      end="\r", flush=True)

    print(f"\n\nDone.")
    print(f"  Downloaded : {ok:,}")
    print(f"  Skipped    : {skip:,}  (already existed)")
    print(f"  Failed     : {fail:,}")

    if failed_dois:
        with failed_path.open("w") as fh:
            fh.write("\n".join(failed_dois) + "\n")
        print(f"  Failed DOIs written to: {failed_path}")
    else:
        print(f"  No failures!")


# ── main ──────────────────────────────────────────────────────────────────

def main():
    ap = argparse.ArgumentParser(description="Download PLOS ONE full-text XMLs")
    ap.add_argument("--year",          type=int, default=2025)
    ap.add_argument("--out-dir",       default=str(DEFAULT_OUT_DIR))
    ap.add_argument("--limit",         type=int, default=0,
                    help="stop after N papers (0 = all, useful for testing)")
    ap.add_argument("--workers",       type=int, default=3,
                    help="parallel download threads (default 3, be polite)")
    ap.add_argument("--manifest-only", action="store_true",
                    help="only run phase 1 (fetch DOI list), skip downloading")
    ap.add_argument("--download-only", action="store_true",
                    help="only run phase 2 (download), manifest must already exist")
    args = ap.parse_args()

    out_dir = pathlib.Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    manifest_path = out_dir / str(args.year) / "manifest.jsonl"

    if not args.download_only:
        manifest_path = fetch_manifest(args.year, out_dir, limit=args.limit)

    if not args.manifest_only:
        if not manifest_path.exists():
            sys.exit(f"Manifest not found: {manifest_path}\nRun without --download-only first.")
        download_all(manifest_path, out_dir, workers=args.workers, limit=args.limit)


if __name__ == "__main__":
    main()
