"""
download_non_pmc.py — download papers that are NOT in PubMed Central.

For each venue under BASE_DIR that has both non_pmc_manifest.jsonl and
urls.jsonl, this script:
  1. Loads the non-PMC DOI set from non_pmc_manifest.jsonl
  2. Filters urls.jsonl to only those DOIs
  3. Downloads them in parallel, saving to {venue}/2025/{venue_slug}/{doi_stem}.pdf
  4. Logs failures to failed_non_pmc.txt

Fully resumable — skips files that already exist.

Usage:
    python3 download_non_pmc.py [--workers 4] [--venue ieee_access]
    python3 download_non_pmc.py --workers 4          # all venues
"""

import argparse, json, pathlib, re, sys, time
import requests
from concurrent.futures import ThreadPoolExecutor, as_completed

BASE_DIR       = pathlib.Path("/home/rwang/journal_downloads")
DEFAULT_EMAIL  = "rwang@university.edu"
DOWNLOAD_DELAY = 0.5    # seconds between requests per worker
RETRY_MAX      = 3
RETRY_BACKOFF  = 3.0
DEFAULT_WORKERS = 4

SKIP_VENUES = {"frontiers", "plos_one", "nature_comms"}

# ── MDPI CDN fallback ─────────────────────────────────────────────────────
# MDPI's main site (www.mdpi.com) rate-limits bulk downloads.
# Their CDN (res.mdpi.com) serves the same PDFs without restrictions.
# Map: ISSN → journal slug used in CDN paths.
MDPI_ISSN_SLUG = {
    "1996-1073": "energies",
    "2075-5309": "buildings",
    "2072-4292": "remotesensing",
    "1424-8220": "sensors",
    "3042-5999": "sensors",
    "1996-1944": "materials",
    "2504-4494": "materials",
    "2227-7390": "mathematics",
    "2076-3417": "applsci",
    "2079-9292": "electronics",
    "2079-8954": "systems",
    "2073-4360": "polymers",
    "2073-8994": "symmetry",
    "2071-1050": "sustainability",
    "2072-6643": "nutrients",
    "2075-4701": "metals",
    "2075-4426": "jpm",
    "2077-0375": "membranes",
    "2218-6581": "robotics",
    "2079-6374": "biosensors",
    "2304-6732": "photonics",
    "2673-4591": "engproc",
    "2076-0760": "socsci",
    "2308-3417": "genealogy",
    "2073-445x": "land",
    "1999-4907": "forests",
    "1660-4601": "ijerph",
    "2227-9032": "healthcare",
    "2079-7737": "biology",
    "2073-4352": "crystals",
    "2076-393x": "vaccines",
    "2073-8994": "symmetry",
    "2075-1729": "life",
    "2072-6651": "toxins",
    "2307-7298": "humanities",
    "2079-4991": "nanomaterials",
    "2311-553x": "biomimetics",
    "2673-7590": "seeds",
}

_MDPI_URL_RE = re.compile(
    r"https?://www\.mdpi\.com/([0-9x-]{9})/(\d+)/(\d+)/(\d+)/pdf",
    re.IGNORECASE,
)

def _mdpi_cdn_url(url: str) -> str | None:
    """Convert an MDPI publisher URL to the CDN fallback URL.

    E.g. https://www.mdpi.com/1996-1073/18/1/140/pdf?version=xxx
         → https://res.mdpi.com/d_attachment/energies/energies-18-00140/
                                article_deploy/energies-18-00140.pdf

    Returns None if the URL doesn't match the MDPI pattern or the ISSN is unknown.
    """
    m = _MDPI_URL_RE.search(url)
    if not m:
        return None
    issn, vol, _issue, art = m.group(1), m.group(2), m.group(3), m.group(4)
    slug = MDPI_ISSN_SLUG.get(issn.lower())
    if not slug:
        return None
    art_id = f"{slug}-{vol}-{int(art):05d}"
    return (f"https://res.mdpi.com/d_attachment/{slug}/"
            f"{art_id}/article_deploy/{art_id}.pdf")


DL_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/125.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.5",
    "Accept-Encoding": "gzip, deflate, br",
    "DNT": "1",
    "Connection": "keep-alive",
    "Upgrade-Insecure-Requests": "1",
}


# ── helpers ───────────────────────────────────────────────────────────────

def _slug(text: str) -> str:
    s = re.sub(r"[^\w\s-]", "", text.lower())
    s = re.sub(r"[\s_-]+", "_", s).strip("_")
    return s[:80] or "unknown"


def doi_to_stem(doi: str) -> str:
    return doi.replace("/", "_").replace(".", "_")


def _ext_from_url(url: str) -> str:
    url_lower = url.lower().split("?")[0]
    for ext in (".pdf", ".xml", ".html", ".htm"):
        if url_lower.endswith(ext):
            return ext if ext != ".htm" else ".html"
    return ".pdf"


def _ext_from_response(resp: requests.Response) -> str:
    ct = resp.headers.get("Content-Type", "")
    if "pdf" in ct:
        return ".pdf"
    if "xml" in ct:
        return ".xml"
    if "html" in ct:
        return ".html"
    return ".pdf"


def download_one(doi: str, oa_url: str, out_path: pathlib.Path) -> tuple[str, str]:
    """Download one paper. Returns (doi, status)."""
    ext   = _ext_from_url(oa_url)
    fpath = out_path.with_suffix(ext)

    for try_ext in (".pdf", ".xml", ".html", ".bin"):
        candidate = out_path.with_suffix(try_ext)
        if candidate.exists() and candidate.stat().st_size > 5_000:
            return doi, "skip"

    last_reason = "unknown"
    for attempt in range(1, RETRY_MAX + 1):
        try:
            resp = requests.get(oa_url, headers=DL_HEADERS,
                                timeout=60, allow_redirects=True)
            if resp.status_code == 200 and len(resp.content) > 5_000:
                ext   = _ext_from_response(resp)
                fpath = out_path.with_suffix(ext)
                fpath.write_bytes(resp.content)
                time.sleep(DOWNLOAD_DELAY)
                return doi, "ok"
            elif resp.status_code == 429:
                wait = int(resp.headers.get("Retry-After", 60))
                print(f"\n  Rate-limited on {doi} → waiting {wait}s…", flush=True)
                time.sleep(wait)
                continue
            elif resp.status_code == 403:
                # On 403 from MDPI's main site, try the CDN fallback immediately.
                cdn = _mdpi_cdn_url(oa_url)
                if cdn:
                    try:
                        cdn_resp = requests.get(cdn, headers=DL_HEADERS,
                                                timeout=60, allow_redirects=True)
                        if cdn_resp.status_code == 200 and len(cdn_resp.content) > 5_000:
                            ext   = _ext_from_response(cdn_resp)
                            fpath = out_path.with_suffix(ext)
                            fpath.write_bytes(cdn_resp.content)
                            time.sleep(DOWNLOAD_DELAY)
                            return doi, "ok"
                        else:
                            last_reason = (f"HTTP {resp.status_code} + CDN "
                                          f"{cdn_resp.status_code}")
                    except Exception as ce:
                        last_reason = f"HTTP 403 + CDN err:{ce}"
                    break  # CDN failed too — no point retrying same URL
                else:
                    last_reason = f"HTTP {resp.status_code} size={len(resp.content)}"
            else:
                last_reason = f"HTTP {resp.status_code} size={len(resp.content)}"
        except Exception as e:
            last_reason = str(e)

        if attempt < RETRY_MAX:
            time.sleep(RETRY_BACKOFF * attempt)

    return doi, f"fail:{last_reason}"


def download_venue(venue: str, year_dir: pathlib.Path, workers: int,
                   counters: dict) -> None:
    non_pmc_path = year_dir / "non_pmc_manifest.jsonl"
    urls_path    = year_dir / "urls.jsonl"
    failed_path  = year_dir / "failed_non_pmc.txt"

    if not non_pmc_path.exists():
        print(f"  {venue}: no non_pmc_manifest.jsonl — skip")
        return
    if not urls_path.exists():
        print(f"  {venue}: no urls.jsonl yet — skip (run enrich first)")
        return

    # Load non-PMC DOI set
    non_pmc_dois: set[str] = set()
    for line in non_pmc_path.open():
        try:
            non_pmc_dois.add(json.loads(line)["doi"].lower())
        except Exception:
            pass

    if not non_pmc_dois:
        print(f"  {venue}: non_pmc_manifest is empty — skip")
        return

    # Load URL map filtered to non-PMC DOIs
    rows = []
    for line in urls_path.open():
        try:
            row = json.loads(line)
            if row.get("doi", "").lower() in non_pmc_dois:
                rows.append(row)
        except Exception:
            pass

    if not rows:
        print(f"  {venue}: 0 URLs for non-PMC papers (enrich still running?) — skip")
        return

    print(f"\n  {venue}: {len(rows):,} non-PMC papers have URLs  "
          f"(out of {len(non_pmc_dois):,} non-PMC total)", flush=True)

    ok = skip = fail = 0
    failed_rows = []

    def _submit(row):
        venue_slug = _slug(row.get("venue_name") or venue)
        venue_dir  = year_dir / venue_slug
        venue_dir.mkdir(parents=True, exist_ok=True)
        stem     = doi_to_stem(row["doi"])
        out_path = venue_dir / stem
        return download_one(row["doi"], row["oa_url"], out_path)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(_submit, row): row for row in rows}
        for i, fut in enumerate(as_completed(futures), 1):
            doi, status = fut.result()
            if status == "ok":
                ok += 1
                counters["ok"] += 1
            elif status == "skip":
                skip += 1
                counters["skip"] += 1
            else:
                fail += 1
                counters["fail"] += 1
                failed_rows.append(f"{doi}\t{status}")

            if i % 200 == 0 or i == len(rows):
                print(f"  {venue}  {i:>6}/{len(rows)}  "
                      f"ok={ok} skip={skip} fail={fail}",
                      end="\r", flush=True)

    print(f"\n  {venue} DONE: ok={ok:,}  skip={skip:,}  fail={fail:,}")

    if failed_rows:
        with failed_path.open("a") as fh:
            fh.write("\n".join(failed_rows) + "\n")
        print(f"  → failures logged to {failed_path}")


def main():
    ap = argparse.ArgumentParser(
        description="Download non-PMC papers from journal_downloads")
    ap.add_argument("--base-dir",  default=str(BASE_DIR))
    ap.add_argument("--workers",   type=int, default=DEFAULT_WORKERS)
    ap.add_argument("--venue",     default="",
                    help="Process only this venue (directory name)")
    ap.add_argument("--year",      type=int, default=2025)
    args = ap.parse_args()

    base = pathlib.Path(args.base_dir)

    if args.venue:
        venues = [(args.venue, base / args.venue / str(args.year))]
    else:
        # p = base/{venue}/2025/non_pmc_manifest.jsonl → parts[-3] = venue name
        venues = sorted(
            (p.parts[-3], base / p.parts[-3] / str(args.year))
            for p in base.glob(f"*/{args.year}/non_pmc_manifest.jsonl")
        )

    # Sort by number of non-PMC papers with URLs (smallest first → downloads start sooner)
    def url_count(pair):
        _, year_dir = pair
        venue = year_dir.parts[-2]
        if venue in SKIP_VENUES:
            return -1  # sort to front so we print SKIP and move on
        up = year_dir / "urls.jsonl"
        np = year_dir / "non_pmc_manifest.jsonl"
        if not up.exists() or not np.exists():
            return 0
        non_pmc = set()
        for line in np.open():
            try:
                non_pmc.add(json.loads(line)["doi"].lower())
            except Exception:
                pass
        cnt = 0
        for line in up.open():
            try:
                if json.loads(line).get("doi", "").lower() in non_pmc:
                    cnt += 1
            except Exception:
                pass
        return cnt

    print(f"Sorting venues by URL count (smallest first)…")
    venues_sorted = sorted(venues, key=url_count)

    counters = {"ok": 0, "skip": 0, "fail": 0, "t0": time.time()}
    total_venues = len(venues_sorted)

    print(f"download_non_pmc: {total_venues} venues, {args.workers} workers\n")

    for i, (venue, year_dir) in enumerate(venues_sorted, 1):
        if venue in SKIP_VENUES:
            print(f"[{i}/{total_venues}] SKIP {venue} (dedicated downloader)")
            continue

        print(f"[{i}/{total_venues}] {venue}")
        download_venue(venue, year_dir, args.workers, counters)

    elapsed = time.time() - counters["t0"]
    print(f"\n{'='*60}")
    print(f"DONE in {elapsed/60:.1f} min")
    print(f"  Downloaded : {counters['ok']:,}")
    print(f"  Skipped    : {counters['skip']:,}  (already existed)")
    print(f"  Failed     : {counters['fail']:,}")


if __name__ == "__main__":
    main()
