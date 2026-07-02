"""
enrich_openalex_nonpmc.py — fast OpenAlex API enrichment for non-PMC papers.

Uses the OpenAlex API at 50 work-IDs per request (vs Unpaywall's 1 DOI/request),
giving ~100x throughput.  Fully resumable.

Skips URLs from publishers that block automated PDF downloads (Elsevier, IEEE,
ACS, AMA, PNAS, AAAS, Optica) — those papers either have no accessible copy
or are already handled with repo-preference logic by enrich_unpaywall.py.

Usage:
    python3 enrich_openalex_nonpmc.py [--venues blood energies ...]
    python3 enrich_openalex_nonpmc.py          # all remaining non-PMC venues
    python3 enrich_openalex_nonpmc.py --delay 0.12
"""

import argparse, json, pathlib, sys, time
import requests

OA_API_URL     = "https://api.openalex.org/works"
BATCH_SIZE     = 50
DEFAULT_DELAY  = 0.12          # 8 req/sec — safely within polite pool
BASE_DIR       = pathlib.Path("/home/rwang/journal_downloads")
DEFAULT_EMAIL  = "rwang@university.edu"

SKIP_VENUES = {"frontiers", "plos_one", "nature_comms"}

# URLs from these domains will be skipped (publisher blocks automated downloads).
# If OpenAlex returns an arXiv/repo URL instead, it will pass through fine.
BLOCKED_URL_PREFIXES = (
    "https://doi.org/10.1109/",         # IEEE
    "https://doi.org/10.1016/",         # Elsevier
    "https://doi.org/10.1021/",         # ACS
    "https://doi.org/10.1001/",         # AMA
    "https://doi.org/10.1073/",         # PNAS
    "https://doi.org/10.1126/",         # AAAS
    "https://doi.org/10.1364/",         # Optica
    "https://ieeexplore.ieee.org/",
    "https://www.sciencedirect.com/",
    "https://pubs.acs.org/",
    "https://jamanetwork.com/",
    "https://www.pnas.org/doi/",
    "https://www.science.org/doi/",
    "https://opg.optica.org/",
)


def fetch_oa_urls(work_ids: list[str], email: str, delay: float) -> dict[str, str]:
    """
    Query OpenAlex for a batch of work IDs.
    Returns {work_id: oa_url} for works that have a usable OA URL.
    """
    if not work_ids:
        return {}

    params = {
        "filter": f"openalex_id:{'|'.join(work_ids)}",
        "select": "id,open_access",
        "per-page": str(len(work_ids) + 5),
        "mailto": email,
    }

    retries = 0
    while True:
        try:
            resp = requests.get(OA_API_URL, params=params, timeout=30)
            if resp.status_code == 429:
                wait = int(resp.headers.get("Retry-After", 60))
                print(f"\n  OpenAlex 429 — waiting {wait}s…", flush=True)
                time.sleep(wait)
                continue
            resp.raise_for_status()
            results = resp.json().get("results", [])
            time.sleep(delay)
            break
        except requests.HTTPError as e:
            retries += 1
            if retries >= 3:
                print(f"\n  OA API error: {e}", flush=True)
                return {}
            time.sleep(5)
        except Exception as e:
            retries += 1
            if retries >= 3:
                print(f"\n  OA API error: {e}", flush=True)
                return {}
            time.sleep(3)

    out = {}
    for item in results:
        wid     = item.get("id", "").replace("https://openalex.org/", "")
        oa      = item.get("open_access") or {}
        oa_url  = oa.get("oa_url") or ""
        if not oa_url:
            continue
        # Skip URLs from publishers that block automated downloads
        if oa_url.startswith(BLOCKED_URL_PREFIXES):
            continue
        out[wid] = oa_url
    return out


def enrich_venue(manifest_path: pathlib.Path, email: str, delay: float,
                 counters: dict) -> None:
    """Enrich one venue via OpenAlex API. Appends to urls.jsonl."""
    urls_path = manifest_path.parent / "urls.jsonl"
    venue     = manifest_path.parts[-3]

    # Load already-done work IDs and DOIs
    done_wids: set[str] = set()
    done_dois: set[str] = set()
    if urls_path.exists():
        for line in urls_path.open():
            try:
                row = json.loads(line)
                if row.get("work_id"):
                    done_wids.add(row["work_id"])
                if row.get("doi"):
                    done_dois.add(row["doi"].lower())
            except Exception:
                pass

    # Load remaining rows from non_pmc_manifest
    rows = []
    for line in manifest_path.open():
        try:
            row = json.loads(line)
        except Exception:
            continue
        wid = row.get("work_id", "")
        doi = row.get("doi", "").lower()
        if wid and wid not in done_wids and doi not in done_dois:
            rows.append(row)

    if not rows:
        return

    total = len(rows)

    with urls_path.open("a") as fh:
        for start in range(0, total, BATCH_SIZE):
            batch    = rows[start: start + BATCH_SIZE]
            work_ids = [r["work_id"] for r in batch if r.get("work_id")]

            oa_map = fetch_oa_urls(work_ids, email, delay)

            for row in batch:
                wid    = row.get("work_id", "")
                oa_url = oa_map.get(wid, "")
                if oa_url:
                    fh.write(json.dumps({
                        "doi":        row.get("doi", ""),
                        "work_id":    wid,
                        "venue_id":   row.get("venue_id", ""),
                        "venue_name": row.get("venue_name", ""),
                        "year":       row.get("year"),
                        "oa_url":     oa_url,
                    }) + "\n")
                    fh.flush()
                    counters["found"] += 1
                else:
                    counters["missing"] += 1

            counters["total"] += len(batch)
            done_so_far = start + len(batch)
            rate = counters["total"] / max(1, time.time() - counters["t0"])
            pct  = done_so_far / total * 100
            print(
                f"  [{venue:<35}] {done_so_far:>6}/{total}  "
                f"found={counters['found']:,}  missing={counters['missing']:,}  "
                f"rate={rate:.0f}/s  ({pct:.0f}%)",
                end="\r", flush=True
            )

    find_rate = (counters["found"] - counters.get("_prev_found", 0))
    print(f"\n  {venue}: {total:,} papers → "
          f"{find_rate:,} URLs found  "
          f"({find_rate/total*100:.0f}%)")
    counters["_prev_found"] = counters["found"]


def main():
    ap = argparse.ArgumentParser(
        description="Fast OpenAlex enrichment for non-PMC papers")
    ap.add_argument("--base-dir", default=str(BASE_DIR))
    ap.add_argument("--email",    default=DEFAULT_EMAIL)
    ap.add_argument("--delay",    type=float, default=DEFAULT_DELAY,
                    help="Seconds between OpenAlex API calls (default 0.12 = 8 req/s)")
    ap.add_argument("--venues",   nargs="*", default=[],
                    help="Only process these venue names (default: all remaining)")
    args = ap.parse_args()

    base  = pathlib.Path(args.base_dir)
    email = args.email
    delay = args.delay

    # Find all venues with non_pmc_manifest.jsonl
    manifests = sorted(base.glob("*/2025/non_pmc_manifest.jsonl"))
    if not manifests:
        print(f"No non_pmc_manifest.jsonl found under {base}", file=sys.stderr)
        sys.exit(1)

    if args.venues:
        manifests = [m for m in manifests if m.parts[-3] in args.venues]

    # Compute remaining (papers in non_pmc_manifest not yet in urls.jsonl)
    def remaining(mf):
        venue = mf.parts[-3]
        if venue in SKIP_VENUES:
            return -1
        m = sum(1 for _ in mf.open())
        up = mf.parent / "urls.jsonl"
        if not up.exists():
            return m
        # Count done work_ids
        done = set()
        for line in up.open():
            try:
                row = json.loads(line)
                wid = row.get("work_id") or row.get("doi", "")
                done.add(wid)
            except Exception:
                pass
        # Count rows in manifest not in done
        rem = 0
        for line in mf.open():
            try:
                row = json.loads(line)
                wid = row.get("work_id") or row.get("doi", "").lower()
                if wid not in done:
                    rem += 1
            except Exception:
                pass
        return rem

    print("Computing remaining counts…")
    venue_remaining = [(mf, remaining(mf)) for mf in manifests]
    venue_remaining = [(mf, r) for mf, r in venue_remaining if r > 0]
    # Sort largest first (tackle the big ones immediately)
    venue_remaining.sort(key=lambda x: x[1], reverse=True)

    total_rem = sum(r for _, r in venue_remaining)
    est_h = total_rem / BATCH_SIZE / (1 / delay) / 3600
    print(f"\nOpenAlex enrichment: {len(venue_remaining)} venues, "
          f"{total_rem:,} papers remaining")
    print(f"Email: {email}  delay: {delay}s  "
          f"est. time: {est_h:.1f}h  ({total_rem/BATCH_SIZE:.0f} API calls)")
    print()

    counters = {"found": 0, "missing": 0, "total": 0, "t0": time.time(),
                "_prev_found": 0}

    for i, (mf, rem) in enumerate(venue_remaining, 1):
        venue = mf.parts[-3]
        if venue in SKIP_VENUES:
            print(f"[{i}/{len(venue_remaining)}] SKIP {venue}")
            continue

        print(f"[{i}/{len(venue_remaining)}] {venue}  ({rem:,} remaining)")
        enrich_venue(mf, email, delay, counters)

    elapsed = time.time() - counters["t0"]
    print(f"\n{'='*60}")
    print(f"DONE in {elapsed/60:.1f} min")
    print(f"  URLs found:   {counters['found']:,}")
    print(f"  No URL:       {counters['missing']:,}")
    print(f"  Total tried:  {counters['total']:,}")


if __name__ == "__main__":
    main()
