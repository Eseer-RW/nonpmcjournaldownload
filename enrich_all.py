"""
enrich_all.py — single-process OpenAlex URL enrichment for ALL journals.

Reads every manifest.jsonl under BASE_DIR, queries OpenAlex at a safe
0.15s/request (≈6 req/sec), and writes urls.jsonl per venue.  Fully
resumable: already-enriched DOIs are skipped.

Run ONCE before starting any general_downloader with --download-only.

Usage:
    python3 enrich_all.py [--email you@example.com] [--base-dir /path]
"""

import argparse, json, pathlib, sys, time
import requests

OA_API_URL    = "https://api.openalex.org/works"
OA_BATCH_SIZE = 50
OA_DELAY      = 0.15      # single process → 6-7 req/sec — well within polite pool
RETRY_WAIT    = 60        # on 429, wait 60s and retry once

BASE_DIR      = pathlib.Path("/home/rwang/journal_downloads")
DEFAULT_EMAIL = "rwang@university.edu"

# These have dedicated downloaders or are already complete — skip enrichment
SKIP_VENUES = {
    "frontiers",   # frontiers_downloader.py running, DO NOT touch
    "plos_one",    # plos_one_downloader.py — fully done (19,600 JATS XML files)
    "nature_comms",# already 100% enriched (12,079/12,079 urls) and downloaded
}

# ─────────────────────────────────────────────────────────────────────────────

def enrich_venue(manifest_path: pathlib.Path, email: str, counters: dict):
    """Enrich one venue's manifest.jsonl → urls.jsonl (append, resumable)."""
    urls_path = manifest_path.parent / "urls.jsonl"

    # Load already-done DOIs
    done_dois: set[str] = set()
    if urls_path.exists():
        for line in urls_path.open():
            try:
                done_dois.add(json.loads(line)["doi"])
            except Exception:
                pass

    # Load remaining rows
    rows = []
    for line in manifest_path.open():
        try:
            row = json.loads(line)
        except Exception:
            continue
        if row.get("doi") not in done_dois:
            rows.append(row)

    if not rows:
        return  # fully enriched already

    venue_name = manifest_path.parts[-3]  # …/journal_name/2025/manifest.jsonl
    total = len(rows)

    with urls_path.open("a") as fh:
        idx = 0
        while idx < len(rows):
            batch    = rows[idx: idx + OA_BATCH_SIZE]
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

            # Retry loop (handles 429)
            retries = 0
            while True:
                try:
                    resp = requests.get(OA_API_URL, params=params, timeout=30)
                    if resp.status_code == 429:
                        wait = int(resp.headers.get("Retry-After", RETRY_WAIT))
                        print(f"\n  429 — waiting {wait}s…", flush=True)
                        time.sleep(wait)
                        continue
                    resp.raise_for_status()
                    api_results = resp.json().get("results", [])
                    break
                except requests.HTTPError as e:
                    retries += 1
                    if retries >= 3:
                        print(f"\n  Batch {idx} failed after 3 retries: {e}. Skipping.")
                        api_results = []
                        break
                    time.sleep(10)
                except Exception as e:
                    retries += 1
                    if retries >= 3:
                        print(f"\n  Batch {idx} error after 3 retries: {e}. Skipping.")
                        api_results = []
                        break
                    time.sleep(5)

            # Build map: work_id → oa_url
            oa_map: dict[str, str] = {}
            for item in api_results:
                wid = item.get("id", "").replace("https://openalex.org/", "")
                url = (item.get("open_access") or {}).get("oa_url") or ""
                if url:
                    oa_map[wid] = url

            for row in batch:
                wid    = row.get("work_id", "")
                oa_url = oa_map.get(wid, "")
                if oa_url:
                    fh.write(json.dumps({
                        "doi":        row["doi"],
                        "work_id":    wid,
                        "venue_id":   row.get("venue_id", ""),
                        "venue_name": row.get("venue_name", ""),
                        "year":       row.get("year"),
                        "oa_url":     oa_url,
                    }) + "\n")
                    counters["found"] += 1
                    fh.flush()
                else:
                    counters["missing"] += 1

            idx += len(batch)
            counters["batches"] += 1
            done_pct = (idx / total * 100) if total else 100
            print(
                f"  [{venue_name:<35}] {idx:>6}/{total:<6}  "
                f"total_found={counters['found']:,}  "
                f"batches={counters['batches']:,}",
                end="\r", flush=True
            )
            time.sleep(OA_DELAY)

    return


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--email",    default=DEFAULT_EMAIL)
    ap.add_argument("--base-dir", default=str(BASE_DIR))
    args = ap.parse_args()

    base    = pathlib.Path(args.base_dir)
    email   = args.email
    manifests = sorted(base.glob("*/2025/manifest.jsonl"))

    if not manifests:
        print(f"No manifest.jsonl files found under {base}", file=sys.stderr)
        sys.exit(1)

    print(f"Found {len(manifests)} venue manifests under {base}")
    print(f"Using email: {email}  |  delay: {OA_DELAY}s/batch  |  batch: {OA_BATCH_SIZE}")
    print()

    counters = {"found": 0, "missing": 0, "batches": 0}
    t0 = time.time()

    for i, manifest_path in enumerate(manifests, 1):
        venue = manifest_path.parts[-3]
        if venue in SKIP_VENUES:
            print(f"\n[{i}/{len(manifests)}] SKIP {venue}  (dedicated downloader or already done)")
            continue
        urls_path = manifest_path.parent / "urls.jsonl"

        # Quick check: already fully done?
        manifest_lines = sum(1 for _ in manifest_path.open())
        done_lines = sum(1 for _ in urls_path.open()) if urls_path.exists() else 0
        # Note: done_lines may be less than manifest_lines because some papers
        # have no OA URL — we consider it done if urls file was created and
        # we've actually gone through all batches. We'll track this via the
        # enrich function's row-skipping logic.

        print(f"\n[{i}/{len(manifests)}] {venue}  ({manifest_lines:,} papers, "
              f"{done_lines:,} already enriched)")

        enrich_venue(manifest_path, email, counters)

    elapsed = time.time() - t0
    print(f"\n\n{'='*60}")
    print(f"ALL DONE in {elapsed/60:.1f} min")
    print(f"  URLs found:   {counters['found']:,}")
    print(f"  No URL found: {counters['missing']:,}")
    print(f"  API batches:  {counters['batches']:,}")
    print(f"\nNow restart each journal downloader with --download-only")


if __name__ == "__main__":
    main()
