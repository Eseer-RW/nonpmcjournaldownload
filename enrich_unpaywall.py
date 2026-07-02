"""
enrich_unpaywall.py — single-process Unpaywall URL enrichment for all journals.

Uses the Unpaywall API (1 req/DOI) instead of OpenAlex (50 DOIs/req).
More permissive rate limits; different service from OpenAlex so not affected
by our OpenAlex IP ban.

Fully resumable: skips DOIs already present in urls.jsonl.
Processes venues in descending order of remaining papers (largest first).

Usage:
    python3 enrich_unpaywall.py [--email you@edu] [--base-dir /path] [--delay 0.3]
    python3 enrich_unpaywall.py --use-non-pmc   # read non_pmc_manifest.jsonl instead of manifest.jsonl
"""

import argparse, json, pathlib, sys, time
import requests

UNPAYWALL_URL = "https://api.unpaywall.org/v2"
DEFAULT_DELAY = 0.3        # 3–4 req/sec — well within Unpaywall polite pool
RETRY_WAIT    = 30
BASE_DIR      = pathlib.Path("/home/rwang/journal_downloads")
DEFAULT_EMAIL = "rwang@university.edu"

SKIP_VENUES = {
    "frontiers",    # dedicated downloader
    "plos_one",     # fully done
    "nature_comms", # fully done
    # ieee_access: re-enabled — we now prefer repository (arXiv/HAL) over publisher URLs
}

# For these publishers, the publisher URL always returns 403/418.
# Prefer any repository copy (arXiv, HAL, OSTI, etc.) instead.
PREFER_REPO_DOI_PREFIXES = (
    "10.1109/",   # IEEE — blocks with HTTP 418
    "10.1016/",   # Elsevier — blocks with HTTP 403
    "10.1021/",   # ACS — blocks with HTTP 403
    "10.1001/",   # AMA / JAMA — blocks with HTTP 403
    "10.1073/",   # PNAS — blocks with HTTP 403
    "10.1126/",   # AAAS / Science — blocks with HTTP 403
    "10.1364/",   # Optica — only DOI redirects, no direct PDF
)


def enrich_venue(manifest_path: pathlib.Path, email: str, delay: float,
                 counters: dict):
    """Enrich one venue via Unpaywall. Appends to urls.jsonl.

    manifest_path may point to either manifest.jsonl or non_pmc_manifest.jsonl;
    both produce output in the same urls.jsonl for the venue.
    """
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
        doi = row.get("doi", "")
        if doi and doi not in done_dois:
            rows.append(row)

    if not rows:
        return

    venue = manifest_path.parts[-3]
    total = len(rows)

    with urls_path.open("a") as fh:
        for idx, row in enumerate(rows):
            doi = row.get("doi", "")
            if not doi:
                counters["missing"] += 1
                continue

            # Unpaywall API: one request per DOI
            retries = 0
            oa_url = None
            while True:
                try:
                    resp = requests.get(
                        f"{UNPAYWALL_URL}/{doi}",
                        params={"email": email},
                        timeout=15
                    )
                    if resp.status_code == 404:
                        break  # DOI not in Unpaywall
                    if resp.status_code == 429:
                        wait = int(resp.headers.get("Retry-After", RETRY_WAIT))
                        print(f"\n  Unpaywall 429 — waiting {wait}s…", flush=True)
                        time.sleep(wait)
                        continue
                    resp.raise_for_status()
                    data = resp.json()
                    all_locs = data.get("oa_locations") or []

                    # For blocked publishers, prefer a repository copy
                    if doi.startswith(PREFER_REPO_DOI_PREFIXES):
                        repo_locs = [
                            l for l in all_locs
                            if l.get("host_type") == "repository"
                            and (l.get("url_for_pdf") or l.get("url"))
                            # Prefer arXiv, then other repos; skip DOAJ (403)
                            and "doaj.org" not in (l.get("url_for_pdf") or l.get("url", ""))
                        ]
                        # Sort: prefer arXiv first
                        repo_locs.sort(
                            key=lambda l: 0 if "arxiv" in (l.get("url_for_pdf") or "") else 1
                        )
                        if repo_locs:
                            best = repo_locs[0]
                            oa_url = best.get("url_for_pdf") or best.get("url") or None
                        else:
                            oa_url = None  # no usable repo copy, skip
                    else:
                        loc = data.get("best_oa_location") or {}
                        oa_url = loc.get("url_for_pdf") or loc.get("url") or None
                    break
                except requests.HTTPError as e:
                    retries += 1
                    if retries >= 3:
                        break
                    time.sleep(5)
                except Exception as e:
                    retries += 1
                    if retries >= 3:
                        break
                    time.sleep(3)

            if oa_url:
                fh.write(json.dumps({
                    "doi":        doi,
                    "work_id":    row.get("work_id", ""),
                    "venue_id":   row.get("venue_id", ""),
                    "venue_name": row.get("venue_name", ""),
                    "year":       row.get("year"),
                    "oa_url":     oa_url,
                }) + "\n")
                fh.flush()
                counters["found"] += 1
            else:
                counters["missing"] += 1

            counters["total"] += 1
            if counters["total"] % 100 == 0:
                rate = counters["total"] / max(1, time.time() - counters["t0"])
                print(
                    f"  [{venue:<30}] {idx+1:>6}/{total:<6}  "
                    f"found={counters['found']:,}  "
                    f"missing={counters['missing']:,}  "
                    f"rate={rate:.1f}/s",
                    end="\r", flush=True
                )

            time.sleep(delay)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--email",       default=DEFAULT_EMAIL)
    ap.add_argument("--base-dir",    default=str(BASE_DIR))
    ap.add_argument("--delay",       type=float, default=DEFAULT_DELAY,
                    help="Seconds between Unpaywall requests (default 0.3)")
    ap.add_argument("--use-non-pmc", action="store_true",
                    help="Read non_pmc_manifest.jsonl instead of manifest.jsonl")
    args = ap.parse_args()

    base  = pathlib.Path(args.base_dir)
    email = args.email
    delay = args.delay
    manifest_name = "non_pmc_manifest.jsonl" if args.use_non_pmc else "manifest.jsonl"

    manifests = sorted(base.glob(f"*/2025/{manifest_name}"))
    if not manifests:
        print(f"No {manifest_name} found under {base}", file=sys.stderr)
        sys.exit(1)

    # Sort by remaining work ASCENDING (small journals first → downloads start sooner)
    def remaining(mf):
        venue = mf.parts[-3]
        if venue in SKIP_VENUES:
            return 0
        m = sum(1 for _ in mf.open())
        urls_path = mf.parent / "urls.jsonl"
        u = sum(1 for _ in urls_path.open()) if urls_path.exists() else 0
        return max(0, m - u)

    manifests_sorted = sorted(manifests, key=remaining, reverse=False)

    total_remaining = sum(remaining(mf) for mf in manifests_sorted)
    mode_label = " [non-PMC only]" if args.use_non_pmc else ""
    print(f"Unpaywall enrichment{mode_label}: {len(manifests_sorted)} venues, "
          f"{total_remaining:,} papers remaining")
    print(f"Email: {email}  delay: {delay}s  "
          f"est. time: {total_remaining * delay / 3600:.1f}h")
    print()

    counters = {"found": 0, "missing": 0, "total": 0, "t0": time.time()}

    for i, mf in enumerate(manifests_sorted, 1):
        venue = mf.parts[-3]
        if venue in SKIP_VENUES:
            print(f"[{i}/{len(manifests_sorted)}] SKIP {venue}")
            continue

        urls_path = mf.parent / "urls.jsonl"
        m = sum(1 for _ in mf.open())
        u = sum(1 for _ in urls_path.open()) if urls_path.exists() else 0
        rem = max(0, m - u)
        if rem == 0:
            print(f"\n[{i}/{len(manifests_sorted)}] DONE {venue} ({u:,} urls)")
            continue

        print(f"\n[{i}/{len(manifests_sorted)}] {venue}  "
              f"({rem:,} remaining / {m:,} total)")

        enrich_venue(mf, email, delay, counters)

    elapsed = time.time() - counters["t0"]
    print(f"\n\n{'='*60}")
    print(f"DONE in {elapsed/3600:.2f}h")
    print(f"  URLs found:   {counters['found']:,}")
    print(f"  No URL:       {counters['missing']:,}")
    print(f"  Total tried:  {counters['total']:,}")


if __name__ == "__main__":
    main()
