"""
filter_non_pmc.py — for every manifest.jsonl under BASE_DIR, query the
local pubmedDocs Solr to find which papers are already in PubMed Central.

Writes two files per venue:
  non_pmc_manifest.jsonl  — papers NOT in PMC (we need to download these)
  pmc_manifest.jsonl      — papers IN PMC (user already has them)

Usage:
    python3 filter_non_pmc.py [--base-dir /path] [--batch-size 100]
"""

import argparse, json, pathlib, sys, time, urllib.parse, urllib.request

PUBMED_SOLR  = "http://galaxy:8983/solr/pubmedDocs/select"
BASE_DIR     = pathlib.Path("/home/rwang/journal_downloads")
BATCH_SIZE   = 100   # DOIs per Solr request

SKIP_VENUES = {"frontiers", "plos_one", "nature_comms"}  # handled separately


def solr_get(params: dict) -> dict:
    qs  = urllib.parse.urlencode(params, doseq=True)
    url = f"{PUBMED_SOLR}?{qs}"
    with urllib.request.urlopen(url, timeout=30) as r:
        return json.loads(r.read())


def get_pmc_ids_for_dois(dois: list[str]) -> dict[str, str]:
    """
    Batch-query pubmedDocs Solr for a list of DOIs.
    Returns {doi_lower: pmcid} for papers that ARE in PMC.
    """
    if not dois:
        return {}

    # Solr needs special chars escaped in the DOI value; use phrase queries
    escaped = [f'"{doi}"' for doi in dois]
    doi_q   = " OR ".join(escaped)

    try:
        data = solr_get({
            "q":    f"doi:({doi_q})",
            "fl":   "doi,pmc",
            "rows": str(len(dois) + 10),
            "wt":   "json",
        })
    except Exception as e:
        print(f"\n  Solr error: {e}", flush=True)
        return {}

    result = {}
    for doc in data["response"]["docs"]:
        raw_doi = doc.get("doi", "")
        pmc     = doc.get("pmc", "")
        if raw_doi and pmc:
            result[raw_doi.lower()] = pmc
    return result


def filter_venue(manifest_path: pathlib.Path, batch_size: int) -> dict:
    venue      = manifest_path.parts[-3]
    non_pmc_path = manifest_path.parent / "non_pmc_manifest.jsonl"
    pmc_path     = manifest_path.parent / "pmc_manifest.jsonl"

    if non_pmc_path.exists() and pmc_path.exists():
        n_non = sum(1 for _ in non_pmc_path.open())
        n_pmc = sum(1 for _ in pmc_path.open())
        print(f"  DONE (cached): {n_non:,} non-PMC, {n_pmc:,} in PMC")
        return {"non_pmc": n_non, "pmc": n_pmc, "total": n_non + n_pmc}

    rows = []
    for line in manifest_path.open():
        try:
            rows.append(json.loads(line))
        except Exception:
            pass

    total    = len(rows)
    in_pmc   = 0
    not_pmc  = 0

    with non_pmc_path.open("w") as fh_non, pmc_path.open("w") as fh_pmc:
        for start in range(0, len(rows), batch_size):
            batch = rows[start: start + batch_size]
            dois  = [r["doi"] for r in batch if r.get("doi")]

            pmc_map = get_pmc_ids_for_dois(dois)  # doi_lower → pmcid

            for row in batch:
                doi_l  = row.get("doi", "").lower()
                pmcid  = pmc_map.get(doi_l, "")
                if pmcid:
                    row["pmcid"] = pmcid
                    fh_pmc.write(json.dumps(row) + "\n")
                    in_pmc += 1
                else:
                    fh_non.write(json.dumps(row) + "\n")
                    not_pmc += 1

            pct = (start + len(batch)) / total * 100
            print(
                f"  {start + len(batch):>6}/{total}  "
                f"in_pmc={in_pmc:,}  not_pmc={not_pmc:,}  ({pct:.0f}%)",
                end="\r", flush=True
            )

    print(f"  {total:,} total → {not_pmc:,} non-PMC  |  {in_pmc:,} in PMC "
          f"({in_pmc/total*100:.0f}%)")
    return {"non_pmc": not_pmc, "pmc": in_pmc, "total": total}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-dir",   default=str(BASE_DIR))
    ap.add_argument("--batch-size", type=int, default=BATCH_SIZE)
    args = ap.parse_args()

    base       = pathlib.Path(args.base_dir)
    manifests  = sorted(base.glob("*/2025/manifest.jsonl"))

    if not manifests:
        print(f"No manifests under {base}", file=sys.stderr)
        sys.exit(1)

    print(f"PMC filter: {len(manifests)} venues, batch_size={args.batch_size}")
    print()

    grand = {"non_pmc": 0, "pmc": 0, "total": 0}
    t0    = time.time()

    for i, mf in enumerate(manifests, 1):
        venue = mf.parts[-3]
        n     = sum(1 for _ in mf.open())
        print(f"[{i}/{len(manifests)}] {venue}  ({n:,} papers)")

        if venue in SKIP_VENUES:
            print("  SKIP (dedicated downloader)")
            continue

        stats = filter_venue(mf, args.batch_size)
        for k in grand:
            grand[k] += stats.get(k, 0)

    elapsed = time.time() - t0
    print(f"\n{'='*60}")
    print(f"DONE in {elapsed/60:.1f} min")
    print(f"  Total papers:    {grand['total']:,}")
    print(f"  Already in PMC:  {grand['pmc']:,}  (skip — user has these)")
    print(f"  NOT in PMC:      {grand['non_pmc']:,}  (need to download)")
    print()
    print("Next: run enrich_unpaywall.py --use-non-pmc to enrich only non-PMC papers")


if __name__ == "__main__":
    main()
