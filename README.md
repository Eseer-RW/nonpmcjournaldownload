# Non-PMC Journal PDF Corpus

A pipeline for building a large-scale open-access PDF corpus from high-impact journals not covered by PubMed Central (PMC). Designed to complement PMC-based NLP corpora with papers from engineering, computer science, chemistry, multidisciplinary science, and high-volume clinical journals.

## Corpus Statistics

| Metric | Value |
|--------|-------|
| **Total PDFs downloaded** | 228,980 |
| **Total disk size** | ~858 GB |
| **Journals covered** | 39 |
| **Source papers in manifests** | 633,217 |
| **Coverage** | ~36% OA PDF download rate (remainder paywalled or HTML-only) |

### Top journals by PDF count

| Journal | Manifest papers | PDFs downloaded |
|---------|----------------:|----------------:|
| Frontiers (all titles) | 157,686 | 83,644 |
| Scientific Reports | 47,563 | 24,153 |
| Applied Sciences (MDPI) | 21,412 | 17,090 |
| Medicine (Wolters Kluwer) | 87,944 | 17,079 |
| Sustainability (MDPI) | 18,790 | 14,815 |
| Mathematics (MDPI) | 20,583 | 11,658 |
| Nature Communications | 12,079 | 11,005 |
| Materials (MDPI) | 54,446 | 10,735 |
| Electronics (MDPI) | 11,235 | 7,439 |
| Energies (MDPI) | 6,573 | 6,154 |
| Remote Sensing (MDPI) | 8,953 | 5,085 |
| BMC Public Health | 4,454 | 3,958 |

## Pipeline Overview

```
OpenAlex API
     │
     ▼
filter_non_pmc.py       ← identify papers NOT already in local PMC corpus
     │                     (queries local pubmedDocs Solr index)
     ▼
enrich_all.py           ← fetch OA URLs from OpenAlex for each paper
enrich_unpaywall.py     ← supplement missing URLs via Unpaywall API
     │
     ▼
download_non_pmc.py     ← multi-threaded PDF downloader
  ├── general_downloader.py      (most journals)
  ├── plos_downloader.py         (PLOS ONE — uses printable endpoint)
  └── frontiers_downloader.py    (Frontiers — uses CDN direct links)
```

## Scripts

### `filter_non_pmc.py`
Queries a local Solr index of PubMed Central to identify which papers in each journal manifest are NOT already in PMC. Writes `non_pmc_manifest.jsonl` and `pmc_manifest.jsonl` per venue.

```bash
python3 filter_non_pmc.py [--base-dir /path/to/downloads] [--batch-size 100]
```

**Requires:** Local Solr instance with PMC documents indexed at `http://galaxy:8983/solr/pubmedDocs/`.

### `enrich_all.py`
Batch-enriches all venue manifests with open-access URLs from the OpenAlex API. Fully resumable — skips DOIs already present in `urls.jsonl`. Stays within OpenAlex's polite pool limit (~6 req/s).

```bash
python3 enrich_all.py [--email you@institution.edu] [--base-dir /path]
```

### `enrich_unpaywall.py`
Supplements OpenAlex-missing URLs with Unpaywall API lookups. Run after `enrich_all.py` to improve coverage.

```bash
python3 enrich_unpaywall.py [--email you@institution.edu] [--base-dir /path]
```

### `download_non_pmc.py`
Main parallel downloader. Features:
- Multi-threaded (configurable `--workers`)
- MDPI CDN fallback: automatically routes MDPI papers to `res.mdpi.com` when the main site rate-limits (403)
- Resumable: skips files that already exist
- Per-venue failure logs (`failed_non_pmc.txt`)

```bash
python3 download_non_pmc.py [--workers 4] [--venue ieee_access] [--year 2025]
```

### `general_downloader.py`
General-purpose downloader for a single venue. Used for initial runs before `download_non_pmc.py` was the primary tool.

### `plos_downloader.py`
PLOS ONE–specific downloader. Uses the `?type=printable` endpoint to get PDFs directly instead of HTML landing pages.

### `frontiers_downloader.py`
Frontiers-specific downloader. Constructs direct CDN PDF URLs from DOIs, bypassing landing pages.

### `loop_download.sh`
Shell wrapper that re-runs `download_non_pmc.py` every 3 hours, picking up newly-enriched venues automatically. Stops when enrichment finishes.

```bash
nohup bash loop_download.sh &
```

## Directory Structure

```
journal_downloads/
├── {venue_slug}/
│   └── 2025/
│       ├── manifest.jsonl          # all papers for this journal (from OpenAlex)
│       ├── non_pmc_manifest.jsonl  # papers not in local PMC corpus
│       ├── pmc_manifest.jsonl      # papers already in PMC (skip)
│       ├── urls.jsonl              # enriched OA URLs
│       ├── failed_non_pmc.txt      # download failures
│       └── {venue_slug}/
│           └── {doi_stem}.pdf      # downloaded PDFs
```

**JSONL field schema (`manifest.jsonl`):**
```json
{"doi": "10.3390/en18010140", "work_id": "W4408271234", "venue_id": "S196734849",
 "venue_name": "Energies", "year": 2025, "cited_by_count": 3}
```

## Journal Selection

Journals were selected from OpenAlex as the top 10% by citation impact that are **not** covered by PubMed Central. This targets:
- High-volume MDPI journals (Applied Sciences, Sustainability, Mathematics, etc.)
- Nature Publishing Group OA titles (Scientific Reports, Nature Communications)
- Frontiers Research Foundation journals
- High-impact clinical OA journals (Medicine, BMC Public Health)
- Engineering and CS journals (IEEE Access, Electronics, Remote Sensing)

## Known Limitations

- **~64% of manifest papers could not be downloaded** — most failures are paywalled Wiley/Oxford/Elsevier content where no OA version exists. These are logged in `failed_non_pmc.txt` per venue.
- **HTML fallbacks:** some venues return HTML article pages instead of PDFs; the downloader logs these but does not include them in the PDF count.
- **Frontiers rate limiting:** Frontiers CDN requires a custom downloader (`frontiers_downloader.py`) and still experiences occasional throttling.

## Requirements

```
requests>=2.28
```

**External dependencies:**
- OpenAlex API (free, polite-pool key via `mailto` param)
- Unpaywall API (free with institutional email)
- Local Solr with PubMed Central index (for `filter_non_pmc.py`)
