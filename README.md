# Research Paper Monitor — arXiv + PubMed Unified Search & Only-New Alerts

Monitor research papers with **official, key-free public APIs only**: the arXiv Atom API and NCBI PubMed E-utilities. Every paper comes back in one normalized schema, with topic, author, arXiv-category, MeSH and date filters, **cross-source de-duplication** (DOI / arXiv ID / PMID / title) and **incremental "only new" monitoring** for scheduled runs.

No login, no cookies, no API key, no proxy, no HTML scraping, no paid data provider.

## Why this Actor?

Most academic Actors on the Store cover a single source (arXiv only or PubMed only), or wrap several scholarly APIs inside a generic MCP tool server. This Actor is built for **monitoring**:

1. **arXiv + PubMed in one run** — the official arXiv Atom API (`export.arxiv.org/api/query`: topic, author, category, submitted-date window) and NCBI PubMed E-utilities (`esearch` + `efetch`: topic with automatic term mapping, author, MeSH, publication-date window, full abstracts, MeSH terms, publication types).
2. **One normalized schema (24 fields)** — id, sources, title, abstract, authors, journal, DOI, arXiv ID, PMID, PMCID, categories, MeSH terms, keywords, publication types, dates, links.
3. **Cross-source de-duplication** — a paper that appears on both arXiv and PubMed (same DOI, arXiv ID, PMID or normalized title) is merged into **one record** with `sources: ["arxiv","pubmed"]` and all identifiers filled in.
4. **Filters at collection time** — topic queries, authors, arXiv categories (`cs.AI`, `cs.LG`, ...), PubMed MeSH terms, lookback window or explicit `since`/`until`, plus client-side include/exclude keywords on title, abstract, authors, MeSH, categories and journal.
5. **Incremental monitoring (`onlyNew`)** — remembers every DOI / arXiv ID / PMID / title key it has delivered (named key-value store `research-paper-monitor-state`) and on the next scheduled run pushes **only fresh papers**.
6. **Stays polite and resilient** — honors the arXiv rate limit (one request every 3 s) and the NCBI limit (≤3 requests/second without a key; 0.4 s pause), retries 429/5xx with exponential backoff (`Retry-After` honored), and isolates source failures: if arXiv fails, PubMed still delivers (and vice versa).

## Input

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `sources` | string[] | `["arxiv","pubmed"]` | `arxiv` and/or `pubmed` |
| `searchQueries` | string[] | `[]` | Topic queries, e.g. `["large language model","CRISPR"]` (arXiv `all:"..."`, PubMed `(...)`). Multiple queries are merged and de-duplicated |
| `authors` | string[] | `[]` | Author names (OR across entries). arXiv `au:"Name"`, PubMed `"Name"[Author]` |
| `arxivCategories` | string[] | `[]` | arXiv category codes, e.g. `["cs.AI","cs.LG"]` (OR across entries; arXiv source only) |
| `pubmedMeSH` | string[] | `[]` | PubMed MeSH terms, e.g. `["Large Language Models","Neoplasms"]` (OR across entries; PubMed source only) |
| `keywords` | string[] | `[]` | Case-insensitive include filter on the full record (title, abstract, authors, journal, MeSH, categories, keywords, DOI); kept when ANY matches |
| `excludeKeywords` | string[] | `[]` | Drop a record when ANY matches the same text |
| `lookbackHours` | integer | `168` | Only papers published within this many hours from now (1–8760). Applied server-side too |
| `since` | string | – | Explicit start date (`YYYY-MM-DD` or ISO 8601, UTC); overrides `lookbackHours` |
| `until` | string | – | Explicit end date; defaults to now |
| `maxItemsPerSource` | integer | `100` | Cap on raw papers pulled per source before de-duplication and filters (1–1000) |
| `onlyNew` | boolean | `false` | Emit only papers not delivered by a previous run |
| `requestDelaySecs` | number | `0.4` | Base pause between API calls. The Actor still keeps ≥3 s between arXiv requests and ≥0.4 s between PubMed requests |

### Example inputs

**Daily AI preprints from arXiv (new since last run):**
```json
{
  "sources": ["arxiv"],
  "searchQueries": ["large language model", "agent"],
  "arxivCategories": ["cs.AI", "cs.CL", "cs.LG"],
  "lookbackHours": 48,
  "maxItemsPerSource": 100,
  "onlyNew": true
}
```

**Biomedical literature watch (PubMed MeSH + keyword filter):**
```json
{
  "sources": ["pubmed"],
  "searchQueries": ["large language model"],
  "pubmedMeSH": ["Large Language Models"],
  "keywords": ["clinical"],
  "excludeKeywords": ["review"],
  "lookbackHours": 168,
  "onlyNew": true
}
```

**Unified topic monitor across both databases:**
```json
{
  "sources": ["arxiv", "pubmed"],
  "searchQueries": ["RiboLoop"],
  "lookbackHours": 720,
  "maxItemsPerSource": 50,
  "onlyNew": true
}
```

**Author watch (last 30 days):**
```json
{
  "sources": ["pubmed"],
  "authors": ["Topol EJ"],
  "lookbackHours": 720,
  "maxItemsPerSource": 50
}
```

**Newest cs.LG preprints, no topic query:**
```json
{
  "sources": ["arxiv"],
  "arxivCategories": ["cs.LG"],
  "lookbackHours": 24,
  "maxItemsPerSource": 100
}
```

## Output

Every unique paper is one dataset row (24 fields):

| Field | Example |
| --- | --- |
| `id` | `doi:10.1080/10872981.2026.2697098`, `arxiv:2612.12434`, or `pubmed:43200908` (DOI > arXiv ID > PMID priority) |
| `source` | Primary source first seen: `arxiv` or `pubmed` |
| `sources` | `["arxiv","pubmed"]` when the paper was found in both (merged duplicate) |
| `title` | `RiboLoop: A parameter-efficient and interpretable RNA foundation Model.` |
| `abstract` | abstract text (PubMed structured abstracts keep labels, e.g. `BACKGROUND: ...`) |
| `authors` | `["Jiahao Zhang", "Shiyu Jiang", ...]` |
| `journal` | journal name (PubMed Journal Title; arXiv `journal_ref` when supplied) |
| `doi` | normalized lowercase DOI, or `""` |
| `arxiv_id` | `2612.12434` (no version suffix), or `""` |
| `pmid` | `43200908`, or `""` |
| `pmcid` | `PMC13872575`, or `""` |
| `categories` | arXiv categories, primary first: `["q-bio.BM","cs.AI","cs.LG"]` |
| `mesh_terms` | PubMed MeSH descriptors, e.g. `["Large Language Models","Humans"]` |
| `keywords` | PubMed author keywords |
| `publication_types` | PubMed publication types, e.g. `["Journal Article","Preprint"]` |
| `published_at`, `published_ts` | ISO 8601 UTC and Unix timestamp (arXiv submitted date; PubMed electronic ArticleDate, else journal issue date) |
| `updated_at` | last update (arXiv updated date / PubMed DateRevised) |
| `url` | primary page URL (arXiv abstract page or PubMed record page) |
| `arxiv_url` | `https://arxiv.org/abs/<arxiv_id>` (or `""`) |
| `pubmed_url` | `https://pubmed.ncbi.nlm.nih.gov/<pmid>/` (or `""`) |
| `pdf_url` | `https://arxiv.org/pdf/<arxiv_id>` (or `""`) |
| `matched_keyword` | client-side include keyword that matched, or the topic query that returned the paper |
| `collected_at` | ISO 8601 UTC |

### How de-duplication works

- Keys checked for every paper: `doi:<doi>`, `arxiv:<arxiv_id>`, `pmid:<pmid>`, and `title:<normalized title>` (titles of 20+ normalized characters).
- When two records share any key (including a transitive bridge), they are merged into one: `sources` becomes the union (e.g. `["arxiv","pubmed"]`), missing identifiers/links are filled, the longer abstract/title and author list wins, lists (categories, MeSH, keywords, publication types) are united, and the earliest publication date is kept.
- PubMed preprint records carry the arXiv ID in `ELocationID`/`pii` (e.g. `arXiv:2612.12434v1`); the Actor extracts it, so arXiv + PubMed preprints merge even without a DOI.

### Only-new state

With `onlyNew: true` the Actor stores every delivered paper's keys in the named key-value store `research-paper-monitor-state` (record `RESEARCH_PAPER_MONITOR_STATE`, `seen_keys` capped at 80,000 keys). Because the keys include DOI, arXiv ID, PMID and title, a paper is still recognized as "already delivered" if a later run sees it through a different identifier or source.

## Data sources & limits

| Source | Endpoint | Auth | Notes |
| --- | --- | --- | --- |
| arXiv Atom API | `https://export.arxiv.org/api/query` | none | Official arXiv API. Rate limit: at most 1 request every 3 seconds (enforced). Metadata is CC0. |
| PubMed E-utilities esearch | `https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi` | none | Official NCBI E-utilities. ≤3 requests/second without an API key (Actor keeps 0.4 s minimum). |
| PubMed E-utilities efetch | `https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi` | none | Full PubMed XML records (abstract, authors, MeSH, keywords, publication types, IDs). |

- This Actor is **not affiliated with or endorsed by arXiv or the U.S. National Library of Medicine (PubMed/NCBI)**. Always confirm critical decisions on the original paper page.
- arXiv volume (measured 2026-12-22): `cat:cs.AI` has 221,201 papers in total; 900 new submissions in a 24-hour window; `cat:cs.LG` 94 new in 24 hours.
- PubMed volume (measured 2026-12-22): "large language model" mapped to 139 records in the last 7 days; `Neoplasms[MeSH Terms]` 756 in 7 days; 149 PubMed records in 60 days mention arXiv (the overlap that de-duplication handles).
- `maxItemsPerSource` is capped at 1,000 per run per source (newest first); use narrower `lookbackHours`, categories or MeSH terms to focus.
- `published_at` uses the arXiv submission date, or for PubMed the electronic `ArticleDate` if present, else the journal issue date (day 1 when only year/month exist).
- 4xx errors other than 429 skip that request; 429/5xx are retried up to 4 times with exponential backoff and `Retry-After` support; a failing source never stops the other source.

## Use cases

- **Researchers / academics** — daily "new in my category / my references" alerts from arXiv, or new papers citing your MeSH topic from PubMed.
- **AI & biotech product teams** — track new methods (RAG, protein language models, LLM clinical evaluations) from both preprints and peer-reviewed literature in one schema.
- **Medical affairs / pharma monitoring** — MeSH-scoped PubMed watch with include/exclude keywords; `onlyNew` keeps daily cost small.
- **RAG / knowledge pipelines** — scheduled incremental pulls of de-duplicated paper metadata (title, abstract, authors, DOI, arXiv ID, PMID) into a vector store or data warehouse.
- **Newsletter / digest builders** — one call returns this week's papers with canonical links (arXiv abstract + PDF + PubMed record).

## Pricing (suggested PAY_PER_EVENT)

- `apify-actor-start`: $0.003 per run
- `apify-default-dataset-item`: $0.001 per paper delivered (merged cross-source duplicates count as one paper)

A 100-paper run costs about $0.103. A daily `onlyNew` schedule delivering 20 fresh papers costs roughly $0.023 per day. No charge for records filtered out or already seen. (Competitor benchmarks: arXiv search $1/1K, PubMed search $2.20/1K.)

## Local development

```bash
pip install -r requirements.txt
python3 tests/test_actor.py     # live end-to-end tests (9 scenarios) -> test_results/
```

The Actor entry point is `python -m src`; local runs use `APIFY_LOCAL_STORAGE_DIR` with `INPUT.json` in `key_value_stores/default/`. All test scenarios call the real public arXiv and PubMed APIs.
