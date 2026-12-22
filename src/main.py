"""Research Paper Monitor — arXiv + PubMed unified search & monitoring Actor.

Collects scholarly papers from **official, public, key-free APIs only**:

  * arXiv Atom API          https://export.arxiv.org/api/query
      search by keyword / author / category / submitted date window
  * NCBI PubMed E-utilities https://eutils.ncbi.nlm.nih.gov/entrez/eutils/
      esearch (query, author, MeSH, publication-date window) + efetch (XML)

No login, no API key, no cookies, no scraping of HTML pages.

Every paper is normalized into one flat record (id, source(s), title, abstract,
authors, journal, DOI, arXiv ID, PMID, PMCID, categories, MeSH terms, keywords,
publication types, dates, links), de-duplicated across sources by DOI / arXiv ID
/ PMID / normalized title, filtered by date, keywords, authors, arXiv categories
and MeSH terms, pushed to the default dataset, and — with `onlyNew` enabled —
only fresh papers are emitted on the next scheduled run (state kept in the named
key-value store `research-paper-monitor-state`).

Rate limits are respected inside the Actor:
  * arXiv  — at most one request every 3 seconds (arXiv API Terms of Use)
  * PubMed — at most 3 requests/second without an API key (default 0.4 s pause)
429 / 5xx responses are retried with exponential backoff (Retry-After honored).
"""

from __future__ import annotations

import asyncio
import calendar
import json
import os
import re
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlparse

import httpx
from apify import Actor

USER_AGENT = "apify-research-paper-monitor/0.1 (+https://apify.com)"
STATE_KEY = "RESEARCH_PAPER_MONITOR_STATE"
STATE_STORE_NAME = "research-paper-monitor-state"  # named store -> survives between runs
MAX_SEEN_KEYS = 80000
RETRY_ATTEMPTS = 4

ARXIV_API = "https://export.arxiv.org/api/query"
PUBMED_ESEARCH = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi"
PUBMED_EFETCH = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi"
EUTILS_TOOL = "apify-research-paper-monitor"

# arXiv API Terms of Use: "make no more than one request every three seconds".
ARXIV_MIN_INTERVAL = 3.0
# NCBI E-utilities without an API key: no more than 3 requests per second.
PUBMED_MIN_INTERVAL = 0.4

ARXIV_PAGE_SIZE = 100
PUBMED_EFETCH_BATCH = 100
MIN_TITLE_KEY_LEN = 20

SOURCES = ["arxiv", "pubmed"]
SOURCE_NAMES = {
    "arxiv": "arXiv (export.arxiv.org Atom API)",
    "pubmed": "PubMed (NCBI E-utilities)",
}

# Apify pay-per-event: when the Actor is configured with a custom PPE event named in
# PPE_EVENT_NAME, every pushed dataset item is billed under that event. Synthetic
# Apify events (apify-*) such as apify-default-dataset-item are charged automatically
# by the SDK and must NOT be passed as charged_event_name (the SDK raises ValueError).
_PPE_ENV = (os.environ.get("PPE_EVENT_NAME") or "").strip()
PPE_EVENT_NAME = _PPE_ENV if _PPE_ENV and not _PPE_ENV.startswith("apify-") else None

ATOM_NS = "http://www.w3.org/2005/Atom"
ARXIV_NS = "http://arxiv.org/schemas/atom"
OPENSEARCH_NS = "http://a9.com/-/spec/opensearch/1.1/"
NS = {"atom": ATOM_NS, "arxiv": ARXIV_NS, "opensearch": OPENSEARCH_NS}

_WS_RE = re.compile(r"\s+")
_ARXIV_ID_RE = re.compile(r"/abs/(.+?)(?:v\d+)?$")
_MONTHS = {
    "jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
    "jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12,
}


# --------------------------------------------------------------------------- #
# helpers
# --------------------------------------------------------------------------- #
def _clean_text(value: Any) -> str:
    if value is None:
        return ""
    return _WS_RE.sub(" ", str(value)).strip()


def _findtext(el: ET.Element | None, path: str) -> str:
    if el is None:
        return ""
    return _clean_text(el.findtext(path, default="", namespaces=NS))


def _itertext(el: ET.Element | None) -> str:
    if el is None:
        return ""
    return _clean_text("".join(el.itertext()))


def iso_from_ts(ts: int) -> str:
    return datetime.fromtimestamp(int(ts), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _iso_to_ts(value: Any) -> int:
    raw = _clean_text(value)
    if not raw:
        return 0
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return 0
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.astimezone(timezone.utc).timestamp())


def parse_since_ts(value: Any) -> int | None:
    """Parse 'YYYY-MM-DD' or an ISO-8601 datetime into a UTC Unix timestamp."""
    if value is None:
        return None
    raw = str(value).strip()
    if not raw:
        return None
    if len(raw) == 10:
        try:
            dt = datetime.strptime(raw, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        except ValueError:
            return None
        return int(dt.timestamp())
    return _iso_to_ts(raw) or None


def _to_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def normalize_doi(value: Any) -> str:
    raw = _clean_text(value).lower()
    for prefix in ("https://doi.org/", "http://doi.org/", "https://dx.doi.org/", "http://dx.doi.org/", "doi:"):
        if raw.startswith(prefix):
            raw = raw[len(prefix):]
            break
    return raw.strip()


def norm_title_key(title: Any) -> str:
    return re.sub(r"[\W_]+", "", _clean_text(title).lower())


def _month_num(value: Any) -> int:
    raw = _clean_text(value).lower()
    if not raw:
        return 0
    if raw.isdigit():
        m = int(raw)
        return m if 1 <= m <= 12 else 0
    return _MONTHS.get(raw[:3], 0)


def _ymd_ts(year: Any, month: Any, day: Any) -> int:
    y = _to_int(year, 0)
    if y <= 0:
        return 0
    m = _month_num(month) or 1
    d = _to_int(day, 1) or 1
    last = calendar.monthrange(y, m)[1]
    d = max(1, min(d, last))
    return int(datetime(y, m, d, tzinfo=timezone.utc).timestamp())


def _quote_term(value: Any) -> str:
    return _WS_RE.sub(" ", str(value).replace('"', " ")).strip()


# --------------------------------------------------------------------------- #
# input
# --------------------------------------------------------------------------- #
def parse_input(raw: dict[str, Any] | None) -> dict[str, Any]:
    raw = raw or {}

    def _list(key: str) -> list[str]:
        val = raw.get(key) or []
        if isinstance(val, str):
            val = re.split(r"[,\n]", val)
        out: list[str] = []
        for v in val:
            if v is None:
                continue
            s = _clean_text(v)
            if s and s not in out:
                out.append(s)
        return out

    def _int(key: str, default: int, lo: int, hi: int | None = None) -> int:
        try:
            val = int(raw.get(key, default))
        except (TypeError, ValueError):
            val = default
        val = max(lo, val)
        if hi is not None:
            val = min(hi, val)
        return val

    requested_sources: list[str] = []
    for s in _list("sources"):
        s = s.strip().lower()
        if s in SOURCES and s not in requested_sources:
            requested_sources.append(s)
    if not requested_sources:
        requested_sources = list(SOURCES)

    now_ts = int(datetime.now(timezone.utc).timestamp())
    lookback_hours = _int("lookbackHours", 168, 1, 8760)
    since_ts = parse_since_ts(raw.get("since"))
    if since_ts is None:
        since_ts = now_ts - lookback_hours * 3600
    until_parsed = parse_since_ts(raw.get("until"))
    until_explicit = until_parsed is not None
    until_ts = until_parsed if until_explicit else now_ts
    if until_ts < since_ts:
        since_ts, until_ts = until_ts, since_ts

    try:
        delay = float(raw.get("requestDelaySecs", 0.4))
    except (TypeError, ValueError):
        delay = 0.4
    delay = min(10.0, max(0.0, delay))

    return {
        "sources": requested_sources,
        "searchQueries": _list("searchQueries"),
        "authors": _list("authors"),
        "arxivCategories": _list("arxivCategories"),
        "pubmedMeSH": _list("pubmedMeSH"),
        "keywords": _list("keywords"),
        "excludeKeywords": _list("excludeKeywords"),
        "since_ts": since_ts,
        "until_ts": until_ts,
        "until_explicit": until_explicit,
        "now_ts": now_ts,
        "maxItemsPerSource": _int("maxItemsPerSource", 100, 1, 1000),
        "onlyNew": bool(raw.get("onlyNew", False)),
        "requestDelaySecs": delay,
    }


# --------------------------------------------------------------------------- #
# normalized record
# --------------------------------------------------------------------------- #
def _make_record(
    *,
    source: str,
    title: str,
    abstract: str,
    authors: list[str],
    journal: str,
    doi: str,
    arxiv_id: str,
    pmid: str,
    pmcid: str,
    categories: list[str],
    mesh_terms: list[str],
    keywords: list[str],
    publication_types: list[str],
    published_ts: int,
    updated_at: str,
    url: str,
    arxiv_url: str,
    pubmed_url: str,
    pdf_url: str,
    matched_keyword: str,
    collected_at: str,
) -> dict[str, Any]:
    return {
        "id": "",
        "source": source,
        "sources": [source],
        "title": title,
        "abstract": abstract,
        "authors": authors,
        "journal": journal,
        "doi": doi,
        "arxiv_id": arxiv_id,
        "pmid": pmid,
        "pmcid": pmcid,
        "categories": categories,
        "mesh_terms": mesh_terms,
        "keywords": keywords,
        "publication_types": publication_types,
        "published_at": iso_from_ts(published_ts) if published_ts else "",
        "published_ts": int(published_ts or 0),
        "updated_at": updated_at,
        "url": url,
        "arxiv_url": arxiv_url,
        "pubmed_url": pubmed_url,
        "pdf_url": pdf_url,
        "matched_keyword": matched_keyword,
        "collected_at": collected_at,
    }


def canonical_id(item: dict[str, Any]) -> str:
    """Deterministic id: prefer DOI, then arXiv ID, then PMID."""
    if item.get("doi"):
        return "doi:" + item["doi"]
    if item.get("arxiv_id"):
        return "arxiv:" + item["arxiv_id"]
    if item.get("pmid"):
        return "pubmed:" + item["pmid"]
    return "title:" + norm_title_key(item.get("title") or "")[:80]


def dedupe_keys(item: dict[str, Any]) -> list[str]:
    """All identifiers a paper can be matched on across sources."""
    keys: list[str] = []
    if item.get("doi"):
        keys.append("doi:" + item["doi"])
    if item.get("arxiv_id"):
        keys.append("arxiv:" + item["arxiv_id"])
    if item.get("pmid"):
        keys.append("pmid:" + item["pmid"])
    tkey = norm_title_key(item.get("title") or "")
    if len(tkey) >= MIN_TITLE_KEY_LEN:
        keys.append("title:" + tkey)
    return keys


# --------------------------------------------------------------------------- #
# arXiv
# --------------------------------------------------------------------------- #
def parse_arxiv_feed(xml_text: str) -> list[ET.Element]:
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError as exc:
        raise RuntimeError(f"invalid arXiv Atom XML: {exc}") from exc
    if root.tag.endswith("entry"):
        return [root]
    return root.findall("atom:entry", NS)


def arxiv_entry_to_record(entry: ET.Element, collected_at: str, matched: str) -> dict[str, Any] | None:
    entry_id = _findtext(entry, "atom:id")
    m = _ARXIV_ID_RE.search(entry_id)
    if not m:
        return None
    arxiv_id = m.group(1).strip()
    title = _findtext(entry, "atom:title")
    abstract = _findtext(entry, "atom:summary")
    if not title:
        return None

    authors: list[str] = []
    for a in entry.findall("atom:author", NS):
        name = _findtext(a, "atom:name")
        if name and name not in authors:
            authors.append(name)

    categories: list[str] = []
    primary = entry.find("arxiv:primary_category", NS)
    if primary is not None and primary.get("term"):
        categories.append(str(primary.get("term")).strip())
    for c in entry.findall("atom:category", NS):
        term = (c.get("term") or "").strip()
        if term and term not in categories:
            categories.append(term)

    published_ts = _iso_to_ts(_findtext(entry, "atom:published"))
    updated_ts = _iso_to_ts(_findtext(entry, "atom:updated"))
    doi = normalize_doi(_findtext(entry, "arxiv:doi"))
    journal = _findtext(entry, "arxiv:journal_ref")

    return _make_record(
        source="arxiv",
        title=title,
        abstract=abstract,
        authors=authors,
        journal=journal,
        doi=doi,
        arxiv_id=arxiv_id,
        pmid="",
        pmcid="",
        categories=categories,
        mesh_terms=[],
        keywords=[],
        publication_types=[],
        published_ts=published_ts,
        updated_at=iso_from_ts(updated_ts) if updated_ts else "",
        url=f"https://arxiv.org/abs/{arxiv_id}",
        arxiv_url=f"https://arxiv.org/abs/{arxiv_id}",
        pubmed_url="",
        pdf_url=f"https://arxiv.org/pdf/{arxiv_id}",
        matched_keyword=matched,
        collected_at=collected_at,
    )


def arxiv_query_specs(cfg: dict[str, Any]) -> list[tuple[str, str]]:
    """Build (search_query, label) pairs for the arXiv Atom API."""
    def fmt(ts: int) -> str:
        return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y%m%d%H%M")

    date_clause = f"submittedDate:[{fmt(cfg['since_ts'])} TO {fmt(cfg['until_ts'])}]"

    base: list[str] = []
    if cfg["authors"]:
        author_clause = " OR ".join(f'au:"{_quote_term(a)}"' for a in cfg["authors"])
        base.append(f"({author_clause})" if len(cfg["authors"]) > 1 else author_clause)
    if cfg["arxivCategories"]:
        cat_clause = " OR ".join(f"cat:{c}" for c in cfg["arxivCategories"])
        base.append(f"({cat_clause})" if len(cfg["arxivCategories"]) > 1 else cat_clause)

    specs: list[tuple[str, str]] = []
    if cfg["searchQueries"]:
        for q in cfg["searchQueries"]:
            clauses = [f'all:"{_quote_term(q)}"', *base, date_clause]
            specs.append((" AND ".join(clauses), q))
    else:
        clauses = [*base, date_clause]
        specs.append((" AND ".join(clauses), ""))
    return specs


async def harvest_arxiv(client: "HttpClient", cfg: dict[str, Any], collected_at: str) -> list[dict[str, Any]]:
    specs = arxiv_query_specs(cfg)
    max_items = cfg["maxItemsPerSource"]
    per_query_budget = max(1, max_items // len(specs))
    records: list[dict[str, Any]] = []

    for search_query, label in specs:
        remaining = max_items - len(records)
        if remaining <= 0:
            break
        want = min(per_query_budget, remaining) if len(specs) > 1 else remaining
        got = 0
        start = 0
        while got < want:
            page = min(ARXIV_PAGE_SIZE, want - got)
            params = {
                "search_query": search_query,
                "start": start,
                "max_results": page,
                "sortBy": "submittedDate",
                "sortOrder": "descending",
            }
            xml_text = await client.get_text(ARXIV_API, params, accept="application/atom+xml")
            if xml_text is None:
                break
            entries = parse_arxiv_feed(xml_text)
            if not entries:
                break
            for entry in entries:
                if got >= want:
                    break
                rec = arxiv_entry_to_record(entry, collected_at, label)
                if rec is None:
                    continue
                records.append(rec)
                got += 1
            start += len(entries)
            if len(entries) < page:
                break
    return records[:max_items]


# --------------------------------------------------------------------------- #
# PubMed
# --------------------------------------------------------------------------- #
def pubmed_query_specs(cfg: dict[str, Any]) -> list[tuple[str, str]]:
    """Build (term, label) pairs for NCBI E-utilities esearch."""
    start = datetime.fromtimestamp(cfg["since_ts"], tz=timezone.utc).strftime("%Y/%m/%d")
    end = datetime.fromtimestamp(cfg["until_ts"], tz=timezone.utc).strftime("%Y/%m/%d")
    date_clause = f'("{start}"[Date - Publication] : "{end}"[Date - Publication])'

    filters: list[str] = []
    if cfg["authors"]:
        author_clause = " OR ".join(f'"{_quote_term(a)}"[Author]' for a in cfg["authors"])
        filters.append(f"({author_clause})" if len(cfg["authors"]) > 1 else author_clause)
    if cfg["pubmedMeSH"]:
        mesh_clause = " OR ".join(f'"{_quote_term(m)}"[MeSH Terms]' for m in cfg["pubmedMeSH"])
        filters.append(f"({mesh_clause})" if len(cfg["pubmedMeSH"]) > 1 else mesh_clause)

    specs: list[tuple[str, str]] = []
    if cfg["searchQueries"]:
        for q in cfg["searchQueries"]:
            term = " AND ".join([f"({q})", *filters, date_clause])
            specs.append((term, q))
    else:
        specs.append((" AND ".join([*filters, date_clause]), ""))
    return specs


def _arxiv_id_from_pubmed_value(value: str) -> str:
    """Extract an arXiv ID from a PubMed ELocationID/pii value like 'arXiv:2612.12434v1' or '2612.12434'."""
    raw = _clean_text(value)
    if not raw:
        return ""
    m = re.search(r"arxiv\s*:\s*([A-Za-z0-9.\-/]+)", raw, re.I)
    candidate = m.group(1) if m else raw
    candidate = re.sub(r"v\d+$", "", candidate.strip())
    # New style (2612.12434) or old style (hep-th/9901001, math.GT/0309136)
    if re.match(r"^\d{4}\.\d{4,5}$", candidate) or re.match(r"^[A-Za-z\-]+(?:\.[A-Za-z]{2})?/\d{7}$", candidate):
        return candidate
    return ""


def parse_pubmed_articles(xml_text: str, collected_at: str, matched: str) -> list[dict[str, Any]]:
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError as exc:
        raise RuntimeError(f"invalid PubMed efetch XML: {exc}") from exc
    if root.tag == "ERROR" or root.find("ERROR") is not None:
        raise RuntimeError(f"PubMed efetch error: {_clean_text(''.join(root.itertext()))[:300]}")

    records: list[dict[str, Any]] = []
    for art in root.findall("PubmedArticle"):
        citation = art.find("MedlineCitation")
        article = citation.find("Article") if citation is not None else None
        if citation is None or article is None:
            continue
        pmid = _clean_text(citation.findtext("PMID", default=""))
        if not pmid:
            continue
        title = _itertext(article.find("ArticleTitle"))

        abstract_parts: list[str] = []
        for at in article.findall("Abstract/AbstractText"):
            txt = _itertext(at)
            if not txt:
                continue
            label = _clean_text(at.get("Label"))
            abstract_parts.append(f"{label}: {txt}" if label else txt)
        abstract = " ".join(abstract_parts)

        authors: list[str] = []
        for au in article.findall("AuthorList/Author"):
            collective = _clean_text(au.findtext("CollectiveName"))
            if collective:
                name = collective
            else:
                last = _clean_text(au.findtext("LastName"))
                fore = _clean_text(au.findtext("ForeName"))
                initials = _clean_text(au.findtext("Initials"))
                name = _clean_text(f"{fore} {last}") or _clean_text(f"{last} {initials}")
            if name and name not in authors:
                authors.append(name)

        journal = _clean_text(article.findtext("Journal/Title")) or _clean_text(
            article.findtext("Journal/ISOAbbreviation")
        ) or _clean_text(citation.findtext("MedlineJournalInfo/MedlineTA"))

        doi = ""
        pmcid = ""
        arxiv_id = ""
        for aid in art.findall("PubmedData/ArticleIdList/ArticleId"):
            id_type = (aid.get("IdType") or "").lower()
            value = _clean_text(aid.text)
            if id_type == "doi" and value and not doi:
                doi = normalize_doi(value)
            elif id_type == "pmc" and value and not pmcid:
                pmcid = value
            elif id_type == "pii" and value and not arxiv_id:
                # PubMed indexes arXiv preprints with the arXiv ID in the pii slot (e.g. 2612.12434)
                arxiv_id = _arxiv_id_from_pubmed_value(value)
        for el in article.findall("ELocationID"):
            etype = (el.get("EIdType") or "").lower()
            value = _clean_text(el.text)
            if not value:
                continue
            if etype == "doi" and not doi:
                doi = normalize_doi(value)
            elif not arxiv_id and ("arxiv" in value.lower() or etype == "pii"):
                arxiv_id = _arxiv_id_from_pubmed_value(value)

        mesh_terms: list[str] = []
        for mh in citation.findall("MeshHeadingList/MeshHeading"):
            name = _itertext(mh.find("DescriptorName"))
            if name and name not in mesh_terms:
                mesh_terms.append(name)
        keywords: list[str] = []
        for kw in citation.findall("KeywordList/Keyword"):
            value = _clean_text("".join(kw.itertext()))
            if value and value not in keywords:
                keywords.append(value)
        publication_types: list[str] = []
        for pt in article.findall("PublicationTypeList/PublicationType"):
            value = _clean_text("".join(pt.itertext()))
            if value and value not in publication_types:
                publication_types.append(value)

        # Publication date: ArticleDate (electronic) -> Journal PubDate -> DateCompleted
        published_ts = 0
        for ad in article.findall("ArticleDate"):
            ts = _ymd_ts(ad.findtext("Year"), ad.findtext("Month"), ad.findtext("Day"))
            if ts:
                published_ts = ts
                break
        if not published_ts:
            pub_date = article.find("Journal/JournalIssue/PubDate")
            if pub_date is not None:
                if _clean_text(pub_date.findtext("Year")):
                    published_ts = _ymd_ts(
                        pub_date.findtext("Year"), pub_date.findtext("Month"), pub_date.findtext("Day")
                    )
                else:
                    md = _clean_text(pub_date.findtext("MedlineDate"))
                    found = re.search(r"(\d{4})", md)
                    if found:
                        published_ts = _ymd_ts(found.group(1), None, None)
        if not published_ts:
            dc = citation.find("DateCompleted")
            if dc is not None:
                published_ts = _ymd_ts(dc.findtext("Year"), dc.findtext("Month"), dc.findtext("Day"))

        updated_ts = 0
        dr = citation.find("DateRevised")
        if dr is not None:
            updated_ts = _ymd_ts(dr.findtext("Year"), dr.findtext("Month"), dr.findtext("Day"))

        pubmed_url = f"https://pubmed.ncbi.nlm.nih.gov/{pmid}/"
        records.append(
            _make_record(
                source="pubmed",
                title=title,
                abstract=abstract,
                authors=authors,
                journal=journal,
                doi=doi,
                arxiv_id=arxiv_id,
                pmid=pmid,
                pmcid=pmcid,
                categories=[],
                mesh_terms=mesh_terms,
                keywords=keywords,
                publication_types=publication_types,
                published_ts=published_ts,
                updated_at=iso_from_ts(updated_ts) if updated_ts else "",
                url=pubmed_url,
                arxiv_url=f"https://arxiv.org/abs/{arxiv_id}" if arxiv_id else "",
                pubmed_url=pubmed_url,
                pdf_url=f"https://arxiv.org/pdf/{arxiv_id}" if arxiv_id else "",
                matched_keyword=matched,
                collected_at=collected_at,
            )
        )
    return records


async def efetch_pubmed(
    client: "HttpClient", ids: list[str], collected_at: str, matched: str
) -> list[dict[str, Any]]:
    params = {"db": "pubmed", "id": ",".join(ids), "retmode": "xml", "tool": EUTILS_TOOL}
    xml_text = await client.get_text(PUBMED_EFETCH, params, accept="application/xml")
    if xml_text is None:
        return []
    return parse_pubmed_articles(xml_text, collected_at, matched)


async def harvest_pubmed(client: "HttpClient", cfg: dict[str, Any], collected_at: str) -> list[dict[str, Any]]:
    specs = pubmed_query_specs(cfg)
    max_items = cfg["maxItemsPerSource"]
    per_query_budget = max(1, max_items // len(specs))
    records: list[dict[str, Any]] = []
    seen_pmids: set[str] = set()

    for term, label in specs:
        remaining = max_items - len(records)
        if remaining <= 0:
            break
        want = min(per_query_budget, remaining) if len(specs) > 1 else remaining
        params = {
            "db": "pubmed",
            "term": term,
            "retmode": "json",
            "retmax": want,
            "retstart": 0,
            "sort": "pub_date",
            "tool": EUTILS_TOOL,
        }
        text = await client.get_text(PUBMED_ESEARCH, params, accept="application/json")
        if text is None:
            continue
        try:
            data = json.loads(text)
        except ValueError as exc:
            raise RuntimeError(f"invalid PubMed esearch JSON: {exc}") from exc
        result = data.get("esearchresult") or {}
        if result.get("ERROR"):
            raise RuntimeError(f"PubMed esearch error: {result.get('ERROR')}")
        ids = [str(i).strip() for i in (result.get("idlist") or []) if str(i).strip()]
        ids = [i for i in ids if i not in seen_pmids][:want]
        if not ids:
            continue

        for i in range(0, len(ids), PUBMED_EFETCH_BATCH):
            batch = ids[i : i + PUBMED_EFETCH_BATCH]
            for rec in await efetch_pubmed(client, batch, collected_at, label):
                pm = rec.get("pmid") or ""
                if pm and pm in seen_pmids:
                    continue
                if pm:
                    seen_pmids.add(pm)
                records.append(rec)
    return records[:max_items]


# --------------------------------------------------------------------------- #
# de-duplication across sources (DOI / arXiv ID / PMID / normalized title)
# --------------------------------------------------------------------------- #
_FILL_FIELDS = ("doi", "arxiv_id", "pmid", "pmcid", "journal", "url", "pdf_url", "arxiv_url", "pubmed_url")
_ARRAY_FIELDS = ("categories", "mesh_terms", "keywords", "publication_types")


def merge_record(base: dict[str, Any], extra: dict[str, Any]) -> None:
    for s in extra.get("sources") or []:
        if s not in base["sources"]:
            base["sources"].append(s)
    for field in _ARRAY_FIELDS:
        for v in extra.get(field) or []:
            if v not in base[field]:
                base[field].append(v)
    for field in _FILL_FIELDS:
        if not base.get(field) and extra.get(field):
            base[field] = extra[field]
    if len(extra.get("title") or "") > len(base.get("title") or ""):
        base["title"] = extra["title"]
    if len(extra.get("abstract") or "") > len(base.get("abstract") or ""):
        base["abstract"] = extra["abstract"]
    if len(extra.get("authors") or []) > len(base.get("authors") or []):
        base["authors"] = list(extra["authors"])
    ep = _to_int(extra.get("published_ts"), 0)
    bp = _to_int(base.get("published_ts"), 0)
    if ep and (not bp or ep < bp):
        base["published_ts"] = ep
        base["published_at"] = extra.get("published_at") or ""
    if (extra.get("updated_at") or "") > (base.get("updated_at") or ""):
        base["updated_at"] = extra["updated_at"]
    if not base.get("matched_keyword") and extra.get("matched_keyword"):
        base["matched_keyword"] = extra["matched_keyword"]

    if base.get("arxiv_id"):
        if not base.get("arxiv_url"):
            base["arxiv_url"] = f"https://arxiv.org/abs/{base['arxiv_id']}"
        if not base.get("pdf_url"):
            base["pdf_url"] = f"https://arxiv.org/pdf/{base['arxiv_id']}"
    if base.get("pmid") and not base.get("pubmed_url"):
        base["pubmed_url"] = f"https://pubmed.ncbi.nlm.nih.gov/{base['pmid']}/"


def dedupe_records(records: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], int, int]:
    """Merge records that share DOI / arXiv ID / PMID / normalized title.

    Returns (merged_records, merge_events, cross_source_merges).
    """
    groups: list[dict[str, Any] | None] = []
    index: dict[str, int] = {}
    merge_events = 0
    cross_source = 0

    for rec in records:
        keys = dedupe_keys(rec)
        hits = sorted({index[k] for k in keys if k in index})
        if not hits:
            idx = len(groups)
            groups.append(rec)
            for k in keys:
                index.setdefault(k, idx)
            continue

        primary = hits[0]
        target = groups[primary]
        assert target is not None
        for other in hits[1:]:
            other_rec = groups[other]
            if other_rec is None:
                continue
            before = set(target["sources"])
            other_sources = set(other_rec["sources"])
            merge_record(target, other_rec)
            if other_sources - before:
                cross_source += 1
            merge_events += 1
            groups[other] = None
            for k, v in list(index.items()):
                if v == other:
                    index[k] = primary

        before = set(target["sources"])
        inc_sources = set(rec["sources"])
        merge_record(target, rec)
        if inc_sources - before:
            cross_source += 1
        merge_events += 1
        for k in dedupe_keys(target):
            index.setdefault(k, primary)

    merged = [g for g in groups if g is not None]
    return merged, merge_events, cross_source


# --------------------------------------------------------------------------- #
# filters
# --------------------------------------------------------------------------- #
def search_blob(item: dict[str, Any]) -> str:
    return " ".join(
        [
            item.get("title") or "",
            item.get("abstract") or "",
            " ".join(item.get("authors") or []),
            item.get("journal") or "",
            " ".join(item.get("categories") or []),
            " ".join(item.get("mesh_terms") or []),
            " ".join(item.get("keywords") or []),
            " ".join(item.get("publication_types") or []),
            item.get("doi") or "",
        ]
    ).lower()


def first_keyword_match(item: dict[str, Any], keywords: list[str]) -> str:
    if not keywords:
        return ""
    blob = search_blob(item)
    for kw in keywords:
        if kw.lower() in blob:
            return kw
    return ""


def passes_filters(item: dict[str, Any], cfg: dict[str, Any]) -> bool:
    ts = _to_int(item.get("published_ts"), 0)
    if ts and ts < cfg["since_ts"]:
        return False
    if cfg["until_explicit"] and ts and ts > cfg["until_ts"]:
        return False
    blob = search_blob(item)
    if cfg["keywords"] and not any(kw.lower() in blob for kw in cfg["keywords"]):
        return False
    if cfg["excludeKeywords"] and any(kw.lower() in blob for kw in cfg["excludeKeywords"]):
        return False
    return True


# --------------------------------------------------------------------------- #
# HTTP client (public endpoints only, rate-limit aware, exponential backoff)
# --------------------------------------------------------------------------- #
class HttpClient:
    def __init__(self, delay: float) -> None:
        self._delay = delay
        self._client = httpx.AsyncClient(
            headers={"User-Agent": USER_AGENT},
            follow_redirects=True,
            timeout=httpx.Timeout(60.0, connect=15.0),
        )
        self.requests = 0
        self.errors = 0
        self._last_finished: dict[str, float] = {}

    async def aclose(self) -> None:
        await self._client.aclose()

    def _min_interval(self, url: str) -> float:
        host = (urlparse(url).hostname or "").lower()
        if host.endswith("arxiv.org"):
            return max(ARXIV_MIN_INTERVAL, self._delay)
        if host.endswith("ncbi.nlm.nih.gov"):
            return max(PUBMED_MIN_INTERVAL, self._delay)
        return self._delay

    async def _pace(self, url: str) -> None:
        host = (urlparse(url).hostname or "").lower()
        last = self._last_finished.get(host)
        if last is None:
            return
        wait = last + self._min_interval(url) - time.monotonic()
        if wait > 0:
            await asyncio.sleep(wait)

    async def get_text(self, url: str, params: dict[str, Any] | None = None, accept: str = "*/*") -> str | None:
        host = (urlparse(url).hostname or "").lower()
        for attempt in range(1, RETRY_ATTEMPTS + 1):
            await self._pace(url)
            try:
                resp = await self._client.get(url, params=params or {}, headers={"Accept": accept})
            except httpx.HTTPError as exc:
                self.errors += 1
                self._last_finished[host] = time.monotonic()
                Actor.log.warning(f"request error {url}: {exc!r} (attempt {attempt}/{RETRY_ATTEMPTS})")
                await asyncio.sleep(min(10.0, 2.0 * attempt))
                continue

            self._last_finished[host] = time.monotonic()
            self.requests += 1
            status = resp.status_code

            if status == 200:
                return resp.text

            if status == 429 or status >= 500:
                self.errors += 1
                wait = None
                retry_after = resp.headers.get("Retry-After")
                if retry_after:
                    try:
                        wait = float(retry_after)
                    except ValueError:
                        wait = None
                if wait is None:
                    base = 3.0 if host.endswith("arxiv.org") else 1.5
                    wait = min(30.0, base * (2 ** (attempt - 1)))
                wait = min(60.0, max(1.0, wait))
                Actor.log.warning(
                    f"HTTP {status} from {url} — backing off {wait:.1f}s (attempt {attempt}/{RETRY_ATTEMPTS})"
                )
                await asyncio.sleep(wait)
                continue

            self.errors += 1
            Actor.log.warning(f"HTTP {status} from {url} — skipping request")
            return None
        return None


# --------------------------------------------------------------------------- #
# main
# --------------------------------------------------------------------------- #
async def main() -> None:
    async with Actor:
        raw_input = await Actor.get_input()
        cfg = parse_input(raw_input)
        Actor.log.info(
            "Starting Research Paper Monitor: "
            f"sources={cfg['sources']} queries={cfg['searchQueries']} authors={cfg['authors']} "
            f"arxivCategories={cfg['arxivCategories']} pubmedMeSH={cfg['pubmedMeSH']} "
            f"keywords={cfg['keywords']} excludeKeywords={cfg['excludeKeywords']} "
            f"since={iso_from_ts(cfg['since_ts'])} until={iso_from_ts(cfg['until_ts'])} "
            f"maxPerSource={cfg['maxItemsPerSource']} onlyNew={cfg['onlyNew']} delay={cfg['requestDelaySecs']}"
        )

        state_store = await Actor.open_key_value_store(name=STATE_STORE_NAME) if cfg["onlyNew"] else None
        state = await state_store.get_value(STATE_KEY) if state_store else None
        state = state if isinstance(state, dict) else {}
        previously_seen: set[str] = set(state.get("seen_keys") or [])

        collected_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        client = HttpClient(cfg["requestDelaySecs"])
        stats: dict[str, Any] = {
            "sources_requested": len(cfg["sources"]),
            "sources_ok": 0,
            "sources_failed": 0,
            "raw": 0,
            "duplicates": 0,
            "cross_source_merges": 0,
            "filtered": 0,
            "already_seen": 0,
            "pushed": 0,
        }
        per_source: dict[str, dict[str, Any]] = {}
        collected: list[dict[str, Any]] = []

        try:
            for source in cfg["sources"]:
                entry: dict[str, Any] = {"status": "error", "raw": 0, "pushed": 0}
                per_source[source] = entry
                try:
                    if source == "arxiv":
                        raw_records = await harvest_arxiv(client, cfg, collected_at)
                    else:
                        raw_records = await harvest_pubmed(client, cfg, collected_at)
                except Exception as exc:  # one failing source must not stop the rest
                    stats["sources_failed"] += 1
                    entry["error"] = repr(exc)
                    Actor.log.warning(f"source {source} failed: {exc!r}")
                    continue

                stats["sources_ok"] += 1
                entry["raw"] = len(raw_records)
                stats["raw"] += len(raw_records)
                entry["status"] = "ok" if raw_records else "empty"
                collected.extend(raw_records)
                Actor.log.info(f"source {source}: {len(raw_records)} raw papers")
        finally:
            await client.aclose()

        merged, merge_events, cross_source = dedupe_records(collected)
        stats["duplicates"] = merge_events
        stats["cross_source_merges"] = cross_source
        Actor.log.info(
            f"dedupe: {len(collected)} raw -> {len(merged)} unique "
            f"(duplicates merged={merge_events}, cross-source={cross_source})"
        )

        batch: list[dict[str, Any]] = []
        delivered_keys: list[str] = []
        for item in merged:
            keys = dedupe_keys(item)
            if cfg["onlyNew"] and any(k in previously_seen for k in keys):
                stats["already_seen"] += 1
                continue
            if not passes_filters(item, cfg):
                stats["filtered"] += 1
                continue
            kw = first_keyword_match(item, cfg["keywords"])
            if kw:
                item["matched_keyword"] = kw
            item["id"] = canonical_id(item)
            batch.append(item)
            delivered_keys.extend(keys)
            per_source[item["source"]]["pushed"] += 1

        if batch:
            await Actor.push_data(batch, charged_event_name=PPE_EVENT_NAME)
            stats["pushed"] = len(batch)
            Actor.log.info(f"pushed {len(batch)} papers")
        else:
            Actor.log.info("no papers to push")

        if cfg["onlyNew"] and state_store is not None:
            merged_keys: list[str] = []
            seen_set: set[str] = set()
            for x in list(state.get("seen_keys") or []) + delivered_keys:
                if x not in seen_set:
                    seen_set.add(x)
                    merged_keys.append(x)
            merged_keys = merged_keys[-MAX_SEEN_KEYS:]
            await state_store.set_value(
                STATE_KEY,
                {
                    "seen_keys": merged_keys,
                    "last_run_at": collected_at,
                    "last_run_pushed": stats["pushed"],
                },
            )

        summary = {
            **stats,
            "per_source": per_source,
            "api_requests": client.requests,
            "api_errors": client.errors,
            "since": iso_from_ts(cfg["since_ts"]),
            "until": iso_from_ts(cfg["until_ts"]),
            "collected_at": collected_at,
        }
        await Actor.set_value("SUMMARY", summary)
        Actor.log.info(f"Finished: {summary}")


if __name__ == "__main__":
    asyncio.run(main())
