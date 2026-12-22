"""Local end-to-end tests for the Research Paper Monitor Actor.

Runs the real Actor (`python -m src`) against the live official public APIs
(arXiv Atom API + NCBI PubMed E-utilities) using the Apify SDK's local storage,
and checks the datasets it produces.

Usage (from the actor folder):
    python3 tests/test_actor.py

Outputs:
    test_results/test_report.json   – pass/fail + measured numbers
    test_results/sample_output.json – real normalized records
    test_results/<scenario>/        – raw local Apify storage per scenario
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

ACTOR_DIR = Path(__file__).resolve().parent.parent
RESULTS_DIR = ACTOR_DIR / "test_results"

SCHEMA = json.loads((ACTOR_DIR / ".actor" / "output_schema.json").read_text())
SCHEMA_FIELDS = set(SCHEMA["fields"].keys())

ALL_SOURCES = {"arxiv", "pubmed"}
ARRAY_FIELDS = {"sources", "authors", "categories", "mesh_terms", "keywords", "publication_types"}
INT_FIELDS = {"published_ts"}
STRING_FIELDS = SCHEMA_FIELDS - ARRAY_FIELDS - INT_FIELDS
STATE_STORE = "research-paper-monitor-state"
STATE_KEY = "RESEARCH_PAPER_MONITOR_STATE"

RiboLoop_PMID = "43200908"
RiboLoop_ARXIV = "2612.12434"


def prepare_scenario(name: str, input_data: dict) -> Path:
    scenario_dir = RESULTS_DIR / name
    if scenario_dir.exists():
        shutil.rmtree(scenario_dir)
    kv = scenario_dir / "key_value_stores" / "default"
    kv.mkdir(parents=True)
    (kv / "INPUT.json").write_text(json.dumps(input_data, ensure_ascii=False, indent=2))
    return scenario_dir


def run_actor(scenario_dir: Path) -> tuple[int, str, float]:
    env = dict(os.environ)
    env["APIFY_LOCAL_STORAGE_DIR"] = str(scenario_dir)
    env["APIFY_LOG_LEVEL"] = "INFO"
    t0 = time.time()
    proc = subprocess.run(
        [sys.executable, "-m", "src"],
        cwd=str(ACTOR_DIR),
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
    )
    return proc.returncode, (proc.stdout or "") + (proc.stderr or ""), time.time() - t0


def read_items(scenario_dir: Path) -> list[dict]:
    ds = scenario_dir / "datasets" / "default"
    if not ds.exists():
        return []
    items = []
    for f in sorted(ds.glob("0*.json")):
        items.append(json.loads(f.read_text()))
    return items


def read_kv(scenario_dir: Path, key: str, store: str = "default"):
    for name in (key + ".json", key):
        p = scenario_dir / "key_value_stores" / store / name
        if p.exists():
            return json.loads(p.read_text())
    return None


def search_blob(it: dict) -> str:
    keys = ("title", "abstract", "journal", "doi")
    parts = [str(it.get(k) or "") for k in keys]
    for k in ("authors", "categories", "mesh_terms", "keywords", "publication_types"):
        parts.extend(str(v) for v in (it.get(k) or []))
    return " ".join(parts).lower()


def validate_records(items: list[dict]) -> list[str]:
    problems: list[str] = []
    for idx, it in enumerate(items):
        missing = SCHEMA_FIELDS - set(it.keys())
        extra = set(it.keys()) - SCHEMA_FIELDS
        if missing:
            problems.append(f"item {idx}: missing fields {sorted(missing)}")
        if extra:
            problems.append(f"item {idx}: unexpected fields {sorted(extra)}")
        if not isinstance(it.get("id"), str) or not it.get("id"):
            problems.append(f"item {idx}: bad id")
        if it.get("source") not in ALL_SOURCES:
            problems.append(f"item {idx}: unknown source {it.get('source')!r}")
        if not isinstance(it.get("sources"), list) or it.get("source") not in (it.get("sources") or []):
            problems.append(f"item {idx}: sources does not contain primary source")
        if any(s not in ALL_SOURCES for s in (it.get("sources") or [])):
            problems.append(f"item {idx}: unknown source in sources")
        for k in STRING_FIELDS:
            if not isinstance(it.get(k), str):
                problems.append(f"item {idx}: {k} is not a string")
        for k in INT_FIELDS:
            if not isinstance(it.get(k), int):
                problems.append(f"item {idx}: {k} is not an integer")
        for k in ARRAY_FIELDS:
            v = it.get(k)
            if not isinstance(v, list) or any(not isinstance(x, str) for x in v):
                problems.append(f"item {idx}: {k} is not a list of strings")
        # canonical id rule
        if it.get("doi"):
            expect_id = "doi:" + it["doi"]
        elif it.get("arxiv_id"):
            expect_id = "arxiv:" + it["arxiv_id"]
        elif it.get("pmid"):
            expect_id = "pubmed:" + it["pmid"]
        else:
            expect_id = ""
        if expect_id and it.get("id") != expect_id:
            problems.append(f"item {idx}: id {it.get('id')!r} != expected {expect_id!r}")
        if it.get("arxiv_id"):
            if not it.get("arxiv_url", "").endswith(it["arxiv_id"]):
                problems.append(f"item {idx}: bad arxiv_url")
            if not it.get("pdf_url", "").endswith(it["arxiv_id"]):
                problems.append(f"item {idx}: bad pdf_url")
        if it.get("pmid") and it["pmid"] not in it.get("pubmed_url", ""):
            problems.append(f"item {idx}: bad pubmed_url")
        if not (it.get("url") or "").startswith("http"):
            problems.append(f"item {idx}: bad url {it.get('url')!r}")
        if not it.get("collected_at"):
            problems.append(f"item {idx}: missing collected_at")
    return problems


def summarize_source_counts(items: list[dict]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for it in items:
        counts[it["source"]] = counts.get(it["source"], 0) + 1
    return dict(sorted(counts.items()))


def check_accounting(items: list[dict], summary: dict) -> bool:
    """raw == duplicates + filtered + already_seen + pushed (for deduped candidates)."""
    return summary.get("raw", 0) == (
        summary.get("duplicates", 0)
        + summary.get("filtered", 0)
        + summary.get("already_seen", 0)
        + summary.get("pushed", 0)
    )


def main() -> int:
    RESULTS_DIR.mkdir(exist_ok=True)
    report: dict = {
        "run_at_kst": time.strftime("%Y-%m-%d %H:%M:%S"),
        "actor": "research-paper-monitor",
        "static_checks": {},
        "scenarios": {},
    }
    all_ok = True
    last_log = ""

    # ------------------------------------------------------------------ #
    # Static checks: schemas, actor name, PPE anti-synthetic-event pattern
    # ------------------------------------------------------------------ #
    input_schema = json.loads((ACTOR_DIR / ".actor" / "input_schema.json").read_text())
    actor_json = json.loads((ACTOR_DIR / ".actor" / "actor.json").read_text())
    main_src = (ACTOR_DIR / "src" / "main.py").read_text()
    enum_in_array_items: list[str] = []

    def _walk(schema: dict, path: str = "") -> None:
        for key, value in (schema.get("properties") or {}).items():
            if isinstance(value, dict) and value.get("type") == "array":
                items = value.get("items") or {}
                if "enum" in items:
                    enum_in_array_items.append(path + key)
            if isinstance(value, dict):
                _walk(value, path + key + ".")

    _walk(input_schema)
    ppe_line = 'PPE_EVENT_NAME = _PPE_ENV if _PPE_ENV and not _PPE_ENV.startswith("apify-") else None'
    required_files = [
        "Dockerfile",
        "requirements.txt",
        "README.md",
        "src/main.py",
        "src/__main__.py",
        ".actor/actor.json",
        ".actor/input_schema.json",
        ".actor/output_schema.json",
        ".actor/dataset_schema.json",
    ]
    static = {
        "input_schema_schemaVersion_is_1": input_schema.get("schemaVersion") == 1,
        "input_schema_has_no_actorSpecification": "actorSpecification" not in input_schema,
        "input_schema_no_array_items_enum": not enum_in_array_items,
        "actor_name": actor_json.get("name") == "research-paper-monitor",
        "ppe_pattern_present": ppe_line in main_src,
        "charged_event_used": "charged_event_name=PPE_EVENT_NAME" in main_src,
        "required_files_present": all((ACTOR_DIR / f).exists() for f in required_files),
    }
    static_ok = all(static.values())
    report["static_checks"] = {"pass": bool(static_ok), "details": static}
    all_ok &= bool(static_ok)

    # ------------------------------------------------------------------ #
    # A. arXiv only: topic query + categories + date window
    # ------------------------------------------------------------------ #
    a_dir = prepare_scenario(
        "scenario_a_arxiv_only",
        {
            "sources": ["arxiv"],
            "searchQueries": ["large language model"],
            "arxivCategories": ["cs.AI", "cs.LG", "cs.CL"],
            "lookbackHours": 168,
            "maxItemsPerSource": 12,
            "requestDelaySecs": 0.05,
        },
    )
    rc, log, elapsed = run_actor(a_dir)
    last_log = log
    a_items = read_items(a_dir)
    a_ids = [i["id"] for i in a_items]
    a_summary = read_kv(a_dir, "SUMMARY") or {}
    a_problems = validate_records(a_items)
    a_since = int(time.time()) - 168 * 3600 - 120
    a_cats = {"cs.AI", "cs.LG", "cs.CL"}
    a_ok = (
        rc == 0
        and 0 < len(a_items) <= 12
        and len(a_ids) == len(set(a_ids))
        and all(i["source"] == "arxiv" and i["sources"] == ["arxiv"] for i in a_items)
        and all(i["arxiv_id"] and i["arxiv_url"] and i["pdf_url"] for i in a_items)
        and all(a_cats & set(i["categories"]) for i in a_items)
        and all(i["matched_keyword"] == "large language model" for i in a_items)
        and all(i["published_ts"] >= a_since for i in a_items)
        and all(i["title"] and i["abstract"] for i in a_items)
        and a_summary.get("sources_ok") == 1
        and a_summary.get("sources_failed") == 0
        and (a_summary.get("per_source") or {}).get("arxiv", {}).get("status") == "ok"
        and not a_problems
    )
    report["scenarios"]["A_arxiv_only"] = {
        "pass": bool(a_ok),
        "exit_code": rc,
        "elapsed_secs": round(elapsed, 1),
        "items": len(a_items),
        "sample": [
            {"id": i["id"], "title": i["title"][:90], "categories": i["categories"], "published_at": i["published_at"]}
            for i in a_items[:3]
        ],
        "summary": a_summary,
        "schema_problems": a_problems[:5],
    }
    all_ok &= bool(a_ok)

    # ------------------------------------------------------------------ #
    # B. PubMed only: topic query + MeSH filter + date window
    # ------------------------------------------------------------------ #
    b_dir = prepare_scenario(
        "scenario_b_pubmed_only",
        {
            "sources": ["pubmed"],
            "searchQueries": ["large language model"],
            "pubmedMeSH": ["Large Language Models"],
            "lookbackHours": 168,
            "maxItemsPerSource": 12,
            "requestDelaySecs": 0.05,
        },
    )
    rc, log, elapsed = run_actor(b_dir)
    last_log = log
    b_items = read_items(b_dir)
    b_ids = [i["id"] for i in b_items]
    b_summary = read_kv(b_dir, "SUMMARY") or {}
    b_problems = validate_records(b_items)
    b_with_abstract = [i for i in b_items if i["abstract"]]
    b_ok = (
        rc == 0
        and 0 < len(b_items) <= 12
        and len(b_ids) == len(set(b_ids))
        and all(i["source"] == "pubmed" and i["sources"] == ["pubmed"] for i in b_items)
        and all(i["pmid"] and i["pmid"] in i["pubmed_url"] for i in b_items)
        and all("Large Language Models" in i["mesh_terms"] for i in b_items)
        and len(b_with_abstract) > 0
        and all(i["title"] for i in b_items)
        and b_summary.get("sources_ok") == 1
        and b_summary.get("sources_failed") == 0
        and (b_summary.get("per_source") or {}).get("pubmed", {}).get("status") == "ok"
        and not b_problems
    )
    report["scenarios"]["B_pubmed_only"] = {
        "pass": bool(b_ok),
        "exit_code": rc,
        "elapsed_secs": round(elapsed, 1),
        "items": len(b_items),
        "items_with_abstract": len(b_with_abstract),
        "sample": [
            {"id": i["id"], "pmid": i["pmid"], "title": i["title"][:90], "mesh_terms": i["mesh_terms"][:3]}
            for i in b_items[:3]
        ],
        "summary": b_summary,
        "schema_problems": b_problems[:5],
    }
    all_ok &= bool(b_ok)

    # ------------------------------------------------------------------ #
    # C. Integrated search (arXiv + PubMed) + cross-source de-duplication
    # ------------------------------------------------------------------ #
    c_dir = prepare_scenario(
        "scenario_c_integrated_dedupe",
        {
            "sources": ["arxiv", "pubmed"],
            "searchQueries": ["RiboLoop"],
            "lookbackHours": 720,
            "maxItemsPerSource": 10,
            "requestDelaySecs": 0.05,
        },
    )
    rc, log, elapsed = run_actor(c_dir)
    last_log = log
    c_items = read_items(c_dir)
    c_ids = [i["id"] for i in c_items]
    c_summary = read_kv(c_dir, "SUMMARY") or {}
    c_problems = validate_records(c_items)
    c_merged = [
        i
        for i in c_items
        if set(i["sources"]) == {"arxiv", "pubmed"} and i["pmid"] == RiboLoop_PMID and i["arxiv_id"] == RiboLoop_ARXIV
    ]
    c_ok = (
        rc == 0
        and len(c_ids) == len(set(c_ids))
        and len(c_merged) == 1
        and "riboloop" in c_merged[0]["title"].lower()
        and c_merged[0]["arxiv_url"]
        and c_merged[0]["pubmed_url"]
        and c_merged[0]["pdf_url"]
        and c_merged[0]["pmcid"]
        and (c_summary.get("cross_source_merges") or 0) >= 1
        and (c_summary.get("duplicates") or 0) >= 1
        and c_summary.get("sources_ok") == 2
        and c_summary.get("sources_failed") == 0
        and check_accounting(c_items, c_summary)
        and not c_problems
    )
    report["scenarios"]["C_integrated_dedupe"] = {
        "pass": bool(c_ok),
        "exit_code": rc,
        "elapsed_secs": round(elapsed, 1),
        "items": len(c_items),
        "unique_ids": len(set(c_ids)),
        "merged_record": (
            {
                "id": c_merged[0]["id"],
                "sources": c_merged[0]["sources"],
                "arxiv_id": c_merged[0]["arxiv_id"],
                "pmid": c_merged[0]["pmid"],
                "pmcid": c_merged[0]["pmcid"],
                "title": c_merged[0]["title"][:90],
                "authors_count": len(c_merged[0]["authors"]),
                "mesh_terms": c_merged[0]["mesh_terms"][:3],
            }
            if c_merged
            else None
        ),
        "summary": c_summary,
        "schema_problems": c_problems[:5],
    }
    all_ok &= bool(c_ok)

    # ------------------------------------------------------------------ #
    # D. onlyNew monitor mode: first run delivers, immediate second run = 0
    # ------------------------------------------------------------------ #
    d_input = {
        "sources": ["pubmed"],
        "searchQueries": ["large language model"],
        "lookbackHours": 168,
        "maxItemsPerSource": 10,
        "onlyNew": True,
        "requestDelaySecs": 0.05,
    }
    d_dir = prepare_scenario("scenario_d_only_new", d_input)
    rc1, log1, el1 = run_actor(d_dir)
    d_run1 = read_items(d_dir)
    state1 = read_kv(d_dir, STATE_KEY, store=STATE_STORE) or {}
    first_ds = d_dir / "datasets" / "default"
    if first_ds.exists():
        shutil.move(str(first_ds), str(d_dir / "run1_dataset"))
    rc2, log2, el2 = run_actor(d_dir)
    last_log = log2
    d_run2 = read_items(d_dir)
    state2 = read_kv(d_dir, STATE_KEY, store=STATE_STORE) or {}
    d_summary2 = read_kv(d_dir, "SUMMARY") or {}
    d_ok = (
        rc1 == 0
        and rc2 == 0
        and len(d_run1) > 0
        and len(state1.get("seen_keys") or []) >= len(d_run1)
        and len(d_run2) == 0
        and (d_summary2.get("already_seen") or 0) >= len(d_run1)
        and d_summary2.get("pushed") == 0
        and state2.get("last_run_pushed") == 0
    )
    report["scenarios"]["D_only_new_monitor"] = {
        "pass": bool(d_ok),
        "exit_code_run1": rc1,
        "exit_code_run2": rc2,
        "run1_items": len(d_run1),
        "run2_items_after_rerun": len(d_run2),
        "state_seen_keys_after_run1": len(state1.get("seen_keys") or []),
        "run2_already_seen": d_summary2.get("already_seen"),
        "state_last_run_at": state2.get("last_run_at"),
        "elapsed_secs": [round(el1, 1), round(el2, 1)],
        "log_tail_run2": log2.strip().splitlines()[-3:],
    }
    all_ok &= bool(d_ok)

    # ------------------------------------------------------------------ #
    # E. Client-side keyword filters: include "medical", exclude "review"
    # ------------------------------------------------------------------ #
    e_dir = prepare_scenario(
        "scenario_e_keyword_filters",
        {
            "sources": ["pubmed"],
            "searchQueries": ["large language model"],
            "lookbackHours": 336,
            "maxItemsPerSource": 60,
            "keywords": ["medical"],
            "excludeKeywords": ["review"],
            "requestDelaySecs": 0.05,
        },
    )
    rc, log, elapsed = run_actor(e_dir)
    last_log = log
    e_items = read_items(e_dir)
    e_summary = read_kv(e_dir, "SUMMARY") or {}
    e_problems = validate_records(e_items)
    e_ok = (
        rc == 0
        and len(e_items) > 0
        and all("medical" in search_blob(i) for i in e_items)
        and all("review" not in search_blob(i) for i in e_items)
        and all(i["matched_keyword"] == "medical" for i in e_items)
        and (e_summary.get("filtered") or 0) > 0
        and e_summary.get("pushed") == len(e_items)
        and check_accounting(e_items, e_summary)
        and not e_problems
    )
    report["scenarios"]["E_keyword_filters"] = {
        "pass": bool(e_ok),
        "exit_code": rc,
        "elapsed_secs": round(elapsed, 1),
        "items_after_filters": len(e_items),
        "raw_before_filters": e_summary.get("raw"),
        "filtered_out": e_summary.get("filtered"),
        "sample": [{"id": i["id"], "title": i["title"][:90], "matched_keyword": i["matched_keyword"]} for i in e_items[:3]],
        "summary": e_summary,
        "schema_problems": e_problems[:5],
    }
    all_ok &= bool(e_ok)

    # ------------------------------------------------------------------ #
    # F. Author + period filter (PubMed): Topol EJ, last 30 days
    # ------------------------------------------------------------------ #
    f_dir = prepare_scenario(
        "scenario_f_author_window",
        {
            "sources": ["pubmed"],
            "authors": ["Topol EJ"],
            "lookbackHours": 720,
            "maxItemsPerSource": 10,
            "requestDelaySecs": 0.05,
        },
    )
    rc, log, elapsed = run_actor(f_dir)
    last_log = log
    f_items = read_items(f_dir)
    f_summary = read_kv(f_dir, "SUMMARY") or {}
    f_problems = validate_records(f_items)
    f_since = int(time.time()) - 720 * 3600 - 120
    f_ok = (
        rc == 0
        and len(f_items) > 0
        and all("topol" in " ".join(i["authors"]).lower() for i in f_items)
        and all(i["published_ts"] >= f_since for i in f_items)
        and all(i["matched_keyword"] == "" for i in f_items)
        and f_summary.get("pushed") == len(f_items)
        and not f_problems
    )
    report["scenarios"]["F_author_window_filter"] = {
        "pass": bool(f_ok),
        "exit_code": rc,
        "elapsed_secs": round(elapsed, 1),
        "items": len(f_items),
        "sample": [{"id": i["id"], "title": i["title"][:90], "authors": i["authors"][:2]} for i in f_items[:3]],
        "summary": f_summary,
        "schema_problems": f_problems[:5],
    }
    all_ok &= bool(f_ok)

    # ------------------------------------------------------------------ #
    # G. arXiv category + period filter only (no topic query)
    # ------------------------------------------------------------------ #
    g_dir = prepare_scenario(
        "scenario_g_arxiv_category_window",
        {
            "sources": ["arxiv"],
            "arxivCategories": ["cs.LG"],
            "lookbackHours": 48,
            "maxItemsPerSource": 5,
            "requestDelaySecs": 0.05,
        },
    )
    rc, log, elapsed = run_actor(g_dir)
    last_log = log
    g_items = read_items(g_dir)
    g_summary = read_kv(g_dir, "SUMMARY") or {}
    g_problems = validate_records(g_items)
    g_since = int(time.time()) - 48 * 3600 - 120
    g_ok = (
        rc == 0
        and 0 < len(g_items) <= 5
        and all("cs.LG" in i["categories"] for i in g_items)
        and all(i["source"] == "arxiv" and i["published_ts"] >= g_since for i in g_items)
        and all(i["matched_keyword"] == "" for i in g_items)
        and g_summary.get("sources_ok") == 1
        and not g_problems
    )
    report["scenarios"]["G_arxiv_category_window"] = {
        "pass": bool(g_ok),
        "exit_code": rc,
        "elapsed_secs": round(elapsed, 1),
        "items": len(g_items),
        "sample": [{"id": i["id"], "title": i["title"][:90], "published_at": i["published_at"]} for i in g_items[:3]],
        "summary": g_summary,
        "schema_problems": g_problems[:5],
    }
    all_ok &= bool(g_ok)

    # ------------------------------------------------------------------ #
    # H. Source failure isolation: arXiv raises -> PubMed still delivers
    # ------------------------------------------------------------------ #
    h_dir = prepare_scenario(
        "scenario_h_source_failure",
        {
            "sources": ["arxiv", "pubmed"],
            "searchQueries": ["machine learning"],
            "lookbackHours": 168,
            "maxItemsPerSource": 3,
            "requestDelaySecs": 0.05,
        },
    )
    h_code = (
        "import asyncio, sys\n"
        "sys.path.insert(0, '.')\n"
        "import src.main as m\n"
        "async def fake(client, cfg, collected_at):\n"
        "    raise RuntimeError('simulated arXiv outage')\n"
        "m.harvest_arxiv = fake\n"
        "asyncio.run(m.main())\n"
    )
    h_env = dict(os.environ)
    h_env["APIFY_LOCAL_STORAGE_DIR"] = str(h_dir)
    h_env["APIFY_LOG_LEVEL"] = "WARNING"
    t0 = time.time()
    h_proc = subprocess.run(
        [sys.executable, "-c", h_code],
        cwd=str(ACTOR_DIR),
        env=h_env,
        capture_output=True,
        text=True,
        timeout=300,
    )
    h_elapsed = time.time() - t0
    h_items = read_items(h_dir)
    h_summary = read_kv(h_dir, "SUMMARY") or {}
    h_per = h_summary.get("per_source") or {}
    h_problems = validate_records(h_items)
    h_ok = (
        h_proc.returncode == 0
        and h_summary.get("sources_failed") == 1
        and h_summary.get("sources_ok") == 1
        and (h_per.get("arxiv") or {}).get("status") == "error"
        and (h_per.get("pubmed") or {}).get("status") == "ok"
        and len(h_items) > 0
        and all(i["source"] == "pubmed" for i in h_items)
        and not h_problems
    )
    report["scenarios"]["H_source_failure_isolation"] = {
        "pass": bool(h_ok),
        "exit_code": h_proc.returncode,
        "elapsed_secs": round(h_elapsed, 1),
        "items": len(h_items),
        "per_source_status": {k: v.get("status") for k, v in h_per.items()},
        "summary": h_summary,
        "schema_problems": h_problems[:5],
        "log_tail": (h_proc.stdout or "").strip().splitlines()[-3:]
        + (h_proc.stderr or "").strip().splitlines()[-2:],
    }
    all_ok &= bool(h_ok)

    # ------------------------------------------------------------------ #
    # I. 429/5xx exponential backoff + Retry-After (mocked HTTP transport)
    # ------------------------------------------------------------------ #
    i_code = r'''
import asyncio, sys, time
sys.path.insert(0, '.')
import httpx
import src.main as m

calls = {"n": 0}
def handler(request):
    calls["n"] += 1
    if calls["n"] == 1:
        return httpx.Response(503, text="service unavailable")
    if calls["n"] == 2:
        return httpx.Response(429, headers={"Retry-After": "1"}, text="slow down")
    return httpx.Response(200, text="<feed/>")

async def run():
    t0 = time.time()
    c = m.HttpClient(0.0)
    await c._client.aclose()
    c._client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    txt = await c.get_text("https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi", {"db": "pubmed"}, "application/json")
    elapsed = time.time() - t0
    await c.aclose()
    print("RESULT", txt, "REQUESTS", c.requests, "ERRORS", c.errors, "CALLS", calls["n"], "ELAPSED %.2f" % elapsed)

asyncio.run(run())
'''
    i_proc = subprocess.run(
        [sys.executable, "-c", i_code],
        cwd=str(ACTOR_DIR),
        capture_output=True,
        text=True,
        timeout=120,
    )
    i_out = (i_proc.stdout or "").strip()
    i_vals: dict[str, str] = {}
    parts = i_out.split()
    for j in range(0, len(parts) - 1):
        if parts[j] in ("REQUESTS", "ERRORS", "CALLS", "ELAPSED"):
            i_vals[parts[j]] = parts[j + 1]
    i_elapsed = float(i_vals.get("ELAPSED", "0") or 0)
    i_ok = (
        i_proc.returncode == 0
        and i_out.startswith("RESULT <feed/>")
        and i_vals.get("REQUESTS") == "3"
        and i_vals.get("ERRORS") == "2"
        and i_vals.get("CALLS") == "3"
        and i_elapsed >= 2.0
    )
    report["scenarios"]["I_backoff_429_5xx"] = {
        "pass": bool(i_ok),
        "exit_code": i_proc.returncode,
        "output": i_out,
        "elapsed_secs": round(i_elapsed, 2),
        "note": "Mocked 503 (1.5s backoff) -> 429 Retry-After:1 -> 200 on the PubMed host; sender must retry and succeed.",
    }
    all_ok &= bool(i_ok)

    report["all_passed"] = bool(all_ok)
    (RESULTS_DIR / "test_report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2))
    (RESULTS_DIR / "last_run_stdout.txt").write_text(last_log)

    # Sample output: real normalized records from all scenarios
    sample_pool: list[dict] = []
    if c_merged:
        sample_pool.append(c_merged[0])
    sample_pool += a_items[:4]
    sample_pool += b_items[:4]
    sample_pool += e_items[:3]
    sample_pool += f_items[:2]
    sample_pool += g_items[:2]
    seen_ids: set[str] = set()
    deduped: list[dict] = []
    for it in sample_pool:
        if it["id"] in seen_ids:
            continue
        seen_ids.add(it["id"])
        deduped.append(it)
    (RESULTS_DIR / "sample_output.json").write_text(json.dumps(deduped[:12], ensure_ascii=False, indent=2))

    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if all_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
