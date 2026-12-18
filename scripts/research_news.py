#!/usr/bin/env python3
# scripts/research_news.py
"""
================================================================================
TFB Research News - v1.0.0 (news programme, N9 step 2: the all-name provider news collector)
================================================================================
WHY: config/research_news_v1.json 1.0.0 and config/research_news_sources_v1.json 1.0.0 (both frozen by ChatGPT on 18
  Dec 2026; SHA-256 pinned below) - the owner's request for news on every symbol, every session. The measured
  baseline was about 100-114 names a session from 4-7 domains.
WHAT, one run per session:
  - binds the eligible list BEFORE collecting (N2): the newest research names list (research_symbols), US common
    stocks of tier 1 that are not delisted - provisional provider codes under catalyst Q2 - stored with its SHA-256;
  - asks the provider's news API once per bound name for the window (the run's UTC date - 1 to that date), paging
    while a page is full up to MAX_PAGES (a still-full last page is "partial": never a silent truncation, N8);
  - keeps metadata only (N4, registry entry eodhd_news): the full article body in the answer's content field is
    discarded in memory before anything is kept, logged or sent anywhere; publisher links are never followed;
  - writes seven append-only tables, the run row last, every table read back against what was kept:
      research_news_sources   the registry as bound by the run (one row a source)
      research_news_fetches   every request: the address without the key, status, outcome, the answer's SHA-256
      research_news_items     every item revision first seen (stable item id, revision id, title, links, times)
      research_news_matches   item x provider symbol (method provider_tag; in the bound list or not)
      research_news_clusters  item -> story cluster (normalised title, version title-1)
      research_news_coverage  every bound name: found | none_found | partial | failed | budget_skipped |
                              rights_blocked (N2; only found and none_found count as covered)
      research_news_runs      the run: the bound list's SHA-256, counts, digests, the private operational scorecard
BUDGET (N8): the provider's own counter is read first (/api/user, free). The news ceiling is 10% of the verified daily
  allowance; the all-name sweep is planned first (5 calls a request) and a name that would pass the ceiling - or
  leave the provider's total above 90% of its allowance - is budget_skipped, never silently dropped.
NOT DONE HERE: no prediction, no score, no page, no decision (Q5). No AI classification. No other source. Wires and
  social platforms stay disabled by the registry. Logs are counts only; the key never leaves the request.
ENV: EODHD_API_KEY, GOOGLE_SHEETS_CREDENTIALS, TFB_BQ_PROJECT, TFB_BQ_DATASET, TFB_BQ_LOCATION,
  TFB_RESEARCH_NEWS (on by default; off = nothing is read).
Not a licensed financial adviser; the owner decides and executes every trade.
================================================================================
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import re
import sys
import threading
import time
import urllib.parse
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

import archive_market_series as ams  # same folder: the BigQuery session and the default opener
import archive_symbol_deep as asd    # same folder: table and load helpers
import capture_safety as cs          # same folder: a query read in full
import research_consensus as rc      # same folder: the reviewed fetch, strict decode, credential scan and digests
import research_history as rh        # same folder: env and field helpers

__version__ = "1.0.0"
PARSER_VERSION = "news-parser-1.0.0"
MATCHER_VERSION = "provider-tag-1"
CLUSTER_VERSION = "title-1"

ROOT = Path(__file__).resolve().parents[1]
NEWS_PATH = ROOT / "config" / "research_news_v1.json"
NEWS_SHA256 = "f30916a85ef038095e896d3b391ed21910d902c03df139254548ba0cd42dc56f"
SOURCES_PATH = ROOT / "config" / "research_news_sources_v1.json"
SOURCES_SHA256 = "ed08a50b3eefd538b3ec4b3145900bb294fcb061becd4db556ae5f535a242ddd"
SOURCE_ID = "eodhd_news"
NEWS_URL = "https://eodhd.com/api/news"
USER_URL = "https://eodhd.com/api/user"
UTC = _dt.timezone.utc
QUERY_LABEL = "research-news"
PAGE = 100
MAX_PAGES = 5
CALLS_PER_REQUEST = 5
BUDGET_SHARE = 0.10          # N8: the news ceiling, a share of the verified daily allowance
PROVIDER_GUARD = 0.90        # never take the provider's own total above this share of its allowance
ATTEMPTS = 2
KNOWN_DAYS = 7              # revisions first stored this many days back are not stored again
WORKERS = 6
STATUSES = ("found", "none_found", "partial", "failed", "budget_skipped", "rights_blocked")
_RUN = re.compile(r"rn2-\d{8}T\d{6}Z-[0-9a-f]{8}")
_SYM = re.compile(r"[A-Z0-9][A-Z0-9.\-]{0,14}\.US")
_PUBLISHED = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?(?:Z|[+-][0-9]{2}:[0-9]{2})")

TABLE_SOURCES, TABLE_FETCHES, TABLE_ITEMS = "research_news_sources", "research_news_fetches", "research_news_items"
TABLE_MATCHES, TABLE_CLUSTERS = "research_news_matches", "research_news_clusters"
TABLE_COVERAGE, TABLE_RUNS = "research_news_coverage", "research_news_runs"


def _f(name: str, typ: str, mode: str, desc: str) -> Dict[str, str]:
    return {"name": name, "type": typ, "mode": mode, "description": desc}


_S, _I, _T, _B, _D = "STRING", "INTEGER", "TIMESTAMP", "BOOLEAN", "DATE"
_RUNF = _f("news_run", _S, "REQUIRED", "the run (research_news_runs.news_run)")
_DEC = _f("decided_at", _T, "REQUIRED", "when the run decided (UTC)")
SCHEMAS: Dict[str, List[Dict[str, str]]] = {
    TABLE_SOURCES: [_RUNF, _f("source_id", _S, "REQUIRED", "registry id"), _f("tier", _S, "REQUIRED", "T1-T5"),
                    _f("status", _S, "REQUIRED", "approved | pending | hold"),
                    _f("retention_mode", _S, "REQUIRED", "raw_permitted | metadata_only | disabled"),
                    _f("registry_sha256", _S, "REQUIRED", "SHA-256 of the registry file"), _DEC],
    TABLE_FETCHES: [_RUNF, _f("fetch_id", _S, "REQUIRED", "symbol|page"), _f("symbol", _S, "REQUIRED", "bound name"),
                    _f("page", _I, "REQUIRED", "0-based page"), _f("url", _S, "REQUIRED", "the address, no key"),
                    _f("http", _I, "NULLABLE", "HTTP status"), _f("outcome", _S, "REQUIRED", "accepted or why not"),
                    _f("attempts", _I, "REQUIRED", "requests made for this page"),
                    _f("response_bytes", _I, "NULLABLE", "length of the accepted answer"),
                    _f("response_sha256", _S, "NULLABLE", "SHA-256 of the accepted answer (its bytes are not kept)"),
                    _f("items", _I, "NULLABLE", "items in the accepted answer"),
                    _f("retrieved_at", _T, "REQUIRED", "when the last attempt's read returned"), _DEC],
    TABLE_ITEMS: [_RUNF, _f("item_id", _S, "REQUIRED", "SHA-256 of source id and canonical URL"),
                  _f("revision_id", _S, "REQUIRED", "SHA-256 of the retained fields"),
                  _f("source_id", _S, "REQUIRED", "registry id"), _f("tier", _S, "REQUIRED", "T3"),
                  _f("document_type", _S, "REQUIRED", "news"),
                  _f("origin_publisher", _S, "NULLABLE", "the link's host"),
                  _f("distributor", _S, "NULLABLE", "newswire, when known"),
                  _f("aggregator", _S, "REQUIRED", "the provider through which it came"),
                  _f("primary_verified", _B, "REQUIRED", "primary evidence independently verified"),
                  _f("title", _S, "REQUIRED", "the title as given"),
                  _f("original_url", _S, "REQUIRED", "the link as given"),
                  _f("canonical_url", _S, "REQUIRED", "scheme and host lower-cased, fragment and tracking dropped"),
                  _f("published_at", _S, "REQUIRED", "the provider's date text as given"),
                  _f("published_precision", _S, "REQUIRED", "second | unknown"),
                  _f("first_seen_at", _T, "REQUIRED", "this revision's first retrieval by this collector"),
                  _f("retrieved_at", _T, "REQUIRED", "the page's retrieval"),
                  _f("verified_at", _T, "NULLABLE", "primary verification (none in 1.0.0)"),
                  _f("language", _S, "NULLABLE", "as given (the provider gives none)"),
                  _f("provider_symbols", _S, "REQUIRED", "JSON: the provider's symbol tags"),
                  _f("provider_tags", _S, "REQUIRED", "JSON: the provider's topic tags"),
                  _f("provider_sentiment", _S, "NULLABLE", "JSON: the provider's sentiment, kept apart (N6)"),
                  _f("retention_mode", _S, "REQUIRED", "metadata_only"),
                  _f("content_hash", _S, "REQUIRED", "SHA-256 of title and canonical URL (the permitted content)"),
                  _f("response_sha256", _S, "REQUIRED", "the answer it came in"),
                  _f("replayable", _B, "REQUIRED", "false: the original bytes are not kept"),
                  _f("parser_version", _S, "REQUIRED", "parser"), _DEC],
    TABLE_MATCHES: [_RUNF, _f("item_id", _S, "REQUIRED", "item"), _f("revision_id", _S, "REQUIRED", "revision"),
                    _f("symbol", _S, "REQUIRED", "a provider .US tag"), _f("method", _S, "REQUIRED", "provider_tag"),
                    _f("matcher_version", _S, "REQUIRED", "version"),
                    _f("role", _S, "REQUIRED", "tagged (roles are not distinguished in 1.0.0)"),
                    _f("in_bound", _B, "REQUIRED", "the symbol is in the bound list"), _DEC],
    TABLE_CLUSTERS: [_RUNF, _f("item_id", _S, "REQUIRED", "item"), _f("revision_id", _S, "REQUIRED", "revision"),
                     _f("cluster_id", _S, "REQUIRED", "SHA-256 of the normalised title"),
                     _f("cluster_version", _S, "REQUIRED", "title-1"), _DEC],
    TABLE_COVERAGE: [_RUNF, _f("session_date", _D, "REQUIRED", "the run's UTC date"),
                     _f("symbol", _S, "REQUIRED", "bound name"), _f("source_id", _S, "REQUIRED", "registry id"),
                     _f("status", _S, "REQUIRED", "|".join(STATUSES)),
                     _f("reason", _S, "NULLABLE", "why not found or none_found"),
                     _f("items", _I, "REQUIRED", "items returned for the window"),
                     _f("new_items", _I, "REQUIRED", "of them, revisions not stored before"),
                     _f("pages", _I, "REQUIRED", "pages fetched"), _DEC],
    TABLE_RUNS: [_RUNF, _DEC, _f("session_date", _D, "REQUIRED", "the run's UTC date"),
                 _f("window_from", _D, "REQUIRED", "first date asked"), _f("window_to", _D, "REQUIRED", "last date asked"),
                 _f("list_id", _S, "REQUIRED", "the research names list bound"),
                 _f("bound_names", _I, "REQUIRED", "names bound"),
                 _f("bound_sha256", _S, "REQUIRED", "SHA-256 of the bound names, sorted, one a line"),
                 _f("budget", _S, "REQUIRED", "JSON: allowance, used before, ceiling, planned, spent"),
                 _f("report", _S, "REQUIRED", "JSON: counts and the operational scorecard (private)"),
                 _f("report_sha256", _S, "REQUIRED", "SHA-256 of the report"),
                 _f("digests", _S, "REQUIRED", "JSON: rows and digest of every other table, as read back"),
                 _f("news_sha256", _S, "REQUIRED", "SHA-256 of research_news_v1.json"),
                 _f("sources_sha256", _S, "REQUIRED", "SHA-256 of research_news_sources_v1.json"),
                 _f("script_version", _S, "REQUIRED", "version"), _f("code_commit", _S, "NULLABLE", "commit"),
                 _f("run_id", _S, "NULLABLE", "workflow run")],
}
PARTITION = {TABLE_SOURCES: None, TABLE_FETCHES: "retrieved_at", TABLE_ITEMS: "first_seen_at", TABLE_MATCHES: None,
             TABLE_CLUSTERS: None, TABLE_COVERAGE: "session_date", TABLE_RUNS: None}
CLUSTER = {TABLE_SOURCES: ["source_id"], TABLE_FETCHES: ["symbol"], TABLE_ITEMS: ["item_id"], TABLE_MATCHES: ["symbol"],
           TABLE_CLUSTERS: ["cluster_id"], TABLE_COVERAGE: ["symbol"], TABLE_RUNS: ["list_id"]}
FIELDS = {t: tuple(f["name"] for f in s if f["name"] != "news_run") for t, s in SCHEMAS.items()}
TIMESTAMPS = ("decided_at", "retrieved_at", "first_seen_at", "verified_at")
DATES = ("session_date", "window_from", "window_to")
ORDER = (TABLE_SOURCES, TABLE_FETCHES, TABLE_ITEMS, TABLE_MATCHES, TABLE_CLUSTERS, TABLE_COVERAGE)


class Stop(RuntimeError):
    """A condition this script does not continue past."""


def _out(msg: str) -> None:
    print(f"[research-news] {msg}", flush=True)


def enabled() -> bool:
    return rh._env("TFB_RESEARCH_NEWS", "on").lower() not in ("off", "0", "false", "no")


def check_conventions(news: Path = NEWS_PATH, sources: Path = SOURCES_PATH) -> Dict[str, Any]:
    """Both frozen files by SHA-256, and the provider's registry entry as the collector needs it."""
    for path, want in ((news, NEWS_SHA256), (sources, SOURCES_SHA256)):
        try:
            got = rc.sha_bytes(path.read_bytes())
        except OSError:
            raise Stop(f"{path.name} is missing") from None
        if got != want:
            raise Stop(f"{path.name} is not the frozen 1.0.0")
    reg = json.loads(sources.read_text(encoding="utf-8"))
    entry = [s for s in reg["sources"] if s["source_id"] == SOURCE_ID]
    if len(entry) != 1 or entry[0]["status"] != "approved" or entry[0]["retention_mode"] != "metadata_only":
        raise Stop("the registry does not approve the provider's news as metadata_only")
    return reg


# --------------------------------------------------------------------------- the items
def canonical_url(link: str) -> str:
    """Scheme and host lower-cased, the fragment and utm_* parameters dropped; nothing else changes."""
    p = urllib.parse.urlsplit(link.strip())
    q = [(k, v) for k, v in urllib.parse.parse_qsl(p.query, keep_blank_values=True) if not k.lower().startswith("utm_")]
    return urllib.parse.urlunsplit((p.scheme.lower(), p.netloc.lower(), p.path, urllib.parse.urlencode(q), ""))


def norm_title(title: str) -> str:
    return " ".join(re.sub(r"[^0-9a-z]+", " ", title.lower()).split())


def _text(v: Any) -> bool:
    return isinstance(v, str) and not isinstance(v, rc.Num)


def parse_news(body: bytes, doc: Any) -> Dict[str, Any]:
    """The answer read: {items, malformed} or {refused}. The content field (the full article) is never copied: each
    item keeps only the permitted fields, so the article leaves memory with the answer."""
    if not isinstance(doc, list):
        return {"refused": "not a JSON list"}
    items, malformed = [], 0
    for r in doc:
        if not isinstance(r, dict):
            malformed += 1
            continue
        title, link, date = r.get("title"), r.get("link"), r.get("date")
        syms, tags, sent = r.get("symbols"), r.get("tags"), r.get("sentiment")
        if not (_text(title) and title.strip() and _text(link) and link.startswith(("https://", "http://"))
                and _text(date) and date.strip()):
            malformed += 1
            continue
        if not (isinstance(syms, list) and all(_text(s) for s in syms)) or \
                not (isinstance(tags, list) and all(_text(t) for t in tags)):
            malformed += 1
            continue
        keep_sent = None
        if isinstance(sent, dict) and all(isinstance(v, rc.Num) for v in sent.values()) and \
                all(_text(k) for k in sent):
            keep_sent = {k: str(v) for k, v in sorted(sent.items())}
        items.append({"title": title, "link": link, "date": date, "symbols": list(syms), "tags": list(tags),
                      "sentiment": keep_sent})
    return {"items": items, "malformed": malformed}


def item_rows(it: Dict[str, Any], bound: frozenset, response_sha: str, retrieved_at: str) -> Dict[str, Any]:
    canon = canonical_url(it["link"])
    item_id = rc.sha_text(SOURCE_ID + "\n" + canon)
    sent = json.dumps(it["sentiment"], sort_keys=True, separators=(",", ":")) if it["sentiment"] is not None else None
    retained = {"title": it["title"], "original_url": it["link"], "canonical_url": canon, "published_at": it["date"],
                "provider_symbols": json.dumps(it["symbols"], separators=(",", ":")),
                "provider_tags": json.dumps(it["tags"], separators=(",", ":")), "provider_sentiment": sent}
    revision_id = rc.sha_text(json.dumps(retained, sort_keys=True, separators=(",", ":")))
    item = dict(retained, item_id=item_id, revision_id=revision_id, source_id=SOURCE_ID, tier="T3",
                document_type="news", origin_publisher=urllib.parse.urlsplit(canon).hostname, distributor=None,
                aggregator="eodhd", primary_verified=False,
                published_precision="second" if _PUBLISHED.fullmatch(it["date"]) else "unknown",
                first_seen_at=retrieved_at, retrieved_at=retrieved_at, verified_at=None, language=None,
                retention_mode="metadata_only", content_hash=rc.sha_text(it["title"] + "\n" + canon),
                response_sha256=response_sha, replayable=False, parser_version=PARSER_VERSION)
    matches = [{"item_id": item_id, "revision_id": revision_id, "symbol": s, "method": "provider_tag",
                "matcher_version": MATCHER_VERSION, "role": "tagged", "in_bound": s in bound}
               for s in sorted(set(it["symbols"])) if s.endswith(".US")]
    cluster = {"item_id": item_id, "revision_id": revision_id, "cluster_id": rc.sha_text(norm_title(it["title"])),
               "cluster_version": CLUSTER_VERSION}
    return {"item": item, "matches": matches, "cluster": cluster}


# --------------------------------------------------------------------------- collection
def news_url(token: Optional[str], symbol: str, start: str, end: str, page: int) -> str:
    q = {"s": symbol, "from": start, "to": end, "limit": PAGE, "offset": page * PAGE, "fmt": "json"}
    if token:
        q = dict({"api_token": token}, **q)
    return NEWS_URL + "?" + urllib.parse.urlencode(q)


class Extra:
    """N8: the calls left after every planned name's first request - retries and further pages draw on them."""

    def __init__(self, calls: int) -> None:
        self.left, self._lock = max(0, calls), threading.Lock()

    def take(self) -> bool:
        with self._lock:
            if self.left < CALLS_PER_REQUEST:
                return False
            self.left -= CALLS_PER_REQUEST
            return True


def collect_name(symbol: str, token: str, start: str, end: str, opener: Callable[..., Any],
                 sleep: Callable[[float], None], now_fn: Callable[[], _dt.datetime], extra: Extra) -> Dict[str, Any]:
    """Every page of one name: {status, reason, pages: [{page, url, http, outcome, attempts, bytes, sha, items,
    retrieved_at, parsed}]}. The first request is planned; a retry or a further page needs extra budget, and without
    it the name is failed (a first page never answered) or partial (a further page not asked) - never silent."""
    pages: List[Dict[str, Any]] = []
    for page in range(MAX_PAGES):
        rec = {"page": page, "url": news_url(None, symbol, start, end, page), "http": None, "outcome": "", "attempts": 0,
               "bytes": None, "sha": None, "items": None, "retrieved_at": None, "parsed": []}
        if page and not extra.take():
            return {"status": "partial", "reason": "the news budget would be passed before the next page",
                    "pages": pages}
        for n in range(ATTEMPTS):
            if n:
                if not extra.take():
                    rec["outcome"] += "; no budget for a retry"
                    break
                sleep(2.0)
            rec["attempts"] += 1
            got = rc.fetch(news_url(token, symbol, start, end, page), opener, now_fn)
            rec["http"], rec["retrieved_at"] = got["http"], got["retrieved_at"]
            if not got["ok"]:
                rec["outcome"] = "not a complete HTTP 200"
                continue
            doc, why = rc.decode(got["body"])
            if why:
                rec["outcome"] = why
                continue
            if rc.carries_secret(got["body"], token, doc):
                rec["outcome"] = "the answer carries the credential"
                continue
            read = parse_news(got["body"], doc)
            if "refused" in read:
                rec["outcome"] = read["refused"]
                continue
            rec.update(outcome="accepted", bytes=len(got["body"]), sha=rc.sha_bytes(got["body"]),
                       items=len(read["items"]) + read["malformed"], parsed=read["items"])
            break
        if rec["retrieved_at"] is None:
            rec["retrieved_at"] = rc._stamp(now_fn())
        pages.append(rec)
        if rec["outcome"] != "accepted":
            return {"status": "failed", "reason": rec["outcome"], "pages": pages}
        if rec["items"] < PAGE:
            items = sum(len(p["parsed"]) for p in pages)
            return {"status": "found" if items else "none_found", "reason": None, "pages": pages}
    return {"status": "partial", "reason": f"more than {MAX_PAGES} full pages", "pages": pages}


def plan_budget(user: Dict[str, Any], names: int, today: str) -> Dict[str, Any]:
    """N8: the news ceiling is BUDGET_SHARE of the verified allowance; the all-name sweep is planned first."""
    try:
        limit = int(str(user.get("dailyRateLimit")))
        used = int(str(user.get("apiRequests")))
    except (TypeError, ValueError):
        raise Stop("the provider's allowance cannot be read: nothing is collected") from None
    if str(user.get("apiRequestsDate")) != today:
        used = 0                                   # the provider resets lazily: a counter of another day is spent
    ceiling = int(limit * BUDGET_SHARE)
    room = min(ceiling, max(0, int(limit * PROVIDER_GUARD) - used))
    affordable = room // CALLS_PER_REQUEST           # first requests, in name order; the rest draws on what is left
    return {"allowance": limit, "used_before": used, "ceiling": ceiling, "room": room,
            "planned_names": min(names, affordable), "calls_per_request": CALLS_PER_REQUEST}


def bound_list(rows: Sequence[Dict[str, Any]]) -> Tuple[str, List[str], str]:
    """The bound names: one list id, distinct valid .US codes, sorted; and their SHA-256."""
    ids = {str(r.get("list_id")) for r in rows}
    if len(ids) != 1 or not rh._LIST_ID.fullmatch(next(iter(ids))):
        raise Stop("the names list is not one list this script can read")
    names = sorted({str(r.get("symbol")) for r in rows})
    if not names or any(not _SYM.fullmatch(s) for s in names):
        raise Stop("the names list holds a code that is not a US provider code")
    return next(iter(ids)), names, rc.sha_text("\n".join(names))


def sql_bound(project: str, dataset: str) -> str:
    t = f"`{project}.{dataset}.research_symbols`"
    return (f"SELECT x.list_id, x.symbol FROM {t} AS x WHERE x.list_id = (SELECT list_id FROM {t} "
            f"ORDER BY captured_at DESC LIMIT 1) AND x.track = 'stock' AND x.tier = 1 AND NOT IFNULL(x.delisted, TRUE) "
            f"AND ENDS_WITH(x.symbol, '.US')")


def sql_known(project: str, dataset: str, since: str) -> str:
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", since):
        raise Stop("a read this script does not make")
    return (f"SELECT DISTINCT x.item_id, x.revision_id FROM `{project}.{dataset}.{TABLE_ITEMS}` AS x "
            f"WHERE DATE(x.first_seen_at) >= DATE '{since}'")


def sql_readback(project: str, dataset: str, table: str, run: str) -> str:
    if not _RUN.fullmatch(run or "") or table not in SCHEMAS:
        raise Stop("a read this script does not make")

    def col(k: str) -> str:
        if k in DATES:
            return f"CAST(x.{k} AS STRING) AS {k}"
        if k in TIMESTAMPS:
            return f"FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', x.{k}, 'UTC') AS {k}"
        return f"x.{k}"
    return (f"SELECT x.news_run, {', '.join(col(k) for k in FIELDS[table])} "
            f"FROM `{project}.{dataset}.{table}` AS x WHERE x.news_run = '{run}'")


def _percentile(xs: List[float], q: float) -> Optional[float]:
    if not xs:
        return None
    s = sorted(xs)
    return s[min(len(s) - 1, int(round(q * (len(s) - 1))))]


def scorecard(coverage: Sequence[Dict[str, Any]], items: Sequence[Dict[str, Any]], all_items: int,
              fetches: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    """N7's operational scorecard (private). News availability = found / (found + none_found) (binding N2)."""
    by = {s: sum(1 for c in coverage if c["status"] == s) for s in STATUSES}
    covered = by["found"] + by["none_found"]
    lat = []
    for it in items:
        if it["published_precision"] != "second":
            continue
        try:
            pub = _dt.datetime.fromisoformat(it["published_at"].replace("Z", "+00:00"))
            seen = _dt.datetime.fromisoformat(it["first_seen_at"].replace("Z", "+00:00"))
        except ValueError:
            continue
        lat.append((seen - pub).total_seconds() / 60.0)
    pages = len(fetches)
    return {"bound": len(coverage), "statuses": by,
            "collection_coverage": round(covered / len(coverage), 6) if coverage else None,
            "news_availability": round(by["found"] / covered, 6) if covered else None,
            "latency_minutes_median": _percentile(lat, 0.5), "latency_minutes_p90": _percentile(lat, 0.9),
            "latency_unknown": len(items) - len(lat),
            "items_returned": all_items, "new_revisions": len(items),
            "duplicate_rate": round(1 - len(items) / all_items, 6) if all_items else None,
            "failure_rate": round(sum(1 for f in fetches if f["outcome"] != "accepted") / pages, 6) if pages else None}


# --------------------------------------------------------------------------- the run
def run(session: Any, project: str, dataset: str, location: str, token: str, reg: Dict[str, Any], *,
        opener: Callable[..., Any], user_fn: Callable[[], Dict[str, Any]], sleep: Callable[[float], None],
        now_fn: Callable[[], _dt.datetime], write: bool, limit_names: Optional[int] = None,
        workers: int = WORKERS) -> Dict[str, Any]:
    rq = lambda sql: cs.query_all(session, project, location, sql, label=QUERY_LABEL)  # noqa: E731
    decided = now_fn().astimezone(UTC)
    today = decided.date()
    session_date, start, end = today.isoformat(), (today - _dt.timedelta(days=1)).isoformat(), today.isoformat()
    list_id, names, bound_sha = bound_list(rq(sql_bound(project, dataset)))       # N2: bound before collecting
    if limit_names is not None:
        names = names[:limit_names]
    bound = frozenset(names)
    budget = plan_budget(user_fn(), len(names), today.isoformat())
    asked = names[:budget["planned_names"]]
    known = {(str(r["item_id"]), str(r["revision_id"])) for r in rq(sql_known(project, dataset,
                                                                               (today - _dt.timedelta(days=KNOWN_DAYS)).isoformat()))} \
        if write else set()

    extra = Extra(budget["room"] - len(asked) * CALLS_PER_REQUEST)

    def one(sym: str) -> Tuple[str, Dict[str, Any]]:
        return sym, collect_name(sym, token, start, end, opener, sleep, now_fn, extra)
    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        results = dict(pool.map(one, asked))
    spent = sum(p["attempts"] for r in results.values() for p in r["pages"]) * CALLS_PER_REQUEST
    budget.update(spent=spent)
    stamp = rc._stamp(decided)
    fetches, items, matches, clusters, coverage = [], {}, [], [], []
    all_items = 0
    for sym in names:
        if sym not in results:
            coverage.append({"session_date": session_date, "symbol": sym, "source_id": SOURCE_ID,
                             "status": "budget_skipped", "reason": "the news budget would be passed", "items": 0,
                             "new_items": 0, "pages": 0})
            continue
        r = results[sym]
        n_items = n_new = 0
        for p in r["pages"]:
            fetches.append({"fetch_id": f"{sym}|{p['page']}", "symbol": sym, "page": p["page"], "url": p["url"],
                            "http": p["http"], "outcome": p["outcome"], "attempts": p["attempts"],
                            "response_bytes": p["bytes"], "response_sha256": p["sha"], "items": p["items"],
                            "retrieved_at": p["retrieved_at"]})
            for it in p["parsed"]:
                built = item_rows(it, bound, p["sha"], p["retrieved_at"])
                key = (built["item"]["item_id"], built["item"]["revision_id"])
                n_items += 1
                all_items += 1
                if key in known or key in items:
                    continue
                n_new += 1
                items[key] = built["item"]
                matches.extend(built["matches"])
                clusters.append(built["cluster"])
        coverage.append({"session_date": session_date, "symbol": sym, "source_id": SOURCE_ID, "status": r["status"],
                         "reason": r["reason"], "items": n_items, "new_items": n_new, "pages": len(r["pages"])})
    sources = [{"source_id": s["source_id"], "tier": s["tier"], "status": s["status"],
                "retention_mode": s["retention_mode"], "registry_sha256": SOURCES_SHA256} for s in reg["sources"]]
    card = scorecard(coverage, list(items.values()), all_items, fetches)
    report = {"session_date": session_date, "window": [start, end], "list_id": list_id, "bound": len(names),
              "asked": len(asked), "pages": len(fetches), "scorecard": card, "script_version": __version__}
    rows = {TABLE_SOURCES: sources, TABLE_FETCHES: fetches, TABLE_ITEMS: list(items.values()), TABLE_MATCHES: matches,
            TABLE_CLUSTERS: clusters, TABLE_COVERAGE: coverage}
    out = {"report": report, "budget": budget, "rows": rows, "bound_sha256": bound_sha, "list_id": list_id,
           "window": (start, end), "session_date": session_date, "decided": decided, "stamp": stamp}
    if write:
        out["news_run"] = publish(session, project, dataset, location, out)
    return out


def publish(session: Any, project: str, dataset: str, location: str, res: Dict[str, Any]) -> str:
    """Every table loaded, read back and compared with what was kept; only then the run row, read back too."""
    decided, stamp = res["decided"], res["stamp"]
    run_id_ = "rn2-" + decided.strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    gh_run = rh._env("GITHUB_RUN_ID")
    rq = lambda sql: cs.query_all(session, project, location, sql, label=QUERY_LABEL)  # noqa: E731
    for table in ORDER + (TABLE_RUNS,):
        asd.ensure_table(session, project, dataset, table,
                         spec=(SCHEMAS[table], PARTITION[table], CLUSTER[table], f"Research news: {table}; append-only"))
    kept = {t: [dict(r, news_run=run_id_, decided_at=stamp) for r in res["rows"][t]] for t in ORDER}
    for t in ORDER:
        if kept[t]:
            asd.load(session, project, dataset, location, t, None, kept[t], gh_run, schema=SCHEMAS[t],
                     disposition="WRITE_APPEND")
    digests = {}
    for t in ORDER:
        back = rq(sql_readback(project, dataset, t, run_id_))
        if len(back) != len(kept[t]) or any(b.get("news_run") != run_id_ for b in back) \
                or rc.rows_digest(back, FIELDS[t]) != rc.rows_digest(kept[t], FIELDS[t]):
            raise Stop(f"the rows written to {t} are not the rows kept: no run row is written")
        digests[t] = {"rows": len(back), "sha256": rc.rows_digest(back, FIELDS[t])}
    text = json.dumps(res["report"], sort_keys=True, separators=(",", ":"))
    row = {"news_run": run_id_, "decided_at": stamp, "session_date": res["session_date"],
           "window_from": res["window"][0], "window_to": res["window"][1], "list_id": res["list_id"],
           "bound_names": res["report"]["bound"], "bound_sha256": res["bound_sha256"],
           "budget": json.dumps(res["budget"], sort_keys=True, separators=(",", ":")), "report": text,
           "report_sha256": rc.sha_text(text), "digests": json.dumps(digests, sort_keys=True, separators=(",", ":")),
           "news_sha256": NEWS_SHA256, "sources_sha256": SOURCES_SHA256, "script_version": __version__,
           "code_commit": rh._env("GITHUB_SHA") or None, "run_id": gh_run or None}
    asd.load(session, project, dataset, location, TABLE_RUNS, None, [row], gh_run, schema=SCHEMAS[TABLE_RUNS],
             disposition="WRITE_APPEND")
    back = rq(sql_readback(project, dataset, TABLE_RUNS, run_id_))
    if len(back) != 1 or back[0].get("news_run") != run_id_ or any(k not in back[0] for k in FIELDS[TABLE_RUNS]) \
            or any(rc._norm(back[0][k]) != rc._norm(row.get(k)) for k in FIELDS[TABLE_RUNS]) \
            or rc.sha_text(str(back[0].get("report"))) != str(back[0].get("report_sha256")):
        raise Stop("the run row read back is not the one written: the publication is not valid")
    _out(f"recorded run {run_id_}: " + ", ".join(f"{t.replace('research_news_', '')} {digests[t]['rows']}" for t in ORDER))
    return run_id_


def provider_user(token: str, opener: Callable[..., Any], now_fn: Callable[[], _dt.datetime]) -> Dict[str, Any]:
    got = rc.fetch(USER_URL + "?" + urllib.parse.urlencode({"api_token": token, "fmt": "json"}), opener, now_fn)
    doc, why = rc.decode(got["body"]) if got["ok"] else (None, "not a complete HTTP 200")
    if why or not isinstance(doc, dict):
        raise Stop("the provider's allowance cannot be read: nothing is collected")
    return doc


def main(argv: Optional[Sequence[str]] = None, session: Any = None, opener: Callable[..., Any] = None,
         sleep: Callable[[float], None] = time.sleep,
         now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(UTC)) -> int:
    ap = argparse.ArgumentParser(description="The all-name provider news collector (metadata only). Decides nothing.")
    ap.add_argument("--write", action="store_true", help="append the seven tables, the run row last")
    ap.add_argument("--limit", type=int, default=None, help="collect at most this many bound names (dispatch checks)")
    ap.add_argument("--out", default="research_news.json", help="where the counts-only report is written")
    args = ap.parse_args(argv)
    if not enabled():
        _out("TFB_RESEARCH_NEWS is off: nothing was read")
        return 0
    project = rh._env("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36")
    dataset = rh._env("TFB_BQ_DATASET", "tfb_archive")
    location = rh._env("TFB_BQ_LOCATION", "US")
    try:
        reg = check_conventions()
        token = rh._env("EODHD_API_KEY")
        if not token:
            raise Stop("EODHD_API_KEY is missing")
        if args.limit is not None and not 1 <= args.limit <= 100000:
            raise Stop("--limit must be a positive number")
        op = opener or ams._default_opener
        res = run(session if session is not None else ams.make_session(), project, dataset, location, token, reg,
                  opener=op, user_fn=lambda: provider_user(token, op, now_fn), sleep=sleep, now_fn=now_fn,
                  write=args.write, limit_names=args.limit)
        card = res["report"]["scorecard"]
        Path(args.out).write_text(json.dumps(dict(res["report"], budget=res["budget"], recorded=bool(res.get("news_run")),
                                                  news_run=res.get("news_run")), sort_keys=True) + "\n",
                                  encoding="utf-8")
        _out(f"bound {card['bound']}, statuses {card['statuses']}, items {card['items_returned']} "
             f"({card['new_revisions']} new), pages {res['report']['pages']}, calls {res['budget']['spent']}")
        if not args.write:
            _out("not recorded (no --write)")
        return 0
    except Exception as exc:  # noqa: BLE001 - a public log never carries the key, a title or a symbol
        _out("stopped: " + (f"Stop: {exc}"[:300] if isinstance(exc, Stop) else type(exc).__name__))
        _out("at " + rh.where(exc))
        return 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
