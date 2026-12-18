#!/usr/bin/env python3
# scripts/research_news.py
"""
================================================================================
TFB Research News - v1.1.0 (news programme, N9 step 2: the all-name provider news collector)
================================================================================
WHY: config/research_news_v1.json 1.0.0 and config/research_news_sources_v1.json 1.0.0 (both frozen by ChatGPT on 18
  Dec 2026; SHA-256 pinned below) - the owner's request for news on every symbol, every day. The measured baseline
  was about 100-114 names a day from 4-7 domains.
1.1.0: the source registry is versioned (ruling of 18 Dec 2026 on registry 1.1.0). Each registry version is an
  immutable file pinned in REGISTRY_HISTORY; new runs bind only the current version (1.1.0), and an earlier run
  verifies against the version it recorded. An unknown hash does not verify; a missing or damaged pinned file stops
  the run; a permission that was later withdrawn never authorises new collection. Collection itself is unchanged.
WHAT, one run a day:
  - binds the eligible list BEFORE collecting (N2): the newest research names list, US common stocks of tier 1 that
    are not delisted - provisional provider codes under catalyst Q2, a first stage (Q1: tier 2 stays a coverage gap,
    its count recorded) - stored with its SHA-256. A limited sweep is a dry-run diagnostic only;
  - meters the provider BEFORE any news request (N8, review of 0ea24402 R3): the provider's own counter must be a
    verified counter of today or of an earlier day (an earlier day's is spent); the news ceiling is 10% of the
    allowance per UTC day ACROSS runs, kept in the durable ledger research_news_budget (a reservation written and
    read back before the first request, the unspent part released after collection; an interrupted run keeps its
    reservation); every request - dry runs included - is metered; spending stops at UTC midnight; requests share a
    minute throttle and a provider Retry-After is respected;
  - asks the provider's news once a name for the UTC date - 1 to that date (direction=1, offset paging, a full page
    followed up to MAX_PAGES); every attempt is kept as its own fetch row;
  - keeps metadata only (N4, registry entry eodhd_news): each item keeps only the permitted fields, so the article
    body in the answer's content field leaves memory with the answer; publisher links are never followed. An item
    is kept only when its title, link (a real http(s) address), calendar-valid date inside the window and symbol tags
    (the name asked among them) are valid; anything else is counted as rejected, never as coverage (R5);
  - a revision returned by several fetches is stored once, from its EARLIEST receipt (R6); a revision already stored
    by a COMMITTED run (one whose run row exists) is never stored again, so its first_seen_at stays its first (R1);
  - writes seven append-only tables, each read back, the run row last (decided_at sampled after collection):
      research_news_sources   the registry as bound by the run (one row a source)
      research_news_fetches   every attempt: the address without the key, status, outcome, the answer's SHA-256,
                              and the item revisions it returned
      research_news_items     every item revision first stored (stable item id, revision id, title, links, times)
      research_news_matches   item x provider symbol (method provider_tag; in the bound list or not)
      research_news_clusters  item -> story cluster (Unicode-normalised title, version title-2)
      research_news_coverage  every bound name: found | none_found | partial | failed | budget_skipped |
                              rights_blocked (N2; only found and none_found count as covered)
      research_news_runs      the run: the bound list's SHA-256, the budget, counts, digests, the private scorecard
    and the operational ledger research_news_budget (reservations and releases, outside the evidence tables).
PUBLIC SURFACE: the log and the report file hold a counts-only projection - no symbol, title, link, list id, key,
  scorecard or account counter (R2).
NOT DONE HERE: no prediction, no score, no page, no decision (Q5). No AI classification. No other source.
ENV: EODHD_API_KEY, GOOGLE_SHEETS_CREDENTIALS, TFB_BQ_PROJECT, TFB_BQ_DATASET, TFB_BQ_LOCATION,
  TFB_RESEARCH_NEWS (on by default; off = nothing is read).
Not a licensed financial adviser; the owner decides and executes every trade.
================================================================================
"""
from __future__ import annotations

import argparse
import datetime as _dt
import email.utils
import json
import math
import re
import statistics
import sys
import threading
import time
import unicodedata
import urllib.parse
import uuid
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

import archive_market_series as ams  # same folder: the BigQuery session and the default opener
import archive_symbol_deep as asd    # same folder: table and load helpers
import capture_safety as cs          # same folder: a query read in full
import research_consensus as rc      # same folder: the reviewed fetch, strict decode, credential scan and digests
import research_history as rh        # same folder: env and field helpers

__version__ = "1.1.0"
PARSER_VERSION = "news-parser-1.0.0"
MATCHER_VERSION = "provider-tag-1"
CLUSTER_VERSION = "title-2"

ROOT = Path(__file__).resolve().parents[1]
NEWS_PATH = ROOT / "config" / "research_news_v1.json"
NEWS_SHA256 = "f30916a85ef038095e896d3b391ed21910d902c03df139254548ba0cd42dc56f"
SOURCES_PATH = ROOT / "config" / "research_news_sources_v1_1_0.json"
SOURCES_SHA256 = "d0466fc0088713e0e364ca8001687d03b74f09e40c396f7b903feca1533248dd"
# Every registry version a run may have recorded: SHA-256 -> (version, immutable file). Never edited in place: a new
# version is a new file and a new line, reviewed before use.
REGISTRY_HISTORY: Dict[str, Tuple[str, Path]] = {
    "ed08a50b3eefd538b3ec4b3145900bb294fcb061becd4db556ae5f535a242ddd":
        ("1.0.0", ROOT / "config" / "research_news_sources_v1.json"),
    SOURCES_SHA256: ("1.1.0", SOURCES_PATH),
}
SOURCE_ID = "eodhd_news"
NEWS_URL = "https://eodhd.com/api/news"
USER_URL = "https://eodhd.com/api/user"
UTC = _dt.timezone.utc
QUERY_LABEL = "research-news"
SCOPE = "tier-1 US common stocks, not delisted (provisional first stage)"
PAGE = 100
MAX_PAGES = 5
CALLS_PER_REQUEST = 5
BUDGET_SHARE = 0.10          # N8: the news ceiling, a share of the verified daily allowance, per UTC day across runs
PROVIDER_GUARD = 0.90        # never take the provider's own total above this share of its allowance
EXTRA_MIN = 50               # calls reserved for retries and further pages, at least
ATTEMPTS = 2
RETRY_PAUSE = 2.0
MAX_RETRY_AFTER = 120.0      # a provider Retry-After longer than this ends the name (failed), never a hidden wait
PER_MINUTE = 600             # shared throttle, under the provider's 1,000 requests a minute
WORKERS = 6
STATUSES = ("found", "none_found", "partial", "failed", "budget_skipped", "rights_blocked")
UNAVAILABLE = ("matching_precision", "entity_recall", "cluster_precision")   # need reviewed evidence (R7)
_RUN = re.compile(r"rn2-\d{8}T\d{6}Z-[0-9a-f]{8}")
_SYM = re.compile(r"[A-Z0-9][A-Z0-9.\-]{0,14}\.US")
_DAY = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
_STAMP = re.compile(r"([0-9]{4}-[0-9]{2}-[0-9]{2})(?:[T ][0-9]{2}:[0-9]{2}(?::[0-9]{2}(?:\.[0-9]{1,9})?)?)?"
                    r"(Z|[+-][0-9]{2}:?[0-9]{2})?")
_PRECISE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?(?:Z|[+-][0-9]{2}:[0-9]{2})")

TABLE_SOURCES, TABLE_FETCHES, TABLE_ITEMS = "research_news_sources", "research_news_fetches", "research_news_items"
TABLE_MATCHES, TABLE_CLUSTERS = "research_news_matches", "research_news_clusters"
TABLE_COVERAGE, TABLE_RUNS, TABLE_BUDGET = "research_news_coverage", "research_news_runs", "research_news_budget"


def _f(name: str, typ: str, mode: str, desc: str) -> Dict[str, str]:
    return {"name": name, "type": typ, "mode": mode, "description": desc}


_S, _I, _T, _B, _D = "STRING", "INTEGER", "TIMESTAMP", "BOOLEAN", "DATE"
_RUNF = _f("news_run", _S, "REQUIRED", "the run (research_news_runs.news_run)")
_DEC = _f("decided_at", _T, "REQUIRED", "when the run decided (UTC), after collection")
SCHEMAS: Dict[str, List[Dict[str, str]]] = {
    TABLE_SOURCES: [_RUNF, _f("source_id", _S, "REQUIRED", "registry id"), _f("tier", _S, "REQUIRED", "T1-T5"),
                    _f("status", _S, "REQUIRED", "approved | pending | hold"),
                    _f("retention_mode", _S, "REQUIRED", "raw_permitted | metadata_only | disabled"),
                    _f("registry_sha256", _S, "REQUIRED", "SHA-256 of the registry file"), _DEC],
    TABLE_FETCHES: [_RUNF, _f("fetch_id", _S, "REQUIRED", "symbol|page|attempt"),
                    _f("symbol", _S, "REQUIRED", "bound name"), _f("page", _I, "REQUIRED", "0-based page"),
                    _f("attempt", _I, "REQUIRED", "1-based attempt"),
                    _f("url", _S, "REQUIRED", "the address, no key"), _f("http", _I, "NULLABLE", "HTTP status"),
                    _f("outcome", _S, "REQUIRED", "accepted or why not"),
                    _f("retry_after_s", _I, "NULLABLE", "the provider's Retry-After as validated seconds (never its text)"),
                    _f("complete", _B, "REQUIRED", "accepted, nothing rejected, within the limit and not a replay"),
                    _f("response_bytes", _I, "NULLABLE", "length of the accepted answer"),
                    _f("response_sha256", _S, "NULLABLE", "SHA-256 of the accepted answer (its bytes are not kept)"),
                    _f("returned", _I, "NULLABLE", "entries in the accepted answer"),
                    _f("kept", _I, "NULLABLE", "valid items in it"), _f("rejected", _I, "NULLABLE", "entries rejected"),
                    _f("revisions", _S, "NULLABLE", "JSON: [item_id, revision_id] of every valid item it returned"),
                    _f("retrieved_at", _T, "REQUIRED", "when this attempt's read returned"), _DEC],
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
                  _f("canonical_url", _S, "REQUIRED", "scheme and host lower-cased, fragment and utm_* dropped"),
                  _f("published_at", _S, "REQUIRED", "the provider's date text as given"),
                  _f("published_precision", _S, "REQUIRED", "second | unknown"),
                  _f("first_seen_at", _T, "REQUIRED", "the earliest receipt of this revision by this collector"),
                  _f("retrieved_at", _T, "REQUIRED", "that receipt's retrieval"),
                  _f("verified_at", _T, "NULLABLE", "primary verification (none in 1.0.0)"),
                  _f("language", _S, "NULLABLE", "as given (the provider gives none)"),
                  _f("provider_symbols", _S, "REQUIRED", "JSON: the provider's symbol tags"),
                  _f("provider_tags", _S, "REQUIRED", "JSON: the provider's topic tags"),
                  _f("provider_sentiment", _S, "NULLABLE", "JSON: the provider's sentiment, kept apart (N6)"),
                  _f("retention_mode", _S, "REQUIRED", "metadata_only"),
                  _f("content_hash", _S, "REQUIRED", "SHA-256 of title and canonical URL (the permitted content)"),
                  _f("response_sha256", _S, "REQUIRED", "the answer of the earliest receipt"),
                  _f("fetch_id", _S, "REQUIRED", "the fetch of the earliest receipt"),
                  _f("replayable", _B, "REQUIRED", "false: the original bytes are not kept"),
                  _f("parser_version", _S, "REQUIRED", "parser"), _DEC],
    TABLE_MATCHES: [_RUNF, _f("item_id", _S, "REQUIRED", "item"), _f("revision_id", _S, "REQUIRED", "revision"),
                    _f("symbol", _S, "REQUIRED", "a provider .US tag"), _f("method", _S, "REQUIRED", "provider_tag"),
                    _f("matcher_version", _S, "REQUIRED", "version"),
                    _f("role", _S, "REQUIRED", "tagged (roles are not distinguished in 1.0.0)"),
                    _f("in_bound", _B, "REQUIRED", "the symbol is in the bound list"), _DEC],
    TABLE_CLUSTERS: [_RUNF, _f("item_id", _S, "REQUIRED", "item"), _f("revision_id", _S, "REQUIRED", "revision"),
                     _f("cluster_id", _S, "REQUIRED", "SHA-256 of the normalised title"),
                     _f("cluster_version", _S, "REQUIRED", "title-2"), _DEC],
    TABLE_COVERAGE: [_RUNF, _f("collection_date", _D, "REQUIRED", "the run's UTC date (not a trading session)"),
                     _f("symbol", _S, "REQUIRED", "bound name"), _f("source_id", _S, "REQUIRED", "registry id"),
                     _f("status", _S, "REQUIRED", "|".join(STATUSES)),
                     _f("reason", _S, "NULLABLE", "why not found or none_found"),
                     _f("items", _I, "REQUIRED", "valid items returned for the window"),
                     _f("rejected", _I, "REQUIRED", "entries rejected"),
                     _f("new_items", _I, "REQUIRED", "revisions first stored from this name's fetches"),
                     _f("pages", _I, "REQUIRED", "pages asked"), _f("attempts", _I, "REQUIRED", "requests made"),
                     _DEC],
    TABLE_RUNS: [_RUNF, _DEC, _f("started_at", _T, "REQUIRED", "when the run started"),
                 _f("collection_date", _D, "REQUIRED", "the run's UTC date (not a trading session)"),
                 _f("window_from", _D, "REQUIRED", "first date asked"), _f("window_to", _D, "REQUIRED", "last date asked"),
                 _f("list_id", _S, "REQUIRED", "the research names list bound"),
                 _f("bound_names", _I, "REQUIRED", "names bound"),
                 _f("bound_sha256", _S, "REQUIRED", "SHA-256 of the bound names, sorted, one a line"),
                 _f("budget", _S, "REQUIRED", "JSON: allowance, used before, ceiling, reserved, spent"),
                 _f("report", _S, "REQUIRED", "JSON: counts and the operational scorecard (private)"),
                 _f("report_sha256", _S, "REQUIRED", "SHA-256 of the report"),
                 _f("digests", _S, "REQUIRED", "JSON: rows and digest of every other table, as read back"),
                 _f("news_sha256", _S, "REQUIRED", "SHA-256 of research_news_v1.json"),
                 _f("sources_sha256", _S, "REQUIRED", "SHA-256 of the source registry version bound (REGISTRY_HISTORY)"),
                 _f("script_version", _S, "REQUIRED", "version"), _f("code_commit", _S, "NULLABLE", "commit"),
                 _f("run_id", _S, "NULLABLE", "workflow run"),
                 _f("manifest_sha256", _S, "REQUIRED", "SHA-256 of every other field of this row, news_run included")],
    TABLE_BUDGET: [_RUNF, _f("budget_date", _D, "REQUIRED", "the UTC day the calls count against"),
                   _f("entry", _S, "REQUIRED", "reserve | release"),
                   _f("calls", _I, "REQUIRED", "provider calls: + reserved, - released"),
                   _f("recorded", _B, "REQUIRED", "the run was asked to record its evidence"),
                   _f("entered_at", _T, "REQUIRED", "when the entry was written")],
}
PARTITION = {TABLE_SOURCES: None, TABLE_FETCHES: "retrieved_at", TABLE_ITEMS: "first_seen_at", TABLE_MATCHES: None,
             TABLE_CLUSTERS: None, TABLE_COVERAGE: "collection_date", TABLE_RUNS: None, TABLE_BUDGET: "budget_date"}
CLUSTER = {TABLE_SOURCES: ["source_id"], TABLE_FETCHES: ["symbol"], TABLE_ITEMS: ["item_id"], TABLE_MATCHES: ["symbol"],
           TABLE_CLUSTERS: ["cluster_id"], TABLE_COVERAGE: ["symbol"], TABLE_RUNS: ["list_id"],
           TABLE_BUDGET: ["news_run"]}
FIELDS = {t: tuple(f["name"] for f in s if f["name"] != "news_run") for t, s in SCHEMAS.items()}
TIMESTAMPS = ("decided_at", "retrieved_at", "first_seen_at", "verified_at", "started_at", "entered_at")
DATES = ("collection_date", "window_from", "window_to", "budget_date")
ORDER = (TABLE_SOURCES, TABLE_FETCHES, TABLE_ITEMS, TABLE_MATCHES, TABLE_CLUSTERS, TABLE_COVERAGE)
REG_FIELDS = ("source_id", "tier", "status", "retention_mode", "registry_sha256")
MANIFEST_FIELDS = ("news_run",) + tuple(k for k in FIELDS[TABLE_RUNS] if k != "manifest_sha256")


def manifest_sha(row: Dict[str, Any]) -> str:
    """R4 of 47b6fc8d: one hash over every other run-row field, normalised as read back."""
    return rc.sha_text(json.dumps([rc._norm(row.get(k)) for k in MANIFEST_FIELDS], separators=(",", ":")))


class Stop(RuntimeError):
    """A condition this script does not continue past."""


def _out(msg: str) -> None:
    print(f"[research-news] {msg}", flush=True)


def enabled() -> bool:
    return rh._env("TFB_RESEARCH_NEWS", "on").lower() not in ("off", "0", "false", "no")


def _approves_provider(reg: Dict[str, Any]) -> bool:
    entry = [s for s in reg.get("sources", []) if isinstance(s, dict) and s.get("source_id") == SOURCE_ID]
    return len(entry) == 1 and entry[0].get("status") == "approved" and entry[0].get("retention_mode") == "metadata_only"


def registry_at(sha: str, history: Optional[Dict[str, Tuple[str, Path]]] = None) -> Optional[Dict[str, Any]]:
    """The registry version a run recorded, read from its pinned file. None for a hash that is not in the history
    (stored data that does not verify); a pinned file that is missing or not its hash stops the run."""
    history = REGISTRY_HISTORY if history is None else history
    if sha not in history:
        return None
    version, path = history[sha]
    try:
        got = rc.sha_bytes(path.read_bytes())
    except OSError:
        raise Stop(f"{path.name} (registry {version}) is missing") from None
    if got != sha:
        raise Stop(f"{path.name} is not the pinned registry {version}")
    return json.loads(path.read_text(encoding="utf-8"))


def source_rows(reg: Dict[str, Any], sha: str) -> List[Dict[str, Any]]:
    """The registry as a run binds it: one row a source, with the registry version's SHA-256."""
    return [{"source_id": s["source_id"], "tier": s["tier"], "status": s["status"],
             "retention_mode": s["retention_mode"], "registry_sha256": sha} for s in reg["sources"]]


def check_conventions(news: Optional[Path] = None, sources: Optional[Path] = None,
                      history: Optional[Dict[str, Tuple[str, Path]]] = None,
                      today: Optional[_dt.date] = None) -> Dict[str, Any]:
    """The frozen conventions, every pinned registry version, and the CURRENT registry's provider entry as the
    collector needs it: only the current version authorises collection (a later withdrawal is never overridden), and
    an entry past its review_by is suspended for new collection (earlier runs still verify against their version)."""
    news = NEWS_PATH if news is None else news
    sources = SOURCES_PATH if sources is None else sources
    history = REGISTRY_HISTORY if history is None else history
    for path, want in ((news, NEWS_SHA256), (sources, SOURCES_SHA256)):
        try:
            got = rc.sha_bytes(path.read_bytes())
        except OSError:
            raise Stop(f"{path.name} is missing") from None
        if got != want:
            raise Stop(f"{path.name} is not the frozen {'conventions' if path == news else 'current registry'}")
    if SOURCES_SHA256 not in history:
        raise Stop("the current registry is not in the registry history")
    for sha in history:
        registry_at(sha, history)
    reg = json.loads(sources.read_text(encoding="utf-8"))
    if not _approves_provider(reg):
        raise Stop("the registry does not approve the provider's news as metadata_only")
    review_by = next(s for s in reg["sources"] if s.get("source_id") == SOURCE_ID).get("review_by")
    if review_by is not None:
        today = _dt.datetime.now(UTC).date() if today is None else today
        try:
            due = _dt.date.fromisoformat(str(review_by))
        except ValueError:
            raise Stop("the provider's review_by is not a date: collection is suspended") from None
        if today > due:
            raise Stop("the provider's registry entry is past its review_by: collection is suspended")
    return reg


def _spec(table: str) -> Tuple[List[Dict[str, str]], Optional[str], List[str], str]:
    return SCHEMAS[table], PARTITION[table], CLUSTER[table], f"Research news: {table}; append-only"


# --------------------------------------------------------------------------- items
def canonical_url(link: str) -> str:
    """Scheme and host lower-cased, the fragment and utm_* parameters dropped; nothing else changes."""
    p = urllib.parse.urlsplit(link.strip())
    q = [(k, v) for k, v in urllib.parse.parse_qsl(p.query, keep_blank_values=True) if not k.lower().startswith("utm_")]
    return urllib.parse.urlunsplit((p.scheme.lower(), p.netloc.lower(), p.path, urllib.parse.urlencode(q), ""))


def norm_title(title: str) -> str:
    """Unicode-aware (R6): NFKC, case-folded, letters and digits of every script kept, everything else a space."""
    t = unicodedata.normalize("NFKC", title).casefold()
    return " ".join(re.sub(r"[\W_]+", " ", t).split())


def _text(v: Any) -> bool:
    """A JSON string (not a number's text) that is valid Unicode (no unpaired surrogate)."""
    if not isinstance(v, str) or isinstance(v, rc.Num):
        return False
    try:
        v.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def _link_ok(link: Any) -> Optional[str]:
    """The canonical URL of a real http(s) address, or None."""
    if not (_text(link) and link == link.strip() and not any(c.isspace() for c in link)):
        return None
    try:
        p = urllib.parse.urlsplit(link)
        host = p.hostname
        p.port                                            # a malformed port raises
        canon = canonical_url(link)
    except ValueError:
        return None
    if p.scheme.lower() not in ("http", "https") or not host or "." not in host.strip("."):
        return None
    return canon


def _date_ok(v: Any, start: str, end: str) -> Optional[str]:
    """'second' or 'unknown' for a calendar-valid date inside the window, else None. A stamp with an offset is
    placed by its UTC date or its date as written (either inside the window keeps it)."""
    m = _STAMP.fullmatch(v) if _text(v) else None
    if not m:
        return None
    off = m.group(2)
    if off and off != "Z" and (int(off[1:3]) > 14 or int(off[-2:]) > 59):
        return None                                       # no real offset (R5 of 2570e70b)
    try:
        t = _dt.datetime.fromisoformat(v.replace("Z", "+00:00"))
        days = {v[:10]}
        if t.tzinfo is not None:
            days.add(t.astimezone(UTC).date().isoformat())
    except (ValueError, OverflowError):
        return None
    if not any(start <= d <= end for d in days):
        return None
    return "second" if _PRECISE.fullmatch(v) else "unknown"


def parse_news(doc: Any, symbol: str, start: str, end: str) -> Dict[str, Any]:
    """The answer read: {items, rejected, returned} or {refused}. An entry is kept only when every permitted field is
    valid, its date lies in the window and the name asked is among its tags (R5). The content field (the article) is
    never copied, so it leaves memory with the answer."""
    if not isinstance(doc, list):
        return {"refused": "not a JSON list"}
    items, rejected = [], 0
    for r in doc:
        if not isinstance(r, dict):
            rejected += 1
            continue
        title, link, date = r.get("title"), r.get("link"), r.get("date")
        syms, tags, sent = r.get("symbols"), r.get("tags"), r.get("sentiment")
        canon = _link_ok(link)
        precision = _date_ok(date, start, end)
        if not (_text(title) and title.strip() and canon and precision
                and isinstance(syms, list) and all(_text(s) for s in syms) and symbol in syms
                and isinstance(tags, list) and all(_text(t) for t in tags)):
            rejected += 1
            continue
        keep_sent = None
        if isinstance(sent, dict) and sent and all(_text(k) for k in sent) and \
                all(isinstance(v, rc.Num) for v in sent.values()):
            keep_sent = {k: str(v) for k, v in sorted(sent.items())}
        items.append({"title": title, "link": link, "canonical": canon, "date": date, "precision": precision,
                      "symbols": list(syms), "tags": list(tags), "sentiment": keep_sent})
    return {"items": items, "rejected": rejected, "returned": len(doc)}


def item_rows(it: Dict[str, Any], bound: frozenset, response_sha: str, retrieved_at: str,
              fetch_id: str = "") -> Dict[str, Any]:
    canon = it.get("canonical") or canonical_url(it["link"])
    item_id = rc.sha_text(SOURCE_ID + "\n" + canon)
    sent = json.dumps(it["sentiment"], sort_keys=True, separators=(",", ":")) if it["sentiment"] is not None else None
    retained = {"title": it["title"], "original_url": it["link"], "canonical_url": canon, "published_at": it["date"],
                "provider_symbols": json.dumps(it["symbols"], separators=(",", ":")),
                "provider_tags": json.dumps(it["tags"], separators=(",", ":")), "provider_sentiment": sent}
    revision_id = rc.sha_text(json.dumps(retained, sort_keys=True, separators=(",", ":")))
    precision = it.get("precision") or ("second" if _PRECISE.fullmatch(it["date"]) else "unknown")
    item = dict(retained, item_id=item_id, revision_id=revision_id, source_id=SOURCE_ID, tier="T3",
                document_type="news", origin_publisher=urllib.parse.urlsplit(canon).hostname, distributor=None,
                aggregator="eodhd", primary_verified=False, published_precision=precision,
                first_seen_at=retrieved_at, retrieved_at=retrieved_at, verified_at=None, language=None,
                retention_mode="metadata_only", content_hash=rc.sha_text(it["title"] + "\n" + canon),
                response_sha256=response_sha, fetch_id=fetch_id, replayable=False, parser_version=PARSER_VERSION)
    matches = [{"item_id": item_id, "revision_id": revision_id, "symbol": s, "method": "provider_tag",
                "matcher_version": MATCHER_VERSION, "role": "tagged", "in_bound": s in bound}
               for s in sorted(set(it["symbols"])) if s.endswith(".US")]
    key = norm_title(it["title"]) or ("url " + canon)
    cluster = {"item_id": item_id, "revision_id": revision_id, "cluster_id": rc.sha_text(key),
               "cluster_version": CLUSTER_VERSION}
    return {"item": item, "matches": matches, "cluster": cluster}


# --------------------------------------------------------------------------- metering and transport
class Extra:
    """The run's meter (N8, R3): `first` calls for the planned first requests, `calls` for retries and further pages.
    Nothing is taken once the UTC day it was reserved for has ended (when a day and a clock are given)."""

    def __init__(self, calls: int, first: int = 0, day: Optional[str] = None,
                 now_fn: Optional[Callable[[], _dt.datetime]] = None) -> None:
        self.left, self.first, self.day, self.now_fn = max(0, calls), max(0, first), day, now_fn
        self.spent = 0
        self._lock = threading.Lock()

    def open(self) -> bool:
        return self.day is None or self.now_fn is None or self.now_fn().astimezone(UTC).date().isoformat() == self.day

    def take(self, first: bool = False) -> bool:
        with self._lock:
            if not self.open():
                return False
            if first and self.first >= CALLS_PER_REQUEST:
                self.first -= CALLS_PER_REQUEST
            elif self.left >= CALLS_PER_REQUEST:
                self.left -= CALLS_PER_REQUEST
            else:
                return False
            self.spent += CALLS_PER_REQUEST
            return True


class Throttle:
    """At most PER_MINUTE requests in any minute across workers, and nobody asks before a provider Retry-After."""

    def __init__(self, now_fn: Callable[[], _dt.datetime], sleep: Callable[[float], None],
                 per_minute: int = PER_MINUTE) -> None:
        self.now_fn, self.sleep, self.per_minute = now_fn, sleep, per_minute
        self.times: deque = deque()
        self.until: Optional[_dt.datetime] = None
        self.suspended = False
        self._lock = threading.Lock()

    def suspend(self) -> None:
        """A provider cooldown longer than this run waits: no further request from any name (R3 of 2570e70b)."""
        with self._lock:
            self.suspended = True

    def hold(self, seconds: float) -> None:
        with self._lock:
            t = self.now_fn() + _dt.timedelta(seconds=seconds)
            self.until = t if self.until is None or t > self.until else self.until

    def _pause(self, now: _dt.datetime) -> float:
        pause = 0.0
        if self.until is not None and now < self.until:
            pause = (self.until - now).total_seconds()
        while self.times and (now - self.times[0]).total_seconds() >= 60:
            self.times.popleft()
        if len(self.times) >= self.per_minute:
            pause = max(pause, 60 - (now - self.times[0]).total_seconds())
        return pause

    def wait(self) -> bool:
        """Admit one request, or False once suspended. The lock is never held while sleeping, and suspension and
        timing are checked again after every wake (R3 of 30e27797). A clock that did not move across a sleep (a test's
        frozen clock) is taken as the wait having been served."""
        last: Optional[_dt.datetime] = None
        while True:
            with self._lock:
                if self.suspended:
                    return False
                now = self.now_fn()
                pause = self._pause(now)
                if pause <= 0 or (last is not None and now <= last):
                    self.times.append(now)
                    return True
            last = now
            self.sleep(pause)


def _retry_after(v: Optional[str], now: _dt.datetime) -> Optional[int]:
    """The provider's delay in whole seconds - delta-seconds of any length, or an HTTP date - else None. The header's
    text itself is never kept (R2 of 2570e70b); storage keeps the value only up to a day (_stored)."""
    if v is None:
        return None
    v = str(v).strip()
    if re.fullmatch(r"[0-9]+", v):
        digits = v.lstrip("0") or "0"                 # never int() of an unbounded string (R3 of 47b6fc8d)
        return int(digits) if len(digits) <= 5 else 10 ** 6
    try:
        t = email.utils.parsedate_to_datetime(v)
    except (TypeError, ValueError, IndexError):
        return None
    if t is None:
        return None
    if t.tzinfo is None:
        t = t.replace(tzinfo=UTC)
    return max(0, math.ceil((t - now).total_seconds()))


def _stored(secs: Optional[int]) -> Optional[int]:
    return secs if secs is not None and 0 <= secs <= 86400 else None


def fetch(url: str, opener: Callable[..., Any], now_fn: Callable[[], _dt.datetime]) -> Dict[str, Any]:
    """The reviewed research_consensus transport, with the provider's Retry-After kept (from an answer or an
    HTTPError)."""
    seen: Dict[str, Optional[str]] = {"retry_after": None}

    def note(headers: Any) -> None:
        try:
            for k, v in (headers or {}).items():
                if str(k).lower() == "retry-after":
                    seen["retry_after"] = str(v)
        except Exception:  # noqa: BLE001
            pass

    def watch(req: Any, timeout: float) -> Any:
        try:
            resp = opener(req, timeout)
        except Exception as exc:  # noqa: BLE001 - re-raised for the transport to judge
            note(getattr(exc, "headers", None))
            raise
        note(getattr(resp, "headers", None))
        return resp
    got = rc.fetch(url, watch, now_fn)
    got["retry_after"] = seen["retry_after"]
    return got


def news_url(token: Optional[str], symbol: str, start: str, end: str, page: int) -> str:
    q = {"s": symbol, "from": start, "to": end, "direction": 1, "limit": PAGE, "offset": page * PAGE, "fmt": "json"}
    if token:
        q = dict({"api_token": token}, **q)
    return NEWS_URL + "?" + urllib.parse.urlencode(q)


def collect_name(symbol: str, token: str, start: str, end: str, opener: Callable[..., Any],
                 sleep: Callable[[float], None], now_fn: Callable[[], _dt.datetime], extra: Extra,
                 throttle: Optional[Throttle] = None) -> Dict[str, Any]:
    """Every page of one name: {status, reason, attempts: [...], pages}. Coverage only for a complete, valid answer:
    a valid empty list is none_found, valid items found; an answer with no valid entry failed; valid with rejected
    entries, a page failed after the first, a full page that adds nothing, or more than MAX_PAGES full pages partial
    (R5). Every attempt is kept, and marked complete only when accepted, with nothing rejected, within the limit and
    not a replay (R7, R6 of 2570e70b). The throttle is passed BEFORE the meter is charged, so a request never goes
    out on a day its charge does not belong to (R3 of 2570e70b)."""
    attempts: List[Dict[str, Any]] = []
    seen: set = set()
    kept = rejected = pages = 0

    def end_(status: str, reason: Optional[str]) -> Dict[str, Any]:
        return {"status": status, "reason": reason, "attempts": attempts, "pages": pages, "items": kept,
                "rejected": rejected}

    paused = "the provider asked this collector to pause longer than it waits"
    for page in range(MAX_PAGES):
        accepted = None
        why = "no attempt"
        for n in range(ATTEMPTS):
            first = page == 0 and n == 0
            if throttle is not None and not throttle.wait():
                if first:
                    return end_("failed", paused)
                why += "; " + paused
                break
            if not extra.take(first=first):
                if first:
                    return end_("budget_skipped", "the news budget for the day cannot reach this name")
                why += "; no budget for another request"
                break
            if n == 0:
                pages += 1
            got = fetch(news_url(token, symbol, start, end, page), opener, now_fn)
            rec = {"symbol": symbol, "page": page, "attempt": n + 1, "url": news_url(None, symbol, start, end, page),
                   "http": got["http"], "outcome": "", "retry_after_s": None,
                   "complete": False, "response_bytes": None, "response_sha256": None, "returned": None, "kept": None,
                   "rejected": None, "revisions": None, "retrieved_at": got["retrieved_at"], "parsed": []}
            attempts.append(rec)
            delay = _retry_after(got.get("retry_after"), now_fn())
            rec["retry_after_s"] = _stored(delay)
            if got["http"] == 429:
                wait = delay if delay is not None else 60   # a long delay is never shortened (R3 of 30e27797)
                rec["outcome"] = why = "rate limited (HTTP 429)"
                if wait > MAX_RETRY_AFTER:
                    if throttle is not None:
                        throttle.suspend()
                    why += "; " + paused
                    break
                if throttle is not None:
                    throttle.hold(wait)                     # every name waits, this one included
                else:
                    sleep(wait)
                continue
            if not got["ok"]:
                rec["outcome"] = why = "not a complete HTTP 200"
            else:
                doc, bad = rc.decode(got["body"])
                if bad:
                    rec["outcome"] = why = bad
                elif rc.carries_secret(got["body"], token, doc):
                    rec["outcome"] = why = "the answer carries the credential"
                elif isinstance(doc, list) and len(doc) > PAGE:
                    rec["outcome"] = why = "more entries than the limit asked: not the page asked for"
                else:
                    read = parse_news(doc, symbol, start, end)
                    if "refused" in read:
                        rec["outcome"] = why = read["refused"]
                    else:
                        rec.update(outcome="accepted", response_bytes=len(got["body"]),
                                   response_sha256=rc.sha_bytes(got["body"]), returned=read["returned"],
                                   kept=len(read["items"]), rejected=read["rejected"], parsed=read["items"],
                                   complete=read["rejected"] == 0)
                        accepted = rec
                        break
            if n + 1 < ATTEMPTS:
                sleep(RETRY_PAUSE)
        if accepted is None:
            return end_("failed" if page == 0 else "partial", why if page == 0 else f"page {page + 1}: {why}")
        kept += accepted["kept"]
        rejected += accepted["rejected"]
        ids = {rc.sha_text(SOURCE_ID + "\n" + it["canonical"]) for it in accepted["parsed"]}
        fresh = ids - seen
        seen |= ids
        if accepted["returned"] < PAGE:
            break
        if not accepted["kept"]:
            break                                   # a full page with nothing valid: no further page proves more
        if not fresh:
            accepted["complete"] = False
            return end_("partial", f"page {page + 1} repeated earlier items: paging made no progress")
    else:
        return end_("partial", f"more than {MAX_PAGES} full pages")
    if rejected and kept:
        return end_("partial", f"{rejected} returned entr{'y' if rejected == 1 else 'ies'} rejected")
    if rejected:
        return end_("failed", f"no valid entry: {rejected} rejected")
    return end_("found" if kept else "none_found", None)


def plan_budget(user: Dict[str, Any], names: int, today: str, reserved: int = 0,
                outstanding: int = 0) -> Dict[str, Any]:
    """N8 and R3: the news ceiling is BUDGET_SHARE of a VERIFIED allowance per UTC day, less what runs of the day
    reserved; the provider's total never passes PROVIDER_GUARD, counting the reservations of runs still open
    (`outstanding`, not yet in the provider's counter; a closed run's spend is in the counter and not counted again).
    Only a valid counter of an earlier day is reset; a missing, impossible or future date, or a negative number,
    authorizes nothing."""
    try:
        limit = int(str(user.get("dailyRateLimit")))
        used = int(str(user.get("apiRequests")))
    except (TypeError, ValueError):
        raise Stop("the provider's allowance cannot be read: nothing is collected") from None
    date = user.get("apiRequestsDate")
    if not (_text(date) and _DAY.fullmatch(date)):
        raise Stop("the provider's counter gives no day: nothing is collected")
    try:
        counted = _dt.date.fromisoformat(date).isoformat()
    except ValueError:
        raise Stop("the provider's counter gives an impossible day: nothing is collected") from None
    if limit <= 0 or used < 0 or counted > today:
        raise Stop("the provider's counter is not a verified counter of today: nothing is collected")
    if counted < today:
        used = 0                                   # a verified counter of an earlier day is spent
    ceiling = int(limit * BUDGET_SHARE)
    room = max(0, min(ceiling - max(0, reserved), int(limit * PROVIDER_GUARD) - used - max(0, outstanding)))
    planned = min(names, room // CALLS_PER_REQUEST)
    first = planned * CALLS_PER_REQUEST
    extra = min(room - first, max(EXTRA_MIN, first // 4))
    return {"allowance": limit, "used_before": used, "counter_day": counted, "ceiling": ceiling,
            "reserved_before": reserved, "outstanding": outstanding, "guard": int(limit * PROVIDER_GUARD),
            "room": room, "planned_names": planned, "reserve": first + extra,
            "first_calls": first, "extra_calls": extra, "calls_per_request": CALLS_PER_REQUEST}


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


def sql_gap(project: str, dataset: str, list_id: str) -> str:
    if not rh._LIST_ID.fullmatch(list_id or ""):
        raise Stop("a read this script does not make")
    return (f"SELECT COUNT(*) AS n FROM `{project}.{dataset}.research_symbols` AS x WHERE x.list_id = '{list_id}' "
            f"AND x.track = 'stock' AND x.tier = 2 AND NOT IFNULL(x.delisted, TRUE)")


def sql_known(project: str, dataset: str, day: str) -> str:
    """R1: every revision stored by a run that has a run row, up to and including `day` - durable, not a window: a
    revision first stored long ago is still known, and an orphan of an interrupted run is not. Each row names its
    run, so only runs whose manifest verifies (valid_runs) are trusted (R4 of 2570e70b)."""
    if not _DAY.fullmatch(day or ""):
        raise Stop("a read this script does not make")
    return (f"SELECT DISTINCT x.item_id, x.revision_id, x.news_run FROM `{project}.{dataset}.{TABLE_ITEMS}` AS x "
            f"JOIN `{project}.{dataset}.{TABLE_RUNS}` AS r ON r.news_run = x.news_run "
            f"WHERE DATE(x.first_seen_at) <= DATE '{day}'")


def verify_origin(rq: Callable[[str], List[Dict[str, Any]]], project: str, dataset: str, run: str) -> bool:
    """An origin run is proof of a commit only when it has ONE run row whose manifest hash and report hash match,
    whose conventions pin is this version's, whose registry hash is a version in REGISTRY_HISTORY that approved the
    provider and whose source rows are that version's, whose bound-list SHA-256 and count are those of its coverage
    rows, and whose digests equal every evidence table of the run as read back now (R4 of 2570e70b, 30e27797 and
    47b6fc8d). A read that FAILS is not evidence of damage: it is raised, so the run stops before publishing instead
    of recording a duplicate; so is a pinned registry file that is missing or damaged."""
    if not _RUN.fullmatch(run or ""):
        return False                                  # a stored run id this collector never writes
    man = rq(sql_readback(project, dataset, TABLE_RUNS, run))
    if len(man) != 1:
        return False
    tables = {t: rq(sql_readback(project, dataset, t, run)) for t in ORDER}
    m = man[0]
    sha = str(m.get("sources_sha256"))
    reg = registry_at(sha)        # the version the run recorded: outside the try, a damaged pinned file stops the run
    try:
        if manifest_sha(m) != str(m.get("manifest_sha256")):
            return False
        report = m.get("report")
        if not isinstance(report, str) or rc.sha_text(report) != str(m.get("report_sha256")):
            return False
        if str(m.get("news_sha256")) != NEWS_SHA256:
            return False
        if reg is None or not _approves_provider(reg):     # a hash outside the history does not verify
            return False
        want = sorted(tuple(str(r[k]) for k in REG_FIELDS) for r in source_rows(reg, sha))
        if sorted(tuple(str(r.get(k)) for k in REG_FIELDS) for r in tables[TABLE_SOURCES]) != want:
            return False
        digests = json.loads(str(m.get("digests")))
        for t in ORDER:
            d = digests.get(t) or {}
            if str(d.get("rows")) != str(len(tables[t])) or d.get("sha256") != rc.rows_digest(tables[t], FIELDS[t]):
                return False
        names = sorted(str(c.get("symbol")) for c in tables[TABLE_COVERAGE])
        return rc.sha_text("\n".join(names)) == str(m.get("bound_sha256")) and str(m.get("bound_names")) == str(len(names))
    except (Stop, ValueError, TypeError, KeyError, AttributeError):   # stored data that does not verify
        return False


def sql_ledger_runs(project: str, dataset: str, day: str) -> str:
    if not _DAY.fullmatch(day or ""):
        raise Stop("a read this script does not make")
    return (f"SELECT x.news_run, SUM(CASE WHEN x.entry = 'reserve' THEN x.calls ELSE 0 END) AS reserved, "
            f"SUM(CASE WHEN x.entry = 'release' THEN 1 ELSE 0 END) AS closes "
            f"FROM `{project}.{dataset}.{TABLE_BUDGET}` AS x WHERE x.budget_date = DATE '{day}' GROUP BY x.news_run")


def open_reservations(rows: Sequence[Dict[str, Any]], own: str) -> int:
    """Calls reserved by OTHER runs of the day that have not closed (no release entry yet): not in the provider's
    counter yet, so they count against the provider guard."""
    return sum(int(str(r.get("reserved") or 0)) for r in rows
               if str(r.get("news_run")) != own and int(str(r.get("closes") or 0)) == 0)


def sql_reserved(project: str, dataset: str, day: str) -> str:
    if not _DAY.fullmatch(day or ""):
        raise Stop("a read this script does not make")
    return (f"SELECT COALESCE(SUM(x.calls), 0) AS reserved FROM `{project}.{dataset}.{TABLE_BUDGET}` AS x "
            f"WHERE x.budget_date = DATE '{day}'")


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


def _percentile(xs: Sequence[float], q: float) -> Optional[float]:
    if not xs:
        return None
    s = sorted(xs)
    return s[max(0, math.ceil(q * len(s)) - 1)]


def scorecard(coverage: Sequence[Dict[str, Any]], new_items: Sequence[Dict[str, Any]], receipts: int,
              distinct: int, attempts: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    """N7's operational scorecard (private). News availability = found / (found + none_found) (binding N2); the
    failure rate is per attempt (R7); latency uses the stored new revisions with a precise time."""
    by = {s: sum(1 for c in coverage if c["status"] == s) for s in STATUSES}
    covered = by["found"] + by["none_found"]
    lat = []
    for it in new_items:
        if it["published_precision"] != "second":
            continue
        try:
            pub = _dt.datetime.fromisoformat(it["published_at"].replace("Z", "+00:00"))
            seen = _dt.datetime.fromisoformat(it["first_seen_at"].replace("Z", "+00:00"))
        except ValueError:
            continue
        lat.append((seen - pub).total_seconds() / 60.0)
    n = len(attempts)
    return {"scope": SCOPE, "bound": len(coverage), "statuses": by,
            "collection_coverage": round(covered / len(coverage), 6) if coverage else None,
            "news_availability": round(by["found"] / covered, 6) if covered else None,
            "latency_minutes_median": round(statistics.median(lat), 6) if lat else None,
            "latency_minutes_p90": round(_percentile(lat, 0.9), 6) if lat else None,
            "latency_unknown": len(new_items) - len(lat),
            "items_returned": receipts, "distinct_revisions": distinct, "new_revisions": len(new_items),
            "duplicate_rate": round(1 - distinct / receipts, 6) if receipts else None,
            "rejected_entries": sum(c.get("rejected", 0) for c in coverage),
            "attempts": n, "failure_rate": round(sum(not a["complete"] for a in attempts) / n, 6) if n else None,
            "unavailable": list(UNAVAILABLE)}


def public_view(report: Dict[str, Any], recorded: bool, news_run: Optional[str]) -> Dict[str, Any]:
    """R2: the counts-only projection for logs and the uploaded file."""
    card = report["scorecard"]
    return {"collection_date": report["collection_date"], "bound": card["bound"], "statuses": card["statuses"],
            "attempts": card["attempts"], "items_returned": card["items_returned"],
            "new_revisions": card["new_revisions"], "recorded": recorded, "news_run": news_run,
            "script_version": __version__}


# --------------------------------------------------------------------------- the run
def _ledger(session: Any, project: str, dataset: str, location: str, run_id_: str, rows: List[Dict[str, Any]],
            gh_run: str) -> None:
    """Append ledger entries and prove them by reading the run's entries back."""
    rq = lambda sql: cs.query_all(session, project, location, sql, label=QUERY_LABEL)  # noqa: E731
    before = rq(sql_readback(project, dataset, TABLE_BUDGET, run_id_))
    asd.load(session, project, dataset, location, TABLE_BUDGET, None, rows, gh_run, schema=SCHEMAS[TABLE_BUDGET],
             disposition="WRITE_APPEND")
    back = rq(sql_readback(project, dataset, TABLE_BUDGET, run_id_))
    want = [dict(r) for r in before] + [dict(r) for r in rows]
    if rc.rows_digest(back, FIELDS[TABLE_BUDGET]) != rc.rows_digest(want, FIELDS[TABLE_BUDGET]):
        raise Stop("the budget ledger read back is not what was written: nothing more is spent")


def run(session: Any, project: str, dataset: str, location: str, token: str, reg: Dict[str, Any], *,
        opener: Callable[..., Any], user_fn: Callable[[], Dict[str, Any]], sleep: Callable[[float], None],
        now_fn: Callable[[], _dt.datetime], write: bool, limit_names: Optional[int] = None,
        workers: int = WORKERS) -> Dict[str, Any]:
    if write and limit_names is not None:
        raise Stop("--limit is a dry-run diagnostic: a limited write would certify a subset of the bound list")
    rq = lambda sql: cs.query_all(session, project, location, sql, label=QUERY_LABEL)  # noqa: E731
    started = now_fn().astimezone(UTC)
    today = started.date()
    collection_date, start, end = today.isoformat(), (today - _dt.timedelta(days=1)).isoformat(), today.isoformat()
    run_id_ = "rn2-" + started.strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    gh_run = rh._env("GITHUB_RUN_ID")
    list_id, names, bound_sha = bound_list(rq(sql_bound(project, dataset)))       # N2: bound before collecting
    list_names, list_sha = len(names), bound_sha
    if limit_names is not None:
        names = names[:limit_names]
        bound_sha = rc.sha_text("\n".join(names))
    bound = frozenset(names)
    user = user_fn()
    plan_budget(user, len(names), collection_date)                                  # the counter, verified first
    for table in (ORDER + (TABLE_RUNS, TABLE_BUDGET)) if write else (TABLE_BUDGET,):
        asd.ensure_table(session, project, dataset, table, spec=_spec(table))
    reserved = int(str(rq(sql_reserved(project, dataset, collection_date))[0]["reserved"]))
    budget = plan_budget(user, len(names), collection_date, reserved,
                         open_reservations(rq(sql_ledger_runs(project, dataset, collection_date)), run_id_))
    if budget["reserve"] > 0:
        _ledger(session, project, dataset, location, run_id_,
                [{"news_run": run_id_, "budget_date": collection_date, "entry": "reserve", "calls": budget["reserve"],
                  "recorded": write, "entered_at": rc._stamp(now_fn())}], gh_run)
        # R3 of 2570e70b and 30e27797: another invocation may have reserved or spent between the reads and this
        # append. AFTER the append, the day's ledger and a FRESH provider counter are read again: if the news total
        # passes the ceiling, or this reservation plus the other open ones passes the provider guard, this run gives
        # its whole reservation back and spends nothing.
        total = int(str(rq(sql_reserved(project, dataset, collection_date))[0]["reserved"]))
        others = open_reservations(rq(sql_ledger_runs(project, dataset, collection_date)), run_id_)
        fresh = plan_budget(user_fn(), len(names), collection_date)
        guard_room = fresh["guard"] - fresh["used_before"] - others
        if total > min(budget["ceiling"], fresh["ceiling"]) or budget["reserve"] > guard_room:
            _ledger(session, project, dataset, location, run_id_,
                    [{"news_run": run_id_, "budget_date": collection_date, "entry": "release",
                      "calls": -budget["reserve"], "recorded": write, "entered_at": rc._stamp(now_fn())}], gh_run)
            raise Stop("concurrent reservations passed the day's news ceiling or the provider guard: this run "
                       "released its reservation and spent nothing")
    known: Dict[Tuple[str, str], set] = {}
    if write:
        for r in rq(sql_known(project, dataset, collection_date)):
            known.setdefault((str(r["item_id"]), str(r["revision_id"])), set()).add(str(r.get("news_run")))
    asked = names[:budget["planned_names"]]
    meter = Extra(budget["extra_calls"], first=budget["first_calls"], day=collection_date, now_fn=now_fn)
    throttle = Throttle(now_fn, sleep)

    def one(sym: str) -> Tuple[str, Dict[str, Any]]:
        return sym, collect_name(sym, token, start, end, opener, sleep, now_fn, meter, throttle=throttle)
    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        results = dict(pool.map(one, asked))
    unspent = budget["reserve"] - meter.spent
    if budget["reserve"] > 0:                       # the run is closed: its spend is now in the provider's counter
        _ledger(session, project, dataset, location, run_id_,
                [{"news_run": run_id_, "budget_date": collection_date, "entry": "release", "calls": -unspent,
                  "recorded": write, "entered_at": rc._stamp(now_fn())}], gh_run)
    budget.update(spent=meter.spent, released=max(0, unspent))
    decided = now_fn().astimezone(UTC)                                              # R6: after the evidence
    stamp = rc._stamp(decided)
    # every valid receipt, and for each revision its EARLIEST one (R6)
    fetches, receipts, chosen = [], 0, {}
    for sym in sorted(results):
        for a in results[sym]["attempts"]:
            fid = f"{sym}|{a['page']}|{a['attempt']}"
            revs = []
            for it in a["parsed"]:
                built = item_rows(it, bound, a["response_sha256"], a["retrieved_at"], fid)
                key = (built["item"]["item_id"], built["item"]["revision_id"])
                revs.append(list(key))
                receipts += 1
                rank = (a["retrieved_at"], sym, a["page"], a["attempt"])
                if key not in chosen or rank < chosen[key][0]:
                    chosen[key] = (rank, sym, built)
            fetches.append({"fetch_id": fid, "symbol": sym, "page": a["page"], "attempt": a["attempt"], "url": a["url"],
                            "http": a["http"], "outcome": a["outcome"], "retry_after_s": a["retry_after_s"],
                            "complete": bool(a["complete"]),
                            "response_bytes": a["response_bytes"], "response_sha256": a["response_sha256"],
                            "returned": a["returned"], "kept": a["kept"], "rejected": a["rejected"],
                            "revisions": json.dumps(revs, separators=(",", ":")) if a["outcome"] == "accepted" else None,
                            "retrieved_at": a["retrieved_at"]})
    # R4 of 2570e70b and 30e27797: a known revision suppresses storage only when one of its origin runs verifies
    # whole (manifest, pins, bound list and every evidence digest); otherwise it is stored again (recovered).
    verified: Dict[str, bool] = {}
    trusted = set()
    for key in chosen:
        for origin in sorted(known.get(key, ())):
            if origin not in verified:
                try:
                    verified[origin] = verify_origin(rq, project, dataset, origin)
                except Stop:
                    raise
                except Exception as exc:  # noqa: BLE001 - the archive could not be read: nothing is published
                    raise Stop("the origin evidence cannot be read, so it is not verified: nothing is published "
                               "(the calls already made stay charged)") from exc
            if verified[origin]:
                trusted.add(key)
                break
    items, matches, clusters, new_by = [], [], [], {}
    for key in sorted(chosen):
        _rank, sym, built = chosen[key]
        if key in trusted:
            continue
        items.append(built["item"])
        matches.extend(built["matches"])
        clusters.append(built["cluster"])
        new_by[sym] = new_by.get(sym, 0) + 1
    coverage = []
    for sym in names:
        r = results.get(sym)
        if r is None:
            coverage.append({"collection_date": collection_date, "symbol": sym, "source_id": SOURCE_ID,
                             "status": "budget_skipped", "reason": "the news budget for the day cannot reach this name",
                             "items": 0, "rejected": 0, "new_items": 0, "pages": 0, "attempts": 0})
            continue
        coverage.append({"collection_date": collection_date, "symbol": sym, "source_id": SOURCE_ID,
                         "status": r["status"], "reason": r["reason"], "items": r["items"], "rejected": r["rejected"],
                         "new_items": new_by.get(sym, 0), "pages": r["pages"], "attempts": len(r["attempts"])})
    sources = source_rows(reg, SOURCES_SHA256)
    card = scorecard(coverage, items, receipts, len(chosen), fetches)
    try:
        gap = int(str(rq(sql_gap(project, dataset, list_id))[0]["n"]))
    except Exception:  # noqa: BLE001 - a count for the record only
        gap = None
    report = {"collection_date": collection_date, "window": [start, end], "list_id": list_id, "scope": SCOPE,
              "bound": len(names), "list_names": list_names, "list_sha256": list_sha, "limit": limit_names,
              "excluded_tier2_active": gap, "asked": len(asked), "attempts": len(fetches), "scorecard": card,
              "script_version": __version__}
    rows = {TABLE_SOURCES: sources, TABLE_FETCHES: fetches, TABLE_ITEMS: items, TABLE_MATCHES: matches,
            TABLE_CLUSTERS: clusters, TABLE_COVERAGE: coverage}
    out = {"report": report, "budget": budget, "rows": rows, "bound_sha256": bound_sha, "list_id": list_id,
           "window": (start, end), "collection_date": collection_date, "started": started, "decided": decided,
           "stamp": stamp, "news_run": None, "run_id": run_id_}
    if write:
        out["news_run"] = publish(session, project, dataset, location, out)
    return out


def publish(session: Any, project: str, dataset: str, location: str, res: Dict[str, Any]) -> str:
    """Every table loaded, read back and compared with what was kept; only then the run row, read back too."""
    stamp, run_id_ = res["stamp"], res["run_id"]
    gh_run = rh._env("GITHUB_RUN_ID")
    rq = lambda sql: cs.query_all(session, project, location, sql, label=QUERY_LABEL)  # noqa: E731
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
    row = {"news_run": run_id_, "decided_at": stamp, "started_at": rc._stamp(res["started"]),
           "collection_date": res["collection_date"], "window_from": res["window"][0], "window_to": res["window"][1],
           "list_id": res["list_id"], "bound_names": res["report"]["bound"], "bound_sha256": res["bound_sha256"],
           "budget": json.dumps(res["budget"], sort_keys=True, separators=(",", ":")), "report": text,
           "report_sha256": rc.sha_text(text), "digests": json.dumps(digests, sort_keys=True, separators=(",", ":")),
           "news_sha256": NEWS_SHA256, "sources_sha256": SOURCES_SHA256, "script_version": __version__,
           "code_commit": rh._env("GITHUB_SHA") or None, "run_id": gh_run or None}
    row["manifest_sha256"] = manifest_sha(row)
    asd.load(session, project, dataset, location, TABLE_RUNS, None, [row], gh_run, schema=SCHEMAS[TABLE_RUNS],
             disposition="WRITE_APPEND")
    back = rq(sql_readback(project, dataset, TABLE_RUNS, run_id_))
    if len(back) != 1 or back[0].get("news_run") != run_id_ or any(k not in back[0] for k in FIELDS[TABLE_RUNS]) \
            or any(rc._norm(back[0][k]) != rc._norm(row.get(k)) for k in FIELDS[TABLE_RUNS]) \
            or rc.sha_text(str(back[0].get("report"))) != str(back[0].get("report_sha256")):
        raise Stop("the run row read back is not the one written: the publication is not valid")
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
    ap.add_argument("--limit", type=int, default=None, help="dry runs only: collect at most this many bound names")
    ap.add_argument("--out", default="research_news.json", help="where the counts-only report is written")
    args = ap.parse_args(argv)
    if not enabled():
        _out("TFB_RESEARCH_NEWS is off: nothing was read")
        return 0
    project = rh._env("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36")
    dataset = rh._env("TFB_BQ_DATASET", "tfb_archive")
    location = rh._env("TFB_BQ_LOCATION", "US")
    try:
        reg = check_conventions(today=now_fn().date())
        token = rh._env("EODHD_API_KEY")
        if not token:
            raise Stop("EODHD_API_KEY is missing")
        if args.limit is not None and (args.write or not 1 <= args.limit <= 100000):
            raise Stop("--limit is a dry-run diagnostic (no --write), and a positive number")
        op = opener or ams._default_opener
        res = run(session if session is not None else ams.make_session(), project, dataset, location, token, reg,
                  opener=op, user_fn=lambda: provider_user(token, op, now_fn), sleep=sleep, now_fn=now_fn,
                  write=args.write, limit_names=args.limit)
        view = public_view(res["report"], bool(res.get("news_run")), res.get("news_run"))
        Path(args.out).write_text(json.dumps(view, sort_keys=True) + "\n", encoding="utf-8")
        _out(json.dumps(view, sort_keys=True))
        if not args.write:
            _out("not recorded (no --write); the budget ledger was still charged")
        return 0
    except Exception as exc:  # noqa: BLE001 - a public log never carries the key, a title or a symbol
        _out("stopped: " + (f"Stop: {exc}"[:300] if isinstance(exc, Stop) else type(exc).__name__))
        _out("at " + rh.where(exc))
        return 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
