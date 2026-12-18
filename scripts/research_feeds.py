#!/usr/bin/env python3
# scripts/research_feeds.py
"""
================================================================================
TFB Research Feeds - v1.0.0 (news programme, N9 step 4: the official T1 feed collector)
================================================================================
WHY: the owner asked on 18 Dec 2026 for news from every kind of source. config/research_news_sources_v1_1_0.json
  (registry 1.1.0, frozen by ChatGPT; pinned through research_news.REGISTRY_HISTORY) approves thirteen official feed
  endpoints: the Federal Reserve Board (3), the BIS (3) and the BLS (7). The design was frozen with amendments on
  19 Dec 2026 (P1-P8).
WHAT, one run every three hours (minute 17):
  - ONE UTC instant (`started`) decides the registry permission (review_by), validation freshness and the slot;
  - P8: a declared User-Agent (TFB_FEED_USER_AGENT: the product token TFBFeed and a contact); none = no network;
  - P2: robots.txt per host, once a run, by an RFC 9309 matcher (groups combined, the longest match wins, allow wins
    a tie, * and $) - 200 applies its rules, 404/410 none, 401/403 and other 4xx block, 429 suspends the host and
    honours Retry-After (the cooldown persists across runs), 5xx/network/malformed block. Redirects are not
    followed: a 3xx is a recorded status;
  - P1: an endpoint is collected only when its latest verified validation under the current registry passed within
    seven days; a run revalidates an endpoint whose last validation is six days old or more (written and read back
    before collection, append-only in research_feed_validation, separate from the immutable registry);
  - parses RSS 2.0, RSS 1.0 (RDF, with the central-bank cb: fields) and Atom only, bounded, with any DTD or entity
    declaration refused; GUIDs opaque, relative links resolved, no chronology from entry order;
  - P5: item_id = source + a validated native id (unique in the fetch; never for bis_statistics, whose guid is a
    topic page) or a release-specific fallback; revision_id = the permitted substantive fields; announcement_key =
    authority + release type + reference period or a validated release-specific id (BLS only when the entry id and
    the archive link agree; ambiguous stays NULL); receipt_id = run + endpoint + item + occurrence;
  - P3: per endpoint fetch_complete, overlap_observed (identities shared with the predecessor's snapshot) and
    window_complete - never asserted in 1.0.0 (no publisher guarantees completeness): the first collection is
    partial, and a missing predecessor newest item or no overlap is gap_possible. An earlier gap is never cleared;
  - P6: six append-only tables, each read back, the run row last:
      research_feed_validation  every validation (its own row SHA-256, read back)
      research_feed_fetches     every request: robots and feeds; raw_permitted bodies kept, metadata_only never
      research_feed_items       every item revision first stored (by a run whose evidence verifies)
      research_feed_receipts    every endpoint-to-item observation, existing revisions included
      research_feed_coverage    every approved endpoint, every run - never per company
      research_feed_runs        the run: the slot, missed sweeps, the registry, digests, the counts-only report
PUBLIC SURFACE: the log and the report file hold counts only (no title, link or contact).
NOT DONE HERE (P7): no symbol matching, no score, no prediction, no page, no decision.
ENV: TFB_FEED_USER_AGENT, GOOGLE_SHEETS_CREDENTIALS, TFB_BQ_PROJECT, TFB_BQ_DATASET, TFB_BQ_LOCATION,
  TFB_RESEARCH_FEEDS (on by default; off = nothing is read).
Not a licensed financial adviser; the owner decides and executes every trade.
================================================================================
"""
from __future__ import annotations

import argparse
import base64
import collections
import datetime as _dt
import email.utils
import gzip
import io
import json
import re
import string
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import xml.etree.ElementTree as ET
import zlib
from xml.parsers import expat
from http.client import IncompleteRead
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

import archive_market_series as ams  # same folder: the BigQuery session
import archive_symbol_deep as asd    # same folder: table and load helpers
import capture_safety as cs          # same folder: a query read in full
import research_catalyst_edgar as rce  # same folder: Retry-After and transfer-coding helpers (reviewed)
import research_consensus as rc      # same folder: digests, hashing, stamps
import research_history as rh        # same folder: env helpers
import research_news as rn           # same folder: the versioned source registry (REGISTRY_HISTORY)

__version__ = "1.0.0"
PARSER_VERSION = "feed-parser-1.0.0"
ROBOTS_VERSION = "rfc9309-1"
CONTINUITY_RULE = "no publisher completeness guarantee: window completeness is never asserted (1.0.0)"
UTC = _dt.timezone.utc
QUERY_LABEL = "research-feeds"
SOURCES = ("federal_reserve_board", "bis_press", "bis_cb_speeches", "bis_statistics", "bls")
FALLBACK_ONLY = ("bis_statistics",)     # its guid is a topic page shared by every release (verified 19 Dec 2026)
UA_TOKEN = "TFBFeed"
_UA = re.compile(r"TFBFeed/[0-9]+(?:\.[0-9]+)* \([^()\r\n]*[^\s()@]+@[^\s()@]+\.[^\s()@]+[^()\r\n]*\)")
VALID_DAYS = 7                          # P1: a validation is good for seven days
REVALIDATE_DAYS = 6                     # P1: revalidate every six days
CADENCE = _dt.timedelta(hours=3)        # P4: every three hours at minute 17
SLOT_MINUTE = 17
SPACING = 1.0                           # P4: at least a second between requests
DEFAULT_COOLDOWN = 3600.0               # a 429 without Retry-After
MAX_WIRE = 5_000_000                    # a feed or robots file over this is refused
MAX_BODY = 20_000_000                   # after gzip
MAX_ROBOTS = 512_000
STATUSES = ("collected", "failed", "rights_blocked", "not_validated", "cooldown", "suspended")
_RUN = re.compile(r"rf-\d{8}T\d{6}Z-[0-9a-f]{8}")
_SHA = re.compile(r"[0-9a-f]{64}")
_UNRESERVED = set(string.ascii_letters + string.digits + "-._~")
_THIRD_PARTY = re.compile(r"(?i)\bcopyright\b|\u00a9|\ball rights reserved\b")
_HTML = re.compile(r"(?i)<\s*(?:!doctype|html|head|body|title)\b")
NS_RDF = "http://www.w3.org/1999/02/22-rdf-syntax-ns#"
NS_RSS1 = "http://purl.org/rss/1.0/"
NS_ATOM = "http://www.w3.org/2005/Atom"
NS_DC = "http://purl.org/dc/elements/1.1/"
NS_XML = "http://www.w3.org/XML/1998/namespace"

TABLE_VALIDATION, TABLE_FETCHES, TABLE_ITEMS = "research_feed_validation", "research_feed_fetches", "research_feed_items"
TABLE_RECEIPTS, TABLE_COVERAGE, TABLE_RUNS = "research_feed_receipts", "research_feed_coverage", "research_feed_runs"
TABLE_COOLDOWNS = "research_feed_cooldowns"


def _f(name: str, typ: str, mode: str, desc: str) -> Dict[str, str]:
    return {"name": name, "type": typ, "mode": mode, "description": desc}


_S, _I, _T, _B = "STRING", "INTEGER", "TIMESTAMP", "BOOLEAN"
_RUNF = _f("feed_run", _S, "REQUIRED", "the run (research_feed_runs.feed_run)")
_DEC = _f("decided_at", _T, "REQUIRED", "when the run decided (UTC), after collection")
SCHEMAS: Dict[str, List[Dict[str, str]]] = {
    TABLE_VALIDATION: [
        _RUNF, _f("validation_id", _S, "REQUIRED", "this validation"),
        _f("validated_at", _T, "REQUIRED", "the run's single UTC instant"),
        _f("registry_sha256", _S, "REQUIRED", "the registry version validated under"),
        _f("source_id", _S, "REQUIRED", "registry id"), _f("endpoint_url", _S, "REQUIRED", "the exact endpoint"),
        _f("final_url", _S, "REQUIRED", "the address answered (redirects are never followed)"),
        _f("http", _I, "NULLABLE", "status"), _f("content_type", _S, "NULLABLE", "Content-Type"),
        _f("response_sha256", _S, "NULLABLE", "SHA-256 of the body"), _f("bytes", _I, "REQUIRED", "body bytes"),
        _f("transport_complete", _B, "REQUIRED", "a complete HTTP 200"),
        _f("format", _S, "NULLABLE", "rss2 | rss1 | atom"), _f("parse_ok", _B, "REQUIRED", "parsed"),
        _f("items", _I, "REQUIRED", "valid items"), _f("newest_published", _T, "NULLABLE", "newest stated date"),
        _f("oldest_published", _T, "NULLABLE", "oldest stated date"),
        _f("parser_version", _S, "REQUIRED", "parser"), _f("ua_token", _S, "REQUIRED", "User-Agent product token"),
        _f("robots_http", _I, "NULLABLE", "robots.txt status"),
        _f("robots_sha256", _S, "NULLABLE", "robots.txt SHA-256"),
        _f("robots_decision", _S, "REQUIRED", "allow | block | suspend"),
        _f("robots_rule", _S, "NULLABLE", "the rule applied"),
        _f("failure_reason", _S, "NULLABLE", "why it did not pass"),
        _f("passed", _B, "REQUIRED", "the endpoint may be collected"),
        _f("cooldown_until", _T, "NULLABLE", "host cooldown asked"),
        _f("row_sha256", _S, "REQUIRED", "SHA-256 of every other field of this row")],
    TABLE_FETCHES: [
        _RUNF, _f("fetch_id", _S, "REQUIRED", "kind|url"), _f("kind", _S, "REQUIRED", "robots | validation | feed"),
        _f("host", _S, "REQUIRED", "host"), _f("source_id", _S, "NULLABLE", "registry id (feeds)"),
        _f("url", _S, "REQUIRED", "address asked"), _f("final_url", _S, "REQUIRED", "address answered"),
        _f("http", _I, "NULLABLE", "status"), _f("ok", _B, "REQUIRED", "a complete HTTP 200"),
        _f("content_type", _S, "NULLABLE", "Content-Type"), _f("bytes", _I, "REQUIRED", "body bytes"),
        _f("response_sha256", _S, "NULLABLE", "SHA-256 of the body"),
        _f("retrieved_at", _T, "REQUIRED", "the instant the read returned"),
        _f("retry_after", _I, "NULLABLE", "seconds asked"),
        _f("cooldown_until", _T, "NULLABLE", "host cooldown recorded"),
        _f("failure_reason", _S, "NULLABLE", "why not accepted"), _f("format", _S, "NULLABLE", "feed format"),
        _f("parse_ok", _B, "NULLABLE", "parsed (feeds)"), _f("items", _I, "NULLABLE", "valid items"),
        _f("rejected", _I, "NULLABLE", "items refused"),
        _f("body_gz_b64", _S, "NULLABLE", "raw_permitted bodies only (gzip, base64)"),
        _f("replayable", _B, "REQUIRED", "the body is kept"), _DEC],
    TABLE_ITEMS: [
        _RUNF, _f("item_id", _S, "REQUIRED", "stable item id"), _f("revision_id", _S, "REQUIRED", "revision"),
        _f("source_id", _S, "REQUIRED", "registry id"), _f("id_basis", _S, "REQUIRED", "guid | about | atom_id | fallback"),
        _f("native_id", _S, "NULLABLE", "the opaque guid, rdf:about or Atom id"),
        _f("link", _S, "NULLABLE", "resolved http(s) link"), _f("title", _S, "REQUIRED", "title"),
        _f("published_raw", _S, "NULLABLE", "the date as stated"),
        _f("published_at", _T, "NULLABLE", "the stated date in UTC"),
        _f("published_precision", _S, "REQUIRED", "second | day | none"),
        _f("description", _S, "NULLABLE", "raw_permitted sources only"),
        _f("categories", _S, "REQUIRED", "JSON list"), _f("issuing_institution", _S, "NULLABLE", "cb: institution"),
        _f("speaker", _S, "NULLABLE", "cb: speaker"), _f("occurrence_date", _S, "NULLABLE", "cb: occurrence date"),
        _f("announcement_key", _S, "NULLABLE", "authority|type|period or release id; NULL when unresolved"),
        _f("retention_mode", _S, "REQUIRED", "registry retention"), _f("replayable", _B, "REQUIRED", "body kept"),
        _f("parser_version", _S, "REQUIRED", "parser"),
        _f("first_seen_at", _T, "REQUIRED", "the earliest receipt of this revision in the run"),
        _f("verified_at", _T, "REQUIRED", "when the run that stored it decided"), _DEC],
    TABLE_RECEIPTS: [
        _RUNF, _f("receipt_id", _S, "REQUIRED", "run|endpoint|item|occurrence"),
        _f("source_id", _S, "REQUIRED", "registry id"), _f("endpoint_url", _S, "REQUIRED", "endpoint"),
        _f("item_id", _S, "REQUIRED", "item"), _f("revision_id", _S, "REQUIRED", "revision"),
        _f("occurrence", _I, "REQUIRED", "1 unless the same item repeats in one fetch"),
        _f("retrieved_at", _T, "REQUIRED", "the fetch's instant"), _DEC],
    TABLE_COVERAGE: [
        _RUNF, _f("source_id", _S, "REQUIRED", "registry id"), _f("endpoint_url", _S, "REQUIRED", "endpoint"),
        _f("status", _S, "REQUIRED", " | ".join(STATUSES)), _f("reason", _S, "NULLABLE", "why"),
        _f("fetch_complete", _B, "REQUIRED", "transport and parsing succeeded"),
        _f("overlap_observed", _B, "NULLABLE", "identities shared with the predecessor snapshot"),
        _f("window_complete", _B, "REQUIRED", "never asserted in 1.0.0"),
        _f("window_status", _S, "NULLABLE", "partial_no_predecessor | unproven | gap_possible"),
        _f("continuity_rule", _S, "REQUIRED", "the documented rule"),
        _f("predecessor_run", _S, "NULLABLE", "the verified run compared"),
        _f("items", _I, "REQUIRED", "valid items"), _f("rejected", _I, "REQUIRED", "items refused"),
        _f("new_revisions", _I, "REQUIRED", "revisions stored by this run"),
        _f("excluded", _I, "REQUIRED", "items naming a third party's copyright (raw_permitted sources), not kept"),
        _f("announcements", _I, "REQUIRED", "distinct resolved announcement keys"),
        _f("unresolved", _I, "REQUIRED", "items without an announcement key"),
        _f("validation_id", _S, "NULLABLE", "the validation relied on"), _DEC],
    TABLE_RUNS: [
        _RUNF, _DEC, _f("started_at", _T, "REQUIRED", "the run's single UTC instant"),
        _f("scheduled_for", _T, "REQUIRED", "the three-hour slot at minute 17"),
        _f("event_name", _S, "NULLABLE", "schedule | workflow_dispatch"),
        _f("previous_run_started_at", _T, "NULLABLE", "the previous recorded run"),
        _f("missed_sweeps", _I, "REQUIRED", "slots without a recorded run since the previous run"),
        _f("registry_sha256", _S, "REQUIRED", "registry version bound"),
        _f("script_version", _S, "REQUIRED", "version"), _f("parser_version", _S, "REQUIRED", "parser"),
        _f("robots_version", _S, "REQUIRED", "robots matcher"), _f("ua_token", _S, "REQUIRED", "product token"),
        _f("report", _S, "REQUIRED", "JSON: counts only"), _f("report_sha256", _S, "REQUIRED", "SHA-256 of report"),
        _f("digests", _S, "REQUIRED", "JSON: rows and digest of every other table, as read back"),
        _f("code_commit", _S, "NULLABLE", "commit"), _f("run_id", _S, "NULLABLE", "workflow run"),
        _f("manifest_sha256", _S, "REQUIRED", "SHA-256 of every other field of this row, feed_run included")],
    TABLE_COOLDOWNS: [
        _RUNF, _f("host", _S, "REQUIRED", "host asked to wait"), _f("url", _S, "REQUIRED", "the request answered 429"),
        _f("kind", _S, "REQUIRED", "robots | validation | feed"), _f("http", _I, "REQUIRED", "429"),
        _f("retry_after", _I, "NULLABLE", "seconds asked"),
        _f("cooldown_until", _T, "REQUIRED", "no request to the host before this instant"),
        _f("recorded_at", _T, "REQUIRED", "when the answer was read")],
}
PARTITION = {TABLE_VALIDATION: "validated_at", TABLE_FETCHES: "retrieved_at", TABLE_ITEMS: "first_seen_at",
             TABLE_RECEIPTS: "retrieved_at", TABLE_COVERAGE: None, TABLE_RUNS: None, TABLE_COOLDOWNS: "recorded_at"}
CLUSTER = {TABLE_VALIDATION: ["endpoint_url"], TABLE_FETCHES: ["host"], TABLE_ITEMS: ["item_id"],
           TABLE_RECEIPTS: ["endpoint_url"], TABLE_COVERAGE: ["endpoint_url"], TABLE_RUNS: ["registry_sha256"],
           TABLE_COOLDOWNS: ["host"]}
FIELDS = {t: tuple(f["name"] for f in s if f["name"] != "feed_run") for t, s in SCHEMAS.items()}
VAL_ROW_FIELDS = tuple(k for k in FIELDS[TABLE_VALIDATION] if k != "row_sha256")
TIMESTAMPS = ("decided_at", "retrieved_at", "first_seen_at", "verified_at", "started_at", "scheduled_for",
              "previous_run_started_at", "validated_at", "newest_published", "oldest_published", "published_at",
              "cooldown_until", "recorded_at")
ORDER = (TABLE_FETCHES, TABLE_ITEMS, TABLE_RECEIPTS, TABLE_COVERAGE)
MANIFEST_FIELDS = ("feed_run",) + tuple(k for k in FIELDS[TABLE_RUNS] if k != "manifest_sha256")


class Stop(RuntimeError):
    """A condition this script does not continue past."""


def _out(msg: str) -> None:
    print(f"[research-feeds] {msg}", flush=True)


def enabled() -> bool:
    return rh._env("TFB_RESEARCH_FEEDS", "on").lower() not in ("off", "0", "false", "no")


def _until(t: _dt.datetime, seconds: float) -> _dt.datetime:
    """t + seconds, never shortened: past the representable range it is the last representable instant."""
    try:
        return t.astimezone(UTC) + _dt.timedelta(seconds=float(seconds))
    except (OverflowError, ValueError):
        return _dt.datetime.max.replace(tzinfo=UTC)


def _stamp(t: _dt.datetime) -> str:
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _parse_stamp(v: Any) -> Optional[_dt.datetime]:
    if v is None:
        return None
    try:
        t = _dt.datetime.fromisoformat(str(v).replace("Z", "+00:00"))
        return t.astimezone(UTC) if t.tzinfo else None
    except (ValueError, OverflowError):        # a stated instant outside the representable range is not placed
        return None


def user_agent() -> str:
    """P8: the declared User-Agent; without it nothing is fetched. Its contact never reaches a log or a row."""
    ua = (rh._env("TFB_FEED_USER_AGENT") or "").strip()
    if len(ua) > 200 or not _UA.fullmatch(ua):
        raise Stop("TFB_FEED_USER_AGENT must be 'TFBFeed/<version> (<name> <e-mail>)' before any feed is read")
    return ua


# --------------------------------------------------------------------------- the registry
def feed_registry(started: _dt.datetime) -> Tuple[str, List[Dict[str, Any]], List[Dict[str, Any]]]:
    """(registry sha, endpoints to consider, suspended endpoints). Every pinned registry file is checked; the CURRENT
    registry is parsed from the exact bytes hashed; a source past its review_by at `started` is suspended."""
    for sha in rn.REGISTRY_HISTORY:
        rn.registry_at(sha)                               # a missing or damaged pinned file stops the run
    version, path = rn.REGISTRY_HISTORY[rn.SOURCES_SHA256]
    raw = path.read_bytes()
    if rc.sha_bytes(raw) != rn.SOURCES_SHA256:
        raise Stop(f"{path.name} is not the pinned registry {version}")
    reg = json.loads(raw.decode("utf-8"))
    endpoints, suspended = [], []
    for s in reg["sources"]:
        if s.get("source_id") not in SOURCES or s.get("status") != "approved" \
                or s.get("retention_mode") not in ("raw_permitted", "metadata_only"):
            continue
        reason = None
        try:
            due = _dt.date.fromisoformat(str(s.get("review_by")))
            if started.date() > due:
                reason = "past its review_by: collection is suspended"
        except ValueError:
            reason = "review_by is not a date: collection is suspended"
        for e in s.get("endpoints") or []:
            url = str(e.get("url") or "")
            if not url.startswith("https://"):
                raise Stop("a registry endpoint that is not https")
            row = {"source_id": s["source_id"], "url": url, "retention_mode": s["retention_mode"],
                   "host": urllib.parse.urlsplit(url).hostname or "",
                   "retained_fields": tuple(s.get("retained_fields") or ())}
            (suspended if reason else endpoints).append(dict(row, reason=reason) if reason else row)
    return rn.SOURCES_SHA256, endpoints, suspended


# --------------------------------------------------------------------------- robots (RFC 9309)
def parse_robots(text: str) -> List[Tuple[List[str], List[Tuple[bool, str]]]]:
    """Groups of (user-agents, rules). A group starts at user-agent lines that follow a rule; rules before any
    user-agent are ignored; other records (sitemap, crawl-delay) neither start nor end a group."""
    groups: List[Tuple[List[str], List[Tuple[bool, str]]]] = []
    agents: List[str] = []
    rules: List[Tuple[bool, str]] = []
    seen_rule = False
    for raw in text.splitlines():
        line = raw.split("#", 1)[0].strip()
        if ":" not in line:
            continue
        key, val = (x.strip() for x in line.split(":", 1))
        key = key.lower()
        if key == "user-agent":
            if seen_rule:
                groups.append((agents, rules))
                agents, rules, seen_rule = [], [], False
            agents.append(val.lower())
        elif key in ("allow", "disallow") and agents:
            seen_rule = True
            rules.append((key == "allow", val))
    if agents:
        groups.append((agents, rules))
    return groups


def _norm_path(s: str) -> str:
    """RFC 9309 2.2.2 / RFC 3986 6.2.2: percent-encodings of unreserved characters are decoded, every other one is
    kept (hex upper-cased) - an encoded '/' is never a path separator - and raw non-ASCII or space is encoded."""
    def one(m: "re.Match[str]") -> str:
        c = chr(int(m.group(1), 16))
        return c if c in _UNRESERVED else "%" + m.group(1).upper()
    s = re.sub(r"%([0-9A-Fa-f]{2})", one, s)
    return "".join(c if 32 < ord(c) < 127 else urllib.parse.quote(c, safe="") for c in s)


def _norm_pattern(pattern: str) -> str:
    end = pattern.endswith("$")
    body = pattern[:-1] if end else pattern
    return "*".join(_norm_path(part) for part in body.split("*")) + ("$" if end else "")


def _rule_matches(pattern: str, path: str) -> bool:
    end = pattern.endswith("$")
    body = pattern[:-1] if end else pattern
    rx = ".*".join(re.escape(_norm_path(part)) for part in body.split("*"))
    return re.match(rx + ("$" if end else ""), _norm_path(path), re.S) is not None


def robots_decide(text: str, token: str, url: str) -> Tuple[bool, str]:
    """(allowed, the rule applied) for the URL's path and query: every group naming the product token (case
    insensitive) combined, else every '*' group combined; the longest matching pattern wins; allow wins a tie."""
    parts = urllib.parse.urlsplit(url)
    path = (parts.path or "/") + (f"?{parts.query}" if parts.query else "")
    if parts.path == "/robots.txt":
        return True, "robots.txt itself"
    groups = parse_robots(text)
    mine = [g for g in groups if token.lower() in g[0]] or [g for g in groups if "*" in g[0]]
    best: Optional[Tuple[Tuple[int, bool], bool, str]] = None
    for g in mine:
        for allow, pat in g[1]:
            if pat and _rule_matches(pat, path):
                key = (len(_norm_pattern(pat)), allow)          # R3: the octets actually matched
                if best is None or key > best[0]:
                    best = (key, allow, pat)
    if best is None:
        return True, "no matching rule"
    return best[1], ("allow " if best[1] else "disallow ") + best[2]


def robots_policy(got: Dict[str, Any], token: str, url: str, now: _dt.datetime) -> Dict[str, Any]:
    """P2: the decision for one endpoint from its host's robots.txt answer."""
    http = got.get("http")
    out = {"robots_http": http, "robots_sha256": got.get("sha256"), "cooldown_until": None}
    if got.get("ok") and http == 200:
        try:
            text = got["body"].decode("utf-8")
        except UnicodeDecodeError:
            return dict(out, decision="block", rule="robots.txt is not UTF-8 (malformed)")
        if len(got["body"]) > MAX_ROBOTS:
            return dict(out, decision="block", rule="robots.txt over the parsed limit (malformed)")
        text = text[1:] if text.startswith("\ufeff") else text          # a UTF-8 signature is not a record
        if _HTML.search(text):
            return dict(out, decision="block", rule="robots.txt is an HTML page (malformed)")
        allowed, rule = robots_decide(text, token, url)
        return dict(out, decision="allow" if allowed else "block", rule=rule)
    if http in (404, 410):
        return dict(out, decision="allow", rule=f"robots.txt {http}: no published restrictions")
    if http == 429:
        wait = got.get("retry_after") if got.get("retry_after") is not None else DEFAULT_COOLDOWN
        return dict(out, decision="suspend", rule="robots.txt 429: host suspended",
                    cooldown_until=_stamp(_until(now, wait)))
    if http in (401, 403):
        return dict(out, decision="block", rule=f"robots.txt {http}: blocked")
    if isinstance(http, int) and 400 <= http < 500:
        return dict(out, decision="block", rule=f"robots.txt {http}: blocked pending review")
    if isinstance(http, int) and 300 <= http < 400:
        return dict(out, decision="block", rule=f"robots.txt {http}: redirect not followed")
    return dict(out, decision="block", rule=f"robots.txt {http if http is not None else 'unreachable'}: blocked")


# --------------------------------------------------------------------------- fetching
class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: D401 - a 3xx stays a status
        return None


def default_opener(req: Any, timeout: float) -> Any:  # pragma: no cover - the network
    return urllib.request.build_opener(_NoRedirect).open(req, timeout=timeout)


def fetch(url: str, ua: str, opener: Callable[..., Any], now_fn: Callable[[], _dt.datetime]) -> Dict[str, Any]:
    """One GET, accepted only when its completeness is proven (as the reviewed EDGAR fetch): identity - exactly one
    matching Content-Length and no Transfer-Encoding; gzip - one whole member and either one matching
    Content-Length or one completed chunked transfer. Any other coding, a Content-Range or a non-200 is refused; an
    HTTP error is a status with its Retry-After. Redirects are never followed (final_url is always url)."""
    req = urllib.request.Request(url, headers={"User-Agent": ua, "Accept-Encoding": "gzip"})
    http, body, ok, at, retry, ctype, why = None, b"", False, None, None, None, None
    try:
        with opener(req, 60) as resp:
            http = getattr(resp, "status", None)
            fields = [(k.lower(), str(v).strip()) for k, v in (getattr(resp, "headers", None) or {}).items()]
            retry = rce._retry_after([v for k, v in fields if k == "retry-after"], now_fn)
            ctypes = [v for k, v in fields if k == "content-type"]
            ctype = ctypes[0][:200] if len(ctypes) == 1 else None
            lengths = [v for k, v in fields if k == "content-length"]
            codings = rce._tokens(fields, "transfer-encoding")
            encodings = [e for e in rce._tokens(fields, "content-encoding") if e != "identity"]
            partial = any(k == "content-range" for k, _ in fields)
            try:
                raw = resp.read(MAX_WIRE + 1)
            except IncompleteRead:
                raw, partial = b"", True
            at = _stamp(now_fn())
            by_length = lengths == [str(len(raw))] and not codings
            by_chunks = codings == ["chunked"] and not lengths and getattr(resp, "chunked", None) is True
            if http != 200:
                why = f"HTTP {http}"
            elif partial or len(raw) > MAX_WIRE:
                why = "incomplete or over the size limit"
            elif not encodings:
                ok, body = by_length, raw
                why = None if ok else "framing not proven"
            elif encodings == ["gzip"] and (by_length or by_chunks):
                d = zlib.decompressobj(16 + zlib.MAX_WBITS)
                try:
                    out = d.decompress(raw, MAX_BODY + 1)
                except zlib.error:
                    out = b""
                ok = d.eof and not d.unused_data and not d.unconsumed_tail and len(out) <= MAX_BODY
                body, why = out, (None if ok else "gzip member not whole")
            else:
                why = "a transfer or content coding this fetch does not accept"
    except urllib.error.HTTPError as exc:            # a status, not a transport failure (a 3xx included)
        http, ok, at, why = exc.code, False, _stamp(now_fn()), f"HTTP {exc.code}"
        heads = getattr(exc, "headers", None)
        got = heads.get_all("Retry-After") if heads is not None and hasattr(heads, "get_all") else None
        retry = rce._retry_after(list(got or []), now_fn)
        try:
            exc.close()
        except Exception:  # noqa: BLE001
            pass
    except Exception as exc:  # noqa: BLE001 - only its type is kept
        ok, why = False, f"transport failure ({type(exc).__name__})"
    body = body if ok else b""
    return {"http": http, "body": body, "ok": ok, "retrieved_at": at or _stamp(now_fn()), "retry_after": retry,
            "content_type": ctype, "final_url": url, "why": why, "bytes": len(body),
            "sha256": rc.sha_bytes(body) if ok else None}


# --------------------------------------------------------------------------- parsing
def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1] if isinstance(tag, str) else ""


def _text(el: Optional[ET.Element]) -> Optional[str]:
    if el is None:
        return None
    t = "".join(el.itertext()).strip()
    return t or None


def _first(el: ET.Element, *names: str) -> Optional[ET.Element]:
    for name in names:
        got = el.find(name)
        if got is not None:
            return got
    return None


def _descendant(el: ET.Element, local: str) -> Optional[ET.Element]:
    for d in el.iter():
        if d is not el and _local(d.tag) == local:
            return d
    return None


def _when(raw: Optional[str], kind: str) -> Tuple[Optional[str], str]:
    """(UTC stamp, precision) of a stated date: RFC 822 for RSS 2.0, ISO 8601 otherwise; a date without a zone is
    not placed in time."""
    if not raw:
        return None, "none"
    v = raw.strip()
    if kind == "rfc822":
        try:
            t = email.utils.parsedate_to_datetime(v)
        except (TypeError, ValueError, IndexError):
            return None, "none"
        if t is None or t.tzinfo is None:
            return None, "none"
        try:
            return _stamp(t), "second"
        except (OverflowError, ValueError):        # representable locally, not in UTC
            return None, "none"
    if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", v):
        try:
            d = _dt.date.fromisoformat(v)
        except ValueError:
            return None, "none"
        return _stamp(_dt.datetime(d.year, d.month, d.day, tzinfo=UTC)), "day"
    t = _parse_stamp(v)
    return (_stamp(t), "second") if t is not None else (None, "none")


_SCHEME = re.compile(r"[A-Za-z][A-Za-z0-9+.\-]*:")


def _resolve(base: Optional[str], raw: Optional[str]) -> Optional[str]:
    """R6: an address is checked BEFORE urljoin. One that states a scheme, or a network-path reference ("//x"),
    must carry its own host; urljoin would otherwise lend it the base's host ("https:///x", "https:/x" or "///x"
    on a BLS page would become a BLS address). The result must be HTTP(S) with a host. Anything else resolves
    to nothing."""
    if base is None or raw is None:
        return None
    raw = raw.strip()
    try:
        if _SCHEME.match(raw) or raw.startswith("//"):     # absolute, or a network-path reference
            if not urllib.parse.urlsplit(raw).hostname:
                return None
        out = urllib.parse.urljoin(base, raw)
        parts = urllib.parse.urlsplit(out)
        if parts.scheme.lower() not in ("http", "https") or not parts.hostname:
            return None
    except ValueError:                         # a malformed address stays local to its item
        return None
    return out


def _link(base: Optional[str], raw: Optional[str]) -> Optional[str]:
    if not raw:
        return None
    url = _resolve(base, raw)
    return url if url and len(url) <= 2000 else None


def _base(base: Optional[str], rel: Optional[str]) -> Optional[str]:
    """An explicit xml:base that cannot be resolved leaves its links unresolved (None), never the inherited base."""
    return _resolve(base, rel or "")


def _prescan(body: bytes) -> Optional[str]:
    """Expat reads the document in its own declared encoding (UTF-16 included) and refuses any document type
    declaration, entity declaration or external reference before ElementTree sees it."""
    p = expat.ParserCreate()
    p.SetParamEntityParsing(expat.XML_PARAM_ENTITY_PARSING_NEVER)

    def refuse(*_a: Any) -> None:
        raise ValueError("refused")
    p.StartDoctypeDeclHandler = refuse
    p.EntityDeclHandler = refuse
    p.ExternalEntityRefHandler = refuse
    try:
        p.Parse(body, True)
    except ValueError:
        return "a DTD or entity declaration (refused)"
    except (expat.ExpatError, LookupError, UnicodeError):
        return "malformed XML or an unsupported encoding"
    return None


def parse_feed(body: bytes, base_url: str) -> Dict[str, Any]:
    """{format, items, rejected, error}. Bounded: over MAX_BODY, a DTD or entity declaration, malformed XML or an
    unsupported format is an error, never a guess."""
    out: Dict[str, Any] = {"format": None, "items": [], "rejected": 0, "error": None}
    out["native_counts"] = collections.Counter()
    if len(body) > MAX_BODY:
        return dict(out, error="over the size limit")
    why = _prescan(body)
    if why:
        return dict(out, error=why)
    try:
        root = ET.fromstring(body)
    except (ET.ParseError, LookupError, ValueError, UnicodeError):
        return dict(out, error="malformed XML")
    raw: List[Dict[str, Any]] = []
    if root.tag == "rss" and root.get("version") == "2.0" and root.find("channel") is not None:
        out["format"] = "rss2"
        for it in root.find("channel").findall("item"):
            pub = _text(it.find("pubDate"))
            raw.append({"native_id": _text(it.find("guid")), "basis": "guid", "title": _text(it.find("title")),
                        "link": _link(base_url, _text(it.find("link"))), "published_raw": pub,
                        "when": _when(pub, "rfc822"), "description": _text(it.find("description")),
                        "categories": sorted({c for c in (_text(x) for x in it.findall("category")) if c})})
    elif root.tag == f"{{{NS_RDF}}}RDF":
        out["format"] = "rss1"
        for it in root.findall(f"{{{NS_RSS1}}}item"):
            pub = _text(it.find(f"{{{NS_DC}}}date"))
            # cb: fields only outside the description (markup there is text, never metadata)
            cb = [d for c in it if _local(c.tag) not in ("description", "encoded", "content", "summary")
                  for d in c.iter()]
            person = None
            for p in cb:
                if _local(p.tag) == "person" and (p.get("type") or "").lower() == "speaker":
                    person = _text(_descendant(p, "nameAsWritten"))
                    break
            raw.append({"native_id": (it.get(f"{{{NS_RDF}}}about") or "").strip() or None, "basis": "about",
                        "title": _text(it.find(f"{{{NS_RSS1}}}title")),
                        "link": _link(base_url, _text(it.find(f"{{{NS_RSS1}}}link"))),
                        "published_raw": pub, "when": _when(pub, "iso"),
                        "description": _text(it.find(f"{{{NS_RSS1}}}description")), "categories": [],
                        "issuing_institution": _text(next((d for d in cb if _local(d.tag) == "institutionAbbrev"),
                                                          None)),
                        "speaker": person,
                        "occurrence_date": _text(next((d for d in cb if _local(d.tag) == "occurrenceDate"), None))})
    elif root.tag == f"{{{NS_ATOM}}}feed":
        out["format"] = "atom"
        base = _base(base_url, root.get(f"{{{NS_XML}}}base"))
        for it in root.findall(f"{{{NS_ATOM}}}entry"):
            href, entry_base = None, _base(base, it.get(f"{{{NS_XML}}}base"))
            for ln in it.findall(f"{{{NS_ATOM}}}link"):
                if (ln.get("rel") or "alternate") == "alternate":
                    href = _link(_base(entry_base, ln.get(f"{{{NS_XML}}}base")), ln.get("href"))
                    break
            pub = _text(it.find(f"{{{NS_ATOM}}}published"))       # updated is not publication
            raw.append({"native_id": _text(it.find(f"{{{NS_ATOM}}}id")), "basis": "atom_id",
                        "title": _text(it.find(f"{{{NS_ATOM}}}title")),
                        "link": href,
                        "published_raw": pub, "when": _when(pub, "iso"),
                        "description": _text(_first(it, f"{{{NS_ATOM}}}content", f"{{{NS_ATOM}}}summary")),
                        "rights": _text(it.find(f"{{{NS_ATOM}}}rights")),
                        "categories": sorted({c.get("term").strip() for c in it.findall(f"{{{NS_ATOM}}}category")
                                              if (c.get("term") or "").strip()})})
    else:
        return dict(out, error="an unsupported feed format")
    out["native_counts"] = collections.Counter(r["native_id"] for r in raw if r["native_id"])  # rejected ones too
    for r in raw:
        if not r["title"] or not (r["native_id"] or r["link"]):
            out["rejected"] += 1
            continue
        r["published_at"], r["published_precision"] = r.pop("when")
        r["native_count"] = out["native_counts"][r["native_id"]] if r["native_id"] else 0
        out["items"].append(r)
    return out


# --------------------------------------------------------------------------- identity (P5)
_BLS_LINK = re.compile(r"https?://www\.bls\.gov/news\.release/archives/([a-z0-9]+)_([0-9]{2})([0-9]{2})([0-9]{4})\.htm")
_BLS_ID = re.compile(r"([a-z0-9]+)-([0-9]{4})_([0-9]{2})_([0-9]{2})__[0-9_]+")
# a whole reference period: a day, a month, a quarter or a half - never a month cut out of a day
_PERIOD = re.compile(r"(?<![0-9A-Za-z-])([0-9]{4}-(?:[0-9]{2}-[0-9]{2}|[0-9]{2}|Q[1-4]|H[12]))(?![0-9A-Za-z-])")
# registry retained_fields -> the item fields they allow (R1)
_FIELD_MAP = {"title": ("title",), "link": ("link",), "guid": ("native_id",),
              "published_at": ("published_raw", "published_at", "published_precision"),
              "category": ("categories",), "topic": ("categories",), "description": ("description",),
              "issuing_institution": ("issuing_institution",), "speaker": ("speaker",),
              "delivered_on": ("occurrence_date",)}
_PROJECTED = ("link", "native_id", "published_raw", "published_at", "categories", "description",
              "issuing_institution", "speaker", "occurrence_date")


def _real_period(p: str) -> bool:
    try:
        if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", p):
            _dt.date.fromisoformat(p)
        elif re.fullmatch(r"[0-9]{4}-[0-9]{2}", p):
            return 1 <= int(p[5:]) <= 12
        return True
    except ValueError:
        return False


def announcement_key(source_id: str, it: Dict[str, Any]) -> Optional[str]:
    """Authority, release type and reference period - or a validated release-specific id. Ambiguous: None."""
    if it["id_basis"] == "fallback" and source_id != "bis_statistics":
        return None
    if source_id == "federal_reserve_board":
        return f"federal_reserve_board|release|{it['native_id']}"
    if source_id == "bis_press":
        return f"bis|press|{it['native_id']}"
    if source_id == "bis_cb_speeches":
        return f"{it.get('issuing_institution') or 'unknown'}|speech|{it['native_id']}"
    if source_id == "bis_statistics":
        period = set(_PERIOD.findall(it["title"]))
        cats = it["categories"]
        if len(period) == 1 and len(cats) == 1 and _real_period(next(iter(period))):
            return f"bis|statistics|{cats[0]}|{next(iter(period))}"
        return None
    if source_id == "bls":
        a = _BLS_LINK.fullmatch(it.get("link") or "")
        b = _BLS_ID.fullmatch(it.get("native_id") or "")
        if a and b and a.group(1) == b.group(1) and (a.group(4), a.group(2), a.group(3)) == b.group(2, 3, 4):
            day = f"{a.group(4)}-{a.group(2)}-{a.group(3)}"
            return f"bls|{a.group(1)}|{day}" if _real_period(day) else None
    return None


def registry_fields(source_id: str) -> Optional[Tuple[str, ...]]:
    """The current registry's retained_fields for a source (the exact pinned bytes)."""
    raw = rn.REGISTRY_HISTORY[rn.SOURCES_SHA256][1].read_bytes()
    if rc.sha_bytes(raw) != rn.SOURCES_SHA256:
        raise Stop("the current registry is not the pinned bytes")
    for s_ in json.loads(raw.decode("utf-8"))["sources"]:
        if s_.get("source_id") == source_id:
            return tuple(s_.get("retained_fields") or ())
    return None


def identify(source_id: str, retention: str, items: List[Dict[str, Any]],
             retained: Optional[Sequence[str]] = None,
             native_counts: Optional[Dict[str, int]] = None) -> List[Dict[str, Any]]:
    """item_id from a validated native id (present and unique in the WHOLE fetch, rejected entries included) or a
    release-specific fallback. The registry's retained_fields are applied first (R1): a field it does not allow is
    neither kept nor hashed. revision_id covers the kept substantive fields only (never a collection time)."""
    retained = registry_fields(source_id) if retained is None else retained
    allowed = {f for k in (retained or ()) for f in _FIELD_MAP.get(k, ())}
    counts = native_counts if native_counts is not None else \
        collections.Counter(r["native_id"] for r in items if r["native_id"])
    out = []
    for r in items:
        seen = counts[r["native_id"]] if native_counts is not None or "native_count" not in r else r["native_count"]
        native_ok = source_id not in FALLBACK_ONLY and r["native_id"] and max(seen, counts[r["native_id"]]) == 1
        basis = r["basis"] if native_ok else "fallback"
        key = r["native_id"] if native_ok else json.dumps([r["native_id"] or "", r["link"] or "",
                                                            r["published_raw"] or "", r["title"]],
                                                           separators=(",", ":"))
        v = {k: r.get(k) for k in _PROJECTED}
        v["published_precision"] = r["published_precision"]
        for k in _PROJECTED + ("published_precision",):
            if k not in allowed:
                v[k] = [] if k == "categories" else ("none" if k == "published_precision" else None)
        if retention != "raw_permitted":
            v["description"] = None
        it = {"source_id": source_id, "id_basis": basis, "native_id": v["native_id"], "link": v["link"],
              "title": r["title"], "published_raw": v["published_raw"], "published_at": v["published_at"],
              "published_precision": v["published_precision"], "description": v["description"],
              "categories": v["categories"] or [], "issuing_institution": v["issuing_institution"],
              "speaker": v["speaker"], "occurrence_date": v["occurrence_date"],
              "retention_mode": retention, "replayable": retention == "raw_permitted",
              "parser_version": PARSER_VERSION}
        it["item_id"] = rc.sha_text(f"{source_id}\n{basis}\n{key}")
        it["revision_id"] = rc.sha_text(json.dumps(
            [it["title"], it["link"], it["published_raw"], it["categories"], it["description"],
             it["issuing_institution"], it["speaker"], it["occurrence_date"]], separators=(",", ":")))
        it["announcement_key"] = announcement_key(source_id, dict(it, native_id=r["native_id"], link=r["link"]))
        out.append(it)
    return out


def third_party(r: Dict[str, Any]) -> bool:
    """An item that names a third party's copyright is excluded from raw_permitted sources (P2 ruling on the
    Board: its own information is public domain, identified third-party material is not)."""
    return bool(_THIRD_PARTY.search(" ".join(str(r.get(k) or "") for k in ("title", "description", "rights"))))


def body_restricted(body: bytes) -> bool:
    """R1: the WHOLE response is screened before its bytes may be kept: every element's text and tail and every
    attribute value of the DECODED tree (the document's own encoding, character references expanded), rejected
    entries, Atom rights, and every comment and processing instruction in the document (before and after the root
    element as well as inside it, read as parser events). A body that cannot be screened that way (refused by the pre-scan, or not
    well-formed) is restricted: it is never kept."""
    if len(body) > MAX_BODY or _prescan(body):
        return True
    try:                                       # document-wide: comments and PIs before or after the root too
        events = ET.iterparse(io.BytesIO(body), events=("comment", "pi"))
        for _event, node in events:
            if node.text and _THIRD_PARTY.search(node.text):       # a PI's text holds its target and data
                return True
        root = events.root                     # set once the document parses: a well-formed one has a root
    except (ET.ParseError, ValueError, LookupError):
        return True
    for el in root.iter():
        parts = [el.text or "", el.tail or "", *(str(v) for v in el.attrib.values())]
        if any(_THIRD_PARTY.search(x) for x in parts if x):
            return True
    return False


# --------------------------------------------------------------------------- reads
def sql_validations(project: str, dataset: str, sha: str) -> str:
    if not _SHA.fullmatch(sha or ""):
        raise Stop("a read this script does not make")
    cols = ", ".join(_col(k) for k in FIELDS[TABLE_VALIDATION])
    return (f"SELECT x.feed_run, {cols} FROM `{project}.{dataset}.{TABLE_VALIDATION}` AS x "
            f"WHERE x.registry_sha256 = '{sha}'")


def sql_cooldowns(project: str, dataset: str) -> str:
    """R2: host cooldowns are their own append-only record, independent of validation and of any run row."""
    return (f"SELECT x.host, FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', MAX(x.cooldown_until), 'UTC') AS until "
            f"FROM `{project}.{dataset}.{TABLE_COOLDOWNS}` AS x GROUP BY x.host")


_VID = re.compile(r"v-rf-\d{8}T\d{6}Z-[0-9a-f]{8}-[0-9a-f]{12}")


def sql_validation_ids(project: str, dataset: str, ids: Sequence[str]) -> str:
    if not ids or any(not _VID.fullmatch(i or "") for i in ids):
        raise Stop("a read this script does not make")
    cols = ", ".join(_col(k) for k in FIELDS[TABLE_VALIDATION])
    return (f"SELECT x.feed_run, {cols} FROM `{project}.{dataset}.{TABLE_VALIDATION}` AS x "
            f"WHERE x.validation_id IN ({', '.join(repr(i) for i in sorted(set(ids)))})")


def sql_runs(project: str, dataset: str) -> str:
    return (f"SELECT x.feed_run, FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', x.started_at, 'UTC') AS started_at "
            f"FROM `{project}.{dataset}.{TABLE_RUNS}` AS x ORDER BY x.started_at DESC LIMIT 50")


def sql_predecessors(project: str, dataset: str) -> str:
    return (f"SELECT c.feed_run, c.endpoint_url, FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', r.started_at, 'UTC') AS "
            f"started_at FROM `{project}.{dataset}.{TABLE_COVERAGE}` AS c JOIN `{project}.{dataset}.{TABLE_RUNS}` AS r "
            f"ON r.feed_run = c.feed_run WHERE c.fetch_complete ORDER BY r.started_at DESC")


def sql_known(project: str, dataset: str) -> str:
    return (f"SELECT DISTINCT x.item_id, x.revision_id, x.feed_run FROM `{project}.{dataset}.{TABLE_ITEMS}` AS x "
            f"JOIN `{project}.{dataset}.{TABLE_RUNS}` AS r ON r.feed_run = x.feed_run")


def _col(k: str) -> str:
    if k in TIMESTAMPS:
        return f"FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', x.{k}, 'UTC') AS {k}"
    return f"x.{k}"


def sql_readback(project: str, dataset: str, table: str, run: str) -> str:
    if not _RUN.fullmatch(run or "") or table not in SCHEMAS:
        raise Stop("a read this script does not make")
    return (f"SELECT x.feed_run, {', '.join(_col(k) for k in FIELDS[table])} "
            f"FROM `{project}.{dataset}.{table}` AS x WHERE x.feed_run = '{run}'")


def _same_stamp(a: Any, b: Any) -> bool:
    ta, tb = _parse_stamp(a), _parse_stamp(b)
    return ta == tb if ta is not None or tb is not None else a == b


def _canon(row: Dict[str, Any], fields: Sequence[str]) -> List[Optional[str]]:
    """A row as compared: timestamps to the microsecond in UTC, everything else as text (NULL stays NULL)."""
    out = []
    for k in fields:
        v = row.get(k)
        if k in TIMESTAMPS and v is not None:
            t = _parse_stamp(v)
            out.append(_stamp(t) if t is not None else str(v))
        else:
            out.append(rc._norm(v))
    return out


def digest(rows: Sequence[Dict[str, Any]], fields: Sequence[str]) -> str:
    for r in rows:
        if any(k not in r for k in fields):
            raise Stop("a row lacks a selected field: nothing is published")
    return rc.sha_text("\n".join(sorted(json.dumps(_canon(r, fields), separators=(",", ":")) for r in rows)))


def validation_sha(row: Dict[str, Any]) -> str:
    return rc.sha_text(json.dumps(_canon(row, ("feed_run",) + VAL_ROW_FIELDS), separators=(",", ":")))


def manifest_sha(row: Dict[str, Any]) -> str:
    return rc.sha_text(json.dumps(_canon(row, MANIFEST_FIELDS), separators=(",", ":")))


# --------------------------------------------------------------------------- validation (P1)
def latest_validations(rows: Sequence[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    """Per endpoint, its NEWEST validation row decides (R8, round 3). The newest is found first, over every row
    with a readable time; only then is it checked. If it does not verify (row hash recomputed) or its id is not
    unique, the endpoint has no usable validation and must be validated afresh: an older passing row is never
    revived by a newer row that is failed, duplicated or tampered."""
    ids = collections.Counter(str(r.get("validation_id")) for r in rows)
    newest: Dict[str, Tuple[_dt.datetime, str, Dict[str, Any]]] = {}
    for r in rows:
        t = _parse_stamp(r.get("validated_at"))
        url = r.get("endpoint_url")
        if t is None or not url:
            continue
        key = (t, str(r.get("validation_id")))
        cur = newest.get(url)
        if cur is None or key > cur[:2]:
            newest[url] = (t, key[1], r)
    return {url: r for url, (_t, vid, r) in newest.items()
            if ids[vid] == 1 and validation_sha(r) == str(r.get("row_sha256"))}


def eligibility(latest: Optional[Dict[str, Any]], started: _dt.datetime) -> Tuple[bool, bool, str]:
    """(collectable, revalidation due, reason)."""
    if latest is None:
        return False, True, "no verified validation under this registry"
    age = started - _parse_stamp(latest["validated_at"])
    if age < _dt.timedelta(0):
        return False, True, "the latest validation is dated after this run"
    if str(latest.get("passed")).lower() != "true":
        return False, age >= _dt.timedelta(days=REVALIDATE_DAYS), "the latest validation failed"
    if age > _dt.timedelta(days=VALID_DAYS):
        return False, True, "the latest validation is older than seven days"
    return True, age >= _dt.timedelta(days=REVALIDATE_DAYS), "validated"


def validate_endpoint(ep: Dict[str, Any], robots: Dict[str, Any], got: Optional[Dict[str, Any]], sha: str,
                      started: _dt.datetime, run_id_: str) -> Dict[str, Any]:
    try:
        parsed = parse_feed(got["body"], ep["url"]) if got and got["ok"] else None
    except Exception as exc:  # noqa: BLE001 - R4: local to the endpoint, only its type is kept
        parsed = {"format": None, "items": [], "rejected": 0, "error": f"processing failure ({type(exc).__name__})"}
    items = parsed["items"] if parsed and not parsed["error"] else []
    stamps = sorted(t for t in (_parse_stamp(i["published_at"]) for i in items) if t is not None)
    reason = None
    if robots["decision"] != "allow":
        reason = robots["rule"]
    elif not got or not got["ok"]:
        reason = (got or {}).get("why") or "not fetched"
    elif parsed["error"]:
        reason = parsed["error"]
    elif not items:
        reason = "no valid item"
    row = {"feed_run": run_id_, "validation_id": f"v-{run_id_}-{rc.sha_text(ep['url'])[:12]}",
           "validated_at": _stamp(started), "registry_sha256": sha, "source_id": ep["source_id"],
           "endpoint_url": ep["url"], "final_url": (got or {}).get("final_url") or ep["url"],
           "http": (got or {}).get("http"), "content_type": (got or {}).get("content_type"),
           "response_sha256": (got or {}).get("sha256"), "bytes": (got or {}).get("bytes", 0),
           "transport_complete": bool(got and got["ok"]), "format": parsed["format"] if parsed else None,
           "parse_ok": bool(parsed and not parsed["error"]), "items": len(items),
           "newest_published": _stamp(stamps[-1]) if stamps else None,
           "oldest_published": _stamp(stamps[0]) if stamps else None, "parser_version": PARSER_VERSION,
           "ua_token": UA_TOKEN, "robots_http": robots["robots_http"], "robots_sha256": robots["robots_sha256"],
           "robots_decision": robots["decision"], "robots_rule": robots["rule"], "failure_reason": reason,
           "passed": reason is None, "cooldown_until": robots.get("cooldown_until")}
    row["row_sha256"] = validation_sha(row)
    return row


# --------------------------------------------------------------------------- origin verification
def authorized_endpoints(reg: Dict[str, Any]) -> set:
    """(source_id, url) pairs a registry version approves for this collector."""
    return {(s_["source_id"], str(e.get("url"))) for s_ in reg.get("sources", [])
            if s_.get("source_id") in SOURCES and s_.get("status") == "approved"
            and s_.get("retention_mode") in ("raw_permitted", "metadata_only") for e in s_.get("endpoints") or []}


def verify_origin(rq: Callable[[str], List[Dict[str, Any]]], project: str, dataset: str, run: str) -> bool:
    """R8: one run row whose stored manifest and report hashes match; whose registry is a version in
    REGISTRY_HISTORY that approved every endpoint the run recorded; whose digests equal every evidence table as
    read back now (an empty one included); and whose every validation relied on exists once, verifies, names the
    same endpoint and registry, and passed for a collected endpoint. A read that fails is raised; so is a pinned
    registry file that is missing or damaged."""
    if not _RUN.fullmatch(run or ""):
        return False
    man = rq(sql_readback(project, dataset, TABLE_RUNS, run))
    if len(man) != 1:
        return False
    tables = {t: rq(sql_readback(project, dataset, t, run)) for t in ORDER}
    m = man[0]
    reg = rn.registry_at(str(m.get("registry_sha256")))
    ids = sorted({str(c["validation_id"]) for c in tables[TABLE_COVERAGE] if c.get("validation_id")})
    if ids and not all(_VID.fullmatch(i) for i in ids):
        return False
    vals = rq(sql_validation_ids(project, dataset, ids)) if ids else []
    try:
        if reg is None or manifest_sha(m) != str(m.get("manifest_sha256")):
            return False
        report = m.get("report")
        if not isinstance(report, str) or rc.sha_text(report) != str(m.get("report_sha256")):
            return False
        digests = json.loads(str(m.get("digests")))
        for t in ORDER:
            d = digests.get(t) or {}
            if str(d.get("rows")) != str(len(tables[t])) or d.get("sha256") != digest(tables[t], FIELDS[t]):
                return False
        allowed = authorized_endpoints(reg)
        recorded = {(c["source_id"], c["endpoint_url"]) for c in tables[TABLE_COVERAGE]} | \
            {(r["source_id"], r["endpoint_url"]) for r in tables[TABLE_RECEIPTS]} | \
            {(f["source_id"], f["url"]) for f in tables[TABLE_FETCHES] if f.get("kind") != "robots"}
        if not recorded <= allowed:
            return False
        by_id = collections.defaultdict(list)
        for v in vals:
            by_id[str(v["validation_id"])].append(v)
        for c in tables[TABLE_COVERAGE]:
            vid = c.get("validation_id")
            if not vid:
                if c["status"] == "collected":
                    return False
                continue
            got = by_id.get(str(vid), [])
            if len(got) != 1 or validation_sha(got[0]) != str(got[0].get("row_sha256")) \
                    or got[0]["endpoint_url"] != c["endpoint_url"] \
                    or str(got[0]["registry_sha256"]) != str(m.get("registry_sha256")):
                return False
            if c["status"] == "collected" and str(got[0].get("passed")).lower() != "true":
                return False
        return True
    except (Stop, ValueError, TypeError, KeyError, AttributeError):
        return False


# --------------------------------------------------------------------------- the run
def slot(started: _dt.datetime) -> _dt.datetime:
    base = started.replace(minute=0, second=0, microsecond=0) - _dt.timedelta(hours=started.hour % 3)
    s = base + _dt.timedelta(minutes=SLOT_MINUTE)
    return s if s <= started else s - CADENCE


def _gz64(b: bytes) -> str:
    return base64.b64encode(gzip.compress(b, mtime=0)).decode("ascii")


def _host_cooldown(rows: Sequence[Dict[str, Any]]) -> Dict[str, _dt.datetime]:
    out: Dict[str, _dt.datetime] = {}
    for r in rows:
        t = _parse_stamp(r.get("until"))
        if t is not None and r.get("host"):
            out[r["host"]] = max(t, out.get(r["host"], t))
    return out


def run(session: Any, project: str, dataset: str, location: str, ua: str, *, opener: Callable[..., Any],
        sleep: Callable[[float], None], now_fn: Callable[[], _dt.datetime], write: bool,
        validate_only: bool = False) -> Dict[str, Any]:
    rq = lambda sql: cs.query_all(session, project, location, sql, label=QUERY_LABEL)  # noqa: E731
    started = now_fn().astimezone(UTC)                     # the ONE instant: permission, validation, slot
    sha, endpoints, suspended = feed_registry(started)
    run_id_ = "rf-" + started.strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    for table in SCHEMAS:
        asd.ensure_table(session, project, dataset, table,
                         spec=(SCHEMAS[table], PARTITION[table], CLUSTER[table], f"TFB research feeds: {table}"))
    latest = latest_validations(rq(sql_validations(project, dataset, sha)))
    cool = _host_cooldown(rq(sql_cooldowns(project, dataset)))
    fetches: List[Dict[str, Any]] = []
    cooldowns: List[Dict[str, Any]] = []
    robots_by_host: Dict[str, Dict[str, Any]] = {}
    clock = {"last": None}

    def cooling(host: str) -> bool:
        return cool.get(host) is not None and cool[host] > started

    def get(url: str, kind: str, source_id: Optional[str], keep: bool) -> Tuple[Dict[str, Any], int]:
        if clock["last"] is not None:
            sleep(SPACING)
        got = fetch(url, ua, opener, now_fn)
        clock["last"] = got["retrieved_at"]
        host = urllib.parse.urlsplit(url).hostname or ""
        until = None
        if got["http"] == 429:                              # R2: the host's own record, written at once
            wait = got["retry_after"] if got["retry_after"] is not None else DEFAULT_COOLDOWN
            t = _until(_parse_stamp(got["retrieved_at"]), wait)
            until = _stamp(t)
            cool[host] = max(t, cool.get(host, t))
            persist_cooldown({"feed_run": run_id_, "host": host, "url": url, "kind": kind, "http": 429,
                              "retry_after": int(min(got["retry_after"], 1e9)) if got["retry_after"] is not None
                              else None, "cooldown_until": until, "recorded_at": got["retrieved_at"]})
        fetches.append({"fetch_id": f"{kind}|{url}", "kind": kind, "host": host, "source_id": source_id, "url": url,
                        "final_url": got["final_url"], "http": got["http"], "ok": got["ok"],
                        "content_type": got["content_type"], "bytes": got["bytes"], "response_sha256": got["sha256"],
                        "retrieved_at": got["retrieved_at"],
                        "retry_after": int(min(got["retry_after"], 1e9)) if got["retry_after"] is not None else None,
                        "cooldown_until": until, "failure_reason": got["why"], "format": None, "parse_ok": None,
                        "items": None, "rejected": None,
                        "body_gz_b64": None, "replayable": False})   # R1: a body is attached only once screened
        return got, len(fetches) - 1

    def robots(ep: Dict[str, Any]) -> Dict[str, Any]:
        host = ep["host"]
        if host not in robots_by_host:
            robots_by_host[host] = get(f"https://{host}/robots.txt", "robots", None, False)[0]
        return robots_policy(robots_by_host[host], UA_TOKEN, ep["url"], started)

    def persist_cooldown(row: Dict[str, Any]) -> None:
        """R2: operational, so written in EVERY mode (a dry run's 429 binds the next sweep too), at once and read
        back - independent of validation, collection or publication failing later."""
        cooldowns.append(row)
        asd.load(session, project, dataset, location, TABLE_COOLDOWNS, None, [row], rh._env("GITHUB_RUN_ID"),
                 schema=SCHEMAS[TABLE_COOLDOWNS], disposition="WRITE_APPEND")
        back = rq(sql_readback(project, dataset, TABLE_COOLDOWNS, run_id_))
        if digest(back, FIELDS[TABLE_COOLDOWNS]) != digest(cooldowns, FIELDS[TABLE_COOLDOWNS]):
            raise Stop("a host cooldown read back is not the one written: nothing else is requested")

    # P1: revalidation first (written and read back before anything is collected); its response is reused (R5)
    new_vals, coverage, chosen = [], [], []
    reuse: Dict[str, Tuple[Dict[str, Any], int]] = {}
    for ep in endpoints:
        if cooling(ep["host"]):
            coverage.append(_cov(ep, "cooldown", "the host asked to wait (Retry-After)", latest.get(ep["url"])))
            continue
        ok_now, due, why = eligibility(latest.get(ep["url"]), started)
        if due or validate_only:
            pol = robots(ep)
            got, idx = None, None
            if pol["decision"] == "allow" and not cooling(ep["host"]):
                got, idx = get(ep["url"], "validation" if validate_only else "feed", ep["source_id"], False)
            if pol["decision"] == "suspend" or cooling(ep["host"]):
                # a host that asked to wait is not a failed validation: nothing is recorded against the endpoint
                coverage.append(_cov(ep, "cooldown", "the host asked to wait (Retry-After)", latest.get(ep["url"])))
                continue
            row = validate_endpoint(ep, pol, got, sha, started, run_id_)
            new_vals.append(row)
            ok_now, why = row["passed"], ("validated" if row["passed"] else f"validation failed: {row['failure_reason']}")
            latest[ep["url"]] = row
            if row["passed"] and got is not None:
                reuse[ep["url"]] = (got, idx)
        if not ok_now:
            coverage.append(_cov(ep, "not_validated", why, latest.get(ep["url"])))
            continue
        chosen.append(ep)
    for ep in suspended:
        coverage.append(_cov(ep, "suspended", ep["reason"], latest.get(ep["url"])))
    if write and new_vals:
        _write_rows(session, project, dataset, location, rq, TABLE_VALIDATION, run_id_, new_vals)
    if validate_only:
        report = {"mode": "validate", "endpoints": len(endpoints), "validated": len(new_vals),
                  "passed": sum(1 for v in new_vals if v["passed"]), "suspended": len(suspended),
                  "script_version": __version__}
        return {"report": report, "feed_run": None, "validations": new_vals, "rows": {}, "run_id": run_id_}

    # collection
    known: Dict[Tuple[str, str], set] = collections.defaultdict(set)
    for k in rq(sql_known(project, dataset)):
        known[(str(k["item_id"]), str(k["revision_id"]))].add(str(k["feed_run"]))
    preds: Dict[str, List[str]] = collections.defaultdict(list)
    for p in rq(sql_predecessors(project, dataset)):          # R7: every candidate, newest first, no cap
        if p["feed_run"] not in preds[p["endpoint_url"]]:
            preds[p["endpoint_url"]].append(p["feed_run"])
    verified: Dict[str, bool] = {}

    def trusted(run_: str) -> bool:
        if run_ not in verified:
            try:
                verified[run_] = verify_origin(rq, project, dataset, run_)
            except Stop:
                raise
            except Exception as exc:  # noqa: BLE001 - the archive could not be read: nothing is published
                raise Stop("the origin evidence cannot be read, so it is not verified: nothing is published") from exc
        return verified[run_]

    items_out: Dict[Tuple[str, str], Dict[str, Any]] = {}
    receipts: List[Dict[str, Any]] = []
    dates: Optional[Dict[Tuple[str, str], List[Tuple[str, Optional[_dt.datetime]]]]] = None
    for ep in chosen:
        pol = robots(ep)
        if pol["decision"] == "suspend" or (cooling(ep["host"]) and ep["url"] not in reuse):
            coverage.append(_cov(ep, "cooldown", pol["rule"], latest.get(ep["url"])))
            continue
        if pol["decision"] != "allow":
            coverage.append(_cov(ep, "rights_blocked", pol["rule"], latest.get(ep["url"])))
            continue
        if ep["url"] in reuse:
            got, idx = reuse[ep["url"]]                       # R5: one GET an endpoint a sweep (already in hand)
        else:
            got, idx = get(ep["url"], "feed", ep["source_id"], False)
        if got["http"] == 429:
            coverage.append(_cov(ep, "cooldown", "HTTP 429 (Retry-After)", latest.get(ep["url"])))
            continue
        try:                                                  # R4: a bad answer stays local to its endpoint
            parsed = parse_feed(got["body"], ep["url"]) if got["ok"] else \
                {"format": None, "items": [], "rejected": 0, "error": got["why"], "native_counts": {}}
            kept_raw = [r for r in parsed["items"] if not (ep["retention_mode"] == "raw_permitted" and third_party(r))]
            excluded = len(parsed["items"]) - len(kept_raw)
            its = identify(ep["source_id"], ep["retention_mode"], kept_raw, ep.get("retained_fields"),
                           parsed["native_counts"]) if not parsed["error"] else []
        except Exception as exc:  # noqa: BLE001 - only its type is kept
            parsed, excluded, its = {"format": None, "items": [], "rejected": 0,
                                     "error": f"processing failure ({type(exc).__name__})"}, 0, []
        fetches[idx].update({"format": parsed["format"], "parse_ok": bool(got["ok"] and not parsed["error"]),
                             "items": len(parsed["items"]), "rejected": parsed["rejected"]})
        # R1: the bytes are kept only for raw_permitted sources whose WHOLE response is clear of third-party notices
        replay = bool(ep["retention_mode"] == "raw_permitted" and got["ok"] and not parsed["error"]
                      and not excluded and not body_restricted(got["body"]))
        fetches[idx].update({"body_gz_b64": _gz64(got["body"]) if replay else None, "replayable": replay})
        its = [dict(i, replayable=replay) for i in its]
        if not got["ok"] or parsed["error"]:
            coverage.append(_cov(ep, "failed", parsed["error"] or got["why"], latest.get(ep["url"])))
            continue
        occ: Dict[str, int] = collections.Counter()
        new_here = 0
        for it in its:
            occ[it["item_id"]] += 1
            receipts.append({"receipt_id": rc.sha_text(f"{run_id_}|{ep['url']}|{it['item_id']}|{occ[it['item_id']]}"),
                             "source_id": ep["source_id"], "endpoint_url": ep["url"], "item_id": it["item_id"],
                             "revision_id": it["revision_id"], "occurrence": occ[it["item_id"]],
                             "retrieved_at": got["retrieved_at"]})
            key = (it["item_id"], it["revision_id"])
            if key in items_out:
                continue
            if any(trusted(o) for o in sorted(known.get(key, ()))):
                continue                                        # stored by a run whose evidence verifies
            items_out[key] = dict(it, first_seen_at=got["retrieved_at"])
            new_here += 1
        # P3 / R7: continuity against the exact revisions the verified predecessor received at this endpoint
        pred = next((p for p in preds.get(ep["url"], []) if trusted(p)), None)
        overlap, status = None, "partial_no_predecessor"
        if pred is not None:
            prev = {(r["item_id"], r["revision_id"]) for r in rq(sql_readback(project, dataset, TABLE_RECEIPTS, pred))
                    if r["endpoint_url"] == ep["url"]}
            now_ids = {i["item_id"] for i in its}
            overlap = bool({i for i, _ in prev} & now_ids)
            if dates is None:
                dates = collections.defaultdict(list)
                for r in rq(sql_known_dates(project, dataset)):
                    dates[(r["item_id"], r["revision_id"])].append((str(r["feed_run"]), _parse_stamp(r.get("published_at"))))
            status = "unproven" if overlap and not _missing(dates, prev, its, trusted) else "gap_possible"
        keys = {i["announcement_key"] for i in its if i["announcement_key"]}
        coverage.append(dict(_cov(ep, "collected", None, latest.get(ep["url"])), fetch_complete=True,
                             overlap_observed=overlap, window_status=status, predecessor_run=pred, items=len(its),
                             rejected=parsed["rejected"], new_revisions=new_here, excluded=excluded,
                             announcements=len(keys), unresolved=sum(1 for i in its if not i["announcement_key"])))
    for it in items_out.values():                           # R5: the earliest receipt of the revision, wherever
        it["first_seen_at"] = min((r["retrieved_at"] for r in receipts
                                   if (r["item_id"], r["revision_id"]) == (it["item_id"], it["revision_id"])),
                                  key=lambda v: _parse_stamp(v))

    runs = rq(sql_runs(project, dataset))
    prev_start = max((t for t in (_parse_stamp(r.get("started_at")) for r in runs) if t is not None and t < started),
                     default=None)
    missed = 0
    if prev_start is not None:
        missed = max(0, int((slot(started) - slot(prev_start)) / CADENCE) - 1)
    report = {"mode": "collect", "endpoints": len(endpoints) + len(suspended),
              "statuses": {s_: sum(1 for c in coverage if c["status"] == s_) for s_ in STATUSES},
              "validated_now": len(new_vals), "items": sum(c["items"] for c in coverage),
              "new_revisions": len(items_out), "receipts": len(receipts),
              "excluded": sum(c["excluded"] for c in coverage),
              "announcements": len({i["announcement_key"] for i in items_out.values() if i["announcement_key"]}),
              "gap_possible": sum(1 for c in coverage if c["window_status"] == "gap_possible"),
              "missed_sweeps": missed, "requests": len(fetches), "script_version": __version__}
    rows = {TABLE_FETCHES: fetches, TABLE_ITEMS: list(items_out.values()), TABLE_RECEIPTS: receipts,
            TABLE_COVERAGE: coverage}
    out = {"report": report, "rows": rows, "started": started, "run_id": run_id_, "feed_run": None, "sha": sha,
           "prev_start": prev_start, "missed": missed, "validations": new_vals}
    if write:
        out["feed_run"] = publish(session, project, dataset, location, rq, out, now_fn)
    return out


def _missing(dates: Dict[Tuple[str, str], List[Tuple[str, Optional[_dt.datetime]]]], prev: set,
             its: List[Dict[str, Any]], trusted: Callable[[str], bool]) -> bool:
    """A rolling feed drops its OLDEST items. An item the predecessor received that is no longer here is an
    ordinary roll-off ONLY when it is proven older than this fetch's oldest stated item. Anything else makes the
    window gap_possible (R7): a vanished revision stated as no older (a pinned old item can keep an overlap while
    newer items vanish), one whose date comes from no verified holder run, one with no stated date, or any
    vanished item when this fetch states no date to compare with. When nothing vanished, nothing is compared."""
    now_ids = {i["item_id"] for i in its}
    stamps = [t for t in (_parse_stamp(i["published_at"]) for i in its) if t is not None]
    oldest = min(stamps) if stamps else None
    for iid, rid in prev:
        if iid in now_ids:
            continue
        if oldest is None:
            return True                                    # nothing current to compare with
        held = [t for run_, t in dates.get((iid, rid), []) if trusted(run_)]   # only a verified holder's date
        if not held or any(t is None for t in held) or max(held) >= oldest:
            return True
    return False


def sql_known_dates(project: str, dataset: str) -> str:
    return (f"SELECT DISTINCT x.item_id, x.revision_id, x.feed_run, FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', "
            f"x.published_at, 'UTC') AS published_at FROM `{project}.{dataset}.{TABLE_ITEMS}` AS x "
            f"JOIN `{project}.{dataset}.{TABLE_RUNS}` AS r ON r.feed_run = x.feed_run")


def _cov(ep: Dict[str, Any], status: str, reason: Optional[str], val: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    return {"source_id": ep["source_id"], "endpoint_url": ep["url"], "status": status, "reason": reason,
            "fetch_complete": False, "overlap_observed": None, "window_complete": False, "window_status": None,
            "continuity_rule": CONTINUITY_RULE, "predecessor_run": None, "items": 0, "rejected": 0,
            "new_revisions": 0, "excluded": 0, "announcements": 0, "unresolved": 0,
            "validation_id": (val or {}).get("validation_id")}


def _write_rows(session: Any, project: str, dataset: str, location: str, rq: Callable[[str], List[Dict[str, Any]]],
                table: str, run_id_: str, rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    """R8: loaded (when there is anything to load) and ALWAYS read back: an empty set must read back empty."""
    gh_run = rh._env("GITHUB_RUN_ID")
    if rows:
        asd.load(session, project, dataset, location, table, None, rows, gh_run, schema=SCHEMAS[table],
                 disposition="WRITE_APPEND")
    back = rq(sql_readback(project, dataset, table, run_id_))
    if len(back) != len(rows) or any(b.get("feed_run") != run_id_ for b in back) \
            or digest(back, FIELDS[table]) != digest(rows, FIELDS[table]):
        raise Stop(f"the rows written to {table} are not the rows kept: no run row is written")
    return {"rows": len(back), "sha256": digest(back, FIELDS[table])}


def publish(session: Any, project: str, dataset: str, location: str, rq: Callable[[str], List[Dict[str, Any]]],
            res: Dict[str, Any], now_fn: Callable[[], _dt.datetime]) -> str:
    """Every table loaded, read back and compared with what was kept; only then the run row, read back too.
    decided_at is sampled after collection, never before the run's instant."""
    run_id_ = res["run_id"]
    # R8: the proof a later run will require is checked BEFORE anything is published
    ids = sorted({str(c["validation_id"]) for c in res["rows"][TABLE_COVERAGE] if c.get("validation_id")})
    vals = rq(sql_validation_ids(project, dataset, ids)) if ids else []
    count = collections.Counter(str(v["validation_id"]) for v in vals)
    for c in res["rows"][TABLE_COVERAGE]:
        vid = c.get("validation_id")
        if c["status"] == "collected" and not vid:
            raise Stop("a collected endpoint without a validation: nothing is published")
        if not vid:
            continue
        v = next((v for v in vals if str(v["validation_id"]) == str(vid)), None)
        if count[str(vid)] != 1 or v is None or validation_sha(v) != str(v.get("row_sha256")) \
                or (c["status"] == "collected" and str(v.get("passed")).lower() != "true"):
            raise Stop("a validation relied on is not unique and verified: nothing is published")
    decided = _stamp(max(now_fn().astimezone(UTC), res["started"]))
    digests = {}
    for t in ORDER:
        kept = [dict(r, feed_run=run_id_, decided_at=decided) for r in res["rows"][t]]
        if t == TABLE_ITEMS:
            kept = [dict(r, verified_at=decided, categories=json.dumps(r["categories"], separators=(",", ":")))
                    for r in kept]
        digests[t] = _write_rows(session, project, dataset, location, rq, t, run_id_, kept)
    text = json.dumps(res["report"], sort_keys=True, separators=(",", ":"))
    row = {"feed_run": run_id_, "decided_at": decided, "started_at": _stamp(res["started"]),
           "scheduled_for": _stamp(slot(res["started"])), "event_name": rh._env("GITHUB_EVENT_NAME") or None,
           "previous_run_started_at": _stamp(res["prev_start"]) if res["prev_start"] else None,
           "missed_sweeps": res["missed"], "registry_sha256": res["sha"], "script_version": __version__,
           "parser_version": PARSER_VERSION, "robots_version": ROBOTS_VERSION, "ua_token": UA_TOKEN,
           "report": text, "report_sha256": rc.sha_text(text),
           "digests": json.dumps(digests, sort_keys=True, separators=(",", ":")),
           "code_commit": rh._env("GITHUB_SHA") or None, "run_id": rh._env("GITHUB_RUN_ID") or None}
    row["manifest_sha256"] = manifest_sha(row)
    asd.load(session, project, dataset, location, TABLE_RUNS, None, [row], rh._env("GITHUB_RUN_ID"),
             schema=SCHEMAS[TABLE_RUNS], disposition="WRITE_APPEND")
    back = rq(sql_readback(project, dataset, TABLE_RUNS, run_id_))
    if len(back) != 1 or _canon(back[0], MANIFEST_FIELDS) != _canon(row, MANIFEST_FIELDS) \
            or str(back[0].get("manifest_sha256")) != row["manifest_sha256"] \
            or manifest_sha(back[0]) != row["manifest_sha256"]:
        raise Stop("the run row read back is not the one written: the publication is not valid")
    return run_id_


def public_view(report: Dict[str, Any], recorded: bool, run: Optional[str]) -> Dict[str, Any]:
    return dict(report, recorded=recorded, feed_run=run)


def main(argv: Optional[Sequence[str]] = None, session: Any = None, opener: Callable[..., Any] = None,
         sleep: Callable[[float], None] = time.sleep,
         now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(UTC)) -> int:
    ap = argparse.ArgumentParser(description="The official T1 feed collector (Board, BIS, BLS). Decides nothing.")
    ap.add_argument("--write", action="store_true", help="append the evidence tables, the run row last")
    ap.add_argument("--validate", action="store_true", help="validate every approved endpoint (P1) and stop")
    ap.add_argument("--out", default="research_feeds.json", help="where the counts-only report is written")
    args = ap.parse_args(argv)
    if not enabled():
        _out("TFB_RESEARCH_FEEDS is off: nothing was read")
        return 0
    project = rh._env("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36")
    dataset = rh._env("TFB_BQ_DATASET", "tfb_archive")
    location = rh._env("TFB_BQ_LOCATION", "US")
    try:
        ua = user_agent()                                    # P8: no declared agent, no network
        res = run(session if session is not None else ams.make_session(), project, dataset, location, ua,
                  opener=opener or default_opener, sleep=sleep, now_fn=now_fn, write=args.write,
                  validate_only=args.validate)
        view = public_view(res["report"], bool(res.get("feed_run")) or (args.write and args.validate),
                           res.get("feed_run"))
        Path(args.out).write_text(json.dumps(view, sort_keys=True) + "\n", encoding="utf-8")
        _out(json.dumps(view, sort_keys=True))
        if not args.write:
            _out("not recorded (no --write)")
        return 0
    except Exception as exc:  # noqa: BLE001 - a public log never carries the contact, a title or a link
        _out("stopped: " + (f"Stop: {exc}"[:300] if isinstance(exc, Stop) else type(exc).__name__))
        _out("at " + rh.where(exc))
        return 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
