#!/usr/bin/env python3
"""scripts/research_notices.py - the official-notice intake (build 1 of the research programme's notice work).

WHY
The research registry (exits.not_an_exit) lets two provider codes be one security only on a verified ISIN match or on
an official corporate-action notice. research_identity hashes notices but consumes none. This script gathers the
official documents that establish a SYMBOL CHANGE - Nasdaq's Equity Corporate Actions alerts and SEC EDGAR filings -
keeps their bytes, and reads each symbol-change event out of them with its dates, CUSIP and state, under the frozen
conventions config/research_notices_v1.json 1.0.0 (ChatGPT's rulings of 18 Dec 2026, N1-N5). It links nothing:
research_identity consumes notices only after a separate reviewed change (ruling B), and this script never writes
research_identity_notices (identity hashes that table whenever it exists).

WHAT IT READS (only what it is asked; nothing on a schedule in this version)
  --eca ECA2022-125,ECA2026-89      Nasdaq alerts, https://www.nasdaqtrader.com/TraderNews.aspx?id=<id>, at most one
                                     request a second.
  --sec CIK/ACCESSION/FILE[,...]    EDGAR documents, https://www.sec.gov/Archives/edgar/data/<cik>/<acc>/<file>, with
                                     the declared User-Agent TFB_SEC_USER_AGENT (required for SEC), at most 5 requests a
                                     second (SEC's published limit is 10).
  --efts "query" --forms --start --end   EDGAR full-text search (2001 onward) for DISCOVERY: the hits are listed in the
                                     report and fetched with --sec; an empty, failed or truncated search never proves
                                     that no notice exists.
A document is accepted only as a complete HTTP 200 (no Content-Range, Content-Length equal to the bytes read).

WHAT IT READS OUT (pure; parser_version below)
  ECA alert   the alert number, its publication date (the dated line before the title - an UPDATED alert keeps its
              original date, so the update marker is recorded apart), and its detail blocks. A block is a symbol
              change when it gives the old symbol (Current Symbol, or Symbol beside a New Symbol), the new symbol and
              an effective date (Marketplace Effective Date for Change, or Effective Date). Each such block is one
              event with its CUSIP, company/issue and the character offsets of every field. Other blocks (spin-offs,
              suspensions, a symbol ASSIGNED to another issuer) give no symbol-change event: nothing is stitched.
              source_kind official; event_state confirmed (the exchange executes the change on the effective date).
  SEC filing  a window of one or two sentences that names a symbol change: the new symbol (under the (new) ticker
              symbol 'X'), the old one (replace(d) ... (current) ticker symbol 'Y', formerly / previously 'Y', from 'Y'
              to 'X') and a date. Future tense (will, expects, intends) -> event_state proposed (an announcement);
              past tense (began trading, replaced, changed) -> confirmed (retrospective). A document that names only
              one symbol gives no event. source_kind official.
  offsets     every field keeps [start, end) character offsets in the document's text as decoded (UTF-8), so the
              reading can be checked against the bytes kept.

WHAT IT WRITES (only with --write; append only; BigQuery only; separate intake tables - ruling B)
  research_notice_documents  one row per document revision: source, ids, parent (an exhibit's filing), URL, issuer,
                             published_at / revision marker / retrieved_at kept apart, bytes once (Base64), SHA-256.
                             A revision already stored (same document_version_id) is not stored again.
  research_notice_events     one row per event read from a revision, bound to it by its body SHA-256.
  research_notice_runs       one row per run, WRITTEN LAST, only after the rows above were read back and found
                             complete and unchanged; then read back itself.
Always: the report (counts only, no symbol) as JSON at --out.

SWITCH: repository Variable TFB_RESEARCH_NOTICES=off reads nothing (default on).

v1.0.0 (2026-12-18)  new, built to the frozen conventions (research_notices_v1.json 1.0.0, SHA-256 pinned) and
                     ChatGPT's SEC discovery ruling of 18 Dec 2026.
"""
from __future__ import annotations

import argparse
import base64
import datetime as _dt
import hashlib
import html
import json
import re
import sys
import time
import urllib.parse
import urllib.request
import uuid
from http.client import IncompleteRead
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

import archive_market_series as ams  # same folder: the BigQuery session and the default opener
import archive_symbol_deep as asd    # same folder: table and load helpers
import capture_safety as cs          # same folder: a query read in full
import research_history as rh        # same folder: env and field helpers

__version__ = "1.0.0"
PARSER_VERSION = "notices-parser-1.0.0"

QUERY_LABEL = "research-notices"
UTC = _dt.timezone.utc
CONFIG_PATH = Path(__file__).resolve().parents[1] / "config" / "research_notices_v1.json"
CONFIG_SHA256 = "f2d447df27b583bd5539409f27dcc06903c427c640abf23faa67e472614155ba"   # 1.0.0, frozen, literal

ECA_URL = "https://www.nasdaqtrader.com/TraderNews.aspx?id={id}"
SEC_DOC_URL = "https://www.sec.gov/Archives/edgar/data/{cik}/{acc}/{file}"
EFTS_URL = "https://efts.sec.gov/LATEST/search-index"
MAX_BYTES = 25_000_000
ECA_PAUSE = 1.0                 # seconds between nasdaqtrader requests
SEC_PAUSE = 0.2                 # 5 a second, under SEC's 10

TABLE_DOCS = "research_notice_documents"
TABLE_EVENTS = "research_notice_events"
TABLE_RUNS = "research_notice_runs"

_S, _I, _B = "STRING", "INTEGER", "BOOLEAN"
_f = rh._f
SCHEMA_DOCS = [
    _f("notice_run", _S, "REQUIRED", "the run that first stored this revision"),
    _f("document_version_id", _S, "REQUIRED", "SHA-256 of source|document_id|body_sha256, first 32 hex"),
    _f("source", _S, "REQUIRED", "nasdaq_eca or sec_filing"),
    _f("document_id", _S, "REQUIRED", "ECA number, or accession:file (an exhibit is its own document)"),
    _f("parent_document_id", _S, "NULLABLE", "for an SEC document: its filing (the accession)"),
    _f("document_url", _S, "REQUIRED", "the address read"),
    _f("issuer_cik", _S, "NULLABLE", "SEC: the issuer's CIK"),
    _f("issuer_name", _S, "NULLABLE", "as the document gives it"),
    _f("published_at", "DATE", "NULLABLE", "the document's own publication date (an updated alert keeps its first date)"),
    _f("revision_marker", _S, "NULLABLE", "the document's own update marker, e.g. 'UPDATED: Merger Closed'"),
    _f("revision_at", "DATE", "NULLABLE", "the update's own date, when the document gives one"),
    _f("retrieved_at", "TIMESTAMP", "REQUIRED", "when the bytes arrived (UTC)"),
    _f("http", _I, "REQUIRED", "the HTTP status (200: only complete answers are kept)"),
    _f("body_sha256", _S, "REQUIRED", "SHA-256 of the bytes"),
    _f("body_bytes", _I, "REQUIRED", "how many bytes"),
    _f("body_b64", _S, "REQUIRED", "the bytes as received, Base64"),
    _f("parser_version", _S, "REQUIRED", "the reader that read it"),
]
SCHEMA_EVENTS = [
    _f("notice_run", _S, "REQUIRED", "the run that read it"),
    _f("event_id", _S, "REQUIRED", "SHA-256 of document_version_id|event_index, first 32 hex"),
    _f("document_version_id", _S, "REQUIRED", "the revision it was read from"),
    _f("body_sha256", _S, "REQUIRED", "that revision's SHA-256 (the binding)"),
    _f("event_index", _I, "REQUIRED", "the event's place in its document, from 0"),
    _f("event", _S, "REQUIRED", "symbol_change"),
    _f("source_kind", _S, "REQUIRED", "official or candidate"),
    _f("event_state", _S, "REQUIRED", "proposed, confirmed or cancelled"),
    _f("revision_action", _S, "REQUIRED", "original, correction or cancellation"),
    _f("supersedes_id", _S, "NULLABLE", "the event this revision replaces (set by a later reviewed change)"),
    _f("security_class", _S, "NULLABLE", "the class or issue as the document gives it"),
    _f("old_code", _S, "REQUIRED", "the old symbol as given (no exchange suffix)"),
    _f("new_code", _S, "REQUIRED", "the new symbol as given"),
    _f("old_cusip", _S, "NULLABLE", "the CUSIP the document gives for the security before the change"),
    _f("new_cusip", _S, "NULLABLE", "the CUSIP after (the same when the document says it is unchanged or gives one)"),
    _f("announcement_date", "DATE", "NULLABLE", "when the change was announced, when the document says"),
    _f("effective_date", "DATE", "REQUIRED", "the effective date the document gives"),
    _f("extract", _S, "REQUIRED", "JSON: each field read with its [start, end) character offsets in the text"),
    _f("status", _S, "REQUIRED", "official, or rejected: reason"),
]
SCHEMA_RUNS = [
    _f("notice_run", _S, "REQUIRED", "the run's id"),
    _f("decided_at", "TIMESTAMP", "REQUIRED", "when the run ended (UTC)"),
    _f("asked", _S, "REQUIRED", "JSON: what was asked (ECA ids, SEC documents, searches)"),
    _f("report", _S, "REQUIRED", "the report as JSON: counts only"),
    _f("report_sha256", _S, "REQUIRED", "SHA-256 of the report"),
    _f("documents_rows", _I, "REQUIRED", "document rows this run stored, as read back"),
    _f("documents_sha256", _S, "REQUIRED", "digest of those rows as read back"),
    _f("events_rows", _I, "REQUIRED", "event rows this run stored, as read back"),
    _f("events_sha256", _S, "REQUIRED", "digest of those rows as read back"),
    _f("config_sha256", _S, "REQUIRED", "SHA-256 of config/research_notices_v1.json"),
    _f("script_version", _S, "REQUIRED", "version of this script"),
    _f("code_commit", _S, "NULLABLE", "the commit the run checked out"),
    _f("run_id", _S, "NULLABLE", "the workflow run"),
]
SPECS = {
    TABLE_DOCS: (SCHEMA_DOCS, None, ["source"], "Research notices: official documents as received, once per revision; append-only"),
    TABLE_EVENTS: (SCHEMA_EVENTS, None, ["event"], "Research notices: symbol-change events read from the documents; append-only"),
    TABLE_RUNS: (SCHEMA_RUNS, None, None, "Research notices: one row a run, written last; append-only"),
}
DOC_FIELDS = tuple(f["name"] for f in SCHEMA_DOCS if f["name"] not in ("notice_run", "retrieved_at"))
EVENT_FIELDS = tuple(f["name"] for f in SCHEMA_EVENTS if f["name"] != "notice_run")


class Stop(RuntimeError):
    """A stop whose message this script wrote: never data from a document."""


def _out(msg: str) -> None:
    print(f"[research_notices v{__version__}] {msg}", file=sys.stderr, flush=True)


def enabled() -> bool:
    return (rh._env("TFB_RESEARCH_NOTICES", "on") or "on").strip().lower() not in ("off", "0", "false", "no")


def sha_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def sha_text(t: str) -> str:
    return sha_bytes(t.encode("utf-8"))


def check_config(path: Path = CONFIG_PATH) -> str:
    """The conventions are frozen: the file must be the pinned 1.0.0."""
    sha = sha_bytes(path.read_bytes())
    if sha != CONFIG_SHA256:
        raise Stop("the notice conventions are not the frozen 1.0.0 file")
    return sha


# --------------------------------------------------------------------- text with offsets (pure)
_TAG = re.compile(r"<(script|style)\b.*?</\1\s*>|<!--.*?-->|<[^>]*>", re.S | re.I)
_ENTITY = re.compile(r"&(#\d+|#[xX][0-9a-fA-F]+|[A-Za-z][A-Za-z0-9]*);")


def plain_text(raw: str) -> Tuple[str, List[int]]:
    """The visible text of an HTML document, whitespace collapsed to one space, with the index in `raw` of every
    character of the result. Tags (and script, style and comments) become a space; entities are decoded."""
    out: List[str] = []
    src: List[int] = []

    def put(ch: str, at: int) -> None:
        if ch.isspace() or ch == "\u00a0":
            if out and out[-1] != " ":
                out.append(" ")
                src.append(at)
        else:
            out.append(ch)
            src.append(at)

    i, n = 0, len(raw)
    while i < n:
        if raw[i] == "<":
            m = _TAG.match(raw, i)
            if m:
                put(" ", i)
                i = m.end()
                continue
        if raw[i] == "&":
            m = _ENTITY.match(raw, i)
            if m:
                for ch in html.unescape(m.group(0)):
                    put(ch, i)
                i = m.end()
                continue
        put(raw[i], i)
        i += 1
    text = "".join(out)
    return text, src


_MONTHS = {m: i for i, m in enumerate(("January", "February", "March", "April", "May", "June", "July", "August",
                                        "September", "October", "November", "December"), 1)}
_DATE = re.compile(r"\b(January|February|March|April|May|June|July|August|September|October|November|December)"
                   r"\s+(\d{1,2})(?:st|nd|rd|th)?,?\s+(\d{4})\b")


def parse_date(text: str) -> Optional[str]:
    m = _DATE.search(text or "")
    if not m:
        return None
    try:
        return _dt.date(int(m.group(3)), _MONTHS[m.group(1)], int(m.group(2))).isoformat()
    except ValueError:
        return None


def _span(src: Sequence[int], start: int, end: int) -> List[int]:
    """[start, end) in the text -> [start, end) in the raw document."""
    if start >= end or start < 0 or end > len(src):
        return [-1, -1]
    return [src[start], src[end - 1] + 1]


# --------------------------------------------------------------------- the Nasdaq alert (pure)
_ECA_TITLE = re.compile(r"Equity Corporate Actions Alert\s*#\s*(\d{4})\s*-\s*(\d+)")
_LABELS = ["Company Name/Issue", "Parent Company/Issue", "Company Name", "CUSIP#", "CUSIP", "Current Symbol",
           "New Symbol", "Symbol", "Marketplace Effective Date for Change", "Marketplace Effective Date for Suspension",
           "Effective Date", "Expected First Trade Date", "Last Trading Date", "Record Date", "Payment Date", "EX Date",
           "Due Bill Redeemable Date", "Merger Consideration"]
_LABEL = re.compile(r"(?<![A-Za-z/])(" + "|".join(re.escape(x) for x in sorted(_LABELS, key=len, reverse=True)) + r")\s*:\s*")
_BLOCK_START = ("Company Name/Issue", "Parent Company/Issue", "Company Name")
_SYM = re.compile(r"[A-Z]{1,6}(?:\.[A-Z]{1,2})?")
_CUSIP = re.compile(r"[0-9A-Z]{8}[0-9]")
_STATE_WORDS = {"cancellation": re.compile(r"\b(CANCELL?ED|RESCINDED|WITHDRAWN)\b", re.I),
                "correction": re.compile(r"\bCORRECT(ED|ION)\b", re.I)}


_SYMBOL_LABELS = ("Current Symbol", "New Symbol", "Symbol")
_DATE_LABELS = ("Marketplace Effective Date for Change", "Marketplace Effective Date for Suspension", "Effective Date",
                "Expected First Trade Date", "Last Trading Date", "Record Date", "Payment Date", "EX Date",
                "Due Bill Redeemable Date")
_NAME_LABELS = ("Company Name/Issue", "Parent Company/Issue", "Company Name")


def field_value(label: str, text: str, start: int, end: int) -> Optional[Tuple[str, int, int]]:
    """The value a label gives, read at the label's end and no further than the next label: a symbol is its first
    token, a CUSIP its nine characters, a date the first date written there, a name everything up to the next label
    (none past 200 characters: that is prose, not a name). Returns (value, start, end) in the text, or None."""
    seg = text[start:end]
    lead = len(seg) - len(seg.lstrip())
    if label in _SYMBOL_LABELS:
        m = re.match(r"\s*([A-Z]{1,6}(?:\.[A-Z]{1,2})?)(?![A-Za-z0-9])", seg)
    elif label in ("CUSIP#", "CUSIP"):
        m = re.match(r"\s*([0-9A-Z]{8}[0-9])(?![A-Za-z0-9])", seg)
    elif label in _DATE_LABELS:
        m = re.match(r"\s*(" + _DATE.pattern + ")", seg)
    elif label in _NAME_LABELS:
        val = seg.strip()
        if not val or len(val) > 200:
            return None
        return val, start + lead, start + lead + len(val)
    else:
        return None
    if not m:
        return None
    return m.group(1), start + m.start(1), start + m.end(1)


def parse_eca(body: bytes) -> Dict[str, Any]:
    """The alert's document fields and its symbol-change events (see the module doc)."""
    raw = body.decode("utf-8", errors="strict")
    text, src = plain_text(raw)
    titles = list(_ECA_TITLE.finditer(text))
    if not titles:
        return {"document_id": None, "events": [], "reason": "no alert title"}
    t = titles[-1]                                           # the page's own <title> comes first; the alert last
    start = t.start()
    stop = text.find("Email Alert Subscriptions", start)
    stop = stop if stop > start else len(text)
    head = text[max(0, start - 60):start]
    published = parse_date(head)
    title_line = text[t.start():min(stop, t.start() + 400)]
    rev = re.search(r"\((UPDATED[^)]*|CORRECTED[^)]*|CANCELL?ED[^)]*)\)", title_line, re.I)
    action = "original"
    for name, pat in _STATE_WORDS.items():
        if rev and pat.search(rev.group(1)):
            action = name
    labels = [(m.group(1), m.start(), m.end()) for m in _LABEL.finditer(text, t.end(), stop)]
    blocks: List[List[Tuple[str, str, int, int]]] = []
    for i, (lab, ls, le) in enumerate(labels):
        vend = labels[i + 1][1] if i + 1 < len(labels) else stop
        got = field_value(lab, text, le, vend)
        if lab in _BLOCK_START or not blocks:
            blocks.append([])
        if got is not None:
            blocks[-1].append((lab, got[0], got[1], got[2]))
    events = []
    for bi, blk in enumerate(blocks):
        d = {lab: (val, s, e) for lab, val, s, e in blk}
        old = d.get("Current Symbol") or (d.get("Symbol") if "New Symbol" in d else None)
        new = d.get("New Symbol")
        eff = d.get("Marketplace Effective Date for Change") or d.get("Effective Date")
        if not (old and new and eff):
            continue
        if not _SYM.fullmatch(old[0]) or not _SYM.fullmatch(new[0]) or old[0] == new[0]:
            continue
        eff_date = parse_date(eff[0])
        if not eff_date:
            continue
        cusip = d.get("CUSIP#") or d.get("CUSIP")
        cusip_v = cusip[0] if cusip and _CUSIP.fullmatch(cusip[0]) else None
        issue = d.get("Company Name/Issue") or d.get("Company Name")
        extract = {"old_code": _span(src, old[1], old[2]), "new_code": _span(src, new[1], new[2]),
                   "effective_date": _span(src, eff[1], eff[2])}
        if cusip_v:
            extract["cusip"] = _span(src, cusip[1], cusip[2])
        if issue:
            extract["security_class"] = _span(src, issue[1], issue[2])
        events.append({"event_index": len(events), "block": bi, "event": "symbol_change", "source_kind": "official",
                       "event_state": "cancelled" if action == "cancellation" else "confirmed",
                       "revision_action": action, "security_class": issue[0] if issue else None,
                       "old_code": old[0], "new_code": new[0], "old_cusip": cusip_v, "new_cusip": cusip_v,
                       "announcement_date": None, "effective_date": eff_date, "extract": extract, "status": "official"})
    return {"document_id": f"ECA{t.group(1)}-{int(t.group(2))}", "published_at": published,
            "revision_marker": rev.group(1).strip() if rev else None, "revision_at": None,
            "issuer_name": None, "events": events, "blocks": len(blocks)}


# --------------------------------------------------------------------- an SEC document (pure)
_Q = r"[\"'‘’“”]"
_TICK = _Q + r"([A-Z]{1,6}(?:\.[A-Z]{1,2})?)[,.]?" + _Q
_NEW = re.compile(r"(?:new\s+(?:ticker\s+|trading\s+)?symbol|under\s+the\s+(?:new\s+)?(?:ticker\s+|trading\s+)?symbol|"
                  r"(?:ticker\s+)?symbol\s+to)\s+" + _TICK, re.I)
_OLD = re.compile(r"(?:replace[sd]?\s+(?:the\s+)?(?:company's\s+|its\s+|our\s+)?(?:current\s+)?(?:ticker\s+|trading\s+)?symbol|"
                  r"current\s+(?:ticker\s+|trading\s+)?symbol|formerly(?:\s+traded)?(?:\s+under)?(?:\s+the)?(?:\s+(?:ticker\s+)?symbol)?|"
                  r"previously(?:\s+traded)?(?:\s+under)?(?:\s+the)?(?:\s+(?:ticker\s+)?symbol)?|(?:ticker\s+)?symbol\s+from)\s+" + _TICK, re.I)
_FROM_TO = re.compile(r"symbol\s+from\s+" + _TICK + r"\s+to\s+" + _TICK, re.I)
_FUTURE = re.compile(r"\b(will|expects?|is\s+expected|intends?|plans?\s+to)\b", re.I)
_PAST = re.compile(r"\b(began\s+trading|replaced|changed|commenced\s+trading|has\s+traded|was\s+changed)\b", re.I)
_CLASS_A = re.compile(r"\bClass\s+[A-Z]\s+common\s+stock\b", re.I)
_CLASS = re.compile(r"\bcommon\s+stock\b", re.I)
_SENT = re.compile(r"(?<=[.!?])\s+(?=[A-Z])")


class _Grp:
    """One group of a match, seen as a match whose group 1 is that group (from 'Y' to 'X' gives both symbols)."""

    def __init__(self, m: "re.Match[str]", g: int) -> None:
        self.m, self.g = m, g

    def group(self, i: int = 0) -> str:
        return self.m.group(self.g)

    def start(self, i: int = 0) -> int:
        return self.m.start(self.g)

    def end(self, i: int = 0) -> int:
        return self.m.end(self.g)


def parse_sec(body: bytes) -> Dict[str, Any]:
    """Symbol-change events named in one SEC document (see the module doc): both symbols and a date inside a window
    of one or two sentences."""
    raw = body.decode("utf-8", errors="strict")
    text, src = plain_text(raw)
    bounds = [0] + [m.end() for m in _SENT.finditer(text)] + [len(text)]
    sents = [(bounds[i], bounds[i + 1]) for i in range(len(bounds) - 1) if bounds[i] < bounds[i + 1]]
    events: List[Dict[str, Any]] = []
    seen = set()
    for i in range(len(sents)):
        for width in (1, 2):
            if i + width > len(sents):
                continue
            a, b = sents[i][0], sents[i + width - 1][1]
            win = text[a:b]
            if "symbol" not in win.lower():
                continue
            ft = _FROM_TO.search(win)
            if ft:
                new, olds = _Grp(ft, 2), [_Grp(ft, 1)]
            else:
                new = _NEW.search(win)
                olds = [m for m in _OLD.finditer(win) if not new or m.group(1) != new.group(1)]
            date = next((d for d in _DATE.finditer(win)
                         if re.search(r"\b(on|effective|beginning|starting|as\s+of|since)\s*$", win[max(0, d.start() - 25):d.start()],
                                      re.I)), None)
            if not (new and olds and date):
                continue
            old = olds[0]
            key = (old.group(1), new.group(1), parse_date(date.group(0)))
            if key in seen or key[2] is None:
                continue
            seen.add(key)
            state = "proposed" if _FUTURE.search(win) and not _PAST.search(win) else (
                "confirmed" if _PAST.search(win) else "proposed")
            cls = _CLASS_A.search(win) or _CLASS.search(win)
            extract = {"old_code": _span(src, a + old.start(1), a + old.end(1)),
                       "new_code": _span(src, a + new.start(1), a + new.end(1)),
                       "effective_date": _span(src, a + date.start(), a + date.end()),
                       "window": _span(src, a, b)}
            events.append({"event_index": len(events), "event": "symbol_change", "source_kind": "official",
                           "event_state": state, "revision_action": "original",
                           "security_class": cls.group(0) if cls else None, "old_code": old.group(1),
                           "new_code": new.group(1), "old_cusip": None, "new_cusip": None,
                           "announcement_date": None, "effective_date": key[2], "extract": extract, "status": "official"})
            break
    return {"events": events}


# --------------------------------------------------------------------- fetching (complete answers only)
def fetch(url: str, headers: Dict[str, str], opener: Callable[..., Any] = None, timeout: float = 60) -> Dict[str, Any]:
    """One GET. Accepted only as a complete HTTP 200: no Content-Range, Content-Length (if given) equal to the bytes
    read, not over MAX_BYTES. Returns {http, body, ok, retrieved_at}."""
    opener = opener or ams._default_opener
    req = urllib.request.Request(url, headers=headers)
    http, raw, ok = None, b"", False
    try:
        with opener(req, timeout) as resp:
            http = getattr(resp, "status", None)
            if http is None and callable(getattr(resp, "getcode", None)):
                http = resp.getcode()
            fields = [(k.lower(), str(v).strip()) for k, v in (getattr(resp, "headers", None) or {}).items()]
            lengths = [v for k, v in fields if k == "content-length"]
            partial = any(k == "content-range" for k, _ in fields)
            try:
                raw = resp.read(MAX_BYTES + 1)
            except IncompleteRead as exc:
                raw, partial = exc.partial, True
            ok = (http == 200 and not partial and len(raw) <= MAX_BYTES and (not lengths or lengths == [str(len(raw))]))
    except Exception as exc:  # noqa: BLE001 - only the status code is kept
        http = getattr(exc, "code", None)
    return {"http": http, "body": raw if ok else b"", "ok": ok,
            "retrieved_at": _dt.datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")}


_ECA_ID = re.compile(r"ECA(\d{4})-(\d{1,4})")
_SEC_REF = re.compile(r"(\d{1,10})/(\d{10}-?\d{2}-?\d{6})/([A-Za-z0-9._-]+)")


def sec_headers() -> Dict[str, str]:
    ua = (rh._env("TFB_SEC_USER_AGENT") or "").strip()
    if not re.search(r"\S+@\S+\.\S+", ua):
        raise Stop("TFB_SEC_USER_AGENT must declare a contact (name and e-mail) before the SEC is read")
    return {"User-Agent": ua, "Accept": "text/html,application/json"}


def document_version_id(source: str, document_id: str, body_sha: str) -> str:
    return sha_text(f"{source}|{document_id}|{body_sha}")[:32]


def read_eca(eca_id: str, opener=None, sleep: Callable[[float], None] = time.sleep) -> Dict[str, Any]:
    if not _ECA_ID.fullmatch(eca_id):
        raise Stop("an ECA id this script cannot read")
    url = ECA_URL.format(id=eca_id)
    got = fetch(url, {"User-Agent": "Mozilla/5.0 (research; TFB notice intake)", "Accept": "text/html"}, opener)
    sleep(ECA_PAUSE)
    return build_document("nasdaq_eca", eca_id, url, got, parent=None, cik=None)


def read_sec(ref: str, opener=None, sleep: Callable[[float], None] = time.sleep) -> Dict[str, Any]:
    m = _SEC_REF.fullmatch(ref)
    if not m:
        raise Stop("an SEC document reference this script cannot read (CIK/ACCESSION/FILE)")
    cik, acc, file = m.group(1).lstrip("0") or "0", m.group(2).replace("-", ""), m.group(3)
    accession = f"{acc[:10]}-{acc[10:12]}-{acc[12:]}"
    url = SEC_DOC_URL.format(cik=cik, acc=acc, file=file)
    got = fetch(url, sec_headers(), opener)
    sleep(SEC_PAUSE)
    return build_document("sec_filing", f"{accession}:{file}", url, got, parent=accession, cik=cik)


def build_document(source: str, document_id: str, url: str, got: Dict[str, Any], parent: Optional[str],
                   cik: Optional[str]) -> Dict[str, Any]:
    """One document revision and its events, or a failure (kept in the report, never stored)."""
    if not got["ok"]:
        return {"ok": False, "source": source, "document_id": document_id, "http": got["http"]}
    body = got["body"]
    try:
        parsed = parse_eca(body) if source == "nasdaq_eca" else parse_sec(body)
    except UnicodeDecodeError:
        return {"ok": False, "source": source, "document_id": document_id, "http": got["http"], "reason": "not UTF-8"}
    if source == "nasdaq_eca" and parsed.get("document_id") != document_id:
        return {"ok": False, "source": source, "document_id": document_id, "http": got["http"],
                "reason": "the page is not the alert asked for"}
    bsha = sha_bytes(body)
    dvid = document_version_id(source, document_id, bsha)
    doc = {"document_version_id": dvid, "source": source, "document_id": document_id, "parent_document_id": parent,
           "document_url": url, "issuer_cik": cik, "issuer_name": parsed.get("issuer_name"),
           "published_at": parsed.get("published_at"), "revision_marker": parsed.get("revision_marker"),
           "revision_at": parsed.get("revision_at"), "retrieved_at": got["retrieved_at"], "http": int(got["http"]),
           "body_sha256": bsha, "body_bytes": len(body), "body_b64": base64.b64encode(body).decode("ascii"),
           "parser_version": PARSER_VERSION}
    events = []
    for e in parsed["events"]:
        ev = {k: e[k] for k in ("event_index", "event", "source_kind", "event_state", "revision_action", "security_class",
                                "old_code", "new_code", "old_cusip", "new_cusip", "announcement_date", "effective_date",
                                "status")}
        ev.update(event_id=sha_text(f"{dvid}|{e['event_index']}")[:32], document_version_id=dvid, body_sha256=bsha,
                  supersedes_id=None, extract=json.dumps(e["extract"], sort_keys=True, separators=(",", ":")))
        events.append(ev)
    return {"ok": True, "document": doc, "events": events}


def efts_search(query: str, forms: str, start: str, end: str, opener=None) -> Dict[str, Any]:
    """EDGAR full-text search for DISCOVERY only: the hits (accession:file, form, date, CIKs). An empty, failed or
    truncated answer proves nothing."""
    args = {"q": query}
    if forms:
        args["forms"] = forms
    if start and end:
        args.update(dateRange="custom", startdt=start, enddt=end)
    got = fetch(f"{EFTS_URL}?{urllib.parse.urlencode(args)}", sec_headers(), opener)
    if not got["ok"]:
        return {"ok": False, "http": got["http"], "hits": [], "total": None}
    try:
        data = json.loads(got["body"].decode("utf-8"))
        hits = data["hits"]["hits"]
        total = data["hits"].get("total", {}).get("value")
    except (ValueError, KeyError, TypeError, AttributeError):
        return {"ok": False, "http": got["http"], "hits": [], "total": None}
    out = []
    for h in hits:
        src = h.get("_source") or {}
        acc, _, file = str(h.get("_id", "")).partition(":")
        ciks = [str(c).lstrip("0") for c in (src.get("ciks") or [])]
        out.append({"accession": acc, "file": file, "form": src.get("form"), "file_date": src.get("file_date"),
                    "ciks": ciks})
    return {"ok": True, "http": got["http"], "hits": out, "total": total, "complete": total is not None and total == len(out)}


# --------------------------------------------------------------------- the run
def make_report(results: Sequence[Dict[str, Any]], searches: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    docs = [r for r in results if r.get("ok")]
    events = [e for r in docs for e in r["events"]]
    by = lambda k: {v: sum(1 for e in events if e[k] == v) for v in sorted({e[k] for e in events})}  # noqa: E731
    return {"asked": len(results), "documents": len(docs), "failed": len(results) - len(docs),
            "by_source": {s: sum(1 for r in docs if r["document"]["source"] == s) for s in ("nasdaq_eca", "sec_filing")},
            "events": len(events), "event_state": by("event_state"), "revision_action": by("revision_action"),
            "searches": [{"ok": s["ok"], "hits": len(s["hits"]), "total": s["total"], "complete": s.get("complete", False)}
                         for s in searches]}


def _norm(v: Any) -> str:
    if v is None:
        return ""
    if isinstance(v, bool):
        return "true" if v else "false"
    return str(v)


def rows_digest(rows: Sequence[Dict[str, Any]], fields: Sequence[str]) -> str:
    return sha_text("\n".join(sorted(json.dumps([_norm(r.get(k)) for k in fields], separators=(",", ":")) for r in rows)))


def _ref(project: str, dataset: str, table: str) -> str:
    return f"`{project}.{dataset}.{table}`"


def sql_known(project: str, dataset: str, ids: Sequence[str]) -> str:
    lst = ", ".join(f"'{i}'" for i in ids if re.fullmatch(r"[0-9a-f]{32}", i))
    return (f"SELECT DISTINCT d.document_version_id FROM {_ref(project, dataset, TABLE_DOCS)} AS d "
            f"WHERE d.document_version_id IN ({lst or chr(39) * 2})")


def sql_readback(project: str, dataset: str, table: str, run: str, fields: Sequence[str]) -> str:
    if not re.fullmatch(r"rn-\d{8}T\d{6}Z-[0-9a-f]{8}", run):
        raise Stop("the run id is not one this script makes")

    def col(k: str) -> str:
        if k in ("published_at", "revision_at", "announcement_date", "effective_date"):
            return f"CAST(x.{k} AS STRING) AS {k}"
        if k == "decided_at":
            return f"FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', x.{k}, 'UTC') AS {k}"
        return f"x.{k}"
    return (f"SELECT x.notice_run, {', '.join(col(k) for k in fields)} FROM {_ref(project, dataset, table)} AS x "
            f"WHERE x.notice_run = '{run}'")


RUN_FIELDS = tuple(f["name"] for f in SCHEMA_RUNS if f["name"] != "notice_run")


def write(session: Any, project: str, dataset: str, location: str, results: Sequence[Dict[str, Any]],
          report: Dict[str, Any], asked: Dict[str, Any], cfg_sha: str, decided: _dt.datetime) -> str:
    run = "rn-" + decided.strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    stamp = decided.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    run_id = rh._env("GITHUB_RUN_ID")
    rq = lambda sql: cs.query_all(session, project, location, sql, label=QUERY_LABEL)  # noqa: E731
    for table, spec in SPECS.items():
        asd.ensure_table(session, project, dataset, table, spec=spec)
    docs = [r for r in results if r.get("ok")]
    known = {str(r["document_version_id"]) for r in rq(sql_known(project, dataset, [d["document"]["document_version_id"]
                                                                                   for d in docs]))}
    drows, erows = [], []
    for d in docs:
        if d["document"]["document_version_id"] in known:
            continue                                       # this revision is already stored: bytes once (ruling B)
        known.add(d["document"]["document_version_id"])
        drows.append(dict(d["document"], notice_run=run))
        erows += [dict(e, notice_run=run) for e in d["events"]]
    if drows:
        asd.load(session, project, dataset, location, TABLE_DOCS, None, drows, run_id, schema=SCHEMA_DOCS,
                 disposition="WRITE_APPEND")
    if erows:
        asd.load(session, project, dataset, location, TABLE_EVENTS, None, erows, run_id, schema=SCHEMA_EVENTS,
                 disposition="WRITE_APPEND")
    checked = {}
    for table, fields, mine in ((TABLE_DOCS, DOC_FIELDS, drows), (TABLE_EVENTS, EVENT_FIELDS, erows)):
        back = rq(sql_readback(project, dataset, table, run, fields))
        if len(back) != len(mine) or rows_digest(back, fields) != rows_digest(mine, fields):
            raise Stop(f"the rows written to {table} are not the rows read: no run row is written")
        checked[table] = (len(back), rows_digest(back, fields))
    text = json.dumps(report, sort_keys=True, separators=(",", ":"))
    row = {"notice_run": run, "decided_at": stamp, "asked": json.dumps(asked, sort_keys=True), "report": text,
           "report_sha256": sha_text(text), "documents_rows": checked[TABLE_DOCS][0],
           "documents_sha256": checked[TABLE_DOCS][1], "events_rows": checked[TABLE_EVENTS][0],
           "events_sha256": checked[TABLE_EVENTS][1], "config_sha256": cfg_sha, "script_version": __version__,
           "code_commit": rh._env("GITHUB_SHA") or None, "run_id": run_id or None}
    asd.load(session, project, dataset, location, TABLE_RUNS, None, [row], run_id, schema=SCHEMA_RUNS,
             disposition="WRITE_APPEND")
    back = rq(sql_readback(project, dataset, TABLE_RUNS, run, RUN_FIELDS))
    if len(back) != 1 or any(_norm(back[0].get(k)) != _norm(row.get(k)) for k in RUN_FIELDS) \
            or sha_text(str(back[0].get("report"))) != str(back[0].get("report_sha256")):
        raise Stop("the run row read back is not the one written: the publication is not valid")
    _out(f"recorded run {run}: {len(drows)} documents ({len(docs) - len(drows)} already stored), {len(erows)} events")
    return run


def main(argv: Optional[Sequence[str]] = None, session: Any = None, opener=None,
         sleep: Callable[[float], None] = time.sleep,
         now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(UTC)) -> int:
    ap = argparse.ArgumentParser(description="Official-notice intake: Nasdaq alerts and SEC documents. Links nothing.")
    ap.add_argument("--eca", default="", help="comma-separated alert ids, e.g. ECA2022-125")
    ap.add_argument("--sec", default="", help="comma-separated CIK/ACCESSION/FILE")
    ap.add_argument("--efts", default="", help="an EDGAR full-text search (discovery only)")
    ap.add_argument("--forms", default="", help="forms for --efts, e.g. 8-K,10-K")
    ap.add_argument("--start", default="", help="--efts from (YYYY-MM-DD)")
    ap.add_argument("--end", default="", help="--efts to (YYYY-MM-DD)")
    ap.add_argument("--write", action="store_true", help="append the documents, events and the run row")
    ap.add_argument("--out", default="research_notices.json", help="where the report is written")
    args = ap.parse_args(argv)
    if not enabled():
        _out("TFB_RESEARCH_NOTICES is off: nothing was read")
        return 0
    project = rh._env("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36")
    dataset = rh._env("TFB_BQ_DATASET", "tfb_archive")
    location = rh._env("TFB_BQ_LOCATION", "US")
    try:
        cfg_sha = check_config()
        eca = [x.strip() for x in args.eca.split(",") if x.strip()]
        sec = [x.strip() for x in args.sec.split(",") if x.strip()]
        asked = {"eca": eca, "sec": sec, "efts": args.efts or None, "forms": args.forms or None,
                 "start": args.start or None, "end": args.end or None}
        if not (eca or sec or args.efts):
            raise Stop("nothing was asked: give --eca, --sec or --efts")
        results = [read_eca(x, opener, sleep) for x in eca] + [read_sec(x, opener, sleep) for x in sec]
        searches = [efts_search(args.efts, args.forms, args.start, args.end, opener)] if args.efts else []
        report = make_report(results, searches)
        report.update({"script_version": __version__, "parser_version": PARSER_VERSION, "config_sha256": cfg_sha})
        Path(args.out).write_text(json.dumps(dict(report, recorded=False), sort_keys=True) + "\n", encoding="utf-8")
        _out(f"{report['documents']} of {report['asked']} documents read; {report['events']} symbol-change events; "
             f"states {report['event_state']}; searches {report['searches']}")
        if args.write:
            run = write(session if session is not None else ams.make_session(), project, dataset, location, results,
                        report, asked, cfg_sha, now_fn().astimezone(UTC))
            Path(args.out).write_text(json.dumps(dict(report, recorded=True, notice_run=run), sort_keys=True) + "\n",
                                      encoding="utf-8")
        else:
            _out("not recorded (no --write)")
        return 0
    except Exception as exc:  # noqa: BLE001 - a public log never carries document text
        _out("stopped: " + (f"Stop: {exc}"[:300] if isinstance(exc, Stop) else type(exc).__name__))
        _out("at " + rh.where(exc))
        return 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
