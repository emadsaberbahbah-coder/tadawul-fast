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
                                     second (SEC's published limit is 10). A document is accepted only when its FILING
                                     is verified: the document is listed in the accession's index.json, and the
                                     index names that accession's own directory, and the accession's EDGAR header
                                     (<accession>.hdr.sgml) gives that accession, the asked
                                     CIK, the form, the filing date and the acceptance time. An empty answer or a refusal
                                     page is never a filing. Anything unverified is reported as failed and not stored.
  --efts "query" --forms --start --end   EDGAR full-text search (2001 onward) for DISCOVERY: the counts go to the
                                     report; the hits themselves (accession, file, form, filing date, CIKs) are kept
                                     PRIVATELY - in the run row (column discovered) with --write, and always in a local
                                     file beside --out (<out>.discovered.json, never uploaded). A search is complete only
                                     when EDGAR's total is exact (relation eq) and equals the hits returned; an empty,
                                     failed or truncated search never proves that no notice exists.
A document is accepted only as a complete HTTP 200 (no Content-Range, Content-Length equal to the bytes read).

A REVISION is a document's canonical content (CANON below), not its served bytes: SEC's CDN injects a per-request
script into every HTML answer (two retrievals of the same exhibit on 18 Dec 2026: 5,139 and 4,776 bytes, the same
visible text), so the revision id is SHA-256(source|document_id|content_sha256). content_sha256 is the SHA-256 of the
canonical content: the visible text of an SEC document; for a Nasdaq alert its visible text from its dated line to its
end WITH every table boundary marked (the boundaries decide which fields form one issue). The bytes of the first
retrieval are kept; a later retrieval of the same content is the same revision and is reused only when its event
FACTS (everything but offsets and byte hashes) are the stored ones - in one run as across runs.

WHAT IT READS OUT (pure; parser_version below)
  ECA alert   the alert number, its publication date (the dated line before the title - an UPDATED alert keeps its
              original date; an update's own date, when the marker gives one, is revision_at), the marker (UPDATED,
              CORRECTED, CANCELLED, WITHDRAWN, RESCINDED, REVISED, AMENDED) and its detail blocks. A block is one issue:
              it starts at a company/issue label (Company Name/Issue, Current Company Name & Issue Type, Company Name,
              Parent Company/Issue, Issuer) or at a table boundary, so two issues never pool their fields. A block is
              a symbol change when it gives exactly one old symbol (Current Symbol, or Symbol beside a New Symbol),
              one new symbol and one effective date (Marketplace Effective Date [for Change], or Effective Date); its
              CUSIPs are read apart (Current CUSIP / New CUSIP; a single CUSIP is the same before and after). The
              sentence before the block that says "On <date>, ... announced" and names both symbols gives the
              announcement date. States: cancelled when the marker withdraws it; a sentence of the alert's prose that
              withdraws a symbol change or makes it conditional (proposed, subject to, pending, contingent) decides
              the change(s) whose symbols it names - one naming none decides it only when the alert has a single
              change, and with several no change of the alert is read; otherwise confirmed (the exchange executes it).
              A sentence without those words that refers back (This action, It ...) to a sentence about a symbol
              change carries that sentence's symbols. A symbol or CUSIP field must be exactly one value (a list or
              an unknown suffix gives no event), and the effective date must be the whole of its cell - the enclosing
              <td>/<th> with any line breaks, paragraphs or divisions inside it, else the enclosing paragraph (a
              condition, an alternative, a withdrawal or a correction there gives no event). A sentence saying the
              change will not take place cancels it; one saying it is postponed, delayed, deferred, has not (yet)
              taken place, or was not (yet) effective or implemented withholds it (no reading). Every such sentence is resolved against every symbol the
              alert's blocks give - a block already set aside included - so it never falls onto another issue, and
              all are weighed together (cancelled over withheld over proposed), whatever their order.
              revision_action (original, correction, cancellation) comes from the marker alone.
  SEC filing  ONE change statement: a sentence that names the new symbol (from 'Y' to 'X', or under the (new) ticker
              symbol 'X') and the old one in the same sentence, or in the next sentence when that sentence refers back
              (It, This, Such ...). Both symbols, the class, the instrument, the tense and the date must belong to
              that statement: a second class or instrument (stock and warrants), a negation, a retained symbol, a
              cancellation or identical symbols give no event. EVERY date in it must be placed: the change's own date
              (after "effective", else after on / beginning / starting / as of / since), an announcement date (an
              announcing verb or a release between it and the symbol - kept as announcement_date), another action's
              date (a split, a merger, a name change ... next to it or between it and the symbol), or a dateline; an
              alternative date ("or", "through"), a date that cannot be placed, two different dates of its own
              (after "effective" and after "on" counted together), a third symbol (a second switch), or only
              relative timing ("the following week") give no event. Future tense (will, expects, intends, proposes) -> proposed; past tense (began trading,
              replaced, changed) -> confirmed; both or neither -> no event. Abstaining is always allowed.
  offsets     every field keeps [start, end) character offsets into the document as decoded (UTF-8); span_text()
              reads a span back (entities decoded, spaces collapsed) so the reading can be checked against the bytes.

WHAT IT WRITES (only with --write; append only; BigQuery only; separate intake tables - ruling B)
  research_notice_documents  one row per document revision: source, ids, parent (an exhibit's filing), URL, issuer,
                             form and document type (SEC), published_at / accepted_at / revision marker / revision_at
                             / retrieved_at kept apart, the bytes once (Base64), their SHA-256, the content SHA-256.
  research_notice_events     one row per event read from a revision, bound to it by its body SHA-256.
  research_notice_runs       one row per run, WRITTEN LAST, only after the rows above were read back and found
                             complete and unchanged (retrieved_at to the microsecond included); then read back itself.
                             It names the stored revisions it REUSED and the search hits it DISCOVERED.
  A revision already stored is reused only when it is proven: stored once, its run row present and matching every row
  of that run, its bytes intact, read by this parser, its content the content just retrieved, and its events exactly
  the events its own bytes give. Anything less - an earlier run interrupted before its run row, a lost or altered row,
  a duplicate - stops the run before anything is written: such a revision needs a reviewed recovery.
Always: the report (counts only, no symbol, no accession) as JSON at --out.

SWITCH: repository Variable TFB_RESEARCH_NOTICES=off reads nothing (default on).

v1.0.0 (2026-12-18)  new, built to the frozen conventions (research_notices_v1.json 1.0.0, SHA-256 pinned) and
                     ChatGPT's SEC discovery ruling of 18 Dec 2026; revised before merge on ChatGPT's review of
                     b6ff8f75 (R1 publication integrity, R2 SEC statements, R3 alert issues and actions, R4 SEC
                     provenance and private discovery), its recheck of 11967889 (canonical alert content with table
                     boundaries, facts compared before reuse, every SEC date placed, alert states bound to the
                     changes they name, exact field values, the index's own directory, a wrapper behind blank lines),
                     its recheck of 3bebb192 (own dates across qualifiers, a second switch, relative timing, the
                     informing date; back-referring state sentences; the whole effective-date cell; EDGAR field widths
                     and one FILENAME), its recheck of 475724fa (the whole enclosing cell; non-occurrence and
                     postponement), its recheck of fb6c3d66 (statements weighed together against every symbol of the
                     alert; "has not taken place" withholds) and the review threads of PR #1300.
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
from zoneinfo import ZoneInfo

import archive_market_series as ams  # same folder: the BigQuery session and the default opener
import archive_symbol_deep as asd    # same folder: table and load helpers
import capture_safety as cs          # same folder: a query read in full
import research_history as rh        # same folder: env and field helpers

__version__ = "1.0.0"
PARSER_VERSION = "notices-parser-1.0.0"
CANON = "canon-1"    # the canonical content a revision is keyed on (see eca_content_sha, parse_sec)

QUERY_LABEL = "research-notices"
UTC = _dt.timezone.utc
CONFIG_PATH = Path(__file__).resolve().parents[1] / "config" / "research_notices_v1.json"
CONFIG_SHA256 = "f2d447df27b583bd5539409f27dcc06903c427c640abf23faa67e472614155ba"   # 1.0.0, frozen, literal

ECA_URL = "https://www.nasdaqtrader.com/TraderNews.aspx?id={id}"
SEC_DOC_URL = "https://www.sec.gov/Archives/edgar/data/{cik}/{acc}/{file}"
SEC_INDEX_URL = "https://www.sec.gov/Archives/edgar/data/{cik}/{acc}/index.json"
SEC_HEADER_URL = "https://www.sec.gov/Archives/edgar/data/{cik}/{acc}/{accession}.hdr.sgml"
EDGAR_TZ = ZoneInfo("America/New_York")   # EDGAR acceptance times are Eastern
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
    _f("document_version_id", _S, "REQUIRED", "SHA-256 of source|document_id|content_sha256, first 32 hex"),
    _f("source", _S, "REQUIRED", "nasdaq_eca or sec_filing"),
    _f("document_id", _S, "REQUIRED", "ECA number, or accession:file (an exhibit is its own document)"),
    _f("parent_document_id", _S, "NULLABLE", "for an SEC document: its filing (the accession)"),
    _f("document_url", _S, "REQUIRED", "the address read"),
    _f("issuer_cik", _S, "NULLABLE", "SEC: the issuer's CIK, as the filing's header confirms it"),
    _f("issuer_name", _S, "NULLABLE", "SEC: the conformed name the header gives that CIK"),
    _f("form", _S, "NULLABLE", "SEC: the filing's form, from its EDGAR header"),
    _f("document_type", _S, "NULLABLE", "SEC: the document's own type (e.g. EX-99.1) when the served file carries it"),
    _f("published_at", "DATE", "NULLABLE", "the document's own publication date (SEC: the filing date; an updated alert keeps its first date)"),
    _f("accepted_at", "TIMESTAMP", "NULLABLE", "SEC: EDGAR's acceptance time (UTC)"),
    _f("revision_marker", _S, "NULLABLE", "the document's own update marker, e.g. 'UPDATED: Merger Closed'"),
    _f("revision_at", "DATE", "NULLABLE", "the update's own date, when the marker gives one"),
    _f("retrieved_at", "TIMESTAMP", "REQUIRED", "when the bytes kept arrived (UTC)"),
    _f("http", _I, "REQUIRED", "the HTTP status (200: only complete answers are kept)"),
    _f("content_sha256", _S, "REQUIRED", "SHA-256 of the canonical content (CANON): the revision (served bytes vary per request)"),
    _f("body_sha256", _S, "REQUIRED", "SHA-256 of the bytes kept"),
    _f("body_bytes", _I, "REQUIRED", "how many bytes"),
    _f("body_b64", _S, "REQUIRED", "the bytes as received (the first retrieval of this revision), Base64"),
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
    _f("reused", _S, "REQUIRED", "JSON: the stored revisions this run retrieved again and proved (document_version_id)"),
    _f("discovered", _S, "REQUIRED", "JSON: each search's hits (accession, file, form, filing date, CIKs) - private"),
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
DOC_FIELDS = tuple(f["name"] for f in SCHEMA_DOCS if f["name"] != "notice_run")      # retrieved_at included (R1)
EVENT_FIELDS = tuple(f["name"] for f in SCHEMA_EVENTS if f["name"] != "notice_run")
RUN_FIELDS = tuple(f["name"] for f in SCHEMA_RUNS if f["name"] != "notice_run")
# the fields a reused revision must give exactly as it was first stored (the bytes kept, their size and SHA-256 and the
# time they arrived belong to the first retrieval; the content, the metadata and the reading must be the same)
SAME_FIELDS = tuple(k for k in DOC_FIELDS if k not in ("retrieved_at", "http", "body_sha256", "body_bytes", "body_b64"))
# an event's FACTS: everything but where it sits in the bytes (offsets) and which bytes (their SHA-256) - two retrievals
# of one revision must give the same facts
FACT_FIELDS = tuple(k for k in EVENT_FIELDS if k not in ("extract", "body_sha256"))
TIMESTAMPS = ("decided_at", "retrieved_at", "accepted_at")
DATES = ("published_at", "revision_at", "announcement_date", "effective_date")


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


_SENT_END = re.compile(r"[.!?][\"'\u2019\u201d]?(?=\s+[\"'\u2018\u201c(]?[A-Z])")
_ABBR = re.compile(r"(?:\b(?:Inc|Corp|Co|Ltd|Jr|Sr|No|Nos|St|Mr|Ms|Mrs|Dr|Bros|Hldgs|Intl|vs|etc)|\b[A-Z](?:\.[A-Z])+)$")


def sentences(text: str, a: int = 0, b: Optional[int] = None) -> List[Tuple[int, int]]:
    """[start, end) of each sentence of text[a:b]: a sentence ends at . ! or ? before a capital, never after an
    abbreviation such as Inc. or U.S."""
    b = len(text) if b is None else b
    out, cur = [], a
    for m in _SENT_END.finditer(text, a, b):
        if _ABBR.search(text[max(cur, m.start() - 12):m.start()]):
            continue
        out.append((cur, m.end()))
        cur = m.end()
    out.append((cur, b))
    res = []
    for x, y in out:
        while x < y and text[x].isspace():
            x += 1
        if x < y:
            res.append((x, y))
    return res


def _span(src: Sequence[int], start: int, end: int, raw: str = "") -> List[int]:
    """[start, end) in the text -> [start, end) in the raw document. A field whose last character came from an entity
    ends where that entity ends."""
    if start >= end or start < 0 or end > len(src):
        return [-1, -1]
    last = src[end - 1]
    if raw and raw[last] == "&":
        m = _ENTITY.match(raw, last)
        if m:
            return [src[start], m.end()]
    return [src[start], last + 1]


def span_text(body: bytes, span: Sequence[int]) -> str:
    """What a stored span says: the raw characters it covers, read as text (entities decoded, spaces collapsed)."""
    raw = body.decode("utf-8", errors="strict")
    if len(span) != 2 or not 0 <= span[0] < span[1] <= len(raw):
        return ""
    return plain_text(raw[span[0]:span[1]])[0].strip()


# --------------------------------------------------------------------- the Nasdaq alert (pure)
_ECA_TITLE = re.compile(r"Equity Corporate Actions Alert\s*#\s*(\d{4})\s*-\s*(\d+)")
_NAME_LABELS = ("Company Name/Issue", "Parent Company/Issue", "Current Company Name & Issue Type",
                "New Company Name & Issue Type", "Current Company Name", "New Company Name", "Company Name", "Issuer")
_BLOCK_START = ("Company Name/Issue", "Parent Company/Issue", "Current Company Name & Issue Type", "Current Company Name",
                "Company Name", "Issuer")
_SYMBOL_LABELS = ("Current Symbol", "New Symbol", "Symbol")
_CUSIP_LABELS = ("Current CUSIP", "New CUSIP", "CUSIP#", "CUSIP")
_EFFECTIVE_LABELS = ("Marketplace Effective Date for Change", "Marketplace Effective Date", "Effective Date")
_DATE_LABELS = _EFFECTIVE_LABELS + ("Marketplace Effective Date for Suspension", "Expected First Trade Date",
                                    "Last Trading Date", "Record Date", "Payment Date", "EX Date",
                                    "Due Bill Redeemable Date")
_OTHER_LABELS = ("Merger Consideration",)
_LABELS = _NAME_LABELS + _SYMBOL_LABELS + _CUSIP_LABELS + _DATE_LABELS + _OTHER_LABELS
_LABEL = re.compile(r"(?<![A-Za-z/&])(" + "|".join(re.escape(x) for x in sorted(_LABELS, key=len, reverse=True))
                    + r")\s*:\s*")
_TABLE_EDGE = re.compile(r"</?table\b[^>]*>", re.I)
_SYM = re.compile(r"[A-Z]{1,6}(?:\.[A-Z]{1,2})?")
_CUSIP = re.compile(r"[0-9A-Z]{8}[0-9]")
_MARKER = re.compile(r"\(\s*((?:UPDATED|CORRECTED|CORRECTION|CANCELL?ED|RESCINDED|WITHDRAWN|REVISED|AMENDED)\b[^)]*)\)",
                     re.I)
_CANCEL_WORDS = re.compile(r"\b(CANCELL?ED|CANCELLATION|RESCINDED|WITHDRAWN|WITHDRAWAL|ABANDONED|TERMINATED)\b|"
                           r"\b(?:will|shall)\s+not\s+(?:take\s+place|occur|proceed|be\s+effective|"
                           r"become\s+effective|be\s+implemented|happen)\b", re.I)
# postponed, or not (yet) happened: the stated date does not hold - the change is WITHHELD (no reading), not cancelled
_DEFERRED = re.compile(r"\b(postpone\w*|delay\w*|defer\w*|on\s+hold|until\s+further\s+notice|indefinitely|"
                       r"rescheduled|suspended)\b|"
                       r"\b(?:has|have|had|did|does|do|is|was|were)\s+not\s+(?:yet\s+)?(?:take\s+place|taken\s+place|"
                       r"occur(?:red)?|proceed(?:ed)?|be(?:en)?\s+effective|become\s+effective|be(?:en)?\s+implemented|"
                       r"happen(?:ed)?|be(?:en)?\s+completed|complete[d]?)\b|"
                       r"\b(?:is|are|was|were)\s+not\s+(?:yet\s+)?(?:effective|implemented)\b", re.I)
_CORRECT_WORDS = re.compile(r"\b(CORRECT(?:ED|ION)|REVISED|AMENDED)\b", re.I)
_CONDITIONAL = re.compile(r"\b(proposed|subject\s+to|pending|contingent|if\s+approved|upon\s+(?:shareholder\s+|"
                          r"stockholder\s+)?approval|has\s+not\s+(?:yet\s+)?been\s+approved)\b", re.I)
_ANNOUNCED = re.compile(r"\bOn\s+(" + r"(?:January|February|March|April|May|June|July|August|September|October|"
                        r"November|December)\s+\d{1,2}(?:st|nd|rd|th)?,?\s+\d{4}" + r")\s*,?\s+.{0,300}?\bannounced\b")


def field_value(label: str, text: str, start: int, end: int) -> Optional[Tuple[str, int, int]]:
    """The value a label gives, read at the label's end and no further than the next label: a symbol is its first
    token, a CUSIP its nine characters, a date the first date written there, a name everything up to the next label
    (none past 200 characters: that is prose, not a name). Returns (value, start, end) in the text, or None."""
    seg = text[start:end]
    lead = len(seg) - len(seg.lstrip())
    if label in _SYMBOL_LABELS:                      # the whole value or nothing: never a shorter symbol
        m = re.fullmatch(r"\s*([A-Z]{1,6}(?:\.[A-Z]{1,2})?)\s*", seg)
    elif label in _CUSIP_LABELS:
        m = re.fullmatch(r"\s*([0-9A-Z]{8}[0-9])\s*", seg)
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


def _one(d: Dict[str, List[Tuple[str, int, int]]], *labels: str) -> Tuple[Optional[Tuple[str, int, int]], bool]:
    """The single value one of these labels gives in a block, and whether the block is unambiguous about it (no label
    repeated, never two of the alternatives)."""
    got = [v for lab in labels for v in d.get(lab, [])]
    return (got[0] if len(got) == 1 else None), len(got) <= 1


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
    dated = list(_DATE.finditer(head))
    published = parse_date(dated[-1].group(0)) if dated else None
    title_line = text[t.start():min(stop, t.start() + 400)]
    rev = _MARKER.search(title_line)
    marker = rev.group(1).strip() if rev else None
    action = "original"
    if marker and _CANCEL_WORDS.search(marker):
        action = "cancellation"
    elif marker and _CORRECT_WORDS.search(marker):
        action = "correction"
    revision_at = parse_date(marker) if marker else None
    edges = [m.start() for m in _TABLE_EDGE.finditer(raw)]

    def edge_between(a: int, b: int) -> bool:
        return any(a < e < b for e in edges)

    labels = [(m.group(1), m.start(), m.end()) for m in _LABEL.finditer(text, t.end(), stop)]
    blocks: List[Dict[str, Any]] = []
    prev_raw = None
    for i, (lab, ls, le) in enumerate(labels):
        vend = labels[i + 1][1] if i + 1 < len(labels) else stop
        got = field_value(lab, text, le, vend)
        here = src[ls]
        if not blocks or lab in _BLOCK_START or (prev_raw is not None and edge_between(prev_raw, here)):
            blocks.append({"start": ls, "fields": {}, "end": ls})
        prev_raw = here
        b = blocks[-1]
        if got is not None:
            b["fields"].setdefault(lab, []).append(got)
            b["end"] = got[2]
        else:
            b["fields"].setdefault(lab, [])
    covered: List[Tuple[int, int]] = []                       # label and value spans: what is not prose
    for i, (lab, ls, le) in enumerate(labels):
        vend = labels[i + 1][1] if i + 1 < len(labels) else stop
        got = field_value(lab, text, le, vend)
        covered.append((ls, got[2] if got and lab not in _NAME_LABELS else (vend if lab in _NAME_LABELS else le)))
    prose_spans, cur = [], t.end()
    for a, b in covered:
        if a > cur:
            prose_spans.append((cur, a))
        cur = max(cur, b)
    if cur < stop:
        prose_spans.append((cur, stop))
    stated: List[Tuple[str, set]] = []                         # (sentence, the symbols it refers to)
    for a, b in prose_spans:
        prev = None
        for x, y in sentences(text, a, b):
            sent = text[x:y]
            about = re.search(r"\b(symbol|change)\b", sent, re.I)
            if _CANCEL_WORDS.search(sent) or _CONDITIONAL.search(sent) or _DEFERRED.search(sent):
                if about:
                    stated.append((sent, _tokens(sent)))
                elif prev is not None and _BACK_REF.match(sent) and re.search(r"\b(symbol|change)\b", prev, re.I):
                    stated.append((sent, _tokens(sent) | _tokens(prev)))   # "This action has been withdrawn."
            prev = sent
    events = []
    prose_from = t.end()
    for bi, blk in enumerate(blocks):
        prose_at = prose_from
        prose_from = max(blk["end"], blk["start"])
        d = blk["fields"]
        new, ok_new = _one(d, "New Symbol")
        cur_sym, ok_cur = _one(d, "Current Symbol")
        bare, ok_bare = _one(d, "Symbol")
        old = cur_sym or (bare if new else None)
        eff, ok_eff = _one(d, *_EFFECTIVE_LABELS)
        if not (ok_new and ok_cur and ok_bare and ok_eff) or (cur_sym and bare):
            continue                                           # a label given twice: the block is ambiguous
        if any(lab in _SYMBOL_LABELS + _CUSIP_LABELS and not vals for lab, vals in d.items()):
            continue                                           # a symbol or CUSIP label whose value is not one
        if not (old and new and eff):
            continue
        if not _SYM.fullmatch(old[0]) or not _SYM.fullmatch(new[0]) or old[0] == new[0]:
            continue
        eff_date = parse_date(eff[0])
        nxt = next((ls for _, ls, _le in labels if ls >= eff[2]), stop)
        if not eff_date or _cell_text(raw, src[eff[1]], src[nxt] if nxt < len(src) else len(raw)) != eff[0]:
            continue                                           # the date's cell says more (a condition, another date)
        c_old, ok1 = _one(d, "Current CUSIP")
        c_new, ok2 = _one(d, "New CUSIP")
        c_one, ok3 = _one(d, "CUSIP#", "CUSIP")
        if not (ok1 and ok2 and ok3) or (c_one and (c_old or c_new)):
            continue                                           # CUSIPs that do not say which is which
        if c_one:
            c_old = c_new = c_one
        issue, ok_issue = _one(d, "Company Name/Issue", "Current Company Name & Issue Type", "Current Company Name",
                               "Company Name", "Issuer")
        if not ok_issue:
            continue
        extract = {"old_code": _span(src, old[1], old[2], raw), "new_code": _span(src, new[1], new[2], raw),
                   "effective_date": _span(src, eff[1], eff[2], raw)}
        if c_old:
            extract["old_cusip"] = _span(src, c_old[1], c_old[2], raw)
        if c_new:
            extract["new_cusip"] = _span(src, c_new[1], c_new[2], raw)
        if c_one:
            extract["cusip"] = _span(src, c_one[1], c_one[2], raw)
        if issue:
            extract["security_class"] = _span(src, issue[1], issue[2], raw)
        announced = None
        for x, y in sentences(text, prose_at, blk["start"]):
            sent = text[x:y]
            m = _ANNOUNCED.search(sent)
            if m and {old[0], new[0]} <= _tokens(sent):
                announced = parse_date(m.group(1))
                extract["announcement_date"] = _span(src, x + m.start(1), x + m.end(1), raw)
        events.append({"event_index": len(events), "block": bi, "event": "symbol_change", "source_kind": "official",
                       "event_state": "cancelled" if action == "cancellation" else "confirmed",
                       "revision_action": action, "security_class": issue[0] if issue else None, "old_code": old[0],
                       "new_code": new[0], "old_cusip": c_old[0] if c_old else None,
                       "new_cusip": c_new[0] if c_new else None, "announcement_date": announced,
                       "effective_date": eff_date, "extract": extract, "status": "official"})
    # a sentence of the alert's prose that withdraws a symbol change, postpones it or makes it conditional decides
    # the change(s) whose symbols it names - resolved against EVERY symbol the alert's blocks give (a change already
    # set aside included), so a sentence about one issue never falls onto another; a sentence naming no symbol decides
    # only an alert with a single change block, and with several no change of the alert is read. All the sentences
    # are weighed together: cancelled over withheld (postponed, not yet happened: no reading) over proposed.
    known = {v[0] for blk in blocks for lab in _SYMBOL_LABELS for v in blk["fields"].get(lab, [])}
    change_blocks = sum(1 for blk in blocks if "New Symbol" in blk["fields"])
    rank = {"proposed": 1, "withheld": 2, "cancelled": 3}
    decided: Dict[int, str] = {}
    for sent, toks in stated:
        named = toks & known
        if named:
            hit = [i for i, e in enumerate(events) if {e["old_code"], e["new_code"]} & named]
        elif change_blocks > 1:
            events, decided = [], {}
            break
        else:
            hit = list(range(len(events)))
        kind = ("cancelled" if _CANCEL_WORDS.search(sent) else "withheld" if _DEFERRED.search(sent) else "proposed")
        for i in hit:
            if rank[kind] > rank.get(decided.get(i, ""), 0):
                decided[i] = kind
    kept = []
    for i, e in enumerate(events):
        k = decided.get(i)
        if k == "withheld" and e["event_state"] != "cancelled":
            continue
        if k and e["event_state"] != "cancelled":
            e["event_state"] = k
        kept.append(e)
    events = kept
    for i, e in enumerate(events):
        e["event_index"] = i
    return {"document_id": f"ECA{t.group(1)}-{int(t.group(2))}", "published_at": published,
            "revision_marker": marker, "revision_at": revision_at, "issuer_name": None, "events": events,
            "blocks": len(blocks), "content_sha256": eca_content_sha(raw)}


def eca_content_sha(raw: str) -> str:
    """The canonical content of an alert (CANON): its visible text from its dated line to its end, with every table
    boundary kept as a mark - the boundaries decide which fields form one issue, so two alerts with the same words
    and other boundaries are two revisions."""
    text = plain_text(_TABLE_EDGE.sub(" \u241e ", raw))[0]
    titles = list(_ECA_TITLE.finditer(text))
    if not titles:
        return sha_text(CANON + "|" + text)
    t = titles[-1]
    stop = text.find("Email Alert Subscriptions", t.start())
    stop = stop if stop > t.start() else len(text)
    head = text[max(0, t.start() - 60):t.start()]
    dated = list(_DATE.finditer(head))
    start = max(0, t.start() - 60) + dated[-1].start() if dated else t.start()
    return sha_text(CANON + "|" + text[start:stop])


_BACK_REF = re.compile(r"(?:It|This|That|These|Those|Such|The\s+(?:action|change|transaction|event|above))\b")
_CELL_OPEN = re.compile(r"<\s*(td|th)\b[^>]*>", re.I)
_CELL_CLOSE = re.compile(r"<\s*/\s*(td|th)\s*>", re.I)
_BLOCK_END = re.compile(r"<\s*/\s*(?:p|div|li|table|tbody|tr|body)\s*>", re.I)


def _cell_text(raw: str, at: int, until: int) -> str:
    """Everything a value's cell says from the value on: to the end of the enclosing <td>/<th> (line breaks,
    paragraphs and divisions inside it included), else to the end of the enclosing paragraph or division - never past
    the next label."""
    opens = [m for m in _CELL_OPEN.finditer(raw, 0, at)]
    inside = opens and not _CELL_CLOSE.search(raw, opens[-1].end(), at)
    end_m = (_CELL_CLOSE if inside else _BLOCK_END).search(raw, at)
    end = min(end_m.start() if end_m else len(raw), until)
    return plain_text(raw[at:end])[0].strip()


def _tokens(sent: str) -> set:
    return set(re.findall(r"(?<![A-Za-z0-9])[A-Z]{1,6}(?:\.[A-Z]{1,2})?(?![A-Za-z0-9])", sent))


# --------------------------------------------------------------------- an SEC document (pure)
_Q = r"[\"'‘’“”]"
_TICK = _Q + r"([A-Z]{1,6}(?:\.[A-Z]{1,2})?)[,.]?" + _Q
_NEW = re.compile(r"(?:new\s+(?:ticker\s+|trading\s+)?symbol|under\s+the\s+(?:new\s+)?(?:ticker\s+|trading\s+)?symbol|"
                  r"(?:ticker\s+)?symbol\s+to)\s+" + _TICK, re.I)
_OLD = re.compile(r"(?:replace[sd]?\s+(?:the\s+)?(?:company's\s+|its\s+|our\s+)?(?:current\s+)?(?:ticker\s+|trading\s+)?symbol|"
                  r"current\s+(?:ticker\s+|trading\s+)?symbol|formerly(?:\s+traded)?(?:\s+under)?(?:\s+the)?(?:\s+(?:ticker\s+)?symbol)?|"
                  r"previously(?:\s+traded)?(?:\s+under)?(?:\s+the)?(?:\s+(?:ticker\s+)?symbol)?|(?:ticker\s+)?symbol\s+from)\s+" + _TICK, re.I)
_FROM_TO = re.compile(r"symbol\s+from\s+" + _TICK + r"\s+to\s+" + _TICK, re.I)
_FUTURE = re.compile(r"\b(will|shall|expects?|is\s+expected|intends?|plans?\s+to|is\s+scheduled|propos\w*)\b", re.I)
_PAST = re.compile(r"\b(began\s+trading|replaced|changed|commenced\s+trading|has\s+traded|was\s+changed|"
                   r"became\s+effective|took\s+effect)\b", re.I)
_NEGATION = re.compile(r"\b(not|never|neither|nor|no\s+longer)\b|n't\b", re.I)
_RETAIN = re.compile(r"\b(retain|retains|retained|keep|keeps|kept|continue\s+to\s+use|continues\s+to\s+use)\b", re.I)
_CANCEL = re.compile(r"\b(cancel\w*|terminat\w*|abandon\w*|withdr[ae]w\w*|rescind\w*)\b", re.I)
_REFERS_BACK = re.compile(r"(?:It|This|That|These|Those|Such|The\s+(?:new|change|ticker|symbol))\b")
_CLASS_NAMED = re.compile(r"\bClass\s+([A-Z])\b")
_CLASS_A = re.compile(r"\bClass\s+[A-Z]\s+(?:common\s+stock|ordinary\s+shares|common\s+shares)\b", re.I)
_CLASS = re.compile(r"\b(?:common\s+stock|ordinary\s+shares|common\s+shares)\b", re.I)
_EFFECTIVE_BEFORE = re.compile(r"\beffective(?:\s+as\s+of|\s+on)?\s*$", re.I)
_ON_BEFORE = re.compile(r"\b(on|beginning|starting|as\s+of|since)\s*$", re.I)
_ANNOUNCE_VERB = re.compile(r"\b(announc\w*|disclos\w*|report\w*|stated|said|says|noted|filed|approv\w*|declar\w*|"
                            r"decided|determined|issued|release[sd]?|letter|inform\w*|notif\w*|told|advis\w*|"
                            r"communicat\w*|submitted)\b", re.I)
_RELATIVE_TIME = re.compile(r"\b(?:the\s+)?(?:previous|prior|last|next|following|coming|same)\s+(?:day|week|month|quarter|"
                            r"year|business\s+day|trading\s+day)\b|\b(?:yesterday|tomorrow)\b", re.I)
_OTHER_ACTION = re.compile(r"\b(split|splits|merger|merge[sd]?|acquisition|acquired|dividend|distribution|spin-?offs?|"
                           r"offering|reorganiz\w*|consolidat\w*|name|rebrand\w*|delist\w*|transfer\w*|conversion|"
                           r"redemption|tender|exchange\s+offer|closing|completion|resolution|authoriz\w*|meeting|"
                           r"vote|agreement|amendment|charter|plan)\b", re.I)
_DATELINE_AFTER = re.compile(r"^\s*(?:[\u2013\u2014-]|/\s*[A-Za-z][A-Za-z .]*\s*/)")
_ALTERNATIVE = re.compile(r"\b(or|and|to|through|until|between)\s*$", re.I)
_INSTRUMENTS = {"common": re.compile(r"\b(?:common\s+stock|common\s+shares|ordinary\s+shares)\b", re.I),
                "warrant": re.compile(r"\bwarrants?\b", re.I), "unit": re.compile(r"\bunits?\b", re.I),
                "right": re.compile(r"\brights\b", re.I),
                "preferred": re.compile(r"\bpreferred\s+(?:stock|shares)\b", re.I),
                "note": re.compile(r"\b(?:notes|debentures)\b", re.I),
                "depositary": re.compile(r"\b(?:depositary\s+shares|ADSs?)\b")}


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


def _statement(text: str, sents: Sequence[Tuple[int, int]], i: int):
    """The change statement anchored at sentence i: (new, old, [(a, b), ...]) with match offsets relative to the
    sentence each was found in, or None."""
    a, b = sents[i]
    s = text[a:b]
    ft = _FROM_TO.search(s)
    if ft:
        return (_Grp(ft, 2), a), (_Grp(ft, 1), a), [(a, b)]
    nm = _NEW.search(s)
    if not nm:
        return None
    olds = [m for m in _OLD.finditer(s) if m.group(1) != nm.group(1)]
    if olds:
        return (nm, a), (olds[0], a), [(a, b)]
    if i + 1 < len(sents):
        a2, b2 = sents[i + 1]
        s2 = text[a2:b2]
        if _REFERS_BACK.match(s2):
            olds = [m for m in _OLD.finditer(s2) if m.group(1) != nm.group(1)]
            if olds:
                return (nm, a), (olds[0], a2), [(a, b), (a2, b2)]
    return None


def parse_sec(body: bytes) -> Dict[str, Any]:
    """Symbol-change events named in one SEC document (see the module doc): one change statement each, whose symbols,
    class, tense and date all belong to it."""
    raw = body.decode("utf-8", errors="strict")
    text, src = plain_text(raw)
    sents = sentences(text)
    events: List[Dict[str, Any]] = []
    seen = set()
    for i in range(len(sents)):
        if "symbol" not in text[sents[i][0]:sents[i][1]].lower():
            continue
        got = _statement(text, sents, i)
        if not got:
            continue
        (new, na), (old, oa), ctx = got
        if old.group(1) == new.group(1):
            continue                                           # the same symbol: no change
        a, b = ctx[0][0], ctx[-1][1]
        clause = text[a:b]
        if _NEGATION.search(clause) or _RETAIN.search(clause) or _CANCEL.search(clause):
            continue                                           # denied, retained or cancelled: no active change
        if len(set(_CLASS_NAMED.findall(clause))) > 1:
            continue                                           # two classes: the symbols may not be one security's
        if sum(1 for pat in _INSTRUMENTS.values() if pat.search(clause)) > 1:
            continue                                           # two instruments (stock and warrants...): no one switch
        if len(set(re.findall(_TICK, clause))) > 2:
            continue                                           # a third symbol: a second switch of unresolved scope
        if _RELATIVE_TIME.search(clause):
            continue                                           # "the previous week", "next month": no absolute date
        # every date of the statement is placed: the change's own date (after "effective", else after on/beginning/
        # starting/as of/since), an announcement date, another action's date (a split, a merger, a name change ...),
        # or a dateline; a date that cannot be placed, or two dates for the change, make it ambiguous: no event
        sym = re.compile(_Q + re.escape(new.group(1)) + r"[,.]?" + _Q)
        anchors = [(m.start(), m.end()) for m in sym.finditer(text, a, b)]
        placed = []
        for dm in _DATE.finditer(text, a, b):
            before = text[max(a, dm.start() - 30):dm.start()]
            after = text[dm.end():min(b, dm.end() + 40)]
            if _DATELINE_AFTER.match(after) and not _ON_BEFORE.search(before) and not _EFFECTIVE_BEFORE.search(before):
                continue                                       # a dateline: no part of the statement
            gaps = [(dm.end(), x) for x, _ in anchors if x >= dm.end()] + [(y, dm.start()) for _, y in anchors
                                                                            if y <= dm.start()]
            gap = min((text[g0:g1] for g0, g1 in gaps), key=len, default=None)
            if _OTHER_ACTION.search(before):
                kind = "other"                                 # "after the merger closes on <date>"
            elif gap is None:
                kind = "unplaced"
            elif _ALTERNATIVE.search(before) or _DATE.search(gap):
                kind = "unplaced"                              # "March 3 or March 10", or a date beyond another
            elif _OTHER_ACTION.search(gap):
                kind = "other"
            elif _ANNOUNCE_VERB.search(gap) or _ANNOUNCE_VERB.search(before):
                kind = "announced"
            elif _EFFECTIVE_BEFORE.search(before):
                kind = "effective"
            elif _ON_BEFORE.search(before):
                kind = "on"
            else:
                kind = "unplaced"
            placed.append((kind, dm))
        if any(k == "unplaced" for k, _ in placed):
            continue
        own = [dm for k, dm in placed if k in ("effective", "on")]
        if len({parse_date(dm.group(0)) for dm in own}) != 1:
            continue                                           # no date of its own, or two (across both qualifiers)
        date = own[0]
        announced = next((dm for k, dm in placed if k == "announced"), None)
        fut = any(_FUTURE.search(text[x:y]) for x, y in ctx)
        past = any(_PAST.search(text[x:y]) for x, y in ctx)
        if fut == past:
            continue                                           # no tense, or both: the state cannot be read
        state = "proposed" if fut else "confirmed"
        key = (old.group(1), new.group(1), parse_date(date.group(0)))
        if key in seen or key[2] is None:
            continue
        seen.add(key)
        cls = _CLASS_A.search(clause) or _CLASS.search(clause)
        extract = {"old_code": _span(src, oa + old.start(1), oa + old.end(1), raw),
                   "new_code": _span(src, na + new.start(1), na + new.end(1), raw),
                   "effective_date": _span(src, date.start(), date.end(), raw), "window": _span(src, a, b, raw)}
        if cls:
            extract["security_class"] = _span(src, a + cls.start(), a + cls.end(), raw)
        if announced:
            extract["announcement_date"] = _span(src, announced.start(), announced.end(), raw)
        events.append({"event_index": len(events), "event": "symbol_change", "source_kind": "official",
                       "event_state": state, "revision_action": "original",
                       "security_class": cls.group(0) if cls else None, "old_code": old.group(1),
                       "new_code": new.group(1), "old_cusip": None, "new_cusip": None,
                       "announcement_date": parse_date(announced.group(0)) if announced else None,
                       "effective_date": key[2], "extract": extract, "status": "official"})
    return {"events": events, "content_sha256": sha_text(CANON + "|" + text)}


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


def document_version_id(source: str, document_id: str, content_sha: str) -> str:
    """The revision: the document and its visible content (the served bytes vary per request - see the module doc)."""
    return sha_text(f"{source}|{document_id}|{content_sha}")[:32]


def read_eca(eca_id: str, opener=None, sleep: Callable[[float], None] = time.sleep) -> Dict[str, Any]:
    if not _ECA_ID.fullmatch(eca_id):
        raise Stop("an ECA id this script cannot read")
    url = ECA_URL.format(id=eca_id)
    got = fetch(url, {"User-Agent": "Mozilla/5.0 (research; TFB notice intake)", "Accept": "text/html"}, opener)
    sleep(ECA_PAUSE)
    return build_document("nasdaq_eca", eca_id, url, got, parent=None, meta={})


_REFUSAL = re.compile(r"access\s+denied|request\s+rejected|request\s+rate\s+threshold|undeclared\s+automated\s+tool|"
                      r"forbidden|not\s+found|your\s+request\s+has\s+been\s+blocked|too\s+many\s+requests", re.I)
_HDR_LINE = re.compile(r"^<([A-Z][A-Z0-9-]*)>([^\r\n<]*)$", re.M)


def refusal(body: bytes) -> Optional[str]:
    """Why an HTTP 200 answer is not a document, or None: empty, no visible text, or a refusal page's title."""
    if not body.strip():
        return "an empty answer"
    try:
        raw = body.decode("utf-8")
    except UnicodeDecodeError:
        return "not UTF-8"
    title = re.search(r"<title[^>]*>(.*?)</title\s*>", raw, re.I | re.S)
    if title and _REFUSAL.search(html.unescape(title.group(1))):
        return "a refusal page, not a document"
    if not plain_text(raw)[0].strip():
        return "no visible text"
    return None


def edgar_header(body: bytes) -> Dict[str, Any]:
    """The fields of an EDGAR header (<accession>.hdr.sgml): each tag's values in order, and each CIK's conformed
    name."""
    text = body.decode("utf-8", errors="replace")
    tags: Dict[str, List[str]] = {}
    names: Dict[str, str] = {}
    last_name = None
    for m in _HDR_LINE.finditer(text):
        tag, val = m.group(1), m.group(2).strip()
        tags.setdefault(tag, []).append(val)
        if tag == "CONFORMED-NAME":
            last_name = val
        elif tag == "CIK" and last_name is not None:
            names.setdefault(val.lstrip("0") or "0", last_name)
    return {"tags": tags, "names": names}


def verify_filing(cik: str, accession: str, file: str, body: bytes, index: Dict[str, Any],
                  header: Dict[str, Any]) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """The filing's evidence for one document: (metadata, None) when the document is listed in the accession's index
    and the header confirms the accession, the CIK, the form, the filing date and the acceptance time; else (None,
    why). Nothing here is taken from the document's own text."""
    if not (index.get("ok") and header.get("ok")):
        return None, "the filing's index or header could not be read"
    try:
        directory = json.loads(index["body"].decode("utf-8"))["directory"]
        items, where = directory["item"], str(directory["name"])
        listed = {str(x["name"]) for x in items if isinstance(x, dict) and "name" in x}
    except (ValueError, KeyError, TypeError, AttributeError):
        return None, "the filing's index is not EDGAR's"
    if where.rstrip("/") != f"/Archives/edgar/data/{cik}/{accession.replace('-', '')}":
        return None, "the index is another filing's"
    if file not in listed:
        return None, "the document is not listed in its filing's index"
    h = edgar_header(header["body"])
    tags = h["tags"]
    one = lambda k: tags.get(k, [None])[0] if len(set(tags.get(k, []))) == 1 else None  # noqa: E731
    form, filed, accepted = one("TYPE"), one("FILING-DATE"), one("ACCEPTANCE-DATETIME")
    ciks = {c.lstrip("0") or "0" for c in tags.get("CIK", [])}
    if one("ACCESSION-NUMBER") != accession or cik not in ciks or not form:
        return None, "the filing's header does not confirm the accession, the issuer and the form"
    if not (re.fullmatch(r"[0-9]{8}", filed or "") and re.fullmatch(r"[0-9]{14}", accepted or "")):
        return None, "the filing's header gives no valid filing date and acceptance time"
    try:
        published = _dt.datetime.strptime(filed or "", "%Y%m%d").date().isoformat()
        at = _dt.datetime.strptime(accepted or "", "%Y%m%d%H%M%S").replace(tzinfo=EDGAR_TZ).astimezone(UTC)
    except ValueError:
        return None, "the filing's header gives no valid filing date and acceptance time"
    meta = {"form": form, "published_at": published, "accepted_at": at.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            "issuer_name": h["names"].get(cik), "document_type": None}
    lead = body.lstrip(b"\xef\xbb\xbf \t\r\n")                # a BOM or blank lines never hide the wrapper
    if lead.startswith(b"<DOCUMENT>") or b"<FILENAME>" in body[:2000]:
        wrap = edgar_header(lead[:2000])["tags"]
        if len(wrap.get("FILENAME", [])) != 1:                # one FILENAME, once
            return None, "the served file names another document"
        if wrap.get("FILENAME", [None])[0] != file:
            return None, "the served file names another document"
        meta["document_type"] = wrap.get("TYPE", [None])[0]
    return meta, None


def read_sec(ref: str, opener=None, sleep: Callable[[float], None] = time.sleep,
             cache: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """One SEC document, accepted only with its filing verified (see verify_filing); the filing's index and header
    are read once per accession and run."""
    m = _SEC_REF.fullmatch(ref)
    if not m:
        raise Stop("an SEC document reference this script cannot read (CIK/ACCESSION/FILE)")
    cik, acc, file = m.group(1).lstrip("0") or "0", m.group(2).replace("-", ""), m.group(3)
    accession = f"{acc[:10]}-{acc[10:12]}-{acc[12:]}"
    url = SEC_DOC_URL.format(cik=cik, acc=acc, file=file)
    doc_id = f"{accession}:{file}"
    headers = sec_headers()
    got = fetch(url, headers, opener)
    sleep(SEC_PAUSE)
    if not got["ok"]:
        return {"ok": False, "source": "sec_filing", "document_id": doc_id, "http": got["http"],
                "reason": "not a complete HTTP 200"}
    why = refusal(got["body"])
    if why:
        return {"ok": False, "source": "sec_filing", "document_id": doc_id, "http": got["http"], "reason": why}
    cache = {} if cache is None else cache
    key = f"{cik}/{acc}"
    if key not in cache:
        idx = fetch(SEC_INDEX_URL.format(cik=cik, acc=acc), headers, opener)
        sleep(SEC_PAUSE)
        hdr = fetch(SEC_HEADER_URL.format(cik=cik, acc=acc, accession=accession), headers, opener)
        sleep(SEC_PAUSE)
        cache[key] = (idx, hdr)
    idx, hdr = cache[key]
    meta, why = verify_filing(cik, accession, file, got["body"], idx, hdr)
    if meta is None:
        return {"ok": False, "source": "sec_filing", "document_id": doc_id, "http": got["http"], "reason": why}
    meta["issuer_cik"] = cik
    return build_document("sec_filing", doc_id, url, got, parent=accession, meta=meta)


def read_document(source: str, body: bytes) -> Dict[str, Any]:
    """The pure reading of a document's bytes."""
    return parse_eca(body) if source == "nasdaq_eca" else parse_sec(body)


def event_rows(source: str, body: bytes, dvid: str) -> List[Dict[str, Any]]:
    """The event rows a revision's bytes give (bound to those bytes by their SHA-256)."""
    bsha = sha_bytes(body)
    rows = []
    for e in read_document(source, body)["events"]:
        ev = {k: e[k] for k in ("event_index", "event", "source_kind", "event_state", "revision_action", "security_class",
                                "old_code", "new_code", "old_cusip", "new_cusip", "announcement_date", "effective_date",
                                "status")}
        ev.update(event_id=sha_text(f"{dvid}|{e['event_index']}")[:32], document_version_id=dvid, body_sha256=bsha,
                  supersedes_id=None, extract=json.dumps(e["extract"], sort_keys=True, separators=(",", ":")))
        rows.append(ev)
    return rows


def build_document(source: str, document_id: str, url: str, got: Dict[str, Any], parent: Optional[str],
                   meta: Dict[str, Any]) -> Dict[str, Any]:
    """One document revision and its events, or a failure (kept in the report, never stored)."""
    if not got["ok"]:
        return {"ok": False, "source": source, "document_id": document_id, "http": got["http"],
                "reason": "not a complete HTTP 200"}
    body = got["body"]
    try:
        parsed = read_document(source, body)
    except UnicodeDecodeError:
        return {"ok": False, "source": source, "document_id": document_id, "http": got["http"], "reason": "not UTF-8"}
    if source == "nasdaq_eca" and parsed.get("document_id") != document_id:
        return {"ok": False, "source": source, "document_id": document_id, "http": got["http"],
                "reason": "the page is not the alert asked for"}
    dvid = document_version_id(source, document_id, parsed["content_sha256"])
    doc = {"document_version_id": dvid, "source": source, "document_id": document_id, "parent_document_id": parent,
           "document_url": url, "issuer_cik": meta.get("issuer_cik"),
           "issuer_name": meta.get("issuer_name") or parsed.get("issuer_name"), "form": meta.get("form"),
           "document_type": meta.get("document_type"),
           "published_at": meta.get("published_at") or parsed.get("published_at"),
           "accepted_at": meta.get("accepted_at"), "revision_marker": parsed.get("revision_marker"),
           "revision_at": parsed.get("revision_at"), "retrieved_at": got["retrieved_at"], "http": int(got["http"]),
           "content_sha256": parsed["content_sha256"], "body_sha256": sha_bytes(body), "body_bytes": len(body),
           "body_b64": base64.b64encode(body).decode("ascii"), "parser_version": PARSER_VERSION}
    return {"ok": True, "document": doc, "events": event_rows(source, body, dvid)}


def efts_search(query: str, forms: str, start: str, end: str, opener=None) -> Dict[str, Any]:
    """EDGAR full-text search for DISCOVERY only: the hits (accession:file, form, date, CIKs). Complete only when
    EDGAR's total is exact (relation eq) and equals the hits returned; an empty, failed or truncated answer proves
    nothing."""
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
        tot = data["hits"].get("total") or {}
        total, relation = tot.get("value"), tot.get("relation")
    except (ValueError, KeyError, TypeError, AttributeError):
        return {"ok": False, "http": got["http"], "hits": [], "total": None}
    out = []
    for h in hits:
        src = h.get("_source") or {}
        acc, _, file = str(h.get("_id", "")).partition(":")
        ciks = [str(c).lstrip("0") for c in (src.get("ciks") or [])]
        out.append({"accession": acc, "file": file, "form": src.get("form"), "file_date": src.get("file_date"),
                    "ciks": ciks})
    complete = relation == "eq" and isinstance(total, int) and total == len(out)
    return {"ok": True, "http": got["http"], "hits": out, "total": total, "relation": relation, "complete": complete}


# --------------------------------------------------------------------- the run
def make_report(results: Sequence[Dict[str, Any]], searches: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    docs = [r for r in results if r.get("ok")]
    events = [e for r in docs for e in r["events"]]
    by = lambda k: {v: sum(1 for e in events if e[k] == v) for v in sorted({e[k] for e in events})}  # noqa: E731
    failed = [r for r in results if not r.get("ok")]
    return {"asked": len(results), "documents": len(docs), "failed": len(failed),
            "failed_reasons": {w: sum(1 for r in failed if r.get("reason") == w)
                               for w in sorted({str(r.get("reason")) for r in failed})},
            "by_source": {s: sum(1 for r in docs if r["document"]["source"] == s) for s in ("nasdaq_eca", "sec_filing")},
            "events": len(events), "event_state": by("event_state"), "revision_action": by("revision_action"),
            "searches": [{"ok": s["ok"], "hits": len(s["hits"]), "total": s["total"], "relation": s.get("relation"),
                          "complete": s.get("complete", False)} for s in searches]}


def discovered(searches: Sequence[Dict[str, Any]], queries: Sequence[Dict[str, Any]]) -> str:
    """The searches' hits, PRIVATE (the run row and a local file, never the report or the log)."""
    return json.dumps([dict(q, ok=s["ok"], total=s["total"], relation=s.get("relation"), complete=s.get("complete", False),
                            hits=s["hits"]) for q, s in zip(queries, searches)], sort_keys=True, separators=(",", ":"))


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


_KEYS = {"document_version_id": re.compile(r"[0-9a-f]{32}"), "notice_run": re.compile(r"rn-\d{8}T\d{6}Z-[0-9a-f]{8}")}


def sql_select(project: str, dataset: str, table: str, fields: Sequence[str], key: str, values: Sequence[str]) -> str:
    """Every row of a table whose key is one of these values, timestamps to the microsecond in UTC."""
    pat = _KEYS.get(key)
    if pat is None or not values or not all(pat.fullmatch(v) for v in values):
        raise Stop("a read this script does not make")

    def col(k: str) -> str:
        if k in DATES:
            return f"CAST(x.{k} AS STRING) AS {k}"
        if k in TIMESTAMPS:
            return f"FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', x.{k}, 'UTC') AS {k}"
        return f"x.{k}"
    lst = ", ".join(f"'{v}'" for v in sorted(set(values)))
    return (f"SELECT x.notice_run, {', '.join(col(k) for k in fields if k != 'notice_run')} "
            f"FROM {_ref(project, dataset, table)} AS x WHERE x.{key} IN ({lst})")


def prove_reuse(rq: Callable[[str], List[Dict[str, Any]]], project: str, dataset: str,
                docs: Dict[str, Dict[str, Any]]) -> List[str]:
    """The revisions of this run already stored, each PROVEN (see the module doc); any doubt stops the run."""
    ids = sorted(docs)
    sel = lambda t, f, k, v: rq(sql_select(project, dataset, t, f, k, v)) if v else []  # noqa: E731
    stored = sel(TABLE_DOCS, DOC_FIELDS, "document_version_id", ids)
    stored_ev = sel(TABLE_EVENTS, EVENT_FIELDS, "document_version_id", ids)
    by_doc: Dict[str, List[Dict[str, Any]]] = {}
    for r in stored:
        by_doc.setdefault(str(r["document_version_id"]), []).append(r)
    by_ev: Dict[str, List[Dict[str, Any]]] = {}
    for r in stored_ev:
        by_ev.setdefault(str(r["document_version_id"]), []).append(r)
    for dvid in ids:
        if not by_doc.get(dvid) and by_ev.get(dvid):
            raise Stop("events are stored for a revision whose document is not: it needs a reviewed recovery")
        if len(by_doc.get(dvid, [])) > 1:
            raise Stop("a revision is stored more than once: it needs a reviewed recovery")
    known = [d for d in ids if by_doc.get(d)]
    runs = sorted({str(by_doc[d][0]["notice_run"]) for d in known})
    run_rows = sel(TABLE_RUNS, RUN_FIELDS, "notice_run", runs)
    run_docs = sel(TABLE_DOCS, DOC_FIELDS, "notice_run", runs)
    run_evs = sel(TABLE_EVENTS, EVENT_FIELDS, "notice_run", runs)
    for run in runs:
        rr = [r for r in run_rows if r["notice_run"] == run]
        if len(rr) != 1:
            raise Stop("an earlier run stored a revision but never wrote its run row (an interrupted write): "
                       "it needs a reviewed recovery before that revision is read again")
        row = rr[0]
        mine_d = [r for r in run_docs if r["notice_run"] == run]
        mine_e = [r for r in run_evs if r["notice_run"] == run]
        if (sha_text(str(row.get("report"))) != str(row.get("report_sha256"))
                or _norm(row.get("documents_rows")) != str(len(mine_d))
                or str(row.get("documents_sha256")) != rows_digest(mine_d, DOC_FIELDS)
                or _norm(row.get("events_rows")) != str(len(mine_e))
                or str(row.get("events_sha256")) != rows_digest(mine_e, EVENT_FIELDS)):
            raise Stop("an earlier run's rows no longer match its run row: they need a reviewed recovery")
    for dvid in known:
        row, fresh = by_doc[dvid][0], docs[dvid]["document"]
        if str(row.get("parser_version")) != PARSER_VERSION:
            raise Stop("a stored revision was read by another parser: re-reading it needs its own reviewed step")
        try:
            body = base64.b64decode(str(row.get("body_b64")), validate=True)
        except (ValueError, TypeError):
            raise Stop("the stored bytes of a revision are not intact") from None
        if sha_bytes(body) != str(row.get("body_sha256")) or str(len(body)) != _norm(row.get("body_bytes")):
            raise Stop("the stored bytes of a revision are not intact")
        try:
            again = read_document(str(row["source"]), body)
        except UnicodeDecodeError:
            raise Stop("the stored bytes of a revision are not intact") from None
        if again["content_sha256"] != str(row.get("content_sha256")) \
                or any(_norm(row.get(k)) != _norm(fresh.get(k)) for k in SAME_FIELDS):
            raise Stop("a stored revision is not the one just retrieved")
        expect = event_rows(str(row["source"]), body, dvid)
        have = by_ev.get(dvid, [])
        if any(str(e["notice_run"]) != str(row["notice_run"]) for e in have) \
                or len(have) != len(expect) or rows_digest(have, EVENT_FIELDS) != rows_digest(expect, EVENT_FIELDS):
            raise Stop("a stored revision's events are not the events its bytes give: they need a reviewed recovery")
        if rows_digest(have, FACT_FIELDS) != rows_digest(docs[dvid]["events"], FACT_FIELDS):
            raise Stop("a stored revision reads differently from the same content just retrieved: it is not reused")
    return known


def write(session: Any, project: str, dataset: str, location: str, results: Sequence[Dict[str, Any]],
          report: Dict[str, Any], asked: Dict[str, Any], found: str, cfg_sha: str, decided: _dt.datetime) -> str:
    run = "rn-" + decided.strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    stamp = decided.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    run_id = rh._env("GITHUB_RUN_ID")
    rq = lambda sql: cs.query_all(session, project, location, sql, label=QUERY_LABEL)  # noqa: E731
    for table, spec in SPECS.items():
        asd.ensure_table(session, project, dataset, table, spec=spec)
    docs: Dict[str, Dict[str, Any]] = {}
    for d in results:
        if d.get("ok"):
            first = docs.setdefault(d["document"]["document_version_id"], d)
            if rows_digest(first["events"], FACT_FIELDS) != rows_digest(d["events"], FACT_FIELDS):
                raise Stop("one revision retrieved twice in this run reads differently: nothing is written")
    reused = prove_reuse(rq, project, dataset, docs)
    drows, erows = [], []
    for dvid, d in docs.items():
        if dvid in reused:
            continue                                       # proven and stored: bytes once (ruling B)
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
        back = rq(sql_select(project, dataset, table, fields, "notice_run", [run]))
        if len(back) != len(mine) or rows_digest(back, fields) != rows_digest(mine, fields):
            raise Stop(f"the rows written to {table} are not the rows read: no run row is written")
        checked[table] = (len(back), rows_digest(back, fields))
    text = json.dumps(report, sort_keys=True, separators=(",", ":"))
    row = {"notice_run": run, "decided_at": stamp, "asked": json.dumps(asked, sort_keys=True), "report": text,
           "report_sha256": sha_text(text), "documents_rows": checked[TABLE_DOCS][0],
           "documents_sha256": checked[TABLE_DOCS][1], "events_rows": checked[TABLE_EVENTS][0],
           "events_sha256": checked[TABLE_EVENTS][1], "reused": json.dumps(sorted(reused)), "discovered": found,
           "config_sha256": cfg_sha, "script_version": __version__, "code_commit": rh._env("GITHUB_SHA") or None,
           "run_id": run_id or None}
    asd.load(session, project, dataset, location, TABLE_RUNS, None, [row], run_id, schema=SCHEMA_RUNS,
             disposition="WRITE_APPEND")
    back = rq(sql_select(project, dataset, TABLE_RUNS, RUN_FIELDS, "notice_run", [run]))
    if len(back) != 1 or any(_norm(back[0].get(k)) != _norm(row.get(k)) for k in RUN_FIELDS) \
            or sha_text(str(back[0].get("report"))) != str(back[0].get("report_sha256")):
        raise Stop("the run row read back is not the one written: the publication is not valid")
    _out(f"recorded run {run}: {len(drows)} documents ({len(reused)} already stored and proven), {len(erows)} events")
    return run


def private_path(out: str) -> Path:
    o = Path(out)
    return o.with_name(o.stem + ".discovered.json")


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
    ap.add_argument("--out", default="research_notices.json", help="where the counts-only report is written")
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
        cache: Dict[str, Any] = {}
        results = [read_eca(x, opener, sleep) for x in eca] + [read_sec(x, opener, sleep, cache) for x in sec]
        queries = [{"query": args.efts, "forms": args.forms or None, "start": args.start or None,
                    "end": args.end or None}] if args.efts else []
        searches = [efts_search(args.efts, args.forms, args.start, args.end, opener)] if args.efts else []
        found = discovered(searches, queries)
        if searches:
            private_path(args.out).write_text(found + "\n", encoding="utf-8")
        report = make_report(results, searches)
        report.update({"script_version": __version__, "parser_version": PARSER_VERSION, "config_sha256": cfg_sha})
        Path(args.out).write_text(json.dumps(dict(report, recorded=False), sort_keys=True) + "\n", encoding="utf-8")
        _out(f"{report['documents']} of {report['asked']} documents read; {report['events']} symbol-change events; "
             f"states {report['event_state']}; failed {report['failed_reasons']}; searches {report['searches']}")
        if args.write:
            run = write(session if session is not None else ams.make_session(), project, dataset, location, results,
                        report, asked, found, cfg_sha, now_fn().astimezone(UTC))
            Path(args.out).write_text(json.dumps(dict(report, recorded=True, notice_run=run), sort_keys=True) + "\n",
                                      encoding="utf-8")
        else:
            _out("not recorded (no --write)" + ("; the search hits are in the local private file only" if searches else ""))
        return 0
    except Exception as exc:  # noqa: BLE001 - a public log never carries document text
        _out("stopped: " + (f"Stop: {exc}"[:300] if isinstance(exc, Stop) else type(exc).__name__))
        _out("at " + rh.where(exc))
        return 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
