#!/usr/bin/env python3
# scripts/research_catalyst_edgar.py
"""
================================================================================
TFB Research Catalyst EDGAR - v1.0.0 (catalyst path 1: the official-event collector)
================================================================================
WHY: config/research_catalysts_v1.json 1.0.0 (frozen; SHA-256 pinned below), path 1: the official filings behind
  the large moves - takeover agreements, earnings, activist stakes, tender offers - collected for every filer, every
  business day, from EDGAR itself. Design E1-E9 as ruled by ChatGPT on 18 Dec 2026 (APPROVED WITH AMENDMENTS), with
  the review of 335ae6cc (R1-R7) applied.
WHAT, for each business day not yet final:
  E1  the daily master index (daily-index/YYYY/QTRn/master.YYYYMMDD.idx) kept as it arrived: bytes (gzip, base64),
      SHA-256, rows, every attempt, and whether it parses whole and names the day. INDEX completeness is kept apart
      from COLLECTION completeness, and the day is reconciled against the quarter's full index (full-index/YYYY/QTRn/
      master.gz) once that index covers it. Reconciliation compares each accession's whole BINDING - its filing date
      and every (CIK, form) pair the index lists - not accession sets alone (R3). A full index with an impossible
      date, or a row dated after its own Last Data Received, certifies nothing.
  E2  every filer, for the frozen forms (FORMS below); an accession listed under several CIKs or several forms (a
      combined filing such as SC TO-T with SC 13E3) is one accession with all its pairs.
  E3  one request per accession: the complete submission (<accession>.txt). Its <DOCUMENT> blocks ARE the inventory
      and must number exactly PUBLIC DOCUMENT COUNT, open and close in balance, and begin with a non-blank primary
      document of the submission's own type; each block names one TYPE, one SEQUENCE and one FILENAME, all unique.
      Kept: the primary document and every substantive exhibit (EX-*, image-based exhibits included); listed only:
      EX-101.* (XBRL technical files), GRAPHIC and other technical files. A kept document over 25 MB is listed as
      over_cap and leaves the filing incomplete - never truncated.
      SUPERSESSION NOTE (ruled by ChatGPT in the review of 335ae6cc): the frozen conventions' intake line says a
      filing is verified when "index.json lists it". This collector does not read index.json: the complete
      submission's own <DOCUMENT> inventory, checked against its own PUBLIC DOCUMENT COUNT and header, is the
      stronger proof and replaces that clause for path 1. The conventions file is NOT edited and its SHA-256 pin is
      unchanged; this note, the commit sheet and the review record are where the substitution is documented.
      Canonical content fits the format: visible text for HTML, whitespace-collapsed text for plain text, C14N for
      XML (an <XML> wrapper removed; DTDs refused), the raw block otherwise - and the raw block whenever the
      canonical form is empty or cannot be built, so a material edit always changes the revision (R2).
  E4  the submission's header - either layout EDGAR serves: the tagged <ACCESSION-NUMBER> form of .hdr.sgml or the
      colon form of the public .txt (R1) - confirms accession, form, filing date (the index's day), a valid 14-digit
      acceptance time, and every (CIK, form) pair of the listing through its party blocks (FILING VALUES). FILER,
      FILED BY and SUBJECT COMPANY are recorded apart, several parties allowed.
  E5  every item is kept with its description; the colon layout's ITEM INFORMATION text is mapped to the official
      item number (ITEM_TITLES); items 1.01, 2.01, 2.02, 5.02, 7.01, 8.01 and 9.01 are flagged.
  E6  accepted_at (EDGAR acceptance, Eastern to UTC), published_at (FILING DATE), first_seen_at (the receipt of the
      index that actually listed it - the daily index, or the full index for an accession only the full index had -
      and the earliest verified sighting of any earlier run, failed downloads included), verified_at, decided_at -
      kept apart. publicly_available_at stays NULL (Q3).
  E7  append-only: a filing revision is stored once (its id hashes the header and the inventory), every failed
      attempt is kept, and the run row is written last, after every table is read back - documents through their
      metadata AND a hash of the stored payload computed in BigQuery, so no body has to cross the 20 MB result
      limit and a replaced body is never trusted (R4). A final day names the runs of every filing it reused and is
      trusted only while those runs verify. A filing of an earlier run is reused only for the same binding.
  E8  SEC fair access: one request at a time, 0.2 s apart (5 a second, shared with every SEC collector through the
      workflow concurrency group), with the declared contact from TFB_SEC_USER_AGENT - without it nothing is read.
      An HTTP error is a status (a 404 is absent once, never retried and never read as a closure); a 429 or a
      Retry-After pauses every later request, and a pause longer than MAX_WAIT stops the run (R6). Completeness is
      proven per response: identity bodies by one matching Content-Length and no Transfer-Encoding; gzip bodies by
      one whole member (CRC and length checked, nothing after it) AND either one matching Content-Length or one
      completed chunked transfer; any other framing or coding is refused.
  E9  not here: litigation releases, issuer releases outside 8-K / 6-K exhibits, text extraction, links to
      triggers, anything that ranks or measures a return.
  CALENDAR (R7): config/edgar_closures_v1.json (versioned, SHA-256 pinned) lists official closures; a closed day is
      recorded as closed and never requested. Scheduled runs carry every forward day still open from the latest
      verified scheduled run (its open_days), however old - a day never ages out of the window. Dispatch backfills
      (--since) are never carried by the schedule, so the forward collection stays apart from historical backfill.
DATA ONLY. Logs are counts only.
ENV: TFB_SEC_USER_AGENT, GOOGLE_SHEETS_CREDENTIALS, TFB_BQ_PROJECT, TFB_BQ_DATASET, TFB_BQ_LOCATION,
  TFB_RESEARCH_EDGAR (on by default; off = nothing is read).
Not a licensed financial adviser; the owner decides and executes every trade.
================================================================================
"""
from __future__ import annotations

import argparse
import base64
import datetime as _dt
import email.utils
import gzip
import json
import re
import sys
import time
import urllib.error
import urllib.request
import uuid
import xml.etree.ElementTree as ET
import zlib
from http.client import IncompleteRead
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple
from zoneinfo import ZoneInfo

import archive_market_series as ams  # same folder: the BigQuery session and the default opener
import archive_symbol_deep as asd    # same folder: table and load helpers
import capture_safety as cs          # same folder: a query read in full
import research_consensus as rc      # same folder: digests and the stamp
import research_history as rh        # same folder: env helpers
import research_notices as rn        # same folder: visible text (canonical content)

__version__ = "1.0.0"
PARSER_VERSION = "edgar-parser-1.0.0"
CANON = "canon-1"
ROOT = Path(__file__).resolve().parents[1]
CONVENTIONS_PATH = ROOT / "config" / "research_catalysts_v1.json"
CONVENTIONS_SHA256 = "2488283627ace4603ad3c622e19df4eccb17cdf2b0bb0cbe990937dfcd1a6733"
CALENDAR_PATH = ROOT / "config" / "edgar_closures_v1.json"
CALENDAR_SHA256 = "a174809f2ca73ea51b17e02cb568c67625b37eb9aa6ead0d3884bca1dfeab6bb"
UTC = _dt.timezone.utc
EDGAR_TZ = ZoneInfo("America/New_York")
SEC = "https://www.sec.gov"
DAILY_URL = SEC + "/Archives/edgar/daily-index/{y}/QTR{q}/master.{d}.idx"
FULL_URL = SEC + "/Archives/edgar/full-index/{y}/QTR{q}/master.gz"
SUB_URL = SEC + "/Archives/edgar/data/{cik}/{acc}/{accession}.txt"
QUERY_LABEL = "research-edgar"
PAUSE = 0.2                       # 5 requests a second (E8)
ATTEMPTS = 2
MAX_WAIT = 120.0                  # a requested pause longer than this stops the run (seconds)
COOLDOWN_429 = 600.0              # a 429 without Retry-After: the SEC's ten-minute block
MAX_WIRE = 150_000_000            # bytes on the wire
MAX_BODY = 400_000_000            # bytes after decompression
MAX_DOC = 25_000_000              # a kept document over this is over_cap (E3)
DEFAULT_DAYS = 10                 # scheduled runs look back this many weekdays
CARRY_MAX = 40                    # open forward days revisited per run (oldest first); the rest stay open
RECENT_RUNS = 10                  # scheduled runs read per page, newest first, for the latest verified checkpoint
MAX_SEARCH = 200                  # scheduled runs searched in all before the run stops rather than reset (R7)
MARKUP = ("<SEC-DOCUMENT>", "</SEC-DOCUMENT>", "<SEC-HEADER>", "</SEC-HEADER>", "<DOCUMENT>", "</DOCUMENT>", "<TEXT>")
FORMS = frozenset({
    "8-K", "8-K/A", "6-K", "6-K/A", "SC 13D", "SC 13D/A", "SCHEDULE 13D", "SCHEDULE 13D/A", "SC TO-T", "SC TO-T/A",
    "SC 14D9", "SC 14D9/A", "DEFM14A", "PREM14A", "S-4", "S-4/A", "425"})
PRIORITY_ITEMS = ("1.01", "2.01", "2.02", "5.02", "7.01", "8.01", "9.01")
ITEM_TITLES = (   # the official Form 8-K item titles (normalized prefixes), longest first where they share words
    ("1.01", "entry into a material definitive agreement"), ("1.02", "termination of a material definitive agreement"),
    ("1.03", "bankruptcy or receivership"), ("1.04", "mine safety"), ("1.05", "material cybersecurity incident"),
    ("2.01", "completion of acquisition or disposition of assets"),
    ("2.02", "results of operations and financial condition"),
    ("2.03", "creation of a direct financial obligation"),
    ("2.04", "triggering events that accelerate or increase a direct financial obligation"),
    ("2.05", "costs associated with exit or disposal activities"), ("2.06", "material impairments"),
    ("3.01", "notice of delisting or failure to satisfy a continued listing rule"),
    ("3.02", "unregistered sales of equity securities"), ("3.03", "material modification to rights of security holders"),
    ("4.01", "changes in registrant s certifying accountant"),
    ("4.02", "non reliance on previously issued financial statements"),
    ("5.01", "changes in control of registrant"), ("5.02", "departure of directors or certain officers"),
    ("5.02", "departure of directors or principal officers"),
    ("5.03", "amendments to articles of incorporation or bylaws"),
    ("5.04", "temporary suspension of trading under registrant s employee benefit plans"),
    ("5.05", "amendments to the registrant s code of ethics"), ("5.06", "change in shell company status"),
    ("5.07", "submission of matters to a vote of security holders"), ("5.08", "shareholder director nominations"),
    ("6.01", "abs informational and computational material"), ("6.02", "change of servicer or trustee"),
    ("6.03", "change in credit enhancement or other external support"),
    ("6.04", "failure to make a required distribution"), ("6.05", "securities act updating disclosure"),
    ("6.06", "static pool"), ("7.01", "regulation fd disclosure"), ("8.01", "other events"),
    ("9.01", "financial statements and exhibits"))
PARTY_ROLES = {"FILER": "FILER", "FILED BY": "FILED-BY", "FILED-BY": "FILED-BY", "SUBJECT COMPANY": "SUBJECT-COMPANY",
               "SUBJECT-COMPANY": "SUBJECT-COMPANY"}
COLON_FIELDS = {"ACCESSION NUMBER": "ACCESSION-NUMBER", "CONFORMED SUBMISSION TYPE": "TYPE",
                "PUBLIC DOCUMENT COUNT": "PUBLIC-DOCUMENT-COUNT", "CONFORMED PERIOD OF REPORT": "PERIOD",
                "ITEM INFORMATION": "ITEMS", "FILED AS OF DATE": "FILING-DATE",
                "DATE AS OF CHANGE": "DATE-OF-FILING-DATE-CHANGE"}
_RUN = re.compile(r"ce-\d{8}T\d{6}Z-[0-9a-f]{8}")
_ACC = re.compile(r"[0-9]{10}-[0-9]{2}-[0-9]{6}")
_FILE = re.compile(r"edgar/data/([0-9]{1,10})/([0-9]{10}-[0-9]{2}-[0-9]{6})\.txt")
_TAGLINE = re.compile(r"<([A-Z][A-Z0-9-]*)>([^\r\n<]*)")
_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
_MONTHS = {m: i for i, m in enumerate(("January", "February", "March", "April", "May", "June", "July", "August",
                                       "September", "October", "November", "December"), 1)}
_MONTHS.update({m[:3]: i for m, i in list(_MONTHS.items())})

TABLE_DAYS, TABLE_FILINGS = "research_catalyst_index_days", "research_catalyst_filings"
TABLE_DOCS, TABLE_RUNS = "research_catalyst_documents", "research_catalyst_runs"


def _f(name: str, typ: str, mode: str, desc: str) -> Dict[str, str]:
    return {"name": name, "type": typ, "mode": mode, "description": desc}


_S, _I, _T, _B, _D = "STRING", "INTEGER", "TIMESTAMP", "BOOLEAN", "DATE"
_RUNF = _f("edgar_run", _S, "REQUIRED", "the run (research_catalyst_runs.edgar_run)")
_DEC = _f("decided_at", _T, "REQUIRED", "when the run decided (UTC)")
SCHEMAS: Dict[str, List[Dict[str, str]]] = {
    TABLE_DAYS: [_RUNF, _f("index_date", _D, "REQUIRED", "the business day"),
                 _f("url", _S, "REQUIRED", "the daily index's address"), _f("http", _I, "NULLABLE", "HTTP status"),
                 _f("outcome", _S, "REQUIRED", "accepted, absent, closed or why not"),
                 _f("retrieved_at", _T, "REQUIRED", "when the read returned (the decision, for a closed day)"),
                 _f("attempt_log", _S, "REQUIRED", "JSON: every daily-index attempt's status and retrieval time"),
                 _f("body_sha256", _S, "NULLABLE", "SHA-256 of the index as decoded"),
                 _f("body_bytes", _I, "NULLABLE", "its length"),
                 _f("body_gz_b64", _S, "NULLABLE", "the index, gzip then base64"),
                 _f("last_data_received", _D, "NULLABLE", "the index's own Last Data Received date"),
                 _f("index_rows", _I, "NULLABLE", "index rows"), _f("selected", _I, "NULLABLE", "accessions of the forms"),
                 _f("index_complete", _B, "REQUIRED", "parsed whole and names the day"),
                 _f("reconciled", _B, "REQUIRED", "checked against the quarter's full index"),
                 _f("full_last_data", _D, "NULLABLE", "the full index's Last Data Received date"),
                 _f("full_sha256", _S, "NULLABLE", "SHA-256 of the full index as decoded"),
                 _f("full_retrieved_at", _T, "NULLABLE", "when the full index read returned"),
                 _f("full_attempt_log", _S, "NULLABLE", "JSON: every full-index attempt's status and retrieval time"),
                 _f("missing_in_daily", _I, "NULLABLE", "accessions of the forms in the full index only"),
                 _f("extra_in_daily", _I, "NULLABLE", "accessions of the forms in the daily index only"),
                 _f("binding_mismatches", _I, "NULLABLE", "accessions both indexes list with different pairs"),
                 _f("date_conflicts", _I, "NULLABLE", "accessions an index lists under more than one date"),
                 _f("filing_origins", _S, "NULLABLE", "JSON: [accession, run, revision] of filings reused from "
                                                       "earlier runs"),
                 _f("collection_complete", _B, "REQUIRED", "every selected accession has a complete stored revision"),
                 _f("closed", _B, "REQUIRED", "an official EDGAR closure (never requested)"),
                 _f("calendar_version", _S, "REQUIRED", "the closure calendar used"),
                 _f("final", _B, "REQUIRED", "index complete, reconciled with no difference, collection complete"),
                 _DEC],
    TABLE_FILINGS: [_RUNF, _f("accession", _S, "REQUIRED", "accession number"),
                    _f("revision_id", _S, "NULLABLE", "SHA-256 of the header and the inventory (complete reads)"),
                    _f("index_date", _D, "REQUIRED", "the day it was listed"),
                    _f("index_form", _S, "REQUIRED", "the form(s) as indexed, | between several"),
                    _f("index_ciks", _S, "REQUIRED", "JSON: the CIKs the index lists it under"),
                    _f("index_pairs", _S, "REQUIRED", "JSON: every [CIK, form] the index lists (the binding)"),
                    _f("source", _S, "REQUIRED", "daily | full (found only by reconciliation)"),
                    _f("status", _S, "REQUIRED", "complete | incomplete | failed | deferred (not read this run)"),
                    _f("reason", _S, "NULLABLE", "why not complete"), _f("http", _I, "NULLABLE", "HTTP status"),
                    _f("attempts", _I, "REQUIRED", "requests made"),
                    _f("attempt_log", _S, "REQUIRED", "JSON: every attempt's status and retrieval time"),
                    _f("form", _S, "NULLABLE", "the submission type in the header"),
                    _f("header_layout", _S, "NULLABLE", "tagged | colon"),
                    _f("parties", _S, "NULLABLE", "JSON: [{role, cik, name, form}] from FILER, FILED-BY, "
                                                  "SUBJECT-COMPANY"),
                    _f("items", _S, "NULLABLE", "JSON: [{item, text}] - every item, number and description"),
                    _f("priority_items", _S, "NULLABLE", "JSON: the flagged items present"),
                    _f("period", _S, "NULLABLE", "PERIOD as given"),
                    _f("published_at", _D, "NULLABLE", "FILING DATE"),
                    _f("filing_date_change", _S, "NULLABLE", "DATE OF CHANGE as given"),
                    _f("acceptance_raw", _S, "NULLABLE", "ACCEPTANCE-DATETIME as given (Eastern)"),
                    _f("accepted_at", _T, "NULLABLE", "acceptance in UTC"),
                    _f("publicly_available_at", _T, "NULLABLE", "NULL in 1.0.0 (Q3)"),
                    _f("first_seen_at", _T, "REQUIRED", "the listing index's receipt, or an earlier verified sighting"),
                    _f("retrieved_at", _T, "NULLABLE", "the submission's retrieval; NULL when deferred (no request)"),
                    _f("verified_at", _T, "NULLABLE", "when the header checks passed"),
                    _f("public_document_count", _I, "NULLABLE", "PUBLIC DOCUMENT COUNT"),
                    _f("documents", _I, "NULLABLE", "<DOCUMENT> blocks"),
                    _f("kept", _I, "NULLABLE", "documents kept"), _f("listed_only", _I, "NULLABLE", "inventoried only"),
                    _f("over_cap", _I, "NULLABLE", "kept-class documents over the cap"),
                    _f("submission_sha256", _S, "NULLABLE", "SHA-256 of the submission as decoded"),
                    _f("submission_bytes", _I, "NULLABLE", "its length"),
                    _f("header_gz_b64", _S, "NULLABLE", "the SEC-HEADER block, gzip then base64"),
                    _f("documents_run", _S, "NULLABLE", "the earlier run holding this revision's documents (R4); "
                                                         "NULL when this run stored them"),
                    _f("parser_version", _S, "REQUIRED", "parser"), _DEC],
    TABLE_DOCS: [_RUNF, _f("accession", _S, "REQUIRED", "accession"), _f("revision_id", _S, "REQUIRED", "filing revision"),
                 _f("sequence", _S, "NULLABLE", "SEQUENCE"), _f("filename", _S, "NULLABLE", "FILENAME"),
                 _f("doc_type", _S, "NULLABLE", "TYPE"), _f("description", _S, "NULLABLE", "DESCRIPTION"),
                 _f("disposition", _S, "REQUIRED", "kept | listed | over_cap"),
                 _f("encoding", _S, "REQUIRED", "text | uuencoded"),
                 _f("raw_bytes", _I, "REQUIRED", "length of the <TEXT> block"),
                 _f("raw_sha256", _S, "REQUIRED", "SHA-256 of the <TEXT> block"),
                 _f("content_sha256", _S, "REQUIRED", "canonical content (HTML, text, XML) or the raw block"),
                 _f("body_gz_b64", _S, "NULLABLE", "the <TEXT> block, gzip then base64 (kept only)"),
                 _f("body_sha256", _S, "NULLABLE", "SHA-256 of body_gz_b64 as stored (kept only)"), _DEC],
    TABLE_RUNS: [_RUNF, _DEC, _f("days", _S, "REQUIRED", "JSON: the days asked, carried days included"),
                 _f("open_days", _S, "REQUIRED", "JSON: the days still open after this run (not final, not closed)"),
                 _f("open_tried", _S, "REQUIRED", "JSON: each open day's last attempt (NULL = never attempted)"),
                 _f("forward_through", _S, "NULLABLE", "the last day the forward schedule has covered (R7)"),
                 _f("run_trigger", _S, "REQUIRED", "schedule | dispatch | manual"),
                 _f("report", _S, "REQUIRED", "JSON: counts"), _f("report_sha256", _S, "REQUIRED", "SHA-256 of report"),
                 _f("digests", _S, "REQUIRED", "JSON: rows and digest of every other table, as read back"),
                 _f("conventions_sha256", _S, "REQUIRED", "SHA-256 of research_catalysts_v1.json"),
                 _f("calendar_sha256", _S, "REQUIRED", "SHA-256 of edgar_closures_v1.json"),
                 _f("script_version", _S, "REQUIRED", "version"), _f("code_commit", _S, "NULLABLE", "commit"),
                 _f("run_id", _S, "NULLABLE", "workflow run"),
                 _f("manifest_sha256", _S, "REQUIRED", "SHA-256 of every other field of this row, edgar_run included")],
}
PARTITION = {TABLE_DAYS: "index_date", TABLE_FILINGS: "index_date", TABLE_DOCS: None, TABLE_RUNS: None}
CLUSTER = {TABLE_DAYS: ["index_date"], TABLE_FILINGS: ["accession"], TABLE_DOCS: ["accession"], TABLE_RUNS: None}
FIELDS = {t: tuple(f["name"] for f in s if f["name"] != "edgar_run") for t, s in SCHEMAS.items()}
TIMESTAMPS = ("decided_at", "retrieved_at", "first_seen_at", "verified_at", "accepted_at", "publicly_available_at",
              "full_retrieved_at")
DATES = ("index_date", "last_data_received", "full_last_data", "published_at")
ORDER = (TABLE_DAYS, TABLE_FILINGS, TABLE_DOCS)
DOC_META = tuple(k for k in FIELDS[TABLE_DOCS] if k != "body_gz_b64")      # the body: by its SQL hash (R4)
BODY_NOW = "body_sha256_now"
MANIFEST_FIELDS = ("edgar_run",) + tuple(k for k in FIELDS[TABLE_RUNS] if k != "manifest_sha256")
STAMP_SQL = "'%Y-%m-%dT%H:%M:%E6SZ'"


def manifest_sha(row: Dict[str, Any]) -> str:
    return rc.sha_text(json.dumps([rc._norm(row.get(k)) for k in MANIFEST_FIELDS], separators=(",", ":")))


class Stop(RuntimeError):
    """A condition this script does not continue past."""


def _out(msg: str) -> None:
    print(f"[research-edgar] {msg}", flush=True)


def enabled() -> bool:
    return rh._env("TFB_RESEARCH_EDGAR", "on").lower() not in ("off", "0", "false", "no")


def check_conventions(path: Path = CONVENTIONS_PATH) -> None:
    try:
        got = rc.sha_bytes(path.read_bytes())
    except OSError:
        raise Stop("the catalyst conventions are missing") from None
    if got != CONVENTIONS_SHA256:
        raise Stop("the catalyst conventions are not the frozen 1.0.0")


def load_calendar(path: Path = CALENDAR_PATH) -> Dict[str, Any]:
    """The versioned closure calendar, by its pin: {version, closed (ISO days), through}."""
    try:
        raw = path.read_bytes()
    except OSError:
        raise Stop("the EDGAR closure calendar is missing") from None
    if rc.sha_bytes(raw) != CALENDAR_SHA256:
        raise Stop("the EDGAR closure calendar is not the pinned version")
    doc = json.loads(raw.decode("utf-8"))
    closed = set(doc["closed"])
    if not all(_DATE.fullmatch(d) for d in closed):
        raise Stop("the EDGAR closure calendar has a day that is not YYYY-MM-DD")
    return {"version": doc["version"], "closed": closed, "through": doc["covers"]["through"]}


def user_agent() -> str:
    ua = (rh._env("TFB_SEC_USER_AGENT") or "").strip()
    if not re.search(r"\S+@\S+\.\S+", ua) or len(ua) > 200 or any(c in ua for c in "\r\n"):
        raise Stop("TFB_SEC_USER_AGENT must declare a contact (name and e-mail) before the SEC is read")
    return ua


def _gz64(b: bytes) -> str:
    return base64.b64encode(gzip.compress(b, mtime=0)).decode("ascii")


# --------------------------------------------------------------------------- fetching
def _retry_after(values: Sequence[str], now_fn: Callable[[], _dt.datetime]) -> Optional[float]:
    """Seconds asked by ONE Retry-After (delta-seconds or an HTTP date), or None."""
    if len(values) != 1:
        return None
    v = str(values[0]).strip()
    if re.fullmatch(r"[0-9]+", v):                      # R6: any length; leading zeros mean nothing
        n = v.lstrip("0") or "0"
        return float(int(n)) if len(n) <= 9 else 1e12
    try:
        when = email.utils.parsedate_to_datetime(v)
    except (TypeError, ValueError, IndexError):
        return None
    if when is None or when.tzinfo is None:
        return None
    return max(0.0, (when - now_fn().astimezone(UTC)).total_seconds())


def _tokens(fields: Sequence[Tuple[str, str]], name: str) -> List[str]:
    """Every coding of every header of that name; an empty token (\"chunked,\") is kept as \"\" and so refused."""
    return [t.strip().lower() for k, v in fields if k == name for t in v.split(",")]


def fetch(url: str, ua: str, opener: Callable[..., Any], now_fn: Callable[[], _dt.datetime]) -> Dict[str, Any]:
    """One GET, accepted only when its completeness is proven (E8): identity - exactly one Content-Length equal to the
    bytes read and no Transfer-Encoding; gzip - one whole member (CRC-32 and length checked, nothing after it) and
    EITHER exactly one matching Content-Length and no Transfer-Encoding OR one chunked transfer that completed (the
    HTTP layer raises on a missing last chunk) and no Content-Length. Any other coding, a duplicated or conflicting
    framing header, a Content-Range, or a non-200 is refused. An HTTP error is a status with its Retry-After.
    {http, body (decoded), ok, retrieved_at, retry_after}."""
    req = urllib.request.Request(url, headers={"User-Agent": ua, "Accept-Encoding": "gzip"})
    http, body, ok, at, retry = None, b"", False, None, None
    try:
        with opener(req, 120) as resp:
            http = getattr(resp, "status", None)
            fields = [(k.lower(), str(v).strip()) for k, v in (getattr(resp, "headers", None) or {}).items()]
            retry = _retry_after([v for k, v in fields if k == "retry-after"], now_fn)
            lengths = [v for k, v in fields if k == "content-length"]
            codings = _tokens(fields, "transfer-encoding")
            encodings = [e for e in _tokens(fields, "content-encoding") if e != "identity"]
            partial = any(k == "content-range" for k, _ in fields)
            try:
                raw = resp.read(MAX_WIRE + 1)
            except IncompleteRead:
                raw, partial = b"", True
            at = rc._stamp(now_fn())
            by_length = lengths == [str(len(raw))] and not codings
            # R6: the HTTP layer must itself have decoded the chunks (http.client sets .chunked only then)
            by_chunks = codings == ["chunked"] and not lengths and getattr(resp, "chunked", None) is True
            if http == 200 and not partial and len(raw) <= MAX_WIRE:
                if not encodings:
                    ok, body = by_length, raw
                elif encodings == ["gzip"] and (by_length or by_chunks):
                    d = zlib.decompressobj(16 + zlib.MAX_WBITS)
                    out = d.decompress(raw, MAX_BODY + 1)
                    ok = d.eof and not d.unused_data and not d.unconsumed_tail and len(out) <= MAX_BODY
                    body = out
    except urllib.error.HTTPError as exc:            # R6: a status, not a transport failure
        http, ok, at = exc.code, False, rc._stamp(now_fn())
        heads = getattr(exc, "headers", None)
        got = heads.get_all("Retry-After") if heads is not None and hasattr(heads, "get_all") else None
        retry = _retry_after(list(got or []), now_fn)
        try:
            exc.close()
        except Exception:  # noqa: BLE001
            pass
    except Exception:  # noqa: BLE001 - the status only
        ok = False
    return {"http": http, "body": body if ok else b"", "ok": ok, "retrieved_at": at or rc._stamp(now_fn()),
            "retry_after": retry}


# --------------------------------------------------------------------------- indexes
def gunzip(raw: bytes) -> Optional[bytes]:
    """One whole gzip member and nothing after it, or None."""
    try:
        d = zlib.decompressobj(16 + zlib.MAX_WBITS)
        out = d.decompress(raw, MAX_BODY + 1)
    except zlib.error:
        return None
    return out if d.eof and not d.unused_data and not d.unconsumed_tail and len(out) <= MAX_BODY else None


def quarter(day: _dt.date) -> int:
    return (day.month - 1) // 3 + 1


def _ldr(text: str) -> Optional[str]:
    """The index's one Last Data Received date; none when the line is missing, repeated or malformed (R3)."""
    if len(re.findall(r"^Last Data Received:", text, re.M)) != 1:
        return None
    m = re.search(r"^Last Data Received:\s+([A-Z][a-z]{2,8}) ([0-9]{1,2}), ([0-9]{4})\s*$", text, re.M)
    if not m or m.group(1) not in _MONTHS:
        return None
    try:
        return _dt.date(int(m.group(3)), _MONTHS[m.group(1)], int(m.group(2))).isoformat()
    except ValueError:
        return None


def _real_date(yyyymmdd: str) -> bool:
    try:
        _dt.date(int(yyyymmdd[:4]), int(yyyymmdd[4:6]), int(yyyymmdd[6:8]))
        return len(yyyymmdd) == 8 and yyyymmdd.isdigit()
    except ValueError:
        return False


def parse_index(body: bytes, day: Optional[_dt.date]) -> Dict[str, Any]:
    """A master index read whole: {rows: [(cik, name, form, date, accession)], last_data, complete, why}. Complete
    only when the column line and the rule follow the header, every row after them has five fields, a numeric CIK,
    a real calendar date (the day itself for a daily index; never after Last Data Received for a full index) and a
    file name that names its own CIK and an accession."""
    try:
        text = body.decode("latin-1")
    except Exception:  # noqa: BLE001
        return {"rows": [], "last_data": None, "complete": False, "why": "not text"}
    lines = text.splitlines()
    try:
        at = lines.index("CIK|Company Name|Form Type|Date Filed|Filename")
    except ValueError:
        try:
            at = lines.index("CIK|Company Name|Form Type|Date Filed|File Name")
        except ValueError:
            return {"rows": [], "last_data": _ldr(text), "complete": False, "why": "no column line"}
    if at + 1 >= len(lines) or not re.fullmatch(r"-{20,}", lines[at + 1].strip()):
        return {"rows": [], "last_data": _ldr(text), "complete": False, "why": "no rule under the column line"}
    rows, why = [], None
    want = day.strftime("%Y%m%d") if day else None
    last = _ldr(text)
    cutoff = last.replace("-", "") if last else None
    for line in lines[at + 2:]:
        if not line.strip():
            continue
        p = line.split("|")
        m = _FILE.fullmatch(p[4]) if len(p) == 5 else None
        date = p[3].replace("-", "") if len(p) == 5 and re.fullmatch(r"[0-9]{8}|[0-9]{4}-[0-9]{2}-[0-9]{2}", p[3]) \
            else ""
        if not m or not p[0].isdigit() or not date or not _real_date(date) or m.group(1) != p[0] \
                or (want and date != want):
            why = "a row that is not an index row"
            break
        if want is None and cutoff and date > cutoff:
            why = "a row dated after the index's Last Data Received"
            break
        form = p[2].strip()                         # R3: padding is removed explicitly; a blank form is no row
        if not form:
            why = "a row without a form"
            break
        rows.append((p[0], p[1], form, date, m.group(2)))
    complete = why is None and bool(rows) and last is not None and (day is None or last == day.isoformat())
    if why is None and not complete:
        why = "an empty index" if not rows else "the index does not name its day"
    return {"rows": rows, "last_data": last, "complete": complete, "why": why}


def _cik(c: str) -> str:
    return c.lstrip("0") or "0"


def pairs_json(pairs: Set[Tuple[str, str]]) -> str:
    return json.dumps(sorted([[c, f] for c, f in pairs], key=lambda x: (int(x[0]), x[1])), separators=(",", ":"))


def grouped(rows: Sequence[Tuple[str, str, str, str, str]]) -> Dict[str, Dict[str, Any]]:
    """accession -> {pairs, forms, ciks, dates} over every row of the accession, whatever its form."""
    group: Dict[str, Dict[str, Any]] = {}
    for cik, _name, form, date, acc in rows:
        e = group.setdefault(acc, {"pairs": set(), "forms": set(), "ciks": set(), "dates": set()})
        e["pairs"].add((_cik(cik), form))
        e["forms"].add(form)
        e["ciks"].add(_cik(cik))
        e["dates"].add(date)
    return group


def _finish(e: Dict[str, Any], day: Optional[str]) -> Dict[str, Any]:
    e["date"] = day if day is not None else min(e["dates"])
    e["form"] = next(iter(e["forms"])) if len(e["forms"]) == 1 else None
    return e


def selected(rows: Sequence[Tuple[str, str, str, str, str]], day: Optional[str] = None) -> Dict[str, Dict[str, Any]]:
    """accession -> {pairs, forms, ciks, dates, date, form} for every accession with at least one frozen form; every
    row of the accession counts (several CIKs, several forms - a combined filing). With `day`, only accessions listed
    on that day. No form is chosen for an accession listed under several: the header must confirm each pair (R3)."""
    return {acc: _finish(e, day) for acc, e in grouped(rows).items()
            if e["forms"] & FORMS and (day is None or day in e["dates"])}


def reconcile(daily: Dict[str, Dict[str, Any]], full: Optional[Dict[str, Dict[str, Any]]],
              day: str) -> Tuple[Dict[str, Dict[str, Any]], Set[str], Set[str], Set[str]]:
    """R3: the scope is decided across BOTH indexes first - an accession is in scope when either index lists it under
    a frozen form - and then every pair either index lists for it is kept (a companion form such as SC 13E3 listed by
    one index only is not lost). Returns (entries, only_full, only_daily, mismatched); `full` None = not covering."""
    # an accession the daily index lists is checked against EVERY date the quarterly index gives it (a second date
    # is a conflict, and its forms count for scope); others only when the quarterly index lists them on the day
    full_day = {a: e for a, e in (full or {}).items() if day in e["dates"] or a in daily}
    scope = {a for a, e in daily.items() if e["forms"] & FORMS} | {a for a, e in full_day.items() if e["forms"] & FORMS}
    out: Dict[str, Dict[str, Any]] = {}
    for a in scope:
        parts = [e for e in (daily.get(a), full_day.get(a)) if e is not None]
        e = {"pairs": set(), "forms": set(), "ciks": set(), "dates": set()}
        for p in parts:
            for k in ("pairs", "forms", "ciks", "dates"):
                e[k] |= p[k]
        e["source"] = "daily" if a in daily else "full"
        out[a] = _finish(e, day)
    if full is None:
        return out, set(), set(), set()
    only_full = {a for a in scope if a not in daily}
    only_daily = {a for a in scope if a not in full_day or day not in full_day[a]["dates"]}
    mismatched = {a for a in scope if a in daily and a in full_day and daily[a]["pairs"] != full_day[a]["pairs"]}
    return out, only_full, only_daily, mismatched


def _pairs(entry: Dict[str, Any]) -> Set[Tuple[str, str]]:
    if "pairs" in entry:
        return set(entry["pairs"])
    return {(_cik(c), entry["form"]) for c in entry["ciks"]}


# --------------------------------------------------------------------------- submissions
def _norm_title(text: str) -> str:
    return " ".join(re.sub(r"[^a-z0-9]+", " ", text.replace("\u2019", "'").lower()).split())


def item_number(text: str) -> Optional[str]:
    """The official item number of an ITEM INFORMATION description (or a number given as such), else None."""
    t = text.strip()
    if re.fullmatch(r"[0-9]\.[0-9]{2}", t):
        return t
    n = _norm_title(t)
    for num, title in ITEM_TITLES:
        if n.startswith(title):
            return num
    return None


def _lines(block: str) -> List[str]:
    return [ln.rstrip("\r") for ln in block.split("\n")]


def _tagged_fields(block: str) -> Dict[str, List[str]]:
    out: Dict[str, List[str]] = {}
    for ln in _lines(block):
        m = _TAGLINE.fullmatch(ln)
        if m:
            out.setdefault(m.group(1), []).append(m.group(2).strip())
    return out


def _party(role: str, cik: List[str], name: List[str], form: List[str]) -> Dict[str, Any]:
    if len(cik) != 1 or not cik[0].isdigit() or len(name) > 1 or len(form) > 1:
        raise ValueError("a party without one CIK")
    return {"role": role, "cik": _cik(cik[0]), "name": name[0] if name else None, "form": form[0] if form else None}


def parse_header(header: str) -> Dict[str, Any]:
    """Either header layout EDGAR serves (R1): {layout, fields, parties} with the tagged names (ACCESSION-NUMBER, TYPE,
    PUBLIC-DOCUMENT-COUNT, PERIOD, ITEMS, FILING-DATE, DATE-OF-FILING-DATE-CHANGE, ACCEPTANCE-DATETIME), or {why}."""
    lines = _lines(header)
    tagged = any(ln.startswith("<ACCESSION-NUMBER>") for ln in lines)
    colon = any(ln.startswith("ACCESSION NUMBER:") for ln in lines)
    if tagged == colon:
        return {"why": "the header layout is not recognised"}
    try:
        if tagged:
            if any(ln.strip() and not ln.startswith("<") for ln in lines):     # R1: no colon field in a tagged one
                raise ValueError("a colon field in a tagged header")
            parties = []
            for m in re.finditer(r"<(FILER|FILED-BY|SUBJECT-COMPANY)>(.*?)</\1>", header, re.S):
                company = re.findall(r"<COMPANY-DATA>(.*?)</COMPANY-DATA>", m.group(2), re.S)
                values = re.findall(r"<FILING-VALUES>(.*?)</FILING-VALUES>", m.group(2), re.S)
                if len(company) != 1 or len(values) > 1:
                    raise ValueError("a party without one COMPANY-DATA section")
                c, v = _tagged_fields(company[0]), _tagged_fields(values[0]) if values else {}
                parties.append(_party(PARTY_ROLES[m.group(1)], c.get("CIK", []), c.get("CONFORMED-NAME", []),
                                      v.get("FORM-TYPE", [])))         # R1: a form only from FILING-VALUES
            top = re.sub(r"<([A-Z][A-Z0-9-]*)>\r?\n(?:(?!<\1>).)*?</\1>", "", header, flags=re.S)
            return {"layout": "tagged", "fields": _tagged_fields(top), "parties": parties}
        fields: Dict[str, List[str]] = {}
        parties, block, role = [], [], None

        def close() -> None:
            if role is not None:                      # each value belongs to its own section (R1)
                kv: Dict[Tuple[Optional[str], str], List[str]] = {}
                section: Optional[str] = None
                sections: List[str] = []
                for ln in block:
                    depth = len(ln) - len(ln.lstrip("\t "))
                    k, sep, v = ln.strip().partition(":")
                    if not sep:
                        raise ValueError("a party line that is not KEY: value")
                    if depth == 1 and not v.strip():
                        section = k.strip()
                        sections.append(section)
                        continue
                    kv.setdefault((section, k.strip()), []).append(v.strip())
                if sections.count("COMPANY DATA") != 1 or sections.count("FILING VALUES") > 1:
                    raise ValueError("a party without one COMPANY DATA section")      # same rule as tagged (R1)
                parties.append(_party(role, kv.get(("COMPANY DATA", "CENTRAL INDEX KEY"), []),
                                      kv.get(("COMPANY DATA", "COMPANY CONFORMED NAME"), []),
                                      kv.get(("FILING VALUES", "FORM TYPE"), [])))
        in_block = False
        for ln in lines:
            if not ln.strip():
                continue
            if ln[0] in " \t":
                if not in_block:
                    raise ValueError("an indented line outside a block")
                block.append(ln)
                continue
            if ln.startswith("<"):
                m = _TAGLINE.fullmatch(ln)
                if m and m.group(1) not in ("SEC-HEADER", "ACCEPTANCE-DATETIME"):
                    raise ValueError("a tagged field in a colon header")        # R1: no mixed semantic fields
                if m:
                    fields.setdefault(m.group(1), []).append(m.group(2).strip())
                continue
            k, sep, v = ln.partition(":")
            if not sep:
                raise ValueError("a header line that is not KEY: value")
            k, v = k.strip(), v.strip()
            if not v:                                     # a block opens: FILER:, FILED BY:, SUBJECT COMPANY:, ...
                close()
                role, block, in_block = PARTY_ROLES.get(k), [], True
                continue
            close()
            role, block, in_block = None, [], False
            if k in COLON_FIELDS:
                fields.setdefault(COLON_FIELDS[k], []).append(v)
        close()
        return {"layout": "colon", "fields": fields, "parties": parties}
    except ValueError as exc:
        return {"why": str(exc)}


def _documents(text: str, pos: int) -> Tuple[Optional[List[Dict[str, Any]]], Optional[str]]:
    """The <DOCUMENT> blocks from `pos` to </SEC-DOCUMENT>, strictly in balance (R2)."""
    docs: List[Dict[str, Any]] = []
    ws = re.compile(r"[ \t\r\n]*")
    while True:
        pos = ws.match(text, pos).end()
        if text.startswith("</SEC-DOCUMENT>", pos):     # the caller proved it is the last thing in the text
            return docs, None
        if not text.startswith("<DOCUMENT>", pos):
            return None, "a document block is not whole"
        t = text.find("<TEXT>", pos)
        nxt = text.find("<DOCUMENT>", pos + len("<DOCUMENT>"))
        close = text.find("</DOCUMENT>", pos)
        if t < 0 or (0 <= nxt < t) or (0 <= close < t):
            return None, "a document without its text"
        e = text.find("</TEXT>", t)
        after = re.compile(r"[ \t\r\n]*</DOCUMENT>").match(text, e + len("</TEXT>")) if e >= 0 else None
        if after is None:
            return None, "a document block is not whole"
        meta: Dict[str, List[str]] = {}
        for ln in _lines(text[pos + len("<DOCUMENT>"):t]):
            if not ln.strip():
                continue
            m = _TAGLINE.fullmatch(ln)
            if not m:
                return None, "a document's metadata is not one tag per line"
            meta.setdefault(m.group(1), []).append(m.group(2).strip())
        if any(len(meta.get(k, [])) != 1 or not meta[k][0] for k in ("TYPE", "SEQUENCE", "FILENAME")) \
                or len(meta.get("DESCRIPTION", [])) > 1:
            return None, "a document without exactly one TYPE, SEQUENCE and FILENAME"
        one = {k: (meta[k][0] if meta.get(k) else None) for k in ("TYPE", "SEQUENCE", "FILENAME", "DESCRIPTION")}
        body = text[t + len("<TEXT>"):e]
        if any(mark in body for mark in MARKUP):                # R2: no nested document or envelope as text
            return None, "a document's text holds submission markup"
        docs.append(dict(one, raw=body.encode("latin-1")))
        pos = after.end()


def parse_submission(body: bytes) -> Dict[str, Any]:
    """The complete submission read: {header, layout, fields, parties, documents} or {why}. Nothing is taken from the
    documents' own text."""
    text = body.decode("latin-1")
    s = text.strip()
    if not (s.startswith("<SEC-DOCUMENT>") and s.endswith("</SEC-DOCUMENT>")):
        return {"why": "not a whole EDGAR submission"}
    if text.count("<SEC-DOCUMENT>") != 1 or text.count("</SEC-DOCUMENT>") != 1:     # R2: one envelope only
        return {"why": "not one EDGAR submission envelope"}
    if text.count("<SEC-HEADER>") != 1 or text.count("</SEC-HEADER>") != 1:
        return {"why": "no single SEC header"}
    h0, h1 = text.index("<SEC-HEADER>"), text.index("</SEC-HEADER>") + len("</SEC-HEADER>")
    first = text.find("\n", text.index("<SEC-DOCUMENT>"))
    if h1 < h0 or first < 0 or text[first:h0].strip():
        return {"why": "the SEC header does not open the submission"}
    header = text[h0:h1]
    head = parse_header(header)
    if head.get("why"):
        return {"why": head["why"]}
    docs, why = _documents(text, h1)
    if why:
        return {"why": why}
    return dict(head, header=header, documents=docs)


def _xml_canon(raw: bytes) -> Optional[str]:
    """Canonical XML (C14N 2.0, text stripped) of an XML document, an EDGAR <XML> wrapper removed; None for anything
    that is not plain, DTD-free XML."""
    try:
        t = raw.decode("utf-8").strip()
    except UnicodeDecodeError:
        return None
    if t.startswith("<XML>") and t.endswith("</XML>"):
        t = t[len("<XML>"):-len("</XML>")].strip()
    if not t or re.search(r"<!(DOCTYPE|ENTITY)", t, re.I):
        return None
    try:
        out = ET.canonicalize(xml_data=t.encode("utf-8"), strip_text=True)
    except Exception:  # noqa: BLE001 - not well-formed: the raw block decides
        return None
    return out or None


def content_sha(filename: Optional[str], raw: bytes) -> Tuple[str, str]:
    """(encoding, content SHA): visible text for HTML, whitespace-collapsed text for plain text, C14N for XML, the
    raw block otherwise - and the raw block whenever that form is empty or cannot be built, so two different files
    never share one content hash and a material edit always shows (R2)."""
    uu = raw.lstrip()[:6] == b"begin " or raw.lstrip()[:6] == b"<PDF>\n"
    name = (filename or "").lower()
    if not uu:
        if name.endswith((".htm", ".html")):
            visible = rn.plain_text(raw.decode("latin-1"))[0]
            if visible.strip():
                return "text", rc.sha_text(CANON + "|html|" + " ".join(visible.split()))
        elif name.endswith(".txt"):
            words = " ".join(raw.decode("latin-1").split())
            if words:
                return "text", rc.sha_text(CANON + "|text|" + words)
        elif name.endswith(".xml"):
            canon = _xml_canon(raw)
            if canon:
                return "text", rc.sha_text(CANON + "|xml|" + canon)
    return ("uuencoded" if uu else "text"), rc.sha_text("raw|" + rc.sha_bytes(raw))


def _acceptance(raw: Optional[str]) -> Optional[_dt.datetime]:
    if not re.fullmatch(r"[0-9]{14}", raw or ""):
        return None
    try:
        return _dt.datetime.strptime(raw, "%Y%m%d%H%M%S").replace(tzinfo=EDGAR_TZ).astimezone(UTC)
    except ValueError:
        return None


def verify(acc: str, entry: Dict[str, Any], sub: Dict[str, Any]) -> Optional[str]:
    """E4: the submission's own header and inventory confirm the listing."""
    f = sub["fields"]
    one = lambda k: f[k][0] if len(f.get(k, [])) == 1 else None  # noqa: E731
    if one("ACCESSION-NUMBER") != acc:
        return "the header names another accession"
    pairs = _pairs(entry)
    form = one("TYPE")
    if not form or form not in {fm for _, fm in pairs}:
        return "the header names another form"
    if one("FILING-DATE") != entry["date"]:
        return "the header names another filing date"
    if _acceptance(one("ACCEPTANCE-DATETIME")) is None:
        return "the header gives no valid acceptance time"
    named = {(p["cik"], p["form"] or form) for p in sub["parties"]}
    if not pairs <= named:
        return "the header does not name every CIK the index lists, under its form"
    count = one("PUBLIC-DOCUMENT-COUNT")
    docs = sub["documents"]
    if not re.fullmatch(r"[0-9]{1,6}", count or "") or int(count) != len(docs):
        return "the documents do not number PUBLIC-DOCUMENT-COUNT"
    if not docs:
        return "the submission has no documents"
    if len({d["FILENAME"] for d in docs}) != len(docs) or len({d["SEQUENCE"] for d in docs}) != len(docs):
        return "two documents share a FILENAME or a SEQUENCE"
    if (docs[0]["TYPE"] or "").upper() != form.upper():
        return "the first document is not the primary document of the submission's type"
    if not docs[0]["raw"].strip():
        return "the primary document is blank"
    if any(_kept_class(d["TYPE"], form, d["SEQUENCE"]) and not d["raw"].strip() for d in docs):
        return "a substantive document is blank"
    return None


def _kept_class(doc_type: str, form: str, seq: str) -> bool:
    t = doc_type.upper()
    if t.startswith("EX-101") or t in ("GRAPHIC", "XML", "ZIP", "JSON", "EXCEL", "PDF") and seq != "1":
        return False
    return t.startswith("EX-") or t == form.upper() or seq == "1"


def filing_rows(acc: str, entry: Dict[str, Any], got: Dict[str, Any], log: List[Dict[str, Any]], first_seen: str,
                now_fn: Callable[[], _dt.datetime]) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    """The filing row and its document rows (complete or incomplete), or a failed row and no documents. Nothing in a
    submission aborts the sweep: whatever cannot be read is a failed row with its reason (R2)."""
    pairs = _pairs(entry)
    forms = sorted({fm for _, fm in pairs})
    base = {"accession": acc, "revision_id": None, "index_date": _iso(entry["date"]),
            "index_form": entry.get("form") or "|".join(forms),
            "index_ciks": json.dumps(sorted({c for c, _ in pairs}, key=int)), "index_pairs": pairs_json(pairs),
            "source": entry.get("source", "daily"), "status": "failed", "reason": None, "http": got["http"],
            "attempts": len(log), "attempt_log": json.dumps(log, separators=(",", ":")), "form": None,
            "header_layout": None, "parties": None, "items": None, "priority_items": None, "period": None,
            "published_at": None, "filing_date_change": None, "acceptance_raw": None, "accepted_at": None,
            "publicly_available_at": None, "first_seen_at": first_seen, "retrieved_at": got["retrieved_at"],
            "verified_at": None, "public_document_count": None, "documents": None, "kept": None, "listed_only": None,
            "over_cap": None, "submission_sha256": None, "submission_bytes": None, "header_gz_b64": None,
            "documents_run": None, "parser_version": PARSER_VERSION}
    if not got["ok"]:
        return dict(base, reason="not a complete HTTP 200"), []
    try:                                  # R2: parsing, verification, canonical forms and the inventory - all here
        sub = parse_submission(got["body"])
        why = sub.get("why") or verify(acc, entry, sub)
        if not why:
            return _read_rows(acc, base, sub, got, now_fn)
    except Exception as exc:  # noqa: BLE001 - one unreadable submission never stops the sweep
        why = f"the submission could not be read ({type(exc).__name__})"
    return dict(base, reason=why, submission_sha256=rc.sha_bytes(got["body"]),
                submission_bytes=len(got["body"])), []


def _read_rows(acc: str, base: Dict[str, Any], sub: Dict[str, Any], got: Dict[str, Any],
               now_fn: Callable[[], _dt.datetime]) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    f = sub["fields"]
    form = f["TYPE"][0]
    docs, inventory, over = [], [], 0
    for d in sub["documents"]:
        enc, csha = content_sha(d["FILENAME"], d["raw"])
        keep = _kept_class(d["TYPE"], form, d["SEQUENCE"] or "")
        disp = "listed" if not keep else ("over_cap" if len(d["raw"]) > MAX_DOC else "kept")
        over += disp == "over_cap"
        docs.append({"accession": acc, "sequence": d["SEQUENCE"], "filename": d["FILENAME"], "doc_type": d["TYPE"],
                     "description": d["DESCRIPTION"], "disposition": disp, "encoding": enc, "raw_bytes": len(d["raw"]),
                     "raw_sha256": rc.sha_bytes(d["raw"]), "content_sha256": csha,
                     "body_gz_b64": _gz64(d["raw"]) if disp == "kept" else None})
        docs[-1]["body_sha256"] = rc.sha_text(docs[-1]["body_gz_b64"]) if docs[-1]["body_gz_b64"] else None
        inventory.append([d["SEQUENCE"], d["FILENAME"], d["TYPE"], disp, csha])
    header = sub["header"]
    revision = rc.sha_text(json.dumps([" ".join(header.split()), inventory], separators=(",", ":")))
    for d in docs:
        d["revision_id"] = revision
    raw_acc = f["ACCEPTANCE-DATETIME"][0]
    items = [{"item": item_number(v), "text": None if re.fullmatch(r"[0-9]\.[0-9]{2}", v) else v}
             for v in f.get("ITEMS", [])]
    numbers = {i["item"] for i in items if i["item"]}
    row = dict(base, revision_id=revision, status="incomplete" if over else "complete",
               reason=f"{over} kept-class document(s) over the cap" if over else None, form=form,
               header_layout=sub["layout"], parties=json.dumps(sub["parties"], separators=(",", ":")),
               items=json.dumps(items, separators=(",", ":")),
               priority_items=json.dumps([i for i in PRIORITY_ITEMS if i in numbers]),
               period=(f.get("PERIOD") or [None])[0], published_at=_iso(f["FILING-DATE"][0]),
               filing_date_change=(f.get("DATE-OF-FILING-DATE-CHANGE") or [None])[0], acceptance_raw=raw_acc,
               accepted_at=rc._stamp(_acceptance(raw_acc)), verified_at=rc._stamp(now_fn()),
               public_document_count=int(f["PUBLIC-DOCUMENT-COUNT"][0]), documents=len(docs),
               kept=sum(d["disposition"] == "kept" for d in docs),
               listed_only=sum(d["disposition"] == "listed" for d in docs), over_cap=over,
               submission_sha256=rc.sha_bytes(got["body"]), submission_bytes=len(got["body"]), header_gz_b64=_gz64(
                   header.encode("latin-1")))
    return row, docs


def _iso(yyyymmdd: str) -> str:
    return f"{yyyymmdd[:4]}-{yyyymmdd[4:6]}-{yyyymmdd[6:]}"


# --------------------------------------------------------------------------- committed state
def weekdays(end: _dt.date, n: int) -> List[_dt.date]:
    out, d = [], end
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d -= _dt.timedelta(days=1)
    return sorted(out)


def _t(project: str, dataset: str, name: str) -> str:
    return f"`{project}.{dataset}.{name}`"


def sql_state(project: str, dataset: str, dates: Sequence[str]) -> str:
    """For exactly these days: final or closed day rows (with the origins of the filings they reused) and every filing
    row (status, binding, revision, documents' run, first sighting), each with its run - all verified before they are
    trusted."""
    if not dates or any(not _DATE.fullmatch(d) for d in dates):
        raise Stop("a read this script does not make")
    days = ", ".join(f"DATE '{d}'" for d in sorted(set(dates)))
    t = lambda n: _t(project, dataset, n)  # noqa: E731
    return (f"SELECT 'day' AS kind, CAST(x.index_date AS STRING) AS k, x.edgar_run AS run, "
            f"x.filing_origins AS origins, x.final AS final, x.closed AS closed, x.calendar_version AS cal, "
            f"CAST(NULL AS STRING) AS status, CAST(NULL AS STRING) AS pairs, "
            f"CAST(NULL AS STRING) AS index_date, CAST(NULL AS STRING) AS revision, "
            f"CAST(NULL AS STRING) AS docs_run, CAST(NULL AS STRING) AS seen "
            f"FROM {t(TABLE_DAYS)} AS x JOIN {t(TABLE_RUNS)} AS r USING (edgar_run) "
            f"WHERE x.index_date IN ({days}) AND (x.final OR x.closed) UNION ALL "
            f"SELECT 'filing', x.accession, x.edgar_run, CAST(NULL AS STRING), CAST(NULL AS BOOL), "
            f"CAST(NULL AS BOOL), CAST(NULL AS STRING), x.status, x.index_pairs, "
            f"CAST(x.index_date AS STRING), x.revision_id, x.documents_run, "
            f"FORMAT_TIMESTAMP({STAMP_SQL}, x.first_seen_at, 'UTC') "
            f"FROM {t(TABLE_FILINGS)} AS x JOIN {t(TABLE_RUNS)} AS r USING (edgar_run) "
            f"WHERE x.index_date IN ({days})")


def sql_sightings(project: str, dataset: str, accessions: Sequence[str]) -> str:
    """R5: each run's earliest first_seen_at for these accessions on ANY filing date (failed and deferred rows
    included); a sighting counts only through a run that verifies."""
    if not accessions or any(not _ACC.fullmatch(a) for a in accessions):
        raise Stop("a read this script does not make")
    accs = ", ".join(f"'{a}'" for a in sorted(set(accessions)))
    return (f"SELECT x.accession AS k, x.edgar_run AS run, "
            f"FORMAT_TIMESTAMP({STAMP_SQL}, MIN(x.first_seen_at), 'UTC') AS seen "
            f"FROM {_t(project, dataset, TABLE_FILINGS)} AS x JOIN {_t(project, dataset, TABLE_RUNS)} AS r "
            f"USING (edgar_run) WHERE x.accession IN ({accs}) GROUP BY x.accession, x.edgar_run")


def sql_recent_runs(project: str, dataset: str, offset: int = 0) -> str:
    """Scheduled runs, newest first, one page at a time: the newest that verifies is the forward checkpoint (R7)."""
    if not isinstance(offset, int) or offset < 0:
        raise Stop("a read this script does not make")
    return (f"SELECT r.edgar_run AS run FROM {_t(project, dataset, TABLE_RUNS)} AS r "
            f"WHERE r.run_trigger = 'schedule' ORDER BY r.decided_at DESC, r.edgar_run DESC "
            f"LIMIT {RECENT_RUNS} OFFSET {offset}")


def sql_readback(project: str, dataset: str, table: str, run: str, fields: Optional[Sequence[str]] = None,
                 body_hash: bool = False) -> str:
    if not _RUN.fullmatch(run or "") or table not in SCHEMAS:
        raise Stop("a read this script does not make")

    def col(k: str) -> str:
        if k in DATES:
            return f"CAST(x.{k} AS STRING) AS {k}"
        if k in TIMESTAMPS:
            return f"FORMAT_TIMESTAMP({STAMP_SQL}, x.{k}, 'UTC') AS {k}"
        return f"x.{k}"
    cols = [col(k) for k in (fields or FIELDS[table])]
    if body_hash:                                       # R4: the stored payload's hash, computed where it is stored
        cols.append(f"LOWER(TO_HEX(SHA256(x.body_gz_b64))) AS {BODY_NOW}")
    return (f"SELECT x.edgar_run, {', '.join(cols)} "
            f"FROM `{project}.{dataset}.{table}` AS x WHERE x.edgar_run = '{run}'")


def _bodies_match(rows: Sequence[Dict[str, Any]]) -> bool:
    """Every document's stored payload hashes (in BigQuery) to its recorded body_sha256, NULL for NULL, and only a
    kept document has a body."""
    for r in rows:
        if BODY_NOW not in r or rc._norm(r.get(BODY_NOW)) != rc._norm(r.get("body_sha256")):
            return False
        if (r.get("body_sha256") is not None) != (r.get("disposition") == "kept"):
            return False
    return True


def verify_run(rq: Callable[[str], List[Dict[str, Any]]], project: str, dataset: str,
               run: str) -> Optional[Dict[str, Any]]:
    """The run row when the run is trusted: ONE run row, naming this run, whose manifest and report hashes match, this
    version's pins, and digests equal to its tables as read back now - documents through their metadata, and each
    payload through a hash computed in BigQuery (R4). None otherwise. A read that FAILS is raised: an outage is not
    damage."""
    if not _RUN.fullmatch(run or ""):
        return None
    man = rq(sql_readback(project, dataset, TABLE_RUNS, run))
    tables = {}
    if len(man) == 1:
        tables = {t: rq(sql_readback(project, dataset, t, run, DOC_META if t == TABLE_DOCS else None,
                                     body_hash=t == TABLE_DOCS)) for t in ORDER}
    try:
        if len(man) != 1:
            return None
        m = man[0]
        if m.get("edgar_run") != run or manifest_sha(m) != str(m.get("manifest_sha256")):
            return None
        if str(m.get("conventions_sha256")) != CONVENTIONS_SHA256:
            return None
        if rc.sha_text(str(m.get("report"))) != str(m.get("report_sha256")):
            return None
        digests = json.loads(str(m.get("digests")))
        for t in ORDER:
            fields = DOC_META if t == TABLE_DOCS else FIELDS[t]
            d = digests.get(t) or {}
            if any(r.get("edgar_run") != run for r in tables[t]):
                return None
            if str(d.get("rows")) != str(len(tables[t])) or d.get("sha256") != rc.rows_digest(tables[t], fields):
                return None
        if not _bodies_match(tables[TABLE_DOCS]):
            return None
        return m
    except (Stop, rc.Stop, ValueError, TypeError, KeyError, AttributeError):
        return None


def _trigger() -> str:
    ev = (rh._env("GITHUB_EVENT_NAME") or "").strip()
    return "schedule" if ev == "schedule" else ("dispatch" if ev == "workflow_dispatch" else "manual")


# --------------------------------------------------------------------------- the run
def _checkpoint(rq: Callable[[str], List[Dict[str, Any]]], project: str, dataset: str,
                trust: Callable[[str], Optional[Dict[str, Any]]]) -> Optional[Dict[str, Any]]:
    """R7: the newest scheduled run that verifies, searched page by page. None when no scheduled run exists yet. When
    scheduled runs exist and none within MAX_SEARCH verifies, the run stops: an empty backlog is never assumed."""
    offset, seen_any = 0, False
    while offset < MAX_SEARCH:
        page = rq(sql_recent_runs(project, dataset, offset))
        if not page:
            break
        seen_any = True
        for r in page:
            man = trust(str(r.get("run")))
            if man:
                return man
        offset += len(page)
    if seen_any:
        raise Stop("no scheduled run verifies within the search limit: the forward backlog is not assumed empty")
    return None


def _json_days(text: Any) -> List[_dt.date]:
    try:
        listed = json.loads(str(text)) if text is not None else []
    except ValueError:
        return []
    return sorted({_dt.date.fromisoformat(d) for d in listed if isinstance(d, str) and _DATE.fullmatch(d)})


def run(session: Any, project: str, dataset: str, location: str, ua: str, days: Sequence[_dt.date], *,
        opener: Callable[..., Any], sleep: Callable[[float], None], now_fn: Callable[[], _dt.datetime],
        write: bool, max_filings: Optional[int] = None, carry: bool = False) -> Dict[str, Any]:
    rq = lambda sql: cs.query_all(session, project, location, sql, label=QUERY_LABEL)  # noqa: E731
    started = now_fn().astimezone(UTC)
    calendar = load_calendar()
    if write:                                       # the first run creates the tables before it reads them
        for table in ORDER + (TABLE_RUNS,):
            asd.ensure_table(session, project, dataset, table, spec=_spec(table))
    trusted: Dict[str, Optional[Dict[str, Any]]] = {}

    def trust(run_: str) -> Optional[Dict[str, Any]]:
        if run_ not in trusted:
            try:
                trusted[run_] = verify_run(rq, project, dataset, run_)
            except Stop:
                raise
            except Exception as exc:  # noqa: BLE001 - an unreadable archive is not damage: stop, publish nothing
                raise Stop("the committed state cannot be read, so it is not verified: nothing is published") from exc
        return trusted[run_]

    days = sorted(set(days))
    outstanding: List[_dt.date] = []
    tried: Dict[str, Optional[str]] = {}
    forward_through: Optional[str] = None
    if write and carry:                             # R7: the forward backlog never ages out and is never reset
        man = _checkpoint(rq, project, dataset, trust)
        if man:
            prev_open = _json_days(man.get("open_days"))
            try:
                tried = {k: (v if isinstance(v, str) else None)
                         for k, v in json.loads(str(man.get("open_tried") or "{}")).items()}
            except (ValueError, AttributeError):
                tried = {}
            gap: List[_dt.date] = []
            through = man.get("forward_through")
            if isinstance(through, str) and _DATE.fullmatch(through) and days:
                d = _dt.date.fromisoformat(through) + _dt.timedelta(days=1)
                while d <= days[-1]:               # every weekday the schedule has not covered yet
                    if d.weekday() < 5:
                        gap.append(d)
                    d += _dt.timedelta(days=1)
            outstanding = sorted(set(prev_open) | set(gap))
        if days:
            prev = man.get("forward_through") if man else None
            forward_through = max([days[-1].isoformat()] + ([prev] if isinstance(prev, str) else []))
    backlog = [d for d in outstanding if d not in set(days)]
    # rotate by last attempt: never attempted first, then the least recently attempted, then the oldest day
    backlog.sort(key=lambda d: (tried.get(d.isoformat()) is not None, tried.get(d.isoformat()) or "", d))
    carried = backlog[:CARRY_MAX]
    todo = sorted(set(days) | set(carried))
    final_days: Set[str] = set()
    stored: Dict[str, List[Tuple[str, str, str, Optional[str], Optional[str]]]] = {}   # acc -> binding, run, docs
    owners: Dict[Tuple[str, str], str] = {}         # (acc, revision) -> the verified run holding its documents (R4)
    every: Dict[str, List[Tuple[str, str, str, Optional[str], Optional[str], str]]] = {}
    seen: Dict[str, str] = {}
    if write and todo:
        state = rq(sql_state(project, dataset, [d.isoformat() for d in todo]))
        for r in state:
            if r.get("kind") == "filing" and trust(str(r.get("run"))):
                acc = str(r.get("k"))
                if r.get("seen"):                   # R5: the earliest verified sighting, any status
                    seen[acc] = min(seen.get(acc, str(r["seen"])), str(r["seen"]))
                every.setdefault(acc, []).append((str(r.get("pairs")), str(r.get("index_date")), str(r.get("run")),
                                                  r.get("revision"), r.get("docs_run"), str(r.get("status"))))

        def holds(acc: str, e: Tuple[str, str, str, Optional[str], Optional[str], str]) -> bool:
            """R4: a row's documents are present - in its own run, or in a verified run that stored that revision."""
            if not e[4]:
                return True
            return bool(trust(str(e[4]))) and any(t[2] == e[4] and t[3] == e[3] and not t[4]
                                                  and t[5] in ("complete", "incomplete") for t in every[acc])
        for acc, lst in every.items():
            stored[acc] = [e[:5] for e in lst if e[5] == "complete" and holds(acc, e)]
            for e in lst:
                if e[3] and e[5] in ("complete", "incomplete") and holds(acc, e):
                    owners.setdefault((acc, str(e[3])), str(e[4] or e[2]))
        for r in state:
            if r.get("kind") != "day" or not trust(str(r.get("run"))):
                continue
            if rc._norm(r.get("final")) != "true":   # a closure recorded under this calendar version is done
                if rc._norm(r.get("closed")) == "true" and r.get("cal") == calendar["version"] \
                        and str(r.get("k")) in calendar["closed"]:
                    final_days.add(str(r.get("k")))
                continue
            try:
                origins = json.loads(r.get("origins") or "[]")
                ok = all(trust(str(o[1])) and any(e[2] == o[1] and e[3] == o[2] for e in every.get(str(o[0]), []))
                         for o in origins)
            except (ValueError, TypeError, IndexError, KeyError):
                ok = False
            if ok:                                  # R4: a final day stands only while its filings' runs verify
                final_days.add(str(r.get("k")))
    state_ = {"not_before": None, "calls": 0}

    def wait_turn() -> None:
        nb = state_["not_before"]
        if nb is None:
            return
        gap_s = (nb - now_fn().astimezone(UTC)).total_seconds()
        if gap_s > MAX_WAIT:
            raise Stop("the SEC asked for a pause longer than this run waits: nothing more is requested")
        if gap_s > 0:
            sleep(gap_s)

    def get(url: str) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
        got, log = {"ok": False, "http": None, "body": b"", "retrieved_at": rc._stamp(now_fn())}, []
        for n in range(1, ATTEMPTS + 1):
            wait_turn()
            got = fetch(url, ua, opener, now_fn)
            state_["calls"] += 1
            log.append({"attempt": n, "http": got["http"], "ok": got["ok"], "retrieved_at": got["retrieved_at"]})
            pause = got.get("retry_after")
            if got["http"] == 429 and pause is None:
                pause = COOLDOWN_429
            if pause is not None and not got["ok"]:  # R6: every later request waits, whatever its address
                until = now_fn().astimezone(UTC) + _dt.timedelta(seconds=min(pause, 1e9))
                state_["not_before"] = max(until, state_["not_before"] or until)
            sleep(PAUSE)
            if got["ok"] or got["http"] == 404:
                break
        return got, log

    full_cache: Dict[Tuple[int, int], Dict[str, Any]] = {}

    def full_index(day: _dt.date) -> Dict[str, Any]:
        key = (day.year, quarter(day))
        if key not in full_cache:
            got, log = get(FULL_URL.format(y=day.year, q=quarter(day)))
            body = gunzip(got["body"]) if got["ok"] else None          # master.gz is itself a gzip file
            parsed = parse_index(body, None) if body is not None else {"rows": [], "complete": False,
                                                                        "last_data": None, "why": "not read"}
            full_cache[key] = dict(parsed, sha=rc.sha_bytes(body) if body is not None else None,
                                   at=got["retrieved_at"], log=json.dumps(log, separators=(",", ":")),
                                   groups=grouped(parsed["rows"]))
        return full_cache[key]

    day_rows, filing_rows_, doc_rows = [], [], []
    collected_now: Dict[str, Tuple[str, str]] = {}
    revisions_now: Dict[Tuple[str, str], bool] = {}
    attempted: Set[str] = set()
    looked: Set[str] = set()
    budget = max_filings
    for day in todo:
        if day.isoformat() in final_days:
            continue
        attempted.add(day.isoformat())
        url = DAILY_URL.format(y=day.year, q=quarter(day), d=day.strftime("%Y%m%d"))
        if day.isoformat() in calendar["closed"]:   # R7: an official closure, never requested
            day_rows.append(_day_row(day, url, None, "closed", rc._stamp(now_fn()), "[]", calendar, closed=True))
            continue
        got, log = get(url)
        idx = parse_index(got["body"], day) if got["ok"] else {"rows": [], "complete": False, "last_data": None,
                                                               "why": "absent" if got["http"] == 404 else
                                                               "not a complete HTTP 200"}
        dgroups = grouped(idx["rows"]) if idx["complete"] else {}
        full = full_index(day)
        covering = bool(full.get("complete") and full.get("last_data") and full["last_data"] >= day.isoformat())
        sel, only_full, only_daily, mism = reconcile(dgroups, full["groups"] if covering else None,
                                                     day.strftime("%Y%m%d"))
        fresh = sorted(a for a in sel if a not in looked)
        if write and fresh:                         # R5: earlier verified sightings on any filing date
            looked.update(fresh)
            for i in range(0, len(fresh), 500):
                for r in rq(sql_sightings(project, dataset, fresh[i:i + 500])):
                    if r.get("seen") and trust(str(r.get("run"))):
                        k = str(r.get("k"))
                        seen[k] = min(seen.get(k, str(r["seen"])), str(r["seen"]))
        for a, e in sel.items():                    # R5: the earliest receipt of any index that listed it
            receipts = [got["retrieved_at"]] if a in dgroups else []
            if a in full["groups"] and full.get("complete"):     # R5: only an accepted quarterly index
                receipts.append(full["at"])
            e["seen"] = min(receipts)
            seen[a] = min(seen.get(a, e["seen"]), e["seen"])     # R5: every accepted listing, at once
        reconciled = covering and bool(idx["complete"])
        missing = len(only_full) if covering else None
        extra = len(only_daily) if covering else None
        mismatched = len(mism) if covering else None
        conflicts = sum(len(e["dates"]) > 1 for e in sel.values())     # dates of both indexes, joined
        done, origins = True, []
        for acc in sorted(sel):
            e = sel[acc]
            binding = (pairs_json(e["pairs"]), _iso(e["date"]))
            if collected_now.get(acc) == binding:
                continue
            prior = [s for s in stored.get(acc, []) if (s[0], s[1]) == binding]
            if prior:                               # R3: reused only for the same binding; R4: its runs are named
                origins.append([acc, prior[0][2], prior[0][3]])
                if prior[0][4]:
                    origins.append([acc, prior[0][4], prior[0][3]])
                continue
            first = min(e["seen"], seen.get(acc, e["seen"]))   # R5: the earliest verified sighting survives
            if budget is not None and budget <= 0:  # R5: a deferred filing keeps its sighting as a row
                frow, _ = filing_rows(acc, e, {"ok": False, "http": None, "body": b"", "retrieved_at": None},
                                      [], first, now_fn)       # no request was made: no retrieval time
                filing_rows_.append(dict(frow, status="deferred", reason="deferred by --max-filings"))
                done = False
                continue
            cik = sorted({c for c, _ in e["pairs"]}, key=int)[0]
            g, flog = get(SUB_URL.format(cik=cik, acc=acc.replace("-", ""), accession=acc))
            frow, docs = filing_rows(acc, e, g, flog, first, now_fn)
            if budget is not None:
                budget -= 1
            rev = frow.get("revision_id")
            owner = owners.get((acc, rev)) if rev else None
            if frow["status"] in ("complete", "incomplete") and owner is not None:
                # R4: a revision already stored (complete or not) - this attempt is new evidence, its documents are not
                frow["documents_run"] = owner
                origins.append([acc, owner, rev])
                docs = []
            elif rev and (acc, rev) in revisions_now:
                docs = []                           # stored once in this run already
            filing_rows_.append(frow)
            doc_rows.extend(docs)
            if rev and docs:
                revisions_now[(acc, rev)] = True
            if frow["status"] == "complete":
                collected_now[acc] = binding
            else:
                done = False
        collected = bool(idx["complete"]) and done
        final = bool(idx["complete"] and reconciled and not missing and not extra and not mismatched
                     and not conflicts and collected)
        day_rows.append(dict(_day_row(day, url, got["http"], "accepted" if idx["complete"] else
                                      (idx.get("why") or "not complete"), got["retrieved_at"],
                                      json.dumps(log, separators=(",", ":")), calendar),
                             body_sha256=rc.sha_bytes(got["body"]) if got["ok"] else None,
                             body_bytes=len(got["body"]) if got["ok"] else None,
                             body_gz_b64=_gz64(got["body"]) if got["ok"] else None,
                             last_data_received=idx.get("last_data"),
                             index_rows=len(idx["rows"]) if got["ok"] else None,
                             selected=len(sel) if idx["complete"] else None, index_complete=bool(idx["complete"]),
                             reconciled=reconciled, full_last_data=full.get("last_data"), full_sha256=full.get("sha"),
                             full_retrieved_at=full.get("at"), full_attempt_log=full.get("log"),
                             missing_in_daily=missing, extra_in_daily=extra, binding_mismatches=mismatched,
                             date_conflicts=conflicts if idx["complete"] else None,
                             filing_origins=json.dumps(sorted(origins), separators=(",", ":")) if origins else None,
                             collection_complete=collected, final=final))
    decided = now_fn().astimezone(UTC)                     # after the evidence
    stamp = rc._stamp(decided)
    done_days = {r["index_date"] for r in day_rows if r["final"] or r["closed"]} | final_days
    open_days = sorted(d.isoformat() for d in set(todo) | set(outstanding) if d.isoformat() not in done_days)
    open_tried = {d: (stamp if d in attempted else tried.get(d)) for d in open_days}
    report = {"days": len(day_rows), "final": sum(r["final"] for r in day_rows),
              "closed": sum(r["closed"] for r in day_rows), "carried": len(carried),
              "open_after": len(open_days), "index_complete": sum(r["index_complete"] for r in day_rows),
              "filings": {s: sum(f["status"] == s for f in filing_rows_)
                          for s in ("complete", "incomplete", "failed", "deferred")},
              "documents": {s: sum(d["disposition"] == s for d in doc_rows) for s in ("kept", "listed", "over_cap")},
              "requests": state_["calls"], "script_version": __version__}
    rows = {TABLE_DAYS: [dict(r, decided_at=stamp) for r in day_rows],
            TABLE_FILINGS: [dict(r, decided_at=stamp) for r in filing_rows_],
            TABLE_DOCS: [dict(r, decided_at=stamp) for r in doc_rows]}
    out = {"report": report, "rows": rows, "days": [d.isoformat() for d in todo], "open_days": open_days,
           "open_tried": open_tried, "forward_through": forward_through, "decided": decided, "stamp": stamp,
           "started": started}
    if write:
        out["edgar_run"] = publish(session, project, dataset, location, out)
    return out


def _day_row(day: _dt.date, url: str, http: Optional[int], outcome: str, at: str, log: str,
             calendar: Dict[str, Any], closed: bool = False) -> Dict[str, Any]:
    return {"index_date": day.isoformat(), "url": url, "http": http, "outcome": outcome, "retrieved_at": at,
            "attempt_log": log, "body_sha256": None, "body_bytes": None, "body_gz_b64": None,
            "last_data_received": None, "index_rows": None, "selected": None, "index_complete": False,
            "reconciled": False, "full_last_data": None, "full_sha256": None, "full_retrieved_at": None,
            "full_attempt_log": None, "missing_in_daily": None, "extra_in_daily": None, "binding_mismatches": None,
            "date_conflicts": None, "filing_origins": None, "collection_complete": False, "closed": closed,
            "calendar_version": calendar["version"], "final": False}


def _spec(table: str) -> Tuple[List[Dict[str, str]], Optional[str], List[str], str]:
    return SCHEMAS[table], PARTITION[table], CLUSTER[table] or [], f"Research catalyst EDGAR: {table}; append-only"


def publish(session: Any, project: str, dataset: str, location: str, res: Dict[str, Any]) -> str:
    stamp = res["stamp"]
    run_id_ = "ce-" + res["started"].strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    gh_run = rh._env("GITHUB_RUN_ID")
    rq = lambda sql: cs.query_all(session, project, location, sql, label=QUERY_LABEL)  # noqa: E731
    kept = {t: [dict(r, edgar_run=run_id_) for r in res["rows"][t]] for t in ORDER}
    for t in ORDER:
        if kept[t]:
            asd.load(session, project, dataset, location, t, None, kept[t], gh_run, schema=SCHEMAS[t],
                     disposition="WRITE_APPEND")
    digests = {}
    for t in ORDER:
        fields = DOC_META if t == TABLE_DOCS else FIELDS[t]
        back = rq(sql_readback(project, dataset, t, run_id_, DOC_META if t == TABLE_DOCS else None,
                               body_hash=t == TABLE_DOCS))      # R4: no body crosses the result limit
        if len(back) != len(kept[t]) or any(b.get("edgar_run") != run_id_ for b in back) \
                or rc.rows_digest(back, fields) != rc.rows_digest(kept[t], fields) \
                or (t == TABLE_DOCS and not _bodies_match(back)):
            raise Stop(f"the rows written to {t} are not the rows kept: no run row is written")
        digests[t] = {"rows": len(back), "sha256": rc.rows_digest(back, fields)}
    text = json.dumps(res["report"], sort_keys=True, separators=(",", ":"))
    row = {"edgar_run": run_id_, "decided_at": stamp, "days": json.dumps(res["days"]),
           "open_days": json.dumps(res["open_days"]),
           "open_tried": json.dumps(res["open_tried"], sort_keys=True, separators=(",", ":")),
           "forward_through": res["forward_through"], "run_trigger": _trigger(), "report": text,
           "report_sha256": rc.sha_text(text), "digests": json.dumps(digests, sort_keys=True, separators=(",", ":")),
           "conventions_sha256": CONVENTIONS_SHA256, "calendar_sha256": CALENDAR_SHA256,
           "script_version": __version__, "code_commit": rh._env("GITHUB_SHA") or None, "run_id": gh_run or None}
    row["manifest_sha256"] = manifest_sha(row)
    asd.load(session, project, dataset, location, TABLE_RUNS, None, [row], gh_run, schema=SCHEMAS[TABLE_RUNS],
             disposition="WRITE_APPEND")
    back = rq(sql_readback(project, dataset, TABLE_RUNS, run_id_))
    if len(back) != 1 or back[0].get("edgar_run") != run_id_ or any(k not in back[0] for k in FIELDS[TABLE_RUNS]) \
            or any(rc._norm(back[0][k]) != rc._norm(row.get(k)) for k in FIELDS[TABLE_RUNS]):
        raise Stop("the run row read back is not the one written: the publication is not valid")
    _out(f"recorded run {run_id_}: " + ", ".join(f"{t.replace('research_catalyst_', '')} {digests[t]['rows']}"
                                                  for t in ORDER))
    return run_id_


def main(argv: Optional[Sequence[str]] = None, session: Any = None, opener: Callable[..., Any] = None,
         sleep: Callable[[float], None] = time.sleep,
         now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(UTC)) -> int:
    ap = argparse.ArgumentParser(description="EDGAR's filings of the frozen forms, every filer. Decides nothing.")
    ap.add_argument("--write", action="store_true", help="append the tables, the run row last")
    ap.add_argument("--since", default=None, help="first day (YYYY-MM-DD; dispatch backfill, never carried)")
    ap.add_argument("--days", type=int, default=DEFAULT_DAYS, help="weekdays back from yesterday (New York)")
    ap.add_argument("--max-filings", type=int, default=None, help="read at most this many submissions")
    ap.add_argument("--out", default="research_catalyst_edgar.json", help="where the counts-only report goes")
    args = ap.parse_args(argv)
    if not enabled():
        _out("TFB_RESEARCH_EDGAR is off: nothing was read")
        return 0
    project = rh._env("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36")
    dataset = rh._env("TFB_BQ_DATASET", "tfb_archive")
    location = rh._env("TFB_BQ_LOCATION", "US")
    try:
        check_conventions()
        load_calendar()
        ua = user_agent()
        end = now_fn().astimezone(EDGAR_TZ).date() - _dt.timedelta(days=1)
        if args.since:
            try:
                start = _dt.date.fromisoformat(args.since)
            except ValueError:
                raise Stop("--since must be YYYY-MM-DD") from None
            if not _dt.date(2026, 1, 1) <= start <= end or (end - start).days > 120:
                raise Stop("--since must be within 120 days before yesterday")
            days = [start + _dt.timedelta(days=i) for i in range((end - start).days + 1)]
            days = [d for d in days if d.weekday() < 5]
        else:
            if not 1 <= args.days <= 30:
                raise Stop("--days must be 1 to 30")
            days = weekdays(end, args.days)
        if args.max_filings is not None and not 1 <= args.max_filings <= 100000:
            raise Stop("--max-filings must be a positive number")
        res = run(session if session is not None else ams.make_session(), project, dataset, location, ua, days,
                  opener=opener or ams._default_opener, sleep=sleep, now_fn=now_fn, write=args.write,
                  max_filings=args.max_filings, carry=not args.since)
        Path(args.out).write_text(json.dumps(dict(res["report"], recorded=bool(res.get("edgar_run")),
                                                  edgar_run=res.get("edgar_run")), sort_keys=True) + "\n",
                                  encoding="utf-8")
        r = res["report"]
        _out(f"days {r['days']} (final {r['final']}, closed {r['closed']}, carried {r['carried']}, index complete "
             f"{r['index_complete']}, open after {r['open_after']}), filings {r['filings']}, "
             f"documents {r['documents']}, requests {r['requests']}")
        if not args.write:
            _out("not recorded (no --write)")
        return 0
    except Exception as exc:  # noqa: BLE001 - a public log never carries a name or the contact
        _out("stopped: " + (f"Stop: {exc}"[:300] if isinstance(exc, Stop) else type(exc).__name__))
        _out("at " + rh.where(exc))
        return 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
