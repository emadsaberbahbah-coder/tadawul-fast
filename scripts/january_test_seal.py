#!/usr/bin/env python3
"""scripts/january_test_seal.py - the sealed snapshot of the January test.

WHAT IT IS
A paper experiment compares two rankings of the same covered set of US shares
(config/january_test_protocol_v1.json holds every rule). Its selection must be
made from one capture of the inputs, taken after the close of the price date
and before the next open, and never replaced. This script takes that capture:

  1. the universe list     the archive's latest US equity snapshot (BigQuery)
  2. the calendar          the daily bars of the protocol's calendar symbol
  3. bars                  daily bars of every name inside the prescreen band
  4. fundamentals          one request a name: type, country, currency,
                           exchange, issuer number, market cap, consensus
                           target, last split and the next-fiscal-year EPS
                           trend (now and 90 days ago, with its analyst count)

then, only once the capture is known to be complete, it applies the funnel
(the first failing rule of every name is kept), ranks the covered names inside
the chosen sectors and marks the two books.

MODES (--mode auto, the default)
  seal     inside a cohort's window (window_start <= now < deadline), while
           no seal exists for that cohort and the protocol is frozen. The
           first complete capture is the seal; a later run finds it and stops.
  dry run  on a protocol dry-run date, once a day; the same work, never a seal
  idle     any other time: nothing is read, exit 0
--mode dry-run forces a dry run on any date (--limit N reads N names only).

WHAT IT WRITES (only with --write; every load is an append)
  jt_capture_raw       every answer as downloaded, with its request, its
                       times, its status and its SHA-256
  jt_capture_names     one row a screened name: fields, first failing rule,
                       factor values, percentiles, ranks and the two marks
  jt_capture_attempts  one row a capture, written last: complete or not and
                       why, the counts, the canonical manifest and its SHA-256;
                       1.1.0: also a 'reserved' row before the first provider
                       request and a 'locked' row once complete inputs are stored
No code path truncates, replaces or deletes these tables.

COMPLETE (fixed before any ranking is computed)
The universe list (at least min_list_names long) and the calendar answered,
and the calendar holds exactly NYSE's sessions over the history window, ending
at NYSE's last completed session when the capture began (1.1.0); the names whose requests still failed after the protocol's attempts are at
most max_failed_share of the names read; the capture took at most max_hours;
and for a seal the price date found equals the cohort's price date and the
capture ended before the deadline. "No coverage" is a valid answer and never
a failed request.

THE TABLES' COLUMNS ARE FIXED. The loader refuses a table whose columns differ
from the schema here, so a column is never renamed, removed or inserted once
the tables exist: a new fact goes into `extra` (names) or the manifest.

PRIVACY (the repository and its logs are public)
The log carries counts, sector labels, times and digests. It never carries a
symbol, a ranking or a selected name; those stay in the private archive.

ENVIRONMENT
  TFB_JT_SEAL            off = do nothing (default on)
  EODHD_API_KEY          the fundamentals provider's key
  GOOGLE_SHEETS_CREDENTIALS, TFB_BQ_PROJECT, TFB_BQ_DATASET, TFB_BQ_LOCATION
  GITHUB_SHA, GITHUB_RUN_ID   recorded with the capture when present

EXIT  0 idle or a complete capture, 1 an incomplete capture, 2 a usage error.

v1.0.1 (2026-12-15) - the first live dry run stopped at one of its first names.
  * The provider answers a filtered section it does not hold with a text
    ("NA"), not with an empty object. parse_fundamentals now reads any section
    that is not an object as absent.
  * An answer that cannot be read no longer stops the capture: that name's
    request counts as failed (and so toward max_failed_share), the rest go on.
    The count is logged and kept in the manifest as `unreadable`.
  * The EPS record: among the records carrying the protocol's period code the
    one with the latest fiscal-period end is taken, and a record whose fiscal
    period has already ended is not an estimate for the next year (rule
    eps_stale). The provider keeps old records under their old codes.
  * The first unreadable answer of each request group is logged by the kind
    of its error and where it was raised, never by a value.
  * A stop prints where it happened (file, line and function names) and its
    message with anything shaped like a symbol masked.

v1.0.2 (2026-12-15) - what the first complete dry run (50 names) showed.
  * The issuer's country. The provider's country field is the country of the
    LISTING: every US listing reads "US", so issuers of Canada, France and
    Ireland were ranked. The contract now reads the country of the
    headquarters address (protocol field issuer_country). The listing
    country is kept in `extra`.
  * The primary ticker. A name is refused only when its primary ticker is
    listed outside the US (a foreign primary listing). Another US ticker
    there is a stale provider value or a second class; classes are settled
    by the issuer-number rule.
  * A zero estimate. The provider fills a period that had no estimate yet
    with 0.0000: one record read 0.0000 ninety days ago, 1.4500 sixty days
    ago and 1.6825 now. Nothing the provider sends can tell such a filler
    from a consensus of exactly zero, at either end. So a record whose
    current or 90-day value is exactly zero has no revision and leaves both
    rankings (rule eps_zero_unverified, the outside reviewer's rule). The
    value is kept as downloaded; negative estimates stay valid; a 60- or
    30-day value is never put in its place.

v1.1.0 (2026-12-17) - the v6 collector's safeguards, before the freeze (joint
  review by ChatGPT and Claude, 17 Dec; protocol 0.9.3).
  * Every archive read goes through capture_safety.query_all: it waits for the
    job, follows every page and refuses a short read. The shared reader used
    before returned the first page only and returned nothing at all when the
    job was still running, so a slow answer could read as "no seal" and let a
    second capture seal the same cohort.
  * The table check is capture_safety.table_present: True on 200, False on
    404, and any other answer stops the run. The check used before read an
    outage as "the table does not exist", which is again "no seal".
  * The calendar. The calendar listing's sessions must be exactly NYSE's
    (frozen by value in capture_safety) over the history window, and its last
    session must be NYSE's last completed session when the capture began. A
    missing day, a holiday bar or a late provider stops the capture before
    any name is read; the next run tries again.
  * Recovery (ChatGPT's ruling Q-C2). Every capture with --write (a dry run
    rehearses the seal) writes a 'reserved' row before its first provider
    request. Once the reads are done and the capture is complete, its inputs -
    every screened name as read, frozen in one byte form - are stored as one
    row of jt_capture_raw (grp 'inputs') and a 'locked' row carries their
    SHA-256; only then is anything ranked, and ranking reads only those bytes.
    In a cohort's window the earlier attempts decide what a run may do:
      - one that recorded its own end without a complete read (it failed while
        reading, or was incomplete) is retried; the seal discloses the count
        (window.earlier_incomplete);
      - one that locked its inputs and never wrote its end is finished from
        those inputs and no others, after their digest is checked
        (window.resumed); names already loaded are not loaded twice;
      - one that neither locked nor recorded its end, or that recorded losing a
        complete read before its lock, makes the cohort inconclusive: nothing
        is read and no later capture may seal it.
    ChatGPT reproduced the case this closes: a run that crashed after ranking
    left nothing behind, and a retry on one changed estimate sealed another
    name.
  * Provider answers are checked by shape inside the retries: a fundamentals
    answer must be an object holding an asked-for section and no error key; a
    chart answer must hold a result. An error answer that arrives with HTTP 200
    ({"error": "quota"}) is retried and then failed - it counts toward the
    failure limit - where it used to read as a valid answer with no data
    (ChatGPT: 36 such answers made a "complete" capture with nothing ranked).
  * seals() stops on a seal row whose cohort or manifest cannot be read; it
    used to skip it, which read a corrupted seal as "no seal" (ChatGPT). A
    seal is accepted only as written: its manifest's SHA-256 must equal the
    row's, and the manifest must name the row's cohort, mode and capture.
  * ChatGPT's second recheck: the lock binds the protocol file's SHA-256 and
    this file's own SHA-256 (SCRIPT_SHA); a resume under another protocol or
    another version of the code is refused, and so is a lock row that does
    not match its own digest. Names a crashed finish already stored must equal
    the ranking of the locked inputs in every column (same_name_row), or
    nothing is sealed. A failure while reading is "positively incomplete" only
    when a request was never answered (read_inputs counts each answer the
    moment it arrives, before it is processed); a failure after the last
    answer arrived is a lost complete read: inconclusive. A resume also
    re-hashes every stored raw answer in BigQuery and requires their digest
    to equal the lock's. The second cohort runs only under the first seal's
    protocol file and code (its manifest carries script_sha256). Answers are
    checked to three levels (an error object inside Earnings.Trend) and a
    chart with prices but no timestamps is an error.
  * Writes made once (ChatGPT's fourth recheck: a timed-out append that
    completed during a recovery doubled a book). Every load has a
    deterministic BigQuery job id - <capture>_reserved, _locked, _end,
    _names, _raw_c<i> - and a chain of retries (_r1, _r2, ...): every job of
    the chain that exists is waited for, one that succeeded means its rows are
    stored (a load is all or nothing) and nothing is written again, and only
    after every earlier job failed is the next id used. The names are one
    load, and before any seal the names stored are checked: one row per name,
    equal in every column. Error objects are found inside lists too.
    Answers are checked inside: a chart's price lists must match its
    timestamps; a fundamentals section must be an object without an error key
    or the text NA, and General must name the security; parsed bars must carry
    a day and positive prices, whatever the source.
  * The time limit is the job's: the reads stop at max_hours (protocol 0.9.3:
    2.5 hours, inside the workflow's 180 minutes) and the capture is recorded
    as incomplete, instead of being killed with nothing recorded. The dry runs
    took 16 to 18 minutes.
  * The failure limit's denominator is the names read (inside the prescreen
    band), as the code always counted; protocol 0.9.3 says so (0.9.2 said "the
    screened list").

1.1.1 (2026-12-25) - A HALF-SILENT SOURCE IS NOT A CAPTURE
  An answer without data is valid for one name: some companies have no analyst
  target. The code read a whole list the same way: a provider that answered
  every request and left one field empty for most names made a "complete"
  capture of a handful of covered names, and the first complete capture of a
  window is its seal for good. Two floors, both decided before any lock, so the
  attempt ends incomplete and the next run of the window reads again:
  * at least min_band_names of the list (protocol 1.0.0: 1,500; it held 2,030
    to 2,142 on each of the 46 days to 25 December) are inside the prescreen
    band, or nothing is asked;
  * every field that a rule of eligibility or coverage reads (READ_FIELDS) is
    there for at least min_present_share (80 %) of the names read; a zero is
    absent, because the provider fills zeros in (not for momentum: a price may
    be where it was). The five full dry runs of 15 to 19 December held 91.2 %
    or more of every field.
  The counts are in the manifest. Protocol 1.0.0 is the frozen file; its rules
  of selection are those of draft 0.9.3.
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import math
import os
import re
import sys
import time
import traceback
import urllib.parse
import urllib.request
import uuid
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

import archive_market_series as ams  # same folder: the Yahoo reader and the BigQuery session
import archive_symbol_deep as asd    # same folder: table, load and provider helpers
import capture_safety as cs          # same folder: NYSE's frozen calendar, the paginated reader, the table check

__version__ = "1.1.1"

PROTOCOL_PATH = Path(__file__).resolve().parents[1] / "config" / "january_test_protocol_v1.json"
TABLE_ATTEMPTS = "jt_capture_attempts"
QUERY_LABEL = "january-test-seal"
SCRIPT_SHA = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()   # 1.1.0: the selection code's identity
TABLE_RAW = "jt_capture_raw"
TABLE_NAMES = "jt_capture_names"
UNIVERSE_TABLE = "snap_universe_latest"
COST_FUNDAMENTALS = 10            # provider calls charged per fundamentals request
SEAL_BUDGET_SHARE = 0.95          # a seal may use this share of the provider's day
RAW_CHUNK_BYTES = 24 * 1024 * 1024
UTC = _dt.timezone.utc
# 1.1.1: every field that eligibility_fail, share_classes and coverage_fail read (a test holds the two together)
READ_FIELDS = ("close", "dollar_volume", "bars_30", "history", "momentum", "sec_type", "country", "currency", "exchange",
               "sector", "industry", "issuer_number", "market_cap", "target", "eps_now", "eps_90", "eps_analysts",
               "fiscal_end")

_S, _F, _I, _B = "STRING", "FLOAT", "INTEGER", "BOOLEAN"


def _f(name: str, typ: str, mode: str, desc: str) -> Dict[str, str]:
    return {"name": name, "type": typ, "mode": mode, "description": desc}


SCHEMA_ATTEMPTS = [
    _f("capture_id", _S, "REQUIRED", "identity of the capture"),
    _f("mode", _S, "REQUIRED", "seal, dry_run or reserved (a seal capture that is starting, 1.1.0)"),
    _f("cohort", _I, "NULLABLE", "the cohort of a seal"),
    _f("started_at", "TIMESTAMP", "REQUIRED", "when the capture began (UTC)"),
    _f("finished_at", "TIMESTAMP", "REQUIRED", "when its last answer arrived (UTC)"),
    _f("price_date", "DATE", "NULLABLE", "the last completed session found"),
    _f("complete", _B, "REQUIRED", "the capture met the protocol's definition of complete"),
    _f("sealed", _B, "REQUIRED", "this capture is the cohort's seal"),
    _f("reason", _S, "NULLABLE", "why it is not complete, or a note"),
    _f("screened", _I, "NULLABLE", "names on the universe list"),
    _f("candidates", _I, "NULLABLE", "names inside the prescreen band"),
    _f("failed", _I, "NULLABLE", "names whose requests failed"),
    _f("eligible", _I, "NULLABLE", "names that pass the security contract"),
    _f("covered", _I, "NULLABLE", "eligible names with all three inputs"),
    _f("ranked", _I, "NULLABLE", "covered names inside the chosen sectors"),
    _f("protocol_version", _S, "REQUIRED", "version of the protocol file"),
    _f("protocol_sha256", _S, "REQUIRED", "SHA-256 of the protocol file"),
    _f("script_version", _S, "REQUIRED", "version of this script"),
    _f("code_commit", _S, "NULLABLE", "the commit the run checked out"),
    _f("manifest_sha256", _S, "NULLABLE", "SHA-256 of the canonical manifest"),
    _f("manifest", _S, "NULLABLE", "the canonical manifest (JSON)"),
    _f("run_id", _S, "NULLABLE", "the workflow run"),
]
SCHEMA_RAW = [
    _f("capture_id", _S, "REQUIRED", "identity of the capture"),
    _f("capture_date", "DATE", "REQUIRED", "UTC day the capture began"),
    _f("symbol", _S, "REQUIRED", "the name asked for"),
    _f("grp", _S, "REQUIRED", "calendar, bars or fundamentals"),
    _f("status", _S, "REQUIRED", "ok, no_data or failed"),
    _f("attempts", _I, "REQUIRED", "requests made"),
    _f("http_status", _I, "NULLABLE", "last HTTP status seen"),
    _f("endpoint", _S, "REQUIRED", "the provider endpoint"),
    _f("params", _S, "NULLABLE", "its non-secret parameters (JSON)"),
    _f("started_at", "TIMESTAMP", "REQUIRED", "request start (UTC)"),
    _f("finished_at", "TIMESTAMP", "REQUIRED", "request end (UTC)"),
    _f("payload_sha256", _S, "NULLABLE", "SHA-256 of the payload"),
    _f("payload", _S, "NULLABLE", "the answer as downloaded"),
]
SCHEMA_NAMES = [
    _f("capture_id", _S, "REQUIRED", "identity of the capture"),
    _f("capture_date", "DATE", "REQUIRED", "UTC day the capture began"),
    _f("symbol", _S, "REQUIRED", "the screened name"),
    _f("list_market_cap", _F, "NULLABLE", "market cap on the universe list"),
    _f("list_price", _F, "NULLABLE", "price on the universe list"),
    _f("first_failing_rule", _S, "NULLABLE", "the first rule the name fails; empty when it is ranked"),
    _f("eligible", _B, "REQUIRED", "passes the security contract"),
    _f("covered", _B, "REQUIRED", "eligible with all three inputs"),
    _f("ranked", _B, "REQUIRED", "covered and inside the chosen sectors"),
    _f("sec_type", _S, "NULLABLE", "security type"),
    _f("country", _S, "NULLABLE", "issuer country"),
    _f("currency", _S, "NULLABLE", "trading currency"),
    _f("exchange", _S, "NULLABLE", "listing exchange"),
    _f("primary_ticker", _S, "NULLABLE", "the provider's primary ticker"),
    _f("issuer_number", _S, "NULLABLE", "issuer number"),
    _f("sector", _S, "NULLABLE", "sector label"),
    _f("industry", _S, "NULLABLE", "industry label"),
    _f("market_cap", _F, "NULLABLE", "market cap as captured"),
    _f("close", _F, "NULLABLE", "close at the price date"),
    _f("dollar_volume", _F, "NULLABLE", "30-session mean of close x volume"),
    _f("bars_30", _I, "NULLABLE", "bars inside the 30 sessions"),
    _f("history", _I, "NULLABLE", "bars up to the price date"),
    _f("bar_error", _S, "NULLABLE", "the bar rule raised, if any"),
    _f("eps_period", _S, "NULLABLE", "period code of the EPS record"),
    _f("fiscal_end", "DATE", "NULLABLE", "fiscal-period end of the EPS record"),
    _f("eps_now", _F, "NULLABLE", "consensus EPS now"),
    _f("eps_90", _F, "NULLABLE", "consensus EPS 90 days ago"),
    _f("eps_analysts", _F, "NULLABLE", "analysts behind the EPS record"),
    _f("last_split_date", "DATE", "NULLABLE", "last split"),
    _f("target", _F, "NULLABLE", "consensus target; its publication date is unavailable"),
    _f("revision", _F, "NULLABLE", "revision factor"),
    _f("momentum", _F, "NULLABLE", "momentum factor"),
    _f("upside", _F, "NULLABLE", "analyst upside"),
    _f("pct_revision", _F, "NULLABLE", "sector percentile of the revision"),
    _f("pct_momentum", _F, "NULLABLE", "sector percentile of the momentum"),
    _f("pct_upside", _F, "NULLABLE", "sector percentile of the upside"),
    _f("score_challenger", _F, "NULLABLE", "mean of the two factor percentiles"),
    _f("score_comparator", _F, "NULLABLE", "percentile of the upside"),
    _f("rank_challenger", _I, "NULLABLE", "rank inside the sector, 1 first"),
    _f("rank_comparator", _I, "NULLABLE", "rank inside the sector, 1 first"),
    _f("sel_challenger", _B, "REQUIRED", "marked for the challenger book"),
    _f("sel_comparator", _B, "REQUIRED", "marked for the comparator book"),
    _f("extra", _S, "NULLABLE", "further fields (JSON)"),
]
TABLES = {
    TABLE_ATTEMPTS: (SCHEMA_ATTEMPTS, None, ["mode"],
                     "January test: one row a capture (january_test_seal.py); append-only"),
    TABLE_RAW: (SCHEMA_RAW, "capture_date", ["capture_id", "grp"],
                "January test: every provider answer as downloaded; append-only"),
    TABLE_NAMES: (SCHEMA_NAMES, "capture_date", ["capture_id"],
                  "January test: the funnel, factors and ranks of every screened name; append-only"),
}


# --------------------------------------------------------------------- small things
def _out(msg: str) -> None:
    sys.stderr.write(f"[january_test_seal v{__version__}] {msg}\n")


def _env(name: str, default: str = "") -> str:
    return (os.getenv(name) or default).strip()


def enabled() -> bool:
    return _env("TFB_JT_SEAL", "on").lower() not in ("off", "0", "false", "no")


def _utcnow() -> _dt.datetime:
    return _dt.datetime.now(UTC)


def stamp(t: _dt.datetime) -> str:
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_ts(text: str) -> _dt.datetime:
    return _dt.datetime.strptime(str(text), "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)


def canonical(obj: Any) -> bytes:
    """One byte form for hashing: sorted keys, no spaces, UTF-8."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def num(v: Any) -> Optional[float]:
    """A number, or None for an absent or malformed value. Zero and negative
    numbers are values and are kept."""
    if v is None or isinstance(v, bool):
        return None
    try:
        f = float(str(v).strip())
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def text_of(v: Any) -> Optional[str]:
    s = str(v).strip() if v is not None else ""
    return s or None


def day_of(v: Any) -> Optional[str]:
    s = str(v or "").strip()[:10]
    try:
        return _dt.date.fromisoformat(s).isoformat()
    except ValueError:
        return None


def load_protocol(path: Path = PROTOCOL_PATH) -> Tuple[Dict[str, Any], str]:
    raw = Path(path).read_bytes()
    return json.loads(raw.decode("utf-8")), sha(raw)


# --------------------------------------------------------------------- the plan
def cohort_in_window(proto: Dict[str, Any], now: _dt.datetime) -> Optional[Dict[str, Any]]:
    for c in proto.get("cohorts") or []:
        if parse_ts(c["window_start"]) <= now < parse_ts(c["deadline"]):
            return c
    return None


def decide(proto: Dict[str, Any], now: _dt.datetime, sealed: Iterable[int], dry_done: bool,
           forced: str = "auto") -> Tuple[str, Optional[Dict[str, Any]], str]:
    """(mode, cohort, why). mode is seal, dry_run, idle or refused."""
    done = set(int(x) for x in sealed)
    cohort = cohort_in_window(proto, now)
    if forced == "dry-run":
        return "dry_run", None, "a dry run was asked for"
    if cohort is not None:
        cid = int(cohort["id"])
        if cid in done:
            return "idle", cohort, f"cohort {cid} is sealed already; a seal is never replaced"
        if str(proto.get("status")) != "frozen":
            return "refused", cohort, f"cohort {cid} is in its window and the protocol is not frozen"
        if cid > 1 and (cid - 1) not in done:
            return "refused", cohort, f"cohort {cid} needs the seal of cohort {cid - 1}, which does not exist"
        return "seal", cohort, f"inside the window of cohort {cid}"
    if now.strftime("%Y-%m-%d") in (proto.get("dry_run_dates") or []):
        if dry_done:
            return "idle", None, "today's dry run is complete already"
        return "dry_run", None, "a protocol dry-run date"
    return "idle", None, "outside every window and not a dry-run date"


# --------------------------------------------------------------------- the sources
FUND_SECTIONS = ("General", "Highlights", "AnalystRatings", "SplitsDividends", "Earnings::Trend", "Earnings")


_ERROR_KEYS = ("error", "errors", "Error", "message")


def fundamentals_shape_error(obj: Any) -> Optional[str]:
    """1.1.0 (ChatGPT, 17 Dec): why a fundamentals answer is not an answer, else None. An empty object is the
    provider holding nothing (no data); an object must carry one of the sections asked for and no error key, at the
    top or inside a section - a quota or error answer arrives with HTTP 200 and parses as JSON. A section the
    provider does not hold is the text "NA" (or empty); General, when held, names the security (Code, Type or Name)."""
    if obj in ({}, []):
        return None
    if not isinstance(obj, dict):
        return "the fundamentals answer is not an object"
    if any(k in obj for k in _ERROR_KEYS):
        return "the fundamentals answer is an error answer"
    if not any(k in obj for k in FUND_SECTIONS):
        return "the fundamentals answer holds none of the sections asked for"
    for k in FUND_SECTIONS:
        if k not in obj:
            continue
        v = obj[k]
        if isinstance(v, dict):
            if any(e in v for e in _ERROR_KEYS):
                return f"the fundamentals answer's {k} section is an error answer"
            nested = _nested_error(v)
            if nested:
                return f"the fundamentals answer's {k} section holds an error answer ({nested})"
        elif isinstance(v, str):
            if v.strip().upper() not in ("", "NA", "N/A"):
                return f"the fundamentals answer's {k} section is a text that is not NA"
        elif isinstance(v, list):
            nested = _nested_error(v)
            if nested or any(isinstance(x, dict) and any(e in x for e in _ERROR_KEYS) for x in v):
                return f"the fundamentals answer's {k} section holds an error answer ({nested or '0'})"
        elif not (isinstance(v, list) and k in ("Earnings::Trend", "Earnings")) and v is not None:
            return f"the fundamentals answer's {k} section is neither an object nor NA"
    g = obj.get("General")
    if isinstance(g, dict) and not any(x in g for x in ("Code", "Type", "Name")):
        return "the fundamentals answer's General section names no security"
    trend = obj.get("Earnings::Trend")
    if trend is None and isinstance(obj.get("Earnings"), dict):
        trend = obj["Earnings"].get("Trend")
    if isinstance(trend, dict):
        recs = list(trend.values())
    elif isinstance(trend, list):
        recs = trend
    elif trend is None or (isinstance(trend, str) and trend.strip().upper() in ("", "NA", "N/A")):
        recs = []
    else:
        return "the fundamentals answer's EPS trend is neither records nor NA"
    if any(not isinstance(r, dict) for r in recs):
        return "the fundamentals answer's EPS trend holds a record that is not an object"
    return None


def _nested_error(v: Any, depth: int = 0) -> Optional[str]:
    """1.1.0 (ChatGPT): an error object inside a section, through objects and lists to four levels
    (Earnings.Trend = {"error": ...} or [{"error": ...}])."""
    if depth > 4:
        return None
    items = list(v.items()) if isinstance(v, dict) else list(enumerate(v)) if isinstance(v, list) else []
    for key, x in items:
        if isinstance(x, dict) and any(e in x for e in ("error", "errors", "Error")):
            return str(key)[:40]
        found = _nested_error(x, depth + 1)
        if found:
            return f"{str(key)[:40]}.{found}"
    return None


def chart_shape_error(obj: Any) -> Optional[str]:
    """1.1.0: why a chart answer is not an answer, else None: {"chart": {"result": [ {...} ], "error": null}}."""
    chart = obj.get("chart") if isinstance(obj, dict) else None
    if not isinstance(chart, dict):
        return "the chart answer has no chart object"
    if chart.get("error"):
        return "the chart answer is an error answer"
    res = chart.get("result")
    if not isinstance(res, list) or not res or not isinstance(res[0], dict):
        return "the chart answer has no result"
    ts = res[0].get("timestamp")
    if ts in (None, []):                      # no session in the range: a legitimate answer with no bars ...
        try:
            quote = res[0]["indicators"]["quote"][0]
        except (KeyError, IndexError, TypeError):
            return None
        if isinstance(quote, dict) and any(isinstance(quote.get(k), list) and quote.get(k) for k in
                                           ("open", "high", "low", "close", "volume")):
            return "the chart answer has prices and no timestamps"   # ... unless it holds prices (ChatGPT)
        return None
    if not isinstance(ts, list):
        return "the chart answer's timestamps are not a list"
    try:
        quote = res[0]["indicators"]["quote"][0]
    except (KeyError, IndexError, TypeError):
        return "the chart answer has timestamps and no prices"
    for k in ("open", "high", "low", "close", "volume"):
        if not isinstance(quote.get(k), list) or len(quote[k]) != len(ts):
            return f"the chart answer's {k} list does not match its timestamps"
    return None


def bars_shape_error(bars: Any) -> Optional[str]:
    """1.1.0: parsed bars must each carry a day and a finite positive close (an open, high or low present must be
    finite and positive too); anything else is an answer that cannot be read."""
    if not isinstance(bars, list):
        return "the bars are not a list"
    for b in bars:
        if not isinstance(b, dict) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(b.get("date") or "")):
            return "a bar without a day"
        for k in ("open", "high", "low", "close"):
            if k not in b and k != "close":
                continue
            v = num(b.get(k))
            if v is None or not math.isfinite(v) or v <= 0:
                return f"a bar whose {k} is not a positive number"
    return None


def _shape_ok(check: Callable[[Any], Optional[str]]) -> Callable[[str], bool]:
    def ok(body: str) -> bool:
        try:
            return check(json.loads(body)) is None
        except ValueError:
            return False
    return ok


class LiveSource:
    """The two providers. Every answer comes back as
    {status, text, http, tries, endpoint, params, started_at, finished_at}."""

    def __init__(self, token: str, proto: Dict[str, Any],
                 opener: Callable[..., Any] = ams._default_opener,
                 sleep: Callable[[float], None] = time.sleep,
                 now_fn: Callable[[], _dt.datetime] = _utcnow) -> None:
        self.token, self.proto, self.opener, self.sleep, self.now_fn = token, proto, opener, sleep, now_fn
        self.attempts = int((proto.get("capture") or {}).get("attempts") or 3)
        self.days = int((proto.get("calendar") or {}).get("bars_calendar_days") or 420)
        self.filter = str((proto.get("fields") or {}).get("fundamentals_filter") or "")

    def _read(self, urls: Sequence[str], endpoint: str, params: Dict[str, Any],
              valid: Callable[[str], bool]) -> Dict[str, Any]:
        started = self.now_fn()
        status, text, http, tries = "failed", "", None, 0
        for attempt in range(self.attempts):
            for url in urls:
                tries += 1
                req = urllib.request.Request(url, headers={"User-Agent": ams.YAHOO_UA, "Accept": "application/json"})
                try:
                    with self.opener(req, 30) as resp:
                        body = resp.read().decode("utf-8", "replace")
                    http = 200
                    if valid(body):
                        status, text = "ok", body
                        break
                except Exception as exc:  # noqa: BLE001 - the error text can carry the request; only its code is kept
                    http = getattr(exc, "code", None)
                    if http == 404:
                        status = "no_data"
                        break
            if status != "failed":
                break
            self.sleep(1.5 * (attempt + 1))
        return {"status": status, "text": text, "http": http, "tries": tries, "endpoint": endpoint,
                "params": json.dumps(params, sort_keys=True), "started_at": stamp(started),
                "finished_at": stamp(self.now_fn())}

    @staticmethod
    def _is_json(body: str) -> bool:
        try:
            json.loads(body)
        except ValueError:
            return False
        return True

    def bars(self, symbol: str) -> Dict[str, Any]:
        now_ts = int(self.now_fn().timestamp())
        p1, p2 = now_ts - self.days * 86400, now_ts + 86400
        ysym = urllib.parse.quote(asd.yahoo_symbol(symbol), safe="")
        path = ams.YAHOO_PATH.format(sym=ysym, p1=p1, p2=p2)
        return self._read(["https://" + h + path for h in ams.YAHOO_HOSTS], "yahoo chart v8",
                          {"interval": "1d", "period1": p1, "period2": p2, "events": "div,splits"},
                          _shape_ok(chart_shape_error))                  # 1.1.0: the shape, inside the retries

    def fundamentals(self, symbol: str) -> Dict[str, Any]:
        esym = urllib.parse.quote(asd.eodhd_symbol(symbol))
        q = urllib.parse.urlencode({"filter": self.filter, "api_token": self.token, "fmt": "json"})
        return self._read([f"{asd.EODHD_API}/fundamentals/{esym}?{q}"], "eodhd fundamentals",
                          {"filter": self.filter}, _shape_ok(fundamentals_shape_error))   # 1.1.0

    def parse_bars(self, text: str, now_ts: int) -> Tuple[List[Dict[str, Any]], List[Tuple[str, float]]]:
        payload = json.loads(text)
        bad = chart_shape_error(payload)                                # 1.1.0: never "no bars" for an error answer
        if bad:
            raise ValueError(bad)
        return ams.parse_chart(payload, now_ts), yahoo_splits(payload)


def yahoo_splits(payload: Any) -> List[Tuple[str, float]]:
    """[(day, new shares per old share)] from a chart answer's split events."""
    out: List[Tuple[str, float]] = []
    try:
        r0 = (payload["chart"]["result"] or [None])[0] or {}
        events = ((r0.get("events") or {}).get("splits") or {}).values()
    except (KeyError, TypeError, IndexError, AttributeError):
        return out
    for ev in events:
        try:
            day = _dt.datetime.fromtimestamp(int(ev["date"]), tz=UTC).strftime("%Y-%m-%d")
            n, d = float(ev["numerator"]), float(ev["denominator"])
        except (KeyError, TypeError, ValueError, OverflowError, OSError):
            continue
        if n > 0 and d > 0 and n != d:
            out.append((day, n / d))
    return sorted(out)


# --------------------------------------------------------------------- one name
def _section(obj: Dict[str, Any], key: str) -> Dict[str, Any]:
    """A section of a fundamentals answer; {} when the provider holds none.
    It answers a filtered section it does not hold with a text such as "NA"."""
    v = obj.get(key)
    return v if isinstance(v, dict) else {}


def parse_fundamentals(obj: Any, period: str) -> Dict[str, Any]:
    """The fields the protocol maps, from one fundamentals answer. The EPS
    trend is read under either key the provider uses for a filtered answer;
    among its records with the protocol's period code, the one with the
    latest fiscal-period end is the record."""
    obj = obj if isinstance(obj, dict) else {}
    g, h = _section(obj, "General"), _section(obj, "Highlights")
    a, s = _section(obj, "AnalystRatings"), _section(obj, "SplitsDividends")
    trend = obj.get("Earnings::Trend")
    if not isinstance(trend, (dict, list)):
        trend = _section(obj, "Earnings").get("Trend")
    recs = list(trend.values()) if isinstance(trend, dict) else (trend if isinstance(trend, list) else [])
    dated = [r for r in recs if isinstance(r, dict) and str(r.get("period")) == period and day_of(r.get("date"))]
    rec = max(dated, key=lambda r: day_of(r.get("date")) or "") if dated else {}
    return {
        "sec_type": text_of(g.get("Type")), "country": text_of(_section(g, "AddressData").get("Country")),
        "listing_country": text_of(g.get("CountryISO")), "home_category": text_of(g.get("HomeCategory")),
        "currency": text_of(g.get("CurrencyCode")), "exchange": text_of(g.get("Exchange")),
        "primary_ticker": text_of(g.get("PrimaryTicker")), "issuer_number": text_of(g.get("CIK")),
        "delisted": str(g.get("IsDelisted")).strip().lower() in ("true", "1"),
        "sector": text_of(g.get("Sector")), "industry": text_of(g.get("Industry")),
        "vendor_updated_at": text_of(g.get("UpdatedAt")),
        "market_cap": num(h.get("MarketCapitalization")), "target": num(a.get("TargetPrice")),
        "last_split_date": day_of(s.get("LastSplitDate")),
        "eps_period": period if rec else None, "fiscal_end": day_of(rec.get("date")),
        "eps_now": num(rec.get("epsTrendCurrent")), "eps_90": num(rec.get("epsTrend90daysAgo")),
        "eps_analysts": num(rec.get("earningsEstimateNumberOfAnalysts")),
    }


def bar_error(bars: Sequence[Dict[str, Any]], splits: Sequence[Tuple[str, float]], spike_pct: float) -> Optional[str]:
    """The first bar rule raised inside `bars` (the bars of the history window),
    else None. A large move that persists is a real move and is kept. A session
    of the window with no bar at all is caught by bar_facts, which sees the calendar."""
    adj = [num(b.get("adj_close")) for b in bars]
    if any(a is None or not a > 0 for a in adj):
        return "price"
    lim = spike_pct / 100.0
    for i in range(1, len(adj) - 1):
        step = adj[i] - adj[i - 1]
        back = adj[i + 1] - adj[i]
        if abs(step) / adj[i - 1] > lim and step * back < 0 and abs(back) > 0.5 * abs(step):
            return "spike"
    first = bars[0]["date"] if bars else ""
    for day, ratio in splits:
        if day <= first:
            continue
        i = next((k for k, b in enumerate(bars) if b["date"] >= day), None)
        if i is None or i == 0:
            continue
        chg = adj[i] / adj[i - 1]
        if abs(chg - 1.0) > 0.2 and abs(chg * ratio - 1.0) < 0.10:
            return "split"
    return None


def bar_facts(bars: Sequence[Dict[str, Any]], splits: Sequence[Tuple[str, float]], sessions: Sequence[str],
              price_date: str, proto: Dict[str, Any]) -> Dict[str, Any]:
    """What the funnel needs from one name's bars, on the calendar's sessions."""
    uni, fac = proto["universe"], proto["factors"]
    liq = uni["liquidity"]
    hist = [b for b in bars if b["date"] <= price_date]
    by_day = {b["date"]: b for b in hist}
    idx = sessions.index(price_date)
    last = by_day.get(price_date)
    window = sessions[max(0, idx - int(liq["sessions"]) + 1): idx + 1]
    total, n30 = 0.0, 0
    for d in window:
        b = by_day.get(d)
        c, v = (num(b.get("close")), num(b.get("volume"))) if b else (None, None)
        if c is not None and v is not None:
            total += c * v
            n30 += 1
    near, far = int(fac["momentum"]["near"]), int(fac["momentum"]["far"])
    mom = None
    if idx - far >= 0:
        a_near = num((by_day.get(sessions[idx - near]) or {}).get("adj_close"))
        a_far = num((by_day.get(sessions[idx - far]) or {}).get("adj_close"))
        if a_near is not None and a_far is not None and a_far > 0:
            mom = a_near / a_far - 1.0
    # The history window is the calendar's last `need` sessions, not the name's
    # last `need` bars: the reader drops a bar whose close is missing, zero or
    # negative, so such a bar shows only as a session of the window with no bar.
    need = int(uni["history_sessions"])
    days = sessions[max(0, idx - need + 1): idx + 1]
    inside = [by_day[d] for d in days if d in by_day]
    error = "price" if len(inside) < len(days) else bar_error(inside, splits, float(proto["bars"]["spike_pct"]))
    return {
        "has_price_date": last is not None,
        "close": num(last.get("close")) if last else None,
        "history": len(hist),
        "dollar_volume": total / float(liq["sessions"]),
        "bars_30": n30,
        "momentum": mom,
        "bar_error": error,
    }


def prescreen_fail(r: Dict[str, Any], proto: Dict[str, Any]) -> Optional[str]:
    """Outside the band of the universe list: such a name is counted, not read."""
    pre = proto["universe"]["prescreen"]
    cap0, px0 = r.get("list_market_cap"), r.get("list_price")
    if cap0 is None or not float(pre["cap_min_usd"]) <= cap0 <= float(pre["cap_max_usd"]):
        return "prescreen_cap"
    if px0 is None or px0 < float(pre["price_min_usd"]):
        return "prescreen_price"
    return None


def eligibility_fail(r: Dict[str, Any], proto: Dict[str, Any]) -> Optional[str]:
    """The first rule of the security contract the name fails, else None."""
    uni = proto["universe"]
    pre = prescreen_fail(r, proto)
    if pre:
        return pre
    for grp in ("bars", "fundamentals"):
        if r.get(grp + "_status") == "failed":
            return "request_failed_" + grp
    if r.get("fundamentals_status") != "ok":
        return "no_fundamentals"
    if r.get("bars_status") != "ok":
        return "no_bars"
    if r.get("sec_type") != uni["security_type"]:
        return "security_type"
    if r.get("country") != uni["issuer_country"]:
        return "country"
    if r.get("currency") != uni["currency"]:
        return "currency"
    if (r.get("exchange") or "").upper() not in [str(x).upper() for x in uni["exchanges"]]:
        return "exchange"
    if r.get("delisted"):
        return "delisted"
    pt = (r.get("primary_ticker") or "").upper()
    if pt and not pt.endswith(".US"):
        return "not_primary_ticker"
    if not r.get("sector"):
        return "sector_missing"
    if (r.get("industry") or "") in uni["excluded_industries"]:
        return "industry_excluded"
    if not r.get("has_price_date"):
        return "no_bar_at_price_date"
    if (r.get("history") or 0) < int(uni["history_sessions"]):
        return "history"
    if r.get("bar_error"):
        return "bar_error_" + str(r["bar_error"])
    if r.get("close") is None or r["close"] < float(uni["price_min_usd"]):
        return "price_floor"
    cap = r.get("market_cap")
    if cap is None or not float(uni["cap_min_usd"]) <= cap <= float(uni["cap_max_usd"]):
        return "cap_band"
    liq = uni["liquidity"]
    if (r.get("bars_30") or 0) < int(liq["min_bars"]):
        return "liquidity_bars"
    if (r.get("dollar_volume") or 0.0) < float(liq["min_usd"]):
        return "liquidity"
    return None


def coverage_fail(r: Dict[str, Any], proto: Dict[str, Any], capture_day: str) -> Optional[str]:
    """The first input rule an eligible name fails, else None; sets the factors."""
    uni, rev = proto["universe"], proto["factors"]["revision"]
    if r.get("sector") in uni["excluded_sectors"]:
        return "sector_excluded"
    if r.get("eps_now") is None or r.get("eps_90") is None or not r.get("fiscal_end"):
        return "eps_missing"
    if r["fiscal_end"] <= capture_day:
        return "eps_stale"
    if r["eps_90"] == 0 or r["eps_now"] == 0:
        return "eps_zero_unverified"
    if r.get("eps_analysts") is None or r["eps_analysts"] < float(rev["min_analysts"]):
        return "eps_analysts"
    split = r.get("last_split_date")
    if split:
        age = (_dt.date.fromisoformat(capture_day) - _dt.date.fromisoformat(split)).days
        if age <= int(rev["split_lookback_days"]):
            return "split_recent"
    if r.get("momentum") is None:
        return "momentum_bars"
    if r.get("target") is None or not r["target"] > 0:
        return "target_missing"
    r["revision"] = (r["eps_now"] - r["eps_90"]) / r["close"]
    r["upside"] = r["target"] / r["close"] - 1.0
    return None


def share_classes(rows: Sequence[Dict[str, Any]]) -> None:
    """One class per issuer number among the names still passing: the class
    with the higher dollar volume stays (ticker order breaks a tie)."""
    by_issuer: Dict[str, List[Dict[str, Any]]] = {}
    for r in rows:
        if r["fail"] is None and r.get("issuer_number"):
            by_issuer.setdefault(r["issuer_number"], []).append(r)
    for group in by_issuer.values():
        group.sort(key=lambda r: (-(r.get("dollar_volume") or 0.0), r["symbol"]))
        for r in group[1:]:
            r["fail"] = "share_class"


# --------------------------------------------------------------------- ranking
def percentiles(values: Dict[str, float]) -> Dict[str, float]:
    """(average rank - 0.5) / n, ranks ascending, ties share the average rank."""
    items = sorted(values.items(), key=lambda kv: (kv[1], kv[0]))
    n, out, i = len(items), {}, 0
    while i < n:
        j = i
        while j + 1 < n and items[j + 1][1] == items[i][1]:
            j += 1
        avg = (i + 1 + j + 1) / 2.0
        for k in range(i, j + 1):
            out[items[k][0]] = (avg - 0.5) / n
        i = j + 1
    return out


def choose_sectors(covered: Sequence[Dict[str, Any]], proto: Dict[str, Any],
                   fixed: Optional[Sequence[str]] = None) -> Tuple[List[str], Dict[str, int]]:
    counts: Dict[str, int] = {}
    for r in covered:
        counts[r["sector"]] = counts.get(r["sector"], 0) + 1
    if fixed:
        return list(fixed), counts
    order = sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))
    return [s for s, _n in order[: int(proto["ranking"]["sectors"])]], counts


def rank_and_select(covered: Sequence[Dict[str, Any]], sectors: Sequence[str], proto: Dict[str, Any]) -> None:
    per = int(proto["ranking"]["per_sector"])
    for sector in sectors:
        group = [r for r in covered if r["sector"] == sector]
        if not group:
            continue
        p_rev = percentiles({r["symbol"]: r["revision"] for r in group})
        p_mom = percentiles({r["symbol"]: r["momentum"] for r in group})
        p_up = percentiles({r["symbol"]: r["upside"] for r in group})
        for r in group:
            s = r["symbol"]
            r["ranked"] = True
            r["pct_revision"], r["pct_momentum"], r["pct_upside"] = p_rev[s], p_mom[s], p_up[s]
            r["score_challenger"] = (p_rev[s] + p_mom[s]) / 2.0
            r["score_comparator"] = p_up[s]
        for score, rank, mark in (("score_challenger", "rank_challenger", "sel_challenger"),
                                  ("score_comparator", "rank_comparator", "sel_comparator")):
            order = sorted(group, key=lambda r: (-r[score], -(r.get("market_cap") or 0.0), r["symbol"]))
            for pos, r in enumerate(order, start=1):
                r[rank] = pos
                r[mark] = pos <= per


# --------------------------------------------------------------------- BigQuery
def ensure_tables(session: Any, project: str, dataset: str) -> None:
    for table, spec in TABLES.items():
        asd.ensure_table(session, project, dataset, table, spec=spec)


def seals(session: Any, project: str, dataset: str, location: str) -> Dict[int, Dict[str, Any]]:
    """{cohort: manifest} of the seals that exist; {} before the first write."""
    if not cs.table_present(session, project, dataset, TABLE_ATTEMPTS):
        return {}
    rows = cs.query_all(session, project, location,
                        f"SELECT capture_id, cohort, manifest, manifest_sha256 FROM `{project}.{dataset}.{TABLE_ATTEMPTS}` "
                        "WHERE sealed AND complete AND mode = 'seal' ORDER BY finished_at", label=QUERY_LABEL)
    out: Dict[int, Dict[str, Any]] = {}
    for r in rows:
        try:                                      # 1.1.0 (ChatGPT): a seal that cannot be read is never "no seal"
            text = str(r.get("manifest") or "")
            cid, m = int(r["cohort"]), json.loads(text)
            if not isinstance(m, dict) or not m:
                raise ValueError("empty")
        except (TypeError, ValueError, KeyError):
            raise RuntimeError("a seal row carries a cohort or a manifest that cannot be read; nothing is read") from None
        # ... and a seal is accepted only as written: its digest, its cohort, its mode and its capture
        if (sha(text.encode("utf-8")) != r.get("manifest_sha256") or m.get("cohort") != cid
                or m.get("mode") != "seal" or m.get("capture_id") != r.get("capture_id")):
            raise RuntimeError(f"the seal of cohort {cid} does not match its digest or its identity; nothing is read")
        out.setdefault(cid, m)
    return out


def dry_run_done(session: Any, project: str, dataset: str, location: str, day: str) -> bool:
    if not cs.table_present(session, project, dataset, TABLE_ATTEMPTS):
        return False
    rows = cs.query_all(session, project, location,
                        f"SELECT COUNT(*) AS n FROM `{project}.{dataset}.{TABLE_ATTEMPTS}` "
                        f"WHERE mode = 'dry_run' AND complete AND DATE(started_at) = DATE '{day}' "
                        "AND IFNULL(reason, '') NOT LIKE 'limited%'", label=QUERY_LABEL)
    return bool(rows) and int(float(rows[0].get("n") or 0)) > 0


LOST_COMPLETE = "aborted after a complete read, before its inputs were locked"
ABORTED_READING = "aborted while reading"
INPUTS_SYMBOL, INPUTS_GRP = "__inputs__", "inputs"
_CAPTURE_ID = re.compile(r"jt-[0-9TZ]+-[0-9a-f]{8}")


def _true(v: Any) -> bool:
    return v is True or str(v).strip().lower() == "true"


def window_state(session: Any, project: str, dataset: str, location: str, cohort_id: int) -> Dict[str, Any]:
    """1.1.0 (Q-C2, ChatGPT's rule): what the rows prove about every earlier attempt of the cohort.
    incomplete  the attempt recorded its own end without a complete read: retried, and disclosed
    resumable   its inputs were locked complete and it has no end: the next run finishes THAT capture
    lost        it reserved and neither locked its inputs nor recorded an end, or it recorded that it lost a
                complete read before the lock: completeness cannot be established - the cohort is inconclusive"""
    out: Dict[str, Any] = {"incomplete": 0, "resumable": [], "lost": []}
    if not cs.table_present(session, project, dataset, TABLE_ATTEMPTS):
        return out
    rows = cs.query_all(session, project, location,
                        "SELECT capture_id, mode, complete, reason, manifest, manifest_sha256, protocol_sha256, "
                        "script_version, started_at, finished_at "
                        f"FROM `{project}.{dataset}.{TABLE_ATTEMPTS}` WHERE cohort = {int(cohort_id)} "
                        "ORDER BY started_at", label=QUERY_LABEL)
    by: Dict[str, Dict[str, Dict[str, Any]]] = {}
    for r in rows:
        by.setdefault(str(r.get("capture_id")), {}).setdefault(str(r.get("mode")), r)
    for cid, m in by.items():
        if "reserved" not in m:
            continue
        fin = m.get("seal")
        if fin is not None:
            if not _true(fin.get("complete")) and str(fin.get("reason") or "").startswith(LOST_COMPLETE):
                out["lost"].append(cid)
            elif not _true(fin.get("complete")):
                out["incomplete"] += 1
        elif "locked" in m:
            out["resumable"].append(m["locked"])
        else:
            out["lost"].append(cid)
    return out

def universe(session: Any, project: str, dataset: str, location: str) -> Tuple[List[Dict[str, Any]], Optional[str]]:
    """Every US equity on the archive's latest universe snapshot, by symbol."""
    rows = cs.query_all(session, project, location,
                        "SELECT symbol, MAX(market_cap) AS cap, MAX(current_price) AS px, "
                        "CAST(MAX(snapshot_date) AS STRING) AS snap "
                        f"FROM `{project}.{dataset}.{UNIVERSE_TABLE}` "
                        "WHERE symbol LIKE '%.US' AND asset_class = 'EQUITY' GROUP BY symbol ORDER BY symbol",
                        label=QUERY_LABEL)
    out = [{"symbol": str(r["symbol"]), "list_market_cap": num(r.get("cap")), "list_price": num(r.get("px"))}
           for r in rows if r.get("symbol")]
    snap = max((str(r.get("snap") or "") for r in rows), default="") or None
    return out, snap


JOB_WAIT_S = 900.0          # 1.1.0: how long a run waits for an earlier write of the same capture to finish


def _job_get(session: Any, project: str, location: str, job_id: str) -> Optional[Dict[str, Any]]:
    """A BigQuery job by its id; None when no such job exists. Any other answer stops the run."""
    resp = session.get(f"{asd.BQ_API}/projects/{project}/jobs/{job_id}", params={"location": location}, timeout=60)
    code = getattr(resp, "status_code", None)
    if code == 404:
        return None
    if code != 200:
        raise RuntimeError(f"job check: {ams._err(resp)}")
    return resp.json() or {}


def _job_wait(session: Any, project: str, location: str, job_id: str, sleep: Callable[[float], None],
              clock: Callable[[], float]) -> Dict[str, Any]:
    deadline = clock() + JOB_WAIT_S
    while True:
        job = _job_get(session, project, location, job_id)
        if job is None:
            raise RuntimeError(f"the write job {job_id} disappeared")
        if (job.get("status") or {}).get("state") == "DONE":
            return job
        if clock() > deadline:
            raise RuntimeError(f"an earlier write of this capture ({job_id}) is still running; nothing more is written")
        sleep(5.0)


def _load_job(session: Any, project: str, dataset: str, location: str, table: str, rows: List[Dict[str, Any]],
              job_id: str, sleep: Callable[[float], None], clock: Callable[[], float]) -> Dict[str, Any]:
    """Submit one append load under `job_id` and wait for it; a job of that id that already exists is waited for
    instead (BigQuery refuses a second job with the same id, so a retried write can never be applied twice)."""
    data = ams.ndjson(rows)
    config = {
        "jobReference": {"projectId": project, "jobId": job_id, "location": location},
        "configuration": {"load": {
            "destinationTable": {"projectId": project, "datasetId": dataset, "tableId": table},
            "sourceFormat": "NEWLINE_DELIMITED_JSON", "writeDisposition": "WRITE_APPEND",
            "createDisposition": "CREATE_NEVER", "schema": {"fields": TABLES[table][0]}, "maxBadRecords": 0,
        }, "labels": {"tfb": "january-test-seal"}},
    }
    start = session.post(f"{asd.BQ_UPLOAD}/projects/{project}/jobs?uploadType=resumable", json=config, timeout=60,
                         headers={"X-Upload-Content-Type": "application/octet-stream",
                                  "X-Upload-Content-Length": str(len(data))})
    if start.status_code == 409:
        return _job_wait(session, project, location, job_id, sleep, clock)
    if start.status_code not in (200, 201):
        raise RuntimeError(f"load {table}: start {ams._err(start)}")
    headers = getattr(start, "headers", {}) or {}
    url = headers.get("Location") or headers.get("location")
    if not url:
        raise RuntimeError(f"load {table}: no upload session")
    put = session.put(url, data=data, timeout=600, headers={"Content-Type": "application/octet-stream"})
    if put.status_code not in (200, 201, 409):
        raise RuntimeError(f"load {table}: upload {ams._err(put)}")
    return _job_wait(session, project, location, job_id, sleep, clock)


def load_once(session: Any, project: str, dataset: str, location: str, table: str, rows: List[Dict[str, Any]],
              base: str, sleep: Callable[[float], None] = time.sleep,
              clock: Callable[[], float] = time.monotonic) -> int:
    """1.1.0 (ChatGPT: a timed-out append that completed later duplicated a book). Append `rows` exactly once under
    the chain of job ids base, base_r1, base_r2, ...: every job of the chain that exists is waited for; one that
    succeeded means the rows are stored (a load is all or nothing), and nothing is written again; only after every
    earlier job is known to have failed is the next id used. Returns the rows this call loaded (0 if already there)."""
    k = 0
    while True:
        job_id = base if k == 0 else f"{base}_r{k}"
        job = _job_get(session, project, location, job_id)
        if job is None:
            job = _load_job(session, project, dataset, location, table, rows, job_id, sleep, clock)
            status = job.get("status") or {}
            if status.get("errorResult"):
                raise RuntimeError(f"load {table}: " + str(status["errorResult"].get("message", "failed"))[:300])
            return int(((job.get("statistics") or {}).get("load") or {}).get("outputRows") or len(rows))
        if (job.get("status") or {}).get("state") != "DONE":
            job = _job_wait(session, project, location, job_id, sleep, clock)
        if not (job.get("status") or {}).get("errorResult"):
            return 0
        k += 1


def load_chunks(session: Any, project: str, dataset: str, location: str, table: str,
                rows: List[Dict[str, Any]], base: str, limit: int = RAW_CHUNK_BYTES) -> int:
    """Append `rows` in loads of at most `limit` bytes of payload each, each made once (load_once, ids base_c<i>)."""
    done, chunk, size, part = 0, [], 0, 0
    for r in rows:
        weight = len(r.get("payload") or "") + 600
        if chunk and size + weight > limit:
            done += load_once(session, project, dataset, location, table, chunk, f"{base}_c{part}")
            chunk, size, part = [], 0, part + 1
        chunk.append(r)
        size += weight
    if chunk:
        done += load_once(session, project, dataset, location, table, chunk, f"{base}_c{part}")
    return done

# --------------------------------------------------------------------- the capture
NAME_FIELDS = [f["name"] for f in SCHEMA_NAMES]
DIGEST_SKIP = ("capture_id", "capture_date")


def there(r: Dict[str, Any], field: str) -> bool:
    """1.1.1: the field carries a value. A zero is a filler, except for momentum: a price may be where it was."""
    v = r.get(field)
    return v not in (None, "") and (v != 0 or field == "momentum")


def read_inputs(source: Any, names: Sequence[Dict[str, Any]], *, proto: Dict[str, Any], mode: str,
                cohort: Optional[Dict[str, Any]], now_fn: Callable[[], _dt.datetime],
                sleep: Callable[[float], None] = time.sleep, pause: float = 0.1, limit: int = 0,
                progress: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Read everything and decide complete or not; nothing is ranked here (1.1.0, Q-C2).
    Returns {complete, reason, price_date, raw, counts, started_at, finished_at, inputs?}; `inputs` (every screened
    name as read, the names asked for, the capture day) is present once the names were read."""
    started = now_fn()
    cap = proto["capture"]
    raw: List[Dict[str, Any]] = []

    def keep(symbol: str, grp: str, ans: Dict[str, Any]) -> None:
        text = ans.get("text") or ""
        raw.append({"symbol": symbol, "grp": grp, "status": ans["status"], "attempts": int(ans.get("tries") or 0),
                    "http_status": ans.get("http"), "endpoint": ans["endpoint"], "params": ans.get("params"),
                    "started_at": ans["started_at"], "finished_at": ans["finished_at"],
                    "payload_sha256": sha(text.encode("utf-8")) if text else None, "payload": text or None})

    result: Dict[str, Any] = {"complete": False, "reason": None, "price_date": None, "rows": [], "raw": raw,
                              "counts": {"screened": len(names)}, "funnel": {}, "sectors": [], "sector_counts": {},
                              "started_at": started}
    if len(names) < int(proto["universe"].get("min_list_names") or 0):
        result.update(reason="the universe list is short", finished_at=now_fn())
        return result
    first_unreadable: Dict[str, str] = {}      # per request group: the kind of error and where, never a value
    result["unreadable_first"] = first_unreadable
    cal_symbol = str(proto["calendar"]["symbol"])
    prog = progress if progress is not None else {}
    prog.update(needed=None, answers=0)      # 1.1.0: an answer counts the moment it arrives, before it is processed
    ans = source.bars(cal_symbol)
    prog["answers"] += 1
    keep(cal_symbol, "calendar", ans)
    sessions: List[str] = []
    if ans["status"] == "ok":
        try:
            sessions = [b["date"] for b in source.parse_bars(ans["text"], int(now_fn().timestamp()))[0]]
        except Exception as exc:  # noqa: BLE001 - a calendar that cannot be read did not answer
            sessions = []
            first_unreadable.setdefault("calendar", f"{type(exc).__name__} at {where(exc)}")
    need = int(proto["factors"]["momentum"]["far"]) + 1
    if len(sessions) < need:
        result.update(reason="the calendar did not answer", finished_at=now_fn())
        return result
    price_date = sessions[-1]
    result["price_date"] = price_date
    # 1.1.0: the calendar listing must hold exactly NYSE's sessions, to the last completed one, before any name is read
    last_done = cs.last_completed_session(started)
    span = max(int(proto["universe"]["history_sessions"]), need)
    expected = cs.nyse_sessions(price_date, span)
    if price_date != last_done:
        bad = f"the calendar's last session is {price_date}; NYSE's last completed session is {last_done}"
    elif expected is None:
        bad = f"NYSE's frozen calendar does not hold the {span} sessions to {price_date}"
    else:
        bad = cs.calendar_mismatch(cal_symbol, sessions, expected)
    if bad:
        result.update(reason=bad, finished_at=now_fn())
        return result
    capture_day = started.strftime("%Y-%m-%d")

    rows = [dict(n, fail=None, eligible=False, covered=False, ranked=False,
                 sel_challenger=False, sel_comparator=False) for n in names]
    candidates = [r for r in rows if prescreen_fail(r, proto) is None]
    least = int(proto["universe"].get("min_band_names") or 0)
    if len(candidates) < least:                                 # 1.1.1: the list itself is thin: no name is asked for
        result["counts"].update(candidates=len(candidates))
        result.update(reason=f"only {len(candidates)} names of the list are inside the prescreen band; the least is {least}",
                      finished_at=now_fn())
        return result
    if limit and limit > 0:
        candidates = candidates[:limit]
    wanted = {r["symbol"] for r in candidates}
    failed = unreadable = 0
    period = str(proto["factors"]["revision"]["period"])
    budget_s = float(cap["max_hours"]) * 3600.0
    n_read = 0
    prog["needed"] = 1 + 2 * len(candidates)                # 1.1.0: every request of this capture, the calendar's too
    for r in candidates:
        if (now_fn() - started).total_seconds() > budget_s:     # 1.1.0: stop and say so, before the job is killed
            break
        n_read += 1
        bars_ans = source.bars(r["symbol"])
        prog["answers"] += 1
        keep(r["symbol"], "bars", bars_ans)
        r["bars_status"] = bars_ans["status"]
        if bars_ans["status"] == "ok":
            try:
                bars, splits = source.parse_bars(bars_ans["text"], int(now_fn().timestamp()))
                bad = bars_shape_error(bars)                                 # 1.1.0: read, never assumed
                if bad:
                    raise ValueError(bad)
                facts = bar_facts(bars, splits, sessions, price_date, proto) if bars else None
            except Exception as exc:  # noqa: BLE001 - an answer that cannot be read is a failed request, for this name only
                facts, r["bars_status"] = None, "failed"
                unreadable += 1
                first_unreadable.setdefault("bars", f"{type(exc).__name__} at {where(exc)}")
            if facts is not None:
                r.update(facts)
            elif r["bars_status"] == "ok":
                r["bars_status"] = "no_data"
        fund_ans = source.fundamentals(r["symbol"])
        prog["answers"] += 1
        keep(r["symbol"], "fundamentals", fund_ans)
        r["fundamentals_status"] = fund_ans["status"]
        if fund_ans["status"] == "ok":
            try:
                obj = json.loads(fund_ans["text"])
                bad = fundamentals_shape_error(obj)                     # 1.1.0: an error answer is not an answer
                if bad:
                    raise ValueError(bad)
                fields = parse_fundamentals(obj, period) if isinstance(obj, dict) and obj else None
            except Exception as exc:  # noqa: BLE001 - the same rule for the fundamentals answer
                fields, r["fundamentals_status"] = None, "failed"
                unreadable += 1
                first_unreadable.setdefault("fundamentals", f"{type(exc).__name__} at {where(exc)}")
            if fields is not None:
                r.update(fields)
            elif r["fundamentals_status"] == "ok":
                r["fundamentals_status"] = "no_data"
        if "failed" in (r["bars_status"], r["fundamentals_status"]):
            failed += 1
        sleep(pause)

    finished = now_fn()
    result["finished_at"] = finished
    present = {f: sum(1 for r in candidates if there(r, f)) for f in READ_FIELDS}
    result["counts"].update(candidates=len(candidates), failed=failed, unreadable=unreadable, present=present)
    hours = (finished - started).total_seconds() / 3600.0
    thin = [f for f in READ_FIELDS if present[f] < float(cap["min_present_share"]) * len(candidates)]
    reason = None
    if not candidates:
        reason = "no name inside the prescreen band"
    elif n_read < len(candidates):
        reason = (f"the capture stopped reading after {float(cap['max_hours']):.1f} hours (the limit); "
                  f"{n_read} of {len(candidates)} names read")
    elif failed > float(cap["max_failed_share"]) * len(candidates):
        reason = f"{failed} of {len(candidates)} names failed; the limit is {float(cap['max_failed_share']):.1%}"
    elif hours > float(cap["max_hours"]):
        reason = f"the capture took {hours:.1f} hours; the limit is {float(cap['max_hours']):.0f}"
    elif thin:                                               # 1.1.1: decided before the lock, so the window can retry
        reason = (f"too few of the {len(candidates)} names carry " + ", ".join(f"{f} ({present[f]})" for f in thin)
                  + f"; the least is {float(cap['min_present_share']):.0%}")
    elif mode == "seal" and cohort is not None:
        if price_date != cohort["price_date"]:
            reason = f"the price date found is {price_date}; the cohort's is {cohort['price_date']}"
        elif finished >= parse_ts(cohort["deadline"]):
            reason = "the capture ended after the deadline"
    result["complete"], result["reason"] = reason is None, reason
    result["inputs"] = {"rows": rows, "wanted": sorted(wanted), "capture_day": capture_day}
    return result


def freeze(res: Dict[str, Any]) -> bytes:
    """1.1.0 (Q-C2): a capture's immutable inputs in one byte form - every screened name as read (list fields,
    request statuses, provider fields, bar facts), the names asked for, the capture day, the price date, the counts
    and the completeness, all decided before any ranking. A seal ranks only these bytes, read back."""
    inp = res["inputs"]
    return canonical({"rows": inp["rows"], "wanted": inp["wanted"], "capture_day": inp["capture_day"],
                      "price_date": res.get("price_date"), "counts": res["counts"], "complete": bool(res["complete"]),
                      "reason": res.get("reason"), "started_at": stamp(res["started_at"]),
                      "finished_at": stamp(res["finished_at"]), "unreadable_first": res.get("unreadable_first") or {}})


def rank_frozen(frozen: Dict[str, Any], proto: Dict[str, Any],
                fixed_sectors: Optional[Sequence[str]]) -> Dict[str, Any]:
    """The funnel of every name and, for a complete capture, the ranks - from frozen inputs only (1.1.0)."""
    rows, wanted, capture_day = frozen["rows"], set(frozen["wanted"]), frozen["capture_day"]
    complete = bool(frozen["complete"])
    # the funnel is recorded for every capture; ranks only for a complete one
    for r in rows:
        r["fail"] = prescreen_fail(r, proto)
        if r["fail"] is None:
            r["fail"] = eligibility_fail(r, proto) if r["symbol"] in wanted else "outside_limit"
    share_classes(rows)
    for r in rows:
        r["eligible"] = r["fail"] is None
        if r["eligible"]:
            r["fail"] = coverage_fail(r, proto, capture_day)
            r["covered"] = r["fail"] is None
    covered = [r for r in rows if r["covered"]]
    sectors, sector_counts = choose_sectors(covered, proto, fixed_sectors)
    if complete:
        rank_and_select(covered, sectors, proto)
    for r in rows:
        if r["covered"] and not r["ranked"]:
            r["fail"] = "sector_not_chosen" if complete else "capture_incomplete"
    funnel: Dict[str, int] = {}
    for r in rows:
        key = r["fail"] or "ranked"
        funnel[key] = funnel.get(key, 0) + 1
    counts = dict(frozen["counts"], eligible=sum(1 for r in rows if r["eligible"]), covered=len(covered),
                  ranked=sum(1 for r in rows if r["ranked"]))
    return {"rows": rows, "funnel": funnel, "sectors": sectors, "sector_counts": sector_counts, "counts": counts}


def capture(source: Any, names: Sequence[Dict[str, Any]], *, proto: Dict[str, Any], mode: str,
            cohort: Optional[Dict[str, Any]], fixed_sectors: Optional[Sequence[str]],
            now_fn: Callable[[], _dt.datetime], sleep: Callable[[float], None] = time.sleep,
            pause: float = 0.1, limit: int = 0) -> Dict[str, Any]:
    """Read everything, decide complete or not, freeze the inputs, then (and only then) rank the frozen bytes.
    Returns {complete, reason, price_date, rows, raw, counts, funnel, sectors, sector_counts, frozen?}."""
    res = read_inputs(source, names, proto=proto, mode=mode, cohort=cohort, now_fn=now_fn, sleep=sleep,
                      pause=pause, limit=limit)
    if "inputs" in res:
        res["frozen"] = freeze(res)
        res.update(rank_frozen(json.loads(res["frozen"]), proto, fixed_sectors))
    return res


_NAME_TYPES = {f["name"]: f["type"] for f in SCHEMA_NAMES}


def _norm(kind: str, v: Any) -> Any:
    if v is None or v == "":
        return None
    if kind == "BOOLEAN":
        return v is True or str(v).strip().lower() == "true"
    if kind == "INTEGER":
        return int(float(v))
    if kind == "FLOAT":
        return float(v)
    if kind == "DATE":
        return str(v)[:10]
    return str(v)


def same_name_row(stored: Dict[str, Any], mine: Dict[str, Any]) -> bool:
    """1.1.0 (ChatGPT): a name row already stored equals the one built here in EVERY column but the capture's own
    two, read alike from BigQuery's text values (floats to 12 significant digits, the extra JSON parsed)."""
    for name, kind in _NAME_TYPES.items():
        if name in ("capture_id", "capture_date"):
            continue
        a, b = _norm(kind, stored.get(name)), _norm(kind, mine.get(name))
        if name == "extra" and a is not None and b is not None:
            try:
                a, b = json.loads(a), json.loads(b)
            except ValueError:
                return False
        if kind == "FLOAT" and a is not None and b is not None:
            if not (math.isclose(a, b, rel_tol=1e-12, abs_tol=1e-12) or (math.isnan(a) and math.isnan(b))):
                return False
        elif a != b:
            return False
    return True

def name_row(r: Dict[str, Any], capture_id: str, capture_day: str) -> Dict[str, Any]:
    row = {k: r.get(k) for k in NAME_FIELDS}
    row.update(capture_id=capture_id, capture_date=capture_day, first_failing_rule=r.get("fail"),
               eligible=bool(r.get("eligible")), covered=bool(r.get("covered")), ranked=bool(r.get("ranked")),
               sel_challenger=bool(r.get("sel_challenger")), sel_comparator=bool(r.get("sel_comparator")))
    row["extra"] = json.dumps({"bars_status": r.get("bars_status"), "fundamentals_status": r.get("fundamentals_status"),
                               "delisted": r.get("delisted"), "vendor_updated_at": r.get("vendor_updated_at"),
                               "listing_country": r.get("listing_country"), "home_category": r.get("home_category"),
                               "target_date": "target publication date unavailable"}, sort_keys=True)
    return row


def build_manifest(res: Dict[str, Any], *, proto: Dict[str, Any], proto_sha: str, capture_id: str, mode: str,
                   cohort: Optional[Dict[str, Any]], names: Sequence[Dict[str, Any]],
                   universe_snapshot: Optional[str], commit: str,
                   window: Optional[Dict[str, Any]] = None, raw_digest: Optional[str] = None) -> Dict[str, Any]:
    ordered = sorted(names, key=lambda r: r["symbol"])
    plain = [{k: v for k, v in r.items() if k not in DIGEST_SKIP} for r in ordered]
    ranks = [[r["symbol"], r.get("sector"), r.get("pct_revision"), r.get("pct_momentum"), r.get("pct_upside"),
              r.get("score_challenger"), r.get("score_comparator"), r.get("rank_challenger"), r.get("rank_comparator")]
             for r in ordered if r.get("ranked")]
    chal = sorted(r["symbol"] for r in ordered if r.get("sel_challenger"))
    comp = sorted(r["symbol"] for r in ordered if r.get("sel_comparator"))
    out = {
        "protocol": proto.get("protocol"), "protocol_version": proto.get("version"),
        "protocol_status": proto.get("status"), "protocol_sha256": proto_sha,
        "script": "january_test_seal", "script_version": __version__, "code_commit": commit or None,
        "script_sha256": SCRIPT_SHA,
        "capture_id": capture_id, "mode": mode, "cohort": int(cohort["id"]) if cohort else None,
        "price_date": res.get("price_date"), "started_at": stamp(res["started_at"]),
        "finished_at": stamp(res["finished_at"]), "universe_snapshot": universe_snapshot,
        "complete": bool(res["complete"]), "reason": res.get("reason"),
        "counts": res["counts"], "funnel": res["funnel"],
        "sectors": list(res["sectors"]), "sector_counts": res["sector_counts"],
        "selected": {"challenger": len(chal), "comparator": len(comp), "shared": len(set(chal) & set(comp))},
        "digests": {"raw": raw_digest or raw_digest_of(res["raw"]), "names": sha(canonical(plain)),
                    "rankings": sha(canonical(ranks)),
                    "selections": sha(canonical({"challenger": chal, "comparator": comp}))},
    }
    if window is not None:          # 1.1.0, seal captures only: earlier attempts in the window that never finished
        out["window"] = dict(window)
    return out


# --------------------------------------------------------------------- run
def attempt_row(capture_id: str, mode: str, cohort: Optional[Dict[str, Any]], started: str, finished: str, *,
                proto: Dict[str, Any], proto_sha: str, commit: str, run_id: str, complete: bool = False,
                sealed: bool = False, reason: Optional[str] = None, price_date: Optional[str] = None,
                counts: Optional[Dict[str, Any]] = None, manifest: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """One row of jt_capture_attempts. Modes: reserved (a capture is starting, 1.1.0), locked (its complete inputs
    are stored and ranking follows, 1.1.0), seal or dry_run (the capture's end)."""
    c = counts or {}
    text = canonical(manifest).decode("utf-8") if manifest is not None else None
    return {"capture_id": capture_id, "mode": mode, "cohort": int(cohort["id"]) if cohort else None,
            "started_at": started, "finished_at": finished, "price_date": price_date, "complete": bool(complete),
            "sealed": bool(sealed), "reason": reason, "screened": c.get("screened"), "candidates": c.get("candidates"),
            "failed": c.get("failed"), "eligible": c.get("eligible"), "covered": c.get("covered"),
            "ranked": c.get("ranked"), "protocol_version": str(proto.get("version")), "protocol_sha256": proto_sha,
            "script_version": __version__, "code_commit": commit or None,
            "manifest_sha256": sha(text.encode("utf-8")) if text else None, "manifest": text,
            "run_id": run_id or None}


def load_attempt(session: Any, project: str, dataset: str, location: str, row: Dict[str, Any], run_id: str,
                 kind: Optional[str] = None) -> None:
    """One attempts row, written once under the job chain jt_<capture>_<kind> (reserved, locked or end)."""
    kind = kind or ("end" if row["mode"] in ("seal", "dry_run") else row["mode"])
    load_once(session, project, dataset, location, TABLE_ATTEMPTS, [row], f"{row['capture_id']}_{kind}")


def _record_end(session: Any, project: str, dataset: str, location: str, row: Dict[str, Any], run_id: str) -> None:
    """Record an attempt's end after a failure; a failure to record is logged and never hides the first one."""
    try:
        load_attempt(session, project, dataset, location, row, run_id)
    except Exception as exc:  # noqa: BLE001
        _out(f"the end of this attempt could not be recorded ({type(exc).__name__}); the cohort's next run will "
             "find it interrupted")


def raw_digest_of(raw: Sequence[Dict[str, Any]]) -> str:
    lines = sorted(f"{x['grp']}|{x['symbol']}|{x['status']}|{x['payload_sha256'] or ''}" for x in raw
                   if x.get("grp") != INPUTS_GRP)
    return sha("\n".join(lines).encode("utf-8"))


def inputs_raw_row(capture_id: str, capture_day: str, frozen: bytes, started: str, finished: str) -> Dict[str, Any]:
    """1.1.0: the frozen inputs, stored as one row of jt_capture_raw before any ranking."""
    text = frozen.decode("utf-8")
    return {"capture_id": capture_id, "capture_date": capture_day, "symbol": INPUTS_SYMBOL, "grp": INPUTS_GRP,
            "status": "ok", "attempts": 0, "http_status": None, "endpoint": "january_test_seal: inputs before ranking",
            "params": None, "started_at": started, "finished_at": finished,
            "payload_sha256": sha(frozen), "payload": text}

def run(session: Any, source_for: Callable[[Dict[str, Any]], Any], *, proto: Dict[str, Any], proto_sha: str,
        project: str, dataset: str, location: str, forced: str = "auto", write: bool = False, limit: int = 0,
        now_fn: Callable[[], _dt.datetime] = _utcnow, sleep: Callable[[float], None] = time.sleep,
        budget: Optional[Callable[[int, float, str], Tuple[bool, str]]] = None,
        run_id: str = "", commit: str = "") -> int:
    now = now_fn()
    existing = seals(session, project, dataset, location)
    done_today = forced == "auto" and dry_run_done(session, project, dataset, location, now.strftime("%Y-%m-%d"))
    mode, cohort, why = decide(proto, now, existing.keys(), done_today, forced)
    _out(f"protocol {proto.get('version')} ({proto.get('status')}), sha256 {proto_sha}")
    _out(f"{mode}: {why}")
    if mode == "idle":
        return 0
    if mode == "refused":
        return 1
    if mode == "seal" and not write:
        _out("a seal needs --write; nothing was read")
        return 2
    fixed = None
    if mode == "seal" and int(cohort["id"]) > 1:
        first = existing.get(1) or {}
        fixed = list(first.get("sectors") or [])
        if not fixed:
            _out("the first seal carries no sectors; nothing was read")
            return 1
        # 1.1.0 (ChatGPT): both cohorts run under one protocol file and one selection code
        if first.get("protocol_sha256") != proto_sha or first.get("script_sha256") != SCRIPT_SHA:
            _out("the first seal was made under another protocol file or another version of this code; the second "
                 "cohort must run under the same ones; nothing was read")
            return 1
    earlier: Dict[str, Any] = {"incomplete": 0, "resumable": [], "lost": []}
    if mode == "seal":                                # 1.1.0 (Q-C2): what the cohort's earlier attempts prove
        earlier = window_state(session, project, dataset, location, int(cohort["id"]))
        if earlier["lost"]:
            _out(f"cohort {cohort['id']} is inconclusive: {len(earlier['lost'])} earlier attempt(s) in its window "
                 "stopped without locking their inputs or recording their end, so whether a complete capture came "
                 "first cannot be established; nothing is read")
            return 1
        if earlier["resumable"]:
            return resume(session, earlier["resumable"][0], project=project, dataset=dataset, location=location,
                          cohort=cohort, fixed=fixed, window={"earlier_incomplete": earlier["incomplete"]},
                          proto=proto, proto_sha=proto_sha, commit=commit, run_id=run_id)
        if earlier["incomplete"]:
            _out(f"earlier attempts in this window that ended incomplete: {earlier['incomplete']}")
    names, snapshot = universe(session, project, dataset, location)
    _out(f"universe list: {len(names)} names (snapshot {snapshot})")
    planned = sum(1 for n in names if prescreen_fail(n, proto) is None)
    planned = min(planned, limit) if limit and limit > 0 else planned
    if budget is not None:
        share = SEAL_BUDGET_SHARE if mode == "seal" else asd.max_share()
        ok, note = budget(planned * COST_FUNDAMENTALS, share, now.strftime("%Y-%m-%d"))
        _out(note)
        if not ok and mode != "seal":
            _out("the provider's day cannot carry a dry run now; nothing was read")
            return 1
    capture_id = "jt-%s-%s" % (now.strftime("%Y%m%dT%H%M%SZ"), uuid.uuid4().hex[:8])
    kw = dict(proto=proto, proto_sha=proto_sha, commit=commit, run_id=run_id)
    if write:
        # 1.1.0 (Q-C2): the attempt is on record before the first provider request
        ensure_tables(session, project, dataset)
        load_attempt(session, project, dataset, location,
                     attempt_row(capture_id, "reserved", cohort, stamp(now), stamp(now), reason="a capture is starting",
                                 **kw), run_id)
        _out("reserved: the attempt is on record before any provider request")
    progress: Dict[str, Any] = {}
    try:
        res = read_inputs(source_for(proto), names, proto=proto, mode=mode, cohort=cohort, now_fn=now_fn, sleep=sleep,
                          limit=limit if mode == "dry_run" else 0, progress=progress)
    except Exception as exc:
        if write:
            # ChatGPT: retried only where incompleteness is positively established - a request never answered
            needed, answered = progress.get("needed"), int(progress.get("answers") or 0)
            if needed is None or answered < int(needed):
                why = (f"{ABORTED_READING} after {answered} of {needed if needed is not None else 'the'} answers "
                       f"({type(exc).__name__})")
            else:
                why = f"{LOST_COMPLETE}: every request answered, then {type(exc).__name__}"
            _record_end(session, project, dataset, location,
                        attempt_row(capture_id, mode, cohort, stamp(now), stamp(now_fn()), reason=why, **kw), run_id)
        raise
    capture_day = res["started_at"].strftime("%Y-%m-%d")
    if limit and mode == "dry_run" and res["complete"]:
        res["reason"] = f"limited to {limit} names"
    frozen = freeze(res) if "inputs" in res else None
    raw_digest = raw_digest_of(res["raw"])
    if write:
        try:
            for x in res["raw"]:
                x.update(capture_id=capture_id, capture_date=capture_day)
            raw_rows = list(res["raw"])
            if frozen is not None:
                raw_rows.append(inputs_raw_row(capture_id, capture_day, frozen, stamp(res["started_at"]),
                                               stamp(res["finished_at"])))
            n_raw = load_chunks(session, project, dataset, location, TABLE_RAW, raw_rows, f"{capture_id}_raw")
            if res["complete"]:                       # the lock: complete inputs stored, ranking follows
                load_attempt(session, project, dataset, location,
                             attempt_row(capture_id, "locked", cohort, stamp(res["started_at"]),
                                         stamp(res["finished_at"]), complete=True, price_date=res.get("price_date"),
                                         reason="the inputs are stored; ranking follows", counts=res["counts"],
                                         manifest={"inputs_sha256": sha(frozen), "raw_digest": raw_digest,
                                                   "capture_day": capture_day, "price_date": res.get("price_date"),
                                                   "universe_snapshot": snapshot, "protocol_sha256": proto_sha,
                                                   "script_sha256": SCRIPT_SHA, "script_version": __version__},
                                         **kw), run_id)
                _out("locked: the complete inputs are stored before any ranking")
        except Exception as exc:
            why = LOST_COMPLETE if res["complete"] else "aborted before its end was recorded"
            _record_end(session, project, dataset, location,
                        attempt_row(capture_id, mode, cohort, stamp(res["started_at"]), stamp(now_fn()),
                                    reason=f"{why} ({type(exc).__name__})", counts=res["counts"],
                                    price_date=res.get("price_date"), **kw), run_id)
            raise
    else:
        n_raw = 0
    window = {"earlier_incomplete": earlier["incomplete"], "resumed": False} if mode == "seal" else None
    return finish(session, capture_id, frozen, res, raw_digest, n_raw, project=project, dataset=dataset,
                  location=location, mode=mode, cohort=cohort, fixed=fixed, snapshot=snapshot, window=window,
                  write=write, **kw)


def verify_stored_names(session: Any, project: str, dataset: str, location: str, capture_id: str,
                        name_rows: Sequence[Dict[str, Any]]) -> None:
    """1.1.0: the names stored for the capture are exactly these rows - one per name, equal in every column."""
    if not _CAPTURE_ID.fullmatch(capture_id):
        raise RuntimeError("a capture id of an unexpected shape; nothing is sealed")
    stored = cs.query_all(session, project, location,
                          f"SELECT {', '.join(NAME_FIELDS)} FROM `{project}.{dataset}.{TABLE_NAMES}` "
                          f"WHERE capture_id = '{capture_id}'", label=QUERY_LABEL)
    mine = {r["symbol"]: r for r in name_rows}
    seen = set()
    for r in stored:
        sym = str(r.get("symbol"))
        if sym in seen or sym not in mine or not same_name_row(r, mine[sym]):
            raise RuntimeError("the names stored for this capture are not exactly the ranking of its inputs "
                               "(a name twice, a name too many or a column that differs); nothing is sealed")
        seen.add(sym)
    if len(seen) != len(mine):
        raise RuntimeError(f"{len(mine) - len(seen)} name(s) of this capture are not stored; nothing is sealed")


def finish(session: Any, capture_id: str, frozen: Optional[bytes], res: Dict[str, Any], raw_digest: str, n_raw: int,
           *, project: str, dataset: str, location: str, mode: str, cohort: Optional[Dict[str, Any]],
           fixed: Optional[Sequence[str]], snapshot: Optional[str], window: Optional[Dict[str, Any]], write: bool,
           proto: Dict[str, Any], proto_sha: str, commit: str, run_id: str, resumed: bool = False) -> int:
    """Rank the frozen inputs (read back from their bytes), then write the names and the capture's end - the seal
    when it is one. The same code finishes a capture and a resumed one (1.1.0)."""
    kw = dict(proto=proto, proto_sha=proto_sha, commit=commit, run_id=run_id)
    if frozen is not None:
        fz = json.loads(frozen)
        res = dict(res, started_at=parse_ts(fz["started_at"]), finished_at=parse_ts(fz["finished_at"]),
                   price_date=fz["price_date"], complete=bool(fz["complete"]), reason=fz["reason"],
                   unreadable_first=fz.get("unreadable_first") or {})
        res.update(rank_frozen(fz, proto, fixed))
        capture_day = fz["capture_day"]
    else:
        capture_day = res["started_at"].strftime("%Y-%m-%d")
    name_rows = [name_row(r, capture_id, capture_day) for r in res["rows"]]
    manifest = build_manifest(res, proto=proto, proto_sha=proto_sha, capture_id=capture_id, mode=mode,
                              cohort=cohort, names=name_rows, universe_snapshot=snapshot, commit=commit,
                              window=window, raw_digest=raw_digest)
    digest = sha(canonical(manifest))
    c = res["counts"]
    _out(f"price date {res.get('price_date')}; screened {c.get('screened')}, inside the band {c.get('candidates')}, "
         f"failed {c.get('failed')} (unreadable {c.get('unreadable')}), eligible {c.get('eligible')}, covered {c.get('covered')}, ranked {c.get('ranked')}")
    for grp, note in sorted((res.get("unreadable_first") or {}).items()):
        _out(f"first unreadable {grp} answer: {note}")
    _out("funnel: " + ", ".join(f"{k} {v}" for k, v in sorted(res["funnel"].items(), key=lambda kv: (-kv[1], kv[0]))))
    _out("sectors: " + ", ".join(f"{s} {res['sector_counts'].get(s, 0)}" for s in res["sectors"]))
    sel = manifest["selected"]
    _out(f"books: challenger {sel['challenger']}, comparator {sel['comparator']}, shared {sel['shared']}")
    _out(("complete" if res["complete"] else "NOT complete") + (f": {res['reason']}" if res.get("reason") else ""))
    _out(f"manifest sha256 {digest}")
    if not write:
        _out("no --write: nothing was loaded")
        return 0 if res["complete"] else 1
    ensure_tables(session, project, dataset)
    # 1.1.0 (ChatGPT): the names are one load, made once under the job chain <capture>_names (a crashed or
    # timed-out earlier load of this capture is waited for, and one that succeeded is not repeated); then the rows
    # stored are checked: exactly one row per name, each equal in every column to the row built here
    n_names = load_once(session, project, dataset, location, TABLE_NAMES, name_rows, f"{capture_id}_names")
    verify_stored_names(session, project, dataset, location, capture_id, name_rows)
    sealed = False
    note = res.get("reason")
    if resumed:
        note = "finished from its locked inputs by a later run"
    if mode == "seal" and res["complete"]:
        if int(cohort["id"]) in seals(session, project, dataset, location):
            note = "a seal appeared while this capture ran; this one is not the seal"
        else:
            sealed = True
    end = attempt_row(capture_id, mode, cohort, stamp(res["started_at"]), stamp(res["finished_at"]),
                      complete=bool(res["complete"]), sealed=sealed, reason=note, price_date=res.get("price_date"),
                      counts=c, manifest=manifest, **kw)
    load_attempt(session, project, dataset, location, end, run_id)
    _out(f"loaded {n_raw} answers, {n_names} names and the capture row" + ("; SEALED" if sealed else ""))
    return 0 if res["complete"] else 1


def resume(session: Any, lock: Dict[str, Any], *, project: str, dataset: str, location: str,
           cohort: Dict[str, Any], fixed: Optional[Sequence[str]], window: Dict[str, Any],
           proto: Dict[str, Any], proto_sha: str, commit: str, run_id: str) -> int:
    """1.1.0 (Q-C2): finish the capture whose complete inputs were locked and whose end was never written - that
    capture and no other. Its inputs are read back and must match the lock's digest, or nothing is sealed."""
    capture_id = str(lock.get("capture_id") or "")
    if not _CAPTURE_ID.fullmatch(capture_id):
        raise RuntimeError("a lock row carries a capture id of an unexpected shape; nothing is sealed")
    text = str(lock.get("manifest") or "")
    meta = json.loads(text)
    if sha(text.encode("utf-8")) != lock.get("manifest_sha256"):
        raise RuntimeError("the lock row does not match its own digest; nothing is sealed")
    if meta.get("protocol_sha256") != proto_sha or lock.get("protocol_sha256") != proto_sha:
        raise RuntimeError("the capture was locked under another protocol file; it cannot be finished under this one; "
                           "nothing is sealed")
    if meta.get("script_sha256") != SCRIPT_SHA:
        raise RuntimeError("the capture was locked by another version of this code (%s); it cannot be finished by "
                           "this one; nothing is sealed" % (meta.get("script_version") or "unknown"))
    rows = cs.query_all(session, project, location,
                        f"SELECT payload, payload_sha256 FROM `{project}.{dataset}.{TABLE_RAW}` "
                        f"WHERE capture_id = '{capture_id}' AND grp = '{INPUTS_GRP}'", label=QUERY_LABEL)
    if len(rows) != 1:
        raise RuntimeError(f"the locked inputs of the capture are missing or doubled ({len(rows)} rows); nothing is sealed")
    payload = str(rows[0].get("payload") or "").encode("utf-8")
    want = meta.get("inputs_sha256")
    if not want or sha(payload) != want or rows[0].get("payload_sha256") != want:
        raise RuntimeError("the locked inputs do not match their lock; nothing is sealed")
    raw = cs.query_all(session, project, location,
                       "SELECT grp, symbol, status, payload_sha256, "
                       "(payload IS NULL AND payload_sha256 IS NULL) OR TO_HEX(SHA256(payload)) = payload_sha256 AS ok "
                       f"FROM `{project}.{dataset}.{TABLE_RAW}` WHERE capture_id = '{capture_id}' AND grp != '{INPUTS_GRP}'",
                       label=QUERY_LABEL)
    if not all(_true(r.get("ok")) for r in raw) or raw_digest_of(raw) != meta.get("raw_digest"):
        raise RuntimeError("the raw answers stored for the capture do not match their lock; nothing is sealed")
    fz = json.loads(payload)
    _out(f"resuming the capture locked at {lock.get('finished_at')}: its inputs and {len(raw)} answers match their lock")
    res = {"raw": [], "rows": [], "counts": fz["counts"], "funnel": {}, "sectors": [], "sector_counts": {},
           "started_at": parse_ts(fz["started_at"]), "finished_at": parse_ts(fz["finished_at"])}
    return finish(session, capture_id, payload, res, str(meta.get("raw_digest") or ""), 0, project=project,
                  dataset=dataset, location=location, mode="seal", cohort=cohort, fixed=fixed,
                  snapshot=meta.get("universe_snapshot"), window=dict(window, resumed=True), write=True,
                  proto=proto, proto_sha=proto_sha, commit=commit, run_id=run_id, resumed=True)

_SYMBOL = re.compile(r"[A-Z0-9^][A-Z0-9.\-]*\.US\b")


def where(exc: BaseException) -> str:
    """Where a stop happened: file, line and function of its last frames. No value is printed."""
    frames = traceback.extract_tb(exc.__traceback__)[-4:]
    return " < ".join(f"{Path(f.filename).name}:{f.lineno} {f.name}" for f in reversed(frames))


def main(argv: Optional[Sequence[str]] = None, session: Any = None,
         source_for: Optional[Callable[[Dict[str, Any]], Any]] = None,
         now_fn: Callable[[], _dt.datetime] = _utcnow) -> int:
    ap = argparse.ArgumentParser(description="The sealed snapshot of the January test.")
    ap.add_argument("--mode", choices=("auto", "dry-run"), default="auto")
    ap.add_argument("--write", action="store_true", help="load the capture into BigQuery (append only)")
    ap.add_argument("--limit", type=int, default=0, help="dry run only: read this many names")
    ap.add_argument("--protocol", default=str(PROTOCOL_PATH))
    args = ap.parse_args(argv)
    if not enabled():
        _out("TFB_JT_SEAL is off: nothing was read")
        return 0
    if args.limit and args.mode != "dry-run":
        _out("--limit belongs to --mode dry-run")
        return 2
    proto, proto_sha = load_protocol(Path(args.protocol))
    token = _env("EODHD_API_KEY")
    budget = None
    if source_for is None:
        if not token:
            _out("EODHD_API_KEY is missing")
            return 2
        source_for = lambda p: LiveSource(token, p, now_fn=now_fn)  # noqa: E731
        budget = lambda planned, share, today: asd.budget_check(  # noqa: E731
            token, planned, share, ams._default_opener, today=today)
    session = session if session is not None else ams.make_session()
    try:
        return run(session, source_for, proto=proto, proto_sha=proto_sha,
                   project=_env("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36"),
                   dataset=_env("TFB_BQ_DATASET", "tfb_archive"), location=_env("TFB_BQ_LOCATION", "US"),
                   forced=args.mode, write=args.write, limit=max(0, args.limit), now_fn=now_fn,
                   budget=budget, run_id=_env("GITHUB_RUN_ID"), commit=_env("GITHUB_SHA"))
    except Exception as exc:  # noqa: BLE001 - a public log never carries a provider URL or key
        _out("stopped: " + _SYMBOL.sub("<symbol>", asd._scrub(f"{type(exc).__name__}: {exc}", token))[:300])
        _out("at " + where(exc))
        return 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
