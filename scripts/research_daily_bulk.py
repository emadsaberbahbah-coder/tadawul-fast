#!/usr/bin/env python3
"""scripts/research_daily_bulk.py - every US share's session, kept going forward.

WHY
research_history.py (1.0.x) is a one-off backfill: it reads each name once, to the day it is read, and its
schedule ends on 31 Dec 2026. Every forward test the project registers - paper recommendations, the selection
trials, the shadow scores - is scored on prices after that day. Without a forward price record those tests stop
in January. This script keeps the record: one bulk answer a session for the whole US exchange, its splits and its
dividends. Agreed with ChatGPT's review of 18 Dec 2026 ("approved to build", with merge-ready requirements).

WHAT IT READS (the provider's bulk end-of-day API, one exchange, one day)
  eod        every US code's open, high, low, close, adjusted close and volume for the session
  splits     every US split with that ex-date
  dividends  every US dividend with that ex-date
Three requests a session. The provider counts a bulk request as 100 calls, so a session costs 300 calls, and the
provider's day is checked before a run reads anything (archive_symbol_deep.budget_check, the share below).

WHAT IS CHECKED BEFORE ANYTHING IS KEPT
  - The answer is a JSON list.
  - EVERY row carries the session's own date. The provider can answer another trading day without saying so;
    one row dated otherwise refuses the whole answer (date_mismatch).
  - eod: a code and a close above zero. A code given twice with the same numbers is one row; a code given twice
    with different numbers is dropped and counted (conflict). Fewer than MIN_EOD_ROWS kept refuses the answer
    (thin): a partial day is not a day.
  - splits: a positive ratio "new/old". dividends: a positive value.

WHAT IT WRITES (only with --write, and only append; nothing is ever truncated, replaced or deleted)
  research_bulk_bodies    every answer as downloaded: its text, its SHA-256 and its size - refused answers too
  research_bulk_bars      one row a code a session, from an accepted eod answer
  research_bulk_events    one row a split or dividend, from an accepted answer, with the provider's row as JSON
  research_bulk_manifest  written LAST, one row a session, only when all three answers were accepted and the rows
                          read back in BigQuery match what was written: the three fetch ids, their SHA-256, the
                          row counts and a digest of the row itself
It never writes to research_stock_bars or research_fund_bars, so their reader rule (a symbol's bars are its latest
'ok' fetch) is untouched.

HOW A READER USES IT
A session's data are the rows whose fetch_id is one of that session's manifest fetch ids. A session without a
manifest has no data; bodies and rows without a manifest (a refused answer, a run that stopped) never count. The
collector never reads a session that already has a manifest, and stops if a second manifest would be written.
Prices are kept as traded (open, high, low, close) with the provider's same-day adjusted close beside them; a return
across a split or a dividend is computed from the close and the verified events (research_bulk_events), not from
the same-day adjusted close, which a later split would leave stale.

DATA ONLY. Nothing here ranks a name, measures a return or tests a rule; no page, gate, plan, order or count reads
these tables. The log prints counts and dates only - never a symbol or the key.

GATES (1.0.1: everything is OFF until switched on in words)
  TFB_RESEARCH_BULK        "on" reads; anything else (unset, a typo) reads nothing and makes no call at all
  --write                  without it a run reads the latest due session, prints the counts and loads nothing
  TFB_RESEARCH_BULK_SHARE  no call is made once the provider's day, every other job included, would pass this share of
                           its limit (1.0.5: default 0.60, never above MAX_SHARE); a scheduled run makes at most 1,600

1.0.1 - ChatGPT's HOLD on 144d5039 (tests/test_research_daily_bulk_review_144d5039.py, 36 of 39 failed), R1-R7:
  R1 off by default in the script and the workflow; no external call before an explicit "on".
  R2 the provider's day: the usage counter must be present, not negative and not dated after today; the calls a run
     is allowed are a run-wide total, reserved before each attempt (retries included), never refilled.
  R3 an answer is refused on: a date that is not exactly the session, a row of another exchange (exchange_short_name
     for prices, exchange for splits and dividends), an error anywhere inside a row, a split or dividend row that is
     not a valid one (a price list sent as splits is refused, never "no splits"), and any code given twice with
     different numbers. A refusal keeps its counts; bytes that are not UTF-8 are kept losslessly (body_b64).
  R4 the read-back recomputes: each body's SHA-256 from the stored bytes, and a digest of the bars and of the
     events (fetch id included) from the stored rows, against what was written; the manifest carries both digests.
  R5 every load has a deterministic BigQuery job id (a retried or late load is never applied twice; the manifest's
     id is fixed by the session); the manifest is read back field by field and must be there exactly once; every
     run re-checks every manifest's digest and re-verifies the latest completed sessions' rows before reading on.
  R6 reads use capture_safety.query_all (waits, every page, the row count) and table_present (an outage stops).
  R7 the latest due session is always read first; a backlog date that failed goes after the ones never tried, the
     least recently tried first; any refusal, in a look or a write, makes the run's status a failure.

1.0.2 - ChatGPT's HOLD on a21f893e (tests/test_research_daily_bulk_review_a21f893e.py, 18 of 21 failed), R8-R12:
  R8 the usage counter's date must be a real calendar date; the run's allowance belongs to the UTC day it was granted
     on, and no call is made after that day ends (the next run asks again).
  R9 the provider's answer must be HTTP 200 with every byte it announced; a 206 or a short body is refused and kept.
  R10 strict JSON: NaN, Infinity and a key given twice refuse the answer; a code must be a plain ticker string; a
     dividend row may not carry a split and a split row may not carry a dividend or a price.
  R11 the manifest's digest binds its provenance (made_at, script version, commit, run) and a digest of the three
     receipts (every field of each stored answer row); the three receipts must be three distinct answers of the
     three kinds.
  R12 completion evidence: after the manifest reads back, a commit row (research_bulk_commits) records when the run
     saw it complete - never earlier than the commit itself - and a manifest found without one gets it on the next run.
     A trial's cutoff reads committed_at, not made_at.

1.0.3 - ChatGPT's HOLD on 24633ad4 (tests/test_research_daily_bulk_review_24633ad4.py, 9 of 12 failed):
  R8 the usage counter's date is validated whole (no truncation): "2026-12-17-garbage" refuses.
  R9 an HTTP error answer and an interrupted read keep the bytes that did arrive, with the real status.
  R10 strict JSON also refuses a number that overflows to infinity (1e309), through parse_float.
  R12a a commit row carries its own digest (commit_sha256) and is read back in full: exactly one per session, equal
     field by field to what was written, naming the session's manifest; a backdated, doubled or conflicting row stops.
  R12b a manifest gets its first commit row only after verify_session passes on it, however old it is.

1.0.4 - ChatGPT's HOLD on 2325d260 and its candidate patch, applied as written
  (tests/test_research_daily_bulk_review_2325d260.py; 8 failed on 1.0.3): an answer that echoes the API key - plain,
  URL-encoded or JSON-escaped, or any "api_token=" - is withheld before it is parsed or stored (status
  credential_echo; only its size and SHA-256 are kept); the usage check never puts provider text into the log; an
  HTTP error whose read is cut keeps its partial bytes with its status; each attempt's bytes stay paired with that
  attempt's own status, and earlier attempts are kept as separate retry receipts (<fetch_id>-try<n>) outside the
  manifest, each charged attempt counted once.

1.0.5 (2026-12-22) - the ceiling the other archive jobs use. The provider's counter is one for every job. Both
  scheduled runs so far (18 and 19 Dec) read nothing: 168,303 and 130,260 calls had been made by then, above 10 % of
  the 400,000 of the day, and MAX_SHARE (30 %) is below them too, so no setting could have let a run read. The ceiling
  is now 60 %, as in archive_symbol_deep and archive_econ_calendar. What a run itself may spend is unchanged: 300 calls
  a session, five sessions at most, and the reserve - 1,600 calls in a scheduled run, 0.4 % of the day. Every other rule of R2
  and R8 stays.

1.0.6 (2026-12-22) - the first session is 23 November, not 1 December. The research history stops on 14 December for
  almost every name, so the formations of 20 and 27 November (entries 23 and 30 November, exits 21 and 28 December) were
  whole in neither source. Five sessions more, 15 requests, 1,500 calls, read before the first recorded one.
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import os
import re
import sys
import time
import traceback
import http.client as http_client
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple

sys.path.insert(0, str(Path(__file__).resolve().parent))

import archive_market_series as ams  # noqa: E402  same folder: the BigQuery session and the opener
import archive_symbol_deep as asd    # noqa: E402  same folder: table, load, query and budget helpers
import capture_safety as cs          # noqa: E402  same folder: the frozen NYSE calendar

__version__ = "1.0.6"

KINDS = ("eod", "splits", "dividends")
UNITS_PER_REQUEST = 100            # the provider counts a bulk request as 100 calls
RETRY_RESERVE = 100                # calls kept back for one retry
FIRST_SESSION = "2026-11-23"       # the entry of the 20 November formation; overlaps the last research_history bars
MAX_SESSIONS_PER_RUN = 5           # a backlog is caught up over a few runs
LAG_HOURS = 6.0                    # a session is read this long after its 16:00 New York close
MIN_EOD_ROWS = 4000                # an eod answer with fewer kept rows is a partial day: refused
DEFAULT_SHARE = 0.60
MAX_SHARE = 0.60
ATTEMPTS = 3
VERIFY_RECENT = 5                  # completed sessions whose rows every run re-verifies in full
JOB_WAIT_S = 900.0                 # how long a run waits for an earlier load of the same id
EXCHANGE = "US"
UTC = _dt.timezone.utc

TABLE_BODIES = "research_bulk_bodies"
TABLE_BARS = "research_bulk_bars"
TABLE_EVENTS = "research_bulk_events"
TABLE_MANIFEST = "research_bulk_manifest"
TABLE_COMMITS = "research_bulk_commits"

_S, _I, _F, _T, _D = "STRING", "INTEGER", "FLOAT", "TIMESTAMP", "DATE"


def _f(name: str, typ: str, mode: str, desc: str) -> Dict[str, str]:
    return {"name": name, "type": typ, "mode": mode, "description": desc}


SCHEMA_BODIES = [
    _f("fetch_id", _S, "REQUIRED", "identity of the request; its rows carry it"),
    _f("session", _D, "REQUIRED", "the NYSE session asked for"),
    _f("kind", _S, "REQUIRED", "eod, splits or dividends"),
    _f("status", _S, "REQUIRED", "accepted, or why the answer was refused (failed, unreadable, date_mismatch, thin, ...)"),
    _f("http", _I, "NULLABLE", "the last HTTP status"),
    _f("tries", _I, "REQUIRED", "requests made"),
    _f("answer_bytes", _I, "REQUIRED", "size of the answer as downloaded"),
    _f("answer_sha256", _S, "NULLABLE", "SHA-256 of the answer as downloaded"),
    _f("body", _S, "NULLABLE", "the answer as downloaded, when it is UTF-8"),
    _f("body_b64", _S, "NULLABLE", "the answer as downloaded, base64, when it is not UTF-8 (lossless)"),
    _f("rows_in", _I, "NULLABLE", "rows in the answer"),
    _f("rows_kept", _I, "NULLABLE", "rows kept"),
    _f("rows_dropped", _I, "NULLABLE", "rows dropped (no code, no close, bad ratio or value)"),
    _f("conflicts", _I, "NULLABLE", "codes given twice with different numbers (all their rows dropped)"),
    _f("other_dates", _I, "NULLABLE", "rows dated other than the session"),
    _f("fetched_at", _T, "REQUIRED", "when the answer arrived (UTC)"),
    _f("script_version", _S, "REQUIRED", "version of this script"),
    _f("code_commit", _S, "NULLABLE", "the commit the run checked out"),
    _f("run_id", _S, "NULLABLE", "the workflow run"),
]
SCHEMA_BARS = [
    _f("symbol", _S, "REQUIRED", "the provider's code with .US"),
    _f("session", _D, "REQUIRED", "the session"),
    _f("open", _F, "NULLABLE", "as traded"),
    _f("high", _F, "NULLABLE", "as traded"),
    _f("low", _F, "NULLABLE", "as traded"),
    _f("close", _F, "REQUIRED", "as traded"),
    _f("adj_close", _F, "NULLABLE", "the provider's adjusted close on the day it was read (a later split leaves it stale)"),
    _f("volume", _F, "NULLABLE", "as the provider reports it"),
    _f("fetch_id", _S, "REQUIRED", "the eod answer this row came from (research_bulk_bodies)"),
]
SCHEMA_EVENTS = [
    _f("symbol", _S, "REQUIRED", "the provider's code with .US"),
    _f("session", _D, "REQUIRED", "the ex-date"),
    _f("kind", _S, "REQUIRED", "split or dividend"),
    _f("split_new", _F, "NULLABLE", "split: shares after (the ratio's first number)"),
    _f("split_old", _F, "NULLABLE", "split: shares before (the ratio's second number)"),
    _f("value", _F, "NULLABLE", "dividend: the provider's value"),
    _f("unadjusted_value", _F, "NULLABLE", "dividend: the provider's unadjusted value, when given"),
    _f("currency", _S, "NULLABLE", "dividend: the currency, when given"),
    _f("raw", _S, "REQUIRED", "the provider's row as JSON (sorted keys)"),
    _f("fetch_id", _S, "REQUIRED", "the answer this row came from (research_bulk_bodies)"),
]
SCHEMA_MANIFEST = [
    _f("session", _D, "REQUIRED", "the session this row completes"),
    _f("eod_fetch_id", _S, "REQUIRED", "the accepted eod answer"),
    _f("splits_fetch_id", _S, "REQUIRED", "the accepted splits answer"),
    _f("dividends_fetch_id", _S, "REQUIRED", "the accepted dividends answer"),
    _f("eod_sha256", _S, "REQUIRED", "SHA-256 of the eod answer"),
    _f("splits_sha256", _S, "REQUIRED", "SHA-256 of the splits answer"),
    _f("dividends_sha256", _S, "REQUIRED", "SHA-256 of the dividends answer"),
    _f("bars", _I, "REQUIRED", "bars written and read back"),
    _f("splits", _I, "REQUIRED", "splits written and read back"),
    _f("dividends", _I, "REQUIRED", "dividends written and read back"),
    _f("bars_sha256", _S, "REQUIRED", "digest of the session's bars (rows_digest), recomputed from the stored rows"),
    _f("events_sha256", _S, "REQUIRED", "digest of the session's splits and dividends, fetch id included"),
    _f("receipts_sha256", _S, "REQUIRED", "digest of the three stored answer rows, every field"),
    _f("manifest_sha256", _S, "REQUIRED", "SHA-256 of this row's other fields, canonical JSON"),
    _f("made_at", _T, "REQUIRED", "when the row was written (UTC)"),
    _f("script_version", _S, "REQUIRED", "version of this script"),
    _f("code_commit", _S, "NULLABLE", "the commit the run checked out"),
    _f("run_id", _S, "NULLABLE", "the workflow run"),
]
SCHEMA_COMMITS = [
    _f("session", _D, "REQUIRED", "the session"),
    _f("manifest_sha256", _S, "REQUIRED", "the manifest this row confirms"),
    _f("committed_at", _T, "REQUIRED", "when the run saw the manifest stored and verified (never before the commit)"),
    _f("script_version", _S, "REQUIRED", "version of this script"),
    _f("run_id", _S, "NULLABLE", "the workflow run"),
    _f("commit_sha256", _S, "REQUIRED", "SHA-256 of this row's other fields, canonical"),
]
TABLES = {
    TABLE_BODIES: (SCHEMA_BODIES, None, ["session", "kind"],
                   "Research bulk: every bulk answer as downloaded, refused ones too (research_daily_bulk.py); "
                   "append-only. Counts only through research_bulk_manifest"),
    TABLE_BARS: (SCHEMA_BARS, None, ["session", "symbol"],
                 "Research bulk: one row a US code a session. A session's bars are the rows of its manifest's "
                 "eod_fetch_id; append-only"),
    TABLE_EVENTS: (SCHEMA_EVENTS, None, ["session", "symbol"],
                   "Research bulk: splits and dividends by ex-date. A session's events are the rows of its "
                   "manifest's splits and dividends fetch ids; append-only"),
    TABLE_MANIFEST: (SCHEMA_MANIFEST, None, ["session"],
                     "Research bulk: one row a completed session, written last after read-back; append-only"),
    TABLE_COMMITS: (SCHEMA_COMMITS, None, ["session"],
                    "Research bulk: when a manifest was seen stored and verified - the cutoff evidence; append-only"),
}

_SAFE = re.compile(r"^[A-Za-z0-9_-]+$")
_DAY = re.compile(r"^\d{4}-\d{2}-\d{2}$")
ON_WORDS = ("on", "1", "true", "yes")


class Stop(RuntimeError):
    """A run that must not go on."""


class Refused(Exception):
    """An answer that is not kept: its reason and the counts made before it was refused."""

    def __init__(self, reason: str, counts: Dict[str, int]):
        super().__init__(reason)
        self.reason, self.counts = reason, counts


# --------------------------------------------------------------------- small things
def _out(msg: str) -> None:
    sys.stderr.write(f"[research_daily_bulk v{__version__}] {msg}\n")


def _env(name: str, default: str = "") -> str:
    return (os.environ.get(name) or default).strip()


def enabled() -> bool:
    """R1: only an explicit "on" reads; unset or a typo reads nothing."""
    return _env("TFB_RESEARCH_BULK").lower() in ON_WORDS


def share() -> float:
    try:
        v = float(_env("TFB_RESEARCH_BULK_SHARE") or DEFAULT_SHARE)
    except ValueError:
        v = DEFAULT_SHARE
    return min(max(v, 0.0), MAX_SHARE) if v == v else DEFAULT_SHARE


def stamp(t: _dt.datetime) -> str:
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _num(v: Any) -> Optional[float]:
    if v is None or isinstance(v, bool):
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if f == f and f not in (float("inf"), float("-inf")) else None


def _pos(v: Any) -> Optional[float]:
    f = _num(v)
    return f if f is not None and f > 0 else None


_TICKER = re.compile(r"^[A-Z0-9][A-Z0-9.\-]{0,19}$")


def _code(v: Any) -> Optional[str]:
    """A plain ticker string; anything else (a list, a number, spaces, quotes) is no code."""
    if not isinstance(v, str):
        return None
    s = v.strip().upper()
    return s if _TICKER.match(s) else None


def canon(row: Any) -> str:
    return json.dumps(row, sort_keys=True, separators=(",", ":"), default=str)


def _has_error(v: Any, depth: int = 0) -> bool:
    """An error object anywhere inside a row (a key named error or errors)."""
    if depth > 8:
        return True
    if isinstance(v, dict):
        return any(str(k).lower() in ("error", "errors") or _has_error(x, depth + 1) for k, x in v.items())
    if isinstance(v, list):
        return any(_has_error(x, depth + 1) for x in v)
    return False


# --------------------------------------------------------------------- digests (R4)
def _norm(v: Any, typ: str) -> str:
    """One stored value as text, the same whether it comes from this run or from BigQuery's answer."""
    if v is None:
        return "~"
    if typ == _F:
        f = float(v)
        return repr(f)
    if typ == _I:
        return str(int(float(v)))
    if typ == _T:                                             # this run's stamp and BigQuery's text agree
        t = _dt.datetime.fromisoformat(str(v).strip().replace("Z", "+00:00").replace(" ", "T"))
        return stamp(t if t.tzinfo else t.replace(tzinfo=UTC))
    return str(v)


def rows_digest(table: str, rows: Sequence[Dict[str, Any]]) -> str:
    """SHA-256 of the rows of a table, every field by its schema type, order free."""
    fields = [(f["name"], f["type"]) for f in TABLES[table][0]]
    lines = sorted("\x1f".join(_norm(r.get(n), t) for n, t in fields) for r in rows)
    return sha("\x1e".join(lines).encode("utf-8"))


def body_bytes(rec: Dict[str, Any]) -> Optional[bytes]:
    """The answer's bytes as stored (body or body_b64); None when neither is there."""
    import base64
    if rec.get("body_b64"):
        return base64.b64decode(str(rec["body_b64"]))
    if rec.get("body") is not None:
        return str(rec["body"]).encode("utf-8")
    return None


def job_base(table: str, rows: Sequence[Dict[str, Any]]) -> str:
    """R5: the deterministic BigQuery job id of a load. The manifest's is fixed by its session alone, so a late or
    retried manifest load can never be applied twice; the others by their fetch ids."""
    if table in (TABLE_MANIFEST, TABLE_COMMITS):
        days = {str(r["session"]) for r in rows}
        if len(days) != 1:
            raise Stop(f"a {table} load carries one session")
        return ("tfb_bulk_manifest_" if table == TABLE_MANIFEST else "tfb_bulk_commit_") + days.pop().replace("-", "")
    ids = sorted({str(r["fetch_id"]) for r in rows})
    if not ids or not all(_SAFE.match(i) for i in ids):
        raise Stop(f"a {table} load needs plain fetch ids")
    return f"tfb_bulk_{table.replace('research_bulk_', '')}_" + sha(",".join(ids).encode())[:24]


# --------------------------------------------------------------------- sessions
def sessions_due(now: _dt.datetime, first: str, done: Set[str], lag_hours: float = LAG_HOURS) -> List[str]:
    """NYSE sessions from `first` whose close plus the lag has passed and that have no manifest, oldest first."""
    out, d = [], _dt.date.fromisoformat(first)
    last = now.astimezone(cs.NY).date()
    if last.isoformat() > cs.NYSE_TABLE_TO:
        raise Stop(f"the NYSE calendar ends on {cs.NYSE_TABLE_TO}: extend it before reading later sessions")
    while d <= last:
        day = d.isoformat()
        if cs.NYSE_TABLE_FROM <= day <= cs.NYSE_TABLE_TO and cs.is_nyse_session(day) and day not in done \
                and cs.ny_moment(day, 16, 0) + _dt.timedelta(hours=lag_hours) <= now:
            out.append(day)
        d += _dt.timedelta(days=1)
    return out


def plan(due: List[str], tried: Dict[str, str], n: int) -> List[str]:
    """R7: the latest due session first, then the backlog - never-tried oldest first, then the ones that failed,
    the least recently tried first. A backlog that keeps failing never starves the newest session."""
    if not due or n < 1:
        return []
    latest, rest = due[-1], due[:-1]
    fresh = [d for d in rest if d not in tried]
    again = sorted((d for d in rest if d in tried), key=lambda d: (tried[d], d))
    return [latest] + (fresh + again)[:n - 1]


# --------------------------------------------------------------------- the provider
class LiveSource:
    """The provider. An answer is {status, body (bytes), http, tries}; the key never comes back. R2: with an
    allowance set, every attempt (retries included) reserves its calls first; none is made past it."""

    def __init__(self, token: str, opener: Callable[..., Any] = ams._default_opener,
                 sleep: Callable[[float], None] = time.sleep, attempts: int = ATTEMPTS) -> None:
        self.token, self.opener, self.sleep, self.attempts = token, opener, sleep, max(1, attempts)
        self.allowance: Optional[int] = None
        self.day: Optional[str] = None
        self.clock: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(UTC)

    def allow(self, units: int, day: Optional[str] = None,
              clock: Optional[Callable[[], _dt.datetime]] = None) -> None:
        """R2, R8: a run-wide allowance for the UTC day it was granted on."""
        self.allowance = max(0, int(units))
        self.day = day
        if clock is not None:
            self.clock = clock

    def _may_call(self) -> bool:
        if self.allowance is None:
            return True
        if self.day is not None and self.clock().astimezone(UTC).date().isoformat() != self.day:
            return False                                     # the granted day has ended: ask again next run
        return self.allowance >= UNITS_PER_REQUEST

    def url(self, kind: str, day: str) -> str:
        q = {"api_token": self.token, "fmt": "json", "date": day}
        if kind != "eod":
            q["type"] = kind
        return f"{asd.EODHD_API}/eod-bulk-last-day/US?{urllib.parse.urlencode(q)}"

    def _attempt(self, kind: str, day: str) -> Dict[str, Any]:
        """One outcome. Keep response bytes paired with their own status, including partial errors."""
        req = urllib.request.Request(self.url(kind, day),
                                     headers={"User-Agent": asd.EODHD_UA, "Accept": "application/json"})
        http, status, data = None, "failed", b""
        try:
            try:
                response = self.opener(req, 300)
            except urllib.error.HTTPError as error:
                response = error
            with response as resp:
                code = getattr(resp, "status", None)
                if code is None and hasattr(resp, "getcode"):
                    code = resp.getcode()
                http = int(code) if code is not None else None
                announced = (getattr(resp, "headers", None) or {}).get("Content-Length")
                try:
                    data = resp.read() or b""
                except http_client.IncompleteRead as cut:
                    data, status = bytes(cut.partial or b""), "partial"
                else:
                    if http == 206 or (announced is not None and
                                       (not str(announced).strip().isdigit() or int(announced) != len(data))):
                        status = "partial"
                    else:
                        status = "ok" if http == 200 else "http_error"
        except Exception:  # noqa: BLE001 - transport details may include credentials
            status = "failed"
        # Apply before parsing, retry bookkeeping, text/base64 encoding or storage.
        # The digest describes the withheld bytes, never an edited provider body.
        if data:
            forms = {self.token, urllib.parse.quote(self.token, safe=""), urllib.parse.quote_plus(self.token),
                     json.dumps(self.token)[1:-1]}
            if any(value and value.encode() in data for value in forms) or b"api_token=" in data.lower():
                return {"status": "credential_echo", "http": http, "body": b"",
                        "answer_bytes": len(data), "answer_sha256": sha(data)}
        return {"status": status, "http": http, "body": data}

    def bulk(self, kind: str, day: str) -> Dict[str, Any]:
        answer: Dict[str, Any] = {"status": "budget", "http": None, "body": b"", "tries": 0}
        earlier = []
        for attempt in range(self.attempts):
            if not self._may_call():
                break
            if self.allowance is not None:
                self.allowance -= UNITS_PER_REQUEST
            if answer["body"]:
                earlier.append(answer)
            answer = self._attempt(kind, day)
            answer["tries"] = attempt + 1
            if answer["status"] not in ("failed", "http_error") or answer["http"] in (400, 401, 402, 403, 404):
                break
            if answer["body"]:
                answer["received_at"] = stamp(self.clock())
            if attempt + 1 < self.attempts:
                self.sleep((20.0 if answer["http"] == 429 else 2.0) * (attempt + 1))
        if earlier:
            answer["earlier"] = earlier
        return answer


def budget_check(token: str, planned: int, part: float, today: str,
                 opener: Callable[..., Any] = ams._default_opener) -> Tuple[bool, str]:
    """R2: (ok, why). The usage counter must be present and not negative, dated today or (not reset yet) before;
    a counter dated after today, a missing or negative count or an unknown limit refuses."""
    try:
        user = asd.eodhd_get("user", {}, token, opener)
    except Exception:  # noqa: BLE001 - never put provider or request text into the log
        return False, "the provider's usage is unreadable"
    if not isinstance(user, dict):
        return False, "the provider's usage is unreadable"
    used, limit = _num(user.get("apiRequests")), _num(user.get("dailyRateLimit"))
    dated = str(user.get("apiRequestsDate") or "").strip()
    if used is None or used < 0:
        return False, "the provider's usage count is missing or negative"
    if limit is None or limit <= 0:
        return False, "the provider's daily limit is unknown"
    try:
        if not (_DAY.match(dated) and _DAY.match(today or "")):
            raise ValueError("not YYYY-MM-DD")
        when, now_day = _dt.date.fromisoformat(dated), _dt.date.fromisoformat(today)
    except (TypeError, ValueError):
        return False, "the provider's usage date is invalid"
    if when > now_day:
        return False, "the provider's usage date is after today"
    note = ""
    if dated < today:
        used, note = 0.0, f"; counter dated {dated} not reset yet, not counted"
    ceiling = int(part * limit)
    if used + planned > ceiling:
        return False, f"{int(used)} + {planned} planned > {ceiling} ({part:.0%} of {int(limit)}){note}"
    return True, f"{int(used)} + {planned} planned <= {ceiling} ({part:.0%} of {int(limit)}){note}"


# --------------------------------------------------------------------- reading an answer (R3)
def _strict_pairs(pairs: List[Tuple[str, Any]]) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for k, v in pairs:
        if k in out:
            raise ValueError("a key given twice")
        out[k] = v
    return out


def _no_constant(name: str) -> Any:
    raise ValueError(f"{name} is not JSON")


def _finite(text: str) -> float:
    f = float(text)
    if f != f or f in (float("inf"), float("-inf")):
        raise ValueError("a number that is not finite")
    return f


def _rows_of(body: bytes) -> List[Any]:
    try:
        payload = json.loads(body.decode("utf-8"), object_pairs_hook=_strict_pairs, parse_constant=_no_constant,
                             parse_float=_finite)
    except (UnicodeDecodeError, ValueError, RecursionError):
        raise Refused("unreadable", {}) from None
    if not isinstance(payload, list):
        raise Refused("unreadable", {})
    return payload


def _check_rows(payload: List[Any], day: str, exchange_field: str) -> Dict[str, int]:
    """Counts; Refused on a row that is not an object, a date that is not exactly the session, another exchange or
    an error inside a row. The counts are kept on the refusal."""
    counts = {"rows_in": len(payload), "other_dates": 0, "rows_dropped": 0, "conflicts": 0, "rows_kept": 0}
    bad_shape = other_ex = errors = 0
    for it in payload:
        if not isinstance(it, dict):
            bad_shape += 1
            continue
        if str(it.get("date")) != day:
            counts["other_dates"] += 1
        if str(it.get(exchange_field) or "").strip().upper() != EXCHANGE:
            other_ex += 1
        if _has_error(it):
            errors += 1
    if bad_shape:
        raise Refused("malformed", counts)
    if counts["other_dates"]:
        raise Refused("date_mismatch", counts)
    if other_ex:
        raise Refused("other_exchange", counts)
    if errors:
        raise Refused("provider_error", counts)
    return counts


def parse_eod(body: bytes, day: str, fetch_id: str, min_rows: int = MIN_EOD_ROWS) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
    """(bars, counts). Refused: unreadable, malformed, date_mismatch, other_exchange, provider_error, conflict, thin.
    A row without a code or a close above zero is dropped and counted (a code with no trade)."""
    payload = _rows_of(body)
    counts = _check_rows(payload, day, "exchange_short_name")
    seen: Dict[str, Dict[str, Any]] = {}
    for it in payload:
        if "split" in it or "dividend" in it:
            raise Refused("wrong_kind", counts)
        code, close = _code(it.get("code")), _pos(it.get("close"))
        if code is None or close is None:
            counts["rows_dropped"] += 1
            continue
        vol = _num(it.get("volume"))
        row = {"symbol": code + ".US", "session": day, "open": _pos(it.get("open")), "high": _pos(it.get("high")),
               "low": _pos(it.get("low")), "close": close, "adj_close": _pos(it.get("adjusted_close")),
               "volume": vol if vol is not None and vol >= 0 else None, "fetch_id": fetch_id}
        if code in seen:
            if canon(seen[code]) != canon(row):
                counts["conflicts"] += 1
            continue
        seen[code] = row
    if counts["conflicts"]:
        raise Refused("conflict", counts)                    # two prices for one code: the day is not trusted
    bars = sorted(seen.values(), key=lambda r: r["symbol"])
    counts["rows_kept"] = len(bars)
    if len(bars) < min_rows:
        raise Refused("thin", counts)
    return bars, counts


def _ratio(v: Any) -> Optional[Tuple[float, float]]:
    parts = str(v or "").split("/")
    if len(parts) != 2:
        return None
    a, b = _pos(parts[0]), _pos(parts[1])
    return (a, b) if a is not None and b is not None else None


def parse_events(body: bytes, day: str, fetch_id: str, kind: str) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
    """(events, counts) of a splits or dividends answer; an empty list is a day without events. Every row must be a
    valid event of its kind - one that is not refuses the answer (a price list sent as splits is never "no splits").
    A code given twice: the same event is one row, two different splits refuse; two different dividends are two."""
    payload = _rows_of(body)
    counts = _check_rows(payload, day, "exchange")
    out: List[Dict[str, Any]] = []
    split_of: Dict[str, Tuple[float, float]] = {}
    seen: Set[str] = set()
    for it in payload:
        code = _code(it.get("code"))
        row: Dict[str, Any] = {"symbol": (code or "") + ".US", "session": day, "split_new": None, "split_old": None,
                               "value": None, "unadjusted_value": None, "currency": None, "raw": canon(it),
                               "fetch_id": fetch_id}
        if kind == "splits":
            ratio = _ratio(it.get("split"))
            if code is None or ratio is None or "close" in it or "dividend" in it or "value" in it:
                raise Refused("malformed", counts)
            if code in split_of:
                if split_of[code] != ratio:
                    counts["conflicts"] += 1
                    raise Refused("conflict", counts)
                continue
            split_of[code] = ratio
            row.update(kind="split", split_new=ratio[0], split_old=ratio[1])
        else:
            raw_value = it.get("dividend") if it.get("dividend") is not None else it.get("value")
            value = _pos(raw_value)
            unadj = it.get("unadjustedValue")
            if code is None or value is None or "close" in it or "split" in it \
                    or (unadj is not None and _num(unadj) is None):
                raise Refused("malformed", counts)
            cur = str(it.get("currency") or "").strip().upper()
            row.update(kind="dividend", value=value, unadjusted_value=_pos(it.get("unadjustedValue")),
                       currency=cur or None)
        if row["raw"] in seen:                                # the same event twice is one event
            continue
        seen.add(row["raw"])
        out.append(row)
    counts["rows_kept"] = len(out)
    return sorted(out, key=lambda r: (r["symbol"], r["raw"])), counts


# --------------------------------------------------------------------- the archive
class LiveStore:
    """The four tables in BigQuery: create, append once (deterministic job ids), and read back (R5, R6)."""

    def __init__(self, session: Any, project: str, dataset: str, location: str, run_id: str,
                 sleep: Callable[[float], None] = time.sleep, clock: Callable[[], float] = time.monotonic) -> None:
        for n in (project, dataset):
            if not _SAFE.match(n or ""):
                raise ValueError("a project or dataset name is not plain")
        self.session, self.project, self.dataset, self.location, self.run_id = session, project, dataset, location, run_id
        self.sleep, self.clock = sleep, clock

    def _t(self, table: str) -> str:
        return f"`{self.project}.{self.dataset}.{table}`"

    def exists(self) -> bool:
        return cs.table_present(self.session, self.project, self.dataset, TABLE_MANIFEST)

    def ensure(self) -> None:
        for table, spec in TABLES.items():
            asd.ensure_table(self.session, self.project, self.dataset, table, spec=spec)

    # -- loads, each applied at most once
    def _job_get(self, job_id: str) -> Optional[Dict[str, Any]]:
        resp = self.session.get(f"{asd.BQ_API}/projects/{self.project}/jobs/{job_id}",
                                params={"location": self.location}, timeout=60)
        code = getattr(resp, "status_code", None)
        if code == 404:
            return None
        if code != 200:
            raise RuntimeError(f"job check: {ams._err(resp)}")
        return resp.json() or {}

    def _job_wait(self, job_id: str) -> Dict[str, Any]:
        deadline = self.clock() + JOB_WAIT_S
        while True:
            job = self._job_get(job_id)
            if job is None:
                raise RuntimeError(f"the load {job_id} disappeared")
            if (job.get("status") or {}).get("state") == "DONE":
                return job
            if self.clock() > deadline:
                raise RuntimeError(f"an earlier load ({job_id}) is still running; nothing more is written")
            self.sleep(5.0)

    def _load_job(self, table: str, rows: List[Dict[str, Any]], job_id: str) -> Dict[str, Any]:
        data = ams.ndjson(rows)
        config = {
            "jobReference": {"projectId": self.project, "jobId": job_id, "location": self.location},
            "configuration": {"load": {
                "destinationTable": {"projectId": self.project, "datasetId": self.dataset, "tableId": table},
                "sourceFormat": "NEWLINE_DELIMITED_JSON", "writeDisposition": "WRITE_APPEND",
                "createDisposition": "CREATE_NEVER", "schema": {"fields": TABLES[table][0]}, "maxBadRecords": 0,
            }, "labels": {"tfb": "research-daily-bulk"}},
        }
        start = self.session.post(f"{asd.BQ_UPLOAD}/projects/{self.project}/jobs?uploadType=resumable",
                                  json=config, timeout=60,
                                  headers={"X-Upload-Content-Type": "application/octet-stream",
                                           "X-Upload-Content-Length": str(len(data))})
        if start.status_code == 409:
            return self._job_wait(job_id)
        if start.status_code not in (200, 201):
            raise RuntimeError(f"load {table}: start {ams._err(start)}")
        headers = getattr(start, "headers", {}) or {}
        url = headers.get("Location") or headers.get("location")
        if not url:
            raise RuntimeError(f"load {table}: no upload session")
        put = self.session.put(url, data=data, timeout=600, headers={"Content-Type": "application/octet-stream"})
        if put.status_code not in (200, 201, 409):
            raise RuntimeError(f"load {table}: upload {ams._err(put)}")
        return self._job_wait(job_id)

    def append(self, table: str, rows: List[Dict[str, Any]]) -> int:
        """Append `rows` exactly once under the chain base, base_r1, ...: a job of the chain that succeeded means the
        rows are stored and nothing is written again (0); the next id is used only after every earlier one failed."""
        if not rows:
            return 0
        base, k = job_base(table, rows), 0
        while True:
            job_id = base if k == 0 else f"{base}_r{k}"
            job = self._job_get(job_id)
            if job is None:
                job = self._load_job(table, rows, job_id)
                status = job.get("status") or {}
                if status.get("errorResult"):
                    raise RuntimeError(f"load {table}: " + str(status["errorResult"].get("message", "failed"))[:300])
                return int(((job.get("statistics") or {}).get("load") or {}).get("outputRows") or len(rows))
            if (job.get("status") or {}).get("state") != "DONE":
                job = self._job_wait(job_id)
            if not (job.get("status") or {}).get("errorResult"):
                return 0
            k += 1

    # -- reads, complete or a stop
    def _q(self, sql: str) -> List[Dict[str, Any]]:
        return cs.query_all(self.session, self.project, self.location, sql, label="research-daily-bulk")

    def manifests(self, first: str) -> Dict[str, int]:
        """session -> manifest rows."""
        rows = self._q(f"SELECT CAST(session AS STRING) s, COUNT(*) n FROM {self._t(TABLE_MANIFEST)} "
                       f"WHERE session >= DATE '{first}' GROUP BY 1")
        return {str(r["s"]): int(r["n"]) for r in rows}

    @staticmethod
    def _cols(table: str) -> str:
        out = []
        for f in TABLES[table][0]:
            if f["type"] == _D:
                out.append(f"CAST({f['name']} AS STRING) {f['name']}")
            elif f["type"] == _T:
                out.append(f"FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', {f['name']}, 'UTC') {f['name']}")
            else:
                out.append(f["name"])
        return ", ".join(out)

    def manifest_rows(self, first: str) -> List[Dict[str, Any]]:
        return self._q(f"SELECT {self._cols(TABLE_MANIFEST)} FROM {self._t(TABLE_MANIFEST)} "
                       f"WHERE session >= DATE '{first}' ORDER BY session, made_at")

    def commit_rows(self, first: str) -> List[Dict[str, Any]]:
        """Every commit row from `first`, in full."""
        return self._q(f"SELECT {self._cols(TABLE_COMMITS)} FROM {self._t(TABLE_COMMITS)} "
                       f"WHERE session >= DATE '{first}'")

    def rows(self, table: str, day: str, fetch_ids: Sequence[str]) -> List[Dict[str, Any]]:
        """Every stored row of `table` for the session and these fetch ids."""
        if not _DAY.match(day) or not all(_SAFE.match(str(i)) for i in fetch_ids):
            raise ValueError("a session or fetch id is not plain")
        ids = ", ".join(f"'{i}'" for i in fetch_ids)
        return self._q(f"SELECT {self._cols(table)} FROM {self._t(table)} WHERE session = DATE '{day}' "
                       f"AND fetch_id IN ({ids})")

    def attempts(self, first: str) -> Dict[str, str]:
        """session -> the last time an answer for it was refused (sessions never refused are absent)."""
        rows = self._q(f"SELECT CAST(session AS STRING) s, CAST(MAX(fetched_at) AS STRING) t FROM "
                       f"{self._t(TABLE_BODIES)} WHERE session >= DATE '{first}' AND status != 'accepted' GROUP BY 1")
        return {str(r["s"]): str(r["t"]) for r in rows}


# --------------------------------------------------------------------- one session
def collect(source: Any, day: str, now_fn: Callable[[], _dt.datetime], run_id: str, commit: str,
            min_rows: int = MIN_EOD_ROWS) -> Dict[str, Any]:
    """Read the three answers of one session. Returns bodies (always), and rows when every answer is accepted."""
    def receipt(answer: Dict[str, Any], fid: str, typ: str, result: str,
                counts: Dict[str, int], attempts: int) -> Dict[str, Any]:
        import base64
        data = answer.get("body") or b""
        try:
            text = data.decode("utf-8") if data else None
            b64 = None
        except UnicodeDecodeError:
            text, b64 = None, base64.b64encode(data).decode("ascii")
        return {"fetch_id": fid, "session": day, "kind": typ, "status": result, "http": answer.get("http"),
                "tries": attempts, "answer_bytes": answer.get("answer_bytes", len(data)),
                "answer_sha256": sha(data) if data else answer.get("answer_sha256"), "body": text, "body_b64": b64,
                "rows_in": counts.get("rows_in"), "rows_kept": counts.get("rows_kept"),
                "rows_dropped": counts.get("rows_dropped"), "conflicts": counts.get("conflicts"),
                "other_dates": counts.get("other_dates"), "fetched_at": answer.get("received_at") or stamp(now_fn()),
                "script_version": __version__, "code_commit": commit or None, "run_id": run_id or None}

    retries: List[Dict[str, Any]] = []
    bodies: List[Dict[str, Any]] = []
    rows: Dict[str, List[Dict[str, Any]]] = {}
    refused: Dict[str, str] = {}
    tries = 0
    for kind in KINDS:
        ans = source.bulk(kind, day)
        tries += int(ans.get("tries") or 0)
        fetch_id = "rb-%s-%s-%s" % (day.replace("-", ""), kind, uuid.uuid4().hex[:12])
        body: bytes = ans.get("body") or b""
        status, counts, kept = ans.get("status") or "failed", {}, []
        if status == "ok":
            try:
                if kind == "eod":
                    kept, counts = parse_eod(body, day, fetch_id, min_rows)
                else:
                    kept, counts = parse_events(body, day, fetch_id, kind)
                status = "accepted"
            except Refused as why:
                status, counts, kept = why.reason, why.counts, []
        if status != "accepted":
            refused[kind] = status
        rows[kind] = kept
        # Earlier error bodies are evidence only. Exactly three final receipts
        # participate in the accepted manifest. Count each charged attempt once.
        previous = 0
        for prior in ans.get("earlier", []):
            index = int(prior["tries"])
            retries.append(receipt(prior, f"{fetch_id}-try{index}", kind, prior["status"], {}, index - previous))
            previous = index
        bodies.append(receipt(ans, fetch_id, kind, status, counts, int(ans.get("tries") or 0) - previous))
    return {"bodies": bodies, "retry_bodies": retries, "rows": rows, "refused": refused, "tries": tries}


CORE = ("session", "eod_fetch_id", "splits_fetch_id", "dividends_fetch_id", "eod_sha256", "splits_sha256",
        "dividends_sha256", "bars", "splits", "dividends", "bars_sha256", "events_sha256", "receipts_sha256",
        "made_at", "script_version", "code_commit", "run_id")
_TYPES = {f["name"]: f["type"] for f in SCHEMA_MANIFEST}


def manifest_digest(row: Dict[str, Any]) -> str:
    """R11: the content and the provenance of a manifest, every core field by its type."""
    core = {k: _norm(row.get(k), _TYPES[k]) for k in CORE}
    return sha(canon(core).encode("utf-8"))


def manifest_row(day: str, got: Dict[str, Any], made_at: str, run_id: str, commit: str) -> Dict[str, Any]:
    by = {b["kind"]: b for b in got["bodies"]}
    events = got["rows"]["splits"] + got["rows"]["dividends"]
    row = {"session": day,
           "eod_fetch_id": by["eod"]["fetch_id"], "splits_fetch_id": by["splits"]["fetch_id"],
           "dividends_fetch_id": by["dividends"]["fetch_id"],
           "eod_sha256": by["eod"]["answer_sha256"], "splits_sha256": by["splits"]["answer_sha256"],
           "dividends_sha256": by["dividends"]["answer_sha256"],
           "bars": len(got["rows"]["eod"]), "splits": len(got["rows"]["splits"]),
           "dividends": len(got["rows"]["dividends"]),
           "bars_sha256": rows_digest(TABLE_BARS, got["rows"]["eod"]),
           "events_sha256": rows_digest(TABLE_EVENTS, events),
           "receipts_sha256": rows_digest(TABLE_BODIES, got["bodies"]),
           "made_at": made_at, "script_version": __version__, "code_commit": commit or None,
           "run_id": run_id or None}
    return dict(row, manifest_sha256=manifest_digest(row))


def verify_session(store: Any, m: Dict[str, Any]) -> None:
    """R4: Stop unless what BigQuery holds for this manifest is exactly what it names - every body's bytes hash to the
    manifest's SHA-256 (one row each), and the bars and events stored under its fetch ids give its digests."""
    day = str(m["session"])
    if manifest_digest(m) != str(m.get("manifest_sha256")):
        raise Stop(f"{day}: the manifest does not match its own digest")
    ids = {k: str(m[f"{k}_fetch_id"]) for k in KINDS}
    if len(set(ids.values())) != len(KINDS):
        raise Stop(f"{day}: the manifest names one answer for two kinds")
    bodies = store.rows(TABLE_BODIES, day, list(ids.values()))
    for kind, fid in ids.items():
        mine = [b for b in bodies if str(b["fetch_id"]) == fid]
        if len(mine) != 1:
            raise Stop(f"{day}: the {kind} answer is stored {len(mine)} times, not once")
        data = body_bytes(mine[0])
        want = str(m[f"{kind}_sha256"])
        if data is None or sha(data) != want or str(mine[0].get("answer_sha256")) != want \
                or str(mine[0].get("status")) != "accepted" or str(mine[0].get("kind")) != kind \
                or int(float(mine[0].get("answer_bytes") or -1)) != len(data):
            raise Stop(f"{day}: the stored {kind} answer does not match the manifest")
    if len(bodies) != len(KINDS) or rows_digest(TABLE_BODIES, bodies) != str(m["receipts_sha256"]):
        raise Stop(f"{day}: the stored answers do not give the manifest's receipts digest")
    bars = store.rows(TABLE_BARS, day, [ids["eod"]])
    events = store.rows(TABLE_EVENTS, day, [ids["splits"], ids["dividends"]])
    n_split = sum(1 for e in events if e["kind"] == "split" and str(e["fetch_id"]) == ids["splits"])
    n_div = sum(1 for e in events if e["kind"] == "dividend" and str(e["fetch_id"]) == ids["dividends"])
    if len(bars) != int(float(m["bars"])) or rows_digest(TABLE_BARS, bars) != str(m["bars_sha256"]):
        raise Stop(f"{day}: the stored bars do not give the manifest's digest")
    if (n_split, n_div) != (int(float(m["splits"])), int(float(m["dividends"]))) or n_split + n_div != len(events) \
            or rows_digest(TABLE_EVENTS, events) != str(m["events_sha256"]):
        raise Stop(f"{day}: the stored splits and dividends do not give the manifest's digest")


def check_completed(store: Any, first: str) -> Dict[str, Dict[str, Any]]:
    """R5: every manifest's own digest, one manifest a session, and the latest completed sessions' rows in full."""
    rows = store.manifest_rows(first)
    by: Dict[str, Dict[str, Any]] = {}
    for m in rows:
        day = str(m["session"])
        if day in by:
            raise Stop(f"{day}: more than one manifest: reconcile")
        if manifest_digest(m) != str(m.get("manifest_sha256")):
            raise Stop(f"{day}: a manifest does not match its own digest: reconcile")
        by[day] = m
    for day in sorted(by)[-VERIFY_RECENT:]:
        verify_session(store, by[day])
    return by


_COMMIT_CORE = ("session", "manifest_sha256", "committed_at", "script_version", "run_id")
_COMMIT_TYPES = {f["name"]: f["type"] for f in SCHEMA_COMMITS}


def commit_digest(row: Dict[str, Any]) -> str:
    return sha(canon({k: _norm(row.get(k), _COMMIT_TYPES[k]) for k in _COMMIT_CORE}).encode("utf-8"))


def check_commits(store: Any, done: Dict[str, Dict[str, Any]], first: str,
                  only: Optional[Set[str]] = None) -> Dict[str, Dict[str, Any]]:
    """R12a: session -> its commit row. At most one a session; each names its session's manifest, carries its own
    digest and is not dated before the manifest was made. Anything else stops the run. `only` limits the check to
    those sessions (a session completed in this run)."""
    out: Dict[str, Dict[str, Any]] = {}
    for c in store.commit_rows(first):
        day = str(c["session"])
        if only is not None and day not in only:
            continue
        if day in out:
            raise Stop(f"{day}: more than one commit row: reconcile")
        if commit_digest(c) != str(c.get("commit_sha256")):
            raise Stop(f"{day}: a commit row does not match its own digest: reconcile")
        m = done.get(day)
        if m is None or str(c["manifest_sha256"]) != str(m["manifest_sha256"]):
            raise Stop(f"{day}: a commit row names no manifest of that session: reconcile")
        if _norm(c["committed_at"], _T) < _norm(m["made_at"], _T):
            raise Stop(f"{day}: a commit row is dated before its manifest was made: reconcile")
        out[day] = c
    return out


def confirm(store: Any, done: Dict[str, Dict[str, Any]], first: str, now_fn: Callable[[], _dt.datetime],
            run_id: str) -> int:
    """R12: a commit row for every manifest that has none yet - only after verify_session passes on it, however old
    (R12b). committed_at is taken now, after the read-back, so it is never before the commit itself. Each row is
    read back in full: exactly one for its session, equal to what was written (R12a). Returns the rows written."""
    have = check_commits(store, done, first, only=set(done))
    written = 0
    for day, m in sorted(done.items()):
        if day in have:
            continue
        verify_session(store, m)
        row = {"session": day, "manifest_sha256": str(m["manifest_sha256"]), "committed_at": stamp(now_fn()),
               "script_version": __version__, "run_id": run_id or None}
        row["commit_sha256"] = commit_digest(row)
        store.append(TABLE_COMMITS, [row])
        back = [c for c in store.commit_rows(day) if str(c["session"]) == day]
        if len(back) != 1 or any(_norm(back[0].get(f["name"]), f["type"]) != _norm(row.get(f["name"]), f["type"])
                                 for f in SCHEMA_COMMITS):
            raise Stop(f"{day}: the commit row does not read back once, as written")
        written += 1
    check_commits(store, done, first, only=set(done))
    return written


# --------------------------------------------------------------------- one run
def run(store: Any, source: Any, *, write: bool, now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(UTC),
        budget: Optional[Callable[[int, float, str], Tuple[bool, str]]] = None, first: str = FIRST_SESSION,
        max_sessions: int = MAX_SESSIONS_PER_RUN, min_rows: int = MIN_EOD_ROWS, run_id: str = "",
        commit: str = "") -> int:
    now = now_fn()
    if write:
        store.ensure()
    present = write or store.exists()                       # an outage stops here (R6), never "no table"
    done = check_completed(store, first) if present else {}
    if present:
        check_commits(store, done, first)                   # R12a: in a look too
    if write and done:
        confirm(store, done, first, now_fn, run_id)
    due = sessions_due(now, first, set(done))
    if not due:
        _out(f"nothing due: {len(done)} session(s) complete since {first}")
        return 0
    tried = store.attempts(first) if present else {}
    todo = plan(due, tried, max_sessions) if write else due[-1:]
    if budget is not None:
        while todo:
            units = len(todo) * len(KINDS) * UNITS_PER_REQUEST + RETRY_RESERVE
            ok, why = budget(units, share(), now.strftime("%Y-%m-%d"))
            if ok:
                _out(f"provider budget: {why}")
                if hasattr(source, "allow"):                # a run-wide total for this UTC day (R2, R8)
                    source.allow(units, day=now.astimezone(UTC).strftime("%Y-%m-%d"), clock=now_fn)
                break
            todo = todo[:-1]
        if not todo:
            _out(f"provider budget: nothing read today ({why})")
            return 0
    _out(f"{len(due)} session(s) due from {due[0]}; reading {len(todo)}: {', '.join(todo)}")
    completed = refused = 0
    for day in todo:
        got = collect(source, day, now_fn, run_id, commit, min_rows)
        sizes = ", ".join(f"{b['kind']} {b['status']} {b['rows_kept'] if b['rows_kept'] is not None else '-'}"
                          f"/{b['rows_in'] if b['rows_in'] is not None else '-'} rows ({b['answer_bytes']} bytes, "
                          f"{b['other_dates'] or 0} other-dated, {b['conflicts'] or 0} conflicting)"
                          for b in got["bodies"])
        _out(f"{day}: {sizes}")
        if got["refused"]:
            refused += 1
        if not write:
            continue
        store.append(TABLE_BODIES, got["bodies"] + got["retry_bodies"])
        if got["refused"]:
            _out(f"{day}: refused ({', '.join(f'{k} {v}' for k, v in sorted(got['refused'].items()))}); "
                 "no rows and no manifest written; the session stays due")
            continue
        store.append(TABLE_BARS, got["rows"]["eod"])
        store.append(TABLE_EVENTS, got["rows"]["splits"] + got["rows"]["dividends"])
        mine = manifest_row(day, got, stamp(now_fn()), run_id, commit)
        verify_session(store, mine)                             # the rows read back before the manifest exists
        store.append(TABLE_MANIFEST, [mine])                    # deterministic id: at most once a session (R5)
        there = [m for m in store.manifest_rows(day) if str(m["session"]) == day]
        if len(there) != 1:
            raise Stop(f"{day}: the manifest reads back {len(there)} times, not once")
        verify_session(store, there[0])                         # ours, or an earlier run's: it must verify in full
        if str(there[0].get("manifest_sha256")) != mine["manifest_sha256"]:
            _out(f"{day}: an earlier run's manifest completed this session; this run's rows are unreferenced")
        confirm(store, {day: there[0]}, day, now_fn, run_id)     # R12: the completion evidence, after read-back
        completed += 1
        _out(f"{day}: complete - {mine['bars']} bars, {mine['splits']} splits, {mine['dividends']} dividends "
             "read back; manifest written and read back")
    if not write:
        _out("without --write nothing was created or loaded" + (f"; {refused} session refused" if refused else ""))
        return 1 if refused else 0
    _out(f"{completed} session(s) completed, {refused} refused, {len(due) - completed} still due")
    return 1 if refused else 0


def where(exc: BaseException) -> str:
    tb = traceback.extract_tb(exc.__traceback__)
    mine = [f for f in tb if Path(f.filename).name in ("research_daily_bulk.py", "archive_symbol_deep.py",
                                                        "capture_safety.py")]
    f = (mine or tb or [None])[-1]
    return f"{Path(f.filename).name}:{f.lineno} {f.name}" if f else "?"


def main(argv: Optional[Sequence[str]] = None, store: Any = None, source: Any = None,
         now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(UTC)) -> int:
    ap = argparse.ArgumentParser(description="Every US share's session, kept going forward. Data only.")
    ap.add_argument("--write", action="store_true", help="load into BigQuery (append only)")
    ap.add_argument("--first", default=FIRST_SESSION, help="the first session to keep (YYYY-MM-DD)")
    ap.add_argument("--max-sessions", type=int, default=MAX_SESSIONS_PER_RUN)
    args = ap.parse_args(argv)
    if not enabled():
        _out('TFB_RESEARCH_BULK is not "on": nothing was read')
        return 0
    try:
        first = _dt.date.fromisoformat(args.first).isoformat()
    except ValueError:
        _out("--first is a date (YYYY-MM-DD)")
        return 2
    if not 1 <= args.max_sessions <= 20:
        _out("--max-sessions is 1 to 20")
        return 2
    token = _env("EODHD_API_KEY")
    budget = None
    if source is None:
        if not token:
            _out("EODHD_API_KEY is missing")
            return 2
        source = LiveSource(token)
        budget = lambda planned, part, today: budget_check(token, planned, part, today)  # noqa: E731
    run_id, commit = _env("GITHUB_RUN_ID"), _env("GITHUB_SHA")
    try:
        if store is None:
            store = LiveStore(ams.make_session(), _env("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36"),
                              _env("TFB_BQ_DATASET", "tfb_archive"), _env("TFB_BQ_LOCATION", "US"), run_id)
        return run(store, source, write=args.write, now_fn=now_fn, budget=budget, first=first,
                   max_sessions=args.max_sessions, run_id=run_id, commit=commit)
    except Exception as exc:  # noqa: BLE001 - a public log never carries a provider URL or a key
        _out("stopped: " + asd._scrub(f"{type(exc).__name__}: {exc}", token)[:300])
        _out("at " + where(exc))
        return 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
