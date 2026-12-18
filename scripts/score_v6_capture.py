"""scripts/score_v6_capture.py - the capture of the score v6 shadow protocol.

VERSION 1.0.9 (2026-12-18)

WHAT IT IS
config/score_v6_shadow_protocol_v1.json (frozen, v1.0.2) compares on paper a
target-free score (v6) with the live score (v5) over twelve windows. Each
window starts from one formation: the inputs of every name as they stood after
the formation close, captured once and never replaced. This script takes that
capture and hands it to scripts/score_v6_shadow.py, which applies every rule.

  1. production's snapshot   the archive's latest universe snapshot: the list
                             of names, and v5 - production's own stored monthly
                             score with its whole row (ChatGPT's ruling of 17
                             Dec, option A: the exported snapshot cannot be
                             replayed through the scorer, so production's own
                             score is taken, and only when its vintage is the
                             formation's)
  2. the calendar            the daily bars of SPY: the sessions, continuous
  3. bars                    daily bars of EVERY listed name
  4. fundamentals            one request for every name whose captured close
                             reaches 5 USD, with the protocol's provider fields

then, only once the capture is known to be complete, it scores the formation,
builds both books, runs the three checks the protocol puts before any outcome,
and writes everything.

V5 IS VALID FOR A NAME ONLY WHEN (option A's conditions)
  * production's snapshot was taken after the formation close and before 07:30
    New York on the trade day (for a dry run: after the dry run's price date);
  * the row itself was refreshed after the formation close and before the
    deadline, on the snapshot's day (its last update time; ChatGPT: the
    snapshot's own time only records the table's rebuild);
  * the row's scorer version is the pinned one (5.12.0), and so is the
    scorer that made its recommendation;
  * the row came from a full run of production's data engine
    (acquisition_status:success) and carries no mark of a quote-only refresh:
    scripts/intraday_quote_refresh.py moves the price and the row's times but
    keeps the score (acquisition_status:preserved, intraday_quote_...), so
    such a row's score may predate the formation close (Codex, 17 Dec);
  * the row's price is the formation close within 0.5% (a check of
    discrepancy, not of vintage);
  * the row carries a score.
A name that fails one has no v5 and so stays out of the matched pool; the
reason is kept. If the snapshot itself is outside the window, or production's
version is not the pinned one, the formation's v5 is invalid and the seal is
inconclusive: nothing is substituted, then or later.

PRODUCTION'S SCORING RUN (option A's last condition; ChatGPT, 17 Dec)
A seal qualifies only when production's own full monthly scoring run - pinned
code, settings, switches and sources, on the formation's closing prices - is
bound to the formation. That binding is the next build (protocol v1.0.3: a
capture triggered by production's publication and bound to its run). Until it
exists, run_binding() answers "not bound" and no seal qualifies: a seal is still
locked and recorded, NOT qualified, never qualified on row times alone.

BIGQUERY READS
query_all() waits for each query to finish, follows every result page and
refuses a read shorter than the result's row count (Codex, 17 Dec: one page of
the snapshot is not the snapshot). table_present() is True on 200, False on 404
and stops the run on any other answer: an outage is never read as "no lock"
(ChatGPT, 17 Dec).

THE CALENDAR (ChatGPT, 17 Dec)
The sessions are NYSE's, frozen here by value from NYSE's published holiday
calendar (full-day closures from July 2025 to December 2027; early closes are
sessions). Both calendar listings (SPY, QQQ) must hold exactly those sessions
over the last 260 sessions to the last completed one; a day missing from both
is caught. 430 calendar days of bars hold at least 290 sessions.
1.0.4: the calendar, the paginated reader and the table check live in
scripts/capture_safety.py, shared with january_test_seal; the code is moved
unchanged and keeps its names here, so nothing this collector does changes.
1.0.5: protocol 1.0.2 adopts research registry 1.0.3 - prices come from valid
observations only, a bar with a close and a volume above zero (ChatGPT, 17 Dec:
a zero-volume 999 at d-21 among valid 100s came back as px_d21 and
px_high_252). A filler bar is never a price; a session without a valid one
carries the last valid price; the windows and thresholds are unchanged.
1.0.6: the raw answer is checked before it is converted (ChatGPT, 17 Dec,
through the real chart parser): a timestamp that is not a whole number, a
price or volume that is not a number (a boolean volume read as 1), an adjusted
close list whose length differs from the timestamps (261 for 260 shifted a 999
onto a session), or one trading date given twice makes the answer unreadable.
Prices come only from verified NYSE sessions of the frozen table: a weekend or
holiday bar (a Sunday 999 before a Monday without a trade) never becomes a
price, and the observation that seeds a carried price must be a session too.
1.0.7: the raw check is part of accepting an answer (ChatGPT, 17 Dec): the v6
source (V6Source) accepts a chart answer inside the retry loop only when
January's shape check and raw_chart_error both pass, so a malformed first answer
is asked again rather than archived as ok and failed; bars_shape keeps the check
as a safeguard. Metadata that is present but not an object is malformed.
January's own source is unchanged.
1.0.8: the v6 source accepts an answer only when it passes the raw check AND
parses into a non-empty list of dated bars (ChatGPT, 17 Dec): an answer with no
timestamps, or whose closes are all null, is asked again instead of being
accepted and failing later; metadata that is not an object is refused even
when there are no timestamps; bars_shape never lets a parser error escape.
1.0.9 (18 Dec): the three table specs carry the four parts that
archive_symbol_deep.ensure_table unpacks (schema, partition field, clustering,
description). 1.0.8 gave two, so the dry run of 17 Dec 16:33 UTC read every
answer and then stopped before its first write ("not enough values to unpack").
Window 1 forms on 31 Dec; without this its capture could not be stored. No rule,
input or output changes.

SEALING IS NOT ARMED (ChatGPT, 17 Dec)
SEALING_ARMED is False. Inside an open window the collector takes only its
daily dry run: no reservation, no lock, no seal, so window 1 cannot be consumed
by a capture that cannot qualify. Arming is a reviewed change of this file, made
only after protocol v1.0.3 binds production's scoring run (run, attempt, both
source pages, the deployed scorer and its settings throughout the scoring) and
an end-to-end dry run has shown at least 1,000 matched issuers, a verified
common data vintage and every check passing.

THE RESERVATION (ChatGPT, 17 Dec)
Before any input of a seal is written, a reservation row names the capture.
A window with a reservation is taken: if its lock never follows (an interruption
between reservation and lock), the window is inconclusive and no later capture
replaces it.

MODES (--mode auto, the default)
  seal     inside a window (after the formation close, before 07:30 New York on
           the trade day) while that window has no locked capture. The first
           complete capture is the window's capture, locked whatever its checks
           say; it qualifies only if v5 is valid and every check passes. A later
           run finds it and stops: nothing cures a capture that does not qualify.
           A capture qualifies only if v5 is valid, production's run is bound,
           every check passes and the matched pool meets the floor.
  dry run  before the first window opens, once a day; the same work, never a seal
  idle     any other time: nothing is read
--mode dry-run forces a dry run (--limit N reads N names only).

WHAT IT WRITES (only with --write; every load is an append)
  v6_capture_raw       every answer as downloaded, with its request, times,
                       status and SHA-256, and production's row of each name
  v6_capture_names     one row a listed name: what it is, why it is out, its
                       inputs, percentiles, score, v5, pool and book marks
  v6_capture_attempts  one row a capture, written last: complete or not, the
                       counts, the canonical manifest and its SHA-256
No code path truncates, replaces or deletes these tables.

COMPLETE (fixed before anything is scored; independent of coverage)
The universe list holds at least 3,000 names and the calendar answered; the
names whose requests still failed after three attempts are at most 1% of the
names read (a name counts once); the capture took at most 5 hours (inside
GitHub's six-hour job); and for a seal the price date is
the window's formation day and the capture ended before the deadline. A failed
request is never the same as an absent input, and it is never retried later.

PRIVACY (the repository and its logs are public)
The log carries counts, times and digests. It never carries a symbol, a score,
a ranking or a book; those stay in the private archive.

ENVIRONMENT
  TFB_V6_CAPTURE         off = do nothing (default on)
  EODHD_API_KEY          the fundamentals provider's key
  GOOGLE_SHEETS_CREDENTIALS, TFB_BQ_PROJECT, TFB_BQ_DATASET, TFB_BQ_LOCATION
  GITHUB_SHA, GITHUB_RUN_ID   recorded with the capture when present

EXIT  0 idle or a complete capture, 1 an incomplete capture, 2 a usage error.
Paper research only: not a forecast, not advice to trade.
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import os
import re
import statistics
import sys
import time
import urllib.parse
import uuid
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

import archive_market_series as ams   # same folder: the Yahoo reader and the BigQuery session
import archive_symbol_deep as asd     # same folder: table, load and provider helpers
import january_test_seal as jt        # same folder: the two providers' reader and the field parser
import score_v6_shadow as v6          # same folder: every rule of the protocol
import capture_safety as cs           # same folder: NYSE's frozen calendar, the paginated reader, the table check
from capture_safety import (          # 1.0.4: one copy, shared with january_test_seal; same names, same behaviour
    NYSE_CLOSURES, NYSE_TABLE_FROM, NYSE_TABLE_TO, calendar_mismatch, last_completed_session,
    ny_moment, nyse_sessions, table_present)
from capture_safety import is_nyse_session  # noqa: F401 - kept under this name for its tests

__version__ = "1.0.9"

TABLE_ATTEMPTS = "v6_capture_attempts"
TABLE_RAW = "v6_capture_raw"
TABLE_NAMES = "v6_capture_names"
UNIVERSE_TABLE = "snap_universe_latest"
CALENDAR_SYMBOL = "SPY"
CALENDAR_CHECK = "QQQ"               # a second listing's sessions must agree: a missing day in one is caught
SEALING_ARMED = False                # see SEALING IS NOT ARMED above; arming is a reviewed change, never a variable
CAL_CHECK_SESSIONS = 260             # T1 needs 253 session dates to d, the dollar volume 63
PINNED_V5 = "5.12.0"
PINNED_RECO_SOURCE = "scoring.py v" + PINNED_V5
FULL_RUN_STATUS = "success"          # production's data engine marks a row of a full run acquisition_status:success
PRICE_MATCH = 0.005                  # production's price must be the formation close within 0.5%
PRICE_FLOOR = 5.0                    # fundamentals are read for every listed name whose captured close reaches it
MIN_LIST_NAMES = 3000
MAX_FAILED_SHARE = 0.01
MAX_HOURS = 5.0                      # inside GitHub's six-hour job, leaving time to score and store
REMOVAL_SAMPLE = 12                  # names put through the full check 1 at each formation (all scored names get the light one)
COST_FUNDAMENTALS = 10
SEAL_BUDGET_SHARE = 0.95
RAW_CHUNK_BYTES = 24 * 1024 * 1024
SOURCE_SETTINGS = {
    "capture": {"attempts": 3},
    "calendar": {"bars_calendar_days": 430, "check_sessions": CAL_CHECK_SESSIONS,
                 "nyse_table": [NYSE_TABLE_FROM, NYSE_TABLE_TO]},   # 430 days hold at least 290 sessions
    "fields": {"fundamentals_filter": "General,Highlights,AnalystRatings,SplitsDividends,Earnings::Trend"},
}
NY = cs.NY
UTC = cs.UTC

_S, _F, _I, _B = "STRING", "FLOAT", "INTEGER", "BOOLEAN"
_f = jt._f

SCHEMA_ATTEMPTS = [
    _f("capture_id", _S, "REQUIRED", "identity of the capture"),
    _f("mode", _S, "REQUIRED", "reserved (before any input), seal (the lock, before scoring), seal_result or dry_run"),
    _f("window_no", _I, "NULLABLE", "the window of a seal"),
    _f("started_at", "TIMESTAMP", "REQUIRED", "when the capture began (UTC)"),
    _f("finished_at", "TIMESTAMP", "REQUIRED", "when its last answer arrived (UTC)"),
    _f("price_date", "DATE", "NULLABLE", "the formation day: the last completed session found"),
    _f("complete", _B, "REQUIRED", "the capture met the definition of complete"),
    _f("v5_valid", _B, "REQUIRED", "production's snapshot is of the formation's vintage and version"),
    _f("v5_run_bound", _B, "NULLABLE", "production's full scoring run is bound to the formation (option A)"),
    _f("sealed", _B, "REQUIRED", "this capture is the window's capture, locked: the first complete one"),
    _f("qualified", _B, "REQUIRED", "sealed, v5 valid, production's run bound, every check passed: the formation counts"),
    _f("reason", _S, "NULLABLE", "why it is not complete or not valid, or a note"),
    _f("listed", _I, "NULLABLE", "names on production's snapshot"),
    _f("candidates", _I, "NULLABLE", "names whose fundamentals were read (captured close at or above 5 USD)"),
    _f("failed", _I, "NULLABLE", "names whose requests failed"),
    _f("eligible", _I, "NULLABLE", "names inside the universe"),
    _f("scored", _I, "NULLABLE", "names with a v6 score"),
    _f("pooled", _I, "NULLABLE", "names with both scores: the matched pool"),
    _f("coverage_ok", _B, "NULLABLE", "the pool holds the protocol's 1,000 issuers"),
    _f("protocol_version", _S, "REQUIRED", "version of the protocol file"),
    _f("protocol_sha256", _S, "REQUIRED", "SHA-256 of the protocol file"),
    _f("script_version", _S, "REQUIRED", "version of this script"),
    _f("scorer_version", _S, "REQUIRED", "version of score_v6_shadow"),
    _f("code_commit", _S, "NULLABLE", "the commit the run checked out"),
    _f("manifest_sha256", _S, "NULLABLE", "SHA-256 of the canonical manifest"),
    _f("manifest", _S, "NULLABLE", "the canonical manifest (JSON)"),
    _f("run_id", _S, "NULLABLE", "the workflow run"),
]
SCHEMA_RAW = list(jt.SCHEMA_RAW)
SCHEMA_NAMES = [
    _f("capture_id", _S, "REQUIRED", "identity of the capture"),
    _f("capture_date", "DATE", "REQUIRED", "UTC day the capture began"),
    _f("symbol", _S, "REQUIRED", "the listed name"),
    _f("list_market_cap", _F, "NULLABLE", "market cap on production's snapshot"),
    _f("list_price", _F, "NULLABLE", "price on production's snapshot"),
    _f("prescreen", _S, "NULLABLE", "why the name's fundamentals were not read, if they were not"),
    _f("request_failed", _B, "REQUIRED", "a request of the name failed after its attempts"),
    _f("status", _S, "NULLABLE", "excluded, not_scored or scored (scorer)"),
    _f("reason", _S, "NULLABLE", "the first rule the name fails, or its first missing input"),
    _f("sector", _S, "NULLABLE", "sector as captured"),
    _f("industry", _S, "NULLABLE", "industry as captured"),
    _f("issuer_number", _S, "NULLABLE", "the provider's issuer number"),
    _f("market_cap", _F, "NULLABLE", "market value as captured"),
    _f("close", _F, "NULLABLE", "the traded close of the formation day"),
    _f("dollar_volume_63", _F, "NULLABLE", "median close x volume of the last 63 sessions"),
    _f("score", _F, "NULLABLE", "the v6 score"),
    _f("v5_overall", _F, "NULLABLE", "production's stored monthly score, when valid"),
    _f("v5_reason", _S, "NULLABLE", "why v5 is not valid for the name, if it is not"),
    _f("pooled", _B, "REQUIRED", "in the matched pool"),
    _f("book_v6", _B, "REQUIRED", "in the v6 book"),
    _f("book_v5", _B, "REQUIRED", "in the v5 book"),
    _f("shares_v6", _I, "NULLABLE", "requested whole shares of a first formation, v6"),
    _f("shares_v5", _I, "NULLABLE", "requested whole shares of a first formation, v5"),
    _f("record", _S, "NULLABLE", "the record handed to the scorer (JSON)"),
    _f("detail", _S, "NULLABLE", "inputs, percentiles, families and peer paths from the scorer (JSON)"),
]
# 1.0.9: (schema, partition field, clustering, description), the four parts archive_symbol_deep.ensure_table
# unpacks. 1.0.8 gave two, and the first daily dry run that reached the write stopped on 17 Dec (run 50102314600).
TABLES = {
    TABLE_ATTEMPTS: (SCHEMA_ATTEMPTS, None, ["mode"],
                     "Score v6 shadow: one row a capture (score_v6_capture.py); append-only"),
    TABLE_RAW: (SCHEMA_RAW, None, ["capture_id", "grp"],
                "Score v6 shadow: every provider answer as downloaded; append-only"),
    TABLE_NAMES: (SCHEMA_NAMES, None, ["capture_id"],
                  "Score v6 shadow: the funnel, inputs and books of every listed name; append-only"),
}


def _out(msg: str) -> None:
    print(msg, flush=True)


def _env(name: str, default: str = "") -> str:
    return (os.environ.get(name) or default).strip()


def enabled() -> bool:
    return _env("TFB_V6_CAPTURE", "on").lower() not in ("off", "0", "false", "no")


def number(v: Any) -> Optional[float]:
    """A finite number from a number or a numeric text (the provider sends both); else None."""
    if isinstance(v, bool) or v is None:
        return None
    if isinstance(v, str):
        try:
            v = float(v.strip())
        except ValueError:
            return None
    return v6.num(v)


# --------------------------------------------------------------------- the calendar
def window_bounds(w: Dict[str, Any]) -> Tuple[_dt.datetime, _dt.datetime]:
    """A seal may be taken from 16:15 New York on the formation day until 07:30 New York on the trade day."""
    return ny_moment(w["formation_close"], 16, 15), ny_moment(w["trade_close"], 7, 30)


def decide(proto: Dict[str, Any], now: _dt.datetime, sealed: Iterable[int], dry_done: bool,
           forced: str = "auto", inconclusive: Iterable[int] = ()) -> Tuple[str, Optional[Dict[str, Any]], str]:
    """(mode, window, why). mode is seal, dry_run or idle. A window reserved and never locked is inconclusive."""
    windows = proto["calendar"]["windows"]
    if forced == "dry-run":
        return "dry_run", None, "a dry run was asked for"
    sealed = set(int(x) for x in sealed)
    inconclusive = set(int(x) for x in inconclusive)
    for w in windows:
        opens, closes = window_bounds(w)
        if opens <= now < closes:
            if int(w["window"]) in sealed:
                return "idle", w, "window %d is sealed" % int(w["window"])
            if int(w["window"]) in inconclusive:
                return "idle", w, "window %d is inconclusive: its capture was reserved and never locked" % int(w["window"])
            if not SEALING_ARMED:
                if dry_done:
                    return "idle", None, "window %d is open, sealing is not armed, and a dry run was already taken today" % int(w["window"])
                return "dry_run", None, "window %d is open but sealing is not armed: one dry run a day" % int(w["window"])
            return "seal", w, "window %d is open until %s" % (int(w["window"]), jt.stamp(closes))
    first_open = window_bounds(windows[0])[0]
    if now < first_open:
        if dry_done:
            return "idle", None, "a dry run was already taken today"
        return "dry_run", None, "before the first window: one dry run a day"
    return "idle", None, "no window is open"


# --------------------------------------------------------------------- one name's record
def sessions_from(bars: Sequence[Dict[str, Any]], today: str) -> List[str]:
    """The sessions: the calendar symbol's bars with a positive close, up to today."""
    return sorted({b["date"] for b in bars if (number(b.get("close")) or 0) > 0 and b["date"] <= today})


def verified_session(day: Any) -> bool:
    """1.0.6: a day of the frozen NYSE table that is a session. A bar on any other day is never a price."""
    if not isinstance(day, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day) or not (NYSE_TABLE_FROM <= day <= NYSE_TABLE_TO):
        return False
    try:
        return is_nyse_session(day)
    except ValueError:
        return False


def _real(v: Any) -> bool:
    """A JSON number that is a number: not a boolean, finite."""
    return isinstance(v, (int, float)) and not isinstance(v, bool) and v == v and v not in (float("inf"), float("-inf"))


def raw_chart_error(payload: Any) -> Optional[str]:
    """1.0.6 (ChatGPT, 17 Dec): why a chart answer cannot be converted, else None. Checked before the parser
    converts or de-duplicates anything: whole-number timestamps; every quote list and the adjusted-close list as
    long as the timestamps; every value null or a real number; one bar a trading date."""
    try:
        r0 = payload["chart"]["result"][0]
    except (KeyError, IndexError, TypeError):
        return "the chart answer has no result"
    if not isinstance(r0, dict):
        return "the chart answer has no result"
    if "meta" in r0 and not isinstance(r0["meta"], dict):
        return "the chart answer's metadata is not an object"     # 1.0.7: before the parser reads it (1.0.8: always)
    ts = r0.get("timestamp")
    if ts in (None, []):
        return None                                           # no session in the range: the shape check decides
    if not isinstance(ts, list) or any(not isinstance(t, int) or isinstance(t, bool) for t in ts):
        return "the chart answer's timestamps are not whole numbers"
    meta = r0.get("meta") or {}
    off = meta.get("gmtoffset", 0)
    if off is None:
        off = 0
    if not isinstance(off, int) or isinstance(off, bool):
        return "the chart answer's offset is not a whole number"
    ind = r0.get("indicators")
    try:
        quote = ind["quote"][0]
        adj = ind["adjclose"][0]["adjclose"]
    except (KeyError, IndexError, TypeError):
        return "the chart answer lacks its quote or adjusted-close list"
    if not isinstance(quote, dict):
        return "the chart answer lacks its quote or adjusted-close list"
    for k, seq in [(k, quote.get(k)) for k in ("open", "high", "low", "close", "volume")] + [("adjclose", adj)]:
        if not isinstance(seq, list) or len(seq) != len(ts):
            return f"the chart answer's {k} list does not match its timestamps"
        if any(v is not None and not _real(v) for v in seq):
            return f"the chart answer's {k} list holds a value that is not a number"
    try:
        days = [_dt.datetime.fromtimestamp(t + off, tz=UTC).strftime("%Y-%m-%d") for t in ts]
    except (OverflowError, OSError, ValueError):
        return "the chart answer holds a timestamp that is not a date"
    if len(set(days)) != len(days):
        return "the chart answer gives one trading date twice"
    return None


def v6_chart_error(obj: Any) -> Optional[str]:
    """1.0.7: what the v6 source accepts: January's shape check, then the raw check."""
    return jt.chart_shape_error(obj) or raw_chart_error(obj)


def v6_accepts(body: str, now_ts: int) -> bool:
    """1.0.8 (ChatGPT, 17 Dec): an answer the v6 source accepts passes the raw check and parses into a non-empty
    list of dated bars. Anything else - no timestamps, every close null, an error the parser would raise - is asked
    again, and the name fails only when every answer is refused."""
    try:
        payload = json.loads(body)
        if v6_chart_error(payload):
            return False
        bars = ams.parse_chart(payload, now_ts)
    except (ValueError, TypeError, KeyError, AttributeError, IndexError):
        return False
    return bool(bars) and all(isinstance(b, dict) and isinstance(b.get("date"), str) for b in bars)


class V6Source(jt.LiveSource):
    """1.0.7 (ChatGPT, 17 Dec): January's reader with v6's acceptance. A chart answer is accepted inside the retry
    loop only when v6_chart_error passes, so a malformed answer is asked again (and fails only if every attempt is
    malformed) instead of being archived as ok after one attempt. Everything else is January's, unchanged."""

    def bars(self, symbol: str) -> Dict[str, Any]:
        now_ts = int(self.now_fn().timestamp())
        p1, p2 = now_ts - self.days * 86400, now_ts + 86400
        ysym = urllib.parse.quote(asd.yahoo_symbol(symbol), safe="")
        path = ams.YAHOO_PATH.format(sym=ysym, p1=p1, p2=p2)
        return self._read(["https://" + h + path for h in ams.YAHOO_HOSTS], "yahoo chart v8",
                          {"interval": "1d", "period1": p1, "period2": p2, "events": "div,splits"},
                          lambda body: v6_accepts(body, now_ts))


def valid_observation(b: Dict[str, Any]) -> bool:
    """Research registry 1.0.3 (protocol 1.0.2): a bar counts only with a close above zero and volume above zero.
    A zero-volume bar - flat or with a range - and a bar whose volume is missing are not observations."""
    return (number(b.get("close")) or 0) > 0 and (number(b.get("volume")) or 0) > 0


def price_facts(bars: Sequence[Dict[str, Any]], sessions: Sequence[str], d: str) -> Dict[str, Any]:
    """The price fields of a record, from valid observations only (registry 1.0.3, protocol 1.0.2). A session
    without one carries the last valid price (the registry's rule); T1 needs 253 session dates through d and T2
    needs 252, so the name's first valid observation must be on or before the first of them. The close is the
    traded close of d. A filler bar the provider writes for a session without a trade never becomes a price.
    1.0.6: only bars on verified NYSE sessions count, the one that seeds a carried price included."""
    good = sorted((b for b in bars if verified_session(b.get("date")) and valid_observation(b)), key=lambda b: b["date"])
    by_day = {b["date"]: b for b in good}
    out = {"close": None, "px_d": None, "px_d21": None, "px_d252": None, "px_high_252": None, "dollar_volume_63": None}
    if d not in sessions:
        return out
    idx = sessions.index(d)
    today = by_day.get(d)
    if today is not None:
        out["close"] = number(today.get("close"))
    first = good[0]["date"] if good else None

    def carried(day: str) -> Optional[float]:
        last = None
        for b in good:
            if b["date"] > day:
                break
            last = b
        return number((last or {}).get("adj_close")) if last else None

    if today is not None:
        out["px_d"] = number(today.get("adj_close"))
    if idx >= 21 and first is not None and first <= sessions[idx - 21]:
        out["px_d21"] = carried(sessions[idx - 21])
    if idx >= 252 and first is not None and first <= sessions[idx - 252]:
        out["px_d252"] = carried(sessions[idx - 252])
    if idx >= 251 and first is not None and first <= sessions[idx - 251]:
        prices = [carried(s) for s in sessions[idx - 251: idx + 1]]
        if all(p is not None for p in prices):
            out["px_high_252"] = max(prices)
    window = sessions[max(0, idx - 62): idx + 1]
    values = []
    for s in window:
        b = by_day.get(s)
        c, v = (number(b.get("close")), number(b.get("volume"))) if b else (None, None)
        values.append(c * v if c is not None and v is not None else 0.0)
    if len(window) == 63:
        out["dollar_volume_63"] = statistics.median(values)
    return out


def fundamental_facts(obj: Any, proto: Dict[str, Any]) -> Dict[str, Any]:
    """The provider fields the protocol names, as they stand in the answer."""
    rules = proto["score"]["families"]["revisions"]["rules"]
    f = jt.parse_fundamentals(obj, str(rules["period"]))
    h = jt._section(obj if isinstance(obj, dict) else {}, "Highlights")
    return {
        "sec_type": f["sec_type"], "country": f["country"], "currency": f["currency"], "exchange": f["exchange"],
        "primary_ticker": f["primary_ticker"], "issuer_number": f["issuer_number"], "delisted": f["delisted"],
        "sector": f["sector"], "industry": f["industry"], "market_cap": number(f["market_cap"]),
        "roa": number(h.get("ReturnOnAssetsTTM")), "roe": number(h.get("ReturnOnEquityTTM")),
        "operating_margin": number(h.get("OperatingMarginTTM")), "revenue_ttm": number(h.get("RevenueTTM")),
        "eps_ttm": number(h.get("DilutedEpsTTM")), "book_value_ps": number(h.get("BookValue")),
        "eps_now": number(f["eps_now"]), "eps_90": number(f["eps_90"]), "eps_analysts": number(f["eps_analysts"]),
        "fiscal_end": f["fiscal_end"], "last_split_date": f["last_split_date"], "target": number(f["target"]),
    }


def v5_check(prod: Optional[Dict[str, Any]], close: Optional[float], after: Optional[_dt.datetime] = None,
             before: Optional[_dt.datetime] = None) -> Tuple[Optional[float], Optional[str]]:
    """Production's stored score for the name, when its row is of the formation's vintage and version: the row
    itself was refreshed after the formation close (and before the deadline), on the day of the snapshot, by the
    pinned scorer, and its price is the formation close within 0.5% (a check of discrepancy, not of vintage)."""
    if prod is None:
        return None, "v5_not_listed"
    if str(prod.get("scoring_schema_version") or "") != PINNED_V5 or \
            str(prod.get("scoring_reco_source") or "") != PINNED_RECO_SOURCE:
        return None, "v5_version"
    score = number(prod.get("overall_score"))
    if score is None:
        return None, "v5_no_score"
    run = row_run(prod.get("warnings"))
    if run is not None:
        return None, run
    if after is not None:
        updated = row_time(prod.get("last_updated_utc"))
        if updated is None or updated <= after or (before is not None and updated >= before):
            return None, "v5_row_vintage"
        age = number(prod.get("snapshot_age_days"))
        if age is not None and age != 0.0:
            return None, "v5_row_vintage"
    price = number(prod.get("current_price"))
    if close is None or price is None or close <= 0 or abs(price / close - 1.0) > PRICE_MATCH:
        return None, "v5_price_vintage"
    return score, None


def row_run(warnings: Any) -> Optional[str]:
    """None when the row came from a full run of production's data engine; else why not. A quote-only refresh
    keeps the score and moves the price and the row's times (scripts/intraday_quote_refresh.py: acquisition_status
    preserved, intraday_quote_... marks), so its score may predate the formation close."""
    text = str(warnings or "")
    status = None
    for part in text.split(";"):
        key, _, value = part.strip().partition(":")
        k = key.strip().lower()
        if k.startswith("intraday_quote_"):
            return "v5_preserved"
        if k == "acquisition_status":
            if status is not None and status != value.strip().lower():
                return "v5_not_full_run"                     # two statuses: not one run's row
            status = value.strip().lower()
    if status == "preserved":
        return "v5_preserved"
    if status != FULL_RUN_STATUS:
        return "v5_not_full_run"
    return None


def run_binding(session: Any, project: str, dataset: str, location: str, *, close_at: Optional[_dt.datetime],
                deadline: Optional[_dt.datetime]) -> Tuple[bool, str]:
    """Is production's full monthly scoring run bound to this formation? Option A's last condition (ChatGPT, 17
    Dec): pinned code, settings, switches and sources on the formation's closing prices, shown by the run itself,
    not by row times. The binding is the next build (protocol v1.0.3); until then no seal qualifies."""
    return False, "production's scoring run is not bound to the formation (the binding comes with protocol v1.0.3)"


def row_time(v: Any) -> Optional[_dt.datetime]:
    """A row time as BigQuery writes it in JSON: epoch seconds, as a number or a text, or an ISO text."""
    n = number(v)
    if n is not None:
        return _dt.datetime.fromtimestamp(n, tz=UTC)
    return parse_ts(v) if isinstance(v, str) else None


# --------------------------------------------------------------------- storage
def ensure_tables(session: Any, project: str, dataset: str) -> None:
    for table, spec in TABLES.items():
        asd.ensure_table(session, project, dataset, table, spec=spec)


def query_all(session: Any, project: str, location: str, sql: str, **kw: Any) -> List[Dict[str, Any]]:
    """capture_safety.query_all under this collector's job label."""
    return cs.query_all(session, project, location, sql, label="score-v6-capture", **kw)


def taken(session: Any, project: str, dataset: str, location: str) -> Tuple[Dict[int, Dict[str, Any]], Dict[int, str]]:
    """({window: manifest} of the locked captures, {window: capture id} of reservations never locked)."""
    if not table_present(session, project, dataset, TABLE_ATTEMPTS):
        return {}, {}
    rows = query_all(session, project, location,
                     f"SELECT window_no, mode, capture_id, manifest FROM `{project}.{dataset}.{TABLE_ATTEMPTS}` "
                     "WHERE mode IN ('reserved', 'seal') ORDER BY started_at")
    locked: Dict[int, Dict[str, Any]] = {}
    reserved: Dict[int, str] = {}
    for r in rows:
        try:
            w = int(r["window_no"])
        except (TypeError, ValueError):
            raise RuntimeError("a reservation or lock row carries no window") from None
        if r.get("mode") == "seal":
            locked.setdefault(w, json.loads(r.get("manifest") or "{}"))
        else:
            reserved.setdefault(w, str(r.get("capture_id") or ""))
    return locked, {w: c for w, c in reserved.items() if w not in locked}


def seals(session: Any, project: str, dataset: str, location: str) -> Dict[int, Dict[str, Any]]:
    """{window: manifest} of the locked captures; a window has at most one, qualified or not."""
    return taken(session, project, dataset, location)[0]


def dry_run_done(session: Any, project: str, dataset: str, location: str, day: str) -> bool:
    if not table_present(session, project, dataset, TABLE_ATTEMPTS):
        return False
    rows = query_all(session, project, location,
                     f"SELECT COUNT(*) AS n FROM `{project}.{dataset}.{TABLE_ATTEMPTS}` "
                     f"WHERE mode = 'dry_run' AND complete AND DATE(started_at) = DATE '{day}' "
                     "AND IFNULL(reason, '') NOT LIKE 'limited%'")
    return bool(rows) and int(float(rows[0].get("n") or 0)) > 0


def production(session: Any, project: str, dataset: str, location: str) -> Tuple[List[Dict[str, Any]], Optional[str]]:
    """Production's latest snapshot of US equities: one row a symbol, whole, with the time it was taken."""
    rows = query_all(session, project, location,
                     "SELECT symbol, CAST(snapshot_at AS STRING) AS snap_at, TO_JSON_STRING(t) AS row_json "
                     f"FROM `{project}.{dataset}.{UNIVERSE_TABLE}` t "
                     "WHERE symbol LIKE '%.US' AND asset_class = 'EQUITY' ORDER BY symbol")
    out, seen, snap = [], set(), None
    for r in rows:
        sym = str(r.get("symbol") or "")
        if not sym or sym in seen:
            continue
        seen.add(sym)
        try:
            row = json.loads(r.get("row_json") or "{}")
        except ValueError:
            row = {}
        out.append({"symbol": sym, "row": row, "row_json": r.get("row_json") or "{}"})
        snap = max(snap or "", str(r.get("snap_at") or "")) or snap
    return out, snap


def load_chunks(session: Any, project: str, dataset: str, location: str, table: str,
                rows: List[Dict[str, Any]], run_id: str, limit: int = RAW_CHUNK_BYTES) -> int:
    done, chunk, size = 0, [], 0
    for r in rows:
        weight = len(r.get("payload") or r.get("record") or "") + 800
        if chunk and size + weight > limit:
            done += asd.load(session, project, dataset, location, table, None, chunk, run_id,
                             schema=TABLES[table][0], disposition="WRITE_APPEND")
            chunk, size = [], 0
        chunk.append(r)
        size += weight
    if chunk:
        done += asd.load(session, project, dataset, location, table, None, chunk, run_id,
                         schema=TABLES[table][0], disposition="WRITE_APPEND")
    return done


# --------------------------------------------------------------------- the capture
def parse_ts(text: Optional[str]) -> Optional[_dt.datetime]:
    if not text:
        return None
    t = str(text).strip().replace(" UTC", "+00:00").replace("Z", "+00:00").replace(" ", "T", 1)
    try:
        out = _dt.datetime.fromisoformat(t)
    except ValueError:
        return None
    return out if out.tzinfo else out.replace(tzinfo=UTC)


def bars_shape(text: str, parse: Callable[[str, int], Any], now_ts: int) -> Optional[List[Dict[str, Any]]]:
    """The bars of an answer, or None when the answer is not a list of dated bars. 1.0.6: a chart answer is
    checked raw first (raw_chart_error); one that fails is unreadable, never converted."""
    payload = json.loads(text)
    if isinstance(payload, dict) and "chart" in payload and raw_chart_error(payload):
        return None
    try:
        bars, _splits = parse(text, now_ts)
    except AttributeError:                                    # 1.0.8: a parser error is an unreadable answer
        return None
    if not isinstance(bars, list) or not bars or any(not isinstance(b, dict) or not isinstance(b.get("date"), str) for b in bars):
        return None                                           # an error answer read as no bars is a failure, not a name without bars
    return bars


def fundamentals_shape(text: str) -> Optional[Dict[str, Any]]:
    """The fundamentals of an answer, or None when it is not an object with a General section."""
    obj = json.loads(text)
    return obj if isinstance(obj, dict) and isinstance(obj.get("General"), dict) else None


def capture(source: Any, listed: Sequence[Dict[str, Any]], *, proto: Dict[str, Any], mode: str,
            window: Optional[Dict[str, Any]], snapshot_at: Optional[str],
            now_fn: Callable[[], _dt.datetime], sleep: Callable[[float], None] = time.sleep,
            pause: float = 0.05, limit: int = 0) -> Dict[str, Any]:
    """Read everything, decide complete or not, then (and only then) score. Bars are read for every listed name;
    fundamentals for every name whose captured close reaches 5 USD (ChatGPT: a buffer on listed values cannot
    guarantee inclusion)."""
    started = now_fn()
    capture_day = started.strftime("%Y-%m-%d")
    raw: List[Dict[str, Any]] = []
    res: Dict[str, Any] = {"started_at": started, "complete": False, "reason": None, "price_date": None,
                           "v5_valid": False, "v5_reason": None, "v5_run_bound": False, "v5_run_reason": None,
                           "records": [], "raw": raw,
                           "counts": {"listed": len(listed)}, "result": None, "checks": {}}

    def keep(symbol: str, grp: str, ans: Dict[str, Any]) -> None:
        text = ans.get("text") or ""
        raw.append({"symbol": symbol, "grp": grp, "status": ans["status"], "attempts": int(ans.get("tries") or 0),
                    "http_status": ans.get("http"), "endpoint": ans.get("endpoint") or "", "params": ans.get("params"),
                    "started_at": ans.get("started_at") or jt.stamp(now_fn()), "finished_at": ans.get("finished_at") or jt.stamp(now_fn()),
                    "payload_sha256": jt.sha(text.encode("utf-8")) if text else None, "payload": text or None})

    def stop(reason: str) -> Dict[str, Any]:
        res["reason"], res["finished_at"] = reason, now_fn()
        return res

    if len(listed) < MIN_LIST_NAMES:
        return stop("the universe list holds %d names, fewer than %d" % (len(listed), MIN_LIST_NAMES))
    now_ts = int(started.timestamp())
    expected = nyse_sessions(last_completed_session(started), CAL_CHECK_SESSIONS)
    if expected is None:
        return stop("the frozen NYSE calendar does not cover the %d sessions to %s" % (CAL_CHECK_SESSIONS, capture_day))
    for sym in (CALENDAR_SYMBOL, CALENDAR_CHECK):
        cal = source.bars(sym)
        keep(sym, "calendar", cal)
        if cal["status"] != "ok":
            return stop("the calendar did not answer")
        try:
            cal_bars = bars_shape(cal["text"], source.parse_bars, now_ts)
        except (ValueError, TypeError, KeyError):
            cal_bars = None
        if cal_bars is None:
            return stop("the calendar's answer is not a list of dated bars")
        bad = calendar_mismatch(sym, sessions_from(cal_bars, capture_day), expected)
        if bad:
            return stop(bad)
    sessions = list(expected)
    price_date = sessions[-1]
    res["price_date"] = price_date
    if mode == "seal" and price_date != window["formation_close"]:
        return stop("the last completed session is %s, not the window's formation day %s" % (price_date, window["formation_close"]))

    # option A's formation-level conditions: the snapshot's time and production's version
    snap = parse_ts(snapshot_at)
    close_at = ny_moment(price_date, 16, 0)
    deadline = window_bounds(window)[1] if window else None
    versions: Dict[str, int] = {}
    for n in listed:
        key = str(n["row"].get("scoring_schema_version") or "")
        versions[key] = versions.get(key, 0) + 1
    main_version = max(versions.items(), key=lambda kv: kv[1])[0] if versions else ""
    if snap is None or snap <= close_at:
        res["v5_reason"] = "production's snapshot was not taken after the formation close"
    elif deadline is not None and snap >= deadline:
        res["v5_reason"] = "production's snapshot was taken after 07:30 New York on the trade day"
    elif main_version != PINNED_V5:
        res["v5_reason"] = "production's scorer is %s, not the pinned %s" % (main_version or "unknown", PINNED_V5)
    else:
        res["v5_valid"] = True
    res["counts"]["production_versions"] = dict(sorted(versions.items()))

    names = list(listed)[:limit] if limit and limit > 0 else list(listed)
    failed, read_f = 0, 0
    for n in names:
        sym = n["symbol"]
        n_failed = False
        rec: Dict[str, Any] = {"id": sym, "request_failed": False}
        b = source.bars(sym)
        keep(sym, "bars", b)
        n["prescreen"] = None
        if b["status"] == "failed":
            n_failed = True
        elif b["status"] == "ok":
            try:
                bars = bars_shape(b["text"], source.parse_bars, now_ts)
            except (ValueError, TypeError, KeyError):
                bars = None
            if bars is None:
                n_failed = True
            else:
                rec.update(price_facts(bars, sessions, price_date))
        close = rec.get("close")
        if not n_failed and (close is None or close < PRICE_FLOOR):
            n["prescreen"] = "no_traded_close" if close is None else "close_below_5"
        if not n_failed and n["prescreen"] is None:
            f = source.fundamentals(sym)
            keep(sym, "fundamentals", f)
            read_f += 1
            if f["status"] == "failed":
                n_failed = True
            elif f["status"] == "ok":
                try:
                    obj = fundamentals_shape(f["text"])
                except ValueError:
                    obj = None
                if obj is None:
                    n_failed = True
                else:
                    rec.update(fundamental_facts(obj, proto))
            keep(sym, "production_row", {"status": "ok", "text": n["row_json"], "tries": 0, "endpoint": UNIVERSE_TABLE,
                                         "params": json.dumps({"snapshot_at": snapshot_at}), "started_at": jt.stamp(started),
                                         "finished_at": jt.stamp(started)})
        if n_failed:
            rec["request_failed"] = True
            failed += 1                                       # a name counts once, whichever request failed
        if n["prescreen"] is None or n_failed:
            score, why = v5_check(n["row"], rec.get("close"), after=close_at, before=deadline)
            if not res["v5_valid"]:
                score, why = None, "v5_formation_invalid"
            rec["v5_overall"], rec["_v5_reason"] = score, why
            n["record"] = rec
            res["records"].append(rec)
        sleep(pause)
    res["counts"]["read"] = len(names)
    res["counts"]["candidates"] = read_f
    res["counts"]["failed"] = failed
    res["finished_at"] = now_fn()
    hours = (res["finished_at"] - started).total_seconds() / 3600.0
    if names and failed / len(names) > MAX_FAILED_SHARE:
        res["reason"] = "%d of %d names failed, more than %.0f%%" % (failed, len(names), 100 * MAX_FAILED_SHARE)
    elif hours > MAX_HOURS:
        res["reason"] = "the capture took %.1f hours, more than %.0f" % (hours, MAX_HOURS)
    elif mode == "seal" and res["finished_at"] >= deadline:
        res["reason"] = "the capture ended after the window's deadline"
    else:
        res["complete"] = True
    res["listed"] = listed
    return res


_REMOVABLE = (("T1", ("px_d21",)), ("T1", ("px_d252",)), ("T2", ("px_d",)), ("T2", ("px_high_252",)), ("Q1", ("roa",)),
              ("V1", ("eps_ttm",)), ("V2", ("book_value_ps",)), ("R1", ("eps_now",)), ("R1", ("eps_90",)))


def light_removal(records: Sequence[Dict[str, Any]], result: Dict[str, Any], proto: Dict[str, Any], cday: str) -> List[str]:
    """Check 1 on every scored name, cheaply: each declared input removed from the name's record must leave that
    input missing in the scorer's own reading (so the name cannot stay scored)."""
    by_id = {r["id"]: r for r in records}
    out: List[str] = []
    for i, n in result["names"].items():
        if n.get("status") != "scored":
            continue
        rec = by_id[i]
        q2 = ("roe",) if v6.is_bank(rec, proto) else ("operating_margin",)
        for key, fields in _REMOVABLE + (("Q2", q2),):
            _vals, why = v6.raw_inputs(dict(rec, **{f: None for f in fields}), proto, cday)
            if key not in why:
                out.append("a scored name keeps %s without %s" % (key, "/".join(fields)))
    return out


def score_formation(res: Dict[str, Any], proto: Dict[str, Any], capture_id: str) -> None:
    """Only for a complete capture: the scorer's result, both books, the sizes and the three checks."""
    records = []
    for rec in res["records"]:
        r = {k: v for k, v in rec.items() if not k.startswith("_")}
        r["capture_id"] = capture_id
        records.append(r)
    day, cday = res["price_date"], res["started_at"].strftime("%Y-%m-%d")
    result = v6.seal(records, proto, day, cday)
    issuers = {r["id"]: str(r.get("issuer_number") or r["id"]) for r in records}
    sample = sorted(result["pool"], key=lambda i: hashlib.sha256((day + "|" + issuers[i]).encode()).hexdigest())[:REMOVAL_SAMPLE]
    res["checks"] = {
        "same_capture": v6.check_same_capture(records, result, proto, day, cday),
        "target_independence": v6.check_target_independence(records, proto, day, cday),
        "removal": v6.check_removal(records, proto, day, cday, only=sample),
        "removal_all_light": light_removal(records, result, proto, cday),
        "removal_sample": len(sample),
    }
    res["result"], res["scored_records"] = result, records


def name_row(n: Dict[str, Any], res: Dict[str, Any], capture_id: str, capture_day: str) -> Dict[str, Any]:
    row = n["row"]
    rec = n.get("record") or {}
    out = {"capture_id": capture_id, "capture_date": capture_day, "symbol": n["symbol"],
           "list_market_cap": number(row.get("market_cap")), "list_price": number(row.get("current_price")),
           "prescreen": n.get("prescreen"), "request_failed": bool(rec.get("request_failed")),
           "status": None, "reason": None, "sector": rec.get("sector"), "industry": rec.get("industry"),
           "issuer_number": rec.get("issuer_number"), "market_cap": rec.get("market_cap"), "close": rec.get("close"),
           "dollar_volume_63": rec.get("dollar_volume_63"), "score": None, "v5_overall": rec.get("v5_overall"),
           "v5_reason": rec.get("_v5_reason"), "pooled": False, "book_v6": False, "book_v5": False,
           "shares_v6": None, "shares_v5": None,
           "record": v6.canonical({k: v for k, v in rec.items() if not k.startswith("_")}).decode("ascii") if rec else None,
           "detail": None}
    result = res.get("result")
    if result and n["symbol"] in result["names"]:
        s = result["names"][n["symbol"]]
        out.update(status=s.get("status"), reason=s.get("reason"), score=s.get("score"),
                   pooled=n["symbol"] in result["pool"],
                   book_v6=n["symbol"] in result["books"]["v6"]["names"], book_v5=n["symbol"] in result["books"]["v5"]["names"],
                   shares_v6=result["first_sizes"]["v6"].get(n["symbol"]), shares_v5=result["first_sizes"]["v5"].get(n["symbol"]),
                   detail=v6.canonical({k: s.get(k) for k in ("inputs", "missing", "peer", "percentiles", "families")}).decode("ascii"))
    return out


def build_manifest(res: Dict[str, Any], *, proto: Dict[str, Any], capture_id: str, mode: str,
                   window: Optional[Dict[str, Any]], snapshot_at: Optional[str], commit: str) -> Dict[str, Any]:
    """Counts, digests and checks; never a symbol."""
    result = res.get("result") or {}
    books = result.get("books") or {}
    return {
        "capture_id": capture_id, "mode": mode, "window": int(window["window"]) if window else None,
        "protocol": {"version": proto["version"], "sha256": proto["_sha256"]},
        "scorer_version": v6.__version__, "script_version": __version__, "code_commit": commit or None,
        "source_settings": SOURCE_SETTINGS, "price_floor_for_fundamentals": PRICE_FLOOR,
        "calendar_symbols": [CALENDAR_SYMBOL, CALENDAR_CHECK],
        "nyse_calendar": {"from": NYSE_TABLE_FROM, "to": NYSE_TABLE_TO, "check_sessions": CAL_CHECK_SESSIONS,
                          "closures_sha256": jt.sha(v6.canonical(sorted(NYSE_CLOSURES)))},
        "price_date": res.get("price_date"), "started_at": jt.stamp(res["started_at"]), "finished_at": jt.stamp(res["finished_at"]),
        "complete": bool(res["complete"]), "reason": res.get("reason"),
        "v5": {"rule": "production's stored monthly score (option A)", "pinned_version": PINNED_V5, "price_match": PRICE_MATCH,
               "snapshot_at": snapshot_at, "valid": bool(res["v5_valid"]), "reason": res.get("v5_reason"),
               "row_rule": {"reco_source": PINNED_RECO_SOURCE, "acquisition_status": FULL_RUN_STATUS,
                            "rejects": ["acquisition_status:preserved", "intraday_quote_*"]},
               "run_bound": bool(res.get("v5_run_bound")), "run_reason": res.get("v5_run_reason"),
               "versions": res["counts"].get("production_versions"),
               "by_reason": _count(r.get("_v5_reason") for r in res["records"])},
        "counts": {k: v for k, v in res["counts"].items() if k != "production_versions"},
        "scorer": {k: result.get(k) for k in ("counts", "coverage_ok", "coverage_warning", "records_digest", "digest")} if result else None,
        "books": {k: {"names_sha256": jt.sha(v6.canonical(sorted(b["names"]))), "slots_in_bills": b["slots_in_bills"],
                      "passed_over": len(b["passed_over"])} for k, b in books.items()},
        "checks": {k: (v if isinstance(v, int) else {"passed": not v, "problems": len(v)}) for k, v in (res.get("checks") or {}).items()},
        "raw_sha256": jt.sha(v6.canonical(sorted(r["payload_sha256"] or "" for r in res["raw"]))),
    }


def _count(values: Iterable[Optional[str]]) -> Dict[str, int]:
    out: Dict[str, int] = {}
    for v in values:
        key = v or "valid"
        out[key] = out.get(key, 0) + 1
    return dict(sorted(out.items()))


def run(session: Any, source_for: Callable[[Dict[str, Any]], Any], *, proto: Dict[str, Any],
        project: str, dataset: str, location: str, forced: str = "auto", write: bool = False, limit: int = 0,
        now_fn: Callable[[], _dt.datetime] = jt._utcnow, sleep: Callable[[float], None] = time.sleep,
        budget: Optional[Callable[[int, float, str], Tuple[bool, str]]] = None,
        run_id: str = "", commit: str = "") -> int:
    now = now_fn()
    existing, unlocked = taken(session, project, dataset, location)
    done_today = forced == "auto" and dry_run_done(session, project, dataset, location, now.strftime("%Y-%m-%d"))
    mode, window, why = decide(proto, now, existing.keys(), done_today, forced, inconclusive=unlocked.keys())
    _out(f"score v6 protocol {proto.get('version')}, sha256 {proto.get('_sha256')}; capture {__version__}, scorer {v6.__version__}")
    _out(f"{mode}: {why}")
    if mode == "idle":
        return 0
    if mode == "seal" and not write:
        _out("a seal needs --write; nothing was read")
        return 2
    listed, snapshot_at = production(session, project, dataset, location)
    _out(f"production's snapshot: {len(listed)} names, taken {snapshot_at}")
    planned = sum(1 for n in listed if (number(n["row"].get("current_price")) or 0) >= PRICE_FLOOR)
    planned = min(planned, limit) if limit and limit > 0 else planned
    if budget is not None:
        share = SEAL_BUDGET_SHARE if mode == "seal" else asd.max_share()
        ok, note = budget(planned * COST_FUNDAMENTALS, share, now.strftime("%Y-%m-%d"))
        _out(note)
        if not ok and mode != "seal":
            _out("the provider's day cannot carry a dry run now; nothing was read")
            return 1
    res = capture(source_for(SOURCE_SETTINGS), listed, proto=proto, mode=mode, window=window, snapshot_at=snapshot_at,
                  now_fn=now_fn, sleep=sleep, limit=limit if mode == "dry_run" else 0)
    capture_id = "v6-%s-%s" % (res["started_at"].strftime("%Y%m%dT%H%M%SZ"), uuid.uuid4().hex[:8])
    close_at = ny_moment(res["price_date"], 16, 0) if res.get("price_date") else None
    res["v5_run_bound"], res["v5_run_reason"] = run_binding(session, project, dataset, location, close_at=close_at,
                                                            deadline=window_bounds(window)[1] if window else None)
    if res["v5_run_bound"]:
        res["v5_run_reason"] = None
    capture_day = res["started_at"].strftime("%Y-%m-%d")
    locked = False
    if write and mode == "seal" and res["complete"]:
        # the complete inputs and the lock are written BEFORE scoring (ChatGPT): an interruption cannot let a later
        # capture replace this one
        ensure_tables(session, project, dataset)
        for x in res["raw"]:
            x.update(capture_id=capture_id, capture_date=capture_day)
        now_locked, now_reserved = taken(session, project, dataset, location)
        if int(window["window"]) in now_locked or int(window["window"]) in now_reserved:
            _out("a capture reserved or locked the window while this one ran; this one is not the window's")
        else:
            # the reservation names this capture before any input is written (ChatGPT): an interruption from here
            # to the lock leaves the window inconclusive, never open to a replacement
            asd.load(session, project, dataset, location, TABLE_ATTEMPTS, None,
                     [_lock_row(res, proto, capture_id, window, run_id, commit, reserve=True)],
                     run_id, schema=SCHEMA_ATTEMPTS, disposition="WRITE_APPEND")
            _out("RESERVED the window for this capture")
            load_chunks(session, project, dataset, location, TABLE_RAW, res["raw"], run_id)
            asd.load(session, project, dataset, location, TABLE_ATTEMPTS, None, [_lock_row(res, proto, capture_id, window, run_id, commit)],
                     run_id, schema=SCHEMA_ATTEMPTS, disposition="WRITE_APPEND")
            locked = True
            _out("LOCKED as the window's capture before scoring")
    if res["complete"]:
        score_formation(res, proto, capture_id)
    if limit and mode == "dry_run" and res["complete"]:
        res["reason"] = f"limited to {limit} names"
    manifest = build_manifest(res, proto=proto, capture_id=capture_id, mode=mode, window=window,
                              snapshot_at=snapshot_at, commit=commit)
    digest = jt.sha(v6.canonical(manifest))
    c, result = res["counts"], res.get("result") or {}
    sc = result.get("counts") or {}
    _out(f"price date {res.get('price_date')}; listed {c.get('listed')}, bars read {c.get('read')}, fundamentals read {c.get('candidates')}, failed {c.get('failed')}")
    _out(f"v5 {'valid' if res['v5_valid'] else 'NOT valid'}" + (f": {res['v5_reason']}" if res.get("v5_reason") else ""))
    _out("production's scoring run " + ("bound" if res["v5_run_bound"] else "NOT bound: " + str(res["v5_run_reason"])))
    if result:
        _out(f"eligible {sc.get('eligible')}, scored {sc.get('scored')}, matched pool {sc.get('pool')} "
             f"(floor 1,000: {'met' if result.get('coverage_ok') else 'NOT met'}"
             + ("; under the 1,150 warning line" if result.get("coverage_warning") else "") + ")")
        _out("not in, by reason: " + ", ".join(f"{k} {v}" for k, v in sorted((sc.get("not_in_by_reason") or {}).items(), key=lambda kv: (-kv[1], kv[0]))))
        _out("checks: " + ", ".join(f"{k} {'passed' if not v else 'FAILED (%d)' % len(v)}" for k, v in res["checks"].items() if isinstance(v, list)))
    _out(("complete" if res["complete"] else "NOT complete") + (f": {res['reason']}" if res.get("reason") else ""))
    _out(f"manifest sha256 {digest}")
    if not write:
        _out("no --write: nothing was loaded")
        return 0 if res["complete"] else 1
    ensure_tables(session, project, dataset)
    rows = [name_row(n, res, capture_id, capture_day) for n in res.get("listed") or listed]
    n_raw = 0
    if not locked:
        for x in res["raw"]:
            x.update(capture_id=capture_id, capture_date=capture_day)
        n_raw = load_chunks(session, project, dataset, location, TABLE_RAW, res["raw"], run_id)
    n_names = load_chunks(session, project, dataset, location, TABLE_NAMES, rows, run_id)
    checks_ok = bool(res.get("checks")) and all(not v for v in res["checks"].values() if isinstance(v, list))
    coverage_ok = bool(result.get("coverage_ok")) if result else False
    sealed, qualified, note = False, False, res.get("reason")
    if mode == "seal" and res["complete"]:
        # the first complete capture of a window is its capture, locked before scoring whatever the checks say
        # (ChatGPT); a failed check, an invalid v5 or a pool under the floor withholds qualification, visibly
        if not locked:
            note = "a capture reserved or locked the window while this one ran; this one is not the window's"
        else:
            qualified = bool(res["v5_valid"]) and bool(res["v5_run_bound"]) and checks_ok and coverage_ok
            if not res["v5_valid"]:
                note = "locked, NOT qualified: v5 is not valid for this formation: " + str(res.get("v5_reason"))
            elif not res["v5_run_bound"]:
                note = "locked, NOT qualified: " + str(res.get("v5_run_reason"))
            elif not checks_ok:
                note = "locked, NOT qualified: a check before any outcome failed"
            elif not coverage_ok:
                note = "locked, NOT qualified: the matched pool is under the floor of 1,000 issuers"
    attempt = {
        "capture_id": capture_id, "mode": "seal_result" if locked else mode, "window_no": int(window["window"]) if window else None,
        "started_at": jt.stamp(res["started_at"]), "finished_at": jt.stamp(res["finished_at"]),
        "price_date": res.get("price_date"), "complete": bool(res["complete"]), "v5_valid": bool(res["v5_valid"]),
        "v5_run_bound": bool(res["v5_run_bound"]), "sealed": sealed, "qualified": qualified, "reason": note, "listed": c.get("listed"), "candidates": c.get("candidates"),
        "failed": c.get("failed"), "eligible": sc.get("eligible"), "scored": sc.get("scored"), "pooled": sc.get("pool"),
        "coverage_ok": result.get("coverage_ok") if result else None,
        "protocol_version": str(proto.get("version")), "protocol_sha256": proto["_sha256"],
        "script_version": __version__, "scorer_version": v6.__version__, "code_commit": commit or None,
        "manifest_sha256": digest, "manifest": v6.canonical(manifest).decode("ascii"), "run_id": run_id or None,
    }
    asd.load(session, project, dataset, location, TABLE_ATTEMPTS, None, [attempt], run_id,
             schema=SCHEMA_ATTEMPTS, disposition="WRITE_APPEND")
    _out(f"loaded {n_raw} answers, {n_names} names and the capture row"
         + ("; the window's capture is " + ("qualified" if qualified else "NOT qualified") if locked else ""))
    return 0 if res["complete"] else 1


def _lock_row(res: Dict[str, Any], proto: Dict[str, Any], capture_id: str, window: Dict[str, Any], run_id: str,
              commit: str, reserve: bool = False) -> Dict[str, Any]:
    """The reservation (reserve=True: before any input is written) or the lock of a window (after the inputs,
    before anything is scored)."""
    c = res["counts"]
    return {"capture_id": capture_id, "mode": "reserved" if reserve else "seal", "window_no": int(window["window"]),
            "started_at": jt.stamp(res["started_at"]),
            "finished_at": jt.stamp(res["finished_at"]), "price_date": res.get("price_date"), "complete": True,
            "v5_valid": bool(res["v5_valid"]), "v5_run_bound": bool(res.get("v5_run_bound")), "sealed": not reserve, "qualified": False,
            "reason": ("reserved before the inputs are written; the lock follows" if reserve
                       else "locked before scoring; the result follows in a seal_result row"), "listed": c.get("listed"),
            "candidates": c.get("candidates"), "failed": c.get("failed"), "eligible": None, "scored": None, "pooled": None,
            "coverage_ok": None, "protocol_version": str(proto.get("version")), "protocol_sha256": proto["_sha256"],
            "script_version": __version__, "scorer_version": v6.__version__, "code_commit": commit or None,
            "manifest_sha256": jt.sha(v6.canonical(sorted(r["payload_sha256"] or "" for r in res["raw"]))),
            "manifest": None, "run_id": run_id or None}


_SYMBOL = re.compile(r"[A-Z0-9^][A-Z0-9.\-]*\.US\b")


def main(argv: Optional[Sequence[str]] = None, session: Any = None,
         source_for: Optional[Callable[[Dict[str, Any]], Any]] = None,
         now_fn: Callable[[], _dt.datetime] = jt._utcnow) -> int:
    ap = argparse.ArgumentParser(description="The capture of the score v6 shadow protocol.")
    ap.add_argument("--mode", choices=("auto", "dry-run"), default="auto")
    ap.add_argument("--write", action="store_true", help="load the capture into BigQuery (append only)")
    ap.add_argument("--limit", type=int, default=0, help="dry run only: read this many names")
    args = ap.parse_args(argv)
    if not enabled():
        _out("TFB_V6_CAPTURE is off: nothing was read")
        return 0
    if args.limit and args.mode != "dry-run":
        _out("--limit belongs to --mode dry-run")
        return 2
    proto = v6.load_protocol()
    token = _env("EODHD_API_KEY")
    budget = None
    if source_for is None:
        if not token:
            _out("EODHD_API_KEY is missing")
            return 2
        source_for = lambda p: V6Source(token, p, now_fn=now_fn)  # noqa: E731 - 1.0.7: v6's acceptance
        budget = lambda planned, share, today: asd.budget_check(  # noqa: E731
            token, planned, share, ams._default_opener, today=today)
    session = session if session is not None else ams.make_session()
    try:
        return run(session, source_for, proto=proto,
                   project=_env("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36"),
                   dataset=_env("TFB_BQ_DATASET", "tfb_archive"), location=_env("TFB_BQ_LOCATION", "US"),
                   forced=args.mode, write=args.write, limit=max(0, args.limit), now_fn=now_fn,
                   budget=budget, run_id=_env("GITHUB_RUN_ID"), commit=_env("GITHUB_SHA"))
    except Exception as exc:  # noqa: BLE001 - a public log never carries a provider URL, a key or a symbol
        _out("stopped: " + _SYMBOL.sub("<symbol>", asd._scrub(f"{type(exc).__name__}: {exc}", token))[:300])
        _out("at " + jt.where(exc))
        return 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
