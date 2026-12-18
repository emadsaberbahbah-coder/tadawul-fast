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

GATES
  TFB_RESEARCH_BULK        on (default) | off   off = nothing is read
  --write                  without it a run reads the sessions due, prints the counts and loads nothing
  TFB_RESEARCH_BULK_SHARE  the most of the provider's day a run may use (default 0.10, never above MAX_SHARE)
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
import urllib.parse
import urllib.request
import uuid
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple

sys.path.insert(0, str(Path(__file__).resolve().parent))

import archive_market_series as ams  # noqa: E402  same folder: the BigQuery session and the opener
import archive_symbol_deep as asd    # noqa: E402  same folder: table, load, query and budget helpers
import capture_safety as cs          # noqa: E402  same folder: the frozen NYSE calendar

__version__ = "1.0.0"

KINDS = ("eod", "splits", "dividends")
UNITS_PER_REQUEST = 100            # the provider counts a bulk request as 100 calls
RETRY_RESERVE = 100                # calls kept back for one retry
FIRST_SESSION = "2026-12-01"       # overlaps the last research_history bars, for reconciliation
MAX_SESSIONS_PER_RUN = 5           # a backlog is caught up over a few runs
LAG_HOURS = 6.0                    # a session is read this long after its 16:00 New York close
MIN_EOD_ROWS = 4000                # an eod answer with fewer kept rows is a partial day: refused
DEFAULT_SHARE = 0.10
MAX_SHARE = 0.30
ATTEMPTS = 3
UTC = _dt.timezone.utc

TABLE_BODIES = "research_bulk_bodies"
TABLE_BARS = "research_bulk_bars"
TABLE_EVENTS = "research_bulk_events"
TABLE_MANIFEST = "research_bulk_manifest"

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
    _f("body", _S, "NULLABLE", "the answer as downloaded (UTF-8)"),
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
    _f("manifest_sha256", _S, "REQUIRED", "SHA-256 of this row's other fields, canonical JSON"),
    _f("made_at", _T, "REQUIRED", "when the row was written (UTC)"),
    _f("script_version", _S, "REQUIRED", "version of this script"),
    _f("code_commit", _S, "NULLABLE", "the commit the run checked out"),
    _f("run_id", _S, "NULLABLE", "the workflow run"),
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
}

_SAFE = re.compile(r"^[A-Za-z0-9_-]+$")


class Stop(RuntimeError):
    """A run that must not go on."""


# --------------------------------------------------------------------- small things
def _out(msg: str) -> None:
    sys.stderr.write(f"[research_daily_bulk v{__version__}] {msg}\n")


def _env(name: str, default: str = "") -> str:
    return (os.environ.get(name) or default).strip()


def enabled() -> bool:
    return _env("TFB_RESEARCH_BULK", "on").lower() not in ("off", "0", "false", "no")


def share() -> float:
    try:
        v = float(_env("TFB_RESEARCH_BULK_SHARE") or DEFAULT_SHARE)
    except ValueError:
        v = DEFAULT_SHARE
    return min(max(v, 0.0), MAX_SHARE)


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


def _code(v: Any) -> Optional[str]:
    s = str(v or "").strip().upper()
    return s if s and len(s) <= 20 and not any(c.isspace() for c in s) else None


def canon(row: Dict[str, Any]) -> str:
    return json.dumps(row, sort_keys=True, separators=(",", ":"), default=str)


# --------------------------------------------------------------------- sessions
def sessions_due(now: _dt.datetime, first: str, done: Set[str], lag_hours: float = LAG_HOURS) -> List[str]:
    """NYSE sessions from `first` whose close plus the lag has passed and that have no manifest, oldest first."""
    out, d = [], _dt.date.fromisoformat(first)
    last = now.astimezone(cs.NY).date()
    while d <= last:
        day = d.isoformat()
        if cs.NYSE_TABLE_FROM <= day <= cs.NYSE_TABLE_TO and cs.is_nyse_session(day) and day not in done \
                and cs.ny_moment(day, 16, 0) + _dt.timedelta(hours=lag_hours) <= now:
            out.append(day)
        d += _dt.timedelta(days=1)
    if last.isoformat() > cs.NYSE_TABLE_TO:
        raise Stop(f"the NYSE calendar ends on {cs.NYSE_TABLE_TO}: extend it before reading later sessions")
    return out


# --------------------------------------------------------------------- the provider
class LiveSource:
    """The provider. An answer is {status, body (bytes), http, tries}; the key never comes back."""

    def __init__(self, token: str, opener: Callable[..., Any] = ams._default_opener,
                 sleep: Callable[[float], None] = time.sleep, attempts: int = ATTEMPTS) -> None:
        self.token, self.opener, self.sleep, self.attempts = token, opener, sleep, max(1, attempts)

    def url(self, kind: str, day: str) -> str:
        q = {"api_token": self.token, "fmt": "json", "date": day}
        if kind != "eod":
            q["type"] = kind
        return f"{asd.EODHD_API}/eod-bulk-last-day/US?{urllib.parse.urlencode(q)}"

    def bulk(self, kind: str, day: str) -> Dict[str, Any]:
        status, body, http, tries = "failed", b"", None, 0
        for attempt in range(self.attempts):
            tries += 1
            req = urllib.request.Request(self.url(kind, day),
                                         headers={"User-Agent": asd.EODHD_UA, "Accept": "application/json"})
            try:
                with self.opener(req, 300) as resp:
                    body = resp.read()
                http, status = 200, "ok"
                break
            except Exception as exc:  # noqa: BLE001 - the error text can carry the request; only its code is kept
                http = getattr(exc, "code", None)
            if attempt + 1 < self.attempts:
                self.sleep(20.0 * (attempt + 1) if http == 429 else 2.0 * (attempt + 1))
        return {"status": status, "body": body, "http": http, "tries": tries}


# --------------------------------------------------------------------- reading an answer
def _rows_of(body: bytes) -> List[Any]:
    try:
        payload = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        raise Stop("unreadable") from None
    if not isinstance(payload, list):
        raise Stop("unreadable")
    return payload


def _dated(payload: List[Any], day: str) -> int:
    """Rows dated other than `day` (a row without a date counts)."""
    return sum(1 for it in payload if not (isinstance(it, dict) and str(it.get("date") or "")[:10] == day))


def parse_eod(body: bytes, day: str, fetch_id: str, min_rows: int = MIN_EOD_ROWS) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
    """(bars, counts). Stop(reason) refuses the whole answer: unreadable, date_mismatch or thin."""
    payload = _rows_of(body)
    counts = {"rows_in": len(payload), "other_dates": _dated(payload, day), "rows_dropped": 0, "conflicts": 0}
    if counts["other_dates"]:
        raise Stop("date_mismatch")
    seen: Dict[str, Optional[Dict[str, Any]]] = {}
    for it in payload:
        code, close = _code(it.get("code")), _pos(it.get("close"))
        if code is None or close is None:
            counts["rows_dropped"] += 1
            continue
        vol = _num(it.get("volume"))
        row = {"symbol": code + ".US", "session": day, "open": _pos(it.get("open")), "high": _pos(it.get("high")),
               "low": _pos(it.get("low")), "close": close, "adj_close": _pos(it.get("adjusted_close")),
               "volume": vol if vol is not None and vol >= 0 else None, "fetch_id": fetch_id}
        if code in seen:
            if seen[code] is not None and canon(seen[code]) != canon(row):
                counts["conflicts"] += 1
                seen[code] = None                    # both dropped: two prices for one code is no price
            continue
        seen[code] = row
    bars = [r for r in seen.values() if r is not None]
    counts["rows_kept"] = len(bars)
    if len(bars) < min_rows:
        raise Stop("thin")
    return sorted(bars, key=lambda r: r["symbol"]), counts


def _ratio(v: Any) -> Optional[Tuple[float, float]]:
    parts = str(v or "").split("/")
    if len(parts) != 2:
        return None
    a, b = _pos(parts[0]), _pos(parts[1])
    return (a, b) if a is not None and b is not None else None


def parse_events(body: bytes, day: str, fetch_id: str, kind: str) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
    """(events, counts) of a splits or dividends answer; an empty list is a day without events."""
    payload = _rows_of(body)
    counts = {"rows_in": len(payload), "other_dates": _dated(payload, day), "rows_dropped": 0, "conflicts": 0}
    if counts["other_dates"]:
        raise Stop("date_mismatch")
    out: List[Dict[str, Any]] = []
    for it in payload:
        code = _code(it.get("code"))
        row: Dict[str, Any] = {"symbol": (code or "") + ".US", "session": day, "split_new": None, "split_old": None,
                               "value": None, "unadjusted_value": None, "currency": None, "raw": canon(it),
                               "fetch_id": fetch_id}
        if kind == "splits":
            ratio = _ratio(it.get("split"))
            if code is None or ratio is None:
                counts["rows_dropped"] += 1
                continue
            row.update(kind="split", split_new=ratio[0], split_old=ratio[1])
        else:
            value = _pos(it.get("dividend") if it.get("dividend") is not None else it.get("value"))
            if code is None or value is None:
                counts["rows_dropped"] += 1
                continue
            cur = str(it.get("currency") or "").strip().upper()
            row.update(kind="dividend", value=value, unadjusted_value=_pos(it.get("unadjustedValue")),
                       currency=cur or None)
        out.append(row)
    counts["rows_kept"] = len(out)
    return sorted(out, key=lambda r: (r["symbol"], r["raw"])), counts


# --------------------------------------------------------------------- the archive
class LiveStore:
    """The four tables in BigQuery: create, append, and read back."""

    def __init__(self, session: Any, project: str, dataset: str, location: str, run_id: str) -> None:
        for n in (project, dataset):
            if not _SAFE.match(n or ""):
                raise ValueError("a project or dataset name is not plain")
        self.session, self.project, self.dataset, self.location, self.run_id = session, project, dataset, location, run_id

    def _t(self, table: str) -> str:
        return f"`{self.project}.{self.dataset}.{table}`"

    def exists(self) -> bool:
        return asd.table_exists(self.session, self.project, self.dataset, TABLE_MANIFEST)

    def ensure(self) -> None:
        for table, spec in TABLES.items():
            asd.ensure_table(self.session, self.project, self.dataset, table, spec=spec)

    def append(self, table: str, rows: List[Dict[str, Any]]) -> int:
        if not rows:
            return 0
        return asd.load(self.session, self.project, self.dataset, self.location, table, None, rows, self.run_id,
                        schema=TABLES[table][0], disposition="WRITE_APPEND")

    def _q(self, sql: str) -> List[Dict[str, Any]]:
        return asd.run_query(self.session, self.project, self.location, sql)

    def manifests(self, first: str) -> Dict[str, int]:
        """session -> manifest rows (a session with two is an error the caller stops on)."""
        rows = self._q(f"SELECT CAST(session AS STRING) s, COUNT(*) n FROM {self._t(TABLE_MANIFEST)} "
                       f"WHERE session >= DATE '{first}' GROUP BY 1")
        return {str(r["s"]): int(r["n"]) for r in rows}

    def readback(self, day: str, ids: Dict[str, str]) -> Dict[str, Any]:
        """What BigQuery holds for these fetch ids: row counts and each body's SHA-256."""
        for v in ids.values():
            if not _SAFE.match(v):
                raise ValueError("a fetch id is not plain")
        id_list = ", ".join(f"'{v}'" for v in ids.values())
        bars = self._q(f"SELECT COUNT(*) n, COUNT(DISTINCT symbol) d FROM {self._t(TABLE_BARS)} "
                       f"WHERE session = DATE '{day}' AND fetch_id = '{ids['eod']}'")[0]
        ev = self._q(f"SELECT kind, COUNT(*) n FROM {self._t(TABLE_EVENTS)} WHERE session = DATE '{day}' "
                     f"AND fetch_id IN ({id_list}) GROUP BY 1")
        bodies = self._q(f"SELECT fetch_id, answer_sha256 s, COUNT(*) n FROM {self._t(TABLE_BODIES)} "
                         f"WHERE session = DATE '{day}' AND fetch_id IN ({id_list}) GROUP BY 1, 2")
        return {"bars": int(bars["n"]), "bar_symbols": int(bars["d"]),
                "events": {str(r["kind"]): int(r["n"]) for r in ev},
                "bodies": {str(r["fetch_id"]): (str(r["s"]), int(r["n"])) for r in bodies}}


# --------------------------------------------------------------------- one session
def collect(source: Any, day: str, now_fn: Callable[[], _dt.datetime], run_id: str, commit: str,
            min_rows: int = MIN_EOD_ROWS) -> Dict[str, Any]:
    """Read the three answers of one session. Returns bodies (always), and rows when every answer is accepted."""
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
            except Stop as why:
                status = str(why)
        if status != "accepted":
            refused[kind] = status
        rows[kind] = kept
        try:
            text = body.decode("utf-8") if body else None
        except UnicodeDecodeError:
            text = None
        bodies.append({"fetch_id": fetch_id, "session": day, "kind": kind, "status": status, "http": ans.get("http"),
                       "tries": int(ans.get("tries") or 0), "answer_bytes": len(body),
                       "answer_sha256": sha(body) if body else None, "body": text,
                       "rows_in": counts.get("rows_in"), "rows_kept": counts.get("rows_kept"),
                       "rows_dropped": counts.get("rows_dropped"), "conflicts": counts.get("conflicts"),
                       "other_dates": counts.get("other_dates"), "fetched_at": stamp(now_fn()),
                       "script_version": __version__, "code_commit": commit or None, "run_id": run_id or None})
    return {"bodies": bodies, "rows": rows, "refused": refused, "tries": tries}


def manifest_row(day: str, bodies: List[Dict[str, Any]], back: Dict[str, Any], made_at: str,
                 run_id: str, commit: str) -> Dict[str, Any]:
    by = {b["kind"]: b for b in bodies}
    core = {"session": day,
            "eod_fetch_id": by["eod"]["fetch_id"], "splits_fetch_id": by["splits"]["fetch_id"],
            "dividends_fetch_id": by["dividends"]["fetch_id"],
            "eod_sha256": by["eod"]["answer_sha256"], "splits_sha256": by["splits"]["answer_sha256"],
            "dividends_sha256": by["dividends"]["answer_sha256"],
            "bars": back["bars"], "splits": back["events"].get("split", 0),
            "dividends": back["events"].get("dividend", 0)}
    return dict(core, manifest_sha256=sha(canon(core).encode("utf-8")), made_at=made_at,
                script_version=__version__, code_commit=commit or None, run_id=run_id or None)


def verify(day: str, got: Dict[str, Any], back: Dict[str, Any]) -> None:
    """Stop unless BigQuery holds exactly what this run wrote for the session."""
    rows = got["rows"]
    if back["bars"] != len(rows["eod"]) or back["bar_symbols"] != len(rows["eod"]):
        raise Stop(f"{day}: bars read back {back['bars']} ({back['bar_symbols']} codes), written {len(rows['eod'])}")
    want = {"split": len(rows["splits"]), "dividend": len(rows["dividends"])}
    have = {k: back["events"].get(k, 0) for k in want}
    if have != want or set(back["events"]) - set(want):
        raise Stop(f"{day}: events read back {back['events']}, written {want}")
    for b in got["bodies"]:
        if back["bodies"].get(b["fetch_id"]) != (b["answer_sha256"], 1):
            raise Stop(f"{day}: the {b['kind']} answer does not read back once with its SHA-256")


# --------------------------------------------------------------------- one run
def run(store: Any, source: Any, *, write: bool, now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(UTC),
        budget: Optional[Callable[[int, float, str], Tuple[bool, str]]] = None, first: str = FIRST_SESSION,
        max_sessions: int = MAX_SESSIONS_PER_RUN, min_rows: int = MIN_EOD_ROWS, run_id: str = "",
        commit: str = "") -> int:
    now = now_fn()
    if write:
        store.ensure()
    have = store.manifests(first) if (write or store.exists()) else {}
    doubled = sorted(d for d, n in have.items() if n > 1)
    if doubled:
        raise Stop(f"{len(doubled)} session(s) carry more than one manifest (first {doubled[0]}): reconcile")
    due = sessions_due(now, first, set(have))
    if not due:
        _out(f"nothing due: {len(have)} session(s) complete since {first}")
        return 0
    todo = due[:max_sessions] if write else due[-1:]          # a look reads the latest session only
    if budget is not None:
        while todo:
            ok, why = budget(len(todo) * len(KINDS) * UNITS_PER_REQUEST + RETRY_RESERVE, share(),
                             now.strftime("%Y-%m-%d"))
            if ok:
                _out(f"provider budget: {why}")
                break
            todo = todo[:-1]
            if not todo:
                _out(f"provider budget: nothing read today ({why})")
                return 0
    _out(f"{len(due)} session(s) due from {due[0]}; reading {len(todo)}: {todo[0]} to {todo[-1]}")
    done = refused = 0
    for day in todo:
        got = collect(source, day, now_fn, run_id, commit, min_rows)
        sizes = ", ".join(f"{b['kind']} {b['status']} {b['rows_kept'] if b['rows_kept'] is not None else '-'}"
                          f"/{b['rows_in'] if b['rows_in'] is not None else '-'} rows ({b['answer_bytes']} bytes, "
                          f"{b['other_dates'] or 0} other-dated, {b['conflicts'] or 0} conflicting)"
                          for b in got["bodies"])
        _out(f"{day}: {sizes}")
        if not write:
            continue
        store.append(TABLE_BODIES, got["bodies"])               # every answer is kept, refused ones too
        if got["refused"]:
            refused += 1
            _out(f"{day}: refused ({', '.join(f'{k} {v}' for k, v in sorted(got['refused'].items()))}); "
                 "no rows and no manifest written; the session stays due")
            continue
        store.append(TABLE_BARS, got["rows"]["eod"])
        store.append(TABLE_EVENTS, got["rows"]["splits"] + got["rows"]["dividends"])
        ids = {b["kind"]: b["fetch_id"] for b in got["bodies"]}
        back = store.readback(day, ids)
        verify(day, got, back)
        if store.manifests(day).get(day):                     # another run completed it meanwhile
            raise Stop(f"{day}: a manifest appeared while this run was writing: reconcile")
        store.append(TABLE_MANIFEST, [manifest_row(day, got["bodies"], back, stamp(now_fn()), run_id, commit)])
        done += 1
        _out(f"{day}: complete - {back['bars']} bars, {back['events'].get('split', 0)} splits, "
             f"{back['events'].get('dividend', 0)} dividends read back; manifest written")
    if not write:
        _out("without --write nothing was created or loaded")
        return 0
    _out(f"{done} session(s) completed, {refused} refused, {len(due) - done} still due")
    return 1 if refused and not done else 0


def where(exc: BaseException) -> str:
    tb = traceback.extract_tb(exc.__traceback__)
    mine = [f for f in tb if Path(f.filename).name in ("research_daily_bulk.py", "archive_symbol_deep.py")]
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
        _out("TFB_RESEARCH_BULK is off: nothing was read")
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
        budget = lambda planned, part, today: asd.budget_check(  # noqa: E731
            token, planned, part, ams._default_opener, today=today)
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
