#!/usr/bin/env python3
"""scripts/research_history.py - the long price record that rules are tested on.

WHY
Owner, 16 Dec 2026 08:51 Riyadh: no new purchase with real money until the
system has shown that it can choose, and research is to be widened. Every test
the project holds rests on five weeks to twelve months of prices, in one
falling market, for names that are still followed. A rule cannot be told from
luck on that. This script collects the record a rule can be tested on: many
years, and every share - the ones that were later delisted included.

WHAT IT COLLECTS (config/research_history_v1.json holds the lists)
  funds    about sixty liquid US-listed funds (the broad market, the eleven
           sectors, regions and countries, bonds and bills, real assets,
           styles), daily bars from their first day
  stocks   every common stock on NYSE, NASDAQ and AMEX the provider lists,
           listed or delisted, daily bars from 2000-01-01 (tier 1)
The names list also keeps the same type on every other US venue as tier 2.
The provider labels a name by its last venue, so a company that was moved
from a main exchange to an over-the-counter venue - the usual path of a
failure - sits in tier 2. Tier 2 is listed now and read only when the config's
read_tiers says so; nothing is lost by listing it.
One request a symbol (the provider's end-of-day history): date, open, high,
low, close, adjusted close and volume (as the provider reports it - see v1.0.1).

DATA ONLY. Nothing here ranks a name, measures a return or tests a rule, and
nothing live reads these tables: no page, gate, plan, order or count depends
on them.

WHAT IT WRITES (only with --write; every load is an append)
  research_symbols     the names list as captured: one row a name of the
                       chosen type (code, exchange, type, tier, listed or
                       delisted)
  research_stock_bars  one row a stock a session
  research_fund_bars   one row a fund a session
  research_fetches     one row a request, written after its bars: status,
                       rows kept, rows dropped, first and last date, and the
                       SHA-256 of the answer as downloaded
No code path truncates, replaces or deletes these tables.

HOW A READER USES IT
A symbol's bars are the rows whose fetch_id is that symbol's latest fetch
with status 'ok' in research_fetches. Bars whose fetch has no row there (a
run that stopped between the two loads) do not count; the symbol is simply
read again.

RESUMES. A run reads the names that have no 'ok' or 'no_data' fetch yet,
funds first, and stops when the names are done, when its minutes are used,
when the provider's daily budget would be passed, or when requests keep
failing. The next run carries on from there. Once every name is done a run
reads nothing.

THE BUDGET COUNTS REQUESTS, NOT NAMES. A name can take up to three requests.
The number the provider's day allows is the number of requests a run may
make; it stops when they are used.

'no_data' MEANS AN EMPTY ANSWER (or the provider's 404). An answer that holds
rows of which none can be kept is 'unreadable': the name is read again, and
it counts towards the failure stop.

THE TABLES' COLUMNS ARE FIXED. The loader refuses a table whose columns differ
from the schema here, so a column is never renamed, removed or inserted once
a table exists; a new fact needs a new table.

THE LOG prints counts, exchange labels and times only - never a symbol.

SWITCH: repository Variable TFB_RESEARCH_HISTORY=off reads and writes nothing
(default on). Without --write it reads a handful of names and loads nothing.

ENV: EODHD_API_KEY, GOOGLE_SHEETS_CREDENTIALS (the archive's service account),
TFB_BQ_PROJECT, TFB_BQ_DATASET, TFB_BQ_LOCATION, TFB_RESEARCH_HISTORY,
TFB_RESEARCH_EODHD_SHARE, TFB_RESEARCH_MAX_MINUTES, GITHUB_RUN_ID, GITHUB_SHA.

v1.0.0 (2026-12-16)  new.
v1.0.2 (2026-12-18)  two distinct unreadable fetches with stable bytes move a name to a bounded,
                     oldest-first retry queue. A repeated error is never proof of absent history.
                     (Run 50177819593, 17 Dec 22:55 UTC: the last 58 names were all unreadable and every
                     run read 50 of them and stopped with exit 1. ChatGPT's review of the first fix, which
                     settled such names for good: two identical temporary provider errors would then have
                     hidden a recovered answer, and one receipt copied twice counted as two.) A run reads
                     every other outstanding name first, then at most RETRY_NAMES_PER_RUN repeated ones,
                     the longest-unattempted first; they stay outstanding until an answer can be kept.
v1.0.1 (2026-12-17)  the volume column's description said "shares, as traded". It is the volume as the
                     provider reports it: documented as adjusted for later splits, but one documented
                     reverse split was found where it was not. The description is now ChatGPT's wording:
                     "Provider-reported volume; split-adjustment basis verified separately." Only the
                     description changes: the columns, what is collected and how it is stored are as
                     before. The loader compares names, types and modes, never descriptions.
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

import archive_market_series as ams  # same folder: the BigQuery session
import archive_symbol_deep as asd    # same folder: table, load and provider helpers

__version__ = "1.0.2"

CONFIG_PATH = Path(__file__).resolve().parents[1] / "config" / "research_history_v1.json"
TABLE_SYMBOLS = "research_symbols"
TABLE_FETCHES = "research_fetches"
TABLE_STOCK_BARS = "research_stock_bars"
TABLE_FUND_BARS = "research_fund_bars"
BARS_TABLE = {"fund": TABLE_FUND_BARS, "stock": TABLE_STOCK_BARS}
PAGE = 5000                       # rows a query page returns
MAX_SHARE = 0.8                   # the most of the provider's day research may ever be allowed
DONE = ("ok", "no_data")          # a fetch with one of these is not read again
REPEAT_UNREADABLE = 2             # v1.0.2: distinct unreadable fetches, all the same bytes, that queue a name
RETRY_NAMES_PER_RUN = 10          # v1.0.2: repeated names a run reads, after the others; scheduling only
UTC = _dt.timezone.utc

_S, _I, _B, _F = "STRING", "INTEGER", "BOOLEAN", "FLOAT"


def _f(name: str, typ: str, mode: str, desc: str) -> Dict[str, str]:
    return {"name": name, "type": typ, "mode": mode, "description": desc}


SCHEMA_SYMBOLS = [
    _f("list_id", _S, "REQUIRED", "identity of the names list this row belongs to"),
    _f("captured_at", "TIMESTAMP", "REQUIRED", "when the list was read (UTC)"),
    _f("track", _S, "REQUIRED", "stock or fund"),
    _f("tier", _I, "REQUIRED", "1 = on the config's exchanges (and every fund); 2 = the same type on another venue"),
    _f("symbol", _S, "REQUIRED", "the provider's code with .US"),
    _f("code", _S, "REQUIRED", "the provider's code"),
    _f("name", _S, "NULLABLE", "the name on the list"),
    _f("exchange", _S, "NULLABLE", "the exchange label on the list"),
    _f("sec_type", _S, "NULLABLE", "the type on the list"),
    _f("currency", _S, "NULLABLE", "the currency on the list"),
    _f("country", _S, "NULLABLE", "the country on the list"),
    _f("isin", _S, "NULLABLE", "the ISIN on the list"),
    _f("delisted", _B, "REQUIRED", "the name comes from the delisted list only"),
    _f("in_both", _B, "REQUIRED", "the code is on the listed and the delisted list"),
    _f("run_id", _S, "NULLABLE", "the workflow run"),
    _f("script_version", _S, "REQUIRED", "version of this script"),
]
SCHEMA_FETCHES = [
    _f("fetch_id", _S, "REQUIRED", "identity of the request; the bars it kept carry it"),
    _f("track", _S, "REQUIRED", "stock or fund"),
    _f("symbol", _S, "REQUIRED", "the provider's code with .US"),
    _f("delisted", _B, "NULLABLE", "the name comes from the delisted list only"),
    _f("status", _S, "REQUIRED", "ok, no_data, failed or unreadable"),
    _f("http", _I, "NULLABLE", "the last HTTP status"),
    _f("tries", _I, "NULLABLE", "requests made"),
    _f("bars", _I, "REQUIRED", "bars kept"),
    _f("bad_rows", _I, "REQUIRED", "rows of the answer that were dropped"),
    _f("first_date", "DATE", "NULLABLE", "the first bar kept"),
    _f("last_date", "DATE", "NULLABLE", "the last bar kept"),
    _f("from_date", "DATE", "REQUIRED", "the first date asked for"),
    _f("answer_bytes", _I, "NULLABLE", "size of the answer as downloaded"),
    _f("answer_sha256", _S, "NULLABLE", "SHA-256 of the answer as downloaded"),
    _f("fetched_at", "TIMESTAMP", "REQUIRED", "when the answer arrived (UTC)"),
    _f("list_id", _S, "NULLABLE", "the names list the symbol was taken from"),
    _f("config_sha256", _S, "REQUIRED", "SHA-256 of the config file"),
    _f("script_version", _S, "REQUIRED", "version of this script"),
    _f("code_commit", _S, "NULLABLE", "the commit the run checked out"),
    _f("run_id", _S, "NULLABLE", "the workflow run"),
]
SCHEMA_BARS = [
    _f("symbol", _S, "REQUIRED", "the provider's code with .US"),
    _f("date", "DATE", "REQUIRED", "the session"),
    _f("open", _F, "NULLABLE", "as traded"),
    _f("high", _F, "NULLABLE", "as traded"),
    _f("low", _F, "NULLABLE", "as traded"),
    _f("close", _F, "REQUIRED", "as traded"),
    _f("adj_close", _F, "NULLABLE", "the provider's close adjusted for splits and dividends"),
    _f("volume", _F, "NULLABLE", "Provider-reported volume; split-adjustment basis verified separately."),
    _f("fetch_id", _S, "REQUIRED", "the request this bar came from (research_fetches)"),
]
TABLES = {
    TABLE_SYMBOLS: (SCHEMA_SYMBOLS, None, ["track", "symbol"],
                    "Research history: the names list as captured (research_history.py); append-only"),
    TABLE_FETCHES: (SCHEMA_FETCHES, None, ["track", "symbol"],
                    "Research history: one row a request, written after its bars; append-only"),
    TABLE_STOCK_BARS: (SCHEMA_BARS, None, ["symbol", "date"],
                       "Research history: daily bars of US common stocks, listed and delisted. A symbol's bars are "
                       "the rows of its latest 'ok' fetch in research_fetches; append-only"),
    TABLE_FUND_BARS: (SCHEMA_BARS, None, ["symbol", "date"],
                      "Research history: daily bars of US-listed funds. A symbol's bars are the rows of its latest "
                      "'ok' fetch in research_fetches; append-only"),
}


# --------------------------------------------------------------------- small things
def _out(msg: str) -> None:
    sys.stderr.write(f"[research_history v{__version__}] {msg}\n")


def _env(name: str, default: str = "") -> str:
    return (os.getenv(name) or default).strip()


def enabled() -> bool:
    return _env("TFB_RESEARCH_HISTORY", "on").lower() not in ("off", "0", "false", "no")


def _utcnow() -> _dt.datetime:
    return _dt.datetime.now(UTC)


def stamp(t: _dt.datetime) -> str:
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def num(v: Any) -> Optional[float]:
    """A finite number, else None. Zero and negatives are numbers; a bool is not."""
    if isinstance(v, bool):
        return None
    return ams._num(v)


def text_of(v: Any, limit: int = 200) -> Optional[str]:
    s = str(v).strip() if v is not None and not isinstance(v, (dict, list, bool)) else ""
    return s[:limit] if s else None


_DAY = re.compile(r"\d{4}-\d{2}-\d{2}")


def day_of(v: Any) -> Optional[str]:
    s = v if isinstance(v, str) else ""
    if not _DAY.fullmatch(s):
        return None
    try:
        _dt.date.fromisoformat(s)
    except ValueError:
        return None
    return s


def load_config(path: Path = CONFIG_PATH) -> Tuple[Dict[str, Any], str]:
    raw = Path(path).read_bytes()
    return json.loads(raw.decode("utf-8")), sha(raw)


_CODE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._\-]{0,19}")
_LABEL = re.compile(r"[A-Za-z0-9][A-Za-z0-9 ._\-]{0,23}")
_IDENT = re.compile(r"[A-Za-z0-9_\-]+")
_LIST_ID = re.compile(r"rl-\d{8}T\d{6}Z-[0-9a-f]{8}")


def fund_codes(cfg: Dict[str, Any]) -> List[str]:
    """The config's funds in file order; a code listed twice or not a plain code is refused."""
    out: List[str] = []
    for group in ((cfg.get("funds") or {}).get("symbols") or {}).values():
        for code in group:
            if not isinstance(code, str) or not _CODE.fullmatch(code) or code != code.upper():
                raise ValueError("the fund list holds something that is not a plain code")
            if code in out:
                raise ValueError("the fund list holds a code twice")
            out.append(code)
    return out


# --------------------------------------------------------------------- the names list
def _entries(payload: Any) -> Tuple[List[Dict[str, Any]], int]:
    """(entries, unreadable): the dict items of a list answer that carry a plain code."""
    if not isinstance(payload, list):
        raise ValueError("the names list is not a list")
    good, bad = [], 0
    for item in payload:
        code = item.get("Code") if isinstance(item, dict) else None
        if isinstance(code, str) and _CODE.fullmatch(code.strip()):
            good.append(item)
        else:
            bad += 1
    return good, bad


def _label(v: Any) -> str:
    s = text_of(v) or ""
    return s if _LABEL.fullmatch(s) else ("none" if not s else "other")


def select_names(listed: Any, delisted: Any, cfg: Dict[str, Any]) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """The rows of research_symbols (without their ids) and the counts for the log.

    stock: the config's types, from either list - tier 1 on the config's exchanges, tier 2 on any other venue.
    A code on both lists is one row, read as the listed name (the provider serves that one under the code).
    fund: the config's codes, with the listed list's facts when it holds them.
    counts["refused"] says why when tier 1 is implausibly short or long (the caller then writes nothing)."""
    st = cfg.get("stocks") or {}
    types = {str(t).strip().upper() for t in st.get("types") or []}
    exchanges = {str(e).strip().upper() for e in st.get("exchanges") or []}
    live, bad_a = _entries(listed)
    gone, bad_b = _entries(delisted)
    counts: Dict[str, Any] = {"listed_entries": len(live), "delisted_entries": len(gone), "unreadable": bad_a + bad_b,
                              "in_both": 0, "by_exchange": {}, "elsewhere": {}, "types": {}, "refused": None}
    for e in live + gone:
        counts["types"][_label(e.get("Type"))] = counts["types"].get(_label(e.get("Type")), 0) + 1

    def row(e: Dict[str, Any], track: str, is_delisted: bool) -> Dict[str, Any]:
        code = e["Code"].strip()
        tier = 1 if track == "fund" or str(e.get("Exchange") or "").strip().upper() in exchanges else 2
        return {"track": track, "tier": tier, "symbol": code + ".US", "code": code, "name": text_of(e.get("Name")),
                "exchange": text_of(e.get("Exchange"), 40), "sec_type": text_of(e.get("Type"), 40),
                "currency": text_of(e.get("Currency"), 12), "country": text_of(e.get("Country"), 40),
                "isin": text_of(e.get("Isin"), 20), "delisted": is_delisted, "in_both": False}

    stocks: Dict[str, Dict[str, Any]] = {}
    for e in live:
        if str(e.get("Type") or "").strip().upper() in types:
            stocks.setdefault(e["Code"].strip(), row(e, "stock", False))
    for e in gone:
        if str(e.get("Type") or "").strip().upper() not in types:
            continue
        code = e["Code"].strip()
        if code not in stocks:
            stocks[code] = row(e, "stock", True)
        elif not stocks[code]["delisted"] and not stocks[code]["in_both"]:
            stocks[code]["in_both"] = True
            counts["in_both"] += 1
    for r in stocks.values():
        lab = _label(r["exchange"]) + (" (delisted)" if r["delisted"] else "")
        key = "by_exchange" if r["tier"] == 1 else "elsewhere"
        counts[key][lab] = counts[key].get(lab, 0) + 1
    tier1 = [r for r in stocks.values() if r["tier"] == 1]
    n_listed = sum(1 for r in tier1 if not r["delisted"])
    n_delisted = len(tier1) - n_listed
    counts.update(stock_listed=n_listed, stock_delisted=n_delisted, tier2=len(stocks) - len(tier1))
    if n_listed < int(st.get("min_listed") or 0):
        counts["refused"] = (f"the listed names answer is too short: {n_listed} chosen, "
                             f"at least {int(st.get('min_listed') or 0)} expected")
    elif n_delisted < int(st.get("min_delisted") or 0):
        counts["refused"] = (f"the delisted names answer is too short: {n_delisted} chosen, "
                             f"at least {int(st.get('min_delisted') or 0)} expected")
    elif len(tier1) > int(st.get("max_names") or 10 ** 9):
        counts["refused"] = f"the names list is too long: {len(tier1)} chosen"

    by_code = {e["Code"].strip(): e for e in reversed(live)}
    funds, missing = [], 0
    for code in fund_codes(cfg):
        if code in by_code:
            funds.append(row(by_code[code], "fund", False))
        else:
            missing += 1
            funds.append(row({"Code": code}, "fund", False))
    counts.update(funds=len(funds), funds_not_listed=missing)
    ordered = funds + sorted(stocks.values(), key=lambda r: (r["tier"], r["delisted"], r["symbol"]))
    return ordered, counts


def read_tiers(cfg: Dict[str, Any]) -> List[int]:
    """The tiers a run reads: the config's read_tiers, only ever 1 and 2, tier 1 when it says nothing."""
    tiers = sorted({int(t) for t in (cfg.get("stocks") or {}).get("read_tiers") or [1]})
    if not tiers or any(t not in (1, 2) for t in tiers):
        raise ValueError("read_tiers holds something that is not tier 1 or 2")
    return tiers


# --------------------------------------------------------------------- the provider
class LiveSource:
    """The provider. Every answer comes back as {status, text, http, tries}; the key never does."""

    def __init__(self, token: str, cfg: Dict[str, Any],
                 opener: Callable[..., Any] = ams._default_opener,
                 sleep: Callable[[float], None] = time.sleep) -> None:
        self.token, self.opener, self.sleep = token, opener, sleep
        self.attempts = max(1, int((cfg.get("capture") or {}).get("attempts") or 3))

    def _read(self, url: str, timeout: float) -> Dict[str, Any]:
        status, text, http, tries = "failed", "", None, 0
        for attempt in range(self.attempts):
            tries += 1
            req = urllib.request.Request(url, headers={"User-Agent": asd.EODHD_UA, "Accept": "application/json"})
            try:
                with self.opener(req, timeout) as resp:
                    body = resp.read().decode("utf-8", "replace")
                http = 200
                try:
                    json.loads(body)
                except ValueError:
                    body = ""
                if body:
                    status, text = "ok", body
                    break
            except Exception as exc:  # noqa: BLE001 - the error text can carry the request; only its code is kept
                http = getattr(exc, "code", None)
                if http == 404:
                    status = "no_data"
                    break
            if attempt + 1 < self.attempts:
                self.sleep(20.0 * (attempt + 1) if http == 429 else 1.5 * (attempt + 1))
        return {"status": status, "text": text, "http": http, "tries": tries}

    def listing(self, delisted: bool) -> Dict[str, Any]:
        q = {"api_token": self.token, "fmt": "json"}
        if delisted:
            q["delisted"] = "1"
        return self._read(f"{asd.EODHD_API}/exchange-symbol-list/US?{urllib.parse.urlencode(q)}", 180)

    def bars(self, code: str, start: str) -> Dict[str, Any]:
        q = urllib.parse.urlencode({"from": start, "period": "d", "api_token": self.token, "fmt": "json"})
        return self._read(f"{asd.EODHD_API}/eod/{urllib.parse.quote(code + '.US', safe='')}?{q}", 60)


def parse_bars(text: str, start: str) -> Tuple[List[Dict[str, Any]], int]:
    """(bars by date, rows dropped). A bar needs a real date on or after `start` and a close above zero;
    a date given twice keeps its last row. ValueError when the answer is not a list."""
    payload = json.loads(text)
    if not isinstance(payload, list):
        raise ValueError("the bars answer is not a list")
    kept: Dict[str, Dict[str, Any]] = {}
    bad = 0

    def pos(v: Any) -> Optional[float]:
        f = num(v)
        return f if f is not None and f > 0 else None

    for item in payload:
        day = day_of(item.get("date")) if isinstance(item, dict) else None
        close = pos(item.get("close")) if day else None
        if day is None or close is None or day < start:
            bad += 1
            continue
        if day in kept:
            bad += 1
        vol = num(item.get("volume"))
        kept[day] = {"date": day, "open": pos(item.get("open")), "high": pos(item.get("high")),
                     "low": pos(item.get("low")), "close": close, "adj_close": pos(item.get("adjusted_close")),
                     "volume": vol if vol is not None and vol >= 0 else None}
    return [kept[d] for d in sorted(kept)], bad


# --------------------------------------------------------------------- BigQuery
def _ident(*names: str) -> None:
    for n in names:
        if not _IDENT.fullmatch(n or ""):
            raise ValueError("a project, dataset or table name is not plain")


def ensure_tables(session: Any, project: str, dataset: str) -> None:
    for table, spec in TABLES.items():
        asd.ensure_table(session, project, dataset, table, spec=spec)


def tables_exist(session: Any, project: str, dataset: str) -> bool:
    return all(asd.table_exists(session, project, dataset, t) for t in TABLES)


def _pages(session: Any, project: str, location: str, sql: str) -> List[Dict[str, Any]]:
    """Every row of an ordered query, PAGE rows a request."""
    out: List[Dict[str, Any]] = []
    while True:
        rows = asd.run_query(session, project, location, f"{sql} LIMIT {PAGE} OFFSET {len(out)}")
        out.extend(rows)
        if len(rows) < PAGE:
            return out


def _true(v: Any) -> bool:
    return v is True or str(v).strip().lower() == "true"


def _count(session: Any, project: str, location: str, sql: str) -> int:
    """The single number of a COUNT query. A query that comes back without its row did not finish: that is
    an error here, never a zero (a zero would read every name again)."""
    rows = asd.run_query(session, project, location, sql)
    if len(rows) != 1 or rows[0].get("n") is None:
        raise RuntimeError("the archive did not answer a count")
    return int(float(rows[0]["n"]))


def stored_list(session: Any, project: str, dataset: str, location: str,
                tiers: Sequence[int] = (1,)) -> Tuple[List[Dict[str, Any]], Optional[str]]:
    """The stocks of the latest stored names list in `tiers`, and its id; ([], None) when there is no list."""
    _ident(project, dataset)
    table = f"`{project}.{dataset}.{TABLE_SYMBOLS}`"
    if _count(session, project, location, f"SELECT COUNT(*) AS n FROM {table} WHERE track = 'stock'") == 0:
        return [], None
    head = asd.run_query(session, project, location,
                         f"SELECT list_id FROM {table} WHERE track = 'stock' "
                         "GROUP BY list_id ORDER BY MAX(captured_at) DESC, list_id DESC LIMIT 1")
    if len(head) != 1:
        raise RuntimeError("the archive did not answer for the stored names list")
    list_id = str(head[0]["list_id"])
    if not _LIST_ID.fullmatch(list_id):
        raise RuntimeError("the stored names list has an id this script did not write")
    where_ = (f"FROM {table} WHERE track = 'stock' AND list_id = '{list_id}' "
              f"AND tier IN ({', '.join(str(int(t)) for t in tiers)})")
    n = _count(session, project, location, f"SELECT COUNT(*) AS n {where_}")
    rows = _pages(session, project, location, f"SELECT symbol, code, delisted, tier {where_} ORDER BY tier, delisted, symbol")
    if len(rows) != n:
        raise RuntimeError(f"the stored names list read {len(rows)} rows where {n} were counted")
    return [{"track": "stock", "symbol": str(r["symbol"]), "code": str(r["code"]), "delisted": _true(r["delisted"]),
             "tier": int(float(r["tier"]))} for r in rows], list_id


def done_symbols(session: Any, project: str, dataset: str, location: str) -> Set[Tuple[str, str]]:
    """(track, symbol) of every name with a fetch that needs no repeat."""
    _ident(project, dataset)
    marks = ", ".join(f"'{s}'" for s in DONE)
    inner = (f"SELECT DISTINCT track, symbol FROM `{project}.{dataset}.{TABLE_FETCHES}` "
             f"WHERE status IN ({marks})")
    n = _count(session, project, location, f"SELECT COUNT(*) AS n FROM ({inner})")
    rows = _pages(session, project, location, inner + " ORDER BY track, symbol") if n else []
    if len(rows) != n:
        raise RuntimeError(f"the finished names read {len(rows)} rows where {n} were counted")
    return {(str(r["track"]), str(r["symbol"])) for r in rows}


def repeat_unreadable(session: Any, project: str, dataset: str, location: str) -> List[Tuple[str, str]]:
    """v1.0.2, scheduling only: (track, symbol) of every name with at least REPEAT_UNREADABLE distinct unreadable fetches
    (by fetch_id), all with one answer SHA-256 and none missing, ordered by its latest attempt of any kind (oldest
    first), then track and symbol. Such a name stays outstanding; it is only read after the others."""
    _ident(project, dataset)
    inner = (f"SELECT track, symbol, MAX(fetched_at) AS last_attempt FROM `{project}.{dataset}.{TABLE_FETCHES}` "
             "GROUP BY track, symbol "
             "HAVING COUNT(DISTINCT CASE WHEN status = 'unreadable' THEN fetch_id END) "
             f">= {int(REPEAT_UNREADABLE)} "
             "AND COUNT(DISTINCT CASE WHEN status = 'unreadable' THEN answer_sha256 END) = 1 "
             "AND COUNTIF(status = 'unreadable' AND (answer_sha256 IS NULL OR answer_sha256 = '')) = 0")
    n = _count(session, project, location, f"SELECT COUNT(*) AS n FROM ({inner})")
    rows = _pages(session, project, location, inner + " ORDER BY last_attempt, track, symbol") if n else []
    keys = [(str(r["track"]), str(r["symbol"])) for r in rows]
    if len(keys) != n or len(set(keys)) != n:
        raise RuntimeError("the repeated unreadable query did not return the counted set")
    return keys


def _append(session: Any, project: str, dataset: str, location: str, table: str,
            rows: List[Dict[str, Any]], run_id: str) -> int:
    return asd.load(session, project, dataset, location, table, None, rows, run_id,
                    schema=TABLES[table][0], disposition="WRITE_APPEND")


# --------------------------------------------------------------------- one run
def _fund_names(cfg: Dict[str, Any]) -> List[Dict[str, Any]]:
    return [{"track": "fund", "symbol": c + ".US", "code": c, "delisted": False} for c in fund_codes(cfg)]


def _share(cfg: Dict[str, Any]) -> float:
    try:
        v = float(_env("TFB_RESEARCH_EODHD_SHARE") or (cfg.get("capture") or {}).get("budget_share") or 0.0)
    except ValueError:
        v = 0.0
    return min(max(v, 0.0), MAX_SHARE)


def _minutes(cfg: Dict[str, Any]) -> float:
    try:
        v = float(_env("TFB_RESEARCH_MAX_MINUTES") or (cfg.get("capture") or {}).get("max_minutes") or 0.0)
    except ValueError:
        v = 0.0
    return v if v > 0 else 300.0


def run(session: Any, source: Any, *, cfg: Dict[str, Any], cfg_sha: str, project: str, dataset: str,
        location: str, write: bool = False, limit: int = 0, track: str = "all",
        now_fn: Callable[[], _dt.datetime] = _utcnow, clock: Callable[[], float] = time.monotonic,
        budget: Optional[Callable[[int, float, str], Tuple[bool, str]]] = None,
        run_id: str = "", commit: str = "") -> int:
    began = clock()
    cap = cfg.get("capture") or {}
    now = now_fn()
    if write:
        ensure_tables(session, project, dataset)
    stored = write or tables_exist(session, project, dataset)

    # 1. the names list: the stored one, else a new capture
    tiers = read_tiers(cfg)
    stocks, list_id = stored_list(session, project, dataset, location, tiers) if stored else ([], None)
    if list_id:
        _out(f"names list {list_id}: {len(stocks)} stocks of tier {' and '.join(map(str, tiers))} (stored)")
    else:
        a, b = source.listing(False), source.listing(True)
        if a["status"] != "ok" or b["status"] != "ok":
            _out(f"the names list did not answer (listed: {a['status']}, delisted: {b['status']}); nothing was read")
            return 1
        rows, counts = select_names(json.loads(a["text"]), json.loads(b["text"]), cfg)
        list_id = "rl-%s-%s" % (now.strftime("%Y%m%dT%H%M%SZ"), uuid.uuid4().hex[:8])
        _out(f"names list {list_id}: {counts['listed_entries']} listed and {counts['delisted_entries']} delisted "
             f"entries ({counts['unreadable']} unreadable); tier 1: {counts['stock_listed']} listed and "
             f"{counts['stock_delisted']} delisted stocks; tier 2: {counts['tier2']}; "
             f"{counts['in_both']} codes on both lists; "
             f"{counts['funds']} funds ({counts['funds_not_listed']} not on the list)")
        _out("tier 1 by exchange: " + json.dumps(counts["by_exchange"], sort_keys=True))
        other = dict(sorted(counts["elsewhere"].items(), key=lambda kv: -kv[1])[:12])
        _out("tier 2 by venue (listed, not read unless read_tiers says so): " + json.dumps(other, sort_keys=True))
        kinds = dict(sorted(counts["types"].items(), key=lambda kv: -kv[1])[:10])
        _out("types on the two lists: " + json.dumps(kinds, sort_keys=True))
        if counts["refused"]:
            _out(f"the names list is refused, nothing was written: {counts['refused']}")
            return 1
        if write:
            ids = {"list_id": list_id, "captured_at": stamp(now), "run_id": run_id or None,
                   "script_version": __version__}
            _append(session, project, dataset, location, TABLE_SYMBOLS, [dict(r, **ids) for r in rows], run_id)
        stocks = [r for r in rows if r["track"] == "stock" and r["tier"] in tiers]

    # 2. what is left
    names = (_fund_names(cfg) if track in ("all", "funds") else []) + (stocks if track in ("all", "stocks") else [])
    done = done_symbols(session, project, dataset, location) if stored else set()
    repeated = repeat_unreadable(session, project, dataset, location) if stored else []
    order = {key: i for i, key in enumerate(repeated)}
    fresh, retry = [], []
    for name in names:
        key = (name["track"], name["symbol"])
        if key not in done:
            (retry if key in order else fresh).append(name)
    retry.sort(key=lambda name: order[(name["track"], name["symbol"])])
    left_before = len(fresh) + len(retry)
    todo = fresh + retry[:RETRY_NAMES_PER_RUN]
    if retry:
        _out(f"{len(retry)} repeatedly unreadable and still outstanding, "
             f"up to {min(len(retry), RETRY_NAMES_PER_RUN)} scheduled oldest first after {len(fresh)} other names")
    if not todo:
        _out(f"nothing left to read: {len(names)} names done")
        return 0
    if not write:
        todo = todo[:limit or int(cap.get("look_limit") or 25)]
    elif limit:
        todo = todo[:limit]

    # 3. the provider's day
    allowed: Optional[int] = None                # requests this run may make; None = no provider budget to keep
    if budget is not None:
        today, share, why = now.strftime("%Y-%m-%d"), _share(cfg), ""
        for size in [len(todo)] + [int(s) for s in cap.get("budget_steps") or [] if 0 < int(s) < len(todo)]:
            ok, why = budget(size, share, today)
            if ok:
                allowed = size
                break
        else:
            _out(f"provider budget: nothing read today ({why})")
            return 0
        _out(f"provider budget: {why}")

    # 4. read, in chunks: bars first, then the rows that make them count
    chunk_rows = max(1, int(cap.get("chunk_rows") or 300000))
    max_minutes = _minutes(cfg)
    stop_after, stop_share = int(cap.get("stop_after_failed") or 50), float(cap.get("stop_failed_share") or 0.2)
    starts = {"fund": str((cfg.get("funds") or {}).get("from")), "stock": str((cfg.get("stocks") or {}).get("from"))}
    for start in starts.values():
        if day_of(start) is None:
            raise ValueError("a 'from' date of the config is not a date")
    buf: Dict[str, List[Dict[str, Any]]] = {"fund": [], "stock": []}
    log: List[Dict[str, Any]] = []
    tally = {"read": 0, "ok": 0, "no_data": 0, "failed": 0, "unreadable": 0, "bars": 0, "bad_rows": 0, "bytes": 0,
             "loaded": 0, "requests": 0}

    def flush() -> None:
        if write:
            for tr, rows_ in buf.items():
                if rows_:
                    tally["loaded"] += _append(session, project, dataset, location, BARS_TABLE[tr], rows_, run_id)
            if log:
                _append(session, project, dataset, location, TABLE_FETCHES, log, run_id)
        buf["fund"], buf["stock"] = [], []
        del log[:]

    stopped = ""
    for n in todo:
        if (clock() - began) / 60.0 >= max_minutes:
            stopped = "minutes"
            break
        if allowed is not None and tally["requests"] >= allowed:
            stopped = "budget"
            break
        bad_fetches = tally["failed"] + tally["unreadable"]
        if bad_fetches >= stop_after and bad_fetches > stop_share * tally["read"]:
            stopped = "failures"
            break
        start = starts[n["track"]]
        ans = source.bars(n["code"], start)
        status, bars, bad = ans["status"], [], 0
        if status == "ok":
            try:
                bars, bad = parse_bars(ans["text"], start)
                # an empty answer is "no data"; rows of which none can be kept are an answer that cannot be read
                status = "ok" if bars else ("unreadable" if bad else "no_data")
            except Exception:  # noqa: BLE001 - one answer that cannot be read fails its own name only
                status = "unreadable"
        if status not in ("ok", "no_data", "failed", "unreadable"):
            status = "failed"
        fetch_id = uuid.uuid4().hex[:12]
        raw = (ans.get("text") or "").encode("utf-8")
        log.append({"fetch_id": fetch_id, "track": n["track"], "symbol": n["symbol"], "delisted": bool(n["delisted"]),
                    "status": status, "http": ans.get("http"), "tries": ans.get("tries"), "bars": len(bars),
                    "bad_rows": bad, "first_date": bars[0]["date"] if bars else None,
                    "last_date": bars[-1]["date"] if bars else None, "from_date": start,
                    "answer_bytes": len(raw) if raw else None, "answer_sha256": sha(raw) if raw else None,
                    "fetched_at": stamp(now_fn()), "list_id": list_id if n["track"] == "stock" else None,
                    "config_sha256": cfg_sha, "script_version": __version__, "code_commit": commit or None,
                    "run_id": run_id or None})
        buf[n["track"]].extend(dict(b, symbol=n["symbol"], fetch_id=fetch_id) for b in bars)
        tally["read"] += 1
        tally["requests"] += max(1, int(ans.get("tries") or 1))
        tally[status] += 1
        tally["bars"] += len(bars)
        tally["bad_rows"] += bad
        tally["bytes"] += len(raw)
        if len(buf["fund"]) + len(buf["stock"]) >= chunk_rows:
            flush()
    flush()

    left = left_before - (tally["ok"] + tally["no_data"] if write else 0)
    _out(f"read {tally['read']} names in {tally['requests']} requests: {tally['ok']} ok, {tally['no_data']} no data, "
         f"{tally['failed']} failed, {tally['unreadable']} unreadable; {tally['bars']} bars "
         f"({tally['bad_rows']} rows dropped), "
         f"{tally['bytes'] / 1e6:.1f} MB, {(clock() - began) / 60.0:.1f} min; "
         + (f"{tally['loaded']} bars loaded" if write else "nothing loaded (no --write)")
         + f"; {left} names left")
    if stopped == "minutes":
        _out(f"stopped at {max_minutes:.0f} minutes; the next run carries on")
    if stopped == "budget":
        _out(f"stopped at the {allowed} requests the provider's day allowed; the next run carries on")
    if stopped == "failures":
        _out("stopped: too many requests failed; what was read is kept, the next run carries on")
        return 1
    return 0


_SYMBOL = re.compile(r"[A-Za-z0-9^][A-Za-z0-9._\-]*\.US\b")


def where(exc: BaseException) -> str:
    """Where a stop happened: file, line and function of its last frames. No value is printed."""
    frames = traceback.extract_tb(exc.__traceback__)[-4:]
    return " < ".join(f"{Path(f.filename).name}:{f.lineno} {f.name}" for f in reversed(frames))


def main(argv: Optional[Sequence[str]] = None, session: Any = None, source: Any = None,
         now_fn: Callable[[], _dt.datetime] = _utcnow, clock: Callable[[], float] = time.monotonic) -> int:
    ap = argparse.ArgumentParser(description="The long price record that rules are tested on. Data only.")
    ap.add_argument("--write", action="store_true", help="load into BigQuery (append only)")
    ap.add_argument("--limit", type=int, default=0, help="read at most this many names in this run")
    ap.add_argument("--track", choices=("all", "funds", "stocks"), default="all")
    ap.add_argument("--config", default=str(CONFIG_PATH))
    args = ap.parse_args(argv)
    if not enabled():
        _out("TFB_RESEARCH_HISTORY is off: nothing was read")
        return 0
    if args.limit < 0:
        _out("--limit is a count")
        return 2
    cfg, cfg_sha = load_config(Path(args.config))
    token = _env("EODHD_API_KEY")
    budget = None
    if source is None:
        if not token:
            _out("EODHD_API_KEY is missing")
            return 2
        source = LiveSource(token, cfg)
        budget = lambda planned, share, today: asd.budget_check(  # noqa: E731
            token, planned, share, ams._default_opener, today=today)
    session = session if session is not None else ams.make_session()
    try:
        return run(session, source, cfg=cfg, cfg_sha=cfg_sha,
                   project=_env("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36"),
                   dataset=_env("TFB_BQ_DATASET", "tfb_archive"), location=_env("TFB_BQ_LOCATION", "US"),
                   write=args.write, limit=args.limit, track=args.track, now_fn=now_fn, clock=clock,
                   budget=budget, run_id=_env("GITHUB_RUN_ID"), commit=_env("GITHUB_SHA"))
    except Exception as exc:  # noqa: BLE001 - a public log never carries a provider URL, a key or a symbol
        _out("stopped: " + _SYMBOL.sub("<symbol>", asd._scrub(f"{type(exc).__name__}: {exc}", token))[:300])
        _out("at " + where(exc))
        return 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
