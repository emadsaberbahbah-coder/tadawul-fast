#!/usr/bin/env python3
"""scripts/bulk_bars.py - total returns from the daily bulk tables, as the other price sources give them.

VERSION 1.0.0 (2026-12-22)

WHY
The research history (research_stock_bars) is a one-off copy: each name's bars stop on the day it was read. Read on
22 Dec 2026, none of the 3,660 names eligible on 14 Dec has a bar of 21 Dec or later, so no four-week holding that ends
from then on could be measured or ranked. scripts/research_daily_bulk.py keeps every US session from 1 Dec 2026 on:
bars as traded, and the splits and dividends of each ex-date. This module turns them into adjusted bars and returns.

RULES (agreed order of evidence: a session counts only when it is committed)
  sessions   the collector's own checks (research_daily_bulk.py: manifest_digest, check_commits), on every row: one
             manifest a session, whose digest binds its fields; at most one commit row, with its own digest, naming
             that manifest and not dated before it was made. The stored bars and events must give the manifest's own
             digests, every field of every row, no name twice. Anything else stops the run. A session is used when
             its commit row is there and not later than the caller's clock. A run reads these tables as they were at
             one moment (bound()), so that the rows it measures are the rows it verified.
  halts      a fact about one share and one day, read from every committed row on its own, before and apart from any
             price chain: a bar with no volume is a verified day without trading. It vetoes an entry, an exit or a
             mark on that day, whatever happened on any other. A day without a bar is not known, not a halt.
  prices     measured from the entry: the entry's own price as traded, and every later day on that basis, walking
             forward for as long as the evidence is continuous. The walk ends
               - at a session that is not committed: a split or a dividend in it could have gone unseen;
               - at an event that cannot be applied with certainty: a split and a dividend on one ex-date, two splits,
                 another currency, no bar on the ex-date or since the entry before it, a dividend not below the close.
             What lies before the end stands: an event after the exit changes nothing.
  events     each ex-date changes the factor of what came before it:
               split      x old / new                      (shares before / after)
               dividend   x (1 - D / C)                    (C: the close as traded of the name's bar before)
             D is the provider's unadjusted value when given, else its value; several dividends of one ex-date add up.
             An unadjusted value that is given and is not above zero is not the same as none: the event is refused.
             This is the provider's own adjustment, so the returns agree with adj_close of the other sources.

Pure functions and queries. Nothing is written, ranked or decided here.
"""
from __future__ import annotations

import datetime as _dt
import json
import re
import sys
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple

sys.path.insert(0, str(Path(__file__).resolve().parent))

import research_daily_bulk as rdb  # noqa: E402  same folder: the collector, its columns and its own checks

__version__ = "1.0.0"

FIRST_SESSION = rdb.FIRST_SESSION           # nothing older is ever loaded
TABLES = ("research_bulk_bars", "research_bulk_events", "research_bulk_manifest", "research_bulk_commits")
_DAY = re.compile(r"^\d{4}-\d{2}-\d{2}$")
SYMBOL = re.compile(rdb._TICKER.pattern[:-1] + r"\.US$")            # the collector's own rule for a code


class Stop(RuntimeError):
    """Evidence that contradicts itself: nothing is measured on it."""


def _num(v: Any) -> Optional[float]:
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if f == f and abs(f) != float("inf") else None


def _ts(v: Any) -> _dt.datetime:
    t = _dt.datetime.fromisoformat(str(v).strip().replace("Z", "+00:00"))
    return t if t.tzinfo else t.replace(tzinfo=_dt.timezone.utc)


# --------------------------------------------------------------------- queries
SQL_NOW = "SELECT FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', CURRENT_TIMESTAMP(), 'UTC') AS read_at"
_TABLE = re.compile(r"(`[^`]+\.research_bulk_[a-z]+`(?: [a-z](?=[\s,)]|$))?)")


def bound(sql: str, read_at: str) -> str:
    """The same query on the daily tables as they were at one moment (BigQuery's own clock, SQL_NOW): what a run verified
    and what it then reads are the same rows, whatever is written in between."""
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z", str(read_at)) or not _TABLE.search(sql):
        raise Stop("no moment to read the daily tables at, or no table of theirs")
    return _TABLE.sub(rf"\1 FOR SYSTEM_TIME AS OF TIMESTAMP '{read_at}'", sql)


def sql_manifests(p: str, d: str) -> str:
    return f"SELECT {rdb.LiveStore._cols(rdb.TABLE_MANIFEST)} FROM `{p}.{d}.{rdb.TABLE_MANIFEST}`"


def sql_commits(p: str, d: str) -> str:
    return f"SELECT {rdb.LiveStore._cols(rdb.TABLE_COMMITS)} FROM `{p}.{d}.{rdb.TABLE_COMMITS}`"


def _line(table: str) -> str:
    """One row as research_daily_bulk.rows_digest() writes it: every field by its type, in the order of the schema."""
    text = {"STRING": "{c}", "DATE": "CAST({c} AS STRING)", "FLOAT": "FORMAT('%t', {c})"}    # FORMAT writes a missing one as NULL
    return " || '\\x1f' || ".join(f"IF({f['name']} IS NULL, '~', {text[f['type']].format(c=f['name'])})" for f in rdb.TABLES[table][0])


def sql_stored(p: str, d: str) -> str:
    """What is stored under each manifest's three answers: the rows, the names, and the digests of the bars and of the
    events. BigQuery writes a number of sixteen digits with seventeen, and one from 1e15 on with an exponent, where
    Python does not: a digest that differs is worked out again here (committed(), read) before it is refused."""
    one = "TO_HEX(SHA256(STRING_AGG(line, '\\x1e' ORDER BY line)))"
    return (f"WITH m AS (SELECT session, eod_fetch_id, splits_fetch_id, dividends_fetch_id FROM `{p}.{d}.research_bulk_manifest`), "
            f"b AS (SELECT session, fetch_id, COUNT(*) AS n, COUNT(DISTINCT symbol) AS names, {one} AS digest FROM "
            f"(SELECT session, fetch_id, symbol, {_line(rdb.TABLE_BARS)} AS line FROM `{p}.{d}.research_bulk_bars`) GROUP BY 1, 2), "
            f"e AS (SELECT m.session, COUNT(*) AS n, COUNTIF(x.kind = 'split') AS splits, COUNTIF(x.kind = 'dividend') AS dividends, "
            f"{one} AS digest FROM m JOIN (SELECT session, fetch_id, kind, {_line(rdb.TABLE_EVENTS)} AS line "
            f"FROM `{p}.{d}.research_bulk_events`) x ON x.session = m.session AND x.fetch_id IN (m.splits_fetch_id, m.dividends_fetch_id) GROUP BY 1) "
            f"SELECT CAST(m.session AS STRING) AS session, IFNULL(b.n, 0) AS bars, IFNULL(b.names, 0) AS names, "
            f"IFNULL(e.splits, 0) AS splits, IFNULL(e.dividends, 0) AS dividends, IFNULL(e.n, 0) AS events, "
            f"b.digest AS bars_sha256, e.digest AS events_sha256 FROM m "
            f"LEFT JOIN b ON b.session = m.session AND b.fetch_id = m.eod_fetch_id LEFT JOIN e ON e.session = m.session")


def sql_rows(p: str, d: str, table: str, day: str, fetch_ids: Sequence[str]) -> str:
    """Every field of one session's rows, as the collector reads them back."""
    if table not in (rdb.TABLE_BARS, rdb.TABLE_EVENTS) or not all(rdb._SAFE.match(str(i)) for i in fetch_ids):
        raise Stop("not a table or an answer of the daily read")
    ids = ", ".join(f"'{i}'" for i in fetch_ids)
    return (f"SELECT {rdb.LiveStore._cols(table)} FROM `{p}.{d}.{table}` WHERE session = {_days([day])} "
            f"AND fetch_id IN ({ids})")


def _days(days: Sequence[str]) -> str:
    if not days or not all(_DAY.match(x) for x in days):
        raise Stop("no session, or one that is not a date")
    return ", ".join(f"DATE '{x}'" for x in sorted(set(days)))


def _names(symbols: Sequence[str]) -> str:
    if not symbols or not all(SYMBOL.match(s) for s in symbols):
        raise Stop("no symbol, or one that is not a US code")
    return ", ".join(f"'{s}'" for s in sorted(set(symbols)))


def sql_bars(p: str, d: str, symbols: Sequence[str], days: Sequence[str]) -> str:
    return (f"SELECT b.symbol, CAST(b.session AS STRING) AS session, b.open, b.close, b.volume "
            f"FROM `{p}.{d}.research_bulk_bars` b JOIN `{p}.{d}.research_bulk_manifest` m "
            f"ON m.session = b.session AND m.eod_fetch_id = b.fetch_id "
            f"WHERE b.session IN ({_days(days)}) AND b.symbol IN ({_names(symbols)})")


def sql_events(p: str, d: str, symbols: Sequence[str], days: Sequence[str]) -> str:
    return (f"SELECT e.symbol, CAST(e.session AS STRING) AS session, e.kind, e.split_new, e.split_old, e.value, "
            f"e.unadjusted_value, e.currency, e.raw FROM `{p}.{d}.research_bulk_events` e JOIN `{p}.{d}.research_bulk_manifest` m "
            f"ON m.session = e.session AND e.fetch_id IN (m.splits_fetch_id, m.dividends_fetch_id) "
            f"WHERE e.session IN ({_days(days)}) AND e.symbol IN ({_names(symbols)})")


def sql_pool(p: str, d: str, names: Sequence[str], windows: Sequence[Tuple[str, str, str]]) -> str:
    """windows: (formation, entry, exit). For each of the names in each window: the opens, closes and volumes of both
    days, and each event after the entry up to the exit with the bar it needs (the close before; whether the ex-date
    itself has a bar). A name without a bar on either day has no row. The names are given in the text, so that a list
    that was frozen and one that was not are read alike, and the pages' view is not computed again."""
    if not windows or not all(_DAY.match(x) for w in windows for x in w) or not all(e < x for _f, e, x in windows):
        raise Stop("no window, or a malformed one")
    structs = ", ".join(f"STRUCT(DATE '{f}' AS formation, DATE '{e}' AS entry, DATE '{x}' AS exit_day)" for f, e, x in sorted(set(windows)))
    lo, hi = min(e for _f, e, _x in windows), max(x for _f, _e, x in windows)
    return f"""WITH s AS (SELECT symbol FROM UNNEST([{_names(names)}]) AS symbol),
u AS (SELECT w.formation, w.entry, w.exit_day, s.symbol FROM UNNEST([{structs}]) AS w CROSS JOIN s),
m AS (SELECT * FROM `{p}.{d}.research_bulk_manifest` WHERE session BETWEEN DATE '{lo}' AND DATE '{hi}'),
b AS (
  SELECT b.symbol, b.session, b.open, b.close, b.volume FROM `{p}.{d}.research_bulk_bars` b
  JOIN m ON m.session = b.session AND m.eod_fetch_id = b.fetch_id
  WHERE b.session BETWEEN DATE '{lo}' AND DATE '{hi}' AND b.symbol IN (SELECT symbol FROM s)),
c AS (SELECT *, LAG(close) OVER (PARTITION BY symbol ORDER BY session) AS before FROM b),
e AS (
  SELECT e.symbol, e.session, e.kind, e.split_new, e.split_old, e.value, e.unadjusted_value, e.currency, e.raw, c.before,
    c.session IS NOT NULL AS has_bar
  FROM `{p}.{d}.research_bulk_events` e
  JOIN m ON m.session = e.session AND e.fetch_id IN (m.splits_fetch_id, m.dividends_fetch_id)
  LEFT JOIN c ON c.symbol = e.symbol AND c.session = e.session
  WHERE e.session BETWEEN DATE '{lo}' AND DATE '{hi}' AND e.symbol IN (SELECT symbol FROM s)),
g AS (
  SELECT u.formation, u.symbol, ARRAY_AGG(STRUCT(CAST(e.session AS STRING) AS session, e.kind AS kind,
    e.split_new AS split_new, e.split_old AS split_old, e.value AS value, e.unadjusted_value AS unadjusted_value,
    e.currency AS currency, e.raw AS raw, e.before AS before, e.has_bar AS has_bar) ORDER BY e.session) AS events
  FROM u JOIN e ON e.symbol = u.symbol AND e.session > u.entry AND e.session <= u.exit_day GROUP BY 1, 2)
SELECT CAST(u.formation AS STRING) AS formation, u.symbol, CAST(u.entry AS STRING) AS entry,
  CAST(u.exit_day AS STRING) AS exit_day, x0.open AS open0, x0.close AS close0, x0.volume AS volume0,
  x1.open AS open1, x1.close AS close1, x1.volume AS volume1,
  IF(g.symbol IS NULL, '[]', TO_JSON_STRING(g.events)) AS events
FROM u LEFT JOIN g ON g.formation = u.formation AND g.symbol = u.symbol LEFT JOIN b x0 ON x0.symbol = u.symbol AND x0.session = u.entry
LEFT JOIN b x1 ON x1.symbol = u.symbol AND x1.session = u.exit_day
WHERE x0.symbol IS NOT NULL OR x1.symbol IS NOT NULL"""


# --------------------------------------------------------------------- arithmetic
class _Rows:
    """The rows of one read, as the collector's own check asks for them."""

    def __init__(self, commits: Sequence[Dict[str, Any]]) -> None:
        self._commits = list(commits)

    def commit_rows(self, first: str) -> List[Dict[str, Any]]:
        return [c for c in self._commits if str(c["session"])[:10] >= first]


def committed(manifests: Sequence[Dict[str, Any]], commits: Sequence[Dict[str, Any]], stored: Sequence[Dict[str, Any]],
              now: _dt.datetime, read: Optional[Callable[[str, str, Sequence[str]], Sequence[Dict[str, Any]]]] = None) -> Set[str]:
    """The sessions that count at `now`. The collector's rules (R5, R11, R12a) on every row, so that what it would
    refuse is refused here too; then the stored rows must be the manifest's own (R4): as many, and the same digests.
    read(table, session, fetch ids): the rows themselves, for a digest that BigQuery's text of the numbers does not give."""
    by: Dict[str, Dict[str, Any]] = {}
    for m in manifests:
        day = str(m["session"])[:10]
        if day in by:
            raise Stop(f"{day}: more than one manifest: reconcile it; nothing is measured")
        if rdb.manifest_digest(m) != str(m.get("manifest_sha256")):
            raise Stop(f"{day}: a manifest does not match its own digest: reconcile it; nothing is measured")
        if len({str(m[f"{k}_fetch_id"]) for k in rdb.KINDS}) != len(rdb.KINDS):
            raise Stop(f"{day}: a manifest names one answer for two kinds: reconcile it; nothing is measured")
        by[day] = m
    try:
        have = rdb.check_commits(_Rows(commits), by, "")
    except rdb.Stop as exc:
        raise Stop(f"{exc}; nothing is measured") from exc
    counts: Dict[str, Dict[str, Any]] = {}
    for r in stored:
        if str(r["session"])[:10] in counts:
            raise Stop("a session is counted twice: reconcile it; nothing is measured")
        counts[str(r["session"])[:10]] = r
    out: Set[str] = set()
    for day, c in have.items():
        if _ts(c["committed_at"]) > now:
            continue
        m, n = by[day], counts.get(day) or {}
        want = {k: int(float(m[k])) for k in ("bars", "splits", "dividends")}
        got = {k: int(float(n.get(k) or 0)) for k in ("bars", "names", "splits", "dividends", "events")}
        if got != {**want, "names": want["bars"], "events": want["splits"] + want["dividends"]}:
            raise Stop(f"{day}: the stored rows are not as many as the manifest says: reconcile it; nothing is measured")
        for table, name, kinds in ((rdb.TABLE_BARS, "bars_sha256", ("eod",)), (rdb.TABLE_EVENTS, "events_sha256", ("splits", "dividends"))):
            seen = str(n.get(name) or rdb.rows_digest(table, []))
            if seen != str(m[name]) and read is not None:
                seen = rdb.rows_digest(table, read(table, day, [str(m[f"{k}_fetch_id"]) for k in kinds]))
            if seen != str(m[name]):
                raise Stop(f"{day}: the stored rows do not give the manifest's digest: reconcile it; nothing is measured")
        out.add(day)
    return out


def _dividend(e: Dict[str, Any]) -> Optional[float]:
    """The amount of one dividend in dollars; None when it cannot be told. The provider's own row says whether the
    unadjusted value was given: the collector keeps one that is not above zero as none."""
    value = _num(e.get("unadjusted_value"))
    if value is None:
        given = json.loads(str(e["raw"])).get("unadjustedValue") if e.get("raw") else None
        value = _num(given) if given is not None else _num(e.get("value"))
    return value if value is not None and value > 0 and str(e.get("currency") or "USD").upper() == "USD" else None


def event_factor(events: Sequence[Dict[str, Any]], before: Optional[float], has_bar: bool) -> Optional[float]:
    """What one ex-date's events multiply what came before by; None when it cannot be told with certainty."""
    if not events:
        return 1.0
    kinds = [str(e.get("kind")) for e in events]
    if not has_bar or before is None or before <= 0:
        return None
    if kinds == ["split"]:
        new, old = _num(events[0].get("split_new")), _num(events[0].get("split_old"))
        return old / new if new and old and new > 0 and old > 0 else None
    if set(kinds) != {"dividend"}:
        return None
    total = 0.0
    for e in events:
        value = _dividend(e)
        if value is None:
            return None
        total += value
    return 1.0 - total / before if total < before else None


def halts(bars: Sequence[Dict[str, Any]], done: Set[str]) -> Set[str]:
    """One name's verified days without trading: every committed bar with no volume, whatever any other day says."""
    return {str(b["session"])[:10] for b in bars if str(b["session"])[:10] in done and _num(b.get("volume")) == 0}


def from_entry(bars: Sequence[Dict[str, Any]], events: Sequence[Dict[str, Any]], done: Set[str], calendar: Sequence[str],
               entry: str) -> List[Dict[str, Any]]:
    """One name's rows from the entry on, oldest first, with adj_close on the entry's own basis: the entry reads as
    traded, and each later day what one share of the entry is worth with its splits and dividends. The rows end before
    the first session that is not committed and before the first ex-date that cannot be applied. `calendar`: the NYSE
    sessions in order."""
    by_day = {str(b["session"])[:10]: b for b in bars}
    if len(by_day) != len(bars):
        raise Stop("a name has two bars in one session: reconcile it; nothing is measured")
    ex: Dict[str, List[Dict[str, Any]]] = {}
    for e in events:
        ex.setdefault(str(e["session"])[:10], []).append(e)
    out: List[Dict[str, Any]] = []
    if entry < FIRST_SESSION or entry not in calendar or entry not in by_day:
        return out
    factor, before = 1.0, None
    for day in (c for c in calendar if c >= entry):
        if day not in done:
            break                                          # what happened in it is not known
        bar = by_day.get(day)
        if day > entry and day in ex:
            f = event_factor(ex[day], before, bar is not None)
            if f is None:
                break
            factor /= f
        if bar is not None:
            close = _num(bar.get("close"))
            out.append({"date": day, "open": _num(bar.get("open")), "close": close, "volume": _num(bar.get("volume")),
                        "adj_close": close * factor if close is not None else None})
            before = close
    return out


def whole(calendar: Sequence[str], done: Set[str], first: str, last: str) -> bool:
    """Every NYSE session from `first` to `last` is committed."""
    days = [c for c in calendar if first <= c <= last]
    return first >= FIRST_SESSION and bool(days) and days[0] == first and days[-1] == last and all(c in done for c in days)


def pool_return(row: Dict[str, Any], done: Set[str], calendar: Sequence[str]) -> Tuple[Optional[float], bool]:
    """(gross return from the entry open to the exit open, halted) of one row of sql_pool. The halt first and on its
    own: a committed day without trading at either end, whether or not the days between them are whole."""
    entry, end = str(row["entry"])[:10], str(row["exit_day"])[:10]
    v0, v1 = _num(row.get("volume0")), _num(row.get("volume1"))
    if (v0 == 0 and entry in done) or (v1 == 0 and end in done):
        return None, True
    if not whole(calendar, done, entry, end):
        return None, False
    events = json.loads(str(row.get("events") or "[]")) or []       # BigQuery writes a missing list as the text null
    o0, c0, o1, c1 = (_num(row.get(k)) for k in ("open0", "close0", "open1", "close1"))
    if None in (v0, v1, o0, c0, o1, c1) or min(v0, v1, o0, c0, o1, c1) <= 0:
        return None, False
    factor = 1.0
    by_day: Dict[str, List[Dict[str, Any]]] = {}
    for e in events:
        by_day.setdefault(str(e["session"])[:10], []).append(e)
    for day in sorted(by_day):
        f = event_factor(by_day[day], _num(by_day[day][0].get("before")), by_day[day][0].get("has_bar") is True)
        if f is None:
            return None, False
        factor *= f
    return o1 / (o0 * factor) - 1.0, False
