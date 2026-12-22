#!/usr/bin/env python3
"""scripts/bulk_bars.py - total returns from the daily bulk tables, as the other price sources give them.

VERSION 1.0.0 (2026-12-22)

WHY
The research history (research_stock_bars) is a one-off copy: each name's bars stop on the day it was read. Read on
22 Dec 2026, none of the 3,660 names eligible on 14 Dec has a bar of 21 Dec or later, so no four-week holding that ends
from then on could be measured or ranked. scripts/research_daily_bulk.py keeps every US session from 1 Dec 2026 on:
bars as traded, and the splits and dividends of each ex-date. This module turns them into adjusted bars and returns.

RULES (agreed order of evidence: a session counts only when it is committed)
  sessions   a session is used when it has exactly one manifest and a commit row that names that very manifest and is
             not later than the caller's clock. Its bars and events are the rows of the manifest's own three answers.
  no gap     an adjusted price joins two days only when every NYSE session between them is committed: in a missing one
             a split or a dividend could have gone unseen. Older days are left out, never guessed.
  events     walking back from the newest session, each ex-date changes the factor of every earlier day:
               split      x old / new                      (shares before / after)
               dividend   x (1 - D / C)                    (C: the close as traded of the name's bar before)
             D is the provider's unadjusted value when given, else its value; several dividends of one ex-date add up.
             This is the provider's own adjustment, so the figures agree with adj_close of the other sources.
  refused    an event that cannot be applied with certainty ends the name's chain there: a split and a dividend on one
             ex-date, two splits, another currency, no bar on the ex-date or before it, a value not below the close.
  halts      a day with a bar and no volume is a verified day without trading, as in every other source.

Pure functions and three queries. Nothing is written, ranked or decided here.
"""
from __future__ import annotations

import datetime as _dt
import json
import re
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

__version__ = "1.0.0"

FIRST_SESSION = "2026-12-01"                # research_daily_bulk.FIRST_SESSION: nothing older is ever loaded
TABLES = ("research_bulk_bars", "research_bulk_events", "research_bulk_manifest", "research_bulk_commits")
_DAY = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_SYM = re.compile(r"^[A-Z0-9][A-Z0-9.\-]*\.US$")


class Stop(RuntimeError):
    """Evidence that contradicts itself: nothing is measured on it."""


def _num(v: Any) -> Optional[float]:
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if f == f and abs(f) != float("inf") else None


def _ts(v: Any) -> _dt.datetime:
    """BigQuery's timestamps: seconds since 1970 as text, or ISO text."""
    s = str(v)
    f = _num(s)
    if f is not None:
        return _dt.datetime(1970, 1, 1, tzinfo=_dt.timezone.utc) + _dt.timedelta(seconds=f)
    t = _dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
    return t if t.tzinfo else t.replace(tzinfo=_dt.timezone.utc)


# --------------------------------------------------------------------- queries
def sql_sessions(p: str, d: str) -> str:
    return (f"SELECT CAST(m.session AS STRING) AS session, m.manifest_sha256, c.manifest_sha256 AS committed_sha256, "
            f"c.committed_at FROM `{p}.{d}.research_bulk_manifest` m "
            f"LEFT JOIN `{p}.{d}.research_bulk_commits` c USING (session)")


def _days(days: Sequence[str]) -> str:
    if not days or not all(_DAY.match(x) for x in days):
        raise Stop("no session, or one that is not a date")
    return ", ".join(f"DATE '{x}'" for x in sorted(set(days)))


def _names(symbols: Sequence[str]) -> str:
    if not symbols or not all(_SYM.match(s) for s in symbols):
        raise Stop("no symbol, or one that is not a US code")
    return ", ".join(f"'{s}'" for s in sorted(set(symbols)))


def sql_bars(p: str, d: str, symbols: Sequence[str], days: Sequence[str]) -> str:
    return (f"SELECT b.symbol, CAST(b.session AS STRING) AS session, b.open, b.close, b.volume "
            f"FROM `{p}.{d}.research_bulk_bars` b JOIN `{p}.{d}.research_bulk_manifest` m "
            f"ON m.session = b.session AND m.eod_fetch_id = b.fetch_id "
            f"WHERE b.session IN ({_days(days)}) AND b.symbol IN ({_names(symbols)})")


def sql_events(p: str, d: str, symbols: Sequence[str], days: Sequence[str]) -> str:
    return (f"SELECT e.symbol, CAST(e.session AS STRING) AS session, e.kind, e.split_new, e.split_old, e.value, "
            f"e.unadjusted_value, e.currency FROM `{p}.{d}.research_bulk_events` e JOIN `{p}.{d}.research_bulk_manifest` m "
            f"ON m.session = e.session AND e.fetch_id IN (m.splits_fetch_id, m.dividends_fetch_id) "
            f"WHERE e.session IN ({_days(days)}) AND e.symbol IN ({_names(symbols)})")


def sql_pool(p: str, d: str, table: str, windows: Sequence[Tuple[str, str, str, str]]) -> str:
    """windows: (formation, the run that froze its names, entry, exit). For every frozen name: the opens and volumes of
    both days, and each event after the entry up to the exit with the bar it needs (the close before; whether the
    ex-date itself has a bar)."""
    for f, run, e, x in windows:
        if not all(_DAY.match(v) for v in (f, e, x)) or not re.fullmatch(r"pr-[0-9TZ]+-[0-9a-f]{8}", run) or not e < x:
            raise Stop("malformed window")
    if not windows or not re.fullmatch(r"[a-z_]+", table):
        raise Stop("no window")
    structs = ",\n    ".join(f"STRUCT(DATE '{f}' AS formation, '{run}' AS run, DATE '{e}' AS entry, DATE '{x}' AS exit_day)"
                             for f, run, e, x in windows)
    lo, hi = min(w[2] for w in windows), max(w[3] for w in windows)
    return f"""WITH w AS (SELECT * FROM UNNEST([
    {structs}])),
m AS (SELECT * FROM `{p}.{d}.research_bulk_manifest` WHERE session BETWEEN DATE '{lo}' AND DATE '{hi}'),
n AS (
  SELECT w.formation, w.entry, w.exit_day, u.symbol FROM w JOIN `{p}.{d}.{table}` u ON u.formation = w.formation AND u.run = w.run),
b AS (
  SELECT b.symbol, b.session, b.open, b.close, b.volume FROM `{p}.{d}.research_bulk_bars` b
  JOIN m ON m.session = b.session AND m.eod_fetch_id = b.fetch_id
  WHERE b.session BETWEEN DATE '{lo}' AND DATE '{hi}' AND b.symbol IN (SELECT DISTINCT symbol FROM n)),
c AS (SELECT *, LAG(close) OVER (PARTITION BY symbol ORDER BY session) AS before FROM b),
e AS (
  SELECT e.symbol, e.session, e.kind, e.split_new, e.split_old, e.value, e.unadjusted_value, e.currency, c.before,
    c.session IS NOT NULL AS has_bar
  FROM `{p}.{d}.research_bulk_events` e
  JOIN m ON m.session = e.session AND e.fetch_id IN (m.splits_fetch_id, m.dividends_fetch_id)
  LEFT JOIN c ON c.symbol = e.symbol AND c.session = e.session
  WHERE e.session BETWEEN DATE '{lo}' AND DATE '{hi}' AND e.symbol IN (SELECT DISTINCT symbol FROM n)),
g AS (
  SELECT n.formation, n.symbol, ARRAY_AGG(STRUCT(CAST(e.session AS STRING) AS session, e.kind AS kind,
    e.split_new AS split_new, e.split_old AS split_old, e.value AS value, e.unadjusted_value AS unadjusted_value,
    e.currency AS currency, e.before AS before, e.has_bar AS has_bar) ORDER BY e.session) AS events
  FROM n JOIN e ON e.symbol = n.symbol AND e.session > n.entry AND e.session <= n.exit_day GROUP BY 1, 2)
SELECT CAST(n.formation AS STRING) AS formation, n.symbol, x0.open AS open0, x0.close AS close0, x0.volume AS volume0,
  x1.open AS open1, x1.close AS close1, x1.volume AS volume1,
  IF(g.symbol IS NULL, '[]', TO_JSON_STRING(g.events)) AS events
FROM n LEFT JOIN g ON g.formation = n.formation AND g.symbol = n.symbol LEFT JOIN b x0 ON x0.symbol = n.symbol AND x0.session = n.entry
LEFT JOIN b x1 ON x1.symbol = n.symbol AND x1.session = n.exit_day"""


# --------------------------------------------------------------------- arithmetic
def committed(rows: Sequence[Dict[str, Any]], now: _dt.datetime) -> Set[str]:
    """The sessions that count at `now`: one manifest, and a commit row that names it and was written by then."""
    seen: Dict[str, Set[str]] = {}
    out: Set[str] = set()
    for r in rows:
        day, sha = str(r["session"])[:10], str(r["manifest_sha256"])
        seen.setdefault(day, set()).add(sha)
        if len(seen[day]) > 1:
            raise Stop("a session has two manifests: reconcile it; nothing is measured")
        if r.get("committed_sha256") is None:
            continue
        if str(r["committed_sha256"]) != sha:
            raise Stop("a commit row names another manifest: reconcile it; nothing is measured")
        if _ts(r["committed_at"]) <= now:
            out.add(day)
    return out


def event_factor(events: Sequence[Dict[str, Any]], before: Optional[float], has_bar: bool) -> Optional[float]:
    """What one ex-date's events multiply every earlier price by; None when it cannot be told with certainty."""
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
        raw = _num(e.get("unadjusted_value"))
        value = raw if raw is not None else _num(e.get("value"))
        if value is None or value <= 0 or str(e.get("currency") or "USD").upper() != "USD":
            return None
        total += value
    return 1.0 - total / before if total < before else None


def adjusted(bars: Sequence[Dict[str, Any]], events: Sequence[Dict[str, Any]], done: Set[str], calendar: Sequence[str]
             ) -> List[Dict[str, Any]]:
    """One name's rows with adj_close on the newest committed session's basis, newest first, as far back as the chain
    holds. `calendar`: the NYSE sessions in order."""
    by_day = {str(b["session"])[:10]: b for b in bars}
    if len(by_day) != len(bars):
        raise Stop("a name has two bars in one session: reconcile it; nothing is measured")
    ex: Dict[str, List[Dict[str, Any]]] = {}
    for e in events:
        ex.setdefault(str(e["session"])[:10], []).append(e)
    days = [c for c in calendar if c >= FIRST_SESSION]
    while days and days[-1] not in done:
        days.pop()                                         # not loaded yet: the chain starts at the newest one there is
    out: List[Dict[str, Any]] = []
    factor = 1.0
    for i in range(len(days) - 1, -1, -1):
        day = days[i]
        if day not in done:
            break                                          # a hole: what happened in it is not known
        bar = by_day.get(day)
        if bar is not None:
            close = _num(bar.get("close"))
            out.append({"date": day, "open": _num(bar.get("open")), "close": close, "volume": _num(bar.get("volume")),
                        "adj_close": close * factor if close is not None else None})
        if day in ex:
            before = next((_num(by_day[c].get("close")) for c in reversed(days[:i]) if c in by_day), None)
            f = event_factor(ex[day], before, bar is not None)
            if f is None:
                break
            factor *= f
    return out


def whole(calendar: Sequence[str], done: Set[str], first: str, last: str) -> bool:
    """Every NYSE session from `first` to `last` is committed."""
    days = [c for c in calendar if first <= c <= last]
    return first >= FIRST_SESSION and bool(days) and days[0] == first and days[-1] == last and all(c in done for c in days)


def pool_return(row: Dict[str, Any]) -> Tuple[Optional[float], bool]:
    """(gross return from the entry open to the exit open, halted) of one row of sql_pool."""
    events = json.loads(str(row.get("events") or "[]")) or []       # BigQuery writes a missing list as the text null
    v0, v1 = _num(row.get("volume0")), _num(row.get("volume1"))
    if v0 == 0 or v1 == 0:
        return None, True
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
