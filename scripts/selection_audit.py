#!/usr/bin/env python3
"""
scripts/selection_audit.py
================================================================================
TFB Selection Audit - what each restriction kept out, and what that group did next
--------------------------------------------------------------------------------
v1.3.0 (2026-12-04)
  WHY: the outside review of the decision pipeline, round 2 (ChatGPT, 4 Dec 2026, with the owner; recorded in
       docs/reviews/), found an ordering defect in v1.2.0: the read joined each name's later price, and dropped the
       names without a usable one (no later row, a move beyond a factor of three, a price that was not a close),
       BEFORE it ranked the names within their sector and into fifths. A set chosen that way is chosen knowing which
       names will have a result: when the best name of a sector has no later price, the next one takes its seat after
       the fact. In a three-name check (A, B, C) the top two became B and C when A had no later price. At decision
       time the two were A and B, and A's result is unknown. The same holds for the eligible pool and the fifths.
  WHAT: the sets are FROZEN AT ENTRY. Every tradable name of the base snapshot is ranked and grouped before any
       later price is joined; the later price is joined afterwards (a left join), and a name without a usable one
       stays in its set as UNRESOLVED: it is left out of the average, never replaced, and counted. Each group row
       now carries its unresolved count. The names without a result are reported by reason (no later row, moved more
       than three times, a price that was not a close), where v1.2.0 counted only the last as 'stale'. The page shows
       them in each latest window and under the sets and the scoring check; the run log counts them by reason.
       Nothing else changes; the groups of the other cuts were already decided by the base snapshot alone.
v1.2.0 (2026-12-03, night)
  WHY: owner, 3 Dec 2026 18:47 Riyadh (in Arabic: a deep review over a larger number of names, then build what is
       required), after the review of the 132 monthly US sector leaders of 2026 he sent. Read that night on the
       archive, three ways: (1) 6,108 stock-months of the 534 US names with archived bars, Aug 2025 - Oct 2026,
       against each name's sector fund: names more than 30 % under their high lagged their sector fund by 2.5
       points a month (t -2.1), the leaders' profile (that, and the most volatile fifth) by 2.3; a rise of 20 % in a
       month predicted neither a fall nor a further rise; (2) the engine's own calls, Jun - Nov 2026, one a name a
       week: in the US its REDUCE / SELL calls (72) beat SPY by 2.6 points over a month and its buy calls (399) by
       1.3; (3) every tradable US name of November, 2,943 over four weeks and 8,785 over three two-week windows:
       the names rated STRONG SELL or AVOID lagged SPY by 10.8 points, the names rated REDUCE or SELL that were
       $2 billion or more and of low or moderate risk beat it by 5.2 and the investable names by 0.1 points less
       than it; the overall score ranked the names the right way (top fifth 4.5 points over the bottom fifth), but
       the 1,345 names of $2 billion or more, not rated STRONG SELL or AVOID and within 30 % of their high beat SPY
       by 3.2 points, more than any set picked from them by the score (the two best of each sector: 1.3). One month
       of ratings is not a basis for any change; nothing measured these sets or the scores month after month.
  WHAT: three more groups at four weeks, and two sections. The groups: the eligible pool (as above), the two best
       overall scores of each sector in it, and the REDUCE or SELL names of $2 billion or more and low or moderate
       risk (a new restriction line). The sections: "ALTERNATIVE SETS OVER THE MONTHS" (each set against the
       investable names, by the same three-month rule) and "SCORING CHECK" (for ten of the engine's scores, the top
       fifth of the tradable names against the bottom fifth, month after month). Nothing else changes.
v1.1.0 (2026-12-03, evening)
  WHY: owner, 3 Dec 2026 17:54 Riyadh (in Arabic: list the main problems in choosing the best stocks - take the best
       stock of each sector each month and see how many the system saw and chose). Read that evening on the archive:
       of the 165 top-3 names of each sector in Jul-Nov 2026 (the US names with archived bars), the system gave a
       view on 56 and chose 4; of its own 154 choices 43% beat their sector fund; 48% of them were financials and 4
       were technology. On 1 Nov 40 of the 66 investable US names were financials and four sectors had none, and
       none of the 55 top-5 names of the eleven sectors in November was investable. No page showed any of this.
  WHAT: a sector cut, at four weeks only (the month view; it keeps the read under the reader's 5,000 rows): each
       sector's names and result, its large winners, its investable names, their result, and how many of the large
       winners were investable; and one line on how the investable names are spread across the sectors.
       Section 2 of the page is "BY SECTOR". Nothing else changes.
v1.0.0 (2026-12-03)
  WHY: owner, 3 Dec 2026 15:30 Riyadh (in Arabic: we put many restrictions on the investments - let us free some;
       review the best stocks and why they were excluded). The review of that day, on one month (its window ended on
       a snapshot cut mid-session; this page's windows end on closes): of 2,996 tradable
       US names on 2 Nov the engine marked 65 investable; 285 of the month's 287 best names were outside them, 205
       of those kept out because the engine rated them REDUCE or SELL; and the names rated REDUCE or SELL ended the
       month flat while the names rated BUY lost 4.4 % and the market 2.2 %. One month is not a basis for lifting a
       restriction, and nothing in the system measured a restriction at all: every page shows what was chosen, none
       shows what was kept out.
  WHAT, each run (after the universe and the index series are archived, and on dispatch): three reads of BigQuery
       and one page, Selection_Audit.
    1. The snapshot days: the engine's own daily universe, the US names of the Global_Markets page. A day is read
       only when its snapshot was cut before 08:00 UTC, when US pre-market trading can start; a later one holds
       prices of a session in progress and is left out (and counted). The days are read from the page's own table
       (two small columns), not from the view: v_universe keeps each row as one array, so any read of it costs the
       whole day (about 15 MB).
    2. The windows: one base day a week (the first snapshot read of the week from Sunday: a Sunday or Monday
       snapshot was refreshed over the weekend, so it holds Friday's close) and, for 1, 2 and 4 weeks, the first
       snapshot read on or after that many days later (at most 3 days after). The market is SPY between the last
       session before each of the two snapshots. A window whose index sessions are not all archived yet waits.
    3. The result: each name's price in the end snapshot against its price in the base snapshot, for the names an
       account can trade: a price of 5 or more, a market value of 300 million or more, a million dollars or more
       traded a day. A PRICE COUNTS ONLY WHEN IT IS A CLOSE: the page's prices are those of its last refresh, and
       on a weekday that refresh often runs about an hour before the US close (found on 3 Dec: the snapshots of
       18 Nov, 21 Nov and 3 Dec hold no price refreshed after the close). So a name is scored only when both of
       its prices were refreshed after 21:05 UTC of the session they are measured from; the others are counted
       and left out. A name whose price moved by more than a factor of three is left out as a probable change of
       share count.
    4. The groups: all tradable names; by investability status; by rating family (buy / hold / reduce or sell /
       strong sell or avoid); by the engine's stated reason; by risk bucket (all, and the names kept out only);
       by overall-score band; by distance under the 52-week high. Per group: the names, the average, the share
       that beat the market, the share 15 points or more over it and 15 or more behind it.
    5. Each restriction over the months: per restriction, in how many SEPARATE months (one 4-week window a calendar
       month, the month's first with 15 investable names or more) the names it kept out did at least as well as
       the investable names. The review's rule: a restriction is a case for lifting only after three such months,
       and the lifting is the owner's.
  COST: the first two reads are small (under 40 MB together at 26 weeks); the third reads only the snapshot days
       of the windows (about 15 MB a day read: 0.1 GB today, about 0.4 GB at 26 weeks). A chained run (--if-new)
       makes the third read only when a window ended today or yesterday, so in a normal week it runs on two days.
  OBSERVE ONLY: nothing reads this page; it changes no rating, gate, plan or order.
  LOGS: the repository's run logs are public, so the job prints counts and dates only - never a symbol.
  ROLLBACK: repository Variable TFB_SELECTION_AUDIT=off (nothing read, nothing written).

ENV
    DEFAULT_SPREADSHEET_ID, GOOGLE_SHEETS_CREDENTIALS, TFB_BQ_PROJECT, TFB_BQ_DATASET (tfb_archive),
    TFB_BQ_LOCATION (US), TFB_SELECTION_AUDIT (on | off), TFB_AUDIT_WEEKS (26; 4 to 40).
Exit: 0 written (or computed in a dry run, or nothing new, or switched off), 2 a read or the write failed.

Not a licensed financial adviser; the owner decides and executes every trade.
================================================================================
"""
from __future__ import annotations

import argparse
import bisect
import datetime as _dt
import os
import sys
import time
from typing import Any, Dict, List, Optional, Sequence, Tuple

from scripts import news_board as nb

__version__ = "1.3.0"
_SLEEP = time.sleep

UTC = _dt.timezone.utc
RIYADH = _dt.timezone(_dt.timedelta(hours=3))
TAB = "Selection_Audit"
WIDTH = 9
MAX_READ = 5000                                   # evidence_board.bq_query reads one result page of 5,000 rows
INDEX = "SPY"
PAGE, PAGE_TABLE = "Global_Markets", "global_markets"   # the universe page of the US names, and its archive table
CUT_UTC_MINUTE = 8 * 60                           # a snapshot cut from 08:00 UTC on may hold pre-market prices
END_SLACK_DAYS = 3                                # an end snapshot at most this many days after the horizon
CLOSE_UTC = "21:05:00"                            # a price refreshed from this time of a session's day is its close
INDEX_GAP_DAYS = 5                                # the last index session before a snapshot is at most this far back
MIN_PRICE, MIN_CAP, MIN_DOLLAR_VOLUME = 5.0, 3e8, 1e6
MOVE_MAX = 3.0                                    # a price that moved by more than this factor is left out
BIG = 15.0                                        # points over or behind the market that count as a large move
MIN_NAMES = 15                                    # a group smaller than this is not shown
MONTHS_TO_LIFT = 3                                # the review's rule: three separate months before a case to lift
HORIZONS: Tuple[Tuple[str, int, str], ...] = (("1W", 7, "one week"), ("2W", 14, "two weeks"), ("4W", 28, "four weeks"))
MAIN = "4W"
INVESTABLE = ("status", "INVESTABLE")
# v1.2.0: the eligible pool and the alternative sets (four weeks only)
ARM_CAP = 2e9                                     # a market value of 2 billion or more
ARM_OFF_HIGH = -30.0                              # within 30 % of the 52-week high
ARM_PER_SECTOR = 2                                # the best overall scores of each sector in the pool
ELIGIBLE = ("arm", "eligible")
TOP_PER_SECTOR = ("arm", "top per sector")
ARMS: Tuple[Tuple[str, Tuple[str, str]], ...] = (
    ("The eligible pool: 2 billion or more, not rated STRONG SELL or AVOID, within 30% of the 52-week high", ELIGIBLE),
    ("The %d best overall scores of each sector in that pool" % ARM_PER_SECTOR, TOP_PER_SECTOR),
)
# v1.2.0: the scores checked - (key, the universe column, as the page names it)
FACTORS: Tuple[Tuple[str, str, str], ...] = (
    ("overall", "overall_score", "Overall score"),
    ("sector_adj", "sector_adj_score", "Sector-adjusted score"),
    ("momentum", "momentum_score", "Momentum score"),
    ("quality", "quality_score", "Quality score"),
    ("value", "value_score", "Value score"),
    ("growth", "growth_score", "Growth score"),
    ("risk", "risk_score", "Risk score (higher is riskier)"),
    ("high", "from_52w_high_pct", "Distance from the 52-week high (higher is nearer)"),
    ("forecast_1m", "expected_roi_1m_pct", "The engine's one-month forecast"),
    ("confidence", "forecast_confidence_pts", "Forecast confidence"),
)
FIFTHS = 5
# v1.3.0: why a name of the base snapshot has no result (the order is the order they are tested in)
UNRESOLVED = ("no later row", "moved more than three times", "a price that was not a close")
SECTOR_CUTS = (("sector", "IFNULL(NULLIF(sec, ''), '(none)')"),
               ("sector_inv", "IF(inv = 'INVESTABLE', IFNULL(NULLIF(sec, ''), '(none)'), NULL)"))
CUT_TITLE = (("all", "All tradable names"), ("status", "By investability status"), ("rating", "By the engine's rating"),
             ("reason", "By the engine's stated reason"), ("risk", "By risk bucket, all tradable names"),
             ("risk_out", "By risk bucket, the names kept out only"), ("score", "By overall-score band"),
             ("high", "By distance under the 52-week high"))
# a restriction as the page names it, and the group it keeps out (cut, group)
RESTRICTIONS: Tuple[Tuple[str, Tuple[str, str]], ...] = (
    ("Rated REDUCE or SELL", ("rating", "reduce or sell")),
    ("Rated HOLD (engine neutral)", ("rating", "hold")),
    ("Rated STRONG SELL or AVOID", ("rating", "strong sell or avoid")),
    ("The conservative gate", ("reason", "Conservative gate")),
    ("Moderate risk, kept out", ("risk_out", "MODERATE")),
    ("High risk, kept out", ("risk_out", "HIGH")),
    ("All the names on the watch list", ("status", "WATCHLIST")),
    ("Rated REDUCE or SELL, 2 billion or more, low or moderate risk",
     ("rating_large", "reduce or sell, large, low or moderate risk")),
)
_EARLY = ("DATE(captured_at) = snapshot_date AND EXTRACT(HOUR FROM captured_at) * 60 + "
          "EXTRACT(MINUTE FROM captured_at) < %d" % CUT_UTC_MINUTE)
_US = "source_page = '%s' AND REGEXP_CONTAINS(symbol, r'\\.US$') AND current_price > 0" % PAGE

text, num = nb.text, nb.num


def _out(msg: str) -> None:
    print("[selection_audit %s] %s" % (__version__, msg), flush=True)


def enabled() -> bool:
    return (os.environ.get("TFB_SELECTION_AUDIT") or "on").strip().lower() not in ("off", "0", "false", "no")


def weeks() -> int:
    try:
        v = int(float((os.environ.get("TFB_AUDIT_WEEKS") or "26").strip()))
    except ValueError:
        return 26
    return max(4, min(40, v))


def day(v: Any) -> Optional[_dt.date]:
    try:
        return _dt.date.fromisoformat(text(v)[:10])
    except ValueError:
        return None


# ----------------------------------------------------------------------------- #
# The snapshot days and the index (two small SELECTs)
# ----------------------------------------------------------------------------- #
def sql_days(ds: str, since: _dt.date) -> str:
    """One row a snapshot day of the universe page: its rows, and how many were cut before 08:00 UTC of that day.
    Read from the page's own table: two small columns, where the view would read every cell of every day."""
    return ("SELECT CAST(snapshot_date AS STRING) AS d, COUNT(*) AS n, COUNTIF({early}) AS early "
            "FROM `{ds}.{table}` WHERE snapshot_date >= DATE '{since}' AND row_num > 1 "
            "GROUP BY snapshot_date ORDER BY snapshot_date").format(early=_EARLY, ds=ds, table=PAGE_TABLE,
                                                                    since=since.isoformat())


def sql_index(ds: str, since: _dt.date) -> str:
    """The index's sessions, one close a session (the latest archived)."""
    return ("SELECT CAST(date AS STRING) AS d, ARRAY_AGG(close ORDER BY captured_at DESC LIMIT 1)[OFFSET(0)] AS c "
            "FROM `{ds}.market_series_daily` WHERE symbol = '{sym}' AND date >= DATE '{since}' AND close > 0 "
            "GROUP BY date ORDER BY date").format(ds=ds, sym=INDEX, since=since.isoformat())


def read_days(rows: Sequence[Dict[str, Any]]) -> Tuple[List[_dt.date], int]:
    """(the snapshot days read, the days left out because no row of theirs was cut before 08:00 UTC)."""
    days, late = set(), 0
    for r in rows or []:
        d = day(r.get("d"))
        if d is None:
            continue
        if (num(r.get("early")) or 0) > 0:
            days.add(d)
        else:
            late += 1
    return sorted(days), late


def read_index(rows: Sequence[Dict[str, Any]]) -> Dict[_dt.date, float]:
    out: Dict[_dt.date, float] = {}
    for r in rows or []:
        d, c = day(r.get("d")), num(r.get("c"))
        if d is not None and c is not None and c > 0:
            out[d] = c
    return out


def weekday_before(d: _dt.date) -> _dt.date:
    d -= _dt.timedelta(days=1)
    while d.weekday() >= 5:
        d -= _dt.timedelta(days=1)
    return d


def plan(days: Sequence[_dt.date], index: Dict[_dt.date, float]) -> Tuple[List[Dict[str, Any]], int]:
    """(the windows ready to score, how many wait for the index).
    A base is the first snapshot read of its week, the week counted from Sunday: a Sunday or Monday snapshot was
    refreshed over the weekend and holds Friday's close. Its end, per horizon, is the first snapshot read on or after
    the horizon and at most END_SLACK_DAYS after it. A snapshot read was cut before the US session of its day, so
    the market is the index between the last session strictly before each of the two days (ref0, ref1: the read
    keeps only the prices refreshed after those sessions closed). A window waits when one of those sessions is
    missing or more than INDEX_GAP_DAYS back, or when the index series does not yet reach the last weekday before
    the end (a session may then still be unarchived)."""
    days = sorted(days)
    sessions = sorted(index)

    def ref(d: _dt.date) -> Optional[_dt.date]:
        i = bisect.bisect_left(sessions, d)
        if not i or (d - sessions[i - 1]).days > INDEX_GAP_DAYS:
            return None
        return sessions[i - 1]

    first: Dict[_dt.date, _dt.date] = {}
    for d in days:
        first.setdefault(d - _dt.timedelta(days=(d.weekday() + 1) % 7), d)        # keyed by the week's Sunday
    windows, waiting = [], 0
    for base in sorted(first.values()):
        for hz, n, _ in HORIZONS:
            lo = base + _dt.timedelta(days=n)
            hi = lo + _dt.timedelta(days=END_SLACK_DAYS)
            end = next((d for d in days if lo <= d <= hi), None)
            if end is None:
                continue
            r0, r1 = ref(base), ref(end)
            if r0 is None or r1 is None or sessions[-1] < weekday_before(end):
                waiting += 1
                continue
            windows.append({"base": base, "hz": hz, "end": end, "ref0": r0, "ref1": r1,
                            "mkt": (index[r1] / index[r0] - 1.0) * 100.0})
    return windows, waiting


# ----------------------------------------------------------------------------- #
# The audit (one SELECT over the snapshot days of the windows only)
# ----------------------------------------------------------------------------- #
def sql_audit(ds: str, windows: Sequence[Dict[str, Any]]) -> str:
    """One row per window, cut and group: the names, the group's average, and how many beat the market, rose 15
    points over it or fell 15 behind it. A name counts only when both of its prices were refreshed after the close
    of the session they are measured from. v1.3.0: every tradable name of the base snapshot is in the read, and the
    sets ranked from it are formed before any later price is joined; a name without a usable later price stays in its
    set as unresolved (left out of the average, counted in `unres`), and the unresolved names come back by reason
    (cut 'unresolved')."""
    w = ", ".join("STRUCT(DATE '%s' AS d0, '%s' AS hz, DATE '%s' AS d1, %.6f AS mkt, TIMESTAMP '%s %s+00' AS t0, "
                  "TIMESTAMP '%s %s+00' AS t1)"
                  % (x["base"].isoformat(), x["hz"], x["end"].isoformat(), x["mkt"], x["ref0"].isoformat(), CLOSE_UTC,
                     x["ref1"].isoformat(), CLOSE_UTC) for x in windows)
    days = ", ".join("DATE '%s'" % d.isoformat()
                     for d in sorted({x["base"] for x in windows} | {x["end"] for x in windows}))
    cuts = [
        ("all", "'all'"),
        ("status", "IFNULL(NULLIF(inv, ''), '(none)')"),
        ("rating", "CASE WHEN reco IN ('BUY', 'ACCUMULATE', 'STRONG_BUY') THEN 'buy' WHEN reco = 'HOLD' THEN 'hold' "
                   "WHEN reco IN ('REDUCE', 'SELL') THEN 'reduce or sell' "
                   "WHEN reco IN ('STRONG_SELL', 'AVOID') THEN 'strong sell or avoid' ELSE '(other)' END"),
        ("reason", "IF(inv = 'INVESTABLE', '(investable)', TRIM(SPLIT(REGEXP_REPLACE(IFNULL(NULLIF(why, ''), "
                   "'(none)'), r'\\s*\\(.*$', ''), ':')[OFFSET(0)]))"),
        ("risk", "IFNULL(NULLIF(risk, ''), '(none)')"),
        ("risk_out", "IF(inv = 'INVESTABLE', NULL, IFNULL(NULLIF(risk, ''), '(none)'))"),
        ("score", "CASE WHEN score IS NULL THEN '(none)' WHEN score >= 60 THEN '60 or more' "
                  "WHEN score >= 50 THEN '50 to 60' ELSE 'under 50' END"),
        ("high", "CASE WHEN off_high IS NULL THEN '(none)' WHEN off_high >= -10 THEN 'within 10%' "
                 "WHEN off_high >= -25 THEN '10 to 25% under' ELSE 'over 25% under' END"),
    ]
    union = " UNION ALL ".join("SELECT d0, hz, '%s' AS cut, %s AS grp, ret, mkt FROM j" % (c, e) for c, e in cuts)
    # v1.1.0: the sectors, at four weeks only - every name, and the investable names alone (any count)
    union += "".join(" UNION ALL SELECT d0, hz, '%s' AS cut, %s AS grp, ret, mkt FROM j WHERE hz = '%s'" % (c, e, MAIN)
                     for c, e in SECTOR_CUTS)
    # v1.2.0, at four weeks only: the large REDUCE / SELL names of low or moderate risk, the eligible pool, the best
    # overall scores of each sector in it, and the top and bottom fifth of the tradable names by each score
    # one read of j4 for all of them (a CTE named again is computed again): each name gives one row a group kind, its
    # group NULL when it is not in one, and the NULLs are dropped with the others
    kinds = ["STRUCT('rating_large' AS cut, IF(reco IN ('REDUCE', 'SELL') AND risk IN ('LOW', 'MODERATE') AND cap >= %d, "
             "'reduce or sell, large, low or moderate risk', NULL) AS grp)" % ARM_CAP,
             "('%s', IF(elig, '%s', NULL))" % ELIGIBLE,
             "('%s', IF(rk <= %d, '%s', NULL))" % (TOP_PER_SECTOR[0], ARM_PER_SECTOR, TOP_PER_SECTOR[1])]
    kinds += ["('factor', CASE WHEN f_%s IS NULL THEN NULL WHEN q_%s = %d THEN '%s top' WHEN q_%s = 1 THEN '%s bottom' END)"
              % (k, k, FIFTHS, k, k, k) for k, _, _ in FACTORS]
    union += " UNION ALL SELECT d0, hz, x.cut, x.grp, ret, mkt FROM j4, UNNEST([%s]) AS x" % ", ".join(kinds)
    fcols = "".join(", %s AS f_%s" % (col, k) for k, col, _ in FACTORS)
    fpass = "".join(", a.f_%s" % k for k, _, _ in FACTORS)
    tiles = "".join(", NTILE(%d) OVER (PARTITION BY d0, f_%s IS NULL ORDER BY f_%s) AS q_%s" % (FIFTHS, k, k, k)
                    for k, _, _ in FACTORS)
    elig = ("cap >= %d AND IFNULL(reco, '') NOT IN ('STRONG_SELL', 'AVOID') AND off_high >= %g AND IFNULL(sec, '') != ''"
            % (ARM_CAP, ARM_OFF_HIGH))
    return (
        "WITH w AS (SELECT * FROM UNNEST([{w}])), "
        "snap AS (SELECT snapshot_date AS d, symbol, current_price AS p, market_cap AS cap, avg_volume_30d AS vol, "
        "risk_bucket AS risk, recommendation AS reco, investability_status AS inv, block_reason AS why, "
        "overall_score AS score, from_52w_high_pct AS off_high, last_updated_at AS upd, sector AS sec{fcols} "
        "FROM `{ds}.v_universe` "
        "WHERE snapshot_date IN ({days}) AND {us} AND {early} "
        "QUALIFY ROW_NUMBER() OVER (PARTITION BY snapshot_date, symbol ORDER BY captured_at DESC) = 1), "
        "j0 AS (SELECT w.d0, w.hz, w.mkt, a.symbol, a.cap, a.risk, a.reco, a.inv, a.why, a.score, a.off_high, a.sec{fpass}, "
        "CASE WHEN b.symbol IS NULL THEN '{u_row}' WHEN b.p / a.p NOT BETWEEN {lo} AND {hi} THEN '{u_move}' "
        "WHEN NOT IFNULL(a.upd >= w.t0 AND b.upd >= w.t1, FALSE) THEN '{u_close}' END AS unres, b.p AS p1, a.p AS p0 "
        "FROM w JOIN snap a ON a.d = w.d0 LEFT JOIN snap b ON b.d = w.d1 AND b.symbol = a.symbol "
        "WHERE a.p >= {price} AND a.cap >= {cap} AND a.vol * a.p >= {dv}), "
        "j1 AS (SELECT * EXCEPT (p0, p1), IF(unres IS NULL, (p1 / p0 - 1) * 100, NULL) AS ret FROM j0), "
        "j AS (SELECT * FROM j1 WHERE unres IS NULL), "
        "j3 AS (SELECT *, {elig} AS elig FROM j1 WHERE hz = '{main}'), "
        "j4 AS (SELECT *, IF(elig, ROW_NUMBER() OVER (PARTITION BY d0, elig, sec ORDER BY score DESC, symbol), NULL) AS rk"
        "{tiles} FROM j3), "
        "u AS ({union} UNION ALL SELECT d0, hz, 'unresolved' AS cut, unres AS grp, ret, mkt FROM j1 WHERE unres IS NOT NULL) "
        "SELECT CAST(d0 AS STRING) AS base_date, hz, cut, grp, COUNT(ret) AS n, AVG(ret) AS avg_ret, "
        "COUNTIF(ret > mkt) AS beat, COUNTIF(ret - mkt >= {big}) AS won, COUNTIF(ret - mkt <= -{big}) AS lost, "
        "COUNTIF(ret IS NULL) AS unres "
        "FROM u WHERE grp IS NOT NULL GROUP BY d0, hz, cut, grp "
        "HAVING COUNT(ret) >= {min_n} OR (cut = 'status' AND grp = 'INVESTABLE') "
        "OR cut IN ('unresolved', 'sector_inv', 'arm') "
        "ORDER BY d0, hz, cut, n DESC"
    ).format(w=w, ds=ds, days=days, us=_US, early=_EARLY, price="%g" % MIN_PRICE, cap="%d" % MIN_CAP,
             dv="%d" % MIN_DOLLAR_VOLUME, lo="%.6f" % (1.0 / MOVE_MAX), hi="%g" % MOVE_MAX, union=union,
             big="%g" % BIG, min_n=MIN_NAMES, fcols=fcols, fpass=fpass, elig=elig, main=MAIN, tiles=tiles,
             u_row=UNRESOLVED[0], u_move=UNRESOLVED[1], u_close=UNRESOLVED[2])


def parse(rows: Sequence[Dict[str, Any]], windows: Sequence[Dict[str, Any]]
          ) -> Tuple[List[Dict[str, Any]], Dict[Tuple[_dt.date, str], Dict[str, int]]]:
    """(the read as typed rows, each with its window's end and market move and its unresolved count; per window, the
    names of the base snapshot without a result, by reason). A row of no planned window, or without a count or an
    average, is dropped; a group whose every name is unresolved is kept with 0 names and no average (avg None), for
    the frozen-at-entry count only: it enters no average and no comparison."""
    by = {(w["base"], w["hz"]): w for w in windows}
    out, unresolved = [], {}
    for r in rows or []:
        w = by.get((day(r.get("base_date")), text(r.get("hz"))))
        if w is None:
            continue
        if text(r.get("cut")) == "unresolved":
            k = int(num(r.get("unres")) or 0)
            if k > 0 and text(r.get("grp")):
                unresolved.setdefault((w["base"], w["hz"]), {})[text(r.get("grp"))] = k
            continue
        n, avg, k = num(r.get("n")), num(r.get("avg_ret")), int(num(r.get("unres")) or 0)
        if not n and k > 0:                       # every name of the group unresolved: kept for the count only
            out.append({"base": w["base"], "hz": w["hz"], "end": w["end"], "mkt": w["mkt"], "cut": text(r.get("cut")),
                        "grp": text(r.get("grp")), "n": 0, "avg": None, "beat": 0.0, "won_n": 0, "lost_n": 0,
                        "won": 0.0, "lost": 0.0, "unres": k})
            continue
        if not n or n < 1 or avg is None:
            continue
        n, won, lost = int(n), int(num(r.get("won")) or 0), int(num(r.get("lost")) or 0)
        out.append({"base": w["base"], "hz": w["hz"], "end": w["end"], "mkt": w["mkt"], "cut": text(r.get("cut")),
                    "grp": text(r.get("grp")), "n": n, "avg": avg, "beat": 100.0 * (num(r.get("beat")) or 0.0) / n,
                    "won_n": won, "lost_n": lost, "won": 100.0 * won / n, "lost": 100.0 * lost / n,
                    "unres": k})
    return out, unresolved


def unresolved_words(by_reason: Dict[str, int]) -> str:
    """'3 (1 no later row, 2 a price that was not a close)': the count and its reasons, in the tested order."""
    parts = ["%d %s" % (by_reason[k], k) for k in UNRESOLVED if by_reason.get(k)]
    return "%d (%s)" % (sum(by_reason.values()), ", ".join(parts)) if parts else "0"


# ----------------------------------------------------------------------------- #
# The restrictions over the months
# ----------------------------------------------------------------------------- #
def month_windows(rows: Sequence[Dict[str, Any]]) -> List[_dt.date]:
    """One 4-week window a calendar month: the month's first base week that has a result and an investable group of
    MIN_NAMES or more (an average of fewer names is not a group to measure a restriction against)."""
    have = sorted({r["base"] for r in rows
                   if r["hz"] == MAIN and (r["cut"], r["grp"]) == INVESTABLE and r["n"] >= MIN_NAMES})
    first: Dict[Tuple[int, int], _dt.date] = {}
    for d in have:
        first.setdefault((d.year, d.month), d)
    return sorted(first.values())


def restriction_rows(rows: Sequence[Dict[str, Any]],
                     items: Sequence[Tuple[str, Tuple[str, str]]] = RESTRICTIONS) -> List[Dict[str, Any]]:
    """Per restriction (or, v1.2.0, per alternative set): the separate months read, and in how many the group did at
    least as well as the investable names (its average result over 4 weeks at or above the investable names'). A
    month whose every name of the group is unresolved is no month read, but it is the latest month shown."""
    by = {(r["base"], r["cut"], r["grp"]): r for r in rows if r["hz"] == MAIN}
    out = []
    for name, (cut, grp) in items:
        seen = [(by[(d, cut, grp)], by[(d,) + INVESTABLE]) for d in month_windows(rows) if (d, cut, grp) in by]
        gaps = [x["avg"] - inv["avg"] for x, inv in seen if x["avg"] is not None]
        out.append({"name": name, "months": len(gaps), "ok": sum(1 for g in gaps if g >= 0),
                    "gap": sum(gaps) / len(gaps) if gaps else None,
                    "last": seen[-1][0] if seen else None, "last_inv": seen[-1][1] if seen else None})
    return out


def arm_reading(r: Dict[str, Any]) -> str:
    """One phrase, and never a decision: a paper arm is the owner's to start."""
    if not r["months"]:
        return "no separate month read yet"
    if r["ok"] >= MONTHS_TO_LIFT:
        return ("it did at least as well as the investable names in %d separate months: a case to follow it as a "
                "paper arm, for the owner to decide" % r["ok"])
    return "%d of %d separate month(s) read; a case needs %d" % (r["ok"], r["months"], MONTHS_TO_LIFT)


def factor_rows(rows: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Per score: one 4-week window a calendar month (the month's first with both its top and its bottom fifth), the
    months the top fifth did better than the bottom fifth, the average gap, and the latest month's two fifths."""
    by = {(r["base"], r["grp"]): r for r in rows
          if r["hz"] == MAIN and r["cut"] == "factor" and r["avg"] is not None}
    out = []
    for key, _, label in FACTORS:
        first: Dict[Tuple[int, int], _dt.date] = {}
        for d in sorted({b for b, _ in by if (b, key + " top") in by and (b, key + " bottom") in by}):
            first.setdefault((d.year, d.month), d)
        pairs = [(by[(d, key + " top")], by[(d, key + " bottom")]) for d in sorted(first.values())]
        gaps = [t["avg"] - b["avg"] for t, b in pairs]
        out.append({"key": key, "name": label, "months": len(pairs), "ok": sum(1 for g in gaps if g > 0),
                    "gap": sum(gaps) / len(gaps) if gaps else None,
                    "top": pairs[-1][0] if pairs else None, "bottom": pairs[-1][1] if pairs else None})
    return out


def factor_reading(r: Dict[str, Any]) -> str:
    """One phrase: whether the score ranks the names the right way, and never a decision."""
    if r["months"] < MONTHS_TO_LIFT:
        return "%d separate month(s) read; a reading needs %d" % (r["months"], MONTHS_TO_LIFT)
    if 3 * r["ok"] >= 2 * r["months"]:
        return "ranks the names the right way in %d of %d months" % (r["ok"], r["months"])
    if 3 * r["ok"] <= r["months"]:
        return ("ranks the names the wrong way in %d of %d months: a case to review its weight, for the owner to "
                "decide" % (r["months"] - r["ok"], r["months"]))
    return "mixed: the right way in %d of %d months" % (r["ok"], r["months"])


def sector_rows(rows: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The latest four-week window by sector: every name of the sector, and its investable names (0 when none),
    the largest sector first."""
    have = [r["base"] for r in rows if r["cut"] == "sector" and r["hz"] == MAIN]
    if not have:
        return []
    d = max(have)
    inv = {r["grp"]: r for r in rows if (r["base"], r["hz"], r["cut"]) == (d, MAIN, "sector_inv")}
    out = []
    for r in rows:
        if (r["base"], r["hz"], r["cut"]) != (d, MAIN, "sector"):
            continue
        i = inv.get(r["grp"]) or {}
        out.append({"base": d, "sector": r["grp"], "n": r["n"], "avg": r["avg"], "mkt": r["mkt"], "beat": r["beat"],
                    "won_n": r["won_n"], "inv_n": i.get("n", 0), "inv_avg": i.get("avg"), "inv_won": i.get("won_n", 0)})
    return sorted(out, key=lambda r: (-r["n"], r["sector"]))


def spread_reading(sectors: Sequence[Dict[str, Any]]) -> str:
    """One line: how the investable names are spread across the sectors."""
    total = sum(r["inv_n"] for r in sectors)
    if not total:
        return "No name was investable in any sector."
    top = max(sectors, key=lambda r: (r["inv_n"], r["n"]))     # a tie: the larger sector
    none = sum(1 for r in sectors if not r["inv_n"])
    return ("Investable names: %d; %d of them (%d%%) in %s; %d of the %d sectors had none."
            % (total, top["inv_n"], round(100.0 * top["inv_n"] / total), top["sector"], none, len(sectors)))


def restriction_reading(r: Dict[str, Any]) -> str:
    """One phrase, and never a decision: the lifting is the owner's."""
    if not r["months"]:
        return "no separate month read yet"
    if r["ok"] >= MONTHS_TO_LIFT:
        return ("the names it kept out did at least as well as the investable names in %d separate months: a case to "
                "lift it, for the owner to decide" % r["ok"])
    return "%d of %d separate month(s) read; a case to lift it needs %d" % (r["ok"], r["months"], MONTHS_TO_LIFT)


# ----------------------------------------------------------------------------- #
# The page
# ----------------------------------------------------------------------------- #
def _f(v: Optional[float], nd: int = 1, sign: bool = True) -> str:
    if v is None:
        return ""
    v = round(v, nd) or 0.0                       # never "-0.0"
    return ("{:" + ("+" if sign else "") + ",." + str(nd) + "f}").format(v)


def page_rows(rows: Sequence[Dict[str, Any]], stamp: str, meta: Optional[Dict[str, Any]] = None) -> List[List[Any]]:
    meta = meta or {}
    unresolved = meta.get("unresolved") or {}
    pad = [""] * WIDTH

    def line(*cells: Any) -> List[Any]:
        r = list(cells)[:WIDTH]
        return r + pad[len(r):]

    out = [line("SELECTION AUDIT - what each restriction kept out, and what that group did next"),
           line("Built %s Riyadh | selection_audit %s | OBSERVE ONLY: nothing reads this page; it changes no rating, "
                "gate, plan or order." % (stamp, __version__)),
           line("US names of the %s page an account can trade (price %g or more, market value %s million or more, %s million "
                "dollars or more traded a day) | against %s over the same sessions | a large move is %g points or "
                "more over or behind the market"
                % (PAGE, MIN_PRICE, "{:,.0f}".format(MIN_CAP / 1e6), "{:,.0f}".format(MIN_DOLLAR_VOLUME / 1e6), INDEX,
                   BIG)),
           line("%d snapshot day(s) read, %d left out (cut at or after %02d:00 UTC) | %d window(s) scored over %d base "
                "week(s), %d waiting for the index, %d without a closing price"
                % (meta.get("days", 0), meta.get("late", 0), CUT_UTC_MINUTE // 60,
                   len({(r["base"], r["hz"]) for r in rows}), len({r["base"] for r in rows}), meta.get("waiting", 0),
                   meta.get("empty", 0)))]
    out.append(line())
    out.append(line("1. EACH RESTRICTION OVER THE MONTHS (one %s window a calendar month, the month's first with %d "
                    "investable names or more; against the investable names of the same window)" % (MAIN, MIN_NAMES)))
    out.append(line("Restriction", "Separate months read", "Months the names kept out did at least as well",
                    "Average gap to the investable names, points", "Names kept out, latest month",
                    "Their average, latest month %", "Investable names, latest month",
                    "Their average, latest month %", "Reading"))
    for r in restriction_rows(rows):
        last, inv = r["last"] or {}, r["last_inv"] or {}
        out.append(line(r["name"], r["months"], r["ok"], _f(r["gap"]), last.get("n", ""), _f(last.get("avg"), 2),
                        inv.get("n", ""), _f(inv.get("avg"), 2), restriction_reading(r)))
    # v1.2.0: the alternative sets, and the scoring check
    out.append(line())
    out.append(line("2. ALTERNATIVE SETS OVER THE MONTHS (the same months; against the investable names of the same "
                    "window; four weeks)"))
    out.append(line("Set", "Separate months read", "Months it did at least as well",
                    "Average gap to the investable names, points", "Names, latest month", "Their average, latest month %",
                    "Investable names, latest month", "Their average, latest month %", "Reading"))
    for r in restriction_rows(rows, ARMS):
        last, inv = r["last"] or {}, r["last_inv"] or {}
        out.append(line(r["name"], r["months"], r["ok"], _f(r["gap"]), last.get("n", ""), _f(last.get("avg"), 2),
                        inv.get("n", ""), _f(inv.get("avg"), 2), arm_reading(r)))
    lasts = [r["last"] for r in restriction_rows(rows, ARMS) if r["last"]]
    if lasts:
        out.append(line("Frozen at entry: each set is chosen from every tradable name of the base snapshot before any "
                        "later price is known; latest month, names in a set without a result (left out, not "
                        "replaced): %s" % "; ".join("%d of %d" % (x.get("unres", 0), x["n"] + x.get("unres", 0)) for x in lasts)))
    out.append(line())
    out.append(line("3. SCORING CHECK - does each score rank the names? The top fifth of the tradable names by the "
                    "score against the bottom fifth, over four weeks, one window a calendar month"))
    out.append(line("Score", "Separate months read", "Months the top fifth did better",
                    "Average gap, top fifth over bottom fifth, points", "Latest month", "Top fifth, latest month %",
                    "Bottom fifth, latest month %", "Names in each fifth, latest month", "Reading"))
    for r in factor_rows(rows):
        top, bot = r["top"] or {}, r["bottom"] or {}
        out.append(line(r["name"], r["months"], r["ok"], _f(r["gap"]),
                        top["base"].isoformat() if top else "", _f(top.get("avg"), 2), _f(bot.get("avg"), 2),
                        top.get("n", ""), factor_reading(r)))
    fifths = [x for r in factor_rows(rows) for x in (r["top"], r["bottom"]) if x]
    if fifths:
        out.append(line("Frozen at entry: the fifths are cut from every tradable name of the base snapshot before any "
                        "later price is known; latest month, names in a fifth without a result (left out, not "
                        "replaced): %d of %d" % (sum(x.get("unres", 0) for x in fifths),
                                                 sum(x["n"] + x.get("unres", 0) for x in fifths))))
    section = 3
    for hz, _, word in HORIZONS:
        have = sorted({r["base"] for r in rows if r["hz"] == hz})
        if not have:
            continue
        got = [r for r in rows if r["hz"] == hz and r["base"] == have[-1]]
        section += 1
        out.append(line())
        out.append(line("%d. THE LATEST WINDOW OF %s - the universe of %s, read again on %s (the market: %s %%)"
                        % (section, word.upper(), have[-1].isoformat(), got[0]["end"].isoformat(),
                           _f(got[0]["mkt"], 2))))
        if unresolved.get((have[-1], hz)):
            out.append(line("Names of the base snapshot without a result, left out of every average: %s"
                            % unresolved_words(unresolved[(have[-1], hz)])))
        whole = next((r for r in got if r["cut"] == "all"), None)
        if whole is not None:
            inv = next((r for r in got if (r["cut"], r["grp"]) == INVESTABLE), None) or {}
            out.append(line("Large moves: %d name(s) ended %g points or more over the market, %d of them investable; "
                            "%d ended %g or more behind it, %d of them investable"
                            % (whole["won_n"], BIG, inv.get("won_n", 0), whole["lost_n"], BIG, inv.get("lost_n", 0))))
        out.append(line("Group", "Names", "Average %", "Points over the market", "Beat the market %",
                        "%g points or more over it %%" % BIG, "%g points or more behind it %%" % BIG))
        for cut, title in CUT_TITLE:
            part = sorted((r for r in got if r["cut"] == cut), key=lambda r: (-r["n"], r["grp"]))
            if not part:
                continue
            out.append(line(title))
            for r in part:
                if r["avg"] is None:              # every name unresolved: no average to show
                    out.append(line(r["grp"], 0, "", "", "", "", "", "%d unresolved" % r["unres"]))
                    continue
                out.append(line(r["grp"], r["n"], _f(r["avg"], 2), _f(r["avg"] - r["mkt"], 2), _f(r["beat"], 0, False),
                                _f(r["won"], 1, False), _f(r["lost"], 1, False)))
    sectors = sector_rows(rows)
    if sectors:
        section += 1
        out.append(line())
        out.append(line("%d. BY SECTOR - the latest %s window, the universe of %s (the market: %s %%)"
                        % (section, MAIN, sectors[0]["base"].isoformat(), _f(sectors[0]["mkt"], 2))))
        out.append(line(spread_reading(sectors)))
        out.append(line("Sector", "Names", "Average %", "Points over the market", "Beat the market %",
                        "%g points or more over it" % BIG, "Investable names", "Their average %",
                        "Of those %g points over it, investable" % BIG))
        for r in sectors:
            out.append(line(r["sector"], r["n"], _f(r["avg"], 2), _f(r["avg"] - r["mkt"], 2), _f(r["beat"], 0, False),
                            r["won_n"], r["inv_n"], _f(r["inv_avg"], 2) if r["inv_n"] else "none", r["inv_won"]))
    week = [r for r in rows if r["hz"] == HORIZONS[0][0]]
    if week:
        cols = (INVESTABLE, ("rating", "hold"), ("rating", "reduce or sell"), ("rating", "strong sell or avoid"),
                ("all", "all"))
        by = {(r["base"], r["cut"], r["grp"]): r for r in week}
        mkt = {r["base"]: r["mkt"] for r in week}
        out.append(line())
        out.append(line("%d. WEEK BY WEEK - the average over %s, the last 12 base weeks" % (section + 1, HORIZONS[0][2])))
        out.append(line("Universe of", "The market %", "Investable names", "Investable %", "Rated HOLD %",
                        "Rated REDUCE or SELL %", "Rated STRONG SELL or AVOID %", "All tradable names %"))
        for d in sorted(mkt)[-12:]:                # a week the engine marked no name investable reads 0 and "none"
            cells = [_f(by[(d,) + c]["avg"], 2) if (d,) + c in by else ("none" if c == INVESTABLE else "")
                     for c in cols]
            out.append(line(d.isoformat(), _f(mkt[d], 2), (by.get((d,) + INVESTABLE) or {}).get("n", 0), *cells))
    out.append(line())
    for h in ("How to read: each base week is the engine's own universe snapshot, limited to names an account can "
              "trade. A name's result is its price in the snapshot one, two or four weeks later against its price in "
              "the base snapshot; the market is %s between the last session before each of the two snapshots. Only a "
              "snapshot cut before %02d:00 UTC is read, and in it only a price refreshed after the close of that "
              "session (%s UTC): the page's prices are those of its last refresh, and on a weekday that is often "
              "before the close. Prices are not adjusted for dividends; a name absent from the later snapshot, or "
              "whose price moved by more than a factor of %g, is left out. Every set is formed from the base "
              "snapshot before any result is known: a name without a result stays in its set, unresolved, and is "
              "never replaced by the next one."
              % (INDEX, CUT_UTC_MINUTE // 60, CLOSE_UTC[:5], MOVE_MAX),
              "A restriction is read against the investable names of the same window. A month counts for it when "
              "the names it kept out averaged at least as much as the investable names. %d such separate months "
              "make a case to lift it; fewer make none. A month is read only when it has %d investable names or "
              "more. The page decides nothing: lifting a restriction is the owner's." % (MONTHS_TO_LIFT, MIN_NAMES),
              "The alternative sets are read the same way, four weeks only: the eligible pool is the names of %s "
              "billion or more, not rated STRONG SELL or AVOID and within %g%% of their 52-week high, with a sector; "
              "the best overall scores are the %d highest of each sector in that pool. %d months in which a set did "
              "at least as well as the investable names make a case to follow it as a paper arm; the case and the "
              "arm are the owner's." % ("{:,.0f}".format(ARM_CAP / 1e9), -ARM_OFF_HIGH, ARM_PER_SECTOR,
                                        MONTHS_TO_LIFT),
              "The scoring check ranks the tradable names of each month's four-week window by each score into five "
              "equal fifths (a name without the score is left out of that score) and compares the top fifth with "
              "the bottom fifth. A score ranks the right way when the top fifth did better in two months of three "
              "or more, the wrong way when it did in one of three or fewer; %d months make a reading. Higher risk "
              "score is riskier; a higher distance from the 52-week high is nearer to it." % MONTHS_TO_LIFT,
              "A group under %d names is not shown, the investable names and the alternative sets excepted. A window "
              "waits for the index when a session it needs is not archived yet." % MIN_NAMES):
        out.append(line(h))
    return out


# ----------------------------------------------------------------------------- #
# The run
# ----------------------------------------------------------------------------- #
def run_once(dry_run: bool, if_new: bool = False, book=None, session=None, now: Optional[_dt.datetime] = None,
             query=None) -> int:
    now = now or _dt.datetime.now(UTC)
    if not enabled():
        _out("TFB_SELECTION_AUDIT is off: nothing read, nothing written")
        return 0
    project, dataset = nb._env("TFB_BQ_PROJECT"), nb._env("TFB_BQ_DATASET", "tfb_archive")
    if not nb._ID_RE.match(project) or not nb._ID_RE.match(dataset):
        _out("ERROR: TFB_BQ_PROJECT / TFB_BQ_DATASET missing or malformed; nothing written")
        return 2
    ds, loc = "%s.%s" % (project, dataset), nb._env("TFB_BQ_LOCATION", "US")
    today = now.astimezone(UTC).date()
    since = today - _dt.timedelta(days=7 * weeks())
    try:
        if query is None:
            from scripts.evidence_board import bq_query as query  # noqa: PLC0415 - one SELECT-only reader
        if session is None:
            from scripts.archive_to_bigquery import make_session  # noqa: PLC0415
            session = make_session()
        days, late = read_days(query(session, project, loc, sql_days(ds, since)))
        index = read_index(query(session, project, loc, sql_index(ds, since - _dt.timedelta(days=10))))
        if not days:
            _out("ERROR: no snapshot day read (%d left out, cut late); nothing written" % late)
            return 2
        windows, waiting = plan(days, index)
        _out("DAYS %d snapshot day(s) read, %d left out (cut late); %d index session(s); %d window(s) ready, "
             "%d waiting for the index" % (len(days), late, len(index), len(windows), waiting))
        if not windows:
            _out("no window has a result yet: nothing written")
            return 0
        newest = max(w["end"] for w in windows)
        if if_new and newest < today - _dt.timedelta(days=1):
            _out("nothing new: the newest window ended %s; the page is left as it is" % newest.isoformat())
            return 0
        raw = query(session, project, loc, sql_audit(ds, windows))
    except Exception as e:  # noqa: BLE001 - one tab; a failed query leaves the previous tab in place
        _out("ERROR: %s: %s; nothing written" % (type(e).__name__, text(e)[:300]))
        return 2
    if len(raw) >= MAX_READ:                      # a capped read is never scored as the whole
        _out("ERROR: the read filled one result page (%d rows); nothing written" % len(raw))
        return 2
    rows, unresolved = parse(raw, windows)
    if not rows:
        _out("ERROR: no audit row; the previous tab is left in place")
        return 2
    rest = restriction_rows(rows)
    arms, facts = restriction_rows(rows, ARMS), factor_rows(rows)
    scored = {(r["base"], r["hz"]) for r in rows}
    reasons: Dict[str, int] = {}
    for v in unresolved.values():
        for k, c in v.items():
            reasons[k] = reasons.get(k, 0) + c
    _out("RECORD %d row(s) over %d window(s), %d without a closing price; name-windows without a result: %s; "
         "%d separate month(s); %d restriction(s) with a case to lift; %d alternative set(s) "
         "with a case; %d of %d score(s) ranking the wrong way"
         % (len(rows), len(scored), len(windows) - len(scored), unresolved_words(reasons), len(month_windows(rows)),
            sum(1 for r in rest if r["ok"] >= MONTHS_TO_LIFT), sum(1 for r in arms if r["ok"] >= MONTHS_TO_LIFT),
            sum(1 for r in facts if factor_reading(r).startswith("ranks the names the wrong way")), len(facts)))
    page = page_rows(rows, now.astimezone(RIYADH).strftime("%Y-%m-%d %H:%M"),
                     {"days": len(days), "late": late, "waiting": waiting, "empty": len(windows) - len(scored),
                      "unresolved": unresolved})
    if dry_run:
        _out("dry run: %d line(s) computed, nothing written" % len(page))
        return 0
    try:
        if book is None:
            from scripts.run_calendar_sync import _open_book  # noqa: PLC0415
            book = _open_book()
        from scripts.daily_plan import write_grid  # noqa: PLC0415
        from scripts.sheets_quota import call as _quota_call  # noqa: PLC0415
        # one full overwrite: safe to send again after a quota answer
        _quota_call(lambda: write_grid(book, TAB, page, WIDTH, 60), _SLEEP, _out, "writing %s" % TAB)
    except Exception as e:  # noqa: BLE001 - reported, with the exit code that marks the run failed
        _out("ERROR: %s: %s; the tab was not written" % (type(e).__name__, text(e)[:300]))
        return 2
    _out("wrote the %s tab (%d line(s))" % (TAB, len(page)))
    return 0


def main(argv: Optional[Sequence[str]] = None, **kw) -> int:
    ap = argparse.ArgumentParser(description="TFB Selection Audit (what each restriction kept out; observe only)")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--if-new", action="store_true",
                    help="score only when a window ended today or yesterday (a chained run)")
    a = ap.parse_args(list(argv) if argv is not None else None)
    return run_once(a.dry_run, a.if_new, **kw)


if __name__ == "__main__":
    sys.exit(main())
