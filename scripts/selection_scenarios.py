#!/usr/bin/env python3
"""
scripts/selection_scenarios.py
================================================================================
TFB Selection Scenarios - which way of choosing names worked, in which market and in which kind of month (observe)
--------------------------------------------------------------------------------
v1.1.0 (2026-12-04) [DAILY-TEST] [ENGINE]
  WHY: owner, 4 Dec 2026 13:29 Riyadh (in Arabic): let us run the plan and see the current results and what changes.
       Read that day, live:
         - on the latest day (2 Dec) each market's mix held 57 US and 91 Saudi names; the engine's ledger of the
           same day held NONE of them investable (it had 3 investable US names and no Saudi name). The first gate
           that held the mix names: US - the engine's REDUCE 15, neutral 14, the conservative gate 13, SELL 8,
           the selection gate 3, STRONG_SELL 1; Saudi - neutral 45, SELL 19, REDUCE 13, the conservative gate 5.
           The US mix names the engine rates REDUCE / SELL carry a risk score near 70: the risk preference, not
           a view of the business, is what keeps them out.
         - the mixes tested day by day (a book every session since mid-2025, each name against its market's
           equal-weighted average over the next 5, 10 and 20 sessions; equal parts of the mix's recipes): US +0.41 /
           +0.67 / +1.02 points, ahead on 59 / 64 / 66 % of days, where the engine's own style (near the high, low volatility) lagged:
           -0.22 / -0.39 / -0.69. Saudi +0.15 / +0.33 / +0.68 (ahead 59 / 63 / 69 %). These days are the ones the
           mixes were chosen on: only the days from 4 Dec 2026 on are a real test.
  WHAT:
    [DAILY-TEST] A fourth read: every session of each market, each recipe of its mix (as of that day, from closes
       up to it) and its names' result over the next 5, 10 and 20 sessions of each name; the mix is the mean of
       its recipes that day - equal parts, as the months (Codex on #1167) - against the market's average.
       Section 5 shows it in two periods: the days the mix was chosen on (before 4 Dec 2026), and the days from
       4 Dec 2026 on - the forward test, which grows by itself every day (a day counts once its horizon has
       passed). Nothing is booked: the mix is a fixed rule on past closes, so the same day always picks the same
       names; a close restated later would restate the day.
    [ENGINE] Today's read joins each mix name with the engine's verdict on the ledger's latest day (investable,
       or the first gate that held it). Section 1 shows it per name and, per market, how many are investable and
       which gates hold the rest - what would change if the engine took the mix.
  NOT IN THIS VERSION: the months, the sectors, the recipes, the mixes and sections 2 to 4 are unchanged. Observe
       only: no gate, rating, plan or order changes.
v1.0.0 (2026-12-04)
  WHY: owner, 4 Dec 2026 12:39 Riyadh: in rising markets the system does not select the best investments; the
       selection needs several scenarios - condition 1 + 2, or 1 + 5, or 8 + 3 - and what works for one country
       may not work for another, nor what works for one sector for the other sectors.
       Read that day on two years of daily closes (symbol_bars_daily, Nov 2024 - Dec 2026; about 500 US and 260
       Saudi names), one month at a time, each name against the equal-weighted average of its own market:
         - the two markets reward opposite things. In Saudi months, being near the 6-month high with low
           volatility was the best recipe (+0.9 points a month over the Saudi average, ahead in 9 of the last
           12 months; +3.2 in falling months). In US months the same recipe lost, most of all in rising months
           (-2.0); there the names in an uptrend with high volatility led (+3.0 in rising months, ahead in all
           8). The engine prefers low risk and nearness to the high everywhere - the Saudi recipe - so it misses
           US rallies.
         - choosing the recipe from the months before and applying it to the next month did not hold in the US:
           over the last 12 months -0.19 a month against +0.68 for the mix below (it kept choosing last year's
           winner). A recipe learned per sector did worse than one default measure for the whole market, in both
           markets (US -0.04 against +0.38 a month within the sector; Saudi +0.20 against +0.49): two years are
           too few to tell a sector's real pattern from chance.
         - an equal mix of a few recipes, with no prediction, held up: Saudi (near the high with low volatility;
           6-month momentum near the high; 6-month momentum with high volatility) +0.73 a month, ahead in 15 of
           18 months and +0.79 over the last 12; US (6-month momentum pulled back from the high; 6-month momentum
           with high volatility) +1.07, ahead in 12 of 18, +2.42 in rising months - chosen after seeing the
           data, so the record that follows is the real test.
       This script keeps that evidence current and visible: it recomputes the whole record from the closes on
       every run (a month's figures use only closes up to that month's end), so each new month extends it.
  WHAT, each run (after "🔬 BigQuery Symbol Deep Data", and on dispatch), four SELECT queries (the fourth, the
  daily test, and the engine's verdict in TODAY since 1.1.0) and one tab:
    1. MONTHS: at each month end of each market, from the closes before it - 6-month momentum (skipping the last
       month), nearness to the 6-month high, price over the 100-day average, 60-day volatility - each as a
       percentile within the market that day; the next month's result of every name against its market's
       equal-weighted average; the market's breadth (the share of names above their 100-day average) at the
       month end; and the average result of the names each RECIPE picks.
    2. SECTORS: the same months within each sector of 12 or more names: for each of five measures, the result
       of the top third and of the bottom third against the market, and of the whole sector.
    3. TODAY: the latest full day of each market: the names each recipe picks, and the breadth.
    The page, Selection_Scenarios: (1) today, per market, its breadth and the names of its MIX; (2) the record of
    every recipe and mix per market: all months, the last 12, rising, flat and falling months; (3) the recipe
    learned from the months before, against the mix, on the same months; (4) per sector, the measure that
    separated its names best and how often, and the per-sector learned recipe against the market's default,
    from the months before only.
  OBSERVE ONLY: nothing reads the page to decide; no rating, gate, plan or order changes. The page lists names for
       the owner to read; any trade is his.
  LOGS: the repository's run logs are public: counts and figures only - never a symbol.
  ROLLBACK: repository Variable TFB_SELECTION_SCENARIOS=off (nothing read, nothing written).

ENV
    DEFAULT_SPREADSHEET_ID, GOOGLE_SHEETS_CREDENTIALS, TFB_BQ_PROJECT, TFB_BQ_DATASET (tfb_archive),
    TFB_BQ_LOCATION (US), TFB_SELECTION_SCENARIOS (on | off).
Exit: 0 written (or computed in a dry run, or switched off), 2 a read or the write failed.

Not a licensed financial adviser; the owner decides and executes every trade.
================================================================================
"""
from __future__ import annotations

import argparse
import datetime as _dt
import re
import sys
import time
from collections import Counter, defaultdict
from typing import Any, Dict, List, Optional, Sequence, Tuple

from scripts import news_board as nb

__version__ = "1.1.0"
_SLEEP = time.sleep

UTC = _dt.timezone.utc
RIYADH = _dt.timezone(_dt.timedelta(hours=3))
TAB = "Selection_Scenarios"
WIDTH = 9
BARS = "symbol_bars_daily"
SECTORS = "snap_universe_latest"
LEDGER = "decision_ledger"         # the engine's frozen decisions, one cut a day
FORWARD_FROM = _dt.date(2026, 12, 4)   # the day each mix was chosen: the days from it on are the real test
HORIZONS = (5, 10, 20)             # sessions of the daily test
# market, symbol suffix, the names a day must have for the day to count (a holiday half-filled is not a month end)
MARKETS: Tuple[Tuple[str, str, int], ...] = (("US", ".US", 300), ("SA", ".SR", 150))
LOOKBACK = 126                     # sessions of history a name needs (6 months)
FWD_MIN, FWD_MAX = 25, 40          # days to the next month end: a full month (the running month is not one)
UP, DOWN = 2.0, -2.0               # a market month above +2 % is rising, under -2 % falling, else flat
MIN_SECTOR = 12                    # names a sector needs in a month for its thirds to be read
MIN_LEARN = 6                      # months a learned choice needs before it chooses
LAST = 12                          # the recent window of the record
SHOW = 30                          # names of a market's mix shown on the page at most
# key, label, the condition on the percentiles (k_mom6, k_hi, k_tr, k_vol: 0 lowest - 1 highest within the market)
RECIPES: Tuple[Tuple[str, str, str], ...] = (
    ("defensive", "Near the 6-month high, low volatility (the engine's style)", "k_hi >= 2/3 AND k_vol < 1/3"),
    ("leader", "6-month momentum, near the 6-month high", "k_mom6 >= 2/3 AND k_hi >= 2/3"),
    ("mom_vol", "6-month momentum, high volatility", "k_mom6 >= 2/3 AND k_vol >= 2/3"),
    ("pullback", "6-month momentum, pulled back from the 6-month high", "k_mom6 >= 2/3 AND k_hi < 1/3"),
    ("risk_on", "Above the 100-day average, high volatility", "k_tr >= 2/3 AND k_vol >= 2/3"),
    ("low_vol", "Low volatility alone", "k_vol < 1/3"),
)
# each market's mix: equal parts of these recipes, no prediction (the read of 4 Dec 2026, see WHY)
MIXES: Dict[str, Tuple[str, ...]] = {"US": ("pullback", "mom_vol"), "SA": ("defensive", "leader", "mom_vol")}
# the five measures read within each sector: key, label
MEASURES: Tuple[Tuple[str, str], ...] = (("mom6", "6-month momentum"), ("trend", "price over the 100-day average"),
                                         ("near_high", "nearness to the 6-month high"), ("vol", "60-day volatility"),
                                         ("mom1", "last month's move"))
# within a sector, the market's default when nothing is learned: its leading single measure on 4 Dec 2026
SECTOR_DEFAULT = {"US": "mom6+", "SA": "near_high+"}
_ID_RE = re.compile(r"^[A-Za-z0-9_\-]+$")

text, num = nb.text, nb.num


def _out(msg: str) -> None:
    print("[selection_scenarios %s] %s" % (__version__, msg), flush=True)


def enabled() -> bool:
    return nb._env("TFB_SELECTION_SCENARIOS", "on").lower() not in ("off", "0", "false", "no")


def day(v: Any) -> Optional[_dt.date]:
    try:
        return _dt.date.fromisoformat(text(v)[:10])
    except ValueError:
        return None


# ----------------------------------------------------------------------------- #
# The reads (SELECT only)
# ----------------------------------------------------------------------------- #
def _features(ds: str) -> str:
    """CTEs b, c, f: one close a name and day (the latest capture), its market, and on every day the closes 21, 63
    and 126 sessions before, the 126-session high, the 100-session average, the 60-session volatility of daily
    moves and the sessions of history (nobs: LOOKBACK + 1 = a full window); n = the names of its market that day."""
    sfx = " OR ".join("ENDS_WITH(symbol, '%s')" % s for _, s, _ in MARKETS)
    mk = "CASE %s END" % " ".join("WHEN ENDS_WITH(symbol, '%s') THEN '%s'" % (s, m) for m, s, _ in MARKETS)
    return (
        "b AS (SELECT symbol, date, ARRAY_AGG(COALESCE(adj_close, close) ORDER BY captured_at DESC LIMIT 1)[OFFSET(0)] "
        "AS px FROM `{ds}.{bars}` WHERE ({sfx}) AND close > 0 GROUP BY symbol, date), "
        "c AS (SELECT *, {mk} AS mk, SAFE_DIVIDE(px, LAG(px) OVER (PARTITION BY symbol ORDER BY date)) - 1 AS r1, "
        "COUNT(*) OVER (PARTITION BY {mk}, date) AS n FROM b), "
        "f AS (SELECT *, LAG(px, 21) OVER w AS p21, LAG(px, 63) OVER w AS p63, LAG(px, {lb}) OVER w AS p126, "
        "MAX(px) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN {lb1} PRECEDING AND CURRENT ROW) AS hi126, "
        "AVG(px) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN 99 PRECEDING AND CURRENT ROW) AS ma100, "
        "STDDEV(r1) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN 59 PRECEDING AND CURRENT ROW) AS sd60, "
        "COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN {lb} PRECEDING AND CURRENT ROW) AS nobs "
        "FROM c WINDOW w AS (PARTITION BY symbol ORDER BY date))"
    ).format(ds=ds, bars=BARS, sfx=sfx, mk=mk, lb=LOOKBACK, lb1=LOOKBACK - 1)


def _floor() -> str:
    return "CASE mk %s END" % " ".join("WHEN '%s' THEN %d" % (m, n) for m, _, n in MARKETS)


def _ranked(src: str) -> str:
    """CTE z over `src` (rows of f, with the next month end's close, or without): the measures and their percentiles
    within the market and day, the sector (from the latest universe snapshot), the next month's result (fwd: NULL
    without a close 25 to 40 days on, or with a move past 3x either way) and the market's equal-weighted average of
    it. The percentiles rank EVERY name with a full window, whatever its next month: what happens later never
    changes which names a recipe picked (Codex on #1166)."""
    return (
        "x AS (SELECT mk, symbol, date, {fwd} AS fwd, p21 / p126 - 1 AS mom6, px / p21 - 1 AS mom1, px / hi126 AS hi, "
        "px / ma100 AS tr, sd60 FROM {src}), "
        "sec AS (SELECT symbol, ANY_VALUE(sector) AS sector FROM `{{ds}}.{sectors}` WHERE IFNULL(sector, '') != '' "
        "GROUP BY symbol), "
        "z AS (SELECT x.*, IFNULL(sec.sector, '(none)') AS sector, AVG(fwd) OVER (PARTITION BY mk, date) AS ew, "
        "PERCENT_RANK() OVER (PARTITION BY mk, date ORDER BY mom6) AS k_mom6, "
        "PERCENT_RANK() OVER (PARTITION BY mk, date ORDER BY hi) AS k_hi, "
        "PERCENT_RANK() OVER (PARTITION BY mk, date ORDER BY tr) AS k_tr, "
        "PERCENT_RANK() OVER (PARTITION BY mk, date ORDER BY sd60) AS k_vol FROM x LEFT JOIN sec USING (symbol))"
    ).format(src=src, sectors=SECTORS, fwd=("IF(DATE_DIFF(dn, date, DAY) BETWEEN %d AND %d AND pn / px BETWEEN 1 / 3 "
                                            "AND 3, pn / px - 1, NULL)" % (FWD_MIN, FWD_MAX)) if src == "q"
             else "CAST(NULL AS FLOAT64)")


def _month_rows(ds: str) -> str:
    """CTEs up to z for the month ends: me (the last full day of each market's month, months that have ENDED only:
    the month of the latest close is running, and its latest day is no month end - Codex on #1166), p (the names
    with a full window there), q (with the next month end's close and date), the measures ranked."""
    return (
        "WITH {feat}, "
        "me AS (SELECT mk, MAX(date) AS d FROM (SELECT DISTINCT mk, date, n FROM c) WHERE n >= {floor} "
        "GROUP BY mk, DATE_TRUNC(date, MONTH) HAVING DATE_TRUNC(MAX(date), MONTH) < (SELECT DATE_TRUNC(MAX(date), "
        "MONTH) FROM c)), "
        "p AS (SELECT f.* FROM f JOIN me ON me.mk = f.mk AND me.d = f.date WHERE nobs = {nobs} AND p126 > 0 AND p21 > 0), "
        "q AS (SELECT p.*, LEAD(px) OVER (PARTITION BY symbol ORDER BY date) AS pn, LEAD(date) OVER (PARTITION BY "
        "symbol ORDER BY date) AS dn FROM p), "
        "{ranked}"
    ).format(feat=_features(ds), floor=_floor(), nobs=LOOKBACK + 1, ranked=_ranked("q").replace("{ds}", ds))


def sql_months(ds: str) -> str:
    """Per market and month end: the market's next-month average %, its breadth then, and per recipe the names it
    picked and their average result over the market's average, in points (a month with no pick: recipe NULL)."""
    picks = ", ".join("STRUCT('%s' AS rc, %s AS ok)" % (k, cond) for k, _, cond in RECIPES)
    return (
        "{rows}, "
        "st AS (SELECT mk, date, 100 * ANY_VALUE(ew) AS ewp, COUNTIF(tr > 1) / COUNT(*) AS br FROM z GROUP BY mk, date "
        "HAVING COUNT(fwd) > 0), "
        "r AS (SELECT mk, date, rc, 100 * (fwd - ew) AS ex FROM z, UNNEST([{picks}]) WHERE ok AND fwd IS NOT NULL) "
        "SELECT st.mk, CAST(st.date AS STRING) AS d, st.ewp AS ew, st.br, r.rc AS recipe, AVG(r.ex) AS ex, "
        "COUNT(r.ex) AS n FROM st LEFT JOIN r USING (mk, date) GROUP BY st.mk, st.date, st.ewp, st.br, r.rc "
        "ORDER BY st.mk, d, recipe"
    ).format(rows=_month_rows(ds), picks=picks)


def sql_sectors(ds: str) -> str:
    """Per market, sector (12 or more names), month end and measure: the top third's and the bottom third's average
    result over the market's average, the whole sector's, and the names."""
    meas = ", ".join("STRUCT('%s' AS fac, %s AS v)" % (k, col) for (k, _), col in
                     zip(MEASURES, ("mom6", "tr", "hi", "sd60", "mom1")))
    return (
        "{rows}, "
        "u AS (SELECT mk, sector, date, fac, 100 * (fwd - ew) AS ex, PERCENT_RANK() OVER (PARTITION BY mk, sector, "
        "date, fac ORDER BY v) AS k, COUNT(*) OVER (PARTITION BY mk, sector, date, fac) AS ns FROM z, UNNEST([{meas}]) "
        "WHERE sector != '(none)') "
        "SELECT mk, sector, CAST(date AS STRING) AS d, fac, AVG(IF(k >= 2/3, ex, NULL)) AS hi, "
        "AVG(IF(k < 1/3, ex, NULL)) AS lo, AVG(ex) AS al, ANY_VALUE(ns) AS ns FROM u WHERE ns >= {mins} "
        "GROUP BY mk, sector, date, fac HAVING COUNT(ex) > 0 ORDER BY mk, sector, d, fac"
    ).format(rows=_month_rows(ds), meas=meas, mins=MIN_SECTOR)


def sql_today(ds: str) -> str:
    """The latest full day of each market: its breadth, and every name some recipe picks, with what the page shows
    and one flag per recipe."""
    flags = ", ".join("%s AS %s" % (cond, k) for k, _, cond in RECIPES)
    anyp = " OR ".join("(%s)" % cond for _, _, cond in RECIPES)
    return (
        "WITH {feat}, "
        "lt AS (SELECT mk, MAX(date) AS d FROM (SELECT DISTINCT mk, date, n FROM c) WHERE n >= {floor} GROUP BY mk), "
        "t AS (SELECT f.* FROM f JOIN lt ON lt.mk = f.mk AND lt.d = f.date WHERE nobs = {nobs} AND p126 > 0 AND p21 > 0), "
        "{ranked}, "
        "br AS (SELECT mk, COUNTIF(tr > 1) / COUNT(*) AS br, COUNT(*) AS names FROM z GROUP BY mk), "
        # 1.1.0: the engine's verdict on each name, on the ledger's latest day (one row a name: its first page)
        "lc AS (SELECT MAX(cut_date) AS cut FROM `{ds}.{ledger}`), "
        "en AS (SELECT symbol, IF(status = 'INVESTABLE', '(investable)', IFNULL(NULLIF(first_binding, ''), "
        "'(no reason written)')) AS engine FROM `{ds}.{ledger}` WHERE cut_date = (SELECT cut FROM lc) "
        "QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY page) = 1) "
        "SELECT z.mk, CAST(z.date AS STRING) AS d, symbol, sector, 100 * mom6 AS mom6, 100 * (hi - 1) AS off_high, "
        "100 * (tr - 1) AS vs_avg, 100 * sd60 * SQRT(252) AS vol, br.br, br.names, en.engine, "
        "CAST((SELECT cut FROM lc) AS STRING) AS cut, {flags} FROM z JOIN br USING (mk) LEFT JOIN en USING (symbol) "
        "WHERE {anyp} ORDER BY z.mk, mom6 DESC, symbol"
    ).format(feat=_features(ds), floor=_floor(), nobs=LOOKBACK + 1, ranked=_ranked("t").replace("{ds}", ds),
             flags=flags, anyp=anyp, ds=ds, ledger=LEDGER)


def _mix_case() -> str:
    """Whether a row's name is in its market's mix: the OR of the mix's recipes (NULL for a market with none)."""
    cond = {k: c for k, _, c in RECIPES}
    return "CASE mk %s END" % " ".join("WHEN '%s' THEN %s" % (m, " OR ".join("(%s)" % cond[k] for k in MIXES[m]))
                                       for m, _, _ in MARKETS if m in MIXES)


def _mix_recipes() -> str:
    """The array y.rs: one '(all)' entry (every name: the market's average) and one per recipe of some market's mix,
    true where the name is in that recipe AND the recipe is in its own market's mix."""
    cond = {k: c for k, _, c in RECIPES}
    used = [k for k, _, _ in RECIPES if any(k in MIXES.get(m, ()) for m, _, _ in MARKETS)]
    parts = ["STRUCT('(all)' AS rc, TRUE AS ok)"] + [
        "STRUCT('%s' AS rc, mk IN (%s) AND (%s) AS ok)" % (
            k, ", ".join("'%s'" % m for m, _, _ in MARKETS if k in MIXES.get(m, ())), cond[k]) for k in used]
    return "[%s]" % ", ".join(parts)


def sql_daily(ds: str) -> str:
    """1.1.0, the daily test: on every full session of each market, each recipe of the market's mix (percentiles of
    that day, among every name with a full window) and the result of its names over the next 5, 10 and 20 sessions
    of each name; the mix's result is the mean of its recipes that picked a name that day - equal parts, as the
    months (mix_result; Codex on #1167) - against the market's average result. Per market, horizon and period (the
    days before FORWARD_FROM, on which the mix was chosen, and the days from it on): the days, the mix's names a
    day, the averages, the days the mix was ahead. A day counts at a horizon once a recipe of the mix has a name
    with its result; a move past 3x either way is dropped (as the months). The day's rows are read once (y), one
    row per name, horizon and recipe it is in."""
    lead = ", ".join("LEAD(px, %d) OVER w AS p%d" % (h, h) for h in HORIZONS)
    fw = ", ".join("STRUCT(%d AS h, p%d / px - 1 AS v)" % (h, h) for h in HORIZONS)
    return (
        "WITH {feat}, "
        "g AS (SELECT *, {lead} FROM f WINDOW w AS (PARTITION BY symbol ORDER BY date)), "
        "t AS (SELECT * FROM g WHERE nobs = {nobs} AND p126 > 0 AND p21 > 0 AND n >= {floor}), "
        "z AS (SELECT mk, date, [{fw}] AS fw, "
        "PERCENT_RANK() OVER (PARTITION BY mk, date ORDER BY p21 / p126) AS k_mom6, "
        "PERCENT_RANK() OVER (PARTITION BY mk, date ORDER BY px / hi126) AS k_hi, "
        "PERCENT_RANK() OVER (PARTITION BY mk, date ORDER BY px / ma100) AS k_tr, "
        "PERCENT_RANK() OVER (PARTITION BY mk, date ORDER BY sd60) AS k_vol FROM t), "
        "y AS (SELECT mk, date, fw, {mix} AS mix, {rs} AS rs FROM z), "
        "rv AS (SELECT mk, date, u.h, x.rc, AVG(u.v) AS a, COUNTIF(mix) AS nm FROM y, UNNEST(fw) AS u, UNNEST(rs) AS x "
        "WHERE x.ok AND u.v BETWEEN -2 / 3 AND 2 GROUP BY mk, date, u.h, x.rc), "
        "dd AS (SELECT mk, date, h, AVG(IF(rc != '(all)', a, NULL)) AS mx, MAX(IF(rc = '(all)', a, NULL)) AS ew, "
        "MAX(IF(rc = '(all)', nm, NULL)) AS nm FROM rv GROUP BY mk, date, h) "
        "SELECT mk, h, IF(date >= DATE '{fwd}', 'forward', 'chosen') AS per, COUNT(*) AS days, AVG(nm) AS names, "
        "100 * AVG(mx) AS mix, 100 * AVG(ew) AS ew, 100 * AVG(mx - ew) AS ex, COUNTIF(mx > ew) AS ahead, "
        "CAST(MIN(date) AS STRING) AS d0, CAST(MAX(date) AS STRING) AS d1 FROM dd WHERE mx IS NOT NULL "
        "GROUP BY mk, h, per ORDER BY mk, per, h"
    ).format(feat=_features(ds), lead=lead, nobs=LOOKBACK + 1, floor=_floor(), fw=fw, mix=_mix_case(),
             rs=_mix_recipes(), fwd=FORWARD_FROM.isoformat())


# ----------------------------------------------------------------------------- #
# The parses
# ----------------------------------------------------------------------------- #
def parse_months(rows: Sequence[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    """Per market, its months oldest first: {d, ew, br, rec: {recipe: (ex, n)}}; an unknown market or recipe, a
    month with no date, market result or breadth, and a pick with no result or no name are dropped."""
    keys = {k for k, _, _ in RECIPES}
    months: Dict[Tuple[str, _dt.date], Dict[str, Any]] = {}
    for r in rows or []:
        mk, d, ew, br = text(r.get("mk")), day(r.get("d")), num(r.get("ew")), num(r.get("br"))
        if mk not in MIXES or d is None or ew is None or br is None:
            continue
        m = months.setdefault((mk, d), {"d": d, "ew": ew, "br": br, "rec": {}})
        rc, ex, n = text(r.get("recipe")), num(r.get("ex")), num(r.get("n"))
        if rc in keys and ex is not None and n:
            m["rec"][rc] = (ex, int(n))
    out: Dict[str, List[Dict[str, Any]]] = {}
    for (mk, d), m in sorted(months.items(), key=lambda kv: (kv[0][0], kv[0][1])):
        out.setdefault(mk, []).append(m)
    return out


def mix_result(m: Dict[str, Any], keys: Sequence[str]) -> Optional[float]:
    """A month's result of equal parts of `keys`: the mean of the recipes that picked a name that month."""
    v = [m["rec"][k][0] for k in keys if k in m["rec"]]
    return sum(v) / len(v) if v else None


def regime(ew: float) -> str:
    return "rising" if ew > UP else ("falling" if ew < DOWN else "flat")


def _stats(vals: Sequence[float]) -> Dict[str, Any]:
    return {"months": len(vals), "avg": (sum(vals) / len(vals)) if vals else None, "ahead": sum(1 for v in vals if v > 0)}


def record(months: Sequence[Dict[str, Any]], keys: Sequence[str]) -> Dict[str, Any]:
    """The record of equal parts of `keys` over `months`: all, the last LAST, and by the market's month."""
    pairs = [(m, mix_result(m, keys)) for m in months]
    pairs = [(m, v) for m, v in pairs if v is not None]
    out = {"all": _stats([v for _, v in pairs]), "last": _stats([v for _, v in pairs[-LAST:]])}
    for g in ("rising", "flat", "falling"):
        out[g] = _stats([v for m, v in pairs if regime(m["ew"]) == g])
    return out


def walk_forward(months: Sequence[Dict[str, Any]], keys: Sequence[str]) -> Dict[str, Any]:
    """Each month from the MIN_LEARN-th on, the recipe with the best average over the months before (a recipe with
    no pick before cannot be chosen; ties go to the first in RECIPES), and its result that month; and the mix of
    `keys` on the same months. A month whose chosen recipe (or the mix) picked no name holds cash: 0 %, which is
    minus the market's month against the market (Codex on #1166)."""
    got, mix, picks = [], [], Counter()
    for i in range(MIN_LEARN, len(months)):
        past, now = months[:i], months[i]
        best, best_avg = None, None
        for k, _, _ in RECIPES:
            v = [p["rec"][k][0] for p in past if k in p["rec"]]
            if v and (best_avg is None or sum(v) / len(v) > best_avg):
                best, best_avg = k, sum(v) / len(v)
        if best is None:
            continue
        picks[best] += 1
        got.append(now["rec"][best][0] if best in now["rec"] else -now["ew"])
        mv = mix_result(now, keys)
        mix.append(mv if mv is not None else -now["ew"])
    return {"learned": _stats(got), "mix": _stats(mix), "picks": picks.most_common()}


def parse_sectors(rows: Sequence[Dict[str, Any]]) -> Dict[Tuple[str, str], Dict[_dt.date, Dict[str, float]]]:
    """(market, sector) -> month -> {measure+: top third's result, measure-: bottom third's, all: the sector's}."""
    facs = {k for k, _ in MEASURES}
    out: Dict[Tuple[str, str], Dict[_dt.date, Dict[str, float]]] = defaultdict(dict)
    for r in rows or []:
        mk, sec, d, fac = text(r.get("mk")), text(r.get("sector")), day(r.get("d")), text(r.get("fac"))
        hi, lo, al = num(r.get("hi")), num(r.get("lo")), num(r.get("al"))
        if mk not in MIXES or not sec or d is None or fac not in facs or hi is None or lo is None or al is None:
            continue
        cell = out[(mk, sec)].setdefault(d, {})
        cell[fac + "+"], cell[fac + "-"], cell["all"] = hi, lo, al
    return dict(out)


def sector_evidence(cells: Dict[Tuple[str, str], Dict[_dt.date, Dict[str, float]]]) -> List[Dict[str, Any]]:
    """Per market and sector: the measure whose top third minus bottom third was largest on average (either way),
    the months, that average spread, and the months its sign held."""
    out = []
    for (mk, sec), months in sorted(cells.items()):
        best = None
        for fac, _ in MEASURES:
            sp = [c[fac + "+"] - c[fac + "-"] for c in months.values() if fac + "+" in c]
            if not sp:
                continue
            avg = sum(sp) / len(sp)
            held = sum(1 for s in sp if (s > 0) == (avg > 0))
            if best is None or abs(avg) > abs(best["spread"]):
                best = {"mk": mk, "sector": sec, "fac": fac, "spread": avg, "months": len(sp), "held": held}
        if best:
            out.append(best)
    return out


def sector_walk_forward(cells: Dict[Tuple[str, str], Dict[_dt.date, Dict[str, float]]], mk: str) -> Dict[str, Any]:
    """Within each sector of `mk`, each month from the MIN_LEARN-th of the market on: the third (top or bottom of a
    measure) with the best average result over the sector's months before, and its result minus the sector's that
    month; against the market's default third (SECTOR_DEFAULT) on the same sector-months. Averaged over sectors."""
    cands = [f + s for f, _ in MEASURES for s in "+-"]
    dates = sorted({d for (m, _), months in cells.items() if m == mk for d in months})
    got, dflt = [], []
    for i in range(MIN_LEARN, len(dates)):
        d, past = dates[i], set(dates[:i])
        g, f = [], []
        for (m, _), months in cells.items():
            if m != mk or d not in months:
                continue
            hist = {c: [months[p][c] for p in months if p in past and c in months[p]] for c in cands}
            hist = {c: v for c, v in hist.items() if v}
            if not hist:
                continue
            best = max(cands, key=lambda c: (sum(hist[c]) / len(hist[c])) if c in hist else -1e9)
            now = months[d]
            if best in now and SECTOR_DEFAULT[mk] in now:
                g.append(now[best] - now["all"])
                f.append(now[SECTOR_DEFAULT[mk]] - now["all"])
        if g:
            got.append(sum(g) / len(g))
            dflt.append(sum(f) / len(f))
    return {"learned": _stats(got), "default": _stats(dflt)}


def parse_today(rows: Sequence[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    """Per market: its day, breadth and names read, and the names of its MIX (a name some recipe of the mix picks),
    most recipes first, then by 6-month momentum."""
    out: Dict[str, Dict[str, Any]] = {}
    for r in rows or []:
        mk, sym = text(r.get("mk")), text(r.get("symbol"))
        if mk not in MIXES or not sym:
            continue
        m = out.setdefault(mk, {"d": day(r.get("d")), "br": num(r.get("br")), "names": int(num(r.get("names")) or 0),
                                "mix": [], "cut": day(r.get("cut")), "engine": Counter()})
        met = [k for k in MIXES[mk] if nb.flag(r.get(k))]
        if met:
            eng = text(r.get("engine")) or NOT_ON_PAGES
            m["mix"].append({"symbol": sym, "sector": text(r.get("sector")), "met": met, "mom6": num(r.get("mom6")),
                             "off_high": num(r.get("off_high")), "vs_avg": num(r.get("vs_avg")), "vol": num(r.get("vol")),
                             "engine": eng})
            m["engine"][eng] += 1
    for m in out.values():
        m["mix"].sort(key=lambda x: (-len(x["met"]), -(x["mom6"] if x["mom6"] is not None else -1e9), x["symbol"]))
    return out


NOT_ON_PAGES = "(not on the engine's pages)"
INVESTABLE = "(investable)"


def engine_line(t: Dict[str, Any]) -> str:
    """How many of the mix's names the engine would buy today, and the gates that hold the rest, most first."""
    c, n = t.get("engine") or Counter(), len(t.get("mix") or [])
    held = sorted(((k, v) for k, v in c.items() if k != INVESTABLE), key=lambda kv: (-kv[1], kv[0]))
    return ("The engine (its ledger of %s): investable %d of %d%s" % (
        t["cut"].isoformat() if t.get("cut") else "-", c.get(INVESTABLE, 0), n,
        (" | held first by: " + ", ".join("%s %d" % kv for kv in held)) if held else ""))


def parse_daily(rows: Sequence[Dict[str, Any]]) -> Dict[str, Dict[Tuple[str, int], Dict[str, Any]]]:
    """Per market: per (period, horizon) the daily test's days, names a day, mix %, market %, mix over the market,
    days ahead and the first and last day."""
    out: Dict[str, Dict[Tuple[str, int], Dict[str, Any]]] = {}
    for r in rows or []:
        mk, per, h, days = text(r.get("mk")), text(r.get("per")), num(r.get("h")), num(r.get("days"))
        if mk not in MIXES or per not in ("chosen", "forward") or h is None or int(h) not in HORIZONS or not days:
            continue
        out.setdefault(mk, {})[(per, int(h))] = {
            "days": int(days), "names": num(r.get("names")), "mix": num(r.get("mix")), "ew": num(r.get("ew")),
            "ex": num(r.get("ex")), "ahead": int(num(r.get("ahead")) or 0), "d0": day(r.get("d0")),
            "d1": day(r.get("d1"))}
    return out


# ----------------------------------------------------------------------------- #
# The page
# ----------------------------------------------------------------------------- #
def _f(v: Optional[float], nd: int = 2, sign: bool = True) -> str:
    if v is None:
        return ""
    v = round(v, nd) or 0.0
    return ("{:" + ("+" if sign else "") + ",." + str(nd) + "f}").format(v)


LABEL = {k: lab for k, lab, _ in RECIPES}
MEASURE = dict(MEASURES)


def page_rows(months: Dict[str, List[Dict[str, Any]]], today: Dict[str, Dict[str, Any]],
              cells: Dict[Tuple[str, str], Dict[_dt.date, Dict[str, float]]], stamp: str,
              daily: Optional[Dict[str, Dict[Tuple[str, int], Dict[str, Any]]]] = None) -> List[List[Any]]:
    pad = [""] * WIDTH

    def line(*c: Any) -> List[Any]:
        r = list(c)[:WIDTH]
        return r + pad[len(r):]

    out = [line("SELECTION SCENARIOS - which way of choosing names worked, in which market and in which kind of month"),
           line("Built %s Riyadh | selection_scenarios %s | OBSERVE ONLY: nothing reads this page to decide; it changes "
                "no rating, gate, plan or order. Any trade is the owner's." % (stamp, __version__)),
           line("Every figure is a month's result of the names picked at a month end, over the equal-weighted average "
                "of their own market (US or Saudi), in points; computed again on every run from the daily closes."),
           line()]
    out.append(line("1. TODAY - each market's breadth and the names of its mix (equal parts of the recipes listed; "
                    "no prediction of the month)"))
    for mk, _, _ in MARKETS:
        t = today.get(mk)
        if not t:
            out.append(line("%s: no full day read" % mk))
            continue
        out.append(line("%s, %s: %s %% of %d names above their 100-day average | mix: %s | %d name(s)"
                        % (mk, t["d"].isoformat() if t["d"] else "-", _f(100 * t["br"] if t["br"] is not None else None,
                                                                         0, False), t["names"],
                           " + ".join(LABEL[k] for k in MIXES[mk]), len(t["mix"]))))
        if t["mix"]:
            out.append(line(engine_line(t)))
            out.append(line("Symbol", "Sector", "Recipes it meets", "6-month momentum %", "Under the 6-month high %",
                            "Over the 100-day average %", "Volatility (a year) %", "The engine says"))
            for r in t["mix"][:SHOW]:
                out.append(line(r["symbol"], r["sector"], " + ".join(r["met"]), _f(r["mom6"], 1), _f(r["off_high"], 1),
                                _f(r["vs_avg"], 1), _f(r["vol"], 0, False), r.get("engine") or NOT_ON_PAGES))
    out.append(line())
    out.append(line("2. THE RECORD - each recipe and each market's mix: the average month over the market (points), "
                    "the months it was ahead, the last %d months, and by the market's month (rising over +%g %%, "
                    "falling under %g %%)" % (LAST, UP, DOWN)))
    for mk, _, _ in MARKETS:
        ms = months.get(mk) or []
        out.append(line("%s: %d month(s)%s" % (mk, len(ms), (", %s to %s" % (ms[0]["d"].isoformat(),
                                                                            ms[-1]["d"].isoformat())) if ms else "")))
        if not ms:
            continue
        out.append(line("Recipe", "Months", "Average", "Months ahead", "Last %d: average" % LAST, "Last %d: ahead" % LAST,
                        "Rising months", "Flat months", "Falling months"))
        for key, lab in [(MIXES[mk], "MIX: " + " + ".join(MIXES[mk]))] + [((k,), "%s (%s)" % (lab, k))
                                                                           for k, lab, _ in RECIPES]:
            rc = record(ms, key)
            out.append(line(lab, rc["all"]["months"], _f(rc["all"]["avg"]), rc["all"]["ahead"], _f(rc["last"]["avg"]),
                            rc["last"]["ahead"], *["%s (%d)" % (_f(rc[g]["avg"]), rc[g]["months"]) if rc[g]["months"]
                                                   else "" for g in ("rising", "flat", "falling")]))
    out.append(line())
    out.append(line("3. LEARNING THE RECIPE - each month, the recipe with the best record in the months before, and "
                    "its result the next month; against the mix on the same months (after the first %d months)"
                    % MIN_LEARN))
    out.append(line("Market", "Months", "Learned: average", "Learned: ahead", "Mix: average", "Mix: ahead",
                    "Recipes the learning chose"))
    for mk, _, _ in MARKETS:
        wf = walk_forward(months.get(mk) or [], MIXES[mk])
        out.append(line(mk, wf["learned"]["months"], _f(wf["learned"]["avg"]), wf["learned"]["ahead"],
                        _f(wf["mix"]["avg"]), wf["mix"]["ahead"], ", ".join("%s %d" % kv for kv in wf["picks"])))
    out.append(line())
    out.append(line("4. SECTORS - within each sector, the measure that separated its names most (its top third minus "
                    "its bottom third, points a month) and the months that held; and a recipe learned per sector "
                    "against the market's default, from the months before only"))
    ev = sector_evidence(cells)
    if ev:
        out.append(line("Market", "Sector", "Measure", "Better third", "Spread", "Months", "Months it held"))
        for r in ev:
            out.append(line(r["mk"], r["sector"], MEASURE[r["fac"]], "top" if r["spread"] > 0 else "bottom",
                            _f(abs(r["spread"])), r["months"], r["held"]))
    out.append(line("Market", "Months", "Per-sector learned: over the sector", "ahead", "Market default: over the "
                    "sector", "ahead", "Default"))
    for mk, _, _ in MARKETS:
        sw = sector_walk_forward(cells, mk)
        out.append(line(mk, sw["learned"]["months"], _f(sw["learned"]["avg"]), sw["learned"]["ahead"],
                        _f(sw["default"]["avg"]), sw["default"]["ahead"],
                        "%s, %s third" % (MEASURE[SECTOR_DEFAULT[mk][:-1]], "top" if SECTOR_DEFAULT[mk][-1] == "+"
                                          else "bottom")))
    out.append(line())
    out.append(line("5. THE DAILY TEST - each market's mix bought every session, each name's result over the next "
                    "5, 10 and 20 sessions against its market's average (points); the days before %s are the ones "
                    "the mix was chosen on, the days from %s on are the real test" % (
                        FORWARD_FROM.isoformat(), FORWARD_FROM.isoformat())))
    out.append(line("Market", "Period", "Sessions", "Days", "Names a day", "Mix %", "Market %", "Mix over the market",
                    "Days ahead"))
    for mk, _, _ in MARKETS:
        dm = (daily or {}).get(mk) or {}
        for per, lab in (("chosen", "chosen on (before %s)" % FORWARD_FROM.isoformat()),
                         ("forward", "forward (from %s)" % FORWARD_FROM.isoformat())):
            for h in HORIZONS:
                r = dm.get((per, h))
                if r:
                    out.append(line(mk, lab, h, r["days"], _f(r["names"], 0, False), _f(r["mix"]), _f(r["ew"]),
                                    _f(r["ex"]), "%d (%s %%)" % (r["ahead"], _f(100.0 * r["ahead"] / r["days"], 0,
                                                                                False))))
                else:
                    out.append(line(mk, lab, h, 0, "", "", "", "", "no day has matured yet" if per == "forward"
                                    else ""))
    out.append(line())
    for h in ("How to read: a month end is the last day of the month with a full market; a name needs 6 months of "
              "closes. Momentum skips the last month. A recipe picks the names in the top or bottom third of its "
              "measures that day; its month is the average of their next-month results over the market's average. "
              "The running month is never scored.",
              "The mix is equal parts of its recipes every month - nothing predicts the month. On 4 Dec 2026 a recipe "
              "chosen from the months before, and a recipe learned per sector, both did worse than the mix and the "
              "market default; they are shown so that the record can change that view, and nothing uses them.",
              "Each market's mix was chosen after reading this record (4 Dec 2026): the months after that day are the "
              "real test (section 5's forward rows). The engine's verdict is the ledger's latest day, which can be "
              "a session older than the closes. No result pays a commission or a spread. A sector read rests on 12 or more names; over two "
              "years a sector's best measure can be chance - the 'Months it held' column says how often it held."):
        out.append(line(h))
    return out


# ----------------------------------------------------------------------------- #
# The run
# ----------------------------------------------------------------------------- #
def run_once(dry_run: bool, book=None, session=None, now: Optional[_dt.datetime] = None, query=None) -> int:
    now = now or _dt.datetime.now(UTC)
    if not enabled():
        _out("TFB_SELECTION_SCENARIOS is off: nothing read, nothing written")
        return 0
    project, dataset = nb._env("TFB_BQ_PROJECT"), nb._env("TFB_BQ_DATASET", "tfb_archive")
    if not _ID_RE.match(project) or not _ID_RE.match(dataset):
        _out("ERROR: TFB_BQ_PROJECT / TFB_BQ_DATASET missing or malformed; nothing written")
        return 2
    ds, loc = "%s.%s" % (project, dataset), nb._env("TFB_BQ_LOCATION", "US")
    try:
        if query is None:
            from scripts.evidence_board import bq_query as query  # noqa: PLC0415 - one SELECT-only reader
        if session is None:
            from scripts.archive_to_bigquery import make_session  # noqa: PLC0415
            session = make_session()
        months = parse_months(query(session, project, loc, sql_months(ds)))
        cells = parse_sectors(query(session, project, loc, sql_sectors(ds)))
        today = parse_today(query(session, project, loc, sql_today(ds)))
        daily = parse_daily(query(session, project, loc, sql_daily(ds)))
    except Exception as e:  # noqa: BLE001 - a failure leaves the previous page in place
        _out("ERROR: %s: %s; nothing written" % (type(e).__name__, text(e)[:300]))
        return 2
    for mk, _, _ in MARKETS:
        ms = months.get(mk) or []
        rc, wf = record(ms, MIXES[mk]), walk_forward(ms, MIXES[mk])
        sw, t = sector_walk_forward(cells, mk), today.get(mk) or {}
        _out("%s: %d month(s); mix %s a month, ahead %d; last %d %s; learned recipe %s over %d month(s) against mix %s; "
             "per-sector learned %s against default %s; today %d name(s) in the mix, breadth %s %%"
             % (mk, len(ms), _f(rc["all"]["avg"]), rc["all"]["ahead"], LAST, _f(rc["last"]["avg"]),
                _f(wf["learned"]["avg"]), wf["learned"]["months"], _f(wf["mix"]["avg"]), _f(sw["learned"]["avg"]),
                _f(sw["default"]["avg"]), len(t.get("mix") or []),
                _f(100 * t["br"] if t.get("br") is not None else None, 0, False)))
        if t.get("mix"):
            _out("%s: %s" % (mk, engine_line(t)))
        dm = daily.get(mk) or {}
        _out("%s daily test: %s" % (mk, "; ".join(
            "%s %d session(s) %s over %d day(s), ahead %d" % (per, h, _f(dm[(per, h)]["ex"]), dm[(per, h)]["days"],
                                                              dm[(per, h)]["ahead"])
            if (per, h) in dm else "%s %d session(s) none matured" % (per, h)
            for per in ("chosen", "forward") for h in HORIZONS)))
    page = page_rows(months, today, cells, now.astimezone(RIYADH).strftime("%Y-%m-%d %H:%M"), daily)
    if dry_run:
        _out("dry run: %d line(s) computed, nothing written" % len(page))
        return 0
    try:
        if book is None:
            from scripts.run_calendar_sync import _open_book  # noqa: PLC0415
            book = _open_book()
        from scripts.daily_plan import write_grid  # noqa: PLC0415
        from scripts.sheets_quota import call as _quota_call  # noqa: PLC0415
        _quota_call(lambda: write_grid(book, TAB, page, WIDTH, 80), _SLEEP, _out, "writing %s" % TAB)
    except Exception as e:  # noqa: BLE001
        _out("ERROR: %s: %s; the tab was not written" % (type(e).__name__, text(e)[:300]))
        return 2
    _out("wrote the %s tab (%d line(s))" % (TAB, len(page)))
    return 0


def main(argv: Optional[Sequence[str]] = None, **kw) -> int:
    ap = argparse.ArgumentParser(description="TFB Selection Scenarios (recipes by market and month; observe)")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(list(argv) if argv is not None else None)
    return run_once(a.dry_run, **kw)


if __name__ == "__main__":
    sys.exit(main())
