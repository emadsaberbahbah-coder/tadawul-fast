#!/usr/bin/env python3
"""
scripts/call_outcomes.py
================================================================================
TFB Call Outcomes - every decision TFB gave a symbol (invest, watch, do not invest) against what the price did next
--------------------------------------------------------------------------------
v1.0.0 (2026-12-02)

WHY
    Owner, 2 Dec 2026 13:52 Riyadh: "against each symbol that we recommended
    to invest, did we check it's create gain or loss, even the symbols that we
    ask to avoid or not investment is there is any missing opportunities or
    not. This should be tracking ... in term of daily weekly monthly quarter
    and even yearly as may be some symbol will not appear in the short term
    but can be present in long term that missed opportunities."
    The calls were measured at 1W, 2W, 1M and 3M only, the maturity of those
    measures stopped with the tracker's audit (28 Nov), no page showed a
    result per symbol, and the missed-winner record (v_missed_winners) reads
    1W and 2W only. This page reads the outcome engine (v_outcome_engine,
    each call's entry from the archived bars, not the tracker's audit) and
    the archived daily bars, and measures every call at one day, one week,
    one month, one quarter, half a year, one year and to the last bar.

WHAT IT WRITES (its tab Call_Outcomes; nothing else)
    1. DECISIONS AGAINST WHAT HAPPENED - per market (all, then each), horizon
       and decision: calls, names, days, how often the price rose, the mean
       and median result, the share up or down 10 % or more, the market's own
       index over the same dates, the mean excess over it, how often the call
       beat it, and a fixed reading. For a do-not-invest call the reading says
       whether the avoid held (the names lagged their index) or cost.
    2. BY WHEN THE CALL WAS MADE - per week, month, quarter and year of the
       call, all markets: 1W, 1M and 3M results per decision.
    3. EVERY SYMBOL CALLED - first and last call, the last decision, the days
       on each decision, the result since the first call and its excess over
       the index, since the last call, the mean result at each horizon, and a
       fixed reading (a missed name: never a buy, 20 pp or more above its
       index since the first call).
    4. MISSED OPPORTUNITIES - the watch and do-not-invest calls whose result
       beat their index by 5 pp in a week, 10 in a month, 20 in a quarter,
       30 in half a year, 40 in a year, or 20 to the last bar; one row per
       symbol (its largest excess), the largest first, at most 200.

HOW A CALL IS COUNTED
    One call per symbol and day: the strongest decision of the day (invest,
    then watch, then do not invest). The entry is the outcome engine's base
    bar for the call; horizon h ends h archived bars later (1, 5, 21, 63,
    126, 252), 'TD' at the symbol's last archived bar. A window stays inside
    one price basis of v_bars_clean: one that would cross a jump the archive
    cannot explain (an unadjusted reverse split, a stretch on another price
    scale) is left out, not measured (Codex P1 on #1141). A symbol's
    decisions are counted from its calls, scored or not; its results from the
    windows that have an end bar (Codex P2 on #1141). A symbol the bar archive
    does not hold keeps its row and reads 'not scored: no archived bar for
    its calls'; the verdict counts them. Close to close, no
    dividends, no costs. The index: SPY for the US, ^TASI.SR for Tadawul,
    ^HSI, ^STOXX, ^FTSE, ^N225, 000300.SS, ACWI elsewhere (as
    v_forecast_record). Calls of neighbouring days overlap: a row holds far
    fewer independent results than calls.

SAFETY
    Read-only on BigQuery (four SELECTs through the Evidence Board's reader)
    and on every tab but its own. The run log gives counts only: no symbol,
    amount or holding. TFB_CALL_OUTCOMES = on (default) | off. --dry-run
    prints counts and writes nothing. A failed query or an empty first
    section leaves the previous tab in place (exit 2). A Sheets quota answer
    is waited out and tried again. A record of past calls: no decision, score,
    list or order changes; only the Today Action Plan gives orders.

ENV
    DEFAULT_SPREADSHEET_ID, GOOGLE_SHEETS_CREDENTIALS, TFB_BQ_PROJECT,
    TFB_BQ_DATASET (default tfb_archive), TFB_BQ_LOCATION (default US),
    TFB_CALL_OUTCOMES.
Exit: 0 written (or computed in a dry run, or switched off), 2 a query, the record or the write failed.

Not a licensed financial adviser; the owner decides and executes every trade.
================================================================================
"""
from __future__ import annotations

import argparse
import datetime as _dt
import os
import re
import sys
import time
from typing import Any, Dict, List, Optional, Sequence, Tuple

from scripts import news_board as nb

__version__ = "1.0.0"
_SLEEP = time.sleep                                     # the wait after a Sheets quota answer

UTC = _dt.timezone.utc
RIYADH = _dt.timezone(_dt.timedelta(hours=3))
TAB = "Call_Outcomes"
WIDTH = 19
MAX_SYMBOLS = 4000                                      # the reader returns at most 5,000 rows
MAX_MISSED = 200

# horizon, archived bars after the entry bar, label
HORIZONS: List[Tuple[str, int, str]] = [("1D", 1, "one day"), ("1W", 5, "one week"), ("1M", 21, "one month"),
                                        ("3M", 63, "one quarter"), ("6M", 126, "half a year"), ("1Y", 252, "one year")]
HZ_ORDER = {h: i for i, (h, _, _) in enumerate(HORIZONS)}
HZ_ORDER["TD"] = len(HORIZONS)
ACTS = ("INVEST", "WATCH", "DO_NOT_INVEST")
ACT_ORDER = {a: i for i, a in enumerate(ACTS)}
ACT_WORD = {"INVEST": "invest", "WATCH": "watch", "DO_NOT_INVEST": "do not invest"}
# the excess over the index, in pp, from which a watch or do-not-invest call is a missed opportunity
MISSED_PP = {"1W": 5.0, "1M": 10.0, "3M": 20.0, "6M": 30.0, "1Y": 40.0, "TD": 20.0}
MISSED_SYMBOL_PP = 20.0                                 # since the first call, never a buy
MIN_CALLS, MIN_DAYS = 30, 10
INDEX = (("US", "SPY"), ("Tadawul", "^TASI.SR"), ("Hong Kong", "^HSI"), ("Europe", "^STOXX"), ("London", "^FTSE"),
         ("Tokyo", "^N225"), ("China", "000300.SS"))


def _out(msg: str) -> None:
    print("[call_outcomes %s] %s" % (__version__, msg), flush=True)


def enabled() -> bool:
    return (os.environ.get("TFB_CALL_OUTCOMES") or "on").strip().lower() not in ("off", "0", "false", "no")


text, num = nb.text, nb.num


# ----------------------------------------------------------------------------- #
# The SQL (one base, four reads)
# ----------------------------------------------------------------------------- #
def sql_base(ds: str) -> str:
    hz = ", ".join("STRUCT('%s' AS hz, %d AS k, %d AS o)" % (h, k, HZ_ORDER[h]) for h, k, _ in HORIZONS)
    idx = " ".join("WHEN '%s' THEN '%s'" % (m, s) for m, s in INDEX)
    idx_in = ", ".join("'%s'" % s for _, s in INDEX + (("", "ACWI"),))
    return """WITH e AS (
  SELECT symbol, market, recorded_date AS d, entry_final_action AS act, bars_symbol, base_bar_date
  FROM `{ds}.v_outcome_engine`
  WHERE entry_final_action IN ('INVEST', 'WATCH', 'DO_NOT_INVEST')
),
calls AS (
  SELECT symbol, d, ANY_VALUE(market) AS market, ANY_VALUE(bars_symbol) AS bsym, MIN(base_bar_date) AS b0,
    ARRAY_AGG(act ORDER BY CASE act WHEN 'INVEST' THEN 0 WHEN 'WATCH' THEN 1 ELSE 2 END LIMIT 1)[OFFSET(0)] AS act
  FROM e GROUP BY symbol, d
),
bars AS (
  SELECT symbol, date, close, basis, ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY date) AS rn,
    COUNT(*) OVER (PARTITION BY symbol) AS last_rn
  FROM (SELECT symbol, date, ANY_VALUE(close) AS close, MAX(basis) AS basis FROM `{ds}.v_bars_clean`
        WHERE close > 0 GROUP BY symbol, date)
),
ix_day AS (
  SELECT symbol, date, COALESCE(adj_close, close) AS px FROM `{ds}.market_series_daily`
  WHERE symbol IN ({idx_in}) AND COALESCE(adj_close, close) > 0
  QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol, date ORDER BY captured_at DESC) = 1
),
ix AS (SELECT symbol, date, px, LEAD(date) OVER (PARTITION BY symbol ORDER BY date) AS next_date FROM ix_day),
c0 AS (
  SELECT c.*, b.close AS p0, b.rn AS rn0, b.last_rn, b.basis AS basis0, CASE c.market {idx} ELSE 'ACWI' END AS idx
  FROM calls AS c JOIN bars AS b ON b.symbol = c.bsym AND b.date = c.b0
),
h AS (SELECT * FROM UNNEST([{hz}, STRUCT('TD' AS hz, -1 AS k, {td} AS o)])),
o AS (
  SELECT c.symbol, c.market, c.d, c.act, c.idx, h.hz, h.o AS hz_order, x.date AS end_date,
    100 * (x.close / c.p0 - 1) AS r, 100 * (SAFE_DIVIDE(i1.px, i0.px) - 1) AS ir
  FROM c0 AS c CROSS JOIN h
  JOIN bars AS x ON x.symbol = c.bsym AND x.rn = IF(h.k < 0, c.last_rn, c.rn0 + h.k) AND x.basis = c.basis0
  LEFT JOIN ix AS i0 ON i0.symbol = c.idx AND i0.date <= c.b0 AND (i0.next_date IS NULL OR i0.next_date > c.b0)
  LEFT JOIN ix AS i1 ON i1.symbol = c.idx AND i1.date <= x.date AND (i1.next_date IS NULL OR i1.next_date > x.date)
  WHERE h.k > 0 OR x.date > c.b0
)
""".format(ds=ds, hz=hz, td=HZ_ORDER["TD"], idx=idx, idx_in=idx_in)


def sql_summary(ds: str) -> str:
    return sql_base(ds) + """SELECT m AS market, hz, ANY_VALUE(hz_order) AS hz_order, act, COUNT(*) AS calls,
  COUNT(DISTINCT symbol) AS names, COUNT(DISTINCT d) AS days, MIN(d) AS first_call, MAX(d) AS last_call,
  MAX(end_date) AS scored_through, ROUND(100 * AVG(IF(r > 0, 1, 0)), 1) AS rose_pct, ROUND(AVG(r), 2) AS mean_pp,
  ROUND(APPROX_QUANTILES(r, 2)[OFFSET(1)], 2) AS median_pp, ROUND(100 * AVG(IF(r >= 10, 1, 0)), 1) AS up10_pct,
  ROUND(100 * AVG(IF(r <= -10, 1, 0)), 1) AS down10_pct, ROUND(AVG(ir), 2) AS index_pp,
  ROUND(AVG(r - ir), 2) AS excess_pp,
  ROUND(100 * SAFE_DIVIDE(COUNTIF(r > ir), COUNTIF(ir IS NOT NULL)), 1) AS beat_pct
FROM o, UNNEST(['ALL', market]) AS m
GROUP BY m, hz, act"""


def sql_periods(ds: str) -> str:
    return sql_base(ds) + """SELECT p.kind, p.period, hz, act, COUNT(*) AS calls, COUNT(DISTINCT symbol) AS names,
  ROUND(100 * AVG(IF(r > 0, 1, 0)), 1) AS rose_pct, ROUND(AVG(r), 2) AS mean_pp, ROUND(AVG(r - ir), 2) AS excess_pp,
  ROUND(100 * SAFE_DIVIDE(COUNTIF(r > ir), COUNTIF(ir IS NOT NULL)), 1) AS beat_pct
FROM o, UNNEST([STRUCT('week' AS kind, FORMAT_DATE('%G-W%V', d) AS period), ('month', FORMAT_DATE('%Y-%m', d)),
  ('quarter', FORMAT_DATE('%Y-Q%Q', d)), ('year', FORMAT_DATE('%Y', d))]) AS p
WHERE hz IN ('1W', '1M', '3M')
GROUP BY p.kind, p.period, hz, act"""


def sql_symbols(ds: str) -> str:
    return sql_base(ds) + """, meta AS (
  SELECT symbol, ANY_VALUE(market) AS market, MIN(d) AS first_call, MAX(d) AS last_call,
    ARRAY_AGG(act ORDER BY d DESC LIMIT 1)[OFFSET(0)] AS last_act,
    COUNTIF(act = 'INVEST') AS invest_days, COUNTIF(act = 'WATCH') AS watch_days,
    COUNTIF(act = 'DO_NOT_INVEST') AS avoid_days, LOGICAL_OR(b0 IS NOT NULL) AS has_bar
  FROM calls GROUP BY symbol
),
s AS (
  SELECT symbol,
    ARRAY_AGG(IF(hz = 'TD', STRUCT(r, ir), NULL) IGNORE NULLS ORDER BY d LIMIT 1)[SAFE_OFFSET(0)] AS since_first,
    ARRAY_AGG(IF(hz = 'TD', STRUCT(r, ir), NULL) IGNORE NULLS ORDER BY d DESC LIMIT 1)[SAFE_OFFSET(0)] AS since_last,
    AVG(IF(hz = '1D', r, NULL)) AS d1, AVG(IF(hz = '1W', r, NULL)) AS w1, AVG(IF(hz = '1M', r, NULL)) AS m1,
    AVG(IF(hz = '3M', r, NULL)) AS m3, AVG(IF(hz = '6M', r, NULL)) AS m6, AVG(IF(hz = '1Y', r, NULL)) AS y1,
    MAX(end_date) AS scored_through
  FROM o GROUP BY symbol
)
SELECT m.symbol, m.market, m.first_call, m.last_call, m.last_act, m.invest_days, m.watch_days, m.avoid_days,
  ROUND(s.since_first.r, 2) AS since_first_pp, ROUND(s.since_first.r - s.since_first.ir, 2) AS since_first_excess_pp,
  ROUND(s.since_last.r, 2) AS since_last_pp, ROUND(s.d1, 2) AS d1_pp, ROUND(s.w1, 2) AS w1_pp,
  ROUND(s.m1, 2) AS m1_pp, ROUND(s.m3, 2) AS m3_pp, ROUND(s.m6, 2) AS m6_pp, ROUND(s.y1, 2) AS y1_pp,
  s.scored_through, m.has_bar
FROM meta AS m LEFT JOIN s USING (symbol)
ORDER BY s.since_first.r DESC NULLS LAST, m.symbol LIMIT %d""" % MAX_SYMBOLS


def sql_missed(ds: str) -> str:
    bar = " ".join("WHEN '%s' THEN %s" % (h, v) for h, v in MISSED_PP.items())
    return sql_base(ds) + """, m AS (
  SELECT symbol, market, d, act, hz, end_date, r, ir, r - ir AS ex, CASE hz {bar} END AS bar
  FROM o WHERE act != 'INVEST' AND ir IS NOT NULL
),
hit AS (SELECT * FROM m WHERE ex >= bar)
SELECT symbol, market, act, d AS call_day, hz, end_date, ROUND(r, 2) AS r_pp, ROUND(ir, 2) AS index_pp,
  ROUND(ex, 2) AS excess_pp, COUNT(*) OVER (PARTITION BY symbol) AS missed_calls
FROM hit
QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY ex DESC, d) = 1
ORDER BY ex DESC LIMIT {lim}""".format(bar=bar, lim=MAX_MISSED)


# ----------------------------------------------------------------------------- #
# The readings (pure)
# ----------------------------------------------------------------------------- #
def reading(r: Dict[str, Any]) -> str:
    """Fixed on 2 Dec 2026, per decision row of section 1."""
    calls, days = num(r.get("calls")) or 0, num(r.get("days")) or 0
    mean, ex, beat = num(r.get("mean_pp")), num(r.get("excess_pp")), num(r.get("beat_pct"))
    if calls < MIN_CALLS or days < MIN_DAYS:
        return "too few calls"
    if ex is None or beat is None:
        return "no index read"
    if text(r.get("act")) == "DO_NOT_INVEST":
        if ex < 0 and beat < 50:
            return "the avoid held: behind its index"
        if ex > 0 and beat >= 50:
            return "the avoid cost: ahead of its index"
        return "the avoid was neutral"
    if ex > 0 and beat >= 50:
        return "beat its index" if (mean or 0) > 0 else "lost money, less than its index"
    return "lost money" if (mean or 0) <= 0 else "made money, behind its index"


def symbol_reading(r: Dict[str, Any]) -> str:
    """Fixed on 2 Dec 2026, per symbol of section 3: the result since the first call against its index."""
    ex = num(r.get("since_first_excess_pp"))
    inv, avoid = num(r.get("invest_days")) or 0, num(r.get("avoid_days")) or 0
    if num(r.get("since_first_pp")) is None:                # called, and no window of it has an end bar
        return "not scored yet" if nb.flag(r.get("has_bar")) else "not scored: no archived bar for its calls"
    if ex is None:
        return "no index read"
    if inv == 0 and ex >= MISSED_SYMBOL_PP:
        return "missed: never a buy, %d pp or more above its index" % MISSED_SYMBOL_PP
    if inv > 0:
        return "a buy call: ahead of its index" if ex >= 0 else "a buy call: behind its index"
    if avoid > 0:
        return "avoided: behind its index (the avoid held)" if ex < 0 else "avoided: ahead of its index"
    return "watched: ahead of its index" if ex >= 0 else "watched: behind its index"


def _key_summary(r: Dict[str, Any], size: Dict[str, float]) -> Tuple:
    m = text(r.get("market"))
    return (0 if m == "ALL" else 1, -size.get(m, 0.0), m, HZ_ORDER.get(text(r.get("hz")), 9),
            ACT_ORDER.get(text(r.get("act")), 9))


def order_summary(rows: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """ALL first, then the markets with the most calls, each by horizon (1D .. 1Y, TD) and decision."""
    size: Dict[str, float] = {}
    for r in rows:
        if text(r.get("hz")) == "TD":
            size[text(r.get("market"))] = size.get(text(r.get("market")), 0.0) + (num(r.get("calls")) or 0.0)
    return sorted(rows, key=lambda r: _key_summary(r, size))


def order_periods(rows: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    kinds = {"year": 0, "quarter": 1, "month": 2, "week": 3}
    return sorted(rows, key=lambda r: (kinds.get(text(r.get("kind")), 9), text(r.get("period")),
                                       HZ_ORDER.get(text(r.get("hz")), 9), ACT_ORDER.get(text(r.get("act")), 9)))


def pick(summary: Sequence[Dict[str, Any]], market: str, hz: str, act: str) -> Optional[Dict[str, Any]]:
    return next((r for r in summary if text(r.get("market")) == market and text(r.get("hz")) == hz
                 and text(r.get("act")) == act), None)


def verdict(summary: Sequence[Dict[str, Any]], symbols: Sequence[Dict[str, Any]],
            missed: Sequence[Dict[str, Any]]) -> List[str]:
    """The page's first lines: the three decisions side by side, all markets and the US, at one month and one
    quarter; how many names were missed; the horizons not measured yet."""
    out: List[str] = []
    for market in ("ALL", "US"):
        for hz in ("1M", "3M"):
            parts = []
            for act in ACTS:
                r = pick(summary, market, hz, act)
                if r and (num(r.get("calls")) or 0) > 0:
                    parts.append("%s rose %s%% (mean %s%%, %s pp against the index, %d calls)" % (
                        ACT_WORD[act], _f(r.get("rose_pct"), 1), _f(r.get("mean_pp")), _f(r.get("excess_pp"), sign=True),
                        int(num(r.get("calls")) or 0)))
            if parts:
                out.append("%s, %s: %s." % ("All markets" if market == "ALL" else market,
                                             dict((h, w) for h, _, w in HORIZONS)[hz], "; ".join(parts)))
    n_missed = sum(1 for s in symbols if symbol_reading(s).startswith("missed"))
    out.append("Missed: %d symbol(s) never called a buy stand %d pp or more above their index since TFB first called "
               "them; %d watch or do-not-invest call(s) beat their index by the section 4 bar." % (
                   n_missed, MISSED_SYMBOL_PP, len(missed)))
    blind = [s for s in symbols if symbol_reading(s) == "not scored: no archived bar for its calls"]
    if blind:
        out.append("Not scored: %d of the %d symbol(s) called have no archived daily bar for any of their calls (%d of "
                   "them were a buy at least once): their result, and any opportunity missed among them, cannot be "
                   "read." % (
                       len(blind), len(symbols), sum(1 for s in blind if (num(s.get("invest_days")) or 0) > 0)))
    seen = {text(r.get("hz")) for r in summary if (num(r.get("calls")) or 0) >= MIN_CALLS}
    waiting = [w for h, _, w in HORIZONS if h not in seen]
    if waiting:
        out.append("Not measured yet (too few calls have reached it): %s. The calls start on 28 Jun 2026, so half a "
                   "year reads from late December 2026 and one year from late June 2027." % ", ".join(waiting))
    return out


def _f(v: Any, nd: int = 2, sign: bool = False) -> str:
    x = num(v)
    if x is None:
        return "-"
    return ("%+.*f" if sign else "%.*f") % (nd, x)


_NUM = re.compile(r"^[+-]?\d+(\.\d+)?([eE][+-]?\d+)?$")


def cell(v: Any) -> Any:
    """A value as the tab keeps it: a number stays a number (a numeric text from BigQuery becomes one); a date or a word
    stays text; nothing is ''."""
    if isinstance(v, bool):
        return text(v)
    if isinstance(v, (int, float)):
        return v
    t = text(v)
    if _NUM.match(t):
        x = float(t)
        return int(x) if x.is_integer() and "." not in t and "e" not in t.lower() else x
    return t


SUM_HEAD = ["Market", "Horizon", "Decision", "Calls", "Names", "Days", "First Call", "Last Call", "Scored Through",
            "Rose %", "Mean %", "Median %", "Up 10%+ %", "Down 10%+ %", "Index %", "Excess pp", "Beat %", "Reading"]
SUM_COLS = ["market", "hz", "act", "calls", "names", "days", "first_call", "last_call", "scored_through", "rose_pct",
            "mean_pp", "median_pp", "up10_pct", "down10_pct", "index_pp", "excess_pp", "beat_pct"]
PER_HEAD = ["Period Kind", "Period", "Horizon", "Decision", "Calls", "Names", "Rose %", "Mean %", "Excess pp", "Beat %"]
PER_COLS = ["kind", "period", "hz", "act", "calls", "names", "rose_pct", "mean_pp", "excess_pp", "beat_pct"]
SYM_HEAD = ["Symbol", "Market", "First Call", "Last Call", "Last Decision", "Invest Days", "Watch Days", "Avoid Days",
            "Since First Call %", "Excess Since First pp", "Since Last Call %", "1D %", "1W %", "1M %", "3M %", "6M %",
            "1Y %", "Scored Through", "Reading"]
SYM_COLS = ["symbol", "market", "first_call", "last_call", "last_act", "invest_days", "watch_days", "avoid_days",
            "since_first_pp", "since_first_excess_pp", "since_last_pp", "d1_pp", "w1_pp", "m1_pp", "m3_pp", "m6_pp",
            "y1_pp", "scored_through"]
MIS_HEAD = ["Symbol", "Market", "Decision", "Call Day", "Horizon", "End Day", "Result %", "Index %", "Excess pp",
            "Missed Calls"]
MIS_COLS = ["symbol", "market", "act", "call_day", "hz", "end_date", "r_pp", "index_pp", "excess_pp", "missed_calls"]


def page_rows(summary: Sequence[Dict[str, Any]], periods: Sequence[Dict[str, Any]], symbols: Sequence[Dict[str, Any]],
              missed: Sequence[Dict[str, Any]], stamp: str) -> List[List[Any]]:
    through = max((text(r.get("scored_through")) for r in summary), default="")
    page: List[List[Any]] = [
        ["CALL OUTCOMES - every decision TFB gave a symbol (invest, watch, do not invest) against what the price did "
         "next. A RECORD OF PAST CALLS: not a decision, not an order."],
        ["Built %s Riyadh | call_outcomes %s | v_outcome_engine and v_bars_clean | scored through %s | %d symbol(s) "
         "called" % (stamp, __version__, through or "-", len(symbols))],
        ["How to read: one call per symbol and day (its strongest decision); the entry is the call's base bar; a horizon "
         "ends 1, 5, 21, 63, 126 or 252 archived bars later, TD at the last bar; a window that would cross a price "
         "jump the archive cannot explain is left out. Close to close, no dividends, no costs. Index: SPY, ^TASI.SR, "
         "^HSI, ^STOXX, ^FTSE, ^N225, 000300.SS, else ACWI, over the same dates. Calls of neighbouring days overlap, "
         "so a row holds far fewer independent results than calls."],
        ["Reading (fixed 2 Dec 2026): 'too few calls' under %d calls or %d days. Invest and watch: 'beat its index' "
         "when the excess is above 0 and half or more beat it. Do not invest: 'the avoid held' when the names lagged "
         "their index (excess below 0, under half beat it), 'the avoid cost' when they led it." % (MIN_CALLS, MIN_DAYS)],
        [""],
        ["VERDICT"],
    ]
    page += [[line] for line in verdict(summary, symbols, missed)]
    page += [[""], ["1. DECISIONS AGAINST WHAT HAPPENED - per market, horizon and decision"], list(SUM_HEAD)]
    for r in order_summary(summary):
        page.append([cell(r.get(c)) for c in SUM_COLS] + [reading(r)])
    page += [[""], ["2. BY WHEN THE CALL WAS MADE - all markets, per year, quarter, month and week of the call"],
             list(PER_HEAD)]
    for r in order_periods(periods):
        page.append([cell(r.get(c)) for c in PER_COLS])
    page += [[""], ["3. EVERY SYMBOL CALLED - the largest result since the first scored call first (at most %d); decisions "
                    "are counted from every call, results from the calls that have an end bar" % MAX_SYMBOLS],
             list(SYM_HEAD)]
    for r in list(symbols)[:MAX_SYMBOLS]:
        page.append([text(r.get("symbol"))] + [cell(r.get(c)) for c in SYM_COLS[1:]] + [symbol_reading(r)])
    page += [[""], ["4. MISSED OPPORTUNITIES - watch and do-not-invest calls that beat their index by %s; one row per "
                    "symbol, the largest excess first (at most %d)" % (
                        ", ".join("%s %g pp" % (h, v) for h, v in MISSED_PP.items()), MAX_MISSED)],
             list(MIS_HEAD)]
    for r in list(missed)[:MAX_MISSED]:
        page.append([text(r.get("symbol"))] + [cell(r.get(c)) for c in MIS_COLS[1:]])   # a symbol is never a number
    page += [[""], ["Source: BigQuery tfb_archive (v_outcome_engine, v_bars_clean, market_series_daily). "
                    "Not investment advice."]]
    return page


# ----------------------------------------------------------------------------- #
# The run
# ----------------------------------------------------------------------------- #
def run_once(dry_run: bool, book=None, session=None, now: Optional[_dt.datetime] = None, query=None) -> int:
    now = now or _dt.datetime.now(UTC)
    if not enabled():
        _out("TFB_CALL_OUTCOMES is off: nothing read, nothing written")
        return 0
    project, dataset = nb._env("TFB_BQ_PROJECT"), nb._env("TFB_BQ_DATASET", "tfb_archive")
    if not nb._ID_RE.match(project) or not nb._ID_RE.match(dataset):
        _out("ERROR: TFB_BQ_PROJECT / TFB_BQ_DATASET missing or malformed; nothing written")
        return 2
    ds, loc = "%s.%s" % (project, dataset), nb._env("TFB_BQ_LOCATION", "US")
    try:
        if query is None:
            from scripts.evidence_board import bq_query as query  # noqa: PLC0415 - one SELECT-only reader
        if session is None:
            from scripts.archive_to_bigquery import make_session  # noqa: PLC0415
            session = make_session()
        summary = query(session, project, loc, sql_summary(ds))
        periods = query(session, project, loc, sql_periods(ds))
        symbols = query(session, project, loc, sql_symbols(ds))
        missed = query(session, project, loc, sql_missed(ds))
    except Exception as e:  # noqa: BLE001 - one tab; a failed query leaves the previous tab in place
        _out("ERROR: %s: %s; nothing written" % (type(e).__name__, text(e)[:300]))
        return 2
    if not summary:
        _out("ERROR: no decision row; the previous tab is left in place")
        return 2
    through = max((text(r.get("scored_through")) for r in summary), default="")
    _out("RECORD %d decision row(s), %d period row(s), %d symbol(s), %d missed; scored through %s" % (
        len(summary), len(periods), len(symbols), len(missed), through or "-"))
    page = page_rows(summary, periods, symbols, missed, now.astimezone(RIYADH).strftime("%Y-%m-%d %H:%M"))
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
    ap = argparse.ArgumentParser(description="TFB Call Outcomes (every decision against what the price did next)")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(list(argv) if argv is not None else None)
    return run_once(a.dry_run, **kw)


if __name__ == "__main__":
    sys.exit(main())
