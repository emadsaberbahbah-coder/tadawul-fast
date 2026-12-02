#!/usr/bin/env python3
"""tests/test_call_outcomes.py - every decision against what the price did next (2 Dec 2026).

  Q1  the four reads: SELECT only, the outcome engine and the clean bars, one call per symbol and day (invest before
      watch before do not invest), the six horizons and TD, the index map, the missed bars
  R1  the fixed readings: a decision row (invest / watch, and the avoid's own words), a symbol row
  P1  the page: the verdict, the four sections in order, the order of each, numbers kept as numbers, the caps
  N1  the run: off / bad dataset / failed query / no decision row write nothing; a dry run writes nothing; a run
      writes the tab; the run log gives counts only
  W1  the workflow, the deployment pin, the CI lane

Synthetic symbols and figures only. Run: pytest -q tests/test_call_outcomes.py
"""
from __future__ import annotations

import datetime as dt
import re
import sys
from copy import deepcopy
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import call_outcomes as co  # noqa: E402
from tests.test_daily_plan import Book, Sheet  # noqa: E402

UTC = dt.timezone.utc
NOW = dt.datetime(2026, 12, 2, 7, 0, tzinfo=UTC)
DS = "project-2e3530e6-2311-4aa3-b36.tfb_archive"


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.delenv("TFB_CALL_OUTCOMES", raising=False)
    monkeypatch.setenv("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36")
    monkeypatch.setenv("TFB_BQ_DATASET", "tfb_archive")


def srow(market, hz, act, calls, days, rose, mean, ex, beat, through="2026-12-01"):
    """A decision row as the REST reader returns it (every value text)."""
    return {"market": market, "hz": hz, "hz_order": str(co.HZ_ORDER[hz]), "act": act, "calls": str(calls),
            "names": "40", "days": str(days), "first_call": "2026-06-28", "last_call": "2026-11-30",
            "scored_through": through, "rose_pct": str(rose), "mean_pp": str(mean), "median_pp": "0.1",
            "up10_pct": "12.5", "down10_pct": "9.0", "index_pp": "-0.4", "excess_pp": None if ex is None else str(ex),
            "beat_pct": None if beat is None else str(beat)}


SUMMARY = [
    srow("US", "1M", "WATCH", 2014, 116, 49.9, -0.02, 0.13, 49.1),
    srow("ALL", "3M", "INVEST", 301, 48, 35.2, -2.34, -1.25, 45.8),
    srow("US", "1M", "INVEST", 488, 88, 49.8, 0.43, 2.03, 58.0),
    srow("Tadawul", "TD", "INVEST", 242, 103, 33.1, -8.61, -3.4, 47.9, "2026-11-30"),
    srow("US", "1M", "DO_NOT_INVEST", 619, 106, 46.2, -0.44, -0.3, 44.6),
    srow("ALL", "1M", "INVEST", 832, 109, 48.7, -0.48, 1.28, 57.7),
    srow("ALL", "1M", "DO_NOT_INVEST", 879, 106, 43.8, -0.74, -0.34, 43.6),
    srow("US", "TD", "INVEST", 712, 113, 33.8, -2.03, 0.25, 40.3, "2026-12-02"),
    srow("ALL", "1M", "WATCH", 4145, 120, 46.5, -0.78, 0.05, 49.9),
    srow("ALL", "6M", "WATCH", 1, 1, 0.0, -5.42, -3.08, 0.0),
    srow("ALL", "1D", "INVEST", 1144, 131, 49.7, -0.01, 0.04, 53.0),
]
PERIODS = [
    {"kind": "week", "period": "2026-W30", "hz": "1M", "act": "INVEST", "calls": "40", "names": "12", "rose_pct": "55",
     "mean_pp": "1.2", "excess_pp": "0.8", "beat_pct": "60"},
    {"kind": "year", "period": "2026", "hz": "1W", "act": "WATCH", "calls": "5439", "names": "869", "rose_pct": "45.2",
     "mean_pp": "-0.44", "excess_pp": "-0.07", "beat_pct": "50.2"},
    {"kind": "month", "period": "2026-07", "hz": "3M", "act": "DO_NOT_INVEST", "calls": "90", "names": "9",
     "rose_pct": "20", "mean_pp": "-7", "excess_pp": "-4", "beat_pct": "30"},
    {"kind": "quarter", "period": "2026-Q3", "hz": "1M", "act": "INVEST", "calls": "500", "names": "150",
     "rose_pct": "52", "mean_pp": "0.5", "excess_pp": "1.1", "beat_pct": "56"},
    {"kind": "year", "period": "2026", "hz": "1W", "act": "INVEST", "calls": "1128", "names": "231", "rose_pct": "49.1",
     "mean_pp": "-0.19", "excess_pp": "0.24", "beat_pct": "55.1"},
]


def sym(symbol, inv, watch, avoid, first, ex, last_act="WATCH"):
    return {"symbol": symbol, "market": "US", "first_call": "2026-07-02", "last_call": "2026-11-20",
            "last_act": last_act, "invest_days": str(inv), "watch_days": str(watch), "avoid_days": str(avoid),
            "since_first_pp": str(first), "since_first_excess_pp": None if ex is None else str(ex),
            "since_last_pp": "1.5", "d1_pp": "0.1", "w1_pp": "0.4", "m1_pp": "2.2", "m3_pp": "6.1", "m6_pp": None,
            "y1_pp": None, "scored_through": "2026-12-01", "has_bar": "true"}


SYMBOLS = [sym("AAA.US", 0, 12, 0, 61.7, 62.3), sym("BBB.US", 4, 3, 0, 20.0, 21.0, "INVEST"),
           sym("CCC.US", 0, 2, 5, 3.0, 4.0, "DO_NOT_INVEST"), sym("DDD.US", 6, 0, 0, -12.0, -10.0, "INVEST"),
           sym("EEE.US", 0, 0, 7, -15.0, -12.0, "DO_NOT_INVEST"), sym("FFF.US", 0, 9, 0, 19.0, 19.99),
           sym("GGG.US", 0, 9, 0, -1.0, None)]
MISSED = [{"symbol": "AAA.US", "market": "US", "act": "WATCH", "call_day": "2026-10-14", "hz": "TD",
           "end_date": "2026-12-01", "r_pp": "63.19", "index_pp": "-3.97", "excess_pp": "67.16", "missed_calls": "5"},
          {"symbol": "HHH.T", "market": "Tokyo", "act": "DO_NOT_INVEST", "call_day": "2026-07-15", "hz": "3M",
           "end_date": "2026-10-15", "r_pp": "27.2", "index_pp": "-5.0", "excess_pp": "32.2", "missed_calls": "1"}]


class _Query:
    def __init__(self, summary=None, error=None):
        self.sql, self.error = [], error
        self.summary = SUMMARY if summary is None else summary

    def __call__(self, session, project, location, sql):
        self.sql.append(sql)
        if self.error:
            raise self.error
        if "UNNEST(['ALL', market])" in sql:
            return deepcopy(self.summary)
        if "FORMAT_DATE('%G-W%V', d)" in sql:
            return deepcopy(PERIODS)
        if ", meta AS (" in sql:
            return deepcopy(SYMBOLS)
        if ", m AS (" in sql:
            return deepcopy(MISSED)
        raise AssertionError("unexpected query")


def page():
    return co.page_rows(SUMMARY, PERIODS, SYMBOLS, MISSED, "2026-12-02 10:00")


def section(p, title_start):
    i = next(n for n, r in enumerate(p) if r and str(r[0]).startswith(title_start))
    body = []
    for r in p[i + 2:]:
        if r == [""]:
            break
        body.append(r)
    return p[i + 1], body


# ----------------------------------------------------------------------------- Q1
def test_q1_the_reads():
    reads = [co.sql_summary(DS), co.sql_periods(DS), co.sql_symbols(DS), co.sql_missed(DS)]
    for sql in reads:
        assert sql.startswith("WITH e AS (")
        assert not re.search(r"\b(INSERT|UPDATE|DELETE|MERGE|CREATE|DROP|ALTER|TRUNCATE)\b", sql)
        assert "`%s.v_outcome_engine`" % DS in sql and "`%s.v_bars_clean`" % DS in sql
        assert "`%s.market_series_daily`" % DS in sql and "performance_log" not in sql   # not the tracker's audit
        assert "WHERE entry_final_action IN ('INVEST', 'WATCH', 'DO_NOT_INVEST')\n)," in sql   # scored or not
        assert "base_bar_date IS NOT NULL" not in sql and "bars_symbol IS NOT NULL" not in sql
        # a window stays inside one price basis of the clean bars (Codex P1 on #1141)
        assert "ANY_VALUE(close) AS close, MAX(basis) AS basis FROM `%s.v_bars_clean`" % DS in sql
        assert "b.basis AS basis0" in sql
        assert "x.rn = IF(h.k < 0, c.last_rn, c.rn0 + h.k) AND x.basis = c.basis0\n" in sql
        # one call per symbol and day, its strongest decision
        assert "GROUP BY symbol, d" in sql and "WHEN 'INVEST' THEN 0 WHEN 'WATCH' THEN 1 ELSE 2" in sql
        for h, k, _ in co.HORIZONS:
            assert "STRUCT('%s' AS hz, %d AS k, %d AS o)" % (h, k, co.HZ_ORDER[h]) in sql
        assert "STRUCT('TD' AS hz, -1 AS k, 6 AS o)" in sql and "IF(h.k < 0, c.last_rn, c.rn0 + h.k)" in sql
        assert "WHERE h.k > 0 OR x.date > c.b0" in sql                       # a call on the last bar has no TD
        for m, s in co.INDEX:
            assert "WHEN '%s' THEN '%s'" % (m, s) in sql
        assert "ELSE 'ACWI' END AS idx" in sql and "'ACWI')" in sql
        assert "WHEN 'US' THEN 'SPY'" in sql and "WHEN 'Tadawul' THEN '^TASI.SR'" in sql   # as v_forecast_record
    assert [h for h, _, _ in co.HORIZONS] == ["1D", "1W", "1M", "3M", "6M", "1Y"]
    assert [k for _, k, _ in co.HORIZONS] == [1, 5, 21, 63, 126, 252]
    assert "GROUP BY m, hz, act" in reads[0] and "UNNEST(['ALL', market]) AS m" in reads[0]
    assert "WHERE hz IN ('1W', '1M', '3M')" in reads[1]
    for kind in ("week", "month", "quarter", "year"):
        assert "'%s'" % kind in reads[1]
    assert reads[2].endswith("ORDER BY s.since_first.r DESC NULLS LAST, m.symbol LIMIT %d" % co.MAX_SYMBOLS)
    # a symbol's decisions come from its calls, its results from the windows that ended (Codex P2 on #1141)
    meta = reads[2][reads[2].index(", meta AS ("):reads[2].index("\ns AS (")]
    assert "FROM calls GROUP BY symbol" in meta and "FROM o" not in meta
    for col in ("MIN(d) AS first_call", "MAX(d) AS last_call", "ARRAY_AGG(act ORDER BY d DESC LIMIT 1)[OFFSET(0)] AS last_act",
                "COUNTIF(act = 'INVEST') AS invest_days", "COUNTIF(act = 'WATCH') AS watch_days",
                "COUNTIF(act = 'DO_NOT_INVEST') AS avoid_days", "LOGICAL_OR(b0 IS NOT NULL) AS has_bar"):
        assert col in meta, col
    res = reads[2][reads[2].index("\ns AS ("):reads[2].index("\nSELECT m.symbol")]
    assert "FROM o GROUP BY symbol" in res and "invest_days" not in res and "last_act" not in res
    assert "FROM meta AS m LEFT JOIN s USING (symbol)" in reads[2]
    assert "m.last_act, m.invest_days, m.watch_days, m.avoid_days" in reads[2] and "s.scored_through, m.has_bar\n" in reads[2]
    assert co.MAX_SYMBOLS == 4000                                   # under the reader's 5,000 rows
    for other in (reads[0], reads[1], reads[3]):
        assert "meta AS (" not in other
    assert reads[3].endswith("LIMIT %d" % co.MAX_MISSED) and "act != 'INVEST'" in reads[3]
    assert "WHEN '1W' THEN 5.0 WHEN '1M' THEN 10.0 WHEN '3M' THEN 20.0 WHEN '6M' THEN 30.0 WHEN '1Y' THEN 40.0 " \
           "WHEN 'TD' THEN 20.0 END AS bar" in reads[3]
    assert "WHERE ex >= bar" in reads[3] and "PARTITION BY symbol ORDER BY ex DESC, d) = 1" in reads[3]


# ----------------------------------------------------------------------------- R1
def test_r1_the_readings():
    r = co.reading
    assert r(srow("US", "1M", "INVEST", 29, 50, 60, 1, 2, 60)) == "too few calls"
    assert r(srow("US", "1M", "INVEST", 30, 9, 60, 1, 2, 60)) == "too few calls"
    assert r(srow("US", "1M", "INVEST", 30, 10, 60, 1, 2, 60)) == "beat its index"
    assert r(srow("US", "1M", "INVEST", 30, 10, 60, 1, 2, 50)) == "beat its index"
    assert r(srow("US", "1M", "INVEST", 30, 10, 60, -1, 2, 60)) == "lost money, less than its index"
    assert r(srow("US", "1M", "WATCH", 30, 10, 60, 1, 0, 60)) == "made money, behind its index"
    assert r(srow("US", "1M", "WATCH", 30, 10, 60, 1, 2, 49.9)) == "made money, behind its index"
    assert r(srow("US", "1M", "INVEST", 30, 10, 40, 0, -1, 40)) == "lost money"
    assert r(srow("US", "1M", "INVEST", 30, 10, 40, 1, None, 40)) == "no index read"
    assert r(srow("US", "1M", "INVEST", 30, 10, 40, 1, 1, None)) == "no index read"
    # the avoid reads its own words
    assert r(srow("US", "3M", "DO_NOT_INVEST", 151, 47, 25, -6.95, -6.47, 30.5)) == "the avoid held: behind its index"
    assert r(srow("US", "3M", "DO_NOT_INVEST", 151, 47, 60, 3, 2, 55)) == "the avoid cost: ahead of its index"
    assert r(srow("US", "3M", "DO_NOT_INVEST", 151, 47, 60, 3, 2, 45)) == "the avoid was neutral"
    assert r(srow("US", "3M", "DO_NOT_INVEST", 151, 47, 60, 3, -2, 55)) == "the avoid was neutral"
    assert r(srow("US", "3M", "DO_NOT_INVEST", 151, 47, 60, 3, 0, 50)) == "the avoid was neutral"
    assert r(srow("US", "3M", "DO_NOT_INVEST", 151, 47, 40, -3, -2, 50)) == "the avoid was neutral"   # half beat it
    assert r(srow("US", "3M", "DO_NOT_INVEST", 20, 47, 60, 3, 2, 55)) == "too few calls"
    s = co.symbol_reading
    assert s(SYMBOLS[0]) == "missed: never a buy, 20 pp or more above its index"
    assert s(sym("X", 0, 1, 0, 30, 20.0)) == "missed: never a buy, 20 pp or more above its index"     # at the bar
    assert s(SYMBOLS[5]) == "watched: ahead of its index"                                            # 19.99
    assert s(SYMBOLS[1]) == "a buy call: ahead of its index" and s(SYMBOLS[3]) == "a buy call: behind its index"
    assert s(sym("X", 1, 0, 0, 30, 25)) == "a buy call: ahead of its index"         # once a buy, never "missed"
    assert s(sym("X", 1, 0, 0, 0, 0)) == "a buy call: ahead of its index"
    assert s(SYMBOLS[2]) == "avoided: ahead of its index" and s(SYMBOLS[4]) == "avoided: behind its index (the avoid held)"
    assert s(sym("X", 0, 0, 2, 25, 25)) == "missed: never a buy, 20 pp or more above its index"
    assert s(sym("X", 0, 3, 0, -2, -1)) == "watched: behind its index"
    assert s(sym("X", 0, 3, 0, 0, 0)) == "watched: ahead of its index"
    assert s(SYMBOLS[6]) == "no index read"
    # a name called and not scored yet: its decisions are known, its result is not
    fresh = dict(sym("X", 1, 2, 0, 0, 0, "INVEST"), since_first_pp=None, since_first_excess_pp=None)
    assert s(fresh) == "not scored yet"
    assert s(dict(sym("X", 0, 2, 0, 0, 0), since_first_pp=None, since_first_excess_pp="25")) == "not scored yet"
    # ... and a name the bar archive does not hold says so
    for raw in ("false", False, None, ""):
        assert s(dict(fresh, has_bar=raw)) == "not scored: no archived bar for its calls", raw
    assert s(dict(fresh, has_bar=True)) == "not scored yet"
    assert s(dict(sym("X", 0, 1, 0, 30, 25), has_bar="false")).startswith("missed")    # a result wins over the flag


# ----------------------------------------------------------------------------- P1
def test_p1_the_page():
    p = page()
    assert p[0][0].startswith("CALL OUTCOMES - every decision TFB gave a symbol")
    assert "a window that would cross a price jump the archive cannot explain is left out" in p[2][0]
    assert "call_outcomes 1.0.0" in p[1][0] and "scored through 2026-12-02" in p[1][0] and "7 symbol(s) called" in p[1][0]
    v = [r[0] for r in p[p.index(["VERDICT"]) + 1:p.index(["VERDICT"]) + 7]]
    assert v[0] == ("All markets, one month: invest rose 48.7% (mean -0.48%, +1.28 pp against the index, 832 calls); "
                    "watch rose 46.5% (mean -0.78%, +0.05 pp against the index, 4145 calls); do not invest rose 43.8% "
                    "(mean -0.74%, -0.34 pp against the index, 879 calls).")
    assert v[1] == "All markets, one quarter: invest rose 35.2% (mean -2.34%, -1.25 pp against the index, 301 calls)."
    assert v[2].startswith("US, one month: invest rose 49.8% (mean 0.43%, +2.03 pp") and "do not invest rose 46.2%" in v[2]
    assert v[3].startswith("Missed: 1 symbol(s) never called a buy stand 20 pp or more above their index") \
        and "2 watch or do-not-invest call(s)" in v[3]
    assert v[4].startswith("Not measured yet (too few calls have reached it): one week, half a year, one year. The "
                           "calls start")
    # the four sections, in order
    titles = [r[0] for r in p if r and str(r[0])[:2] in ("1.", "2.", "3.", "4.")]
    assert [t[:2] for t in titles] == ["1.", "2.", "3.", "4."]
    head, body = section(p, "1. DECISIONS")
    assert head == co.SUM_HEAD + [] and len(head) == len(co.SUM_COLS) + 1 <= co.WIDTH
    assert [(r[0], r[1], r[2]) for r in body] == [
        ("ALL", "1D", "INVEST"), ("ALL", "1M", "INVEST"), ("ALL", "1M", "WATCH"), ("ALL", "1M", "DO_NOT_INVEST"),
        ("ALL", "3M", "INVEST"), ("ALL", "6M", "WATCH"),
        ("US", "1M", "INVEST"), ("US", "1M", "WATCH"), ("US", "1M", "DO_NOT_INVEST"), ("US", "TD", "INVEST"),
        ("Tadawul", "TD", "INVEST")]                          # ALL, then the market with the most calls to date
    us = body[6]
    assert us[3] == 488 and type(us[3]) is int and us[10] == 0.43 and us[15] == 2.03 and us[-1] == "beat its index"
    assert body[5][-1] == "too few calls" and body[8][-1] == "the avoid held: behind its index"
    head, body = section(p, "2. BY WHEN")
    assert head == co.PER_HEAD
    assert [(r[0], r[1], r[2], r[3]) for r in body] == [
        ("year", 2026, "1W", "INVEST"), ("year", 2026, "1W", "WATCH"), ("quarter", "2026-Q3", "1M", "INVEST"),
        ("month", "2026-07", "3M", "DO_NOT_INVEST"), ("week", "2026-W30", "1M", "INVEST")]
    head, body = section(p, "3. EVERY SYMBOL")
    assert head == co.SYM_HEAD and len(head) == co.WIDTH
    assert [r[0] for r in body] == [s["symbol"] for s in SYMBOLS]                      # the reader's order is kept
    assert body[0][8] == 61.7 and body[0][15] == "" and body[0][-1].startswith("missed")
    head, body = section(p, "4. MISSED")
    assert head == co.MIS_HEAD and [r[0] for r in body] == ["AAA.US", "HHH.T"] and body[0][8] == 67.16
    assert "1W 5 pp, 1M 10 pp, 3M 20 pp, 6M 30 pp, 1Y 40 pp, TD 20 pp" in p[p.index(head) - 1][0]
    assert p[-1][0].endswith("Not investment advice.")
    assert all(len(r) <= co.WIDTH for r in p)
    # numbers stay numbers, dates and words stay text
    assert [co.cell(v) for v in ("12", "-0.48", "1e3", "2026-12-01", "2026-W30", "INVEST", None, "", 7, 1.5, True)] == [
        12, -0.48, 1000.0, "2026-12-01", "2026-W30", "INVEST", "", "", 7, 1.5, "True"]
    # the markets are ordered by their calls to date (TD), not by any one horizon
    two = [srow("US", "1M", "INVEST", 900, 50, 50, 1, 1, 50), srow("US", "TD", "INVEST", 100, 50, 50, 1, 1, 50),
           srow("Tadawul", "1M", "INVEST", 10, 50, 50, 1, 1, 50), srow("Tadawul", "TD", "INVEST", 500, 50, 50, 1, 1, 50)]
    assert [r["market"] for r in co.order_summary(two)] == ["Tadawul", "Tadawul", "US", "US"]
    # a name with calls and no ended window keeps its row, with empty results
    new = dict(sym("NEW.US", 1, 0, 0, 0, 0, "INVEST"), since_first_pp=None, since_first_excess_pp=None,
               since_last_pp=None, d1_pp=None, w1_pp=None, m1_pp=None, m3_pp=None, scored_through=None)
    row = section(co.page_rows(SUMMARY, PERIODS, [new], [], "x"), "3. EVERY SYMBOL")[1][0]
    assert row[:8] == ["NEW.US", "US", "2026-07-02", "2026-11-20", "INVEST", 1, 0, 0]
    assert row[8:18] == [""] * 10 and row[-1] == "not scored yet"
    assert co.verdict(SUMMARY, [new], [])[3].startswith("Missed: 0 symbol(s)")
    assert not any(v.startswith("Not scored:") for v in co.verdict(SUMMARY, [new], []))
    # the names the archive does not hold are counted in the verdict
    dark = [dict(new, symbol="D%d.US" % i, has_bar="false", invest_days=str(1 if i == 0 else 0)) for i in range(3)]
    assert co.verdict(SUMMARY, SYMBOLS + dark + [new], [])[4] == (
        "Not scored: 3 of the 11 symbol(s) called have no archived daily bar for any of their calls (1 of them were "
        "a buy at least once): their result, and any opportunity missed among them, cannot be read.")
    # a symbol made of digits stays text in both tables
    digits = co.page_rows(SUMMARY, PERIODS, [sym("600519", 0, 1, 0, 1, 1)], [dict(MISSED[0], symbol="2330")], "x")
    assert section(digits, "3. EVERY SYMBOL")[1][0][0] == "600519" and section(digits, "4. MISSED")[1][0][0] == "2330"
    # the caps
    many = [sym("S%04d.US" % i, 0, 1, 0, 1, 1) for i in range(co.MAX_SYMBOLS + 5)]
    lots = MISSED * (co.MAX_MISSED // 2 + 3)
    big = co.page_rows(SUMMARY, PERIODS, many, lots, "x")
    assert len(section(big, "3. EVERY SYMBOL")[1]) == co.MAX_SYMBOLS
    assert len(section(big, "4. MISSED")[1]) == co.MAX_MISSED
    # every horizon measured: no "not measured" line
    full = [srow("ALL", h, "INVEST", 40, 12, 50, 1, 1, 50) for h, _, _ in co.HORIZONS]
    assert not any(line.startswith("Not measured") for line in co.verdict(full, [], []))
    assert co.verdict([], [], [])[-1].startswith("Not measured yet (too few calls have reached it): one day, one week")


# ----------------------------------------------------------------------------- N1
def test_n1_the_run(monkeypatch, capsys):
    q = _Query()
    monkeypatch.setenv("TFB_CALL_OUTCOMES", "off")
    assert co.run_once(False, book=Book({}), session=object(), query=q) == 0 and q.sql == []
    monkeypatch.setenv("TFB_CALL_OUTCOMES", "on")
    monkeypatch.setenv("TFB_BQ_DATASET", "bad`; DROP")
    assert co.run_once(False, book=Book({}), session=object(), query=q) == 2 and q.sql == []
    monkeypatch.setenv("TFB_BQ_DATASET", "tfb_archive")
    b = Book({"Call_Outcomes": Sheet([["old"]])})
    assert co.run_once(False, book=b, session=object(), query=_Query(error=RuntimeError("HTTP 403"))) == 2
    assert co.run_once(False, book=b, session=object(), query=_Query(summary=[])) == 2
    assert b.tabs["Call_Outcomes"].values == [["old"]]
    out = capsys.readouterr().out
    assert "is off: nothing read" in out and "malformed" in out and "RuntimeError: HTTP 403; nothing written" in out
    assert "no decision row; the previous tab is left in place" in out
    # a dry run reads the four and writes nothing
    q = _Query()
    assert co.run_once(True, book=b, session=object(), query=q, now=NOW) == 0 and b.tabs["Call_Outcomes"].values == [["old"]]
    assert q.sql == [co.sql_summary(DS), co.sql_periods(DS), co.sql_symbols(DS), co.sql_missed(DS)]
    assert co.run_once(False, book=b, session=object(), query=_Query(), now=NOW) == 0
    got = b.tabs["Call_Outcomes"].values
    assert got[0][0].startswith("CALL OUTCOMES") and "Built 2026-12-02 10:00 Riyadh" in got[1][0]
    cut = [[c for c in r if c != ""] for r in got]
    assert co.SUM_HEAD in cut and co.SYM_HEAD in cut and co.MIS_HEAD in cut
    out = capsys.readouterr().out
    assert "RECORD 11 decision row(s), 5 period row(s), 7 symbol(s), 2 missed; scored through 2026-12-02" in out
    assert "wrote the Call_Outcomes tab (" in out
    for s in [r["symbol"] for r in SYMBOLS + MISSED]:                     # the run log names no symbol
        assert s not in out


def test_n1_main_parses_dry_run(monkeypatch):
    seen = {}
    monkeypatch.setattr(co, "run_once", lambda dry, **kw: seen.setdefault("dry", dry) and 0)
    co.main(["--dry-run"])
    assert seen["dry"] is True


# ----------------------------------------------------------------------------- W1
def test_w1_workflow_pin_and_lane():
    wf = yaml.safe_load((ROOT / ".github/workflows/call_outcomes.yml").read_text(encoding="utf-8"))
    on = wf.get(True) or wf.get("on")
    assert on["workflow_run"]["workflows"] == ["🔬 BigQuery Symbol Deep Data", "🌍 BigQuery Market Series"]
    assert on["workflow_run"]["branches"] == ["main"] and "workflow_dispatch" in on
    assert wf["permissions"] == {"contents": "read"}
    job = wf["jobs"]["outcomes"]
    assert "github.event.workflow_run.conclusion == 'success'" in job["if"]
    env = {}
    for step in job["steps"]:
        env.update(step.get("env") or {})
    assert env["TFB_CALL_OUTCOMES"] == "${{ vars.TFB_CALL_OUTCOMES || 'on' }}"
    assert env["TFB_BQ_DATASET"] == "${{ vars.TFB_BQ_DATASET || 'tfb_archive' }}"
    assert any("python scripts/call_outcomes.py" in (s.get("run") or "") for s in job["steps"])
    manifest = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("call_outcomes", "%s", "call outcomes")' % co.__version__ in manifest
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_daily_plan_v1220_reentry_test.py \\\n            tests/test_call_outcomes.py \\\n" in ci
