"""tests/test_selection_scenarios.py - recipes of choosing names, by market and kind of month (4 Dec 2026).

  Q1  the three reads: SELECT only, from the daily closes; the measures, the month ends, the forward month, the
      recipes, the sector thirds, today's day
  P1  the parses, the record, the learned recipe and the sector reads
  G1  the page
  N1  the run: off / bad dataset / a failed read / a dry run / a run / a failed write; the log gives counts only
  Y1  the workflow, the deployment pin, the CI lane

Synthetic figures only. Run: pytest -q tests/test_selection_scenarios.py
"""
from __future__ import annotations

import datetime as dt
import re
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import selection_scenarios as ss  # noqa: E402
from tests.test_daily_plan import Book, Sheet  # noqa: E402

PROJECT = "p-1"
DS = "%s.tfb_archive" % PROJECT
WRITES = re.compile(r"\b(INSERT|UPDATE|DELETE|MERGE|CREATE|DROP|ALTER|TRUNCATE)\b", re.I)
D = dt.date.fromisoformat


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.setenv("TFB_BQ_PROJECT", PROJECT)
    monkeypatch.setenv("TFB_BQ_DATASET", "tfb_archive")
    monkeypatch.delenv("TFB_BQ_LOCATION", raising=False)
    monkeypatch.setenv("TFB_SELECTION_SCENARIOS", "on")


# ----------------------------------------------------------------------------- Q1
def test_q1_the_reads():
    f = ss._features(DS)
    assert f.startswith("b AS (SELECT symbol, date, ARRAY_AGG(COALESCE(adj_close, close) ORDER BY captured_at DESC "
                        "LIMIT 1)[OFFSET(0)] AS px FROM `%s.symbol_bars_daily` WHERE (ENDS_WITH(symbol, '.US') OR "
                        "ENDS_WITH(symbol, '.SR')) AND close > 0 GROUP BY symbol, date), " % DS)
    mk = "CASE WHEN ENDS_WITH(symbol, '.US') THEN 'US' WHEN ENDS_WITH(symbol, '.SR') THEN 'SA' END"
    assert ("c AS (SELECT *, %s AS mk, SAFE_DIVIDE(px, LAG(px) OVER (PARTITION BY symbol ORDER BY date)) - 1 AS r1, "
            "COUNT(*) OVER (PARTITION BY %s, date) AS n FROM b)" % (mk, mk)) in f
    for part in ("LAG(px, 21) OVER w AS p21", "LAG(px, 126) OVER w AS p126",
                 "MAX(px) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN 125 PRECEDING AND CURRENT ROW) AS hi126",
                 "AVG(px) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN 99 PRECEDING AND CURRENT ROW) AS ma100",
                 "STDDEV(r1) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN 59 PRECEDING AND CURRENT ROW) AS sd60",
                 "COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN 126 PRECEDING AND CURRENT ROW) AS nobs"):
        assert part in f, part
    m = ss.sql_months(DS)
    assert m.startswith("WITH " + f + ", ") and not WRITES.search(m)
    # a month end: the last day of the month with a full market; a name: a full window; the next month end 25-40
    # days on (the running month is never scored)
    # (Codex on #1166: the running month - the month of the latest close - has no month end)
    assert ("me AS (SELECT mk, MAX(date) AS d FROM (SELECT DISTINCT mk, date, n FROM c) WHERE n >= CASE mk WHEN 'US' "
            "THEN 300 WHEN 'SA' THEN 150 END GROUP BY mk, DATE_TRUNC(date, MONTH) HAVING DATE_TRUNC(MAX(date), MONTH) < "
            "(SELECT DATE_TRUNC(MAX(date), MONTH) FROM c))") in m
    assert "WHERE nobs = 127 AND p126 > 0 AND p21 > 0" in m
    assert ("q AS (SELECT p.*, LEAD(px) OVER (PARTITION BY symbol ORDER BY date) AS pn, LEAD(date) OVER (PARTITION BY "
            "symbol ORDER BY date) AS dn FROM p), x AS (") in m
    # the measures: momentum skips the last month; percentiles within the market and day over EVERY name with a
    # full window - the next month only sets fwd, never who is ranked (Codex on #1166); the market's average
    assert ("x AS (SELECT mk, symbol, date, IF(DATE_DIFF(dn, date, DAY) BETWEEN 25 AND 40 AND pn / px BETWEEN 1 / 3 AND "
            "3, pn / px - 1, NULL) AS fwd, p21 / p126 - 1 AS mom6, px / p21 - 1 AS mom1, px / hi126 AS hi, px / ma100 "
            "AS tr, sd60 FROM q)") in m
    assert "WHERE DATE_DIFF" not in m and "pn / px BETWEEN 1 / 3 AND 3)" not in m
    assert "sec AS (SELECT symbol, ANY_VALUE(sector) AS sector FROM `%s.snap_universe_latest`" % DS in m
    for k, col in (("k_mom6", "mom6"), ("k_hi", "hi"), ("k_tr", "tr"), ("k_vol", "sd60")):
        assert "PERCENT_RANK() OVER (PARTITION BY mk, date ORDER BY %s) AS %s" % (col, k) in m
    assert "AVG(fwd) OVER (PARTITION BY mk, date) AS ew" in m
    assert ("st AS (SELECT mk, date, 100 * ANY_VALUE(ew) AS ewp, COUNTIF(tr > 1) / COUNT(*) AS br FROM z GROUP BY mk, "
            "date HAVING COUNT(fwd) > 0)") in m
    assert "AS ok)]) WHERE ok AND fwd IS NOT NULL) SELECT st.mk" in m
    assert ("STRUCT('defensive' AS rc, k_hi >= 2/3 AND k_vol < 1/3 AS ok), STRUCT('leader' AS rc, k_mom6 >= 2/3 AND "
            "k_hi >= 2/3 AS ok), STRUCT('mom_vol' AS rc, k_mom6 >= 2/3 AND k_vol >= 2/3 AS ok), STRUCT('pullback' AS rc, "
            "k_mom6 >= 2/3 AND k_hi < 1/3 AS ok), STRUCT('risk_on' AS rc, k_tr >= 2/3 AND k_vol >= 2/3 AS ok), "
            "STRUCT('low_vol' AS rc, k_vol < 1/3 AS ok)") in m
    assert "r AS (SELECT mk, date, rc, 100 * (fwd - ew) AS ex FROM z, UNNEST([" in m
    assert m.endswith("SELECT st.mk, CAST(st.date AS STRING) AS d, st.ewp AS ew, st.br, r.rc AS recipe, AVG(r.ex) AS ex, "
                      "COUNT(r.ex) AS n FROM st LEFT JOIN r USING (mk, date) GROUP BY st.mk, st.date, st.ewp, st.br, "
                      "r.rc ORDER BY st.mk, d, recipe")
    s = ss.sql_sectors(DS)
    assert s.startswith(m[:m.index(", st AS (")]) and not WRITES.search(s)
    assert ("u AS (SELECT mk, sector, date, fac, 100 * (fwd - ew) AS ex, PERCENT_RANK() OVER (PARTITION BY mk, sector, "
            "date, fac ORDER BY v) AS k, COUNT(*) OVER (PARTITION BY mk, sector, date, fac) AS ns FROM z, UNNEST([STRUCT("
            "'mom6' AS fac, mom6 AS v), STRUCT('trend' AS fac, tr AS v), STRUCT('near_high' AS fac, hi AS v), STRUCT("
            "'vol' AS fac, sd60 AS v), STRUCT('mom1' AS fac, mom1 AS v)]) WHERE sector != '(none)')") in s
    assert s.endswith("SELECT mk, sector, CAST(date AS STRING) AS d, fac, AVG(IF(k >= 2/3, ex, NULL)) AS hi, "
                      "AVG(IF(k < 1/3, ex, NULL)) AS lo, AVG(ex) AS al, ANY_VALUE(ns) AS ns FROM u WHERE ns >= 12 "
                      "GROUP BY mk, sector, date, fac HAVING COUNT(ex) > 0 ORDER BY mk, sector, d, fac")
    t = ss.sql_today(DS)
    assert t.startswith("WITH " + f + ", ") and not WRITES.search(t)
    assert ("lt AS (SELECT mk, MAX(date) AS d FROM (SELECT DISTINCT mk, date, n FROM c) WHERE n >= CASE mk WHEN 'US' "
            "THEN 300 WHEN 'SA' THEN 150 END GROUP BY mk)") in t
    assert "t AS (SELECT f.* FROM f JOIN lt ON lt.mk = f.mk AND lt.d = f.date WHERE nobs = 127 AND p126 > 0 AND p21 > 0)" in t
    assert "x AS (SELECT mk, symbol, date, CAST(NULL AS FLOAT64) AS fwd, p21 / p126 - 1 AS mom6" in t and "FROM t)" in t
    assert ("br AS (SELECT mk, COUNTIF(tr > 1) / COUNT(*) AS br, COUNT(*) AS names FROM z GROUP BY mk) SELECT z.mk, "
            "CAST(z.date AS STRING) AS d, symbol, sector, 100 * mom6 AS mom6, 100 * (hi - 1) AS off_high, 100 * (tr - 1) "
            "AS vs_avg, 100 * sd60 * SQRT(252) AS vol, br.br, br.names, k_hi >= 2/3 AND k_vol < 1/3 AS defensive, ") in t
    assert t.endswith("WHERE (k_hi >= 2/3 AND k_vol < 1/3) OR (k_mom6 >= 2/3 AND k_hi >= 2/3) OR (k_mom6 >= 2/3 AND "
                      "k_vol >= 2/3) OR (k_mom6 >= 2/3 AND k_hi < 1/3) OR (k_tr >= 2/3 AND k_vol >= 2/3) OR (k_vol < 1/3) "
                      "ORDER BY z.mk, mom6 DESC, symbol")
    assert ss.MIXES == {"US": ("pullback", "mom_vol"), "SA": ("defensive", "leader", "mom_vol")}
    assert all(k in {r for r, _, _ in ss.RECIPES} for mix in ss.MIXES.values() for k in mix)


# ----------------------------------------------------------------------------- P1
def mrow(mk, d, ew, br, rc, ex, n=10):
    return {"mk": mk, "d": d, "ew": str(ew), "br": str(br), "recipe": rc, "ex": None if ex is None else str(ex),
            "n": str(n)}


def months_fixture():
    """Eight US months: risk_on led the first six and lost the last two; the mix (pullback + mom_vol) held. One
    Saudi month. Rows that are not months or picks."""
    rows = []
    us = [("2026-01-30", 3.0, 0.7, {"risk_on": 4.0, "pullback": 1.0, "mom_vol": 2.0, "defensive": -2.0}),
          ("2026-02-27", -3.0, 0.7, {"risk_on": 3.0, "pullback": 0.5, "mom_vol": -1.0, "defensive": 1.0}),
          ("2026-03-31", 8.0, 0.5, {"risk_on": 5.0, "pullback": 2.0, "mom_vol": 3.0, "defensive": -5.0}),
          ("2026-04-30", 1.0, 0.7, {"risk_on": 2.0, "pullback": -1.0, "mom_vol": 0.0, "defensive": -1.0}),
          ("2026-05-29", 1.5, 0.6, {"risk_on": 1.0, "pullback": 1.0, "mom_vol": 1.0, "defensive": 0.0}),
          ("2026-06-30", 0.5, 0.6, {"risk_on": 1.0, "pullback": 0.0, "mom_vol": 0.0, "defensive": 0.0}),
          ("2026-07-31", 2.5, 0.7, {"risk_on": -6.0, "pullback": 3.0, "mom_vol": 1.0, "defensive": -1.0}),
          ("2026-08-31", -4.0, 0.6, {"risk_on": -2.0, "mom_vol": 2.0, "defensive": 1.0})]
    for d, ew, br, recs in us:
        for rc, ex in recs.items():
            rows.append(mrow("US", d, ew, br, rc, ex))
    rows += [mrow("SA", "2026-01-29", -8.0, 0.3, "defensive", 5.0), mrow("SA", "2026-01-29", -8.0, 0.3, None, None, 0),
             mrow("XX", "2026-01-29", 1, 1, "defensive", 1), mrow("US", "bad", 1, 1, "defensive", 1),
             {"mk": "US", "d": "2026-09-30", "ew": "1", "br": None, "recipe": "defensive", "ex": "1", "n": "3"},
             {"mk": "US", "d": "2026-09-30", "ew": None, "br": "0.5", "recipe": "defensive", "ex": "1", "n": "3"},
             mrow("US", "2026-01-30", 3.0, 0.7, "ghost", 9.0), mrow("US", "2026-01-30", 3.0, 0.7, "leader", 9.0, 0)]
    return rows


def test_p1_the_months_and_the_record():
    got = ss.parse_months(months_fixture())
    assert sorted(got) == ["SA", "US"] and len(got["US"]) == 8 and len(got["SA"]) == 1
    jan = got["US"][0]
    assert jan["d"] == D("2026-01-30") and jan["ew"] == 3.0 and jan["br"] == 0.7
    assert jan["rec"] == {"risk_on": (4.0, 10), "pullback": (1.0, 10), "mom_vol": (2.0, 10), "defensive": (-2.0, 10)}
    assert got["SA"][0]["rec"] == {"defensive": (5.0, 10)}          # a month with no pick keeps its month
    assert ss.parse_months(None) == {}
    assert ss.mix_result(jan, ("pullback", "mom_vol")) == 1.5
    assert ss.mix_result(got["US"][7], ("pullback", "mom_vol")) == 2.0   # a recipe with no pick is left out
    assert ss.mix_result(got["SA"][0], ("leader",)) is None
    assert [ss.regime(x) for x in (2.01, 2.0, 0.0, -2.0, -2.01)] == ["rising", "flat", "flat", "flat", "falling"]
    rc = ss.record(got["US"], ss.MIXES["US"])
    mix = [1.5, -0.25, 2.5, -0.5, 1.0, 0.0, 2.0, 2.0]
    assert rc["all"] == {"months": 8, "avg": pytest.approx(sum(mix) / 8), "ahead": 5}
    assert rc["rising"] == {"months": 3, "avg": pytest.approx((1.5 + 2.5 + 2.0) / 3), "ahead": 3}
    assert rc["falling"] == {"months": 2, "avg": pytest.approx(0.875), "ahead": 1}
    assert rc["flat"]["months"] == 3 and rc["flat"]["ahead"] == 1
    assert rc["last"]["months"] == 8                                  # fewer than LAST months: all of them
    short = ss.record(got["US"] * 2, ("risk_on",))
    assert short["all"]["months"] == 16 and short["last"]["months"] == ss.LAST == 12
    assert short["last"]["avg"] == pytest.approx((2 * (4 + 3 + 5 + 2 + 1 + 1 - 6 - 2) - (4 + 3 + 5 + 2)) / 12)
    empty = ss.record([], ("risk_on",))
    assert empty["all"] == {"months": 0, "avg": None, "ahead": 0}
    # the learned recipe: from the 7th month on, the best average of the months before; here risk_on led the first
    # six months, then lost (-6, then -2): learning chose it twice, the mix held
    wf = ss.walk_forward(got["US"], ss.MIXES["US"])
    assert wf["learned"] == {"months": 2, "avg": pytest.approx(-4.0), "ahead": 0}
    assert wf["mix"] == {"months": 2, "avg": pytest.approx(2.0), "ahead": 2} and wf["picks"] == [("risk_on", 2)]
    # a chosen recipe with no pick that month holds cash: 0 %, which is minus the market's month against the market;
    # so does a mix with none (Codex on #1166): month 7 (+2.5 %) the mix has none, month 8 (-4 %) nothing at all
    blank = [dict(m, rec={k: v for k, v in m["rec"].items() if k == "risk_on" or i < 6}) for i, m in
             enumerate(got["US"])]
    blank[7] = dict(blank[7], rec={})
    wf2 = ss.walk_forward(blank, ss.MIXES["US"])
    assert wf2["learned"]["months"] == 2 and wf2["learned"]["avg"] == pytest.approx((-6.0 + 4.0) / 2)
    assert wf2["mix"]["avg"] == pytest.approx((-2.5 + 4.0) / 2)
    assert ss.walk_forward(got["US"][:6], ss.MIXES["US"])["learned"]["months"] == 0
    # ties go to the first in RECIPES
    tie = [{"d": D("2026-01-%02d" % (i + 1)), "ew": 0, "br": 0.5, "rec": {"leader": (1.0, 5), "defensive": (1.0, 5)}}
           for i in range(7)]
    assert ss.walk_forward(tie, ("leader",))["picks"] == [("defensive", 1)]
    # nothing to learn from
    none = [{"d": D("2026-01-%02d" % (i + 1)), "ew": 0, "br": 0.5, "rec": {}} for i in range(8)]
    assert ss.walk_forward(none, ("leader",))["learned"]["months"] == 0


def srow(mk, sec, d, fac, hi, lo, al, ns=20):
    return {"mk": mk, "sector": sec, "d": d, "fac": fac, "hi": None if hi is None else str(hi), "lo": str(lo),
            "al": str(al), "ns": str(ns)}


def sectors_fixture():
    """Two US sectors over eight months: in Tech the top third of mom6 led the first six months, then the bottom
    third; in Energy high volatility led every month. One Saudi sector."""
    rows = []
    for i in range(8):
        d = "2026-%02d-28" % (i + 1)
        flip = i >= 6
        rows += [srow("US", "Tech", d, "mom6", -1.0 if flip else 2.0, 1.0 if flip else -1.0, 0.0),
                 srow("US", "Tech", d, "vol", 0.5, 0.0, 0.0),
                 srow("US", "Energy", d, "vol", 1.5, -0.5, 0.2), srow("US", "Energy", d, "mom6", 0.6, 0.0, 0.2)]
    rows += [srow("SA", "Banks", "2026-01-29", "near_high", 1.0, -1.0, 0.0),
             srow("US", "Tech", "2026-09-28", "mom6", None, 1.0, 0.0), srow("US", "", "2026-01-28", "mom6", 1, 1, 1),
             srow("US", "Tech", "2026-01-28", "beta", 1, 1, 1), srow("XX", "Tech", "2026-01-28", "mom6", 1, 1, 1),
             srow("US", "Tech", "bad", "mom6", 1, 1, 1)]
    return rows


def test_p1_the_sectors():
    cells = ss.parse_sectors(sectors_fixture())
    assert sorted(cells) == [("SA", "Banks"), ("US", "Energy"), ("US", "Tech")]
    assert len(cells[("US", "Tech")]) == 8
    assert cells[("US", "Tech")][D("2026-01-28")] == {"mom6+": 2.0, "mom6-": -1.0, "vol+": 0.5, "vol-": 0.0, "all": 0.0}
    assert ss.parse_sectors(None) == {}
    ev = {(r["mk"], r["sector"]): r for r in ss.sector_evidence(cells)}
    # Tech: mom6 spread +3 six months, -2 two months -> +1.75, held 6 of 8; it beats vol's +0.5
    assert ev[("US", "Tech")] == {"mk": "US", "sector": "Tech", "fac": "mom6", "spread": pytest.approx(1.75),
                                  "months": 8, "held": 6}
    assert ev[("US", "Energy")]["fac"] == "vol" and ev[("US", "Energy")]["held"] == 8
    assert ev[("SA", "Banks")]["spread"] == pytest.approx(2.0)
    negc = {("US", "X"): {D("2026-01-28"): {"vol+": -2.0, "vol-": 1.0, "mom6+": 0.5, "mom6-": 0.0, "all": 0.0},
                          D("2026-02-28"): {"vol+": -1.0, "vol-": 0.0, "mom6+": 0.5, "mom6-": 0.0, "all": 0.0},
                          D("2026-03-28"): {"vol+": 1.0, "vol-": 0.0, "mom6+": 0.5, "mom6-": 0.0, "all": 0.0}}}
    neg = ss.sector_evidence(negc)                        # the largest either way: vol -1.0 over mom6 +0.5
    assert neg[0]["fac"] == "vol" and neg[0]["spread"] == pytest.approx(-1.0) and neg[0]["held"] == 2   # -3, -1, +1
    pg = [[c for c in r if c != ""] for r in ss.page_rows({}, {}, negc, "s")]
    assert ["US", "X", "60-day volatility", "bottom", "+1.00", 3, 2] in pg
    # the learned third is chosen from the months BEFORE only: here the current month would flip the choice
    util = {}
    for i in range(8):
        late = i >= 6
        util[D("2026-%02d-28" % (i + 1))] = {"mom1+": -5.0 if late else 0.3, "mom1-": 1.0 if late else 0.2,
                                             "mom6+": 0.0, "mom6-": 0.0, "all": 0.0}
    # month 7 chooses mom1+ (-5); month 8 sees month 7 and chooses mom1- (+1)
    assert ss.sector_walk_forward({("US", "Util"): util}, "US")["learned"]["avg"] == pytest.approx(-2.0)
    # per-sector learned (from the 7th month): Tech chooses mom6+ (best past average) and gets -1 - 0 twice;
    # Energy chooses vol+ and gets 1.5 - 0.2; the US default (mom6+) gets -1 in Tech and 0.6 - 0.2 in Energy
    sw = ss.sector_walk_forward(cells, "US")
    assert sw["learned"] == {"months": 2, "avg": pytest.approx((-1.0 + 1.3) / 2), "ahead": 2}
    assert sw["default"] == {"months": 2, "avg": pytest.approx((-1.0 + 0.4) / 2), "ahead": 0}
    assert ss.sector_walk_forward(cells, "SA")["learned"]["months"] == 0
    # a sector without the default measure that month is left out of both
    no_def = {k: {d: {c: v for c, v in m.items() if not c.startswith("mom6")} for d, m in ms.items()}
              for k, ms in cells.items() if k == ("US", "Energy")}
    assert ss.sector_walk_forward(no_def, "US")["learned"]["months"] == 0


def today_fixture():
    rows = []
    for mk, sym, sec, mom, flags in (("US", "AAA.US", "Tech", 40.0, {"pullback": True, "mom_vol": True}),
                                     ("US", "BBB.US", "Energy", 60.0, {"mom_vol": True}),
                                     ("US", "CCC.US", "Tech", 80.0, {"risk_on": True}),           # not in the US mix
                                     ("US", "DDD.US", "Energy", None, {"pullback": True}),
                                     ("SA", "1111.SR", "Banks", 10.0, {"defensive": True, "leader": True})):
        r = {"mk": mk, "d": "2026-12-02", "symbol": sym, "sector": sec, "mom6": None if mom is None else str(mom),
             "off_high": "-12.3", "vs_avg": "4.56", "vol": "31.2", "br": "0.32" if mk == "US" else "0.21",
             "names": "514" if mk == "US" else "262"}
        r.update({k: "true" if flags.get(k) else "false" for k, _, _ in ss.RECIPES})
        rows.append(r)
    rows += [{"mk": "XX", "symbol": "X"}, {"mk": "US", "symbol": ""}]
    return rows


def test_p1_today():
    t = ss.parse_today(today_fixture())
    assert sorted(t) == ["SA", "US"]
    us = t["US"]
    assert us["d"] == D("2026-12-02") and us["br"] == 0.32 and us["names"] == 514
    assert [r["symbol"] for r in us["mix"]] == ["AAA.US", "BBB.US", "DDD.US"]       # most recipes, then momentum
    assert us["mix"][0]["met"] == ["pullback", "mom_vol"] and us["mix"][2]["mom6"] is None
    assert t["SA"]["mix"][0]["met"] == ["defensive", "leader"]
    assert ss.parse_today(None) == {}


# ----------------------------------------------------------------------------- G1
def test_g1_the_page():
    months, cells, today = (ss.parse_months(months_fixture()), ss.parse_sectors(sectors_fixture()),
                            ss.parse_today(today_fixture()))
    p = ss.page_rows(months, today, cells, "2026-12-04 13:00")
    assert all(len(r) == ss.WIDTH for r in p)
    g = [[c for c in r if c != ""] for r in p]
    assert g[0][0].startswith("SELECTION SCENARIOS") and "OBSERVE ONLY" in g[1][0] and "selection_scenarios 1.0.0" in g[1][0]
    i = next(n for n, r in enumerate(g) if r and str(r[0]).startswith("1. TODAY"))
    assert g[i + 1] == ["US, 2026-12-02: 32 % of 514 names above their 100-day average | mix: 6-month momentum, pulled "
                        "back from the 6-month high + 6-month momentum, high volatility | 3 name(s)"]
    assert g[i + 3] == ["AAA.US", "Tech", "pullback + mom_vol", "+40.0", "-12.3", "+4.6", "31"]
    assert g[i + 5][:3] == ["DDD.US", "Energy", "pullback"] and p[i + 5][3] == ""
    assert g[i + 6][0].startswith("SA, 2026-12-02: 21 % of 262 names") and g[i + 8][0] == "1111.SR"
    j = next(n for n, r in enumerate(g) if r and str(r[0]).startswith("2. THE RECORD"))
    assert g[j + 1] == ["US: 8 month(s), 2026-01-30 to 2026-08-31"]
    assert g[j + 3] == ["MIX: pullback + mom_vol", 8, "+1.03", 5, "+1.03", 5, "+2.00 (3)", "+0.17 (3)", "+0.88 (2)"]
    assert g[j + 4][0] == "%s (defensive)" % ss.LABEL["defensive"] and g[j + 4][1] == 8
    lv = next(r for r in g[j:] if r and r[0] == "%s (low_vol)" % ss.LABEL["low_vol"])
    assert lv == [lv[0], 0, 0, 0]                                     # never picked: counts 0, no average
    k = next(n for n, r in enumerate(g) if r and str(r[0]).startswith("3. LEARNING THE RECIPE"))
    assert "after the first 6 months" in g[k][0]
    assert g[k + 2] == ["US", 2, "-4.00", 0, "+2.00", 2, "risk_on 2"]
    assert g[k + 3] == ["SA", 0, 0, 0]
    s = next(n for n, r in enumerate(g) if r and str(r[0]).startswith("4. SECTORS"))
    assert g[s + 1] == ["Market", "Sector", "Measure", "Better third", "Spread", "Months", "Months it held"]
    assert ["US", "Tech", "6-month momentum", "top", "+1.75", 8, 6] in g[s + 2:s + 6]
    w = next(n for n, r in enumerate(g) if r and r[0] == "Market" and "Per-sector learned: over the sector" in r)
    assert g[w + 1] == ["US", 2, "+0.15", 2, "-0.30", 0, "6-month momentum, top third"]
    assert g[w + 2] == ["SA", 0, 0, 0, "nearness to the 6-month high, top third"]
    empty = [[c for c in r if c != ""] for r in ss.page_rows({}, {}, {}, "s")]
    assert ["US: no full day read"] in empty and ["US: 0 month(s)"] in empty
    assert not any(r and r[0] == "Sector" for r in empty)
    assert ss._f(-0.001) == "+0.00" and ss._f(None) == ""


# ----------------------------------------------------------------------------- N1
class _Query:
    def __init__(self, error=None):
        self.sql, self.error = [], error

    def __call__(self, session, project, location, sql):
        assert (project, location) == (PROJECT, "US")
        self.sql.append(sql)
        if self.error and len(self.sql) >= self.error[0]:
            raise self.error[1]
        if sql == ss.sql_months(DS):
            return months_fixture()
        if sql == ss.sql_sectors(DS):
            return sectors_fixture()
        if sql == ss.sql_today(DS):
            return today_fixture()
        raise AssertionError("unexpected read")


NOW = dt.datetime(2026, 12, 4, 10, 0, tzinfo=dt.timezone.utc)


def test_n1_nothing_is_written(monkeypatch, capsys):
    b = Book({"Selection_Scenarios": Sheet([["old"]])})
    q = _Query()
    monkeypatch.setenv("TFB_SELECTION_SCENARIOS", "off")
    assert ss.run_once(False, book=b, session=object(), query=q, now=NOW) == 0 and q.sql == []
    monkeypatch.setenv("TFB_SELECTION_SCENARIOS", "on")
    monkeypatch.setenv("TFB_BQ_DATASET", "bad`; DROP")
    assert ss.run_once(False, book=b, session=object(), query=q, now=NOW) == 2 and q.sql == []
    monkeypatch.setenv("TFB_BQ_DATASET", "tfb_archive")
    for nth in (1, 2, 3):                                    # the months, the sectors, today
        q = _Query(error=(nth, RuntimeError("HTTP 403")))
        assert ss.run_once(False, book=b, session=object(), query=q, now=NOW) == 2 and len(q.sql) == nth
    assert ss.run_once(True, book=b, session=object(), query=_Query(), now=NOW) == 0
    assert b.tabs["Selection_Scenarios"].values == [["old"]]
    out = capsys.readouterr().out
    assert "TFB_SELECTION_SCENARIOS is off: nothing read, nothing written" in out and "malformed" in out
    assert out.count("ERROR: RuntimeError: HTTP 403; nothing written") == 3
    assert re.search(r"dry run: \d+ line\(s\) computed, nothing written", out)


def test_n1_a_run(capsys):
    b, q = Book({}), _Query()
    assert ss.run_once(False, book=b, session=object(), query=q, now=NOW) == 0
    assert q.sql == [ss.sql_months(DS), ss.sql_sectors(DS), ss.sql_today(DS)]
    out = capsys.readouterr().out
    assert ("US: 8 month(s); mix +1.03 a month, ahead 5; last 12 +1.03; learned recipe -4.00 over 2 month(s) against "
            "mix +2.00; per-sector learned +0.15 against default -0.30; today 3 name(s) in the mix, breadth 32 %") in out
    assert "SA: 1 month(s); mix" in out and "today 1 name(s) in the mix, breadth 21 %" in out
    assert re.search(r"wrote the Selection_Scenarios tab \(\d+ line\(s\)\)", out) and "ERROR" not in out
    assert not re.search(r"\b[A-Z0-9]{1,5}\.(US|SR)\b", out)        # counts and figures only, never a symbol
    vals = b.tabs["Selection_Scenarios"].values
    assert vals[0][0].startswith("SELECTION SCENARIOS")


def test_n1_a_failed_write(capsys):
    class Broken:
        def worksheet(self, *a, **k):
            raise RuntimeError("quota")

        def add_worksheet(self, *a, **k):
            raise RuntimeError("quota")
    assert ss.run_once(False, book=Broken(), session=object(), query=_Query(), now=NOW) == 2
    assert "the tab was not written" in capsys.readouterr().out


def test_n1_main_parses_its_flags(monkeypatch):
    seen = {}
    monkeypatch.setattr(ss, "run_once", lambda dry, **kw: seen.setdefault("dry", dry) and 0)
    ss.main(["--dry-run"])
    assert seen["dry"] is True


# ----------------------------------------------------------------------------- Y1
def test_y1_workflow_pin_and_lane():
    wf = yaml.safe_load((ROOT / ".github/workflows/selection_scenarios.yml").read_text(encoding="utf-8"))
    on = wf.get(True) or wf.get("on")
    assert on["workflow_run"] == {"workflows": ["🔬 BigQuery Symbol Deep Data"], "types": ["completed"],
                                  "branches": ["main"]}
    assert on["workflow_dispatch"]["inputs"]["dry_run"]["default"] is False
    assert wf["permissions"] == {"contents": "read"}
    job = wf["jobs"]["scenarios"]
    assert job["if"] == ("github.event_name == 'workflow_dispatch' || github.event.workflow_run.conclusion == "
                         "'success'")
    assert job["concurrency"] == {"group": "tfb-selection-scenarios", "cancel-in-progress": False}
    run = job["steps"][-1]
    assert run["env"]["TFB_SELECTION_SCENARIOS"] == "${{ vars.TFB_SELECTION_SCENARIOS || 'on' }}"
    assert "python scripts/selection_scenarios.py" in run["run"]
    deep = yaml.safe_load((ROOT / ".github/workflows/bq_symbol_deep.yml").read_text(encoding="utf-8"))
    assert deep["name"] == on["workflow_run"]["workflows"][0]
    from scripts import verify_deployment as vd
    assert ("selection_scenarios", "1.0.0", "selection scenarios") in vd.SCRIPTS
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_selection_scenarios.py" in ci
