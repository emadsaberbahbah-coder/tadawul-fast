#!/usr/bin/env python3
"""tests/test_selection_audit.py - what each restriction kept out, and what that group did next (3 Dec 2026).

  D1  the two small reads: the snapshot days from the page's own table (not the view), the index's sessions; a day
      is read only when cut before 08:00 UTC
  W1  the windows: one base a week (the first snapshot read from Sunday), the end within three days of the
      horizon, the market between the last session strictly before each day, and when a window waits for the index
  A1  the audit read: SELECT only, the window days alone, the tradable names, a price only when it is a close,
      the cuts
  P1  the rows: each with its window, shares from counts, the names without a result by reason (v1.3.0), what is dropped
  R1  the restrictions over the months: one window a calendar month, at least as well, three to make a case
  G1  the page: the header, the sections in order, a week without an investable name, the widths
  N1  the run: off / bad dataset / failed read / no day / no window / nothing new / a capped read / no row write
      nothing; a dry run writes nothing; a run writes the tab; the run log gives counts and dates only
  Y1  the workflow, the deployment pin, the CI lane
  S1  (v1.1.0) the sector cut
  V1  (v1.2.0) the large REDUCE / SELL names, the eligible pool and the best scores of each sector in it, the scoring
      check: the read, the months, the readings, the two sections of the page, the run log
  F1  (v1.3.0) frozen at entry: the sets and fifths are formed before any later price is joined, a name without a
      result stays in its set unresolved (never replaced), and the page and the log count them

Synthetic figures only. Run: pytest -q tests/test_selection_audit.py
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

from scripts import selection_audit as sa  # noqa: E402
from tests.test_daily_plan import Book, Sheet  # noqa: E402

UTC = dt.timezone.utc
DS = "project-2e3530e6-2311-4aa3-b36.tfb_archive"
WRITES = re.compile(r"\b(INSERT|UPDATE|DELETE|MERGE|CREATE|DROP|ALTER|TRUNCATE)\b", re.I)   # as the reader refuses


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for k in ("TFB_SELECTION_AUDIT", "TFB_AUDIT_WEEKS", "TFB_BQ_LOCATION"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36")
    monkeypatch.setenv("TFB_BQ_DATASET", "tfb_archive")


def D(s):
    return dt.date.fromisoformat(s)


def span(a, b):
    return [D(a) + dt.timedelta(days=i) for i in range((D(b) - D(a)).days + 1)]


def sessions(a, b, first=100.0):
    """Every weekday from a to b, the close one point higher each session."""
    out, c = {}, first
    for d in span(a, b):
        if d.weekday() < 5:
            out[d] = c
            c += 1.0
    return out


# closes: 26 Oct 100 ... 30 Oct 104, 2 Nov 105 ... 6 Nov 109, 13 Nov 114, 20 Nov 119, 27 Nov 124, 30 Nov 125, 2 Dec 127
INDEX = sessions("2026-10-26", "2026-12-02")
DAYS = [d for d in span("2026-11-01", "2026-12-03") if d != D("2026-12-02")]      # 2 Dec was cut late


def keys(windows):
    return [(w["base"].isoformat(), w["hz"], w["end"].isoformat()) for w in windows]


# ----------------------------------------------------------------------------- D1
def test_d1_the_small_reads():
    q = sa.sql_days(DS, D("2026-06-04"))
    assert q.startswith("SELECT CAST(snapshot_date AS STRING) AS d, COUNT(*) AS n, COUNTIF(") and not WRITES.search(q)
    assert "FROM `%s.global_markets` WHERE snapshot_date >= DATE '2026-06-04' AND row_num > 1 " % DS in q
    assert "v_universe" not in q and "cells" not in q                   # two small columns, not every cell of the day
    assert ("COUNTIF(DATE(captured_at) = snapshot_date AND EXTRACT(HOUR FROM captured_at) * 60 + "
            "EXTRACT(MINUTE FROM captured_at) < 480) AS early") in q
    assert q.endswith("GROUP BY snapshot_date ORDER BY snapshot_date")
    assert sa.CUT_UTC_MINUTE == 480 and (sa.PAGE, sa.PAGE_TABLE) == ("Global_Markets", "global_markets")
    q = sa.sql_index(DS, D("2026-05-25"))
    assert q.startswith("SELECT CAST(date AS STRING) AS d, ARRAY_AGG(close ORDER BY captured_at DESC LIMIT 1)[OFFSET(0)] AS c ")
    assert "FROM `%s.market_series_daily` WHERE symbol = 'SPY' AND date >= DATE '2026-05-25' AND close > 0 " % DS in q
    assert q.endswith("GROUP BY date ORDER BY date") and not WRITES.search(q)

    rows = [{"d": "2026-11-03", "n": "6602", "early": "6602"}, {"d": "2026-11-02", "n": "6602", "early": "6602"},
            {"d": "2026-12-02", "n": "6609", "early": "0"},              # cut at 18:08 UTC: a session in progress
            {"d": "2026-10-31", "n": "6602", "early": None},
            {"d": "2026-11-04", "n": "13204", "early": "6602"},          # cut twice: the early cut is read
            {"d": "2026-11-03", "n": "6602", "early": "6602"},           # a day twice is one day
            {"d": "not a date", "n": "5", "early": "5"}, {"d": None, "n": "5", "early": "5"}]
    assert sa.read_days(rows) == ([D("2026-11-02"), D("2026-11-03"), D("2026-11-04")], 2)
    assert sa.read_days([{"d": d.isoformat(), "n": "1", "early": "1"} for d in reversed(DAYS)]) == (DAYS, 0)   # in order
    assert sa.read_days([]) == ([], 0) and sa.read_days(None) == ([], 0)
    assert sa.read_index([{"d": "2026-11-02", "c": "752.1"}, {"d": "2026-11-03", "c": 754.35}, {"d": "bad", "c": "1"},
                          {"d": "2026-11-04", "c": "0"}, {"d": "2026-11-05", "c": "-3"}, {"d": "2026-11-06", "c": None},
                          {"d": "2026-11-09", "c": "n/a"}]) == {D("2026-11-02"): 752.1, D("2026-11-03"): 754.35}
    assert sa.read_index(None) == {}
    assert sa.day("2026-11-02T03:00:00Z") == D("2026-11-02") and sa.day("") is None and sa.day(None) is None


# ----------------------------------------------------------------------------- W1
def test_w1_the_windows():
    windows, waiting = sa.plan(DAYS, INDEX)
    assert waiting == 0
    assert keys(windows) == [
        ("2026-11-01", "1W", "2026-11-08"), ("2026-11-01", "2W", "2026-11-15"), ("2026-11-01", "4W", "2026-11-29"),
        ("2026-11-08", "1W", "2026-11-15"), ("2026-11-08", "2W", "2026-11-22"),
        ("2026-11-15", "1W", "2026-11-22"), ("2026-11-15", "2W", "2026-11-29"),
        ("2026-11-22", "1W", "2026-11-29")]                      # 29 Nov is a base too: nothing later to end on yet
    # the market: the last session strictly before each day (the Friday before a Sunday), and its date is kept
    assert [round(w["mkt"], 4) for w in windows] == [
        round((109 / 104 - 1) * 100, 4), round((114 / 104 - 1) * 100, 4), round((124 / 104 - 1) * 100, 4),
        round((114 / 109 - 1) * 100, 4), round((119 / 109 - 1) * 100, 4),
        round((119 / 114 - 1) * 100, 4), round((124 / 114 - 1) * 100, 4), round((124 / 119 - 1) * 100, 4)]
    assert [(w["ref0"].isoformat(), w["ref1"].isoformat()) for w in windows[:4]] == [
        ("2026-10-30", "2026-11-06"), ("2026-10-30", "2026-11-13"), ("2026-10-30", "2026-11-27"),
        ("2026-11-06", "2026-11-13")]
    assert sa.plan(list(reversed(DAYS)), INDEX) == (windows, 0)                   # the order of the read is nothing
    assert [(h, n) for h, n, _ in sa.HORIZONS] == [("1W", 7), ("2W", 14), ("4W", 28)] and sa.MAIN == "4W"

    # a week whose Sunday was not read starts on its next day read: Monday holds the same Friday close
    no_sunday = [d for d in DAYS if d != D("2026-11-01")]
    w, _ = sa.plan(no_sunday, INDEX)
    assert keys(w)[:2] == [("2026-11-02", "1W", "2026-11-09"), ("2026-11-02", "2W", "2026-11-16")]
    assert round(w[0]["mkt"], 4) == round((109 / 104 - 1) * 100, 4)
    no_monday = [d for d in no_sunday if d != D("2026-11-02")]
    w, _ = sa.plan(no_monday, INDEX)
    assert keys(w)[0] == ("2026-11-03", "1W", "2026-11-10") and round(w[0]["mkt"], 4) == round((110 / 105 - 1) * 100, 4)
    # the week runs from Sunday to Saturday: a Saturday and the Sunday after it are two weeks
    w, _ = sa.plan([D("2026-11-07"), D("2026-11-08"), D("2026-11-15")], INDEX)
    assert keys(w) == [("2026-11-07", "1W", "2026-11-15"), ("2026-11-08", "1W", "2026-11-15")]
    assert [round(x["mkt"], 4) for x in w] == [round((114 / 109 - 1) * 100, 4)] * 2
    w, _ = sa.plan([D("2026-11-02"), D("2026-11-07"), D("2026-11-09")], INDEX)    # a Monday and its Saturday are one
    assert keys(w) == [("2026-11-02", "1W", "2026-11-09")]

    # the end: the first snapshot on or after the horizon, at most three days after it
    gap3 = [d for d in DAYS if d not in (D("2026-11-08"), D("2026-11-09"), D("2026-11-10"))]
    w, _ = sa.plan(gap3, INDEX)
    assert keys(w)[0] == ("2026-11-01", "1W", "2026-11-11") and round(w[0]["mkt"], 4) == round((111 / 104 - 1) * 100, 4)
    gap4 = [d for d in gap3 if d != D("2026-11-11")]
    w, _ = sa.plan(gap4, INDEX)
    assert ("2026-11-01", "1W") not in {(b, h) for b, h, _ in keys(w)} and keys(w)[0] == ("2026-11-01", "2W", "2026-11-15")
    assert sa.END_SLACK_DAYS == 3

    # the turn of the year is inside one week: 31 Dec 2026 (Thu) and 1 Jan 2027 (Fri) have one base
    turn = [D("2026-12-31"), D("2027-01-01"), D("2027-01-07"), D("2027-01-08")]
    w, waiting = sa.plan(turn, sessions("2026-12-21", "2027-01-08"))
    assert keys(w) == [("2026-12-31", "1W", "2027-01-07")] and waiting == 0


def test_w1_a_window_waits_for_the_index():
    assert sa.weekday_before(D("2026-11-30")) == D("2026-11-27") and sa.weekday_before(D("2026-11-29")) == D("2026-11-27")
    assert sa.weekday_before(D("2026-11-28")) == D("2026-11-27") and sa.weekday_before(D("2026-11-27")) == D("2026-11-26")
    # no session before the base: every window of the first base waits
    w, waiting = sa.plan(DAYS, sessions("2026-11-02", "2026-12-02"))
    assert waiting == 3 and keys(w)[0] == ("2026-11-08", "1W", "2026-11-15")
    assert sa.plan(DAYS, {}) == ([], 8)
    # the session before a snapshot is at most five days back
    holed = {d: c for d, c in INDEX.items() if not D("2026-10-28") <= d <= D("2026-10-30")}       # last is Tue 27 Oct
    assert sa.plan(DAYS, holed)[1] == 0 and sa.INDEX_GAP_DAYS == 5
    holed = {d: c for d, c in INDEX.items() if not D("2026-10-27") <= d <= D("2026-10-30")}       # last is Mon 26 Oct
    w, waiting = sa.plan(DAYS, holed)
    assert waiting == 3 and keys(w)[0] == ("2026-11-08", "1W", "2026-11-15")
    # the index must reach the last weekday before the end: a later session may still be unarchived
    short = {d: c for d, c in INDEX.items() if d <= D("2026-11-26")}                              # ends on a Thursday
    w, waiting = sa.plan(DAYS, short)
    assert waiting == 3 and [k for k in keys(w) if k[2] == "2026-11-29"] == [] and len(w) == 5
    friday = {d: c for d, c in INDEX.items() if d <= D("2026-11-27")}
    assert sa.plan(DAYS, friday) == (sa.plan(DAYS, INDEX)[0], 0)


# ----------------------------------------------------------------------------- A1
def test_a1_the_audit_read():
    windows, _ = sa.plan(DAYS, INDEX)
    q = sa.sql_audit(DS, windows)
    assert q.startswith("WITH w AS (SELECT * FROM UNNEST([STRUCT(DATE '2026-11-01' AS d0, '1W' AS hz, "
                        "DATE '2026-11-08' AS d1, 4.807692 AS mkt, TIMESTAMP '2026-10-30 21:05:00+00' AS t0, "
                        "TIMESTAMP '2026-11-06 21:05:00+00' AS t1), ") and not WRITES.search(q)
    assert q.count("STRUCT(DATE '") == len(windows) == 8
    assert ("STRUCT(DATE '2026-11-22' AS d0, '1W' AS hz, DATE '2026-11-29' AS d1, 4.201681 AS mkt, "
            "TIMESTAMP '2026-11-20 21:05:00+00' AS t0, TIMESTAMP '2026-11-27 21:05:00+00' AS t1)])), ") in q
    # only the snapshot days of the windows are read, each once, of the universe page, cut before 08:00 UTC
    assert ("last_updated_at AS upd, sector AS sec, overall_score AS f_overall, sector_adj_score AS f_sector_adj, "
            "momentum_score AS f_momentum, quality_score AS f_quality, value_score AS f_value, growth_score AS f_growth, "
            "risk_score AS f_risk, from_52w_high_pct AS f_high, expected_roi_1m_pct AS f_forecast_1m, "
            "forecast_confidence_pts AS f_confidence FROM `%s.v_universe` WHERE snapshot_date IN (DATE '2026-11-01', DATE '2026-11-08', "
            "DATE '2026-11-15', DATE '2026-11-22', DATE '2026-11-29') AND source_page = 'Global_Markets' AND "
            "REGEXP_CONTAINS(symbol, r'\\.US$') AND current_price > 0 AND DATE(captured_at) = snapshot_date AND "
            "EXTRACT(HOUR FROM captured_at) * 60 + EXTRACT(MINUTE FROM captured_at) < 480 "
            "QUALIFY ROW_NUMBER() OVER (PARTITION BY snapshot_date, symbol ORDER BY captured_at DESC) = 1), " % DS) in q
    assert "snapshot_date >=" not in q
    # the names an account can trade, and a move beyond a factor of three left out
    # the later price over the base's; a price counts only when refreshed after the close it is measured from
    # v1.3.0: every tradable name of the base snapshot (the later price a LEFT join), and why a name has no result
    assert ("j0 AS (SELECT w.d0, w.hz, w.mkt, a.symbol, a.cap, a.risk, a.reco, a.inv, a.why, a.score, a.off_high, a.sec, "
            "a.f_overall, a.f_sector_adj, a.f_momentum, a.f_quality, a.f_value, a.f_growth, a.f_risk, a.f_high, "
            "a.f_forecast_1m, a.f_confidence, CASE WHEN b.symbol IS NULL THEN 'no later row' "
            "WHEN b.p / a.p NOT BETWEEN 0.333333 AND 3 THEN 'moved more than three times' "
            "WHEN NOT IFNULL(a.upd >= w.t0 AND b.upd >= w.t1, FALSE) THEN 'a price that was not a close' END AS unres, "
            "b.p AS p1, a.p AS p0 FROM w JOIN snap a ON a.d = w.d0 LEFT JOIN snap b ON b.d = w.d1 AND b.symbol = a.symbol "
            "WHERE a.p >= 5 AND a.cap >= 300000000 AND a.vol * a.p >= 1000000), "
            "j1 AS (SELECT * EXCEPT (p0, p1), IF(unres IS NULL, (p1 / p0 - 1) * 100, NULL) AS ret FROM j0), "
            "j AS (SELECT * FROM j1 WHERE unres IS NULL), j3 AS (SELECT *, ") in q
    assert "BETWEEN 0.333333 AND 3), " not in q                  # the move is a reason, no longer a filter of the cohort
    assert " u AS (SELECT d0, hz, 'all' AS cut, 'all' AS grp, ret, mkt FROM j " in q
    assert (" UNION ALL SELECT d0, hz, 'unresolved' AS cut, unres AS grp, ret, mkt FROM j1 WHERE unres IS NOT NULL) "
            "SELECT ") in q
    assert sa.UNRESOLVED == ("no later row", "moved more than three times", "a price that was not a close")
    assert sa.CLOSE_UTC == "21:05:00"
    assert (sa.MIN_PRICE, sa.MIN_CAP, sa.MIN_DOLLAR_VOLUME, sa.MOVE_MAX, sa.BIG, sa.MIN_NAMES) == (5.0, 3e8, 1e6, 3.0, 15.0, 15)
    for cut in ("all", "status", "rating", "reason", "risk", "risk_out", "score", "high"):
        assert "SELECT d0, hz, '%s' AS cut, " % cut in q and (" AS grp, ret, mkt FROM j " in q)
    # v1.1.0: the sectors at four weeks only - every name, and the investable names alone
    assert (" UNION ALL SELECT d0, hz, 'sector' AS cut, IFNULL(NULLIF(sec, ''), '(none)') AS grp, ret, mkt FROM j "
            "WHERE hz = '4W' UNION ALL SELECT d0, hz, 'sector_inv' AS cut, IF(inv = 'INVESTABLE', "
            "IFNULL(NULLIF(sec, ''), '(none)'), NULL) AS grp, ret, mkt FROM j WHERE hz = '4W' UNION ALL ") in q
    assert q.count(" UNION ALL ") == 11 and q.count(" FROM j0") == 1 and q.count(" FROM j UNION ALL ") == 8 and [c for c, _ in sa.CUT_TITLE] == [
        "all", "status", "rating", "reason", "risk", "risk_out", "score", "high"]
    assert ("WHEN reco IN ('BUY', 'ACCUMULATE', 'STRONG_BUY') THEN 'buy' WHEN reco = 'HOLD' THEN 'hold' "
            "WHEN reco IN ('REDUCE', 'SELL') THEN 'reduce or sell' "
            "WHEN reco IN ('STRONG_SELL', 'AVOID') THEN 'strong sell or avoid' ELSE '(other)' END AS grp") in q
    assert "IF(inv = 'INVESTABLE', NULL, IFNULL(NULLIF(risk, ''), '(none)')) AS grp" in q    # the names kept out only
    assert "IF(inv = 'INVESTABLE', '(investable)', TRIM(SPLIT(REGEXP_REPLACE(IFNULL(NULLIF(why, ''), '(none)'), " in q
    assert "WHEN score >= 60 THEN '60 or more' WHEN score >= 50 THEN '50 to 60' ELSE 'under 50' END" in q
    assert "WHEN off_high >= -10 THEN 'within 10%' WHEN off_high >= -25 THEN '10 to 25% under' ELSE 'over 25% under'" in q
    assert q.endswith(
        "SELECT CAST(d0 AS STRING) AS base_date, hz, cut, grp, COUNT(ret) AS n, AVG(ret) AS avg_ret, "
        "COUNTIF(ret > mkt) AS beat, COUNTIF(ret - mkt >= 15) AS won, COUNTIF(ret - mkt <= -15) AS lost, "
        "COUNTIF(ret IS NULL) AS unres "
        "FROM u WHERE grp IS NOT NULL GROUP BY d0, hz, cut, grp "
        "HAVING COUNT(ret) >= 15 OR (cut = 'status' AND grp = 'INVESTABLE') OR cut IN ('unresolved', 'sector_inv', 'arm') "
        "ORDER BY d0, hz, cut, n DESC")
    # every restriction names a group the read makes
    for _, (cut, grp) in sa.RESTRICTIONS:
        assert ("'%s' AS cut" % cut in q or "STRUCT('%s' AS cut" % cut in q) and (
            grp in q or cut in ("risk_out", "status", "reason")), (cut, grp)
    one = sa.sql_audit(DS, [{"base": D("2026-11-02"), "hz": "4W", "end": D("2026-11-30"), "mkt": -3.6256814,
                             "ref0": D("2026-10-30"), "ref1": D("2026-11-27")}])
    assert ("UNNEST([STRUCT(DATE '2026-11-02' AS d0, '4W' AS hz, DATE '2026-11-30' AS d1, -3.625681 AS mkt, "
            "TIMESTAMP '2026-10-30 21:05:00+00' AS t0, TIMESTAMP '2026-11-27 21:05:00+00' AS t1)])") in one
    assert "snapshot_date IN (DATE '2026-11-02', DATE '2026-11-30') AND" in one


# ----------------------------------------------------------------------------- P1
def arow(base, hz, cut, grp, n, avg, beat=0, won=0, lost=0, unres=0):
    """A group row as the REST reader returns it (every value text)."""
    return {"base_date": base, "hz": hz, "cut": cut, "grp": grp, "n": str(n), "avg_ret": None if avg is None else str(avg),
            "beat": str(beat), "won": str(won), "lost": str(lost), "unres": str(unres)}


def urow(base, hz, reason, k):
    """The unresolved names of a window for one reason: no result, so n 0 and no average."""
    return arow(base, hz, "unresolved", reason, 0, None, unres=k)


def test_p1_the_rows():
    windows = [{"base": D("2026-11-02"), "hz": "4W", "end": D("2026-11-30"), "mkt": -3.63},
               {"base": D("2026-11-02"), "hz": "1W", "end": D("2026-11-09"), "mkt": -2.70}]
    raw = [arow("2026-11-02", "4W", "rating", "reduce or sell", 1693, -0.4916, 1070, 239, 143),
           arow("2026-11-02", "1W", "status", "INVESTABLE", 65, -2.7434, 43, 0, 3),
           arow("2026-11-02", "2W", "all", "all", 2947, -0.1, 1, 1, 1),        # no such window was planned
           arow("2026-11-09", "4W", "all", "all", 2947, -0.1, 1, 1, 1),
           arow("bad", "4W", "all", "all", 2947, -0.1, 1, 1, 1),
           arow("2026-11-02", "4W", "all", "all", 0, -0.1), arow("2026-11-02", "4W", "all", "all", None, -0.1),
           arow("2026-11-02", "4W", "all", "all", 2944, None),
           {"base_date": "2026-11-02", "hz": "4W", "cut": "risk", "grp": "LOW", "n": "40", "avg_ret": "0"},
           urow("2026-11-02", "4W", "a price that was not a close", 4),        # left out, and counted by reason
           urow("2026-11-02", "4W", "no later row", 1), urow("2026-11-02", "1W", "a price that was not a close", 24),
           urow("2026-11-09", "1W", "no later row", 21),                        # no such window was planned
           urow("2026-11-02", "2W", "no later row", 3), urow("2026-11-02", "4W", "moved more than three times", 0),
           arow("2026-11-02", "4W", "unresolved", "", 0, None, unres=5)]        # a reason without a name: dropped
    got, unresolved = sa.parse(raw, windows)
    assert unresolved == {(D("2026-11-02"), "4W"): {"a price that was not a close": 4, "no later row": 1},
                          (D("2026-11-02"), "1W"): {"a price that was not a close": 24}}
    assert got == [
        {"base": D("2026-11-02"), "hz": "4W", "end": D("2026-11-30"), "mkt": -3.63, "cut": "rating",
         "grp": "reduce or sell", "n": 1693, "avg": -0.4916, "beat": 100.0 * 1070 / 1693, "won_n": 239, "lost_n": 143,
         "won": 100.0 * 239 / 1693, "lost": 100.0 * 143 / 1693, "unres": 0},
        {"base": D("2026-11-02"), "hz": "1W", "end": D("2026-11-09"), "mkt": -2.70, "cut": "status", "grp": "INVESTABLE",
         "n": 65, "avg": -2.7434, "beat": 100.0 * 43 / 65, "won_n": 0, "lost_n": 3, "won": 0.0, "lost": 100.0 * 3 / 65,
         "unres": 0},
        {"base": D("2026-11-02"), "hz": "4W", "end": D("2026-11-30"), "mkt": -3.63, "cut": "risk", "grp": "LOW",
         "n": 40, "avg": 0.0, "beat": 0.0, "won_n": 0, "lost_n": 0, "won": 0.0, "lost": 0.0, "unres": 0}]   # avg 0 is one
    assert sa.parse([arow("2026-11-02", "4W", "arm", "top per sector", 21, 1.5, unres=1)], windows)[0][0]["unres"] == 1
    assert sa.unresolved_words({"a price that was not a close": 4, "no later row": 1}) == (
        "5 (1 no later row, 4 a price that was not a close)")              # the tested order, not the dict's
    assert sa.unresolved_words({}) == "0"
    assert sa.parse([], windows) == ([], {}) and sa.parse(None, windows) == ([], {}) and sa.parse(raw, []) == ([], {})


# ----------------------------------------------------------------------------- R1
def prow(base, cut, grp, avg, n=100, hz="4W", mkt=-1.0, end=None, beat=50.0, won_n=0, lost_n=0):
    b = D(base)
    return {"base": b, "hz": hz, "end": end or b + dt.timedelta(days=28), "mkt": mkt, "cut": cut, "grp": grp, "n": n,
            "avg": avg, "beat": beat, "won_n": won_n, "lost_n": lost_n, "won": 100.0 * won_n / n,
            "lost": 100.0 * lost_n / n}


def months_rows():
    """Four months of 4-week windows. November has two base weeks; December's first has too few investable names."""
    return [
        prow("2026-11-02", "status", "INVESTABLE", -3.5, 65), prow("2026-11-02", "rating", "reduce or sell", -0.5, 1693),
        prow("2026-11-02", "rating", "hold", -1.7, 933), prow("2026-11-02", "rating", "strong sell or avoid", -14.5, 253),
        prow("2026-11-02", "reason", "Conservative gate", -3.5, 414), prow("2026-11-02", "risk_out", "MODERATE", -0.1, 1199),
        prow("2026-11-02", "risk_out", "HIGH", -6.5, 833), prow("2026-11-02", "status", "WATCHLIST", -2.1, 2872),
        prow("2026-11-02", "risk", "MODERATE", 9.9, 1209),                         # all names: not a restriction's group
        prow("2026-11-09", "status", "INVESTABLE", 9.0, 70), prow("2026-11-09", "rating", "reduce or sell", -9.0, 1700),
        prow("2026-11-02", "rating", "reduce or sell", -99.0, 1695, hz="1W"),      # another horizon is not a month
        prow("2026-12-07", "rating", "reduce or sell", 5.0, 1600), prow("2026-12-07", "status", "INVESTABLE", 9.0, 14),
        prow("2026-12-14", "status", "INVESTABLE", 2.0, 40), prow("2026-12-14", "rating", "reduce or sell", 3.0, 1650),
        prow("2026-12-14", "rating", "hold", 1.0, 900),
        prow("2027-01-04", "status", "INVESTABLE", 1.0, 15), prow("2027-01-04", "rating", "reduce or sell", 4.0, 1600),
        prow("2027-01-04", "rating", "hold", 2.5, 880), prow("2027-01-04", "risk_out", "HIGH", 0.5, 800),
        prow("2027-02-01", "status", "INVESTABLE", 6.0, 55), prow("2027-02-01", "rating", "reduce or sell", 2.0, 1500),
        prow("2027-02-01", "rating", "hold", 7.0, 870),
    ]


def test_r1_the_restrictions_over_the_months():
    rows = months_rows()
    assert sa.month_windows(rows) == [D("2026-11-02"), D("2026-12-14"), D("2027-01-04"), D("2027-02-01")]
    assert sa.month_windows([r for r in rows if r["grp"] != "INVESTABLE"]) == []
    # a base whose four weeks have not passed is no month yet; the same month of another year is another month
    more = rows + [prow("2027-03-01", "status", "INVESTABLE", 1.0, hz="1W"), prow("2027-11-01", "status", "INVESTABLE", 1.0)]
    assert sa.month_windows(more) == [D("2026-11-02"), D("2026-12-14"), D("2027-01-04"), D("2027-02-01"), D("2027-11-01")]
    got = {r["name"]: r for r in sa.restriction_rows(rows)}
    assert list(got) == [n for n, _ in sa.RESTRICTIONS] == [
        "Rated REDUCE or SELL", "Rated HOLD (engine neutral)", "Rated STRONG SELL or AVOID", "The conservative gate",
        "Moderate risk, kept out", "High risk, kept out", "All the names on the watch list",
        "Rated REDUCE or SELL, 2 billion or more, low or moderate risk"]
    rs = got["Rated REDUCE or SELL"]                       # +3.0, +1.0, +3.0, -4.0 against the investable names
    assert (rs["months"], rs["ok"]) == (4, 3) and rs["gap"] == pytest.approx((3.0 + 1.0 + 3.0 - 4.0) / 4)
    assert rs["last"]["avg"] == 2.0 and rs["last"]["n"] == 1500 and rs["last_inv"]["avg"] == 6.0
    assert sa.month_windows([r for r in rows if r["base"] == D("2026-12-07")]) == []      # 14 names: not a month
    assert sa.month_windows([r for r in rows if r["base"] == D("2027-01-04")]) == [D("2027-01-04")]   # 15 are
    hold = got["Rated HOLD (engine neutral)"]              # +1.8, -1.0, +1.5, +1.0
    assert (hold["months"], hold["ok"]) == (4, 3) and hold["gap"] == pytest.approx((1.8 - 1.0 + 1.5 + 1.0) / 4)
    gate = got["The conservative gate"]                    # level with the investable names counts: at least as well
    assert (gate["months"], gate["ok"], gate["gap"]) == (1, 1, 0.0)
    high = got["High risk, kept out"]                      # -3.0 in November, -0.5 in January: a month it lacks is skipped
    assert (high["months"], high["ok"]) == (2, 0) and high["gap"] == pytest.approx(-1.75)
    assert high["last"]["avg"] == 0.5 and high["last_inv"]["avg"] == 1.0
    mod = got["Moderate risk, kept out"]                   # the kept-out group (-0.1), not all moderate names (9.9)
    assert (mod["months"], mod["ok"]) == (1, 1) and mod["gap"] == pytest.approx(3.4) and mod["last"]["n"] == 1199
    strong = got["Rated STRONG SELL or AVOID"]
    assert (strong["months"], strong["ok"]) == (1, 0) and strong["gap"] == pytest.approx(-11.0)
    assert got["All the names on the watch list"]["gap"] == pytest.approx(1.4)
    none = sa.restriction_rows([])
    assert [(r["months"], r["ok"], r["gap"], r["last"], r["last_inv"]) for r in none] == [(0, 0, None, None, None)] * 8

    assert sa.MONTHS_TO_LIFT == 3
    assert sa.restriction_reading(none[0]) == "no separate month read yet"
    assert sa.restriction_reading(rs) == ("the names it kept out did at least as well as the investable names in 3 "
                                          "separate months: a case to lift it, for the owner to decide")
    assert sa.restriction_reading(high) == "0 of 2 separate month(s) read; a case to lift it needs 3"
    assert sa.restriction_reading({"months": 5, "ok": 2}) == "2 of 5 separate month(s) read; a case to lift it needs 3"
    assert sa.restriction_reading({"months": 5, "ok": 4}).startswith("the names it kept out did at least as well as "
                                                                     "the investable names in 4 separate months")


# ----------------------------------------------------------------------------- G1
def page_rows_fixture():
    """Two base weeks at one week (the second without an investable name), one window at four weeks."""
    w1 = dict(hz="1W", mkt=-2.70, end=D("2026-11-09"))
    w2 = dict(hz="1W", mkt=5.58, end=D("2026-11-30"))
    w4 = dict(hz="4W", mkt=-3.63, end=D("2026-11-30"))
    return [
        prow("2026-11-02", "all", "all", -1.28, 2947, **w1), prow("2026-11-02", "status", "INVESTABLE", -2.74, 65, **w1),
        prow("2026-11-02", "rating", "hold", -1.13, 934, **w1), prow("2026-11-02", "rating", "reduce or sell", -0.62, 1695, **w1),
        prow("2026-11-02", "rating", "strong sell or avoid", -5.91, 253, **w1),
        prow("2026-11-23", "all", "all", 6.34, 2841, beat=48.2, won_n=60, lost_n=11, **w2),
        prow("2026-11-23", "status", "WATCHLIST", 6.38, 2823, beat=48.4, won_n=60, lost_n=11, **w2),
        prow("2026-11-23", "status", "BLOCKED", -0.0032, 18, beat=0.0, **w2),
        prow("2026-11-23", "rating", "hold", 3.97, 888, beat=26.9, **w2),
        prow("2026-11-23", "rating", "reduce or sell", 6.91, 1672, beat=55.4, **w2),
        prow("2026-11-23", "rating", "strong sell or avoid", 10.48, 281, beat=72.2, **w2),
        prow("2026-11-23", "score", "under 50", 8.2, 1319, **w2), prow("2026-11-23", "tenure", "new", 1.0, 20, **w2),
        prow("2026-11-02", "all", "all", -2.14, 2944, beat=59.8, won_n=324, lost_n=297, **w4),
        prow("2026-11-02", "status", "WATCHLIST", -2.11, 2872, beat=59.7, won_n=322, lost_n=294, **w4),
        prow("2026-11-02", "status", "INVESTABLE", -3.52, 65, beat=60.0, won_n=2, lost_n=3, **w4),
        prow("2026-11-02", "rating", "reduce or sell", -0.49, 1693, beat=63.2, won_n=239, lost_n=143, **w4),
        prow("2026-11-02", "rating", "buy", -3.52, 65, beat=60.0, won_n=2, lost_n=3, **w4),
        prow("2026-11-02", "rating", "hold", -1.67, 933, beat=63.1, won_n=62, lost_n=38, **w4),
        prow("2026-11-02", "risk_out", "HIGH", -6.53, 833, beat=41.9, won_n=122, lost_n=214, **w4),
        prow("2026-11-02", "high", "within 10%", -1.57, 809, **w4),
    ]


def test_g1_the_page():
    p = sa.page_rows(page_rows_fixture(), "2026-12-03 16:00",
                     {"days": 32, "late": 2, "waiting": 1, "empty": 4,
                      "unresolved": {(D("2026-11-02"), "4W"): {"a price that was not a close": 4},
                                     (D("2026-11-02"), "1W"): {"no later row": 24},
                                     (D("2026-11-23"), "4W"): {"no later row": 9}}})
    assert all(len(r) == sa.WIDTH == 9 for r in p)
    cut = [[c for c in r if c != ""] for r in p]
    assert cut[0] == ["SELECTION AUDIT - what each restriction kept out, and what that group did next"]
    assert cut[1] == ["Built 2026-12-03 16:00 Riyadh | selection_audit %s | OBSERVE ONLY: nothing reads this page; it "
                      "changes no rating, gate, plan or order." % sa.__version__]
    assert cut[2] == ["US names of the Global_Markets page an account can trade (price 5 or more, market value 300 "
                      "million or more, 1 million dollars or more traded a day) | against SPY over the same sessions | "
                      "a large move is 15 points or more over or behind the market"]
    assert cut[3] == ["32 snapshot day(s) read, 2 left out (cut at or after 08:00 UTC) | 3 window(s) scored over 2 base "
                      "week(s), 1 waiting for the index, 4 without a closing price"]
    heads = [r[0] for r in cut if r and re.match(r"\d\. ", str(r[0]))]
    assert heads == [
        "1. EACH RESTRICTION OVER THE MONTHS (one 4W window a calendar month, the month's first with 15 investable "
        "names or more; against the investable names of the same window)",
        "2. ALTERNATIVE SETS OVER THE MONTHS (the same months; against the investable names of the same window; "
        "four weeks)",
        "3. SCORING CHECK - does each score rank the names? The top fifth of the tradable names by the score against "
        "the bottom fifth, over four weeks, one window a calendar month",
        "4. THE LATEST WINDOW OF ONE WEEK - the universe of 2026-11-23, read again on 2026-11-30 (the market: +5.58 %)",
        "5. THE LATEST WINDOW OF FOUR WEEKS - the universe of 2026-11-02, read again on 2026-11-30 (the market: -3.63 %)",
        "6. WEEK BY WEEK - the average over one week, the last 12 base weeks"]      # no two-week window: no section
    heads = heads[:1] + heads[3:]                         # sections 2 and 3: see V1
    i = cut.index([heads[0]])
    assert cut[i + 1] == ["Restriction", "Separate months read", "Months the names kept out did at least as well",
                          "Average gap to the investable names, points", "Names kept out, latest month",
                          "Their average, latest month %", "Investable names, latest month",
                          "Their average, latest month %", "Reading"]
    assert cut[i + 2] == ["Rated REDUCE or SELL", 1, 1, "+3.0", 1693, "-0.49", 65, "-3.52",
                          "1 of 1 separate month(s) read; a case to lift it needs 3"]
    assert cut[i + 5] == ["The conservative gate", 0, 0, "no separate month read yet"]
    assert cut[i + 7] == ["High risk, kept out", 1, 0, "-3.0", 833, "-6.53", 65, "-3.52",
                          "0 of 1 separate month(s) read; a case to lift it needs 3"]
    assert p[i + 5] == ["The conservative gate", 0, 0, "", "", "", "", "", "no separate month read yet"]
    assert len([r for r in cut[i + 2:i + 10] if r]) == 8 and cut[i + 10] == []

    j = cut.index([heads[1]])                             # the latest week: no investable name, every result known
    assert cut[j + 1] == ["Large moves: 60 name(s) ended 15 points or more over the market, 0 of them investable; "
                          "11 ended 15 or more behind it, 0 of them investable"]
    assert cut[j + 2] == ["Group", "Names", "Average %", "Points over the market", "Beat the market %",
                          "15 points or more over it %", "15 points or more behind it %"]
    body = cut[j + 3:cut.index([heads[2]]) - 1]
    assert body == [
        ["All tradable names"], ["all", 2841, "+6.34", "+0.76", "48", "2.1", "0.4"],
        ["By investability status"], ["WATCHLIST", 2823, "+6.38", "+0.80", "48", "2.1", "0.4"],
        ["BLOCKED", 18, "+0.00", "-5.58", "0", "0.0", "0.0"],           # never "-0.00"
        ["By the engine's rating"], ["reduce or sell", 1672, "+6.91", "+1.33", "55", "0.0", "0.0"],
        ["hold", 888, "+3.97", "-1.61", "27", "0.0", "0.0"],
        ["strong sell or avoid", 281, "+10.48", "+4.90", "72", "0.0", "0.0"],
        ["By overall-score band"], ["under 50", 1319, "+8.20", "+2.62", "50", "0.0", "0.0"]]   # an unknown cut: no line
    k = cut.index([heads[2]])
    assert cut[k + 1] == ["Names of the base snapshot without a result, left out of every average: 4 (4 a price that "
                          "was not a close)"]
    assert cut[k + 2] == ["Large moves: 324 name(s) ended 15 points or more over the market, 2 of them investable; "
                          "297 ended 15 or more behind it, 3 of them investable"]
    four = cut[k + 4:cut.index([heads[3]]) - 1]
    assert four[:4] == [["All tradable names"], ["all", 2944, "-2.14", "+1.49", "60", "11.0", "10.1"],
                        ["By investability status"], ["WATCHLIST", 2872, "-2.11", "+1.52", "60", "11.2", "10.2"]]
    assert four[4] == ["INVESTABLE", 65, "-3.52", "+0.11", "60", "3.1", "4.6"]
    assert four[5:9] == [["By the engine's rating"], ["reduce or sell", 1693, "-0.49", "+3.14", "63", "14.1", "8.4"],
                         ["hold", 933, "-1.67", "+1.96", "63", "6.6", "4.1"],          # by names, then by the name
                         ["buy", 65, "-3.52", "+0.11", "60", "3.1", "4.6"]]
    assert four[9:] == [["By risk bucket, the names kept out only"], ["HIGH", 833, "-6.53", "-2.90", "42", "14.6", "25.7"],
                        ["By distance under the 52-week high"], ["within 10%", 809, "-1.57", "+2.06", "50", "0.0", "0.0"]]
    m = cut.index([heads[3]])
    assert cut[m + 1] == ["Universe of", "The market %", "Investable names", "Investable %", "Rated HOLD %",
                          "Rated REDUCE or SELL %", "Rated STRONG SELL or AVOID %", "All tradable names %"]
    assert cut[m + 2] == ["2026-11-02", "-2.70", 65, "-2.74", "-1.13", "-0.62", "-5.91", "-1.28"]
    assert cut[m + 3] == ["2026-11-23", "+5.58", 0, "none", "+3.97", "+6.91", "+10.48", "+6.34"]
    assert cut[m + 4] == [] and cut[m + 5][0].startswith("How to read: each base week is the engine's own universe")
    assert ("Only a snapshot cut before 08:00 UTC is read, and in it only a price refreshed after the close of that "
            "session (21:05 UTC)") in cut[m + 5][0] and "factor of 3, is left out. Every set is formed from the base " \
        "snapshot before any result is known: a name without a result stays in its set, unresolved, and is never " \
        "replaced by the next one." in cut[m + 5][0]
    assert cut[m + 6][0].endswith("3 such separate months make a case to lift it; fewer make none. A month is read "
                                  "only when it has 15 investable names or more. The page decides nothing: lifting a "
                                  "restriction is the owner's.")
    assert cut[m + 7][0].startswith("The alternative sets are read the same way, four weeks only: the eligible pool "
                                    "is the names of 2 billion or more, not rated STRONG SELL or AVOID and within 30% "
                                    "of their 52-week high, with a sector; the best overall scores are the 2 highest")
    assert cut[m + 8][0].startswith("The scoring check ranks the tradable names of each month's four-week window by "
                                    "each score into five equal fifths") and "3 months make a reading." in cut[m + 8][0]
    assert cut[m + 9] == ["A group under 15 names is not shown, the investable names and the alternative sets excepted. "
                          "A window waits for the index when a session it needs is not archived yet."] and len(cut) == m + 10

    # the week table keeps the last twelve base weeks, and a missing other group is a blank, not "none"
    many = [prow((D("2026-06-01") + dt.timedelta(days=7 * i)).isoformat(), "all", "all", float(i), hz="1W", mkt=1.0)
            for i in range(14)]
    wk = [[c for c in r if c != ""] for r in sa.page_rows(many, "s")]
    t = next(n for n, r in enumerate(wk) if r and str(r[0]).startswith("5. WEEK BY WEEK"))
    assert [r[0] for r in wk[t + 2:t + 14]] == [(D("2026-06-15") + dt.timedelta(days=7 * i)).isoformat() for i in range(12)]
    assert wk[t + 2] == ["2026-06-15", "+1.00", 0, "none", "+2.00"] and wk[t + 14] == []
    assert sa.page_rows(many, "s")[t + 2][:8] == ["2026-06-15", "+1.00", 0, "none", "", "", "", "+2.00"]
    empty = [[c for c in r if c != ""] for r in sa.page_rows([], "s")]
    assert empty[3] == ["0 snapshot day(s) read, 0 left out (cut at or after 08:00 UTC) | 0 window(s) scored over 0 base "
                        "week(s), 0 waiting for the index, 0 without a closing price"]
    assert [str(r[0])[:3] for r in empty if r and re.match(r"\d\. ", str(r[0]))] == ["1. ", "2. ", "3. "]   # always shown
    assert sa._f(None) == "" and sa._f(-0.004, 2) == "+0.00" and sa._f(0.004, 2, False) == "0.00"
    assert sa._f(1234.5) == "+1,234.5" and sa._f(-0.05, 1) == "-0.1" and sa._f(48.2, 0, False) == "48"


# ----------------------------------------------------------------------------- N1
AUDIT = [
    arow("2026-11-01", "4W", "all", "all", 300, -2.0, 180, 30, 25),
    arow("2026-11-01", "4W", "status", "WATCHLIST", 280, -1.9, 170, 29, 24),
    arow("2026-11-01", "4W", "status", "INVESTABLE", 20, -3.5, 10, 1, 1),
    arow("2026-11-01", "4W", "rating", "reduce or sell", 150, -0.5, 95, 21, 12),
    arow("2026-11-01", "4W", "rating", "hold", 80, -1.7, 50, 5, 3),
    arow("2026-11-01", "4W", "rating", "strong sell or avoid", 30, -14.0, 7, 2, 13),
    urow("2026-11-01", "4W", "a price that was not a close", 4), urow("2026-11-01", "4W", "no later row", 1),
    arow("2026-11-01", "1W", "all", "all", 300, -1.3, 190, 18, 17),
    arow("2026-11-01", "1W", "status", "INVESTABLE", 20, -2.7, 13, 0, 1),
    urow("2026-11-01", "1W", "a price that was not a close", 24),
    arow("2026-11-22", "1W", "all", "all", 290, 6.3, 140, 6, 1),
    arow("2026-11-22", "1W", "rating", "reduce or sell", 170, 6.9, 94, 3, 1),
    arow("2026-10-25", "1W", "all", "all", 290, 1.0, 1, 1, 1),                     # of no planned window
]


class _Query:
    def __init__(self, days=None, index=None, audit=None, error=None):
        self.sql, self.error = [], error
        self.days = DAYS if days is None else days
        self.index = INDEX if index is None else index
        self.audit = AUDIT if audit is None else audit

    def __call__(self, session, project, location, sql):
        assert (project, location) == ("project-2e3530e6-2311-4aa3-b36", "US")
        self.sql.append(sql)
        if self.error and len(self.sql) >= self.error[0]:
            raise self.error[1]
        if ".global_markets` " in sql:
            late = [{"d": "2026-12-02", "n": "6609", "early": "0"}] if D("2026-12-03") in self.days else []
            return [{"d": d.isoformat(), "n": "6602", "early": "6602"} for d in self.days] + late
        if ".market_series_daily` " in sql:
            return [{"d": d.isoformat(), "c": str(c)} for d, c in self.index.items()]
        if ".v_universe` " in sql:
            return deepcopy(self.audit)
        raise AssertionError("unexpected query")


def at(day, hour=7):
    return dt.datetime.combine(D(day), dt.time(hour, 0), tzinfo=UTC)


def test_n1_nothing_is_written(monkeypatch, capsys):
    q, b = _Query(), Book({"Selection_Audit": Sheet([["old"]])})
    monkeypatch.setenv("TFB_SELECTION_AUDIT", "off")
    assert sa.run_once(False, book=b, session=object(), query=q, now=at("2026-12-03")) == 0 and q.sql == []
    monkeypatch.setenv("TFB_SELECTION_AUDIT", "on")
    monkeypatch.setenv("TFB_BQ_DATASET", "bad`; DROP")
    assert sa.run_once(False, book=b, session=object(), query=q, now=at("2026-12-03")) == 2 and q.sql == []
    monkeypatch.setenv("TFB_BQ_DATASET", "tfb_archive")
    for nth in (1, 2, 3):                                    # each of the three reads may fail
        q = _Query(error=(nth, RuntimeError("HTTP 403")))
        assert sa.run_once(False, book=b, session=object(), query=q, now=at("2026-12-03")) == 2 and len(q.sql) == nth
    assert sa.run_once(False, book=b, session=object(), query=_Query(days=[]), now=at("2026-11-20")) == 2
    q = _Query(days=span("2026-11-02", "2026-11-06"))        # one week of snapshots: no window has ended
    assert sa.run_once(False, book=b, session=object(), query=q, now=at("2026-11-06")) == 0 and len(q.sql) == 2
    q = _Query(audit=[arow("2026-11-01", "4W", "all", "all", 300, -2.0)] * sa.MAX_READ)
    assert sa.run_once(False, book=b, session=object(), query=q, now=at("2026-12-03")) == 2
    q = _Query(audit=[arow("2026-10-25", "1W", "all", "all", 290, 1.0),
                      urow("2026-11-01", "1W", "a price that was not a close", 2900)])
    assert sa.run_once(False, book=b, session=object(), query=q, now=at("2026-12-03")) == 2    # no name has a result
    assert b.tabs["Selection_Audit"].values == [["old"]] and sa.MAX_READ == 5000
    out = capsys.readouterr().out
    assert "TFB_SELECTION_AUDIT is off: nothing read, nothing written" in out and "malformed" in out
    assert out.count("ERROR: RuntimeError: HTTP 403; nothing written") == 3
    assert "ERROR: no snapshot day read (0 left out, cut late); nothing written" in out
    assert "DAYS 5 snapshot day(s) read, 0 left out (cut late); 28 index session(s); 0 window(s) ready, 0 waiting" in out
    assert "no window has a result yet: nothing written" in out
    assert "ERROR: the read filled one result page (5000 rows); nothing written" in out
    assert "ERROR: no audit row; the previous tab is left in place" in out
    # a capped read one row short of the page is scored
    q = _Query(audit=[arow("2026-11-01", "4W", "all", "all", 300, -2.0)] * (sa.MAX_READ - 1))
    assert sa.run_once(True, book=b, session=object(), query=q, now=at("2026-12-03")) == 0


def test_n1_a_chained_run_scores_only_what_is_new(capsys):
    b = Book({"Selection_Audit": Sheet([["old"]])})
    # the newest window ended on 29 Nov: scored on that day and the day after, then left alone
    for day, reads in (("2026-11-29", 3), ("2026-11-30", 3), ("2026-12-01", 2), ("2026-12-03", 2)):
        q = _Query(days=[d for d in DAYS if d <= D(day)])
        assert sa.run_once(True, True, book=b, session=object(), query=q, now=at(day)) == 0 and len(q.sql) == reads, day
    out = capsys.readouterr().out
    assert out.count("nothing new: the newest window ended 2026-11-29; the page is left as it is") == 2
    q = _Query()                                             # a dispatch always scores
    assert sa.run_once(True, False, book=b, session=object(), query=q, now=at("2026-12-03")) == 0 and len(q.sql) == 3
    assert b.tabs["Selection_Audit"].values == [["old"]]
    # the day is the run's own UTC day: 23:00 UTC on 30 Nov is still the day after
    q = _Query(days=[d for d in DAYS if d <= D("2026-11-30")])
    assert sa.run_once(True, True, book=b, session=object(), query=q, now=at("2026-11-30", 23)) == 0 and len(q.sql) == 3


def test_n1_the_run(monkeypatch, capsys):
    b, q = Book({"Selection_Audit": Sheet([["old"]])}), _Query()
    assert sa.run_once(True, book=b, session=object(), query=q, now=at("2026-12-03")) == 0      # a dry run
    assert b.tabs["Selection_Audit"].values == [["old"]]
    windows, _ = sa.plan(DAYS, INDEX)
    assert q.sql == [sa.sql_days(DS, D("2026-06-04")), sa.sql_index(DS, D("2026-05-25")), sa.sql_audit(DS, windows)]
    out = capsys.readouterr().out
    assert "DAYS 32 snapshot day(s) read, 1 left out (cut late); 28 index session(s); 8 window(s) ready, 0 waiting" in out
    assert ("RECORD 10 row(s) over 3 window(s), 5 without a closing price; name-windows without a result: 29 (1 no "
            "later row, 28 a price that was not a close); 1 separate month(s); 0 restriction(s) with a case to lift; "
            "0 alternative set(s) with a case; 0 of 10 score(s) ranking the wrong way") in out
    assert re.search(r"dry run: \d+ line\(s\) computed, nothing written", out)

    b = Book({})                                             # the tab is made when it is not there
    assert sa.run_once(False, book=b, session=object(), query=_Query(), now=at("2026-12-03", 13)) == 0
    got = [[c for c in r if c != ""] for r in b.tabs["Selection_Audit"].values]
    assert got[0][0].startswith("SELECTION AUDIT") and "Built 2026-12-03 16:00 Riyadh" in got[1][0]
    assert got[3] == ["32 snapshot day(s) read, 1 left out (cut at or after 08:00 UTC) | 3 window(s) scored over 2 base "
                      "week(s), 0 waiting for the index, 5 without a closing price"]
    assert ["Names of the base snapshot without a result, left out of every average: 5 (1 no later row, 4 a price "
            "that was not a close)"] in got
    assert not [r for r in got if r and "24 (24 a price" in str(r[0])]                    # 1 Nov is not the latest week
    assert ["Rated REDUCE or SELL", 1, 1, "+3.0", 150, "-0.50", 20, "-3.50",
            "1 of 1 separate month(s) read; a case to lift it needs 3"] in got
    assert ["Rated STRONG SELL or AVOID", 1, 0, "-10.5", 30, "-14.00", 20, "-3.50",
            "0 of 1 separate month(s) read; a case to lift it needs 3"] in got
    assert ["reduce or sell", 150, "-0.50", "-19.73", "63", "14.0", "8.0"] in got        # the market: 124 / 104 - 1
    assert ["2026-11-22", "+4.20", 0, "none", "+6.90", "+6.30"] in got and ["2026-11-01", "+4.81", 20, "-2.70", "-1.30"] in got
    out = capsys.readouterr().out
    assert re.search(r"wrote the Selection_Audit tab \(\d+ line\(s\)\)", out) and "ERROR" not in out

    # the weeks read: 26 by default, 4 to 40
    for raw, want in (("", 26), ("8", 8), ("2", 4), ("99", 40), ("x", 26), ("12.0", 12)):
        monkeypatch.setenv("TFB_AUDIT_WEEKS", raw)
        assert sa.weeks() == want
    monkeypatch.setenv("TFB_AUDIT_WEEKS", "8")
    q = _Query()
    assert sa.run_once(True, book=b, session=object(), query=q, now=at("2026-12-03")) == 0
    assert q.sql[0] == sa.sql_days(DS, D("2026-10-08")) and q.sql[1] == sa.sql_index(DS, D("2026-09-28"))

    class Boom(Book):
        def worksheet(self, name):
            raise RuntimeError("quota")

    assert sa.run_once(False, book=Boom({}), session=object(), query=_Query(), now=at("2026-12-03")) == 2
    assert "ERROR: RuntimeError: quota; the tab was not written" in capsys.readouterr().out
    for flag, want in (("off", False), ("0", False), ("false", False), ("no", False), (" OFF ", False), ("on", True),
                       ("", True), ("1", True)):
        monkeypatch.setenv("TFB_SELECTION_AUDIT", flag)
        assert sa.enabled() is want


def test_n1_main_parses_its_flags(monkeypatch):
    seen = []
    monkeypatch.setattr(sa, "run_once", lambda dry, if_new, **kw: seen.append((dry, if_new)) or 0)
    assert sa.main([]) == 0 and sa.main(["--dry-run"]) == 0 and sa.main(["--if-new"]) == 0
    assert sa.main(["--if-new", "--dry-run"]) == 0
    assert seen == [(False, False), (True, False), (False, True), (True, True)]


# ----------------------------------------------------------------------------- Y1
def test_y1_workflow_pin_and_lane():
    wf = yaml.safe_load((ROOT / ".github/workflows/selection_audit.yml").read_text(encoding="utf-8"))
    on = wf.get(True) or wf.get("on")
    assert on["workflow_run"]["workflows"] == ["🗄️ BigQuery Archive", "🌍 BigQuery Market Series"]
    assert on["workflow_run"]["branches"] == ["main"] and "schedule" not in on
    assert list(on["workflow_dispatch"]["inputs"]) == ["dry_run"]
    assert wf["permissions"] == {"contents": "read"}
    job = wf["jobs"]["audit"]
    assert "github.event.workflow_run.conclusion == 'success'" in job["if"]
    env = {}
    for step in job["steps"]:
        env.update(step.get("env") or {})
    assert env["TFB_SELECTION_AUDIT"] == "${{ vars.TFB_SELECTION_AUDIT || 'on' }}"
    assert env["TFB_AUDIT_WEEKS"] == "${{ vars.TFB_AUDIT_WEEKS || '26' }}"
    assert env["TFB_BQ_DATASET"] == "${{ vars.TFB_BQ_DATASET || 'tfb_archive' }}"
    assert not [k for k in env if "EODHD" in k or "IBKR" in k or "TOKEN" in k]
    run = next(s["run"] for s in job["steps"] if "python scripts/selection_audit.py" in (s.get("run") or ""))
    # a chained run scores only what is new; a dispatch always scores, or computes without writing
    assert re.search(r'if \[\[ "\$EVENT_NAME" == "workflow_dispatch" \]\]; then\n\s+if \[\[ "\$IN_DRY_RUN" == "true" \]\]; '
                     r'then\n\s+ARGS\+=\(--dry-run\)\n\s+fi\nelse\n\s+ARGS\+=\(--if-new\)\nfi\n', run)
    for name in on["workflow_run"]["workflows"]:             # the two it follows exist under these names
        assert any("name: %s\n" % name in p.read_text(encoding="utf-8") for p in (ROOT / ".github/workflows").glob("*.yml"))
    manifest = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("selection_audit", "%s", "selection audit")' % sa.__version__ in manifest
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_earnings_expectations.py \\\n            tests/test_selection_audit.py \\\n" in ci


# ----------------------------------------------------------------------------- S1 (v1.1.0)
def test_s1_by_sector():
    w4 = dict(hz="4W", mkt=-3.63, end=D("2026-11-29"))
    rows = page_rows_fixture() + [
        prow("2026-11-02", "sector", "Financial Services", -1.0, 600, beat=62.0, won_n=40, **w4),
        prow("2026-11-02", "sector_inv", "Financial Services", -2.5, 40, won_n=1, **w4),
        prow("2026-11-02", "sector", "Technology", -6.54, 418, beat=40.0, won_n=60, **w4),
        prow("2026-11-02", "sector_inv", "Technology", 3.0, 1, won_n=1, **w4),
        prow("2026-11-02", "sector", "Utilities", 1.16, 76, beat=70.0, won_n=2, **w4),
        prow("2026-11-02", "sector", "Healthcare", 0.58, 418, beat=55.0, won_n=70, **w4),   # same count: by name
        prow("2026-11-02", "sector_inv", "Healthcare", 1.4, 2, won_n=1, **w4),
        prow("2026-10-26", "sector", "Technology", 9.0, 400, **w4),                           # an older window
        prow("2026-10-26", "sector_inv", "Utilities", 2.0, 9, **w4),                          # its investable
        prow("2026-11-09", "sector", "Energy", 1.0, 160, hz="1W", mkt=1.0),                  # a later, other horizon
        prow("2026-11-09", "sector_inv", "Utilities", 1.0, 3, hz="1W", mkt=1.0),
    ]
    got = sa.sector_rows(rows)
    assert [r["sector"] for r in got] == ["Financial Services", "Healthcare", "Technology", "Utilities"]
    assert got[0] == {"base": D("2026-11-02"), "sector": "Financial Services", "n": 600, "avg": -1.0, "mkt": -3.63, "beat": 62.0, "won_n": 40,
                      "inv_n": 40, "inv_avg": -2.5, "inv_won": 1}
    assert got[3]["inv_n"] == 0 and got[3]["inv_avg"] is None and got[3]["inv_won"] == 0
    assert sa.sector_rows([r for r in rows if r["cut"] != "sector"]) == []
    assert sa.spread_reading(got) == ("Investable names: 43; 40 of them (93%) in Financial Services; 1 of the 4 "
                                      "sectors had none.")
    assert sa.spread_reading(got[2:]) == "Investable names: 1; 1 of them (100%) in Technology; 1 of the 2 sectors had none."
    assert sa.spread_reading(got[3:]) == "No name was investable in any sector."
    assert sa.spread_reading([dict(got[0], inv_n=2), dict(got[1], inv_n=1)]).startswith(
        "Investable names: 3; 2 of them (67%) in")                  # rounded, not cut
    tie = [dict(got[3], inv_n=5), dict(got[0], inv_n=5)]           # a tie goes to the larger sector
    assert sa.spread_reading(tie).startswith("Investable names: 10; 5 of them (50%) in Financial Services;")
    p = [[c for c in r if c != ""] for r in sa.page_rows(rows, "s")]
    heads = [r[0] for r in p if r and re.match(r"\d\. ", str(r[0]))]
    assert heads[5] == "6. BY SECTOR - the latest 4W window, the universe of 2026-11-02 (the market: -3.63 %)"
    assert heads[6].startswith("7. WEEK BY WEEK")
    i = p.index([heads[5]])
    assert p[i + 1] == ["Investable names: 43; 40 of them (93%) in Financial Services; 1 of the 4 sectors had none."]
    assert p[i + 4] == ["Healthcare", 418, "+0.58", "+4.21", "55", 70, 2, "+1.40", 1]
    assert p[i + 2] == ["Sector", "Names", "Average %", "Points over the market", "Beat the market %",
                        "15 points or more over it", "Investable names", "Their average %",
                        "Of those 15 points over it, investable"]
    assert p[i + 3] == ["Financial Services", 600, "-1.00", "+2.63", "62", 40, 40, "-2.50", 1]
    assert p[i + 5] == ["Technology", 418, "-6.54", "-2.91", "40", 60, 1, "+3.00", 1]
    assert p[i + 6] == ["Utilities", 76, "+1.16", "+4.79", "70", 2, 0, "none", 0]
    assert p[i + 7] == []
    assert sa.MAIN == "4W" and [c for c, _ in sa.SECTOR_CUTS] == ["sector", "sector_inv"]
    assert not any(c in ("sector", "sector_inv") for c, _ in sa.CUT_TITLE)   # not repeated in the window tables


# ----------------------------------------------------------------------------- V1 (v1.2.0)
def test_v1_the_read():
    windows, _ = sa.plan(DAYS, INDEX)
    q = sa.sql_audit(DS, windows)
    assert (sa.ARM_CAP, sa.ARM_OFF_HIGH, sa.ARM_PER_SECTOR, sa.FIFTHS) == (2e9, -30.0, 2, 5)
    assert [k for k, _, _ in sa.FACTORS] == ["overall", "sector_adj", "momentum", "quality", "value", "growth", "risk",
                                              "high", "forecast_1m", "confidence"]
    assert [c for _, c, _ in sa.FACTORS] == ["overall_score", "sector_adj_score", "momentum_score", "quality_score",
                                              "value_score", "growth_score", "risk_score", "from_52w_high_pct",
                                              "expected_roi_1m_pct", "forecast_confidence_pts"]
    # the pool and the ranks are read at four weeks only, from the clean names
    assert ("j3 AS (SELECT *, cap >= 2000000000 AND IFNULL(reco, '') NOT IN ('STRONG_SELL', 'AVOID') AND off_high >= -30 "
            "AND IFNULL(sec, '') != '' AS elig FROM j1 WHERE hz = '4W'), ") in q        # v1.3.0: frozen at entry, from j1
    assert ("j4 AS (SELECT *, IF(elig, ROW_NUMBER() OVER (PARTITION BY d0, elig, sec ORDER BY score DESC, symbol), NULL) "
            "AS rk, NTILE(5) OVER (PARTITION BY d0, f_overall IS NULL ORDER BY f_overall) AS q_overall, ") in q
    for k, _, _ in sa.FACTORS:                   # a name without the score is ranked apart, and never counted
        assert "NTILE(5) OVER (PARTITION BY d0, f_%s IS NULL ORDER BY f_%s) AS q_%s" % (k, k, k) in q
        assert ("('factor', CASE WHEN f_%s IS NULL THEN NULL WHEN q_%s = 5 THEN '%s top' WHEN q_%s = 1 THEN '%s bottom' END)"
                % (k, k, k, k, k)) in q
    # one read of j4 (a CTE named again is computed again: 23 unions of it ran over ten minutes on 3 Dec)
    assert q.count("FROM j4") == 1 and q.count("FROM j3") == 1
    assert (" UNION ALL SELECT d0, hz, x.cut, x.grp, ret, mkt FROM j4, UNNEST([STRUCT('rating_large' AS cut, "
            "IF(reco IN ('REDUCE', 'SELL') AND risk IN ('LOW', 'MODERATE') AND cap >= 2000000000, "
            "'reduce or sell, large, low or moderate risk', NULL) AS grp), ('arm', IF(elig, 'eligible', NULL)), "
            "('arm', IF(rk <= 2, 'top per sector', NULL)), ('factor', ") in q
    assert "('factor', CASE WHEN f_confidence IS NULL THEN NULL WHEN q_confidence = 5 THEN 'confidence top' WHEN " \
           "q_confidence = 1 THEN 'confidence bottom' END)]) AS x UNION ALL SELECT d0, hz, 'unresolved' AS cut" in q
    assert "OR cut IN ('unresolved', 'sector_inv', 'arm') " in q          # the sets are shown at any size
    assert not WRITES.search(q)


def vrows():
    """Four months of 4-week windows with the two sets and three scores; a 1W row and a lone top fifth are noise."""
    r = []
    for base, inv, pool, top2, (o_t, o_b), (m_t, m_b), (g_t, g_b) in (
            ("2026-11-02", -3.5, -0.4, -2.3, (1.0, -3.5), (3.3, -2.8), (-3.2, 2.2)),
            ("2026-11-09", 9.0, -9.0, -9.0, (-9.0, 9.0), (-9.0, 9.0), (-9.0, 9.0)),    # the month's second base: unread
            ("2026-12-07", 2.0, 2.0, 1.0, (1.0, 2.0), (1.0, 3.0), (1.0, 2.0)),
            ("2027-01-04", 1.0, 0.5, 4.0, (0.0, 0.0), (2.0, 1.0), (0.5, 1.0)),
            ("2027-02-01", 6.0, 7.0, 6.0, (1.5, -1.0), (2.0, -2.0), (0.0, 4.0))):
        r += [prow(base, "status", "INVESTABLE", inv, 66), prow(base, "arm", "eligible", pool, 1345),
              prow(base, "arm", "top per sector", top2, 22),
              prow(base, "factor", "overall top", o_t, 588), prow(base, "factor", "overall bottom", o_b, 589),
              prow(base, "factor", "momentum top", m_t, 588), prow(base, "factor", "momentum bottom", m_b, 589),
              prow(base, "factor", "growth top", g_t, 558), prow(base, "factor", "growth bottom", g_b, 559)]
    r += [prow("2026-11-02", "factor", "overall top", 99.0, 500, hz="1W"),
          prow("2027-03-01", "factor", "value top", 5.0, 500),                             # no bottom fifth: unread
          prow("2027-03-01", "rating_large", "reduce or sell, large, low or moderate risk", 5.19, 814)]
    return r


def test_v1_the_sets_and_the_scores():
    rows = vrows()
    arms = {r["name"]: r for r in sa.restriction_rows(rows, sa.ARMS)}
    assert list(arms) == [n for n, _ in sa.ARMS] == [
        "The eligible pool: 2 billion or more, not rated STRONG SELL or AVOID, within 30% of the 52-week high",
        "The 2 best overall scores of each sector in that pool"]
    pool = arms[sa.ARMS[0][0]]                    # +3.1, 0.0 (level counts), -0.5, +1.0
    assert (pool["months"], pool["ok"]) == (4, 3) and pool["gap"] == pytest.approx((3.1 + 0.0 - 0.5 + 1.0) / 4)
    assert pool["last"]["avg"] == 7.0 and pool["last_inv"]["avg"] == 6.0
    top2 = arms[sa.ARMS[1][0]]                    # +1.2, -1.0, +3.0, 0.0
    assert (top2["months"], top2["ok"]) == (4, 3)
    assert sa.arm_reading(pool) == ("it did at least as well as the investable names in 3 separate months: a case to "
                                    "follow it as a paper arm, for the owner to decide")
    assert sa.arm_reading({"months": 2, "ok": 1}) == "1 of 2 separate month(s) read; a case needs 3"
    assert sa.arm_reading({"months": 0, "ok": 0}) == "no separate month read yet"
    rest = {r["name"]: r for r in sa.restriction_rows(rows)}
    assert rest["Rated REDUCE or SELL, 2 billion or more, low or moderate risk"]["months"] == 0   # no investable that month

    got = {r["key"]: r for r in sa.factor_rows(rows)}
    assert list(got) == [k for k, _, _ in sa.FACTORS]
    o, m, g = got["overall"], got["momentum"], got["growth"]
    assert (o["months"], o["ok"]) == (4, 2) and o["gap"] == pytest.approx((4.5 - 1.0 + 0.0 + 2.5) / 4)  # level is no win
    assert o["top"]["avg"] == 1.5 and o["bottom"]["avg"] == -1.0 and o["top"]["base"] == D("2027-02-01")
    assert (m["months"], m["ok"]) == (4, 3) and (g["months"], g["ok"]) == (4, 0)
    assert got["value"]["months"] == 0 and got["value"]["gap"] is None and got["value"]["top"] is None
    assert sa.factor_reading(m) == "ranks the names the right way in 3 of 4 months"
    assert sa.factor_reading(g) == ("ranks the names the wrong way in 4 of 4 months: a case to review its weight, for "
                                    "the owner to decide")
    assert sa.factor_reading(o) == "mixed: the right way in 2 of 4 months"
    assert sa.factor_reading(got["value"]) == "0 separate month(s) read; a reading needs 3"
    assert sa.factor_reading({"months": 3, "ok": 2}).startswith("ranks the names the right way in 2 of 3")   # two of three
    assert sa.factor_reading({"months": 3, "ok": 1}).startswith("ranks the names the wrong way in 2 of 3")   # one of three
    assert sa.factor_reading({"months": 5, "ok": 2}) == "mixed: the right way in 2 of 5 months"
    assert sa.factor_reading({"months": 2, "ok": 2}) == "2 separate month(s) read; a reading needs 3"

    p = [[c for c in r if c != ""] for r in sa.page_rows(rows, "s")]
    i = next(n for n, r in enumerate(p) if r and str(r[0]).startswith("2. ALTERNATIVE SETS"))
    assert p[i + 1] == ["Set", "Separate months read", "Months it did at least as well",
                        "Average gap to the investable names, points", "Names, latest month",
                        "Their average, latest month %", "Investable names, latest month",
                        "Their average, latest month %", "Reading"]
    assert p[i + 2] == [sa.ARMS[0][0], 4, 3, "+0.9", 1345, "+7.00", 66, "+6.00", sa.arm_reading(pool)]
    assert p[i + 3][:4] == [sa.ARMS[1][0], 4, 3, "+0.8"] and p[i + 5] == []
    assert p[i + 4] == ["Frozen at entry: each set is chosen from every tradable name of the base snapshot before any "
                        "later price is known; latest month, names in a set without a result (left out, not replaced): "
                        "0 of 1345; 0 of 22"]
    j = next(n for n, r in enumerate(p) if r and str(r[0]).startswith("3. SCORING CHECK"))
    assert p[j + 1] == ["Score", "Separate months read", "Months the top fifth did better",
                        "Average gap, top fifth over bottom fifth, points", "Latest month", "Top fifth, latest month %",
                        "Bottom fifth, latest month %", "Names in each fifth, latest month", "Reading"]
    assert p[j + 2] == ["Overall score", 4, 2, "+1.5", "2027-02-01", "+1.50", "-1.00", 588,
                        "mixed: the right way in 2 of 4 months"]
    assert p[j + 7] == ["Growth score", 4, 0, "-2.7", "2027-02-01", "+0.00", "+4.00", 558, sa.factor_reading(g)]
    assert p[j + 6] == ["Value score", 0, 0, "0 separate month(s) read; a reading needs 3"]
    assert len(p[j + 2:j + 12]) == 10 and p[j + 13] == []
    assert p[j + 12] == ["Frozen at entry: the fifths are cut from every tradable name of the base snapshot before any "
                         "later price is known; latest month, names in a fifth without a result (left out, not "
                         "replaced): 0 of 3471"]
    assert sa.page_rows(rows, "s")[j + 6] == ["Value score", 0, 0, "", "", "", "", "", "0 separate month(s) read; a reading needs 3"]


def test_v1_the_run_log_names_no_symbol(capsys):
    audit = AUDIT + [arow("2026-11-01", "4W", "arm", "eligible", 140, 1.0, 90, 3, 2),
                     arow("2026-11-01", "4W", "arm", "top per sector", 22, -1.0, 12, 0, 1),
                     arow("2026-11-01", "4W", "factor", "growth top", 60, -3.0), arow("2026-11-01", "4W", "factor", "growth bottom", 60, 2.0)]
    b = Book({})
    assert sa.run_once(False, book=b, session=object(), query=_Query(audit=audit), now=at("2026-12-03")) == 0
    out = capsys.readouterr().out
    assert ("1 separate month(s); 0 restriction(s) with a case to lift; 0 alternative set(s) with a case; 0 of 10 "
            "score(s) ranking the wrong way") in out                     # one month: no reading yet
    got = [[c for c in r if c != ""] for r in b.tabs["Selection_Audit"].values]
    assert [sa.ARMS[0][0], 1, 1, "+4.5", 140, "+1.00", 20, "-3.50", "1 of 1 separate month(s) read; a case needs 3"] in got
    assert ["Growth score", 1, 0, "-5.0", "2026-11-01", "-3.00", "+2.00", 60, "1 separate month(s) read; a reading needs 3"] in got
    assert not re.search(r"\b[A-Z]{1,5}\.US\b", out)


# ----------------------------------------------------------------------------- F1 (v1.3.0)
def test_f1_frozen_at_entry():
    windows, _ = sa.plan(DAYS, INDEX)
    q = sa.sql_audit(DS, windows)
    # the ranks and the fifths are computed on j1 (every tradable name of the base snapshot, with or without a result),
    # never on j (the names with a result): a missing later price can no longer move the next name into a seat
    i3, i4 = q.index("j3 AS ("), q.index("j4 AS (")
    assert q[i3:i4].endswith("FROM j1 WHERE hz = '4W'), ") and "FROM j " not in q[i3:i4]
    assert "ROW_NUMBER() OVER (PARTITION BY d0, elig, sec ORDER BY score DESC, symbol)" in q[i4:]
    assert "LEFT JOIN snap b ON b.d = w.d1 AND b.symbol = a.symbol" in q and " JOIN snap b ON b.d = w.d1 AND b.symbol" \
        not in q.replace("LEFT JOIN snap b", "")
    # a name without a result: no return (left out of the average and of every share), counted in unres
    assert "IF(unres IS NULL, (p1 / p0 - 1) * 100, NULL) AS ret" in q and "COUNT(ret) AS n" in q
    assert "COUNTIF(ret IS NULL) AS unres" in q and "COUNTIF(ret > mkt) AS beat" in q
    # the regular cuts read only the names with a result, as before
    assert q.count("ret, mkt FROM j UNION ALL") == 8 and "j AS (SELECT * FROM j1 WHERE unres IS NULL)" in q

    rows = vrows()
    for r in rows:
        if (r["cut"], r["grp"], r["base"]) == ("arm", "top per sector", D("2027-02-01")):
            r.update(n=21, unres=1)
        if (r["cut"], r["base"]) == ("factor", D("2027-02-01")):
            r["unres"] = 2
    p = [[c for c in x if c != ""] for x in sa.page_rows(rows, "s")]
    assert ["Frozen at entry: each set is chosen from every tradable name of the base snapshot before any later price "
            "is known; latest month, names in a set without a result (left out, not replaced): 0 of 1345; 1 of 22"] in p
    assert ["Frozen at entry: the fifths are cut from every tradable name of the base snapshot before any later price "
            "is known; latest month, names in a fifth without a result (left out, not replaced): 12 of 3483"] in p


def test_f1_a_set_whose_every_name_is_unresolved():
    """Codex review on #1160: a set with no name resolved is kept for the frozen-at-entry count, never averaged."""
    windows = [{"base": D("2026-11-02"), "hz": "4W", "end": D("2026-11-30"), "mkt": -3.63}]
    got, _ = sa.parse([arow("2026-11-02", "4W", "arm", "top per sector", 0, None, unres=22),
                       arow("2026-11-02", "4W", "status", "INVESTABLE", None, None, unres=3),
                       arow("2026-11-02", "4W", "arm", "eligible", 0, None),             # nothing at all: dropped
                       arow("2026-11-02", "4W", "arm", "eligible", 0, 1.0)], windows)    # an average of no name: dropped
    assert got == [
        {"base": D("2026-11-02"), "hz": "4W", "end": D("2026-11-30"), "mkt": -3.63, "cut": "arm",
         "grp": "top per sector", "n": 0, "avg": None, "beat": 0.0, "won_n": 0, "lost_n": 0, "won": 0.0, "lost": 0.0,
         "unres": 22},
        {"base": D("2026-11-02"), "hz": "4W", "end": D("2026-11-30"), "mkt": -3.63, "cut": "status",
         "grp": "INVESTABLE", "n": 0, "avg": None, "beat": 0.0, "won_n": 0, "lost_n": 0, "won": 0.0, "lost": 0.0,
         "unres": 3}]

    rows = vrows()
    for r in rows:
        if (r["cut"], r["grp"], r["base"]) == ("arm", "top per sector", D("2027-02-01")):
            r.update(n=0, avg=None, beat=0.0, won=0.0, lost=0.0, unres=22)
        if (r["cut"], r["grp"], r["base"]) == ("arm", "top per sector", D("2026-12-07")):
            r.update(n=1, unres=21)                       # one name resolved is a month read
        if (r["cut"], r["grp"], r["base"]) == ("factor", "overall top", D("2027-02-01")):
            r.update(n=0, avg=None, unres=588)            # a fifth can never arrive so; read as absent if it did
    arms = {r["name"]: r for r in sa.restriction_rows(rows, sa.ARMS)}
    top2 = arms[sa.ARMS[1][0]]                    # +1.2, -1.0, +3.0; the last month is no month read
    assert (top2["months"], top2["ok"]) == (3, 2) and top2["gap"] == pytest.approx((1.2 - 1.0 + 3.0) / 3)
    assert top2["last"]["base"] == D("2027-02-01") and top2["last"]["n"] == 0 and top2["last_inv"]["avg"] == 6.0
    o = {r["key"]: r for r in sa.factor_rows(rows)}["overall"]
    assert (o["months"], o["top"]["base"]) == (3, D("2027-01-04"))

    p = [[c for c in x if c != ""] for x in sa.page_rows(rows, "s")]
    i = next(n for n, r in enumerate(p) if r and str(r[0]).startswith("2. ALTERNATIVE SETS"))
    assert p[i + 3] == [sa.ARMS[1][0], 3, 2, "+1.1", 0, 66, "+6.00", "2 of 3 separate month(s) read; a case needs 3"]
    assert p[i + 4] == ["Frozen at entry: each set is chosen from every tradable name of the base snapshot before any "
                        "later price is known; latest month, names in a set without a result (left out, not replaced): "
                        "0 of 1345; 22 of 22"]
    # the latest window shows the group with no average, and the run does not stop on it
    rows.append(prow("2027-03-01", "status", "WATCHLIST", None, 1))
    rows[-1].update(n=0, won=0.0, lost=0.0, unres=5)
    p = [[c for c in x if c != ""] for x in sa.page_rows(rows, "s")]
    assert ["WATCHLIST", 0, "5 unresolved"] in p
