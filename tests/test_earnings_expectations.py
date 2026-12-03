#!/usr/bin/env python3
"""tests/test_earnings_expectations.py - scripts/earnings_expectations.py v1.0.0 (the provider probe).

WHY (2026-12-03): the earnings-surprise trial (PEAD-1) needs what was expected
before each report. The archive holds none, and before anything is stored the
provider has to be asked what it carries. The build container cannot reach it,
so this harness runs the REAL probe offline against a fake HTTP session whose
answers have the provider's documented shapes. Every symbol and figure here is
synthetic.

Pinned here:
  E1 small readers: what counts as a value (zero does, NA does not), numbers,
     dates, the bounded settings, the symbol list
  E2 records(): every wrapping the provider uses, and junk
  E3 the calendar reading: only reports still to come, estimates, timing,
     fiscal period, currencies, US listings, days ahead
  E4 the trends reading: per period, and symbols with both estimates for the
     current quarter - each symbol read at its latest fiscal date for a period
     label, and a stale "0q" never counted (Codex P2 on #1149)
  E5 the history and income readings: the next and the last report, the
     filing lag
  E6 the probe: the requests it sends, the counts it reports, the cost from
     the provider's own counter, two filters in one request
  E7 main(): the report, the job summary and the evidence carry no symbol,
     no estimate and no key
  E8 failures: no key asks nothing (exit 2); nothing answered (exit 1); one
     retry on a busy answer and on a network error; an answer that is not
     JSON; a run without --probe asks nothing
  E9 ASCII module, version, manifest pin, dispatch-only read-only workflow,
     CI lane

Run: python -m pytest -q tests/test_earnings_expectations.py
"""
from __future__ import annotations

import datetime as dt
import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

import pytest
import yaml

_REPO = Path(__file__).resolve().parent.parent
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))

from scripts import earnings_expectations as ee  # noqa: E402

TODAY = dt.date(2026, 12, 3)
KEY = "synthetic-key-0123456789"
SYMS = ["AAA.US", "BBB.US", "CCC.US"]
EST = 7.7777                    # distinctive figures: none may reach the output
REV = 123456789.0


def _d(days: int) -> str:
    return (TODAY + dt.timedelta(days=days)).isoformat()


def cal_item(code, ahead, estimate=EST, timing="AfterMarket", currency="USD", actual=None, period="2026-10-31"):
    return {"code": code, "report_date": _d(ahead), "date": period, "before_after_market": timing,
            "currency": currency, "actual": actual, "estimate": estimate, "difference": 0, "percent": None}


WINDOW = [
    cal_item("AAA.US", 1), cal_item("BBB.US", 2, estimate=None), cal_item("CCC.US", 5, estimate=0),
    cal_item("DDD.US", 9, timing=None), cal_item("EEE.L", 3, currency="GBP"),
    cal_item("FFF.TO", 12, estimate="NA", currency="CAD", period=None),
    cal_item("GGG.US", 0, actual=1.25),                       # reports today and is already out
    cal_item("OLD.US", -2, actual=2.0),                       # a past row in the answer: not counted
]


def trend(code, period, eps=EST, rev=REV, na=11, nr=9, date="2026-12-31"):
    return {"code": code, "date": date, "period": period, "growth": "0.1",
            "earningsEstimateAvg": eps, "earningsEstimateLow": eps, "earningsEstimateHigh": eps,
            "earningsEstimateNumberOfAnalysts": na, "revenueEstimateAvg": rev, "revenueEstimateLow": rev,
            "revenueEstimateHigh": rev, "revenueEstimateNumberOfAnalysts": nr, "epsTrendCurrent": eps}


TRENDS = [
    [trend("AAA.US", "0q"), trend("AAA.US", "+1q"), trend("AAA.US", "0y")],
    [trend("BBB.US", "0q", rev=None, nr=0), trend("BBB.US", "+1q", eps="NA", na="0")],
    [trend("CCC.US", "0q", eps=0.0), trend("CCC.US", "+1y", eps=None, rev=None, na=None, nr=None)],
]
HISTORY = {
    _d(40): {"reportDate": _d(40), "date": "2026-12-31", "beforeAfterMarket": "AfterMarket", "currency": "USD",
             "epsActual": None, "epsEstimate": EST, "epsDifference": None, "surprisePercent": None},
    _d(-35): {"reportDate": _d(-35), "date": "2026-09-30", "beforeAfterMarket": "BeforeMarket", "currency": "USD",
              "epsActual": 1.4, "epsEstimate": 1.3, "epsDifference": 0.1, "surprisePercent": 7.7},
    _d(-126): {"reportDate": _d(-126), "date": "2026-06-30", "beforeAfterMarket": None, "currency": "USD",
               "epsActual": 1.2, "epsEstimate": 1.25, "epsDifference": -0.05, "surprisePercent": -4.0},
}
TREND_ONE = {"2026-12-31": {k: v for k, v in trend("", "0q").items() if k != "code"},
             "2027-03-31": {k: v for k, v in trend("", "+1q", rev=None).items() if k != "code"}}
INCOME = {"2026-09-30": {"date": "2026-09-30", "filing_date": "2026-10-30", "currency_symbol": "USD",
                         "totalRevenue": str(REV)},
          "2026-06-30": {"date": "2026-06-30", "filing_date": "2026-08-01", "currency_symbol": "USD",
                         "totalRevenue": "100"}}


class Resp:
    def __init__(self, status: int, payload: Any = None, text: str = ""):
        self.status_code, self._payload, self.text = status, payload, text

    def json(self):
        if self._payload is None:
            raise ValueError("no JSON")
        return self._payload


class FakeHTTP:
    """The provider's five endpoints, with its own counter of calls used (calendar 1, fundamentals 10)."""

    def __init__(self, broken: Optional[set] = None, busy_first: bool = False, raise_first: bool = False,
                 not_json: Optional[set] = None, two_filters: bool = True, history: Optional[dict] = None,
                 trend_one: Optional[dict] = None):
        self.calls: List[Dict[str, Any]] = []
        self.used = 500
        self.history, self.trend_one = history or {}, trend_one or {}
        self.broken, self.not_json = broken or set(), not_json or set()
        self.busy_first, self.raise_first, self.two_filters = busy_first, raise_first, two_filters

    def get(self, url, params=None, headers=None, timeout=None):
        path = url.replace(ee.BASE, "")
        self.calls.append({"path": path, "params": dict(params or {}), "headers": dict(headers or {}), "url": url})
        assert params["api_token"] == KEY and params["fmt"] == "json"
        if self.raise_first:
            self.raise_first = False
            raise ConnectionError("https://example.invalid/?api_token=" + KEY)
        if self.busy_first:
            self.busy_first = False
            return Resp(429, {"error": "busy"})
        if path == "/user":
            return Resp(200, {"apiRequests": self.used, "dailyRateLimit": 100000, "apiRequestsDate": "2026-12-03"})
        kind = ("window" if path == "/calendar/earnings" and "symbols" not in params else
                "symbols" if path == "/calendar/earnings" else
                "trends" if path == "/calendar/trends" else params.get("filter", ""))
        if kind in self.broken:
            return Resp(404, {"error": "not found"})
        if kind in self.not_json:
            return Resp(200, None, "<html>busy</html>")
        if kind == "window":
            self.used += 1
            return Resp(200, {"type": "Earnings", "from": params["from"], "to": params["to"], "earnings": WINDOW})
        if kind == "symbols":
            self.used += 1
            return Resp(200, {"type": "Earnings", "earnings": [r for r in WINDOW if r["code"] in SYMS]})
        if kind == "trends":
            self.used += 1
            return Resp(200, {"type": "Trends", "symbols": params["symbols"], "trends": TRENDS})
        self.used += 10
        if kind == "Earnings::History":
            return Resp(200, self.history.get(path.rsplit("/", 1)[-1], HISTORY))
        if kind == "Earnings::Trend":
            return Resp(200, self.trend_one.get(path.rsplit("/", 1)[-1], TREND_ONE))
        if kind == "Financials::Income_Statement::quarterly":
            return Resp(200, INCOME)
        if kind == "Earnings::History,Earnings::Trend":
            return Resp(200, {"Earnings::History": HISTORY, "Earnings::Trend": TREND_ONE} if self.two_filters
                        else HISTORY)
        raise AssertionError("unexpected request " + path + " " + kind)


def run_probe(http=None, symbols=SYMS, days=14, deep=2):
    http = http or FakeHTTP()
    p = ee.Provider(http, KEY, sleep=lambda _s: None)
    return ee.probe(p, symbols, TODAY, days, deep), http


# ----------------------------------------------------------------------------- E1
def test_e1_what_counts_as_a_value():
    for x in (0, 0.0, "0", 1.5, "abc", False, "2026-01-01"):
        assert ee.filled(x), x
    for x in (None, "", "  ", "NA", "n/a", "None", "null", "nan", "-", float("nan")):
        assert not ee.filled(x), x
    assert ee.num("1,234.5") == 1234.5 and ee.num(0) == 0.0 and ee.num("0") == 0.0
    for x in (None, "NA", "abc", True, float("inf"), float("nan"), ""):
        assert ee.num(x) is None, x
    assert ee.day("2026-12-03T10:00:00") == TODAY and ee.day("") is None and ee.day("03/12/2026") is None


def test_e1_settings_and_the_symbol_list(monkeypatch):
    monkeypatch.setenv("TFB_X", "30")
    assert ee.env_int("TFB_X", 14, 1, 45) == 30
    for raw, want in (("0", 1), ("500", 45), ("abc", 14), ("", 14), ("7.9", 7)):
        monkeypatch.setenv("TFB_X", raw)
        assert ee.env_int("TFB_X", 14, 1, 45) == want, raw
    assert ee.symbols_from("") == list(ee.DEFAULT_SYMBOLS) and len(ee.DEFAULT_SYMBOLS) == 12
    assert ee.symbols_from(" aaa , bbb.us; AAA ,ccc.l,, ") == ["AAA.US", "BBB.US", "CCC.L"]
    many = ",".join("S%02d" % i for i in range(40))
    assert len(ee.symbols_from(many)) == ee.MAX_SYMBOLS == 25


# ----------------------------------------------------------------------------- E2
def test_e2_records_reads_every_wrapping():
    assert ee.records({"earnings": WINDOW}, "earnings") == WINDOW
    assert ee.records(WINDOW) == WINDOW
    assert len(ee.records({"type": "Trends", "trends": TRENDS}, "trends")) == 7
    assert len(ee.records({"type": "Trends", "symbols": "x", "trends": TRENDS})) == 7      # the key not named
    assert ee.records(HISTORY) == list(HISTORY.values())
    assert ee.records({"quarterly": INCOME}) == list(INCOME.values())                      # a section above it
    two = ee.records({"Earnings::History": HISTORY, "Earnings::Trend": TREND_ONE})
    assert len(two) == 5
    # an empty section beside a full one adds nothing, and the full one is still read as records
    assert ee.records({"Earnings::History": {}, "Earnings::Trend": TREND_ONE}) == list(TREND_ONE.values())
    assert ee.records({"2026-09-30": {}, "2026-06-30": {}}) == [{}, {}]
    # the named key is the answer: another list beside it is not read
    assert ee.records({"earnings": WINDOW, "notes": [{"x": 1}]}, "earnings") == WINDOW
    assert ee.records({"earnings": WINDOW, "notes": [{"x": 1}]}) == WINDOW + [{"x": 1}]
    # a record that itself holds an object is still a record
    nested = {"2026-09-30": {"date": "2026-09-30", "meta": {"k": 1}}, "2026-06-30": {"date": "2026-06-30"}}
    assert ee.records(nested) == list(nested.values())
    # mixed values: only the lists and objects are walked, and a word beside them breaks nothing
    assert ee.records({"a": {"x": 1}, "b": "text", "c": [{"k": 1}]}) == [{"k": 1}]
    for junk in (None, "text", 7, [], {}, [1, "a", None], {"a": 1, "b": "x"}, {"earnings": "none"}):
        assert ee.records(junk, "earnings") == [], junk
    assert ee.records({"earnings": [{"code": "A"}, "x", 3, None]}, "earnings") == [{"code": "A"}]


def test_e2_field_stats_and_other_fields():
    recs = [{"a": 1, "b": None}, {"a": "NA", "c": 0}, {"b": "x"}]
    assert ee.field_stats(recs, ("a", "b", "z")) == {
        "a": {"present": 2, "filled": 1}, "b": {"present": 2, "filled": 1}, "z": {"present": 0, "filled": 0}}
    assert ee.other_fields(recs, ("a",)) == ["b", "c"]
    assert len(ee.other_fields([{("k%03d" % i): 1 for i in range(90)}], ())) == 40


# ----------------------------------------------------------------------------- E3
def test_e3_the_calendar_counts_only_reports_still_to_come():
    got = ee.calendar_summary(WINDOW, TODAY)
    assert (got["records"], got["ahead"], got["past_in_answer"], got["codes"]) == (8, 7, 1, 7)
    assert got["with_estimate"] == 5            # zero is an estimate; None and NA are not
    assert got["with_timing"] == 6 and got["with_fiscal_period"] == 6
    assert got["with_actual_already"] == 1
    assert (got["us"], got["us_with_estimate"]) == (5, 4)
    assert got["currencies"] == {"USD": 5, "CAD": 1, "GBP": 1}
    assert got["by_days_ahead"] == {"0-3": 4, "4-7": 1, "8+": 2}
    assert got["fields"]["estimate"] == {"present": 7, "filled": 5}
    assert got["fields"]["before_after_market"] == {"present": 7, "filled": 6}
    assert got["other_fields"] == []
    empty = ee.calendar_summary([], TODAY)
    assert empty["ahead"] == 0 and empty["currencies"] == {} and empty["with_estimate"] == 0
    odd = ee.calendar_summary([{"code": "X.US", "report_date": "soon", "estimate": 1}, {"new_field": 1}], TODAY)
    assert odd["ahead"] == 0 and odd["records"] == 2 and odd["other_fields"] == ["new_field"]
    # a US listing is told by its code, not its currency; codes are counted once, whatever their case
    mixed = ee.calendar_summary([
        {"code": "aaa.us", "report_date": _d(1), "currency": " usd ", "estimate": 1},
        {"code": "AAA.US", "report_date": _d(2), "currency": "USD"},
        {"code": "BBB.L", "report_date": _d(2), "currency": "USD", "estimate": 2},
        {"code": "CCC.TO", "report_date": _d(2), "currency": "USD"},
        {"report_date": _d(3)}], TODAY)
    assert (mixed["ahead"], mixed["codes"], mixed["us"], mixed["us_with_estimate"]) == (5, 3, 2, 1)
    assert mixed["currencies"] == {"USD": 4, "(none)": 1}


# ----------------------------------------------------------------------------- E4
def test_e4_the_trends_by_period_and_both_estimates_for_the_current_quarter():
    got = ee.trend_summary(ee.records({"trends": TRENDS}, "trends"), 3, TODAY)
    assert (got["records"], got["asked"], got["symbols_answered"]) == (7, 3, 3)
    assert got["symbols_with_both_current_quarter"] == 2        # BBB has no revenue estimate for 0q
    assert got["periods"]["0q"] == {"records": 3, "symbols": 3, "eps_avg": 3, "revenue_avg": 2, "eps_analysts": 3,
                                    "revenue_analysts": 2, "both": 2}
    assert got["periods"]["+1q"] == {"records": 2, "symbols": 2, "eps_avg": 1, "revenue_avg": 2, "eps_analysts": 1,
                                     "revenue_analysts": 2, "both": 1}
    assert got["current_quarter"] == {"listed": 3, "outside": 0, "eps": 3, "revenue": 2, "both": 2,
                                      "fiscal_end_first": "2026-12-31", "fiscal_end_last": "2026-12-31"}
    assert got["periods"]["+1y"]["eps_avg"] == 0 and got["periods"]["+1y"]["revenue_analysts"] == 0
    assert list(got["periods"]) == ["+1q", "+1y", "0q", "0y"]
    assert got["other_fields"] == ["epsTrendCurrent"]
    one = ee.trend_summary(ee.records(TREND_ONE), 1, TODAY)
    assert one["symbols_answered"] == 0 and one["periods"]["0q"]["both"] == 1 and one["periods"]["+1q"]["both"] == 0
    assert one["current_quarter"]["both"] == 1 and one["symbols_with_both_current_quarter"] == 1
    assert one["asked"] == 1 and ee.trend_summary(ee.records({"trends": TRENDS}, "trends"), 5, TODAY)["asked"] == 5
    # both estimates for the NEXT quarter only, or revenue without EPS for the current one, is not "both now"
    later = ee.trend_summary([trend("ZZZ.US", "+1q"), trend("ZZZ.US", "0q", rev=None),
                              trend("YYY.US", "0q", eps=None), trend("YYY.US", "0y")], 2, TODAY)
    assert later["symbols_answered"] == 2 and later["symbols_with_both_current_quarter"] == 0
    assert later["current_quarter"]["listed"] == 2 and (later["current_quarter"]["eps"],
                                                        later["current_quarter"]["revenue"]) == (1, 1)
    assert ee.trend_summary([], 3, TODAY)["periods"] == {}
    assert ee.trend_summary([], 3, TODAY)["current_quarter"]["fiscal_end_first"] is None
    assert ee.trend_summary([{}], 1, TODAY)["periods"]["(none)"]["records"] == 1


def test_e4_the_answer_is_a_history_and_only_the_latest_fiscal_date_is_the_quarter():
    """Codex P2 on #1149: the same label repeats across fiscal dates; an old complete 0q is not today's coverage."""
    recs = [
        trend("AAA.US", "0q", date="2026-06-30"),                       # an old quarter, complete
        trend("AAA.US", "0q", rev=None, nr=0),                          # the quarter awaiting its report: no revenue
        trend("BBB.US", "0q", rev=None, date="2026-09-30"),             # the other order: the newer row comes first
        trend("BBB.US", "0q"),
        trend("BBB.US", "0q", date="2026-12-31", eps=None, na=0),       # the same date twice: the later row is read
        trend("CCC.US", "0q", date="2025-12-31"),                       # only an old one: never coverage
        trend("DDD.US", "0q", date=None),                               # no fiscal date: not read as current
        trend("EEE.US", "0q", date="2026-10-31"), trend("EEE.US", "0q", date="2026-03-31", eps=None, rev=None),
        trend("EEE.US", "+1q", date="2026-09-30", eps=None), trend("EEE.US", "+1q", date="2027-03-31"),
        trend("FFF.US", "0q", date="2027-12-31"),                       # a year ahead: not the current quarter
    ]
    got = ee.trend_summary(recs, 6, TODAY)
    assert got["current_quarter"] == {"listed": 3, "outside": 3, "eps": 2, "revenue": 2, "both": 1,
                                      "fiscal_end_first": "2026-10-31", "fiscal_end_last": "2026-12-31"}
    assert got["symbols_with_both_current_quarter"] == 1                 # EEE alone
    # the period table counts symbols at their latest fiscal date; Records is every record with the label
    assert got["periods"]["0q"] == {"records": 10, "symbols": 6, "eps_avg": 5, "revenue_avg": 5, "eps_analysts": 5,
                                    "revenue_analysts": 5, "both": 4}
    assert got["periods"]["+1q"] == {"records": 2, "symbols": 1, "eps_avg": 1, "revenue_avg": 1, "eps_analysts": 1,
                                     "revenue_analysts": 1, "both": 1}
    # the limit: a fiscal period that ended 120 days ago is still the quarter, 121 is not
    edge = lambda days: ee.trend_summary(                                # noqa: E731
        [trend("AAA.US", "0q", date=(TODAY - dt.timedelta(days=days)).isoformat())], 1, TODAY)["current_quarter"]
    assert (edge(120)["listed"], edge(120)["outside"], edge(120)["both"]) == (1, 0, 1)
    assert (edge(121)["listed"], edge(121)["outside"], edge(121)["both"]) == (0, 1, 0)
    # and one that ends more than a quarter's length ahead is not the current quarter either
    assert (edge(-100)["listed"], edge(-100)["outside"]) == (1, 0)
    assert (edge(-101)["listed"], edge(-101)["outside"], edge(-101)["both"]) == (0, 1, 0)
    assert (ee.CURRENT_MAX_AGE_DAYS, ee.CURRENT_MAX_AHEAD_DAYS, ee.CURRENT_QUARTER) == (120, 100, "0q")
    # the verdict says what was left out, and the report shows it
    rep = run_probe()[0]
    rep["p3_trends"] = dict(got, status=200, cost=1)
    assert dict(ee.verdicts(rep))["Revenue estimate for the quarter about to be reported"] == (
        "1 of 6 (17%) of the symbols asked carry an EPS and a revenue estimate for the current quarter; 3 more list "
        "only an older or a far-off one, which is not counted")
    md = ee.render_markdown(rep)
    assert "| 0q | 10 | 6 | 5 | 5 | 5 | 5 |" in md
    assert ("Current quarter (a symbol's latest 0q, its fiscal period ending from 120 days ago to 100 days ahead): 3 "
            "symbol(s), 2 with an EPS estimate, 2 with a revenue estimate, 1 with both; 3 list only one outside that "
            "window. Their fiscal periods end from 2026-10-31 to 2026-12-31.") in md
    # fundamentals for one symbol (no code in its records): the same selection
    old_only = {"2026-06-30": {k: v for k, v in trend("", "0q", date="2026-06-30").items() if k != "code"},
                "2026-12-31": {k: v for k, v in trend("", "0q", rev=None).items() if k != "code"}}
    rep, _ = run_probe(FakeHTTP(trend_one={"BBB.US": old_only}))
    f = rep["p4_fundamentals"]
    assert (f["symbols"], f["trend_with_both_current_quarter"], f["trend_with_outside_current_quarter"]) == (2, 1, 0)
    stale = {"2025-12-31": {k: v for k, v in trend("", "0q", date="2025-12-31").items() if k != "code"}}
    rep, _ = run_probe(FakeHTTP(trend_one={"AAA.US": stale, "BBB.US": stale}))
    f = rep["p4_fundamentals"]
    assert (f["trend_with_both_current_quarter"], f["trend_with_outside_current_quarter"]) == (0, 2)


# ----------------------------------------------------------------------------- E5
def test_e5_the_next_and_the_last_report():
    got = ee.history_summary(ee.records(HISTORY), TODAY)
    assert got == {"records": 3, "next_report_listed": True, "next_has_estimate": True, "next_has_timing": True,
                   "last_report_listed": True, "last_has_actual": True, "last_has_estimate": True,
                   "last_has_timing": True, "last_age_days": 35}
    past_only = ee.history_summary([HISTORY[_d(-126)]], TODAY)
    assert past_only["next_report_listed"] is False and past_only["next_has_estimate"] is False
    assert past_only["last_has_timing"] is False and past_only["last_age_days"] == 126
    assert past_only["last_has_estimate"] is True and past_only["last_has_actual"] is True
    today_row = ee.history_summary([{"reportDate": TODAY.isoformat(), "epsEstimate": "NA"}], TODAY)
    assert today_row["next_report_listed"] is True and today_row["next_has_estimate"] is False
    assert today_row["next_has_timing"] is False
    assert today_row["last_report_listed"] is False and today_row["last_age_days"] is None
    # the NEXT report is the nearest one still to come, and the last one is read for its own fields
    two_ahead = ee.history_summary([
        {"reportDate": _d(120), "epsEstimate": 2.0, "beforeAfterMarket": "AfterMarket"},
        {"reportDate": _d(30), "epsEstimate": None},
        {"reportDate": _d(-5), "epsActual": None, "epsEstimate": 1.0}], TODAY)
    assert two_ahead["next_has_estimate"] is False and two_ahead["next_has_timing"] is False
    assert two_ahead["last_has_actual"] is False and two_ahead["last_has_estimate"] is True
    assert ee.history_summary([], TODAY)["records"] == 0


def test_e5_the_latest_quarter_and_its_filing_lag():
    got = ee.income_summary(ee.records(INCOME), TODAY)
    assert got == {"records": 2, "latest_listed": True, "latest_has_revenue": True, "latest_has_filing_date": True,
                   "latest_period_age_days": 64, "filing_lag_days": 30}
    bare = ee.income_summary([{"date": "2026-09-30", "totalRevenue": None}], TODAY)
    assert bare["latest_has_revenue"] is False and bare["filing_lag_days"] is None
    assert bare["latest_has_filing_date"] is False
    assert ee.income_summary([], TODAY)["latest_listed"] is False
    assert ee.income_summary([{"totalRevenue": 5}], TODAY)["latest_listed"] is False
    assert ee.used_calls({"apiRequests": "1,234"}) == 1234 and ee.used_calls({"apiRequests": 0}) == 0
    assert ee.used_calls({}) is None and ee.used_calls(None) is None and ee.used_calls([1]) is None


# ----------------------------------------------------------------------------- E6
def test_e6_the_probe_sends_these_requests_and_reports_these_counts():
    rep, http = run_probe()
    asked = [(c["path"], c["params"].get("filter") or c["params"].get("symbols") or "") for c in http.calls
             if c["path"] != "/user"]
    assert asked == [
        ("/calendar/earnings", ""), ("/calendar/earnings", "AAA.US,BBB.US,CCC.US"),
        ("/calendar/trends", "AAA.US,BBB.US,CCC.US"),
        ("/fundamentals/AAA.US", "Earnings::History"), ("/fundamentals/AAA.US", "Earnings::Trend"),
        ("/fundamentals/AAA.US", "Financials::Income_Statement::quarterly"),
        ("/fundamentals/BBB.US", "Earnings::History"), ("/fundamentals/BBB.US", "Earnings::Trend"),
        ("/fundamentals/BBB.US", "Financials::Income_Statement::quarterly"),
        ("/fundamentals/AAA.US", "Earnings::History,Earnings::Trend"),
    ]
    window = [c["params"] for c in http.calls if c["path"] == "/calendar/earnings"]
    assert all(q["from"] == "2026-12-03" and q["to"] == "2026-12-17" for q in window)
    assert sum(1 for c in http.calls if c["path"] == "/user") == 6
    assert all(c["headers"] == {"User-Agent": ee.UA} for c in http.calls)
    assert ee.BASE == "https://eodhd.com/api" and all(c["url"] == ee.BASE + c["path"] for c in http.calls)
    assert (rep["symbols_asked"], rep["days_ahead"], rep["deep_symbols"]) == (3, 14, 2)
    assert rep["p1_calendar_window"]["ahead"] == 7 and rep["p1_calendar_window"]["with_estimate"] == 5
    assert rep["p2_calendar_symbols"]["ahead"] == 3 and rep["p2_calendar_symbols"]["with_estimate"] == 2
    assert rep["p3_trends"]["symbols_with_both_current_quarter"] == 2
    f = rep["p4_fundamentals"]
    assert (f["symbols"], f["next_report_with_estimate"], f["last_report_with_actual"]) == (2, 2, 2)
    assert (f["trend_with_both_current_quarter"], f["latest_quarter_with_revenue"]) == (2, 2)
    assert f["filing_lag_days_median"] == 30 and f["statuses"] == [200]
    assert rep["p5_two_filters"] == {"status": 200, "answered_as_two_sections": True, "top_level_keys": 2,
                                     "key_names": ["Earnings::History", "Earnings::Trend"], "cost": 10}
    # the cost of each question is the provider's own counter, before and after
    assert [rep[k]["cost"] for k in ("p1_calendar_window", "p2_calendar_symbols", "p3_trends",
                                     "p4_fundamentals")] == [1, 1, 1, 60]
    assert (rep["calls_used_at_start"], rep["calls_used_at_end"]) == (500, 573)
    assert rep["questions_answered"] == 5 and rep["requests"] == 16 and rep["answered"] == 16


def test_e6_deep_zero_asks_no_fundamentals_and_two_filters_can_be_refused():
    rep, http = run_probe(deep=0)
    assert not any(c["path"].startswith("/fundamentals") for c in http.calls)
    assert rep["p4_fundamentals"]["symbols"] == 0 and "p5_two_filters" not in rep
    assert rep["questions_answered"] == 3
    rows = dict(ee.verdicts(rep))
    assert rows["Reported revenue after a report"] == "not asked"
    assert rows["The next report's estimate in fundamentals"] == "not asked"
    assert "Two fundamentals filters in one request" not in rows
    md = ee.render_markdown(rep)
    assert "P5" not in md and "| P4 fundamentals, three filters a symbol | not asked | 0 symbol(s) | 0 |" in md
    rep, _ = run_probe(FakeHTTP(two_filters=False))
    assert rep["p5_two_filters"]["answered_as_two_sections"] is False
    assert rep["p5_two_filters"]["top_level_keys"] == 3 and rep["p5_two_filters"]["key_names"] == []
    rows = dict(ee.verdicts(rep))
    assert rows["Two fundamentals filters in one request"] == "no (HTTP 200, 3 top-level keys)"


def test_e6_what_is_listed_is_not_what_is_carried():
    # one symbol's next report is listed without an estimate: listed is not "carries one"
    bare_next = {_d(40): {"reportDate": _d(40), "epsEstimate": None}, _d(-35): HISTORY[_d(-35)]}
    rep, _ = run_probe(FakeHTTP(history={"BBB.US": bare_next}))
    f = rep["p4_fundamentals"]
    assert (f["symbols"], f["next_report_with_estimate"], f["last_report_with_actual"]) == (2, 1, 2)
    assert dict(ee.verdicts(rep))["The next report's estimate in fundamentals"] == "1 of 2 (50%)"
    # one filter refused: the status of every filter is in the row, and the question still counts as answered
    rep, _ = run_probe(FakeHTTP(broken={"Financials::Income_Statement::quarterly"}))
    assert rep["p4_fundamentals"]["statuses"] == [200, 404] and rep["questions_answered"] == 5
    assert rep["p4_fundamentals"]["latest_quarter_with_revenue"] == 0
    assert "| P4 fundamentals, three filters a symbol | 200, 404 | 2 symbol(s) | 40 |" in ee.render_markdown(rep)
    # the share of the symbols ASKED, not of the ones the provider answered for
    rep, _ = run_probe(symbols=SYMS + ["ZZZ.US"])
    assert (rep["p3_trends"]["asked"], rep["p3_trends"]["symbols_answered"]) == (4, 3)
    assert dict(ee.verdicts(rep))["Revenue estimate for the quarter about to be reported"].startswith("2 of 4 (50%)")


def test_e6_the_verdict_lines():
    rep, _ = run_probe()
    assert ee.verdicts(rep) == [
        ("EPS estimate before a report, whole calendar",
         "5 of 7 (71%) of the reports due carry one; US listings 4 of 5 (80%)"),
        ("EPS estimate before a report, by symbol list", "2 of 3 (67%) of the listed reports due carry one"),
        ("Report timing (before or after the market)", "6 of 7 (86%)"),
        ("Revenue estimate for the quarter about to be reported",
         "2 of 3 (67%) of the symbols asked carry an EPS and a revenue estimate for the current quarter"),
        ("Reported revenue after a report",
         "2 of 2 (100%) of the symbols show the latest quarter's revenue; filed a median of 30 days after the "
         "period end"),
        ("The next report's estimate in fundamentals", "2 of 2 (100%)"),
        ("Two fundamentals filters in one request", "yes"),
    ]


# ----------------------------------------------------------------------------- E7
def test_e7_main_writes_counts_only(monkeypatch, capsys, tmp_path):
    summary, ev = tmp_path / "summary.md", tmp_path / "ev"
    monkeypatch.setenv("EODHD_API_KEY", KEY)
    monkeypatch.setenv("TFB_EARN_PROBE_SYMBOLS", "aaa,bbb,ccc")
    monkeypatch.setenv("TFB_EARN_PROBE_DAYS", "14")
    monkeypatch.setenv("TFB_EARN_EVIDENCE_DIR", str(ev))
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))
    http = FakeHTTP()
    assert ee.main(["--probe"], http=http, today=TODAY, sleep=lambda _s: None) == 0
    out = capsys.readouterr().out
    md, js = (ev / "earnings_expectations_probe.md").read_text(), (ev / "earnings_expectations_probe.json").read_text()
    assert summary.read_text() == md and md in out
    assert "## Earnings expectations probe v1.0.0 - 2026-12-03" in md
    assert "| P1 calendar by date window | 200 | 8 (7 still to come, 7 codes) | 1 |" in md
    assert "| P4 fundamentals, three filters a symbol | 200 | 2 symbol(s) | 60 |" in md
    assert "| 0q | 3 | 3 | 3 | 2 | 3 | 2 |" in md
    assert ("3 symbol(s), 3 with an EPS estimate, 2 with a revenue estimate, 2 with both; 0 list only one outside "
            "that window") in md
    assert "Their fiscal periods end from 2026-12-31 to 2026-12-31." in md
    assert "Currencies: USD 5, CAD 1, GBP 1." in md and "0-3: 4, 4-7: 1, 8+: 2" in md
    assert "Other field names seen: epsTrendCurrent." in md
    assert "probe: requests=16 answered=16 questions_answered=5" in out
    for text in (out, md, js, summary.read_text()):
        assert KEY not in text
        for word in ("AAA", "BBB", "CCC", "DDD", "EEE", "FFF", "GGG", "OLD.US", "7.7777", "123456789"):
            assert word not in text, word
    rep = json.loads(js)
    assert rep["version"] == "1.0.0" and rep["p3_trends"]["asked"] == 3
    assert [c["params"]["symbols"] for c in http.calls if c["path"] == "/calendar/trends"] == ["AAA.US,BBB.US,CCC.US"]


# ----------------------------------------------------------------------------- E8
def test_e8_no_key_asks_nothing(monkeypatch, capsys):
    for name in ("EODHD_API_KEY", "EODHD_API_TOKEN", "EODHD_KEY"):
        monkeypatch.delenv(name, raising=False)
    http = FakeHTTP()
    assert ee.main(["--probe"], http=http, today=TODAY) == 2
    assert http.calls == [] and "no provider key" in capsys.readouterr().out
    monkeypatch.setenv("EODHD_KEY", KEY)                       # the last name of the chain is read
    assert ee.api_key() == KEY


def test_e8_without_the_probe_flag_nothing_is_asked(monkeypatch, capsys):
    monkeypatch.setenv("EODHD_API_KEY", KEY)
    http = FakeHTTP()
    assert ee.main([], http=http, today=TODAY) == 0
    assert http.calls == [] and "nothing to do" in capsys.readouterr().out


def test_e8_nothing_answered_is_exit_one_and_says_so(monkeypatch, capsys):
    monkeypatch.setenv("EODHD_API_KEY", KEY)
    monkeypatch.setenv("TFB_EARN_PROBE_SYMBOLS", "aaa,bbb,ccc")
    for name in ("TFB_EARN_PROBE_DAYS", "TFB_EARN_PROBE_DEEP", "TFB_EARN_EVIDENCE_DIR", "GITHUB_STEP_SUMMARY"):
        monkeypatch.delenv(name, raising=False)
    kinds = {"window", "symbols", "trends", "Earnings::History", "Earnings::Trend",
             "Financials::Income_Statement::quarterly", "Earnings::History,Earnings::Trend"}
    http = FakeHTTP(broken=kinds)
    assert ee.main(["--probe"], http=http, today=TODAY, sleep=lambda _s: None) == 1
    out = capsys.readouterr().out
    # the settings left unset: 14 days ahead, fundamentals for two symbols; a refusal with a body is not an answer
    assert [c["params"]["to"] for c in http.calls if c["path"] == "/calendar/earnings"] == [_d(14), _d(14)]
    assert "requests=16 answered=6 questions_answered=0" in out
    assert "| EPS estimate before a report, whole calendar | not answered (HTTP 404) |" in out
    assert "| Revenue estimate for the quarter about to be reported | not answered (HTTP 404) |" in out
    assert "questions_answered=0" in out and KEY not in out
    # one question answered is enough for exit 0, and a missing one is named
    assert ee.main(["--probe"], http=FakeHTTP(broken=kinds - {"trends"}), today=TODAY, sleep=lambda _s: None) == 0
    assert "questions_answered=1" in capsys.readouterr().out


class Down:
    """A provider that cannot be reached; the error's own message carries the request, key included."""

    def get(self, *a, **k):
        raise TimeoutError("https://example.invalid/?api_token=" + KEY)


def test_e8_one_retry_on_a_busy_answer_and_on_a_network_error():
    slept: List[float] = []
    http = FakeHTTP(busy_first=True)
    p = ee.Provider(http, KEY, sleep=slept.append)
    assert p.get("/user") == (200, {"apiRequests": 500, "dailyRateLimit": 100000, "apiRequestsDate": "2026-12-03"})
    assert slept == [5.0] and p.calls == 2 and p.answered == 1
    slept.clear()
    http = FakeHTTP(raise_first=True)
    p = ee.Provider(http, KEY, sleep=slept.append)
    assert p.get("/user")[0] == 200 and slept == [3.0] and p.calls == 2

    slept.clear()
    p = ee.Provider(Down(), KEY, sleep=slept.append)
    assert p.get("/calendar/earnings") == (0, None) and p.calls == 2 and p.answered == 0
    assert slept == [3.0]                                        # one wait, one retry, then the answer is "none"
    assert p.used() is None


def test_e8_a_provider_that_is_down_prints_no_message_of_its_own(monkeypatch, capsys):
    monkeypatch.setenv("EODHD_API_KEY", KEY)
    monkeypatch.delenv("TFB_EARN_EVIDENCE_DIR", raising=False)
    monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
    assert ee.main(["--probe"], http=Down(), today=TODAY, sleep=lambda _s: None) == 1
    out = capsys.readouterr().out
    assert KEY not in out and "api_token" not in out and "Timeout" not in out
    assert "| EPS estimate before a report, whole calendar | not answered (HTTP 0) |" in out
    assert "answered=0 questions_answered=0" in out and "not read at the start" in out


def test_e8_an_answer_that_is_not_json_is_not_an_answer():
    rep, _ = run_probe(FakeHTTP(not_json={"window"}))
    c1 = rep["p1_calendar_window"]
    assert c1["status"] == 200 and c1["records"] == 0 and c1["ahead"] == 0
    assert rep["answered"] == 15 and rep["questions_answered"] == 5      # the status was 200; the counts say empty
    assert dict(ee.verdicts(rep))["EPS estimate before a report, whole calendar"].startswith("0 of 0")
    # the counter not readable: the cost is "not read", never a guess
    class NoUser(FakeHTTP):
        def get(self, url, params=None, headers=None, timeout=None):
            if url.endswith("/user"):
                self.calls.append({"path": "/user", "params": dict(params or {}), "headers": dict(headers or {})})
                return Resp(403, {"error": "forbidden", "apiRequests": 5})
            return super().get(url, params=params, headers=headers, timeout=timeout)

    rep, _ = run_probe(NoUser())
    assert rep["calls_used_at_start"] is None and rep["p1_calendar_window"]["cost"] is None
    assert "| not read |" in ee.render_markdown(rep)


# ----------------------------------------------------------------------------- E9
def test_e9_ascii_version_pin_workflow_and_lane():
    src = (_REPO / "scripts" / "earnings_expectations.py").read_bytes()
    assert all(b < 128 for b in src)
    assert all(b < 128 for b in Path(__file__).read_bytes())
    assert ee.__version__ == "1.0.0"
    vd = (_REPO / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("earnings_expectations", "1.0.0", "earnings expectations probe")' in vd
    text = (_REPO / ".github" / "workflows" / "earnings_expectations.yml").read_text(encoding="utf-8")
    wf = yaml.safe_load(text)
    assert list(wf[True]) == ["workflow_dispatch"]              # dispatch only: no schedule, no push, no chain
    assert wf["permissions"] == {"contents": "read"}
    job = wf["jobs"]["probe"]
    assert job["runs-on"] == "ubuntu-24.04" and job["timeout-minutes"] <= 10
    run = [s for s in job["steps"] if s.get("run", "").startswith("python scripts/earnings_expectations.py")]
    assert len(run) == 1 and run[0]["run"] == "python scripts/earnings_expectations.py --probe"
    assert run[0]["env"]["EODHD_API_KEY"] == "${{ secrets.EODHD_API_KEY }}"
    assert "never enter a holding" in wf[True]["workflow_dispatch"]["inputs"]["symbols"]["description"]
    secrets = [ln for ln in text.splitlines() if "secrets." in ln and not ln.lstrip().startswith("#")]
    assert len(secrets) == 1                                    # the provider key and nothing else
    for word in ("GOOGLE_SHEETS_CREDENTIALS", "GCP_", "BQ_", "RENDER", "schedule:", "cron:"):
        assert word not in "\n".join(ln for ln in text.splitlines() if not ln.lstrip().startswith("#")), word
    ci = (_REPO / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "tests/test_earnings_expectations.py \\\n" in ci


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-q"]))
