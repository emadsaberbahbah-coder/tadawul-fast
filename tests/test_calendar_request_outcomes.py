"""calendar_provider 1.5.0 and run_calendar_sync 1.3.4 with daily_plan 1.38.0 and decision_receipt 1.0.2: a request that failed is not an
empty answer. Invented symbols and prices only.

P1-2 of ChatGPT's review of PR #1359 at fa11e129: an honest empty earnings list, a timeout and an error object inside a 200 each gave the
same economic BUY, because the provider absorbed the failure before the calendar's run could mark it; and a decision page of that run
which could not be read left a calendar of the other page alone. Here the provider's real code runs under a mocked transport, the sync
writes its tab, the plan cuts on that tab and the receipt's rule judges the cut - the four together, as in the review.

  T2 an honest empty list, a list with a date, a timeout, an error object in a 200, a null, a 503
     a 404 for one code with and without the split
     a page of the calendar's own that cannot be read
     what the provider says of each request
After ChatGPT's review of that correction (5b57d31b):
  U1 P1-4 the 404 split: each half answers for its own codes - a half that fails does not throw the other's answer away, and an entry
     that a request was not asked for is given to nobody
  U2 P1-5 a damaged answer: an error beside an empty list, a list that holds null, a date that is no date - and any date that could be
     read still blocks
  U3 P1-6 a decision page that came back empty, or with its Symbol header renamed, stops the run
  U4 ruling i: the run leaves the proof of the page it wrote, its producer record is made of it, and the plan reads a name without a row
     on that record alone
After the reviews of a66133c9, da2b4d5e and 91494745: U5 to U8 (the answer's identity and the share classes; the run's record and what
is restored from it; the reports after a row's date; a report that could not be read).
After ChatGPT's review of ab5c4d2e ("how evidence survives across dates, suppliers and successive runs"):
  U9 its six cases, each through the provider, the sync and the plan's cut; the two that the model found; and the model itself - three
     days of runs drawn at random (seeded) and held to an account of what ought to be known that is kept apart from the code
After the reviews of 49f8b279 and 28a1adda ("evidence belonging to one security across multiple answers"):
  V1 to V4 replacement is the primary's own; an unread report and its row; an issuer that cannot be told; midnight inside the run
  W1 to W6 a report that is no report under one spelling beside a date under the other; a rejection beside an outage, and a spelling
     that is on no page; a code cut short or signed otherwise; fields given twice or in another case; one entry under both spellings;
     the unread list's size and its room in the run's record
  and the model with an answer of its own for each spelling - the primary's and the fallback's - asked as the workflow asks
The rules of the plan itself are in tests/test_selection_evidence.py (S4, T5), which runs without an HTTP library.
"""
from __future__ import annotations

import asyncio
import datetime as dt
import random
import re

import pytest

httpx = pytest.importorskip("httpx")

from core.providers import calendar_provider as cp  # noqa: E402
from scripts import plan_publication as pp  # noqa: E402
from scripts import run_calendar_sync as sync  # noqa: E402
from tests.test_daily_plan import _env  # noqa: E402,F401  (autouse)
from tests.test_plan_publication import ANSWERED, CAL_HEAD, NO_DATE, RAN, div_said, record, run  # noqa: E402
from tests.test_daily_plan import NOW, QH, ROOT, Sheet, book, qrow  # noqa: E402
from tests.test_selection_evidence import EVE, OLD, RUN_TAB, TODAY, earn_cut, held, kinds, ledger, made, picks, tabs  # noqa: E402
from scripts import daily_plan as dp  # noqa: E402


@pytest.fixture(autouse=True)
def _calendar_day(monkeypatch):
    """The calendar's own day is the evening before the cut, whatever the machine's clock and zone say: a day that is ahead in a test is
    ahead on every day the test runs."""
    monkeypatch.setattr(sync, "_today_riyadh", lambda: TODAY - dt.timedelta(days=1))


class Yahoo:
    """yfinance as the provider's two readers use it: Ticker(x).calendar and Ticker(x).get_earnings_dates(limit).index - for every name the same."""

    def __init__(self, calendar=None, history=()):
        self.calendar, self.history, self.asked = calendar, list(history), []

    def Ticker(self, sym):  # noqa: N802 - yfinance's own name
        self.asked.append(sym)
        return self

    def get_earnings_dates(self, limit=12):
        return type("Frame", (), {"index": list(self.history)})()


def provider(monkeypatch, respond, yf=None, today=None):
    """calendar_provider with its HTTP answered by `respond`: the real requests, batches and error handling. yf: the Yahoo fallback is on and
    reads this (Yahoo); without it the fallback is off. today: the provider's own day (UTC); the cut's day when it is not given."""
    monkeypatch.setattr(cp, "_client", lambda: httpx.AsyncClient(transport=httpx.MockTransport(respond)))
    monkeypatch.setattr(cp, "is_enabled", lambda: True)
    monkeypatch.setattr(cp, "_flag_enabled", lambda: True)
    monkeypatch.setattr(cp, "_api_key", lambda: "synthetic")
    monkeypatch.setattr(cp, "_today", lambda: today or TODAY)
    monkeypatch.setattr(cp, "_yahoo_fallback_enabled", lambda: yf is not None)
    if yf is not None:
        monkeypatch.setattr(cp, "_yf", yf)

    async def no_dividends(_symbols, *a, **k):
        return {}
    monkeypatch.setattr(cp, "fetch_next_exdiv_map", no_dividends)

    async def none_declared(symbols, *a, **k):      # calendar_provider 1.6.0: the same, and how each request went (its own tests: test_dividend_evidence.py)
        return {}, {str(s).strip().upper(): {"outcome": "answered", "why": ""} for s in symbols}
    monkeypatch.setattr(cp, "fetch_next_exdiv_report", none_declared)


class YahooEach:
    """yfinance with an answer of its own for each ticker (by: Yahoo's ticker -> the calendar it shows; nothing for a ticker without one). The
    two spellings of a share class are two tickers to Yahoo - QQA.B.US is asked as QQA.B, QQA-B.US as QQA-B."""

    def __init__(self, by):
        self.by, self.asked = dict(by), []

    def Ticker(self, sym):  # noqa: N802 - yfinance's own name
        self.asked.append(sym)
        return Yahoo(self.by.get(sym))


class CalBook:
    """The workbook as run_calendar_sync.main() uses it: two decision pages and the calendar's tab."""

    class Tab:
        def __init__(self, values, fail=None):
            self.values, self.fail, self.row_count, self.col_count, self.writes = values, fail, 1000, 7, 0

        def get(self, _range):
            if self.fail:
                raise self.fail
            return [list(r) for r in self.values]

        def update(self, values, range_name, value_input_option):
            self.values, self.writes = [list(r) for r in values], self.writes + 1

        def freeze(self, rows):
            pass

        def resize(self, **kw):
            pass

    def __init__(self, main=("QQA.US", "QQB.US"), held_=("QQH.US",), calendar=None, fail=None, main_page=None, run_of=True):
        """main_page: the plan's page as the workbook gives it (default: its table of the qualified names `main`, whole). run_of: the prior
        calendar is the page that its last run's record speaks of (the default); False: that run left no record; a grid: that record."""
        self.tabs = {"Top_10_Investments": self.Tab(plan_page(main) if main_page is None else main_page, fail), "My_Portfolio": self.Tab([["Symbol"]] + [[s] for s in held_]),
                     "Calendar_Events": self.Tab(calendar if calendar is not None else [list(sync.HEADERS)])}
        if calendar is not None and run_of is not False:
            self.tabs[RUN_TAB] = self.Tab(ran(calendar, main) if run_of is True else run_of)

    def worksheet(self, name):
        if name not in self.tabs:
            raise WorksheetNotFound(name)
        return self.tabs[name]

    def add_worksheet(self, title, rows, cols):      # run_calendar_sync 1.3.7: the tab of the run's mark, made by the first run that leaves one
        self.tabs[title] = self.Tab([])
        self.tabs[title].row_count, self.tabs[title].col_count = rows, cols
        return self.tabs[title]


class WorksheetNotFound(Exception):
    pass


def ran(page, main=("QQA.US", "QQB.US"), copy_=True, unread=None, **change):
    """The record that a run of the calendar leaves of the page it wrote (_Run_calendar_sync), 42 hours before the cut: the digest of the page
    and - copy_ - the copy of its earnings days (run_calendar_sync.kept_dates). copy_ False: a record as a66133c9 left it, without the copy.
    unread: the securities that the run still held unread - also those without a row (run_calendar_sync.apply_sticky.unread)."""
    said = sync.harvest_record([("Top_10_Investments", len(main))], list(main), "2026-11-08 15:16", True, [list(r) for r in page[1:]] if copy_ else None, unread)
    said["harvest"].update(change)
    return pp.producer_record("calendar_sync", {"TFB_CALENDAR_ENABLED": "1"}, ROOT, NOW - dt.timedelta(hours=42), page, dict(said, attempt=RAN))


def plan_page(names, declared=None):
    """The plan's page as the plan reads it: its one table of the qualified names, with their count in its title."""
    return [["TOP 10 INVESTMENTS - DECISION"], [], ["ALL QUALIFIED - INVEST opportunity set (%d)" % (len(names) if declared is None else declared)], list(QH)] + [
        qrow(n, sym, "Technology", 20.0, "") for n, sym in enumerate(names, 1)] + [[], ["NEAR MISS"]]


def synced(monkeypatch, respond, capsys=None, **kw):
    """One run of the calendar's sync on the provider's real code: (exit code, the tab as the plan will read it, its writes). The time that
    a run stamps is the machine's own: it is set to the evening before the cut."""
    provider(monkeypatch, respond, kw.pop("yf", None), kw.pop("today", None))
    day = kw.pop("day", TODAY - dt.timedelta(days=1))                         # the sync's own day (Riyadh)
    wb = CalBook(**kw)
    monkeypatch.setattr(sync, "_open_book", lambda: wb)
    monkeypatch.setattr(sync, "_today_riyadh", lambda: day)
    monkeypatch.setattr(sync, "_PAGE_WAIT_S", 0)
    monkeypatch.delenv("TFB_CALENDAR_PAGES", raising=False)
    monkeypatch.setenv("TFB_PLAN_PUBLICATION", "on")                         # as its workflow runs it
    code = sync.main(["--write"])
    tab = wb.tabs["Calendar_Events"]
    eve = lambda c: re.sub(r"20\d\d-\d\d-\d\d \d\d:\d\d", lambda m: "2026-11-09 15:16" if m.group(0) > "2026-11-11" else m.group(0), c) if isinstance(c, str) else c  # noqa: E731
    grid = [[eve(c) for c in r] for r in tab.values if any(r)]
    return code, grid, tab.writes


def earnings(payload=None, status=200, error=None):
    async def respond(request):
        if "/calendar/earnings" not in str(request.url.path):
            return httpx.Response(200, json=[], request=request)
        if error:
            raise error("synthetic", request=request)
        return httpx.Response(status, json=payload, request=request)
    return respond


DATES = {"type": "Earnings", "earnings": [{"code": "QQA.US", "report_date": "2026-12-24"}, {"code": "QQH.US", "report_date": "2026-12-01"}]}


def served(reports, how=None):
    """The provider as it answers: for each request the entries of the codes that were asked, under the request's own symbols (EODHD echoes
    them). how(codes) may answer a request another way: an HTTP status, or a whole payload."""
    async def respond(request):
        if "/calendar/earnings" not in str(request.url.path):
            return httpx.Response(200, json=[], request=request)
        codes = str(request.url.params.get("symbols")).split(",")
        other = how(codes) if how else None
        if isinstance(other, int):
            return httpx.Response(other, json={}, request=request)
        if other is not None:
            return httpx.Response(200, json=other, request=request)
        return httpx.Response(200, json={"type": "Earnings", "symbols": ",".join(codes), "earnings": [{"code": c, "report_date": reports[c]} for c in codes if c in reports]}, request=request)
    return respond


@pytest.mark.parametrize("name,respond,answer,day_", [
    ("an honest empty list", earnings({"type": "Earnings", "earnings": []}), "answered", "economic"),
    ("a list that names QQA alone", earnings(DATES), "answered", "economic"),
    ("a timeout", earnings(error=httpx.ReadTimeout), "failed - timeout", "technical"),
    ("an error object in a 200", earnings({"error": "synthetic limit"}), "failed - not an earnings list", "technical"),
    ("a 200 that is null", earnings(None), "failed - not an earnings list", "technical"),
    ("a 503", earnings({"x": 1}, status=503), "failed - HTTP 503", "technical")])
def test_t2_the_provider_the_sync_the_plan_and_the_receipt_together(name, respond, answer, day_, monkeypatch):
    """P1-2 of fa11e129: a timeout and an error object gave the same economic BUY as an honest empty answer. The provider absorbed the
    failure before the sync could mark it."""
    code, grid, writes = synced(monkeypatch, respond)
    assert code == 0 and writes == 1 and [r[0] for r in grid[1:]] == ["QQA.US", "QQB.US", "QQH.US"]
    notes = {r[0]: pp.earnings_answer(r[6]) for r in grid[1:]}
    assert all(("%s - %s" % (n["outcome"], n["why"]) if n["why"] else n["outcome"]) == answer for n in notes.values()), notes
    dated = name == "a list that names QQA alone"
    assert grid[1][1:3] == (["2026-12-24", 45] if dated else ["", ""]) and grid[2][1] == ""
    b = earn_cut([CAL_HEAD] + [list(r) for r in grid[1:]], monkeypatch)
    seen = record(b)["cut"]["considered"]["primary"]
    if day_ == "economic":
        assert kinds(b) == {"QQA.US": "PICK", "QQB.US": "PICK"} and held(b) == {"primary": []} and record(b)["cut"]["disposition"] == {"primary": ""}
        assert (seen["QQB.US"]["earn"], seen["QQB.US"]["earn_failed"], seen["QQB.US"]["earn_answer"]) == ("UNKNOWN", False, "answered") and seen["QQA.US"]["earn"] == ("CLEAR" if dated else "UNKNOWN")
        assert "eligible on paper only, never for a funded purchase" in dict(picks(b))["QQB.US"]
    else:
        assert kinds(b) == {"QQA.US": "PIPELINE", "QQB.US": "PIPELINE"} and picks(b) == []
        assert all((seen[s]["earn"], seen[s]["earn_failed"], seen[s]["earn_needed"]) == ("UNKNOWN", True, True) for s in seen)
        word = "a name was to be judged on an earnings calendar that gave no answer for it: no clearance and no turning away rests on that"
        assert record(b)["cut"]["disposition"] == {"primary": word} and word in held(b)["primary"] and all(pp.is_technical(r["Labels"]) for r in ledger(b))


def test_t2_a_code_that_the_provider_does_not_know_is_turned_away_by_rule(monkeypatch):
    """With the 404 split on, one unknown code is found and named: the provider cannot answer for it. The others of its batch were answered."""
    async def respond(request):
        if "/calendar/earnings" not in str(request.url.path):
            return httpx.Response(200, json=[], request=request)
        codes = str(request.url.params.get("symbols")).split(",")
        mine = {"type": "Earnings", "symbols": ",".join(codes), "earnings": [e for e in DATES["earnings"] if e["code"] in codes]}      # the provider answers for the codes it was asked
        return httpx.Response(404, json={}, request=request) if "QQB.US" in codes else httpx.Response(200, json=mine, request=request)
    monkeypatch.setenv("TFB_CALENDAR_SPLIT_404", "on")
    code, grid, _w = synced(monkeypatch, respond)
    notes = {r[0]: pp.earnings_answer(r[6])["outcome"] for r in grid[1:]}
    assert code == 0 and notes == {"QQA.US": "answered", "QQB.US": "rejected", "QQH.US": "answered"}
    b = earn_cut([CAL_HEAD] + [list(r) for r in grid[1:]], monkeypatch)
    assert kinds(b) == {"QQA.US": "PICK", "QQB.US": "PIPELINE"} and held(b) == {"primary": []}
    monkeypatch.setenv("TFB_CALENDAR_SPLIT_404", "off")                       # without the split a 404 names nobody: the whole batch has no answer
    _c, whole_batch, _w = synced(monkeypatch, respond)
    assert {pp.earnings_answer(r[6])["outcome"] + pp.earnings_answer(r[6])["why"] for r in whole_batch[1:]} == {"failedHTTP 404"}


def test_t2_a_page_of_the_calendar_that_cannot_be_read_stops_its_run(monkeypatch, capsys):
    """P1-2, the fourth case: the main page's harvest failed, the portfolio's succeeded, and the tab was replaced by the calendar of the
    portfolio alone - an economic BUY of the main page's names on no answer at all."""
    yesterday = [list(sync.HEADERS), ["QQA.US", "2026-12-24", 46, "", "", OLD, ANSWERED.replace(EVE, OLD)], ["QQB.US", "", "", "", "", "", NO_DATE.replace(EVE, OLD)]]
    code, grid, writes = synced(monkeypatch, earnings(DATES), calendar=[list(r) for r in yesterday], fail=RuntimeError("synthetic"))
    err = capsys.readouterr().err
    assert code == 2 and writes == 0 and grid == yesterday                    # nothing fetched, nothing written: the last whole run stands, with its own times
    assert "ERROR: cannot read page Top_10_Investments (RuntimeError)" in err and "try 2 of 3" in err and "the tab is left as the last whole run wrote it" in err
    b = earn_cut([CAL_HEAD] + [list(r) for r in grid[1:]], monkeypatch)       # the next cut, 42.7 hours after that run
    seen = record(b)["cut"]["considered"]["primary"]
    assert all((seen[x]["earn"], seen[x]["earn_failed"], seen[x]["earn_needed"]) == ("UNKNOWN", True, True) and "42.7 hours before the cut" in seen[x]["earn_why"] for x in seen)
    assert "the calendar's date for it (2026-12-24) clears nothing" in seen["QQA.US"]["earn_why"]      # ruling j on 5b57d31b: a distant date clears for 36 hours, as any answer does
    assert kinds(b) == {"QQA.US": "PIPELINE", "QQB.US": "PIPELINE"} and held(b)["primary"]      # technical: the calendar covers its names no longer
    none = earn_cut([CAL_HEAD], monkeypatch)                                  # and a calendar that was never written: nobody was answered
    assert set(kinds(none).values()) == {"PIPELINE"} and "Calendar_Events" in record(none)["cut"]["disposition"]["primary"] and held(none)["primary"]
    missing = CalBook()
    missing.tabs["Top_10_Investments"].fail = type("WorksheetNotFound", (Exception,), {})("gone")
    monkeypatch.setattr(sync, "_open_book", lambda: missing)
    assert sync.main(["--write"]) == 2 and "try 2 of 3" not in capsys.readouterr().err      # a page that is not there is not tried again


def test_t2_what_the_provider_says_of_each_request(monkeypatch):
    provider(monkeypatch, served({"QQA.US": "2026-12-24"}))
    dates, asked = cp._run_sync(cp.fetch_earnings_report(["QQA.US", "qqb.us", "2222.SR", ""]))
    assert dates == {"QQA.US": "2026-12-24"} == cp._run_sync(cp.fetch_earnings_map(["QQA.US", "qqb.us", "2222.SR", ""]))      # the dates are fetch_earnings_map's own
    assert asked == {"QQA.US": {"outcome": "answered", "why": ""}, "QQB.US": {"outcome": "answered", "why": ""},
                     "2222.SR": {"outcome": "not covered", "why": "the provider does not cover the Saudi market"}}
    ctx, said = cp.fetch_event_context_report_sync(["QQA.US", "QQB.US"])
    assert ctx == cp.fetch_event_context_sync(["QQA.US", "QQB.US"]) and {"earnings": said["earnings"]} == {"earnings": {
        "QQA.US": {"outcome": "answered", "why": "", "own": ["2026-12-24"]}, "QQB.US": {"outcome": "answered", "why": ""}}}      # "own": the primary's own days, where it names any
    monkeypatch.setattr(cp, "is_enabled", lambda: False)
    assert cp._run_sync(cp.fetch_earnings_report(["QQA.US"])) == ({}, {"QQA.US": {"outcome": "not asked", "why": "the provider is switched off or has no key"}})
    monkeypatch.setattr(cp, "_flag_enabled", lambda: False)
    off = {"QQA.US": {"outcome": "not asked", "why": "the calendar is switched off"}}
    assert cp.fetch_event_context_report_sync(["QQA.US"])[1] == {"earnings": off, "dividends": off, "paid": {}, "others": {}}
    for exc, want in ((httpx.ReadTimeout("x"), "timeout"), (httpx.ConnectTimeout("x"), "timeout"), (ValueError("x"), "not an earnings list"), (RuntimeError("secret=abc"), "RuntimeError")):
        assert cp._why_failed(exc) == want                                    # never the error's own text: it can hold an address
    assert not hasattr(cp, "_earnings_items")                                # the list helper of the first correction: an answer is read whole by _earnings_read()


# ----------------------------------------------------------------------------- U1, U2: one answer, read whole or failed
ASKED = ["QQA.US", "QQB.US"]
OK_ = ("answered", "", "")


@pytest.mark.parametrize("name,payload,want", [
    ("an empty list under its name", {"type": "Earnings", "symbols": "QQA.US,QQB.US", "earnings": []}, {"QQA.US": OK_, "QQB.US": OK_}),
    ("a bare empty list", [], {"QQA.US": OK_, "QQB.US": OK_}),
    ("a date for one of them", {"symbols": "QQB.US,QQA.US", "earnings": [{"code": "QQA.US", "report_date": "2026-11-12", "date": "2026-09-30"}]}, {"QQA.US": ("answered", "", "2026-11-12"), "QQB.US": OK_}),
    ("the earliest of two, and one that has passed", [{"code": "qqa.us", "report_date": "2027-02-10"}, {"symbol": "QQA.US", "report_date": "2026-11-12"}, {"code": "QQA.US", "report_date": "2026-11-09"}],
     {"QQA.US": ("answered", "", "2026-11-12"), "QQB.US": OK_}),
    # P1-2 of 91494745 (ruling 8): the provider's "date" is the END OF THE FISCAL PERIOD. An entry without a report_date has no report date
    ("a fiscal period that has ended, and no report date", [{"code": "QQA.US", "date": "2026-09-30"}], {"QQA.US": ("malformed", "it has no report date", ""), "QQB.US": OK_}),
    ("a fiscal period that ends ahead, and no report date", [{"code": "QQA.US", "date": "2026-12-31"}], {"QQA.US": ("malformed", "it has no report date", ""), "QQB.US": OK_}),
    ("no report date beside an entry that has one", [{"code": "QQA.US", "date": "2026-12-31"}, {"code": "QQA.US", "report_date": "2026-11-12", "date": "2026-09-30"}],
     {"QQA.US": ("malformed", "it has no report date", "2026-11-12"), "QQB.US": OK_}),
    ("an error beside an empty list", {"error": "limit", "earnings": []}, {c: ("failed", "the answer carries an error", "") for c in ASKED}),
    ("errors beside a list with a date", {"Errors": ["x"], "earnings": [{"code": "QQA.US", "report_date": "2026-11-12"}]},
     {"QQA.US": ("failed", "the answer carries an error", "2026-11-12"), "QQB.US": ("failed", "the answer carries an error", "")}),      # the date that could be read is kept: it must still block
    ("a message beside the list", {"message": "try later", "earnings": []}, {c: ("failed", "the answer carries an error", "") for c in ASKED}),
    ("an error that is empty is none", {"error": "", "errors": [], "message": None, "earnings": []}, {"QQA.US": OK_, "QQB.US": OK_}),
    ("a list that holds null", [None], {c: ("malformed", "the answer holds an entry that names no code", "") for c in ASKED}),
    ("a list that holds null beside a date", [None, {"code": "QQA.US", "report_date": "2026-11-12"}],
     {"QQA.US": ("malformed", "the answer holds an entry that names no code", "2026-11-12"), "QQB.US": ("malformed", "the answer holds an entry that names no code", "")}),
    ("an entry without a code", [{"report_date": "2026-11-12"}], {c: ("malformed", "the answer holds an entry that names no code", "") for c in ASKED}),
    ("an entry that is text", ["QQA.US"], {c: ("malformed", "the answer holds an entry that names no code", "") for c in ASKED}),
    ("31 November", [{"code": "QQA.US", "report_date": "2026-11-31"}], {"QQA.US": ("malformed", "its report date is not a date", ""), "QQB.US": OK_}),      # the entry's own code alone
    ("31 November beside a real date", [{"code": "QQA.US", "report_date": "2026-11-31"}, {"code": "QQA.US", "report_date": "2026-12-24"}],
     {"QQA.US": ("malformed", "its report date is not a date", "2026-12-24"), "QQB.US": OK_}),
    ("a date cut short", [{"code": "QQA.US", "report_date": "2026-11"}], {"QQA.US": ("malformed", "its report date is not a date", ""), "QQB.US": OK_}),
    ("no date at all", [{"code": "QQA.US"}], {"QQA.US": ("malformed", "it has no report date", ""), "QQB.US": OK_}),
    ("a code that was not asked", [{"code": "QQZ.US", "report_date": "2026-11-12"}], {c: ("failed", "the answer holds a code that was not asked", "") for c in ASKED}),
    ("a code that was not asked, beside one that was", [{"code": "QQZ.US", "report_date": "2026-11-11"}, {"code": "QQB.US", "report_date": "2026-11-12"}],
     {"QQA.US": ("failed", "the answer holds a code that was not asked", ""), "QQB.US": ("failed", "the answer holds a code that was not asked", "2026-11-12")}),
    ("the symbols of another request", {"symbols": "QQA.US,QQZ.US", "earnings": []}, {c: ("failed", "the answer is of another request", "") for c in ASKED}),
    ("fewer symbols than were asked", {"symbols": "QQA.US", "earnings": []}, {c: ("failed", "the answer is of another request", "") for c in ASKED}),
    ("no list", {"earnings": None}, {c: ("failed", "not an earnings list", "") for c in ASKED}),
    ("an error object", {"error": "x"}, {c: ("failed", "not an earnings list", "") for c in ASKED}),
    ("null", None, {c: ("failed", "not an earnings list", "") for c in ASKED}),
    ("text", "limit reached", {c: ("failed", "not an earnings list", "") for c in ASKED})])
def test_u2_one_answer_is_read_whole_or_it_has_failed(name, payload, want):
    """P1-5 of 5b57d31b: an HTTP 200 that carried an error beside an empty list, a list that held null and an entry whose date was 31
    November each read "answered, nothing is scheduled" - and the name was bought as one without a report in sight."""
    assert cp._earnings_read(payload, ASKED, TODAY) == want


def test_u2_an_answer_may_name_the_code_as_it_was_before_translation():
    got = cp._earnings_read([{"code": "QQV.L", "report_date": "2026-11-12"}], ["QQV.LSE"], TODAY, {"QQV.L": "QQV.LSE"})
    assert got == {"QQV.LSE": ("answered", "", "2026-11-12")}
    # ... and where no translation says so, QQV.L beside a requested QQV.LSE is the requested code with its end left off: whose report it
    # is, is not known (after the review of 28a1adda - it was "failed", another security's; the code QQV.TO still is)
    assert cp._earnings_read([{"code": "QQV.L", "report_date": "2026-11-12"}], ["QQV.LSE"], TODAY) == {"QQV.LSE": ("malformed", "the answer holds an entry whose issuer cannot be told", "")}
    assert cp._earnings_read([{"code": "QQV.TO", "report_date": "2026-11-12"}], ["QQV.LSE"], TODAY)["QQV.LSE"][0] == "failed"
    # a share class is one code under either spelling of its ticker - unless two codes of the request read the same way
    assert cp._earnings_read([{"code": "QQK.B.US", "report_date": "2026-11-12"}], ["QQK-B.US", "QQA.US"], TODAY) == {"QQK-B.US": ("answered", "", "2026-11-12"), "QQA.US": OK_}
    assert cp._earnings_read([{"code": "qqk-b.us", "report_date": "2026-11-12"}], ["QQK.B.US"], TODAY) == {"QQK.B.US": ("answered", "", "2026-11-12")}
    two = cp._earnings_read([{"code": "QQK/B.US", "report_date": "2026-11-12"}], ["QQK-B.US"], TODAY)
    assert two == {"QQK-B.US": ("malformed", "the answer holds an entry whose issuer cannot be told", "")}      # P1-3 of 49f8b279: no whole code - it is not shown to be another issuer's
    both = cp._earnings_read([{"code": "QQK.B.US", "report_date": "2026-11-12"}], ["QQK-B.US", "QQK.B.US"], TODAY)      # asked under both: the entry is the one it names
    assert both == {"QQK-B.US": OK_, "QQK.B.US": ("answered", "", "2026-11-12")}
    assert cp._earnings_read([{"code": "QQK_B.US", "report_date": "2026-11-12"}], ["QQK-B.US", "QQK.B.US"], TODAY)["QQK-B.US"][0] == "malformed"
    # the requested code's letters with its class sign left out: it was "failed" (a whole code of another security) - after the review of
    # 28a1adda it is ambiguous, as the requested code cut short is. A whole code of another TICKER is another security's, as before.
    assert cp._earnings_read([{"code": "QQKB.US", "report_date": "2026-11-12"}], ["QQK-B.US", "QQK.B.US"], TODAY)["QQK-B.US"][0] == "malformed"
    assert cp._earnings_read([{"code": "QQKC.US", "report_date": "2026-11-12"}], ["QQK-B.US", "QQK.B.US"], TODAY)["QQK-B.US"][0] == "failed"


SPLIT = {"QQA.US": "2026-11-12"}                                             # QQA reports in two days


def test_u1_a_half_that_fails_does_not_throw_the_other_halfs_answer_away(monkeypatch):
    """P1-4 of 5b57d31b. Three codes in one request: 404. The split asks QQA alone - its report is on 12 Nov - and then QQB with QQH: 503.
    The error of the second half threw the first half's answer away; the calendar kept QQA's older date, 24 Dec, and the plan read CLEAR
    and bought QQA two days before its report."""
    monkeypatch.setenv("TFB_CALENDAR_SPLIT_404", "on")
    asked_ = []
    how = lambda codes: (asked_.append(codes), 404 if len(codes) == 3 else 503 if "QQB.US" in codes else None)[1]  # noqa: E731
    provider(monkeypatch, served(SPLIT, how))
    dates, asked = cp._run_sync(cp.fetch_earnings_report(["QQA.US", "QQB.US", "QQH.US"]))
    assert asked_ == [["QQA.US", "QQB.US", "QQH.US"], ["QQA.US"], ["QQB.US", "QQH.US"]]
    assert dates == {"QQA.US": "2026-11-12"} and asked == {"QQA.US": {"outcome": "answered", "why": ""}, "QQB.US": {"outcome": "failed", "why": "HTTP 503"}, "QQH.US": {"outcome": "failed", "why": "HTTP 503"}}
    yesterday = [list(sync.HEADERS), ["QQA.US", "2026-12-24", 46, "", "", OLD, ANSWERED.replace(EVE, OLD)], ["QQB.US", "2026-12-28", 50, "", "", OLD, ANSWERED.replace(EVE, OLD)]]
    code, grid, _w = synced(monkeypatch, served(SPLIT, how), calendar=yesterday)
    rows = {r[0]: r for r in grid[1:]}
    assert code == 0 and rows["QQA.US"][1] == "2026-11-12" and pp.earnings_answer(rows["QQA.US"][6]) == {"outcome": "answered", "at": EVE, "why": "", "kept": False, "kept_from": None}
    assert rows["QQB.US"][1] == "2026-12-28" and pp.earnings_answer(rows["QQB.US"][6]) == {"outcome": "failed", "at": EVE, "why": "HTTP 503", "kept": True, "kept_from": OLD}
    b = earn_cut([CAL_HEAD] + [list(r) for r in grid[1:]], monkeypatch)       # the cut of 10 Nov
    seen = record(b)["cut"]["considered"]["primary"]
    assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_seen"]) == ("BLOCK", EVE) and {r["Symbol"]: r["Waiting For"] for r in ledger(b)}["QQA.US"] == "earnings in 2 day(s)"
    assert (seen["QQB.US"]["earn"], seen["QQB.US"]["earn_failed"], seen["QQB.US"]["earn_needed"]) == ("UNKNOWN", True, True)      # its kept date was first seen 42.7 hours before the cut
    assert picks(b) == [] and held(b)["primary"] and record(b)["cut"]["disposition"]["primary"]      # QQA is not bought, and the list that had to judge QQB decided nothing


def test_u1_an_entry_of_a_code_that_a_request_was_not_asked_for_is_given_to_nobody(monkeypatch):
    """The second half answers with QQA's entry - a date of 24 Dec that it was not asked for. It is no answer of that request, and it does not
    replace what QQA's own request said."""
    monkeypatch.setenv("TFB_CALENDAR_SPLIT_404", "on")
    stray = {"type": "Earnings", "symbols": "QQB.US,QQH.US", "earnings": [{"code": "QQA.US", "report_date": "2026-12-24"}]}
    how = lambda codes: 404 if len(codes) == 3 else stray if "QQB.US" in codes else None  # noqa: E731
    provider(monkeypatch, served(SPLIT, how))
    dates, asked = cp._run_sync(cp.fetch_earnings_report(["QQA.US", "QQB.US", "QQH.US"]))
    assert dates == {"QQA.US": "2026-11-12"} and asked["QQA.US"] == {"outcome": "answered", "why": ""}
    assert asked["QQB.US"] == asked["QQH.US"] == {"outcome": "failed", "why": "the answer holds a code that was not asked"}
    swapped = lambda codes: 404 if len(codes) == 3 else {"symbols": "QQA.US", "earnings": []} if "QQB.US" in codes else None  # noqa: E731 - the answer to another request
    provider(monkeypatch, served(SPLIT, swapped))
    assert cp._run_sync(cp.fetch_earnings_report(["QQA.US", "QQB.US", "QQH.US"]))[1]["QQB.US"] == {"outcome": "failed", "why": "the answer is of another request"}
    monkeypatch.setenv("TFB_CALENDAR_SPLIT_404", "off")                       # and without the split: one request, one answer for its own codes
    provider(monkeypatch, served(SPLIT))
    assert cp._run_sync(cp.fetch_earnings_report(["QQA.US", "QQB.US"])) == ({"QQA.US": "2026-11-12"}, {"QQA.US": {"outcome": "answered", "why": ""}, "QQB.US": {"outcome": "answered", "why": ""}})
    provider(monkeypatch, served(SPLIT, lambda codes: 503))
    assert cp._run_sync(cp.fetch_earnings_report(["QQA.US", "QQB.US"])) == ({}, {"QQA.US": {"outcome": "failed", "why": "HTTP 503"}, "QQB.US": {"outcome": "failed", "why": "HTTP 503"}})


@pytest.mark.parametrize("name,payload,who,why", [
    ("an error beside an empty list", {"error": "synthetic limit", "earnings": []}, ("QQA.US", "QQB.US", "QQH.US"), "the answer carries an error"),
    ("a list that holds null", {"earnings": [None]}, ("QQA.US", "QQB.US", "QQH.US"), "the answer holds an entry that names no code"),
    ("QQA reports on 31 November", {"earnings": [{"code": "QQA.US", "report_date": "2026-11-31"}]}, ("QQA.US",), "its report date is not a date")])
def test_u2_a_damaged_answer_from_the_provider_to_the_receipt(name, payload, who, why, monkeypatch):
    """P1-5 of 5b57d31b, end to end: each gave "answered", UNKNOWN and an economic BUY."""
    code, grid, _w = synced(monkeypatch, earnings(payload))
    notes = {r[0]: pp.earnings_answer(r[6]) for r in grid[1:]}
    word = "failed" if why == "the answer carries an error" else "malformed"   # an answer that could not be had - or a report that was read and is none (P1-4 of 91494745)
    assert code == 0 and {s for s, n in notes.items() if n["outcome"] == word} == set(who) and all(n["why"] == why for s, n in notes.items() if s in who), notes
    assert all(n["outcome"] == "answered" for s, n in notes.items() if s not in who)
    b = earn_cut([CAL_HEAD] + [list(r) for r in grid[1:]], monkeypatch)
    seen = record(b)["cut"]["considered"]["primary"]
    assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_failed"], seen["QQA.US"]["earn_needed"]) == ("UNKNOWN", True, True) and "QQA.US" not in dict(picks(b))
    assert held(b)["primary"] and record(b)["cut"]["disposition"]["primary"] and all(pp.is_technical(r["Labels"]) for r in ledger(b))


def test_u2_a_date_read_from_a_damaged_answer_still_blocks(monkeypatch):
    """"Preserve any readable adverse date": QQA's report in two days stands in an answer that also holds null. The answer has failed - it
    clears nobody - and QQA is not bought into its report."""
    code, grid, _w = synced(monkeypatch, earnings({"earnings": [None, {"code": "QQA.US", "report_date": "2026-11-12"}]}))
    rows = {r[0]: r for r in grid[1:]}
    assert code == 0 and rows["QQA.US"][1] == "2026-11-12" and pp.earnings_answer(rows["QQA.US"][6])["outcome"] == "malformed" and pp.earnings_seen(pp.earnings_answer(rows["QQA.US"][6])) is None
    b = earn_cut([CAL_HEAD] + [list(r) for r in grid[1:]], monkeypatch)
    seen = record(b)["cut"]["considered"]["primary"]
    assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_failed"]) == ("BLOCK", False) and "a date that could not clear" in seen["QQA.US"]["earn_why"]
    assert {r["Symbol"]: r["Waiting For"] for r in ledger(b)}["QQA.US"] == "earnings in 2 day(s)" and picks(b) == [] and held(b)["primary"]      # and QQB, whom the answer failed, makes the day technical
    far = synced(monkeypatch, earnings({"earnings": [None, {"code": "QQA.US", "report_date": "2026-12-24"}]}))[1]      # a distant date of such an answer clears nothing
    late = earn_cut([CAL_HEAD] + [list(r) for r in far[1:]], monkeypatch)
    assert (record(late)["cut"]["considered"]["primary"]["QQA.US"]["earn"], record(late)["cut"]["considered"]["primary"]["QQA.US"]["earn_failed"]) == ("UNKNOWN", True)


# ----------------------------------------------------------------------------- U3: a page is read whole or the run stops
@pytest.mark.parametrize("name,page,word", [
    ("the page came back empty", [], "it came back empty"), ("a page of blank cells", [["", None], []], "it came back empty"),
    ("its Symbol header is renamed", [["Ticker", "Name"], ["QQA.US", "a"], ["QQB.US", "b"]], "it holds no table with a Symbol column"),
    ("a title and no table", [["TOP 10 INVESTMENTS"], ["Last run 2026-11-10"]], "it holds no table with a Symbol column")])
def test_u3_a_decision_page_without_its_table_stops_the_run(name, page, word, monkeypatch, capsys):
    """P1-6 of 5b57d31b: an empty answer for the main page, or its Symbol header renamed, beside a portfolio page that reads - the tab was
    replaced by the calendar of the portfolio alone, and the main page's names waited "by rule" on a calendar that had never seen them."""
    yesterday = [list(sync.HEADERS), ["QQA.US", "2026-12-24", 46, "", "", OLD, ANSWERED.replace(EVE, OLD)], ["QQB.US", "", "", "", "", "", NO_DATE.replace(EVE, OLD)]]
    provider(monkeypatch, earnings(DATES))
    wb = CalBook(calendar=[list(r) for r in yesterday])
    wb.tabs["Top_10_Investments"].values = page
    monkeypatch.setattr(sync, "_open_book", lambda: wb)
    monkeypatch.setattr(sync, "_PAGE_WAIT_S", 0)                             # the page is read again before the run stops: no waiting here
    monkeypatch.delenv("TFB_CALENDAR_PAGES", raising=False)
    assert sync.main(["--write"]) == 2 and wb.tabs["Calendar_Events"].writes == 0 and wb.tabs["Calendar_Events"].values == yesterday      # the last whole run stands, with its own times
    err = capsys.readouterr().err
    assert "ERROR: page Top_10_Investments is not whole (%s)" % word in err and "nothing fetched, the tab is left as the last whole run wrote it" in err
    other = CalBook(calendar=[list(r) for r in yesterday])                   # the portfolio page the same
    other.tabs["My_Portfolio"].values = page
    monkeypatch.setattr(sync, "_open_book", lambda: other)
    assert sync.main(["--write"]) == 2 and other.tabs["Calendar_Events"].writes == 0


def test_u3_a_table_that_lists_no_name_is_whole(monkeypatch, capsys):
    code, grid, writes = synced(monkeypatch, served({}), held_=())           # nothing is held: the portfolio's table has its header and no row
    assert code == 0 and writes == 1 and [r[0] for r in grid[1:]] == ["QQA.US", "QQB.US"] and "page My_Portfolio: 0 symbols" in capsys.readouterr().err
    assert synced(monkeypatch, served({}), main=(), held_=())[0] == 2         # and with no name on any page there is nothing to do, as it was


# ----------------------------------------------------------------------------- U4: the run's record, and the name without a row
def test_u4_the_run_leaves_its_proof_and_the_plan_reads_a_name_without_a_row_on_it(monkeypatch, tmp_path, capsys):
    """Ruling i on 5b57d31b, end to end. The calendar ran on QQA alone; QQB came to the main page afterwards. It waits "by rule" only because
    the run's own record shows that the tab the plan reads is the one that run wrote, from a harvest of the plan's page."""
    proof = tmp_path / "producer_page.json"
    monkeypatch.setenv(pp.PROOF, str(proof))
    code, grid, _w = synced(monkeypatch, served({"QQA.US": "2026-12-24"}), main=("QQA.US",), held_=("QQH.US",))
    left = __import__("json").loads(proof.read_text(encoding="utf-8"))
    assert code == 0 and left["tab"] == "Calendar_Events" and [r[0] for r in left["rows"]] == ["Symbol", "QQA.US", "QQH.US"]
    took = left["extra"]["harvest"]
    assert (took["pages"], took["symbols"], took["reports"]) == ({"Top_10_Investments": 1, "My_Portfolio": 1}, 2, True) and took["keys"] == sync.harvest_record([], ["QQA.US", "QQH.US"], "", True)["harvest"]["keys"]
    assert took["at"] == pp.earnings_answer(left["rows"][1][6])["at"]         # the time that the run's notes carry
    wb = book(Calendar_Events=Sheet([list(r) for r in left["rows"]]))         # the workbook after the run, and the workflow's next command
    env = {"TFB_PLAN_PUBLICATION": "on", "TFB_CALENDAR_ENABLED": "1", "GITHUB_RUN_ID": "7", pp.PROOF: str(proof)}
    assert pp.main(["--producer", "calendar_sync"], book=wb, now=NOW - dt.timedelta(hours=18), env=env) == 0 and "the run of calendar_sync is on record" in capsys.readouterr().out
    said = pp.read_producer(wb.tabs[RUN_TAB].values, "calendar_sync")
    assert said["harvest"] == took and said["page_sha256"] == pp.page_sha(left["rows"], "calendar_sync") and set(said["files"]) == set(pp.PRODUCERS["calendar_sync"]) and None not in said["files"].values()
    assert said["settings"] == {"TFB_CALENDAR_ENABLED": "1", "TFB_PLAN_PUBLICATION": "on"} and said["producer"] == "calendar_sync"
    cal = [CAL_HEAD] + [list(r) for r in grid[1:]]                            # the plan's morning: the same page, the run's times set to the evening before
    monkeypatch.setenv("TFB_PLAN_PICKS", "2")
    monkeypatch.setenv("GITHUB_SHA", "c0ffee")
    record_ = pp.producer_record("calendar_sync", env, ROOT, NOW - dt.timedelta(hours=18), cal, pp.proof_extra(str(proof)))
    b = tabs(forecast=False, cal=cal, run_of=record_)
    assert run(b, monkeypatch=monkeypatch) == 0 and kinds(b) == {"QQA.US": "PICK", "QQB.US": "PIPELINE"} and held(b) == {"primary": []}
    # after the review of da2b4d5e (P1-4): the run's record keeps its page's earnings days, for the next run - and the cut's own record
    # keeps the run's record without that copy (it is the next run's to restore from, not a second calendar in every day's record)
    assert took["dates"] == {"QQA.US": ["2026-12-24", took["at"], 0, ""]} and took["sources"] == [pp.earnings_source(left["rows"][1][6])] and took["sources"][0]
    kept_ = record(b)["cut"]["evidence"]["calendar"]["producer"]
    assert kept_["harvest"] == {k: v for k, v in took.items() if k not in ("dates", "sources")} and kept_["page_sha256"] == pp.page_sha(cal, "calendar_sync") and "QQA.US" not in str({k: v for k, v in kept_["harvest"].items() if k != "dividends"})
    assert pp.producer_kept(None) is None and pp.producer_kept("x") is None and pp.producer_kept({"harvest": "x", "at": 1}) == {"harvest": "x", "at": 1}
    assert record(b)["cut"]["considered"]["primary"]["QQB.US"]["earn_absent"] is True and record(b)["cut"]["evidence"]["calendar"]["complete"] is True
    changed = tabs(forecast=False, cal=cal[:2], run_of=record_)               # a row gone from the tab since the run wrote it: not that run's page
    assert run(changed, monkeypatch=monkeypatch) == 0 and kinds(changed) == {"QQA.US": "PIPELINE", "QQB.US": "PIPELINE"}      # P1-5 of a66133c9: QQA's own row clears nothing on such a page
    assert record(changed)["cut"]["considered"]["primary"]["QQA.US"]["earn_failed"] is True and record(changed)["cut"]["disposition"]["primary"]
    assert record(changed)["cut"]["evidence"]["calendar"]["complete_why"] == "the calendar is not the page that its run's record speaks of"
    # a run that only read the page back as it stood writes no record, and one whose page is not as it wrote it writes none either
    same = pp.main(["--producer", "calendar_sync"], book=wb, now=NOW, env=env)
    assert same == 0 and "the page is as it was: the record of the run that made it stays" in capsys.readouterr().out and pp.read_producer(wb.tabs[RUN_TAB].values, "calendar_sync") == said
    wb.tabs["Calendar_Events"].values[1][1] = "2027-01-15"
    assert pp.main(["--producer", "calendar_sync"], book=wb, now=NOW, env=env) == 0 and "no record: 1 cell(s) of the page are not as this run wrote them" in capsys.readouterr().out
    off = book(Calendar_Events=Sheet([list(r) for r in left["rows"]]))
    assert pp.main(["--producer", "calendar_sync"], book=off, now=NOW, env={}) == 0 and RUN_TAB not in off.tabs      # TFB_PLAN_PUBLICATION off: nothing written
    assert dp.PAGE in took["pages"] and pp.PAGES["calendar_sync"] == ("Calendar_Events", "A1:J") and pp.CALENDAR_MAX_H == 36.0


# ----------------------------------------------------------------------------- U5: after ChatGPT's review of a66133c9 (P1-4 to P1-7)
def prior_page(*rows, at=OLD):
    """The calendar as a whole run left it at `at`: each row (name, date) with its own note."""
    return [list(sync.HEADERS)] + [[n, d, "", "", "", at if d else "", (ANSWERED if d else NO_DATE).replace(EVE, at)] for n, d in rows]


@pytest.mark.parametrize("name,page,word", [
    ("the page ends before its table of qualified names", lambda: [["TOP 10 INVESTMENTS - DECISION"], [], ["Rank", "Symbol", "Name"], ["1", "QQA.US", "x"], ["2", "QQB.US", "y"]],
     "0 title(s), no count declared, 0 ranked, 0 read, no header with every column"),
    ("the table declares two names and lists one", lambda: plan_page(("QQB.US",), declared=2), "1 title(s), 2 declared, 1 ranked, 1 read"),
    ("the table lists a name twice", lambda: plan_page(("QQA.US", "QQA.US")), "1 title(s), 2 declared, 2 ranked, 2 read"),
    ("the table's header lost a column", lambda: [r[:-1] if r and r[0] == "Rank" else r for r in plan_page(("QQA.US", "QQB.US"))], "no header with every column"),
    ("the title carries no count", lambda: [[c.replace(" (2)", "") if isinstance(c, str) else c for c in r] for r in plan_page(("QQA.US", "QQB.US"))], "no count declared")])
def test_u5_the_plans_page_is_harvested_whole_or_not_at_all(name, page, word, monkeypatch, capsys):
    """P1-4 of a66133c9: page_fault() took any cell that read "Symbol" for a table. A page cut off before its qualified names, or one that
    lists fewer names than it declares, gave a calendar that did not know a name the plan would judge - and a record that called it whole,
    on which that name then waited as "not asked". The plan's page is whole as the plan itself reads it, or the run writes nothing."""
    yesterday = prior_page(("QQA.US", "2026-12-24"), ("QQB.US", ""))
    code, grid, writes = synced(monkeypatch, served({"QQA.US": "2026-12-24"}), calendar=[list(r) for r in yesterday], main_page=page())
    err = capsys.readouterr().err
    assert code == 2 and writes == 0 and grid == yesterday, name              # the last whole run stands, with its own times
    assert "ERROR: page Top_10_Investments is not whole (its table of qualified names is not whole (" in err and word in err, (name, err)
    assert sync.page_fault(page(), "My_Portfolio") == ""                      # the same cells on a page that has no such table to hold: as before


def test_u5_a_page_that_is_whole_a_moment_later_is_read_again(monkeypatch, capsys):
    """The plan's page is rewritten by its own workflow. A read that meets it half written is no reason to leave the calendar a day old:
    the page is read again before the run stops."""
    half, whole_ = plan_page(("QQB.US",), declared=2), plan_page(("QQA.US", "QQB.US"))
    provider(monkeypatch, served({"QQA.US": "2026-12-24"}))
    wb = CalBook()
    reads = []

    def get(_range, tab=wb.tabs["Top_10_Investments"]):
        reads.append(1)
        return [list(r) for r in (half if len(reads) == 1 else whole_)]
    wb.tabs["Top_10_Investments"].get = get
    monkeypatch.setattr(sync, "_open_book", lambda: wb)
    monkeypatch.setattr(sync, "_today_riyadh", lambda: TODAY - dt.timedelta(days=1))
    monkeypatch.setattr(sync, "_PAGE_WAIT_S", 0)
    monkeypatch.setenv("TFB_PLAN_PUBLICATION", "on")
    assert sync.main(["--write"]) == 0 and len(reads) == 2 and [r[0] for r in wb.tabs["Calendar_Events"].values[1:] if any(r)] == ["QQA.US", "QQB.US", "QQH.US"]
    said_ = capsys.readouterr()
    assert "page Top_10_Investments is not whole (its table of qualified names is not whole (1 title(s), 2 declared, 1 ranked, 1 read)) - try 2 of 3" in said_.out + said_.err


def test_u5_a_table_that_declares_no_name_is_whole_and_every_qualified_name_is_asked(monkeypatch):
    assert sync.page_fault(plan_page(()), sync.PLAN_PAGE) == "" and sync.qualified_symbols(plan_page(())) == []      # a genuinely empty section
    code, grid, writes = synced(monkeypatch, served({}), main=())
    assert code == 0 and [r[0] for r in grid[1:]] == ["QQH.US"]              # the portfolio's name alone
    two_tables = [["Rank", "Name", "Symbol"], ["1", "x", "QQZ.US"], []] + plan_page(("QQA.US", "QQB.US"))      # the first table has its Symbol in another column than the qualified one
    assert sync.harvest_symbols(two_tables) == ["QQZ.US"] and sync.qualified_symbols(two_tables) == ["QQA.US", "QQB.US"]
    code, grid, _w = synced(monkeypatch, served({"QQA.US": "2026-12-24"}), main_page=two_tables)
    assert code == 0 and [r[0] for r in grid[1:]] == ["QQZ.US", "QQA.US", "QQB.US", "QQH.US"] and pp.earnings_answer(grid[3][6])["outcome"] == "answered"


def test_u5_a_date_that_was_changed_on_the_page_clears_nothing_and_is_not_carried_as_evidence(monkeypatch, capsys):
    """P1-5 of a66133c9. The calendar said QQA reports on 12 Nov, and the cut of 10 Nov was blocked. The date on the page was changed to
    24 Dec, the record of the run untouched: "complete" was False - and QQA cleared, because only a name WITHOUT a row was held to it. Then
    a sync that got a 503 carried the changed date on and left a record that matched its own page."""
    near = [CAL_HEAD, ["QQA.US", "2026-11-12", 2, "", "", EVE, ANSWERED], ["QQB.US", "2026-12-28", 48, "", "", EVE, ANSWERED]]
    b = earn_cut(near, monkeypatch)
    assert record(b)["cut"]["considered"]["primary"]["QQA.US"]["earn"] == "BLOCK" and kinds(b) == {"QQA.US": "PIPELINE", "QQB.US": "PICK"}
    for name, row in (("its date changed to 24 Dec", ["QQA.US", "2026-12-24", 44, "", "", EVE, ANSWERED]), ("its date and its count erased", ["QQA.US", "", "", "", "", EVE, ANSWERED])):
        changed = [CAL_HEAD, row, near[2]]
        b = tabs(cal=changed, run_of=pp.producer_record("calendar_sync", {"TFB_CALENDAR_ENABLED": "1"}, ROOT, NOW - dt.timedelta(hours=18, minutes=43), near,
                                                         {"harvest": {"at": EVE, "pages": {"Top_10_Investments": 2}, "symbols": 2, "keys": "ab" * 32, "reports": True}}))
        monkeypatch.setenv("TFB_PLAN_PICKS", "2")
        monkeypatch.setenv("GITHUB_SHA", "c0ffee")
        assert run(b, monkeypatch=monkeypatch) == 0, name
        said, seen = record(b)["cut"]["evidence"]["calendar"], record(b)["cut"]["considered"]["primary"]
        assert said["complete"] is False and said["complete_why"] == "the calendar is not the page that its run's record speaks of", name
        assert all((seen[x]["earn"], seen[x]["earn_failed"]) == ("UNKNOWN", True) for x in seen) and set(kinds(b).values()) == {"PIPELINE"} and held(b)["primary"], name
    # the second path: the sync after the change. Its provider answers 503; the prior page is not the one its last run wrote. After the review
    # of da2b4d5e (P1-3, P1-4) what that run knew is not lost with the cell: it stands in the run's record, and comes back from there
    was = prior_page(("QQA.US", "2026-11-12"), ("QQB.US", "2026-12-28"))
    stale = prior_page(("QQA.US", "2026-12-24"), ("QQB.US", "2026-12-28"))
    code, grid, writes = synced(monkeypatch, earnings({"x": 1}, status=503), calendar=[list(r) for r in stale], run_of=ran(was))
    said_ = capsys.readouterr()
    assert code == 0 and "prior calendar: it is not the page that its last run's record speaks of - 2 earnings date(s) are restored from that record's own copy" in said_.out + said_.err
    notes = {r[0]: pp.earnings_answer(r[6]) for r in grid[1:]}
    assert grid[1][:2] == ["QQA.US", "2026-11-12"] and (notes["QQA.US"]["outcome"], notes["QQA.US"]["kept"], notes["QQA.US"]["kept_from"]) == ("failed", True, OLD)
    code, grid2, _w = synced(monkeypatch, earnings({"x": 1}, status=503), calendar=[list(r) for r in prior_page(("QQA.US", "2026-12-24"))])      # a prior page that IS its run's own
    assert pp.earnings_answer(grid2[1][6])["kept_from"] == OLD                # keeps the time of the answer that first gave the date
    code, grid3, _w = synced(monkeypatch, earnings({"x": 1}, status=503), calendar=[list(r) for r in prior_page(("QQA.US", "2026-12-24"))], run_of=False)
    said_ = capsys.readouterr()                                               # no run has ever left a record: a beginning - the tab's dates are carried, and without a time
    assert code == 0 and pp.earnings_answer(grid3[1][6])["kept_from"] is None and "its last run left no record" in said_.out + said_.err
    assert pp.earnings_seen(pp.earnings_answer(grid3[1][6])) is None          # the plan clears nothing on it


class Changing(CalBook.Tab):
    """The calendar tab while another writer is at it: each reading is the next of `readings`, the last one from then on."""

    def __init__(self, readings):
        super().__init__(readings[0])
        self.readings, self.reads, self.col_count = [[list(r) for r in g] for g in readings], 0, 10

    def get(self, _range):
        self.reads += 1
        return [list(r) for r in self.readings[min(self.reads, len(self.readings)) - 1]]


EMPTY = {"type": "Earnings", "symbols": "QQA.US,QQB.US,QQH.US", "earnings": []}      # the provider's honest answer: nothing is scheduled for these names


def plan_reads(grid, monkeypatch):
    """The plan's cut of 10 Nov on the calendar that a sync left: what it makes of each name's report, and who is picked."""
    b = earn_cut([CAL_HEAD] + [list(r) for r in grid[1:]], monkeypatch)
    return {n: x["earn"] for n, x in record(b)["cut"]["considered"]["primary"].items()}, kinds(b)


def test_u6_the_reading_that_is_carried_from_is_the_reading_that_is_held_to_the_record(monkeypatch, capsys):
    """P1-3 of ChatGPT's review of da2b4d5e. "On 10 November, the first prior-table read gives QQA 24 December. The second read and producer
    digest give 12 November. Fresh request returns HTTP 503. CLEAR and economic BUY. The unchanged November control gives BLOCK.
    Authenticate the exact snapshot used by parse_prior() and refuse a conflicting reread." The tab is read ONCE; that reading is not
    the record's page; 12 Nov comes back from the record's own copy."""
    was = prior_page(("QQA.US", "2026-11-12"), ("QQB.US", "2026-12-28"))
    first = prior_page(("QQA.US", "2026-12-24"), ("QQB.US", "2026-12-28"))
    for name, readings in (("the first reading says 24 Dec, every later one 12 Nov", [first, was]), ("the control: 12 Nov at every reading", [was])):
        provider(monkeypatch, earnings({"x": 1}, status=503))
        wb = CalBook(calendar=was)
        wb.tabs["Calendar_Events"] = tab = Changing(readings)
        monkeypatch.setattr(sync, "_open_book", lambda wb=wb: wb)
        monkeypatch.setattr(sync, "_today_riyadh", lambda: TODAY - dt.timedelta(days=1))
        monkeypatch.setenv("TFB_PLAN_PUBLICATION", "on")
        assert sync.main(["--write"]) == 0 and tab.reads == 1, name          # one reading: the one that parse_prior() took its dates from
        row = next(r for r in tab.values if r and r[0] == "QQA.US")
        note = pp.earnings_answer(row[6])
        assert row[1] == "2026-11-12" and (note["outcome"], note["kept"], note["kept_from"]) == ("failed", True, OLD), name
        said = capsys.readouterr()
        assert ("restored from that record's own copy" in said.out + said.err) is (len(readings) == 2), name
        grid = [[re.sub(r"20\d\d-\d\d-\d\d \d\d:\d\d", lambda m: EVE if m.group(0) > "2026-11-11" else m.group(0), c) if isinstance(c, str) else c for c in r] for r in tab.values if any(r)]
        assert plan_reads(grid, monkeypatch)[0]["QQA.US"] == "BLOCK", name


LOST = {
    "the tab is as its run left it (the control)": lambda g: g,
    "its date is changed to 24 Dec": lambda g: [g[0], [c if n != 1 else "2026-12-24" for n, c in enumerate(g[1])], *g[2:]],      # ChatGPT's two
    "its date is erased": lambda g: [g[0], [c if n != 1 else "" for n, c in enumerate(g[1])], *g[2:]],
    "its row is removed": lambda g: [g[0], *g[2:]],
    "every row is removed": lambda g: [g[0]],
    "the tab is removed": lambda g: None,
}


@pytest.mark.parametrize("name", sorted(LOST))
def test_u6_an_empty_answer_does_not_stand_in_for_a_date_that_was_known(name, monkeypatch, capsys):
    """P1-4 of ChatGPT's review of da2b4d5e. "Producer digest covers 12 November. Change the tab to 24 December or erase the date. The fresh
    primary request returns an honest empty earnings list. Both give UNKNOWN and economic BUY. The unchanged control gives BLOCK. An empty
    answer cannot resolve the loss of authenticated prior evidence. Preserve that evidence or make the affected decision technical." It
    is preserved: the run's record keeps its page's dates, and the next run takes them from there when the tab is not that page."""
    was = prior_page(("QQA.US", "2026-11-12"), ("QQB.US", "2026-12-28"))
    now = LOST[name]([list(r) for r in was])
    provider(monkeypatch, earnings(EMPTY))
    wb = CalBook(calendar=was)
    if now is None:
        del wb.tabs["Calendar_Events"]
        wb.add_worksheet = lambda title, rows, cols: wb.tabs.setdefault(title, CalBook.Tab([]))
    else:
        wb.tabs["Calendar_Events"].values = now
    monkeypatch.setattr(sync, "_open_book", lambda: wb)
    monkeypatch.setattr(sync, "_today_riyadh", lambda: TODAY - dt.timedelta(days=1))
    monkeypatch.setenv("TFB_PLAN_PUBLICATION", "on")
    assert sync.main(["--write"]) == 0, name
    tab = wb.tabs["Calendar_Events"]
    grid = [[re.sub(r"20\d\d-\d\d-\d\d \d\d:\d\d", lambda m: EVE if m.group(0) > "2026-11-11" else m.group(0), c) if isinstance(c, str) else c for c in r] for r in tab.values if any(r)]
    row = next(r for r in grid if r[0] == "QQA.US")
    note = pp.earnings_answer(row[6])
    assert row[1] == "2026-11-12" and (note["outcome"], note["kept"], note["kept_from"]) == ("answered", True, OLD), name      # the date that was known, with the time it was seen
    reads, picked = plan_reads(grid, monkeypatch)
    assert reads["QQA.US"] == "BLOCK" and picked["QQA.US"] == "PIPELINE", name
    said = capsys.readouterr()
    assert ("restored from that record's own copy" in said.out + said.err) is (name != "the tab is as its run left it (the control)"), name


def test_u6_a_record_that_cannot_give_the_dates_back_publishes_nothing(monkeypatch, capsys):
    """"Preserve that evidence or make the affected decision technical." Where the tab is not its run's page and the record has no whole
    copy to restore from - a record of the version before, a copy that was damaged, a record that is torn or cannot be read - nothing
    is published: the tab stays as it is, not its run's own, and the plan goes on deciding nothing on it."""
    was = prior_page(("QQA.US", "2026-11-12"), ("QQB.US", "2026-12-28"))
    changed = prior_page(("QQA.US", ""), ("QQB.US", "2026-12-28"))
    torn = [list(r) for r in ran(was)]
    torn[1][0] = torn[1][0].replace("2026-11-12", "2026-12-24")              # the record's own words changed: its digest is not theirs
    for name, record_, fails, why in (
            ("a record without the copy", ran(was, copy_=False), None, "that record keeps no copy of its dates"),
            ("a copy that says it was too large to keep", ran(was, dates=None, sources=[]), None, "that record keeps no copy of its dates"),
            ("a copy with a date that is none", ran(was, dates={"QQA.US": ["2026-11-12x", OLD, 0]}), None, "that record keeps no copy of its dates"),
            ("a copy with a time that is none", ran(was, dates={"QQA.US": ["2026-11-12", "yesterday", 0]}), None, "that record keeps no copy of its dates"),
            ("a copy that names a source it does not hold", ran(was, dates={"QQA.US": ["2026-11-12", OLD, 3]}), None, "that record keeps no copy of its dates"),
            ("a copy that is a list", ran(was, dates=[["QQA.US", "2026-11-12"]]), None, "that record keeps no copy of its dates"),
            ("a record that is torn", torn, None, "the record of its last run is not whole"),
            ("a record that cannot be read", ran(was), RuntimeError("quota"), "the record of its last run could not be read")):
        provider(monkeypatch, earnings(EMPTY))
        wb = CalBook(calendar=[list(r) for r in changed], run_of=record_)
        wb.tabs[RUN_TAB].fail = fails
        monkeypatch.setattr(sync, "_open_book", lambda wb=wb: wb)
        monkeypatch.setattr(sync, "_PAGE_WAIT_S", 0)
        monkeypatch.setattr(sync, "_today_riyadh", lambda: TODAY - dt.timedelta(days=1))
        monkeypatch.setenv("TFB_PLAN_PUBLICATION", "on")
        assert sync.main(["--write"]) == 2 and wb.tabs["Calendar_Events"].writes == 0 and wb.tabs["Calendar_Events"].values == [list(r) for r in changed], name
        said = capsys.readouterr()
        assert why in said.out + said.err and "Nothing is published and the tab is preserved" in said.out + said.err, name
        assert sync.main([]) == 0, name                                       # a look that writes nothing still says so, and goes on
    once = CalBook(calendar=[list(r) for r in changed], run_of=ran(was))      # a record that cannot be read ONCE is read again: the run goes on, and restores
    real, calls = once.tabs[RUN_TAB].get, []
    once.tabs[RUN_TAB].get = lambda rng: (calls.append(rng), (_ for _ in ()).throw(RuntimeError("quota")) if len(calls) == 1 else real(rng))[1]
    monkeypatch.setattr(sync, "_open_book", lambda: once)
    assert sync.main(["--write"]) == 0 and len(calls) == 2 and once.tabs["Calendar_Events"].values[1][:2] == ["QQA.US", "2026-11-12"]
    capsys.readouterr()
    wb = CalBook(calendar=[list(r) for r in changed], run_of=ran(was, copy_=False))      # and the plan, on the tab as it stays: not its run's page
    b = tabs(forecast=False, cal=[CAL_HEAD] + [[c.replace(OLD, EVE) if isinstance(c, str) else c for c in r] for r in changed[1:]],
             run_of=pp.producer_record("calendar_sync", {"TFB_CALENDAR_ENABLED": "1"}, ROOT, NOW - dt.timedelta(hours=18, minutes=43), was, {"harvest": {"at": EVE, "pages": {"Top_10_Investments": 2}, "symbols": 2, "keys": "ab" * 32, "reports": True}}))
    monkeypatch.setenv("TFB_PLAN_PICKS", "2")
    monkeypatch.setenv("GITHUB_SHA", "c0ffee")
    assert run(b, monkeypatch=monkeypatch) == 0 and set(kinds(b).values()) == {"PIPELINE"} and record(b)["cut"]["disposition"]["primary"]


def test_u6_the_copy_of_the_dates_and_what_is_restored_from_it():
    """kept_dates() and restore_prior(): the record's copy holds each earnings day with the time it was seen and whose answer it is; the tab's own
    word, where the tab is not its run's page, is nobody's."""
    src = "eodhd via calendar_provider v1.5.0"
    rows = [["QQA.US", "2026-11-12", 2, "", "", OLD, src + " [events unknown:ex-div] [earnings: answered at %s]" % OLD],
            ["QQB.US", "2026-12-28", 48, "2026-11-20", 10, OLD, src + " [earnings: failed at %s - HTTP 503; date kept from 2026-11-01 09:00] +carried" % OLD],
            ["QQC.US", "", "", "2026-11-20", 10, OLD, src + " [events unknown:earnings] [earnings: answered at %s]" % OLD],      # no earnings day: not in the copy
            ["QQD.US", "2026-12-01", 21, "", "", OLD, "prior source unknown [earnings: failed at %s - HTTP 503; date kept] +carried" % OLD],      # a kept day with no time and no source
            ["QQE.US", "2020-01-01", "", "", "", OLD, src]]                   # a day that has passed
    copy_ = sync.kept_dates(rows)
    assert copy_ == {"dates": {"QQA.US": ["2026-11-12", OLD, 0, ""], "QQB.US": ["2026-12-28", "2026-11-01 09:00", 0, ""], "QQD.US": ["2026-12-01", "", 1, ""],
                               "QQE.US": ["2020-01-01", "", 0, ""]}, "sources": [src, ""]}                                    # the days as the rows hold them; what has passed is left out when they are restored
    assert sync.harvest_record([("Top_10_Investments", 2)], ["QQA.US"], OLD, True, rows)["harvest"]["dates"] == copy_["dates"]
    assert "dates" not in sync.harvest_record([], [], OLD, True)["harvest"]   # a caller that hands no rows keeps no copy
    many = [["Q%04d.US" % n, "2026-12-28", 48, "", "", OLD, src + " [earnings: answered at %s]" % OLD] for n in range(1500)]
    assert sync.kept_dates(many) == {"dates": None, "sources": []} and len(str(sync.kept_dates(many[:800]))) < 50000      # a copy that would not fit its cell is not kept
    rec = {"harvest": copy_}
    tab = {"QQA.US": {"e": "2026-12-24", "asof": OLD, "source": "x", "e_seen": OLD},      # changed on the tab: the record's 12 Nov stands - and the tab's later day stays known, after it
           "QQB.US": {"e": "2026-11-11", "asof": OLD, "source": "x", "e_seen": OLD},      # the tab names a NEARER day: it stands, as the word of nobody
           "QQZ.US": {"e": "2026-12-05", "x": "2026-11-20", "asof": OLD, "source": "x", "e_seen": OLD}}      # only the tab knows this name
    back, n = sync.restore_prior(tab, rec)
    assert n == 2 and back["QQA.US"] == {"e": "2026-11-12", "asof": OLD, "source": src, "e_seen": OLD, "e_ok": True, "e_then": "2026-12-24"} and "QQE.US" not in back
    assert back["QQB.US"] == dict(tab["QQB.US"], e_seen="", e_then="2026-12-28") and back["QQZ.US"] == tab["QQZ.US"]      # the nearer day of the tab, no time - and the record's day after it
    assert back["QQD.US"] == {"e": "2026-12-01", "e_seen": "", "e_ok": True, "source": "", "asof": ""}
    assert tab["QQA.US"]["e"] == "2026-12-24"                                 # the caller's own dict is not changed
    symbols, ctx, carried, _f, _r = sync.apply_sticky(["QQA.US", "QQB.US"], {}, back, None, False)
    assert (ctx["QQA.US"]["next_earnings_date"], ctx["QQA.US"]["_carried_e_seen"]) == ("2026-11-12", OLD)      # the record answers for it: its time is kept
    assert (ctx["QQB.US"]["next_earnings_date"], ctx["QQB.US"]["_carried_e_seen"]) == ("2026-11-11", "")       # nobody answers for the tab's day: no time
    assert (ctx["QQZ.US"]["next_earnings_date"], ctx["QQZ.US"]["_carried_e_seen"]) == ("2026-12-05", "") and ctx["QQD.US"]["_carried_e_seen"] == ""
    for bad in (None, {}, {"harvest": None}, {"harvest": {"dates": None, "sources": []}}, {"harvest": {"dates": {}, "sources": None}}, {"harvest": {"dates": {}, "sources": [7]}},
                {"harvest": {"dates": {"QQA.US": ["2026-11-12", OLD, 0]}, "sources": [src]}}, {"harvest": {"dates": {"QQA.US": ["2026-11-12", OLD, True, ""]}, "sources": [src]}},
                {"harvest": {"dates": {"QQA.US": ["2026-11-12", None, 0, ""]}, "sources": [src]}}, {"harvest": {"dates": {"QQA.US": "2026-11-12"}, "sources": [src]}},
                {"harvest": {"dates": {7: ["2026-11-12", OLD, 0, ""]}, "sources": [src]}}, {"harvest": {"dates": {"QQA.US": [20261112, OLD, 0, ""]}, "sources": [src]}},
                {"harvest": {"dates": {"QQA.US": ["2026-11-12", OLD, 0, "soon"]}, "sources": [src]}}, {"harvest": {"dates": {"QQA.US": ["2026-11-12", OLD, 0, None]}, "sources": [src]}}):
        assert sync.restore_prior(tab, bad) is None, bad
    assert sync.restore_prior({}, {"harvest": {"dates": {}, "sources": []}}) == ({}, 0)      # a run that knew no date: nothing to restore, and that is whole
    assert sync.restore_prior({}, {"harvest": {"dates": {"QQA.US": ["2020-01-01", OLD, 0, ""]}, "sources": [src]}}) == ({}, 0)      # a day that has passed is not carried
    # P1-1 of 91494745: the report after the copy's day is the copy's too - when the day has passed it takes its place. P1-3 of
    # ab5c4d2e: WITHOUT the time - that was the time of the day that has passed, and who named the report after it is not known
    assert sync.restore_prior({}, {"harvest": {"dates": {"QQA.US": ["2020-01-01", OLD, 0, "2026-11-12,2026-12-24"]}, "sources": [src]}}) == (
        {"QQA.US": {"e": "2026-11-12", "e_seen": "", "e_ok": True, "source": src, "asof": OLD, "e_then": "2026-12-24"}}, 1)
    assert sync.restore_prior({}, {"harvest": {"dates": {"QQA.US": ["2026-11-12", OLD, 0, "2026-12-24"]}, "sources": [src]}})[0]["QQA.US"]["e_then"] == "2026-12-24"


def test_u5_a_failed_answer_does_not_displace_a_nearer_report(monkeypatch):
    """P1-6 of a66133c9, the first case: QQA reports on 12 Nov. An answer that carries an error - and a date of 24 Dec - replaced it; the
    next run's honest empty answer then left QQA free. Without the damaged answer in between QQA stayed blocked."""
    known = prior_page(("QQA.US", "2026-11-12"), ("QQB.US", ""))
    damaged = {"type": "Earnings", "symbols": "QQA.US,QQB.US,QQH.US", "error": "synthetic", "earnings": [{"code": "QQA.US", "report_date": "2026-12-24"}]}
    code, grid, _w = synced(monkeypatch, earnings(damaged), calendar=[list(r) for r in known])
    note = pp.earnings_answer(grid[1][6])
    assert code == 0 and grid[1][:2] == ["QQA.US", "2026-11-12"] and (note["outcome"], note["kept"], note["kept_from"]) == ("failed", True, OLD)
    again = [[c.replace(EVE, OLD) if isinstance(c, str) else c for c in r] for r in grid]      # the next run: an honest empty answer
    code, grid, _w = synced(monkeypatch, served({}), calendar=again, run_of=pp.producer_record(
        "calendar_sync", {"TFB_CALENDAR_ENABLED": "1"}, ROOT, NOW - dt.timedelta(hours=42), again, {"harvest": {"at": OLD, "pages": {"Top_10_Investments": 2}, "symbols": 2, "keys": "ab" * 32, "reports": True}}))
    assert grid[1][:2] == ["QQA.US", "2026-11-12"] and pp.earnings_answer(grid[1][6])["outcome"] == "answered"
    b = earn_cut([CAL_HEAD] + [list(r) for r in grid[1:]], monkeypatch)
    assert record(b)["cut"]["considered"]["primary"]["QQA.US"]["earn"] == "BLOCK" and kinds(b)["QQA.US"] == "PIPELINE"
    code, later, _w = synced(monkeypatch, served({"QQA.US": "2026-12-24"}), calendar=[list(r) for r in known])      # the provider's own good answer does move a date
    assert later[1][:2] == ["QQA.US", "2026-12-24"] and pp.earnings_answer(later[1][6]) == {"outcome": "answered", "at": EVE, "why": "", "kept": False, "kept_from": None}
    code, nearer, _w = synced(monkeypatch, earnings(dict(damaged, earnings=[{"code": "QQA.US", "report_date": "2026-11-11"}])), calendar=[list(r) for r in known])
    assert nearer[1][:2] == ["QQA.US", "2026-11-11"] and pp.earnings_answer(nearer[1][6])["kept"] is False      # and a NEARER date of a failed answer is taken: it blocks


def test_u5_two_readings_of_the_fallback_that_disagree_and_whose_answer_a_date_is(monkeypatch):
    """P1-6 of a66133c9, the second case: the primary request answers 503. The fallback's reading of the earnings dates says 24 Dec, its
    calendar says 12 Nov. 24 Dec was taken, as an answer of the primary's: CLEAR, and bought."""
    provider(monkeypatch, earnings({"x": 1}, status=503))
    monkeypatch.setattr(cp, "_yahoo_fallback_enabled", lambda: True)
    monkeypatch.setattr(cp, "_yf", object())
    readings = {"dates": dt.date(2026, 12, 24), "calendar": dt.date(2026, 11, 12)}
    monkeypatch.setattr(cp, "_yf_earnings_dates_future", lambda ysym, today=None: readings["dates"])
    monkeypatch.setattr(cp, "_yf_calendar_dates", lambda ysym, today=None: (readings["calendar"], None))
    ctx, said = cp.fetch_event_context_report_sync(["QQA.US"])
    assert ctx["QQA.US"]["next_earnings_date"] == "2026-11-12"               # the earlier of the two stands
    assert said["earnings"]["QQA.US"] == {"outcome": "answered", "supplier": "yahoo", "primary": {"outcome": "failed", "why": "HTTP 503"},
                                           "why": "by the Yahoo fallback, the primary request failed: HTTP 503", "then": ["2026-12-24"]}      # P1-1 of 91494745: the later day is kept beside it
    for dates_, calendar_, want in ((dt.date(2026, 11, 12), dt.date(2026, 12, 24), "2026-11-12"), (None, dt.date(2026, 12, 24), "2026-12-24"), (dt.date(2026, 12, 24), None, "2026-12-24"),
                                    (dt.date(2026, 12, 24), dt.date(2026, 11, 1), "2026-12-24")):      # a day that has passed is no report ahead
        readings.update(dates=dates_, calendar=calendar_)
        assert cp.fetch_event_context_report_sync(["QQA.US"])[0]["QQA.US"]["next_earnings_date"] == want
    readings.update(dates=dt.date(2026, 12, 24), calendar=dt.date(2026, 11, 12))
    monkeypatch.setattr(sync, "_open_book", lambda: CalBook(main=("QQA.US",), held_=()))
    note = sync._earnings_note(said["earnings"]["QQA.US"], False, EVE)
    assert note == " [earnings: answered at %s - by the Yahoo fallback, the primary request failed: HTTP 503]" % EVE
    assert pp.earnings_answer("eodhd via calendar_provider v1.5.0" + note) == {"outcome": "answered", "at": EVE, "why": "by the Yahoo fallback, the primary request failed: HTTP 503", "kept": False, "kept_from": None}
    wb = CalBook(main=("QQA.US", "QQB.US"), held_=(), calendar=prior_page(("QQA.US", "2026-11-12")))      # and on a page that knows 12 Nov, the fallback's later date does not take its place
    readings.update(dates=dt.date(2026, 12, 24), calendar=None)
    monkeypatch.setattr(sync, "_open_book", lambda: wb)
    monkeypatch.setattr(sync, "_today_riyadh", lambda: TODAY - dt.timedelta(days=1))
    monkeypatch.setenv("TFB_PLAN_PUBLICATION", "on")
    assert sync.main(["--write"]) == 0 and wb.tabs["Calendar_Events"].values[1][:2] == ["QQA.US", "2026-11-12"]
    assert "; date kept from " + OLD in wb.tabs["Calendar_Events"].values[1][6] and "by the Yahoo fallback" in wb.tabs["Calendar_Events"].values[1][6]


IDENTITY = {
    "an empty list under a list of other codes": ({"type": "Earnings", "symbols": ["QQZ.US"], "earnings": []}, "the answer is of another request"),
    "an empty list under a list of its own codes": ({"type": "Earnings", "symbols": ["QQA.US", "QQB.US"], "earnings": []}, "the answer is of another request"),
    "an empty list under a null": ({"type": "Earnings", "symbols": None, "earnings": []}, "the answer is of another request"),
    "an empty list under an empty text": ({"type": "Earnings", "symbols": " ", "earnings": []}, "the answer is of another request"),
    "an entry that is QQB by its code and QQA by its symbol": ({"type": "Earnings", "symbols": "QQA.US,QQB.US", "earnings": [{"code": "QQB.US", "symbol": "QQA.US", "report_date": "2026-11-12"}]},
                                                             "the answer holds an entry whose names are of two codes"),
    # P1-5 of ab5c4d2e: an entry that names its own code AND a stranger's names two securities - it is no report (malformed), not another request's answer
    "an entry whose ticker is of a code that was not asked": ({"type": "Earnings", "earnings": [{"code": "QQA.US", "ticker": "QQZ.US", "report_date": "2026-11-12"}]},
                                                              "the answer holds an entry whose names are of two codes"),
    "an entry whose names are of two strangers": ({"type": "Earnings", "earnings": [{"code": "QQY.US", "ticker": "QQZ.US", "report_date": "2026-11-12"}]},
                                                  "the answer holds an entry whose names are of two codes"),
    "an entry whose every name is one stranger": ({"type": "Earnings", "earnings": [{"code": "QQZ.US", "ticker": "QQZ.US", "symbol": "QQZ.US", "report_date": "2026-11-12"}]},
                                                  "the answer holds a code that was not asked"),
    "an entry of one stranger in two spellings of its class": ({"type": "Earnings", "earnings": [{"code": "QQZ-B.US", "ticker": "QQZ.B.US", "report_date": "2026-11-12"}]},
                                                               "the answer holds a code that was not asked"),
    "an entry whose code is a number": ({"type": "Earnings", "earnings": [{"code": 7, "report_date": "2026-11-12"}]}, "the answer holds an entry that names no code"),
}


@pytest.mark.parametrize("name", sorted(IDENTITY))
def test_u5_an_answer_is_its_requests_own_by_every_name_it_gives(name):
    """P1-7 of a66133c9: each of these was read as an answer - "nothing is scheduled", or a report given to one of two names."""
    payload, why = IDENTITY[name]
    got = cp._earnings_read(payload, ["QQA.US", "QQB.US"], TODAY)
    word = "malformed" if why in ("the answer holds an entry whose names are of two codes", "the answer holds an entry that names no code") else "failed"      # whose report it is, is not known - or the answer is not this request's
    assert {c: x[:2] for c, x in got.items()} == {"QQA.US": (word, why), "QQB.US": (word, why)}, name
    same = {"type": "Earnings", "symbols": " qqb.us , QQA.US ", "earnings": [{"code": "QQA.US", "symbol": "qqa.us", "ticker": "QQA.US", "report_date": "2026-11-12"}]}
    assert cp._earnings_read(same, ["QQA.US", "QQB.US"], TODAY) == {"QQA.US": ("answered", "", "2026-11-12"), "QQB.US": ("answered", "", "")}      # names that agree, an echo that is the request's


@pytest.mark.parametrize("date", ["2026-12-24x", "2026-12-24 00:00:00", "2026-12-24T00:00:00", "24-12-2026", "2026-1-5", "20261224", "2026-11-31", 20261224, ["2026-12-24x"], []])
def test_u5_a_report_date_is_one_whole_date(date):
    got = cp._earnings_read({"earnings": [{"code": "QQA.US", "report_date": date}]}, ["QQA.US", "QQB.US"], TODAY)
    assert got == {"QQA.US": ("malformed", "its report date is not a date", ""), "QQB.US": ("answered", "", "")}
    # (after the review of d8e850a2: a whole date that stands in a list is still no report date - and the day in it is kept, as in a marker)
    boxed = cp._earnings_read({"earnings": [{"code": "QQA.US", "report_date": ["2026-12-24"]}]}, ["QQA.US", "QQB.US"], TODAY)
    assert boxed == {"QQA.US": ("malformed", "its report date is not a date", "2026-12-24"), "QQB.US": ("answered", "", "")}
    assert cp._earnings_read({"earnings": [{"code": "QQA.US", "report_date": " 2026-12-24 "}]}, ["QQA.US"], TODAY) == {"QQA.US": ("answered", "", "2026-12-24")}


def test_u5_the_spellings_of_one_share_class_have_one_report(monkeypatch):
    """P1-7 of a66133c9: QQA-B and QQA.B were both on the pages, and the provider reported 12 Nov under one spelling alone. The other
    spelling read "nothing is scheduled" and was bought. Both ways round. QQAB is another security."""
    assert sync.class_key("QQA-B.US") == sync.class_key("qqa.b.us") == "QQA.B.US" != sync.class_key("QQAB.US") and sync.class_key("QQA.US") == "QQA.US" != sync.class_key("QQA.L")
    for said_under, other in (("QQA-B.US", "QQA.B.US"), ("QQA.B.US", "QQA-B.US")):
        names = (said_under, other, "QQAB.US")
        code, grid, _w = synced(monkeypatch, served({said_under: "2026-11-12"}), main=names, held_=())
        rows = {r[0]: r for r in grid[1:]}
        assert code == 0 and rows[said_under][1] == rows[other][1] == "2026-11-12" and rows["QQAB.US"][1] == "", said_under
        own, taken = pp.earnings_answer(rows[said_under][6]), pp.earnings_answer(rows[other][6])
        assert (own["outcome"], own["kept"]) == ("answered", False) and (taken["outcome"], taken["kept"], taken["kept_from"]) == ("answered", True, None), said_under
        assert "the other spelling of its share class (%s)" % said_under in rows[other][6]
    ctx = {"QQA-B.US": {"next_earnings_date": None}, "QQA.B.US": {"next_earnings_date": None}, "QQAB.US": {"next_earnings_date": "2026-11-12"}}
    carried = set()
    assert sync.reconcile_classes(list(ctx), ctx, carried) == 0 and not carried      # no date in the class: nothing to share; QQAB's is its own
    prior = prior_page(("QQA.B.US", "2026-11-12"))                             # and across what is carried: the page knew it under the other spelling
    code, grid, _w = synced(monkeypatch, served({}), main=("QQA-B.US", "QQA.B.US"), held_=(), calendar=[list(r) for r in prior])
    assert {r[0]: r[1] for r in grid[1:]} == {"QQA-B.US": "2026-11-12", "QQA.B.US": "2026-11-12"}
    b = tabs(forecast=False)                                                  # at the cut: a name whose date is another spelling's is blocked by it when it is near
    seen = dp.earnings_evidence({"date": dt.date(2026, 11, 12), "count": 2, "answer": pp.earnings_answer(grid[1][6]), "source": pp.earnings_source(grid[1][6])}, TODAY, 3, {"complete": True}, NOW)
    assert seen["state"] == "BLOCK" and b is not None


# ----------------------------------------------------------------------------- U7: after ChatGPT's review of da2b4d5e (P1-5, P1-6, P2)
D = dt.date
HISTORY_24_DEC = [dt.datetime(2026, 12, 24, 16, 0), dt.datetime(2026, 9, 24, 16, 0)]      # the fallback's earnings history: one day ahead, one past


@pytest.mark.parametrize("days", [[D(2026, 11, 7), D(2026, 11, 12)], [D(2026, 11, 12), D(2026, 11, 7)], (D(2026, 11, 7), D(2026, 11, 12)), [D(2026, 11, 12)],
                                  [dt.datetime(2026, 11, 7, 9), dt.datetime(2026, 11, 12, 9)], ["2026-11-07", "2026-11-12"], [None, D(2026, 11, 7), D(2026, 11, 12), ""]])
def test_u7_a_day_that_has_passed_is_left_out_before_the_earliest_is_chosen(days, monkeypatch, capsys):
    """P1-5 of ChatGPT's review of da2b4d5e, its first case. "Primary HTTP 503, Yahoo earnings history says 24 December, Yahoo calendar gives 7
    and 12 November in either order. CLEAR and economic BUY. Both must BLOCK. Filter past dates before choosing the earliest." On 10 Nov the
    7th has passed: the calendar's next report is the 12th, and it is earlier than the history's 24 Dec."""
    yf = Yahoo({"Earnings Date": days}, HISTORY_24_DEC)
    provider(monkeypatch, earnings({"x": 1}, status=503), yf)
    assert cp._yf_calendar_dates("QQA") == (D(2026, 11, 12), None)
    ctx, said = cp.fetch_event_context_report_sync(["QQA.US"])
    assert ctx["QQA.US"]["next_earnings_date"] == "2026-11-12"
    assert said["earnings"]["QQA.US"] == {"outcome": "answered", "supplier": "yahoo", "primary": {"outcome": "failed", "why": "HTTP 503"}, "why": "by the Yahoo fallback, the primary request failed: HTTP 503",
                                           "then": ["2026-12-24"]}           # the history's later day is kept beside it (P1-1 of 91494745)
    code, grid, _w = synced(monkeypatch, earnings({"x": 1}, status=503), yf=Yahoo({"Earnings Date": days}, HISTORY_24_DEC), main=("QQA.US", "QQB.US"), held_=())
    assert code == 0 and grid[1][:2] == ["QQA.US", "2026-11-12"] and pp.earnings_answer(grid[1][6])["then"] == "2026-12-24"
    assert plan_reads(grid, monkeypatch)[0]["QQA.US"] == "BLOCK"


def test_u7_only_days_that_have_passed_and_no_day_at_all(monkeypatch):
    provider(monkeypatch, earnings({"x": 1}, status=503), Yahoo({"Earnings Date": [D(2026, 11, 7), D(2026, 10, 1)]}))
    assert cp._yf_calendar_dates("QQA") == (D(2026, 10, 1), None)            # none is ahead: the earliest of all, as it was - and it is no report ahead
    assert cp.fetch_event_context_report_sync(["QQA.US"])[0]["QQA.US"]["next_earnings_date"] is None
    for calendar in (None, {}, [], "x", {"Earnings Date": None}, {"Earnings Date": []}, {"Ex-Dividend Date": D(2026, 11, 20)}):
        provider(monkeypatch, earnings({"x": 1}, status=503), Yahoo(calendar))
        assert cp._yf_calendar_dates("QQA")[0] is None, calendar


def test_u7_an_earlier_report_that_the_fallback_named_is_not_dropped(monkeypatch):
    """P1-5, its second case. "Separately, primary says 24 December and the Yahoo request already made for the missing dividend gives 12
    November. ... preserve adverse dates already obtained from either supplier." """
    primary = served({"QQA.US": "2026-12-24", "QQB.US": "2026-12-28"})
    yf = Yahoo({"Earnings Date": [D(2026, 11, 12)], "Ex-Dividend Date": D(2026, 11, 20)})      # asked because the ex-dividend date was missing
    provider(monkeypatch, primary, yf)
    ctx, said = cp.fetch_event_context_report_sync(["QQA.US"])
    assert ctx["QQA.US"] == {"next_earnings_date": "2026-11-12", "next_ex_div_date": "2026-11-20"}
    assert said["earnings"]["QQA.US"] == {"outcome": "answered", "supplier": "yahoo", "primary": {"outcome": "answered", "why": ""},
                                           "why": "by the Yahoo fallback, which names an earlier report than the primary request's (2026-12-24)", "then": ["2026-12-24"],
                                           "own": ["2026-12-24"]}                # P1-1 of 49f8b279: the primary's own days, apart from the fallback's
    code, grid, _w = synced(monkeypatch, primary, yf=Yahoo({"Earnings Date": [D(2026, 11, 12)], "Ex-Dividend Date": D(2026, 11, 20)}), main=("QQA.US", "QQB.US"), held_=())
    note = pp.earnings_answer(grid[1][6])
    assert code == 0 and grid[1][:2] == ["QQA.US", "2026-11-12"] and (note["outcome"], note["why"]) == ("answered", "by the Yahoo fallback, which names an earlier report than the primary request's (2026-12-24)")
    assert plan_reads(grid, monkeypatch)[0]["QQA.US"] == "BLOCK"
    later = Yahoo({"Earnings Date": [D(2027, 1, 15)], "Ex-Dividend Date": D(2026, 11, 20)})      # the fallback names a LATER report: the primary's own stands, as its own answer
    provider(monkeypatch, primary, later)
    ctx, said = cp.fetch_event_context_report_sync(["QQA.US"])
    assert ctx["QQA.US"]["next_earnings_date"] == "2026-12-24" and said["earnings"]["QQA.US"] == {"outcome": "answered", "why": "", "then": ["2027-01-15"], "own": ["2026-12-24"]}      # and the later one is the report after
    same = Yahoo({"Earnings Date": [D(2026, 12, 24)], "Ex-Dividend Date": D(2026, 11, 20)})
    provider(monkeypatch, primary, same)
    assert cp.fetch_event_context_report_sync(["QQA.US"])[1]["earnings"]["QQA.US"] == {"outcome": "answered", "why": "", "own": ["2026-12-24"]}
    base = {"QQA.US": {"next_earnings_date": "2026-12-24", "next_ex_div_date": None}}      # a caller that keeps no report of the requests: as it was - the primary's date is not touched
    provider(monkeypatch, primary, Yahoo({"Earnings Date": [D(2026, 11, 12)], "Ex-Dividend Date": D(2026, 11, 20)}))
    assert __import__("asyncio").run(cp._yahoo_calendar_fill(base, TODAY)) == (0, 1) and base["QQA.US"]["next_earnings_date"] == "2026-12-24"


NOT_A_DATE = "the Yahoo fallback's answer holds a value that is not a date, the primary request failed: HTTP 503"


@pytest.mark.parametrize("name,calendar,history,date", [
    ("the calendar gives 2026-12-24x", {"Earnings Date": "2026-12-24x"}, [], None),                                  # ChatGPT's
    ("the calendar gives a list with 2026-12-24x", {"Earnings Date": ["2026-12-24x"]}, [], None),
    ("the history gives 2026-12-24x", None, ["2026-12-24x"], None),                                                  # the other reader
    ("the history gives a day and a text that is none", None, [dt.datetime(2026, 12, 24, 16), "soon"], "2026-12-24"),
    ("a day ahead beside a value that is no date", {"Earnings Date": [D(2026, 12, 24), "2026-11-12x"]}, [], "2026-12-24"),
    ("a near day beside a value that is no date", {"Earnings Date": [D(2026, 11, 12), 20261224]}, [], "2026-11-12"),
    ("an ex-dividend date that is no date", {"Earnings Date": [D(2026, 12, 24)], "Ex-Dividend Date": "2026-11-20 x"}, [], "2026-12-24"),
    ("a number", {"Earnings Date": 20261224}, [], None), ("a true", {"Earnings Date": [True]}, [], None), ("a day without its dashes", {"Earnings Date": ["20261224"]}, [], None),
    ("a day that is none", {"Earnings Date": ["2026-11-31"]}, [], None), ("a day and letters after its time", {"Earnings Date": ["2026-12-24 16:00:00 EST"]}, [], None)])
def test_u7_a_value_that_is_no_date_gives_no_clearance(name, calendar, history, date, monkeypatch):
    """P1-6 of ChatGPT's review of da2b4d5e. "Primary HTTP 503, Yahoo calendar gives 2026-12-24x. CLEAR and economic BUY. The malformed date
    must give no clearance. Apply whole-value validation to both Yahoo readers." A reading that holds such a value is no answer: what
    could be read beside it stays on the row - a near report still blocks - and it clears nothing."""
    provider(monkeypatch, earnings({"x": 1}, status=503), Yahoo(calendar, history))
    ctx, said = cp.fetch_event_context_report_sync(["QQA.US"])
    assert ctx["QQA.US"]["next_earnings_date"] == date, name
    assert said["earnings"]["QQA.US"] == {"outcome": "malformed", "supplier": "yahoo", "primary": {"outcome": "failed", "why": "HTTP 503"}, "why": NOT_A_DATE}, name
    code, grid, _w = synced(monkeypatch, earnings({"x": 1}, status=503), yf=Yahoo(calendar, history), main=("QQA.US", "QQB.US"), held_=())
    note = pp.earnings_answer(grid[1][6])
    assert code == 0 and grid[1][1] == (date or "") and (note["outcome"], note["why"]) == ("malformed", NOT_A_DATE), name
    b = earn_cut([CAL_HEAD] + [list(r) for r in grid[1:]], monkeypatch)
    seen = record(b)["cut"]["considered"]["primary"]["QQA.US"]
    assert (seen["earn"], seen["earn_failed"]) == (("BLOCK", False) if date == "2026-11-12" else ("UNKNOWN", True)) and kinds(b)["QQA.US"] != "PICK", name


@pytest.mark.parametrize("value,day,whole", [
    (D(2026, 12, 24), D(2026, 12, 24), True), (dt.datetime(2026, 12, 24, 16, 0), D(2026, 12, 24), True), ("2026-12-24", D(2026, 12, 24), True), (" 2026-12-24 ", D(2026, 12, 24), True),
    ("2026-12-24 16:00:00", D(2026, 12, 24), True), ("2026-12-24T16:00:00-05:00", D(2026, 12, 24), True), ("2026-12-24 16:00:00-05:00", D(2026, 12, 24), True),
    (None, None, True), ("", None, True), ("  ", None, True),
    ("2026-12-24x", None, False), ("2026-12-24 x", None, False), ("2026-12-24 16:00:00 EST", None, False), ("20261224", None, False), ("2026-1-5", None, False), ("24-12-2026", None, False),
    ("2026-11-31", None, False), ("2026-13-01", None, False), ("x", None, False), (20261224, None, False), (1.5, None, False), (True, None, False), (["2026-12-24"], None, False), ({}, None, False)])
def test_u7_a_date_is_the_whole_value(value, day, whole):
    assert cp._whole_date(value) == (day, whole)


def test_u7_a_time_of_another_kind_says_its_own_day_and_a_time_that_is_none_is_not_there():
    class Stamp:                                                              # as pandas gives the days of an index
        def date(self):
            return D(2026, 12, 24)

    class NotATime(dt.datetime):                                              # as pandas' NaT: a time that is equal to nothing, itself included
        def __eq__(self, other):
            return False
        __hash__ = dt.datetime.__hash__
    assert cp._whole_date(Stamp()) == (D(2026, 12, 24), True) and cp._whole_date(NotATime(2026, 1, 1)) == (None, True)
    assert cp._whole_date(type("Odd", (), {"date": lambda self: "2026-12-24"})()) == (None, False)
    np64 = type("datetime64", (), {"__str__": lambda self: "2026-12-24T16:00:00.000000000"})      # as numpy writes a time
    assert cp._whole_date(np64()) == (D(2026, 12, 24), True) and cp._whole_date(type("datetime64", (), {"__str__": lambda self: "NaT"})()) == (None, False)


def test_u7_a_reading_with_a_value_that_is_no_date_clears_nothing_where_the_primary_had_answered(monkeypatch):
    """P1-5 and P1-6 together: the primary names 24 Dec; the fallback, asked for the missing dividend, gives an earnings value that is no
    date. What it stood for - an earlier report, perhaps - is not known: the name is not cleared on the primary's day."""
    primary = served({"QQA.US": "2026-12-24", "QQB.US": "2026-12-28"})
    odd = {"Earnings Date": ["2026-11-12x"], "Ex-Dividend Date": D(2026, 11, 20)}
    provider(monkeypatch, primary, Yahoo(odd))
    ctx, said = cp.fetch_event_context_report_sync(["QQA.US"])
    assert ctx["QQA.US"]["next_earnings_date"] == "2026-12-24" and said["earnings"]["QQA.US"] == {
        "outcome": "malformed", "supplier": "yahoo", "primary": {"outcome": "answered", "why": ""}, "why": "the Yahoo fallback's answer holds a value that is not a date, the primary request answered",
        "own": ["2026-12-24"]}
    code, grid, _w = synced(monkeypatch, primary, yf=Yahoo(odd), main=("QQA.US", "QQB.US"), held_=())
    b = earn_cut([CAL_HEAD] + [list(r) for r in grid[1:]], monkeypatch)
    seen = record(b)["cut"]["considered"]["primary"]["QQA.US"]
    assert code == 0 and (seen["earn"], seen["earn_failed"]) == ("UNKNOWN", True) and kinds(b)["QQA.US"] != "PICK"


NO_NAME, BAD_NAME, TWO_CODES = "the answer holds an entry that names no code", "the answer holds an entry with a name that is no name", "the answer holds an entry whose names are of two codes"
FIELDS = {
    # a name field beside a readable one is there and is no name: the report is the readable code's and is malformed - its day is still read
    # (P1-3 of 91494745: "retain its readable adverse date where the issuer is unambiguous") - and the answer has failed for the other codes
    "a code, and a ticker that is null": ([{"code": "QQA.US", "ticker": None, "report_date": "2026-11-12"}], BAD_NAME, ("failed", BAD_NAME, ""), "2026-11-12"),      # ChatGPT's
    "a code, and a ticker that is blank": ([{"code": "QQA.US", "ticker": "  ", "report_date": "2026-11-12"}], BAD_NAME, ("failed", BAD_NAME, ""), "2026-11-12"),
    "a code, and a symbol that is an empty text": ([{"code": "QQA.US", "symbol": "", "report_date": "2026-12-24"}], BAD_NAME, ("failed", BAD_NAME, ""), "2026-12-24"),
    "a code, and a ticker that is false": ([{"code": "QQA.US", "ticker": False, "report_date": "2026-12-24"}], BAD_NAME, ("failed", BAD_NAME, ""), "2026-12-24"),
    "two readable names of one code beside a null": ([{"code": "QQA.US", "symbol": "qqa.us", "ticker": None, "report_date": "2026-11-12"}], BAD_NAME, ("failed", BAD_NAME, ""), "2026-11-12"),
    # "a genuinely conflicting identity must remain unresolved": the day is given to nobody, and nobody's report is known to be whole
    "two readable names of two codes beside a null": ([{"code": "QQA.US", "symbol": "QQB.US", "ticker": None, "report_date": "2026-11-12"}], TWO_CODES, ("malformed", TWO_CODES, ""), ""),
    "no readable name at all": ([{"code": None, "ticker": "", "report_date": "2026-11-12"}], NO_NAME, ("malformed", NO_NAME, ""), ""),
    # the report's day is report_date, whatever stands in "date" (P2 of da2b4d5e; P1-2 of 91494745, ruling 8)
    "a false report_date beside a valid date": ([{"code": "QQA.US", "report_date": False, "date": "2026-12-24"}], "its report date is not a date", None, ""),
    "a null report_date beside a valid date": ([{"code": "QQA.US", "report_date": None, "date": "2026-12-24"}], "its report date is not a date", None, ""),
    "an empty report_date beside a valid date": ([{"code": "QQA.US", "report_date": "", "date": "2026-12-24"}], "its report date is not a date", None, ""),
    "a report_date that is a number beside a valid date": ([{"code": "QQA.US", "report_date": 0, "date": "2026-12-24"}], "its report date is not a date", None, ""),
    "no report_date, and a fiscal period that ends ahead": ([{"code": "QQA.US", "date": "2026-12-31"}], "it has no report date", None, ""),      # ChatGPT's three
    "no report_date, and a fiscal period that has ended": ([{"code": "QQA.US", "date": "2026-09-30"}], "it has no report date", None, ""),
    "no date field at all": ([{"code": "QQA.US"}], "it has no report date", None, ""),
}


@pytest.mark.parametrize("name", sorted(FIELDS))
def test_u7_a_field_that_is_there_is_read_and_not_skipped(name):
    """P2 of ChatGPT's review of da2b4d5e ("an entry with a valid code and an explicitly null ticker still clears. A false report_date beside a
    valid date also clears"), and P1-2 and P1-3 of its review of 91494745: "Require report_date on every earnings entry. Its absence fails
    that entry"; "Fail the malformed answer, but retain its readable adverse date where the issuer is unambiguous. A genuinely conflicting
    identity must remain unresolved." """
    entries, why, other, date = FIELDS[name]
    got = cp._earnings_read({"type": "Earnings", "earnings": entries}, ["QQA.US", "QQB.US"], TODAY)
    assert got["QQA.US"] == ("malformed", why, date) and got["QQB.US"] == (other or ("answered", "", "")), name
    assert cp._earnings_read({"earnings": [{"code": "QQA.US", "report_date": "2026-12-24", "date": "2026-09-30"}]}, ["QQA.US"], TODAY) == {"QQA.US": ("answered", "", "2026-12-24")}      # the two never agree: the period's end is not read


def test_u7_every_upcoming_day_of_an_answer_is_kept_and_the_earliest_is_its_date():
    """P1-1 of 91494745, in the reader: the days after a code's first are handed on (`more`), from an answer that is whole and from one that
    is not."""
    more = {}
    two = [{"code": "QQA.US", "report_date": "2026-11-12"}, {"code": "QQA.US", "report_date": "2026-11-10"}, {"code": "QQA.US", "report_date": "2026-11-12"},
           {"code": "QQA.US", "report_date": "2026-11-09"}, {"code": "QQB.US", "report_date": "2026-12-28"}]
    assert cp._earnings_read({"earnings": two}, ["QQA.US", "QQB.US"], TODAY, None, more) == {"QQA.US": ("answered", "", "2026-11-10"), "QQB.US": ("answered", "", "2026-12-28")}
    assert more == {"QQA.US": ["2026-11-10", "2026-11-12"], "QQB.US": ["2026-12-28"]}      # each day once, earliest first; the day that has passed is left out
    more = {}
    assert cp._earnings_read({"error": "x", "earnings": two}, ["QQA.US", "QQB.US"], TODAY, None, more)["QQA.US"] == ("failed", "the answer carries an error", "2026-11-10")
    assert more["QQA.US"] == ["2026-11-10", "2026-11-12"]
    assert cp._earnings_read({"earnings": []}, ["QQA.US"], TODAY, None, more := {}) == {"QQA.US": ("answered", "", "")} and more == {}


# ----------------------------------------------------------------------------- U8: after ChatGPT's review of 91494745 (P1-1 to P1-5, ruling 4)
NINTH = TODAY - dt.timedelta(days=1)                                           # 9 Nov: the day the calendar runs; the cut is on the 10th
TWO_REPORTS = {
    # ChatGPT's: "EODHD gives QQA 12 November. Yahoo, consulted because the dividend is missing, gives 9 November."
    "the primary says 12 Nov, the fallback (asked for the dividend) 9 Nov": (served({"QQA.US": "2026-11-12", "QQB.US": "2026-12-28"}), {"Earnings Date": [D(2026, 11, 9)], "Ex-Dividend Date": D(2026, 11, 20)}, []),
    # "I also reproduced it with both dates from either provider alone."
    "the primary names both days": (earnings({"earnings": [{"code": "QQA.US", "report_date": "2026-11-12"}, {"code": "QQA.US", "report_date": "2026-11-09"}, {"code": "QQB.US", "report_date": "2026-12-28"}]}), None, []),
    "the fallback's calendar names both days, the primary answers 503": (earnings({"x": 1}, status=503), {"Earnings Date": [D(2026, 11, 12), D(2026, 11, 9)]}, []),
    "the fallback's history names both days, the primary answers 503": (earnings({"x": 1}, status=503), None, [dt.datetime(2026, 11, 12, 16), dt.datetime(2026, 11, 9, 16)]),
    "the fallback's history says the 9th, its calendar the 12th": (earnings({"x": 1}, status=503), {"Earnings Date": [D(2026, 11, 12)]}, [dt.datetime(2026, 11, 9, 16)]),
}


@pytest.mark.parametrize("name", sorted(TWO_REPORTS))
def test_u8_an_earlier_report_does_not_hide_the_one_after_it(name, monkeypatch):
    """P1-1 of ChatGPT's review of 91494745, a regression against da2b4d5e. "9 November, 15:16 Riyadh. EODHD gives QQA 12 November. Yahoo,
    consulted because the dividend is missing, gives 9 November. 10 November cut. The calendar says the report has passed, although its
    own source note still names 12 November. da2b4d5e: BLOCK. 91494745: UNKNOWN, economic BUY. ... Preserve the dates relevant throughout
    the calendar's validity. Select the earliest remaining report at the cut." """
    respond, calendar, history = TWO_REPORTS[name]
    yf = Yahoo(calendar, history) if (calendar is not None or history) else None
    code, grid, _w = synced(monkeypatch, respond, yf=yf, today=NINTH, main=("QQA.US", "QQB.US"), held_=())
    row = next(r for r in grid if r[0] == "QQA.US")
    note = pp.earnings_answer(row[6])
    assert code == 0 and row[1] == "2026-11-09" and note["then"] == "2026-11-12", name      # the row's date is the earliest, and the report after it stands in its note
    b = earn_cut([CAL_HEAD] + [list(r) for r in grid[1:]], monkeypatch)       # the cut of the 10th: the 9th has passed, the 12th is the next report
    seen = record(b)["cut"]["considered"]["primary"]["QQA.US"]
    assert (seen["earn"], seen["earn_why"].split(" - ")[0]) == ("BLOCK", "its next report is on 2026-11-12") and kinds(b)["QQA.US"] == "PIPELINE", name
    assert {r["Symbol"]: r["Waiting For"] for r in ledger(b)}["QQA.US"] == "earnings in 2 day(s)", name      # every reader of the count sees the same day
    for cut_day, want in ((NINTH, ("BLOCK", "its next report is on 2026-11-09")), (D(2026, 11, 11), ("BLOCK", "its next report is on 2026-11-12")),
                          (D(2026, 11, 12), ("BLOCK", "its next report is on 2026-11-12"))):
        got = dp.earnings_evidence(dp.read_earnings([CAL_HEAD] + [list(r) for r in grid[1:]])["QQA.US"], cut_day, 7, pp.calendar_state([CAL_HEAD] + [list(r) for r in grid[1:]]), NOW)
        assert (got["state"], got["why"].split(" - ")[0]) == want, (name, cut_day)
    assert dp.read_calendar([CAL_HEAD] + [list(r) for r in grid[1:]], [], D(2026, 11, 13))["QQA.US"]["earn_days"] == -4.0      # both have passed: the row's own count, as it was


def test_u8_the_report_after_is_carried_restored_and_chosen_by_the_syncs_own_day(monkeypatch, capsys):
    """"Align the provider's UTC date and the sync's Riyadh date as well." Late in the evening the provider's day is the 9th and the sync's the
    10th: the 9th has passed HERE, and the report after it is the row's date. And what a run knew of the report after stays known: a later
    run that gets no answer carries it, and a changed tab gets it back from the run's record."""
    both = earnings({"earnings": [{"code": "QQA.US", "report_date": "2026-11-09"}, {"code": "QQA.US", "report_date": "2026-11-12"}, {"code": "QQA.US", "report_date": "2026-12-24"}]})
    code, grid, _w = synced(monkeypatch, both, today=NINTH, day=TODAY, main=("QQA.US",), held_=())      # the provider's day is the 9th, the sync's the 10th
    assert code == 0 and grid[1][:3] == ["QQA.US", "2026-11-12", 2] and pp.earnings_answer(grid[1][6])["then"] == "2026-12-24"
    code, same, _w = synced(monkeypatch, both, today=NINTH, main=("QQA.US",), held_=())      # both days the 9th: the row's date is the 9th and the 12th stands after it
    assert same[1][:3] == ["QQA.US", "2026-11-09", 0] and pp.earnings_answer(same[1][6])["then"] == "2026-11-12, 2026-12-24"      # the two after it: a calendar is read over two midnights
    said = cp.fetch_event_context_report_sync(["QQA.US"])[1]["earnings"]["QQA.US"]
    assert said == {"outcome": "answered", "why": "", "then": ["2026-11-12", "2026-12-24"], "own": ["2026-11-09", "2026-11-12", "2026-12-24"]}      # the provider hands every report after the first on
    # the next run, on the 10th, gets a 503: the tab is its run's own; the 9th has passed and the 12th - the report after - is carried. P1-3 of
    # ab5c4d2e: WITHOUT a time - the time in the row's note was the 9th's, and a report that stood after it does not inherit it
    was = [[c.replace(EVE, OLD) if isinstance(c, str) else c for c in r] for r in same]
    code, kept, _w = synced(monkeypatch, earnings({"x": 1}, status=503), calendar=[list(r) for r in was], day=TODAY, main=("QQA.US",), held_=())
    note = pp.earnings_answer(kept[1][6])
    assert code == 0 and kept[1][:2] == ["QQA.US", "2026-11-12"] and (note["outcome"], note["kept"], note["kept_from"], note["then"]) == ("failed", True, None, "2026-12-24")
    # the record's copy keeps the report after as well: a tab whose date was erased gets both back
    assert sync.kept_dates(was[1:])["dates"]["QQA.US"] == ["2026-11-09", OLD, 0, "2026-11-12,2026-12-24"]
    erased = [list(was[0]), [c if n != 1 else "" for n, c in enumerate(was[1])]]
    code, back, _w = synced(monkeypatch, earnings(EMPTY), calendar=erased, run_of=ran(was, ("QQA.US",)), main=("QQA.US",), held_=())      # the sync's day is the 9th here
    note = pp.earnings_answer(back[1][6])
    assert code == 0 and back[1][:2] == ["QQA.US", "2026-11-09"] and (note["kept"], note["kept_from"], note["then"]) == (True, OLD, "2026-11-12, 2026-12-24")
    capsys.readouterr()
    code, later, _w = synced(monkeypatch, earnings(EMPTY), calendar=erased, run_of=ran(was, ("QQA.US",)), day=TODAY, main=("QQA.US",), held_=())      # and on the 10th: the 12th, from the copy
    assert code == 0 and later[1][:2] == ["QQA.US", "2026-11-12"] and (pp.earnings_answer(later[1][6])["kept"], pp.earnings_answer(later[1][6])["kept_from"]) == (True, None)      # the copy's report after: no time either
    monkeypatch.setattr(sync, "_today_riyadh", lambda: NINTH)
    assert sync._days_ahead("2026-11-08", ["2026-11-12", "2026-11-09"], None, "x", "2026-11-12") == ["2026-11-09", "2026-11-12"]      # by the sync's day (the 9th here)
    assert sync._earnings_note({"outcome": "answered"}, True, EVE, OLD, "2026-11-12") == " [earnings: answered at %s; date kept from %s; then 2026-11-12]" % (EVE, OLD)
    assert sync._earnings_note({"outcome": "answered"}, False, EVE, "", "12 Nov") == " [earnings: answered at %s]" % EVE      # a report after that is no date is not written
    assert sync._prior_earnings_then("x [earnings: failed at %s - HTTP 503; date kept; then 2026-11-12] +carried" % EVE) == "2026-11-12" and sync._prior_earnings_then("x") == ""


def test_u8_a_later_day_that_this_run_read_stands_beside_a_kept_nearer_one(monkeypatch):
    """P1-1 again, through the carry: a report on the 9th was known (the tab is its run's own). On the 9th the primary answers 503 and
    the fallback names the 12th. The nearer 9th is kept - and the 12th is not thrown away: on the 10th the 9th has passed and the 12th
    blocks. It is the same for a later day read from an answer that failed."""
    known = prior_page(("QQA.US", "2026-11-09"), ("QQB.US", "2026-12-28"))
    damaged = earnings({"type": "Earnings", "symbols": "QQA.US,QQB.US", "error": "synthetic", "earnings": [{"code": "QQA.US", "report_date": "2026-11-12"}]})
    for name, respond, yf in (("the fallback names the 12th", earnings({"x": 1}, status=503), Yahoo({"Earnings Date": [D(2026, 11, 12)]})),
                              ("an answer that failed names the 12th", damaged, None)):
        code, grid, _w = synced(monkeypatch, respond, yf=yf, today=NINTH, calendar=[list(r) for r in known], main=("QQA.US", "QQB.US"), held_=())
        note = pp.earnings_answer(grid[1][6])
        assert code == 0 and grid[1][:2] == ["QQA.US", "2026-11-09"] and (note["kept"], note["kept_from"], note["then"]) == (True, OLD, "2026-11-12"), name
        reads, picked = plan_reads(grid, monkeypatch)
        assert reads["QQA.US"] == "BLOCK" and picked["QQA.US"] == "PIPELINE", name
    far = earnings({"type": "Earnings", "symbols": "QQA.US,QQB.US", "error": "synthetic", "earnings": [{"code": "QQA.US", "report_date": "2026-12-24"}]})
    code, grid, _w = synced(monkeypatch, far, today=NINTH, calendar=[list(r) for r in known], main=("QQA.US", "QQB.US"), held_=())      # and a FAR day of a failed answer clears nothing after the 9th
    seen = record(earn_cut([CAL_HEAD] + [list(r) for r in grid[1:]], monkeypatch))["cut"]["considered"]["primary"]["QQA.US"]
    assert pp.earnings_answer(grid[1][6])["then"] == "2026-12-24" and (seen["earn"], seen["earn_failed"]) == ("UNKNOWN", True)
    assert seen["earn_why"].endswith("its next report (2026-12-24) is beyond the window and clears nothing by itself")


FISCAL = {
    # ChatGPT's three rows: "With report_date absent, the 10 November cut gives ..."
    "fiscal date 30 September": ("2026-09-30", None, ("UNKNOWN", True)),
    "fiscal date 31 December": ("2026-12-31", None, ("UNKNOWN", True)),
    "fiscal date 31 December, a previously authenticated report on 12 November": ("2026-12-31", "2026-11-12", ("BLOCK", False)),
}


@pytest.mark.parametrize("name", sorted(FISCAL))
def test_u8_a_fiscal_period_end_is_no_report_date(name, monkeypatch):
    """P1-2 of ChatGPT's review of 91494745 (ruling 8). "EODHD explicitly defines report_date as the announcement date and date as the fiscal
    period end. ... Require report_date on every earnings entry. Its absence fails that entry. Preserve a known nearer report. Do not
    require the two dates to agree." It gave UNKNOWN and BUY, CLEAR and BUY, CLEAR and BUY."""
    fiscal, known, want = FISCAL[name]
    answer = earnings({"type": "Earnings", "symbols": "QQA.US,QQB.US,QQH.US", "earnings": [{"code": "QQA.US", "date": fiscal}]})
    kw = {"calendar": prior_page(("QQA.US", known), ("QQB.US", ""))} if known else {}
    code, grid, _w = synced(monkeypatch, answer, **kw)
    note = pp.earnings_answer(grid[1][6])
    assert code == 0 and grid[1][:2] == ["QQA.US", known or ""] and (note["outcome"], note["why"]) == ("malformed", "it has no report date"), name
    b = earn_cut([CAL_HEAD] + [list(r) for r in grid[1:]], monkeypatch)
    seen = record(b)["cut"]["considered"]["primary"]["QQA.US"]
    assert (seen["earn"], seen["earn_failed"]) == want and kinds(b)["QQA.US"] != "PICK", name
    assert pp.earnings_answer(grid[2][6])["outcome"] == "answered", name       # the entry's own code alone: QQB's answer stands


@pytest.mark.parametrize("ticker", [None, "", "  "])
def test_u8_a_damaged_redundant_name_fails_the_answer_and_keeps_its_date(ticker, monkeypatch):
    """P1-3 of ChatGPT's review of 91494745. "QQA.US has a valid code, report date 12 November, and a null or blank ticker. Yahoo gives 24
    December. Actual: CLEAR, economic BUY. Removing the redundant ticker field gives BLOCK. Fail the malformed answer, but retain its
    readable adverse date where the issuer is unambiguous." """
    def answer(entry):
        return earnings({"type": "Earnings", "symbols": "QQA.US,QQB.US", "earnings": [entry]})
    yahoo = lambda: Yahoo({"Earnings Date": [D(2026, 12, 24)], "Ex-Dividend Date": D(2026, 11, 20)})  # noqa: E731
    code, grid, _w = synced(monkeypatch, answer({"code": "QQA.US", "ticker": ticker, "report_date": "2026-11-12"}), yf=yahoo(), main=("QQA.US", "QQB.US"), held_=())
    note = pp.earnings_answer(grid[1][6])
    assert code == 0 and grid[1][:2] == ["QQA.US", "2026-11-12"] and (note["outcome"], note["why"]) == ("malformed", BAD_NAME)
    assert note["then"] == "2026-12-24"                                       # and the fallback's later day stands after it
    other = pp.earnings_answer(grid[2][6])                                     # the answer has failed for the other code - an outage for it, and the fallback answers in its place
    assert (other["outcome"], other["why"]) == ("answered", "by the Yahoo fallback, the primary request failed: " + BAD_NAME) and grid[2][1] == "2026-12-24"
    reads, picked = plan_reads(grid, monkeypatch)
    assert reads["QQA.US"] == "BLOCK" and picked["QQA.US"] == "PIPELINE"
    code, plain, _w = synced(monkeypatch, answer({"code": "QQA.US", "report_date": "2026-11-12"}), yf=yahoo(), main=("QQA.US", "QQB.US"), held_=())      # the control: without the field
    assert plain[1][:2] == ["QQA.US", "2026-11-12"] and pp.earnings_answer(plain[1][6])["outcome"] == "answered" and plan_reads(plain, monkeypatch)[0]["QQA.US"] == "BLOCK"
    code, two, _w = synced(monkeypatch, answer({"code": "QQA.US", "symbol": "QQB.US", "ticker": ticker, "report_date": "2026-11-12"}), main=("QQA.US", "QQB.US"), held_=())
    assert [r[1] for r in two[1:]] == ["", ""] and {pp.earnings_answer(r[6])["outcome"] for r in two[1:]} == {"malformed"}      # "a genuinely conflicting identity must remain unresolved"


MORNING = "2026-11-09 09:00"                                                   # when the prior report was seen: 25 hours before the cut - it still stands


def test_u8_an_unreadable_report_does_not_clear_through_a_carried_date(monkeypatch):
    """P1-4 of ChatGPT's review of 91494745. "Authenticated prior report 21 December, seen 9 November 15:16. Fresh primary says 24 December.
    Yahoo gives 2026-11-12x. Actual: the request says failed, yet the carried 21 December date gives CLEAR and economic BUY. Without the
    prior row it correctly gives technical. An unresolved malformed report must prevent clearance through a carried distant date. A
    readable near date still blocks. Preserve the existing treatment of ordinary transport outages." """
    known = prior_page(("QQA.US", "2026-12-21"), ("QQB.US", "2026-12-28"), at=MORNING)
    primary = served({"QQA.US": "2026-12-24", "QQB.US": "2026-12-28"})
    odd = lambda: Yahoo({"Earnings Date": ["2026-11-12x"], "Ex-Dividend Date": D(2026, 11, 20)})  # noqa: E731
    cases = (("the carried 21 Dec and a fallback value that is no date", dict(calendar=known, yf=odd()), primary, "2026-12-21", ("malformed", True, None), ("UNKNOWN", True)),      # kept, and its time is gone
             ("no prior row", dict(yf=odd()), primary, "2026-12-24", ("malformed", False, None), ("UNKNOWN", True)),
             ("a prior report that is near", dict(calendar=prior_page(("QQA.US", "2026-11-12"), ("QQB.US", "2026-12-28"), at=MORNING), yf=odd()), primary, "2026-11-12", ("malformed", True, None), ("BLOCK", False)),
             # the control: an outage is not an unreadable report - what was known yesterday stands for its time
             ("the carried 21 Dec and a 503", dict(calendar=known), earnings({"x": 1}, status=503), "2026-12-21", ("failed", True, MORNING), ("CLEAR", False)),
             ("the carried 21 Dec and a timeout", dict(calendar=known), earnings(error=httpx.ReadTimeout), "2026-12-21", ("failed", True, MORNING), ("CLEAR", False)),
             # and a report of the PRIMARY that was read and is none is the same as the fallback's
             ("the carried 21 Dec and a primary entry whose date is no date", dict(calendar=known),
              earnings({"earnings": [{"code": "QQA.US", "report_date": "2026-11-12x"}, {"code": "QQB.US", "report_date": "2026-12-28"}]}), "2026-12-21", ("malformed", True, None), ("UNKNOWN", True)))
    for name, kw, respond, date, note_, want in cases:
        code, grid, _w = synced(monkeypatch, respond, main=("QQA.US", "QQB.US"), held_=(), **kw)
        note = pp.earnings_answer(grid[1][6])
        assert code == 0 and grid[1][:2] == ["QQA.US", date] and (note["outcome"], note["kept"], note["kept_from"]) == note_, name
        b = earn_cut([CAL_HEAD] + [list(r) for r in grid[1:]], monkeypatch)
        seen = record(b)["cut"]["considered"]["primary"]["QQA.US"]
        assert (seen["earn"], seen["earn_failed"]) == want and (kinds(b)["QQA.US"] == "PICK") is (want[0] == "CLEAR"), name
        if want == ("UNKNOWN", True):
            assert "is no report" in seen["earn_why"] or "gave no answer" in seen["earn_why"], name
    # an outage AFTER the unreadable report does not bring the clearance back: the kept date lost its time with that reading - and (after
    # the review of ab5c4d2e) the name's report STAYS unread until the provider's own request answers for it: an outage is no such answer
    code, first, _w = synced(monkeypatch, primary, main=("QQA.US", "QQB.US"), held_=(), calendar=known, yf=odd())
    again = [list(r) for r in first]
    code, grid, _w = synced(monkeypatch, earnings({"x": 1}, status=503), main=("QQA.US", "QQB.US"), held_=(), calendar=again, run_of=ran(again))
    note = pp.earnings_answer(grid[1][6])
    assert code == 0 and grid[1][:2] == ["QQA.US", "2026-12-21"] and (note["outcome"], note["kept"], note["kept_from"]) == ("malformed", True, None)
    assert sync.UNREAD_WHY + " (this run: failed - HTTP 503)" in grid[1][6]
    seen = record(earn_cut([CAL_HEAD] + [list(r) for r in grid[1:]], monkeypatch))["cut"]["considered"]["primary"]["QQA.US"]
    assert (seen["earn"], seen["earn_failed"]) == ("UNKNOWN", True)
    assert sync.kept_dates(first[1:])["dates"]["QQA.US"][:2] == ["2026-12-21", ""]      # and the record's copy holds it without a time too
    assert sync.kept_dates(first[1:])["unread"] == ["QQA.US", "QQB.US"]                 # ... and that its report was not read (the fallback answers alike for both names)
    forged = {"cut": {"at": "2026-11-10T07:00:00Z", "considered": {"primary": {"QQA.US": {"earn": "CLEAR", "earn_answer": "malformed", "earn_seen": MORNING, "earn_needed": True}}},
                      "evidence": {"calendar": {}}}}                           # and a record that says CLEAR beside such a reading is refused at the receipt
    assert pp.names_fault(forged["cut"], "primary") == "a name was cleared although the calendar's last reading of its report was no report"


@pytest.mark.parametrize("answer", ["an honest empty answer", "HTTP 503"])
@pytest.mark.parametrize("order", ["November first", "November last"])
def test_u8_a_name_that_stands_twice_on_the_tab_has_its_earliest_date_whatever_the_order(order, answer, monkeypatch):
    """P1-5 of ChatGPT's review of 91494745. "The authenticated copy says 24 December. The damaged tab contains QQA twice, dated 12 November
    and 24 December. The current provider returns an empty answer or HTTP 503. November first: CLEAR, economic BUY. November last: BLOCK.
    Preserve the earliest readable future date across duplicate rows before restoration ... The result must be independent of row order." """
    was = prior_page(("QQA.US", "2026-12-24"), ("QQB.US", "2026-12-28"))
    nov = prior_page(("QQA.US", "2026-11-12"))[1]
    twice = [was[0], nov, was[1], was[2]] if order == "November first" else [was[0], was[1], nov, was[2]]
    respond = earnings(EMPTY) if answer == "an honest empty answer" else earnings({"x": 1}, status=503)
    code, grid, _w = synced(monkeypatch, respond, calendar=[list(r) for r in twice], run_of=ran(was))
    rows = [r for r in grid if r[0] == "QQA.US"]
    note = pp.earnings_answer(rows[0][6])
    assert code == 0 and len(rows) == 1 and rows[0][1] == "2026-11-12" and (note["kept"], note["kept_from"], note["then"]) == (True, None, "2026-12-24")
    reads, picked = plan_reads(grid, monkeypatch)                             # the nearer day, as the word of nobody: it blocks, and what the record knew stands after it
    assert reads["QQA.US"] == "BLOCK" and picked["QQA.US"] == "PIPELINE"
    a, b = sync.parse_prior([list(r) for r in twice]), sync.parse_prior([twice[0], *reversed(twice[1:])])
    assert a["QQA.US"]["e"] == b["QQA.US"]["e"] == "2026-11-12" and a["QQA.US"]["e_then"] == b["QQA.US"]["e_then"] == "2026-12-24" and a["QQA.US"]["e_seen"] == b["QQA.US"]["e_seen"] == ""
    assert a["QQA.US"]["twice"] is True and "twice" not in a["QQB.US"] and a["QQB.US"]["e_seen"] == OLD
    own = sync.apply_sticky(["QQA.US"], {}, a, None, True)[1]["QQA.US"]      # also on a tab that IS its run's page: two rows are the word of nobody
    assert (own["next_earnings_date"], own["_carried_e_seen"], own["_then"]) == ("2026-11-12", "", "2026-12-24")


def test_u8_the_whole_record_fits_its_cell_and_a_copy_that_is_not_kept_is_said(monkeypatch, tmp_path, capsys):
    """Ruling 4 on 91494745: "Log when recovery coverage is unavailable. Check the complete serialized record's size too." """
    src = "eodhd via calendar_provider v1.5.0"
    rows = lambda n: [["Q%04d.US" % i, "2026-12-28", 48, "", "", OLD, src + " [earnings: answered at %s]" % OLD] for i in range(n)]  # noqa: E731
    page = [list(sync.HEADERS)] + rows(3)
    env = {"TFB_PLAN_PUBLICATION": "on", "TFB_CALENDAR_ENABLED": "1"}
    small = pp.read_producer(pp.producer_record("calendar_sync", env, ROOT, NOW, page, sync.harvest_record([("Top_10_Investments", 3)], ["Q0000.US"], OLD, True, rows(3))), "calendar_sync")
    assert len(small["harvest"]["dates"]) == 3
    # a copy that fits by itself beside settings that fill the cell: the record is measured WHOLE, and the copy is what goes
    crowded = dict(env, **{"TFB_CALENDAR_%03d" % i: "x" * 90 for i in range(120)})
    extra = sync.harvest_record([("Top_10_Investments", 3)], ["Q0000.US"], OLD, True, rows(700))
    assert extra["harvest"]["dates"] is not None and len(__import__("json").dumps(extra)) < pp.RECORD_MAX
    cells_ = pp.producer_record("calendar_sync", crowded, ROOT, NOW, page, extra)
    said = pp.read_producer(cells_, "calendar_sync")
    assert len(cells_[1][0]) <= pp.RECORD_MAX and said["harvest"]["dates"] is None and said["harvest"]["sources"] == [] and said["harvest"]["pages"] == {"Top_10_Investments": 3}
    with pytest.raises(ValueError):                                           # and a record that is too long even without it is no record
        pp.producer_record("calendar_sync", dict(crowded, **{"TFB_CALENDAR_X%03d" % i: "x" * 400 for i in range(120)}), ROOT, NOW, page, extra)
    # the producer's step says so, and the run that wrote the page said so too
    proof = tmp_path / "producer_page.json"
    monkeypatch.setenv(pp.PROOF, str(proof))
    big = sync.harvest_record([("Top_10_Investments", 1)], ["Q0000.US"], OLD, True, rows(1500))
    assert big["harvest"]["dates"] is None
    pp.leave_proof("Calendar_Events", page, big)
    wb = book(Calendar_Events=Sheet([list(r) for r in page]))
    assert pp.main(["--producer", "calendar_sync"], book=wb, now=NOW, env=dict(env, **{pp.PROOF: str(proof)})) == 0
    out = capsys.readouterr().out
    assert "the run of calendar_sync is on record" in out and "this record keeps NO copy of the page's earnings days" in out and "::warning::Calendar record" in out
    assert pp.read_producer(wb.tabs[RUN_TAB].values, "calendar_sync")["harvest"]["dates"] is None


def test_u8_a_calendar_that_is_read_over_two_midnights_and_a_nearer_date_during_an_outage(monkeypatch):
    """Two more ways for a known report to go missing (found while ChatGPT was reviewing ab5c4d2e). A calendar is read for 36 hours: one
    written late on the 9th still stands on the morning of the 11th, when two of its dates have passed - the row names the TWO reports
    after its own. And during an outage the fallback names a day nearer than the report that was known: the nearer day is the row's date,
    and the known report stays as the report after it."""
    three = earnings({"earnings": [{"code": "QQA.US", "report_date": d} for d in ("2026-11-09", "2026-11-10", "2026-11-12", "2026-12-24")]})
    code, grid, _w = synced(monkeypatch, three, today=NINTH, main=("QQA.US",), held_=())
    assert code == 0 and grid[1][:2] == ["QQA.US", "2026-11-09"] and pp.earnings_answer(grid[1][6])["then"] == "2026-11-10, 2026-11-12, 2026-12-24"      # every one of them
    cal = [CAL_HEAD] + [list(r) for r in grid[1:]]
    row = dp.read_earnings(cal)["QQA.US"]
    for cut_day, date in ((NINTH, "2026-11-09"), (TODAY, "2026-11-10"), (D(2026, 11, 11), "2026-11-12"), (D(2026, 11, 12), "2026-11-12")):
        got = dp.earnings_evidence(row, cut_day, 7, pp.calendar_state(cal), NOW)
        assert (got["state"], got["why"]) == ("BLOCK", "its next report is on %s" % date), cut_day      # the earliest that remains, on each day the calendar is read
        assert dp.read_calendar(cal, [], cut_day)["QQA.US"]["earn_days"] == float((D(*map(int, date.split("-"))) - cut_day).days), cut_day
    assert dp.next_after("2026-11-10, 2026-11-12", D(2026, 11, 11)) == D(2026, 11, 12) and dp.next_after([D(2026, 11, 10)], D(2026, 11, 11)) is None
    assert dp.next_after(D(2026, 11, 12), TODAY) == D(2026, 11, 12) and dp.next_after(None, TODAY) is None and dp.next_after("x, 2026-11-12", None) is None
    # the outage: QQA's report on the 12th is known (the tab is its run's own); the primary answers 503 and the fallback says the 9th
    known = prior_page(("QQA.US", "2026-11-12"), ("QQB.US", "2026-12-28"))
    code, grid, _w = synced(monkeypatch, earnings({"x": 1}, status=503), yf=Yahoo({"Earnings Date": [D(2026, 11, 9)]}), today=NINTH, calendar=[list(r) for r in known], main=("QQA.US", "QQB.US"), held_=())
    note = pp.earnings_answer(grid[1][6])
    assert code == 0 and grid[1][:2] == ["QQA.US", "2026-11-09"] and (note["outcome"], note["kept"], note["then"]) == ("answered", False, "2026-11-12")
    reads, picked = plan_reads(grid, monkeypatch)                             # on the 10th the 9th has passed: the 12th that was known still blocks
    assert reads["QQA.US"] == "BLOCK" and picked["QQA.US"] == "PIPELINE"
    # the control: the provider's OWN good answer moves a date - what was known before it is dropped (ruling of a66133c9)
    code, grid, _w = synced(monkeypatch, served({"QQA.US": "2026-11-09", "QQB.US": "2026-12-28"}), today=NINTH, calendar=[list(r) for r in known], main=("QQA.US", "QQB.US"), held_=())
    assert grid[1][:2] == ["QQA.US", "2026-11-09"] and "then" not in pp.earnings_answer(grid[1][6])
    assert sync._then_of(["2026-11-12", ["2026-11-10,2026-12-24", None], "2026-11-09"], "2026-11-09") == "2026-11-10,2026-11-12,2026-12-24" and sync._then_of(["2026-11-12"], None) == ""
    assert sync._earnings_note({"outcome": "answered"}, False, EVE, "", "2026-11-10,2026-11-12,2026-12-24") == " [earnings: answered at %s; then 2026-11-10, 2026-11-12, 2026-12-24]" % EVE


# ----------------------------------------------------------------------------------------------------------------------------------- #
# After ChatGPT's review of ab5c4d2e (the sixth): how evidence survives across dates, suppliers and successive runs. Its six cases,
# each through the provider's real code, the sync and the plan's cut.
# ----------------------------------------------------------------------------------------------------------------------------------- #
EIGHTH = NINTH - dt.timedelta(days=1)
LATE = "2026-11-08 23:30"                                                     # a calendar of 8 Nov 23:30 Riyadh: 34.5 hours before the cut of 10 Nov 10:00


def cut_reads(grid, monkeypatch, names=None, at=None):
    """The plan's cut of 10 Nov 10:00 Riyadh on the calendar that a sync left - at `at` by its notes and its run's record (the evening
    before, when not given): (what the cut considered of each name, the kind of each row of its ledger)."""
    cal = [CAL_HEAD] + [[c.replace(EVE, at) if (at and isinstance(c, str)) else c for c in r] for r in grid[1:]]
    monkeypatch.setenv("TFB_PLAN_PICKS", "2")
    monkeypatch.setenv("GITHUB_SHA", "c0ffee")
    over = {"qual": [qrow(n, sym, "Technology", 20.0, "") for n, sym in enumerate(names, 1)]} if names else {}
    if at:
        when = dt.datetime.strptime(at, "%Y-%m-%d %H:%M").replace(tzinfo=dp.RIYADH) + dt.timedelta(minutes=1)
        over["run_of"] = made(cal, at=when.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                              harvest={"at": at, "pages": {"Top_10_Investments": 2, "My_Portfolio": 2}, "symbols": 2, "keys": "ab" * 32, "reports": True, "dividends": div_said(names or ["QQA.US", "QQB.US"])})
    b = tabs(forecast=False, cal=cal, **over)
    assert run(b, monkeypatch=monkeypatch) == 0
    return record(b)["cut"]["considered"]["primary"], kinds(b)


def entries(*days, code="QQA.US"):
    return earnings({"type": "Earnings", "earnings": [{"code": code, "report_date": d} for d in days]})


@pytest.mark.parametrize("name,respond,yf", [
    ("the primary alone", lambda: entries("2026-11-08", "2026-11-09", "2026-11-11"), None),
    ("Yahoo alone", lambda: earnings({"x": 1}, status=503), lambda: Yahoo({"Earnings Date": [D(2026, 11, 8), D(2026, 11, 9), D(2026, 11, 11)]})),
    ("the two suppliers together", lambda: entries("2026-11-08", "2026-11-11"), lambda: Yahoo({"Earnings Date": [D(2026, 11, 9)]})),
    ("the two suppliers, the other way round", lambda: entries("2026-11-09"), lambda: Yahoo({"Earnings Date": [D(2026, 11, 8), D(2026, 11, 11)]}))])
def test_u9_thirty_six_hours_can_cross_two_midnights(name, respond, yf, monkeypatch):
    """P1-1 of ab5c4d2e, a day earlier: "Calendar published 9 November at 23:30 Riyadh. Reports on 9, 10 and 12 November. Cut on 11 November
    at 10:00 Riyadh, 34.5 hours later. Actual: UNKNOWN, economic BUY. Expected: BLOCK, earnings tomorrow. Reproduced with the primary alone,
    Yahoo alone and the two suppliers together. The provider retained the third date, but the calendar discarded it. Keep every relevant
    date through the validity window." Here: published 8 Nov 23:30, reports on the 8th, 9th and 11th, the cut of 10 Nov 10:00."""
    code, grid, _w = synced(monkeypatch, respond(), yf=yf() if yf else None, today=EIGHTH, day=EIGHTH, main=("QQA.US",), held_=())
    note = pp.earnings_answer(grid[1][6])
    assert code == 0 and grid[1][:2] == ["QQA.US", "2026-11-08"] and note["then"] == "2026-11-09, 2026-11-11", name      # EVERY day that was read stands on the row
    seen, kind = cut_reads(grid, monkeypatch, at=LATE)
    assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_why"]) == ("BLOCK", "its next report is on 2026-11-11") and kind["QQA.US"] == "PIPELINE", name


def test_u9_no_bound_on_the_reports_after_and_none_is_lost_over_failed_runs(monkeypatch):
    """Ruling 2 of the sixth review ("One then: change. The 34.5-hour case disproves the bound"): there is no bound. Four reports on four
    days; the provider fails on each day after the first. On every day the next report that remains is the row's date - without a time,
    for the time of the first day's answer was the first report's."""
    code, grid, _w = synced(monkeypatch, entries("2026-11-08", "2026-11-09", "2026-11-10", "2026-11-11", "2026-12-24"), today=EIGHTH, day=EIGHTH, main=("QQA.US",), held_=())
    assert code == 0 and pp.earnings_answer(grid[1][6])["then"] == "2026-11-09, 2026-11-10, 2026-11-11, 2026-12-24"
    for day, date, then in ((NINTH, "2026-11-09", "2026-11-10, 2026-11-11, 2026-12-24"), (TODAY, "2026-11-10", "2026-11-11, 2026-12-24"),
                            (TODAY + dt.timedelta(days=1), "2026-11-11", "2026-12-24"), (TODAY + dt.timedelta(days=2), "2026-12-24", None)):
        code, grid, _w = synced(monkeypatch, earnings({"x": 1}, status=503), today=day, day=day, calendar=[list(r) for r in grid], main=("QQA.US",), held_=())
        note = pp.earnings_answer(grid[1][6])
        assert code == 0 and grid[1][:2] == ["QQA.US", date] and (note["outcome"], note["kept"], note["kept_from"], note.get("then")) == ("failed", True, None, then), day
    seen, kind = cut_reads(grid, monkeypatch)                                 # and 24 Dec, promoted three times over, clears nothing: it never had an answer's time of its own
    assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_failed"], seen["QQA.US"]["earn_eligible"]) == ("UNKNOWN", True, False) and kind["QQA.US"] != "PICK"


def test_u9_an_earlier_fallback_does_not_displace_a_known_later_report(monkeypatch):
    """P1-2 of ab5c4d2e: "9 November 09:00: authenticated primary report for 12 November. 15:16: primary HTTP 503, Yahoo gives 9 November.
    10 November cut: UNKNOWN, economic BUY. Without Yahoo the result correctly remains BLOCK. The same failure occurs when restoring the
    prior calendar from its record. Merge prior and fresh dates whenever the primary has not superseded the prior evidence, regardless of
    which date comes first. restore_prior() needs the same treatment when the authenticated date precedes a later adverse date visible on
    the damaged tab." """
    known = prior_page(("QQA.US", "2026-11-12"), ("QQB.US", "2026-12-28"))
    down, nine = earnings({"x": 1}, status=503), lambda: Yahoo({"Earnings Date": [D(2026, 11, 9)]})
    erased = [list(known[0]), [c if n != 1 else "" for n, c in enumerate(known[1])], list(known[2])]      # the tab lost QQA's date; its run's record has it
    for name, kw, blocked_by in (("Yahoo names the 9th", dict(calendar=[list(r) for r in known], yf=nine()), "2026-11-12"),
                                 ("the control, without Yahoo", dict(calendar=[list(r) for r in known]), "2026-11-12"),
                                 ("restored from the record, Yahoo names the 9th", dict(calendar=erased, run_of=ran(known), yf=nine()), "2026-11-12")):
        code, grid, _w = synced(monkeypatch, down, today=NINTH, main=("QQA.US", "QQB.US"), held_=(), **kw)
        row = {r[0]: r for r in grid[1:]}["QQA.US"]
        note = pp.earnings_answer(row[6])
        assert code == 0 and ([row[1]] + (note["then"].split(", ") if note.get("then") else []))[-1] == "2026-11-12", name      # the 12th is still known
        seen, kind = cut_reads(grid, monkeypatch)
        assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_why"].split(" - ")[0]) == ("BLOCK", "its next report is on %s" % blocked_by) and kind["QQA.US"] == "PIPELINE", name
    # the authenticated date comes FIRST and the damaged tab shows a later one: the record's 9th stands with its time, the tab's 12th after it
    first = prior_page(("QQA.US", "2026-11-09"), ("QQB.US", "2026-12-28"))
    changed = [list(first[0]), [c if n != 1 else "2026-11-12" for n, c in enumerate(first[1])], list(first[2])]
    code, grid, _w = synced(monkeypatch, down, today=NINTH, calendar=changed, run_of=ran(first), main=("QQA.US", "QQB.US"), held_=())
    note = pp.earnings_answer(grid[1][6])
    assert code == 0 and grid[1][:2] == ["QQA.US", "2026-11-09"] and (note["kept"], note["kept_from"], note["then"]) == (True, OLD, "2026-11-12")
    seen, kind = cut_reads(grid, monkeypatch)
    assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_why"]) == ("BLOCK", "its next report is on 2026-11-12") and kind["QQA.US"] == "PIPELINE"
    # ruling 4: a whole answer of the provider's own that NAMES a date replaces what was known - and an answer that is empty for the name does not
    code, grid, _w = synced(monkeypatch, served({"QQA.US": "2026-12-22", "QQB.US": "2026-12-28"}), today=NINTH, calendar=[list(r) for r in known], main=("QQA.US", "QQB.US"), held_=())
    assert grid[1][:2] == ["QQA.US", "2026-12-22"] and "then" not in pp.earnings_answer(grid[1][6])
    code, grid, _w = synced(monkeypatch, served({"QQB.US": "2026-12-28"}), today=NINTH, calendar=[list(r) for r in known], main=("QQA.US", "QQB.US"), held_=())
    note = pp.earnings_answer(grid[1][6])
    assert grid[1][:2] == ["QQA.US", "2026-11-12"] and (note["outcome"], note["kept"]) == ("answered", True)
    assert cut_reads(grid, monkeypatch)[0]["QQA.US"]["earn"] == "BLOCK"


def test_u9_a_report_that_stood_after_takes_no_other_dates_time(monkeypatch):
    """P1-3 of ab5c4d2e: "9 November 09:00: authenticated report on the 9th. 15:16: failed answer carrying 24 December. The row correctly
    keeps the 9th and records the 24th as then. 10 November: another HTTP 503. Before that last sync, the decision is technical.
    Afterwards, 24 December inherits the 9 November 09:00 observation time and gives CLEAR, economic BUY. Restoring an erased tab gives
    the same result. A secondary date needs its own evidence before it can clear. Otherwise its promotion must carry no observation
    time." """
    morning = "2026-11-09 09:00"
    known = prior_page(("QQA.US", "2026-11-09"), ("QQB.US", "2026-12-28"), at=morning)
    damaged = earnings({"type": "Earnings", "error": "synthetic", "earnings": [{"code": "QQA.US", "report_date": "2026-12-24"}]})      # an answer that failed, and carries a date
    code, grid, _w = synced(monkeypatch, damaged, today=NINTH, calendar=[list(r) for r in known], run_of=ran(known), main=("QQA.US", "QQB.US"), held_=())
    note = pp.earnings_answer(grid[1][6])
    assert code == 0 and grid[1][:2] == ["QQA.US", "2026-11-09"] and (note["outcome"], note["kept"], note["kept_from"], note["then"]) == ("failed", True, morning, "2026-12-24")
    seen, kind = cut_reads(grid, monkeypatch)                                 # before the next sync: technical
    assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_failed"]) == ("UNKNOWN", True) and kind["QQA.US"] != "PICK"
    down = earnings({"x": 1}, status=503)
    erased = [list(grid[0]), [c if n != 1 else "" for n, c in enumerate(grid[1])], list(grid[2])]
    for name, kw in (("another 503 on the 10th", dict(calendar=[list(r) for r in grid], run_of=ran(grid))),
                     ("the tab erased, restored from the record", dict(calendar=erased, run_of=ran(grid)))):
        code, after, _w = synced(monkeypatch, down, today=TODAY, day=TODAY, main=("QQA.US", "QQB.US"), held_=(), **kw)
        note = pp.earnings_answer(after[1][6])
        assert code == 0 and after[1][:2] == ["QQA.US", "2026-12-24"] and (note["outcome"], note["kept"], note["kept_from"]) == ("failed", True, None), name      # no time: it never had one
        seen, kind = cut_reads(after, monkeypatch)
        assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_failed"], seen["QQA.US"]["earn_eligible"]) == ("UNKNOWN", True, False) and kind["QQA.US"] != "PICK", name
    # the pieces: a row's time is its own date's, and stays with it while that date is ahead
    monkeypatch.setattr(sync, "_today_riyadh", lambda: NINTH)
    assert sync._stand("2026-11-09", morning, "2026-12-24") == ("2026-11-09", morning, "2026-12-24")
    monkeypatch.setattr(sync, "_today_riyadh", lambda: TODAY)
    assert sync._stand("2026-11-09", morning, "2026-12-24") == ("2026-12-24", "", "") and sync._stand(None, morning, "2026-12-24,2026-11-12") == ("2026-11-12", "", "2026-12-24")
    assert sync._stand("2026-11-09", morning) == (None, "", "") and sync._stand("2026-12-24", morning, "2026-11-12") == ("2026-11-12", "", "2026-12-24")
    prior = {"QQA.US": {"e": "2026-12-24", "e_then": "2026-11-12", "e_seen": morning, "asof": morning, "source": "x"}}      # a prior that some hand put together the other way round
    _s, ctx, _c, _f, _r = sync.apply_sticky(["QQA.US"], {}, prior, {"QQA.US": {"outcome": "failed", "why": "HTTP 503"}})
    assert (ctx["QQA.US"]["next_earnings_date"], ctx["QQA.US"]["_then"], ctx["QQA.US"]["_carried_e_seen"]) == ("2026-11-12", "2026-12-24", "")


@pytest.mark.parametrize("name,entry", [("a report date that is no date", {"code": "QQA.US", "report_date": "2026-11-12x"}), ("no report date", {"code": "QQA.US", "date": "2026-09-30"})])
def test_u9_the_fallback_does_not_answer_a_reading_that_was_no_report(name, entry, monkeypatch):
    """P1-4 of ab5c4d2e: "Primary QQA report date 2026-11-12x, or report_date absent. Yahoo gives 22 December. Actual: answered, CLEAR,
    economic BUY. Without Yahoo: technical. Preserve malformed through fallback processing. A readable near date still blocks." """
    bad = earnings({"type": "Earnings", "earnings": [entry]})
    for word, yf, state, failed in (("Yahoo names 22 Dec", Yahoo({"Earnings Date": [D(2026, 12, 22)]}), "UNKNOWN", True), ("the control, without Yahoo", None, "UNKNOWN", True),
                                    ("Yahoo names 12 Nov", Yahoo({"Earnings Date": [D(2026, 11, 12)]}), "BLOCK", False)):
        code, grid, _w = synced(monkeypatch, bad, yf=yf, today=NINTH, main=("QQA.US",), held_=())
        note = pp.earnings_answer(grid[1][6])
        assert code == 0 and note["outcome"] == "malformed" and grid[1][1] == ("" if yf is None else "2026-12-22" if state == "UNKNOWN" else "2026-11-12"), (name, word)
        seen, kind = cut_reads(grid, monkeypatch)
        assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_failed"], seen["QQA.US"]["earn_eligible"]) == (state, failed, False) and kind["QQA.US"] != "PICK", (name, word)
    said = cp.fetch_event_context_report_sync(["QQA.US"])[1]["earnings"]["QQA.US"]      # (the last provider: Yahoo names 12 Nov)
    assert (said["outcome"], said["supplier"], said["primary"]["outcome"]) == ("malformed", "yahoo", "malformed") and said["why"].endswith("and a date of the Yahoo fallback does not answer it")
    # a malformed reading with a readable day of its own (a damaged name beside a good one), and Yahoo names an EARLIER day: still malformed, and both days stand
    provider(monkeypatch, earnings({"type": "Earnings", "earnings": [{"code": "QQA.US", "ticker": None, "report_date": "2026-12-22"}]}), Yahoo({"Earnings Date": [D(2026, 12, 1)]}), NINTH)
    dates, how = cp.fetch_event_context_report_sync(["QQA.US"])
    assert dates["QQA.US"]["next_earnings_date"] == "2026-12-01" and (how["earnings"]["QQA.US"]["outcome"], how["earnings"]["QQA.US"]["then"]) == ("malformed", ["2026-12-22"])
    # the control: an OUTAGE of the primary is answered by the fallback, as before
    provider(monkeypatch, earnings({"x": 1}, status=503), Yahoo({"Earnings Date": [D(2026, 12, 22)]}), NINTH)
    assert cp.fetch_event_context_report_sync(["QQA.US"])[1]["earnings"]["QQA.US"]["outcome"] == "answered"


def test_u9_an_entry_that_names_two_securities_is_no_report(monkeypatch):
    """P1-5 of ab5c4d2e: "Request QQA.US alone. Entry gives code QQA.US, ticker QQX.US, report 12 November. Authenticated prior date 23
    December. Actual: failed, carried CLEAR, economic BUY. The entry identifies two different securities. It must be malformed. The
    foreign-code exception applies only to an unambiguously foreign entry." """
    known = prior_page(("QQA.US", "2026-12-23"), at=EVE)
    two = earnings({"type": "Earnings", "earnings": [{"code": "QQA.US", "ticker": "QQX.US", "report_date": "2026-11-12"}]})
    code, grid, _w = synced(monkeypatch, two, today=NINTH, calendar=[list(r) for r in known], run_of=ran(known, ("QQA.US",)), main=("QQA.US",), held_=())
    note = pp.earnings_answer(grid[1][6])
    assert code == 0 and grid[1][:2] == ["QQA.US", "2026-12-23"] and (note["outcome"], note["kept"], note["kept_from"]) == ("malformed", True, None)      # the date stays; its time does not
    assert "the answer holds an entry whose names are of two codes" in grid[1][6]
    seen, kind = cut_reads(grid, monkeypatch)
    assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_failed"], seen["QQA.US"]["earn_eligible"]) == ("UNKNOWN", True, False) and kind["QQA.US"] != "PICK"
    # the control: an entry that is unambiguously a stranger's makes the answer another request's (failed) - what was known stands for its time
    stranger = earnings({"type": "Earnings", "earnings": [{"code": "QQX.US", "ticker": "QQX.US", "report_date": "2026-11-12"}]})
    code, grid, _w = synced(monkeypatch, stranger, today=NINTH, calendar=[list(r) for r in known], run_of=ran(known, ("QQA.US",)), main=("QQA.US",), held_=())
    note = pp.earnings_answer(grid[1][6])
    assert (note["outcome"], note["kept"], note["kept_from"]) == ("failed", True, EVE) and cut_reads(grid, monkeypatch)[0]["QQA.US"]["earn"] == "CLEAR"
    got = cp._earnings_read({"earnings": [{"code": "QQA.US", "ticker": "QQA", "report_date": "2026-11-12"}]}, ["QQA.US"], TODAY)      # a second name that cannot be placed is no name of its issuer
    # (after the review of b3b9da28: the code is readable and the second name points to no OTHER requested security - it is a name that
    # is no name, as a null is: the report is QQA's, it is malformed, and its day is READ. It was given to nobody, and the day was lost.)
    assert got == {"QQA.US": ("malformed", "the answer holds an entry with a name that is no name", "2026-11-12")}
    got = cp._earnings_read({"earnings": [{"code": "QQA-B.US", "ticker": "QQA.B.US", "report_date": "2026-11-12"}]}, ["QQA-B.US"], TODAY)      # two spellings of ONE class are one security
    assert got == {"QQA-B.US": ("answered", "", "2026-11-12")}


def test_u9_the_spellings_of_one_share_class_share_every_report(monkeypatch):
    """P1-6 of ab5c4d2e: "On 9 November, QQA.B.US reports the 9th and QQA-B.US reports the 12th. At the 10 November cut the first spelling
    gives economic BUY and the second gives BLOCK. Both must BLOCK. Share the full set of relevant dates across equivalent spellings.
    Keep QQAB.US separate." """
    names = ("QQA.B.US", "QQA-B.US", "QQAB.US")
    for name, reports in (("as reviewed", {"QQA.B.US": "2026-11-09", "QQA-B.US": "2026-11-12"}), ("the other way round", {"QQA-B.US": "2026-11-09", "QQA.B.US": "2026-11-12"})):
        code, grid, _w = synced(monkeypatch, served(reports), today=NINTH, main=names, held_=())
        rows = {r[0]: r for r in grid[1:]}
        assert code == 0 and rows["QQA.B.US"][1] == rows["QQA-B.US"][1] == "2026-11-09" and rows["QQAB.US"][1] == "", name
        assert pp.earnings_answer(rows["QQA.B.US"][6])["then"] == pp.earnings_answer(rows["QQA-B.US"][6])["then"] == "2026-11-12" and "then" not in pp.earnings_answer(rows["QQAB.US"][6]), name
        seen, kind = cut_reads(grid, monkeypatch, names=names)
        assert seen["QQA.B.US"]["earn"] == seen["QQA-B.US"]["earn"] == "BLOCK" and seen["QQA.B.US"]["earn_why"] == seen["QQA-B.US"]["earn_why"] == "its next report is on 2026-11-12", name
        assert (seen["QQAB.US"]["earn"], seen["QQAB.US"]["earn_eligible"], seen["QQAB.US"]["earn_why"]) == ("UNKNOWN", True, "the calendar's provider was asked and names no report ahead"), name      # another security
        assert (seen["QQA.B.US"]["earn_eligible"], seen["QQA-B.US"]["earn_eligible"]) == (False, False) and "PICK" not in (kind["QQA.B.US"], kind["QQA-B.US"]), name
    ctx = {"QQA.B.US": {"next_earnings_date": "2026-11-09", "_then": "2026-12-01"}, "QQA-B.US": {"next_earnings_date": "2026-11-12", "_then": "2026-12-24"}, "QQAB.US": {"next_earnings_date": "2026-11-20"}}
    carried = set()
    assert sync.reconcile_classes(list(ctx), ctx, carried) == 1 and carried == {"QQA-B.US"}
    assert ctx["QQA.B.US"]["_then"] == ctx["QQA-B.US"]["_then"] == "2026-11-12,2026-12-01,2026-12-24" and ctx["QQAB.US"] == {"next_earnings_date": "2026-11-20"}


def test_u9_the_plan_reads_the_earliest_day_that_a_row_names_wherever_it_stands():
    """The plan does not rely on the order in which a row holds its days: the earliest of ALL that it names and that has not passed is the
    name's next report - a day of the note that comes before the row's own date blocks like any other."""
    src = "eodhd via calendar_provider v1.5.0 [earnings: answered at %s; then 2026-11-12, 2026-12-28]" % EVE
    cal = [CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", EVE, src]]
    row = dp.read_earnings(cal)["QQA.US"]
    got = dp.earnings_evidence(row, TODAY, 7, {"complete": True}, NOW)
    assert (got["state"], got["why"]) == ("BLOCK", "its next report is on 2026-11-12") and dp.read_calendar(cal, [], TODAY)["QQA.US"]["earn_days"] == 2.0
    got = dp.earnings_evidence(row, D(2026, 11, 13), 7, {"complete": True}, NOW + dt.timedelta(days=3))      # the 12th has passed: the row's own date, on its own answer
    assert got["state"] != "BLOCK" and dp.read_calendar(cal, [], D(2026, 11, 13))["QQA.US"]["earn_days"] == 41.0


def test_u9_a_report_that_was_not_read_stays_unread_until_the_providers_own_request_answers(monkeypatch):
    """P1-4 of ab5c4d2e, taken across runs (found with the model below, not reviewed yet): the primary's reading of QQA's report is no
    report on the 9th - technical. On the 10th the primary is down and the fallback names 22 December: that would have been "answered",
    CLEAR and an economic BUY, one day after the same two readings in ONE run were refused. A reading that was no report stays known -
    through an outage, through the fallback's date, through a run whose provider raised, on a tab that was changed, under the other
    spelling of the share class - until the provider's OWN request answers for the name."""
    bad = earnings({"type": "Earnings", "earnings": [{"code": "QQA.US", "report_date": "2026-11-12x"}]})
    down, far = earnings({"x": 1}, status=503), lambda: Yahoo({"Earnings Date": [D(2026, 12, 22)]})
    code, first, _w = synced(monkeypatch, bad, today=NINTH, main=("QQA.US",), held_=())
    assert code == 0 and pp.earnings_answer(first[1][6])["outcome"] == "malformed" and sync.parse_prior(first)["QQA.US"]["unread"] is True      # a row without a date is still known
    assert sync.kept_dates(first[1:]) == {"dates": {}, "sources": [], "unread": ["QQA.US"]}

    def boom(symbols):
        raise RuntimeError("synthetic")
    real = cp.fetch_event_context_report_sync
    changed = [list(first[0]), [c if n != 6 else ANSWERED for n, c in enumerate(first[1])]]      # the tab's note was changed to "answered"; the run's record knows better
    for name, respond, kw, raised, date in (("an outage, and the fallback names 22 Dec", down, dict(yf=far()), False, "2026-12-22"),
                                            ("an outage alone", down, {}, False, ""),
                                            ("the provider's call raises", down, {}, True, ""),
                                            ("the tab was changed, and the fallback names 22 Dec", down, dict(yf=far(), calendar=changed, run_of=ran(first, ("QQA.US",))), False, "2026-12-22")):
        monkeypatch.setattr(cp, "fetch_event_context_report_sync", boom if raised else real)
        kw.setdefault("calendar", [list(r) for r in first])
        kw.setdefault("run_of", ran(first, ("QQA.US",)))
        code, grid, _w = synced(monkeypatch, respond, today=TODAY, day=TODAY, main=("QQA.US",), held_=(), **kw)
        monkeypatch.setattr(cp, "fetch_event_context_report_sync", real)
        note = pp.earnings_answer(grid[1][6])
        assert code == 0 and grid[1][1] == date and note["outcome"] == "malformed" and sync.UNREAD_WHY in grid[1][6], name
        row = dp.read_earnings([CAL_HEAD] + [list(r) for r in grid[1:]])["QQA.US"]
        got = dp.earnings_evidence(row, TODAY, 7, {"complete": True}, NOW)
        assert (got["state"], got["failed"], got["eligible"]) == ("UNKNOWN", True, False), name
        if not raised:                                                        # (a run whose provider raised cannot say how its requests went: the plan takes nothing from its page)
            seen, kind = cut_reads(grid, monkeypatch)
            assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_failed"], seen["QQA.US"]["earn_eligible"]) == ("UNKNOWN", True, False) and kind["QQA.US"] != "PICK", name
        again = grid
    # ... and it ends with the provider's own answer for the name: with a date, or with none
    for name, respond, state in (("the provider names 22 Dec", served({"QQA.US": "2026-12-22"}), "CLEAR"), ("the provider's answer is empty for it", served({}), "UNKNOWN")):
        code, grid, _w = synced(monkeypatch, respond, today=TODAY, day=TODAY, main=("QQA.US",), held_=(), calendar=[list(r) for r in again], run_of=ran(again, ("QQA.US",)))
        note = pp.earnings_answer(grid[1][6])
        assert code == 0 and note["outcome"] == "answered" and "unread" not in sync.parse_prior(grid).get("QQA.US", {}) and "unread" not in sync.kept_dates(grid[1:]), name
        seen, kind = cut_reads(grid, monkeypatch)
        assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_eligible"]) == (state, True), name
    # one security: the other spelling of its class is not read either; a name that is on no page keeps the word while a date keeps its row
    ctx = {"QQA.B.US": {"next_earnings_date": None, "_unread": True}, "QQA-B.US": {"next_earnings_date": "2026-12-22"}, "QQAB.US": {"next_earnings_date": "2026-12-22"}}
    sync.reconcile_classes(list(ctx), ctx, set())
    assert ctx["QQA-B.US"]["_unread"] is True and ctx["QQA.B.US"]["next_earnings_date"] == "2026-12-22" and "_unread" not in ctx["QQAB.US"]
    rows = sync.build_rows(list(ctx), ctx, "eodhd via calendar_provider v1.5.0", {"QQA.B.US"}, {s: {"outcome": "answered"} for s in ctx}, EVE)
    assert [pp.earnings_answer(r[6])["outcome"] for r in rows] == ["malformed", "malformed", "answered"]
    gone = {"QQA.US": {"e": "2026-12-22", "e_seen": "", "asof": OLD, "source": "x", "unread": True}}
    names, ctx, carried, _f, _r = sync.apply_sticky([], {}, gone, {})          # QQA is on no page of this run: its row lives by its date, and says what it knew
    assert names == ["QQA.US"] and pp.earnings_answer(sync.build_rows(names, ctx, "s", carried, {}, EVE)[0][6])["outcome"] == "malformed"
    # a name that the provider cannot answer for at all (it does not cover its market): the fallback is its only reader, and the fallback's
    # own new reading ends what the fallback could not read - an outage of the fallback does not
    odd, good = Yahoo({"Earnings Date": ["soon"]}), Yahoo({"Earnings Date": [D(2026, 12, 22)]})
    code, one, _w = synced(monkeypatch, served({}), yf=odd, today=NINTH, main=("2222.SR",), held_=())
    said = pp.earnings_answer(one[1][6])
    assert code == 0 and said["outcome"] == "malformed" and sync.parse_prior(one)["2222.SR"]["unread"] is True
    code, two, _w = synced(monkeypatch, served({}), today=TODAY, day=TODAY, main=("2222.SR",), held_=(), calendar=[list(r) for r in one], run_of=ran(one, ("2222.SR",)))
    assert code == 0 and pp.earnings_answer(two[1][6])["outcome"] == "malformed" and sync.UNREAD_WHY + " (this run: not covered" in two[1][6]      # the fallback is off: still unread
    code, three, _w = synced(monkeypatch, served({}), yf=good, today=TODAY, day=TODAY, main=("2222.SR",), held_=(), calendar=[list(r) for r in two], run_of=ran(two, ("2222.SR",)))
    note = pp.earnings_answer(three[1][6])
    assert code == 0 and three[1][:2] == ["2222.SR", "2026-12-22"] and note["outcome"] == "answered" and "unread" not in sync.parse_prior(three)["2222.SR"]
    assert sync._read_anew({"A": {"outcome": "answered"}}, "A") and sync._read_anew({"A": {"outcome": "answered", "supplier": "yahoo", "primary": {"outcome": "answered"}}}, "A")
    assert sync._read_anew({"A": {"outcome": "answered", "supplier": "yahoo", "primary": {"outcome": "rejected"}}}, "A")
    assert not sync._read_anew({"A": {"outcome": "answered", "supplier": "yahoo", "primary": {"outcome": "failed"}}}, "A") and not sync._read_anew(None, "A") and not sync._read_anew({}, "A")
    assert not sync._read_anew({"A": {"outcome": "not covered"}}, "A") and not sync._read_anew({"A": {"outcome": "malformed", "supplier": "yahoo", "primary": {"outcome": "not covered"}}}, "A")
    for bad_copy in ({"dates": {}, "sources": [], "unread": "QQA.US"}, {"dates": {}, "sources": [], "unread": [7]}, {"dates": {}, "sources": [], "unread": [" "]}):
        assert sync.restore_prior({}, {"harvest": bad_copy}) is None
    assert sync.restore_prior({}, {"harvest": {"dates": {}, "sources": [], "unread": ["qqa.us"]}}) == ({"QQA.US": {"unread": True}}, 0)


def test_u9_a_run_whose_provider_raised_loses_no_report_that_was_known(monkeypatch):
    """Found with the model below: a run that cannot say how its requests went (the provider's call raised, or is switched off) wrote rows
    without their notes - and with the note went the reports after the row's date. 9 Nov: reports on the 9th and the 12th. The next run
    raises. On the 10th the primary is down and the fallback names 22 December: CLEAR, with a report two days away that was known."""
    code, first, _w = synced(monkeypatch, entries("2026-11-09", "2026-11-12"), today=NINTH, main=("QQA.US",), held_=())
    assert code == 0 and pp.earnings_answer(first[1][6])["then"] == "2026-11-12"

    def boom(symbols):
        raise RuntimeError("synthetic")
    real = cp.fetch_event_context_report_sync
    monkeypatch.setattr(cp, "fetch_event_context_report_sync", boom)
    code, second, _w = synced(monkeypatch, earnings(EMPTY), today=NINTH, main=("QQA.US",), held_=(), calendar=[list(r) for r in first], run_of=ran(first, ("QQA.US",)))
    monkeypatch.setattr(cp, "fetch_event_context_report_sync", real)
    note = pp.earnings_answer(second[1][6])
    assert code == 0 and second[1][:2] == ["QQA.US", "2026-11-09"] and (note["outcome"], note["kept"], note["kept_from"], note["then"]) == ("not said", True, None, "2026-11-12")      # the note, and no time
    assert "[sync failed: provider error]" in second[1][6]
    code, third, _w = synced(monkeypatch, earnings({"x": 1}, status=503), yf=Yahoo({"Earnings Date": [D(2026, 12, 22)]}), today=TODAY, day=TODAY, main=("QQA.US",), held_=(),
                             calendar=[list(r) for r in second], run_of=ran(second, ("QQA.US",)))
    assert code == 0 and third[1][:2] == ["QQA.US", "2026-11-12"] and pp.earnings_answer(third[1][6])["then"] == "2026-12-22"
    seen, kind = cut_reads(third, monkeypatch)
    assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_why"].split(" - ")[0]) == ("BLOCK", "its next report is on 2026-11-12") and kind["QQA.US"] == "PIPELINE"
    # a row of such a run that has nothing to keep is the row it always was
    assert sync.build_rows(["QQA.US"], {"QQA.US": {"next_earnings_date": "2026-12-22"}}, "s", set(), None, EVE)[0][6] == "s [events unknown:ex-div]"


# ----------------------------------------------------------------------------------------------------------------------------------- #
# After ChatGPT's review of 49f8b279 (the seventh): "The six previous corrections work on their reported cases. I found four remaining
# blockers, all reproducible through the provider, calendar sync, plan and receipt." Its four cases, in its words.
# ----------------------------------------------------------------------------------------------------------------------------------- #
NIGHT = "2026-11-10 00:30"                                                    # a run after midnight in Riyadh: the provider's own clock (UTC) is still on the 9th


def runs(monkeypatch, *steps):
    """Runs of the sync one after the other on the real chain: each reads the page AND the record that the run before it left - with the
    securities which that run still held unread, as its record names them. Each step: (the names on the plan's page, the rest of synced()'s
    words). The page that the last run leaves."""
    was = None
    for names, kw in steps:
        if was is not None:
            kw = dict(kw, calendar=[list(r) for r in was[0]], run_of=ran(was[0], was[2], unread=was[1]))
        code, grid, _w = synced(monkeypatch, main=names, held_=(), **kw)
        assert code == 0, names
        was = (grid, list(sync.apply_sticky.unread), names)
    return grid


@pytest.mark.parametrize("name,says,yf,want,why", [
    ("the primary names 9 Nov, Yahoo names 22 Dec", ("2026-11-09",), D(2026, 12, 22), "BLOCK", "its next report is on 2026-11-12"),
    ("the same, Yahoo absent", ("2026-11-09",), None, "BLOCK", "its next report is on 2026-11-12"),
    ("the primary names 24 Dec, Yahoo names 22 Dec", ("2026-12-24",), D(2026, 12, 22), "CLEAR", "its next report is on 2026-12-22"),
    ("the same, Yahoo absent", ("2026-12-24",), None, "CLEAR", "its next report is on 2026-12-24")])
def test_v1_a_fallback_does_not_acquire_the_primarys_authority(name, says, yf, want, why, monkeypatch):
    """P1-1 of 49f8b279. "All times below are Riyadh. The cut is 10 November at 10:00. Known 12 Nov. At 00:30 on 10 Nov, primary names 9
    Nov, Yahoo names 22 Dec: CLEAR, BUY - required BLOCK on 12 Nov. Same, Yahoo absent: BLOCK. Known 12 Nov. Fresh primary names 24 Dec,
    Yahoo names 22 Dec: BLOCK on 12 Nov - required CLEAR on 22 Dec. Same, Yahoo absent: CLEAR. The primary's date has passed in Riyadh.
    Yahoo's remaining date inherits replacement authority and erases the known report. Determine replacement from the primary's own
    valid upcoming dates before combining suppliers. Preserve the primary's answer independently of which supplier provides the
    earliest date." The provider's own clock is on the 9th here, as it is at 00:30 Riyadh; the run hands it its own day."""
    known = prior_page(("QQA.US", "2026-11-12"), ("QQB.US", "2026-12-28"))
    code, grid, _w = synced(monkeypatch, served({"QQA.US": says[0], "QQB.US": "2026-12-28"}), yf=Yahoo({"Earnings Date": [yf]}) if yf else None, today=NINTH, day=TODAY,
                            calendar=[list(r) for r in known], main=("QQA.US", "QQB.US"), held_=())
    assert code == 0, name
    seen, kind = cut_reads(grid, monkeypatch, at=NIGHT)
    assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_why"].split(" - ")[0]) == (want, why) and (kind["QQA.US"] == "PICK") is (want == "CLEAR"), name
    row = {r[0]: r for r in grid[1:]}["QQA.US"]
    if want == "CLEAR":                                                       # what was known is REPLACED: the 12th is gone from the row, whoever names the run's earliest date
        assert "2026-11-12" not in row[1] + row[6], name


def test_v1_replacement_is_the_primarys_own_and_is_decided_before_the_suppliers_are_put_together():
    """The pieces of P1-1: _replaces() reads the primary's own word and its own days, and nothing of the fallback's."""
    own = {"outcome": "answered", "why": "", "own": ["2026-12-24"]}
    assert sync._replaces({"A": own}, "A", ["2026-12-24"]) and sync._replaces({"A": dict(own, supplier="yahoo", primary={"outcome": "answered"})}, "A", ["2026-12-22"])
    assert not sync._replaces({"A": {"outcome": "answered", "own": ["2020-01-01"], "then": ["2026-12-22"]}}, "A", ["2020-01-01", ["2026-12-22"]])      # its own day has passed here
    assert not sync._replaces({"A": {"outcome": "answered", "supplier": "yahoo", "primary": {"outcome": "answered"}}}, "A", ["2026-12-22"])              # the primary named none: the date is the fallback's
    assert not sync._replaces({"A": {"outcome": "answered", "supplier": "yahoo", "primary": {"outcome": "failed"}, "own": ["2026-12-24"]}}, "A", ["2026-12-22"])
    assert not sync._replaces({"A": {"outcome": "failed", "own": ["2026-12-24"]}}, "A", ["2026-12-24"]) and not sync._replaces({}, "A", ["2026-12-24"])
    assert not sync._replaces({"A": {"outcome": "malformed", "supplier": "yahoo", "primary": {"outcome": "answered"}, "own": ["2026-12-24"]}}, "A", ["2026-12-24"])      # a reading of it was no report
    assert sync._replaces({"A": {"outcome": "answered"}}, "A", ["2026-12-24"]) and not sync._replaces({"A": {"outcome": "answered"}}, "A", [None])      # a provider that names no "own": its date is its own
    assert sync._replaces(None, "A", ["2026-12-24"]) and not sync._replaces(None, "A", [None])                                                              # rows as 1.3.3 wrote them


def test_v2_an_unread_report_does_not_disappear_with_its_row(monkeypatch):
    """P1-2 of 49f8b279. "8 Nov - QQA.US has a malformed report date, 2026-11-12x, without another usable date. 9 Nov - QQA disappears
    from every harvested page. 10 Nov - QQA returns. Primary gives HTTP 503, Yahoo names 22 December. Actual CLEAR, PICK, economic BUY.
    Keeping QQA on the intervening page gives technical. I reproduced the same failure without an intervening absence, simply changing
    QQA.B.US to QQA-B.US. Preserve unread evidence by canonical security independently of whether a calendar row survives. Absence cannot
    resolve malformed evidence." """
    bad = lambda code: earnings({"type": "Earnings", "earnings": [{"code": code, "report_date": "2026-11-12x"}]})  # noqa: E731
    down, far = earnings({"x": 1}, status=503), lambda: Yahoo({"Earnings Date": [D(2026, 12, 22)]})
    both, other = ("QQA.US", "QQB.US"), ("QQB.US",)
    for name, middle in (("QQA is on no page on the 9th", other), ("the control: QQA stays on the page", both)):
        grid = runs(monkeypatch, (both, dict(respond=bad("QQA.US"), today=EIGHTH, day=EIGHTH)), (middle, dict(respond=served({}), today=NINTH, day=NINTH)),
                    (both, dict(respond=down, yf=far(), today=TODAY, day=TODAY)))
        row = {r[0]: r for r in grid[1:]}["QQA.US"]
        assert row[1] == "2026-12-22" and pp.earnings_answer(row[6])["outcome"] == ("malformed" if middle == other else "answered"), name
        seen, kind = cut_reads(grid, monkeypatch)
        if middle == other:                                                   # absent for a run: still unread - technical
            assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_failed"], seen["QQA.US"]["earn_eligible"]) == ("UNKNOWN", True, False) and kind["QQA.US"] != "PICK", name
        else:                                                                 # on the page on the 9th, the provider's own whole answer read its report anew: that ends it (ruling 1)
            assert seen["QQA.US"]["earn"] == "CLEAR", name
    grid = runs(monkeypatch, (both, dict(respond=bad("QQA.US"), today=EIGHTH, day=EIGHTH)), (both, dict(respond=down, today=NINTH, day=NINTH)),
                (both, dict(respond=down, yf=far(), today=TODAY, day=TODAY)))      # the reviewed control as it was run: the provider never answers for it again
    seen, kind = cut_reads(grid, monkeypatch)
    assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_failed"]) == ("UNKNOWN", True) and kind["QQA.US"] != "PICK"
    assert sync.apply_sticky.unread == ["QQA.US"]                             # the run's record goes on naming the security
    # without an absence: the page changes the spelling of the name's share class
    for old, new in (("QQA.B.US", "QQA-B.US"), ("QQA-B.US", "QQA.B.US")):
        grid = runs(monkeypatch, ((old,), dict(respond=bad(old), today=NINTH, day=NINTH)), ((new,), dict(respond=down, yf=far(), today=TODAY, day=TODAY)))
        row = {r[0]: r for r in grid[1:]}[new]
        assert pp.earnings_answer(row[6])["outcome"] == "malformed" and sync.UNREAD_WHY in row[6], (old, new)
        assert sync.apply_sticky.unread == ["QQA-B.US", "QQA.B.US"], (old, new)   # the security, by BOTH spellings under which it has stood on the pages unread (after the review of 28a1adda)
        seen, _kind = cut_reads(grid, monkeypatch, names=(new, "QQB.US"))
        assert (seen[new]["earn"], seen[new]["earn_failed"], seen[new]["earn_eligible"]) == ("UNKNOWN", True, False), (old, new)
    # the pieces: the record names the SECURITIES (by their spellings), with a row or without one, and keeps them also where the copy of the dates is not kept
    assert sync.kept_dates([], ["qqa-b.us", "QQA.B.US", "QQC.US", ""]) == {"dates": {}, "sources": [], "unread": ["QQA-B.US", "QQA.B.US", "QQC.US"]}      # by spelling (after the review of 28a1adda)
    many = [["Q%04d.US" % n, "2026-12-28", 48, "", "", OLD, "s [earnings: answered at %s]" % OLD] for n in range(1500)]
    assert sync.kept_dates(many, ["QQA.US"]) == {"dates": None, "sources": [], "unread": ["QQA.US"]}
    names, ctx, _c, _f, _r = sync.apply_sticky(["QQB.US"], {}, {}, {"QQB.US": {"outcome": "answered"}}, True, ["QQA.US"])
    assert sync.apply_sticky.unread == ["QQA.US"] and "_unread" not in ctx["QQB.US"]      # on no page, no row: the word stays, and is nobody else's


@pytest.mark.parametrize("unread", ["QQA.US", [7], [" "], {"QQA.US": True}])
def test_v2_a_record_that_does_not_say_whole_which_reports_were_not_read_stops_the_run(unread, monkeypatch, capsys):
    """The unread securities are the record's own (P1-2 of 49f8b279), and the record is read on every run: a record that is whole by its
    digest and whose list is no list of names is no account of them - the run stops as on a torn record, and the tab stays."""
    known = prior_page(("QQA.US", "2026-12-23"), at=EVE)
    said = sync.harvest_record([("Top_10_Investments", 1)], ["QQA.US"], OLD, True, [list(r) for r in known[1:]])
    said["harvest"]["unread"] = unread
    left = pp.producer_record("calendar_sync", {"TFB_CALENDAR_ENABLED": "1"}, ROOT, NOW - dt.timedelta(hours=42), known, said)
    code, grid, writes = synced(monkeypatch, served({"QQA.US": "2026-12-23"}), capsys, calendar=[list(r) for r in known], run_of=left, main=("QQA.US",), held_=())
    assert code == 2 and writes == 0 and grid == known
    assert "the record of its last run does not say whole which reports were not read" in capsys.readouterr().err


def test_v2_replacement_and_resolution_are_applied_once_for_the_security(monkeypatch):
    """P1-2 of 49f8b279, the reverse, and rulings 2 and 3: "An old spelling can reinstate both a superseded date and an unread mark after
    a successful primary answer under the new spelling. Apply replacement and resolution once per security." """
    old, new = "QQA.B.US", "QQA-B.US"
    damaged = earnings({"type": "Earnings", "earnings": [{"code": old, "ticker": None, "report_date": "2026-11-12"}]})      # unread, and its day read: 12 Nov
    for name, last_page in (("the old spelling is on no page", (new,)), ("both spellings are on the page", (old, new))):
        grid = runs(monkeypatch, ((old,), dict(respond=damaged, today=NINTH, day=NINTH)),
                    (last_page, dict(respond=served({new: "2026-12-22"}), today=TODAY, day=TODAY)))      # the provider's own answer, under the new spelling
        rows = {r[0]: r for r in grid[1:]}
        assert old in rows or last_page == (new,), name                       # (a row of the old spelling without a date is not kept)
        assert all("2026-11-12" not in r[1] + r[6] and "malformed" not in r[6] for r in rows.values()) and sync.apply_sticky.unread == [], name
        seen, _kind = cut_reads(grid, monkeypatch, names=(new, "QQB.US"))
        assert (seen[new]["earn"], seen[new]["earn_why"]) == ("CLEAR", "its next report is on 2026-12-22"), name
    # the control: without an answer of the provider's own the old spelling's date and its unread mark both stand for the security
    grid = runs(monkeypatch, ((old,), dict(respond=damaged, today=NINTH, day=NINTH)), ((new,), dict(respond=earnings({"x": 1}, status=503), yf=Yahoo({"Earnings Date": [D(2026, 12, 22)]}), today=TODAY, day=TODAY)))
    rows = {r[0]: r for r in grid[1:]}
    assert rows[new][1] == rows[old][1] == "2026-11-12" and pp.earnings_answer(rows[new][6])["outcome"] == "malformed"
    seen, _kind = cut_reads(grid, monkeypatch, names=(new, "QQB.US"))
    assert (seen[new]["earn"], seen[new]["earn_eligible"]) == ("BLOCK", False)
    # the pieces
    prior = {old: {"e": "2026-11-12", "e_seen": OLD, "asof": OLD, "source": "s", "unread": True}}
    names, ctx, carried, _f, n_res = sync.apply_sticky([new], {new: {"next_earnings_date": "2026-12-22"}}, prior, {new: {"outcome": "answered", "own": ["2026-12-22"]}})
    assert names == [new] and n_res == 0 and ctx[new]["next_earnings_date"] == "2026-12-22" and "_unread" not in ctx[new] and sync.apply_sticky.unread == []
    names, ctx, carried, _f, n_res = sync.apply_sticky([new], {new: {"next_earnings_date": None}}, prior, {new: {"outcome": "failed", "why": "HTTP 503"}})
    assert names == [new, old] and n_res == 1 and ctx[old]["_unread"] is True and ctx[new]["_unread"] is True and sync.apply_sticky.unread == ["QQA-B.US", "QQA.B.US"]


@pytest.mark.parametrize("code,want", [("QQA.US", "BLOCK"), ("QQX.US", "CLEAR"), ("QQA", "technical"), ("QQA.", "technical"), ("-", "technical"), ("#N/A", "technical"),
                                       ("QQA US", "technical"), ("QQA.us1", "technical"), (".US", "technical")])
def test_v3_an_issuer_that_cannot_be_told_is_no_stranger(code, want, monkeypatch):
    """P1-3 of 49f8b279. "Request QQA.US, with an authenticated 23 December date already held. Supply an entry dated 12 November. Entry's
    only code QQA.US: BLOCK. QQX.US: CLEAR from prior. QQA, QQA., -, #N/A: CLEAR, economic BUY - required malformed, technical. A nonempty
    string alone cannot establish that the report belongs to another issuer. Reserve the foreign-code exception for an identifiable,
    distinct security." """
    known = prior_page(("QQA.US", "2026-12-23"), at=EVE)
    entry = earnings({"type": "Earnings", "earnings": [{"code": code, "report_date": "2026-11-12"}]})
    code_, grid, _w = synced(monkeypatch, entry, today=NINTH, calendar=[list(r) for r in known], run_of=ran(known, ("QQA.US",)), main=("QQA.US",), held_=())
    note = pp.earnings_answer(grid[1][6])
    seen, kind = cut_reads(grid, monkeypatch)
    got = seen["QQA.US"]
    if want == "technical":
        assert code_ == 0 and note["outcome"] == "malformed" and "the answer holds an entry whose issuer cannot be told" in grid[1][6]
        assert (got["earn"], got["earn_failed"], got["earn_eligible"]) == ("UNKNOWN", True, False) and kind["QQA.US"] != "PICK"
    else:
        assert code_ == 0 and note["outcome"] == ("answered" if want == "BLOCK" else "failed") and got["earn"] == want and (kind["QQA.US"] == "PICK") is (want == "CLEAR")


@pytest.mark.parametrize("name,body,outcome,date", [
    ("12 Nov, then 24 Dec", b'{"type":"Earnings","earnings":[{"code":"QQA.US","report_date":"2026-11-12","report_date":"2026-12-24"}]}', "malformed", "2026-11-12"),
    ("24 Dec, then 12 Nov", b'{"type":"Earnings","earnings":[{"code":"QQA.US","report_date":"2026-12-24","report_date":"2026-11-12"}]}', "malformed", "2026-11-12"),
    ("the code twice, of two securities", b'{"type":"Earnings","earnings":[{"code":"QQA.US","code":"QQX.US","report_date":"2026-12-24"}]}', "malformed", ""),
    ("the list itself twice", b'{"type":"Earnings","earnings":[{"code":"QQA.US","report_date":"2026-12-24"}],"earnings":[]}', "malformed", "2026-12-24"),      # (b3b9da28: a contradiction that was detected is no report - and the day in it is kept)
    ("the report date under two cases", b'{"type":"Earnings","earnings":[{"code":"QQA.US","Report_Date":"2026-11-12","report_date":"2026-12-24"}]}', "malformed", "2026-11-12"),
    ("the code under two cases", b'{"type":"Earnings","earnings":[{"code":"QQA.US","CODE":"QQX.US","report_date":"2026-12-24"}]}', "malformed", ""),
    ("the code in another case alone", b'{"type":"Earnings","earnings":[{"Code":"QQA.US","report_date":"2026-12-24"}]}', "malformed", "2026-12-24"),      # (d8e850a2: every name that can be read in it is QQA's - its day is kept)
    ("the same date twice is one date", b'{"type":"Earnings","earnings":[{"code":"QQA.US","report_date":"2026-12-24","report_date":"2026-12-24"}]}', "answered", "2026-12-24")])
def test_v3_a_field_that_is_given_twice_with_two_values_is_taken_as_neither(name, body, outcome, date, monkeypatch):
    """Additional hardening of the review of 49f8b279: "A duplicated report_date field in one provider response gives BUY or BLOCK depending
    on field order. Reject contradictory duplicate fields during decoding." """
    async def respond(request):
        if "/calendar/earnings" not in str(request.url.path):
            return httpx.Response(200, json=[], request=request)
        return httpx.Response(200, content=body, headers={"content-type": "application/json"}, request=request)
    code, grid, _w = synced(monkeypatch, respond, today=NINTH, main=("QQA.US",), held_=())
    note = pp.earnings_answer(grid[1][6])
    assert code == 0 and (note["outcome"], grid[1][1]) == (outcome, date), name
    seen, kind = cut_reads(grid, monkeypatch)
    # after the review of b3b9da28: the issuer is not in doubt, so each day that can be read in a field given twice is kept - the nearer
    # one blocks, and the far one clears nothing (the reading was no report)
    want = ("CLEAR", True) if outcome == "answered" else ("BLOCK", False) if date == "2026-11-12" else ("UNKNOWN", False)
    assert (seen["QQA.US"]["earn"], kind["QQA.US"] == "PICK") == want, name
    if date == "2026-11-12" and outcome == "malformed":
        assert "2026-12-24" in pp.earnings_answer(grid[1][6])["then"], name     # ... and the other day of the two after it


def test_v4_midnight_inside_the_run_loses_no_report(monkeypatch):
    """P1-4 of 49f8b279. "At 23:59 on 9 November, the primary supplies reports on 9 and 12 November. Advance the clock to midnight between
    those functions [apply_sticky and build_rows]. The published row becomes blank and answered. The next cut gives economic BUY. Without
    that clock advance it correctly blocks on 12 November. Freeze one Riyadh reference day throughout the sync, or restart the
    calculation if the day changes." One day for the whole run: the day on which it begins."""
    carry = sync.apply_sticky
    for name, advance in (("midnight falls between the two", True), ("the control", False)):
        def stepped(*a, **k):
            out = carry(*a, **k)
            if advance:
                monkeypatch.setattr(sync, "_today_riyadh", lambda: TODAY)     # 00:00 on the 10th
            return out
        stepped.unread = []
        monkeypatch.setattr(sync, "apply_sticky", stepped)
        code, grid, _w = synced(monkeypatch, entries("2026-11-09", "2026-11-12"), today=NINTH, day=NINTH, main=("QQA.US",), held_=())
        monkeypatch.setattr(sync, "apply_sticky", carry)
        note = pp.earnings_answer(grid[1][6])
        assert code == 0 and grid[1][:3] == ["QQA.US", "2026-11-09", 0] and (note["outcome"], note["then"]) == ("answered", "2026-11-12"), name
        seen, kind = cut_reads(grid, monkeypatch)
        assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_why"]) == ("BLOCK", "its next report is on 2026-11-12") and kind["QQA.US"] == "PIPELINE", name
    assert sync._RUN_DAY is None                                              # the day of a run is the run's own: it is given back when the run ends
    monkeypatch.setattr(sync, "_today_riyadh", lambda: NINTH)
    assert sync._run_day() == NINTH and sync._future_date("2026-11-09") == "2026-11-09"
    monkeypatch.setattr(sync, "_RUN_DAY", TODAY)
    assert sync._run_day() == TODAY and sync._future_date("2026-11-09") is None and sync._days_until("2026-11-12") == 2


# ----------------------------------------------------------------------------------------------------------------------------------- #
# After ChatGPT's review of 28a1adda (the eighth): "The four previous corrections pass their original cases. I found four remaining P1s
# and one P2. The remaining failures concern evidence belonging to one security across multiple answers." With the workflow's own
# batching, the two spellings of a share class are asked in two requests: each has an answer of its own.
# ----------------------------------------------------------------------------------------------------------------------------------- #
ONE, TWO_ = "QQA.B.US", "QQA-B.US"                                            # the two spellings of one security


def as_the_workflow_asks(monkeypatch, split="on", venues="on"):
    """The calendar's requests as its workflow makes them (calendar_sync.yml): a 404 is split down to its code, and every venue has its
    own request - a code with a class sign and a venue (QQA.B.US) is a venue of its own, so the two spellings never share a request."""
    monkeypatch.setenv("TFB_CALENDAR_SPLIT_404", split)
    monkeypatch.setenv("TFB_CALENDAR_VENUE_BATCHES", venues)
    monkeypatch.setenv("TFB_CALENDAR_SUFFIX_MAP", "on")


def each(answers):
    """The provider answering every request by the codes in it: answers[code] is that code's own word - an HTTP status, a report date
    (a text, or several), an entry (a dict), or None for no entry."""
    def how(codes):
        status = [answers[c] for c in codes if isinstance(answers.get(c), int)]
        if status:
            return max(status) if len(codes) == 1 or 404 not in status else 404      # a request that holds a code which is not known is not found as a whole
        items = []
        for c in codes:
            a = answers.get(c)
            for one in (a if isinstance(a, (list, tuple)) else [a] if a is not None else []):
                items.append(dict(one) if isinstance(one, dict) else {"code": c, "report_date": one})
        return {"type": "Earnings", "symbols": ",".join(codes), "earnings": items}
    return served({}, how)


@pytest.mark.parametrize("unreadable,valid", [(ONE, TWO_), (TWO_, ONE)])
def test_w1_a_malformed_spelling_prevents_replacement_under_the_other(unreadable, valid, monkeypatch):
    """P1-1 of 28a1adda. "8 Nov: QQA.B.US has an authenticated 12 November report. 9 Nov: QQA.B.US reports 12 November with an invalid
    trailing character. QQA-B.US reports 24 December correctly. 10 Nov: a whole, empty primary answer. Actual - the second run removes
    12 November and marks the security malformed. The third run removes the unread mark. The cut gives PICK, economic BUY. Required -
    retain 12 November throughout and BLOCK. Reproduced in both orientations with the workflow's venue batching enabled. Your proposed
    ruling 1 is correct. Apply it across the security. A security in the malformed set cannot simultaneously belong to the replacement
    set." """
    as_the_workflow_asks(monkeypatch)
    names = (ONE, TWO_)
    grid = runs(monkeypatch, (names, dict(respond=each({unreadable: "2026-11-12"}), today=EIGHTH, day=EIGHTH)),
                (names, dict(respond=each({unreadable: "2026-11-12x", valid: "2026-12-24"}), today=NINTH, day=NINTH)))
    rows = {r[0]: r for r in grid[1:]}
    assert rows[ONE][1] == rows[TWO_][1] == "2026-11-12" and all(pp.earnings_answer(rows[n][6])["outcome"] == "malformed" for n in names)      # the 12th stays, and nothing clears
    assert pp.earnings_answer(rows[valid][6])["then"] == "2026-12-24" and sync.apply_sticky.unread == [TWO_, ONE]      # one security, by both of its spellings
    grid = runs(monkeypatch, (names, dict(respond=each({unreadable: "2026-11-12"}), today=EIGHTH, day=EIGHTH)),
                (names, dict(respond=each({unreadable: "2026-11-12x", valid: "2026-12-24"}), today=NINTH, day=NINTH)),
                (names, dict(respond=each({}), today=TODAY, day=TODAY)))      # a whole, empty answer of the provider's own: it reads the report anew (ruling 1), and what was known survives
    rows = {r[0]: r for r in grid[1:]}
    assert rows[ONE][1] == rows[TWO_][1] == "2026-11-12" and sync.apply_sticky.unread == []
    seen, kind = cut_reads(grid, monkeypatch, names=names)
    assert all((seen[n]["earn"], seen[n]["earn_why"].split(" - ")[0]) == ("BLOCK", "its next report is on 2026-11-12") for n in names) and "PICK" not in kind.values()


@pytest.mark.parametrize("first,second,want", [(503, 503, "technical"), (404, 503, "technical"), (503, 404, "technical"), (404, 404, "read anew by the fallback")])
def test_w2_a_rejected_spelling_does_not_resolve_an_unread_report_during_an_outage(first, second, want, monkeypatch):
    """P1-2 of 28a1adda. "An earlier QQA-B.US report is malformed. Both spellings subsequently appear, and Yahoo names 22 December. Primary
    responses for the two spellings - 503 and 503: technical. 404 and 503: BUY, required technical. 503 and 404: BUY, required technical.
    404 and 404: BUY permitted under the fallback rule. A rejection of one spelling does not establish that the primary cannot cover the
    security. The other spelling remains unresolved. Allow fallback-only resolution when all applicable primary spellings are
    definitively rejected or unsupported, or when a whole primary answer independently resolves the report." """
    as_the_workflow_asks(monkeypatch)
    names = (ONE, TWO_)
    grid = runs(monkeypatch, ((TWO_,), dict(respond=each({TWO_: "2026-11-12x"}), today=NINTH, day=NINTH)),
                (names, dict(respond=each({ONE: first, TWO_: second}), yf=Yahoo({"Earnings Date": [D(2026, 12, 22)]}), today=TODAY, day=TODAY)))
    rows = {r[0]: r for r in grid[1:]}
    seen, _kind = cut_reads(grid, monkeypatch, names=names)
    if want == "technical":
        assert all(pp.earnings_answer(rows[n][6])["outcome"] == "malformed" for n in names) and sync.apply_sticky.unread == [TWO_, ONE], (first, second)
        assert all((seen[n]["earn"], seen[n]["earn_failed"], seen[n]["earn_eligible"]) == ("UNKNOWN", True, False) for n in names), (first, second)
    else:                                                                     # the provider knows neither spelling: the fallback is the security's only reader
        assert all(pp.earnings_answer(rows[n][6])["outcome"] == "answered" for n in names) and sync.apply_sticky.unread == []
        assert all((seen[n]["earn"], seen[n]["earn_why"]) == ("CLEAR", "its next report is on 2026-12-22") for n in names)
    # the pieces: the answer is the security's, over every spelling of it on the run's pages
    yahoo = lambda word: {"outcome": "answered", "supplier": "yahoo", "primary": {"outcome": word}}  # noqa: E731
    assert sync._read_anew({"A": yahoo("rejected"), "B": yahoo("not covered")}, ["A", "B"]) and not sync._read_anew({"A": yahoo("rejected"), "B": yahoo("failed")}, ["A", "B"])
    assert sync._read_anew({"A": yahoo("rejected"), "B": {"outcome": "answered"}}, ["A", "B"]) and not sync._read_anew({"A": {"outcome": "rejected"}, "B": {"outcome": "rejected"}}, ["A", "B"])
    assert not sync._read_anew({"A": yahoo("rejected")}, ["A", "B"]) and not sync._read_anew({}, []) and not sync._read_anew(None, ["A"])      # a spelling without a word is not a rejected one
    assert not sync._read_anew({"A": yahoo("rejected")}, ["A"], away={"B"}) and sync._read_anew({"A": {"outcome": "answered"}}, ["A"], away={"B"})      # ... nor is one that is on no page


@pytest.mark.parametrize("back,want", [("stays away", "technical"), ("is back, and is not known either", "read anew by the fallback"), ("is back, in an outage", "technical")])
def test_w2_a_spelling_that_is_on_no_page_is_not_resolved_by_the_fallback(back, want, monkeypatch):
    """Found beside P1-2 of 28a1adda, by its own reasoning ("the other spelling remains unresolved") and the ruling before it ("absence
    resolves nothing"): the report was not read under QQA-B.US. The page then holds QQA.B.US alone; the provider does not know that
    code (404) and Yahoo names 22 December. 28a1adda and the first form of this correction read the report anew there - every spelling
    ON THE PAGE was turned away - and bought. The spelling under which the report was unread was not asked at all: the security stays
    unread until the provider's own request answers, or until EVERY spelling under which it stood on the pages unread is asked and
    turned away. The run's record names the unread securities by those spellings."""
    as_the_workflow_asks(monkeypatch)
    far = lambda: Yahoo({"Earnings Date": [D(2026, 12, 22)]})  # noqa: E731
    steps = [((TWO_,), dict(respond=each({TWO_: "2026-11-12x"}), today=EIGHTH, day=EIGHTH)), ((ONE,), dict(respond=each({ONE: 404}), yf=far(), today=NINTH, day=NINTH))]
    grid = runs(monkeypatch, *steps)
    seen, _kind = cut_reads(grid, monkeypatch, names=(ONE, "QQB.US"))
    assert sync.apply_sticky.unread == [TWO_, ONE] and (seen[ONE]["earn"], seen[ONE]["earn_failed"], seen[ONE]["earn_eligible"]) == ("UNKNOWN", True, False)
    if back != "stays away":
        steps.append(((ONE, TWO_), dict(respond=each({ONE: 404, TWO_: 404 if want != "technical" else 503}), yf=far(), today=TODAY, day=TODAY)))
    else:
        steps.append(((ONE,), dict(respond=each({ONE: 404}), yf=far(), today=TODAY, day=TODAY)))
    grid = runs(monkeypatch, *steps)
    names = (ONE, TWO_) if back != "stays away" else (ONE,)
    seen, _kind = cut_reads(grid, monkeypatch, names=names + (("QQB.US",) if len(names) == 1 else ()))
    if want == "technical":
        assert sync.apply_sticky.unread == [TWO_, ONE] and all((seen[n]["earn"], seen[n]["earn_failed"], seen[n]["earn_eligible"]) == ("UNKNOWN", True, False) for n in names), back
    else:
        assert sync.apply_sticky.unread == [] and all((seen[n]["earn"], seen[n]["earn_why"]) == ("CLEAR", "its next report is on 2026-12-22") for n in names), back


@pytest.mark.parametrize("code,want", [("QQA.B.US", "BLOCK"), ("QQA-B.US", "BLOCK"), ("QQA-B", "technical"), ("QQA.B", "technical"), ("QQA..B.US", "technical"), ("QQA---B.US", "technical"),
                                       ("QQA", "technical"), ("QQA.-B.US", "technical"), ("QQA.B.C.US", "technical"), ("QQAB.US", "technical"), ("QQA.BUS", "technical"), ("QQA.B.U", "technical"),
                                       ("QQA.B.USA", "technical"), ("QQX.B.US", "CLEAR"), ("QQA.US", "CLEAR"),
                                       ("QQA.B.L", "CLEAR")])
def test_w3_a_missing_venue_is_not_another_issuer(code, want, monkeypatch):
    """P1-3 of 28a1adda. "Request QQA.B.US, carrying an authenticated 24 December report. The new entry names 12 November. Entry code
    QQA.B.US: BLOCK. QQA-B: technical. QQA.B: CLEAR, BUY - required technical. QQA..B.US: CLEAR, BUY - required technical. QQA---B.US:
    CLEAR, BUY - required technical. The class letter B is being accepted as a venue. Repeated separators also pass the shape check.
    Reject ambiguous truncations of requested securities and malformed class separators before granting the foreign-code exception."
    And, found beside these: the requested code's letters with its signs set otherwise (QQAB.US, QQA.BUS) are as ambiguous, and so is
    a code that stops inside the requested one's venue or goes on after it (QQA.B.U, QQA.B.USA). A whole code
    of another ticker, of the plain ticker without the class, or of another venue is another security's, as before."""
    known = prior_page((ONE, "2026-12-24"), at=EVE)
    entry = earnings({"type": "Earnings", "earnings": [{"code": code, "report_date": "2026-11-12"}]})
    code_, grid, _w = synced(monkeypatch, entry, today=NINTH, calendar=[list(r) for r in known], run_of=ran(known, (ONE,)), main=(ONE,), held_=())
    note = pp.earnings_answer(grid[1][6])
    seen, _kind = cut_reads(grid, monkeypatch, names=(ONE, "QQB.US"))
    got = seen[ONE]
    if want == "technical":
        assert code_ == 0 and note["outcome"] == "malformed" and "the answer holds an entry whose issuer cannot be told" in grid[1][6], code
        assert (got["earn"], got["earn_failed"], got["earn_eligible"]) == ("UNKNOWN", True, False), code
    else:                                                                     # its own report (either spelling of the one that was asked), or a whole code of another security
        assert code_ == 0 and note["outcome"] == ("answered" if want == "BLOCK" else "failed") and got["earn"] == want, code


@pytest.mark.parametrize("name,body", [
    ("22 Dec, then 23 Dec", b'{"type":"Earnings","earnings":{"code":"QQA.US","report_date":"2026-12-22"},"earnings":{"code":"QQA.US","report_date":"2026-12-23"}}'),
    ("23 Dec, then 22 Dec", b'{"type":"Earnings","earnings":{"code":"QQA.US","report_date":"2026-12-23"},"earnings":{"code":"QQA.US","report_date":"2026-12-22"}}'),
    ("a list, then an object", b'{"type":"Earnings","earnings":[{"code":"QQA.US","report_date":"2026-12-22"}],"earnings":{"code":"QQA.US","report_date":"2026-12-23"}}'),
    ("three of them", b'{"earnings":{"code":"QQA.US","report_date":"2026-12-22"},"earnings":{"code":"QQA.US","report_date":"2026-12-23"},"earnings":[]}'),
    ("an empty list, and the entries under the field in another case", b'{"type":"Earnings","earnings":[],"EARNINGS":[{"code":"QQA.US","report_date":"2026-12-22"}]}'),
    ("the list under the field in another case alone", b'{"type":"Earnings","Earnings":[{"code":"QQA.US","report_date":"2026-12-22"}]}')])
def test_w4_duplicate_fields_cannot_manufacture_an_earnings_list(name, body, monkeypatch):
    """P1-4 of 28a1adda. "Start with an authenticated 12 November report. Supply an HTTP 200 response containing two top-level earnings
    fields, each holding a single object rather than a list. Both objects name QQA.US, one dated 22 December and the other 23 December.
    The duplicate-field hook combines them into a list. The reader accepts that newly constructed list as a whole answer, removes 12
    November and gives CLEAR, economic BUY. Both orders reproduce it. Use a distinct marker for contradictory duplicate fields that
    cannot be interpreted as an ordinary provider value. Preserve the earlier known report." The marker is a tuple: no JSON value is.
    Found beside it: a field that is read, written in another case next to the field itself, was passed over - an empty "earnings" beside
    an "EARNINGS" with entries read as a whole, empty answer. It stands in the field's place as a marker too."""
    known = prior_page(("QQA.US", "2026-11-12"), at=EVE)

    async def respond(request):
        if "/calendar/earnings" not in str(request.url.path):
            return httpx.Response(200, json=[], request=request)
        return httpx.Response(200, content=body, headers={"content-type": "application/json"}, request=request)
    code, grid, _w = synced(monkeypatch, respond, today=NINTH, calendar=[list(r) for r in known], run_of=ran(known, ("QQA.US",)), main=("QQA.US",), held_=())
    note = pp.earnings_answer(grid[1][6])
    # (after the review of b3b9da28: the contradiction is no ordinary failure of the request - it is no report, "malformed")
    assert code == 0 and grid[1][:2] == ["QQA.US", "2026-11-12"] and note["outcome"] == "malformed" and "the answer gives its earnings list twice or under another name" in grid[1][6], name
    seen, kind = cut_reads(grid, monkeypatch)
    assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_why"].split(" - ")[0]) == ("BLOCK", "its next report is on 2026-11-12") and kind["QQA.US"] == "PIPELINE", name


def test_w4_the_marker_is_no_list_to_the_last_report_lane_either(monkeypatch):
    """The reports of the last weeks (fetch_last_earnings_map) read the same endpoint. Two "earnings" fields of one object each give that
    lane no entries - with the 404 split and without it: the marker of a field given twice is never walked through as a list."""
    body = b'{"type":"Earnings","earnings":{"code":"QQA.US","report_date":"2026-11-05","actual":1.0,"estimate":0.5},"earnings":{"code":"QQA.US","report_date":"2026-11-06","actual":1.0,"estimate":0.5}}'
    whole = b'{"type":"Earnings","earnings":[{"code":"QQA.US","report_date":"2026-11-05","actual":1.0,"estimate":0.5}]}'

    def answers(content):
        async def respond(request):
            return httpx.Response(200, content=content, headers={"content-type": "application/json"}, request=request)
        return respond
    for split in ("on", "off"):
        monkeypatch.setenv("TFB_CALENDAR_SPLIT_404", split)
        provider(monkeypatch, answers(body))
        assert cp.fetch_last_earnings_sync(["QQA.US"], 21) == {}, split
        provider(monkeypatch, answers(whole))                                 # the control: a list is read as it was
        assert cp.fetch_last_earnings_sync(["QQA.US"], 21)["QQA.US"]["last_earnings_date"] == "2026-11-05", split


def test_w5_two_readable_names_of_one_security_are_one_identity(monkeypatch):
    """P2 of 28a1adda: "With venue batching disabled, requesting both class spellings and receiving one entry whose code is QQA.B.US and
    ticker is QQA-B.US makes the reader discard its 12 November report as contradictory. An empty answer the next morning then permits
    BUY. Canonicalize the two readable identity fields before testing whether they disagree." """
    as_the_workflow_asks(monkeypatch, venues="off")
    names = (ONE, TWO_)
    both = {"code": ONE, "ticker": TWO_, "report_date": "2026-11-12"}
    grid = runs(monkeypatch, (names, dict(respond=each({ONE: both}), today=NINTH, day=NINTH)))
    rows = {r[0]: r for r in grid[1:]}
    assert rows[ONE][1] == rows[TWO_][1] == "2026-11-12" and all(pp.earnings_answer(rows[n][6])["outcome"] == "answered" for n in names)
    grid = runs(monkeypatch, (names, dict(respond=each({ONE: both}), today=NINTH, day=NINTH)), (names, dict(respond=each({}), today=TODAY, day=TODAY)))
    seen, kind = cut_reads(grid, monkeypatch, names=names)                    # an empty answer the next morning: the 12th is still known
    assert all(seen[n]["earn"] == "BLOCK" for n in names) and "PICK" not in kind.values()
    assert cp._earnings_read({"earnings": [both]}, [ONE, TWO_], TODAY) == {ONE: ("answered", "", "2026-11-12"), TWO_: ("answered", "", "2026-11-12")}
    assert cp._earnings_read({"earnings": [both]}, [ONE], TODAY) == {ONE: ("answered", "", "2026-11-12")}                    # one of them asked: its own report, under both of its spellings
    two = cp._earnings_read({"earnings": [dict(both, ticker="QQAB.US")]}, [ONE, "QQAB.US"], TODAY)                          # two securities are still two
    assert two == {ONE: ("malformed", "the answer holds an entry whose names are of two codes", ""), "QQAB.US": ("malformed", "the answer holds an entry whose names are of two codes", "")}


def test_w6_the_size_of_the_unread_list_is_said(monkeypatch, capsys):
    """Ruling 3 on 28a1adda: "Unread list without expiry: agree. Monitor its serialized size and preserve it on capacity failure." The run
    says the size on every run, and loudly from UNREAD_WARN; where the record is short of room, the copy of the dates is what goes."""
    bad = earnings({"type": "Earnings", "earnings": [{"code": "QQA.US", "report_date": "2026-11-12x"}]})
    code, grid, _w = synced(monkeypatch, bad, capsys, today=NINTH, main=("QQA.US",), held_=())
    said = capsys.readouterr().err
    assert code == 0 and 'reports that were not read: 1 security(ies) stay unread until their report is read anew (10 characters of the run\'s record)' in said and "WARN: the list" not in said
    monkeypatch.setattr(sync, "UNREAD_WARN", 5)
    code, grid, _w = synced(monkeypatch, bad, capsys, today=NINTH, main=("QQA.US",), held_=())
    assert "WARN: the list of unread securities takes 10 characters of the run's record" in capsys.readouterr().err
    page = [list(sync.HEADERS)] + [["Q%04d.US" % n, "2026-12-28", 48, "", "", OLD, "s [earnings: answered at %s]" % OLD] for n in range(1500)]
    left = pp.producer_record("calendar_sync", {"TFB_CALENDAR_ENABLED": "1"}, ROOT, NOW, page, sync.harvest_record([("Top_10_Investments", 1500)], ["QQA.US"], OLD, True, page[1:], ["QQA.US"]))
    kept = pp.read_producer(left, "calendar_sync")["harvest"]
    assert kept["dates"] is None and kept["unread"] == ["QQA.US"]              # the copy did not fit; the unread securities are still named
    big = {"harvest": {"at": OLD, "pages": {}, "symbols": 0, "keys": "ab" * 32, "reports": True, "dates": {"Q%04d.US" % n: ["2026-12-28", OLD, 0, ""] for n in range(1300)}, "sources": ["s"],
                       "unread": ["QQA.US"]}}                                 # a copy that fits by itself and not beside the rest of the record: the same
    kept = pp.read_producer(pp.producer_record("calendar_sync", {"TFB_CALENDAR_ENABLED": "1", "TFB_PAD": "x" * 9000}, ROOT, NOW, page[:2], big), "calendar_sync")["harvest"]
    assert kept["dates"] is None and kept["unread"] == ["QQA.US"]
    # ... "and preserve it on capacity failure": a record that is too long even without the copy cannot name the unread securities. The
    # run that would leave it publishes NOTHING - the tab and the record of the run before stay a pair, and that record keeps its list
    was = prior_page(("QQA.US", "2026-12-24"), at=EVE)
    last = ran(was, ("QQA.US",), unread=["QQZ.US"])
    monkeypatch.setattr(pp, "RECORD_MAX", 400)                                # the cell is short of room for any record
    assert sync.record_room(list(sync.HEADERS), was[1:], sync.harvest_record([("Top_10_Investments", 1)], ["QQA.US"], OLD, True, was[1:], ["QQA.US"])) == "the record of calendar_sync is longer than its cell"
    code, grid, writes = synced(monkeypatch, bad, capsys, today=NINTH, calendar=[list(r) for r in was], run_of=last, main=("QQA.US",), held_=())
    said = capsys.readouterr().err
    assert code == 2 and not writes and grid == [list(r) for r in was] and "ERROR: the run's record cannot hold the 2 security(ies) whose report was not read" in said
    assert pp.read_producer(last, "calendar_sync")["harvest"]["unread"] == ["QQZ.US"]      # the last run's record, as it was
    monkeypatch.setattr(pp, "RECORD_MAX", 49000)
    code, grid, writes = synced(monkeypatch, bad, capsys, today=NINTH, calendar=[list(r) for r in was], run_of=last, main=("QQA.US",), held_=())
    assert code == 0 and writes and sync.apply_sticky.unread == ["QQA.US", "QQZ.US"]      # with room, the run goes on and names both
    assert sync.record_room([], [], {"harvest": object()}) == ""              # what is not a matter of room is not this check's


# ----------------------------------------------------------------------------------------------------------------------------------- #
# After ChatGPT's review of b3b9da28 (the ninth): "All four previous P1 cases and the P2 now pass. I reproduced three remaining
# decision-changing defects." A contradiction that the decoder detects is no ordinary failure; an identity that was marked keeps the
# doubt of its request; and the symbols of the pages that are one request are bound to that request's answer.
# ----------------------------------------------------------------------------------------------------------------------------------- #
NEAR = '{"code":"QQA.US","report_date":"2026-11-12"}'                          # the newly reported near date


def raw(body):
    """The provider answering every earnings request with these very bytes."""
    async def respond(request):
        if "/calendar/earnings" not in str(request.url.path):
            return httpx.Response(200, json=[], request=request)
        return httpx.Response(200, content=body if isinstance(body, bytes) else body.encode(), headers={"content-type": "application/json"}, request=request)
    return respond


@pytest.mark.parametrize("name,body,outcome,want", [
    ("one ordinary earnings list", '{"type":"Earnings","earnings":[%s]}' % NEAR, "answered", "BLOCK"),
    ("that list followed by an empty earnings field", '{"type":"Earnings","earnings":[%s],"earnings":[]}' % NEAR, "malformed", "BLOCK"),
    ("an empty field followed by that list", '{"type":"Earnings","earnings":[],"earnings":[%s]}' % NEAR, "malformed", "BLOCK"),
    ("an empty earnings field and the report under EARNINGS", '{"type":"Earnings","earnings":[],"EARNINGS":[%s]}' % NEAR, "malformed", "BLOCK"),
    ("the report under Earnings alone", '{"type":"Earnings","Earnings":[%s]}' % NEAR, "malformed", "BLOCK"),
    ("the report as one object, beside an empty list", '{"type":"Earnings","earnings":[],"earnings":%s}' % NEAR, "malformed", "BLOCK"),
    ("a contradiction in which no day can be read", '{"type":"Earnings","earnings":[],"earnings":{"x":1}}', "malformed", "technical"),
    ("the symbols that it echoes, twice", '{"type":"Earnings","symbols":"QQA.US","symbols":"QQB.US","earnings":[]}', "malformed", "technical")])
def test_x1_a_contradictory_earnings_list_authorizes_nothing(name, body, outcome, want, monkeypatch):
    """P1-1 of b3b9da28. "Start with QQA.US having an authenticated 24 December report. The next answer contains a 12 November report. The
    cut is 10 November. One ordinary earnings list: BLOCK. That list followed by an empty earnings field: CLEAR, BUY - required no
    clearance. Empty field followed by that list: CLEAR, BUY. Empty earnings field and the report under EARNINGS: CLEAR, BUY. Report under
    Earnings alone: CLEAR, BUY. The tuple prevents the decoder from manufacturing a valid list. However, the reader classifies the detected
    contradiction as an ordinary failed request, allowing the previous distant date to clear. Classify a detected contradictory or
    incorrectly named earnings field as malformed. Preserve unambiguously readable adverse dates for blocking. Otherwise require a
    technical decision." """
    known = prior_page(("QQA.US", "2026-12-24"), at=EVE)
    code, grid, _w = synced(monkeypatch, raw(body), today=NINTH, calendar=[list(r) for r in known], run_of=ran(known, ("QQA.US",)), main=("QQA.US",), held_=())
    note = pp.earnings_answer(grid[1][6])
    seen, kind = cut_reads(grid, monkeypatch)
    got = seen["QQA.US"]
    assert code == 0 and note["outcome"] == outcome and kind["QQA.US"] != "PICK", name
    if want == "BLOCK":                                                       # the adverse day is read, and stands before the 24th
        assert grid[1][1] == "2026-11-12" and (got["earn"], got["earn_why"].split(" - ")[0]) == ("BLOCK", "its next report is on 2026-11-12"), name
    else:                                                                     # nothing to read: the 24th that was known clears nothing either
        assert grid[1][1] == "2026-12-24" and (got["earn"], got["earn_failed"], got["earn_eligible"]) == ("UNKNOWN", True, False), name
    if outcome == "malformed" and want == "BLOCK":                            # ... and the day outlives the next morning's honest, empty answer
        grid = runs(monkeypatch, (("QQA.US",), dict(respond=raw(body), today=EIGHTH, day=EIGHTH)), (("QQA.US",), dict(respond=entries(), today=NINTH, day=NINTH)))
        seen, kind = cut_reads(grid, monkeypatch)
        assert grid[1][1] == "2026-11-12" and seen["QQA.US"]["earn"] == "BLOCK" and kind["QQA.US"] != "PICK", name


@pytest.mark.parametrize("name,more", [
    ("ticker naming QQA", '"ticker":"QQA.US"'),
    ("Ticker naming QQA", '"Ticker":"QQA.US"'),
    ("ticker given twice, naming QQA and QQB", '"ticker":"QQA.US","ticker":"QQB.US"'),
    ("the same duplicate reversed", '"ticker":"QQB.US","ticker":"QQA.US"'),
    ("symbol under another case, naming QQA", '"SYMBOL":"QQA.US"'),
    ("a bare ticker that is cut from the other requested code", '"ticker":"QQA"')])
def test_x2_a_contradictory_identity_keeps_the_doubt_of_its_request(name, more, monkeypatch):
    """P1-2 of b3b9da28. "Both QQA.US and QQB.US are requested. QQA has an authenticated 24 December report. One new report dated 12
    November names QQB in its code. Additional identity field - ticker naming QQA: technical. Ticker naming QQA: CLEAR, BUY. ticker given
    twice, naming QQA and QQB: CLEAR, BUY. Same duplicate reversed: CLEAR, BUY. The reader discards the marked field and attributes the
    malformed reading only to the remaining readable issuer. A contradictory identity marker must preserve the ambiguity of the affected
    request." """
    known = prior_page(("QQA.US", "2026-12-24"), ("QQB.US", ""), at=EVE)
    body = '{"type":"Earnings","earnings":[{"code":"QQB.US",%s,"report_date":"2026-11-12"}]}' % more
    code, grid, _w = synced(monkeypatch, raw(body), today=NINTH, calendar=[list(r) for r in known], run_of=ran(known, ("QQA.US", "QQB.US")), main=("QQA.US", "QQB.US"), held_=())
    rows = {r[0]: r for r in grid[1:]}
    seen, kind = cut_reads(grid, monkeypatch)
    assert code == 0 and rows["QQA.US"][1] == "2026-12-24" and all(pp.earnings_answer(rows[n][6])["outcome"] == "malformed" for n in ("QQA.US", "QQB.US")), name
    assert all((seen[n]["earn"], seen[n]["earn_failed"], seen[n]["earn_eligible"]) == ("UNKNOWN", True, False) and kind[n] != "PICK" for n in ("QQA.US", "QQB.US")), name


@pytest.mark.parametrize("name,more", [("a ticker that is a dash", '"ticker":"-"'), ("a ticker that is #N/A", '"ticker":"#N/A"'), ("a ticker that is null", '"ticker":null'),
                                       ("a ticker that is blank", '"ticker":" "'), ("N/A in the symbol", '"symbol":"N/A"'), ("the code's own ticker without its venue", '"ticker":"QQA"')])
def test_x2_a_placeholder_beside_a_readable_code_is_a_missing_value(name, more, monkeypatch):
    """P1-2 of b3b9da28, the related case: "a readable QQA.US code beside a ticker containing - or #N/A. The 12 November date disappears,
    and an honest empty answer the next morning permits BUY. Null and blank tickers correctly preserve the block. Treat explicit
    missing-value placeholders consistently." The issuer is not in doubt: the report is QQA's, it is malformed, and its day is read."""
    body = '{"type":"Earnings","earnings":[{"code":"QQA.US",%s,"report_date":"2026-11-12"}]}' % more
    code, grid, _w = synced(monkeypatch, raw(body), today=NINTH, main=("QQA.US",), held_=())
    note = pp.earnings_answer(grid[1][6])
    assert code == 0 and grid[1][1] == "2026-11-12" and note["outcome"] == "malformed" and "the answer holds an entry with a name that is no name" in grid[1][6], name
    grid = runs(monkeypatch, (("QQA.US",), dict(respond=raw(body), today=EIGHTH, day=EIGHTH)), (("QQA.US",), dict(respond=entries(), today=NINTH, day=NINTH)))
    seen, kind = cut_reads(grid, monkeypatch)                                 # the next morning's honest, empty answer reads the report anew - and the 12th is still known
    assert grid[1][1] == "2026-11-12" and (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_why"].split(" - ")[0]) == ("BLOCK", "its next report is on 2026-11-12") and kind["QQA.US"] != "PICK", name


def test_x2_a_missing_value_is_the_same_wherever_it_stands():
    """ "Treat explicit missing-value placeholders consistently": a null, a blank, a dash and #N/A are one thing - beside the readable code
    of a requested name (the entry is its own, malformed, the day read), beside the whole code of a security that was not asked (the
    answer is another request's, as it was with a null), and alone (the entry is nobody's)."""
    def read(more, code="QQA.US"):
        body = '{"earnings":[{"code":"%s"%s,"report_date":"2026-11-12"}]}' % (code, more)
        return cp._earnings_read(__import__("json").loads(body), ["QQA.US"], TODAY)["QQA.US"]
    for missing in (',"ticker":null', ',"ticker":""', ',"ticker":"-"', ',"ticker":"#N/A"', ',"symbol":"n/a"', ',"ticker":"--"'):
        assert read(missing) == ("malformed", "the answer holds an entry with a name that is no name", "2026-11-12"), missing
        assert read(missing, "QQX.US")[0] == "failed", missing                 # another security's whole code: the request has failed - with a null as with a dash
    assert read(',"ticker":"QQA"', "QQX.US") == ("malformed", "the answer holds an entry whose names are of two codes", "")      # ... but not beside a text that is cut from the requested code
    for alone in ("-", "#N/A", "QQA"):
        assert read("", alone) == ("malformed", "the answer holds an entry whose issuer cannot be told", ""), alone


@pytest.mark.parametrize("first,second,code_", [("QQA.B", "QQA.B.US", "QQA.B.US"), ("QQA.B.US", "QQA.B", "QQA.B.US"), ("QQA", "QQA.US", "QQA.US"), ("QQA.US", "QQA", "QQA.US"),
                                                ("QQA-B", "QQA-B.US", "QQA-B.US"), ("QQA-B.US", "QQA-B", "QQA-B.US"), ("QQV.L", "QQV.LSE", "QQV.LSE"), ("QQV.LSE", "QQV.L", "QQV.LSE")])
def test_x3_the_order_of_the_harvest_decides_nothing(first, second, code_, monkeypatch):
    """P1-3 of b3b9da28. "Both QQA.B and QQA.B.US normalize to the same provider request. The primary reports 12 November, and Yahoo
    reports 22 December. QQA.B first, QQA.B.US second: QQA.B.US at the cut CLEAR, economic BUY. QQA.B.US first, QQA.B second: BLOCK,
    economic NO BUY. The provider retains the first original symbol for the normalized request. The other spelling loses the primary's
    evidence. Bind every harvested spelling that maps to the same provider code to its adverse evidence, or refuse an ambiguous mapping."
    Every symbol of the pages that the same request is made for has that request's answer, and the run holds them as one security."""
    as_the_workflow_asks(monkeypatch)
    names = (first, second)
    assert cp.request_code(first) == cp.request_code(second) == code_ and sync.class_key(first) == sync.class_key(second)
    code, grid, _w = synced(monkeypatch, each({code_: "2026-11-12"}), yf=Yahoo({"Earnings Date": [D(2026, 12, 22)]}), today=NINTH, main=names, held_=())
    rows = {r[0]: r for r in grid[1:]}
    assert code == 0 and all(rows[n][1] == "2026-11-12" and pp.earnings_answer(rows[n][6])["outcome"] == "answered" and "yahoo" not in rows[n][6].lower() for n in names), names
    seen, kind = cut_reads(grid, monkeypatch, names=names)
    assert all((seen[n]["earn"], seen[n]["earn_why"]) == ("BLOCK", "its next report is on 2026-11-12") for n in names) and "PICK" not in kind.values(), names
    # the provider's own word: one request, and each symbol that it is made for is answered by it
    provider(monkeypatch, each({code_: ["2026-11-12", "2026-12-24"]}), today=NINTH)
    dates, asked = asyncio.run(cp.fetch_earnings_report(list(names), today=NINTH))
    assert dates == {first: "2026-11-12", second: "2026-11-12"} and asked[first] == asked[second] == {"outcome": "answered", "why": "", "then": ["2026-12-24"]}, names
    # ... and what the run knows of the security is not held apart by the spelling: unread under one, still unread under the other
    grid = runs(monkeypatch, ((first,), dict(respond=each({code_: "2026-11-12x"}), today=EIGHTH, day=EIGHTH)),
                ((second,), dict(respond=each({code_: 503}), yf=Yahoo({"Earnings Date": [D(2026, 12, 22)]}), today=NINTH, day=NINTH)))
    seen, _kind = cut_reads(grid, monkeypatch, names=(second, "QQB.US"))
    assert (seen[second]["earn"], seen[second]["earn_failed"], seen[second]["earn_eligible"]) == ("UNKNOWN", True, False), names


@pytest.mark.parametrize("name", ["QQA", "QQA-B"])
def test_x3_a_name_without_a_venue_is_not_forgotten_overnight(name, monkeypatch, capsys):
    """Found with the model while building P1-3 of b3b9da28. A name of the plan's qualified table is asked about whatever its shape: QQA is
    asked as QQA.US, QQA-B as QQA.B.US. The next run read the prior tab with the ticker-shape guard and purged that name's row as junk -
    the run forgot overnight a report that it had read. Known 12 November; the next day an outage, and Yahoo names 22 December: the name
    cleared on the 22nd and was bought. A row of a name that the run asks about, or whose days its last run's record holds, is no junk."""
    as_the_workflow_asks(monkeypatch)
    code_ = cp.request_code(name)
    far, down = (lambda: Yahoo({"Earnings Date": [D(2026, 12, 22)]})), each({code_: 503})
    grid = runs(monkeypatch, ((name,), dict(respond=each({code_: "2026-11-12"}), today=EIGHTH, day=EIGHTH)), ((name,), dict(respond=down, yf=far(), today=NINTH, day=NINTH)))
    seen, kind = cut_reads(grid, monkeypatch, names=(name, "QQB.US"))
    assert {r[0]: r for r in grid[1:]}[name][1] == "2026-11-12" and (seen[name]["earn"], seen[name]["earn_why"].split(" - ")[0]) == ("BLOCK", "its next report is on 2026-11-12") and kind[name] != "PICK"
    # ... also when the name was on no page for a run: its days are in the last run's record
    grid = runs(monkeypatch, ((name,), dict(respond=each({code_: "2026-11-12"}), today=EIGHTH, day=EIGHTH)), (("QQH.US",), dict(respond=each({}), today=NINTH, day=NINTH)),
                ((name,), dict(respond=down, yf=far(), today=TODAY, day=TODAY)))
    seen, kind = cut_reads(grid, monkeypatch, names=(name, "QQB.US"))
    assert (seen[name]["earn"], seen[name]["earn_why"].split(" - ")[0]) == ("BLOCK", "its next report is on 2026-11-12") and kind[name] != "PICK"
    # the pieces: the guard still purges what no run asked about
    tab = [list(sync.HEADERS), [name, "2026-11-12", 3, "", "", OLD, "s"], ["FORECAST", "2026-11-12", 3, "", "", OLD, "s"]]
    assert sorted(sync.parse_prior(tab, [name])) == [name] and sync.parse_prior.junk_purged == 1 and sync.parse_prior(tab) == {} and sync.parse_prior.junk_purged == 2


def test_x4_a_row_kept_for_its_dividend_is_no_spelling_that_was_asked(monkeypatch):
    """P2 of b3b9da28: "Unrelated dividends affect unread membership. A spelling that disappeared before the report became unread can remain
    solely because it has a future dividend. Its presence then prevents fallback resolution. I reproduced CLEAR without that dividend and
    technical with it. Track applicable spellings independently of dividend-driven row retention." The run's own list - the spellings
    that stood on the pages unread - is the list; a row speaks only where no record names any."""
    as_the_workflow_asks(monkeypatch)
    far = lambda: Yahoo({"Earnings Date": [D(2026, 12, 22)]})  # noqa: E731
    for dividend in (True, False):
        known = prior_page((TWO_, ""), at=OLD)
        if dividend:
            known[1][3], known[1][4] = "2026-12-01", 23                       # QQA-B.US left the pages; its row stays for its ex-dividend day
        grid = runs(monkeypatch, ((ONE,), dict(respond=each({ONE: "2026-11-12x"}), today=EIGHTH, day=EIGHTH, calendar=[list(r) for r in known], run_of=ran(known, (TWO_,)))),
                    ((ONE,), dict(respond=each({ONE: 404}), yf=far(), today=NINTH, day=NINTH)))
        seen, _kind = cut_reads(grid, monkeypatch, names=(ONE, "QQB.US"))
        assert sync.apply_sticky.unread == [] and (seen[ONE]["earn"], seen[ONE]["earn_why"]) == ("CLEAR", "its next report is on 2026-12-22"), dividend
    # the pieces
    prior = {ONE: {"e": None, "unread": True}, TWO_: {"x": "2026-12-01", "unread": True}}
    by_yahoo = {ONE: {"outcome": "answered", "supplier": "yahoo", "primary": {"outcome": "rejected"}}}
    sync.apply_sticky([ONE], {ONE: {"next_earnings_date": "2026-12-22"}}, prior, by_yahoo, True, [ONE])
    assert sync.apply_sticky.unread == []                                     # the record names QQA.B.US alone: the row of QQA-B.US adds nothing
    sync.apply_sticky([ONE], {ONE: {"next_earnings_date": "2026-12-22"}}, prior, by_yahoo, True, None)
    assert sync.apply_sticky.unread == [TWO_, ONE]                            # no record names any: the rows are all that is known
    page = [[ONE, "", "", "", "", OLD, "s [earnings: malformed at %s - x]" % OLD], [TWO_, "", "", "2026-12-01", 23, OLD, "s [earnings: malformed at %s - x]" % OLD]]
    assert sync.kept_dates(page, [ONE])["unread"] == [ONE] and "unread" not in sync.kept_dates(page, []) and sync.kept_dates(page)["unread"] == [TWO_, ONE]


def test_x5_a_translated_alias_of_another_batch_is_no_requested_code_here():
    """P2 of b3b9da28: "The shape check examines translated aliases from other batches. Adding QQV.L to a separate venue batch can change
    QQA.US from CLEAR to technical. Restrict the comparison to aliases belonging to the current request." """
    foreign = [{"code": "QQV.LSE", "report_date": "2026-11-12"}]
    assert cp._earnings_read(foreign, ["QQA.US"], TODAY, {"QQV.L": "QQV.LSE"}) == cp._earnings_read(foreign, ["QQA.US"], TODAY) == {"QQA.US": ("failed", "the answer holds a code that was not asked", "")}
    assert cp._earnings_read([{"code": "QQV.L", "report_date": "2026-11-12"}], ["QQV.LSE"], TODAY, {"QQV.L": "QQV.LSE"}) == {"QQV.LSE": ("answered", "", "2026-11-12")}      # its own request: as it was
    assert cp._earnings_read([{"code": "QQV", "report_date": "2026-11-12"}], ["QQV.LSE"], TODAY, {"QQV.L": "QQV.LSE"})["QQV.LSE"][0] == "malformed"      # ... and cut short: nobody's


# ----------------------------------------------------------------------------------------------------------------------------------- #
# After ChatGPT's review of d8e850a2 (the tenth): "The previous three P1 cases and both P2 cases are corrected on their original inputs.
# The five below are additional cases where the system permits an economic BUY despite a known earnings report two days away. All cases
# use a 10 November 2026 cut, with a known report on 12 November. Each must retain the adverse date and produce BLOCK / NO BUY."
# ----------------------------------------------------------------------------------------------------------------------------------- #
OWN = {"code": "QQA.US", "ticker": "QQA", "report_date": "2026-11-12"}      # the readable code beside its own ticker


@pytest.mark.parametrize("names,chunk", [(("QQA.US", "QQB.US"), "50"), (("QQB.US", "QQA.US"), "50"), (("QQA.US", "QQAB.US"), "1"), (("QQAB.US", "QQA.US"), "1"),
                                         (("QQA.US", "QQAB.US"), "50"), (("QQAB.US", "QQA.US"), "50")])
def test_y1_the_codes_own_ticker_is_told_before_a_prefix(names, chunk, monkeypatch):
    """P1-1 of d8e850a2. "QQA.US and QQAB.US in one batch. Entry has code=QQA.US, ticker=QQA. Next morning's answer is empty: UNKNOWN, then
    BUY. QQA is its own exact ticker and a prefix of QQAB. The second fact incorrectly overrules the first. QQA.US + QQB.US: BLOCK.
    QQA.US + QQAB.US, separate requests: BLOCK. QQA.US + QQAB.US, same request: BUY. Resolve an exact ticker corresponding to the readable
    full code before testing weaker prefix relationships. Genuine conflicting identities remain unresolved." In both harvest orders."""
    monkeypatch.setenv("TFB_CALENDAR_EARNINGS_CHUNK", chunk)                  # "1": each code in a request of its own
    grid = runs(monkeypatch, (names, dict(respond=each({"QQA.US": OWN}), today=EIGHTH, day=EIGHTH)), (names, dict(respond=each({}), today=NINTH, day=NINTH)))
    rows = {r[0]: r for r in grid[1:]}
    seen, kind = cut_reads(grid, monkeypatch, names=names)
    assert rows["QQA.US"][1] == "2026-11-12" and (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_why"].split(" - ")[0]) == ("BLOCK", "its next report is on 2026-11-12") and kind["QQA.US"] != "PICK", (names, chunk)
    other = [n for n in names if n != "QQA.US"][0]
    assert rows[other][1] == "" and seen[other]["earn"] != "BLOCK", (names, chunk)      # ... and it is nobody else's
    # the pieces: the own ticker first, in every spelling of a class - and a genuine conflict stays one
    read = lambda item, batch: cp._earnings_read({"earnings": [item]}, batch, TODAY)  # noqa: E731
    assert read(OWN, ["QQA.US", "QQAB.US"])["QQA.US"] == ("malformed", "the answer holds an entry with a name that is no name", "2026-11-12")
    assert read(dict(OWN, code="QQA.B.US", ticker="QQA-B"), ["QQA.B.US", "QQA.BX.US"])["QQA.B.US"][2] == "2026-11-12"
    assert read(dict(OWN, ticker="QQAB"), ["QQA.US", "QQAB.US"]) == {n: ("malformed", "the answer holds an entry whose names are of two codes", "") for n in ("QQA.US", "QQAB.US")}
    assert read(dict(OWN, ticker="QQ"), ["QQA.US", "QQAB.US"])["QQA.US"] == ("malformed", "the answer holds an entry whose names are of two codes", "")      # cut from both: of two
    assert read(dict(OWN, ticker="XYZ"), ["QQA.US"])["QQA.US"] == ("malformed", "the answer holds an entry whose issuer cannot be told", "")      # ruling 1: no placeholder, not its own ticker


@pytest.mark.parametrize("name,more,batch,keeps", [
    ("Ticker naming the same security", '"code":"QQA.US","Ticker":"QQA.US"', ("QQA.US",), True),
    ("the code given twice, the same security in its two spellings", '"code":"QQA.B.US","code":"QQA-B.US"', ("QQA.B.US",), True),
    ("... with both spellings asked", '"code":"QQA.B.US","code":"QQA-B.US"', ("QQA.B.US", "QQA-B.US"), True),
    ("the code under Code alone", '"Code":"QQA.US"', ("QQA.US",), True),
    ("ticker given twice, the code and its own ticker", '"code":"QQA.US","ticker":"QQA.US","ticker":"QQA"', ("QQA.US",), True),
    ("Ticker naming the other requested name", '"code":"QQA.US","Ticker":"QQB.US"', ("QQA.US", "QQB.US"), False),
    ("the code given twice, of two securities", '"code":"QQA.US","code":"QQB.US"', ("QQA.US", "QQB.US"), False)])
def test_y2_an_identity_marker_that_agrees_keeps_the_day(name, more, batch, keeps, monkeypatch):
    """P1-2 of d8e850a2. "code=QQA.US, Ticker=QQA.US, both naming the same security. Next morning's answer is empty: UNKNOWN, then BUY. This
    is a regression against b3b9da28, which retained the adverse date in the matching Ticker case. I am refining my previous ruling. Keep
    the malformed classification, but inspect the marker's contents for adverse evidence. When every readable identity resolves to one
    requested security, retain its date for blocking. Conflicting identities still give the date to nobody. Include duplicate code values
    of QQA.B.US and QQA-B.US as a same-security control." """
    body = '{"type":"Earnings","earnings":[{%s,"report_date":"2026-11-12"}]}' % more
    grid = runs(monkeypatch, (batch, dict(respond=raw(body), today=EIGHTH, day=EIGHTH)))
    rows = {r[0]: r for r in grid[1:]}
    assert all(pp.earnings_answer(rows[n][6])["outcome"] == "malformed" for n in batch), name
    grid = runs(monkeypatch, (batch, dict(respond=raw(body), today=EIGHTH, day=EIGHTH)), (batch, dict(respond=entries(), today=NINTH, day=NINTH)))
    rows = {r[0]: r for r in grid[1:]}
    seen, kind = cut_reads(grid, monkeypatch, names=batch if len(batch) > 1 else batch + ("QQH.US",))
    if keeps:                                                                 # the next morning's honest, empty answer: the 12th is still known
        assert all(rows[n][1] == "2026-11-12" and seen[n]["earn"] == "BLOCK" and kind[n] != "PICK" for n in batch), name
    else:                                                                     # of two securities: the day is nobody's, and the provider's whole answer is the next word
        assert all(rows[n][1] == "" for n in batch), name


@pytest.mark.parametrize("name,body,outcome,want", [
    ("a single earnings object", '{"type":"Earnings","earnings":{"code":"QQA.US","report_date":"2026-11-12"}}', "malformed", "BLOCK"),
    ("... wrapped in a list", '{"type":"Earnings","earnings":[{"code":"QQA.US","report_date":"2026-11-12"}]}', "answered", "BLOCK"),
    ("... that names its code and gives no date", '{"type":"Earnings","earnings":{"code":"QQA.US"}}', "malformed", "technical"),
    ("... that is dated and names nobody", '{"type":"Earnings","earnings":{"report_date":"2026-11-12"}}', "malformed", "technical"),
    ("the answer itself is the one report", '{"code":"QQA.US","report_date":"2026-11-12"}', "malformed", "BLOCK"),
    ("the reports under their codes", '{"type":"Earnings","earnings":{"QQA.US":{"report_date":"2026-11-12"}}}', "malformed", "BLOCK"),
    ("... each a list", '{"type":"Earnings","earnings":{"QQA.US":[{"report_date":"2026-11-12"}]}}', "malformed", "BLOCK"),
    ("the list under a key of the object", '{"type":"Earnings","earnings":{"data":[{"code":"QQA.US","report_date":"2026-11-12"}]}}', "malformed", "BLOCK"),
    ("the list under another key of the answer", '{"type":"Earnings","data":[{"code":"QQA.US","report_date":"2026-11-12"}]}', "malformed", "BLOCK"),
    ("a list in the list", '{"type":"Earnings","earnings":[[{"code":"QQA.US","report_date":"2026-11-12"}]]}', "malformed", "BLOCK"),
    ("an object around the report in the list", '{"type":"Earnings","earnings":[{"data":{"code":"QQA.US","report_date":"2026-11-12"}}]}', "malformed", "BLOCK"),
    ("a report under a key that is no code", '{"type":"Earnings","earnings":{"first":{"report_date":"2026-11-12"}}}', "malformed", "technical"),
    # ... beside a list that IS there, and inside an entry of it
    ("an empty list, and the report under another key", '{"type":"Earnings","earnings":[],"data":[{"code":"QQA.US","report_date":"2026-11-12"}]}', "malformed", "BLOCK"),
    ("an empty list, and the report under its code beside it", '{"type":"Earnings","earnings":[],"QQA.US":{"report_date":"2026-11-12"}}', "malformed", "BLOCK"),
    ("a far date in the list, and the near report under another key", '{"type":"Earnings","earnings":[{"code":"QQA.US","report_date":"2026-12-24"}],"data":[{"code":"QQA.US","report_date":"2026-11-12"}]}', "malformed", "BLOCK"),
    ("an entry with a far date that holds the near report inside itself", '{"type":"Earnings","earnings":[{"code":"QQA.US","report_date":"2026-12-24","next":{"code":"QQA.US","report_date":"2026-11-12"}}]}', "malformed", "BLOCK"),
    ("a report date that stands in a list", '{"type":"Earnings","earnings":[{"code":"QQA.US","report_date":["2026-11-12"]}]}', "malformed", "BLOCK"),
    ("a report date that stands in an object", '{"type":"Earnings","earnings":[{"code":"QQA.US","report_date":{"date":"2026-11-12","time":"before the open"}}]}', "malformed", "BLOCK"),
    ("a report date in a list that holds no date", '{"type":"Earnings","earnings":[{"code":"QQA.US","report_date":["soon"]}]}', "malformed", "technical"),
    ("an honest answer with its usual fields beside the list", '{"type":"Earnings","description":"synthetic","from":"2026-11-09","to":"2026-11-23","symbols":"QQA.US","earnings":[{"code":"QQA.US","report_date":"2026-11-12","date":"2026-09-30","before_after_market":null,"currency":"USD","actual":null,"estimate":1.5,"difference":0,"percent":null}]}', "answered", "BLOCK"),
    ("a report under another name's code", '{"type":"Earnings","earnings":{"QQX.US":{"report_date":"2026-11-12"}}}', "malformed", "technical"),      # the shape is wrong whoever it names
    ("an error's words as the whole answer", '{"code":"unauthorized","message":"synthetic"}', "failed", "CLEAR"),
    ("an error's words where the list should stand", '{"type":"Earnings","earnings":{"error":"synthetic limit"}}', "failed", "CLEAR"),
    ("... with a number under code", '{"type":"Earnings","earnings":{"code":429,"message":"synthetic limit"}}', "failed", "CLEAR"),
    ("a null where the list should stand", '{"type":"Earnings","earnings":null}', "failed", "CLEAR"),
    ("a word where the list should stand", '{"type":"Earnings","earnings":"none"}', "failed", "CLEAR")])
def test_y3_one_report_where_the_list_should_stand_is_read(name, body, outcome, want, monkeypatch):
    """P1-3 of d8e850a2. "Authenticated 24 December date, followed by a single earnings object containing the 12 November report instead of
    a list: CLEAR, then BUY. Changing earnings to Earnings, duplicating the field beside an empty list, or wrapping the object in a list all
    produce BLOCK. An identifiable report object in the wrong container should be malformed, with its readable adverse date preserved.
    Ordinary transport failures retain their existing treatment." """
    known = prior_page(("QQA.US", "2026-12-24"), at=EVE)
    code, grid, _w = synced(monkeypatch, raw(body), today=NINTH, calendar=[list(r) for r in known], run_of=ran(known, ("QQA.US",)), main=("QQA.US",), held_=())
    note = pp.earnings_answer(grid[1][6])
    seen, kind = cut_reads(grid, monkeypatch)
    got = seen["QQA.US"]
    assert code == 0 and note["outcome"] == outcome, name
    if want == "BLOCK":
        assert grid[1][1] == "2026-11-12" and (got["earn"], got["earn_why"].split(" - ")[0]) == ("BLOCK", "its next report is on 2026-11-12") and kind["QQA.US"] != "PICK", name
    elif want == "technical":
        assert grid[1][1] == "2026-12-24" and (got["earn"], got["earn_failed"], got["earn_eligible"]) == ("UNKNOWN", True, False), name
    else:                                                                     # an ordinary failure of the request: what was known stands for its time, as before
        assert grid[1][1] == "2026-12-24" and "not an earnings list" in grid[1][6] and got["earn"] == "CLEAR", name


@pytest.mark.parametrize("others,absent", [(3, False), (880, False), (880, True), (3, True)])
def test_y4_an_authenticated_page_keeps_its_reports_without_the_copy(others, absent, monkeypatch, capsys):
    """P1-4 of d8e850a2. "881 dated calendar rows, including QQA. Following run asks QQA.US, primary returns 503, Yahoo names 22 December:
    CLEAR, then BUY. QQA plus three dated names: BLOCK. QQA plus 880 dated names: BUY. Both publications succeeded. The previous tab was
    untouched and matched its digest. The larger record omitted its optional date copy, and the ticker guard subsequently discarded QQA.
    An authenticated producer page must preserve its known reports independently of whether its optional recovery copy fits. Also cover
    an intervening day on which the name is absent." The 40,000-letter limit is not changed."""
    known = prior_page(("QQA", "2026-11-12"), *[("Q%04d.US" % n, "2026-12-28") for n in range(others)], at=EVE)
    record_ = ran(known, ("QQA",))
    assert (pp.read_producer(record_, "calendar_sync")["harvest"]["dates"] is None) is (others == 880)      # 881 dated rows: the copy does not fit its cell
    far = lambda: Yahoo({"Earnings Date": [D(2026, 12, 22)]})  # noqa: E731
    steps = [(("QQA.US",), dict(respond=each({"QQA.US": 503}), yf=far(), today=NINTH if not absent else TODAY, day=NINTH if not absent else TODAY))]
    if absent:                                                                # a day on which no page names it
        steps.insert(0, (("QQH.US",), dict(respond=each({}), today=NINTH, day=NINTH)))
    steps[0] = (steps[0][0], dict(steps[0][1], calendar=[list(r) for r in known], run_of=record_))
    grid = runs(monkeypatch, *steps)
    capsys.readouterr()
    rows = {r[0]: r for r in grid[1:]}
    seen, kind = cut_reads(grid, monkeypatch, names=("QQA.US", "QQB.US"))
    assert rows["QQA.US"][1] == "2026-11-12" and (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_why"].split(" - ")[0]) == ("BLOCK", "its next report is on 2026-11-12") and kind["QQA.US"] != "PICK", (others, absent)
    # the pieces: no row of an authenticated page is junk; on a page that is not its run's own the guard stands
    assert "QQA" in sync.parse_prior(known, True) and sync.parse_prior.junk_purged == 0 and "QQA" not in sync.parse_prior(known) and sync.parse_prior.junk_purged == 1


@pytest.mark.parametrize("bare", ["QQA-C", "QQA-L", "QQA-B"])
def test_y5_a_bare_class_spelling_is_a_us_class_share(bare, monkeypatch):
    """P1-5 of d8e850a2. "QQA-C becomes QQA-C.US. Primary unavailable both days. Yahoo names 12 November, then 22 December, under the
    identical Yahoo ticker: CLEAR, then BUY. The normalizer produces these identities - QQA-B: QQA.B.US. QQA-C: QQA.C. QQA-L: QQA.LSE.
    QQA-L.US: QQA-L.US. The B control correctly blocks. Both C and L produce BUY after the spelling changes. Resolve bare US share-class
    spellings consistently with the plan's market convention before applying venue translation. Preserve the distinction between an actual
    London listing and a US class share. An ambiguous mapping must establish no clearance." """
    as_the_workflow_asks(monkeypatch)
    full = bare + ".US"
    assert cp.request_code(bare) == cp.request_code(full) == full and sync.class_key(bare) == sync.class_key(full) and cp._yahoo_symbol_for_cal(bare) == cp._yahoo_symbol_for_cal(full) == bare
    assert cp._split_symbols([bare, full]) == ({full: bare}, []) and cp._split_symbols([full, bare]) == ({full: full}, [])      # one request, whichever is harvested first
    down = each({full: 503})
    grid = runs(monkeypatch, ((bare,), dict(respond=down, yf=Yahoo({"Earnings Date": [D(2026, 11, 12)]}), today=EIGHTH, day=EIGHTH)),
                ((full,), dict(respond=down, yf=Yahoo({"Earnings Date": [D(2026, 12, 22)]}), today=NINTH, day=NINTH)))
    rows = {r[0]: r for r in grid[1:]}
    seen, kind = cut_reads(grid, monkeypatch, names=(full, "QQB.US"))
    assert rows[full][1] == "2026-11-12" and (seen[full]["earn"], seen[full]["earn_why"].split(" - ")[0]) == ("BLOCK", "its next report is on 2026-11-12") and kind[full] != "PICK", bare
    # an actual London listing is another security than the US class share, and stays one
    assert cp.request_code("QQA.L") == "QQA.LSE" and sync.class_key("QQA.L") != sync.class_key("QQA-L") and cp.request_code("QQA-L.US") == "QQA-L.US"
    assert [cp._us_class(x) for x in ("QQA-C", "QQA-C.US", "QQA.C", "QQA", "QQA-WS", "QQA-C-D", "-C", "QQA-1")] == ["QQA-C.US", "QQA-C.US", "QQA.C", "QQA", "QQA-WS", "QQA-C-D", "-C", "QQA-1"]


@pytest.mark.parametrize("listing,class_share", [("QQA.L", "QQA.L.US"), ("QQA.C", "QQA.C.US"), ("QQA.TO", "QQA.TO.US"), ("QQA.V", "QQA.V.US")])
def test_y5_a_fallback_ticker_that_is_another_listings_establishes_nothing(listing, class_share, monkeypatch):
    """P1-5 of d8e850a2, its last sentence: "An ambiguous mapping must establish no clearance." QQA.L is the London listing, QQA.L.US a US
    class share - two securities, two request codes - and the fallback knew both by ONE ticker, QQA.L: the listing's far date cleared the
    class share. The fallback is asked about a symbol only under a ticker that this calendar asks about by the same request code."""
    as_the_workflow_asks(monkeypatch)
    assert cp._yahoo_symbol_for_cal(listing) == cp._yahoo_symbol_for_cal(class_share) == listing and cp.request_code(listing) != cp.request_code(class_share)
    assert cp._fallback_is_its_own(listing) and not cp._fallback_is_its_own(class_share)
    yf = Yahoo({"Earnings Date": [D(2026, 12, 22)]})
    grid = runs(monkeypatch, ((class_share,), dict(respond=each({cp.request_code(class_share): 503}), yf=yf, today=NINTH, day=NINTH)))
    rows = {r[0]: r for r in grid[1:]}
    seen, kind = cut_reads(grid, monkeypatch, names=(class_share, "QQB.US"))
    got = seen[class_share]
    assert rows[class_share][1] == "" and listing not in yf.asked and (got["earn"], got["earn_eligible"]) == ("UNKNOWN", False) and kind[class_share] != "PICK", class_share
    # ... and the listing itself is asked about under its own ticker, as before
    yf = Yahoo({"Earnings Date": [D(2026, 12, 22)]})
    grid = runs(monkeypatch, ((listing,), dict(respond=each({cp.request_code(listing): 503}), yf=yf, today=NINTH, day=NINTH)))
    assert {r[0]: r for r in grid[1:]}[listing][1] == "2026-12-22" and listing in yf.asked


def test_y5_spellings_that_share_a_source_are_one_security(monkeypatch):
    """The rule behind P1-5, over a grid of spellings: two spellings that are asked by one request code, or that the fallback is asked
    about under one ticker, are one security to the run - whatever is known of a report under one is known under the other."""
    as_the_workflow_asks(monkeypatch)
    heads = ["QQA", "QQA.B", "QQA-B", "QQA.C", "QQA-C", "QQA.L", "QQA-L", "QQA.V", "QQA-V", "QQA.WS", "QQA-WS", "QQA.TO", "QQA-TO", "QQA.PA", "QQA.LSE", "QQA.NS", "QQA.NSE",
             "QQA.IS", "QQA-IS", "QQA.LS", "QQA-LS", "QQA.KL", "QQA-KL", "QQA.KLSE"]      # (after the review of 013bbe3c: the venues that the suffix map repairs)
    names = heads + [h + ".US" for h in heads]
    for one in names:
        for two_ in names:
            same = sync.class_key(one) == sync.class_key(two_)
            if cp.request_code(one) == cp.request_code(two_):
                assert same, (one, two_)
            if cp._fallback_is_its_own(one) and cp._fallback_is_its_own(two_) and cp._yahoo_symbol_for_cal(one) == cp._yahoo_symbol_for_cal(two_):
                assert same, (one, two_)


def test_y6_absence_is_told_by_the_request_not_by_the_spelling(monkeypatch):
    """P2 of d8e850a2: "QQA followed by QQA.US still gives technical after a malformed reading, then a 404 and a successful fallback,
    although the actual primary request code was identical on both days. Using QQA.US throughout gives CLEAR. Compare applicable request
    codes when determining absence." """
    as_the_workflow_asks(monkeypatch)
    far = lambda: Yahoo({"Earnings Date": [D(2026, 12, 22)]})  # noqa: E731
    for first in ("QQA", "QQA.US"):
        grid = runs(monkeypatch, ((first,), dict(respond=each({"QQA.US": "2026-11-12x"}), today=EIGHTH, day=EIGHTH)), (("QQA.US",), dict(respond=each({"QQA.US": 404}), yf=far(), today=NINTH, day=NINTH)))
        seen, _kind = cut_reads(grid, monkeypatch, names=("QQA.US", "QQB.US"))
        assert sync.apply_sticky.unread == [] and (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_why"]) == ("CLEAR", "its next report is on 2026-12-22"), first
    # ... and a spelling that is asked by ANOTHER request is still away: unread under QQA-B.US, QQA.B.US alone turned away
    grid = runs(monkeypatch, ((TWO_,), dict(respond=each({TWO_: "2026-11-12x"}), today=EIGHTH, day=EIGHTH)), ((ONE,), dict(respond=each({ONE: 404}), yf=far(), today=NINTH, day=NINTH)))
    assert sync.apply_sticky.unread == [TWO_, ONE]


# ----------------------------------------------------------------------------------------------------------------------------------- #
# After ChatGPT's review of 013bbe3c (the eleventh): "All five previous P1 cases and the P2 are corrected on their original inputs. I
# found five remaining P1 issues through the provider, calendar sync, publication record, plan cut and receipt calculation. 32 cases, 18
# failures and 14 passing controls. Every failure produces a PICK and an economic BUY." The reviewer's 32 cases stand byte for byte in
# tests/test_calendar_review_013bbe3c.py and run with this file (the import at its end); the cases here are the pieces beside them.
# ----------------------------------------------------------------------------------------------------------------------------------- #
def test_z1_an_exact_requested_ticker_is_a_name_and_a_placeholder_is_literal():
    """P1-1 of 013bbe3c, a regression against d8e850a2: "Request contains NA.US and QQA.US. The answer contains code=QQA.US, ticker=NA.
    NA.US clears on 24 December and is bought. Required - contradictory identities, technical. NAN.US and N-A.US reproduce it too.
    Removing punctuation before recognizing placeholders turns genuine tickers into missing values. Resolve exact requested tickers
    first. Preserve literal #N/A, dash and null controls." """
    read = lambda ticker, batch, code="QQA.US": cp._earnings_read({"earnings": [{"code": code, "ticker": ticker, "report_date": "2026-11-12"}]}, batch, TODAY)  # noqa: E731
    two_ = "the answer holds an entry whose names are of two codes"
    for name in ("NA", "NAN", "N-A", "N.A", "NULL", "NONE", "NIL", "QQX"):      # the exact ticker of ANOTHER requested code: the entry names two
        assert read(name, [name + ".US", "QQA.US"]) == {name + ".US": ("malformed", two_, ""), "QQA.US": ("malformed", two_, "")}, name
        # ... and of a code that is not asked: other text, which leaves the entry nobody's (ruling 3; "N.A" has a whole code's shape, and names two)
        alone = read(name, ["QQA.US"])["QQA.US"]
        assert alone[0] == "malformed" and alone[2] == "" and alone[1] in ("the answer holds an entry whose issuer cannot be told", two_), name
        # ... and its own code's ticker: a missing value, the day read
        assert read(name, [name + ".US", "QQA.US"], code=name + ".US")[name + ".US"] == ("malformed", "the answer holds an entry with a name that is no name", "2026-11-12"), name
    for sign in ("#N/A", "N/A", "#NA", "n/a", "-", "--", ".", "?", "#NULL!", "(none)", "<NA>", None, "", "  "):      # a sign that no ticker holds, or nothing: literal
        got = read(sign, ["NA.US", "QQA.US"])
        assert got["QQA.US"] == ("malformed", "the answer holds an entry with a name that is no name", "2026-11-12") and got["NA.US"][0] == "failed", sign


@pytest.mark.parametrize("name,payload,outcome,day", [
    # P1-2: "the misplaced-report search needs to consider conflicting evidence beside a valid list"
    ("an empty list, the report under another key", {"earnings": [], "data": [{"code": "QQA.US", "report_date": "2026-11-12"}]}, "malformed", "2026-11-12"),
    ("a far report in the list, the near one under another key", {"earnings": [{"code": "QQA.US", "report_date": "2026-12-24"}], "data": [{"code": "QQA.US", "report_date": "2026-11-12"}]}, "malformed", "2026-11-12"),
    ("an entry that holds the near report inside itself", {"earnings": [{"code": "QQA.US", "report_date": "2026-12-24", "data": {"code": "QQA.US", "report_date": "2026-11-12"}}]}, "malformed", "2026-11-12"),
    ("... two entries deep, under another key", {"earnings": [], "data": [{"code": "QQA.US", "report_date": "2026-12-28", "next": {"code": "QQA.US", "report_date": "2026-12-24", "next": [{"code": "QQA.US", "report_date": "2026-11-12"}]}}]}, "malformed", "2026-11-12"),
    # ... "its depth and 5,000-element limits must also refuse clearance when the search is incomplete"
    ("too deep, without a list", {"data": [[[[[[{"code": "QQA.US", "report_date": "2026-11-12"}]]]]]]}, "malformed", ""),
    ("too deep, beside a far report", {"earnings": [{"code": "QQA.US", "report_date": "2026-12-24"}], "data": [[[[[[{"code": "QQA.US", "report_date": "2026-11-12"}]]]]]]}, "malformed", "2026-12-24"),
    ("too wide, beside an empty list", {"earnings": [], "data": [None] * 5000 + [{"code": "QQA.US", "report_date": "2026-11-12"}]}, "malformed", ""),
    ("too wide an object", {"earnings": [], "data": dict({"k%d" % n: None for n in range(5000)}, last={"code": "QQA.US", "report_date": "2026-11-12"})}, "malformed", ""),
    ("too many nodes", {"earnings": [], "data": [[[] for _ in range(150)] for _ in range(150)]}, "malformed", ""),
    ("a wide list that is searched whole", {"earnings": [], "data": [None] * 4999 + [{"code": "QQA.US", "report_date": "2026-11-12"}]}, "malformed", "2026-11-12"),
    # P1-3: "apply the identity rule to the enclosing security key and the readable names together"
    ("under its code, a null code beside it", {"earnings": {"QQA.US": {"code": None, "report_date": "2026-11-12"}}}, "malformed", "2026-11-12"),
    ("under its code, its own ticker beside it", {"earnings": {"QQA.US": {"ticker": "QQA", "report_date": "2026-11-12"}}}, "malformed", "2026-11-12"),
    ("under its code, the other requested code beside it", {"earnings": {"QQA.US": {"code": "QQB.US", "report_date": "2026-11-12"}}}, "malformed", ""),
    ("under its code, the other requested ticker beside it", {"earnings": {"QQA.US": {"ticker": "QQB", "report_date": "2026-11-12"}}}, "malformed", ""),
    ("under another security's code, a null beside it", {"earnings": {"QQX.US": {"ticker": None, "report_date": "2026-11-12"}}}, "malformed", ""),
    ("two keys under its code, a null inside", {"earnings": {"QQA.US": {"reports": [{"ticker": None, "report_date": "2026-11-12"}]}}}, "malformed", "2026-11-12"),
    ("two keys under its code, nothing inside", {"earnings": {"QQA.US": {"next": {"report_date": "2026-11-12"}}}}, "malformed", "2026-11-12"),
    ("under its code, and under the other code inside it", {"earnings": {"QQA.US": {"QQB.US": {"report_date": "2026-11-12"}}}}, "malformed", ""),
    ("under a key that is no code, its own code inside", {"earnings": {"data": {"code": "QQA.US", "report_date": "2026-11-12"}}}, "malformed", "2026-11-12"),
    ("under a key that is no code, a null inside", {"earnings": {"data": {"ticker": None, "report_date": "2026-11-12"}}}, "malformed", "")])
def test_z2_a_report_beside_the_list_and_the_bounds_of_the_search(name, payload, outcome, day):
    got = cp._earnings_read(payload, ["QQA.US", "QQB.US"], TODAY)
    assert got["QQA.US"][0] == outcome and got["QQA.US"][2] == day and got["QQB.US"][0] == "malformed" and got["QQB.US"][2] == "", name
    if "too" in name:
        assert got["QQA.US"][1] == "the answer is too deep or too long to be read whole", name


def test_z2_an_honest_answer_is_not_searched(monkeypatch):
    """The bounds are the search's alone: an ordinary answer of any length is read as before, and nothing is looked for in it."""
    many = [{"code": "QQA.US", "report_date": "2026-12-24"}] + [{"code": "QQB.US", "report_date": "2026-12-%02d" % (1 + n % 28)} for n in range(6000)]
    got = cp._earnings_read({"type": "Earnings", "symbols": "QQA.US,QQB.US", "from": "2026-11-10", "to": "2026-12-31", "earnings": many}, ["QQA.US", "QQB.US"], TODAY)
    assert got == {"QQA.US": ("answered", "", "2026-12-24"), "QQB.US": ("answered", "", "2026-12-01")}


def test_z4_the_page_that_writes_its_venue_is_taken_at_its_word(monkeypatch):
    """P1-4 of 013bbe3c: "The existing Istanbul and Lisbon suffix repairs collapse explicit US spellings into foreign listings. The fallback
    identity check then compares two already-collapsed codes. Preserve whether .US was explicitly supplied or introduced by normalization.
    Keep the existing genuine foreign-listing repairs. Where identity cannot be established, require technical." """
    as_the_workflow_asks(monkeypatch)
    for venue in ("IS", "LS"):
        listing, dotted, dashed = "QQA." + venue, "QQA.%s.US" % venue, "QQA-%s.US" % venue
        assert cp.request_code(listing) == listing and cp.request_code(dotted) == dotted and cp.request_code(dashed) == dashed      # the repair is the listing's alone
        assert sync.class_key(dotted) == sync.class_key(dashed) != sync.class_key(listing)
        assert cp._fallback_is_its_own(listing) and cp._fallback_is_its_own(dashed) and not cp._fallback_is_its_own(dotted)      # QQA.IS is the listing's ticker
        assert cp._calendar_code(dotted) == listing and cp._calendar_code(dotted, True) == dotted      # (the repair itself, for a ".US" that the normalizer introduced)
        # both on one page are two requests, in either order of the harvest, and each has its own answer
        for names in ((listing, dotted), (dotted, listing)):
            seen: list = []

            async def respond(request, seen=seen, listing=listing):
                if "/calendar/earnings" not in str(request.url.path):
                    return httpx.Response(200, json=[], request=request)
                codes = str(request.url.params.get("symbols"))
                seen.append(codes)
                return httpx.Response(200, json={"type": "Earnings", "symbols": codes, "earnings": [{"code": c, "report_date": "2026-11-12"} for c in codes.split(",") if c == listing]}, request=request)
            grid = runs(monkeypatch, (names, dict(respond=respond, today=EIGHTH, day=EIGHTH)))
            rows = {r[0]: r for r in grid[1:]}
            assert sorted(c for c in seen if "QQA" in c) == [listing, dotted] and rows[listing][1] == "2026-11-12" and rows[dotted][1] == "", names
            assert pp.earnings_answer(rows[listing][6])["outcome"] == pp.earnings_answer(rows[dotted][6])["outcome"] == "answered", names
    assert cp._explicit_us("qqa.is.us ") and not cp._explicit_us("QQA.IS") and not cp._explicit_us(None)


@pytest.mark.parametrize("old,new_", [("QQA", "QQA.US"), ("QQA-B", "QQA-B.US"), ("QQA.B", "QQA.B.US"), ("QQA-C", "QQA-C.US")])
def test_z5_a_changed_tab_keeps_a_date_of_a_current_security_under_its_other_spelling(old, new_, monkeypatch, capsys):
    """P1-5 of 013bbe3c: "QQA receives an honest empty answer. Change only its calendar date cell to 12 November. The page lists QQA.US,
    primary returns 503, Yahoo supplies 22 December. Actual result is CLEAR and BUY. On a changed page, preserve an adverse date that
    belongs to a current security through a recognized alias, without giving that date clearance authority." """
    as_the_workflow_asks(monkeypatch)
    first = runs(monkeypatch, ((old,), dict(respond=each({}), today=EIGHTH, day=EIGHTH)))
    record_ = ran(first, (old,))
    page = [list(r) for r in first]
    row = next(n for n, r in enumerate(page) if r[0] == old)
    assert not page[row][1]
    page[row][1] = "2026-11-12"                                               # a person writes a date into the cell
    code = cp.request_code(new_)
    grid = runs(monkeypatch, ((new_,), dict(respond=each({code: 503}), yf=Yahoo({"Earnings Date": [D(2026, 12, 22)]}), today=NINTH, day=NINTH, calendar=page, run_of=record_)))
    capsys.readouterr()
    rows = {r[0]: r for r in grid[1:]}
    seen, kind = cut_reads(grid, monkeypatch, names=(new_, "QQB.US"))
    assert rows[new_][1] == "2026-11-12" and (seen[new_]["earn"], seen[new_]["earn_why"].split(" - ")[0]) == ("BLOCK", "its next report is on 2026-11-12") and kind[new_] != "PICK", old
    # ... and a row that is the other spelling of NO current security is still junk on a changed tab
    assert "QQA" in sync.parse_prior(page, ["QQA.US"]) or old != "QQA"
    assert "QQZ" not in sync.parse_prior([list(page[0]), ["QQZ", "2026-11-12", 3, "", "", "", ""]], ["QQA.US"]) and sync.parse_prior.junk_purged == 1


# ----------------------------------------------------------------------------------------------------------------------------------- #
# After ChatGPT's review of d816c215 (the twelfth): "All five previous P1 cases are corrected on their original inputs. Your copy of my
# regression suite matches the original SHA-256 and all 32 cases pass. However, I reproduced five remaining P1 issues." Its 22 further
# cases stand in tests/test_calendar_review_d816c215.py as they were given and run with this file; the fifth issue, which needs three
# publications, and the pieces of the one examination are here. "I recommend consolidating misplaced(), the nested-entry queue and
# unboxed() into one bounded traversal that keeps the enclosing identities, report dates, contradictions and examination status together."
# ----------------------------------------------------------------------------------------------------------------------------------- #
_N, _F = "2026-11-12", "2026-12-24"


@pytest.mark.parametrize("name,payload,want", [
    # a report inside a report: the heir of what it stands in - unless it names itself
    ("an unnamed report inside a named entry is that entry's", {"earnings": [{"code": "QQA.US", "report_date": _F, "next": {"report_date": _N}}]}, {"QQA.US": _N, "QQB.US": ""}),
    ("... two reports deep", {"earnings": [{"code": "QQA.US", "report_date": _F, "next": {"report_date": _F, "next": [{"report_date": _N}]}}]}, {"QQA.US": _N, "QQB.US": ""}),
    ("a named report inside another's entry keeps its own identity", {"earnings": [{"code": "QQB.US", "report_date": _F, "next": {"code": "QQA.US", "report_date": _N}}]}, {"QQA.US": _N, "QQB.US": _F}),
    ("an unnamed report under its code, and another inside it", {"earnings": {"QQA.US": {"report_date": _F, "next": {"report_date": _N}}}}, {"QQA.US": _N, "QQB.US": ""}),
    ("an object that names a code and no date, a report inside it", {"earnings": [{"code": "QQA.US", "data": {"report_date": _N}}]}, {"QQA.US": _N, "QQB.US": ""}),
    # ... and a code key above is read with the names of every report under it, however far down: of two securities, nobody's
    ("a report that names another security, under a code key one report up", {"earnings": {"QQA.US": {"report_date": _F, "next": {"code": "QQB.US", "report_date": _N}}}}, {"QQA.US": _F, "QQB.US": ""}),
    # a report date in a box: its values are the entry's days - except a report of its own inside the box (P1-3)
    ("a box that holds another security's report", {"earnings": [{"code": "QQB.US", "report_date": {"code": "QQA.US", "report_date": _N}}]}, {"QQA.US": _N, "QQB.US": ""}),
    ("... in a list", {"earnings": [{"code": "QQB.US", "report_date": [{"code": "QQA.US", "report_date": _N}]}]}, {"QQA.US": _N, "QQB.US": ""}),
    ("a box that holds an unnamed report: the entry's own", {"earnings": [{"code": "QQB.US", "report_date": {"report_date": _N}}]}, {"QQA.US": "", "QQB.US": _N}),
    ("a box that holds a date and a report of another security", {"earnings": [{"code": "QQB.US", "report_date": [_F, {"code": "QQA.US", "report_date": _N}]}]}, {"QQA.US": _N, "QQB.US": _F}),
    ("a box that names another security and dates it under another word", {"earnings": [{"code": "QQB.US", "report_date": {"code": "QQA.US", "date": _N}}]}, {"QQA.US": "", "QQB.US": ""}),
    ("... beside a value of the entry's own", {"earnings": [{"code": "QQB.US", "report_date": [_F, {"ticker": "QQA", "date": _N}]}]}, {"QQA.US": "", "QQB.US": _F}),
    ("a plain box", {"earnings": [{"code": "QQA.US", "report_date": {"date": _N, "time": "before the open"}}]}, {"QQA.US": _N, "QQB.US": ""}),
    ("the 51st value of a box", {"earnings": [{"code": "QQA.US", "report_date": [None] * 50 + [_N]}]}, {"QQA.US": _N, "QQB.US": ""}),
    ("six boxes deep", {"earnings": [{"code": "QQA.US", "report_date": [[[[[[_N]]]]]]}]}, {"QQA.US": _N, "QQB.US": ""}),
    # the list's place and what stands beside it are one examination (P1-2)
    ("one report in the list's place, a nearer one beside it", {"earnings": {"code": "QQA.US", "report_date": _F}, "data": [{"code": "QQA.US", "report_date": _N}]}, {"QQA.US": _N, "QQB.US": ""}),
    ("a code without a date in the list's place, a report beside it", {"earnings": {"code": "QQA.US"}, "data": [{"code": "QQA.US", "report_date": _N}]}, {"QQA.US": _N, "QQB.US": ""}),
    # (a field that was given twice is a marker of the provider's own decoding: through the transport, below)
    ("a marker as the decoding leaves it, the report in its first value", {"earnings": [{"code": "QQA.US", "report_date": _F, "data": ("given twice", [{"code": "QQA.US", "report_date": _N}], [])}]}, {"QQA.US": _N, "QQB.US": ""})])
def test_za1_one_examination_keeps_identities_and_days_together(name, payload, want):
    got = cp._earnings_read(payload, ["QQA.US", "QQB.US"], TODAY)
    assert {c: got[c][2] for c in got} == want and all(got[c][0] == "malformed" for c in got if got[c][2]), (name, got)      # no day was read from an honest answer
    first = payload["earnings"][0] if isinstance(payload.get("earnings"), list) and payload["earnings"] else {}
    if first.get("code") == "QQB.US" and isinstance(first.get("report_date"), (list, dict)):      # QQB's own report date was a box: no report of QQB's
        assert got["QQB.US"][0] == "malformed", (name, got)


@pytest.mark.parametrize("name,body,day", [
    ("a field of the keyed report given twice, the report in the first", '{"earnings":{"QQA.US":{"report_date":"2026-12-24","next":{"report_date":"2026-11-12"},"next":[]}}}', _N),
    ("... in the second", '{"earnings":{"QQA.US":{"report_date":"2026-12-24","next":[],"next":{"report_date":"2026-11-12"}}}}', _N),
    ("the list given twice, and a report beside it", '{"earnings":[],"earnings":[],"data":[{"code":"QQA.US","report_date":"2026-11-12"}]}', _N),
    ("an entry's field given twice, the report in the second", '{"earnings":[{"code":"QQA.US","report_date":"2026-12-24","data":[],"data":[{"code":"QQA.US","report_date":"2026-11-12"}]}]}', _N)])
def test_za1_a_field_that_was_given_twice_is_opened_by_the_examination(name, body, day, monkeypatch):
    """P1-2 of d816c215: "An entry with a duplicate data field carries a tuple marker. The nested search considers dictionaries and lists
    alone, so both orders of that duplicate field lose the nearer report and produce an immediate economic BUY." Through the transport,
    where the provider's own decoding makes the marker."""
    known = prior_page(("QQA.US", "2026-12-24"), at=EVE)
    code, grid, _w = synced(monkeypatch, raw(body), today=NINTH, calendar=[list(r) for r in known], run_of=ran(known, ("QQA.US",)), main=("QQA.US",), held_=())
    seen, kind = cut_reads(grid, monkeypatch)
    assert code == 0 and grid[1][1] == day and pp.earnings_answer(grid[1][6])["outcome"] == "malformed" and seen["QQA.US"]["earn"] == "BLOCK" and kind["QQA.US"] != "PICK", name


@pytest.mark.parametrize("name,payload", [
    ("a box of 5,001 values", {"earnings": [{"code": "QQA.US", "report_date": [None] * 5000 + [_N]}]}),
    ("a box seven deep", {"earnings": [{"code": "QQA.US", "report_date": [[[[[[[_N]]]]]]]}]}),
    ("a report seven containers inside an entry", {"earnings": [{"code": "QQA.US", "report_date": _F, "a": [[[[[[{"report_date": _N}]]]]]]}]}),
    ("more containers than the examination enters, inside the entries", {"earnings": [{"code": "QQA.US", "report_date": _F, "a": [[] for _ in range(150)]} for _ in range(150)]})])
def test_za1_the_bounds_are_one_account_for_the_whole_examination(name, payload):
    """Ruling 2 on d816c215: "AGREE to the numerical limits. Apply them consistently across the entire examination, including nested
    reports and boxed values." A bound that stopped the examination anywhere - in a box, inside an entry - leaves the answer not read
    whole: malformed for every code of the request, and what was read is kept."""
    got = cp._earnings_read(payload, ["QQA.US", "QQB.US"], TODAY)
    assert all(got[c][:2] == ("malformed", "the answer is too deep or too long to be read whole") for c in got) and got["QQA.US"][2] in ("", _F), (name, got)


def _za3_report(rnd):
    """A report of QQA.US for the near day, in one of the ways an entry may give it."""
    return rnd.choice([
        lambda: {"code": "QQA.US", "report_date": _N},
        lambda: {"code": "QQA.US", "ticker": "QQA", "report_date": _N},
        lambda: {"symbol": "QQA.US", "report_date": _N},
        lambda: {"code": "QQA.US", "ticker": None, "report_date": _N},
        lambda: {"code": "QQA.US", "report_date": [_N]},
        lambda: {"code": "QQA.US", "report_date": {"date": _N}},
        lambda: {"code": "QQA.US", "report_date": [_F, _N]},
        lambda: {"code": "QQA.US", "report_date": ("given twice", _F, _N)},
        lambda: {"code": ["QQA.US"], "report_date": _N},
        lambda: {"code": {"value": "QQA.US"}, "ticker": "QQA", "report_date": _N}])()


def _za3_around(rnd, inner):
    """One more thing around it: a list, a key, an entry of its own or of another security, a report date, a field given twice."""
    kind = rnd.choice(["list", "list of more", "key", "its own far entry", "another's far entry", "another's report date", "a field given twice", "a named object", "its code as a key"])
    if kind == "list":
        return [inner]
    if kind == "list of more":
        return [None, "x", inner, {}]
    if kind == "key":
        return {rnd.choice(["data", "next", "items", "0", "result"]): inner}
    if kind == "its own far entry":
        return {"code": "QQA.US", "report_date": _F, rnd.choice(["next", "data"]): inner}
    if kind == "another's far entry":
        return {"code": "QQB.US", "report_date": _F, rnd.choice(["next", "data"]): inner}
    if kind == "another's report date":
        return {"code": "QQB.US", "report_date": rnd.choice([inner, [inner], [_F, inner]])}
    if kind == "a field given twice":
        return {"code": "QQB.US", "report_date": _F, "data": ("given twice", [inner], [])}
    if kind == "a named object":
        return {"code": "QQB.US", "data": inner}
    return {"QQA.US": inner}


def _za3_answer(rnd, inner):
    """... and the place in the answer: an entry of the list, the list's place, beside the list, the answer itself."""
    kind = rnd.choice(["in the list", "the list's place", "beside an empty list", "beside a far report", "a bare list", "the answer itself", "the list given twice"])
    if kind == "in the list":
        return {"type": "Earnings", "earnings": inner if isinstance(inner, list) else [inner]}
    if kind == "the list's place":
        return {"type": "Earnings", "earnings": inner}
    if kind == "beside an empty list":
        return {"type": "Earnings", "earnings": [], "data": inner}
    if kind == "beside a far report":
        return {"type": "Earnings", "earnings": [{"code": "QQA.US", "report_date": _F}], "extra": inner}
    if kind == "a bare list":
        return inner if isinstance(inner, list) else [inner]
    if kind == "the list given twice":
        return {"earnings": ("given twice", [], inner if isinstance(inner, list) else [inner])}
    return inner if isinstance(inner, dict) else {"data": inner}


def _za3_depth(value, depth=0):
    """How many containers from the answer the container stands that holds the near day itself."""
    if isinstance(value, dict):
        return min([depth if _N in [x for x in value.values() if isinstance(x, str)] else 99] + [_za3_depth(x, depth + 1) for x in value.values()])
    if isinstance(value, (list, tuple)):
        return min([depth if _N in [x for x in value if isinstance(x, str)] else 99] + [_za3_depth(x, depth + 1) for x in value])
    return 99


@pytest.mark.parametrize("seed", [1359, 1360, 1361])
def test_za3_a_near_report_is_read_wherever_it_stands_within_the_bounds(seed):
    """The one examination, drawn: a report of QQA.US for the 12th in one of ten shapes, wrapped up to three times in one of nine ways,
    and put into the answer in one of seven places - 2,000 answers a seed. Whatever stands around it, QQA.US holds the 12th; and where the
    day lies deeper than the examination goes, the answer is no report (malformed) - it is never an honest answer that says nothing."""
    rnd = random.Random(seed)
    lost = []
    for _ in range(2000):
        inner = _za3_report(rnd)
        for _n in range(rnd.randint(0, 3)):
            inner = _za3_around(rnd, inner)
        payload = _za3_answer(rnd, inner)
        got = cp._earnings_read(payload, ["QQA.US", "QQB.US"], TODAY)["QQA.US"]
        if got[2] != _N and (got[0] != "malformed" or _za3_depth(payload) <= 6):
            lost.append((got, payload))
    assert not lost, "%d answer(s) lost the near report; the first: %r" % (len(lost), lost[0])


@pytest.mark.parametrize("seed", [1359, 1360, 1361])
def test_za3_a_report_of_another_security_never_dates_this_one(seed):
    """... and the other side of it: a report for the 12th that names another security - the other requested code, a code that was not
    asked, or two securities at once, in a name or in a name's box - in the same wrappings and places. QQA.US never takes its day,
    whatever stands around it."""
    rnd = random.Random(seed)
    taken = []
    for _ in range(2000):
        inner = rnd.choice([
            lambda: {"code": "QQB.US", "report_date": _N},
            lambda: {"code": "QQB.US", "ticker": "QQB", "report_date": _N},
            lambda: {"symbol": "QQB.US", "report_date": [_N]},
            lambda: {"code": "QQB.US", "ticker": None, "report_date": {"date": _N}},
            lambda: {"code": "QQX.US", "report_date": _N},
            lambda: {"code": "QQB.US", "ticker": "QQA", "report_date": _N},
            lambda: {"code": "QQA.US", "ticker": "QQB", "report_date": _N},
            lambda: {"code": "QQA.US", "symbol": "QQB.US", "report_date": _N},
            lambda: {"code": ["QQB.US"], "report_date": _N},
            lambda: {"code": ["QQA.US", "QQB.US"], "report_date": _N},
            lambda: {"code": "QQA.US", "ticker": {"value": "QQB.US"}, "report_date": _N}])()
        for _n in range(rnd.randint(0, 3)):
            inner = _za3_around(rnd, inner)
        payload = _za3_answer(rnd, inner)
        got = cp._earnings_read(payload, ["QQA.US", "QQB.US"], TODAY)["QQA.US"]
        if got[2] == _N:
            taken.append((got, payload))
    assert not taken, "%d answer(s) gave another security's day to QQA.US; the first: %r" % (len(taken), taken[0])


# ----------------------------------------------------------------------------------------------------------------------------------- #
# After my own review of 6c6d7cee, before the reviewer's: three things that the head did not hold.
#   A. The examination kept what it found with a report under two TEXT keys, "\x00key" and "\x00days" - keys that a JSON answer can carry.
#      An entry with such a field was taken for one that the examination had found, and the field's values for its days.
#   B. Of the code keys above a report only the innermost and the outermost were read.
#   C. A name in a list or an object was no name, and nothing that it held was read: the entry was nobody's and its day was lost.
# ----------------------------------------------------------------------------------------------------------------------------------- #
_MARK_DAYS, _MARK_KEY = "\x00days", "\x00key"


@pytest.mark.parametrize("name,entry,want", [
    ("a field named as the days' mark was, with a far day", {"code": "QQA.US", "report_date": _N, _MARK_DAYS: ["2027-01-05"]}, ("answered", "", _N)),
    ("... with nothing in it", {"code": "QQA.US", "report_date": _N, _MARK_DAYS: []}, ("answered", "", _N)),
    ("... with no list in it", {"code": "QQA.US", "report_date": _N, _MARK_DAYS: None}, ("answered", "", _N)),
    ("a field named as the identities' mark was, with another security", {"code": "QQA.US", "report_date": _N, _MARK_KEY: "QQB.US"}, ("answered", "", _N)),
    ("... and no name beside it: it names nothing", {_MARK_KEY: "QQA.US", "report_date": _N}, ("malformed", "the answer holds an entry that names no code", "")),
    ("both, in an entry that the examination opens", {"code": "QQA.US", "report_date": [_N], _MARK_DAYS: ["2027-01-05"], _MARK_KEY: "QQB.US"},
     ("malformed", "its report date is not a date", _N))])
def test_zb1_a_field_of_the_answer_is_no_mark_of_the_examination(name, entry, want):
    """A. {"code": "QQA.US", "report_date": "2026-11-12", "\u0000days": ["2027-01-05"]} read as ANSWERED with 5 January 2027, and with
    an empty list there as answered with no date at all: a field of the answer hid the near report. The marks are objects that no JSON
    text produces; a field of that name is an unknown field, in the list, in the list's place and inside what the examination opens."""
    assert cp._earnings_read({"earnings": [entry]}, ["QQA.US", "QQB.US"], TODAY)["QQA.US"] == want, name
    if "code" in entry:
        got = cp._earnings_read({"earnings": entry}, ["QQA.US", "QQB.US"], TODAY)["QQA.US"]      # the same report in the list's place
        assert got[0] == "malformed" and got[2] == _N, (name, got)
        got = cp._earnings_read({"earnings": [], "data": [entry]}, ["QQA.US", "QQB.US"], TODAY)["QQA.US"]      # ... and beside the list
        assert got[0] == "malformed" and got[2] == _N, (name, got)


@pytest.mark.parametrize("name,body,outcome", [
    ("the days' mark as a field of the answer", '{"earnings":[{"code":"QQA.US","report_date":"2026-11-12","\\u0000days":["2027-01-05"]}]}', "answered"),
    ("... empty", '{"earnings":[{"code":"QQA.US","report_date":"2026-11-12","\\u0000days":[]}]}', "answered"),
    ("the name in a list", '{"earnings":[{"code":["QQA.US"],"report_date":"2026-11-12"}]}', "malformed"),
    ("the name in an object, its own ticker beside it", '{"earnings":[{"code":{"value":"QQA.US"},"ticker":"QQA","report_date":"2026-11-12"}]}', "malformed")])
def test_zb1_zb3_the_same_through_the_transport(name, body, outcome, monkeypatch):
    """A and C through the transport, on a page that knew 24 December: the 12th stands on the row and blocks - no pick, no buy."""
    known = prior_page(("QQA.US", "2026-12-24"), at=EVE)
    code, grid, _w = synced(monkeypatch, raw(body), today=NINTH, calendar=[list(r) for r in known], run_of=ran(known, ("QQA.US",)), main=("QQA.US",), held_=())
    seen, kind = cut_reads(grid, monkeypatch)
    assert code == 0 and grid[1][1] == _N and pp.earnings_answer(grid[1][6])["outcome"] == outcome and seen["QQA.US"]["earn"] == "BLOCK" and kind["QQA.US"] != "PICK", name


@pytest.mark.parametrize("name,payload,want", [
    ("three code keys, the middle one another security's", {"QQA.US": {"QQB.US": {"QQA.US": {"report_date": _N}}}}, {"QQA.US": "", "QQB.US": ""}),
    ("... beside an empty list", {"earnings": [], "QQA.US": {"QQB.US": {"QQA.US": {"report_date": _N}}}}, {"QQA.US": "", "QQB.US": ""}),
    ("... above a report that names itself", {"QQA.US": {"QQB.US": {"QQA.US": {"code": "QQA.US", "report_date": _N}}}}, {"QQA.US": "", "QQB.US": ""}),
    ("four code keys, the second another security's", {"QQA.US": {"QQB.US": {"qqa.us": {"QQA.US": {"report_date": _N}}}}}, {"QQA.US": "", "QQB.US": ""}),
    ("two code keys, the outer another security's (as before)", {"QQB.US": {"QQA.US": {"report_date": _N}}}, {"QQA.US": "", "QQB.US": ""}),
    ("three code keys, all its own", {"QQA.US": {"qqa.us": {"QQA.US": {"report_date": _N}}}}, {"QQA.US": _N, "QQB.US": ""}),
    ("three keys, the middle one no code", {"QQA.US": {"data": {"QQA.US": {"report_date": _N}}}}, {"QQA.US": _N, "QQB.US": ""})])
def test_zb2_every_code_key_above_a_report_is_read(name, payload, want):
    """B. {"QQA.US": {"QQB.US": {"QQA.US": {"report_date": near}}}} gave QQA the day - the innermost and the outermost key agreed, and
    the one between them was not read - while QQB above QQA alone was a report of two codes. Every code key above a report is read with
    its names: of two securities it is nobody's, whichever of the keys says so."""
    got = cp._earnings_read(payload, ["QQA.US", "QQB.US"], TODAY)
    assert {c: got[c][2] for c in got} == want and all(got[c][0] == "malformed" for c in got), (name, got)
    if not want["QQA.US"]:
        assert got["QQA.US"][1] in ("the answer holds a report that is no entry of its earnings list",), (name, got)


@pytest.mark.parametrize("name,entry,want", [
    ("the code in a list", {"code": ["QQA.US"], "report_date": _N}, ("malformed", "the answer holds an entry with a name that is no name", _N)),
    ("the code in an object", {"code": {"value": "QQA.US"}, "report_date": _N}, ("malformed", "the answer holds an entry with a name that is no name", _N)),
    ("... its own ticker beside it", {"code": ["QQA.US"], "ticker": "QQA", "report_date": _N}, ("malformed", "the answer holds an entry with a name that is no name", _N)),
    ("... a missing value in the box", {"code": ["QQA.US", None], "report_date": _N}, ("malformed", "the answer holds an entry with a name that is no name", _N)),
    ("the code in a box, in a field that was given twice", {"code": ("given twice", ["QQA.US"], "QQA.US"), "report_date": _N},
     ("malformed", "the answer holds an entry with a name that is given twice or under another name", _N)),
    ("two requested securities in one box", {"code": ["QQA.US", "QQB.US"], "report_date": _N}, ("malformed", "the answer holds an entry whose names are of two codes", "")),
    ("another security in the box of a second name", {"code": "QQA.US", "ticker": {"value": "QQB.US"}, "report_date": _N},
     ("malformed", "the answer holds an entry whose names are of two codes", "")),
    ("a text that is no code in a LIST: the list's values are names, as the field's own", {"code": ["QQA.US", "common stock"], "report_date": _N},
     ("malformed", "the answer holds an entry whose issuer cannot be told", "")),
    ("an object with the code and what describes it", {"code": {"value": "QQA.US", "exchange": "US", "name": "QQA Corp"}, "report_date": _N},
     ("malformed", "the answer holds an entry with a name that is no name", _N)),
    ("... the same text in a plain name field beside the box: whose it is cannot be told", {"code": ["QQA.US"], "ticker": "common stock", "report_date": _N},
     ("malformed", "the answer holds an entry whose issuer cannot be told", "")),
    ("the other requested security's ticker in the box: of two", {"code": ["QQA.US", "QQB"], "report_date": _N}, ("malformed", "the answer holds an entry whose names are of two codes", "")),
    ("the code with its end left off, in the box: its own ticker", {"code": ["QQA.US", "QQA"], "report_date": _N}, ("malformed", "the answer holds an entry with a name that is no name", _N)),
    ("only description in the box: it names no code", {"code": {"name": "QQA Corp"}, "report_date": _N}, ("malformed", "the answer holds an entry that names no code", "")),
    ("an empty box", {"code": [], "report_date": _N}, ("malformed", "the answer holds an entry that names no code", "")),
    ("an empty box beside the code", {"code": "QQA.US", "ticker": {}, "report_date": _N}, ("malformed", "the answer holds an entry with a name that is no name", _N)),
    ("a boxed code and no date of its own, a report inside the entry", {"code": ["QQA.US"], "data": {"report_date": _N}},
     ("malformed", "the answer holds a report that is no entry of its earnings list", _N)),
    ("a name deeper than the examination goes", {"code": [[[[[[[["QQA.US"]]]]]]]], "report_date": _N}, ("malformed", "the answer is too deep or too long to be read whole", "")),
    ("a name in a box of 5,001 values", {"code": [None] * 5000 + ["QQA.US"], "report_date": _N}, ("malformed", "the answer is too deep or too long to be read whole", ""))])
def test_zb3_a_name_in_a_box_is_no_name_and_what_it_holds_is_read(name, entry, want):
    """C. {"code": ["QQA.US"], "report_date": near} was an entry that names no code: malformed for the request, its day given to nobody -
    and the next honest, empty answer cleared the name before its report. The rule of the marker and of the boxed report date: a name
    that stands in a list or an object is no name, and every value that the box holds is read with the other names. One requested
    security: the report is its own, malformed, and its day is kept. Two, or a text that is no code: nobody's, as before. The bounds of
    the examination are the box's bounds."""
    got = cp._earnings_read({"earnings": [entry]}, ["QQA.US", "QQB.US"], TODAY)
    assert got["QQA.US"] == want, (name, got)
    assert got["QQB.US"][2] == "" and got["QQB.US"][0] in ("malformed", "failed"), (name, got)      # ... and the other code takes nothing from it


# ----------------------------------------------------------------------------------------------------------------------------------- #
# After ChatGPT's review of 6c6d7cee (the thirteenth): "I found five further issues beyond A-C. Four involve decisions that can become
# economic BUYs despite evidence that should prevent them. The fifth concerns inconsistent interpretation of a changed calendar cell and
# also produces a BUY." Its 40 cases stand in tests/test_calendar_review_6c6d7cee.py as they were given and run with this file. "Keep the
# single examination. Replace own_code()'s first-readable-code selection with a shared identity resolver that returns a unique security,
# an absent identity or a conflict. Use that same result for inheritance, marked names, boxed names and enclosing keys. The other
# correction belongs at the worksheet boundary."
# ----------------------------------------------------------------------------------------------------------------------------------- #
_BY_THE_ANSWER = "the answer names an entry of its list outside the entry"
_TWO, _UNTOLD, _NONE = ("the answer holds an entry whose names are of two codes", "the answer holds an entry whose issuer cannot be told",
                        "the answer holds an entry that names no code")
_ASTRAY, _NO_NAME = "the answer holds a report that is no entry of its earnings list", "the answer holds an entry with a name that is no name"


@pytest.mark.parametrize("name,payload,a,b", [
    # A. the answer itself names the security: what an entry of its list inherits when none of its own names is a code
    ("the answer names the security, the entry of its list gives no name", {"code": "QQA.US", "earnings": [{"report_date": _N}]}, ("malformed", _BY_THE_ANSWER, _N), ("failed", _BY_THE_ANSWER, "")),
    ("... the entry gives a null for a name", {"code": "QQA.US", "earnings": [{"ticker": None, "report_date": _N}]}, ("malformed", _NO_NAME, _N), ("failed", _NO_NAME, "")),
    ("... the entry's report date is in a box", {"code": "QQA.US", "earnings": [{"report_date": [_N]}]}, ("malformed", _BY_THE_ANSWER, _N), ("failed", _BY_THE_ANSWER, "")),
    ("... the entry names its own code: it is its own", {"code": "QQB.US", "earnings": [{"code": "QQA.US", "report_date": _N}]}, ("answered", "", _N), ("answered", "", "")),
    ("... the list is empty: nothing is named by it", {"code": "QQA.US", "earnings": []}, ("answered", "", ""), ("answered", "", "")),
    ("the answer names two securities: its unnamed entry is nobody's", {"code": "QQA.US", "ticker": "QQB.US", "earnings": [{"report_date": _N}]}, ("malformed", _TWO, ""), ("malformed", _TWO, "")),
    ("the answer's own name is a null: it names nothing", {"code": None, "earnings": [{"report_date": _N}]}, ("malformed", _NONE, ""), ("malformed", _NONE, "")),
    ("the answer names a security that was not asked", {"code": "QQX.US", "earnings": [{"report_date": _N}]}, ("failed", "the answer holds a code that was not asked", ""), ("failed", "the answer holds a code that was not asked", "")),
    # B. a child whose name is there and is no code: field presence does not decide - it is its parent's
    ("a null for a name in a report inside the entry", {"earnings": [{"code": "QQA.US", "report_date": _F, "next": {"ticker": None, "report_date": _N}}]}, ("malformed", _ASTRAY, _N), ("malformed", _ASTRAY, "")),
    ("... an empty name", {"earnings": [{"code": "QQA.US", "report_date": _F, "next": {"ticker": "", "report_date": _N}}]}, ("malformed", _ASTRAY, _N), ("malformed", _ASTRAY, "")),
    ("... a placeholder", {"earnings": [{"code": "QQA.US", "report_date": _F, "next": {"ticker": "-", "report_date": _N}}]}, ("malformed", _ASTRAY, _N), ("malformed", _ASTRAY, "")),
    ("... another placeholder", {"earnings": [{"code": "QQA.US", "report_date": _F, "next": {"symbol": "#N/A", "report_date": _N}}]}, ("malformed", _ASTRAY, _N), ("malformed", _ASTRAY, "")),
    ("... its parent's own ticker", {"earnings": [{"code": "QQA.US", "report_date": _F, "next": {"ticker": "QQA", "report_date": _N}}]}, ("malformed", _ASTRAY, _N), ("malformed", _ASTRAY, "")),
    ("... two names, neither a code", {"earnings": [{"code": "QQA.US", "report_date": _F, "next": {"code": None, "symbol": "", "report_date": _N}}]}, ("malformed", _ASTRAY, _N), ("malformed", _ASTRAY, "")),
    ("... in a box", {"earnings": [{"code": "QQA.US", "report_date": _F, "next": {"ticker": [None], "report_date": _N}}]}, ("malformed", _ASTRAY, _N), ("malformed", _ASTRAY, "")),
    ("... two reports down", {"earnings": [{"code": "QQA.US", "report_date": _F, "next": {"ticker": None, "report_date": _F, "next": {"report_date": _N}}}]}, ("malformed", _ASTRAY, _N), ("malformed", _ASTRAY, "")),
    ("... the other requested security's ticker: of two securities", {"earnings": [{"code": "QQA.US", "report_date": _F, "next": {"ticker": "QQB", "report_date": _N}}]}, ("malformed", _ASTRAY, _F), ("malformed", _ASTRAY, "")),
    ("... a text that is no code: whose it is cannot be told", {"earnings": [{"code": "QQA.US", "report_date": _F, "next": {"ticker": "common stock", "report_date": _N}}]}, ("malformed", _ASTRAY, _F), ("malformed", _ASTRAY, "")),
    ("... a code of its own: an explicitly identified child", {"earnings": [{"code": "QQA.US", "report_date": _F, "next": {"code": "QQB.US", "report_date": _N}}]}, ("malformed", _ASTRAY, _F), ("malformed", _ASTRAY, _N)),
    # C. only a uniquely resolved parent passes its identity down
    ("a parent that names two securities: its unnamed child is nobody's", {"earnings": [{"code": "QQA.US", "ticker": "QQB.US", "next": {"report_date": _N}}]}, ("malformed", _ASTRAY, ""), ("malformed", _ASTRAY, "")),
    ("... the names exchanged", {"earnings": [{"code": "QQB.US", "ticker": "QQA.US", "next": {"report_date": _N}}]}, ("malformed", _ASTRAY, ""), ("malformed", _ASTRAY, "")),
    ("... a child that names itself is still its own", {"earnings": [{"code": "QQA.US", "ticker": "QQB.US", "next": {"code": "QQA.US", "report_date": _N}}]}, ("malformed", _ASTRAY, _N), ("malformed", _ASTRAY, "")),
    ("a parent of one security, its child under another security's key: of two", {"earnings": [{"code": "QQA.US", "report_date": _F, "QQB.US": {"report_date": _N}}]}, ("malformed", _ASTRAY, _F), ("malformed", _ASTRAY, "")),
    ("a key of one security above a parent of another: the unnamed child is of two", {"earnings": {"QQB.US": {"code": "QQA.US", "data": {"report_date": _N}}}}, ("malformed", _ASTRAY, ""), ("malformed", _ASTRAY, "")),
    ("a parent that was not asked: its child is that stranger's", {"earnings": [{"code": "QQX.US", "report_date": _F, "next": {"report_date": _N}}]}, ("malformed", _ASTRAY, ""), ("malformed", _ASTRAY, "")),
    ("an unnamed object between the parent and the report keeps the parent's identity", {"earnings": [{"code": "QQA.US", "data": {"x": [{"report_date": _N}]}}]}, ("malformed", _ASTRAY, _N), ("malformed", _ASTRAY, ""))])
def test_zc1_one_resolver_for_what_a_report_inherits(name, payload, a, b):
    """P1-2 of 6c6d7cee. A: "The answer itself names the security ... The ordinary-list path disconnects the entries from the identity of
    their enclosing object." B: "A placeholder inside a child report ... Determine inheritance from the usable identities, including the
    existing placeholder and own-ticker rules. Field presence alone cannot decide inheritance." C: "A conflicting parent ... Both
    requested securities must be malformed, with the date assigned to neither. An explicitly identified child can still establish its
    own identity." Ruling 1: "Only a uniquely resolved parent can pass its identity down. Apply the placeholder rules and include the
    named root object." Every identity around a report - its own names, the code keys above it, and what it inherits - goes to the one
    reading of names, which says whose it is."""
    got = cp._earnings_read(payload, ["QQA.US", "QQB.US"], TODAY)
    assert (got["QQA.US"], got["QQB.US"]) == (a, b), (name, got)


@pytest.mark.parametrize("name,box,b_day", [
    ("an object that names another security, with a fiscal date", {"code": "QQA.US", "date": _N}, ""),
    ("the same under that security's code as a key", {"QQA.US": {"date": _N}}, ""),
    ("a day under that security's code as a key", {"QQA.US": _N}, ""),
    ("days in a list under that key", {"QQA.US": [_N]}, ""),
    ("a null report date of that security", {"code": "QQA.US", "report_date": None}, ""),
    ("a day under the entry's own code as a key: identified, and no value of the date", {"QQB.US": _N}, ""),
    ("a value of the entry's own, and the named object after it", [_F, {"code": "QQA.US", "date": _N}], _F),
    ("the named object two boxes down", [[{"code": "QQA.US", "date": _N}]], "")])
def test_zc3_an_identified_object_in_a_report_date_dates_nobody_and_is_no_report_of_its_issuer(name, box, b_day):
    """P1-3 of 6c6d7cee: "A named object inside a report date can still authorize its own issuer ... The fiscal date establishes no
    announcement date. However, the object identifies QQA inside a report-date field and supplies no valid report date for it. QQA must
    also be malformed. Its authenticated 12th survives." And the keyed form: "Inside QQB's report_date, this gives QQB the fiscal date.
    Neither security should receive that date." With QQA's own, honest entry beside it: QQA is not answered."""
    got = cp._earnings_read({"earnings": [{"code": "QQB.US", "report_date": box}, {"code": "QQA.US", "report_date": _F}]}, ["QQA.US", "QQB.US"], TODAY)
    assert got["QQA.US"][0] == "malformed" and got["QQA.US"][2] == _F, (name, got)          # its own entry's day stands; the 12th is nobody's report date
    assert got["QQB.US"][0] == "malformed" and got["QQB.US"][2] == b_day, (name, got)
    alone = cp._earnings_read({"earnings": [{"code": "QQB.US", "report_date": box}]}, ["QQA.US", "QQB.US"], TODAY)
    assert all(v[0] == "malformed" and v[2] == (b_day if c == "QQB.US" else "") for c, v in alone.items()), (name, alone)


@pytest.mark.parametrize("name,payload,a,b", [
    ("named with a fiscal date, beside the list", {"earnings": [{"code": "QQA.US", "report_date": _F}], "data": {"code": "QQA.US", "date": _N}}, ("malformed", _ASTRAY, _F), ("malformed", _ASTRAY, "")),
    ("... inside another security's entry", {"earnings": [{"code": "QQB.US", "report_date": _F, "data": {"code": "QQA.US", "date": _N}}, {"code": "QQA.US", "report_date": _F}]},
     ("malformed", _ASTRAY, _F), ("malformed", _ASTRAY, _F)),
    ("... in a list beside an empty list", {"earnings": [], "data": [{"symbol": "QQA.US"}]}, ("malformed", _ASTRAY, ""), ("malformed", _ASTRAY, "")),
    ("under its code as a key, beside the list", {"earnings": [{"code": "QQA.US", "report_date": _F}], "QQA.US": {"date": _N}}, ("malformed", _ASTRAY, _F), ("malformed", _ASTRAY, "")),
    ("under its code as a key, in the list's place", {"earnings": {"QQA.US": {"date": _N}}}, ("malformed", _ASTRAY, ""), ("malformed", _ASTRAY, "")),
    ("under another security's key inside its own report", {"earnings": [{"code": "QQA.US", "report_date": _F, "QQB.US": {"date": _N}}]}, ("malformed", _ASTRAY, _F), ("malformed", _ASTRAY, "")),
    ("the name alone in the list's place (as before)", {"earnings": {"code": "QQA.US"}}, ("malformed", _ASTRAY, ""), ("malformed", _ASTRAY, "")),
    # ... and what is no identified object: an error's own words, and the answer's own names
    ("an error's words in the list's place: a failure, as before", {"earnings": {"code": 429, "message": "synthetic limit"}}, ("failed", "not an earnings list", ""), ("failed", "not an earnings list", "")),
    ("an error's words beside an empty list: they name nothing", {"earnings": [], "data": {"code": 429, "symbol": None}}, ("answered", "", ""), ("answered", "", "")),
    ("the answer names a security and has no list: nothing is found in it", {"code": "QQA.US", "date": _N}, ("failed", "not an earnings list", ""), ("failed", "not an earnings list", ""))])
def test_zc3_an_identified_object_without_a_report_date_is_no_report_of_its_issuer_wherever_it_stands(name, payload, a, b):
    """P1-3 of 6c6d7cee, taken to every place that the examination reaches: "the object identifies QQA ... and supplies no valid
    report date for it. QQA must also be malformed." An object that gives a name which is a text, or stands under a security's code,
    and gives no report date is a report of its issuer that has no date - inside a report date, beside the list, inside an entry. The
    issuer is not answered by the honest entry beside it; what was known of it does not clear."""
    got = cp._earnings_read(payload, ["QQA.US", "QQB.US"], TODAY)
    assert (got["QQA.US"], got["QQB.US"]) == (a, b), (name, got)


@pytest.mark.parametrize("name,body", [
    ("named with a fiscal date beside the list, its own entry with a far day", '{"earnings":[{"code":"QQA.US","report_date":"2026-12-24"}],"data":{"code":"QQA.US","date":"2026-11-10"}}'),
    ("the same inside the report date of another's entry", '{"earnings":[{"code":"QQH.US","report_date":{"code":"QQA.US","date":"2026-11-10"}},{"code":"QQA.US","report_date":"2026-12-24"}]}'),
    ("under its code as a key inside that report date", '{"earnings":[{"code":"QQH.US","report_date":{"QQA.US":{"date":"2026-11-10"}}},{"code":"QQA.US","report_date":"2026-12-24"}]}')])
def test_zc3_the_same_through_the_transport(name, body, monkeypatch):
    """... through the transport, on a page that knew the 12th: the answer's far day does not replace it - the 12th stands and blocks."""
    known = prior_page(("QQA.US", "2026-11-12"), at=EVE)
    code, grid, _w = synced(monkeypatch, raw(body), today=NINTH, calendar=[list(r) for r in known], run_of=ran(known, ("QQA.US",)), main=("QQA.US",), held_=())
    seen, kind = cut_reads(grid, monkeypatch)
    assert code == 0 and grid[1][1] == _N and pp.earnings_answer(grid[1][6])["outcome"] == "malformed" and seen["QQA.US"]["earn"] == "BLOCK" and kind["QQA.US"] != "PICK", name


@pytest.mark.parametrize("name,body,outcome", [
    ("the answer names the security, under the list's name in another case", '{"code":"QQA.US","Earnings":[{"report_date":"2026-11-12"}]}', "malformed"),
    ("... and under its own name", '{"code":"QQA.US","earnings":[{"report_date":"2026-11-12"}]}', "malformed"),
    ("a null for a name in a report inside the entry", '{"earnings":[{"code":"QQA.US","report_date":"2026-12-24","next":{"ticker":null,"report_date":"2026-11-12"}}]}', "malformed")])
def test_zc1_the_same_through_the_transport(name, body, outcome, monkeypatch):
    """P1-2 A and B through the transport, on a page that knew 24 December: the 12th stands on the row and blocks."""
    known = prior_page(("QQA.US", "2026-12-24"), at=EVE)
    code, grid, _w = synced(monkeypatch, raw(body), today=NINTH, calendar=[list(r) for r in known], run_of=ran(known, ("QQA.US",)), main=("QQA.US",), held_=())
    seen, kind = cut_reads(grid, monkeypatch)
    assert code == 0 and grid[1][1] == _N and pp.earnings_answer(grid[1][6])["outcome"] == outcome and seen["QQA.US"]["earn"] == "BLOCK" and kind["QQA.US"] != "PICK", name


@pytest.mark.parametrize("venue", ["IS", "LS"])
@pytest.mark.parametrize("written", ["QQA-%s.US", "QQA-%s"])
@pytest.mark.parametrize("order", [0, 1])
def test_zc2_an_alias_is_excluded_by_the_security_that_it_names(venue, written, order, monkeypatch):
    """P1-1 of 6c6d7cee: "The untranslated alias still crosses securities under a dashed spelling. The exclusion checks literal request
    codes. Elsewhere the calendar correctly treats dash and dot as equivalent class spellings ... Exclude untranslated aliases by the
    normalized security identity of every request made in the run, before separating venue batches." The page's US class share, written
    with a dash - with or without its venue - is the security that the listing's untranslated code names."""
    as_the_workflow_asks(monkeypatch)
    listing, us = "QQA." + venue, written % venue
    names = (listing, us) if order else (us, listing)
    lc, uc = cp.request_code(listing), cp.request_code(us)
    before = each({lc: _N, uc: _F})
    after = each({lc: {"code": "QQA.%s.US" % venue, "report_date": _F}, uc: _F})      # the listing's answer names the US class share's code
    grid = runs(monkeypatch, (names, dict(respond=before, today=EIGHTH, day=EIGHTH)), (names, dict(respond=after, today=NINTH, day=NINTH)))
    rows = {r[0]: r for r in grid[1:]}
    assert rows[listing][1] == _N and pp.earnings_answer(rows[listing][6])["outcome"] != "answered" and rows[us][1] == _F, (venue, written, order)


def test_zc4_the_record_establishes_the_names_of_its_harvest_on_a_changed_tab():
    """P1-4 of 6c6d7cee: "I verified that the recorded harvest count and digest still match the unchanged symbol column ... There is
    sufficient evidence to distinguish these names from junk. Use that evidence where it establishes the names." The names of the tab's
    symbol column - all of them, or the first as many as the run harvested, which it writes before the rows that it only carries - that
    have the record's count and digest are that run's harvest, whatever was written into the other cells; no others are."""
    head = list(sync.HEADERS)
    page = [head, ["QQA", "", "", "", "", "", ""], ["QQB.US", "2026-12-24", "", "", "", "", ""]]
    record = sync.harvest_record([("Top_10_Investments", 2)], ["QQA", "QQB.US"], "2026-11-08 15:16", True, page[1:])
    assert sync.harvest_names(page, record) == ["QQA", "QQB.US"]
    dated = [list(r) for r in page]
    dated[1][1] = "2026-11-12"                                                # a person writes a date: the names are the harvest's still
    assert sync.harvest_names(dated, record) == ["QQA", "QQB.US"]
    carried = dated + [["QQC", "2026-12-28", "", "", "", "", ""]]            # a row that the run only carried stands after its harvest
    assert sync.harvest_names(carried, record) == ["QQA", "QQB.US"]
    assert sync.harvest_names([carried[0], carried[3], carried[1], carried[2]], record) == []      # ... and not before it: nothing is established
    renamed = [list(r) for r in dated]
    renamed[1][0] = "FORECAST"
    assert sync.harvest_names(renamed, record) == []                          # a name was changed: the digest establishes nothing of this tab
    assert sync.harvest_names(dated[:2], record) == []                        # a row is gone
    assert sync.harvest_names(dated, None) == [] and sync.harvest_names(dated, {"harvest": {"symbols": 2}}) == [] and sync.harvest_names([], record) == []
    assert sync.harvest_names(dated, {"harvest": dict(record["harvest"], symbols=True)}) == []
    # ... and from this version on the record NAMES its harvested names that have no venue - only those, and only when there are any
    assert record["harvest"]["bare"] == ["QQA"]
    assert "bare" not in sync.harvest_record([("Top_10_Investments", 1)], ["QQB.US"], "2026-11-08 15:16", True)["harvest"]
    many = ["QQ%03d" % n for n in range(400)]                                 # (P2 of ac0eff29) the list has the record's own room, and no limit of its own
    assert sync.harvest_record([("Top_10_Investments", 400)], many, "2026-11-08 15:16", True)["harvest"]["bare"] == many


@pytest.mark.parametrize("renamed", ["FORECAST", "QQD.US"])
def test_zc4_the_record_names_its_bare_names_where_the_digest_establishes_nothing(renamed, monkeypatch, capsys):
    """... two names without a venue on the pages; a person writes a date into the row of one and RENAMES the row of the other. The
    symbol column is no longer the harvest's, and the digest establishes nothing - the record's own list of its bare names does: the
    dated row of the unchanged name outlives a day on which no page lists it."""
    as_the_workflow_asks(monkeypatch)
    first = runs(monkeypatch, (("QQA", "QQD"), dict(respond=each({}), today=EIGHTH, day=EIGHTH)))
    record_ = ran(first, ("QQA", "QQD"))
    page = [list(r) for r in first]
    rows = {r[0]: n for n, r in enumerate(page)}
    page[rows["QQA"]][1] = _N
    page[rows["QQD"]][0] = renamed
    assert sync.harvest_names(page, pp.read_producer(record_, "calendar_sync")) == [] and pp.read_producer(record_, "calendar_sync")["harvest"]["bare"] == ["QQA", "QQD"]
    grid = runs(monkeypatch, (("QQB.US",), dict(respond=each({}), today=NINTH, day=NINTH, calendar=page, run_of=record_)),
                (("QQA.US",), dict(respond=earnings({}, status=503), yf=Yahoo({"Earnings Date": [D(2026, 12, 22)]}), today=TODAY, day=TODAY)))
    capsys.readouterr()
    seen, kind = cut_reads(grid, monkeypatch, names=("QQA.US", "QQB.US"))
    assert {r[0]: r for r in grid[1:]}["QQA.US"][1] == _N and seen["QQA.US"]["earn"] == "BLOCK" and kind["QQA.US"] != "PICK", renamed
    assert "FORECAST" not in {r[0] for r in grid[1:]}                         # ... and a row that the record does not name is junk still


@pytest.mark.parametrize("old", ["QQA", "QQA-B"])
@pytest.mark.parametrize("with_carried", [False, True])
@pytest.mark.parametrize("record_of", ["this version", "an earlier version"])
def test_zc4_a_dated_row_of_an_unchanged_name_outlives_an_absent_day(old, with_carried, record_of, monkeypatch, capsys):
    """P1-4 of 6c6d7cee, three publications: "8 Nov, QQA alone, honest empty answer. Authentic publication. After publication, change
    only B2 to 2026-11-12. Leave A2 and the record untouched. 9 Nov, QQB.US alone, honest empty answer. 10 Nov, QQA.US returns. Primary
    503, Yahoo 22 December. Actual CLEAR on 22 December, PICK, economic BUY. Required BLOCK on 12 November." with_carried: the first
    publication also carries a row of a security that had left the pages - the harvest is the first names of the tab, not all of them.
    record_of: the record that this version writes names the bare name; one of an earlier version does not, and its count and digest
    establish it."""
    as_the_workflow_asks(monkeypatch)
    us = old + ".US"
    steps = []
    if with_carried:                                                          # the day before: QQC.US is on the page with a report - and gone from it on the 8th
        steps.append(((old, "QQC.US"), dict(respond=each({cp.request_code("QQC.US"): "2026-12-28"}), today=EIGHTH - dt.timedelta(days=1), day=EIGHTH - dt.timedelta(days=1))))
    steps.append(((old,), dict(respond=each({}), today=EIGHTH, day=EIGHTH)))
    first = runs(monkeypatch, *steps)
    assert [r[0] for r in first[1:]] == ([old, "QQC.US"] if with_carried else [old]) and not first[1][1]
    record_ = ran(first, (old,)) if record_of == "this version" else ran(first, (old,), bare=None)      # an earlier version's record names no bare names: its count and digest alone
    page = [list(r) for r in first]
    page[1][1] = _N                                                           # a person writes the date; the name and the record are untouched
    assert sync.harvest_names(page, pp.read_producer(record_, "calendar_sync")) == [old]      # the record's count and digest establish the name on the changed tab
    assert (pp.read_producer(record_, "calendar_sync")["harvest"].get("bare") == [old]) == (record_of == "this version")
    grid = runs(monkeypatch, (("QQB.US",), dict(respond=each({}), today=NINTH, day=NINTH, calendar=page, run_of=record_)),
                ((us,), dict(respond=earnings({}, status=503), yf=Yahoo({"Earnings Date": [D(2026, 12, 22)]}), today=TODAY, day=TODAY)))
    capsys.readouterr()
    rows = {r[0]: r for r in grid[1:]}
    seen, kind = cut_reads(grid, monkeypatch, names=(us, "QQB.US"))
    assert rows[us][1] == _N and seen[us]["earn"] == "BLOCK" and kind[us] != "PICK", (old, with_carried)


@pytest.mark.parametrize("cell,day", [("11/13/2026", "2026-11-13"), ("2026-11-13 00:00:00", "2026-11-13"), ("2026-11-13", "2026-11-13"), ("1/5/2027", "2027-01-05"),
                                      ("2026-11-13T09:30", "2026-11-13"), ("2026-11-13junk", "2026-11-13"), ("about 11/13/2026 (est.)", "2026-11-13"),
                                      ("13 Nov 2026", None), ("11/13", None), ("", None), ("2026-13-45", None), ("2026-02-31", None), ("11/08/2026", None), (46200, None), (None, None)])
def test_zc5_a_cell_of_the_tab_is_read_as_the_plan_reads_it(cell, day, monkeypatch):
    """P1-5 of 6c6d7cee: "The plan and sync disagree about readable worksheet dates ... The sync drops a day that the plan has already
    recognized as inside the window. It then restores the later authenticated date. Use one worksheet-date interpretation for adverse
    evidence ... Keep the supplier's JSON date contract strict." What the plan reads in a cell of the tab, the sync reads - a day that
    has passed is not carried by either - and writes back as YYYY-MM-DD; an answer of the supplier is read strictly, as before."""
    monkeypatch.setattr(sync, "_today_riyadh", lambda: NINTH)
    plan = dp.parse_date(cell)
    assert sync._sheet_day(cell) == day and (day is None or plan.isoformat() == day), cell
    if plan is not None and day is None:
        assert plan < NINTH, cell                                              # the plan reads it, and it has passed
    head = list(sync.HEADERS)
    for col in (1, 3):                                                         # the report's cell, and the ex-dividend day's
        row = ["QQA.US", "", "", "", "", "", ""]
        row[col] = cell
        got = sync.parse_prior([head, row]).get("QQA.US", {})
        assert got.get("e" if col == 1 else "x") == day, (cell, col, got)
    if cell not in ("2026-11-13", "", None):                                   # the supplier's contract stays strict
        assert sync._future_date(cell) is None
        answer = cp._earnings_read({"earnings": [{"code": "QQA.US", "report_date": cell}]}, ["QQA.US"], TODAY)["QQA.US"]
        assert answer[0] == "malformed" and answer[2] == "", (cell, answer)


@pytest.mark.parametrize("cell", ["11/13/2026", "2026-11-13 00:00:00"])
@pytest.mark.parametrize("status,falls", [(200, None), (503, None), (503, "2026-12-22")])
def test_zc5_a_day_that_the_plan_reads_on_the_tab_is_kept_by_the_sync(cell, status, falls, monkeypatch, capsys):
    """... on the chain: QQA.US has an authenticated 24 December; a person writes the 13th into its cell in a form that the plan reads.
    Before the sync the plan blocks; after it - the primary empty, or out, with or without the fallback's later day - the 13th stands on
    the row as 2026-11-13 and the plan still blocks."""
    as_the_workflow_asks(monkeypatch)
    first = runs(monkeypatch, (("QQA.US",), dict(respond=each({"QQA.US": _F}), today=NINTH, day=NINTH)))
    record_ = ran(first, ("QQA.US",))
    page = [list(r) for r in first]
    page[1][1] = cell
    assert dp.read_earnings(page)["QQA.US"]["date"].isoformat() == "2026-11-13"
    yf = Yahoo({"Earnings Date": [D(*map(int, falls.split("-")))]}) if falls else None
    grid = runs(monkeypatch, (("QQA.US",), dict(respond=earnings({"earnings": []}, status=status), yf=yf, today=TODAY, day=TODAY, calendar=page, run_of=record_)))
    capsys.readouterr()
    seen, kind = cut_reads(grid, monkeypatch, names=("QQA.US",))
    assert grid[1][1] == "2026-11-13" and seen["QQA.US"]["earn"] == "BLOCK" and kind["QQA.US"] != "PICK", (cell, status, falls)


def _zc6_child(rnd):
    """A report for the 12th that names no code itself: no name, a missing value, a placeholder, its parent's ticker - plain or in a box."""
    return rnd.choice([
        lambda: {"report_date": _N},
        lambda: {"ticker": None, "report_date": _N},
        lambda: {"ticker": "-", "report_date": [_N]},
        lambda: {"symbol": "", "code": "#N/A", "report_date": _N},
        lambda: {"code": [None], "report_date": {"date": _N}},
        lambda: {"ticker": {"value": ""}, "report_date": ("given twice", _F, _N)}])()


def _zc6_between(rnd, inner):
    """What may stand between a parent and its child and name nothing."""
    kind = rnd.choice(["nothing", "nothing", "a list", "a list of more", "a key", "an object that names nothing"])
    return ([inner] if kind == "a list" else [None, inner, {}] if kind == "a list of more" else {rnd.choice(["items", "result", "0"]): inner} if kind == "a key"
            else {"note": "x", "data": inner} if kind == "an object that names nothing" else inner)


def _zc6_parent(rnd, inner, names):
    """A parent that gives `names` (name field -> value): a report, a named object, the answer itself - or, for one name, its code as a key."""
    kind = rnd.choice(["a report", "a named object", "the answer itself", "the answer, the child beside its list", "a report in the list's place"] + (
        ["its code as a key", "a report under its code"] if (len(names) == 1 and isinstance(next(iter(names.values())), str)) else []))
    sec = next(iter(names.values()))
    if kind == "a report":
        return {"earnings": [dict(names, report_date=_F, **{rnd.choice(["next", "data"]): inner})]}
    if kind == "a named object":
        return {"earnings": [dict(names, data=inner)]}
    if kind == "the answer itself":
        return dict(names, earnings=inner if isinstance(inner, list) else [inner])
    if kind == "the answer, the child beside its list":
        return dict(names, earnings=[], data=inner)
    if kind == "a report in the list's place":
        return {"earnings": dict(names, report_date=_F, later=inner)}
    if kind == "its code as a key":
        return {"earnings": {sec: inner}}
    return {sec: {"report_date": _F, "next": inner}}


@pytest.mark.parametrize("seed", [1359, 1360, 1361])
def test_zc6_what_a_report_inherits_drawn(seed):
    """P1-2 of 6c6d7cee, drawn: a report for the 12th that names no code itself (six shapes), under nothing or something that names
    nothing (up to two of five ways), inside a parent (seven kinds: a report, a named object, the answer itself, a code as a key ...).
    2,000 answers a seed for each of three parents. A parent that is QQA.US: QQA.US holds the 12th (or the examination was cut short,
    and says so). A parent that is QQB.US, or one that names both: QQA.US never does - and of a parent that names both, nobody does."""
    rnd = random.Random(seed)
    lost, taken, given_ = [], [], []
    for _ in range(2000):
        for parent in ({"code": "QQA.US"}, {"symbol": "QQB.US"}, rnd.choice([{"code": "QQA.US", "ticker": "QQB.US"}, {"code": "QQB.US", "symbol": "QQA.US"}, {"code": ["QQA.US", "QQB.US"]}])):
            inner = _zc6_child(rnd)
            for _n in range(rnd.randint(0, 2)):
                inner = _zc6_between(rnd, inner)
            payload = _zc6_parent(rnd, inner, parent)
            got = cp._earnings_read(payload, ["QQA.US", "QQB.US"], TODAY)
            a, b = got["QQA.US"], got["QQB.US"]
            if parent == {"code": "QQA.US"}:
                if a[2] != _N and (a[0] != "malformed" or _za3_depth(payload) <= 6):
                    lost.append((got, payload))
                if b[2] == _N:
                    given_.append((got, payload))
            elif len(parent) == 1 and not isinstance(next(iter(parent.values())), list):
                if a[2] == _N:
                    taken.append((got, payload))
            elif _N in (a[2], b[2]) or "answered" in (a[0], b[0]):
                given_.append((got, payload))
    assert not lost, "%d answer(s) lost the day of QQA.US's child; the first: %r" % (len(lost), lost[0])
    assert not taken, "%d answer(s) gave QQB.US's child's day to QQA.US; the first: %r" % (len(taken), taken[0])
    assert not given_, "%d answer(s) gave a day that is another's or nobody's; the first: %r" % (len(given_), given_[0])


# ----------------------------------------------------------------------------------------------------------------------------------- #
# After ChatGPT's review of ac0eff29 (the fourteenth): "All five previous P1 corrections and A, B and C pass their original cases. The
# single identity resolver is the right direction. I found three remaining blockers and one capacity issue." Its 42 cases stand in
# tests/test_calendar_review_ac0eff29.py as they were given. "I recommend keeping the next change narrow. Carry security-key context
# through list containers. Preserve the roles of fields inside boxed identities. Use the plan's header selection for prior-calendar
# recovery and refuse unresolved ambiguity."
# ----------------------------------------------------------------------------------------------------------------------------------- #
_FISCAL = {"date": "2026-09-30"}


@pytest.mark.parametrize("name,payload,a,b", [
    ("a fiscal-only object in a list under the security's key, beside the list", {"earnings": [{"code": "QQA.US", "report_date": _F}], "QQA.US": [_FISCAL]}, ("malformed", _ASTRAY, _F), ("malformed", _ASTRAY, "")),
    ("... through two lists", {"earnings": [{"code": "QQA.US", "report_date": _F}], "QQA.US": [[_FISCAL]]}, ("malformed", _ASTRAY, _F), ("malformed", _ASTRAY, "")),
    ("... through a field that was given twice", {"earnings": [{"code": "QQA.US", "report_date": _F}], "QQA.US": ("given twice", [_FISCAL], [])}, ("malformed", _ASTRAY, _F), ("malformed", _ASTRAY, "")),
    ("... inside its own entry", {"earnings": [{"code": "QQA.US", "report_date": _F, "QQA.US": [_FISCAL]}]}, ("malformed", _ASTRAY, _F), ("malformed", _ASTRAY, "")),
    ("... inside another security's entry", {"earnings": [{"code": "QQB.US", "report_date": _F, "QQA.US": [_FISCAL]}, {"code": "QQA.US", "report_date": _F}]},
     ("malformed", _ASTRAY, _F), ("malformed", _ASTRAY, _F)),
    ("... under data", {"earnings": [{"code": "QQA.US", "report_date": _F}], "data": {"QQA.US": [_FISCAL]}}, ("malformed", _ASTRAY, _F), ("malformed", _ASTRAY, "")),
    ("... in a list inside another's report date", {"earnings": [{"code": "QQB.US", "report_date": {"QQA.US": [_FISCAL]}}, {"code": "QQA.US", "report_date": _F}]},
     ("malformed", _ASTRAY, _F), ("malformed", _ASTRAY, "")),
    # ... and what a list under a key does NOT make: an object of a list that is under NO security's key, a report (it has its own rule), a plain value
    ("an unnamed object in a list under a key that is no code: nothing", {"earnings": [{"code": "QQA.US", "report_date": _F}], "data": [_FISCAL]}, ("answered", "", _F), ("answered", "", "")),
    ("an object of the list that holds the fiscal one under a key of its own: it is the key's, whatever it holds", {"earnings": [{"code": "QQA.US", "report_date": _F}], "QQA.US": [{"x": _FISCAL}]},
     ("malformed", _ASTRAY, _F), ("malformed", _ASTRAY, "")),
    ("a report in a list under the security's key: a report of its own, read", {"earnings": [], "QQA.US": [{"report_date": _N}]}, ("malformed", _ASTRAY, _N), ("malformed", _ASTRAY, "")),
    ("plain values in a list under the security's key: they say nothing", {"earnings": [{"code": "QQA.US", "report_date": _F}], "QQA.US": ["x", 5, None]}, ("answered", "", _F), ("answered", "", ""))])
def test_zd1_a_security_key_names_the_objects_of_a_list_under_it(name, payload, a, b):
    """P1-1 of ac0eff29: "A list wrapper removes the identity of a dateless report ... The cause is that told propagates to a dictionary
    immediately under the security key. A list between the key and the object loses that information. Keep the enclosing security
    identity through lists until the relevant object is examined. The fiscal date itself still establishes no announcement date." """
    got = cp._earnings_read(payload, ["QQA.US", "QQB.US"], TODAY)
    assert (got["QQA.US"], got["QQB.US"]) == (a, b), (name, got)


_NAMED_SO = "the answer holds an entry with a name that is no name"


@pytest.mark.parametrize("other", ["QQB.US", "USB.US", "US.US", "USFD.US", "QQAC.US", "CORP.US"])
@pytest.mark.parametrize("name,box,want", [
    # an object: its security keys, its identifier fields, and of every other field only a whole code
    ("the code under a field that is no identifier, the exchange and the company's name beside it", {"value": "QQA.US", "exchange": "US", "name": "QQA Corp"}, ("malformed", _NAMED_SO, _N)),
    ("the code as a key of the box", {"QQA.US": {"exchange": "US"}}, ("malformed", _NAMED_SO, _N)),
    ("the code in an identifier field of the box", {"symbol": "QQA.US", "exchange": "US", "currency": "USD"}, ("malformed", _NAMED_SO, _N)),
    ("... and its own ticker in another identifier field", {"code": "QQA.US", "ticker": "QQA", "type": "Common Stock"}, ("malformed", _NAMED_SO, _N)),
    ("a ticker without its venue under a field that is no identifier: description", {"value": "QQA.US", "short": "QQA", "listing": "QQ"}, ("malformed", _NAMED_SO, _N)),
    ("a report inside the box is no part of the name", {"value": "QQA.US", "next": {"code": "QQH.US", "report_date": _F}}, ("malformed", _ASTRAY, _N)),
    ("... nor an unnamed one, which is the entry's own", {"value": "QQA.US", "next": {"report_date": _F}}, ("malformed", _ASTRAY, _N)),
    ("only description: the box names no code", {"exchange": "US", "name": "QQA Corp"}, ("malformed", _NONE, "")),
    ("a ticker without its venue under a field that is no identifier, and the exchange: description, the box names no code", {"value": "QQA", "exchange": "US"}, ("malformed", _NONE, "")),
    ("a ticker without its venue in an identifier field, and no code: whose it is cannot be told", {"ticker": "QQA", "exchange": "US"}, ("malformed", _UNTOLD, ""))])
def test_zd2_a_boxed_name_is_read_by_the_roles_of_its_fields_whatever_else_is_asked(name, box, want, other):
    """P1-2 of ac0eff29 (A, C; ruling 4): "Your own example changes with the batch ... US is being considered a ticker or the beginning
    of a ticker. Here it is explicitly the exchange. Adding an unrelated security to a batch cannot remove QQA's known report."
    "Preserve the structural role of values when reading a boxed name. Recognize explicit identifier fields and security keys. Keep
    exchange and descriptive metadata separate. Stop borrowing identifiers when entering a separately identified report. Continue to
    mark the enclosing boxed name malformed." The same answer, with six other securities asked beside QQA.US - one whose ticker IS the
    exchange's text, three that begin with it or with the company's words: QQA.US reads the same."""
    for batch in (["QQA.US", other], [other, "QQA.US"]):
        got = cp._earnings_read({"earnings": [{"code": box, "report_date": _N}]}, batch, TODAY)
        assert got["QQA.US"] == want and got[other][2] == "", (name, batch, got)
        if want[1] == _NAMED_SO:
            assert got[other][:2] == ("failed", _NAMED_SO), (name, batch, got)      # nothing but the name is amiss: no report was found beside the entry


@pytest.mark.parametrize("name,box,why", [
    ("another security's key around this one's code", {"QQB.US": {"code": "QQA.US"}}, _TWO),
    ("this security's key around another's code", {"QQA.US": {"symbol": "QQB.US"}}, _TWO),
    ("two securities' keys", {"QQA.US": {}, "QQB.US": {}}, _TWO),
    ("two codes in a list", ["QQA.US", "QQB.US"], _TWO),
    ("a whole code of another security under a field that is no identifier", {"value": "QQA.US", "parent": "QQB.US"}, _TWO),
    ("the other security's ticker in an identifier field of the box", {"code": "QQA.US", "ticker": "QQB"}, _TWO),
    ("a code that was not asked as a key around this one's", {"QQX.US": {"code": "QQA.US"}}, _TWO)])
def test_zd2_two_securities_in_a_boxed_name_establish_no_issuer(name, box, why):
    """P1-2 of ac0eff29 (B): "Security keys inside the name box are ignored ... The converse also fails. The reader assigns the date to
    QQA. There are two conflicting securities, so neither should receive it." """
    got = cp._earnings_read({"earnings": [{"code": box, "report_date": _N}]}, ["QQA.US", "QQB.US"], TODAY)
    assert all(v == ("malformed", why, "") for v in got.values()), (name, got)
    # ... and with the other security not asked, the report is not QQA.US's either: an identifier field keeps the plain rules
    alone = cp._earnings_read({"earnings": [{"code": box, "report_date": _N}]}, ["QQA.US", "QQH.US"], TODAY)
    assert alone["QQA.US"][2] == "" and alone["QQA.US"][0] != "answered", (name, alone)


def _zd3_tab(change):
    """The tab that a run left, QQA.US with an authenticated 24 December - and what a person did to it: the 12th written into B2, and
    the header changed in one of the reviewed ways."""
    tab = [list(sync.HEADERS), ["QQA.US", _N, 3, "", "", "2026-11-08 15:16", "EODHD via calendar_provider [earnings: answered at 2026-11-08 15:16]"]]
    if change == "a row above the header":
        tab.insert(0, ["Symbol", "Comment"])
    elif change == "five blank rows":
        tab[:0] = [[] for _ in range(5)]
    elif change == "seven rows above":
        tab[:0] = [["Calendar"], [], ["as of"], [], [], [], []]
    elif change == "the ex-dividend header renamed Next Earnings Notes":
        tab[0][3] = "Next Earnings Notes"
    elif change == "a second Next Earnings Date":
        tab[0][3] = "Next Earnings Date"
        tab[1][3] = _F
    elif change == "a second Symbol column":
        tab[0][4], tab[1][4] = "Symbol", "QQH.US"
    return tab


@pytest.mark.parametrize("change", ["nothing", "a row above the header", "five blank rows", "seven rows above", "the ex-dividend header renamed Next Earnings Notes",
                                    "a second Next Earnings Date", "a second Symbol column"])
def test_zd3_the_prior_tab_is_read_where_and_as_the_plan_reads_it(change, monkeypatch):
    """P1-3 of ac0eff29: "Worksheet date agreement still depends on choosing the same header ... The plan finds the first header in eight
    rows with both required columns and reads the exact date column. The sync selects the first Symbol header within five rows and lets
    the last column containing next earnings win. Sharing the date parser fixed one half of the worksheet boundary. Share the header
    selection as well." Whatever was done to the header: the day that the plan reads of QQA.US is the day that the sync reads."""
    monkeypatch.setattr(sync, "_today_riyadh", lambda: NINTH)
    tab = _zd3_tab(change)
    plan = dp.read_earnings(tab)
    assert plan["QQA.US"]["date"].isoformat() == _N, change                    # the plan blocks on the 12th
    prior = sync.parse_prior(tab)
    assert prior["QQA.US"]["e"] == _N and set(prior) == set(plan), (change, prior)
    h, col = dp.table_index(tab, ("Symbol", "Days To Earnings"))
    assert sync._prior_table(tab)[:3] == (h, col["Symbol"], col["Next Earnings Date"]), change
    record = sync.harvest_record([("Top_10_Investments", 1)], ["QQA.US"], "2026-11-08 15:16", True)      # ... and so are the names that the record's count and digest establish
    assert sync.harvest_names(tab, record) == ["QQA.US"], change


def test_zd3_a_tab_that_the_plan_cannot_read_is_read_as_before(monkeypatch):
    """... and only where the plan finds NO table - it then reads nothing of the tab: no date, and no block that could be lost - is
    the tab read as before: by the first row of the top five that has a Symbol, and the columns by their kind."""
    monkeypatch.setattr(sync, "_today_riyadh", lambda: NINTH)
    old = [["Symbol", "Next Earnings Date", "Ex-Div Date"], ["QQA.US", _N, _F]]      # no Days To Earnings: no table of the plan's
    assert dp.read_earnings(old) == {} and sync._prior_table(old) == (0, 0, 1, 2, -1, -1, -1, False)      # (since a23f06d2's review: the count's column, and whether the earnings column was found by likeness)
    assert (sync.parse_prior(old)["QQA.US"]["e"], sync.parse_prior(old)["QQA.US"]["x"]) == (_N, _F)
    deep = [[] for _ in range(8)] + [list(sync.HEADERS), ["QQA.US", _N, 3, "", "", "", ""]]      # the header below the plan's eight rows: neither reads it
    assert dp.read_earnings(deep) == {} and sync.parse_prior(deep) == {} and sync.harvest_names(deep, {"harvest": {"symbols": 1, "keys": "x"}}) == []


@pytest.mark.parametrize("change", ["a row above the header", "five blank rows", "the ex-dividend header renamed Next Earnings Notes", "a second Next Earnings Date"])
@pytest.mark.parametrize("status,falls", [(200, None), (503, "2026-12-22")])
def test_zd3_a_changed_header_does_not_let_the_record_restore_the_later_day(change, status, falls, monkeypatch, capsys):
    """... on the chain: QQA.US has an authenticated 24 December; the 12th is written into its cell and the header is changed. The
    primary is empty, or out with the fallback's later day: the 12th stands on the page that the run writes, and the plan blocks."""
    as_the_workflow_asks(monkeypatch)
    first = runs(monkeypatch, (("QQA.US",), dict(respond=each({"QQA.US": _F}), today=NINTH, day=NINTH)))
    record_ = ran(first, ("QQA.US",))
    page = [list(r) for r in first]
    page[1][1] = _N
    if change == "a row above the header":
        page.insert(0, ["Symbol", "Comment"])
    elif change == "five blank rows":
        page[:0] = [[] for _ in range(5)]
    else:
        page[0][3] = "Next Earnings Notes" if "Notes" in change else "Next Earnings Date"
    yf = Yahoo({"Earnings Date": [D(*map(int, falls.split("-")))]}) if falls else None
    code, grid, _w = synced(monkeypatch, earnings({"earnings": []}, status=status), yf=yf, main=("QQA.US",), held_=(), calendar=page, run_of=record_, day=TODAY, today=TODAY)
    capsys.readouterr()
    seen, kind = cut_reads(grid, monkeypatch, names=("QQA.US",))
    assert code == 0 and grid[0] == list(sync.HEADERS)[:len(grid[0])] and grid[1][1] == _N and seen["QQA.US"]["earn"] == "BLOCK" and kind["QQA.US"] != "PICK", (change, status)


def test_zd4_the_plan_s_file_is_part_of_the_calendar_producer_s_record():
    """The fourteenth review's note for O1: "_sheet_day() now imports scripts/daily_plan.py. Include that file in the calendar
    producer's registered code identity." The record of a calendar run names the plan's file with the sync's and the provider's."""
    assert {"scripts/run_calendar_sync.py", "core/providers/calendar_provider.py", "scripts/daily_plan.py"} <= set(pp.PRODUCERS["calendar_sync"])
    assert sync._plan() is dp or sync._plan().__name__ == "scripts.daily_plan"


# ---- after ChatGPT's review of a23f06d2 (the fifteenth HOLD: three P1, one P2; its 27 cases are imported at the end) ----

def _ze1_page(page, b1=None, b2=None, c2=None, c1=None, d1=None):
    """What a person did to the tab that a run left: its earnings header (B1), the date under it (B2) and the count beside it (C2), the
    count's header (C1), the header of the ex-dividend column (D1)."""
    page = [list(r) for r in page]
    for (r, c), value in (((0, 1), b1), ((1, 1), b2), ((1, 2), c2), ((0, 2), c1), ((0, 3), d1)):
        if value is not None:
            page[r][c] = value
    return page


@pytest.mark.parametrize("status", [200, 503])
@pytest.mark.parametrize("name,done,want", [
    # a column that is recognized by likeness, alone: its day is carried - for blocking only
    ("the earnings header renamed, the 12th under it and a count of 2", dict(b1="Next Earnings", b2=_N, c2=2), "BLOCK"),
    ("the header in another case and spacing", dict(b1="NEXT  EARNINGS DATE", b2=_N, c2=2), "BLOCK"),
    ("... and no count on the row: there is nothing to answer, and the day is carried all the same", dict(b1="Next Earnings", b2=_N, c2=""), "BLOCK"),
    # a count that nothing answers: nothing is published
    ("two columns alike", dict(b1="Next Earnings", d1="Next Earnings Notes", b2=_N, c2=2), 2),
    ("no column alike", dict(b1="Report", b2=_N, c2=2), 2),
    ("the column alike holds a LATER day than the count says", dict(b1="Next Earnings", c2=2), 2),
    ("the date erased under the plan's own header, the count changed by hand", dict(b2="", c2=2), 2),
    ("a date that is none under the plan's own header", dict(b2="soon", c2=2), 2),
    ("no table of the plan's - the count's header in another case - and no date column", dict(b1="Report", c1="days to earnings", b2=_N, c2=2), 2),
    # nothing adverse stands on the tab alone: the record's own copy is restored, as before
    ("the date erased, the count as the run wrote it: the record's own", dict(b2=""), "RECORD"),
    ("no column alike and no count", dict(b1="Report", c2=""), "RECORD"),
    ("a count below nought blocks nothing at the plan", dict(b1="Report", c2=-1), "RECORD")])
def test_ze1_a_count_that_stands_alone_is_carried_or_refused(monkeypatch, capsys, name, done, want, status):
    """P1-1 of a23f06d2 - a regression of that step: "The new sync finds the plan's header, obtains -1 for the date column, discards the
    nearer report and restores 24 December from the producer record." "A changed table with a readable near count and a missing or
    ambiguous date column must preserve the adverse evidence or refuse publication. A uniquely recognizable spelling of the earnings-date
    column can be used for blocking only. Otherwise exit 2 with no writes. Do not manufacture an announcement date from a count alone."
    On the 9th QQA.US has an authenticated 24 December; a person then changes the tab; the next run, on the 10th, gets an honest empty
    answer or a 503."""
    as_the_workflow_asks(monkeypatch)
    original = runs(monkeypatch, (("QQA.US",), dict(respond=each({"QQA.US": _F}), day=NINTH, today=NINTH)))
    assert original[1][:3] == ["QQA.US", _F, 45]
    page = _ze1_page(original, **done)
    capsys.readouterr()
    code, grid, writes = synced(monkeypatch, earnings({"earnings": []}, status=status), main=("QQA.US",), held_=(), calendar=[list(r) for r in page],
                                run_of=ran(original, ("QQA.US",)), day=TODAY, today=TODAY)
    said = capsys.readouterr().err
    if want == 2:
        assert code == 2 and not writes and grid == page and "count the days to a report and give no date that answers the count (row 2: QQA.US)" in said, (name, code)
        return
    assert code == 0 and writes == 1 and "count the days to a report" not in said, (name, code)
    seen, kind = cut_reads(grid, monkeypatch, names=("QQA.US",))
    note = pp.earnings_answer(grid[1][6])
    if want == "BLOCK":      # the tab's nearer day: kept WITHOUT a time - it blocks, and it could clear nothing
        assert grid[1][:3] == ["QQA.US", _N, 2] and (note["kept"], note["kept_from"]) == (True, None), (name, grid[1])
        assert seen["QQA.US"]["earn"] == "BLOCK" and kind["QQA.US"] != "PICK", name
    else:
        assert grid[1][:3] == ["QQA.US", _F, 44] and (note["kept"], note["kept_from"]) == (True, EVE), (name, grid[1])


def test_ze1_which_rows_count_alone(monkeypatch):
    """count_alone(): every row of the table is looked at - also one whose symbol is no ticker, since the plan reads them all - and
    each is named by its row and symbol (ruling 1 on eb40a90f). A row is resolved by a date in the plan's own column, or by a carried
    day that is EXACTLY the count's own day (P1-1 of eb40a90f: "an earlier report can coexist with a later one. It cannot dispose of
    the evidence of that later report" - one day no longer answers a count of 2 and a count of 5 together)."""
    monkeypatch.setattr(sync, "_today_riyadh", lambda: TODAY)
    tab = [list(sync.HEADERS), ["QQA.US", "", 2], ["QQB.US", _N, 2], ["QQH.US", "", ""], ["QQK.US", "", -1], ["TOTAL", "", 3], ["QQA.US", "", 5],
           ["QQM.US", "11/12/2026", 0], ["QQP.US", "no date", "2 days"]]
    assert sync.count_alone(tab) == ["row 2: QQA.US", "row 6: TOTAL", "row 7: QQA.US", "row 9: QQP.US"]
    assert sync.count_alone(tab, {"QQA.US": {"e": _N}, "TOTAL": {"e": "2026-11-13"}, "QQP.US": {"e": "2026-11-12"}}) == ["row 7: QQA.US"]      # the 12th is two days from the 10th, not five
    assert sync.count_alone(tab, {"QQA.US": {"e": "2026-11-15"}, "TOTAL": {"e": "2026-11-12"}}) == ["row 2: QQA.US", "row 6: TOTAL", "row 9: QQP.US"]      # an EARLIER day than the count's answers nothing
    assert sync.count_alone([["Symbol", "Next Earnings Date"], ["QQA.US", ""]]) == [] and sync.count_alone([]) == [] and sync.count_alone(None) == []
    like = [["Symbol", "Next Earnings", "Days To Earnings"], ["QQA.US", _N, 2], ["QQB.US", _F, 2], ["QQH.US", "2026-11-09", 0], ["QQK.US", "2026-11-11", 3]]
    assert sync._prior_table(like)[2:3] + sync._prior_table(like)[6:] == (1, 2, True)
    prior = sync.parse_prior(like)
    assert prior["QQA.US"]["e"] == _N and prior["QQA.US"].get("e_seen", "") == ""
    assert sync.count_alone(like, prior) == ["row 3: QQB.US", "row 4: QQH.US", "row 5: QQK.US"]      # a later day, a day that has passed, and a nearer day beside a count of three
    # a day that is read by likeness is carried WITHOUT the time that the row's note gives: under the plan's own header the same row keeps it
    note = "EODHD via calendar_provider [earnings: answered at 2026-11-08 15:16]"
    own = [list(sync.HEADERS), ["QQA.US", _N, 2, "", "", "2026-11-08 15:16", note]]
    renamed = [["Next Earnings" if c == "Next Earnings Date" else c for c in own[0]], list(own[1])]
    assert sync.parse_prior(own)["QQA.US"]["e_seen"] == "2026-11-08 15:16" and sync.parse_prior(renamed)["QQA.US"]["e_seen"] == ""
    assert sync.parse_prior(renamed)["QQA.US"]["e"] == _N and sync._prior_table(renamed)[7] is True and sync._prior_table(own)[7] is False


# ---- after ChatGPT's review of eb40a90f (the sixteenth HOLD: three P1, two P2; its 32 cases are imported at the end) ----

@pytest.mark.parametrize("status", [200, 503])
@pytest.mark.parametrize("name,done,names,want", [
    # the original publication: with the header's own name and every erased date back, the tab is the record's page
    ("the header renamed and nothing else: the counts are the run's own, a day old", dict(b1="Next Earnings"), ("QQA.US", "QQB.US"), "RECORD"),
    ("the header renamed and both dates erased", dict(b1="Next Earnings", b2="", b3=""), ("QQA.US", "QQB.US"), "RECORD"),
    ("both dates erased under the plan's own header", dict(b2="", b3=""), ("QQA.US", "QQB.US"), "RECORD"),
    # a count that is not the publication's own needs its own day, exactly
    ("a nearer day by likeness beside a count of three: no row's count is shown to be the publication's", dict(b1="Next Earnings", b2="2026-11-11", c2=3), ("QQA.US", "QQB.US"), "row 2: QQA.US, row 3: QQB.US"),
    ("one date erased, and the count of the OTHER row changed: neither is the publication's", dict(b2="", c3=7), ("QQA.US", "QQB.US"), "row 2: QQA.US"),
    ("both dates erased and one count changed: both rows stand open", dict(b2="", b3="", c3=9), ("QQA.US", "QQB.US"), "row 2: QQA.US, row 3: QQB.US")])
def test_zf1_a_count_is_answered_by_its_own_day_or_by_the_original_publication(monkeypatch, capsys, name, done, names, want, status):
    """P1-1 of eb40a90f: "An unproven count needs an independently established matching day, or proof that the count belongs to the
    original publication ... For the conflicting cases above, exit 2 with no writes." P2-2: "It needs to restore every erased
    original date together before comparing the reconstructed page with the stored digest." On the 9th QQA.US has an authenticated
    24 December and QQB.US the 12th; a person changes the tab; the next run is on the 10th."""
    as_the_workflow_asks(monkeypatch)
    original = runs(monkeypatch, (names, dict(respond=each({"QQA.US": _F, "QQB.US": _N}), day=NINTH, today=NINTH)))
    assert [r[:3] for r in original[1:]] == [["QQA.US", _F, 45], ["QQB.US", _N, 3]]
    page = [list(r) for r in original]
    for (r, c), key in (((0, 1), "b1"), ((1, 1), "b2"), ((2, 1), "b3"), ((1, 2), "c2"), ((2, 2), "c3")):
        if key in done:
            page[r][c] = done[key]
    capsys.readouterr()
    code, grid, writes = synced(monkeypatch, earnings({"earnings": []}, status=status), main=names, held_=(), calendar=[list(r) for r in page],
                                run_of=ran(original, names), day=TODAY, today=TODAY)
    said = capsys.readouterr().err
    if want == "RECORD":
        assert code == 0 and writes == 1 and "count the days to a report" not in said and [r[:3] for r in grid[1:]] == [["QQA.US", _F, 44], ["QQB.US", _N, 2]], (name, code, grid)
    else:
        assert code == 2 and not writes and grid == page and ("give no date that answers the count (%s)" % want) in said, (name, code, said[-300:])


_ZF_OWN = {"code": "QQA.US", "report_date": _F}


@pytest.mark.parametrize("name,entry,mine,its", [
    # no security is established without it: the label of the box's reports is the entry's name too
    ("the sole key over its own report", {"code": {"QQA.US": _ZF_OWN}}, _N, ""),
    ("... over a report that names itself by the key alone", {"code": {"QQA.US": {"report_date": _F}}}, _N, ""),
    ("... beside a ticker without its venue and the company's name", {"ticker": "QQA", "code": {"QQA.US": [_ZF_OWN], "name": "QQA.com"}}, _N, ""),
    ("the sole key is another requested security's: the entry is that security's", {"code": {"QQB.US": {"code": "QQB.US", "report_date": _F}}}, "", _N),
    # the entry has an identity of its own: the label stays the child's (the last step's rule)
    ("a code of its own beside the box", {"symbol": "QQA.US", "code": {"QQB.US": {"code": "QQB.US", "report_date": _F}}}, _N, _F),
    ("a whole code in the box itself", {"code": {"value": "QQA.US", "QQB.US": {"code": "QQB.US", "report_date": _F}}}, _N, _F),
    # no single security: refused, as before
    ("two labels and no other identity", {"code": {"QQA.US": _ZF_OWN, "QQB.US": {"code": "QQB.US", "report_date": _F}}}, _F, _F),
    ("the sole key beside another security's ticker", {"ticker": "QQB", "code": {"QQA.US": _ZF_OWN}}, _F, "")])
def test_zf2_the_sole_key_of_a_box_names_its_entry(name, entry, mine, its):
    """P1-2 of eb40a90f, a regression of that step: "The only complete code available to establish the parent's identity is removed
    because its value contains a report." "Retain the sole consistent security key for adverse evidence when the enclosing name has
    no independently established conflicting identity. Preserve the separation of an independently identified child where the parent
    already has its own established identity." The entry's own day is the 12th; a report under the key says 24 December."""
    got = cp._earnings_read({"earnings": [dict(entry, report_date=_N)]}, ["QQA.US", "QQB.US"], TODAY)
    assert (got["QQA.US"][0], got["QQA.US"][2], got["QQB.US"][0], got["QQB.US"][2]) == ("malformed", mine, "malformed", its), (name, got)


@pytest.mark.parametrize("name,box,want", [
    ("the day in a list", {"code": "QQA.US", "date": ["2026-09-30"]}, "malformed"),
    ("... in a list of a list", {"code": "QQA.US", "date": [["2026-09-30"]]}, "malformed"),
    ("... among other values of a list", {"value": "QQA.US", "periods": ["Q3", 2026, "2026-09-30T00:00:00"]}, "malformed"),
    ("... in a list under the security's key", {"QQA.US": ["2026-09-30"]}, "malformed"),
    ("... in an object of a list", {"value": "QQA.US", "reports": [{"period": "2026-09-30"}]}, "malformed"),
    ("a list that holds no day: quiet", {"code": "QQA.US", "date": ["Q3 2026", 2026, None]}, "answered"),
    ("identity in lists: quiet", {"value": ["QQA.US"], "exchange": ["US"]}, "answered")])
def test_zf3_a_day_in_a_list_of_a_name_s_box_is_a_day(name, box, want):
    """P1-3 of eb40a90f: "A list changes whether the distant report obtains replacement authority. The fiscal field establishes no
    announcement date in any of those forms. Carry the indication that a calendar day was encountered through the existing bounded
    traversal, including scalar values inside lists." Under the answer's own symbol, beside a list entry of 24 December."""
    got = cp._earnings_read({"earnings": [dict(_ZE_FA)], "symbol": box}, ["QQA.US", "QQB.US"], TODAY)
    assert got["QQA.US"][0] == want and got["QQA.US"][2] == _F, (name, got)
    near = cp._earnings_read({"earnings": [{"code": box, "report_date": _N}]}, ["QQA.US", "QQB.US"], TODAY)      # ... and as the name of an entry: its near day is kept
    assert near["QQA.US"][0] == "malformed" and near["QQA.US"][2] == _N, (name, near)


@pytest.mark.parametrize("key,want", [("issuerName", _NAMED_SO), ("displayName", _NAMED_SO), ("legalName", _NAMED_SO), ("security_name", _NAMED_SO),
                                      ("Short Name", _NAMED_SO), ("NAME", _NAMED_SO), ("symbol", _TWO), ("ticker", _TWO), ("alias", _TWO)])
def test_zf4_every_field_that_ends_in_name_is_description(key, want):
    """P2-1 of eb40a90f: "These equivalent descriptive fields still lose the near report ... Recognize these explicit descriptive
    roles. Keep actual identifier fields subject to the conflict rule." A key whose letters end in "name" is description; an
    identifier field, or any other field, that holds a text of a foreign code's shape still puts the entry in doubt."""
    got = cp._earnings_read({"earnings": [{"code": {"code": "JD.US", key: "JD.com"}, "report_date": _N}]}, ["JD.US", "QQB.US"], TODAY)
    assert got["JD.US"] == ("malformed", want, _N if want == _NAMED_SO else ""), (key, got)


_ZE_FA = {"code": "QQA.US", "report_date": _F}
_ZE_CHILD = {"code": "QQB.US", "report_date": _F}


# ---- after ChatGPT's review of 61ac5169 (the seventeenth HOLD: three P1; its 36 cases are imported at the end) ----

def _zg1_width(monkeypatch, width, asked=None):
    """The calendar's tab with `width` allocated columns, answering a read by its range as the sheet does - and saying what was asked."""
    init = CalBook.__init__

    def narrow(self, *args, **kw):
        init(self, *args, **kw)
        ws = self.tabs["Calendar_Events"]
        ws.col_count = width

        def get(q):
            if asked is not None:
                asked.append(q)
            return [list(r[:ord(q[3]) - 64]) for r in ws.values]
        ws.get = get
    monkeypatch.setattr(CalBook, "__init__", narrow)


@pytest.mark.parametrize("record,lr,width,want", [
    # under the record of the cut: the tab's own width, from G up to J
    ("on", "off", 5, "G"), ("on", "off", 7, "G"), ("on", "off", 8, "H"), ("on", "off", 9, "I"), ("on", "off", 10, "J"), ("on", "off", 12, "J"),
    ("on", "on", 8, "H"), ("on", "on", 9, "I"), ("on", "on", 10, "J"),
    # without it nothing changes: G, or J where the last-report columns are there
    ("off", "on", 8, "G"), ("off", "on", 9, "G"), ("off", "on", 10, "J"), ("off", "off", 9, "G"), ("off", "off", 10, "G")])
def test_zg1_the_prior_tab_is_read_through_its_own_width(monkeypatch, record, lr, width, want):
    """P1-1 of 61ac5169: "The prior read chooses G or J. It never chooses H or I ... In evidence mode, read through the actual
    allocated width up to J. Do this before resizing or writing." """
    as_the_workflow_asks(monkeypatch)
    monkeypatch.setenv("TFB_CAL_LAST_REPORT", "off")
    original = runs(monkeypatch, (("QQA.US",), dict(respond=each({"QQA.US": _F}), day=NINTH, today=NINTH)))
    asked: list = []
    _zg1_width(monkeypatch, width, asked)
    monkeypatch.setenv("TFB_CAL_LAST_REPORT", lr)
    monkeypatch.setattr(cp, "fetch_last_earnings_sync", lambda *a: {})
    provider(monkeypatch, each({"QQA.US": _F}), None, TODAY)
    wb = CalBook(main=("QQA.US",), held_=(), calendar=[list(r) for r in original], run_of=ran(original, ("QQA.US",)))
    resized: list = []
    wb.tabs["Calendar_Events"].resize = lambda **kw: resized.append(len(asked))
    monkeypatch.setattr(sync, "_open_book", lambda: wb)
    monkeypatch.setattr(sync, "_today_riyadh", lambda: TODAY)
    monkeypatch.setattr(sync, "_PAGE_WAIT_S", 0)
    monkeypatch.delenv("TFB_CALENDAR_PAGES", raising=False)
    monkeypatch.setenv("TFB_PLAN_PUBLICATION", record)
    assert sync.main(["--write"]) == 0
    assert asked and asked[0][:4] == "A1:" + want, (record, lr, width, asked)
    assert all(n >= 1 for n in resized), resized                             # the tab was read before it was resized


@pytest.mark.parametrize("status", [200, 503])
@pytest.mark.parametrize("width", [7, 8, 9, 10])
@pytest.mark.parametrize("name,want", [
    ("the earnings date moved to the tab's last column, and the 12th entered there", "KEPT"),
    ("... under a header that is only like the plan's, the counts cleared", "KEPT"),
    ("the count moved to the tab's last column, and no date beside it", "row 2: QQA.US"),
    ("nothing moved: the further columns are empty", "OWN"),
    ("nothing moved, and a note stands in the tab's last column", "NOTE")])
def test_zg1_what_stands_in_the_eighth_or_ninth_column_is_read(monkeypatch, capsys, name, want, width, status):
    """P1-1 of 61ac5169: on a tab of eight or nine columns the day in H or I was not read, and QQA.US was bought two days before its
    report; a count there stood unseen. "A readable near date must survive. An unresolved count must give exit 2 with no write." On
    the 9th QQA.US has an honest answer without a report, QQB.US the 24 December; the next run is on the 10th."""
    as_the_workflow_asks(monkeypatch)
    monkeypatch.setenv("TFB_CAL_LAST_REPORT", "off")
    names = ("QQA.US", "QQB.US")
    original = runs(monkeypatch, (names, dict(respond=each({"QQA.US": None, "QQB.US": _F}), day=NINTH, today=NINTH)))
    assert [r[:3] for r in original[1:]] == [["QQA.US", "", ""], ["QQB.US", _F, 45]]
    page = [list(r) + [""] * (width - len(r)) for r in original]
    if want in ("KEPT", "row 2: QQA.US"):
        j = 1 if want == "KEPT" else 2
        for row in page:
            row[-1], row[j] = row[j], row[-1]
        page[1][-1] = _N if want == "KEPT" else 2
        if "only like" in name:
            page[0][-1] = "Next Earnings"
            for row in page[1:]:
                row[2] = ""                                                    # (and no count stands beside a day that is read by likeness)
    elif want == "NOTE" and width > 7:
        page[1][-1] = "ask the desk"
    _zg1_width(monkeypatch, width)
    capsys.readouterr()
    code, grid, writes = synced(monkeypatch, earnings({"earnings": []}, status=status), main=names, held_=(), calendar=[list(r) for r in page],
                                run_of=ran(original, names), day=TODAY, today=TODAY)
    said = capsys.readouterr().err
    if want == "KEPT":
        assert (code, writes) == (0, 1) and [r[:3] for r in grid[1:]] == [["QQA.US", _N, 2], ["QQB.US", _F, 44]], (name, width, code, grid, said[-300:])
    elif want.startswith("row"):
        assert (code, writes) == (2, 0) and ("give no date that answers the count (%s)" % want) in said, (name, width, code, said[-300:])
    else:
        assert (code, writes) == (0, 1) and [r[:2] for r in grid[1:]] == [["QQA.US", ""], ["QQB.US", _F]], (name, width, code, grid)
        assert ("it is not the page that its last run's record speaks of" in said) == (want == "NOTE" and width > 7), (name, width, said[-300:])


_ZG_B = {"code": "QQB.US", "report_date": _F}


@pytest.mark.parametrize("name,payload,a,b", [
    # the entry's own day is the 12th; the report under the key says 24 December. Its sole key names it BEFORE the answer's name is borrowed
    ("the answer names QQB; the entry's sole key is QQA's", {"code": "QQB.US", "earnings": [{"code": {"QQA.US": _ZE_FA}, "report_date": _N}]}, _N, ""),
    ("... beside QQA's ticker", {"code": "QQB.US", "earnings": [{"ticker": "QQA", "code": {"QQA.US": _ZE_FA}, "report_date": _N}]}, _N, ""),
    ("... under symbol, over a list", {"symbol": "QQB.US", "earnings": [{"symbol": {"QQA.US": [_ZE_FA]}, "report_date": _N}]}, _N, ""),
    ("... over a report that the key alone names", {"code": "QQB.US", "earnings": [{"code": {"QQA.US": {"report_date": _F}}, "report_date": _N}]}, _N, ""),
    ("the answer names QQA itself", {"code": "QQA.US", "earnings": [{"code": {"QQA.US": _ZE_FA}, "report_date": _N}]}, _N, ""),
    ("no answer's name at all", {"earnings": [{"code": {"QQA.US": _ZE_FA}, "report_date": _N}]}, _N, ""),
    # what the answer's name is still for, and what the label is not
    ("an entry that names nothing has the answer's name", {"code": "QQB.US", "earnings": [{"report_date": _N}]}, "", _N),
    ("an entry with a code of its own: the label stays its child's", {"code": "QQB.US", "earnings": [{"symbol": "QQA.US", "code": {"QQB.US": _ZG_B}, "report_date": _N}]}, _N, _F),
    ("two labels: no single security - and the answer's name is not borrowed over them", {"code": "QQB.US", "earnings": [{"code": {"QQA.US": _ZE_FA, "QQB.US": _ZG_B}, "report_date": _N}]}, _F, _F),
    # the other direction: an object in a report date that is named so is its own security's, and its day dates nobody
    ("in the report date: another security by its plain name", {"earnings": [{"code": "QQA.US", "report_date": {"code": "QQB.US", "date": _N}}]}, "", ""),
    ("... by its sole key", {"earnings": [{"code": "QQA.US", "report_date": {"code": {"QQB.US": _ZG_B}, "date": _N}}]}, "", _F),
    ("... by its sole key over a list", {"earnings": [{"code": "QQA.US", "report_date": {"symbol": {"QQB.US": [_ZG_B]}, "date": _N}}]}, "", _F),
    ("... the entry's own security by its plain name: as before", {"earnings": [{"code": "QQA.US", "report_date": {"code": "QQA.US", "date": _N}}]}, "", ""),
    ("... the entry's own security by its sole key: the same object, the same word", {"earnings": [{"code": "QQA.US", "report_date": {"code": {"QQA.US": _ZE_FA}, "date": _N}}]}, _F, "")])
def test_zg2_one_collection_of_identities_for_every_decision(name, payload, a, b):
    """P1-2 of 61ac5169: "You corrected the final resolver. The two earlier decisions still call named() without collecting the
    labels." QQA.US, named by the sole key of its box, borrowed the answer's QQB.US and lost its 12th; an object in QQA.US's report
    date that was QQB.US's by its sole key lent QQA.US its day. "Use it consistently in says_a_code(), identified() and the final
    resolver. Establish the local identities before borrowing an enclosing identity." """
    got = cp._earnings_read(payload, ["QQA.US", "QQB.US"], TODAY)
    assert (got["QQA.US"][2], got["QQB.US"][2]) == (a, b) and "malformed" in (got["QQA.US"][0], got["QQB.US"][0]), (name, got)


def test_zg2_a_date_box_that_names_nothing_is_still_the_report_s_own_date():
    """... and the control: a box in the report date that gives no name - or only what the security is called - holds the date's own value."""
    for box in ({"date": _N}, {"name": "QQA.com", "date": _N}):
        got = cp._earnings_read({"earnings": [{"code": "QQA.US", "report_date": box}]}, ["QQA.US", "QQB.US"], TODAY)
        assert got["QQA.US"][0] == "malformed" and got["QQA.US"][2] == _N and got["QQB.US"] == ("answered", "", ""), (box, got)


_ZG_Q = "2026-09-30"
_ZG_SOON = "2026-11-11"                                                       # a day that would be the nearest, were it read as a report's


@pytest.mark.parametrize("name,box,want", [
    ("a list of the code and a fiscal day", ["QQA.US", _ZG_Q], "malformed"),
    ("... of a list", [["QQA.US", _ZG_Q]], "malformed"),
    ("... of an object and the day", [{"code": "QQA.US"}, _ZG_Q], "malformed"),
    ("... the day first", [_ZG_Q, "QQA.US"], "malformed"),
    ("... the day with a time", ["QQA.US", _ZG_Q + "T00:00:00"], "malformed"),
    ("... a day that is still to come", ["QQA.US", _ZG_SOON], "malformed"),
    ("... the day alone", [_ZG_Q], "malformed"),
    ("... beside another security's code", ["QQB.US", _ZG_Q], "malformed"),
    ("a list of the code: quiet", ["QQA.US"], "answered"),
    ("a list of an object: quiet", [{"code": "QQA.US"}], "answered"),
    ("a list of the code and a text that is no day: quiet", ["QQA.US", "Q3 2026"], "answered"),
    ("the name itself a day, in no list: as before", _ZG_Q, "answered")])
def test_zg3_a_day_in_the_list_of_a_name_makes_the_answer_malformed(name, box, want):
    """P1-3 of 61ac5169: "A calendar day directly inside a name list escapes the examination ... Start the date indication at the
    outer name container, including a list without an intervening object." Under the answer's own symbol, beside a list entry of
    24 December: the whole request is malformed, and the day in the list is nobody's report."""
    got = cp._earnings_read({"earnings": [dict(_ZE_FA)], "symbol": box}, ["QQA.US", "QQB.US"], TODAY)
    assert {got["QQA.US"][0], got["QQB.US"][0]} == {want} and (got["QQA.US"][2], got["QQB.US"][2]) == (_F, ""), (name, got)


@pytest.mark.parametrize("name,box,a,others", [
    ("the code and a fiscal day", ["QQA.US", _ZG_Q], _N, "malformed"),
    ("... in a list of a list", [["QQA.US", _ZG_Q]], _N, "malformed"),
    ("... the day first", [_ZG_Q, "QQA.US"], _N, "malformed"),
    ("... a day that is still to come: the report's own day stays the report's", ["QQA.US", _ZG_SOON], _N, "malformed"),
    ("... in an object's list", {"code": "QQA.US", "date": [_ZG_Q]}, _N, "malformed"),
    ("the code alone, as before: a boxed name, and an ordinary failure for the others", ["QQA.US"], _N, "failed"),
    ("two securities and a day: nobody's", ["QQA.US", "QQB.US", _ZG_Q], "", "malformed"),
    ("a day and no code: nobody's", [_ZG_Q], "", "malformed")])
def test_zg3_and_in_an_entry_s_own_name_the_day_is_no_second_name(name, box, a, others):
    """... "The reverse path also fails. A near announcement whose name is ["QQA.US","2026-09-30"] loses its day, because the fiscal
    day is interpreted as competing identity text ... A recognizable calendar day inside that container contributes malformed
    evidence and cannot supply an issuer identity. Preserve the announcement date when exactly one security is established." The
    day makes the WHOLE request malformed (ruling 3: "provided the whole affected request remains malformed"), as it does outside."""
    got = cp._earnings_read({"earnings": [{"code": box, "report_date": _N}]}, ["QQA.US", "QQB.US", "QQC.US"], TODAY)
    assert got["QQA.US"][0] == "malformed" and (got["QQA.US"][2], got["QQB.US"][2], got["QQC.US"][2]) == (a, "", ""), (name, got)
    assert (got["QQB.US"][0], got["QQC.US"][0]) == (others, others), (name, got)


@pytest.mark.parametrize("name,box,want", [
    ("a named object with its fiscal day", {"code": "QQA.US", "date": "2026-09-30"}, ("malformed", _ASTRAY, _F)),
    ("... given with a time", {"code": "QQA.US", "date": "2026-09-30T00:00:00"}, ("malformed", _ASTRAY, _F)),
    ("... with a time after a space", {"code": "QQA.US", "date": "2026-09-30 00:00:00"}, ("malformed", _ASTRAY, _F)),
    ("a box that names the security by a field that is no identifier, with a day", {"value": "QQA.US", "period": "2026-09-30"}, ("malformed", _ASTRAY, _F)),
    ("a box that names nothing, with a day: nobody's, and the answer is not whole", {"exchange": "US", "updated": "2026-11-10"}, ("malformed", _ASTRAY, _F)),
    ("identity alone: quiet, and the answer stands", {"value": "QQA.US", "exchange": "US"}, ("answered", "", _F)),
    ("a text that is no day: quiet", {"code": "QQA.US", "date": "Q3 2026"}, ("answered", "", _F)),
    ("a number that is no day: quiet", {"code": "QQA.US", "year": 2026}, ("answered", "", _F))])
def test_ze2_a_day_in_a_name_s_box_is_a_report_without_a_report_date(name, box, want):
    """P1-2 of a23f06d2: "The new quiet flag suppresses the identified, dateless report throughout the name container. The primary's
    distant date consequently obtains replacement authority." "Ordinary identity metadata may remain quiet. A separately identifiable
    report carrying a fiscal date without an announcement date must still make the answer malformed." Under the answer's own symbol."""
    got = cp._earnings_read({"earnings": [dict(_ZE_FA)], "symbol": box}, ["QQA.US", "QQB.US"], TODAY)
    assert got["QQA.US"] == want, (name, got)


@pytest.mark.parametrize("name,box", [
    ("a nested object of the box that nothing names, with a day", {"value": "QQA.US", "next": {"date": "2026-09-30"}}),
    ("a day in the box itself", {"value": "QQA.US", "listed": "2001-05-01"}),
    ("a named report of its fiscal day in a list of the box", {"value": "QQA.US", "reports": [{"code": "QQA.US", "date": "2026-09-30"}]}),
    ("under the security's key in the box", {"QQA.US": [{"date": "2026-09-30"}]})])
def test_ze2_and_in_the_box_of_an_entry_s_own_name_the_near_day_is_kept(name, box):
    """... and where the box is the name of an entry: the entry's own near day is kept, and the entry is malformed twice over."""
    got = cp._earnings_read({"earnings": [{"code": box, "report_date": _N}]}, ["QQA.US", "QQB.US"], TODAY)
    assert got["QQA.US"][0] == "malformed" and got["QQA.US"][2] == _N and got["QQB.US"][2] == "", (name, got)


@pytest.mark.parametrize("other", ["QQB.US", "COM.US", "S.US"])
@pytest.mark.parametrize("name,meta,want", [
    # description, by the letters of its key in any case: no identity, whatever its text looks like
    ("the company's name, shaped like a code", {"name": "JD.com"}, _NAMED_SO),
    ("... under a key in another case", {"Name": "JD.com"}, _NAMED_SO),
    ("... under companyName", {"companyName": "JD.com"}, _NAMED_SO),
    ("the exchange, shaped like a code", {"exchange": "U.S"}, _NAMED_SO),
    ("... under exchange_code", {"exchange_code": "U.S"}, _NAMED_SO),
    ("an object under the exchange: its code and its name are the exchange's", {"exchange": {"code": "U.S", "name": "U.S"}}, _NAMED_SO),
    ("country, currency and type", {"country": "U.S", "currency": "US.D", "type": "A.DR"}, _NAMED_SO),
    # every other field keeps the rule of a23f06d2: a whole code is taken, asked or not - and an identifier field is a name by its role
    ("a whole code under another field: a second security", {"note": "QQZ.US"}, _TWO),
    ("an identifier field that holds the company's name: a name by its role", {"ticker": "JD.com"}, _TWO)])
def test_ze3_what_a_security_is_called_and_where_it_trades_names_nothing(name, meta, want, other):
    """P1-3 A of a23f06d2: "JD.com and U.S happen to pass the shape test for a foreign security. Their fields already establish their
    descriptive roles." "Preserve explicit descriptive roles, particularly company name and exchange." Whatever else is asked."""
    for batch in (["JD.US", other], [other, "JD.US"]):
        got = cp._earnings_read({"earnings": [{"code": {"code": "JD.US", **meta}, "report_date": _N}]}, batch, TODAY)
        assert got["JD.US"] == ("malformed", want, _N if want == _NAMED_SO else ""), (name, batch, got)
    plain = cp._earnings_read({"earnings": [{"code": "JD.US", **{k: v for k, v in meta.items() if k not in ("note", "ticker") and not isinstance(v, dict)}, "report_date": _N}]}, ["JD.US", other], TODAY)
    assert plain["JD.US"] == ("answered", "", _N), (name, plain)      # (beside a plain code such fields never were a name)


@pytest.mark.parametrize("name,extra,mine,its", [
    # a key that stands over nothing but report(s) is the label of those reports
    ("a key over the child's report", {"QQB.US": _ZE_CHILD}, _N, _F),
    ("... over a list of it", {"QQB.US": [_ZE_CHILD]}, _N, _F),
    ("... over an object that holds nothing else", {"QQB.US": {"data": _ZE_CHILD}}, _N, _F),
    ("... inside a further object", {"next": {"QQB.US": [_ZE_CHILD]}}, _N, _F),
    ("... over a report that names the box's own security: the child is of two, the entry is not", {"QQB.US": {"code": "QQA.US", "report_date": _F}}, _N, ""),
    ("... over a report that names itself by the key alone: it borrows the box's name, and is of two", {"QQB.US": {"report_date": _F}}, _N, ""),
    # a key over anything else names its security for the box: a genuine conflict in the same report
    ("a key over description", {"QQB.US": {"exchange": "US"}}, "", ""),
    ("a key over an empty list", {"QQB.US": []}, "", ""),
    ("a key over a plain value", {"QQB.US": "x"}, "", ""),
    ("a key over a record with content of its own beside the report", {"QQB.US": {"meta": 1, "next": _ZE_CHILD}}, "", _F)])
def test_ze4_a_key_over_nothing_but_reports_is_their_label(name, extra, mine, its):
    """P1-3 B of a23f06d2: "named() adds the child's security key to the parent's identities before recognizing that the value is a
    separate report." "Give a key belonging exclusively to an independently identified child report to that child. Continue refusing
    genuine identity conflicts within the same report." """
    got = cp._earnings_read({"earnings": [{"code": {"value": "QQA.US", **extra}, "report_date": _N}]}, ["QQA.US", "QQB.US"], TODAY)
    assert (got["QQA.US"][0], got["QQA.US"][2], got["QQB.US"][0], got["QQB.US"][2]) == ("malformed", mine, "malformed", its), (name, got)


def test_ze5_the_record_s_room_is_looked_at_with_no_unread_security(monkeypatch, capsys):
    """P2 of a23f06d2: "The condition remains: if evidence_on and still_unread. A record can now exceed its capacity through bare
    alone ... 4,800 synthetic bare names ... Sync exit code 0. Worksheet writes 1. Subsequent record check: the record of calendar_sync
    is longer than its cell. Run record_room() whenever publication evidence is enabled." At the real limit."""
    as_the_workflow_asks(monkeypatch)
    names = tuple("QQAX%d" % i for i in range(4800))
    code, _grid, writes = synced(monkeypatch, each({}), capsys, main=names, held_=(), day=TODAY, today=TODAY)
    said = capsys.readouterr().err
    assert (code, writes) == (2, 0) and "ERROR: the run's record cannot hold the 0 security(ies) whose report was not read and the page's names that are no ticker by their shape" in said
    code, _grid, writes = synced(monkeypatch, each({}), main=names[:400], held_=(), day=TODAY, today=TODAY)      # 400 of them have room
    assert (code, writes) == (0, 1)


@pytest.mark.parametrize("venue,order", [("IS", 0), ("IS", 1), ("LS", 0), ("LS", 1)])
def test_za2_a_requested_code_is_no_alias_of_another_request(venue, order, monkeypatch):
    """P1-1 of d816c215: "The outbound requests are now separate. The inbound alias map still accepts one security's explicit code as
    another security's answer. An untranslated alias that is itself a distinct requested security cannot establish replacement authority
    for another security." """
    as_the_workflow_asks(monkeypatch)
    listing, written = "QQA." + venue, "QQA.%s.US" % venue
    names = (listing, written) if order else (written, listing)
    before = each({listing: _N, written: _F})
    after = each({listing: {"code": written, "report_date": _F}, written: _F})      # the listing's answer names the page's own .US code
    grid = runs(monkeypatch, (names, dict(respond=before, today=EIGHTH, day=EIGHTH)), (names, dict(respond=after, today=NINTH, day=NINTH)))
    rows = {r[0]: r for r in grid[1:]}
    assert rows[listing][1] == _N and pp.earnings_answer(rows[listing][6])["outcome"] == "malformed" and rows[written][1] == _F, (venue, order)
    # ... and where the page's own .US code is NOT asked, the untranslated code is still the listing's alias, as before (v1.3.2)
    alone = runs(monkeypatch, ((listing,), dict(respond=each({listing: {"code": written, "report_date": _N}}), today=EIGHTH, day=EIGHTH)))
    row = {r[0]: r for r in alone[1:]}[listing]
    assert row[1] == _N and pp.earnings_answer(row[6])["outcome"] == "answered", venue


@pytest.mark.parametrize("renamed,second_page,want", [("QQA", ("QQB.US",), "BLOCK"), ("QQA.US", ("QQB.US",), "BLOCK"), ("QQA", ("QQB.US", "QQA.US"), "BLOCK"),
                                                      ("QQA-B", ("QQB.US",), "BLOCK")])
def test_za5_a_changed_row_of_a_security_that_the_record_names_outlives_an_absent_day(renamed, second_page, want, monkeypatch, capsys):
    """P1-5 of d816c215, three publications: "8 Nov, QQA.US, 24 Dec. 9 Nov, QQB.US only, honest empty. 10 Nov, QQA.US, HTTP 503, Yahoo 22
    Dec. Between the first and second publication, change the calendar row's symbol to QQA and its report date to 2026-11-12. Leave the
    producer record untouched. Actual - CLEAR on 22 December, PICK, economic BUY. Required - BLOCK on 12 November. The prior
    authenticated record already identifies the security. Include its security keys when deciding whether purged rows of a changed tab
    must be reconsidered, even when the security is absent from the current harvest." """
    as_the_workflow_asks(monkeypatch)
    name = "QQA-B.US" if renamed == "QQA-B" else "QQA.US"
    code = cp.request_code(name)
    first = runs(monkeypatch, ((name,), dict(respond=each({code: _F}), today=EIGHTH - dt.timedelta(days=1), day=EIGHTH - dt.timedelta(days=1))))
    record_ = ran(first, (name,))
    page = [list(r) for r in first]
    row = next(n for n, r in enumerate(page) if r[0] == name)
    page[row][0], page[row][1] = renamed, _N                                  # the row's symbol and its date are changed by hand; the record is not
    others = {cp.request_code(x): 503 for x in second_page if x != "QQB.US"}
    grid = runs(monkeypatch, (second_page, dict(respond=each(others), today=EIGHTH, day=EIGHTH, calendar=page, run_of=record_)),
                ((name,), dict(respond=each({code: 503}), yf=Yahoo({"Earnings Date": [D(2026, 12, 22)]}), today=NINTH, day=NINTH)))
    capsys.readouterr()
    rows = {r[0]: r for r in grid[1:]}
    seen, kind = cut_reads(grid, monkeypatch, names=(name, "QQB.US"))
    assert rows[name][1] == _N and seen[name]["earn"] == want and kind[name] != "PICK", (renamed, second_page)


# ----------------------------------------------------------------------------------------------------------------------------------- #
# The model: ONE SECURITY under the two spellings of its share class, over three days of runs, ASKED AS THE WORKFLOW ASKS: a 404 is
# split down to its code and every venue has its own request, so the two spellings never share a request and EACH HAS AN ANSWER OF ITS
# OWN (ChatGPT's review of 28a1adda: "its remaining blind spot is that each run draws one primary outcome under one spelling. Add
# independently drawn outcomes for both spellings, including a valid date beside a malformed report and a rejection beside an
# outage"). Every run is a draw of
#   - which spellings are on the plan's page, IN THE PAGE'S ORDER (of four: QQA.B.US, QQA-B.US - and QQA.B and QQA-B, which the
#     provider is asked about as QQA.B.US and as QQA-B.US: several names of the harvest, one request),
#   - whether the last run's record keeps the copy of its page's days (it is optional: a page that is its run's own needs none),
#   - what the primary says to EACH request (a whole answer with these reports or none, an outage, a code that it does not
#     know - 404 -, a failed answer that carries dates, a report date that is no date, a damaged name beside a readable one, an entry
#     that names two securities, an entry whose issuer cannot be told - no code at all, the requested code with its venue left off, a
#     code with two class signs, the requested code's letters with other signs -, an answer whose list is given twice or stands under
#     the field's name in another case, a name under its field in another case, a placeholder or the other code's ticker beside a
#     readable code, a report date or the echoed symbols given twice, a call that raises),
#   - the spelling that its entries carry (the request's own, one of the two for both requests - or both spellings on one entry),
#   - how the requests are made (as the workflow makes them - each spelling in a request of its own; or with the venues' batching
#     off: both spellings in ONE request, with one answer between them),
#   - what the fallback says of EACH spelling - to Yahoo the two are two tickers - (nothing, dates, a value that is no date; off when
#     it says nothing of either),
#   - what happened to the tab since the last run (untouched, a date erased, a date changed),
#   - when the run is (23:30, or 01:30 - after midnight in Riyadh, when the provider's own clock is still on the day before),
#   - and whether midnight falls inside the run, between the putting together of what is known and the writing of the rows.
# After each run the plan's earnings evidence is taken at the cuts of the next two mornings, for every spelling on the page, and held
# to an account of what ought to be known of the security that is kept apart from the code (Security). Five rules:
#   A  a report that some run read, that no dated answer of the provider's own has replaced and that is near at a cut, BLOCKS
#   E  a name BLOCKS on nothing else: no report that is near is known - no block
#   B  a date CLEARS only as the first date of an answer for that spelling which stands at the cut (36 hours), with no nearer report
#   C  a name is eligible without a date only when its last request was answered
#   D  a security whose report was not read is neither cleared nor eligible, under any spelling, until its report is read anew
# 49f8b279 breaks A, B, C, D and E, 28a1adda A and D; the reviewed cases of ab5c4d2e, of 49f8b279 and of 28a1adda are draws of it.
# ----------------------------------------------------------------------------------------------------------------------------------- #
MODEL_DAYS = [D(2026, 11, 7), D(2026, 11, 8), D(2026, 11, 9)]
POOL = {"o": "2026-11-07", "a": "2026-11-08", "b": "2026-11-09", "c": "2026-11-10", "d": "2026-11-12", "z": "2026-12-24", "w": "2026-12-28"}
SPELT = {"1": "QQA.B.US", "2": "QQA-B.US", "3": "QQA.B", "4": "QQA-B"}        # one security; QQH.US, always on the page, is another
C1, C2 = "QQA.B.US", "QQA-B.US"                                               # the two codes that it is asked under: QQA.B is asked as QQA.B.US, QQA-B as QQA-B.US
CODE = {"QQA.B.US": C1, "QQA.B": C1, "QQA-B": C2, "QQA-B.US": C2}
TICKER = {"QQA.B.US": "1", "QQA.B": "1", "QQA-B": "2", "QQA-B.US": "2"}       # and the two tickers that Yahoo knows it by (QQA.B, QQA-B): which of the fallback's two words is its
PAGES_ = ["1", "1", "2", "12", "12", "21", "13", "31", "3", "4", "14", "41", "23", "32", "24", "34", "43", "123", "321", "1234", "4321", "0", "0"]      # the spellings on the plan's page, in its order
SAYS = ["A:", "A:", "A:a", "A:b", "A:d", "A:z", "A:ab", "A:az", "A:bd", "A:cz", "A:bcd", "A:zw", "F", "F", "F", "R", "R", "R", "R", "Fd:a", "Fd:d", "Fd:z", "M", "M", "Md:z", "X",
        "T:d", "U:d", "V:d", "S:d", "G:d", "K:d", "W:zw", "Wl:d", "We:d", "Wl:z", "C:d", "Cn:d", "I:d", "L:d", "Mp:d", "Mq:z", "Dd:dz", "Dd:zd", "Sy:d", "Sy:z", "O:d", "O:z", "It:d", "Mo:d", "Bs:d", "Bs:z", "Ky:d", "Ky:zd", "Bx:d", "Bx:z", "Nx:zd", "Nx:wd", "Rt:d", "Rt:z", "Cp:zd", "Cp:wd", "Fb:d", "Fb:z", "Fk:d", "Fk:z", "Bn:d", "Bn:z", "P:d", "P:bz"]      # the primary, to one request
UNDER = ["own", "own", "1", "2"]                                              # the spelling that the primary's entries carry
FALLS = ["-", "-", "y:a", "y:b", "y:d", "y:z", "y:cd", "y:w", "y!"]           # the fallback
TABS = ["ok", "ok", "ok", "erase", "set:d", "set:z", "set:c"]                 # the tab since the last run
CLOCKS = ["eve", "eve", "night", "late"]                                      # 23:30; 01:30 (the provider's own day is the day before); 23:59 with midnight inside the run
ASKS = ["apart", "apart", "apart", "together"]                                # each spelling in a request of its own (the workflow); both in one request
COPIES = ["kept", "kept", "none"]                                             # the copy of the page's days in the run's record: there, or too long for its cell
NOBODY = {"U": "#N/A", "V": "QQA.B", "S": "QQA..B.US", "G": "QQX..B.US", "K": "QQAB.US"}      # no code; the requested code without its venue; two class signs - in the requested
#                                                                               code, in another ticker; the requested code's letters with its signs set otherwise


def model_answer(word, code):
    """What the primary answers to the request of one spelling: an HTTP status, a payload, or the very bytes of one."""
    kind, _, ds = word.partition(":")
    days = [POOL[x] for x in ds]
    one = lambda name=code, **more: {"type": "Earnings", "earnings": [dict({"code": name, "report_date": d}, **more) for d in days]}  # noqa: E731
    if kind == "A":                                                           # a whole answer: these reports, or none
        return one()
    if kind == "P":                                                           # ... on entries that carry BOTH spellings of the security
        return one(SPELT["1"], ticker=SPELT["2"])
    if kind == "Fd":                                                          # an answer that failed, and carries dates
        return dict(one(), error="synthetic")
    if kind == "M":                                                           # a report date that is no date
        return {"type": "Earnings", "earnings": [{"code": code, "report_date": "2026-11-12x"}]}
    if kind == "Md":                                                          # a damaged name beside a readable one: malformed, its day read
        return one(ticker=None)
    if kind == "T":                                                           # an entry that names two securities
        return one(ticker="QQX.US")
    if kind in NOBODY:                                                        # an entry whose issuer cannot be told
        return one(NOBODY[kind])
    listed = ",".join('{"code":"%s","report_date":"%s"}' % (code, d) for d in days)
    if kind == "W":                                                           # the list is given twice, each time as one entry: no report - and its days are read
        return ('{"type":"Earnings",%s}' % ",".join('"earnings":{"code":"%s","report_date":"%s"}' % (code, d) for d in days)).encode()
    if kind in ("Wl", "We"):                                                  # the list, and an empty one after it or before it
        return ('{"type":"Earnings","earnings":[%s],"earnings":[%s]}' % ((listed, "") if kind == "Wl" else ("", listed))).encode()
    if kind in ("C", "Cn"):                                                   # the entries under the field's name in another case - beside an empty list, or alone
        return ('{"type":"Earnings",%s"%s":[%s]}' % (('"earnings":[],', "EARNINGS", listed) if kind == "C" else ("", "Earnings", listed))).encode()
    if kind == "I":                                                           # an entry of the other name's code, and this code under "Ticker": whose it is, is not known
        return ('{"type":"Earnings","earnings":[%s]}' % ",".join('{"code":"QQH.US","Ticker":"%s","report_date":"%s"}' % (code, d) for d in days)).encode()
    if kind in ("Mp", "Mq", "Mo"):                                            # a placeholder, or the code's own ticker, beside the readable code: a name that is no name - malformed, its day read
        return one(ticker={"Mp": "-", "Mq": "#N/A", "Mo": code.rpartition(".")[0]}[kind])
    if kind == "O":                                                           # ONE report where the list should stand: no report for the request - and it is read
        return ('{"type":"Earnings","earnings":%s}' % (listed or "{}")).encode()
    if kind == "Bx":                                                          # each report date in a box: no report date - and the day in it is read
        return {"type": "Earnings", "earnings": [{"code": code, "report_date": [d]} for d in days]}
    if kind == "Nx":                                                          # an entry with the first day, and the later reports inside it without a name: its heirs - and they are read
        return {"type": "Earnings", "earnings": [{"code": code, "report_date": days[0], "next": [{"report_date": d} for d in days[1:]]}]}
    if kind == "Rt":                                                          # the answer names the security itself, and the entries of its list give no name: malformed - and their days are read
        return {"type": "Earnings", "code": code, "earnings": [{"report_date": d} for d in days]}
    if kind == "Cp":                                                          # ... the later reports inside the entry with a null for a name: the entry's too - and they are read
        return {"type": "Earnings", "earnings": [{"code": code, "report_date": days[0], "next": [{"ticker": None, "report_date": d} for d in days[1:]]}]}
    if kind == "Fb":                                                          # its reports - and an object that names it, with a fiscal date, inside the report date of another's entry: no report for it
        return {"type": "Earnings", "earnings": [{"code": code, "report_date": d} for d in days] + [{"code": "QQH.US", "report_date": {"code": code, "date": "2026-11-10"}}]}
    if kind == "Fk":                                                          # its reports - and beside the list, under its code as a key, a LIST that holds an object with a fiscal date: no report for it
        return {"type": "Earnings", "earnings": [{"code": code, "report_date": d} for d in days], code: [{"date": "2026-09-30"}]}
    if kind == "Bn":                                                          # its name in an object, with the exchange and the company's name beside the code: no name - malformed, its day read
        return {"type": "Earnings", "earnings": [{"code": {"value": code, "exchange": "US", "name": "QQA Corp"}, "report_date": d} for d in days]}
    if kind == "Bs":                                                          # an empty earnings list, and the reports under another key beside it: no report - and they are read
        return ('{"type":"Earnings","earnings":[],"data":[%s]}' % listed).encode()
    if kind == "Ky":                                                          # the reports under their code as a key, a null for a name in each: the key's - and they are read
        return ('{"type":"Earnings","earnings":{"%s":[%s]}}' % (code, ",".join('{"ticker":null,"report_date":"%s"}' % d for d in days))).encode()
    if kind == "It":                                                          # the code again under "Ticker": a marked name that agrees - malformed, its day read
        return ('{"type":"Earnings","earnings":[%s]}' % ",".join('{"code":"%s","Ticker":"%s","report_date":"%s"}' % (code, code, d) for d in days)).encode()
    if kind == "L":                                                           # an entry of the other name's code beside this code's ticker without its venue: of two securities
        return one("QQH.US", ticker=code.rpartition(".")[0])
    if kind == "Dd":                                                          # ONE entry whose report date is given twice: malformed - and both days are read
        return ('{"type":"Earnings","earnings":[{"code":"%s",%s}]}' % (code, ",".join('"report_date":"%s"' % d for d in days))).encode()
    if kind == "Sy":                                                          # the symbols that the answer echoes, twice: no report for the request - its days are read
        return ('{"type":"Earnings","symbols":"%s","symbols":"QQX.US","earnings":[%s]}' % (code, listed)).encode()
    return 404 if kind == "R" else 503                                        # R: the provider does not know the code; F: an outage (X: its whole call raises - model_run)


def model_primary(said, under):
    """The provider, answering every request by the spelling that it holds (said: spelling -> its word)."""
    async def respond(request):
        if "/calendar/earnings" not in str(request.url.path):
            return httpx.Response(200, json=[], request=request)
        codes = str(request.url.params.get("symbols")).split(",")
        mine = [c for c in codes if c in said]
        answer = model_answer(said[mine[0]], SPELT.get(under, mine[0])) if mine else {"type": "Earnings", "symbols": ",".join(codes), "earnings": []}
        if isinstance(answer, int):
            return httpx.Response(answer, json={}, request=request)
        if isinstance(answer, bytes):
            return httpx.Response(200, content=answer, headers={"content-type": "application/json"}, request=request)
        return httpx.Response(200, json=answer, request=request)
    return respond


def model_run(monkeypatch, was, day, draw, stamp):
    """One run of the sync on `day` over what the last run left (was: its page and the securities it still held unread; None: there was
    none): (the page it leaves with its notes at `stamp`, the securities it still holds unread, whether a row's date was changed on
    the tab before it ran - and to what)."""
    page_, says1, says2, under, falls1, falls2, tab, clock, asks = draw[:9]
    names = tuple(SPELT[x] for x in page_ if x in SPELT) + ("QQH.US",)      # in the page's own order: the harvest's
    asked_ = {CODE[SPELT[x]] for x in page_ if x in SPELT}
    said = {c: (says1 if asks == "together" else w) for c, w in ((C1, says1), (C2, says2)) if c in asked_}      # by the request's code; together: one request, one word
    as_the_workflow_asks(monkeypatch, venues="off" if asks == "together" else "on")
    kw, changed = {}, None
    if was is not None:
        grid, unread, harvested = was
        page = [list(r) for r in grid]
        mine = next((n for n, r in enumerate(page) if n and r[0] in SPELT.values() and r[1]), None)      # the security's first row that holds a date
        bare = next((n for n, r in enumerate(page) if n and r[0] in SPELT.values()), None)                # ... or, to write a date into, its first row at all (P1-5 of 013bbe3c)
        if tab == "erase" and mine:
            page[mine][1] = ""
        elif tab.startswith("set:") and (mine or bare):
            page[mine or bare][1] = changed = POOL[tab[4:]]
        # (the last run's record may keep no copy of its page's days - too long for its cell: only on a tab that was not touched,
        # for a touched tab without the copy stops the run until a person has looked)
        less = dict(dates=None, sources=[]) if (draw[9:] == ("none",) and page == [list(r) for r in grid]) else {}
        kw = dict(calendar=page, run_of=ran(grid, harvested, unread=unread, **less))      # the record of the run that wrote the page: of the names THAT run harvested
    shows = {cp._yahoo_symbol_for_cal(SPELT[x]): {"Earnings Date": ["soon"] if f == "y!" else [D(*map(int, POOL[y].split("-"))) for y in f.partition(":")[2]]}
             for x, f in (("1", falls1), ("2", falls2)) if f != "-"}
    yf = YahooEach(shows) if shows else None                                  # off when it shows nothing of either spelling
    real, carry = cp.fetch_event_context_report_sync, sync.apply_sticky

    def boom(symbols, today=None):
        raise RuntimeError("synthetic")

    def at_midnight(*a, **k):                                                 # the clock passes midnight when what is known has been put together
        out = carry(*a, **k)                                                  # (the run's function leaves its list on the name that the module holds: this one)
        monkeypatch.setattr(sync, "_today_riyadh", lambda: day + dt.timedelta(days=1))
        return out
    at_midnight.unread = []
    if "X" in said.values():
        monkeypatch.setattr(cp, "fetch_event_context_report_sync", boom)
    if clock == "late":
        monkeypatch.setattr(sync, "apply_sticky", at_midnight)
    try:
        code, out, _w = synced(monkeypatch, model_primary(said, under), yf=yf, today=day - dt.timedelta(days=1 if clock == "night" else 0), day=day,
                               main=names, held_=(), **kw)
        left = list(sync.apply_sticky.unread)
    finally:
        monkeypatch.setattr(cp, "fetch_event_context_report_sync", real)
        monkeypatch.setattr(sync, "apply_sticky", carry)
    assert code == 0, draw
    return [[c.replace(EVE, stamp) if isinstance(c, str) else c for c in r] for r in out], left, changed, names


class Security:
    """What ought to be known of the security after each run, kept apart from the code: the reports that are known, whether a report of
    it was not read, for each spelling the date that an answer stands behind (and since when), and how each spelling's last request
    went."""
    def __init__(self):
        self.days, self.unread, self.behind, self.last, self.under = set(), False, {}, {}, set()      # under: the spellings it stood on the pages under while unread

    def run(self, day, draw, stamp, changed):
        page_, says1, says2, under, falls1, falls2, _tab, _clock, asks = draw[:9]
        today = day.isoformat()
        self.days = {d for d in self.days if d >= today}
        self.behind = {s: v for s, v in self.behind.items() if v[0] >= today}
        if changed and changed >= today:
            self.days.add(changed)                                            # a day that only the changed tab shows: known, and nobody's
        on = [SPELT[x] for x in page_ if x in SPELT]                          # the spellings on the page
        if not on:
            return                                                            # the security is on no page: nothing is asked, and nothing is forgotten
        codes = sorted({CODE[s] for s in on})                                 # the codes that it is asked under, in the order of a request's codes
        requests = [(codes, says1)] if asks == "together" else [([c], w) for c, w in ((C1, says1), (C2, says2)) if c in codes]      # the codes of each request, and its answer
        if any(w == "X" for _held, w in requests):                            # the provider's call raised: nothing is said, nothing is forgotten, no time is kept
            for s in on:
                self.last[s] = "failed"
                self.behind.pop(s, None)
            self.under |= set(on) if self.unread else set()
            return
        word_, own_, loose__ = {}, {}, {}                                     # by the request's code: every spelling that is asked under it has its answer
        for holds, w in requests:
            kind, _, ds = w.partition(":")
            read = sorted(POOL[x] for x in ds if POOL[x] >= today)
            named = SPELT[under] if SPELT.get(under) in holds else holds[0]   # the code that the entries are given to (the other spelling of the one asked code is its own)
            twice = kind in ("W", "Wl", "We", "C", "Cn", "Sy", "O", "Bs", "Ky", "Nx", "Cp", "Fb", "Fk")      # the list - or the symbols - given twice or under another name, or a report that is no entry of the list: no report for the request, and its days are read
            for c in holds:
                me = c == named
                word_[c] = ("answered" if kind in ("A", "P") or (kind in ("M", "Dd", "Bx") and not me) else "rejected" if kind == "R" else        # the primary's own word for each code
                            "malformed" if twice or kind in ("T", "I", "L") or kind in NOBODY or (kind in ("M", "Md", "Mp", "Mq", "Mo", "It", "Dd", "Bx", "Rt", "Bn") and me) else "failed")
                own_[c] = read if (kind == "P" or (kind == "A" and me)) else []               # the primary's own valid dates (an entry under both spellings is each one's)
                loose__[c] = read if (me and (twice or kind in ("Fd", "Md", "Mp", "Mq", "Mo", "It", "Dd", "Bx", "Rt", "Bn"))) else []      # dates read from an answer that failed or was no report
        word, own, loose_ = ({s: d[CODE[s]] for s in on} for d in (word_, own_, loose__))
        falls = {s: (falls1 if TICKER[s] == "1" else falls2) for s in on}                   # the fallback's word on each spelling: to Yahoo they are two tickers
        other = {s: (sorted(POOL[x] for x in falls[s].partition(":")[2] if POOL[x] >= today) if falls[s] not in ("-", "y!") else []) for s in on}
        odd = any(falls[s] == "y!" for s in on)
        bad = odd or "malformed" in word.values()                                         # ANY reading of the security that was no report
        # read anew: by the provider's own answer under some spelling - or it knows NO code under which the security has stood
        # unread (each of them is asked in this run, and turned away), and the fallback answers
        anew = "answered" in word.values() or (any(other.values()) and all(w == "rejected" for w in word.values()) and not ({CODE[x] for x in self.under} - set(codes)))
        replaced = not bad and any(word[s] == "answered" and own[s] for s in on)          # a whole answer names a report of it that is still ahead - and no reading of it was no report
        self.unread = bad or (self.unread and not anew)
        self.under = (self.under | set(on)) if self.unread else set()
        fresh = {s: set(own[s]) | set(loose_[s]) | set(other[s]) for s in on}
        every = set().union(*fresh.values())
        self.days = every if replaced else self.days | every
        first = min(self.days) if self.days else None
        for s in list(self.behind):
            if replaced or self.behind[s][0] != first:
                self.behind.pop(s)                                            # a time stands behind the security's NEXT report alone, and not behind what was replaced
        for s in on:
            answered = word[s] == "answered" or (word[s] in ("failed", "rejected") and bool(other[s]))      # by the primary, or - where it gave no answer - by the fallback
            if self.unread:
                self.last[s] = "malformed"
                self.behind.pop(s, None)
                continue
            self.last[s] = "answered" if answered else "failed"
            mine = min(fresh[s]) if fresh[s] else None
            if answered and mine is not None and mine == first and (mine in own[s] or mine in other[s]):
                self.behind[s] = (first, stamp)                              # its own answer's first date: the primary's own, or the fallback's - never a failed answer's


def model_faults(monkeypatch, draws):
    was, known, out = None, Security(), []
    for draw, day in zip(draws, MODEL_DAYS):
        night = draw[7] == "night"                                           # (the page, the two answers, the entries' spelling, the fallback's two, the tab, the clock, how it is asked, the record's copy)
        stamp = "%s %s" % (day.isoformat(), "01:30" if night else "23:30")
        grid, unread, changed, harvested = model_run(monkeypatch, was, day, draw, stamp)
        was = (grid, unread, harvested)
        known.run(day, draw, stamp, changed)
        cal = [CAL_HEAD] + [list(r) for r in grid[1:]]
        rows = dp.read_earnings(cal)
        for later in ((0, 1) if night else (1, 2)):                           # the cuts of the next two mornings, 10:00 Riyadh
            cut_day = day + dt.timedelta(days=later)
            cut_at = dt.datetime(cut_day.year, cut_day.month, cut_day.day, 7, 0, tzinfo=dt.timezone.utc)
            ahead = sorted(d for d in known.days if d >= cut_day.isoformat())
            near = bool(ahead) and (D(*map(int, ahead[0].split("-"))) - cut_day).days <= 7
            for s in (SPELT[x] for x in draw[0] if x in SPELT):
                row = rows.get(s)
                got = dp.earnings_evidence(row, cut_day, 7, {"complete": True}, cut_at)
                where = (draws, day.isoformat(), cut_day.isoformat(), s, ahead, got["state"], got["why"], grid[1:])
                if near and got["state"] != "BLOCK":
                    out.append(("A", where))
                if got["state"] == "BLOCK" and not near:
                    out.append(("E", where))
                if known.unread and (got["state"] == "CLEAR" or got["eligible"]):
                    out.append(("D", where))
                if got["state"] == "CLEAR":
                    d = row["date"].isoformat() if row and row.get("date") else None
                    held_ = known.behind.get(s)
                    age = None if not held_ else (cut_at - dt.datetime.strptime(held_[1], "%Y-%m-%d %H:%M").replace(tzinfo=dp.RIYADH)).total_seconds() / 3600.0
                    if held_ is None or held_[0] != d or age > 36 or (ahead and ahead[0] != d):
                        out.append(("B", where))
                elif got["eligible"] and (known.last.get(s) != "answered" or near):
                    out.append(("C", where))
    return out


def model_draw(rnd):
    fall = rnd.choice(FALLS)                                                  # the fallback: two times in three the same of both spellings
    return (rnd.choice(PAGES_), rnd.choice(SAYS), rnd.choice(SAYS), rnd.choice(UNDER), fall, fall if rnd.random() < 0.66 else rnd.choice(FALLS), rnd.choice(TABS), rnd.choice(CLOCKS),
            rnd.choice(ASKS), rnd.choice(COPIES))


@pytest.mark.parametrize("seed", [1359, 1360, 1361])
def test_u9_the_model_of_three_days_of_runs(seed, monkeypatch, capsys):
    rnd = random.Random(seed)                                                 # the same draws on every run of the test: 3 x 800 sequences of three runs
    faults = []
    for _ in range(800):
        faults += model_faults(monkeypatch, tuple(model_draw(rnd) for _ in MODEL_DAYS))
        capsys.readouterr()
    assert not faults, "%d fault(s), of the rules %s; the first: %r" % (len(faults), sorted({k for k, _w in faults}), faults[0])


def both(page, says, falls="-", tab="ok", clock="eve", asks="apart", under="own", copy_="kept"):
    """A draw in which each spelling's request is answered alike, under its own code (asks "together": one request for both)."""
    return (page, says, says, under, falls, falls, tab, clock, asks, copy_)


def two(first, second, falls="-", tab="ok", clock="eve", falls2=None):
    """A draw with both spellings on the page: QQA.B.US's request is answered with `first`, QQA-B.US's with `second` (falls2: the fallback
    says this of QQA-B.US, and `falls` of QQA.B.US)."""
    return ("12", first, second, "own", falls, falls if falls2 is None else falls2, tab, clock, "apart", "kept")


@pytest.mark.parametrize("name,draws", [
    # the reviewed cases of ab5c4d2e
    ("three reports, and the runs after fail", (both("1", "A:bcd"), both("1", "F"), both("1", "F"))),
    ("an earlier fallback, and the restoring", (both("1", "A:d"), both("1", "F", "y:b"), both("1", "F", tab="erase"))),
    ("a report after takes no other date's time", (both("1", "A:"), both("1", "A:a", "y:z"), both("1", "F"))),
    ("... nor when it is restored", (both("1", "A:"), both("1", "A:a", "y:z"), both("1", "F", tab="erase"))),
    ("a reading that was no report, across runs", (both("1", "M", "y:z"), both("1", "F", "y:z"), both("1", "X", "y:z"))),
    ("an entry of two securities", (both("1", "A:z"), both("1", "T:d"), both("1", "F"))),
    ("a run whose provider raised", (both("1", "A:bd"), both("1", "X"), both("1", "F", "y:z"))),
    # the reviewed cases of 49f8b279
    ("P1-1: after midnight the primary's date has passed and the fallback names a far one", (both("1", "A:d"), both("1", "A:"), both("1", "A:a", "y:z", clock="night"))),
    ("P1-1: the primary names a date and the fallback an earlier one - what was known is replaced", (both("1", "A:d"), both("1", "A:w", "y:z"), both("1", "A:w", "y:z"))),
    ("P1-2: unread, off every page for a run, back with an outage and the fallback", (both("1", "M"), both("0", "A:"), both("1", "F", "y:z"))),
    ("P1-2: unread under one spelling, back under the other", (both("1", "M"), both("2", "F", "y:z"), both("2", "F", "y:z"))),
    ("P1-2: the old spelling does not bring back what the new one's answer replaced", (both("1", "A:d"), both("2", "A:z"), two("A:", "A:z"))),
    ("P1-2: ... nor an unread mark that the new one's answer ended", (both("1", "Md:d"), both("2", "A:z"), two("F", "F"))),
    ("P1-3: an entry whose issuer cannot be told", (both("1", "A:z"), both("1", "U:d"), both("1", "F"))),
    ("P1-4: midnight inside the run", (both("1", "A:"), both("1", "A:"), both("1", "A:bd", clock="late"))),
    # one clock: after midnight the fallback's day has passed here, and a failed answer's date takes no word from the fallback
    ("one clock: a failed answer's date under the fallback's word", (both("1", "A:"), both("1", "A:"), both("1", "Fd:z", "y:a", clock="night"))),
    # the reviewed cases of 28a1adda: one security, two answers
    ("P1-1: a valid date under one spelling beside a report that is no report under the other", (two("A:d", "A:"), two("M", "A:z"), two("A:", "A:"))),
    ("P1-1: ... in the other orientation", (two("A:", "A:d"), two("A:z", "M"), two("A:", "A:"))),
    ("P1-1: ... and beside a damaged name whose day is read", (two("A:d", "A:"), two("A:z", "Md:z"), two("A:", "A:"))),
    ("P1-2: a rejection beside an outage does not read the report anew", (both("2", "M"), two("R", "F", "y:z"), two("R", "F", "y:z"))),
    ("P1-2: ... in the other order", (both("2", "M"), two("F", "R", "y:z"), two("F", "R", "y:z"))),
    ("P1-2: both spellings rejected, and the fallback answers", (both("2", "M"), two("R", "R", "y:z"), two("R", "R", "y:z"))),
    ("P1-2: rejected under the one spelling that is asked", (both("1", "M"), both("1", "R", "y:z"), both("1", "R"))),
    ("P1-2: unread under one spelling; the other alone on the page, turned away, and the fallback answers - absence resolves nothing", (both("2", "M"), both("1", "R", "y:z"), both("1", "R", "y:z"))),
    ("P1-2: ... until the first spelling is back and is turned away too", (both("2", "M"), both("1", "R", "y:z"), two("R", "R", "y:z"))),
    ("P1-3: the requested code with its venue left off", (both("1", "A:z"), both("1", "V:d"), both("1", "F"))),
    ("P1-3: a code with two class signs", (both("2", "A:z"), both("2", "S:d"), both("2", "F"))),
    ("P1-3: ... in another ticker: no code of anybody's", (both("1", "A:z"), both("1", "G:d"), both("1", "F"))),
    ("P1-3: the requested code's letters with its signs set otherwise", (both("1", "A:z"), both("1", "K:d"), both("1", "F"))),
    ("P1-4: the list is given twice, one entry each time", (both("1", "A:d"), both("1", "W:zw"), both("1", "F"))),
    ("P1-4: ... under both spellings", (two("A:d", "A:"), two("W:zw", "W:zw"), two("F", "F"))),
    ("P1-4: an empty list beside entries under the field in another case", (both("1", "M"), both("1", "A:"), both("1", "C:z"))),
    ("P2: one request for both spellings, and one entry that carries both", (both("12", "P:d", asks="together"), both("12", "A:", asks="together"), both("12", "F", asks="together"))),
    ("P2: ... asked apart", (both("12", "P:d"), two("A:", "A:"), two("F", "F"))),
    ("one request for both: a report that is no report under one, nothing under the other", (both("12", "A:d", asks="together", under="1"), both("12", "M", asks="together", under="2"),
                                                                                              both("12", "A:", asks="together"))),
    ("one request for both: neither spelling is known, and the fallback answers", (both("2", "M"), both("12", "R", "y:z", asks="together"), both("12", "R", "y:z", asks="together"))),
    # the fallback has an answer of its own for each spelling too
    ("the fallback's value is no date under one spelling, and a far date under the other", (two("A:d", "A:"), two("A:", "A:", "y!", falls2="y:z"), two("F", "F", "-", falls2="y:z"))),
    ("... in the other orientation", (two("A:", "A:d"), two("A:", "A:", "y:z", falls2="y!"), two("F", "F", "y:z", falls2="-"))),
    ("... and with no report known: the far date under the other spelling clears nothing", (two("A:", "A:"), two("A:", "A:", "y!", falls2="y:z"), two("A:", "F", "-", falls2="y:z"))),
    ("... in the other orientation, with no report known", (two("A:", "A:"), two("A:", "A:", "y:z", falls2="y!"), two("F", "A:", "y:z", falls2="-"))),
    ("neither spelling is known, and the fallback knows one of them", (both("2", "M"), two("R", "R", "-", falls2="y:z"), two("R", "R", "-", falls2="y:z"))),
    ("an outage under one spelling with the fallback's date, a rejection under the other without one", (both("1", "M"), two("F", "R", "y:z", falls2="-"), two("F", "R", "y:z", falls2="-"))),
    # the reviewed cases of b3b9da28
    ("P1-1: a far date known; the near one in a list that is followed by an empty one", (both("1", "A:z"), both("1", "Wl:d"), both("1", "A:"))),
    ("P1-1: ... that follows an empty one", (both("1", "A:z"), both("1", "We:d"), both("1", "A:"))),
    ("P1-1: ... under EARNINGS beside an empty list", (both("1", "A:z"), both("1", "C:d"), both("1", "A:"))),
    ("P1-1: ... under Earnings alone", (both("2", "A:z"), both("2", "Cn:d"), both("2", "F"))),
    ("P1-1: ... as two lists of one object each", (both("1", "A:z"), both("1", "W:dz"), both("1", "A:"))),
    ("P1-1: a contradiction with a far day only clears nothing", (both("1", "A:"), both("1", "Wl:z"), both("1", "F"))),
    ("P1-2: a name under Ticker beside the other name's code", (both("2", "A:z"), both("2", "I:d"), both("2", "F"))),
    ("P1-2: a dash beside the readable code - the day is read, and outlives the next whole answer", (both("1", "A:z"), both("1", "Mp:d"), both("1", "A:"))),
    ("P1-2: ... and #N/A", (both("2", "A:"), both("2", "Mq:z"), both("2", "A:"))),
    ("P1-2: the other name's code beside this one's ticker without its venue - of two securities", (both("2", "A:z"), both("2", "L:d"), both("2", "F"))),
    ("P1-1: a report date given twice - the nearer day is read, and outlives the next whole answer", (both("1", "A:z"), both("1", "Dd:zd"), both("1", "A:"))),
    ("P1-1: the symbols echoed twice - no report for the request", (both("1", "A:z"), both("1", "Sy:d"), both("1", "F"))),
    ("P1-1: ... and what was known does not clear on it", (both("1", "A:z"), both("1", "Sy:w"), both("1", "F"))),
    ("P1-3: QQA.B first, QQA.B.US second - the primary's near date and the fallback's far one", (both("31", "A:d", "y:z"), both("31", "F", "y:z"), both("31", "F"))),
    ("P1-3: ... QQA.B.US first", (both("13", "A:d", "y:z"), both("13", "F", "y:z"), both("13", "F"))),
    ("P1-3: QQA-B, a second request of the same security, first", (both("41", "A:d", "y:z"), both("14", "F", "y:z"), both("4", "F", "y:z"))),
    ("P1-3: all four spellings, in both orders", (both("1234", "A:d", "y:z"), both("4321", "A:", "y:z"), both("4321", "F", "y:z"))),
    ("P1-3: unread under QQA.B, back as QQA.B.US in an outage with the fallback's date", (both("3", "M"), both("1", "F", "y:z"), both("1", "F", "y:z"))),
    ("P1-3: ... back as QQA-B, turned away with the fallback's date: QQA.B was not asked", (both("3", "M"), both("2", "R", "y:z"), both("2", "R", "y:z"))),
    ("a name without a venue: what the run read of its report is not forgotten overnight", (both("4", "A:d"), both("4", "F", "y:z"), both("4", "F", "y:z"))),
    ("... nor while it is on no page for a run", (both("4", "A:d"), both("0", "A:"), both("4", "F", "y:z"))),
    # the reviewed cases of d8e850a2
    ("P1-1/ruling 1: the code's own ticker beside it - the day is read, and outlives the next whole answer", (both("1", "A:z"), both("1", "Mo:d"), both("1", "A:"))),
    ("P1-2: the code again under Ticker - malformed, and the day is kept", (both("2", "A:z"), both("2", "It:d"), both("2", "A:"))),
    ("P1-3: one report where the list should stand", (both("1", "A:z"), both("1", "O:d"), both("1", "A:"))),
    ("P1-3: ... with a far day: what was known does not clear on it", (both("1", "A:z"), both("1", "O:w"), both("1", "F"))),
    ("P1-4: a name without a venue, and a record that keeps no copy of its page's days", (both("4", "A:d"), both("4", "F", "y:z", copy_="none"), both("4", "F", "y:z", copy_="none"))),
    ("P1-4: ... with a day on which no page names it", (both("4", "A:d"), both("0", "A:", copy_="none"), both("2", "F", "y:z", copy_="none"))),
    ("P1-5: QQA-B becomes QQA-B.US; the primary is out, the fallback names a near day and then a far one", (both("4", "F", "y:d"), both("2", "F", "y:z"), both("2", "F", "y:z"))),
    ("P2: unread under QQA-B, then QQA-B.US alone, turned away, and the fallback answers - one request on both days", (both("4", "M"), both("2", "R", "y:z"), both("2", "R", "y:z"))),
    ("P2: ... but unread under QQA.B, which another request asks", (both("3", "M"), both("2", "R", "y:z"), both("2", "R", "y:z"))),
    # the reviewed cases of 013bbe3c
    ("P1-2: an empty list, and the report under another key beside it", (both("1", "A:z"), both("1", "Bs:d"), both("1", "A:"))),
    ("P1-2: ... what was known does not clear on it", (both("1", "A:z"), both("1", "Bs:w"), both("1", "F"))),
    ("P1-3: the report under its code, a null for a name inside", (both("2", "A:z"), both("2", "Ky:d"), both("2", "A:"))),
    ("P1-5: a date written into the row of QQA-B, and the page turns to QQA-B.US in an outage", (both("4", "A:"), both("2", "F", "y:z", tab="set:d"), both("2", "F", "y:z"))),
    ("P1-5: ... of QQA.B, and the page turns to QQA.B.US", (both("3", "A:"), both("1", "F", "y:z", tab="set:d"), both("1", "F", "y:z"))),
    ("P1-5: ... with both spellings on the next page", (both("4", "A:"), both("42", "F", "y:z", tab="set:d"), both("2", "F", "y:z"))),
    # the reviewed cases of d816c215
    ("ruling 3: a report date in a box keeps its day, and the next empty answer does not clear it", (both("1", "A:z"), both("1", "Bx:d"), both("1", "A:"))),
    ("P1-4: a report inside an entry without a name of its own is the entry's heir", (both("2", "A:z"), both("2", "Nx:zd"), both("2", "A:"))),
    ("P1-4: ... under both spellings, and an outage after it", (two("A:z", "A:z"), two("Nx:wd", "A:"), two("F", "F"))),
    # the reviewed cases of 6c6d7cee
    ("P1-2 A: the answer names the security, its entries do not - and the next empty answer does not clear the day", (both("1", "A:z"), both("1", "Rt:d"), both("1", "A:"))),
    ("P1-2 B: a null for a name in a report inside the entry", (both("2", "A:z"), both("2", "Cp:zd"), both("2", "A:"))),
    ("P1-3: named with a fiscal date inside another's report date - what was known of it does not clear on that answer", (both("1", "A:d"), both("1", "Fb:z"), both("1", "A:z"))),
    ("P1-4: a date written into the row of QQA-B, a day on which no page names it, and QQA-B.US in an outage", (both("4", "A:"), both("0", "A:", tab="set:d"), both("2", "F", "y:z"))),
    ("P1-4: ... of QQA.B, and QQA.B.US comes back", (both("3", "A:"), both("0", "A:", tab="set:d"), both("1", "F", "y:z"))),
    ("P1-4: ... with a record that keeps no copy of its page's days on the last day", (both("4", "A:"), both("0", "A:", tab="set:d"), both("2", "F", "y:z", copy_="none"))),
    # the reviewed cases of ac0eff29
    ("P1-1: a fiscal-only object in a list under the security's key - what was known of it does not clear on that answer", (both("1", "A:d"), both("1", "Fk:z"), both("1", "A:z"))),
    ("P1-2: the name in an object, the exchange beside the code - the day is read, and outlives the next whole answer", (both("1", "A:z"), both("1", "Bn:d"), both("1", "A:"))),
    ("P1-2: ... under both spellings, in one request", (both("12", "A:z", asks="together"), both("12", "Bn:d", asks="together"), both("12", "A:", asks="together")))])
def test_u9_the_reviewed_cases_are_draws_of_the_model(name, draws, monkeypatch, capsys):
    assert model_faults(monkeypatch, draws) == [], name


# ----------------------------------------------------------------------------------------------------------------------------------- #
# The reviewer's own suite for 013bbe3c (32 cases; 18 of them failed on that head). Its source stands byte for byte in
# tests/test_calendar_review_013bbe3c.py (sha256 12daaa29c6dd7363b1c59a973c446d96f761bf558207e335c142ec9af428b3e3); its cases are run
# with this file, in the job that runs this file. (When that module is the one being imported first, it brings this one in and
# collects its own cases itself.)
# ----------------------------------------------------------------------------------------------------------------------------------- #
import sys  # noqa: E402

_REVIEW = sys.modules.get("tests.test_calendar_review_013bbe3c")
if _REVIEW is None or hasattr(_REVIEW, "test_incomplete_scan_cannot_authorize_a_distant_date"):
    from tests.test_calendar_review_013bbe3c import (  # noqa: E402,F401
        assess,
        test_changed_prior_tab_keeps_a_near_date_by_security,
        test_exact_requested_ticker_conflicts_before_placeholder,
        test_explicit_missing_value_does_not_implicate_na,
        test_explicit_us_venue_survives_two_outages,
        test_incomplete_scan_cannot_authorize_a_distant_date,
        test_keyed_identity_survives_an_empty_answer,
        test_known_near_report_is_independent_of_other_fields,
    )
    # ... and its 22 further cases for d816c215 (12 of them failed on that head), as they were given
    from tests.test_calendar_review_d816c215 import test_near, test_next_day, test_other_listing  # noqa: E402,F401
    # ... and its 40 for 6c6d7cee (23 of them failed on that head), as they were given
    from tests.test_calendar_review_6c6d7cee import (  # noqa: E402,F401
        test_child,
        test_class_alias,
        test_fiscal,
        test_keep_prior,
        test_prior_cell,
        test_root,
        test_unchanged_name,
        test_unresolved_parent,
    )
    # ... and its 42 for ac0eff29 (24 of them failed on that head), as they were given (sha256 167d3d9466897ba4d98aff03a489848fec2eee8cd1e84ce3c81cc60b3ebb00f7)
    from tests.test_calendar_review_ac0eff29 import (  # noqa: E402,F401
        test_box,
        test_capacity,
        test_exchange,
        test_header,
        test_keyed,
        test_two,
    )
    # ... and its 27 for a23f06d2 (13 of them failed on that head), as they were given (sha256 ee81a7f2fff19ca41a14ac83339a8a9cabb78aeb8ec51d04ef22131e19d0bb03)
    from tests.test_calendar_review_a23f06d2 import (  # noqa: E402,F401
        test_bare_room,
        test_child_key,
        test_count_ground,
        test_description,
        test_fiscal_box,
    )
    # ... and its 32 for eb40a90f (18 of them failed on that head), as they were given (sha256 9be7d22381a9a160ce9a69ff7fbd6e37e7c014270670cd9983731b4326bc81dc)
    from tests.test_calendar_review_eb40a90f import (  # noqa: E402,F401
        test_caption,
        test_fiscal_values,
        test_only_key,
        test_rollover,
        test_two_erasures,
    )
    # ... and its 36 for 61ac5169 (17 of them failed on that head), as they were given (sha256 39d46fc3663a45f35ebdd99acb3b7595086cb6d28ee6f0c94e5e0671b030f3fe)
    from tests.test_calendar_review_61ac5169 import (  # noqa: E402,F401
        test_fiscal_owner,
        test_list_owner,
        test_local_identity,
        test_outer_list,
        test_prior_width,
    )
