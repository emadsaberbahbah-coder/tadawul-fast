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
The rules of the plan itself are in tests/test_selection_evidence.py (S4, T5), which runs without an HTTP library.
"""
from __future__ import annotations

import datetime as dt
import re

import pytest

httpx = pytest.importorskip("httpx")

from core.providers import calendar_provider as cp  # noqa: E402
from scripts import plan_publication as pp  # noqa: E402
from scripts import run_calendar_sync as sync  # noqa: E402
from tests.test_daily_plan import _env  # noqa: E402,F401  (autouse)
from tests.test_plan_publication import ANSWERED, CAL_HEAD, NO_DATE, record, run  # noqa: E402
from tests.test_daily_plan import NOW, ROOT, Sheet, book  # noqa: E402
from tests.test_selection_evidence import DIAG, EVE, OLD, RUN_TAB, TODAY, earn_cut, held, kinds, ledger, picks, tabs  # noqa: E402
from scripts import daily_plan as dp  # noqa: E402


def provider(monkeypatch, respond):
    """calendar_provider with its HTTP answered by `respond`: the real requests, batches and error handling."""
    monkeypatch.setattr(cp, "_client", lambda: httpx.AsyncClient(transport=httpx.MockTransport(respond)))
    monkeypatch.setattr(cp, "is_enabled", lambda: True)
    monkeypatch.setattr(cp, "_flag_enabled", lambda: True)
    monkeypatch.setattr(cp, "_api_key", lambda: "synthetic")
    monkeypatch.setattr(cp, "_today", lambda: TODAY)
    monkeypatch.setattr(cp, "_yahoo_fallback_enabled", lambda: False)

    async def no_dividends(_symbols, *a, **k):
        return {}
    monkeypatch.setattr(cp, "fetch_next_exdiv_map", no_dividends)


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

    def __init__(self, main=("QQA.US", "QQB.US"), held_=("QQH.US",), calendar=None, fail=None):
        self.tabs = {"Top_10_Investments": self.Tab([["Symbol"]] + [[s] for s in main], fail), "My_Portfolio": self.Tab([["Symbol"]] + [[s] for s in held_]),
                     "Calendar_Events": self.Tab(calendar if calendar is not None else [list(sync.HEADERS)])}

    def worksheet(self, name):
        return self.tabs[name]


def synced(monkeypatch, respond, capsys=None, **kw):
    """One run of the calendar's sync on the provider's real code: (exit code, the tab as the plan will read it, its writes). The time that
    a run stamps is the machine's own: it is set to the evening before the cut."""
    provider(monkeypatch, respond)
    wb = CalBook(**kw)
    monkeypatch.setattr(sync, "_open_book", lambda: wb)
    monkeypatch.setattr(sync, "_today_riyadh", lambda: TODAY - dt.timedelta(days=1))
    monkeypatch.setattr(sync, "_PAGE_WAIT_S", 0)
    monkeypatch.delenv("TFB_CALENDAR_PAGES", raising=False)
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
    assert ctx == cp.fetch_event_context_sync(["QQA.US", "QQB.US"]) and said == {"earnings": {s: {"outcome": "answered", "why": ""} for s in ("QQA.US", "QQB.US")}}
    monkeypatch.setattr(cp, "is_enabled", lambda: False)
    assert cp._run_sync(cp.fetch_earnings_report(["QQA.US"])) == ({}, {"QQA.US": {"outcome": "not asked", "why": "the provider is switched off or has no key"}})
    monkeypatch.setattr(cp, "_flag_enabled", lambda: False)
    assert cp.fetch_event_context_report_sync(["QQA.US"])[1] == {"earnings": {"QQA.US": {"outcome": "not asked", "why": "the calendar is switched off"}}}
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
    ("the earliest of two, and one that has passed", [{"code": "qqa.us", "report_date": "2027-02-10"}, {"symbol": "QQA.US", "date": "2026-11-12"}, {"code": "QQA.US", "report_date": "2026-11-09"}],
     {"QQA.US": ("answered", "", "2026-11-12"), "QQB.US": OK_}),
    ("an error beside an empty list", {"error": "limit", "earnings": []}, {c: ("failed", "the answer carries an error", "") for c in ASKED}),
    ("errors beside a list with a date", {"Errors": ["x"], "earnings": [{"code": "QQA.US", "report_date": "2026-11-12"}]},
     {"QQA.US": ("failed", "the answer carries an error", "2026-11-12"), "QQB.US": ("failed", "the answer carries an error", "")}),      # the date that could be read is kept: it must still block
    ("a message beside the list", {"message": "try later", "earnings": []}, {c: ("failed", "the answer carries an error", "") for c in ASKED}),
    ("an error that is empty is none", {"error": "", "errors": [], "message": None, "earnings": []}, {"QQA.US": OK_, "QQB.US": OK_}),
    ("a list that holds null", [None], {c: ("failed", "the answer holds an entry that names no code", "") for c in ASKED}),
    ("a list that holds null beside a date", [None, {"code": "QQA.US", "report_date": "2026-11-12"}],
     {"QQA.US": ("failed", "the answer holds an entry that names no code", "2026-11-12"), "QQB.US": ("failed", "the answer holds an entry that names no code", "")}),
    ("an entry without a code", [{"report_date": "2026-11-12"}], {c: ("failed", "the answer holds an entry that names no code", "") for c in ASKED}),
    ("an entry that is text", ["QQA.US"], {c: ("failed", "the answer holds an entry that names no code", "") for c in ASKED}),
    ("31 November", [{"code": "QQA.US", "report_date": "2026-11-31"}], {"QQA.US": ("failed", "its report date is not a date", ""), "QQB.US": OK_}),      # the entry's own code alone
    ("31 November beside a real date", [{"code": "QQA.US", "report_date": "2026-11-31"}, {"code": "QQA.US", "report_date": "2026-12-24"}],
     {"QQA.US": ("failed", "its report date is not a date", "2026-12-24"), "QQB.US": OK_}),
    ("a date cut short", [{"code": "QQA.US", "report_date": "2026-11"}], {"QQA.US": ("failed", "its report date is not a date", ""), "QQB.US": OK_}),
    ("no date at all", [{"code": "QQA.US"}], {"QQA.US": ("failed", "its report date is not a date", ""), "QQB.US": OK_}),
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
    assert got == {"QQV.LSE": ("answered", "", "2026-11-12")} and cp._earnings_read([{"code": "QQV.L", "report_date": "2026-11-12"}], ["QQV.LSE"], TODAY)["QQV.LSE"][0] == "failed"
    # a share class is one code under either spelling of its ticker - unless two codes of the request read the same way
    assert cp._earnings_read([{"code": "QQK.B.US", "report_date": "2026-11-12"}], ["QQK-B.US", "QQA.US"], TODAY) == {"QQK-B.US": ("answered", "", "2026-11-12"), "QQA.US": OK_}
    assert cp._earnings_read([{"code": "qqk-b.us", "report_date": "2026-11-12"}], ["QQK.B.US"], TODAY) == {"QQK.B.US": ("answered", "", "2026-11-12")}
    two = cp._earnings_read([{"code": "QQK/B.US", "report_date": "2026-11-12"}], ["QQK-B.US"], TODAY)
    assert two == {"QQK-B.US": ("failed", "the answer holds a code that was not asked", "")}
    both = cp._earnings_read([{"code": "QQK.B.US", "report_date": "2026-11-12"}], ["QQK-B.US", "QQK.B.US"], TODAY)      # asked under both: the entry is the one it names
    assert both == {"QQK-B.US": OK_, "QQK.B.US": ("answered", "", "2026-11-12")}
    assert cp._earnings_read([{"code": "QQK_B.US", "report_date": "2026-11-12"}], ["QQK-B.US", "QQK.B.US"], TODAY)["QQK-B.US"][0] == "failed"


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
    assert code == 0 and {s for s, n in notes.items() if n["outcome"] == "failed"} == set(who) and all(n["why"] == why for s, n in notes.items() if s in who), notes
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
    assert code == 0 and rows["QQA.US"][1] == "2026-11-12" and pp.earnings_answer(rows["QQA.US"][6])["outcome"] == "failed" and pp.earnings_seen(pp.earnings_answer(rows["QQA.US"][6])) is None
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
    assert record(b)["cut"]["considered"]["primary"]["QQB.US"]["earn_absent"] is True and record(b)["cut"]["evidence"]["calendar"]["complete"] is True
    changed = tabs(forecast=False, cal=cal[:2], run_of=record_)               # a row gone from the tab since the run wrote it: not that run's page
    assert run(changed, monkeypatch=monkeypatch) == 0 and kinds(changed) == {"QQA.US": DIAG, "QQB.US": "PIPELINE"}
    assert record(changed)["cut"]["evidence"]["calendar"]["complete_why"] == "the calendar is not the page that its run's record speaks of"
    # a run that only read the page back as it stood writes no record, and one whose page is not as it wrote it writes none either
    same = pp.main(["--producer", "calendar_sync"], book=wb, now=NOW, env=env)
    assert same == 0 and "the page is as it was: the record of the run that made it stays" in capsys.readouterr().out and pp.read_producer(wb.tabs[RUN_TAB].values, "calendar_sync") == said
    wb.tabs["Calendar_Events"].values[1][1] = "2027-01-15"
    assert pp.main(["--producer", "calendar_sync"], book=wb, now=NOW, env=env) == 0 and "no record: 1 cell(s) of the page are not as this run wrote them" in capsys.readouterr().out
    off = book(Calendar_Events=Sheet([list(r) for r in left["rows"]]))
    assert pp.main(["--producer", "calendar_sync"], book=off, now=NOW, env={}) == 0 and RUN_TAB not in off.tabs      # TFB_PLAN_PUBLICATION off: nothing written
    assert dp.PAGE in took["pages"] and pp.PAGES["calendar_sync"] == ("Calendar_Events", "A1:J5001") and pp.CALENDAR_MAX_H == 36.0
