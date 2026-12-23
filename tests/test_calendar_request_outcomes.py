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
from tests.test_plan_publication import ANSWERED, CAL_HEAD, NO_DATE, record  # noqa: E402
from tests.test_selection_evidence import DIAG, EVE, OLD, TODAY, earn_cut, held, kinds, ledger, picks  # noqa: E402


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
        return httpx.Response(404, json={}, request=request) if "QQB.US" in codes else httpx.Response(200, json=DATES, request=request)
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
    assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_failed"]) == ("CLEAR", False)      # its date is an answer that was seen, with its time and its source
    assert (seen["QQB.US"]["earn"], seen["QQB.US"]["earn_failed"], seen["QQB.US"]["earn_needed"]) == ("UNKNOWN", True, True) and "42.7 hours before the cut" in seen["QQB.US"]["earn_why"]
    assert kinds(b) == {"QQA.US": DIAG, "QQB.US": "PIPELINE"} and held(b)["primary"]      # technical for the names it covers no longer
    none = earn_cut([CAL_HEAD], monkeypatch)                                  # and a calendar that was never written: nobody was answered
    assert set(kinds(none).values()) == {"PIPELINE"} and "Calendar_Events" in record(none)["cut"]["disposition"]["primary"] and held(none)["primary"]
    missing = CalBook()
    missing.tabs["Top_10_Investments"].fail = type("WorksheetNotFound", (Exception,), {})("gone")
    monkeypatch.setattr(sync, "_open_book", lambda: missing)
    assert sync.main(["--write"]) == 2 and "try 2 of 3" not in capsys.readouterr().err      # a page that is not there is not tried again


def test_t2_what_the_provider_says_of_each_request(monkeypatch):
    provider(monkeypatch, earnings(DATES))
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
    assert cp._earnings_items({"earnings": []}) == [] and cp._earnings_items([1]) == [1]
    for odd in ({"error": "x"}, {"earnings": None}, None, "text", 5):
        with pytest.raises(ValueError):
            cp._earnings_items(odd)
