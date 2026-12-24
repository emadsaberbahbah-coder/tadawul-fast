"""PR 1359, review of 013bbe3c. Offline synthetic earnings cases for the data-engine job.

Place this module in tests/ and run from the repository root with the full test
requirements. Use python -m pytest -q tests/test_calendar_review_013bbe3c.py.
The provider, calendar sync, producer readback, plan cut and receipt builder run.
All network and worksheet dependencies use in-memory fixtures. No seal is written.
"""
from __future__ import annotations

import datetime as dt
import json
from types import SimpleNamespace

import pytest

from tests import test_calendar_request_outcomes as cal
from tests.test_daily_plan import _env  # noqa: F401
from tests.test_selection_evidence import R, TWO

A = "QQA.US"
NEAR = "2026-11-12"
FAR = "2026-12-24"
YAHOO = "2026-12-22"
REPORT = {"code": A, "report_date": NEAR}
DISTANT = {"code": A, "report_date": FAR}
BLOCKED = ("BLOCK", "PIPELINE", "NO BUY")
CLEARED = ("CLEAR", "PICK", "BUY")


@pytest.fixture
def assess(monkeypatch, tmp_path, _env):  # noqa: F811
    """Two publications followed by the 10 November 2026 cut at 10:00 Riyadh."""
    cal.as_the_workflow_asks(monkeypatch)
    for key, value in {
        "TFB_PLAN_PUBLICATION": "on",
        "TFB_PLAN_PICKS": "2",
        "TFB_CALENDAR_EARNINGS_CHUNK": "50",
        "GITHUB_SHA": "c0ffee",
    }.items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("TFB_CALENDAR_PAGES", raising=False)
    monkeypatch.setattr(cal.sync, "_PAGE_WAIT_S", 0)

    def clock(instant):
        class Clock(dt.datetime):
            @classmethod
            def now(cls, tz=None):
                return instant.astimezone(tz)

        return SimpleNamespace(datetime=Clock, date=dt.date, timedelta=dt.timedelta, timezone=dt.timezone)

    def replay(symbol, first, second, change_prior=False):
        grid, proof = None, True
        for day, (names, http, yahoo) in enumerate((first, second), 9):
            instant = dt.datetime(2026, 11, day, 6, 0, tzinfo=cal.dp.RIYADH)
            if day == 10 and change_prior:
                assert len(grid) == 2 and not grid[1][1]
                grid[1][1] = NEAR
            cal.provider(monkeypatch, http, yahoo, instant.date())
            wb = cal.CalBook(main=names, held_=(), calendar=grid, run_of=proof)
            monkeypatch.setattr(cal.sync, "_open_book", lambda current=wb: current)
            monkeypatch.setattr(cal.sync, "_today_riyadh", lambda t=instant: t.date())
            monkeypatch.setattr(cal.sync, "_dt", clock(instant))
            path = str(tmp_path / f"run_{day}.json")
            monkeypatch.setenv(cal.pp.PROOF, path)
            assert cal.sync.main(["--write"]) == 0
            grid = [list(r) for r in wb.tabs["Calendar_Events"].values if any(r)]
            book = cal.book(Calendar_Events=cal.Sheet(grid))
            cal.pp.main(
                ["--producer", "calendar_sync"],
                book=book,
                now=instant.astimezone(dt.timezone.utc) + dt.timedelta(minutes=1),
                env={"TFB_PLAN_PUBLICATION": "on", "TFB_CALENDAR_ENABLED": "1",
                     "GITHUB_RUN_ID": str(day), cal.pp.PROOF: path},
            )
            proof = book.tabs[cal.RUN_TAB].values

        qualified = [[symbol if c == A else c for c in TWO[0]]]
        book = cal.tabs(forecast=False, cal=grid, run_of=proof, qual=qualified)
        for row in book.tabs["Global_Markets"].values:
            if row[0] == A:
                row[0] = symbol
        assert cal.run(book, monkeypatch=monkeypatch) == 0
        pick = cal.record(book)["cut"]["considered"]["primary"][symbol]
        look = cal.NOW + dt.timedelta(hours=4)
        assert cal.run(book, now=look, monkeypatch=monkeypatch) == 0
        action = {"at": look.isoformat(), "ledger_grid": book.tabs["_Daily_Plan"].values,
                  "publication": book.tabs[cal.pp.TAB].values, "d": {"paper": True}}
        receipt = R.build(action, look.date(), look, {"GITHUB_SHA": "c0ffee"})
        return pick["earn"], cal.kinds(book).get(symbol), receipt["sources"]["primary"]["day"]

    return replay


@pytest.mark.parametrize("ticker", ["NA", "NAN", "N-A", "N-B", "QQX"])
def test_exact_requested_ticker_conflicts_before_placeholder(assess, ticker):
    sym = ticker + ".US"
    names = (A, sym)
    entry = {"code": A, "ticker": ticker, "report_date": NEAR}
    result = assess(sym, (names, cal.each({sym: FAR}), None),
                    (names, cal.earnings({"earnings": [entry]}), None))
    assert result[2] == "technical" and result[1] != "PICK", result


@pytest.mark.parametrize("placeholder", ["#N/A", "-", None])
def test_explicit_missing_value_does_not_implicate_na(assess, placeholder):
    names = (A, "NA.US")
    entry = dict(REPORT, ticker=placeholder)
    result = assess("NA.US", (names, cal.each({"NA.US": FAR}), None),
                    (names, cal.earnings({"earnings": [entry]}), None))
    assert result == CLEARED


@pytest.mark.parametrize("suffix", ["IS", "LS", "TO", "L", "C"])
def test_explicit_us_venue_survives_two_outages(assess, suffix):
    dash = f"QQA-{suffix}"
    dotted = f"QQA.{suffix}"
    first = ((dash + ".US",), cal.earnings({}, status=503),
             cal.YahooEach({dash: {"Earnings Date": [NEAR]}}))
    second = ((dotted + ".US",), cal.earnings({}, status=503),
              cal.YahooEach({dotted: {"Earnings Date": [YAHOO]}}))
    result = assess(dotted + ".US", first, second)
    # Preserve an explicit venue. If it cannot be resolved, stop clearance.
    assert result == BLOCKED or (result[1] != "PICK" and result[2] == "technical"), result


@pytest.mark.parametrize("answer", [
    {"data": [REPORT]},
    {"earnings": [], "data": [REPORT]},
    {"earnings": [DISTANT], "data": [REPORT]},
    {"earnings": [dict(DISTANT, data=REPORT)]},
    {"earnings": [], A: {"report_date": NEAR}},
    {"earnings": [REPORT]},
], ids=["data-only", "empty-sibling", "distant-sibling", "nested", "keyed-sibling", "ordinary"])
def test_known_near_report_is_independent_of_other_fields(assess, answer):
    first = ((A,), cal.each({A: FAR}), None)
    second = ((A,), cal.raw(json.dumps(answer)), None)
    assert assess(A, first, second) == BLOCKED


@pytest.mark.parametrize("extra", [{}, {"ticker": None}, {"ticker": "-"}, {"ticker": "#N/A"},
                                   {"ticker": "QQA"}, {"code": None}, {"ticker": A}])
def test_keyed_identity_survives_an_empty_answer(assess, extra):
    body = {"earnings": {A: {"report_date": NEAR, **extra}}}
    first = ((A,), cal.raw(json.dumps(body)), None)
    second = ((A,), cal.each({}), None)
    assert assess(A, first, second) == BLOCKED


@pytest.mark.parametrize("old,current", [("QQA", (A,)), (A, (A,)), ("QQA", ("QQA", A)),
                                         ("QQA-B", ("QQA-B.US",))])
def test_changed_prior_tab_keeps_a_near_date_by_security(assess, old, current):
    first = ((old,), cal.each({}), None)
    second = (current, cal.earnings({}, status=503), cal.Yahoo({"Earnings Date": [YAHOO]}))
    assert assess(current[-1], first, second, change_prior=True) == BLOCKED


@pytest.mark.parametrize("shape", ["deep", "wide"])
def test_incomplete_scan_cannot_authorize_a_distant_date(assess, shape):
    """A finite scan may refuse an answer at its limit. Silence cannot clear."""
    data = [[[[[[REPORT]]]]]] if shape == "deep" else [None] * 5000 + [REPORT]
    result = assess(A, ((A,), cal.each({A: FAR}), None),
                    ((A,), cal.earnings({"data": data}), None))
    assert result == BLOCKED or (result[1] != "PICK" and result[2] == "technical"), result
