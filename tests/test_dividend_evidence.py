"""daily_plan 1.40.0 [DIVIDEND-EVIDENCE], run_calendar_sync 1.3.6, calendar_provider 1.6.0, plan_publication 1.1.1, decision_receipt 1.0.4: a
dividend request that failed is not "no dividend". Invented symbols and prices.

The follow-up that ChatGPT's reviews of #1359 kept apart ("The agreed ex-dividend and O1 follow-ups remain separate"; "I reproduced an
order-dependent earnings result with QQA.NS and QQA.NSE when the real dividend reader was enabled. Include it in the already agreed
ex-dividend change before the freeze"): the request's outcome from the provider's real code through the calendar's run, its record, the
plan's cut and the receipt's rule.
"""
import copy
import datetime as dt
import json
import random
import re
import subprocess
import sys
from pathlib import Path

import pytest

httpx = pytest.importorskip("httpx")

from core.providers import calendar_provider as cp  # noqa: E402
from core.symbols import normalize as N  # noqa: E402
from core.symbols import security  # noqa: E402
from scripts import daily_plan as dp  # noqa: E402
from scripts import decision_receipt as R  # noqa: E402
from scripts import plan_publication as pp  # noqa: E402
from scripts import run_calendar_sync as sync  # noqa: E402
from tests import test_calendar_request_outcomes as C  # noqa: E402
from tests import test_selection_evidence as S  # noqa: E402
from tests.test_calendar_request_outcomes import _calendar_day, _env  # noqa: E402,F401 - the environment and the clock of those tests
from tests.test_daily_plan import Sheet  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
REAL = cp.fetch_next_exdiv_report
READERS = (cp.fetch_next_exdiv_map, cp.fetch_next_exdiv_detail)
DAY = dt.date(2026, 11, 10)
DIV = list(pp.TABLES["Dividend_Events"])
NONE = {"answered": ["QQA.US", "QQB.US"], "known": {}, "unread": {}, "never": {}, "tab": True}


def recorded(known=None, unread=None, never=None, tab=True):
    """The dividend part of a calendar run's record: QQA and QQB were asked about; those that `unread` or `never` name were not answered."""
    lost = {**(unread or {}), **(never or {})}
    return {"answered": [s for s in NONE["answered"] if s not in lost], "unread": dict(unread or {}), "never": dict(never or {}), "tab": tab,
            "known": {s: [list(d) for d in (x if x and isinstance(x[0], (list, tuple)) else [x])] for s, x in (known or {}).items()}}


def paying(day, value=0.5, currency="USD", **kw):
    return dict({"date": day, "value": value, "currency": currency, "paymentDate": "2026-12-01"}, **kw)


def answers(by, asked=None):
    """The provider: by[code] is what /div/<code> gives - a list, a status, an exception, or several of them one after the other. The earnings
    request answers with no report for anybody."""
    turns = {c: iter(v) if isinstance(v, tuple) else None for c, v in by.items()}

    def respond(request):
        path = request.url.path
        if "/div/" not in path:
            return C.earnings({"type": "Earnings", "symbols": request.url.params.get("symbols", ""), "earnings": []})(request)
        code = path.rsplit("/", 1)[1]
        if asked is not None:
            asked.append((code, request.url.params.get("from")))
        got = by.get(code, [])
        got = next(turns[code]) if turns.get(code) is not None else got
        if isinstance(got, Exception):
            raise got
        return httpx.Response(got, text="x", request=request) if isinstance(got, int) else httpx.Response(200, json=got, request=request)
    return respond


def real(monkeypatch, by, asked=None):
    C.provider(monkeypatch, answers(by, asked), today=DAY)
    monkeypatch.setattr(cp, "fetch_next_exdiv_report", REAL)
    monkeypatch.setattr(cp, "_DIV_WAIT_S", 0.0)


# ----------------------------------------------------------------------------- D1: the provider
LOST = httpx.ReadTimeout("x")


@pytest.mark.parametrize("name,got,want,day,tries", [
    ("none is declared", [], ("answered", ""), None, 1),
    ("one is", [paying("2026-11-12")], ("answered", ""), "2026-11-12", 1),
    ("the next of two", [paying("2026-12-12"), paying("2026-11-12")], ("answered", ""), "2026-11-12", 1),
    ("only one that has passed", [paying("2026-11-09")], ("answered", ""), None, 1),
    ("today's", [paying("2026-11-10")], ("answered", ""), "2026-11-10", 1),
    ("an outage", (503, 503, 503), ("failed", "HTTP 503"), None, 3),
    ("an outage that passes", (503, 429, [paying("2026-11-12")]), ("answered", ""), "2026-11-12", 3),
    ("a timeout", (LOST, LOST, LOST), ("failed", "timeout"), None, 3),
    ("a timeout that passes", (LOST, []), ("answered", ""), None, 2),
    ("a limit that stays", (429, 429, 429), ("failed", "HTTP 429"), None, 3),
    ("a key that is refused is not asked again", 403, ("failed", "HTTP 403"), None, 1),
    ("a code that is not known", 404, ("rejected", "the provider does not know its code"), None, 1),
    ("an error object", {"error": "limit"}, ("malformed", "not a list of dividends"), None, 1),
    ("an entry without a day", [paying("")], ("malformed", "1 of 1 entries hold no whole ex-date"), None, 1),
    ("half a day beside a whole one", [paying("2026-11-12x"), paying("2026-12-12")], ("malformed", "1 of 2 entries hold no whole ex-date"), "2026-12-12", 1),
    ("an entry that is no object", ["2026-11-12"], ("malformed", "1 of 1 entries hold no whole ex-date"), None, 1)])
def test_d1_how_a_request_went(monkeypatch, name, got, want, day, tries):
    asked = []
    real(monkeypatch, {"QQA.US": got}, asked)
    paid, said = cp._run_sync(cp.fetch_next_exdiv_report(["QQA.US"], today=DAY))
    assert (said["QQA.US"]["outcome"], said["QQA.US"]["why"]) == want and (paid.get("QQA.US") or {}).get("ex_date") == day and len(asked) == tries, name
    assert {d for _c, d in asked} == {"2026-11-10"}


def test_d1_every_symbol_has_a_word_and_a_request_is_made_once(monkeypatch):
    asked = []
    real(monkeypatch, {"QQA.US": [paying("2026-11-12")], "QQB.US": 503, "QQC-B.US": [paying("2026-11-20", 0.2)], "QQD.NSE": []}, asked)
    names = ["QQA.US", "qqa", "QQB.US", "QQC.B.US", "QQC-B.US", "QQD.NS", "QQD.NSE", "2222.SR", ""]
    paid, said = cp._run_sync(cp.fetch_next_exdiv_report(names, today=DAY))
    assert set(said) == {"QQA.US", "QQA", "QQB.US", "QQC.B.US", "QQC-B.US", "QQD.NS", "QQD.NSE", "2222.SR"}
    assert sorted({c for c, _d in asked}) == ["QQA.US", "QQB.US", "QQC-B.US", "QQD.NSE"] and sum(c != "QQB.US" for c, _d in asked) == 3      # one request a security, by the provider's own sign of a class
    assert paid["QQA"] == paid["QQA.US"] and paid["QQC.B.US"]["amount"] == paid["QQC-B.US"]["amount"] == 0.2 and set(paid) == {"QQA", "QQA.US", "QQC.B.US", "QQC-B.US"}
    assert said["QQB.US"]["outcome"] == "failed" and said["2222.SR"]["outcome"] == "not covered" and said["QQD.NS"] == said["QQD.NSE"] == {"outcome": "answered", "why": ""}
    monkeypatch.setattr(cp, "is_enabled", lambda: False)
    assert cp._run_sync(cp.fetch_next_exdiv_report(["QQA.US"])) == ({}, {"QQA.US": {"outcome": "not asked", "why": "the provider is switched off or has no key"}})


@pytest.mark.parametrize("text,outcome,day,amount", [
    ('[{"date":"2026-11-12","date":"2026-12-24","value":0.5,"currency":"USD"}]', "malformed", None, None),
    ('[{"date":"2026-12-24","date":"2026-11-12","value":0.5,"currency":"USD"}]', "malformed", None, None),
    ('[{"Date":"2026-11-12","date":"2026-12-24","value":0.5,"currency":"USD"}]', "malformed", None, None),
    ('[{"date":"2026-11-12","value":0.5,"value":8.0,"currency":"USD"}]', "answered", "2026-11-12", None),
    ('[{"date":"2026-11-12","value":0.5,"unadjustedValue":0.5,"currency":"USD","currency":"USD"}]', "answered", "2026-11-12", 0.5)])
def test_d1_a_field_given_twice_says_nothing(monkeypatch, text, outcome, day, amount):
    real(monkeypatch, {})
    monkeypatch.setattr(cp, "_client", lambda: httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200, text=text, request=r))))
    paid, said = cp._run_sync(cp.fetch_next_exdiv_report(["QQA.US"], today=DAY))
    assert said["QQA.US"]["outcome"] == outcome and (paid.get("QQA.US") or {}).get("ex_date") == day and (paid.get("QQA.US") or {}).get("amount") == amount


def test_d1_the_order_of_two_spellings_decides_nothing(monkeypatch):
    """The follow-up's own case: QQA.NS and QQA.NSE are one request. The second had no dividend, the fallback was asked about it alone, and its
    earlier report landed on the one that stood second on the page."""
    seen = []
    for order in (["QQA.NS", "QQA.NSE"], ["QQA.NSE", "QQA.NS"]):
        for reader in READERS:
            real(monkeypatch, {"QQA.NSE": [paying("2026-11-12")]})
            assert set(cp._run_sync(reader(order))) == set(order)
        real(monkeypatch, {"QQA.NSE": [paying("2026-11-12")]})
        fallback = C.Yahoo({"Earnings Date": [dt.date(2026, 11, 13)]})
        monkeypatch.setattr(cp, "_yahoo_fallback_enabled", lambda: True)
        monkeypatch.setattr(cp, "_yf", fallback)
        ctx, said = cp.fetch_event_context_report_sync(order, today=DAY)
        seen.append(({s: ctx[s] for s in sorted(ctx)}, said["dividends"]["QQA.NS"], said["dividends"]["QQA.NSE"]))
    assert seen[0] == seen[1] and seen[0][0]["QQA.NS"] == seen[0][0]["QQA.NSE"] and seen[0][0]["QQA.NS"]["next_ex_div_date"] == "2026-11-12"


# ----------------------------------------------------------------------------- D2: the calendar's run and its record
def ran(monkeypatch, tmp_path, by, prior=(), lane="on", main=("QQA.US", "QQB.US"), kept=None, tab_fault=None, calendar=None, whole=None):
    """One run of the sync on the provider's real code: (exit code, the calendar's page, the dividend tab, the proof's dividends, the book). whole: the
    dividend tab with its header, where that is not the one of the run."""
    monkeypatch.setenv(pp.PROOF, str(tmp_path / "proof.json"))
    (tmp_path / "proof.json").unlink(missing_ok=True)
    monkeypatch.setenv("TFB_CAL_DIVIDENDS", lane)
    asked, books = [], []
    init = C.CalBook.__init__

    def made(self, *a, **kw):
        init(self, *a, **kw)
        self.tabs["Dividend_Events"] = self.Tab([list(r) for r in whole] if whole is not None else [list(sync.DIV_HEADERS), *[list(r) for r in prior]], tab_fault)
        self.tabs["Dividend_Events"].col_count = 10
        books.append(self)
    with monkeypatch.context() as m:
        m.setattr(C.CalBook, "__init__", made)
        provided = C.provider

        def provider(patch, respond, yf=None, today=None):
            provided(patch, respond, yf, today)
            patch.setattr(cp, "fetch_next_exdiv_report", REAL)
            patch.setattr(cp, "_DIV_WAIT_S", 0.0)
        m.setattr(C, "provider", provider)
        code, grid, writes = C.synced(m, answers(by, asked), main=main, held_=(), calendar=calendar)
    left = pp.proof_extra(str(tmp_path / "proof.json"))
    return code, grid, [r for r in books[-1].tabs["Dividend_Events"].values if any(r)], (left.get("harvest") or {}).get("dividends"), books[-1], asked, writes


def test_d2_the_run_asks_once_and_records_what_it_knows(monkeypatch, tmp_path):
    code, grid, tab, said, _b, asked, _w = ran(monkeypatch, tmp_path, {"QQA.US": [paying("2026-11-12", 0.8)], "QQB.US": 503, "QQC.US": 404}, main=("QQA.US", "QQB.US", "QQC.US", "QQD.US"))
    assert code == 0 and sorted(asked) == sorted([("QQA.US", "2026-11-09"), ("QQC.US", "2026-11-09"), ("QQD.US", "2026-11-09")] + [("QQB.US", "2026-11-09")] * 3)      # one request a name - the lane asks for none of its own
    assert said == {"answered": ["QQA.US", "QQD.US"], "known": {"QQA.US": [["2026-11-12", 0.8, "USD"]]}, "unread": {"QQB.US": "failed: HTTP 503"}, "never": {"QQC.US": "rejected: the provider does not know its code"}, "tab": True}
    assert [r[:5] for r in tab[1:]] == [["QQA.US", "2026-11-12", 3, 0.8, "USD"]] and {r[0]: r[3] for r in grid[1:]} == {"QQA.US": "2026-11-12", "QQB.US": "", "QQC.US": "", "QQD.US": ""}


def test_d2_a_dividend_that_only_the_prior_tab_holds_is_on_the_record(monkeypatch, tmp_path):
    prior = [["QQB.US", "2026-11-13", 4, 8.13, "USD", "", "", "", "2026-11-08 15:16", "eodhd /div via calendar_provider v1.6.0"]]
    _c, _g, tab, said, *_rest = ran(monkeypatch, tmp_path, {"QQB.US": 503}, prior)
    assert said["known"] == {"QQB.US": [["2026-11-13", None, ""]]} and said["least"] == {"QQB.US": [["2026-11-13", 8.13, "USD"]]} and said["unread"] == {"QQB.US": "failed: HTTP 503"}      # a cell is no answer: the day is known, and what is paid at least (P1-1 of d5b16476)
    assert tab[1][3:5] == ["", ""] and tab[1][9].endswith("+carried | also said: 2026-11-13 8.130000 USD")


def test_d2_without_the_dividend_tab_the_amount_is_the_runs_own(monkeypatch, tmp_path):
    code, _g, tab, said, *_rest = ran(monkeypatch, tmp_path, {"QQA.US": [paying("2026-11-12", 0.8)]}, lane="off")
    assert code == 0 and len(tab) == 1 and said["known"] == {"QQA.US": [["2026-11-12", 0.8, "USD"]]} and said["tab"] is False


def test_d2_a_prior_tab_that_cannot_be_read_stops_the_run_before_it_writes(monkeypatch, tmp_path, capsys):
    code, _g, _t, said, book, _a, writes = ran(monkeypatch, tmp_path, {}, tab_fault=RuntimeError("429"))
    assert code == 2 and writes == 0 and said is None and book.tabs["Dividend_Events"].writes == 0 and "nothing is published and both tabs are preserved" in capsys.readouterr().err


def test_d2_what_is_too_long_for_the_record_is_not_cut_short():
    names = ["QQ%04d.US" % n for n in range(900)]
    said = {s: {"outcome": "failed", "why": "timeout"} for s in names}
    known = {"QQA.US": [{"ex_date": "2026-11-12", "amount": 8.13, "currency": "USD"}]}
    alone = {"answered": None, "unread": None, "never": None, "known": {"QQA.US": [["2026-11-12", 8.13, "USD"]]}, "tab": True}      # what is known stays, how today's requests went is not said
    assert sync.dividend_record(names, known, said, True) == {"dividends": alone} and set(sync.dividend_record(names[:3], {}, said, True)["dividends"]["unread"]) == set(names[:3])
    assert sync.dividend_record(["QQA.US"], known, None, True) == {"dividends": alone} and pp.dividend_answer({"harvest": {"dividends": alone}}, "QQA.US")[0].startswith("not said")
    assert sync.dividend_record(["QQA.US"], {s: known["QQA.US"] for s in names}, None, True) == {"dividends": None}
    assert sync.dividend_record(["QQA.US"], {}, {}, True)["dividends"]["unread"] == {"QQA.US": "not said"}      # a name without a word has no answer


# ----------------------------------------------------------------------------- D3: the rule
def cal(known=None, unread=None, never=None, tab=True):
    return {"complete": True, "complete_why": "", "producer": {"at": "2026-11-09T12:17:00Z", "harvest": {"dividends": recorded(known, unread, never, tab)}}}


def judged(rows=(), calendar=None, ccy="USD", price=50.0, days=10, offset=0):
    """QQA as the plan judges it: rows - what the dividend tab shows of it, each (ex-date, amount, currency)."""
    return dp.dividend_evidence("QQA.US", ccy, price, [(dp.parse_date(d), a, m) for d, a, m in rows], DAY, days, offset, calendar if calendar is not None else cal())


def one(*paid, **kw):
    """(what the tab shows, the calendar): the tab has the first of the known dividends that has an amount, as the run writes it."""
    return [x for x in paid if x[1] is not None][:1], cal(known={"QQA.US": [list(x) for x in paid]}, **kw)


OLD = {"complete": True, "producer": {"at": "2026-11-09T12:17:00Z", "harvest": {}}}


@pytest.mark.parametrize("name,rows,calendar,want", [
    ("asked, and none is declared", [], cal(), ("CLEAR", True, False, True)),
    ("one is declared beyond the days", *one(("2026-11-21", 0.5, "USD")), ("CLEAR", True, False, True)),
    ("the last of the days", *one(("2026-11-20", 0.5, "USD")), ("DUE", True, False, True)),
    ("on the session", *one(("2026-11-10", 0.5, "USD")), ("DUE", True, False, True)),
    ("one that has passed since", *one(("2026-11-09", 0.5, "USD")), ("CLEAR", True, False, True)),
    ("near, without an amount", *one(("2026-11-12", None, "")), ("DUE", False, False, True)),
    ("on the session, without an amount", *one(("2026-11-10", None, "")), ("DUE", False, False, False)),
    ("near, in other money", *one(("2026-11-12", 3.5, "TWD")), ("DUE", False, False, True)),
    ("far, in other money", *one(("2026-12-20", 3.5, "TWD")), ("CLEAR", True, False, True)),
    ("near, more than the price", *one(("2026-11-12", 60.0, "USD")), ("DUE", False, False, True)),
    ("two, and the second has no amount", *one(("2026-11-11", 0.05, "USD"), ("2026-11-12", None, "")), ("DUE", False, False, True)),
    ("two that take more than the price together", *one(("2026-11-10", 30.0, "USD"), ("2026-11-12", 30.0, "USD")), ("DUE", False, False, True)),
    ("two on the session's side, one of other money", *one(("2026-11-10", 0.5, "TWD"), ("2026-11-20", 0.5, "USD")), ("DUE", False, False, False)),
    ("the second is far and has no amount", *one(("2026-11-11", 0.05, "USD"), ("2026-12-12", None, "")), ("DUE", True, False, True)),
    ("the request failed", [], cal(unread={"QQA.US": "failed: HTTP 503"}), ("UNKNOWN", False, True, False)),
    ("it failed, and a kept date is near", *one(("2026-11-12", 0.5, "USD"), unread={"QQA.US": "failed: timeout"}), ("UNKNOWN", False, True, False)),
    ("the provider cannot answer", [], cal(never={"QQA.US": "rejected"}), ("UNKNOWN", False, False, False)),
    ("another name's failure", [], cal(unread={"QQB.US": "failed: HTTP 503"}), ("CLEAR", True, False, True)),
    ("the page is nobody's", [], dict(cal(), complete=False, complete_why="its run left no record"), ("UNKNOWN", False, True, False)),
    ("a record of before 1.3.6", [], OLD, ("UNKNOWN", False, True, False)),
    ("a record that could not hold it", [], {"complete": True, "producer": {"harvest": {"dividends": None}}}, ("UNKNOWN", False, True, False)),
    ("a date on the tab that the record has not", [("2026-11-12", 0.5, "USD")], cal(), ("UNKNOWN", False, True, False)),
    ("a date on the record that the tab has not", [], one(("2026-11-12", 0.5, "USD"))[1], ("UNKNOWN", False, True, False)),
    ("another date", [("2026-11-13", 0.5, "USD")], one(("2026-11-12", 0.5, "USD"))[1], ("UNKNOWN", False, True, False)),
    ("another amount", [("2026-11-12", 0.05, "USD")], one(("2026-11-12", 0.5, "USD"))[1], ("UNKNOWN", False, True, False)),
    ("another currency", [("2026-11-12", 0.5, "TWD")], one(("2026-11-12", 0.5, "USD"))[1], ("UNKNOWN", False, True, False)),
    ("the tab without the amount", [("2026-11-12", None, "USD")], one(("2026-11-12", 0.5, "USD"))[1], ("UNKNOWN", False, True, False)),
    ("a row whose day is no day", [("soon", 0.5, "USD")], one(("2026-11-12", 0.5, "USD"))[1], ("UNKNOWN", False, True, False)),
    ("a second row that the run did not write", [("2026-11-12", 0.5, "USD"), ("2026-11-13", 0.5, "USD")], one(("2026-11-12", 0.5, "USD"))[1], ("UNKNOWN", False, True, False)),
    ("a run that does not write the tab", [], one(("2026-11-12", 0.5, "USD"), tab=False)[1], ("DUE", True, False, True)),
    ("... beside an earlier run's row that has passed", [("2026-11-03", 0.5, "USD")], one(("2026-11-12", 0.5, "USD"), tab=False)[1], ("DUE", True, False, True)),
    ("... beside one that is ahead and that it does not know", [("2026-11-13", 9.0, "USD")], one(("2026-11-12", 0.5, "USD"), tab=False)[1], ("UNKNOWN", False, True, False))])
def test_d3_one_name(name, rows, calendar, want):
    got = judged(rows, calendar)
    assert (got["state"], got["eligible"], got["failed"], got["entry"]) == want and got["why"] and got["state"] in dp.DIV_STATES, (name, got)


def test_d3_a_name_on_none_of_the_records_lists_was_not_asked_about():
    """P1-1 of 10c21c5a: that the failures do not name it proves nothing. A record that says two things says nothing."""
    calendar = cal()
    calendar["producer"]["harvest"]["dividends"]["answered"].remove("QQA.US")
    got = judged((), calendar)
    assert (got["state"], got["answer"], got["failed"], got["eligible"]) == ("UNKNOWN", "not asked", True, False)
    for name, change in (("both", {"answered": ["QQA.US"], "unread": {"QQA.US": "failed: timeout"}}), ("no list", {"answered": None}), ("no word of the tab", {"tab": None}), ("half a day", {"known": {"QQA.US": [["2026-11", 0.5, "USD"]]}}),
                         ("no amount", {"known": {"QQA.US": [["2026-11-12", -1, "USD"]]}}), ("out of order", {"known": {"QQA.US": [["2026-11-13", 1, "USD"], ["2026-11-12", 1, "USD"]]}}), ("a day twice", {"known": {"QQA.US": [["2026-11-12", 1, "USD"], ["2026-11-12", 2, "USD"]]}}),
                         ("a bare day", {"known": {"QQA.US": ["2026-11-12", 0.5, "USD"]}})):
        odd = cal()
        odd["producer"]["harvest"]["dividends"].update(change)
        got = judged((), odd)
        assert (got["answer"], got["failed"], got["eligible"], got["state"]) == ("not said", True, False, "UNKNOWN"), name


def test_d3_a_share_priced_at_nothing_or_in_other_money():
    rows, known = one(("2026-11-12", 0.5, "USD"))
    assert not judged(rows, known, price=None)["eligible"] and not judged(rows, known, ccy="SAR")["eligible"]
    assert judged(rows, known, ccy="usd")["amount"] == 0.5


# ----------------------------------------------------------------------------- D4: the plan and the receipt
def cut(monkeypatch, ev=None, paid=None, change=None, picks="2"):
    """The plan's cut of 10 Nov with the calendar's record changed: (the ledger's kinds, its waits, the cut's record, the book)."""
    monkeypatch.setenv("TFB_PLAN_PICKS", picks)
    monkeypatch.setenv("GITHUB_SHA", "c0ffee")
    row = lambda s, x: [{"Symbol": s, "Ex-Div Date": x[0], "Days To ExDiv": 0, "Amount": x[1], "Currency": x[2]}.get(c, "") for c in DIV]  # noqa: E731
    over = {"Dividend_Events": Sheet([DIV, *[row(s, x) for s, x in (ev or {}).items()]])}
    said = recorded(paid if paid is not None else ev, **(change or {}))
    run_of = S.made(S.CAL_TWO, harvest={"at": "2026-11-09 15:16", "pages": {"Top_10_Investments": 2}, "symbols": 2, "keys": "ab" * 32, "reports": True, "dividends": said})
    b = S.tabs(forecast=False, run_of=run_of, **over)
    assert S.run(b, monkeypatch=monkeypatch) == 0
    rows = {r["Symbol"]: r for r in S.ledger(b)}
    return {s: r["Kind"] for s, r in rows.items()}, {s: r["Waiting For"] for s, r in rows.items()}, S.record(b)["cut"], b


def test_d4_an_answer_that_names_none_changes_nothing(monkeypatch):
    kinds, _w, made, b = cut(monkeypatch)
    assert kinds == {"QQA.US": "PICK", "QQB.US": "PICK"} and S.held(b) == {"primary": []} and pp.technical(made) == {"primary": ""}
    assert {s: x["dividend"]["state"] for s, x in made["considered"]["primary"].items()} == {"QQA.US": "CLEAR", "QQB.US": "CLEAR"}


@pytest.mark.parametrize("why", ["failed: HTTP 503", "failed: timeout", "malformed: not a list of dividends", "not asked: the provider is switched off or has no key", "not said"])
def test_d4_a_request_without_an_answer_buys_nothing_and_decides_no_day(monkeypatch, why):
    kinds, waits, made, b = cut(monkeypatch, change={"unread": {"QQA.US": why}})
    assert kinds == {"QQA.US": "PIPELINE", "QQB.US": "DIAGNOSTIC"} and "a dividend request that gave no answer" in pp.technical(made)["primary"] and S.held(b)["primary"]      # QQB's place is a diagnosis: the list had to judge QQA
    x = made["considered"]["primary"]["QQA.US"]["dividend"]
    assert x["failed"] and x["needed"] and x["answer"] == why.split(":")[0] and "its next dividend is not known" in waits["QQA.US"]
    assert made["sizing"]["names"]["QQA.US"]["planned"] is None and made["sizing"]["names"]["QQB.US"]["planned"]["entry"] == 50.0


def test_d4_a_failure_that_changed_nothing_spoils_no_day(monkeypatch):
    """The name was held back by another rule: whether its dividend was read is no matter of the day's."""
    monkeypatch.setenv("TFB_PLAN_FUNDABLE_CCY", "SAR")
    _k, _w, made, _b = cut(monkeypatch, change={"unread": {"QQA.US": "failed: timeout"}})
    assert made["considered"]["primary"]["QQA.US"]["dividend"]["needed"] is False and "dividend" not in pp.names_fault(made, "primary")


def test_d4_a_near_dividend_is_judged_by_the_plans_own_rules(monkeypatch):
    """What is known and adverse stands, also where the request of the day failed: 3 % in two days waits by the plan's rule, and the day decides."""
    for change in (None, {"unread": {"QQA.US": "failed: timeout"}}):
        kinds, waits, made, b = cut(monkeypatch, ev={"QQA.US": ["2026-11-12", 1.5, "USD"]}, change=change)
        assert kinds == {"QQA.US": "PIPELINE", "QQB.US": "PICK"} and waits["QQA.US"].startswith("ex-dividend 3.0% in 2 day(s)") and S.held(b) == {"primary": []}, change
        assert made["considered"]["primary"]["QQA.US"]["dividend"]["needed"] is False


@pytest.mark.parametrize("paid,kind,word", [
    (["2026-11-12", None, ""], "PIPELINE", "its amount is not known in USD"), (["2026-11-12", 40.0, "TWD"], "PIPELINE", "its amount is not known in USD"),
    (["2026-11-10", None, "MIXED"], "PIPELINE", "its amount is not known in USD"), (["2026-11-20", None, ""], "PIPELINE", "its amount is not known in USD"),
    (["2026-11-21", None, ""], "PICK", ""), (["2026-11-30", None, ""], "PICK", ""), (["2026-11-30", 40.0, "TWD"], "PICK", "")])
def test_d4_a_dividend_of_unknown_size_waits_by_rule_and_the_day_decides(monkeypatch, paid, kind, word):
    kinds, waits, made, b = cut(monkeypatch, ev={"QQA.US": [paid[0], "" if paid[1] is None else paid[1], paid[2]]}, paid={"QQA.US": paid})
    assert kinds == {"QQA.US": kind, "QQB.US": "PICK"} and word in waits["QQA.US"] and S.held(b) == {"primary": []}
    planned = made["sizing"]["names"]["QQA.US"]["planned"]
    assert (planned is None) is (paid[0] == "2026-11-10") and (planned is None or (planned["entry"], planned["amount"]) == (50.0, None))


def test_d4_the_amount_of_the_record_moves_the_entry(monkeypatch):
    kinds, _w, made, _b = cut(monkeypatch, ev={"QQA.US": ["2026-11-10", 0.8, "USD"]})
    assert kinds["QQA.US"] == "PICK" and made["sizing"]["names"]["QQA.US"]["planned"]["entry"] == 49.2


@pytest.mark.parametrize("tab", [{}, {"QQA.US": ["2026-11-12", 0.05, "USD"]}, {"QQA.US": ["2026-11-30", 0.5, "USD"]}])
def test_d4_a_tab_changed_after_the_run_is_the_word_of_nobody(monkeypatch, tab):
    kinds, _w, made, _b = cut(monkeypatch, ev=tab, paid={"QQA.US": ["2026-11-12", 0.5, "USD"]})
    assert kinds == {"QQA.US": "PIPELINE", "QQB.US": "DIAGNOSTIC"} and "do not agree" in made["considered"]["primary"]["QQA.US"]["dividend"]["why"]


@pytest.mark.parametrize("tab,paid", [(["2026-11-12", 5.0, "USD"], ["2026-11-12", 0.5, "USD"]), (["2026-11-12", 1.5, "USD"], None), (["2026-11-11", 1.5, "USD"], ["2026-11-12", 1.5, "USD"]),
                                      (["2026-11-20", 5.0, "USD"], None)])
def test_d4_a_dividend_that_only_the_tab_shows_turns_away_and_decides_no_day(monkeypatch, tab, paid):
    """The automatic review of 28ebb2a5: with a price of 50 a recorded dividend of 0.50 in two days, and 5 on the tab. The plan's rule turned QQA away
    on the tab's figure, the contradiction read as not needed, and QQB was a clean purchase in its place."""
    kinds, waits, made, b = cut(monkeypatch, ev={"QQA.US": tab}, paid={} if paid is None else {"QQA.US": paid})
    x = made["considered"]["primary"]["QQA.US"]["dividend"]
    assert kinds == {"QQA.US": "PIPELINE", "QQB.US": "DIAGNOSTIC"} and waits["QQA.US"].startswith("ex-dividend ") and x["failed"] and x["needed"] and x["ex_date"] is None
    assert "a dividend request that gave no answer" in pp.technical(made)["primary"] and S.held(b)["primary"]


def test_d4_the_receipt_measures_it_again(monkeypatch):
    _k, _w, made, b = cut(monkeypatch)
    for x in made["considered"]["primary"].values():
        x["earn"], x["earn_eligible"] = "BLOCK", False                        # what the earnings say apart
    assert pp.names_fault(made, "primary") == ""
    late = copy.deepcopy(made)
    late["evidence"]["calendar"]["producer"]["at"] = "2026-11-08T18:59:00Z"      # 36 hours and a minute before the cut
    assert "a dividend answer that does not stand at the cut's own time" in pp.names_fault(late, "primary")
    one, day = S.record(b), DAY
    for gone in ({}, {"state": "?"}, None):
        bare = copy.deepcopy(one)
        bare["cut"]["considered"]["primary"]["QQA.US"]["dividend"] = gone
        faults = R.record_faults(bare, b.tabs["_Daily_Plan"].values, day, S.NOW + dt.timedelta(minutes=1), {}, [], "rehearsal", None)["primary"]
        assert any("what the dividend evidence of a candidate was" in f for f in faults), gone


def test_d4_with_the_record_of_the_cut_off_nothing_is_judged(monkeypatch):
    monkeypatch.setenv("TFB_PLAN_PICKS", "2")
    b = S.tabs(forecast=False, run_of=False)
    monkeypatch.setenv("TFB_PLAN_PUBLICATION", "off")
    assert dp.run_once(False, book=b, now=S.NOW)[0] == 0 and S.kinds(b) == {"QQA.US": "PICK", "QQB.US": "PICK"}


# ----------------------------------------------------------------------------- D6: after ChatGPT's review of 10c21c5a
BY = "eodhd /div via calendar_provider v1.6.0"


def drow(symbol, day, amount=8.13, money="USD"):
    return [symbol, day, 4, amount, money, "", "", "", "2026-11-08 15:16", BY]


def twice(monkeypatch, tmp_path, first, then, change=lambda tab: None, names=("QQA.US", "QQB.US"), again=None, lane="on"):
    """Two runs, the second on the page, the tab and the record that the first left - with the tab changed in between: (exit code, the first
    run's part of the record, the second's, the dividend tab, the page)."""
    with monkeypatch.context() as m:
        code, grid, tab, said, *_r = ran(m, tmp_path, first, main=names, lane=lane)
    assert code == 0
    saved, before = C.ran(grid, main=names, dividends=copy.deepcopy(said)), copy.deepcopy(said)
    change(tab)
    real_run = C.synced
    with monkeypatch.context() as m:
        m.setattr(C, "synced", lambda *a, **kw: real_run(*a, run_of=saved, **kw))
        code, grid, tab, said, book_, _a, writes = ran(m, tmp_path, then, tab[1:], main=again or names, calendar=grid, lane=lane)
    return code, before, said, tab, grid


def test_d6_every_dividend_of_an_answer_is_kept(monkeypatch):
    real(monkeypatch, {"QQA.US": [paying("2026-12-12", 0.3), paying("2026-11-11", 0.05), paying("2026-11-12", 8.0), paying("2026-11-09", 1.0)]})
    paid, said = cp._run_sync(cp.fetch_next_exdiv_report(["QQA.US"], today=DAY))
    assert said["QQA.US"]["outcome"] == "answered" and (paid["QQA.US"]["ex_date"], paid["QQA.US"]["amount"]) == ("2026-11-11", 0.05)
    assert [(d["ex_date"], d["amount"]) for d in paid["QQA.US"]["every"]] == [("2026-11-11", 0.05), ("2026-11-12", 8.0), ("2026-12-12", 0.3)]


@pytest.mark.parametrize("extra,word", [
    ({"code": "QQB.US"}, "names another security"), ({"Symbol": "QQB"}, "names another security"), ({"ticker": "QQA.LSE"}, "names another security"),
    ({"error": "Rate limit exceeded"}, "carries an error of the provider"), ({"message": "unauthorized"}, "carries an error of the provider"),
    ({"code": "QQA.US"}, ""), ({"code": "qqa"}, ""), ({"code": ""}, ""), ({"error": None, "errors": []}, "")])
def test_d6_an_answer_is_the_asked_securitys_own(monkeypatch, extra, word):
    real(monkeypatch, {"QQA.US": [paying("2026-11-12", 0.5, **extra), paying("2026-12-12", 0.6)]})
    paid, said = cp._run_sync(cp.fetch_next_exdiv_report(["QQA.US"], today=DAY))
    assert said["QQA.US"] == ({"outcome": "malformed", "why": "1 of 2 entries " + word} if word else {"outcome": "answered", "why": ""})
    first = [] if "names" in word else [("2026-11-12", None if word else 0.5)]      # its own day beside an error is known, and no amount (P1-4 of 577ef970)
    assert [(d["ex_date"], d["amount"]) for d in paid["QQA.US"]["every"]] == first + [("2026-12-12", 0.6)]


@pytest.mark.parametrize("name,by,want", [
    ("the fallback alone", {}, [["2026-11-12", None, ""]]), ("beside a later one", {"QQB.US": [paying("2026-12-20", 0.8)]}, [["2026-11-12", None, ""], ["2026-12-20", 0.8, "USD"]]),
    ("beside an earlier one", {"QQB.US": [paying("2026-11-11", 0.8)]}, [["2026-11-11", 0.8, "USD"], ["2026-11-12", None, ""]]), ("the same day", {"QQB.US": [paying("2026-11-12", 0.8)]}, [["2026-11-12", 0.8, "USD"]])])
def test_d6_a_day_that_only_the_fallback_names_stands_beside_the_others(monkeypatch, tmp_path, name, by, want):
    real_run = C.synced
    monkeypatch.setattr(C, "synced", lambda *a, **kw: real_run(*a, yf=C.YahooEach({"QQB": {"Ex-Dividend Date": dt.date(2026, 11, 12)}}), **kw))
    code, grid, tab, said, *_r = ran(monkeypatch, tmp_path, by)
    assert code == 0 and said["known"] == {"QQB.US": want}, name
    assert {r[0]: r[3] for r in grid[1:]}["QQB.US"] == want[0][0] and [r[1:2] + r[3:5] for r in tab[1:]] == [x for x in want if x[1] is not None]      # the page shows the first day, the tab the first amount


def test_d6_the_fallbacks_day_is_the_securitys_whichever_spelling_it_was_asked_under(monkeypatch, tmp_path):
    real_run = C.synced
    monkeypatch.setattr(C, "synced", lambda *a, **kw: real_run(*a, yf=C.YahooEach({"QQB.A": {"Ex-Dividend Date": dt.date(2026, 11, 12)}}), **kw))
    code, _g, _t, said, *_r = ran(monkeypatch, tmp_path, {}, main=("QQA.US", "QQB-A.US", "QQB.A.US"))
    assert code == 0 and said["known"] == {"QQB-A.US": [["2026-11-12", None, ""]], "QQB.A.US": [["2026-11-12", None, ""]]}


def change_cell(col, to):
    def change(tab):
        tab[1][col] = to
    return change


@pytest.mark.parametrize("name,change", [
    ("as it was", lambda tab: None), ("another amount", change_cell(3, 0.05)), ("no amount", change_cell(3, "")), ("another currency", change_cell(4, "TWD")), ("the other spelling", change_cell(0, "QQB")),
    ("another day", change_cell(1, "2026-12-24")), ("a day that is no day", change_cell(1, "soon")), ("the row erased", lambda tab: tab.pop())])
@pytest.mark.parametrize("then", [[], 503])
def test_d6_what_the_last_run_knew_is_restored_whatever_became_of_the_tab(monkeypatch, tmp_path, name, change, then):
    """P1-3: the date, the amount and the currency are one fact of one security, and the run's record holds it."""
    code, before, said, tab, grid = twice(monkeypatch, tmp_path, {"QQB.US": [paying("2026-11-12", 8.13)]}, {"QQB.US": then}, change)
    kept = [["2026-11-12", 8.13, "USD"]] + ([["2026-12-24", None, ""]] if name == "another day" else [])
    assert code == 0 and before["known"] == {"QQB.US": kept[:1]} and said["known"] == {"QQB.US": kept} and [r[1:2] + r[3:5] for r in tab[1:]] == [kept[0]]
    assert ("QQB.US" in said["answered"]) is (then == []) and {r[0]: r[3] for r in grid[1:]}["QQB.US"] == "2026-11-12"


@pytest.mark.parametrize("lane", ["on", "off"])
def test_d6_a_name_that_left_the_pages_for_a_day_keeps_its_dividend(monkeypatch, tmp_path, lane):
    code, _b, said, _t, _g = twice(monkeypatch, tmp_path, {"QQB.US": [paying("2026-11-12", 8.13)]}, {}, again=("QQA.US",), lane=lane)
    assert code == 0 and said["answered"] == ["QQA.US"] and said["known"] == {"QQB.US": [["2026-11-12", 8.13, "USD"]]} and "QQB.US" not in said["unread"]


@pytest.mark.parametrize("before,after", [("QQB", "QQB.US"), ("QQB.US", "QQB"), ("QQB-A.US", "QQB.A.US")])
def test_d6_a_dividend_is_the_securitys_whichever_way_a_page_writes_the_name(monkeypatch, tmp_path, before, after):
    by = {"QQB.US": [paying("2026-11-12", 8.13)], "QQB-A.US": [paying("2026-11-12", 8.13)]}
    code, _b, said, tab, _g = twice(monkeypatch, tmp_path, by, {}, names=("QQA.US", before), again=("QQA.US", after))
    assert code == 0 and said["known"] == {after: [["2026-11-12", 8.13, "USD"]]} and [r[0] for r in tab[1:]] == [after]


@pytest.mark.parametrize("day,read", [("2026-11-13", True), ("11/13/2026", True), ("2026-11-13 00:00:00", True), ("13 November", False), ("", False)])
def test_d6_a_date_of_the_prior_tab_is_read_as_the_plan_reads_it_or_the_run_stops(monkeypatch, tmp_path, capsys, day, read):
    code, _g, tab, said, book_, _a, writes = ran(monkeypatch, tmp_path, {}, [drow("QQB.US", day)])
    if read:
        assert code == 0 and said["known"] == {"QQB.US": [["2026-11-13", None, ""]]} and said["least"] == {"QQB.US": [["2026-11-13", 8.13, "USD"]]} and tab[1][1] == "2026-11-13"
    else:
        assert code == 2 and writes == 0 and said is None and book_.tabs["Dividend_Events"].writes == 0 and "hold an ex-date that is no date (B2)" in capsys.readouterr().err


def test_d6_a_dividend_that_todays_answer_no_longer_names_stands_beside_its_own(monkeypatch, tmp_path):
    code, _b, said, tab, grid = twice(monkeypatch, tmp_path, {"QQB.US": [paying("2026-11-12", 8.13)]}, {"QQB.US": [paying("2026-12-20", 0.3)]})
    assert code == 0 and said["known"] == {"QQB.US": [["2026-11-12", 8.13, "USD"], ["2026-12-20", 0.3, "USD"]]} and "QQB.US" in said["answered"]
    assert {r[0]: r[3] for r in grid[1:]}["QQB.US"] == "2026-11-12" and [r[1:2] + r[3:5] for r in tab[1:]] == [["2026-11-12", 8.13, "USD"]]


def test_d6_a_row_that_the_record_does_not_know_has_no_amount(monkeypatch, tmp_path):
    """It is the word of nobody: it holds a purchase back when it is near, and says nothing of a size."""
    code, _b, said, _t, _g = twice(monkeypatch, tmp_path, {}, {}, lambda tab: tab.append(drow("QQB.US", "2026-11-12", 0.01)))
    assert code == 0 and said["known"] == {"QQB.US": [["2026-11-12", None, ""]]}


@pytest.mark.parametrize("name,paid,kind,word,entry", [
    ("a small one today and a large one in two days", [["2026-11-10", 0.05, "USD"], ["2026-11-12", 8.0, "USD"]], "PIPELINE", "ex-dividend 16.0% in 2 day(s)", 49.95),
    ("... whose amount nobody knows", [["2026-11-10", 0.05, "USD"], ["2026-11-12", None, ""]], "PIPELINE", "its amount is not known in USD", 49.95),
    ("... in other money", [["2026-11-10", 0.05, "USD"], ["2026-11-12", 8.0, "TWD"]], "PIPELINE", "its amount is not known in USD", 49.95),
    ("... that is far", [["2026-11-10", 0.05, "USD"], ["2026-12-12", 8.0, "USD"]], "PICK", "", 49.95),
    ("one that has passed and a large one", [["2026-11-09", 0.05, "USD"], ["2026-11-12", 8.0, "USD"]], "PIPELINE", "ex-dividend 16.0% in 2 day(s)", 50.0),
    ("two that are each below the limit and pass it together", [["2026-11-11", 0.6, "USD"], ["2026-11-13", 0.6, "USD"]], "PIPELINE", "ex-dividend 2.4% in 1 day(s) (2 dividends by day 3)", 50.0),
    ("two whose tax passes its limit together", [["2026-11-14", 0.25, "USD"], ["2026-11-19", 0.25, "USD"]], "PIPELINE", "bought before it, 30% is withheld = 0.30%", 50.0),
    ("two small ones", [["2026-11-14", 0.1, "USD"], ["2026-11-19", 0.1, "USD"]], "PICK", "", 50.0)])
def test_d6_the_gate_reads_every_dividend_and_the_entry_only_its_own(monkeypatch, name, paid, kind, word, entry):
    """P1-2: "Test the gate against the collection and deduct only the distributions applicable to the entry session"."""
    shown = next(([d, *rest] for d, *rest in paid if rest[0] is not None))
    kinds, waits, made, b = cut(monkeypatch, ev={"QQA.US": shown}, paid={"QQA.US": paid})
    assert kinds == {"QQA.US": kind, "QQB.US": "PICK"} and word in waits["QQA.US"] and S.held(b) == {"primary": []}, (name, waits)
    assert made["sizing"]["names"]["QQA.US"]["planned"]["entry"] == entry and made["considered"]["primary"]["QQA.US"]["dividend"]["days"] == [x for x in paid if x[0] >= "2026-11-10"]


def test_d6_the_receipt_reads_the_calendars_record_anew(monkeypatch):
    """P1-1: "Reconcile the two independently" - the stored CLEAR and what the producer recorded."""
    def faults(change=None, of_cut=None):
        _k, _w, _m, b = cut(monkeypatch, ev={"QQB.US": ["2026-11-20", 0.1, "USD"]})
        made = copy.deepcopy(S.record(b))
        (change or (lambda x: None))(made["cut"]["evidence"]["calendar"]["producer"]["harvest"]["dividends"])
        (of_cut or (lambda x: None))(made["cut"]["considered"]["primary"])
        return R.record_faults(made, b.tabs["_Daily_Plan"].values, DAY, S.NOW + dt.timedelta(minutes=1), {}, [], "rehearsal", None)["primary"]
    clean = faults()
    assert not any("dividend" in x for x in clean)
    for n, (change, of_cut) in enumerate([
            (lambda x: x["unread"].update({"QQA.US": "failed: timeout"}), None), (lambda x: x["answered"].remove("QQA.US"), None), (lambda x: x.update(answered=None), None), (lambda x: x["never"].update({"QQA.US": "rejected"}), None),
            (lambda x: x["known"].update({"QQA.US": [["2026-11-12", 0.5, "USD"]]}), None), (lambda x: x["known"].update({"QQB.US": [["2026-11-20", 0.2, "USD"]]}), None), (lambda x: x["known"].pop("QQB.US"), None),
            (None, lambda x: x["QQA.US"]["dividend"].update(state="DUE")), (None, lambda x: x["QQB.US"]["dividend"].update(state="CLEAR")), (None, lambda x: x["QQA.US"]["dividend"].update(on="2026-11-09")),
            (None, lambda x: x["QQA.US"]["dividend"].pop("within")), (None, lambda x: x["QQA.US"]["dividend"].update(answer="not asked"))]):
        assert any("dividend answer that its record does not bear out" in x for x in faults(change, of_cut)), n


# ----------------------------------------------------------------------------- D7: after the review of 5bdf9f08
def test_d7_what_is_known_does_not_fit_and_nothing_is_published(monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(sync, "_DIV_RECORD_MAX", 100)
    code, _g, _t, said, book_, _a, writes = ran(monkeypatch, tmp_path, {"QQB.US": [paying("2026-11-12", 8.13)]})
    assert code == 2 and writes == 0 and said is None and book_.tabs["Dividend_Events"].writes == 0 and "cannot hold the dividends that are known" in capsys.readouterr().err


def test_d7_a_record_that_does_not_say_what_it_knew_stops_the_run(monkeypatch, tmp_path, capsys):
    for bad in (None, {"known": None}, "x"):
        code, *_rest = again_on(monkeypatch, tmp_path, lambda said: bad)
        assert code == 2 and "does not say whole which dividends it knew" in capsys.readouterr().err, bad
    assert again_on(monkeypatch, tmp_path, lambda said: said)[0] == 0


def again_on(monkeypatch, tmp_path, change, second=None, broken=lambda m: None, **kw):
    """Two runs; change: what the first one's record says of its dividends; broken: what is wrong when the second one runs."""
    code, grid, tab, said, *_rest = ran(monkeypatch, tmp_path, {"QQB.US": [paying("2026-11-09", 0.05), paying("2026-11-12", 8.13)]})
    assert code == 0
    extra = pp.proof_extra(str(tmp_path / "proof.json"))
    extra["harvest"]["dividends"] = change(extra["harvest"]["dividends"])
    kept, synced = S.made(grid, **extra), C.synced
    with monkeypatch.context() as m:
        m.setattr(C, "synced", lambda *a, **k: synced(*a, run_of=kept, **k))
        broken(m)
        return ran(m, tmp_path, second or {}, prior=tab[1:], calendar=grid, **kw)


@pytest.mark.parametrize("before,outcome,now_,want", [
    ([8.18, "USD"], "answered", [0.05, "USD"], [8.18, "USD"]), ([8.18, "USD"], "malformed", [0.05, "USD"], [8.18, "USD"]), ([8.18, "USD"], "malformed", [8.18, "USD"], [8.18, "USD"]),      # never less
    ([0.05, "USD"], "answered", [8.13, "USD"], [8.13, "USD"]), ([0.05, "USD"], "malformed", [8.13, "USD"], [None, ""]),                          # more, by a whole answer; by another one nobody knows how much
    ([None, ""], "answered", [8.13, "USD"], [8.13, "USD"]), ([None, ""], "malformed", [8.13, "USD"], [None, ""]), (None, "answered", [0.05, "USD"], [0.05, "USD"]), (None, "malformed", [0.05, "USD"], [None, ""]),
    ([8.18, "USD"], "answered", [None, "USD"], [None, ""]), ([8.18, "USD"], "malformed", [None, "USD"], [8.18, "USD"]), ([8.18, "USD"], "answered", [None, None], [None, ""]), ([8.18, "USD"], "answered", [9.0, "TWD"], [None, ""]), ([8.18, "USD"], "failed", None, [8.18, "USD"])])
def test_d7_an_answer_never_makes_a_dividend_smaller(before, outcome, now_, want):
    """"An incomplete answer must never reduce an authenticated adverse amount"."""
    day = "2026-11-12"
    paid = {"QQB.US": {"every": [{"ex_date": day, "amount": now_[0], "currency": now_[1]}]}} if now_ else {}
    last = {"known": {"QQB.US": [[day, *before]]} if before else {}}
    got = sync.known_dividends(["QQB.US"], paid, {}, {}, {}, last, {"QQB.US": {"outcome": outcome}})
    assert sync.dividend_record(["QQB.US"], got, None, True)["dividends"]["known"] == {"QQB.US": [[day, *want]]}


def test_d7_an_answer_that_is_not_whole_names_a_day_and_no_amount(monkeypatch, tmp_path):
    _c, _g, tab, said, *_rest = ran(monkeypatch, tmp_path, {"QQB.US": [paying("2026-11-12", 0.05), paying("unreadable", 8.13)], "QQA.US": [paying("2026-11-20", 0.05)]})
    assert said["known"] == {"QQA.US": [["2026-11-20", 0.05, "USD"]], "QQB.US": [["2026-11-12", None, ""]]} and said["unread"]["QQB.US"].startswith("malformed") and [r[3:5] for r in tab[1:]] == [[0.05, "USD"], ["", ""]]


def test_d7_the_row_names_the_others_and_a_run_without_its_record_loses_none(monkeypatch, tmp_path):
    """The run that read a dividend may have published its tab and left no record: the next one reads the others of the name back from its row,
    as days without an amount. A name that no page lists keeps its row."""
    code, grid, tab, said, *_rest = ran(monkeypatch, tmp_path, {"QQB.US": [paying("2026-11-09", 0.05), paying("2026-11-12", 8.13), paying("2026-12-14", 0.05)]})
    assert code == 0 and tab[1][:5] == ["QQB.US", "2026-11-09", 0, 0.05, "USD"] and tab[1][9].endswith(" | also ahead: 2026-11-12 8.130000 USD; 2026-12-14 0.050000 USD")
    code, _g, tab, said, *_rest = again_on(monkeypatch, tmp_path, lambda said: dict(said, known={}), main=("QQA.US",))      # the last RECORD is of a run before that knew none
    assert code == 0 and said["known"] == {"QQB.US": [["2026-11-09", None, ""], ["2026-11-12", None, ""]]} and tab[1][0] == "QQB.US" and tab[1][9].endswith("+carried | also said: 2026-11-09 0.050000 USD; 2026-11-12 8.130000 USD | also ahead: 2026-11-12 ?")
    past = [list(sync.DIV_HEADERS), drow("QQB.US", "2026-11-12")]
    past[1][9] += " | also ahead: 2026-11-01 1.000000 USD; 2026-12-14 ?"
    assert [(d["ex_date"], d["amount"]) for d in sync.prior_div_rows(past)[0][sync.class_key("QQB.US")]] == [("2026-11-12", 8.13), ("2026-12-14", None)]      # what has passed is carried from nowhere
    rows, odd = sync.prior_div_rows(tab)
    assert odd == {} and [(d["ex_date"], d["amount"]) for d in rows[sync.class_key("QQB.US")]] == [("2026-11-09", None), ("2026-11-12", None), ("2026-11-09", 0.05), ("2026-11-12", 8.13)] and sync.build_div_rows(["QQB.US"], {"QQB.US": dict(rows[sync.class_key("QQB.US")][0], carried=True)}, "x")[0][9].count("also ahead") == 0


@pytest.mark.parametrize("fails", ["the provider raises", "the lane is off", "the provider is off"])
def test_d7_a_run_that_cannot_ask_keeps_all_that_is_known(monkeypatch, tmp_path, fails):
    want = {"QQB.US": [["2026-11-09", 0.05, "USD"], ["2026-11-12", 8.13, "USD"]]}

    def broken(m):
        if fails == "the provider raises":
            m.setattr(cp, "fetch_event_context_report_sync", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("down")))
        if fails == "the provider is off":
            provided = C.provider
            m.setattr(C, "provider", lambda patch, *a, **k: (provided(patch, *a, **k), patch.setattr(cp, "is_enabled", lambda: False)))
    code, _g, _t, said, *_rest = again_on(monkeypatch, tmp_path, lambda said: said, broken=broken, lane="off" if fails == "the lane is off" else "on")
    assert code == 0 and said["known"] == want and (said["answered"] is None) is (fails != "the lane is off")


def test_d7_sums_and_thresholds_are_exact():
    """P1-2 of 5bdf9f08: a name whose dividends stand ON a limit waits, in one part or in two."""
    assert float(dp.exact(0.02, 0.12)) == 0.14 and float(dp.exact(0.02, 0.21)) == 0.23 and dp.exact() == 0 and str(dp.exact(0.1, 0.2)) == "0.3"
    for cents in range(2, 400):
        whole = cents / 100
        for part in {1, cents // 3, cents // 2} - {0, cents}:
            assert float(dp.exact(part / 100, round(whole - part / 100, 2))) == whole
    assert dp.exdiv_shift({"divs": [(0.0, 0.02), (0.0, 0.12)]}, 16.8, 0)[0] == 0.14


def test_d7_a_name_that_a_dividend_turned_away_is_held_to_the_record(monkeypatch):
    """P1-3 of 5bdf9f08: "A dividend that determined who lost the seat requires verification just as much as one that allowed a purchase"."""
    _k, waits, _m, b = cut(monkeypatch, ev={"QQA.US": ["2026-11-12", 8.13, "USD"]}, picks="1")
    made = S.record(b)["cut"]
    mine = made["considered"]["primary"]["QQA.US"]["dividend"]
    assert waits["QQA.US"].startswith("ex-dividend ") and (mine["needed"], mine["decided"]) == (False, True) and pp.names_fault(made, "primary") == ""
    assert made["considered"]["primary"]["QQB.US"]["dividend"]["decided"] is False
    for change, fault in ((lambda d: d.update(decided=True), True), (lambda d: d.pop("decided"), True), (lambda d: d.update(decided=False), False)):      # a cut that does not say it is held as one in which it did
        one = copy.deepcopy(made)
        one["evidence"]["calendar"]["producer"]["harvest"]["dividends"]["known"] = {}
        change(one["considered"]["primary"]["QQA.US"]["dividend"])
        assert bool(pp.names_fault(one, "primary")) is fault

# ----------------------------------------------------------------------------- D8: the review of 577ef970: two things at once, and one run after the other
def test_d8_one_word_for_a_security_wherever_it_is_read(monkeypatch):
    """The plan, the receipt and the calendar's run name a security by one rule, and the plan's needs no package."""
    monkeypatch.setenv("TFB_CALENDAR_SUFFIX_MAP", "on")
    names = ["QQA", "QQA.US", "qqa.us ", "QQA.B", "QQA-B", "QQA.B.US", "QQA-B.US", "QQAB", "QQAB.US", "QQA-WS", "QQA-WS.US", "QQA.IS", "QQA.IS.US", "QQV.L", "QQV.LSE", "QQV.LS", "2222", "2222.SR", "7203.T", "QQK.KL", "", None]
    assert [pp.security_key(x) for x in names] == [sync.class_key(x) for x in names]
    one = {pp.security_key(x) for x in ("QQA", "QQA.US", " qqa")}
    assert one == {"QQA.US"} and pp.security_key("QQAB.US") not in one and pp.security_key("QQA-B.US") == pp.security_key("QQA.B") == "QQA.B.US"
    assert {"core/symbols/security.py", "core/symbols/normalize.py"} <= set(pp.FILES) & set(pp.PRODUCERS["calendar_sync"]) & set(R.FILES)
    said = subprocess.run([sys.executable, "-S", "-c", "import sys; sys.path[:0] = [%r]; from core.symbols.security import security_key as k; print(k('QQA'), k('QQA-B.US'), 'httpx' in sys.modules)" % str(ROOT)],
                          capture_output=True, text=True, timeout=60)
    assert said.stdout.split() == ["QQA.US", "QQA.B.US", "False"], said.stderr[-300:]


def test_d8_two_spellings_of_one_security(monkeypatch):
    """A row under each spelling that says what the record says is no discrepancy; a record that says two things of one security says nothing."""
    near = ["2026-11-12", 0.05, "USD"]
    kinds, _w, made, _b = cut(monkeypatch, ev={"QQA.US": near, "QQA": near}, paid={"QQA.US": near})
    assert pp.technical(made) == {"primary": ""} and made["considered"]["primary"]["QQA.US"]["dividend"]["state"] == "DUE"
    _k, _w, made, _b = cut(monkeypatch, ev={"QQA.US": near, "QQA": ["2026-11-12", 8.0, "USD"]}, paid={"QQA.US": near})
    assert "do not agree" in made["considered"]["primary"]["QQA.US"]["dividend"]["why"] and pp.technical(made)["primary"]
    seen = {}
    monkeypatch.setattr(dp, "dividend_evidence", lambda sym, ccy, price, rows, *a: seen.update({sym: rows}) or {"failed": True, "ex_date": None})
    tab = dp.dividend_rows([DIV, *[[{"Symbol": s, "Ex-Div Date": "2026-11-12", "Amount": n, "Currency": "USD"}.get(c, "") for c in DIV] for n, s in enumerate(("QQA", "QQK-B.US", "QQKB.US"), 1)]])
    dp.dividends_read([{"symbol": s} for s in ("QQA.US", "QQA", "QQK.B", "QQKB")], {}, {}, {"plan_date": DAY, "exdiv_days": 3, "div_tax_days": 0}, tab)      # the page's spelling, and the tab's
    assert {s: [r[1] for r in rows] for s, rows in seen.items()} == {"QQA.US": [1.0], "QQA": [1.0], "QQK.B": [2.0], "QQKB": [3.0]}
    record = {"harvest": {"dividends": {"answered": ["QQA.US"], "unread": {}, "never": {}, "tab": True, "known": {"QQA": [["2026-11-12", 8.0, "USD"]]}}}}
    assert pp.dividend_answer(record, "QQA.US")[0].startswith("not said") and pp.dividend_answer(record, "QQAB.US") == ("not asked", [])
    record["harvest"]["dividends"]["known"]["QQA.US"] = [["2026-11-12", 8.0, "USD"]]
    assert pp.dividend_answer(record, "QQA.US") == ("answered", [["2026-11-12", 8.0, "USD"]])


@pytest.mark.parametrize("entries,want,why", [
    ([paying("2026-11-12", 8.13, error="quota")], [("2026-11-12", None)], "1 of 1 entries carries an error"),
    ([paying("2026-11-12", 8.13), {"code": "QQB.US", "date": "2026-11-12", "message": "partial"}], [("2026-11-12", None)], "1 of 2 entries carries an error"),      # one part of the day is in doubt: so is its sum
    ([paying("2026-11-12", 8.13), {"code": "QQB.US", "date": "2026-12-12", "message": "partial"}], [("2026-11-12", 8.13), ("2026-12-12", None)], "1 of 2 entries carries an error"),
    ([paying("2026-11-12", 8.13, code="QQX.US", error="quota")], [], "1 of 1 entries names another security"),
    ([paying("2026-11-12", 8.13), {"error": "quota", "date": "soon"}], [("2026-11-12", 8.13)], "1 of 2 entries carries an error"),
    (paying("2026-11-12", 8.13, code="QQB.US"), [("2026-11-12", None)], "not a list of dividends"),                                                      # sent without its list
    (paying("2026-11-12", 8.13, code="QQX.US"), [], "not a list of dividends"), ({"error": "quota"}, [], "not a list of dividends"),
    ("quota", [], "not a list of dividends"), (None, [], "not a list of dividends"),
    ([paying("2026-11-12", 8.13, error=None, message="")], [("2026-11-12", 8.13)], "")])
def test_d8_whose_an_entry_is_and_whether_it_holds_are_two_questions(entries, want, why):
    days, outcome, said = cp._div_read(entries, DAY, "QQB.US")
    assert [(d["ex_date"], d["amount"]) for d in days] == want and outcome == ("malformed" if why else "answered") and said.startswith(why)


def test_d8_what_was_said_of_a_day_is_held_by_currency(monkeypatch):
    """8.13 dollars, then 0.05 Canadian dollars: nobody knows what is paid, and neither of the two is forgotten until the day has passed."""
    know = lambda said, last, tab=None, how="answered": sync.known_dividends(["QQB.US"], {"QQB.US": {"every": said}} if said else {}, {}, {}, tab or {}, last, {"QQB.US": {"outcome": how}})  # noqa: E731
    of = lambda days: [[d["ex_date"], d.get("amount"), d.get("currency"), d.get("held")] for d in days.get("QQB.US") or []]  # noqa: E731
    leave = lambda days: json.loads(json.dumps(sync.dividend_record(["QQB.US"], days, {"QQB.US": {"outcome": "answered"}}, True)["dividends"]))  # noqa: E731
    pay = lambda a, c="USD", day="2026-11-12": {"ex_date": day, "amount": a, "currency": c}  # noqa: E731
    usd = know([pay(8.13)], {"known": {}})
    assert of(usd) == [["2026-11-12", 8.13, "USD", None]] and "held" not in leave(usd)
    cad = know([pay(0.05, "CAD")], leave(usd))
    assert of(cad) == [["2026-11-12", None, None, [(0.05, "CAD"), (8.13, "USD")]]] and leave(cad)["held"] == {"QQB.US": [["2026-11-12", 0.05, "CAD"], ["2026-11-12", 8.13, "USD"]]}
    for said in ([pay(0.05)], [pay(99.0, "CAD")], [pay(None, None)], []):                      # whatever comes after it: two currencies are not added up
        after = know(said, leave(cad))
        assert after["QQB.US"][0]["amount"] is None and {c for _a, c in after["QQB.US"][0]["held"]} == {"CAD", "USD"}, said
    none = know([pay(None, None)], leave(usd))
    assert of(none) == [["2026-11-12", None, None, [(8.13, "USD")]]] and of(know([pay(0.05)], leave(none))) == [["2026-11-12", 8.13, "USD", None]]
    assert of(know([pay(9.0)], leave(none))) == [["2026-11-12", 9.0, "USD", None]] and of(know([pay(9.0)], leave(none), how="malformed"))[0][1:] == [None, None, [(8.13, "USD")]]


@pytest.mark.parametrize("name,first,held,then,want", [
    ("two currencies in one answer", [paying("2026-11-12", 8.13), paying("2026-11-12", 0.05, "CAD")], [(0.05, "CAD"), (8.13, "USD")], [paying("2026-11-12", 0.05)], None),
    ("a part without an amount", [paying("2026-11-12", 8.13), paying("2026-11-12", None)], [(8.13, "USD")], [paying("2026-11-12", 0.05)], None),
    ("a part without a currency", [paying("2026-11-12", 8.13), paying("2026-11-12", 0.05, "")], [(0.05, ""), (8.13, "USD")], [paying("2026-11-12", 0.05)], None),
    ("two parts of one currency", [paying("2026-11-12", 8.0), paying("2026-11-12", 0.13), paying("2026-11-12", None)], [(8.13, "USD")], [paying("2026-11-12", 9.0)], 9.0)])
def test_d8_one_answer_that_does_not_add_up_is_evidence_too(monkeypatch, tmp_path, name, first, held, then, want):
    """The day has no amount, and what the answer did say of it is held: a smaller one tomorrow is not the dividend."""
    code, _before, said, tab, grid = twice(monkeypatch, tmp_path, {"QQB.US": first}, {"QQB.US": then})
    assert code == 0 and _before["known"]["QQB.US"][0][1] is None and "held" not in _before and _before["least"] == {"QQB.US": [["2026-11-12", a, c] for a, c in held]}, name
    assert said["known"]["QQB.US"][0][:2] == ["2026-11-12", want], name


@pytest.mark.parametrize("word", ["held", "least"])
def test_d8_a_record_that_does_not_hold_it_whole_stops_the_run(monkeypatch, tmp_path, word):
    code, _g, _t, said, _b, _a, writes = again_on(monkeypatch, tmp_path, lambda said: dict(said, **{word: [1]}))
    assert code == 2 and said is None and not [w for w in writes or [] if w]


def test_d8_a_run_that_was_cut_off_leaves_what_it_read_on_the_tab(monkeypatch):
    """The tab of a run whose record was never written says more than the last record: an amount that no record knows, and what two answers said."""
    tab = lambda *said: [list(sync.DIV_HEADERS), ["QQB.US", said[0], 4, said[1], said[2], "", "", "", "2026-11-10 15:16", BY + (said[3] if len(said) > 3 else "")]]  # noqa: E731
    know = lambda last, rows, said=(): sync.known_dividends(["QQB.US"], {"QQB.US": {"every": list(said)}} if said else {}, {}, {}, sync.prior_div_rows(rows)[0], last, {"QQB.US": {"outcome": "answered"}})["QQB.US"]  # noqa: E731
    low = {"known": {"QQB.US": [["2026-11-12", 0.05, "USD"]]}}
    more = know(low, tab("2026-11-12", 8.13, "USD"))[0]                                      # larger than the record: an answer that came after it, or a cell that somebody changed. Nobody knows what is paid
    assert (more["amount"], more["held"], more["least"]) == (None, [(0.05, "USD")], [(8.13, "USD")])
    assert know({"known": {"QQB.US": [["2026-11-12", 8.13, "USD"]]}}, tab("2026-11-12", 0.05, "USD"))[0]["amount"] == 8.13
    both = know(low, tab("2026-11-12", "", "", " | also said: 2026-11-12 11.000000 CAD; 2026-11-12 0.050000 USD"))[0]
    assert both["amount"] is None and both["held"] == [(0.05, "USD")] and both["least"] == [(0.05, "USD"), (11.0, "CAD")]
    row = sync.build_div_rows(["QQB.US"], {"QQB.US": dict(both, also=[{"ex_date": "2026-12-14", "amount": 0.1, "currency": "USD"}])}, BY)[0]
    assert row[3:5] == ["", ""] and row[9].endswith(" | also said: 2026-11-12 0.050000 USD; 2026-11-12 11.000000 CAD | also ahead: 2026-12-14 0.100000 USD")
    back = sync.prior_div_rows([list(sync.DIV_HEADERS), row])[0]["QQB.US"]
    assert [(d["ex_date"], d["amount"], d["currency"], bool(d.get("said"))) for d in back] == [("2026-11-12", None, None, False), ("2026-12-14", 0.1, "USD", False), ("2026-11-12", 0.05, "USD", True), ("2026-11-12", 11.0, "CAD", True)]
    again = sync.build_div_rows(["QQB.US"], {"QQB.US": dict(back[0], carried=True, held=[(1.0, "USD")])}, "x")[0][9]
    assert again.count("also said") == 1 and "also ahead" not in again and again.endswith(" +carried | also said: 2026-11-12 1.000000 USD")
    passed = tab("2026-11-01", 0.05, "USD", " | also said: 2026-11-12 3.000000 USD | also ahead: 2026-11-12 ?")      # the row's own day has passed: what stands beside it has not
    for last in (None, {"known": {}}):
        assert [(d["ex_date"], d["amount"], d["least"]) for d in know(last, passed)] == [("2026-11-12", None, [(3.0, "USD")])]


@pytest.mark.parametrize("seed", range(60))
def test_d8_no_chain_of_runs_makes_a_dividend_smaller(seed):
    """Ten runs at random - whole, malformed and lost answers, amounts, parts and currencies that change, cells that somebody changes, runs cut off
    before their record or before their tab. A day that an answer named, and that a page or a record then held, is known until it has
    passed. Its amount is known only when a whole answer gave it as the amount of the day, the last whole answer did not leave it open,
    nothing said more of it, and nothing said another currency."""
    rnd, names = random.Random(seed), ["QQB.US", "QQA"]
    days = ["2026-11-11", "2026-11-12", "2026-12-14"]
    last, tab, truth = rnd.choice([None, {"known": {}}]), [list(sync.DIV_HEADERS)], {}
    for _turn in range(10):
        said, paid, seen = {}, {}, []
        for s in names:
            said[s] = {"outcome": rnd.choice(["answered", "answered", "malformed", "failed"])}
            entries = [paying(d, rnd.choice([None, 0.05, 1.0, 8.13]), rnd.choice(["USD", "USD", "USD", "CAD"])) for d in days for _n in range(rnd.choice([0, 0, 1, 1, 2]))] if said[s]["outcome"] != "failed" else []
            every = cp._div_details_of(entries, DAY)
            if every:
                paid[s] = {"every": every}
                seen += [(s, d) for d in every if said[s]["outcome"] == "answered"]
        rows, odd = sync.prior_div_rows(tab)
        known = sync.known_dividends(names, paid, {}, {}, rows, last, said)
        left = rnd.choice(["whole", "whole", "no record", "nothing"])
        assert odd == {}
        for s, d in seen if left != "nothing" else ():
            t = truth.setdefault((s, d["ex_date"]), {"whole": {}, "least": {}, "open": False})
            t["open"] = d["amount"] is None
            for c, a in [(d["currency"], d["amount"])] if d["amount"] is not None else []:
                t["whole"][c] = max(t["whole"].get(c, 0), a)
            for c, a in d.get("parts") or []:
                t["least"][c] = max(t["least"].get(c, 0), a)
        for (s, day), t in truth.items() if left != "nothing" else ():
            d = {x["ex_date"]: x for x in known.get(s) or []}[day]
            if d["amount"] is not None:
                assert not t["open"] and set(t["whole"]) == {d["currency"]} >= set(t["least"]), (seed, s, day, t, d)
                assert d["amount"] == t["whole"][d["currency"]] >= t["least"].get(d["currency"], 0), (seed, s, day, t, d)
        if left != "nothing":
            first = {s: next((d for d in v if not d.get("bare")), None) for s, v in known.items()}
            tab = [list(sync.DIV_HEADERS), *sync.build_div_rows(list(known), {s: dict(d, also=[x for x in known[s] if x is not d]) for s, d in first.items() if d}, BY)]
            for r in tab[1:]:
                if rnd.random() < 0.2:                           # somebody writes an amount into the tab
                    r[3], r[4] = rnd.choice([0.05, 9.0]), "USD"
        if left == "whole":
            last = json.loads(json.dumps(sync.dividend_record(names, known, said, True)["dividends"]))


def test_d8_what_is_at_least_paid_is_no_amount(monkeypatch):
    """P1-1 of d5b16476: "Neither a partial amount nor an unauthenticated cell may establish a previously unknown total"."""
    day, usd = "2026-11-12", {"QQB.US": {"outcome": "answered"}}
    know = lambda paid, last, tab=None: sync.known_dividends(["QQB.US"], {"QQB.US": {"every": paid}} if paid else {}, {}, {}, tab or {}, last, usd)["QQB.US"][0]  # noqa: E731
    leave = lambda d: json.loads(json.dumps(sync.dividend_record(["QQB.US"], {"QQB.US": [d]}, usd, True)["dividends"]))  # noqa: E731
    open_ = {"ex_date": day, "amount": None, "currency": "USD"}
    part = know([dict(open_, parts=[("USD", 0.05)])], {"known": {}})
    assert part["amount"] is None and part["least"] == [(0.05, "USD")] and leave(part)["least"] == {"QQB.US": [[day, 0.05, "USD"]]} and "held" not in leave(part)
    for next_, want in (([open_], None), ([], None), ([dict(open_, amount=0.05)], 0.05), ([dict(open_, amount=0.04)], None), ([dict(open_, amount=0.06)], 0.06), ([dict(open_, amount=0.06, currency="CAD")], None)):
        assert know(next_, leave(part))["amount"] == want, next_
    cell = {"QQB.US": [{"ex_date": day, "amount": 0.05, "currency": "USD"}]}
    for last in (None, {"known": {}}, {"known": {"QQB.US": [[day, None, ""]]}}):
        assert know([open_], last, cell)["amount"] is None and know([], last, cell)["amount"] is None and know([dict(open_, amount=0.05)], last, cell)["amount"] == 0.05
    known = {"known": {"QQB.US": [[day, 0.05, "USD"]]}}
    assert know([], known, cell)["amount"] == 0.05 and know([open_], known, cell)["amount"] is None and leave(know([open_], known, cell))["held"] == {"QQB.US": [[day, 0.05, "USD"]]}
    left_open = {"known": {"QQB.US": [[day, None, ""]]}, "held": {"QQB.US": [[day, 0.05, "USD"]]}}      # the last whole answer named the day alone, and there is no tab
    assert know([], left_open)["amount"] is None and know([dict(open_, amount=0.05)], left_open)["amount"] == 0.05
    torn = sync.known_dividends(["QQB.US"], {"QQB.US": {"every": [open_]}}, {}, {}, {}, left_open, {"QQB.US": {"outcome": "malformed"}})["QQB.US"][0]
    assert torn["amount"] is None and torn["held"] == [(0.05, "USD")]
    more = {"QQB.US": [{"ex_date": day, "amount": 8.13, "currency": "USD"}]}
    assert know([], known, more)["amount"] is None and know([], known, more)["least"] == [(8.13, "USD")]


@pytest.mark.parametrize("switch", ["on", "off"])
def test_d8_one_request_a_security(monkeypatch, switch):
    """P1-2 of d5b16476: the venue first, by the one rule, and the class spelling of the endpoint after it."""
    monkeypatch.setenv("TFB_CALENDAR_SUFFIX_MAP", switch)
    on = switch == "on"
    got = {s: next(iter(cp._div_requests([s], class_as_dash=True)[0]), "") for s in ("QQA", "QQA.US", "QQA.B", "QQA-B.US", "QQA.IS", "QQA.IS.US", "QQA.LS", "QQA.LS.US", "QQA.L", "QQA.LSE", "QQA.KL", "QQA.KLSE", "QQA.TO", "QQA.TO.US", "QQA.B.TO")}
    assert got == {"QQA": "QQA.US", "QQA.US": "QQA.US", "QQA.B": "QQA-B.US", "QQA-B.US": "QQA-B.US", "QQA.IS": "QQA.IS" if on else "QQA-IS.US", "QQA.IS.US": "QQA-IS.US", "QQA.LS": "QQA.LS" if on else "QQA-LS.US",
                   "QQA.LS.US": "QQA-LS.US", "QQA.L": "QQA.LSE" if on else "QQA.L", "QQA.LSE": "QQA.LSE", "QQA.KL": "QQA.KLSE" if on else "QQA.KL", "QQA.KLSE": "QQA.KLSE", "QQA.TO": "QQA.TO", "QQA.TO.US": "QQA-TO.US", "QQA.B.TO": "QQA.B.TO"}
    shares, _ksa = cp._div_requests(list(got), class_as_dash=True)
    assert sorted(x for v in shares.values() for x in v) == sorted(got) and all(len({sync.class_key(x) for x in v}) == 1 for v in shares.values())


@pytest.mark.parametrize("a,b,want", [
    ({"answered": ["QQA.US", "QQA"]}, {}, "answered"), ({"answered": ["QQA"]}, {}, "answered"), ({"answered": ["QQA.US"], "unread": {"QQA": "failed: timeout"}}, {}, "not said"), ({"answered": ["QQA"], "never": {"QQA.US": "rejected: x"}}, {}, "not said"),
    ({"unread": {"QQA": "failed: timeout", "QQA.US": "failed: timeout"}}, {}, "failed: timeout"), ({"unread": {"QQA": "failed: timeout"}, "never": {"QQA.US": "rejected: x"}}, {}, "not said"), ({"answered": ["QQA.US"], "unread": {"QQAB": "failed: timeout"}}, {}, "answered"),
    ({"answered": ["QQA"]}, {"QQA": [["2026-11-12", 8.0, "USD"]]}, "answered"), ({"answered": ["QQA", "QQA.US"]}, {"QQA": [["2026-11-12", 8.0, "USD"]]}, "not said"), ({"answered": ["QQAB.US"]}, {}, "not asked")])
def test_d8_one_outcome_a_security(a, b, want):
    """P1-3 of d5b16476: "Contradictory outcomes for one security must make its evidence unusable"."""
    word, known = pp.dividend_answer({"harvest": {"dividends": dict({"answered": [], "unread": {}, "never": {}, "tab": True, "known": b}, **a)}}, "QQA.US")
    assert word.startswith(want) and known == (b.get("QQA") or [] if want == "answered" else [])


# ----------------------------------------------------------------------------- D5: end to end
# ----------------------------------------------------------------------------- D9: what the plan sees, the next run keeps or refuses
SEES = lambda page, tab, sym: {("day", x[0].isoformat()) for x in dp.dividend_rows(tab).get(pp.security_key(sym), []) if x[0] is not None and x[0] >= DAY} | {  # noqa: E731
    ("days", int(v["exdiv_days"])) for s, v in dp.read_calendar(page, tab, DAY).items() if pp.security_key(s) == pp.security_key(sym) and v["exdiv_days"] is not None and v["exdiv_days"] >= 0}


def edited(monkeypatch, tmp_path, first, then, edit, lane="on", main=("QQA.US", "QQB.US"), record=None):
    """Two runs with a person's hand on both pages in between: (exit code, what the plan saw of each name before the second one, its record, its page, its
    tab, how often it wrote)."""
    with monkeypatch.context() as m:
        code, page, tab, said, *_r = ran(m, tmp_path, first, lane=lane)
    assert code == 0
    if record is not None:
        said = dict(said, known=record)
    saved, was = C.ran(page, main=("QQA.US", "QQB.US"), dividends=copy.deepcopy(said)), said
    page, tab = [list(r) for r in page], [list(r) for r in tab]
    edit(page, tab)
    saw, real_run = {s: SEES(page, tab, s) for s in ("QQA.US", "QQB.US")}, C.synced
    pays = [(key, d.isoformat(), abs(a)) for key, rows in dp.dividend_rows(tab).items() for d, a, _c in rows if d is not None and d >= DAY and a]
    with monkeypatch.context() as m:
        m.setattr(C, "synced", lambda *a, **kw: real_run(*a, run_of=saved, **kw))
        code, page, tab, said, book_, _a, writes = ran(m, tmp_path, then, calendar=page, whole=tab, lane=lane, main=main)
    if code == 0 and record is None:                                           # and no dividend that the record of the first run knew is gone
        assert all({x[0] for x in v} <= {x[0] for x in said["known"].get(s, [])} for s, v in was["known"].items()), (was["known"], said["known"])
        for key, d, amount in pays:                                            # nor is an amount that the plan reads on the tab made smaller: it stands, or the day's amount is open
            now_ = [x[1] for s, v in said["known"].items() if pp.security_key(s) == key for x in v if x[0] == d]
            assert now_ and all(a is None or a >= amount for a in now_), (key, d, amount, said)
    return code, saw, said, page, tab, writes + book_.tabs["Dividend_Events"].writes


def kept_of(said, sym):
    days = [dt.date.fromisoformat(x[0]) for s, v in said["known"].items() if pp.security_key(s) == pp.security_key(sym) for x in v]
    return {("day", d.isoformat()) for d in days} | {("days", (d - run).days) for d in days for run in (DAY, DAY - dt.timedelta(days=1), DAY - dt.timedelta(days=2))}   # by the cut, the run before it and the one before that


FAR = {"QQB.US": [paying("2026-12-20", 0.3)]}
SPECIAL = lambda: ["QQB.US", "2026-11-12", 3, *drow("QQB.US", "2026-11-12")[3:]]  # noqa: E731 - as a run of the 9th would have written it
EDITS = {"a line above the header": lambda page, tab: (tab.append(SPECIAL()), tab.insert(0, ["changed by hand"])),
         "seven lines above it": lambda page, tab: (tab.append(SPECIAL()), tab.__setitem__(slice(0, 0), [[""]] * 7)),
         "a column before it": lambda page, tab: (tab.append(SPECIAL()), [r.insert(0, "x") for r in tab]),
         "another order of its columns": lambda page, tab: (tab.append(SPECIAL()), [r.__setitem__(slice(0, 3), [r[2], r[0], r[1]]) for r in tab]),
         "another name of its day": lambda page, tab: (tab.append(SPECIAL()), tab[0].__setitem__(1, "Ex-Div")),
         "another name of its day, below a line": lambda page, tab: (tab.append(SPECIAL()), tab[0].__setitem__(1, "Ex-Div"), tab.insert(0, ["changed by hand"])),
         "a second row of the name on the page": lambda page, tab: (page.append([*page[2][:3], "2026-11-12", 3, *page[2][5:]]), tab.pop()),
         "a near day on the page, and a row lost": lambda page, tab: (page[2].__setitem__(3, "2026-11-12"), tab.pop()),
         "the same in the way of a person": lambda page, tab: (page[2].__setitem__(3, "11/12/2026"), tab.pop())}
REFUSED = {"a count alone on the page": lambda page, tab: page[1].__setitem__(4, 2), "another count beside an erased day": lambda page, tab: (page[2].__setitem__(3, ""), page[2].__setitem__(4, 2)),
           "a count alone on the tab": lambda page, tab: (tab[1].__setitem__(1, "soon"), tab[1].__setitem__(2, 2)), "another amount beside a day that is none": lambda page, tab: (tab[1].__setitem__(1, "soon"), tab[1].__setitem__(3, 8.13)),
           "another name of its day, and another count": lambda page, tab: (tab[0].__setitem__(1, "Ex-Div"), tab[1].__setitem__(2, 2)),
           "no column of its day": lambda page, tab: (tab.append(SPECIAL()), tab[0].__setitem__(1, "When"), tab[2].__setitem__(2, 2))}


@pytest.mark.parametrize("name", sorted(EDITS))
def test_d9_a_dividend_that_the_plan_sees_is_kept(monkeypatch, tmp_path, name):
    """The plan finds the table in the first eight rows, by the names of three columns, and holds the purchase back by what stands there. The next run looked
    at the first row alone, and at the page's day only where today's answer had none: the day was gone, and the name was bought."""
    code, saw, said, page, tab, _w = edited(monkeypatch, tmp_path, FAR, FAR, EDITS[name])
    assert code == 0 and saw["QQB.US"] & {("days", 2), ("days", 3)} and saw["QQB.US"] <= kept_of(said, "QQB.US") and {r[0]: r[3] for r in page[1:]}["QQB.US"] == "2026-11-12"
    assert said["known"]["QQB.US"] == [["2026-11-12", None, ""], ["2026-12-20", 0.3, "USD"]] and tab[0] == list(sync.DIV_HEADERS)


@pytest.mark.parametrize("name", sorted(REFUSED))
def test_d9_a_count_that_no_day_answers_stops_the_run(monkeypatch, tmp_path, capsys, name):
    code, saw, said, _p, _t, writes = edited(monkeypatch, tmp_path, FAR, FAR, REFUSED[name])
    assert code == 2 and writes == 0 and said is None, capsys.readouterr().err


@pytest.mark.parametrize("edit", [lambda page, tab: page[2].__setitem__(3, ""), lambda page, tab: page[0].__setitem__(3, "Ex-Div"), lambda page, tab: tab[1].__setitem__(1, ""), lambda page, tab: tab[0].__setitem__(1, "When"),
                                  lambda page, tab: (tab[1].__setitem__(1, ""), tab[1].__setitem__(2, "")), lambda page, tab: (page[2].__setitem__(3, ""), page[2].__setitem__(4, ""))])
def test_d9_what_the_record_answers_is_put_back(monkeypatch, tmp_path, edit):
    code, _saw, said, page, tab, _w = edited(monkeypatch, tmp_path, {"QQB.US": [paying("2026-11-12", 8.13)]}, {"QQB.US": 503}, edit)
    assert code == 0 and said["known"] == {"QQB.US": [["2026-11-12", 8.13, "USD"]]} and page[2][3] == "2026-11-12" and tab[1][1:5] == ["2026-11-12", 3, 8.13, "USD"]


def test_d9_a_tab_that_the_plan_cannot_read_is_read_for_what_is_adverse(monkeypatch, tmp_path):
    edit = lambda page, tab: (tab.append(SPECIAL()), tab.__setitem__(0, [c.lower() for c in tab[0]]), tab.insert(0, ["changed by hand"]))  # noqa: E731
    code, saw, said, _p, _t, _w = edited(monkeypatch, tmp_path, FAR, FAR, edit)
    assert code == 0 and ("day", "2026-11-12") not in saw["QQB.US"] and said["known"]["QQB.US"][0] == ["2026-11-12", None, ""]


@pytest.mark.parametrize("count,then,record,code", [
    (4, FAR, {"QQB.US": [["2026-11-12", 8.13, "USD"]]}, 0),                    # of the last run, on the 8th
    (3, FAR, {"QQB.US": [["2026-11-12", 8.13, "USD"]]}, 0),                    # of this one
    (5, FAR, {"QQB.US": [["2026-11-12", 8.13, "USD"]]}, 2),                    # of neither
    (0, FAR, {"QQB.US": [["2026-11-08", 8.13, "USD"]]}, 0),                    # the last run's own, and its day has passed
    (0, FAR, {}, 2),
    (3, {"QQB.US": [paying("2026-11-12", 8.13)]}, {}, 0),                      # today's answer names the day that the count is of
    (3, {"QQB.US": 503}, {}, 2)])
def test_d9_a_count_is_of_the_run_that_wrote_it_or_of_today(monkeypatch, tmp_path, count, then, record, code):
    """The page's row has a count and no date. It is known only by a day that the last record or today's answer names."""
    def edit(page, tab):
        page[2][3:5] = ["", count]
        tab.pop()
    got, _s, said, _p, _t, writes = edited(monkeypatch, tmp_path, FAR, then, edit, record=record)
    assert got == code and (code == 0 or (writes == 0 and said is None))


KNOWN = lambda day, amount: {"QQB.US": [[day, amount, "USD"]]}  # noqa: E731 - the last run's record


@pytest.mark.parametrize("head", ["Ex-Div", "ExDiv", "Ex-Div Date", "When"])
@pytest.mark.parametrize("day,rest,record,read,unread", [                      # the run's code where it can read the row's day under another header, and where it cannot
    ("2026-11-08", [2], {}, 2, 2), ("11/8/2026", ["2"], {}, 2, 2), ("2026-11-05", [0.0], {}, 2, 2), ("2026-11-08", [0], {}, 0, 2),      # the row's own day has passed: the count was of it, or of no day that is known
    ("2026-11-08", [3], KNOWN("2026-11-12", 8.13), 0, 0), ("2026-11-08", [4], KNOWN("2026-11-12", 8.13), 0, 0), ("2026-11-08", [5], KNOWN("2026-11-12", 8.13), 2, 2),
    ("2026-12-20", [2], {}, 2, 2), ("2026-12-20", [0], {}, 2, 2), ("2026-12-20", [3], KNOWN("2026-11-12", 8.13), 0, 0), ("2026-11-12", [3], {}, 0, 2),
    ("2026-12-20", [3, 8.13, "USD"], KNOWN("2026-11-12", 0.05), 2, 2), ("2026-12-20", [3, 8.13, "USD"], KNOWN("2026-11-12", 8.13), 0, 0), ("2026-11-12", [3, 8.13, "USD"], KNOWN("2026-11-12", 0.05), 0, 2),
    ("2026-12-20", [-1], {}, 0, 2), ("2026-12-20", [""], {}, 0, 2),             # no count that holds anything back: only a day that nobody can read stops the run
    ("", [0], {}, 2, 2), ("", ["0"], {}, 2, 2), ("", [0.0], {}, 2, 2), ("soon", [0], {}, 2, 2), ("", [0], KNOWN("2026-11-09", 8.13), 0, 0), ("", [""], {}, 0, 0), (None, [None], {}, 0, 0)])
def test_d9_what_the_plan_goes_by_in_a_row_of_the_tab_is_asked_first(monkeypatch, tmp_path, head, day, rest, record, read, unread):
    """P1-1 of 47d06934: "Determine whether the plan sees a nonnegative count independently of whether the alternative date parses. Preserve numeric zero". Under the plan's own header a day
    that it reads is all that it goes by. Else its count needs the row's own day, or a dividend of the last run's record that has the row's amount too."""
    def edit(page, tab):
        tab[:] = [tab[0], ["QQB.US", day, *rest]]
        tab[0][1] = head
    got, saw, said, _p, _t, writes = edited(monkeypatch, tmp_path, FAR, FAR, edit, record=record)
    assert got == (0 if head == "Ex-Div Date" and dp.parse_date(day) else unread if head == "When" else read) and (got == 0 or writes == 0 and said is None), (saw, said)
    assert got or saw["QQB.US"] - ({("days", 0)} if str(day).endswith("08") else set()) <= kept_of(said, "QQB.US")      # a nought of the last run's own day: that dividend has gone ex


@pytest.mark.parametrize("amount", [8.13, "8.13", "$8.13", "8.13 USD", "USD 8.13", "8.13 usd a share", "(8.13)", -8.13, "\u20ac 8.13", "8.13\u00a0USD", "8.13*", "8.13 + 0.05", "8.13E+00", "0.05 + 8.13", "813e-2 USD"])
@pytest.mark.parametrize("money", ["USD", " usd ", "", "TWD"])
@pytest.mark.parametrize("day,then", [("2026-11-12", {}), ("2026-11-12", {"QQB.US": [paying("2026-11-12", 0.05)]}), ("11/12/2026", {}), ("", {})])
def test_d9_an_amount_on_the_tab_is_read_as_the_plan_reads_it(monkeypatch, tmp_path, amount, money, day, then):
    """P1-1 of b989a776: "Use the plan's worksheet amount interpretation in both paths. Preserve the adverse evidence or refuse publication when the amount cannot be reconciled". The last
    record says 0.05 dollars of the day; a hand wrote 8.13 in one of the ways of a person, and in another currency or none."""
    code, _saw, said, _p, tab, writes = edited(monkeypatch, tmp_path, {"QQB.US": [paying("2026-11-12", 0.05)]}, then, lambda page, tab: tab[1].__setitem__(slice(1, 5), [day, 3, amount, money]))
    if not day:                                                               # a count that the record's day answers and its amount does not
        assert code == 2 and writes == 0 and said is None
        return
    assert code == 0 and said["known"]["QQB.US"] == [["2026-11-12", None, ""]] and tab[1][3] == ""      # the day stands, and what is paid is open
    assert said["least"]["QQB.US"] == [["2026-11-12", 8.13, money.strip().upper()]]


@pytest.mark.parametrize("amount,money", [(0.05, "USD"), ("$0.05", "usd"), (0.03, "USD"), ("", "USD"), (0.05, "TWD"), (0.05, ""), ("see note", ""), ("5.00E-02", "USD"), ("4E-2", "USD")])
def test_d9_what_says_no_more_than_the_record_leaves_it(monkeypatch, tmp_path, amount, money):
    code, _saw, said, _p, tab, _w = edited(monkeypatch, tmp_path, {"QQB.US": [paying("2026-11-12", 0.05)]}, {}, lambda page, tab: tab[1].__setitem__(slice(3, 5), [amount, money]))
    assert code == 0 and said["known"]["QQB.US"] == [["2026-11-12", 0.05, "USD"]] and tab[1][1:5] == ["2026-11-12", 3, 0.05, "USD"]


def random_edit(rnd, page, tab):
    """What a hand can do to the two pages: rows and columns moved, headers renamed, days and counts changed, erased or written another way."""
    day = lambda: rnd.choice(["2026-11-%02d" % rnd.randint(8, 25), "11/%d/2026" % rnd.randint(8, 25), "2026-11-%02d 00:00:00" % rnd.randint(8, 25), "soon", ""])  # noqa: E731
    for _n in range(rnd.randint(1, 4)):
        what = rnd.randrange(9)
        grid = rnd.choice([page, tab])
        h = next((i for i, r in enumerate(grid) if "Symbol" in r), 0)
        if what == 0 and tab is grid:
            one = drow(rnd.choice(["QQB.US", "QQB", "QQA.US", "NYSE:QQB", "QQB.N"]), day(), rnd.choice([8.13, "", 0.3, "$8.13", "8.13 USD", "(8.13)", "about 0.3", "0.3 usd", "8.13E+00", "1.00E+01", "3E-1"]))
            one[4] = rnd.choice([one[4], one[4], "usd ", "", "TWD"])
            tab.append([*one[:2], rnd.choice([one[2], 0, 1, 2, 3]), *one[3:]][:rnd.choice([3, 10])])
        elif what == 1:
            grid.insert(0, rnd.choice([[""], ["a note"], ["Symbol", "of what"]]))
        elif what == 2:
            [r.insert(0, "") for r in grid]
        elif what == 3 and len(grid) > h + 1:
            row, col = rnd.choice(grid[h + 1:]), next((i for i, c in enumerate(grid[h]) if "Ex-Div Date" in str(c)), None)
            if col is not None and col < len(row):
                row[col] = day()
        elif what == 4 and len(grid) > h + 1 and "Days To ExDiv" in grid[h]:
            row, col = rnd.choice(grid[h + 1:]), grid[h].index("Days To ExDiv")
            row.extend([""] * (col + 1 - len(row)))
            row[col] = rnd.choice(["", 0, 1, 2, 3, 40, "x"])
        elif what == 5:
            col = next((i for i, c in enumerate(grid[h]) if "Ex-Div" in str(c)), None)
            if col is not None:
                grid[h][col] = rnd.choice(["Ex-Div", "When", "Next Ex-Div Date", "Ex-Div Date"])
        elif what == 6 and tab is grid and len(tab) > h + 1:
            tab.pop()
        elif what == 7 and len(grid) > h + 1:
            a, b = rnd.sample(range(len(grid[h])), 2)
            for r in grid[h:]:
                r.extend([""] * (len(grid[h]) - len(r)))
                r[a], r[b] = r[b], r[a]
        elif what == 8 and len(grid) > h + 1:
            i = grid[h].index("Symbol") if "Symbol" in grid[h] else 0
            row = rnd.choice(grid[h + 1:])
            row[i:i + 1] = [rnd.choice(["QQB", "QQB.US", "QQA.US"])]


@pytest.mark.parametrize("seed", range(80))
def test_d9_whatever_a_hand_does_the_plan_loses_no_dividend(monkeypatch, tmp_path, seed):
    """The witness is the plan's own readers: every day, and every count of days, that they give for a name before the run stands in the record that the run
    leaves - or the run refuses, and has written nothing."""
    rnd = random.Random(seed)
    first = {s: rnd.choice([[], [paying("2026-11-12", 8.13)], [paying("2026-12-20", 0.3)], [paying("2026-11-13", 0.05), paying("2026-11-20", 0.3)]]) for s in ("QQA.US", "QQB.US")}
    then = {s: rnd.choice([[], v, 503, [paying("2026-12-28", 0.3)]]) for s, v in first.items()}
    code, saw, said, _p, _t, writes = edited(monkeypatch, tmp_path, first, then, lambda page, tab: random_edit(rnd, page, tab), main=rnd.choice([("QQA.US", "QQB.US"), ("QQB.US",), ("QQA.US",)]))
    if code:
        assert code == 2 and writes == 0 and said is None
    else:
        for s, mine in saw.items():
            assert mine <= kept_of(said, s), (s, mine, said, seed)


# ----------------------------------------------------------------------------- D10: whose an entry is, by the one rule for the spellings of a security
@pytest.mark.parametrize("named,code", [
    ("QQA.L", "QQA.LSE"), ("QQA.LSE", "QQA.LSE"), ("QQA", "QQA.LSE"), ("qqa.kl ", "QQA.KLSE"), ("QQA.NS", "QQA.NSE"), ("QQA.BO", "QQA.BSE"), ("QQA.DE", "QQA.XETRA"), ("QQA.KS", "QQA.KO"), ("QQA.TO", "QQA.TO"), ("QQA", "QQA.TO"), ("QQA.IS", "QQA.IS"), ("QQA", "QQA.IS"),
    ("QQA.IS.US", "QQA-IS.US"), ("QQA-IS", "QQA-IS.US"), ("QQA-L", "QQA-L.US"), ("QQA.L.US", "QQA-L.US"), ("QQA.B", "QQA-B.US"), ("QQA-B", "QQA-B.US"), ("QQA.B.US", "QQA-B.US"), ("QQA.B", "QQA-B.TO"), ("QQA-B.TO", "QQA-B.TO"), ("QQA", "QQA.US"), ("0700", "0700.HK"), (123, "123.US"), ("QQA.KO", "QQA.KO"), ("QQA.L", "QQA.L"), ("QQA.LSE", "QQA.L"), ("QQA.LS", "QQA.LS"),
    *[(t, t + v) for t in ("NG", "PL", "GC", "CL", "LINK", "BTC", "DJI", "SPX", "EURUSD", "USD", "F", "T", "L", "IS", "US") for v in (".US", ".TO")], *[(t + ".US", t + ".US") for t in ("NG", "LINK", "DJI", "EURUSD", "US")], ("^QQA", "^QQA"), ("QQA-USD", "QQA-USD"), ("US", "US"),
    ("QQA-C", "QQA-C.US"), ("QQA.C.US", "QQA-C.US"), ("QQA-INDX", "QQA-INDX.US"), ("LINK-WS", "LINK-WS.US"), ("LINK-B", "LINK-B.US"), ("BTC-USD", "BTC-USD"), ("BTC-USD.CC", "BTC-USD.CC"), ("QQA.INDX", "QQA.INDX"), ("EURUSD.FOREX", "EURUSD.FOREX"), ("EURUSD", "EURUSD.FOREX")])
def test_d10_a_name_of_the_asked_security_in_any_spelling_is_its_own(named, code):
    """P1-2 of 4872a6e5: London's own QQA.L, in the answer to QQA.LSE, was another security, and its dividend nobody's."""
    days, outcome, why = cp._div_read([paying("2026-11-12", 8.13, code=named)], DAY, code)
    assert (outcome, why) == ("answered", "") and [(d["ex_date"], d["amount"]) for d in days] == [("2026-11-12", 8.13)]
    assert cp._div_read([paying("2026-11-12", 8.13, Ticker=named, error="quota")], DAY, code)[0][0]["ex_date"] == "2026-11-12"      # beside an error: its day, without an amount


@pytest.mark.parametrize("named,code", [
    ("QQA.IS", "QQA-IS.US"), ("QQA.LS", "QQA-LS.US"), ("QQA.TO", "QQA-TO.US"), ("QQA.L", "QQA-L.US"), ("QQA.IS.US", "QQA.IS"), ("QQA-IS", "QQA.IS"), ("QQA.L.US", "QQA.LSE"), ("QQA-L", "QQA.LSE"), ("QQA.US", "QQA.TO"), ("QQA.TO", "QQA.US"), ("QQA.BO", "QQA.NSE"), ("QQA.F", "QQA.XETRA"),
    ("QQAB", "QQA-B.US"), ("QQA", "QQA-B.US"), ("QQA", "QQA-B.TO"), ("QQA.B", "QQA.US"), ("QQB", "QQA.US"), ("QQB.LSE", "QQA.LSE"), ("700", "0700.HK"),
    *[(n % "QQA", "QQA.US") for n in ("LSE:%s", "TSX:%s", "US:%s", "NASDAQ:%s", "INDEX:%s", "FX:%s", "%s:US", "%s.TADAWUL", "%s.INDEX", "%s.STOCK", "%s.NASDAQ", "%s.SR", "%s.US?", "%s.US.", "%s..US", ".%s.US", "-%s", "%s-", "%s+", "%s*", "$%s", "^%s", "%s=F", "%s=X", "%s/US", "%s US", "%s (LSE)", "%s-US",
                                   "%s-USD", "%s,US", "%s\u200b", "%s.US.US")], ("\uff31QA", "QQA.US"), ("QQ_A.US", "QQA.US"), ("QQ@A.US", "QQA.US"), ("QQ A.US", "QQA.US"), ("QQ.A.US", "QQA.US"), ("qq\u0131.us", "QQI.US"), ("NG=F", "NG.US"), ("NG.TO", "NG.US"), ("^DJI", "DJI.US"), ("LINK-USD", "LINK.US"), ("EURUSD=X", "EURUSD.US"),
    ("LSE:QQA", "QQA.LSE"), ("QQA.TADAWUL", "QQA.SR"), ("QQA=F", "QQA"), *[("QQA." + k, "QQA-%s.US" % k) for k in security._KINDS], *[("NG." + k, "NG.US") for k in security._KINDS], ("BTC-USD", "BTC-USD.US"), ("EUR-USD", "EUR-USD.US"), ("BTC-USDT", "BTC-USDT.US"),
    ("BTC-USD.CC", "BTC-USD.US"), ("QQA.CC", "QQA.CRYPTO"), ("QQA.B.L", "QQA-B-L.US"), ("QQA.B.IS", "QQA-B-IS.US")])
def test_d10_a_name_of_another_listing_is_not(named, code):
    """P1-3 of 4872a6e5: "A fully identified separate listing must take precedence over the bare-ticker interpretation"."""
    for entry in (paying("2026-11-12", 8.13, code=named), paying("2026-11-12", 8.13, code=code, symbol=named)):      # one name of another security is enough
        days, outcome, why = cp._div_read([entry, paying("2026-12-12", 0.3, code=code)], DAY, code)
        assert outcome == "malformed" and why == "1 of 2 entries names another security" and [d["ex_date"] for d in days] == ["2026-12-12"]


def test_d10_every_kind_that_the_normalizer_knows_is_one():
    """P1-2 of b989a776: "Recognize the explicit instrument suffix families before applying the bare-ticker rule". The words are the ones of the normalizer's own forms."""
    forms = (N.INDEX_SUFFIX_RE, N.FX_SUFFIX_RE, N.FUTURE_SUFFIX_RE, N.CRYPTO_SUFFIX_RE, N.ETF_SUFFIX_RE)
    words = [w for form in forms for w in re.search(r"\\\.\(?([A-Z|]+)\)?\$$", form.pattern).group(1).split("|")] + [x[1:] for x in N.COMMON_SUFFIXES if x not in N.EXCHANGE_SUFFIXES]
    assert sorted(words) == sorted(security._KINDS) and all(any(form.match("QQA." + w) for form in forms) for w in words[:-3])


@pytest.mark.parametrize("suffix,code", [("L", "LSE"), ("KL", "KLSE"), ("IS", "IS"), ("LS", "LS"), ("TO", "TO"), ("DE", "XETRA"), ("NS", "NSE")])
def test_d10_the_venue_stands_at_the_end_of_any_ticker(suffix, code):
    """P1-3 of b989a776: "Resolve the venue from the end of the identifier, irrespective of the number of parts in the ticker. Preserve the explicit .US exception"."""
    for ticker in ("QQA", "QQA.B", "QQA-B", "QQA.B.C", "QQA-B-C", "QQA.PR.A", "IS", "L", "QQA.IS"):
        assert security.request_code(ticker + "." + suffix) == ticker + "." + code
        assert security.security_key(ticker + "." + suffix) == security.security_key(ticker.replace(".", "-") + "." + code) == ticker.replace("-", ".") + "." + code
        assert security.request_code(ticker + "." + suffix + ".US").endswith("." + suffix + ".US")      # a class share of the United States by its own word


def test_d10_a_ticker_that_is_a_venues_word_stays_one():
    assert [security.request_code(t) for t in ("IS", "LS", "L", "KL")] == ["IS.US", "LS.US", "L.US", "KL.US"] == [security.request_code(t + ".US") for t in ("IS", "LS", "L", "KL")]


def test_d10_only_the_letters_of_a_name_are_read(monkeypatch):
    """P1-2 and P1-3 of 47d06934: "Validate the incoming identifier before applying any lossy normalization". The pages' normalizer is not asked what an answer means."""
    monkeypatch.setattr(security, "to_eodhd_symbol", lambda *_a, **_k: pytest.fail("asked"))
    assert all(security.names_asked(t, t + ".US") for t in ("NG", "PL", "LINK", "DJI", "AAPL")) and not security.names_asked("LSE:QQA", "QQA.US")
    assert not any(security.names_asked(x, "QQA.US") for x in (None, "", " ", 0, [], "US", ".US")) and not any(security.names_asked(x, x and "") for x in ("", " ", None))


@pytest.mark.parametrize("suffix", ["IS", "LS", "TO", "L"])
def test_d10_a_listing_and_the_share_class_of_its_letters_keep_their_own(monkeypatch, tmp_path, suffix):
    """Both stand on the page, and each is asked. The share's answer that names the listing gives neither of them a day, nor clears the share."""
    monkeypatch.setenv("TFB_CALENDAR_SUFFIX_MAP", "on")
    listing, share, ask = "QQA." + suffix, "QQA.%s.US" % suffix, {"L": "QQA.LSE"}.get(suffix, "QQA." + suffix)
    answers_ = {ask: [paying("2026-11-20", 0.4, code=listing)], "QQA-%s.US" % suffix: [paying("2026-11-12", 8.13, code=share)]}
    _c, _g, _t, said, *_r = ran(monkeypatch, tmp_path, answers_, main=(listing, share))
    assert sorted(said["answered"]) == sorted([listing, share]) and {k: v[0][0] for k, v in said["known"].items()} == {listing: "2026-11-20", share: "2026-11-12"}
    answers_["QQA-%s.US" % suffix] = [paying("2026-11-12", 8.13, code=listing)]
    _c, _g, _t, said, *_r = ran(monkeypatch, tmp_path, answers_, main=(listing, share))
    assert said["answered"] == [listing] and share in said["unread"] and {k: [d[0] for d in v] for k, v in said["known"].items()} == {listing: ["2026-11-20"]}, said


# ----------------------------------------------------------------------------- D11: what an amount and a name of the workbook say by themselves
SAYS = [(8.13, 8.13), ("8.13", 8.13), ("1.00E+01", 10.0), ("1.00e+01 USD", 10.0), ("$1.2E+01", 12.0), ("1.00E+01USD", 10.0), ("1E1", 10.0), ("1.00E-02", 0.01), ("1.00E\u221202", 0.01), ("1,250.50", 1250.5), ("1.2505E+03", 1250.5), ("(8.13)", -8.13),
        ("-8.13", -8.13), ("(1.00E+01)", -10.0), ("0.05 + 8.13", 8.13), ("-8.13 + 0.05", -8.13), ("Q4 8.13", 8.13), ("8.13 EUR", 8.13), ("8.13E", 8.13), ("1E+400", 1e12), ("0", 0.0), (0, 0.0), ("", None), ("see note", None), (None, None), (True, None)]


@pytest.mark.parametrize("cell,amount", SAYS)
def test_d11_one_reader_of_a_dividends_amount(cell, amount):
    """P1-1 of 334dd86e: "Recognize a complete valid scientific number before using the existing formatted-cell interpretation. Include a negative exponent control. 1.00E-02 must mean 0.01"."""
    days = [DIV, ["QQA.US", "2026-11-12", 2, cell, "USD"]]
    assert dp.dividend_amount(cell) == amount == dp.dividend_rows(days)["QQA.US"][0][1] == dp.read_calendar([], days, DAY)["QQA.US"]["div_amount"]
    assert sync._sheet_amount(cell) == (None if amount is None else abs(amount)) and dp.num("1.00E+01") == 1.0      # the reader of every other cell is as it was


WORDS = sorted(w for w in {*N.COMMODITY_CODES, *N.CRYPTO_COMMON, *N.INDEX_COMMON, *N.FIAT_CODES, "QQA", "F", "IS"} if security._SHARE.fullmatch(w))


@pytest.mark.parametrize("word", WORDS)
def test_d11_a_ticker_with_nothing_beside_it_is_a_share_of_the_united_states(word):
    """P1-2 of 334dd86e: "Resolve an explicit worksheet venue before asset-class inference" - and P1-1 of ecee1f95, of a lot that a person typed. What says that it is something else, or
    listed elsewhere, is another security."""
    own = word + ".US"
    for name in (word, own, word.lower(), "NYSE:" + word, "nasdaq: " + word, " OTC:%s " % own, "NYSE:%s.N" % word, "NYSEARCA:" + word, word + " US", word + " us equity", "NYSE:%s US" % word, "STOCK:" + word, "TICKER:" + word, "ETF:" + word, *(word + "." + x for x in (*security._SAYS_US, *security._NOISE))):
        assert security.request_code(name) == own == security.security_key(name) and security.explicit_us(name), name
    for name in (*(x + ":" + word for x, says in security._BEFORE.items() if says != "US"), *(word + "." + x for x in ("L", "TO", "DE", *security._KINDS) if x not in security._NOISE), word + "=F", word + "=X", "^" + word, word + "-B", word + " B"):
        assert security.security_key(name) != own, name
    for c in ("-B", ".B", "/B", " B"):
        assert {security.security_key(x + word + c + y) for x in ("", "NYSE:", "OTC: ") for y in ("", " US")} == {word + ".B.US"} == {security.security_key(word + "-B.US"), security.security_key(word + ".B.US")}
    assert security.security_key(word + "-USD") == (word + ".USD" if word in N.CRYPTO_COMMON or word in N.FIAT_CODES else word + ".USD.US")      # a pair is a pair


@pytest.mark.parametrize("word", WORDS)
def test_d12_a_brokers_class_is_the_tickers_own_with_the_exchange_behind_it(word):
    """P1-1 of ChatGPT's review of ce2e39ae: "A broker's own class spelling changes security when the workbook adds .US" - the book's own name of a class share
    (exit_plan.book_symbol) is the class share, and never the ticker of the same letters."""
    from scripts.exit_plan import book_symbol  # noqa: PLC0415
    own, plain = word + ".B.US", security.security_key(word + "B.US")
    spelt = [word + c + y for c in (" B", "/B", "-B", ".B", "  B") for y in (".US", ".N", ".NYSE", " US", " US EQUITY", "")]
    for name in (*spelt, *("NYSE:" + x for x in spelt), *(book_symbol(word + c) for c in (" B", "/B", "-B", ".B")), " %s B.us " % word.lower()):
        assert security.security_key(name) == own != plain and (name == word + ".B" or security.explicit_us(name)), name
        assert ".B" in name.upper() or security.request_code(name) == word + "-B.US", name                 # asked for as the provider lists a class
    assert security.security_key(book_symbol(word + "B")) == plain == security.security_key(word + "B") and plain != own
    assert security.security_key(word + " B.L") != own and security.security_key(word + "/B.TO") != own      # another exchange's own spelling is not made a US share


def test_d11_every_prefix_of_the_normalizer_has_its_meaning():
    others = {x + ":" for x in (*security._BEFORE, *security._NOISE)} - {*N.COMMON_PREFIXES}
    assert {*N.COMMON_PREFIXES} - {x + ":" for x in (*security._BEFORE, *security._NOISE)} == {"TADAWUL:"} and {security._BEFORE[x[:-1]] for x in others} == {"US"} and set(security._BEFORE.values()) <= {x[1:] for x in N.EXCHANGE_SUFFIXES} | set(security._KINDS)
    assert set(security._SAYS_US) == {x[1:] for x, land in N.EXCHANGE_SUFFIXES.items() if land == "US"} and security._SAYS_US[0] == "US"
    same = [("LSE:QQA", "QQA.L", "QQA.LSE", "LSE:QQA.L", "LSE:QQA.LSE"), ("TSX:QQA", "QQA.TO"), ("ASX:QQA", "QQA.AU", "ASX:QQA.AU"), ("HKEX:0700", "0700.HK"), ("SGX:QQA", "QQA.SI"), ("B3:QQA", "QQA.SA"), ("LSE:QQA-B", "LSE:QQA.B", "QQA-B.L"),
            ("NASDAQ:QQA-L", "QQA-L", "QQA-L.US", "NASDAQ:QQA.L", "QQA.L.US"), ("NASDAQ:QQA-C", "QQA-C.US"), ("NYSE:QQA.IS", "QQA.IS.US", "QQA.IS.N", "QQA.IS.NASDAQ"), ("TADAWUL:2222", "2222", "2222.SR", "2222.TADAWUL"), ("CRYPTO:LINK", "LINK.CC"), ("COMM:NG", "NG.COMM"), ("INDEX:DJI", "DJI.INDX"),
            ("STOCK:QQA.L", "QQA.L")]
    keys = [{security.security_key(x) for x in names} for names in same]
    assert all(len(k) == 1 for k in keys) and len(set.union(*keys)) == len(same) - 1, keys      # the last is the first
    assert [security.security_key(x) for x in ("", None, " ", "NYSE:", ":", "NYSE: ")] == ["", "", "", "NYSE:", ":", "NYSE:"] and security.request_code("NYSE:") == ""


@pytest.mark.parametrize("yahoo,code", sorted(N._YAHOO_TO_EODHD_SUFFIX.items()))
@pytest.mark.parametrize("ticker", ["QQA", "LINK", "NG", "DJI", "BTC", "F"])
def test_d11_the_exchange_is_translated_whatever_the_ticker(monkeypatch, ticker, yahoo, code):
    """P1-3 of 334dd86e: "Apply the shared Yahoo-to-provider venue translation to the final component consistently, including when an earlier normalization stage passed through a
    special-looking ticker" - in the request that is made, for the reports and for the dividends, as in the identity."""
    for c in ("", "-B", ".B", "-WS", ".PR.A"):
        name, want = ticker + c + ".", (ticker + c).replace("-", ".") + "." + code
        assert security.security_key(name + yahoo) == security.security_key(name.replace("-", ".") + yahoo) == security.security_key(name + code) == want
        for venues in ("on", "off"):
            monkeypatch.setenv("TFB_CALENDAR_SUFFIX_MAP", venues)
            assert list(cp._split_symbols([name + yahoo])[0]) == [name + code] == list(cp._div_requests([name + yahoo], True)[0]) == list(cp._earnings_codes(cp._split_symbols([name + yahoo])[0])[0])


def test_d11_the_request_is_the_securitys(monkeypatch):
    monkeypatch.setenv("TFB_CALENDAR_SUFFIX_MAP", "on")
    names = ["NYSE:NG", "NG", "NG.US", "NASDAQ:QQA-L", "QQA.L", "NASDAQ:QQA.IS", "QQA.IS", "NG=F"]
    codes = {"NG.US": names[:3], "QQA-L.US": names[3:4], "QQA.LSE": names[4:5], "QQA-IS.US": names[5:6], "QQA.IS": names[6:7], "NG=F": names[7:]}
    assert cp._div_requests(names, True)[0] == codes
    for name in names:
        assert list(cp._earnings_codes(cp._split_symbols([name])[0])[0]) == [security.request_code(name)]
    assert [cp._fallback_is_its_own(n) for n in ("NG.US", "DJI.US", "LINK.US", "QQA.US", "QQA-B.US", "QQA.L.US", "QQA.IS.US", "QQA.C.US")] == [True] * 5 + [False] * 3      # Yahoo's NG is the share: gas is NG=F there


@pytest.mark.parametrize("named", ["NYSE:%s", "NASDAQ:%s", "STOCK:%s", "%s.NYSE", "%s.N", "%s.OQ", "NYSE:%s.US"])
@pytest.mark.parametrize("ticker", ["QQA", "NG", "LINK", "QQA-B"])
def test_d11_an_answer_is_held_to_its_letters_as_before(ticker, named):
    """The same review: "Keep the supplier's answer contract strict ... It does not authorize accepting prefixed identifiers in supplier answers"."""
    assert not security.names_asked(named % ticker, ticker + ".US") and security.names_asked(ticker, ticker + ".US")


@pytest.mark.parametrize("ticker,named,holds", [
    *[(t, n % t, True) for t in ("QQA", "NG", "LINK", "DJI") for n in ("%s", "%s.N", "%s.NASDAQ", "STOCK:%s", "nyse: %s", "OTC:%s.US")], *[("QQA-B", n, True) for n in ("QQA B", "QQA/B", "QQA.B", "NYSE:QQA B", "NYSE:QQA.B")],
    *[(t, n % t, False) for t in ("QQA", "NG", "LINK") for n in ("%s=F", "%s.COMM", "%s.CC", "CRYPTO:%s", "INDEX:%s", "%s.L", "LSE:%s", "TSX:%s", "%s-B", "%sB.US")], ("LINK", "LINK-USD", False), ("DJI", "^DJI", False)])
def test_d11_a_row_of_the_tab_holds_the_security_that_it_says(monkeypatch, tmp_path, ticker, named, holds):
    """A hand adds a dividend of tomorrow under a name of its own. The plan of that hour holds the purchase, and so does the one after the next run, whose provider names no dividend; under
    the name of another security neither does."""
    from tests.test_dividend_review_5bdf9f08 import turn  # noqa: PLC0415
    S.one_seat(monkeypatch)
    sym = ticker + ".US"
    other = lambda rows: [[sym if x == "QQA.US" else x for x in r] for r in rows]  # noqa: E731
    monkeypatch.setattr(S, "SOURCES", other(S.SOURCES))
    old = turn(monkeypatch, tmp_path, {}, names=(sym, "QQB.US"))
    old[1].append(drow(named, "2026-11-12"))
    for grid, tab, saved in (old, turn(monkeypatch, tmp_path, {}, old, names=(sym, "QQB.US"))):
        b = S.tabs(qual=other(S.both(80, 60)), cal=grid, run_of=saved, Dividend_Events=Sheet(tab))
        assert S.run(b, monkeypatch=monkeypatch) == 0 and (S.kinds(b)[sym] == "PICK") is not holds, S.held(b)


def test_d5_from_the_request_to_the_receipt(monkeypatch, tmp_path):
    """QQB's dividend of 16 % goes ex tomorrow. Its request answered: it waits by the rule and the day decides. Its request failed: nothing is
    bought, and the day is technical - before 1.40.0 it was a clean BUY at the full price."""
    for by, kinds, day in (({"QQB.US": [paying("2026-11-11", 8.0)]}, {"QQA.US": "PICK", "QQB.US": "PIPELINE"}, ""), ({"QQB.US": 503}, {"QQA.US": "DIAGNOSTIC", "QQB.US": "PIPELINE"}, "a dividend request"),
                           ({"QQB.US": 404}, {"QQA.US": "PICK", "QQB.US": "PIPELINE"}, "")):
        with monkeypatch.context() as m:
            code, grid, tab, said, *_rest = ran(m, tmp_path, by)
        assert code == 0
        page = [S.CAL_HEAD] + [list(r) for r in grid[1:]]
        run_of = S.made(page, harvest={"at": "2026-11-09 15:16", "pages": {"Top_10_Investments": 2}, "symbols": 2, "keys": "ab" * 32, "reports": True, "dividends": said})
        with monkeypatch.context() as m:
            m.setenv("TFB_PLAN_PICKS", "2")
            m.setenv("GITHUB_SHA", "c0ffee")
            b = S.tabs(forecast=False, cal=page, run_of=run_of, Dividend_Events=Sheet([list(r) for r in tab]))
            assert S.run(b, monkeypatch=m) == 0
            assert S.kinds(b) == kinds and (day in pp.technical(S.record(b)["cut"])["primary"] if day else S.held(b) == {"primary": []}), by


def test_pins_and_ci():
    pins, ci = ((ROOT / f).read_text(encoding="utf-8") for f in ("scripts/verify_deployment.py", ".github/workflows/ci.yml"))
    for m, name in ((dp, "daily_plan"), (pp, "plan_publication"), (R, "decision_receipt"), (sync, "run_calendar_sync")):
        assert '("%s", "%s", ' % (name, m.__version__) in pins
    assert "tests/test_dividend_evidence.py" in ci and "[DIVIDEND-EVIDENCE]" in dp.__doc__ and R.DIV_STATES == dp.DIV_STATES and "fetch_next_exdiv_report" in cp.__all__
