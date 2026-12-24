"""daily_plan 1.40.0 [DIVIDEND-EVIDENCE], run_calendar_sync 1.3.6, calendar_provider 1.6.0, plan_publication 1.1.1, decision_receipt 1.0.4: a
dividend request that failed is not "no dividend". Invented symbols and prices.

The follow-up that ChatGPT's reviews of #1359 kept apart ("The agreed ex-dividend and O1 follow-ups remain separate"; "I reproduced an
order-dependent earnings result with QQA.NS and QQA.NSE when the real dividend reader was enabled. Include it in the already agreed
ex-dividend change before the freeze"): the request's outcome from the provider's real code through the calendar's run, its record, the
plan's cut and the receipt's rule.
"""
import copy
import datetime as dt
from pathlib import Path

import pytest

httpx = pytest.importorskip("httpx")

from core.providers import calendar_provider as cp  # noqa: E402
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
NONE = {"asked": 2, "known": {}, "unread": {}, "never": {}}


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
def ran(monkeypatch, tmp_path, by, prior=(), lane="on", main=("QQA.US", "QQB.US"), kept=None, tab_fault=None, calendar=None):
    """One run of the sync on the provider's real code: (exit code, the calendar's page, the dividend tab, the proof's dividends, the book)."""
    monkeypatch.setenv(pp.PROOF, str(tmp_path / "proof.json"))
    (tmp_path / "proof.json").unlink(missing_ok=True)
    monkeypatch.setenv("TFB_CAL_DIVIDENDS", lane)
    asked, books = [], []
    init = C.CalBook.__init__

    def made(self, *a, **kw):
        init(self, *a, **kw)
        self.tabs["Dividend_Events"] = self.Tab([list(sync.DIV_HEADERS), *[list(r) for r in prior]], tab_fault)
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
    assert said == {"asked": 4, "known": {"QQA.US": ["2026-11-12", 0.8, "USD"]}, "unread": {"QQB.US": "failed: HTTP 503"}, "never": {"QQC.US": "rejected: the provider does not know its code"}}
    assert [r[:5] for r in tab[1:]] == [["QQA.US", "2026-11-12", 3, 0.8, "USD"]] and {r[0]: r[3] for r in grid[1:]} == {"QQA.US": "2026-11-12", "QQB.US": "", "QQC.US": "", "QQD.US": ""}


def test_d2_a_dividend_that_only_the_prior_tab_holds_is_on_the_record(monkeypatch, tmp_path):
    prior = [["QQB.US", "2026-11-13", 4, 8.13, "USD", "", "", "", "2026-11-08 15:16", "eodhd /div via calendar_provider v1.6.0"]]
    _c, _g, tab, said, *_rest = ran(monkeypatch, tmp_path, {"QQB.US": 503}, prior)
    assert said["known"] == {"QQB.US": ["2026-11-13", 8.13, "USD"]} and said["unread"] == {"QQB.US": "failed: HTTP 503"} and tab[1][9].endswith("+carried")


def test_d2_without_the_dividend_tab_the_amount_is_the_runs_own(monkeypatch, tmp_path):
    code, _g, tab, said, *_rest = ran(monkeypatch, tmp_path, {"QQA.US": [paying("2026-11-12", 0.8)]}, lane="off")
    assert code == 0 and len(tab) == 1 and said["known"] == {"QQA.US": ["2026-11-12", 0.8, "USD"]}


def test_d2_a_prior_tab_that_cannot_be_read_stops_the_run_before_it_writes(monkeypatch, tmp_path, capsys):
    code, _g, _t, said, book, _a, writes = ran(monkeypatch, tmp_path, {}, tab_fault=RuntimeError("429"))
    assert code == 2 and writes == 0 and said is None and book.tabs["Dividend_Events"].writes == 0 and "nothing is published and both tabs are preserved" in capsys.readouterr().err


def test_d2_what_is_too_long_for_the_record_is_not_cut_short():
    names = ["QQ%04d.US" % n for n in range(900)]
    said = {s: {"outcome": "failed", "why": "timeout"} for s in names}
    assert sync.dividend_record(names, [], [], said, {}) == {"dividends": None} and sync.dividend_record(names[:3], [], [], said, {})["dividends"]["asked"] == 3
    assert sync.dividend_record(["QQA.US"], [], [], None, {}) == {"dividends": None}
    assert sync.dividend_record(["QQA.US"], [], [], {}, {})["dividends"]["unread"] == {"QQA.US": "not said"}      # a name without a word has no answer


# ----------------------------------------------------------------------------- D3: the rule
def cal(**kw):
    return dict({"complete": True, "complete_why": "", "producer": {"at": "2026-11-09T12:17:00Z", "harvest": {"dividends": dict(NONE, **kw)}}})


def judged(ev=None, calendar=None, ccy="USD", price=50.0, days=10, offset=0):
    return dp.dividend_evidence("QQA.US", ccy, price, ev, DAY, days, offset, calendar if calendar is not None else cal())


@pytest.mark.parametrize("name,ev,calendar,want", [
    ("asked, and none is declared", None, cal(), ("CLEAR", True, False, True)),
    ("one is declared beyond the days", {"exdiv_days": 11, "div_amount": 0.5}, cal(known={"QQA.US": ["2026-11-21", 0.5, "USD"]}), ("CLEAR", True, False, True)),
    ("the last of the days", {"exdiv_days": 10, "div_amount": 0.5}, cal(known={"QQA.US": ["2026-11-20", 0.5, "USD"]}), ("DUE", True, False, True)),
    ("on the session", {"exdiv_days": 0, "div_amount": 0.5}, cal(known={"QQA.US": ["2026-11-10", 0.5, "USD"]}), ("DUE", True, False, True)),
    ("one that has passed since", {"exdiv_days": -1, "div_amount": 0.5}, cal(known={"QQA.US": ["2026-11-09", 0.5, "USD"]}), ("CLEAR", True, False, True)),
    ("near, without an amount", {"exdiv_days": 2, "div_amount": None}, cal(known={"QQA.US": ["2026-11-12", None, ""]}), ("DUE", False, False, True)),
    ("on the session, without an amount", {"exdiv_days": 0, "div_amount": None}, cal(known={"QQA.US": ["2026-11-10", None, ""]}), ("DUE", False, False, False)),
    ("near, in other money", {"exdiv_days": 2, "div_amount": 3.5}, cal(known={"QQA.US": ["2026-11-12", 3.5, "TWD"]}), ("DUE", False, False, True)),
    ("far, in other money", {"exdiv_days": 40, "div_amount": 3.5}, cal(known={"QQA.US": ["2026-12-20", 3.5, "TWD"]}), ("CLEAR", True, False, True)),
    ("near, more than the price", {"exdiv_days": 2, "div_amount": 60.0}, cal(known={"QQA.US": ["2026-11-12", 60.0, "USD"]}), ("DUE", False, False, True)),
    ("the request failed", None, cal(unread={"QQA.US": "failed: HTTP 503"}), ("UNKNOWN", False, True, False)),
    ("it failed, and a kept date is near", {"exdiv_days": 2, "div_amount": 0.5}, cal(known={"QQA.US": ["2026-11-12", 0.5, "USD"]}, unread={"QQA.US": "failed: timeout"}), ("UNKNOWN", False, True, False)),
    ("the provider cannot answer", None, cal(never={"QQA.US": "rejected"}), ("UNKNOWN", False, False, False)),
    ("another name's failure", None, cal(unread={"QQB.US": "failed: HTTP 503"}), ("CLEAR", True, False, True)),
    ("the page is nobody's", None, dict(cal(), complete=False, complete_why="its run left no record"), ("UNKNOWN", False, True, False)),
    ("a record of before 1.3.6", None, {"complete": True, "producer": {"at": "2026-11-09T12:17:00Z", "harvest": {}}}, ("UNKNOWN", False, True, False)),
    ("a record that could not hold it", None, {"complete": True, "producer": {"harvest": {"dividends": None}}}, ("UNKNOWN", False, True, False)),
    ("a date on the tab that the record has not", {"exdiv_days": 2, "div_amount": 0.5}, cal(), ("UNKNOWN", False, True, False)),
    ("a date on the record that the tab has not", None, cal(known={"QQA.US": ["2026-11-12", 0.5, "USD"]}), ("UNKNOWN", False, True, False)),
    ("another date", {"exdiv_days": 3, "div_amount": 0.5}, cal(known={"QQA.US": ["2026-11-12", 0.5, "USD"]}), ("UNKNOWN", False, True, False)),
    ("another amount", {"exdiv_days": 2, "div_amount": 0.05}, cal(known={"QQA.US": ["2026-11-12", 0.5, "USD"]}), ("UNKNOWN", False, True, False)),
    ("the tab without the amount", {"exdiv_days": 2, "div_amount": None}, cal(known={"QQA.US": ["2026-11-12", 0.5, "USD"]}), ("DUE", True, False, True))])
def test_d3_one_name(name, ev, calendar, want):
    got = judged(ev, calendar)
    assert (got["state"], got["eligible"], got["failed"], got["entry"]) == want and got["why"] and got["state"] in dp.DIV_STATES, (name, got)


def test_d3_a_share_priced_at_nothing_or_in_other_money():
    known = cal(known={"QQA.US": ["2026-11-12", 0.5, "USD"]})
    assert not judged({"exdiv_days": 2, "div_amount": 0.5}, known, price=None)["eligible"] and not judged({"exdiv_days": 2, "div_amount": 0.5}, known, ccy="SAR")["eligible"]
    assert judged({"exdiv_days": 2, "div_amount": 0.5}, known, ccy="usd")["amount"] == 0.5


# ----------------------------------------------------------------------------- D4: the plan and the receipt
def cut(monkeypatch, ev=None, paid=None, change=None, picks="2"):
    """The plan's cut of 10 Nov with the calendar's record changed: (the ledger's kinds, its waits, the cut's record, the book)."""
    monkeypatch.setenv("TFB_PLAN_PICKS", picks)
    monkeypatch.setenv("GITHUB_SHA", "c0ffee")
    row = lambda s, x: [{"Symbol": s, "Ex-Div Date": x[0], "Days To ExDiv": 0, "Amount": x[1], "Currency": x[2]}.get(c, "") for c in DIV]  # noqa: E731
    over = {"Dividend_Events": Sheet([DIV, *[row(s, x) for s, x in (ev or {}).items()]])}
    said = dict(NONE, known=paid if paid is not None else {s: list(x) for s, x in (ev or {}).items()}, **(change or {}))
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


# ----------------------------------------------------------------------------- D5: end to end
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
