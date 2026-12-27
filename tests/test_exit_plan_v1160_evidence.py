"""scripts/exit_plan.py 1.16.0 [EVIDENCE], scripts/today_action_plan.py 1.20.1 [NOT-READ], scripts/decision_receipt.py 1.0.1. Invented symbols.

On 23 Dec 2026 from 04:31 UTC the provider's daily bar of the last US session carried no close. The bar was dropped, the page went
back a day without a word, a TAKE PROFIT became the action of the close before, and the day's ledger row was replaced.

  E1  the last session the exchange's calendar has closed, and the session before a day
  E2  what a calculation lacked: the bars, the last close, the enforced market state, the state that set the first stop, the ledger's own record
  E3  such a row: CHECK, the stop of record or none, one sentence - and nothing of this calculation or of an earlier action
  E4  the night in its order: the ledger keeps the row of the later close through an empty answer and an older close
  E5  an enforced state that was not read gives no action
  E6  no sale is given on an older close, and none is kept from the ledger
  E7  the row keeps the stop of record and gives the action page nothing to raise
  E8  a lot that inherits the position's record does not go behind it
  E9  observe and off
  E10 the action page: VERIFY, and no step on the stop, wherever the sentence stands
  E11 the switch, the workflows, the pins
  H1 - H7  the seven cases of ChatGPT's HOLD on 9aad97b3, each as it was reproduced
  H8  the TAKE PROFIT whose row is gone: the lot stays CHECK and says what is to be verified
  H9  a ledger under a header the module does not know is neither calculated on nor overwritten
  J1 - J7  the seven cases of ChatGPT's HOLD on 913ae7c5: a close missing inside the bars, market-state inputs that are not whole, an
           issuance kept across two closes of one day, a dispute that follows the position, a row without an entry, the broker's cover
           said without a level, the stop of record on the last verified basis
  K1 - K8  the seven cases of ChatGPT's HOLD on d280e91e and its P2: the 250 sessions a state reads, by the calendar and not by the
           answer; the sessions before a purchase wherever the answer begins; a TAKE PROFIT issued once - on the shares it was issued
           on, and once on a position; a dispute that stops at the position's first purchase; one security under every spelling; an
           adjustment that was not read; the cover in the broker's shares and of a capture that confirms; a ledger wider than its header
  L1 - L9  the eight cases of ChatGPT's HOLD on ea2c93a8 and its guard: adjusted closes missing whole; no bound taken from the request
           (K2); the purchase a carried record was written for; the stop of record as the ledger holds it; a US share's last bar under
           any spelling; one security under two symbols of the workbook; a class share at the broker; the order cell; the broker's count
           against an issuance
  M1 - M3  the three blockers of ChatGPT's HOLD on 2cedd9e9: a class share only the broker holds, the lots under row 600, an adjusted-close
           cell that is no list
"""
import datetime as dt
import json
import re
from pathlib import Path

import pytest
import yaml

from scripts import exit_plan as ep
from scripts import today_action_plan as tap
from tests.test_exit_plan import Book, Resp, Sheet, days, mk
from tests.test_exit_plan_v1120_state import CALM, FALLING, WEAK

ROOT = Path(__file__).resolve().parents[1]
UTC, D, H = dt.timezone.utc, dt.date, dt.timedelta(hours=1)


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for name in list(__import__("os").environ):
        if name.startswith(("TFB_EXIT_", "TFB_TAP_")) or name == "TFB_CORPORATE_OFFERS_FILE":
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("TFB_EXIT_PLAN", "on")
    monkeypatch.setattr(ep, "_SLEEP", lambda s: None)


def _utc(day, hour, minute=0, month=12):
    return dt.datetime(2026, month, day, hour, minute, tzinfo=UTC)


# ---------------------------------------------------------------- E1
@pytest.mark.parametrize("now,want", [(_utc(23, 4, 31), D(2026, 12, 22)), (_utc(22, 20, 59), D(2026, 12, 21)), (_utc(22, 21), D(2026, 12, 22)),
                                      (_utc(24, 17, 59), D(2026, 12, 23)), (_utc(24, 18), D(2026, 12, 24)), (_utc(25, 22), D(2026, 12, 24)),
                                      (_utc(27, 12), D(2026, 12, 24)), (_utc(28, 20, 59), D(2026, 12, 24)), (_utc(28, 21), D(2026, 12, 28))])
def test_e1_the_last_session_the_calendar_has_closed(now, want):
    assert ep.last_close_due(now) == want


def test_e1_the_session_before_a_day():
    before = ep.session_before
    assert before(D(2026, 12, 21)) == D(2026, 12, 18) and before(D(2026, 12, 22)) == D(2026, 12, 21) and before(D(2026, 12, 20)) == D(2026, 12, 18)
    assert before(D(2026, 12, 28)) == D(2026, 12, 24) and before(D(2026, 11, 27)) == D(2026, 11, 25) and before(None) is None      # a holiday is no session


# ---------------------------------------------------------------- E2
def _res(action="HOLD", bars_to=D(2026, 12, 21), ok=True, **more):
    return dict({"ok": ok, "action": action, "bars_to": bars_to, "why": ["first", "sell half"], "stop": 91.0, "prev_stop": 88.0, "target": 109.0,
                 "record_stop": 88.0, "tighten": ["negative news"], "state_pause": True, "state_floor": 85.0, "prev": {}}, **more)


CLOSE = "the close of 2026-12-22: the daily bars end on 2026-12-21"


def test_e2_what_a_calculation_lacked():
    due, gaps = D(2026, 12, 22), ep.evidence_gaps
    assert gaps(_res(), due, None, "") == [("close", CLOSE)]
    assert gaps(_res(), None, due, "") == [("close", CLOSE + ", and this page had already recorded a later close")]
    assert [k for k, _ in gaps(_res(), due, D(2026, 12, 18), "x", "y")] == ["close"]         # the close first: without it the states say nothing
    assert gaps(_res(bars_to=due), due, due, "") == gaps(_res(), None, None, "") == gaps(_res(), None, D(2026, 12, 21), "") == []
    assert gaps(_res(bars_to=due), due, due, "not read", "y") == [("state", "the US market's state for the close of 2026-12-22 (not read)")]
    assert gaps(_res(bars_to=due), due, due, "", "the state before") == [("entry", "the state before")]
    inside = gaps(_res(bars_to=due), due, due, "x", "y", None, [D(2026, 12, 17), D(2026, 12, 18)])           # J1: a later bar does not stand in for it
    assert inside == [("close", "the close of 2026-12-18 and 1 earlier: the daily bars carry no complete bar for that session")]
    assert [k for k, _ in gaps(_res(), due, None, "x", "y", None, [D(2026, 12, 18)])] == ["close", "close"]
    assert gaps(_res(ok=False, why=["no daily price history", "latest negative item: a; b - c"]), due, due, "x", "y") == [
        ("bars", "the daily bars this row is calculated on (no daily price history)")]
    assert gaps(_res(ok=False, why=["anything; else - here"]), None, None, "")[0][1] == "the daily bars this row is calculated on (no calculation)"
    lost = {"Date": "2026-12-23", "Bars To": "2026-12-21"}
    both = gaps(_res(), due, None, "", "", lost)
    assert [k for k, _ in both] == ["close", "record"] and gaps(_res(bars_to=due), due, due, "", "", lost)[0][0] == "record"
    assert both[1][1].startswith("the decision behind the TAKE PROFIT that this page's ledger marks as issued: the mark first stands on the row of 2026-12-23 (bars to 2026-12-21)")
    assert both[1][1].endswith("the history is inconsistent. Verify the original decision and the broker's executions before any further sale")
    for _kind, words in both + gaps(_res(ok=False), due, due, "") + gaps(_res(bars_to=due), due, due, "not read"):
        assert ";" not in words and " - " not in words                                        # the row's Why is read by them


def test_e2_the_state_that_set_the_first_stop():
    k = {"state_mode": "enforce", "state_from": D(2026, 12, 7)}
    by = {D(2026, 12, 17): WEAK, D(2026, 12, 18): CALM, D(2026, 12, 21): WEAK}
    gap = ep.entry_state_gap
    assert gap(D(2026, 12, 21), by, k) == "" and gap(D(2026, 12, 22), by, k) == "" and gap(D(2026, 12, 20), by, k) == ""
    less = {d: s for d, s in by.items() if d != D(2026, 12, 18)}
    assert gap(D(2026, 12, 21), less, k) == "the US market's state on 2026-12-18, the session before the purchase of 2026-12-21, which sets the lot's first stop"
    assert gap(D(2026, 12, 4), less, k) == "" and gap(None, less, k) == ""                     # bought before the rule's first day: it has the first stop it was given
    assert gap(D(2026, 12, 21), less, dict(k, state_mode="observe")) == gap(D(2026, 12, 21), less, dict(k, state_mode="off")) == ""
    assert gap(D(2026, 12, 21), by, k, [D(2026, 12, 17), D(2026, 12, 21)]) != "" and gap(D(2026, 12, 21), by, k, list(by)) == ""      # that day's own VIX close


def test_e2_sessions_missing_and_state_inputs():
    miss = ep.missing_sessions
    week = [D(2026, 12, 21), D(2026, 12, 23), D(2026, 12, 24), D(2026, 12, 28)]
    assert miss(week, D(2026, 12, 21), D(2026, 12, 28)) == [D(2026, 12, 22)]                 # the 25th is closed, the weekend is no session
    assert miss(week, D(2026, 12, 23), D(2026, 12, 28)) == [] and miss([], D(2026, 12, 25), D(2026, 12, 27)) == []
    by = {d: WEAK for d in week}
    gap, end = ep.state_inputs_gap, D(2026, 12, 28)
    assert gap({}, by, end) == "its inputs are not whole: the S&P 500 fund has no close for the session of 2026-12-22"      # states handed in without their days
    year = sessions(250, end)                                                                # K1: the 250 sessions the state of that day reads, by the calendar
    assert len(year) == 250 and year[0] == D(2025, 12, 30) and year[-1] == end and D(2026, 12, 25) not in year and D(2026, 4, 3) not in year
    assert gap({"fund_days": year, "vix_days": week}, by, end) == "" and gap({"fund_days": sessions(300, end), "vix_days": week}, by, end) == ""
    assert gap({"fund_days": [d for d in year if d != D(2026, 12, 22)], "vix_days": week}, by, end) == (
        "its inputs are not whole: the S&P 500 fund has no close for the session of 2026-12-22")
    assert gap({"fund_days": year[3:], "vix_days": week}, by, end) == (                       # the answer begins three sessions late: nothing inside it is missing
        "its inputs are not whole: the S&P 500 fund has no close for the session of 2026-01-02 and 2 earlier")
    assert gap({"fund_days": week, "vix_days": week}, by, end) == "its inputs are not whole: the S&P 500 fund has no close for the session of 2026-12-22 and 245 earlier"
    assert gap({"fund_days": [], "vix_days": week}, by, end).endswith("the session of 2026-12-28 and 249 earlier")
    assert gap({"fund_days": year + [D(2026, 11, 26)], "vix_days": week}, by, end) == (
        "its inputs are not whole: the S&P 500 fund carries a close dated 2026-11-26, a day the exchange's calendar holds closed")
    assert gap({"fund_days": year, "vix_days": week[:-1]}, by, end) == "its inputs are not whole: the VIX has no close for the session of 2026-12-28"
    assert gap({}, {}, end) == "" and gap({}, by, None) == ""
    early = D(2026, 6, 1)                                                                     # 250 sessions before it reach into June 2025: the calendar starts on 1 July
    assert ep.sessions_to(early, 250) is None and len(ep.sessions_to(early, 200)) == 200
    outside = "its inputs are not whole: the 250 sessions it reads do not all lie in the exchange's calendar on this page, which runs from 2025-07-01 to 2027-12-31"
    assert gap({"fund_days": sessions(200, early), "vix_days": [early]}, {early: WEAK}, early) == outside
    after = D(2028, 1, 18)                                                                    # past the table the calendar reads a day by its weekday: the 17th is a holiday it does not know
    assert ep.sessions_to(after, 5) is None and ep.sessions_to(D(2027, 12, 31), 5)[-1] == D(2027, 12, 31)
    assert gap({"fund_days": [after], "vix_days": [after]}, {after: WEAK}, after) == outside
    assert gap({"fund_days": year, "vix_days": week, "fund_unadjusted": [D(2026, 12, 22), D(2025, 12, 29)]}, by, end) == (
        "its inputs are not whole: the S&P 500 fund carries no adjusted close for the session of 2026-12-22")      # the 29th is not among the 250
    assert gap({"fund_days": year, "vix_days": week, "fund_unadjusted": []}, by, end) == gap({"fund_days": year, "vix_days": week}, by, end) == ""
    assert gap({"fund_days": year, "vix_days": week, "fund_unadjusted": None}, by, end) == (      # L1: a series that is missing whole establishes no factor
        "its inputs are not whole: the S&P 500 fund's answer carries no adjusted close at all")
    first, k = ep.entry_state_gap, {"state_mode": "enforce", "state_from": D(2026, 12, 7)}
    said = "the US market's state on 2026-12-24, the session before the purchase of 2026-12-28, which sets the lot's first stop"
    assert first(end, by, k, week, sessions(252, end)) == "" and first(end, by, k, week) == ""
    assert first(end, by, k, week, year) == said + " (its inputs are not whole: the S&P 500 fund has no close for the session of 2025-12-29)"
    assert first(end, by, k, week[:2], sessions(252, end)) == said and first(D(2026, 12, 4), by, k, week, []) == ""
    assert first(end, by, k, week, sessions(252, end), [D(2026, 12, 28)]) == ""               # the purchase day's own close is not read by the state before it
    assert first(end, by, k, week, sessions(252, end), [D(2026, 12, 24)]) == said + " (its inputs are not whole: the S&P 500 fund carries no adjusted close for the session of 2026-12-24)"
    assert first(end, by, k, week, sessions(252, end), None) == said + " (its inputs are not whole: the S&P 500 fund's answer carries no adjusted close at all)"


def _row(lot="A", tp="no", action="HOLD", date="2026-12-22", to="2026-12-21", sym="QQA.US"):
    return {"Symbol": sym, "Lot": lot, "TP1 Reached": tp, "Action": action, "Date": date, "Bars To": to}


def test_e2_a_take_profit_mark_whose_row_is_gone():
    lost = ep.unrecorded_take_profit
    night = [_row(), _row(tp="yes", action="RAISE STOP", date="2026-12-23")]
    assert lost(night, "QQA.US") == night[1] and lost(night, "qqa.us") == night[1] and lost(night, "QQB.US") == {} and lost([], "QQA.US") == {}
    assert lost([_row(), _row(tp="yes", action="TAKE PROFIT"), _row(tp="yes"), _row(tp="yes", action="RAISE STOP")], "QQA.US") == {}      # issued, then carried by every row after
    assert lost([_row(), _row(tp="yes", action="TAKE PROFIT"), _row("B", tp="yes"), _row("C", tp="yes")], "QQA.US") == {}                  # under whichever lot key
    assert lost([_row(tp="yes"), _row(tp="yes", action="RAISE STOP")], "QQA.US")["Action"] == "HOLD"   # the first row of all has it: unexplained, so not settled (ChatGPT, answer 3)
    assert lost([_row(), _row(tp="yes", action="SELL"), _row(tp="yes")], "QQA.US")["Action"] == "SELL"   # a sale is the issuance of a sale, not of the half
    assert lost(night + [_row("B", tp="yes"), _row("C", tp="yes")], "QQA.US") == night[1]            # J4: a changed lot key does not end it
    assert lost(night + [_row("B"), _row("B", tp="yes", action="TAKE PROFIT"), _row("B", tp="yes")], "QQA.US") == {}      # a later run of its own, issued in the ledger
    assert lost([_row(sym="QQB.US"), _row(tp="yes", sym="QQB.US")], "QQA.US") == {}
    held = lost(night, "QQA.US", [D(2026, 11, 2)])
    assert held == night[1] and lost(night, "QQA.US", [D(2026, 12, 23)]) == night[1]                 # shares held when the record was written
    assert lost(night, "QQA.US", [D(2026, 12, 24), D(2026, 12, 28)]) == {}                           # all bought after it ended: another position
    assert lost(night, "QQA.US", [D(2026, 11, 2), D(2026, 12, 28)]) == night[1] and lost(night, "QQA.US", []) == night[1]


# ---------------------------------------------------------------- E3
def test_e3_check_the_stop_of_record_and_nothing_else():
    for action in ("HOLD", "RAISE STOP", "TAKE PROFIT", "REVIEW", "SELL"):
        for prev in ({"Action": action, "Bars To": "2026-12-21", "Target": "108.5"}, {"Action": "SELL", "Bars To": "2026-12-21", "Target": "108.5"}):
            r = _res(action, prev=prev)                                                        # whatever this run found and whatever the ledger holds
            ep.no_action(r, [("close", CLOSE)], "on")
            assert (r["action"], r["stop"], r["prev_stop"], r["target"], r["tighten"], r["not_read"]) == ("CHECK", 88.0, 88.0, 108.5, [], True)
            assert r["why"] == ["NOT READ - %s - no action is given until then and the stop of record stands" % CLOSE]
            assert "state_pause" not in r and "state_floor" not in r and r["calculated"] == {"action": action, "stop": 91.0, "target": 109.0}
    r = _res("HOLD", record_stop=None)                                                         # a lot the ledger never held: no stop is made up (H7)
    ep.no_action(r, [("close", "the close of X"), ("record", "the record")], "on")
    assert (r["action"], r["stop"], r["prev_stop"], r["target"]) == ("CHECK", None, None, None)
    assert r["why"] == ["NOT READ - the close of X, and the record - no action is given until then and no stop is shown, since the ledger holds none for this lot"]


def test_e3_observe_writes_the_words_in_front_and_changes_nothing():
    r, before = _res("RAISE STOP"), _res("RAISE STOP")
    ep.no_action(r, [("close", "the close of X")], "observe")
    assert r["why"][0] == "[observe] NOT READ - the close of X - the row would give no action and show only the stop of record"
    assert r["why"][1:] == before["why"] and r["evidence_gap"] == "the close of X" and "not_read" not in r
    assert {k: v for k, v in r.items() if k not in ("why", "evidence_gap")} == {k: v for k, v in before.items() if k != "why"}


# ---------------------------------------------------------------- the runs
NOW = dt.datetime(2026, 11, 11, 4, 30, tzinfo=UTC)                                        # 07:30 Riyadh; the session of 10 Nov has closed
N = 51                                                                                    # weekdays from 1 Sep to 10 Nov
RISE = [100.0] * (N - 2) + [104.0, 110.0]
PORT = [["Symbol", "Name", "Asset Class", "Current Price", "Forecast Price (1M)", "Forecast Reliability Score"], ["QQA.US", "Invented", "Equity", 110, "", ""]]
PLAN = [["Plan Date", "Kind", "Symbol", "Entry", "Qty", "Stop", "Status", "Ccy"]]
HEAD = ["Symbol", "Name", "Ccy", "Status", "Buy Date", "Buy Price", "Shares"]
STATE_TO_9 = "the US market's state for the close of 2026-11-10 (read to 2026-11-09, the session of 2026-11-10 has closed)"
STANDS = " - no action is given until then and the stop of record stands"
ISSUED = ("what became of the TAKE PROFIT this page issued on the close of 2026-11-10: it was issued on %d share(s) and the position now holds %d, "
          "and this page does not read the broker's executions. Verify what was sold before any further sale")
NO_STOP = " - no action is given until then and no stop is shown, since the ledger holds none for this lot"


def lots(*more, bought=N - 3, n=N, shares="240"):
    return [HEAD, ["QQA.US", "Invented", "USD", "Active", days(n)[bought].isoformat(), "100", shares], *more]


def buy(day, price, shares):
    return ["QQA.US", "Invented", "USD", "Active", day.isoformat(), str(price), str(shares)]


BARE = "no adjusted close at all"


def chart(sym, closes, lost=(), adj=None, live=None, empty=False, on=None):
    """The provider's daily chart: `lost` = the bars that carry no close (as on 23 Dec); `adj` = adjusted closes (a None among them: that bar
    has none) - the closes themselves without it, as the provider answers for a share that paid nothing - or BARE: the answer has no
    adjusted closes; `empty` = no result at all; `on` = the days of the bars (the weekdays from 1 Sep 2026 without it)."""
    adj = None if adj == BARE else list(closes) if adj is None else adj
    bars = mk(closes, 0.015)
    if on is not None:
        assert len(on) == len(closes)
        bars = [(d,) + b[1:] for d, b in zip(on, bars)]
    q = {"open": [b[1] for b in bars], "high": [b[2] for b in bars], "low": [b[3] for b in bars], "close": [b[4] for b in bars]}
    for i in lost:
        q["close"][i] = None
    stamps = [int(dt.datetime(b[0].year, b[0].month, b[0].day, 14, 30, tzinfo=UTC).timestamp()) for b in bars]
    meta = {"symbol": sym, "gmtoffset": -18000, "regularMarketPrice": closes[-1] if live is None else live, "regularMarketTime": stamps[-1] + 23400}
    ind = dict({"quote": [q]}, **({"adjclose": [{"adjclose": list(adj)}]} if adj is not None else {}))
    return {"chart": {"result": [] if empty else [{"meta": meta, "timestamp": stamps, "indicators": ind}]}}


def sessions(n, end):
    """The `n` sessions of the exchange's calendar that end on `end`."""
    return ep.sessions_to(end, n)


def market(end, fund=None, fear=None, n=300, lost=None):
    """The S&P 500 fund and the VIX on the `n` sessions that end on `end`: flat at 100 and at 20 but for the closes given for the last days.
    `lost` = (name, day): that series has no close on that day."""
    on = sessions(n, end)
    f, v = [100.0] * (n - len(fund or [])) + list(fund or []), [20.0] * (n - len(fear or [])) + list(fear or [])
    gone = {name: (on.index(day),) for name, day in ([lost] if lost else [])}
    return {"SPY": chart("SPY", f, gone.get("SPY", ()), on=on), "VIX": chart("^VIX", v, gone.get("VIX", ()), on=on)}


def serve(**charts):
    """An opener for the charts given by name (QQA, SPY, VIX); any other symbol is not found."""
    def opener(req, _timeout):
        name = req.full_url.split("/chart/")[1].split("?")[0].replace("%5E", "")
        if name not in charts:
            e = Exception("404")
            e.code = 404
            raise e
        return Resp(json.dumps(charts[name]).encode())
    return opener


def served(closes=RISE, last="whole", live=None):
    """The provider's answer for QQA: `whole`; `lost` (the last bar has no close); `empty` (no result at all)."""
    return serve(QQA=chart("QQA", closes, (len(closes) - 1,) if last == "lost" else (), None, live, last == "empty"))


def book(rows=None):
    return Book({"_Portfolio_CostBasis": Sheet(rows or lots()), "My_Portfolio": Sheet(PORT), "_Daily_Plan": Sheet(PLAN)})


def run(b, opener, now=NOW, states=None, capture=None):
    assert ep.run(False, False, book=b, now=now, opener=opener, mailer=lambda *a: None, states=states, capture=capture) == 0
    rows = b.tabs["Exit_Plan"].values
    top = [i for i, r in enumerate(rows) if re.match(r"^HOLDINGS \(\d+\)", str(r[0]))][0]
    return rows[3][0], dict(zip(rows[top + 1], rows[top + 2]))


def ledger(b):
    return [dict(zip(ep.LEDGER_HEADERS, r)) for r in b.tabs["_Exit_Plan"].values[1:]]


def states(row, n=N, but=None):
    by = {d: dict(row) for d in days(n)}
    for day, other in (but or {}).items():
        by.pop(day)
        if other:
            by[day] = dict(other)
    return {"ok": True, "by_day": by, "last": max(by)}


def broker(now=NOW, shares=240.0, stop=88.0, avg=None):
    """The broker's capture an hour before `now`: the position, one confirmed stop on all of it, and - for a lot the ledger lacks - its average price."""
    cap = {"ok": True, "as_of": now - H, "positions": {"QQA.US": shares}, "stops": {"QQA.US": [(stop, shares)]}, "closed_today": {}}
    return dict(cap, lots={"QQA.US": {"qty": shares, "avg": avg, "ccy": "USD"}}) if avg is not None else cap


def held(row, qty=240, last=100.0, broker_stop=88.0):
    """The Exit Plan's row as the action page holds it, the broker's stop on every share."""
    return {"symbol": "QQA.US", "action": row["Action"], "qty": qty, "stop": tap.price_cell(row["Stop"]), "last": last, "broker_stop": broker_stop,
            "broker_cover": float(qty), "why": row["Why"]}


def one_verify_step(row, **more):
    """The action page on that row: it is to be verified, in one step that places, raises and sells nothing. -> the reason."""
    h = held(row, **more)
    fault = tap.row_fault(h)
    assert fault.startswith("the Exit Plan gave no action because it did not read ") and tap.exit_not_read(h)
    h["review_reason"] = fault
    steps = tap.holding_steps(h, 1.0)
    assert [s["kind"] for s in steps] == ["verify"] and steps[0]["do"] == "Verify QQA.US at IBKR before acting: %s." % fault
    assert not re.search(r"\b(raise|place|add|sell)\b", steps[0]["do"].split(": ", 1)[0], re.I)
    assert tap._holding_decision(h) == ("HOLD", "Hold. Verify at IBKR before any change: %s." % fault)
    return fault


# ---------------------------------------------------------------- E4
def test_e4_the_night_in_its_order(capsys):
    b = book()
    said, row = run(b, served())                                                          # after the close
    assert row["Action"] == "TAKE PROFIT" and "NOT READ" not in said
    first = ledger(b)
    assert len(first) == 1 and (first[0]["Action"], first[0]["Bars To"], first[0]["TP1 Reached"]) == ("TAKE PROFIT", "2026-11-10", "yes")
    stop, target = row["Stop"], "%.2f" % float(first[0]["Target"])
    said, row = run(b, served(last="empty"), NOW + 2 * H)                                 # the provider answers with nothing: 1.15.0 left the header alone
    assert row["Action"] == "CHECK" and "NOT READ: 1 holding" in said and ledger(b) == first
    assert row["Why"] == "NOT READ - the daily bars this row is calculated on (no daily price history)" + STANDS
    assert (row["Stop"], row["Was"], row["Target"], row["Last close"]) == (stop, stop, target, "")       # the page keeps the stop of record (P2)
    one_verify_step(row)
    capsys.readouterr()
    said, row = run(b, served(last="lost"), NOW + 2 * H)                                  # the last bar has lost its close
    assert row["Action"] == "CHECK" and row["Last close"] == "104.00" and "NOT READ: 1 holding" in said
    assert row["Why"] == "NOT READ - the close of 2026-11-10: the daily bars end on 2026-11-09, and this page had already recorded a later close" + STANDS
    assert (row["Stop"], row["Was"], row["Target"]) == (stop, stop, target) and ledger(b) == first
    assert "evidence (1.16.0, on): 1 of 1 holding(s) lacked what the calculation needs" in capsys.readouterr().out
    said, row = run(b, served(), NOW + 2 * H)                                             # the close is read again: its action, once it is there
    assert row["Action"] == "TAKE PROFIT" and row["Stop"] == stop and len(ledger(b)) == 1 and "NOT READ" not in said


def test_e4_a_close_that_was_never_read_gives_check_no_stop_and_writes_nothing():
    b = book()
    said, row = run(b, served(last="lost"))
    assert row["Action"] == "CHECK" and "NOT READ: 1 holding" in said and "_Exit_Plan" in b.tabs and ledger(b) == []
    assert row["Why"] == "NOT READ - the close of 2026-11-10: the daily bars end on 2026-11-09" + NO_STOP
    assert (row["Stop"], row["Was"], row["Target"]) == ("", "\u2014", "")
    assert run(b, served())[1]["Action"] == "TAKE PROFIT" and len(ledger(b)) == 1


def test_e4_a_holding_with_too_few_bars_keeps_its_row_and_its_stop():
    b = book()
    stop = run(b, served())[1]["Stop"]
    first = ledger(b)
    said, row = run(b, served(RISE[-3:]), NOW + H)
    assert row["Action"] == "CHECK" and ledger(b) == first and "NOT READ: 1 holding" in said and row["Stop"] == row["Was"] == stop
    assert row["Why"] == "NOT READ - the daily bars this row is calculated on (not enough daily bars for an ATR)" + STANDS


# ---------------------------------------------------------------- E5
def test_e5_an_enforced_state_that_was_not_read_gives_no_action(monkeypatch, capsys):
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    b = book()
    said, row = run(b, served(), states=states(CALM))
    assert row["Action"] == "RAISE STOP"                                                  # calm: no half is sold at the first target
    first, stop = ledger(b), row["Stop"]
    capsys.readouterr()
    said, row = run(b, served(), NOW + H, states(CALM, N - 1))                            # the states end a session early
    assert "evidence (1.16.0, on): the US market's state does not stand for this run - read to 2026-11-09, the session of 2026-11-10 has closed" in capsys.readouterr().out
    assert row["Action"] == "CHECK" and row["Stop"] == row["Was"] == stop and ledger(b) == first and row["Why"] == "NOT READ - " + STATE_TO_9 + STANDS
    said, row = run(b, served(), NOW + 2 * H, {"ok": False, "why": "URLError"})           # not read at all
    assert row["Action"] == "CHECK" and "(not read)" in row["Why"] and ledger(b) == first
    said, row = run(b, served(), NOW + 3 * H, states(CALM))
    assert row["Action"] == "RAISE STOP" and "NOT READ" not in said + row["Why"]
    fresh = book()                                                                        # no record at all: no half sale is made up without the state
    said, row = run(fresh, served(), states=states(CALM, N - 1))
    assert row["Action"] == "CHECK" and ledger(fresh) == [] and "sell half" not in row["Why"] and row["Stop"] == ""


def test_e5_another_market_and_a_rule_not_in_force_do_not_ask_for_the_state(monkeypatch):
    b = book()
    said, row = run(b, served(), states={"ok": False, "why": "x"})                        # TFB_EXIT_STATE is off
    assert row["Action"] == "TAKE PROFIT" and "NOT READ" not in said
    monkeypatch.setenv("TFB_EXIT_STATE", "observe")
    assert run(book(), served(), states={"ok": False, "why": "x"})[1]["Action"] == "TAKE PROFIT"


# ---------------------------------------------------------------- E6
FALL = [100.0] * (N - 2) + [90.0]                                                         # 9 Nov closes at 90, under the first stop 91


def test_e6_no_sale_is_first_given_on_an_older_close(monkeypatch):
    """Close 90 on 9 Nov under the first stop 91 in a falling shock: HOLD the day before. A day later, with the same bars, SELL 'already due'."""
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    b = book()
    said, row = run(b, served(FALL), NOW - 24 * H, states(FALLING, N - 1))
    assert row["Action"] == "HOLD" and "the state rule does not sell it" in row["Why"]
    first, stop = ledger(b), row["Stop"]
    said, row = run(b, served(FALL), NOW, states(FALLING, N - 1))                         # 10 Nov has closed and was not read
    assert row["Action"] == "CHECK" and row["Stop"] == stop and ledger(b) == first and "sale" not in row["Why"]


def test_e6_a_sale_of_an_earlier_run_is_not_given_again_without_its_evidence():
    b = book()
    assert run(b, served(FALL), NOW - 24 * H)[1]["Action"] == "SELL"
    first = ledger(b)
    said, row = run(b, served(FALL), NOW)                                                 # the next close is missing: whether that sale still stands is not known here
    assert row["Action"] == "CHECK" and ledger(b) == first and row["Why"] == "NOT READ - the close of 2026-11-10: the daily bars end on 2026-11-09" + STANDS
    assert "sell" not in one_verify_step(row, last=90.0).lower()


# ---------------------------------------------------------------- E7
def test_e7_the_stop_of_record_stands_and_nothing_is_raised(monkeypatch):
    """HOLD at 88; with the next close missing the row read CHECK at 91, the action page raised the stop, and the restored close read SELL."""
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    monkeypatch.setenv("TFB_EXIT_STATE_FROM", "2026-01-01")
    flat = [100.0] * (N - 1)
    b = book()
    said, row = run(b, served(flat), NOW - 24 * H, states(CALM, N - 1))
    assert (row["Action"], row["Stop"]) == ("HOLD", "88.00")
    first = ledger(b)
    said, row = run(b, served(flat), NOW, states(CALM, N - 1))
    assert (row["Action"], row["Stop"], row["Was"]) == ("CHECK", "88.00", "88.00") and ledger(b) == first
    assert ";" not in row["Why"] and "raise" not in row["Why"] and "half" not in row["Why"]
    assert one_verify_step(row) == "the Exit Plan gave no action because it did not read the close of 2026-11-10: the daily bars end on 2026-11-09"
    back = flat + [90.0]
    said, row = run(b, served(back), NOW, states(CALM))
    clean = run(book(), served(back), NOW, states(CALM))[1]
    assert (row["Action"], row["Stop"]) == (clean["Action"], clean["Stop"]) == ("HOLD", "88.00")


# ---------------------------------------------------------------- E8
def test_e8_a_lot_that_inherits_the_record_does_not_go_behind_it(monkeypatch):
    """TAKE PROFIT on 10 Nov; a delayed buy dated 9 Nov gives the lot a new key; the older close then sold all 245 shares."""
    monkeypatch.setenv("TFB_EXIT_LOT_CARRY", "on")
    closes = [100.0] * (N - 2) + [99.0, 110.0]
    b = book(lots(bought=N - 4))
    assert run(b, served(closes))[1]["Action"] == "TAKE PROFIT"
    first = ledger(b)
    b.tabs["_Portfolio_CostBasis"] = Sheet(lots(buy(days(N)[N - 2], 100, 5), bought=N - 4))
    said, row = run(b, served(closes, "lost"), NOW + H)
    assert row["Qty"] == "245" and row["Action"] == "CHECK" and "had already recorded a later close" in row["Why"] and ledger(b) == first
    assert row["Stop"] == "%.2f" % float(first[0]["Stop"])


# ---------------------------------------------------------------- E9
def test_e9_observe_and_off(monkeypatch):
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "off")
    b = book()
    run(b, served())
    said, off = run(b, served(last="lost"), NOW + H)                                      # 1.15.0: the older close's action, and the row replaced
    assert off["Action"] not in ("CHECK", "TAKE PROFIT") and "NOT READ" not in said + off["Why"] and ledger(b)[0]["Bars To"] == "2026-11-09"
    said, gone = run(b, served(last="empty"), NOW + 2 * H)                                # and the day emptied
    assert gone["Action"] == "CHECK" and gone["Why"] == "no daily price history" and gone["Stop"] == "" and ledger(b) == []
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "observe")
    b = book()
    run(b, served())
    said, seen = run(b, served(last="lost"), NOW + H)
    assert seen["Action"] == off["Action"] and seen["Stop"] == off["Stop"] and "NOT READ: 1 holding (observe)" in said
    assert seen["Why"].startswith("[observe] NOT READ - the close of 2026-11-10: the daily bars end on 2026-11-09")
    assert tap.row_fault(held(seen)) == "" and not tap.exit_not_read(held(seen))


# ---------------------------------------------------------------- E10
def test_e10_the_action_page_verifies_and_asks_for_no_step_on_the_stop():
    why = "NOT READ - " + CLOSE + STANDS
    h = {"symbol": "KD1.US", "action": "CHECK", "qty": 10, "stop": 90.0, "last": 100.0, "broker_stop": 80.0, "broker_cover": 10.0, "why": why}
    fault = tap.row_fault(h)
    assert fault == "the Exit Plan gave no action because it did not read " + CLOSE and tap.exit_not_read(h) == CLOSE
    assert tap._holding_decision(dict(h, review_reason=fault)) == ("HOLD", "Hold. Verify at IBKR before any change: %s." % fault)
    steps = tap.holding_steps(dict(h, review_reason=fault), 1.0)                          # the broker's stop is 11 % under the record: still no raise
    assert [s["kind"] for s in steps] == ["verify"] and steps[0]["do"] == "Verify KD1.US at IBKR before acting: %s." % fault
    assert tap.row_fault(dict(h, why="no daily price history")) == "" and tap.row_fault(dict(h, action="HOLD")) == "" and tap.row_fault(dict(h, action="SELL")) == ""
    assert tap.row_fault(dict(h, why="[observe] " + why)) == "" and tap.EXIT_NOT_READ == ep.EVIDENCE


def test_e10_the_sentence_is_found_wherever_it_stands():
    """H4: a provisional row's note stood before it, the page missed it and asked for a raise."""
    said = "NOT READ - the US market's state for the close of 2026-12-22 (not read)" + NO_STOP
    note = "PROVISIONAL - held at the broker (capture of 2026-12-23 07:30 Riyadh) and not yet in the portfolio ledger: entry is the broker's average price; record the buy in the ledger"
    want = "the US market's state for the close of 2026-12-22 (not read)"
    for why in (said, said + "; " + note, note + "; " + said, note + "; " + said + "; stop check NO STOP: no sell stop is working - at IBKR; x"):
        assert tap.exit_not_read({"action": "CHECK", "why": why}) == want, why
    two = "NOT READ - " + CLOSE + ", and the decision behind it - with a dash. Verify it before any further sale" + STANDS
    assert tap.exit_not_read({"action": "CHECK", "why": two}) == CLOSE + ", and the decision behind it - with a dash. Verify it before any further sale"
    for why in (note, "the row was NOT READ - today", "x; [observe] " + said, ""):
        assert tap.exit_not_read({"action": "CHECK", "why": why}) == "", why
    assert tap.exit_not_read({"action": "HOLD", "why": said}) == ""


def test_e10_through_the_page_builder():
    from tests.test_tap_v1130_keep_decision import _build, _held
    why = "NOT READ - the US market's state for the close of 2026-12-22 (not read)" + STANDS
    used, fresh = {"used": True, "why": "", "cash": 0.0}, {"Exit_Plan": 0.7, "Daily_Plan": 0.3}
    h = _build(fresh, used, True, [_held(action="CHECK", why=why, at_broker=True, broker_qty=10)])
    assert h["review_reason"] == "the Exit Plan gave no action because it did not read the US market's state for the close of 2026-12-22 (not read)"
    assert h["exit_not_read"] is True and h["stop_word"] == ""
    calm = _build(fresh, used, True, [_held(action="HOLD", why=why, at_broker=True, broker_qty=10)])
    assert "review_reason" not in calm and calm["exit_not_read"] is False


def test_e10_the_receipt_holds_no_stop_against_a_level_that_is_not_todays():
    """H7: the receipt's protection reported a raise pending against a figure the Exit Plan had not calculated."""
    from tests.test_decision_receipt import holding, why, words
    from scripts import decision_receipt as R
    low = {"stops": {"QQH.US": [[8.9, 10.0]]}}
    assert words(capture=low)["protection"] == "BLOCK" and "STOP_RAISE_PENDING" in why("protection", capture=low)
    unread = [holding(exit_not_read=True)]
    assert words(holdings=unread, capture=low)["protection"] == words(holdings=unread)["protection"] == "UNKNOWN"
    assert why("protection", holdings=unread, capture=low) == "1 stop(s) could not be read or confirmed"
    assert words(holdings=unread, capture={"stops": {}})["protection"] == "BLOCK"            # a share without any stop is said whatever the row reads
    assert words(holdings=[holding(qty=4.0), holding(qty=6.0, exit_not_read=True)], capture=low)["protection"] == "UNKNOWN"     # one lot of the security
    assert R.securities_of({"holdings": unread})["QQH.US"]["not_read"] is True and R.securities_of({"holdings": [holding()]})["QQH.US"]["not_read"] is False
    assert "exit_not_read" in R.HOLDING


# ---------------------------------------------------------------- H1
def test_h1_a_take_profit_is_not_given_again_on_half_the_shares(monkeypatch):
    """ChatGPT P1-1: TAKE PROFIT on 240 shares; later 120 shares and the latest state missing: 'sell another 60', control OK."""
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    monkeypatch.setenv("TFB_EXIT_STOP_CHECK", "on")
    b = book()
    assert run(b, served(), states=states(WEAK), capture=broker())[1]["Action"] == "TAKE PROFIT"
    first = ledger(b)
    b.tabs["_Portfolio_CostBasis"] = Sheet(lots(shares="120"))
    said, row = run(b, served(), NOW + H, states(WEAK, N - 1), broker(NOW + H, 120.0, 100.30))
    assert (row["Qty"], row["Action"], row["Stop check"]) == ("120", "CHECK", "") and ledger(b) == first
    assert row["Why"] == "NOT READ - " + STATE_TO_9 + ", and " + ISSUED % (240, 120) + STANDS
    one_verify_step(row, qty=120, broker_stop=100.30)
    said, row = run(b, served(), NOW + 2 * H, states(WEAK), broker(NOW + 2 * H, 120.0, 100.30))      # K3: the state is read again, on the same close
    assert (row["Qty"], row["Action"], row["Stop"], row["Stop check"]) == ("120", "CHECK", "100.30", "") and ledger(b) == first
    assert row["Why"] == "NOT READ - " + ISSUED % (240, 120) + STANDS and "sell half" not in row["Why"]
    fault = one_verify_step(row, qty=120, broker_stop=100.30)
    assert "it was issued on 240 share(s) and the position now holds 120" in fault
    b.tabs["_Portfolio_CostBasis"] = Sheet(lots())                                                    # the 240 shares again: the same instruction, once more
    said, row = run(b, served(), NOW + 3 * H, states(WEAK), broker(NOW + 3 * H))
    assert (row["Qty"], row["Action"]) == ("240", "TAKE PROFIT") and "NOT READ" not in said and len(ledger(b)) == 1


def test_h1_a_sale_is_not_given_again_on_more_shares(monkeypatch):
    """ChatGPT P1-1: SELL on 240 shares at the 9 Nov close; a delayed purchase of five shares dated 9 Nov, the 10 Nov close missing: 'sell all 245'."""
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    monkeypatch.setenv("TFB_EXIT_LOT_CARRY", "on")
    b = book()
    assert run(b, served(FALL), NOW - 24 * H, states(WEAK, N - 1))[1]["Action"] == "SELL"
    first = ledger(b)
    b.tabs["_Portfolio_CostBasis"] = Sheet(lots(buy(days(N)[N - 2], 100, 5)))
    said, row = run(b, served(FALL), NOW, states(WEAK, N - 1))
    assert (row["Qty"], row["Action"], row["Stop"]) == ("245", "CHECK", "91.00") and ledger(b) == first
    one_verify_step(row, qty=245, last=90.0)


# ---------------------------------------------------------------- H2
def test_h2_a_sale_is_not_kept_when_the_close_it_was_issued_on_reads_otherwise(monkeypatch):
    """ChatGPT P1-2: the same date, another closing price. 90 -> SELL; then 101 with the state a session short: the SELL was kept."""
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    b = book()
    assert run(b, served([100.0] * 50 + [90.0]), states=states(WEAK))[1]["Action"] == "SELL"
    first = ledger(b)
    said, row = run(b, served([100.0] * 50 + [101.0]), NOW + H, states(WEAK, N - 1))
    assert row["Action"] == "CHECK" and row["Last close"] == "101.00" and ledger(b) == first
    said, row = run(b, served([100.0] * 50 + [101.0]), NOW + 2 * H, states(WEAK))
    assert row["Action"] == "HOLD" and "NOT READ" not in said


# ---------------------------------------------------------------- H3
def test_h3_the_state_before_the_purchase_is_that_sessions_own(monkeypatch):
    """ChatGPT P1-3: bought 21 Dec in a calm market (first stop 88). With 18 Dec alone missing the first stop read 91, the row SELL, and
    the ledger kept 91 after the state came back."""
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")                                       # TFB_EXIT_STATE_FROM is the workflow's default, 7 Dec
    m, now, closes, fri = 81, _utc(23, 4, 31), [100.0] * 80 + [90.0], D(2026, 12, 18)
    assert days(m)[-2:] == [D(2026, 12, 21), D(2026, 12, 22)]
    b = book(lots(bought=m - 2, n=m))
    said, row = run(b, served(closes), now, states(WEAK, m, {fri: CALM}))
    assert (row["Action"], row["Stop"]) == ("HOLD", "88.00")
    first = ledger(b)
    said, row = run(b, served(closes), now + H, states(WEAK, m, {fri: None}))             # the latest state is there; the lot's own is not
    assert (row["Action"], row["Stop"], row["Was"]) == ("CHECK", "88.00", "88.00") and ledger(b) == first
    assert row["Why"] == ("NOT READ - the US market's state for the close of 2026-12-22 (its inputs are not whole: the S&P 500 fund has no close for the session of "
                          "2026-12-18)" + STANDS)
    said, row = run(b, served(closes), now + 2 * H, states(WEAK, m, {fri: CALM}))
    assert (row["Action"], row["Stop"]) == ("HOLD", "88.00") and ledger(b)[0]["Stop"] == 88.0
    fresh = book(lots(bought=m - 2, n=m))                                                 # and it is never the first word on the lot
    said, row = run(fresh, served(closes), now, states(WEAK, m, {fri: None}))
    assert (row["Action"], row["Stop"]) == ("CHECK", "") and ledger(fresh) == []
    from_dec7 = {"ok": True, "by_day": {d: dict(WEAK) for d in days(m) if d >= D(2026, 12, 7)}, "last": days(m)[-1]}      # the states read do not reach back to 4 Dec
    late = book(lots(bought=m - 12, n=m))                                                 # bought 7 Dec: its own session before is asked for
    assert days(m)[m - 12] == D(2026, 12, 7)
    said, row = run(late, served([100.0] * 81), now, from_dec7)
    assert row["Action"] == "CHECK" and row["Why"] == "NOT READ - the US market's state on 2026-12-04, the session before the purchase of 2026-12-07, which sets the lot's first stop" + NO_STOP
    old = book(lots(bought=m - 14, n=m))                                                  # bought 3 Dec, before the rule's first day: nothing is asked for
    assert days(m)[m - 14] == D(2026, 12, 3) and run(old, served([100.0] * 81), now, from_dec7)[1]["Action"] == "HOLD"


# ---------------------------------------------------------------- H4
@pytest.mark.parametrize("last,to", [("lost", N), ("whole", N - 1)])
def test_h4_a_position_only_the_broker_knows_is_verified_too(monkeypatch, last, to):
    """ChatGPT P1-4: 240 shares at the broker and not in the ledger, a confirmed stop at 88 on all of them. The row read CHECK, its Why opened with
    the provisional note, and the action page asked to raise the stop to 90.45 (the close missing) or 89.46 (the state missing), control OK."""
    for name, word in (("TFB_EXIT_STATE", "enforce"), ("TFB_EXIT_STOP_CHECK", "on"), ("TFB_EXIT_CAPTURE_LOTS", "on")):
        monkeypatch.setenv(name, word)
    b = book([HEAD])
    said, row = run(b, served(last=last), states=states(WEAK, to), capture=broker(avg=100.0))
    assert (row["Qty"], row["Action"], row["Stop"], row["Was"], row["Target"], row["Stop check"]) == ("240", "CHECK", "", "\u2014", "", "")
    assert row["Why"].startswith("NOT READ - ") and "; PROVISIONAL - held at the broker" in row["Why"] and ledger(b) == []
    assert "the initial stop" not in row["Why"] and "first target" not in row["Why"] and "NOT READ: 1 holding" in said
    one_verify_step(row)
    said, row = run(book([HEAD]), served(), states=states(WEAK), capture=broker(avg=100.0))      # read whole: the provisional row of 1.15.0
    assert row["Action"] == "HOLD" and row["Why"].startswith("PROVISIONAL - ") and row["Stop"] == "89.46"


# ---------------------------------------------------------------- H5
def test_h5_a_hold_is_not_kept_without_the_rule_that_held_it(monkeypatch):
    """ChatGPT P1-5: the close 90 is under the first stop 91 in a falling shock; the state rule holds it down to 85, where the broker's stop is.
    With the state a session short the HOLD stayed, its rule did not: BROKER LOOSER, 'raise to 91'."""
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    monkeypatch.setenv("TFB_EXIT_STOP_CHECK", "on")
    closes, now = [100.0] * 50 + [90.0], NOW + 12 * H                                     # during the session of 11 Nov
    b = book()
    said, row = run(b, served(closes, live=95.0), now, states(FALLING), broker(now, stop=85.0))
    assert (row["Action"], row["Stop check"]) == ("HOLD", "ALIGNED")
    first = ledger(b)
    said, row = run(b, served(closes, live=95.0), now + H, states(FALLING, N - 1), broker(now + H, stop=85.0))
    assert (row["Action"], row["Stop"], row["Stop check"]) == ("CHECK", "91.00", "") and "stop check" not in row["Why"] and ledger(b) == first
    one_verify_step(row, last=90.0, broker_stop=85.0)
    said, row = run(b, served(closes, live=95.0), now + 2 * H, states(FALLING), broker(now + 2 * H, stop=85.0))
    assert (row["Action"], row["Stop check"]) == ("HOLD", "ALIGNED")


def test_h5_what_the_broker_holds_is_still_said_on_such_a_row(monkeypatch):
    """The words that need no level stay: no stop at all, or a position the broker has closed."""
    monkeypatch.setenv("TFB_EXIT_STOP_CHECK", "on")
    b = book()
    run(b, served(), capture=broker())
    bare = dict(broker(NOW + H), stops={})
    said, row = run(b, served(last="lost"), NOW + H, capture=bare)
    assert (row["Action"], row["Stop check"]) == ("CHECK", "NO STOP") and row["Why"].startswith("NOT READ - ") and "; stop check NO STOP: no sell stop is working" in row["Why"]
    one_verify_step(row)
    sold = dict(broker(NOW + H), positions={}, stops={}, closed_today={"QQA.US": True})
    assert run(b, served(last="lost"), NOW + H, capture=sold)[1]["Stop check"] == "SOLD AT BROKER"
    assert set(ep.LEVEL_FREE) < set(ep.STOP_CHECK_WORDS) and not {"ALIGNED", "BROKER LOOSER", "BROKER TIGHTER", "CONFLICT", "SHARES DIFFER"} & set(ep.LEVEL_FREE)


# ---------------------------------------------------------------- H6
def test_h6_the_days_rows_stay_one_a_symbol_and_the_carried_stop_is_not_lowered(monkeypatch):
    """ChatGPT P1-6: three runs on one day, shares added twice. HOLD 91.00, RAISE STOP 99.90, then HOLD 91.00 again: both keys' rows of the
    day had stayed, and the predecessor was chosen by its date alone."""
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    monkeypatch.setenv("TFB_EXIT_LOT_CARRY", "on")
    closes, nov9 = [100.0] * 50 + [108.65], days(N)[N - 2]
    b = book()
    assert (lambda r: (r["Action"], r["Stop"]))(run(b, served(closes), states=states(CALM))[1]) == ("HOLD", "91.00")
    b.tabs["_Portfolio_CostBasis"] = Sheet(lots(buy(nov9, 99, 160)))
    assert (lambda r: (r["Action"], r["Stop"]))(run(b, served(closes), NOW + H, states(CALM))[1]) == ("RAISE STOP", "99.90")
    assert [r["Lot"] for r in ledger(b)] == ["QQA.US|2026-11-09|99.6000"]                 # the day's row of the symbol is replaced, as in 1.15.0
    b.tabs["_Portfolio_CostBasis"] = Sheet(lots(buy(nov9, 99, 160), buy(nov9, 101, 100)))
    said, row = run(b, served(closes), NOW + 2 * H, states(CALM))
    assert (row["Qty"], row["Action"], row["Stop"]) == ("500", "HOLD", "99.90") and [r["Stop"] for r in ledger(b)] == [99.8988]
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "off")
    assert run(b, served(closes), NOW + 3 * H, states(CALM))[1]["Stop"] == "99.90"        # and the same with the rule off


def test_h6_a_symbol_that_was_not_read_keeps_its_row_beside_one_that_was():
    two = [HEAD, lots()[1], ["QQB.US", "Invented", "USD", "Active", days(N)[N - 3].isoformat(), "100", "10"]]
    port = PORT + [["QQB.US", "Invented", "Equity", 110, "", ""]]
    b = Book({"_Portfolio_CostBasis": Sheet(two), "My_Portfolio": Sheet(port), "_Daily_Plan": Sheet(PLAN)})

    def both(last):
        one, other = served(), served(last=last)

        def opener(req, timeout):
            if "/chart/QQB?" in req.full_url:
                req.full_url = req.full_url.replace("/chart/QQB?", "/chart/QQA?")
                return other(req, timeout)
            return one(req, timeout)
        return opener
    assert ep.run(False, False, book=b, now=NOW, opener=both("whole"), mailer=lambda *a: None) == 0
    first = ledger(b)
    assert [r["Symbol"] for r in first] == ["QQA.US", "QQB.US"]
    assert ep.run(False, False, book=b, now=NOW + H, opener=both("lost"), mailer=lambda *a: None) == 0
    after = ledger(b)
    assert sorted(r["Symbol"] for r in after) == ["QQA.US", "QQB.US"] and [r for r in after if r["Symbol"] == "QQB.US"] == [first[1]]
    assert [r["Run At (Riyadh)"] for r in after if r["Symbol"] == "QQA.US"] != [first[0]["Run At (Riyadh)"]]     # the one that was read is written again


def test_h6_the_predecessor_is_the_row_published_last():
    def row(lot, day, stop):
        return {"Date": day, "Symbol": "QQA.US", "Lot": lot, "Stop": stop, "Basis": 1.0, "TP1 Reached": "no", "Action": "HOLD", "Bars To": "2026-11-10", "Target": 109}
    k1, k2, k3 = "QQA.US|2026-11-06|100.0000", "QQA.US|2026-11-09|99.6000", "QQA.US|2026-11-09|99.8800"
    held_days, today = [D(2026, 11, 6), D(2026, 11, 9)], D(2026, 11, 11)
    tie = [row(k1, "2026-11-10", 91.0), row(k1, "2026-11-11", 91.0), row(k2, "2026-11-11", 99.8988)]
    assert (lambda key, prev: (key, prev["Stop"]))(*ep.carried_row(tie, "QQA.US", k3, today, D(2026, 11, 10), held_days)) == (k2, 99.8988)
    assert ep.carried_row(tie[:2], "QQA.US", k3, today, D(2026, 11, 10), held_days)[0] == k1
    assert ep.carried_row(tie, "QQA.US", k2, today, D(2026, 11, 10), held_days) == ("", {})     # a lot with rows of its own carries nothing


# ---------------------------------------------------------------- H7
def test_h7_no_calculated_stop_stands_in_for_a_record(monkeypatch):
    """ChatGPT P1-7: a lot the ledger never held, the state a session short, the broker's stop at 91. The row said 'the rule's first stop is
    shown' and showed the trailing stop 100.30 as Stop and as Was, BROKER LOOSER."""
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    monkeypatch.setenv("TFB_EXIT_STOP_CHECK", "on")
    b = book()
    said, row = run(b, served(), states=states(WEAK, N - 1), capture=broker(stop=91.0))
    assert (row["Action"], row["Stop"], row["Was"], row["Target"], row["Stop check"]) == ("CHECK", "", "\u2014", "", "") and ledger(b) == []
    assert row["Why"] == "NOT READ - " + STATE_TO_9 + NO_STOP and "100.30" not in row["Why"] and "91.00" not in row["Why"]
    one_verify_step(row, broker_stop=91.0)
    assert tap.price_cell(row["Stop"]) is None


# ---------------------------------------------------------------- H8
def test_h8_a_take_profit_whose_row_is_gone_stays_to_be_verified(monkeypatch):
    """The night of 23 Dec as 1.15.0 wrote it: TAKE PROFIT on the close, then a run on the older close replaced the row with one that carries
    the mark and no TAKE PROFIT. With the close back, the page read HOLD and never said a half sale had been asked for."""
    b = book()
    assert run(b, served(RISE[:-1]), NOW - 24 * H)[1]["Action"] == "HOLD"
    assert run(b, served())[1]["Action"] == "TAKE PROFIT"
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "off")
    assert run(b, served(last="lost"), NOW + H)[1]["Action"] == "HOLD"
    night = ledger(b)
    assert [(r["Action"], r["TP1 Reached"], r["Bars To"]) for r in night] == [("HOLD", "no", "2026-11-09"), ("HOLD", "yes", "2026-11-09")]
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "on")
    gone = ("the decision behind the TAKE PROFIT that this page's ledger marks as issued: the mark first stands on the row of 2026-11-11 (bars to 2026-11-09), "
            "which is not a TAKE PROFIT row, so the row that issued it is not in the ledger and the history is inconsistent. Verify the original decision and the "
            "broker's executions before any further sale")
    for closes, now in ((RISE, NOW + 2 * H), (RISE + [111.0], NOW + 26 * H), (RISE + [111.0, 80.0], NOW + 50 * H)):      # the close back, a day on, a fall under the stop
        said, row = run(b, served(closes), now)
        assert (row["Action"], row["Stop"], row["Was"]) == ("CHECK", "100.30", "100.30") and row["Why"] == "NOT READ - " + gone + STANDS and ledger(b) == night
        assert one_verify_step(row, last=closes[-1]) == "the Exit Plan gave no action because it did not read " + gone
    said, row = run(b, served(last="lost"), NOW + 3 * H)                                  # and beside a close that is missing, both are said
    assert row["Why"] == "NOT READ - the close of 2026-11-10: the daily bars end on 2026-11-09, and " + gone + STANDS
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "observe")
    said, row = run(b, served(), NOW + 4 * H)
    assert row["Action"] != "CHECK" and row["Why"].startswith("[observe] NOT READ - the decision behind the TAKE PROFIT")


# ---------------------------------------------------------------- J1
D23, D24 = _utc(23, 4, 31), _utc(24, 4, 31)
M = 82                                                                                    # weekdays from 1 Sep to 23 Dec


def test_j1_a_later_bar_does_not_stand_in_for_a_close_that_is_missing(monkeypatch):
    """ChatGPT P1-1 on 913ae7c5: bought 21 Dec; the close of the 22nd (120) missing gives CHECK on the 23rd; with the close of the 23rd (96) read
    and the 22nd still missing the row read HOLD at 91.00. Whole, it is SELL at 108.11."""
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    closes = [100.0] * 80 + [120.0, 96.0]
    b = book(lots(bought=79, n=M))
    assert days(M)[79:] == [D(2026, 12, 21), D(2026, 12, 22), D(2026, 12, 23)]
    said, row = run(b, serve(QQA=chart("QQA", closes[:81], lost=(80,))), D23, states(WEAK, 81))
    assert row["Action"] == "CHECK" and "the daily bars end on 2026-12-21" in row["Why"]
    said, row = run(b, serve(QQA=chart("QQA", closes, lost=(80,))), D24, states(WEAK, M))
    assert (row["Action"], row["Stop"], row["Last close"]) == ("CHECK", "", "96.00") and ledger(b) == [] and "NOT READ: 1 holding" in said
    assert row["Why"] == "NOT READ - the close of 2026-12-22: the daily bars carry no complete bar for that session" + NO_STOP
    one_verify_step(row, last=96.0)
    said, row = run(b, serve(QQA=chart("QQA", closes)), D24 + H, states(WEAK, M))
    assert (row["Action"], row["Stop"]) == ("SELL", "108.11") and len(ledger(b)) == 1


def test_j1_the_sessions_a_lots_levels_read_and_no_others():
    flat = [100.0] * N                                                                    # bought 6 Nov: the 45 days before it are read too (the ATR at the entry)
    at = {d: i for i, d in enumerate(days(M))}
    said, row = run(book(), serve(QQA=chart("QQA", flat, lost=(at[D(2026, 10, 13)],))))
    assert row["Action"] == "CHECK" and row["Why"].startswith("NOT READ - the close of 2026-10-13: the daily bars carry no complete bar for that session")
    said, row = run(book(), serve(QQA=chart("QQA", flat, lost=(at[D(2026, 10, 13)], at[D(2026, 10, 14)], at[D(2026, 11, 9)]))))
    assert row["Why"].startswith("NOT READ - the close of 2026-11-09 and 2 earlier: the daily bars carry no complete bar")
    said, row = run(book(), serve(QQA=chart("QQA", flat, lost=(at[D(2026, 9, 8)],))))     # two months before the purchase: no level reads it
    assert row["Action"] == "HOLD" and "NOT READ" not in said
    b, now = book(lots(bought=at[D(2026, 12, 21)], n=M)), D24                              # Thanksgiving: the exchange was closed, a bar without a close there is no session
    said, row = run(b, serve(QQA=chart("QQA", [100.0] * M, lost=(at[D(2026, 11, 26)],))), now)
    assert row["Action"] == "HOLD" and "NOT READ" not in said


# ---------------------------------------------------------------- J2
@pytest.mark.parametrize("fund,fear,lost_in,what", [
    ([103.0, 100.0], [], ("SPY", D(2026, 12, 22)), "the S&P 500 fund has no close for the session of 2026-12-22"),
    ([], [30.0], ("VIX", D(2026, 12, 23)), "the VIX has no close for the session of 2026-12-23")])
def test_j2_a_state_dated_today_does_not_stand_on_inputs_that_are_not_whole(monkeypatch, fund, fear, lost_in, what):
    """ChatGPT P1-2, through the chart parsers: with one fund close missing inside the history, or the day's own VIX close missing, the states
    were still dated 23 Dec and the row read SELL where the whole reading holds it under the state rule."""
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    name, end = lost_in[0], D(2026, 12, 23)
    whole = dict(market(end, fund, fear), QQA=chart("QQA", [100.0] * 81 + [90.0]))
    torn = dict(market(end, fund, fear, lost=lost_in), QQA=whole["QQA"])
    b = book()
    said, row = run(b, serve(**whole), D24)
    assert row["Action"] == "HOLD" and "the state rule does not sell it" in row["Why"]
    first = ledger(b)
    said, row = run(b, serve(**torn), D24 + H)
    assert (row["Action"], row["Stop"]) == ("CHECK", "91.00") and ledger(b) == first
    assert row["Why"] == "NOT READ - the US market's state for the close of 2026-12-23 (its inputs are not whole: %s)" % what + STANDS
    said, row = run(b, serve(**whole), D24 + 2 * H)
    assert row["Action"] == "HOLD" and "NOT READ" not in said
    from scripts import market_regime as mr
    read = mr.read_states(D24, serve(**torn))
    assert read["ok"] and max(read["by_day"]) == D(2026, 12, 23) and (D(2026, 12, 22) in read["fund_days"]) is (name != "SPY")
    assert (D(2026, 12, 23) in read["vix_days"]) is (name != "VIX") and mr.__version__ == "1.1.3"


# ---------------------------------------------------------------- J3
def test_j3_an_issuance_stays_when_a_second_close_falls_on_the_same_riyadh_day(monkeypatch):
    """ChatGPT P1-3: the half day of 24 Dec closes at 18:00 UTC, 21:00 in Riyadh. TAKE PROFIT in the morning on the close of the 23rd; the
    evening run on the close of the 24th replaced the day's row, and the run after it found a mark without its TAKE PROFIT."""
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    closes = [100.0] * 81 + [110.0, 105.0]
    b = book(lots(bought=79, n=83))
    assert run(b, serve(QQA=chart("QQA", closes[:81])), _utc(23, 4, 30), states(WEAK, 81))[1]["Action"] == "HOLD"
    assert run(b, serve(QQA=chart("QQA", closes[:82])), _utc(24, 4, 30), states(WEAK, 82))[1]["Action"] == "TAKE PROFIT"
    kept = [("2026-12-23", "2026-12-22", "HOLD", "no"), ("2026-12-24", "2026-12-23", "TAKE PROFIT", "yes"), ("2026-12-24", "2026-12-24", "HOLD", "yes")]
    for when in (_utc(24, 18, 35), _utc(24, 19, 35), _utc(24, 20, 35)):
        said, row = run(b, serve(QQA=chart("QQA", closes)), when, states(WEAK, 83))
        assert row["Action"] == "HOLD" and "NOT READ" not in said + row["Why"]
        assert [(r["Date"], r["Bars To"], r["Action"], r["TP1 Reached"]) for r in ledger(b)] == kept
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "off")                                        # 1.15.0: every row of the day gives way
    run(b, serve(QQA=chart("QQA", closes)), _utc(24, 20, 45), states(WEAK, 83))
    assert [(r["Bars To"], r["Action"]) for r in ledger(b)] == [("2026-12-22", "HOLD"), ("2026-12-24", "HOLD")]


# ---------------------------------------------------------------- J4
def test_j4_a_disputed_take_profit_follows_the_position_through_a_changed_lot_key(monkeypatch):
    """ChatGPT P1-4: the night of H8 on two lots (400 shares). With the newer lot taken out, the 240 shares of 6 Nov stand under another key
    with no row of its own: the page gave TAKE PROFIT at 100.30 and wrote over the disputed row."""
    monkeypatch.setenv("TFB_EXIT_LOT_CARRY", "on")
    b = book(lots(buy(days(N)[N - 2], 99, 160)))
    assert run(b, served(RISE[:-1]), NOW - 24 * H)[1]["Action"] == "HOLD"
    assert run(b, served())[1]["Action"] == "TAKE PROFIT"
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "off")
    assert run(b, served(last="lost"), NOW + H)[1]["Action"] == "HOLD"
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "on")
    night = ledger(b)
    said, row = run(b, served(), NOW + 2 * H)
    assert (row["Qty"], row["Action"], row["Stop"]) == ("400", "CHECK", "99.90") and "the decision behind the TAKE PROFIT" in row["Why"]
    b.tabs["_Portfolio_CostBasis"] = Sheet(lots())
    said, row = run(b, served(), NOW + 3 * H)
    assert (row["Qty"], row["Action"], row["Stop"]) == ("240", "CHECK", "") and ledger(b) == night
    assert row["Why"].startswith("NOT READ - the decision behind the TAKE PROFIT that this page's ledger marks as issued: the mark first stands on the row of 2026-11-11")
    one_verify_step(row, last=110.0)
    later = RISE + [111.0, 112.0]                                                         # all of it sold, and bought again on 12 Nov: another position
    b.tabs["_Portfolio_CostBasis"] = Sheet(lots(bought=N + 1, n=N + 2))
    assert days(N + 2)[N + 1] == D(2026, 11, 12)
    said, row = run(b, served(later), NOW + 48 * H)
    assert row["Action"] != "CHECK" and "NOT READ" not in said + row["Why"]


# ---------------------------------------------------------------- J5
def test_j5_a_position_without_an_entry_price_is_verified_and_its_cover_is_said(monkeypatch):
    """ChatGPT P1-5: 240 shares at the broker, no average price and no plan entry, one share under a confirmed stop, the last close missing. The
    row read CHECK under its provisional note alone; the action page said the stop was in place, control OK."""
    for name, word in (("TFB_EXIT_STATE", "enforce"), ("TFB_EXIT_STOP_CHECK", "on"), ("TFB_EXIT_CAPTURE_LOTS", "on")):
        monkeypatch.setenv(name, word)
    cap = {"ok": True, "as_of": NOW - H, "positions": {"QQA.US": 240.0}, "stops": {"QQA.US": [(85.0, 1.0)]}, "closed_today": {}}
    lacks = "the entry price of this position, which neither the broker's capture nor the Daily Plan gives"
    said, row = run(book([HEAD]), served(last="lost"), states=states(WEAK), capture=cap)
    assert (row["Qty"], row["Action"], row["Stop"], row["Stop check"]) == ("240", "CHECK", "", "PART COVERED") and "NOT READ: 1 holding" in said
    assert row["Why"].startswith("NOT READ - " + lacks + NO_STOP + "; PROVISIONAL - held at the broker")
    assert "; stop check PART COVERED: at IBKR a stop at 85.00 on 1 share(s), of 240 held: 239 share(s) have no stop" in row["Why"]
    assert "this row shows no stop of record" in row["Why"]
    h = dict(held(row), broker_stop=85.0, broker_cover=1.0)
    fault = tap.row_fault(h)
    assert fault == "the Exit Plan gave no action because it did not read " + lacks + ", and the confirmed stop at IBKR covers 1 of the 240 shares held there, and 239 have none"
    steps = tap.holding_steps(dict(h, review_reason=fault, exit_not_read=True), 1.0)
    assert [s["kind"] for s in steps] == ["verify"] and steps[0]["do"] == "Verify QQA.US at IBKR before acting: %s." % fault
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "off")
    assert run(book([HEAD]), served(last="lost"), states=states(WEAK), capture=cap)[1]["Why"].startswith("PROVISIONAL - ")


def test_j5_the_cover_the_action_page_says():
    h = {"qty": 240, "broker_cover": 1.0}
    assert tap.cover_words(h) == "the confirmed stop at IBKR covers 1 of the 240 shares held there, and 239 have none"
    assert tap.cover_words(dict(h, broker_cover=0.0)) == "no stop order is confirmed working at IBKR on the 240 shares held there"
    assert tap.cover_words(dict(h, broker_cover=480.0)) == "the stop orders at IBKR cover 480 shares and 240 are held there, 240 more than it holds"
    assert tap.cover_words(dict(h, broker_cover=240.0)) == tap.cover_words(dict(h, broker_cover=None)) == tap.cover_words({"broker_cover": 5.0}) == ""
    low = {"symbol": "KD1.US", "action": "CHECK", "qty": 10, "stop": 91.0, "last": 100.0, "broker_stop": 85.0, "broker_cover": 10.0, "at_broker": True}
    assert tap._holding_order(low, 1.0) == "stop 85.00 working on 10 share(s), below the plan's 91.00"
    assert tap._holding_order(dict(low, exit_not_read=True), 1.0) == "stop 85.00 working on 10 share(s)"      # P2: no level of today to set it beside


# ---------------------------------------------------------------- J6
def test_j6_what_the_broker_holds_is_said_whether_or_not_a_level_can_be_calculated(monkeypatch):
    """ChatGPT P1-6: with a stop of record of 100.30, stops on 480 of 240 shares read OVER COVERED when the last close was missing and nothing at
    all when the chart was empty; the same with no stop and with half the shares covered."""
    monkeypatch.setenv("TFB_EXIT_STOP_CHECK", "on")
    b = book()
    run(b, served())

    def cap(cover):
        return {"ok": True, "as_of": NOW, "positions": {"QQA.US": 240.0}, "stops": {"QQA.US": [(85.0, cover)]} if cover else {}, "closed_today": {}}
    for cover, word in ((480.0, "OVER COVERED"), (0.0, "NO STOP"), (120.0, "PART COVERED"), (240.0, "")):
        for last in ("lost", "empty"):
            said, row = run(b, served(last=last), NOW + H, capture=cap(cover))
            assert (row["Action"], row["Stop"], row["Stop check"]) == ("CHECK", "100.30", word), (cover, last)
            assert ("; stop check %s: " % word in row["Why"]) is bool(word) and "BROKER LOOSER" not in row["Why"]
    k, unread = ep.knobs(), {"ok": True, "stop": None, "shares": 240.0, "not_read": True}       # and on a row with no stop of record
    half = ep.broker_evidence(cap(120.0), NOW + H, 30.0)
    word, said = ep.stop_check("QQA.US", unread, half, k)
    assert word == "PART COVERED" and said.endswith("this row shows no stop of record") and "120 share(s) have no stop" in said
    assert ep.stop_check("QQA.US", dict(unread, ok=False), half, k)[0] == "PART COVERED"
    assert ep.stop_check("QQA.US", dict(unread, not_read=False), half, k) == ("", "")           # 1.15.0: a row without a stop is not judged
    assert ep.stop_check("QQA.US", unread, ep.broker_evidence(cap(240.0), NOW + H, 30.0), k) == ("", "")     # whole cover and no level: nothing to say
    assert ep.stop_check("QQA.US", unread, ep.broker_evidence(cap(0.0), NOW + H, 30.0), k)[1].endswith("this row shows no stop of record")
    whole = {"ok": True, "stop": 100.3, "shares": 240.0}                                        # a row read whole reads as it did
    assert ep.stop_check("QQA.US", whole, half, k)[1].endswith("the stop of record is 100.30")


# ---------------------------------------------------------------- J7
def test_j7_the_stop_of_record_is_shown_on_the_last_verified_basis(monkeypatch):
    """ChatGPT P1-7: HOLD 91.00, then a dividend (the earlier closes adjusted to 98) and HOLD 89.18. With an empty chart the row showed 91.00,
    the highest raw stop of the ledger, from before the dividend."""
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    b = book()
    assert run(b, serve(QQA=chart("QQA", [100.0] * 50)), NOW - 24 * H, states(WEAK, 50))[1]["Stop"] == "91.00"
    paid = chart("QQA", [100.0] * N, adj=[98.0] * 50 + [100.0])
    assert run(b, serve(QQA=paid), NOW, states(WEAK))[1]["Stop"] == "89.18"
    said, row = run(b, serve(QQA=chart("QQA", [100.0], empty=True)), NOW + H, states(WEAK))
    assert (row["Action"], row["Stop"], row["Was"], row["Target"]) == ("CHECK", "89.18", "89.18", "106.82")
    assert run(b, serve(QQA=paid), NOW + 2 * H, states(WEAK))[1]["Stop"] == "89.18"
    rec, row = ep.record_stop, {"StopNorm": 91.0, "Stop": 91.0, "Basis": 0.98}
    assert rec({}, 98, 100) is None and rec(row, None, 100) == pytest.approx(89.18) and rec(row, 98.0, 100.0) == pytest.approx(89.18)
    assert rec({"StopNorm": 91.0, "Stop": 91.0}, None, 100) == 91.0 and rec({"Stop": 90.0, "Basis": 0.98}, 98, 100) == 90.0


# ---------------------------------------------------------------- H9
def test_h9_a_ledger_under_an_unknown_header_is_not_calculated_on_and_not_overwritten(monkeypatch, capsys):
    """ChatGPT P2: with the first header cell changed, the ledger read as empty and a run wrote the header alone over the record."""
    b = book()
    run(b, served())
    tab = b.tabs["_Exit_Plan"]
    tab.values[0][0] = "Date?"
    damaged, page = [list(r) for r in tab.values], [list(r) for r in b.tabs["Exit_Plan"].values]
    assert ep.ledger_unreadable(damaged) and ep.parse_ledger(damaged) == []
    capsys.readouterr()
    for opener in (served(), served(last="lost")):
        assert ep.run(False, False, book=b, now=NOW + H, opener=opener, mailer=lambda *a: None) == 2
        assert [list(r) for r in tab.values] == damaged and [list(r) for r in b.tabs["Exit_Plan"].values] == page
    assert "ERROR: the _Exit_Plan tab holds rows under a header this module does not know" in capsys.readouterr().out
    for grid, want in (([], False), ([[]], False), ([ep.LEDGER_HEADERS], False), ([ep.LEDGER_HEADERS_V15, ["2026-11-10"]], False), ([[""], ["2026-11-10", "x"]], True),
                       ([["2026-11-10", "x"]], True), ([ep.LEDGER_HEADERS[1:]], True)):
        assert ep.ledger_unreadable(grid) is want, grid
    odd = [("Market?" if c == "Market" else c) for c in ep.LEDGER_HEADERS]                # P2: read as the 17-column ledger of 1.5.0, its last columns dropped
    assert ep.ledger_unreadable([odd, ["2026-11-10"]]) and len(ep.parse_ledger([odd, ["2026-11-10"] + ["x"] * 20])) == 1
    assert not ep.ledger_unreadable([ep.LEDGER_HEADERS + ["", ""], ["2026-11-10"]]) and not ep.ledger_unreadable([ep.LEDGER_HEADERS_V112 + [""]])
    tab.values[0][0] = "Date"
    assert run(b, served(), NOW + H)[1]["Action"] == "TAKE PROFIT"


# ---------------------------------------------------------------- K1
def _every_session(first, last):
    """Every session from `first` to `last`: the calendar's from 1 July 2025; before it the weekdays without the closures of that half year."""
    closed = {D(2024, 12, 25), D(2025, 1, 1), D(2025, 1, 9), D(2025, 1, 20), D(2025, 2, 17), D(2025, 4, 18), D(2025, 5, 26), D(2025, 6, 19)}
    out, d = [], first
    while d <= last:
        if ep.us_sessions.is_session(d) and d not in closed:
            out.append(d)
        d += dt.timedelta(days=1)
    return out


def test_k1_a_state_reads_the_250_sessions_of_the_calendar_wherever_the_answer_begins(monkeypatch):
    """ChatGPT P1-1 on d280e91e. Two years of the fund with every session there: the page asked for the closures of the first half of 2025,
    which the calendar does not hold, and gave CHECK. And 250 sessions, the first at 110: without that close the fall from the high is
    gone, the state is calm, and the row read SELL - nothing was missing inside the answer."""
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    two = _every_session(D(2024, 12, 23), D(2026, 12, 22))
    assert len(two) == 501 and D(2025, 1, 9) not in two and two[-250:] == sessions(250, D(2026, 12, 22))
    flat = serve(QQA=chart("QQA", [100.0] * 81), SPY=chart("SPY", [100.0] * 501, on=two), VIX=chart("^VIX", [20.0] * 501, on=two))
    said, row = run(book(), flat, D23)
    assert row["Action"] == "HOLD" and "NOT READ" not in said + row["Why"]
    year = sessions(250, D(2026, 12, 22))
    from scripts import market_regime as regime
    assert regime.metrics([200.0] + [100.0] * 249, None)["dd"] == -50.0 and regime.metrics([200.0] + [100.0] * 250, None)["dd"] == 0.0 and ep.STATE_SESSIONS == 250
    fund, fear, fell = chart("SPY", [110.0] + [100.0] * 249, on=year), chart("^VIX", [20.0] * 250, on=year), chart("QQA", [100.0] * 80 + [90.0])
    b = book()
    said, row = run(b, serve(QQA=fell, SPY=fund, VIX=fear), D23)
    assert row["Action"] == "HOLD" and "the state rule does not sell it" in row["Why"]
    first = ledger(b)
    said, row = run(b, serve(QQA=fell, SPY=chart("SPY", [100.0] * 249, on=year[1:]), VIX=fear), D23 + H)      # the answer begins one session later
    assert (row["Action"], row["Stop"]) == ("CHECK", "91.00") and ledger(b) == first
    assert row["Why"] == ("NOT READ - the US market's state for the close of 2026-12-22 (its inputs are not whole: the S&P 500 fund has no close for the "
                          "session of %s)" % year[0].isoformat()) + STANDS
    one_verify_step(row, last=90.0)
    assert run(b, serve(QQA=fell, SPY=fund, VIX=fear), D23 + 2 * H)[1]["Action"] == "HOLD"
    paid = [107.8] + [98.0] * 248 + [100.0]                                                   # a dividend on the last day: every earlier close adjusted by 0.98
    bare = chart("SPY", [110.0] + [100.0] * 249, on=year, adj=paid[:200] + [None] + paid[201:])
    said, row = run(b, serve(QQA=fell, SPY=bare, VIX=fear), D23 + 3 * H)                      # one close of the 250 stands unadjusted beside the others
    assert row["Action"] == "CHECK" and row["Why"] == ("NOT READ - the US market's state for the close of 2026-12-22 (its inputs are not whole: the S&P 500 "
                                                       "fund carries no adjusted close for the session of %s)" % year[200].isoformat()) + STANDS
    from scripts import market_regime as mr
    read = mr.read_states(D23, serve(SPY=bare, VIX=fear))
    assert read["fund_unadjusted"] == [year[200]] and mr.read_states(D23, serve(SPY=fund, VIX=fear))["fund_unadjusted"] == []
    assert mr.read_states(D23, serve(SPY=chart("SPY", [110.0] + [100.0] * 249, on=year, adj=paid), VIX=fear))["fund_unadjusted"] == []
    assert mr.read_states(D23, serve(SPY=chart("SPY", [110.0] + [100.0] * 249, on=year, adj=BARE), VIX=fear))["fund_unadjusted"] is None
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "off")
    assert run(book(), serve(QQA=fell, SPY=chart("SPY", [100.0] * 249, on=year[1:]), VIX=fear), D23)[1]["Action"] == "SELL"      # 1.15.0


def test_k1_the_state_before_a_purchase_reads_its_own_250_sessions(monkeypatch):
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    end = D(2026, 12, 22)
    year, lack = sessions(250, end), sessions(252, end)[:2]
    b, held = book(lots(bought=79, n=M)), chart("QQA", [100.0] * 81)                        # bought 21 Dec: the state of 18 Dec sets its first stop
    said, row = run(b, serve(QQA=held, SPY=chart("SPY", [100.0] * 250, on=year), VIX=chart("^VIX", [20.0] * 250, on=year)), D23)
    assert row["Action"] == "CHECK" and ledger(b) == [] and row["Why"] == (
        "NOT READ - the US market's state on 2026-12-18, the session before the purchase of 2026-12-21, which sets the lot's first stop (its inputs "
        "are not whole: the S&P 500 fund has no close for the session of %s and 1 earlier)" % lack[1].isoformat()) + NO_STOP
    said, row = run(b, serve(QQA=held, **market(end, n=252)), D23 + H)
    assert row["Action"] == "HOLD" and "NOT READ" not in said and len(ledger(b)) == 1


# ---------------------------------------------------------------- K2
def test_k2_the_sessions_before_a_purchase_are_asked_for_wherever_the_answer_begins(monkeypatch):
    """ChatGPT P1-2: bought 6 Nov, HOLD at 91.00; then 120 on the 9th and 96 from the 10th. Whole: SELL at 111.36. With the 9th missing: CHECK
    (J1). With the first fifty bars missing the answer began on the 10th, nothing was missing inside it, and the row read RAISE STOP at 91.36
    and was written."""
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    closes, on, b = [100.0] * 49 + [120.0] + [96.0] * 32, days(M), book()
    assert len(closes) == M and (on[48], on[49]) == (D(2026, 11, 6), D(2026, 11, 9))
    assert run(b, serve(QQA=chart("QQA", closes[:49])), dt.datetime(2026, 11, 7, 4, 30, tzinfo=UTC), states(WEAK, 49))[1]["Stop"] == "91.00"
    first = ledger(b)
    asked = ep.missing_sessions([], D(2026, 11, 6) - dt.timedelta(days=ep.CONTINUITY_DAYS), D(2026, 11, 9))      # from 45 days before the purchase
    said, row = run(b, serve(QQA=chart("QQA", closes[50:], on=on[50:])), D24, states(WEAK, M))
    assert (row["Action"], row["Stop"]) == ("CHECK", "91.00") and ledger(b) == first and "NOT READ: 1 holding" in said
    assert asked[0] == D(2026, 9, 22) and row["Why"] == (
        "NOT READ - the close of 2026-11-09 and %d earlier: the daily bars carry no complete bar for that session" % (len(asked) - 1)) + STANDS
    said, row = run(b, serve(QQA=chart("QQA", closes, lost=(49,))), D24 + H, states(WEAK, M))
    assert (row["Action"], row["Stop"]) == ("CHECK", "91.00") and ledger(b) == first
    said, row = run(b, serve(QQA=chart("QQA", closes)), D24 + 2 * H, states(WEAK, M))
    assert (row["Action"], row["Stop"]) == ("SELL", "111.36")


def test_k2_what_the_request_cannot_return_is_not_established():
    """ChatGPT P1-2 on ea2c93a8: a bound taken from the request (358 days) left out a close the calculation reads. Bought 24 Dec 2025, 120 on
    the 29th: whole SELL at 111.00; with the 29th missing, outside the bound, the row read REVIEW at 91.00 and was written."""
    old = [HEAD, ["QQA.US", "Invented", "USD", "Active", "2025-12-24", "100", "240"]]
    long = sessions(300, D(2026, 12, 22))
    at = {d: i for i, d in enumerate(long)}
    closes = [100.0] * 300
    closes[at[D(2025, 12, 29)]] = 120.0
    b = book(old)
    said, row = run(b, serve(QQA=chart("QQA", closes, on=long)), D23)
    assert (row["Action"], row["Stop"]) == ("SELL", "111.00") and len(ledger(b)) == 1
    first = ledger(b)
    for day in (D(2025, 12, 29), D(2025, 12, 30)):
        said, row = run(b, serve(QQA=chart("QQA", closes, on=long, lost=(at[day],))), D23 + H)
        assert row["Action"] == "CHECK" and ledger(b) == first, day
        assert row["Why"].startswith("NOT READ - the close of %s: the daily bars carry no complete bar for that session" % day.isoformat())
    year = long[-250:]                                                                     # the answer begins on the purchase day: the 45 days before it are not there
    assert year[0] == D(2025, 12, 24)
    said, row = run(book(old), serve(QQA=chart("QQA", closes[-250:], on=year)), D23)
    assert row["Action"] == "CHECK" and row["Why"].startswith("NOT READ - the close of 2025-12-23 and ")
    assert not hasattr(ep, "HISTORY_DAYS")                                                 # no bound of the request's stands in for evidence


# ---------------------------------------------------------------- K3
def test_k3_shares_added_after_an_issuance_do_not_erase_it(monkeypatch):
    """ChatGPT P1-3: TAKE PROFIT on 240; five shares bought on 11 Nov change the lot's key. The first reading of the same close wrote HOLD
    over the row that issued it, and the second found a mark without its TAKE PROFIT."""
    monkeypatch.setenv("TFB_EXIT_LOT_CARRY", "on")
    b = book()
    assert run(b, served())[1]["Action"] == "TAKE PROFIT"
    first = ledger(b)
    b.tabs["_Portfolio_CostBasis"] = Sheet(lots(buy(D(2026, 11, 11), 110, 5)))
    for later in (H, 2 * H):
        said, row = run(b, served(), NOW + later)
        assert (row["Qty"], row["Action"]) == ("245", "CHECK") and ledger(b) == first and "NOT READ - " + ISSUED % (240, 245) in row["Why"]
    said, row = run(b, served(RISE + [111.0]), NOW + 24 * H)                               # the next close: the record goes on under the new key
    assert row["Action"] not in ("CHECK", "TAKE PROFIT") and "NOT READ" not in said + row["Why"]
    assert [(r["Action"], r["TP1 Reached"], r["Shares"]) for r in ledger(b)] == [("TAKE PROFIT", "yes", 240.0), (row["Action"], "yes", 245.0)]
    assert ep.unrecorded_take_profit(ledger(b), "QQA.US", [days(N)[N - 3], D(2026, 11, 11)]) == {}


def test_k3_an_issued_take_profit_stays_before_another_action_of_its_close(monkeypatch):
    fell = served(RISE[:-1] + [80.0])                                                      # the same close again, read at another price: under the stop
    b = book()
    assert run(b, served())[1]["Action"] == "TAKE PROFIT"
    for later in (H, 2 * H):
        assert run(b, fell, NOW + later)[1]["Action"] == "SELL"
        assert [(r["Action"], r["Bars To"], r["TP1 Reached"]) for r in ledger(b)] == [("TAKE PROFIT", "2026-11-10", "yes"), ("SELL", "2026-11-10", "yes")]
    assert ep.unrecorded_take_profit(ledger(b), "QQA.US") == {}
    assert run(b, served(), NOW + 3 * H)[1]["Action"] == "TAKE PROFIT"                     # the same instruction, on the same shares: its own row gives way to it
    assert [r["Action"] for r in ledger(b)] == ["TAKE PROFIT"]                             # ... and the sale of that close, which is a row like any other
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "off")                                         # 1.15.0: the row of the day, whatever it issued
    c = book()
    run(c, served())
    run(c, fell, NOW + H)
    assert [r["Action"] for r in ledger(c)] == ["SELL"]


def test_k3_a_lot_whose_record_does_not_carry_the_mark_is_not_given_the_half_sale_again(monkeypatch):
    """The same five shares with the lot's earlier record not carried (TFB_EXIT_LOT_CARRY off): on the next close the new key read as a lot
    that had never reached its first target, and the page gave TAKE PROFIT on 245."""
    monkeypatch.setenv("TFB_EXIT_LOT_CARRY", "off")
    b = book()
    assert run(b, served())[1]["Action"] == "TAKE PROFIT"
    first = ledger(b)
    b.tabs["_Portfolio_CostBasis"] = Sheet(lots(buy(D(2026, 11, 11), 110, 5)))
    assert run(b, served(RISE + [125.0]), NOW + 24 * H)[1]["Action"] == "RAISE STOP"       # the day of the purchase: the close rules wait
    held = ledger(b)
    assert [(r["Action"], r["TP1 Reached"], r["Shares"]) for r in held] == [("TAKE PROFIT", "yes", 240.0), ("RAISE STOP", "no", 245.0)]
    said, row = run(b, served(RISE + [125.0, 126.0]), NOW + 48 * H)
    assert (row["Qty"], row["Action"], row["Stop"]) == ("245", "CHECK", "111.48") and ledger(b) == held and row["Why"] == (
        "NOT READ - what became of the TAKE PROFIT this page issued on this position on the close of 2026-11-10, on 240 share(s): this lot's record does "
        "not carry its mark, and the half sale is not given a second time. Verify what was sold before any further sale") + STANDS
    one_verify_step(row, qty=245, last=126.0)
    before = ep.issued_before
    assert before(first, "QQA", D(2026, 11, 11), [days(N)[N - 3], D(2026, 11, 11)]) != "" and before(first, "QQA.US", D(2026, 11, 10)) == ""      # its own close: issued_on_close
    assert before(first, "QQA.US", D(2026, 11, 11), [D(2026, 11, 12)]) == "" and before(first, "QQB.US", D(2026, 11, 11)) == before([], "QQA.US", None) == ""
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "off")
    assert run(b, served(RISE + [125.0, 126.0]), NOW + 48 * H)[1]["Action"] == "TAKE PROFIT"       # 1.15.0: on 245


def test_k3_what_was_issued_on_a_close():
    said = ep.issued_on_close
    rows = [dict(_row(action="TAKE PROFIT", tp="yes", to="2026-11-10"), Shares=240.0), dict(_row(action="TAKE PROFIT", tp="yes", to="2026-11-10"), Shares=120.0)]
    assert said(rows, "QQA.US", D(2026, 11, 10), 240.0) == said(rows, "qqa", D(2026, 11, 10), "240") == ""      # the first row of the close is the issuance
    assert said(rows, "QQA.US", D(2026, 11, 10), 120.0) == ISSUED % (240, 120) and said(rows, "QQA", D(2026, 11, 10), 245) == ISSUED % (240, 245)
    assert said(rows, "QQA.US", D(2026, 11, 11), 120.0) == said(rows, "QQB.US", D(2026, 11, 10), 1) == said(rows, "QQA.US", None, 1) == said([], "QQA.US", D(2026, 11, 10), 1) == ""
    assert said([_row(action="HOLD", tp="yes", to="2026-11-10")], "QQA.US", D(2026, 11, 10), 1) == ""
    blank = said([dict(_row(action="TAKE PROFIT", to="2026-11-10"), Shares="")], "QQA.US", D(2026, 11, 10), 240)
    assert "it was issued on a number the ledger does not give share(s) and the position now holds 240" in blank
    for words in (ISSUED % (240, 120), blank):
        assert ";" not in words and " - " not in words


# ---------------------------------------------------------------- K4
def test_k4_the_dispute_of_an_earlier_position_does_not_reach_the_next(monkeypatch):
    """ChatGPT P1-4: J4's disputed position sold and 240 shares bought on 12 Nov, read for the first time on the 14th: TAKE PROFIT at 100.30 -
    and an hour later CHECK on the dispute of 11 Nov. The new row's mark stood next to the old marks, one run of them over two positions."""
    monkeypatch.setenv("TFB_EXIT_LOT_CARRY", "on")
    b = book(lots(buy(days(N)[N - 2], 99, 160)))
    run(b, served(RISE[:-1]), NOW - 24 * H)
    run(b, served())
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "off")
    run(b, served(last="lost"), NOW + H)
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "on")
    assert run(b, served(), NOW + 2 * H)[1]["Action"] == "CHECK"
    b.tabs["_Portfolio_CostBasis"] = Sheet(lots(bought=N + 1, n=N + 3))
    assert days(N + 3)[N + 1] == D(2026, 11, 12)
    for later in (72 * H, 73 * H):
        said, row = run(b, served(RISE + [105.0, 100.0, 115.0]), NOW + later)
        assert (row["Action"], row["Stop"]) == ("TAKE PROFIT", "100.30") and "NOT READ" not in said + row["Why"]
    assert [(r["Action"], r["Bars To"]) for r in ledger(b)][-1] == ("TAKE PROFIT", "2026-11-13")
    lost, old, new = ep.unrecorded_take_profit, "QQA.US|2026-11-02|100.0000", "QQA.US|2026-12-23|100.0000"
    gone = _row(old, tp="yes", action="RAISE STOP", date="2026-12-23")                      # a mark without its TAKE PROFIT, on a lot bought on 2 Nov
    assert lost([gone], "QQA.US", [D(2026, 11, 2)]) == gone == lost([gone], "QQA.US") == lost([gone], "QQA.US", [D(2026, 11, 2), D(2026, 12, 23)])
    assert lost([gone], "QQA.US", [D(2026, 12, 23)]) == {}                                  # the day of the next purchase: the row's own key says which lot it was written for
    assert lost([gone, _row(new, tp="yes", action="TAKE PROFIT", date="2026-12-23")], "QQA.US", [D(2026, 12, 23)]) == {}
    late = _row(new, tp="yes", date="2026-12-23")
    assert lost([gone, late], "QQA.US", [D(2026, 12, 23)]) == late                          # the new position's own mark without an issuance


# ---------------------------------------------------------------- K5
def _respelled(rows, name="QQA"):
    return [[(name if c == "QQA.US" else c) for c in r] for r in rows]


def test_k5_one_security_under_every_spelling(monkeypatch):
    """ChatGPT P1-5: with the ledger under QQA.US and the workbook's lots written QQA, the disputed 400 shares read TAKE PROFIT again."""
    key = ep.security_key
    assert key("QQA") == key("qqa.us") == "QQA" and key("QQA.B") == key("QQA.B.US") == key("QQA-B.US") == key("qqa-b") == "QQA-B"
    assert key("QQAB.US") == "QQAB" != key("QQA.B") and key("2222.SR") == "2222.SR" and key("QQA.L") == "QQA.L" and key("") == "" and key(None) == ""
    monkeypatch.setenv("TFB_EXIT_LOT_CARRY", "on")
    two = lots(buy(days(N)[N - 2], 99, 160))
    b = book(two)
    run(b, served(RISE[:-1]), NOW - 24 * H)
    run(b, served())
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "off")
    run(b, served(last="lost"), NOW + H)
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "on")
    night = ledger(b)
    b.tabs["_Portfolio_CostBasis"] = Sheet(_respelled(two))
    said, row = run(b, served(), NOW + 2 * H)
    assert (row["Qty"], row["Action"]) == ("400", "CHECK") and ledger(b) == night and "sell half" not in row["Why"]
    assert "the decision behind the TAKE PROFIT that this page's ledger marks as issued" in row["Why"]
    assert "the ledger holds it under the symbol QQA.US and the workbook now writes QQA" in row["Why"]


def test_k5_a_record_under_another_spelling_is_not_begun_again(monkeypatch):
    b = book()
    assert run(b, served())[1]["Action"] == "TAKE PROFIT"
    first = ledger(b)
    b.tabs["_Portfolio_CostBasis"] = Sheet(_respelled(lots()))
    said, row = run(b, served(RISE + [112.0]), NOW + 24 * H)                               # the next close, over the first target as before
    assert row["Action"] == "CHECK" and ledger(b) == first and row["Why"] == (
        "NOT READ - what became of the TAKE PROFIT this page issued on this position on the close of 2026-11-10, on 240 share(s): this lot's record does "
        "not carry its mark, and the half sale is not given a second time. Verify what was sold before any further sale, and the record of this "
        "position: the ledger holds it under the symbol QQA.US and the workbook now writes QQA, so its stop of record and what was issued on it are "
        "not read. Write the symbol as the ledger has it") + NO_STOP
    said, row = run(b, served(RISE + [112.0, 100.0]), NOW + 48 * H)                        # under the target again: no TAKE PROFIT to give, and still not its record
    assert row["Action"] == "CHECK" and row["Why"].startswith("NOT READ - the record of this position: the ledger holds it under the symbol QQA.US")
    b.tabs["_Portfolio_CostBasis"] = Sheet(lots())
    assert run(b, served(RISE + [112.0, 100.0]), NOW + 49 * H)[1]["Action"] not in ("CHECK", "TAKE PROFIT")
    sold = book()                                                                          # an earlier position's rows are not this one's record
    run(sold, served())
    sold.tabs["_Portfolio_CostBasis"] = Sheet(_respelled(lots(bought=N + 1, n=N + 3)))     # all of it sold; bought again on 12 Nov, written QQA
    said, row = run(sold, served(RISE + [105.0, 100.0, 101.0]), NOW + 72 * H)
    assert row["Action"] == "HOLD" and "NOT READ" not in said and [r["Symbol"] for r in ledger(sold)] == ["QQA.US", "QQA"]
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "off")                                         # 1.15.0: a lot it reads as new, and the half sale a second time
    c = book()
    run(c, served())
    c.tabs["_Portfolio_CostBasis"] = Sheet(_respelled(lots()))
    assert run(c, served(RISE + [112.0]), NOW + 24 * H)[1]["Action"] == "TAKE PROFIT"


@pytest.mark.parametrize("written,asked", [("QQA.B", "QQA.B"), ("QQA.B.US", "QQA-B"), ("QQA-B.US", "QQA-B")])
def test_k5_a_class_share_is_read_by_the_calendar_however_it_is_written(written, asked):
    """ChatGPT P1-5: 'QQA.B' was no US share to the calendar: with its last close missing the row read SELL on the close before, and was written."""
    b = book(_respelled(lots(), written))
    said, row = run(b, serve(**{asked: chart(asked, [100.0] * 49 + [90.0, 90.0], lost=(50,))}))
    assert row["Action"] == "CHECK" and ledger(b) == [] and "NOT READ: 1 holding" in said
    assert row["Why"] == "NOT READ - the close of 2026-11-10: the daily bars end on 2026-11-09" + NO_STOP


# ---------------------------------------------------------------- K6
def test_k6_an_adjustment_that_was_not_read_rebases_nothing(monkeypatch):
    """ChatGPT P1-6: HOLD at 89.18 after a dividend. With the adjusted close of the purchase day alone missing, that bar took the factor 1.0,
    the lot was rebased by it and the row read SELL at 91.06 - written, a stop no later run takes back."""
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    closes, adj, at = [100.0] * 50 + [90.0], [98.0] * 50 + [90.0], days(N).index(D(2026, 11, 6))
    paid, torn = chart("QQA", closes, adj=adj), chart("QQA", closes, adj=adj[:at] + [None] + adj[at + 1:])
    b = book()
    assert run(b, serve(QQA=chart("QQA", [100.0] * 50)), NOW - 24 * H, states(WEAK, 50))[1]["Stop"] == "91.00"
    said, row = run(b, serve(QQA=paid), NOW, states(WEAK))
    assert (row["Action"], row["Stop"]) == ("HOLD", "89.18")
    first = ledger(b)
    said, row = run(b, serve(QQA=torn), NOW + H, states(WEAK))
    assert (row["Action"], row["Stop"], row["Was"]) == ("CHECK", "89.18", "89.18") and ledger(b) == first
    assert row["Why"] == ("NOT READ - the dividend adjustment of the session of 2026-11-06: the daily bars carry no adjusted close for it, so its prices "
                          "and the basis of a lot bought then are not known") + STANDS
    one_verify_step(row, last=90.0)
    said, row = run(b, serve(QQA=paid), NOW + 2 * H, states(WEAK))
    assert (row["Action"], row["Stop"]) == ("HOLD", "89.18") and "NOT READ" not in said
    far = chart("QQA", closes, adj=[None] + adj[1:])                                       # 1 Sep, two months before the purchase: no level of the lot reads it
    assert run(b, serve(QQA=far), NOW + 3 * H, states(WEAK))[1]["Action"] == "HOLD"
    said, row = run(b, serve(QQA=chart("QQA", closes, lost=(50,), adj=BARE)), NOW + 4 * H, states(WEAK))       # no adjusted close at all, and the last close missing
    assert (row["Action"], row["Stop"]) == ("CHECK", "89.18")                              # as with an empty answer (J7): the basis the ledger verified
    assert "the dividend adjustment of its daily bars: the answer carries no adjusted close at all" in row["Why"]
    assert run(b, serve(QQA=chart("QQA", [100.0], empty=True)), NOW + 5 * H, states(WEAK))[1]["Stop"] == "89.18"
    assert [(r["Bars To"], r["Stop"], r["Basis"]) for r in ledger(b)] == [("2026-11-09", 91.0, 1.0), ("2026-11-10", 89.18, 0.98)]
    un = ep.unadjusted_days
    assert un(paid) == [] and un(torn) == [D(2026, 11, 6)] and un(far) == [D(2026, 9, 1)]
    assert un(chart("QQA", closes, adj=BARE)) is None and un(chart("QQA", closes, adj=[None] * N)) is None and un({}) is None and un(chart("QQA", closes)) == []
    assert un(chart("QQA", closes, adj=[10.0] + adj[1:])) == [D(2026, 9, 1)]               # a factor parse_chart does not apply
    assert un(chart("QQA", closes, lost=(at,), adj=adj[:at] + [None] + adj[at + 1:])) == []      # a bar that is not kept has no adjustment to miss
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "off")
    c = book()
    run(c, serve(QQA=paid), NOW, states(WEAK))
    assert run(c, serve(QQA=torn), NOW + H, states(WEAK))[1]["Action"] == "SELL"           # 1.15.0


# ---------------------------------------------------------------- K7
def test_k7_the_cover_is_said_in_the_shares_the_broker_holds_and_of_a_capture_that_confirms():
    """ChatGPT P1-7: with 240 in the workbook, 120 at the broker and stops on 150, the page said '150 of 240 covered' (30 are covered that are
    not held); with 480 at the broker and stops on 260, '260 covered, 240 held' (220 have no stop). And a capture three hours old in an open
    session, on which the Exit Plan reads NOT KNOWN, was the page's 'confirmed stop'."""
    h = {"qty": 240, "broker_qty": 120, "broker_cover": 150.0}
    assert tap.cover_words(h) == "the stop orders at IBKR cover 150 shares and 120 are held there, 30 more than it holds"
    assert tap.cover_words(dict(h, broker_qty=480, broker_cover=260.0)) == "the confirmed stop at IBKR covers 260 of the 480 shares held there, and 220 have none"
    assert tap.cover_words(dict(h, broker_qty=480, broker_cover=0.0)) == "no stop order is confirmed working at IBKR on the 480 shares held there"
    assert tap.cover_words(dict(h, broker_cover=120.0)) == "" and tap.cover_words(dict(h, broker_qty=0)) == ""
    late = "the newest IBKR capture is 3.0 h old while the US session is open (limit 2.0 h in a session)"
    assert tap.cover_words(dict(h, cover_unknown=late)) == "which stop orders work at IBKR is not known (%s)" % late
    from tests.test_today_action_plan import K as TAP_K
    plan = {"picks": [], "pipeline": [], "date": NOW.date(), "is_today": True, "quality": "VERIFIED"}
    why = "NOT READ - the close of 2026-11-10: the daily bars end on 2026-11-09" + STANDS

    def built(ev):
        row = {"symbol": "QQA.US", "action": "CHECK", "qty": 240, "stop": 91.0, "last": 100.0, "why": why, "at_broker": True, "broker_qty": 240,
               "broker_stop": 91.0, "broker_cover": 1.0}
        tap.build([row], plan, {}, [], {"Exit_Plan": 0.5, "Daily_Plan": 0.3}, TAP_K, extra={"broker": {"used": True, "why": "", "cash": 0.0}, "cash": 0.0, "stop_ev": ev})
        return row
    said = built({"ok": False, "late": True, "why": late})
    assert said["cover_unknown"] == late and said["review_reason"] == (
        "the Exit Plan gave no action because it did not read the close of 2026-11-10: the daily bars end on 2026-11-09, and which stop orders work at "
        "IBKR is not known (%s)" % late) and "confirmed stop" not in said["review_reason"]
    read = built({"ok": True, "at": "2026-11-11 07:00", "positions": {"QQA": 240.0}, "stops": {"QQA": [(91.0, 1.0)]}})
    assert "cover_unknown" not in read and read["review_reason"].endswith("and the confirmed stop at IBKR covers 1 of the 240 shares held there, and 239 have none")


# ---------------------------------------------------------------- K8
def test_k8_a_ledger_with_cells_beyond_its_header_is_not_overwritten(capsys):
    """ChatGPT P2: with the last header name alone removed the first row is the header of the 20-column ledger, cell for cell: the rows were
    read without their 21st column and written back without it."""
    b = book()
    run(b, served())
    tab = b.tabs["_Exit_Plan"]
    tab.values[1] = list(tab.values[1][:20]) + ["ALIGNED"]
    assert not ep.ledger_unreadable(tab.values)
    tab.values[0] = list(tab.values[0][:20])
    damaged = [list(r) for r in tab.values]
    assert ep.ledger_unreadable(damaged) and not ep.ledger_unreadable([ep.LEDGER_HEADERS_V112, list(damaged[1][:20]) + ["", ""]])
    assert ep.ledger_unreadable([ep.LEDGER_HEADERS_V15, ["2026-11-10"] + ["x"] * 17]) and not ep.ledger_unreadable([ep.LEDGER_HEADERS_V15, ["2026-11-10"] + ["x"] * 16])
    capsys.readouterr()
    assert ep.run(False, False, book=b, now=NOW + H, opener=served(), mailer=lambda *a: None) == 2
    assert [list(r) for r in tab.values] == damaged and "ERROR: the _Exit_Plan tab holds rows under a header this module does not know" in capsys.readouterr().out


# ---------------------------------------------------------------- L1
def rows_of(b):
    """Every row of HOLDINGS on the page, by its header."""
    rows = b.tabs["Exit_Plan"].values
    top = [i for i, r in enumerate(rows) if re.match(r"^HOLDINGS \(\d+\)", str(r[0]))][0]
    n = int(re.match(r"^HOLDINGS \((\d+)\)", str(rows[top][0])).group(1))
    return [dict(zip(rows[top + 1], r)) for r in rows[top + 2: top + 2 + n]]


def test_l1_a_series_of_adjusted_closes_that_is_missing_whole_establishes_no_factor(monkeypatch):
    """ChatGPT P1-1 on ea2c93a8: the fund paid on the last day, so every earlier close is adjusted to 99.50 and the state is calm. With every
    adjusted close null the answer 'carried none', the guard let it pass, the state was calculated on the raw closes and another action was
    written. The holding's own: all adjusted closes null on a ledger of basis 1.0 gave SELL at 91."""
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    year = sessions(250, D(2026, 12, 22))
    raw = [100.0] * 249 + [99.5]
    up, fear = chart("QQA", [100.0] * 80 + [110.0]), chart("^VIX", [20.0] * 250, on=year)
    b = book()
    said, row = run(b, serve(QQA=up, SPY=chart("SPY", raw, on=year, adj=[99.5] * 250), VIX=fear), D23)
    whole, first = (row["Action"], row["Stop"]), ledger(b)
    assert whole[0] != "CHECK" and "NOT READ" not in said
    for none in ([None] * 250, BARE):
        said, row = run(b, serve(QQA=up, SPY=chart("SPY", raw, on=year, adj=none), VIX=fear), D23 + H)
        assert row["Action"] == "CHECK" and ledger(b) == first
        assert row["Why"].startswith("NOT READ - the US market's state for the close of 2026-12-22 (its inputs are not whole: the S&P 500 fund's answer carries no adjusted close at all)")
    said, row = run(b, serve(QQA=up, SPY=chart("SPY", raw, on=year, adj=[99.5] * 250), VIX=fear), D23 + 2 * H)
    assert (row["Action"], row["Stop"]) == whole
    closes, c = [100.0] * 50 + [90.0], book()                                              # the holding's own bars
    assert run(c, serve(QQA=chart("QQA", [100.0] * 50)), NOW - 24 * H, states(WEAK, 50))[1]["Stop"] == "91.00"
    held = ledger(c)
    for none in ([None] * N, BARE):
        said, row = run(c, serve(QQA=chart("QQA", closes, adj=none)), NOW, states(WEAK))
        assert (row["Action"], row["Stop"]) == ("CHECK", "91.00") and ledger(c) == held
        assert row["Why"] == "NOT READ - the dividend adjustment of its daily bars: the answer carries no adjusted close at all" + STANDS
    assert run(c, serve(QQA=chart("QQA", closes, adj=[98.0] * 50 + [90.0])), NOW + H, states(WEAK))[1]["Stop"] == "89.18"


# ---------------------------------------------------------------- L3
def test_l3_the_purchase_a_carried_record_was_written_for_is_read_too(monkeypatch):
    """ChatGPT P1-3: HOLD at 89.18 on a lot of 6 Nov; 240 more on 22 Dec. The carried record is rebased by the factor of 6 Nov, which lay
    outside the 45 days before the new purchase: with that adjusted close missing the row read SELL at 91.00, and it was written."""
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    monkeypatch.setenv("TFB_EXIT_LOT_CARRY", "on")
    at, closes, adj = days(M).index(D(2026, 11, 6)), [100.0] * 50 + [90.0] * 32, [98.0] * 50 + [90.0] * 32

    def begun():
        b = book()
        run(b, serve(QQA=chart("QQA", [100.0] * 50)), NOW - 24 * H, states(WEAK, 50))
        assert run(b, serve(QQA=chart("QQA", [100.0] * 50 + [90.0], adj=[98.0] * 50 + [90.0])), NOW, states(WEAK))[1]["Stop"] == "89.18"
        b.tabs["_Portfolio_CostBasis"] = Sheet(lots(buy(D(2026, 12, 22), 90, 240)))
        return b
    said, row = run(begun(), serve(QQA=chart("QQA", closes, adj=adj)), D24, states(WEAK, M))
    assert (row["Qty"], row["Action"], row["Stop"]) == ("480", "HOLD", "89.18")
    b = begun()
    first = ledger(b)
    said, row = run(b, serve(QQA=chart("QQA", closes, adj=adj[:at] + [None] + adj[at + 1:])), D24, states(WEAK, M))
    assert (row["Qty"], row["Action"], row["Stop"]) == ("480", "CHECK", "89.18") and ledger(b) == first
    assert row["Why"].startswith("NOT READ - the dividend adjustment of the session of 2026-11-06: the daily bars carry no adjusted close for it")
    said, row = run(b, serve(QQA=chart("QQA", closes, adj=adj)), D24 + H, states(WEAK, M))
    assert (row["Action"], row["Stop"]) == ("HOLD", "89.18")
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "off")
    assert run(begun(), serve(QQA=chart("QQA", closes, adj=adj[:at] + [None] + adj[at + 1:])), D24, states(WEAK, M))[1]["Action"] == "SELL"      # 1.15.0, and it stays


# ---------------------------------------------------------------- L4
def test_l4_the_stop_of_record_is_the_ledgers_own_and_no_factor_of_this_run_moves_it(monkeypatch):
    """ChatGPT P1-4: CHECK showed 87.40 for a record of 89.18 (the carried record was rebased and then multiplied by its basis again), and
    87.41 for one of 89.23 (the purchase day's bar gone, the day before's factor stood in)."""
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    monkeypatch.setenv("TFB_EXIT_LOT_CARRY", "on")
    closes, adj, b = [100.0] * 50 + [90.0], [98.0] * 50 + [90.0], book()
    run(b, serve(QQA=chart("QQA", [100.0] * 50)), NOW - 24 * H, states(WEAK, 50))
    assert run(b, serve(QQA=chart("QQA", closes, adj=adj)), NOW, states(WEAK))[1]["Stop"] == "89.18"
    b.tabs["_Portfolio_CostBasis"] = Sheet(lots(buy(D(2026, 11, 10), 90, 5)))              # five shares on the 10th: the record is carried
    said, row = run(b, serve(QQA=chart("QQA", closes, adj=adj[:49] + [None] + adj[50:])), NOW + H, states(WEAK))      # the adjustment of the 9th missing
    assert (row["Qty"], row["Action"], row["Stop"], row["Was"]) == ("245", "CHECK", "89.18", "89.18")
    one, at = book(), days(N).index(D(2026, 11, 6))
    said, row = run(one, serve(QQA=chart("QQA", closes, adj=[96.0] * 48 + [98.0, 98.0, 90.0])), NOW, states(WEAK))
    assert row["Stop"] == "89.23" and row["Action"] != "CHECK"
    said, row = run(one, serve(QQA=chart("QQA", closes, adj=[96.0] * 48 + [98.0, 98.0, 90.0], lost=(at,))), NOW + H, states(WEAK))      # the purchase day's raw close gone
    assert (row["Action"], row["Stop"], row["Was"]) == ("CHECK", "89.23", "89.23")


# ---------------------------------------------------------------- L5
@pytest.mark.parametrize("written,asked", [("QQA.B", "QQA.B"), ("QQA.B.US", "QQA-B"), ("QQA-B.US", "QQA-B"), ("QQA.US", "QQA")])
def test_l5_a_us_share_ends_on_a_session_the_calendar_has_closed_however_it_is_written(written, asked):
    """ChatGPT P1-5: during the session of 11 Nov, with no trading period in the answer, 'QQA.B' was asked of the provider's times: the
    session so far (90) was its close, and the row read SELL with bars to the 11th."""
    b = book(_respelled(lots(), written))
    said, row = run(b, serve(**{asked: chart(asked, [100.0] * N + [90.0])}), NOW + 12 * H)
    assert (row["Action"], row["Last close"]) == ("HOLD", "100.00") and [r["Bars To"] for r in ledger(b)] == ["2026-11-10"]
    ahead = ep.evidence_gaps(_res(bars_to=D(2026, 12, 23)), D(2026, 12, 22), None, "x", "y")
    assert ahead == [("close", "the close of 2026-12-23: the daily bars end on that day, a session the exchange's calendar has not closed")]
    read = ep.fetch_bars_read
    late = (NOW + 12 * H).timestamp()
    assert read("QQA.B", serve(**{"QQA.B": chart("QQA.B", [100.0] * N + [90.0])}), late)[0][-1][0] == D(2026, 11, 11)      # the provider's times: none, so a close
    assert read("QQA.B", serve(**{"QQA.B": chart("QQA.B", [100.0] * N + [90.0])}), late, session_as="QQA-B")[0][-1][0] == D(2026, 11, 10)


# ---------------------------------------------------------------- L6
def test_l6_one_security_under_two_symbols_of_the_workbook_is_not_calculated_on(monkeypatch):
    """ChatGPT P1-6: 240 QQA.US and 100 QQA. The first run wrote two TAKE PROFIT rows; the second, identical, left only the 100-share one."""
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    two = lots() + [["QQA", "Invented", "USD", "Active", days(N)[N - 3].isoformat(), "100", "100"]]
    b = book(two)
    for later in (0 * H, H):
        said, _row0 = run(b, served(), NOW + later, states(WEAK))
        both = rows_of(b)
        assert [(r["Symbol"], r["Action"]) for r in both] == [("QQA", "CHECK"), ("QQA.US", "CHECK")] and ledger(b) == [] and "NOT READ: 2 holding" in said
        for r in both:
            assert r["Why"] == ("NOT READ - which of the workbook's rows is this position: it holds the security under the symbols QQA and QQA.US, and one "
                                "position is written under one symbol. Until it is, neither row is calculated on") + NO_STOP
    b.tabs["_Portfolio_CostBasis"] = Sheet(lots(shares="340"))
    assert run(b, served(), NOW + 2 * H, states(WEAK))[1]["Action"] == "TAKE PROFIT" and [r["Shares"] for r in ledger(b)] == [340.0]


# ---------------------------------------------------------------- L7
def test_l7_a_class_share_and_the_share_without_the_separator_are_two_at_the_broker(monkeypatch):
    """ChatGPT P1-7: QQA-B.US in the workbook; QQA-B.US and QQAB.US at the broker, the only stop on QQAB.US. The broker's symbols were stripped
    of their separator: one holding, PART COVERED on 240 of 480."""
    for name, word in (("TFB_EXIT_STOP_CHECK", "on"), ("TFB_EXIT_CAPTURE_LOTS", "on")):
        monkeypatch.setenv(name, word)
    key = ep._plain_key
    assert key("QQA-B.US") == key("QQA.B") == key("qqa b") == "QQA-B" != key("QQAB.US") == "QQAB" and key("QQA.US") == key("QQA.N") == "QQA" != ep._their_key("QQA.N") and key("") == ""
    cap = {"ok": True, "as_of": NOW - H, "positions": {"QQA-B.US": 240.0, "QQAB.US": 240.0}, "stops": {"QQAB.US": [(85.0, 240.0)]}, "closed_today": {},
           "lots": {"QQAB.US": {"qty": 240.0, "avg": 100.0, "ccy": "USD"}}}
    lost = [100.0] * (N - 1) + [100.0]
    charts = {"QQA-B": chart("QQA-B", lost, lost=(N - 1,)), "QQAB": chart("QQAB", lost, lost=(N - 1,))}
    b = book(_respelled(lots(), "QQA-B.US"))
    said, _row0 = run(b, serve(**charts), capture=cap)
    seen = {r["Symbol"]: r for r in rows_of(b)}
    assert sorted(seen) == ["QQA-B.US", "QQAB.US"] and "NOT READ: 2 holding" in said
    assert (seen["QQA-B.US"]["Qty"], seen["QQA-B.US"]["Action"], seen["QQA-B.US"]["Stop check"]) == ("240", "CHECK", "NO STOP")
    assert (seen["QQAB.US"]["Qty"], seen["QQAB.US"]["Action"]) == ("240", "CHECK") and "PROVISIONAL" in seen["QQAB.US"]["Why"]
    assert "PART COVERED" not in seen["QQA-B.US"]["Why"] + seen["QQAB.US"]["Why"]
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "off")                                         # 1.15.0: the two were one
    assert key("QQA-B.US") == key("QQAB.US") == "QQAB"


# ---------------------------------------------------------------- L8
def test_l8_the_order_cell_counts_as_the_verification_does():
    """ChatGPT P1-8: 'stop 85.00 working on 150 share(s) of 240' with 120 held at IBKR; and 'working' on a capture that confirms nothing."""
    h = {"symbol": "QQA.US", "action": "CHECK", "qty": 240, "stop": 100.30, "last": 104.0, "broker_stop": 85.0, "broker_cover": 150.0, "broker_qty": 120,
         "at_broker": True, "exit_not_read": True}
    assert tap._holding_order(h, 1.0) == "stop 85.00 working on 150 share(s), 30 more than the 120 held at IBKR"
    assert tap._holding_order(dict(h, broker_qty=480, broker_cover=260.0), 1.0) == "stop 85.00 working on 260 share(s) of the 480 held at IBKR"
    assert tap._holding_order(dict(h, broker_qty=120, broker_cover=120.0), 1.0) == "stop 85.00 working on 120 share(s), all 120 held at IBKR"
    assert tap._holding_order(dict(h, broker_qty=240, broker_cover=120.0), 1.0) == "stop 85.00 working on 120 share(s) of 240"      # the workbook's count is the broker's
    late = "the newest IBKR capture is 3.0 h old while the US session is open (limit 2.0 h in a session)"
    assert tap._holding_order(dict(h, broker_qty=240, broker_cover=120.0, cover_unknown=late), 1.0) == "stop orders at IBKR not known (%s)" % late
    assert "working" not in tap._holding_order(dict(h, cover_unknown=late), 1.0)
    read = dict(h, exit_not_read=False, broker_qty=239, broker_cover=240.0)                # a row that was read: the count, and the level beside it
    assert tap._holding_order(read, 1.0) == "stop 85.00 working on 240 share(s), 1 more than the 239 held at IBKR, below the plan's 100.30"


# ---------------------------------------------------------------- L9
def test_l9_a_count_at_the_broker_that_is_not_the_issuances_suspends_its_repetition(monkeypatch):
    """ChatGPT, on the first question: TAKE PROFIT on 240; a fresh capture shows 120 at IBKR while the workbook still holds 240 - the half sale
    may be done. The page repeated the TAKE PROFIT."""
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    monkeypatch.setenv("TFB_EXIT_STOP_CHECK", "on")
    b = book()
    assert run(b, served(), states=states(WEAK), capture=broker())[1]["Action"] == "TAKE PROFIT"
    first = ledger(b)
    said, row = run(b, served(), NOW + H, states(WEAK), broker(NOW + H, 120.0, 100.30))
    assert (row["Qty"], row["Action"], row["Stop"]) == ("240", "CHECK", "100.30") and ledger(b) == first
    assert row["Why"].startswith("NOT READ - what became of the TAKE PROFIT this page issued on the close of 2026-11-10: it was issued on 240 share(s) and the "
                                 "workbook still holds 240 and IBKR holds 120, and this page does not read the broker's executions. Verify what was sold")
    assert run(b, served(), NOW + 2 * H, states(WEAK), broker(NOW + 2 * H))[1]["Action"] == "TAKE PROFIT"       # 240 there again: the same instruction
    gone = dict(broker(NOW + 3 * H), positions={}, stops={}, closed_today={"QQA.US": True})                      # all of it sold at the broker
    said, row = run(b, served(), NOW + 3 * H, states(WEAK), gone)
    assert row["Action"] == "CHECK" and "IBKR holds 0" in row["Why"] and row["Stop check"] == "SOLD AT BROKER"
    said = ep.issued_on_close
    rows = [dict(_row(action="TAKE PROFIT", tp="yes", to="2026-11-10"), Shares=240.0)]
    assert said(rows, "QQA.US", D(2026, 11, 10), 240, 240.0) == said(rows, "QQA.US", D(2026, 11, 10), 240, None) == ""
    assert "the workbook still holds 240 and IBKR holds 120" in said(rows, "QQA.US", D(2026, 11, 10), 240, 120.0)
    assert said(rows, "QQA.US", D(2026, 11, 10), 120, 120.0) == ISSUED % (240, 120)


# ---------------------------------------------------------------- M1
def test_m1_a_class_share_only_the_broker_holds_is_a_row_under_any_spelling(monkeypatch):
    """ChatGPT P1-1 on 2cedd9e9, a regression: QQAB.US in the workbook, QQAB.US and QQA-B.US at the broker, the only stop on QQAB.US. With the
    two no longer added up, QQA-B.US was 'booked' by nothing - and the hyphenated class was no share to capture_lots: it was on no row at all."""
    for name, word in (("TFB_EXIT_STATE", "enforce"), ("TFB_EXIT_STOP_CHECK", "on"), ("TFB_EXIT_CAPTURE_LOTS", "on")):
        monkeypatch.setenv(name, word)
    flat = [100.0] * N
    for spelled, asked in (("QQA-B.US", "QQA-B"), ("QQA.B", "QQA.B"), ("QQA B.US", "QQA B")):
        cap = {"ok": True, "as_of": NOW - H, "positions": {"QQAB.US": 240.0, spelled: 240.0}, "stops": {"QQAB.US": [(91.0, 240.0)]}, "closed_today": {},
               "lots": {"QQAB.US": {"qty": 240.0, "avg": 100.0, "ccy": "USD"}, spelled: {"qty": 240.0, "avg": 100.0, "ccy": "USD"}}}
        b = book(_respelled(lots(), "QQAB.US"))
        run(b, serve(**{"QQAB": chart("QQAB", flat), asked: chart(asked, flat)}), states=states(WEAK), capture=cap)
        seen = rows_of(b)
        assert len(seen) == 2, spelled
        booked, other = [r for r in seen if r["Symbol"] == "QQAB.US"][0], [r for r in seen if r["Symbol"] != "QQAB.US"][0]
        assert (booked["Qty"], booked["Action"], booked["Stop check"]) == ("240", "HOLD", "ALIGNED"), spelled
        assert (other["Qty"], other["Stop check"]) == ("240", "NO STOP") and "PROVISIONAL" in other["Why"], spelled
    share = ep._SHARE_CLASS_RE.match
    assert all(share(x) for x in ("QQA.US", "QQA.B.US", "QQA-B.US", "QQA B.US", "QQA.B", "QQA-B", "QQA B"))
    assert not any(share(x) for x in ("QQA", "QQA 251219C00100000", "QQA-B-C.US", "", "QQA.BCD", "QQA_B.US"))
    assert all(share(x) for x in ("QQA.US", "QQA.B.US", "QQA.B")) and not ep._SHARE_RE.match("QQA-B.US")      # 1.15.0's, kept for off


# ---------------------------------------------------------------- M2
class Ranged(Sheet):
    """A sheet that gives the rows a range asks for and no others: 'A1:Z600' ends on row 600, 'A1:Z' at the last row."""
    def get(self, rng):
        m = re.match(r"^[A-Z]+(\d+):[A-Z]+(\d*)$", rng)
        rows = Sheet.get(self, rng)
        return rows[int(m.group(1)) - 1: int(m.group(2)) if m.group(2) else None]


def test_m2_every_row_of_the_lots_is_read(monkeypatch):
    """ChatGPT P1-2: the lots were read to row 600. With 240 QQA.US on row 2 and 100 QQA on row 601 the guard of L6 saw one symbol: TAKE PROFIT
    on 240, written."""
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    idle = [["QQZ.US", "Invented", "USD", "Closed", "2026-01-05", "10", "1"]] * 598
    far = lots() + idle + [["QQA", "Invented", "USD", "Active", days(N)[N - 3].isoformat(), "100", "100"]]
    assert len(far) == 601 and far[600][0] == "QQA"
    b = book()
    b.tabs["_Portfolio_CostBasis"] = Ranged(far)
    said, _row0 = run(b, served(), states=states(WEAK))
    assert [(r["Symbol"], r["Action"]) for r in rows_of(b)] == [("QQA", "CHECK"), ("QQA.US", "CHECK")] and ledger(b) == []
    same = lots() + idle + [["QQA.US", "Invented", "USD", "Active", days(N)[N - 3].isoformat(), "100", "100"]]
    b.tabs["_Portfolio_CostBasis"] = Ranged(same)                                          # the same symbol on both rows: one position
    said, row = run(b, served(), NOW + H, states(WEAK))
    assert (row["Qty"], row["Action"]) == ("340", "TAKE PROFIT") and [r["Shares"] for r in ledger(b)] == [340.0]
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "off")                                         # 1.15.0 read 600 rows
    c = book()
    c.tabs["_Portfolio_CostBasis"] = Ranged(far)
    assert run(c, served(), states=states(WEAK))[1]["Qty"] == "240"


# ---------------------------------------------------------------- M3
def test_m3_an_adjusted_close_cell_of_any_shape_stops_no_other_holding(monkeypatch):
    """ChatGPT P1-3, a regression: with the adjusted closes of one chart a number instead of a list, unadjusted_days() raised and the run
    ended: no holding was refreshed, and both earlier instructions stood."""
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    two = lots() + [["QQB.US", "Invented", "USD", "Active", days(N)[N - 3].isoformat(), "100", "240"]]
    b = book(two)
    run(b, serve(QQA=chart("QQA", RISE), QQB=chart("QQB", RISE)), states=states(WEAK))
    assert [(r["Symbol"], r["Action"]) for r in rows_of(b)] == [("QQA.US", "TAKE PROFIT"), ("QQB.US", "TAKE PROFIT")]
    for odd in (42, "x", {"a": 1}, None, [None] * (N + 1), [[1.0]] * (N + 1)):
        torn = chart("QQA", RISE + [111.0])
        if odd is None:
            torn["chart"]["result"][0]["indicators"]["adjclose"] = odd
        else:
            torn["chart"]["result"][0]["indicators"]["adjclose"][0]["adjclose"] = odd
        assert ep.unadjusted_days(torn) is None, odd
        said, _row0 = run(b, serve(QQA=torn, QQB=chart("QQB", RISE + [89.0])), NOW + 24 * H, states(WEAK, N + 1))
        seen = {r["Symbol"]: r for r in rows_of(b)}
        assert (seen["QQA.US"]["Action"], seen["QQB.US"]["Action"]) == ("CHECK", "SELL"), odd
        assert seen["QQA.US"]["Why"].startswith("NOT READ - "), odd                         # a mapping there leaves parse_chart without bars, as before
        if odd == 42:
            assert "the dividend adjustment of its daily bars: the answer carries no adjusted close at all" in seen["QQA.US"]["Why"]
    for shape in ({}, {"chart": None}, {"chart": {"result": [{"timestamp": 5, "indicators": {"quote": [{}], "adjclose": [{"adjclose": [1.0]}]}}]}},
                  {"chart": {"result": [{"timestamp": ["x"], "meta": {"gmtoffset": "y"}, "indicators": {"quote": [{}], "adjclose": [{"adjclose": [1.0]}]}}]}}):
        assert ep.unadjusted_days(shape) is None


# ---------------------------------------------------------------- E11
def test_e11_the_switch(monkeypatch):
    assert ep.knobs()["evidence"] == "on"
    for word, want in (("observe", "observe"), ("OFF", "off"), ("on", "on"), ("anything", "on"), ("", "on")):
        monkeypatch.setenv("TFB_EXIT_EVIDENCE", word)
        assert ep.evidence_mode() == want


def test_e11_versions_workflows_and_pins():
    assert ep.__version__ == "1.16.1" and "1.16.0 (2026-12-23): WHAT WAS NOT READ GIVES NO ACTION" in (ep.__doc__ or "")
    assert tap.__version__ == "1.20.3" and "1.20.1: [NOT-READ]" in (tap.__doc__ or "")
    from scripts import decision_receipt as R
    pins = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("exit_plan", "1.16.1", "exit plan")' in pins and '("today_action_plan", "1.20.3", "today action plan")' in pins
    assert R.__version__ in ("1.0.1", "1.0.2", "1.0.3", "1.0.4", "1.0.5", "1.0.6", "1.0.7") and '("decision_receipt", "%s", ' % R.__version__ in pins and "v1.0.1 (2026-12-23)" in (R.__doc__ or "")
    word = "${{ vars.TFB_EXIT_EVIDENCE || 'on' }}"
    xp = yaml.safe_load((ROOT / ".github/workflows/exit_plan.yml").read_text(encoding="utf-8"))
    assert any(s.get("env", {}).get("TFB_EXIT_EVIDENCE") == word for j in xp["jobs"].values() for s in j["steps"])
    env = yaml.safe_load((ROOT / ".github/workflows/today_action_plan.yml").read_text(encoding="utf-8"))["jobs"]["today_plan"]["steps"][-1]["env"]
    assert env["TFB_EXIT_EVIDENCE"] == word and "TFB_EXIT_EVIDENCE" in env["RECEIPT_SETTINGS"].split()
    assert "tests/test_exit_plan_v1160_evidence.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
