"""scripts/exit_plan.py 1.16.0: the last close. Invented symbols (QQ...).

On 23 Dec 2026 at 07:31 Riyadh the provider's daily bar of 22 Dec carried an open, a high, a low and NO close on every US share and
on the market's fund, while its closing quote was whole. The bar was dropped, the page went back to the close of 21 Dec, the market's
state went back a day with it, and a TAKE PROFIT issued on the close of 22 Dec became a RAISE STOP on the close before it.

  Q1  the night of 23 Dec: the last bar without a close takes the provider's closing quote of that day
  Q2  nothing else is filled in: a quote of another day, a price outside the range, a bar without a high or a low
  Q3  a close of the bar's own is never replaced; an older bar without a close stays out; a whole bar of the same day stays
  Q4  a session that is still open: the quote is the live price and no close
  Q5  every reader of the parser takes the same close
  Q6  the last session the calendar has closed
  Q7  a US share whose bars end before it: no action on the older close; a SELL that was due stays; observe and off
  Q8  the run: the same page as a whole bar gives; without a quote CHECK, and the action comes when the close does
  Q9  the market's states that end before that session are not used
  Q10 the switch, the workflows, the pin
"""
import datetime as dt
import json
import re
from pathlib import Path

import pytest
import yaml

from scripts import exit_plan as ep
from tests.test_exit_plan import Book, Resp, Sheet, days, mk

ROOT = Path(__file__).resolve().parents[1]
UTC, D = dt.timezone.utc, dt.date


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for name in list(__import__("os").environ):
        if name.startswith("TFB_EXIT_") or name == "TFB_CORPORATE_OFFERS_FILE":
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("TFB_EXIT_PLAN", "on")
    monkeypatch.setattr(ep, "_SLEEP", lambda s: None)


def _utc(day, hour, minute=0, month=12):
    return dt.datetime(2026, month, day, hour, minute, tzinfo=UTC)


def _stamp(day, hour=14, minute=30):
    return int(dt.datetime(day.year, day.month, day.day, hour, minute, tzinfo=UTC).timestamp())


def night(symbol="QQA", close=None, price=50.41, at=None, high=50.85, low=50.13, opened=50.45, adj=True, off=-18000, period=None):
    """Three sessions (18, 21, 22 Dec). The last bar as the provider gave it that night: an open, a high, a low, and `close`."""
    meta = {"symbol": symbol, "gmtoffset": off, "regularMarketPrice": price, "regularMarketTime": int((at or _utc(22, 21)).timestamp())}
    if period:
        meta["currentTradingPeriod"] = {"regular": {"start": int(period[0].timestamp()), "end": int(period[1].timestamp())}}
    q = {"open": [49.0, 50.0, opened], "high": [49.6, 50.4, high], "low": [48.8, 49.9, low], "close": [49.5, 50.21, close]}
    ind = {"quote": [q]}
    if adj:
        ind["adjclose"] = [{"adjclose": [49.5 * 0.98, 50.21, close]}]
    return {"chart": {"result": [{"meta": meta, "timestamp": [_stamp(D(2026, 12, d)) for d in (18, 21, 22)], "indicators": ind}]}}


def opener_of(payload):
    return lambda _req, _timeout: Resp(json.dumps(payload).encode())


# ---------------------------------------------------------------- Q1
def test_q1_the_night_of_23_december():
    bars = ep.parse_chart(night())
    assert [b[0] for b in bars] == [D(2026, 12, 18), D(2026, 12, 21), D(2026, 12, 22)] and bars.quote_close == D(2026, 12, 22)
    assert bars[-1] == (D(2026, 12, 22), 50.45, 50.85, 50.13, 50.41, 1.0)                   # the quote, unadjusted
    assert bars[0][5] == pytest.approx(0.98) and bars[0][4] == pytest.approx(49.5 * 0.98)   # the older bars keep their factor
    done, live = ep.split_open_session(night(), bars, _utc(23, 4, 31).timestamp(), "QQA")
    assert [b[0].day for b in done] == [18, 21, 22] and live is None and done.quote_close == D(2026, 12, 22)
    got, live = ep.fetch_bars("QQA", opener_of(night()), _utc(23, 4, 31).timestamp())
    assert got[-1][4] == 50.41 and got.quote_close == D(2026, 12, 22)
    assert ep.quote_close(night()) == (D(2026, 12, 22), 50.41)


# ---------------------------------------------------------------- Q2
@pytest.mark.parametrize("why,change", [
    ("the quote is of the day before", {"at": _utc(21, 21)}),
    ("the quote is of the next morning", {"at": _utc(23, 9, 5)}),
    ("the price is above the day's high", {"price": 50.85 * 1.002}),
    ("the price is under the day's low", {"price": 50.13 * 0.998}),
    ("no price", {"price": None}), ("a price of nothing", {"price": 0}), ("a price that is no number", {"price": "x"}),
    ("a price that is not finite", {"price": float("nan")}), ("a price that is a yes", {"price": True}),
    ("no high", {"high": None}), ("no low", {"low": None}), ("no open", {"opened": None}), ("a high under the low", {"high": 50.0, "price": 50.1}),
])
def test_q2_nothing_else_is_filled_in(why, change):
    p = night(**change)
    bars = ep.parse_chart(p)
    assert [b[0].day for b in bars] == [18, 21] and bars.quote_close is None and ep.quote_close(p) is None, why


def test_q2_a_rounding_of_the_range_is_inside_it_and_a_payload_without_its_parts_is_none():
    assert ep.parse_chart(night(price=50.85 * 1.0005))[-1][4] == pytest.approx(50.85 * 1.0005)
    assert ep.parse_chart(night(price=50.13 * 0.9995)).quote_close == D(2026, 12, 22)
    for p in ({}, None, {"chart": {"result": []}}, {"chart": {"result": [{"meta": {}, "timestamp": [], "indicators": {"quote": [{}]}}]}}):
        assert ep.quote_close(p) is None
    bare = night()
    del bare["chart"]["result"][0]["meta"]["regularMarketTime"]
    assert ep.quote_close(bare) is None and len(ep.parse_chart(bare)) == 2


# ---------------------------------------------------------------- Q3
def test_q3_a_close_of_its_own_is_never_replaced():
    whole = ep.parse_chart(night(close=50.40))
    assert whole[-1][4] == 50.40 and whole.quote_close is None                            # the bar's own, though the quote says 50.41
    for bad in (0, -1.0, "x"):                                                            # a close that is worth nothing is dropped, not replaced
        bars = ep.parse_chart(night(close=bad, adj=False))
        assert [b[0].day for b in bars] == [18, 21] and bars.quote_close is None


def test_q3_an_older_bar_without_a_close_stays_out():
    p = night(close=50.40)
    p["chart"]["result"][0]["indicators"]["quote"][0]["close"][1] = None                  # 21 Dec
    bars = ep.parse_chart(p)
    assert [b[0].day for b in bars] == [18, 22] and bars.quote_close is None


def test_q3_a_whole_bar_of_the_same_day_stays():
    p = night()
    r = p["chart"]["result"][0]
    r["timestamp"] = [_stamp(D(2026, 12, 21)), _stamp(D(2026, 12, 22)), _stamp(D(2026, 12, 22), 21, 0)]      # the day twice: whole, then without a close
    r["indicators"]["quote"][0]["close"] = [50.21, 50.40, None]
    r["indicators"]["adjclose"][0]["adjclose"] = [50.21, 50.40, None]
    bars = ep.parse_chart(p)
    assert [(b[0].day, b[4]) for b in bars] == [(21, 50.21), (22, 50.40)] and bars.quote_close is None


# ---------------------------------------------------------------- Q4
def test_q4_a_session_still_open_gives_a_live_price_and_no_close():
    p = night(price=50.30, at=_utc(22, 20))
    bars = ep.parse_chart(p)
    done, live = ep.split_open_session(p, bars, _utc(22, 20, 0).timestamp(), "QQA")       # an hour before the close, by the calendar
    assert [b[0].day for b in done] == [18, 21] and live == 50.30 and done.quote_close is None
    done, live = ep.split_open_session(p, bars, _utc(22, 21, 0).timestamp(), "QQA")
    assert [b[0].day for b in done] == [18, 21, 22] and live is None and done.quote_close == D(2026, 12, 22)
    other = night("5555.SR", price=50.30, at=_utc(22, 11), off=10800, period=(_utc(22, 7), _utc(22, 12)))      # another venue keeps the provider's hours
    bars = ep.parse_chart(other)
    done, live = ep.split_open_session(other, bars, _utc(22, 11).timestamp(), "5555.SR")
    assert len(done) == 2 and live == 50.30 and done.quote_close is None
    done, live = ep.split_open_session(other, bars, _utc(22, 13).timestamp(), "5555.SR")
    assert len(done) == 3 and live is None and done.quote_close == D(2026, 12, 22)


# ---------------------------------------------------------------- Q5
def test_q5_every_reader_of_the_parser_takes_the_same_close():
    from scripts import holding_read as hr
    from scripts import market_regime as mr
    p, ts = night("SPY", price=50.41), _utc(23, 4, 31).timestamp()
    assert [b[4] for b in ep.fetch_bars("SPY", opener_of(p), ts)[0]][-1] == 50.41
    assert mr._bars("SPY", opener_of(p), ts)[-1][:1] == (D(2026, 12, 22),) and mr._bars("SPY", opener_of(p), ts)[-1][4] == 50.41
    assert hr.fetch_history("SPY", opener_of(p), "1y", ts)[-1][0] == D(2026, 12, 22)
    lost = night("SPY", at=_utc(21, 21))                                                  # without a quote of that day all three end a day earlier
    assert ep.fetch_bars("SPY", opener_of(lost), ts)[0][-1][0] == mr._bars("SPY", opener_of(lost), ts)[-1][0] == D(2026, 12, 21)


# ---------------------------------------------------------------- Q6
@pytest.mark.parametrize("now,want", [(_utc(23, 4, 31), D(2026, 12, 22)), (_utc(22, 20, 59), D(2026, 12, 21)), (_utc(22, 21), D(2026, 12, 22)),
                                      (_utc(24, 17, 59), D(2026, 12, 23)), (_utc(24, 18), D(2026, 12, 24)), (_utc(25, 22), D(2026, 12, 24)),
                                      (_utc(27, 12), D(2026, 12, 24)), (_utc(28, 20, 59), D(2026, 12, 24)), (_utc(28, 21), D(2026, 12, 28))])
def test_q6_the_last_session_the_calendar_has_closed(now, want):
    assert ep.last_close_due(now) == want


# ---------------------------------------------------------------- Q7
def _res(action="HOLD", bars_to=D(2026, 12, 21), ok=True):
    return {"ok": ok, "action": action, "bars_to": bars_to, "why": ["first"]}


def test_q7_no_action_on_an_older_close():
    due, on = D(2026, 12, 22), {"last_close": "on"}
    for action in ("HOLD", "RAISE STOP", "TAKE PROFIT", "REVIEW"):
        r = _res(action)
        ep.last_close_reading(r, due, None, on)
        assert r["action"] == "CHECK" and r["action_on_older_close"] == action and r["close_missing"] == due and r["ledger_ahead"] is False
        assert r["why"][0] == ("the close of 2026-12-22 was not read: the daily bars end on 2026-12-21 - no action is given on an older close "
                               "(it read %s); the stop of record stands: check the price at the broker" % action) and r["why"][1] == "first"
    r = _res("SELL")
    ep.last_close_reading(r, due, None, on)
    assert r["action"] == "SELL" and r["why"][0].endswith("the sale was due on that older close and stays") and r["close_missing"] == due
    assert r["ledger_ahead"] is False


def test_q7_a_row_that_has_its_close_another_market_and_a_row_without_levels_are_left():
    for r, due in ((_res(bars_to=D(2026, 12, 22)), D(2026, 12, 22)), (_res(), None), (_res(ok=False), D(2026, 12, 22)), (_res(bars_to=None), D(2026, 12, 22))):
        before = json.dumps(r, default=str)
        ep.last_close_reading(r, due, None, {"last_close": "on"})
        assert json.dumps(r, default=str) == before


def test_q7_observe_writes_the_words_and_off_is_the_page_before():
    r = _res("RAISE STOP")
    ep.last_close_reading(r, D(2026, 12, 22), None, {"last_close": "observe"})
    assert r["action"] == "RAISE STOP" and r["why"][0].startswith("[observe] the close of 2026-12-22 was not read") and r["close_missing"]
    r = _res("RAISE STOP")
    ep.last_close_reading(r, D(2026, 12, 22), None, {"last_close": "off"})
    assert r == _res("RAISE STOP")


def test_q7_a_run_never_goes_back_behind_its_own_record():
    on = {"last_close": "on"}
    for due in (None, D(2026, 12, 21)):                                                   # another market, or a calendar that asks for less
        for action in ("HOLD", "SELL", "TAKE PROFIT"):
            r = _res(action)
            ep.last_close_reading(r, due, None, on, D(2026, 12, 22))
            assert r["action"] == "CHECK" and r["ledger_ahead"] is True and r["close_missing"] == D(2026, 12, 22)
            assert r["why"][0].startswith("the close of 2026-12-22 was not read: the daily bars end on 2026-12-21 - no action is given on an older close "
                                          "(it read %s), and this page had already read the later one" % action)
    r = _res("HOLD", bars_to=D(2026, 12, 22))
    ep.last_close_reading(r, D(2026, 12, 22), None, on, D(2026, 12, 22))
    assert r == _res("HOLD", bars_to=D(2026, 12, 22))
    r = _res("HOLD")
    ep.last_close_reading(r, D(2026, 12, 22), None, on, D(2026, 12, 18))                  # the calendar asks for more than the record
    assert r["action"] == "CHECK" and r["ledger_ahead"] is False and r["close_missing"] == D(2026, 12, 22)
    r = _res("SELL")
    ep.last_close_reading(r, None, None, {"last_close": "observe"}, D(2026, 12, 22))
    assert r["action"] == "SELL" and "ledger_ahead" not in r and r["why"][0].startswith("[observe] ")


def test_q7_the_row_says_when_its_close_is_the_quote():
    r = _res(bars_to=D(2026, 12, 22))
    ep.last_close_reading(r, D(2026, 12, 22), D(2026, 12, 22), {"last_close": "on"})
    assert r["action"] == "HOLD" and r["quote_close"] == D(2026, 12, 22) and "close_missing" not in r
    assert r["why"] == ["first", "the close of 2026-12-22 is the provider's closing quote: its daily bar carried no close"]
    r = _res(bars_to=D(2026, 12, 21))                                                     # the quoted day is not this row's last bar
    ep.last_close_reading(r, None, D(2026, 12, 22), {"last_close": "on"})
    assert "quote_close" not in r and r["why"] == ["first"]


# ---------------------------------------------------------------- Q8: the run
NOW = dt.datetime(2026, 11, 11, 4, 30, tzinfo=UTC)                                        # 07:30 Riyadh; the session of 10 Nov has closed
N = 51                                                                                    # weekdays from 1 Sep to 10 Nov
CLOSES = [100.0] * (N - 2) + [104.0, 110.0]
PORT = [["Symbol", "Name", "Asset Class", "Current Price", "Forecast Price (1M)", "Forecast Reliability Score"], ["QQA.US", "Invented", "Equity", 110, "", ""]]
LOTS = [["Symbol", "Name", "Ccy", "Status", "Buy Date", "Buy Price", "Shares"], ["QQA.US", "Invented", "USD", "Active", days(N)[N - 3].isoformat(), "100", "240"]]
PLAN = [["Plan Date", "Kind", "Symbol", "Entry", "Qty", "Stop", "Status", "Ccy"]]


def served(last="whole"):
    """The provider's answer for QQA: `whole`, `quoted` (no close on the last bar, a closing quote of that day) or `lost` (no close, a quote of the day before)."""
    bars = mk(CLOSES, 0.015)
    assert bars[-1][0] == D(2026, 11, 10)
    q = {"open": [b[1] for b in bars], "high": [b[2] for b in bars], "low": [b[3] for b in bars], "close": [b[4] for b in bars]}
    meta = {"symbol": "QQA", "gmtoffset": -18000, "regularMarketPrice": 110.0, "regularMarketTime": int(_utc(10, 21, month=11).timestamp())}
    if last != "whole":
        q["close"][-1] = None
    if last == "lost":
        meta["regularMarketTime"] = int(_utc(9, 21, month=11).timestamp())
    payload = {"chart": {"result": [{"meta": meta, "timestamp": [_stamp(b[0]) for b in bars], "indicators": {"quote": [q]}}]}}

    def opener(req, _timeout):
        if req.full_url.split("/chart/")[1].split("?")[0] != "QQA":
            e = Exception("404")
            e.code = 404
            raise e
        return Resp(json.dumps(payload).encode())
    return opener


def book():
    return Book({"_Portfolio_CostBasis": Sheet(LOTS), "My_Portfolio": Sheet(PORT), "_Daily_Plan": Sheet(PLAN)})


def page_of(b):
    rows = b.tabs["Exit_Plan"].values
    top = [i for i, r in enumerate(rows) if re.match(r"^HOLDINGS \(\d+\)", str(r[0]))][0]
    return rows[3][0], dict(zip(rows[top + 1], rows[top + 2]))


def run(b, last, now=NOW):
    assert ep.run(False, False, book=b, now=now, opener=served(last), mailer=lambda *a: None) == 0
    return page_of(b)


def test_q8_the_same_page_as_a_whole_bar_gives():
    said, whole = run(book(), "whole")
    assert (whole["Action"], whole["Last close"]) == ("TAKE PROFIT", "110.00") and "closing quote" not in said + whole["Why"]
    said, quoted = run(book(), "quoted")
    assert "last close from the provider's closing quote: 1 holding" in said and "NOT READ" not in said
    assert quoted["Why"].endswith("the close of 2026-11-10 is the provider's closing quote: its daily bar carried no close")
    for col in ("Action", "Last close", "Stop", "Was", "Target", "Highest close", "Gain at high (R)", "P/L %"):
        assert quoted[col] == whole[col], col


def test_q8_the_night_itself_a_take_profit_does_not_become_the_action_of_the_close_before(capsys):
    b = book()
    assert run(b, "whole")[1]["Action"] == "TAKE PROFIT"                                  # 21:41 UTC, after the close
    later = NOW + dt.timedelta(hours=2)
    assert run(b, "quoted", later)[1]["Action"] == "TAKE PROFIT"                          # the bar has lost its close: the same close, the same action
    said, row = run(b, "lost", later)                                                     # and the quote too
    assert row["Action"] == "CHECK" and row["Last close"] == "104.00" and "THE LAST CLOSE WAS NOT READ: 1 holding" in said
    assert row["Why"].startswith("the close of 2026-11-10 was not read: the daily bars end on 2026-11-09 - no action is given on an older close (it read ")
    assert "last close (1.16.0, on): 0 from the provider's closing quote, 1 not read" in capsys.readouterr().out
    assert "and this page had already read the later one" in row["Why"]
    led = b.tabs["_Exit_Plan"].values
    assert len(led) == 2 and (led[-1][2], led[-1][13], led[-1][15], led[-1][12]) == ("QQA.US", "TAKE PROFIT", "2026-11-10", "yes")      # the record of the later close stays
    assert run(b, "whole", later)[1]["Action"] == "TAKE PROFIT"                           # the close is read again: the same action
    assert len(b.tabs["_Exit_Plan"].values) == 2


def test_q8_the_ledger_as_that_night_left_it_gives_the_action_again(monkeypatch):
    """1.15.0 on 23 Dec: the run on the older close replaced the row of the TAKE PROFIT and carried its 'yes'. The close comes back: TAKE PROFIT."""
    b = book()
    monkeypatch.setenv("TFB_EXIT_LAST_CLOSE", "off")
    assert run(b, "whole")[1]["Action"] == "TAKE PROFIT"
    assert run(b, "lost", NOW + dt.timedelta(hours=4))[1]["Action"] not in ("TAKE PROFIT", "CHECK")
    left = b.tabs["_Exit_Plan"].values[-1]
    assert (left[12], left[15]) == ("yes", "2026-11-09") and left[13] != "TAKE PROFIT" and float(left[7]) < float(left[4]) + float(left[9])
    assert not ep.tp1_issued(dict(zip(ep.LEDGER_HEADERS, left)))
    monkeypatch.setenv("TFB_EXIT_LAST_CLOSE", "on")
    said, row = run(b, "quoted", NOW + dt.timedelta(hours=6))
    assert row["Action"] == "TAKE PROFIT" and row["Last close"] == "110.00" and "closing quote: 1 holding" in said
    now = b.tabs["_Exit_Plan"].values[-1]
    assert (now[12], now[13], now[15]) == ("yes", "TAKE PROFIT", "2026-11-10") and ep.tp1_issued(dict(zip(ep.LEDGER_HEADERS, now)))
    b.tabs["_Exit_Plan"].values[-1] = list(left)                                           # and whatever the switch says: the memory is read the same
    monkeypatch.setenv("TFB_EXIT_LAST_CLOSE", "off")
    assert run(b, "whole", NOW + dt.timedelta(hours=7))[1]["Action"] == "TAKE PROFIT"


def test_q8_a_word_of_the_ledger_counts_when_the_row_can_carry_it():
    row = {"TP1 Reached": "yes", "Action": "HOLD", "Highest Close": 50.21, "Entry": 45.0, "R": 5.4}
    assert not ep.tp1_issued(row) and ep.tp1_issued(dict(row, **{"Highest Close": 50.4})) and ep.tp1_issued(dict(row, Action="TAKE PROFIT"))
    assert ep.tp1_issued(dict(row, **{"Highest Close": 50.3955})) and not ep.tp1_issued(dict(row, **{"Highest Close": 50.39}))      # the fourth decimal of a stored figure
    assert ep.tp1_issued(dict(row, R="")) and ep.tp1_issued({"TP1 Reached": "yes"}) and not ep.tp1_issued(dict(row, **{"TP1 Reached": "no", "Highest Close": 40}))
    led = [dict(Date="2026-12-22", Lot="L", Stop=41.0, **{"Bars To": "2026-12-21", "TP1 Reached": "no", "Action": "HOLD"}),
           dict(row, Date="2026-12-23", Lot="L", Stop=45.1, **{"Bars To": "2026-12-21"})]
    got = ep.prior_row(led, "L", D(2026, 12, 23), D(2026, 12, 22))
    assert (got["TP1 Reached"], got["TP1 Today"], got["TP1 Before"]) == ("no", "no", "no") and got["Stop"] == 45.1     # the stop never moves down
    led[1].update({"Highest Close": 50.41, "Action": "TAKE PROFIT", "Bars To": "2026-12-22"})
    got = ep.prior_row(led, "L", D(2026, 12, 23), D(2026, 12, 22))
    assert (got["TP1 Reached"], got["TP1 Today"], got["TP1 Before"]) == ("yes", "yes", "no")
    got = ep.prior_row(led, "L", D(2026, 12, 24), D(2026, 12, 23))
    assert (got["TP1 Today"], got["TP1 Before"]) == ("no", "yes")                          # issued once


def test_q8_without_a_quote_from_the_first_run_and_the_action_comes_when_the_close_does(monkeypatch):
    b = book()
    said, row = run(b, "lost")
    assert row["Action"] == "CHECK" and "NOT READ: 1 holding" in said
    assert run(b, "quoted")[1]["Action"] == "TAKE PROFIT"
    monkeypatch.setenv("TFB_EXIT_LAST_CLOSE", "observe")
    said, seen = run(book(), "lost")
    assert seen["Action"] != "CHECK" and seen["Why"].startswith("[observe] the close of 2026-11-10 was not read") and "NOT READ: 1 holding (observe)" in said
    monkeypatch.setenv("TFB_EXIT_LAST_CLOSE", "off")
    said, off = run(book(), "lost")
    assert off["Action"] == seen["Action"] and "was not read" not in off["Why"] + said    # 1.15.0, value for value


# ---------------------------------------------------------------- Q9
def test_q9_states_that_end_before_the_last_closed_session_are_not_used(monkeypatch, capsys):
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    calm = {"state": "calm", "rising": True, "deep": False, "label": "calm"}
    old = {"ok": True, "by_day": {d: dict(calm) for d in days(N)[:-1]}, "last": days(N)[-2]}
    assert ep.run(False, False, book=book(), now=NOW, opener=served("whole"), mailer=lambda *a: None, states=old) == 0
    out = capsys.readouterr().out
    assert "US market state: read to 2026-11-09, the session of 2026-11-10 has closed" in out
    assert "US market states not read (the market's close of 2026-11-10 was not read): the state rule changes nothing this run" in out
    whole = {"ok": True, "by_day": {d: dict(calm) for d in days(N)}, "last": days(N)[-1]}
    assert ep.run(False, False, book=book(), now=NOW, opener=served("whole"), mailer=lambda *a: None, states=whole) == 0
    out = capsys.readouterr().out
    assert "has closed" not in out and "US market state: " in out and "on 2026-11-10" in out
    monkeypatch.setenv("TFB_EXIT_LAST_CLOSE", "observe")                                  # observe: said, and the states are used
    assert ep.run(False, False, book=book(), now=NOW, opener=served("whole"), mailer=lambda *a: None, states=old) == 0
    out = capsys.readouterr().out
    assert "the session of 2026-11-10 has closed (last close observe)" in out and "changes nothing this run" not in out


# ---------------------------------------------------------------- Q10
def test_q10_the_switch(monkeypatch):
    assert ep.knobs()["last_close"] == "on"
    for word, want in (("observe", "observe"), ("OFF", "off"), ("on", "on"), ("anything", "on"), ("", "on")):
        monkeypatch.setenv("TFB_EXIT_LAST_CLOSE", word)
        assert ep.last_close_mode() == want


def test_q10_version_workflows_and_pin():
    assert ep.__version__ == "1.16.0" and "1.16.0 (2026-12-23): THE LAST CLOSE" in (ep.__doc__ or "")
    assert '("exit_plan", "%s", "exit plan")' % ep.__version__ in (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    word = "${{ vars.TFB_EXIT_LAST_CLOSE || 'on' }}"
    xp = yaml.safe_load((ROOT / ".github/workflows/exit_plan.yml").read_text(encoding="utf-8"))
    assert any(s.get("env", {}).get("TFB_EXIT_LAST_CLOSE") == word for j in xp["jobs"].values() for s in j["steps"])
    tap = yaml.safe_load((ROOT / ".github/workflows/today_action_plan.yml").read_text(encoding="utf-8"))
    env = tap["jobs"]["today_plan"]["steps"][-1]["env"]
    assert env["TFB_EXIT_LAST_CLOSE"] == word and "TFB_EXIT_LAST_CLOSE" in env["RECEIPT_SETTINGS"].split()
    assert "tests/test_exit_plan_v1160_last_close.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
