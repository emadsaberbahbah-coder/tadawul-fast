"""[COVER-CONFIRMED] - ibkr_capture 1.5.0, exit_plan 1.14.0, today_action_plan 1.16.1.

Outside review R4 (ChatGPT, 11 Dec 2026), question B1: the capture reader kept every status it did not know as a
working order and put a stop's whole size in place of a missing remaining size, so a stop the broker was
cancelling, or one of which most had filled, read as full protection.

The capture reader
  R1   a status that names a working order, with shares left: cover
  R2   any other status that is not a finished one: listed, and not cover - with the reason
  R3   a finished order is in neither list
  R4   the shares a stop can still sell: the remaining size, else the size less what filled, else not confirmed
  R5   an unconfirmed stop keeps its price, read or not
  R6   buys and sell limits are read as in 1.4.1 - an order that may hold cash still holds it
  R7   an order list in the broker's real shape: NEW and REPLACED stops are cover, none is in doubt
  R8   the reason names no share, amount or account, whatever the status field holds
  R9   the read line: unchanged without a doubt, a count with one
The Exit Plan
  E1   the evidence carries the unconfirmed orders, under the plain key
  E2   no confirmed stop and an unconfirmed one: NO STOP, and the sentence names the order
  E3   part of the shares confirmed: PART COVERED - the unconfirmed order does not fill the gap
  E4   fully covered and one more unconfirmed order: the word stands, the order is named
  E5   no shares at IBKR: OVER COVERED without a closing record, SOLD AT BROKER with one
  E6   BY DECISION is named too; NOT KNOWN and a row with no stop are untouched
  E6b  nothing added can be taken for another page's cue (no ';', no arrow)
  E7   without an unconfirmed order every word and sentence is the 1.13.x one
  E8   "Broker stop" reads confirmed stops only
  E9   a regular US session: the clock, summer and winter
  E10  in a session the capture must be of this session; outside one the 30 hours stand
  E11  the run: a late capture in a session makes every word NOT KNOWN; the knob, the rollback, the public log
  E12  the run: an unconfirmed stop is named on its row, and the public log names nothing
The Today Action Plan
  T1   protection counts confirmed stops; a closed position's leftover orders include the unconfirmed
  T2   a held share with an unconfirmed stop: check it first, never "place one for all shares" (Codex P2, #1242)
  T3   every other stop step on such a share is preceded by one VERIFY step; a fully covered one gets it too
  T4   in a US session this page judges its capture under the Exit Plan's own limit (Codex P2, #1242)
The lane
  L1   versions, headers, pins, the workflows' knob and the CI lane

Every symbol, price and share count here is invented.
"""
from __future__ import annotations

import datetime as dt
import itertools
import json
import re
from pathlib import Path

import pytest
import yaml

from scripts import exit_plan as ep
from scripts import ibkr_capture as ic
from scripts import today_action_plan as tap
from tests import test_exit_plan as base
from tests import test_exit_plan_v1130_stop_check as sc
from tests import test_tap_v1150_stop_word as sw

ROOT = Path(__file__).resolve().parents[1]
UTC = dt.timezone.utc
NOW = dt.datetime(2026, 12, 11, 15, 30, tzinfo=UTC)
WHY = "its status reads PENDING_CANCEL"


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for name in list(__import__("os").environ):
        if name.startswith(("TFB_EXIT_", "TFB_TAP_")) or name in ("TFB_CORPORATE_OFFERS_FILE", "TFB_IBKR_CAPTURE",
                                                                  "TFB_TODAY_PLAN"):
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("TFB_EXIT_PLAN", "on")
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "off")           # 1.16.0: this suite's bars end weeks before its clock; the rule has its own suite
    monkeypatch.setenv("TFB_TAP_LOG_DETAIL", "on")           # the Today Action Plan suites read the detailed lines
    monkeypatch.setattr(ep, "_SLEEP", lambda s: None)


NUMBER = itertools.count(1)                                       # every order that is made has its own (ibkr_capture 1.6.0)


def stop(sym, price, total, status="NEW", rem="same", cum="0", typ="STOP", side="SELL"):
    o = {"order_id": next(NUMBER), "order_type": typ, "side": side, "total_shares_qty": str(total),
         "primary_description": "%s %s %s" % ("Sell" if side == "SELL" else "Buy", total, sym),
         "secondary_description": "STP %s, GTC" % price if price is not None else "GTC"}
    if status is not None:
        o["order_status"] = status
    if rem is not None:
        o["remaining_shares_qty"] = str(total) if rem == "same" else str(rem)
    if cum is not None:
        o["cum_shares_qty"] = str(cum)
    return o


def raw(orders, positions=(("QQA", 10.0),)):
    return {"schema": "tfb.ibkr-capture/v1", "captured_at": "2026-12-11T15:05:00Z",
            "positions": {"positions": [dict({"contract_description": s, "position": q}, **(x[0] if x else {}))
                                        for s, q, *x in positions]},
            "balances": {"balances": [{"currency": "USD", "cash_balance": 1000.0, "settled_cash": 1000.0}]},
            "orders": {"orders": list(orders)}}


def read(orders, positions=(("QQA", 10.0),)):
    p = ic.parse(raw(orders, positions), None, NOW, "TFB_IBKR_Capture_20261211-180500.json")
    assert p["ok"], p["reason"]
    return p


# ----------------------------------------------------------------------------- R1
@pytest.mark.parametrize("status", ["NEW", "new", "REPLACED", "PARTIALLY_FILLED", "Partially Filled", "Submitted",
                                    "PreSubmitted", "Pre-Submitted", "Working"])
def test_r1_a_working_status_with_shares_left_is_cover(status):
    p = read([stop("QQA", "50.00", 10, status)])
    assert p["stops"] == {"QQA.US": [(50.0, 10.0)]} and p["stops_unsure"] == {}
    assert ic.stop_cover(p, "QQA.US") == (50.0, 10.0) and ic.unsure_stops(p, "QQA.US") == []


# ----------------------------------------------------------------------------- R2
@pytest.mark.parametrize("status, word", [
    ("PENDING_CANCEL", "PENDING_CANCEL"), ("Pending Cancel", "PENDING_CANCEL"), ("pending-cancel", "PENDING_CANCEL"),
    ("PENDING_REPLACE", "PENDING_REPLACE"), ("HELD", "HELD"), ("Suspended", "SUSPENDED"), ("UNKNOWN", "UNKNOWN"),
    ("NEW_CANCEL_REQUESTED", "NEW_CANCEL_REQUESTED"), ("Working (rejected)", "WORKING_REJECTED"),
    ("PENDING_SUBMIT", "PENDING_SUBMIT"), ("Pending Submit", "PENDING_SUBMIT"), ("PendingSubmit", "PENDINGSUBMIT"),
    ("PENDING_NEW", "PENDING_NEW"), ("NOT_WORKING", "NOT_WORKING"), ("Not Submitted", "NOT_SUBMITTED"),
    ("SUBMITTED_FOR_CANCEL", "SUBMITTED_FOR_CANCEL"), ("RENEWED", "RENEWED"), ("ACCEPTED", "ACCEPTED")])
def test_r2_a_status_that_does_not_name_a_working_order_is_listed_and_is_not_cover(status, word):
    p = read([stop("QQA", "50.00", 10, status)])
    assert p["stops"] == {} and ic.stop_cover(p, "QQA.US") == (None, 0)
    assert p["stops_unsure"] == {"QQA.US": [(50.0, 10.0, "its status reads %s" % word)]}
    assert ic.unsure_stops(p, "QQA.US") == [(50.0, 10.0, "its status reads %s" % word)]
    assert p["n_orders"] == 1                                    # still an order the broker lists


def test_r2b_a_status_that_is_absent_or_empty_confirms_nothing():
    for status in (None, "", "   "):
        p = read([stop("QQA", "50.00", 10, status)])
        assert p["stops"] == {} and p["stops_unsure"] == {"QQA.US": [(50.0, 10.0, "its status is not stated")]}, status
    # one confirmed and one not, on one share: only the confirmed one is cover
    p = read([stop("QQA", "50.00", 6), stop("QQA", "49.00", 4, "PENDING_CANCEL")])
    assert ic.stop_cover(p, "QQA.US") == (50.0, 6.0) and ic.unsure_stops(p, "QQA.US") == [(49.0, 4.0, WHY)]
    assert ic.unsure_stops(p, "QQB.US") == [] and ic.unsure_stops({}, "QQA.US") == []


# ----------------------------------------------------------------------------- R3
@pytest.mark.parametrize("status", ["FILLED", "Filled", "CANCELLED", "Canceled", "Api Cancelled", "EXPIRED",
                                    "Inactive", "REJECTED"])
def test_r3_a_finished_order_is_in_neither_list(status):
    p = read([stop("QQA", "50.00", 10, status)])
    assert p["stops"] == {} and p["stops_unsure"] == {} and p["n_orders"] == 0


# ----------------------------------------------------------------------------- R4
def test_r4_the_shares_a_stop_can_still_sell():
    assert read([stop("QQA", "50.00", 100, "PARTIALLY_FILLED", rem=40, cum=60)])["stops"] == {"QQA.US": [(50.0, 40.0)]}
    # no remaining size: the size less what has filled (before 1.5.0: the whole 100)
    p = read([stop("QQA", "50.00", 100, "PARTIALLY_FILLED", rem=None, cum=60)])
    assert p["stops"] == {"QQA.US": [(50.0, 40.0)]} and p["stops_unsure"] == {}
    assert read([stop("QQA", "50.00", 100, rem=None, cum=0)])["stops"] == {"QQA.US": [(50.0, 100.0)]}
    # all of it filled, whatever the status says: nothing left - neither cover nor an order that may sell
    for o in (stop("QQA", "50.00", 100, "PARTIALLY_FILLED", rem=None, cum=100),
              stop("QQA", "50.00", 100, "PENDING_CANCEL", rem=None, cum=100),
              stop("QQA", "50.00", 100, "NEW", rem=0)):
        p = read([o])
        assert p["stops"] == {} and p["stops_unsure"] == {}
    # more filled than the size: never a negative cover, and no finished order either (1.6.0: it is to be verified)
    p = read([stop("QQA", "50.00", 100, rem=None, cum=140)])
    assert p["stops"] == {} and p["stops_unsure"] == {"QQA.US": [(50.0, 100.0, "its shares contradict each other")]}
    # neither the remaining size nor the filled one: the whole size may still sell, and nothing confirms it
    p = read([stop("QQA", "50.00", 100, rem=None, cum=None)])
    assert p["stops"] == {} and p["stops_unsure"] == {"QQA.US": [(50.0, 100.0, "its remaining shares are not stated")]}
    # both doubts, in one sentence
    p = read([stop("QQA", "50.00", 100, "PENDING_CANCEL", rem=None, cum=None)])
    assert p["stops_unsure"] == {"QQA.US": [(50.0, 100.0, "its remaining shares are not stated and " + WHY)]}
    # a stated remaining size is used as given, with or without the filled one
    assert read([stop("QQA", "50.00", 100, rem=25, cum=None)])["stops"] == {"QQA.US": [(50.0, 25.0)]}
    assert read([stop("QQA", "50.00", 100, rem=40, cum=50)])["stops"] == {"QQA.US": [(50.0, 40.0)]}   # the broker's own figure


# ----------------------------------------------------------------------------- R5
def test_r5_an_unconfirmed_stop_keeps_its_price_read_or_not():
    p = read([stop("QQA", None, 10, "PENDING_CANCEL"), stop("QQA", "1,050.25", 5, "HELD"),
              dict(stop("QQA", "49.50", 3, "PENDING_CANCEL", typ="STP LMT"), secondary_description="STP LMT 49.50 49.00, GTC")])
    assert p["stops_unsure"] == {"QQA.US": [(None, 10.0, WHY), (1050.25, 5.0, "its status reads HELD"), (49.5, 3.0, WHY)]}
    assert p["stops"] == {}


# ----------------------------------------------------------------------------- R6
def test_r6_buys_and_sell_limits_are_read_as_before():
    buy = {"order_status": "PENDING_CANCEL", "order_type": "LIMIT", "side": "BUY", "total_shares_qty": "10",
           "limit_price": "20", "primary_description": "Buy 10 QQB", "secondary_description": "Limit 20.00, Day"}
    odd = dict(buy, order_status="SOMETHING_NEW_TO_US", primary_description="Buy 5 QQC", total_shares_qty="5")
    lim = {"order_status": "HELD", "order_type": "LIMIT", "side": "SELL", "total_shares_qty": "10", "limit_price": "70",
           "primary_description": "Sell 10 QQA", "secondary_description": "Limit 70.00, GTC"}
    p = read([buy, odd, lim, stop("QQA", "50.00", 10, "HELD")])
    assert p["buys"] == {"QQB.US": [(20.0, 10.0)], "QQC.US": [(20.0, 5.0)]} and p["day_buys"] == {"QQB.US": 10.0, "QQC.US": 5.0}
    # ibkr_capture 1.6.0: a sale limit whose status does not say that it works is a possible sale, kept with its share
    assert p["limits"] == {} and [(x["side"], x["symbol"], x["limit"], x["qty"]) for x in p["unread"]] == [("SELL", "QQA.US", 70.0, 10.0)]
    assert read([dict(lim, order_status="NEW")])["limits"] == {"QQA.US": [(70.0, 10.0)]}
    assert ic.reserved_usd(p) == (pytest.approx(300.0), True)     # the cash both buys may still take is held
    assert p["n_orders"] == 3 and p["stops"] == {} and list(p["stops_unsure"]) == ["QQA.US"]
    # a buy stop is a buy, whatever its status: it is never listed as a sell stop
    p = read([stop("QQD", "30.00", 10, "PENDING_CANCEL", side="BUY")])
    assert p["stops"] == {} and p["stops_unsure"] == {} and "QQD.US" in p["buys"]


# ----------------------------------------------------------------------------- R7
def test_r7_a_real_order_list_in_shape():
    """The shape of the order list the broker returns (every symbol, price and count below is invented): sell stops
    that are NEW or REPLACED, each with its remaining size, sell limits beside them, a stop that filled that day
    with its sibling limit cancelled, and one share with no order at all. REPLACED is the broker's word for an
    order edited and still working; it must stay cover."""
    orders = [stop("QQA", "61.10", 12, "REPLACED"), stop("QQB", "22.40", 30), stop("QQC", "8.05", 140),
              stop("QQD", "17.30", 60, "REPLACED"), stop("QQE", "54.00", 18, "REPLACED"),
              stop("QQF", "41.25", 55, "REPLACED"),
              {"order_status": "FILLED", "order_type": "STOP", "side": "SELL", "total_shares_qty": "40",
               "cum_shares_qty": "40", "remaining_shares_qty": "0", "primary_description": "Sold 40 QQG",
               "secondary_description": "STP 19.90, GTC"},
              {"order_status": "CANCELLED", "order_type": "LIMIT", "side": "SELL", "limit_price": "27",
               "total_shares_qty": "0", "cum_shares_qty": "0", "remaining_shares_qty": "0",
               "primary_description": "Sell 0 QQG", "secondary_description": "Limit 27.00, GTC"}]
    held = (("QQA", 12.0), ("QQB", 30.0), ("QQC", 140.0), ("QQD", 60.0), ("QQE", 18.0), ("QQF", 55.0), ("QQH", 50.0),
            ("QQG", 0.0, {"daily_pnl": -9.5}))
    p = read(orders, held)
    assert p["stops_unsure"] == {} and sorted(p["stops"]) == ["QQ%s.US" % x for x in "ABCDEF"]
    for sym, (px, q) in zip(("QQA.US", "QQB.US", "QQC.US", "QQD.US", "QQE.US", "QQF.US"),
                            ((61.1, 12.0), (22.4, 30.0), (8.05, 140.0), (17.3, 60.0), (54.0, 18.0), (41.25, 55.0))):
        assert ic.stop_cover(p, sym) == (px, q) and p["positions"][sym] == q      # each fully covered
    assert ic.stop_cover(p, "QQH.US") == (None, 0) and p["positions"]["QQH.US"] == 50.0    # the share with no stop
    assert "QQG.US" in p["closed_today"] and "QQG.US" not in p["stops"]


# ----------------------------------------------------------------------------- R8
@pytest.mark.parametrize("status", ["QQA 5,000 USD U1234567", "pending cancel 12 @ 50.25", "<b>x</b>", "١٢٣", "---",
                                    "A" * 90])
def test_r8_the_reason_names_nothing_but_a_status_word(status):
    p = read([stop("QQA", "50.00", 10, status)])
    (_px, _q, why), = p["stops_unsure"]["QQA.US"]
    assert why.startswith("its status reads ") and not re.search(r"[0-9<>@,$]", why)
    word = why[len("its status reads "):]
    assert word == "a word that is not a status" or (re.fullmatch(r"[A-Z_]{1,24}", word) and len(word) <= 24)


# ----------------------------------------------------------------------------- R9
class _Resp:
    def __init__(self, body):
        self.status_code, self._body, self.content = 200, body, json.dumps(body).encode("utf-8")

    def json(self):
        return self._body


class _Drive:
    def __init__(self, body):
        self.body = body

    def get(self, url, timeout=None, params=None):
        if url.endswith("/files"):
            return _Resp({"files": [{"id": "f1", "name": "TFB_IBKR_Capture_20261211-180500.json",
                                     "createdTime": "2026-12-11T15:05:20Z", "size": "900"}]})
        return _Resp(self.body)


def test_r9_the_read_line_is_a_count():
    said = []
    assert ic.latest(NOW, session=_Drive(raw([stop("QQA", "50.00", 10)])), folder="A" * 20, out=said.append)["ok"]
    assert said == ["IBKR capture TFB_IBKR_Capture_20261211-180500.json read: 0.4 h old, 1 position(s), 1 working order(s)"]
    said = []
    body = raw([stop("QQA", "50.00", 10, "PENDING_CANCEL"), stop("QQA", "49.00", 10, "HELD"), stop("QQA", "48.00", 10)])
    assert ic.latest(NOW, session=_Drive(body), folder="A" * 20, out=said.append)["ok"]
    assert said == ["IBKR capture TFB_IBKR_Capture_20261211-180500.json read: 0.4 h old, 1 position(s), 3 working "
                    "order(s), 2 stop order(s) not confirmed as working"]
    assert not re.search(r"QQA|PENDING|HELD|50\.00|49\.00", said[0])


# ----------------------------------------------------------------------------- E1
def cap(positions=None, stops=None, unsure=None, closed=None, hours=1.0, now=None):
    c = {"ok": True, "as_of": (now or base.NOW) - dt.timedelta(hours=hours), "positions": dict(positions or {}),
         "stops": dict(stops or {}), "stops_unsure": dict(unsure or {}), "closed_today": dict(closed or {})}
    return c


def check(stops=None, unsure=None, held=10.0, closed=None, sym="QQA.US", k=None, **res):
    e = ep.broker_evidence(cap({sym: held} if held else {}, {sym: stops} if stops else {},
                               {sym: unsure} if unsure else {}, closed), base.NOW, 30.0)
    return ep.stop_check(sym, sc.row(**res), e, k or sc.K())


def test_e1_the_evidence_carries_the_unconfirmed_orders():
    e = ep.broker_evidence(cap({"QQA.US": 10.0}, {"QQA.US": [(92.0, 6.0)]},
                               {"QQA": [(91.0, 4.0, WHY)], "QQB.US": [(None, 3.0, "x"), (50.0, 0.0, "nothing left")]}),
                           base.NOW, 30.0)
    assert e["ok"] and e["stops"] == {"QQA": [(92.0, 6.0)]}
    assert e["unsure"] == {"QQA": [(91.0, 4.0, WHY)], "QQB": [(None, 3.0, "x")]}          # plain key; 0 shares dropped
    assert ep.broker_evidence(cap({"QQA.US": 10.0}), base.NOW, 30.0)["unsure"] == {}       # a 1.4.1 capture: no key


# ----------------------------------------------------------------------------- E2
def test_e2_no_confirmed_stop_and_an_unconfirmed_one_is_no_stop():
    word, said = check(unsure=[(92.0, 10.0, WHY)])
    assert word == "NO STOP"
    assert said == ("no sell stop is working at IBKR on its 10 share(s) (capture of %s Riyadh); the stop of record is "
                    "92.00, and IBKR also lists a stop order at 92.00 on 10 share(s) that the capture does not confirm "
                    "as working (its status reads PENDING_CANCEL): it is not counted as cover - check it at the broker"
                    % sc.AT)
    # before 1.5.0 the same order read as full cover at the stop of record
    assert check([(92.0, 10.0)])[0] == "ALIGNED"


# ----------------------------------------------------------------------------- E3
def test_e3_an_unconfirmed_order_does_not_fill_a_gap_in_the_cover():
    word, said = check([(92.0, 6.0)], [(92.0, 4.0, WHY)])
    assert word == "PART COVERED" and "4 share(s) have no stop" in said
    assert said.endswith(", and IBKR also lists a stop order at 92.00 on 4 share(s) that the capture does not confirm "
                         "as working (its status reads PENDING_CANCEL): it is not counted as cover - check it at the "
                         "broker")
    # two unconfirmed orders, one with no price read: each is named with its own reason
    word, said = check(None, [(None, 5.0, "its status is not stated"), (90.0, 5.0, "its remaining shares are not stated")])
    assert word == "NO STOP" and (
        ", and IBKR also lists a stop order on 5 share(s) that the capture does not confirm as working (its status is "
        "not stated) and a stop order at 90.00 on 5 share(s) that the capture does not confirm as working (its "
        "remaining shares are not stated): it is not counted as cover") in said


# ----------------------------------------------------------------------------- E4
def test_e4_fully_covered_and_one_more_unconfirmed_order():
    plain = check([(92.0, 10.0)])
    word, said = check([(92.0, 10.0)], [(92.0, 10.0, WHY)])
    assert plain[0] == word == "ALIGNED" and said.startswith(plain[1] + ", and IBKR also lists a stop order at 92.00")
    for stops, want in (([(80.0, 10.0)], "BROKER LOOSER"), ([(99.0, 10.0)], "BROKER TIGHTER"),
                        ([(92.0, 15.0)], "OVER COVERED"), ([(None, 10.0)], "PRICE NOT READ")):
        w0, s0 = check(stops)
        w1, s1 = check(stops, [(92.0, 3.0, WHY)])
        assert w0 == w1 == want and s1.startswith(s0 + ", and IBKR also lists ") and "it is not counted as cover" in s1, want


# ----------------------------------------------------------------------------- E5
def test_e5_no_shares_at_ibkr():
    assert check(held=0)[0] == "NOT AT IBKR"
    word, said = check(unsure=[(92.0, 10.0, WHY)], held=0)
    assert word == "OVER COVERED"
    assert said == ("the IBKR capture of %s Riyadh holds none of it and lists a stop order at 92.00 on 10 share(s) that "
                    "the capture does not confirm as working (its status reads PENDING_CANCEL): if that order works, "
                    "with no shares under it, it could open a short when it fills - check it at the broker, and if "
                    "the position was sold record the sale in the ledger" % sc.AT)
    # closed today: the sale stays the fact, and the order that may be left on it is named
    word, said = check(unsure=[(92.0, 10.0, WHY)], held=0, closed={"QQA.US": {"day_pnl_usd": -5.0, "price": 90.0}})
    assert word == "SOLD AT BROKER" and "record it in the ledger" in said and said.endswith(
        ", and IBKR also lists a stop order at 92.00 on 10 share(s) that the capture does not confirm as working (its "
        "status reads PENDING_CANCEL): if it works, with no shares under it, it could open a short - check it at the "
        "broker")
    # a confirmed order with no shares under it reads as in 1.13.x, and the unconfirmed one is added to it
    word, said = check([(92.0, 5.0)], [(91.0, 5.0, WHY)], held=0)
    assert word == "OVER COVERED" and said.count("could open a short") == 2 and ", and IBKR also lists" in said
    assert "not counted as cover" not in said                     # no shares: the question is the short, not the cover


# ----------------------------------------------------------------------------- E6
def test_e6_by_decision_is_named_and_not_known_is_untouched():
    word, said = check(unsure=[(92.0, 10.0, WHY)], offer_held=True)
    assert word == "BY DECISION" and ", and IBKR also lists a stop order at 92.00 on 10 share(s)" in said
    assert ep.stop_check("QQA.US", sc.row(stop=None), ep.broker_evidence(
        cap({"QQA.US": 10.0}, None, {"QQA.US": [(92.0, 10.0, WHY)]}), base.NOW, 30.0), sc.K()) == ("", "")
    old = ep.broker_evidence(cap({"QQA.US": 10.0}, None, {"QQA.US": [(92.0, 10.0, WHY)]}, hours=31.0), base.NOW, 30.0)
    assert ep.stop_check("QQA.US", sc.row(), old, sc.K()) == ep._stop_check_confirmed("QQA.US", sc.row(), old, sc.K())
    assert ep.stop_check("QQA.US", sc.row(), old, sc.K())[0] == "NOT KNOWN"
    assert ep.stop_check("QQA.US", sc.row(), None, sc.K())[0] == "NOT KNOWN"


def test_e6b_no_added_sentence_can_be_taken_for_another_pages_cue():
    """C11 of the 1.13.0 suite, for what 1.14.0 adds: a row's Why is read sentence by sentence (the Today Action
    Plan, the risk watch), so nothing added may carry a ';', an arrow or another page's cue."""
    two = [(92.0, 5.0, WHY), (None, 5.0, "its status is not stated")]
    said = [check(s, u, **kw)[1] for s, u, kw in (
        (None, two, {}), ([(92.0, 6.0)], two, {}), ([(92.0, 10.0)], two, {}), ([(80.0, 10.0)], two, {}),
        ([(None, 10.0)], two, {}), (None, two, dict(offer_held=True)), (None, two, dict(held=0)),
        ([(92.0, 3.0)], two, dict(held=0)), (None, two, dict(held=0, closed={"QQA.US": {"day_pnl_usd": 1.0, "price": 9.0}})),
        ([(88.0, 10.0)], two, dict(state_pause=True, state_floor=85.0)))]
    late = ep.broker_evidence(cap({"QQA.US": 10.0}, hours=3.0, now=dt.datetime(2026, 12, 9, 17, 0, tzinfo=UTC)),
                              dt.datetime(2026, 12, 9, 17, 0, tzinfo=UTC), 30.0, 2.5)
    said.append(ep.stop_check("QQA.US", sc.row(), late, sc.K())[1])
    assert len(said) == 11 and all(said) and sum("IBKR also lists" in s or "and lists" in s for s in said) == 10
    for s in said:
        assert "->" not in s and chr(0x2192) not in s, s
        assert "the state rule does not sell it while the close stays above" not in s, s
        assert "the sale is the owner's manual decision" not in s and "raise the stop" not in s, s
        assert ";" not in s.replace("; IBKR holds", "").replace("; the stop of record", "").replace(
            "; working at IBKR", "").replace("; the workbook's", "").replace("; a stop at", ""), s


# ----------------------------------------------------------------------------- E7
def test_e7_without_an_unconfirmed_order_nothing_changes():
    floor = dict(state_pause=True, state_floor=88.0)
    for stops in (None, [(92.0, 10.0)], [(92.5, 10.0)], [(80.0, 10.0)], [(99.0, 10.0)], [(92.0, 4.0)], [(92.0, 14.0)],
                  [(None, 10.0)], [(92.0, 5.0), (80.0, 5.0)], [(88.0, 10.0)]):
        for held in (10.0, 12.0, 0.0):
            for closed in (None, {"QQA.US": {"day_pnl_usd": 1.0, "price": 90.0}}):
                for res in ({}, {"offer_held": True}, floor, {"stop": None}, {"ok": False}):
                    e = ep.broker_evidence(cap({"QQA.US": held} if held else {}, {"QQA.US": stops} if stops else {},
                                               None, closed), base.NOW, 30.0)
                    args = ("QQA.US", sc.row(**res), e, sc.K())
                    assert ep.stop_check(*args) == ep._stop_check_confirmed(*args), (stops, held, closed, res)
    # an unconfirmed order on ANOTHER share changes nothing on this one (QQA and QQA.US are one share)
    e = ep.broker_evidence(cap({"QQA.US": 10.0}, {"QQA.US": [(92.0, 10.0)]}, {"QQB.US": [(1.0, 9.0, WHY)]}), base.NOW, 30.0)
    assert ep.stop_check("QQA.US", sc.row(), e, sc.K()) == ep._stop_check_confirmed("QQA.US", sc.row(), e, sc.K())
    assert "IBKR also lists" in ep.stop_check("QQB", sc.row(shares=9.0), ep.broker_evidence(
        cap({"QQB.US": 9.0}, None, {"QQB.US": [(1.0, 9.0, WHY)]}), base.NOW, 30.0), sc.K())[1]


# ----------------------------------------------------------------------------- E8
def test_e8_broker_stop_reads_confirmed_stops_only():
    c = cap({"QQA.US": 10.0, "QQB.US": 10.0}, {"QQA.US": [(92.0, 10.0)]}, {"QQB.US": [(91.0, 10.0, WHY)],
                                                                        "QQA.US": [(70.0, 10.0, WHY)]})
    stops, _note = ep.capture_stops(c, base.NOW, 30.0)
    assert stops == {"QQA.US": 92.0}                             # not 70.00, and nothing for the share in doubt


# ----------------------------------------------------------------------------- E9
@pytest.mark.parametrize("when, open_", [
    ((2026, 12, 9, 14, 29), False), ((2026, 12, 9, 14, 30), True), ((2026, 12, 9, 17, 0), True),
    ((2026, 12, 9, 20, 59), True), ((2026, 12, 9, 21, 0), False), ((2026, 12, 9, 4, 30), False),
    ((2026, 12, 12, 17, 0), False), ((2026, 12, 13, 17, 0), False),          # Saturday, Sunday
    ((2026, 12, 14, 14, 30), True),                                          # Monday
    ((2026, 7, 15, 13, 29), False), ((2026, 7, 15, 13, 30), True), ((2026, 7, 15, 19, 59), True),
    ((2026, 7, 15, 20, 0), False), ((2026, 7, 15, 20, 30), False)])          # summer time: an hour earlier in UTC
def test_e9_a_regular_us_session(when, open_):
    now = dt.datetime(*when, tzinfo=UTC)
    assert ep.us_session_open(now) is open_
    assert ep.us_session_open(now.astimezone(ep.RIYADH)) is open_            # the same instant on another clock


# ----------------------------------------------------------------------------- E10
def test_e10_in_a_session_the_capture_must_be_of_this_session():
    inside, outside = dt.datetime(2026, 12, 9, 17, 0, tzinfo=UTC), dt.datetime(2026, 12, 9, 22, 0, tzinfo=UTC)

    def e(now, hours, limit=2.5):
        return ep.broker_evidence(cap({"QQA.US": 10.0}, {"QQA.US": [(92.0, 10.0)]}, hours=hours, now=now), now, 30.0, limit)

    assert e(inside, 2.4)["ok"] and e(inside, 2.5)["ok"] and e(inside, 0.1)["ok"]
    late = e(inside, 2.6)
    assert late == {"ok": False, "late": True, "why": "the newest IBKR capture is 2.6 h old while the US session is "
                                                     "open (limit 2.5 h in a session)"}
    assert "late" not in e(inside, 31.0) and "late" not in ep.broker_evidence(None, inside, 30.0, 2.5)   # only this reason
    assert e(inside, 26.0)["why"].startswith("the newest IBKR capture is 26.0 h old while the US session is open")
    assert e(inside, 31.0)["why"] == "the newest IBKR capture is 31 h old (limit 30 h)"     # the older limit speaks first
    # outside a session the last capture stands, up to the 30 hours
    assert e(outside, 2.6)["ok"] and e(outside, 29.0)["ok"] and not e(outside, 31.0)["ok"]
    # no session limit (a caller of 1.13.x), and the rollback value
    assert ep.broker_evidence(cap({"QQA.US": 10.0}, hours=29.0, now=inside), inside, 30.0)["ok"]
    assert e(inside, 29.0, None)["ok"] and e(inside, 29.0, 30.0)["ok"]
    # the word, and what the row says
    word, said = ep.stop_check("QQA.US", sc.row(), late, sc.K())
    assert word == "NOT KNOWN" and said == late["why"] + ": no working order at the broker is confirmed"


# ----------------------------------------------------------------------------- E11
def test_e11_the_run_a_late_capture_in_a_session(monkeypatch, capsys):
    for y in ("QQA", "QQB", "QQC", "QQD"):
        monkeypatch.setitem(base.SERIES, y, [100.0] * 40)
    monkeypatch.setenv("TFB_EXIT_STOP_CHECK", "on")
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    assert ep.knobs()["ibkr_session_max_h"] == 2.5
    stops = {"QQA.US": [(91.0, 10.0)], "QQC.US": [(87.0, 10.0)]}
    held = {"QQA.US": 10.0, "QQB.US": 10.0, "QQC.US": 10.0}
    fresh, late = cap(held, stops, hours=2.0), cap(held, stops, hours=3.0)
    want = ["ALIGNED", "NO STOP", "BROKER LOOSER", "NOT AT IBKR"]

    def words(c):
        b = sc._book(sc.LOTS)
        assert ep.run(False, False, book=b, now=base.NOW, opener=base.opener, capture=c) == 0
        return [sc._rows(b)[s]["Stop check"] for s, _q in sc.LOTS], b

    # outside a session (the run's own clock: 07:30 Riyadh) a capture of three hours is evidence
    assert words(late)[0] == want
    monkeypatch.setattr(ep, "us_session_open", lambda now: True)
    assert words(fresh)[0] == want
    capsys.readouterr()
    got, b = words(late)
    out = capsys.readouterr().out
    assert got == ["NOT KNOWN"] * 4
    why = sc._rows(b)["QQA.US"]["Why"]
    assert ("stop check NOT KNOWN: the newest IBKR capture is 3.0 h old while the US session is open (limit 2.5 h in a "
            "session): no working order at the broker is confirmed") in why
    assert sc._rows(b)["QQA.US"]["Broker stop"] == "91.00"         # the column keeps its own rule: a record
    assert "4 not known" in out and not re.search(r"QQ[A-D]|91\.00|87\.00", out)
    # the rollback: the session limit at the older limit's value
    monkeypatch.setenv("TFB_EXIT_IBKR_SESSION_MAX_AGE_H", "30")
    assert ep.knobs()["ibkr_session_max_h"] == 30.0 and words(late)[0] == want
    monkeypatch.setenv("TFB_EXIT_IBKR_SESSION_MAX_AGE_H", "1")
    assert words(fresh)[0] == ["NOT KNOWN"] * 4
    for value, read_as in (("", 2.5), ("abc", 2.5), ("0.1", 0.25), ("999", 240.0)):
        monkeypatch.setenv("TFB_EXIT_IBKR_SESSION_MAX_AGE_H", value)
        assert ep.knobs()["ibkr_session_max_h"] == read_as, value


# ----------------------------------------------------------------------------- E12
def test_e12_the_run_names_an_unconfirmed_stop_on_its_row_only(monkeypatch, capsys):
    for y in ("QQA", "QQB", "QQC", "QQD"):
        monkeypatch.setitem(base.SERIES, y, [100.0] * 40)
    monkeypatch.setenv("TFB_EXIT_STOP_CHECK", "on")
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    c = cap({"QQA.US": 10.0, "QQB.US": 10.0, "QQC.US": 10.0},
            {"QQA.US": [(91.0, 10.0)], "QQC.US": [(91.0, 6.0)]},
            {"QQB.US": [(91.0, 10.0, WHY)], "QQC.US": [(91.0, 4.0, WHY)], "QQD.US": [(91.0, 10.0, WHY)]})
    b = sc._book(sc.LOTS)
    assert ep.run(False, False, book=b, now=base.NOW, opener=base.opener, capture=c) == 0
    out = capsys.readouterr().out
    rows = sc._rows(b)
    assert [rows[s]["Stop check"] for s, _q in sc.LOTS] == ["ALIGNED", "NO STOP", "PART COVERED", "OVER COVERED"]
    assert rows["QQB.US"]["Broker stop"] == "unknown" and rows["QQA.US"]["Broker stop"] == "91.00"   # not 91.00 in doubt
    assert rows["QQC.US"]["Broker stop"] == "91.00" and rows["QQD.US"]["Broker stop"] == "unknown"
    for s in ("QQB.US", "QQC.US", "QQD.US"):
        assert "that the capture does not confirm as working (its status reads PENDING_CANCEL)" in rows[s]["Why"], s
    assert "also lists" not in rows["QQA.US"]["Why"]
    assert "1 aligned, 1 part covered, 1 over covered, 1 no stop" in out
    assert not re.search(r"QQ[A-D]|91\.00|PENDING|confirm", out)                 # the public log: counts only
    led = {r["Symbol"]: r["Stop Check"] for r in ep.parse_ledger(b.tabs["_Exit_Plan"].values)}
    assert led == {"QQA.US": "ALIGNED", "QQB.US": "NO STOP", "QQC.US": "PART COVERED", "QQD.US": "OVER COVERED"}


# ----------------------------------------------------------------------------- T1
def test_t1_the_action_plan_protection_and_leftover_orders():
    p = read([stop("QQA", "50.00", 10, "PENDING_CANCEL"), stop("QQB", "40.00", 6), stop("QQB", "39.00", 4, "HELD"),
              stop("QQC", "30.00", 5, "PENDING_CANCEL"), stop("QQC", "29.00", 2),
              {"order_status": "NEW", "order_type": "LIMIT", "side": "SELL", "total_shares_qty": "5",
               "remaining_shares_qty": "5", "limit_price": "45", "primary_description": "Sell 5 QQC",
               "secondary_description": "Limit 45.00, GTC"}],
             (("QQA", 10.0), ("QQB", 10.0), ("QQC", 0.0, {"daily_pnl": -12.0})))
    holdings = [{"symbol": "QQA.US"}, {"symbol": "QQB.US"}, {"symbol": "QQC.US"}]
    view = tap.apply_capture(holdings, {"picks": [], "is_today": False}, p, 30.0, NOW)
    assert view["used"]
    a, b, c = holdings
    # protection: confirmed stops only (before 1.5.0: a stop at 50.00 on all 10, and at 39.00 on all 10)
    assert (a["broker_stop"], a["broker_cover"]) == (None, 0) and (b["broker_stop"], b["broker_cover"]) == (40.0, 6.0)
    assert "open_sells" not in a and "open_sells" not in b
    # the position the broker closed today: every order that may still sell on it, confirmed or not
    assert c["closed_at_broker"] is True
    assert c["open_sells"] == [("stop", 29.0, 2.0), ("stop", 30.0, 5.0), ("limit", 45.0, 5.0)]
    assert tap.open_sells_text(c) == "stop 29.00 for 2 shares; stop 30.00 for 5 shares; limit 45.00 for 5 shares"
    # only an unconfirmed stop left on it: still named (dropping it would hide an order that can open a short)
    p2 = read([stop("QQC", "30.00", 5, "PENDING_CANCEL")], (("QQC", 0.0, {"daily_pnl": -12.0}),))
    h2 = [{"symbol": "QQC.US"}]
    tap.apply_capture(h2, {"picks": [], "is_today": False}, p2, 30.0, NOW)
    assert h2[0]["open_sells"] == [("stop", 30.0, 5.0)]


# ----------------------------------------------------------------------------- T2
CHECK_B = ("No stop order is confirmed working at IBKR for QQB.US, and IBKR lists a stop order at 50.00 on 20 share(s) "
           "that the capture does not confirm as working (its status reads PENDING_CANCEL). Check that order at IBKR "
           "first: if it is working, it is the stop on those shares - place another only on shares no order covers; if "
           "it is gone, place a stop at 50.00 for all 20 shares.")
VERIFY = ("Check a stop order on %s at IBKR before placing or changing any stop on it: IBKR lists a stop order at %s on "
          "%s share(s) that the capture does not confirm as working (its status reads PENDING_CANCEL). If it is working, "
          "it already sells those shares, and a second stop on them can open a short position.")


def doubted(sym, px, n, status="PENDING_CANCEL"):
    o = sw.stop(sym, px, n)
    o["order_status"] = status
    return o


def test_t2_a_held_share_with_an_unconfirmed_stop_is_checked_before_a_second_stop():
    """Codex P2 on #1242: the unconfirmed order may still sell, so "place one for all 20 shares" could leave two."""
    plain = sw.Run(sw.rows(), capture=sw.later(sw.stops(b=None)))
    assert plain.steps["QQB.US"] == "No stop order is working at IBKR for QQB.US: place one at 50.00 for all 20 shares."
    r = sw.Run(sw.rows(), capture=sw.later(sw.stops(b=None) + [doubted("QQB", "50.00", 20)]))
    assert r.steps["QQB.US"] == CHECK_B and r.do["QQB.US"] == CHECK_B
    said = [c[2] for c in sw.cards(r.page) if c[1].startswith("QQB.US")]
    assert said == [CHECK_B]                                       # one step: no second one asks for a stop
    assert r.notes["QQB.US"] == "NO STOP: no stop at IBKR" + sw.OWN % "ALIGNED"      # the word: not cover
    assert r.steps["QQC.US"] == plain.steps["QQC.US"] and r.steps["QQD.US"] == plain.steps["QQD.US"]   # others untouched
    # a part cover: the confirmed 12, and 8 in doubt
    part = sw.Run(sw.rows(), capture=sw.later(sw.stops(b=None) + [sw.stop("QQB", "50.00", 12), doubted("QQB", "50.00", 8)]))
    assert part.steps["QQB.US"] == (
        "The confirmed stop on QQB.US covers 12 of 20 shares, and IBKR lists a stop order at 50.00 on 8 share(s) that "
        "the capture does not confirm as working (its status reads PENDING_CANCEL). Check that order at IBKR first: if "
        "it is working, it is the stop on those shares - add another only on shares no order covers; if it is gone, "
        "add a stop at 50.00 for the other 8.")
    assert part.notes["QQB.US"].startswith("PART COVERED: the stop covers part of the shares")
    # the unit: the order is carried on the holding, and dropped when the next capture no longer lists it
    h = [{"symbol": "QQB.US", "qty": 20.0, "stop": 50.0, "last": 55.0, "action": "HOLD", "why": ""}]
    plan = {"picks": [], "is_today": False}
    p = read([stop("QQB", "50.00", 20, "PENDING_CANCEL")], (("QQB", 20.0),))
    tap.apply_capture(h, plan, p, 30.0, NOW)
    assert h[0]["broker_unsure"] == [(50.0, 20.0, WHY)] and (h[0]["broker_stop"], h[0]["broker_cover"]) == (None, 0)
    assert tap.unsure_text(h[0]) == ("a stop order at 50.00 on 20 share(s) that the capture does not confirm as working "
                                     "(its status reads PENDING_CANCEL)")
    steps = tap.holding_steps(h[0], 1.0)
    assert [s["do"] for s in steps] == [CHECK_B] and steps[0]["kind"] == "verify" and steps[0]["urgency"] == 2.4
    assert steps[0]["levels"] == "plan stop 50.00 · broker stop none confirmed · an order not confirmed"
    tap.apply_capture(h, plan, read([stop("QQB", "50.00", 20)], (("QQB", 20.0),)), 30.0, NOW)
    assert "broker_unsure" not in h[0] and tap.unsure_text(h[0]) == "" and tap.holding_steps(h[0], 1.0) == []
    assert tap.unsure_text({"broker_unsure": [(50.0, 0.0, "x")]}) == "" and tap.unsure_text({}) == ""


# ----------------------------------------------------------------------------- T3
def test_t3_every_other_stop_step_is_preceded_by_one_verify_step():
    def held(action="HOLD", **more):
        h = {"symbol": "QQB.US", "qty": 20.0, "stop": 50.0, "last": 55.0, "action": action, "why": "", "was": 48.0,
             "target": 60.0, "at_broker": True, "broker_qty": 20.0, "broker_stop": None, "broker_cover": 0.0,
             "broker_unsure": [(50.0, 20.0, WHY)]}
        h.update(more)
        return h

    want = VERIFY % ("QQB.US", "50.00", "20")
    # a raise: the check comes first (urgency 1.9 before 2), and it is a VERIFY step
    steps = sorted(tap.holding_steps(held("RAISE STOP"), 1.0), key=lambda s: s["urgency"])
    assert [s["do"] for s in steps] == [want, "Raise the stop on QQB.US to 50.00 for all 20 shares."]
    assert steps[0]["kind"] == "verify" and steps[0]["urgency"] == 1.9 and tap.step_kind(steps[0]) == "verify"
    assert steps[0]["levels"] == "plan stop 50.00 · broker stop none confirmed · an order not confirmed"
    # a sale: 1.20.3 (ibkr_capture 1.6.0) - the order may sell the same shares, so it is checked before the sale, in the sale's own step
    steps = sorted(tap.holding_steps(held("SELL"), 1.0), key=lambda s: s["urgency"])
    assert len(steps) == 1 and steps[0]["urgency"] == 0 and steps[0]["do"].startswith("First check at IBKR a stop order at 50.00 on 20 share(s) that the capture does not confirm")
    assert steps[0]["do"].endswith("Then sell what is left of QQB.US: 20 shares in total, with what those orders sell counted in.")
    # fully covered by a confirmed stop, and one more order in doubt: nothing to place, one thing to check
    full = held(broker_stop=50.0, broker_cover=20.0, broker_unsure=[(49.0, 20.0, WHY)])
    steps = tap.holding_steps(full, 1.0)
    assert [s["do"] for s in steps] == [VERIFY % ("QQB.US", "49.00", "20")]
    assert steps[0]["levels"] == "plan stop 50.00 · broker stop 50.00 · an order not confirmed"
    # a tendered share: its own step stays, the check is added, and both carry the tender warning
    steps = sorted(tap.holding_steps(held(offer=True), 1.0), key=lambda s: s["urgency"])
    assert len(steps) == 2 and steps[0]["do"].startswith(want) and "under a cash tender offer" in steps[0]["do"]
    assert steps[1]["do"].startswith("No stop order is working at IBKR for QQB.US, which is under a cash tender offer")
    # a share with no order in doubt gets no such step, whatever its action
    for action in ("HOLD", "RAISE STOP", "SELL", "TAKE PROFIT", "REVIEW"):
        assert not any("does not confirm" in s["do"] for s in tap.holding_steps(held(action, broker_unsure=[]), 1.0)), action
    # the full page: the extra order on a covered share is one more step, and no word changes
    r = sw.Run(sw.rows(), capture=sw.later(sw.stops() + [doubted("QQB", "49.00", 20)]))
    assert r.steps["QQB.US"] == VERIFY % ("QQB.US", "49.00", "20") and r.notes["QQB.US"] == "ALIGNED: stop in place"


# ----------------------------------------------------------------------------- T4
def test_t4_in_a_session_this_page_judges_its_capture_under_the_exit_plans_limit(monkeypatch):
    """Codex P2 on #1242: with the 30-hour limit alone this page could show ALIGNED from a capture the Exit Plan
    refuses, beside the Exit Plan's NOT KNOWN."""
    late = {"ok": False, "late": True, "why": "the newest IBKR capture is 3.0 h old while the US session is open"}
    h = sw._h("NOT KNOWN")
    assert tap.settle_stop_word(h, late, False, 1.0) == ("NOT KNOWN", "")              # the Exit Plan's word stands
    for word in ("ALIGNED", "BROKER LOOSER", "NO STOP", "PART COVERED", "BY DECISION", "NOT AT IBKR"):
        assert tap.settle_stop_word(sw._h(word), late, False, 1.0) == ("", "NOT KNOWN"), word   # no older word is proof
    assert tap.settle_stop_word(sw._h(""), late, False, 1.0) == ("", "")
    # any other unusable capture is as before: the Exit Plan's word is the only reading
    for ev_ in (None, {"ok": False, "why": "no IBKR capture was read"},
                {"ok": False, "why": "the newest IBKR capture is 31 h old (limit 30 h)"}):
        assert tap.settle_stop_word(sw._h("ALIGNED"), ev_, False, 1.0) == ("ALIGNED", "")
    # the page: a capture of 08:42, after the Exit Plan's (08:41) and 18 minutes old at this run (09:00)
    def at_0842(orders=None):
        return sw.ib_capture(sw.stops() if orders is None else orders, sw.POS, at="2026-11-12T08:42:00+03:00")

    monkeypatch.setattr(ep, "us_session_open", lambda now: True)
    fresh = sw.Run(sw.rows(), capture=at_0842(sw.stops(b=None)))
    assert fresh.notes["QQB.US"] == "NO STOP: no stop at IBKR" + sw.OWN % "ALIGNED"     # inside the default 2.5 hours
    monkeypatch.setenv("TFB_EXIT_IBKR_SESSION_MAX_AGE_H", "0.25")                       # a limit of 15 minutes
    for orders in (sw.stops(), sw.stops(b=None)):
        r = sw.Run(sw.rows(), capture=at_0842(orders))
        assert r.notes["QQB.US"] == ("NOT KNOWN: no usable IBKR capture - protection not confirmed"
                                     + sw.OWN % "ALIGNED"), orders
        assert "ALIGNED: stop in place" not in r.notes.values()
    # the Exit Plan already says NOT KNOWN: the two pages agree, and nothing is "read otherwise"
    r = sw.Run(sw.rows(a_word="NOT KNOWN", b_word="NOT KNOWN", c_word="NOT KNOWN", d_word="NOT KNOWN"), capture=at_0842())
    assert r.notes["QQB.US"] == "NOT KNOWN: no usable IBKR capture - protection not confirmed" and sw.APART not in r.line
    # outside a session the same capture is evidence, as before
    monkeypatch.setattr(ep, "us_session_open", lambda now: False)
    assert sw.Run(sw.rows(), capture=at_0842()).notes["QQB.US"] == "ALIGNED: stop in place"
    # one variable for the two pages, mapped in both workflows with one default
    src = (ROOT / "scripts/today_action_plan.py").read_text(encoding="utf-8")
    assert '"ibkr_session_max_h": _env_num("TFB_EXIT_IBKR_SESSION_MAX_AGE_H", 2.5, 0.25, 240),' in src
    assert 'extra["stop_ev"] = _ep.broker_evidence(capture, now, k["ibkr_max_h"], k["ibkr_session_max_h"])' in src
    envs = []
    for name in ("exit_plan.yml", "today_action_plan.yml"):
        env = {}
        for job in yaml.safe_load((ROOT / ".github/workflows" / name).read_text(encoding="utf-8"))["jobs"].values():
            for st in job.get("steps", []):
                env.update(st.get("env") or {})
        envs.append(env["TFB_EXIT_IBKR_SESSION_MAX_AGE_H"])
    assert envs == ["${{ vars.TFB_EXIT_IBKR_SESSION_MAX_AGE_H || '2.5' }}"] * 2
    wf = (ROOT / ".github/workflows/today_action_plan.yml").read_text(encoding="utf-8")
    assert "# VERSION 1.14.1 (2026-12-11)" in wf and "# VERSION 1.14.0 (2026-12-11)" in wf


# ----------------------------------------------------------------------------- L1
def test_l1_versions_headers_pins_workflow_and_lane():
    assert ic.__version__ == "1.6.0" and "VERSION 1.6.0 (2026-12-27)" in (ic.__doc__ or "")
    assert "1.5.0 [COVER-CONFIRMED]: A STOP ORDER PROTECTS SHARES ONLY WHEN ITS OWN ROW SAYS" in (ic.__doc__ or "")
    assert "1.5.1 [PENDING-NOT-COVER]: A STOP THE BROKER HAS NOT YET ACCEPTED IS NOT COVER" in (ic.__doc__ or "")
    assert ep.__version__ in ("1.14.0", "1.14.1", "1.14.2", "1.15.0", "1.16.0", "1.16.1")       # 1.14.1 [BASIS-EXACT], 1.14.2 [TAB-ORDERS-CAPTURE]
    assert "1.14.0 (11 Dec 2026): THE STOP CHECK COUNTS ONLY WHAT THE BROKER CONFIRMS" in (ep.__doc__ or "")
    assert tap.__version__ in ("1.16.1", "1.17.0", "1.17.1", "1.17.2", "1.18.0", "1.18.1", "1.19.0", "1.19.1", "1.19.2", "1.19.3", "1.20.0", "1.20.1", "1.20.2", "1.20.3") and "v1.16.1 (2026-12-11)" in (tap.__doc__ or "")
    assert "1.16.1: [COVER-CONFIRMED]" in (tap.__doc__ or "")
    manifest = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    for line in ('("ibkr_capture", "1.6.0", "ibkr capture")', '("exit_plan", "%s", "exit plan")' % ep.__version__,
                 '("today_action_plan", "%s", "today action plan")' % tap.__version__):
        assert line in manifest, line
    raw_wf = (ROOT / ".github/workflows/exit_plan.yml").read_text(encoding="utf-8")
    env = {}
    for job in yaml.safe_load(raw_wf)["jobs"].values():
        for st in job.get("steps", []):
            env.update(st.get("env") or {})
    assert env["TFB_EXIT_IBKR_SESSION_MAX_AGE_H"] == "${{ vars.TFB_EXIT_IBKR_SESSION_MAX_AGE_H || '2.5' }}"
    assert env["TFB_EXIT_IBKR_MAX_AGE_H"] == "${{ vars.TFB_EXIT_IBKR_MAX_AGE_H || '30' }}"
    assert "# VERSION 1.14.0 (2026-12-11)" in raw_wf and "# VERSION 1.13.0 (2026-12-08)" in raw_wf
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "            tests/test_exit_plan_v1130_stop_check.py \\\n            tests/test_stop_cover_confirmed.py \\\n" in ci
    assert "# VERSION 1.1.161 (2026-12-11)" in ci
    # the workbook's reader and this one name the same working statuses (27_Decision_Pages_v2, dp2OrderActive_)
    gs = (ROOT / "apps_script/27_Decision_Pages_v2.gs").read_text(encoding="utf-8")
    # 1.5.1: a PENDING status is not cover here; the workbook's reader still lists PENDING_SUBMIT as active until its
    # next delivery (recorded in ibkr_capture's header), so the two lists are pinned as they stand
    assert "return /NEW|SUBMITTED|PRESUBMITTED|PENDING_SUBMIT|WORKING|PARTIALLY/.test(st);" in gs
    assert "if (/CANCEL|REPLACED|INACTIVE|REJECT|EXPIRED/.test(st)) return false;" in gs
    # 1.5.1: an exact allowlist here (ChatGPT's recheck: a status that contains a working word is not one)
    assert ic._WORKING_STATUSES == {"NEW", "SUBMITTED", "PRESUBMITTED", "WORKING", "PARTIALLYFILLED", "REPLACED"}
    assert not hasattr(ic, "_WORKING_RE") and not hasattr(ic, "_NOT_WORKING_RE")
    # no real ticker in this file: every symbol is of the invented QQ family
    me = Path(__file__).read_text(encoding="utf-8")
    assert set(re.findall(r'"([A-Z]{2,5})(?:\.US)?"', me)) - {"QQA", "QQB", "QQC", "QQD", "QQE", "QQF", "QQG", "QQH",
                                                               "NEW", "HELD", "STOP", "LIMIT", "SELL", "BUY", "USD",
                                                               "UNKNOWN", "FILLED", "EXPIRED", "REJECTED", "CANCELLED",
                                                               "REPLACED", "ALIGNED", "GTC", "HOLD"} == set()
