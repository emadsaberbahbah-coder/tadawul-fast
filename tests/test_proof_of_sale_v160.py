"""ibkr_capture 1.6.0 [PROOF-OF-SALE] and its three readers (exit_plan 1.16.1, today_action_plan 1.20.3, decision_receipt 1.0.7).

ChatGPT's review of ef1a6536 (27 Dec 2026), M1 to M3: a purchase, or an order of no known side, stood as the protection of a holding; so did
the order of another share class, and a day order of a session long closed; and a working purchase of an unknown size released its cash.
Invented symbols (QQ...) and prices.

  P1 the side        P2 the name        P3 the time in force, in the parser and in each reader        P4 the shares left, and the cash
"""
import datetime as dt
import itertools
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "scripts")]

from scripts import daily_plan as dp  # noqa: E402
from scripts import decision_receipt as R  # noqa: E402
from scripts import exit_plan as ep  # noqa: E402
from scripts import ibkr_capture as ic  # noqa: E402
from scripts import today_action_plan as tap  # noqa: E402
from tests import test_today_action_plan as T  # noqa: E402
from tests.test_decision_receipt import WHOLE, holding, publication, receipt, row, run  # noqa: E402

UTC = dt.timezone.utc
AT = dt.datetime(2027, 1, 4, 12, 30, tzinfo=UTC)               # the receipt fixture's own capture time, before the open of 4 January
LEFT = object()


NUMBER = itertools.count(1)                                         # every order that is made has its own


def order(side="SELL", desc="Sell 10 QQA", kind="STOP", second="STP 90.00, GTC", limit=None, status="NEW", total="10", rem="10", cum="0"):
    o = {"order_id": next(NUMBER), "order_status": status, "order_type": kind, "side": side, "primary_description": desc, "secondary_description": second}
    o.update({k: v for k, v in (("total_shares_qty", total), ("remaining_shares_qty", rem), ("cum_shares_qty", cum), ("limit_price", limit)) if v is not LEFT and v is not None})
    return {k: v for k, v in o.items() if v is not LEFT}


def capture(*orders, held=(("QQA", 10),), at=AT, now=None, cash=1000.0):
    raw = {"schema": ic.SCHEMA, "captured_at": at.isoformat(), "account_alias": "x", "orders": {"orders": list(orders)},
           "positions": {"positions": [{"contract_description": s, "position": float(q)} for s, q in held]},
           "balances": {"balances": [{"currency": "USD", "cash_balance": cash, "settled_cash": cash, "net_liquidation_value": 9000.0, "stock_market_value": 900.0}]}}
    got = ic.parse(raw, at, now or at + dt.timedelta(minutes=5))
    assert got["ok"], got["reason"]
    return got


def handed(cap):
    """What the action plan hands to the receipt: its own keys, through JSON."""
    keys = ("ok", "reason", "name", "as_of", "positions", "stops", "limits", "buys", "stops_unsure", "unread", "day_buys", "session_buys", "day_stops", "buys_unsure")
    src = (ROOT / "scripts/today_action_plan.py").read_text(encoding="utf-8")
    assert all('"%s"' % k in src[src.index("cap = {k: (capture or {}).get(k) for k in ("):][:330] for k in keys)
    return json.loads(json.dumps({k: cap.get(k) for k in keys}, default=lambda x: x.isoformat())) | {"sha256": "ab" * 32}


def words(cap, stop=90.0, symbol="QQA.US", at=None, rows=None):
    """(broker, protection) of the day's receipt, for a portfolio that holds what the capture holds."""
    held = [holding(symbol=s if s.endswith(".US") else ic.symbol_of(s), qty=q, stop=stop, broker_qty=q) for s, q in cap["positions"].items()]
    r = run(holdings=held, rows=rows)
    r["capture"] = handed(cap)
    if at:                                                       # another day than the fixture's: the two words alone, by their own function
        r["at"] = at.isoformat()
        got = R.readiness(r, {}, dt.date(2027, 1, 5), {}, R.securities_of(r["d"]))
    else:
        got = receipt(r)["readiness"]
    return got["broker"]["word"], got["protection"]["word"]


# ---------------------------------------------------------------- P1
@pytest.mark.parametrize("side,desc,proved", [
    ("SELL", "Sell 10 QQA", True), ("SELL ", "Sell 10 QQA", True), (" sell", "Sell 10 QQA", True), (None, "Sell 10 QQA", True), ("", " Sell 10 QQA ", True),
    ("BUY", "Buy 10 QQA", False), ("BUY ", "Buy 10 QQA", False), ("UNKNOWN", "Sell 10 QQA", False), ("SSHORT", "Sell 10 QQA", False),
    ("SELL", "Buy 10 QQA", False), ("BUY", "Sell 10 QQA", False), ("BUY ", "Sell 10 QQA", False), ("SELL", "10 QQA", False), (None, "10 QQA", False)])
def test_p1_only_a_proved_sale_protects(side, desc, proved):
    cap = capture(order(side, desc))
    assert (cap["stops"] == {"QQA.US": [(90.0, 10.0)]}) is proved and not cap["stops_unsure"]
    broker, protection = words(cap)
    assert ((broker, protection) == ("PASS", "PASS")) is proved and (proved or (broker != "PASS" and protection != "PASS"))
    ev = ep.broker_evidence(cap, AT + dt.timedelta(minutes=6))
    assert bool(ev["stops"]) is proved
    page = tap.apply_capture([{"symbol": "QQA.US", "stop": 90.0}], {"is_today": True, "picks": []}, cap, 30.0, AT + dt.timedelta(minutes=6))
    assert page["complete"] is (proved or (side == "SELL" and desc == "10 QQA"))                  # an order that may be a purchase holds cash that nobody knows
    assert len(page["unread"]) == (0 if proved or (side or "").strip() == "BUY" and desc.startswith("Buy") else 1)


@pytest.mark.parametrize("side", ["UNKNOWN", "SHORT", "B", "0"])
def test_p1_a_word_that_is_no_side_is_not_what_the_description_says(side):
    for desc in ("Sell 10 QQA", "10 QQA"):
        cap = capture(order(side, desc))
        assert not cap["stops"] and [u["side"] for u in cap["unread"]] == [""] and words(cap)[1] == "UNKNOWN"


def test_p1_an_order_of_no_known_side_is_read_as_one_that_may_buy():
    cap = capture(order("UNKNOWN", "Buy 10 QQB", "LIMIT", "Limit 55.00, GTC", "55"))
    assert cap["unread"] == [{"side": "", "type": "LIMIT", "qty": 10.0, "limit": 55.0, "symbol": "QQB.US"}] and not cap["buys"] and not cap["limits"]
    assert dp.capture_cash(cap, 30.0) == (1687.5, "")


# ---------------------------------------------------------------- P2
def test_p2_the_order_of_one_class_covers_no_other_share():
    held = (("QQA", 10), ("QQA B", 7), ("QQAB", 5))
    each = {"QQA": order(desc="Sell 10 QQA"), "QQA B": order(desc="Sell 7 QQA B", total="7", rem="7"), "QQAB": order(desc="Sell 5 QQAB", total="5", rem="5")}
    whole = capture(*each.values(), held=held)
    assert whole["stops"] == {"QQA.US": [(90.0, 10.0)], "QQA.B": [(90.0, 7.0)], "QQAB.US": [(90.0, 5.0)]} and set(whole["positions"]) == set(whole["stops"])
    assert words(whole) == ("PASS", "PASS")
    for gone in each:                                            # each one's own order, and no other's
        cap = capture(*(o for n, o in each.items() if n != gone), held=held)
        assert words(cap) == ("PASS", "BLOCK"), gone
    other = capture(order(desc="Sell 10 QQA B"))                 # QQA alone is held: that is the sale of a share that is not
    assert other["stops"] == {"QQA.B": [(90.0, 10.0)]} and words(other) == ("BLOCK", "BLOCK")


def test_p2_the_books_spelling_of_a_class_is_the_brokers():
    cap = capture(order(desc="Sell 7 QQA B", total="7", rem="7"), held=(("QQA B", 7),))
    for spelt in ("QQA-B.US", "QQA.B.US", "QQA B.US"):
        r = run(holdings=[holding(symbol=spelt, qty=7.0, stop=90.0)])
        r["capture"] = handed(cap)
        got = receipt(r)["readiness"]
        assert (got["broker"]["word"], got["protection"]["word"]) == ("PASS", "PASS"), spelt
    two = run(holdings=[holding(symbol="QQA-B.US", qty=3.0, stop=90.0), holding(symbol="QQA.B.US", qty=4.0, stop=80.0)])
    two["capture"] = handed(cap)
    got = receipt(two)["readiness"]
    assert got["broker"]["word"] == "PASS" and got["protection"]["word"] == "UNKNOWN"             # one security, seven shares, and two levels


def test_p2_two_spellings_of_one_security_are_added_up_and_the_plans_own_ticket_is_found():
    cap = {"buys": {"QQA.B": [(50.0, 4.0)], "QQA-B.US": [(51.0, 6.0)]}, "positions": {"QQA.B": 3.0, "QQA-B.US": 4.0}, "day_buys": {"QQA.B": 4.0, "QQA-B.US": 6.0},
           "stops": {"QQA.B": [(40.0, 3.0)], "QQA B.US": [(41.0, 4.0)]}, "limits": None, "stops_unsure": {}, "buys_unsure": {}}
    got, own = ic.by_security(cap), R.held_by_security({"QQA-B.US": {"qty": 7.0, "level": 40.0}, "QQAB.US": {"qty": 1.0, "level": 5.0}})
    word = R.plan_publication.security_key("QQA.B")
    assert got["buys"] == {word: [(50.0, 4.0), (51.0, 6.0)]} and got["positions"] == {word: 7.0} and got["day_buys"] == {word: 10.0}
    assert got["stops"] == {word: [(40.0, 3.0), (41.0, 4.0)]} and got["limits"] == {} and own == {word: {"qty": 7.0, "level": 40.0}, "QQAB.US": {"qty": 1.0, "level": 5.0}}
    lost = ic.by_security({"positions": {"QQA.B": 3.0, "QQA-B.US": None}})
    assert not lost["positions"][word]                           # a number that cannot be read is no sum


def test_p2_the_plans_own_purchase_of_a_class_is_its_own_at_the_broker():
    bought = capture(order(), buy(desc="Buy 10 QQB C"))
    ticket = [row("QQB-C.US", Qty="10", **{"Zone Low": "53", "Zone High": "56", "Entry": "55", "Stop": "50"})]
    assert bought["buys"] == {"QQB.C": [(55.0, 10.0)]} and words(bought, rows=ticket) == ("PASS", "PASS")
    assert words(bought, rows=[dict(ticket[0], Symbol="QQBC.US")])[0] == "BLOCK"
    r = run(holdings=[holding(stop=90.0, symbol="QQA.US")], rows=ticket, pub=publication(ticket, cut={"sources": {"primary": dict(WHOLE, whole=False), "rebound_list": {"mode": "on", "whole": True}}}))
    r["capture"] = handed(bought)
    assert receipt(r)["readiness"]["broker"]["word"] == "UNKNOWN"                       # its list is technical: neither authorized nor refuted
    for c in "ACKLV":                                            # letters that stand for an exchange elsewhere
        r = run(holdings=[holding(symbol="QQA-%s.US" % c, stop=90.0)])
        r["capture"] = handed(capture(order(desc="Sell 10 QQA %s" % c), held=(("QQA %s" % c, 10),)))
        got = receipt(r)["readiness"]
        assert (got["broker"]["word"], got["protection"]["word"]) == ("PASS", "PASS"), c


@pytest.mark.parametrize("desc,name", [("Sell 10 QQA", "QQA.US"), ("Sell 10 STP", "STP.US"), ("Sell 10 QQA STP 90", "QQA.US"), ("Sell 10 QQA stop 90.00 GTC", "QQA.US"), ("Sell 10 QQA PRC", ""),
                                       ("Sell 1 QQA Jan15'27 90 P", ""), ("Sell 10 QQA B C", ""), ("Sell 10 shares of QQA", ""), ("Sell QQA", "")])
def test_p2_a_description_that_is_more_than_a_share_is_no_order_of_it(desc, name):
    cap = capture(order(desc=desc))
    assert list(cap["stops"]) == ([name] if name else []) and len(cap["unread"]) == (0 if name else 1)
    assert name == "QQA.US" or words(cap)[1] != "PASS"


# ---------------------------------------------------------------- P3
NIGHT, NEXT = dt.datetime(2026, 12, 23, 20, 30, tzinfo=UTC), dt.datetime(2026, 12, 24, 12, 30, tzinfo=UTC)
EVE = dt.datetime(2026, 12, 24, 17, 0, tzinfo=UTC)              # noon in New York on a day that closes at 13:00


@pytest.mark.parametrize("second,at,later,stands", [
    ("STP 90.00, GTC", NIGHT, NEXT, True), ("STP 90.00, Good Till Canceled", NIGHT, NEXT, True), ("STP 90.00, gtc ", NIGHT, NEXT, True),
    ("STP 90.00, Day", NIGHT, NEXT, False), ("STP 90.00", NIGHT, NEXT, False), ("STP 90.00, GTT", NIGHT, NEXT, False),
    ("STP 90.00, Day", NIGHT, NIGHT + dt.timedelta(minutes=29), True), ("STP 90.00, Day", NIGHT, NIGHT + dt.timedelta(minutes=30), False),
    ("STP 90.00", NIGHT, NIGHT + dt.timedelta(minutes=29), True),
    ("STP 90.00, Day", EVE, EVE + dt.timedelta(minutes=59), True), ("STP 90.00, Day", EVE, EVE + dt.timedelta(minutes=60), False),        # Christmas Eve
    ("STP 90.00, GTC", EVE, EVE + dt.timedelta(hours=20), True),
    ("STP 90.00, Day", EVE + dt.timedelta(hours=2), EVE + dt.timedelta(hours=30), True)])      # placed after the last close: no session has closed since
def test_p3_a_day_order_is_no_stop_after_its_session(second, at, later, stands):
    """Every way: parsed at the later time; parsed early and read later by each of the three readers."""
    late, early = capture(order(second=second), at=at, now=later), capture(order(second=second), at=at, now=at + dt.timedelta(seconds=30))
    assert early["stops"] == {"QQA.US": [(90.0, 10.0)]} and not early["stops_unsure"]
    if stands:
        assert late["stops"] == early["stops"] and not late["stops_unsure"] and late["day_stops"] == early["day_stops"]
    else:
        px, q, why = late["stops_unsure"]["QQA.US"][0]
        assert (px, q) == (90.0, 10.0) and "session has closed since the capture" in why and not late["stops"] and not late["day_stops"]
    for cap in (late, early):
        was = json.dumps(cap, default=str)
        assert bool(ep.broker_evidence(cap, later, 48.0)["stops"]) is stands and bool(ep.capture_stops(cap, later, 48.0)[0]) is stands
        assert bool(ep.broker_evidence(cap, later, 48.0)["unsure"]) is not stands
        h = [{"symbol": "QQA.US", "stop": 90.0}]
        tap.apply_capture(h, {"is_today": True, "picks": []}, cap, 48.0, later)
        assert (h[0]["broker_stop"], h[0]["broker_cover"]) == ((90.0, 10.0) if stands else (None, 0)) and bool(h[0].get("broker_unsure")) is not stands
        assert words(cap, at=later)[1] == ("PASS" if stands else "UNKNOWN")
        assert json.dumps(cap, default=str) == was                                                # no reader changes what it was given


def test_p3_a_day_order_and_one_that_stands_are_not_one_evidence():
    day, gtc = (capture(order(second="STP 90.00, %s" % w)) for w in ("Day", "GTC"))
    assert R.digest(R.canonical(day)) != R.digest(R.canonical(gtc)) and day["day_stops"] == {"QQA.US": [(90.0, 10.0, "DAY")]} and not gtc["day_stops"]


def test_p3_the_capture_says_which_it_is():
    for second, word in (("STP 90.00", ""), ("STP 90.00, Day", "DAY"), ("STP 90.00, Day, GTC", ""), ("STP 90.00, GTD", "")):
        assert capture(order(second=second))["day_stops"] == {"QQA.US": [(90.0, 10.0, word)]}


def test_p3_only_the_day_order_ends():
    cap = capture(order(desc="Sell 6 QQA", second="STP 90.00, Day", total="6", rem="6"), order(desc="Sell 4 QQA", total="4", rem="4"), at=NIGHT, now=NEXT)
    assert cap["stops"] == {"QQA.US": [(90.0, 4.0)]} and [r[:2] for r in cap["stops_unsure"]["QQA.US"]] == [(90.0, 6.0)]
    two = capture(order(desc="Sell 6 QQA", total="6", rem="6"), order(desc="Sell 4 QQA", second="STP 90.00, Day", total="4", rem="4"), at=NIGHT, now=NEXT)
    assert two["stops"] == {"QQA.US": [(90.0, 6.0)]} and [r[:2] for r in two["stops_unsure"]["QQA.US"]] == [(90.0, 4.0)]      # one price: told apart by their shares
    twin = capture(order(desc="Sell 5 QQA", second="STP 90.00, Day", total="5", rem="5"), order(desc="Sell 5 QQA", total="5", rem="5"), at=NIGHT, now=NEXT)
    assert twin["stops"] == {"QQA.US": [(90.0, 5.0)]} and len(twin["stops_unsure"]["QQA.US"]) == 1      # two alike: one of them ended


def test_p3_a_time_that_is_not_known_confirms_no_day_order():
    cap = capture(order(second="STP 90.00, Day"))
    for lost in (dict(cap, as_of=None), dict(cap, as_of="yesterday")):
        assert not ic.believed_at(lost, AT)["stops"]
    assert not ic.believed_at(cap, None)["stops"] and ic.believed_at(dict(cap, as_of=cap["as_of"].isoformat()), AT + dt.timedelta(hours=1))["stops"]


# ---------------------------------------------------------------- P4
def buy(**kw):
    return order(**dict({"side": "BUY", "desc": "Buy 10 QQB", "kind": "LIMIT", "second": "Limit 55.00, GTC", "limit": "55"}, **kw))


@pytest.mark.parametrize("fields,free,unsure", [
    ({}, 1687.5, 0), ({"rem": "4", "cum": "6"}, 2925.0, 0), ({"rem": "0", "cum": "10"}, 3750.0, 0), ({"rem": 0}, 3750.0, 0),
    ({"rem": LEFT, "total": LEFT}, None, 1), ({"rem": LEFT, "total": LEFT, "cum": LEFT}, None, 1), ({"rem": "", "total": " "}, None, 1), ({"rem": "ten"}, None, 1),
    ({"rem": "-4"}, None, 1), ({"rem": "nan", "total": "nan"}, None, 1), ({"rem": LEFT, "total": "-3"}, None, 1), ({"rem": LEFT}, 1687.5, 1),
    ({"status": "FILLED", "rem": LEFT, "total": LEFT}, 3750.0, 0), ({"status": "CANCELLED", "rem": "ten"}, 3750.0, 0), ({"status": "Expired"}, 3750.0, 0)])
def test_p4_a_purchase_of_unknown_size_holds_the_cash(fields, free, unsure):
    cap = capture(buy(**fields), held=())
    assert dp.capture_cash(cap, 30.0)[0] == free
    page = tap.apply_capture([], {"is_today": True, "picks": []}, cap, 30.0, AT + dt.timedelta(minutes=6))
    assert page["complete"] is (free is not None) and page["cash"] == free
    assert len(cap["unread"]) + len(cap["buys_unsure"]) == unsure
    ticket = [row("QQB.US", Qty="10", **{"Zone Low": "53", "Zone High": "56", "Entry": "55", "Stop": "50"})]
    broker, _p = words(cap, rows=ticket)
    assert (broker == "PASS") is (not unsure and fields.get("rem") != "4"), broker              # the plan's own purchase of ten: known, or not


def test_p4_what_the_cut_does_without_the_brokers_cash_leaves_the_order_unread():
    """The plan may fall back on the cash ledger; the broker's word on the day stays UNKNOWN whatever the cut sized by."""
    cap = capture(buy(rem=LEFT, total=LEFT), order())
    none, why = dp.capture_cash(cap, 30.0)
    assert none is None and "the cash it holds is not known" in why
    assert dp.sizing_cash(3750.0, 3000.0, "ibkr", none) == (3000.0, "snapshot (lower than the panel)")
    broker, protection = words(cap)
    assert (broker, protection) == ("UNKNOWN", "UNKNOWN")                       # an order that could not be read may be a sale too: neither word is PASS
    r = run(holdings=[holding(symbol="QQA.US", stop=90.0)])
    r["capture"] = handed(cap)
    kept = receipt(r)["evidence"]["broker_capture"]
    assert kept["unread"] == [{"side": "BUY", "type": "LIMIT", "qty": None, "limit": 55.0, "symbol": "QQB.US"}] and "buys_unsure" in kept and "day_stops" in kept


@pytest.mark.parametrize("fields,stops,unsure", [({}, 1, 0), ({"rem": "ten"}, 0, 1), ({"rem": "-2"}, 0, 1), ({"rem": LEFT, "cum": LEFT}, 0, 1), ({"rem": LEFT, "cum": "0"}, 1, 0), ({"rem": "0"}, 0, 0)])
def test_p4_a_stop_whose_remainder_cannot_be_read_is_not_confirmed(fields, stops, unsure):
    cap = capture(order(**fields))
    assert (len(cap["stops"]), len(cap["stops_unsure"]), len(cap["unread"])) == (stops, unsure, 0)
    assert words(cap)[1] == ("PASS" if stops else "UNKNOWN" if unsure else "BLOCK")
    lost = capture(order(rem=LEFT, total=LEFT, cum=LEFT))
    assert len(lost["unread"]) == 1 and words(lost)[1] == "UNKNOWN"


# ---------------------------------------------------------------- P5: the review of 32d9f154
def page(cap, held=(), picks=(), at=AT + dt.timedelta(minutes=6)):
    """(the broker's view, the page) as the action plan makes them, in paper mode."""
    plan = {"picks": list(picks), "is_today": True, "quality": "VERIFIED", "pipeline": []}
    view = tap.apply_capture(list(held), plan, cap, 48.0, at)
    return view, tap.build(list(held), plan, {}, [], T._T17_AGES, dict(T.K, paper=("paper", "")), extra={"broker": view, "cash": view["cash"]})


def lot(symbol="QQA-B.US", qty=10.0):
    return dict(tap.read_holdings(T.EXIT)[0], symbol=symbol, qty=qty, entry=100.0, stop=90.0, last=100.0, action="HOLD", broker_stop=None)


def pick(symbol="QQB-C.US"):
    return {"symbol": symbol, "status": "OPEN", "qty": 10, "entry": 55.0, "zone_low": 53.0, "zone_high": 56.0, "stop": 50.0, "ccy": "USD", "price": 55.0}


@pytest.mark.parametrize("held", ["QQA-B", "QQA B"])
@pytest.mark.parametrize("sold", ["QQA-B", "QQA B", "QQA.B", "QQA/B"])
def test_p5_the_page_sees_the_stop_that_the_receipt_sees(held, sold):
    """A second stop beside a working one could sell more shares than are held."""
    h, cap = lot(), capture(order(desc="Sell 10 " + sold), held=((held, 10),))
    _view, d = page(cap, [h])
    assert words(cap) == ("PASS", "PASS") and h["at_broker"] and (h["broker_stop"], h["broker_cover"], h["broker_qty"]) == (90.0, 10.0, 10.0)
    assert not [s for s in d["steps"] if "place one" in s["do"]]
    stranger = lot("QQAB.US")
    _view, d = page(cap, [stranger])
    assert not stranger["at_broker"]


def test_p5_the_orders_of_two_spellings_stand_together():
    h = lot()
    cap = capture(order(desc="Sell 6 QQA-B", total="6", rem="6"), order(desc="Sell 4 QQA B", second="STP 91.00, GTC", total="4", rem="4"), held=(("QQA-B", 7), ("QQA B", 3)))
    page(cap, [h])
    assert (h["broker_stop"], h["broker_cover"], h["broker_qty"]) == (90.0, 10.0, 10.0)
    torn = lot()
    page(capture(order(desc="Sell 10 QQA B", status="PENDING_CANCEL"), held=(("QQA-B", 10),)), [torn])
    assert torn["broker_unsure"] and torn["broker_cover"] == 0


@pytest.mark.parametrize("name,same", [("QQB-C", True), ("QQB C", True), ("QQB.C", True), ("QQBC", False)])
def test_p5_the_plans_own_purchase_is_found_whatever_its_spelling(name, same):
    cap = capture(order(), buy(desc="Buy 10 " + name), cash=3000.0)
    view, d = page(cap, picks=[pick()])
    assert bool(d["picks"][0].get("paper_placed")) is same and view["reserved"] == (0 if same else 2062.5)
    assert list(view["open_orders"]) == (["QQB-C.US"] if same else []) and list(view["all_buys"]) == (["QQB-C.US"] if same else ["QQBC.US"])
    late = capture(buy(desc="Buy 10 " + name, second="Limit 55.00, Day"), at=NIGHT)
    view, d = page(late, picks=[pick()], at=NEXT)
    assert bool(d["picks"][0].get("placed_stale")) is same and list(view["day_buys"]) == (["QQB-C.US"] if same else [])


def test_p5_the_shares_already_held_are_counted_under_either_spelling():
    for held in ("QQB-C", "QQB C"):
        _view, d = page(capture(buy(desc="Buy 10 QQB-C"), order(desc="Sell 10 QQB-C"), held=((held, 10),)), picks=[pick()])
        assert d["picks"][0]["placed_stop"] == (90.0, 10.0, 0, 10.0)


def test_p5_a_sale_that_works_on_a_closed_position_is_seen_under_either_spelling():
    raw = capture(order(desc="Sell 10 QQA B"), held=())
    raw["closed_today"] = {"QQA.B": {"day_pnl_usd": 5.0, "price": 90.0}}
    h = lot()
    page(raw, [h])
    assert h["closed_at_broker"] and h["open_sells"] == [("stop", 90.0, 10.0)]
    back = capture(order(desc="Sell 10 QQA B"), held=(("QQA-B", 10),))
    back["closed_today"] = {"QQA.B": {"day_pnl_usd": 5.0, "price": 90.0}}
    h = lot()
    page(back, [h])
    assert h["at_broker"] and not h.get("closed_at_broker")


@pytest.mark.parametrize("fields,free", [
    ({"side": "SELL", "desc": "Buy 10 QQB", "limit": LEFT}, None), ({"side": "SELL", "desc": "Buy QQB", "limit": LEFT}, None), ({"side": "SELL", "desc": "Buy QQB"}, 1687.5),
    ({"side": "SELL", "desc": "Buy 10 QQB"}, 1687.5), ({"side": "SELL", "desc": " buy"}, 1687.5), ({"side": "UNKNOWN", "rem": "ten"}, None), ({"side": 0, "rem": "ten"}, None),
    ({"rem": LEFT, "total": "0"}, None), ({"rem": LEFT, "total": 0}, None), ({"rem": "0", "cum": "10"}, 3750.0), ({"rem": "12"}, None), ({"rem": "10", "cum": "6"}, None),
    ({"rem": "4", "cum": "0"}, 2925.0), ({"rem": True}, None), ({"rem": "1,0"}, None), ({"total": "ten"}, None), ({"cum": -4}, None), ({"limit": "5,5"}, None), ({"desc": "Buy 20 QQB"}, None), ({"side": "SELL", "desc": "Selling"}, 3750.0)])
def test_p5_an_order_that_may_be_a_purchase_holds_its_cash(fields, free):
    cap = capture(buy(**fields), held=())
    assert dp.capture_cash(cap, 30.0)[0] == free
    assert free is not None or words(cap)[0] != "PASS"


@pytest.mark.parametrize("fields,ok", [
    ({"side": None}, True), ({"side": "  "}, True), ({"side": "0"}, False), ({"side": 0}, False), ({"side": False}, False), ({"side": 1}, False), ({"side": ["SELL"]}, False),
    ({"desc": "Sell 10 QQA STP 90"}, True), ({"desc": "Sell 10 QQA STP 90.00, GTC"}, True), ({"desc": "Sell 10 QQA STOP"}, True),
    ({"desc": "Sell 10 QQA STP 80"}, False), ({"desc": "Sell 10 QQA STP 90, Day"}, False), ({"desc": "Sell 10 QQA LMT 90"}, False), ({"desc": "Sell 10 QQA."}, False),
    ({"desc": "Sell 10 .QQA"}, False), ({"desc": "Sell 10 QQA TRAILERS INC"}, False), ({"desc": "Sell 10 QQA STP QQB"}, False), ({"desc": "Sell 10 QQA STPX"}, False), ({"desc": "Sell 10 QQA STP90"}, False),
    ({"desc": "Sell 1,0 QQA"}, False), ({"desc": "Sell 20 QQA"}, False), ({"kind": "NOT_STOP"}, False), ({"kind": "STOPPED"}, False), ({"kind": ""}, False), ({"kind": "LIMIT"}, False),
    ({"kind": "stop"}, True), ({"kind": "STP LMT", "second": "STP LMT 90 89, GTC"}, True), ({"kind": "STOP_LIMIT", "second": "STP LMT 90.00 89.00, GTC"}, True),
    ({"second": "Limit 90.00, GTC"}, False), ({"second": "STP 9,0.00, GTC"}, False), ({"second": "STP QQB 90, GTC"}, False), ({"rem": "1,0"}, False), ({"rem": True}, False),
    ({"total": "5", "rem": "10"}, False), ({"cum": "6"}, False), ({"cum": "ten"}, False), ({"total": "ten"}, False), ({"rem": -4}, False), ({"rem": [10]}, False), ({"rem": LEFT, "total": 5, "cum": -5}, False), ({"rem": LEFT, "total": "0"}, False), ({"rem": LEFT, "total": "5", "cum": "-5"}, False), ({"rem": LEFT, "cum": "14"}, False),
    ({"rem": LEFT, "total": "15", "cum": "5"}, True), ({"total": "25", "cum": "5"}, True), ({"rem": 10, "total": 10.0, "cum": 0}, True)])
def test_p5_a_stop_is_cover_by_a_whole_row_alone(fields, ok):
    """What does not hold together stays visible: a row to verify at the broker, and never a stop that is missing."""
    cap = capture(order(**fields))
    assert (words(cap)[1] == "PASS") is ok
    assert bool(ep.broker_evidence(cap, AT + dt.timedelta(minutes=5))["stops"]) is ok or fields.get("second", "").startswith("STP ")
    assert ok or cap["unread"] or cap["stops_unsure"] or cap["limits"] or cap["stops"] == {"QQA.US": [(None, 10.0)]}


@pytest.mark.parametrize("term,ok", [("GTC", True), ("gtc", True), ("Good Till Canceled", True), ("Good-Til-Cancelled", True), ("Day", False), ("Day, GTC", False), ("GTC, Day", False),
                                     ("GTT", False), ("GTC GTC", False), ("GTC?", False), ("GTD", False), ("Good Till Date", False)])
def test_p5_only_one_plain_word_holds_a_stop_across_a_close(term, ok):
    for sep in (", ", " "):
        cap = capture(order(second="STP 90.00" + sep + term), at=NIGHT)
        assert cap["stops"] == {"QQA.US": [(90.0, 10.0)]}                                  # until the close it works, whatever its time in force
        assert (words(cap, at=NEXT)[1] == "PASS") is ok and bool(ep.broker_evidence(cap, NEXT)["stops"]) is ok


def test_p5_what_is_no_name_is_no_share():
    assert ic.security_of("QQA.") == "QQA." and ic.security_of(".QQA") == ".QQA" and ic.security_of("qqa b") == ic.security_of("QQA-B.US") == ic.security_of("QQA.B") != ic.security_of("QQAB")
    h = lot("QQA.US")
    page(capture(order(), held=(("QQA.", 10),)), [h])
    assert not h["at_broker"]
    both = ic.by_security({"positions": {"QQA-B.US": 1.0}, "closed_today": {"QQA.B": {"price": 1.0}, "QQC.US": {"price": 2.0}}})
    assert both["closed_today"] == {"QQC.US": {"price": 2.0}} and both["spelt"] == {ic.security_of("QQA.B"): "QQA-B.US"}


def test_p5_a_sale_limit_whose_shares_do_not_hold_together_is_to_be_verified():
    good = capture(order(), order(kind="LIMIT", second="Limit 110.00, GTC", limit="110"))
    assert good["limits"] == {"QQA.US": [(110.0, 10.0)]} and words(good) == ("PASS", "PASS")
    for fields in ({"rem": "ten"}, {"rem": "12"}, {"cum": "6"}):
        cap = capture(order(), order(kind="LIMIT", second="Limit 110.00, GTC", limit="110", **fields))
        assert not cap["limits"] and [u["side"] for u in cap["unread"]] == ["SELL"] and words(cap) == ("UNKNOWN", "UNKNOWN")


def test_p5_no_size_at_all_is_not_nothing_left():
    for desc in ("Sell 10 QQA", "Sell QQA"):
        cap = capture(order(desc=desc, rem=LEFT, total="0"))
        assert len(cap["unread"]) + len(cap["stops_unsure"]) == 1 and words(cap)[1] == "UNKNOWN"


def test_p5_a_working_sale_of_no_known_kind_is_seen():
    for kind in ("MARKET", "TRAILING_STOP", "MOC", ""):
        cap = capture(order(kind=kind, second="Day"))
        assert [(u["side"], u["qty"]) for u in cap["unread"]] == [("SELL", 10.0)] and words(cap)[1] == "UNKNOWN" and dp.capture_cash(cap, 30.0)[0] == 3750.0


# ---------------------------------------------------------------- P6: the review of c980a0cc
@pytest.mark.parametrize("broker,book,same", [
    ("QQA", "QQA.N", True), ("QQA N", "QQA.N", False), ("QQA N", "QQA-N.US", True), ("QQA", "QQA-N.US", False), ("QQA L", "QQA.L", False), ("QQA L", "QQA-L.US", True),
    ("QQA B", "QQA.B.US", True), ("QQA", "QQA.US", True), ("QQAB", "QQA-B.US", False)])
def test_p6_each_side_is_named_by_its_own_rule_and_every_reader_agrees(broker, book, same):
    """The workbook's QQA.N is QQA of the New York exchange; the broker's "QQA N" is a class of it."""
    cap = capture(order(desc="Sell 10 " + broker), held=((broker, 10),))
    h = lot(book)
    page(cap, [h])
    word, _said = ep.stop_check(book, {"ok": True, "stop": 90, "shares": 10}, ep.broker_evidence(cap, AT), {})
    r = run(holdings=[holding(symbol=book, stop=90.0)])
    r["capture"] = handed(cap)
    assert (h["at_broker"], word == "ALIGNED", receipt(r)["readiness"]["protection"]["word"] == "PASS") == (same, same, same)
    bought = capture(order(), buy(desc="Buy 10 " + broker.replace("QQA", "QQB")), cash=3000.0)
    view, d = page(bought, picks=[pick(book.replace("QQA", "QQB"))])
    assert (view["reserved"], bool(d["picks"][0].get("paper_placed"))) == ((0, True) if same else (2062.5, False))


def test_p6_the_exit_plans_own_reading_of_the_stop_goes_by_the_word_of_the_security():
    assert ep._plain_key("QQA.N") == ep._plain_key("QQA.US") == ep._their_key("QQA.US") == "QQA" and ep._their_key("QQA.N") == ep._plain_key("QQA-N.US") == "QQA-N"
    assert ep._lot_key({"broker_symbol": "QQA.N"}, "QQA.US") == "QQA-N" and ep._lot_key({}, "QQA.N") == "QQA" and ep._plain_key("2222.SR") == "2222.SR"
    assert all(ep._plain_key("QQA." + x) != ep._their_key("QQA." + x) == ep._plain_key("QQA-%s.US" % x) == "QQA-" + x for x in "CFTVNL")      # the letters that name an exchange
    assert ep.book_symbol("QQA.N", ["QQA.US", "QQA-N.US"]) == "QQA-N.US" and ep.book_symbol("QQA.B", ["QQA.US", "QQA.B.US"]) == "QQA.B.US"


@pytest.mark.parametrize("fields,free,sure", [
    ({}, 1687.5, True), ({"desc": "Buy 10 QQB LMT 55"}, 1687.5, True), ({"desc": "Buy 10 QQB LMT 55.00, GTC"}, 1687.5, True), ({"desc": "Buy 10 QQB LMT 95"}, None, False),
    ({"second": "Limit 95, GTC"}, None, False), ({"second": "Limit 55 54, GTC"}, None, False), ({"second": "Limit QQB 95, GTC"}, None, False), ({"kind": "MARKET", "second": "Market, GTC"}, None, False), ({"kind": "STP"}, None, False),
    ({"kind": ""}, None, False), ({"kind": "LIMITED"}, None, False), ({"desc": "Buy 10 QQB LMT 95", "side": "SELL"}, None, False), ({"desc": "Buy 20 QQB"}, None, False),
    ({"desc": "Buy 20 QQB PRC"}, None, False), ({"desc": "Buy 10 QQB PRC"}, 1687.5, False), ({"desc": "Buy 10 QQB PRC LMT 95"}, None, False), ({"desc": "Buy 1,0 QQB PRC"}, None, False),
    ({"desc": "Buy 10 QQB LMT QQC"}, None, False), ({"kind": "STP LMT", "second": "STP LMT 54 55, GTC"}, 1687.5, True), ({"kind": "STP LMT", "second": "STP LMT 54 56, GTC"}, None, False)])
def test_p6_a_purchase_holds_a_known_amount_only_by_statements_that_agree(fields, free, sure):
    cap = capture(buy(**fields), held=())
    ticket = [row("QQB.US", Qty="10", **{"Zone Low": "53", "Zone High": "56", "Entry": "55", "Stop": "50"})]
    assert (dp.capture_cash(cap, 30.0)[0], page(cap)[0]["cash"], words(cap, rows=ticket)[0] == "PASS") == (free, free, sure)
    view, d = page(cap, picks=[pick("QQB.US")])
    assert bool(d["picks"][0].get("paper_placed")) is sure and view["complete"] is (free is not None)      # the pick's own order is no exception


@pytest.mark.parametrize("fields,stays", [
    ({}, True), ({"desc": "Buy 10 QQB LMT 55, GTC", "second": "Limit 55"}, True), ({"second": "Limit 55, Day"}, False), ({"desc": "Buy 10 QQB LMT 55, Day", "second": "Limit 55"}, False),
    ({"desc": "Buy 10 QQB LMT 55, Day"}, False), ({"second": "Limit 55, Day GTC"}, False), ({"second": "Limit 55, GTC, Day"}, False)])
def test_p6_a_purchase_for_the_day_is_one_wherever_that_is_said(fields, stays):
    cap = capture(buy(**fields), held=(), at=NIGHT)
    assert cap["day_buys"] == ({} if stays else {"QQB.US": 10.0})
    assert (dp.capture_cash(cap, 30.0, NEXT, True)[0] is not None) is stays and dp.capture_cash(cap, 30.0, NIGHT, True)[0] == 1687.5
    d = page(cap, picks=[pick("QQB.US")], at=NEXT)[1]
    assert bool(d["picks"][0].get("paper_placed")) is stays


@pytest.mark.parametrize("fields,now,later", [
    ({"second": "STP 90, Day, GTC"}, True, False), ({"second": "LMT 90, GTC"}, False, False), ({"second": "LMT 90, Day, GTC"}, False, False), ({"second": "STP 90E-1, GTC"}, False, False),
    ({"second": "STP 90 70, GTC"}, False, False), ({"second": "STP 90,80, GTC"}, False, False), ({"second": "STP LMT 90 89, GTC"}, False, False), ({"limit": "89"}, False, False),
    ({"kind": "STOP_LIMIT", "second": "STP LMT 90 89, GTC", "limit": "89"}, True, True), ({"kind": "STOP_LIMIT", "second": "STP LMT 90 89, GTC", "limit": "80"}, False, False),
    ({"kind": "STOP_LIMIT", "second": "STP LMT 90 89 88, GTC"}, False, False), ({"kind": "STOP_LIMIT", "second": "STP 90, GTC"}, False, False),
    ({"kind": "STOP_LIMIT", "second": "STP LMT 90 89, GTC", "desc": "Sell 10 QQA STP LMT 90 84"}, False, False), ({"second": "STP 90, G T C"}, True, False), ({"second": "STP 90, --GTC--"}, True, False),
    ({"second": "STP 90", "desc": "Sell 10 QQA STP 90, GTC"}, True, True), ({"second": "STP 90, GTC", "desc": "Sell 10 QQA STP 90, Day"}, False, False), ({"status": "Pre-Submitted"}, True, True),
    ({"status": "Partially Filled"}, True, True), ({"status": ["NEW"]}, False, False), ({"status": "NEW?"}, False, False), ({"status": "WORKING 0"}, False, False), ({"status": "N.E.W"}, False, False),
    ({"total": "1", "cum": "0.8", "rem": "0.2", "desc": "Sell 0.2 QQA", "held": 0.2}, True, True)])
def test_p6_a_stop_protects_by_a_kind_a_price_and_a_status_in_their_own_words(fields, now, later):
    cap = capture(order(**{k: v for k, v in fields.items() if k != "held"}), at=NIGHT, held=(("QQA", fields.get("held", 10)),))
    assert [words(cap, at=t)[1] == "PASS" for t in (NIGHT, NEXT)] == [now, later]


@pytest.mark.parametrize("fields,ask", [
    ({"desc": "Sell 10 QQA STP 80"}, False), ({"desc": "Sell 10 QQA STP 90, Day"}, False), ({"rem": LEFT, "total": LEFT, "cum": LEFT}, False), ({"desc": "Sell 10 QQA PRC"}, False),
    ({"kind": "MARKET", "second": "Day"}, False), ({"side": "UNKNOWN"}, False), ({"status": "PENDING_CANCEL"}, False), ({"status": "CANCELLED"}, True), ({"desc": "Sell 10 QQC STP 80"}, True),
    ({"side": "BUY", "desc": "Buy 10 QQA PRC", "kind": "LIMIT", "second": "Limit 90, GTC", "limit": "90"}, True)])
def test_p6_no_second_stop_is_asked_for_while_an_order_may_sell_the_shares(fields, ask):
    """On the page, and in the exit plan's own sentence; of the share that the order names, or of every one when it names none."""
    cap, h = capture(order(**fields)), lot("QQA.US")
    steps = page(cap, [h])[1]["steps"]
    assert any(": place one at" in s["do"] for s in steps) is ask and any("at IBKR first" in s["do"] for s in steps) is not ask
    said = ep.stop_check("QQA.US", {"ok": True, "stop": 90, "shares": 10}, ep.broker_evidence(cap, AT), {})[1]
    assert ("check it at the broker" in said) is not ask
    assert ask or words(cap)[1] != "PASS"


def test_p6_a_possible_sale_on_a_closed_position_is_seen():
    cap = capture(order(desc="Sell 10 QQA STP 80"), held=())
    cap["closed_today"] = {"QQA.US": {"day_pnl_usd": 5.0, "price": 90.0}}
    h = lot("QQA.US")
    page(cap, [h])
    assert h["closed_at_broker"] and h["open_sells"] == [("order", None, 10.0)]
    assert ep.broker_evidence(cap, AT)["unsure"] == {"QQA": [(None, 10.0, "its row proves no working stop")]}


@pytest.mark.parametrize("fields", [{"rem": LEFT, "cum": "6"}, {"second": "Limit 95, GTC"}])
def test_p6_a_purchase_that_is_not_plain_is_to_be_verified_and_not_called_working(fields):
    cap = capture(buy(**fields), held=())
    p = page(cap, picks=[pick("QQB.US")])[1]
    assert p["picks"][0]["placed"] and p["picks"][0]["placed_unsure"] == 10.0 and not p["picks"][0].get("paper_placed")
    said = " ".join(s["do"] for s in p["steps"])
    assert "IBKR lists an order for up to 10 shares. Verify QQB.US before any new buy" in said and "already working" not in said
    assert tap._pick_order(p["picks"][0], "WATCH")[0].startswith("LISTED at IBKR: up to 10 share(s)")


# ---------------------------------------------------------------- P7: the review of 80a8b5c7
SALE = {"side": (("SELL", "sell ", None), ("BUY", "UNKNOWN", 0)),
        "desc": (("Sell 10 QQA", "Sell 10 QQA STP 90", "Sell 10 QQA STP 90.00, GTC", "Sell 10.0 QQA.US"),
                 ("Buy 10 QQA", "Sell 20 QQA", "Sell 1,0 QQA", "Sell 10 QQA.", "Sell 10 QQA PRC", "Sell 10 QQA STP 80", "Sell 10 QQA LMT 90", "Sell 10 QQA STP 90, Day", "Sell 10 QQA STP QQC", "10 QQA", "")),
        "kind": (("STOP", "stp"), ("LIMIT", "STOP_LIMIT", "NOT_STOP", "MARKET", "", None)),
        "second": (("STP 90.00, GTC", "STP 90; Good Till Canceled"), ("STP 90, MARKET", "TRAILING STOP", "LMT 90, GTC", "STP 9,0, GTC", "STP 90 80, GTC", "STP LMT 90 0, GTC", "STP 0, GTC", "STP GTC 90")),
        "limit": ((LEFT, "", "0"), ("89", "5,5")),
        "rem": (("10", 10.0), ("ten", "1,0", "-10", "11", True)), "total": (("10", LEFT), ("5", "x")), "cum": (("0", LEFT), ("6", "-1")),
        "status": (("NEW", "Pre-Submitted", "REPLACED"), ("NEW?", "", "PENDING_CANCEL", ["NEW"]))}
PURCHASE = {"side": (("BUY", "buy "), ("SELL", "UNKNOWN", False)),
            "desc": (("Buy 10 QQB", "Buy 10 QQB LMT 55", "Buy 10 QQB LIMIT 55.00, GTC"), ("Sell 10 QQB", "Buy 20 QQB", "Buy 1,0 QQB", "Buy 10 QQB PRC", "Buy 10 QQB LMT 95", "Buy 10 QQB STP 55", "Buy 10 QQB.", "")),
            "kind": (("LIMIT", "lmt"), ("MARKET", "STP", "LIMITED", "")), "second": (("Limit 55.00, GTC", "LMT 55 GTC"), ("Limit 95, GTC", "Limit 55, MARKET", "Limit 55 54", "Market, GTC", "Limit 0, GTC")),
            "limit": (("55", 55.0), ("5,5", "0", "-5", LEFT, "95")), "rem": (("10", 10), ("ten", "11", "1,0", False)), "total": (("10", LEFT), ("5", "x")), "cum": (("0", LEFT), ("6", "-1")),
            "status": (("NEW", "Pre-Submitted", "REPLACED"), ("NEW?", "", "PENDING_CANCEL", ["NEW"]))}
KEEPS_THE_AMOUNT = {("side", x) for x in ("SELL", "UNKNOWN", False)} | {("desc", x) for x in ("Sell 10 QQB", "Buy 10 QQB PRC", "Buy 10 QQB.", "")}       # which share, or which side: what it can cost is known


def rows_of(table):
    """Every whole row by one spelling of each field at a time; and every fault of every field, with each whole spelling of every other field."""
    first = {k: good[0] for k, (good, _bad) in table.items()}
    whole = [dict(first, **{k: v}) for k, (good, _bad) in table.items() for v in good]
    torn = [((f, x), dict(first, **{k: v}, **{f: x}) if k != f else dict(first, **{f: x})) for f, (_g, bad) in table.items() for x in bad for k, (good, _b) in table.items() for v in good]
    return whole, [(at, f) for at, f in torn if not (at == ("cum", "6") and f["total"] is LEFT)]      # a filled part without a total beside it fits what is left: no contradiction


def test_p7_one_statement_that_does_not_fit_takes_the_proof_from_a_stop_everywhere():
    whole, torn = rows_of(SALE)
    for f in whole:
        cap, h = capture(order(**f)), lot("QQA.US")
        d = page(cap, [h])[1]
        assert words(cap) == ("PASS", "PASS") and not [s for s in d["steps"] if "IBKR first" in s["do"] or "place one" in s["do"]], f
        assert ep.stop_check("QQA.US", {"ok": True, "stop": 90, "shares": 10}, ep.broker_evidence(cap, AT), {})[0] == "ALIGNED", f
    seen = set()
    for (field, bad), f in torn:
        cap, h = capture(order(**f)), lot("QQA.US")
        said = [s["do"] for s in page(cap, [h])[1]["steps"]]
        assert words(cap)[1] != "PASS", f
        assert ep.stop_check("QQA.US", {"ok": True, "stop": 90, "shares": 10}, ep.broker_evidence(cap, AT), {})[0] != "ALIGNED", f
        if not (f["side"] is None and bad == "Buy 10 QQA"):                                 # but one that its whole row calls a purchase, it may sell the shares
            assert not [s for s in said if ": place one at" in s], f
        seen.add(field)
    assert seen == set(SALE) and len(torn) > 900


def shown(d, sym="QQB.US"):
    """(the words beside a symbol in any table of the drawn page, the kinds of its steps)"""
    return {str(r[1]) for r in tap.page_rows(d, "stamp", "day", dict(T.K, paper=("paper", ""))) if r and r[0] == sym}, {s.get("kind") for s in d["steps"] if s["symbol"] == sym}


def test_p7_one_statement_that_does_not_fit_takes_the_proof_from_a_purchase_everywhere():
    whole, torn = rows_of(PURCHASE)
    ticket = [row("QQB.US", Qty="10", **{"Zone Low": "53", "Zone High": "56", "Entry": "55", "Stop": "50"})]
    for f in whole:
        cap = capture(buy(**f), held=())
        view, d = page(cap, picks=[pick("QQB.US")])
        assert words(cap, rows=ticket)[0] == "PASS" and d["picks"][0].get("paper_placed") and (view["complete"], d["cash_left"], dp.capture_cash(cap, 30.0)[0]) == (True, 1687.5, 1687.5), f
        assert "PLACED" in shown(d)[0] and "verify" not in shown(d)[1], f
    for (field, bad), f in torn:
        cap = capture(buy(**f), held=())
        view, d = page(cap, picks=[pick("QQB.US")])
        p = d["picks"][0]
        assert words(cap, rows=ticket)[0] != "PASS" and not p.get("paper_placed") and tap._pick_decision(p)[0] == "WATCH", f
        assert "WORKING at IBKR" not in tap._pick_order(p, "WATCH")[0] and tap.day_tiles(d, 0, [], [])[1][1] == "0 of 1", f
        assert not shown(d)[0] & {"PLACED", "REDUCE ORDER", "PAPER BUY"} and "VERIFY" in shown(d)[0] and shown(d)[1] == {"verify"}, f
        known = field == "status" or (type(bad) in (str, bool) and (field, bad) in KEEPS_THE_AMOUNT)
        assert dp.capture_cash(cap, 30.0)[0] == page(cap)[0]["cash"] == (1687.5 if known else None), (field, bad, f)
        assert view["complete"] is known and d["cash_left"] == (1687.5 if known else None), (field, bad, f)


def test_p7_a_purchase_named_by_an_unread_order_is_not_asked_for_again():
    def funded(cap, *names):
        plan = {"is_today": True, "quality": "VERIFIED", "pipeline": [], "picks": [pick(s) for s in names]}
        view = tap.apply_capture([], plan, cap, 30, AT)
        return tap.build([], plan, {}, [], T._T17_AGES, dict(T.K, paper=None, order_size=True), extra={"broker": view, "cash": view["cash"]})
    for side in ("UNKNOWN", "SELL"):
        d = funded(capture(buy(side=side), held=(), cash=9000.0), "QQB.US", "QQC.US")
        said = [s["do"] for s in d["steps"]]
        assert not [s for s in said if s.startswith("Buy 10 QQB.US")] and [s for s in said if s.startswith("Buy 10 QQC.US")]
        assert "may already buy it" in tap._pick_order(d["picks"][0], "WATCH")[0] and "does not say plainly what it does with this share" in " ".join(said)
    d = funded(capture(buy(rem="ten", total="x"), held=(), cash=9000.0), "QQB.US")             # a purchase of an unknown size: neither its cash nor the pick is free
    assert d["cash_left"] is None and tap._pick_decision(d["picks"][0])[0] == "WATCH" and "may already buy it" in tap._pick_order(d["picks"][0], "WATCH")[0]
    twelve = capture(buy(desc="Buy 12 QQB", total="12", rem=LEFT), held=(), cash=1120.0)
    d = funded(twelve, "QQB.US", "QQC.US")
    assert d["cash_left"] == 1725 and d["picks"][1]["unfunded"] and not d["picks"][0].get("order_excess")      # all that it can still cost, and no cut that nobody made
    d = funded(capture(buy(desc="Buy 12 QQB", total="12", rem="12"), held=(), cash=1120.0), "QQB.US", "QQC.US")
    assert d["picks"][0]["order_excess"] == (12.0, 10)                                       # a plain one is still cut to the plan


@pytest.mark.parametrize("fields,proved", [({}, True), ({"limit": LEFT}, True), ({"second": "STP LMT 90 0, GTC", "limit": LEFT}, False), ({"second": "STP LMT 90, GTC", "limit": "0"}, False),
                                           ({"second": "STP LMT 90, GTC", "limit": "-5"}, False), ({"second": "STP LMT 90, GTC", "limit": "5,5"}, False)])
def test_p7_the_limit_of_a_stop_limit_is_a_price(fields, proved):
    cap = capture(order(**dict({"kind": "STOP_LIMIT", "second": "STP LMT 90 89, GTC", "limit": "89"}, **fields)))
    assert (words(cap)[1] == "PASS") is proved and bool(cap["stops"]) is proved and bool(cap["unread"]) is not proved


def test_p7_a_market_order_is_counted_as_before():
    cap = capture(buy(kind="MARKET", second="Market, Day", limit=LEFT), held=())
    view, d = page(cap, picks=[pick("QQB.US")])
    assert view["complete"] and d["cash_left"] == 3750 - 10 * 56 * 3.75 and dp.capture_cash(cap, 30.0)[0] is None and not cap["buys_unsure"]
    for other in ({"kind": "STOP", "second": "STP 90, GTC", "limit": LEFT}, {"kind": "STOP", "second": "STP 90, GTC", "limit": "0"}):      # a stop names no most that it can pay
        cap = capture(buy(**other), held=())
        view, d = page(cap, picks=[pick("QQB.US")])
        assert cap["buys_unsure"] == {"QQB.US": 10.0} and not view["complete"] and d["cash_left"] is None and tap._pick_decision(d["picks"][0])[0] == "WATCH"
    assert tap.commit_cost(dict(pick("QQB.US"), placed=[(-5.0, 10.0)])) == tap.commit_cost(dict(pick("QQB.US"), placed=[(0.0, 10.0)])) == 2100.0


@pytest.mark.parametrize("fields,stays", [({}, True), ({"side": "UNKNOWN"}, True), ({"side": "UNKNOWN", "second": "Limit 55, Day"}, False), ({"desc": "Buy 10 QQB PRC", "second": "Limit 55, Day"}, False),
                                          ({"second": "Limit 55, Day/GTC"}, False), ({"second": "Limit 55, Day-GTC"}, False), ({"second": "Limit 55, (Day)"}, False), ({"second": "Limit 55, Today"}, True), ({"second": "Limit 55, IOC"}, True), ({"second": "Limit 55"}, True),
                                          ({"second": "Limit 55, Day+Ext"}, True), ({"second": "Limit 55, Good Till Canceled"}, True)])
def test_p7_the_day_of_a_purchase_is_not_lost_with_its_name(fields, stays):
    cap = capture(buy(**fields), held=(), at=NIGHT)
    sale = capture(order(desc="Sell 10 QQB PRC", second="STP 90, Day"), order(kind="ODD", second="STP 90, Day"), held=(), at=NIGHT)
    assert len(sale["unread"]) == 2 and sale["day_buys"] == {} and dp.capture_cash(sale, 30.0, NEXT, True)[0] is not None      # a sale takes no cash
    assert dp.capture_cash(cap, 30.0, NIGHT, True)[0] == 1687.5 and (dp.capture_cash(cap, 30.0, NEXT, True)[0] is not None) is stays


@pytest.mark.parametrize("fields,place", [
    ({}, False), ({"status": "PENDING_CANCEL"}, False), ({"desc": "Sell 10 QQB STP 40"}, False), ({"desc": "Sell 10 QQB PRC"}, False), ({"side": "UNKNOWN"}, False), ({"status": "CANCELLED"}, True),
    ({"desc": "Sell 10 QQC", "status": "PENDING_CANCEL"}, True), ({"desc": "Sell 10 QQC STP 40"}, True)])
def test_p7_the_stop_of_a_working_purchase_may_be_there_already(fields, place):
    sale = order(**dict({"desc": "Sell 10 QQB", "second": "STP 50, GTC"}, **fields))
    said = " ".join(s["do"] for s in page(capture(buy(), sale, held=()), picks=[pick("QQB.US")])[1]["steps"])
    assert ("After it fills, place the stop" in said) is place
    if fields.get("side") == "UNKNOWN":                                                      # it may be a second purchase as well: the pick itself is to be verified
        assert "does not say plainly what it does with this share" in said
    else:
        assert ("Before a stop is placed on it, check at IBKR" in said) is (not place and bool(fields))


@pytest.mark.parametrize("fields,cancel,verify", [({}, True, False), ({"status": "PENDING_CANCEL"}, True, False), ({"desc": "Sell 10 QQA STP 80"}, True, False), ({"side": "BUY"}, False, True),
                                                  ({"desc": "Sell 10 QQA PRC"}, False, True), ({"desc": "Sell 10 QQC STP 80"}, False, False), ({"status": "CANCELLED"}, False, False)])
def test_p7_an_order_on_a_closed_position_is_cancelled_only_when_it_is_a_sale_of_it(fields, cancel, verify):
    cap = capture(order(**fields), held=())
    cap["closed_today"] = {"QQA.US": {"day_pnl_usd": 5.0, "price": 90.0}}
    h = lot("QQA.US")
    said = " ".join(s["do"] for s in page(cap, [h])[1]["steps"] if s["symbol"] == "QQA.US")
    assert ("Cancel it at IBKR" in said, "check at IBKR whether it sells QQA.US" in said, "no stop is working on it" in said) == (cancel, verify, not cancel and not verify)
    assert ("cancel it at IBKR" in tap._holding_decision(h)[1], "check at IBKR whether it sells" in tap._holding_decision(h)[1]) == (cancel, verify)
    assert ("to be verified" in tap._holding_order(h, 1.0)) is verify and ("to be checked" in tap._holding_control(h)) is verify


@pytest.mark.parametrize("names", [("QQA-B", "QQA B"), ("QQA B", "QQA-B"), ("QQA-B", "QQA.B.US"), ("QQA/B", "QQA B")])
def test_p7_the_lots_of_one_security_are_one_holding(names):
    def lots_of(avg, ccy=("USD", "USD"), known=()):
        cap = capture(held=((names[0], 4), (names[1], 6)))
        for x, a, c in zip(cap["lots"].values(), avg, ccy):
            x.update(avg=a, ccy=c)
        return ep.capture_lots(cap, {}, {}, AT.date(), known)
    lots, stats = lots_of((50.0, 100.0))
    assert [(x["shares"], x["entry"], x["cost"]) for x in lots.values()] == [(10.0, 80.0, 800.0)] and stats == {"found": 1, "no_entry": 0, "not_share": 0}
    lots, stats = lots_of((50.0, None))
    assert [(x["shares"], x["entry"]) for x in lots.values()] == [(10.0, None)] and stats["no_entry"] == 1        # a part without a price: no average is made up
    assert not lots_of((50.0, 100.0), ("USD", "CAD"))[0]
    assert list(lots_of((50.0, 100.0), known=("QQA.B.US",))[0]) == ["QQA.B.US"]


@pytest.mark.parametrize("letter", list("CFTVNL"))
def test_p7_a_share_of_another_exchange_is_no_class(letter):
    cap = capture(order(desc="Sell 10 QQA " + letter), held=(("QQA " + letter, 10),))
    lots, stats = ep.capture_lots(cap, {"QQA." + letter: {}}, {}, AT.date())
    assert list(lots) == ["QQA-%s.US" % letter] and stats["found"] == 1 and not ep.capture_lots(cap, {"QQA-%s.US" % letter: {}}, {}, AT.date())[0]


# ---------------------------------------------------------------- P8: the review of 92872b51 - two orders of one share, in either order, and what a third purchase may count on
def funded(cap, at=AT, names=("QQB.US", "QQC.US")):
    """The page without the paper mode, which asks for its purchases: (the broker's view, the page)."""
    plan = {"is_today": True, "quality": "VERIFIED", "pipeline": [], "picks": [pick(s) for s in names]}
    view = tap.apply_capture([], plan, cap, 30, at)
    return view, tap.build([], plan, {}, [], T._T17_AGES, dict(T.K, paper=None, order_size=True), extra={"broker": view, "cash": view["cash"]})


def told(d, sym):
    return " ".join(s["do"] for s in d["steps"] if s["symbol"] == sym)


# each by hand: what the order can cost in SAR (None: nobody knows), the shares that plainly work on QQB, whom it leaves in doubt ("QQB", or "" for every pick), and whether it may sell QQB
BUYS = {
    "none": (None, 0, 0, None, False),
    "ten": ({}, 2062.5, 10, None, False),
    "twelve": ({"desc": "Buy 12 QQB", "total": "12", "rem": "12"}, 2475, 12, None, False),
    "size only": ({"desc": "Buy 12 QQB", "total": "12", "rem": LEFT}, 2475, 0, "QQB", False),
    "side unknown": ({"side": "UNKNOWN"}, 2062.5, 0, "QQB", True),
    "side against it": ({"side": "SELL"}, 2062.5, 0, "QQB", True),
    "no name": ({"desc": ""}, 2062.5, 0, "", False),
    "nobody's name": ({"desc": "Buy 10 QQB."}, 2062.5, 0, "", False),
    "to be cancelled": ({"status": "PENDING_CANCEL"}, 2062.5, 0, "QQB", False),
    "no price": ({"limit": "0"}, None, 0, "QQB", False),
    "no shares": ({"rem": "ten", "total": "x"}, None, 0, "QQB", False),
    "another share": ({"desc": "Buy 10 QQD"}, 2062.5, 0, None, False),
    "another, side unknown": ({"desc": "Buy 10 QQD", "side": "UNKNOWN"}, 2062.5, 0, None, False),
    "cancelled": ({"status": "CANCELLED"}, 0, 0, None, False)}
SALES = {
    "stop": ({}, None), "stop, to be cancelled": ({"status": "PENDING_CANCEL"}, "QQB"), "at the market": ({"kind": "MARKET", "second": "Market, GTC"}, "QQB"),
    "no name": ({"desc": "Sell 10 QQB PRC"}, ""), "stop on another": ({"desc": "Sell 10 QQD", "status": "PENDING_CANCEL"}, None), "cancelled": ({"status": "CANCELLED"}, None)}


@pytest.mark.parametrize("a", list(BUYS))
def test_p8_two_purchases_and_a_third_one_that_needs_the_cash(a):
    for b in BUYS:
        two = [dict(buy(**BUYS[x][0]), order_id=n) for n, x in enumerate((a, b), 1) if BUYS[x][0] is not None]
        costs, works = [BUYS[x][1] for x in (a, b)], sum(BUYS[x][2] for x in (a, b))
        doubt = {BUYS[x][3] for x in (a, b)} - {None}
        for usd in (1000.0, 1120.0, 1670.0, 4000.0):
            seen = []
            for pair in (two, two[::-1]):
                view, d = funded(capture(*pair, held=(), cash=usd))
                first, second = d["picks"]
                at, cash = (a, b, usd), None if None in costs else round(usd * 3.75 - sum(costs), 2)
                assert (tap._pick_decision(first)[0] == "BUY") is (not doubt and cash is not None and (works > 0 or cash >= 2100)), at
                assert bool(first.get("order_excess")) is (not doubt and works > 10 and cash is not None), at
                if first.get("order_excess"):
                    cash = round(cash + works * 206.25 - 2062.5, 2)
                asked = "Buy 10 QQB.US" in told(d, "QQB.US")
                assert asked is (not doubt and works == 0 and cash is not None and cash >= 2100), at
                left = None if cash is None else cash - 2100 * asked
                third = "Buy 10 QQC.US" in told(d, "QQC.US")
                assert third is ("" not in doubt and left is not None and left >= 2100), at              # the money that is there after everything that may still be bought
                assert d["cash_left"] is None if left is None else d["cash_left"] == pytest.approx(max(0.0, left - 2100 * third)), at
                assert not doubt or ("WORKING" not in tap._pick_order(first, "WATCH")[0] and "PLACED" not in shown(d)[0]), at
                seen.append((sorted(s["do"] for s in d["steps"] if s["symbol"] != "ALL"), d["cash_left"], shown(d)))
            assert seen[0] == seen[1], at


@pytest.mark.parametrize("b", list(BUYS))
def test_p8_a_purchase_beside_two_sales_of_its_share(b):
    for x in SALES:
        for y in SALES:
            sales = [dict(order(**dict({"desc": "Sell 10 QQB", "second": "STP 50, GTC"}, **SALES[z][0])), order_id=n) for n, z in enumerate((x, y), 1)]
            own = [dict(buy(**BUYS[b][0]), order_id=7)] if BUYS[b][0] is not None else []
            doubt = {SALES[z][1] for z in (x, y)} - {None}
            seen = []
            for rows in (own + sales, sales[::-1] + own):
                d = funded(capture(*rows, held=(), cash=4000.0))[1]
                said = told(d, "QQB.US")
                if BUYS[b][2] == 10:                                                        # a plain purchase works: its stop is spoken of
                    assert ("After it fills, place the stop" in said) is (not doubt and "stop" not in (x, y)), (b, x, y)
                    assert ("check at IBKR" in said or "check there whether" in said) is bool(doubt), (b, x, y)
                    assert ("nothing more to place" in said) is ((x, y).count("stop") == 1), (b, x, y)
                    assert ("cover 20 shares, and 10 are held or being bought" in said) is ((x, y).count("stop") == 2), (b, x, y)
                    assert "may be the stop of these shares" not in said or not {"at the market", "no name"} & {x, y}, (b, x, y)
                bare, unnamed = "stop" in (x, y), "" in doubt or BUYS[b][3] == ""
                for sym, stays in (("QQB.US", BUYS[b][2] == 0 and BUYS[b][3] is None and not doubt and not bare), ("QQC.US", not unnamed)):
                    known = BUYS[b][1] is not None or b == "none"                           # 9: no purchase and no stop is asked for on a share that something may sell already
                    assert ("Buy 10 " + sym in told(d, sym)) is (stays and known), (b, x, y, sym)
                    if not stays and BUYS[b][2] == 0:
                        p = next(p for p in d["picks"] if p["symbol"] == sym)
                        assert "erif" in told(d, sym) or "check" in told(d, sym), (b, x, y, sym)
                        assert p.get("placed") or tap._pick_decision(p)[0] == "WATCH", (b, x, y, sym)
                seen.append(sorted(s["do"] for s in d["steps"]))
            assert [len(x) for x in seen] == [len(seen[0])] * 2


# a holding of ten: the shares that a plain stop covers, whether the order is known to sell it, and whether it only may
HELD = {
    "stop": ({}, 10, True, False), "stop on four": ({"desc": "Sell 4 QQA", "rem": "4", "total": "4"}, 4, True, False), "limit": ({"kind": "LIMIT", "second": "Limit 110, GTC", "limit": "110"}, 0, True, False),
    "stop, to be cancelled": ({"status": "PENDING_CANCEL"}, 0, True, True), "at the market": ({"kind": "MARKET", "second": "Market, GTC"}, 0, True, True), "side unknown": ({"side": "UNKNOWN"}, 0, False, True),
    "a purchase": ({"side": "BUY"}, 0, False, True), "no name": ({"desc": "Sell 10 QQA PRC"}, 0, False, True), "another": ({"desc": "Sell 10 QQC"}, 0, False, False), "cancelled": ({"status": "CANCELLED"}, 0, False, False)}


@pytest.mark.parametrize("a", list(HELD))
def test_p8_two_orders_on_a_holding_and_on_a_closed_position(a):
    for b in HELD:
        two = [dict(order(**HELD[x][0]), order_id=n) for n, x in enumerate((a, b), 1)]
        cover, known, maybe = HELD[a][1] + HELD[b][1], HELD[a][2] or HELD[b][2], [x for x in (a, b) if HELD[x][3]]
        for rows in (two, two[::-1]):
            said = told(page(capture(*rows), [lot("QQA.US")])[1], "QQA.US")
            assert (": place one at" in said) is (cover == 0 and not maybe), (a, b)
            assert ("add a stop at" in said and "at IBKR first" not in said) is (cover == 4 and not maybe or cover == 8 and not maybe), (a, b)
            assert ("does not confirm as working" in said) is bool(maybe) and said.count("does not confirm as working") == len(maybe), (a, b)       # each of them, none for the other
            assert "it is the stop on those shares" not in said or not set(maybe) - {"stop, to be cancelled"}, (a, b)
            assert ("Check an order on" in said or "Check a stop order on" in said) is (bool(maybe) and cover >= 10), (a, b)
            assert ("Check an order on" in said) is (cover >= 10 and bool(set(maybe) - {"stop, to be cancelled"})), (a, b)
            closed = capture(*rows, held=())
            closed["closed_today"] = {"QQA.US": {"day_pnl_usd": 5.0, "price": 90.0}}
            h = lot("QQA.US")
            said = told(page(closed, [h])[1], "QQA.US")
            doubt = [x for x in maybe if not HELD[x][2]]
            assert (("Cancel it at IBKR" in said), ("whether it sells QQA.US" in said), ("no stop is working on it" in said)) == (known, bool(doubt), not known and not doubt), (a, b)
            assert said.count("does not confirm as working") == len(doubt) and ("cancel it at IBKR" in tap._holding_decision(h)[1]) is known and ("whether it sells" in tap._holding_decision(h)[1]) is bool(doubt), (a, b)
            assert ("to be checked" in tap._holding_control(h), "a sell order is still working" in tap._holding_control(h)) == (bool(doubt), known), (a, b)


@pytest.mark.parametrize("term,after", [("GTC", True), ("Good Till Canceled", True), ("Day", False), ("Day+Ext", False), ("Today", False), ("GTT", False), ("", False), ("Day/GTC", False)])
def test_p8_a_purchase_of_a_closed_session_keeps_its_cash_and_proves_nothing(term, after):
    ticket = [row("QQB.US", Qty="10", **{"Zone Low": "53", "Zone High": "56", "Entry": "55", "Stop": "50"})]
    cap = capture(buy(second=("Limit 55, " + term).rstrip(", ")), held=(), at=NIGHT)
    day = "Day" in term and "+" not in term
    assert cap["session_buys"] == ({} if after else {"QQB.US": 10.0}) and cap["buys_unsure"] == {} and bool(cap["day_buys"]) is day
    for at, plain in ((NIGHT, True), (NEXT, after)):
        r = dict(run(holdings=[], rows=ticket), capture=handed(cap), at=at.isoformat())
        said = R.readiness(r, {}, at.date(), {"primary": {"day": "BUY", "decisions": [{"symbol": "QQB.US", "original": ticket[0], "decision": "BUY"}]}}, {})["broker"]["word"]
        assert said == ("PASS" if plain else "UNKNOWN")
        assert bool(page(cap, picks=[pick("QQB.US")], at=at)[1]["picks"][0].get("paper_placed")) is plain
        assert (dp.capture_cash(cap, 30.0, at, True)[0] == 1687.5) is (plain or not day)
        b = ic.believed_at(cap, at)
        assert (b is cap) is (plain and (after or at == NIGHT)) or after
        assert ic.believed_at(b, at)["buys_unsure"] == b["buys_unsure"] == ({} if plain else {"QQB.US": 10.0})
    kin = capture(buy(desc="Buy 10 QQB B", second=("Limit 55, " + term).rstrip(", ")), held=(), at=NIGHT)
    assert ic.by_security(kin)["session_buys"] == ({} if after else {ic.security_of("QQB B"): 10.0}) and ic.security_of("QQB B") not in kin["session_buys"]
    r = dict(run(holdings=[], rows=ticket), capture=handed(cap))
    assert receipt(r)["evidence"]["broker_capture"]["session_buys"] == cap["session_buys"]
    two = ic.believed_at(capture(buy(second="Limit 55, Today"), dict(buy(status=""), order_id=2), held=(), at=NIGHT), NEXT)
    assert two["buys_unsure"] == {"QQB.US": 20.0} and ic.by_security(two)["buys_unsure"] == {ic.security_of("QQB.US"): 20.0}


def test_p8_an_order_that_names_the_share_is_said_before_one_that_names_none():
    d = funded(capture(buy(side="UNKNOWN"), dict(buy(desc=""), order_id=2), held=(), cash=4000.0))[1]
    marks = ({"placed_stale": True}, {"placed_unsure": 10.0}, {"maybe_placed": "names it"})        # any one of them is a doubt, and only of an order that is listed
    assert all(tap._in_doubt(dict(m, placed=[(55.0, 10.0)])) and not tap._in_doubt(m) for m in marks) and not tap._in_doubt({"placed": [(55.0, 10.0)]})
    assert "does not say plainly what it does with this share" in told(d, "QQB.US") and "names no share that can be read" in told(d, "QQC.US")


# ---------------------------------------------------------------- P9: the review of 09d7ecf4 - no purchase, the exit's own action, a term that ends at once, and rows that cannot be told apart
def test_p9_a_stop_of_shares_that_are_held_does_not_hold_back_a_purchase():
    d = funded(capture(order(desc="Sell 4 QQB", total="4", rem="4", second="STP 50, GTC"), held=(("QQB", 4),), cash=4000.0))[1]
    assert "Buy 10 QQB.US" in told(d, "QQB.US")
    d = funded(capture(order(desc="Sell 5 QQB", total="5", rem="5", second="STP 50, GTC"), held=(("QQB", 4),), cash=4000.0))[1]
    assert "Buy 10 QQB.US" not in told(d, "QQB.US") and "stop 50.00 for 5 shares" in told(d, "QQB.US")
    d = funded(capture(order(desc="Sell 10 QQB", kind="LIMIT", second="Limit 70, GTC", limit="70"), held=(), cash=4000.0))[1]
    assert "Buy 10 QQB.US" not in told(d, "QQB.US") and "limit 70.00 for 10 shares" in told(d, "QQB.US") and "Buy 10 QQC.US" in told(d, "QQC.US")


@pytest.mark.parametrize("act", ["SELL", "TAKE PROFIT", "RAISE STOP", "HOLD", "REVIEW", "CHECK", "kept sale", "to be verified", "at the stop", "owner's hold"])
def test_p9_whatever_the_exit_asks_an_order_in_doubt_is_checked_first(act):
    for a in HELD:
        for b in HELD:
            for rows in ((a, b), (b, a)):
                cap = capture(*[dict(order(**HELD[x][0]), order_id=n) for n, x in enumerate(rows, 1)])
                h = lot("QQA.US")
                h["action"] = {"kept sale": "SELL", "to be verified": "HOLD", "at the stop": "HOLD", "owner's hold": "SELL"}.get(act, act)
                if act == "at the stop":
                    h["last"] = 89.0
                d = page(cap, [h])[1]
                if act in ("kept sale", "to be verified"):                                  # the page found something else to verify first
                    h["review_reason"], h["review_kind"] = "the plan is 40 h old", "age"
                    steps = tap.holding_steps(h, 1.0)
                elif act == "owner's hold":
                    h["owner"] = {"state": "active", "mode": "on", "decided": AT.date(), "until": AT.date(), "capped": False, "reason": "a reason", "max_loss": 8.0}
                    steps = tap.holding_steps(h, 1.0)
                else:
                    steps = [s for s in d["steps"] if s["symbol"] == "QQA.US"]
                maybe = [x for x in (a, b) if HELD[x][3]]
                steps, word = sorted(steps, key=lambda s: s["urgency"]), tap._holding_decision(h)
                assert not maybe or steps[0]["do"].count("does not confirm as working") == len(maybe), (act, a, b)
                assert maybe or not any("does not confirm as working" in s["do"] for s in steps), (act, a, b)
                if act in ("SELL", "TAKE PROFIT"):
                    assert sum("does not confirm as working" in s["do"] for s in steps) == bool(maybe), (act, a, b)      # said once, before the sale
                    plain, total = ("Sell all 10 shares", "10 shares in total") if act == "SELL" else ("Sell half", "sell half")
                    first = bool(maybe) or "limit" in (a, b) or HELD[a][1] + HELD[b][1] > 10     # any order that the holding's own stop does not explain
                    for said in (steps[0]["do"], word[1]):
                        assert said.startswith("First check at IBKR") is first and said.startswith(plain) is not first, (act, a, b)
                        assert (total in said and "with what those orders sell counted in" in said and "no share is sold twice" in said) is first, (act, a, b)
                        assert (said.count("sale limit at 110.00") == (a, b).count("limit")) and ("stops for 1" in said or "stops for 2" in said) is (HELD[a][1] + HELD[b][1] > 10), (act, a, b)
                    assert steps[0]["urgency"] == (0 if act == "SELL" else 1) and word[0] == "SELL" and not any("cover" in s["do"] for s in steps[1:]), (act, a, b)
                if act not in ("SELL", "TAKE PROFIT", "kept sale"):                         # a target order beside the stop is nothing to check where nothing is sold
                    assert "sale limit" not in word[1] and not any("sale limit" in s["do"] for s in steps), (act, a, b)
                elif act == "kept sale":
                    assert ("sale limit" in word[1]) is ("sale limit" in steps[0]["do"]) is ("limit" in (a, b)), (act, a, b)
                if act in ("RAISE STOP", "HOLD", "kept sale", "to be verified", "owner's hold"):
                    over = HELD[a][1] + HELD[b][1] > 10
                    assert ("stops for" in word[1] or "The stop orders at IBKR cover" in word[1]) is over and (not over or "nothing to change" not in word[1]), (act, a, b)
                    assert any("stops for" in s["do"] or "The stop orders on QQA.US at IBKR cover" in s["do"] for s in steps) is over, (act, a, b)
                if act in ("RAISE STOP", "kept sale", "to be verified", "owner's hold") and maybe and "nothing to change" not in word[1]:
                    assert word[1].count("does not confirm as working") == len(maybe), (act, a, b)


@pytest.mark.parametrize("term,at_once", [("IOC", True), ("FOK", True), ("Immediate or Cancel", True), ("Fill-or-Kill", True), ("ioc", True), ("GTC", False), ("Day", False), ("Day+Ext", False), ("", False), ("Today", False)])
def test_p9_an_order_that_trades_at_once_is_never_working(term, at_once):
    ticket = [row("QQB.US", Qty="10", **{"Zone Low": "53", "Zone High": "56", "Entry": "55", "Stop": "50"})]
    tail = lambda first: (first + ", " + term).rstrip(", ")  # noqa: E731
    cap = capture(buy(second=tail("Limit 55")), held=())
    assert bool(cap["buys_unsure"]) is at_once and dp.capture_cash(cap, 30.0)[0] == 1687.5 and (words(cap, rows=ticket)[0] == "PASS") is not at_once
    assert bool(page(cap, picks=[pick("QQB.US")])[1]["picks"][0].get("paper_placed")) is not at_once
    cap = capture(order(second=tail("STP 90")))
    assert (words(cap)[1] == "PASS") is not at_once and (ep.stop_check("QQA.US", {"ok": True, "stop": 90, "shares": 10}, ep.broker_evidence(cap, AT), {})[0] == "ALIGNED") is not at_once
    assert not at_once or "it trades at once or not at all" in told(page(cap, [lot("QQA.US")])[1], "QQA.US")
    cap = capture(order(kind="LIMIT", second=tail("Limit 110"), limit="110"))
    assert bool(cap["limits"]) is not at_once and bool(cap["unread"]) is at_once


SAYS = [{}, {"order_id": None}, {"order_id": " "}, {"order_id": 0}, {"order_id": 1001}, {"order_id": " 1001"}, {"order_id": 1002}, {"order_id": 1001, "client_id": 0}, {"order_id": 1001, "client_id": 7},
        {"order_id": 1002, "client_id": 7}, {"order_id": 1001, "perm_id": 0}, {"order_id": 1001, "perm_id": 42}, {"order_id": 1002, "permanent_id": "42"}, {"order_id": 1001, "permanent_id": 43}, {"perm_id": 42}, {"client_id": 7}]


def two_by_hand(a, b):
    """Whether what both rows say of their numbers makes them two orders, by a second reading of the ruling."""
    clean = lambda v: "" if v is None or not str(v).strip() else str(v).strip()  # noqa: E731
    perm = [clean(x.get("perm_id")).replace("0", "", clean(x.get("perm_id")) == "0") or clean(x.get("permanent_id")) for x in (a, b)]
    client, number = [clean(x.get("client_id")) for x in (a, b)], ["" if clean(x.get("order_id")) == "0" else clean(x.get("order_id")) for x in (a, b)]
    for field in (perm, client, number):
        if all(field) and (field is not client or field[0] != field[1]):
            return field[0] != field[1]
    return False


@pytest.mark.parametrize("a", range(len(SAYS)))
def test_p10_two_rows_are_judged_by_what_both_of_them_say(a):
    for b in range(len(SAYS)):
        for terms in ({}, {"total_shares_qty": 5.0, "remaining_shares_qty": " 5", "primary_description": "Sell 5.0 QQA.US", "secondary_description": "Stop 90, Good Till Canceled"},
                      {"secondary_description": "STP 91, GTC"}, {"primary_description": "Sell 6 QQA", "total_shares_qty": "6", "remaining_shares_qty": "6"}):
            s = order(desc="Sell 5 QQA", total="5", rem="5")
            s.pop("order_id")
            two = two_by_hand(SAYS[a], SAYS[b])
            for rows in ([dict(s, **SAYS[a]), dict(s, **terms, **SAYS[b])], [dict(s, **terms, **SAYS[b]), dict(s, **SAYS[a])]):
                cap = capture(*rows)
                assert (len(cap["stops"].get("QQA.US", [])), len(cap["stops_unsure"].get("QQA.US", []))) == ((2, 0) if two else (0, 2)), (SAYS[a], SAYS[b], terms)


def test_p10_a_page_that_is_built_again_keeps_nothing_of_the_capture_before():
    plan = {"is_today": True, "quality": "VERIFIED", "pipeline": [], "picks": [pick("QQB.US")]}
    own, stop = buy(desc="Buy 12 QQB", total="12", rem="12"), order(desc="Sell 12 QQB", total="12", rem="12", second="STP 50, GTC")
    marks = []
    for rows in ((own, stop), (stop,), (order(desc="Sell 10 QQB", status="PENDING_CANCEL"), buy(side="UNKNOWN")), ()):
        view = tap.apply_capture([], plan, capture(*rows, held=(), cash=4000.0), 30, AT)
        tap.build([], plan, {}, [], T._T17_AGES, dict(T.K, paper=None, order_size=True), extra={"broker": view, "cash": view["cash"]})
        marks.append(sorted(k for k in ("cut_waits", "bare_sale", "stop_doubt", "maybe_placed", "placed_unsure") if plan["picks"][0].get(k)))
    assert marks == [["bare_sale", "cut_waits"], ["bare_sale"], ["maybe_placed", "stop_doubt"], []]


def test_p10_one_order_at_two_times_and_a_limit_that_is_not_confirmed():
    s = order()
    s.pop("order_id")
    cap = capture(s, dict(s, remaining_shares_qty="4", cum_shares_qty="6"))                 # the same ten shares, read before and after a part filled
    assert not cap["stops"] and len(cap["stops_unsure"]["QQA.US"]) == 2
    m = order(kind="LIMIT", second="Limit 110, GTC", limit="110")
    h = lot("QQA.US")
    h["action"] = "SELL"
    assert "sale limit at 110.00 for 10 shares" in told(page(capture(m), [h])[1], "QQA.US") and h["broker_limits"] == [(110.0, 10.0)]
    for status in ("PENDING_CANCEL", "", "HELD"):
        cap = capture(dict(m, order_status=status))
        assert not cap["limits"] and "an order that may sell" in told(page(cap, [h])[1], "QQA.US") and "broker_limits" not in h      # and nothing is left of the capture before


@pytest.mark.parametrize("sales,held,cut", [
    ([], 0, True), ([("stop", 10)], 0, True), ([("stop", 12)], 0, False), ([("stop", 5), ("stop", 5)], 0, True), ([("stop", 10), ("stop", 2)], 0, False), ([("limit", 12)], 0, False), ([("limit", 10)], 0, True),
    ([("stop", 10), ("limit", 10)], 0, True), ([("doubt", 12)], 0, False), ([("doubt", 10)], 0, True), ([("stop", 10), ("doubt", 10)], 0, False), ([("stop", 14)], 4, True), ([("stop", 15)], 4, False), ([("gone", 12)], 0, True)])
def test_p10_an_order_is_cut_only_when_its_sales_fit_what_is_left(sales, held, cut):
    kinds = {"stop": {"second": "STP 50, GTC"}, "limit": {"kind": "LIMIT", "second": "Limit 70, GTC", "limit": "70"}, "doubt": {"second": "STP 50, GTC", "status": "PENDING_CANCEL"}, "gone": {"second": "STP 50, GTC", "status": "CANCELLED"}}
    listed = [order(desc="Sell %d QQB" % n, total=str(n), rem=str(n), **kinds[k]) for k, n in sales]
    for own in ([buy(desc="Buy 12 QQB", total="12", rem="12")], [buy(desc="Buy 6 QQB", total="6", rem="6"), buy(desc="Buy 6 QQB", total="6", rem="6")]):
        for rows in (own + listed, listed[::-1] + own):
            d = funded(capture(*rows, held=(("QQB", held),) if held else (), cash=1120.0))[1]
            p, said = d["picks"][0], told(d, "QQB.US")
            assert (bool(p.get("order_excess")), bool(p.get("cut_waits"))) == (cut, not cut) and d["cash_left"] == (37.5 if cut else 1725) and ("Buy 10 QQC.US" in told(d, "QQC.US")) is cut
            assert ("Until then it counts at all its 12 shares" in said and "Until then it counts at all its 12 shares" in tap._pick_decision(p)[1]) is not cut and ("educe the" in said or "ancel the" in said) is cut


# ---------------------------------------------------------------- P11: the review of c6b96f45 - what two rows both establish, words that are no terms, a verdict that outlives its session, and a limit in doubt
WHOLE_STOP = {"side": "SELL", "order_type": "STOP_LIMIT", "limit_price": "89", "total_shares_qty": "10", "cum_shares_qty": "5", "remaining_shares_qty": "5", "primary_description": "Sell 10 QQA", "secondary_description": "STP LMT 90 89, GTC",
              "order_status": "NEW"}
LESS = {  # the second reading of it, and whether what both say makes them two orders
    "alike": ({}, False), "no side": ({"side": None}, False), "no kind": ({"order_type": None}, False), "no limit field": ({"limit_price": None}, False), "a limit of nought": ({"limit_price": 0}, False), "no total": ({"total_shares_qty": None}, False),
    "no total, what is left is named": ({"total_shares_qty": None, "primary_description": "Sell 5 QQA"}, False), "no fills": ({"cum_shares_qty": None}, False), "nothing left": ({"remaining_shares_qty": "0", "cum_shares_qty": "10"}, False),
    "no total, no fills": ({"total_shares_qty": None, "cum_shares_qty": None}, False), "no term": ({"secondary_description": "STP LMT 90 89"}, False), "no second description": ({"secondary_description": ""}, False), "cancelled": ({"order_status": "CANCELLED"}, False),
    "another trigger": ({"secondary_description": "STP LMT 91 89, GTC"}, False), "another limit": ({"limit_price": "88", "secondary_description": "STP LMT 90 88, GTC"}, False), "another size": ({"total_shares_qty": "12", "cum_shares_qty": "7", "primary_description": "Sell 12 QQA"}, False),
    "another term": ({"secondary_description": "STP LMT 90 89, Day"}, False), "another kind": ({"order_type": "STOP", "limit_price": None, "secondary_description": "STP 90, GTC"}, False), "a plain limit": ({"order_type": "LIMIT", "limit_price": "110", "secondary_description": "Limit 110, GTC"}, True), "another side": ({"side": "BUY", "primary_description": "Buy 10 QQA"}, True), "another share": ({"primary_description": "Sell 10 QQC"}, True)}


@pytest.mark.parametrize("name", list(LESS))
def test_p11_two_readings_are_two_orders_only_by_the_share_the_side_or_a_plain_limit(name):
    less, two = LESS[name]
    for number in ({}, {"order_id": 7}):
        a, b = dict(WHOLE_STOP, **number), dict(WHOLE_STOP, **less)
        for rows in ([a, b], [b, a]):
            cap = capture(*rows)
            assert bool(cap["stops"].get("QQA.US")) is two and bool(cap["stops_unsure"].get("QQA.US")) is not two, (name, number)
    bare = {"limit_price": None, "total_shares_qty": None, "primary_description": "Sell 5 QQA"}                                   # neither has the field: the description and the sum of the parts say it
    for other in ({}, {"secondary_description": "STP LMT 90 88, GTC"}, {"cum_shares_qty": "7"}):
        assert not capture(dict(WHOLE_STOP, **bare), dict(WHOLE_STOP, **dict(bare, **other)))["stops"], other
    a, b = dict(WHOLE_STOP, order_id=7), dict(WHOLE_STOP, order_id="007", **less)            # one number: only another share is another order
    assert bool(capture(a, b)["stops"].get("QQA.US")) is (name == "another share")
    assert capture(dict(a, client_id="1"), dict(b, client_id=1.0))["stops"].get("QQA.US") is None or name == "another share"


@pytest.mark.parametrize("words_,whole", [
    ("GTC", True), ("Good Till Cancelled", True), ("Good Till Cancel", True), ("Day", True), ("Day, GTC", True), ("GTC, Sell", True), ("Cancelled", False), ("GTC, CANCELLED", False), ("Good Till Cancelled, cancelled", False), ("GTC, PENDING_CANCEL", False),
    ("GTC, Pending Submit", False), ("GTC, REJECTED", False), ("GTC, Expired", False), ("GTC, Filled", False), ("GTC, Inactive", False), ("BUY", False), ("GTC, Buy", False), ("GTC, Limit", False), ("GTC, Untransmitted", False), ("GTC, Preview", False), ("Paper", False), ("GTC, Whatever", False), ("GTC, ملغى", False), ("G T C", True),
    ("GTC, Outside RTH", True), ("GTD", True), ("Day+Ext", True)])
def test_p11_a_word_that_is_no_term_contradicts_the_row(words_, whole):
    cap = capture(order(second="STP 90, " + words_))
    assert (words(cap)[1] == "PASS") is whole and (ep.stop_check("QQA.US", {"ok": True, "stop": 90, "shares": 10}, ep.broker_evidence(cap, AT), {})[0] == "ALIGNED") is whole
    assert not capture(order(desc="Sell 10 QQA STP 90, BUY", second="STP 90, GTC"))["stops"] and not capture(buy(desc="Buy 10 QQB LMT 55, SELL"), held=())["n_orders"] - 1
    cap = capture(order(desc="Sell 10 QQA STP 90, " + words_))
    assert (words(cap)[1] == "PASS") is (words_ in ("GTC", "Good Till Cancelled")) or words_ in ("Good Till Cancel", "GTC, Sell")
    other = words_.replace("Buy", "SIDE").replace("BUY", "SIDE").replace("Sell", "Buy").replace("SIDE", "Sell")
    cap = capture(buy(second="Limit 55, " + other), held=())
    assert (not cap["buys_unsure"] and not cap["unread"]) is whole and dp.capture_cash(cap, 30.0)[0] in (1687.5, None)
    cap = capture(order(kind="LIMIT", second="Limit 110, " + words_, limit="110"))
    assert bool(cap["limits"]) is whole


@pytest.mark.parametrize("term,after", [("Day", False), ("", False), ("Day/GTC", False), ("GTC", True)])
@pytest.mark.parametrize("word", ["ALIGNED", "OVER COVERED", "BROKER LOOSER", "NO STOP"])
def test_p11_the_exit_plans_word_ends_with_the_stop_that_it_was_read_on(term, after, word):
    first = NIGHT + dt.timedelta(minutes=5)
    for minutes in (10, 29, 31, 60 * 14):
        now = NIGHT + dt.timedelta(minutes=minutes)
        for cap in (capture(order(second=("STP 90, " + term).rstrip(", ")), at=NIGHT, now=now), capture(order(second=("STP 90, " + term).rstrip(", ")), at=NIGHT, now=first)):      # parsed now, or before the close
            h = dict(lot("QQA.US"), stop_check=word)
            ev = ep.broker_evidence(cap, now, 30.0, 24.0)
            seen = tap.settle_stop_word(h, ev, True, 1.0)
            stands = after or minutes < 30 or word == tap.own_stop_word(h, ev, 1.0)
            assert seen == ((word, "") if stands else ("", tap.own_stop_word(h, ev, 1.0))) and (stands or seen[1] not in ("ALIGNED", "OVER COVERED", "")), (minutes, seen)
            assert ev["ended"] == (set() if after or minutes < 30 else {"QQA"})
    ev = ep.broker_evidence(capture(order(), order(desc="Sell 10 QQB", second="STP 50, Day"), held=(("QQA", 10), ("QQB", 10)), at=NIGHT, now=now), now, 30.0, 24.0)
    assert ev["ended"] == {"QQB"} and tap.settle_stop_word(dict(lot("QQA.US"), stop_check="ALIGNED"), ev, True, 1.0) == ("ALIGNED", "")      # another share's stop
    fewer = dict(lot("QQA.US"), stop_check="ALIGNED", qty=8.0)                               # the page counts other shares than the exit plan did: on one capture its word stands
    assert tap.own_stop_word(fewer, ev, 1.0) == "SHARES DIFFER" and tap.settle_stop_word(fewer, ev, True, 1.0) == ("ALIGNED", "")
    ev = ep.broker_evidence(capture(order(), order(status="PENDING_CANCEL"), at=NIGHT, now=now), now, 30.0, 24.0)
    assert ev["unsure"] and not ev["ended"] and tap.settle_stop_word(fewer, ev, True, 1.0) == ("ALIGNED", "")


@pytest.mark.parametrize("sales,cut", [
    ([("L", 6, "NEW"), ("L", 6, "PENDING_CANCEL")], False), ([("L", 6, "PENDING_CANCEL"), ("L", 6, "")], False), ([("L", 6, "NEW"), ("L", 4, "PENDING_CANCEL")], True), ([("S", 10, "NEW"), ("L", 10, "NEW")], True), ([("S", 10, "NEW"), ("L", 6, "PENDING_CANCEL")], False),
    ([("S", 6, "NEW"), ("S", 6, "PENDING_CANCEL")], False), ([("S", 6, "PENDING_CANCEL"), ("L", 6, "NEW")], True), ([("S", None, "NEW")], False), ([("L", None, "NEW")], False), ([("M", 4, "NEW")], True), ([("M", 6, "NEW"), ("L", 6, "NEW")], False), ([("L", 12, "CANCELLED")], True), ([("L", 6, "NEW"), ("N", 6, "NEW")], False), ([("L", 6, "NEW"), ("N", 4, "NEW")], True), ([("L", 6, "NEW"), ("D", 6, "NEW")], True)])
@pytest.mark.parametrize("name", ["QQB", "QQB B"])
def test_p11_every_sale_that_may_be_of_a_kind_counts_with_it(sales, cut, name):
    kinds = {"L": {"kind": "LIMIT", "second": "Limit 70, GTC", "limit": 70}, "S": {"second": "STP 40, GTC"}, "M": {"kind": "MARKET", "second": "Market, GTC"}, "N": {"second": "STP 40, GTC"}, "D": {"second": "STP 40, GTC", "status": "PENDING_CANCEL"}}
    rows = [order(desc="Sell %s %s" % (n or 12, {"N": "QQE PRC", "D": "QQD"}.get(k, name)), total=n if n else LEFT, rem=n if n else LEFT, **dict({"status": status}, **kinds[k])) for k, n, status in sales]
    own = ic.security_of(name).replace(".B.US", "-B.US")
    for pair in ([buy(desc="Buy 12 " + name, total=12, rem=12)] + rows, rows[::-1] + [buy(desc="Buy 12 " + name, total=12, rem=12)]):
        d = funded(capture(*pair, held=(), cash=1120.0), names=(own, "QQC.US"))[1]
        third = cut and not any(k == "N" for k, _n, _s in sales)                              # a sale that names no share holds the third purchase back by itself
        assert d["cash_left"] == (37.5 if third else 2137.5 if cut else 1725) and bool(d["picks"][0].get("order_excess")) is cut and ("Buy 10 QQC.US" in told(d, "QQC.US")) is third
        assert ("an unknown number of the shares being bought" in told(d, own)) is any(n is None for _k, n, _s in sales)


ONE = {"order_id": 1001}
ROWS = {  # the numbers of two rows, whether the second is of the same share, and whether they may be one order
    "one number": (ONE, ONE, True, True), "two numbers": (ONE, {"order_id": 1002}, True, False), "one number as a word": (ONE, {"order_id": " 1001"}, True, True),
    "two permanent numbers": (dict(ONE, perm_id=7), dict(ONE, perm_id=8), True, False), "two clients": (dict(ONE, client_id=1), dict(ONE, client_id=2), True, False),
    "one client": (dict(ONE, client_id=1), dict(ONE, client_id=1), True, True), "one number on two shares": (ONE, ONE, False, False), "no number, alike": ({"order_id": None}, {"order_id": None}, True, True),
    "no number, one empty": ({"order_id": ""}, {"order_id": None}, True, True)}


@pytest.mark.parametrize("name", list(ROWS))
@pytest.mark.parametrize("status", ["NEW", "CANCELLED", "FILLED", "PENDING_CANCEL"])
def test_p9_two_rows_are_two_orders_only_when_they_can_be_told_apart(name, status):
    n1, n2, same, alike = ROWS[name]
    if name == "no number, one empty":
        n2 = dict(n2, order_id="")
    for size in ("5", "10"):
        s = order(desc="Sell %s QQA" % size, total=size, rem=size)
        second = dict(s, **dict(n2, order_status=status, **({} if same else {"primary_description": "Sell %s QQC" % size})))
        for rows in ([dict(s, **n1), second], [second, dict(s, **n1)]):
            cap = capture(*rows, held=(("QQA", 10), ("QQC", 10)) if not same else (("QQA", 10),))
            covered = (not alike) and (size == "10" or (same and status == "NEW"))
            word = ep.stop_check("QQA.US", {"ok": True, "stop": 90, "shares": 10}, ep.broker_evidence(cap, AT), {})[0]
            assert (word in ("ALIGNED", "OVER COVERED")) is covered, (name, status, size)
            assert bool(cap["stops_unsure"].get("QQA.US")) is (alike or (same and status == "PENDING_CANCEL")) and ("another row has its order number" in told(page(cap, [lot("QQA.US")])[1], "QQA.US")) is alike
    b = buy()
    cap = capture(dict(b, **n1), dict(b, **dict(n2, order_status=status, **({} if same else {"primary_description": "Buy 10 QQC"}))), held=())
    assert (cap["buys_unsure"].get("QQB.US") is not None) is (alike or (same and status == "PENDING_CANCEL")) and cap["buys"]["QQB.US"]
    m = order(kind="LIMIT", second="Limit 110, GTC", limit="110")
    cap = capture(dict(m, **n1), dict(m, **dict(n2, order_status=status, **({} if same else {"primary_description": "Sell 10 QQC"}))))
    assert (not cap["limits"].get("QQA.US")) is alike


def test_p9_a_row_without_a_name_may_be_the_order_of_its_number():
    cap = capture(dict(order(), **ONE), dict(order(desc="", side=None), **ONE))
    assert cap["stops_unsure"]["QQA.US"][0][2] == "another row has its order number" and not cap["stops"]
    cap = capture(dict(order(desc="Sell 10 QQA B"), **ONE), dict(order(desc="Sell 10 QQA-B.US"), **ONE), held=(("QQA B", 10),))      # one share in two spellings
    assert len(ic.by_security(cap)["stops_unsure"][ic.security_of("QQA B")]) == 2 and not cap["stops"]
    for other in ({"second": "STP 91, GTC"}, {"second": "STP 90, Day"}, {"desc": "Sell 4 QQA", "total": 4, "rem": 4}, {"kind": "STP LMT", "second": "STP LMT 90 89, GTC"}):
        cap = capture(dict(order(), order_id=None), dict(order(**other), order_id=None))        # no number, and they differ: an order that was amended does too
        assert not cap["stops"] and len(cap["stops_unsure"]["QQA.US"]) == 2
    for other in (order(kind="LIMIT", second="Limit 110, GTC", limit="110"), order(desc="Sell 10 QQC"), buy(desc="Buy 10 QQA")):      # another kind, another share, another side
        cap = capture(dict(order(), order_id=None), dict(other, order_id=None))
        assert cap["stops"]["QQA.US"] == [(90.0, 10.0)] and not cap["stops_unsure"]


@pytest.mark.parametrize("word,side,other", [("Sold", "SELL", False), ("Bought", "BUY", True), ("sold", None, False), ("Sell", "SELL", False)])
def test_p12_a_finished_row_is_an_order_of_its_own_share(word, side, other):
    """"Sold 40 QQG" is how a filled row speaks. Without a number it says nothing of the stops of other shares, and it may be the stop of its own."""
    filled = lambda name, status="FILLED": dict(order(side=side, desc="%s 10 %s" % (word, name), rem=0, cum=10, status=status), order_id=None)  # noqa: E731
    assert capture(order(), filled("QQC"))["stops"] and not capture(order(), filled("QQC"))["stops_unsure"]
    assert bool(capture(order(), filled("QQA"))["stops"]) is other
    if word != "Sell":                                              # a working row that speaks so says no share
        assert not capture(filled("QQA", "NEW"))["stops"] and bool(capture(order(), filled("QQC", "CANCELLED"))["stops"]) is other


@pytest.mark.parametrize("held,sizes,words_", [(0, (10,), "nothing more to place"), (0, (5, 5), "nothing more to place"), (0, (4,), "covers 4 of 10 shares"), (0, (12,), "cover 12 shares, and 10 are held or being bought"),
                                              (0, (10, 10), "cover 20 shares, and 10"), (4, (14,), "nothing more to place"), (4, (10,), "covers 6 of 10 shares"), (4, (15,), "cover 15 shares, and 14"), (4, (4,), "After it fills")])
def test_p9_the_stops_of_a_working_purchase_are_counted(held, sizes, words_):
    stops = [order(desc="Sell %d QQB" % n, total=str(n), rem=str(n), second="STP 50, GTC") for n in sizes]
    d = funded(capture(buy(), *stops, held=(("QQB", held),) if held else (), cash=4000.0))[1]
    assert words_ in told(d, "QQB.US") and ("nothing more to place" in told(d, "QQB.US")) is (words_ == "nothing more to place")


def test_p9_more_stops_than_shares_on_a_holding_is_something_to_do():
    for n, over in ((10, False), (12, True)):
        said = told(page(capture(order(desc="Sell %d QQA" % n, total=str(n), rem=str(n))), [lot("QQA.US")])[1], "QQA.US")
        assert ("cover 12 shares, and 10 are held" in said) is over


def test_p8_a_slash_is_a_spelling_of_a_class():
    for name, found in (("QQA/B", 1), ("QQA/B.US", 1), ("QQA B", 1), ("USD.SAR", 0), ("QQA 15JAN27 100 C", 0)):
        cap = dict(capture(held=()), positions={name: 10.0}, lots={name: {"qty": 10.0, "avg": 50.0, "ccy": "USD"}})
        assert ep.capture_lots(cap, {}, {}, AT.date())[1]["found"] == found, name


@pytest.mark.parametrize("term,ok", [
    ("GTC", True), ("G T C", True), ("Good Till Cancelled", True), ("GTC, Sell", True), ("GTC?", True), ("Day+Ext", True), ("GTD", True), ("GTC, Outside RTH", True), ("Day and Extended Hours", True),
    ("I.O.C.", False), ("F O K", False), ("I O C", False), ("NOT SELL", False), ("Sell, not", False), ("not GTC", False), ("GTC, not open", False), ("OPG", False), ("At the open", False), ("At the close", False), ("CLS", False), ("Good after time", False), ("Overnight", False),
    ("GTC, \u4e70", False), ("GTC \u2717", False), ("GTC, b", False), ("B GTC", False), ("G T C B", False), ("xG T C", False), ("GTC, Good Till Cancelling", False)])
def test_p12_a_time_in_force_is_known_words_alone(term, ok):
    """What a stop of these words is before the close; the other side, a state, a time at which it does not work yet or no more, and a word that nobody knows confirm nothing."""
    cap = capture(order(second="STP 90, " + term))
    assert (words(cap)[1] == "PASS") is ok and bool(cap["stops"]) is ok
    b = capture(buy(second="Limit 55, " + term), held=())
    assert (b["buys_unsure"] == {}) is (ok and "Sell" not in term) and b["buys"]["QQB.US"]


TOLD = {"primary_description": "Sell 10 QQA", "total_shares_qty": 10, "cum_shares_qty": 5, "remaining_shares_qty": 5, "order_id": None}
PAIRS = {  # two readings of a stop, five shares held, and whether they are two orders
    "cancelled, no total": (TOLD, {"total_shares_qty": None, "remaining_shares_qty": 0, "order_status": "CANCELLED"}, False), "nothing left, no total": (TOLD, {"total_shares_qty": None, "remaining_shares_qty": 0}, False),
    "cancelled, no total, no name": (TOLD, {"total_shares_qty": None, "remaining_shares_qty": 0, "primary_description": "", "order_status": "CANCELLED"}, False),
    "0.56 and 5 are 5.56": (dict(TOLD, primary_description="Sell 5 QQA", total_shares_qty="5.56", cum_shares_qty="0.56"), {"total_shares_qty": None}, False), "a total that its row contradicts": (TOLD, {"total_shares_qty": 12, "cum_shares_qty": 7, "primary_description": "Sell 10 QQA"}, False),
    "a bound order": (dict(TOLD, order_id=-1001), {"order_id": -1001.0}, False), "a bound order as a word": (dict(TOLD, order_id=-1001), {"order_id": "-01001 "}, False), "two bound orders": (dict(TOLD, order_id=-1001), {"order_id": -1002}, True), "bound and not": (dict(TOLD, order_id=-1001), {"order_id": 1001}, True),
    "a truth value": (dict(TOLD, order_id=7, perm_id=False), {"perm_id": 42}, False), "true is not one": (dict(TOLD, order_id=7, perm_id=True), {"perm_id": 42}, False), "a truth value as a number": (dict(TOLD, order_id=1), {"order_id": True}, False), "a text": (dict(TOLD, order_id="A7"), {"order_id": "A8"}, False), "half a number": (dict(TOLD, order_id=7.5), {"order_id": 8.5}, False),
    "two permanent numbers in one row": (dict(TOLD, order_id=7, perm_id=41), {"perm_id": 42, "permanent_id": 41}, False), "two permanent numbers, the other one": (dict(TOLD, order_id=7, perm_id=42), {"perm_id": 41, "permanent_id": 42}, False), "one permanent number under two names": (dict(TOLD, order_id=7, perm_id=41), {"perm_id": 42, "permanent_id": 42}, True), "a client that is a word": (dict(TOLD, order_id=7, client_id="a"), {"client_id": "b"}, False)}


@pytest.mark.parametrize("name", list(PAIRS))
def test_p12_a_number_or_a_size_that_proves_nothing_tells_no_orders_apart(name):
    first, change, two = PAIRS[name]
    a = dict(order(), **first)
    for rows in ([a, dict(a, **change)], [dict(a, **change), a]):
        cap = capture(*rows, held=(("QQA", 10 if two else 5),))
        assert (words(cap)[1] == "PASS") is two and bool(cap["stops"]) is two, name
        assert two or cap["stops_unsure"]["QQA.US"]


@pytest.mark.parametrize("change,word", [
    ({}, "ALIGNED"), ({"order_status": "CANCELLED"}, "NO STOP"), ({"order_status": "PENDING_CANCEL"}, "NO STOP"), ({"remaining_shares_qty": 5, "cum_shares_qty": 5}, "PART COVERED"), ({"primary_description": "Sell 14 QQA", "total_shares_qty": 14, "remaining_shares_qty": 14}, "OVER COVERED"),
    ({"secondary_description": "STP 30, GTC"}, "BROKER LOOSER"), ({"secondary_description": "GTC"}, "PRICE NOT READ"), ({"secondary_description": "STP 89.07, GTC"}, "BROKER LOOSER"), ({"secondary_description": "STP 89.1, GTC"}, "ALIGNED"), ({"secondary_description": "STP 88.9, GTC"}, "BROKER LOOSER"), ({"secondary_description": "STP 99, GTC"}, "ALIGNED"),
    ({"floor": 85.0}, "CONFLICT"), ({"floor": 90.0}, "ALIGNED"), ({"floor": 92.0}, "BROKER LOOSER")])
@pytest.mark.parametrize("seconds", [42, 62])
def test_p12_one_minute_is_not_one_capture(change, word, seconds):
    """The exit plan read 20:30:00 and this page 20:30:42: both say 23:30. What protects less there is said at once; the rest of what the exit plan read stands, as on one capture."""
    now, floor = NIGHT + dt.timedelta(seconds=seconds), change.get("floor")
    cap = capture(dict(order(), **{k: v for k, v in change.items() if k != "floor"}), at=now, now=now)
    h, plan = dict(lot("QQA.US"), stop_check="ALIGNED", **({"stop": 94.0, "last": 93.0, "why": "the state rule does not sell it while the close stays above %.2f" % floor} if floor else {})), dict(is_today=True, quality="VERIFIED", pipeline=[], picks=[])
    ev = ep.broker_evidence(cap, now, 30.0, 2.5)
    broker = tap.apply_capture([h], plan, cap, 30.0, now)
    d = tap.build([h], plan, {}, [], T._T17_AGES, dict(T.K, stop_word=True), extra=dict(broker=broker, stop_ev=ev, exit_cap_at=NIGHT.astimezone(tap.RIYADH).strftime("%Y-%m-%d %H:%M")))
    assert h["stop_word"] == (word if seconds == 42 else tap.own_stop_word(h, ev, 1.0))
    assert ("1 aligned" in tap.stop_word_line(d)[0]) is (h["stop_word"] == "ALIGNED")


@pytest.mark.parametrize("name", ["QQB", "QQB B"])
@pytest.mark.parametrize("fields,cut", [({"total": 10}, False), ({"total": "ten"}, False), ({"total": 10, "cum": 1}, False), ({"total": 12}, True), ({"total": LEFT}, False), ({"desc": "Sell 10 %s", "total": 10}, True), ({"desc": "Sell 10 %s", "total": 12, "rem": 12}, False)])
def test_p12_a_sale_that_says_two_sizes_may_sell_the_larger(name, fields, cut):
    """A purchase of 12 where the plan asks for 10. A plain sale of 10 leaves two that the owner can cut. A sale that says 12 in one place and 10 in another may sell them all."""
    own = ic.security_of(name).replace(".B.US", "-B.US")
    for kind in ({"second": "STP 40, GTC"}, {"kind": "STOP LIMIT", "second": "STP LMT 40 39, GTC", "limit": 39}, {"kind": "LIMIT", "second": "LMT 70, GTC", "limit": 70}, {"kind": "MARKET", "second": "Market, GTC"}):
        f = dict({"desc": "Sell 12 %s", "rem": 10}, **fields)
        sale, b = order(**dict(kind, **dict(f, desc=f["desc"] % name))), buy(desc="Buy 12 " + name, total=12, rem=12)
        for pair in ([b, sale], [sale, b]):
            d = funded(capture(*pair, held=(), cash=1120.0), names=(own, "QQC.US"))[1]
            assert d["cash_left"] == (37.5 if cut else 1725) and bool(d["picks"][0].get("order_excess")) is cut and ("Buy 10 QQC.US" in told(d, "QQC.US")) is cut, (kind, pair)


def test_pins_and_ci():
    pins = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    for name, mod in (("ibkr_capture", ic), ("exit_plan", ep), ("today_action_plan", tap), ("decision_receipt", R)):
        assert '("%s", "%s", ' % (name, mod.__version__) in pins
    assert "tests/test_proof_of_sale_v160.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
