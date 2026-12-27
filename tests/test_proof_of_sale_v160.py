"""ibkr_capture 1.6.0 [PROOF-OF-SALE] and its three readers (exit_plan 1.16.1, today_action_plan 1.20.3, decision_receipt 1.0.7).

ChatGPT's review of ef1a6536 (27 Dec 2026), M1 to M3: a purchase, or an order of no known side, stood as the protection of a holding; so did
the order of another share class, and a day order of a session long closed; and a working purchase of an unknown size released its cash.
Invented symbols (QQ...) and prices.

  P1 the side        P2 the name        P3 the time in force, in the parser and in each reader        P4 the shares left, and the cash
"""
import datetime as dt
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


def order(side="SELL", desc="Sell 10 QQA", kind="STOP", second="STP 90.00, GTC", limit=None, status="NEW", total="10", rem="10", cum="0"):
    o = {"order_id": 1, "order_status": status, "order_type": kind, "side": side, "primary_description": desc, "secondary_description": second}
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
    keys = ("ok", "reason", "name", "as_of", "positions", "stops", "limits", "buys", "stops_unsure", "unread", "day_buys", "day_stops", "buys_unsure")
    src = (ROOT / "scripts/today_action_plan.py").read_text(encoding="utf-8")
    assert all('"%s"' % k in src[src.index("cap = {k: (capture or {}).get(k) for k in ("):][:300] for k in keys)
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
    ("STP 90.00, Day", NIGHT, NEXT, False), ("STP 90.00", NIGHT, NEXT, False), ("STP 90.00, OPG", NIGHT, NEXT, False),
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
                                     ("not GTC", False), ("GTC GTC", False), ("GTC?", False), ("GTD", False), ("Good Till Date", False)])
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
    assert ep._lot_key({"broker_symbol": "QQA.N"}, "QQA.US") == "QQA-N" and ep._lot_key({}, "QQA.N") == "QQA" and ep._plain_key("2222.SR") == "2222-SR"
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
    assert any(": place one at" in s["do"] for s in steps) is ask and any("Check that order at IBKR first" in s["do"] for s in steps) is not ask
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


def test_pins_and_ci():
    pins = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    for name, mod in (("ibkr_capture", ic), ("exit_plan", ep), ("today_action_plan", tap), ("decision_receipt", R)):
        assert '("%s", "%s", ' % (name, mod.__version__) in pins
    assert "tests/test_proof_of_sale_v160.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
