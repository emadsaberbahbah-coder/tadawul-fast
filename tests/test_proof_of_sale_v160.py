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
    assert cap["unread"] == [{"side": "", "type": "LIMIT", "qty": 10.0, "limit": 55.0}] and not cap["buys"] and not cap["limits"]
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
    got, own = R.by_security(cap, {"QQA-B.US": {"qty": 7.0, "level": 40.0}, "QQAB.US": {"qty": 1.0, "level": 5.0}})
    word = R.plan_publication.security_key("QQA.B")
    assert got["buys"] == {word: [(50.0, 4.0), (51.0, 6.0)]} and got["positions"] == {word: 7.0} and got["day_buys"] == {word: 10.0}
    assert got["stops"] == {word: [(40.0, 3.0), (41.0, 4.0)]} and got["limits"] == {} and own == {word: {"qty": 7.0, "level": 40.0}, "QQAB.US": {"qty": 1.0, "level": 5.0}}
    lost, _o = R.by_security({"positions": {"QQA.B": 3.0, "QQA-B.US": None}}, {})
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


@pytest.mark.parametrize("desc,name", [("Sell 10 QQA", "QQA.US"), ("Sell 10 STP", "STP.US"), ("Sell 1,000.5 QQA", "QQA.US"), ("Sell 10 QQA STP 90", "QQA.US"), ("Sell 10 QQA stop 90.00 GTC", "QQA.US"), ("Sell 10 QQA PRC", "QQA.PRC"),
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
    assert kept["unread"] == [{"side": "BUY", "type": "LIMIT", "qty": None, "limit": 55.0}] and "buys_unsure" in kept and "day_stops" in kept


@pytest.mark.parametrize("fields,stops,unsure", [({}, 1, 0), ({"rem": "ten"}, 0, 1), ({"rem": "-2"}, 0, 1), ({"rem": LEFT, "cum": LEFT}, 0, 1), ({"rem": LEFT, "cum": "0"}, 1, 0), ({"rem": "0"}, 0, 0)])
def test_p4_a_stop_whose_remainder_cannot_be_read_is_not_confirmed(fields, stops, unsure):
    cap = capture(order(**fields))
    assert (len(cap["stops"]), len(cap["stops_unsure"]), len(cap["unread"])) == (stops, unsure, 0)
    assert words(cap)[1] == ("PASS" if stops else "UNKNOWN" if unsure else "BLOCK")
    lost = capture(order(rem=LEFT, total=LEFT, cum=LEFT))
    assert len(lost["unread"]) == 1 and words(lost)[1] == "UNKNOWN"


def test_pins_and_ci():
    pins = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    for name, mod in (("ibkr_capture", ic), ("exit_plan", ep), ("today_action_plan", tap), ("decision_receipt", R)):
        assert '("%s", "%s", ' % (name, mod.__version__) in pins
    assert "tests/test_proof_of_sale_v160.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
