"""scripts/paper_portfolio.py 1.0.0: the executable paper portfolio of O1 (section O3). Invented symbols (KD...).

  P1 the orders of a sealed receipt, and none of a technical one
  P2 fills: open under, at and over the limit; the low strictly under it; an open under the stop
  P3 reservations before the open: priority, no cash of the same open, an unfilled order keeps its cash
  P4 the life of an exit equals exit_replay.walk() (the reviewed replay of the live rule), in many random histories
  P5 whole shares, the tariff, the cap on volume, dividends and splits in cash
  P6 what cannot be told stays unresolved and says from when; a day without trading fills nothing
  P7 nothing of a later session changes an earlier row; ids, repeated runs, restatements
"""
import datetime as dt
import random
import sys
from decimal import Decimal
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "scripts")]

from scripts import exit_replay as xr  # noqa: E402
from scripts import paper_portfolio as P  # noqa: E402

D = dt.date
REG = xr.registry()
DAYS = [D(2026, 10, 1) + dt.timedelta(days=n) for n in range(160) if (D(2026, 10, 1) + dt.timedelta(days=n)).weekday() < 5]
E = DAYS[25]
NONE = {"dividends": {}, "splits": {}}
FREE = {"slip": 0.0, "keep": 1.0, "floor_pct": 0.0, "fee_per_share": 0.0, "fee_min": 0.0, "share_of_volume": 1.0}


@pytest.fixture(autouse=True)
def _live(monkeypatch):
    for n in list(__import__("os").environ):
        if n.startswith("TFB_EXIT_"):
            monkeypatch.delenv(n)


def flat(price=100.0, n=60, **days):
    rows = {d: [price, price + 0.5, price - 0.5, price, 1.0] for d in DAYS[:n]}
    for key, v in days.items():
        rows[DAYS[int(key[1:])]] = [v[0], max(v[0], v[1], v[3]), min(v[0], v[2], v[3]), v[3], v[4] if len(v) > 4 else 1.0]
    return [(d, *rows[d]) for d in sorted(rows)]


def name(rows, volume=1e6, halts=(), events=NONE):
    vol = volume if isinstance(volume, dict) else {r[0]: volume for r in rows}
    return P.Name([r for r in rows if r[0] not in halts], vol, set(halts), events)


def market(names, sessions=DAYS, state="weak", states=None):
    return P.Market(sessions, names, states or {d: {"state": state, "rising": False} for d in DAYS}, dict(REG["rule"]["settings"], state_from=D.min))


def order(symbol="KD1.US", qty=10, limit=101.0, stop=92.0, day=E, rank=1, source="primary", fault=""):
    return {"session": day.isoformat(), "source": source, "symbol": symbol, "rank": rank, "qty": qty, "limit": limit, "stop": stop, "fault": fault}


def go(orders, names, capital=100000.0, through=DAYS[45], **rules):
    m = names if isinstance(names, P.Market) else market(names)
    return P.run("primary", orders, m, capital, through, dict(FREE, **rules))


def events(got, symbol=None):
    return [(r["event"], r["session"], r.get("shares"), r.get("price")) for r in got["rows"] if symbol in (None, r["symbol"])]


# ---------------------------------------------------------------- P1
def test_p1_the_orders_of_a_receipt():
    row = {"Qty": 10, "Zone High": "101.00", "Stop": 92, "Rank": 2, "Ccy": "USD"}
    d = lambda sym, dec="BUY", **kw: {"symbol": sym, "decision": dec, "ledger_row": dict(row, **kw)}  # noqa: E731
    receipt = {"kind": "economic", "session": "2026-11-05", "sources": {
        "primary": {"decisions": [d("KD2.US"), d("KD1.US", Rank=1), d("KD3.US", "NO BUY"), d("KD4.US", Qty=2.5, Rank=3), d("KD5.US", Stop=101, Rank=4),
                                  d("KD6.US", Stop="", Rank=5), d("KD7.US", Ccy="SAR", Rank=6), d("KD8.US", Qty=True, Rank=7)]},
        "rebound_list": {"decisions": [d("KD1.US")]}}}
    got = P.orders_of(receipt)
    assert [(o["source"], o["symbol"], bool(o["fault"])) for o in got] == [
        ("primary", "KD1.US", False), ("primary", "KD2.US", False), ("primary", "KD4.US", True), ("primary", "KD5.US", True), ("primary", "KD6.US", True),
        ("primary", "KD7.US", True), ("primary", "KD8.US", True), ("rebound_list", "KD1.US", False)]
    assert got[0]["qty"] == 10 and got[0]["limit"] == 101.0 and P.orders_of(dict(receipt, kind="technical")) == []
    assert events(go([dict(got[2], session=E.isoformat())], {}))[0][0] == "not_valid"


# ---------------------------------------------------------------- P2
@pytest.mark.parametrize("bar,what,price", [
    ((100, 101, 99, 100), "bought", 100), ((101, 102, 101, 102), "bought", 101), ((102, 103, 100.99, 102), "bought", 101), ((102, 103, 101, 102), "not_filled", None),
    ((102, 103, 101.5, 102), "not_filled", None), ((95, 96, 93, 95), "bought", 95)])
def test_p2_fills(bar, what, price):
    got = go([order()], {"KD1.US": name(flat(d25=bar))}, through=E)
    assert events(got)[0][0] == "reserved" and events(got)[1][0] == what and events(got)[1][3] == price
    assert got["cash"] == pytest.approx(100000 - (10 * price if price else 0)) and got["whole"]


def test_p2_the_stop_on_the_day_of_the_buy():
    under = go([order()], {"KD1.US": name(flat(d25=(90, 99, 89, 98)))}, through=E, slip=0.002, fee_min=2.0)
    assert [e[0] for e in events(under)] == ["reserved", "bought", "stopped"] and events(under)[2][3] == pytest.approx(90 * 0.998)
    assert under["cash"] == pytest.approx(100000 - 900 - 2.3 + 898.2 - 2.3) and under["open"] == []
    for bar in ((100, 101, 92, 99), (102, 103, 91, 99)):                                 # touched after the fill, or before: the worst case
        got = go([order()], {"KD1.US": name(flat(d25=bar))}, through=E)
        assert [e[0] for e in events(got)] == ["reserved", "bought", "stopped"] and events(got)[2][3] == 92
    assert [e[0] for e in events(go([order()], {"KD1.US": name(flat(d25=(102, 103, 100, 102)))}, through=E, open_only=True))] == ["reserved", "not_filled"]


# ---------------------------------------------------------------- P3
def test_p3_orders_reserve_in_order_and_an_unfilled_one_keeps_its_cash():
    names = {"KD1.US": name(flat(d25=(120, 121, 119, 120))), "KD2.US": name(flat()), "KD3.US": name(flat())}
    three = [order("KD3.US", rank=3), order("KD1.US", rank=1), order("KD2.US", rank=2)]
    got = go(three, names, capital=2100.0, through=E)
    said = {r["symbol"]: [x["event"] for x in got["rows"] if x["symbol"] == r["symbol"]] for r in got["rows"]}
    assert said == {"KD1.US": ["reserved", "not_filled"], "KD2.US": ["reserved", "bought"], "KD3.US": ["turned_away"]}
    part = go(three, names, capital=2600.0, through=E)
    assert [r["shares"] for r in part["rows"] if r["symbol"] == "KD3.US" and r["event"] == "bought"] == [5]
    assert min(part["values"].values()) > 0 and part["cash"] >= 0


def test_p3_a_sale_at_the_open_pays_for_nothing_at_that_open():
    first, later = flat(d30=(80, 81, 79, 80)), flat()
    orders = [order(), order("KD2.US", day=DAYS[30]), order("KD3.US", day=DAYS[31])]
    got = go(orders, {"KD1.US": name(first), "KD2.US": name(later), "KD3.US": name(later)}, capital=1100.0, through=DAYS[31])
    assert ("stopped", DAYS[30].isoformat(), 10, 80) in events(got, "KD1.US")
    assert [e[0] for e in events(got, "KD2.US")] == ["turned_away"] and "bought" in [e[0] for e in events(got, "KD3.US")]


def test_p3_the_floor_a_name_held_and_one_name_twice():
    names = {"KD1.US": name(flat()), "KD2.US": name(flat())}
    got = go([order(qty=100)], names, capital=10000.0, through=E, floor_pct=10.0)
    assert [r["shares"] for r in got["rows"]] == [89, 89] and got["rows"][0]["recommended"] == 100           # 89 x 101 = 8989 <= 9000
    got = go([order(), order(day=DAYS[27])], names)
    assert got["rows"][2]["event"] == "turned_away" and "already held" in got["rows"][2]["why"]
    with pytest.raises(ValueError):
        go([order(), order(rank=2)], names)
    with pytest.raises(ValueError):
        go([order(day=D(2026, 11, 7))], names)
    assert P.run("rebound_list", [order()], market(names), 1000.0, E, FREE)["rows"] == []


# ---------------------------------------------------------------- P4
def _history(rng):
    rows, p = [], 100.0
    for d in DAYS[:70]:
        o = p * (1 + rng.gauss(0, 0.012))
        c = o * (1 + rng.gauss(0.001, 0.02))
        rows.append((d, o, max(o, c) * (1 + abs(rng.gauss(0, 0.008))), min(o, c) * (1 - abs(rng.gauss(0, 0.008))), c, 1.0))
        p = c
    return rows


def test_p4_one_position_is_exit_replays_walk():
    """walk() sells half of one share; a position of an even number of shares, bought at the open with the rule's own first stop, is the
    same path at every session. 400 random histories; both ends are compared: what was sold, when, and the money."""
    from scripts import exit_plan as ep
    rng, kinds = random.Random(23), set()
    for _n in range(400):
        rows = _history(rng)
        st = {d: {"state": rng.choice(["calm", "weak", "shock"]), "rising": rng.random() < 0.5} for d in DAYS}
        m = market({"KD1.US": name(rows)}, states=st)
        how = {"cost": 0.0, "slip": 0.002, "keep": 1.0, "orders": "broker", "cancel": 0.03}
        walk = xr.walk("KD1.US", rows, (), NONE, E, DAYS[60], False, DAYS, st, m.knobs, how)
        fill = rows[25][1]
        level = ep.pick_levels("KD1.US", fill, [(*r[:5], 1.0) for r in rows[5:25]], m.knobs, wide=ep._state_wide(st[DAYS[24]]))
        got = go([order(qty=1024, limit=fill * 1.01, stop=level["stop"])], m, capital=1024 * fill * 1.02, through=DAYS[60], slip=0.002)
        end = got["values"][DAYS[60].isoformat()]
        assert end / (1024 * fill) - 0.02 == pytest.approx(1 + walk["net"], abs=1e-9), walk
        sold = [(e[0], e[1]) for e in events(got) if e[0] in ("sold", "stopped", "sold_half")]
        kinds |= {e for e, _d in sold}
        final = [d for e, d in sold if e != "sold_half"]
        assert (final[0] if final else None) == (walk["sold_on"].isoformat() if walk["sold_on"] else None)
        assert any(e == "sold_half" for e, _d in sold) is walk["half"]
    assert kinds == {"sold", "stopped", "sold_half"}


# ---------------------------------------------------------------- P5
def test_p5_whole_shares_and_the_tariff():
    up = {"d%d" % n: (100 + 2 * (n - 25), 101 + 2 * (n - 25), 99.5 + 2 * (n - 25), 100 + 2 * (n - 25)) for n in range(26, 40)}
    for qty, half, left in ((10, 5, 5), (11, 5, 6), (1, None, 1)):
        got = go([order(qty=qty)], {"KD1.US": name(flat(n=40, **up))}, through=DAYS[36])
        cut = [r for r in got["rows"] if r["event"] == "sold_half"]
        assert ([r["shares"] for r in cut], [r["left"] for r in cut]) == (([half], [left]) if half else ([], []))
        assert [r["event"] for r in got["rows"]].count("half_not_possible") == (0 if half else 1) and got["open"][0]["shares"] == left
    x = dict(P.RULES)
    assert P.fee_of(10, x) == pytest.approx(1.99 * 1.15) and P.fee_of(1000, x) == pytest.approx(19.9 * 1.15) and P.fee_of(0, x) == 0


def test_p5_the_cap_on_volume():
    vol = {d: 1000.0 * (n + 1) for n, d in enumerate(DAYS[:60])}                         # the 20 before: 6,000 to 25,000, the median 15,500
    got = go([order(qty=50)], {"KD1.US": name(flat(), volume=vol)}, through=E, share_of_volume=0.001)
    assert got["rows"][0]["shares"] == 15 and got["rows"][0]["recommended"] == 50 and got["rows"][0]["volume_cap"] == 15
    got = go([order()], {"KD1.US": name(flat(), volume=900.0)}, through=E, share_of_volume=0.001)
    assert got["rows"][0]["event"] == "turned_away" and "volume" in got["rows"][0]["why"] and got["whole"]
    split = {"dividends": {}, "splits": {DAYS[15]: 2.0}}
    vol = {d: 1000.0 if d < DAYS[15] else 2000.0 for d in DAYS[:60]}                     # 1,000 old shares are 2,000 new ones
    assert P.liquid(name(flat(), volume=vol, events=split), E, DAYS, dict(P.RULES, share_of_volume=1.0)) == 2000
    assert P.liquid(name(flat(), volume=vol, events={"dividends": {}, "splits": {E: 3.0}}), E, DAYS, dict(P.RULES, share_of_volume=1.0)) == 4500


def test_p5_a_dividend_and_a_split():
    at = DAYS[30]
    rows = [(d, *(v * (1 if d < at else 0.99) for v in r), (0.99 if d < at else 1.0)) for d, *r, _f in flat()]
    paid = {"dividends": {at: [(Decimal("1.00"), "ordinary")]}, "splits": {}}
    got = go([order()], {"KD1.US": name(rows, events=paid)}, through=at, keep=0.7)
    assert [r["amount"] for r in got["rows"] if r["event"] == "dividend"] == [pytest.approx(7.0)] and got["values"][at.isoformat()] == pytest.approx(100000 - 1000 + 990 + 7)
    rows = [(d, *(v * (1 if d < at else 2 / 3) for v in r), (2 / 3 if d < at else 1.0)) for d, *r, _f in flat()]
    got = go([order(qty=5)], {"KD1.US": name(rows, events={"dividends": {}, "splits": {at: 1.5}})}, through=at)
    said = [r["event"] for r in got["rows"]]
    assert got["open"][0]["shares"] == 7 and got["values"][at.isoformat()] == pytest.approx(100000) and "stop_cancelled" in said and "stop_placed" in said


# ---------------------------------------------------------------- P6
def test_p6_a_day_without_trading_and_a_day_without_evidence():
    halt = [DAYS[30]]
    got = go([order(), order("KD2.US", day=DAYS[30])], {"KD1.US": name(flat(), halts=halt), "KD2.US": name(flat(), halts=halt)}, through=DAYS[31])
    assert got["whole"] and ("not_filled", DAYS[30].isoformat(), 10, None) in events(got, "KD2.US") and got["open"][0]["symbol"] == "KD1.US"
    gone = [r for r in flat() if r[0] != DAYS[30]]
    got = go([order(), order("KD2.US", day=DAYS[30]), order("KD3.US", day=DAYS[32])], {"KD1.US": name(gone), "KD2.US": name(gone, volume=1e6), "KD3.US": name(flat())},
             capital=2500.0, through=DAYS[35])
    assert not got["whole"] and got["not_whole_from"] == DAYS[30].isoformat() and got["open"][0]["unresolved"] == "a session without a bar"
    assert events(got, "KD2.US")[-1][0] == "unresolved" and events(got, "KD3.US")[1][0] == "bought"
    assert [r["event"] for r in got["rows"] if r["symbol"] == "KD1.US"].count("unresolved") == 1       # said once, its last value kept


def test_p6_the_causes():
    whole = flat()
    for n, why in ((name(whole, events=None), "volume"), (None, "no prices"), (name(whole, volume={}), "without a volume")):
        got = go([order()], {"KD1.US": n} if n else {}, through=E)
        assert got["rows"][0]["event"] == "unresolved" and why in got["rows"][0]["why"] and got["cash"] == 100000 and not got["whole"]
    st = {d: {"state": "weak", "rising": False} for d in DAYS if d != DAYS[24]}
    got = go([order()], market({"KD1.US": name(whole)}, states=st), through=DAYS[27])
    assert [e[0] for e in events(got)] == ["reserved", "bought", "unresolved"] and got["open"][0]["shares"] == 10
    two = go([order(rank=1), order("KD2.US", rank=2)], {"KD2.US": name(whole)}, capital=1500.0, through=E)
    assert [r["event"] for r in two["rows"]] == ["unresolved", "reserved", "bought"] and two["rows"][1]["shares"] == 4     # the first one's cash is not free


# ---------------------------------------------------------------- P7
def test_p7_nothing_later_changes_an_earlier_row_and_a_repeated_run_adds_nothing():
    rng = random.Random(5)
    names = {"KD%d.US" % n: name(_history(rng)) for n in range(1, 7)}
    orders = [order("KD%d.US" % n, qty=40, limit=dict((r[0], r[1]) for r in names["KD%d.US" % n].rows)[DAYS[24 + n]] * 1.01,
                    stop=dict((r[0], r[1]) for r in names["KD%d.US" % n].rows)[DAYS[24 + n]] * 0.9, day=DAYS[24 + n], rank=n) for n in range(1, 7)]
    end = go(orders, names, capital=15000.0, through=DAYS[60], fee_min=1.99, slip=0.002)
    assert len(end["rows"]) > 25 and len({r["id"] for r in end["rows"]}) == len(end["rows"])
    for cut in range(26, 60, 3):
        upto = {k: v._replace(rows=[r for r in v.rows if r[0] <= DAYS[cut]]) for k, v in names.items()}
        part = go(orders, upto, capital=15000.0, through=DAYS[cut], fee_min=1.99, slip=0.002)
        assert part["rows"] == [r for r in end["rows"] if r["session"] <= DAYS[cut].isoformat()]
        assert P.differences(part["rows"], end["rows"]) == {"add": end["rows"][len(part["rows"]):], "restated": [], "gone": []}
    same = P.differences(end["rows"], end["rows"])
    assert same == {"add": [], "restated": [], "gone": []}
    other = [dict(end["rows"][0], shares=1)] + end["rows"][2:]
    found = P.differences(other, end["rows"])
    assert found["restated"] == [end["rows"][0]] and found["add"] == [end["rows"][1]] and P.differences(end["rows"], other)["gone"] == [end["rows"][1]]
    with pytest.raises(ValueError):
        P.differences([], end["rows"][:1] * 2)
