"""scripts/paper_portfolio.py 1.0.1: the executable paper portfolio of O1 (section O3). Invented symbols (KD...).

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
from scripts import us_sessions  # noqa: E402

D = dt.date
REG = xr.registry()
DAYS = [D(2026, 10, 1) + dt.timedelta(days=n) for n in range(160) if us_sessions.is_session(D(2026, 10, 1) + dt.timedelta(days=n))]
E = DAYS[25]
NONE = {"dividends": {}, "splits": {}}
NO_LINES = {"positions": None, "name_pct": None, "loss_pct": None, "loss_all_pct": None}
FREE = {**NO_LINES, "slip": 0.0, "keep": 1.0, "floor_pct": 0.0, "fee_per_share": 0.0, "fee_min": 0.0, "share_of_volume": 1.0}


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


def order(symbol="KD1.US", qty=10, limit=101.0, stop=92.0, day=E, rank=1, source="primary", fault="", withdrawn=None):
    return {"withdrawn": withdrawn, "session": day.isoformat(), "source": source, "symbol": symbol, "rank": rank, "qty": qty, "limit": limit, "stop": stop, "fault": fault}


def go(orders, names, capital=100000.0, through=DAYS[45], **rules):
    m = names if isinstance(names, P.Market) else market(names)
    return P.run("primary", orders, m, capital, through, dict(FREE, **rules))


def events(got, symbol=None):
    return [(r["event"], r["session"], r.get("shares"), r.get("price")) for r in got["rows"] if r["event"] != "close" and symbol in (None, r["symbol"])]


# ---------------------------------------------------------------- P1
def test_p1_the_orders_of_a_receipt():
    row = {"Qty": 10, "Zone High": "101.00", "Stop": 92, "Rank": 2, "Ccy": "USD"}
    d = lambda sym, dec="BUY", **kw: {"symbol": sym, "decision": dec, "original": dict(row, **kw), "ledger_row": dict(row, Qty=999)}  # noqa: E731
    receipt = {"kind": "economic", "class": "of record", "session": "2026-11-05", "sources": {
        "primary": {"day": "BUY", "decisions": [d("KD2.US"), d("KD1.US", Rank=1), d("KD3.US", "NO BUY"), d("KD4.US", Qty=2.5, Rank=3), d("KD5.US", Stop=101, Rank=4),
                                  d("KD6.US", Stop="", Rank=5), d("KD7.US", Ccy="SAR", Rank=6), d("KD8.US", Qty=True, Rank=7)]},
        "rebound_list": {"day": "BUY", "decisions": [d("KD1.US")]}}}
    got = P.orders_of(receipt)
    assert [(o["source"], o["symbol"], bool(o["fault"])) for o in got] == [
        ("primary", "KD1.US", False), ("primary", "KD2.US", False), ("primary", "KD4.US", True), ("primary", "KD5.US", True), ("primary", "KD6.US", True),
        ("primary", "KD7.US", True), ("primary", "KD8.US", True), ("rebound_list", "KD1.US", False)]
    assert got[0]["qty"] == 10 and got[0]["limit"] == 101.0
    for day in ("technical", "OFF", None):                                               # each source by its own day, whatever the receipt is called
        half = dict(receipt, kind="technical", sources=dict(receipt["sources"], primary=dict(receipt["sources"]["primary"], day=day)))
        assert [(o["source"], o["symbol"]) for o in P.orders_of(half)] == [("rebound_list", "KD1.US")]
    trial = dict(receipt, **{"class": "rehearsal"})                                      # ChatGPT P1-7: never one for the other
    assert P.orders_of(trial) == [] and P.orders_of(receipt, rehearsal=True) == [] and len(P.orders_of(trial, rehearsal=True)) == 8
    gone = P.orders_of(receipt, {("primary", "KD1.US"): "2026-11-05T14:00:00+00:00"})
    assert [o["symbol"] for o in gone if o["withdrawn"]] == ["KD1.US"] and [o["source"] for o in gone if o["withdrawn"]] == ["primary"]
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
    said = {r["symbol"]: [x["event"] for x in got["rows"] if x["symbol"] == r["symbol"]] for r in got["rows"] if r["symbol"]}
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
    assert [e[2] for e in events(got)] == [89, 89] and got["rows"][0]["recommended"] == 100           # 89 x 101 = 8989 <= 9000
    got = go([order(), order(day=DAYS[27])], names)
    away = [r for r in got["rows"] if r["event"] == "turned_away"]
    assert len(away) == 1 and "already held" in away[0]["why"]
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
    assert float(P.fee_of(10, x)) == pytest.approx(1.99 * 1.15) and float(P.fee_of(1000, x)) == pytest.approx(19.9 * 1.15) and P.fee_of(0, x) == 0


def test_p5_the_cap_on_volume():
    vol = {d: 1000.0 * (n + 1) for n, d in enumerate(DAYS[:60])}                         # the 20 before: 6,000 to 25,000, the median 15,500
    got = go([order(qty=50)], {"KD1.US": name(flat(), volume=vol)}, through=E, share_of_volume=0.001)
    assert got["rows"][0]["shares"] == 15 and got["rows"][0]["recommended"] == 50 and got["rows"][0]["volume_cap"] == 15
    got = go([order()], {"KD1.US": name(flat(), volume=900.0)}, through=E, share_of_volume=0.001)
    assert got["rows"][0]["event"] == "turned_away" and "volume" in got["rows"][0]["why"] and got["whole"]
    # 1,000 old shares are 2,000 new ones, where the prices show it
    def cut(at, ratio, shown=True, listed=None, vol=None):
        rows = [(d, *(v * (1 if d < at or not shown else 1 / ratio) for v in r), (1 / ratio if d < at and shown else 1.0)) for d, *r, _f in flat()]
        vol = {d: 1000.0 if d < at else 1000.0 * ratio for d in DAYS[:60]}
        return P.liquid(name(rows, volume=vol, events={"dividends": {}, "splits": {at: ratio} if listed is None else listed}), E, DAYS, dict(P.RULES, share_of_volume=1.0))
    assert cut(DAYS[15], 2.0) == 2000 and cut(E, 3.0) == 3000 and cut(DAYS[27], 2.0) == 1000
    for bad in (lambda: cut(E, 2.0, shown=False), lambda: cut(DAYS[15], 2.0, shown=False), lambda: cut(DAYS[15], 2.0, listed={}), lambda: cut(DAYS[15], 2.0, listed={DAYS[15]: None})):
        with pytest.raises(xr.Unresolved):                                               # ChatGPT P1-3: a split that nothing confirms
            bad()


def test_p5_an_unconfirmed_split_of_one_name_never_changes_anothers_purchase():
    """ChatGPT P1-3."""
    two = [order(limit=101.0, rank=1), order("KD2.US", limit=101.0, rank=2)]
    names = lambda ev: {"KD1.US": name(flat(d25=(120, 121, 119, 120)), volume=1000.0, events=ev), "KD2.US": name(flat())}  # noqa: E731
    got = go(two, names(NONE), capital=202.0, through=E, share_of_volume=0.001)
    assert [e[:3] for e in events(got)] == [("reserved", E.isoformat(), 1), ("reserved", E.isoformat(), 1), ("not_filled", E.isoformat(), 1), ("bought", E.isoformat(), 1)] and got["whole"]
    got = go(two, names({"dividends": {}, "splits": {E: 2.0}}), capital=202.0, through=E, share_of_volume=0.001)
    assert [e[0] for e in events(got)] == ["unresolved"] and not got["whole"]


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
    got = go([order(), order("KD2.US", day=DAYS[30]), order("KD3.US", day=DAYS[32])], {"KD1.US": name(gone), "KD2.US": name(flat()), "KD3.US": name(flat())},
             capital=2500.0, through=DAYS[35])
    assert not got["whole"] and got["not_whole_from"] == DAYS[30].isoformat() and got["open"][0]["unresolved"] == "a session without a bar"
    assert max(got["values"]) == DAYS[29].isoformat() and max(r["session"] for r in got["rows"]) == DAYS[30].isoformat() and events(got, "KD3.US") == []


def test_p6_an_unresolved_purchase_frees_nothing_tomorrow():
    """ChatGPT P1-2: the cash of an order that nobody can tell of paid for the next day's."""
    lost = [r for r in flat() if r[0] != E]
    got = go([order(), order("KD2.US", day=DAYS[26])], {"KD1.US": name(lost), "KD2.US": name(flat())}, capital=1010.0, through=DAYS[30])
    assert [e[0] for e in events(got)] == ["reserved", "unresolved"] and got["values"] == {} and got["not_whole_from"] == E.isoformat()


def test_p6_a_bar_and_a_day_without_trading_contradict():
    """ChatGPT P1-5."""
    odd = P.Name(flat(), {r[0]: 1e6 for r in flat()}, {E}, NONE)
    got = go([order()], {"KD1.US": odd}, through=E)
    assert [e[0] for e in events(got)] == ["reserved", "contradiction", "not_filled"] and got["cash"] == 100000 and got["whole"]
    held = P.Name(flat(d30=(50, 51, 49, 50)), {r[0]: 1e6 for r in flat()}, {DAYS[30]}, NONE)
    got = go([order()], {"KD1.US": held}, through=DAYS[31])
    assert "contradiction" in [e[0] for e in events(got)] and "stopped" not in [e[0] for e in events(got)] and got["open"][0]["shares"] == 10


def lacking(rows, day, *fields):
    at = {"open": 1, "high": 2, "low": 3}
    return [tuple(None if r[0] == day and n in {at[f] for f in fields} else v for n, v in enumerate(r)) for r in rows]


def test_p6_a_price_is_asked_for_only_where_it_is_needed():
    """ChatGPT P1-5: a known stop at the open does not wait for a low that is missing."""
    run = lambda rows, **k: go([order()], {"KD1.US": name(rows)}, through=DAYS[31], slip=0.002, **k)  # noqa: E731
    got = run(lacking(flat(d30=(90, 91, 89, 90)), DAYS[30], "low"))
    assert events(got)[-1] == ("stopped", DAYS[30].isoformat(), 10, pytest.approx(89.82)) and got["whole"]
    got = run(lacking(flat(), DAYS[30], "low"))
    assert events(got)[-1][:2] == ("unresolved", DAYS[30].isoformat()) and not got["whole"]
    got = run(lacking(flat(), DAYS[15], "low"))                              # in the days before the entry: no TypeError
    assert [e[0] for e in events(got)] == ["reserved", "bought", "unresolved"]
    assert [e[0] for e in events(run(lacking(flat(d25=(90, 91, 89, 90)), E, "low")))] == ["reserved", "bought", "stopped"]
    assert [e[0] for e in events(run(lacking(flat(d25=(105, 106, 104, 105)), E, "low")))] == ["reserved", "unresolved"]
    assert [e[0] for e in events(run(lacking(flat(d25=(105, 106, 104, 105)), E, "low"), open_only=True))] == ["reserved", "not_filled"]


def test_p6_a_bar_outside_the_sessions_is_left_out():
    """ChatGPT P1-5."""
    for stray in (D(2026, 10, 31), D(2026, 11, 7), D(2026, 11, 26)):
        rows = sorted(flat() + [(stray, 1.0, 1.0, 1.0, 1.0, 1.0)])
        a, b = go([order()], {"KD1.US": name(rows)}), go([order()], {"KD1.US": name(flat())})
        assert a == b


def test_p6_the_causes():
    whole = flat()
    for n, why in ((name(whole, events=None), "volume"), (None, "no prices"), (name(whole, volume={}), "without a volume")):
        got = go([order()], {"KD1.US": n} if n else {}, through=E)
        assert got["rows"][0]["event"] == "unresolved" and why in got["rows"][0]["why"] and got["cash"] == 100000 and not got["whole"]
    st = {d: {"state": "weak", "rising": False} for d in DAYS if d != DAYS[24]}
    got = go([order()], market({"KD1.US": name(whole)}, states=st), through=DAYS[27])
    assert [e[0] for e in events(got)] == ["reserved", "bought", "unresolved"] and got["open"][0]["shares"] == 10
    two = go([order(rank=1), order("KD2.US", rank=2)], {"KD2.US": name(whole)}, capital=1500.0, through=E)
    assert [r["event"] for r in two["rows"]] == ["unresolved"]                           # nothing after what cannot be told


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
        assert P.differences(part["rows"], end["rows"]) == {"add": end["rows"][len(part["rows"]):], "against": [], "restated": [], "gone": []}
    same = P.differences(end["rows"], end["rows"])
    assert same == {"add": [], "against": [], "restated": [], "gone": []}
    other = [dict(end["rows"][0], shares=1)] + end["rows"][2:]
    found = P.differences(other, end["rows"])
    assert found["restated"] == [end["rows"][0]] and found["against"] == [end["rows"][1]] and found["add"] == [] and P.differences(end["rows"], other)["gone"] == [end["rows"][1]]
    with pytest.raises(ValueError):
        P.differences([], end["rows"][:1] * 2)


def test_p7_a_close_that_changed_is_seen():
    """ChatGPT P1-6: the equity moved by ten cents and the ledger had nothing to say."""
    a, b = (go([order()], {"KD1.US": name(flat(d27=(100, 100.5, 99.5, c)))}, through=DAYS[27]) for c in (100, 99.99))
    assert a["values"][DAYS[27].isoformat()] == 100000 and b["values"][DAYS[27].isoformat()] == pytest.approx(99999.9)
    found = P.differences(a["rows"], b["rows"])
    assert [r["event"] for r in found["restated"]] == ["close"] and found["restated"][0]["positions"][0] == {"symbol": "KD1.US", "shares": 10, "price": 99.99, "stop": 92.0}
    assert found["restated"][0]["cash"] == 99000 and found["add"] == []


# ---------------------------------------------------------------- P8 the portfolio's own lines
def eleven(**rules):
    syms = ["KD%02d.US" % n for n in range(11)]
    return go([order(s, day=DAYS[25 + n]) for n, s in enumerate(syms)], {s: name(flat()) for s in syms}, capital=21000.0, through=DAYS[40], **dict(NO_LINES, **rules))


def why(got):
    return [(r["symbol"], r["why"]) for r in got["rows"] if r["event"] == "turned_away"]


def test_p8_places_exposure_and_planned_loss_are_the_portfolios_own():
    """ChatGPT P1-1: eleven names for eleven sessions, and eleven positions."""
    assert len(eleven()["open"]) == 11
    got = eleven(positions=9)
    assert len(got["open"]) == 9 and why(got) == [("KD09.US", "every place is taken"), ("KD10.US", "every place is taken")]
    got = eleven(exposure_pct=30.0)
    assert sum(p["shares"] * 100 for p in got["open"]) <= 6300 and why(got)[-1][1] == "the line of the exposure in all"
    got = eleven(name_pct=3.0)
    assert {p["shares"] for p in got["open"]} == {6}                                     # 6 x 101 = 606 <= 630 < 707
    got = eleven(loss_pct=0.2)
    assert {p["shares"] for p in got["open"]} == {4}                                     # 4 x 9 = 36 <= 42 < 45
    got = eleven(loss_all_pct=1.0)                                                       # 210: 90 at the limit, then 80 at the close down to the stop
    assert [p["shares"] for p in got["open"]] == [10, 10, 5, 1] and why(got)[0] == ("KD04.US", "the planned loss in all")


def test_p8_a_reservation_that_does_not_fill_keeps_its_place_and_its_risk():
    names = {"KD1.US": name(flat(d25=(120, 121, 119, 120))), "KD2.US": name(flat())}
    two = [order(rank=1), order("KD2.US", rank=2), order("KD2.US", day=DAYS[26])]
    for rules in ({"positions": 1}, {"loss_all_pct": 0.09}, {"exposure_pct": 1.02}):
        got = go(two, names, through=DAYS[26], **rules)
        assert [e[:2] for e in events(got, "KD2.US")][0] == ("turned_away", E.isoformat()) and events(got, "KD2.US")[-1][0] == "bought", rules


def test_p8_commissions_against_the_ticket_and_the_end_of_a_pilot():
    fees = {"fee_min": 1.99, "fee_per_share": 0.0199}
    one = {"KD1.US": name(flat())}
    assert why(go([order()], one, through=E, cost_pct=0.35, **fees))[0][1] == "the commissions are too large for the ticket: infeasible under the tariff"   # 4.58 of 1,010
    # ChatGPT's ruling on the commissions: "F1 tests the applicable single-sale and split-sale paths on the final quantity." 13 shares pass
    # with one sale (4.58 of 1,313 = 0.349 %) and not with the sale in two orders (6.87 = 0.523 %): each order pays the minimum by itself
    assert why(go([order(qty=13)], one, through=E, cost_pct=0.35, **fees))[0][1] == "the commissions are too large for the ticket where its sale takes two orders: infeasible under the tariff"
    assert why(go([order(qty=19)], one, through=E, cost_pct=0.35, **fees))[0][1].endswith("two orders: infeasible under the tariff")                        # 6.87 of 1,919 = 0.358 %
    assert why(go([order(qty=20)], one, through=E, cost_pct=0.35, **fees)) == []                                                                            # 6.87 of 2,020 = 0.340 %
    assert why(go([order(qty=1)], one, through=E, cost_pct=4.6, **fees)) == []                                                                              # one share leaves in one order: 4.58 of 101
    assert why(go([order(qty=2)], one, through=E, cost_pct=2.3, **fees))[0][1].endswith("two orders: infeasible under the tariff")                          # 4.58 passes 4.65; 6.87 does not
    assert [tuple(float(v) for v in P.round_trip_fees(n, dict(P.RULES, **fees))) for n in (1, 2, 15, 300)] == [(4.577, 4.577), (4.577, 6.8655), (4.577, 6.8655), (13.731, 13.731)]
    fall = {"d%d" % n: (80, 81, 79, 80) for n in range(26, 60)}
    names = {"KD1.US": name(flat(**fall)), "KD2.US": name(flat()), "KD3.US": name(flat())}
    orders = [order(limit=101), order("KD2.US", day=DAYS[28]), order("KD3.US", day=DAYS[35])]
    got = go(orders, names, capital=10000.0, suspend_dd_pct=1.0, terminate_dd_pct=1.5)
    assert why(got) == [("KD2.US", "the pilot has ended"), ("KD3.US", "the pilot has ended")] and got["ended"]                                            # 2 % is lost
    got = go(orders, names, capital=16000.0, suspend_dd_pct=1.0, terminate_dd_pct=1.5)
    assert why(got)[0] == ("KD2.US", "the drawdown is at the line of the pause") and not got["ended"]                                                     # 1.25 %
    got = go(orders, names, capital=30000.0, suspend_dd_pct=1.0, terminate_dd_pct=1.5)
    assert why(got) == []                                                                 # 0.67 % lost and 90 of 30,000 planned: under 1.5 %


@pytest.mark.parametrize("room,fees,shares", [(300.12, {}, 3), (300.11, {}, 2), (302.4085, {"fee_min": 1.99, "fee_per_share": 0.0199}, 3), (302.4084, {"fee_min": 1.99, "fee_per_share": 0.0199}, 2)])
def test_p8_money_is_exact(room, fees, shares):
    """ChatGPT P1-4."""
    got = go([order(qty=4, limit=100.04)], {"KD1.US": name(flat())}, capital=room, through=E, **fees)
    assert events(got)[0][2] == shares


@pytest.mark.parametrize("seconds,bought", [(-1, False), (0, True), (1, True)])
def test_p8_a_purchase_withdrawn_before_the_open_is_none(seconds, bought):
    """ChatGPT P1-7: a second before the open, a second after it."""
    at = (dt.datetime(2026, 11, 5, 14, 30, tzinfo=dt.timezone.utc) + dt.timedelta(seconds=seconds)).isoformat()
    got = go([order(withdrawn=at), order("KD2.US", rank=2)], {"KD1.US": name(flat()), "KD2.US": name(flat())}, capital=1010.0, through=E)
    assert [e[0] for e in events(got, "KD1.US")] == (["reserved", "bought"] if bought else ["withdrawn"])
    assert events(got, "KD2.US")[0][0] == ("turned_away" if bought else "reserved")                                                                       # and it holds no cash


# ---------------------------------------------------------------- the overnight exposure
def test_the_overnight_exposure_is_reported_and_limits_nothing():
    from decimal import Decimal
    from types import SimpleNamespace as N
    x = dict(P.RULES, slip=0.01, fee_min=1.0, fee_per_share=0.0, fee_vat_pct=0.0)
    held = [N(shares=10, last=100.0, stop=92.0), N(shares=5, last=40.0, stop=39.0)]
    got = P.overnight(held, Decimal(10000), x)
    assert (got["exposure_pct"], got["largest_pct"]) == (12.0, 10.0)
    assert got["to_the_stops_pct"] == pytest.approx(((1000 - 920 * 0.99 + 1) + (200 - 195 * 0.99 + 1)) / 100)
    assert got["gap_pct"]["5"] == pytest.approx((50 + 10 + 190 * 0.01 + 1) / 100)        # only the second stop is under the open
    assert got["gap_pct"]["20"] == pytest.approx((240 + 960 * 0.01 + 2) / 100)
    assert P.overnight([N(shares=10, last=100.0, stop=None)], Decimal(10000), x) == {"exposure_pct": 10.0, "largest_pct": 10.0, "to_the_stops_pct": None,
                                                                                    "gap_pct": {"5": 0.5, "10": 1.0, "20": 2.0}}
    assert P.overnight([], Decimal(10000), x)["gap_pct"] == {"5": 0.0, "10": 0.0, "20": 0.0} and P.overnight([], Decimal(0), x) == {}


# ---------------------------------------------------------------- P9 the review of c138a6f8
def split_at(at, ratio, price=100.0):
    """A name at `price` whose bars from `at` on are on the basis after a split of `ratio` new shares for one."""
    return [(d, *(v / (1 if d < at else ratio) for v in r), (1 / ratio if d < at else 1.0)) for d, *r, _f in flat(price)], {"dividends": {}, "splits": {at: ratio}}


def test_p9_a_stop_that_the_open_cancelled_bars_a_purchase_of_that_session():
    """ChatGPT P1-1: a 2-for-1 split cancelled the stop, and a second name was bought in the same session."""
    at = DAYS[30]
    rows, ev = split_at(at, 2.0)
    names = {"KD1.US": name(rows, events=ev), "KD2.US": name(flat())}
    got = go([order(), order("KD2.US", day=at), order("KD2.US", day=DAYS[31])], names, through=DAYS[31], loss_all_pct=8.0)
    said = [(r["event"], r["symbol"], r["session"]) for r in got["rows"]]
    assert ("stop_cancelled", "KD1.US", at.isoformat()) in said and ("turned_away", "KD2.US", at.isoformat()) in said and ("bought", "KD2.US", at.isoformat()) not in said
    assert why(got) == [("KD2.US", "a position has no working stop")] and ("bought", "KD2.US", DAYS[31].isoformat()) in said      # the close set it again


def test_p9_what_the_lines_refuse_asks_nothing_of_the_names_evidence():
    """ChatGPT P1-2: every place taken, a tenth name without prices, and the simulation ended."""
    syms = ["KD%02d.US" % n for n in range(9)]
    orders = [order(s_, day=DAYS[25 + n]) for n, s_ in enumerate(syms)] + [order("KD99.US", day=DAYS[36])]
    got = go(orders, {s_: name(flat()) for s_ in syms}, capital=21000.0, through=DAYS[40], **dict(NO_LINES, positions=9))
    assert got["whole"] and len(got["open"]) == 9 and why(got) == [("KD99.US", "every place is taken")]
    free = go(orders[:8] + orders[9:], {s_: name(flat()) for s_ in syms}, capital=21000.0, through=DAYS[40], **dict(NO_LINES, positions=9))
    assert not free["whole"]                                                    # with a place free the missing prices matter


def test_p9_a_reverse_split_that_leaves_no_whole_share_is_paid_out():
    """ChatGPT P1-3: nineteen shares, 1 for 25."""
    at = DAYS[30]
    rows, ev = split_at(at, 0.04)
    got = go([order(qty=19)], {"KD1.US": name(rows, events=ev)}, through=DAYS[33])
    said = {r["event"]: r for r in got["rows"]}
    assert got["whole"] and got["open"] == [] and said["settled"]["amount"] == pytest.approx(0.76 * 2500) and said["settled"]["left"] == 0
    assert got["values"][DAYS[33].isoformat()] == pytest.approx(100000.0) and [r["event"] for r in got["rows"] if r["session"] > at.isoformat()] == ["close"] * 3
    rows, ev = split_at(at, 0.04)
    got = go([order(qty=60)], {"KD1.US": name(rows, events=ev)}, through=at)
    assert got["open"][0]["shares"] == 2 and {r["event"]: r for r in got["rows"]}["split"]["paid"] == pytest.approx(0.4 * 2500)


def test_p9_a_sale_with_slippage_is_exact_money():
    """ChatGPT P1-4: 89.08 less 0.2 % was 88.90183999999999, and the next share was refused for a part of a cent."""
    got = go([order(qty=1, limit=100.0, stop=92.0)], {"KD1.US": name(flat(d26=(89.08, 89.5, 88.5, 89.0)))}, capital=100.0, through=DAYS[26], fee_min=0.0, fee_per_share=0.0, slip=0.002, floor_pct=0.0)
    sold = [r for r in got["rows"] if r["event"] == "stopped"][0]
    assert sold["price"] == 88.90184 and got["cash"] == 88.90184



def test_p8_the_tariff_leaves_the_feasibility_arm_no_first_ticket_of_three_orders():
    """ChatGPT's ruling of 24 December: "F1's feasibility constraint belongs in three places before the freeze: the commit sheet, O1's
    registered feasibility assumptions, an executable regression test in the paper portfolio, with the reason visible in its results ...
    If F1 cannot admit a ticket under its registered assumptions, report infeasible under the tariff. Do not count that as evidence that
    its stock selection failed or succeeded." At the registered start (SAR 80,000 at 3.75) and F1's registered lines."""
    from scripts import paper_ledger as pl
    said = P.feasibility(80000 / 3.75, pl.F1, P.RULES)
    assert said == {"largest_first_ticket": 1493.33, "one_order_at_least": 2.2885, "purchase_and_two_sales_at_least": 6.8655, "bp_of_the_largest_ticket": 45.97,
                    "ceiling_bp": 35.0, "smallest_ticket_three_orders": 1961.58, "smallest_ticket_two_orders": 1307.72, "word": "infeasible under the tariff"}
    assert P.feasibility(40000.0, pl.F1, P.RULES)["word"] == "feasible" and P.feasibility(80000 / 3.75, P.LIMITS, P.RULES) == {"word": None}
    # ... and the portfolio says so of the largest ticket that F1 allows there: 14 shares at 101 are 1,414 of 1,493.33
    got = go([order(qty=14)], {"KD1.US": name(flat())}, capital=80000 / 3.75, through=E, **dict(pl.F1, fee_min=1.99, fee_per_share=0.0199))
    assert why(got) == [("KD1.US", "the commissions are too large for the ticket where its sale takes two orders: infeasible under the tariff")] and not got["open"]


# ---------------------------------------------------------------- P13: the review of 81057265
def test_p13_an_event_on_a_day_without_trading_is_told_on_its_own_date():
    """P1-2: a split of 2 for 1 on a verified halted session, and another name bought that session: it was told a session later."""
    day = DAYS[27]
    rows = [(d, *((100, 100.4, 99.6, 100, 0.5) if d < day else (50, 50.2, 49.8, 50, 1.0))) for d in DAYS[:60] if d != day]
    for listed in ({"dividends": {}, "splits": {day: 2.0}}, {"dividends": {day: [(Decimal("2"), "ordinary")]}, "splits": {}}):
        shut = name(rows, events=listed)._replace(halts={day})
        got = go([order(), order("KD2.US", day=day)], {"KD1.US": shut, "KD2.US": name(flat())})
        assert not got["whole"] and got["not_whole_from"] == day.isoformat() and got["rows"][-1]["why"] == "an event on a day without trading" and got["rows"][-1]["symbol"] == "KD1.US"
        assert events(got, "KD2.US") == []                                                # nothing was reserved beside a position that nobody can value
    quiet = name([r for r in flat() if r[0] != day])._replace(halts={day})
    got = go([order(), order("KD2.US", day=day)], {"KD1.US": quiet, "KD2.US": name(flat())})      # a halt by itself stops nothing
    assert got["whole"] and [e[0] for e in events(got, "KD2.US")] == ["reserved", "bought"]


@pytest.mark.parametrize("at,buys", [(20, False), (24, False), (25, False), (3, True)])
def test_p13_a_split_on_a_halted_day_leaves_the_volume_s_basis_unknown(at, buys):
    """... "the same for the liquidity lookback". On the last session before the order, or the order's own, a halted split changed no
    volume at all: the cap was of the old shares."""
    day = DAYS[at]
    rows = [(d, *((100, 100.4, 99.6, 100, 0.5) if d < day else (50, 50.2, 49.8, 50, 1.0))) for d in DAYS[:60] if d != day]
    shut = name(rows, events={"dividends": {}, "splits": {day: 2.0}})._replace(halts={day})
    if buys:
        assert P.liquid(shut, E, DAYS, dict(P.RULES, share_of_volume=1.0)) == 1000000
    else:
        with pytest.raises(xr.Unresolved, match="an event on a day without trading"):
            P.liquid(shut, E, DAYS, dict(P.RULES, share_of_volume=1.0))


@pytest.mark.parametrize("kind,word,whole", [("ordinary", "reserved", True), ("special", "turned_away", True), ("unknown", "unresolved", False)])
def test_p13_a_dividend_of_unknown_kind_decides_no_purchase(kind, word, whole):
    """P1-3: an ordinary dividend permits the purchase beside a position that is sold at this open, a special one refuses it. Of an
    unknown kind the purchase went through."""
    x = 29                                                                               # the rule says SELL at the close before it
    fall = {n: 100 - 1.4 * (n - 25) for n in range(26, 29)}
    def px(n):
        return fall.get(n, 100 if n < 26 else fall[28] - 1.0)
    rows = [(DAYS[n], px(n), px(n) * 1.001, px(n) * 0.999, px(n), 1 - 1.0 / fall[28] if n < x else 1.0) for n in range(60)]
    paid = {"dividends": {DAYS[x]: [(Decimal("1.0"), kind)]}, "splits": {}}
    names = {"KD1.US": name(rows, events=paid), "KD2.US": name(flat())}
    held = P.run("primary", [order(stop=80.0)], market(names), 100000.0, DAYS[28], dict(FREE, loss_all_pct=8.0))
    if not [r for r in held["rows"] if r["event"] == "to_sell" and r["why"] == "all"]:      # force the queued sale where the band of this tape does not give it
        real = P.Position.after_close

        def queued(self, day, keep):
            real(self, day, keep)
            if day == DAYS[28]:
                self.plan = "all"
        P.Position.after_close = queued
    try:
        both = [order(stop=80.0), order("KD2.US", day=DAYS[x])]
        got = go(both, names, through=DAYS[x], loss_all_pct=8.0)
        assert events(got, "KD2.US")[0][0] == word and got["whole"] is whole
        if kind == "unknown":
            assert "a dividend of unknown kind decides" in got["rows"][-1]["why"]
            free = go(both, names, through=DAYS[x])                                     # no line of the loss: the stop decides nothing, and the purchase stands
            assert free["whole"] and [e[0] for e in events(free, "KD2.US")] == ["reserved", "bought"]
            full = go(both, names, through=DAYS[x], loss_all_pct=8.0, positions=1)      # refused for another cause: the kind decides nothing
            assert full["whole"] and events(full, "KD2.US")[0][0] == "turned_away"
    finally:
        if "real" in locals():
            P.Position.after_close = real


def test_p13_what_the_tariff_refuses_asks_for_no_evidence():
    """P1-4: one share at 101 with a stop at 93 and no prices ended the arm as unresolved, though two commissions are 4.53 % of it."""
    from scripts import paper_ledger as pl
    fees = {"fee_min": 1.99, "fee_per_share": 0.0199}
    f1 = dict(pl.F1, **fees)
    got = go([order(qty=1, stop=93.0)], {}, capital=80000 / 3.75, through=E, **f1)
    assert got["whole"] and why(got) == [("KD1.US", "the commissions are too large for the ticket: infeasible under the tariff")]
    # the largest ticket that the lines allow is the one that is asked about: 50 shares are wanted, and 7 % of the start allows 14
    got = go([order(qty=50, stop=99.0)], {}, capital=80000 / 3.75, through=E, **f1)
    assert got["whole"] and why(got)[0][1].endswith("where its sale takes two orders: infeasible under the tariff")
    # a ticket that the tariff lets through still needs its evidence, and the final quantity is asked again
    got = go([order(qty=50, stop=99.0)], {}, capital=60000.0, through=E, **f1)
    assert not got["whole"] and got["rows"][-1]["why"] == "no prices for the name"
    thin = go([order(qty=50, stop=99.0)], {"KD1.US": name(flat(), volume=10.0)}, capital=60000.0, through=E, **f1)
    assert thin["whole"] and why(thin)[0][1].endswith("infeasible under the tariff")


def test_p13_the_burden_of_the_tariff_never_rises_with_the_shares():
    rules, last = dict(P.RULES), None
    for n in range(1, 1200):
        now = [f / n for f in P.round_trip_fees(n, rules)]
        assert last is None or (now[0] <= last[0] and now[1] <= last[1]), n
        last = now


def test_p13_a_split_is_of_whole_numbers():
    """P1-5: 1 for 3 on two shares at 100 paid a hair under 200 at the open of 300."""
    for new in range(1, 61):
        for old in (1, 2, 3, 7, 10, 25, 30, 49, 100, 999, 1000):
            a, b = P.parts(new / old)
            assert a * old == b * new, (new, old)
    assert P.parts(1.0335) == (2067, 2000) and P.parts(1259.0 / 1000.0) == (1259, 1000)
    assert P.after_split(2, 1 / 3, 300.0) == (0, Decimal(200)) and P.after_split(20, 1 / 3, 300.0) == (6, Decimal(200)) and P.after_split(3, 1 / 3, None) == (1, Decimal(0))
    day = DAYS[27]
    rows = [(d, *((100, 100.4, 99.6, 100, 3.0) if d < day else (300, 301.2, 298.8, 300, 1.0))) for d in DAYS[:60]]
    got = go([order(qty=2)], {"KD1.US": name(rows, events={"dividends": {}, "splits": {day: 1 / 3}})}, through=DAYS[30])
    paid = next(r for r in got["rows"] if r["event"] == "split")
    assert paid["paid"] == 200.0 and paid["shares"] == 0 and got["cash"] == 100000.0 and got["exact"][DAYS[30].isoformat()] == Decimal(100000)



# ---------------------------------------------------------------- P14: one position a security (1.0.1, the reviewer's case on ef1a6536)
SPELT = ("QQA-B.US", "QQA.B.US")


@pytest.mark.parametrize("first,then", [SPELT, SPELT[::-1]])
def test_p14_a_security_that_is_held_is_not_bought_again_under_another_spelling(first, then):
    """22 shares at 100 of 20,000, and on the next session 22 of the same security in other letters: it was 22 % where the line is 12 %."""
    names = {s: name(flat()) for s in (*SPELT, "QQAB.US")}
    lines = {"positions": 9, "name_pct": 12.0, "loss_pct": 1.5, "loss_all_pct": 8.0, "floor_pct": 10.0}
    got = go([order(first, 22), order(then, 22, day=DAYS[26]), order("QQAB.US", 22, day=DAYS[26], rank=2)], names, capital=20000.0, through=DAYS[27], **lines)
    assert [(e["symbol"], e["shares"]) for e in got["rows"] if e["event"] == "bought"] == [(first, 22), ("QQAB.US", 22)]      # another company of the same letters is another name
    away = [r for r in got["rows"] if r["event"] == "turned_away"]
    assert [(r["symbol"], r["session"], r["why"]) for r in away] == [(then, DAYS[26].isoformat(), "already held in this portfolio")]
    assert got["whole"] and [r["overnight"]["largest_pct"] for r in got["rows"] if r["event"] == "close"][-1] < 12


def test_p14_two_spellings_in_one_session_are_one_name_decided_twice():
    names = {s: name(flat()) for s in (*SPELT, "QQAB.US")}
    for first, then in (SPELT, SPELT[::-1]):
        with pytest.raises(ValueError, match="twice"):
            go([order(first), order(then, rank=2)], names)
        both = go([order(first), order("QQAB.US", rank=2)], names)
        assert [r["symbol"] for r in both["rows"] if r["event"] == "reserved"] == [first, "QQAB.US"]


def test_p14_what_was_sold_may_come_back_under_either_spelling():
    names = {s: name(flat(k26=(100, 100, 80, 85), k27=(85, 86, 84, 85), k28=(100, 101, 99, 100))) for s in SPELT}
    got = go([order(SPELT[0]), order(SPELT[1], day=DAYS[28])], names, through=DAYS[29])
    assert [(r["symbol"], r["event"]) for r in got["rows"] if r["event"] in ("bought", "stopped")] == [(SPELT[0], "bought"), (SPELT[0], "stopped"), (SPELT[1], "bought")]
    assert [r["symbol"] for r in got["rows"] if r["event"] == "bought"] == list(SPELT)      # the rows keep the letters of the decision
