"""exit_replay 1.0.0 - would the system have sold? Invented symbols (KD...).

R1 the order of a session: a decision of the last close at the open, the broker's stop in the session, the rule at the close
R2 the rule sees nothing of a later day, the first stop nothing of the entry day; dividends and splits at the broker
R3 what cannot be told is unresolved, never guessed: sessions, halts, states, events that the prices do not show
R4 pairs on the paper book's own prices, each comparison alone, SPY while open, parts, the later weeks sealed, no symbol
R5 the archive's rows, the registered rule and its code
P. a case of ChatGPT's review of 36349b71, Q. of 99dd497a, S. of a186f50b (all 22 Dec 2026), by its number
"""
import datetime as dt
import json
import sys
from decimal import Decimal
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "scripts")]

import exit_replay as x  # noqa: E402
from scripts import exit_plan as ep  # noqa: E402

D = dt.date
C = 0.003
REG = x.registry()
HOW = {"cost": C, "slip": 0.0, "keep": 1.0, "orders": "broker", "cancel": 0.03}                        # the plain way: the arithmetic by eye
NONE = {"dividends": {}, "splits": {}}
DAYS = [D(2026, 10, 1) + dt.timedelta(days=n) for n in range(120) if (D(2026, 10, 1) + dt.timedelta(days=n)).weekday() < 5]
ENTRY = DAYS[25]


@pytest.fixture(autouse=True)
def _live(monkeypatch):
    for n in list(__import__("os").environ):
        if n.startswith("TFB_EXIT_"):
            monkeypatch.delenv(n)


def knobs(**more):
    return dict(REG["rule"]["settings"], state_from=D.min, **more)


def flat(n=60, price=100.0, spread=1.0, start=0):
    """Quiet days: open = close = price, half the spread to each side; ATR = spread."""
    return [(d, price, price + spread / 2, price - spread / 2, price, 1.0) for d in DAYS[start: start + n]]


def put(rows, day, **kw):
    """The bar of `day` changed: open, high, low, close, f."""
    i = next(n for n, r in enumerate(rows) if r[0] == day)
    v = dict(zip(("open", "high", "low", "close", "f"), rows[i][1:]), **kw)
    rows[i] = (day, v["open"], max(v["high"], v["open"], v["close"]), min(v["low"], v["open"], v["close"]), v["close"], v["f"])
    return rows


def states(state="weak", rising=False, **days):
    out = {d: {"state": state, "rising": rising} for d in DAYS}
    out.update({D.fromisoformat(k[1:].replace("_", "-")): v for k, v in days.items()})
    return out


def go(rows, exit_day=DAYS[45], st=None, k=None, how=None, ev=NONE, halts=(), sessions=DAYS):
    return x.walk("KD1.US", [r for r in rows if r[0] not in halts], halts, ev, ENTRY, exit_day or rows[-1][0], exit_day is not None, sessions,
                  st or states(), k or knobs(), dict(HOW, **(how or {})))


def kept(rows, exit_day=DAYS[45], how=None, ev=NONE):
    return x.held(rows, ev, ENTRY, exit_day or rows[-1][0], exit_day is not None, dict(HOW, **(how or {})))


def net(factor):
    return factor * (1 - C) / (1 + C) - 1


# R1. Entry at 100, weak market, ATR 1: the first stop is 8 % under (the least the rule gives) = 92
def test_r1_a_quiet_share_is_held_and_sold_at_the_four_weeks_open():
    rows = put(flat(), DAYS[45], open=104.0, close=90.0, low=80.0)
    got = go(rows)
    assert got["sold"] is None and got["net"] == pytest.approx(net(1.04)) and got["sales"] == [(DAYS[45], 1.0, "open")]
    assert got["first_stop_pct"] == pytest.approx(8.0) and kept(rows) == pytest.approx(got["net"])
    assert kept(rows, exit_day=None) == pytest.approx(go(flat(), exit_day=None)["net"]) == pytest.approx(net(1.0))


def test_r1_the_brokers_stop_fills_in_the_session_or_at_an_open_under_it():
    dip = put(flat(), DAYS[30], low=91.0)                            # touched and back: the order has filled all the same
    got = go(dip)
    assert (got["sold"], got["sold_on"], got["days"]) == ("stop", DAYS[30], 5) and got["net"] == pytest.approx(net(0.92))
    gap = put(flat(), DAYS[30], open=85.0, low=84.0, close=99.0)
    assert go(gap)["net"] == pytest.approx(net(0.85))
    assert got["sales"] == [(DAYS[30], 1.0, "close")] and go(gap)["sales"] == [(DAYS[30], 1.0, "open")]          # P1-5: SPY beside it too
    first = put(flat(), ENTRY, low=90.0)                             # the day it was bought: after the fill
    assert go(first)["sold_on"] == ENTRY and go(first)["net"] == pytest.approx(net(0.92))
    assert kept(dip) == pytest.approx(net(1.0))


def test_r1_a_shock_pause_does_not_undo_a_stop_that_has_filled():
    """The state rule would hold a first stop in a falling shock; the order at the broker knows nothing of it."""
    rows = put(flat(), DAYS[30], low=91.0, close=91.5)
    shock = states("shock")
    held = ep.exit_levels("KD1.US", 100.0, ENTRY, rows[:31], {"state_now": shock[DAYS[30]], "state_entry": shock[DAYS[24]]}, {}, knobs(), DAYS[30])
    assert held["action"] == "HOLD" and held.get("state_pause")
    assert go(rows, st=shock)["sold"] == "stop"


def rising(to=130.0, step=2.0):
    """From the entry up by `step` a day until `to`, then flat there."""
    rows, p = flat(), 100.0
    for i in range(26, 60):
        q = min(to, p + step)
        rows[i] = (DAYS[i], p, max(p, q) + 0.5, min(p, q) - 0.5, q, 1.0)
        p = q
    return rows


def test_r1_a_raised_stop_works_from_the_next_open_and_never_falls(monkeypatch):
    seen, real = [], ep.exit_levels

    def spy_on(sym, entry, day0, bars, info, prev, k, today):
        res = real(sym, entry, day0, bars, info, prev, k, today)
        seen.append((today, info["broker_stop"], res["stop"], res["action"]))
        return res
    monkeypatch.setattr(ep, "exit_levels", spy_on)
    rows = rising()
    got = go(rows, st=states("calm"))                                # a calm market: no half is sold at the first target
    assert got["sold"] is None and not got["half"]
    works = [w for _d, w, _s, _a in seen]
    assert works == sorted(works) and works[0] == pytest.approx(90.0) and works[-1] > 100.0
    assert all(b[1] == pytest.approx(max(a[1], a[2])) for a, b in zip(seen, seen[1:]))        # set at a close, there the next day
    # the low of the very day a stop is raised is judged against the stop of the day before
    i = next(n for n, (_d, w, s, _a) in enumerate(seen) if s > w + 1.0)
    day, before, after, _a = seen[i]
    low = (before + after) / 2
    assert go(put(rising(), day, low=low), st=states("calm"))["sold_on"] != day


def test_r1_a_close_under_a_stop_just_raised_is_sold_at_the_next_open():
    """A fall from the high that ends the day above the working stop and under the new one: the rule sells at the next open."""
    rows = rising(to=130.0)
    i = 44
    rows[i] = (DAYS[i], 130.0, 130.5, 126.9, 127.0, 1.0)
    calls = []
    real = ep.exit_levels

    def rule(*a, **k):
        res = dict(real(*a, **k))
        if a[7] == DAYS[i]:
            res.update(action="SELL", stop=127.5)
        calls.append(res["action"])
        return res
    ep.exit_levels, keep = rule, ep.exit_levels
    try:
        rows[i + 1] = (DAYS[i + 1], 126.0, 140.0, 125.8, 139.0, 1.0)
        got = go(rows, exit_day=DAYS[50], st=states("calm"))
    finally:
        ep.exit_levels = keep
    assert (got["sold"], got["sold_on"]) == ("close", DAYS[i + 1]) and got["net"] == pytest.approx(net(1.26))


def test_r1_half_is_sold_once_at_the_open_after_the_first_target():
    rows = rising(to=110.0)                                          # +8 is the first target (1R): reached at a close
    got = go(rows)                                                   # a weak market: the half is sold
    day = next(r[0] for r in rows if r[0] > ENTRY and r[4] >= 108.0)
    nxt = rows[[r[0] for r in rows].index(day) + 1]
    assert got["half"] and got["sold"] is None
    assert got["net"] == pytest.approx(net((nxt[1] + 110.0) / 200.0))
    assert not go(rows, st=states("calm"))["half"]


# R2
def test_r2_nothing_of_a_later_day_changes_an_earlier_one():
    rows = put(rising(), DAYS[40], low=60.0, close=61.0)
    whole = go(rows, exit_day=None, st=states("calm"))
    assert whole["sold_on"] == DAYS[40]
    for n in range(41, 60):                                          # the days after the sale, in any shape
        rows[n] = (DAYS[n], 500.0, 900.0, 1.0, 2.0, 1.0)
    again = go(rows, exit_day=None, st=states("calm"))
    assert again == whole
    cut = go(rows[:41], exit_day=None, st=states("calm"))
    assert cut["sold_on"] == DAYS[40] and cut["net"] == whole["net"]


def test_r2_the_first_stop_knows_nothing_of_the_entry_day():
    """A wild first day: its own range must not have placed the order that was working in it."""
    calm = go(flat())["first_stop_pct"]
    wild = put(flat(), ENTRY, high=160.0, low=92.5)
    got = go(wild)
    assert got["first_stop_pct"] == calm and got["sold_on"] != ENTRY
    before = put(flat(), DAYS[24], high=130.0, low=88.0)              # the day before it is known, and widens it
    assert go(before)["first_stop_pct"] > calm


def paying(share, day=DAYS[30], kind="ordinary"):
    """`share` of the price paid on `day`: (the prices fall by it, the adjusted ones do not; the provider's list)."""
    k = 1.0 - share
    rows = [(d, *((v * k if d >= day else v) for v in (o, h, l, c)), 1.0 if d >= day else k) for d, o, h, l, c, _f in flat()]
    return rows, {"dividends": {day: [(Decimal(repr(round(100.0 * share, 8))), kind)]}, "splits": {}}


def splitting(ratio, day=DAYS[30]):
    """`ratio` new shares for one old."""
    rows = [(d, *((v / ratio if d >= day else v) for v in (o, h, l, c)), 1.0 if d >= day else 1.0 / ratio) for d, o, h, l, c, _f in flat()]
    return rows, {"dividends": {}, "splits": {day: ratio}}


def seen(monkeypatch):
    """What the rule is given on every day."""
    got, real = {}, ep.exit_levels
    monkeypatch.setattr(ep, "exit_levels", lambda sym, entry, day0, bars, info, prev, k, today: got.update({today: bars}) or real(sym, entry, day0, bars, info, prev, k, today))
    return got


def test_r2_an_ordinary_dividend_is_cash_and_moves_no_order_at_the_broker(monkeypatch):
    """2 dollars on day 30: 100 -> 98. The order stays at 92 as traded; the holder of the day before is paid."""
    rows, ev = paying(0.02)
    held = go(rows, ev=ev)
    assert held["sold"] is None and held["net"] == pytest.approx((98 * (1 - C) + 2) / (100 * (1 + C)) - 1) == pytest.approx(kept(rows, ev=ev))
    touched = put(list(rows), DAYS[30], low=91.9)
    got = go(touched, ev=ev)
    assert got["sold_on"] == DAYS[30] and got["net"] == pytest.approx((92 * (1 - C) + 2) / (100 * (1 + C)) - 1) and got["cancelled"] == {}
    assert go(touched, ev=ev, how={"orders": "rebased"})["sold"] is None        # 92 x 0.98 = 90.16 before the open
    other = go(put(list(rows), DAYS[30], low=90.0), ev=ev, how={"orders": "rebased"})
    assert other["net"] == pytest.approx((90.16 * (1 - C) + 2) / (100 * (1 + C)) - 1)
    bars = seen(monkeypatch)
    go(rows, ev=ev, how={"keep": 0.7})
    assert bars[DAYS[29]][-1][4] == 100.0 and bars[DAYS[29]][0][5] == 1.0                   # known that evening: no dividend yet
    # as exit_plan.net_of_tax gives them: the step is 1 - 0.7 x 2 / 100
    assert bars[DAYS[30]][-1][4] == 98.0 and bars[DAYS[30]][0][4] == pytest.approx(98.6)
    live, _tax = ep.net_of_tax([(d, *(v * f for v in (o, h, lo, c)), f) for d, o, h, lo, c, f in rows[5:31]], {DAYS[30]: 0.7}, ENTRY)
    assert [b[1:] for b in bars[DAYS[30]]] == [pytest.approx(b[1:]) for b in live]


def test_p_a_split_or_a_dividend_at_the_entry_gives_the_bars_before_it_the_new_basis(monkeypatch):
    """4 for 1 on the day it was bought: the ATR of the old shares, 1 dollar, is a quarter of a dollar now: 8 %, not 12 %."""
    rows, ev = splitting(4.0, day=ENTRY)
    got = go(rows, ev=ev)
    assert got["first_stop_pct"] == pytest.approx(8.0) and got["cancelled"] == {} and got["net"] == pytest.approx(net(1.0))
    wild = [(d, *(v / 4 if d >= ENTRY else v for v in (o, h, l, c)), 1.0 if d >= ENTRY else 0.25) for d, o, h, l, c, _f in flat(spread=3.0)]
    assert go(wild, ev=ev)["first_stop_pct"] == pytest.approx(go(flat(spread=3.0))["first_stop_pct"]) == pytest.approx(9.0)
    bars = seen(monkeypatch)
    go(*paying(0.02, day=ENTRY)[:1], ev=paying(0.02, day=ENTRY)[1], how={"keep": 0.7})
    assert bars[ENTRY][0][4] == pytest.approx(98.0)                                         # paid to somebody else: in full


@pytest.mark.parametrize("case,kind", [
    (paying(0.04), "above"), (paying(0.04, kind="unknown"), "above"), (paying(0.002, kind="special"), "special"),
    (paying(0.22, kind="special"), "special"), (splitting(4.0), "split"), (splitting(0.1), "split")])
def test_r2_what_cancels_an_order_leaves_that_session_without_one(case, kind):
    rows, ev = case
    fell = rows[30][1] / 100.0
    lone = put(list(rows), DAYS[30], low=80.0 * fell)                 # deep under the stop, with no order there
    got = go(lone, ev=ev)
    assert got["sold"] is None and got["cancelled"] == {kind: 1} and got["net"] == pytest.approx(kept(rows, ev=ev))
    assert go(lone, ev=ev, how={"orders": "rebased"})["sold_on"] == DAYS[30]
    after = put(list(rows), DAYS[31], low=80.0 * fell)                # the rule's stop on the new basis works from the next open
    assert go(after, ev=ev)["sold_on"] == DAYS[31]
    if kind == "split":
        assert go(after, ev=ev)["net"] == pytest.approx(net(0.92))


def two(close=100.0, step=1.0, then=None):
    """Two days, the adjusted close stepping by `step` between them."""
    return (DAYS[0], close, close, close, close, step), (DAYS[1], *(4 * [then or close]), 1.0)


def came(rows, paid=None, split=None, day=DAYS[1]):
    ev = {"dividends": {day: [(None if a is None else Decimal(str(a)), kind) for a, kind in paid]} if paid else {}, "splits": {day: split} if split else {}}
    return x.happened(*rows, ev, 0.03)


def test_r2_exactly_three_per_cent_is_not_above_it():
    for close, cash in ((30.0, "0.9"), (41.0, "1.23"), (87.0, "2.61"), (100.0, "3")):            # 0.03 x the close, in floating numbers
        assert came(two(close, 0.97), [(cash, "ordinary")]).kind == "ordinary"
    assert came(two(10.0, 0.97), [(0.1, "ordinary"), (0.2, "ordinary")]).kind == "ordinary"          # P1-6: 0.1 + 0.2 is 0.3
    assert came(two(10.0, 0.9699), [(0.1, "ordinary"), (0.201, "ordinary")]).kind == "above"
    assert go(*paying(0.03)[:1], ev=paying(0.03)[1])["cancelled"] == {}
    assert go(*paying(0.0301)[:1], ev=paying(0.0301)[1])["cancelled"] == {"above": 1}


def test_r2_who_held_at_the_close_before_is_paid_and_nobody_else():
    """The half sold at the ex-date's open still has the dividend; a position sold the day before has none; the exit day pays too."""
    rows = rising(to=110.0)
    n = next(q for q, r in enumerate(rows) if r[0] > ENTRY and r[4] >= 108.0) + 1
    ex = rows[n][0]
    k = 1.0 - 1.0 / rows[n - 1][4]                                    # one dollar
    paid = [(d, *((v * k if d >= ex else v) for v in (o, h, l, c)), 1.0 if d >= ex else k) for d, o, h, l, c, _f in rows]
    got = go(paid, ev={"dividends": {ex: [(Decimal("1.0"), "ordinary")]}, "splits": {}}, how={"keep": 0.7})
    assert got["half"] and got["net"] == pytest.approx(((0.5 * paid[n][1] + 0.5 * paid[45][1]) * (1 - C) + 0.7) / (100 * (1 + C)) - 1)
    gone = put(flat(), DAYS[29], low=91.0)
    later = [(*r[:5], 1.0 if r[0] >= DAYS[30] else 0.98) if r[0] < DAYS[30] else (r[0], *(v * 0.98 for v in r[1:5]), 1.0) for r in gone]
    assert go(later, ev=paying(0.02)[1])["net"] == pytest.approx(net(0.92))
    rows, ev = paying(0.02, day=DAYS[45])
    assert go(rows, ev=ev)["net"] == pytest.approx((98 * (1 - C) + 2) / (100 * (1 + C)) - 1)


def test_r2_the_tax_is_kept_of_a_dividend_and_never_of_a_split():
    rows, ev = paying(0.02)
    assert go(rows, ev=ev, how={"keep": 0.7})["net"] == pytest.approx((98 * (1 - C) + 1.4) / (100 * (1 + C)) - 1)
    for ratio in (4.0, 0.1):
        rows, ev = splitting(ratio)
        assert go(rows, ev=ev, how={"keep": 0.7})["net"] == pytest.approx(net(1.0))


def test_r1_a_stop_loses_the_slippage_and_a_sale_at_the_open_does_not():
    dip, gap = put(flat(), DAYS[30], low=91.0), put(flat(), DAYS[30], open=85.0, low=84.0)
    assert go(dip, how={"slip": 0.005})["net"] == pytest.approx(net(0.92 * 0.995))
    assert go(gap, how={"slip": 0.005})["net"] == pytest.approx(net(0.85 * 0.995))
    assert go(rising(to=110.0), how={"slip": 0.005}) == go(rising(to=110.0))


def test_r1_a_half_sale_comes_before_the_stop_when_the_next_open_gaps_under_it():
    rows = rising(to=110.0)
    n = next(q for q, r in enumerate(rows) if r[0] > ENTRY and r[4] >= 108.0) + 1
    rows[n] = (rows[n][0], 80.0, 81.0, 79.0, 80.0, 1.0)
    got = go(rows)
    assert got["half"] and got["sold"] == "stop" and got["sold_on"] == rows[n][0] and got["net"] == pytest.approx(net(0.80))
    slip = go(rows, how={"slip": 0.01})                               # only the half the stop sold pays it
    assert slip["net"] == pytest.approx(net(0.80 * (0.5 + 0.5 * 0.99)))


# R3
def listed(**more):
    return {**NONE, **more}


@pytest.mark.parametrize("why,kw", [
    ("no bar at the entry", {"rows": [r for r in flat() if r[0] != ENTRY]}),
    ("no bar at the end", {"rows": [r for r in flat() if r[0] != DAYS[45]]}),
    ("too few days before the entry", {"rows": flat()[6:]}),
    ("a session without a bar", {"rows": [r for r in put(flat(), DAYS[30], low=91.0) if r[0] != DAYS[30]]}),              # P1-1: the stop's own day
    ("a session without a bar", {"rows": [r for r in flat() if r[0] != DAYS[12]]}),                                       # one that the first stop needs
    ("a bar outside the exchange's sessions", {"rows": flat(), "sessions": [d for d in DAYS if d != DAYS[33]]}),
    ("a bar outside the exchange's sessions", {"rows": flat(), "sessions": [d for d in DAYS if d != DAYS[5]]}),
    ("no market state for the session before the entry", {"rows": flat(), "st": {d: v for d, v in states().items() if d >= ENTRY}}),
    ("no market state for the session before the entry", {"rows": flat(), "st": {d: v for d, v in states().items() if d != DAYS[24]}}),
    ("no market state on a day held", {"rows": flat(), "st": {d: v for d, v in states().items() if d != DAYS[33]}}),
    ("a step in the prices without a listed cause", {"rows": paying(0.02)[0]}),
    ("a step in the prices without a listed cause", {"rows": paying(0.02, day=DAYS[15])[0]}),                             # before the entry too
    ("a dividend of unknown kind", {"rows": paying(0.02)[0], "ev": paying(0.02, kind="unknown")[1]}),
    ("a dividend that the prices do not show", {"rows": flat(), "ev": listed(dividends={DAYS[30]: [(Decimal(2), "ordinary")]})}),
    ("a dividend that the prices do not show", {"rows": flat(), "ev": listed(dividends={DAYS[30]: [(Decimal("0.004"), "special")]})}),       # P1-6
    ("a dividend without an amount in dollars", {"rows": paying(0.02)[0], "ev": listed(dividends={DAYS[30]: [(None, "ordinary")]})}),
    ("a split that the prices do not show", {"rows": flat(), "ev": listed(splits={DAYS[30]: 2.0})}),
    ("a split that the prices do not show", {"rows": flat(), "ev": listed(splits={DAYS[30]: 1.005})}),
    ("a split that cannot be read", {"rows": splitting(4.0)[0], "ev": listed(splits={DAYS[30]: None})}),                  # Q5: two 2 for 1 are not a 4 for 1
    ("two events at one open", {"rows": flat(), "ev": listed(splits={DAYS[30]: 2.0}, dividends={DAYS[30]: [(Decimal(2), "ordinary")]})}),
])
def test_r3_what_cannot_be_told_is_unresolved(why, kw):
    kw = dict(kw)
    with pytest.raises(x.Unresolved) as e:
        go(kw.pop("rows"), **kw)
    assert str(e.value) == why


def test_r3_a_day_without_trading_fills_nothing_and_changes_nothing():
    """P1-2: the source has a bar with a low under the stop on a day that another evidence shows without trading."""
    rows = put(flat(), DAYS[30], low=91.0)
    assert go(rows)["sold_on"] == DAYS[30]
    quiet = go(rows, halts={DAYS[30]})
    assert quiet["sold"] is None and quiet["net"] == pytest.approx(net(1.0))
    later = put(rows, DAYS[31], open=85.0, low=84.0)                                       # the first trade after it is under the stop
    assert go(later, halts={DAYS[30]})["sales"] == [(DAYS[31], 1.0, "open")] and go(later, halts={DAYS[30]})["net"] == pytest.approx(net(0.85))
    assert go(flat(), halts={DAYS[12]})["net"] == pytest.approx(net(1.0))                  # twenty traded days are left before the entry
    with pytest.raises(x.Unresolved, match="too few days"):
        go(flat(), halts=set(DAYS[10:16]))
    paid, ev = paying(0.02)
    with pytest.raises(x.Unresolved, match="an event on a day without trading"):
        go(paid, ev=ev, halts={DAYS[30]})
    assert kept([r for r in paid if r[0] != DAYS[30]], ev=ev) == pytest.approx(kept(paid, ev=ev))          # who holds is paid all the same
    paid, ev = paying(0.02, day=DAYS[44])                                                  # Q3: the day before the scheduled end
    with pytest.raises(x.Unresolved, match="an event on a day without trading"):
        go(paid, ev=ev, halts={DAYS[44]})


def test_q1_nothing_that_comes_later_changes_a_sale():
    """A cent on day 34 turned the target of 108, met to the hair on day 29, into 107.99999999999999."""
    rows = rising(to=108.0)
    rows = put(rows, DAYS[31], low=60.0)                                                   # sold out on day 31
    base = go(rows)
    assert base["half"] and base["sold_on"] == DAYS[31]
    for ev in (paying(0.0001, day=DAYS[34])[1], paying(0.02, day=DAYS[40], kind="unknown")[1], {"dividends": {}, "splits": {DAYS[33]: None}}):
        assert go(rows, ev=ev) == base                                                    # shown by the prices or not
    assert go([r for r in rows if r[0] not in (DAYS[33], DAYS[36])], sessions=DAYS) == base
    assert go(rows, st={d: v for d, v in states().items() if d <= DAYS[30]}) == base
    assert go([r for r in rows if r[0] != DAYS[45]], sessions=DAYS) == base                # not even the end itself


def test_s1_each_comparison_needs_its_own_fields_only():
    def ask(rows, *gone, **more):
        bare = [{**r, **{k: None for d, *ks in gone if r["date"] == d.isoformat() for k in ks}} for r in raw(rows, "KD1.US")]
        have = {("deep", "KD1.US"): bare, ("deep", "SPY.US"): raw(spy_rows(), "SPY.US")}
        return x.compare(rec(rows, **more), have, {"KD1.US": NONE, "SPY.US": NONE}, DAYS, states(), knobs(), x.ways(REG), {})
    rows = put(put(flat(), DAYS[45], open=104.0), DAYS[30], low=91.0)
    base = ask(rows)
    assert base["why"] == {} and base["sold"] == "stop"
    assert ask(rows, (DAYS[45], "high", "low")) == base                                    # the exit is at that open
    assert ask(rows, (DAYS[45], "open", "high", "low"))["rules"] == base["rules"]           # the open of that day too, once it is sold
    calm = put(flat(), DAYS[45], open=104.0)
    gone = ask(calm, (DAYS[45], "open"))                                                   # still held: neither can be told, and the run goes on
    assert gone["why"]["held"] == gone["why"]["rules"] == "no open on a day of a purchase or a sale"
    assert ask(calm, (DAYS[45], "high", "low"))["rules"] == ask(calm)["held"] == pytest.approx(net(1.04))
    # a day in between without a low, or without an open: held is known, the rules are not
    for ks in (("low",), ("open",), ("open", "high", "low")):
        got = ask(calm, (DAYS[33], *ks))
        assert got["held"] == pytest.approx(net(1.04)) and got["why"]["rules"] == "a session without a bar"
    still = ask(calm, (DAYS[44], "high", "low"), end=DAYS[44], closed=False)               # an open holding: the low of its last day matters
    assert still["held"] == pytest.approx(net(1.0)) and still["why"]["rules"] == "a session without a bar"
    assert ask(calm, (DAYS[12], "low"))["why"]["rules"] == "a session without a bar"        # one that the first stop needs


def test_t_a_sale_decided_at_a_close_needs_the_next_open_alone(monkeypatch):
    """Of the review of 0b362104: the rule sells at the close of day 33; of day 34 the open is known and the range is not."""
    real = ep.exit_levels
    monkeypatch.setattr(ep, "exit_levels", lambda *a, **k: {**real(*a, **k), **({"action": "SELL"} if a[7] == DAYS[33] else {})})
    rows = put(flat(), DAYS[34], open=97.0)
    whole = go(rows)
    assert whole["sales"] == [(DAYS[34], 1.0, "open")] and whole["net"] == pytest.approx(net(0.97))
    assert go([(*r[:2], None, None, *r[4:]) if r[0] == DAYS[34] else r for r in rows]) == whole
    with pytest.raises(x.Unresolved, match="no open"):
        go([(r[0], None, None, None, *r[4:]) if r[0] == DAYS[34] else r for r in rows])


def test_s2_an_event_that_cannot_be_read_stays_on_its_day():
    """A split of day 49 without its terms took the whole list, and with it a sale of day 30."""
    rows = put(flat(), DAYS[30], low=91.0)
    ev = x.events_of([{"date": DAYS[48].isoformat()}], [{"date": DAYS[49].isoformat()}], REG)
    assert ev == {"dividends": {DAYS[48]: [(None, "unknown")]}, "splits": {DAYS[49]: None}} and go(rows, ev=ev) == go(rows)


def test_q4_the_state_is_that_of_the_session_before_and_of_no_other_day():
    odd = states()
    entry = next(d for d in DAYS[21:30] if d.weekday() == 0)
    odd[entry - dt.timedelta(days=1)] = {"state": "calm", "rising": False}                 # a Sunday
    args = (flat(), (), NONE, entry, DAYS[45], True, DAYS)
    assert x.walk("KD1.US", *args, odd, knobs(), HOW)["first_stop_pct"] == x.walk("KD1.US", *args, states(), knobs(), HOW)["first_stop_pct"] == pytest.approx(8.0)


def test_r3_an_unknown_kind_does_not_matter_where_no_order_works():
    rows, ev = paying(0.02, kind="unknown")
    assert kept(rows, ev=ev) == kept(*paying(0.02)[:1], ev=paying(0.02)[1])        # held: no order at all
    on_exit = paying(0.02, day=DAYS[45], kind="unknown")
    assert go(on_exit[0], ev=on_exit[1])["sold"] is None                                                  # sold at that open
    before = [r if r[0] != DAYS[29] else (r[0], r[1], r[2], 91.0, r[4], r[5]) for r in rows]
    assert go(before, ev=ev)["sold_on"] == DAYS[29]                                                       # already gone


def test_r3_the_rounding_of_adjusted_closes_is_no_event_and_moves_nothing():
    """P1-4: a later, unrelated dividend multiplies every adjusted close and rounds it again. The rule reads the same bars."""
    for div in (1, 50):
        base = [(d, *(v / div for v in (o, h, l, c)), 1.0) for d, o, h, l, c, _f in rising(to=110.0)]
        again = [(*r[:5], round(r[4] * 0.97268, 4) / r[4]) for r in base]
        assert go(again) == go(base) and go(base)["half"] and kept(again) == kept(base)
    # exactly at the first target: a hair of rounding must not decide whether the half is sold
    rows = rising(to=108.0)
    assert go([(*r[:5], round(r[4] * 0.97268, 4) / r[4]) for r in rows]) == go(rows)


def test_r3_an_event_counts_when_the_prices_show_it():
    assert came(two(48.11, 47.43 / 48.11), [(0.69313, "ordinary")]).cash == 0.69313             # the provider adjusted for 0.68: within 2 %
    e = came(two(100.0, 0.25, 25.0), split=4.0)
    assert (e.ratio, e.kind, e.gross) == (4.0, "split", 0.25)
    for paid, step, why in (([(100, "special")], 1e-9, "do not show"), ([(0.004, "special")], 1.0, "do not show"), ([(2, "ordinary")], 0.9, "do not show"), ([(0.0001, "special")], 0.999999, "do not show"),
                            ([(None, "ordinary")], 0.98, "in dollars"),
                            ([(0.0005, "special")], 1.0, "do not show"), (None, 0.9999, "without a listed cause")):
        with pytest.raises(x.Unresolved, match=why):
            came(two(100.0, step), paid)
    # S3: adjusted closes of 9.9999 and 10 are two roundings of one number, and no dividend of 0.0005
    ev = {"dividends": {DAYS[1]: [(Decimal("0.0005"), "special")]}, "splits": {}}
    with pytest.raises(x.Unresolved, match="do not show"):
        x.happened((DAYS[0], 10.0, 10.0, 10.0, 10.0, 0.99999), (DAYS[1], 10.0, 10.0, 10.0, 10.0, 1.0), ev, 0.03)
    with pytest.raises(x.Unresolved, match="two events"):
        x.happened(two(100.0, 0.96)[0], (DAYS[3], *(4 * [100.0]), 1.0), {"dividends": {DAYS[1]: [(Decimal(2), "ordinary")], DAYS[2]: [(Decimal(2), "ordinary")]}, "splits": {}}, 0.03)


def test_r3_the_providers_lists():
    usd = {"currency": "USD"}
    got = x.events_of([{"date": "2026-11-03", "unadjustedValue": 0.5, "period": "Quarterly", **usd}, {"date": "2026-11-03", "unadjustedValue": "3", "period": "Special", **usd},
                       {"date": "2026-11-05", "unadjustedValue": 0, "period": "Other", **usd}, {"date": "2026-11-06", "unadjustedValue": 0.1, "period": None, **usd},
                       {"date": "2026-11-10", "unadjustedValue": 0.5, "period": "Semiannual", "currency": "CAD"}, {"date": "2026-11-11", "unadjustedValue": 0.5, "period": "Annual"},
                       {"date": "2026-11-12", "unadjustedValue": "x", "period": "Annual", **usd}, {"date": "2026-11-13", "unadjustedValue": "NaN", "period": "Annual", **usd}],
                      [{"date": "2026-11-09", "split": "4.000000/1.000000"}, *({"date": "2026-11-16", "split": "2/1"} for _n in (1, 2)), {"date": "2026-11-17", "split": "NaN/1"},
                       {"date": "2026-11-18", "split": "0/1"}, {"date": "2026-11-19", "split": "2"}], REG)
    none = {D(2026, 11, n): [(None, "ordinary")] for n in (10, 11, 12, 13)}                  # P1-6: another currency, or none, is no dollar
    assert got == {"dividends": {D(2026, 11, 3): [(Decimal("0.5"), "ordinary"), (Decimal(3), "special")], D(2026, 11, 5): [(None, "unknown")],
                                 D(2026, 11, 6): [(Decimal("0.1"), "unknown")], **none}, "splits": {D(2026, 11, 9): 4.0, **{D(2026, 11, n): None for n in (16, 17, 18, 19)}}}
    asked = []

    def get(path, q):
        asked.append((path, q["from"]))
        if "KD2" in path:
            raise RuntimeError("down")
        return {"error": "x"} if "KD3" in path else []
    assert x.lists_of(["KD1.US", "KD2.US", "KD3.US"], "2026-11-02", get, REG) == {"KD1.US": NONE}
    assert asked.count(("div/KD2.US", "2026-11-02")) == 2 and ("splits/KD1.US", "2026-11-02") in asked


def test_r3_rows_of_the_archive():
    good = {"date": "2026-10-01", "open": "10", "high": "11", "low": "9", "close": "10.5", "adj_close": "10.29", "volume": "5"}
    (row,) = x.rows_of([good])
    assert row[:5] == (D(2026, 10, 1), 10.0, 11.0, 9.0, 10.5) and row[5] == pytest.approx(0.98)
    for bad in ({"volume": "0"}, {"close": None}, {"adj_close": "0"}, {"date": "x"}, {"close": "nan"}, {"volume": "nan"}):
        assert x.rows_of([{**good, **bad}]) == []
    for bad in ({"low": "10.2"}, {"high": "10.1"}, {"high": "inf"}, {"low": None}):                         # a close, and no range to trust
        assert x.rows_of([{**good, **bad}])[0][1:5] == (10.0, None, None, 10.5)
    assert x.rows_of([{**good, "open": None}])[0][1:5] == (None, None, None, 10.5)
    assert len(x.rows_of([good, {**good, "date": "2026-10-02"}], {D(2026, 10, 1)})) == 1
    # Q5: opened at the stop with a low printed a cent higher: the open is a trade
    (row,) = x.rows_of([{**good, "open": 184.0, "high": 190.0, "low": 184.01, "close": 189.995}])
    assert row[3] == 184.0


# R4
def raw(rows, symbol, source="deep"):
    return [{"source": source, "symbol": symbol, "date": d.isoformat(), "open": o, "high": h, "low": l, "close": c, "adj_close": c * f,
             "volume": 9} for d, o, h, l, c, f in rows]


def spy_rows():
    return [(d, 200.0 - n, 201.0 - n, 198.0 - n, 199.5 - n, 1.0) for n, d in enumerate(DAYS)]


def rec(rows, end=DAYS[45], closed=True, symbol="KD1.US", week="2026-10-30", origin="replay", spy=None, **more):
    """A recommendation as the paper book measured it on these bars."""
    at, s = {r[0]: r for r in rows}, {r[0]: r for r in spy or spy_rows()}
    n = 1 if closed else 4
    gross = at[end][n] * at[end][5] / (at[ENTRY][1] * at[ENTRY][5]) - 1.0
    return {"episode_id": f"{symbol}-{week}", "symbol": symbol, "formation": week, "origin": origin, "entry": ENTRY.isoformat(), "exit": DAYS[45].isoformat(),
            "state": "closed" if closed else "open", "source": "deep", "entry_px": at[ENTRY][1], ("exit_px" if closed else "mark_px"): at[end][n],
            "marked_on": end.isoformat(), "gross": gross, "net": (1 + gross) * (1 - C) / (1 + C) - 1, "spy_source": "deep",
            "spy": s[end][n] * s[end][5] / (s[ENTRY][1] * s[ENTRY][5]) - 1.0, "flags": [], **more}


def pair(rows, ev=NONE, spy=None, spy_ev=NONE, st=None, now=None, other=(), r=None, spy_now=None, daily=None, **more):
    """now: the source's bars today, when they are not those that the book measured."""
    have = {("deep", "KD1.US"): raw(rows if now is None else now, "KD1.US"), ("research", "KD1.US"): list(other), ("deep", "SPY.US"): raw(spy_now or spy or spy_rows(), "SPY.US")}
    lists = {k: v for k, v in (("KD1.US", ev), ("SPY.US", spy_ev)) if v is not None}
    return x.compare(r or rec(rows, spy=spy, **more), have, lists, DAYS, st or states(), knobs(), x.ways(REG), daily or {})


def test_r4_a_pair_and_the_index_as_far_as_the_position_was_open():
    lost = put(flat(), DAYS[30], low=91.0, close=91.5)
    got = pair(lost)
    s = {r[0]: r for r in spy_rows()}
    first = s[ENTRY][1]
    assert got["why"] == {} and got["rules"] == pytest.approx(net(0.92 * 0.998)) and got["held"] == pytest.approx(net(1.0)) and got["sold"] == "stop"
    assert got["ways"] == {"stop slippage 0%": pytest.approx(net(0.92)), "stop slippage 0.5%": pytest.approx(net(0.92 * 0.995)),
                           "orders rebased": pytest.approx(got["rules"])}
    assert got["spy"] == pytest.approx(s[DAYS[45]][1] / first - 1) and got["spy_open"] == pytest.approx(s[DAYS[30]][4] / first - 1)
    gap = pair(put(flat(), DAYS[30], open=85.0, low=84.0))
    assert gap["spy_open"] == pytest.approx(s[DAYS[30]][1] / first - 1)                                  # P1-5: sold at the open, and so is the index
    half = rising(to=110.0)
    n = next(q for q, r in enumerate(half) if r[0] > ENTRY and r[4] >= 108.0) + 1
    part = pair(half)
    assert part["half"] and part["sold"] is None
    assert part["spy_open"] == pytest.approx((s[half[n][0]][1] + s[DAYS[45]][1]) / 2 / first - 1)        # half of the index sold with the half
    still = pair(lost, end=DAYS[40], closed=False)
    assert still["state"] == "open" and still["held"] == pytest.approx(net(1.0)) and still["spy"] == pytest.approx(s[DAYS[40]][4] / first - 1)


def test_r4_only_on_the_prices_that_the_paper_book_recorded():
    """P1-3: an entry of 100 corrected to 100.005 is within any tolerance of the return, and its stop is 92.0046, over a low of 92.004."""
    rows = put(flat(), DAYS[30], low=92.004)
    assert pair(rows)["sold"] is None
    every = lambda why: {q: why for q in ("held", "rules", "spy", "spy_open", *list(x.ways(REG))[1:])}  # noqa: E731
    not_same = every("not the prices that the paper book recorded")
    moved = put(list(rows), ENTRY, open=100.005)
    assert pair(rows, now=moved)["why"] == not_same and pair(rows, now=moved, end=DAYS[40], closed=False)["why"] == not_same
    assert pair(rows, now=put(list(rows), DAYS[40], close=100.005), end=DAYS[40], closed=False)["why"] == not_same
    assert pair(rows, now=put(list(rows), DAYS[45], open=100.005))["why"] == not_same and pair(rows, now=[])["why"] == not_same
    for flag in ("price_conflict", "outcome_withdrawn", "halt_contradicts", "out_deep", "doubt_deep"):
        assert pair(rows, flags=[flag])["why"] == every("a price that the paper book doubts")
    assert pair(rows, flags=["out_research", "carried", "source_conflict"])["why"] == {}
    assert pair(rows, r=rec(rows, state="exit_unpriced"))["why"] == every("without a price in the paper book")
    assert pair(rows, source="bulk")["why"] == every("priced in a source without the days before")
    assert pair(rows, ev=None)["why"] == every("no list of dividends and splits")


def test_r4_a_day_without_trading_is_taken_from_the_book_and_from_every_source():
    """P1-2."""
    rows = put(flat(), DAYS[30], low=91.0)
    assert pair(rows)["sold"] == "stop"
    empty = [{**raw(rows[30:31], "KD1.US", "research")[0], "volume": 0}]
    for more in ({"flags": [f"halt_day_stock_{DAYS[30]}"]}, {"other": empty}, {"daily": {"KD1.US": [DAYS[30].isoformat()]}}):
        got = pair(rows, **more)
        assert got["why"] == {} and got["sold"] is None and got["rules"] == got["held"]
    # Q2: a day before the entry that only the daily tables show without trading: its high is no part of the first stop
    odd = put(put(flat(), DAYS[20], high=155.0), DAYS[30], low=91.0)
    wide, right = pair(odd), pair(odd, daily={"KD1.US": [DAYS[20].isoformat()]})
    assert wide["sold"] is None and right["sold"] == "stop" and right["rules"] == pytest.approx(net(0.92 * 0.998))
    # SPY's own: no sale of it on such a day
    got = pair(rows, flags=[f"halt_day_spy_{DAYS[30]}"])
    assert got["why"] == {"spy_open": "no SPY bar"} and got["spy"] is not None and got["rules"] is not None


def test_r4_each_comparison_stands_alone():
    """P1-7: what SPY lacks, or another way of execution, takes nothing from the primary measure."""
    rows = put(flat(), DAYS[30], low=91.0)
    got = pair(rows, spy_ev=None)
    assert got["why"] == {"spy": "no list of SPY's dividends", "spy_open": "no list of SPY's dividends"} and got["rules"] is not None and got["held"] is not None
    assert pair(rows, r=rec(rows, spy_source="none", spy=spy_rows()) | {"spy": None})["why"]["spy"] == "no SPY in the paper book"
    assert pair(rows, r=rec(rows) | {"spy": 0.5})["why"]["spy"] == "not the SPY that the paper book recorded"
    short = [r for r in spy_rows() if r[0] != DAYS[30]]
    got = pair(rows, spy_now=short)
    assert got["why"] == {"spy_open": "no SPY bar"} and got["spy"] is not None
    # the rules cannot be told and the four weeks held can; one way fails, the others do not
    gap = [r for r in rows if r[0] != DAYS[33]]
    calm = pair(flat(), now=[r for r in flat() if r[0] != DAYS[33]])
    assert calm["held"] == pytest.approx(net(1.0)) and calm["rules"] is None and calm["spy"] is not None
    assert calm["why"] == {q: "a session without a bar" for q in ("rules", "spy_open", *list(x.ways(REG))[1:])} and pair(rows, now=gap)["rules"] == got["rules"]          # sold before the gap
    low = put(flat(), DAYS[29], low=91.91)                                                                # no stop is touched before day 30 ...
    paid, ev = paying(0.02, kind="unknown")
    paid = put(paid, DAYS[31], low=60.0)
    one = pair(paid, ev)
    assert one["why"] == {q: "a dividend of unknown kind" for q in ("rules", "spy_open", "stop slippage 0%", "stop slippage 0.5%")}
    assert one["ways"]["orders rebased"] is not None and one["held"] is not None and low[29][3] == 91.91          # ... the moved order needs no kind
    f = x.figures([one, pair(rows)], OTHERS)
    assert (f["n"], f["rules_held"]["n"], f["rules_held"]["missing"], f["held_spy"]["n"]) == (2, 1, 1, 2)
    assert (f["other_ways"]["orders rebased"]["n"], f["other_ways"]["stop slippage 0%"]["n"]) == (2, 1)
    # Q: no primary pair at all, and the other way still has its own
    alone = {**one, "formation": "2026-10-30"}
    rep = x.report([alone], [{"formation": "2026-10-30", "status": "final", "origin": "replay"}], "2026-12-21", REG)
    text = "\n".join(x.lines(rep, REG))
    assert "sold by the rules beside held: no pair" in text and "orders rebased" in text and "(1 pairs)" in text and "stop slippage 0% - (0 pairs)" in text


def test_r4_both_sides_pay_the_tax():
    rows, ev = paying(0.02)
    k = 0.99
    spy = [(r[0], *((v * k if r[0] >= DAYS[30] else v) for v in r[1:5]), 1.0 if r[0] >= DAYS[30] else k) for r in spy_rows()]
    was = spy[29][4]
    got = pair(rows, ev, spy, {"dividends": {DAYS[30]: [(Decimal(repr(was)) / 100, "unknown")]}, "splits": {}})
    assert got["held"] == pytest.approx((98 * (1 - C) + 1.4) / (100 * (1 + C)) - 1)
    assert got["spy"] == pytest.approx((spy[45][1] + 0.7 * was * 0.01) / spy[25][1] - 1)


WEEK = lambda w: (D(2026, 10, 30) + dt.timedelta(days=7 * w)).isoformat()  # noqa: E731


OTHERS = [n for n in x.ways(REG) if n != "primary"]


def pairs(weeks, held, rules, first=0, state="closed", **more):
    return [{"episode": f"e{w}", "formation": WEEK(first + w), "origin": "replay", "state": state, "why": {}, "held": held, "rules": rules, "spy": -0.01,
             "spy_open": -0.005, "sold": "stop" if rules != held else None, "half": False, "days": 4, "cancelled": {}, "ways": {"orders rebased": rules},
             **more} for w in range(weeks)]


def test_r4_figures_and_parts():
    f = x.figures(pairs(6, -0.10, -0.08, cancelled={"split": 1}) + pairs(4, 0.05, 0.05), ["orders rebased"])
    m = f["rules_held"]
    assert (f["n"], m["n"], m["better"], m["worse"]) == (10, 10, 6, 0) and f["orders_cancelled"] == {"split": 6}
    assert (m["mean"], m["beside"], m["gap"], m["median_gap"]) == tuple(pytest.approx(v) for v in (-0.028, -0.04, 0.012, 0.02))
    assert f["rules_spy"]["gap"] == pytest.approx(-0.018) and f["rules_spy_open"]["beside"] == pytest.approx(-0.005) and f["held_spy"]["gap"] == pytest.approx(-0.03)
    q = f["parts"]
    assert q["lost_when_held"] == {"n": 6, "sold": 6, "mean_held": pytest.approx(-0.10), "mean_rules": pytest.approx(-0.08), "median_days": 4}
    assert q["gained_when_held"]["sold"] == 0 and q["kept"]["n"] == 4 and q["close"]["n"] == 0 and q["close"]["mean_held"] is None
    assert f["other_ways"]["orders rebased"]["gap"] == pytest.approx(0.012) and x.figures([], OTHERS)["other_ways"] == {n: {"n": 0, "missing": 0} for n in OTHERS}


def test_r4_the_first_weeks_are_described_and_the_later_ones_are_sealed():
    """P1-8, P1-9: nothing here reads the confirmation; a week without a buy is not a week without evidence."""
    lost = dict.fromkeys(("held", "rules", "spy", "spy_open"))
    odd = [{**pairs(1, 0, 0)[0], **lost, "episode": "u", "state": "exit_unpriced", "why": {"held": "w", "rules": "w"}},
           {**pairs(1, 0, 0)[0], **lost, "episode": "b", "formation": WEEK(2), "state": "no_bars"},                      # S: its entry is not known: no holding
           {**pairs(1, 0, 0)[0], **lost, "episode": "n", "formation": WEEK(6), "state": "unfilled", "why": {"held": "x"}}, dict(pairs(1, 0, 0)[0], formation="2026-10-23")]
    weeks = [{"formation": WEEK(w), "status": "no_capture" if w == 3 else "final", "origin": "replay"} for w in range(20)]
    seen_ = [r for r in pairs(8, -0.10, -0.08) if r["formation"] not in (WEEK(2), WEEK(3), WEEK(6))]
    rep = x.report(seen_ + odd + pairs(6, 0.5, 0.7, first=9), weeks, "2027-02-01", REG)
    side = rep["exploratory"]
    assert (side["weeks"], side["weeks_by_status"], side["weeks_without_a_recommendation"], side["weeks_without_a_holding"]) == (8, {"final": 7, "no_capture": 1}, 0, 2)  # weeks 2 and 6
    assert (side["recommendations"], side["never_held"], side["holdings"], side["entry_not_known"], side["closed"]["n"]) == (8, 1, 6, 1, 5)
    assert side["states"] == {"closed": 5, "exit_unpriced": 1, "no_bars": 1}
    assert side["unresolved"] == {"held": {"w": 1}, "rules": {"w": 1}} and rep["before_the_sample"] == 1
    late = rep["sealed"]
    assert (late["recommendations"], late["states"], late["weeks"]) == (6, {"closed": 6}, 12) and "closed" not in late and "open" not in late
    text = "\n".join(x.lines(rep, REG))
    assert "of 5 that lost when held the rules sold 5: -10.00% became -8.00%" in text and "unresolved, held: w 1" in text
    assert "sold by the rules beside held: 5 pairs, -8.00% and -10.00%, the difference +2.00%; better 5, worse 0, the same 0" in text
    assert "sealed (counts only; the confirmation has not begun): 6 recommendations of 12 weeks" in text and "0 without one, 2 without a holding), 6 holdings, never one 1, entry not known 1" in text
    assert "70.00%" not in text + json.dumps(rep) and "0.7" not in json.dumps(late) and "0.5" not in json.dumps(late) and "KD" not in text + json.dumps(rep)


# R5
def days(a, b):
    return [d.isoformat() for d in DAYS if a <= d.isoformat() <= b]


def test_r5_only_what_the_paper_book_filled_and_priced_alike(monkeypatch):
    lost = put(flat(), DAYS[30], low=91.0, close=91.5)
    answer = raw(lost, "KD1.US") + raw(flat(price=50.0), "KD1.US", "research") + raw(spy_rows(), "SPY.US") + raw(flat(), "KD2.US", "research")
    asked, got = [], []

    def ask(sql):
        asked.append(sql)
        return answer

    def get(path, q):
        got.append((path, q["from"]))
        return []
    recs = [rec(lost), rec(flat(), end=DAYS[44], closed=False, symbol="KD2.US", source="research", week="2026-11-13"),
            rec(flat(), symbol="KD3.US", state="no_bars", source="none"), rec(flat(), symbol="KD4.US", source="bulk"),
            rec(lost, week="2026-11-06") | {"entry_px": 100.005}]
    weeks = [{"formation": f, "status": "final", "origin": "replay"} for f in ("2026-10-30", "2026-11-06", "2026-11-13")]
    rep = x.measure(recs, weeks, ask, get, "p", "d", states(), days, DAYS[59].isoformat(), REG, {})
    side = rep["exploratory"]
    assert side["closed"]["n"] == 3 and side["closed"]["rules_held"]["n"] == 1 and side["closed"]["rules_held"]["mean"] == pytest.approx(net(0.92 * 0.998))
    assert side["open"]["rules_held"]["n"] == 1 and side["open"]["rules_spy"]["n"] == 1
    assert side["unresolved"]["rules"] == {"without a price in the paper book": 1, "priced in a source without the days before": 1, "not the prices that the paper book recorded": 1}
    assert len(asked) == 1 and "'KD1.US', 'KD2.US', 'SPY.US'" in asked[0] and "KD4" not in asked[0]
    since = (ENTRY - dt.timedelta(days=60)).isoformat()                                         # events before the entry too: the first stop's basis
    assert sorted(got) == sorted((f"{k}/{s}.US", since) for k in ("div", "splits") for s in ("KD1", "KD2", "SPY")) and f"DATE '{since}'" in asked[0]
    empty = x.measure([], weeks, ask, get, "p", "d", states(), days, "2026-12-21", REG, {})
    assert empty["last_day"] == "2026-12-21" and len(asked) == 1 and len(got) == 6
    # the live switches do not change the test's rule: they are said
    monkeypatch.setenv("TFB_EXIT_MAX_PCT", "20")
    again = x.measure(recs, weeks, ask, get, "p", "d", states(), days, DAYS[59].isoformat(), REG, {})
    assert again["exploratory"] == rep["exploratory"] and set(again["live_rule_differs"]) - set(rep["live_rule_differs"]) == {"max_pct"}


def test_r5_the_rules_code_is_bound(monkeypatch):
    """P1-9: another code of the live rule stops the replay until it is registered again."""
    def atr(bars, end, n=14):
        return 1.0
    monkeypatch.setattr(ep, "atr", atr)
    with pytest.raises(RuntimeError, match="not the registered one"):
        x.measure([], [], None, None, "p", "d", states(), days, "2026-12-21", REG, {})


def test_r5_the_archive_is_asked_for_names_only():
    for bad in (["KD1"], ["KD1.US' --"], []):
        with pytest.raises(ValueError):
            x.sql_bars("p", "d", bad, "2026-10-01")
    with pytest.raises(ValueError):
        x.sql_bars("p", "d", ["KD1.US"], "2026-10-01' --")


def test_r5_the_command_says_counts_only_and_never_the_key(monkeypatch, tmp_path, capsys):
    import archive_symbol_deep as asd
    import paper_recommendations as pr
    lost = put(flat(), DAYS[30], low=91.0, close=91.5)
    book = {"recs": [rec(lost)], "weeks": [{"formation": "2026-10-30", "status": "final", "origin": "replay"}], "last_day": DAYS[59].isoformat(), "halts": {}}
    monkeypatch.setattr(pr, "_calendar", lambda now: (type("Cal", (), {"sessions": staticmethod(days)}),))

    def one_run(io, write, universe, *a):
        assert not write and not universe
        print("FORWARD TRIAL: mean net +29.22%")                                           # Q6: the ledger's own summary
        print("and more", file=sys.stderr)
        return book
    monkeypatch.setattr(pr, "one_run", one_run)
    monkeypatch.setattr(pr.Tables, "query", lambda self, sql: raw(lost, "KD1.US") + raw(spy_rows(), "SPY.US"))
    monkeypatch.setattr(ep, "read_states", lambda now, opener: {"ok": True, "by_day": states()})
    monkeypatch.setattr(asd, "eodhd_get", lambda path, q, token, opener: [])
    monkeypatch.setenv("EODHD_API_KEY", "not-a-key-1")
    out = tmp_path / "x.json"
    assert x.main(["--out", str(out)], session=object()) == 0
    said = "".join(capsys.readouterr())
    assert "29.22" not in said and "and more" not in said
    assert "four weeks over: 1 holdings" in said and "KD1" not in said + out.read_text()
    assert json.loads(out.read_text())["exploratory"]["closed"]["n"] == 1

    def broken(*a):
        raise RuntimeError("KD1.US with not-a-key-1")
    monkeypatch.setattr(pr, "one_run", broken)
    assert x.main(["--out", str(out)], session=object()) == 1
    said = capsys.readouterr().out
    assert "stopped: RuntimeError: <symbol> with ***" in said
    monkeypatch.delenv("EODHD_API_KEY")
    assert x.main(["--out", str(out)], session=object()) == 1 and "EODHD_API_KEY is missing" in capsys.readouterr().out
    monkeypatch.setenv("TFB_EXIT_REPLAY", "off")
    assert x.main([], session=None) == 0


def test_r5_the_registry_is_what_was_agreed(monkeypatch):
    ways = x.ways(REG)
    assert list(ways) == ["primary", "stop slippage 0%", "stop slippage 0.5%", "orders rebased"]
    assert ways["primary"] == {"cost": 0.003, "slip": 0.002, "keep": 0.70, "orders": "broker", "cancel": 0.03}
    rule = REG["rule"]
    # the live switches, as exit_plan.yml sets them where the owner has set none; the replay's job reads the very same lines
    yml = {n: (ROOT / ".github" / "workflows" / f"{n}.yml").read_text(encoding="utf-8") for n in ("exit_plan", "exit_replay")}
    line = __import__("re").compile(r"^ +(TFB_EXIT_[A-Z_]+): \$\{\{ vars\.\1 \|\| '([^']+)' \}\}$", __import__("re").M)
    one, two = ({m[0]: m[1] for m in line.findall(yml[n])} for n in ("exit_plan", "exit_replay"))
    assert len(two) == 19 and all(one[n] == v for n, v in two.items() if n != "TFB_EXIT_REPLAY")
    for n, v in two.items():
        monkeypatch.setenv(n, v)
    live = ep.knobs()
    assert x.rule_digest(rule["functions"]) == rule["functions_sha256"]                 # a change of the live rule is registered again, with ChatGPT
    source = "".join(__import__("inspect").getsource(getattr(ep, n)) for n in rule["functions"])
    used = set(__import__("re").findall(r"""\bk(?:\[|\.get\()"([a-z_0-9]+)\"""", source))
    assert used - {"state_from"} == set(rule["settings"]) and rule["set_for_the_test"] == ["offers"]          # every setting that the code reads
    assert {n: v for n, v in rule["settings"].items() if n != "offers"} == {n: live[n] for n in rule["settings"] if n != "offers"}
    assert (REG["sample"]["exploratory"]["first"], REG["sample"]["exploratory"]["last"]) == ("2026-10-30", "2026-12-24")
    c = REG["confirmation"]
    assert c["state"].startswith("not started") and (c["weeks"], c["checkpoint"], c["describe_after"]) == (52, 26, 12) and c["least"]["pairs"] == 30
    assert (c["intervals"]["level"], c["intervals"]["resamples"], c["intervals"]["blocks"]) == (0.95, 4000, [4, 8])
    text = (ROOT / "scripts" / "exit_replay.py").read_text(encoding="utf-8")
    assert not any(w in text for w in ("accepted\"", "verdict", "random"))               # no code for a reading in this version


def test_r5_the_workflow_reads_only_and_the_suite_runs_in_the_lean_lane():
    wf = (ROOT / ".github" / "workflows" / "exit_replay.yml").read_text(encoding="utf-8")
    assert "python scripts/exit_replay.py --out exit_replay.json" in wf and "contents: read" in wf and "persist-credentials: false" in wf
    assert "--write" not in wf and "vars.TFB_EXIT_REPLAY || 'on'" in wf and 'cron: "53 10 * * 6"' in wf
    pins = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("exit_replay", "1.0.0", "exit replay")' in pins and x.__version__ == "1.0.0"
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert ci.count("tests/test_exit_replay.py \\") == 1
    src = (ROOT / "scripts" / "exit_replay.py").read_text(encoding="utf-8")
    assert not any(w in src for w in ("INSERT", "MERGE ", "CREATE ", "asd.load", "io.load", "True, False, os.devnull"))
