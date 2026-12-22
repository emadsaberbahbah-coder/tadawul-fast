"""exit_replay 1.0.0 - would the system have sold? Invented symbols (KD...).

R1 the order of a session: a decision of the last close at the open, the broker's stop in the session, the rule at the close
R2 the rule sees nothing of a later day, the first stop nothing of the entry day; dividends and splits at the broker
R3 what cannot be told is unresolved, never guessed
R4 pairs, SPY while open, parts, blocks of weeks, the two samples apart and the second one sealed, no symbol in the figures
R5 the archive's rows, the paper book's own return, the registered rule
"""
import copy
import datetime as dt
import json
import sys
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
    return dict(ep.knobs(), **REG["rule"]["settings"], state_from=D.min, **more)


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


def go(rows, exit_day=DAYS[45], st=None, k=None, how=None, ev=NONE, **kw):
    return x.walk("KD1.US", rows, ev, ENTRY, exit_day, st or states(), k or knobs(), dict(HOW, **(how or {})), **kw)


def net(factor):
    return factor * (1 - C) / (1 + C) - 1


# R1. Entry at 100, weak market, ATR 1: the first stop is 8 % under (the least the rule gives) = 92
def test_r1_a_quiet_share_is_held_and_sold_at_the_four_weeks_open():
    rows = put(flat(), DAYS[45], open=104.0, close=90.0, low=80.0)
    got = go(rows)
    assert got["state"] == "closed" and got["sold"] is None and got["net"] == pytest.approx(net(1.04)) and got["last"] == DAYS[45]
    assert got["first_stop_pct"] == pytest.approx(8.0) and go(rows, sell=False)["net"] == got["net"]


def test_r1_the_brokers_stop_fills_in_the_session_or_at_an_open_under_it():
    dip = put(flat(), DAYS[30], low=91.0)                            # touched and back: the order has filled all the same
    got = go(dip)
    assert (got["sold"], got["sold_on"], got["days"]) == ("stop", DAYS[30], 5) and got["net"] == pytest.approx(net(0.92))
    gap = put(flat(), DAYS[30], open=85.0, low=84.0, close=99.0)
    assert go(gap)["net"] == pytest.approx(net(0.85))
    first = put(flat(), ENTRY, low=90.0)                             # the day it was bought: after the fill
    assert go(first)["sold_on"] == ENTRY and go(first)["net"] == pytest.approx(net(0.92))
    assert go(dip, sell=False)["net"] == pytest.approx(net(1.0))


def test_r1_a_shock_pause_does_not_undo_a_stop_that_has_filled():
    """The state rule would hold a first stop in a falling shock; the order at the broker knows nothing of it."""
    rows = put(flat(), DAYS[30], low=91.0, close=91.5)
    shock = states("shock")
    held = ep.exit_levels("KD1.US", 100.0, ENTRY, x.as_known(rows, 30), {"state_now": shock[DAYS[30]], "state_entry": shock[DAYS[24]]}, {}, knobs(), DAYS[30])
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
    rest = lambda w: {k: v for k, v in w.items() if k not in ("last", "gross")}  # noqa: E731 - those two are the whole window's
    assert rest(again) == rest(whole)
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
    return rows, {"dividends": {day: [(100.0 * share, kind)]}, "splits": {}}


def splitting(ratio, day=DAYS[30]):
    """`ratio` new shares for one old."""
    rows = [(d, *((v / ratio if d >= day else v) for v in (o, h, l, c)), 1.0 if d >= day else 1.0 / ratio) for d, o, h, l, c, _f in flat()]
    return rows, {"dividends": {}, "splits": {day: ratio}}


def test_r2_an_ordinary_dividend_is_cash_and_moves_no_order_at_the_broker():
    """2 dollars on day 30: 100 -> 98. The order stays at 92 as traded; the holder of the day before is paid."""
    rows, ev = paying(0.02)
    held = go(rows, ev=ev)
    assert held["sold"] is None and held["net"] == pytest.approx((98 * (1 - C) + 2) / (100 * (1 + C)) - 1)
    assert held["gross"] == pytest.approx(net(1.0))                  # the adjusted prices: what the paper book has
    touched = put(list(rows), DAYS[30], low=91.9)
    got = go(touched, ev=ev)
    assert got["sold_on"] == DAYS[30] and got["net"] == pytest.approx((92 * (1 - C) + 2) / (100 * (1 + C)) - 1) and got["cancelled"] == {}
    assert go(touched, ev=ev, how={"orders": "rebased"})["sold"] is None        # 92 x 0.98 = 90.16 before the open
    other = go(put(list(rows), DAYS[30], low=90.0), ev=ev, how={"orders": "rebased"})
    assert other["net"] == pytest.approx((90.16 * (1 - C) + 2) / (100 * (1 + C)) - 1)
    assert x.as_known(rows, 29)[-1][4] == 100.0 and x.as_known(rows, 29)[0][5] == 1.0          # known that evening: no dividend yet
    assert x.as_known(rows, 30)[-1][4] == 98.0 and x.as_known(rows, 30)[0][4] == pytest.approx(98.0)


@pytest.mark.parametrize("case,kind", [
    (paying(0.04), "above"), (paying(0.04, kind="unknown"), "above"), (paying(0.002, kind="special"), "special"),
    (paying(0.22, kind="special"), "special"), (splitting(4.0), "split"), (splitting(0.1), "split")])
def test_r2_what_cancels_an_order_leaves_that_session_without_one(case, kind):
    rows, ev = case
    fell = rows[30][1] / 100.0
    lone = put(list(rows), DAYS[30], low=80.0 * fell)                 # deep under the stop, with no order there
    got = go(lone, ev=ev)
    assert got["sold"] is None and got["cancelled"] == {kind: 1} and got["net"] == pytest.approx(go(rows, ev=ev, sell=False)["net"])
    assert go(lone, ev=ev, how={"orders": "rebased"})["sold_on"] == DAYS[30]
    after = put(list(rows), DAYS[31], low=80.0 * fell)                # the rule's stop on the new basis works from the next open
    assert go(after, ev=ev)["sold_on"] == DAYS[31]
    if kind == "split":
        assert go(after, ev=ev)["net"] == pytest.approx(net(0.92))


def test_r2_exactly_three_per_cent_is_not_above_it():
    for close in (30.0, 41.0, 87.0, 100.0):                                       # 0.03 x the close, in floating numbers
        day = [(DAYS[n], close, close, close, close, 1.0 if n else 0.97) for n in (0, 1)]
        assert x.happened(day, 1, {"dividends": {DAYS[1]: [(close * 0.03, "ordinary")]}, "splits": {}}, 0.03)[2] == "ordinary"
    assert go(*paying(0.03)[:1], ev=paying(0.03)[1])["cancelled"] == {}
    assert go(*paying(0.0301)[:1], ev=paying(0.0301)[1])["cancelled"] == {"above": 1}


def test_r2_who_held_at_the_close_before_is_paid_and_nobody_else():
    """The half sold at the ex-date's open still has the dividend; a position sold the day before has none; the exit day pays too."""
    rows = rising(to=110.0)
    n = next(q for q, r in enumerate(rows) if r[0] > ENTRY and r[4] >= 108.0) + 1
    ex = rows[n][0]
    k = 1.0 - 1.0 / rows[n - 1][4]                                    # one dollar
    paid = [(d, *((v * k if d >= ex else v) for v in (o, h, l, c)), 1.0 if d >= ex else k) for d, o, h, l, c, _f in rows]
    got = go(paid, ev={"dividends": {ex: [(1.0, "ordinary")]}, "splits": {}}, how={"keep": 0.7})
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
    ("no bar at the exit", {"rows": [r for r in flat() if r[0] != DAYS[45]]}),
    ("too few days before the entry", {"rows": flat()[11:]}),
    ("no market state at the entry", {"rows": flat(), "st": {d: v for d, v in states().items() if d >= ENTRY}}),
    ("no market state on a day held", {"rows": flat(), "st": {d: v for d, v in states().items() if d != DAYS[33]}}),
    ("a step in the prices without a listed cause", {"rows": paying(0.02)[0]}),
    ("a dividend of unknown kind", {"rows": paying(0.02)[0], "ev": paying(0.02, kind="unknown")[1]}),
    ("a dividend and the prices disagree", {"rows": flat(), "ev": listed(dividends={DAYS[30]: [(2.0, "ordinary")]})}),
    ("a dividend and the prices disagree", {"rows": paying(0.02)[0], "ev": listed(dividends={DAYS[30]: [(None, "ordinary")]})}),
    ("a split and the prices disagree", {"rows": flat(), "ev": listed(splits={DAYS[30]: 2.0})}),
    ("a dividend and a split on one day", {"rows": flat(), "ev": listed(splits={DAYS[30]: 2.0}, dividends={DAYS[30]: [(2.0, "ordinary")]})}),
])
def test_r3_what_cannot_be_told_is_unresolved(why, kw):
    kw = dict(kw)
    with pytest.raises(x.Unresolved) as e:
        go(kw.pop("rows"), **kw)
    assert str(e.value) == why


def test_r3_an_unknown_kind_does_not_matter_where_no_order_works():
    rows, ev = paying(0.02, kind="unknown")
    assert go(rows, ev=ev, sell=False)["net"] == go(*paying(0.02)[:1], ev=paying(0.02)[1])["net"]        # held: no order at all
    on_exit = paying(0.02, day=DAYS[45], kind="unknown")
    assert go(on_exit[0], ev=on_exit[1])["sold"] is None                                                  # sold at that open
    before = [r if r[0] != DAYS[29] else (r[0], r[1], r[2], 91.0, r[4], r[5]) for r in rows]
    assert go(before, ev=ev)["sold_on"] == DAYS[29]                                                       # already gone


def test_r3_the_rounding_of_a_cheap_share_is_no_event():
    rows = [(d, *(v / 50 for v in (o, h, l, c)), round(c / 50 * 0.99713, 4) / (c / 50)) for d, o, h, l, c, _f in rising(to=108.0)]
    assert go(rows, sell=False)["state"] == "closed"


def test_r3_the_providers_lists():
    got = x.events_of([{"date": "2026-11-03", "unadjustedValue": 0.5, "period": "Quarterly"}, {"date": "2026-11-03", "unadjustedValue": "3", "period": "Special"},
                       {"date": "2026-11-05", "unadjustedValue": 0, "period": "Other"}, {"date": "2026-11-06", "unadjustedValue": 0.1, "period": None}],
                      [{"date": "2026-11-09", "split": "4.000000/1.000000"}], REG)
    assert got == {"dividends": {D(2026, 11, 3): [(0.5, "ordinary"), (3.0, "special")], D(2026, 11, 5): [(None, "unknown")],
                                 D(2026, 11, 6): [(0.1, "unknown")]}, "splits": {D(2026, 11, 9): 4.0}}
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
    for bad in ({"volume": "0"}, {"low": "10.2"}, {"high": "10.1"}, {"close": None}, {"adj_close": "0"}, {"date": "x"}):
        assert x.rows_of([{**good, **bad}]) == []


# R4
def rec(day=ENTRY, exit_=DAYS[45], symbol="KD1.US", week="2026-10-30", origin="replay", **more):
    return {"episode_id": f"{symbol}-{week}", "symbol": symbol, "formation": week, "origin": origin, "entry": day.isoformat(),
            "exit": exit_ and exit_.isoformat(), "state": "closed", "source": "deep", "net": net(1.0), **more}


def spy_rows():
    return [(d, 200.0 - n, 201.0 - n, 198.0 - n, 199.5 - n, 1.0) for n, d in enumerate(DAYS)]


def pair(rows, ev=NONE, spy=None, spy_ev=NONE, st=None, **more):
    return x.compare(rec(**more), rows, ev, spy or spy_rows(), spy_ev, st or states(), knobs(), x.ways(REG))


def test_r4_a_pair_and_the_index_as_far_as_the_position_was_open():
    lost = put(flat(), DAYS[30], low=91.0, close=91.5)
    got = pair(lost)
    s = {r[0]: r for r in spy_rows()}
    first = s[ENTRY][1]
    assert got["rules"] == pytest.approx(net(0.92 * 0.998)) and got["held"] == pytest.approx(net(1.0)) and got["sold"] == "stop"
    assert got["ways"] == {"stop slippage 0%": pytest.approx(net(0.92)), "stop slippage 0.5%": pytest.approx(net(0.92 * 0.995)),
                           "orders rebased": pytest.approx(got["rules"])}
    assert got["spy"] == pytest.approx(s[DAYS[45]][1] / first - 1) and got["spy_open"] == pytest.approx(s[DAYS[30]][4] / first - 1)
    half = rising(to=110.0)
    n = next(q for q, r in enumerate(half) if r[0] > ENTRY and r[4] >= 108.0) + 1
    part = pair(half, net=net(1.10))
    assert part["half"] and part["sold"] is None
    assert part["spy_open"] == pytest.approx((s[half[n][0]][1] + s[DAYS[45]][1]) / 2 / first - 1)        # half of the index sold with the half
    assert pair([])["why"] == "no bar at the entry" and pair(lost, spy=spy_rows()[:20])["why"] == "no SPY bar"
    assert pair(lost, net=net(1.0) + 0.001)["why"] == "not the paper book's own return"
    assert pair(lost, state="open")["why"] == "not the paper book's own return"
    assert pair(lost, ev=None)["why"] == pair(lost, spy_ev=None)["why"] == "no list of dividends and splits"


def test_r4_both_sides_pay_the_tax_and_the_paper_books_own_return_still_agrees():
    rows, ev = paying(0.02)
    k = 0.99
    spy = [(r[0], *((v * k if r[0] >= DAYS[30] else v) for v in r[1:5]), 1.0 if r[0] >= DAYS[30] else k) for r in spy_rows()]
    was = spy[29][4]
    got = pair(rows, ev, spy, {"dividends": {DAYS[30]: [(was * 0.01, "unknown")]}, "splits": {}})
    assert got["held"] == pytest.approx((98 * (1 - C) + 1.4) / (100 * (1 + C)) - 1)
    assert got["spy"] == pytest.approx((spy[45][1] + 0.7 * was * 0.01) / spy[25][1] - 1)


WEEK = lambda w: (D(2026, 10, 30) + dt.timedelta(days=7 * w)).isoformat()  # noqa: E731


def pairs(weeks, held, rules, first=0, **more):
    return [{"episode": f"e{w}", "formation": WEEK(first + w), "origin": "replay", "state": "closed", "held": held, "rules": rules, "spy": -0.01,
             "spy_open": -0.005, "sold": "stop" if rules != held else None, "half": False, "days": 4, "cancelled": {}, "ways": {"orders rebased": rules},
             **more} for w in range(weeks)]


def span(n, first=0):
    return [WEEK(first + w) for w in range(n)]


def test_r4_figures_and_parts():
    f = x.figures(pairs(6, -0.10, -0.08, cancelled={"split": 1}) + pairs(4, 0.05, 0.05), span(6), REG)
    assert (f["n"], f["weeks"]) == (10, 6) and f["mean_held"] == pytest.approx(-0.04) and f["mean_rules"] == pytest.approx(-0.028)
    assert (f["better"], f["worse"], f["above_spy_held"], f["above_spy_rules"]) == (6, 0, 4, 4) and f["orders_cancelled"] == {"split": 6}
    q = f["parts"]
    assert q["lost_when_held"] == {"n": 6, "sold": 6, "mean_held": pytest.approx(-0.10), "mean_rules": pytest.approx(-0.08), "median_days": 4}
    assert q["gained_when_held"]["sold"] == 0 and q["kept"]["n"] == 4 and q["close"]["n"] == 0 and q["close"]["mean_held"] is None
    assert f["other_ways"] == {"orders rebased": pytest.approx(-0.028)}
    assert f["intervals"] == {"rules less held": [], "rules less spy": [], "rules less spy_open": []}          # six weeks: too few to say
    assert x.figures([], span(3), REG) == {"n": 0, "weeks": 3}


def test_r4_blocks_of_scheduled_weeks_in_a_row():
    iv = x.interval(pairs(12, -0.10, -0.08), "rules", "held", span(12), 4, REG)
    assert (iv["weeks"], iv["block"]) == (12, 4) and iv["low"] == pytest.approx(0.02) and iv["high"] == pytest.approx(0.02)
    # twelve good weeks, then twelve bad ones: neighbours alike, so blocks leave far more doubt than single weeks would
    tide = pairs(12, 0.0, 0.05) + pairs(12, 0.0, -0.05, first=12)
    wide, narrow = x.interval(tide, "rules", "held", span(24), 4, REG), x.interval(tide, "rules", "held", span(24), 1, REG)
    assert wide["high"] - wide["low"] > 1.5 * (narrow["high"] - narrow["low"])
    assert wide == x.interval(list(reversed(tide)), "rules", "held", span(24), 4, REG)
    # a week without a recommendation keeps its place: the block that meets it has fewer pairs, not another week
    gap = x.interval(tide, "rules", "held", span(25), 4, REG)
    assert gap["weeks"] == 25 and gap != wide
    f = x.figures(tide, span(24), REG)["intervals"]["rules less held"]
    assert [v["block"] for v in f] == [4, 8]


def schedule(n, last=0):
    """n scheduled weeks from 30 Oct; the buys of a week leave 31 days later."""
    return [(WEEK(w), (D.fromisoformat(WEEK(w)) + dt.timedelta(days=31)).isoformat()) for w in range(n)]


REGW = copy.deepcopy(REG)                                              # the invented calendar has Fridays only
REGW["sample"]["confirmation"]["first"] = WEEK(9)


def full(rows, closed, more=()):
    weeks = schedule(80)
    return x.report(rows + list(more), weeks, weeks[closed - 1][1], REGW)


def test_r4_two_samples_never_pooled_and_the_second_one_read_once():
    seen = pairs(8, -0.10, -0.08)
    new = pairs(60, 0.01, 0.02, first=9, origin="forward")
    odd = [{"episode": "u", "formation": WEEK(0), "origin": "replay", "state": "unresolved", "why": "no bar at the exit", "was": "closed", "book": -0.2},
           {"episode": "n", "formation": WEEK(1), "origin": "replay", "state": "never held", "was": "unfilled", "book": None, "why": "x"},
           dict(seen[0], formation="2026-10-23"), dict(seen[0], formation=WEEK(10))]             # before the book; a replay is no forward
    rep = full(seen + new[:11], 9 + 11, odd)
    side = rep["exploratory"]
    assert (side["closed"]["n"], side["recommendations"], side["weeks"], side["closed_weeks"]) == (8, 10, 8, 8)
    assert side["unresolved"] == {"no bar at the exit": 1} and side["unresolved_mean_held"] == -0.2 and rep["outside_both_samples"] == 2
    side = rep["confirmation"]
    assert (side["weeks"], side["closed_weeks"], side["closed_n"]) == (52, 11, 11) and "closed" not in side and "reading" not in side
    text = "\n".join(x.lines(rep, REGW))
    assert "of 8 that lost when held the rules sold 8: -10.00% became -8.00%" in text and "unresolved: no bar at the exit 1" in text
    assert "exit rules, confirmation (no reading before 52 weeks have closed): 11 buys of 52 weeks, 11 of them closed" in text
    assert "KD" not in text + json.dumps(rep)
    described = full(seen + new[:12], 9 + 12)["confirmation"]
    assert described["closed"]["n"] == 12 and [v["block"] for v in described["closed"]["intervals"]["rules less held"]] == [4]
    assert "reading" not in described and "reading" not in full(seen + new[:51], 9 + 51)["confirmation"]
    done = full(seen + new, 9 + 60)
    assert done["confirmation"]["recommendations"] == 52 and done["confirmation"]["reading"]["verdict"] == "accepted"          # never extended
    assert ("READING by the registered criterion: accepted; mean +1.00%, with every unresolved one at the lowest +1.00%, at -10.00% +1.00%; "
           "unresolved 0 (0.0% of the eligible), the mean is zero when they average -") in "\n".join(x.lines(done, REGW))
    tide = pairs(26, 0.0, 0.05, first=9, origin="forward") + pairs(26, 0.0, -0.04, first=35, origin="forward")
    assert full(tide, 9 + 52)["confirmation"]["reading"]["verdict"] == "not accepted"        # a mean above zero, and no more than that


def test_r4_a_pass_that_the_unresolved_could_overturn_is_inconclusive():
    good = pairs(51, 0.0, 0.02, first=9, origin="forward") + pairs(1, 0.0, -0.20, first=60, origin="forward")
    lose = lambda n, state="unresolved": [{"episode": f"u{w}", "formation": WEEK(9 + w), "origin": "forward", "state": state, "why": "no bar at the exit",  # noqa: E731
                                           "was": "closed", "book": 0.0} for w in range(n)]
    read = lambda rows: full(rows, 9 + 52)["confirmation"]["reading"]  # noqa: E731
    assert read(good)["verdict"] == "accepted"
    q = read(good + lose(10))
    assert q["verdict"] == "inconclusive" and q["resolved"]["passes"] and not q["unresolved_at_the_lowest"]["passes"]
    assert q["unresolved_at_the_lowest"]["mean"] == pytest.approx((51 * 0.02 - 11 * 0.20) / 62)
    assert q["unresolved_at_the_fixed"]["mean"] == pytest.approx((51 * 0.02 - 0.20 - 10 * 0.10) / 62)
    assert (q["unresolved"], q["unresolved_share"], q["break_even"]) == (10, pytest.approx(10 / 62), pytest.approx(-(51 * 0.02 - 0.20) / 10))
    # each hard case on its own: where no resolved pair is bad, the lowest says nothing, and -10 points still decides
    calm = read(pairs(52, 0.0, 0.02, first=9, origin="forward") + lose(10))
    assert calm["unresolved_at_the_lowest"]["passes"] and calm["unresolved_at_the_lowest"]["mean"] == pytest.approx(0.02)
    assert calm["unresolved_at_the_fixed"]["mean"] == pytest.approx(0.04 / 62) and not calm["unresolved_at_the_fixed"]["passes"]
    assert calm["verdict"] == "inconclusive" and read(pairs(52, 0.0, 0.02, first=9, origin="forward") + lose(2))["verdict"] == "accepted"
    text = "\n".join(x.lines(full(good + lose(10), 9 + 52), REGW))
    assert "unresolved 10 (16.1% of the eligible), the mean is zero when they average -8.20%" in text
    assert read(good + lose(10, "never held"))["verdict"] == "accepted"            # never a holding: no part of the question
    # a pair still open when its week is over has lost its last days: unresolved too
    late = [dict(r, state="open") if r["formation"] in span(10, 9) else r for r in good]
    side = full(late, 9 + 52)["confirmation"]
    assert side["unresolved"] == {"no price at the exit": 10} and side["open_n"] == 0 and side["closed_n"] == 42


# R5
def raw(rows, symbol, source="deep"):
    return [{"source": source, "symbol": symbol, "date": d.isoformat(), "open": o, "high": h, "low": l, "close": c, "adj_close": c * f,
             "volume": 9} for d, o, h, l, c, f in rows]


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
    recs = [rec(), rec(symbol="KD2.US", state="open", source="research", exit_=None, net=0.0, week="2026-11-13"), rec(symbol="KD3.US", state="no_bars", source="none", net=None),
            rec(symbol="KD4.US", source="bulk", net=0.1), rec(net=net(1.0) + 0.001, week="2026-11-06")]
    weeks = [("2026-10-30", DAYS[45].isoformat()), ("2026-11-06", DAYS[45].isoformat()), ("2026-11-13", None)]
    rep = x.measure(recs, weeks, ask, get, "p", "d", states(), DAYS[59].isoformat(), REG)
    side = rep["exploratory"]
    assert side["closed"]["n"] == 1 and side["closed"]["mean_rules"] == pytest.approx(net(0.92 * 0.998)) and side["open_n"] == 1
    assert side["unresolved"] == {"without a price in the paper book": 1, "priced in a source without the days before": 1, "not the paper book's own return": 1}
    assert len(asked) == 1 and "'KD1.US', 'KD2.US', 'SPY.US'" in asked[0] and "KD4" not in asked[0]
    assert sorted(got) == sorted((f"{k}/{s}.US", ENTRY.isoformat()) for k in ("div", "splits") for s in ("KD1", "KD2", "SPY"))
    empty = x.measure([], weeks, ask, get, "p", "d", states(), "2026-12-21", REG)
    assert empty["last_day"] == "2026-12-21" and len(asked) == 1 and len(got) == 6
    # the live switches do not change the test's rule: they are said
    monkeypatch.setenv("TFB_EXIT_MAX_PCT", "20")
    again = x.measure(recs, weeks, ask, get, "p", "d", states(), DAYS[59].isoformat(), REG)
    assert again["exploratory"] == rep["exploratory"] and "max_pct" in again["live_rule_differs"]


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
    book = {"recs": [rec()], "weeks": [("2026-10-30", DAYS[45].isoformat())], "last_day": DAYS[59].isoformat()}
    monkeypatch.setattr(pr, "one_run", lambda io, write, universe, *a: book if not write and not universe else 1 / 0)
    monkeypatch.setattr(pr.Tables, "query", lambda self, sql: raw(lost, "KD1.US") + raw(spy_rows(), "SPY.US"))
    monkeypatch.setattr(ep, "read_states", lambda now, opener: {"ok": True, "by_day": states()})
    monkeypatch.setattr(asd, "eodhd_get", lambda path, q, token, opener: [])
    monkeypatch.setenv("EODHD_API_KEY", "not-a-key-1")
    out = tmp_path / "x.json"
    assert x.main(["--out", str(out)], session=object()) == 0
    said = capsys.readouterr().out
    assert "four weeks over: 1 buys" in said and "KD1" not in said + out.read_text()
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


def test_r5_the_registry_is_what_was_agreed():
    ways = x.ways(REG)
    assert list(ways) == ["primary", "stop slippage 0%", "stop slippage 0.5%", "orders rebased"]
    assert ways["primary"] == {"cost": 0.003, "slip": 0.002, "keep": 0.70, "orders": "broker", "cancel": 0.03}
    assert set(REG["rule"]["settings"]) <= set(ep.knobs()) and REG["rule"]["exit_plan_version"] == ep.__version__
    a, b = REG["sample"]["exploratory"], REG["sample"]["confirmation"]
    assert a["last"] == "2026-12-24" < b["first"] == "2026-12-31" and (b["weeks"], b["checkpoint"], b["describe_after"]) == (52, 26, 12)
    assert REG["intervals"]["level"] == 0.95 and REG["intervals"]["blocks"] == [{"weeks": 4, "least_weeks": 12}, {"weeks": 8, "least_weeks": 24}]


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
