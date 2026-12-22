"""tests/test_research_joint.py - scripts/research_joint.py 0.2.0: the arithmetic of the joint run, on synthetic markets.

Invented names only. No archive is read and no real return is computed.
  K1  the market arrays: the carried price, the missing-session count, the marks of D0, D1 and D2 at 9, 10 and 63
  K2  the seven stock signals: known answers, ties by exact value, dollar volume and code; nothing after the formation
      changes a pick
  K3  the book: money conserved, costs on what traded, bills on the rest, against an independent day-by-day reference
  K4  the lifecycle: locked at 1 to 9, provisional at 10, restored later (a zero mark included), final at 63 and paid at
      the next trade, open at the end of the data
  K5  a locked holding at a rebalance: ChatGPT's example of 22 Dec 2026 (100, 10 locked, 30 selected)
  K6  a book of random names has no excess in an exchangeable market; a known turnover pays a known cost
  K7  the t, the bootstrap's blocks and the adjusted p, against a plain reference and under a true null
  K8  the gate: an equality never passes
"""
from __future__ import annotations

import datetime as dt
import math
import sys
from fractions import Fraction
from fractions import Fraction as F
from pathlib import Path

import numpy as np
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import research_joint as rj  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
NAN = float("nan")


def days(n, first=dt.date(2020, 1, 1)):
    return [first + dt.timedelta(days=i) for i in range(n)]


def market(px, haircut=None, codes=None):
    px = np.asarray(px, dtype=float)
    return rj.Market(days(px.shape[1]), codes or ["ZQ%03d" % i for i in range(px.shape[0])], px,
                     haircut if haircut is not None else [0.3] * px.shape[0])


def walk(n, t, seed=1, vol=0.02):
    g = np.random.Generator(np.random.PCG64(seed))
    return np.round(50.0 * np.exp(np.cumsum(g.normal(0, vol, (n, t)), axis=1)), 4)


# ----------------------------------------------------------------------------- K1
def test_k1_the_carried_price_and_the_marks():
    px = [[NAN, 10.0, 11.0] + [NAN] * 70 + [12.0]]
    m = market(px, [0.55])
    assert np.isnan(m.last[0, 0]) and m.gap[0, 0] > 63 and m.gap[0, 1] == 0
    assert (m.last[0, 2:73] == 11.0).all() and m.gap[0, 11] == 9 and m.gap[0, 12] == 10 and m.gap[0, 73] == 0
    row = np.array([0])
    for sc, at10 in (("D0", 11.0), ("D1", 11.0 * 0.45), ("D2", 0.0)):
        v = m.mark(row, 1, 74, sc)[0]
        assert v[0] == 10.0 and v[10] == 11.0 and v[11] == pytest.approx(at10) and v[-1] == 12.0, sc
    for bad in ([[1.0, 0.0]], [[1.0, float("inf")]], [[-1.0, 1.0]]):
        with pytest.raises(rj.Stop):
            market(bad)
    with pytest.raises(rj.Stop):
        m.mark(row, 1, 2, "ADVERSE")                                  # a comparison of two books, never one mark


# ----------------------------------------------------------------------------- K2
def liq(n, same=None):
    return {i: Fraction(same if same is not None else 1000 - i) for i in range(n)}


def brute(rule, m, names, f, liquidity, held):
    """An independent reading of the registry: every value exact, no array arithmetic."""
    X = rj.exact

    def P(n, t):
        while math.isnan(m.px[n, t]):
            t -= 1
        return m.crossed.get(n, {}).get(t) or X(m.px[n, t])            # a second code's price: its exact product
    lag = {"B2": 126, "B5": 21, "B7": 63}
    if rule == "B1":
        v = {n: P(n, f - 21) / P(n, f - 252) for n in names}
    elif rule in lag:
        v = {n: P(n, f) / P(n, f - lag[rule]) for n in names}
    elif rule == "B3":
        v = {n: P(n, f) / max(P(n, t) for t in range(f - 251, f + 1)) for n in names}
    elif rule == "B4":
        v = {}
        for n in names:
            r = [P(n, t) / P(n, t - 1) - 1 for t in range(f - 251, f + 1)]
            mean = sum(r) / len(r)
            v[n] = sum((x - mean) ** 2 for x in r) / (len(r) - 1)
    else:
        b1 = {n: P(n, f - 21) / P(n, f - 252) - 1 for n in names}
        fifth = sorted(names, key=lambda n: (-b1[n], -liquidity[n], m.codes[n]))[:-(-len(names) // 5)]
        s = {}
        for n in fifth:
            up = down = valid = 0
            for t in range(f - 251, f - 20):
                valid += not math.isnan(m.px[n, t])
                up += P(n, t) > P(n, t - 1)
                down += P(n, t) < P(n, t - 1)
            s[n] = Fraction(((b1[n] > 0) - (b1[n] < 0)) * (down - up), valid)
        return sorted(fifth, key=lambda n: (s[n], -b1[n], -liquidity[n], m.codes[n]))[:held]
    sign = -1 if rule in ("B1", "B2", "B3") else 1
    return sorted(names, key=lambda n: (sign * v[n], -liquidity[n], m.codes[n]))[:held]


@pytest.mark.parametrize("rule", rj.STOCK_RULES)
def test_k2_each_signal_against_an_exact_reading(rule):
    px = walk(40, 300, seed=7)
    g = np.random.Generator(np.random.PCG64(3))
    px[g.random(px.shape) < 0.03] = NAN                                # sessions without a trade
    px[:, 0] = 50.0
    px[:, 280] = np.where(np.isnan(px[:, 280]), 50.0, px[:, 280])      # traded on the formation date
    px[5], px[9] = px[4], px[4] * 2.0                                  # exact ties, at the same and at another level
    m = market(px)
    names, L = list(range(40)), liq(40)
    for held in (8, 20):
        assert rj.signal(rule, m, names, 280, L, held) == brute(rule, m, names, 280, L, held)


@pytest.mark.parametrize("rule", rj.STOCK_RULES)
def test_k2_nothing_after_the_formation_changes_a_pick(rule):
    px = walk(30, 320, seed=11)
    later = px.copy()
    later[:, 281:] = later[:, 281:][::-1] * 7.0
    L = liq(30)
    assert rj.signal(rule, market(px), list(range(30)), 280, L, 10) == rj.signal(rule, market(later), list(range(30)), 280, L, 10)


def test_k2_the_52_week_high_carries_a_price_into_its_first_session():
    """ChatGPT's review of 2709814f: the window's first session has no trade, so the price carried into it counts."""
    px = np.full((2, 300), 10.0)
    px[0, 28], px[0, 29] = 20.0, NAN                                          # 20 the day before the window, carried into it
    px[1, 100] = 12.5
    m = market(px)
    assert rj.signal("B3", m, [0, 1], 280, liq(2), 2) == [1, 0] == brute("B3", m, [0, 1], 280, liq(2), 2)


def test_k2_ties_go_to_the_dollar_volume_then_the_code():
    px = np.full((4, 300), 10.0)
    m = market(px, codes=["ZQD", "ZQC", "ZQB", "ZQA"])
    assert rj.signal("B5", m, [0, 1, 2, 3], 280, {0: Fraction(5), 1: Fraction(9), 2: Fraction(5), 3: Fraction(1)}, 4) == [1, 2, 0, 3]
    # two values a float cannot tell apart are ordered by their exact ones
    a, b = 0.1 + 0.2, 0.3
    order = rj.ranked([0, 1], {0: 1.0, 1: 1.0}, lambda n: rj.exact([a, b][n]), liq(2), "xy".__getitem__, True)
    assert order == [0, 1] and rj.exact(a) > rj.exact(b)
    order = rj.ranked([0, 1], {0: 1.0, 1: 1.0}, lambda n: rj.exact([a, b][n]), liq(2), "xy".__getitem__, False)
    assert order == [1, 0]


def test_k2_the_error_bounds_hold_and_a_difference_past_forty_digits_is_seen():
    """J8 as ruled: ChatGPT built two variances 9.56e-47 apart that a 40-digit rounding called a tie."""
    px = walk(12, 300, seed=31)
    px[3] = np.round(10.0 + 0.0001 * (np.arange(300) % 2), 4)                # a price that hardly moves
    px[4] = 25.0                                                              # one that never does
    m = market(px)
    for n in range(12):
        p = m.last[n, 28:281]
        v = float(np.var(p[1:] / p[:-1] - 1.0, ddof=1))
        assert abs(rj.exact(v) - rj.variance(p)) <= Fraction(rj.variance_bound(v)), n
        x = m.last[n, 259] / m.last[n, 28] - 1.0
        assert abs(rj.exact(x) - (rj.exact(m.last[n, 259]) / rj.exact(m.last[n, 28]) - 1)) <= Fraction(rj.ratio_bound(x)), n
    tiny = {0: Fraction(1, 10**4), 1: Fraction(1, 10**4) - Fraction(956, 10**49)}
    assert rj.ranked([0, 1], {0: 1e-4, 1: 1e-4}, tiny.__getitem__, liq(2), "xy".__getitem__, False, rj.variance_bound) == [1, 0]


def test_k2_a_name_without_the_history_stops_the_run():
    px = walk(3, 300)
    px[1, :60] = NAN
    with pytest.raises(rj.Stop):
        rj.signal("B1", market(px), [0, 1, 2], 280, liq(3))
    px = walk(3, 300)
    px[2, 280] = NAN
    with pytest.raises(rj.Stop):
        rj.signal("B1", market(px), [0, 1, 2], 280, liq(3))


# ----------------------------------------------------------------------------- K3
def reference(m, picks, bill, start, end, rate, scenario):
    """The same book, one day and one name at a time, written from the registry's text."""
    cash, units, out = 1.0, {}, [1.0]

    def worth(r, t):
        return units[r] * float(m.mark(np.array([r]), t, t + 1, scenario)[0, 0])
    for t in range(start + 1, end + 1):
        cash *= 1.0 + bill[t]
        if t - 1 in picks:
            for r in [r for r in units if m.gap[r, t] >= 63]:
                cash += worth(r, t)
                del units[r]
            lock = {r for r in units if m.gap[r, t] > 0}
            now = {r: worth(r, t) for r in units}
            avail = cash + sum(v for r, v in now.items() if r not in lock)
            chosen = picks[t - 1]
            goal = {r: avail / len(chosen) for r in chosen if r not in lock and m.gap[r, t] == 0}
            traded = sum(abs(goal.get(r, 0.0) - (now[r] if r in now and r not in lock else 0.0))
                         for r in set(goal) | (set(now) - lock))
            k = 1.0 - rate * traded / avail
            cash = (avail - sum(goal.values())) * k
            units = {r: u for r, u in units.items() if r in lock}
            units.update({r: v * k / m.px[r, t] for r, v in goal.items()})
        out.append(cash + sum(worth(r, t) for r in units))
    return np.array(out)


@pytest.mark.parametrize("scenario", rj.SCENARIOS)
@pytest.mark.parametrize("rate", [0.0, 0.003, 0.006])
def test_k3_the_book_equals_the_day_by_day_reference(scenario, rate):
    px = walk(25, 400, seed=5, vol=0.03)
    g = np.random.Generator(np.random.PCG64(9))
    px[g.random(px.shape) < 0.05] = NAN
    for r, a, b in ((3, 60, 74), (4, 90, 400), (7, 150, 214), (8, 200, 212), (11, 330, 400), (12, 391, 400)):
        px[r, a:b] = NAN                                               # gaps that end, stay provisional, become final
    px[:, 0] = 50.0
    m = market(px, [0.3 if i % 2 else 0.55 for i in range(25)])
    bill = np.full(400, 0.0001)
    picks = {}
    for f in range(30, 398, 21):
        ok = [r for r in range(25) if m.gap[r, f] == 0]
        special = [r for r in (3, 4, 7, 8, 11, 12) if r in ok]             # the names with the long gaps are held
        picks[f] = special + [int(r) for r in g.permutation([r for r in ok if r not in special])[:9 - len(special)]]
    b = rj.simulate(m, picks, bill, 20, 399, rate, scenario)
    ref = reference(m, picks, bill, 20, 399, rate, scenario)
    assert np.allclose(b.wealth, ref, rtol=1e-12, atol=0) and not np.isnan(b.wealth).any()
    assert b.provisional > 0 and b.restored > 0 and b.final > 0 and (b.cost > 0) is (rate > 0)
    assert b.cost == pytest.approx(rate * b.notional)


def test_k3_costs_and_bills():
    m = market(np.full((2, 60), 10.0))
    bill = np.zeros(60)
    one = rj.simulate(m, {5: [0]}, bill, 0, 59, 0.003, "D1")
    assert one.wealth[5] == 1.0 and one.wealth[6] == pytest.approx(0.997) and one.notional == 1.0
    turn = rj.simulate(m, {5: [0], 20: [1]}, bill, 0, 59, 0.003, "D1")   # sells one, buys the other: twice the notional
    assert turn.wealth[-1] == pytest.approx(0.997 * (1 - 0.006)) and turn.notional == pytest.approx(1 + 2 * 0.997)
    same = rj.simulate(m, {5: [0], 20: [0]}, bill, 0, 59, 0.003, "D1")
    assert same.wealth[-1] == pytest.approx(0.997)                        # nothing moved, nothing paid
    out = rj.simulate(m, {5: [0], 20: []}, np.full(60, 0.001), 0, 59, 0.0, "D1")
    assert out.wealth[-1] == pytest.approx(1.001 ** 6 * 1.001 ** (59 - 21))   # in bills before and after


# ----------------------------------------------------------------------------- K4
def one_name(gap_from, gap_to, t=200, back=8.0):
    px = np.full((2, t), 10.0)
    px[0, gap_from:gap_to] = NAN
    px[0, gap_to:] = back
    return market(px, [0.3, 0.3])


def test_k4_nine_sessions_change_nothing_and_the_tenth_marks():
    m = one_name(40, 200)
    for sc, mark in (("D0", 1.0), ("D1", 0.7), ("D2", 0.0)):
        w = rj.simulate(m, {20: [0]}, np.zeros(200), 0, 100, 0.0, sc)
        assert w.wealth[48] == 1.0 and w.wealth[49] == pytest.approx(mark), sc       # sessions 40..49: the tenth
        assert (w.provisional, w.restored, w.final, w.open_provisional) == (1, 0, 0, 1)


@pytest.mark.parametrize("scenario", rj.SCENARIOS)
def test_k4_a_later_bar_restores_the_holding_a_zero_mark_included(scenario):
    m = one_name(40, 70)
    # a rebalance at session 61 meets the provisional holding: it is locked, whatever its mark
    b = rj.simulate(m, {20: [0], 60: [1]}, np.zeros(200), 0, 120, 0.0, scenario)
    assert b.wealth[69] == pytest.approx({"D0": 1.0, "D1": 0.7, "D2": 0.0}[scenario])
    assert b.wealth[70] == pytest.approx(0.8) and b.restored == 1 and b.locked_sales == 1
    # and it can be sold at the next trade, at its own price
    c = rj.simulate(m, {20: [0], 60: [1], 90: [1]}, np.zeros(200), 0, 120, 0.0, scenario)
    assert c.wealth[-1] == pytest.approx(0.8) and c.open_provisional == 0


@pytest.mark.parametrize("scenario, cash", [("D0", 1.0), ("D1", 0.7), ("D2", 0.0)])
def test_k4_final_at_the_next_trade_after_63_sessions(scenario, cash):
    m = one_name(40, 150, back=20.0)
    early = rj.simulate(m, {20: [0], 100: [1]}, np.zeros(200), 0, 199, 0.0, scenario)       # session 101: 62 missing
    assert early.final == 0 and early.wealth[-1] == pytest.approx(2.0)                       # locked, then restored
    late = rj.simulate(m, {20: [0], 101: [1]}, np.zeros(200), 0, 199, 0.003, scenario)      # session 102: 63 missing
    assert late.final == 1 and late.restored == 0
    paid = 0.997 * cash
    assert late.wealth[-1] == pytest.approx(paid * 0.997 if cash else 0.0)                   # J14: no cost on the exit


# ----------------------------------------------------------------------------- K5
def test_k5_a_locked_holding_keeps_the_original_denominator():
    n = 41
    px = np.full((n, 80), 10.0)
    px[40, 30:] = NAN                                                   # held from session 21, last traded at 29
    m = market(px)
    first = {20: list(range(31, 41))}                                   # ten names, one of them row 40: 10 % each
    for chosen, want in ((list(range(29)) + [40], (0.10, 0.87, 0.03)), (list(range(30)), (0.10, 0.90, 0.0))):
        b = rj.Book()
        cash, units = 0.0, {r: 0.01 for r in first[20]}                 # units x 10 = 0.1 each: wealth 1
        cash, units = rj._trade(m, b, chosen, units, {}, cash, 32, 0.0, "D1")
        lock = units[40] * 10.0
        rest = sum(u * 10.0 for r, u in units.items() if r != 40)
        assert (lock, rest, cash) == pytest.approx(want)
        assert b.locked_sales == (0 if 40 in chosen else 1)


def test_k4_with_nothing_to_spend_no_purchase_exists():
    """ChatGPT's review of 2709814f: all the wealth in a holding marked at zero; the next choice cannot be paid for."""
    px = np.full((3, 260), 10.0)
    px[0, 40:] = NAN
    b = rj.simulate(market(px), {20: [0], 60: [1], 150: [1]}, np.zeros(260), 0, 259, 0.003, "D2")
    assert (b.provisional, b.final, b.open_provisional) == (1, 1, 0) and b.wealth[-1] == 0.0
    # and a holding marked at zero that trades again is still there
    px[0, 100:] = 5.0
    c = rj.simulate(market(px), {20: [0], 60: [1]}, np.zeros(260), 0, 259, 0.0, "D2")
    assert c.wealth[99] == 0.0 and c.wealth[100] == pytest.approx(0.5) and c.restored == 1


def test_k4_a_fully_invested_book_has_no_cash_at_all():
    """ChatGPT's review of b8bdc189: 60 names, everything invested in 30 that then vanish. The rounded difference of the
    allocations left 1e-16 of cash (or less than nothing), which bought 30 more names and later showed a fictitious
    month of 9e15."""
    for first in (95.02, 95.06, 101.37):
        px = np.full((60, 260), 100.0)
        px[0, 2:23] = first
        px[:30, 23:] = NAN
        px[30:, 44:] = NAN
        picks = {0: list(range(30)), 21: list(range(30)), 42: list(range(30, 60))}
        for sc in ("D0", "D1", "D2"):
            b = rj.simulate(market(px), picks, np.zeros(260), 0, 259, 0.003, sc)
            assert (b.provisional, b.unfilled) == (30, 0) and (b.wealth >= 0).all(), (first, sc)
            if sc == "D2":
                assert b.wealth[-1] == 0.0
                with pytest.raises(rj.Stop):
                    rj.months_of(b.wealth, [0, 60, 120])
        back = px.copy()
        back[:30, 100:] = 100.0                                               # the first thirty come back
        b = rj.simulate(market(back), picks, np.zeros(260), 0, 259, 0.003, "D2")
        assert b.restored == 30 and b.wealth[99] == 0.0 and 0.98 < b.wealth[100] < 1.0


def test_k4_unfunded_targets_are_not_unfilled_purchases():
    px = np.full((3, 260), 10.0)
    px[0, 40:] = NAN
    px[2, 58:62] = NAN
    b = rj.simulate(market(px), {20: [0], 60: [1, 2]}, np.zeros(260), 0, 259, 0.003, "D2")
    assert b.unfilled == 0 and b.unfilled_weight == 0.0


def test_k5_an_unfilled_purchase_stays_in_bills():
    px = np.full((3, 60), 10.0)
    px[1, 21] = NAN                                                     # chosen at 20, no trade at 21
    b = rj.simulate(market(px), {20: [0, 1]}, np.full(60, 0.001), 0, 59, 0.0, "D1")
    assert b.unfilled == 1 and b.unfilled_weight == pytest.approx(0.5)
    w0 = 1.001 ** 21
    assert b.wealth[-1] == pytest.approx(w0 * 0.5 + w0 * 0.5 * 1.001 ** 38)


# ----------------------------------------------------------------------------- K6
def test_k6_random_names_have_no_excess_in_an_exchangeable_market():
    """Every name has the same law, so a book chosen without looking has the comparator's expected month. The tolerance
    is fixed here: four standard errors of the 400 books' mean monthly excess (measured on arithmetic monthly returns,
    where the expectation is exactly equal, not on compounded wealth)."""
    px = walk(120, 700, seed=21)
    m, bill = market(px), np.zeros(700)
    forms = list(range(30, 690, 21))
    ends = [f + 1 - 20 for f in forms]                                    # trade close to trade close: whole holding months
    everyone = rj.months_of(rj.simulate(m, {f: list(range(120)) for f in forms}, bill, 20, 699, 0.0, "D1").wealth, ends)
    g = np.random.Generator(np.random.PCG64(5))
    x = []
    for _ in range(400):
        picks = {f: [int(v) for v in g.permutation(120)[:30]] for f in forms}
        x.append(float((rj.months_of(rj.simulate(m, picks, bill, 20, 699, 0.0, "D1").wealth, ends) - everyone).mean()))
    assert abs(np.mean(x)) <= 4 * np.std(x, ddof=1) / math.sqrt(400)


def test_k6_a_known_turnover_costs_what_it_should():
    """Flat prices, two sets of 30 names in turn: the first purchase trades 1, each rebuild sells all and buys all, 2."""
    m, bill = market(np.full((60, 300), 10.0)), np.zeros(300)
    forms = list(range(10, 290, 21))
    sets = (list(range(30)), list(range(30, 60)))
    b = rj.simulate(m, {f: sets[i % 2] for i, f in enumerate(forms)}, bill, 0, 299, 0.003, "D1")
    assert b.wealth[-1] == pytest.approx((1 - 0.003) * (1 - 0.006) ** (len(forms) - 1), rel=1e-12)


# ----------------------------------------------------------------------------- K7
def test_k7_the_t_against_a_plain_reading():
    g = np.random.Generator(np.random.PCG64(2))
    x = g.normal(0.002, 0.03, 263)
    n, mean = 263, x.mean()
    e = x - mean
    s = sum(v * v for v in e) / n
    for k in range(1, 5):
        s += 2 * (1 - k / 5) * sum(e[i] * e[i - k] for i in range(k, n)) / n
    assert float(rj.newey_west_t(x)) == pytest.approx(mean / math.sqrt(s / n))
    assert float(rj.newey_west_t(np.zeros(20))) == 0.0


def test_k7_a_constant_series_proves_nothing():
    """ChatGPT's review of 2709814f: seven columns of +0.001 read a t of 3e16 and an adjusted p of 0.00002."""
    ix = rj.block_index(263, draws=499)
    t, p = rj.joint_test(np.full((7, 263), 0.001), ix)
    assert (t == 0).all() and (p == 1).all()
    g = np.random.Generator(np.random.PCG64(8))
    mixed = g.normal(0, 0.03, (7, 263))
    mixed[4] = 0.001
    t, p = rj.joint_test(mixed, ix)
    assert t[4] == 0 and p[4] > 0.5 and np.isfinite(t).all()


def test_k7_the_registered_index_is_pinned():
    import hashlib
    ix = rj.block_index(263)
    assert ix.shape == (49999, 263) and ix.dtype == np.dtype("<i4") and ix.flags["C_CONTIGUOUS"]
    assert hashlib.sha256(ix.tobytes()).hexdigest() == rj.INDEX_SHA256          # ChatGPT's own value, numpy 2.3.5


def test_k7_the_blocks():
    ix = rj.block_index(263, draws=4000)
    assert ix.shape == (4000, 263) and ix.min() == 0 and ix.max() == 262
    assert (ix == rj.block_index(263, draws=4000)).all()                 # the same blocks in every alternative
    step = (ix[:, 1:] - ix[:, :-1]) % 263
    assert 1 - (step == 1).mean() == pytest.approx(1 / 6, abs=0.005)      # geometric blocks with a mean of six months


def test_k7_the_adjusted_p():
    g = np.random.Generator(np.random.PCG64(4))
    ix = rj.block_index(263, draws=1999)
    noise = g.normal(0, 0.03, (7, 263))
    strong = noise.copy()
    strong[2] += 0.012                                                    # t about 6
    t, p = rj.joint_test(strong, ix)
    assert t[2] > 5 and p[2] == pytest.approx(1 / 2000) and p.shape == (7,)
    # the plain reading: the largest t of each draw, all columns on the same months
    c = strong - strong.mean(axis=1, keepdims=True)
    top = np.array([max(float(rj.newey_west_t(c[r, ix[i]])) for r in range(7)) for i in range(300)])
    t2, p2 = rj.joint_test(strong, ix[:300])
    assert p2 == pytest.approx([(1 + (top >= v).sum()) / 301 for v in t2])
    # under a true null a false pass at 5 % is rare across the seven together
    hits = 0
    for s in range(120):
        h = np.random.Generator(np.random.PCG64(100 + s)).normal(0, 0.03, (7, 263))
        hits += rj.joint_test(h, ix[:499])[1].min() <= 0.05
    assert hits / 120 < 0.12
    with pytest.raises(rj.Stop):
        rj.joint_test(np.full((7, 263), NAN), ix)


# ----------------------------------------------------------------------------- K8
def test_k8_a_fall_is_a_positive_share():
    assert rj.deepest_fall(np.array([1.0, 1.2, 0.84, 1.3])) == pytest.approx(0.30)
    assert rj.deepest_fall(np.array([1.0, 1.1, 1.2])) == 0.0


def test_k8_the_gate_and_its_equalities():
    up = np.full(263, 0.001)
    ok = rj.return_gate(2.7, 0.05, up, up, 0.08, 0.02, 132)
    assert all(ok.values()) and set(ok) == {"t", "p", "first_half", "second_half", "spy", "bills"}
    assert not rj.return_gate(2.69, 0.05, up, up, 0.08, 0.02, 132)["t"]
    assert not rj.return_gate(2.7, 0.0501, up, up, 0.08, 0.02, 132)["p"]
    half = up.copy()
    half[132:] = 0.0
    assert not rj.return_gate(3, 0.01, half, up, 0.08, 0.02, 132)["second_half"]
    assert not rj.return_gate(3, 0.01, up, np.zeros(263), 0.08, 0.02, 132)["spy"]
    assert not rj.return_gate(3, 0.01, up, up, 0.02, 0.02, 132)["bills"]


def test_k9_the_source_reads_and_writes_nothing():
    src = (ROOT / "scripts" / "research_joint.py").read_text(encoding="utf-8")
    assert src.isascii() and rj.__version__ == "0.4.1"
    for word in ("requests", "bigquery", "open(", "argparse", "print("):
        assert word not in src.lower().replace("opens ", ""), word
    assert rj.RETURN_RULES == ("A2", "A4", "B1", "B2", "B3", "B5", "B6") and "B7" not in rj.RETURN_RULES
    assert (rj.DRAWS, rj.BLOCK, rj.SEED, rj.LAGS) == (49999, 6.0, 20261216, 4)


# --------------------------------------------------------------------------- 0.2.0: histories that cross codes; exposure
def test_k10_a_price_from_a_second_code_is_ranked_exactly():
    """J16: 1.1 x 3 is 3.3 exactly, but the float64 product is 3.3000000000000003. The exact product ties with a stored
    3.3 and the dollar volume decides; read from the float64 it would not tie."""
    bridge, raw = 3.0, 1.1
    product = raw * bridge
    exact = F(repr(raw)) * F(repr(bridge))
    assert exact == F("3.3") and rj.exact(product) != exact
    px = np.full((3, 330), 3.0)
    px[0, 280], px[1, 280], px[2, 280] = product, 3.3, 2.9
    plain = market(px)
    held = rj.Market(plain.sessions, plain.codes, px, [0.3] * 3, {0: {280: exact}})
    liquidity = {0: F(1), 1: F(2), 2: F(3)}
    for rule in ("B1", "B2", "B3", "B4", "B5", "B7"):
        f = 280 + (21 if rule == "B1" else 0)
        got = rj.signal(rule, held, [0, 1, 2], f, liquidity, 3)
        assert got.index(1) < got.index(0), rule                       # a tie: the higher dollar volume first
    apart = rj.signal("B2", plain, [0, 1, 2], 280, liquidity, 3)
    assert apart == ([0, 1, 2] if rj.exact(product) > F("3.3") else [1, 0, 2])
    assert held.exact_last(0, 285) == F(3) and held.exact_last(0, 280) == exact
    px[0, 281:285] = NAN
    carried = rj.Market(plain.sessions, plain.codes, px, [0.3] * 3, {0: {280: exact}})
    assert carried.exact_last(0, 284) == exact                         # a carried price keeps its exact value


@pytest.mark.parametrize("bad", [{0: {280: F(4)}}, {0: {5: F(3)}}])
def test_k10_an_exact_price_must_match_its_stored_one(bad):
    px = np.full((2, 300), 3.0)
    px[0, 5] = NAN
    with pytest.raises(rj.Stop):
        rj.Market(days(300), ["A", "B"], px, [0.3, 0.3], bad)


def test_k10_a_haircut_is_a_share():
    px = np.full((2, 300), 3.0)
    for bad in ([0.3], [0.3, 1.2], [0.3, float("nan")]):
        with pytest.raises(rj.Stop):
            rj.Market(days(300), ["A", "B"], px, bad)


def test_k10_turnover_and_exposure():
    px = np.full((2, 260), 10.0)
    px[0, 40:] = NAN
    b = rj.simulate(market(px), {20: [0, 1], 60: [1], 150: [1]}, np.zeros(260), 0, 259, 0.0, "D1")
    assert b.trades == 3 and b.exposed == 1                             # provisional at the trade of 61, final at 151
    assert b.exposed_weight == pytest.approx(0.5) and b.turnover == pytest.approx(1.0 + 0.0 + 0.35 / 0.85)


@pytest.mark.parametrize("rule", rj.STOCK_RULES)
def test_k10_every_signal_reads_the_exact_products(rule):
    """The brute reading again, with many flat days and a quarter of the prices from a second code (bridge 3)."""
    g = np.random.Generator(np.random.PCG64(17))
    px = np.round(3.0 + np.cumsum(g.integers(-1, 2, (40, 300)), axis=1) * 0.3 / 3, 1).clip(0.3) * 1.0
    px = np.round(np.round(px / 3, 1) * 3, 1)
    px[g.random(px.shape) < 0.03] = NAN
    px[:, 0], px[:, 280] = 3.3, np.where(np.isnan(px[:, 280]), 3.3, px[:, 280])
    crossed = {}
    for n in range(0, 40, 2):
        for t in np.flatnonzero(~np.isnan(px[n]) & (g.random(300) < 0.5)):
            x = round(px[n, t] / 3, 1)
            crossed.setdefault(n, {})[int(t)] = rj.exact(x) * 3
            px[n, t] = x * 3.0
    plain = market(np.round(px, 1))
    m = rj.Market(plain.sessions, plain.codes, px, [0.3] * 40, crossed)
    names, L = list(range(40)), liq(40)
    for held in (8, 20):
        assert rj.signal(rule, m, names, 280, L, held) == brute(rule, m, names, 280, L, held)
        assert rj.signal(rule, m, names, 280, L, held) == rj.signal(rule, plain, names, 280, L, held)   # the same prices


def test_k10_one_price_from_two_codes_does_not_move_the_30_name_cutoff():
    """ChatGPT on 986b85e3: 6.6 and 2.2 x 3 are one price; B6 dropped another name of 151."""
    px = np.full((151, 300), 6.6)
    px[:, 0:29] = 6.0                                                    # B1: every name rose from 6.0 to 6.6, once
    px[0, 100:] = 6.6
    plain = market(px)
    odd = px.copy()
    odd[0, 29:200] = 2.2 * 3.0                                           # one false fall in the window, no rise to cancel it
    held = rj.Market(plain.sessions, plain.codes, odd, [0.3] * 151, {0: {t: F("6.6") for t in range(29, 200)}})
    names, L = list(range(151)), liq(151)
    assert 2.2 * 3.0 > 6.6
    assert int((odd[0, 29:260] < odd[0, 28:259]).sum()) == 1             # what plain floats would count as a fall
    for rule in ("B1", "B6"):
        assert rj.signal(rule, held, names, 280, L, 30) == rj.signal(rule, plain, names, 280, L, 30) == brute(rule, held, names, 280, L, 30)


def test_k8_the_gate_compares_to_twelve_decimals():
    """C6, and ChatGPT on e3b19ba8: a t of 2.7 - 2e-13 is 2.7."""
    x = np.full(20, 0.01)
    gate = lambda t, p: rj.return_gate(t, p, x, x, 0.05, 0.01, 10)  # noqa: E731
    assert gate(2.7 - 2e-13, 0.05 + 2e-13)["t"] and gate(2.7 - 2e-13, 0.05 + 2e-13)["p"]
    assert not gate(2.7 - 2e-12, 0.01)["t"] and not gate(3.0, 0.05 + 2e-12)["p"]


def test_k4_exposure_between_the_trades_is_counted():
    """ChatGPT on e3b19ba8: an exit that opens and closes within a month left no exposure at the trades."""
    px = np.full((2, 100), 10.0)
    px[0, 20:35] = NAN                                                   # provisional from session 29 to 34
    b = rj.simulate(market(px), {5: [0, 1], 60: [0, 1]}, np.zeros(100), 0, 99, 0.0, "D1")
    assert (b.provisional, b.restored, b.exposed) == (1, 1, 0)
    assert (b.exposed_name_sessions, b.exposed_sessions) == (6, 6) and b.exposed_most == pytest.approx(0.5)


def test_k10_the_sign_of_b1_is_exact():
    px = np.full((1, 300), 3.3)
    px[0, 259] = 1.1 * 3.0
    m = rj.Market(market(px).sessions, ["ZQ000.US"], px, [0.3], {0: {259: F("3.3")}})
    assert px[0, 259] > px[0, 28] and m.compare(0, 259, 28) == 0 and m.compare(0, 28, 259) == 0
    assert market(px).compare(0, 259, 28) == 1


def test_k10_two_exits_from_two_venues():
    """Design, section 8, item 4: the haircut belongs to the exit, not to the security."""
    px = np.full((2, 200), 10.0)
    px[0, 50:70] = px[0, 120:140] = px[1, 120:140] = NAN
    s = market(px)
    m = rj.Market(s.sessions, s.codes, px, [0.55, 0.55], None, {0: [(0, 0.3), (100, 0.55)]})
    v = m.mark(np.array([0, 1]), 0, 200, "D1")
    assert v[0, 58] == 10.0 and v[0, 59] == pytest.approx(7.0) and v[0, 69] == pytest.approx(7.0) and v[0, 70] == 10.0
    assert v[0, 129] == pytest.approx(4.5) and v[1, 129] == pytest.approx(4.5)
    later = rj.Market(s.sessions, s.codes, px, [0.55, 0.55], None, {0: [(100, 0.3)]})
    assert later.mark(np.array([0]), 59, 60, "D1")[0, 0] == pytest.approx(4.5)      # before the first known venue: the list's
    assert later.mark(np.array([0]), 129, 130, "D1")[0, 0] == pytest.approx(7.0)
    for bad in ({0: [(9, 0.3), (3, 0.5)]}, {0: [(3, 1.5)]}, {7: [(3, 0.5)]}):
        with pytest.raises(rj.Stop):
            rj.Market(s.sessions, s.codes, px, [0.55, 0.55], None, bad)


def test_k5_a_rebalance_that_moves_nothing_is_not_executed():
    m = market(np.full((2, 60), 10.0))
    b = rj.simulate(m, {5: [0, 1], 20: [0, 1], 30: [0]}, np.zeros(60), 0, 59, 0.0, "D1")
    assert (b.trades, b.executed) == (3, 2) and b.turnover == pytest.approx(2.0) and b.notional_items == [1.0, 0.0, 1.0]


def test_k10_a_flat_day_across_codes_is_not_a_rise():
    """ChatGPT on 986b85e3: 1.1 x 3 reads 3.3000000000000003 and turned a flat day into an up day in B6."""
    px = np.full((1, 300), 3.3)
    odd = {k: F("3.3") for k in range(60, 200, 7)}
    for k in odd:
        px[0, k] = 1.1 * 3.0
    plain = market(px)
    held = rj.Market(plain.sessions, plain.codes, px, [0.3], {0: odd})
    p = held.last[0, 28:260]
    assert rj.up_and_down(plain, 0, p, 28) == (20, 20) and rj.up_and_down(held, 0, p, 28) == (0, 0)
    px[0, 100] = 3.4                                                    # a real move stays one
    held = rj.Market(plain.sessions, plain.codes, px, [0.3], {0: odd})
    assert rj.up_and_down(held, 0, held.last[0, 28:260], 28) == (1, 1)
