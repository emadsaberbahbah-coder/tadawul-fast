#!/usr/bin/env python3
"""scripts/research_joint.py - the joint run of the research registry: the arithmetic (stage 1 of the build).

VERSION 0.4.1 (2026-12-22)

WHY
Owner, 22 Dec 2026 02:16 and 02:19 Riyadh: apply the rules to the past data as well and compare; look for the weakest
area and improve it. The weakest area is the choice of names: on the project's own weeks of records the choices do not
beat the names they were taken from. The research registry (config/research_registry_v1_0_4.json) froze seven Return
rules, B4 and the control B7 on 16 Dec, before any return, and its joint run (staging, step 4) is the first test of
selection with enough history. The design is docs/evidence/TFB_Research_Joint_Run_Design_v1_1_2026-12-22.md (J1-J17).

WHAT THIS STAGE HOLDS
Pure functions on arrays, tested on synthetic markets only: the seven stock signals (B1-B7), the monthly books with the
registry's exit lifecycle under D0, D1, D2 and the adverse comparison, the Newey-West t, the joint stationary bootstrap
and the Return gate. It reads no archive, writes nothing and has no command line: the check and the run are stage 2.

THE ARRAYS (Market)
  px[s, t]      the return price of security s on session t where it has a valid observation (a close and a volume
                above zero), else NaN. Sessions are SPY's stored dates.
  haircut[s]    D1's haircut of the security (0.30 or 0.55; J6) by the names list's venue
  venues        optional: a security's verified venues by date; an exit takes the haircut of the one in force on its
                last valid session, so two exits of one security can have two (0.3.0)
  crossed       optional: for a security whose history crosses codes, the exact price of each session that a second
                code gave, as the exact product of its stored decimal and its bridge (J16; 0.2.0)
Everything else is derived: the last valid price carried forward, and the count of consecutive sessions without one.

CONVENTIONS ADDED HERE
  J14  A provisional exit that becomes final turns into cash at the scheduled trade without a trading cost: nothing is
       traded. The cost of a trade is C1's: the rate times the notional traded at pre-trade wealth, and the traded
       positions and the bills are then scaled by (1 - cost / available wealth); locked holdings are not.
  J15  The bootstrap draws one matrix of uniforms and one of start months for all draws, in that order, from one PCG64
       generator (INDEX_SHA256 pins the 49,999 x 263 result, little-endian int32 in C order); a month opens a new block when it is the first or its uniform is under 1/6; blocks wrap.
  J17  B6's valid days are the sessions of its window with a valid observation; a price carried over a session the
       name did not trade is neither an up day, a down day nor a valid day. The direction of a day and the sign of
       B1 are exact, also between two codes (0.3.0).
  J16  A ranking is decided on float64 values, each with a bound on its rounding error; names whose intervals overlap
       are put in order by exact fractions, ties included, so the order equals the exact one everywhere (J8 as ruled by
       ChatGPT on 22 Dec 2026) without 100 million exact divisions. The bounds: a ratio of two prices less one is off
       by at most 4 units in the last place of 1 + |x|; a variance v of 252 such returns by at most 2 sqrt(v) e +
       e**2 + 600 u v with e = 1e-15 and u = 2**-53, taken here with a factor of four to spare.
"""
from __future__ import annotations

import datetime as _dt
import decimal
import math
from fractions import Fraction
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

import numpy as np

__version__ = "0.4.1"

Date = _dt.date
U = 2.0 ** -53
EXECUTED_TOLERANCE = 1e-12          # C6: a rebalance at or below this share of wealth is reported as not executed
SCENARIOS = ("D0", "D1", "D2")
RETURN_RULES = ("A2", "A4", "B1", "B2", "B3", "B5", "B6")      # the bootstrap's columns, in this order
STOCK_RULES = ("B1", "B2", "B3", "B4", "B5", "B6", "B7")
NAMES = 30
PROVISIONAL, FINAL = 10, 63                                     # sessions without a valid observation
LAGS, DRAWS, BLOCK, SEED = 4, 49999, 6.0, 20261216
INDEX_SHA256 = "dbb85c269a489c24ea99cb8bd301a72db71af414f9497fcfc77871b7de620c80"


class Stop(RuntimeError):
    """A stop whose message this script wrote."""


# --------------------------------------------------------------------- the market
class Market:
    def __init__(self, sessions: Sequence[Date], codes: Sequence[str], px: np.ndarray, haircut: Sequence[float],
                 crossed: Optional[Dict[int, Dict[int, Fraction]]] = None,
                 venues: Optional[Dict[int, List[Tuple[int, float]]]] = None):
        """haircut: one a row, by the names list's venue. venues: a row's verified venues as (from this session on, the
        haircut), in session order; an exit takes the one in force on its last valid session."""
        px = np.asarray(px, dtype=np.float64)
        if px.shape != (len(codes), len(sessions)):
            raise Stop("the price array does not match the names and the sessions")
        if list(sessions) != sorted(set(sessions)) or len(set(codes)) != len(codes):
            raise Stop("a session or a code is repeated or out of order")
        if np.isinf(px).any() or (px <= 0).any():
            raise Stop("a price is not a positive number")
        self.sessions, self.codes = list(sessions), list(codes)
        self.index = {d: i for i, d in enumerate(self.sessions)}
        self.row = {c: i for i, c in enumerate(self.codes)}
        self.px = px
        self.haircut = np.asarray(haircut, dtype=np.float64)
        n, t = px.shape
        if self.haircut.shape != (n,) or not ((self.haircut >= 0) & (self.haircut <= 1)).all():
            raise Stop("a haircut is missing or not a share")
        clock = np.arange(t, dtype=np.int32)[None, :]
        last = np.maximum.accumulate(np.where(np.isfinite(px), clock, np.int32(-1)), axis=1)
        self.last = np.where(last >= 0, np.take_along_axis(px, np.maximum(last, 0), axis=1), np.nan)   # last valid price
        self.gap = np.where(last >= 0, clock - last, np.int32(t + 1)).astype(np.int32)                 # 0: valid today
        self.venues = venues or {}
        for r, known in self.venues.items():
            if not 0 <= r < n or [s for s, _ in known] != sorted({s for s, _ in known}) or not all(0 <= h <= 1 for _, h in known):
                raise Stop("a venue is out of order or its haircut is not a share")
        self.crossed = crossed or {}
        for r, prices in self.crossed.items():
            for k, x in prices.items():
                if not math.isfinite(px[r, k]) or abs(float(x) - px[r, k]) > 4 * U * px[r, k]:
                    raise Stop("an exact price does not match its stored one")

    def exact_last(self, row: int, t: int) -> Fraction:
        """The last valid price on or before session t, exactly: the stored decimal, or its product with the bridge."""
        other = self.crossed.get(row)
        if other is not None:
            x = other.get(int(t - self.gap[row, t]))
            if x is not None:
                return x
        return exact(self.last[row, t])

    def compare(self, row: int, a: int, b: int) -> int:
        """1, 0 or -1: whether the last price on session a is above, equal to or below that on session b, exactly."""
        if row in self.crossed:
            x, y = self.exact_last(row, a), self.exact_last(row, b)
        else:
            x, y = self.last[row, a], self.last[row, b]             # two stored numbers compare as they are
        return int(x > y) - int(x < y)

    def cut(self, rows: np.ndarray, t0: int, t1: int) -> np.ndarray:
        """D1's haircut of each row at each close: of the venue known at its exit, the last valid session before it.
        One security can leave twice, from two venues (design, section 8, item 4)."""
        out = np.repeat(self.haircut[rows][:, None], t1 - t0, axis=1)
        for i, r in enumerate(rows):
            known = self.venues.get(int(r))
            if known:
                exit_at = np.arange(t0, t1) - self.gap[r, t0:t1]
                k = np.searchsorted([s for s, _ in known], exit_at, side="right") - 1
                out[i] = np.where(k >= 0, np.array([h for _, h in known])[np.maximum(k, 0)], out[i])
        return out

    def mark(self, rows: np.ndarray, t0: int, t1: int, scenario: str) -> np.ndarray:
        """The value of one unit of each row at the closes t0..t1-1: the last valid price, or the scenario's mark from
        the tenth session without one (J4, J5). A later valid price restores the name by itself."""
        g, p = self.gap[rows, t0:t1], self.last[rows, t0:t1]
        if scenario not in ("D0", "D1", "D2"):
            raise Stop("unknown scenario")
        if scenario == "D0" or not (g >= PROVISIONAL).any():
            return p
        return np.where(g >= PROVISIONAL, p * (1.0 - self.cut(rows, t0, t1)) if scenario == "D1" else p * 0.0, p)


# --------------------------------------------------------------------- exact values and rankings (J8, J16)
def exact(x: float) -> Fraction:
    """A stored number as the decimal it was given as (track A's C7)."""
    return Fraction(decimal.Decimal(repr(float(x))))


def ratio_bound(x: float) -> float:
    return 32.0 * U * (1.0 + abs(x))


def variance_bound(v: float) -> float:
    e = 1e-15
    return 4.0 * (2.0 * math.sqrt(max(v, 0.0)) * e + e * e + 600.0 * U * abs(v))


def ranked(names: Sequence[int], value: Dict[int, float], precise: Callable[[int], Any], liquidity: Dict[int, Fraction],
           code: Callable[[int], str], highest: bool, bound: Callable[[float], float] = ratio_bound) -> List[int]:
    """The names in rank order. Ties: the higher median dollar volume, then the code. float64 decides where the error
    intervals of two neighbours are apart; a run of overlapping intervals is ordered by exact values."""
    sign = -1.0 if highest else 1.0
    order = sorted(names, key=lambda n: (sign * value[n], code(n)))
    out: List[int] = []
    i = 0
    while i < len(order):
        reach = sign * value[order[i]] + bound(value[order[i]])
        j = i + 1
        while j < len(order) and sign * value[order[j]] - bound(value[order[j]]) <= reach:
            reach = max(reach, sign * value[order[j]] + bound(value[order[j]]))
            j += 1
        group = order[i:j]
        if len(group) > 1:
            keys = {n: precise(n) for n in group}
            group.sort(key=lambda n: (-keys[n] if highest else keys[n], -liquidity[n], code(n)))
        out += group
        i = j
    return out


def signal(rule: str, m: Market, names: Sequence[int], f: int, liquidity: Dict[int, Fraction], held: int = NAMES
           ) -> List[int]:
    """The rows a stock rule holds from the eligible names at formation session f. A lag counts sessions of the
    calendar, with the last price carried over a session a name did not trade (registry, track_b.lags)."""
    code = m.codes.__getitem__
    last = m.last

    def growth(a: int, b: int) -> Tuple[Dict[int, float], Callable[[int], Fraction]]:
        return ({n: last[n, a] / last[n, b] - 1.0 for n in names},
                lambda n: m.exact_last(n, a) / m.exact_last(n, b) - 1)

    for n in names:
        if not (m.gap[n, f] == 0 and f >= 252 and math.isfinite(last[n, f - 252])):
            raise Stop("a name is ranked without the history the eligibility rule asks for")
    if rule == "B1":
        v, x = growth(f - 21, f - 252)
        return ranked(names, v, x, liquidity, code, True)[:held]
    if rule in ("B2", "B5", "B7"):
        v, x = growth(f, f - {"B2": 126, "B5": 21, "B7": 63}[rule])
        return ranked(names, v, x, liquidity, code, rule == "B2")[:held]
    if rule == "B3":
        top = {n: float(np.max(last[n, f - 251:f + 1])) for n in names}      # a session without a trade carries its price


        def nearness(n: int) -> Fraction:
            high = exact(top[n]) if n not in m.crossed else max(m.exact_last(n, t) for t in range(f - 251, f + 1))
            return m.exact_last(n, f) / high
        return ranked(names, {n: last[n, f] / top[n] for n in names}, nearness, liquidity, code, True)[:held]
    if rule == "B4":
        v = {}
        for n in names:
            p = last[n, f - 252:f + 1]
            v[n] = float(np.var(p[1:] / p[:-1] - 1.0, ddof=1))
        return ranked(names, v, lambda n: variance([m.exact_last(n, t) for t in range(f - 252, f + 1)]), liquidity, code,
                      False, variance_bound)[:held]
    if rule == "B6":
        v1, x1 = growth(f - 21, f - 252)
        fifth = ranked(names, v1, x1, liquidity, code, True)[:math.ceil(len(names) / 5)]
        score = {}
        for n in fifth:
            p = last[n, f - 252:f - 21 + 1]
            up, down = up_and_down(m, n, p, f - 252)
            s = m.compare(n, f - 21, f - 252)
            days = int((m.gap[n, f - 251:f - 21 + 1] == 0).sum())           # J17: a carried session is not a valid day
            score[n] = Fraction(s * (down - up), days) if days else Fraction(0)
        place = {n: i for i, n in enumerate(fifth)}               # B1's own order: its score, dollar volume, the code
        return sorted(fifth, key=lambda n: (score[n], place[n]))[:held]
    raise Stop("unknown stock rule")


def up_and_down(m: Market, row: int, p: np.ndarray, t0: int) -> Tuple[int, int]:
    """How many sessions close above and below the one before. Stored prices compare exactly as float64; where a second
    code gave a price, two values that rounding cannot tell apart are compared by their exact products (ChatGPT, on
    986b85e3: a flat day read as a rise)."""
    d = np.sign(p[1:] - p[:-1]).astype(np.int8)
    if row in m.crossed:
        for i in np.flatnonzero(np.abs(p[1:] - p[:-1]) <= 16 * U * p[1:]):
            d[i] = m.compare(row, t0 + int(i) + 1, t0 + int(i))
    return int((d > 0).sum()), int((d < 0).sum())


def variance(p: Sequence[Any]) -> Fraction:
    """The exact sample variance of the returns between consecutive prices (J8: only where intervals overlap)."""
    d = [x if isinstance(x, Fraction) else exact(x) for x in p]
    r = [d[i] / d[i - 1] - 1 for i in range(1, len(d))]
    mean = sum(r, Fraction(0)) / len(r)
    return sum(((x - mean) ** 2 for x in r), Fraction(0)) / (len(r) - 1)


# --------------------------------------------------------------------- the book
class Book:
    """One simulated book: wealth at every close, and what the registry asks to report."""

    def __init__(self) -> None:
        self.wealth: np.ndarray = np.zeros(0)
        self.cost_items: List[float] = []        # C6: summed with math.fsum, as track A does
        self.notional_items: List[float] = []
        self.turnover_items: List[float] = []    # the notional of each trade over the wealth before it
        self.weight_items: Dict[str, List[float]] = {"locked": [], "unfilled": [], "exposed": []}
        self.unfilled = self.locked_sales = self.provisional = self.restored = self.final = 0
        self.open_provisional = 0
        self.trades = self.executed = 0          # scheduled trades; those above 1e-12 of the wealth before them (C6)
        self.exposed = 0                         # provisional holdings, counted at each scheduled trade
        self.exposed_name_sessions = 0           # and at every close: names times sessions, the sessions with any,
        self.exposed_sessions = 0                # and the largest share of the book they were, at last prices
        self.exposed_most = 0.0
        self.held: Optional[List[Tuple[int, Tuple[int, ...]]]] = None       # when asked: (session, the rows held after its trade)
        self.exits: Optional[List[Tuple[int, int]]] = None                  # when asked: (row, the session its exit became provisional)

    cost = property(lambda self: math.fsum(self.cost_items))
    notional = property(lambda self: math.fsum(self.notional_items))
    turnover = property(lambda self: math.fsum(self.turnover_items))
    locked_weight = property(lambda self: math.fsum(self.weight_items["locked"]))
    unfilled_weight = property(lambda self: math.fsum(self.weight_items["unfilled"]))
    exposed_weight = property(lambda self: math.fsum(self.weight_items["exposed"]))   # at last prices, over all wealth there


def simulate(m: Market, picks: Dict[int, Sequence[int]], bill: np.ndarray, start: int, end: int, rate: float,
             scenario: str, trace: bool = False) -> Book:
    """Daily wealth at closes from session `start` (1 in bills) to `end`. picks: formation session -> the rows chosen at
    its close; they are traded at the close of the next session. bill[t]: the bills' return over session t.

    A position is units and the price path; its value is never the record of its existence, so a holding marked at zero
    is restored by its own later bar (ChatGPT, 22 Dec 2026). trace: the holdings after every trade, locked ones
    included, and each provisional exit are kept by row and session; no figure depends on it (0.4.1)."""
    b = Book()
    if trace:
        b.held, b.exits = [], []
    wealth = np.full(end - start + 1, np.nan)
    wealth[0] = 1.0
    cash, units = 1.0, {}                                       # row -> units (never dropped for being worth nothing)
    trades = {f + 1: list(p) for f, p in picks.items()}
    stops = sorted(t for t in trades if start < t <= end)
    if any(not start <= f < end for f in picks):
        raise Stop("a formation is outside the period")
    was: Dict[int, bool] = {}
    t = start
    for nxt in stops + [end]:
        if nxt > t:                                              # hold: sessions t+1 .. nxt, valued in one product
            growth = np.cumprod(1.0 + bill[t + 1:nxt + 1])
            value = cash * growth
            if units:
                rows = np.array(sorted(units))
                u = np.array([units[r] for r in rows])
                value = value + u @ m.mark(rows, t + 1, nxt + 1, scenario)
                gaps = m.gap[rows, t + 1:nxt + 1]
                open_ = gaps >= PROVISIONAL
                if open_.any():
                    at_last = u[:, None] * m.last[rows, t + 1:nxt + 1]
                    b.exposed_name_sessions += int(open_.sum())
                    b.exposed_sessions += int(open_.any(axis=0).sum())
                    b.exposed_most = max(b.exposed_most, float(((at_last * open_).sum(axis=0) / (cash * growth + at_last.sum(axis=0))).max()))
                for i, r in enumerate(rows):
                    prov = open_[i]
                    edge = np.diff(np.concatenate(([was.get(int(r), False)], prov)).astype(np.int8))
                    b.provisional += int((edge == 1).sum())
                    if b.exits is not None:
                        b.exits += [(int(r), t + 1 + int(k)) for k in np.flatnonzero(edge == 1)]
                    b.restored += int((edge == -1).sum())
                    was[int(r)] = bool(prov[-1])
            wealth[t - start + 1:nxt - start + 1] = value
            cash *= float(growth[-1])
            t = nxt
        if t not in trades or (t == end and t not in stops):
            continue
        cash, units = _trade(m, b, trades.pop(t), units, was, cash, t, rate, scenario)
        if b.held is not None:
            b.held.append((t, tuple(sorted(units))))
        value = cash + math.fsum(_worth(m, units, t, scenario).values())
        wealth[t - start] = value
    b.wealth = wealth
    b.open_provisional = sum(1 for r in units if was.get(r))
    return b


def _worth(m: Market, units: Dict[int, float], t: int, scenario: str) -> Dict[int, float]:
    """Each holding's units times its mark at the close of session t."""
    rows = sorted(units)
    if not rows:
        return {}
    return {r: units[r] * float(v) for r, v in zip(rows, m.mark(np.array(rows), t, t + 1, scenario)[:, 0])}


def _trade(m: Market, b: Book, chosen: Sequence[int], units: Dict[int, float], was: Dict[int, bool], cash: float, t: int,
           rate: float, scenario: str) -> Tuple[float, Dict[int, float]]:
    """One scheduled trade at the close of session t (registry: execution, lifecycle, C1; J5, J7, J14)."""
    if len(set(chosen)) != len(chosen):
        raise Stop("a name is chosen twice")
    value = _worth(m, units, t, scenario)
    for r in sorted(units):                                      # final: the mark becomes cash at this trade
        if m.gap[r, t] >= FINAL:
            cash += value.pop(r)
            units = {k: v for k, v in units.items() if k != r}
            was.pop(r, None)
            b.final += 1
    locked = sorted(r for r in units if m.gap[r, t] > 0)          # no executable price today, provisional ones included
    free = sorted(r for r in units if m.gap[r, t] == 0)
    held = math.fsum(value[r] for r in locked)
    avail = math.fsum([cash] + [value[r] for r in free])
    total = avail + held
    b.trades += 1
    at_last = {r: units[r] * float(m.last[r, t]) for r in units}
    prov = [r for r in units if m.gap[r, t] >= PROVISIONAL]
    if prov:
        b.exposed += len(prov)
        b.weight_items["exposed"].append(math.fsum(at_last[r] for r in prov) / math.fsum([cash, *at_last.values()]))
    target = {r: avail / len(chosen) for r in chosen} if chosen else {}
    funded = avail > 0                                            # with nothing to spend no purchase exists
    new: Dict[int, float] = {}
    for r, v in sorted(target.items()):
        if r in locked:
            continue                                              # stays as it is; its share stays in bills (J7)
        if not funded:
            continue
        if m.gap[r, t] > 0:
            b.unfilled += 1
            b.weight_items["unfilled"].append(v / total if total > 0 else 0.0)
            continue
        new[r] = v
    for r in locked:
        if r not in target:
            b.locked_sales += 1
            b.weight_items["locked"].append(value[r] / total if total > 0 else 0.0)
    moved = math.fsum(abs(new.get(r, 0.0) - (value[r] if r in free else 0.0)) for r in sorted(set(new) | set(free)))
    cost = rate * moved
    b.cost_items.append(cost)
    b.notional_items.append(moved)
    b.turnover_items.append(moved / total if total > 0 else 0.0)
    b.executed += int(b.turnover_items[-1] > EXECUTED_TOLERANCE)
    keep = 1.0 - cost / avail if avail > 0 else 1.0               # C1: the traded book and the bills pay it pro rata
    # The bills get the shares nobody took, counted and not subtracted: a difference of rounded amounts left 1e-16 of
    # cash, of either sign, in a book that had invested everything (ChatGPT's review of b8bdc189).
    rest = (avail / len(chosen) * (len(chosen) - len(new)) if new else avail) * keep
    out = {r: units[r] for r in locked}
    for r, v in new.items():
        out[r] = v * keep / float(m.px[r, t])
        was[r] = False
    for r in free:
        if r not in new:
            was.pop(r, None)
    return rest, out


def months_of(wealth: np.ndarray, ends: Sequence[int]) -> np.ndarray:
    """Monthly returns from daily wealth: ends holds the offsets of the month ends, the start's 0 first."""
    w = wealth[np.asarray(ends)]
    if not (w[:-1] > 0).all() or not (w[1:] >= 0).all():
        raise Stop("a month starts without wealth: it has no return")
    return w[1:] / w[:-1] - 1.0


def deepest_fall(wealth: np.ndarray) -> float:
    """The largest peak-to-trough fall as a positive share (0.30 is a fall of 30 %), as track A's max_drawdown gives it
    and its Protection gate reads it."""
    return float((1.0 - wealth / np.maximum.accumulate(wealth)).max())


# --------------------------------------------------------------------- statistics
def newey_west_t(x: np.ndarray, lags: int = LAGS) -> np.ndarray:
    """The mean over its Newey-West standard error (Bartlett weights) along the last axis. A constant series has no
    spread and proves nothing: its t is 0. It is recognised by its values, not by a rounded variance (ChatGPT's review
    of 2709814f: seven columns of +0.001 gave a t of 3e16)."""
    x = np.asarray(x, dtype=np.float64)
    n = x.shape[-1]
    flat = x.max(axis=-1) == x.min(axis=-1)
    mean = x.mean(axis=-1, keepdims=True)
    e = np.where(flat[..., None], 0.0, x - mean)
    s = (e * e).sum(axis=-1) / n
    for k in range(1, lags + 1):
        s = s + 2.0 * (1.0 - k / (lags + 1.0)) * (e[..., k:] * e[..., :-k]).sum(axis=-1) / n
    se = np.sqrt(np.maximum(s, 0.0) / n)
    with np.errstate(divide="ignore", invalid="ignore"):
        return np.where(se > 0, mean[..., 0] / se, 0.0)


def block_index(n: int, draws: int = DRAWS, block: float = BLOCK, seed: int = SEED) -> np.ndarray:
    """J15: the months each draw takes, [draws, n]."""
    g = np.random.Generator(np.random.PCG64(seed))
    new = g.random((draws, n)) < 1.0 / block
    first = g.integers(0, n, size=(draws, n))
    new[:, 0] = True
    at = np.maximum.accumulate(np.where(new, np.arange(n)[None, :], 0), axis=1)
    return ((np.take_along_axis(first, at, axis=1) + np.arange(n)[None, :] - at) % n).astype(np.int32)


def joint_test(columns: np.ndarray, index: np.ndarray, chunk: int = 2000) -> Tuple[np.ndarray, np.ndarray]:
    """(the t of each column, its adjusted p): each column centred at its own mean, the same months for all of them, the
    largest signed t of every draw. columns: [rules, months]."""
    x = np.asarray(columns, dtype=np.float64)
    if x.ndim != 2 or not np.isfinite(x).all() or index.shape[1] != x.shape[1]:
        raise Stop("the excess columns are not complete")
    t = newey_west_t(x)
    flat = x.max(axis=1) == x.min(axis=1)
    c = np.where(flat[:, None], 0.0, x - x.mean(axis=1, keepdims=True))      # a constant column is centred to exact zero
    over = np.zeros(len(x), dtype=np.int64)
    for i in range(0, len(index), chunk):
        top = newey_west_t(c[:, index[i:i + chunk]]).max(axis=0)
        over += (top[None, :] >= t[:, None]).sum(axis=1)
    return t, (1.0 + over) / (len(index) + 1.0)


def near_zero(x: float) -> float:
    """C6: every comparison of the gate is made on the difference rounded to 12 decimals."""
    return round(float(x), 12)


def return_gate(t: float, p: float, excess: np.ndarray, over_spy: np.ndarray, growth: float, bills: float, half: int
                ) -> Dict[str, bool]:
    """The registry's Return conditions on one rule's base case (or one alternative)."""
    def above(x: float) -> bool:                                  # a difference of zero is not above zero
        return near_zero(x) > 0
    return {"t": near_zero(float(t) - 2.7) >= 0, "p": near_zero(float(p) - 0.05) <= 0, "first_half": above(excess[:half].mean()),
            "second_half": above(excess[half:].mean()), "spy": above(over_spy.mean()), "bills": above(growth - bills)}
