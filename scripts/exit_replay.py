#!/usr/bin/env python3
"""scripts/exit_replay.py - would the system have sold? The Exit Plan's own rules on every past recommendation.

VERSION 1.0.0 (2026-12-22)

WHY
Owner, 22 Dec 2026 02:16 Riyadh: every recommendation, bought or not, is to be read as if it had really happened,
including whether the system would have sold it at a loss; and the rules of today are to be applied to the past data
and compared. paper_recommendations.py holds each buy for four weeks and sells it then. This is the first part of the
Replay Lab agreed with ChatGPT on 22 Dec: the same buys, one by one, sold by the rules the live Exit Plan uses now.

WHAT IT DOES (research; read only on the archive; nothing live reads it). Every value is in config/exit_replay_v1.json,
dated 22 Dec 2026 and agreed with ChatGPT before the first published run.
  For each recommendation of paper_recommendations (same episode, same entry open, same four weeks) the sessions are
  walked in their order:
    1. before the open: whoever held at the last close is paid the dividend in cash, less the tax withheld, and a split
       changes the number of shares. An ordinary dividend leaves the order at the broker at its price as traded; a split,
       a special dividend, or one above 3 % of the close before cancels it, and no stop works in that session.
       (Interactive Brokers' own rule for Good-Til-Canceled orders. The variant "rebased" moves the stop instead.)
    2. at the open: a sale or a half sale decided at the last close is done, on what is held;
    3. in the session: the stop working since that open fills when the low reaches it - at the stop, or at the open when it
       opens under it, less the slippage - whatever any rule would say at the close (a shock pause included);
    4. after the close: scripts/exit_plan.exit_levels(), the live function itself, on the bars known then and on that
       day's price basis, with the stop and the first target it carried; a stop it raises works from the next open, and
       no stop is ever lowered. The first stop comes from the bars before the entry only, on the basis of the entry's open.
  At the four weeks' exit open what is left is sold, as in the paper book; what was sold before waits as cash. Every
  execution pays its cost. An early sale never makes room for another recommendation.
  The result is set beside the four weeks held, beside SPY over the same days, and beside SPY held only as far as the
  position was open (half of it after a half sale; sold at the open where the stop filled at the open). SPY pays its
  withholding and no trading cost.

WHAT IT RESTS ON
  prices    the source that the paper book priced the buy in, and only while that source still gives the entry and the exit
            or mark that the book recorded.
  sessions  the exchange's calendar: from twenty traded days before the entry to the end every session is a bar, or a day
            without trading that a source or the book has shown. On such a day nothing fills and no rule is read.
  basis     the listed dividends and splits that the prices confirm, one by one. The adjusted close confirms them, as far as
            its four decimals can; it is no price here.

HOW IT IS READ
  exploratory   the formations from 30 Oct to 24 Dec 2026: partly seen before the rules of this test were fixed. A description.
  sealed        every later formation: counts only. The confirmation has not begun; what it needs first is in the registry.
  promise       a replay may propose; no live rule changes from it.

WHAT IT IS NOT
  - News, forecasts, tender offers, the owner's holds and the broker's other orders are not replayed: the price rules
    and the market-state rule only.
  - One name at a time: no cash, no size, no limit on names. The portfolio is the lab's next part.
  - What cannot be told is unresolved and counted by its cause, never guessed. Each comparison has its own number of pairs:
    a day that SPY lacks takes nothing from the shares' own.

GATES
  TFB_EXIT_REPLAY=off stops it. EODHD_API_KEY: the lists of dividends and splits, two requests a name. The log and the
  file hold counts and means only (no symbol).
"""
from __future__ import annotations

import argparse
import contextlib
import datetime as _dt
import hashlib
import inspect
import io
import json
import math
import os
import re
import statistics
import sys
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Callable, Collection, Dict, List, NamedTuple, Optional, Sequence, Tuple

ROOT = Path(__file__).resolve().parents[1]
for _p in (str(ROOT / "scripts"), str(ROOT)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

__version__ = "1.0.0"

REGISTRY = ROOT / "config" / "exit_replay_v1.json"
LOOKBACK = 20                               # traded days before the entry: the first stop's ATR and the 20-day average
HALF_UNIT = 1e-4                            # an adjusted close has four decimals; twice its half unit, for one made anew
SOURCES = ("deep", "research")              # the paper book's order; the daily tables have no days before the entry
NEVER = ("unfilled", "contradicted", "withdrawn", "pending")       # recommendations that were never a holding
HELD = ("open", "closed", "exit_unpriced", "open_unpriced")        # the book's own words for a buy that was filled
WITHHELD = ("price_conflict", "outcome_withdrawn", "halt_contradicts")          # the book's own doubts about its prices
_SYM = re.compile(r"^[A-Z0-9][A-Z0-9.\-]{0,19}\.US$")

Row = Tuple[_dt.date, Optional[float], float, float, float, float]          # day, open, high, low, close as traded; adjusted / close


class Unresolved(Exception):
    """What cannot be told; the words are counted in the report and never hold a symbol."""


class Event(NamedTuple):
    """What the open of a day brought to one share held at the close before."""
    cash: float = 0.0
    ratio: float = 1.0                      # the shares it has become
    kind: Optional[str] = None              # ordinary | unknown | special | above | split
    gross: float = 1.0                      # the change of the price basis: 1 - dividend / the close before; old / new
    day: Optional[_dt.date] = None          # as listed


def rows_of(raw: Sequence[Dict[str, Any]], halts: Collection[_dt.date] = (), whole: bool = True) -> List[Row]:
    """The usable days of one name, oldest first, without those in `halts`: finite prices above zero and a volume. The open and
    the close are trades, so a low or a high that misses one of them by a hair (0.01 %) is put there; by more, the bar is none.
    whole=False: what a holding needs that no stop watches, the close and its adjustment; the open is None where it is missing."""
    out: Dict[_dt.date, Row] = {}
    good = lambda *v: all(math.isfinite(q) and q > 0 for q in v)  # noqa: E731
    for r in raw:
        try:
            d = _dt.date.fromisoformat(str(r["date"])[:10])
            c, a, v = (float(r[k]) for k in ("close", "adj_close", "volume"))
            if not good(c, a, v) or d in halts:
                continue
            if whole:
                o, h, l = (float(r[k]) for k in ("open", "high", "low"))
                if good(o, h, l) and l <= min(o, c) * 1.0001 and h >= max(o, c) * 0.9999:
                    out[d] = (d, o, max(h, o, c), min(l, o, c), c, a / c)
                continue
        except (KeyError, TypeError, ValueError):
            continue
        o = _open(r)
        out[d] = (d, o, max(o or c, c), min(o or c, c), c, a / c)
    return [out[d] for d in sorted(out)]


def _open(r: Dict[str, Any]) -> Optional[float]:
    try:
        o = float(r["open"])
    except (KeyError, TypeError, ValueError):
        return None
    return o if math.isfinite(o) and o > 0 else None


def traded(price: Optional[float]) -> float:
    if price is None:
        raise Unresolved("no open on a day of a purchase or a sale")
    return price


def registry(path: Path = REGISTRY) -> Dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def rule_digest(names: Sequence[str]) -> str:
    """SHA-256 of the source of the live rule's functions, in the registered order."""
    from scripts import exit_plan as ep  # noqa: PLC0415
    return hashlib.sha256("\n".join(inspect.getsource(getattr(ep, n)) for n in names).encode("utf-8")).hexdigest()


def ways(reg: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    """The registered ways of execution: the primary one and, beside it, one change at a time."""
    x = reg["execution"]
    main = {"cost": x["cost_per_side"], "slip": x["stop_slippage"]["primary"], "keep": x["dividend_kept"],
            "orders": x["orders"]["primary"], "cancel": x["orders"]["cancelled_above"]}
    out = {"primary": main}
    out.update({f"stop slippage {100 * v:g}%": dict(main, slip=v) for v in x["stop_slippage"]["sensitivity"]})
    out.update({f"orders {v}": dict(main, orders=v) for v in x["orders"]["sensitivity"]})
    return out


# --------------------------------------------------------------------- dividends and splits
def events_of(dividends: Any, splits: Any, reg: Dict[str, Any]) -> Dict[str, Dict[_dt.date, Any]]:
    """The provider's two lists of one name: {"dividends": {ex-date: [(amount, kind)]}, "splits": {date: new per old}}.
    An amount that is no number above zero, or not in dollars, stays as None; so does a split without two numbers above
    zero, and a second one on the same day."""
    x = reg["execution"]["events"]
    kinds = {**{w.lower(): "ordinary" for w in x["ordinary"]}, **{w.lower(): "special" for w in x["special"]}}
    out: Dict[str, Dict[_dt.date, Any]] = {"dividends": {}, "splits": {}}
    for r in dividends:
        try:
            amount: Optional[Decimal] = Decimal(str(r.get("unadjustedValue")))
            amount = amount if amount.is_finite() and amount > 0 and str(r.get("currency") or "").strip().upper() == "USD" else None
        except InvalidOperation:
            amount = None
        kind = kinds.get(str(r.get("period") or "").strip().lower(), "unknown")
        out["dividends"].setdefault(_dt.date.fromisoformat(str(r["date"])[:10]), []).append((amount, kind))
    for r in splits:
        day = _dt.date.fromisoformat(str(r["date"])[:10])
        try:
            new, old = (float(v) for v in str(r.get("split")).split("/"))
            ratio: Optional[float] = new / old if all(math.isfinite(v) and v > 0 for v in (new, old)) else None
        except ValueError:
            ratio = None
        out["splits"][day] = None if day in out["splits"] else ratio
    return out


def happened(before: Row, now: Row, events: Dict[str, Dict[_dt.date, Any]], above: float) -> Event:
    """What came between two traded days. A listed event counts when the adjusted closes show it, and nothing else may be in
    them: more than their rounding is a step without a cause, and an event too small to be told from it is not confirmed."""
    a0, a1 = before[4] * before[5], now[4] * now[5]
    step, blur = before[5] / now[5], HALF_UNIT / a0 + HALF_UNIT / a1 + 1e-9
    days = [d for part in ("dividends", "splits") for d in events[part] if before[0] < d <= now[0]]
    if not days:
        if abs(step - 1.0) > blur:
            raise Unresolved("a step in the prices without a listed cause")
        return Event()
    if len(set(days)) > 1 or len(days) > 1:
        raise Unresolved("two events at one open")
    day = days[0]
    if day in events["splits"]:
        ratio = events["splits"][day]
        if ratio is None:
            raise Unresolved("a split that cannot be read")
        if abs(step - 1.0) <= blur or abs(step * ratio - 1.0) > blur + 1e-4 or abs(ratio - 1.0) <= 2 * blur + 2e-4:
            raise Unresolved("a split that the prices do not show")
        return Event(0.0, ratio, "split", 1.0 / ratio, day)
    paid = events["dividends"][day]
    if any(a is None for a, _k in paid):
        raise Unresolved("a dividend without an amount in dollars")
    total, close = sum((a for a, _k in paid), Decimal(0)), Decimal(repr(before[4]))
    cash, seen = float(total), before[4] * (1.0 - step)
    if seen <= blur * before[4] or cash >= before[4] or cash <= 2 * blur * before[4] or abs(seen - cash) > max(min(0.005, cash / 2), 0.02 * cash) + blur * before[4]:
        raise Unresolved("a dividend that the prices do not show")
    kinds = {k for _a, k in paid}
    over = total > Decimal(repr(above)) * close                                   # 3 % itself is not above it
    kind = "special" if "special" in kinds else "above" if over else "unknown" if "unknown" in kinds else "ordinary"
    return Event(cash, 1.0, kind, 1.0 - cash / before[4], day)


# --------------------------------------------------------------------- one recommendation
def held(rows: Sequence[Row], events: Dict[str, Dict[_dt.date, Any]], entry: _dt.date, end: _dt.date, due: bool, how: Dict[str, Any]) -> float:
    """The net return of one share bought at the entry open: sold at the open of `end` when the four weeks are over, else at
    its last close; dividends in cash, less the tax."""
    at = {r[0]: n for n, r in enumerate(rows)}
    if entry not in at or end not in at:
        raise Unresolved("no bar at the entry" if entry not in at else "no bar at the end")
    i, n, shares, cash = at[entry], at[end], 1.0, 0.0
    for m in range(i + 1, n + 1):
        e = happened(rows[m - 1], rows[m], events, how["cancel"])
        cash, shares = cash + shares * e.cash * how["keep"], shares * e.ratio
    return (cash + shares * traded(rows[n][1 if due else 4]) * (1.0 - how["cost"])) / (traded(rows[i][1]) * (1.0 + how["cost"])) - 1.0


def walk(symbol: str, rows: Sequence[Row], halts: Collection[_dt.date], events: Dict[str, Dict[_dt.date, Any]], entry: _dt.date, end: _dt.date,
         due: bool, sessions: Sequence[_dt.date], states: Dict[_dt.date, Dict[str, Any]], k: Dict[str, Any], how: Dict[str, Any]) -> Dict[str, Any]:
    """One share of one recommendation, sold by the rules. Every session is read when it comes, and nothing after a sale:
    what happens later cannot change it. {"net", "sold": None | stop | close, "half", "sold_on", "days",
    "first_stop_pct", "cancelled": {kind: orders the broker dropped}, "sales": [(day, part of the position, open | close)]}."""
    from scripts import exit_plan as ep  # noqa: PLC0415 - the live rule itself
    at = {r[0]: n for n, r in enumerate(rows)}
    if entry not in at:
        raise Unresolved("no bar at the entry")
    i = at[entry]
    if i < LOOKBACK:
        raise Unresolved("too few days before the entry")
    base, open_days = i - LOOKBACK, set(sessions)
    came: Dict[int, Event] = {}

    def arrive(n: int) -> Event:
        """The day n: every session since the traded day before it is known, and so is what its open brought."""
        if rows[n][0] not in open_days:
            raise Unresolved("a bar outside the exchange's sessions")
        if any(rows[n - 1][0] < d < rows[n][0] and d not in halts for d in sessions):
            raise Unresolved("a session without a bar")
        came[n] = happened(rows[n - 1], rows[n], events, how["cancel"])
        return came[n]

    def known(j: int, on: int) -> List[Tuple[Any, ...]]:
        """The bars to day j on the basis of day `on`, from the confirmed events to that day alone; a price that none of them
        touches stays as it is. As in the live plan a dividend paid to the holder counts net of its tax."""
        out, f = [], 1.0
        for m in range(on, base - 1, -1):
            if m <= j:
                out.append((rows[m][0], *(v * f for v in rows[m][1:5]), f))
            if m > base and came[m].kind:
                e = came[m]
                f *= e.gross if e.ratio != 1.0 or m <= i else 1.0 - how["keep"] * (1.0 - e.gross)
        return out[::-1]

    if rows[base][0] not in open_days:
        raise Unresolved("a bar outside the exchange's sessions")
    for n in range(base + 1, i + 1):
        arrive(n)
    fill, was = rows[i][1], [d for d in sessions if d < entry][-1:]
    if not was or was[0] not in states:
        raise Unresolved("no market state for the session before the entry")
    before = states[was[0]]
    level = ep.pick_levels(symbol, fill, known(i - 1, i), k, wide=ep._state_wide(before))
    if not level.get("ok"):
        raise Unresolved("no first stop")
    stop: Optional[float] = float(level["stop"])
    shares, left, cash, plan, prev = 1.0, 1.0, 0.0, "", {}
    out: Dict[str, Any] = {"sold": None, "half": False, "sold_on": None, "days": None, "first_stop_pct": level["dist_pct"], "cancelled": {}, "sales": []}

    def take(part: float, price: float, day: _dt.date, when: str) -> None:       # of what is held now
        nonlocal shares, left, cash
        cash += shares * part * price * (1.0 - how["cost"])
        out["sales"].append((day, left * part, when))
        shares, left = shares * (1.0 - part), left * (1.0 - part)

    for n in range(i, len(rows)):
        if rows[n][0] > end:
            break
        day, o, _h, low, close, _f = rows[n]
        e = arrive(n) if n > i else Event()
        if e.kind and e.day != day:
            raise Unresolved("an event on a day without trading")
        cash, shares = cash + shares * e.cash * how["keep"], shares * e.ratio        # whoever held at the close before is paid
        if due and day == end:
            break                                                  # the four weeks end at this open
        if plan == "all":
            take(1.0, o, day, "open")
            out.update(sold="close", sold_on=day, days=n - i)
            break
        if e.kind and how["orders"] == "rebased":
            stop *= e.gross
        elif e.kind == "unknown":
            raise Unresolved("a dividend of unknown kind")
        elif e.kind and e.kind != "ordinary":
            stop, out["cancelled"][e.kind] = None, out["cancelled"].get(e.kind, 0) + 1
        if plan == "half":
            take(0.5, o, day, "open")
            out["half"], plan = True, ""
        if stop is not None and low <= stop:
            take(1.0, min(stop, o) * (1.0 - how["slip"]), day, "open" if o <= stop else "close")       # later than the open: the hour is not known
            out.update(sold="stop", sold_on=day, days=n - i)
            break
        if day not in states:
            raise Unresolved("no market state on a day held")
        res = ep.exit_levels(symbol, fill, entry, known(n, n), {"state_now": states[day], "state_entry": before, "broker_stop": stop, "broker_stop_floor": stop},
                             prev, k, day)
        if not res.get("ok"):
            raise Unresolved("the rule could not read a day")
        done = prev.get("TP1 Before") == "yes" or res["action"] == "TAKE PROFIT"
        stop = float(res["stop"]) if stop is None else max(stop, float(res["stop"]))
        prev = {"StopNorm": stop / res["basis"], "Stop": stop, "TP1 Before": "yes" if done else "no"}
        plan = {"SELL": "all", "TAKE PROFIT": "" if out["half"] else "half"}.get(res["action"], "")
    if left > 1e-12:
        if end not in at:
            raise Unresolved("no bar at the end")
        take(1.0, rows[at[end]][1 if due else 4], end, "open" if due else "close")
    out["net"] = cash / (fill * (1.0 + how["cost"])) - 1.0
    return out


def index(spy: Sequence[Row], events: Dict[str, Dict[_dt.date, Any]], entry: _dt.date, sales: Sequence[Tuple[_dt.date, float, str]],
          how: Dict[str, Any]) -> float:
    """SPY bought at the entry open and sold part by part on the days of `sales`; its dividends in cash, no trading cost."""
    at = {r[0]: n for n, r in enumerate(spy)}
    if entry not in at or any(d not in at for d, _p, _w in sales):
        raise Unresolved("no SPY bar")
    i, last, shares, left, cash = at[entry], max(at[d] for d, _p, _w in sales), 1.0, 1.0, 0.0
    for n in range(i, last + 1):
        e = happened(spy[n - 1], spy[n], events, how["cancel"]) if n > i else Event()
        cash, shares = cash + shares * left * e.cash * how["keep"], shares * e.ratio
        for d, part, when in sales:
            if at[d] == n:
                cash, left = cash + shares * part * traded(spy[n][1 if when == "open" else 4]), left - part
    return cash / traded(spy[i][1]) - 1.0


def compare(r: Dict[str, Any], raw: Dict[Tuple[str, str], Sequence[Dict[str, Any]]], events: Dict[str, Dict[str, Any]], sessions: Sequence[_dt.date],
            states: Dict[_dt.date, Dict[str, Any]], k: Dict[str, Any], hows: Dict[str, Dict[str, Any]],
            daily: Dict[str, Sequence[str]]) -> Dict[str, Any]:
    """daily: the days without trading of each name in the committed daily tables, as the book read them.
    One recommendation of the paper book: held to its end, sold by the rules in each way of execution, SPY over the same
    days and as far as the position was open. Each stands alone: "why" has the cause of each one that cannot be told."""
    import paper_recommendations as pr  # noqa: PLC0415
    out: Dict[str, Any] = {**{q: r[q] for q in ("formation", "origin", "state")}, "episode": r["episode_id"], "why": {}, "sold": None, "half": False,
                           "days": None, "cancelled": {}, "ways": {}}
    keys = ("held", "rules", "spy", "spy_open")
    out.update({q: None for q in keys})

    def tell(key: str, what: Callable[[], Any]) -> Any:
        try:
            return what()
        except Unresolved as why:
            out["why"][key] = str(why)
            return None

    def every(why: str) -> Dict[str, Any]:
        out["why"] = {q: why for q in (*keys, *(n for n in hows if n != "primary"))}
        return out

    source, symbol, flags, closed = str(r.get("source")), r["symbol"], [str(x) for x in r.get("flags") or []], r["state"] == "closed"
    if r["state"] not in ("open", "closed"):
        return every("without a price in the paper book")
    if source not in SOURCES or not _SYM.match(symbol):
        return every("priced in a source without the days before")
    if set(flags) & {*WITHHELD, "out_" + source, "doubt_" + source}:
        return every("a price that the paper book doubts")
    entry, end = _dt.date.fromisoformat(r["entry"]), _dt.date.fromisoformat(r["marked_on"])

    def halted(name: str, role: str) -> set:
        """The days known to be without trading, before the entry too: a bar without volume in any source, the daily tables
        among them, or the book's own dated evidence."""
        head = f"halt_day_{role}_"
        days = {d for s in SOURCES for d in pr.Bars(raw.get((s, name)) or []).halts} | set(daily.get(name) or ()) | {x[len(head):] for x in flags if x.startswith(head)}
        return {_dt.date.fromisoformat(d) for d in days}

    halts, mine = halted(symbol, "stock"), raw.get((source, symbol)) or []
    own = (r["entry_px"], r["marked_on"], "o" if closed else "c", r["exit_px" if closed else "mark_px"], r["gross"])
    if pr.reading(pr.Bars(mine), r["entry"], own, [d.isoformat() for d in halts]) != "same":
        return every("not the prices that the paper book recorded")
    plain, main, lists = rows_of(mine, halts, whole=False), hows["primary"], events.get(symbol)
    if lists is None:
        return every("no list of dividends and splits")
    # the four weeks end at an open: nothing of that day after it is asked
    rows = [r_ for r_ in rows_of(mine, halts) if not closed or r_[0] != end] + [r_ for r_ in plain if closed and r_[0] == end]
    rows.sort(key=lambda r_: r_[0])
    out["held"] = tell("held", lambda: held(plain, lists, entry, end, closed, main))
    found = {n: tell("rules" if n == "primary" else n, lambda how=how: walk(symbol, rows, halts, lists, entry, end, closed, sessions, states, k, how))
             for n, how in hows.items()}
    rule = found["primary"]
    out["ways"] = {n: w["net"] if w else None for n, w in found.items() if n != "primary"}
    if rule:
        out.update(rules=rule["net"], **{q: rule[q] for q in ("sold", "half", "days", "cancelled")})

    def spy(sales: Sequence[Tuple[_dt.date, float, str]]) -> float:
        src = str(r.get("spy_source"))
        bars = raw.get((src, "SPY.US")) if src in SOURCES else None
        if not bars or r.get("spy") is None:
            raise Unresolved("no SPY in the paper book")
        b, got = pr.Bars(bars), rows_of(bars, halted("SPY.US", "spy"), whole=False)
        a, z = b.open_at(r["entry"]), b.open_at(r["marked_on"]) if closed else b.close_at(r["marked_on"])
        if a is None or z is None or abs(z / a - 1.0 - r["spy"]) > pr.rounding((b, r["entry"], r["marked_on"])):
            raise Unresolved("not the SPY that the paper book recorded")
        if events.get("SPY.US") is None:
            raise Unresolved("no list of SPY's dividends")
        return index(got, events["SPY.US"], entry, sales, main)

    out["spy"] = tell("spy", lambda: spy([(end, 1.0, "open" if closed else "close")]))
    out["spy_open"] = tell("spy_open", lambda: spy(rule["sales"])) if rule else None
    if not rule:
        out["why"]["spy_open"] = out["why"]["rules"]
    return out


# --------------------------------------------------------------------- what they say together
def _mean(v: Sequence[float]) -> Optional[float]:
    return sum(v) / len(v) if v else None


def beside(rows: Sequence[Dict[str, Any]], a: Callable[[Dict[str, Any]], Optional[float]], b: Callable[[Dict[str, Any]], Optional[float]]) -> Dict[str, Any]:
    """One comparison: the episodes that have both, and only them."""
    got = [(a(r), b(r)) for r in rows if a(r) is not None and b(r) is not None]
    out: Dict[str, Any] = {"n": len(got), "missing": len(rows) - len(got)}
    if got:
        gaps = [x - y for x, y in got]
        out.update(mean=_mean([x for x, _y in got]), beside=_mean([y for _x, y in got]), gap=_mean(gaps), median_gap=statistics.median(gaps),
                   better=sum(g > 1e-9 for g in gaps), worse=sum(g < -1e-9 for g in gaps))
    return out


def figures(rows: Sequence[Dict[str, Any]], others: Sequence[str]) -> Dict[str, Any]:
    """Counts and means of the holdings of one state, no symbol. Every registered comparison is there, also one without a pair."""
    key = lambda q: (lambda r: r[q])  # noqa: E731
    out: Dict[str, Any] = {"n": len(rows)}
    out["rules_held"], out["rules_spy"], out["rules_spy_open"], out["held_spy"] = (
        beside(rows, key(a), key(b)) for a, b in (("rules", "held"), ("rules", "spy"), ("rules", "spy_open"), ("held", "spy")))
    out["other_ways"] = {n: beside(rows, lambda r, n=n: r["ways"].get(n), key("held")) for n in others}
    both = [r for r in rows if r["rules"] is not None and r["held"] is not None]
    out["orders_cancelled"] = {kind: sum(r["cancelled"].get(kind, 0) for r in both) for kind in sorted({q for r in both for q in r["cancelled"]})}
    parts = {"stop": [r for r in both if r["sold"] == "stop"], "close": [r for r in both if r["sold"] == "close"],
             "half_only": [r for r in both if not r["sold"] and r["half"]], "kept": [r for r in both if not r["sold"] and not r["half"]],
             "lost_when_held": [r for r in both if r["held"] < 0], "gained_when_held": [r for r in both if r["held"] >= 0]}
    out["parts"] = {name: {"n": len(p), "sold": sum(bool(r["sold"]) for r in p), "mean_held": _mean([r["held"] for r in p]),
                           "mean_rules": _mean([r["rules"] for r in p]),
                           "median_days": statistics.median(r["days"] for r in p if r["sold"]) if any(r["sold"] for r in p) else None}
                    for name, p in parts.items()}
    return out


def report(rows: Sequence[Dict[str, Any]], weeks: Sequence[Dict[str, Any]], last_day: str, reg: Dict[str, Any]) -> Dict[str, Any]:
    """The registered description, and beside it every later formation in counts only. weeks: the scheduled formations with
    their status in the paper book, so that a week without a buy is not taken for a week without evidence."""
    spec = reg["sample"]
    out: Dict[str, Any] = {"script_version": __version__, "registry": reg["version"], "registered": reg["dated"], "last_day": last_day}
    first, last = spec["exploratory"]["first"], spec["exploratory"]["last"]
    for name, mine in (("exploratory", lambda f: first <= f <= last), ("sealed", lambda f: f > last)):
        eps = [r for r in rows if mine(r["formation"])]
        listed = [w for w in weeks if mine(w["formation"])]
        by: Dict[str, int] = {}
        for w in listed:
            by[w["status"]] = by.get(w["status"], 0) + 1
        real = [r for r in eps if r["state"] not in NEVER]
        named, bought = {r["formation"] for r in eps}, {r["formation"] for r in eps if r["state"] in HELD}
        why: Dict[str, Dict[str, int]] = {}
        for r in real:
            for key, cause in r["why"].items():
                why.setdefault(key, {})[cause] = why.setdefault(key, {}).get(cause, 0) + 1
        side: Dict[str, Any] = {"weeks": len(listed), "weeks_by_status": by,
                                **{f"weeks_without_a_{what}": sum(w["status"] == "final" and w["formation"] not in those for w in listed)
                                   for what, those in (("recommendation", named), ("holding", bought))},
                                "recommendations": len(eps), "holdings": sum(r["state"] in HELD for r in eps), "never_held": len(eps) - len(real),
                                "entry_not_known": sum(r["state"] not in HELD for r in real), "unresolved": why,
                                "states": {q: sum(r["state"] == q for r in real) for q in sorted({r["state"] for r in real})}}
        if name == "exploratory":
            others = [n for n in ways(reg) if n != "primary"]
            side.update({q: figures([r for r in real if r["state"] == q], others) for q in ("closed", "open")})
        out[name] = side
    out["before_the_sample"] = sum(r["formation"] < first for r in rows)
    return out


def lines(rep: Dict[str, Any], reg: Dict[str, Any]) -> List[str]:
    p = lambda v: "-" if v is None else f"{100 * v:+.2f}%"  # noqa: E731
    counts = lambda d: ", ".join(f"{n} {v}" for n, v in sorted(d.items())) or "none"  # noqa: E731
    out = []
    for name, note in (("exploratory", "a description"), ("sealed", "counts only; the confirmation has not begun")):
        side = rep[name]
        out.append(f"exit rules, {name} ({note}): {side['recommendations']} recommendations of {side['weeks']} weeks ({counts(side['weeks_by_status'])}; "
                   f"{side['weeks_without_a_recommendation']} without one, {side['weeks_without_a_holding']} without a holding), {side['holdings']} holdings, "
                   f"never one {side['never_held']}, entry not known {side['entry_not_known']}; {counts(side['states'])}")
        for state in ("closed", "open"):
            f = side.get(state) or {"n": 0}
            if not f["n"]:
                continue
            out.append(f"  {'four weeks over' if state == 'closed' else 'still open'}: {f['n']} holdings")
            for key, a, b in (("rules_held", "sold by the rules", "held"), ("rules_spy", "sold by the rules", "SPY"),
                              ("rules_spy_open", "sold by the rules", "SPY as far as open"), ("held_spy", "held", "SPY")):
                v = f[key]
                out.append(f"    {a} beside {b}: " + (f"{v['n']} pairs, {p(v['mean'])} and {p(v['beside'])}, the difference {p(v['gap'])}; better {v['better']}, "
                                                      f"worse {v['worse']}, the same {v['n'] - v['better'] - v['worse']}" if v["n"] else "no pair"))
            out.append("    the rules less held, another way: " + ", ".join(f"{n} {p(v.get('gap'))} ({v['n']} pairs)" for n, v in f["other_ways"].items()))
            if f["rules_held"]["n"]:
                lost, won = f["parts"]["lost_when_held"], f["parts"]["gained_when_held"]
                out.append(f"    of {lost['n']} that lost when held the rules sold {lost['sold']}: {p(lost['mean_held'])} became {p(lost['mean_rules'])}; "
                           f"of {won['n']} that did not they sold {won['sold']}: {p(won['mean_held'])} became {p(won['mean_rules'])}; "
                           f"orders cancelled at the broker: {counts(f['orders_cancelled'])}")
        for key, causes in side["unresolved"].items():
            out.append(f"  unresolved, {key}: {counts(causes)}")
    return out


# --------------------------------------------------------------------- from the archive and the provider
def sql_bars(p: str, d: str, symbols: Sequence[str], since: str) -> str:
    """Every price of the named shares from `since` in the two sources, as paper_recommendations chooses their rows."""
    if not symbols or not all(_SYM.match(s) for s in symbols) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", since):
        raise ValueError("a symbol or a day is not plain")
    names = ", ".join(f"'{s}'" for s in sorted(set(symbols)))
    cols = "CAST({t}date AS STRING) AS date, {t}open, {t}high, {t}low, {t}close, {t}adj_close, {t}volume"
    return f"""WITH ok AS (
  SELECT symbol, ARRAY_AGG(fetch_id ORDER BY fetched_at DESC, fetch_id DESC LIMIT 1)[OFFSET(0)] AS fetch_id
  FROM `{p}.{d}.research_fetches` WHERE status = 'ok' AND symbol IN ({names}) GROUP BY symbol),
deep AS (
  SELECT * FROM `{p}.{d}.symbol_bars_daily` WHERE date >= DATE '{since}' AND symbol IN ({names})
  QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol, date ORDER BY captured_at DESC) = 1)
SELECT 'deep' AS source, symbol, {cols.format(t="")} FROM deep
UNION ALL
SELECT 'research', b.symbol, {cols.format(t="b.")} FROM `{p}.{d}.research_stock_bars` b JOIN ok USING (symbol, fetch_id) WHERE b.date >= DATE '{since}'
UNION ALL
SELECT 'research', b.symbol, {cols.format(t="b.")} FROM `{p}.{d}.research_fund_bars` b JOIN ok USING (symbol, fetch_id) WHERE b.date >= DATE '{since}'"""


def lists_of(symbols: Sequence[str], since: str, get: Callable[[str, Dict[str, Any]], Any], reg: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    """The dividends and splits of each name since a day. get(path, params) -> the provider's answer. A name whose lists
    did not come, or do not read, is left out: its pairs are unresolved."""
    out: Dict[str, Dict[str, Any]] = {}
    for s in symbols:
        for _try in range(2):
            try:
                found = [get(f"{kind}/{s}", {"from": since}) for kind in ("div", "splits")]
                if all(isinstance(v, list) for v in found):
                    out[s] = events_of(*found, reg)
                    break
            except Exception:  # noqa: BLE001 - one name's lists; the count of unresolved pairs tells
                continue
    return out


def measure(recs: Sequence[Dict[str, Any]], weeks: Sequence[Dict[str, Any]], ask: Callable[[str], Sequence[Dict[str, Any]]],
            get: Callable[[str, Dict[str, Any]], Any], project: str, dataset: str, states: Dict[_dt.date, Dict[str, Any]],
            sessions: Callable[[str, str], Sequence[str]], last_day: str, reg: Dict[str, Any], daily: Dict[str, Sequence[str]]) -> Dict[str, Any]:
    """The report on the paper book's recommendations. Only a buy that the book itself filled is replayed, in the very
    source it was priced in, with the registered settings of the rule on every day of the past."""
    from scripts import exit_plan as ep  # noqa: PLC0415
    rule = reg["rule"]
    if rule_digest(rule["functions"]) != rule["functions_sha256"]:
        raise RuntimeError("the live rule's code is not the registered one: register it again before the next run")
    k = dict(rule["settings"], state_from=_dt.date.min)                        # nothing from the live switches
    filled = [r for r in recs if r.get("state") in ("open", "closed") and r.get("source") in SOURCES and _SYM.match(r["symbol"])]
    names = sorted({r["symbol"] for r in filled} | {"SPY.US"})
    raw: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
    events: Dict[str, Dict[str, Any]] = {}
    days: List[_dt.date] = []
    if filled:
        since = (_dt.date.fromisoformat(min(r["entry"] for r in filled)) - _dt.timedelta(days=60)).isoformat()
        for x in ask(sql_bars(project, dataset, names, since)):
            if str(x["date"])[:10] <= last_day:
                raw.setdefault((str(x["source"]), str(x["symbol"])), []).append(x)
        events = lists_of(names, since, get, reg)
        days = [_dt.date.fromisoformat(d) for d in sessions(since, last_day)]
    hows = ways(reg)
    rep = report([compare(r, raw, events, days, states, k, hows, daily) for r in recs], weeks, last_day, reg)
    # the test keeps its registered settings; a live switch that has moved away from them is said, never followed in silence
    live = ep.knobs()
    rep["live_rule_differs"] = sorted(n for n, v in rule["settings"].items() if live.get(n) != v and n not in rule["set_for_the_test"])
    return rep


def _out(text: str) -> None:
    print(f"[exit_replay v{__version__}] {text}", flush=True)


def main(argv: Optional[Sequence[str]] = None, session: Any = None, opener: Optional[Callable[..., Any]] = None,
         now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(_dt.timezone.utc)) -> int:
    ap = argparse.ArgumentParser(description="Every paper recommendation, held four weeks and sold by the Exit Plan's rules.")
    ap.add_argument("--out", default="exit_replay.json")
    args = ap.parse_args(argv)
    if os.environ.get("TFB_EXIT_REPLAY", "on").strip().lower() in ("off", "0", "false", "no"):
        _out("TFB_EXIT_REPLAY is off: nothing was read")
        return 0
    token = (os.environ.get("EODHD_API_KEY") or "").strip()
    try:
        import archive_market_series as ams
        import archive_symbol_deep as asd
        import paper_recommendations as pr
        from scripts import exit_plan as ep
        if not token:
            raise RuntimeError("EODHD_API_KEY is missing: no list of dividends")
        now, opener, reg = now_fn(), opener or ams._default_opener, registry()
        states = ep.read_states(now, opener)
        if not states.get("ok"):
            raise RuntimeError("the market's states were not read")
        tables = pr.Tables(session if session is not None else ams.make_session(), os.environ.get("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36"),
                       os.environ.get("TFB_BQ_DATASET", "tfb_archive"), os.environ.get("TFB_BQ_LOCATION", "US"))
        said = io.StringIO()                                                # its own summary has the later weeks' returns: not in this log
        with contextlib.redirect_stdout(said), contextlib.redirect_stderr(said):
            book = pr.one_run(tables, False, False, os.devnull, now, now_fn)       # the paper book read, never written
        rep = measure(book["recs"], book["weeks"], tables.query, lambda path, q: asd.eodhd_get(path, q, token, opener), tables.project, tables.dataset,
                      states["by_day"], pr._calendar(now)[0].sessions, book["last_day"], reg, book["halts"])
        Path(args.out).write_text(json.dumps(rep, sort_keys=True, separators=(",", ":")) + "\n", encoding="utf-8")
        for line in lines(rep, reg):
            _out(line)
        if rep["live_rule_differs"]:
            _out("live settings that differ from the registered ones: " + ", ".join(rep["live_rule_differs"]))
        return 0
    except Exception as exc:  # noqa: BLE001 - the public log never carries a symbol or the key
        text = f"{type(exc).__name__}: {exc}"
        text = re.sub(r"[A-Z0-9][A-Z0-9.\-]*\.US\b", "<symbol>", text.replace(token, "***") if token else text)
        _out("stopped: " + text[:300])
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
