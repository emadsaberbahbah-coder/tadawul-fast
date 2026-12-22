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
       no stop is ever lowered. The first stop comes from the bars before the entry only.
  At the four weeks' exit open what is left is sold, as in the paper book; what was sold before waits as cash. Every
  execution pays its cost. An early sale never makes room for another recommendation.
  The result is set beside the four weeks held, beside SPY over the same days, and beside SPY held only as far as the
  position was open (half of it after a half sale). SPY pays its withholding and no trading cost.

HOW IT IS READ
  exploratory   the replay's formations: partly seen before the rules of this test were fixed; a description.
  confirmation  the first 52 scheduled formation weeks from 31 Dec 2026: counts only, a description after 12, a review of
                coverage and execution at 26, one reading at 52. The sample is never extended.
  intervals     scheduled weeks drawn again in blocks of four in a row, and of eight, because holdings of neighbouring
                weeks overlap; a week without a recommendation counts as a week.
  promise       a replay may propose; no live rule changes from it.

WHAT IT IS NOT
  - News, forecasts, tender offers, the owner's holds and the broker's other orders are not replayed: the price rules
    and the market-state rule only.
  - One name at a time: no cash, no size, no limit on names. The portfolio is the lab's next part.
  - What cannot be told (a missing bar or market state, a dividend of unknown kind, a step in the prices without a
    listed cause, another outcome than the paper book's own) is unresolved and counted, never guessed. The reading is
    made again with each of them at the lowest result of the others, and with each of them at -10 points. A pass that
    either overturns is inconclusive.

GATES
  TFB_EXIT_REPLAY=off stops it. EODHD_API_KEY: the lists of dividends and splits, two requests a name. The log and the
  file hold counts and means only (no symbol).
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import os
import random
import re
import statistics
import sys
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

ROOT = Path(__file__).resolve().parents[1]
for _p in (str(ROOT / "scripts"), str(ROOT)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

__version__ = "1.0.0"

REGISTRY = ROOT / "config" / "exit_replay_v1.json"
LOOKBACK = 15                               # sessions before the entry the first stop's ATR needs
STILL = 1e-5                                # a smaller change of the price basis is no event; an adjusted close has four
CENT = 2e-4                                 # decimals, so the ratio of two of them moves by up to this much a dollar
SAME = 1e-4                                 # the held outcome is the paper book's own, or the pair is not used
SOURCES = ("deep", "research")              # the paper book's order; the daily tables have no days before the entry
NEVER = ("unfilled", "contradicted", "withdrawn", "pending")       # recommendations that were never a holding
_SYM = re.compile(r"^[A-Z0-9][A-Z0-9.\-]{0,19}\.US$")

Row = Tuple[_dt.date, float, float, float, float, float]          # day, open, high, low, close as given; adjustment factor


def rows_of(raw: Sequence[Dict[str, Any]]) -> List[Row]:
    """The usable days of one name, oldest first: every price above zero, the low and the high around them, a volume."""
    out: Dict[_dt.date, Row] = {}
    for r in raw:
        try:
            d = _dt.date.fromisoformat(str(r["date"])[:10])
            o, h, l, c, a, v = (float(r[k]) for k in ("open", "high", "low", "close", "adj_close", "volume"))
        except (KeyError, TypeError, ValueError):
            continue
        if min(o, h, l, c, a) > 0 and v > 0 and l <= min(o, c) * 1.0001 and h >= max(o, c) * 0.9999:
            out[d] = (d, o, h, l, c, a / c)
    return [out[d] for d in sorted(out)]


def as_known(rows: Sequence[Row], j: int) -> List[Tuple[Any, ...]]:
    """The bars to day j on day j's own basis, as the Exit Plan read them that evening."""
    f = rows[j][5]
    return [(d, o * g / f, h * g / f, l * g / f, c * g / f, g / f) for d, o, h, l, c, g in rows[: j + 1]]


def registry(path: Path = REGISTRY) -> Dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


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
class Unresolved(Exception):
    """What cannot be told; the words are counted in the report and never hold a symbol."""


def events_of(dividends: Any, splits: Any, reg: Dict[str, Any]) -> Dict[str, Dict[_dt.date, Any]]:
    """The provider's two lists of one name: {"dividends": {ex-date: [(amount, kind)]}, "splits": {date: new per old}}.
    An amount that is not a number above zero stays as None: the prices then cannot agree with it."""
    x = reg["execution"]["events"]
    kinds = {**{w.lower(): "ordinary" for w in x["ordinary"]}, **{w.lower(): "special" for w in x["special"]}}
    out: Dict[str, Dict[_dt.date, Any]] = {"dividends": {}, "splits": {}}
    for r in dividends:
        try:
            amount: Optional[float] = float(r.get("unadjustedValue"))
        except (TypeError, ValueError):
            amount = None
        kind = kinds.get(str(r.get("period") or "").strip().lower(), "unknown")
        out["dividends"].setdefault(_dt.date.fromisoformat(str(r["date"])[:10]), []).append((amount if amount and amount > 0 else None, kind))
    for r in splits:
        new, old = (float(v) for v in str(r["split"]).split("/"))
        day = _dt.date.fromisoformat(str(r["date"])[:10])
        out["splits"][day] = out["splits"].get(day, 1.0) * new / old
    return out


def happened(rows: Sequence[Row], n: int, events: Dict[str, Dict[_dt.date, Any]], above: float) -> Tuple[float, float, Optional[str]]:
    """What the open of day n brought to one share held at the close before: (cash, shares it has become, the event's
    kind: None | ordinary | unknown | special | above | split). The list and the prices must tell the same."""
    before, now = rows[n - 1], rows[n]
    step = before[5] / now[5]                                       # 1 - D / the close before; old / new for a split
    paid = [p for d, v in events["dividends"].items() if before[0] < d <= now[0] for p in v]
    ratio = 1.0
    for d, v in events["splits"].items():
        ratio *= v if before[0] < d <= now[0] else 1.0
    if paid and ratio != 1.0:
        raise Unresolved("a dividend and a split on one day")
    if ratio != 1.0:
        if abs(step * ratio - 1.0) > 0.01:
            raise Unresolved("a split and the prices disagree")
        return 0.0, ratio, "split"
    if paid:
        cash = sum(a for a, _k in paid if a is not None)
        if any(a is None for a, _k in paid) or abs(before[4] * (1.0 - step) - cash) > max(0.005, 0.02 * cash):
            raise Unresolved("a dividend and the prices disagree")
        kinds = {k for _a, k in paid}
        over = Decimal(repr(cash)) > Decimal(repr(above)) * Decimal(repr(before[4]))         # 3 % itself is not above it
        kind = "special" if "special" in kinds else "above" if over else "unknown" if "unknown" in kinds else "ordinary"
        return cash, 1.0, kind
    if abs(step - 1.0) > STILL + CENT / min(before[4], before[4] * before[5], now[4]):
        raise Unresolved("a step in the prices without a listed cause")
    return 0.0, 1.0, None


# --------------------------------------------------------------------- one recommendation
def walk(symbol: str, rows: Sequence[Row], events: Dict[str, Dict[_dt.date, Any]], entry: _dt.date, exit_day: Optional[_dt.date],
         states: Dict[_dt.date, Dict[str, Any]], k: Dict[str, Any], how: Dict[str, Any], sell: bool = True) -> Dict[str, Any]:
    """One share of one recommendation: {"state": closed | open, "net", "sold": None | stop | close, "half", "sold_on",
    "days", "first_stop_pct", "cancelled": {kind: orders the broker dropped}, "sales": [(day, part of the position, open |
    close)], "gross": the total return of the adjusted prices}. sell=False: held to the end, on the same bars."""
    from scripts import exit_plan as ep  # noqa: PLC0415 - the live rule itself
    at = {r[0]: n for n, r in enumerate(rows)}
    if entry not in at:
        raise Unresolved("no bar at the entry")
    i = at[entry]
    due = exit_day is not None and rows[-1][0] >= exit_day
    if due and exit_day not in at:
        raise Unresolved("no bar at the exit")
    if i < LOOKBACK:
        raise Unresolved("too few days before the entry")
    end = at[exit_day] if due else len(rows) - 1
    fill = rows[i][1]
    before = ep.state_before(states, entry)
    if not before:
        raise Unresolved("no market state at the entry")
    level = ep.pick_levels(symbol, fill, as_known(rows, i - 1), k, wide=ep._state_wide(before))
    if not level.get("ok"):
        raise Unresolved("no first stop")
    stop: Optional[float] = float(level["stop"])
    shares, left, cash, plan, prev = 1.0, 1.0, 0.0, "", {}
    out: Dict[str, Any] = {"sold": None, "half": False, "sold_on": None, "first_stop_pct": level["dist_pct"], "cancelled": {}, "sales": []}

    def take(part: float, price: float, day: _dt.date, when: str) -> None:       # of what is held now
        nonlocal shares, left, cash
        cash += shares * part * price * (1.0 - how["cost"])
        out["sales"].append((day, left * part, when))
        shares, left = shares * (1.0 - part), left * (1.0 - part)

    for n in range(i, end + 1):
        day, o, _h, low, _c, _f = rows[n]
        kind = None
        if n > i:
            pay, ratio, kind = happened(rows, n, events, how["cancel"])
            cash, shares = cash + shares * pay * how["keep"], shares * ratio     # whoever held at the close before is paid
        if due and n == end:
            break                                                  # the four weeks end at this open
        if not sell:
            continue
        if plan == "all":
            take(1.0, o, day, "open")
            out.update(sold="close", sold_on=day, days=n - i)
            break
        if kind and how["orders"] == "rebased":
            stop *= rows[n - 1][5] / rows[n][5]
        elif kind == "unknown":
            raise Unresolved("a dividend of unknown kind")
        elif kind and kind != "ordinary":
            stop, out["cancelled"][kind] = None, out["cancelled"].get(kind, 0) + 1
        if plan == "half":
            take(0.5, o, day, "open")
            out["half"], plan = True, ""
        if stop is not None and low <= stop:
            take(1.0, min(stop, o) * (1.0 - how["slip"]), day, "close")          # the hour is not known: the index at that close
            out.update(sold="stop", sold_on=day, days=n - i)
            break
        if day not in states:
            raise Unresolved("no market state on a day held")
        res = ep.exit_levels(symbol, fill, entry, as_known(rows, n),
                             {"state_now": states[day], "state_entry": before, "broker_stop": stop, "broker_stop_floor": stop}, prev, k, day)
        if not res.get("ok"):
            raise Unresolved("the rule could not read a day")
        done = prev.get("TP1 Before") == "yes" or res["action"] == "TAKE PROFIT"
        stop = float(res["stop"]) if stop is None else max(stop, float(res["stop"]))
        prev = {"StopNorm": stop / res["basis"], "Stop": stop, "TP1 Before": "yes" if done else "no"}
        plan = {"SELL": "all", "TAKE PROFIT": "" if out["half"] else "half"}.get(res["action"], "")
    last = rows[end]
    if left > 1e-12:
        take(1.0, last[1] if due else last[4], last[0], "open" if due else "close")
    price = last[1] if due else last[4]
    out.update(state="closed" if due else "open", net=cash / (fill * (1.0 + how["cost"])) - 1.0, last=last[0],
               gross=price * last[5] / (fill * rows[i][5]) * (1.0 - how["cost"]) / (1.0 + how["cost"]) - 1.0)
    return out


def index(spy: Sequence[Row], events: Dict[str, Dict[_dt.date, Any]], entry: _dt.date, sales: Sequence[Tuple[_dt.date, float, str]],
          how: Dict[str, Any]) -> float:
    """SPY bought at the entry open and sold part by part on the days of `sales`; its dividends in cash, no trading cost."""
    at = {r[0]: n for n, r in enumerate(spy)}
    if entry not in at or any(d not in at for d, _p, _w in sales):
        raise Unresolved("no SPY bar")
    i, shares, left, cash = at[entry], 1.0, 1.0, 0.0
    for n in range(i, max(at[d] for d, _p, _w in sales) + 1):
        if n > i:
            pay, ratio, _kind = happened(spy, n, events, how["cancel"])
            cash, shares = cash + shares * left * pay * how["keep"], shares * ratio
        for d, part, when in sales:
            if at[d] == n:
                cash, left = cash + shares * part * (spy[n][1] if when == "open" else spy[n][4]), left - part
    return cash / spy[i][1] - 1.0


def compare(r: Dict[str, Any], rows: Sequence[Row], events: Optional[Dict[str, Any]], spy: Sequence[Row], spy_events: Optional[Dict[str, Any]],
            states: Dict[_dt.date, Dict[str, Any]], k: Dict[str, Any], hows: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    """One recommendation of the paper book (episode_id, symbol, formation, origin, state, entry, exit as ISO days, net):
    held four weeks, sold by the rules in each way of execution, SPY beside both, over the same days."""
    one = {"episode": r["episode_id"], "formation": r["formation"], "origin": r["origin"]}
    entry, exit_ = _dt.date.fromisoformat(r["entry"]), _dt.date.fromisoformat(r["exit"]) if r.get("exit") else None
    main = hows["primary"]
    try:
        if events is None or spy_events is None:
            raise Unresolved("no list of dividends and splits")
        kept = walk(r["symbol"], rows, events, entry, exit_, states, k, main, sell=False)
        closed = kept["state"] == "closed"
        if closed and (r.get("state") != "closed" or r.get("net") is None or abs(kept["gross"] - r["net"]) > SAME):
            raise Unresolved("not the paper book's own return")
        rules = {name: walk(r["symbol"], rows, events, entry, exit_, states, k, how) for name, how in hows.items()}
        rule = rules["primary"]
        return {**one, "state": kept["state"], "held": kept["net"], "rules": rule["net"], "sold": rule["sold"], "half": rule["half"],
                "days": rule.get("days"), "cancelled": rule["cancelled"], "ways": {n: w["net"] for n, w in rules.items() if n != "primary"},
                "spy": index(spy, spy_events, entry, kept["sales"], main), "spy_open": index(spy, spy_events, entry, rule["sales"], main)}
    except Unresolved as why:
        return {**one, "state": "unresolved", "why": str(why), "was": r.get("state"), "book": r.get("net")}


# --------------------------------------------------------------------- what they say together
def _mean(v: Sequence[float]) -> Optional[float]:
    return sum(v) / len(v) if v else None


def interval(rows: Sequence[Dict[str, Any]], a: str, b: str, weeks: Sequence[str], block: int, reg: Dict[str, Any]) -> Dict[str, Any]:
    """The middle part of the mean of a - b when the scheduled weeks are drawn again in blocks of `block` in a row (the
    last week is followed by the first); a week's pairs stay together, a week without one counts as a week."""
    x, n = reg["intervals"], len(weeks)
    groups = [[r[a] - r[b] for r in rows if r["formation"] == w] for w in weeks]
    rng, means = random.Random(x["seed"]), []
    while len(means) < x["resamples"]:
        drawn: List[List[float]] = []
        while len(drawn) < n:
            first = rng.randrange(n)
            drawn += [groups[(first + q) % n] for q in range(block)]
        flat = [v for g in drawn[:n] for v in g]
        if flat:
            means.append(sum(flat) / len(flat))
    means.sort()
    cut = (1.0 - x["level"]) / 2.0
    return {"low": means[int(cut * len(means))], "high": means[int((1.0 - cut) * len(means)) - 1], "weeks": n, "block": block}


def figures(rows: Sequence[Dict[str, Any]], weeks: Sequence[str], reg: Dict[str, Any]) -> Dict[str, Any]:
    """Counts and means of the resolved pairs of one state, no symbol. weeks: the scheduled ones they came from."""
    out: Dict[str, Any] = {"n": len(rows), "weeks": len(weeks)}
    if not rows:
        return out
    for key in ("held", "rules", "spy", "spy_open"):
        out["mean_" + key] = _mean([r[key] for r in rows])
    for key in ("held", "rules"):
        out["median_" + key] = statistics.median(r[key] for r in rows)
        out["worst_" + key] = min(r[key] for r in rows)
        out["above_spy_" + key] = sum(r[key] > r["spy"] for r in rows)
    out["better"], out["worse"] = sum(r["rules"] > r["held"] + 1e-9 for r in rows), sum(r["rules"] < r["held"] - 1e-9 for r in rows)
    out["orders_cancelled"] = {kind: sum(r["cancelled"].get(kind, 0) for r in rows) for kind in sorted({q for r in rows for q in r["cancelled"]})}
    out["intervals"] = {f"rules less {b}": [interval(rows, "rules", b, weeks, x["weeks"], reg) for x in reg["intervals"]["blocks"]
                                            if len(weeks) >= x["least_weeks"]] for b in ("held", "spy", "spy_open")}
    out["other_ways"] = {n: _mean([r["ways"][n] for r in rows]) for n in rows[0]["ways"]}
    parts = {"stop": [r for r in rows if r["sold"] == "stop"], "close": [r for r in rows if r["sold"] == "close"],
             "half_only": [r for r in rows if not r["sold"] and r["half"]], "kept": [r for r in rows if not r["sold"] and not r["half"]],
             "lost_when_held": [r for r in rows if r["held"] < 0], "gained_when_held": [r for r in rows if r["held"] >= 0]}
    out["parts"] = {name: {"n": len(p), "sold": sum(bool(r["sold"]) for r in p), "mean_held": _mean([r["held"] for r in p]),
                           "mean_rules": _mean([r["rules"] for r in p]),
                           "median_days": statistics.median(r["days"] for r in p if r["sold"]) if any(r["sold"] for r in p) else None}
                    for name, p in parts.items()}
    return out


def verdict(closed: Sequence[Dict[str, Any]], lost: Sequence[str], weeks: Sequence[str], reg: Dict[str, Any]) -> Dict[str, Any]:
    """The registered reading, and the same with every unresolved episode (lost: their formations) at the lowest result
    of the resolved ones, and at the fixed one: accepted when all three pass, inconclusive when only the first does."""
    total, low = sum(r["rules"] - r["held"] for r in closed), min(r["rules"] - r["held"] for r in closed)
    out: Dict[str, Any] = {"unresolved": len(lost), "unresolved_share": len(lost) / (len(lost) + len(closed)),
                           "break_even": -total / len(lost) if lost else None}
    at = {"resolved": None, "unresolved_at_the_lowest": low, "unresolved_at_the_fixed": reg["measures"]["unresolved"]["fixed"]}
    for name, v in at.items():
        rows = closed if v is None else [*closed, *({"formation": f, "rules": v, "held": 0.0} for f in lost)]
        mean = sum(r["rules"] - r["held"] for r in rows) / len(rows)
        found = [interval(rows, "rules", "held", weeks, x["weeks"], reg) for x in reg["intervals"]["blocks"]]
        out[name] = {"mean": mean, "intervals": found, "passes": mean > 0 and all(v["low"] > 0 for v in found)}
    out["verdict"] = "not accepted" if not out["resolved"]["passes"] else "accepted" if all(out[n]["passes"] for n in at) else "inconclusive"
    return out


def report(rows: Sequence[Dict[str, Any]], weeks: Sequence[Tuple[str, Optional[str]]], last_day: str, reg: Dict[str, Any]) -> Dict[str, Any]:
    """The two samples apart. weeks: every scheduled formation with the exit day of its buys. The confirmation is its first
    52 scheduled weeks: counts, then a description, then one reading when all of them have closed."""
    out: Dict[str, Any] = {"script_version": __version__, "registry": reg["version"], "registered": reg["dated"], "last_day": last_day}
    used, exits = 0, dict(weeks)
    rows = [r if r["state"] != "open" or not (exits.get(r["formation"]) or "9999") <= last_day else          # its last days are missing
            {**{k: r[k] for k in ("episode", "formation", "origin")}, "state": "unresolved", "why": "no price at the exit", "was": "open", "book": None}
            for r in rows]
    for name in ("exploratory", "confirmation"):
        spec = reg["sample"][name]
        mine = [(f, e) for f, e in weeks if spec["first"] <= f <= spec.get("last", "9999")][: spec.get("weeks")]
        names = {f for f, _e in mine}
        eps = [r for r in rows if r["origin"] == spec["origin"] and r["formation"] in names]
        used += len(eps)
        over = [f for f, e in mine if e is not None and e <= last_day]
        never = [r for r in eps if r["state"] == "never held"]
        lost = [r for r in eps if r["state"] == "unresolved"]
        why: Dict[str, int] = {}
        for r in lost:
            why[r["why"]] = why.get(r["why"], 0) + 1
        closed = [r for r in eps if r["state"] == "closed"]
        still = [r for r in eps if r["state"] == "open"]
        side: Dict[str, Any] = {"weeks": len(mine), "closed_weeks": len(over), "recommendations": len(eps), "never_held": len(never),
                                "closed_n": len(closed), "open_n": len(still), "unresolved": why, "unresolved_mean_held": _mean([r["book"] for r in lost if r["was"] == "closed" and r["book"] is not None])}
        if len(over) >= spec.get("describe_after", 0):
            side.update(closed=figures(closed, over, reg), open=figures(still, [f for f, _e in mine if f not in over and f <= last_day], reg))
        if spec.get("weeks") and len(over) == spec["weeks"] and closed:
            side["reading"] = verdict(closed, [r["formation"] for r in lost], over, reg)
        out[name] = side
    out["outside_both_samples"] = len(rows) - used
    return out


def lines(rep: Dict[str, Any], reg: Dict[str, Any]) -> List[str]:
    p = lambda v: "-" if v is None else f"{100 * v:+.2f}%"  # noqa: E731
    out = []
    for name in ("exploratory", "confirmation"):
        side, spec = rep[name], reg["sample"][name]
        note = "a description" if not spec.get("weeks") else "the registered reading" if "reading" in side else \
            f"no reading before {spec['weeks']} weeks have closed"
        out.append(f"exit rules, {name} ({note}): {side['recommendations']} buys of {side['weeks']} weeks, {side['closed_weeks']} of them closed; "
                   f"pairs closed {side['closed_n']}, open {side['open_n']}, unresolved {sum(side['unresolved'].values())}, never a holding {side['never_held']}")
        for state in ("closed", "open"):
            f = side.get(state) or {"n": 0}
            if not f["n"]:
                continue
            q = f["parts"]
            out.append(f"  {'four weeks over' if state == 'closed' else 'still open'}: {f['n']} buys, held {p(f['mean_held'])}, sold by the rules "
                       f"{p(f['mean_rules'])}, SPY {p(f['mean_spy'])} (as far as open {p(f['mean_spy_open'])}); better {f['better']}, "
                       f"worse {f['worse']}, the same {f['n'] - f['better'] - f['worse']}")
            lost, won = q["lost_when_held"], q["gained_when_held"]
            out.append(f"    of {lost['n']} that lost when held the rules sold {lost['sold']}: {p(lost['mean_held'])} became {p(lost['mean_rules'])}; "
                       f"of {won['n']} that did not they sold {won['sold']}: {p(won['mean_held'])} became {p(won['mean_rules'])}")
            for what, found in f["intervals"].items():
                for v in found:
                    out.append(f"    {what}: 95% of redraws in blocks of {v['block']} of its {v['weeks']} weeks between {p(v['low'])} and {p(v['high'])}")
            out.append("    the rules another way: " + ", ".join(f"{n} {p(v)}" for n, v in f["other_ways"].items())
                       + "; orders cancelled at the broker: " + (", ".join(f"{n} {v}" for n, v in f["orders_cancelled"].items()) or "none"))
        if side["unresolved"]:
            out.append("  unresolved: " + ", ".join(f"{n} {v}" for n, v in sorted(side["unresolved"].items()))
                       + f"; the paper book's mean return of those that closed {p(side['unresolved_mean_held'])}")
        if "reading" in side:
            q = side["reading"]
            out.append(f"  READING by the registered criterion: {q['verdict']}; mean {p(q['resolved']['mean'])}, with every unresolved one at the lowest "
                       f"{p(q['unresolved_at_the_lowest']['mean'])}, at {p(reg['measures']['unresolved']['fixed'])} {p(q['unresolved_at_the_fixed']['mean'])}; "
                       f"unresolved {q['unresolved']} ({100 * q['unresolved_share']:.1f}% of the eligible), the mean is zero when they average {p(q['break_even'])}")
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


def measure(recs: Sequence[Dict[str, Any]], weeks: Sequence[Tuple[str, Optional[str]]], ask: Callable[[str], Sequence[Dict[str, Any]]],
            get: Callable[[str, Dict[str, Any]], Any], project: str, dataset: str, states: Dict[_dt.date, Dict[str, Any]],
            last_day: str, reg: Dict[str, Any]) -> Dict[str, Any]:
    """The report on the paper book's recommendations. Only a buy that the book itself filled is replayed, in the very
    source it was priced in, with the registered settings of the rule on every day of the past."""
    from scripts import exit_plan as ep  # noqa: PLC0415
    live = ep.knobs()
    k = dict(live, **reg["rule"]["settings"], state_from=_dt.date.min)
    filled = [r for r in recs if r.get("state") in ("open", "closed") and r.get("source") in SOURCES and _SYM.match(r["symbol"])]
    names = sorted({r["symbol"] for r in filled} | {"SPY.US"})
    raw: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
    events: Dict[str, Dict[str, Any]] = {}
    if filled:
        first = _dt.date.fromisoformat(min(r["entry"] for r in filled))
        for x in ask(sql_bars(project, dataset, names, (first - _dt.timedelta(days=60)).isoformat())):
            if str(x["date"])[:10] <= last_day:
                raw.setdefault((str(x["source"]), str(x["symbol"])), []).append(x)
        events = lists_of(names, first.isoformat(), get, reg)
    bars = {key: rows_of(v) for key, v in raw.items()}
    spy = max((bars.get((s, "SPY.US")) or [] for s in SOURCES), key=lambda v: v[-1][0] if v else _dt.date.min)
    hows, out, mine = ways(reg), [], {id(r) for r in filled}
    for r in recs:
        if id(r) in mine:
            out.append(compare(r, bars.get((r["source"], r["symbol"])) or [], events.get(r["symbol"]), spy, events.get("SPY.US"), states, k, hows))
        else:
            never = r.get("state") in NEVER
            out.append({"episode": r["episode_id"], "formation": r["formation"], "origin": r["origin"], "state": "never held" if never else "unresolved",
                        "was": r.get("state"), "book": r.get("net"), "why": "without a price in the paper book" if r.get("state") not in ("open", "closed")
                        else "priced in a source without the days before"})
    rep = report(out, weeks, last_day, reg)
    # the test keeps its registered rule; a live rule that has moved away from it is said, never followed in silence
    rep["live_rule_differs"] = sorted(n for n, v in reg["rule"]["settings"].items() if live.get(n) != v)
    if ep.__version__ != reg["rule"]["exit_plan_version"]:
        rep["live_rule_differs"].append(f"exit_plan {ep.__version__}")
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
        io = pr.Tables(session if session is not None else ams.make_session(), os.environ.get("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36"),
                       os.environ.get("TFB_BQ_DATASET", "tfb_archive"), os.environ.get("TFB_BQ_LOCATION", "US"))
        book = pr.one_run(io, False, False, os.devnull, now, now_fn)       # the paper book read, never written
        rep = measure(book["recs"], book["weeks"], io.query, lambda path, q: asd.eodhd_get(path, q, token, opener), io.project, io.dataset,
                      states["by_day"], book["last_day"], reg)
        Path(args.out).write_text(json.dumps(rep, sort_keys=True, separators=(",", ":")) + "\n", encoding="utf-8")
        for line in lines(rep, reg):
            _out(line)
        if rep["live_rule_differs"]:
            _out("the live rule is no longer the registered one: " + ", ".join(rep["live_rule_differs"]))
        return 0
    except Exception as exc:  # noqa: BLE001 - the public log never carries a symbol or the key
        text = f"{type(exc).__name__}: {exc}"
        text = re.sub(r"[A-Z0-9][A-Z0-9.\-]*\.US\b", "<symbol>", text.replace(token, "***") if token else text)
        _out("stopped: " + text[:300])
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
