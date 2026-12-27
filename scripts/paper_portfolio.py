#!/usr/bin/env python3
"""The executable paper portfolio: what the sealed decisions would have done with cash of their own. PURE; OBSERVE ONLY.

v1.0.1 (2026-12-27) - ONE POSITION A SECURITY. The registry's line is "One position a name. A name that is held is not bought again", and
the portfolio asked it of the letters: QQA-B.US was held, QQA.B.US was bought beside it on the next session, and the largest position was
told as 11 % of the equity while that one security was 22 % (ChatGPT's review of ef1a6536). What is held, and what one source decides
twice for a session, is now asked of the security (core/symbols/security.py, the rule that the plan and the receipt have). The prices, the
rows and their ids keep the letters of the decision; a portfolio without two spellings of one security is told as before, row for row.

v1.0.0 (2026-12-23) - WHY: config/operating_registry_v1.json (O1, section O3) asks for a portfolio that executes on paper what
the system decided before each session, with its own cash, positions, reservations and the whole life of an exit. The paper
book's arm A stays as it is for comparability; it decides a session's cash with that session's later prices.

WHAT: run() takes the orders of the sealed receipts (scripts/decision_receipt.py) and the prices, and walks the exchange's
sessions once, forward. In each session, in this order:
  1  what the last close knew: the equity, the cash, the places taken and the loss down to each working stop
  2  the open's events: a dividend in cash less its tax, a split; what the broker cancels leaves that session without a stop
  3  the orders of the session reserve, in the plan's order, their cash at the limit with the commission, their place, their exposure
     and their planned loss, all on what the last close knew: a sale at this open frees nothing for a purchase at this open, and
     an order that does not fill keeps its reservation for the session. An order is made smaller until every line of LIMITS holds,
     and is turned away with the first line that not even one share meets. A purchase that the plan withdrew before the open is none
  4  at the open: sales decided at the last close; a stop that the open is under
  5  the DAY limit orders: at the open when it is at or under the limit; else at the limit when the low is strictly under it.
     An open at or under the stop: bought at the open and sold at once, less the slippage, with both commissions
  6  the stops in the session, the buy day's included (its low counts, whether it came before or after the fill)
  7  after the close: scripts/exit_plan.exit_levels(), the live rule itself. A stop never falls; a new one works from the next open
Every figure of a session uses nothing of a later one, and a price is asked for only where the session needs it. The events, the
price basis and the days without trading are scripts/exit_replay.py's own functions. Money is exact (Decimal).
WHAT CANNOT BE TOLD ends the simulation: the first unresolved order or position is said, and nothing of a later session is. Cash or
a place whose state is not known is never free for another purchase, and a later performance is not claimed. When the evidence comes,
a later run goes on from there.

RETURNS rows for an append-only ledger, with one row for each close: the cash, every position with its price and the equity. A
row's id is made of what it is about and not of its figures, so a later run that finds another figure under the same id has found a
restatement (differences()), and never writes over the first.
NOT HERE: reading or writing anything, the owner's fills, names that were passed over (O5). ROLLBACK: git revert.
"""
from __future__ import annotations

import datetime as _dt
import hashlib
import json
import math
import statistics
import sys
from pathlib import Path
from decimal import Decimal, localcontext
from fractions import Fraction
from typing import Any, Callable, Collection, Dict, List, NamedTuple, Optional, Sequence, Tuple

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from core.symbols.security import security_key  # noqa: E402 - the shared rule: one word for every spelling of one security
from scripts import exit_replay as xr  # noqa: E402
from scripts import us_sessions  # noqa: E402

__version__ = "1.0.1"
SOURCES = ("primary", "rebound_list")
LIQUIDITY_DAYS = 20
RULES = {"slip": 0.002, "keep": 0.7, "cancel": 0.03, "floor_pct": 10.0, "share_of_volume": 0.001, "open_only": False,
         "fee_per_share": 0.0199, "fee_min": 1.99, "fee_vat_pct": 15.0, "sale_spread": 0.0}
# the portfolio's own lines, in per cent of the equity at the last close; None = no such line (config/operating_registry_v1.json, O4)
LIMITS: Dict[str, Optional[float]] = {"positions": 9, "name_pct": 12.0, "exposure_pct": None, "loss_pct": 1.5, "loss_all_pct": 8.0, "cost_pct": None,
                                      "suspend_dd_pct": None, "terminate_dd_pct": None}


class Name(NamedTuple):
    """One share's evidence: its traded days (exit_replay.rows_of), the volume of each, the verified days without trading, and
    the listed events (exit_replay.events_of; None = the lists did not come)."""
    rows: Sequence[xr.Row]
    volume: Dict[_dt.date, float]
    halts: Collection[_dt.date]
    events: Optional[Dict[str, Dict[_dt.date, Any]]]


class Market(NamedTuple):
    sessions: Sequence[_dt.date]
    names: Dict[str, Name]                                               # as the source gives them; run() makes them clean (clean())
    states: Dict[_dt.date, Dict[str, Any]]                               # market_regime's word for each session
    knobs: Dict[str, Any]                                                # the exit rule's settings


def D(v: Any) -> Decimal:
    return v if isinstance(v, Decimal) else Decimal(repr(float(v))) if isinstance(v, float) else Decimal(v)


def parts(ratio: float) -> Tuple[int, int]:
    """(new, old) of a split, as the whole numbers that the provider gave: its two numbers reach this program as their quotient. The
    fraction of the smallest terms with a denominator to a million is that quotient's own - two such fractions are never nearer to each
    other than a float tells apart - so 1 for 3 is a third and not 0.3333333333333333 (P1-5 of 81057265)."""
    f = Fraction(ratio).limit_denominator(10 ** 6)
    if not f or abs(float(f) - ratio) > 1e-12 * ratio:
        f = Fraction(repr(ratio))
    return f.numerator, f.denominator


def after_split(shares: int, ratio: float, price: Optional[float]) -> Tuple[int, Decimal]:
    """(the whole shares after a split, what the part of a share is paid at `price`). One rule for the portfolio and for a horizon."""
    new, old = parts(ratio)
    whole, left = divmod(shares * new, old)
    return whole, D(left) * D(xr.traded(price)) / D(old) if left else Decimal(0)


def fee_of(shares: Any, rules: Dict[str, Any]) -> Decimal:
    """The broker's tariff for one order: per share with a minimum, and the tax on it."""
    return max(D(rules["fee_min"]), D(rules["fee_per_share"]) * D(shares)) * (1 + D(rules["fee_vat_pct"]) / 100) if shares > 0 else Decimal(0)


def round_trip_fees(shares: int, rules: Dict[str, Any]) -> Tuple[Decimal, Decimal]:
    """The commissions of a purchase of `shares` with its sale under the tariff: (with the sale in one order, with the sale in the most
    orders that the exit plan makes of it). The first target sells half (shares // 2) where there is a half to sell and the rest goes in
    an order of its own - three charged orders; a single share is sold in one. Each order pays the tariff's minimum by itself."""
    buy, half = fee_of(shares, rules), shares // 2
    one = buy + fee_of(shares, rules)
    return one, (buy + fee_of(half, rules) + fee_of(shares - half, rules) if half >= 1 else one)


TARIFF = "infeasible under the tariff"


def _costly(n: int, o: Dict[str, Any], x: Dict[str, Any]) -> str:
    """'' when the commissions of `n` shares are under the way's ceiling on both paths of the sale, else why not. ChatGPT's ruling (before F1
    is frozen): "F1 tests the applicable single-sale and split-sale paths on the final quantity." A position of more than one share can
    leave in two sales (the first target sells half), and each order pays the minimum by itself. A ticket that no path of the tariff lets
    under the ceiling is turned away with that word: it says nothing of the name, for or against. The burden never rises with the
    shares: where the largest ticket is over the ceiling every smaller one is."""
    if x["cost_pct"] is None:
        return ""
    one, most = round_trip_fees(n, x)
    allowed = D(x["cost_pct"]) * D(n) * D(o["limit"]) / 100
    if one > allowed:
        return "the commissions are too large for the ticket: " + TARIFF
    return "the commissions are too large for the ticket where its sale takes two orders: " + TARIFF if most > allowed else ""


def feasibility(capital: Any, limits: Dict[str, Any], rules: Dict[str, Any]) -> Dict[str, Any]:
    """What the tariff's minimum leaves of a commission ceiling at the start, in the account's currency: the largest first ticket that
    the line of a name allows, what one purchase with two minimum-fee sales costs of it, and the smallest ticket that passes the ceiling
    with three charged orders and with two. `word` is TARIFF where no first ticket of more than one share can pass: a result that says
    nothing of the selection, for or against. None where the limits have no commission ceiling."""
    if limits.get("cost_pct") is None or limits.get("name_pct") is None:
        return {"word": None}
    least = fee_of(1, dict(rules, fee_per_share=0))                              # one order at the minimum, with its tax
    ticket, part = D(capital) * D(limits["name_pct"]) / 100, D(limits["cost_pct"]) / 100
    cents = lambda v: float(v.quantize(Decimal("0.01"), rounding="ROUND_CEILING"))  # noqa: E731
    return {"largest_first_ticket": float((ticket).quantize(Decimal("0.01"), rounding="ROUND_FLOOR")), "one_order_at_least": float(least),
            "purchase_and_two_sales_at_least": float(3 * least), "bp_of_the_largest_ticket": float((3 * least / ticket * 10000).quantize(Decimal("0.01"))),
            "ceiling_bp": float(part * 10000), "smallest_ticket_three_orders": cents(3 * least / part), "smallest_ticket_two_orders": cents(2 * least / part),
            "word": TARIFF if 3 * least > part * ticket else "feasible"}


def decisions_of(receipt: Dict[str, Any], source: str) -> List[Dict[str, Any]]:
    """The names of one source on a day of its own that was whole (BUY or NO BUY); a technical day or a source that is off has none."""
    part = (receipt.get("sources") or {}).get(source) or {}
    return list(part.get("decisions") or []) if part.get("day") in ("BUY", "NO BUY") else []


def orders_of(receipt: Dict[str, Any], withdrawn: Optional[Dict[Tuple[str, str], str]] = None, rehearsal: bool = False) -> List[Dict[str, Any]]:
    """The orders of one sealed receipt: every BUY of either source, as it was first cut, in the plan's order. Each source has a day of
    its own: one whose evidence was not whole gives none, and the other keeps its orders. A rehearsal gives none unless it is asked for by name. A row without a whole number of shares, a
    limit or a stop under it is an order that is not valid, and says so. `withdrawn`: decision_receipt.withdrawals_of()."""
    out: List[Dict[str, Any]] = []
    if (receipt.get("class") == "of record") is rehearsal:
        return out
    for source in SOURCES:
        for n, d in enumerate(decisions_of(receipt, source), 1):
            if d.get("decision") != "BUY":
                continue
            r = d.get("original") or {}
            v = [_number(r.get(k)) for k in ("Qty", "Zone High", "Stop", "Rank")]
            qty, limit, stop, rank = v
            whole = qty is not None and qty >= 1 and qty == int(qty)
            fault = "" if whole and limit and stop and 0 < stop < limit else "the plan's row has no whole ticket"
            if not fault and str(r.get("Ccy") or "USD").strip().upper() != "USD":
                fault = "not in US dollars"
            sym = str(d.get("symbol") or "")
            out.append({"session": receipt["session"], "source": source, "symbol": sym, "rank": rank if rank is not None else float(n), "qty": int(qty) if whole else 0,
                        "limit": limit, "stop": stop, "fault": fault, "withdrawn": (withdrawn or {}).get((source, sym))})
    return sorted(out, key=lambda o: (o["source"], o["rank"], o["symbol"]))


def _number(v: Any) -> Optional[float]:
    try:
        x = float(str(v).replace(",", "")) if not isinstance(v, bool) and v is not None and str(v).strip() else None
    except ValueError:
        return None
    return x if x is not None and math.isfinite(x) else None


def clean(name: Name, sessions: Sequence[_dt.date]) -> Tuple[Name, List[_dt.date]]:
    """(the evidence without bars outside the exchange's sessions and without bars on a verified day without trading, the days on which
    a bar and such a day contradict each other: nothing is traded then)."""
    days, halts = set(sessions), set(name.halts)
    return name._replace(rows=[r for r in name.rows if r[0] in days and r[0] not in halts], halts=halts), sorted(r[0] for r in name.rows if r[0] in halts)


def liquid(name: Name, day: _dt.date, sessions: Sequence[_dt.date], rules: Dict[str, Any]) -> int:
    """The most a paper order may fill: a share of the median daily volume of the 20 completed sessions before `day`, on the
    share basis of `day`. A day without trading had a volume of none. A split counts only where the prices show it, and a step in
    the prices without a cause leaves the basis unknown. A session without evidence: unresolved."""
    before = [d for d in sessions if d < day][-LIQUIDITY_DAYS:]
    if len(before) < LIQUIDITY_DAYS or name.events is None:
        raise xr.Unresolved("too little volume before the session")
    at = {r[0]: n for n, r in enumerate(name.rows)}
    if any(d not in at and d not in name.halts for d in before):
        raise xr.Unresolved("a session without a bar")
    if any(d in name.events["splits"] for d in [*before, day] if d in name.halts):      # P1-2 of 81057265: told on its own date, not at the next trade
        raise xr.Unresolved("an event on a day without trading")
    out, ratio = [], 1.0
    days = [d for d in [*before, day] if d in at]
    if day not in at and any(d in name.events["splits"] for d in sessions if before[-1] < d <= day):
        raise xr.Unresolved("a split that the prices do not show")
    for d in reversed([*before, day]):
        if d != day:
            v = 0.0 if d in name.halts else name.volume.get(d)
            if v is None:
                raise xr.Unresolved("a session without a volume")
            out.append(v * ratio)
        if d in at and d != days[0]:
            ratio *= xr.happened(name.rows[at[d] - 1], name.rows[at[d]], name.events, rules["cancel"]).ratio
    return int(math.floor(statistics.median(out) * rules["share_of_volume"] + 1e-9))


class Position:
    """One purchase from its fill to its last share, by the live exit rule. Mirrors exit_replay.walk(), in whole shares."""

    def __init__(self, order: Dict[str, Any], shares: int, fill: float, day: _dt.date, market: Market):
        self.order, self.shares, self.fill, self.entry, self.market = order, shares, fill, day, market
        self.name = market.names[order["symbol"]]
        self.at = {r[0]: n for n, r in enumerate(self.name.rows)}
        self.i = self.at[day]
        self.stop: Optional[float] = float(order["stop"])
        self.plan, self.half, self.prev = "", False, {}                  # type: str, bool, Dict[str, Any]
        self.last, self.fault = float(self.name.rows[self.i][4]), ""
        self.came: Dict[int, xr.Event] = {}
        if self.i < xr.LOOKBACK:
            raise xr.Unresolved("too few days before the entry")
        self.base = self.i - xr.LOOKBACK
        if any(v is None for x in self.name.rows[self.base: self.i] for v in x[1:5]):
            raise xr.Unresolved("a day before the entry without all its prices")
        for n in range(self.base + 1, self.i + 1):
            self._arrive(n)
        was = [d for d in market.sessions if d < day][-1:]
        if not was or was[0] not in market.states:
            raise xr.Unresolved("no market state for the session before the entry")
        self.before = market.states[was[0]]

    def _arrive(self, n: int) -> xr.Event:
        rows, days = self.name.rows, self.market.sessions
        if self.name.events is None:
            raise xr.Unresolved("no list of dividends and splits")
        if any(rows[n - 1][0] < d < rows[n][0] and d not in self.name.halts for d in days):
            raise xr.Unresolved("a session without a bar")
        self.came[n] = xr.happened(rows[n - 1], rows[n], self.name.events, self.market.knobs["_cancel"])
        return self.came[n]

    def bar(self, day: _dt.date) -> Optional[xr.Row]:
        """The bar of a session held, whole or not; None on a verified day without trading. No evidence of either: unresolved."""
        if day in self.at:
            return self.name.rows[self.at[day]]
        if day in self.name.halts:
            return None
        raise xr.Unresolved("a session without a bar")

    def known(self, on: int, keep: float) -> List[Tuple[Any, ...]]:
        """The bars to day `on`, on that day's price basis: exit_replay.walk's own reading."""
        out, f = [], 1.0
        for m in range(on, self.base - 1, -1):
            out.append((self.name.rows[m][0], *(v * f for v in self.name.rows[m][1:5]), f))
            if m > self.base and self.came[m].kind:
                e = self.came[m]
                f *= e.gross if e.ratio != 1.0 or m <= self.i else 1.0 - keep * (1.0 - e.gross)
        return out[::-1]

    def after_close(self, day: _dt.date, keep: float) -> None:
        """The live rule on the closes known now: the stop and the action for the next open."""
        from scripts import exit_plan as ep  # noqa: PLC0415 - the live rule itself
        n = self.at[day]
        if day not in self.market.states:
            raise xr.Unresolved("no market state on a day held")
        info = {"state_now": self.market.states[day], "state_entry": self.before, "broker_stop": self.stop, "broker_stop_floor": self.stop}
        res = ep.exit_levels(self.order["symbol"], self.fill, self.entry, self.known(n, keep), info, self.prev, self.market.knobs, day)
        if not res.get("ok"):
            raise xr.Unresolved("the rule could not read a day")
        done = self.prev.get("TP1 Before") == "yes" or res["action"] == "TAKE PROFIT"
        self.stop = float(res["stop"]) if self.stop is None else max(self.stop, float(res["stop"]))
        self.prev = {"StopNorm": self.stop / res["basis"], "Stop": self.stop, "TP1 Before": "yes" if done else "no"}
        self.plan = {"SELL": "all", "TAKE PROFIT": "" if self.half else "half"}.get(res["action"], "")


def row_id(*about: Any) -> str:
    return hashlib.sha256("|".join(str(a) for a in about).encode("utf-8")).hexdigest()[:32]


class _End(Exception):
    """The first thing that cannot be told: the simulation goes no further."""


def _loss(shares: Any, at: Any, stop: Any, x: Dict[str, Any], fees: int) -> Decimal:
    """What is lost from the price `at` down to the working stop, with the slippage and `fees` commissions; never under zero."""
    return max(Decimal(0), D(shares) * (D(at) - D(stop) * (1 - D(x["slip"])))) + fees * fee_of(shares, x)


def _fits(n: int, o: Dict[str, Any], x: Dict[str, Any], known: Dict[str, Any]) -> str:
    """'' when an order of `n` shares keeps every line, else the first line it breaks. `known` is of the last close and of the orders
    that reserved before this one."""
    pct = lambda name: D(x[name]) * known["worth"] / 100  # noqa: E731
    cost, risk = D(n) * D(o["limit"]), _loss(n, o["limit"], o["stop"], x, 2)
    if x["positions"] is not None and known["places"] + 1 > x["positions"]:
        return "every place is taken"
    if cost + fee_of(n, x) > known["room"]:
        return "the cash over the floor pays no share"
    if x["name_pct"] is not None and cost > pct("name_pct"):
        return "the line of one name"
    if x["exposure_pct"] is not None and known["exposure"] + cost > pct("exposure_pct"):
        return "the line of the exposure in all"
    if x["loss_pct"] is not None and risk > pct("loss_pct"):
        return "the planned loss of one position"
    if x["loss_all_pct"] is not None and known["risk"] + risk > pct("loss_all_pct"):
        return "the planned loss in all"
    if x["terminate_dd_pct"] is not None and known["drawdown"] + known["risk"] + risk >= D(x["terminate_dd_pct"]) * known["capital"] / 100:
        return "the loss that is left before the end of the pilot"
    return ""


def run(source: str, orders: Sequence[Dict[str, Any]], market: Market, capital: float, through: _dt.date,
        rules: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """The portfolio of one source from the first order's session to `through`, or to the first thing that cannot be told. {"rows": the
    ledger, "values": {session: equity}, "exact": the same as they were calculated, "cash", "open": positions held, "whole": bool, "not_whole_from": session or None}."""
    with localcontext() as ctx:
        ctx.prec = 60
        return _run(source, orders, market, capital, through, rules)


def _run(source: str, orders: Sequence[Dict[str, Any]], market: Market, capital: float, through: _dt.date, rules: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    x = dict(RULES, **dict(LIMITS, **(rules or {})))
    used = {o["symbol"] for o in orders if o["source"] == source}
    made = {k: clean(v, market.sessions) for k, v in market.names.items() if k in used}
    market = market._replace(knobs=dict(market.knobs, _cancel=x["cancel"]), names={k: v[0] for k, v in made.items()})
    both = {k: set(v[1]) for k, v in made.items()}
    mine: Dict[str, List[Dict[str, Any]]] = {}
    seen = set()
    for o in sorted((o for o in orders if o["source"] == source), key=lambda o: (o["session"], o["rank"], o["symbol"])):
        if (o["session"], security_key(o["symbol"])) in seen:
            raise ValueError("one source decided one name twice for a session")
        seen.add((o["session"], security_key(o["symbol"])))
        mine.setdefault(o["session"], []).append(o)
    out: List[Dict[str, Any]] = []
    values: Dict[str, float] = {}
    exact: Dict[str, Decimal] = {}                                         # the same, as they were calculated: what a later size is taken of
    start = D(capital)
    cash, held, broken = start, [], None                                   # type: Decimal, List[Position], Optional[str]
    worth, best, over = start, Decimal(0), False                           # at the last close; the highest profit; the pilot has ended
    first = min((_dt.date.fromisoformat(s) for s in mine), default=None)
    days = [d for d in market.sessions if first is not None and first <= d <= through]
    lost = set(mine) - {d.isoformat() for d in market.sessions}
    if lost:
        raise ValueError("a decision for a day that is no session")

    def say(day: _dt.date, order: Dict[str, Any], event: str, **more: Any) -> None:
        key = row_id("O1", source, order["session"], order["symbol"], event, day.isoformat())
        out.append(dict({"id": key, "source": source, "decision_session": order["session"], "symbol": order["symbol"], "session": day.isoformat(),
                         "event": event}, **{k: float(v) if isinstance(v, Decimal) else v for k, v in more.items()}))

    def sell(p: Position, shares: int, price: Decimal, day: _dt.date, event: str, why: str) -> None:
        nonlocal cash
        fee = fee_of(shares, x)
        cash += D(shares) * price - fee
        p.shares -= shares
        say(day, p.order, event, shares=shares, price=price, commission=fee, left=p.shares, why=why)

    def end(day: _dt.date, order: Dict[str, Any], why: str, shares: int, p: Optional[Position] = None) -> None:
        nonlocal broken
        broken = day.isoformat()
        if p is not None:
            p.fault = why
        say(day, order, "unresolved", why=why, shares=shares)
        raise _End

    def session(s: _dt.date) -> None:
        nonlocal cash, held, worth, best, over                             # 1 what the last close knew
        known = {"worth": worth, "capital": start, "room": cash - worth * D(x["floor_pct"]) / 100, "places": len(held), "exposure": sum((D(p.shares) * D(p.last) for p in held), Decimal(0)),
                 "risk": sum((_loss(p.shares, p.last, p.stop, x, 1) for p in held if p.stop is not None), Decimal(0)), "drawdown": best - (worth - start)}
        names = {security_key(p.order["symbol"]) for p in held}            # 1.0.1: one position a security, however a decision spells it
        todays: List[Tuple[Position, Optional[xr.Row]]] = []
        for p in held:                                                     # 2 what the open brings to the holdings
            if s in both.get(p.order["symbol"], ()):
                say(s, p.order, "contradiction", why="a bar on a verified day without trading: nothing is traded")
            try:
                bar = p.bar(s)
                if bar is None and any(s in p.name.events[k] for k in ("dividends", "splits")):
                    # P1-2 of 81057265: told on the event's own date and before any reservation; it was told a session later,
                    # when another name had been bought beside a position that nobody could value
                    raise xr.Unresolved("an event on a day without trading")
                e = p._arrive(p.at[s]) if bar else xr.Event()
                if e.kind and e.day != s:
                    raise xr.Unresolved("an event on a day without trading")
                if bar is not None and bar[1] is None:
                    raise xr.Unresolved("a session without an open")
            except xr.Unresolved as why:
                end(s, p.order, str(why), p.shares, p)
            if e.cash:
                paid = D(p.shares) * D(e.cash) * D(x["keep"])
                cash += paid
                say(s, p.order, "dividend", amount=paid, shares=p.shares)
            if e.ratio != 1.0:
                p.shares, paid = after_split(p.shares, e.ratio, bar[1])     # a part of a share is paid in cash, at this open
                cash += paid
                say(s, p.order, "split", ratio=e.ratio, shares=p.shares, paid=paid)
                if not p.shares:                                           # nothing whole is left: the position ends with that payment
                    p.plan, p.fault = "", ""
                    say(s, p.order, "settled", shares=0, left=0, amount=paid, why="the split left no whole share")
            if e.kind == "unknown":
                p.fault = "a dividend of unknown kind"                     # it matters only to who still holds after this open
            elif e.kind and e.kind != "ordinary":
                p.stop = None
                say(s, p.order, "stop_cancelled", why=e.kind)
            todays.append((p, bar))
        bare = [p for p in held if p.shares and p.stop is None]            # a stop that this open cancelled protects nothing until the close sets it again (P1-1 of c138a6f8)
        # P1-3 of 81057265: a dividend of unknown kind on a position that is sold at this open. An ordinary one leaves its stop at the
        # broker and permits a purchase beside it; a special one cancels the stop and refuses it. Where that decides, nobody can tell.
        unsure = [p for p in held if p.shares and p.fault and p.plan == "all"] if x["loss_all_pct"] is not None or x["terminate_dd_pct"] is not None else []
        reserved: List[Tuple[Dict[str, Any], int]] = []                    # 3 reservations, before any price of this session
        opens = _opens(s)
        for o in mine.get(s.isoformat(), []):
            if o["fault"]:
                say(s, o, "not_valid", why=o["fault"])
                continue
            if o.get("withdrawn") and _dt.datetime.fromisoformat(o["withdrawn"]) < opens:
                say(s, o, "withdrawn", why="by the plan before the open", at=o["withdrawn"])
                continue
            why = ("the pilot has ended" if over else "the drawdown is at the line of the pause" if x["suspend_dd_pct"] is not None and
                   known["drawdown"] >= D(x["suspend_dd_pct"]) * start / 100 else "already held in this portfolio" if security_key(o["symbol"]) in names else
                   "a position has no working stop" if bare and (x["loss_all_pct"] is not None or x["terminate_dd_pct"] is not None) else "")
            if why:
                say(s, o, "turned_away", why=why, recommended=o["qty"])
                continue
            why = _fits(1, o, x, known)                                    # what the portfolio's own lines refuse asks nothing of the name's evidence (P1-2 of c138a6f8)
            if not why and x["cost_pct"] is not None:                      # ... and neither does what the tariff refuses of the largest ticket that they allow (P1-4 of 81057265)
                most = o["qty"]
                while _fits(most, o, x, known):
                    most -= 1
                why = _costly(most, o, x)
            if why:
                say(s, o, "turned_away", why=why, recommended=o["qty"])
                continue
            try:
                name = market.names.get(o["symbol"])
                if name is None:
                    raise xr.Unresolved("no prices for the name")
                cap = liquid(name, s, market.sessions, x)
            except xr.Unresolved as fault:
                end(s, o, str(fault), o["qty"])
            why = "the volume of the name is too small" if cap < 1 else ""
            n = min(o["qty"], cap)
            while not why and _fits(n, o, x, known):                       # every line is easier to keep with a share less
                n -= 1
            why = why or _costly(n, o, x)
            if why:
                say(s, o, "turned_away", why=why, recommended=o["qty"])
                continue
            if unsure:
                end(s, o, "a dividend of unknown kind decides whether a position beside it has a working stop", n)
            cost = D(n) * D(o["limit"])
            known["room"] -= cost + fee_of(n, x)
            known["places"] += 1
            known["exposure"] += cost
            known["risk"] += _loss(n, o["limit"], o["stop"], x, 2)
            say(s, o, "reserved", shares=n, recommended=o["qty"], limit=o["limit"], stop=o["stop"], volume_cap=cap)
            reserved.append((o, n))
        for p, bar in todays:                                              # 4 the open: sales decided at the last close, gaps
            if bar is None or not p.shares:
                continue
            if p.plan == "all":
                sell(p, p.shares, D(bar[1]) * (1 - D(x["sale_spread"])), s, "sold", "the exit rule at the last close")
                p.fault = ""
            elif p.fault:
                end(s, p.order, p.fault, p.shares, p)
            elif p.plan == "half":
                p.half = True
                if p.shares // 2:
                    sell(p, p.shares // 2, D(bar[1]) * (1 - D(x["sale_spread"])), s, "sold_half", "the first target at the last close")
                else:
                    say(s, p.order, "half_not_possible", shares=p.shares)
            p.plan = ""
            if p.shares and p.stop is not None and bar[1] <= p.stop:
                sell(p, p.shares, D(bar[1]) * (1 - D(x["slip"])), s, "stopped", "opened at or under the stop")
        for o, n in reserved:                                              # 5 the day's limit orders
            name = market.names[o["symbol"]]
            bar = next((r for r in name.rows if r[0] == s), None)
            if bar is None and s in name.halts:
                if s in both[o["symbol"]]:
                    say(s, o, "contradiction", why="a bar on a verified day without trading: nothing is traded")
                say(s, o, "not_filled", why="a day without trading", shares=n)
                continue
            if bar is None or bar[1] is None or (bar[1] > o["limit"] and bar[3] is None and not x["open_only"]):
                end(s, o, "a session without a bar" if bar is None else "a session without the prices that the order needs", n)
            fill = bar[1] if bar[1] <= o["limit"] else o["limit"] if not x["open_only"] and bar[3] < o["limit"] else None
            if fill is None:
                say(s, o, "not_filled", why="the price stayed at or above the limit", shares=n)
                continue
            fee = fee_of(n, x)
            cash -= D(n) * D(fill) + fee
            say(s, o, "bought", shares=n, price=fill, commission=fee, why="at the open" if bar[1] <= o["limit"] else "at the limit")
            if bar[1] <= o["stop"]:                                        # sold in the same breath: nothing else is asked of the name
                at = D(bar[1]) * (1 - D(x["slip"]))
                proceeds, cost = D(n) * at, fee_of(n, x)
                cash += proceeds - cost
                say(s, o, "stopped", shares=n, price=at, commission=cost, left=0, why="opened at or under the stop")
                continue
            try:
                p = Position(o, n, fill, s, market)
            except xr.Unresolved as fault:                                 # bought, but what follows cannot be told
                p = Position.__new__(Position)
                p.order, p.shares, p.fault, p.last, p.stop, p.plan = o, n, str(fault), bar[4], o["stop"], ""
                held.append(p)
                end(s, o, str(fault), n, p)
            held.append(p)
            todays.append((p, bar))
        for p, bar in todays:                                              # 6 the stops, 7 the rule at the close
            if bar is None or not p.shares:
                continue
            try:
                if bar[3] is None or bar[2] is None:
                    raise xr.Unresolved("a session without the prices that the stop needs")
                if p.stop is not None and bar[3] <= p.stop:
                    sell(p, p.shares, D(min(p.stop, p.fill if p.entry == s else bar[1])) * (1 - D(x["slip"])), s, "stopped", "in the session")
                    continue
                p.last, had = bar[4], p.stop
                p.after_close(s, x["keep"])
            except xr.Unresolved as fault:
                end(s, p.order, str(fault), p.shares, p)
            if had is None or p.stop > had:
                say(s, p.order, "stop_raised" if had is not None else "stop_placed", stop=p.stop)
            if p.plan:
                say(s, p.order, "to_sell", why=p.plan)
        held = [p for p in held if p.shares]
        worth = cash + sum((D(p.shares) * D(p.last) for p in held), Decimal(0))
        best = max(best, worth - start)
        over = over or (x["terminate_dd_pct"] is not None and best - (worth - start) >= D(x["terminate_dd_pct"]) * start / 100)
        values[s.isoformat()], exact[s.isoformat()] = float(worth), worth
        say(s, {"session": s.isoformat(), "symbol": ""}, "close", cash=cash, equity=worth, capital=start, ended=over, overnight=overnight(held, worth, x),
            positions=[{"symbol": p.order["symbol"], "shares": p.shares, "price": p.last, "stop": p.stop} for p in sorted(held, key=lambda p: p.order["symbol"])])
        if cash < 0:
            raise RuntimeError("the portfolio spent cash that it did not have")

    try:
        for s in days:
            session(s)
    except _End:
        pass
    return {"source": source, "rows": out, "values": values, "exact": exact, "cash": float(cash), "whole": broken is None, "not_whole_from": broken, "ended": over,
            "open": [{"symbol": p.order["symbol"], "shares": p.shares, "last": p.last, "stop": p.stop, "unresolved": p.fault} for p in held if p.shares],
            "script_version": __version__}


GAPS_PCT = (5, 10, 20)


def overnight(held: Sequence[Any], worth: Decimal, x: Dict[str, Any]) -> Dict[str, Any]:
    """What the portfolio carries into the next open, in per cent of its equity: all positions and the largest one; the loss down to the
    working stops with the slippage and the sale's commission (None = a position without a stop); and the loss when every position
    opens 5, 10 or 20 % under its last close, where a stop sells at the open and not at its own price. Reported, never a limit."""
    if worth <= 0:
        return {}
    pct = lambda v: float(round(100 * v / worth, 4))  # noqa: E731
    value = [D(p.shares) * D(p.last) for p in held]
    fees = [fee_of(p.shares, x) for p in held]
    bare = any(p.stop is None for p in held)
    stops = [max(Decimal(0), D(p.shares) * (D(p.last) - D(p.stop) * (1 - D(x["slip"]))) + f) for p, f in zip(held, fees)] if not bare else []

    def gap(g: int) -> Decimal:
        at = 1 - D(g) / 100
        return sum((v * D(g) / 100 + (v * at * D(x["slip"]) + f if p.stop is not None and D(p.last) * at <= D(p.stop) else 0)
                    for p, v, f in zip(held, value, fees)), Decimal(0))
    return {"exposure_pct": pct(sum(value, Decimal(0))), "largest_pct": pct(max(value, default=Decimal(0))), "to_the_stops_pct": None if bare else pct(sum(stops, Decimal(0))),
            "gap_pct": {str(g): pct(gap(g)) for g in GAPS_PCT}}


def _opens(day: _dt.date) -> _dt.datetime:
    h = us_sessions.hours(day)
    if h is None:
        raise ValueError("a session that the exchange's calendar does not have")
    return _dt.datetime(day.year, day.month, day.day, *h[0], tzinfo=us_sessions.NEW_YORK)


def differences(written: Sequence[Dict[str, Any]], now: Sequence[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    """What a later run finds against an append-only ledger of ONE portfolio: "add" the rows it does not hold. A row that is there with
    other figures is "restated", and one that is there and no longer comes is "gone": both are told, neither is written over. From the
    first session that changed, a row that is new may contradict one that stands: it is "against", never a plain addition."""
    text: Callable[[Any], str] = lambda r: json.dumps(r, sort_keys=True, separators=(",", ":"))  # noqa: E731
    old, new = {r["id"]: r for r in written}, {r["id"]: r for r in now}
    if len(old) != len(written) or len(new) != len(now):
        raise ValueError("one id twice")
    restated = [r for r in now if r["id"] in old and text(old[r["id"]]) != text(r)]
    gone, fresh = [r for r in written if r["id"] not in new], [r for r in now if r["id"] not in old]
    changed = min((r["session"] for r in [*restated, *gone]), default="9999")
    return {"add": [r for r in fresh if r["session"] < changed], "against": [r for r in fresh if r["session"] >= changed], "restated": restated, "gone": gone}
