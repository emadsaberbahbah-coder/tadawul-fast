#!/usr/bin/env python3
"""The executable paper portfolio: what the sealed decisions would have done with cash of their own. PURE; OBSERVE ONLY.

v1.0.0 (2026-12-23) - WHY: config/operating_registry_v1.json (O1, section O3) asks for a portfolio that executes on paper what
the system decided before each session, with its own cash, positions, reservations and the whole life of an exit. The paper
book's arm A stays as it is for comparability; it decides a session's cash with that session's later prices.

WHAT: run() takes the orders of the sealed receipts (scripts/decision_receipt.py) and the prices, and walks the exchange's
sessions once, forward. In each session, in this order:
  1  the open's events: a dividend in cash less its tax, a split; what the broker cancels leaves that session without a stop
  2  the orders of the session reserve, in the plan's order, their cash at the limit with the commission, on what was known at
     the last close: a sale at this open pays for no purchase at this open, and an order that does not fill keeps its
     reservation for the session
  3  at the open: sales decided at the last close; a stop that the open is under
  4  the DAY limit orders: at the open when it is at or under the limit; else at the limit when the low is strictly under it.
     An open at or under the stop: bought at the open and sold at once, less the slippage, with both commissions
  5  the stops in the session, the buy day's included (its low counts, whether it came before or after the fill)
  6  after the close: scripts/exit_plan.exit_levels(), the live rule itself. A stop never falls; a new one works from the next open
Every figure of a session uses nothing of a later one. The events, the price basis and the days without trading are
scripts/exit_replay.py's own functions.
What cannot be told is said and never guessed: the order or the position is "unresolved", keeps its reservation or its last
known value, and the portfolio is not whole from that session on.

RETURNS rows for an append-only ledger. A row's id is made of what it is about and not of its figures, so a later run that
finds another figure under the same id has found a restatement (differences()), and never writes over the first.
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
from typing import Any, Callable, Collection, Dict, List, NamedTuple, Optional, Sequence, Tuple

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import exit_replay as xr  # noqa: E402

__version__ = "1.0.0"
SOURCES = ("primary", "rebound_list")
LIQUIDITY_DAYS = 20
RULES = {"slip": 0.002, "keep": 0.7, "cancel": 0.03, "floor_pct": 10.0, "share_of_volume": 0.001, "open_only": False,
         "fee_per_share": 0.0199, "fee_min": 1.99, "fee_vat_pct": 15.0, "sale_spread": 0.0}


class Name(NamedTuple):
    """One share's evidence: its traded days (exit_replay.rows_of), the volume of each, the verified days without trading, and
    the listed events (exit_replay.events_of; None = the lists did not come)."""
    rows: Sequence[xr.Row]
    volume: Dict[_dt.date, float]
    halts: Collection[_dt.date]
    events: Optional[Dict[str, Dict[_dt.date, Any]]]


class Market(NamedTuple):
    sessions: Sequence[_dt.date]
    names: Dict[str, Name]
    states: Dict[_dt.date, Dict[str, Any]]                               # market_regime's word for each session
    knobs: Dict[str, Any]                                                # the exit rule's settings


def fee_of(shares: float, rules: Dict[str, Any]) -> float:
    """The broker's tariff for one order: per share with a minimum, and the tax on it."""
    return max(rules["fee_min"], rules["fee_per_share"] * shares) * (1.0 + rules["fee_vat_pct"] / 100.0) if shares > 0 else 0.0


def orders_of(receipt: Dict[str, Any]) -> List[Dict[str, Any]]:
    """The orders of one sealed receipt: every BUY of either source, in the plan's order. A receipt that is not economic gives
    none. A row without a whole number of shares, a limit or a stop under it is an order that is not valid, and says so."""
    out: List[Dict[str, Any]] = []
    if receipt.get("kind") != "economic":
        return out
    for source in SOURCES:
        for n, d in enumerate((receipt.get("sources") or {}).get(source, {}).get("decisions") or [], 1):
            if d.get("decision") != "BUY":
                continue
            r = d.get("ledger_row") or {}
            v = [_number(r.get(k)) for k in ("Qty", "Zone High", "Stop", "Rank")]
            qty, limit, stop, rank = v
            whole = qty is not None and qty >= 1 and qty == int(qty)
            fault = "" if whole and limit and stop and 0 < stop < limit else "the plan's row has no whole ticket"
            if not fault and str(r.get("Ccy") or "USD").strip().upper() != "USD":
                fault = "not in US dollars"
            out.append({"session": receipt["session"], "source": source, "symbol": str(d.get("symbol") or ""), "rank": rank if rank is not None else float(n),
                        "qty": int(qty) if whole else 0, "limit": limit, "stop": stop, "fault": fault})
    return sorted(out, key=lambda o: (o["source"], o["rank"], o["symbol"]))


def _number(v: Any) -> Optional[float]:
    try:
        x = float(str(v).replace(",", "")) if not isinstance(v, bool) and v is not None and str(v).strip() else None
    except ValueError:
        return None
    return x if x is not None and math.isfinite(x) else None


def liquid(name: Name, day: _dt.date, sessions: Sequence[_dt.date], rules: Dict[str, Any]) -> int:
    """The most a paper order may fill: a share of the median daily volume of the 20 completed sessions before `day`, on the
    share basis of the last of them. A day without trading had a volume of none. A session without evidence: unresolved."""
    before = [d for d in sessions if d < day][-LIQUIDITY_DAYS:]
    if len(before) < LIQUIDITY_DAYS or name.events is None:
        raise xr.Unresolved("too little volume before the session")
    out, ratio = [], 1.0
    for d in reversed(before):
        v = 0.0 if d in name.halts else name.volume.get(d)
        if v is None:
            raise xr.Unresolved("a session without a volume")
        out.append(v * ratio)
        if d in name.events["splits"]:
            if name.events["splits"][d] is None:
                raise xr.Unresolved("a split that cannot be read")
            ratio *= name.events["splits"][d]
    now = name.events["splits"].get(day, 1.0)
    if now is None:
        raise xr.Unresolved("a split that cannot be read")
    return int(math.floor(statistics.median(out) * now * rules["share_of_volume"] + 1e-9))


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
        """The bar of a session held; None on a verified day without trading. No evidence of either: unresolved."""
        if day in self.at:
            row = self.name.rows[self.at[day]]
            if row[1] is None or row[3] is None:
                raise xr.Unresolved("a session without a bar")
            return row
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


def run(source: str, orders: Sequence[Dict[str, Any]], market: Market, capital: float, through: _dt.date,
        rules: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """The portfolio of one source from the first order's session to `through`. {"rows": the ledger, "values": {session: value},
    "cash", "open": positions held, "whole": bool, "not_whole_from": session or None}."""
    x = dict(RULES, **(rules or {}))
    market = market._replace(knobs=dict(market.knobs, _cancel=x["cancel"]))
    mine: Dict[str, List[Dict[str, Any]]] = {}
    seen = set()
    for o in sorted((o for o in orders if o["source"] == source), key=lambda o: (o["session"], o["rank"], o["symbol"])):
        if (o["session"], o["symbol"]) in seen:
            raise ValueError("one source decided one name twice for a session")
        seen.add((o["session"], o["symbol"]))
        mine.setdefault(o["session"], []).append(o)
    out: List[Dict[str, Any]] = []
    values: Dict[str, float] = {}
    cash, held, broken = float(capital), [], None                          # type: float, List[Position], Optional[str]
    worth = float(capital)                                                 # at the last close
    first = min((_dt.date.fromisoformat(s) for s in mine), default=None)
    days = [d for d in market.sessions if first is not None and first <= d <= through]
    lost = set(mine) - {d.isoformat() for d in market.sessions}
    if lost:
        raise ValueError("a decision for a day that is no session")

    def say(day: _dt.date, order: Dict[str, Any], event: str, **more: Any) -> None:
        key = row_id("O1", source, order["session"], order["symbol"], event, day.isoformat())
        out.append(dict({"id": key, "source": source, "decision_session": order["session"], "symbol": order["symbol"], "session": day.isoformat(),
                         "event": event}, **more))

    def sell(p: Position, shares: int, price: float, day: _dt.date, event: str, why: str) -> None:
        nonlocal cash
        fee = fee_of(shares, x)
        cash += shares * price - fee
        p.shares -= shares
        say(day, p.order, event, shares=shares, price=price, commission=fee, left=p.shares, why=why)

    def stuck(p: Position, day: _dt.date, why: str) -> None:
        nonlocal broken
        p.fault, broken = why, broken or day.isoformat()
        say(day, p.order, "unresolved", why=why, shares=p.shares)

    for s in days:
        todays: List[Tuple[Position, Optional[xr.Row]]] = []
        cash_at_close = cash                                               # what the last close knew
        for p in [p for p in held if not p.fault]:                         # 1 what the open brings to the holdings
            try:
                bar = p.bar(s)
                e = p._arrive(p.at[s]) if bar else xr.Event()
                if e.kind and e.day != s:
                    raise xr.Unresolved("an event on a day without trading")
                if e.kind == "unknown":
                    raise xr.Unresolved("a dividend of unknown kind")
            except xr.Unresolved as why:
                stuck(p, s, str(why))
                continue
            if e.cash:
                paid = p.shares * e.cash * x["keep"]
                cash += paid
                say(s, p.order, "dividend", amount=paid, shares=p.shares)
            if e.ratio != 1.0:
                exact = p.shares * e.ratio
                p.shares = int(math.floor(exact + 1e-9))
                cash += (exact - p.shares) * bar[1]                        # a part of a share is paid in cash
                say(s, p.order, "split", ratio=e.ratio, shares=p.shares)
            if e.kind and e.kind != "ordinary":
                p.stop = None
                say(s, p.order, "stop_cancelled", why=e.kind)
            todays.append((p, bar))
        room = cash_at_close - worth * x["floor_pct"] / 100.0              # 2 reservations, before anything of this session
        reserved: List[Tuple[Dict[str, Any], int]] = []
        names = {p.order["symbol"] for p in held}
        for o in mine.get(s.isoformat(), []):
            if o["fault"]:
                say(s, o, "not_valid", why=o["fault"])
                continue
            if o["symbol"] in names:
                say(s, o, "turned_away", why="already held in this portfolio")
                continue
            try:
                name = market.names.get(o["symbol"])
                if name is None:
                    raise xr.Unresolved("no prices for the name")
                cap = liquid(name, s, market.sessions, x)
            except xr.Unresolved as why:
                broken = broken or s.isoformat()
                need = o["qty"] * o["limit"] + fee_of(o["qty"], x)         # it was ordered all the same: its cash is not free
                room -= min(need, max(0.0, room))
                say(s, o, "unresolved", why=str(why), shares=o["qty"])
                continue
            n = min(o["qty"], cap)
            while n >= 1 and n * o["limit"] + fee_of(n, x) > room + 1e-9:
                n = min(n - 1, int(max(0.0, room - fee_of(1, x)) // o["limit"]))
            if n < 1:
                say(s, o, "turned_away", why="the volume of the name is too small" if cap < 1 else "the cash over the floor pays no share", recommended=o["qty"])
                continue
            room -= n * o["limit"] + fee_of(n, x)
            say(s, o, "reserved", shares=n, recommended=o["qty"], limit=o["limit"], stop=o["stop"], volume_cap=cap)
            reserved.append((o, n))
        for p, bar in todays:                                              # 3 the open: sales decided at the last close, gaps
            if bar is None:
                continue
            if p.plan == "all":
                sell(p, p.shares, bar[1] * (1.0 - x["sale_spread"]), s, "sold", "the exit rule at the last close")
            elif p.plan == "half":
                p.half = True
                if p.shares // 2:
                    sell(p, p.shares // 2, bar[1] * (1.0 - x["sale_spread"]), s, "sold_half", "the first target at the last close")
                else:
                    say(s, p.order, "half_not_possible", shares=p.shares)
            p.plan = ""
            if p.shares and p.stop is not None and bar[1] <= p.stop:
                sell(p, p.shares, bar[1] * (1.0 - x["slip"]), s, "stopped", "opened at or under the stop")
        for o, n in reserved:                                              # 4 the day's limit orders
            name = market.names[o["symbol"]]
            bar = next((r for r in name.rows if r[0] == s), None)
            if bar is None and s in name.halts:
                say(s, o, "not_filled", why="a day without trading", shares=n)
                continue
            if bar is None or bar[1] is None or bar[3] is None:
                broken = broken or s.isoformat()
                say(s, o, "unresolved", why="a session without a bar", shares=n)
                continue
            fill = bar[1] if bar[1] <= o["limit"] else o["limit"] if bar[3] < o["limit"] and not x["open_only"] else None
            if fill is None:
                say(s, o, "not_filled", why="the price stayed at or above the limit", shares=n)
                continue
            fee = fee_of(n, x)
            cash -= n * fill + fee
            say(s, o, "bought", shares=n, price=fill, commission=fee, why="at the open" if bar[1] <= o["limit"] else "at the limit")
            try:
                p = Position(o, n, fill, s, market)
            except xr.Unresolved as why:                                   # bought, but what follows cannot be told
                p = Position.__new__(Position)
                p.order, p.shares, p.fault, p.last, p.stop, p.plan = o, n, str(why), bar[4], o["stop"], ""
                held.append(p)
                stuck(p, s, str(why))
                continue
            held.append(p)
            if bar[1] <= o["stop"]:
                sell(p, n, bar[1] * (1.0 - x["slip"]), s, "stopped", "opened at or under the stop")
            todays.append((p, bar))
        for p, bar in todays:                                              # 5 the stops, 6 the rule at the close
            if bar is None or not p.shares:
                continue
            if p.stop is not None and bar[3] <= p.stop:
                sell(p, p.shares, min(p.stop, p.fill if p.entry == s else bar[1]) * (1.0 - x["slip"]), s, "stopped", "in the session")
                continue
            p.last = bar[4]
            try:
                had = p.stop
                p.after_close(s, x["keep"])
            except xr.Unresolved as why:
                stuck(p, s, str(why))
                continue
            if had is None or p.stop > had:
                say(s, p.order, "stop_raised" if had is not None else "stop_placed", stop=p.stop)
            if p.plan:
                say(s, p.order, "to_sell", why=p.plan)
        held = [p for p in held if p.shares]
        worth = cash + sum(p.shares * p.last for p in held)
        values[s.isoformat()] = worth
        if cash < -1e-6:
            raise RuntimeError("the portfolio spent cash that it did not have")
    return {"source": source, "rows": out, "values": values, "cash": cash, "whole": broken is None, "not_whole_from": broken,
            "open": [{"symbol": p.order["symbol"], "shares": p.shares, "last": p.last, "stop": p.stop, "unresolved": p.fault} for p in held],
            "script_version": __version__}


def differences(written: Sequence[Dict[str, Any]], now: Sequence[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    """What a later run may do with an append-only ledger: "add" the rows it does not hold. A row that is there with other
    figures is "restated", and one that is there and no longer comes is "gone": both are told, neither is written."""
    text: Callable[[Any], str] = lambda r: json.dumps(r, sort_keys=True, separators=(",", ":"))  # noqa: E731
    old, new = {r["id"]: r for r in written}, {r["id"]: r for r in now}
    if len(old) != len(written) or len(new) != len(now):
        raise ValueError("one id twice")
    return {"add": [r for r in now if r["id"] not in old], "restated": [r for r in now if r["id"] in old and text(old[r["id"]]) != text(r)],
            "gone": [r for r in written if r["id"] not in new]}
