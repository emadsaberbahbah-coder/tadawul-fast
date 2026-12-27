#!/usr/bin/env python3
"""The ledger of outcomes: what each sealed decision did afterwards, appended once and never rewritten. OBSERVE ONLY.

v1.0.0 (2026-12-23) - WHY: config/operating_registry_v1.json (O1). The day's decision is sealed before the open
(scripts/decision_receipt.py); this says what became of it, bought or not, by rules that were fixed before.

TWO ACCOUNTS, never added together:
  portfolio   (O3) scripts/paper_portfolio.py on the BUY orders of the receipts, one portfolio for each source with cash, places and
              risk of its own, less the purchases that the plan withdrew before the open. Beside it the registered other ways: half the
              share of the volume, fills at the open alone, a stop's slippage of 0 and of 0.5 %, and for the primary source the
              feasibility arm F1 (one position, 7 %, a planned loss of 0.65 %, commissions of at most 0.35 %, a pause at a fall of 1 %,
              an end for good at 1.5 %). Each close is a row: the cash, every position with its price, the equity
  names       (O5) every name of every receipt with its first reason - bought, waiting, passed over - as if a ticket of the same
              kind had been ordered for that session: the plan's own calculation of the entry, the zone from 97 to 101 % of it,
              the exit plan's first stop, the most whole shares whose cost at the limit with the commission fits TICKET_PCT % of
              the simulated equity at the last close. Its fill, its net return after 1, 5, 20 and 60 sessions and SPY's over the
              same sessions; after 90, 180 and 365 as a longer diagnostic; and its return sold by the exit rule. Selected and
              rejected names by one convention. What an input lacks is "not measurable", with the cause
A decision of record and a rehearsal are never in one portfolio, and a rehearsal's rows are no forward evidence: its class is
"rehearsal" in every row. EACH CLASS IS A LEDGER OF ITS OWN (ChatGPT, the review of 81057265, P1-7: a later decision of record changed
the sizes of the rehearsal's names, and the counts were of both): its own receipts, portfolios and equity, its own price source for
each name, its own settings, sessions without a decision, ties and counts. A run follows the two one after the other; what stops one
(Unbound) writes nothing of it and leaves the other as it is. The rehearsals begin at TFB_PAPER_REHEARSAL_FROM, else with the first
one that was proved, wherever the decisions of record begin (first_rehearsal).

THE ENTRY of a name without a ticket: the one that the plan's own rule gave it at the cut and sealed in its record, less a dividend that
leaves the price on that session (daily_plan 1.39.0, planned_entry). A name whose entry was not sealed is not measurable.

TOLD ONLY WHEN IT CAN BE: the stored prices of a session come a day or more later, and not all together. A run tells what happened
up to the last session that every followed name is stored for (settled()); a name whose prices stopped is waited for WAIT sessions
and is then what it is, unresolved. So a price that is only late is never written as one that is missing. A name that the ledger was
not measured on holds back from its decision on, and takes no session before it; a state of the market is waited for by the sessions
that are over, whatever is told; and an evening that the run cannot reach, by the states or by a price that no choice moves, is not
looked at (ChatGPT's review of 80c66a4c).

APPENDED ONCE, IN STREAMS: one portfolio by one way is a stream, and so is one name of one decision. A later run adds to a stream
what it does not hold. When a row that stands has other figures now, or no longer comes, nothing is added to that telling: the
whole stream is told again as its next REVISION, with one row that says from which session and how many rows changed. The earlier
telling stays as it was. Whoever reads takes the highest revision of each stream, and so never two events that contradict each
other. What has not happened yet is not written.
THE PRICES: the stored daily tables by the replay's own rules (exit_replay): one source a name, a day without trading only where
a source shows it, dividends and splits only where the prices confirm them.

BOUND BEFORE ANYTHING IS SAID (ChatGPT, the review of 81057265, P1-8): the ledger holds what it was begun with and what it follows -
its settings, the decision of each finished session with the name of every receipt of it, a technical one too, whether its prices are stored
yet or not; the session that had none or whose seals conflict; the price source of each name, with the first thing that is measured of it; the
market's state of each session with what it was read from (state_rows) - and one row a run that seals those ties and the marks of the
evidence (their number, the digest of their ids, the seal before it). EVERY ROW'S ID IS MADE OF ALL THAT THE ROW SAYS (_id), so the seal is one
of contents. check() holds the table to them BEFORE the
first return, the first figure and the first row of a class: the ties are complete by themselves (verify(): every row says what it was
written with, every seal in its chain, the last one of exactly the ties and marks that are there; settings for every class that has a row; a decision for every order and name; a source
for every name), the settings are the ones it was begun with, each decision can still be proven and is the same, and a session that
was bound as without a decision still has none. Else the run stops (Unbound) and nothing of the class is told: a decision that appears for
a session afterwards is never bought, and a tie that was taken away is not made again. What the evidence did is written (stop_rows): a
contradiction - another receipt, one more, another withdrawal (against()) - ends the class for good; a proof that does not answer is
marked absent, as often as it goes away, each time by its number - the class then goes on to bind what it sees, and tells nothing (observe(): both classes, before any price, state or rule
is read) - and after WAIT sessions withdrawn, for good too, also when it comes back on that very day. A stream of prices that lacks
evidence it had, or whose prices reach less far than what stands, keeps what stands and is marked the same way (evidence_rows,
shut_streams), by the last session that is over; no figure is said of it while it is away, a portfolio sizes no new name's order but by the
close that stands (equity_before), and nothing is told of it any more once it is
withdrawn. After a stop for good only a registered amendment goes on, and none exists.

WHERE: tfb_archive.paper_ledger, private. The public log says counts, causes and percentages of the paper portfolios; no symbol,
no amount. SWITCH: TFB_PAPER_LEDGER_WRITE is off | on (repository Variable, the owner's; off here and in the workflow).
It places, changes and cancels no order and changes no page. ROLLBACK: the Variable.
"""
from __future__ import annotations

import argparse
import datetime as _dt
import functools
import itertools
import json
import math
import os
import re
import sys
from decimal import ROUND_FLOOR, Decimal, localcontext
from pathlib import Path
from typing import Any, Callable, Collection, Dict, Iterable, List, Optional, Sequence, Tuple

ROOT = Path(__file__).resolve().parents[1]
for _p in (str(ROOT / "scripts"), str(ROOT)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from scripts import decision_receipt as dr  # noqa: E402
from scripts import exit_replay as xr  # noqa: E402
from scripts import paper_portfolio as pf  # noqa: E402
from scripts import us_sessions  # noqa: E402

__version__ = "1.0.0"
UTC = _dt.timezone.utc
TABLE = "paper_ledger"
SCHEMA = [{"name": "id", "type": "STRING", "mode": "REQUIRED"}, {"name": "ref", "type": "STRING", "mode": "REQUIRED"},
          {"name": "revision", "type": "INTEGER", "mode": "REQUIRED"}, {"name": "row_kind", "type": "STRING", "mode": "REQUIRED"},
          {"name": "decision_session", "type": "DATE", "mode": "REQUIRED"}, {"name": "session", "type": "DATE"},
          {"name": "source", "type": "STRING"}, {"name": "way", "type": "STRING"}, {"name": "symbol", "type": "STRING"},
          {"name": "event", "type": "STRING"}, {"name": "class", "type": "STRING"}, {"name": "body", "type": "STRING", "mode": "REQUIRED"},
          {"name": "written_at", "type": "TIMESTAMP", "mode": "REQUIRED"}, {"name": "run_id", "type": "STRING"}, {"name": "script_version", "type": "STRING"}]
WAYS: Dict[str, Dict[str, Any]] = {"primary": {}, "half the volume": {"share_of_volume": 0.0005}, "fills at the open": {"open_only": True},
                                   "stop slippage 0": {"slip": 0.0}, "stop slippage 0.5": {"slip": 0.005}}
F1 = {"positions": 1, "name_pct": 7.0, "exposure_pct": 7.0, "loss_pct": 0.65, "loss_all_pct": 0.65, "cost_pct": 0.35, "suspend_dd_pct": 1.0, "terminate_dd_pct": 1.5}
NO_LINES = {k: None for k in pf.LIMITS}                                      # one name by itself is no portfolio
HORIZONS, LONGER, TICKET_PCT, WAIT = (1, 5, 20, 60), (90, 180, 365), 10.0, 10
SPY, SAR = "SPY.US", 3.75


def _json(v: Any) -> str:
    return dr.canonical(v)


CLASSES = ("of record", "rehearsal")


def receipts_of(rows_by_day: Dict[str, Sequence[Dict[str, Any]]], cls: Optional[str] = None) -> Tuple[List[Dict[str, Any]], List[str]]:
    """(the decision of each session, of record where there is one and else the rehearsal, oldest first, each with its withdrawals and the
    name of its technical receipt; the sessions whose seals conflict). With `cls`, the decisions of that class alone: a session may have
    none of it. THE CLASSES ARE TAKEN APART BEFORE ANY SEAL IS LOOKED AT (P1-1 of ChatGPT's review of 1724b16a: two rehearsals that
    contradict each other made the session a conflict of the decisions of record too, and stopped them for good)."""
    out, conflict = [], []
    for day in sorted(rows_by_day):
        try:
            for trial in ((False, True) if cls is None else (cls == "rehearsal",)):
                mine = [r for r in rows_by_day[day] if str(r.get("kind") or "").startswith(dr.REHEARSAL) is trial]
                doc = dr.decision_of(mine, day, trial)
                if doc:
                    kind = (dr.REHEARSAL if trial else "") + "technical"
                    out.append(dict(doc, withdrawn=dr.withdrawals_of(mine, day, trial), technical=dr.seal_of(mine, kind)["receipt_id"] if kind in dr.sealed(mine, day) else None))
                    break
        except dr.Conflict:
            conflict.append(day)
    return out, conflict


# --------------------------------------------------------------------------- O5: every name, by one convention
def names_of(receipt: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Every name of a receipt with its first reason, of each source whose own day was whole. One row for each source and name."""
    out: List[Dict[str, Any]] = []
    for source in pf.SOURCES:
        said = ((receipt.get("parts") or {}).get(source) or {}).get("evidence") or receipt.get("evidence") or {}      # each source by the receipt that was sealed for it
        cut = (((((said.get("publication") or {}).get("cut")) or {}).get("sizing") or {}).get("names")) or {}
        proof = ((receipt.get("parts") or {}).get(source) or {}).get("receipt_id")
        for d in pf.decisions_of(receipt, source):
            r = d.get("original") or {}
            out.append({"session": receipt["session"], "source": source, "symbol": d["symbol"], "decision": d["decision"], "class": receipt.get("class"), "receipt": proof,
                        "reason": str(d.get("waits_for") or ""), "withdrawn": (receipt.get("withdrawn") or {}).get((source, d["symbol"])), "entry": pf._number(r.get("Entry")), "issued": r.get("Kind") != "PIPELINE", "price": pf._number((cut.get(d["symbol"]) or {}).get("price")), "usd": str(r.get("Ccy") or "USD").strip().upper() == "USD",
                        "planned": (cut.get(d["symbol"]) or {}).get("planned")})
    return out


def planned_entry(name: Dict[str, Any]) -> float:
    """The entry that the PLAN gave the name at its cut. A pick's row has it, less a dividend that leaves the price on the session. For a
    name that waits the plan seals what the same rule gives it: "planned" = {entry, price, amount, ex_days, offset, applied, word}
    (P1-11 of 81057265 and ruling Q3: "the plan's own ex-dividend adjustment decides; seal it"). It was worked out here from the provider's
    list of today: a dividend that is classed special afterwards gave a pick 98.98 and the same name in the pipeline 101.00."""
    if name["issued"] and name["entry"]:
        return float(name["entry"])
    said = name.get("planned")
    if said is None:
        raise xr.Unresolved("the plan had no price for the name" if name["issued"] and name["decision"] == "BUY" else "the plan sealed no entry of the name")
    entry = pf._number(said.get("entry")) if isinstance(said, dict) else None
    if not entry or entry <= 0:
        raise xr.Unresolved("the plan had no price for the name")
    return entry


def ticket(name: Dict[str, Any], market: pf.Market, equity: Any, rules: Dict[str, Any]) -> Dict[str, Any]:
    """The hypothetical order of one name, the same for a name that was bought and one that was not."""
    from scripts import exit_plan as ep  # noqa: PLC0415 - the live rule itself
    day = _dt.date.fromisoformat(name["session"])
    here = market.names.get(name["symbol"])
    if not name["usd"]:
        raise xr.Unresolved("not in US dollars")
    if equity is None:
        raise xr.Unresolved("the equity of the source's own portfolio is not known")
    if here is None or here.events is None:
        raise xr.Unresolved("no prices for the name")
    entry = planned_entry(name)
    before = [r for r in here.rows if r[0] < day][-(xr.LOOKBACK + 1):]
    was = [d for d in market.sessions if d < day][-1:]
    if len(before) <= xr.LOOKBACK or any(r[3] is None for r in before):
        raise xr.Unresolved("too few days before the entry")
    if not was or was[0] not in market.states:
        raise xr.Unresolved("no market state for the session before the entry")
    known, f = [], 1.0
    for a, b in zip(before[::-1], [None, *before[::-1]]):                      # as exit_replay.walk reads the days before an entry
        if b is not None:
            f *= xr.happened(a, b, here.events, rules["cancel"]).gross
        known.append((a[0], *(v * f for v in a[1:5]), f))
    level = ep.pick_levels(name["symbol"], entry, known[::-1], market.knobs, wide=ep._state_wide(market.states[was[0]]))
    if not level.get("ok"):
        raise xr.Unresolved("no first stop")
    limit = round(entry * 1.01, 4)                                             # the plan's own arithmetic of a zone's upper end
    with localcontext() as ctx:                                                # P1-5 of 81057265: a tenth of 20,892.01 is 2,089.201, and 19 shares cost exactly that
        ctx.prec = 60
        room, price = pf.D(equity) * pf.D(TICKET_PCT) / 100, pf.D(limit)
        n = int((room / price).to_integral_value(ROUND_FLOOR))
        while n >= 1 and n * price + pf.fee_of(n, rules) > room:
            n -= 1
    if n < 1:
        raise xr.Unresolved("one share is larger than the ticket")
    return {"session": name["session"], "source": name["source"], "symbol": name["symbol"], "rank": 1.0, "qty": n, "limit": limit, "stop": float(level["stop"]), "fault": ""}


def held_return(symbol: str, market: pf.Market, day: _dt.date, fill: Optional[float], shares: int, sessions_n: int, rules: Dict[str, Any]) -> float:
    """The net return of `shares` bought in the session `day` (at its open when `fill` is None) and valued at the close of the
    n-th session after it: dividends in cash less the tax, a split in whole shares with the part of a share paid at that open, both
    commissions - as the portfolio does it (P1-1 of 81057265). A position that a split leaves without a whole share has ended there: no
    later price is read, and nothing is sold. (19 shares at 100, 1 for 25 at 2,500 and a later doubling were held as 0.76 of a share: +99.64 %.)"""
    here = market.names.get(symbol)
    if here is None or here.events is None:
        raise xr.Unresolved("no prices for the name")
    after = [d for d in market.sessions if d >= day]
    if len(after) <= sessions_n:
        raise LookupError("not yet")
    end, at = after[sessions_n], {r[0]: n for n, r in enumerate(here.rows)}
    if day not in at:
        raise xr.Unresolved("no bar at the entry")
    with localcontext() as ctx:
        ctx.prec = 60
        i, held, cash = at[day], shares, Decimal(0)
        paid = shares * pf.D(xr.traded(here.rows[i][1]) if fill is None else fill) + pf.fee_of(shares, rules)
        for n in range(i + 1, len(here.rows)):
            if here.rows[n][0] > end:
                break
            if any(here.rows[n - 1][0] < d < here.rows[n][0] and d not in here.halts for d in market.sessions):
                raise xr.Unresolved("a session without a bar")
            e = xr.happened(here.rows[n - 1], here.rows[n], here.events, rules["cancel"])
            if e.kind and e.day != here.rows[n][0]:                            # as the portfolio reads it: nobody was paid at an open that was not
                raise xr.Unresolved("an event on a day without trading")
            cash += held * pf.D(e.cash) * pf.D(rules["keep"])
            if e.ratio != 1.0:
                held, part = pf.after_split(held, e.ratio, here.rows[n][1])
                cash += part
                if not held:
                    return float(cash / paid - 1)
        if end not in at:
            raise xr.Unresolved("no bar at the end")
        return float((cash + held * pf.D(here.rows[at[end]][4]) - pf.fee_of(held, rules)) / paid - 1)


def outcomes(name: Dict[str, Any], market: pf.Market, equity: Any, through: _dt.date, rules: Dict[str, Any]) -> List[Tuple[str, str, Dict[str, Any]]]:
    """[(event, session, body)] of one name that can be told by `through`: its ticket, its fill, each horizon that has passed,
    its sale by the exit rule."""
    base = {k: name[k] for k in ("decision", "reason", "class", "withdrawn", "receipt")}
    out: List[Tuple[str, str, Dict[str, Any]]] = []
    day = _dt.date.fromisoformat(name["session"])
    try:
        order = ticket(name, market, equity, rules)
    except xr.Unresolved as why:
        return [("not_measurable", name["session"], dict(base, why=str(why)))]
    alone = pf.run(order["source"], [order], market, 10.0 * order["qty"] * order["limit"], through, dict(rules, **NO_LINES, floor_pct=0.0))
    rows = alone["rows"]
    shown = {k: order[k] for k in ("qty", "limit", "stop")}
    bought = next((r for r in rows if r["event"] == "bought"), None)
    first = next((r for r in rows if r["event"] in ("turned_away", "unresolved", "not_filled", "bought")), None)
    if bought is None:
        why = (first or {}).get("why", "")
        return [("not_measurable" if (first or {}).get("event") == "unresolved" else "not_filled", name["session"], dict(base, ticket=shown, why=why))]
    out.append(("filled", name["session"], dict(base, ticket=shown, price=bought["price"], shares=bought["shares"], how=bought["why"])))
    for n in (*HORIZONS, *LONGER):
        body: Dict[str, Any] = dict(base, sessions=n)
        try:
            body["net"] = held_return(name["symbol"], market, day, bought["price"], bought["shares"], n, rules)
        except LookupError:
            break
        except xr.Unresolved as why:
            body.update(net=None, why=str(why))
        try:
            body["spy"] = held_return(SPY, market, day, None, max(1, bought["shares"]), n, dict(rules, fee_min=0.0, fee_per_share=0.0))
        except xr.Unresolved as why:
            body.update(spy=None, spy_why=str(why))
        out.append(("after_%d" % n if n in HORIZONS else "longer_%d" % n, [d for d in market.sessions if d >= day][n].isoformat(), body))
    lost = next((r for r in rows if r["event"] == "unresolved"), None)
    if lost:
        out.append(("by_the_rule", lost["session"], dict(base, net=None, why=lost["why"])))
    elif not alone["open"]:
        last = [r for r in rows if r["event"] in ("sold", "stopped", "settled")][-1]
        paid = bought["shares"] * bought["price"] + bought["commission"]
        out.append(("by_the_rule", last["session"], dict(base, net=(alone["cash"] - 10.0 * order["qty"] * order["limit"]) / paid, how=last["event"],
                                                          sessions=sum(1 for d in market.sessions if day < d <= _dt.date.fromisoformat(last["session"])))))
    return out


# --------------------------------------------------------------------------- both accounts as rows
def equity_before(book: Dict[str, Any], session: str, capital: float, stands: Optional[Dict[str, float]] = None, last: str = "") -> Any:
    """What the source's own portfolio was worth at the last close before `session`. None: it ended before that, and nobody knows. `stands`: the
    closes that the ledger holds of a portfolio that is not told today, because its evidence is away or it was withdrawn: its worth is
    then known by those alone, and only at the close of `last`, the session right before (P1-4 of ChatGPT's review of 7293e9cf: a portfolio
    that had been withdrawn for good went on to size the orders of new names)."""
    before = [d for d in (book["exact"] if stands is None else stands) if d < session]
    if stands is not None:
        if not before:
            return capital if all(d >= session for d in book["exact"]) else None
        if max(before) != last:
            return None
        said, exact = stands[last], book["exact"].get(last)
        return exact if exact is not None and float(exact) == said else said      # the same figure: as it was calculated, and not as it was written
    if book["not_whole_from"] is not None and book["not_whole_from"] < session:
        return None
    return book["exact"][max(before)] if before else capital


def closes_of(written: Sequence[Dict[str, Any]]) -> Dict[str, Dict[str, float]]:
    """{source: {session: the equity at its close}} of each source's own portfolio as the ledger tells it (`written`: the rows of one class)."""
    told: Dict[str, Dict[int, Dict[str, float]]] = {}
    for r in written:
        if r["row_kind"] == "portfolio" and r["way"] == "primary" and r["event"] == "close":
            told.setdefault(r["source"], {}).setdefault(int(r["revision"]), {})[str(r["session"])] = json.loads(r["body"])["equity"]
    return {s: by[max(by)] for s, by in told.items()}


def _until(market: pf.Market, through: _dt.date) -> Tuple[pf.Market, pf.Market]:
    """(the market up to `through`, the same without a bar on a verified day without trading, which is no price of a name)."""
    market = market._replace(sessions=[d for d in market.sessions if d <= through])
    return market, market._replace(names={k: pf.clean(v, market.sessions)[0] for k, v in market.names.items()})


def _trade(receipts: Sequence[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], str]:
    """(the orders of a class's own portfolios, the class). When there is a decision of record, only those trade; else the rehearsals do."""
    record = [r for r in receipts if r.get("class") == "of record"]
    return [o for r in (record or receipts) for o in pf.orders_of(r, r.get("withdrawn"), not record)], "of record" if record else "rehearsal"


COMBINATIONS = 256                                                           # of choose_sources(): eight purchases that stand between two sources at once


class Unsettled(RuntimeError):
    """The search for the sources of a class's names ended at its limit: that is no finding, and nothing of the class is told today.
    `evening`: the session at which it ended."""

    def __init__(self, said: str, evening: str = "") -> None:
        super().__init__(said)
        self.evening = evening


def choose_sources(receipts: Sequence[Dict[str, Any]], windows: Dict[str, List[Tuple[Optional[str], str]]], name_of: Callable[[str, str], Optional[pf.Name]], market: pf.Market, capital: float,
                   through: _dt.date, untold: Optional[Dict[str, Dict[str, float]]] = None, held: Collection[Tuple[str, ...]] = (),
                   memo: Optional[Dict[Any, Any]] = None) -> Tuple[Dict[str, Tuple[Optional[str], str]], set]:
    """({name: (its source, a session)} of the names that are bound to none yet, those that are measured on it): in the order of its decisions, the
    source of the first one that is MEASURED on it, and the session of the first one that this source measures. Measured is what the ledger's own
    telling measures (decided(compute())): by every way of every portfolio, less the streams that are not told today (`held`) - the same word
    binds the name afterwards (P1-1 of ChatGPT's review of 0e770cce: an order that did not fill at the open bound the share when the ledger ran
    that evening, and a later run that read both decisions at once took the other source). Whether there are bars around a decision does not
    say that anything can be measured of it (P1-1 of its review of 92256f6e). Where nothing is measured the first source that has a bar around
    any of them, for what the ledger says of the name; it is bound to none.
    windows: source_of() for each name, its decisions in order. market: with the names that are bound; name_of(name, source). untold: as
    compute() takes it. memo: compute()'s.
    THE SAME DECISIONS AND BARS GIVE THE SAME SOURCES, WHENEVER THE LEDGER RAN: the decisions are read in their order, each evening with what was
    there that evening, as if the ledger had run on every one of them, and what an evening binds stays. A decision, a purchase or a window that
    comes later moves nothing of an earlier evening. Every run looks at every evening again, the first one first: what the ledger wrote before
    is no part of the choice, only what it is bound to (market.names).
    THE NAMES OF AN EVENING that stand between two sources and that a portfolio has bought are looked at together, in every combination: a
    purchase moves the equity that sizes later names, and one that cannot be told ends its portfolio (P1-2 of 0e770cce: two purchases that needed
    two different sources held each other back, and neither was bound). Taken is the one in which the most of them are on the source of their own
    first measured decision; of several the one that measures the most names, and then the one with the deep history for the first name. None is
    moved to a source on which nothing of it is measured. More than COMBINATIONS are not looked through: Unsettled.
    NO CHOICE TAKES AWAY WHAT A PORTFOLIO TELLS up to that evening by the choices before it, when another one leaves it: that
    comes before all of the above. A name that was passed over in another list weeks later was bound to the table on which its older order could
    not be told, and the portfolio of that order, whole until then, was withdrawn for good.
    THE INDEX has no evening: a return of it comes sessions after its decision, or never. It is bound by the first return that a run could have
    told, and that return names the source, its own one before the first one of all (_index()). By the order of the decisions a day without trading
    right after the first one gave it another table in a ledger that was begun late than in one that ran every evening."""
    asked = {s: [w for w in ws if w[1] <= through.isoformat()] for s, ws in windows.items()}      # a decision whose session has not come this far is measured by nothing yet
    first = {s: next((w for w in asked[s] if w[0]), (None, ws[0][1])) for s, ws in windows.items()}
    over = [r for r in receipts if r["session"] <= through.isoformat()]
    buys: Dict[str, str] = {}
    for o in _trade(over)[0]:
        buys[o["symbol"]] = min(buys.get(o["symbol"], str(o["session"])), str(o["session"]))
    memo = {} if memo is None else memo

    @functools.lru_cache(maxsize=None)
    def told(on: Tuple[Tuple[str, Optional[str]], ...]) -> Tuple[Dict[str, set], Dict[Tuple[str, ...], List[Dict[str, Any]]]]:
        names = dict(market.names, **{s: n for s, source in on if source for n in [name_of(s, source)] if n})
        rows = [r for r in compute(over, market._replace(names=names), capital, through, untold, memo)["rows"] if stream_of(r) not in held]
        return decided(rows), _streams(rows)

    def on_it(on: Dict[str, Optional[str]]) -> Tuple[Dict[str, set], Dict[Tuple[str, ...], List[Dict[str, Any]]]]:
        return told(tuple(sorted(on.items())))

    chosen: Dict[str, Tuple[str, str]] = {}
    shares = {s: ws for s, ws in asked.items() if s != SPY and any(source for source, _day in ws)}

    def standing(evening: str) -> Dict[str, Optional[str]]:
        """The source of each share after the choices so far, as that evening knows it: the one it is bound to, else the first that a decision has by then."""
        return {s: chosen[s][0] if s in chosen else next((source for source, day in ws if source and day <= evening), None) for s, ws in shares.items()}

    stages: List[Tuple[str, Dict[str, Optional[str]]]] = [("", standing(""))]
    evenings = sorted({day for ws in shares.values() for _source, day in ws})
    for evening in evenings:
        plain = standing(evening)                                         # the evening before, and what this one has added
        live = {s: [w for w in ws if w[1] <= evening] for s, ws in shares.items() if s not in chosen and plain[s]}
        between = {s: [x for x in xr.SOURCES if x in {source for source, _day in ws}] for s, ws in live.items()}
        together = sorted(s for s in live if len(between[s]) > 1 and buys.get(s, "9999") <= evening)
        alone = sorted(s for s in live if len(between[s]) > 1 and s not in together)      # what no portfolio has bought moves none of the others
        if math.prod(len(between[s]) for s in together) > COMBINATIONS:
            raise Unsettled("the price sources of %d purchases are not settled by the session %s: more than %d combinations" % (len(together), evening, COMBINATIONS), evening)

        def seen(on: Dict[str, Optional[str]], s: str) -> set:
            return {day for day in on_it(on)[0].get(s, ()) if day <= evening}

        def right(on: Dict[str, Optional[str]], s: str) -> Optional[Tuple[str, str]]:
            """The first of its decisions that is measured on its own source, with every other name as it is."""
            return next(((source, day) for source, day in live[s] if source and day in seen(dict(on, **{s: source}), s)), None)

        stands = {k: old for k, rows in on_it(plain)[1].items() if k[0] == "portfolio" for old in [[r for r in rows if str(r["session"]) <= evening]] if old}      # what is told up to this evening

        def taken(on: Dict[str, Optional[str]]) -> int:
            """How many portfolios would lose something of what they tell."""
            now = on_it(on)[1]
            return sum(1 for k, rows in stands.items() if not {(r["ref"], r["body"]) for r in rows} <= {(r["ref"], r["body"]) for r in now.get(k, ())} and _lost(rows, now.get(k, [])))

        looks = []
        for pick in itertools.product(*(between[s] for s in together)):
            on = dict(plain, **dict(zip(together, pick)))
            for s in alone:
                on[s] = (right(on, s) or (on[s], ""))[0]
            if any(on[s] != plain[s] and not seen(on, s) for s in together):      # a source that measures nothing of the name binds it to nothing: the ledger would not follow it there
                continue
            own = {s: right(on, s) for s in together}
            looks.append(((-taken(on), sum((v[0] if v else plain[s]) == on[s] for s, v in own.items()), sum(1 for s in live if seen(on, s))), on))
        on = max(looks, key=lambda x: x[0])[1]                            # the first of the best ones; the evening before is one of them
        found = {s: (str(on[s]), min(days)) for s in live for days in [seen(on, s)] if days}
        chosen.update(found)
        stages.append((evening, standing(evening)))
    if SPY in windows:
        chosen.update(_index(asked[SPY], stages, lambda on, source: [r for rows in on_it(dict(on, **{SPY: source}))[1].values() for r in rows if _benchmark(r)]))
    return dict(first, **chosen), set(chosen)


def _index(window: Sequence[Tuple[Optional[str], str]], stages: Sequence[Tuple[str, Dict[str, Optional[str]]]], returns: Callable[[Dict[str, Optional[str]], str], List[Dict[str, Any]]]
           ) -> Dict[str, Tuple[str, str]]:
    """{SPY: (its source, a session)}, or {}: by the first return of the index that a run could have told. window: source_of() of the index, up to the
    last session. stages: the shares' sources from each evening on, the first ones from "". returns(sources, source of the index): the rows with
    a return of it. A return could be told from its own session, from the evening on which the share beside it is told so, and from the first
    decision that has the table. Of one day: the table that is the decision's own, then the first one of all (another one binds nothing, as for
    a share), then the older decision. The session is that of the first decision of which a return on this table could be told by then."""
    own, since = {day: source for source, day in window}, {}
    for source, day in window:
        if source:
            since.setdefault(source, day)
    ends = [*(evening for evening, _on in stages[1:]), "9999"]
    for (begin, on), end in zip(stages, ends):
        looks = sorted((at, own.get(day) != source, day, source) for source in since for r in returns(on, source) for day in [str(r["decision_session"])]
                       for at in [max(begin, str(r["session"]), since[source])] if at < end)
        at, _other, _day, best = next((x for x in looks if not x[1] or x[3] == next(iter(since))), (None, None, None, None))
        if best:
            return {SPY: (best, min(day for when, _o, day, source in looks if source == best and when <= at))}
    return {}


def compute(receipts: Sequence[Dict[str, Any]], market: pf.Market, capital: float, through: _dt.date, untold: Optional[Dict[str, Dict[str, float]]] = None,
            memo: Optional[Dict[Any, Any]] = None) -> Dict[str, Any]:
    """{"rows": what can be told by `through`, "books": {(source, way): the portfolio}, "class"}. When there is a decision of record, only
    those trade; else the rehearsals do. untold: {source: the closes that stand} of each source whose own portfolio is not told today
    (equity_before). memo: what an earlier call of the same run has worked out of each name, by everything that moves it: the evidence of the
    name and of the index, the equity before the session, and how far the prices and the states go."""
    given = market.names
    market, plain = _until(market, through)
    trade, said = _trade(receipts)
    rows, books = [], {}

    def row(kind: str, decided: str, session: str, source: str, way: str, symbol: Optional[str], event: str, cls: str, body: Dict[str, Any]) -> None:
        rows.append({"ref": pf.row_id("O1", kind, cls, source, way, decided, symbol or "", event, session if kind != "name" else ""), "row_kind": kind,
                     "decision_session": decided, "session": session, "source": source, "way": way, "symbol": symbol, "event": event, "class": cls, "body": _json(body)})

    for source in pf.SOURCES:
        for way, change in dict(WAYS, **({"F1": F1} if source == "primary" else {})).items():
            book = books[(source, way)] = pf.run(source, trade, market, capital, through, change)
            for r in book["rows"]:
                row("portfolio", r["decision_session"], r["session"], source, way, r["symbol"] or None, r["event"], said,
                    {k: v for k, v in r.items() if k not in ("id", "source", "decision_session", "symbol", "session", "event")})
    for receipt in receipts:
        last = max((d.isoformat() for d in market.sessions if d.isoformat() < receipt["session"]), default="")
        for name in names_of(receipt):
            worth = equity_before(books[(name["source"], "primary")], receipt["session"], capital, (untold or {}).get(name["source"]), last)
            key = (receipt["session"], name["source"], name["symbol"], worth, through, id(given.get(name["symbol"])), id(given.get(SPY)))
            had = (memo or {}).get(key)
            told = had[0] if had else outcomes(name, plain, worth, through, pf.RULES)
            if memo is not None and not had:
                memo[key] = (told, given.get(name["symbol"]), given.get(SPY))       # with the evidence itself: its id stays its own as long as the memo lives
            for event, session, body in told:
                row("name", name["session"], session, name["source"], "one convention", name["symbol"], event, name["class"] or "rehearsal", body)
    return {"rows": rows, "books": books, "class": said}


def stream_of(r: Dict[str, Any]) -> Tuple[str, ...]:
    """The stream of a row: one portfolio by one way, or one name of one decision. A revision's own row is of the stream it names."""
    body = json.loads(r["body"]) if r["row_kind"] == "revision" else {}
    kind = body.get("kind") or r["row_kind"]
    return (kind, r["class"], r["source"], r["way"]) + ((r["decision_session"], r["symbol"] or "") if kind == "name" else ())


def _lacks(r: Dict[str, Any]) -> frozenset:
    """What a row says could not be told: "all" of it, or each measured figure by its name. The share's own return and the index's are two
    pieces of evidence (P1-9 of 81057265): a row that lacked the index was taken for one that may lose the share's return as well."""
    body = json.loads(r["body"])
    return frozenset(({"all"} if r["event"] in ("unresolved", "not_measurable") else set()) | {k for k in ("net", "spy") if k in body and body[k] is None})


def _streams(rows: Iterable[Dict[str, Any]]) -> Dict[Tuple[str, ...], List[Dict[str, Any]]]:
    """{stream: its rows} of one telling."""
    by: Dict[Tuple[str, ...], List[Dict[str, Any]]] = {}
    for r in rows:
        by.setdefault(stream_of(r), []).append(r)
    return by


def _lost(stands: Sequence[Dict[str, Any]], new: Sequence[Dict[str, Any]]) -> bool:
    """Does the new telling of a stream lack evidence that an earlier run HAD? A figure that a standing row holds and the row in its place does
    not; or the whole of it, where something was measured. A row that no earlier run told takes nothing away, and neither does one whose
    predecessor had nothing either (P1-3 of 1724b16a: a name whose prices arrived while the index's were still not there was held
    for evidence that was lost - "Preserve its measurable result and identify the missing benchmark separately").
    A portfolio ends at the first session that it cannot tell, so what it covers is every session before that one: the new telling lacks what
    stood when a row that was told of that session, or of a later one, does not come any more (P1-3 of 4892dde7: "Compare the actual
    measured coverage of the two versions" - the bar of the 6th came back and the one of the 10th was still away: the closes of the 6th
    to the 9th were refused, and the portfolio was marked absent). Of the session that ended the earlier telling itself only what was
    executed is covered: a place that was reserved in it is no measurement."""
    if any(r["row_kind"] == "portfolio" for r in stands):
        end, was = (min((str(r["session"]) for r in rows if "all" in _lacks(r)), default="9999") for rows in (new, stands))
        come = {r["ref"] for r in new}
        return any(str(r["session"]) >= end and "all" not in _lacks(r) and r["ref"] not in come and (str(r["session"]) < was or r["event"] in EXECUTED) for r in stands)
    at = {r["ref"]: _lacks(r) for r in stands}
    none = frozenset({"all"}) if all("all" in v for v in at.values()) else frozenset()
    for r in new:
        lack = _lacks(r)
        had = at.get(r["ref"], none if "all" in lack else frozenset({"all"}))
        if "all" not in had and lack - had:
            return True
    return False


def _id(r: Dict[str, Any]) -> str:
    """The name of a stored row: made of everything that it says (P1-4 of 1724b16a: "Bind the canonical contents of each stored decision, state and
    settings record to its identity, and verify them before calculation or writing" - a state that was changed from weak to calm in the
    table passed, and the stops of a day that was told moved with it)."""
    return pf.row_id(_json({k["name"]: None if r.get(k["name"]) is None else str(r[k["name"]]) for k in SCHEMA if k["name"] not in ("id", "written_at", "run_id", "script_version")}))


def to_append(written: Sequence[Dict[str, Any]], now: Sequence[Dict[str, Any]], through: str = "9999", held: Optional[List[Tuple[Any, str]]] = None,
              shut: Optional[Dict[Tuple[str, ...], str]] = None) -> List[Dict[str, Any]]:
    """The rows to append. A stream is not told again, and is put into `held` with the cause, when the prices of this run do not reach what
    stands of it (`through`: a shorter history), when the new telling would lack evidence that an earlier run had, or when it is one of
    `shut` (shut_streams()): a source that does not answer today changes nothing of what was measured."""
    old: Dict[Tuple[str, ...], Dict[int, List[Dict[str, Any]]]] = {}
    for r in written:
        if r["row_kind"] not in ("bound", "evidence"):
            old.setdefault(stream_of(r), {}).setdefault(int(r["revision"]), []).append(r)
    new: Dict[Tuple[str, ...], List[Dict[str, Any]]] = {}
    for r in now:
        new.setdefault(stream_of(r), []).append(r)
    same = lambda r: dict({k: r.get(k) for k in ("row_kind", "decision_session", "session", "source", "way", "symbol", "event", "class", "body")}, id=r["ref"])  # noqa: E731
    out: List[Dict[str, Any]] = []
    for key in [*new, *(k for k in old if k not in new)]:
        told, at = old.get(key) or {}, max(old.get(key) or [0])
        stands = [r for r in told.get(at) or [] if r["row_kind"] != "revision"]
        why = (shut or {}).get(key) or ("the evidence of this run ends before what stands" if any(str(r["session"]) > through for r in stands) else "")
        d = pf.differences([same(r) for r in stands], [same(r) for r in new.get(key) or []])
        if not why and (d["restated"] or d["gone"]):
            why = "no row of it came" if key not in new else "evidence that an earlier run had is missing" if _lost(stands, new[key]) else ""
        if why:
            if held is not None:
                held.append((key, why))
            continue
        put = {r["id"] for r in d["add"]}
        if d["restated"] or d["gone"]:
            at += 1
            put = {r["ref"] for r in new.get(key) or []}
            one = (d["restated"] + d["gone"])[0]
            changed = min(r["session"] for r in d["restated"] + d["gone"])
            out.append(dict({k: one[k] for k in ("source", "way", "class", "decision_session")}, symbol=one["symbol"] if key[0] == "name" else None, session=changed, row_kind="revision",
                            event="told again", ref=pf.row_id("revision", *key), revision=at, body=_json({"kind": key[0], "from": at - 1, "first_changed": changed,
                                                                                                         "other_figures": len(d["restated"]), "no_longer": len(d["gone"])})))
        out += [dict(r, revision=at) for r in new.get(key) or [] if r["ref"] in put]
    return [dict(r, id=_id(r)) for r in out]


def _sessions(since: str, until: str) -> int:
    """How many sessions of the exchange there are from `since` to `until`, both included."""
    return len(dr.missing_sessions([], _dt.date.fromisoformat(since), _dt.date.fromisoformat(until)))


def _marks(written: Sequence[Dict[str, Any]]) -> Dict[Tuple[str, ...], Dict[str, Any]]:
    """The last word on the evidence of each stream that has one: {"stream", "why", "since", "reached", "n", "event"}."""
    last: Dict[Tuple[str, ...], Dict[str, Any]] = {}
    for r in written:
        if r["row_kind"] == "evidence":
            body = dict(json.loads(r["body"]), event=r["event"])
            if body["n"] >= last.get(tuple(body["stream"]), {"n": 0})["n"]:
                last[tuple(body["stream"])] = body
    return last


def shut_streams(written: Sequence[Dict[str, Any]], last_day: str, through: str) -> Dict[Tuple[str, ...], str]:
    """{stream: why} of the streams that this run may not tell, whatever comes (P1-2 of 1724b16a): one whose evidence was away for more than WAIT
    sessions of the exchange by `last_day`, the last one that is over - it is withdrawn, for good, before anything of it is accepted
    again; and one that is absent while the prices of this run reach less far (`through`) than what was measured: "A shorter history
    cannot demonstrate restoration"."""
    out = {}
    for key, was in _marks(written).items():
        if was["event"] == "withdrawn" or (was["event"] == "absent" and _sessions(was["since"], last_day) > WAIT):
            out[key] = "its evidence has been away for more than %d sessions: it is withdrawn, and what was measured stands" % WAIT
        elif was["event"] == "absent" and through < was["reached"]:
            out[key] = "the evidence of this run ends before what stands"
    return out


def evidence_rows(written: Sequence[Dict[str, Any]], held: Sequence[Tuple[Any, str]], last_day: str, through: Optional[str] = None, stopped: bool = False) -> List[Dict[str, Any]]:
    """What the ledger writes of streams whose evidence does not come any more as it was measured (ruling Q2 of 81057265): the measurement
    that stands is kept; its evidence is marked "absent" at once and, still away after WAIT sessions of the exchange, "withdrawn", for good.
    When it comes again within them - the stream is told as it stands, or told again as a revision - it "answers". Each is dated by the
    last session that is over (`last_day`), never by how far the prices of the run happen to reach (`through`; P1-2 of 1724b16a: a history
    that was cut off at 6 November dated its own absence, and six answers, 6 November).
    stopped: this run looked at none of it (interrupted()). An absence that such a run is part of asks for evidence through that session; and as long as
    it goes on, a later session that was stopped too, or on which the evidence was looked at and still missing, asks for more: that is one row more of
    the same absence, with its first day; and so is the stop itself, when the absence was an ordinary one until then (P1 of ChatGPT's review of bc56c427: a history that ended before the stopped session answered, and the ten sessions began anew)."""
    far: Dict[Tuple[str, ...], str] = {}
    for r in written:
        if r["row_kind"] not in ("bound", "evidence"):
            far[stream_of(r)] = max(far.get(stream_of(r), ""), str(r["session"]))
    last, now, out = _marks(written), {tuple(k): why for k, why in held}, []
    for key in [*now, *(k for k in last if k not in now)]:
        was = last.get(key) or {"event": "answers", "n": 0, "since": last_day, "reached": ""}
        reached = max(was["reached"], far.get(key, ""), through or last_day)
        if was["event"] == "absent" and _sessions(was["since"], last_day) > WAIT:
            event = "withdrawn"
        elif key not in now:
            event = "answers" if was["event"] == "absent" else ""
        elif was["event"] == "answers":
            event, was = "absent", dict(was, since=last_day)
        else:
            event = "absent" if was["event"] == "absent" and (stopped or was.get("interrupted")) and (reached > was["reached"] or not was.get("interrupted")) else ""
        if event:
            part = {"interrupted": True} if event == "absent" and (stopped or was.get("interrupted")) else {}
            ref = pf.row_id("O1", "evidence", *key, was["n"] + 1)
            name = key[0] == "name"
            row = {"ref": ref, "revision": 0, "row_kind": "evidence", "decision_session": key[4] if name else last_day, "session": last_day, "source": key[2],
                   "way": key[3], "symbol": key[5] or None if name else None, "event": event, "class": key[1],
                   "body": _json({"stream": list(key), "why": now.get(key, "it is told as it stands, or as a revision"), "since": was["since"], "reached": reached, "n": was["n"] + 1, **part})}
            out.append(dict(row, id=_id(row)))
    return out


def interrupted(written: Sequence[Dict[str, Any]], last_day: str) -> List[Dict[str, Any]]:
    """What a run that ends without a choice of sources (Unsettled) leaves of each stream that stands (`written`: the rows of one class): that its evidence was not
    looked at on this session, as an absence that only evidence through this session can end. A stream that was absent already keeps its first day, and one that has been away for too long is
    withdrawn, as on any evening; the next run that tells a stream says that it answers. P1-1 of ChatGPT's ruling on e9aebc11: the evidence of a portfolio went on
    the evening of such a run, no row said so, and the ten sessions began with the next run: "An interruption cannot restart a waiting period." """
    stands = dict.fromkeys(stream_of(r) for r in written if r["row_kind"] not in ("bound", "evidence"))
    return evidence_rows(written, [(key, "the run of this session was not settled: its evidence was not looked at") for key in stands], last_day, last_day, True)


# --------------------------------------------------------------------------- the market's states
def read_market(now: _dt.datetime, opener: Callable[..., Any]) -> Dict[str, Any]:
    """The live exit rule's own reading of the US market (scripts.market_regime), with the figures that each session's state was made of:
    {"ok", "by_day", "fund_days", "vix_days", "fund_unadjusted", "inputs": {session: {...}}, "rule"} or {"ok": False, "why"}."""
    from scripts import market_regime as mr  # noqa: PLC0415
    spy, vix = mr._bars("SPY", opener, now.timestamp()), mr._bars("%5EVIX", opener, now.timestamp())      # one answer for each series: the state and its figures are of the same reading
    if len(spy) < 51:
        return {"ok": False, "why": "S&P 500 fund history not read"}
    if (now.date() - spy[-1][0]).days > 5:                                     # market_regime.read_states()' own test of an old answer
        return {"ok": False, "why": "the last S&P 500 fund session read is %s" % spy[-1][0].isoformat()}
    closes, at = [b[4] for b in spy], {b[0]: b[4] / (b[5] or 1.0) for b in vix}
    got: Dict[str, Any] = {"ok": True, "by_day": mr.states_by_day(spy, vix), "fund_days": [b[0] for b in spy], "vix_days": [b[0] for b in vix], "rule": mr.__version__, "inputs": {}}
    if isinstance(spy, mr._Bars):
        got["fund_unadjusted"] = spy.unadjusted
    for i in range(50, len(spy)):
        d, seen = spy[i][0], closes[max(0, i - 249): i + 1]
        got["inputs"][d] = {"fund_close": closes[i], "vix_close": at.get(d), "fund_closes": len(seen), "fund_sha256": dr.digest(_json([repr(v) for v in seen])),
                            "figures": {k: v if v is None else round(v, 6) for k, v in mr.metrics(closes[: i + 1], at.get(d)).items()}}
    return got


def state_rows(written: Sequence[Dict[str, Any]], read: Dict[str, Any], sessions: Sequence[_dt.date], through: _dt.date, cls: str, read_at: str
               ) -> Tuple[Dict[_dt.date, Dict[str, Any]], _dt.date, List[Dict[str, Any]], int]:
    """(the state of each session, how far they reach, the rows that bind those not bound yet, how many bound ones read otherwise today).
    `sessions`: from the one before the first decision to the last finished one. `through`: how far the run tells; it says which states are
    bound and returned, and nothing of how long one was waited for: the WAIT sessions are counted to the last finished session (P1-3 of ChatGPT's
    review of 80c66a4c: counted to `through`, a price that stopped or a second state that lacked brought the first one back into its wait, and
    it was never bound as not read). A session's state is bound once, with the figures and the reading that it was made
    of, and used as it was bound: an answer that comes without the VIX, or with other closes, moves no stop of a day that was told
    (P1-10 of 81057265: with the VIX missing the states still read as whole, and a stop stood at 90 in place of 92). A state whose inputs
    are not whole - the live rule's own test, exit_plan.state_inputs_gap() - is none: the ledger waits for it, as it waits for a price; one
    that has not come after WAIT sessions is bound as not read, and stays so."""
    from scripts import exit_plan as ep  # noqa: PLC0415
    held = {_dt.date.fromisoformat(str(r["session"])): json.loads(r["body"]) for r in written if r["row_kind"] == "bound" and r["event"] == "state"}
    states: Dict[_dt.date, Dict[str, Any]] = {}
    rows: List[Dict[str, Any]] = []
    other, days = 0, [d for d in sessions if d <= through]
    for n, d in enumerate(days):
        today = (read["by_day"] or {}).get(d)
        gap = "no state was read for the session" if today is None else ep.state_inputs_gap(read, read["by_day"], d)
        if d in held:
            said = held[d]["state"]
            other += bool(said is not None and not gap and said != today)
        elif not gap:
            said = dict(today)
        elif len(sessions) - n <= WAIT:                                       # counted to the last finished session, whatever `through` is
            return states, days[n - 1] if n else sessions[0] - _dt.timedelta(days=1), rows, other
        else:
            said = None
        if d not in held:
            rows.append(_bound(cls, d.isoformat(), "state", {"state": said, "why": "" if said is not None else gap, "inputs": (read.get("inputs") or {}).get(d) if said is not None else None,
                                                             "read_at": read_at, "from": "Yahoo chart: SPY and ^VIX", "rule": "scripts/market_regime.py %s" % read.get("rule", "")}))
        if said is not None:
            states[d] = said
    return states, through, rows, other


# --------------------------------------------------------------------------- what the ledger is bound to
class Unbound(RuntimeError):
    """What the ledger was begun with, or a decision that it follows, is not there any more as it was. `session` and `sort`: what the
    ledger writes of it (stop_rows): "contradiction" - the evidence says something else now; "absent" - it does not answer; "" - nothing."""

    def __init__(self, why: str, session: str = "", sort: str = ""):
        super().__init__(why)
        self.session, self.sort = session, sort


def settings_of(capital: float, first: str, rule_sha: str) -> Dict[str, Any]:
    """Everything of this program that a figure of the ledger depends on."""
    return {"capital": capital, "first": first, "rules": pf.RULES, "limits": pf.LIMITS, "ways": WAYS, "F1": F1, "horizons": HORIZONS, "longer": LONGER, "ticket_pct": TICKET_PCT,
            "wait": WAIT, "exit_rule": rule_sha, "portfolio": pf.__version__, "ledger": __version__}


def _bound(cls: str, session: str, event: str, body: Dict[str, Any], n: Optional[int] = None) -> Dict[str, Any]:
    """n: the number of an event that can happen again, on one session too: "Each transition needs its own sequence identity" (P1-1 of ChatGPT's
    review of 4892dde7 - a proof was away, there, and away again on one evening; the second absence had the first one's name, was never
    written, and the proof was accepted after its ten sessions)."""
    row = {"ref": pf.row_id("O1", "bound", cls, session, event, *([] if n is None else [str(n)])), "revision": 0, "row_kind": "bound", "decision_session": session, "session": session, "source": None, "way": None, "symbol": None,
           "event": event, "class": cls, "body": _json(body)}
    return dict(row, id=_id(row))


EXECUTED = ("bought", "not_filled", "sold", "stopped", "settled", "dividend", "split", "stop_placed")      # what a portfolio reads of a name's prices
ENDED = ("contradicted", "withdrawn")                                        # a class with one of these rows is stopped for good
WITHOUT = {"missing": "no decision of this class was sealed for the session", "conflict": "the seals of the session conflict"}


def said_of(r: Dict[str, Any]) -> Dict[str, Any]:
    """What a bound decision holds of its receipts: the name of each - of a technical one too (P1-1 of 1724b16a: "Bind completed decisions,
    including technical identities"), which is made of all that the receipt says."""
    return {"class": r.get("class"), "kind": r["kind"], "receipts": dict({s: p["receipt_id"] for s, p in (r.get("parts") or {}).items()}, **({"technical": r["technical"]} if r.get("technical") else {})),
            "days": {s: day_of(r, s) for s in pf.SOURCES}, "withdrawn": sorted([*k, v] for k, v in (r.get("withdrawn") or {}).items())}


def against(bound: Dict[str, Any], today: Optional[Dict[str, Any]]) -> str:
    """What the receipts of today (said_of(), or None) say against a decision as it was bound: "" - nothing; "absent" - a proof that it had
    does not answer, and nothing says otherwise; "contradiction" - another receipt, one more, or another withdrawal stands in its place
    (P1-1 of 1724b16a: "Distinguish missing proof from contradictory proof" - the proof of one source was away, the other's was there,
    and the class was stopped for good)."""
    if today is None:
        return "absent"
    had, have = bound["receipts"], today["receipts"]
    if any(had.get(s) != name for s, name in have.items()) or any(w not in bound["withdrawn"] for w in today["withdrawn"]):
        return "contradiction"
    if set(had) - set(have) or len(today["withdrawn"]) < len(bound["withdrawn"]):
        return "absent"
    return "" if today == bound else "contradiction"


def _ties(written: Sequence[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """(the rows that bind, the seals of them), each seal with its body read. The seals count the marks of the evidence too (_under_seal)."""
    bound = [r for r in written if r["row_kind"] == "bound"]
    return [r for r in bound if r["event"] != "ties"], sorted((dict(r, said=json.loads(r["body"])) for r in bound if r["event"] == "ties"), key=lambda r: r["said"].get("n", -1))


def _under_seal(written: Sequence[Dict[str, Any]]) -> List[str]:
    """The names of the rows that a seal stands for: every tie, and every mark that a stream's evidence went, came or was withdrawn."""
    return [r["id"] for r in written if r["row_kind"] == "evidence" or (r["row_kind"] == "bound" and r["event"] != "ties")]


def _sealed(ids: Sequence[str]) -> Dict[str, Any]:
    return {"n": len(ids), "sha256": dr.digest("|".join(sorted(ids)))}


def seal(written: Sequence[Dict[str, Any]], new: Sequence[Dict[str, Any]], cls: str) -> List[Dict[str, Any]]:
    """The one row that seals the ties of a class as they stand after `new` is added: how many they are, the digest of their ids, and the
    seal before it. [] when this run binds nothing new. `written`: the rows of that class. A reader who holds the table can tell from the
    last seal whether a tie was taken away."""
    if not new:
        return []
    seals = _ties(written)[1]
    said = dict(_sealed(_under_seal([*written, *new])), previous=seals[-1]["id"] if seals else None)
    row = {"ref": pf.row_id("O1", "bound", "ties", cls, said["n"], said["sha256"]), "revision": 0, "row_kind": "bound", "decision_session": new[-1]["decision_session"], "session": new[-1]["session"],
           "source": None, "way": None, "symbol": None, "event": "ties", "class": cls, "body": _json(said)}
    return [dict(row, id=_id(row))]


def verify(written: Sequence[Dict[str, Any]]) -> List[str]:
    """What is wrong with the ties of one class by themselves (`written`: the rows of that class): [] when they are complete. It needs
    nothing but the table's own rows, so anyone who reads the table can run it. The seals are one chain, the last one seals exactly the
    ties that are there; the class has its settings, once; every order and every name has the decision of its session; every name that
    something was measured of has its price source, and so has every purchase of a portfolio and the index of every return that names it
    (P1-2 of 7293e9cf). A name that no source has a price of is told "not measurable" and is bound to none:
    when its history is stored later it is bound then, and told again as a revision (the automatic review of 4eeb1055). First of all each
    row's name has to be the one that its contents give (_id): a seal of names is then a seal of what the rows say."""
    ties, seals = _ties(written)
    out: List[str] = ["a row of the ledger does not say what it was written with"] if any(r["id"] != _id(r) for r in written) else []
    if any(r["row_kind"] != "bound" for r in written) and not ties:
        out.append("the ledger holds rows and nothing that binds them")
    if ties and not seals:
        out.append("the ledger's ties were never sealed")
    for n, x in enumerate(seals):
        if x["said"].get("previous") != (seals[n - 1]["id"] if n else None) or (n and x["said"].get("n", 0) <= seals[n - 1]["said"].get("n", 0)):
            out.append("the seals of the ledger's ties are not one chain")
            break
    if seals and {k: seals[-1]["said"].get(k) for k in ("n", "sha256")} != _sealed(_under_seal(written)):
        out.append("the ledger's ties are not those that it sealed last")
    if len({r["class"] for r in written}) > 1:
        out.append("rows of more than one class were given: each class is verified by itself")
    decided = {str(r["decision_session"]) for r in ties if r["event"] == "decision"}
    followed = {r["symbol"] for r in ties if r["event"] == "source"}
    if written and sum(1 for r in ties if r["event"] == "settings") != 1:
        out.append("the ledger has no settings that it was begun with, or more than one")
    told = [r for r in written if r["row_kind"] == "name" or (r["row_kind"] == "portfolio" and r.get("symbol"))]
    if any(str(r["decision_session"]) not in decided for r in told):
        out.append("a row of the ledger follows a decision that is not bound")
    if any(r["symbol"] not in followed for r in written if r["row_kind"] == "name" and r["event"] != "not_measurable"):      # what was measured was measured on a source
        out.append("a name of the ledger has no bound price source")
    if any(r["symbol"] not in followed for r in written if r["row_kind"] == "portfolio" and r["event"] in EXECUTED):
        out.append("a purchase of the ledger's portfolios has no bound price source")
    if SPY not in followed and any(_benchmark(r) for r in written):
        out.append("a return of the index in the ledger has no bound price source")
    states = {str(r["session"]) for r in ties if r["event"] == "state"}
    if any(str(r["session"]) not in states for r in written if r["row_kind"] == "portfolio" and r["event"] == "close"):
        out.append("a close of the ledger has no bound state of the market")
    return out


def _again(ties: Sequence[Dict[str, Any]], cls: str, session: str, event: str, body: Dict[str, Any]) -> Dict[str, Any]:
    """The row of an event that can come back: "absent" or "answers", each with its number among the class's own (`ties`)."""
    n = sum(1 for r in ties if r["event"] == event)
    return _bound(cls, session, event, dict(body, n=n), n)


def _away_since(ties: Sequence[Dict[str, Any]]) -> Optional[str]:
    """The session since which the proof of a decision has been away, or None: marked "absent" and not "answers" since."""
    since, back = ([str(r["session"]) for r in ties if r["event"] == what] for what in ("absent", "answers"))
    return max(since) if len(since) > len(back) else None


def check(written: Sequence[Dict[str, Any]], every: Sequence[Dict[str, Any]], without: Dict[str, str], settings: Dict[str, Any], last_day: str) -> None:
    """Raises Unbound unless the ties of a class are complete and what they bind is still there as it was: its settings, each decision,
    and each session that was bound as having none. `written`: the rows of that class; `every`: its decisions that can be proven today;
    `without`: the sessions that have none today, with their kind; `last_day`: the last session that is over. Called before the first return,
    figure and row of the class: with nothing wrong it says nothing. The settings are held first: a ledger that was begun on other ones
    says that, whatever else differs. A proof that comes back after its WAIT sessions is not accepted, whether a run looked in between or
    not (P1-2 of 1724b16a: "Apply the elapsed exchange-session deadline before accepting restoration")."""
    for wrong in verify(written):
        raise Unbound(wrong)
    today, ties = {r["session"]: r for r in every}, _ties(written)[0]
    if any(r["event"] in ENDED for r in ties):
        raise Unbound("this class was stopped for good: %s; only a registered amendment goes on from there" % json.loads(next(r["body"] for r in ties if r["event"] in ENDED))["why"])
    if any(r["event"] == "settings" and r["body"] != _json(settings) for r in ties):
        raise Unbound("the settings are not those that the ledger was begun with")
    absent: Optional[Unbound] = None
    for r in sorted(ties, key=lambda r: str(r["session"])):
        day = str(r["session"])
        if r["event"] == "decision":
            sort = "contradiction" if day not in today and without.get(day) == "conflict" else against(json.loads(r["body"]), said_of(today[day]) if day in today else None)
            if sort == "contradiction":
                raise Unbound("a decision that the ledger follows is another one now", day, sort)
            if sort:
                absent = absent or Unbound("a decision that the ledger follows cannot be proven any more", day, sort)
        if r["event"] in WITHOUT and (day in today or without.get(day) != r["event"]):
            raise Unbound("a session that the ledger holds as without a decision has one now, or is without one for another cause", day, "contradiction")
    if absent is not None:
        raise absent
    away = _away_since(ties)
    if away is not None and _sessions(away, last_day) > WAIT:
        raise Unbound("the proof of a decision came back after more than %d sessions" % WAIT, away, "absent")


def stop_rows(written: Sequence[Dict[str, Any]], stop: Unbound, cls: str, through: str) -> List[Dict[str, Any]]:
    """What the ledger writes of a stop, under a seal of its own (ruling Q1 of 81057265). A contradiction is written at once and ends the
    class for good: "an established contradiction stays blocked even if the evidence returns". Evidence that does not answer is marked
    "absent" at once; when it is still away after WAIT sessions of the exchange it is "withdrawn", and that is for good too. [] for a stop
    that says nothing of the evidence (other settings, ties that do not hold): those are not written over."""
    if not stop.sort or verify(written):
        return []
    ties = _ties(written)[0]
    if stop.sort == "contradiction":
        new = [_bound(cls, through, "contradicted", {"why": str(stop), "decision_session": stop.session})]
    else:
        open_ = _away_since(ties)
        if open_ is None:
            new = [_again(ties, cls, through, "absent", {"why": str(stop), "decision_session": stop.session})]
        elif _sessions(open_, through) > WAIT:
            new = [_bound(cls, through, "withdrawn", {"why": "the evidence of a decision has been away since %s" % open_, "decision_session": stop.session})]
        else:
            return []
    new = [r for r in new if r["ref"] not in {x["ref"] for x in ties}]
    return new + seal(written, new, cls)


def bind(written: Sequence[Dict[str, Any]], every: Sequence[Dict[str, Any]], follow: Sequence[Dict[str, Any]], settings: Dict[str, Any], cls: str,
         without: Optional[Dict[str, str]] = None) -> List[Dict[str, Any]]:
    """The rows that bind the ledger to its settings and to the receipt of each session in `follow`, where they are not there yet: every finished
    session's, whether its prices are stored yet or not (P1-1 of 1724b16a: "Bind completed decisions ... independently of price readiness" -
    a receipt that was read on the evening of its session, before the prices came, could go again without a word). `every`
    is all that can be proven today. A decision that was bound and is another one now raises Unbound: it is never taken for a purchase again
    and nothing after it is written. One whose proof is away stops no other from being bound (P1-1 of 7293e9cf: "A suspended class must
    preserve what it observes without continuing its economic simulation"). Prices may be told again; a decision may not.
    `without` ({session: "missing" | "conflict"}): each finished session that has no decision is bound as that, once: a receipt that
    turns up for it later is never a purchase (check()). A session that has its decision here is none of them."""
    said = said_of
    have = {r["ref"]: r for r in written if r["row_kind"] == "bound"}
    today = {r["session"]: r for r in every}
    start = _bound(cls, settings["first"], "settings", settings)
    for r in have.values():
        if r["event"] == "settings" and r["class"] == cls and r["body"] != start["body"]:
            raise Unbound("the settings are not those that the ledger was begun with")
        if r["event"] == "decision":
            now = today.get(str(r["session"]))
            sort = against(json.loads(r["body"]), None if now is None else said(now))
            if sort == "contradiction":
                raise Unbound("a decision that the ledger follows is another one now")
    decided = {str(r["session"]) for r in have.values() if r["event"] == "decision"}
    rows = [start, *(_bound(r.get("class") or "rehearsal", r["session"], "decision", said(r)) for r in follow),
            *(_bound(cls, day, kind, {"why": WITHOUT[kind]}) for day, kind in sorted((without or {}).items()) if day not in decided)]
    return [r for r in rows if r["ref"] not in have]


def read_back(back: Sequence[Dict[str, Any]], rows: Sequence[Dict[str, Any]]) -> bool:
    """Whether each of `rows` is in the table once, with every column as it was written, the time of the writing too."""
    keys = [c["name"] for c in SCHEMA]
    line = lambda r: tuple(None if r.get(k) is None else str(r[k]) for k in keys)  # noqa: E731
    mine = {r["id"] for r in rows}
    return len(mine) == len(rows) and sorted(map(repr, (line(r) for r in back if r["id"] in mine))) == sorted(map(repr, (line(r) for r in rows)))


def day_of(receipt: Dict[str, Any], source: str) -> str:
    return str(((receipt.get("sources") or {}).get(source) or {}).get("day") or "technical")


def summary(got: Dict[str, Any], receipts: Sequence[Dict[str, Any]], conflicts: Sequence[str], missing: Sequence[str], held: Sequence[Tuple[Any, str]] = ()) -> List[str]:
    """Counts, causes and percentages. No symbol and no amount. `held`: the streams whose evidence is not there as it was measured: no
    figure of today is said of them (ruling Q2 of 81057265)."""
    away = {tuple(k): why for k, why in held}
    out = ["%d decision(s) (%s): %d economic, %d technical; %d session(s) without a receipt; %d with a conflict" % (
        len(receipts), got["class"], sum(1 for r in receipts if r["kind"] == "economic"), sum(1 for r in receipts if r["kind"] != "economic"), len(missing), len(conflicts))]
    out += ["%s: %d day(s) whole, %d technical, %d off" % (source, sum(1 for r in receipts if day_of(r, source) in ("BUY", "NO BUY")), sum(1 for r in receipts if day_of(r, source) == "technical"),
                                                            sum(1 for r in receipts if day_of(r, source) == "OFF")) for source in pf.SOURCES]
    for (source, way), b in got["books"].items():
        if ("portfolio", got["class"], source, way) in away:
            out.append("%s, %s: no figure is said today: %s" % (source, way, away[("portfolio", got["class"], source, way)]))
            continue
        if not b["values"]:
            continue
        done: Dict[str, int] = {}
        for r in b["rows"]:
            if r["event"] != "close":
                done[r["event"]] = done.get(r["event"], 0) + 1
        last = max(b["values"])
        closes = [r for r in b["rows"] if r["event"] == "close"]
        out.append("%s, %s, %s to %s: %+.2f %%%s%s; %s" % (source, way, min(b["values"]), last, 100 * (closes[-1]["equity"] / closes[-1]["capital"] - 1),
                                                           "" if b["whole"] else " (ends at %s: what follows cannot be told)" % b["not_whole_from"],
                                                           " (the pilot has ended)" if b["ended"] else "", ", ".join("%s %d" % kv for kv in sorted(done.items()))))
    seen: Dict[Tuple[str, str, str, str], List[float]] = {}
    count: Dict[Tuple[str, str, str, str], int] = {}
    unsaid = {k for k in away if k[0] == "name"}
    if unsaid:
        out.append("names whose evidence is not there as it was measured, left out of what follows: %d" % len(unsaid))
    for r in got["rows"]:
        if r["row_kind"] == "name" and stream_of(r) not in unsaid:
            body = json.loads(r["body"])
            who = (r["class"], r["source"], "not recommended" if body["decision"] != "BUY" else "recommended and withdrawn" if body["withdrawn"] else "recommended")
            if r["event"] in ("filled", "not_filled", "not_measurable"):
                count[(*who, r["event"])] = count.get((*who, r["event"]), 0) + 1
            elif r["event"].startswith(("after_", "by_the_rule")) and body.get("net") is not None:
                seen.setdefault((*who, r["event"]), []).append(body["net"])
    words = {"filled": "the simulated order filled", "not_filled": "the simulated order did not fill", "not_measurable": "not measurable"}
    out += ["names, %s, %s, %s: %s (%d)" % (*k[:3], words[k[3]], n) for k, n in sorted(count.items())]
    out += ["names, %s, %s, %s, simulated, %s: %d, mean %+.2f %%, %d above zero" % (*k, len(v), 100 * sum(v) / len(v), sum(1 for x in v if x > 0)) for k, v in sorted(seen.items())]
    causes: Dict[str, int] = {}
    for r in got["rows"]:
        why = json.loads(r["body"]).get("why") if r["row_kind"] == "name" and r["event"] == "not_measurable" else None
        if why:
            causes[why] = causes.get(why, 0) + 1
    out += ["not measurable: %s (%d)" % kv for kv in sorted(causes.items())]
    return out


# --------------------------------------------------------------------------- reading and writing
def _dead(raw: Dict[str, List[Dict[str, Any]]], halts: Collection[_dt.date]) -> set:
    """The days without trading: the verified ones, and a day that any source shows without volume."""
    dead = set(halts)
    for rows in raw.values():
        dead |= {_dt.date.fromisoformat(str(r["date"])[:10]) for r in rows if pf._number(r.get("volume")) == 0}
    return dead


def choose(raw: Dict[str, List[Dict[str, Any]]], halts: Collection[_dt.date], need: Sequence[_dt.date]) -> Optional[str]:
    """The ONE source a name is followed on: the first, the deep history before the research tables, that holds every day of `need` (the
    days before its first decision, and that session), a day without trading counting as held. When none does, the first of those that
    hold the most of them. It looks at nothing after that session. None: no source has a row of the name. A day is held when its bar can
    be USED - every price, the adjustment and the volume (P1-6 of 81057265: a bar without its adjustment was counted, and the name was
    bound to a source on which its own entry could not be read). None too when no source has a usable bar on any of those days
    (P1-3 of 1724b16a: "Require usable observations within the permitted source-selection window before binding" - a history of bars without
    their adjustment, or of the days after the decision alone, was taken for good and shut out the whole one that came later)."""
    dead, days = _dead(raw, halts), set(need)
    good = {s: {r[0] for r in xr.rows_of(raw[s]) if None not in r} & days for s in xr.SOURCES if raw.get(s)}
    holds = {s: len(g | (dead & days)) for s, g in good.items() if g}
    return max(holds, key=lambda s: holds[s], default=None)


def one_source(raw: Dict[str, List[Dict[str, Any]]], halts: Sequence[_dt.date], events: Optional[Dict[str, Any]], need: Sequence[_dt.date] = (), bound: Optional[str] = None) -> Optional[pf.Name]:
    """The evidence of one name from one source: `bound`, the one that the ledger chose for it, else choose(). A name whose bound source holds
    nothing of it any more has no prices: it never moves to the prices of another. A name that no source can be chosen for has none
    either (P1-2 of 7293e9cf: "Do not allow the diagnostic fallback ... to supply executable prices" - with every high missing up to the
    day of a purchase, that purchase was made and stopped on a source that nothing bound). A bar with a volume on a day without
    trading stays, so that the contradiction is told."""
    best = bound or choose(raw, halts, need)
    if best is None or not raw.get(best):
        return None
    volume = {_dt.date.fromisoformat(str(r["date"])[:10]): pf._number(r.get("volume")) for r in raw[best]}
    return pf.Name(xr.rows_of(raw[best]), {d: v for d, v in volume.items() if v is not None}, _dead(raw, halts), events)


def source_of(raw: Dict[str, List[Dict[str, Any]]], halts: Collection[_dt.date], days: Sequence[_dt.date], decided: Sequence[str]) -> List[Tuple[Optional[str], str]]:
    """[(the source that choose() takes for a decision, its session)] of a name that is bound to none yet, for each of its decisions in their order:
    on the days before the decision, and that session. None: no source has a usable bar of those. Which of them the name is followed on
    is choose_sources()'s to say."""
    return [(choose(raw, halts, [d for d in days if d.isoformat() <= day][-(max(xr.LOOKBACK, pf.LIQUIDITY_DAYS) + 2):]), day) for day in decided]


def bind_sources(written: Sequence[Dict[str, Any]], chosen: Dict[str, Optional[str]], begins: Dict[str, str], cls: str) -> List[Dict[str, Any]]:
    """The rows that bind each name to the source it was first followed on, where there is none yet: one for a name in each class
    (`written`: the rows of that class). What a rehearsal chose is nothing to the decisions of record."""
    have = {r["symbol"] for r in written if r["row_kind"] == "bound" and r["event"] == "source" and r["class"] == cls}
    out = []
    for s in sorted(chosen):
        if chosen[s] and s not in have:
            row = dict(_bound(cls, begins[s], "source", {"source": chosen[s]}), symbol=s, ref=pf.row_id("O1", "bound", "source", cls, s))
            out.append(dict(row, id=_id(row)))
    return out


def decided(rows: Iterable[Dict[str, Any]]) -> Dict[str, set]:
    """{name: the sessions of the decisions that something was measured of it for} in this telling. ONE DEFINITION for the choice of a source
    (choose_sources) and for the tie that binds it (measured). A place that a portfolio reserved or refused is no measurement: the order's own
    fill, or that it had none, is, by any of the ways. The index is measured by a return of it alone."""
    out: Dict[str, set] = {}
    for r in rows:
        if r.get("symbol") and "all" not in _lacks(r) and (r["row_kind"] == "name" or r["event"] in ("bought", "not_filled")):
            out.setdefault(r["symbol"], set()).add(str(r["decision_session"]))
        if _benchmark(r):
            out.setdefault(SPY, set()).add(str(r["decision_session"]))
    return out


def measured(rows: Iterable[Dict[str, Any]]) -> Dict[str, str]:
    """{name: the session of the first decision that something was measured of it for} (decided()): its source is bound with it, and is dated by
    it (P1-2 of ChatGPT's review of 92256f6e: "Derive the binding's decision session from the first accepted measurement of that source"
    - a source was bound to the 5th for a figure of the 9th). One that could not be measured is bound to none (ruling Q3 on message 60):
    it is told again, as a revision, when a usable history of it arrives - from whichever source."""
    return {s: min(days) for s, days in decided(rows).items()}


def _benchmark(r: Dict[str, Any]) -> bool:
    """Does the row name a return of the index? The index is bound to its source with the first of them, and not before (P1-3 of 7293e9cf: one
    bar of the deep history on the day of the first decision bound it, and the whole history that came later could not be used)."""
    return r["row_kind"] == "name" and "spy" in r["body"] and json.loads(r["body"]).get("spy") is not None


def settled(market: pf.Market, last_day: _dt.date, bound: Optional[Collection[str]] = None, reached: Optional[_dt.date] = None,
            since: Optional[Dict[str, _dt.date]] = None) -> _dt.date:
    """The last session that every name is stored for: a day with a bar or a verified day without trading. A name that has had
    neither for WAIT sessions is not waited for any longer, and neither is one with no prices at all. `reached`: the last session that the
    ledger tells already. Only what it was measured on - the names in `bound` - can take that back: "A new candidate with insufficient
    history must not move the completion date backwards for previously measured streams" (P1-3 of 7293e9cf).
    `since`: of a name that is not in `bound`, the session of its decision (follow()). It holds back from that session on and no
    further: the sessions before its decision are not its own to take, whether the ledger ran on them or not (P1-1 of ChatGPT's review of
    80c66a4c: a ledger that was begun on the evening of a new name's decision lost the sessions since that name's last bar, and one that
    had run the evening before kept them)."""
    if reached is not None:
        old = market._replace(names={s: v for s, v in market.names.items() if s in (bound or ())})
        return min(settled(old, last_day), max(reached, settled(market, last_day, bound, None, since)))
    sessions = [d for d in market.sessions if d <= last_day]
    oldest = sessions[-min(WAIT, len(sessions))]
    ends = {s: max([n.rows[-1][0] if n.rows else _dt.date.min, *(d for d in n.halts if d <= last_day)]) for s, n in market.names.items()}
    floor = {s: max((d for d in sessions if d < day), default=_dt.date.min) for s, day in (since or {}).items() if s not in (bound or ())}
    return min([last_day, *(max(d, floor.get(s, d)) for s, d in ends.items() if d >= oldest)])


def sql_sealed(p: str, d: str, first: str) -> str:
    return dr.Store(None, p, d, "US").sql(first).replace("WHERE session = DATE", "WHERE session >= DATE")


def _out(text: str) -> None:
    print("[paper-ledger] " + text, flush=True)


def main(argv: Optional[Sequence[str]] = None, *, now: Optional[_dt.datetime] = None, session: Any = None, opener: Optional[Callable[..., Any]] = None,
         env: Optional[Dict[str, str]] = None) -> int:
    ap = argparse.ArgumentParser(description="What became of every sealed decision, on paper")
    ap.parse_args(list(argv) if argv is not None else None)
    env, now = dict(os.environ) if env is None else env, now or _dt.datetime.now(UTC)
    token = (env.get("EODHD_API_KEY") or "").strip()

    def public(exc: BaseException) -> str:                                    # the public log never carries a symbol or the key
        said = "%s: %s" % (type(exc).__name__, exc)
        return re.sub(r"[A-Z0-9][A-Z0-9.\-]*\.US\b", "<symbol>", said.replace(token, "***") if token else said)[:300]

    try:
        import archive_market_series as ams  # noqa: PLC0415
        import paper_recommendations as pr  # noqa: PLC0415
        begun = _dt.date.fromisoformat(env.get("TFB_PAPER_LEDGER_FROM") or "2027-01-04").isoformat()
        asked = _dt.date.fromisoformat(env["TFB_PAPER_REHEARSAL_FROM"]).isoformat() if env.get("TFB_PAPER_REHEARSAL_FROM") else ""
        capital = float(env.get("TFB_PAPER_START_SAR") or 80000) / SAR            # the paper book's own start, in dollars
        if not (math.isfinite(capital) and capital > 0):
            raise RuntimeError("TFB_PAPER_START_SAR is not a number above zero")
        tables = pr.Tables(session if session is not None else ams.make_session(), env.get("TFB_BQ_PROJECT", ""), env.get("TFB_BQ_DATASET", ""), env.get("TFB_BQ_LOCATION", "US"))
        select = ("SELECT * REPLACE (CAST(decision_session AS STRING) AS decision_session, CAST(session AS STRING) AS session, "
                  "FORMAT_TIMESTAMP('%%Y-%%m-%%dT%%H:%%M:%%E6SZ', written_at) AS written_at) "
                  "FROM `%s.%s.%s`" % (tables.project, tables.dataset, TABLE))
        written = tables.query(select) if tables.present(TABLE) else []         # the ledger first: what it is bound to is held before anything is said
        if len({r["id"] for r in written}) != len(written):
            raise RuntimeError("the ledger holds a row twice")
        if any(r["class"] not in CLASSES for r in written):
            raise RuntimeError("the ledger holds a row of no class")
        reg = xr.registry()
        by_day: Dict[str, List[Dict[str, Any]]] = {}
        for r in tables.query(sql_sealed(tables.project, tables.dataset, min(begun, asked or EARLIEST))) if tables.present(dr.TABLE) else []:
            row = json.loads(r["row_json"])
            if row.get("receipt_id"):
                by_day.setdefault(row["session"], []).append(dict(row, written_at=dr._micros(row["written_at"])))
        last_day = last_session(now)
        firsts = {"of record": begun, "rehearsal": asked or first_rehearsal([r for r in written if r["class"] == "rehearsal"], by_day) or begun}
        # WHAT IS OBSERVED IS BOUND FIRST, of both classes, before any price, any state of the market and any rule is read (P1-1 of ChatGPT's review
        # of 7293e9cf): each finished session's decision, or that it had none, or that its seals conflict
        seen = {cls: observe(cls, firsts[cls], settings_of(capital, firsts[cls], reg["rule"]["functions_sha256"]), [r for r in written if r["class"] == cls],
                             {d: v for d, v in by_day.items() if d >= firsts[cls]}, last_day, cls == "of record" or bool(asked)) for cls in CLASSES}
        noted = [r for cls in CLASSES for r in seen[cls]["rows"]]
        if noted and _writes(env):
            put(tables, select, noted, now, env)
        for cls in CLASSES:
            stop, marks = seen[cls]["stop"], [r["event"] for r in seen[cls]["rows"] if r["event"] in ("absent", *ENDED)]
            if stop is not None:                                              # of this class alone: nothing it follows is told, the other one goes on
                _out("%s: stopped: %s" % (cls, public(stop)))
            if noted and _writes(env):
                _out("%s: %d observation(s) bound%s" % (cls, sum(1 for r in seen[cls]["rows"] if r["event"] != "ties"), "; the stop is written: " + ", ".join(marks) if marks else ""))
        if not written and not any(seen[cls]["every"] for cls in CLASSES):
            _out("no decision has been recorded yet: nothing to follow")
        if xr.rule_digest(reg["rule"]["functions"]) != reg["rule"]["functions_sha256"]:
            raise RuntimeError("the live exit rule is not the registered one: register it again before the next run")
        cal = pr._calendar(now)[0]
        states: Dict[str, Any] = {}

        def read_states() -> Dict[str, Any]:                                   # once a run, and only when a class has something to follow
            if not states:
                states.update(read_market(now, opener or ams._default_opener))
                if not states.get("ok"):
                    raise RuntimeError("the market's states were not read")
            return states

        unsettled = False
        for cls in CLASSES:
            if seen[cls]["stop"] is None:
                try:
                    follow(cls, firsts[cls], capital, [*(r for r in written if r["class"] == cls), *seen[cls]["rows"]], seen[cls], tables, select, cal, last_day, reg,
                           read_states, now, env, token, opener)
                except Unsettled as exc:                                      # no finding: nothing of this class is told or bound today, and the other one goes on
                    unsettled = True
                    _out("%s: not settled: %s; nothing is told" % (cls, public(exc)))
                    was = [*(r for r in written if r["class"] == cls), *seen[cls]["rows"]]
                    marks = interrupted(was, last_day)
                    marks += seal(was, marks, cls)
                    for wrong in verify([*was, *marks]) if marks else ():
                        raise RuntimeError("the rows of this run would not hold: %s" % wrong)
                    if marks and _writes(env):
                        put(tables, select, marks, now, env)
                        _out("%s: the interruption is written: %d stream(s) whose evidence was not looked at" % (cls, sum(1 for r in marks if r["row_kind"] == "evidence")))
        return 1 if unsettled or any(seen[cls]["stop"] for cls in CLASSES) else 0
    except Exception as exc:  # noqa: BLE001
        _out("stopped: " + public(exc))
        return 1


EARLIEST = "2026-01-01"                                                      # before the first receipt there is


def first_rehearsal(written: Sequence[Dict[str, Any]], by_day: Dict[str, List[Dict[str, Any]]]) -> str:
    """The session that the rehearsals' ledger begins with when TFB_PAPER_REHEARSAL_FROM names none: the one that it was begun with, else the first
    proved rehearsal; "" - there is none. It is found by itself, whatever the first session of record is
    (P2 of ChatGPT's review of 4892dde7: with that of January, a rehearsal that was proved in November was in no ledger). `written`: the
    rows of that class."""
    begun = [json.loads(r["body"])["first"] for r in written if r["row_kind"] == "bound" and r["event"] == "settings"]
    return min(begun or [r["session"] for r in receipts_of(by_day, "rehearsal")[0]], default="")


def last_session(now: _dt.datetime) -> str:
    """The last session of the exchange that is over, on a half day from its own close (13:00 in New York)."""
    d = now.astimezone(us_sessions.NEW_YORK).date()
    while True:
        h = us_sessions.hours(d)
        if h is not None and _dt.datetime(d.year, d.month, d.day, *h[1], tzinfo=us_sessions.NEW_YORK) <= now:
            return d.isoformat()
        d -= _dt.timedelta(days=1)


def _writes(env: Dict[str, str]) -> bool:
    return (env.get("TFB_PAPER_LEDGER_WRITE") or "off").strip().lower() == "on"


def put(tables: Any, select: str, new: Sequence[Dict[str, Any]], now: _dt.datetime, env: Dict[str, str]) -> int:
    """Appends the rows in one job and reads them back, every column."""
    rows = [dict(r, written_at=now.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ"), run_id=env.get("GITHUB_RUN_ID") or None, script_version=__version__) for r in new]
    if rows:
        append(tables, rows)
        if not read_back(tables.query(select), rows):
            raise RuntimeError("the rows were not read back")
    return len(rows)


def observe(cls: str, first: str, settings: Dict[str, Any], written: Sequence[Dict[str, Any]], by_day: Dict[str, List[Dict[str, Any]]], last_day: str,
            asked: bool = True) -> Dict[str, Any]:
    """What the receipts of one class say today, and the rows that bind it - PURE, from the receipts and the class's own rows alone, so that
    neither a price nor the market's state can keep a finished decision from being bound (P1-1 of 7293e9cf: "Bind the observations of
    completed decisions independently of the calculation path, including an established absence or conflict from the configured first
    session"). {"every": its decisions of the finished sessions that can be proven, "conflicts", "missing", "stop": the Unbound that keeps
    the class from being told, or None, "rows"}. A class whose proof of an older decision is away goes on to bind each decision that it sees,
    and each conflict. That a session had NO decision it says only while every older one answers: a store that does not give what it had
    is no witness of an absence, and the session is bound when it answers again. A class that was stopped for good, or whose own rows do
    not hold, binds nothing. `asked`: its first session was configured; one that was not - the rehearsals without TFB_PAPER_REHEARSAL_FROM -
    begins with its first receipt."""
    receipts, conflicts = receipts_of(by_day, cls)
    every, conflicts = [r for r in receipts if r["session"] <= last_day], [d for d in conflicts if d <= last_day]
    if (first > last_day and not written) or not (asked or written or every or conflicts):      # a ledger that was begun is held to its settings, wherever the beginning was moved to (P1-3 of 92256f6e)
        return {"every": [], "conflicts": [], "missing": [], "stop": None, "rows": []}
    missing = dr.missing_sessions([r["session"] for r in every] + conflicts, _dt.date.fromisoformat(first), _dt.date.fromisoformat(last_day))
    conflict = {d: "conflict" for d in conflicts}
    stop: Optional[Unbound] = None
    try:
        check(written, every, dict({d: "missing" for d in missing}, **conflict), settings, last_day)      # before the first return, the first figure and the first row
    except Unbound as exc:
        stop = exc
    new: List[Dict[str, Any]] = []
    if stop is None or stop.sort == "absent":
        new = bind(written, every, every, settings, cls, conflict if stop else dict({d: "missing" for d in missing}, **conflict))
    if stop is None and _away_since(_ties(written)[0]) is not None:            # the evidence that a run found absent is there again, as it was, and in time (check())
        new.append(_again(_ties(written)[0], cls, last_day, "answers", {"why": "every decision that the ledger follows is proven again"}))
    rows = [*new, *seal(written, new, cls)]
    if stop is not None:
        rows += stop_rows([*written, *rows], stop, cls, last_day)
    for wrong in verify([*written, *rows]) if rows else ():
        raise RuntimeError("the observations of this run would not hold: %s" % wrong)
    return {"every": every, "conflicts": conflicts, "missing": missing, "stop": stop, "rows": rows}


def follow(cls: str, first: str, capital: float, written: List[Dict[str, Any]], seen: Dict[str, Any], tables: Any, select: str, cal: Any, last_day: str,
           reg: Dict[str, Any], read_states: Callable[[], Dict[str, Any]], now: _dt.datetime, env: Dict[str, str], token: str, opener: Optional[Callable[..., Any]]) -> None:
    """One class of evidence, by itself: its decisions since `first` (seen: observe()), its rows of the ledger with those that bind them (`written`),
    its own portfolios, sources and counts."""
    import archive_market_series as ams  # noqa: PLC0415
    import archive_symbol_deep as asd  # noqa: PLC0415
    import paper_recommendations as pr  # noqa: PLC0415
    receipts, conflicts, missing = seen["every"], seen["conflicts"], seen["missing"]
    if not receipts:
        _out("%s: no decision of a finished session since %s; %d session(s) without one" % (cls, first, len(missing)))
        return
    since = (_dt.date.fromisoformat(receipts[0]["session"]) - _dt.timedelta(days=75)).isoformat()
    names = sorted({n["symbol"] for r in receipts for n in names_of(r) if xr._SYM.match(n["symbol"])} | {SPY})
    raw: Dict[str, Dict[str, List[Dict[str, Any]]]] = {}
    for x in tables.query(xr.sql_bars(tables.project, tables.dataset, names, since)):
        if str(x["date"])[:10] <= last_day:
            raw.setdefault(str(x["symbol"]), {}).setdefault(str(x["source"]), []).append(x)
    events = xr.lists_of(names, since, lambda path, q: asd.eodhd_get(path, q, token, opener or ams._default_opener), reg) if token else {}
    dead = pr.Daily(tables, [d for d in cal.sessions(since, last_day)], names, now).halts()
    days = [_dt.date.fromisoformat(d) for d in cal.sessions(since, last_day)]
    decided: Dict[str, List[str]] = {SPY: [r["session"] for r in receipts]}      # the index stands beside every name: each decision is one that it can be bound for (P1-2 of 4892dde7)
    for n in (n for r in receipts for n in names_of(r)):
        decided.setdefault(n["symbol"], []).append(n["session"])
    halts = {s: [_dt.date.fromisoformat(d) for d in dead.get(s) or []] for s in names}
    was = {r["symbol"]: json.loads(r["body"])["source"] for r in written if r["row_kind"] == "bound" and r["event"] == "source"}
    name_of = functools.lru_cache(maxsize=None)(lambda s, of: one_source(raw.get(s) or {}, halts[s], events.get(s), bound=of) if of else None)
    bound = pf.Market(days, {s: n for s, of in was.items() if s in halts for n in [name_of(s, of)] if n}, {}, dict(reg["rule"]["settings"], state_from=_dt.date.min))
    windows = {s: source_of(raw.get(s) or {}, halts[s], days, sorted(set(decided[s]))) for s in names if s not in was}      # once bound, a name stays on its source
    begin, read, read_at = _dt.date.fromisoformat(receipts[0]["session"]), read_states(), now.astimezone(UTC).isoformat()
    states_to = lambda day: state_rows(written, read, [*[d for d in days if d < begin][-1:], *(d for d in days if d >= begin)], day, cls, read_at)  # noqa: E731
    told_to = max((str(r["session"]) for r in written if r["row_kind"] in ("portfolio", "name")), default="")
    reached = _dt.date.fromisoformat(told_to) if told_to else None

    def sure_to(day: _dt.date) -> _dt.date:
        """No choice of sources lets the prices be whole beyond this session. By the names that the ledger is bound to; and by each new name that is
        waited for whatever is chosen - days enough before its first decision on that decision's own table - taken on the table of its decisions
        up to `day` that reaches furthest, and holding back from its first decision that has a table, as in the run itself: a later one that is
        measured on a table has that table's prices to its own day at least, and then those say how far it goes."""
        ends = [settled(bound, last_of, set(was), reached)]
        for s, ws in windows.items():
            mine = [w for w in ws if w[1] <= day.isoformat()]
            tables = [of for of in dict.fromkeys(w[0] for w in mine) if of]
            names_ = [name_of(s, of) for of in tables]
            if not tables or None in names_ or sum(1 for r in names_[0].rows if r[0].isoformat() < next(w[1] for w in mine if w[0]) and r[3] is not None) <= xr.LOOKBACK:
                continue                                                  # on one choice at least it is in no market, or not waited for
            begins_ = {s: _dt.date.fromisoformat(next(w[1] for w in mine if w[0]))}
            ends.append(max(settled(bound._replace(names=dict(bound.names, **{s: n})), last_of, set(was), reached, begins_) for n in names_))
        return min(ends)

    own = lambda keys: {k[2] for k in keys if k[0] == "portfolio" and k[3] == "primary"}  # noqa: E731
    stands, every, last_of = closes_of(written), receipts, _dt.date.fromisoformat(last_day)
    # what was withdrawn for good by the last finished session chooses no source, from the first choice on (P1-1 of ChatGPT's review of 2d8dfb61: found out
    # after the first choice, it was no help to a run that the limit stopped in that choice)
    aside: set = set(shut_streams(written, last_day, last_day))
    already = own(aside)
    untold: set = set(already)
    memo: Dict[Any, Any] = {}
    while True:
        closes = {s: stands.get(s) or {} for s in untold}
        window = whole = last = last_of
        while True:
            # the names that are bound to none are looked at with every price and state that there is, before anything is waited for. What is waited for ends the window
            # of the run, and then they are looked at again as that window knows them: what is told and what it is told on are of the same days (P1-2 of ChatGPT's
            # review of c7b6b3be: "A decision outside it cannot supply a source for anything being written")
            states, stated, _state_ties, _other = states_to(window)
            try:                                                          # no further than the states reach: a decision beyond them is measured by nothing in this run
                chosen, seen_on = choose_sources(every, windows, name_of, bound._replace(states=states), capital, stated, closes, aside, memo)
            except Unsettled as stop:
                # P1-2 of 80c66a4c: an evening that this run cannot reach stopped it. The prices that no choice moves say how far it can: where they
                # end before that evening, the names are chosen again within what is left. An evening that the run can tell stays what it is, not settled
                reach = min(stated, sure_to(stated))
                before = max((d for d in days if d.isoformat() < stop.evening), default=None) if stop.evening else None
                if before is not None and reach > before:                 # the evenings before it are settled, and what they measured is bound from then on: that says how far this run can go
                    kept, on_it = choose_sources(every, windows, name_of, bound._replace(states=states), capital, before, closes, aside, memo)
                    found = {s: n for s in on_it for n in [name_of(s, kept[s][0])] if n}
                    for s, (of, day_) in kept.items():                    # and a name that nothing measured is waited for on the table of its first decision, as below (`ready`), when no later decision can move it (P1-2 of 2d8dfb61)
                        if of and s != SPY and s not in on_it and not any(before.isoformat() < d <= stated.isoformat() for _of, d in windows[s]):
                            n = name_of(s, of)
                            if n and sum(1 for r in n.rows if r[0].isoformat() < day_ and r[3] is not None) > xr.LOOKBACK:
                                found[s] = n
                    reach = min(reach, settled(bound._replace(names=dict(bound.names, **found)), last_of, set(was), reached,
                                               {s: _dt.date.fromisoformat(kept[s][1]) for s in found}))
                if not stop.evening or reach.isoformat() >= stop.evening:
                    raise
                window = reach
                continue
            source, begins = dict(was, **{s: v[0] for s, v in chosen.items()}), {s: v[1] for s, v in chosen.items()}
            market = bound._replace(names={s: n for s in names for n in [name_of(s, source[s])] if n})
            # waited for: what the ledger was measured on, or is with this run, and a new name that can be measured once its last prices are in. One with
            # too few days before its decision cannot, whatever comes, and holds nothing back. A new name holds back from its decision on (settled())
            ready = {s for s, n in market.names.items() if s in was or s in seen_on or sum(1 for r in n.rows if r[0].isoformat() < begins[s] and r[3] is not None) > xr.LOOKBACK}
            whole = min(whole, settled(market._replace(names={s: n for s, n in market.names.items() if s in ready}), last, set(was), reached,
                                       {s: _dt.date.fromisoformat(begins[s]) for s in ready if s not in was}))
            states, through, state_ties, other = states_to(min(whole, window))      # the states reach no further than they were asked for (state_rows())
            if through == window:
                break
            window = through
        market = market._replace(states=states)
        receipts = [r for r in every if r["session"] <= through.isoformat()]
        held: List[Tuple[Any, str]] = []
        got = compute(receipts, market, capital, through, closes, memo)
        told = to_append(written, got["rows"], through.isoformat(), held, shut_streams(written, last_day, through.isoformat()))
        # what is not told, a name's own figures or a portfolio by one of its ways, chose no source: the names are looked at again without it
        more = {k for k, _why in held} - aside if windows else set()
        # P1-4 of 7293e9cf: a source's own portfolio that is not told today gives no name its size: the names are then looked at again, on the closes
        # that stand of it
        if more:
            untold, aside = set(already), aside | more
        elif own(k for k, _why in held) <= untold:
            break
        else:
            untold |= own(k for k, _why in held)
    _out("%s: prices are whole to %s, the market's states to %s; the last finished session is %s" % (cls, whole, through, last_day))
    if other:
        _out("%s: %d bound state(s) of the market read otherwise today: each stays as it was bound" % (cls, other))
    if not receipts:
        _out("%s: no decision's session has its prices yet" % cls)
    # a name, and the index, is bound to its source with the first thing that is measured of it, and not before: until then the source may still be filled in (P1-6 of 81057265).
    # Measured is what the ledger takes (`told`): a stream that is held back today binds nothing (P1-2 of 4892dde7: the index stayed on a source of which no figure was ever written)
    # It is dated as the choice dates it, by the first decision that was measured by then: one that is measured later, beside another name, moves no date.
    began = {s: begins[s] if s in seen_on else day for s, day in measured(told).items()}
    ties = bind_sources(written, {s: v for s, v in source.items() if s in began}, began, cls) + state_ties
    marks = evidence_rows(written, held, last_day, through.isoformat())
    for line in summary(got, receipts, conflicts, missing, held) if receipts else ():      # no figure before the ties were held
        _out(line)
    new = [*ties, *told, *marks, *seal(written, [*ties, *marks], cls)]
    _out("%s: %d row(s) written before; %d new; %d stream(s) told again; %d left as they stand%s" % (
        cls, len(written), len(new), sum(1 for r in new if r["row_kind"] == "revision"), len(held), ": " + "; ".join(sorted({w for _k, w in held})) if held else ""))
    for wrong in verify([*written, *new]):                                    # the ledger as it would be: what does not hold together is not written (P1-2 of 7293e9cf)
        raise RuntimeError("the rows of this run would not hold: %s" % wrong)
    if not _writes(env):
        _out("%s: TFB_PAPER_LEDGER_WRITE is not on: nothing written" % cls)
        return
    _out("%s: appended %d row(s) and read them back" % (cls, put(tables, select, new, now, env)))


def append(tables: Any, rows: List[Dict[str, Any]]) -> None:
    """One load job for all of them: all go in or none. Its name is made of the rows, so the same rows cannot go in twice."""
    from scripts import archive_to_bigquery as bq  # noqa: PLC0415
    if not tables.present(TABLE):
        resp = tables.session.post("%s/projects/%s/datasets/%s/tables" % (bq.BQ_API, tables.project, tables.dataset), timeout=60, json={
            "tableReference": {"projectId": tables.project, "datasetId": tables.dataset, "tableId": TABLE}, "schema": {"fields": SCHEMA},
            "description": "What each sealed decision did afterwards, on paper. Append-only: scripts/paper_ledger.py."})
        if resp.status_code not in (200, 201, 409):
            raise RuntimeError("create %s: %s" % (TABLE, bq._err(resp)))
    name = "tfb_paper_ledger_" + pf.row_id(*sorted(r["id"] for r in rows))
    for n in range(4):                                                         # a job that failed keeps its name for good: the same rows go in under the next one
        job = name + ("_r%d" % n if n else "")
        try:
            bq._load(tables.session, tables.project, tables.dataset, TABLE, TABLE, tables.location, bq.ndjson(rows), job, SCHEMA, "WRITE_APPEND")
            return
        except RuntimeError as exc:
            if "already exists" not in str(exc).lower():
                raise
        end = _ended(tables, job)
        if end == "done":                                                      # these very rows are in: the read-back says so
            return
        if end != "failed":
            raise RuntimeError("the same rows are being loaded by another run")
    raise RuntimeError("the load of these rows failed under every name")


def _ended(tables: Any, job: str) -> str:
    """How a load job of this name ended: "done", "failed", or "" while it runs or cannot be read."""
    from scripts import archive_to_bigquery as bq  # noqa: PLC0415
    resp = tables.session.get("%s/projects/%s/jobs/%s?location=%s" % (bq.BQ_API, tables.project, job, tables.location), timeout=60)
    status = ((resp.json() or {}).get("status") or {}) if resp.status_code == 200 else {}
    return "" if status.get("state") != "DONE" else "failed" if status.get("errorResult") else "done"


if __name__ == "__main__":
    sys.exit(main())
