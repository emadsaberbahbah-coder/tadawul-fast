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
(Unbound) writes nothing of it and leaves the other as it is. The rehearsals begin at TFB_PAPER_REHEARSAL_FROM (else where the
decisions of record begin).

THE ENTRY of a name without a ticket: the price that the plan's cut had for it, less the ordinary dividend whose ex-date is that
session (a declared date, known before; the plan moves a pick's own entry the same way).

TOLD ONLY WHEN IT CAN BE: the stored prices of a session come a day or more later, and not all together. A run tells what happened
up to the last session that every followed name is stored for (settled()); a name whose prices stopped is waited for WAIT sessions
and is then what it is, unresolved. So a price that is only late is never written as one that is missing.

APPENDED ONCE, IN STREAMS: one portfolio by one way is a stream, and so is one name of one decision. A later run adds to a stream
what it does not hold. When a row that stands has other figures now, or no longer comes, nothing is added to that telling: the
whole stream is told again as its next REVISION, with one row that says from which session and how many rows changed. The earlier
telling stays as it was. Whoever reads takes the highest revision of each stream, and so never two events that contradict each
other. What has not happened yet is not written.
THE PRICES: the stored daily tables by the replay's own rules (exit_replay): one source a name, a day without trading only where
a source shows it, dividends and splits only where the prices confirm them.

BOUND BEFORE ANYTHING IS SAID (ChatGPT, the review of 81057265, P1-8): the ledger holds what it was begun with and what it follows -
its settings, the decision of each session, the session that had none or whose seals conflict, the price source of each name - and one
row a run that seals those ties (their number, the digest of their ids, the seal before it). check() holds the table to them BEFORE the
first return, the first figure and the first row of a class: the ties are complete by themselves (verify(): every seal in its chain, the
last one of exactly the ties that are there; settings for every class that has a row; a decision for every order and name; a source
for every name), the settings are the ones it was begun with, each decision can still be proven and is the same, and a session that
was bound as without a decision still has none. Else the run stops (Unbound) and nothing is written: a decision that appears for a
session afterwards is never bought, and a tie that was taken away is not made again.

WHERE: tfb_archive.paper_ledger, private. The public log says counts, causes and percentages of the paper portfolios; no symbol,
no amount. SWITCH: TFB_PAPER_LEDGER_WRITE is off | on (repository Variable, the owner's; off here and in the workflow).
It places, changes and cancels no order and changes no page. ROLLBACK: the Variable.
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import math
import os
import re
import sys
from pathlib import Path
from typing import Any, Callable, Collection, Dict, List, Optional, Sequence, Tuple

ROOT = Path(__file__).resolve().parents[1]
for _p in (str(ROOT / "scripts"), str(ROOT)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from scripts import decision_receipt as dr  # noqa: E402
from scripts import exit_replay as xr  # noqa: E402
from scripts import paper_portfolio as pf  # noqa: E402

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
    """(the decision of each session, of record where there is one and else the rehearsal, oldest first, each with its withdrawals; the
    sessions whose seals conflict). With `cls`, the decisions of that class alone: a session may have none of it."""
    out, conflict = [], []
    for day in sorted(rows_by_day):
        try:
            for trial in ((False, True) if cls is None else (cls == "rehearsal",)):
                doc = dr.decision_of(rows_by_day[day], day, trial)
                if doc:
                    out.append(dict(doc, withdrawn=dr.withdrawals_of(rows_by_day[day], day, trial)))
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
                        "reason": str(d.get("waits_for") or ""), "withdrawn": (receipt.get("withdrawn") or {}).get((source, d["symbol"])), "entry": pf._number(r.get("Entry")), "issued": r.get("Kind") != "PIPELINE", "price": pf._number((cut.get(d["symbol"]) or {}).get("price")), "usd": str(r.get("Ccy") or "USD").strip().upper() == "USD"})
    return out


def ticket(name: Dict[str, Any], market: pf.Market, equity: Optional[float], rules: Dict[str, Any]) -> Dict[str, Any]:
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
    entry = name["entry"]
    if entry is None or not name["issued"]:                                    # a pick's own entry is already less the day's dividend; the entry of a name that waits is the plain price
        entry = entry or name.get("price")
        paid = [a for a, kind in here.events["dividends"].get(day, []) if kind == "ordinary" and a is not None]
        entry = entry and entry - float(sum(paid))
    if not entry or entry <= 0:
        raise xr.Unresolved("the plan had no price for the name")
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
    limit = round(entry * 1.01, 4)
    room = equity * TICKET_PCT / 100.0
    n = int(room // limit)
    while n >= 1 and n * pf.D(limit) + pf.fee_of(n, rules) > pf.D(room):
        n -= 1
    if n < 1:
        raise xr.Unresolved("one share is larger than the ticket")
    return {"session": name["session"], "source": name["source"], "symbol": name["symbol"], "rank": 1.0, "qty": n, "limit": limit, "stop": float(level["stop"]), "fault": ""}


def held_return(symbol: str, market: pf.Market, day: _dt.date, fill: Optional[float], shares: int, sessions_n: int, rules: Dict[str, Any]) -> float:
    """The net return of `shares` bought in the session `day` (at its open when `fill` is None) and valued at the close of the
    n-th session after it: dividends in cash less the tax, a split in shares, both commissions."""
    here = market.names.get(symbol)
    if here is None or here.events is None:
        raise xr.Unresolved("no prices for the name")
    after = [d for d in market.sessions if d >= day]
    if len(after) <= sessions_n:
        raise LookupError("not yet")
    end, at = after[sessions_n], {r[0]: n for n, r in enumerate(here.rows)}
    if day not in at or end not in at:
        raise xr.Unresolved("no bar at the entry" if day not in at else "no bar at the end")
    i, z, held, cash = at[day], at[end], float(shares), 0.0
    for n in range(i + 1, z + 1):
        if any(here.rows[n - 1][0] < d < here.rows[n][0] and d not in here.halts for d in market.sessions):
            raise xr.Unresolved("a session without a bar")
        e = xr.happened(here.rows[n - 1], here.rows[n], here.events, rules["cancel"])
        if e.kind and e.day != here.rows[n][0]:                                # as the portfolio reads it: nobody was paid at an open that was not
            raise xr.Unresolved("an event on a day without trading")
        cash, held = cash + held * e.cash * rules["keep"], held * e.ratio
    paid = shares * (xr.traded(here.rows[i][1]) if fill is None else fill) + float(pf.fee_of(shares, rules))
    return (cash + held * here.rows[z][4] - float(pf.fee_of(held, rules))) / paid - 1.0


def outcomes(name: Dict[str, Any], market: pf.Market, equity: Optional[float], through: _dt.date, rules: Dict[str, Any]) -> List[Tuple[str, str, Dict[str, Any]]]:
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
def equity_before(book: Dict[str, Any], session: str, capital: float) -> Optional[float]:
    """What the source's own portfolio was worth at the last close before `session`. None: it ended before that, and nobody knows."""
    if book["not_whole_from"] is not None and book["not_whole_from"] < session:
        return None
    before = [d for d in book["values"] if d < session]
    return book["values"][max(before)] if before else capital


def compute(receipts: Sequence[Dict[str, Any]], market: pf.Market, capital: float, through: _dt.date) -> Dict[str, Any]:
    """{"rows": what can be told by `through`, "books": {(source, way): the portfolio}, "class"}. When there is a decision of record, only
    those trade; else the rehearsals do."""
    market = market._replace(sessions=[d for d in market.sessions if d <= through])
    plain = market._replace(names={k: pf.clean(v, market.sessions)[0] for k, v in market.names.items()})      # a bar on a verified day without trading is no price of a name
    record = [r for r in receipts if r.get("class") == "of record"]
    trial, said = not record, "of record" if record else "rehearsal"
    trade = [o for r in (record or receipts) for o in pf.orders_of(r, r.get("withdrawn"), trial)]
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
        for name in names_of(receipt):
            for event, session, body in outcomes(name, plain, equity_before(books[(name["source"], "primary")], receipt["session"], capital), through, pf.RULES):
                row("name", name["session"], session, name["source"], "one convention", name["symbol"], event, name["class"] or "rehearsal", body)
    return {"rows": rows, "books": books, "class": said}


def stream_of(r: Dict[str, Any]) -> Tuple[str, ...]:
    """The stream of a row: one portfolio by one way, or one name of one decision. A revision's own row is of the stream it names."""
    body = json.loads(r["body"]) if r["row_kind"] == "revision" else {}
    kind = body.get("kind") or r["row_kind"]
    return (kind, r["class"], r["source"], r["way"]) + ((r["decision_session"], r["symbol"] or "") if kind == "name" else ())


def _missing(r: Dict[str, Any]) -> bool:
    """A row that says that something could not be told."""
    body = json.loads(r["body"])
    return r["event"] in ("unresolved", "not_measurable") or any(k in body and body[k] is None for k in ("net", "spy"))


def to_append(written: Sequence[Dict[str, Any]], now: Sequence[Dict[str, Any]], through: str = "9999", held: Optional[List[Tuple[Any, str]]] = None) -> List[Dict[str, Any]]:
    """The rows to append. What was written of a session after `through` is left alone: this run has not looked at it. A stream is not told
    again, and is put into `held` with the cause, when the new telling would end before the one that stands, or would lack evidence that
    an earlier run had: a source that does not answer today changes nothing of what was measured."""
    old: Dict[Tuple[str, ...], Dict[int, List[Dict[str, Any]]]] = {}
    for r in written:
        if r["row_kind"] != "bound":
            old.setdefault(stream_of(r), {}).setdefault(int(r["revision"]), []).append(r)
    new: Dict[Tuple[str, ...], List[Dict[str, Any]]] = {}
    for r in now:
        new.setdefault(stream_of(r), []).append(r)
    same = lambda r: dict({k: r.get(k) for k in ("row_kind", "decision_session", "session", "source", "way", "symbol", "event", "class", "body")}, id=r["ref"])  # noqa: E731
    out: List[Dict[str, Any]] = []
    for key in [*new, *(k for k in old if k not in new)]:
        told, at = old.get(key) or {}, max(old.get(key) or [0])
        whole = [r for r in told.get(at) or [] if r["row_kind"] != "revision"]
        stands = [r for r in whole if r["session"] <= through]
        d = pf.differences([same(r) for r in stands], [same(r) for r in new.get(key) or []])
        put = {r["id"] for r in d["add"]}
        if d["restated"] or d["gone"]:
            lacked = {r["ref"] for r in stands if _missing(r)}
            why = ("it would end before what stands" if len(stands) < len(whole) else "no row of it came" if key not in new else
                   "evidence that an earlier run had is missing" if any(_missing(r) and r["ref"] not in lacked for r in new[key]) else "")
            if why:
                if held is not None:
                    held.append((key, why))
                continue
            at += 1
            put = {r["ref"] for r in new.get(key) or []}
            one = (d["restated"] + d["gone"])[0]
            changed = min(r["session"] for r in d["restated"] + d["gone"])
            out.append(dict({k: one[k] for k in ("source", "way", "class", "decision_session")}, symbol=one["symbol"] if key[0] == "name" else None, session=changed, row_kind="revision",
                            event="told again", ref=pf.row_id("revision", *key), revision=at, body=_json({"kind": key[0], "from": at - 1, "first_changed": changed,
                                                                                                         "other_figures": len(d["restated"]), "no_longer": len(d["gone"])})))
        out += [dict(r, revision=at) for r in new.get(key) or [] if r["ref"] in put]
    return [dict(r, id=pf.row_id(r["ref"], r["revision"])) for r in out]


# --------------------------------------------------------------------------- what the ledger is bound to
class Unbound(RuntimeError):
    """What the ledger was begun with, or a decision that it follows, is not there any more as it was."""


def settings_of(capital: float, first: str, rule_sha: str) -> Dict[str, Any]:
    """Everything of this program that a figure of the ledger depends on."""
    return {"capital": capital, "first": first, "rules": pf.RULES, "limits": pf.LIMITS, "ways": WAYS, "F1": F1, "horizons": HORIZONS, "longer": LONGER, "ticket_pct": TICKET_PCT,
            "wait": WAIT, "exit_rule": rule_sha, "portfolio": pf.__version__, "ledger": __version__}


def _bound(cls: str, session: str, event: str, body: Dict[str, Any]) -> Dict[str, Any]:
    ref = pf.row_id("O1", "bound", cls, session, event)
    return {"id": pf.row_id(ref, 0), "ref": ref, "revision": 0, "row_kind": "bound", "decision_session": session, "session": session, "source": None, "way": None, "symbol": None,
            "event": event, "class": cls, "body": _json(body)}


WITHOUT = {"missing": "no decision of this class was sealed for the session", "conflict": "the seals of the session conflict"}


def said_of(r: Dict[str, Any]) -> Dict[str, Any]:
    """What a bound decision holds of its receipt."""
    return {"class": r.get("class"), "kind": r["kind"], "receipts": {s: p["receipt_id"] for s, p in (r.get("parts") or {}).items()}, "days": {s: day_of(r, s) for s in pf.SOURCES},
            "withdrawn": sorted([*k, v] for k, v in (r.get("withdrawn") or {}).items())}


def _ties(written: Sequence[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """(the rows that bind, the seals of them), each seal with its body read."""
    bound = [r for r in written if r["row_kind"] == "bound"]
    return [r for r in bound if r["event"] != "ties"], sorted((dict(r, said=json.loads(r["body"])) for r in bound if r["event"] == "ties"), key=lambda r: r["said"].get("n", -1))


def _sealed(ids: Sequence[str]) -> Dict[str, Any]:
    return {"n": len(ids), "sha256": dr.digest("|".join(sorted(ids)))}


def seal(written: Sequence[Dict[str, Any]], new: Sequence[Dict[str, Any]], cls: str) -> List[Dict[str, Any]]:
    """The one row that seals the ties of a class as they stand after `new` is added: how many they are, the digest of their ids, and the
    seal before it. [] when this run binds nothing new. `written`: the rows of that class. A reader who holds the table can tell from the
    last seal whether a tie was taken away."""
    if not new:
        return []
    ties, seals = _ties(written)
    said = dict(_sealed([r["id"] for r in [*ties, *new]]), previous=seals[-1]["id"] if seals else None)
    ref = pf.row_id("O1", "bound", "ties", cls, said["n"], said["sha256"])
    return [{"id": pf.row_id(ref, 0), "ref": ref, "revision": 0, "row_kind": "bound", "decision_session": new[-1]["decision_session"], "session": new[-1]["session"], "source": None, "way": None,
             "symbol": None, "event": "ties", "class": cls, "body": _json(said)}]


def verify(written: Sequence[Dict[str, Any]]) -> List[str]:
    """What is wrong with the ties of one class by themselves (`written`: the rows of that class): [] when they are complete. It needs
    nothing but the table's own rows, so anyone who reads the table can run it. The seals are one chain, the last one seals exactly the
    ties that are there; the class has its settings, once; every order and every name has the decision of its session; every name has
    its price source."""
    ties, seals = _ties(written)
    out: List[str] = []
    if any(r["row_kind"] != "bound" for r in written) and not ties:
        out.append("the ledger holds rows and nothing that binds them")
    if ties and not seals:
        out.append("the ledger's ties were never sealed")
    for n, x in enumerate(seals):
        if x["said"].get("previous") != (seals[n - 1]["id"] if n else None) or (n and x["said"].get("n", 0) <= seals[n - 1]["said"].get("n", 0)):
            out.append("the seals of the ledger's ties are not one chain")
            break
    if seals and {k: seals[-1]["said"].get(k) for k in ("n", "sha256")} != _sealed([r["id"] for r in ties]):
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
    if any(r["symbol"] not in followed for r in written if r["row_kind"] == "name"):
        out.append("a name of the ledger has no bound price source")
    return out


def check(written: Sequence[Dict[str, Any]], every: Sequence[Dict[str, Any]], without: Dict[str, str], settings: Dict[str, Any]) -> None:
    """Raises Unbound unless the ties of a class are complete and what they bind is still there as it was: its settings, each decision,
    and each session that was bound as having none. `written`: the rows of that class; `every`: its decisions that can be proven today;
    `without`: the sessions that have none today, with their kind. Called before the first return, figure and row of the class: with
    nothing wrong it says nothing. The settings are held first: a ledger that was begun on other ones says that, whatever else differs."""
    for wrong in verify(written):
        raise Unbound(wrong)
    today, ties = {r["session"]: r for r in every}, _ties(written)[0]
    if any(r["event"] == "settings" and r["body"] != _json(settings) for r in ties):
        raise Unbound("the settings are not those that the ledger was begun with")
    for r in ties:
        day = str(r["session"])
        if r["event"] == "decision":
            if today.get(day) is None:
                raise Unbound("a decision that the ledger follows cannot be proven any more")
            if _json(said_of(today[day])) != r["body"]:
                raise Unbound("a decision that the ledger follows is another one now")
        if r["event"] in WITHOUT and (day in today or without.get(day) != r["event"]):
            raise Unbound("a session that the ledger holds as without a decision has one now, or is without one for another cause")


def bind(written: Sequence[Dict[str, Any]], every: Sequence[Dict[str, Any]], follow: Sequence[Dict[str, Any]], settings: Dict[str, Any], cls: str,
         without: Optional[Dict[str, str]] = None) -> List[Dict[str, Any]]:
    """The rows that bind the ledger to its settings and to the receipt of each session in `follow`, where they are not there yet. `every`
    is all that can be proven today. A decision that was bound and cannot be proven any more, or is another one, raises Unbound: it is
    never taken for a purchase again and nothing after it is written. Prices may be told again; a decision may not.
    `without` ({session: "missing" | "conflict"}): each finished session that has no decision is bound as that, once: a receipt that
    turns up for it later is never a purchase (check())."""
    said = said_of
    have = {r["ref"]: r for r in written if r["row_kind"] == "bound"}
    today = {r["session"]: r for r in every}
    start = _bound(cls, settings["first"], "settings", settings)
    for r in have.values():
        if r["event"] == "settings" and r["class"] == cls and r["body"] != start["body"]:
            raise Unbound("the settings are not those that the ledger was begun with")
        if r["event"] == "decision":
            now = today.get(str(r["session"]))
            if now is None:
                raise Unbound("a decision that the ledger follows cannot be proven any more")
            if _json(said(now)) != r["body"]:
                raise Unbound("a decision that the ledger follows is another one now")
    rows = [start, *(_bound(r.get("class") or "rehearsal", r["session"], "decision", said(r)) for r in follow),
            *(_bound(cls, day, kind, {"why": WITHOUT[kind]}) for day, kind in sorted((without or {}).items()))]
    return [r for r in rows if r["ref"] not in have]


def read_back(back: Sequence[Dict[str, Any]], rows: Sequence[Dict[str, Any]]) -> bool:
    """Whether each of `rows` is in the table once, with every column as it was written."""
    keys = [c["name"] for c in SCHEMA if c["name"] != "written_at"]
    line = lambda r: tuple(None if r.get(k) is None else str(r[k]) for k in keys)  # noqa: E731
    mine = {r["id"] for r in rows}
    return len(mine) == len(rows) and sorted(map(repr, (line(r) for r in back if r["id"] in mine))) == sorted(map(repr, (line(r) for r in rows)))


def day_of(receipt: Dict[str, Any], source: str) -> str:
    return str(((receipt.get("sources") or {}).get(source) or {}).get("day") or "technical")


def summary(got: Dict[str, Any], receipts: Sequence[Dict[str, Any]], conflicts: Sequence[str], missing: Sequence[str]) -> List[str]:
    """Counts, causes and percentages. No symbol and no amount."""
    out = ["%d decision(s) (%s): %d economic, %d technical; %d session(s) without a receipt; %d with a conflict" % (
        len(receipts), got["class"], sum(1 for r in receipts if r["kind"] == "economic"), sum(1 for r in receipts if r["kind"] != "economic"), len(missing), len(conflicts))]
    out += ["%s: %d day(s) whole, %d technical, %d off" % (source, sum(1 for r in receipts if day_of(r, source) in ("BUY", "NO BUY")), sum(1 for r in receipts if day_of(r, source) == "technical"),
                                                            sum(1 for r in receipts if day_of(r, source) == "OFF")) for source in pf.SOURCES]
    for (source, way), b in got["books"].items():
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
    for r in got["rows"]:
        if r["row_kind"] == "name":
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
    hold the most of them. It looks at nothing after that session. None: no source has a row of the name."""
    dead = _dead(raw, halts)
    holds = {s: len({_dt.date.fromisoformat(str(r["date"])[:10]) for r in raw[s]}.union(dead) & set(need)) for s in xr.SOURCES if raw.get(s)}
    return max(holds, key=lambda s: holds[s], default=None)


def one_source(raw: Dict[str, List[Dict[str, Any]]], halts: Sequence[_dt.date], events: Optional[Dict[str, Any]], need: Sequence[_dt.date] = (), bound: Optional[str] = None) -> Optional[pf.Name]:
    """The evidence of one name from one source: `bound`, the one that the ledger chose for it at its first decision, else choose(). A name
    whose bound source holds nothing of it any more has no prices: it never moves to the prices of another. A bar with a volume on a day
    without trading stays, so that the contradiction is told."""
    best = bound or choose(raw, halts, need)
    if best is None or not raw.get(best):
        return None
    volume = {_dt.date.fromisoformat(str(r["date"])[:10]): pf._number(r.get("volume")) for r in raw[best]}
    return pf.Name(xr.rows_of(raw[best]), {d: v for d, v in volume.items() if v is not None}, _dead(raw, halts), events)


def bind_sources(written: Sequence[Dict[str, Any]], chosen: Dict[str, Optional[str]], begins: Dict[str, str], cls: str) -> List[Dict[str, Any]]:
    """The rows that bind each name to the source it was first followed on, where there is none yet: one for a name in each class
    (`written`: the rows of that class). What a rehearsal chose is nothing to the decisions of record."""
    have = {r["symbol"] for r in written if r["row_kind"] == "bound" and r["event"] == "source" and r["class"] == cls}
    out = []
    for s in sorted(chosen):
        if chosen[s] and s not in have:
            ref = pf.row_id("O1", "bound", "source", cls, s)
            out.append(dict(_bound(cls, begins[s], "source", {"source": chosen[s]}), symbol=s, ref=ref, id=pf.row_id(ref, 0)))
    return out


def settled(market: pf.Market, last_day: _dt.date) -> _dt.date:
    """The last session that every name is stored for: a day with a bar or a verified day without trading. A name that has had
    neither for WAIT sessions is not waited for any longer, and neither is one with no prices at all."""
    sessions = [d for d in market.sessions if d <= last_day]
    oldest = sessions[-min(WAIT, len(sessions))]
    ends = [max([n.rows[-1][0] if n.rows else _dt.date.min, *(d for d in n.halts if d <= last_day)]) for n in market.names.values()]
    return min([last_day, *(d for d in ends if d >= oldest)])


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
        from scripts import exit_plan as ep  # noqa: PLC0415
        begun = _dt.date.fromisoformat(env.get("TFB_PAPER_LEDGER_FROM") or "2027-01-04").isoformat()
        firsts = {"of record": begun, "rehearsal": _dt.date.fromisoformat(env.get("TFB_PAPER_REHEARSAL_FROM") or begun).isoformat()}
        capital = float(env.get("TFB_PAPER_START_SAR") or 80000) / SAR            # the paper book's own start, in dollars
        if not (math.isfinite(capital) and capital > 0):
            raise RuntimeError("TFB_PAPER_START_SAR is not a number above zero")
        tables = pr.Tables(session if session is not None else ams.make_session(), env.get("TFB_BQ_PROJECT", ""), env.get("TFB_BQ_DATASET", ""), env.get("TFB_BQ_LOCATION", "US"))
        select = ("SELECT * EXCEPT (written_at) REPLACE (CAST(decision_session AS STRING) AS decision_session, CAST(session AS STRING) AS session) "
                  "FROM `%s.%s.%s`" % (tables.project, tables.dataset, TABLE))
        written = tables.query(select) if tables.present(TABLE) else []         # the ledger first: what it is bound to is held before anything is said
        if len({r["id"] for r in written}) != len(written):
            raise RuntimeError("the ledger holds a row twice")
        if any(r["class"] not in CLASSES for r in written):
            raise RuntimeError("the ledger holds a row of no class")
        reg = xr.registry()
        if xr.rule_digest(reg["rule"]["functions"]) != reg["rule"]["functions_sha256"]:
            raise RuntimeError("the live exit rule is not the registered one: register it again before the next run")
        by_day: Dict[str, List[Dict[str, Any]]] = {}
        for r in tables.query(sql_sealed(tables.project, tables.dataset, min(firsts.values()))) if tables.present(dr.TABLE) else []:
            row = json.loads(r["row_json"])
            if row.get("receipt_id"):
                by_day.setdefault(row["session"], []).append(dict(row, written_at=dr._micros(row["written_at"])))
        cal, last_day, _s, _f = pr._calendar(now)
        if not by_day and not written:
            _out("no receipt has been recorded yet: nothing to follow")
            return 0
        states: Dict[str, Any] = {}

        def read_states() -> Dict[str, Any]:                                   # once a run, and only when a class has something to follow
            if not states:
                states.update(ep.read_states(now, opener or ams._default_opener))
                if not states.get("ok"):
                    raise RuntimeError("the market's states were not read")
            return states

        failed = 0
        for cls in CLASSES:
            try:
                follow(cls, firsts[cls], capital, [r for r in written if r["class"] == cls], {d: v for d, v in by_day.items() if d >= firsts[cls]}, tables, select, cal, last_day, reg,
                       read_states, now, env, token, opener)
            except Unbound as exc:                                            # of this class alone: nothing of it is written, the other one goes on
                failed += 1
                _out("%s: stopped: %s" % (cls, public(exc)))
        return 1 if failed else 0
    except Exception as exc:  # noqa: BLE001
        _out("stopped: " + public(exc))
        return 1


def follow(cls: str, first: str, capital: float, written: List[Dict[str, Any]], by_day: Dict[str, List[Dict[str, Any]]], tables: Any, select: str, cal: Any, last_day: str,
           reg: Dict[str, Any], read_states: Callable[[], Dict[str, Any]], now: _dt.datetime, env: Dict[str, str], token: str, opener: Optional[Callable[..., Any]]) -> None:
    """One class of evidence, by itself: its decisions since `first`, its rows of the ledger (`written`), its own ties, portfolios, sources
    and counts. Raises Unbound before anything of it is said or written when its ties do not hold."""
    import archive_market_series as ams  # noqa: PLC0415
    import archive_symbol_deep as asd  # noqa: PLC0415
    import paper_recommendations as pr  # noqa: PLC0415
    settings = settings_of(capital, first, reg["rule"]["functions_sha256"])
    receipts, conflicts = receipts_of(by_day, cls)
    through = _dt.date.fromisoformat(last_day)
    receipts = every = [r for r in receipts if r["session"] <= last_day]
    conflicts = [d for d in conflicts if d <= last_day]
    missing = dr.missing_sessions([r["session"] for r in receipts] + conflicts, _dt.date.fromisoformat(first), through) if first <= last_day else []
    without = dict({d: "missing" for d in missing}, **{d: "conflict" for d in conflicts})
    check(written, every, without, settings)                                  # before the first return, the first figure and the first row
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
    begins = {SPY: receipts[0]["session"]}
    for n in (n for r in receipts for n in names_of(r)):
        begins.setdefault(n["symbol"], n["session"])
    need = {s: [d for d in days if d.isoformat() <= b][-(max(xr.LOOKBACK, pf.LIQUIDITY_DAYS) + 2):] for s, b in begins.items()}
    halts = {s: [_dt.date.fromisoformat(d) for d in dead.get(s) or []] for s in names}
    was = {r["symbol"]: json.loads(r["body"])["source"] for r in written if r["row_kind"] == "bound" and r["event"] == "source"}
    source = {s: was.get(s) or choose(raw.get(s) or {}, halts[s], need[s]) for s in names}                # once chosen, a name stays on its source
    market = pf.Market(days, {s: n for s in names for n in [one_source(raw.get(s) or {}, halts[s], events.get(s), need[s], source[s])] if n},
                       read_states()["by_day"], dict(reg["rule"]["settings"], state_from=_dt.date.min))
    through = settled(market, through)
    _out("%s: prices are whole to %s; the last finished session is %s" % (cls, through, last_day))
    receipts = [r for r in receipts if r["session"] <= through.isoformat()]
    if not receipts:
        _out("%s: no decision's session has its prices yet" % cls)
        return
    got = compute(receipts, market, capital, through)
    ties = bind_sources(written, source, begins, cls) + bind(written, every, receipts, settings, cls, without)
    ties += seal(written, ties, cls)
    for line in summary(got, receipts, conflicts, missing):                    # no figure before the ties were held
        _out(line)
    held: List[Tuple[Any, str]] = []
    new = ties + to_append(written, got["rows"], through.isoformat(), held)
    _out("%s: %d row(s) written before; %d new; %d stream(s) told again; %d left as they stand%s" % (
        cls, len(written), len(new), sum(1 for r in new if r["row_kind"] == "revision"), len(held), ": " + "; ".join(sorted({w for _k, w in held})) if held else ""))
    if (env.get("TFB_PAPER_LEDGER_WRITE") or "off").strip().lower() != "on":
        _out("%s: TFB_PAPER_LEDGER_WRITE is not on: nothing written" % cls)
        return
    rows = [dict(r, written_at=now.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ"), run_id=env.get("GITHUB_RUN_ID") or None, script_version=__version__) for r in new]
    if rows:
        append(tables, rows)
        if not read_back(tables.query(select), rows):
            raise RuntimeError("the rows were not read back")
    _out("%s: appended %d row(s) and read them back" % (cls, len(rows)))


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
    bq._load(tables.session, tables.project, tables.dataset, TABLE, TABLE, tables.location, bq.ndjson(rows), name, SCHEMA, "WRITE_APPEND")


if __name__ == "__main__":
    sys.exit(main())
