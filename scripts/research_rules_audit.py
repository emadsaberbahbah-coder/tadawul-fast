#!/usr/bin/env python3
"""scripts/research_rules_audit.py - study Y, stage 0: every member of every month, its issuer, its inputs, and what the gates say.

VERSION 1.0.0 (2026-12-22)

R2, R4, R7, R8 and the counts of R10 of config/research_published_rules_coverage_v1.json, put together from
research_rules_identity.py, research_rules_facts.py and research_rules_gates.py. Pure functions on what is handed to them; the reading
of the tables and the one run come with their own part. No return and no score is computed, and nothing here names a company: what
goes out is counts.

WHO LEAVES  A security leaves on the day that a Form 25 of its class takes effect, else on the tenth session in a row without a valid
            observation, when 63 are without one. A member whose 63 sessions are not over is censored. Trading that goes on, on
            another exchange or under a successor the identity run knows, is no end: its bars go on.
"""
from __future__ import annotations

import bisect
import datetime as _dt
from typing import Any, Callable, Dict, Iterable, List, NamedTuple, Optional, Sequence, Tuple

import research_rules_facts as rf
import research_rules_gates as rg
import research_rules_identity as rid
import research_rules_load as rl

__version__ = "1.0.0"

Date = _dt.date
PROVISIONAL, FINAL = 10, 63                                                   # sessions in a row without a valid observation
UNIVERSES = ("WIDE", "MAIN")


# --------------------------------------------------------------------- who leaves
class End(NamedTuple):
    """An end of trading. day: the session on which the security leaves; holds: the 63 sessions are over; by: form25 or bars."""
    day: Date
    holds: bool
    by: str


def ends_of(seen: Sequence[int], sessions: Sequence[Date], effective: Sequence[Date] = ()) -> List[End]:
    """The ends of one security. seen: the places, in the calendar, of its valid observations, in order. effective: the days on which the
    Forms 25 that name its class take effect. One counts for an end when it lies between the last observation and the 63rd session
    without one; with trading going on it is a change of exchange and no end."""
    out: List[End] = []
    for k, after in zip(seen, [*seen[1:], None]):
        without = (after if after is not None else len(sessions)) - k - 1     # sessions in a row without an observation
        if without < PROVISIONAL:
            continue
        holds = without >= FINAL
        if after is not None and not holds:                                   # it was suspended, and went on
            continue
        last = sessions[min(k + FINAL, len(sessions) - 1)]
        told = next((d for d in sorted(effective) if sessions[k] < d <= last), None)
        out.append(End(told or sessions[k + PROVISIONAL], holds or told is not None, "form25" if told else "bars"))
    return out


def year_after(day: Date) -> Date:
    return day.replace(year=day.year + 1) if (day.month, day.day) != (2, 29) else day.replace(year=day.year + 1, day=28)


def group_of(ends: Sequence[End], formation: Date) -> str:
    """exits: it leaves within twelve months after the formation. censored: it seems to, and its 63 sessions are not over."""
    there = [e for e in ends if formation < e.day <= year_after(formation)]
    return "stays" if not there else "exits" if any(e.holds for e in there) else "censored"


# --------------------------------------------------------------------- one member at one formation
class Place(NamedTuple):
    word: str                                                                 # proven | conflict | unverified
    before: bool                                                              # a conflict only with the holder of the symbol before it
    cik: Optional[int]
    filing: bool                                                              # a report in force
    sic: Optional[int]
    out: Dict[str, Optional[str]]                                             # rule -> why it is out of it
    states: Dict[str, str]                                                    # input -> its state


class World(NamedTuple):
    forms: rid.Forms
    issuers: Dict[int, rf.Issuer]
    since: Callable[[str, Date], Optional[Date]]                              # a code, a formation -> since when it has its symbol for itself
    outside: Dict[int, List[Tuple[Date, str]]]                                # issuer -> its 20-F, 40-F and 10-K by the day they were known
    titles: Dict[int, List[Tuple[Date, Tuple[str, ...]]]]                     # issuer -> the titles of securities on its forms, by the day


def holders(seen: Dict[str, Sequence[Date]], sessions: Sequence[Date]) -> Callable[[str, Date], Optional[Date]]:
    """seen: code -> the days of its valid observations, in order, for every code of the list whose symbol another one has too, and for the
    members. Only what had traded by the formation is looked at."""
    by: Dict[str, List[str]] = {}
    for code in seen:
        by.setdefault(rid.code_of(code), []).append(code)
    known: Dict[Tuple[str, Date], Dict[str, Optional[Date]]] = {}

    def since(code: str, formation: Date) -> Optional[Date]:
        key = (rid.code_of(code), formation)
        if key not in known:
            n = {c: bisect.bisect_right(seen[c], formation) for c in by.get(key[0], ())}
            claims = {c: (seen[c][0], seen[c][k - 1]) for c, k in n.items() if k}
            known[key] = rid.sole_holder(claims, sessions[max(0, bisect.bisect_right(sessions, formation) - PROVISIONAL)])
        return known[key].get(code)
    return since


def foreign(rows: Sequence[Tuple[Date, str]], formation: Date) -> bool:
    """R7: its annual report known by the formation is a 20-F or 40-F, and it has filed no 10-K within 400 days."""
    known = [(d, f.split("/")[0]) for d, f in rows if d <= formation]
    recent = formation - _dt.timedelta(days=rid.RECENT)
    annual = [f for d, f in sorted(known) if f in ("20-F", "40-F") or f in rf.ANNUAL]
    return bool(annual) and annual[-1] in ("20-F", "40-F") and not any(f in rf.ANNUAL and d >= recent for d, f in known)


NOTHING = {n: rf.MISSING for n in rg.INPUTS}


def place(w: World, s: rl.Security, formation: Date, closes: rg.Closes) -> Place:
    start = w.since(s.code, formation)
    v = w.forms.verdict(rid.code_of(s.code), start, formation) if start and start <= formation else rid.Verdict("unverified", None, 0)
    bars = {"closes_37": rf.VALUE if closes.month_ends >= 37 else rf.MISSING, "b1_closes": rf.VALUE if closes.b1 else rf.MISSING}
    if v.word != "proven" or v.cik is None:                                   # it stays in the denominator, with nothing but its bars
        return Place(v.word, v.before, None, False, None, dict.fromkeys(rg.RULES), {**NOTHING, **bars})
    issuer = w.issuers.get(v.cik)
    states, books = rg.inputs(issuer, formation, s.splits, closes) if issuer else ({**NOTHING, **bars}, None)
    sic = books.last.sic if books else None
    titles = [t for d, some in w.titles.get(v.cik, ()) if d <= formation for t in some]
    outside = rg.Outside(rg.is_depositary(titles, sic), foreign(w.outside.get(v.cik, ()), formation))
    return Place(v.word, v.before, v.cik, books is not None, sic, {r: rg.excluded(r, sic, outside) for r in rg.RULES}, states)


# --------------------------------------------------------------------- the counts and the gates
def sector_of(sic: Optional[int], table: Sequence[Tuple[int, int, str]]) -> Optional[str]:
    return None if sic is None else next((name for a, b, name in table if a <= sic <= b), None)


def judged(places: Dict[Date, Dict[str, Place]], members: Dict[Tuple[Date, str], Sequence[str]], group: Dict[Tuple[Date, str], str], sectors: Sequence[Tuple[int, int, str]],
           observed: Iterable[Date]) -> Dict[str, Dict[str, Dict[Date, rg.Month]]]:
    """rule -> universe -> formation -> what R8 says."""
    seen = set(observed)
    out: Dict[str, Dict[str, Dict[Date, rg.Month]]] = {}
    for rule in rg.RULES:
        for uni in UNIVERSES:
            rows = {f: [rg.Member(sid, group[f, sid], sector_of(p.sic, sectors), rg.complete(p.states, rule))
                        for sid in members[f, uni] for p in [places[f][sid]] if p.out[rule] is None] for f in places}
            out.setdefault(rule, {})[uni] = rg.judge(rows, seen)
    return out


def summary(verdicts: Dict[str, Dict[str, Dict[Date, rg.Month]]], formations: Sequence[Date]) -> Dict[str, Any]:
    """The first month of each rule and the common one, over the registered formations."""
    starts = {r: rg.start(u["WIDE"], u["MAIN"], formations) for r, u in verdicts.items()}
    return {"starts": starts, "common": rg.common(starts, {r: (u["WIDE"], u["MAIN"]) for r, u in verdicts.items()}, formations)}


def month_counts(places: Dict[str, Place], sids: Sequence[str], group: Dict[str, str]) -> Dict[str, Any]:
    """R10, one month and universe: counts only."""
    here = [places[s] for s in sids]
    count = lambda of: {k: sum(1 for p in here if of(p) == k) for k in sorted({of(p) for p in here})}  # noqa: E731
    return {"members": len(here), "issuers": count(lambda p: p.word), "conflicts_with_the_holder_before": sum(p.before for p in here), "filing_in_force": sum(p.filing for p in here),
            "groups": {g: sum(1 for s in sids if group[s] == g) for g in ("stays", "exits", "censored")},
            "inputs": {n: count(lambda p, n=n: p.states[n]) for n in rg.INPUTS},
            "excluded": {r: {k: v for k, v in count(lambda p, r=r: p.out[r] or "").items() if k} for r in rg.RULES},
            "complete": {r: {g: [sum(1 for s in sids if group[s] == g and places[s].out[r] is None), sum(1 for s in sids if group[s] == g and places[s].out[r] is None
                                                                                                         and rg.complete(places[s].states, r))] for g in ("stays", "exits")} for r in rg.RULES},
            "lost_by_field": {r: rg.losses([p.states for p in here if p.out[r] is None], r) for r in rg.RULES}}
