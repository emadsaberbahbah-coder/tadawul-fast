#!/usr/bin/env python3
"""scripts/research_rules_gates.py - study Y, stage 0: which inputs each published rule needs, and from which month on it has them.

VERSION 1.0.0 (2026-12-22)

R7, R8 and the counts of R10 of config/research_published_rules_coverage_v1.json (frozen on 22 Dec 2026), as pure functions on what
research_rules_identity.py and research_rules_facts.py say. Nothing is scored or ranked, and no return is read: an input is there
or it is not. Every share is compared in whole numbers.
"""
from __future__ import annotations

import datetime as _dt
from decimal import Decimal
from typing import Any, Dict, FrozenSet, List, NamedTuple, Optional, Sequence, Set, Tuple

import research_rules_facts as rf

__version__ = "1.0.0"

Date = _dt.date
RULES = ("Y1", "Y2", "Y3", "Y4", "Y5", "Y6")
FINANCE, UTILITY = (6000, 6799), (4900, 4949)
SIC_OUT: Dict[str, Tuple[Tuple[int, int], ...]] = {"Y1": (FINANCE, UTILITY), "Y2": (FINANCE,), "Y3": (FINANCE,), "Y4": (FINANCE,), "Y5": (), "Y6": (FINANCE,)}
FEW = 20                                                                      # exits a month needs of its own
SECTOR_LEAST = 10
RUN_LEAST = 120


# --------------------------------------------------------------------- R7: the inputs
class Closes(NamedTuple):
    """Only whether the closes are there; none is read."""
    month_ends: int                                                           # in a row to the formation, that one included
    formation: bool                                                           # a close as traded on the formation day


NEEDS: Dict[str, Tuple[str, ...]] = {
    "Y1": ("operating_income", "current_assets", "current_liabilities", "cash", "property_net", "debt_total", "debt_short", "preferred", "minority", "market_value"),
    "Y2": ("operating_income", "debt_total", "cash", "preferred", "minority", "market_value"),
    "Y3": ("equity", "preferred", "market_value", "net_income_2", "operating_cash_flow_1", "assets_3", "debt_long_2", "current_assets_2", "current_liabilities_2", "shares_2",
           "equity_issued", "gross_profit_2", "revenue_2"),
    "Y4": ("gross_profit", "assets"),
    "Y5": ("closes_37", "dividends_per_share", "shares_25"),
    "Y6": ("gross_profit", "assets", "closes_13")}
INPUTS = tuple(dict.fromkeys(n for r in RULES for n in NEEDS[r]))


def _all(parts: Sequence[rf.Got]) -> str:
    """The state of several values that are needed together: the first that is not there says it."""
    lost = next((p.state for p in parts if not p.there), None)
    return lost or (rf.PROVEN if any(p.state == rf.PROVEN for p in parts) else rf.VALUE)


def month_ends(formation: Date, count: int) -> List[Date]:
    """The month ends before the formation, the nearest first."""
    out, first = [], formation.replace(day=1)
    for _n in range(count):
        out.append(first - _dt.timedelta(days=1))
        first = out[-1].replace(day=1)
    return out


def inputs(issuer: rf.Issuer, formation: Date, splits: Sequence[rf.Split], closes: Closes) -> Tuple[Dict[str, str], Optional[rf.Books]]:
    """Input -> its state, of an issuer that is proven. Without a report in force the accounting inputs are missing."""
    out = dict.fromkeys(INPUTS, rf.MISSING)
    out["closes_37"] = rf.VALUE if closes.month_ends >= 37 else rf.MISSING
    out["closes_13"] = rf.VALUE if closes.month_ends >= 13 else rf.MISSING
    b = issuer.books(formation)
    if b is None:
        return out, None
    here = lambda item: b.instant(item, b.last, b.last.period).state  # noqa: E731
    for item in ("current_assets", "current_liabilities", "cash", "property_net", "debt_total", "debt_short", "preferred", "minority", "assets", "equity"):
        out[item] = here(item)
    out["operating_income"] = b.trailing(rf.FLOWS["operating_income"]).state
    out["gross_profit"] = b.gross_trailing().state
    out["net_income_2"], out["revenue_2"] = _all(b.yearly(rf.FLOWS["net_income"], 2)), _all(b.yearly(rf.REVENUE, 2))
    out["operating_cash_flow_1"], out["gross_profit_2"] = _all(b.yearly(rf.FLOWS["operating_cash_flow"], 1)), _all(b.gross_yearly(2))
    for item, n in (("assets", 3), ("debt_long", 2), ("current_assets", 2), ("current_liabilities", 2)):
        out[f"{item}_{n}"] = _all(b.year_ends(item, n))
    said = rf.stated(b.reports)
    out["shares_2"] = _shares_two(b, formation, splits, said)
    out["equity_issued"] = b.issued().state
    now = rf.latest_count(b, formation, splits)
    out["market_value"] = now.state if not now.there else rf.VALUE if closes.formation else rf.MISSING
    paid = b.dividends()
    out["dividends_per_share"] = _dividends(paid, now)
    out["shares_25"] = _monthly(issuer, formation, splits, said, now)
    return out, b


def _shares_two(b: rf.Books, formation: Date, splits: Sequence[rf.Split], said: Dict[str, Any]) -> str:
    """At the last two fiscal year ends, on one basis: from one report wherever it gives both, and then no split is applied."""
    y = b.year
    if y is None:
        return rf.MISSING
    ends = [y.period, rf.back(y.period, 12)]
    both = [rf.shares_at(b, y, d) for d in ends]
    if all(g.there for g in both):
        return _all(both)
    all_ = rf.counts(b)
    got = [next((c for c in all_ if c.ddate == d and not c.cover), None) for d in ends]
    return rf.MISSING if None in got else _all([rf.on_basis(c, formation, splits, said) for c in got])


def _dividends(paid: Dict[str, rf.Got], count: rf.Got) -> str:
    """Declared a share, else paid a share, else paid in all over the shares; never two of them in one year."""
    for way in ("declared", "paid"):
        if paid[way].state != rf.MISSING:
            return paid[way].state
    whole = paid["in_all"]
    if whole.state in (rf.ZERO, rf.PROVEN) or not whole.there:
        return whole.state
    return whole.state if count.there and count.value else count.state if not count.there else rf.MISSING


def _monthly(issuer: rf.Issuer, formation: Date, splits: Sequence[rf.Split], said: Dict[str, Any], now: rf.Got) -> str:
    """Y5: the count known at the formation and at each of the 24 month ends before it, carried forward and never back, all in
    the shares of the formation day. What a later filing says of a split may be used: it is known at the formation."""
    if not now.there:
        return now.state
    for day in month_ends(formation, 24):
        there = issuer.reports(day)
        all_ = rf.counts(rf.Books(there)) if there else []
        if not all_:
            return rf.MISSING
        g = rf.on_basis(all_[0], formation, splits, said)
        if not g.there:
            return g.state
    return rf.VALUE


# --------------------------------------------------------------------- R7: who is out of a rule
class Outside(NamedTuple):
    """What the filings themselves prove, by the formation."""
    depositary: bool                                                          # the class is a depositary receipt, by a title or SIC 8880
    foreign: bool                                                             # a 20-F or 40-F in force and no 10-K within 400 days


def excluded(rule: str, sic: Optional[int], outside: Outside) -> Optional[str]:
    if outside.depositary:
        return "depositary"
    if outside.foreign:
        return "foreign"
    if sic is not None and any(a <= sic <= b for a, b in SIC_OUT[rule]):
        return "sic"
    return None


def is_depositary(titles: Sequence[str], sic: Optional[int]) -> bool:
    import re  # noqa: PLC0415
    return sic == 8880 or any(re.search(r"\bDEPOSITAR(?:Y|IES)\b|\bADSS?\b|\bADRS?\b", t.upper()) for t in titles)


# --------------------------------------------------------------------- R8: the gates
class Member(NamedTuple):
    """One member of a universe at one formation, for one rule, after the exclusions."""
    security: str
    group: str                                                                # stays | exits | censored
    sector: Optional[str]
    complete: bool


class Tally(NamedTuple):
    n: int
    ok: int

    def at_least(self, tenths: int) -> bool:
        return self.n > 0 and 10 * self.ok >= tenths * self.n

    def __add__(self, other: Any) -> "Tally":
        return Tally(self.n + other.n, self.ok + other.ok)


def tally(rows: Sequence[Member], group: Optional[str] = None) -> Tally:
    mine = [m for m in rows if group is None or m.group == group]
    return Tally(len(mine), sum(m.complete for m in mine))


def near(a: Tally, b: Tally) -> bool:
    """The two shares differ by at most 10 percentage points."""
    return a.n > 0 and b.n > 0 and 10 * abs(a.ok * b.n - b.ok * a.n) <= a.n * b.n


def sectors(rows: Sequence[Member]) -> Dict[str, Tally]:
    out: Dict[str, List[Member]] = {}
    for m in rows:
        if m.sector is not None:
            out.setdefault(m.sector, []).append(m)
    return {s: tally(v) for s, v in sorted(out.items()) if len(v) >= SECTOR_LEAST}


class Month(NamedTuple):
    word: str                                                                 # pass | fail | unassessed
    stays: Tally
    exits: Tally
    pooled: bool
    sectors_ok: int
    sectors_n: int


def judge(by_month: Dict[Date, Sequence[Member]], observed: Set[Date]) -> Dict[Date, Month]:
    """One rule in one universe. observed: the formations with 12 months of sessions after them. A month with fewer than 20 exits
    counts both groups over the observed months of its calendar year; that pool needs 20 different leaving securities."""
    out: Dict[Date, Month] = {}
    pools: Dict[int, Tuple[Tally, Tally, int]] = {}
    for year in {f.year for f in by_month}:
        mine = [m for f, rows in by_month.items() if f.year == year and f in observed for m in rows]
        pools[year] = (tally(mine, "stays"), tally(mine, "exits"), len({m.security for m in mine if m.group == "exits"}))
    for f, rows in sorted(by_month.items()):
        stays, exits = tally(rows, "stays"), tally(rows, "exits")
        there = sectors(rows)
        good = sum(t.at_least(6) for t in there.values())
        pooled = exits.n < FEW
        if f not in observed:
            out[f] = Month("unassessed", stays, exits, False, good, len(there))
            continue
        if pooled:
            stays, exits, different = pools[f.year]
            if different < FEW:
                out[f] = Month("unassessed", stays, exits, True, good, len(there))
                continue
        ok = stays.at_least(6) and exits.at_least(6) and near(stays, exits) and len(there) > 0 and 10 * good >= 8 * len(there)
        out[f] = Month("pass" if ok else "fail", stays, exits, pooled, good, len(there))
    return out


def start(wide: Dict[Date, Month], main: Dict[Date, Month]) -> Optional[Date]:
    """The first month of the last unbroken run in which the rule passes in both universes, up to the last month that can be
    assessed. A month that fails or is not assessed breaks it."""
    months = sorted(wide)
    if months != sorted(main):
        raise ValueError("the two universes do not have the same formations")
    known = [f for f in months if "unassessed" not in (wide[f].word, main[f].word)]
    if not known:
        return None
    first = None
    for f in reversed([f for f in months if f <= known[-1]]):
        if (wide[f].word, main[f].word) != ("pass", "pass"):
            break
        first = f
    return first


def common(starts: Dict[str, Optional[Date]], assessed: Dict[str, Tuple[Dict[Date, Month], Dict[Date, Month]]]) -> Dict[str, Any]:
    """The latest start of the rules, and the months in a row from it that every one of them passes in both universes."""
    never = sorted(r for r, s in starts.items() if s is None)
    some = {r: s for r, s in starts.items() if s is not None}

    def run(rules: Sequence[str]) -> Dict[str, Any]:
        if not rules:
            return {"start": None, "months": 0, "enough": False}
        begin, n = max(some[r] for r in rules), 0
        for f in sorted(f for f in assessed[rules[0]][0] if f >= begin):
            if any(assessed[r][u][f].word != "pass" for r in rules for u in (0, 1)):
                break
            n += 1
        return {"start": begin, "months": n, "enough": n >= RUN_LEAST}
    everyone = run(sorted(some)) if not never else {"start": None, "months": 0, "enough": False}
    return {"all": everyone, "never": never, "those_that_start": run(sorted(some))}


# --------------------------------------------------------------------- R10: what is lost, field by field
def losses(rows: Sequence[Dict[str, str]], rule: str) -> Dict[str, Dict[str, int]]:
    """Of the members that a rule does not exclude: lacking this field alone, and lacking it among others."""
    out = {n: {"alone": 0, "among_others": 0} for n in NEEDS[rule]}
    for states in rows:
        gone = [n for n in NEEDS[rule] if states[n] not in rf.HAS]
        for n in gone:
            out[n]["alone" if len(gone) == 1 else "among_others"] += 1
    return out


def complete(states: Dict[str, str], rule: str) -> bool:
    return all(states[n] in rf.HAS for n in NEEDS[rule])
