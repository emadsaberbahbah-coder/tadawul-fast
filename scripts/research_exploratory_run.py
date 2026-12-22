#!/usr/bin/env python3
"""scripts/research_exploratory_run.py - study X: the price paths, the books and the verdicts (stage C of the build).

VERSION 0.1.0 (2026-12-22)

WHAT THIS STAGE HOLDS
  paths      J3: a security's return price on a session is the adjusted close of its canonical or sole code where that
             has a valid observation, else that of a duplicate the identity run combined, times the published bridge
             once. One text a security is read, hashed and compared with what the memberships were built on.
  exits      J6: the haircut of D1 by the last known venue. At this version only the names list knows one, so a security
             has the same haircut at every exit; each is counted by its source.
  funds      A2 from track A's own code, A4 built here (J12), each against the equal weight of the sector funds eligible
             for that rule on that date.
  measure    the base case, the seven alternatives, the vetoes, the 40 draws and the three stresses, with
             scripts/research_joint.py's arithmetic; the verdicts of registry 1.0.4; X6's conditions and X1's choice.
Pure functions on what is handed to them. Nothing here runs by itself: the check and the single run are stage D. The
tests use synthetic markets only.

scripts/research_track_a.py is imported, never changed: the accepted report of track A is bound to its bytes.
"""
from __future__ import annotations

import hashlib
import math
import re
from fractions import Fraction
from typing import Any, Callable, Dict, List, NamedTuple, Optional, Sequence, Set, Tuple

import numpy as np

import research_exploratory as rx   # same folder: the memberships
import research_joint as rj         # same folder: the signals, the books and the statistics
import research_track_a as ta       # same folder: the funds, the bills, the calendar months and the Protection gate
import research_volume as rv        # same folder: the identity and names list checks

__version__ = "0.1.0"

Stop = rx.Stop
RETURN_STOCK = ("B1", "B2", "B3", "B5", "B6")                 # X6: only these compete for the paper trial
NEIGHBOURS = (20, 40)
BASE = ("WIDE", "D1")
ALTERNATIVES = (("WIDE", "D0"), ("WIDE", "D2"), ("WIDE", "ADVERSE"), ("MAIN", "D0"), ("MAIN", "D1"), ("MAIN", "D2"),
                ("MAIN", "ADVERSE"))
HAIRCUT = {"NYSE": 0.30, "NYSE MKT": 0.30, "NYSE AMERICAN": 0.30, "AMEX": 0.30, "NASDAQ": 0.55}
HAIRCUT_UNKNOWN = 0.55
MIN_YEARS = 5                                                 # A4: earlier observations of the calendar month
STRESSES = ("S1", "S2", "S3")
DRAW_NAMES = tuple(s for s in rx.SCENARIOS if s.startswith("draw"))


# --------------------------------------------------------------------- the price paths (J3)
def sql_paths(t: Any, run: str, sids: Sequence[str]) -> str:
    """One row a security: its valid observations in session order as 'k:price', a duplicate's as 'k:price:code'. k is
    the session's place in SPY's stored calendar, from 1. The choice of the code is research_volume's."""
    if not sids or any(not re.fullmatch(r"[A-Za-z0-9]+", s) for s in sids):
        raise Stop("a security has a name this script cannot ask for")
    names = ", ".join(f"'{s}'" for s in sids)
    ri, rh = rv.ri, rv.rh
    return f"""WITH {ri._accepted_cte(t)}, {ri._calendar_cte(t)},
cal AS (SELECT fb.date, ROW_NUMBER() OVER (ORDER BY fb.date) AS k FROM {t.ref(rh.TABLE_FUND_BARS, 'fb')}
        JOIN a ON fb.fetch_id = a.fetch_id WHERE fb.symbol = 'SPY.US' AND fb.close > 0),
ep AS (SELECT e.security_id, e.symbol, e.role, e.combined, e.valid_from, e.valid_to FROM {t.ref(ri.TABLE_EPISODES, 'e')}
       WHERE e.identity_run = '{rv._check_run_id(run)}' AND e.security_id IN UNNEST([{names}])),
obs AS (SELECT ep.security_id, b.symbol, cal.k, b.adj_close, CASE WHEN ep.role IN ('canonical', 'sole') THEN 0 ELSE 1 END AS pref
        FROM {t.ref(rh.TABLE_STOCK_BARS, 'b')} JOIN acc ON acc.symbol = b.symbol AND acc.f.fetch_id = b.fetch_id
        JOIN ep ON ep.symbol = b.symbol JOIN cal ON cal.date = b.date
        WHERE b.close > 0 AND b.volume > 0
          AND b.date BETWEEN IFNULL(ep.valid_from, DATE '0001-01-01') AND IFNULL(ep.valid_to, DATE '9999-12-31')
          AND (ep.role IN ('canonical', 'sole') OR IFNULL(ep.combined, FALSE))),
pick AS (SELECT * FROM (SELECT obs.*, ROW_NUMBER() OVER (PARTITION BY security_id, k ORDER BY pref, symbol) AS rn FROM obs)
         WHERE rn = 1)
SELECT security_id, COUNT(*) AS n, STRING_AGG(CONCAT(CAST(k AS STRING), ':', IFNULL(CAST(adj_close AS STRING), ''),
       IF(pref = 1, CONCAT(':', symbol), '')), ' ' ORDER BY k) AS path
FROM pick GROUP BY security_id"""


def sql_venues(t: Any, list_id: str) -> str:
    return (f"SELECT ls.symbol, ls.exchange FROM {t.ref(rv.rh.TABLE_SYMBOLS, 'ls')} "
            f"WHERE ls.track = 'stock' AND ls.list_id = '{rv._check_list_id(list_id)}'")


def haircut_of(exchange: Any) -> Tuple[float, str]:
    """D1's haircut and the label it is counted under. Any other or unknown venue: 55 %, flagged."""
    x = str(exchange or "").strip().upper()
    return (HAIRCUT[x], x) if x in HAIRCUT else (HAIRCUT_UNKNOWN, "OTHER OR UNKNOWN")


class Paths(NamedTuple):
    sids: List[str]
    px: np.ndarray                                  # [security, session], NaN without a valid return price
    crossed: Dict[int, Dict[int, Fraction]]         # exact prices that a second code gave
    seen: np.ndarray                                # valid observations of the archive, whether or not they have a price
    digest: str
    counts: Dict[str, int]


def read_paths(rows: Sequence[Dict[str, Any]], sids: Sequence[str], n_sessions: int, bridge_of: Dict[str, Tuple[str, Any]]
               ) -> Paths:
    """rows: sql_paths' answer. bridge_of: a combined duplicate's code -> (its security, its bridge as stored)."""
    sids = sorted(sids)
    rows = sorted(rows, key=lambda r: str(r["security_id"]))        # sorted here: the server would sort whole histories
    if [str(r["security_id"]) for r in rows] != sids:
        raise Stop("the price paths are not those of the securities asked for, once each")
    px = np.full((len(sids), n_sessions), np.nan)
    seen = np.zeros((len(sids), n_sessions), dtype=bool)
    crossed: Dict[int, Dict[int, Fraction]] = {}
    counts = {"securities": len(sids), "observations": 0, "crossed": 0, "without_price": 0}
    h = hashlib.sha256()
    for i, r in enumerate(rows):
        text, n = str(r["path"] or ""), int(r["n"])
        h.update(f"{sids[i]} {n} {text}\n".encode("utf-8"))
        parts = [p.split(":") for p in text.split(" ")]
        ks = [int(p[0]) for p in parts]
        if len(parts) != n or any(b <= a for a, b in zip(ks, ks[1:])) or ks[0] < 1:
            raise Stop("a price path is incomplete or out of order")
        for k, p in zip(ks, parts):
            if k > n_sessions:                                      # after the study's last session
                break
            counts["observations"] += 1
            seen[i, k - 1] = True
            if len(p) not in (2, 3):
                raise Stop("a price path has an entry this script cannot read")
            x = float(p[1]) if p[1] else math.nan
            if not (math.isfinite(x) and x > 0):                    # a valid observation without a return price
                counts["without_price"] += 1
                continue
            if len(p) == 3:
                sid, b = bridge_of.get(p[2], (None, None))
                if sid != sids[i] or b in (None, "") or not (math.isfinite(float(b)) and float(b) > 0):
                    raise Stop("a price comes from a code without a verified bridge to its security")
                crossed.setdefault(i, {})[k - 1] = rj.exact(x) * rj.exact(float(b))
                x = x * float(b)
                counts["crossed"] += 1
            px[i, k - 1] = x
    return Paths(sids, px, crossed, seen, h.hexdigest(), counts)


def bridges(episodes: Sequence[Dict[str, Any]]) -> Dict[str, Tuple[str, Any]]:
    return {str(e["symbol"]): (str(e["security_id"]), e.get("bridge")) for e in episodes
            if str(e.get("role")) == "duplicate" and e.get("combined") in (True, "true")}


# --------------------------------------------------------------------- the inputs of the measurement
class Inputs(NamedTuple):
    w: rx.World
    chosen: Dict[Tuple[str, str, str], List[str]]   # (formation, universe, scenario) -> its members
    market: rj.Market
    row: Dict[str, int]
    funds: Dict[str, ta.Fund]
    sectors: Dict[str, ta.Fund]
    per: ta.Period
    bill: np.ndarray                                # each session's bill return
    at: Dict[str, int]                              # formation -> its session
    start: int
    end: int
    ends: List[int]                                 # offsets of the month ends in a book's wealth, the start's 0 first
    half: int
    counts: Dict[str, Any]


def build(w: rx.World, chosen: Dict[Tuple[str, str, str], List[str]], paths: Paths, venue_of: Dict[str, Any],
          funds: Dict[str, ta.Fund], bills: ta.Bills, reg: Dict[str, Any]) -> Inputs:
    """The arrays, checked against the memberships: every member trades at its formation, and every candidate has as
    many observations up to it as its eligibility counted."""
    per = ta.Period(ta.Calendar(funds["SPY"].rows), bills, reg["calendar"]["months"]["first"], reg["calendar"]["months"]["last"])
    days = per.cal.sessions
    if [ta.iso(d) for d in days] != list(w.sessions):
        raise Stop("SPY's sessions are not the memberships' calendar")
    end = per.cal.index[per.end]
    if paths.px.shape[1] != end + 1:
        raise Stop("the price paths do not end with the study")
    if [ta.iso(f) for f in per.formations] != list(w.forms):
        raise Stop("the formations are not the memberships'")
    row = {s: i for i, s in enumerate(paths.sids)}
    code: Dict[str, str] = {}
    at = {ta.iso(f): per.cal.index[f] for f in per.formations}
    upto = np.cumsum(paths.seen, axis=1, dtype=np.int32)
    for (f, _uni), pool in w.pools.items():
        for c in pool.cands:
            i = row.get(c.sid)
            if i is None:
                continue                                            # never a member of any scenario: no path was read
            if code.setdefault(c.sid, c.code) != c.code:
                raise Stop("a security changes its canonical code between formations")
            if int(upto[i, at[f]]) != c.upto or not paths.seen[i, at[f]]:
                raise Stop("a price path does not hold the observations its eligibility counted")
    if set(row) != {s for got in chosen.values() for s in got}:
        raise Stop("the price paths are not those of the members")
    cut, label = [], {}
    for s in paths.sids:
        x, name = haircut_of(venue_of.get(code[s]))
        cut.append(x)
        label[name] = label.get(name, 0) + 1
    market = rj.Market(days[:end + 1], [code[s] for s in paths.sids], paths.px, cut, paths.crossed)
    for (f, uni, sc), got in chosen.items():
        rows = np.array([row[s] for s in got], dtype=np.int64)
        if len(rows) and (market.gap[rows, at[f]] != 0).any():
            raise Stop("a member has no return price at its formation")
    bill = np.zeros(end + 1)
    for d, x in per.bill_daily.items():
        bill[per.cal.index[d]] = x
    start = per.cal.index[per.start]
    ends = [0] + [per.cal.index[per.cal.end_of(*m)] - start for m in per.months]
    half = int(reg["calendar"]["halves"]["first"][2])
    if len(per.months) != int(reg["calendar"]["months"]["count"]) or half >= len(per.months):
        raise Stop("the study's months are not the registry's")
    first = at[w.forms[0]]
    alive = paths.seen[:, first - 252:end + 1].sum(axis=0).astype(np.float64)
    before = np.array([alive[max(0, i - 10):i].mean() if i else alive[0] for i in range(len(alive))])
    thin = int((alive < 0.5 * before).sum())
    exits = int((market.gap[:, first:end + 1] == rj.PROVISIONAL).sum())        # one a security and exit date, two if it left twice
    counts = dict(paths.counts, venues=dict(sorted(label.items())), thin_sessions=thin, exits_by_venue_source={
        "exchange notice or filing": 0, "names list": exits}, paths_sha256=paths.digest)
    sectors = {c: funds[c] for c in reg["track_a"]["sector_funds"]}
    return Inputs(w, chosen, market, row, funds, sectors, per, bill, at, start, end, ends, half, counts)


# --------------------------------------------------------------------- the fund rules (J12)
def a2_able(sectors: Dict[str, ta.Fund], per: ta.Period, f: Any) -> List[str]:
    return [c for c in sorted(sectors) if ta.ret(sectors[c], f, per.month_end_back(f, 6)) is not None
            and ta.ret(sectors[c], f, per.month_end_back(f, 12)) is not None]


def a4_scores(sectors: Dict[str, ta.Fund], per: ta.Period, f: Any) -> Dict[str, Fraction]:
    """For the month after formation f: the mean of every earlier complete observation of that calendar month in the
    fund's own return prices, for the funds with at least five. An observation needs the price of the month's last
    session and of the last session of the month before; both lie before the month being predicted."""
    y, m = ta.add_months(f.year, f.month, 1)
    first = min(per.cal.month_end)
    out: Dict[str, Fraction] = {}
    for c in sorted(sectors):
        got = []
        for year in range(first[0], y):
            a, b = ta.add_months(year, m, -1), (year, m)
            if a in per.cal.month_end and b in per.cal.month_end:
                x = ta.ret(sectors[c], per.cal.end_of(*b), per.cal.end_of(*a))
                if x is not None:
                    got.append(x)
        if len(got) >= MIN_YEARS:
            out[c] = sum(got, Fraction(0)) / len(got)
    return out


def fund_targets(sectors: Dict[str, ta.Fund], per: ta.Period) -> Dict[str, Dict[Any, Dict[str, float]]]:
    out: Dict[str, Dict[Any, Dict[str, float]]] = {}
    score = {f: a4_scores(sectors, per, f) for f in per.formations}
    for held in (2, 3, 4):
        tag = "" if held == 3 else f"@held={held}"
        out["A2" + tag] = {f: {c: 1.0 / held for c in ta.a2_picks(sectors, per, f, held)} for f in per.formations}
        out["A4" + tag] = {f: {c: 1.0 / held for c in sorted(score[f], key=lambda c: (-score[f][c], c))[:held]}
                           for f in per.formations}
    for rule, able in (("A2", {f: a2_able(sectors, per, f) for f in per.formations}), ("A4", {f: sorted(score[f]) for f in per.formations})):
        out["EW_SECTORS for " + rule] = {f: {c: 1.0 / len(v) for c in v} for f, v in able.items()}
    return out


# --------------------------------------------------------------------- the books
class Liquidity(dict):
    """The exact liquidity of a row under one scenario, read only where a tie needs it."""

    def __init__(self, of: Dict[int, rx.Candidate], scenario: str):
        super().__init__()
        self.of, self.scenario = of, scenario

    def __missing__(self, r: int) -> Fraction:
        self[r] = self.of[r].value(lambda e: rx.is_applied(e, self.scenario))
        return self[r]


def picks(x: Inputs, uni: str, scenario: str, rules: Sequence[str], held: int = max(NEIGHBOURS)
          ) -> Dict[str, Dict[int, List[int]]]:
    """Each rule's names at each formation in rank order, `held` of them, and EW_UNIVERSE's: every member."""
    out: Dict[str, Dict[int, List[int]]] = {r: {} for r in (*rules, "EW_UNIVERSE")}
    for f in x.w.forms:
        t = x.at[f]
        got = sorted(x.row[s] for s in x.chosen[(f, uni, scenario)])
        member = set(got)
        of = {x.row[c.sid]: c for c in x.w.pools[(f, uni)].cands if x.row.get(c.sid) in member}
        if len(of) != len(got):
            raise Stop("a member is not a candidate of its formation")
        liq = Liquidity(of, scenario)
        out["EW_UNIVERSE"][t] = got
        for r in rules:
            out[r][t] = rj.signal(r, x.market, got, t, liq, held)
    return out


def top_of(p: Dict[int, List[int]], held: int) -> Dict[int, List[int]]:
    """The first `held` of a rank order: a neighbour is the same rule with only that number changed."""
    return {t: names[:held] for t, names in p.items()}


def book(x: Inputs, p: Dict[int, List[int]], rate: float, mark: str) -> rj.Book:
    return rj.simulate(x.market, p, x.bill, x.start, x.end, rate, mark)


def monthly(x: Inputs, b: rj.Book) -> np.ndarray:
    return rj.months_of(b.wealth, x.ends)


def stock_figures(x: Inputs, b: rj.Book, years: Sequence[int]) -> Dict[str, Any]:
    """A stock book's figures in the form track A's Protection gate reads."""
    m, w = monthly(x, b), b.wealth
    n = len(m)
    at = {(y, k): x.ends[i + 1] for i, (y, k) in enumerate(x.per.months)}
    base = {y: (at[(y - 1, 12)] if (y - 1, 12) in at else 0) for y in years}
    return {"cagr": ta.cagr(float(w[-1]), n), "final_wealth": float(w[-1]), "vol_monthly_ann": float(np.std(m, ddof=1) * math.sqrt(12)),
            "max_drawdown": rj.deepest_fall(w), "largest_daily_fall": float((w[1:] / w[:-1] - 1.0).min()),
            "annual": {str(y): float(w[at[(y, 12)]] / w[base[y]] - 1.0) for y in years},
            "turnover_per_year": b.turnover / (n / 12.0), "costs_paid": b.cost, "rebalances": b.trades, "rebalances_executed": b.executed,
            "unfilled_purchases": b.unfilled, "unfilled_weight": b.unfilled_weight, "locked_sales": b.locked_sales,
            "locked_weight": b.locked_weight, "exits_provisional": b.provisional, "exits_restored": b.restored,
            "exits_final": b.final, "exits_open": b.open_provisional, "exposed_positions": b.exposed,
            "exposed_weight": b.exposed_weight}


# --------------------------------------------------------------------- the verdicts (registry 1.0.4, X6, X1)
def above(v: float) -> bool:
    """C6: a difference is rounded to 12 decimals, and an equality is not above zero."""
    return round(float(v), 12) > 0


def return_verdict(gate: Dict[str, bool], stress: Dict[str, bool], neighbours: Dict[str, bool],
                   alternatives: Dict[str, Dict[str, bool]]) -> Tuple[str, str]:
    failed = [k for k, ok in gate.items() if not ok]
    if failed:
        return "fail", "base case: " + ", ".join(failed)
    failed = [k for k, ok in stress.items() if not ok]
    if failed:
        return "fail", "cost stress veto: " + ", ".join(failed)
    failed = [k for k, ok in neighbours.items() if not ok]
    if failed:
        return "fail", "neighbour veto: " + ", ".join(failed)
    failed = [k for k, g in alternatives.items() if not all(g.values())]
    if failed:
        return "inconclusive", "not met under: " + ", ".join(failed)
    return "pass", "the base case meets its conditions, no veto applies and every alternative meets them too"


def choose(found: Dict[str, Dict[str, Any]], most: int = 2) -> List[str]:
    """X1: of the rules that qualify, the highest of each rule's lowest mean net excess over the three stresses, then
    the lower adjusted p of the proxy, then the id."""
    ok = [r for r in RETURN_STOCK if r in found and found[r]["qualifies"]]
    return sorted(ok, key=lambda r: (-min(found[r]["stresses"].values()), found[r]["p"], r))[:most]


def measure(x: Inputs, reg: Dict[str, Any], index: np.ndarray, note: Callable[[str], None] = lambda s: None) -> Dict[str, Any]:
    """Every figure of study X. It computes returns: stage D calls it once, after the reservation."""
    base_rate, stress_rate = float(reg["costs"]["base_per_side"]), float(reg["costs"]["stress_per_side"])
    if index.shape[1] != len(x.per.months):
        raise Stop("the bootstrap's months are not the study's")
    years = ta.full_years(x.per)
    spy_res = ta.simulate("SPY", x.funds, x.per, {}, 0.0, hold_from_first_trade="SPY")
    bills_res = ta.simulate("BILLS", x.funds, x.per, {}, 0.0)
    spy_f, bills_f = ta.figures(spy_res, x.per, years), ta.figures(bills_res, x.per, years)
    spy = np.array(ta.monthly_returns(spy_res, x.per))
    out: Dict[str, Any] = {"SPY": spy_f, "BILLS": bills_f, "rules": {}, "EW_UNIVERSE": {}, "alternatives": [f"{u} {m}" for u, m in ALTERNATIVES]}

    # the fund rules: one universe, no exits
    targets = fund_targets(x.sectors, x.per)
    fund: Dict[Tuple[str, float], ta.Result] = {}
    for name, tg in targets.items():
        for rate in (base_rate, stress_rate) if "@" not in name else (base_rate,):
            fund[(name, rate)] = ta.simulate(name, x.funds, x.per, tg, rate)
    fm = {k: np.array(ta.monthly_returns(r, x.per)) for k, r in fund.items()}
    fund_excess = {r: fm[(r, base_rate)] - fm[("EW_SECTORS for " + r, base_rate)] for r in ("A2", "A4")}
    note("the fund rules are measured")

    # the stock rules on the proxy membership
    marks = ("D0", "D1", "D2")
    books: Dict[Tuple[str, str, str], rj.Book] = {}
    order: Dict[str, Dict[str, Dict[int, List[int]]]] = {}
    for uni in ("WIDE", "MAIN"):
        order[uni] = picks(x, uni, "proxy", rj.STOCK_RULES)
        for r in (*rj.STOCK_RULES, "EW_UNIVERSE"):
            p = order[uni][r] if r == "EW_UNIVERSE" else top_of(order[uni][r], rj.NAMES)
            for mark in marks:
                books[(uni, mark, r)] = book(x, p, base_rate, mark)
        note(f"{uni}: the proxy membership is measured")
    m = {k: monthly(x, b) for k, b in books.items()}
    stress = {r: monthly(x, book(x, order["WIDE"][r] if r == "EW_UNIVERSE" else top_of(order["WIDE"][r], rj.NAMES), stress_rate, "D1"))
              for r in (*rj.STOCK_RULES, "EW_UNIVERSE")}
    side = {(r, h): book(x, top_of(order["WIDE"][r], h), base_rate, "D1") for r in rj.STOCK_RULES for h in NEIGHBOURS}

    def pair(uni: str, mark: str, r: str) -> Tuple[np.ndarray, np.ndarray, float]:
        """(the rule's months, its comparator's, its growth): ADVERSE is the rule at D2 against the comparator at D0."""
        a, b = ("D2", "D0") if mark == "ADVERSE" else (mark, mark)
        return m[(uni, a, r)], m[(uni, b, "EW_UNIVERSE")], ta.cagr(float(books[(uni, a, r)].wealth[-1]), len(spy))

    tests: Dict[Tuple[str, str], Dict[str, Dict[str, Any]]] = {}
    for uni, mark in (BASE, *ALTERNATIVES):
        cols = {**fund_excess, **{r: pair(uni, mark, r)[0] - pair(uni, mark, r)[1] for r in RETURN_STOCK}}
        t, p = rj.joint_test(np.array([cols[r] for r in rj.RETURN_RULES]), index)
        here = {}
        for i, r in enumerate(rj.RETURN_RULES):
            if r in fund_excess:
                months, growth = fm[(r, base_rate)], ta.cagr(fund[(r, base_rate)].wealth[-1][1], len(spy))
            else:
                months, _, growth = pair(uni, mark, r)
            gate = rj.return_gate(t[i], p[i], cols[r], months - spy, growth, bills_f["cagr"], x.half)
            here[r] = {"t": float(t[i]), "p": float(p[i]), "excess": float(cols[r].mean()),
                       "excess_halves": [float(cols[r][:x.half].mean()), float(cols[r][x.half:].mean())],
                       "over_spy": float((months - spy).mean()), "cagr": growth, "gate": gate}
        tests[(uni, mark)] = here
    note("the joint tests are done")

    # X5 and X6: the draws and the stresses, WIDE under D1 at base costs, each against its own EW_UNIVERSE
    moved: Dict[str, Dict[str, Tuple[float, float]]] = {}
    for sc in (*STRESSES, *DRAW_NAMES):
        p = picks(x, "WIDE", sc, RETURN_STOCK, rj.NAMES)
        ew = monthly(x, book(x, p["EW_UNIVERSE"], base_rate, "D1"))
        moved[sc] = {}
        for r in RETURN_STOCK:
            e = monthly(x, book(x, p[r], base_rate, "D1")) - ew
            moved[sc][r] = (float(e.mean()), float(rj.newey_west_t(e[None, :])[0]))
        note(f"{sc} is measured")

    for r in rj.RETURN_RULES:
        base, rule = tests[BASE][r], reg["rules"][r]
        if r in fund_excess:
            ew_name = "EW_SECTORS for " + r
            strain = {"comparator": above((fm[(r, stress_rate)] - fm[(ew_name, stress_rate)]).mean()),
                      "spy": above((fm[(r, stress_rate)] - spy).mean())}
            near = {f"held={h}": above((fm[(f"{r}@held={h}", base_rate)] - fm[(ew_name, base_rate)]).mean()) for h in (2, 4)}
            verdict, why = return_verdict(base["gate"], strain, near, {})             # J11: a fund rule has no alternative
            rep = {"base": ta.figures(fund[(r, base_rate)], x.per, years)}
        else:
            strain = {"comparator": above((stress[r] - stress["EW_UNIVERSE"]).mean()), "spy": above((stress[r] - spy).mean())}
            near = {f"names={h}": above((monthly(x, side[(r, h)]) - m[(*BASE, "EW_UNIVERSE")]).mean()) for h in NEIGHBOURS}
            verdict, why = return_verdict(base["gate"], strain, near, {f"{u} {k}": tests[(u, k)][r]["gate"] for u, k in ALTERNATIVES})
            draws = [moved[s][r] for s in DRAW_NAMES]
            good = sum(1 for e, t_ in draws if above(e) and t_ >= 2.0)
            stresses = {s: moved[s][r][0] for s in STRESSES}
            conditions = {"a_verdict_pass": verdict == "pass", "b_draws": good >= 38, "c_stresses": all(above(v) for v in stresses.values())}
            rep = {"base": stock_figures(x, books[(*BASE, r)], years), "alternatives": {f"{u} {k}": tests[(u, k)][r] for u, k in ALTERNATIVES},
                   "draws_good": good, "draws": [[e, t_] for e, t_ in draws], "stresses": stresses, "conditions": conditions,
                   "qualifies": all(conditions.values())}
        after = [i for i, (y, _k) in enumerate(x.per.months) if y > int(rule["source_year"])]
        col = fund_excess[r] if r in fund_excess else pair(*BASE, r)[0] - pair(*BASE, r)[1]
        out["rules"][r] = dict(rep, route="return", test=base, p=base["p"], cost_stress=strain, neighbours=near, verdict=verdict, reason=why,
                               excess_after_source_year=float(col[after].mean()) if after else None)

    # B4: the Protection gate against SPY in both universes; B7: the control
    fig = {(u, k): stock_figures(x, books[(u, "D2" if k == "ADVERSE" else k, "B4")], years) for u, k in (BASE, *ALTERNATIVES)}
    gates = {k: ta.protection_gate(v, spy_f, bills_f, years) for k, v in fig.items()}
    b4_stress = ta.protection_gate(stock_figures(x, book(x, top_of(order["WIDE"]["B4"], rj.NAMES), stress_rate, "D1"), years), spy_f, bills_f, years)
    nbs = [{"setting": f"names={h}", "max_drawdown": rj.deepest_fall(side[("B4", h)].wealth)} for h in NEIGHBOURS]
    verdict, why = ta.verdict(gates[BASE], b4_stress, nbs, spy_f["max_drawdown"])
    unmet = [f"{u} {k}" for u, k in ALTERNATIVES if not gates[(u, k)]["meets"]]
    if verdict == "pass" and unmet:
        verdict, why = "inconclusive", "not met under: " + ", ".join(unmet)
    out["rules"]["B4"] = {"route": "protection", "base": fig[BASE], "gate": gates[BASE], "stress": b4_stress, "neighbours": nbs,
                          "alternatives": {f"{u} {k}": gates[(u, k)] for u, k in ALTERNATIVES}, "verdict": verdict, "reason": why,
                          "excess_over_universe": float((m[(*BASE, "B4")] - m[(*BASE, "EW_UNIVERSE")]).mean())}
    e7 = m[(*BASE, "B7")] - m[(*BASE, "EW_UNIVERSE")]
    out["rules"]["B7"] = {"route": "control", "base": stock_figures(x, books[(*BASE, "B7")], years), "excess": float(e7.mean()),
                          "t": float(rj.newey_west_t(e7[None, :])[0]), "verdict": "control", "reason": "it is reported and cannot pass"}
    for uni in ("WIDE", "MAIN"):
        out["EW_UNIVERSE"][uni] = {k: stock_figures(x, books[(uni, k, "EW_UNIVERSE")], years) for k in marks}
    out["chosen_for_the_paper_trial"] = choose({r: out["rules"][r] for r in RETURN_STOCK})
    return out
