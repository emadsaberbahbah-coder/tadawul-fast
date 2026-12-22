#!/usr/bin/env python3
"""scripts/selection_arms.py - does the system choose better stocks when quality is measured among peers, and when no
sector takes more than two places?

VERSION 1.0.0 (2026-12-22)

WHY
Owner, 22 Dec 2026 10:20 Riyadh: focus more on selecting the right opportunity. Counted on eight weekly captures, without
any return: financials are 19 % of the eligible names and 47 % of the nine best. The quality mark uses absolute scales, on
which a bank is always "good", and the absolute risk line passes 71 % of financials and 4 % of technology. ChatGPT the same
day: "Start B now, in four parallel paper arms", with its changes to the design. Every value and every rule is in
config/selection_arms_v1.json, dated before the first return of an arm was computed.

WHAT IT DOES (research; read only on the archive; nothing live reads it)
  For each weekly formation of the paper ledger (scripts/paper_recommendations.py: the same frozen captures, the same
  eligible names, the same two opens and the same returns):
    1. the live buy rule is applied anew to every eligible name's archived row. From 8 Dec 2026 on, when its present lines
       were in force, it must give the page's own labels name by name, or the run stops;
    2. today's quality marks are handed out again by the name's place among its peers (score v6's own code and frozen
       rules), and the score moves by exactly what that part weighs in it;
    3. the books: B0 as today, B1 two names a sector at most, B2 quality among peers, B3 both, and B4 (a diagnostic) B3 with
       the risk line applied within each sector. B0 to B3 hold the same number of names, fixed before the open;
    4. when the four weeks are over: net returns, B3 less B0 week by week, and the parts of each arm's result (allocation,
       selection, interaction, cash, costs), which must add up.
  The arms with the live floor and their own exposure, and today's label unchanged, are read beside them.
  A week is read from the very rows of its first reading or not at all: the digests of all the past weeks' rows and of the
  issuer map are fixed in this file, and a week whose capture changed under the paper ledger is lost, with its reason.

HOW IT IS READ
  This version measures the past weeks: a description of a few overlapping cohorts, partly seen before. The confirmation is
  the first 52 scheduled weeks from 31 Dec 2026, with lists recorded before each entry open; the recorder and the decision
  come with the next version. What decides is in the registry.
  promise: an arm may propose; no live rule changes from it.

GATE
  TFB_SELECTION_ARMS=off stops it. --counts reads the lists and no return. The log and the file hold counts, sector names
  and means only (no symbol).
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import os
import random
import re
import statistics
import sys
from fractions import Fraction
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

__version__ = "1.0.0"

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(Path(__file__).resolve().parent))

import paper_recommendations as pr  # noqa: E402  same folder: the weekly captures, the eligible names and their returns
import score_v6_shadow as v6  # noqa: E402  the peer rules and the percentile, frozen

REGISTRY = ROOT / "config" / "selection_arms_v1.json"
REGISTRY_SHA256 = "645856a62f060000361222a1d33ee314c862c5f34d6a03fedded7844dff7e895"      # 1.1.0, approved before any return
# What the first reading rested on, 22 Dec 2026: every archived row of the past weeks' captures and the issuer map of 18 Dec
ISSUERS_SHA256 = "d71202019925e3edc3a5992f859706563cccfe4ae4ddf5ee5fe2656ee567f5e2"
ROWS_SHA256 = {
    "2026-10-30": "d2d5b2d02d11f4921b121695420951c361c697d8d68be928cbf6c4ed6deba2ee",
    "2026-11-06": "9d995eadbef7c1ba87c3f2215f671061f7658b9a26460412e009d1efa52b13c4",
    "2026-11-13": "5d027a420aced4f5fe1124bb6def59d9b8c896a32ea8c9fb1d16731309423b5d",
    "2026-11-20": "ce563c2c2adfc2a35f9e91aa194a15927e7f6137463acf64bec1230dc7475fa1",
    "2026-11-27": "5deb645521f50d59cd6243b7d7643a9299990554418bdb42716eacadda2fee63",
    "2026-12-04": "bb14e611a3af453589e987fc1737de657ec753f5d00167434882e69295379e93",
    "2026-12-11": "289e826c40a4dba81045449721f9729b73fe95c0304affc2d1cc69f595c83e2f",
    "2026-12-18": "c4c5bfe55fd2a289ae08b4c70c28a8e96dfbcd2edb1d377f6af000948a7ea111",
}
LOST = ("capture_changed", "capture_missing", "capture_rewritten", "membership_changed")          # the paper ledger's flags
WELL_PRICED = 0.5            # the weeks with a return for at least half of the eligible names are also read alone (a sensitivity)
FIELDS = ("overall_score", "overall_penalty_factor", "quality_score", "value_score", "momentum_score", "growth_score", "opportunity_score",
          "risk_score", "confidence_score", "expected_roi_3m_pct", "target_upside_pct", "debt_to_equity", "free_cash_flow_ttm", "high_52w",
          "low_52w", "operating_margin_pct", "profit_margin_pct", "revenue_ttm", "pb", "market_cap", "current_price", "avg_volume_30d",
          "volatility_90d_pct", "max_drawdown_1y_pct")
MATCHED = ("B0", "B1", "B2", "B3")
CONTRASTS = (("B3 - B0", {"B3": 1, "B0": -1}), ("B1 - B0", {"B1": 1, "B0": -1}), ("B2 - B0", {"B2": 1, "B0": -1}),
             ("B3 - B1 - B2 + B0", {"B3": 1, "B1": -1, "B2": -1, "B0": 1}))
AT_THE_FORMATION = (("risk", "risk_score"), ("volatility", "volatility_90d_pct"), ("drawdown", "max_drawdown_1y_pct"))
Name = Dict[str, Any]


class Stop(RuntimeError):
    pass


def registry(path: Path = REGISTRY) -> Dict[str, Any]:
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != REGISTRY_SHA256:
        raise Stop("the registry is not the approved one")
    return json.loads(raw.decode("utf-8"))


# --------------------------------------------------------------------- the live rule on an archived row
def passes(n: Name, rule: Dict[str, Any], risk: bool = True) -> bool:
    """Every gate of the live buy rule but the score floor. risk=False: all but that line too."""
    def least(key: str, line: float) -> bool:
        return n[key] is not None and n[key] >= line
    there = all(n[k] is not None for k in rule["present"]) and n["high_52w"] > 0 and n["low_52w"] > 0
    calm = not risk or (n["risk_score"] is not None and n["risk_score"] < rule["risk_under"])
    return there and calm and least("confidence_score", rule["confidence_least"]) \
        and least("expected_roi_3m_pct", rule["roi_3m_least_pct"]) and least("target_upside_pct", rule["upside_least_pct"])


def labelled(n: Name, rule: Dict[str, Any]) -> bool:
    return passes(n, rule) and n["overall_score"] is not None and n["overall_score"] >= rule["overall_least"]


def has_label(n: Name, rule: Dict[str, Any]) -> bool:
    """Today's label by the rule. Where a name's rows disagree every one of them must have it, as in the paper ledger."""
    return all(labelled(x, rule) for x in n["copies"]) if n["conflict"] else labelled(n, rule)


def rebuilt(n: Name, weights: Dict[str, float]) -> Optional[Tuple[float, float]]:
    """(the overall score from its parts, what one point of quality adds to it). None without a quality mark, a part or
    a penalty: the weights of missing parts are shared out among the others, as the scorer does."""
    parts = [(w, n[k]) for k, w in weights.items() if n[k] is not None]
    if n["overall_penalty_factor"] is None or n["quality_score"] is None:
        return None
    total = sum(w for w, _v in parts)
    return sum(w * v for w, v in parts) / total * n["overall_penalty_factor"], weights["quality_score"] / total * n["overall_penalty_factor"]


# --------------------------------------------------------------------- quality among peers
def _over(a: Optional[float], b: Optional[float]) -> Optional[float]:
    return a / b if a is not None and b is not None and b > 0 else None


def archived_quality(n: Name) -> Tuple[Optional[float], Optional[float]]:
    """The replay's two inputs, from the page's own fields (the registry's proxy)."""
    revenue, equity = n["revenue_ttm"], _over(n["market_cap"], n["pb"])
    has = revenue is not None and revenue > 0
    income = n["profit_margin_pct"] / 100.0 * revenue if has and n["profit_margin_pct"] is not None else None
    if n["bank"]:
        return _over(income, equity), n["profit_margin_pct"] if has else None
    capital = equity * (1.0 + n["debt_to_equity"]) if equity is not None and n["debt_to_equity"] is not None and n["debt_to_equity"] >= 0 else None
    return _over(income, capital), n["operating_margin_pct"] if has else None


def exact(places: Dict[str, float]) -> Dict[str, Fraction]:
    """Score v6's percentiles as the fractions that they are: (average rank - 0.5) / count is a whole number of 1 / 2n."""
    return {s: Fraction(round(v * 2 * len(places)), 2 * len(places)) for s, v in places.items()}


def peer_percentiles(names: Dict[str, Name], inputs: Dict[str, Tuple[Optional[float], Optional[float]]], proto: Dict[str, Any]) -> Dict[str, Fraction]:
    """symbol -> the mean of its two percentiles among its peers, exactly: two means that are equal stay equal. One class an issuer is ranked (the higher dollar
    volume); another class of it takes the same place. Score v6 forms the groups, input by input, before both are required."""
    lead: Dict[str, str] = {}
    for s in sorted(names, key=lambda s: (-names[s]["dollars"], s)):
        lead.setdefault(names[s]["issuer"], s)
    alone = lambda s, key: names[s][key] if names[s][key] != "none" else "none " + s  # noqa: E731   an unknown one is no group
    ranked = {s: {"bank": names[s]["bank"], "industry": alone(s, "industry"), "sector": alone(s, "sector"), "peer": {},
                  "inputs": {**dict.fromkeys(v6.INPUTS), "Q1": inputs[s][0], "Q2": inputs[s][1]}} for s in lead.values()}
    groups = v6.assign_peers(ranked, proto)
    found: Dict[str, List[Fraction]] = {}
    for key in ("Q1", "Q2"):
        for group, members in groups[key].items():
            table = exact(v6.percentiles({s: ranked[s]["inputs"][key] for s in members}))
            for s in members:
                if ranked[s]["peer"][key] == group:
                    found.setdefault(s, []).append(table[s])
    both = {names[s]["issuer"]: sum(v, Fraction(0)) / 2 for s, v in found.items() if len(v) == 2}
    return {s: both[n["issuer"]] for s, n in names.items() if n["issuer"] in both}


def redistributed(pool: Dict[str, Name], place: Dict[str, Fraction]) -> Dict[str, float]:
    """The pool's own marks, handed out again in the order of `place`; names of one place share the mean of theirs."""
    marks, order = sorted(n["quality_score"] for n in pool.values()), sorted(pool, key=lambda s: (place[s], s))
    out: Dict[str, float] = {}
    i = 0
    while i < len(order):
        j = i
        while j < len(order) and place[order[j]] == place[order[i]]:
            j += 1
        out.update(dict.fromkeys(order[i:j], sum(marks[i:j]) / (j - i)))
        i = j
    return out


# --------------------------------------------------------------------- the books of one formation
def book(cands: Dict[str, float], names: Dict[str, Name], most: int, sector_most: Optional[int]) -> List[str]:
    """The best by score within the limits: at most `most` names, one class an issuer, `sector_most` of a sector."""
    out: List[str] = []
    issuers: set = set()
    held: Dict[str, int] = {}
    for s in sorted(cands, key=lambda s: (-cands[s], -names[s]["dollars"], s)):
        n = names[s]
        if len(out) == most:
            break
        if n["issuer"] in issuers or (sector_most is not None and held.get(n["sector"], 0) >= sector_most):
            continue
        out.append(s)
        issuers.add(n["issuer"])
        held[n["sector"]] = held.get(n["sector"], 0) + 1
    return out


def formation(names: Dict[str, Name], inputs: Dict[str, Tuple[Optional[float], Optional[float]]], reg: Dict[str, Any],
              proto: Dict[str, Any]) -> Dict[str, Any]:
    """The books of one week: matched, with the floor, and today's label; and who was left out, by reason."""
    rule, most = reg["live_rule"], reg["books"]["names_most"]
    out: Dict[str, Any] = {"eligible": len(names), "left_out": {}}
    known = {s: n for s, n in names.items() if not n["conflict"]}
    place = peer_percentiles(known, inputs, proto)
    pool: Dict[str, Name] = {}
    adds: Dict[str, float] = {}
    for s, n in names.items():
        r = rebuilt(n, reg["score"]["weights"])
        why = "rows_disagree" if n["conflict"] else "no_score" if n["overall_score"] is None else "no_quality_mark" if n["quality_score"] is None else "no_penalty" if r is None else \
            "score_not_rebuilt" if round(abs(r[0] - n["overall_score"]), 6) > reg["score"]["tolerance"] else "no_sector" if n["sector"] == "none" else \
            "no_peer_mark" if s not in place else ""
        if why:
            out["left_out"][why] = out["left_out"].get(why, 0) + 1
            if has_label(n, rule):
                out["left_out"]["labelled_today"] = out["left_out"].get("labelled_today", 0) + 1
            continue
        pool[s], adds[s] = n, r[1]
    labels = sorted(s for s, n in names.items() if has_label(n, rule))
    today = {s: names[s]["overall_score"] for s in labels if not names[s]["conflict"]}      # rows that disagree buy nothing, for any book
    out.update(labels=labels, reference=book(today, names, most, None))
    if not pool:
        none: Dict[str, List[str]] = {a: [] for a in reg["arms"]}
        return {**out, "pool": 0, "matched": none, "floor": none, "fill": dict.fromkeys(reg["arms"], 0), "risk_share": None, "risk_passed": {}}
    marks = redistributed(pool, place)
    scores = {"today": {s: n["overall_score"] for s, n in pool.items()},
              "peers": {s: round(n["overall_score"] + adds[s] * (marks[s] - n["quality_score"]), 2) for s, n in pool.items()}}
    # B4: the same share of names passes the risk line in every sector as passes it over all
    risky = {s: n["risk_score"] for s, n in pool.items() if n["risk_score"] is not None}
    share = Fraction(sum(v < rule["risk_under"] for v in risky.values()), len(risky)) if risky else Fraction(0)
    inside: Dict[str, Dict[str, float]] = {}
    for s, v in risky.items():
        inside.setdefault(pool[s]["sector"], {})[s] = v
    calm = {s for v in inside.values() for s, p in exact(v6.percentiles(v)).items() if p <= share}
    passed = {sec: [sum(s in calm for s in v), len(v)] for sec, v in sorted(inside.items())}
    gate = {s for s, n in pool.items() if passes(n, rule)}
    loose = {s for s, n in pool.items() if passes(n, rule, risk=False)} & calm
    cands = {a: {s: scores[x["quality"]][s] for s in (loose if "risk" in x else gate)} for a, x in reg["arms"].items()}
    limit = {a: x["sector_most"] for a, x in reg["arms"].items()}
    full = {a: book(cands[a], pool, most, limit[a]) for a in cands}
    n_matched = min(len(full[a]) for a in MATCHED)
    out.update(pool=len(pool), risk_share=float(share), risk_passed=passed, fill={a: len(v) for a, v in full.items()}, scores=scores, marks=marks,
               matched={a: v[:n_matched] for a, v in full.items()},
               floor={a: book({s: v for s, v in cands[a].items() if v >= rule["overall_least"]}, pool, most, limit[a]) for a in cands})
    return out


# --------------------------------------------------------------------- one cohort's result
def cohort(planned: Sequence[str], names: Dict[str, Name], returns: Dict[str, Optional[float]], reg: Dict[str, Any],
           unfilled: Sequence[str] = ()) -> Dict[str, Any]:
    """The four-week result of one book, and its parts against the equal-weighted eligible names: they must add up.
    unfilled: the names with a verified day without trading at the entry; nothing was bought, the tenth stays in cash."""
    w, cost = reg["books"]["weight"], reg["cohorts"]["cost_per_side"]
    places = [s for s in planned if s not in unfilled]
    seen: Dict[str, List[float]] = {}
    for s, v in returns.items():
        if v is not None and s in names:
            seen.setdefault(names[s]["sector"], []).append(v)
    everyone = [v for x in seen.values() for v in x]
    if not everyone:
        raise Stop("a closed week without one priced name")
    base = sum(everyone) / len(everyone)
    got = {s: returns.get(s) for s in places}
    value = {s: v if v is not None else sum(seen[names[s]["sector"]]) / len(seen[names[s]["sector"]]) if seen.get(names[s]["sector"]) else base
             for s, v in got.items()}
    net = {s: (1.0 + v) * (1.0 - cost) / (1.0 + cost) - 1.0 for s, v in value.items()}
    seen_net = [net[s] for s, v in got.items() if v is not None]              # a filled-in return is no observed loss or gain
    gross = sum(w * v for v in value.values())
    parts = dict.fromkeys(("allocation", "selection", "interaction"), 0.0)
    for sec in set(seen) | {names[s]["sector"] for s in places}:
        mine = [value[s] for s in places if names[s]["sector"] == sec]
        wa, wb = w * len(mine), len(seen.get(sec, ())) / len(everyone)
        rb = sum(seen[sec]) / len(seen[sec]) if seen.get(sec) else base
        ra = sum(mine) / len(mine) if mine else rb
        parts["allocation"] += (wa - wb) * (rb - base)
        parts["selection"] += wb * (ra - rb)
        parts["interaction"] += (wa - wb) * (ra - rb)
    total = sum(w * v for v in net.values())
    parts.update(cash=-(1.0 - w * len(places)) * base, costs=total - gross)
    if abs(sum(parts.values()) - (total - base)) > 1e-12:
        raise Stop("the parts of a cohort do not add up to its result")
    return {"n": len(places), "not_bought": len(planned) - len(places), "exposure": w * len(places), "net": total, "universe": base, "parts": parts,
            "unresolved": sum(v is None for v in got.values()), "bought": places, "worst": min(seen_net, default=None),
            "lost_10": sum(v <= -0.10 for v in seen_net), "up": sum(v > 0 for v in seen_net)}


def interval(values: Sequence[float], block: int, reg: Dict[str, Any]) -> Dict[str, Any]:
    """The middle part of the mean when the weeks are drawn again in blocks of `block` in a row, the last followed by the first."""
    x, n = reg["intervals"], len(values)
    rng, means = random.Random(x["seed"]), []
    for _r in range(x["resamples"]):
        drawn: List[float] = []
        while len(drawn) < n:
            first = rng.randrange(n)
            drawn += [values[(first + q) % n] for q in range(block)]
        means.append(sum(drawn[:n]) / n)
    means.sort()
    cut = (1.0 - x["level"]) / 2.0
    return {"low": means[int(cut * len(means))], "high": means[int((1.0 - cut) * len(means)) - 1], "block": block}


def _mean(v: Sequence[Optional[float]]) -> Optional[float]:
    v = [x for x in v if x is not None]
    return sum(v) / len(v) if v else None


def summary(weeks: Sequence[Dict[str, Any]], reg: Dict[str, Any]) -> Dict[str, Any]:
    """Counts of every week read, and the means of the closed ones. Each week: formation, books (formation()), names, and,
    once closed, returns and spy. Planned is what a book held before the open, bought what a verified halt left of it.
    Counts of losers and winners are of observed returns alone. No symbol goes out."""
    out: Dict[str, Any] = {"script_version": __version__, "registry": reg["version"], "registered": reg["dated"], "weeks": []}
    closed: List[Dict[str, Any]] = []
    for w in weeks:
        b, names = w["books"], w["names"]
        sectors = {a: _tally(names[s]["sector"] for s in b["matched"][a]) for a in b["matched"]}
        shared = {a: len(set(v) & set(b["matched"]["B0"])) for a, v in b["matched"].items() if a != "B0"}
        out["weeks"].append({"formation": w["formation"], **{k: b[k] for k in ("eligible", "pool", "left_out", "fill", "risk_share", "risk_passed")},
                             "sectors": sectors, "issuer_numbers": sum(n["numbered"] for n in names.values()) / len(names),
                             "names": {a: len(v) for a, v in b["matched"].items()}, "names_floor": {a: len(v) for a, v in b["floor"].items()},
                             "labels": len(b.get("labels", ())), "closed": w.get("returns") is not None, "shared_with_B0": shared})
        if w.get("returns") is None:
            continue
        said = lambda v: cohort(v, names, w["returns"], reg, w.get("unfilled", ()))  # noqa: E731
        one = {"matched": {a: said(v) for a, v in b["matched"].items()}, "floor": {a: said(v) for a, v in b["floor"].items()},
               "reference": {"label": said(b["reference"])}, "spy": w.get("spy")}
        closed.append({**one, "names": names, "books": b})
        out["weeks"][-1]["net"] = {a: c["net"] for a, c in one["matched"].items()}
        out["weeks"][-1].update(priced=sum(v is not None for v in w["returns"].values()), unresolved={a: c["unresolved"] for a, c in one["matched"].items()})
        out["weeks"][-1].update(universe=one["matched"]["B0"]["universe"], spy=w.get("spy"))
    out["closed_weeks"] = len(closed)
    if not closed:
        return out
    enough = [w["priced"] >= WELL_PRICED * w["eligible"] for w in out["weeks"] if "net" in w]
    out["well_priced"] = {"weeks": sum(enough), "mean_net": {a: _mean([c["matched"][a]["net"] for c, ok in zip(closed, enough) if ok]) for a in closed[0]["matched"]}}
    for kind in ("matched", "floor", "reference"):
        out[kind] = {}
        for a in closed[0][kind]:
            cs = [c[kind][a] for c in closed]
            made_of = lambda pick: {"sectors": _tally(n["sector"] for n in pick), **{k: _mean([n[f] for n in pick]) for k, f in AT_THE_FORMATION}}  # noqa: E731
            planned = [c["names"][s] for c in closed for s in (c["books"]["reference"] if kind == "reference" else c["books"][kind][a])]
            bought = [c["names"][s] for c, one in zip(closed, cs) for s in one["bought"]]
            beside = [c["net"] - x["spy"] for c, x in zip(cs, closed) if x["spy"] is not None]
            out[kind][a] = {"mean_net": _mean([c["net"] for c in cs]), "exposure": _mean([c["exposure"] for c in cs]), "places": sum(c["n"] for c in cs),
                            "less_universe": _mean([c["net"] - c["universe"] for c in cs]), "less_spy": _mean(beside), "spy_weeks": len(beside),
                            "parts": {k: _mean([c["parts"][k] for c in cs]) for k in cs[0]["parts"]},
                            "worst_place": min((c["worst"] for c in cs if c["worst"] is not None), default=None),
                            **{k: sum(c[k] for c in cs) for k in ("unresolved", "not_bought", "lost_10", "up")}, "weeks_up": sum(c["net"] > 0 for c in cs),
                            "planned": {"places": len(planned), **made_of(planned)}, "bought": made_of(bought)}
    out["contrasts"] = {}
    for kind in ("matched", "floor"):
        for title, sign in CONTRASTS:
            vals = [sum(k * c[kind][a]["net"] for a, k in sign.items()) for c in closed]
            well = [v for v, ok in zip(vals, enough) if ok]
            out["contrasts"][f"{title}, {kind}"] = {
                "mean": _mean(vals), "median": statistics.median(vals), "weeks_above_zero": sum(v > 1e-12 for v in vals), "mean_well_priced": _mean(well),
                "intervals": [interval(vals, k, reg) for k in reg["intervals"]["block_weeks"] if len(vals) >= 3 * k]}
    return out


def _tally(items: Any) -> Dict[str, int]:
    out: Dict[str, int] = {}
    for x in items:
        out[x] = out.get(x, 0) + 1
    return dict(sorted(out.items(), key=lambda kv: (-kv[1], kv[0])))


def lines(rep: Dict[str, Any]) -> List[str]:
    """B3 less B0 first, then the other contrasts, the arms with their parts, and the weeks with their coverage."""
    p = lambda v: "-" if v is None else f"{100 * v:+.2f}%"  # noqa: E731
    say = lambda d: ", ".join(f"{k} {v}" for k, v in d.items()) or "none"  # noqa: E731
    out = [f"selection arms, the past weeks (a description, rebuilt with the issuer map of 18 Dec; registry {rep['registry']} of {rep['registered']}): "
           f"{len(rep['weeks'])} formations, {rep['closed_weeks']} of them closed"
           + (f"; lost: {say(rep['lost'])}" if rep.get("lost") else "")]
    well = rep.get("well_priced") or {"weeks": 0}
    if 0 < well["weeks"] < rep["closed_weeks"]:
        out.append(f"  only {well['weeks']} of the closed weeks have a return for half of the eligible names or more; on them alone, matched: "
                   + ", ".join(f"{a} {p(v)}" for a, v in well["mean_net"].items())
                   + "".join(f"; {k.split(',')[0]} {p(v['mean_well_priced'])}" for k, v in rep["contrasts"].items() if k.endswith(", matched")))
    for title, x in (rep.get("contrasts") or {}).items():
        out.append(f"  {title}: mean {p(x['mean'])}, median {p(x['median'])}, above zero in {x['weeks_above_zero']} of {rep['closed_weeks']} weeks"
                   + "".join(f"; 95% of redraws in blocks of {v['block']} between {p(v['low'])} and {p(v['high'])}" for v in x["intervals"]))
    titles = (("matched", "the same number of names, no floor"), ("floor", "the live floor, each its own exposure"), ("reference", "today's label, unchanged"))
    for kind, title in titles:
        for a, x in (rep.get(kind) or {}).items():
            out.append(f"  {title}: {a}: net {p(x['mean_net'])} a cohort, less eligible names {p(x['less_universe'])}, less SPY {p(x['less_spy'])} "
                       f"({x['spy_weeks']} weeks); invested {100 * x['exposure']:.0f}%; {x['places']} places bought of {x['planned']['places']} planned, "
                       f"{x['unresolved']} without a return; of the others up {x['up']}, lost 10% or more {x['lost_10']}, worst {p(x['worst_place'])}")
            out.append("    parts: " + ", ".join(f"{k} {p(v)}" for k, v in x["parts"].items()))
            for word in ("planned", "bought") if x["not_bought"] else ("bought",):
                b = x[word]
                out.append(f"    {word}: mean risk {_n(b['risk'])}, volatility {_n(b['volatility'])}, drawdown {_n(b['drawdown'])}; by sector: {say(b['sectors'])}")
    for w in rep["weeks"]:
        out.append(f"  {w['formation']}: eligible {w['eligible']}, common pool {w['pool']} (left out: {say(w['left_out'])}); "
                   f"could fill {say(w['fill'])}; held {say(w['names'])}; with the floor {say(w['names_floor'])}; labels today {w['labels']}; "
                   f"shared with B0: {say(w['shared_with_B0'])}; issuer numbers {100 * w['issuer_numbers']:.0f}%")
        if "net" in w:
            out.append("    net after four weeks: " + ", ".join(f"{a} {p(v)}" for a, v in w["net"].items())
                       + f"; eligible names {p(w['universe'])}, SPY {p(w['spy'])}; "
                       f"with a return {w['priced']} of {w['eligible']} ({100 * w['priced'] / w['eligible']:.0f}%); unresolved {say(w['unresolved'])}")
    return out


def _n(v: Optional[float]) -> str:
    return "-" if v is None else f"{v:.1f}"


# --------------------------------------------------------------------- from the archive
def sql_rows(p: str, d: str, spans: Sequence[Tuple[str, str, str]]) -> str:
    """The rows of the weekly captures (formation, page, captured_at ISO): US listings, with the fields the rule and the
    marks need. A capture that is in the archive under two days is read once, from the later."""
    if not spans or not all(re.fullmatch(r"\d{4}-\d{2}-\d{2}", f) and pg in pr.PAGES and re.fullmatch(r"[0-9T:.\-]+Z", t) for f, pg, t in spans):
        raise Stop("no formation, or a malformed one")
    at = ",\n    ".join(f"STRUCT(DATE '{f}' AS formation, '{pg}' AS page, TIMESTAMP '{t}' AS captured_at)" for f, pg, t in spans)
    first = min(t for _f, _p, t in spans)[:10]
    return f"""WITH f AS (SELECT * FROM UNNEST([
    {at}]))
SELECT CAST(f.formation AS STRING) AS formation, v.source_page, v.symbol, UPPER(CAST(v.asset_class AS STRING)) AS asset_class, v.sector, v.industry,
  {', '.join('v.' + k for k in FIELDS)}
FROM `{p}.{d}.v_universe` v JOIN f ON v.source_page = f.page AND v.captured_at = f.captured_at
WHERE v.source_page IN ('Global_Markets', 'Market_Leaders') AND v.snapshot_date >= DATE_SUB(DATE '{first}', INTERVAL 1 DAY) AND ENDS_WITH(v.symbol, '.US')
QUALIFY RANK() OVER (PARTITION BY v.source_page, v.symbol, v.captured_at ORDER BY v.snapshot_date DESC) = 1"""


def sql_issuers(p: str, d: str, capture: str) -> str:
    if not re.fullmatch(r"v6-[0-9TZ]+-[0-9a-f]+", capture):
        raise Stop("a malformed capture id")
    return f"""SELECT symbol, issuer_number FROM `{p}.{d}.v6_capture_names` WHERE capture_id = '{capture}' AND issuer_number IS NOT NULL"""


def rows_digest(rows: Sequence[Dict[str, Any]]) -> Dict[str, str]:
    """formation -> one digest of everything that was read for it, whatever the order of the rows or the way a number is
    written. Only the figures that the rule and the marks use are in it, and every row, eligible or not."""
    out: Dict[str, List[bytes]] = {}
    for r in rows:
        told = [str(r["source_page"]), str(r["symbol"]).upper(), r.get("asset_class"), str(r.get("sector") or "none"), str(r.get("industry") or "none")]
        out.setdefault(str(r["formation"])[:10], []).append(v6.canonical(told + [pr._num(r.get(k)) for k in FIELDS]))
    return {f: hashlib.sha256(b"\n".join(sorted(v))).hexdigest() for f, v in out.items()}


def issuer_map(rows: Sequence[Dict[str, Any]]) -> Tuple[Dict[str, str], str]:
    """(symbol -> its issuer number in score v6's one form, the map's digest). A name with two numbers stops."""
    found = {(str(r["symbol"]).upper(), v6.issuer_key(r["issuer_number"])) for r in rows}
    out = {s: n for s, n in found if n is not None}
    if len(out) != sum(n is not None for _s, n in found):
        raise Stop("a name with two issuer numbers")
    return out, hashlib.sha256(v6.canonical(sorted(out.items()))).hexdigest()


def weekly_names(rows: Sequence[Dict[str, Any]], issuers: Dict[str, str], proto: Dict[str, Any]) -> Dict[str, Dict[str, Name]]:
    """formation -> its eligible names (the paper ledger's rule), one row a name, the first page before the second. As in the
    ledger, a page that gives a name twice with another kind, price or volume does not count for it. Two rows that differ
    in anything else leave the name eligible, as a `conflict`: what they disagree on is unknown, whichever came first, and
    the name is neither ranked nor drawn; its label is read from its `copies`."""
    seen: Dict[str, Dict[str, Dict[str, List[Name]]]] = {}
    for r in rows:
        n: Name = {k: pr._num(r.get(k)) for k in FIELDS}               # BigQuery's answers are text
        n.update(symbol=str(r["symbol"]).upper(), sector=str(r.get("sector") or "").strip() or "none", industry=str(r.get("industry") or "").strip() or "none", asset=r.get("asset_class"))
        n["dollars"] = (n["avg_volume_30d"] or 0.0) * (n["current_price"] or 0.0)
        n["ok"] = n["asset"] == "EQUITY" and (n["current_price"] or 0.0) > 0 and n["dollars"] >= pr.LIQUIDITY_USD
        n["bank"] = v6.is_bank(n, proto)
        n["conflict"], n["numbered"] = False, n["symbol"] in issuers
        n["issuer"] = issuers.get(n["symbol"]) or n["symbol"]                    # the replay's rule: without a number, for itself
        seen.setdefault(str(r["formation"])[:10], {}).setdefault(n["symbol"], {}).setdefault(str(r["source_page"]), []).append(n)
    out: Dict[str, Dict[str, Name]] = {}
    for f, names in seen.items():
        for s, pages in names.items():
            for pg in pr.PAGES:
                got = pages.get(pg, [])
                if got and all(x["ok"] for x in got) and len({(x["asset"], x["current_price"], x["avg_volume_30d"]) for x in got}) == 1:
                    split = [k for k in got[0] if any(x[k] != got[0][k] for x in got)]
                    out.setdefault(f, {})[s] = {**got[0], **{k: "none" if k in ("sector", "industry") else None for k in split}, "conflict": bool(split), **({"copies": got} if split else {})}
                    break
    return out


def lost(week: Dict[str, Any], digest: Optional[str]) -> str:
    """Why a scheduled week cannot be read as it stood; empty when it can."""
    if week["status"] != "final":
        return str(week["status"])
    if week["recorded"] and not week["eligible"]:                  # the paper ledger has the week without its eligible names, for good
        return "not_frozen"
    changed = [x for x in LOST if x in week["flags"]]
    if changed or week["formation"] not in ROWS_SHA256:           # a week without its digest here waits for a version that has it
        return changed[0] if changed else "not_pinned"
    return "" if digest == ROWS_SHA256[week["formation"]] else "scores_rewritten"


def measure(ledger: Dict[str, Any], ask: Callable[[str], Sequence[Dict[str, Any]]], project: str, dataset: str, reg: Dict[str, Any],
            proto: Dict[str, Any]) -> Dict[str, Any]:
    """ledger: what paper_recommendations.read_weeks() gives for the exploratory weeks, with their returns or without."""
    spec = reg["samples"]["exploratory"]
    if any(not spec["first"] <= x["formation"] <= spec["last"] for x in ledger["formations"]):
        raise Stop("a week that is not of the past ones")
    spans = sorted((x["formation"], pg, v["captured_at"]) for x in ledger["formations"] if x["status"] == "final" for pg, v in x["captures"].items())
    issuers, said = issuer_map(ask(sql_issuers(project, dataset, reg["quality"]["replay"]["issuers_from_capture"])))
    if said != ISSUERS_SHA256:
        raise Stop("the issuer map is not the one of the first reading")
    rows = ask(sql_rows(project, dataset, spans))
    digests, by_week = rows_digest(rows), weekly_names(rows, issuers, proto)
    weeks, gone = [], {}
    for x in ledger["formations"]:
        f = x["formation"]
        why = lost(x, digests.get(f))
        if why:
            gone[f] = why
            continue
        names = by_week.get(f) or {}
        if not names:
            raise Stop("a formation without one eligible name")
        if f >= reg["live_rule"]["in_force_since"] and {s for s, n in names.items() if has_label(n, reg["live_rule"])} != {s for s, _pages in x["names"]}:
            raise Stop("the rule does not give the page's own labels: the live rule has changed, or a row was read wrong")
        week: Dict[str, Any] = {"formation": f, "names": names, "books": formation(names, {s: archived_quality(n) for s, n in names.items()}, reg, proto)}
        returns = (ledger.get("returns") or {}).get(f)
        if returns:
            if set(returns) != set(names):
                raise Stop("the eligible names here are not the paper ledger's")
            week.update(returns=returns, spy=ledger["benchmark"](x["entry"], x["exit"]), unfilled=ledger["unfilled"].get(f, ()))
        weeks.append(week)
    if not weeks:
        raise Stop("no formation to read")
    return {**summary(weeks, reg), "lost": gone}


def _out(text: str) -> None:
    print(f"[selection_arms v{__version__}] {text}", flush=True)


def main(argv: Optional[Sequence[str]] = None, session: Any = None,
         now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(_dt.timezone.utc)) -> int:
    ap = argparse.ArgumentParser(description="Four ways to choose from the same names, and a fifth as a diagnostic.")
    ap.add_argument("--counts", action="store_true", help="the lists only: no return is read")
    ap.add_argument("--out", default="selection_arms.json")
    args = ap.parse_args(argv)
    if os.environ.get("TFB_SELECTION_ARMS", "on").strip().lower() in ("off", "0", "false", "no"):
        _out("TFB_SELECTION_ARMS is off: nothing was read")
        return 0
    try:
        import archive_market_series as ams
        reg, proto, now = registry(), v6.load_protocol(), now_fn()
        io = pr.Tables(session if session is not None else ams.make_session(), os.environ.get("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36"),
                       os.environ.get("TFB_BQ_DATASET", "tfb_archive"), os.environ.get("TFB_BQ_LOCATION", "US"))
        spec = reg["samples"]["exploratory"]
        ledger = pr.read_weeks(io, now, spec["first"], spec["last"], not args.counts)       # never written; --counts asks for no price
        rep = measure(ledger, io.query, io.project, io.dataset, reg, proto)
        Path(args.out).write_text(json.dumps(rep, sort_keys=True, separators=(",", ":")) + "\n", encoding="utf-8")
        for line in lines(rep):
            _out(line)
        return 0
    except Exception as exc:  # noqa: BLE001 - the public log never carries a symbol
        _out("stopped: " + re.sub(r"[A-Z0-9][A-Z0-9.\-]*\.US\b", "<symbol>", f"{type(exc).__name__}: {exc}")[:300])
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
