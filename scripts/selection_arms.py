#!/usr/bin/env python3
"""scripts/selection_arms.py - does the system choose better stocks when quality is measured among peers, and when no
sector takes more than two places?

VERSION 1.2.0 (2027-01-02)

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
  Without a flag it measures the past weeks: a description of a few overlapping cohorts, partly seen before. The
  confirmation is the first 52 scheduled weeks from 31 Dec 2026, on lists recorded before each entry open. What decides is
  in the registry; the decision comes with a later version. An arm may propose; no live rule changes from it.

1.1.0 - THE RECORDER (--record). Between a week's formation close and its entry open it writes that week's lists, once for
  each state of the evidence, to selection_arms_weeks (append only; one row, read back whole):
  evidence      the pages' captures, as the paper ledger chooses them so far; and the first complete reading of the quality
                inputs whose prices are the formation's close and that ended before 07:30 New York time on the entry day
                (begun after that close, every listed name read, nothing limited, both inputs for 1,000 different issuers at least, its
                row and its manifest in agreement, the records those of its manifest and each under its own name):
                score v6's own capture in the two weeks that it reads, else that of selection_arms_capture.py, by the same
                reader. Whichever of the two sources is ready first, the lists are made when both are there.
  what          every arm's list with its scores; who was left out and why; and the digests of all that it rests on: every
                archived row, the input records, the issuer map, the peer groups, the registry, the peer protocol and the
                scripts themselves. All of it is one private text with its SHA-256.
  staged        the ledger takes the pages' last complete capture before the open, so an early row is a stage: each later
                capture that changes anything adds a row, and the last row before the open is the week's record. A record
                that does not rest on the capture that the ledger took in the end loses the week.
  when          never at or after the entry open. The clock is read again right before the load. The load job's id and end go
                to selection_arms_commits, and BigQuery is asked when that formation's partition last changed: both must lie
                before the open, and after all that the row rests on. A run that finds the same lists already there, and proven, writes nothing.
  forward only  the forward definition of quality, and only names with an issuer number (registry 1.1.0).
  verdicts      --reconcile, once the paper ledger has fixed a week: its captures, its labels and its eligible names must be
                those of the record, with the same proof of each page's loading, a commit row must still prove that it had begun
                before that close, the pages' rows must have the recorded
                digest, the same reading must still be the first one, and the lists must come out the same again.
                Evidence that contradicts itself loses the week; a question that fails is asked again. The verdict (kept, or lost with its reason) goes to selection_arms_verdicts. A week that is lost once
                is lost for good; a week without a record is lost.
  rehearsal     --rehearse does the same on the rehearsal tables, twice at one moment: the second pass must find the first
                one's row and write nothing. A question or a load that names a real table stops it.
1.1.1 - A REHEARSAL THAT PASSED SAYS SO IN A ROW (ChatGPT's review of 1596cfe6, P1-2: an interrupted second pass left the two rows of
  a whole rehearsal, and nothing that told them from one). When both second passes have found their first one's record, and
  only then, one row goes to selection_arms_rehearsal_passes: the formation, the repository, this workflow run, its attempt and
  the commit, and of each of the two records its id and its text's digest; the clock is read anew for it. The row is read
  back whole, its load job's id and end go to the rehearsal's commit rows, and the clock, that end and the end of the
  read-back must all lie before the entry open. The two records are those that the second passes confirmed, by id and digest, and
  the last reading must hold each of them once and unchanged. Only then does the rehearsal say that it passed. A run that does not know its own repository, run, attempt
  and commit records no pass, and has not passed. The record of a week, its verdict and the real tables are as they were.
1.1.2 - AND THAT ITS PASS HELD, IN ANOTHER (ChatGPT's review of ebb87771, P1-2: the pass and its commit are there before the last check of
  them, so a rehearsal that stopped at that check had left both). When everything that keep_pass() asks has held, and as the last thing
  that a rehearsal writes, one row goes to selection_arms_rehearsal_completions: the pass by id and digest, and its commit row
  word for word - the job, that job's end, the clock of the read-back. It too must be loaded before the entry open, and it is read back whole.
  Without it the rehearsal has not passed.
1.2.0 - THE PAGE'S OWN LABELS IN A WEEK ON MARKET HOLD (2 Jan 2027; ChatGPT's rulings on messages 205, 206, 208 and 209: a strengthened option B).
  The scheduled runs of 1 and 2 Jan stopped on the open week of 31 Dec: "the rule does not give the page's own labels". The
  engine's market-hold tier had taken the buy label from every row that still had it, and the registry's rule leaves that gate
  out (live_rule.not_applied), so the two sets could not be equal. The registry is a frozen parent of the operating registry
  and is not edited. A reviewed text of its own, config/selection_arms_clarification_v1.json, pinned to the registry by digest
  and pinned here by its own, says how the check is read in such a week, and this script enforces it:
  row by row    every row of an eligible name, on every selected page. A reason that speaks of a market hold, in whatever
                letters and however short, must prove it: the held row's status, recommendation and final action, a kind of
                asset of which the engine's market tier is asked, the engine's own sentence from its first character to its
                last (the US market, one of its four states, the day, and that state's own figures or none, such figures
                as the engine's rule for the state can give, alone and together), and a day that it can be as of - a
                session, from the one before the formation to the last whose close, at that day's own hour by the
                calendar, was not after that page's capture. On a proven row the rule must say what the engine's later
                checks would have said: its selection tier, where the engine asks it of that kind of asset and industry,
                and its cap on a score that did not settle. Where the archive cannot say, there is no record.
                Any other row that the ledger would count is a labelled row exactly when the rule labels it.
  page by page  the ledger holds a name as labelled by a page exactly when the name's rows there are eligible, agree and are
                all labelled rows (the ledger's own word for which page gave the label is kept and held against them). A
                label or a hold on one page excuses nothing on another.
  name by name  I, the names that the paper ledger holds as labelled; R, the rule's names, as the books use them; H, the
                eligible names every row of which is proven on hold. I must lie within R, and R within I and H together.
                Without a held row all of this is the registry's own check: on every capture the rule's labels are the page's.
  the label     today's label, its book and the count of labelled names that are left out are the page's own labels: in a
                held week the reference is empty, whatever the arms hold. The arms are made by the rule, as registered.
  the record    names the clarification (id, version, digest), and carries the digest of every row whole - its figures and,
                bound to them, what it says of its own label (label_rows_sha256: a reason that changes while every count
                stays the same moves it, and so do one copy's words given to another) - and the counts (label_check). A
                verdict asks for every key of either side again but the scripts' digests; a record without them is not the
                same.
  not changed   the registry, the arms, their weights, gates and ranking, the common pool, the costs, the 52 weeks and the
                decision; the tables; the past weeks' reading and its fixed digests; what the log says.

GATE
  TFB_SELECTION_ARMS=off stops it. --counts reads the lists and no return. The log and the file hold counts, sector names
  and means only (no symbol, no digest of a list). TFB_SELECTION_ARMS_WRITE is the owner's: on records, rehearse rehearses.
"""
from __future__ import annotations

import argparse
import datetime as _dt
import functools
import hashlib
import json
import os
import random
import re
import statistics
import sys
import uuid
from fractions import Fraction
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

__version__ = "1.2.0"

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(Path(__file__).resolve().parent))

import paper_recommendations as pr  # noqa: E402  same folder: the weekly captures, the eligible names and their returns
import score_v6_shadow as v6  # noqa: E402  the peer rules and the percentile, frozen

REGISTRY = ROOT / "config" / "selection_arms_v1.json"
REGISTRY_SHA256 = "941c1a1374aa0dff026ae1d210b4497f9904fe8e5afb8c2e5e39eded9ce09708"      # 1.2.0: 1.1.0, approved before any return, and what a forward reading must hold
# 1.2.0 of this script: how the rule is held against the page's own labels in a week on market hold. A reviewed text of its own, pinned
# to the registry above, which is a frozen parent of the operating registry and is not edited (ChatGPT's ruling on message 205)
CLARIFICATION = ROOT / "config" / "selection_arms_clarification_v1.json"
CLARIFICATION_SHA256 = "7610d108b3a95371d88d255d0df56c5e5dac4a5f1e5963b7e575e0055f3fd340"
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
PROOFS = ("completion_changed", "completion_contradicted")           # and, for a recorded week, the proof that a page was loaded
LOST = ("capture_changed", "capture_missing", "capture_rewritten", "membership_changed")          # the paper ledger's flags
TABLES = ("selection_arms_weeks", "selection_arms_commits", "selection_arms_verdicts")
REHEARSAL = ("selection_arms_rehearsal_weeks", "selection_arms_rehearsal_commits", "selection_arms_rehearsal_verdicts")
SOURCES = (("v6_capture_attempts", "v6_capture_names"), ("selection_arms_captures", "selection_arms_capture_names"))      # whose reading of the inputs
LIMITED = ("selection_arms_rehearsal_captures", "selection_arms_rehearsal_capture_names")        # a rehearsal's weekly reading: few names, never a record's
PASSES = "selection_arms_rehearsal_passes"        # 1.1.1: one row for a rehearsal whose two second passes both found their first one's record
COMPLETIONS = "selection_arms_rehearsal_completions"      # 1.1.2: one row for a pass that held every check of it
RUN_OF = (("repository", "GITHUB_REPOSITORY"), ("run_id", "GITHUB_RUN_ID"), ("run_attempt", "GITHUB_RUN_ATTEMPT"), ("code_commit", "GITHUB_SHA"))
MODES = {"dry_run": "dry_run", "seal_result": "seal", "weekly": "weekly"}                          # the row's word for a reading, and its manifest's
AWAITED = "a page was loaded minutes ago and its completion row is not there yet"
SKEW = _dt.timedelta(minutes=5)                   # how far the runner's clock and BigQuery's may be apart
CODE = ("selection_arms.py", "score_v6_shadow.py", "paper_recommendations.py")                   # what makes the lists; their digests are in the record
ISSUERS_LEAST = 1000                               # different issuers with both quality inputs, or the week has no reading (registry 1.2.0)
LISTED_LEAST = 3000                                # score v6's own floor for the list of names
BEFORE_OPEN = _dt.timedelta(hours=2)              # a reading of the inputs counts when it ended before 07:30 New York
WELL_PRICED = 0.5            # the weeks with a return for at least half of the eligible names are also read alone (a sensitivity)
FIELDS = ("overall_score", "overall_penalty_factor", "quality_score", "value_score", "momentum_score", "growth_score", "opportunity_score",
          "risk_score", "confidence_score", "expected_roi_3m_pct", "target_upside_pct", "debt_to_equity", "free_cash_flow_ttm", "high_52w",
          "low_52w", "operating_margin_pct", "profit_margin_pct", "revenue_ttm", "pb", "market_cap", "current_price", "avg_volume_30d",
          "volatility_90d_pct", "max_drawdown_1y_pct")
# 1.2.0: what a row says of its own label. In no digest of the figures above (the past weeks' are fixed), and in one of its own
LABEL_FIELDS = ("investability_status", "recommendation", "final_action", "block_reason", "warnings")
TAKEN_OUT_BY = ("no_analyst_price", "upside_under", "risk_at_or_over", "score_unresolved")      # the checks that the engine makes after its market tier
MATCHED = ("B0", "B1", "B2", "B3")
CONTRASTS = (("B3 - B0", {"B3": 1, "B0": -1}), ("B1 - B0", {"B1": 1, "B0": -1}), ("B2 - B0", {"B2": 1, "B0": -1}),
             ("B3 - B1 - B2 + B0", {"B3": 1, "B1": -1, "B2": -1, "B0": 1}))
AT_THE_FORMATION = (("risk", "risk_score"), ("volatility", "volatility_90d_pct"), ("drawdown", "max_drawdown_1y_pct"))
Name = Dict[str, Any]


class Stop(RuntimeError):
    pass


class Contradiction(Stop):
    """The stored evidence of a week says two things, or cannot be read. It stops a look for a record; in a verdict it loses
    the week for good."""


def readable(what: str) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """For what is read out of stored evidence: a text that is no record, or a field that is not there, contradicts it. A
    question that fails is asked elsewhere, and raises as it is."""
    def wrap(f: Callable[..., Any]) -> Callable[..., Any]:
        @functools.wraps(f)
        def inner(*a: Any, **k: Any) -> Any:
            try:
                return f(*a, **k)
            except (KeyError, IndexError, TypeError, ValueError, AttributeError, OverflowError):
                raise Contradiction(what + " that cannot be read") from None
        return inner
    return wrap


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


def peer_percentiles(names: Dict[str, Name], inputs: Dict[str, Tuple[Optional[float], Optional[float]]], proto: Dict[str, Any],
                     kept: Optional[Dict[str, Any]] = None) -> Dict[str, Fraction]:
    """symbol -> the mean of its two percentiles among its peers, exactly: two means that are equal stay equal. One class an issuer is ranked (the higher dollar
    volume); another class of it takes the same place. Score v6 forms the groups, input by input, before both are required."""
    lead: Dict[str, str] = {}
    for s in sorted(names, key=lambda s: (-names[s]["dollars"], s)):
        lead.setdefault(names[s]["issuer"], s)
    alone = lambda s, key: names[s][key] if names[s][key] != "none" else "none " + s  # noqa: E731   an unknown one is no group
    ranked = {s: {"bank": names[s]["bank"], "industry": alone(s, "industry"), "sector": alone(s, "sector"), "peer": {},
                  "inputs": {**dict.fromkeys(v6.INPUTS), "Q1": inputs[s][0], "Q2": inputs[s][1]}} for s in lead.values()}
    groups = v6.assign_peers(ranked, proto)
    if kept is not None:                                                         # what the ranking rests on, for the week's record
        kept.update({key: {g: sorted(m) for g, m in groups[key].items()} for key in ("Q1", "Q2")})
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
              proto: Dict[str, Any], numbered_only: bool = False, told: Optional[Iterable[str]] = None) -> Dict[str, Any]:
    """The books of one week: matched, with the floor, and today's label; and who was left out, by reason. numbered_only
    (the forward weeks): a name without an issuer number is neither ranked nor drawn. told (1.2.0, the forward weeks): the
    names that the page itself labelled, as the paper ledger holds them. Today's label, its book and the count of the
    labelled names that are left out are then of those names and of no other: in a week on market hold the rule gives names
    that the page did not label, and a book of them would be a reference that was never issued. The arms are made by the
    rule, as registered, with or without it."""
    rule, most = reg["live_rule"], reg["books"]["names_most"]
    page = None if told is None else {str(s).upper() for s in told}
    mine = (lambda s, n: has_label(n, rule)) if page is None else (lambda s, n: s in page)  # noqa: E731
    out: Dict[str, Any] = {"eligible": len(names), "left_out": {}, "peers": {}}
    known = {s: n for s, n in names.items() if not n["conflict"] and (n["numbered"] or not numbered_only)}
    place = peer_percentiles(known, {s: inputs.get(s, (None, None)) for s in known}, proto, out["peers"])
    pool: Dict[str, Name] = {}
    adds: Dict[str, float] = {}
    for s, n in names.items():
        r = rebuilt(n, reg["score"]["weights"])
        why = "rows_disagree" if n["conflict"] else "issuer_unverified" if s not in known else "no_score" if n["overall_score"] is None else "no_quality_mark" if n["quality_score"] is None else "no_penalty" if r is None else \
            "score_not_rebuilt" if round(abs(r[0] - n["overall_score"]), 6) > reg["score"]["tolerance"] else "no_sector" if n["sector"] == "none" else \
            "no_peer_mark" if s not in place else ""
        if why:
            out["left_out"][why] = out["left_out"].get(why, 0) + 1
            if mine(s, n):
                out["left_out"]["labelled_today"] = out["left_out"].get("labelled_today", 0) + 1
            continue
        pool[s], adds[s] = n, r[1]
    labels = sorted(s for s, n in names.items() if mine(s, n))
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
    marks need and, since 1.2.0, what each row says of its own label (LABEL_FIELDS and the analyst target). A capture that
    is in the archive under two days is read once, from the later."""
    if not spans or not all(re.fullmatch(r"\d{4}-\d{2}-\d{2}", f) and pg in pr.PAGES and re.fullmatch(r"[0-9T:.\-]+Z", t) for f, pg, t in spans):
        raise Stop("no formation, or a malformed one")
    at = ",\n    ".join(f"STRUCT(DATE '{f}' AS formation, '{pg}' AS page, TIMESTAMP '{t}' AS captured_at)" for f, pg, t in spans)
    first = min(t for _f, _p, t in spans)[:10]
    return f"""WITH f AS (SELECT * FROM UNNEST([
    {at}]))
SELECT CAST(f.formation AS STRING) AS formation, v.source_page, v.symbol, UPPER(CAST(v.asset_class AS STRING)) AS asset_class, v.sector, v.industry,
  {', '.join('v.' + k for k in FIELDS)},
  {', '.join(f'CAST(v.{k} AS STRING) AS {k}' for k in LABEL_FIELDS)}, v.target_price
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


def issuer_number(v: Any) -> Optional[str]:
    """An issuer's number as the SEC gives them, in score v6's one form: digits alone, above zero, ten at most; else none."""
    key = v6.issuer_key(v)
    return key if key is not None and re.fullmatch(r"[1-9][0-9]{0,9}", key) else None


def issuer_map(rows: Sequence[Dict[str, Any]], strict: bool = False) -> Tuple[Dict[str, str], str]:
    """(symbol -> its issuer number in score v6's one form, the map's digest). A name with two numbers stops. strict (the
    forward weeks): what is no number is none, and its name stands without one."""
    form = issuer_number if strict else v6.issuer_key
    found = {(str(r["symbol"]).upper(), form(r["issuer_number"])) for r in rows}
    out = {s: n for s, n in found if n is not None}
    if len(out) != sum(n is not None for _s, n in found):
        raise Contradiction("a name with two issuer numbers")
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


def same_labels(names: Dict[str, Name], reg: Dict[str, Any], told: Sequence[Sequence[str]]) -> bool:
    """Whether the rule gives the page's own labels, name by name."""
    return {s for s, n in names.items() if has_label(n, reg["live_rule"])} == {s for s, _pages in told}


# --------------------------------------------------------------------- the page's own labels in a week on market hold (1.2.0)
def clarification(path: Path = CLARIFICATION) -> Dict[str, Any]:
    """The reviewed clarification of the label check: the approved text, and of the registry that is pinned here."""
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != CLARIFICATION_SHA256:
        raise Stop("the clarification of the label check is not the approved one")
    doc: Dict[str, Any] = json.loads(raw.decode("utf-8"))
    if doc["pins"]["selection_registry"]["sha256"] != REGISTRY_SHA256:
        raise Stop("the clarification is of another registry")
    if v6.digest(doc["terms"]) != doc["digest"]["terms_sha256"]:
        raise Stop("the clarification's terms are not the ones that it names")
    return doc


def label_rows_digest(rows: Sequence[Dict[str, Any]], captures: Dict[str, Dict[str, Any]]) -> Dict[str, str]:
    """formation -> one digest of every archived row whole: under its page, that page's capture and its symbol, the figures
    that the rule and the marks use and, bound to them in the same line, what the row says of its own label - its status,
    recommendation, final action, reason and warnings word for word, and its analyst target. Every row is in it, eligible or
    not, as often as it is there, whatever their order. A reason that changes while every count stays the same moves it, and
    so do the words of one copy of a name given to another; rows_digest() holds none of these words."""
    out: Dict[str, List[bytes]] = {}
    for r in rows:
        pg = str(r["source_page"])
        told = [pg, (captures.get(pg) or {}).get("captured_at"), str(r["symbol"]).upper(), r.get("asset_class"), str(r.get("sector") or "none"), str(r.get("industry") or "none")]
        out.setdefault(str(r["formation"])[:10], []).append(v6.canonical(
            told + [pr._num(r.get(k)) for k in FIELDS] + [None if r.get(k) is None else str(r.get(k)) for k in LABEL_FIELDS] + [pr._num(r.get("target_price"))]))
    return {f: hashlib.sha256(b"\n".join(sorted(v))).hexdigest() for f, v in out.items()}


def hold_days(f: str, captured_at: Any) -> List[str]:
    """The days that a market hold on a page's capture may be as of: a session, from the one before the formation (the
    engine's reading of a market may be one close behind) to the last session whose close, by the exchange calendar's own
    hour for that day, was not after the capture. A capture of the entry's own morning cannot know that day's close; one
    taken an hour after a half day's early close can."""
    when = pr._ts(captured_at)
    cal, _complete, sessions, _exits = pr._calendar(when)
    before = [d for d in sessions if d < f]
    return [d for d in sessions if (before[-1] if before else f) <= d <= when.date().isoformat() and cal.close_at(d) <= when]


def hold_sentences(terms: Dict[str, Any]) -> List[Tuple["re.Pattern[str]", List[Dict[str, Any]]]]:
    """The engine's sentence for a hold of the US market, as (pattern, its figures) for every way a state can be written:
    the first words, the market, the state, the day (the pattern's first group) and either nothing more or, in one pair of
    round brackets, one of the ways that the terms list for the state - its parts in their order, with a comma and a space
    between two. Each figure is a further group, and comes with what that way asks of it."""
    words = terms["hold"]["reason"]
    whole = r"(?:0|[1-9]\d*)\.\d"                                   # as "%.1f" writes a number: no zero before its whole part
    number = {"reading": re.escape(words["reading"]), "signed": "([+-]" + whole + ")", "plain": "(" + whole + ")"}
    part = lambda text: re.sub(r"\\\{(\w+)\\\}", lambda m: number[m.group(1)], re.escape(text))  # noqa: E731
    out = []
    for state, ways in words["states"].items():
        head = re.escape(words["starts"] + words["market"] + " " + state + words["then"]) + r"(\d{4}-\d{2}-\d{2})"
        out.append((re.compile(head), []))                          # without a figure
        out.extend((re.compile(head + r" \(" + ", ".join(part(x["text"]) for x in way) + r"\)"), list(way)) for way in ways)
    return out


def figures_fit(figures: Sequence[Dict[str, Any]], shown: Sequence[float]) -> bool:
    """Whether the figures of one sentence are such as the engine's rule can give in that state: each within its own bounds,
    and a figure that is tied to another (the fall from the 250-close high beside the fall over 5 closes) not under that
    other's fall."""
    return len(figures) == len(shown) and all(
        x.get("at_least", v) <= v <= x.get("at_most", v) and ("at_least_the_fall_of_part" not in x or v >= -shown[x["at_least_the_fall_of_part"]])
        for x, v in zip(figures, shown))


def hold_of(row: Dict[str, Any], terms: Dict[str, Any], days: Sequence[str]) -> Optional[bool]:
    """What a row says of a market hold. None: nothing. True: it is proven to be on one - the status, the recommendation and
    the final action of a held row, a kind of asset of which the engine's market tier is asked, the engine's own sentence
    for a hold of the US market from its first character to its last, figures that the engine's own rule for that state
    can give, alone and together (as they are shown, to one place), and a day that it can be as of. False: its reason
    speaks of a market hold, in whatever letters and however short, and does not prove it."""
    h = terms["hold"]
    reason = row.get("block_reason")
    if not isinstance(reason, str) or h["reason"]["speaks_of_a_hold"] not in reason.lower():
        return None
    held = all(str(row.get(k) or "").upper() == h[k] for k in ("investability_status", "recommendation", "final_action"))
    asked = not any(word in str(row.get("asset_class") or "").lower() for word in h["not_for_asset_classes"])
    for pattern, figures in hold_sentences(terms):
        said = pattern.fullmatch(reason)
        if said:
            return bool(held and asked and figures_fit(figures, [float(x) for x in said.groups()[1:]]) and said.group(1) in days)
    return False


def after_the_hold(row: Dict[str, Any], n: Name, rule: Dict[str, Any], terms: Dict[str, Any]) -> Tuple[Optional[bool], List[str]]:
    """(whether the checks that the engine makes after its market tier would have left the row its buy label; why not). The
    selection tier as the engine computes it - not asked of a fund or of any other kind of asset or industry that the
    engine leaves out of it, the analyst target over the price to four places, the risk score - and, by itself, the cap on
    a score that did not settle. The lines are the registered rule's own. None: the archive cannot say."""
    a = terms["after_the_hold"]
    sel, why, unknown = a["selection"], [], False
    kind = str(row.get("asset_class") or "").lower()               # as the engine's _selection_applies(): the kind of asset, and the fund industries
    if not any(word in kind for word in sel["not_for_asset_classes"]) and str(row.get("industry") or "").strip().lower() not in sel["not_for_industries"]:
        target, price, risk = pr._num(row.get("target_price")), n["current_price"], n["risk_score"]
        if target is None or target <= 0 or price is None or price <= 0:
            why.append("no_analyst_price")
        else:
            up = round((target / price - 1.0) * 100.0, sel["places"])
            if n["target_upside_pct"] is None or abs(up - n["target_upside_pct"]) > sel["agreement"]:
                unknown = True                                     # the archive gives two figures for one thing
            elif up < rule["upside_least_pct"]:
                why.append("upside_under")
        if risk is None:
            unknown = True                                         # whether the engine asks for a risk score is not in the archive
        elif risk >= rule["risk_under"]:
            why.append("risk_at_or_over")
    if any(part.strip().startswith(a["score_unresolved"]["warning_starts"]) for part in str(row.get("warnings") or "").split(";")):
        why.append("score_unresolved")
    return (False if why else None if unknown else True), why


def label_check(names: Dict[str, Name], rows: Sequence[Dict[str, Any]], rule: Dict[str, Any], told: Sequence[Sequence[str]], terms: Dict[str, Any],
                f: str, captures: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    """Whether the rule gives the page's own labels, row by row, page by page and name by name, in a week that may be on
    market hold: the counts, or a Contradiction. told: the paper ledger's labelled names, each with the pages that gave it
    the label.
    Row by row (every row of an eligible name, on every selected page): a reason that speaks of a market hold must prove it.
      On a proven row the rule must say what the engine's later checks would have said - the market tier takes the label
      before the selection tier and before the cap on unsettled scores, so a held row that the rule leaves out needs one of
      them to take it out, and a held row that the rule labels must pass them all; where the archive cannot say, it stops.
      Any other row that the ledger would count (a share, priced, liquid) is a labelled row exactly when the rule labels it.
    Page by page (a name's rows on one page): the ledger holds the name as labelled by that page exactly when those rows are
      eligible, agree and are all labelled rows. A label or a hold on one page excuses nothing on another.
    Name by name: I, the ledger's labelled names; R, the rule's names (has_label(), as the books use it); H, the names every
      row of which, on every page, is proven on hold. I must lie within R, R within I and H together, and no name in both.
    Without a held row all of this is the check that the registry asks for: on every capture, the rule's labels are the page's."""
    wrong = "the rule does not give the page's own labels: the live rule has changed, or a row was read wrong"
    days = {pg: hold_days(f, v["captured_at"]) for pg, v in captures.items()}
    given: Dict[str, set] = {}
    for s, its_pages in told:
        given.setdefault(str(s).upper(), set()).update(x for x in str(its_pages).split(",") if x)
    if any(not v <= set(captures) for v in given.values()):
        raise Contradiction(wrong + " (a label from a page that is not of the week's captures)")
    seen: Dict[Tuple[str, str], List[Tuple[Any, ...]]] = {}        # (name, page) -> its rows there: (kind, price, volume, counted, labelled row, on hold)
    taken = dict.fromkeys(TAKEN_OUT_BY, 0)
    for r in rows:
        s, pg = str(r["symbol"]).upper(), str(r["source_page"])
        if str(r["formation"])[:10] != f or s not in names:
            continue
        proof = hold_of(r, terms, days.get(pg, ()))
        if proof is False:
            raise Contradiction("a row speaks of a market hold that it does not prove")
        n: Name = {k: pr._num(r.get(k)) for k in FIELDS}
        kind, price, volume = r.get("asset_class"), n["current_price"], n["avg_volume_30d"]
        counted = kind == "EQUITY" and (price or 0.0) > 0 and (volume or 0.0) * (price or 0.0) >= pr.LIQUIDITY_USD      # a row that the ledger would count
        invest, by_rule = str(r.get("investability_status") or "").upper() == "INVESTABLE", labelled(n, rule)
        if proof:
            stays, why = after_the_hold(r, n, rule, terms)
            if stays is None:
                raise Contradiction("the archive cannot say whether a row on market hold would have kept its label")
            if stays != by_rule:
                raise Contradiction(wrong + (" (a row on market hold that the rule leaves out and no later check would have)" if stays else
                                             " (a row on market hold that the rule labels and a later check would not have)"))
            for k in why:
                taken[k] += 1
        elif counted and invest != by_rule:
            raise Contradiction(wrong + (" (a labelled row that the rule does not label)" if invest else
                                         " (a row by the rule that its own page neither labels nor holds for the market)"))
        seen.setdefault((s, pg), []).append((kind, price, volume, counted, invest, bool(proof)))
    for (s, pg), got in seen.items():
        whole = all(x[3] for x in got) and len({x[:3] for x in got}) == 1       # eligible, and no copy disagrees on what makes it so
        labels_it, all_labelled = pg in given.get(s, ()), all(x[4] for x in got)
        if labels_it and not whole:
            raise Contradiction(wrong + " (a label on rows that are not eligible, or that disagree)")
        if labels_it and not all_labelled:
            raise Contradiction(wrong + " (a label that the rows of its own page do not carry)")
        if whole and all_labelled and not labels_it:
            raise Contradiction(wrong + " (labelled rows that the ledger does not hold as labelled)")
    if any((s, pg) not in seen for s, v in given.items() for pg in v):
        raise Contradiction(wrong + " (a label without a row of its own page)")
    page, ruled = set(given), {s for s, n in names.items() if has_label(n, rule)}
    said: Dict[str, List[bool]] = {}
    for (s, _pg), got in seen.items():
        said.setdefault(s, []).extend(x[5] for x in got)
    held = {s for s, v in said.items() if all(v)}
    if page & held:
        raise Contradiction(wrong + " (a name both labelled and on market hold)")
    if not page <= ruled:
        raise Contradiction(wrong + " (a labelled name that the rule does not give)")
    if not ruled <= page | held:
        raise Contradiction(wrong + " (a name by the rule that the page neither labels nor holds for the market)")
    return {"labelled": len(page), "by_the_rule": len(ruled), "on_hold": len(held), "rows_on_hold": sum(x for v in said.values() for x in v),
            "partly_on_hold": sum(any(v) and not all(v) for v in said.values()), "by_the_rule_not_labelled": len(ruled - page),
            "on_hold_outside_the_rule": len(held - ruled), "taken_out_by": taken}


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
        if f >= reg["live_rule"]["in_force_since"] and not same_labels(names, reg, x["names"]):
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


# --------------------------------------------------------------------- the recorder
_S, _T = "STRING", "TIMESTAMP"
_RAN = [("script_version", _S, "REQUIRED", "selection_arms"), ("code_commit", _S, "NULLABLE", "GITHUB_SHA"), ("run_id", _S, "NULLABLE", "GITHUB_RUN_ID")]
_AS = lambda fields: [{"name": n, "type": t, "mode": m, "description": d} for n, t, m, d in fields]  # noqa: E731
SCHEMA_WEEKS = _AS([
    ("run", _S, "REQUIRED", "sa-<UTC time>-<random>: the run that wrote the row"),
    ("formation", "DATE", "REQUIRED", "the week's formation close; the table's partition"),
    ("entry", "DATE", "REQUIRED", "the session at whose open the lists are bought"),
    ("made_at", _T, "REQUIRED", "the runner's clock right before the load"),
    ("payload", _S, "REQUIRED", "PRIVATE: the week's record, one canonical JSON text"),
    ("payload_sha256", _S, "REQUIRED", "its SHA-256"),
    ("registry_sha256", _S, "REQUIRED", "the approved registry"), *_RAN])
SCHEMA_VERDICTS = _AS([
    ("run", _S, "REQUIRED", "sa-<UTC time>-<random>: the run that wrote the row"),
    ("formation", "DATE", "REQUIRED", "the week; the table's partition"),
    ("verdict", _S, "REQUIRED", "kept, or lost; one lost row loses the week for good"),
    ("reason", _S, "REQUIRED", "why it is lost; 'the same' when it is kept"),
    ("made_at", _T, "REQUIRED", "the runner's clock right before the load"),
    ("record_run", _S, "NULLABLE", "the row of selection_arms_weeks that was held against the paper ledger"),
    ("payload_sha256", _S, "NULLABLE", "its text's SHA-256"), *_RAN])
SCHEMA_COMMITS = _AS([
    ("run", _S, "REQUIRED", "the row of selection_arms_weeks that was loaded and read back whole"),
    ("formation", "DATE", "REQUIRED", "its week; the table's partition"),
    ("made_at", _T, "REQUIRED", "the runner's clock after the read-back"),
    ("payload_sha256", _S, "REQUIRED", "the row's own digest"),
    ("job_id", _S, "REQUIRED", "BigQuery's load job that wrote the row"),
    ("ended_at", _T, "REQUIRED", "when that job ended, by BigQuery's own word"), *_RAN])
SCHEMA_PASSES = _AS([
    ("run", _S, "REQUIRED", "sa-<UTC time>-<random>: the pass's own id; its load job is in selection_arms_rehearsal_commits under it"),
    ("formation", "DATE", "REQUIRED", "the rehearsed week; the table's partition"),
    ("made_at", _T, "REQUIRED", "the runner's clock, read anew after the second pass of the second reading"),
    ("weekly_run", _S, "REQUIRED", "the row of selection_arms_rehearsal_weeks that the weekly reading's first pass wrote and its second found"),
    ("weekly_sha256", _S, "REQUIRED", "that row's payload_sha256"),
    ("v6_run", _S, "REQUIRED", "the same for score v6's reading"),
    ("v6_sha256", _S, "REQUIRED", "that row's payload_sha256"),
    ("repository", _S, "REQUIRED", "GITHUB_REPOSITORY"),
    ("run_attempt", _S, "REQUIRED", "GITHUB_RUN_ATTEMPT: the attempt of run_id that rehearsed"),
    ("payload_sha256", _S, "REQUIRED", "the SHA-256 of pass_text() of all the above but run and made_at, with run_id and code_commit"), *_RAN])
SPEC_PASSES = (SCHEMA_PASSES, "formation", [], "Selection arms: a rehearsal in which both readings were recorded and found again by their second pass "
               "(--rehearse); append-only; nothing of a real week")
SCHEMA_COMPLETIONS = _AS([
    ("run", _S, "REQUIRED", "sa-<UTC time>-<random>: the row's own id"),
    ("formation", "DATE", "REQUIRED", "the rehearsed week; the table's partition"),
    ("made_at", _T, "REQUIRED", "the runner's clock, read anew after the last check of the pass"),
    ("pass_run", _S, "REQUIRED", "the row of selection_arms_rehearsal_passes that held"),
    ("pass_sha256", _S, "REQUIRED", "that row's payload_sha256"),
    ("pass_job_id", _S, "REQUIRED", "BigQuery's load job of the pass, as its own answer and the commit row name it"),
    ("pass_ended_at", _T, "REQUIRED", "when that job ended, likewise"),
    ("pass_read_at", _T, "REQUIRED", "the runner's clock after the pass was read back: the commit row's made_at"),
    ("payload_sha256", _S, "REQUIRED", "the SHA-256 of completion_text() of the above but run and made_at, with run_id and code_commit"), *_RAN])
SPEC_COMPLETIONS = (SCHEMA_COMPLETIONS, "formation", [], "Selection arms: a rehearsal's pass that held every check of it, with its commit row's words "
                    "(--rehearse); append-only; nothing of a real week")
SPECS = ((SCHEMA_WEEKS, "formation", [], "Selection arms: each week's lists as they stood before its entry open (selection_arms.py --record); "
          "append-only; the payload is private"),
         (SCHEMA_COMMITS, "formation", [], "Selection arms: the load job of each recorded week and when it ended; append-only"),
         (SCHEMA_VERDICTS, "formation", [], "Selection arms: whether a recorded week came out the same as the paper ledger's (--reconcile); append-only"))


class Weeks(pr.Tables):
    """The archive, and the three tables that this script appends to. rehearsal: the rehearsal tables, the paper ledger's
    rehearsal beside them, and nothing may name a real one."""

    def __init__(self, session: Any, project: str, dataset: str, location: str, rehearsal: bool) -> None:
        super().__init__(session, project, dataset, location)
        self.rehearsal, self.names = rehearsal, pr.REHEARSAL if rehearsal else pr.LIVE
        self.tables = REHEARSAL if rehearsal else TABLES
        self.weeks, self.commits, self.verdicts = self.tables
        self.run: Optional[str] = None                             # the row that the last look wrote or found
        self.sha: Optional[str] = None                             # and its text's digest, as that look made it (1.1.1)
        self._inputs: Dict[str, Any] = {}

    def query(self, sql: str) -> List[Dict[str, Any]]:
        if self.rehearsal and re.search(rf"(?<![A-Za-z0-9_])({'|'.join((*TABLES, *SOURCES[1], *pr.LIVE))})(?![A-Za-z0-9_])", sql):
            raise Stop("the rehearsal reached a real table")
        return super().query(sql)

    def sources(self) -> List[Tuple[str, str]]:
        """The tables that hold a reading of the quality inputs and exist; a rehearsal reads score v6's alone."""
        return [x for x in (SOURCES[:1] if self.rehearsal else SOURCES) if self.present(x[0])]

    def forget(self) -> None:
        self._inputs.clear()

    def inputs(self, reading: Dict[str, Any], proto: Dict[str, Any], formation_: str) -> Tuple[Any, Any, Any]:
        """What forward_inputs() makes of the reading's stored records, which must be those of its manifest; read once a look."""
        if reading["capture_id"] not in self._inputs:
            rows = self.query(sql_records(self.project, self.dataset, reading["table"], reading["capture_id"]))
            inputs, banks, numbers, digest = forward_inputs(rows, proto, formation_, reading["capture_id"])
            if digest != reading["records_sha256"]:
                raise Contradiction("the records of a reading are not those of its manifest")
            self._inputs[reading["capture_id"]] = (inputs, banks, numbers)
        return self._inputs[reading["capture_id"]]

    def reading(self, formation_: str, before: _dt.datetime, proto: Dict[str, Any], only: Sequence[Tuple[str, str]] = ()) -> Optional[Dict[str, Any]]:
        """The week's reading of the inputs as the tables have it now: the first one that qualifies, of either source. One
        with both inputs for fewer than 1,000 different issuers is none (registry 1.2.0): the provider did not answer. A
        rehearsal's few names must give one at least."""
        import portfolio_evidence as pe
        there = [x for x in only if self.present(x[0])] or ([] if only else self.sources())
        rows = self.query(sql_readings(self.project, self.dataset, there, formation_, pr._iso(before))) if there else []
        closed = pe.Calendar.from_config(pe.load_config()[0]).close_at(formation_)
        for r in rows:
            if whole(r, formation_, proto, closed):
                got = kept(r)
                inputs, _banks, numbers = self.inputs(got, proto, formation_)
                if issuers_read((*inputs.get(n["symbol"], (None, None)), n["issuer_number"]) for n in numbers) >= (1 if got["table"] == LIMITED[1] else ISSUERS_LEAST):
                    return got
        return None

    def rows(self, table: str, formation_: str) -> List[Dict[str, Any]]:
        return self.query(f"SELECT * FROM `{self.project}.{self.dataset}.{table}` WHERE formation = DATE '{pr._day(formation_)}'") if self.present(table) else []

    def changed(self, formation_: str) -> Optional[_dt.datetime]:
        """BigQuery's own word on when the week's rows were last touched."""
        got = self.query("SELECT FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', last_modified_time, 'UTC') AS changed_at "
                         f"FROM `{self.project}.{self.dataset}.INFORMATION_SCHEMA.PARTITIONS` "
                         f"WHERE table_name = '{self.weeks}' AND partition_id = '{str(pr._day(formation_)).replace('-', '')}'")
        return pr._ts(got[0]["changed_at"]) if len(got) == 1 and got[0].get("changed_at") else None

    def append(self, table: str, row: Dict[str, Any]) -> Dict[str, Any]:
        """One row, by one load job; that job's id and end are handed back."""
        import archive_symbol_deep as asd
        spec, receipt = {PASSES: SPEC_PASSES, COMPLETIONS: SPEC_COMPLETIONS}.get(table) or SPECS[self.tables.index(table)], {}
        asd.ensure_table(self.session, self.project, self.dataset, table, spec=spec)
        if asd.load(self.session, self.project, self.dataset, self.location, table, None, [row], row["run_id"] or "", schema=spec[0],
                    disposition="WRITE_APPEND", receipt=receipt) != 1:
            raise Stop("the week's row was not loaded")
        return receipt


def sql_readings(p: str, d: str, sources: Sequence[Tuple[str, str]], formation_: str, before: str) -> str:
    """The complete readings of the quality inputs at the formation's close that ended before `before` (ISO, UTC), the first
    one first."""
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", formation_) or not re.fullmatch(r"[0-9T:.\-]+Z", before) or not sources or any(x not in (*SOURCES, LIMITED) for x in sources):
        raise Stop("a malformed day or moment, or no table to read")
    each = "\n  UNION ALL ".join(
        f"SELECT '{names}' AS names_table, mode, capture_id, started_at, finished_at, protocol_sha256, manifest_sha256, manifest FROM `{p}.{d}.{attempts}` WHERE complete "
        f"AND mode IN ({', '.join(repr(m) for m in MODES)}) AND price_date = DATE '{formation_}' AND finished_at < TIMESTAMP '{before}'" for attempts, names in sources)
    return f"""SELECT names_table, mode, capture_id, FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', started_at, 'UTC') AS started_at,
  FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', finished_at, 'UTC') AS finished_at, protocol_sha256, manifest_sha256, manifest
FROM ({each})
ORDER BY finished_at, capture_id"""


@readable("a reading's manifest")
def whole(reading: Dict[str, Any], formation_: str, proto: Dict[str, Any], closed: _dt.datetime) -> bool:
    """Whether its manifest says that every listed name was read at that close and that nothing limited it: score v6's
    collector calls a limited dry run complete. The manifest must carry its own digest and agree with its row on the
    capture, its kind, its start, its end and its protocol, and it began after that close. A rehearsal's weekly reading is limited, and
    must be."""
    text = str(reading.get("manifest") or "")
    if hashlib.sha256(text.encode("utf-8")).hexdigest() != reading["manifest_sha256"]:
        raise Contradiction("a reading's manifest does not carry its own digest")
    m = json.loads(text)
    if m["capture_id"] != reading["capture_id"] or m["mode"] != MODES[str(reading["mode"])] or any(pr._ts(m[k]) != pr._ts(reading[k]) for k in ("started_at", "finished_at")) \
            or pr._ts(m["started_at"]) > pr._ts(m["finished_at"]) or m["protocol"]["sha256"] != reading["protocol_sha256"]:
        raise Contradiction("a reading's row and its manifest do not say the same")
    n, limited = m["counts"], reading["names_table"] == LIMITED[1]
    every = n.get("read") == n.get("listed") and m["reason"] is None if not limited else str(m["reason"]).startswith("limited to ")
    return bool(m["complete"] is True and every and pr._ts(m["started_at"]) >= closed and m["price_date"] == formation_ and m["protocol"]["sha256"] == proto["_sha256"] and (n.get("listed") or 0) >= LISTED_LEAST)


@readable("a reading's manifest")
def kept(reading: Dict[str, Any]) -> Dict[str, Any]:
    """A reading as a record keeps it."""
    m = json.loads(str(reading["manifest"]))
    return {"table": str(reading["names_table"]), "capture_id": str(reading["capture_id"]), "finished_at": str(reading["finished_at"]),
            "manifest_sha256": str(reading["manifest_sha256"]), "records_sha256": m.get("records_digest") or (m.get("scorer") or {}).get("records_digest")}


def sql_records(p: str, d: str, table: str, capture: str) -> str:
    if table not in [names for _a, names in (*SOURCES, LIMITED)] or not re.fullmatch(r"(v6|sa)-[0-9TZ]+-[0-9a-f]+", capture):
        raise Stop("a malformed capture id")
    return f"SELECT symbol, record FROM `{p}.{d}.{table}` WHERE capture_id = '{capture}' AND record IS NOT NULL"


@readable("a record of a reading")
def forward_inputs(rows: Sequence[Dict[str, Any]], proto: Dict[str, Any], day: str, capture: str
                   ) -> Tuple[Dict[str, Tuple[Optional[float], Optional[float]]], Dict[str, bool], List[Dict[str, Any]], str]:
    """(symbol -> score v6's own two quality inputs, symbol -> whether they are a bank's, the issuer map's rows, the digest
    of the records as score v6's manifest has it, with the capture's id in each)."""
    records = {str(r["symbol"]).upper(): json.loads(str(r["record"])) for r in rows}
    if any(rec.get("id") != s for s, rec in records.items()):              # the digest is of the records alone, not of the names beside them
        raise Contradiction("a record under another name's symbol")
    if len(records) != len(rows):
        raise Contradiction("a capture that holds a name twice")
    inputs, banks = {}, {}
    for s, rec in records.items():
        if (v6.num(rec.get("close")) or 0.0) > 0:
            vals, _why = v6.raw_inputs(rec, proto, day)
            inputs[s], banks[s] = (vals["Q1"], vals["Q2"]), v6.is_bank(rec, proto)
    numbers = [{"symbol": s, "issuer_number": rec.get("issuer_number")} for s, rec in records.items()]
    issuer_map(numbers, strict=True)                                             # two numbers for one name stop here
    return inputs, banks, numbers, v6.records_digest([{**rec, "capture_id": capture} for rec in records.values()])


def pages(week: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    """The pages' captures with the end of their loading, both as the paper ledger has them."""
    return {pg: {k: v.get(k) for k in ("captured_at", "completed_at")} for pg, v in sorted(week["captures"].items())}


def issuers_read(pairs: Iterable[Tuple[Any, Any, Any]]) -> int:
    """How many different issuers, each with its number, have both quality inputs; pairs: (input, input, issuer number)."""
    return len({issuer_number(n) for a, b, n in pairs if a is not None and b is not None} - {None})


def lists_of(io: Weeks, reg: Dict[str, Any], proto: Dict[str, Any], week: Dict[str, Any], reading: Dict[str, Any]) -> Dict[str, Any]:
    """The private record of one week: from the ledger's captures and labels (`week`) and one reading of the inputs. 1.2.0:
    the labels are held against the rule by the clarification's terms (label_check()); today's label and its book are the
    page's own; and the record names the clarification and carries the digest of what every row said of its label."""
    f = week["formation"]
    lab = clarification()
    if lab["effective"]["formation"] != reg["samples"]["confirmation"]["first"]:
        raise Stop("the clarification does not begin with the confirmation's first week")
    inputs, banks, numbers = io.inputs(reading, proto, f)
    issuers, issuers_sha = issuer_map(numbers, strict=True)
    captures = pages(week)
    rows = io.query(sql_rows(io.project, io.dataset, [(f, pg, v["captured_at"]) for pg, v in captures.items()]))
    names = weekly_names(rows, issuers, proto).get(f) or {}
    if not names:
        raise Contradiction("a formation without one eligible name")
    told = [s for s, _pages in week["names"]]                       # the page's own labels, as the paper ledger holds them
    seen = label_check(names, rows, reg["live_rule"], week["names"], lab["terms"], f, captures)
    # a bank here and none there would be ranked among banks by an ordinary company's margin: no input
    inputs = {s: v for s, v in inputs.items() if s in names and banks[s] == names[s]["bank"]}
    b = formation(names, inputs, reg, proto, numbered_only=True, told=told)
    chosen = sorted({s for kind in ("matched", "floor") for v in b[kind].values() for s in v} | set(b["reference"]))
    return {"formation": f, "entry": week["entry"], "captures": captures, "labels_sha256": week.get("digest"), "eligible": pr.eligible_pin(list(names)),
            "clarification": {"id": lab["id"], "version": lab["version"], "sha256": CLARIFICATION_SHA256},
            "label_rows_sha256": label_rows_digest(rows, captures)[f], "label_check": seen,
            "reading": reading, "rows_sha256": rows_digest(rows)[f], "issuers_sha256": issuers_sha,
            "peers_sha256": v6.digest(b["peers"]), "registry_sha256": REGISTRY_SHA256, "protocol_sha256": proto["_sha256"],
            "code": {name: hashlib.sha256((ROOT / "scripts" / name).read_bytes()).hexdigest() for name in CODE},
            "pool": b["pool"], "left_out": b["left_out"], "fill": b["fill"], "risk_share": b["risk_share"], "risk_passed": b["risk_passed"],
            "matched": b["matched"], "floor": b["floor"], "reference": b["reference"],
            "chosen": {s: {"sector": names[s]["sector"], "issuer": names[s]["issuer"], "today": names[s]["overall_score"],
                           "peers": (b.get("scores") or {"peers": {}})["peers"].get(s), "mark": (b.get("marks") or {}).get(s)} for s in chosen}}


def _row(now: _dt.datetime, formation_: str, **more: Any) -> Dict[str, Any]:
    return {"run": "sa-" + now.strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8], "formation": formation_, "made_at": pr._iso(now), **more,
            "script_version": __version__, "code_commit": os.environ.get("GITHUB_SHA") or None, "run_id": os.environ.get("GITHUB_RUN_ID") or None}


def scheduled(reg: Dict[str, Any], exits: Sequence[Tuple[str, Optional[str]]], rehearsal: bool) -> List[Tuple[str, str]]:
    """(formation, entry) of the weeks that are recorded: the confirmation's, or in a rehearsal those before it too."""
    spec = reg["samples"]["confirmation"]
    known = [(f, e) for f, e in exits if e is not None]              # the calendar's last formation has no entry yet
    return known if rehearsal else [(f, e) for f, e in known if f >= spec["first"]][: spec["weeks"]]


def open_week(reg: Dict[str, Any], now: _dt.datetime, rehearsal: bool) -> Optional[Tuple[str, str, _dt.datetime]]:
    """(formation, entry, the entry's open) of the week whose close has passed and whose entry has not opened, from the
    calendar alone; None between an entry open and the next close, and outside the recorded weeks."""
    cal, last_day, _sessions, exits = pr._calendar(now)
    for f, entry in scheduled(reg, exits, rehearsal):
        if f <= last_day and cal.close_at(f) <= now < cal.open_at(entry):
            return f, entry, cal.open_at(entry)
    return None


def last_row(rows: Sequence[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """The week's record: its last row. A row whose text is not its digest's, or two different ones of one moment, stop."""
    if any(hashlib.sha256(str(r["payload"]).encode("utf-8")).hexdigest() != r["payload_sha256"] for r in rows):
        raise Contradiction("a recorded week does not carry its own digest: reconcile it")
    top = max((pr._ts(r["made_at"]) for r in rows), default=None)
    last = [r for r in rows if pr._ts(r["made_at"]) == top]
    if len({r["payload_sha256"] for r in last}) > 1:
        raise Contradiction("two different records of one moment: reconcile them")
    return last[0] if last else None


def record(io: Weeks, reg: Dict[str, Any], proto: Dict[str, Any], now_fn: Callable[[], _dt.datetime], fresh: bool = False,
           only: Sequence[Tuple[str, str]] = ()) -> str:
    """One look: 'recorded', 'unchanged', or why nothing was to be written; io.run is the row's. Without an open week nothing
    is asked. fresh and only are a rehearsal's: write even when the last row says the same, and read this source alone."""
    io.run = io.sha = None
    io.forget()
    now = now_fn()
    week_open = open_week(reg, now, io.rehearsal)
    if week_open is None:
        return "no week is open for a record"
    f, entry, deadline = week_open                                 # 09:30 New York; a reading of the inputs counts until 07:30
    reading = io.reading(f, deadline - BEFORE_OPEN, proto, only)
    if reading is None:
        return f"{f}: no complete reading of the quality inputs at this close yet"
    week = pr.read_weeks(io, now, f, f, False)["formations"][0]
    if "completion_contradicted" in week["flags"]:
        raise Contradiction("the proof that a page was loaded contradicts itself")
    if "completion_pending" in week["flags"]:
        return f"{f}: {AWAITED}"
    if week["status"] != "provisional" or pr.PAGES[0] not in week["captures"]:
        return f"{f}: the pages have no complete capture for this week yet"
    if any(v["completed_at"] is None for v in pages(week).values()):
        return f"{f}: a page's capture has no proof of its end yet"
    rec = lists_of(io, reg, proto, week, reading)
    text = v6.canonical(rec).decode("ascii")
    sha = hashlib.sha256(text.encode("ascii")).hexdigest()
    said = f"{f}: eligible {rec['eligible']['n']}, common pool {rec['pool']}; held " + ", ".join(f"{a} {len(v)}" for a, v in rec["matched"].items())
    before = None if fresh else last_row(io.rows(io.weeks, f))
    if before is not None and before["payload_sha256"] == sha and not untimely(io, before, deadline):
        _out(said)
        io.run, io.sha = before["run"], sha
        return "unchanged: the last row of this week says the same"
    made = now_fn()
    if made >= deadline:                                           # the last look at the clock before anything is sent
        return f"{f}: the entry has opened; nothing is written after it"
    row = _row(made, f, entry=entry, payload=text, payload_sha256=sha, registry_sha256=REGISTRY_SHA256)
    receipt = io.append(io.weeks, row)
    back = [r for r in io.rows(io.weeks, f) if r["run"] == row["run"]]
    if len(back) != 1 or any(back[0][k] != row[k] for k in ("payload", "payload_sha256", "registry_sha256", "script_version")):
        raise Stop("the week's row was not read back whole: reconcile it")
    io.append(io.commits, {**_row(now_fn(), f, payload_sha256=sha, job_id=receipt.get("job_id"), ended_at=receipt.get("ended_at")), "run": row["run"]})
    why = untimely(io, row, deadline)
    if why:
        raise Stop("BigQuery does not say that the week's row was there before the entry open: " + why)
    io.run, io.sha = row["run"], sha
    _out(f"{said}; there by BigQuery's own word {(deadline - proven(io, row)).total_seconds() / 3600:.1f} hours before the open"
         + ("" if week["origin"] == "forward" or io.rehearsal else "; the paper ledger had not begun before this close: the week will be lost"))
    return "recorded"


def proven(io: Weeks, row: Dict[str, Any]) -> Optional[_dt.datetime]:
    """When the load job of a week's row ended, by its commit row; None when that row is not there or names another text."""
    mine = [r for r in io.rows(io.commits, str(row["formation"])) if r["run"] == row["run"] and r["payload_sha256"] == row["payload_sha256"] and r.get("job_id")]
    return max((pr._ts(r["ended_at"]) for r in mine), default=None)


def untimely(io: Weeks, row: Dict[str, Any], opened: _dt.datetime) -> str:
    """Why the times of a week's row do not prove it; empty when they do. By BigQuery's word its load ended, and the partition
    changed last, before the open; and all that it rests on was there before it."""
    ended, seen, made, rec = proven(io, row), io.changed(str(row["formation"])), pr._ts(row["made_at"]), json.loads(row["payload"])
    if ended is None or seen is None:
        return "not_proven_before_the_open"
    if max(ended, seen, made) >= opened:
        return "not_before_the_open"
    evidence = max(pr._ts(t) for t in (rec["reading"]["finished_at"], *(v[k] for v in rec["captures"].values() for k in ("captured_at", "completed_at"))))
    return "times_out_of_order" if evidence >= min(ended, seen, made) or ended < made - SKEW or seen < ended - SKEW else ""


def verdict(io: Weeks, reg: Dict[str, Any], proto: Dict[str, Any], now: _dt.datetime, f: str, closed: _dt.datetime, opened: _dt.datetime
            ) -> Tuple[str, str, Optional[Dict[str, Any]]]:
    """('kept' | 'lost' | 'waiting', why, the week's row). A week is held against what the paper ledger has recorded of it."""
    rows = io.rows(io.weeks, f)
    if not rows:
        return "lost", "no_record", None
    io.forget()
    try:
        row = last_row(rows)
    except Contradiction as exc:
        return "lost", str(exc), None
    assert row is not None
    why = untimely(io, row, opened)
    if why:
        return "lost", why, row
    try:
        ledger = pr.read_weeks(io, now, f, f, False)
    except pr.Contradiction as exc:                                # its own runs and commits, on which every week rests
        return "lost", "the paper ledger: " + str(exc), row
    week = ledger["formations"][0]
    if "completion_contradicted" in week["flags"]:                 # not waited for: the paper ledger itself stops on it
        return "lost", "completion_contradicted", row
    if not week["recorded"]:
        return "waiting", "the paper ledger has not recorded it yet", row
    rec = json.loads(row["payload"])
    pin = {k: v for k, v in (week["eligible"] or {}).items() if k != "run"}
    # the frozen origin says that it had begun; the commit row that proves it must still say so
    begun = week["origin"] == "forward" and ledger["since"] is not None and pr._ts(ledger["since"]) < closed
    why = week["status"] if week["status"] != "final" else "ledger_not_prospective" if not (begun or io.rehearsal) else next(
        (x for x in (*LOST, *PROOFS) if x in week["flags"]), "") or (
        "other_captures" if pages(week) != rec["captures"] else
        "other_labels" if week.get("digest") != rec["labels_sha256"] else "other_names" if pin != rec["eligible"] else "")
    if why:
        return "lost", str(why), row
    try:                                                           # what the evidence itself contradicts is lost; a question that fails is asked again
        own = [x for x in (SOURCES[0], LIMITED) if x[1] == rec["reading"]["table"]] if io.rehearsal else []      # a rehearsal has one source a row
        if io.reading(f, opened - BEFORE_OPEN, proto, own) != rec["reading"]:
            return "lost", "another_reading_was_first", row
        again = lists_of(io, reg, proto, week, rec["reading"])
    except Contradiction as exc:
        return "lost", str(exc), row
    causes = ("clarification", "rows_sha256", "label_rows_sha256", "issuers_sha256", "peers_sha256")      # what the others follow from comes first
    # 1.2.0: every key of either side but "code" (new code that gives the same lists loses nothing). A record without the
    # clarification's name, or without the digest of its rows, is not the same again
    keys = (*causes, *(k for k in again if k not in (*causes, "code")), *(k for k in rec if k not in again and k != "code"))
    differs = [k for k in keys if k not in rec or k not in again or json.loads(v6.canonical(again[k])) != rec[k]]
    if differs:
        return "lost", "not_the_same_again:" + differs[0], row
    # all of the above was asked without the page that still waits for its row: it may yet lose the week, never save it
    return ("waiting", AWAITED, row) if "completion_pending" in week["flags"] else ("kept", "the same", row)


def reconcile(io: Weeks, reg: Dict[str, Any], proto: Dict[str, Any], now_fn: Callable[[], _dt.datetime]) -> Dict[str, str]:
    """A verdict for every scheduled week whose entry has opened and that has none yet. formation -> what was found."""
    now, out = now_fn(), {}
    cal, _last, _sessions, exits = pr._calendar(now)
    for f, entry in scheduled(reg, exits, io.rehearsal):
        if cal.open_at(entry) > now or io.rehearsal and not io.rows(io.weeks, f) or io.rows(io.verdicts, f):
            continue
        word, why, row = verdict(io, reg, proto, now, f, cal.close_at(f), cal.open_at(entry))
        out[f] = f"{word} ({why})"
        if word != "waiting":
            new = _row(now_fn(), f, verdict=word, reason=why, record_run=row["run"] if row else None, payload_sha256=row["payload_sha256"] if row else None)
            io.append(io.verdicts, new)
            if [r["verdict"] for r in io.rows(io.verdicts, f) if r["run"] == new["run"]] != [word]:
                raise Stop("the verdict was not read back: reconcile it")
        _out(f"{f}: {out[f]}")
    return out


def pass_text(row: Dict[str, Any]) -> str:
    """What a pass binds, as one canonical text: the week, whose run it was, and the two records by id and digest."""
    return v6.canonical({"formation": str(row["formation"])[:10], **{k: row[k] for k, _env in RUN_OF},
                         "records": [{"reading": k, "run": row[k + "_run"], "payload_sha256": row[k + "_sha256"]} for k in ("weekly", "v6")]}).decode("ascii")


def keep_pass(io: Weeks, reg: Dict[str, Any], pair: Sequence[Tuple[str, Optional[str], Optional[str]]], now_fn: Callable[[], _dt.datetime]) -> str:
    """1.1.1: the row that says that this rehearsal's two second passes found their first one's records. pair: (the reading's table, the
    record's id, its digest) as each second pass confirmed them, the weekly reading's, then score v6's. Returns what to say; stops unless the
    row is loaded, read back whole and proved before the entry open. The conditions are ChatGPT's (rulings on messages 79 and 80): written
    only after both second passes; bound to the formation, the repository, the workflow run, its attempt, the commit and both records by
    id and digest - those that were confirmed, and the last reading must hold each of them once, whole and unchanged; a clock read anew, not the
    passes' moment; its own load job; a read-back that ended before the open; a commit that says what that load's answer said."""
    if not io.rehearsal:
        raise Stop("a pass is a rehearsal's")
    made = now_fn()
    week_open = open_week(reg, made, True)
    if week_open is None:
        raise Stop("the entry has opened: no pass is recorded")
    f, _entry, deadline = week_open
    whose = {k: (os.environ.get(env) or "").strip() for k, env in RUN_OF}
    if not all(whose.values()):
        raise Stop("the rehearsal does not know its own repository, run, attempt and commit: no pass is recorded")
    if [x[0] for x in pair] != [LIMITED[1], SOURCES[0][1]] or not all(run and sha for _table, run, sha in pair) or pair[0][1] == pair[1][1]:
        raise Stop("the rehearsal has not confirmed one record of each reading")
    there = io.rows(io.weeks, f)
    for table, run, sha in pair:
        mine = [r for r in there if r["run"] == run]
        if len(mine) != 1 or str(mine[0]["formation"])[:10] != f:
            raise Stop("a record of the rehearsal is not one row of the open week")
        text = str(mine[0]["payload"])
        if not hashlib.sha256(text.encode("utf-8")).hexdigest() == mine[0]["payload_sha256"] == sha or json.loads(text)["reading"]["table"] != table:
            raise Stop("a record of the rehearsal is not the one that its second pass confirmed")
        if (mine[0].get("run_id") or "", mine[0].get("code_commit") or "") != (whose["run_id"], whose["code_commit"]):
            raise Stop("a record of the rehearsal is another run's")
    told = {"weekly_run": pair[0][1], "weekly_sha256": pair[0][2], "v6_run": pair[1][1], "v6_sha256": pair[1][2],
            "repository": whose["repository"], "run_attempt": whose["run_attempt"]}
    row = {**_row(made, f, **told), "code_commit": whose["code_commit"], "run_id": whose["run_id"]}
    row["payload_sha256"] = hashlib.sha256(pass_text(row).encode("ascii")).hexdigest()
    receipt = io.append(PASSES, row)
    back = [r for r in io.rows(PASSES, f) if r["run"] == row["run"]]
    if (len(back) != 1 or any(back[0].get(k) != row[k] for k in (*told, "payload_sha256", "script_version", "code_commit", "run_id"))
            or pass_text(back[0]) != pass_text(row) or pr._ts(back[0]["made_at"]) != pr._ts(row["made_at"])):
        raise Stop("the rehearsal's pass was not read back whole")
    done = now_fn()                                                # the read-back has ended by this clock
    if done >= deadline:
        raise Stop("the rehearsal's pass was not read back before the entry open")
    if not receipt.get("job_id") or not receipt.get("ended_at"):
        raise Stop("the load of the rehearsal's pass has no job, or no end, in its own answer")
    io.append(io.commits, {**_row(done, f, payload_sha256=row["payload_sha256"], job_id=receipt["job_id"], ended_at=receipt["ended_at"]), "run": row["run"]})
    ended = pr._ts(receipt["ended_at"])
    said = [r for r in io.rows(io.commits, f) if r["run"] == row["run"]]
    if len(said) != 1 or (said[0]["payload_sha256"], said[0].get("job_id"), pr._ts(said[0]["ended_at"]), pr._ts(said[0]["made_at"])) != (row["payload_sha256"], receipt["job_id"], ended, pr._ts(pr._iso(done))):
        raise Stop("the commit of the rehearsal's pass does not say what its load's answer said")
    if ended >= deadline or ended < made - SKEW:
        raise Stop("BigQuery does not say that the rehearsal's pass was there before the entry open")
    complete(io, f, said[0], deadline, now_fn)
    return f"the pass of both readings is a row of {PASSES}, read back, there by BigQuery's own word {(deadline - ended).total_seconds() / 3600:.1f} hours before the open"


def completion_text(row: Dict[str, Any]) -> str:
    """What a completion binds, as one canonical text: the week, whose run it was, the pass, and the words of the pass's commit row."""
    return v6.canonical({"formation": str(row["formation"])[:10], **{k: row[k] for k in ("run_id", "code_commit", "pass_run", "pass_sha256", "pass_job_id")},
                         **{k: pr._iso(pr._ts(row[k])) for k in ("pass_ended_at", "pass_read_at")}}).decode("ascii")


def complete(io: Weeks, f: str, commit: Dict[str, Any], deadline: _dt.datetime, now_fn: Callable[[], _dt.datetime]) -> None:
    """1.1.2: the last row of a rehearsal. commit: the pass's commit row, as it was read back and held against the load's own answer. The row is written
    after the last check of the pass, so whoever reads it knows that they all held; the pass and its commit alone do not say that. It is made and
    loaded before the entry open, or the rehearsal stops; it is read back whole, or the rehearsal stops, and that reading may end after the open."""
    made = now_fn()
    if made >= deadline:
        raise Stop("the entry has opened: the rehearsal's completion is not recorded")
    row = _row(made, f, pass_run=commit["run"], pass_sha256=commit["payload_sha256"], pass_job_id=commit["job_id"],
               pass_ended_at=pr._iso(pr._ts(commit["ended_at"])), pass_read_at=pr._iso(pr._ts(commit["made_at"])))
    row["payload_sha256"] = hashlib.sha256(completion_text(row).encode("ascii")).hexdigest()
    receipt = io.append(COMPLETIONS, row)
    back = [r for r in io.rows(COMPLETIONS, f) if r["run"] == row["run"] or r["pass_run"] == row["pass_run"]]
    if len(back) != 1 or completion_text(back[0]) != completion_text(row) or any(back[0].get(k) != row[k] for k in ("run", "payload_sha256", "script_version")) or pr._ts(back[0]["made_at"]) != pr._ts(row["made_at"]):
        raise Stop("the rehearsal's completion was not read back whole")
    if not receipt.get("ended_at") or pr._ts(receipt["ended_at"]) >= deadline:
        raise Stop("BigQuery does not say that the rehearsal's completion was there before the entry open")


def rehearse(io: Weeks, reg: Dict[str, Any], proto: Dict[str, Any], now_fn: Callable[[], _dt.datetime]) -> bool:
    """The whole path twice at one moment, for the weekly reading's few names and then for score v6's reading: the first pass
    must write a new row, the second must find that very row and write nothing. When both have done so, that is recorded
    (keep_pass()), then that the pass held (complete()), and only then is the rehearsal said to have passed."""
    began, passed, pair = now_fn(), [], []
    for i, (title, source) in enumerate((("the weekly reading", LIMITED), ("score v6's reading", SOURCES[0]))):
        now = began + _dt.timedelta(seconds=i)                     # one moment for both passes, and another for the other source
        first = record(io, reg, proto, lambda: now, fresh=True, only=[source])
        if first != "recorded":
            _out(f"rehearsal, {title}: {first}")
            continue
        run, second = io.run, record(io, reg, proto, lambda: now, only=[source])
        if not second.startswith("unchanged") or io.run != run:
            raise Stop("the second pass did not find the first one's record")
        _out(f"rehearsal, {title}: the first pass wrote and proved a new row of {io.weeks}, the second found that row and wrote nothing")
        passed.append(title)
        pair.append((source[1], io.run, io.sha))                  # as the second pass confirmed them
    if len(passed) == 2:
        _out("rehearsal: " + keep_pass(io, reg, pair, now_fn))
    _out({2: "REHEARSAL PASSED with both readings; the real tables were neither read nor written", 0: "nothing could be rehearsed now"}.get(
        len(passed), f"rehearsed in part, with {''.join(passed)} alone: the other one is still to come"))
    return True


def _out(text: str) -> None:
    print(f"[selection_arms v{__version__}] {text}", flush=True)


def main(argv: Optional[Sequence[str]] = None, session: Any = None,
         now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(_dt.timezone.utc)) -> int:
    ap = argparse.ArgumentParser(description="Four ways to choose from the same names, and a fifth as a diagnostic.")
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--counts", action="store_true", help="the lists only: no return is read")
    mode.add_argument("--record", action="store_true", help="record the open week's lists before its entry open")
    mode.add_argument("--reconcile", action="store_true", help="hold the recorded weeks against the paper ledger's, and keep the verdict")
    mode.add_argument("--rehearse", action="store_true", help="both on the rehearsal tables, the record twice; the real ones are not touched")
    ap.add_argument("--out", default="selection_arms.json")
    args = ap.parse_args(argv)
    if os.environ.get("TFB_SELECTION_ARMS", "on").strip().lower() in ("off", "0", "false", "no"):
        _out("TFB_SELECTION_ARMS is off: nothing was read")
        return 0
    try:
        import archive_market_series as ams
        reg, proto, now = registry(), v6.load_protocol(), now_fn()
        io = Weeks(session if session is not None else ams.make_session(), os.environ.get("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36"),
                   os.environ.get("TFB_BQ_DATASET", "tfb_archive"), os.environ.get("TFB_BQ_LOCATION", "US"), args.rehearse)
        if args.rehearse:
            reconcile(io, reg, proto, now_fn)
            return 0 if rehearse(io, reg, proto, now_fn) else 1
        if args.record:
            _out(record(io, reg, proto, now_fn))
            return 0
        if args.reconcile:
            _out(f"{len(reconcile(io, reg, proto, now_fn))} weeks held against the paper ledger")
            return 0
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
