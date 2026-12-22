#!/usr/bin/env python3
"""scripts/research_exploratory.py - study X: the registered stock rules on an explicit proxy universe.

VERSION 0.1.0 (2026-12-22): stage A of the build - the event states, the memberships and the count report.

WHY
The owner, 22 Dec 2026: test on past data as if it had happened, without real cash, and improve the weakest area, which
is the choice of names. The registry's joint run needs a liquidity that the archive cannot give exactly: the provider
adjusted the stored volume for some splits and not for others, and nothing on file says which
(docs/evidence/TFB_Research_Eligibility_Clearance_Evidence_2026-12-22.md). Study X states a proxy instead and shows how
much the answer depends on it. Its registry is config/research_exploratory_v1.json (X1 to X7), written with ChatGPT and
pinned here. It can only choose rules for a forward paper trial.

WHAT THIS STAGE HOLDS
  states      X2: each split event is inferred applied, inferred unapplied or uncertain, by exact fractions, from what
              research_volume 1.2.0 published for it.
  liquidity   X3: a candidate's median of 63 daily dollar volumes under a choice of applied events, exactly.
  components  X4: one seat for a component whose every pair is an exact duplicate; every other component is out.
  scenarios   X5: the proxy, 40 draws by hash, and the stresses S1, S2 and S3.
  the count   X7: for each formation and universe, the names definitely in, definitely out and sensitive.
No price path is read, no return is computed and no symbol is printed. The inputs and the single run are later stages.
"""
from __future__ import annotations

import hashlib
import json
import math
import re
from fractions import Fraction
from pathlib import Path
from typing import Any, Callable, Dict, FrozenSet, Iterable, List, NamedTuple, Optional, Sequence, Set, Tuple

import numpy as np

import research_volume as rv   # same folder: the split rows, the candidates, the duplicate screen

__version__ = "0.1.0"

CONFIG_PATH = Path(__file__).resolve().parents[1] / "config" / "research_exploratory_v1.json"
CONFIG_SHA256 = "3af5e98859e72de2375e9cdb747eed5a2c6cf0fc5751c01a1eb11a997da3df3a"   # 1.0.0, literal
SEED = 20261222
DRAWS = 40
R_MIN = Fraction(19, 10)
NEAR_LO, NEAR_HI = Fraction(2, 3), Fraction(3, 2)
SEATS = rv.TOP
SCENARIOS = ("proxy", "S1", "S2", "S3") + tuple(f"draw{k}" for k in range(1, DRAWS + 1))
APPLIED, STORED, UNCERTAIN = "applied", "stored", "uncertain"
TIE = 1e-12                    # relative: float64 decides outside this band, exact fractions inside it


class Stop(RuntimeError):
    """A stop whose message this script wrote."""


def load_config(path: Path = CONFIG_PATH) -> Dict[str, Any]:
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != CONFIG_SHA256:
        raise Stop("config/research_exploratory_v1.json is not the file this script was built against")
    cfg = json.loads(raw)
    u = cfg["X5_membership_uncertainty"]
    if (u["draws"], u["seed"]) != (DRAWS, SEED):
        raise Stop("the registry's draws are not the ones this script makes")
    return cfg


# --------------------------------------------------------------------- X2: the state of an event
class Event(NamedTuple):
    code: str
    date: str
    ratio: Fraction            # new shares over old shares
    state: str                 # applied, stored or uncertain
    default: bool              # the proxy's choice when uncertain

    @property
    def key(self) -> str:
        return f"event|{self.code}|{self.date}"


def near(z: Fraction, big: Fraction) -> bool:
    """|ln z| <= min(0.25 ln R, ln 1.5), in exact fractions."""
    return NEAR_LO <= z <= NEAR_HI and 1 / big <= z ** 4 <= big


def fraction(text: Any) -> Fraction:
    if not isinstance(text, str) or not re.fullmatch(r"\d+/[1-9]\d*", text):
        raise Stop("a published number is not an exact fraction")
    return Fraction(text)


def classify(row: Dict[str, Any]) -> Optional[Event]:
    """One research_volume split row of a code with a complete list. None: an event after the bars, which no scenario
    knows. An unreadable event has no state: its code is unresolved, and the caller must have left it out."""
    d, day = str(row["date"])[:10], str(row["bars_day"])[:10]
    if row["coverage"] != "complete" or row["treatment"] == "unreadable" or row.get("ratio") is None:
        raise Stop("an unresolved code's event has no state")
    r = fraction(row["ratio"])
    if r <= 0:
        raise Stop("a split ratio is not above zero")
    if d > day:
        return None
    ev = row["evidence"] if isinstance(row["evidence"], dict) else json.loads(row["evidence"])
    big = max(r, 1 / r)
    like, match = rv.split_like(r), row["price_match"] in (True, "true")
    state = UNCERTAIN
    if d < day and big >= R_MIN and list(ev["n"]) == [rv.EVIDENCE_SESSIONS] * 2 and ev["isolated"] is True and like and match:
        before, after = fraction(ev["median"][0]), fraction(ev["median"][1])
        if before <= 0 or after <= 0:
            raise Stop("an event's evidence holds a volume that is not above zero")
        q = after / before
        if near(q, big):
            state = APPLIED
        elif near(q / r, big):
            state = STORED
    return Event(str(row["symbol"]), d, r, state, like and match)


def states(split_rows: Sequence[Dict[str, Any]], coverage: Dict[str, str]) -> Tuple[Dict[str, List[Event]], Set[str]]:
    """Every code's events in date order, and the unresolved codes: an incomplete list or an unreadable event. A code
    with a complete and empty list has no events and is resolved."""
    unresolved = {c for c, v in coverage.items() if v != "complete"}
    unresolved |= {str(r["symbol"]) for r in split_rows if r["treatment"] == "unreadable" or r.get("ratio") is None}
    out: Dict[str, List[Event]] = {}
    seen = set()
    for r in split_rows:
        c = str(r["symbol"])
        if c not in coverage or (c, str(r["date"])[:10]) in seen:
            raise Stop("a split row names an unknown code or repeats an event")
        seen.add((c, str(r["date"])[:10]))
        if c in unresolved:
            continue
        e = classify(r)
        if e is not None:
            out.setdefault(c, []).append(e)
    return {c: sorted(v, key=lambda e: e.date) for c, v in out.items()}, unresolved


# --------------------------------------------------------------------- X5: the scenarios
def bit(draw: int, key: str) -> int:
    return hashlib.sha256(f"{SEED}|{draw}|{key}".encode("utf-8")).digest()[0] & 1


def is_applied(e: Event, scenario: str) -> bool:
    if scenario == "S1":
        return True
    if scenario == "S2":
        return False
    if e.state != UNCERTAIN:
        return e.state == APPLIED
    if scenario in ("proxy", "S3"):
        return e.default
    return bit(_draw(scenario), e.key) == 1


def _draw(scenario: str) -> int:
    if scenario not in SCENARIOS or not scenario.startswith("draw"):
        raise Stop("unknown scenario")
    return int(scenario[4:])


def component_key(ids: Iterable[str]) -> str:
    return "dup|" + ",".join(sorted(ids))


def seat_kept(ids: Iterable[str], scenario: str) -> bool:
    if scenario in ("proxy", "S1", "S2"):
        return True
    if scenario == "S3":
        return False
    return bit(_draw(scenario), component_key(ids)) == 1


# --------------------------------------------------------------------- X3: a candidate and its liquidity
class Candidate:
    """A security that meets every condition but the rank at one formation. `stored` is its median daily dollar volume
    on the volumes as stored. `events`: the events of its codes that touch the window (dated after its first
    observation). `detail`: its valid observations (code, date, close x stored volume), needed when an event falls
    inside the window or more than one code gives observations; otherwise one factor scales the whole window."""
    __slots__ = ("sid", "code", "tier", "stored", "n_valid", "upto", "events", "detail", "_seen")

    def __init__(self, sid: str, code: str, tier: int, stored: Fraction, n_valid: int, upto: int,
                 events: Sequence[Event] = (), detail: Optional[Sequence[Tuple[str, str, Fraction]]] = None):
        self.sid, self.code, self.tier, self.stored = sid, code, int(tier), stored
        self.n_valid, self.upto = int(n_valid), int(upto)
        self.events, self.detail = tuple(events), tuple(detail) if detail is not None else None
        if self.detail is not None and len(self.detail) != self.n_valid:
            raise Stop("a window's detail does not hold its valid observations")
        self._seen: Dict[Tuple[bool, ...], Fraction] = {}

    def value(self, applied: Callable[[Event], bool]) -> Fraction:
        """The median of the 63 daily dollar volumes with the chosen events applied, exactly."""
        if not self.events:
            return self.stored
        on = tuple(applied(e) for e in self.events)
        got = self._seen.get(on)
        if got is None:
            if self.detail is None:
                f = Fraction(1)
                for e, x in zip(self.events, on):
                    if x:
                        f *= e.ratio
                got = self.stored / f
            else:
                vals = []
                for code, day, dv in self.detail:
                    f = Fraction(1)
                    for e, x in zip(self.events, on):
                        if x and e.code == code and e.date > day:
                            f *= e.ratio
                    vals.append(dv / f)
                got = rv.median63(vals, self.n_valid)
            self._seen[on] = got
        return got

    def bounds(self) -> Tuple[Fraction, Fraction]:
        """The smallest and the largest value over every choice of its events. An applied event moves every earlier
        observation the same way, and the median follows, so each end is reached by one choice."""
        return self.value(lambda e: e.ratio > 1), self.value(lambda e: e.ratio < 1)


def touching(events: Dict[str, List[Event]], codes: Sequence[str], first_day: str, formation: str
             ) -> Tuple[List[Event], bool]:
    """The events of a window's codes dated after its first observation, and whether the window needs its detail."""
    got = [e for c in sorted(codes) for e in events.get(c, []) if e.date > first_day]
    return got, bool(got) and (len(codes) > 1 or any(e.date <= formation for e in got))


# --------------------------------------------------------------------- X4: the duplicate components
class Components(NamedTuple):
    seats: Dict[str, FrozenSet[str]]     # the representative of each one-seat component -> all its members
    out: FrozenSet[str]                  # every other member of any component, quarantined ones included
    counts: Dict[str, int]


def components(evidence: Sequence[Dict[str, Any]], pool: Dict[str, Candidate], able: Set[str]) -> Components:
    """evidence: research_volume.screen_pairs' pairs of one formation and universe. The components come from its
    candidate pairs (exact or indeterminate), among all candidates (pool). One seat only when every pair of the
    component is itself exact; it goes to a member that can be ranked at all (able: its codes are resolved and the
    identity publication does not quarantine it). A component without such a member has none."""
    member: Dict[str, Set[str]] = {}
    exact: Dict[str, Set[Tuple[str, str]]] = {}
    for p in evidence:
        c = p.get("component")
        if not c:
            continue
        member.setdefault(c, set()).update((p["s1"], p["s2"]))
        if p["classification"] == "exact":
            exact.setdefault(c, set()).add((p["s1"], p["s2"]))
    seats: Dict[str, FrozenSet[str]] = {}
    out: Set[str] = set()
    counts = {"one_seat": 0, "quarantined": 0, "securities": 0}
    for c, ids in sorted(member.items()):
        if any(i not in pool for i in ids):
            raise Stop("a duplicate component names a security that is not a candidate")
        counts["securities"] += len(ids)
        out |= ids
        if len(exact.get(c, ())) == len(ids) * (len(ids) - 1) // 2:
            can = [i for i in ids if i in able]
            if can:
                rep = min(can, key=lambda i: (-pool[i].upto, pool[i].code))
                seats[rep] = frozenset(ids)
                out.discard(rep)
            counts["one_seat"] += 1
        else:
            counts["quarantined"] += 1
    return Components(seats, frozenset(out), counts)


# --------------------------------------------------------------------- the membership
def top(cands: Sequence[Candidate], value: Dict[str, Fraction], seats: int = SEATS) -> List[Candidate]:
    """The `seats` highest by exact value, then by code. float64 decides outside a band of TIE around the cutoff."""
    if len(cands) <= seats:
        return list(cands)
    x = np.array([float(value[c.sid]) for c in cands])
    cut = np.partition(x, len(x) - seats)[len(x) - seats]
    band = TIE * abs(cut)
    sure = [c for c, v in zip(cands, x) if v > cut + band]
    close = [c for c, v in zip(cands, x) if cut - band <= v <= cut + band]
    close.sort(key=lambda c: (-value[c.sid], c.code))
    got = sure + close[:seats - len(sure)]
    if len(got) != seats:
        raise Stop("the ranking did not fill its seats")
    return got


def members(cands: Sequence[Candidate], comp: Components, scenario: str, seats: int = SEATS
            ) -> Tuple[List[Candidate], Dict[str, Fraction]]:
    """The universe of one formation under one scenario, and the exact liquidity of its members (for ties)."""
    keep = [c for c in cands if c.sid not in comp.out
            and (c.sid not in comp.seats or seat_kept(comp.seats[c.sid], scenario))]
    value = {c.sid: c.value(lambda e: is_applied(e, scenario)) for c in keep}
    got = top(keep, value, seats)
    return got, {c.sid: value[c.sid] for c in got}


def certainty(cands: Sequence[Candidate], comp: Components, seats: int = SEATS) -> Dict[str, int]:
    """The names definitely in, definitely out and sensitive when every event may be applied or not and every one-seat
    component may be present or absent. Best rank: at its upper value, against the certain rivals at their lower ones.
    Worst rank: at its lower value, against every rival at its upper one. A value inside the band of TIE counts
    against certainty."""
    pool = [c for c in cands if c.sid not in comp.out]
    n = len(pool)
    if not n:
        return {"eligible": 0, "in": 0, "out": 0, "sensitive": 0}
    both = [c.bounds() for c in pool]
    lo, hi = np.array([float(a) for a, _ in both]), np.array([float(b) for _, b in both])
    fixed = np.array([c.sid not in comp.seats for c in pool])
    los, his = np.sort(lo[fixed]), np.sort(hi)
    # certain rivals strictly above my best value; rivals that may stand at or above my worst one (not counting me)
    best = 1 + (len(los) - np.searchsorted(los, hi * (1.0 + TIE), side="right"))
    worst = len(his) - np.searchsorted(his, lo * (1.0 - TIE), side="left")
    sure = fixed & (worst <= seats)
    never = best > seats
    return {"eligible": n, "in": int(sure.sum()), "out": int(never.sum()), "sensitive": int((~sure & ~never).sum())}
