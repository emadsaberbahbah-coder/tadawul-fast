#!/usr/bin/env python3
"""scripts/research_exploratory.py - study X: the registered stock rules on an explicit proxy universe.

VERSION 0.2.0 (2026-12-22): stages A and B of the build - the event states, the memberships, the gathering at one
instant and the count report.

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
  gather      J1 as X7 amends it: the newest complete volume publication is reproduced at one snapshot through
              research_volume's own functions. Its inputs must be unchanged, with no drift, and its split rows, its
              duplicate pairs, its coverage and its candidate counts must come out the same, by their digests - or
              nothing is counted.
  report      counts only.
No price path is read, no return is computed and no symbol is printed. The price paths and the single run are later
stages.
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

__version__ = "0.2.0"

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


DETAIL_BATCH = 20000           # windows a detail query (each scans the bars once)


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
    root = Path(__file__).resolve().parents[1]
    for name in ("registry", "duplicates", "design"):
        if hashlib.sha256((root / cfg["parents"][name]).read_bytes()).hexdigest() != cfg["parents"][name + "_sha256"]:
            raise Stop(f"a file study X rests on is not the pinned one: {name}")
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
    with a complete and empty list has no events and is resolved. An event after the day of the accepted bars is left
    out before anything is read from it, so an unreadable one changes nothing either (ChatGPT, on fd7695e9)."""
    seen = set()
    for r in split_rows:
        key = (str(r["symbol"]), str(r["date"])[:10])
        if key[0] not in coverage or key in seen or r["coverage"] != coverage[key[0]]:
            raise Stop("a split row names an unknown code, repeats an event or disagrees on the coverage")
        seen.add(key)
    known = [r for r in split_rows if str(r["date"])[:10] <= str(r["bars_day"])[:10]]
    unresolved = {c for c, v in coverage.items() if v != "complete"}
    unresolved |= {str(r["symbol"]) for r in known if r["treatment"] == "unreadable" or r.get("ratio") is None}
    out: Dict[str, List[Event]] = {}
    for r in known:
        if str(r["symbol"]) not in unresolved:
            e = classify(r)
            if e is None:
                raise Stop("an event of the past has no state")
            out.setdefault(e.code, []).append(e)
    return {c: sorted(v, key=lambda e: e.date) for c, v in out.items()}, unresolved


# --------------------------------------------------------------------- X5: the scenarios
def bit(draw: int, key: str) -> int:
    return hashlib.sha256(f"{SEED}|{draw}|{key}".encode("utf-8")).digest()[0] & 1


def check_scenario(scenario: str) -> None:
    if scenario not in SCENARIOS:
        raise Stop("unknown scenario")


def is_applied(e: Event, scenario: str) -> bool:
    check_scenario(scenario)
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
    return int(scenario[4:])


def component_key(ids: Iterable[str]) -> str:
    return "dup|" + ",".join(sorted(ids))


def seat_kept(ids: Iterable[str], scenario: str) -> bool:
    check_scenario(scenario)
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
    counts = {"complete": 0, "with_representative": 0, "quarantined": 0, "securities": 0}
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
                counts["with_representative"] += 1
            counts["complete"] += 1
        else:
            counts["quarantined"] += 1
    return Components(seats, frozenset(out), counts)


# --------------------------------------------------------------------- the membership
class Pool:
    """The candidates of one formation and universe that can hold a seat, with their components. Values that no event
    touches are read once; the others are taken from their exact fractions for each scenario."""

    def __init__(self, cands: Sequence[Candidate], comp: Components):
        self.cands = [c for c in cands if c.sid not in comp.out]
        self.comp = comp
        self.base = np.array([float(c.stored) for c in self.cands])
        self.touched = [i for i, c in enumerate(self.cands) if c.events]
        self.reps = [i for i, c in enumerate(self.cands) if c.sid in comp.seats]

    def members(self, scenario: str, seats: int = SEATS) -> List[Candidate]:
        check_scenario(scenario)
        x = self.base.copy()
        applied = lambda e: is_applied(e, scenario)  # noqa: E731
        for i in self.touched:
            x[i] = float(self.cands[i].value(applied))
        there = np.ones(len(x), dtype=bool)
        for i in self.reps:
            there[i] = seat_kept(self.comp.seats[self.cands[i].sid], scenario)
        rows = np.flatnonzero(there)
        if len(rows) <= seats:
            return [self.cands[i] for i in rows]
        v = x[rows]
        cut = np.partition(v, len(v) - seats)[len(v) - seats]
        band = TIE * abs(cut)
        sure = rows[v > cut + band]
        close = sorted(rows[(v >= cut - band) & (v <= cut + band)],
                       key=lambda i: (-self.cands[i].value(applied), self.cands[i].code))
        got = list(sure) + close[:seats - len(sure)]
        if len(got) != seats:
            raise Stop("the ranking did not fill its seats")
        return [self.cands[i] for i in got]


def members(cands: Sequence[Candidate], comp: Components, scenario: str, seats: int = SEATS
            ) -> Tuple[List[Candidate], Dict[str, Fraction]]:
    """The universe of one formation under one scenario, and the exact liquidity of its members (for ties)."""
    got = Pool(cands, comp).members(scenario, seats)
    return got, {c.sid: c.value(lambda e: is_applied(e, scenario)) for c in got}


def certainty(cands: Sequence[Candidate], comp: Components, seats: int = SEATS) -> Dict[str, int]:
    """The names definitely in, definitely out and sensitive when every event may be applied or not and every one-seat
    component may be present or absent. Best rank: at its upper value, behind the certain rivals that stand ahead of
    it at their lower ones. Worst rank: at its lower value, behind every rival ahead of it at its upper one. Ahead
    means the higher exact value, then the first by code: a tie that the code decides is not uncertain (ChatGPT, on
    fd7695e9). float64 counts the rivals outside a band of TIE, exact fractions those inside it."""
    pool = [c for c in cands if c.sid not in comp.out]
    ends = [c.bounds() for c in pool]
    fixed = [c.sid not in comp.seats for c in pool]

    def ahead(rivals: List[int], end: int) -> Callable[[int, Fraction], int]:
        """How many of the rivals, each at its value `end`, stand ahead of candidate i at the value v."""
        x = np.array([float(ends[r][end]) for r in rivals])
        own = dict(zip(rivals, x))
        order = np.argsort(x, kind="stable")
        x = x[order]

        def count(i: int, v: Fraction) -> int:
            f = float(v)
            a, b = np.searchsorted(x, f - TIE * f, side="left"), np.searchsorted(x, f + TIE * f, side="right")
            n = len(x) - int(b) - int(i in own and own[i] > f + TIE * f)      # nobody is their own rival
            for k in order[a:b]:
                r = rivals[k]
                if r != i and (-ends[r][end], pool[r].code) < (-v, pool[i].code):
                    n += 1
            return n
        return count

    sure_ahead = ahead([i for i, ok in enumerate(fixed) if ok], 0)
    may_be_ahead = ahead(list(range(len(pool))), 1)
    got = {"eligible": len(pool), "in": 0, "out": 0, "sensitive": 0}
    for i, (lo, hi) in enumerate(ends):
        if sure_ahead(i, hi) >= seats:
            got["out"] += 1
        elif fixed[i] and may_be_ahead(i, lo) < seats:
            got["in"] += 1
        else:
            got["sensitive"] += 1
    return got


# --------------------------------------------------------------------- the gathering (stage B)
def sql_volume_run(t: Any) -> str:
    """The newest complete volume publication: never an older one past a newer one."""
    return ("SELECT r.volume_run, r.identity_run, r.bound, r.bound_sha256, r.report, r.report_sha256, r.splits_rows, "
            "r.splits_sha256, r.eligibility_rows, r.dup_pairs_rows, r.dup_pairs_sha256, r.registry_sha256, r.script_version, "
            f"FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', r.decided_at, 'UTC') AS decided_at FROM {t.ref(rv.TABLE_RUNS, 'r')} "
            "WHERE r.complete ORDER BY r.decided_at DESC, r.volume_run DESC LIMIT 1")


def sql_counts(t: Any, run: str) -> str:
    if not re.fullmatch(r"rv-\d{8}T\d{6}Z-[0-9a-f]{8}", run or ""):
        raise Stop("the volume run has an id this script cannot read")
    return (f"SELECT CAST(x.formation_date AS STRING) AS f, x.universe, x.counts FROM {t.ref(rv.TABLE_ELIG, 'x')} "
            f"WHERE x.volume_run = '{run}'")


def sql_details(t: Any, run: str, list_id: str, wanted: Sequence[Tuple[str, str]]) -> str:
    """The daily valid observations of the windows that need them, as research_volume.sql_windows gives them, with a
    shorter list so that one query holds thousands of windows."""
    if any(not re.fullmatch(r"\d{4}-\d{2}-\d{2}", f) or not re.fullmatch(r"[A-Za-z0-9]+", s) for f, s in wanted):
        raise Stop("a window has a name this script cannot ask for")
    pairs = ", ".join(f"('{f}', '{s}')" for f, s in wanted)
    return f"""WITH {rv._picked_cte(t, run, list_id)},
want AS (SELECT * FROM UNNEST(ARRAY<STRUCT<f DATE, security_id STRING>>[{pairs}])),
form AS (SELECT want.f, want.security_id, cal.k AS kf FROM want JOIN cal ON cal.date = want.f)
SELECT CAST(form.f AS STRING) AS f, pick.security_id, pick.symbol, CAST(pick.date AS STRING) AS date, pick.close, pick.volume
FROM form JOIN pick ON pick.security_id = form.security_id AND pick.k BETWEEN form.kf - {rv.WINDOW - 1} AND form.kf
ORDER BY f, security_id, date"""


def publication(row: Dict[str, Any], bound: Dict[str, Any]) -> Dict[str, Any]:
    """The volume publication, bound: its texts hash to their columns, it rests on the identity run and on the inputs
    that hold now, nothing drifted, and it was made by a script that publishes evidence. Returns its report."""
    for k in ("bound", "report"):
        if rv.sha_text(str(row.get(k) or "")) != str(row.get(k + "_sha256") or ""):
            raise Stop(f"the volume publication's {k} does not match its SHA-256")
    rep, was = json.loads(row["report"]), json.loads(row["bound"])
    if rep.get("complete") is not True:
        raise Stop("the volume publication's report is not complete")
    if bound.get("drift") or was.get("drift") or rep.get("drift"):
        raise Stop("an input drifted: nothing is counted")
    if str(row.get("identity_run")) != bound["identity"]["run"]:
        raise Stop("the volume publication does not rest on the newest identity publication")
    for k in ("list_id", "names", "accepted_bars", "calendar", "split_outcomes"):
        if was.get(k) != bound.get(k):
            raise Stop(f"an input changed since the volume publication: {k}")
    if str(row.get("registry_sha256")) != rv.REGISTRY_SHA256 or not rep.get("coverage_sha256"):
        raise Stop("the volume publication was made under other conventions")
    return rep


class World(NamedTuple):
    forms: List[str]
    pools: Dict[Tuple[str, str], Pool]              # (formation, universe)
    left: Dict[Tuple[str, str], Dict[str, int]]     # candidates that cannot be ranked, by reason
    components: Dict[Tuple[str, str], Dict[str, int]]
    events: Dict[str, List[Event]]
    unresolved: Set[str]
    volume_run: str
    identity_run: str


def gather(t: Any, bound: Dict[str, Any], query: Callable[[str], List[Dict[str, Any]]],
           forms_override: Optional[Sequence[str]] = None) -> World:
    """Everything the memberships need, read at the bound snapshot and checked against the volume publication."""
    got = query(sql_volume_run(t))
    if len(got) != 1:
        raise Stop("there is no complete volume publication")
    row = got[0]
    report = publication(row, bound)
    run, list_id = bound["identity"]["run"], bound["list_id"]
    tier_of, label_of, quarantined, codes_of = rv.check_episodes(query(rv.sql_episodes(t, run, list_id)), bound)
    sp = rv.read_splits(t, bound, query)
    if sp["coverage_digest"] != report["coverage_sha256"]:
        raise Stop("the coverage of the codes is not the published one")
    mine = rv.split_payload(sp["split_rows"])
    if len(mine) != int(row["splits_rows"]) or rv.rows_digest(mine, rv.SPLIT_FIELDS) != str(row["splits_sha256"]):
        raise Stop("the split rows do not come out as published")
    events, unresolved = states(sp["split_rows"], sp["coverage"])
    forms = list(forms_override) if forms_override is not None else rv.formations(sp["sessions"])
    cands, _, dup_rows = rv.read_candidates(t, run, list_id, query, forms, tier_of, label_of, codes_of)
    published = {}
    for r in query(sql_counts(t, str(row["volume_run"]))):
        published[(str(r["f"]), str(r["universe"]))] = json.loads(r["counts"])
    if len(published) != int(row["eligibility_rows"]) or set(published) != {(f, u) for f in forms for u in rv.UNIVERSES}:
        raise Stop("the volume publication does not hold each formation and universe once")

    touch: Dict[Tuple[str, str], List[Event]] = {}
    need: List[Tuple[str, str]] = []
    able: Dict[str, Set[str]] = {f: set() for f in forms}
    why: Dict[Tuple[str, str], str] = {}
    for f in forms:
        for c in cands[f]:
            sid = c["security_id"]
            if sid in quarantined:
                why[(f, sid)] = "identity"
                continue
            if any(x in unresolved for x in c["codes"]):
                why[(f, sid)] = "unresolved_code"
                continue
            able[f].add(sid)
            if c["first_d"] is None:
                raise Stop("a candidate has no first observation")
            ev, detail = touching(events, c["codes"], c["first_d"], f)
            if ev:
                touch[(f, sid)] = ev
                if detail:
                    need.append((f, sid))
    detail_of: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
    for i in range(0, len(need), DETAIL_BATCH):
        for r in query(sql_details(t, run, list_id, need[i:i + DETAIL_BATCH])):
            detail_of.setdefault((str(r["f"]), str(r["security_id"])), []).append(r)
    if set(detail_of) != set(need):
        raise Stop("the daily detail does not hold exactly the windows asked for")
    pos = {d: i for i, d in enumerate(sp["sessions"])}
    pools: Dict[Tuple[str, str], Pool] = {}
    left: Dict[Tuple[str, str], Dict[str, int]] = {}
    comps: Dict[Tuple[str, str], Dict[str, int]] = {}
    pairs: List[Dict[str, Any]] = []
    for f in forms:
        window = set(sp["sessions"][max(0, pos[f] - (rv.WINDOW - 1)):pos[f] + 1])
        made: Dict[str, Candidate] = {}
        for c in cands[f]:
            sid = c["security_id"]
            obs = detail_of.get((f, sid))
            det = None
            if obs is not None:
                days = [str(o["date"]) for o in obs]
                if len(days) != c["n_valid"] or len(set(days)) != len(days) or not set(days) <= window or f not in days \
                        or min(days) != c["first_d"] or {str(o["symbol"]) for o in obs} != set(c["codes"]):
                    raise Stop("a window's daily detail does not match its candidate row")
                det = [(str(o["symbol"]), str(o["date"]), rv.stored_number(o["close"]) * rv.stored_number(o["volume"])) for o in obs]
            if c["upto"] is None or c["upto"] < rv.MIN_BARS:
                raise Stop("a candidate has fewer observations than its eligibility needs")
            made[sid] = Candidate(sid, c["symbol"], c["tier"], c["naive"], c["n_valid"], c["upto"], touch.get((f, sid), ()), det)
            if made[sid].value(lambda e: False) != c["naive"]:
                raise Stop("a window's daily detail does not give its stored median")
        cands[f] = []                                                     # one form at a time: the rows are large
        for uni, tiers in rv.UNIVERSES.items():
            key = (f, uni)
            mine_u = {s: c for s, c in made.items() if c.tier in tiers}
            if len(mine_u) != int(published[key]["candidates"]):
                raise Stop("the candidates do not come out as published")
            evidence = rv.screen_pairs(dup_rows.get(f, []), tier_of, tiers)["evidence"]
            pairs += rv.pair_payload(f, uni, evidence)
            comp = components(evidence, mine_u, able[f] & set(mine_u))
            can = [c for s, c in mine_u.items() if s in able[f]]
            pools[key] = Pool(can, comp)
            left[key] = {r: sum(1 for s in mine_u if why.get((f, s)) == r) for r in ("identity", "unresolved_code")}
            left[key]["duplicate"] = sum(1 for c in can if c.sid in comp.out)
            comps[key] = comp.counts
    if len(pairs) != int(row["dup_pairs_rows"]) or rv.rows_digest(pairs, rv.DUP_FIELDS) != str(row["dup_pairs_sha256"]):
        raise Stop("the duplicate pairs do not come out as published")
    return World(forms, pools, left, comps, events, unresolved, str(row["volume_run"]), run)


# --------------------------------------------------------------------- the count report
def count_report(w: World, seats: int = SEATS) -> Dict[str, Any]:
    """Counts only, no symbol: for each formation and universe the candidates, those left out and why, the names
    definitely in, definitely out and sensitive, and how many seats of the proxy each other scenario gives to
    another name. memberships_sha256 binds every membership of the 44 scenarios, so that the run measures the
    universes that were counted here."""
    rows = []
    bind = hashlib.sha256()
    if set(w.pools) != {(f, u) for f in w.forms for u in rv.UNIVERSES} or len(w.pools) != len(w.forms) * len(rv.UNIVERSES):
        raise Stop("the count does not hold each formation and universe once")
    for f in w.forms:
        for uni in rv.UNIVERSES:
            pool = w.pools[(f, uni)]
            sets = {sc: {c.sid for c in pool.members(sc, seats)} for sc in SCENARIOS}
            for sc in SCENARIOS:
                bind.update(f"{f}|{uni}|{sc}|{','.join(sorted(sets[sc]))}\n".encode("utf-8"))
            proxy = sets["proxy"]
            moved = {sc: len(proxy - sets[sc]) for sc in SCENARIOS[1:]}
            draws = [moved[s] for s in SCENARIOS if s.startswith("draw")]
            rows.append({"f": f, "universe": uni, "seats": len(proxy), "left_out": w.left[(f, uni)],
                         "duplicates": w.components[(f, uni)], "certainty": certainty(pool.cands, pool.comp, seats),
                         "moved": {"S1": moved["S1"], "S2": moved["S2"], "S3": moved["S3"],
                                   "draws_mean": round(sum(draws) / len(draws), 2), "draws_max": max(draws)}})
    by: Dict[str, Dict[str, int]] = {}
    for evs in w.events.values():
        for e in evs:
            y = by.setdefault(e.date[:4], {APPLIED: 0, STORED: 0, UNCERTAIN: 0, "default_applied": 0})
            y[e.state] += 1
            y["default_applied"] += int(e.state == UNCERTAIN and e.default)
    return {"study": "X", "config_sha256": CONFIG_SHA256, "script_version": __version__, "volume_run": w.volume_run,
            "identity_run": w.identity_run, "formations": len(w.forms), "rows": rows, "scenarios": len(SCENARIOS),
            "memberships_sha256": bind.hexdigest(),
            "events_by_year": dict(sorted(by.items())), "unresolved_codes": len(w.unresolved)}
