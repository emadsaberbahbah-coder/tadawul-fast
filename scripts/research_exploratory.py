#!/usr/bin/env python3
"""scripts/research_exploratory.py - study X: the registered stock rules on an explicit proxy universe.

VERSION 0.6.1 (2026-12-22): stages A and B of the build - the event states, the memberships, the gathering at one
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
  gather      J1 as X7 amends it: the newest complete volume publication is decided again at one snapshot by
              research_volume's own code. Its inputs and the whole identity evidence must be unchanged, with no drift,
              and its report, split rows, eligibility rows and duplicate pairs must come out the same, by their
              digests - or nothing is counted.
  report      counts only.
No price path is read, no return is computed and no symbol is printed. The price paths and the single run are later
stages.
"""
from __future__ import annotations

import datetime as _dt
import hashlib
import json
import math
import re
from fractions import Fraction
from pathlib import Path
from typing import Any, Callable, Dict, FrozenSet, Iterable, List, NamedTuple, Optional, Sequence, Set, Tuple

import numpy as np

import research_volume as rv   # same folder: the split rows, the candidates, the duplicate screen

__version__ = "0.6.1"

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


def touching(events: Dict[str, List[Event]], codes: Sequence[str], window_start: str, formation: str
             ) -> Tuple[List[Event], bool]:
    """The events of a window's codes dated after its first session, and whether the window needs its detail. The first
    session is the calendar's, not the candidate's own first observation: one session too many is only read, one too
    few would hide an event (ChatGPT, on 986b85e3)."""
    got = [e for c in sorted(codes) for e in events.get(c, []) if e.date > window_start]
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
            "r.splits_sha256, r.eligibility_rows, r.eligibility_sha256, r.dup_pairs_rows, r.dup_pairs_sha256, r.registry_sha256, r.script_version, "
            f"FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', r.decided_at, 'UTC') AS decided_at, "
            f"FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', r.snapshot_at, 'UTC') AS snapshot_at FROM {t.ref(rv.TABLE_RUNS, 'r')} "
            "WHERE r.complete ORDER BY r.decided_at DESC, r.volume_run DESC LIMIT 1")


def sql_eligibility(t: Any, run: str) -> str:
    """The published eligibility rows with every field their digest covers."""
    if not re.fullmatch(r"rv-\d{8}T\d{6}Z-[0-9a-f]{8}", run or ""):
        raise Stop("the volume run has an id this script cannot read")
    cols = ", ".join("CAST(x.formation_date AS STRING) AS formation_date" if k == "formation_date" else f"x.{k}"
                     for k in rv.ELIG_FIELDS)
    return f"SELECT {cols} FROM {t.ref(rv.TABLE_ELIG, 'x')} WHERE x.volume_run = '{run}'"


def sql_identity_bound(t: Any, run: str) -> str:
    """What the identity publication itself was bound to: its reconciliation, notices and prior assignments."""
    return (f"SELECT r.bound, r.report, r.report_sha256, r.config_sha256, r.registry_sha256, r.script_version, "
            f"FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', r.snapshot_at, 'UTC') AS snapshot_at, "
            f"FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', r.decided_at, 'UTC') AS decided_at "
            f"FROM {t.ref(rv.ri.TABLE_RUNS, 'r')} WHERE r.identity_run = '{rv._check_run_id(run)}'")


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


def instant(text: Any) -> _dt.datetime:
    """A stored or reported UTC time, whichever way it was written."""
    try:
        at = _dt.datetime.fromisoformat(str(text).strip().replace(" UTC", "+00:00").replace("Z", "+00:00"))
    except ValueError:
        raise Stop("a time cannot be read") from None
    if at.tzinfo is None:
        raise Stop("a time does not say its zone")
    return at.astimezone(_dt.timezone.utc)


def sql_reconcile_row(t: Any, report_sha: str) -> str:
    if not re.fullmatch(r"[0-9a-f]{64}", report_sha):
        raise Stop("the reconcile publication's digest cannot be asked for")
    return (f"SELECT CAST(rc.reconciled_at AS STRING) AS reconciled_at, "
            f"FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%E6S+00', rc.snapshot_at, 'UTC') AS snapshot_at, rc.list_id, rc.blocks, rc.report, "
            f"rc.report_sha256 FROM {t.ref(rv.rr.TABLE_RECON, 'rc')} WHERE rc.report_sha256 = '{report_sha}'")


def provenance_of(t: Any, bound: Dict[str, Any], own: Dict[str, Any], query: Callable[[str], List[Dict[str, Any]]],
                  present: Callable[[str], bool], volume_at: Any) -> Dict[str, Any]:
    """What the identity publication rests on, verified and cut to the fields a report may carry (ChatGPT, on 986b85e3):
    its row, report and bound text agree, and the four steps follow each other: reconciliation, identity, volume, this
    gathering; its bound text is the one the volume run saw; its reconciliation is the stored one, of the same names list, with
    its report's digest and its own open items; no name is unread and no integrity item is open - the names the
    provider could not give are counted; its notices are none, as identity 1.0.x knows none, and none exist now."""
    if rv.sha_text(str(own["bound"])) != str(bound["identity"].get("bound_sha256")):
        raise Stop("the identity publication's bound inputs are not those the volume run saw")
    was = json.loads(own["bound"])
    if rv.sha_text(str(own.get("report") or "")) != str(own["report_sha256"]):
        raise Stop("the identity publication's report does not match its SHA-256")
    said = json.loads(own["report"])
    if any(str(said.get(k)) != str(own.get(k)) for k in ("config_sha256", "registry_sha256", "script_version")) \
            or not instant(own.get("snapshot_at")) == instant(said.get("snapshot_at")) == instant(was.get("snapshot_at")) \
            or instant(own.get("decided_at")).replace(microsecond=0) != instant(said.get("decided_at")):
        raise Stop("the identity publication's row, report and bound inputs do not say the same of it")
    if not instant(was["snapshot_at"]) <= instant(volume_at) <= instant(bound["snapshot_at"]):
        raise Stop("the identity publication is later than the volume publication that rests on it")
    rec, note = was.get("reconcile") or {}, was.get("notices") or {}
    got = query(sql_reconcile_row(t, str(rec.get("report_sha256") or "")))
    if len(got) != 1:
        raise Stop("the identity publication's reconciliation is not stored once")
    row = got[0]
    if rv.sha_text(str(row.get("report") or "")) != rec["report_sha256"]:
        raise Stop("the reconciliation's report does not match its SHA-256")
    rep = json.loads(row["report"])
    blocks = [b for b in str(row.get("blocks") or "").split(",") if b]
    if (row.get("reconciled_at"), row.get("snapshot_at"), blocks) != (rec.get("reconciled_at"), rec.get("snapshot_at"), rec.get("blocks")) \
            or rv.rr.blocks_of(rep) != blocks or rep.get("blocks") != blocks:
        raise Stop("the reconciliation's date or open items are not those the identity publication carries")
    if instant(rep.get("made_at")) != instant(row["reconciled_at"]) or instant(rep.get("snapshot_at")) != instant(row["snapshot_at"]) \
            or instant(row["snapshot_at"]) > instant(was.get("snapshot_at")):
        raise Stop("the reconciliation's own times are not those it is stored under")
    if {str(was.get("list_id")), str(row.get("list_id")), str(rep.get("list_id"))} != {str(bound["list_id"])}:
        raise Stop("the reconciliation is about another names list")
    if set(blocks) - {"unreadable_or_failed", "isin_groups_unlinked"}:       # the groups are what the identity run settles
        raise Stop("the reconciliation has open items that study X does not accept: " + ", ".join(blocks))
    if {k: was.get(k) for k in ("accepted_bars", "calendar")} != {k: bound[k] for k in ("accepted_bars", "calendar")}:
        raise Stop("the identity publication rests on other bars or another calendar")
    if (note.get("n"), note.get("digest")) != (0, rv.sha_text("")) or present(rv.ri.TABLE_NOTICES):
        raise Stop("there are identity notices, which this version cannot verify")
    cov = rep["coverage"]["stocks"]                                          # the names on the list; what is off it is apart
    names, read = sum(int(c["names"]) for c in cov), sum(int(c["ok"]) + int(c["ok_empty"]) for c in cov)
    if {names, int(rep["identity"]["names"])} != {int(bound["names"])} or read != int(bound["accepted_bars"]["n"]):
        raise Stop("the reconciliation does not count the names and the accepted fetches this publication rests on")
    cells = sorted(({"tier": int(c["tier"]), "delisted": str(c["delisted"]).lower() == "true",
                     **{k: int(c[k]) for k in ("names", "ok", "ok_empty", "no_data", "unreadable", "failed", "other", "not_read")}} for c in cov),
                   key=lambda c: (c["tier"], c["delisted"]))
    return {"reconcile": {"reconciled_at": str(row["reconciled_at"]), "snapshot_at": str(row["snapshot_at"]), "report_sha256": rec["report_sha256"]},
            "clearance": {"open_items": blocks, "stocks": cells},             # content: a change of either is a change of the study
            "notices": {"n": 0, "digest": note["digest"]}, "identity_bound_sha256": rv.sha_text(str(own["bound"]))}


EVERY = "/* every stored bar */"
ANY_BAR = "b.close > 0 AND (b.volume > 0 OR b.adj_close > 0)"       # a quiet bar counts with its return price; a trade counts, and must have one


def open_ends(t: Any) -> str:
    """The episodes of ep0 with an end opened where it is only the code's own first or last valid observation: bars
    without a trade before or after it are stored bars too. An end inside the code's valid history is an identity
    boundary and stays."""
    return f"""own AS (SELECT b.symbol, MIN(b.date) AS lo, MAX(b.date) AS hi FROM {t.ref(rv.rh.TABLE_STOCK_BARS, 'b')}
        JOIN acc ON acc.symbol = b.symbol AND acc.f.fetch_id = b.fetch_id WHERE b.close > 0 AND b.volume > 0 GROUP BY b.symbol),
ep AS (SELECT ep0.* REPLACE (IF(ep0.valid_from > own.lo, ep0.valid_from, NULL) AS valid_from, IF(ep0.valid_to < own.hi, ep0.valid_to, NULL) AS valid_to)
       FROM ep0 LEFT JOIN own ON own.symbol = ep0.symbol)"""


def as_stored(t: Any, run: str, sql: str) -> str:
    """One of research_volume's queries under the other definition of an observation: every stored bar with a close and
    a return price counts, whatever its volume, as track A's Fund(stored=True) counts it (C8) - for the bar of the
    formation, for the 253 and for the duplicate screen, which compares a missing volume as missing (D1). The 50 traded
    sessions, the median and the window's first day stay those of positive volume (registry,
    track_b.eligible_at_formation). A candidate row gives both counts: n_valid, the observations that the screen shares
    out, and n_traded. The query is changed by its text, so that everything else in it is the same one; a text that is
    not there stops."""
    dv = rv._exact_dv("close", "volume")
    swaps = [("ep AS (SELECT security_id,", "ep0 AS (SELECT security_id,"),
             (f"WHERE e.identity_run = '{rv._check_run_id(run)}'),", f"WHERE e.identity_run = '{run}'),\n{open_ends(t)},"),
             ("WHERE b.close > 0 AND b.volume > 0\n          AND b.date BETWEEN", f"WHERE {ANY_BAR}\n          AND b.date BETWEEN")]
    if "agg AS (" in sql:
        swaps += [("COUNT(*) AS n_valid, ARRAY_AGG(DISTINCT symbol ORDER BY symbol) AS codes,",
                   "COUNT(*) AS n_bars, COUNTIF(volume > 0) AS n_valid, ARRAY_AGG(DISTINCT IF(volume > 0, symbol, NULL) IGNORE NULLS ORDER BY IF(volume > 0, symbol, NULL)) AS codes,"),
                  (f"ARRAY_AGG({dv} ORDER BY {dv}) AS dv,", f"ARRAY_AGG(IF(volume > 0, {dv}, NULL) IGNORE NULLS ORDER BY {dv}) AS dv,"),
                  ("CAST(MIN(date) AS STRING) AS first_d", "CAST(MIN(IF(volume > 0, date, NULL)) AS STRING) AS first_d")]
    if "AS dgroup," in sql:
        swaps.append(("AS codes, n_valid, first_d,", "AS codes, n_bars AS n_valid, n_valid AS n_traded, vol_f IS NULL AS unknown_volume, first_d,"))
    for old, new in swaps:
        if sql.count(old) != 1:
            raise Stop("a query of research_volume changed: its other reading cannot be made")
        sql = sql.replace(old, new)
    return f"{EVERY} {sql}"


VOLUME_FROM = (1, 2, 2)        # the first research_volume whose report binds the identity mappings


def publication(row: Dict[str, Any], bound: Dict[str, Any], verified_sha: str, duplicates_sha: str) -> Dict[str, Any]:
    """The volume publication, bound: its texts hash to their columns, it rests on the whole identity evidence and on
    the inputs that hold now, nothing drifted, and it was made under the conventions study X rests on. Returns its
    report."""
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
    if set(was) != set(bound):
        raise Stop("the volume publication is bound to other inputs than this script reads")
    for k in sorted(set(bound) - {"snapshot_at"}):              # identity: its run, report digest, conventions, counts
        if was[k] != bound[k]:
            raise Stop(f"an input changed since the volume publication: {k}")
    version = str(rep.get("script_version") or "")
    if not re.fullmatch(r"\d+\.\d+\.\d+", version) or tuple(int(x) for x in version.split(".")) < VOLUME_FROM \
            or version != str(row.get("script_version")):
        raise Stop("the volume publication comes from a version study X does not rest on")
    if (str(row.get("registry_sha256")), rep.get("registry_sha256"), rep.get("verified_sha256"), rep.get("duplicates_sha256")) != \
            (rv.REGISTRY_SHA256, rv.REGISTRY_SHA256, verified_sha, duplicates_sha):
        raise Stop("the volume publication was made under other conventions")
    if not instant(row.get("snapshot_at")) == instant(rep.get("snapshot_at")) == instant(was.get("snapshot_at")) <= instant(bound["snapshot_at"]) \
            or instant(row.get("decided_at")).replace(microsecond=0) != instant(rep.get("decided_at")):
        raise Stop("the volume publication's own times are not those it is stored under")
    return rep


def reproduce(t: Any, bound: Dict[str, Any], query: Callable[[str], List[Dict[str, Any]]], row: Dict[str, Any],
              report: Dict[str, Any], verified: Sequence[Dict[str, str]], forms_override: Optional[Sequence[str]]
              ) -> Dict[str, Any]:
    """The whole volume publication decided again at this snapshot by research_volume's own code: its report, its split
    rows, its eligibility rows and its duplicate pairs must be the published ones, by their digests and counts."""
    res = rv.decide(t, bound, query, forms_override=forms_override, verified=verified)
    mine = rv.make_report(res, bound)
    for k in sorted(mine):
        if report.get(k) != json.loads(json.dumps(mine[k])):
            raise Stop(f"the volume report does not come out as published: {k}")
    rows = query(sql_eligibility(t, str(row["volume_run"])))
    keys = [(str(r["formation_date"]), str(r["universe"])) for r in rows]
    if len(keys) != len(set(keys)) or set(keys) != {(f, u) for f in res["forms"] for u in rv.UNIVERSES} \
            or len(rows) != int(row["eligibility_rows"]):
        raise Stop("the volume publication does not hold each formation and universe once")
    pairs = [r for x in res["formations"] for r in rv.pair_payload(x["formation_date"], x["universe"], x["dup_evidence"])]
    for what, got, fields, n, sha in (
            ("eligibility rows as stored", rows, rv.ELIG_FIELDS, row["eligibility_rows"], row["eligibility_sha256"]),
            ("eligibility rows", rv.eligibility_payload(res["formations"]), rv.ELIG_FIELDS, row["eligibility_rows"], row["eligibility_sha256"]),
            ("split rows", rv.split_payload(res["split_rows"]), rv.SPLIT_FIELDS, row["splits_rows"], row["splits_sha256"]),
            ("duplicate pairs", pairs, rv.DUP_FIELDS, row["dup_pairs_rows"], row["dup_pairs_sha256"])):
        if len(got) != int(n) or rv.rows_digest(got, fields) != str(sha):
            raise Stop(f"the {what} do not come out as published")
    if forms_override is None and (len(res["forms"]) != len(rv.expected_months()) or len(rows) != 526
                                   or not all(rv.calendar_coverage(res["sessions"], res["forms"]).values())):
        raise Stop("the publication does not cover the registry's 263 formations")
    return res


class World(NamedTuple):
    forms: List[str]
    sessions: List[str]
    pools: Dict[Tuple[str, str], Pool]              # (formation, universe)
    left: Dict[Tuple[str, str], Dict[str, int]]     # candidates that cannot be ranked, by reason
    components: Dict[Tuple[str, str], Dict[str, int]]
    events: Dict[str, List[Event]]
    unresolved: Set[str]
    episodes: List[Dict[str, Any]]
    bound: Dict[str, Any]                           # what the report carries: runs, digests, provenance
    every: Optional[Dict[Tuple[str, str], Pool]] = None        # the pools when every stored bar counts (as_stored)
    decisions: Optional[Dict[str, int]] = None      # by universe: eligibility decisions that the definition changes


class Reading(NamedTuple):
    """What the pools of both definitions share."""
    forms: List[str]
    sessions: List[str]
    pos: Dict[str, int]
    first_of: Dict[str, str]                        # a formation -> the first session of its 63
    events: Dict[str, List[Event]]
    unresolved: Set[str]
    coverage: Dict[str, Any]
    quarantined: Set[str]


def assemble(what: Reading, cands: Dict[str, List[Dict[str, Any]]], evidence_of: Dict[Tuple[str, str], Sequence[Dict[str, Any]]],
             details: Callable[[Sequence[Tuple[str, str]]], List[Dict[str, Any]]], traded: bool = True
             ) -> Tuple[Dict[Tuple[str, str], Pool], Dict[Tuple[str, str], Dict[str, int]], Dict[Tuple[str, str], Dict[str, int]]]:
    """X2 to X4 on one reading's candidate rows, which it uses up: (the pools, the candidates that cannot be ranked by
    reason, the duplicate components). traded: the formation itself is a session of positive volume (the registry's
    definition); in the other reading any stored bar is enough."""
    forms, sessions, pos, first_of, events, unresolved, coverage, quarantined = what
    touch: Dict[Tuple[str, str], List[Event]] = {}
    need: Dict[str, List[str]] = {f: [] for f in forms}
    able: Dict[str, Set[str]] = {f: set() for f in forms}
    why: Dict[Tuple[str, str], str] = {}
    for f in forms:
        for c in cands[f]:
            sid = c["security_id"]
            if any(x not in coverage for x in c["codes"]):
                raise Stop("a candidate's code has no coverage record")          # absent is not incomplete
            k = pos.get(c["first_d"])                                              # a session of the bound calendar
            if k is None or not first_of[f] <= c["first_d"] <= f or c["upto"] is None or not rv.MIN_BARS <= c["upto"] <= pos[f] + 1 \
                    or not rv.MIN_TRADED <= c["n_valid"] <= min(c["upto"], pos[f] - k + 1):
                raise Stop("a candidate row does not meet the eligibility it stands for")
            if sid in quarantined:
                why[(f, sid)] = "identity"
            elif any(x in unresolved for x in c["codes"]):
                why[(f, sid)] = "unresolved_code"
            else:
                able[f].add(sid)
                ev, detail = touching(events, c["codes"], first_of[f], f)
                if ev:
                    touch[(f, sid)] = ev
                    if detail:
                        need[f].append(sid)

    def detail_of(batch: Sequence[str]) -> Dict[Tuple[str, str], List[Dict[str, Any]]]:
        """The daily windows of a few formations: read, used and released before the next ones."""
        want = [(f, s) for f in batch for s in need[f]]
        out: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
        if want:
            for r in details(want):
                out.setdefault((str(r["f"]), str(r["security_id"])), []).append(r)
        if set(out) != set(want):
            raise Stop("the daily detail does not hold exactly the windows asked for")
        return out

    batches: List[List[str]] = [[]]
    size = 0
    for f in forms:
        if batches[-1] and size + len(need[f]) > DETAIL_BATCH:
            batches.append([])
            size = 0
        batches[-1].append(f)
        size += len(need[f])
    pools: Dict[Tuple[str, str], Pool] = {}
    left: Dict[Tuple[str, str], Dict[str, int]] = {}
    comps: Dict[Tuple[str, str], Dict[str, int]] = {}
    for batch in batches:
        detail = detail_of(batch)
        for f in batch:
            window = set(sessions[pos[first_of[f]]:pos[f] + 1])
            made: Dict[str, Candidate] = {}
            for c in cands.pop(f):
                sid = c["security_id"]
                obs = detail.pop((f, sid), None)
                det = None
                if obs is not None:
                    days = [str(o["date"]) for o in obs]
                    if len(days) != c["n_valid"] or len(set(days)) != len(days) or not set(days) <= window or (traded and f not in days) \
                            or min(days) != c["first_d"] or {str(o["symbol"]) for o in obs} != set(c["codes"]):
                        raise Stop("a window's daily detail does not match its candidate row")
                    det = [(str(o["symbol"]), str(o["date"]), rv.stored_number(o["close"]) * rv.stored_number(o["volume"]))
                           for o in obs]
                made[sid] = Candidate(sid, c["symbol"], c["tier"], c["naive"], c["n_valid"], c["upto"], touch.get((f, sid), ()), det)
                if made[sid].value(lambda e: False) != c["naive"]:
                    raise Stop("a window's daily detail does not give its stored median")
            for uni, tiers in rv.UNIVERSES.items():
                key = (f, uni)
                here = {s: c for s, c in made.items() if c.tier in tiers}
                comp = components(evidence_of[key], here, able[f] & set(here))
                can = [c for s, c in here.items() if s in able[f]]
                pools[key] = Pool(can, comp)
                left[key] = {r: sum(1 for s in here if why.get((f, s)) == r) for r in ("identity", "unresolved_code")}
                left[key]["duplicate"] = sum(1 for c in can if c.sid in comp.out)
                comps[key] = comp.counts
    return pools, left, comps


def gather(t: Any, bound: Dict[str, Any], query: Callable[[str], List[Dict[str, Any]]], present: Callable[[str], bool],
           forms_override: Optional[Sequence[str]] = None, second: bool = False) -> World:
    """Everything the memberships need, read at the bound snapshot and checked against the volume publication.
    present: whether a table exists, as research_volume.bind_inputs takes it.
    second: also the pools under the other definition of an observation, for the registry's report of what it changes.
    forms_override is for tests on short synthetic archives only."""
    load_config()
    verified, verified_sha = rv.load_verified()
    got = query(sql_volume_run(t))
    if len(got) != 1:
        raise Stop("there is no complete volume publication")
    row = got[0]
    report = publication(row, bound, verified_sha, rv.check_duplicates())
    run, list_id = bound["identity"]["run"], bound["list_id"]
    own = query(sql_identity_bound(t, run))
    if len(own) != 1 or (str(own[0]["report_sha256"]), str(own[0]["config_sha256"])) != \
            (str(bound["identity"]["report_sha256"]), str(bound["identity"]["config_sha256"])):
        raise Stop("the identity publication is not the one the volume run saw")
    rests = provenance_of(t, bound, own[0], query, present, row["snapshot_at"])
    res = reproduce(t, bound, query, row, report, verified, forms_override)
    forms, cands, coverage = res["forms"], res["candidates"], res["coverage"]
    events, unresolved = states(res["split_rows"], coverage)
    pos = {d: i for i, d in enumerate(res["sessions"])}
    first_of = {f: res["sessions"][max(0, pos[f] - (rv.WINDOW - 1))] for f in forms}

    tier_of, label_of, quarantined, codes_of = rv.check_episodes(res["episodes"], bound)
    if set(quarantined) != set(res["quarantined_ids"]):
        raise Stop("the quarantined securities are not those of the publication")
    what = Reading(forms, res["sessions"], pos, first_of, events, unresolved, coverage, set(quarantined))
    was = {f: {c["security_id"] for c in cands[f]} for f in forms} if second else {}
    evidence_of = {(x["formation_date"], x["universe"]): x["dup_evidence"] for x in res["formations"]}
    pools, left, comps = assemble(what, cands, evidence_of, lambda want: query(sql_details(t, run, list_id, want)))
    every = decisions = None
    if second:
        traded: Dict[Tuple[str, str], int] = {}

        def ask(sql: str) -> List[Dict[str, Any]]:
            rows = query(as_stored(t, run, sql))
            for r in rows if "AS dgroup," in sql else ():
                if r.get("unknown_volume") not in (False, "false"):
                    raise Stop("a candidate's bar on its formation has no stored volume: the duplicate screen cannot place it")
                traded[(str(r["f"]), str(r["security_id"]))] = int(r["n_traded"])
            return rows
        again, _why, dup_rows = rv.read_candidates(t, run, list_id, ask, forms, tier_of, label_of, codes_of)
        for f in forms:                                             # the screen has used the observations; liquidity uses the trades
            for c in again[f]:
                c["n_valid"] = traded.pop((f, c["security_id"]))
        decisions = {u: sum(1 for f in forms for sid in was[f] ^ {c["security_id"] for c in again[f]} if tier_of[sid] in tiers)
                     for u, tiers in rv.UNIVERSES.items()}
        evidence_of = {(f, u): rv.screen_pairs(dup_rows.get(f, []), tier_of, tiers)["evidence"] for f in forms for u, tiers in rv.UNIVERSES.items()}
        every = assemble(what, again, evidence_of, lambda want: [r for r in ask(sql_details(t, run, list_id, want))
                                                                     if r["volume"] is not None and rv.stored_number(r["volume"]) > 0],
                         traded=False)[0]
    provenance = {"snapshot_at": bound["snapshot_at"], "volume_run": str(row["volume_run"]), "volume_report_sha256": str(row["report_sha256"]),
                  "volume_bound_sha256": str(row["bound_sha256"]), "volume_snapshot_at": instant(row["snapshot_at"]).isoformat(),
                  "volume_script_version": str(row["script_version"]), "eligibility_sha256": str(row["eligibility_sha256"]),
                  "splits_sha256": str(row["splits_sha256"]), "dup_pairs_sha256": str(row["dup_pairs_sha256"]),
                  "identity_run": run, "identity_report_sha256": str(own[0]["report_sha256"]),
                  "identity_config_sha256": str(own[0]["config_sha256"]), **rests,
                  "episodes_sha256": res["episodes_digest"], "coverage_sha256": res["coverage_digest"],
                  "raw_receipts": res["raw_receipts"], "accepted_bars": bound["accepted_bars"], "calendar": bound["calendar"],
                  "split_outcomes": bound["split_outcomes"], "list_id": list_id, "verified_sha256": verified_sha}
    return World(forms, res["sessions"], pools, left, comps, events, unresolved, res["episodes"], provenance, every, decisions)


# --------------------------------------------------------------------- the count report
def count_report(w: World, seats: int = SEATS, keep: Optional[Dict[Tuple[str, str, str], List[str]]] = None) -> Dict[str, Any]:
    """Counts only, no symbol: for each formation and universe the candidates, those left out and why, the names
    definitely in, definitely out and sensitive, and how many seats of the proxy each other scenario gives to
    another name. selection_sha256 binds what the run will select from: for every formation, universe and scenario,
    each member's security, canonical code and exact liquidity, which decides the ties (ChatGPT, on 9013ed23).
    keep, when given, receives those memberships, so that what is measured is what was counted and bound."""
    rows = []
    bind = hashlib.sha256()
    if set(w.pools) != {(f, u) for f in w.forms for u in rv.UNIVERSES} or len(w.pools) != len(w.forms) * len(rv.UNIVERSES):
        raise Stop("the count does not hold each formation and universe once")
    for f in w.forms:
        for uni in rv.UNIVERSES:
            pool = w.pools[(f, uni)]
            still = {c.sid: f"{c.sid} {c.code} {c.stored.numerator}/{c.stored.denominator}" for c in pool.cands if not c.events}
            sets: Dict[str, Set[str]] = {}
            for sc in SCENARIOS:
                got = pool.members(sc, seats)
                sets[sc] = {c.sid for c in got}
                if keep is not None:
                    keep[(f, uni, sc)] = sorted(sets[sc])
                lines = []
                for c in got:
                    line = still.get(c.sid)
                    if line is None:
                        v = c.value(lambda e: is_applied(e, sc))
                        line = f"{c.sid} {c.code} {v.numerator}/{v.denominator}"
                    lines.append(line)
                bind.update(f"{f}|{uni}|{sc}|{len(lines)}\n".encode("utf-8"))
                bind.update("\n".join(sorted(lines)).encode("utf-8") + b"\n")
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
    return {"study": "X", "config_sha256": CONFIG_SHA256, "script_version": __version__, "bound": w.bound,
            "formations": len(w.forms), "rows": rows, "scenarios": len(SCENARIOS), "selection_sha256": bind.hexdigest(),
            "events_by_year": dict(sorted(by.items())), "unresolved_codes": len(w.unresolved)}
