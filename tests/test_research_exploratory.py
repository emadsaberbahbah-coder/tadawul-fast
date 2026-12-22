"""scripts/research_exploratory.py 0.3.0 - study X, stages A and B: event states, memberships and the count report.

Synthetic names only. Every shortcut is checked against a plain exact reading written here from the registry's text.
E1 the registry is pinned   E2 near() and the states   E3 which codes are unresolved   E4 a candidate's value
E5 duplicate components     E6 the scenarios           E7 the ranking                  E8 the count by brute force
"""
from __future__ import annotations

import datetime as dt
import hashlib
import itertools
import json
import math
import random
import re
import sys
from fractions import Fraction as F
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import research_exploratory as rx  # noqa: E402
import research_volume as rv  # noqa: E402


def row(symbol="ZQA.US", date="2015-06-01", ratio="2/1", before="100/1", after="100/1", n=(40, 40), isolated=True,
        price=True, treatment="unverified", day="2026-12-17", coverage="complete", as_text=False):
    ev = {"n": list(n), "median": [before, after], "span": ["2015-04-01", "2015-07-28"], "isolated": isolated, "log_change": 0.0}
    return {"symbol": symbol, "date": date, "ratio": ratio, "coverage": coverage, "treatment": treatment,
            "price_match": price, "bars_day": day, "evidence": json.dumps(ev) if as_text else ev}


# --------------------------------------------------------------------------- E1
def test_e1_the_registry_and_its_parents_are_pinned(tmp_path):
    cfg = rx.load_config()
    for name in ("registry", "duplicates", "design"):
        path = ROOT / cfg["parents"][name]
        assert hashlib.sha256(path.read_bytes()).hexdigest() == cfg["parents"][name + "_sha256"], name
    assert cfg["X1_status"]["exploratory"] is True and cfg["X6_qualifies_for_the_paper_trial"]["b"]["draws_needed"] == 38
    other = tmp_path / "x.json"
    other.write_text(rx.CONFIG_PATH.read_text(encoding="utf-8").replace('"draws": 40', '"draws": 41'), encoding="utf-8")
    with pytest.raises(rx.Stop):
        rx.load_config(other)


# --------------------------------------------------------------------------- E2
def test_e2_near_is_the_logarithmic_rule():
    g = random.Random(7)
    for _ in range(4000):
        r = F(g.randint(1, 60), g.randint(1, 60))
        big = max(r, 1 / r)
        z = F(g.randint(1, 400), g.randint(1, 400))
        gap = min(0.25 * math.log(big), math.log(1.5)) - abs(math.log(z))
        if abs(gap) > 1e-9:
            assert rx.near(z, big) == (gap > 0), (r, z)


def test_e2_the_boundary_a_rounded_logarithm_misplaces():
    """ChatGPT on 001286ed: 8 for 1, medians 100 and 1,200; q / r is exactly 3/2 and counts."""
    e = rx.classify(row(ratio="8/1", before="100/1", after="1200/1"))
    assert e.state == "stored" and e.default is True
    assert rx.classify(row(ratio="8/1", before="100/1", after="1201/1")).state == "uncertain"
    assert rx.classify(row(ratio="8/1", before="100/1", after="150/1")).state == "applied"


@pytest.mark.parametrize("ratio, after, state", [
    ("2/1", "100/1", "applied"), ("2/1", "200/1", "stored"), ("2/1", "140/1", "uncertain"),
    ("2/1", "13/1", "uncertain"),                       # an eightfold fall after a split is near neither
    ("1/10", "100/1", "applied"), ("1/10", "10/1", "stored"), ("1/10", "35/1", "uncertain"),
    ("19/10", "100/1", "applied"), ("189/100", "100/1", "uncertain"), ("3/2", "100/1", "uncertain")])
def test_e2_states(ratio, after, state):
    assert rx.classify(row(ratio=ratio, after=after)).state == state
    assert rx.classify(row(ratio=ratio, after=after, as_text=True)).state == state


@pytest.mark.parametrize("change", [{"isolated": False}, {"n": (39, 40)}, {"n": (40, 12)}, {"price": False}, {"date": "2026-12-17"},
                                    {"ratio": "1281/500"}])
def test_e2_what_cannot_be_inferred_is_uncertain(change):
    if "n" in change:
        change = dict(change, before=None, after=None)
    e = rx.classify(row(**change))
    assert e.state == "uncertain"
    assert e.default is (not ({"price", "ratio"} & set(change)))    # the default: split-like and confirmed by the close


def test_e2_future_events_do_not_exist():
    assert rx.classify(row(date="2026-12-18")) is None
    ev, un = rx.states([row(date="2026-12-18")], {"ZQA.US": "complete"})
    assert ev == {} and un == set()


# --------------------------------------------------------------------------- E3
def test_e3_a_future_event_changes_nothing_even_when_unreadable():
    """ChatGPT on fd7695e9. An unreadable event on the day of the bars still leaves the code out."""
    cov = {"ZQA.US": "complete"}
    past = row(date="2015-06-01")
    ev, un = rx.states([past, row(date="2026-12-18", ratio=None, treatment="unreadable")], cov)
    assert un == set() and [e.date for e in ev["ZQA.US"]] == ["2015-06-01"]
    ev, un = rx.states([past, row(date="2026-12-17", ratio=None, treatment="unreadable")], cov)
    assert un == {"ZQA.US"} and ev == {}
    for bad in ([past, dict(past, date="2026-12-18"), dict(past, date="2026-12-18")], [dict(past, coverage="unknown")]):
        with pytest.raises(rx.Stop):                                               # keys and coverage come first
            rx.states(bad, cov)


def test_e3_an_empty_list_is_not_a_missing_one():
    ev, un = rx.states([row("ZQA.US"), row("ZQC.US", ratio=None, treatment="unreadable"), row("ZQC.US", date="2016-01-04")],
                       {"ZQA.US": "complete", "ZQB.US": "complete", "ZQC.US": "complete", "ZQD.US": "unknown"})
    assert set(ev) == {"ZQA.US"} and un == {"ZQC.US", "ZQD.US"}
    with pytest.raises(rx.Stop):
        rx.states([row("ZQZ.US")], {"ZQA.US": "complete"})
    with pytest.raises(rx.Stop):
        rx.states([row(), row()], {"ZQA.US": "complete"})


# --------------------------------------------------------------------------- E4
def event(code, date, ratio, state="uncertain", default=False):
    return rx.Event(code, date, F(ratio), state, default)


def test_e4_one_factor_or_the_whole_window():
    late = [event("A", "2020-01-02", "2/1"), event("A", "2021-01-04", "1/10")]
    ev, detail = rx.touching({"A": late}, ["A"], "2015-01-02", "2015-03-31")
    assert ev == late and detail is False
    c = rx.Candidate("SA", "A", 1, F(1000), 63, 300, ev)
    assert c.value(lambda e: False) == 1000 and c.value(lambda e: True) == F(1000) / (F(2) * F(1, 10))
    assert c.bounds() == (F(500), F(10000))
    assert rx.touching({"A": late}, ["A"], "2020-01-02", "2020-03-31")[0] == late[1:]       # dated on the first observation
    assert rx.touching({"A": late}, ["A"], "2020-01-01", "2020-03-31")[1] is True           # inside the window
    assert rx.touching({"A": late}, ["A", "B"], "2015-01-02", "2015-03-31")[1] is True      # two codes
    assert rx.touching({}, ["A", "B"], "2015-01-02", "2015-03-31") == ([], False)


def test_e4_an_event_inside_the_window_against_a_plain_reading():
    g = random.Random(3)
    for _ in range(60):
        days = [f"2015-01-{d:02d}" for d in range(1, 29)] + [f"2015-02-{d:02d}" for d in range(1, 29)] + \
               [f"2015-03-{d:02d}" for d in range(1, 8)]
        n = g.randint(50, 63)
        obs = sorted(g.sample(days, n))
        detail = [(g.choice("AB"), d, F(g.randint(1, 10 ** 6), 100)) for d in obs]
        evs = [event(g.choice("AB"), g.choice(days + ["2016-01-04"]), g.choice(["2/1", "1/10", "3/2", "104/100"])) for _ in range(3)]
        evs = list({e.key: e for e in evs}.values())
        c = rx.Candidate("S", "A", 1, F(1), n, 300, evs, detail)
        seen = []
        for on in itertools.product([False, True], repeat=len(evs)):
            pick = dict(zip([e.key for e in evs], on))
            vals = []
            for code, d, dv in detail:
                for e in evs:
                    if pick[e.key] and e.code == code and e.date > d:
                        dv = dv / e.ratio
                vals.append(dv)
            want = sorted([F(0)] * (63 - n) + vals)[31]
            assert c.value(lambda e: pick[e.key]) == want
            seen.append(want)
        assert c.bounds() == (min(seen), max(seen))


def test_e4_a_short_detail_is_refused():
    with pytest.raises(rx.Stop):
        rx.Candidate("S", "A", 1, F(1), 51, 300, [event("A", "2015-02-02", "2/1")], [("A", "2015-01-02", F(1))])


# --------------------------------------------------------------------------- E5
def pair(a, b, kind="exact", comp=None):
    return {"s1": min(a, b), "s2": max(a, b), "classification": kind, "component": comp}


def plain(sid, v, upto=300, code=None, events=()):
    return rx.Candidate(sid, code or sid + ".US", 1, F(v), 63, upto, events)


def test_e5_one_seat_only_when_every_pair_is_exact():
    pool = {s: plain(s, 10, upto) for s, upto in (("A", 300), ("B", 500), ("C", 500), ("D", 400), ("E", 400), ("F", 1), ("G", 9), ("H", 9))}
    evidence = [pair("A", "B", comp="A"), pair("A", "C", comp="A"), pair("B", "C", comp="A"),           # a full triangle
                pair("D", "E", comp="D"), pair("E", "F", comp="D"),                                     # D-F is not a pair
                pair("G", "H", "indeterminate", comp="G"), pair("A", "D", "mismatched")]
    c = rx.components(evidence, pool, set(pool))
    assert c.seats == {"B": frozenset("ABC")}                       # the longest history, then the first by code
    assert c.out == frozenset("ACDEFGH") and c.counts == {"complete": 1, "with_representative": 1, "quarantined": 2, "securities": 8}
    assert rx.components(evidence, pool, set(pool) - {"B"}).seats == {"C": frozenset("ABC")}
    none = rx.components(evidence, pool, {"D"})
    assert none.seats == {} and none.out == frozenset("ABCDEFGH") and none.counts["complete"] == 1 and none.counts["with_representative"] == 0
    with pytest.raises(rx.Stop):
        rx.components([pair("A", "Z", comp="A")], pool, set(pool))


# --------------------------------------------------------------------------- E6
def test_e6_the_scenarios():
    up = [event("A", "2015-06-01", "2/1", s, d) for s, d in (("applied", True), ("stored", True), ("uncertain", True), ("uncertain", False))]
    assert [rx.is_applied(e, "proxy") for e in up] == [True, False, True, False] == [rx.is_applied(e, "S3") for e in up]
    assert [rx.is_applied(e, "S1") for e in up] == [True] * 4 and [rx.is_applied(e, "S2") for e in up] == [False] * 4
    for k in (1, 40):
        want = hashlib.sha256(f"20261222|{k}|event|A|2015-06-01".encode()).digest()[0] & 1
        assert [rx.is_applied(e, f"draw{k}") for e in up] == [True, False, bool(want), bool(want)]
    ids = ["SB", "SA"]
    assert [rx.seat_kept(ids, s) for s in ("proxy", "S1", "S2", "S3")] == [True, True, True, False]
    want = hashlib.sha256(b"20261222|7|dup|SA,SB").digest()[0] & 1
    assert rx.seat_kept(ids, "draw7") is bool(want) and rx.component_key(ids) == "dup|SA,SB"
    for bad in ("draw0", "draw41", "drawx", "S4"):
        with pytest.raises(rx.Stop):
            rx.is_applied(up[0], bad)                                # a known state does not hide an unknown scenario
        with pytest.raises(rx.Stop):
            rx.Pool([plain("SA", 1)], rx.Components({}, frozenset(), {})).members(bad)
    assert len(rx.SCENARIOS) == 44 == len(set(rx.SCENARIOS))
    ones = sum(rx.bit(k, f"event|C{i}|2015-06-01") for k in range(1, 41) for i in range(200))
    assert 3800 < ones < 4200                                        # a fair coin over 8,000 choices


# --------------------------------------------------------------------------- E7
def test_e7_the_ranking_is_the_exact_one():
    g = random.Random(11)
    for _ in range(40):
        n = g.randint(5, 60)
        base = [F(g.randint(1, 8), 3) for _ in range(n)]              # many ties
        near = [b + F(g.choice([0, 0, 1]), 10 ** 25) for b in base]   # and differences no float64 sees
        cands = [plain(f"S{i}", v, code=f"Z{g.randint(0, 9)}{i:02d}") for i, v in enumerate(near)]
        seats = g.randint(1, n + 2)
        got = rx.Pool(cands, rx.Components({}, frozenset(), {})).members("proxy", seats)
        want = sorted(cands, key=lambda c: (-c.stored, c.code))[:seats]
        assert {c.sid for c in got} == {c.sid for c in want}


def world(g, n):
    evs = lambda i: [event(f"Z{i:02d}", f"20{16 + k}-01-04", g.choice(["2/1", "1/2", "11/10"]), "uncertain", g.random() < 0.5)
                     for k in range(g.choice([0, 0, 0, 1, 2]))]
    cands = [plain(f"S{i:02d}", F(g.randint(1, 40)), upto=g.randint(253, 260), code=f"Z{i:02d}", events=evs(i)) for i in range(n)]
    pool = {c.sid: c for c in cands}
    ids = sorted(pool)
    evidence = [pair(ids[0], ids[1], comp=ids[0])] if g.random() < 0.6 else []
    if n > 5 and g.random() < 0.3:
        evidence.append(pair(ids[2], ids[3], "indeterminate", comp=ids[2]))
    return cands, rx.components(evidence, pool, set(pool))


def by_hand(cands, comp, applied, kept, seats):
    left = []
    for c in cands:
        if c.sid in comp.out or (c.sid in comp.seats and not kept[c.sid]):
            continue
        v = c.stored
        for e in c.events:
            if applied[e.key]:
                v = v / e.ratio
        left.append((-v, c.code, c.sid))
    return {s for _, _, s in sorted(left)[:seats]}


def test_e7_every_scenario_against_a_plain_reading():
    g = random.Random(5)
    for _ in range(25):
        cands, comp = world(g, 12)
        for sc in rx.SCENARIOS:
            got, liq = rx.members(cands, comp, sc, seats=5)
            applied = {e.key: rx.is_applied(e, sc) for c in cands for e in c.events}
            kept = {r: rx.seat_kept(ids, sc) for r, ids in comp.seats.items()}
            want = by_hand(cands, comp, applied, kept, 5)
            assert {c.sid for c in got} == want == set(liq), sc
            assert not (want & comp.out)


# --------------------------------------------------------------------------- E8
def test_e8_the_count_against_every_possible_membership():
    g = random.Random(9)
    seen = 0
    for _ in range(120):
        cands, comp = world(g, 8)
        keys = sorted({e.key for c in cands for e in c.events})
        reps = sorted(comp.seats)
        if len(keys) + len(reps) > 9:
            continue
        ever, always = set(), None
        for on in itertools.product([False, True], repeat=len(keys)):
            for kp in itertools.product([False, True], repeat=len(reps)):
                m = by_hand(cands, comp, dict(zip(keys, on)), dict(zip(reps, kp)), 3)
                ever |= m
                always = m if always is None else always & m
        pool = [c for c in cands if c.sid not in comp.out]
        assert rx.certainty(cands, comp, seats=3) == {"eligible": len(pool), "in": len(always), "out": len(pool) - len(ever),
                                                      "sensitive": len(ever) - len(always)}
        seen += 1
    assert seen >= 100


def test_e8_a_tie_that_the_code_decides_is_certain():
    """ChatGPT on fd7695e9: two equal names and one seat were counted as two sensitive ones."""
    none = rx.Components({}, frozenset(), {})
    want = {"eligible": 2, "in": 1, "out": 1, "sensitive": 0}
    assert rx.certainty([plain("SA", 5), plain("SB", 5)], none, seats=1) == want
    assert rx.certainty([plain("SA", 5), plain("SB", F(5) + F(1, 10 ** 25))], none, seats=1) == want


def test_e8_edges():
    c = [plain(f"S{i}", 10 - i) for i in range(4)]
    none = rx.Components({}, frozenset(), {})
    assert rx.certainty(c, none, seats=2) == {"eligible": 4, "in": 2, "out": 2, "sensitive": 0}
    assert rx.certainty(c, none, seats=9) == {"eligible": 4, "in": 4, "out": 0, "sensitive": 0}
    assert rx.certainty([], none) == {"eligible": 0, "in": 0, "out": 0, "sensitive": 0}
    rep = rx.Components({"S0": frozenset({"S0", "S9"})}, frozenset(), {})
    assert rx.certainty(c, rep, seats=2) == {"eligible": 4, "in": 1, "out": 1, "sensitive": 2}     # S0 may be absent


def test_the_source_prints_nothing_and_reads_no_price_path():
    src = (ROOT / "scripts" / "research_exploratory.py").read_text(encoding="utf-8")
    code = src.split('"""', 2)[2]
    assert "print(" not in code and code.count("adj_close") == rx.ANY_BAR.count("adj_close") == 1       # whether a quiet bar has a price, never which
    held = [ln for ln in code.split("\n") if "delisted" in ln]                     # only the clearance's counts, never a choice of names
    assert len(held) == 2 and all('c["delisted"]' in ln for ln in held)


# --------------------------------------------------------------------------- E9: the gathering on a synthetic archive
sys.path.insert(0, str(ROOT / "tests"))
import test_research_volume as tv  # noqa: E402


def reconciliation(list_id, **stock):
    """A reconciliation as research_reconcile stores it: its report cut to what blocks_of and study X read."""
    row = dict({"tier": 1, "delisted": "false", "no_data": 0, "names": 10, "ok": 9, "unreadable": 1, "failed": 0, "other": 0, "not_read": 0, "ok_empty": 0}, **stock)
    clean = {k: 0 for k in rv.rr.INTEGRITY_BLOCKING}
    rep = {"made_at": "2026-12-18T05:49:10Z", "snapshot_at": "2026-12-18 05:48:00.000000+00", "list_id": list_id, "coverage": {"stocks": [row], "funds": dict(row, unreadable=0, failed=0, not_read=0)},
           "integrity": [dict(clean, ok_nonempty=5, ok_fetches=5)], "identity": {"isin_groups": 3, "names": row["names"]}}
    rep["blocks"] = rv.rr.blocks_of(rep)
    text = json.dumps(rep, sort_keys=True)
    return {"reconciled_at": "2026-12-18 05:49:10+00", "snapshot_at": "2026-12-18 05:48:00.000000+00", "list_id": list_id,
            "blocks": ",".join(rv.rr.blocks_of(rep)), "report": text, "report_sha256": rv.sha_text(text)}


class EveryBar(tv.Archive):
    """The same archive read with every stored bar that has a close and a return price, also outside a code's own first
    and last trade. A volume can be missing (None): then it equals nothing."""

    def picks(self):
        by, roles = {}, {e["symbol"]: e for e in self.eps}
        for sym, rs in self.rows.items():
            e = roles[sym]
            if e["role"] not in ("canonical", "sole") and not e.get("combined"):
                continue
            pref, own = (0 if e["role"] in ("canonical", "sole") else 1), [r["date"] for r in rs if r["close"] > 0 and (r["volume"] or 0) > 0]
            lo = e["valid_from"] if e.get("valid_from") and e["valid_from"] > min(own) else "0001-01-01"
            hi = e["valid_to"] if e.get("valid_to") and e["valid_to"] < max(own) else "9999-12-31"
            for r in rs:
                if r["close"] > 0 and ((r["volume"] or 0) > 0 or (r["adj_close"] or 0) > 0) and lo <= r["date"] <= hi:
                    key = (e["security_id"], r["date"])
                    if key not in by or (pref, sym) < by[key][0]:
                        by[key] = ((pref, sym), dict(r, symbol=sym, security_id=e["security_id"]))
        out = {}
        for (sid, _d), (_, r) in sorted(by.items()):
            out.setdefault(sid, []).append(r)
        return out

    def windows(self, f):
        S, res = tv.SESSIONS, []
        lo = S[max(0, S.index(f) - 62)]
        for sid, rs in self.picks().items():
            w = [r for r in rs if lo <= r["date"] <= f]
            traded = [r for r in w if (r["volume"] or 0) > 0]
            on = [r for r in w if r["date"] == f]
            if not traded:
                continue
            upto, n = sum(1 for r in rs if r["date"] <= f), len(traded)
            dv = sorted(F(repr(r["close"])) * F(repr(r["volume"])) for r in traded)
            naive = F(0) if 63 - n >= 32 else dv[31 - (63 - n)]
            reason = "no_bar" if not on else "history" if upto < 253 else "price" if on[0]["close"] < 5 else "traded" if n < 50 else "candidate"
            res.append({"f": f, "security_id": sid, "tier": self.tier_of(sid), "codes": sorted({r["symbol"] for r in traded}), "n_valid": len(w), "n_traded": n,
                        "unknown_volume": bool(on) and on[0]["volume"] is None,
                        "first_d": traded[0]["date"], "close_f": on[0]["close"] if on else None, "upto_f": upto, "naive": naive, "reason": reason,
                        "obs": w, "vol_f": on[0]["volume"] if on else None})
        keys = sorted({(w["close_f"], w["vol_f"] or 0) for w in res if w["reason"] == "candidate"})
        for w in res:
            w["dgroup"] = keys.index((w["close_f"], w["vol_f"] or 0)) + 1 if w["reason"] == "candidate" else None
        return res


class Published:
    """tv's archive after a volume run has published in it, answering study X's own queries too."""

    def __init__(self, monkeypatch, tmp_path, arc=None, **stock):
        self.arc = arc or tv.world()
        self.arc.verified = None
        for i in range(10 - len(self.arc.eps)):                       # ten names, nine of them with an accepted fetch
            self.arc.eps.append({"security_id": f"RSX{i}", "symbol": f"ZQX{i}.US", "role": "sole", "status": "single", "combined": None, "tier": 3,
                                 "valid_from": None, "valid_to": None})
        self.recon = reconciliation(tv.LIST, **stock)
        self.arc.bound = dict(self.arc.bound, snapshot_at="2026-12-18 06:40:00.000000+00", notices={"n": 0, "digest": rv.sha_text("")}, reconcile={
            "reconciled_at": self.recon["reconciled_at"], "snapshot_at": self.recon["snapshot_at"],
            "report_sha256": self.recon["report_sha256"], "blocks": self.recon["blocks"].split(",")})
        self.said = {"snapshot_at": "2026-12-18 06:40:00.000000+00", "decided_at": "2026-12-18T06:41:10Z", "config_sha256": rv.ri.CONFIG_SHA256,
                     "registry_sha256": "g" * 64, "script_version": "1.0.3"}
        self.arc.ireport = lambda real=self.arc.ireport: dict(real(), **self.said)      # what the identity report says of itself
        rc, self.report = tv.run(monkeypatch, self.arc, tmp_path, "--write")
        assert rc == 0
        rows = {}
        for table, rs in self.arc.loads:
            rows.setdefault(table, []).extend(rs)
        self.run_row, self.elig = dict(rows[rv.TABLE_RUNS][0]), [dict(r) for r in rows[rv.TABLE_ELIG]]
        self.arc.tables |= {rv.TABLE_RUNS}
        self.changed, self.details = {}, 0
        self.every = EveryBar(self.arc.eps, self.arc.cov, self.arc.events, self.arc.raw, getattr(self.arc, "every_rows", self.arc.rows),
                              self.arc.bound, self.arc.tables)
        self.own = {"registry_sha256": "g" * 64, "script_version": "1.0.3", "config_sha256": rv.ri.CONFIG_SHA256,
                    "snapshot_at": "2026-12-18T06:40:00.000000Z", "decided_at": "2026-12-18T06:41:10.250000Z"}

    def query(self, sql):
        if f".{rv.TABLE_RUNS}` AS r" in sql:
            return [dict(self.run_row)] if self.run_row else []
        if f".{rv.TABLE_ELIG}` AS x" in sql:
            return [{k: r[k] for k in rv.ELIG_FIELDS} for r in self.elig]
        if "SELECT r.bound, r.report, r.report_sha256, r.config_sha256" in sql:
            t, b = rv.bind_inputs(self.arc.query, "p", "d", self.arc.present)
            return [dict(self.own, bound=json.dumps(self.arc.bound), report=json.dumps(self.arc.ireport()), report_sha256=b["identity"]["report_sha256"])]
        if f".{rv.rr.TABLE_RECON}` AS rc" in sql:
            return [dict(self.recon)] if self.recon and f"'{self.recon['report_sha256']}'" in sql else []
        if "ARRAY<STRUCT<f DATE, security_id STRING>>" in sql:
            self.details += 1
            out = []
            for f, sid in re.findall(r"\('(\d{4}-\d{2}-\d{2})', '([A-Za-z0-9]+)'\)", sql):
                for w in (self.every if sql.startswith(rx.EVERY) else self.arc).windows(f):
                    if w["security_id"] == sid:
                        out += [{"f": f, "security_id": sid, "symbol": o["symbol"], "date": o["date"], "close": o["close"],
                                 "volume": o["volume"]} for o in w["obs"]]
            return self.changed.get("detail", lambda x: x)(out)
        got = (self.every if sql.startswith(rx.EVERY) else self.arc).query(sql)
        for mark, change in self.changed.items():
            if mark in sql:
                got = change(got)
        return got

    def gather(self, forms=tv.FORMS, second=False):
        t, bound = rv.bind_inputs(self.query, "p", "d", self.arc.present)
        return rx.gather(t, bound, self.query, self.arc.present, forms_override=forms, second=second)


def test_e9_the_memberships_of_a_whole_archive(monkeypatch, tmp_path):
    p = Published(monkeypatch, tmp_path)
    w = p.gather()
    assert w.forms == tv.FORMS and w.unresolved == {"ZQC.US"} and len(w.pools) == 4
    early, late = tv.FORMS
    main = {c.code: c for c in w.pools[(late, "MAIN")].cands}
    assert set(main) == {"ZQA.US", "ZQE.US"}                                    # tier 1, resolved, not quarantined
    assert w.left[(late, "MAIN")] == {"identity": 1, "unresolved_code": 1, "duplicate": 0}
    assert {c.code for c in w.pools[(late, "WIDE")].cands} == {"ZQA.US", "ZQB.US", "ZQE.US"}
    a = main["ZQA.US"]                                                          # its 2 for 1 split falls inside the window
    split = p.arc.events[0]["date"]
    obs = next(x for x in p.arc.windows(late) if x["security_id"] == "RSA")["obs"]
    dv = [F(repr(o["close"])) * F(repr(o["volume"])) for o in obs]
    assert a.value(lambda e: False) == a.stored == sorted(dv)[31]
    assert a.value(lambda e: True) == sorted(x / 2 if o["date"] < split else x for x, o in zip(dv, obs))[31]
    before = {c.code: c for c in w.pools[(early, "MAIN")].cands}["ZQA.US"]      # and after the whole earlier one
    assert before.detail is None and before.value(lambda e: True) == before.stored / 2
    assert w.events["ZQA.US"][0].state == "applied"                             # the stored volume does not move
    for k in ("volume_run", "identity_run", "identity_report_sha256", "identity_bound_sha256", "reconcile", "episodes_sha256",
              "coverage_sha256", "raw_receipts", "accepted_bars", "calendar", "split_outcomes", "snapshot_at"):
        assert w.bound[k], k


def test_e9_the_count_report(monkeypatch, tmp_path):
    p = Published(monkeypatch, tmp_path)
    rep = rx.count_report(p.gather(), seats=2)
    assert len(rep["rows"]) == 4 and rep["scenarios"] == 44 and rep["unresolved_codes"] == 1
    for r in rep["rows"]:
        c = r["certainty"]
        assert c["eligible"] == c["in"] + c["out"] + c["sensitive"] and r["seats"] == 2 and r["moved"]["S3"] == 0
    assert rep["events_by_year"][p.arc.events[0]["date"][:4]] == {"applied": 1, "stored": 0, "uncertain": 0, "default_applied": 0}
    text = json.dumps(rep)
    assert "ZQ" not in text and "RSA" not in text                               # counts only
    assert rx.count_report(p.gather(), seats=2) == rep
    assert rx.count_report(p.gather(), seats=1)["selection_sha256"] != rep["selection_sha256"]


def test_e9_the_digest_binds_what_decides_a_tie():
    """ChatGPT on 9013ed23: the same names with another proxy liquidity reverse a tie and left the report unchanged."""
    def report(ratio):
        e = rx.Event("ZQA.US", "2020-01-02", F(ratio), "applied", True)
        c = [rx.Candidate("SA", "ZQA.US", 1, F(2000000), 63, 300, [e]), rx.Candidate("SB", "ZQB.US", 1, F(1500000), 63, 300)]
        pools = {("2015-03-31", u): rx.Pool(c, rx.Components({}, frozenset(), {})) for u in rv.UNIVERSES}
        none = {("2015-03-31", u): {} for u in rv.UNIVERSES}
        return rx.count_report(rx.World(["2015-03-31"], [], pools, none, none, {}, set(), [], {}), seats=2)
    one, two = report("2/1"), report("1/1")
    assert one["selection_sha256"] != two["selection_sha256"]
    one.pop("selection_sha256"), two.pop("selection_sha256")
    assert one["rows"] == two["rows"]


def test_e9_windows_are_read_in_batches_and_released(monkeypatch, tmp_path):
    p = Published(monkeypatch, tmp_path)
    want = rx.count_report(p.gather(), seats=2)
    p.details = 0
    monkeypatch.setattr(rx, "DETAIL_BATCH", 1)
    assert rx.count_report(p.gather(), seats=2) == want and p.details >= 1


def rebind(row, key, change):
    """A publication whose text was changed together with its digest."""
    x = json.loads(row[key])
    change(x)
    row[key] = json.dumps(x)
    row[key + "_sha256"] = rv.sha_text(row[key])


@pytest.mark.parametrize("fault, words", [
    ("report", "report does not match"), ("bound", "bound does not match"), ("identity", "newest identity"), ("splits", "split rows"),
    ("pairs", "duplicate pairs"), ("elig_sha", "eligibility rows as stored"), ("elig_row", "eligibility rows as stored"),
    ("elig_twice", "each formation and universe once"), ("elig_missing", "each formation and universe once"), ("drift", "drift"),
    ("input", "input changed since the volume publication: accepted_bars"), ("other_inputs", "other inputs"),
    ("identity_report", "input changed since the volume publication: identity"), ("version", "a version study X does not rest on"),
    ("verified", "other conventions"), ("duplicates", "other conventions"), ("receipts", "as published: raw_receipts"),
    ("coverage", "as published: coverage_sha256"), ("episodes", "as published: episodes_sha256"),
    ("incomplete", "is not complete"), ("none", "no complete volume")])
def test_e9_a_changed_publication_counts_nothing(monkeypatch, tmp_path, fault, words):
    p = Published(monkeypatch, tmp_path)
    r = p.run_row
    if fault == "report":
        r["report"] += " "
    elif fault == "bound":
        r["bound_sha256"] = "0" * 64
    elif fault == "identity":
        r["identity_run"] = "ri-20261218T063700Z-0000abce"
    elif fault == "splits":
        r["splits_sha256"] = "0" * 64
    elif fault == "pairs":
        r["dup_pairs_rows"] = 1
    elif fault == "elig_sha":
        r["eligibility_sha256"] = "0" * 64
    elif fault == "elig_row":
        p.elig[0]["clear"] = not p.elig[0]["clear"]
    elif fault == "elig_twice":
        p.elig.insert(0, dict(p.elig[1], counts="{}"))
    elif fault == "elig_missing":
        p.elig.pop()
    elif fault == "none":
        p.run_row = None
    elif fault in ("input", "other_inputs", "identity_report"):
        rebind(r, "bound", {"input": lambda b: b["accepted_bars"].update(n=8), "other_inputs": lambda b: b.pop("names"),
                            "identity_report": lambda b: b["identity"].update(report_sha256="0" * 64)}[fault])
    else:
        rebind(r, "report", {"drift": lambda x: x.update(drift=["split_outcomes"]), "version": lambda x: x.update(script_version="1.2.1"),
                             "verified": lambda x: x.update(verified_sha256="0" * 64), "duplicates": lambda x: x.update(duplicates_sha256="0" * 64),
                             "receipts": lambda x: x["raw_receipts"].update(n=1), "coverage": lambda x: x.update(coverage_sha256="0" * 64),
                             "episodes": lambda x: x.update(episodes_sha256="0" * 64), "incomplete": lambda x: x.update(complete=False)}[fault])
    with pytest.raises((rx.Stop, rv.Stop)) as e:
        p.gather()
    assert words in str(e.value), str(e.value)


@pytest.mark.parametrize("fault, words", [
    ("arbitrary", "not stored once"), ("none", "not stored once"), ("text", "does not match its SHA-256"), ("integrity", "open items"),
    ("unread", "open items"), ("blocks", "open items are not those"), ("date", "date or open items"), ("list", "another names list"),
    ("fewer_names", "names and the accepted fetches"), ("fewer_fetches", "names and the accepted fetches"), ("identity_names", "names and the accepted fetches"),
    ("own_blocks", "open items are not those"), ("own_time", "own times"), ("later", "own times"),
    ("notice", "identity notices"), ("notice_digest", "identity notices"), ("notice_table", "identity notices"), ("bound", "volume run saw")])
def test_e9_the_reconciliation_is_verified_not_repeated(monkeypatch, tmp_path, fault, words):
    """ChatGPT on 986b85e3: a binding with an open integrity item, or any non-empty object, still gave a report."""
    p = Published(monkeypatch, tmp_path, **{"integrity": {"ok_empty": 1}, "unread": {"not_read": 2}, "fewer_names": {"names": 23},
                                            "fewer_fetches": {"ok": 21}}.get(fault, {}))
    was = p.arc.bound
    if fault in ("identity_names", "own_blocks", "own_time", "later"):       # a report changed together with every digest of it
        rep = json.loads(p.recon["report"])
        {"identity_names": lambda: rep["identity"].update(names=7), "own_blocks": lambda: rep.update(blocks=[]),
         "own_time": lambda: rep.update(made_at="2026-12-17T05:49:10Z"), "later": lambda: rep.update(snapshot_at="2026-12-18 07:48:00.000000+00")}[fault]()
        if fault == "later":
            p.recon["snapshot_at"] = was["reconcile"]["snapshot_at"] = rep["snapshot_at"]
        p.recon["report"] = json.dumps(rep, sort_keys=True)
        p.recon["report_sha256"] = was["reconcile"]["report_sha256"] = rv.sha_text(p.recon["report"])
    if fault == "text":
        p.recon["report"] += " "
    elif fault == "none":
        p.recon = None
    elif fault == "blocks":
        was["reconcile"]["blocks"] = []
    elif fault == "date":
        p.recon["snapshot_at"] = "2026-12-19 05:48:00.000000+00"
    elif fault == "list":
        p.recon["list_id"] = "rl-20200101T000000Z-00000000"
    elif fault == "arbitrary":
        was["reconcile"] = {"report_sha256": "7" * 64, "anything": "ZQSECRET"}
    elif fault in ("notice", "notice_digest"):
        was["notices"] = {"notice": {"n": 1, "digest": rv.sha_text("")}, "notice_digest": {"n": 0, "digest": "0" * 64}}[fault]
    elif fault == "notice_table":
        p.arc.tables |= {rv.ri.TABLE_NOTICES}
    if fault != "bound":                                    # the volume run saw the same faulty binding
        text = rv.sha_text(json.dumps(was))
        rebind(p.run_row, "bound", lambda b: b["identity"].update(bound_sha256=text))
    else:
        real = p.query
        monkeypatch.setattr(p, "query", lambda sql: [dict(r, bound=r["bound"] + " ") for r in real(sql)]
                            if "SELECT r.bound, r.report, r.report_sha256, r.config_sha256" in sql else real(sql))
    with pytest.raises(rx.Stop) as e:
        p.gather()
    assert words in str(e.value), str(e.value)


def test_e9_the_publication_is_bound_with_its_own_instant(monkeypatch, tmp_path):
    """ChatGPT on e3b19ba8: another snapshot in the volume publication's binding gave the same count report."""
    p = Published(monkeypatch, tmp_path)
    got = p.gather().bound
    assert got["volume_bound_sha256"] == p.run_row["bound_sha256"] and got["volume_snapshot_at"] != got["snapshot_at"]
    first = dict(p.run_row)
    rebind(p.run_row, "bound", lambda b: b.update(snapshot_at="2026-12-18 05:00:00.000000+00"))
    with pytest.raises(rx.Stop) as e:
        p.gather()
    assert "own times" in str(e.value)
    p.run_row = dict(first, snapshot_at="2030-01-01T00:00:00Z")
    for key in ("bound", "report"):
        rebind(p.run_row, key, lambda b: b.update(snapshot_at="2030-01-01 00:00:00.000000+00"))
    with pytest.raises(rx.Stop):                                        # after the instant everything is read at
        p.gather()
    p.run_row = dict(first, decided_at="2026-12-19T00:00:00Z")
    with pytest.raises(rx.Stop):
        p.gather()


@pytest.mark.parametrize("fault", ["later", "row_snapshot", "row_decided", "registry", "version", "report"])
def test_e9_the_identity_run_says_one_thing_and_comes_first(monkeypatch, tmp_path, fault):
    """ChatGPT on fa86cf98: a volume publication of December 2026 rested on an identity run of 2030."""
    p = Published(monkeypatch, tmp_path)
    if fault == "later":                                    # consistent in itself, and later than what rests on it
        late = "2030-01-01 00:00:00.000000+00"
        p.arc.bound["snapshot_at"] = p.said["snapshot_at"] = p.own["snapshot_at"] = late
        text, bound = rv.sha_text(json.dumps(p.arc.ireport())), rv.sha_text(json.dumps(p.arc.bound))
        rebind(p.run_row, "bound", lambda b: b["identity"].update(report_sha256=text, bound_sha256=bound))
    elif fault == "report":
        real = p.query
        monkeypatch.setattr(p, "query", lambda sql: [dict(r, report=r["report"] + " ") for r in real(sql)] if "SELECT r.bound, r.report, r.rep" in sql else real(sql))
    else:
        p.own.update({"row_snapshot": {"snapshot_at": "2026-12-18T06:39:00Z"}, "row_decided": {"decided_at": "2026-12-18T06:59:00Z"},
                      "registry": {"registry_sha256": "h" * 64}, "version": {"script_version": "9.9.9"}}[fault])
    with pytest.raises(rx.Stop) as e:
        p.gather()
    assert {"later": "later than the volume", "report": "does not match its SHA-256"}.get(fault, "do not say the same") in str(e.value), str(e.value)


def quiet_world():
    """tv's world with stored bars without a trade: ZQB has one on the second formation, ZQE's gap and ZQA's day before
    its split are filled, and ZQB, whose trades stop there, goes on being quoted."""
    arc = tv.world()
    S, late = tv.SESSIONS, tv.FORMS[1]
    k = S.index(late)
    for r in arc.rows["ZQB.US"]:
        if r["date"] >= S[k]:
            r["volume"] = 0.0
    have = {r["date"] for r in arc.rows["ZQE.US"]}
    arc.rows["ZQE.US"] = sorted(arc.rows["ZQE.US"] + [{"date": d, "close": 25.0, "adj_close": 25.0, "volume": 0.0} for d in S if d not in have],
                                key=lambda r: r["date"])
    for e in arc.eps:
        own = [r["date"] for r in arc.rows[e["symbol"]] if r["close"] > 0 and r["volume"] > 0]
        e.update(valid_from=min(own), valid_to=max(own))
    return arc


def test_e10_every_stored_bar_with_the_same_events_and_screen(monkeypatch, tmp_path):
    """ChatGPT on fa86cf98: a gained name keeps X2 to X4 - its split is applied and its duplicates are screened."""
    p = Published(monkeypatch, tmp_path, arc=quiet_world())
    w = p.gather(second=True)
    early, late = tv.FORMS
    assert w.every is not None and set(w.every) == set(w.pools)
    now, then = ({c.sid: c for c in x[(late, "WIDE")].cands} for x in (w.pools, w.every))
    assert "RSB" not in now and "RSB" in then                                    # no trade on the formation, a stored bar there
    assert w.decisions["WIDE"] >= 1 and p.details >= 2
    a = then["RSA"]
    assert a.value(lambda e: rx.is_applied(e, "proxy")) == now["RSA"].value(lambda e: rx.is_applied(e, "proxy")) and len(a.events) == 1
    split = p.arc.events[0]
    p.arc.events.append(dict(split, symbol="ZQB.US", date=split["date"]))        # the gained name with an event of its own, by hand
    e = rx.Event("ZQB.US", split["date"], F(2), rx.APPLIED, True)
    what = rx.Reading([late], w.sessions, {d: i for i, d in enumerate(w.sessions)}, {late: w.sessions[w.sessions.index(late) - 62]},
                      {"ZQB.US": [e]}, set(), {"ZQB.US": 1}, set())
    row = next(x for x in p.every.windows(late) if x["security_id"] == "RSB")
    cand = {"security_id": "RSB", "symbol": "ZQB.US", "tier": 2, "naive": F(row["naive"]), "n_valid": row["n_traded"], "codes": row["codes"],
            "upto": row["upto_f"], "first_d": row["first_d"]}
    obs = [{"f": late, "security_id": "RSB", "symbol": o["symbol"], "date": o["date"], "close": o["close"], "volume": o["volume"]}
           for o in row["obs"] if o["volume"] > 0]
    assert row["n_valid"] == 63 > row["n_traded"] == len(obs)
    none = {(late, u): [] for u in rv.UNIVERSES}
    pools, _, _ = rx.assemble(what, {late: [dict(cand)]}, none, lambda want: obs, traded=False)
    got = pools[(late, "WIDE")].cands[0].value(lambda x: True)
    dv = sorted([F(repr(o["close"])) * F(repr(o["volume"])) / (2 if o["date"] < e.date else 1) for o in obs] + [F(0)] * (63 - len(obs)))
    assert got == dv[31] != F(row["naive"])
    with pytest.raises(rx.Stop):                                                 # under the registry's definition it is no candidate
        rx.assemble(what, {late: [dict(cand)]}, none, lambda want: obs)


def twins(quiet=None, unknown=None):
    """tv's world in which ZQG is a copy of ZQB; quiet: a session without a trade for both, unknown: one on which the
    copy's volume is missing."""
    arc, S = tv.world(), tv.SESSIONS
    arc.rows["ZQB.US"] = [dict(r, open=r["close"], high=r["close"], low=r["close"]) for r in arc.rows["ZQB.US"]]
    arc.rows["ZQG.US"] = [dict(r) for r in arc.rows["ZQB.US"]]
    next(e for e in arc.eps if e["symbol"] == "ZQG.US")["tier"] = 2
    for r in arc.rows["ZQB.US"] + arc.rows["ZQG.US"]:
        if r["date"] == quiet:
            r["volume"] = 0.0
    if unknown:                                                  # a missing volume is above zero for neither query: tv's own reads it as 0
        arc.every_rows = {s: [dict(r, volume=None) if s == "ZQG.US" and r["date"] == unknown else r for r in rs] for s, rs in arc.rows.items()}
        for r in arc.rows["ZQG.US"]:
            if r["date"] == unknown:
                r["volume"] = 0.0
    return arc


def test_e10_a_common_quiet_session_is_shared_and_not_traded(monkeypatch, tmp_path):
    """ChatGPT on 2f16d284: 63 shared observations of two names with 62 trades each stopped the screen."""
    late = tv.FORMS[1]
    day = tv.SESSIONS[tv.SESSIONS.index(late) - 20]
    w = Published(monkeypatch, tmp_path, arc=twins(quiet=day)).gather(second=True)
    for pools, n in ((w.pools, 62), (w.every, 62)):                              # liquidity counts the trades in both readings
        pool = pools[(late, "WIDE")]
        got = {c.sid: c for c in pool.cands}
        assert ("RSB" in got) != ("RSG" in got) and len(pool.comp.seats) == 1     # one seat for the pair, in both readings
        assert next(c for s, c in got.items() if s in ("RSB", "RSG")).n_valid == n


def test_e10_a_missing_volume_is_not_a_zero(monkeypatch, tmp_path):
    """ChatGPT on 2f16d284: an unknown volume beside a genuine zero became an exact match; D1 calls it indeterminate."""
    late = tv.FORMS[1]
    day = tv.SESSIONS[tv.SESSIONS.index(late) - 20]
    w = Published(monkeypatch, tmp_path, arc=twins(quiet=day, unknown=day)).gather(second=True)
    assert len(w.pools[(late, "WIDE")].comp.seats) == 1                          # by the registry's definition the day is no observation
    other = w.every[(late, "WIDE")].comp                                         # counted, it is a session with a value missing: review, no seat
    assert other.seats == {} and {"RSB", "RSG"} <= other.out
    t = rv.rr.Tables("p-1", "d", "2026-12-22 08:00:00.000000+00")
    sql = rx.as_stored(t, "ri-20261222T000000Z-00000000", rv.sql_dup_pairs(t, "ri-20261222T000000Z-00000000", tv.LIST, [late]))
    assert "IFNULL(b.volume" not in sql and "x.volume IS NULL OR y.volume IS NULL" in sql
    q = Published(monkeypatch, tmp_path, arc=twins(unknown=late))                # on the formation itself the screen cannot place it
    with pytest.raises(rx.Stop) as e:
        q.gather(second=True)
    assert "no stored volume" in str(e.value)


def test_e10_the_other_reading_changes_only_the_definition():
    t = rv.rr.Tables("p-1", "d", "2026-12-22 08:00:00.000000+00")
    run, listed = "ri-20261222T000000Z-00000000", tv.LIST
    for sql in (rv.sql_candidates(t, run, listed, ["2026-10-30"]), rv.sql_reason_counts(t, run, listed, ["2026-10-30"]),
                rv.sql_dup_pairs(t, run, listed, ["2026-10-30"]), rx.sql_details(t, run, listed, [("2026-10-30", "abc")])):
        got = rx.as_stored(t, run, sql)
        assert got.startswith(rx.EVERY) and got.count("FOR SYSTEM_TIME AS OF") == sql.count("FOR SYSTEM_TIME AS OF") + 1
        assert got.count("b.volume > 0") == 2 and got.count(rx.ANY_BAR) == 1 and "ep0.valid_to < own.hi" in got          # only where a code's own span is measured
        assert got.split("form AS")[-1].count("SELECT") == sql.split("form AS")[-1].count("SELECT")
        with pytest.raises(rx.Stop):
            rx.as_stored(t, run, sql.replace("ep AS (SELECT security_id,", "ep AS (SELECT  security_id,"))


def test_e9_the_report_carries_only_named_fields(monkeypatch, tmp_path):
    p = Published(monkeypatch, tmp_path)
    p.arc.bound["reconcile"]["anything"] = "ZQSECRET"
    rebind(p.run_row, "bound", lambda b: b["identity"].update(bound_sha256=rv.sha_text(json.dumps(p.arc.bound))))
    got = rx.count_report(p.gather(), seats=2)["bound"]
    assert "ZQ" not in json.dumps(got) and set(got["reconcile"]) == {"reconciled_at", "snapshot_at", "report_sha256"}
    assert got["clearance"] == {"open_items": ["unreadable_or_failed", "isin_groups_unlinked"], "stocks": [
        {"tier": 1, "delisted": False, "names": 10, "ok": 9, "ok_empty": 0, "no_data": 0, "unreadable": 1, "failed": 0, "other": 0, "not_read": 0}]}


def test_e9_a_late_first_day_cannot_hide_an_event():
    """ChatGPT on 986b85e3: the detail is asked from the 63-session window's own start."""
    e = rx.Event("ZQ1.US", "2015-02-10", F(2), rx.APPLIED, True)
    assert rx.touching({"ZQ1.US": [e]}, ["ZQ1.US"], "2015-01-02", "2015-03-31") == ([e], True)
    src = (ROOT / "scripts" / "research_exploratory.py").read_text(encoding="utf-8")
    assert src.count("touching(events, c[\"codes\"], first_of[f], f)") == 1


def test_e9_a_swapped_quarantine_is_seen(monkeypatch, tmp_path):
    """ChatGPT on 9013ed23: the quarantine moved from one sole security to another, every count unchanged."""
    p = Published(monkeypatch, tmp_path)
    by = {e["symbol"]: e for e in p.arc.eps}
    by["ZQD.US"]["status"], by["ZQA.US"]["status"] = "single", "quarantined"
    with pytest.raises(rx.Stop) as e:
        p.gather()
    assert "episodes_sha256" in str(e.value) or "identity" in str(e.value)


def test_e9_an_absent_coverage_row_is_not_an_incomplete_list(monkeypatch, tmp_path):
    """ChatGPT on 9013ed23: without its coverage row an unresolved code became eligible."""
    p = Published(monkeypatch, tmp_path)
    p.arc.cov = [c for c in p.arc.cov if c["symbol"] != "ZQC.US"]
    with pytest.raises((rx.Stop, rv.Stop)):
        p.gather()
    q = Published(monkeypatch, tmp_path)                                         # and also when the volume run saw no row either
    t, bound = rv.bind_inputs(q.query, "p", "d", q.arc.present)
    real = rx.reproduce

    def without(*a, **k):
        res = real(*a, **k)
        res["coverage"].pop("ZQC.US")
        return res

    monkeypatch.setattr(rx, "reproduce", without)
    with pytest.raises(rx.Stop) as e:
        rx.gather(t, bound, q.query, q.arc.present, forms_override=tv.FORMS)
    assert "no coverage record" in str(e.value)


def _day(back):
    """The session `back` places before the first formation in tv's calendar."""
    days = [d for d in tv.SESSIONS if d <= tv.FORMS[0]]
    return days[-1 - back]


SATURDAY = {"first_d": str(dt.date.fromisoformat(_day(5)) + dt.timedelta(days=(5 - dt.date.fromisoformat(_day(5)).weekday())))}
LATE_START = {"n_valid": 63, "first_d": _day(31)}     # ChatGPT on 986b85e3: 63 observations in 32 sessions hid an event


@pytest.mark.parametrize("change", [{"n_valid": 48}, {"n_valid": 64}, {"first_d": "2001-01-02"}, {"first_d": None}, {"upto": 252}, {"upto": None}, {"upto": 10 ** 6}, SATURDAY, LATE_START])
def test_e9_a_candidate_without_detail_is_checked_too(monkeypatch, tmp_path, change):
    p = Published(monkeypatch, tmp_path)
    real = rx.reproduce

    def changed(*a, **k):
        res = real(*a, **k)
        next(c for c in res["candidates"][tv.FORMS[0]] if c["symbol"] == "ZQB.US").update(change)
        return res

    monkeypatch.setattr(rx, "reproduce", changed)
    with pytest.raises(rx.Stop) as e:
        p.gather()
    assert "eligibility it stands for" in str(e.value)


def test_e9_production_needs_all_263_formations(monkeypatch, tmp_path):
    p = Published(monkeypatch, tmp_path)
    with pytest.raises((rx.Stop, rv.Stop)):
        p.gather(forms=None)                                                    # tv patches formations() to two dates


def test_e9_the_registry_is_checked_at_the_entry(monkeypatch, tmp_path):
    p = Published(monkeypatch, tmp_path)
    monkeypatch.setattr(rx, "CONFIG_SHA256", "0" * 64)
    with pytest.raises(rx.Stop):
        p.gather()


@pytest.mark.parametrize("fault", ["short", "twice", "foreign_code", "volume", "no_formation", "missing"])
def test_e9_a_wrong_detail_stops(monkeypatch, tmp_path, fault):
    p = Published(monkeypatch, tmp_path)

    def change(rows):
        if fault == "short":
            return rows[1:]
        if fault == "twice":
            return rows[:-2] + [rows[-1], rows[-1]]
        if fault == "foreign_code":
            return [dict(rows[0], symbol="ZQB.US")] + rows[1:]
        if fault == "volume":
            return [dict(r, volume=r["volume"] * 3) for r in rows]
        if fault == "no_formation":
            return rows[:-1] + [dict(rows[-1], date=rows[-2]["date"])]
        return []

    p.changed["detail"] = change
    with pytest.raises(rx.Stop):
        p.gather()
