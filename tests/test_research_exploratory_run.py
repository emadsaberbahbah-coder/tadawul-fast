"""scripts/research_exploratory_run.py 0.1.0 - study X, stage C, on a synthetic market of invented names.

Every figure is compared with an independent reading: the picks with exact arithmetic (test_research_joint.brute), the
books one day and one name at a time (test_research_joint.reference), the funds from the registry's text.
R1 the price paths   R2 the arrays against the memberships   R3 the fund rules   R4 the measurement   R5 the verdicts
"""
from __future__ import annotations

import copy
import datetime as dt
import hashlib
import json
import math
import sys
from fractions import Fraction as F
from pathlib import Path

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "scripts"), str(ROOT / "tests")]
import research_exploratory as rx  # noqa: E402
import research_exploratory_run as xr  # noqa: E402
import research_joint as rj  # noqa: E402
import research_track_a as ta  # noqa: E402
import test_research_joint as tj  # noqa: E402

NAN = float("nan")
SEATS = 40


def registry():
    reg = copy.deepcopy(json.loads((ROOT / "config" / "research_registry_v1_0_4.json").read_text(encoding="utf-8")))
    reg["calendar"]["months"] = {"first": "2005-01", "last": "2007-06", "count": 30}
    reg["calendar"]["halves"] = {"first": ["2005-01", "2006-03", 15], "second": ["2006-04", "2007-06", 15]}
    return reg


def weekdays(a, b):
    out, d = [], a
    while d <= b:
        if d.weekday() < 5:
            out.append(d)
        d += dt.timedelta(days=1)
    return out


class Small:
    """70 names, 30 months: late starts, deaths, gaps, a history that crosses codes, split events and a duplicate."""

    def __init__(self, seed=4):
        g = np.random.Generator(np.random.PCG64(seed))
        self.reg = registry()
        self.days = weekdays(dt.date(1999, 1, 4), dt.date(2007, 6, 29))
        n, t = 70, len(self.days)
        px = np.round(40.0 * np.exp(np.cumsum(g.normal(0.0002, 0.02, (n, t)), axis=1)), 4)
        px[g.random(px.shape) < 0.01] = NAN
        for r, a, b in ((3, 1700, 1712), (4, 1800, 1990), (5, 1900, t), (6, 1650, t), (7, 2100, t), (8, 0, 1500), (9, 0, 1700)):
            px[r, a:b] = NAN
        self.sids = [f"S{i:03d}" for i in range(n)]
        self.code = {s: f"ZQ{i:03d}.US" for i, s in enumerate(self.sids)}
        self.second = {(10, k) for k in range(1200, 1500) if not math.isnan(px[10, k])}      # a second code, bridge 1.25
        funds = {}
        for c in dict.fromkeys(["SPY", *self.reg["track_a"]["sector_funds"], *self.reg["track_a"]["asset_funds"]]):
            path = np.round(50.0 * np.exp(np.cumsum(g.normal(0.0003, 0.01, t))), 4)
            first = {"XLC": 1900, "XLRE": 1400}.get(c, 0)
            funds[c] = ta.Fund(c, [{"date": self.days[k].isoformat(), "close": float(path[k]), "adj_close": float(path[k]), "volume": 1e6}
                                   for k in range(first, t)])
        self.funds = funds
        self.bills = ta.Bills({d: 3.0 + 0.001 * i for i, d in enumerate(self.days[::4])})
        self.per = ta.Period(ta.Calendar(funds["SPY"].rows), self.bills, "2005-01", "2007-06")
        self.forms = [f.isoformat() for f in self.per.formations]
        self.px = px
        self.liq = {(s, f): F(int(g.integers(10 ** 6, 10 ** 8)), 7) for s in self.sids for f in self.forms}
        self.events = {s: [rx.Event(self.code[s], "2006-05-02", F(r), "uncertain", d)]
                       for s, r, d in (("S020", "1/8", True), ("S021", "6/1", False), ("S022", "1/5", False), ("S023", "9/1", True))}
        self.w, self.chosen = self.world()

    def world(self):
        pools, none = {}, {}
        valid = ~np.isnan(self.px)
        for f in self.forms:
            k = self.per.cal.index[dt.date.fromisoformat(f)]
            for uni, tiers in (("MAIN", (1,)), ("WIDE", (1, 2))):
                c = []
                for i, s in enumerate(self.sids):
                    tier = 2 if i % 7 == 0 else 1
                    upto = int(valid[i, :k + 1].sum())
                    n = int(valid[i, k - 62:k + 1].sum())
                    if tier in tiers and valid[i, k] and upto >= 253 and n >= 50:
                        ev = [e for e in self.events.get(s, []) if e.date > f]
                        c.append(rx.Candidate(s, self.code[s], tier, self.liq[(s, f)], n, upto, ev))
                pool = {x.sid: x for x in c}
                both = {"S030", "S031"} <= set(pool)
                evidence = [{"s1": "S030", "s2": "S031", "classification": "exact", "component": "S030"}] if both else []
                pools[(f, uni)] = rx.Pool(c, rx.components(evidence, pool, set(pool)))
                none[(f, uni)] = {}
        w = rx.World(self.forms, [d.isoformat() for d in self.days], pools, none, none, {}, set(), self.episodes(), {})
        chosen = {}
        self.count = rx.count_report(w, seats=SEATS, keep=chosen)
        return w, chosen

    def episodes(self):
        return [{"security_id": s, "symbol": self.code[s], "role": "sole", "combined": None, "bridge": None} for s in self.sids] + \
               [{"security_id": "S010", "symbol": "ZQ010B.US", "role": "duplicate", "combined": True, "bridge": "1.25"}]

    def rows(self, sids):
        out = []
        for s in sorted(sids):
            i = int(s[1:])
            got = []
            for k in np.flatnonzero(~np.isnan(self.px[i])):
                x = float(self.px[i, k])
                got.append(f"{k + 1}:{x!r}" if (i, int(k)) not in self.second else f"{k + 1}:{round(x / 1.25, 6)!r}:ZQ010B.US")
            out.append({"security_id": s, "n": str(len(got)), "path": " ".join(got)})
        return out

    def inputs(self, **change):
        sids = sorted({s for got in self.chosen.values() for s in got})
        rows = change.pop("rows", None) or self.rows(sids)
        first = self.per.cal.index[self.per.formations[0]] - 252
        paths = xr.read_paths(rows, sids, len(self.days), xr.bridges(self.w.episodes), first)
        venue = {c: ("NYSE", "NASDAQ", None, "PINK")[i % 4] for i, c in enumerate(self.code.values())}
        a = dict(w=self.w, chosen=self.chosen, paths=paths, venue_of=venue, funds=self.funds, bills=self.bills, reg=self.reg)
        a.update(change)
        return xr.build(**a)


@pytest.fixture(scope="module")
def small():
    return Small()


@pytest.fixture(scope="module")
def inputs(small):
    return small.inputs()


INDEX = rj.block_index(30, draws=199)


@pytest.fixture(scope="module")
def result(small, inputs):
    return xr.measure(inputs, small.reg, INDEX)


# --------------------------------------------------------------------------- R1
def test_r1_paths_and_their_bridge():
    rows = [{"security_id": "SA", "n": "3", "path": "1:10.5 2:1.1:DUP 5:7"}, {"security_id": "SB", "n": 2, "path": "2: 3:4.25"}]
    p = xr.read_paths(rows, ["SB", "SA"], 4, {"DUP": ("SA", "3.0")})
    assert p.sids == ["SA", "SB"] and np.allclose(p.px[0], [10.5, 1.1 * 3.0, NAN, NAN], equal_nan=True)
    assert p.crossed == {0: {1: F("3.3")}} and p.seen.tolist() == [[True, True, False, False], [False, True, True, False]]
    assert p.counts == {"securities": 2, "observations": 4, "crossed": 1, "without_price": 1, "defective": 1} and math.isnan(p.px[1, 1])
    assert xr.read_paths(rows, ["SB", "SA"], 4, {"DUP": ("SA", "3.0")}, first=2).counts["defective"] == 0       # before the study reads a price
    again = xr.read_paths(rows, ["SA", "SB"], 4, {"DUP": ("SA", "3.0")})
    assert again.digest == p.digest != xr.read_paths([rows[0], dict(rows[1], path="2:4 3:4.25")], ["SA", "SB"], 4, {"DUP": ("SA", "3")}).digest


@pytest.mark.parametrize("path, n", [("1:2 1:3", 2), ("2:2 1:3", 2), ("1:2", 2), ("0:2", 1), ("1:2:NOPE", 1), ("1:2:OTHER", 1),
                                     ("1:2:NULLED", 1), ("1:2:DUP:x", 1)])
def test_r1_a_wrong_path_stops(path, n):
    b = {"DUP": ("SA", 3.0), "OTHER": ("SB", 3.0), "NULLED": ("SA", None)}
    with pytest.raises((rx.Stop, ValueError)):
        xr.read_paths([{"security_id": "SA", "n": n, "path": path}], ["SA"], 4, b)
    with pytest.raises(rx.Stop):
        xr.read_paths([{"security_id": "SB", "n": 1, "path": "1:2"}], ["SA"], 4, b)


def test_r1_the_venue_decides_the_haircut():
    assert [xr.haircut_of(v)[0] for v in ("NYSE", "nyse mkt", "NYSE AMERICAN", "AMEX", "NASDAQ", "OTC", "", None)] == [0.3] * 4 + [0.55] * 4
    assert xr.haircut_of("PINK")[1] == "OTHER OR UNKNOWN" and xr.haircut_of("NASDAQ")[1] == "NASDAQ"


# --------------------------------------------------------------------------- R2
def test_r2_the_arrays(small, inputs):
    assert len(small.forms) == 30 and inputs.start == inputs.per.cal.index[inputs.per.start]
    assert inputs.ends[0] == 0 and len(inputs.ends) == 31 and inputs.start + inputs.ends[-1] == inputs.end
    i = inputs.row["S010"]
    assert set(inputs.market.crossed) == {i} and inputs.counts["crossed"] == len(small.second)
    ex = inputs.counts["exits"]
    assert ex["n"] == ex["by_source"]["names list"] == sum(ex["by_venue"].values()) >= 4 and inputs.counts["thin_sessions"] == []
    assert inputs.counts["fund_months"]["missing"] == 0 and inputs.counts["fund_months"]["read"] > 900
    assert all(len(v) == SEATS for (f, u, s), v in small.chosen.items() if u == "WIDE")
    for f in small.forms:                                                              # a session's bill return, C3
        t = inputs.at[f] + 1
        assert inputs.bill[t] == inputs.per.bill_daily[inputs.per.cal.sessions[t]] > 0


def test_r2_what_does_not_fit_the_memberships_stops(small):
    sids = sorted({s for got in small.chosen.values() for s in got})
    rows = small.rows(sids)
    i = sids.index("S040")
    parts = rows[i]["path"].split(" ")
    less = [dict(r) for r in rows]
    less[i] = dict(rows[i], n=len(parts) - 1, path=" ".join(parts[1:]))                 # one observation fewer
    with pytest.raises(rx.Stop) as e:
        small.inputs(rows=less)
    assert "observations" in str(e.value)
    blank = [dict(r) for r in rows]
    blank[i] = dict(rows[i], path=" ".join(p.split(":")[0] + ":" if j == 1800 else p for j, p in enumerate(parts)))
    with pytest.raises(rx.Stop) as e:                                                  # ChatGPT on e3b19ba8: not a missing trade
        small.inputs(rows=blank)
    assert "a missing price is not a missing trade" in str(e.value)
    first = small.per.cal.index[small.per.formations[0]] - 252                          # on fa86cf98: the trade that supplies the opening price
    j = max(n for n, p in enumerate(parts) if int(p.split(":")[0]) - 1 < first)
    early = [dict(r) for r in rows]
    early[i] = dict(rows[i], path=" ".join(p.split(":")[0] + ":" if n == j else p for n, p in enumerate(parts) if n <= j or int(p.split(":")[0]) - 1 > first))
    early[i]["n"] = len(early[i]["path"].split(" "))
    with pytest.raises(rx.Stop) as e:
        small.inputs(rows=early)
    assert "a missing price is not a missing trade" in str(e.value)
    k = small.per.cal.index[small.per.formations[3]]                                   # and: 14 sessions moved out of the window
    inside = [p for p in parts if k - 60 <= int(p.split(":")[0]) <= k]
    there = {int(p.split(":")[0]) for p in parts}
    free = [n for n in range(1, k - 63) if n not in there][-14:]
    assert len(free) == 14
    moved = [dict(r) for r in rows]
    moved[i] = dict(rows[i], path=" ".join(sorted([p for p in parts if p not in inside[:14]] + [f"{n}:9.5" for n in free], key=lambda p: int(p.split(":")[0]))))
    with pytest.raises(rx.Stop) as e:
        small.inputs(rows=moved)
    assert "sessions of a window" in str(e.value) or "observations its eligibility" in str(e.value)
    with pytest.raises(rx.Stop):
        small.inputs(w=small.w._replace(sessions=small.w.sessions[:-1]))
    with pytest.raises(rx.Stop):
        small.inputs(w=small.w._replace(forms=small.w.forms[1:]))
    fewer = {k: [s for s in v if s != "S040"] for k, v in small.chosen.items()}
    with pytest.raises(rx.Stop):
        small.inputs(chosen=fewer)


def test_r2_a_venue_moves_the_exit_digest(small, inputs):
    """ChatGPT on e3b19ba8: two swapped venue labels kept every count and digest and changed a haircut."""
    label = {c: ("NYSE", "NASDAQ", None, "PINK")[i % 4] for i, c in enumerate(small.code.values())}
    a, b = small.code["S004"], small.code["S005"]                                       # both leave; NYSE and NASDAQ
    label[a], label[b] = label[b], label[a]
    got = small.inputs(venue_of=label)
    assert got.counts["venues"] == inputs.counts["venues"] and got.counts["exits"]["n"] == inputs.counts["exits"]["n"]
    assert got.counts["exits"]["sha256"] != inputs.counts["exits"]["sha256"]
    m = rj.Market(inputs.market.sessions[:200], ["A"], np.where((np.arange(200) >= 50) & (np.arange(200) < 65), NAN, 5.0)[None, :], [0.55])
    one = xr.exit_record(m, {0: "NASDAQ"}, ["S1"], 0, 199)
    days = [ta.iso(d) for d in inputs.market.sessions]
    assert one["n"] == 1 and one["sha256"] == hashlib.sha256(f"S1 {days[59]} {days[49]} NASDAQ names-list 0.55\n".encode()).hexdigest()


def test_r2_thin_sessions_are_published_with_their_counts(small):
    seen = np.ones((40, 60), dtype=bool)
    seen[:25, 30] = False
    seen[:19, 45] = False
    days = small.days[:60]
    day = lambda i, n, mean, share: {"date": days[i].isoformat(), "members_trading": n, "mean_of_ten": mean, "share": share}  # noqa: E731
    assert xr.thin_sessions(seen, days, 0, 59) == [day(30, 15, 40.0, 0.375)]
    seen[:30, 4] = False                                                             # ChatGPT on fa86cf98: the first ten sessions too
    assert xr.thin_sessions(seen, days, 0, 59) == [day(4, 10, 40.0, 0.25), day(30, 15, 40.0, 0.375)]
    assert xr.thin_sessions(seen, days, 20, 59) == [day(30, 15, 40.0, 0.375)] and xr.thin_sessions(seen, days, 4, 20)[0]["date"] == days[4].isoformat()


def test_r2_a_month_end_without_a_fund_bar_stops(small):
    f = small.funds["XLB"]
    d = small.per.cal.end_of(2003, 5)                                                    # only A4 reads it
    funds = dict(small.funds, XLB=ta.Fund("XLB", [r for r in f.rows if r["date"] != d.isoformat()]))
    with pytest.raises(rx.Stop) as e:
        small.inputs(funds=funds)
    assert "month end that A4 reads" in str(e.value)


# --------------------------------------------------------------------------- R3
def plain_a4(fund_px, ends, f):
    """From the registry's text: the month after f; its returns in every earlier year, from the fund's own prices."""
    y, m = (f.year, f.month + 1) if f.month < 12 else (f.year + 1, 1)
    got = []
    for year in range(1999, y):
        now, was = ends.get((year, m)), ends.get((year, m - 1) if m > 1 else (year - 1, 12))
        if now in fund_px and was in fund_px:
            got.append(F(repr(fund_px[now])) / F(repr(fund_px[was])) - 1)
    return sum(got) / len(got) if len(got) >= 5 else None


def test_r3_a4_against_the_registry_text(small):
    ends = {}
    for d in small.days:
        ends[(d.year, d.month)] = d
    tg = xr.fund_targets({c: small.funds[c] for c in small.reg["track_a"]["sector_funds"]}, small.per)
    for f in small.per.formations:
        want = {c: plain_a4(small.funds[c].px, ends, f) for c in small.reg["track_a"]["sector_funds"]}
        want = {c: v for c, v in want.items() if v is not None}
        top = sorted(want, key=lambda c: (-want[c], c))[:3]
        assert tg["A4"][f] == {c: 1.0 / 3 for c in top} and set(tg["EW_SECTORS for A4"][f]) == set(want)
        assert "XLRE" not in want and "XLC" not in want
        assert set(tg["A2"][f]) <= set(tg["EW_SECTORS for A2"][f]) and len(tg["A2@held=2"][f]) == 2


def test_r3_a4_never_sees_the_month_it_predicts(small):
    f = small.per.formations[12]
    sectors = {c: small.funds[c] for c in small.reg["track_a"]["sector_funds"]}
    before = xr.a4_scores(sectors, small.per, f)
    later = {c: ta.Fund(c, [dict(r, adj_close=r["adj_close"] * (3.0 if r["date"] > f.isoformat() else 1.0)) for r in v.rows])
             for c, v in sectors.items()}
    assert xr.a4_scores(later, small.per, f) == before and len(before) == 9


def test_r3_a4_needs_a_trade_on_the_formation(small):
    """ChatGPT on e3b19ba8: a fund with zero volume at the formation still held a third of A4."""
    sectors = {c: small.funds[c] for c in small.reg["track_a"]["sector_funds"]}
    f = small.per.formations[7]
    c = sorted(xr.fund_targets(sectors, small.per)["A4"][f])[0]
    quiet = dict(sectors, **{c: ta.Fund(c, [dict(r, volume=0.0) if r["date"] == f.isoformat() else r for r in sectors[c].rows])})
    got = xr.fund_targets(quiet, small.per)
    assert c not in got["A4"][f] and c not in got["EW_SECTORS for A4"][f] and len(got["A4"][f]) == 3


# --------------------------------------------------------------------------- R4
def by_hand(small, x, uni, scenario, rule, held, rate, mark):
    """One book from the memberships of a scenario: exact picks, then one day and one name at a time."""
    picks = {}
    for f in small.forms:
        t = x.at[f]
        cand = {c.sid: c for c in small.w.pools[(f, uni)].cands}
        rows = sorted(x.row[s] for s in small.chosen[(f, uni, scenario)])
        if rule == "EW_UNIVERSE":
            picks[t] = rows
            continue
        liq = {x.row[s]: cand[s].value(lambda e: rx.is_applied(e, scenario)) for s in small.chosen[(f, uni, scenario)]}
        if rule == "B4":                                    # the exact reading of B4 is K2's; here the plain variance is enough
            var = {r: np.var(x.market.last[r, t - 251:t + 1] / x.market.last[r, t - 252:t] - 1.0, ddof=1) for r in rows}
            picks[t] = sorted(rows, key=lambda r: (var[r], -liq[r], x.market.codes[r]))[:held]
        else:
            picks[t] = tj.brute(rule, x.market, rows, t, liq, held)
    w = tj.reference(x.market, picks, x.bill, x.start, x.end, rate, mark)
    e = w[np.array(x.ends)]
    return e[1:] / e[:-1] - 1.0


def over(v):
    """C6 in the registry's words: rounded to 12 decimals, an equality is not above (40 names of 40 are the universe)."""
    return round(float(v), 12) > 0


def spy_months(small):
    """SPY bought at the first trade close, bills before it."""
    per, px = small.per, small.funds["SPY"].px
    first = min(per.trades)
    w, out, prev = 1.0, [], 1.0
    ends = {per.cal.end_of(*m) for m in per.months}
    base = None
    for d in per.days:
        if d <= first:
            w *= 1.0 + per.bill_daily[d]
            base = w if d == first else base
        else:
            w = base * px[d] / px[first]
        if d in ends:
            out.append(w / prev - 1.0)
            prev = w
    return np.array(out)


@pytest.mark.parametrize("rule", ["B1", "B3", "B6"])
def test_r4_the_base_case_the_stress_and_the_neighbours(small, inputs, result, rule):
    ew = by_hand(small, inputs, "WIDE", "proxy", "EW_UNIVERSE", 0, 0.003, "D1")
    mine = by_hand(small, inputs, "WIDE", "proxy", rule, 30, 0.003, "D1")
    got, spy = result["rules"][rule], spy_months(small)
    assert got["test"]["excess"] == pytest.approx((mine - ew).mean(), abs=1e-13)
    assert got["test"]["excess_halves"] == pytest.approx([(mine - ew)[:15].mean(), (mine - ew)[15:].mean()], abs=1e-13)
    assert got["test"]["over_spy"] == pytest.approx((mine - spy).mean(), abs=1e-13)
    assert got["test"]["cagr"] == pytest.approx(np.prod(1 + mine) ** (12 / 30) - 1, abs=1e-12)
    assert got["excess_spans"]["halves"] == got["test"]["excess_halves"] and got["books"]["WIDE D1"] == got["base"] and len(got["books"]) == 6
    assert got["base"]["annual"]["2006"] == pytest.approx(np.prod(1 + mine[12:24]) - 1, abs=1e-12)
    dear = by_hand(small, inputs, "WIDE", "proxy", rule, 30, 0.006, "D1")
    dear_ew = by_hand(small, inputs, "WIDE", "proxy", "EW_UNIVERSE", 0, 0.006, "D1")
    assert got["cost_stress"] == pytest.approx({"comparator": (dear - dear_ew).mean(), "spy": (dear - spy).mean()}, abs=1e-13)
    assert got["cost_stress_met"] == {"comparator": over((dear - dear_ew).mean()), "spy": over((dear - spy).mean())}
    for h in (20, 40):
        mean = (by_hand(small, inputs, "WIDE", "proxy", rule, h, 0.003, "D1") - ew).mean()
        assert got["neighbours"][f"names={h}"] == pytest.approx(mean, abs=1e-13) and got["neighbours_met"][f"names={h}"] == over(mean)


def test_r4_the_alternatives(small, inputs, result):
    for rule in ("B2", "B5"):
        for uni in ("WIDE", "MAIN"):
            side = {k: (by_hand(small, inputs, uni, "proxy", rule, 30, 0.003, k), by_hand(small, inputs, uni, "proxy", "EW_UNIVERSE", 0, 0.003, k))
                    for k in ("D0", "D1", "D2")}
            want = {k: a - b for k, (a, b) in side.items()}
            want["ADVERSE"] = side["D2"][0] - side["D0"][1]                      # the rule at zero, its comparator at the last close
            for k, e in want.items():
                got = result["rules"][rule]["test"] if (uni, k) == xr.BASE else result["rules"][rule]["alternatives"][f"{uni} {k}"]
                assert got["excess"] == pytest.approx(e.mean(), abs=1e-13), (rule, uni, k)
                assert got["t"] == pytest.approx(float(rj.newey_west_t(e[None, :])[0]), abs=1e-9)
    assert list(result["rules"]["B1"]["alternatives"]) == result["alternatives"] and len(result["alternatives"]) == 7


def test_r4_the_draws_and_the_stresses_rebuild_their_universe(small, inputs, result):
    differ = 0
    for sc in ("draw1", "draw7", "S1", "S2", "S3"):
        ew = by_hand(small, inputs, "WIDE", sc, "EW_UNIVERSE", 0, 0.003, "D1")
        for rule in ("B1", "B5"):
            e = by_hand(small, inputs, "WIDE", sc, rule, 30, 0.003, "D1") - ew
            r = result["rules"][rule]
            got = r["stresses"][sc] if sc in xr.STRESSES else r["draws"][int(sc[4:]) - 1][0]
            assert got == pytest.approx(e.mean(), abs=1e-13), (sc, rule)
            differ += abs(got - r["test"]["excess"]) > 1e-9
    assert differ >= 6                                                             # the memberships really differ
    r = result["rules"]["B1"]
    assert len(r["draws"]) == 40 and r["draws_good"] == sum(1 for e, t in r["draws"] if round(e, 12) > 0 and t >= 2.0)


def test_r4_the_joint_test_uses_one_index_and_the_registry_order(small, inputs, result):
    cols = []
    for rule in ("A2", "A4"):
        tg = xr.fund_targets(inputs.sectors, inputs.per)
        a, b = (np.array(ta.monthly_returns(ta.simulate("x", small.funds, small.per, tg[k], 0.003), small.per)) for k in (rule, "EW_SECTORS for " + rule))
        cols.append(a - b)
    ew = by_hand(small, inputs, "WIDE", "proxy", "EW_UNIVERSE", 0, 0.003, "D1")
    cols += [by_hand(small, inputs, "WIDE", "proxy", r, 30, 0.003, "D1") - ew for r in ("B1", "B2", "B3", "B5", "B6")]
    t, p = rj.joint_test(np.array(cols), INDEX)
    for i, r in enumerate(rj.RETURN_RULES):
        assert result["rules"][r]["test"]["t"] == pytest.approx(t[i], abs=1e-9) and result["rules"][r]["p"] == pytest.approx(p[i], abs=1e-12)


def test_r4_b4_and_the_control(small, inputs, result):
    b4, b7 = result["rules"]["B4"], result["rules"]["B7"]
    mine = by_hand(small, inputs, "WIDE", "proxy", "B4", 30, 0.003, "D1")
    assert b4["base"]["cagr"] == pytest.approx(np.prod(1 + mine) ** 0.4 - 1, abs=1e-12) and b4["route"] == "protection"
    assert b4["gate"]["drawdown"] == (0.6 * result["SPY"]["max_drawdown"] >= b4["base"]["max_drawdown"])
    assert b4["market_beta"] == pytest.approx(np.polyfit(spy_months(small), mine, 1)[0], abs=1e-10) and b4["sector_weights"]["available"] is False
    assert result["EW_SECTORS"]["A4"]["cagr"] > -1 and set(result["A6_AGAINST_A2"]["max_drawdown"]) == {"A6", "A2"}
    assert set(b4["alternatives"]) == set(result["alternatives"]) and b7["verdict"] == "control" and "test" not in b7
    assert "B7" not in result["chosen_for_the_paper_trial"] and "B4" not in result["chosen_for_the_paper_trial"]


def test_r4_the_result_names_nobody(result):
    text = json.dumps(result, default=str)
    assert "ZQ" not in text and "S0" not in text and "NaN" not in text
    assert set(result["rules"]) == {"A2", "A4", "B1", "B2", "B3", "B4", "B5", "B6", "B7"}


# --------------------------------------------------------------------------- R5
OK = {"t": True, "p": True, "first_half": True, "second_half": True, "spy": True, "bills": True}


def test_r5_the_verdict_and_its_precedence():
    yes, alt = {"comparator": True, "spy": True}, {"WIDE D0": OK, "MAIN D1": OK}
    near = {"names=20": True, "names=40": True}
    assert xr.return_verdict(OK, yes, near, alt)[0] == "pass"
    assert xr.return_verdict(dict(OK, p=False), yes, near, alt) == ("fail", "base case: p")
    assert xr.return_verdict(dict(OK, p=False), dict(yes, spy=False), near, dict(alt, X=dict(OK, t=False)))[0] == "fail"
    assert xr.return_verdict(OK, dict(yes, spy=False), near, alt) == ("fail", "cost stress veto: spy")
    assert xr.return_verdict(OK, yes, dict(near, **{"names=20": False}), alt) == ("fail", "neighbour veto: names=20")
    assert xr.return_verdict(OK, yes, near, dict(alt, **{"MAIN D1": dict(OK, first_half=False)})) == ("inconclusive", "not met under: MAIN D1")
    assert xr.above(1e-13) is False and xr.above(2e-12) is True


def test_r5_the_choice():
    def rule(q, stresses, p):
        return {"qualifies": q, "stresses": dict(zip(xr.STRESSES, stresses)), "p": p}
    found = {"B1": rule(True, (0.005, 0.002, 0.004), 0.01), "B2": rule(True, (0.003, 0.003, 0.003), 0.04),
             "B3": rule(False, (0.05, 0.05, 0.05), 0.001), "B5": rule(True, (0.002, 0.009, 0.009), 0.01), "B6": rule(True, (0.002, 0.009, 0.009), 0.01)}
    assert xr.choose(found) == ["B2", "B1"]
    found["B2"]["qualifies"] = False
    assert xr.choose(found) == ["B1", "B5"]                                      # the lowest excess, then p, then the id
    found["B6"]["p"] = 0.005
    assert xr.choose(found) == ["B6", "B1"]
    assert xr.choose({r: dict(v, qualifies=False) for r, v in found.items()}) == []


def test_r5_the_bootstrap_must_cover_the_study(small, inputs):
    with pytest.raises(rx.Stop):
        xr.measure(inputs, small.reg, rj.block_index(29, draws=9))


def test_r4_a_book_marked_at_zero_has_a_largest_fall(inputs):
    """ChatGPT on e3b19ba8: the day after a total loss has no ratio, and the loss itself stays."""
    b = rj.Book()
    b.wealth = np.ones(inputs.ends[-1] + 1)
    b.wealth[inputs.ends[5] + 2:inputs.ends[5] + 6] = 0.0
    assert xr.stock_figures(inputs, b, [2005, 2006])["largest_daily_fall"] == -1.0


# --------------------------------------------------------------------------- R6: what the observation definition changes
class Every:
    """The market of `small` with its quiet days filled by stored bars without a trade: the close of the day before."""

    def __init__(self, small):
        self.small, px = small, small.px.copy()
        for i in range(px.shape[0]):
            for k in range(1, px.shape[1]):
                if math.isnan(px[i, k]) and not math.isnan(px[i, k - 1]) and i not in (5, 7):    # two names have no bar at all after they stop
                    px[i, k] = px[i, k - 1]
        self.px, valid = px, ~np.isnan(small.px)
        self.changes = []
        have = np.cumsum(~np.isnan(px), axis=1)
        upto = lambda s, f: int(have[int(s[1:]), small.per.cal.index[dt.date.fromisoformat(f)]])  # noqa: E731
        for f in small.forms:
            k = small.per.cal.index[dt.date.fromisoformat(f)]
            for i, s in enumerate(small.sids):
                traded = int(valid[i, k - 62:k + 1].sum())
                was = valid[i, k] and int(valid[i, :k + 1].sum()) >= 253 and traded >= 50
                now = not math.isnan(px[i, k]) and int((~np.isnan(px[i, :k + 1])).sum()) >= 253 and traded >= 50
                if was != now:
                    self.changes.append((f, rx.Candidate(s, small.code[s], 2 if i % 7 == 0 else 1, F(int(small.liq[(s, f)])), traded, upto(s, f))))
        gained = lambda f, uni: [c for g, c in self.changes if g == f and c.tier in ((1,) if uni == "MAIN" else (1, 2))]  # noqa: E731
        again = lambda c, f: rx.Candidate(c.sid, c.code, c.tier, c.stored, c.n_valid, upto(c.sid, f), c.events, c.detail)  # noqa: E731
        pools = {(f, uni): rx.Pool([again(c, f) for c in p.cands] + gained(f, uni), p.comp) for (f, uni), p in small.w.pools.items()}
        self.w = small.w._replace(every=pools, decisions={u: sum(len(gained(f, u)) for f in small.forms) for u in ("MAIN", "WIDE")})

    def rows(self, sids):
        rows = []
        for s in sorted(sids):
            i = int(s[1:])
            ks = np.flatnonzero(~np.isnan(self.px[i]))
            rows.append({"security_id": s, "n": len(ks), "path": " ".join(f"{k + 1}:{float(self.px[i, k])!r}" for k in ks)})
        return rows

    def paths(self, sids):
        return xr.read_paths(self.rows(sids), sids, len(self.small.days), {})


def test_r6_the_definition_against_every_stored_bar(small, inputs):
    e = Every(small)
    reading = xr.other_reading(e.w, small.chosen, seats=SEATS)
    sids = sorted({s for v in reading.chosen.values() for s in v})
    m = xr.other_market(inputs, reading, e.paths(sids))
    got = xr.impact(inputs, reading, m, 0.003)
    assert e.changes and got["eligibility_decisions_changed"]["WIDE"] == len(e.changes) >= got["eligibility_decisions_changed"]["MAIN"] > 0
    f = e.changes[0][0]                                                                 # one formation by hand
    pool = {c.sid: c.value(lambda v: rx.is_applied(v, "proxy")) for c in small.w.pools[(f, "WIDE")].cands}
    pool.update({c.sid: c.stored for g, c in e.changes if g == f})
    assert reading.chosen[(f, "WIDE")] == sorted(sorted(pool, key=lambda s: (-pool[s], small.code[s]))[:SEATS])
    ex = got["rules"]["WIDE"]["EW_UNIVERSE"]["exits"]
    assert ex["valid"] > ex["every_stored_bar"] >= 1 and ex["valid"] - ex["only_valid"] == ex["every_stored_bar"] - ex["only_every_stored_bar"]
    assert got["rules"]["WIDE"]["B1"]["holdings_changed"] > 0 and set(got["rules"]["MAIN"]) == {*rj.STOCK_RULES, "EW_UNIVERSE"}
    assert set(got["rules"]["funds"]) == {"A2", "A4", "EW_SECTORS for A2", "EW_SECTORS for A4"}
    assert all(v == {"eligibility": 0, "targets": 0, "holdings": 0, "exits": 0} for v in got["rules"]["funds"].values())
    assert 0 < got["rules"]["WIDE"]["B1"]["formations_with_other_targets"] <= 30 and got["rules"]["WIDE"]["B1"]["trades_with_other_holdings"] <= 30
    with pytest.raises(rx.Stop):
        xr.other_reading(small.w, small.chosen, seats=SEATS)
    assert "ZQ" not in json.dumps(got) and "S0" not in json.dumps(got)


def test_r6_a_quiet_fund_day_changes_targets_and_weights(small, inputs):
    """ChatGPT on 2f16d284: the funds are counted as track A counts its own (C8): targets by formation, weights by trade."""
    e = Every(small)
    reading = xr.other_reading(e.w, small.chosen, seats=SEATS)
    m = xr.other_market(inputs, reading, e.paths(sorted({s for v in reading.chosen.values() for s in v})))
    f = small.per.formations[9]
    c = sorted(xr.fund_targets(inputs.sectors, small.per)["A4"][f])[0]
    quiet = ta.Fund(c, [dict(r, volume=0.0) if r["date"] == f.isoformat() else r for r in small.funds[c].rows])
    x = inputs._replace(sectors={**inputs.sectors, c: quiet}, funds={**inputs.funds, c: quiet})
    got = xr.impact(x, reading, m, 0.003)["rules"]["funds"]
    assert got["A4"]["eligibility"] == got["EW_SECTORS for A4"]["eligibility"] == 1 and got["A4"]["targets"] == got["EW_SECTORS for A4"]["targets"] == 1
    assert got["A4"]["holdings"] == 1 and got["EW_SECTORS for A4"]["holdings"] == 1


def test_r6_holdings_are_what_is_held_and_exits_have_a_date():
    """ChatGPT on fa86cf98: an unfilled purchase and an exit on another day were counted as no difference."""
    s = tj.days(140)
    px = np.full((3, 140), 10.0)
    px[0, 11] = NAN                                                      # chosen at 10, no trade at 11: not bought
    px[1, 60:75] = NAN
    a = rj.Market(s, ["A", "B", "C"], px, [0.3] * 3)
    qx = np.full((3, 140), 10.0)
    qx[1, 80:95] = NAN
    b = rj.Market(s, ["A", "B", "C"], qx, [0.3] * 3)
    p = {10: [0, 1], 40: [1, 2], 100: [1, 2]}
    got = xr.compare_books(xr.flat_book(a, p, 0, 139), ["X", "Y", "Z"], xr.flat_book(b, p, 0, 139), ["X", "Y", "Z"])
    assert got == {"holdings_changed": 1, "trades_with_other_holdings": 1, "exits": {"valid": 1, "every_stored_bar": 1, "only_valid": 1, "only_every_stored_bar": 1}}
    lock = {10: [0, 1], 65: [2], 100: [2]}                               # B is locked at 66 and stays in the first book
    got = xr.compare_books(xr.flat_book(a, lock, 0, 139), ["X", "Y", "Z"], xr.flat_book(b, lock, 0, 139), ["X", "Y", "Z"])
    assert got["holdings_changed"] == 2


def test_r6_the_flat_book_has_the_same_exits_and_no_return(small, inputs):
    p = xr.picks(inputs, "WIDE", "proxy", ("B5",), 30)["B5"]
    flat, real = xr.flat_book(inputs.market, p, inputs.start, inputs.end), xr.book(inputs, p, 0.003, "D1")
    assert (flat.provisional, flat.restored, flat.final, flat.open_provisional, flat.locked_sales, flat.unfilled) == \
        (real.provisional, real.restored, real.final, real.open_provisional, real.locked_sales, real.unfilled)
    assert np.allclose(flat.wealth, 1.0, atol=1e-12)


def test_the_source_runs_nothing_by_itself():
    src = (ROOT / "scripts" / "research_exploratory_run.py").read_text(encoding="utf-8")
    assert "__main__" not in src and "print(" not in src and "requests" not in src and "delisted" not in src
