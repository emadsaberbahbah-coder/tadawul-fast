"""portfolio_evidence 1.0.4: the registered vetoes (the config's dated 1.0.2 amendment, ChatGPT's ruling of 19 Dec).

The scenario matrix: optimistic D0/D0, pessimistic D2/D2 and the adverse veto (C-3 at D2 against C-2 at D0), each an
independent replay measured against C-3's own matched book under its C-3 scenario and held to the primary thresholds.
The corporate-action veto: any unresolved corporate action on a holding or on the matched benchmark withholds.
Offline; every code is synthetic."""
from __future__ import annotations

import copy
import datetime as dt
import hashlib
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_portfolio_evidence as tp  # noqa: E402
import test_portfolio_evidence_review_8eea6f2d as r8  # noqa: E402

pe = tp.pe
UTC = dt.timezone.utc
ROOT = Path(__file__).resolve().parents[1]
STAMP = "2027-01-07T00:00:00.000000Z"


# --------------------------------------------------------------------------- the registered config
def test_the_amended_config_is_pinned_and_registers_the_matrix():
    cfg, sha = pe.load_config()
    raw = (ROOT / "config" / "portfolio_evidence_v1.json").read_bytes()
    assert sha == hashlib.sha256(raw).hexdigest() == pe.CONFIG_SHA256
    am = cfg["amendments"][-1]
    assert am["version"] == "1.0.2" and am["date"] == "2026-12-19"
    assert am["replaces_sha256"] == "c4c6d5bc23dc2bf245774b243ee0ee514e53f5471ca04b933faf4aa8517ac03b"
    m = cfg["statistics"]["promotion"]["scenario_matrix"]
    assert (m["primary"]["c3"], m["primary"]["c2"]) == ("D1", "D1")
    assert {k: (m[k]["c3"], m[k]["c2"]) for k in pe.SCENARIO_VETOES} == pe.SCENARIO_VETOES
    assert pe.SCENARIO_VETOES["adverse_veto"] == ("D2", "D0")
    assert cfg["statistics"]["promotion"]["corporate_action_veto"]
    assert cfg["periods"]["forward_enabled"] is False                       # the forward record stays held


@pytest.mark.parametrize("change", [("primary", "c3", "D0"), ("optimistic_sensitivity", "c2", "D1"),
                                    ("pessimistic_sensitivity", "c3", "D1"), ("adverse_veto", "c3", "D0"),
                                    ("adverse_veto", "c2", "D2"), ("adverse_veto", None, None), ("veto", None, None)])
def test_a_changed_matrix_or_a_missing_veto_stops(change):
    cfg, _ = pe.load_config()
    c = copy.deepcopy(cfg)
    pr = c["statistics"]["promotion"]
    name, side, value = change
    if name == "veto":
        pr.pop("corporate_action_veto")
    elif side is None:
        pr["scenario_matrix"].pop(name)
    else:
        pr["scenario_matrix"][name][side] = value
    with pytest.raises(pe.Stop, match="scenario matrix or corporate-action veto"):
        pe.check_config(c)
    pe.check_config(copy.deepcopy(cfg))                                      # the registered config passes


def test_a_changed_config_file_is_refused(tmp_path):
    cfg, _ = pe.load_config()
    f = tmp_path / "c.json"
    f.write_text(json.dumps(cfg, indent=2), encoding="utf-8")
    with pytest.raises(pe.Stop, match="not the frozen version"):
        pe.load_config(f)


# --------------------------------------------------------------------------- the reading
def _good():
    return [0.004 + 0.001 * (i % 3) for i in range(110)]


def test_a_sensitivity_keeps_the_primary_thresholds_and_drops_the_doubled_cost_tests(monkeypatch):
    monkeypatch.setattr(pe, "stationary_bootstrap_lower", lambda x, b, **k: 1e-4 if min(x) > 0 else -1.0)
    zero, bad = [0.0] * 110, [-0.0004] * 110
    z = {"base": tp.weeks(zero), "stress": tp.weeks(zero)}
    primary = pe.reading({"base": tp.weeks(_good()), "stress": tp.weeks(bad)}, z, 31, 30, -0.05, -0.05)
    assert primary["reading"] == "not met" and not primary["checks"]["stress_vs_c2"]
    sens = pe.reading({"base": tp.weeks(_good()), "stress": tp.weeks(bad)}, z, 31, 30, -0.05, -0.05, stress_tests=False)
    assert sens["reading"].startswith("all thresholds met") and all(sens["checks"].values())
    assert "stress_vs_c2" not in sens["checks"] and "stress_vs_matched" not in sens["checks"]
    assert sens["stress_advantage_vs_c2"] is None and sens["stress_advantage_vs_matched"] is None
    weak = pe.reading({"base": tp.weeks(zero), "stress": tp.weeks(zero)}, z, 31, 30, -0.05, -0.05, stress_tests=False)
    assert weak["reading"] == "not met" and not weak["checks"]["t_vs_c2"]  # the primary thresholds still bind


@pytest.mark.parametrize("stress_tests", [True, False])
def test_any_unresolved_corporate_action_withholds(monkeypatch, stress_tests):
    monkeypatch.setattr(pe, "stationary_bootstrap_lower", lambda x, b, **k: 1e-4 if min(x) > 0 else -1.0)
    z = {"base": tp.weeks([0.0] * 110), "stress": tp.weeks([0.0] * 110)}
    g = {"base": tp.weeks(_good()), "stress": tp.weeks(_good())}
    ok = pe.reading(g, z, 31, 30, -0.05, -0.05, stress_tests=stress_tests)
    assert ok["checks"]["corporate_actions_resolved"] and ok["reading"].startswith("all thresholds met")
    held = pe.reading(g, z, 31, 30, -0.05, -0.05, stress_tests=stress_tests, corporate_actions=1)
    assert not held["checks"]["corporate_actions_resolved"] and held["reading"] == "not met"


# --------------------------------------------------------------------------- the combination
def _primary(ok=True):
    return {"reading": "all thresholds met: for the owner's review" if ok else "not met",
            "checks": {"t_vs_c2": ok, "drawdown": True}}


def _veto(name, ok=True, checks=True):
    c3, c2 = pe.SCENARIO_VETOES[name]
    return {"c3": c3, "c2": c2, "reading": "x", "checks": {"t_vs_c2": ok, "bootstrap": True} if checks else None,
            "mean_vs_c2": 0.01, "nw_t_vs_c2": 3.0}


def test_the_final_reading_needs_the_primary_and_every_veto():
    every = {k: _veto(k) for k in pe.SCENARIO_VETOES}
    out = pe.with_vetoes(_primary(), copy.deepcopy(every))
    assert out["checks"]["scenario_vetoes"] and out["reading"].startswith("all thresholds met")
    for name in pe.SCENARIO_VETOES:
        for bad in (_veto(name, ok=False), _veto(name, checks=False)):
            out = pe.with_vetoes(_primary(), dict(copy.deepcopy(every), **{name: bad}))
            assert not out["checks"]["scenario_vetoes"] and out["reading"] == "not met"
        short = {k: v for k, v in copy.deepcopy(every).items() if k != name}
        assert pe.with_vetoes(_primary(), short)["reading"] == "not met"   # a missing veto withholds too
    assert pe.with_vetoes(_primary(False), copy.deepcopy(every))["reading"] == "not met"


def test_a_veto_carries_only_its_checks_never_a_return():
    every = {k: _veto(k) for k in pe.SCENARIO_VETOES}
    out = pe.with_vetoes(_primary(), every)
    for v in out["scenario_vetoes"].values():
        assert set(v) == {"c3", "c2", "reading", "checks"}
    assert out["scenario_vetoes"]["adverse_veto"]["c3"] == "D2" and out["scenario_vetoes"]["adverse_veto"]["c2"] == "D0"


def test_without_veto_replays_the_reading_is_unchanged():
    p = _primary()
    assert pe.with_vetoes(p, {}) is p and "scenario_vetoes" not in p
    interim = {"reading": "collecting: 3 of 104 forward weeks"}
    out = pe.with_vetoes(interim, {k: _veto(k, checks=False) for k in pe.SCENARIO_VETOES})
    assert out["reading"].startswith("collecting") and "checks" not in out and len(out["scenario_vetoes"]) == 3


@pytest.fixture
def fast_boot(monkeypatch):
    monkeypatch.setattr(pe, "stationary_bootstrap_lower", lambda x, b, **k: 1e-4 if x and min(x) > 0 else -1.0)


def _decision(veto_books, n=104):
    dates = [dt.date(2027, 1, 8) + dt.timedelta(weeks=i) for i in range(n + 1)]
    forms = [(d.isoformat(), (d + dt.timedelta(days=3)).isoformat()) for d in dates]
    sims = {arm: {lv: r8._book(forms, arm == "c3", None) for lv in pe.FEE_MULT} for arm in pe.ARMS}
    pr = dict(forms=forms, sims=sims, scenarios={}, empty_book_differences=0,
              veto_sims={arm: {sc: veto_books(forms, arm, sc) for sc in ("D0", "D2")} for arm in ("c3", "c2")})
    res = dict(sessions=len(forms), new_frozen={}, new_bars=[], new_events=[], records_outside_windows=0, late_records=0,
               history_late_records=0, code_level_issuers=0, periods={"forward": pr})
    return pe.report_of(res, bootstrap=True)["periods"]["forward"]["c3_vs_c2"]


def test_the_report_applies_every_scenario_veto_to_the_forward_reading(fast_boot):
    same = _decision(lambda forms, arm, sc: r8._book(forms, arm == "c3", None))
    assert same["checks"]["scenario_vetoes"] and all(same["checks"].values())
    assert set(same["scenario_vetoes"]) == set(pe.SCENARIO_VETOES)
    assert all(v["checks"] and all(v["checks"].values()) for v in same["scenario_vetoes"].values())
    # C-2 at D0 as good as C-3 at D2: the adverse veto fails, the sensitivities stand, the reading is withheld
    adverse = _decision(lambda forms, arm, sc: r8._book(forms, arm == "c3" or sc == "D0", None))
    assert adverse["reading"] == "not met" and not adverse["checks"]["scenario_vetoes"]
    v = adverse["scenario_vetoes"]
    assert not v["adverse_veto"]["checks"]["t_vs_c2"] and v["adverse_veto"]["reading"] == "not met"
    assert set(v["adverse_veto"]) == {"c3", "c2", "reading", "checks"}               # never a return
    assert all(adverse["checks"][k] for k in adverse["checks"] if k != "scenario_vetoes")


def test_an_incomplete_veto_replay_withholds(fast_boot):
    def books(forms, arm, sc):
        b = r8._book(forms, arm == "c3", None)
        if arm == "c3" and sc == "D2":
            b["at_formation"].pop(forms[50][0])                                  # a missing mark inside the window
        return b
    out = _decision(books)
    assert out["reading"] == "not met" and not out["checks"]["scenario_vetoes"]
    for name in ("adverse_veto", "pessimistic_sensitivity"):                     # both replay C-3 at D2
        ck = out["scenario_vetoes"][name]["checks"]
        assert not ck or not ck["evidence_complete"]                             # a short replay has no checks at all
    ok = out["scenario_vetoes"]["optimistic_sensitivity"]["checks"]
    assert ok and all(ok.values())


@pytest.mark.parametrize("defect", ["matched", "day"])
def test_a_veto_replay_with_a_defective_matched_path_withholds(fast_boot, defect):
    def books(forms, arm, sc):
        b = r8._book(forms, arm == "c3", None)
        if arm == "c3" and sc == "D0":                                           # every mark present, one defect inside
            if defect == "matched":
                b["daily"][50]["matched_wealth"] = float("nan")
            else:
                b["daily"].pop(50)
        return b
    out = _decision(books)
    assert out["reading"] == "not met" and not out["checks"]["scenario_vetoes"]
    ck = out["scenario_vetoes"]["optimistic_sensitivity"]["checks"]
    assert ck is not None and not ck["evidence_complete"]
    assert out["scenario_vetoes"]["adverse_veto"]["checks"]["evidence_complete"]   # C-3 at D2 is whole


@pytest.mark.parametrize("where", ["c3", "c2", "veto"])
def test_an_action_counts_inside_the_window_and_never_after_the_cutoff(fast_boot, where):
    def books(when):
        def make(forms, arm, sc):
            b = r8._book(forms, arm == "c3", None)
            if where == "veto" and arm == "c2" and sc == "D0":
                b["ca_events"] = [{"date": when(forms), "symbol": "ZQZ.US", "kind": "holding"}]
            return b
        return make

    def run(when):
        dates = [dt.date(2027, 1, 8) + dt.timedelta(weeks=i) for i in range(106)]   # two weeks past the window
        forms = [(d.isoformat(), (d + dt.timedelta(days=3)).isoformat()) for d in dates]
        sims = {arm: {lv: r8._book(forms, arm == "c3", None) for lv in pe.FEE_MULT} for arm in pe.ARMS}
        if where != "veto":
            sims[where]["stress"]["ca_events"] = [{"date": when(forms), "symbol": "ZQZ.US", "kind": "holding"}]
        pr = dict(forms=forms, sims=sims, scenarios={}, empty_book_differences=0,
                  veto_sims={arm: {sc: books(when)(forms, arm, sc) for sc in ("D0", "D2")} for arm in ("c3", "c2")})
        res = dict(sessions=len(forms), new_frozen={}, new_bars=[], new_events=[], records_outside_windows=0,
                   late_records=0, history_late_records=0, code_level_issuers=0, periods={"forward": pr})
        return pe.report_of(res, bootstrap=True)["periods"]["forward"]["c3_vs_c2"]
    inside = run(lambda forms: forms[104][0])                                    # on the cutoff itself
    assert not inside["checks"]["corporate_actions_resolved"] and inside["reading"] == "not met"
    later = run(lambda forms: forms[105][0])                                     # after the cutoff: never counted
    assert later["checks"]["corporate_actions_resolved"] and later["reading"].startswith("all thresholds met")


# --------------------------------------------------------------------------- the corporate-action record
def _flat_run(ev, arm="c2", gone_after_entry=False):
    days = tp.sess("2026-09-04", "2026-11-27")
    forms = [(f, e) for f, e in pe.formations(days, "2026-09-04") if e]
    mem = tp.mem_of({d: {"ZQA.US": 1, "ZQX.US": None} for d in days})
    rows = tp.flat(["SPY.US", "ZQA.US"], days)
    return days, forms, pe.simulate(arm, forms, days, mem, pe.Bars(rows, ev(days, forms)), {}, {}, {}, {}, "base",
                                    days[-1], {forms[0][0]})


def test_a_holdings_unresolved_corporate_action_is_recorded():
    days, forms, sim = _flat_run(lambda days, forms: {})
    assert sim["ca_events"] == []
    on = lambda days, forms: {"ZQA.US": {days[days.index(forms[0][1]) + 3]: ("corporate_action", 0.5)}}  # noqa: E731
    days, forms, sim = _flat_run(on)
    want = days[days.index(forms[0][1]) + 3]
    assert sim["ca_events"] == [{"date": want, "symbol": "ZQA.US", "kind": "holding"}]
    assert sim["flags"]["corporate_actions"] == 1


def test_a_benchmark_corporate_action_counts_only_while_matched_units_are_held():
    held = lambda days, forms: {"SPY.US": {days[days.index(forms[0][1]) + 3]: ("corporate_action", 0.5)}}  # noqa: E731
    days, forms, sim = _flat_run(held)
    assert sim["ca_events"] == [{"date": days[days.index(forms[0][1]) + 3], "symbol": "SPY.US", "kind": "benchmark"}]
    before = lambda days, forms: {"SPY.US": {days[1]: ("corporate_action", 0.5)}}   # noqa: E731 - nothing held yet
    _d, _f, sim = _flat_run(before)
    assert sim["ca_events"] == []
    at_entry = lambda days, forms: {"SPY.US": {forms[0][1]: ("corporate_action", 0.5)}}  # noqa: E731 - bought after the ex-open
    _d, _f, sim = _flat_run(at_entry)
    assert sim["ca_events"] == []


def test_a_benchmark_corporate_action_counts_while_matched_units_are_queued():
    days = tp.sess("2026-09-04", "2026-11-27")
    forms = [(f, e) for f, e in pe.formations(days, "2026-09-04") if e]
    ex = forms[4][1]
    nxt = days[days.index(ex) + 1]
    rows = [dict(r, open=None) if r["symbol"] == "SPY.US" and r["date"] == ex else r for r in tp.flat(["SPY.US", "ZQA.US"], days)]
    one = tp.mem_of({d: ({"ZQA.US": 1, "ZQX.US": None} if d <= forms[0][0] else {"ZQX.US": None}) for d in days})
    sim = pe.simulate("c2", forms, days, one, pe.Bars(rows, {"SPY.US": {nxt: ("corporate_action", 0.5)}}), {}, {}, {}, {},
                      "base", days[-1], {forms[0][0]})
    assert sim["trades"] and sim["trades"][0]["exit_date"] == ex                 # the stock left; its matched sale waited
    assert {"date": nxt, "symbol": "SPY.US", "kind": "benchmark"} in sim["ca_events"]


def test_the_report_passes_every_unresolved_action_through_the_cutoff(monkeypatch):
    days, calls = tp.world()
    calls = [dict(c, after_known_at=c["after_at"], before_known_at=c["before_at"]) for c in calls]
    snaps = [(tp.CAL.open_at(d) - dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ") for d in days]
    bars = tp.Archive(days, calls).query("symbol_bars_daily")
    for b in bars:
        if b["symbol"] == "ZQA.US" and b["date"] >= "2027-01-20":
            b["close"] *= 3.0                                                     # an unadjusted jump: an unresolved action
    res = pe.compute(calls, snaps, bars, {}, {d: "calm" for d in days}, {}, [], {}, [], [], tp.CAL,
                     "pre_open_snapshot", dt.datetime(2027, 1, 30, tzinfo=UTC), forward_enabled=True)
    fw = res["periods"]["forward"]
    assert set(fw["veto_sims"]) == {"c3", "c2"} and all(set(v) == {"D0", "D2"} for v in fw["veto_sims"].values())
    assert "veto_sims" not in res["periods"].get("history", {}) or not res["periods"]["history"]["veto_sims"]
    books = [fw["sims"][a][lv] for a in ("c3", "c2") for lv in pe.FEE_MULT] + \
        [v for a in fw["veto_sims"].values() for v in a.values()]
    total = sum(len(b["ca_events"]) for b in books)
    assert total >= 1
    seen = []
    real = pe.reading

    def spy(*a, **k):
        seen.append((k.get("stress_tests", True), k.get("corporate_actions")))
        return real(*a, **k)
    monkeypatch.setattr(pe, "reading", spy)
    rep = pe.report_of(res, bootstrap=False)["periods"]["forward"]["c3_vs_c2"]
    assert seen[-4] == (True, total)                                             # the forward primary: no cutoff yet
    assert seen[-3:] == [(False, total)] * 3                                     # each veto sees the same count
    assert all(st for st, _n in seen[:-4])                                       # the history replay has no vetoes
    assert set(rep["scenario_vetoes"]) == set(pe.SCENARIO_VETOES)


# --------------------------------------------------------------------------- the owner clock (non-blocking item)
def _owners(run="pe-a", stamp=STAMP):
    days = ["2027-01-04", "2027-01-05", "2027-01-06"]
    return [{"symbol": c, "date": d, "issuer": "S-" + c, "issuer_basis": "security_id", "recorded_run": run,
             "recorded_on": stamp} for c in ("ZQA.US", "ZQB.US") for d in days], days


def test_every_owner_row_carries_its_receipts_clock():
    rows, sess = _owners()
    rc = pe.owner_receipt(rows, "pe-a", STAMP)
    assert pe.verify_owners(rows, [rc], sess, {})
    assert pe.verify_owners(rows, [dict(rc, recorded_on="2027-01-07 00:00:00 UTC")], sess, {})   # one instant, two spellings
    for bad in ("2027-01-07T00:00:00.000001Z", None, "", "not a time"):
        with pytest.raises(pe.Stop, match="receipt's clock"):
            pe.verify_owners(rows, [dict(rc, recorded_on=bad)], sess, {})
    bare = [{k: v for k, v in r.items() if k != "recorded_on"} for r in rows]
    with pytest.raises(pe.Stop, match="receipt's clock"):                      # no clock on either side is no match
        pe.verify_owners(bare, [dict(pe.owner_receipt(bare, "pe-a", STAMP), recorded_on=None)], sess, {})
    moved = [dict(r, recorded_on="2027-01-08T00:00:00.000000Z") if i == 3 else r for i, r in enumerate(rows)]
    with pytest.raises(pe.Stop, match="receipt's clock"):
        pe.verify_owners(moved, [rc], sess, {})


@pytest.mark.parametrize("where", ["none", "row", "receipt", "unclocked"])
def test_the_read_back_checks_the_clock(monkeypatch, where):
    run = "pe-20270107T000000Z-0123abcd"
    rows, _ = _owners(run=run)
    receipt = pe.owner_receipt(rows, run, STAMP)
    other = "2027-01-07T00:00:01.000000Z"
    back = [dict(r, recorded_on=other) if where == "row" and i == 0 else dict(r) for i, r in enumerate(rows)]
    back_rc = dict(receipt, recorded_on=other) if where == "receipt" else dict(receipt)
    if where == "unclocked":                                                     # nothing written, nothing read: no match
        receipt, back_rc = dict(receipt, recorded_on=None), dict(receipt, recorded_on=None)
        back = [dict(r, recorded_on=None) for r in back]

    def query(session, project, location, sql, label=None):
        return [back_rc] if f".{pe.T_OWNER_RUNS}`" in sql else back
    monkeypatch.setattr(pe.cs, "query_all", query)
    if where == "none":
        pe.verify_published_owners(object(), "p", "d", "us", run, rows, receipt)
    else:
        with pytest.raises(pe.Stop, match="clock read back differs"):
            pe.verify_published_owners(object(), "p", "d", "us", run, rows, receipt)
