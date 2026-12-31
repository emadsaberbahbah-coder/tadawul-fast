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
    assert sim["ca_events"] == [{"date": want, "symbol": "ZQA.US", "kind": "holding", "basis": "event"}]
    assert sim["flags"]["corporate_actions"] == 1


def test_a_benchmark_corporate_action_counts_only_while_matched_units_are_held():
    held = lambda days, forms: {"SPY.US": {days[days.index(forms[0][1]) + 3]: ("corporate_action", 0.5)}}  # noqa: E731
    days, forms, sim = _flat_run(held)
    assert sim["ca_events"] == [{"date": days[days.index(forms[0][1]) + 3], "symbol": "SPY.US", "kind": "benchmark",
                                 "basis": "event"}]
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
    assert {"date": nxt, "symbol": "SPY.US", "kind": "benchmark", "basis": "event"} in sim["ca_events"]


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
    books = [(a, fw["sims"][a][lv]) for a in ("c3", "c2") for lv in ("base", "stress")] + \
        [(a, v) for a, by in fw["veto_sims"].items() for v in by.values()]    # gross books are diagnostic (R4)
    total = sum(1 for a, b in books for e in b["ca_events"] if e["kind"] != "benchmark" or a == "c3")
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


# --------------------------------------------------------------------------- review of 573aa119 (own)
def test_with_required_vetoes_none_or_some_withholds():
    assert pe.with_vetoes(_primary(), {}, required=True)["reading"] == "not met"
    some = {k: _veto(k) for k in list(pe.SCENARIO_VETOES)[:2]}
    out = pe.with_vetoes(_primary(), some, required=True)
    assert out["reading"] == "not met" and not out["checks"]["scenario_vetoes"]
    every = {k: _veto(k) for k in pe.SCENARIO_VETOES}
    assert pe.with_vetoes(_primary(), every, required=True)["reading"].startswith("all thresholds met")


def _fz(sym, d, o, c):
    return {(sym, d): {"symbol": sym, "date": d, "open": o, "close": c, "volume": 1000.0}}


def test_every_restated_frozen_session_is_its_own_dispute():
    frozen = {**_fz("ZQA.US", "2027-01-19", 10.0, 10.0), **_fz("ZQA.US", "2027-01-20", 10.0, 10.0),
              **_fz("ZQA.US", "2027-01-21", 10.0, 10.0), **_fz("ZQA.US", "2027-01-22", 10.0, 10.0)}
    live = [tp.bar("ZQA.US", "2027-01-19", 10.0, 10.0), tp.bar("ZQA.US", "2027-01-20", 5.0, 5.0),
            tp.bar("ZQA.US", "2027-01-21", 10.0, 10.0), tp.bar("ZQA.US", "2027-01-22", 9.99, 10.0)]
    got = pe.find_disputes(frozen, {}, live, {})
    assert [(x["date"], x["kind"], x["field"]) for x in got] == [
        ("2027-01-20", "bar", "open"), ("2027-01-20", "bar", "close"), ("2027-01-22", "bar", "open")]
    assert got[0]["detail"] == "frozen open restated" and got[1]["detail"] == "frozen close restated"
    noise = [dict(r, close=r["close"] * (1 + 1e-9), open=r["open"] * (1 - 1e-9)) for r in
             [tp.bar("ZQA.US", d, 10.0, 10.0) for d in ("2027-01-19", "2027-01-20", "2027-01-21", "2027-01-22")]]
    minor = pe.find_disputes(frozen, {}, noise, {})                            # float noise restates no close
    assert {(x["field"], x["value"]) for x in minor} == {("open_minor", 10.0 * (1 - 1e-9))}
    assert len(minor) == 4                                                     # kept only to test whole-share boundaries
    assert pe.find_disputes(frozen, {}, [], {}) == []                          # nothing reported: nothing disputed


@pytest.mark.parametrize("live,fields", [(dict(open=0.0), ["open_valid"]), (dict(volume=0.0), ["open_valid", "close_valid"]),
                                         (dict(close=0.0), ["open_valid", "close_valid"]), (dict(volume=5.0), [])])
def test_a_bar_whose_validity_changes_is_disputed(live, fields):
    frozen = _fz("ZQA.US", "2027-01-20", 10.0, 10.0)
    got = pe.find_disputes(frozen, {}, [dict(tp.bar("ZQA.US", "2027-01-20", 10.0, 10.0), **live)], {})
    assert [x["field"] for x in got] == fields


@pytest.mark.parametrize("live,want", [(("corporate_action", 0.5), True), (("dividend", 0.05), True),
                                       (("dividend", 0.1), False), (None, False)])
def test_a_frozen_dividend_never_hides_a_later_report(live, want):
    frozen = {("ZQA.US", "2027-01-20"): {"symbol": "ZQA.US", "date": "2027-01-20", "kind": "dividend", "gross": 0.1,
                                         "factor": None}}
    pair = [tp.bar("ZQA.US", "2027-01-19", 10.0, 10.0), tp.bar("ZQA.US", "2027-01-20", 10.0, 10.0)]   # R4 (a1859e8b)
    assert pe.find_disputes({}, frozen, [], {"ZQA.US": {"2027-01-20": live}} if live else {}) == []   # no pair: unavailable
    got = pe.find_disputes({}, frozen, pair if live else [], {"ZQA.US": {"2027-01-20": live}} if live else {})
    assert bool(got) is want
    if want:
        assert got[0]["kind"] == "event" and got[0]["detail"].startswith("frozen dividend, now reported as")


def test_the_decision_lock_is_the_terminal_formation_close():
    cal = pe.Calendar(tp.CAL.holidays | {"2029-01-01"}, tp.CAL.early, tp.CAL.first, "2029-02-02")
    days = cal.sessions("2027-01-04", "2029-01-12")
    forms = pe.formations(days, pe.FORWARD_FROM)
    done = [(f, e) for f, e in forms if e]
    assert len(done) > 104
    assert pe.decision_lock(forms, cal) == cal.close_at(done[104][0]) and done[104][0] == "2029-01-05"
    assert pe.decision_lock(done[:104], cal) is None                          # an incomplete window locks nothing
    assert pe.decision_lock(done[:104] + [(done[104][0], None)], cal) is None  # its execution open not yet known


def _dispute_run(disputes, mem=None, arm="c2", rows=None):
    days = tp.sess("2026-09-04", "2026-11-27")
    forms = [(f, e) for f, e in pe.formations(days, "2026-09-04") if e]
    mem = mem or tp.mem_of({d: {"ZQA.US": 1, "ZQX.US": None} for d in days})
    rows = rows or tp.flat(["SPY.US", "ZQA.US"], days)
    sim = pe.simulate(arm, forms, days, mem, pe.Bars(rows, {}, disputes(days, forms)), {}, {}, {}, {}, "base",
                      days[-1], {forms[0][0]})
    return days, forms, sim


def test_a_dispute_marks_a_holding_carried_into_its_session_and_its_exit_open():
    days, forms, sim = _dispute_run(lambda days, forms: {})
    t = sim["trades"][0]
    assert sim["ca_events"] == [] and t["entry_date"] == forms[0][1] and t["exit_date"]

    def marks(d):
        _d, _f, s2 = _dispute_run(lambda days, forms: {"ZQA.US": {d: "event"}})
        assert s2["trades"] == sim["trades"] and s2["daily"] == sim["daily"]   # a dispute moves no price or cash
        return [e for e in s2["ca_events"] if e["date"] == d and e["symbol"] == "ZQA.US"]
    for d in (days[days.index(t["entry_date"]) + 2], t["exit_date"]):          # held overnight; the exit open itself
        assert marks(d) == [{"date": d, "symbol": "ZQA.US", "kind": "holding", "basis": "discrepancy"}]
    after = days[days.index(t["exit_date"]) + 1]
    carried = any(x["entry_date"] < after <= (x["exit_date"] or "9999") for x in sim["trades"] if x["symbol"] == "ZQA.US")
    assert bool(marks(after)) is carried                                       # only a later holding of the code

def test_a_bar_dispute_on_the_entry_open_marks_it_and_an_event_dispute_does_not():
    _d, forms, sim = _dispute_run(lambda days, forms: {"ZQA.US": {forms[0][1]: "bar"}})
    assert {"date": forms[0][1], "symbol": "ZQA.US", "kind": "holding", "basis": "discrepancy"} in sim["ca_events"]
    _d, forms, sim = _dispute_run(lambda days, forms: {"ZQA.US": {forms[0][1]: "event"}})
    assert not [e for e in sim["ca_events"] if e["date"] == forms[0][1]]       # bought after the ex-open
    _d, forms, sim = _dispute_run(lambda days, forms: {"SPY.US": {forms[0][1]: "bar"}})
    assert {"date": forms[0][1], "symbol": "SPY.US", "kind": "benchmark", "basis": "discrepancy"} in sim["ca_events"]


def test_a_benchmark_dispute_counts_while_matched_units_are_held_and_never_for_the_index_book():
    held = lambda days, forms: {"SPY.US": {days[days.index(forms[0][1]) + 2]: "event"}}  # noqa: E731
    days, forms, sim = _dispute_run(held)
    d = days[days.index(forms[0][1]) + 2]
    assert sim["ca_events"] == [{"date": d, "symbol": "SPY.US", "kind": "benchmark", "basis": "discrepancy"}]
    _d, _f, sim = _dispute_run(lambda days, forms: {"SPY.US": {days[1]: "event"}})
    assert sim["ca_events"] == []                                              # nothing matched held yet
    _d, _f, sim = _dispute_run(held, arm="spy_bh")
    assert sim["ca_events"] == []


def test_a_dispute_never_touches_a_holding_withheld_under_another_owner():
    days, calls = tp.world()
    calls = [dict(c, after_known_at=c["after_at"], before_known_at=c["before_at"]) for c in calls]
    snaps = [(tp.CAL.open_at(d) - dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ") for d in days]
    bars = tp.Archive(days, calls).query("symbol_bars_daily")
    eps = [{"symbol": "ZQA.US", "security_id": "S1", "status": "verified", "valid_from": None, "valid_to": "2027-01-14"},
           {"symbol": "ZQA.US", "security_id": "S2", "status": "verified", "valid_from": "2027-01-15", "valid_to": None}]
    dispute = [{"symbol": "ZQA.US", "date": "2027-01-20", "kind": "bar", "detail": "x", "recorded_run": "pe-x",
                "recorded_on": "2027-01-21T00:00:00.000000Z"}]
    res = pe.compute(calls, snaps, bars, {}, {d: "calm" for d in days}, {}, eps, {}, [], [], tp.CAL,
                     "pre_open_snapshot", dt.datetime(2027, 1, 30, tzinfo=UTC), forward_enabled=True,
                     frozen_disputes=dispute)
    sim = res["periods"]["forward"]["sims"]["c3"]["base"]
    held = [t for t in sim["trades"] if t["symbol"] == "ZQA.US" and t["issuer"] == "S1"]
    assert len(held) == 1 and held[0]["status"] == "identity"
    new_owner = any(x["symbol"] == "ZQA.US" and x["issuer"] == "S2" and x["entry_date"] < "2027-01-20" <= (x["exit_date"] or "9999")
                    for x in sim["trades"])
    marks = [e for e in sim["ca_events"] if e["symbol"] == "ZQA.US" and e["date"] == "2027-01-20"]
    assert bool(marks) is new_owner                                            # the withheld holding is never marked

def test_disputes_are_frozen_once_and_carried_to_the_next_run():
    res = {"new_frozen": {}, "new_bars": [], "new_events": [], "new_owners": [], "windows": {},
           "new_disputes": [{"symbol": "ZQA.US", "date": "2027-01-20", "kind": "bar", "detail": "frozen close restated"}]}
    fz = pe.freeze_rows(res, "pe-r", STAMP, "pre_open_snapshot")
    assert fz["discrepancies"] == [dict(res["new_disputes"][0], recorded_run="pe-r", recorded_on=STAMP)]
    assert pe.T_DISPUTES in pe.SPECS and pe.T_DISPUTES in pe.FROZEN_COLS
    names = [f["name"] for f in pe.SCHEMA_DISPUTES]
    assert names == ["symbol", "date", "kind", "field", "detail", "value", "recorded_run", "recorded_on"]
    assert "recorded_on" in pe.FROZEN_COLS[pe.T_DISPUTES] and "kind" in pe.FROZEN_COLS[pe.T_DISPUTES]


def test_a_frozen_dispute_without_a_clock_stops_once_the_window_is_locked(monkeypatch):
    monkeypatch.setattr(pe, "decision_lock", lambda forms, cal: dt.datetime(2027, 1, 25, 14, 30, tzinfo=UTC))
    days, calls = tp.world()
    calls = [dict(c, after_known_at=c["after_at"], before_known_at=c["before_at"]) for c in calls]
    snaps = [(tp.CAL.open_at(d) - dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ") for d in days]
    bars = tp.Archive(days, calls).query("symbol_bars_daily")
    args = (calls, snaps, bars, {}, {d: "calm" for d in days}, {}, [], {}, [], [], tp.CAL, "pre_open_snapshot",
            dt.datetime(2027, 1, 30, tzinfo=UTC))
    bad = [{"symbol": "ZQA.US", "date": "2027-01-20", "kind": "bar", "detail": "x", "recorded_run": "pe-x", "recorded_on": None}]
    with pytest.raises(pe.Stop, match="without a readable clock"):
        pe.compute(*args, forward_enabled=True, frozen_disputes=bad)
    early = [dict(bad[0], recorded_on="2027-01-21T00:00:00.000000Z")]
    late = [dict(bad[0], recorded_on="2027-01-26T00:00:00.000000Z")]
    a = pe.compute(*args, forward_enabled=True, frozen_disputes=early)
    b = pe.compute(*args, forward_enabled=True, frozen_disputes=late)
    assert a["late_discoveries"]["discrepancies"] == 0
    assert b["late_discoveries"]["discrepancies"] == 1                         # after the lock: audit record only
    assert a["decision_lock"] == "2027-01-25T14:30:00.000000Z"
    rep = pe.report_of(b, bootstrap=False)["periods"]["forward"]
    assert rep["audit"]["late_discoveries"]["discrepancies"] == 1


@pytest.mark.parametrize("level,arm,kind,counted", [("gross", "c3", "holding", False), ("base", "c2", "benchmark", False),
                                                    ("stress", "c3", "benchmark", True), ("base", "c2", "holding", True)])
def test_only_registered_exposures_count(fast_boot, level, arm, kind, counted):
    def books(forms, a, sc):
        return r8._book(forms, a == "c3", None)
    dates = [dt.date(2027, 1, 8) + dt.timedelta(weeks=i) for i in range(105)]
    forms = [(d.isoformat(), (d + dt.timedelta(days=3)).isoformat()) for d in dates]
    sims = {a: {lv: r8._book(forms, a == "c3", None) for lv in pe.FEE_MULT} for a in pe.ARMS}
    sims[arm][level]["ca_events"] = [{"date": forms[10][0], "symbol": "ZQZ.US", "kind": kind, "basis": "event"}]
    pr = dict(forms=forms, sims=sims, scenarios={}, empty_book_differences=0,
              veto_sims={a: {sc: books(forms, a, sc) for sc in ("D0", "D2")} for a in ("c3", "c2")})
    res = dict(sessions=len(forms), new_frozen={}, new_bars=[], new_events=[], records_outside_windows=0, late_records=0,
               history_late_records=0, code_level_issuers=0, periods={"forward": pr})
    out = pe.report_of(res, bootstrap=True)["periods"]["forward"]["c3_vs_c2"]
    assert out["unresolved_corporate_actions"] == (1 if counted else 0)
    assert out["checks"]["corporate_actions_resolved"] is (not counted)


def test_a_frozen_event_reported_as_another_kind_is_disputed_even_at_the_same_amount():
    frozen = {("ZQA.US", "2027-01-20"): {"symbol": "ZQA.US", "date": "2027-01-20", "kind": "dividend", "gross": 0.5,
                                         "factor": None}}
    pair = [tp.bar("ZQA.US", "2027-01-19", 10.0, 10.0), tp.bar("ZQA.US", "2027-01-20", 5.0, 5.0)]   # R4 (a1859e8b)
    got = pe.find_disputes({}, frozen, pair, {"ZQA.US": {"2027-01-20": ("corporate_action", 0.5)}})
    assert [x["kind"] for x in got] == ["event"]


@pytest.mark.parametrize("order", [("bar", "event"), ("event", "bar")])
def test_disputes_merge_by_aspect_in_any_order(order):
    rows = [{"symbol": "zqa.us", "date": "2027-01-20", "kind": k} for k in order] + \
        [{"symbol": "ZQA.US", "date": "2027-01-21", "kind": "event"},
         {"symbol": "ZQA.US", "date": "2027-01-22", "kind": "bar", "field": "close"},
         {"symbol": "ZQA.US", "date": "2027-01-22", "kind": "bar", "field": "open_minor", "value": 9.5}]
    rows.append({"symbol": "ZQA.US", "date": "2027-01-22", "kind": "bar", "field": "open_minor", "value": 9.4})
    rows.append({"symbol": "ZQA.US", "date": "2027-01-22", "kind": "bar", "field": "open_minor", "value": 9.5})
    m = pe.dispute_map(rows)["ZQA.US"]
    assert m["2027-01-20"]["aspects"] == {"open", "close", "open_valid", "close_valid", "event"}
    assert m["2027-01-21"]["aspects"] == {"event"}
    assert m["2027-01-22"] == {"aspects": {"close", "open_minor"}, "opens": (9.4, 9.5)}      # every revision kept


def test_a_known_dispute_is_never_frozen_twice():
    days, calls = tp.world()
    calls = [dict(c, after_known_at=c["after_at"], before_known_at=c["before_at"]) for c in calls]
    snaps = [(tp.CAL.open_at(d) - dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ") for d in days]
    bars = tp.Archive(days, calls).query("symbol_bars_daily")
    live = next(b for b in bars if b["symbol"] == "ZQA.US" and b["date"] >= "2027-01-11")
    frozen_bar = [{"symbol": "ZQA.US", "date": live["date"], "open": live["open"], "close": live["close"] * 1.5,
                   "volume": live["volume"], "recorded_run": "pe-x", "recorded_on": "2027-01-12T00:00:00.000000Z"}]
    args = (calls, snaps, bars, {}, {d: "calm" for d in days}, {}, [], {}, frozen_bar, [], tp.CAL, "pre_open_snapshot",
            dt.datetime(2027, 1, 30, tzinfo=UTC))
    first = pe.compute(*args, forward_enabled=True)
    assert [(x["symbol"], x["date"], x["kind"]) for x in first["new_disputes"]] == [("ZQA.US", live["date"], "bar")]
    seen = [dict(first["new_disputes"][0], recorded_run="pe-y", recorded_on="2027-01-30T00:00:00.000000Z")]
    again = pe.compute(*args, forward_enabled=True, frozen_disputes=seen)
    assert again["new_disputes"] == []


# --------------------------------------------------------------------------- review of 86899234 (own)
def _div(gross=0.1):
    return {("ZQA.US", "2027-01-20"): {"symbol": "ZQA.US", "date": "2027-01-20", "kind": "dividend", "gross": gross,
                                       "factor": None}}


@pytest.mark.parametrize("bars,want", [
    ([("2027-01-19", 10.0), ("2027-01-20", 10.0)], True),                     # a complete pair implying nothing
    ([("2027-01-20", 10.0)], False),                                          # no earlier bar: unavailable
    ([("2027-01-19", 10.0)], False),                                          # no bar on the ex-date: unavailable
    ([], False)])
def test_a_withdrawn_dividend_is_told_from_unavailable_evidence(bars, want):
    live = [tp.bar("ZQA.US", d, c, c) for d, c in bars]
    got = pe.find_disputes({}, _div(), live, pe.detect_events(live, "2026-01-01"))
    assert bool(got) is want
    if want:
        assert got[0]["kind"] == "event" and "withdrawn" in got[0]["detail"]


def _run_aspect(asp, d_of, arm="c2", rows=None, mem=None):
    return _dispute_run(lambda days, forms: {"ZQA.US": {d_of(days, forms): {"aspects": frozenset(asp), "open": None}}},
                        arm=arm, rows=rows, mem=mem)


def test_a_close_correction_after_a_completed_exit_open_marks_nothing():
    days, forms, base = _dispute_run(lambda days, forms: {})
    t = base["trades"][0]
    at_exit = lambda days, forms: t["exit_date"]                               # noqa: E731
    assert len(base["trades"]) == 1                                            # nothing else holds the code that day
    _d, _f, sim = _run_aspect({"close"}, at_exit)
    assert not [e for e in sim["ca_events"] if e["date"] == t["exit_date"]]
    _d, _f, sim = _run_aspect({"open"}, at_exit)
    assert {"date": t["exit_date"], "symbol": "ZQA.US", "kind": "holding", "basis": "discrepancy"} in sim["ca_events"]


def test_an_open_correction_marks_only_an_execution_at_that_open():
    days, forms, base = _dispute_run(lambda days, forms: {})
    t = base["trades"][0]
    mid = days[days.index(t["entry_date"]) + 2]                                # held, nothing executes at this open
    _d, _f, sim = _run_aspect({"open"}, lambda days, forms: mid)
    assert not [e for e in sim["ca_events"] if e["date"] == mid]
    _d, _f, sim = _run_aspect({"close"}, lambda days, forms: mid)
    assert [e["kind"] for e in sim["ca_events"] if e["date"] == mid and e["symbol"] == "ZQA.US"] == ["holding"]


def test_an_exit_that_failed_at_a_disputed_open_is_marked():
    days, forms, base = _dispute_run(lambda days, forms: {})
    t = base["trades"][0]
    rows = [dict(r, open=None) if r["symbol"] == "ZQA.US" and r["date"] == t["exit_date"] else r
            for r in tp.flat(["SPY.US", "ZQA.US"], days)]
    _d, _f, sim = _run_aspect({"open_valid"}, lambda days, forms: t["exit_date"], rows=rows)
    assert {"date": t["exit_date"], "symbol": "ZQA.US", "kind": "holding", "basis": "discrepancy"} in sim["ca_events"]
    _d, _f, sim = _run_aspect({"open"}, lambda days, forms: t["exit_date"], rows=rows)
    assert not [e for e in sim["ca_events"] if e["date"] == t["exit_date"]]   # a price no exit could use


def test_an_unfunded_pick_at_a_disputed_open_is_marked():
    days = tp.sess("2026-09-04", "2026-11-27")
    forms = [(f, e) for f, e in pe.formations(days, "2026-09-04") if e]
    rows = [dict(r, open=None) if r["symbol"] == "ZQA.US" and r["date"] == forms[0][1] else r
            for r in tp.flat(["SPY.US", "ZQA.US"], days)]
    _d, _f, sim = _run_aspect({"open_valid"}, lambda days, forms: forms[0][1], rows=rows)
    assert {"date": forms[0][1], "symbol": "ZQA.US", "kind": "holding", "basis": "discrepancy"} in sim["ca_events"]
    _d, _f, sim = _run_aspect({"close"}, lambda days, forms: forms[0][1], rows=rows)
    assert not [e for e in sim["ca_events"] if e["date"] == forms[0][1]]       # a close never decided the entry


@pytest.mark.parametrize("alt,hit", [(2500.0, True), (10.0 + 1e-7, False)])
def test_a_minor_open_counts_only_across_a_whole_share_boundary(alt, hit):
    def disputes(days, forms):
        return {"ZQA.US": {forms[0][1]: {"aspects": frozenset({"open_minor"}), "open": alt}}}
    days, forms, sim = _dispute_run(disputes)
    marks = [e for e in sim["ca_events"] if e["date"] == forms[0][1] and e["symbol"] == "ZQA.US"]
    assert bool(marks) is hit


def test_an_event_dispute_reaches_a_queued_sale_but_not_a_queued_purchase():
    days = tp.sess("2026-08-26", "2026-11-27")
    forms = [(f, e) for f, e in pe.formations(days, "2026-09-04") if e]
    f, ex = forms[0]
    nxt = days[days.index(ex) + 1]
    one = tp.mem_of({d: ({"ZQA.US": 1} if d <= f else {"ZQX.US": None}) for d in days})
    held_exit = forms[4][1]
    rows = [dict(r, open=None) if r["symbol"] == pe.SPY and r["date"] == held_exit else r
            for r in tp.flat([pe.SPY, "ZQA.US"], days)]
    after = days[days.index(held_exit) + 1]
    sim = pe.simulate("c2", forms, days, one, pe.Bars(rows, {}, {pe.SPY: {after: "event"}}), {}, {}, {}, {}, "base",
                      days[-1], {f})
    assert sim["trades"][0]["exit_date"] == held_exit                          # the matched sale waits for an open
    assert any(e["kind"] == "benchmark" and e["date"] == after for e in sim["ca_events"])
    rows2 = [dict(r, open=None) if r["symbol"] == pe.SPY and r["date"] == ex else r for r in tp.flat([pe.SPY, "ZQA.US"], days)]
    sim2 = pe.simulate("c2", forms, days, one, pe.Bars(rows2, {}, {pe.SPY: {nxt: "event"}}), {}, {}, {}, {}, "base",
                       days[-1], {f})
    assert not any(e["kind"] == "benchmark" and e["date"] == nxt for e in sim2["ca_events"])   # still cash


def test_the_venue_and_the_list_clock_are_frozen_and_bound():
    names = {"ZQA.US": {"eligible": True, "c2_keep": True, "c2_rank": 1, "upside": 30.0, "sector": "S", "issuer": "I",
                        "issuer_basis": "security_id", "record_id": "r", "recorded_at": dt.datetime(2027, 1, 4, tzinfo=UTC),
                        "known_at": None, "venue": "NYSE"}}
    res = {"new_frozen": {"2027-01-05": {"captures": 1, "names": names, "regime": None, "late": 0}},
           "windows": {"2027-01-05": (dt.datetime(2027, 1, 4, 21, tzinfo=UTC), dt.datetime(2027, 1, 5, 14, 30, tzinfo=UTC))},
           "new_bars": [], "new_events": [], "new_owners": []}
    fz = pe.freeze_rows(res, "pe-r", STAMP, "pre_open_snapshot")
    assert fz["members"][0]["venue"] == "NYSE" and fz["decisions"] == []
    back = pe.read_frozen(fz["sessions"], fz["members"])
    assert back["2027-01-05"]["names"]["ZQA.US"]["venue"] == "NYSE" and back["2027-01-05"]["recorded_on"] == STAMP
    moved = [dict(fz["members"][0], venue="NASDAQ")]
    with pytest.raises(pe.Stop, match="does not match its member rows"):
        pe.read_frozen(fz["sessions"], moved)                                  # the digest binds the venue
    assert "venue" in pe.FROZEN_COLS[pe.T_MEMBERS] and "recorded_on" in pe.FROZEN_COLS[pe.T_SESSIONS]
    dec = pe.freeze_rows(dict(res, new_decision={"cutoff": "2029-01-05", "evidence_cutoff": STAMP, "lists": 1}), "pe-r",
                         STAMP, "pre_open_snapshot")["decisions"]
    want = {"cutoff": "2029-01-05", "evidence_cutoff": STAMP, "lists": 1, "recorded_run": "pe-r", "recorded_on": STAMP}
    assert dec == [dict(want, record_sha256=pe.decision_seal(want))]
    assert pe.T_DECISIONS in pe.SPECS and [f["name"] for f in pe.SCHEMA_DECISIONS] == list(pe.DECISION_FIELDS) + ["record_sha256"]


def test_the_decision_record_is_made_once_and_then_binds_the_window():
    import test_portfolio_evidence_review_573aa119 as x
    monkey = pytest.MonkeyPatch()
    monkey.setattr(pe, "stationary_bootstrap_lower", lambda data, block, **kw: 1e-4 if data else None)
    try:
        first = x._compute(x.END)
        assert first["new_decision"]["cutoff"] == "2029-01-05" and first["decision_recorded_at"]
        saved = x._save(first, x.END)
        assert len(saved["decisions"]) == 1
        later = x._compute("2029-01-10", saved=saved)
        assert later["new_decision"] is None and later["decision_recorded_at"] == first["decision_recorded_at"]
        assert later["late_discoveries"]["bars"] > 0                          # the new day's bars: audit only
        broken = dict(saved, decisions=[dict(saved["decisions"][0], recorded_on=None)])
        with pytest.raises(pe.Stop, match="decision record has no readable clock"):
            x._compute("2029-01-10", saved=broken)
    finally:
        monkey.undo()


def _spy_aspect(asp, d_of, rows=None):
    return _dispute_run(lambda days, forms: {pe.SPY: {d_of(days, forms): {"aspects": frozenset(asp), "open": None}}}, rows=rows)


def test_each_matched_decision_at_a_disputed_benchmark_price_is_marked():
    days, forms, base = _dispute_run(lambda days, forms: {})
    t = base["trades"][0]
    mid = days[days.index(t["entry_date"]) + 2]

    def bench(sim, d):
        return [e for e in sim["ca_events"] if e["symbol"] == pe.SPY and e["date"] == d]
    assert bench(_spy_aspect({"open"}, lambda days, forms: t["entry_date"])[2], t["entry_date"])   # matched purchase
    assert bench(_spy_aspect({"open"}, lambda days, forms: t["exit_date"])[2], t["exit_date"])     # matched sale
    assert bench(_spy_aspect({"close"}, lambda days, forms: mid)[2], mid)                          # units valued
    assert not bench(_spy_aspect({"open"}, lambda days, forms: mid)[2], mid)                       # nothing traded
    after = days[days.index(t["exit_date"]) + 1]
    assert not bench(_spy_aspect({"close"}, lambda days, forms: after)[2], after)                 # nothing held


def test_a_deferred_matched_purchase_at_a_disputed_open_is_marked():
    days = tp.sess("2026-08-26", "2026-11-27")
    forms = [(f, e) for f, e in pe.formations(days, "2026-09-04") if e]
    f, ex = forms[0]
    nxt = days[days.index(ex) + 1]
    mem = tp.mem_of({d: {"ZQA.US": 1} for d in days})
    rows = [dict(r, open=None) if r["symbol"] == pe.SPY and r["date"] == ex else r for r in tp.flat([pe.SPY, "ZQA.US"], days)]
    for asp, want in (({"open"}, True), ({"close"}, True), (set(), False)):
        sim = pe.simulate("c3", forms, days, mem, pe.Bars(rows, {}, {pe.SPY: {nxt: {"aspects": frozenset(asp), "open": None}}}),
                          {}, {}, {}, {}, "base", days[-1], {f})
        assert any(e["kind"] == "benchmark" and e["date"] == nxt for e in sim["ca_events"]) is want


def test_an_open_that_becomes_executable_is_disputed():
    frozen = _fz("ZQA.US", "2027-01-20", None, 10.0)
    got = pe.find_disputes(frozen, {}, [tp.bar("ZQA.US", "2027-01-20", 10.0, 10.0)], {})
    assert [(x["field"], x["detail"]) for x in got] == [("open_valid", "execution validity changed")]


def test_new_lists_freeze_the_venue_of_the_run_that_froze_them():
    days, calls = tp.world()
    calls = [dict(c, after_known_at=c["after_at"], before_known_at=c["before_at"]) for c in calls]
    snaps = [(tp.CAL.open_at(d) - dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ") for d in days]
    bars = tp.Archive(days, calls).query("symbol_bars_daily")
    res = pe.compute(calls, snaps, bars, {}, {d: "calm" for d in days}, {"ZQA.US": "NYSE"}, [], {}, [], [], tp.CAL,
                     "pre_open_snapshot", dt.datetime(2027, 1, 30, tzinfo=UTC), forward_enabled=True)
    venues = {v["venue"] for m in res["new_frozen"].values() for sym, v in m["names"].items() if sym == "ZQA.US"}
    assert venues == {"NYSE"}
    others = {v["venue"] for m in res["new_frozen"].values() for sym, v in m["names"].items() if sym != "ZQA.US"}
    assert others <= {""}


def test_clockless_frozen_decision_evidence_stops_a_locked_run():
    import test_portfolio_evidence_review_573aa119 as x
    monkey = pytest.MonkeyPatch()
    monkey.setattr(pe, "stationary_bootstrap_lower", lambda data, block, **kw: 1e-4 if data else None)
    try:
        saved = x._save(x._compute(x.END), x.END)
        bars = [dict(r, recorded_on=None) if i == 0 else r for i, r in enumerate(saved["bars"])]
        with pytest.raises(pe.Stop, match="frozen decision evidence without a readable clock"):
            x._compute("2029-01-10", saved=dict(saved, bars=bars))
        sessions = [dict(r, recorded_on=None) if i == 0 else r for i, r in enumerate(saved["sessions"])]
        with pytest.raises(pe.Stop, match="frozen decision evidence without a readable clock"):
            x._compute("2029-01-10", saved=dict(saved, sessions=sessions))
    finally:
        monkey.undo()


# --------------------------------------------------------------------------- review of 25c90b1f (own)
LOCK = dt.datetime(2029, 1, 5, 21, 0, tzinfo=UTC)
NOW = dt.datetime(2029, 1, 10, 22, 0, tzinfo=UTC)


def _record(**over):
    row = {"cutoff": "2029-01-05", "evidence_cutoff": "2029-01-05T21:00:00.000000Z", "lists": 3, "lists_sha256": "a",
           "bars": 9, "bars_sha256": "b", "events": 0, "events_sha256": "c", "discrepancies": 0, "discrepancies_sha256": "d",
           "owners": 4, "owners_sha256": "e", "recorded_run": "pe-20290109T220000Z-0123abcd", "recorded_on": "2029-01-09T22:00:00.000000Z"}
    row = dict(row, record_sha256=pe.decision_seal(row))
    return dict(row, **over)


@pytest.mark.parametrize("change,stops", [
    ({}, None), ({"cutoff": "2029-01-06"}, "does not complete"), ({"evidence_cutoff": "2029-01-08T14:30:00.000000Z"}, "evidence cutoff"),
    ({"recorded_on": "2099-01-01T00:00:00.000000Z"}, "not credible"), ({"recorded_on": "2029-01-05T20:00:00.000000Z"}, "not credible"),
    ({"recorded_run": "pe-20290109T220001Z-0123abcd"}, "not credible"), ({"recorded_run": "pe-x"}, "not credible"),
    ({"recorded_run": "pe-20290109T220000Z-abcdef98"}, "own seal"), ({"bars": 10}, "own seal"),
    ({"recorded_on": None}, "no readable clock")])
def test_the_decision_record_is_verified_before_it_binds(change, stops):
    rows = [_record(**change)]
    if stops is None:
        got = pe.check_decision_record(rows, "2029-01-05", LOCK, NOW)
        assert got["recorded_on"] == "2029-01-09T22:00:00.000000Z" and got["bars"] == 9
    else:
        with pytest.raises(pe.Stop, match=stops):
            pe.check_decision_record(rows, "2029-01-05", LOCK, NOW)


def test_one_record_for_one_completed_window_only():
    assert pe.check_decision_record([], "2029-01-05", LOCK, NOW) is None
    with pytest.raises(pe.Stop, match="recorded twice"):
        pe.check_decision_record([_record(), _record()], "2029-01-05", LOCK, NOW)
    with pytest.raises(pe.Stop, match="does not complete"):
        pe.check_decision_record([_record()], None, None, NOW)                 # a window not yet complete


def test_the_decision_inputs_bind_every_list_price_event_and_dispute():
    names = {"ZQA.US": {"eligible": True, "c2_keep": True, "c2_rank": 1, "upside": 30.0, "sector": "S", "issuer": "I",
                        "issuer_basis": "security_id", "record_id": "r", "recorded_at": dt.datetime(2027, 1, 4, tzinfo=UTC),
                        "known_at": None, "venue": "NYSE"}}
    lists = [("2027-01-05", {"captures": 1, "names": names})]
    bars = [tp.bar("ZQA.US", "2027-01-05", 10.0, 10.0)]
    events = [{"symbol": "ZQA.US", "date": "2027-01-05", "kind": "dividend", "gross": 0.1, "factor": None}]
    disp = [{"symbol": "ZQA.US", "date": "2027-01-05", "kind": "bar", "field": "close", "value": None}]
    base = pe.decision_inputs(lists, bars, events, disp)
    assert base == pe.decision_inputs(lists, [dict(bars[0], adj_close=1.0)], events, disp)   # only what is frozen
    for other in (pe.decision_inputs([("2027-01-05", {"captures": 1, "names": {"ZQA.US": dict(names["ZQA.US"], venue="NASDAQ")}})],
                                     bars, events, disp),
                  pe.decision_inputs(lists, [dict(bars[0], open=10.000001)], events, disp),
                  pe.decision_inputs(lists, bars, [dict(events[0], gross=0.11)], disp),
                  pe.decision_inputs(lists, bars, events, []),
                  pe.decision_inputs([], bars, events, disp)):
        assert other != base


def test_every_distinct_minor_revision_has_its_own_key():
    a = {"symbol": "zqa.us", "date": "2027-01-11", "kind": "bar", "field": "open_minor", "value": 2490.2395}
    assert pe.dispute_key(a) != pe.dispute_key(dict(a, value=2490.241))
    assert pe.dispute_key(dict(a, field="close", value=1.0)) == pe.dispute_key(dict(a, field="close", value=2.0))


@pytest.mark.parametrize("back,ok", [("same", True), ("none", False), ("two", False), ("altered", False), ("unsealed", False)])
def test_the_decision_record_is_read_back_after_writing(monkeypatch, back, ok):
    row = _record()
    rows = {"same": [dict(row)], "none": [], "two": [dict(row), dict(row)], "altered": [dict(row, bars=10)],
            "unsealed": [dict(row, record_sha256="x")]}[back]
    monkeypatch.setattr(pe.cs, "query_all", lambda *a, **k: rows)
    if ok:
        pe.verify_published_decision(object(), "p", "d", "us", row["recorded_run"], row)
    else:
        with pytest.raises(pe.Stop, match="read back differs"):
            pe.verify_published_decision(object(), "p", "d", "us", row["recorded_run"], row)
    with pytest.raises(pe.Stop, match="well-formed run id"):
        pe.verify_published_decision(object(), "p", "d", "us", "pe-x' OR TRUE", row)


def _halted(open_on=None, missing=pe.MISSING_PROVISIONAL, asp=frozenset({"open_valid"})):
    days = tp.sess("2026-09-04", "2026-12-31")
    forms = [(f, e) for f, e in pe.formations(days, "2026-09-04") if e]
    mem = tp.mem_of({d: ({"ZQA.US": 1} if d <= forms[0][0] else {"ZQX.US": None}) for d in days})
    i = days.index(forms[0][1])
    gone = set(days[i + 1:i + 1 + missing])
    back = days[i + 1 + missing]
    rows = [r for r in tp.flat(["SPY.US", "ZQA.US"], days) if not (r["symbol"] == "ZQA.US" and r["date"] in gone)]
    sim = pe.simulate("c2", forms, days, mem, pe.Bars(rows, {}, {"ZQA.US": {back: {"aspects": asp}}}), {}, {}, {}, {},
                      "base", days[-1], {forms[0][0]})
    return forms, back, sim


def test_open_validity_decides_restoration_on_any_session():
    forms, back, sim = _halted()
    assert sim["flags"]["provisional"] == 1 and back not in {e for _, e in forms}
    assert {"date": back, "symbol": "ZQA.US", "kind": "holding", "basis": "discrepancy"} in sim["ca_events"]
    _f, back2, sim2 = _halted(asp=frozenset({"open"}))                         # a price, not its validity
    assert not [e for e in sim2["ca_events"] if e["date"] == back2]
    _f, back3, sim3 = _halted(missing=2)                                       # locked, restored by its close alone
    assert sim3["flags"]["provisional"] == 0 and back3 not in {e for _, e in _f}
    assert not [e for e in sim3["ca_events"] if e["date"] == back3]


def test_a_forward_holding_keeps_its_own_formations_venue():
    days = tp.sess("2026-09-04", "2026-12-31")
    forms = [(f, e) for f, e in pe.formations(days, "2026-09-04") if e]
    mem = tp.mem_of({d: ({"ZQA.US": 1} if d <= forms[0][0] else {"ZQX.US": None}) for d in days})
    for d in mem:
        for v in mem[d]["names"].values():
            v["venue"] = "NYSE" if d <= forms[0][0] else "NASDAQ"
    i = days.index(forms[0][1])
    rows = [r for r in tp.flat(["SPY.US", "ZQA.US"], days)
            if not (r["symbol"] == "ZQA.US" and r["date"] in set(days[i + 1:i + 1 + pe.MISSING_PROVISIONAL]))]

    def mark(venues):
        sim = pe.simulate("c2", forms, days, mem, pe.Bars(rows), {}, {}, {}, venues, "base", days[-1], {forms[0][0]})
        return [d["wealth"] for d in sim["daily"]]
    assert mark({}) == mark({"ZQA.US": "NASDAQ"}) == mark({"ZQA.US": "OTC"})  # a later lookup never reprices it


def _sealed(run, clock, **over):
    row = dict(_record(), recorded_run=run, recorded_on=clock, **over)
    row.pop("record_sha256")
    return dict(row, record_sha256=pe.decision_seal(row))


def test_a_clock_after_now_or_before_the_close_is_never_credible():
    future = _sealed("pe-20990101T000000Z-0123abcd", "2099-01-01T00:00:00.000000Z")
    with pytest.raises(pe.Stop, match="not credible"):
        pe.check_decision_record([future], "2029-01-05", LOCK, NOW)
    early = _sealed("pe-20290105T200000Z-0123abcd", "2029-01-05T20:00:00.000000Z")
    with pytest.raises(pe.Stop, match="not credible"):
        pe.check_decision_record([early], "2029-01-05", LOCK, NOW)
    fine = _sealed("pe-20290106T120000Z-0123abcd", "2029-01-06T12:00:00.000000Z")
    assert pe.check_decision_record([fine], "2029-01-05", LOCK, NOW)["recorded_run"] == fine["recorded_run"]


@pytest.mark.parametrize("served", ["written", "altered"])
def test_a_written_decision_record_is_read_back_before_the_books(monkeypatch, tmp_path, served):
    cfg, sha_ = pe.load_config()
    on = dict(cfg, periods=dict(cfg["periods"], forward_enabled=True))
    monkeypatch.setattr(pe, "load_config", lambda: (on, sha_))
    monkeypatch.setattr(pe, "check_forward_calendar", lambda cal, enabled: None)
    original = pe.freeze_rows

    def with_decision(res, run, stamp, vintage):
        return original(dict(res, new_decision={k: v for k, v in _record().items()
                                                if k not in ("recorded_run", "recorded_on", "record_sha256")}), run, stamp, vintage)
    monkeypatch.setattr(pe, "freeze_rows", with_decision)
    days, calls = tp.world()
    calls = [dict(c, after_known_at=c["after_at"], before_known_at=c["before_at"]) for c in calls]

    class Serving(tp.Archive):
        def query(self, sql):
            for table in (pe.T_OWNER_RUNS, pe.T_OWNERS, pe.T_DECISIONS):
                if f".{table}`" in sql and "WHERE recorded_run" in sql:
                    self.sql.append(sql)
                    rows = [dict(r) for t, rs in self.loads if t == table for r in rs]
                    if table == pe.T_DECISIONS and served == "altered":
                        rows = [dict(r, bars=int(r["bars"]) + 1) for r in rows]
                    return rows
            return super().query(sql)
    arc = Serving(days, calls)
    rc, _out = tp.run(monkeypatch, arc, tmp_path, "--write")
    order = [t for t, _ in arc.loads]
    assert pe.T_DECISIONS in order and any(f".{pe.T_DECISIONS}`" in q and "WHERE recorded_run" in q for q in arc.sql)
    if served == "written":
        assert rc == 0 and order.index(pe.T_DECISIONS) < order.index(pe.T_DAILY)
    else:
        assert rc != 0 and pe.T_DAILY not in order                             # nothing depends on an unverified record


def test_the_terminal_closing_price_may_be_recorded_after_the_close():
    import test_portfolio_evidence_review_573aa119 as x
    monkey = pytest.MonkeyPatch()
    monkey.setattr(pe, "stationary_bootstrap_lower", lambda data, block, **kw: 1e-4 if data else None)
    try:
        early = x._save(x._compute("2029-01-04"), "2029-01-04")
        on_cut = x._save(x._compute("2029-01-05", saved=early), "2029-01-05", early)   # after the close, same day
        assert all(r["recorded_on"] > "2029-01-05T21:00:00" for r in on_cut["bars"] if r["date"] == "2029-01-05")
        first = x._compute(x.END, saved=on_cut)
        assert first["late_discoveries"]["bars"] == 0                          # the cutoff's own prices count
        assert first["new_decision"]["bars"] == sum(1 for r in on_cut["bars"]) + sum(
            1 for r in first["new_bars"] if r["date"] >= "2029-01-05")
    finally:
        monkey.undo()


def test_a_forward_holding_is_haircut_at_its_own_frozen_venue():
    days = tp.sess("2026-09-04", "2026-12-31")
    forms = [(f, e) for f, e in pe.formations(days, "2026-09-04") if e]
    i = days.index(forms[0][1])
    rows = [r for r in tp.flat(["SPY.US", "ZQA.US"], days)
            if not (r["symbol"] == "ZQA.US" and r["date"] in set(days[i + 1:i + 1 + pe.MISSING_PROVISIONAL]))]

    def run(venue):
        mem = tp.mem_of({d: ({"ZQA.US": 1} if d <= forms[0][0] else {"ZQX.US": None}) for d in days})
        for d in mem:
            for v in mem[d]["names"].values():
                v["venue"] = venue
        sim = pe.simulate("c2", forms, days, mem, pe.Bars(rows), {}, {}, {}, {}, "base", days[-1], {forms[0][0]})
        return min(d["wealth"] for d in sim["daily"])
    assert run("NYSE") > run("NASDAQ") == run("")                              # 30% against 55% (unknown is 55%)


# --------------------------------------------------------------------- review of a1859e8b
def test_a_locked_holding_restored_at_an_execution_open_keeps_its_validity_dispute():
    forms, back, sim = _halted(missing=3)
    assert back in {e for _, e in forms} and sim["flags"]["provisional"] == 0  # locked, restored at an execution open
    assert {"date": back, "symbol": "ZQA.US", "kind": "holding", "basis": "discrepancy"} in sim["ca_events"]
    _f, back2, sim2 = _halted(missing=3, asp=frozenset({"open"}))             # a price, not its validity
    assert not [e for e in sim2["ca_events"] if e["date"] == back2]


def _blocked_run(exits_fail, missing_open=True):
    # ZQA (formation 0) and ZQE (formation 1) fill sector S1; ZQA is due out at formation 4's open, where ZQC (S1) is
    # bought - unless ZQA's exit fails and the sector stays at its cap of two
    days = tp.sess("2026-09-04", "2026-12-31")
    forms = [(f, e) for f, e in pe.formations(days, "2026-09-04") if e]
    (f0, _e0), (f1, _e1), (f4, e4) = forms[0], forms[1], forms[4]
    mem = tp.mem_of({d: {("ZQA.US" if d <= f0 else "ZQE.US" if d <= f1 else "ZQC.US" if d >= f4 else "ZQX.US"): 1, "ZQY.US": 2}
                     for d in days})
    rows = []
    for r in tp.flat(["SPY.US", "ZQA.US", "ZQE.US", "ZQC.US"], days):
        if r["date"] == e4 and ((exits_fail and r["symbol"] == "ZQA.US") or (missing_open and r["symbol"] == "ZQC.US")):
            r = dict(r, open=None)
        rows.append(r)
    sectors = {"ZQA.US": "S1", "ZQE.US": "S1", "ZQC.US": "S1", "ZQY.US": "S2", "ZQX.US": "S2"}
    sim = pe.simulate("c2", forms, days, mem, pe.Bars(rows, {}, {"ZQC.US": {e4: {"aspects": frozenset({"open_valid"})}}}),
                      sectors, {}, {}, {}, "base", days[-1], {f0, f1, f4})
    return e4, sim


def test_an_unexecutable_pick_is_disputed_only_where_an_open_could_have_filled_it():
    e4, sim = _blocked_run(exits_fail=False, missing_open=False)
    assert "ZQC.US" in {t["symbol"] for t in sim["trades"] if t["entry_date"] == e4}   # an executable open fills it
    e4, sim = _blocked_run(exits_fail=True, missing_open=False)
    assert sim["flags"]["failed_exits"] >= 1 and not [t for t in sim["trades"] if t["entry_date"] == e4]  # the sector is full
    e4, sim = _blocked_run(exits_fail=False)
    assert {"date": e4, "symbol": "ZQC.US", "kind": "holding", "basis": "discrepancy"} in sim["ca_events"]
    e4, sim = _blocked_run(exits_fail=True)                                    # no open could have filled it
    assert not [e for e in sim["ca_events"] if e["symbol"] == "ZQC.US"]


def test_an_unexecutable_pick_of_a_reassigned_code_is_never_disputed():
    days = tp.sess("2026-09-04", "2026-11-27")
    forms = [(f, e) for f, e in pe.formations(days, "2026-09-04") if e]
    entry = forms[0][1]
    rows = [dict(r, open=None) if (r["symbol"], r["date"]) == ("ZQA.US", entry) else r for r in tp.flat(["SPY.US", "ZQA.US"], days)]
    mem = tp.mem_of({d: {"ZQA.US": 1, "ZQX.US": None} for d in days})
    for owner, want in (("ZQA.US", True), ("NEXT", False)):
        sim = pe.simulate("c2", forms, days, mem, pe.Bars(rows, {}, {"ZQA.US": {entry: {"aspects": frozenset({"open_valid"})}}}),
                          {}, {}, {}, {}, "base", days[-1], {forms[0][0]}, identity={("ZQA.US", entry): owner})
        assert ({"date": entry, "symbol": "ZQA.US", "kind": "holding", "basis": "discrepancy"} in sim["ca_events"]) is want


def test_a_revised_event_needs_the_actual_predecessor_pair():
    frozen = {("ZQA.US", "2027-01-20"): {"symbol": "ZQA.US", "date": "2027-01-20", "kind": "dividend", "gross": 0.1,
                                         "factor": None}}
    live = {"ZQA.US": {"2027-01-20": ("dividend", 0.2)}}
    pred, earlier, ev = (tp.bar("ZQA.US", d, 10.0, 10.0) for d in ("2027-01-19", "2027-01-15", "2027-01-20"))
    sessions = ["2027-01-15", "2027-01-19", "2027-01-20"]
    assert pe.find_disputes({}, frozen, [earlier, ev], live, sessions) == []            # computed against another bar
    assert pe.find_disputes({}, frozen, [dict(pred, adj_close=None), earlier, ev], live, sessions) == []
    assert [x["kind"] for x in pe.find_disputes({}, frozen, [earlier, pred, ev], live, sessions)] == ["event"]
    assert pe.find_disputes({}, frozen, [earlier, pred], live, sessions) == []          # its own session unavailable


def _claim(run="pe-20290109T220000Z-0123abcd", at="2029-01-09T22:00:00.000000Z", decided="2029-01-09T22:00:00.000000Z",
           projected=True):
    if projected:                                                              # the archive query's projection
        return {"run": run, "decided_at": decided, "decision_claim_json": json.dumps(at), "report_unreadable": False}
    audit = {"periods": {"forward": {"audit": {"decision_recorded_at": at}}}}
    return {"run": run, "decided_at": decided, "report": json.dumps(audit)}


LATER_RUN = dict(run="pe-20290110T220000Z-0123abce", decided="2029-01-10T22:00:00.000000Z")


@pytest.mark.parametrize("decisions,runs,stops", [
    ([], [], None), ([], [_claim(at=None)], None), ([], [{"run": "r", "decided_at": "x", "report": "{}"}], None),
    ([], [_claim()], "record is missing"), ([], [_claim(projected=False)], "record is missing"),
    ([_record()], [_claim()], None), ([_record()], [_claim(projected=False)], None),
    ([_record()], [_claim(), _claim(**LATER_RUN)], None),
    ([_record()], [], "no agreeing committed run"), ([_record()], [_claim(at=None)], "no agreeing committed run"),
    ([_record()], [_claim(run="pe-20290109T220000Z-ffffffff")], "no agreeing committed run"),
    ([_record()], [_claim(decided="2029-01-09T22:00:01.000000Z")], "no agreeing committed run"),
    ([_record()], [_claim(at="2029-01-09T21:00:00.000000Z")], "no agreeing committed run"),
    ([_record(recorded_on=None)], [_claim()], "no agreeing committed run"),
    ([_record()], [_claim(), _claim(at="2029-01-10T22:00:00.000000Z", **LATER_RUN)], "other than the one on record"),
    ([], [{"run": "r", "report": "{not json"}], "unreadable"), ([], [_claim(at="never")], "readable clock"),
    ([], [{"run": "r", "decided_at": "x", "decision_claim_json": None, "report_unreadable": True}], "unreadable"),
    ([], [{"run": "r", "decided_at": "x", "decision_claim_json": None, "report_unreadable": False}], None),
    ([], [{"run": "r", "decided_at": "x", "decision_claim_json": "{", "report_unreadable": False}], "unreadable"),
    ([], [_claim(at="")], "readable clock"), ([], [_claim(at=" ", projected=False)], "readable clock"),
    ([], [_claim(at=5)], "readable clock"), ([], [_claim(at={"t": 1}, projected=False)], "readable clock"),
    ([_record()], [_claim(), _claim()], None),                                 # the same row twice says nothing new
    ([_record()], [_claim(), _claim(decided="2029-01-09T22:00:01.000000Z")], "recorded twice"),
    ([_record()], [_claim(decided="2029-01-09T22:00:01.000000Z"), _claim()], "recorded twice"),
    ([_record()], [_claim(at=None), _claim()], "recorded twice"),
    ([_record()], [_claim(), _claim(at=None)], "recorded twice"),
])
def test_a_decision_record_and_its_originating_run_must_agree(decisions, runs, stops):
    if stops is None:
        pe.check_decision_origin(decisions, runs)
    else:
        with pytest.raises(pe.Stop, match=stops):
            pe.check_decision_origin(decisions, runs)


def test_the_decision_claims_are_read_from_the_committed_reports():
    sql = pe.sql_decision_claims("p", "d")
    assert f"`p.d.{pe.T_RUNS}`" in sql and f"JSON_QUERY(report, '{pe.CLAIM_PATH}') AS decision_claim_json" in sql
    assert "SAFE.PARSE_JSON(report, wide_number_mode => 'round') IS NULL AS report_unreadable" in sql   # 1.0.5
    assert "decided_at" in sql
    assert "WHERE" not in sql                                                  # every run row, duplicates included
    assert pe.CLAIM_PATH == "$.periods.forward.audit.decision_recorded_at"


# --------------------------------------------------------------------------- 1.0.5 a number is not an unreadable report
# The runs of 30 and 31 Dec 2026 stopped with "a committed run's report is unreadable": the archive query read the
# reports in BigQuery's default number mode (exact), an error on a number it cannot keep without loss of precision,
# and the report of 29 Dec carries one that it refuses, -4.132965 (read on the archive on 31 Dec: exact refuses it,
# round reads it as -4.1329650000000004, and text that is not JSON is refused in both modes).
OFFENDING = "-4.132965"                                                        # the literal itself; nothing else is kept


def _report(audit=None, number=OFFENDING):
    """A committed report's text as the archive stores it: compact JSON holding the number, synthetic otherwise."""
    forward = {"held": "forward record held"} if audit is None else {"audit": audit}
    text = json.dumps({"periods": {"forward": forward, "history": {"arms": {"c2": {"return_stress_pct": 0}}}}},
                      sort_keys=True, separators=(",", ":"))
    assert text.count('"return_stress_pct":0') == 1
    return text.replace('"return_stress_pct":0', '"return_stress_pct":' + number)


def test_the_readability_check_and_nothing_else_reads_in_round_mode():
    sql = pe.sql_decision_claims("p", "d")
    assert sql.count("PARSE_JSON") == 1 and sql.count("wide_number_mode") == 1          # one parse, the check
    assert "SAFE.PARSE_JSON(report, wide_number_mode => 'round') IS NULL AS report_unreadable" in sql
    assert "SAFE.PARSE_JSON(report) IS NULL" not in sql                                 # the exact mode is gone from it
    assert f"JSON_QUERY(report, '{pe.CLAIM_PATH}') AS decision_claim_json" in sql        # the claim: the stored text
    assert "FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', decided_at, 'UTC') AS decided_at" in sql
    assert sql.startswith("SELECT run, ") and sql.endswith(f"FROM `p.d.{pe.T_RUNS}`") and "WHERE" not in sql
    source = (ROOT / "scripts" / "portfolio_evidence.py").read_text(encoding="utf-8")
    in_code = [ln.strip() for ln in source.splitlines() if "PARSE_JSON" in ln and ln.lstrip().startswith('f"')]
    assert in_code == ["f\"SAFE.PARSE_JSON(report, wide_number_mode => 'round') IS NULL AS report_unreadable \""]


def test_the_offending_number_is_json_and_its_report_is_read():
    assert json.dumps(json.loads(OFFENDING)) == OFFENDING                      # ordinary JSON: it comes back as written
    assert "%.17g" % float(OFFENDING) == "-4.1329650000000004"                 # at 17 digits: the round mode's reading
    held, at = _report(), "2029-01-09T22:00:00.000000Z"
    assert json.loads(held)["periods"]["history"]["arms"]["c2"]["return_stress_pct"] == -4.132965
    assert OFFENDING in held and hashlib.sha256(held.encode()).hexdigest() == hashlib.sha256(_report().encode()).hexdigest()
    # a report without a decision: the row as the archive query projects it, and the row carrying the whole report
    projected = {"run": "pe-20290110T220000Z-0123abce", "decided_at": "2029-01-10T22:00:00.000000Z",
                 "decision_claim_json": None, "report_unreadable": False}
    whole = {"run": projected["run"], "decided_at": projected["decided_at"], "report": held}
    assert pe._claimed(projected) is None and pe._claimed(whole) is None
    pe.check_decision_origin([], [projected]), pe.check_decision_origin([], [whole])
    pe.check_decision_origin([], [projected, whole])                           # one run, read twice, says the same
    # a report with a decision and the number: the claim is the clock, whichever way the row is read
    deciding = _report({"decision_recorded_at": at})
    both = [{"run": "pe-20290109T220000Z-0123abcd", "decided_at": at, "report": deciding}, _claim()]
    assert [pe._claimed(r) for r in both] == [at, at]
    pe.check_decision_origin([_record()], both)
    with pytest.raises(pe.Stop, match="record is missing"):                    # the guard itself is as it was
        pe.check_decision_origin([], both[:1])


@pytest.mark.parametrize("row,stops", [
    ({"run": "r", "decided_at": "x", "decision_claim_json": None, "report_unreadable": True}, "unreadable"),
    ({"run": "r", "decided_at": "x", "decision_claim_json": None, "report_unreadable": "true"}, "unreadable"),
    ({"run": "r", "decided_at": "x", "report": _report()[:-1]}, "unreadable"),                    # cut short
    ({"run": "r", "decided_at": "x", "report": _report(number="-4.132965.1")}, "unreadable"),     # not a number
    ({"run": "r", "decided_at": "x", "report": _report(number="NaN")[:-2]}, "unreadable"),
    ({"run": "r", "decided_at": "x", "report": "[]"}, "unreadable"),                              # JSON, not a report
    ({"run": "r", "decided_at": "x", "decision_claim_json": '"2029-01-09T22:00', "report_unreadable": False},
     "unreadable"),
    ({"run": "r", "decided_at": "x", "report": _report({"decision_recorded_at": "never"})}, "readable clock"),
    ({"run": "r", "decided_at": "x", "report": _report({"decision_recorded_at": ""})}, "readable clock"),
    ({"run": "r", "decided_at": "x", "report": _report({"decision_recorded_at": -4.132965})}, "readable clock"),
    ({"run": "r", "decided_at": "x", "decision_claim_json": OFFENDING, "report_unreadable": False},
     "readable clock"),
    ({"run": "r", "decided_at": "x", "decision_claim_json": '"2029-13-41T22:00:00Z"', "report_unreadable": False},
     "readable clock"),
])
def test_what_is_not_json_or_not_a_clock_still_stops(row, stops):
    with pytest.raises(pe.Stop, match=stops):
        pe.check_decision_origin([], [row])


def test_ownership_first_frozen_after_the_lock_never_decides_and_is_counted():
    import test_portfolio_evidence_review_a1859e8b as r5
    q = r5.q
    monkey = pytest.MonkeyPatch()
    monkey.setattr(pe, "stationary_bootstrap_lower", lambda data, block, **kw: 1e-4 if data else None)
    try:
        with r5._terminal():
            prior = q.x._save(q._run("2029-01-03"), "2029-01-03")
            plain = q._run(q.x.END, prior)
        with r5._terminal(change_from=r5.JAN4):
            moved = q._run(q.x.END, prior)
    finally:
        monkey.undo()
    assert plain["late_discoveries"]["owners"] == 0
    assert moved["late_discoveries"]["owners"] == 2 * len(r5.HELD)             # the session before the cutoff and the cutoff
    for res in (plain, moved):
        assert res["new_decision"]["owners"] == len(prior["owners"])          # every owner on record by the lock, bound
    assert plain["new_decision"]["owners_sha256"] == moved["new_decision"]["owners_sha256"]
    assert plain["periods"]["forward"]["sims"]["c3"]["base"]["daily"] == moved["periods"]["forward"]["sims"]["c3"]["base"]["daily"]


@pytest.mark.parametrize("what", ["none", "clock", "issuer"])
def test_the_owners_bound_to_a_decision_include_their_issuers_and_clocks(what):
    import test_portfolio_evidence_review_573aa119 as x
    monkey = pytest.MonkeyPatch()
    monkey.setattr(pe, "stationary_bootstrap_lower", lambda data, block, **kw: 1e-4 if data else None)
    try:
        early = x._save(x._compute("2029-01-04"), "2029-01-04")
        saved = x._save(x._compute(x.END, saved=early), x.END, early)
        rc = saved["owner_receipts"][0]
        batch = [o for o in saved["owners"] if o["recorded_run"] == rc["recorded_run"]]
        rest = [o for o in saved["owners"] if o["recorded_run"] != rc["recorded_run"]]
        if what == "clock":                                                    # rows and receipt alike: still verified
            moved = tp.iso(pe._ts(rc["recorded_on"]) - dt.timedelta(minutes=1))
            batch = [dict(o, recorded_on=moved) for o in batch]
            rc = dict(rc, recorded_on=moved)
        elif what == "issuer":                                                 # an owner no frozen member depends on
            listed = {(m["symbol"], str(m["session_date"])[:10]) for m in saved["members"]}
            k = next(i for i, o in enumerate(batch) if (o["symbol"], o["date"]) not in listed)
            batch[k] = dict(batch[k], issuer="ZQ-OTHER")
            rc = dict(rc, owners_sha256=pe.owners_digest(batch))
        saved["owners"] = batch + rest
        saved["owner_receipts"] = [rc] + saved["owner_receipts"][1:]
        if what == "none":
            assert x._compute("2029-01-10", saved=saved)["decision_recorded_at"]
        else:
            with pytest.raises(pe.Stop, match="no longer matches the decision record"):
                x._compute("2029-01-10", saved=saved)
    finally:
        monkey.undo()


# --------------------------------------------------------------------- review of 4006fb6b
def test_events_are_detected_only_on_calendar_adjacent_pairs():
    days = ["2027-01-15", "2027-01-19", "2027-01-20", "2027-01-21"]
    rows = [tp.bar("ZQA.US", "2027-01-15", 10.0, 10.0, 9.0), tp.bar("ZQA.US", "2027-01-19", 10.0, 10.0, 9.0),
            tp.bar("ZQA.US", "2027-01-20", 9.9, 9.9, 9.0), tp.bar("ZQA.US", "2027-01-21", 9.9, 9.9, 9.0)]
    assert set(pe.detect_events(rows, "2027-01-01", days)["ZQA.US"]) == {"2027-01-20"}
    gap = [dict(r, adj_close=None) if r["date"] == "2027-01-20" else r for r in rows]
    assert pe.detect_events(gap, "2027-01-01", days) == {}                    # no bridge from the 19th to the 21st
    assert set(pe.detect_events(gap, "2027-01-01")["ZQA.US"]) == {"2027-01-21"}   # the history's own reading
    assert pe.detect_events([r for r in rows if r["date"] != "2027-01-20"], "2027-01-01", days) == {}


def test_a_retained_list_without_its_owner_on_record_stops_the_decision():
    import test_portfolio_evidence_review_a1859e8b as r5
    q = r5.q
    monkey = pytest.MonkeyPatch()
    monkey.setattr(pe, "stationary_bootstrap_lower", lambda data, block, **kw: 1e-4 if data else None)
    try:
        with r5._terminal():
            prior = q.x._save(q._run("2029-01-03"), "2029-01-03")
        late = "2029-01-05T21:01:00.000000Z"                                   # one minute after the lock
        for k in ("owners", "owner_receipts"):
            prior[k] = [dict(row, recorded_on=late) for row in prior[k]]
        with r5._terminal(), pytest.raises(pe.Stop, match="lacks its owner on record"):
            q._run(q.x.END, prior)
    finally:
        monkey.undo()


# --------------------------------------------------------------------- review of 55420bee
def test_a_row_off_the_exchange_calendar_never_joins_an_event_pair():
    days = ["2027-01-15", "2027-01-19"]                                        # Monday the 18th is a holiday
    rows = [tp.bar("ZQA.US", "2027-01-15", 10.0, 10.0, 5.0), tp.bar("ZQA.US", "2027-01-19", 10.0, 10.0, 10.0)]
    holiday = dict(rows[0], date="2027-01-18", volume=0, adj_close=10.0)     # Friday's price, already readjusted
    for extra in ([], [holiday]):
        got = pe.detect_events(rows + extra, "2027-01-01", days)
        assert set(got["ZQA.US"]) == {"2027-01-19"} and got["ZQA.US"]["2027-01-19"][0] == "corporate_action"
    assert set(pe.detect_events(rows + [holiday], "2027-01-01")["ZQA.US"]) == {"2027-01-18"}   # what it would re-date
    frozen = {("ZQA.US", "2027-01-19"): {"symbol": "ZQA.US", "date": "2027-01-19", "kind": "corporate_action",
                                         "gross": None, "factor": 0.5}}
    adjacent = pe.detect_events(rows + [holiday], "2027-01-01", days)
    assert pe.find_disputes({}, frozen, rows + [holiday], adjacent, days) == []   # the same pair: nothing withdrawn


# --------------------------------------------------------------------- review of 11520c98
@pytest.mark.parametrize("close", [None, 7.0])
def test_a_holiday_row_is_never_frozen_or_compared(close):
    import test_portfolio_evidence_review_a1859e8b as r5
    q = r5.q
    holiday = "2027-01-18"
    assert holiday not in q.cal.sessions("2027-01-15", "2027-01-19")

    def feed(restated):
        def edit(a):
            friday = next(r for r in a[2] if (r["symbol"], r["date"]) == (q.CODE, "2027-01-15"))
            row = dict(friday, date=holiday, volume=0)
            a[2] = a[2] + [dict(row, close=restated, adj_close=restated) if restated else row]
        return r5._feed(edit)
    monkey = pytest.MonkeyPatch()
    monkey.setattr(pe, "stationary_bootstrap_lower", lambda data, block, **kw: 1e-4 if data else None)
    try:
        with feed(None):
            first = q._run(q.EARLY)
        assert not [b for b in first["new_bars"] if b["date"] == holiday]       # never frozen
        prior = q.x._save(first, q.EARLY)
        prior["bars"] = prior["bars"] + [dict(b, date=holiday) for b in prior["bars"]
                                         if (b["symbol"], b["date"]) == (q.CODE, "2027-01-15")]   # an older archive's row
        with feed(close):
            seen = q._run(q.OBSERVED, prior)
    finally:
        monkey.undo()
    assert not [e for e in seen["new_events"] if e["symbol"] == q.CODE and e["date"] in (holiday, "2027-01-19")]
    assert not [d for d in seen["new_disputes"] if d["date"] in (holiday, "2027-01-19")]
    assert q.x._holding(seen)["exit_date"] == q.x._holding(first)["exit_date"]


def test_a_frozen_row_off_the_calendar_is_not_evidence_for_the_decision():
    import test_portfolio_evidence_review_573aa119 as x
    monkey = pytest.MonkeyPatch()
    monkey.setattr(pe, "stationary_bootstrap_lower", lambda data, block, **kw: 1e-4 if data else None)
    try:
        early = x._save(x._compute("2029-01-04"), "2029-01-04")
        assert "2028-12-25" not in x.CAL.sessions("2028-12-22", "2028-12-26")
        stray = copy.deepcopy(early)
        stray["bars"] += [dict(b, date="2028-12-25") for b in early["bars"] if b["date"] == "2028-12-22"]
        plain, odd = x._compute(x.END, saved=early), x._compute(x.END, saved=stray)
    finally:
        monkey.undo()
    for k in ("bars", "bars_sha256"):
        assert plain["new_decision"][k] == odd["new_decision"][k]
    assert plain["late_discoveries"] == odd["late_discoveries"]
