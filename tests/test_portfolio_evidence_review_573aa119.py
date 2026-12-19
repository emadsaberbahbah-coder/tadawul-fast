"""Offline PR 1316 review at 573aa119. Synthetic data only.

Place beside the other portfolio_evidence tests. No configuration edits, network
access or live reads. The extra calendar dates are synthetic test sessions.
The fast bootstrap substitutes a positive lower bound only to isolate vetoes.
If the evidence interface changes, adapt _compute and _save to pass through
any added receipts as written. Do not re-create proof from the new live rows.
"""
from __future__ import annotations

import datetime as dt
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_portfolio_evidence as tp  # noqa: E402
import test_portfolio_evidence_review_8eea6f2d as r8  # noqa: E402

pe = tp.pe
VINTAGE = "pre_open_snapshot"
ACTION = "2027-01-20"
END = "2029-01-09"
CAL = pe.Calendar(tp.CAL.holidays | {"2029-01-01"}, tp.CAL.early, tp.CAL.first, "2029-02-02")
HOUR = dt.timedelta(hours=1)


@pytest.fixture(autouse=True)
def fast_boot(monkeypatch):
    monkeypatch.setattr(pe, "stationary_bootstrap_lower", lambda x, b, **k: 1e-4 if x else None)


def _report(res):
    return pe.report_of(res, bootstrap=True)["periods"]["forward"]["c3_vs_c2"]


def _good(r):
    return r["reading"].startswith("all thresholds met")


def _synthetic():
    days = CAL.sessions(pe.SINCE, END)
    forms = [(f, ex) for f, ex in pe.formations(days, pe.FORWARD_FROM) if ex][:105]
    assert len(forms) == 105

    def book(arm):
        return dict(r8._book(forms, arm == "c3", None), ca_events=[])

    sims = {a: {level: book(a) for level in pe.FEE_MULT} for a in pe.ARMS}
    veto = {a: {sc: book(a) for sc in ("D0", "D2")} for a in ("c3", "c2")}
    pr = dict(forms=forms, sims=sims, scenarios={}, empty_book_differences=0,
              veto_sims=veto, session_dates=[f for f, _ in forms])
    return dict(sessions=len(forms), new_frozen={}, new_bars=[], new_events=[],
                records_outside_windows=0, late_records=0, history_late_records=0,
                code_level_issuers=0, periods={"forward": pr})


def test_all_required_books_present_pass():
    out = _report(_synthetic())
    assert _good(out) and out["checks"]["scenario_vetoes"]
    assert set(out["scenario_vetoes"]) == set(pe.SCENARIO_VETOES)


@pytest.mark.parametrize("fault", ["absent", "empty", "one_book", "primary_ca_log", "veto_ca_log"])
def test_no_qualification_with_missing_forward_evidence(fault):
    res = _synthetic()
    fwd = res["periods"]["forward"]
    if fault == "absent":
        del fwd["veto_sims"]
    elif fault == "empty":
        fwd["veto_sims"] = {}
    elif fault == "one_book":
        del fwd["veto_sims"]["c3"]["D2"]
    elif fault == "primary_ca_log":
        del fwd["sims"]["c2"]["stress"]["ca_events"]
    else:
        del fwd["veto_sims"]["c2"]["D0"]["ca_events"]
    try:
        out = _report(res)
    except pe.Stop:
        return
    assert not _good(out), "a missing required book or action log cannot count as a pass"


@pytest.mark.parametrize("arm,level,kind,veto", [
    ("c2", "base", "holding", True), ("c2", "stress", "holding", True),
    ("c3", "D2", "benchmark", True), ("c2", "D0", "holding", True),
    ("c3", "gross", "holding", False), ("c2", "gross", "holding", False),
    ("c2", "base", "benchmark", False), ("c2", "D0", "benchmark", False),
    ("champion", "base", "holding", False),
])
def test_only_decision_exposures_have_a_veto(arm, level, kind, veto):
    res = _synthetic()
    fwd = res["periods"]["forward"]
    book = fwd["veto_sims" if level in ("D0", "D2") else "sims"][arm][level]
    book["ca_events"].append(dict(date=ACTION, kind=kind,
                                  symbol=pe.SPY if kind == "benchmark" else "ZQX.US"))
    out = _report(res)
    assert out["checks"]["corporate_actions_resolved"] is (not veto)
    assert _good(out) is (not veto)


# Actual compute -> freeze_rows -> read_frozen -> compute -> report_of.
# A new top-ranked name appears once. A lower-ranked name persists.
# One sector per weekly cohort forces the two arms to pick different names.
def _compute(end, *, saved=None, dividend=False, shock=None):
    days = CAL.sessions(pe.SINCE, end)
    forms = [(f, ex) for f, ex in pe.formations(days, pe.FORWARD_FROM) if ex]
    calls, sectors, bars = [], {}, tp.flat([pe.SPY], days)
    for j, (f, ex) in enumerate(forms):
        a, b = (f"ZQ{k}{j % 32:02d}.US" for k in "AB")
        c = "ZQF.US"
        sectors[a] = sectors[b] = f"S{j % 4}"
        i = days.index(f)
        for day in days[i - 4:i + 1]:
            t = CAL.close_at(day) + HOUR
            for sym, upside in [(c, 5), (b, 20), (a, 30)]:
                if sym == a and day != f:
                    continue
                calls.append(dict(tp.rec(sym, t, known=t, up=upside), after_known_at=tp.iso(t)))
        for day in days[i:i + 34]:
            bars.append(tp.bar(a, day, 10, 10))
            close = 10 if day < ex else 11
            bars.append(tp.bar(b, day, 10 if day <= ex else 11, close))
    # The first persistent holding is bought Jan 11, exits at the Feb 8 open.
    # A dividend and a corrected split factor can share one effective date.
    for bar in bars:
        if bar["symbol"] != "ZQB00.US":
            continue
        d = bar["date"]
        if dividend and d < ACTION:
            bar["adj_close"] *= 0.99
        if shock == "factor" and d < ACTION:
            bar["adj_close"] = bar["close"] * 0.5
        if ((shock == "prefix" and d < ACTION)
                or (shock == "two" and d in (ACTION, "2027-02-18"))
                or (shock == "exit" and d == "2027-02-08")
                or (shock == "outside" and d == "2027-02-18")):
            for key in ("open", "close", "adj_close"):
                bar[key] *= 0.5
    episodes = [dict(symbol=k, status="verified", security_id="ID-" + k)
                for k in sorted({r["symbol"] for r in calls})]
    snaps = [tp.iso(CAL.open_at(d) - HOUR) for d in days]
    old = saved or {}
    mem = pe.read_frozen(old.get("sessions", []), old.get("members", []))
    return pe.compute(calls, snaps, bars, sectors, {}, {}, episodes, mem,
                      old.get("bars", []), old.get("events", []), CAL, VINTAGE,
                      CAL.close_at(end) + HOUR, forward_enabled=True,
                      frozen_owners=old.get("owners", []), owner_receipts=old.get("owner_receipts", []),
                      frozen_disputes=old.get("discrepancies", []),  # ADAPTED (plumbing, approved by the reviewer)
                      frozen_decisions=old.get("decisions", []))  # ADAPTED (input-only, approved at 86899234)


def _save(res, end, prior=None):
    stamp = CAL.close_at(end) + HOUR
    run = stamp.strftime("pe-%Y%m%dT%H%M%SZ-00000001")
    added = pe.freeze_rows(res, run, tp.iso(stamp), VINTAGE)
    return {key: (prior or {}).get(key, []) + rows for key, rows in added.items()}

def _holding(res):
    book = res["periods"]["forward"]["sims"]["c3"]["base"]
    return next(t for t in book["trades"] if t["formation"] == pe.FORWARD_FROM)


@pytest.mark.parametrize("dividend,shock,veto", [
    (False, None, False), (True, None, False), (False, "factor", True),
    (True, "factor", True), (True, "prefix", True),
    (False, "two", True), (False, "exit", True), (False, "outside", False),
])
def test_discrepancies_known_during_the_window_survive_replay(dividend, shock, veto):
    first, second = "2027-02-26", "2027-03-01"
    initial = _compute(first, dividend=dividend)
    position = _holding(initial)
    assert position["symbol"] == "ZQB00.US"
    assert position["entry_date"] == "2027-01-11" and position["exit_date"] == "2027-02-08"
    saved = _save(initial, first)
    if dividend:
        assert any(e["kind"] == "dividend" and e["date"] == ACTION
                   and e["symbol"] == position["symbol"] for e in saved["events"])
    seen = _compute(second, saved=saved, dividend=dividend, shock=shock)
    # Provider later shows the old series again. No verified resolution arrived.
    saved = _save(seen, second, saved)
    # ADAPTED (input-only, approved at 25c90b1f): the store is kept current to the session before the terminal one,
    # so earlier evidence is on record by the terminal formation close
    saved = _save(_compute("2029-01-04", saved=saved, dividend=dividend), "2029-01-04", saved)
    final = _report(_compute(END, saved=saved, dividend=dividend))
    assert final["weeks"] == 104
    assert final["checks"]["corporate_actions_resolved"] is (not veto)
    assert _good(final) is (not veto)


@pytest.mark.parametrize("shock", [None, "factor", "prefix"])
def test_no_late_discovery_can_change_the_locked_decision(shock):
    # ADAPTED (input-only, approved at 25c90b1f): the store is kept current to the session before the terminal one
    early = _save(_compute("2029-01-04"), "2029-01-04")
    first = _compute(END, saved=early)
    locked = _report(first)
    assert _good(locked) and locked["terminal_cutoff"] < END
    saved = _save(first, END, early)
    later = _compute("2029-01-10", saved=saved, shock=shock)
    new = _report(later)
    # Only the locked decision and its inputs are compared. Audit details may change.
    for field in ("reading", "checks", "scenario_vetoes", "terminal_cutoff",
                  "c3_completed_issuers", "mean_vs_c2", "mean_vs_matched",
                  "stress_advantage_vs_c2", "max_drawdown"):
        assert new[field] == locked[field], field

