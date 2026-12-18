"""portfolio_evidence 1.0.2: C-3 persistence by verified issuer, and every qualification input frozen at the
terminal cutoff (ChatGPT's full-project review, 19 Dec 2026). Offline; every identifier is synthetic."""
from __future__ import annotations

import sys
from datetime import date, timedelta
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import portfolio_evidence as pe  # noqa: E402


# --------------------------------------------------------------------------- R1/R2: who persists
@pytest.mark.parametrize("sym,v,key", [
    ("qzaaa.us", {"issuer": "S1", "issuer_basis": "security_id"}, ("security_id", "S1")),
    ("QZAAA.US", {"issuer": "QZAAA.US", "issuer_basis": "code-level"}, ("code-level", "QZAAA.US")),
    ("QZAAA.US", {}, ("code-level", "QZAAA.US")),                                     # the history: no issuer at all
    ("qzaaa.us", {}, ("code-level", "QZAAA.US")),
    ("QZAAA.US", {"issuer": "", "issuer_basis": "security_id"}, ("code-level", "QZAAA.US")),
    ("QZAAA.US", {"issuer": "S1"}, ("code-level", "QZAAA.US")),                       # an unverified issuer is a code
])
def test_issuer_key(sym, v, key):
    assert pe.issuer_key(sym, v) == key


def _c3(rows, missing=None):
    """rows: one list a session of (code, issuer, basis); the last session is the formation."""
    days = [(date(2027, 1, 4) + timedelta(days=n)).isoformat() for n in range(len(rows))]
    mem = {}
    for i, (day, names) in enumerate(zip(days, rows)):
        if i == missing:
            continue
        mem[day] = {"captures": 1, "names": {code: dict(issuer=iss, issuer_basis=basis, eligible=True, c2_keep=True,
                                                        c2_rank=r, upside=10.0, sector="Synthetic")
                                             for r, (code, iss, basis) in enumerate(names, 1)}}
    return pe.candidates("c3", days[-1], days, mem, {})


def test_a_verified_issuer_persists_across_a_rename_and_keeps_c2_order():
    a, b = ("QZAAA.US", "S1", "security_id"), ("QZBBB.US", "S1", "security_id")
    other = ("QZCCC.US", "S2", "security_id")
    assert _c3([[a, other], [a, other], [other, a], [b], [other, b]]) == ["QZCCC.US", "QZBBB.US"]


def test_three_of_five_is_enough_and_two_is_not():
    a = ("QZAAA.US", "S1", "security_id")
    x = ("QZXXX.US", "S9", "security_id")
    assert _c3([[a], [x], [a], [x], [a]]) == ["QZAAA.US"]
    assert _c3([[a], [x], [x], [x], [a]]) == []


def test_a_code_level_name_never_borrows_a_verified_issuers_history():
    verified = ("QZAAA.US", "S1", "security_id")
    fallback = ("QZAAA.US", "QZAAA.US", "code-level")
    assert _c3([[verified]] * 3 + [[fallback]] * 2) == []
    assert _c3([[fallback]] * 3 + [[fallback]] * 2) == ["QZAAA.US"]                   # code-level persists by code


def test_the_formation_session_must_hold_the_issuer():
    a = ("QZAAA.US", "S1", "security_id")
    x = ("QZXXX.US", "S9", "security_id")
    assert _c3([[a], [a], [a], [a], [x]]) == []                    # S1 is not on the formation's list; S9 once


def test_a_missing_capture_still_makes_the_formation_inconclusive():
    a = ("QZAAA.US", "S1", "security_id")
    assert _c3([[a]] * 5, missing=1) is None


# --------------------------------------------------------------------------- R3: the terminal cutoff
def _book(forms, c3, shock_week=None, queued_at=None, queued_end=0, matched_shock_week=None):
    wealth, mwealth = pe.CAPITAL, pe.CAPITAL
    daily, at_formation, meta, trades = [], {}, {}, []
    for i, (day, _) in enumerate(forms):
        if c3 and i:
            wealth *= 0.97 if i == shock_week else 1.002 + (i % 3) * 0.001
        if i and i == matched_shock_week:
            mwealth *= 0.5
        daily.append(dict(date=day, at_open=False, wealth=wealth, matched_wealth=mwealth,
                          cash=0.0, invested=wealth, holdings=4))
        at_formation[day] = (wealth, mwealth)
        meta[day] = dict(differs=c3, inconclusive=False, matched_inconclusive=False)
        if c3 and i >= 5:
            trades.append(dict(issuer=f"synthetic-{i}", formation=forms[i - 5][0], exit_date=forms[i - 1][1],
                               status="closed"))
    out = dict(daily=daily, at_formation=at_formation, trades=trades, meta=meta,
               flags=dict(matched_unresolved_at_end=queued_end))
    if queued_at is not None:
        out["queued_at"] = queued_at
    return out


def _reading(n_weeks, **kw):
    dates = [date(2027, 1, 8) + timedelta(weeks=i) for i in range(n_weeks + 1)]
    forms = [(d.isoformat(), (d + timedelta(days=3)).isoformat()) for d in dates]
    q = kw.pop("queued", None)
    queued_at = {f: (q[f] if q and f in q else 0) for f, _ in forms} if q is not None else None
    sims = {arm: {lv: _book(forms, arm == "c3", queued_at=queued_at if arm == "c3" else None, **kw)
                  for lv in pe.FEE_MULT} for arm in pe.ARMS}
    res = dict(sessions=len(forms), new_frozen={}, new_bars=[], new_events=[], records_outside_windows=0,
               late_records=0, history_late_records=0, code_level_issuers=0,
               periods={"forward": dict(forms=forms, sims=sims, scenarios={}, empty_book_differences=0)})
    rep = pe.report_of(res, bootstrap=False)["periods"]["forward"]
    return rep, forms


def test_a_matched_trade_queued_at_the_cutoff_withholds_qualification_even_if_cleared_later():
    rep, forms = _reading(105, queued={}, queued_end=0)
    cutoff = forms[104][0]
    assert rep["c3_vs_c2"]["terminal_cutoff"] == cutoff and rep["c3_vs_c2"]["matched_queued_at_end"] == 0
    rep, _ = _reading(105, queued={cutoff: 1}, queued_end=0)
    r = rep["c3_vs_c2"]
    assert r["matched_queued_at_end"] == 1 and r["mean_vs_matched"] is None and not r["checks"]["matched_resolved"]


def test_a_trade_queued_only_after_the_cutoff_cannot_withhold_it():
    rep, forms = _reading(105, queued={}, queued_end=3)
    r = rep["c3_vs_c2"]
    assert r["matched_queued_at_end"] == 0 and r["checks"]["matched_resolved"]


def test_before_the_window_is_complete_there_is_no_cutoff_and_the_end_state_counts():
    rep, _ = _reading(60, queued={}, queued_end=2)
    r = rep["c3_vs_c2"]
    assert r["terminal_cutoff"] is None and r["matched_queued_at_end"] == 2
    assert r["reading"].startswith("interim review") and "checks" not in r


def test_a_loss_after_the_cutoff_leaves_the_drawdown_and_matched_minimum_alone():
    locked, _ = _reading(104)
    later, _ = _reading(106, shock_week=106)
    for k in ("max_drawdown", "matched_max_drawdown", "matched_min_wealth", "weeks", "nw_t_vs_c2"):
        assert later["c3_vs_c2"][k] == locked["c3_vs_c2"][k]
    inside, _ = _reading(104, shock_week=50)
    assert inside["c3_vs_c2"]["max_drawdown"] < locked["c3_vs_c2"]["max_drawdown"]


def test_the_equal_weight_arm_is_displayed_as_the_recommended_calls_it_holds():
    rep, _ = _reading(10)
    assert rep["arms"]["ew_universe"]["display_name"] == "EW_RECOMMENDED_CALLS"
    assert "display_name" not in rep["arms"]["c3"]


def test_a_matched_loss_after_the_cutoff_leaves_the_matched_drawdown_and_minimum_alone():
    locked, _ = _reading(104)
    later, _ = _reading(106, matched_shock_week=106)
    for k in ("matched_max_drawdown", "matched_min_wealth"):
        assert later["c3_vs_c2"][k] == locked["c3_vs_c2"][k]


def test_the_simulator_records_the_queue_at_every_formation_close():
    import test_portfolio_evidence as tp
    days = tp.sess("2026-09-04", "2026-11-27")
    forms = [(f, e) for f, e in pe.formations(days, "2026-09-04") if e]
    shut = {d for d in days if forms[4][1] <= d < forms[5][1]}                 # SPY opens missing across a close
    rows = [dict(r, open=None) if r["symbol"] == "SPY.US" and r["date"] in shut else r
            for r in tp.flat(["SPY.US", "ZQA.US"], days)]
    sim, f, _ = tp.book("c2", lambda d: {"ZQA.US": 1, "ZQX.US": None}, {}, rows, level="gross")
    assert set(sim["queued_at"]) == set(sim["at_formation"]) and all(isinstance(v, int) for v in sim["queued_at"].values())
    assert sim["queued_at"][forms[5][0]] > 0 and sim["queued_at"][forms[2][0]] == 0
