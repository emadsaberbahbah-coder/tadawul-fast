"""Offline C-3 regression probes for TFB portfolio_evidence 1.0.1 at 8eea6f2d.

Place in tests/ and run pytest on this file. Every identifier is synthetic.
The reporting fixture starts at the simulator-output boundary. It checks the
fixed decision window, not price ingestion, trade simulation or actual returns.
No network, live account, storage, dispatch, or changes to the frozen rules.
"""

import sys
from datetime import date, timedelta
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import portfolio_evidence as pe  # noqa: E402


def _five(codes, issuers, missing=None):
    days = [(date(2027, 1, 4) + timedelta(days=n)).isoformat() for n in range(5)]
    mem = {}
    for i, day in enumerate(days):
        if i == missing:
            continue
        member = dict(
            issuer=issuers[i], issuer_basis="security_id", eligible=True,
            c2_keep=True, c2_rank=1, upside=10.0, sector="Synthetic",
        )
        mem[day] = dict(captures=1, names={codes[i]: member})
    return pe.candidates("c3", days[-1], days, mem, {})


def test_same_issuer_same_code_qualifies():
    assert _five(["QZAAA.US"] * 5, ["id1"] * 5) == ["QZAAA.US"]


def test_issuer_persistence_survives_verified_rename():
    codes = ["QZAAA.US"] * 3 + ["QZBBB.US"] * 2
    assert _five(codes, ["id1"] * 5) == ["QZBBB.US"]


def test_code_reassignment_does_not_inherit_old_issuer_presence():
    issuers = ["id1"] * 3 + ["id2"] * 2
    assert _five(["QZAAA.US"] * 5, issuers) == []


def test_unrelated_codes_stay_separate():
    assert _five(["QZAAA.US"] * 3 + ["QZBBB.US"] * 2, ["id1"] * 3 + ["id2"] * 2) == []


def test_incomplete_capture_is_inconclusive():
    assert _five(["QZAAA.US"] * 5, ["id1"] * 5, missing=2) is None


def _book(forms, c3, shock_week):
    # Deliberately stylised report input. C-2 and the matched book are flat.
    # Only the extra week changes when a loss is appended after the decision.
    wealth = pe.CAPITAL
    daily, at_formation, meta, trades = [], {}, {}, []
    for i, (day, _) in enumerate(forms):
        if c3 and i:
            wealth *= 0.97 if i == shock_week else 1.002 + (i % 3) * 0.001
        daily.append(dict(date=day, at_open=False, wealth=wealth, matched_wealth=pe.CAPITAL,
                          cash=0.0, invested=wealth, holdings=4))
        at_formation[day] = (wealth, pe.CAPITAL)
        meta[day] = dict(differs=c3, inconclusive=False, matched_inconclusive=False)
        if c3 and i >= 5:
            trades.append(dict(issuer=f"synthetic-{i}", formation=forms[i-5][0],
                               exit_date=forms[i-1][1], status="closed"))
    return dict(daily=daily, at_formation=at_formation, trades=trades, meta=meta,
                flags=dict(matched_unresolved_at_end=0),
                queued_at={day: 0 for day, _ in forms},  # amendment A, approved by the reviewer at 1570df7b (19 Dec)
                ca_events=[])  # amendment B: an explicit empty action record, approved by the reviewer at 573aa119 (19 Dec)


def _decision(n_weeks, shock_week=None, bootstrap=True):
    # Synthetic regular weekly clock. N returns require N+1 observations.
    dates = [date(2027, 1, 8) + timedelta(weeks=i) for i in range(n_weeks + 1)]
    forms = [(d.isoformat(), (d + timedelta(days=3)).isoformat()) for d in dates]
    sims = {arm: {lv: _book(forms, arm == "c3", shock_week) for lv in pe.FEE_MULT}
            for arm in pe.ARMS}
    pr = dict(forms=forms, sims=sims, scenarios={}, empty_book_differences=0,
              # amendment B (approved at 573aa119): the four required veto replays, built like the primary books
              veto_sims={arm: {sc: _book(forms, arm == "c3", shock_week) for sc in ("D0", "D2")} for arm in ("c3", "c2")})
    res = dict(sessions=len(forms), new_frozen={}, new_bars=[], new_events=[],
               records_outside_windows=0, late_records=0, history_late_records=0,
               code_level_issuers=0, periods={"forward": pr})
    return pe.report_of(res, bootstrap=bootstrap)["periods"]["forward"]["c3_vs_c2"]


@pytest.fixture(scope="module")
def locked():
    return _decision(104)


def test_positive_control_104_weeks(locked):
    assert locked["weeks"] == 104
    assert locked["checks"] and all(locked["checks"].values())


def test_loss_inside_window_must_count():
    # The bootstrap is immaterial to this individual drawdown check.
    reading = _decision(104, shock_week=104, bootstrap=False)
    assert reading["max_drawdown"] == pytest.approx(-0.03)
    assert not reading["checks"]["drawdown"]


def test_week_105_cannot_flip_the_locked_decision(locked):
    later = _decision(105, shock_week=105)
    assert locked["weeks"] == later["weeks"] == 104
    assert locked["nw_t_vs_c2"] == later["nw_t_vs_c2"]
    assert later["checks"] == locked["checks"]
    assert later["reading"] == locked["reading"]
    assert later["max_drawdown"] == locked["max_drawdown"]
