"""PR 1304, 66e904c2. Synthetic detection inputs only."""
from __future__ import annotations

import sys
from fractions import Fraction
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_research_catalyst_detect as tv  # noqa: E402

cd = tv.cd


def factor_input(old, new):
    """The single adapter for a verified action ratio. Keep the two legs exact."""
    return Fraction(old, new)


def case(factor, *, price="11", volume="15000", kind="split", verified=True):
    days = tv.sessions(21)
    bars = tv.flat(days, price="30", volume="1000")
    bars[days[-1]] = {"close": price, "volume": volume}
    action = dict(date=days[-1], kind=kind, price_factor=factor, verified=verified)
    return cd.screen(days[-1], days, bars, [action], tv.flat(days))


# D1. 30 x (1/3) = 10, 1000 / (1/3) = 3000. Both comparisons are inclusive.
def test_one_third_keeps_both_exact_thresholds():
    out = case(factor_input(1, 3))
    assert out["eligible"] and out["observations"]["rv"] == 20
    assert out["metrics"]["r"] == out["metrics"]["r3"] == out["metrics"]["e"] == "0.100000"
    assert out["metrics"]["rv"] == "5.0000"
    assert out["tiers"] == ["critical", "volume_anomaly"]


def test_one_third_keeps_the_exact_three_session_threshold():
    out = case(factor_input(1, 3), price="11.50", volume="3000")
    assert out["metrics"]["r3"] == "0.150000" and out["metrics"]["rv"] == "1.0000"
    assert out["tiers"] == ["critical", "investigate"]


def test_benchmark_accepts_the_same_exact_split():
    days = tv.sessions(21)
    spy = tv.flat(days, price="30")
    spy[days[-1]]["close"] = "10"
    split = dict(date=days[-1], kind="split", price_factor=factor_input(1, 3), verified=True)
    out = cd.screen(days[-1], days, tv.flat(days), [], spy, [split])
    assert out["metrics"]["e"] == "0.000000" and out["tiers"] == []


# D2. A flag alone does not make an unknown action volume-neutral.
@pytest.mark.parametrize("kind,verified", [
    ("unknown", True), ("SPLIT", False), ("splits", False), ("", False),
], ids=["unknown_verified", "uppercase", "plural", "blank"])
def test_unresolved_kind_cannot_prove_volume_comparability(kind, verified):
    try:
        out = case("0.5" if verified else None, kind=kind, verified=verified, price="15", volume="5000")
    except cd.Stop:
        return  # Rejecting ill-formed action inputs at the boundary is also safe.
    assert "rv" not in out["metrics"] and out["unavailable"].get("rv")
    assert "volume_anomaly" not in out["tiers"]


# Controls for both signs of a decimal perturbation and existing supported inputs.
@pytest.mark.parametrize("factor,tiers", [
    ("0.3333333333333333", ["critical"]),
    ("0.3333333333333334", ["volume_anomaly"]),
])
def test_control_two_distinct_decimals_are_not_rounded_into_an_exact_third(factor, tiers):
    out = case(factor)
    assert out["metrics"]["r"] == "0.100000" and out["metrics"]["rv"] == "5.0000"
    assert out["tiers"] == tiers


def test_control_terminating_split_keeps_both_boundaries():
    out = case("0.5", price="16.5", volume="10000")
    assert out["tiers"] == ["critical", "volume_anomaly"]


def test_control_unverified_unknown_withholds_both():
    out = case(None, kind="unknown", verified=False, price="15", volume="5000")
    assert {"r", "rv"} <= set(out["unavailable"]) and out["tiers"] == []


def test_control_dividend_does_not_change_volume():
    out = case(None, kind="dividend", verified=False, price="15", volume="5000")
    assert "r" in out["unavailable"] and out["metrics"]["rv"] == "5.0000"
    assert out["tiers"] == ["volume_anomaly"]


def test_control_split_outside_volume_window_is_irrelevant():
    days = tv.sessions(21)
    bars = tv.flat(days, price="30", volume="1000")
    bars[days[-1]]["volume"] = "5000"
    action = dict(date=days[0], kind="unknown", price_factor=None, verified=False)
    out = cd.screen(days[-1], days, bars, [action], tv.flat(days))
    assert out["tiers"] == ["volume_anomaly"]


def test_control_float_factor_is_still_rejected():
    with pytest.raises(cd.Stop):
        case(1 / 3)
