"""scripts/research_catalyst_detect.py 1.0.0 - the abnormal-mover screen's core (catalyst conventions 1.0.0).

T0  the frozen conventions are pinned
T1  r: consecutive research sessions, valid traded closes, verified actions only; eligibility and its reasons
T2  e against SPY on the same session
T3  z: the fixed 63-session window, at least 50 observations, never extended, ddof=1, zero deviation, exact bounds
T4  rv: the fixed 20-session window, at least 15 valid bars, verified splits, the median, exact bounds
T5  r3 and the tiers, each evaluated alone (C2); every applicable tier kept
T6  inputs: decimal text only, ordered sessions, the session screened must be one
Synthetic series only - no December 2026 fixture is used (conventions, "fixtures").
"""
from __future__ import annotations

import datetime as dt
import random
import statistics
import sys
from decimal import Decimal
from fractions import Fraction
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import research_catalyst_detect as cd  # noqa: E402


def sessions(n, start=dt.date(2025, 1, 6)):
    out, d = [], start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += dt.timedelta(days=1)
    return out


def walk(days, rets, start="100", volume="1000"):
    """Closes from exact returns (decimal text); rets[k] is the return INTO session k (rets[0] ignored)."""
    c, bars = Decimal(start), {}
    for k, d in enumerate(days):
        if k:
            c = c * (1 + Decimal(rets[k]))
        bars[d] = {"close": str(c), "volume": volume}
    return bars


def flat(days, price="400", volume="1000000"):
    return {d: {"close": price, "volume": volume} for d in days}


def zeros(n):
    return ["0"] * n


# --------------------------------------------------------------------------- T0
def test_t0_conventions_pinned(tmp_path):
    assert cd.check_conventions() == cd.CONVENTIONS_SHA256
    bad = tmp_path / "c.json"
    bad.write_bytes(cd.CONVENTIONS_PATH.read_bytes()[:-1])
    with pytest.raises(cd.Stop):
        cd.check_conventions(bad)
    assert (cd.Z_WINDOW, cd.Z_MIN, cd.RV_WINDOW, cd.RV_MIN) == (63, 50, 20, 15)


# --------------------------------------------------------------------------- T1
def test_t1_return_is_exact():
    s = sessions(3)
    bars = {s[0]: {"close": "10", "volume": "1"}, s[1]: {"close": "10", "volume": "1"},
            s[2]: {"close": "11.0000", "volume": "1"}}
    out = cd.screen(s[2], s, bars, [], flat(s))
    assert out["eligible"] and out["metrics"]["r"] == "0.100000" and "critical" in out["tiers"]   # exactly 10%


def test_t1_just_below_ten_percent_is_not_critical():
    s = sessions(3)
    bars = {s[0]: {"close": "10"}, s[1]: {"close": "10"}, s[2]: {"close": "10.9999"}}
    out = cd.screen(s[2], s, bars, [], flat(s))
    assert "critical" not in out["tiers"]


@pytest.mark.parametrize("prev,why", [
    (None, "no valid traded close on t and t-1"), ("0", "no valid traded close on t and t-1"),
    ("0.99", "close(t-1) below 1.00"),
])
def test_t1_eligibility_reasons(prev, why):
    s = sessions(2)
    bars = {s[1]: {"close": "2"}}
    if prev is not None:
        bars[s[0]] = {"close": prev}
    out = cd.screen(s[1], s, bars, [], flat(s))
    assert not out["eligible"] and out["reason"] == why and out["tiers"] == []


def test_t1_exactly_one_dollar_is_eligible():
    s = sessions(2)
    out = cd.screen(s[1], s, {s[0]: {"close": "1.00"}, s[1]: {"close": "1.2"}}, [], flat(s))
    assert out["eligible"] and "critical" in out["tiers"]


def test_t1_the_first_session_has_no_previous():
    s = sessions(2)
    assert cd.screen(s[0], s, flat(s), [], flat(s))["reason"] == "no previous research session"


def test_t1_a_missing_session_is_not_bridged():
    s = sessions(3)
    bars = {s[0]: {"close": "10"}, s[2]: {"close": "15"}}                  # nothing on s[1]
    out = cd.screen(s[2], s, bars, [], flat(s))
    assert not out["eligible"]


def test_t1_verified_split_adjusts_and_unverified_action_withholds():
    s = sessions(2)
    bars = {s[0]: {"close": "100"}, s[1]: {"close": "51"}}
    split = {"date": s[1], "kind": "split", "price_factor": "0.5", "verified": True}
    out = cd.screen(s[1], s, bars, [split], flat(s))
    assert out["metrics"]["r"] == "0.020000" and out["tiers"] == []
    raw = cd.screen(s[1], s, bars, [], flat(s))
    assert raw["metrics"]["r"] == "-0.490000" and "critical" in raw["tiers"]
    out = cd.screen(s[1], s, bars, [dict(split, verified=False, price_factor=None)], flat(s))
    assert out["eligible"] and out["unavailable"]["r"] == "unresolved corporate action" and out["tiers"] == []


def test_t1_an_action_on_a_day_between_sessions_counts():
    s = sessions(2, start=dt.date(2025, 1, 10))                            # a Friday and the Monday after
    mid = (dt.date.fromisoformat(s[0]) + dt.timedelta(days=1)).isoformat()
    bars = {s[0]: {"close": "100"}, s[1]: {"close": "50"}}
    out = cd.screen(s[1], s, bars, [{"date": mid, "kind": "split", "price_factor": "1/2".replace("1/2", "0.5"),
                                     "verified": True}], flat(s))
    assert out["metrics"]["r"] == "0.000000"
    # an action dated on t-1 itself lies before the pair: no adjustment
    out = cd.screen(s[1], s, bars, [{"date": s[0], "kind": "split", "price_factor": "0.5", "verified": True}], flat(s))
    assert out["metrics"]["r"] == "-0.500000"


# --------------------------------------------------------------------------- T2
def test_t2_excess_against_spy():
    s = sessions(2)
    spy = {s[0]: {"close": "400"}, s[1]: {"close": "404"}}
    out = cd.screen(s[1], s, {s[0]: {"close": "10"}, s[1]: {"close": "10.6"}}, [], spy)
    assert out["metrics"]["e"] == "0.050000"
    out = cd.screen(s[1], s, {s[0]: {"close": "10"}, s[1]: {"close": "10.6"}}, [], {s[1]: {"close": "404"}})
    assert out["unavailable"]["e"].startswith("SPY:") and "e" not in out["metrics"]
    assert "critical" not in out["tiers"] and out["metrics"]["r"] == "0.060000"


# --------------------------------------------------------------------------- T3
def z_world(window_rets, t_ret, extra_before=1):
    """SPY flat; the security's returns into each window session, then t. Session 0 has no return."""
    n = extra_before + len(window_rets) + 1
    s = sessions(n)
    rets = ["0"] * extra_before + list(window_rets) + [t_ret]
    return s, walk(s, rets), flat(s)


def unit_window():
    # 63 returns with mean 0, sum of squared deviations 62 (in units of 1%): sample variance 1, sd exactly 1%
    w = ["0.05", "-0.05", "0.02", "-0.02", "0.01", "-0.01", "0.01", "-0.01"] + zeros(55)
    random.Random(7).shuffle(w)
    return w


def test_t3_z_is_exactly_four_at_four_deviations():
    s, bars, spy = z_world(unit_window(), "0.04")
    out = cd.screen(s[-1], s, bars, [], spy)
    assert out["observations"]["z"] == 63 and out["metrics"]["z"] == "4.0000"
    assert out["tiers"] == ["critical"]                       # by z alone: |r| 4% < 5%, so not high
    s, bars, spy = z_world(unit_window(), "0.0399999")
    assert cd.screen(s[-1], s, bars, [], spy)["tiers"] == []


def test_t3_z_three_with_five_percent_is_high():
    w = [str(Decimal(x) * Decimal("1.7")) for x in unit_window()]    # sd 1.7%: 5.1% is exactly 3 sd
    s, bars, spy = z_world(w, "0.051")
    out = cd.screen(s[-1], s, bars, [], spy)
    assert out["metrics"]["z"] == "3.0000" and out["tiers"] == ["high"]
    s, bars, spy = z_world(w, "0.0509")
    assert cd.screen(s[-1], s, bars, [], spy)["tiers"] == []


def test_t3_the_sample_deviation_agrees_with_an_independent_computation():
    rng = random.Random(11)
    w = [f"{rng.uniform(-0.03, 0.03):.6f}" for _ in range(63)]
    s, bars, spy = z_world(w, "0.025")
    out = cd.screen(s[-1], s, bars, [], spy)
    xs = []
    for k in range(1, 64):
        a, b = Decimal(bars[s[k - 1]]["close"]), Decimal(bars[s[k]]["close"])
        xs.append(float(b / a - 1))
    e = float(Decimal(bars[s[-1]]["close"]) / Decimal(bars[s[-2]]["close"]) - 1)
    z = (e - statistics.mean(xs)) / statistics.stdev(xs)
    assert abs(float(out["metrics"]["z"]) - z) < 1e-4


@pytest.mark.parametrize("withheld,ok", [(13, True), (14, False)])
def test_t3_at_least_fifty_observations(withheld, ok):
    s, bars, spy = z_world(unit_window(), "0.04")
    # unverified dividends on window sessions withhold those returns only
    acts = [{"date": s[k], "kind": "dividend", "price_factor": None, "verified": False} for k in range(2, 2 + withheld)]
    out = cd.screen(s[-1], s, bars, acts, spy)
    assert out["observations"]["z"] == 63 - withheld
    assert ("z" in out["metrics"]) is ok
    if not ok:
        assert out["unavailable"]["z"] == "fewer than 50 observations in the window"


def test_t3_the_window_is_never_extended_backwards():
    w = unit_window()
    s, bars, spy = z_world(w, "0.04", extra_before=40)               # plenty of history before the window
    acts = [{"date": s[k], "kind": "dividend", "price_factor": None, "verified": False}
            for k in range(41, 41 + 14)]                              # 14 withheld inside the window
    out = cd.screen(s[-1], s, bars, acts, spy)
    assert out["observations"]["z"] == 49 and "z" not in out["metrics"]


def test_t3_too_short_a_history_and_a_zero_deviation():
    s, bars, spy = z_world(zeros(61), "0.04")
    out = cd.screen(s[-1], s, bars, [], spy)
    assert out["unavailable"]["z"] == "fewer than 63 preceding research sessions"
    s, bars, spy = z_world(zeros(63), "0.04")
    out = cd.screen(s[-1], s, bars, [], spy)
    assert out["unavailable"]["z"] == "zero standard deviation" and out["tiers"] == []


def test_t3_c2_a_large_move_is_critical_without_z():
    s, bars, spy = z_world(zeros(10), "0.12")
    out = cd.screen(s[-1], s, bars, [], spy)
    assert "z" in out["unavailable"] and out["tiers"] == ["critical"]


# --------------------------------------------------------------------------- T4
def rv_world(vols, v_t):
    s = sessions(len(vols) + 2)
    bars = {d: {"close": "10", "volume": v} for d, v in zip(s, ["1000"] + list(vols) + [v_t])}
    return s, bars


@pytest.mark.parametrize("v_t,tiers", [("5000", ["volume_anomaly"]), ("4999", []), ("2000", [])])
def test_t4_relative_volume_bounds(v_t, tiers):
    s, bars = rv_world(["1000"] * 20, v_t)
    out = cd.screen(s[-1], s, bars, [], flat(s))
    assert out["tiers"] == tiers and out["observations"]["rv"] == 20


def test_t4_the_median_of_an_even_count():
    vols = ["900"] * 10 + ["1100"] * 10                                # median 1000 exactly
    s, bars = rv_world(vols, "2000")
    assert cd.screen(s[-1], s, bars, [], flat(s))["metrics"]["rv"] == "2.0000"


@pytest.mark.parametrize("missing,ok", [(5, True), (6, False)])
def test_t4_at_least_fifteen_valid_bars(missing, ok):
    vols = ["0"] * missing + ["1000"] * (20 - missing)                 # zero volume is not a valid bar
    s, bars = rv_world(vols, "6000")
    out = cd.screen(s[-1], s, bars, [], flat(s))
    assert ("rv" in out["metrics"]) is ok and out["observations"]["rv"] == 20 - missing


def test_t4_verified_split_makes_volumes_comparable():
    s, bars = rv_world(["1000"] * 20, "4000")
    for d in s[-6:-1]:
        bars[d] = {"close": "5", "volume": "2000"}                     # after a 2-for-1 split, twice the shares
    bars[s[-1]] = {"close": "5", "volume": "4000"}
    split = {"date": s[-6], "kind": "split", "price_factor": "0.5", "verified": True}
    out = cd.screen(s[-1], s, bars, [split], flat(s))
    assert out["metrics"]["rv"] == "2.0000"
    out = cd.screen(s[-1], s, bars, [dict(split, verified=False, price_factor=None)], flat(s))
    assert out["unavailable"]["rv"] == "unresolved split or unknown action in the window"
    div = {"date": s[-6], "kind": "dividend", "price_factor": None, "verified": False}
    out = cd.screen(s[-1], s, bars, [div], flat(s))
    assert "rv" in out["metrics"]                                       # a dividend does not change a share


def test_t4_high_by_z_and_volume():
    w = [str(Decimal(x) * Decimal("1.2")) for x in unit_window()]      # sd 1.2%: 3% is 2.5 sd
    s, bars, spy = z_world(w, "0.03")
    for d in s[-21:-1]:
        bars[d]["volume"] = "1000"
    bars[s[-1]]["volume"] = "2000"
    out = cd.screen(s[-1], s, bars, [], spy)
    assert out["metrics"]["z"] == "2.5000" and out["metrics"]["rv"] == "2.0000" and out["tiers"] == ["high"]
    bars[s[-1]]["volume"] = "1999"
    assert cd.screen(s[-1], s, bars, [], spy)["tiers"] == []


# --------------------------------------------------------------------------- T5
def test_t5_three_session_return():
    s = sessions(5)
    bars = walk(s, ["0", "0", "0.05", "0.05", "0.0431"])                 # 1.05 * 1.05 * 1.0431 = 1.15001...
    out = cd.screen(s[-1], s, bars, [], flat(s))
    assert out["tiers"] == ["investigate"] and Decimal(out["metrics"]["r3"]) >= Decimal("0.15")
    bars2 = dict(bars)
    bars2[s[-3]] = {"close": None}
    out = cd.screen(s[-1], s, bars2, [], flat(s))
    assert out["unavailable"]["r3"] == "no valid traded close on every session t-3 .. t" and "investigate" not in out["tiers"]


def test_t5_every_applicable_tier_is_kept():
    w = unit_window()
    s, bars, spy = z_world(w, "0.20")                                 # 20%: critical; 20 sd: high too
    for d in s[-21:-1]:
        bars[d]["volume"] = "1000"
    bars[s[-1]]["volume"] = "6000"
    out = cd.screen(s[-1], s, bars, [], spy)
    assert out["tiers"] == ["critical", "high", "investigate", "volume_anomaly"]


def test_t5_a_fall_counts_as_a_move():
    s = sessions(3)
    out = cd.screen(s[2], s, {s[0]: {"close": "10"}, s[1]: {"close": "10"}, s[2]: {"close": "9"}}, [], flat(s))
    assert out["metrics"]["r"] == "-0.100000" and out["tiers"] == ["critical"]


# --------------------------------------------------------------------------- T6
@pytest.mark.parametrize("close", [10.0, True, "1e", "NaN", "Infinity", "10,5", [10]])
def test_t6_prices_must_be_decimal_text(close):
    s = sessions(2)
    with pytest.raises(cd.Stop):
        cd.screen(s[1], s, {s[0]: {"close": close}, s[1]: {"close": "10"}}, [], flat(s))


def test_t6_exact_reads_decimal_text():
    assert cd.exact("10.25") == Fraction(41, 4) and cd.exact("1e-2") == Fraction(1, 100) and cd.exact(7) == 7
    assert cd.exact(" 3 ") == 3 and cd.exact(None) is None


@pytest.mark.parametrize("bad", [["2025-01-07", "2025-01-06"], ["2025-01-06", "2025-01-06"], ["2025-1-6"]])
def test_t6_sessions_must_be_distinct_and_ordered(bad):
    with pytest.raises(cd.Stop):
        cd.screen(bad[-1], bad, {}, [], {})


def test_t6_the_session_must_be_a_research_session():
    s = sessions(3)
    with pytest.raises(cd.Stop):
        cd.screen("2025-01-05", s, flat(s), [], flat(s))


@pytest.mark.parametrize("act", [
    {"date": "2025-01-07", "kind": "split", "verified": True, "price_factor": None},
    {"date": "2025-01-07", "kind": "split", "verified": True, "price_factor": "0"},
    {"date": "2025-01-07", "kind": "split", "verified": "yes", "price_factor": "0.5"},
    {"date": "7 Jan", "kind": "split", "verified": True, "price_factor": "0.5"},
    {"date": "2025-01-07", "verified": True, "price_factor": "0.5"},
])
def test_t6_actions_are_checked(act):
    s = sessions(3)
    with pytest.raises(cd.Stop):
        cd.screen(s[2], s, flat(s), [act], flat(s))


# --------------------------------------------------------------------------- T7 (review of 66e904c2)
def test_t7_an_exact_fraction_factor_and_text_give_the_same_result():
    s = sessions(2)
    bars = {s[0]: {"close": "100"}, s[1]: {"close": "51"}}
    a = cd.screen(s[1], s, bars, [{"date": s[1], "kind": "split", "price_factor": "0.5", "verified": True}], flat(s))
    b = cd.screen(s[1], s, bars, [{"date": s[1], "kind": "split", "price_factor": Fraction(1, 2), "verified": True}],
                  flat(s))
    assert a == b


@pytest.mark.parametrize("kind", ["Split", "spinoff", None, 3])
def test_t7_an_unknown_kind_word_stops(kind):
    s = sessions(3)
    with pytest.raises(cd.Stop):
        cd.screen(s[2], s, flat(s), [{"date": s[1], "kind": kind, "price_factor": None, "verified": False}], flat(s))


@pytest.mark.parametrize("day", ["2025-02-29", "2025-13-01", "２０２５-01-07"])
def test_t7_dates_must_be_real_ascii_days(day):
    s = sessions(3)
    with pytest.raises(cd.Stop):
        cd.screen(s[2], s, flat(s), [{"date": day, "kind": "split", "price_factor": "0.5", "verified": True}], flat(s))
    bad = [s[0], s[1], day]                                            # ordered as text, but not a real day
    with pytest.raises(cd.Stop):
        cd.screen(s[1], bad, flat(s), [], flat(s))


def test_t7_a_verified_unknown_action_adjusts_the_price_but_withholds_rv():
    s, bars = rv_world(["1000"] * 20, "6000")
    act = {"date": s[-1], "kind": "unknown", "price_factor": "1", "verified": True}
    out = cd.screen(s[-1], s, bars, [act], flat(s))
    assert out["metrics"]["r"] == "0.000000" and out["unavailable"]["rv"] == "unresolved split or unknown action in the window"
    assert "volume_anomaly" not in out["tiers"]
