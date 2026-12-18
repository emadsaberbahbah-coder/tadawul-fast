"""Independent synthetic regressions for #1286, head 3838f76e.

Run from the checkout root with python -m pytest -q tests/test_track_a_signal_review.py.
All inputs are invented. No remote access, credentials or archive writes.
"""
import sys
from datetime import date, timedelta
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import research_track_a as ta  # noqa: E402


DAYS = [date(2003, 12, 1) + timedelta(days=i) for i in range(1127)]
DAYS = [d for d in DAYS if d.weekday() < 5 and d.year <= 2006]


def bar(d, px, volume=100):
    return dict(date=d.isoformat(), close=px, adj_close=px, volume=volume)


@pytest.fixture(scope="module")
def period():
    cal = ta.Calendar([bar(d, 100) for d in DAYS])
    return ta.Period(cal, ta.Bills({d: 0.0 for d in DAYS}), "2005-01", "2006-12")


def test_equal_decimal_price_is_not_above_its_own_mean(period):
    spy = ta.Fund("SPY", [bar(d, 12.81) for d in DAYS])
    assert not ta.a1_holds_spy(spy, period, period.start, 10)


@pytest.mark.parametrize("rule", ["A2", "A3"])
def test_identical_decimal_returns_use_code_for_third_slot(period, rule):
    # Both of the first two have a decimal return of exactly 10 percent.
    # The winner of that tie must be the alphabetically first symbol.
    codes = ("XLB", "XLC", "XLE", "XLF") if rule == "A2" else ("DBC", "EFA", "GLD", "IEF")
    f = period.start
    funds = {}
    for c, (before, now) in zip(codes, [(10.01, 11.011), (10, 11), (10, 12), (10, 13)]):
        funds[c] = ta.Fund(c, [bar(period.month_end_back(f, n), before) for n in (12, 6)]
                           + [bar(f, now)])
    picks = ta.a2_picks(funds, period, f, 3) if rule == "A2" else ta.targets_a3(funds, period, f, 3)
    assert set(picks) == {codes[0], codes[2], codes[3]}


def test_c6_tie_at_fifth_worst_spy_year_keeps_earlier_year():
    years = list(range(2005, 2011))
    rule = {"max_drawdown": 0.2, "cagr": 0.03,
            "annual": dict(zip(map(str, years), [0, 0, 0, -0.10, -0.10, 0.10]))}
    for sixth in (-0.05, -0.05000000000000001):
        spy = {"max_drawdown": 0.4, "cagr": 0.03,
               "annual": dict(zip(map(str, years), [-0.20, -0.19, -0.18, -0.09, -0.05, sixth]))}
        assert ta.diff(sixth, -0.05) == 0
        g = ta.protection_gate(rule, spy, {"cagr": 0.01}, years)
        assert g["worst_years_list"] == years[:5]
        assert g["worst_years_beaten"] == years[:3]
        assert not g["meets"]


def test_flat_equal_weight_book_has_one_executed_rebalance(period):
    funds = {c: ta.Fund(c, [bar(d, 100) for d in DAYS]) for c in ("EFA", "EEM", "SPY")}
    targets = {f: {c: 1 / 3 for c in funds} for f in period.formations}
    res = ta.simulate("A3", funds, period, targets, 0.003)
    assert res.trades == 24
    assert res.executed == 1, res.notional_items[:3]


@pytest.fixture(scope="module")
def comparisons(period):
    reg, _, _ = ta.load_registries()
    reg["calendar"]["months"] = {"first": "2005-01", "last": "2006-12", "count": 24}
    reg["calendar"]["halves"] = {"first": ["2005-01", "2005-12", 12], "second": ["2006-01", "2006-12", 12]}
    codes = reg["track_a"]["asset_funds"] + reg["track_a"]["sector_funds"]

    def run(invalid=None):
        funds = {}
        for code in codes:
            slope = {"EFA": 0.25, "VNQ": 0.0}.get(code, 0.01)
            rows = [bar(d, 100 + i * slope, 0 if (code, d) == invalid else 100)
                    for i, d in enumerate(DAYS)]
            funds[code] = ta.Fund(code, rows)
        return ta.run_rules(funds, reg, period)

    clean = run()
    missing_trade = run(("EFA", min(period.trades)))
    # Missing only at the earliest lookback. VNQ is never a top-three selection.
    ineligible = run(("VNQ", period.month_end_back(period.start, 12)))
    return clean, missing_trade, ineligible


@pytest.mark.parametrize("key", ["A3", "EW_ASSETS"])
def test_impact_counts_trade_only_change_in_holdings(comparisons, key):
    clean, missing_trade, _ = comparisons
    actual = clean["rules"]["A3"]["holdings"][0]
    blocked = missing_trade["rules"]["A3"]["holdings"][0]
    assert actual[1] == blocked[1]
    assert "EFA" in actual[2] and "EFA" not in blocked[2]
    assert missing_trade["EW_ASSETS"]["unfilled_purchases"] == 1
    assert clean["valid_observation_impact"][key] != missing_trade["valid_observation_impact"][key]


def test_impact_counts_unselected_funds_lost_eligibility(comparisons):
    clean, _, ineligible = comparisons
    assert clean["rules"]["A3"]["holdings"] == ineligible["rules"]["A3"]["holdings"]
    assert clean["valid_observation_impact"]["A3"] != ineligible["valid_observation_impact"]["A3"]


def test_a3_exact_bill_equality_keeps_fund(period):
    # 4.2 / 1200 in one month, zero elsewhere. Both compound to 0.35 percent.
    f = period.start
    back = period.month_end_back(f, 12)
    per = ta.Period(period.cal, ta.Bills({d: (4.2 if d == back else 0.) for d in DAYS}),
                    "2005-01", "2006-12")
    fund = ta.Fund("EFA", [bar(back, 18), bar(f, 18.063)])
    assert ta.targets_a3({"EFA": fund}, per, f) == {"EFA": pytest.approx(1 / 3)}


def test_check_counts_observations_through_period_end_only():
    # Proposed boundary. The next month's data are outside the reviewed digest.
    rows = [bar(d, 10) for d in DAYS[-253:]]
    assert not ta.check_fund(ta.Fund("DBC", rows), ta.Calendar(rows), DAYS[-2])["ok"]
