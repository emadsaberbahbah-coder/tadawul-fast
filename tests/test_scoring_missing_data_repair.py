"""tests/test_scoring_missing_data_repair.py - core.scoring 5.13.0 [NO-REWARD-FOR-ABSENCE] (17 Dec 2026).

The fault: a row that knows less could be rated higher. SCORING_MISSING_DATA_REPAIR has three modes.
  off       the default: every score and label as 5.12.0
  restrict  the candidate for production: scores as off; a row that lacks a required input reads HOLD
            unless a risk rule fires even at the best case for its missing inputs, and never more severely
            than the rules' own label; the label it would have carried is kept for audit
  floor     a worst-case calculation for study: an absent financial input counts at the floor of its range

M1  version, pin and the four new functions
M2  default off: the ten fixture rows score exactly as recorded on 5.12.0; only two words switch a mode on
M3  the fault itself, as 5.12.0 has it: three removals that raise a score
M4  floor: a row with every input is unchanged, field by field
M5  floor: a whole missing family - no ratio at all scores as the worst ratio does, not above a complete row
M6  floor: a weak ratio removed from a strong company no longer lifts it
M7  floor: a missing revenue growth no longer turns REDUCE into BUY
M8  floor: over 300 seeded rows, removing any one financial input never raises quality or the overall score
M9  floor: debt to equity is not expected of a bank or a REIT, and a fund is not asked for a company's ratios
M10 every mode: whether a row can be scored at all is decided as before
M11 the floor's tag names what was absent, only in floor mode and on a scored row
M12 valuation, momentum, opportunity, technical, risk and confidence are the same in all three modes
M13 the CI list and the deploy manifest carry the change
R1  restrict: every number of every row is the number of the off mode
R2  restrict: the reviewer's four cases - no ratios with a high target, RSI removed, growth removed, ROE removed
R3  restrict: a complete row keeps its label, whatever it is
R4  restrict: an exit decided by a risk rule stands on an incomplete row, and the row is still tagged
R5  restrict: over 300 seeded rows no incomplete row carries a positive label, a score-based sale or a worse exit
R6  restrict: a fund is asked for RSI only
R7  restrict: a stored row is read by its tag, not by looking for raw inputs it never carried
R8  the audit of the other inputs: what removing each one does today, recorded
R9  restrict: a missing input cannot intensify an exit - the reviewer's case, risk unchanged, SELL held at REDUCE
R10 restrict: an early AVOID cannot suppress a risk exit established at the best case
R11 restrict: the best case is a real upper bound, and without it nothing establishes an exit
R12 restrict: when a filled row still cannot be read, no best case exists and no exit passes
R13 restrict: a missing risk input cannot raise the risk into an exit - the reviewer's drawdown case
R14 restrict: a row that lacks only risk inputs: a buy must survive the highest risk; an exit must be a risk rule at the lowest
R15 restrict: a lower risk cannot reach a score-based sale (the chain is not monotone; only risk rules establish exits)
R16 restrict: a missing risk input cannot make a buy (the reviewer's -55% drawdown case)
"""
import os
import random
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from core import scoring as sc  # noqa: E402

SWITCH = "SCORING_MISSING_DATA_REPAIR"
RATIOS = ("roe", "roa", "operating_margin", "profit_margin", "debt_to_equity")
INPUTS = RATIOS + ("revenue_growth_yoy",)
CLOCK = ("scoring_updated_utc", "scoring_updated_riyadh")

BASE = {
    "symbol": "ZZTA", "name": "Test Alpha Inc", "currency": "USD", "exchange": "NYSE", "asset_class": "EQUITY",
    "sector": "Industrials", "industry": "Specialty Industrial Machinery",
    "current_price": 100.0, "previous_close": 99.0, "day_high": 101.0, "day_low": 98.5,
    "week_52_high": 120.0, "week_52_low": 70.0, "volume": 1500000, "avg_volume_10d": 1200000, "market_cap": 5.0e9,
    "pe_ttm": 18.0, "pb_ratio": 2.5, "ps_ratio": 2.0, "dividend_yield": 0.02, "rsi_14": 55.0,
    "percent_change": 0.4, "volatility_30d": 0.25, "volatility_90d": 0.28, "max_drawdown_1y": -0.18,
    "target_price": 118.0, "forecast_confidence": 0.70, "data_quality": "GOOD",
    "roe": 0.30, "roa": 0.10, "operating_margin": 0.22, "profit_margin": 0.14, "debt_to_equity": 0.8,
    "revenue_growth_yoy": 0.10,
}


def without(row, *keys):
    out = dict(row)
    for key in keys:
        out.pop(key, None)
    return out


BANK = dict(without(BASE, "debt_to_equity"), symbol="ZZTB", asset_class="BANK", sector="Financial Services",
            industry="Banks - Regional", pb_ratio=1.1, pe_ttm=10.0)
CASES = {
    "complete": BASE,
    "no_ratios": without(BASE, *RATIOS),
    "roe_5_only": dict(without(BASE, *RATIOS), roe=0.05),
    "weak_roa": dict(BASE, roa=0.02),
    "weak_roa_removed": without(BASE, "roa"),
    "growth_minus_20": dict(BASE, revenue_growth_yoy=-0.20),
    "growth_removed": without(BASE, "revenue_growth_yoy"),
    "bank_complete": BANK,
    "bank_with_de": dict(BANK, debt_to_equity=6.0),
    "bare_row": {"symbol": "ZZTC", "current_price": 10.0},
}
# quality, growth, overall, label - as core.scoring 5.12.0 (commit 167307a7) scored these rows on 17 Dec 2026
AS_5_12_0 = {
    "complete": (74.53, 66.67, 70.73, "BUY"),
    "no_ratios": (89.0, 66.67, 73.57, "BUY"),
    "roe_5_only": (44.5, 66.67, 64.84, "REDUCE"),
    "weak_roa": (69.03, 66.67, 69.65, "BUY"),
    "weak_roa_removed": (75.95, 66.67, 71.01, "BUY"),
    "growth_minus_20": (74.53, 16.67, 63.38, "REDUCE"),
    "growth_removed": (74.53, None, 71.68, "BUY"),
    "bank_complete": (73.8, 66.67, 71.55, "BUY"),
    "bank_with_de": (73.8, 66.67, 71.55, "BUY"),
    "bare_row": (None, None, None, "HOLD"),
}
RANK = {"AVOID": 0, "STRONG_SELL": 1, "SELL": 2, "REDUCE": 3, "HOLD": 4, "ACCUMULATE": 5, "BUY": 6, "STRONG_BUY": 7}
POSITIVE = ("STRONG_BUY", "BUY", "ACCUMULATE")
FINANCIAL = RATIOS + ("revenue_growth_yoy",)
FUND = {k: v for k, v in dict(BASE, symbol="ZZTF", asset_class="ETF", industry="Exchange Traded Fund", var_95_1d=-0.02,
                                sharpe_1y=0.8).items() if k not in FINANCIAL}
_C = dict(BASE, revenue_growth_yoy=-0.75, rsi_14=25.0, target_price=70.0, percent_change=-0.05)
_D = dict(BASE, target_price=110.0, revenue_growth_yoy=-0.04)
_RISKY = dict(BASE, volatility_30d=0.95, volatility_90d=0.98, max_drawdown_1y=-0.75, var_95_1d=-0.09, sharpe_1y=-0.5)
RISK_FULL = {"var_95_1d": -0.02, "sharpe_1y": 0.8}                   # BASE carries no VaR and no Sharpe
REVIEW = {                                                          # the independent reviewer's cases of 17 Dec, and two of risk
    "a_no_ratios_target_130": dict(without(BASE, *RATIOS), target_price=130.0),
    "b_rsi_10": dict(BASE, rsi_14=10.0), "b_rsi_removed": without(BASE, "rsi_14"),
    "c_growth_minus_75": _C, "c_growth_removed": without(_C, "revenue_growth_yoy"),
    "d_roe_present": _D, "d_roe_removed": without(_D, "roe"),
    "risky_complete": _RISKY, "risky_no_roa": without(_RISKY, "roa"),
}
NUMBERS = ("overall_score", "overall_score_raw", "overall_penalty_factor", "quality_score", "growth_score", "valuation_score",
           "momentum_score", "opportunity_score", "technical_score", "risk_score", "confidence_score", "value_score",
           "expected_roi_1m", "expected_roi_3m", "expected_roi_12m", "forecast_price_3m", "conviction_score")


@pytest.fixture(autouse=True)
def _clean_switches(monkeypatch):
    for name in (SWITCH, "SCORING_SCORE_ONLY_FALLBACK", "TFB_LABEL_TRUTH", "TFB_FLOW_SCORE", "TFB_CANDLE_STRUCTURE_MOMENTUM"):
        monkeypatch.delenv(name, raising=False)


def score(row, mode=None):
    if mode is None:
        os.environ.pop(SWITCH, None)
    else:
        os.environ[SWITCH] = mode
    try:
        return sc.compute_scores(dict(row))
    finally:
        os.environ.pop(SWITCH, None)


def four(out):
    return (out["quality_score"], out["growth_score"], out["overall_score"], out["recommendation"])


def test_m1_version_pin_and_functions():
    assert sc.__version__ == "5.13.0" and sc.RECOMMENDATION_SOURCE_TAG == "scoring.py v5.13.0"
    src = (ROOT / "core" / "scoring.py").read_text(encoding="utf-8")
    assert src.count("WHY v5.13.0") == 1 and src.count("[NO-REWARD-FOR-ABSENCE]") == 1
    for name in ("_missing_data_mode", "_absent_fundamental_inputs", "_missing_required_inputs", "_tagged_incomplete_inputs",
                 "_risk_rule", "_best_case_bounds", "_tagged_best_case", "_missing_risk_inputs", "_tagged_list",
                 "_worst_case_risk", "_tagged_pair"):
        assert src.count("def %s(" % name) == 1, name
    assert src.count('os.getenv("SCORING_MISSING_DATA_REPAIR")') == 1          # read in one place, at call time
    assert "required before any activation" in src and "never for display" in src


def test_m2_default_off_is_5_12_0_to_the_digit():
    for name, row in CASES.items():
        assert four(score(row)) == AS_5_12_0[name], name
    for word in ("", "off", "0", "false", "no", "observe", "on", "1", "true", "yes", "enforce", "floored", "restricted"):
        out = score(CASES["no_ratios"], word)
        assert four(out) == AS_5_12_0["no_ratios"] and out["scoring_errors"] == [], repr(word)     # no word switches it on by accident
    for word in ("floor", "FLOOR", " floor "):
        assert four(score(CASES["no_ratios"], word))[0] == 44.5, word
    for word in ("restrict", "Restrict", " RESTRICT "):
        assert four(score(CASES["no_ratios"], word)) == (89.0, 66.67, 73.57, "HOLD"), word


def test_m3_the_fault_as_5_12_0_has_it():
    v = AS_5_12_0
    assert v["no_ratios"][0] > v["complete"][0] and v["no_ratios"][2] > v["complete"][2]            # no ratio beats every ratio
    assert v["weak_roa_removed"][2] > v["weak_roa"][2]                                              # a weak ratio removed lifts the row
    assert v["growth_removed"][2] > v["growth_minus_20"][2]                                         # so does a missing bad growth
    assert (v["growth_minus_20"][3], v["growth_removed"][3]) == ("REDUCE", "BUY")


def test_m4_floor_a_complete_row_is_unchanged():
    for name in ("complete", "weak_roa", "growth_minus_20", "bank_complete", "bank_with_de"):
        off, on = score(CASES[name]), score(CASES[name], "floor")
        assert set(off) == set(on)
        assert [k for k in off if off[k] != on[k] and k not in CLOCK] == [], name
        assert four(on) == AS_5_12_0[name]


def test_m5_floor_a_whole_missing_family():
    none, worst, full = (score(CASES[k], "floor") for k in ("no_ratios", "roe_5_only", "complete"))
    assert none["quality_score"] == worst["quality_score"] == 44.5                # half of the data proxy, as the worst ratio scores
    assert none["quality_score"] < full["quality_score"] and none["overall_score"] == worst["overall_score"] == 64.84
    assert none["overall_score"] < full["overall_score"]
    assert RANK[none["recommendation"]] <= RANK[full["recommendation"]] and none["recommendation"] == "REDUCE"


def test_m6_floor_a_weak_ratio_removed():
    weak, gone = score(CASES["weak_roa"], "floor"), score(CASES["weak_roa_removed"], "floor")
    assert four(gone) == four(weak) == (69.03, 66.67, 69.65, "BUY")              # a return on assets of 2% sits at the floor already
    full = score(CASES["complete"], "floor")
    assert gone["quality_score"] < full["quality_score"] and gone["overall_score"] < full["overall_score"]
    for ratio in RATIOS:
        less = score(without(BASE, ratio), "floor")
        assert less["quality_score"] < full["quality_score"] and less["overall_score"] < full["overall_score"], ratio


def test_m7_floor_a_missing_revenue_growth():
    bad, gone = score(CASES["growth_minus_20"], "floor"), score(CASES["growth_removed"], "floor")
    assert gone["growth_score"] is None                                           # nothing is invented for the page
    assert gone["quality_score"] == 40.99 == round(74.53 * 0.55, 2)               # the collapse haircut at its floor
    assert gone["overall_score"] == 54.36 and gone["overall_score"] < bad["overall_score"] == 63.38
    assert gone["recommendation"] == "REDUCE" and RANK[gone["recommendation"]] <= RANK[bad["recommendation"]]


def _random_rows(n, seed):
    rng = random.Random(seed)
    rows = []
    for i in range(n):
        row = dict(BASE, symbol="ZZR%03d" % i)
        row["asset_class"] = rng.choice(["EQUITY", "EQUITY", "EQUITY", "BANK", "REIT"])
        row["data_quality"] = rng.choice(["EXCELLENT", "GOOD", "MEDIUM", "FAIR", "POOR"])
        row["roe"] = rng.uniform(-0.40, 0.60)
        row["roa"] = rng.uniform(-0.10, 0.25)
        row["operating_margin"] = rng.uniform(-0.30, 0.50)
        row["profit_margin"] = rng.uniform(-0.30, 0.40)
        row["debt_to_equity"] = rng.uniform(0.0, 4.0)
        row["revenue_growth_yoy"] = rng.uniform(-0.90, 0.90)
        row["target_price"] = rng.uniform(70.0, 160.0)
        row["rsi_14"] = rng.uniform(20.0, 85.0)
        for key in INPUTS:
            if rng.random() < 0.20:
                row.pop(key)
        rows.append(row)
    return rows


def _raises(mode):
    found = 0
    for row in _random_rows(300, 20261217):
        with_all = score(row, mode)
        for key in INPUTS:
            if key not in row:
                continue
            less = score(without(row, key), mode)
            for field in ("quality_score", "overall_score"):
                a, b = with_all[field], less[field]
                if a is None:
                    if b is not None:
                        found += 1
                elif b is not None and b > a:
                    found += 1
    return found


def test_m8_floor_removing_an_input_never_raises_a_score():
    assert _raises("floor") == 0
    assert _raises(None) > 100                                                    # the same sweep finds the fault when the switch is off


def test_m9_debt_to_equity_is_not_expected_of_banks_and_reits():
    assert four(score(CASES["bank_complete"], "floor")) == four(score(CASES["bank_with_de"], "floor")) == AS_5_12_0["bank_complete"]
    assert score(CASES["bank_complete"], "floor")["scoring_errors"] == []
    reit = dict(without(BASE, "debt_to_equity"), asset_class="REIT", sector="Real Estate", industry="REIT - Retail")
    assert score(reit, "floor")["scoring_errors"] == []
    assert score(without(BASE, "debt_to_equity"), "floor")["scoring_errors"] == ["absent_inputs_floored:debt_to_equity"]
    assert [k for k in score(FUND) if score(FUND)[k] != score(FUND, "floor")[k] and k not in CLOCK] == []   # a fund is left as it is


def test_m10_whether_a_row_can_be_scored_is_decided_as_before():
    growth_only = {"symbol": "ZZTD", "current_price": 50.0, "revenue_growth_yoy": 0.10}   # one component, weight 0.15
    quality_only = {"symbol": "ZZTF", "current_price": 50.0, "roe": 0.10}                 # one component, weight 0.20
    for row in (CASES["bare_row"], growth_only, quality_only):
        for mode in (None, "floor", "restrict"):
            out = score(row, mode)
            assert out["overall_score"] is None and "insufficient_scoring_inputs" in out["scoring_errors"]
            assert not any(e.startswith(("absent_inputs_floored", "incomplete_")) for e in out["scoring_errors"])
    two = {"symbol": "ZZTE", "current_price": 50.0, "pe_ttm": 12.0, "pb_ratio": 1.5, "ps_ratio": 2.0}
    off, on = score(two), score(two, "floor")
    assert off["overall_score"] is not None and on["overall_score"] is not None
    assert on["overall_score"] < off["overall_score"]                             # scored in both; the absent families now weigh


def test_m11_the_tag():
    for name, row in CASES.items():
        for mode in (None, "restrict"):
            assert not any(e.startswith("absent_inputs_floored") for e in score(row, mode)["scoring_errors"]), name
    assert score(CASES["no_ratios"], "floor")["scoring_errors"] == [
        "absent_inputs_floored:roe,roa,operating_margin,profit_margin,debt_to_equity"]
    assert score(CASES["growth_removed"], "floor")["scoring_errors"] == ["absent_inputs_floored:revenue_growth_yoy"]
    assert score(CASES["complete"], "floor")["scoring_errors"] == []
    assert sc._absent_fundamental_inputs({}) == list(INPUTS)
    assert sc._absent_fundamental_inputs(BANK) == []


def test_m12_the_other_components_are_untouched():
    same = ("valuation_score", "momentum_score", "opportunity_score", "technical_score", "risk_score",
            "confidence_score", "forecast_confidence", "expected_roi_1m", "expected_roi_3m", "expected_roi_12m")
    for name, row in {**CASES, **REVIEW}.items():
        off = score(row)
        for mode in ("floor", "restrict"):
            other = score(row, mode)
            for field in same:
                assert off.get(field) == other.get(field), (name, mode, field)


def test_m13_ci_and_manifest():
    vd = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert "(\"core.scoring\", \"__version__\", '5.13.0'," in vd and "SCORING_MISSING_DATA_REPAIR" in vd
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert ci.count("tests/test_scoring_missing_data_repair.py \\") == 1
    assert "SCORING_MISSING_DATA_REPAIR" not in "".join(
        p.read_text(encoding="utf-8") for p in (ROOT / ".github" / "workflows").glob("*.yml") if p.name != "ci.yml")


def tags(out, prefix):
    return [e for e in out["scoring_errors"] if e.startswith(prefix)]


def test_r1_restrict_changes_no_number():
    for name, row in {**CASES, **REVIEW, "fund": FUND}.items():
        off, res = score(row), score(row, "restrict")
        assert set(off) == set(res)
        for field in NUMBERS:
            assert off.get(field) == res.get(field), (name, field)
        moved = sorted(k for k in off if off[k] != res[k] and k not in CLOCK)
        assert set(moved) <= {"recommendation", "recommendation_reason", "recommendation_detail", "recommendation_detailed",
                              "recommendation_priority_band", "position_size_hint", "scoring_errors"}, (name, moved)


def test_r2_restrict_the_reviewers_cases():
    a = score(REVIEW["a_no_ratios_target_130"], "restrict")                      # floor alone left this one BUY at 68.06
    assert four(score(REVIEW["a_no_ratios_target_130"], "floor")) == (44.5, 66.67, 68.06, "BUY")
    assert four(a) == (89.0, 66.67, 76.78, "HOLD")
    assert tags(a, "incomplete_inputs:") + tags(a, "incomplete_original:") == [
        "incomplete_inputs:roe,roa,operating_margin,profit_margin,debt_to_equity", "incomplete_original:BUY"]
    assert (score(REVIEW["b_rsi_10"])["overall_score"], score(REVIEW["b_rsi_10"])["recommendation"]) == (61.68, "REDUCE")
    assert (score(REVIEW["b_rsi_removed"])["overall_score"], score(REVIEW["b_rsi_removed"])["recommendation"]) == (69.24, "BUY")
    b = score(REVIEW["b_rsi_removed"], "restrict")
    assert (b["overall_score"], b["recommendation"]) == (69.24, "HOLD")
    assert tags(b, "incomplete_inputs:") + tags(b, "incomplete_original:") == ["incomplete_inputs:rsi_14", "incomplete_original:BUY"]
    assert four(score(REVIEW["c_growth_minus_75"]))[2:] == (26.8, "AVOID") and four(score(REVIEW["c_growth_removed"]))[2:] == (39.27, "SELL")
    c = score(REVIEW["c_growth_removed"], "restrict")
    assert four(c)[2:] == (39.27, "HOLD") and tags(c, "incomplete_inputs:") + tags(c, "incomplete_original:") == [
        "incomplete_inputs:revenue_growth_yoy", "incomplete_original:SELL"]
    assert four(score(REVIEW["d_roe_present"]))[2:] == (65.15, "ACCUMULATE") and four(score(REVIEW["d_roe_removed"]))[2:] == (64.27, "REDUCE")
    d = score(REVIEW["d_roe_removed"], "restrict")                               # a gap alone creates no sale either
    assert four(d)[2:] == (64.27, "HOLD") and tags(d, "incomplete_inputs:") + tags(d, "incomplete_original:") == [
        "incomplete_inputs:roe", "incomplete_original:REDUCE"]
    reason = d["recommendation_reason"]
    assert reason.startswith("HOLD: Score is below preferred quality threshold.")                 # the original words stay first
    assert "(incomplete data: HOLD, no new capital and no score-based sale; missing roe, var_95_1d, sharpe_1y; label without the gap: REDUCE)" in reason
    for name in ("no_ratios", "weak_roa_removed", "growth_removed"):
        out = score(CASES[name], "restrict")
        assert out["recommendation"] == "HOLD" and tags(out, "incomplete_original:") == ["incomplete_original:BUY"], name


def test_r3_restrict_a_complete_row_keeps_its_label():
    for name in ("complete", "weak_roa", "growth_minus_20", "bank_complete", "bank_with_de"):
        row = dict(CASES[name], **RISK_FULL)
        off, res = score(row), score(row, "restrict")
        assert [k for k in off if off[k] != res[k] and k not in CLOCK] == [], name
    labels = set()
    for name in ("b_rsi_10", "c_growth_minus_75", "d_roe_present", "risky_complete"):
        row = REVIEW[name] if name == "risky_complete" else dict(REVIEW[name], **RISK_FULL)
        off, res = score(row), score(row, "restrict")
        assert [k for k in off if off[k] != res[k] and k not in CLOCK] == [], name
        labels.add(res["recommendation"])
    assert labels == {"REDUCE", "AVOID", "ACCUMULATE"}                           # a complete row may still be sold, avoided or bought


def test_r4_restrict_a_risk_exit_stands():
    off, res = score(REVIEW["risky_no_roa"]), score(REVIEW["risky_no_roa"], "restrict")
    assert off["risk_score"] == 100.0 and off["recommendation"] == res["recommendation"] == "REDUCE"
    assert "High risk overrides otherwise acceptable score." in res["recommendation_reason"]
    assert "(incomplete data: the exit stands at the best case for missing roa; label without the gap: REDUCE)" in res["recommendation_reason"]
    assert res["scoring_errors"] == ["incomplete_inputs:roa", "incomplete_best:56.13,70.00,100.00"]   # tagged; no label withheld
    assert score(REVIEW["risky_complete"], "restrict")["scoring_errors"] == []


def _risk_exit(reason):
    return any(text in reason for text in (
        "Extreme risk and weak support require urgent exit.", "Very high risk overrides the score profile.",
        "High risk overrides otherwise acceptable score.", "High risk combined with negative expected return"))


def _established(res, off):
    """The exit a risk rule gives at the row's tagged best case: what restrict may let through."""
    best = [e for e in res["scoring_errors"] if e.startswith("incomplete_best:")]
    o, c, r = best[0][len("incomplete_best:"):].split(",")
    act, _ = sc._active_roi_for_horizon(sc.Horizon.MONTH, sc._as_roi_fraction(off["expected_roi_1m"]),
                                         sc._as_roi_fraction(off["expected_roi_3m"]), sc._as_roi_fraction(off["expected_roi_12m"]), None)
    rule = sc._risk_rule(max(float(o), off["overall_score"]), min(off["risk_score"], float(r)), float(c), act or 0.0)
    return rule[0] if rule else "HOLD"


def test_r5_restrict_no_incomplete_row_is_bought_or_sold_on_its_score():
    seen = {"incomplete": 0, "withheld": 0, "risk_exit": 0, "complete_positive": 0, "eased": 0}
    rng = random.Random(20261217)
    for i, row in enumerate(_random_rows(300, 99)):
        if i % 4 == 0:
            row = without(row, "rsi_14")
        if i % 7 == 0:
            row = dict(row, volatility_30d=rng.uniform(0.7, 1.0), volatility_90d=rng.uniform(0.7, 1.0), max_drawdown_1y=-rng.uniform(0.5, 0.9))
        if row.get("asset_class") in ("BANK", "REIT"):
            row = dict(row, industry="Banks - Regional" if row["asset_class"] == "BANK" else "REIT - Retail")
        row = dict(row, var_95_1d=-rng.uniform(0.005, 0.09), sharpe_1y=rng.uniform(-1.0, 2.0))   # the risk inputs, complete
        off, res = score(row), score(row, "restrict")
        for field in NUMBERS:
            assert off.get(field) == res.get(field)
        missing = sc._missing_required_inputs(row)
        if not missing:
            assert res["recommendation"] == off["recommendation"] and tags(res, "incomplete_") == []
            seen["complete_positive"] += res["recommendation"] in POSITIVE
            continue
        seen["incomplete"] += 1
        assert tags(res, "incomplete_inputs:") == ["incomplete_inputs:" + ",".join(missing)]
        assert res["recommendation"] not in POSITIVE
        if res["recommendation"] != "HOLD":
            assert _risk_exit(res["recommendation_reason"]) and RANK[res["recommendation"]] >= RANK[off["recommendation"]]
            assert res["recommendation"] == _established(res, off)
            if res["recommendation"] == off["recommendation"]:
                assert tags(res, "incomplete_original:") == []
            else:
                assert tags(res, "incomplete_original:") == ["incomplete_original:" + off["recommendation"]]
                seen["eased"] += 1
            seen["risk_exit"] += 1
        elif off["recommendation"] != "HOLD":
            assert tags(res, "incomplete_original:") == ["incomplete_original:" + off["recommendation"]]
            seen["withheld"] += 1
    assert seen["incomplete"] > 150 and seen["withheld"] > 60 and seen["risk_exit"] > 5 and seen["complete_positive"] > 5, seen


def test_r6_restrict_a_fund_is_asked_for_rsi_only():
    assert sc._missing_required_inputs(FUND) == [] and sc._missing_required_inputs(without(FUND, "rsi_14")) == ["rsi_14"]
    off, res = score(FUND), score(FUND, "restrict")
    assert off["recommendation"] == res["recommendation"] == "BUY" and res["scoring_errors"] == []
    assert score(without(FUND, "rsi_14"), "restrict")["recommendation"] == "HOLD"
    assert sc._missing_required_inputs(BASE) == [] and sc._missing_required_inputs(BANK) == []
    assert sc._missing_required_inputs({}) == list(FINANCIAL[:5]) + ["revenue_growth_yoy", "rsi_14"]


def test_r7_restrict_a_stored_row_is_read_by_its_tag():
    scored = score(REVIEW["d_roe_removed"], "restrict")
    stored = {k: scored[k] for k in ("overall_score", "risk_score", "confidence_score", "valuation_score", "quality_score", "growth_score",
                                      "momentum_score", "technical_score", "expected_roi_1m", "expected_roi_3m", "expected_roi_12m")}
    stored["rsi_14"] = 55.0
    plain = dict(stored, scoring_errors="")                                      # a page row: no raw ratio on it, and no tag
    tagged_list = dict(stored, scoring_errors=["incomplete_inputs:roe", "incomplete_original:REDUCE"])
    tagged_text = dict(stored, scoring_errors="provider_error:X; incomplete_inputs:roe; incomplete_original:REDUCE")
    assert sc.derive_canonical_recommendation(plain, overwrite=True)[0] == "REDUCE"
    os.environ[SWITCH] = "restrict"
    try:
        assert sc.derive_canonical_recommendation(plain, overwrite=True)[0] == "REDUCE"      # untagged: nothing is assumed missing
        for row in (tagged_list, tagged_text):
            code, reason, _ = sc.derive_canonical_recommendation(row, overwrite=True)
            assert code == "HOLD" and "missing roe; label without the gap: REDUCE" in reason
    finally:
        os.environ.pop(SWITCH, None)
    assert sc.derive_canonical_recommendation(tagged_list, overwrite=True)[0] == "REDUCE"    # switch off: the tag is not read
    assert sc._tagged_incomplete_inputs({"scoring_errors": None}) == [] and sc._tagged_incomplete_inputs({}) == []


# What removing one input does to the complete fixture with the switch off: overall score and label, with it and without it.
AUDIT_OF_OTHER_INPUTS = {
    "rsi_14": (70.73, "BUY", 69.24, "BUY"),
    "percent_change": (70.73, "BUY", 69.79, "BUY"),
    "week_52_high": (70.73, "BUY", 70.53, "BUY"),
    "week_52_low": (70.73, "BUY", 70.53, "BUY"),
    "volume": (70.73, "BUY", 72.04, "BUY"),
    "target_price": (70.73, "BUY", 75.3, "HOLD"),
    "pe_ttm": (70.73, "BUY", 70.83, "BUY"),
    "pb_ratio": (70.73, "BUY", 70.7, "BUY"),
    "ps_ratio": (70.73, "BUY", 70.07, "BUY"),
    "forecast_confidence": (70.73, "BUY", 70.53, "BUY"),
    "volatility_90d": (70.73, "BUY", 70.71, "BUY"),
    "max_drawdown_1y": (70.73, "BUY", 70.57, "BUY"),
}


def test_r8_the_audit_of_the_other_inputs():
    """Not a rule: a record. The reviewer asked for the deletion of every weighted family's inputs to be measured before
    any wider treatment is chosen. A change here means the scorer's handling of an absent input has changed."""
    full = score(BASE)
    raised = []
    for field, (with_o, with_l, without_o, without_l) in AUDIT_OF_OTHER_INPUTS.items():
        less = score(without(BASE, field))
        assert (full["overall_score"], full["recommendation"], less["overall_score"], less["recommendation"]) == (
            with_o, with_l, without_o, without_l), field
        if without_o > with_o:
            raised.append(field)
    assert raised == ["volume", "target_price", "pe_ttm"]                         # three removals lift the score of a sound row
    assert AUDIT_OF_OTHER_INPUTS["target_price"][3] == "HOLD"                     # without a target the score rises and the label falls
    weak = dict(BASE, rsi_14=10.0, percent_change=-4.0, target_price=90.0)        # each of the three weak on purpose
    base = score(weak)
    assert (base["overall_score"], base["recommendation"]) == (48.9, "SELL")
    lifts = {f: round(score(without(weak, f))["overall_score"] - base["overall_score"], 2) for f in ("rsi_14", "percent_change", "target_price")}
    assert lifts == {"rsi_14": 3.03, "percent_change": -1.32, "target_price": 8.32}
    res = score(without(weak, "rsi_14"), "restrict")                              # of the three, RSI is the one required so far
    assert res["recommendation"] not in POSITIVE and tags(res, "incomplete_inputs:") == ["incomplete_inputs:rsi_14"]


def _escalation_rows():
    present = dict(_RISKY, target_price=118.0)
    return present, without(present, "roe")


def test_r9_restrict_a_gap_cannot_intensify_an_exit():
    present, removed = _escalation_rows()
    a, b = score(present), score(removed)
    assert (a["risk_score"], a["overall_score"], a["recommendation"]) == (100.0, 55.29, "REDUCE")
    assert (b["risk_score"], b["overall_score"], b["recommendation"]) == (100.0, 54.59, "SELL")     # risk unchanged, exit worse
    res = score(removed, "restrict")
    assert res["overall_score"] == 54.59 and res["recommendation"] == "REDUCE"
    assert res["scoring_errors"] == ["incomplete_inputs:roe", "incomplete_best:55.65,70.00,100.00", "incomplete_original:SELL"]
    assert res["recommendation_reason"].startswith("REDUCE: High risk overrides otherwise acceptable score. (incomplete data: "
                                                   "the exit stands at the best case for missing roe; label without the gap: SELL)")
    assert score(present, "restrict")["recommendation"] == "REDUCE" and score(present, "restrict")["scoring_errors"] == []


def _avoid_row():
    return without(dict(_RISKY, target_price=60.0, revenue_growth_yoy=-0.5, pe_ttm=40.0, pb_ratio=8.0, ps_ratio=12.0, rsi_14=75.0,
                        roe=0.02, roa=0.0, operating_margin=0.01, profit_margin=-0.05, percent_change=-3.0), "roa")


def test_r10_restrict_an_early_avoid_cannot_suppress_a_risk_exit():
    off, res = score(_avoid_row()), score(_avoid_row(), "restrict")
    assert (off["overall_score"], off["risk_score"], off["recommendation"]) == (16.26, 100.0, "AVOID")
    assert res["recommendation"] == "STRONG_SELL"                                 # established at the best case of 17.48
    assert res["scoring_errors"] == ["incomplete_inputs:roa", "incomplete_best:17.48,70.00,100.00", "incomplete_original:AVOID"]
    assert "Extreme risk and weak support require urgent exit." in res["recommendation_reason"]
    calm = dict(_avoid_row(), volatility_30d=0.25, volatility_90d=0.28, max_drawdown_1y=-0.18)   # no risk rule: the AVOID is withheld
    off2, res2 = score(calm), score(calm, "restrict")
    assert off2["recommendation"] == "AVOID" and off2["risk_score"] < 70 and res2["recommendation"] == "HOLD"


def test_r11_the_best_case_bounds_the_score_and_nothing_else_establishes_an_exit():
    n = 0
    for i, row in enumerate(_random_rows(120, 7)):
        if i % 3 == 0:
            row = without(row, "rsi_14")
        res = score(row, "restrict")
        best = tags(res, "incomplete_best:")
        if not sc._missing_required_inputs(row) and not sc._missing_risk_inputs(row):
            assert best == []
            continue
        o, c, r = (float(x) for x in best[0][len("incomplete_best:"):].split(","))
        assert o >= res["overall_score"] and c >= res["confidence_score"] and r <= res["risk_score"]
        n += 1
    assert n > 60
    present, removed = _escalation_rows()
    scored = score(removed, "restrict")
    stored = {k: scored[k] for k in ("overall_score", "risk_score", "confidence_score", "valuation_score", "quality_score", "growth_score",
                                      "momentum_score", "technical_score", "expected_roi_1m", "expected_roi_3m", "expected_roi_12m")}
    stored["rsi_14"] = 55.0
    os.environ[SWITCH] = "restrict"
    try:
        with_best = dict(stored, scoring_errors=scored["scoring_errors"])
        without_best = dict(stored, scoring_errors=["incomplete_inputs:roe"])
        assert sc.derive_canonical_recommendation(with_best, overwrite=True)[0] == "REDUCE"
        assert sc.derive_canonical_recommendation(without_best, overwrite=True)[0] == "HOLD"   # nothing establishes the exit
        assert sc._tagged_best_case({"scoring_errors": "x; incomplete_best:55.65,na"}) == (55.65, None, None)
        assert sc._tagged_best_case({"scoring_errors": ["incomplete_best:55.65,70.00,40.00"]}) == (55.65, 70.0, 40.0)
        assert sc._tagged_best_case({"scoring_errors": None}) is None
    finally:
        os.environ.pop(SWITCH, None)
    assert "_best_case_still_missing" not in score(removed, "restrict")


def test_r12_restrict_an_unreadable_fill_establishes_nothing():
    row = dict(_RISKY, target_price=118.0, _margin_unit_basis="not-a-receipt")       # the margins cannot be read, filled or not
    off, res = score(row), score(row, "restrict")
    assert off["recommendation"] == "REDUCE" and off["risk_score"] == 100.0
    assert res["recommendation"] == "HOLD"
    assert res["scoring_errors"] == ["incomplete_inputs:operating_margin,profit_margin", "incomplete_best:na,na,na", "incomplete_original:REDUCE"]


def test_r13_restrict_a_missing_risk_input_cannot_make_an_exit():
    high = {"var_95_1d": -0.09, "sharpe_1y": -0.5}                               # both at the top of their ranges
    known = dict(BASE, volatility_90d=0.70, max_drawdown_1y=-0.10, target_price=100.0, **high)
    unknown = without(known, "max_drawdown_1y")
    assert sc._missing_risk_inputs(known) == [] and sc._missing_risk_inputs(unknown) == ["max_drawdown_1y"]
    k_off, u_off = score(known), score(unknown)
    assert (k_off["risk_score"], u_off["risk_score"]) == (68.5, 100.0)            # the absent drawdown's weight went elsewhere
    assert (k_off["recommendation"], u_off["recommendation"]) == ("REDUCE", "SELL")   # and the gap made the exit worse
    for row in (unknown, without(unknown, "roe")):                                # a risk-only gap, and with a required input too
        res = score(row, "restrict")
        assert res["risk_score"] == 100.0 and res["recommendation"] == "HOLD"     # at the lowest risk, 65, no risk rule fires
        assert tags(res, "incomplete_best:")[0].endswith(",65.00") and tags(res, "incomplete_original:") == ["incomplete_original:SELL"]
        assert tags(res, "risk_inputs_missing:") == ["risk_inputs_missing:max_drawdown_1y"]
    no_vol = without(dict(BASE, max_drawdown_1y=-0.75, target_price=100.0, **high), "volatility_90d")
    n_off, n_res = score(no_vol), score(no_vol, "restrict")
    assert (n_off["risk_score"], n_off["recommendation"], n_res["recommendation"]) == (100.0, "SELL", "HOLD")
    assert tags(n_res, "incomplete_best:")[0].endswith(",60.00")


def test_r14_restrict_a_risk_only_gap():
    no_dd = without(dict(BASE, **RISK_FULL), "max_drawdown_1y")                  # a buy must survive the highest risk
    off, res = score(no_dd), score(no_dd, "restrict")
    assert sc._missing_required_inputs(no_dd) == [] and off["recommendation"] == "BUY" and res["recommendation"] == "ACCUMULATE"
    assert tags(res, "risk_worst:") == ["risk_worst:65.57,51.29"] and tags(res, "incomplete_original:") == ["incomplete_original:BUY"]
    assert res["recommendation_reason"].startswith("ACCUMULATE: Scale in / accumulate")
    assert "the buy stands at the highest risk for missing max_drawdown_1y; label without the gap: BUY" in res["recommendation_reason"]
    stored = {k: res[k] for k in ("overall_score", "risk_score", "confidence_score", "valuation_score", "quality_score", "growth_score",
                                   "momentum_score", "technical_score", "expected_roi_1m", "expected_roi_3m", "expected_roi_12m")}
    stored["rsi_14"] = 55.0
    os.environ[SWITCH] = "restrict"
    try:
        assert sc.derive_canonical_recommendation(dict(stored, scoring_errors=res["scoring_errors"]), overwrite=True)[0] == "ACCUMULATE"
        bare = [e for e in res["scoring_errors"] if not e.startswith("risk_worst:")]
        assert sc.derive_canonical_recommendation(dict(stored, scoring_errors=bare), overwrite=True)[0] == "HOLD"   # no worst case: no buy
    finally:
        os.environ.pop(SWITCH, None)
    weak = without(dict(REVIEW["c_growth_minus_75"], **RISK_FULL), "sharpe_1y")    # a score-based AVOID: no risk rule establishes it
    assert score(weak)["recommendation"] == "AVOID" and score(weak, "restrict")["recommendation"] == "HOLD"
    high = without(dict(_RISKY, target_price=118.0), "var_95_1d")                  # a risk rule that holds at the lower bound, 80
    h_off, h_res = score(high), score(high, "restrict")
    assert h_off["recommendation"] == h_res["recommendation"] == "REDUCE" and tags(h_res, "incomplete_best:")[0].endswith(",80.00")
    assert tags(h_res, "incomplete_original:") == []


def test_r15_restrict_a_lower_risk_cannot_reach_a_score_based_sale():
    """ChatGPT, 17 Dec, on 28e18456: the full chain is not monotone in risk - at 79 the REDUCE rule comes first, at the
    lower bound 65 the score-based SELL fires. Only a risk rule may establish an exit on a row with a gap."""
    high = {"var_95_1d": -0.09, "sharpe_1y": -0.5}
    known = dict(BASE, volatility_90d=0.70, max_drawdown_1y=-0.25, target_price=60.0, **high)
    unknown = without(known, "max_drawdown_1y")
    k_off, u_off, u_res = score(known), score(unknown), score(unknown, "restrict")
    assert (k_off["risk_score"], k_off["overall_score"], k_off["recommendation"]) == (79.0, 46.59, "REDUCE")
    assert (u_off["risk_score"], u_off["overall_score"]) == (100.0, 43.13) and RANK[u_off["recommendation"]] < RANK["REDUCE"]
    assert u_res["recommendation"] == "HOLD" and tags(u_res, "incomplete_best:")[0].endswith(",65.00")


def test_r16_restrict_a_missing_risk_input_cannot_make_a_buy():
    """ChatGPT, 17 Dec, on 28e18456: a missing drawdown of -55% turned REDUCE into BUY."""
    known = dict(BASE, revenue_growth_yoy=0.05, max_drawdown_1y=-0.55, **RISK_FULL)
    unknown = without(known, "max_drawdown_1y")
    k_off, u_off, u_res = score(known), score(unknown), score(unknown, "restrict")
    assert (k_off["risk_score"], k_off["overall_score"], k_off["recommendation"]) == (51.29, 64.43, "REDUCE")
    assert (u_off["risk_score"], u_off["overall_score"], u_off["recommendation"]) == (25.06, 69.88, "BUY")
    assert u_res["recommendation"] == "HOLD" and tags(u_res, "risk_worst:") == ["risk_worst:64.43,51.29"]
    assert tags(u_res, "incomplete_original:") == ["incomplete_original:BUY"]


RISK_INPUTS = ("volatility_90d", "max_drawdown_1y", "var_95_1d", "sharpe_1y")


def test_r17_restrict_a_deletion_never_creates_a_buy_or_a_sale():
    """The reviewer's release property, swept: against the complete row, deleting one input under restrict never makes a
    label more positive, never creates an exit, and never makes an exit more severe."""
    rng = random.Random(20261217)
    checked = {"rows": 0, "deletions": 0, "positive_complete": 0, "exit_complete": 0}
    for i, row in enumerate(_random_rows(160, 31)):
        row = dict(row, rsi_14=rng.uniform(15.0, 85.0), var_95_1d=-rng.uniform(0.005, 0.09), sharpe_1y=rng.uniform(-1.0, 2.0),
                   volatility_90d=rng.uniform(0.10, 1.0), max_drawdown_1y=-rng.uniform(0.02, 0.9))
        if row.get("asset_class") in ("BANK", "REIT"):
            row = dict(row, industry="Banks - Regional" if row["asset_class"] == "BANK" else "REIT - Retail")
        for key in FINANCIAL + ("rsi_14",):
            row.setdefault(key, BASE.get(key, 0.1))
        if sc._missing_required_inputs(row) or sc._missing_risk_inputs(row):
            continue
        full = score(row, "restrict")["recommendation"]
        checked["rows"] += 1
        checked["positive_complete"] += full in POSITIVE
        checked["exit_complete"] += full in ("REDUCE", "SELL", "STRONG_SELL", "AVOID")
        for key in FINANCIAL + ("rsi_14",) + RISK_INPUTS:
            if key == "debt_to_equity" and row.get("asset_class") in ("BANK", "REIT"):
                continue
            less = score(without(row, key), "restrict")["recommendation"]
            checked["deletions"] += 1
            if less in POSITIVE:
                assert full in POSITIVE and RANK[less] <= RANK[full], (i, key, full, less)
            if less in ("REDUCE", "SELL", "STRONG_SELL", "AVOID"):
                assert full in ("REDUCE", "SELL", "STRONG_SELL", "AVOID") and RANK[less] >= RANK[full], (i, key, full, less)
    assert checked["rows"] > 100 and checked["deletions"] > 1000 and checked["positive_complete"] > 5 and checked["exit_complete"] > 5, checked
