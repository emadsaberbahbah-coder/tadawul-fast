"""tests/test_scoring_missing_data_repair.py - core.scoring 5.13.0 [NO-REWARD-FOR-ABSENCE] (17 Dec 2026).

The fault: a row that knows less could score more. SCORING_MISSING_DATA_REPAIR=on counts an absent input at the
floor of its range. Default off, and off is 5.12.0 to the digit.

M1  version, pin and the two new functions
M2  default off: the ten fixture rows score exactly as recorded on 5.12.0, and unknown words read as off
M3  the fault itself, as 5.12.0 has it: three removals that raise a score
M4  on: a row with every input is unchanged, field by field
M5  on: a whole missing family - no ratio at all scores as the worst ratio does, not above a complete row
M6  on: a weak ratio removed from a strong company no longer lifts it
M7  on: a missing revenue growth no longer turns REDUCE into BUY
M8  on: over 300 seeded rows, removing any one input never raises quality or the overall score; off, it does
M9  on: debt to equity is not expected of a bank or a REIT
M10 both modes: whether a row can be scored at all is decided as before
M11 the tag names what was absent, only when the switch is on and the row is scored
M12 valuation, momentum, opportunity, technical, risk and confidence are the same in both modes
M13 the CI list and the deploy manifest carry the change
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
    assert src.count("def _missing_data_repair_enabled") == 1 and src.count("def _absent_fundamental_inputs") == 1
    assert src.count('os.getenv("SCORING_MISSING_DATA_REPAIR")') == 1          # read in one place, at call time
    assert "must not be turned on before the absence" in src


def test_m2_default_off_is_5_12_0_to_the_digit():
    for name, row in CASES.items():
        assert four(score(row)) == AS_5_12_0[name], name
    for word in ("", "off", "0", "false", "no", "observe", "floor", "ON ", " on"):
        expected_on = word.strip().lower() == "on"
        got = four(score(CASES["no_ratios"], word))
        assert (got != AS_5_12_0["no_ratios"]) is expected_on, repr(word)
    for word in ("on", "1", "true", "yes", "enforce", "On", "TRUE"):
        assert four(score(CASES["no_ratios"], word))[0] == 44.5, word


def test_m3_the_fault_as_5_12_0_has_it():
    v = AS_5_12_0
    assert v["no_ratios"][0] > v["complete"][0] and v["no_ratios"][2] > v["complete"][2]            # no ratio beats every ratio
    assert v["weak_roa_removed"][2] > v["weak_roa"][2]                                              # a weak ratio removed lifts the row
    assert v["growth_removed"][2] > v["growth_minus_20"][2]                                         # so does a missing bad growth
    assert (v["growth_minus_20"][3], v["growth_removed"][3]) == ("REDUCE", "BUY")


def test_m4_on_a_complete_row_is_unchanged():
    for name in ("complete", "weak_roa", "growth_minus_20", "bank_complete", "bank_with_de"):
        off, on = score(CASES[name]), score(CASES[name], "on")
        assert set(off) == set(on)
        assert [k for k in off if off[k] != on[k] and k not in CLOCK] == [], name
        assert four(on) == AS_5_12_0[name]


def test_m5_on_a_whole_missing_family():
    none, worst, full = (score(CASES[k], "on") for k in ("no_ratios", "roe_5_only", "complete"))
    assert none["quality_score"] == worst["quality_score"] == 44.5                # half of the data proxy, as the worst ratio scores
    assert none["quality_score"] < full["quality_score"] and none["overall_score"] == worst["overall_score"] == 64.84
    assert none["overall_score"] < full["overall_score"]
    assert RANK[none["recommendation"]] <= RANK[full["recommendation"]] and none["recommendation"] == "REDUCE"


def test_m6_on_a_weak_ratio_removed():
    weak, gone = score(CASES["weak_roa"], "on"), score(CASES["weak_roa_removed"], "on")
    assert four(gone) == four(weak) == (69.03, 66.67, 69.65, "BUY")              # a return on assets of 2% sits at the floor already
    full = score(CASES["complete"], "on")
    assert gone["quality_score"] < full["quality_score"] and gone["overall_score"] < full["overall_score"]
    for ratio in RATIOS:
        less = score(without(BASE, ratio), "on")
        assert less["quality_score"] < full["quality_score"] and less["overall_score"] < full["overall_score"], ratio


def test_m7_on_a_missing_revenue_growth():
    bad, gone = score(CASES["growth_minus_20"], "on"), score(CASES["growth_removed"], "on")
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


def test_m8_removing_an_input_never_raises_a_score():
    assert _raises("on") == 0
    assert _raises(None) > 100                                                    # the same sweep finds the fault when the switch is off


def test_m9_debt_to_equity_is_not_expected_of_banks_and_reits():
    assert four(score(CASES["bank_complete"], "on")) == four(score(CASES["bank_with_de"], "on")) == AS_5_12_0["bank_complete"]
    assert score(CASES["bank_complete"], "on")["scoring_errors"] == []
    reit = dict(without(BASE, "debt_to_equity"), asset_class="REIT", sector="Real Estate", industry="REIT - Retail")
    assert score(reit, "on")["scoring_errors"] == []
    assert score(without(BASE, "debt_to_equity"), "on")["scoring_errors"] == ["absent_inputs_floored:debt_to_equity"]


def test_m10_whether_a_row_can_be_scored_is_decided_as_before():
    growth_only = {"symbol": "ZZTD", "current_price": 50.0, "revenue_growth_yoy": 0.10}   # one component, weight 0.15
    quality_only = {"symbol": "ZZTF", "current_price": 50.0, "roe": 0.10}                 # one component, weight 0.20
    for row in (CASES["bare_row"], growth_only, quality_only):
        for mode in (None, "on"):
            out = score(row, mode)
            assert out["overall_score"] is None and "insufficient_scoring_inputs" in out["scoring_errors"]
            assert not any(e.startswith("absent_inputs_floored") for e in out["scoring_errors"])
    two = {"symbol": "ZZTE", "current_price": 50.0, "pe_ttm": 12.0, "pb_ratio": 1.5, "ps_ratio": 2.0}
    off, on = score(two), score(two, "on")
    assert off["overall_score"] is not None and on["overall_score"] is not None
    assert on["overall_score"] < off["overall_score"]                             # scored in both; the absent families now weigh


def test_m11_the_tag():
    for name, row in CASES.items():
        assert not any(e.startswith("absent_inputs_floored") for e in score(row)["scoring_errors"]), name
    assert score(CASES["no_ratios"], "on")["scoring_errors"] == [
        "absent_inputs_floored:roe,roa,operating_margin,profit_margin,debt_to_equity"]
    assert score(CASES["growth_removed"], "on")["scoring_errors"] == ["absent_inputs_floored:revenue_growth_yoy"]
    assert score(CASES["complete"], "on")["scoring_errors"] == []
    assert sc._absent_fundamental_inputs({}) == list(INPUTS)
    assert sc._absent_fundamental_inputs(BANK) == []


def test_m12_the_other_components_are_untouched():
    same = ("valuation_score", "momentum_score", "opportunity_score", "technical_score", "risk_score",
            "confidence_score", "forecast_confidence", "expected_roi_1m", "expected_roi_3m", "expected_roi_12m")
    for name, row in CASES.items():
        off, on = score(row), score(row, "on")
        for field in same:
            assert off.get(field) == on.get(field), (name, field)


def test_m13_ci_and_manifest():
    vd = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert "(\"core.scoring\", \"__version__\", '5.13.0'," in vd and "SCORING_MISSING_DATA_REPAIR" in vd
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert ci.count("tests/test_scoring_missing_data_repair.py \\") == 1
    assert "SCORING_MISSING_DATA_REPAIR" not in "".join(
        p.read_text(encoding="utf-8") for p in (ROOT / ".github" / "workflows").glob("*.yml") if p.name != "ci.yml")
