"""daily_plan 1.30.0 [SECTOR-DAY]: one name a sector a day, and the workflow's analyst upside of 30 %.

Owner, Mon 7 Dec 2026 15:06 Riyadh (in Arabic): apply every required and proposed update to the live system now,
measure, and correct the live system where it is wrong. The review of that afternoon read 1 Sep to 4 Dec back through
the rules in force: the lots with an analyst upside of 15 to 30 % and the Financials lots were where the book lost.

H1  sector_day_cap: the board's cap, 2 without one, the smaller of the board's and the knob, never under 1
H2  the knob: 0 by default (the board's cap, value for value 1.29.0), read from TFB_PLAN_SECTOR_DAY_MAX
H3  decide: a cap of one leaves the second name of a sector in the pipeline with its reason
H4  the evidence rule at an upside of 30 %: a name at 28 % waits
H5  the run reads the cap through the helper; the workflow's three defaults; pins
"""
from __future__ import annotations

import yaml

from scripts import daily_plan as dp
from tests.test_daily_plan import CAL_EV, K, ROOT, SRC_EV, _env, plan, qrow  # noqa: F401  (_env: the autouse fixture)

QUAL_S = [qrow(1, "ZTO.US", "Industrials", 30, ""), qrow(2, "NMM.US", "Industrials", 30, ""),
          qrow(3, "TEN.US", "Energy", 30, ""), qrow(4, "LADR.US", "Real Estate", 30, "")]


def syms(p):
    return [c["symbol"] for c in p["picks"]]


# ----------------------------------------------------------------------------- H1
def test_h1_the_cap_is_the_smaller_of_the_boards_and_the_knob():
    cap = dp.sector_day_cap
    assert (cap(2, 0), cap(3, 0), cap(None, 0), cap("", 0), cap(0, 0)) == (2, 3, 2, 2, 2)      # the board's; 2 without one
    assert (cap(2, 1), cap(3, 2), cap(1, 5), cap(2.0, 1)) == (1, 2, 1, 1)                        # the smaller of the two
    assert (cap("x", "y"), cap(2, None), cap(2, -3), cap(None, 1)) == (2, 2, 2, 1)               # junk changes nothing


# ----------------------------------------------------------------------------- H2
def test_h2_the_knob_is_zero_until_it_is_set(monkeypatch):
    assert K()["sector_day_max"] == 0
    monkeypatch.setenv("TFB_PLAN_SECTOR_DAY_MAX", "1")
    assert K()["sector_day_max"] == 1
    monkeypatch.setenv("TFB_PLAN_SECTOR_DAY_MAX", "x")
    assert K()["sector_day_max"] == 0


# ----------------------------------------------------------------------------- H3
def test_h3_one_name_a_sector_leaves_the_second_in_the_pipeline():
    two = plan(qual=QUAL_S, src=SRC_EV, cal=CAL_EV, mps=dp.sector_day_cap(2, 0))
    assert syms(two) == ["ZTO.US", "NMM.US", "TEN.US"]                         # 1.29.0: two Industrials in one cut
    one = plan(qual=QUAL_S, src=SRC_EV, cal=CAL_EV, mps=dp.sector_day_cap(2, 1))
    assert syms(one) == ["ZTO.US", "TEN.US", "LADR.US"]
    wait = {c["symbol"]: c["waiting"] for c in one["pipeline"]}
    assert wait["NMM.US"] == "sector cap (Industrials already has 1)"


# ----------------------------------------------------------------------------- H4
def test_h4_the_evidence_rule_at_thirty(monkeypatch):
    def short(p):                                   # the names the rule holds for their analyst upside
        return sorted(c["symbol"] for c in p["pipeline"] if c["waiting"] == "evidence rule not met"
                      and any("needs upside +%d%% or more" % floor in lab for lab in c["labels"]))
    monkeypatch.setenv("TFB_PLAN_EVIDENCE", "on")
    floor = 15
    at15 = plan(src=SRC_EV, cal=CAL_EV)                                         # 15 %, the code's default
    assert len(syms(at15)) == 3 and syms(at15)[:2] == ["ITRN.US", "NMM.US"] and short(at15) == ["ZTO.US"]
    monkeypatch.setenv("TFB_PLAN_EV_UPSIDE_MIN", "30")
    floor = 30
    at30 = plan(src=SRC_EV, cal=CAL_EV)
    assert syms(at30) == ["ITRN.US"]                                            # +44 %: the one name at 30 % or more
    assert len(short(at30)) == 3 and {"ZTO.US", "NMM.US"} <= set(short(at30))   # +6 %, +28 % and +27 % wait


# ----------------------------------------------------------------------------- H5
def test_h5_run_workflow_and_pins():
    src = (ROOT / "scripts/daily_plan.py").read_text(encoding="utf-8")
    assert 'mps = sector_day_cap(num(panel_value(board, "T10: Max Per Sector")), k.get("sector_day_max", 0))' in src
    assert "_out(rules_line(k, mps))" in src                                    # each cut states its limits
    assert dp.rules_line({"ev_mode": "on", "ev_upside_min": 30.0, "sector_held_max": 2}, 1) == (
        "rules in force: evidence rule on (analyst upside 30% or more) | one sector: 1 a day, 2 with holdings")
    assert dp.rules_line({}, 2).endswith("| one sector: 2 a day, no limit with holdings")
    raw = (ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8")
    env = [s for s in yaml.safe_load(raw)["jobs"]["daily_plan"]["steps"] if "daily_plan.py" in str(s.get("run", ""))][0]["env"]
    assert env["TFB_PLAN_SECTOR_DAY_MAX"] == "${{ vars.TFB_PLAN_SECTOR_DAY_MAX || '1' }}"
    assert env["TFB_PLAN_SECTOR_HELD_MAX"] == "${{ vars.TFB_PLAN_SECTOR_HELD_MAX || '2' }}"
    assert env["TFB_PLAN_EV_UPSIDE_MIN"] == "${{ vars.TFB_PLAN_EV_UPSIDE_MIN || '30' }}"
    assert "# VERSION 1.27.0 (2026-12-07)" in raw or "# VERSION 1.28.0 (2026-12-07)" in raw   # 1.28.0: daily_plan 1.31.0
    assert dp.__version__ in ("1.30.0", "1.31.0", "1.32.0", "1.33.0", "1.34.0", "1.35.0", "1.35.1", "1.35.2", "1.36.0", "1.36.1", "1.37.0", "1.38.0", "1.39.0", "1.40.0", "1.40.1", "1.40.2", "1.40.3", "1.40.4") and "1.30.0 (2026-12-07): ONE NAME A SECTOR A DAY" in (dp.__doc__ or "")
    assert '("daily_plan", "%s", "daily plan")' % dp.__version__ in (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert "tests/test_daily_plan_v1300_sector_day.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
