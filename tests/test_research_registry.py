"""The research registry, frozen 16 Dec 2026 - the rules and the gate, fixed before any return was computed.

G1  the file is pinned: a change to it is a change to this test, on purpose
G2  thirteen rules; one route each; seven Return, five Protection, one control that cannot pass
G3  every rule is one definition with a known comparator and two neighbours
G4  the calendar: 263 months, 132 and 131, 21 full years
G5  the gate's numbers as reviewed: 2.7 and 0.05; 1.00 point, 60%, 4 of 5; costs 0.30% and 0.60%
G6  exits: three scenarios and the adverse comparison, no exemption by price, and a pass that depends on them is inconclusive
G7  the joint test: seven columns, HAC with 4 lags, 49,999 draws, the seed
G8  every fund a rule uses is collected by the research history
G9  nothing can rescue a failed rule; the forward check has no return test
"""
import hashlib
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PATH = ROOT / "config" / "research_registry_v1.json"
RAW = PATH.read_bytes()
REG = json.loads(RAW.decode("utf-8"))
TEXT = RAW.decode("utf-8")


def test_g1_the_file_is_pinned():
    assert REG["version"] == "1.0.0" and REG["frozen_on"] == "2026-12-16"
    assert hashlib.sha256(RAW).hexdigest() == "94eb2e94e0b8ea2d4f7905f01dad344143bf903a544f1a6578b78c214a041d4a"
    assert "new version of this file with a new hash" in REG["change_rule"]
    assert "No rule can change its route" in REG["change_rule"] and "the failures included" in REG["change_rule"]


def test_g2_thirteen_rules_one_route_each():
    rules = REG["rules"]
    assert sorted(rules) == ["A1", "A2", "A3", "A4", "A5", "A6", "B1", "B2", "B3", "B4", "B5", "B6", "B7"]
    by_route = {}
    for key, rule in rules.items():
        by_route.setdefault(rule["route"], []).append(key)
    assert by_route == {"protection": ["A1", "A3", "A5", "A6", "B4"],
                        "return": ["A2", "A4", "B1", "B2", "B3", "B5", "B6"], "control": ["B7"]}
    assert REG["routes"] == by_route
    assert "cannot pass" in rules["B7"]["definition"]
    assert set(REG["gate"]) == {"return", "protection", "vetoes", "verdicts"}      # no gate for a control


def test_g3_one_definition_a_comparator_and_two_neighbours():
    for key, rule in REG["rules"].items():
        assert isinstance(rule["definition"], str) and len(rule["definition"]) > 30, key
        assert rule["comparator"] in REG["comparators"], key
        assert rule.get("reported_against", rule["comparator"]) in REG["comparators"], key
        (setting, values), = rule["neighbours"].items()
        assert len(values) == 2 and values[0] < values[1], key
        if rule["route"] == "protection":
            assert rule["comparator"] == "SPY", key                                # the policy thresholds are against SPY
        if rule["route"] in ("return", "control"):
            assert rule["comparator"] in ("EW_SECTORS", "EW_UNIVERSE"), key
    assert [REG["rules"][k]["neighbours"] for k in ("A1", "A2", "A5", "B1")] == [
        {"months": [8, 12]}, {"held": [2, 4]}, {"target": [0.10, 0.14]}, {"names": [20, 40]}]
    assert "min(1, 0.12 / s)" in REG["rules"]["A5"]["definition"]
    assert "last 10 formation dates" in REG["rules"]["A1"]["definition"]
    assert "at least 5 earlier observations" in REG["rules"]["A4"]["definition"]
    assert "compounded bill proxy" in REG["rules"]["A3"]["definition"]
    assert "P(d-21) / P(d-252) - 1" in REG["rules"]["B1"]["definition"]
    assert "(down days - up days) / valid days" in REG["rules"]["B6"]["definition"]


def test_g4_the_calendar():
    cal = REG["calendar"]
    assert cal["months"] == {"first": "2005-01", "last": "2026-11", "count": 263}
    months = (2026 - 2005) * 12 + 11
    assert months == 263 and cal["halves"]["first"][2] + cal["halves"]["second"][2] == 263
    assert cal["halves"] == {"first": ["2005-01", "2015-12", 132], "second": ["2016-01", "2026-11", 131]}
    assert cal["full_years"]["count"] == cal["full_years"]["last"] - cal["full_years"]["first"] + 1 == 21
    assert "December 2004" in cal["formation"] and "first session after the formation date" in cal["trade"]


def test_g5_the_gates_numbers():
    gate = REG["gate"]
    assert "t of 2.7 or more and adjusted p of 0.05 or less" in gate["return"]["statistic"]
    assert "each half" in gate["return"]["halves"] and "SPY" in gate["return"]["spy"]
    assert "less 1.00 percentage point" in gate["protection"]["growth"]
    assert "daily closing wealth" in gate["protection"]["drawdown"] and "60% of SPY's" in gate["protection"]["drawdown"]
    assert "at least 4 of its 5 lowest" in gate["protection"]["worst_years"] and "strictly higher" in gate["protection"]["worst_years"]
    assert "policy thresholds, not statistical tests" in gate["protection"]["note"]
    assert REG["costs"]["base_per_side"] == 0.0030 and REG["costs"]["stress_per_side"] == 0.0060
    assert "notional traded" in REG["costs"]["basis"]
    assert "yield / 1200" in REG["cash"]["monthly_return"] and "4-week" in REG["cash"]["series"]
    assert REG["track_b"]["book"]["names"] == 30 and "1500 highest" in " ".join(REG["track_b"]["eligible_at_formation"])


def test_g6_exits():
    ex = REG["exits"]
    assert sorted(ex["scenarios"]) == ["ADVERSE", "D0", "D1", "D2"]
    assert "Base case" in ex["scenarios"]["D1"] and "less 30%" in ex["scenarios"]["D1"] and "less 55% for NASDAQ" in ex["scenarios"]["D1"]
    assert "whatever the name's last price" in ex["scenarios"]["D2"]
    assert "can only withhold a pass" in ex["scenarios"]["ADVERSE"] and "never reported as a return" in ex["scenarios"]["ADVERSE"]
    exits_text = json.dumps(ex)
    for banned in ("deal-like", "deal like", "126", "90%", "near its high", "unless"):  # no exemption by price
        if banned == "unless":
            assert "unless" not in json.dumps(ex["scenarios"]), banned
        else:
            assert banned not in exits_text and (banned == "126" or banned not in TEXT), banned
    assert "No exit is resolved at the freeze" in ex["at_freeze"] and "primary document" in ex["resolved"]
    assert "same outcome in every book" in ex["one_record"] and "The end of the data is not an exit" in ex["what_is_an_exit"]
    v = REG["gate"]["verdicts"]
    assert set(v) == {"pass", "inconclusive", "fail"}
    assert "same under every exit scenario and the adverse comparison" in v["pass"]
    assert "Qualification is withheld" in v["inconclusive"] and "A failed base case stays failed" in v["fail"]


def test_g7_the_joint_test():
    st = REG["statistics"]
    assert "seven Return rules" in st["columns"] and "4 monthly lags" in st["t"] and "One-sided" in st["t"]
    b = st["bootstrap"]
    assert (b["draws"], b["seed"], b["generator"]) == (49999, 20261216, "PCG64")
    assert "mean 6 months" in b["block"] and "same blocks of calendar months" in b["method"] and "centred" in b["method"]
    assert b["adjusted_p"].endswith("/ 50000") and b["draws"] + 1 == 50000
    assert "A family-wide result cannot qualify a single rule" in st["decision"]
    assert len(REG["routes"]["return"]) == 7


def test_g8_every_fund_a_rule_uses_is_collected():
    funds = json.loads((ROOT / "config" / "research_history_v1.json").read_text(encoding="utf-8"))["funds"]["symbols"]
    collected = {code for group in funds.values() for code in group}
    assert len(REG["track_a"]["sector_funds"]) == 11 and set(REG["track_a"]["sector_funds"]) == set(funds["us_sectors"])
    assert REG["track_a"]["asset_funds"] == ["SPY", "EFA", "EEM", "IEF", "TLT", "LQD", "GLD", "DBC", "VNQ"]
    assert set(REG["track_a"]["sector_funds"]) | set(REG["track_a"]["asset_funds"]) <= collected
    assert "tiers 1 and 2" in REG["track_b"]["names"]


def test_g9_nothing_rescues_a_failed_rule_and_the_forward_check_has_no_return_test():
    assert "can rescue a rule that failed its base case" in REG["gate"]["vetoes"]["rule"]
    fc = REG["forward_check"]
    assert "No return hurdle" in fc["not"] and "no automatic restart of purchases" in fc["not"]
    assert "eight weeks" in fc["length"] and "two completed" in fc["length"]
    assert "kept apart" in fc["january_test"]
    assert "A pass buys nothing" in REG["purpose"] and "owner's decision" in REG["purpose"]
    assert len(REG["before_the_run"]) == 5 and "None changes a rule" in REG["before_the_run"][-1]
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "tests/test_research_registry.py" in ci
    assert not re.search(r"\b(return|returns) (was|were) (measured|computed) (on|in)\b", TEXT)
