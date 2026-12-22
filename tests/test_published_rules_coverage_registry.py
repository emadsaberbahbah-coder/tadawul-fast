"""config/research_published_rules_coverage_v1.json 1.0.0 and config/sic_sectors_v1.json 1.0.0 (study Y, stage 0): the two files
hold together, and name their parents as they are. No data, no network."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REG = json.loads((ROOT / "config" / "research_published_rules_coverage_v1.json").read_text(encoding="utf-8"))
SIC = json.loads((ROOT / "config" / "sic_sectors_v1.json").read_text(encoding="utf-8"))


def test_the_parents_are_the_files_as_they_are():
    p = REG["parents"]
    for name in ("registry", "membership", "sectors"):
        assert hashlib.sha256((ROOT / p[name]).read_bytes()).hexdigest() == p[name + "_sha256"]


def test_every_code_has_one_row_that_decides():
    rows = SIC["rows"]
    assert len({r[2] for r in rows}) == 11 and all(100 <= a <= b <= 8999 for a, b, _s in rows)
    decided = set()
    for a, b, _s in rows:                                                    # a row that an earlier one hides is a mistake
        assert set(range(a, b + 1)) - decided
        decided |= set(range(a, b + 1))
    sector = lambda c: next((s for a, b, s in rows if a <= c <= b), None)  # noqa: E731
    known = {1311: "Energy", 1531: "Consumer Discretionary", 2834: "Health Care", 2844: "Consumer Staples", 3533: "Energy", 3674: "Information Technology",
             3711: "Consumer Discretionary", 4813: "Communication Services", 4911: "Utilities", 4922: "Energy", 5331: "Consumer Staples", 6022: "Financials",
             6324: "Health Care", 6798: "Real Estate", 7372: "Information Technology", 8731: "Health Care", 8880: None, 9995: None}
    assert {c: sector(c) for c in known} == known


def test_every_rule_names_inputs_that_are_defined():
    items = REG["R6_facts"]["items"]
    beside = {"market_value", "37 month-end closes to the formation", "Y4's needs", "B1's closes"}
    rules = {k: v for k, v in REG["R7_rules"].items() if k.startswith("Y")}
    assert sorted(rules) == ["Y1", "Y2", "Y3", "Y4", "Y5", "Y6"]
    for rule in rules.values():
        assert rule["as_published"] and rule["source"]
        for need in rule["needs"]:
            assert need in beside or need.split(",")[0] in items, need
    assert "4900 to 4949" in " ".join(rules["Y1"]["excluded"]) and rules["Y5"]["excluded"] == []


def test_nothing_is_zero_because_a_line_is_not_there():
    """ChatGPT's ruling of 22 Dec 2026: borrowings may stand in the notes, so a missing line proves nothing."""
    facts = REG["R6_facts"]
    assert len(facts["zero_needs"]) == 3 and set(facts["zero_items"]) <= set(facts["items"])
    assert "proves nothing" in facts["states_mean"]["missing"] and "outside every gate" in facts["if_absence_were_zero"]
    assert not any("words" in v or "proven_zero" in v for v in facts["items"].values())


def test_a_match_looks_back_only_and_the_gates_use_proven_names():
    who = REG["R4_identity"]
    assert who["gates_use"] == "proven only" and "Nothing filed later touches an earlier match" in who["looks_back_only"]
    assert "never a second piece of evidence" in who["amended_forms"] and "never prove a class" in who["class_evidence"]
    assert "no evidence of a delisting" in REG["R8_gates"]["groups"]["form_15"]
    assert REG["R9_validation"]["per_era"] * len(REG["R9_validation"]["eras"]) == REG["R9_validation"]["facts"] == 200
