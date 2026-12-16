"""The research registry, frozen 16 Dec 2026 and amended to 1.0.1 the same day - the rules and the gate, fixed
before any return was computed.

G1  the file is pinned: a change to it is a change to this test, on purpose
G2  thirteen rules; one route each; seven Return, five Protection, one control that cannot pass
G3  every rule is one definition with a known comparator and two neighbours
G4  the calendar: 263 months, 132 and 131, 21 full years
G5  the gate's numbers as reviewed: 2.7 and 0.05; 1.00 point, 60%, 4 of 5; costs 0.30% and 0.60%
G6  exits: three scenarios and the adverse comparison, no exemption by price, and a pass that depends on them is inconclusive
G7  the joint test: seven columns, HAC with 4 lags, 49,999 draws, the seed
G8  every fund a rule uses is collected by the research history
G9  nothing can rescue a failed rule; the forward check has no return test
G10 version 1.0.1 changed five definitions and nothing else: every rule, route, threshold and setting is as in 1.0.0
G11 two universes for a stock rule, and the collector reads both tiers of the names list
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
    assert REG["version"] == "1.0.1" and REG["frozen_on"] == "2026-12-16" and REG["amended_on"] == "2026-12-16"
    assert hashlib.sha256(RAW).hexdigest() == "2929a70ce8ebcc5581c98e899ab5c8728dbf85f6ce0c3cc6e4d48945d1d218a6"
    (amend,) = REG["amendments"]
    assert amend["version"] == "1.0.1" and amend["before_the_first_return"] is True and len(amend["changed"]) == 6
    assert amend["replaces_sha256"] == "94eb2e94e0b8ea2d4f7905f01dad344143bf903a544f1a6578b78c214a041d4a"   # 1.0.0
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
    assert "last verified primary exchange" in ex["scenarios"]["D1"] and "flagged" in ex["scenarios"]["D1"]
    assert "whatever the name's last price" in ex["scenarios"]["D2"]
    assert "can only withhold a pass" in ex["scenarios"]["ADVERSE"] and "never reported as a return" in ex["scenarios"]["ADVERSE"]
    exits_text = json.dumps(ex)
    for banned in ("deal-like", "deal like", "126", "90%", "near its high"):         # no exemption by price
        assert banned not in exits_text and (banned == "126" or banned not in TEXT), banned
    assert "unless" not in json.dumps(ex["scenarios"])
    # an exit is not backdated: it is recognised on the tenth missing session, and nothing trades before that
    assert "recognised on the tenth missing session, never earlier" in ex["what_is_an_exit"]
    assert "cannot be traded" in ex["what_is_an_exit"] and "cannot create an earlier chance to trade" in ex["what_is_an_exit"]
    assert "remains unresolved" in ex["what_is_an_exit"] and "date of that last bar" not in exits_text
    # two codes are one security on identity, never on prices alone
    assert "verified ISIN match" in ex["not_an_exit"] and "official corporate-action notice" in ex["not_an_exit"]
    assert "never merge two histories without that confirmation" in ex["not_an_exit"]
    res = ex["resolved"]
    assert set(res) == {"requirement", "cash_acquisition", "share_exchange", "mixed_acquisition", "bankruptcy",
                        "unconfirmed", "successor_shares"}
    assert "primary document" in res["requirement"] and "actual contractual cash" in res["cash_acquisition"]
    assert "actual exchange ratio times the value of the successor share" in res["share_exchange"]
    assert "does not establish" in res["bankruptcy"] and "Marked daily" in res["successor_shares"]
    assert "last valid close" not in json.dumps(res)                               # a share exchange is not the last close
    assert "has not been paid cannot finance a purchase" in ex["proceeds"] and "earns nothing" in ex["proceeds"]
    assert "No exit is resolved at the freeze" in ex["at_freeze"] and "same outcome in every book" in ex["one_record"]
    v = REG["gate"]["verdicts"]
    assert set(v) == {"base_case", "pass", "inconclusive", "fail"}
    assert "D1" in v["base_case"] and "WIDE" in v["base_case"]
    assert "same under every exit scenario and the adverse comparison" in v["pass"] and "in both universes" in v["pass"]
    assert "Qualification is withheld" in v["inconclusive"] and "on which universe is used" in v["inconclusive"]
    assert "A failed base case stays failed" in v["fail"]
    vetoes = REG["gate"]["vetoes"]
    assert "maximum peak-to-trough drawdown, measured on daily net closing wealth, is strictly smaller than SPY's" in vetoes["neighbours"]
    assert "largest daily fall" not in vetoes["neighbours"]
    assert "notional actually traded" in vetoes["cost_stress"] and "No significance test is repeated" in vetoes["cost_stress"]
    assert "dividends reinvested" in REG["comparators"]["SPY"] and "common first trade close" in REG["comparators"]["SPY"]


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
    assert "tiers 1 and 2" in REG["track_b"]["names"] and "collected in full" in REG["track_b"]["names"]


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


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")).hexdigest()


def test_g10_version_1_0_1_changed_five_definitions_and_nothing_else():
    """Digests of these parts, taken from 1.0.0 as merged in 2cbfd3d8. A rule, a route, a threshold, the calendar,
    the statistics, the cash series, the cost rates or the forward check cannot move without this test moving."""
    same = {
        "rules": (REG["rules"], "7cb764c3697a32090caf5c88fc4bc110406185f68dde553d9d63d3642020c1ec"),
        "routes": (REG["routes"], "e16c66cabac32295df76ee02475447b263fd4e00d33260dd68bdcab1eb507ece"),
        "calendar": (REG["calendar"], "1fcedd0d954e8cee34764bb59917ad4ee61b5988d7a5ffcc385934995c96a3fd"),
        "statistics": (REG["statistics"], "12f6f5020e73866c05a2f11431f2cf5c17700b46804735ff97f8a95693eb4633"),
        "gate.return": (REG["gate"]["return"], "2cbe1398d41cc667799cc1cb38c57c62fd49e228806d87074ea63262be526249"),
        "gate.protection": (REG["gate"]["protection"], "c47753775611df70f1efd901428451fcb2f5d4c66be00235ad61a78ce73bdd2a"),
        "forward_check": (REG["forward_check"], "674435f578a2040117050e6a9f019fb50a3d7b2d21baa3d18b1756d9d998e97e"),
        "costs.rates": ([REG["costs"]["base_per_side"], REG["costs"]["stress_per_side"]],
                        "5d069ab8a113edad89aa85deb83ee3b4677846d80b35744ed4c43c9230916ea0"),
        "cash": (REG["cash"], "5b3afa526c4ccc7eed717cf7b9dfff2bcc1dcb6e9fe85ef74602c4c44672ad5a"),
        "track_a": (REG["track_a"], "ec9c549fd3ef8ccc678f42178a76e89405bf46bc46dacf3ada30316ab2e4dea7"),
        "track_b.eligible": (REG["track_b"]["eligible_at_formation"],
                             "dfd1cb75b56f67b6b718135c48b616b8c6f9dd9b1f62dee719a42fdaf6b13aa3"),
        "track_b.book": (REG["track_b"]["book"], "46c07e7e61cae248b7ff2944e1e68baf950865714a77dd7fabebbfdca36a55fe"),
        "D0": (REG["exits"]["scenarios"]["D0"], "046ee54967c54d6cc5e0c1222e3e9b2143d57389e0161c771ad48ac4eea424c6"),
        "D2": (REG["exits"]["scenarios"]["D2"], "222d1bd553510f2b40126fb6b4462056fcc5bf4893ee584255d1b2d96cc5b2cb"),
        "ADVERSE": (REG["exits"]["scenarios"]["ADVERSE"], "dd88b308dfe8c93c9a7556d1ad9c0455cd9c85ce9d58be40515b5e610d465686"),
    }
    moved = [name for name, (value, digest) in same.items() if _digest(value) != digest]
    assert moved == []
    assert "Every rule, route and threshold" in REG["amendments"][0]["unchanged"]


def test_g11_two_universes_and_the_collector_reads_both_tiers():
    uni = REG["track_b"]["universes"]
    assert set(uni) == {"MAIN", "WIDE", "why_two", "listing_dates", "rule", "holdings"}
    assert "Tier 1" in uni["MAIN"] and "Tiers 1 and 2" in uni["WIDE"]
    assert "passes only if it passes in both" in uni["rule"] and "exploratory" in uni["rule"] and "The base case is WIDE" in uni["rule"]
    assert "suffix is not evidence" in uni["why_two"] and "No such source is used at this version" in uni["listing_dates"]
    assert "stays in its book through a later change of venue" in uni["holdings"]
    assert "F or Y" not in json.dumps(REG["track_b"])                              # the suffix rule of 1.0.0 is gone
    assert "in the same universe as the rule" in REG["comparators"]["EW_UNIVERSE"]
    # the registry needs both tiers; a collector that reads one of them cannot feed it
    history = json.loads((ROOT / "config" / "research_history_v1.json").read_text(encoding="utf-8"))
    assert history["stocks"]["read_tiers"] == [1, 2]
    assert "tiers 1 and 2" in REG["before_the_run"][0] and "every name on the list has a finished fetch" in REG["before_the_run"][0]
