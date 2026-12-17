"""The research registry, frozen 16 Dec 2026, amended to 1.0.1 and 1.0.2 the same day and to 1.0.3 on 17 Dec - the
rules and the gate, fixed before any return was computed.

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
G12 version 1.0.2: the base case decides first, and an alternative can only withhold a pass
G13 version 1.0.2: a provisional exit is a mark, not cash; a trade with no price is not filled
G14 version 1.0.2 froze those conventions and nothing else: every other part is as in 1.0.1
G15 version 1.0.3: a bar counts only with a close above zero and volume above zero; nothing else moved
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
    assert REG["version"] == "1.0.3" and REG["frozen_on"] == "2026-12-16" and REG["amended_on"] == "2026-12-17"
    assert hashlib.sha256(RAW).hexdigest() == "6060fecc3d52a12abe944374892151e8c1ff875cef88eeff2ce8fb9ebb74d2b5"
    amend, second, third = REG["amendments"]                                       # one record a version, in order
    assert amend["version"] == "1.0.1" and amend["before_the_first_return"] is True and len(amend["changed"]) == 6
    assert amend["replaces_sha256"] == "94eb2e94e0b8ea2d4f7905f01dad344143bf903a544f1a6578b78c214a041d4a"   # 1.0.0
    assert second["version"] == "1.0.2" and second["before_the_first_return"] is True and len(second["changed"]) == 5
    assert second["replaces_sha256"] == "2929a70ce8ebcc5581c98e899ab5c8728dbf85f6ce0c3cc6e4d48945d1d218a6"  # 1.0.1
    assert third["version"] == "1.0.3" and third["before_the_first_return"] is True and len(third["changed"]) == 5
    assert third["replaces_sha256"] == "a94b0c2cdfd5af6ad50f69d1228bd88e29087b2c11f0643eb5789d619858d5d2"   # 1.0.2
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
    assert set(REG["gate"]) == {"return", "protection", "vetoes", "verdicts", "alternatives"}   # no gate for a control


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
    assert "has not been paid, and a provisional mark, cannot finance a purchase" in ex["proceeds"]
    assert "earns nothing" in ex["proceeds"] and "only when it is received" in ex["proceeds"]
    assert "No exit is resolved at the freeze" in ex["at_freeze"] and "same outcome in every book" in ex["one_record"]
    v = REG["gate"]["verdicts"]
    assert set(v) == {"base_case", "precedence", "pass", "inconclusive", "fail", "by_universe"}
    assert "D1" in v["base_case"] and "WIDE" in v["base_case"]
    assert "no veto applies" in v["pass"] and "every alternative meets those conditions too" in v["pass"]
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
    assert "The base case is WIDE" in uni["rule"] and "it can only withhold a pass" in uni["rule"]
    assert "suffix is not evidence" in uni["why_two"] and "No such source is used at this version" in uni["listing_dates"]
    assert "stays in its book through a later change of venue" in uni["holdings"]
    assert "F or Y" not in json.dumps(REG["track_b"])                              # the suffix rule of 1.0.0 is gone
    assert "in the same universe as the rule" in REG["comparators"]["EW_UNIVERSE"]
    # the registry needs both tiers; a collector that reads one of them cannot feed it
    history = json.loads((ROOT / "config" / "research_history_v1.json").read_text(encoding="utf-8"))
    assert history["stocks"]["read_tiers"] == [1, 2]
    # a finished fetch is not a usable history: the coverage is counted before any return is measured
    first = REG["before_the_run"][0]
    assert "tiers 1 and 2" in first and "before any return is measured" in first
    assert "A finished fetch is not a usable history" in first and "by tier and by listed or delisted" in first
    assert "duplicate identities" in first and "reused codes" in first and "published with the first report" in first
    assert "cannot enter a book or a comparator" in REG["limits"][-1]


def test_g12_the_base_case_decides_first_and_an_alternative_can_only_withhold():
    v = REG["gate"]["verdicts"]
    assert v["by_universe"] == {"WIDE pass, MAIN pass": "pass", "WIDE pass, MAIN fail": "inconclusive",
                                "WIDE fail, MAIN pass": "fail", "WIDE fail, MAIN fail": "fail"}
    assert "The base case decides first" in v["precedence"] and "fails, whatever an alternative shows" in v["precedence"]
    assert "can only withhold a pass" in v["precedence"] and "A failed base case stays failed" in v["fail"]
    # 1.0.1 had two sentences that disagreed: one made every difference between the universes inconclusive
    assert "Where the two differ" not in TEXT and "passes only if it passes in both" not in TEXT
    uni = REG["track_b"]["universes"]["rule"]
    assert "One that fails in WIDE fails, whatever MAIN shows" in uni
    assert "passes in WIDE and not in MAIN is inconclusive" in uni and "B4 is assessed against SPY in both universes" in uni
    alt = REG["gate"]["alternatives"]
    assert set(alt) == {"list", "return_rules", "b4", "vetoes", "effect"}
    assert "WIDE under D0, under D2 and under the adverse comparison" in alt["list"]
    assert "MAIN under D0, D1, D2 and the adverse comparison" in alt["list"] and "A fund rule" in alt["list"]
    assert "All seven columns are recomputed" in alt["return_rules"]
    assert "the same generator, the same seed and the same sequence of blocks" in alt["return_rules"]
    assert "against SPY in both universes" in alt["b4"] and "in the base case" in alt["vetoes"]
    assert "can only withhold qualification" in alt["effect"] and "never turns a fail into a pass" in alt["effect"]
    assert REG["rules"]["B4"]["comparator"] == "SPY"


def test_g13_a_provisional_exit_is_a_mark_and_a_trade_with_no_price_is_not_filled():
    ex = REG["exits"]
    life = ex["lifecycle"]
    assert list(life) == ["sessions_1_to_9", "tenth_session", "trading_resumes", "corporate_action", "final", "why_63",
                          "end_of_data"]
    assert "it is provisional" in ex["what_is_an_exit"] and "the scenario's value is assigned" not in ex["what_is_an_exit"]
    assert "No trading" in life["sessions_1_to_9"]
    assert "not cash" in life["tenth_session"] and "cannot finance a purchase" in life["tenth_session"]
    assert "Nothing earlier is restated and nothing is counted twice" in life["trading_resumes"]
    assert "in place of the mark" in life["trading_resumes"]
    assert "documented terms on their effective dates" in life["corporate_action"]
    assert "63 consecutive sessions" in life["final"] and "a later bar restores nothing" in life["final"]
    assert "reported as one" in life["why_63"] and "stays at its mark" in life["end_of_data"]
    assert "restored, resolved by a document, became final" in ex["report"]
    run = REG["execution"]
    assert list(run) == ["executable_price", "no_fill", "unfilled_purchase", "no_replacement", "locked", "targets", "who",
                         "report"]
    assert "close above zero and volume above zero" in run["executable_price"]
    assert "is not filled and pays no cost" in run["no_fill"] and "next scheduled trade" in run["no_fill"]
    assert "stays in bills" in run["unfilled_purchase"]
    assert "No name is replaced and nothing is ranked again" in run["no_replacement"]
    assert "cannot finance a purchase" in run["locked"] and "a provisional exit" in run["locked"]
    assert "total wealth at the trade close less locked holdings" in run["targets"]
    assert "every comparator that trades" in run["who"]
    # the eligibility rule and the fill use one test of a traded session
    assert any("volume above zero" in line for line in REG["track_b"]["eligible_at_formation"])


def test_g14_version_1_0_2_froze_those_conventions_and_nothing_else():
    """Digests of these parts, taken from 1.0.1 as merged in f92ae11b. With G10 they hold every rule, threshold,
    valuation, comparator and veto where the reviews left them."""
    track_b = {k: v for k, v in REG["track_b"].items() if k != "universes"}
    universes = {k: v for k, v in REG["track_b"]["universes"].items() if k != "rule"}
    same = {
        "exits.scenarios": (REG["exits"]["scenarios"], "3a270ca3f5c13842d22ace00960805f773d388334108e9eafd791f69b49c6ad8"),
        "exits.resolved": (REG["exits"]["resolved"], "6ab112f29a4dd53fe2385e5ff70649a2bfec2ac0c86a69d06c56c782a1c1034b"),
        "exits.not_an_exit": (REG["exits"]["not_an_exit"], "a9c4898217c54025ddc578d28fefed21c06fb0d3d456581bf1ef20470247f632"),
        "exits.one_record": (REG["exits"]["one_record"], "7c8be5e4af640e752fab17dc220bf90f13ea468d7fa70fa499e5f28e663dc155"),
        "exits.at_freeze": (REG["exits"]["at_freeze"], "21e556319ef15eaee93d65e920a2f973ddd62a72c072881372f3bc6a3e0ab168"),
        "comparators": (REG["comparators"], "5ab7e5577b3481148d7227f681ada01d7a1d975b3ffdea7222f1d522987a2212"),
        "gate.vetoes": (REG["gate"]["vetoes"], "de753549e3c921d7c0dcae7e6c9badadb5e396df4cdf4d7e7a6f3f2e9f8a9e96"),
        "gate.verdicts.base_case": (REG["gate"]["verdicts"]["base_case"],
                                    "e82ad25a495550fdf625eb9f34fe866b9acb877ef8d6091750304eca330a184a"),
        "costs": (REG["costs"], "becf6b45c3f0f844c7e5cd0cd9eb2ebbeddd206ae174d26b77367a58eb85ee0e"),
        "prices": (REG["prices"], "1008a2681422ac2587334787fe13a0eaaa9456034d2ddb1c6aee7ac6bdf09100"),
        "track_b.less_universes": (track_b, "bf3a40345c3e8da2214d9b1439cd9b1d9acdd41b2ec83a3944c7231f89472b72"),
        "universes.less_rule": (universes, "4a1ffaf7610e66f9ccb1f37ebaf997c7cef02f95b69c40ac1c46ace0d484c75a"),
        "purpose": (REG["purpose"], "dfcfda8aafaa94a2acd9417ef04c4af26756da3ba8cee7fa6beff996a0fce524"),
        "change_rule": (REG["change_rule"], "c74826ef0a4a15058dad916894fb55f0daa6b64ca5fec5e6238a63ed3eddf29e"),
    }
    moved = [name for name, (value, digest) in same.items() if _digest(value) != digest]
    assert moved == []
    assert "Every rule, route and threshold" in REG["amendments"][1]["unchanged"]
    assert REG["amendments"][1]["replaces_sha256"] == "2929a70ce8ebcc5581c98e899ab5c8728dbf85f6ce0c3cc6e4d48945d1d218a6"
    assert _digest(REG["amendments"][0]) == "b8c5caa6cd5e4b5f67d51714a94728ca722a8b9cc7577a233361f1b5687c5e77"   # the record of 1.0.1, word for word
    assert len(REG["before_the_run"]) == 5


def test_g15_a_bar_counts_only_with_a_close_and_volume_above_zero():
    """Version 1.0.3 (17 Dec 2026). The reconciliation found that the provider fills sessions without a trade with
    zero-volume bars; the independent review ruled that positive volume decides, whether or not the prices are equal."""
    obs = REG["observations"]
    assert list(obs) == ["valid", "table", "consequences", "safeguard", "rows", "report"]
    assert "a close above zero and volume above zero" in obs["valid"]
    assert "for eligibility at a formation date, for the missing-bar rule, for the exit clock or for execution" in obs["valid"]
    assert "every security, stock or fund" in obs["valid"] and "in MAIN and in WIDE alike" in obs["valid"]
    t = obs["table"]
    assert t["positive close, positive volume"] == {"formation_eligible": True, "resets_exit_clock": True, "executable": True}
    for zero in ("zero volume, open = high = low = close", "zero volume, with a range"):
        assert t[zero] == {"formation_eligible": False, "resets_exit_clock": False, "executable": False}
    assert t["volume missing or invalid"] == {"formation_eligible": False, "resets_exit_clock": "only after validation",
                                              "executable": False}
    c = " ".join(obs["consequences"])
    assert "towards the 253 bars" in c and "the dates on which SPY has a bar as stored" in c
    assert "counts as zero dollar volume" in c and "missing sessions 1 to 9" in c and "63-session finalisation is unchanged" in c
    assert "restores trading. A bar of zero volume does not" in c
    assert "never creates exit cash" in obs["safeguard"] and "stays locked" in obs["safeguard"]
    assert "deletes and rewrites none" in obs["rows"] and "in MAIN and in WIDE" in obs["report"]
    # the calendar, the executable price and the eligibility lines are word for word as before: the section defines
    # the word they use, it does not rewrite them
    assert REG["calendar"]["sessions"] == "The dates on which SPY has a bar."
    assert "close above zero and volume above zero" in REG["execution"]["executable_price"]
    third = REG["amendments"][2]
    assert "Every rule, route and threshold" in third["unchanged"] and "lifecycle" in third["unchanged"]
    assert "17 Dec 2026" in REG["status"] and "1.0.3" in REG["status"]
