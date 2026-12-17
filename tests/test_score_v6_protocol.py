"""The score v6 shadow protocol 1.0.2, frozen 17 Dec 2026 - the rules of a paper comparison, fixed before its first formation.

S1  the file is pinned: a change to it is a change to this test, on purpose
S2  four families at 25% each, the reviewed inputs, and nothing a target, a forecast or the v5 score can reach
S3  the universe: 5 USD, 2 billion USD, no v5 label, no target, no distance from the high; trusts and vehicles left out
S4  peers: 20 names or the input is unavailable; banks rank among banks only
S5  the books: 30 equal slots, six a sector and three an industry, which is the 20% and the 10%
S6  the calendar: twelve windows of 20 sessions rebuilt from the 2027 holiday list; 240 returns on 241 closes
S7  costs: the fee formula and its worked figures; the pool index pays no minimum commission
S8  the test: 240 differences, 49,999 draws, PCG64 with the seed, blocks of 20 and 40, the 47,500th value
S9  one decision at session 240: the base case decides first, everything else can only withhold; 1,000 issuers or inconclusive
S10 the three checks that come before any outcome is read
S11 the registry it leans on is the frozen one, and the baseline is the unrepaired 5.12.0 score
S12 v1.0.1: the amendment names the file it replaces, and twenty sections are 1.0.0's to the byte
S13 v1.0.1: the revision rules are written here; the January protocol is their source, not their keeper
S14 v1.0.1: issuer identity, the undefined margin, the peer count, the capture day, the warning line, the fee reserve
S15 v1.0.2: registry 1.0.3 pinned by its bytes; prices are valid observations; nothing else moved
"""
import hashlib
import json
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PATH = ROOT / "config" / "score_v6_shadow_protocol_v1.json"
RAW = PATH.read_bytes()
P = json.loads(RAW.decode("utf-8"))
TEXT = RAW.decode("utf-8")


def test_s1_the_file_is_pinned():
    assert P["version"] == "1.0.2" and P["frozen_on"] == "2026-12-17"
    assert hashlib.sha256(RAW).hexdigest() == "30846f37fa845d45f857595b4be0201cce0104236d3b269a0ee9b2d9fb398221"
    assert "before the first formation" in P["status"] and "SHA-256 of this file goes into every result" in P["status"]
    assert "new version of this file with a new hash" in P["change_rule"] and "the failures included" in P["change_rule"]
    assert "cannot restart purchases" in P["purpose"] and "no page, pick or order reads it" in P["purpose"]
    assert all(ord(c) < 128 for c in TEXT)


def test_s2_four_families_equal_weights_and_no_target():
    fam = P["score"]["families"]
    assert sorted(fam) == ["quality", "revisions", "trend", "value"]
    assert [fam[k]["weight"] for k in sorted(fam)] == [0.25, 0.25, 0.25, 0.25]
    assert {k: fam[k]["ranked"] for k in fam} == {"trend": "broad", "revisions": "broad", "quality": "peer", "value": "peer"}
    assert sorted(fam["trend"]["inputs"]) == ["T1", "T2"] and "B1" in fam["trend"]["inputs"]["T1"] and "B3" in fam["trend"]["inputs"]["T2"]
    assert "P(d-21) / P(d-252) - 1" in fam["trend"]["inputs"]["T1"] and "252 sessions ending at d" in fam["trend"]["inputs"]["T2"]
    assert sorted(fam["quality"]["ordinary_companies"]) == ["Q1", "Q2"] and sorted(fam["quality"]["banks"]) == ["Q1", "Q2"]
    assert "Return on assets" in fam["quality"]["ordinary_companies"]["Q1"] and "Operating margin" in fam["quality"]["ordinary_companies"]["Q2"]
    assert "book equity is positive" in fam["quality"]["banks"]["Q2"]
    assert "field completeness" in fam["quality"]["never_used"] and "a data-quality label" in fam["quality"]["never_used"]
    assert list(fam["revisions"]["inputs"]) == ["R1"] and "90 days earlier" in fam["revisions"]["inputs"]["R1"]
    assert fam["trend"]["sessions"].startswith("T1 needs 253 session dates through d, T2 needs 252 (d-251 through d).")
    assert sorted(fam["value"]["inputs"]) == ["V1", "V2"] and "a loss stays a loss" in fam["value"]["inputs"]["V1"]
    assert "(average ascending rank - 0.5) / peer count" in P["score"]["percentile"]
    bad = " ".join(P["score"]["forbidden_inputs"])
    for word in ("analyst target price", "forecast return", "v5 overall score", "v5 recommendation", "news sentiment"):
        assert word in bad
    declared = json.dumps({k: {i: v for i, v in fam[k].items() if i in ("inputs", "ordinary_companies", "banks")} for k in fam}).lower()
    assert "target" not in declared and "forecast" not in declared and "upside" not in declared   # no declared input can read one
    assert "is not scored" in P["score"]["missing"] and "A genuine negative value is a value, not a gap" in P["score"]["missing"]


def test_s3_the_universe_owes_nothing_to_the_live_label():
    u = P["universe"]
    assert u["price_min_usd"] == 5.0 and u["market_value_min_usd"] == 2_000_000_000 and u["security_type"] == "Common Stock"
    assert u["currency"] == "USD" and u["issuer_country"] == "United States"
    assert set(u["never_used"]) == {"the v5 label or rating", "any analyst target", "the distance from the 52-week high", "any forecast"}
    ex = u["excluded_industries"]
    assert len(ex["reit_at_freeze"]) == 9 and all(n.startswith("REIT - ") for n in ex["reit_at_freeze"]) and "begins with 'REIT - '" in ex["reit_rule"]
    assert ex["other"] == ["Asset Management", "Shell Companies"]
    assert "highest median dollar volume over the last 63 sessions" in u["one_issuer_once"]


def test_s4_peers_twenty_names_and_banks_apart():
    pe = P["peers"]
    assert pe["min_names"] == 20 and pe["banks"]["industries"] == ["Banks - Regional", "Banks - Diversified"]
    assert "never pooled with other companies" in pe["banks"]["rule"] and "banks left out" in pe["sector_group"]
    assert "otherwise the input is unavailable" in pe["accounting_inputs"] and "before any ranking" in pe["complete_first"]
    assert "not picked afterwards" in pe["broad_inputs"]


def test_s5_the_books():
    b = P["books"]
    caps = b["caps"]
    assert b["slots"] == 30 and caps == {"names_per_sector": 6, "names_per_industry": 3, "sector_weight_max": 0.20, "industry_weight_max": 0.10}
    assert abs(caps["names_per_sector"] / b["slots"] - caps["sector_weight_max"]) < 1e-12        # equal slots: the name caps are the capital caps
    assert abs(caps["names_per_industry"] / b["slots"] - caps["industry_weight_max"]) < 1e-12
    assert "then the higher market value; then the permanent identifier" in b["order"] and "stay in bills" in b["fill"]
    assert "carry both scores" in b["common_pool"] and "same caps" in b["v5_book"]


def test_s6_the_calendar_is_rebuilt_from_the_holiday_list():
    cal = P["calendar"]
    hol = {date.fromisoformat(x) for x in cal["holidays_2027"]}
    assert len(hol) == 10 and date(2027, 1, 1) in hol and date(2027, 6, 18) in hol and date(2027, 7, 5) in hol and date(2027, 11, 25) in hol
    d, sessions = date(2026, 12, 28), []
    while d <= date(2027, 12, 31):
        if d.weekday() < 5 and d not in hol:
            sessions.append(d)
        d += timedelta(days=1)
    first = sessions.index(date(2027, 1, 4))
    assert sessions[first - 1] == date(2026, 12, 31)
    w = cal["windows"]
    assert [x["window"] for x in w] == list(range(1, 13))
    for k, x in enumerate(w, start=1):
        assert x["formation_close"] == sessions[first + 20 * (k - 1) - 1].isoformat()
        assert x["trade_close"] == sessions[first + 20 * (k - 1)].isoformat()
        assert x["end_close"] == sessions[first + 20 * k].isoformat()
        assert x["daily_returns"] == [20 * (k - 1) + 1, 20 * k]
        if k > 1:
            assert x["trade_close"] == w[k - 2]["end_close"]                         # adjacent windows share one close
    assert (w[0]["formation_close"], w[0]["trade_close"], w[0]["end_close"]) == ("2026-12-31", "2027-01-04", "2027-02-02")
    assert w[1]["end_close"] == "2027-03-03" and w[-1]["end_close"] == "2027-12-16"
    assert cal["daily_returns"] == 240 == 20 * len(w) and cal["closing_observations"] == 241
    assert "close of the next scheduled session" in P["execution"]["trade"] and "no later fill" in P["execution"]["no_price"]
    assert "07:30 New York time on the trade day" in P["information"]["other_fields"] and "never dated back" in P["information"]["other_fields"]
    assert "enters at the open under its own protocol" in cal["january_test"]


def _order_cost(shares, dollars, c):
    return (1 + c["vat"]) * max(c["commission_min_usd"], c["commission_usd_per_share"] * shares) + c["friction_per_traded_dollar"] * dollars


def test_s7_costs_and_their_worked_figures():
    c, cap = P["costs"], P["capital"]
    assert c["per_filled_net_order_usd"] == "1.15 * max(1.99, 0.0199 * shares) + 0.003 * traded_dollars"
    assert (c["commission_usd_per_share"], c["commission_min_usd"], c["vat"], c["friction_per_traded_dollar"]) == (0.0199, 1.99, 0.15, 0.003)
    assert "doubled once" in c["stress"] and "No other registry charge" in c["friction_is"]
    assert cap["primary_usd"] == 25000 and cap["diagnostic_usd"] == 100000 and "cannot rescue a failure" in cap["rule"]
    slot = cap["primary_usd"] / P["books"]["slots"]
    one_way = _order_cost(10, slot, c) / slot                                         # a minimum-fee order on a full slot
    assert round(100 * one_way, 3) == 0.575 and round(200 * one_way, 3) == 1.149
    big = cap["diagnostic_usd"] / P["books"]["slots"]
    assert round(200 * _order_cost(10, big, c) / big, 3) == 0.737
    assert _order_cost(200, 5000.0, c) == 1.15 * 0.0199 * 200 + 15.0                  # above the minimum the share rate applies
    assert round(1000 * 1.15 * 1.99, 2) == 2288.50                                    # why the pool index cannot pay retail minimums
    idx = P["benchmarks"]["pool_index"]
    assert "no minimum commission" in idx and "0.003 a traded side" in idx and "0.006 at stress" in idx and "gross result is reported too" in idx
    assert "no trading fees" in P["benchmarks"]["spy"]


def test_s8_the_test():
    t, b = P["test"], P["test"]["bootstrap"]
    assert "240 daily net simple returns" in t["series"] and "25,000 USD, base costs and D1" in t["series"]
    assert (b["draws"], b["generator"], b["seed"], b["mean_block_lengths"]) == (49999, "PCG64", 20261217, [20, 40])
    assert "47,500th smallest of the 49,999" in b["lower_bound"] and round(0.95 * (b["draws"] + 1)) == 47500
    assert "probability 1/L" in b["sampling"] and "wrapping after the last" in b["sampling"] and "stay together" in b["sampling"]
    assert t["pass"] == "Both one-sided 95% lower bounds strictly above zero."
    assert P["exits"] == {"scenarios": ["D0", "D1", "D2", "ADVERSE"], "base": "D1", "definitions": "As research registry 1.0.3."}


def test_s9_one_decision_and_nothing_rescues_a_failure():
    v, ve, cp = P["verdicts"], P["vetoes"], P["checkpoints"]
    assert "decides first, and a failure there stands" in v["precedence"] and "can only withhold a pass" in v["precedence"]
    assert ve["can_only_withhold"] is True and "two percentage points" in ve["risk"]
    for name in ("matched v5 book", "SPY", "pool index", "incumbent"):
        assert name in ve["economic"]
    assert "at doubled costs" in ve["economic"]
    assert sorted(cp, key=lambda k: (not k.isdigit(), int(k) if k.isdigit() else 0)) == ["10", "40", "60", "120", "240", "rule"]
    assert cp["rule"].startswith("No early promotion") and cp["240"] == "The one decision."
    assert P["coverage"]["min_issuers"] == 1000 and "makes the whole trial inconclusive" in P["coverage"]["rule"]
    assert "never replaced or repeated" in P["coverage"]["failed_capture"] and "stays inconclusive" in v["inconclusive"]
    assert "cannot restart purchases by itself" in v["after_a_pass"] and P["diagnostics"]["never_decide"] is True


def test_s10_three_checks_before_any_outcome():
    a, b, c = P["before_any_outcome"]
    assert "never raises its score, its rank or its selection" in a
    assert "Changing only analyst targets leaves v6 eligibility, scores, order and position sizes unchanged" in b
    assert "identical point-in-time data" in c and "complete decision processes are compared apart" in c


def test_s11_what_it_leans_on_and_what_it_leaves():
    left = P["leaves_unchanged"]
    registry = (ROOT / "config" / "research_registry_v1.json").read_bytes()
    assert left["research_registry"] == {"version": "1.0.3", "sha256": hashlib.sha256(registry).hexdigest()}
    assert json.loads(registry.decode("utf-8"))["version"] == "1.0.3"
    assert "switched off by default" in left["live_scorer"] and "unrepaired 5.12.0" in left["live_scorer"]
    pin = P["baseline_v5"]["pin"]
    assert pin["scorer"] == "core/scoring.py 5.12.0" and pin["commit"].startswith("167307a7") and len(pin["commit"]) == 40
    assert pin["monthly_weights"] == {"valuation": 0.30, "momentum": 0.20, "quality": 0.20, "growth": 0.15, "opportunity": 0.15}
    assert abs(sum(pin["monthly_weights"].values()) - 1.0) < 1e-12
    assert "remains the comparator" in P["baseline_v5"]["if_production_changes"]
    assert "its own screens" in P["incumbent"] and "simulated orders" in P["incumbent"]


# 1.0.2 changed two of 1.0.0's sections, on purpose (S15): leaves_unchanged (the registry pin, 1.0.0 digest
# 182849715edb9201489d0feb884dc142b26718564cae749aa3eb5765b5533c90) and exits (its definitions, 1.0.0 digest
# e8ba72a5ffeef5b87a325588f6123f9d74c135319370c42d5cf217c444ba34ec). The other eighteen are 1.0.0's to the byte.
UNCHANGED_SINCE_1_0_0 = {
    "purpose": "758253d272871c0ac0a846431284d0940b63f0e8c7f79a8bc0846c1987da6892",
    "authority": "d49d69bcb0334222727b358b2f1769bd3db30304a05ddff726ba064429a3b5eb",
    "change_rule": "e88117e05698da30b25f3794d942a7c656011d5ab4938b92cbddbfbb81948604",
    "books": "981bdf45bc00f73a167b4f057f83ed4e8482665a9babaa08ba94599d8d9e1ed7",
    "baseline_v5": "4d883d100cfba9ca045a5eb6dbe94ef0977f026c72cd9a135cc52b4a822119a5",
    "incumbent": "75a8201ea5a63d67058cb3b116fd5e38c15846c7c5630e908da41b94b9026a77",
    "calendar": "af123cc6ecc125497577ddc1e06ac5f7765907bfded5d1c6f00267675c96122f",
    "cash": "182f43b22059069ad2928f759ffe5feaa9adfa2653842e1c93bdf11670e3ebc0",
    "costs": "528beb684c95a2257a820bd58e2a0b82425d497bb44890c92ab554e4e7e18258",
    "capital": "fed5638059a40ca2a9dfa4eee9351c23ae72614eb49244da623239edeff2829c",
    "benchmarks": "32ddae13cfc2a35d3aaaa51661267a6bed1d6e80b2a854d25dc9793650477551",
    "test": "bd3f183867a4ddccfae058b3b9a7be0e366d268ebd546e5704219053bc1448d1",
    "vetoes": "ea2aa74fe57babf10ad488e398b408e4624eb9deb8ed7850632b861b3d85c055",
    "verdicts": "baa8ea13ef6a0f90a58a1dd1a252238774a55e7abce8acf20006083ce6dc3b73",
    "checkpoints": "9a7298a60b787510291cfcfad42b4122015f29877f8b8cfe50ca9cc36da5e356",
    "before_any_outcome": "cc4dea5fb3bad991fe46d4f0f53c6bd429ac0ccff7f1db076aebf5f32b56924f",
    "diagnostics": "51018c8cf3e246fee744e1078fd21e6b96a32dda0311d6e03cd7b52738643e88",
    "limits": "1dc621e10bc615662dd4716ae9d7c28e8eb687097af105b17153c7cc2da68850"
}


def _canon(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("ascii")).hexdigest()


def test_s12_the_amendment_and_what_it_left_alone():
    a, _second = P["amendments"]
    assert (a["version"], a["date"]) == ("1.0.1", "2026-12-17")
    assert a["replaces_sha256"] == "661d1446ad92a0598785ca34df8ac7a1be8a2bec2228146848997ef9aed1c9db"
    assert "No formation was sealed" in a["before"] and "no returns" in a["before"] and len(a["changes"]) == 12
    assert "Amended to 1.0.1 the same day, still before the first formation" in P["status"]
    assert len(UNCHANGED_SINCE_1_0_0) == 18
    for section, pin in UNCHANGED_SINCE_1_0_0.items():
        assert _canon(P[section]) == pin, section                                    # the same bytes as 1.0.0
    for word in ("weights", "books and caps", "baseline", "calendar", "costs", "capital", "test", "vetoes", "verdicts", "checkpoints", "coverage floor"):
        assert word in a["unchanged"], word
    assert set(P) - set(UNCHANGED_SINCE_1_0_0) == {"protocol", "version", "frozen_on", "status", "amendments", "universe", "coverage",
                                                    "peers", "score", "information", "execution", "result_binding",
                                                    "leaves_unchanged", "exits"}
    assert P["coverage"]["min_issuers"] == 1000 and P["universe"]["market_value_min_usd"] == 2_000_000_000
    assert [P["score"]["families"][k]["weight"] for k in ("trend", "quality", "revisions", "value")] == [0.25] * 4


def test_s13_the_revision_rules_are_written_here():
    r = P["score"]["families"]["revisions"]["rules"]
    assert (r["period"], r["min_analysts"], r["split_lookback_days"]) == ("+1y", 3, 100)
    assert "latest fiscal-period end" in r["record"] and "ended on or before the capture day" in r["stale"]
    assert "exactly zero is unverified" in r["zero"] and r["negative"] == "A negative estimate is a value."
    assert "never used in place of the 90-day value" in r["no_substitution"]
    assert r["source"] == {"file": "config/january_test_protocol_v1.json", "version": "0.9.2 (draft)",
                           "sha256": "48b851420b6a7b58c0e2d078cec8c6efa0f701575aacdd2988313215f908e535",
                           "commit": "8c43a2013ce12366df97e46868208d9e5d93dbcb"}
    assert "A later change to the January protocol does not change them" in r["bound_here"]
    january = json.loads((ROOT / "config" / "january_test_protocol_v1.json").read_text(encoding="utf-8"))["factors"]["revision"]
    if january.get("min_analysts") != r["min_analysts"] or january.get("split_lookback_days") != r["split_lookback_days"]:
        assert "bound_here" in r                                                      # the January file may move on; these stay
    fields = P["score"]["fields"]
    assert fields["eps_ttm"] == "Highlights.DilutedEpsTTM" and fields["book_value_ps"] == "Highlights.BookValue"
    assert fields["roa"] == "Highlights.ReturnOnAssetsTTM" and fields["revenue_ttm"] == "Highlights.RevenueTTM"
    assert fields["issuer_number"] == "General.CIK" and "share basis of the formation close" in fields["basis"]


def test_s14_what_the_amendment_added():
    assert "is not counted (issuer_unverified)" in P["universe"]["issuer_identity"]
    assert "stays eligible" in P["universe"]["classification"] and "are reported" in P["universe"]["classification"]
    q = P["score"]["families"]["quality"]
    assert "undefined where trailing revenue is absent or not positive" in q["undefined"] and "operating_margin_undefined" in q["undefined"]
    assert "a return on assets of zero included" in q["zero"] and "a new version of this file" in q["zero"]
    pe = P["peers"]
    assert "counted input by input, before both scores are required" in pe["counted"]
    assert "by industry, by sector, among banks and left without peers" in pe["report"]
    assert "ranked with every other name" in pe["banks"]["elsewhere"] and "the three-name cap applies to each" in pe["banks"]["elsewhere"]
    assert "For the accounting inputs banks form one peer group" in pe["banks"]["rule"]
    assert "actual day of the capture" in P["information"]["capture_day"] and "each of the three checks" in P["information"]["capture_day"]
    cov = P["coverage"]
    assert cov["warning_issuers"] == 1150 and "decides nothing" in cov["warning"] and "and not after it" in cov["below_floor_before_the_first_seal"]
    fee = P["execution"]["fee_reserve"]
    assert "n x formation close + cost(n) is no more than the slot's budget" in fee
    assert "absolute net change of shares" in fee and "no change of shares costs nothing" in fee
    assert "altered or exchanged fail the third check" in P["result_binding"] and "in another order pass" in P["result_binding"]


def test_s15_version_1_0_2_adopts_registry_1_0_3_and_nothing_else():
    """ChatGPT, 17 Dec 2026: v6 adopts research registry 1.0.3 through its own dated amendment before the first
    formation, pinned to the registry's bytes, keeping v6's own windows, thresholds and calendar, and applying the
    observation definition to v6, the matched v5 and the pool comparator alike."""
    first, second = P["amendments"]
    assert (second["version"], second["date"]) == ("1.0.2", "2026-12-17")
    assert second["replaces_sha256"] == "fa2c5d3eab7f0c82f2f69c6e78a6b75422e5860581dd6c384c43d7e46f906dbf"   # 1.0.1
    assert "No formation was sealed" in second["before"] and "999" in second["why"] and len(second["changes"]) == 4
    assert "and to 1.0.2 the same day, still before it" in P["status"]
    for word in ("253 and 252 session dates", "eligibility thresholds", "calendar", "weights", "books and caps",
                 "baseline", "costs", "test", "vetoes", "verdicts", "coverage floor"):
        assert word in second["unchanged"], word
    assert "valid observations only" in P["score"]["families"]["trend"]["prices"]
    assert "research registry 1.0.3" in P["score"]["families"]["trend"]["prices"]
    assert P["execution"]["conventions"] == ("Executable price, missing bars, locked holdings and exits as research registry "
                                            "1.0.3, for the v6 book, the matched v5 book and the pool comparator alike.")
    assert P["exits"]["definitions"] == "As research registry 1.0.3."
    assert P["score"]["families"]["trend"]["sessions"].startswith("T1 needs 253 session dates through d, T2 needs 252")
    assert "volume above zero" in P["universe"]["price_rule"]
    assert first["version"] == "1.0.1" and len(first["changes"]) == 12                   # the record of 1.0.1 stands
    assert "1.0.2" not in TEXT.replace('"version": "1.0.2"', "").replace("to 1.0.2 the same day", "") \
        .replace("announced as 1.0.2", "")                                               # no other mention of 1.0.2
