"""tests/test_selection_arms.py - selection_arms 1.0.0: four ways to choose from the same names (22 Dec 2026).

Offline: every name, sector figure and return is invented. What is checked: the live rule on an archived row and the stop
when it no longer gives the page's own labels (S1), the score taken apart and put together again (S2), quality among peers by
score v6's own code (S3), the books and their limits (S4), a cohort's result and its parts (S5), the report (S6), the reading
from the archive (S7), the registry, the pins and the lane (S8)."""
from __future__ import annotations

import datetime as dt
import json
import random
import re
import sys
from fractions import Fraction
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

import paper_recommendations as pr  # noqa: E402
import score_v6_shadow as v6  # noqa: E402
import selection_arms as x  # noqa: E402

sys.path.insert(0, str(ROOT / "tests"))
from test_bulk_bars import NOW, store  # noqa: E402,F401   a whole archive that answers offline, with one closed week

REG = x.registry()
PROTO = v6.load_protocol()
RULE, WEIGHTS = REG["live_rule"], REG["score"]["weights"]


def name(symbol="KD1.US", sector="Technology", industry="Software", **over):
    n = dict(symbol=symbol, sector=sector, industry=industry, asset="EQUITY", overall_penalty_factor=1.0, quality_score=60.0, value_score=70.0,
             momentum_score=70.0, growth_score=70.0, opportunity_score=70.0, risk_score=30.0, confidence_score=66.0, expected_roi_3m_pct=9.0,
             target_upside_pct=25.0, debt_to_equity=0.5, free_cash_flow_ttm=1e6, high_52w=60.0, low_52w=30.0, operating_margin_pct=20.0,
             profit_margin_pct=10.0, revenue_ttm=1e9, pb=2.0, market_cap=2e9, current_price=50.0, avg_volume_30d=1e6, volatility_90d_pct=25.0,
             max_drawdown_1y_pct=-20.0)
    n.update({k: v for k, v in over.items() if k in n})
    n["overall_score"] = over["overall_score"] if "overall_score" in over else round(x.rebuilt(n, WEIGHTS)[0], 2) if n["quality_score"] is not None else 70.0
    n.update(bank=industry in ("Banks - Regional", "Banks - Diversified"), dollars=n["current_price"] * n["avg_volume_30d"], issuer=over.get("issuer", symbol), numbered=True, conflict=False)
    return n


# S1
def test_s1_the_live_rule_line_by_line():
    good = name(value_score=80.0)
    assert x.labelled(good, RULE) and good["overall_score"] == 71.0
    for key, at, under in (("confidence_score", 60, 59.99), ("expected_roi_3m_pct", 4, 3.99), ("target_upside_pct", 15, 14.99), ("overall_score", 70, 69.99)):
        assert x.labelled({**good, key: at}, RULE) and not x.labelled({**good, key: under}, RULE), key
    assert x.labelled({**good, "risk_score": 39.99}, RULE) and not x.labelled({**good, "risk_score": 40.0}, RULE)       # under 40, not at it
    for key in ("confidence_score", "expected_roi_3m_pct", "target_upside_pct", "overall_score", "risk_score", *RULE["present"]):
        assert not x.labelled({**good, key: None}, RULE), key
    assert not x.labelled({**good, "low_52w": 0.0}, RULE) and x.labelled({**good, "debt_to_equity": 0.0, "free_cash_flow_ttm": -5.0}, RULE)
    assert x.passes({**good, "risk_score": 90.0}, RULE, risk=False) and not x.passes({**good, "risk_score": 90.0}, RULE)


# S2
def test_s2_a_missing_part_shares_its_weight_and_the_penalty_multiplies():
    n = name(quality_score=80.0, value_score=50.0, momentum_score=60.0, growth_score=40.0, opportunity_score=90.0, overall_penalty_factor=0.9)
    total, one = x.rebuilt(n, WEIGHTS)
    assert total == pytest.approx((15 + 12 + 16 + 6 + 13.5) * 0.9) and one == pytest.approx(0.18)
    total, one = x.rebuilt({**n, "value_score": None}, WEIGHTS)
    assert total == pytest.approx((12 + 16 + 6 + 13.5) / 0.7 * 0.9) and one == pytest.approx(0.2 / 0.7 * 0.9)          # more than 0.2: ChatGPT's point 2
    assert x.rebuilt({**n, "quality_score": None}, WEIGHTS) is None and x.rebuilt({**n, "overall_penalty_factor": None}, WEIGHTS) is None


def test_s2_the_weights_are_the_scorers_own():
    from core import scoring
    w = scoring.get_weights_for_horizon(scoring.Horizon.MONTH)
    assert {k: v for k, v in (("value_score", w.w_valuation), ("momentum_score", w.w_momentum), ("quality_score", w.w_quality), ("growth_score", w.w_growth),
                              ("opportunity_score", w.w_opportunity))} == pytest.approx(WEIGHTS) and w.w_technical == 0
    assert scoring.__version__ == "5.12.0" and "5.12.0" in REG["score"]["scorer"]


# S3
def group(n, industry="Software", sector="Technology", start=0, tag="KD", **over):
    return {f"{tag}{i}.US": name(f"{tag}{i}.US", sector, industry, **over) for i in range(start, start + n)}


def test_s3_the_inputs_of_the_archive():
    n = name(profit_margin_pct=10.0, revenue_ttm=1e9, market_cap=2e9, pb=2.0, debt_to_equity=0.5, operating_margin_pct=20.0)
    assert x.archived_quality(n) == (pytest.approx(1e8 / 1.5e9), 20.0)                    # 100 million on 1 billion of equity and half as much debt
    bank = name(industry="Banks - Regional", sector="Financial Services", profit_margin_pct=25.0, revenue_ttm=4e8, market_cap=1e9, pb=1.0, debt_to_equity=None)
    assert x.archived_quality(bank) == (pytest.approx(0.1), 25.0)                         # on equity alone; a bank's debt is its business
    for key in ("pb", "market_cap", "profit_margin_pct", "debt_to_equity"):
        assert x.archived_quality({**n, key: None})[0] is None, key
    assert x.archived_quality({**n, "pb": -1.0})[0] is None and x.archived_quality({**n, "debt_to_equity": -0.2})[0] is None
    assert x.archived_quality({**n, "revenue_ttm": 0.0}) == (None, None)                  # no revenue: a margin of zero is no observation
    assert x.archived_quality({**n, "profit_margin_pct": -10.0})[0] == pytest.approx(-1e8 / 1.5e9)


def test_s3_peers_are_score_v6s_own():
    """Twenty issuers make an industry; nineteen fall back on their sector; banks stay among themselves; three alone have none."""
    names = {**group(20), **group(19, "Semiconductors", start=100), **group(20, "Banks - Regional", "Financial Services", tag="KB"),
             **group(3, "Insurance - Life", "Financial Services", tag="KI")}
    inputs = {s: (float(i), float(i)) for i, s in enumerate(names)}
    place = x.peer_percentiles(names, inputs, PROTO)
    assert place["KD0.US"] == pytest.approx(0.5 / 20) and place["KD19.US"] == pytest.approx(19.5 / 20)
    assert place["KD100.US"] == pytest.approx(20.5 / 39)                                  # among all 39 of the sector
    assert place["KB0.US"] == pytest.approx(0.5 / 20) and not any(s.startswith("KI") for s in place)
    # an input is counted by itself: with one margin gone the industry has 19 and the sector 38 for that input only
    inputs["KD5.US"] = (5.0, None)
    again = x.peer_percentiles(names, inputs, PROTO)
    assert "KD5.US" not in again and again["KD0.US"] == pytest.approx((0.5 / 20 + 0.5 / 38) / 2)


def test_s3_equal_means_are_equal():
    """ChatGPT's P1-1 on 3382bc12: rank pairs (1, 4), (2, 3), (3, 2), (4, 1) of twenty have one mean, a tenth. Floats made two
    groups of them, with marks of 55 and 75 in place of 65 for all four, and another name was bought."""
    names, inputs = group(20), {}
    for i, s in enumerate(names):
        a, b = {0: (0, 3), 1: (1, 2), 2: (2, 1), 3: (3, 0)}.get(i, (i, i))
        inputs[s], names[s]["quality_score"] = (float(a), float(b)), {0: 50.0, 1: 60.0, 2: 70.0, 3: 80.0}.get(i, 90.0)
    place = x.peer_percentiles(names, inputs, PROTO)
    assert {place[f"KD{i}.US"] for i in range(4)} == {Fraction(1, 10)} and place["KD19.US"] == Fraction(39, 40)
    assert {x.redistributed(names, place)[f"KD{i}.US"] for i in range(4)} == {65.0}


@pytest.mark.parametrize("seed", [10, 16, 48])
def test_s3_ties_by_exact_arithmetic_over_whole_weeks(seed):
    """The three of ChatGPT's hundred seeds in which floats changed a book."""
    names = market(seed)
    inputs = {s: x.archived_quality(n) for s, n in names.items()}
    place = x.peer_percentiles(names, inputs, PROTO)
    for industry in {n["industry"] for n in names.values()}:
        mine = [s for s, n in names.items() if n["industry"] == industry]
        for s in mine:
            rank = [Fraction(2 * sum(inputs[o][k] < inputs[s][k] for o in mine) + sum(inputs[o][k] == inputs[s][k] for o in mine), 2 * len(mine)) for k in (0, 1)]
            assert place[s] == sum(rank) / 2
    order = sorted({p for p in place.values()})
    marks = x.redistributed(names, place)
    assert all(len({marks[s] for s in names if place[s] == p}) == 1 for p in order)


def test_s3_twenty_issuers_not_twenty_symbols():
    names = group(20)
    names["KD19.US"].update(issuer="KD0.US", dollars=9e9)                                 # a second class of the first, the more traded one
    inputs = {s: (float(i), float(i)) for i, s in enumerate(names)}
    assert x.peer_percentiles(names, inputs, PROTO) == {}                                 # nineteen issuers: no industry, no sector
    names["KD20.US"] = name("KD20.US")
    inputs["KD20.US"] = (-1.0, -1.0)
    place = x.peer_percentiles(names, inputs, PROTO)
    assert place["KD0.US"] == place["KD19.US"] == pytest.approx(19.5 / 20) and place["KD20.US"] == pytest.approx(0.5 / 20)      # one place, the traded class's


def test_s3_the_same_marks_in_another_order():
    marks = [40.0, 50.0, 60.0, 90.0]
    pool = {f"KD{i}.US": name(f"KD{i}.US", quality_score=m) for i, m in enumerate(marks)}
    assert x.redistributed(pool, {"KD0.US": 0.9, "KD1.US": 0.1, "KD2.US": 0.5, "KD3.US": 0.3}) == {"KD0.US": 90.0, "KD1.US": 40.0, "KD2.US": 60.0, "KD3.US": 50.0}
    tied = x.redistributed(pool, {"KD0.US": 0.5, "KD1.US": 0.1, "KD2.US": 0.5, "KD3.US": 0.5})
    assert tied["KD1.US"] == 40.0 and tied["KD0.US"] == tied["KD2.US"] == tied["KD3.US"] == pytest.approx(200 / 3)
    dice = random.Random(3)
    big = {f"KD{i}.US": name(f"KD{i}.US", quality_score=dice.uniform(20, 95)) for i in range(400)}
    new = x.redistributed(big, {s: dice.choice([0.1, 0.2, 0.3, dice.random()]) for s in big})
    assert sum(new.values()) == pytest.approx(sum(n["quality_score"] for n in big.values())) and max(new.values()) <= 95


def test_s3_names_without_an_industry_or_a_sector_are_no_group():
    """ChatGPT's P1 on def2ff29: twenty names whose industry is missing were ranked among themselves as if it were one."""
    seen = x.weekly_names([dict(r, industry=("  ", "", None, "\t")[i % 4]) for i, r in enumerate(raw("w", group(20)))], {}, PROTO)["w"]      # ChatGPT's P2 on 3382bc12
    assert {n["industry"] for n in seen.values()} == {"none"}
    names = {**group(20, "none"), **group(19, "Software", start=100)}
    inputs = {s: (float(i), float(i)) for i, s in enumerate(names)}
    place = x.peer_percentiles(names, inputs, PROTO)
    assert place["KD0.US"] == pytest.approx(0.5 / 39) and place["KD118.US"] == pytest.approx(38.5 / 39)      # the sector: all that is known of them
    for n in names.values():
        n.update(industry="none", sector="none")
    assert x.peer_percentiles(names, inputs, PROTO) == {}


# S4
def test_s4_a_book_and_its_limits():
    names = {**group(3), **group(3, sector="Energy", tag="KE")}
    cands = {"KD0.US": 80.0, "KD1.US": 79.0, "KD2.US": 78.0, "KE0.US": 77.0, "KE1.US": 77.0, "KE2.US": 77.0}
    names["KE1.US"]["dollars"] = 9e9
    assert x.book(cands, names, 9, None) == ["KD0.US", "KD1.US", "KD2.US", "KE1.US", "KE0.US", "KE2.US"]                   # equal scores: the more traded first
    assert x.book(cands, names, 9, 2) == ["KD0.US", "KD1.US", "KE1.US", "KE0.US"] and x.book(cands, names, 3, 2) == ["KD0.US", "KD1.US", "KE1.US"]
    names["KD1.US"]["issuer"] = "KD0.US"
    assert x.book(cands, names, 9, 2)[:2] == ["KD0.US", "KD2.US"]                          # one class an issuer, and it takes no place of the sector


def test_s4_the_label_as_a_book_takes_one_class_an_issuer_too():
    names = market(1)
    before = books(names)["reference"]
    names[before[1]]["issuer"] = names[before[0]]["issuer"]
    b = books(names)
    assert before[1] in b["labels"] and before[1] not in b["reference"] and b["reference"][0] == before[0] and b["floor"]["B0"] == b["reference"]


def test_s4_the_tolerance_holds_at_its_edge():
    """70.12 less 70.10 is 0.0200000000000102 to a computer."""
    names = market(3)
    for s, off, ok in (("KD1.US", 0.02, True), ("KD2.US", -0.02, True), ("KD3.US", 0.03, False)):
        n = names[s]
        n.update(overall_penalty_factor=1.0, quality_score=70.1, value_score=70.1, momentum_score=70.1, growth_score=70.1, opportunity_score=70.1)
        n["overall_score"] = round(70.1 + off, 2)
        assert (s in books(names)["scores"]["today"]) is ok, s


def market(seed=1, n=60):
    """Four sectors of twenty-name industries. Banks have high marks today whatever they are among banks."""
    dice, out = random.Random(seed), {}
    for sector, industry, tag, mark in (("Financial Services", "Banks - Regional", "KB", 85), ("Technology", "Software", "KD", 50),
                                        ("Energy", "Oil & Gas E&P", "KE", 60), ("Healthcare", "Biotechnology", "KH", 45)):
        for i in range(n):
            s = f"{tag}{i}.US"
            out[s] = name(s, sector, industry, quality_score=mark + dice.uniform(-8, 8), value_score=dice.uniform(55, 95), momentum_score=dice.uniform(55, 95),
                          growth_score=dice.uniform(55, 95), opportunity_score=dice.uniform(55, 95), overall_penalty_factor=dice.choice([1.0, 0.97, 0.93]),
                          risk_score=dice.uniform(10, 45) if tag == "KB" else dice.uniform(25, 70), profit_margin_pct=dice.uniform(-5, 30),
                          operating_margin_pct=dice.uniform(-5, 40), pb=dice.uniform(1, 5), avg_volume_30d=dice.uniform(1e5, 1e6))
    return out


def books(names):
    return x.formation(names, {s: x.archived_quality(n) for s, n in names.items()}, REG, PROTO)


def test_s4_the_books_of_a_week():
    for seed in range(12):
        names = market(seed)
        b = books(names)
        assert b["pool"] == 240 and b["left_out"] == {}
        gate = [s for s, n in names.items() if x.passes(n, RULE)]
        plain = sorted(gate, key=lambda s: -names[s]["overall_score"])
        assert b["matched"]["B0"] == plain[: len(b["matched"]["B0"])] and len({len(b["matched"][a]) for a in x.MATCHED}) == 1
        assert len(b["matched"]["B0"]) == min(9, *(b["fill"][a] for a in x.MATCHED)) <= 8                       # four sectors, two of each at most
        for kind in ("matched", "floor"):
            for a in ("B1", "B3", "B4"):
                assert max((x._tally(names[s]["sector"] for s in b[kind][a]) or {"": 0}).values()) <= 2
        assert all(b["scores"]["peers"][s] >= 70 for a in ("B2", "B3", "B4") for s in b["floor"][a]) and set(b["reference"]) <= set(b["labels"])
        assert b["floor"]["B0"] == b["reference"] == sorted(b["labels"], key=lambda s: -names[s]["overall_score"])[:9]
        # the same marks in other hands: the score moves by the part's own weight, and by nothing else
        assert sum(b["marks"].values()) == pytest.approx(sum(n["quality_score"] for n in names.values()))
        for s, n in names.items():
            assert b["scores"]["peers"][s] == pytest.approx(x.rebuilt({**n, "quality_score": b["marks"][s]}, WEIGHTS)[0], abs=0.011)
        # B4: every sector passes the share that passes over all, to within one name
        assert b["risk_share"] == pytest.approx(sum(n["risk_score"] < 40 for n in names.values()) / 240)
        assert all(x.passes(names[s], RULE, risk=False) for s in b["matched"]["B4"])
        for sec, (passed, of) in b["risk_passed"].items():
            risks = sorted(n["risk_score"] for n in names.values() if n["sector"] == sec)
            assert of == 60 and passed == sum((i + 0.5) / 60 <= b["risk_share"] for i in range(60)) and abs(passed / of - b["risk_share"]) <= 0.5 / 60 + 1e-9
            assert all(names[s]["risk_score"] <= risks[passed - 1] for s in b["matched"]["B4"] if names[s]["sector"] == sec)


def test_s4_todays_label_is_the_pages_own_when_the_page_is_asked():
    """1.2.0 (ChatGPT's ruling on message 205, P1-3): the forward weeks hand over the names that the page itself labelled. The arms are
    the rule's either way; today's label, its book and the count of labelled names left out are then the page's."""
    names = market(3)
    names["KD7.US"] = {**names["KD7.US"], "sector": "none"}                                  # left out of the pool, whatever its label
    ruled = sorted(s for s, n in names.items() if x.labelled(n, RULE))
    by_rule = books(names)
    inputs = {s: x.archived_quality(n) for s, n in names.items()}
    same = x.formation(names, inputs, REG, PROTO, told=ruled)
    assert json.dumps(same, sort_keys=True, default=str) == json.dumps(by_rule, sort_keys=True, default=str) and by_rule["labels"] == ruled   # the page's labels are the rule's: nothing moves
    none = x.formation(names, inputs, REG, PROTO, told=[])
    assert none["labels"] == [] and none["reference"] == [] and "labelled_today" not in none["left_out"] and by_rule["reference"]
    assert all(none[k] == by_rule[k] for k in ("matched", "floor", "fill", "pool", "scores", "marks", "risk_share", "risk_passed", "peers", "eligible"))
    assert {k: v for k, v in none["left_out"].items() if k != "labelled_today"} == {k: v for k, v in by_rule["left_out"].items() if k != "labelled_today"}
    few = x.formation(names, inputs, REG, PROTO, told=[s.lower() for s in ruled[:3]] + ["KD7.US"])
    assert few["labels"] == sorted([*ruled[:3], "KD7.US"]) and set(few["reference"]) == set(few["labels"]) and few["left_out"]["labelled_today"] == 1 and few["matched"] == by_rule["matched"]


def test_s4_the_risk_line_inside_a_sector_ties_together():
    names = {**group(4), **group(4, sector="Energy", tag="KE")}
    for s, v in {"KD0.US": 10, "KD1.US": 20, "KD2.US": 20, "KD3.US": 90, "KE0.US": 45, "KE1.US": 45, "KE2.US": 45, "KE3.US": 45}.items():
        names[s]["risk_score"] = float(v)
    names.update({**group(20, start=100, risk_score=95.0), **group(20, "Oil & Gas E&P", "Energy", tag="KE", start=100, risk_score=30.0)})
    b = books(names)
    # 23 of 48 are under 40; inside Energy the twenty at 30 share one place (10.5 - 0.5) / 24 and pass, the four at 45 do not;
    # Technology's four calmest pass, the one at 90 among them: the line is a share there, no longer a level
    assert b["risk_share"] == pytest.approx(23 / 48) and b["risk_passed"] == {"Energy": [20, 24], "Technology": [4, 24]}


def test_s4_who_is_left_out_and_why():
    names = market(2)
    label = next(s for s in names if x.labelled(names[s], RULE))
    names[label]["pb"] = None                                                              # no equity, no place among peers, though labelled today
    names["KD1.US"]["quality_score"] = None
    names["KD2.US"]["overall_score"] += 0.03
    names["KD3.US"]["overall_score"] = None
    names["KD4.US"]["overall_penalty_factor"] = None
    names["KD5.US"]["sector"] = "none"                                                     # its industry gives it peers, and it still has no sector
    b = books(names)
    out_today = sum(x.labelled(names[s], RULE) for s in (label, "KD1.US", "KD2.US", "KD3.US", "KD4.US", "KD5.US"))
    assert b["left_out"] == {"no_peer_mark": 1, "labelled_today": out_today, "no_quality_mark": 1, "no_penalty": 1, "score_not_rebuilt": 1, "no_score": 1, "no_sector": 1}
    assert b["pool"] == 234
    assert label in b["labels"] and all(label not in v for v in b["matched"].values())      # the reference still has it, no arm has
    empty = books({s: {**n, "overall_score": None} for s, n in names.items()})
    assert empty["pool"] == 0 and empty["matched"]["B3"] == [] and empty["eligible"] == 240


def test_s4_no_return_is_near_the_books():
    import inspect
    for f in (x.formation, x.book, x.peer_percentiles, x.redistributed, x.archived_quality, x.passes, x.rebuilt):
        assert "return" not in " ".join(inspect.signature(f).parameters)


# S5
def test_s5_a_cohort_by_hand():
    names = {**group(2), **group(2, sector="Energy", tag="KE")}
    returns = {"KD0.US": 0.10, "KD1.US": 0.02, "KE0.US": -0.04, "KE1.US": 0.00}
    c = x.cohort(["KD0.US"], names, returns, REG)
    net = 1.10 * 0.997 / 1.003 - 1
    assert c["net"] == pytest.approx(0.1 * net) and c["universe"] == pytest.approx(0.02) and c["exposure"] == pytest.approx(0.1)
    # one tenth in technology (+6 % the sector), nothing in energy (-2 %), nine tenths in cash
    assert c["parts"]["allocation"] == pytest.approx((0.1 - 0.5) * 0.04 + (0 - 0.5) * -0.04) and c["parts"]["selection"] == pytest.approx(0.5 * 0.04)
    assert c["parts"]["interaction"] == pytest.approx((0.1 - 0.5) * 0.04) and c["parts"]["cash"] == pytest.approx(-0.9 * 0.02)
    assert c["parts"]["costs"] == pytest.approx(0.1 * (net - 0.10)) and sum(c["parts"].values()) == pytest.approx(c["net"] - 0.02)
    none = x.cohort([], names, returns, REG)
    assert none["net"] == 0 == none["not_bought"] and none["exposure"] == 0 and sum(none["parts"].values()) == pytest.approx(-0.02) and none["worst"] is None


def test_s5_a_place_without_a_return_is_kept_and_counted():
    names = {**group(3), **group(1, sector="Energy", tag="KE")}
    c = x.cohort(["KD0.US", "KE0.US"], names, {"KD0.US": None, "KD1.US": 0.04, "KD2.US": 0.06, "KE0.US": None}, REG)
    side = 0.997 / 1.003
    assert (c["unresolved"], c["lost_10"], c["up"], c["worst"]) == (2, 0, 0, None) and c["net"] == pytest.approx(0.1 * (1.05 * side - 1) * 2)      # its sector's mean; with none, everyone's
    with pytest.raises(x.Stop):
        x.cohort(["KD0.US"], names, {"KD0.US": None}, REG)
    # its sector lost a fifth: that is filled in, and it is no loss that anyone saw (ChatGPT's P2 on def2ff29)
    c = x.cohort(["KD0.US", "KE0.US"], names, {"KD0.US": None, "KD1.US": -0.20, "KD2.US": -0.20, "KE0.US": -0.05}, REG)
    assert (c["unresolved"], c["lost_10"], c["up"], c["worst"]) == (1, 0, 0, pytest.approx(0.95 * side - 1)) and c["net"] < -0.02
    # a verified halt at the entry is no purchase: its tenth stays in cash and pays nothing
    c = x.cohort(["KD0.US", "KD1.US"], names, {"KD0.US": None, "KD1.US": 0.04, "KD2.US": 0.06, "KE0.US": None}, REG, unfilled=["KD0.US", "KE0.US"])
    assert (c["n"], c["not_bought"], c["unresolved"], c["exposure"]) == (1, 1, 0, pytest.approx(0.1)) and c["net"] == pytest.approx(0.1 * (1.04 * side - 1))
    assert sum(c["parts"].values()) == pytest.approx(c["net"] - 0.05) and c["parts"]["cash"] == pytest.approx(-0.9 * 0.05)


def test_s5_the_parts_always_add_up():
    dice = random.Random(5)
    for _n in range(200):
        names = market(dice.randrange(99), 20)
        returns = {s: None if dice.random() < 0.05 else dice.gauss(0, 0.1) for s in names}
        c = x.cohort(dice.sample(sorted(names), dice.randrange(0, 10)), names, returns, REG)
        assert sum(c["parts"].values()) == pytest.approx(c["net"] - c["universe"], abs=1e-12)


def test_s5_weeks_are_drawn_in_blocks():
    v = x.interval([0.01] * 20, 4, REG)
    assert v["low"] == v["high"] == pytest.approx(0.01)
    wide, slow = x.interval([0.05, -0.05] * 10, 4, REG), x.interval([0.05] * 10 + [-0.05] * 10, 4, REG)
    assert wide["high"] - wide["low"] < 0.02 < slow["high"] - slow["low"]                  # neighbours that go together count for less
    assert x.interval([0.01, 0.02, 0.03] * 5, 4, REG) == x.interval([0.01, 0.02, 0.03] * 5, 4, REG)


# S6
def week(formation, seed, closed=True, spy=0.01):
    names = market(seed)
    w = {"formation": formation, "names": names, "books": books(names)}
    if closed:
        dice = random.Random(seed + 1000)
        w.update(returns={s: dice.gauss(0.0, 0.08) for s in names}, spy=spy, unfilled=())
    return w


def test_s6_the_report_has_no_symbol_and_its_figures_are_the_weeks_own():
    weeks = [week(f"2026-11-{6 + 7 * i:02d}", i) for i in range(3)] + [week("2026-12-04", 9, closed=False)]
    weeks[1]["spy"] = None
    rep = x.summary(weeks, REG)
    assert rep["closed_weeks"] == 3 and [w["closed"] for w in rep["weeks"]] == [True, True, True, False]
    nets = {a: [x.cohort(w["books"]["matched"][a], w["names"], w["returns"], REG)["net"] for w in weeks[:3]] for a in REG["arms"]}
    assert rep["matched"]["B3"]["mean_net"] == pytest.approx(sum(nets["B3"]) / 3) and [w["net"]["B0"] for w in rep["weeks"][:3]] == nets["B0"]
    c = rep["contrasts"]
    assert c["B3 - B0, matched"]["mean"] == pytest.approx(sum(nets["B3"]) / 3 - sum(nets["B0"]) / 3) and c["B3 - B0, matched"]["intervals"] == []
    assert c["B3 - B1 - B2 + B0, matched"]["mean"] == pytest.approx(
        c["B3 - B0, matched"]["mean"] - c["B1 - B0, matched"]["mean"] - c["B2 - B0, matched"]["mean"])
    assert not any("B4" in k for k in c)                                                   # a diagnostic decides nothing
    assert rep["matched"]["B0"]["less_spy"] == pytest.approx((nets["B0"][0] + nets["B0"][2]) / 2 - 0.01)      # the weeks that have SPY
    assert rep["matched"]["B0"]["spy_weeks"] == 2
    assert rep["reference"]["label"]["places"] == sum(len(w["books"]["reference"]) for w in weeks[:3])
    text = "\n".join(x.lines(rep)) + json.dumps(rep)
    assert not re.search(r"\bK[A-Z]\d+", text) and "(a description, rebuilt with the issuer map of 18 Dec; registry 1.2.0 of 2026-12-22): 4 formations, 3 of them closed" in text
    assert "issuer numbers 100%" in text and "with a return 240 of 240 (100%); unresolved B0 0, B1 0, B2 0, B3 0, B4 0" in text
    assert x.lines(rep)[1].startswith("  B3 - B0, matched: mean")                            # what is asked comes first
    assert "B3 - B0, matched: mean" in text and "parts: allocation" in text
    # a week with a return for few names is in every mean, and the others are read without it beside them
    thin = dict(weeks[2], returns={s: v if s < "KD3" else None for s, v in weeks[2]["returns"].items()})
    got = x.summary([weeks[0], weeks[1], thin, weeks[3]], REG)
    assert got["closed_weeks"] == 3 and got["well_priced"]["weeks"] == 2 and got["well_priced"]["mean_net"]["B3"] == pytest.approx((nets["B3"][0] + nets["B3"][1]) / 2)
    assert got["contrasts"]["B3 - B0, matched"]["mean_well_priced"] == pytest.approx(sum(nets["B3"][i] - nets["B0"][i] for i in (0, 1)) / 2)
    assert x.lines(got)[1].startswith("  only 2 of the closed weeks have a return for half") and "only" not in x.lines(rep)[1]
    # planned and bought are told apart when a halt kept a name from being bought
    first = weeks[0]["books"]["matched"]["B0"][0]
    got = x.summary([dict(weeks[0], unfilled=[first])], REG)["matched"]["B0"]
    assert (got["places"], got["planned"]["places"], got["not_bought"]) == (len(weeks[0]["books"]["matched"]["B0"]) - 1, len(weeks[0]["books"]["matched"]["B0"]), 1)
    gone = weeks[0]["names"][first]["sector"]
    assert got["planned"]["sectors"][gone] - got["bought"]["sectors"].get(gone, 0) == 1 and got["planned"]["risk"] != got["bought"]["risk"]
    many = x.summary([week(f"w{i:02d}", i) for i in range(24)], REG)["contrasts"]["B3 - B0, floor"]
    assert [v["block"] for v in many["intervals"]] == [4, 8]


# S7
def raw(formation, names, page="Global_Markets"):
    """As BigQuery answers: every number is a text, and a missing one is None."""
    return [{**{k: None if n[k] is None else repr(n[k]) for k in x.FIELDS}, "formation": formation, "source_page": page, "symbol": s, "asset_class": n["asset"], "sector": n["sector"],
             "industry": n["industry"]} for s, n in names.items()]


def the_ledger(weeks, returns=None, unfilled=None):
    return {"formations": [{"formation": f, "status": "final", "flags": [], "recorded": False, "eligible": None, "entry": "2026-12-14", "exit": "2027-01-11", "captures": {"Global_Markets": {"captured_at": f + "T05:30:00Z"}},
                            "names": [(s, "GM") for s, n in names.items() if x.labelled(n, RULE)]} for f, names in weeks.items()],
            "returns": returns or {}, "unfilled": unfilled or {}, "benchmark": lambda a, b: 0.02}


def asks(weeks, issuers=(), rows=None):
    seen = []

    def ask(sql):
        seen.append(sql)
        return [{"symbol": s, "issuer_number": i} for s, i in issuers] if "issuer_number" in sql else rows or [r for f, n in weeks.items() for r in raw(f, n)]
    return ask, seen


@pytest.fixture
def pinned(monkeypatch):
    """The digests of the first reading, set to those of invented weeks."""
    def pin(weeks, issuers=(), rows=None):
        ask, seen = asks(weeks, issuers, rows)
        monkeypatch.setattr(x, "ISSUERS_SHA256", x.issuer_map(ask("issuer_number"))[1])
        monkeypatch.setattr(x, "ROWS_SHA256", x.rows_digest(ask("rows")))
        seen.clear()
        return ask, seen
    return pin


def read(led, ask):
    return x.measure(led, ask, "p", "d", REG, PROTO)


def test_s7_from_the_archives_rows_to_the_report(pinned):
    weeks = {"2026-12-04": market(1), "2026-12-11": market(2)}
    ask, seen = pinned(weeks, [("KD1.US", "9"), ("KD2.US", "009")])
    returns = {"2026-12-04": {s: 0.01 for s in weeks["2026-12-04"]}}
    rep = read(the_ledger(weeks, returns), ask)
    assert rep["closed_weeks"] == 1 and rep["weeks"][0]["spy"] == 0.02 and rep["weeks"][0]["issuer_numbers"] == pytest.approx(2 / 240) and len(seen) == 2
    assert rep["lost"] == {}
    first = books(x.weekly_names(raw("w", weeks["2026-12-04"]), {"KD1.US": "9", "KD2.US": "9"}, PROTO)["w"])["matched"]["B0"][0]
    halted = read(the_ledger(weeks, returns, {"2026-12-04": [first]}), ask)["matched"]
    assert halted["B0"]["not_bought"] == 1 and halted["B0"]["places"] == rep["matched"]["B0"]["places"] - 1
    assert read({"formations": the_ledger(weeks)["formations"]}, ask)["closed_weeks"] == 0                       # what --counts hands over
    assert "TIMESTAMP '2026-12-11T05:30:00Z'" in seen[1] and "snapshot_date >= DATE_SUB(DATE '2026-12-04', INTERVAL 1 DAY)" in seen[1]
    # the eligible names must be the paper ledger's own
    del returns["2026-12-04"]["KD1.US"]
    with pytest.raises(x.Stop, match="not the paper ledger's"):
        read(the_ledger(weeks, returns), ask)


@pytest.mark.parametrize("formation,stops", [("2026-12-11", True), ("2026-12-04", False)])
@pytest.mark.parametrize("what", ["one more", "one less"])
def test_s7_the_rule_must_give_the_pages_own_labels_since_it_is_in_force(formation, stops, what, pinned):
    weeks = {formation: market(4)}
    led, (ask, _seen) = the_ledger(weeks), pinned(weeks)
    led["formations"][0]["names"] = led["formations"][0]["names"][1:] if what == "one less" else led["formations"][0]["names"] + [("KD99.US", "GM")]
    if stops:
        with pytest.raises(x.Stop, match="own labels"):
            read(led, ask)
    else:
        assert read(led, ask)["weeks"][0]["labels"] > 0


def test_s7_this_version_reads_the_past_weeks_only(pinned):
    weeks = {"2026-12-31": market(1)}
    with pytest.raises(x.Stop, match="not of the past ones"):
        read(the_ledger(weeks), pinned(weeks)[0])
    weeks = {"2026-12-11": market(1)}
    led = the_ledger(weeks)
    led["formations"][0]["status"] = "unverified"
    with pytest.raises(x.Stop):
        read(led, pinned(weeks)[0])


def test_s7_the_first_readings_digests_are_fixed_here():
    assert re.fullmatch(r"[0-9a-f]{64}", x.ISSUERS_SHA256) and all(re.fullmatch(r"[0-9a-f]{64}", v) for v in x.ROWS_SHA256.values())
    assert min(x.ROWS_SHA256) == REG["samples"]["exploratory"]["first"] and max(x.ROWS_SHA256) <= REG["samples"]["exploratory"]["last"] and len(x.ROWS_SHA256) == 8


def test_s7_a_rewritten_week_moves_no_figure(pinned, monkeypatch):
    """ChatGPT's P1 on def2ff29: the paper ledger had frozen the week's names; its scores were ranked anew from changed inputs."""
    weeks = {"2026-12-04": market(1), "2026-12-11": market(2)}
    returns = {f: {s: random.Random(s).gauss(0, 0.1) for s in n} for f, n in weeks.items()}
    ask, _seen = pinned(weeks)
    alone = read({**the_ledger(weeks, returns), "formations": the_ledger(weeks)["formations"][1:]}, ask)
    for flag in x.LOST:
        led = the_ledger(weeks, returns)
        led["formations"][0]["flags"] = ["capture_late", flag]
        rep = read(led, ask)
        assert rep["lost"] == {"2026-12-04": flag} and rep["closed_weeks"] == 1 and rep["matched"] == alone["matched"]
        assert f"lost: 2026-12-04 {flag}" in x.lines(rep)[0]
    # nobody flagged it: one mark of one name is another number, or one row is gone, or one more is there
    for change in ("mark", "gone", "more", "page"):
        rows = [r for f, n in weeks.items() for r in raw(f, n)]
        if change == "mark":
            rows[7]["quality_score"] = "61.5"
        elif change == "gone":
            del rows[7]
        else:
            rows.append(dict(rows[7], **({"source_page": "Market_Leaders"} if change == "page" else {"asset_class": "ETF"})))
        rep = read(the_ledger(weeks, returns), asks(weeks, rows=rows)[0])
        assert rep["lost"] == {"2026-12-04": "scores_rewritten"} and rep["matched"] == alone["matched"], change
    with monkeypatch.context() as m:
        m.setattr(x, "ROWS_SHA256", {"2026-12-11": x.ROWS_SHA256["2026-12-11"]})
        assert read(the_ledger(weeks, returns), ask)["lost"] == {"2026-12-04": "not_pinned"}
    # the order of the rows and the way a number is written are no change
    rows = [{k: "61" if v == "61.0" else v for k, v in r.items()} for f, n in weeks.items() for r in raw(f, n)][::-1]
    assert read(the_ledger(weeks, returns), asks(weeks, rows=rows)[0])["lost"] == {}
    with pytest.raises(x.Stop, match="issuer map is not"):
        read(the_ledger(weeks, returns), asks(weeks, [("KD1.US", "9")])[0])


def test_s7_issuer_numbers_have_one_form():
    """ChatGPT's P1 on def2ff29: 00123 and 123 counted as two issuers, and nineteen met the minimum of twenty."""
    said = x.issuer_map([{"symbol": "kd1.US", "issuer_number": "00123"}, {"symbol": "KD2.US", "issuer_number": "123"}, {"symbol": "KD3.US", "issuer_number": 123.0}])
    assert said[0] == {"KD1.US": "123", "KD2.US": "123", "KD3.US": "123"} and said == x.issuer_map([{"symbol": f"KD{i}.US", "issuer_number": "123"} for i in (3, 1, 2)])
    names = x.weekly_names(raw("w", group(20)), {**said[0], **{f"KD{i}.US": str(500 + i) for i in range(4, 20)}, "KD0.US": "500"}, PROTO)["w"]
    assert len({n["issuer"] for n in names.values()}) == 18 and books(names)["pool"] == 0
    with pytest.raises(x.Stop, match="two issuer numbers"):
        x.issuer_map([{"symbol": "KD1.US", "issuer_number": "1"}, {"symbol": "KD1.US", "issuer_number": "2"}])


def test_s7_rows_that_disagree_give_one_answer_in_any_order():
    """ChatGPT's P1 on def2ff29: with two rows of one name the first one's figures were used: turned round, the pool went from 20 to 39."""
    names = {**group(20), **group(19, "Semiconductors", start=100)}
    rows = raw("w", names)
    twice = [dict(r, industry="Software", profit_margin_pct="1.0", free_cash_flow_ttm=None) for r in rows[20:25]]
    seen = []
    for these in (rows + twice, twice + rows, (rows + twice)[::-1]):
        got = x.weekly_names(these, {}, PROTO)["w"]
        assert sum(n["conflict"] for n in got.values()) == 5
        seen.append(json.dumps(books(got), sort_keys=True))
        n = got["KD100.US"]
        assert (n["conflict"], n["industry"], n["sector"], n["profit_margin_pct"], n["free_cash_flow_ttm"], n["pb"]) == (True, "none", "Technology", None, None, 2.0)
    b = json.loads(seen[0])
    assert len(set(seen)) == 1 and b["left_out"]["rows_disagree"] == 5 and b["eligible"] == 39 and b["pool"] == 34
    assert not any(s in v for s in [f"KD{i}.US" for i in range(100, 105)] for v in b["matched"].values())


@pytest.mark.parametrize("field,value,labelled", [("operating_margin_pct", "3.5", True), ("risk_score", "12.5", True), ("risk_score", "80.0", False)])
def test_s7_the_label_is_checked_where_rows_disagree_too(pinned, field, value, labelled):
    """ChatGPT's P1-2 on 3382bc12: two rows of a bank that differ in its margin alone, and its recorded label taken away: 55
    labels were accepted for 54, and the reference book bought it. Every row of a name must have the label, as in the ledger."""
    weeks = {"2026-12-11": market(4)}
    led = the_ledger(weeks)
    one = max((s for s, _p in led["formations"][0]["names"]), key=lambda s: weeks["2026-12-11"][s]["overall_score"])
    rows = raw("2026-12-11", weeks["2026-12-11"])
    rows.append(dict(next(r for r in rows if r["symbol"] == one), **{field: value}))
    ask = pinned(weeks, rows=rows)[0]
    told = led["formations"][0]["names"]
    without = [n for n in told if n[0] != one]
    for names, right in ((told, labelled), (without, not labelled)):
        led["formations"][0]["names"] = names
        if not right:
            with pytest.raises(x.Stop, match="own labels"):
                read(led, ask)
            continue
        rep = read(led, ask)["weeks"][0]
        assert rep["left_out"]["rows_disagree"] == 1 and rep["labels"] == len(names)
        b = books(x.weekly_names(rows, {}, PROTO)["2026-12-11"])
        assert one not in b["reference"] and (one in b["labels"]) is labelled and len(b["reference"]) == 9


def test_s7_a_week_that_was_recorded_without_its_names_is_lost(pinned):
    """ChatGPT's P2 on 3382bc12: it looked open for ever."""
    weeks = {"2026-12-04": market(1), "2026-12-11": market(2)}
    led = the_ledger(weeks, {"2026-12-11": {s: 0.01 for s in weeks["2026-12-11"]}})
    led["formations"][0].update(recorded=True)
    led["formations"][1].update(recorded=True, eligible={"n": 240, "sha256": "0" * 64, "run": "pr-1"})
    assert read(led, pinned(weeks)[0])["lost"] == {"2026-12-04": "not_frozen"}


def test_s7_the_eligible_names_are_read_as_the_ledger_reads_them():
    n = {s: name(s) for s in ("KD1.US", "KD2.US", "KD3.US", "KD4.US", "KD5.US", "KD6.US", "KD7.US")}
    rows = raw("2026-12-11", n)
    by = {r["symbol"]: r for r in rows}
    by["KD2.US"]["asset_class"] = "ETF"
    by["KD3.US"].update(avg_volume_30d="19999.0")                                            # 999,950 USD a day
    rows += [dict(by["KD4.US"], current_price="51.0"), dict(by["KD5.US"], risk_score="5.0"), dict(by["KD6.US"])]
    rows += [dict(by["KD3.US"], source_page="Market_Leaders", avg_volume_30d="1000000"), dict(by["KD1.US"], source_page="Market_Leaders", risk_score="1.0")]
    by["KD7.US"].update(current_price=None)
    got = x.weekly_names(rows, {}, PROTO)["2026-12-11"]
    assert set(got) == {"KD1.US", "KD3.US", "KD5.US", "KD6.US"}                             # KD4's two prices: refused, as in the ledger
    assert got["KD1.US"]["risk_score"] == 30.0 and got["KD5.US"]["conflict"] and got["KD5.US"]["risk_score"] is None and not got["KD6.US"]["conflict"]


@pytest.mark.parametrize("bad", [[], [("2026-12-11", "Mutual_Funds", "2026-12-12T05:30:00Z")], [("2026-12-11'", "Global_Markets", "2026-12-12T05:30:00Z")],
                                 [("2026-12-11", "Global_Markets", "2026-12-12' OR TRUE")]])
def test_s7_only_plain_spans_reach_a_query(bad):
    with pytest.raises(x.Stop):
        x.sql_rows("p", "d", bad)
    with pytest.raises(x.Stop):
        x.sql_issuers("p", "d", "v6-1' OR TRUE")


def test_s7_the_run_reads_the_ledger_dry_and_hides_symbols(monkeypatch, tmp_path, capsys, pinned):
    calls = []
    weeks = {"2026-12-11": market(2)}
    ask, _seen = pinned(weeks)
    monkeypatch.setattr(pr, "read_weeks", lambda io, now, first, last, returns: calls.append((first, last, returns)) or the_ledger(weeks))
    monkeypatch.setattr(pr, "one_run", lambda *a, **k: pytest.fail("the ledger's own run is not started"))
    monkeypatch.setattr(pr.Tables, "query", lambda self, sql: ask(sql))
    monkeypatch.setattr(pr.Tables, "load", lambda *a, **k: pytest.fail("this script writes nothing"))
    out = tmp_path / "a.json"
    assert x.main(["--out", str(out)], session=object()) == 0 and x.main(["--counts", "--out", str(out)], session=object()) == 0
    span = tuple(REG["samples"]["exploratory"][k] for k in ("first", "last"))
    assert calls == [(*span, True), (*span, False)] and "KD" not in out.read_text() + capsys.readouterr().out
    monkeypatch.setattr(pr, "read_weeks", lambda *a: (_ for _ in ()).throw(RuntimeError("no price of KD1.US")))
    assert x.main(["--out", str(out)], session=object()) == 1 and "KD1.US" not in capsys.readouterr().out
    monkeypatch.setenv("TFB_SELECTION_ARMS", "off")
    assert x.main([], session=object()) == 0 and "nothing was read" in capsys.readouterr().out


def a_reading(store, first="2026-10-30", last="2026-12-24", returns=True):
    store.asked.clear()
    return pr.read_weeks(pr.Tables(None, "p", "d", "US"), NOW, first, last, returns)


PRICES = re.compile(r"symbol_bars_daily|research_stock_bars|research_fetches|research_bulk_|AS ret\b|\breport\b|_episodes`|adj_close|\bopen\b")


@pytest.mark.parametrize("recorded", [False, True])
def test_s7_the_counts_ask_for_no_price(store, recorded):  # noqa: F811
    """ChatGPT's P1 on def2ff29: --counts ran the whole paper ledger, asked for prices and printed a return."""
    if recorded:
        assert store.go() == 0
    got = a_reading(store, returns=False)
    assert set(got) == {"formations", "since"} and "2026-12-04" in [f["formation"] for f in got["formations"]]
    assert store.asked and not any(PRICES.search(q) for q in store.asked), [q[:90] for q in store.asked if PRICES.search(q)]
    assert store.loads == ([] if not recorded else store.loads) and (len(store.tables[pr.TABLE_RUNS]) == recorded)


def test_s7_the_ledgers_weeks_are_read_as_it_recorded_them(store):  # noqa: F811
    dry = a_reading(store)
    assert store.go() == 0
    loads = list(store.loads)
    got = a_reading(store)
    week = lambda r: next(f for f in r["formations"] if f["formation"] == "2026-12-04")  # noqa: E731
    assert (week(got)["entry"], week(got)["exit"], week(got)["status"], [s for s, _p in week(got)["names"]]) == ("2026-12-07", "2027-01-04", "final", ["ZQ1.US"])
    want = {"ZQ1.US": 1.10 / 0.98 - 1.0, "ZQ2.US": -0.10, "ZQ3.US": 0.30}
    for r in (dry, got):
        assert r["returns"] == {"2026-12-04": pytest.approx(want)} and r["unfilled"] == {}
        assert r["benchmark"]("2026-12-07", "2027-01-04") == pytest.approx(0.01)
    # the frozen names, not today's; and the flag when the page's capture is another one now
    store.eligible = ["ZQ1.US", "ZQ9.US"]
    assert set(a_reading(store)["returns"]["2026-12-04"]) == set(want) and week(a_reading(store))["flags"] == []
    store.caps[0] = dict(store.caps[0], rows_n="6001")
    assert "capture_changed" in week(a_reading(store))["flags"] and store.loads == loads
    # a span without that week: its prices are not asked for
    out = a_reading(store, last="2026-11-27")
    assert "2026-12-04" not in [f["formation"] for f in out["formations"]] and out["returns"] == {} and [q[:80] for q in store.asked if "exit_day" in q] == []
    # a recorded week that does not carry its digest stops
    store.tables[pr.TABLE_RUNS][0]["membership"] = store.tables[pr.TABLE_RUNS][0]["membership"].replace("ZQ1", "ZQ2")
    with pytest.raises(pr.Stop, match="own digest"):
        a_reading(store)


# S8
def test_s8_the_registry_the_pins_and_the_lane():
    assert (REG["version"], REG["dated"], [a["version"] for a in REG["amendments"]]) == ("1.2.0", "2026-12-22", ["1.1.0", "1.2.0"]) and set(REG["arms"]) == {*x.MATCHED, "B4"}
    assert REG["cohorts"]["cost_per_side"] == pr.COST_PER_SIDE and REG["samples"]["exploratory"]["first"] == pr.FIRST_FORMATION
    assert REG["samples"]["confirmation"]["first"] == pr.FORWARD_START > REG["samples"]["exploratory"]["last"]
    assert "1.0.2" in REG["quality"]["peers"] and PROTO["version"] == "1.0.2" and PROTO["peers"]["min_names"] == 20
    assert REG["books"]["names_most"] * REG["books"]["weight"] <= 1
    pins = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert f'("selection_arms", "{x.__version__}", "selection arms")' in pins and f'("paper_recommendations", "{pr.__version__}", "paper recommendations")' in pins
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert ci.count("tests/test_selection_arms.py \\") == 1
    flow = (ROOT / ".github" / "workflows" / "selection_arms.yml").read_text(encoding="utf-8")
    assert "python scripts/selection_arms.py --out selection_arms.json" in flow and "contents: read" in flow and "TFB_SELECTION_ARMS" in flow
    assert "EODHD" not in flow and "_WRITE" not in flow
    assert dt.date(2026, 12, 24).weekday() == 3                                            # the last week before the confirmation ends on a Thursday
