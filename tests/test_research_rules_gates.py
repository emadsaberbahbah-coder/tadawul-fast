"""scripts/research_rules_gates.py 1.0.0 - R7 and R8 of study Y's registry: known answers, by hand."""
import datetime as dt
import json
import sys
from decimal import Decimal as N
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "scripts"), str(ROOT / "tests")]

import research_rules_facts as rf  # noqa: E402
import research_rules_gates as x  # noqa: E402
from test_research_rules_facts import SH, G, fact, filing  # noqa: E402

D = dt.date
REG = json.loads((ROOT / "config" / "research_published_rules_coverage_v1.json").read_text(encoding="utf-8"))
FULL = x.Closes(37, True, True)


def months(first, n):
    out, y, m = [], first.year, first.month
    for _ in range(n):
        out.append((D(y + (m == 12), m % 12 + 1, 1)) - dt.timedelta(days=1))
        y, m = y + (m == 12), m % 12 + 1
    return out


NEW_ISSUES = "StockIssuedDuringPeriodValueNewIssues"


def company(years=4, **drop):
    """Ten-Ks of December year ends from 2008 on, every item stated for the year and the one before."""
    out = []
    for y in range(2008, 2008 + years):
        ends = (f"{y}1231", f"{y - 1}1231")
        rows = [fact(t, v, d, q, "USD/shares" if "PerShare" in t else "USD") for d in ends for t, v, q in (
            ("OperatingIncomeLoss", 90, 4), ("NetIncomeLoss", 60, 4), ("Revenues", 800, 4), ("GrossProfit", 300, 4), ("NetCashProvidedByUsedInOperatingActivities", 70, 4),
            ("CommonStockDividendsPerShareDeclared", "0.10", 4), ("Assets", 1000, 0), ("AssetsCurrent", 400, 0), ("LiabilitiesCurrent", 200, 0),
            ("CashAndCashEquivalentsAtCarryingValue", 50, 0), ("PropertyPlantAndEquipmentNet", 300, 0), ("LongTermDebtNoncurrent", 100, 0), ("DebtCurrent", 10, 0), ("PreferredStockValue", 0, 0),
            ("MinorityInterest", 0, 0), ("StockholdersEquity", 500, 0)) if t not in drop] + [SH(100, d) for d in ends if "shares" not in drop]
        none = () if NEW_ISSUES in drop else (rf.Statement("EQ", 5, (), tuple(fact(NEW_ISSUES, 0, d, 4) for d in ends)),)         # R6: a zero of issues is the statement of equity's
        out.append(filing(y, "10-K", ends[0], D(y + 1, 3, 1), rows, none, sic=3674))
    return rf.Issuer(out)


def test_g1_the_needs_are_the_registers():
    word = lambda s: s.split(",")[0].split(" (")[0]  # noqa: E731
    mine = {"net_income_2": "net_income", "operating_cash_flow_1": "operating_cash_flow", "assets_3": "assets", "debt_long_2": "debt_long", "current_assets_2": "current_assets",
            "current_liabilities_2": "current_liabilities", "shares_2": "shares", "gross_profit_2": "gross_profit", "revenue_2": "revenue", "shares_25": "shares", "closes_37": "37 month-end closes to the formation"}
    for rule in ("Y1", "Y2", "Y3", "Y4", "Y5"):
        assert [mine.get(n, n) for n in x.NEEDS[rule]] == [word(s) for s in REG["R7_rules"][rule]["needs"]] or \
            {mine.get(n, n) for n in x.NEEDS[rule]} == {word(s) for s in REG["R7_rules"][rule]["needs"]}, rule
    assert set(x.NEEDS["Y6"]) == {*x.NEEDS["Y4"], "b1_closes"} and REG["R7_rules"]["Y6"]["needs"] == ["Y4's needs", "B1's closes"]
    parent = json.loads((ROOT / REG["parents"]["registry"]).read_text(encoding="utf-8"))
    assert parent["rules"]["B1"]["definition"].startswith("Score: P(d-21) / P(d-252) - 1.") and x.B1_BACK == 252 and "carried over a session it did not trade" in parent["track_b"]["lags"]
    said = {r: [s for s in REG["R7_rules"][r]["excluded"]] for r in x.RULES}
    assert said == {r: [f"SIC {a} to {b}" for a, b in x.SIC_OUT[r]] for r in x.RULES}


def test_g2_every_input_of_a_company_that_states_all():
    states, b = x.inputs(company(), D(2012, 6, 29), [], FULL)
    assert b.last.period == "20111231" and all(states[n] in rf.HAS for n in x.INPUTS), {n: s for n, s in states.items() if s not in rf.HAS}
    assert all(x.complete(states, r) for r in x.RULES)
    none, b = x.inputs(company(), D(2013, 3, 29), [], FULL)                                  # 454 days after the balance sheet
    assert b is None and x.complete(none, "Y5") is False and none["closes_37"] == rf.VALUE and none["assets"] == rf.MISSING


def test_g2_one_field_takes_its_rules_with_it():
    lost = lambda *tags, closes=FULL, **k: [r for r in x.RULES if not x.complete(x.inputs(company(**dict.fromkeys(tags)), D(2012, 6, 29), [], closes)[0], r)]  # noqa: E731
    assert lost("GrossProfit") == ["Y3", "Y4", "Y6"] and lost("DebtCurrent") == ["Y1", "Y2"] and lost("PreferredStockValue") == ["Y1", "Y2", "Y3"]
    assert lost("StockIssuedDuringPeriodValueNewIssues") == ["Y3"] and lost("CommonStockDividendsPerShareDeclared") == ["Y5"] and lost("shares") == ["Y1", "Y2", "Y3", "Y5"]
    assert lost(closes=x.Closes(36, True, True)) == ["Y5"] and lost(closes=x.Closes(12, True, True)) == ["Y5"] and lost(closes=x.Closes(37, False, True)) == ["Y1", "Y2", "Y3"]
    assert lost(closes=x.Closes(37, True, False)) == ["Y6"] == lost(closes=x.Closes(37, True))                                # B1's own two prices, not month ends
    states = [x.inputs(company(**dict.fromkeys(t)), D(2012, 6, 29), [], FULL)[0] for t in ((), ("DebtCurrent",), ("PreferredStockValue", "MinorityInterest"))]
    got = x.losses(states, "Y2")
    assert got["preferred"] == {"alone": 0, "among_others": 1} == got["minority"] and got["debt_total"] == {"alone": 1, "among_others": 0} and got["cash"] == {"alone": 0, "among_others": 0}


def test_g2_b1_reads_two_prices_counted_in_sessions():
    """ChatGPT, 22 Dec 2026, on b65d70bc: thirteen month ends are not the parent's P(d-21) and P(d-252)."""
    sessions = [D(2011, 1, 3) + dt.timedelta(days=n) for n in range(400)]
    d = sessions[300]
    assert x.b1_closes(sessions[48], sessions, d) and x.b1_closes(sessions[0], sessions, d) and not x.b1_closes(sessions[49], sessions, d)
    assert not x.b1_closes(None, sessions, d) and not x.b1_closes(sessions[0], sessions, sessions[251]) and x.b1_closes(sessions[0], sessions, sessions[252])
    assert not x.b1_closes(sessions[0], sessions, d + dt.timedelta(days=1000)) and not x.b1_closes(sessions[0], sessions[:300] + sessions[301:], d)      # no session of the calendar


def test_g3_monthly_share_counts_are_carried_forward_and_never_back():
    assert x.month_ends(D(2012, 3, 30), 3) == [D(2012, 2, 29), D(2012, 1, 31), D(2011, 12, 31)]
    young = company(years=4)
    young.sets = {k: v for k, v in young.sets.items() if k[0] >= "20101231"}                 # the first count was known on 1 March 2011
    assert x.inputs(young, D(2013, 1, 31), [], FULL)[0]["shares_25"] == rf.MISSING
    assert x.inputs(company(years=5), D(2013, 1, 31), [], FULL)[0]["shares_25"] == rf.VALUE
    # a split whose ratio no pair of filings confirms leaves every month before it open
    assert x.inputs(company(), D(2012, 6, 29), [rf.Split(D(2012, 5, 1), N(2))], FULL)[0]["shares_25"] == rf.AMBIGUOUS


def test_g3_nothing_filed_later_touches_a_day():
    """Sixty invented filers with amendments, quarters, a transition and splits: every input from all that is on file, and from what was known by the day."""
    import random
    draw = random.Random(20261222)
    differ = 0
    for _n in range(60):
        got = [f for k in company(years=4).sets.values() for f in k]
        for f in list(got):
            y = int(f.period[:4])
            v = draw.choice((100, 100, 110, 200))
            if draw.random() < 0.5:
                got.append(f._replace(adsh=f.adsh + "x", form="10-K/A", known=f.known + dt.timedelta(days=draw.randint(20, 300)), accepted=f"{f.known + dt.timedelta(days=19)} 09:00:00.0",
                                      facts=(SH(v, f.period), fact("Assets", 900 + v, f.period))))
            for q, end in ((1, f"{y}0331"), (2, f"{y}0630"), (3, f"{y}0930")):
                if draw.random() < 0.7:
                    day = rf.date_of(end) + dt.timedelta(days=draw.randint(25, 50))
                    kind = "10-QT" if draw.random() < 0.04 else "10-Q"
                    rows = [fact("Assets", 900 + q, end), SH(v, end), SH(draw.choice((v, 100)), f"{y - 1}1231"), fact("OperatingIncomeLoss", 20 * q, end, q), fact("OperatingIncomeLoss", 19 * q, rf.back(end, 12), q)]
                    got.append(filing(f"{y}q{q}", kind, end, day, rows, accepted=f"{day - dt.timedelta(days=1)} 16:00:00.0"))
        splits = [rf.Split(D(draw.randint(2009, 2012), draw.randint(1, 12), 15), N(draw.choice((2, 2, "0.5", 3)))) for _s in range(draw.randint(0, 2))]
        for at in (D(2010, 6, 30), D(2011, 3, 31), D(2011, 9, 30), D(2012, 4, 30), D(2012, 8, 31)):
            everything, then = (x.inputs(rf.Issuer(fs), at, ss, FULL)[0] for fs, ss in ((got, splits), ([f for f in got if f.known <= at], [s for s in splits if s.day <= at])))
            assert everything == then
            differ += everything != x.inputs(rf.Issuer(got), D(2012, 12, 31), splits, FULL)[0]
    assert differ > 100                                                                       # the days are not all alike


def test_g3_dividends_one_way_in_a_year():
    paid = lambda **k: {"declared": rf.NONE, "paid": rf.NONE, "in_all": rf.NONE, **k}  # noqa: E731
    yes, zero = rf.got(N(5)), rf.got(N(0))
    assert x._dividends(paid(paid=yes), rf.NONE) == rf.VALUE and x._dividends(paid(in_all=yes), rf.NONE) == rf.MISSING and x._dividends(paid(in_all=yes), yes) == rf.VALUE
    assert x._dividends(paid(in_all=zero), rf.NONE) == rf.ZERO and x._dividends(paid(declared=rf.Got(rf.AMBIGUOUS), paid=yes), yes) == rf.AMBIGUOUS


def test_g4_who_is_out():
    no = x.Outside(False, False)
    assert [x.excluded(r, 6021, no) for r in x.RULES] == ["sic", "sic", "sic", "sic", None, "sic"] and [x.excluded(r, 4911, no) for r in x.RULES] == ["sic"] + [None] * 5
    assert x.excluded("Y5", 3674, x.Outside(True, True)) == "depositary" and x.excluded("Y5", None, x.Outside(False, True)) == "foreign" and x.excluded("Y1", None, no) is None
    assert x.is_depositary(["American Depositary Shares"], None) and x.is_depositary(["ADS"], None) and x.is_depositary([], 8880)
    assert not x.is_depositary(["Common Stock", "Class A Common", "Heads"], 3674)


def rows(stays, exits, sector="Industrials", tag="", ok=True):
    """(number, complete) of each group."""
    out = [x.Member(f"s{tag}{sector}{n}", "stays", sector, n < stays[1]) for n in range(stays[0])]
    return out + [x.Member(f"e{tag}{sector}{n}", "exits", sector, n < exits[1]) for n in range(exits[0])]


F = D(2012, 6, 29)


def one(members, observed=True):
    return x.judge({F: members}, {F} if observed else set())[F]


def test_g5_a_month_passes_when_all_four_lines_hold():
    assert one(rows((100, 60), (20, 12))).word == "pass" and one(rows((100, 59), (20, 12))).word == "fail" and one(rows((100, 60), (20, 11))).word == "fail"
    assert one(rows((100, 70), (20, 12))).word == "pass" and one(rows((100, 71), (20, 12))).word == "fail"                  # 10 points, and 11
    assert one(rows((100, 60), (20, 12)), observed=False).word == "unassessed"
    five = [m for n, s in enumerate("ABCDE") for m in rows((20, 20 if n < 4 else 10), (4, 4), s)]
    got = one(five)
    assert (got.word, got.sectors_ok, got.sectors_n, got.exits) == ("pass", 4, 5, (20, 20))                                  # 80 % of the sectors
    assert one([m for n, s in enumerate("ABCD") for m in rows((20, 20 if n < 3 else 8), (5, 5), s)]).word == "fail"          # 75 %
    small = one(rows((100, 80), (20, 16)) + rows((9, 0), (0, 0), "Tiny") + [x.Member("n", "stays", None, True)])
    assert (small.word, small.sectors_n) == ("pass", 1)                                                                       # nine members are no sector


def test_g6_few_exits_are_counted_over_the_year():
    """Both groups over the observed months of the calendar year, and 20 different leaving securities."""
    year = {D(2012, m, 28): rows((100, 70), (2, 2), tag=str(m)) for m in range(1, 13)}
    got = x.judge(year, set(year))
    assert {m.word for m in got.values()} == {"fail"} and got[D(2012, 5, 28)].exits == (24, 24) and got[D(2012, 5, 28)].pooled       # 100 % against 70 %
    year = {D(2012, m, 28): rows((100, 70), (2, 1 + (m % 2)), tag=str(m)) for m in range(1, 13)}
    got = x.judge(year, set(year))
    assert {m.word for m in got.values()} == {"pass"} and got[D(2012, 5, 28)].exits == (24, 18) and got[D(2012, 5, 28)].stays == (1200, 840)
    assert {m.word for m in x.judge(year, {f for f in year if f.month <= 9}).values()} == {"unassessed"}                      # 18 leave in the observed months
    same = {D(2012, m, 28): rows((100, 70), (2, 1 + (m % 2))) for m in range(1, 13)}                                         # the same two, twelve times
    assert {m.word for m in x.judge(same, set(same)).values()} == {"unassessed"}
    # a month with 20 of its own does not pool
    mixed = {**year, D(2012, 6, 28): rows((100, 60), (20, 12))}
    assert not x.judge(mixed, set(mixed))[D(2012, 6, 28)].pooled


def test_g6_a_security_is_a_member_once():
    """ChatGPT, on b65d70bc: one leaving security told twice among 19 made a month of 20 exits."""
    nineteen = rows((100, 60), (19, 12))
    assert one(nineteen).word == "unassessed"
    import pytest
    with pytest.raises(ValueError, match="twice among the members"):
        one(nineteen + [nineteen[-1]])


def test_g7_the_start_of_a_rule_and_the_common_one():
    # p passes, f fails; u is unassessed because its twelve months are not over, n because its year has too few that leave
    w = lambda c: x.Month({"p": "pass", "f": "fail"}.get(c, "unassessed"), x.Tally(0, 0), x.Tally(0, 0), c == "n", 0, 0, c != "u")  # noqa: E731
    fs = months(D(2010, 1, 1), 140)
    line = lambda text: {f: w(c) for f, c in zip(fs, text)}  # noqa: E731
    good = line("f" * 5 + "p" * 130 + "u" * 5)
    start = lambda a, b: x.start(a, b, fs)  # noqa: E731
    assert start(good, good) == fs[5] and start(good, line("f" * 9 + "p" * 126 + "u" * 5)) == fs[9]
    assert start(line("p" * 50 + "n" + "p" * 84 + "u" * 5), good) == fs[51] and start(line("p" * 134 + "f" + "u" * 5), good) is None
    assert start(line("u" * 140), good) is None and start(line("u" * 140), line("u" * 140)) is None
    # ChatGPT, on 881f3758: the months that wait for their follow-up end a run without breaking it; a month that is fully observed and
    # has no verdict breaks it, in one universe or in both
    assert start(good, line("f" * 5 + "p" * 130 + "n" + "u" * 4)) is None and start(line("f" * 5 + "p" * 130 + "n" * 5), line("f" * 5 + "p" * 130 + "n" * 5)) is None
    assert start(line("p" * 135 + "f" + "u" * 4), line("p" * 135 + "n" + "u" * 4)) is None and start(line("p" * 136 + "u" * 4), line("p" * 135 + "n" + "u" * 4)) is None
    assert start(line("p" * 135 + "f" + "p" * 2 + "u" * 2), line("p" * 135 + "n" + "p" * 2 + "u" * 2)) == fs[136]
    assert start(line("p" * 135 + "f" + "u" * 4), line("p" * 135 + "u" * 5)) is None        # observed in one universe is observed
    broken = {r: (line("p" * 120 + "f" + "u" * 19), line("p" * 120 + "n" + "u" * 19)) for r in x.RULES}
    assert {start(*u) for u in broken.values()} == {None} and x.common({r: start(*u) for r, u in broken.items()}, broken, fs)["all"] == {"start": None, "months": 0, "enough": False}
    assert x.common(dict.fromkeys(x.RULES, fs[0]), broken, fs)["all"] == {"start": fs[0], "months": 120, "enough": False}       # whatever start it is handed
    waits = {r: (line("p" * 120 + "u" * 20), line("p" * 120 + "u" * 20)) for r in x.RULES}
    assert x.common({r: start(*u) for r, u in waits.items()}, waits, fs)["all"] == {"start": fs[0], "months": 120, "enough": True}
    late = line("f" * 14 + "p" * 121 + "u" * 5)
    six = lambda other: {r: (other, other) if r == "Y2" else (good, good) for r in x.RULES}  # noqa: E731
    starts = lambda judged: {r: start(*u) for r, u in judged.items()}  # noqa: E731
    got = x.common(starts(six(late)), six(late), fs)
    assert got["all"] == {"start": fs[14], "months": 121, "enough": True} and got["never"] == []
    later = line("f" * 16 + "p" * 119 + "u" * 5)
    assert x.common(starts(six(later)), six(later), fs)["all"] == {"start": fs[16], "months": 119, "enough": False}
    never = line("f" * 140)
    none = x.common(starts(six(never)), six(never), fs)
    assert none["all"]["start"] is None and none["never"] == ["Y2"] and none["those_that_start"] == {"start": fs[5], "months": 130, "enough": True}


def test_g7_the_months_are_the_registered_ones_and_the_rules_are_six():
    """ChatGPT, on b65d70bc: 121 months with one left out still counted 120 in a row; one rule alone was enough for all."""
    import pytest
    w = x.Month("pass", x.Tally(0, 0), x.Tally(0, 0), False, 0, 0)
    fs = months(D(2010, 1, 1), 121)
    whole = {f: w for f in fs}
    holed = {f: w for f in fs if f != fs[60]}                                                # one month is not there
    six = lambda u: {r: (u, u) for r in x.RULES}  # noqa: E731
    assert x.start(whole, whole, fs) == fs[0] and x.common(dict.fromkeys(x.RULES, fs[0]), six(whole), fs)["all"] == {"start": fs[0], "months": 121, "enough": True}
    assert x.start(holed, holed, fs) == fs[61] and x.start(whole, holed, fs) == fs[61]
    assert x.common(dict.fromkeys(x.RULES, fs[0]), six(holed), fs)["all"] == {"start": fs[0], "months": 60, "enough": False}
    one_holed = {**six(whole), "Y4": (whole, holed)}
    assert x.common(dict.fromkeys(x.RULES, fs[0]), one_holed, fs)["all"]["months"] == 60
    for bad in (fs[:60] + fs[61:], fs + [fs[5]], [D(2010, 1, 29), D(2010, 1, 31)]):          # the list itself with a hole, a month twice
        with pytest.raises(ValueError, match="one a calendar month in a row"):
            x.start(whole, whole, bad)
    with pytest.raises(ValueError, match="not registered"):
        x.start({**whole, D(2030, 1, 31): w}, whole, fs)
    for starts, judged in (({"Y1": fs[0]}, {"Y1": (whole, whole)}), (dict.fromkeys(x.RULES, fs[0]), {"Y1": (whole, whole)}), ({**dict.fromkeys(x.RULES, fs[0]), "Y7": fs[0]}, six(whole))):
        with pytest.raises(ValueError, match="all six rules"):
            x.common(starts, judged, fs)


def test_g8_the_lines_are_the_registers():
    gates = REG["R8_gates"]
    assert "At least 60 % of the stays" in gates["month_passes_for_a_rule"][0] and "10 percentage points" in gates["month_passes_for_a_rule"][2] and "80 %" in gates["month_passes_for_a_rule"][3]
    assert "fewer than 20 exits" in gates["few_exits"] and "120 months" in gates["common_start"] and (x.FEW, x.RUN_LEAST, x.SECTOR_LEAST) == (20, 120, 10) and G
