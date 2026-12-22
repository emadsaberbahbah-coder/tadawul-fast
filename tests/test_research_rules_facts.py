"""scripts/research_rules_facts.py 1.0.0 - R6 of study Y's registry on invented companies: known answers, by hand."""
import datetime as dt
import sys
from decimal import Decimal as N
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "scripts")]

import research_rules_facts as x  # noqa: E402

D = dt.date
G = "us-gaap/2011"


def fact(tag, value, ddate="20111231", qtrs=0, uom="USD", segments=None, version=G):
    return x.Fact(tag, version, ddate, qtrs, uom, segments, None if value is None else N(str(value)))


def filing(n, form="10-K", period="20111231", known=D(2012, 3, 1), facts=(), statements=(), sic=3674, accepted=None):
    return x.Filing(f"a{n}", form, period, accepted or f"{known} 08:00:00.0", known, sic, tuple(facts), tuple(statements))


def books(*filings, day=D(2012, 6, 29)):
    return x.Issuer(filings).books(day)


def test_f1_month_ends():
    assert x.back("20120331", 1) == "20120229" and x.back("20111231", 12) == "20101231" and x.back("20120229", 12) == "20110228" and x.back("20120131", 1) == "20111231"
    assert x.month("20120131") - x.month("20111231") == 1


YEAR = filing(1, facts=[fact("Assets", 1000), fact("Assets", 900, "20101231"), fact("OperatingIncomeLoss", 100, qtrs=4), fact("OperatingIncomeLoss", 80, "20101231", 4),
                        fact("CashAndCashEquivalentsAtCarryingValue", 0)])
Q1 = filing(2, "10-Q", "20120331", D(2012, 5, 10), [fact("Assets", 1100, "20120331"), fact("OperatingIncomeLoss", 30, "20120331", 1), fact("OperatingIncomeLoss", 20, "20110331", 1)])
Q2 = filing(3, "10-Q", "20120630", D(2012, 8, 10), [fact("OperatingIncomeLoss", 70, "20120630", 2), fact("OperatingIncomeLoss", 45, "20110630", 2), fact("OperatingIncomeLoss", 40, "20120630", 1)])
OP = x.by_tag(x.FLOWS["operating_income"])
REV = x.by_tag(x.REVENUE)


def test_f2_a_report_is_in_force_from_its_day_and_for_400_days():
    assert books(YEAR, day=D(2012, 2, 29)) is None and books(YEAR, day=D(2012, 3, 1)).last.period == "20111231"
    assert books(YEAR, day=D(2013, 2, 3)).last.period == "20111231" and books(YEAR, day=D(2013, 2, 4)) is None           # 400 and 401 days
    b = books(YEAR, Q1)
    assert (b.last.period, b.last.annual, b.year.period) == ("20120331", False, "20111231")
    assert b.instant("assets") == ("value", N(1100), "Assets") and x.instant(b.year, "cash", "20111231").state == x.ZERO
    assert b.instant("cash") == x.NONE and books(filing(9, "20-F")) is None


def test_f2_the_400_days_hold_for_the_balance_sheet_that_is_used():
    """ChatGPT, 22 Dec 2026: a recent 10-Q made an old fiscal year eligible."""
    q3 = filing(4, "10-Q", "20120930", D(2012, 11, 9), [fact("Assets", 1200, "20120930"), fact("OperatingIncomeLoss", 80, "20120930", 3), fact("OperatingIncomeLoss", 60, "20110930", 3)])
    b = books(YEAR._replace(facts=YEAR.facts + (SH(100), SH(90, "20101231"), fact("StockIssuedDuringPeriodValueNewIssues", 5, qtrs=4))), q3, day=D(2013, 2, 4))
    assert b.instant("assets").value == 1200 and b.trailing(OP).value == 100 + 80 - 60 and b.year.period == "20111231" and b.annual is None
    assert b.yearly(OP, 2) == [x.NONE] * 2 and b.year_ends("assets", 2) == [x.NONE] * 2 and b.issued() == x.NONE
    basis = x.Basis(D(2013, 2, 4), [], b.reports)
    assert x.two_year_ends(b, basis) == [x.NONE] * 2 and x.latest_count(b.reports, basis) == x.NONE                       # the latest count is of 2011
    assert x.latest_count(b.reports, x.Basis(D(2013, 2, 1), [], b.reports)).value == 100


def test_f3_a_trailing_year():
    assert books(YEAR).trailing(OP) == ("value", N(100), "OperatingIncomeLoss")
    assert books(YEAR, Q1).trailing(OP).value == 100 + 30 - 20 and books(YEAR, Q1, Q2, day=D(2012, 9, 28)).trailing(OP).value == 100 + 70 - 45
    # without last year's part of the year: four quarters in a row, else nothing
    alone = Q1._replace(facts=Q1.facts[:2])
    assert books(YEAR, alone).trailing(OP) == x.NONE
    rest = [filing(10 + n, "10-Q", p, D(2011, 5, 10), [fact("OperatingIncomeLoss", v, p, 1)]) for n, (p, v) in enumerate((("20110630", 25), ("20110930", 26), ("20111231", 27)))]
    assert books(YEAR, alone, *rest).trailing(OP).value == 30 + 25 + 26 + 27
    assert books(YEAR, alone, *rest[:2]).trailing(OP) == x.NONE


def test_f3_one_tag_in_all_terms_and_the_first_one_wins():
    rev, cost = x.REVENUE, "CostOfRevenue"
    year = YEAR._replace(facts=(fact(rev[0], 500, qtrs=4), fact(rev[1], 480, qtrs=4)))
    q = Q1._replace(facts=(fact(rev[1], 130, "20120331", 1), fact(rev[1], 100, "20110331", 1)))
    assert books(year).trailing(REV) == ("value", N(500), rev[0]) and books(year, q).trailing(REV) == ("value", N(510), rev[1])
    mixed = Q1._replace(facts=(fact(rev[2], 130, "20120331", 1), fact(rev[2], 100, "20110331", 1)))
    assert books(year, mixed).trailing(REV) == x.NONE                                       # the year has no such tag
    # gross profit as printed, or revenue less cost
    gp = YEAR._replace(facts=(fact(rev[0], 500, qtrs=4), fact(cost, 300, qtrs=4)))
    assert books(gp).gross_trailing().value == 200 and books(gp._replace(facts=gp.facts + (fact("GrossProfit", 210, qtrs=4),))).gross_trailing().value == 210
    assert books(gp._replace(facts=gp.facts[:1])).gross_trailing() == x.NONE
    part = lambda r, c, d="20120331": (fact(rev[0], r, d, 1), fact(cost, c, d, 1))  # noqa: E731
    assert books(gp, Q1._replace(facts=part(130, 70) + part(100, 60, "20110331"))).gross_trailing().value == 200 + 60 - 40
    assert books(gp, Q1._replace(facts=part(130, 70) + (fact(rev[1], 100, "20110331", 1), fact(cost, 60, "20110331", 1)))).gross_trailing() == x.NONE     # another tag last year


def test_f3_revenue_and_its_cost_are_of_one_filing():
    """ChatGPT, 22 Dec 2026: revenue of one filing less the cost of another was gross profit."""
    rev, cost = fact("Revenues", 500, qtrs=4), fact("CostOfRevenue", 300, qtrs=4)
    one, fix = YEAR._replace(facts=(rev,)), filing(7, "10-K/A", "20111231", D(2012, 4, 2), [cost])
    assert books(one, fix).gross_trailing() == x.NONE and books(one, fix).gross_yearly(1) == [x.NONE]
    both = fix._replace(facts=(rev._replace(value=N(490)), cost))
    assert books(one, both).gross_trailing().value == 190 and books(one, both).gross_yearly(1)[0].value == 190
    was = filing(20, period="20101231", known=D(2011, 3, 1), facts=[fact("Revenues", 400, "20101231", 4), fact("CostOfRevenue", 250, "20101231", 4)])
    b = books(was, both._replace(form="10-K", known=D(2012, 3, 1)))
    assert [g.value for g in b.gross_yearly(2)] == [190, 150]                                # the year before by its own report, both of that one
    cut = fix._replace(adsh="a21", period="20101231", known=D(2011, 5, 2), facts=(fact("Revenues", 390, "20101231", 4),))
    assert books(was, cut, both).gross_yearly(2) == [x.Got("value", N(190), "Revenues+CostOfRevenue"), x.NONE]


def test_f2_of_two_reports_for_one_date_the_later_accepted():
    """ChatGPT, 22 Dec 2026, on 8be57ea9: the annual one stood first whatever its hour."""
    noon = YEAR._replace(accepted="2012-03-01 12:00:00.0")
    q = lambda clock, *more: filing(8, "10-Q", "20111231", D(2012, 3, 1), [fact("Assets", 1010), *more], accepted=f"2012-03-01 {clock}")  # noqa: E731
    assert books(noon, q("15:00:00.0")).instant("assets").value == 1010 and books(noon, q("11:59:59.0")).instant("assets").value == 1000
    b = books(noon, q("15:00:00.0"))
    assert b.trailing(OP).value == 100 and b.year.annual and not b.last.annual               # the year is the annual report's all the same
    fix = filing(7, "10-K/A", "20111231", D(2012, 4, 2), [fact("Assets", 1020)])
    silent = fix._replace(facts=(fact("Assets", 5, "20091231"),))
    assert books(noon, q("15:00:00.0"), fix).instant("assets").value == 1020 and books(noon, q("15:00:00.0"), silent).instant("assets").value == 1010
    # an amendment of an original that was filed anew after it does not reach over the new one
    anew = YEAR._replace(adsh="a9", known=D(2012, 5, 1), accepted="2012-04-30 08:00:00.0")
    assert books(noon, fix, anew).instant("assets").value == 1000


def test_f3_a_transition_period_is_no_year():
    kt = filing(5, "10-KT", "20120331", D(2012, 5, 20), [fact("OperatingIncomeLoss", 30, "20120331", 1), fact("Assets", 1, "20120331")])
    b = books(YEAR, kt)
    assert b.last.period == "20120331" and b.year.period == "20111231" and b.trailing(OP) == x.NONE
    # ChatGPT, 22 Dec 2026: with last year's three months in the report it was 100 + 30 - 20
    full = kt._replace(facts=kt.facts + (fact("OperatingIncomeLoss", 20, "20110331", 1),))
    assert books(YEAR, full).trailing(OP) == x.NONE and books(YEAR, full._replace(form="10-K")).trailing(OP) == x.NONE      # a 10-K of three months is one as well
    eleven = kt._replace(period="20121130", known=D(2013, 2, 1), facts=(fact("OperatingIncomeLoss", 95, "20121130", 4),))                   # eleven months round to four quarters
    assert books(YEAR, eleven, day=D(2013, 3, 1)).trailing(OP) == x.NONE and books(YEAR, eleven, day=D(2013, 3, 1)).year.period == "20111231"
    part = full._replace(form="10-QT", facts=full.facts + (fact("Assets", 5, "20120331"),))
    assert books(YEAR, part).trailing(OP) == x.NONE and books(YEAR, part._replace(form="10-Q")).trailing(OP).value == 110
    b = books(YEAR, kt._replace(period="20121231", known=D(2013, 3, 1), facts=(fact("OperatingIncomeLoss", 95, "20121231", 4),)), day=D(2013, 3, 28))
    assert b.trailing(OP) == x.NONE and b.year.period == "20111231"                          # a 10-KT is none even of twelve months
    singles = [fact("OperatingIncomeLoss", 20 + n, d, 1) for n, d in enumerate(("20130228", "20121130", "20120831", "20120531"))]
    after_odd = filing(60, "10-Q", "20130228", D(2013, 4, 10), singles)
    odd_year = eleven._replace(form="10-K")
    assert books(YEAR, after_odd, day=D(2013, 4, 30)).trailing(OP).value == 86 and books(YEAR, odd_year, after_odd, day=D(2013, 4, 30)).trailing(OP) == x.NONE
    # ChatGPT, on 7ba332b2: a 10-QT for January, and a December with four quarters eleven months after it
    jan = filing(61, "10-QT", "20120131", D(2012, 3, 10), [fact("OperatingIncomeLoss", 9, "20120131", 1)])
    dec = lambda end: filing(62, "10-K", end, D(2013, 3, 1), [fact("OperatingIncomeLoss", 99, end, 4)])  # noqa: E731
    b = books(YEAR, jan, dec("20121231"), day=D(2013, 3, 28))
    assert b.trailing(OP) == x.NONE and b.year.period == "20111231" and b.changed == "20121231"
    assert books(YEAR, jan, dec("20130131"), day=D(2013, 3, 28)).trailing(OP).value == 99      # twelve
    for n, there in ((11, False), (13, False), (12, True)):                                  # and so do thirteen; no form has to say so
        end = x.back("20131231", 24 - n)
        b = books(YEAR, kt._replace(form="10-K", period=end, known=D(2013, 3, 1), facts=(fact("OperatingIncomeLoss", 95, end, 4),)), day=D(2013, 3, 28))
        assert (b.trailing(OP).state == x.VALUE, b.year.period) == (there, end if there else "20111231"), n
    # after it: not with one quarter or three, with four in a row; or with the next full year
    q = lambda n, p, v, was=None: filing(40 + n, "10-Q", p, D(2012, 6, 1) + dt.timedelta(days=90 * n), [fact("OperatingIncomeLoss", v, p, 1), fact("OperatingIncomeLoss", was or v, x.back(p, 12), 1)])  # noqa: E731
    after = [q(n, p, v) for n, (p, v) in enumerate((("20120630", 21), ("20120930", 22), ("20121231", 23)), 1)]
    for n in (1, 2, 3):
        assert books(YEAR, full, *after[:n], day=D(2013, 3, 29)).trailing(OP) == x.NONE
    year = filing(50, "10-K", "20130331", D(2013, 6, 3), [fact("OperatingIncomeLoss", 90, "20130331", 4)])
    assert books(YEAR, full, *after, year._replace(facts=(fact("OperatingIncomeLoss", 24, "20130331", 1), fact("Assets", 1, "20130331"))), day=D(2013, 6, 28)).trailing(OP) == x.NONE
    assert books(YEAR, full, *after, q(4, "20130331", 24), day=D(2013, 6, 28)).trailing(OP).value == 21 + 22 + 23 + 24
    b = books(YEAR, full, *after, year, day=D(2013, 6, 28))
    assert b.trailing(OP).value == 90 and b.before is None
    assert books(YEAR, full, *after, year, q(5, "20130630", 30, 21), day=D(2013, 9, 27)).trailing(OP).value == 90 + 30 - 21
    # ChatGPT, 22 Dec 2026, on 8be57ea9: an annual report for March that gives assets alone does not say how long its period was
    silent = filing(5, "10-K", "20120331", D(2012, 5, 20), [fact("Assets", 1, "20120331")])
    assert books(YEAR, silent, Q2, day=D(2012, 9, 28)).trailing(OP) == x.NONE and books(YEAR, Q2, day=D(2012, 9, 28)).trailing(OP).value == 125
    odd = filing(6, "10-Q", "20120229", D(2012, 5, 10), [fact("OperatingIncomeLoss", 30, "20120229", 1)])
    assert books(YEAR, odd).trailing(OP) == x.NONE                                          # two months after the year: no quarter of it


def test_f4_an_amendment_replaces_what_it_states_from_its_own_day_on():
    fix = filing(7, "10-K/A", "20111231", D(2012, 4, 2), [fact("OperatingIncomeLoss", 90, qtrs=4), fact("Liabilities", None)])
    b = books(YEAR, fix)
    assert b.trailing(OP).value == 90 and b.instant("assets").value == 1000 and (b.year.of[("Assets", "20111231", 0, "USD", None)], b.year.known) == ("a1", D(2012, 3, 1))
    assert books(YEAR, fix, day=D(2012, 3, 30)).trailing(OP).value == 100
    again = fix._replace(adsh="a8", known=D(2012, 5, 1), facts=(fact("OperatingIncomeLoss", 95, qtrs=4),))
    assert books(YEAR, again, fix).trailing(OP).value == 95                                 # the last one that states it, whatever the order on file
    twice = YEAR._replace(adsh="a0", accepted="2012-03-01 07:00:00.0", facts=(fact("OperatingIncomeLoss", 1, qtrs=4),))
    assert books(twice, YEAR).trailing(OP).value == 100                                     # of two for one date the later accepted
    assert books(fix).trailing(OP).value == 90                                              # its original is not on file


def test_f5_only_the_taxonomys_tags_and_one_value_each():
    own = YEAR._replace(facts=(fact("OperatingIncomeLoss", 5, qtrs=4, version="a1"), fact("NetIncomeLoss", 7, qtrs=4)))
    assert books(own).trailing(OP) == x.NONE
    two = YEAR._replace(facts=YEAR.facts + (fact("Assets", 1001, version="ifrs/2011"),))
    assert books(two).instant("assets").state == x.AMBIGUOUS
    same = YEAR._replace(facts=YEAR.facts + (fact("Assets", 1000, version="ifrs/2011"), fact("Assets", 3, uom="EUR"), fact("Assets", 4, segments="Segments=Chips;")))
    assert books(same).instant("assets").value == 1000


def test_f6_debt_equity_and_their_parts():
    def of(*facts):
        b = books(YEAR._replace(facts=tuple(facts) + (fact("NetIncomeLoss", 7, qtrs=4),)))
        return b.instant
    get = of(fact("LongTermDebtNoncurrent", 50), fact("LongTermDebtCurrent", 5), fact("ShortTermBorrowings", 0))
    assert get("debt_short")[:2] == ("value", N(5)) and get("debt_total")[:2] == ("value", N(55))
    assert of(fact("LongTermDebtNoncurrent", 50), fact("LongTermDebtCurrent", 5))("debt_total") == x.NONE                  # borrowings nobody spoke of
    assert of(fact("DebtCurrent", 9), fact("LongTermDebtCurrent", 5))("debt_short").value == 9
    assert of(fact("DebtLongtermAndShorttermCombinedAmount", 70), fact("DebtCurrent", 9))("debt_total").value == 70
    whole = fact("StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest", 100)
    assert of(whole, fact("MinorityInterest", 8))("equity").value == 92 and of(whole)("equity") == x.NONE and of(whole, fact("StockholdersEquity", 91))("equity").value == 91


def test_f7_fiscal_years():
    was = filing(20, period="20101231", known=D(2011, 3, 1), facts=[fact("Assets", 880, "20101231"), fact("Assets", 700, "20091231"), fact("NetIncomeLoss", 3, "20101231", 4)])
    now = YEAR._replace(facts=YEAR.facts + (fact("NetIncomeLoss", 9, qtrs=4), fact("NetIncomeLoss", 4, "20101231", 4)))
    b = books(was, now, Q1)
    assert [g.value for g in b.year_ends("assets", 3)] == [1000, 900, 700]                  # both of the last report, the third of the one before
    assert [g.value for g in b.flow_yearly("net_income", 2)] == [9, 4]
    assert books(now).year_ends("assets", 3)[2] == x.NONE
    old = was._replace(period="20091231")
    lean = YEAR._replace(facts=(fact("Assets", 1000), fact("NetIncomeLoss", 9, qtrs=4)))      # the last report gives its own year alone
    b = books(was, lean)
    assert [g.value for g in b.year_ends("assets", 3)] == [1000, 880, 700] and [g.value for g in b.flow_yearly("net_income", 2)] == [9, 3]
    assert books(old, now).before is None                                                   # the report before is of another year


BS = [("CashAndCashEquivalentsAtCarryingValue", 100), ("PropertyPlantAndEquipmentNet", 900), ("Assets", 1000), ("AccountsPayableCurrent", 60), ("AccruedLiabilitiesCurrent", 40), ("LiabilitiesCurrent", 100),
      ("DeferredRevenueNoncurrent", 50), ("Liabilities", 150), ("CommonStockValue", 1), ("RetainedEarningsAccumulatedDeficit", 849), ("StockholdersEquity", 850),
      ("LiabilitiesAndStockholdersEquity", 1000)]


def sheet(rows, unit=1, stmt="BS", qtrs=0, own=(), brackets=()):
    lines = tuple(x.Line(n, t, "own" if t in own else G, t in brackets) for n, (t, _v) in enumerate(rows, 1))
    facts = tuple(fact(t, None if v is None else v * unit, qtrs=qtrs, version="own" if t in own else G) for t, v in rows)
    return x.Statement(stmt, 2, lines, facts)


def zero(rows, item="debt_total", unit=1, more=(), **k):
    s = sheet(rows, unit, **k)
    items = [t for tags in x.INSTANTS.values() for t in tags]
    b = books(YEAR._replace(facts=tuple(f for f in s.facts if f.version == G and f.tag in items) + (fact("NetIncomeLoss", 7, qtrs=4), *more), statements=(s,)))
    return b.instant(item).state


def test_f8_a_zero_needs_a_statement_that_adds_up_without_a_line_that_could_hold_it():
    assert zero(BS) == zero(BS, "preferred") == zero(BS, "minority") == zero(BS, unit=1000) == x.PROVEN
    change = lambda tag, new: [(new if t == tag else t, v) for t, v in BS]  # noqa: E731
    assert zero(change("DeferredRevenueNoncurrent", "OtherLiabilitiesNoncurrent")) == x.MISSING                  # an other line could hold it
    assert zero(change("DeferredRevenueNoncurrent", "NotesPayable")) == x.MISSING
    assert zero(change("DeferredRevenueNoncurrent", "LongTermDebtNoncurrent"), "preferred") == x.PROVEN and zero(change("DeferredRevenueNoncurrent", "LongTermDebtNoncurrent")) == x.VALUE
    assert zero(BS, own={"DeferredRevenueNoncurrent"}) == x.MISSING                         # the filer's own line
    assert zero([(t, v + 5 if t == "AccruedLiabilitiesCurrent" else v) for t, v in BS]) == x.MISSING              # it does not add up
    assert zero([r for r in BS if r[0] != "DeferredRevenueNoncurrent"]) == x.MISSING
    assert zero([(t, None if t == "CommonStockValue" else v) for t, v in BS]) == x.MISSING  # a line without a value
    assert zero(BS[:-1]) == x.MISSING and zero(BS[3:]) == x.MISSING
    assert zero(BS + [("CommonStockSharesAuthorized", None)], brackets={"CommonStockSharesAuthorized"}) == x.PROVEN
    assert zero(BS + [("OwnNote", 5)], brackets={"OwnNote"}, own={"OwnNote"}) == x.PROVEN     # in brackets, and in no sum
    shift = lambda by: [(t, v + by if t == "RetainedEarningsAccumulatedDeficit" else v) for t, v in BS]  # noqa: E731
    assert zero(shift(1), unit=1000) == x.PROVEN and zero(shift(3), unit=1000) == x.MISSING  # units of rounding
    # an explicit zero needs none of it
    assert zero([("LongTermDebtNoncurrent", 0), ("DebtCurrent", 0)]) == x.ZERO
    # the caption of commitments has no amount; a line that prints 0 speaks of itself and not of what is in it
    more = lambda tag, v: BS[:7] + [(tag, v)] + BS[7:]  # noqa: E731
    assert zero(more("CommitmentsAndContingencies", None)) == zero(more("AccruedIncomeTaxesNoncurrent", 0)) == x.PROVEN
    assert zero(more("OtherLiabilitiesNoncurrent", 0)) == x.MISSING == zero(more("OtherLiabilitiesNoncurrent", None)) == zero(more("AccruedIncomeTaxesNoncurrent", None))
    # a contra line is taken off, on both sides
    below = BS[2:9] + [("RetainedEarningsAccumulatedDeficit", 869), ("TreasuryStockValue", 20), *BS[-2:]]
    plant = [("PropertyPlantAndEquipmentGross", 1300), ("AccumulatedDepreciationDepletionAndAmortizationPropertyPlantAndEquipment", 400)]
    assert zero(BS[:1] + plant + BS[1:2] + below) == x.PROVEN and zero(BS[:1] + plant + [("PropertyPlantAndEquipmentNet", 890)] + below) == x.MISSING


def test_f8_the_whole_statement_as_it_stands():
    """ChatGPT, 22 Dec 2026: assets of 900 against 1,000 still proved that there was no debt, and a debt of 10 that was known did too."""
    assert zero([(t, 900 if t == "Assets" else v) for t, v in BS]) == x.MISSING              # the two sides differ
    assert zero([(t, 90 if t.startswith("Cash") else v) for t, v in BS]) == x.MISSING        # the assets do not add up
    assert zero([(t, {"Assets": 900, "PropertyPlantAndEquipmentNet": 800}.get(t, v)) for t, v in BS]) == x.MISSING           # each side does, to another total
    known = (fact("LongTermDebtCurrent", 10),)
    assert zero(BS, "debt_short", more=known) == x.MISSING == zero(BS, "debt_long", more=known)                              # it is in one of the lines then
    seen = [(t, v) if t != "AccruedLiabilitiesCurrent" else (t, 30) for t, v in BS]
    seen.insert(4, ("LongTermDebtCurrent", 10))
    b = books(YEAR._replace(facts=(fact("LongTermDebtCurrent", 10), fact("NetIncomeLoss", 7, qtrs=4)), statements=(sheet(seen),)))
    assert [b.instant(i)[:2] for i in ("debt_long_current", "borrowings_short", "debt_short", "debt_long", "debt_total")] == [
        ("value", 10), (x.PROVEN, 0), ("value", 10), (x.PROVEN, 0), ("value", 10)]
    assert zero(BS, "debt_long", more=(fact("NotesPayable", 5),)) == x.MISSING and zero(BS, "preferred", more=(fact("PreferredStockSharesOutstanding", 5, uom="shares"),)) == x.MISSING
    assert zero(BS, "preferred", more=(fact("PreferredStockSharesAuthorized", 5, uom="shares"),)) == x.PROVEN
    lent = [("AvailableForSaleSecuritiesDebtSecuritiesCurrent", 100), *BS[1:]]               # debt of others, among the assets
    assert zero(lent) == x.PROVEN and zero(BS, more=(fact("AvailableForSaleSecuritiesDebtSecuritiesCurrent", 100),)) == x.MISSING
    # an amendment that changes a value of the statement, that prints it anew, or that prints another one
    first = YEAR._replace(facts=YEAR.facts[2:3], statements=(sheet(BS),))
    fix = filing(7, "10-K/A", "20111231", D(2012, 4, 2))
    now = lambda **k: books(first, fix._replace(**k)).instant("debt_total").state  # noqa: E731
    assert now() == x.PROVEN and now(facts=(fact("AccruedLiabilitiesCurrent", 41),)) == x.MISSING and now(facts=(fact("NotesPayable", 9),)) == x.MISSING
    changed = [(t, v - 5 if t == "DeferredRevenueNoncurrent" else v) for t, v in BS]
    assert now(statements=(sheet(changed),)) == x.MISSING and now(statements=(sheet(BS),)) == x.PROVEN and now(statements=(sheet(BS, own={"DeferredRevenueNoncurrent"}),)) == x.MISSING
    assert now(statements=(sheet(BS[:6]),)) == x.MISSING and now(statements=(sheet(BS), sheet(BS)._replace(report=9))) == x.MISSING             # without its total; twice


def test_f8_a_sum_takes_in_its_whole_section():
    """ChatGPT, 22 Dec 2026, on 8be57ea9: current liabilities of 40 under lines of 60 and 40 still added up."""
    now = lambda **k: [(t, k.get(t, v)) for t, v in BS]  # noqa: E731
    assert zero(now(LiabilitiesCurrent=40)) == x.MISSING == zero(now(Liabilities=50)) == zero(now(StockholdersEquity=847)) == zero(now(StockholdersEquity=1000))
    split = BS[:2] + [("AssetsNoncurrent", 900)] + BS[2:]
    assert zero(split) == x.MISSING                                                          # cash without a sum of its own stands before it
    split = [BS[0], ("AssetsCurrent", 100), BS[1], ("AssetsNoncurrent", 900), *BS[2:6], BS[6], ("LiabilitiesNoncurrent", 50), *BS[7:]]
    assert zero(split) == x.PROVEN and zero([(t, 90 if t == "AssetsCurrent" else v) for t, v in split]) == x.MISSING
    assert zero([(t, 150 if t == "LiabilitiesNoncurrent" else v) for t, v in split]) == x.MISSING
    # a sum with no line of its own above it is no sum, whatever it comes to: 500 of the rest under 500 current, and equity under a liability
    none = [("CashAndCashEquivalentsAtCarryingValue", 500), ("AssetsCurrent", 500), ("AssetsNoncurrent", 500), *BS[2:]]
    assert zero(none) == x.MISSING and zero(none[:2] + [("PropertyPlantAndEquipmentNet", 500)] + none[2:]) == x.PROVEN
    assert zero([*BS[:3], ("AccountsPayableCurrent", 500), ("StockholdersEquity", 500), BS[-1]]) == x.MISSING
    # without the sum of all liabilities the equity is still the equity's lines alone; with the part of others there are two sums
    bare = [r for r in BS if r[0] != "Liabilities"]
    assert zero(bare) == x.PROVEN and zero([(t, 900 if t == "StockholdersEquity" else v) for t, v in bare]) == x.MISSING
    others = BS[:9] + [("RetainedEarningsAccumulatedDeficit", 799), ("StockholdersEquity", 800), ("MinorityInterest", 50), (x.WITH_MINORITY, 850), BS[-1]]
    assert zero(others) == x.PROVEN and zero(others, "minority") == x.VALUE and zero([(t, 800 if t == x.WITH_MINORITY else v) for t, v in others]) == x.MISSING
    # what the parent's owners have and what all have differ: somebody else has a part, though no line says so
    assert zero(BS, "minority", more=(fact("StockholdersEquity", 850), fact(x.WITH_MINORITY, 900))) == x.MISSING
    assert zero(BS, "minority", more=(fact("StockholdersEquity", 850), fact(x.WITH_MINORITY, 850))) == x.PROVEN


CF = [("NetCashProvidedByUsedInOperatingActivities", 90), ("NetCashProvidedByUsedInInvestingActivities", -40), ("ProceedsFromStockOptionsExercised", 6),
      ("PaymentsForRepurchaseOfCommonStock", 26), ("NetCashProvidedByUsedInFinancingActivities", -20), ("CashAndCashEquivalentsPeriodIncreaseDecrease", 30)]


NO_SPLIT = x.Basis(D(2012, 6, 29), [], [])


def paid(rows, more=(), **k):
    s = sheet(rows, stmt="CF", qtrs=4, **k)
    return books(YEAR._replace(facts=tuple(more), statements=(s,))).dividends(NO_SPLIT)


def test_f9_dividends_apart_and_their_zero():
    b = books(YEAR._replace(facts=YEAR.facts + (fact("CommonStockDividendsPerShareDeclared", "0.40", qtrs=4, uom="USD/shares"), fact("PaymentsOfDividendsCommonStock", 12, qtrs=4))))
    got = b.dividends(NO_SPLIT)
    assert (got["declared"].value, got["paid"], got["in_all"].value) == (N("0.40"), x.NONE, 12)
    bare = books(YEAR._replace(facts=YEAR.facts + (fact("CommonStockDividendsPerShareCashPaid", "0.40", qtrs=4),)))
    assert bare.dividends(NO_SPLIT)["paid"] == x.NONE                                       # dollars are no dollars a share
    assert paid(CF)["in_all"].state == x.PROVEN
    first, rest = CF[0], CF[1:]
    for bad in ([(t, v + 5) if t == "ProceedsFromStockOptionsExercised" else (t, v) for t, v in CF], [("PaymentsOfDividends" if t.startswith("PaymentsFor") else t, v) for t, v in CF],
                [("ProceedsFromPaymentsForOtherFinancingActivities" if t.startswith("Proceeds") else t, v) for t, v in CF], [r for r in CF if "Investing" not in r[0]],
                [(first[0], 80), *rest], rest, CF[:-1], [(t, None if t.startswith("Proceeds") else v) for t, v in CF]):
        assert paid(bad)["in_all"] == x.NONE
    assert paid(CF, own={"ProceedsFromStockOptionsExercised"})["in_all"] == x.NONE == paid(CF + [("OwnLast", 1)], own={"OwnLast"})["in_all"]
    assert paid(CF, more=(fact("DividendsCommonStockCash", 3, qtrs=4),))["in_all"].state == x.AMBIGUOUS and paid(CF, more=(fact("DividendsReceivedX", 3, qtrs=4),))["in_all"].state == x.PROVEN
    abroad = CF[:-1] + [("EffectOfExchangeRateOnCashAndCashEquivalents", -7), (CF[-1][0], 23)]
    assert paid(abroad)["in_all"].state == x.PROVEN and paid(abroad[:-2] + abroad[-1:])["in_all"] == x.NONE


def test_f9_the_exchange_effect_and_the_parts_of_the_year():
    """ChatGPT, 22 Dec 2026, on 8be57ea9: 90 - 40 - 20 and an exchange effect of -7 were 30, also in the change that has the effect in it."""
    cash, wide = x.EXCHANGE
    change = lambda tag, v, *rates: paid(CF[:-1] + [(r, -7) for r in rates] + [(tag, v)])["in_all"].state  # noqa: E731
    short, long = CF[-1][0], "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecrease"
    for tag, rate, there in ((short, cash, True), (short + "ExcludingExchangeRateEffect", cash, False), (long + "IncludingExchangeRateEffect", wide, True),
                             (long + "ExcludingExchangeRateEffect", wide, False)):
        assert (change(tag, 23, rate), change(tag, 30, rate)) == ((x.PROVEN, x.MISSING) if there else (x.MISSING, x.PROVEN)), tag
        # ChatGPT, on 7ba332b2: with the effect on both kinds of cash printed, each change has its own in it and not the two
        assert (change(tag, 23, cash, wide), change(tag, 16, cash, wide)) == ((x.PROVEN if there else x.MISSING), x.MISSING), tag
    assert change(short, 23, wide) == x.MISSING == change(short, 30, wide)                   # the effect on another kind of cash than the change
    assert paid(CF[:-1] + [(cash, None), CF[-1]])["in_all"] == x.NONE == paid(CF[:-1] + [(short, None), (short + "ExcludingExchangeRateEffect", 30)])["in_all"]              # a line without its amount
    some = lambda d, q, tag="CommonStockDividendsPerShareCashPaid", **k: paid(CF, more=(fact(tag, "0.1", d, q, "USD/shares", **k),))["in_all"].state  # noqa: E731
    assert some("20111231", 1) == some("20110331", 1) == some("20110930", 3) == x.AMBIGUOUS and some("20101231", 1) == some("20110331", 2) == x.PROVEN
    assert some("20111231", 1, "DividendsPreferredStockCash", segments="ClassOfStock=PreferredClassA;") == x.PROVEN
    # by another report of the year as well, and against a zero that is printed
    q3 = filing(30, "10-Q", "20110930", D(2011, 11, 9), [fact("PaymentsOfDividendsCommonStock", 3, "20110930", 3)])
    s = sheet(CF, stmt="CF", qtrs=4)
    assert books(YEAR._replace(statements=(s,)), q3).dividends(NO_SPLIT)["in_all"].state == x.AMBIGUOUS
    assert books(YEAR._replace(facts=(fact("PaymentsOfDividendsCommonStock", 0, qtrs=4),)), q3).dividends(NO_SPLIT)["in_all"].state == x.AMBIGUOUS


def test_f9_a_calculated_zero_is_held_against_the_year_as_well():
    """ChatGPT, 22 Dec 2026, on 7ba332b2: 10 in the year, nothing in this quarter and 10 in last year's, but 3 in a quarter between."""
    d = lambda v, end, q: fact("PaymentsOfDividendsCommonStock", v, end, q)  # noqa: E731
    year, q1 = YEAR._replace(facts=(d(10, "20111231", 4),)), Q1._replace(facts=(d(0, "20120331", 1), d(10, "20110331", 1)))
    assert books(year, q1).dividends(NO_SPLIT)["in_all"] == ("value", 0, "PaymentsOfDividendsCommonStock")
    q3 = filing(30, "10-Q", "20110930", D(2011, 11, 9), [d(3, "20110930", 1)])
    assert books(year, q1, q3).dividends(NO_SPLIT)["in_all"].state == x.AMBIGUOUS and books(year, q1, q3._replace(facts=(d(10, "20110331", 1),))).dividends(NO_SPLIT)["in_all"].value == 0


def test_f9_every_term_of_a_year_is_in_the_same_shares():
    """ChatGPT, 22 Dec 2026: 4 dollars before a split of 2 for 1 and two equal half years after it gave 4 and not 2."""
    two = x.Split(D(2012, 6, 1), N(2))
    a_share = lambda v, d, q: fact("CommonStockDividendsPerShareDeclared", v, d, q, "USD/shares")  # noqa: E731
    year = YEAR._replace(facts=YEAR.facts + (SH(100), a_share(4, "20111231", 4)))
    half = lambda *v, was: Q2._replace(facts=(a_share(v[0], "20120630", 2), a_share(v[1], "20110630", 2), SH(was)))  # noqa: E731
    now = lambda *f, at=D(2012, 8, 31): (lambda b: b.dividends(x.Basis(at, [two], b.reports))["declared"])(books(*f, day=at))  # noqa: E731
    assert now(year, half(1, 1, was=200)).value == 2 and now(year, half("1.25", 1, was=200)).value == N("2.25")
    assert now(year, at=D(2012, 5, 31)).value == 4 and now(year).state == x.AMBIGUOUS        # nobody has confirmed the split
    # the half year is told in the old shares, and part of it came after the split
    late = filing(30, "10-Q", "20120930", D(2012, 11, 9), [SH(200)])
    assert now(year, half(2, 2, was=100), late, at=D(2012, 11, 30)) == x.NONE                 # the last report has no such amount
    b = books(year, half(2, 2, was=100), late, day=D(2012, 11, 30))
    basis = x.Basis(D(2012, 11, 30), [two], b.reports)
    put = lambda start, end, adsh="a3", day=D(2012, 8, 10): basis.put(x.got(N(2)), adsh, day, start, end, a_share=True)  # noqa: E731
    assert put("20111231", "20120630").state == x.AMBIGUOUS and put("20101231", "20110630").value == 1 and put("20110331", "20120331").value == 1


STOCK, OWN = "EquityComponents=CommonStock;", "EquityComponents=TreasuryStock;"


def held(v, d="20111231", seg=STOCK, tag="SharesOutstanding"):
    return fact(tag, v, d, uom="shares", segments=seg)


def moved(v, tag="StockRepurchasedDuringPeriodShares", seg=STOCK):
    return fact(tag, v, qtrs=4, uom="shares", segments=seg)


def issued(*facts, eq=(), own=()):
    s = x.Statement("EQ", 5, tuple(x.Line(n, f.tag, "own" if f.tag in own else G, False) for n, f in enumerate(eq, 1)), tuple(eq))
    return books(YEAR._replace(facts=YEAR.facts + tuple(facts), statements=(s,))).issued()


NEW, VALUE_NEW, CASH = "StockIssuedDuringPeriodSharesNewIssues", "StockIssuedDuringPeriodValueNewIssues", "ProceedsFromIssuanceOfCommonStock"


def test_f10_shares_issued():
    assert issued(moved(10, NEW)).state == x.VALUE and issued(fact(VALUE_NEW, 5, qtrs=4, segments=STOCK)).value == 5
    assert issued(fact(CASH, 5, qtrs=4), fact(NEW, 0, qtrs=4, uom="shares")).value == 5
    assert issued(eq=(fact(VALUE_NEW, 0, qtrs=4),)).state == x.ZERO == issued(eq=(moved(0, NEW),)).state
    assert issued(fact(VALUE_NEW, 0, qtrs=4)) == x.NONE == issued(moved(0, NEW))             # ChatGPT, on 881f3758: a zero that no statement of equity prints is no evidence (R6)
    assert issued(fact(CASH, 0, qtrs=4)) == x.NONE == issued()                              # no cash proves nothing, silence neither
    assert issued(moved(10, NEW, "EquityComponents=PreferredStock;")) == x.NONE             # of the preferred stock
    old, back = held(100, "20101231"), moved(10)
    assert issued(eq=(old, back, held(90))).state == x.PROVEN and issued(eq=(old, back, held(91))) == x.NONE
    # ten issued and ten bought back: the same number at both ends, and the lines say so
    new = moved(10, "StockIssuedDuringPeriodSharesShareBasedCompensation")
    assert issued(eq=(old, new, back, held(100))) == x.NONE == issued(eq=(old, held(90))) and issued(eq=(old, held(100))).state == x.PROVEN
    assert issued(eq=(old, back, held(90)), own={"StockRepurchasedDuringPeriodShares"}) == x.NONE


def test_f10_every_class_and_every_column_has_to_say_so():
    """ChatGPT, 22 Dec 2026: class A, unchanged at 100, proved that nothing was issued while class B went from 40 to 50."""
    a, b = "ClassOfStock=CommonClassA;EquityComponents=CommonStock;", "ClassOfStock=CommonClassB;EquityComponents=CommonStock;"
    one = (held(100, "20101231", a), held(100, seg=a))
    two = (held(40, "20101231", b), moved(10, "StockIssuedDuringPeriodSharesAcquisitions", b), held(50, seg=b))
    assert issued(eq=one + two) == x.NONE == issued(eq=one + (two[0], two[2])) and issued(eq=one + (two[0], held(40, seg=b))).state == x.PROVEN
    sheet_b = [held(v, d, "ClassOfStock=CommonClassB;", "CommonStockSharesOutstanding") for v, d in ((40, "20101231"), (50, "20111231"))]
    assert issued(*sheet_b, eq=one) == x.NONE                                                # class B is on the balance sheet and in no column
    assert issued(eq=one + two + (moved(0, NEW, a),)) == x.NONE == issued(eq=(moved(0, NEW, "ClassOfStock=CommonClassA;"),)) == issued(sheet_b[0], eq=(moved(0, NEW),))       # a zero of one class
    assert issued(*sheet_b, eq=(fact(NEW, 0, qtrs=4, uom="shares"),)).state == x.ZERO         # of the whole company, as the statement prints it
    # the treasury column takes up what is bought back, and only that
    common = (held(100, "20101231", tag="SharesIssued"), held(100, tag="SharesIssued"))
    own = lambda was, bought, now: (held(was, "20101231", OWN, "TreasuryStockShares"), moved(bought, seg=OWN), held(now, seg=OWN, tag="TreasuryStockShares"))  # noqa: E731
    assert issued(eq=common + own(5, 3, 8)).state == x.PROVEN and issued(eq=common + own(5, 3, 7)) == x.NONE == issued(eq=own(5, 3, 8))
    assert issued(SH(90, "20101231"), SH(95), eq=common).state == x.AMBIGUOUS                 # the balance sheet has more of them at the end
    assert issued(SH(95), eq=common) == x.NONE and issued(SH(95), SH(95, "20101231"), eq=common + own(5, 0, 5)).state == x.PROVEN          # 100 less 5 in the treasury
    assert issued(SH(92), IN_ISSUE(100), eq=common + own(5, 3, 8)).state == x.PROVEN and issued(SH(93), eq=common + own(5, 3, 8)) == x.NONE
    # ChatGPT, 22 Dec 2026, on 8be57ea9: the sheet's issued shares go from 100 to 110; a class of it grows; a line of the filer's own
    flat = (held(100, "20101231"), held(100))
    assert issued(eq=flat).state == x.PROVEN == issued(IN_ISSUE(100), IN_ISSUE(100, "20101231"), eq=flat).state
    assert issued(IN_ISSUE(110), IN_ISSUE(100, "20101231"), eq=flat).state == x.AMBIGUOUS and issued(IN_ISSUE(110), eq=flat) == x.NONE == issued(IN_ISSUE(110), IN_ISSUE(110, "20101231"), eq=flat)
    assert issued(CLASS("A", 110), CLASS("A", 100, "20101231"), eq=one).state == x.AMBIGUOUS and issued(CLASS("A", 90), CLASS("A", 90, "20101231"), eq=one) == x.NONE
    assert issued(CLASS("A", 100), CLASS("A", 100, "20101231"), eq=one).state == x.PROVEN
    round_ = (held(100000, "20101231"), held(100000))                                        # told in thousands
    assert issued(IN_ISSUE(99900), IN_ISSUE(100200, "20101231"), eq=round_).state == x.PROVEN and issued(IN_ISSUE(100200), IN_ISSUE(99900, "20101231"), eq=round_).state == x.AMBIGUOUS
    # ChatGPT, on 7ba332b2: classes of 100 and 40 against a company of 150; class A found in class AA; an issue in the last quarter
    both = one + (two[0], held(40, seg=b))
    assert issued(SH(150), SH(150, "20101231"), eq=both) == x.NONE and issued(SH(140), SH(140, "20101231"), eq=both).state == x.PROVEN
    assert issued(fact(x.COVER, 7, "20120229", uom="shares", segments="ClassOfStock=CommonClassC;"), eq=both) == x.NONE                  # a class on the cover alone
    aa = "ClassOfStock=CommonClassAA;EquityComponents=CommonStock;"
    assert issued(CLASS("A", 100), CLASS("A", 100, "20101231"), eq=(held(100, "20101231", aa), held(100, seg=aa))) == x.NONE
    pair = (held(100, "20101231", a), held(100, seg=a), held(50, "20101231", aa), held(50, seg=aa))
    in_a = lambda v: (CLASS("A", v), CLASS("A", v, "20101231"), CLASS("AA", 50), CLASS("AA", 50, "20101231"))  # noqa: E731
    assert issued(*in_a(100), eq=pair).state == x.PROVEN and issued(*in_a(50), eq=pair) == x.NONE
    q4 = lambda v, tag: fact(tag, v, "20111231", 1, "shares", STOCK)  # noqa: E731
    pay, buy = q4(10, "StockIssuedDuringPeriodSharesShareBasedCompensation"), q4(10, "StockRepurchasedDuringPeriodShares")
    less_ = (held(100, "20101231"), moved(10), held(90))
    assert issued(eq=flat + (pay, buy)) == x.NONE and issued(eq=flat + (pay._replace(value=N(0)),)).state == x.PROVEN == issued(eq=flat + (pay._replace(ddate="20101231"),)).state
    assert issued(eq=less_ + (buy,)).state == x.PROVEN and issued(eq=flat + (buy,)).state == x.AMBIGUOUS == issued(eq=less_ + (buy._replace(value=N(11)),)).state      # a part of the year with more than all of it
    line = x.Statement("EQ", 5, (x.Line(1, "OwnAdjustment", "own", False),), flat)
    assert books(YEAR._replace(statements=(line,))).issued() == x.NONE
    # a part of the year in which some were issued
    q3 = filing(30, "10-Q", "20110930", D(2011, 11, 9), [fact(CASH, 3, "20110930", 3)])
    whole = YEAR._replace(statements=(x.Statement("EQ", 5, (), flat),))
    assert books(whole).issued().state == x.PROVEN and books(whole, q3).issued().state == x.AMBIGUOUS
    # ChatGPT, on 25c5952f: an amendment that gives the movements alone; and the sheet's shares issued and outstanding are two numbers
    first = YEAR._replace(statements=(x.Statement("EQ", 5, (), flat),))
    more = lambda *f, **k: filing(7, "10-K/A", "20111231", D(2012, 4, 2), statements=(x.Statement("EQ", 5, (), f),), **k)  # noqa: E731
    new_, back_ = moved(10, "StockIssuedDuringPeriodSharesShareBasedCompensation"), moved(10)
    assert books(first).issued().state == x.PROVEN and books(first, more(new_, back_)).issued() == x.NONE == books(first, more(back_)).issued() == books(first, more(new_)).issued()
    assert books(first, filing(7, "10-K/A", "20111231", D(2012, 4, 2), [moved(3, "StockIssuedDuringPeriodSharesAcquisitions")])).issued() == x.NONE
    pair_ = lambda a, b, eq: issued(IN_ISSUE(a), IN_ISSUE(a, "20101231"), SH(b), SH(b, "20101231"), eq=eq).state  # noqa: E731
    for eq in (common + own(5, 0, 5), flat + own(5, 0, 5)):
        assert [pair_(a, b, eq) for a, b in ((95, 95), (100, 100), (100, 95))] == [x.MISSING, x.MISSING, x.PROVEN]
    assert pair_(105, 100, flat + own(5, 0, 5)) == x.PROVEN and pair_(105, 100, common + own(5, 0, 5)) == x.MISSING           # a column of the shares outstanding may be net already
    # an issue under a name that does not begin like one, in a part of the year; a part of the year told twice, with two numbers
    odd = lambda v, qtrs: fact("ConversionOfStockSharesIssued1", v, "20111231", qtrs, "shares", STOCK)  # noqa: E731
    assert issued(eq=flat + (odd(0, 2),)).state == x.PROVEN and issued(eq=flat + (odd(4, 2),)) == x.NONE
    assert issued(eq=(held(100, "20101231"), odd(10, 4), held(90))) == x.NONE == issued(eq=(held(100, "20101231"), moved(10, "StockIssuedDuringPeriodSharesShareBasedCompensation"), held(90)))        # ten fewer at the end, by a line that is an issue
    assert issued(eq=less_ + (buy, buy._replace(value=N(9)))).state == x.AMBIGUOUS
    # class A in two columns, 100 and 60: the sheet agrees with one of them, and nobody knows which one counts
    again = (held(60, "20101231", "ClassOfStock=CommonClassA;"), held(60, seg="ClassOfStock=CommonClassA;"))
    for n in (100, 60):
        for eq in (one + again + (two[0], held(40, seg=b)), again + one + (two[0], held(40, seg=b))):
            assert issued(SH(n + 40), SH(n + 40, "20101231"), eq=eq).state == x.AMBIGUOUS
    # two classes and one treasury: nobody says of which class its shares are
    of = lambda c, tag, v: tuple(held(v, d, f"ClassOfStock=CommonClass{c};", tag) for d in ("20101231", "20111231"))  # noqa: E731
    in_issue = tuple(held(v, d, c, "SharesIssued") for c, v in ((a, 100), (b, 40)) for d in ("20101231", "20111231"))
    sheet = (*of("A", x.IN_ISSUE, 100), *of("B", x.IN_ISSUE, 40))
    assert issued(*sheet, *of("A", x.OUTSTANDING, 100), *of("B", x.OUTSTANDING, 40), eq=in_issue).state == x.PROVEN == issued(*sheet, eq=in_issue + own(5, 0, 5)).state
    assert issued(*sheet, *of("A", x.OUTSTANDING, 95), eq=in_issue + own(5, 0, 5)) == x.NONE
    # the statement is the one printed last, with the values in force
    first = YEAR._replace(statements=(x.Statement("EQ", 5, (), common),))
    fix = filing(7, "10-K/A", "20111231", D(2012, 4, 2), statements=(x.Statement("EQ", 5, (), (common[0], held(101, tag="SharesIssued"))),))
    assert books(first).issued().state == x.PROVEN and books(first, fix).issued() == x.NONE == books(first, fix._replace(statements=(), facts=(held(101, tag="SharesIssued"),))).issued()


def why(*facts, eq=(), own=()):
    st = x.Statement("EQ", 5, tuple(x.Line(n, f.tag, "own" if f.tag in own else G, False) for n, f in enumerate(eq, 1)), tuple(eq))
    b = books(YEAR._replace(facts=YEAR.facts + tuple(facts), statements=(st,)))
    return x.roll(b.annual).why, b.issued().state


def test_f10_every_refusal_has_one_reason_and_its_state():
    """ChatGPT, 22 Dec 2026, on b65d70bc: a narrow list of accepted reconciliations; what is not enough is missing, what contradicts is
    ambiguous, and each refusal is counted by its reason."""
    a, b_ = "ClassOfStock=CommonClassA;EquityComponents=CommonStock;", "ClassOfStock=CommonClassB;EquityComponents=CommonStock;"
    old, back, flat = held(100, "20101231"), moved(10), (held(100, "20101231"), held(100))
    grant = moved(10, "StockIssuedDuringPeriodSharesShareBasedCompensation")
    common = tuple(held(100, d, tag="SharesIssued") for d in ("20101231", "20111231"))
    kept = lambda n=5: tuple(held(n, d, OWN, "TreasuryStockShares") for d in ("20101231", "20111231"))  # noqa: E731
    one = (held(100, "20101231", a), held(100, seg=a))
    both_ends = lambda make, *v: tuple(make(n, d) for n, d in zip(v, ("20101231", "20111231")))  # noqa: E731
    part = lambda v, qtrs, ddate="20111231": moved(v)._replace(qtrs=qtrs, ddate=ddate)  # noqa: E731
    months = ("20110331", "20110430", "20110531", "20110630", "20110731", "20110831", "20110930", "20111031", "20111130", "20111231")
    cases = {
        "no statement": (x.roll(books(YEAR).annual).why, books(YEAR).issued().state),
        "a line of the filer's own": why(eq=(old, back, held(90)), own={"StockRepurchasedDuringPeriodShares"}),
        "another movement of shares": why(eq=(*flat, grant, back)),
        "a column without its counts": why(eq=(*flat, moved(0, seg=a))),
        "the lines do not explain the change": why(eq=(old, held(90))),
        "no column of common stock": why(eq=kept()),
        "a class that no column tells of": why(*both_ends(lambda n, d: CLASS("B", n, d), 40, 40), eq=one),
        "the balance sheet cannot be read with the columns": why(SH(95), eq=common),
        "too many parts of the year": why(eq=(old, back, held(90), *(part(0, 1, d) for d in months), part(0, 2, "20110630"))),
        "a treasury that no column tells of": why(*both_ends(IN_ISSUE, 100, 100), *both_ends(SH, 95, 95), *both_ends(HELD, 5, 5), eq=common),
        "a movement without its amount": why(eq=(*flat, moved(None, "StockIssuedDuringPeriodSharesShareBasedCompensation"))),
        "a repurchase that no column takes up": why(fact("StockRepurchasedDuringPeriodShares", 10, qtrs=4, uom="shares"), eq=flat),
        "the classes are not the column of all": why(eq=one + (held(40, "20101231", b_), held(40, seg=b_), held(150, "20101231"), held(150))),
        "two numbers for one thing": why(eq=(old, back, held(90), part(4, 1), part(5, 1))),
        "a movement below zero": why(eq=(old, back, held(90), part(-2, 1))),
        "the parts of the year are not the year": why(eq=(old, back, held(90), part(9, 1), part(9, 3, "20110930"))),
        "a class in two columns": why(eq=one + (held(60, "20101231", "ClassOfStock=CommonClassA;"), held(60, seg="ClassOfStock=CommonClassA;"))),
        "the balance sheet has more shares at the end": why(*both_ends(SH, 90, 95), eq=common),
        "the balance sheet contradicts itself": why(*both_ends(IN_ISSUE, 100, 100), *both_ends(SH, 95, 95), *both_ends(HELD, 9, 9), eq=common + kept()),
        "the treasury of the balance sheet is not the statement's": why(*both_ends(IN_ISSUE, 100, 100), *both_ends(HELD, 9, 9), eq=common + kept())}
    assert set(cases) == set(x.WHY) and set(x.WHY.values()) == {x.MISSING, x.AMBIGUOUS}
    for reason, got in cases.items():
        assert got == (reason, x.WHY[reason]), reason
    assert why(eq=(old, back, held(90), part(9, 3, "20110930"), part(1, 1))) == ("", x.PROVEN) == why(*both_ends(IN_ISSUE, 100, 100), *both_ends(SH, 95, 95), *both_ends(HELD, 5, 5), eq=common + kept())
    # parts that overlap are not added up; three quarters are never more than the year; a year told in thousands
    assert why(eq=(old, back, held(90), part(6, 2, "20110630"), part(9, 3, "20110930"), part(1, 1)))[1] == x.PROVEN
    assert why(eq=(old, back, held(90), part(6, 1, "20110331"), part(6, 1, "20110930")))[0] == "the parts of the year are not the year"
    assert why(eq=(old, back, held(90), part(5, 3, "20110930"), part(3, 1)))[0] == "the parts of the year are not the year"          # eight in the parts that make up a year of ten
    assert why(eq=(*flat, fact("ZqSharesGranted", 5, qtrs=4, uom="shares", segments=STOCK, version="own")))[0] == "a line of the filer's own"      # a number under a tag of its own
    big = (held(100000, "20101231"), moved(10000), held(90000), part(3000, 1, "20110331"), part(3000, 1, "20110630"), part(2000, 1, "20110930"))
    assert why(eq=big + (part(3000, 1),))[1] == x.PROVEN and why(eq=big + (part(5000, 1),))[0] == "the parts of the year are not the year"
    # an explicit zero of new issues beside shares issued under another name is no zero
    zero = fact(NEW, 0, qtrs=4, uom="shares")
    assert issued(eq=(*flat, zero)).state == x.ZERO and issued(eq=(*flat, grant, back, zero)).state == x.AMBIGUOUS == issued(moved(3, "StockIssuedDuringPeriodSharesAcquisitions"), eq=(zero,)).state
    assert issued(zero, eq=flat).state == x.PROVEN and issued(zero) == x.NONE               # outside the statement the zero says nothing: the columns do, or nobody


def test_f11_every_tag_of_the_registry_is_here_and_no_other():
    import json
    items = json.loads((ROOT / "config" / "research_published_rules_coverage_v1.json").read_text(encoding="utf-8"))["R6_facts"]["items"]
    for name, tags in {**x.FLOWS, **x.INSTANTS, "gross_profit": ("GrossProfit",), "equity": ("StockholdersEquity",), "debt_short": ("DebtCurrent",),
                       "debt_total": ("DebtLongtermAndShorttermCombinedAmount",), "shares": (x.OUTSTANDING,), "shares_cover": ("dei:" + x.COVER,), "treasury_shares": (x.HELD,), "equity_issued": tuple(t for t, _u in x.ISSUED),
                       "dividends_declared_per_share": (x.PER_SHARE["declared"],), "dividends_paid_per_share": (x.PER_SHARE["paid"],)}.items():
        if name in ("debt_long_current", "borrowings_short"):                               # the two parts of debt_short
            assert all(t in items["debt_short"]["else"] for t in tags)
            continue
        assert tuple(items[name]["tags"]) == tuple(tags), name


@pytest.mark.parametrize("a,b,word", [(x.got(N(3)), x.got(N(2)), x.VALUE), (x.got(N(3)), x.NONE, x.MISSING), (x.got(N(0)), x.Got(x.PROVEN, N(0)), x.PROVEN), (x.got(N(3)), x.Got(x.AMBIGUOUS), x.AMBIGUOUS),
                                      (x.got(N(0)), x.got(N(0)), x.ZERO), (x.got(N(1)), x.got(N(-1)), x.VALUE)])
def test_f12_sums(a, b, word):
    assert x.plus(a, b).state == word


def test_f12_a_sum_that_comes_to_nothing_is_no_explicit_zero():
    """ChatGPT, 22 Dec 2026: 1 less 1 was one."""
    assert x.less(x.got(N(1)), x.got(N(1))) == ("value", 0, None) and x.less(x.got(N(0)), x.got(N(0))).state == x.ZERO
    flat = Q1._replace(facts=(fact("OperatingIncomeLoss", 20, "20120331", 1), fact("OperatingIncomeLoss", 120, "20110331", 1)))
    assert books(YEAR, flat).trailing(OP) == ("value", 0, "OperatingIncomeLoss")


SH = lambda v, d="20111231", **k: fact("CommonStockSharesOutstanding", v, d, uom="shares", **k)  # noqa: E731
IN_ISSUE, HELD = (lambda v, d="20111231", tag=tag: fact(tag, v, d, uom="shares") for tag in ("CommonStockSharesIssued", "TreasuryStockCommonShares"))
CLASS = lambda c, v, d="20111231", tag="CommonStockSharesOutstanding": fact(tag, v, d, uom="shares", segments=f"ClassOfStock=CommonClass{c};")  # noqa: E731
PLAIN = x.Basis(D(2012, 6, 29), [], [])


def test_s1_a_count_as_stated_or_issued_less_treasury():
    of = lambda *f: PLAIN.of(x.count_at(books(YEAR._replace(facts=YEAR.facts + f)).year, "20111231"))  # noqa: E731
    assert of(SH(100)).value == 100 and of(IN_ISSUE(110), HELD(10)).value == 100 and of(IN_ISSUE(110)) == x.NONE == of()                             # nobody spoke of treasury shares
    assert of(IN_ISSUE(110), HELD(0)).value == 110 and of(IN_ISSUE(110), HELD(-10)).state == x.AMBIGUOUS == of(IN_ISSUE(110), HELD(110)).state
    a, b = CLASS("A", 60), CLASS("B", 40)
    tell = lambda *f: (lambda c: (sorted(c.classes), c.whole, c.one))(x.count_at(books(YEAR._replace(facts=YEAR.facts + f)).year, "20111231"))  # noqa: E731
    assert tell(SH(100)) == ([], False, True) and tell(SH(100), a, b) == (["CommonClassA", "CommonClassB"], True, False) and tell(SH(101), a, b)[1:] == (False, False)
    assert tell(a)[1:] == tell(SH(100), a)[1:] == (False, False) and tell(SH(100), CLASS("A", 100)) == tell(SH(100), CLASS("A", 100), CLASS("B", 0)) == (["CommonClassA"], True, True)
    assert tell(SH(100), CLASS("A", 100), CLASS("B", 100))[1:] == (False, False)            # ChatGPT, on 7ba332b2: each of the two is the total
    assert x._class_of("StatementClassOfStock=CommonClassA;") == "CommonClassA" and x._class_of("ClassOfStock=CommonClassA;EquityComponents=CommonStock;") is None


def test_s2_the_latest_observation_that_is_known():
    cover = lambda v, d="20120430", **k: fact(x.COVER, v, d, uom="shares", version="dei/2011", **k)  # noqa: E731
    now = lambda *f, year=(SH(101),): (lambda b: x.latest_count(b.reports, PLAIN))(books(YEAR._replace(facts=YEAR.facts + year), Q1._replace(facts=f)))  # noqa: E731
    b = books(YEAR._replace(facts=YEAR.facts + (SH(101),)), Q1._replace(facts=(SH(105, "20120331"), SH(100), cover(107))))
    assert [(c.ddate, PLAIN.of(c).value, c.cover) for c in x.counts(b.reports)] == [("20120430", 107, True), ("20120331", 105, False), ("20111231", 100, False)]
    assert now(SH(105, "20120331"), SH(100), cover(107)).value == 107
    # ChatGPT, 22 Dec 2026: the cover's count stands where it is the later one, and one of the same date does not
    assert now(SH(105, "20120331"), cover(107, "20120331")).value == 105 and now(cover(107, "20120331")).value == 107
    # the latest report has two classes: the one count of the year before is no answer. On the sheet, and on the cover alone
    assert now(CLASS("A", 60, "20120331"), CLASS("B", 45, "20120331"), SH(105, "20120331")) == x.NONE
    two = [CLASS(c, v, "20120430", x.COVER)._replace(version="dei/2011") for c, v in (("A", 60), ("B", 45))]
    assert now(SH(105, "20120331"), *two) == x.NONE == now(*two, cover(105)) == now(two[0]) == now(*two)
    assert now(CLASS("A", 60, "20120331")) == x.NONE and now(fact("Assets", 5, "20120331")).value == 101
    # ChatGPT, 22 Dec 2026, on 8be57ea9: two classes on the sheet of March, and one sum on the cover of April
    assert now(CLASS("A", 60, "20120331"), CLASS("B", 45, "20120331"), cover(109)) == x.NONE
    ab = (CLASS("A", 60), CLASS("B", 41))
    assert now(SH(105, "20120331"), year=ab) == x.NONE                                       # nor a sum in the next report
    late = filing(31, "10-K", "20130228", D(2013, 4, 1), [SH(105, "20130228")])
    then = lambda *f: (lambda b: x.latest_count(b.reports, x.Basis(D(2013, 4, 30), [], b.reports)))(books(YEAR._replace(facts=YEAR.facts + ab), late._replace(facts=f), day=D(2013, 4, 30)))  # noqa: E731
    assert then(SH(105, "20130228")) == x.NONE                                                # time alone does not end a class
    assert then(SH(105, "20130228"), CLASS("A", 105, "20130228")).value == 105 == then(SH(105, "20130228"), CLASS("A", 105, "20130228"), CLASS("B", 0, "20130228")).value
    # the latest date that was told by class counts, also when an older one is told after it
    single, amended = Q1._replace(facts=(SH(105, "20120331"), CLASS("A", 105, "20120331"))), filing(7, "10-K/A", "20111231", D(2012, 6, 1), [*ab, SH(101)])
    b = books(YEAR._replace(facts=YEAR.facts + (SH(101),)), single, amended)
    assert x.latest_count(b.reports, PLAIN).value == 105
    # ChatGPT, on 25c5952f: the sheet has all in class A, the cover of the same date has two
    split_cover = [CLASS(c, v, "20120331", x.COVER)._replace(version="dei/2011") for c, v in (("A", 60), ("B", 40))]
    assert now(SH(100, "20120331"), CLASS("A", 100, "20120331")).value == 100 and now(SH(100, "20120331"), CLASS("A", 100, "20120331"), *split_cover) == x.NONE
    # ChatGPT, on 7ba332b2: the next report gives the year end again, without the classes
    assert now(SH(105, "20120331"), SH(101), year=ab) == x.NONE


TWO = x.Split(D(2012, 7, 16), N(2))


def last(*filings, at, splits=(TWO,)):
    b = books(*filings, day=at)
    return x.latest_count(b.reports, x.Basis(at, splits, b.reports))


def test_s3_a_split_is_applied_once_and_only_when_the_filings_agree():
    """2 for 1 on 16 July 2012. The 10-K says 100; the next 10-Q says 210 at its own date and 200 for the year's end."""
    year = YEAR._replace(facts=YEAR.facts + (SH(100),))
    q = Q2._replace(facts=(SH(210, "20120630"), SH(200)))
    known = books(year, q, day=D(2012, 8, 31))
    basis = x.Basis(D(2012, 8, 31), [TWO], known.reports)
    of_year = x.Count("20111231", D(2012, 3, 1), x.VALUE, (x.Part(1, N(100), "a1", D(2012, 3, 1)),))
    assert basis.documented(TWO) and basis.of(of_year).value == 200                         # doubled, once
    assert last(year, q, at=D(2012, 8, 31)).value == 210                                    # already in the new shares
    assert last(year, at=D(2012, 7, 31)).state == x.AMBIGUOUS                               # no filing has confirmed it yet
    assert last(year, at=D(2012, 7, 31), splits=()).value == 100 == last(year, at=D(2012, 7, 13)).value
    # a filing accepted after the split that still gives the old shares
    old = Q2._replace(facts=(SH(105, "20120630"), SH(100)))
    later = filing(30, "10-Q", "20120930", D(2012, 11, 9), [SH(200)])
    assert last(year, old, later, at=D(2012, 11, 30)).value == 210
    # without an earlier date in the filing nothing says which shares it counts; nor does a ratio that is nearly one
    assert last(year, Q2._replace(facts=(SH(210, "20120630"),)), later, at=D(2012, 11, 30)).state == x.AMBIGUOUS
    near = x.Split(D(2012, 7, 16), N("1.03"))
    assert last(year, Q2._replace(facts=(SH(103, "20120630"), SH("101.5"))), at=D(2012, 8, 31), splits=(near,)).state == x.AMBIGUOUS
    # a date that the data set has rounded to a day just after the split may have been before it
    edge = x.Split(D(2012, 6, 25), N(2))
    assert last(year, Q2._replace(facts=(SH(210, "20120630"),)), at=D(2012, 8, 31), splits=(edge,)).state == x.AMBIGUOUS and last(year, q, at=D(2012, 8, 31), splits=(edge,)).value == 210
    assert last(year, old, later, at=D(2012, 11, 30), splits=(edge,)).state == x.AMBIGUOUS


def test_s3_the_evidence_is_what_stood_when_the_split_came():
    """ChatGPT, 22 Dec 2026, on 8be57ea9: 100 shares, amended to 120 before the split, against 200 after it."""
    year = YEAR._replace(facts=YEAR.facts + (SH(100),))
    fix = filing(7, "10-K/A", "20111231", D(2012, 4, 2), [SH(120)])
    march, half = Q1._replace(facts=(SH(110, "20120331"),)), Q2._replace(facts=(fact("Assets", 1, "20120630"), SH(200)))
    assert last(year, fix, march, half, at=D(2012, 8, 31)).state == x.AMBIGUOUS and last(year, march, half, at=D(2012, 8, 31)).value == 220
    assert last(year, fix, march, half._replace(facts=(SH(240),)), at=D(2012, 8, 31)).value == 220
    own = half._replace(facts=(SH(200)._replace(version="a3"), SH(100)._replace(version="own")))
    assert last(year, march, own, at=D(2012, 8, 31)).state == x.AMBIGUOUS                    # the filer's own tag of that name is no evidence
    assert last(year, march, own._replace(facts=(SH(200)._replace(version="own"),)), at=D(2012, 8, 31)).state == x.AMBIGUOUS
    for version in ("a1", "own"):                                                             # nor on the other side of the split
        assert last(year._replace(facts=YEAR.facts + (SH(100)._replace(version=version),)), march, half, at=D(2012, 8, 31)).state == x.AMBIGUOUS
    # ChatGPT, on 25c5952f: the shares outstanding double and those issued stay 110; and a treasury with nothing in it says nothing
    count = lambda *f: tuple(f)  # noqa: E731
    both_ = year._replace(facts=YEAR.facts + count(SH(100), IN_ISSUE(110)))
    assert last(both_, march, half._replace(facts=count(SH(200), IN_ISSUE(110))), at=D(2012, 8, 31)).state == x.AMBIGUOUS
    assert last(both_, march, half._replace(facts=count(SH(200), IN_ISSUE(220))), at=D(2012, 8, 31)).value == 220
    none_ = year._replace(facts=YEAR.facts + count(SH(100), HELD(0)))
    assert last(none_, march, half._replace(facts=count(SH(200), HELD(0))), at=D(2012, 8, 31)).value == 220 and last(none_, march, half._replace(facts=count(SH(200), HELD(3))), at=D(2012, 8, 31)).state == x.AMBIGUOUS
    # two dates of one filing that do not say the same
    both = half._replace(facts=(SH(200), SH(110, "20120331")))
    b = books(year, march, both, day=D(2012, 8, 31))
    assert x.Basis(D(2012, 8, 31), [TWO], b.reports).presents("a3", TWO) is None and last(year, march, both, at=D(2012, 8, 31)).state == x.AMBIGUOUS


def test_s3_what_is_corrected_is_no_evidence_any_more():
    """ChatGPT, 22 Dec 2026, on 7ba332b2: 200 in August, corrected to 170 in September; and a correction to nothing before the split."""
    year = YEAR._replace(facts=YEAR.facts + (SH(100),))
    march, half = Q1._replace(facts=(SH(110, "20120331"),)), Q2._replace(facts=(fact("Assets", 1, "20120630"), SH(200)))
    fix = filing(9, "10-Q/A", "20120630", D(2012, 9, 10), [SH(170)])
    assert last(year, march, half, fix, at=D(2012, 8, 31)).value == 220 and last(year, march, half, fix, at=D(2012, 9, 28)).state == x.AMBIGUOUS
    # the report for March still says 100 where the annual one was amended to 120: two that stood when the split came
    stood = filing(7, "10-K/A", "20111231", D(2012, 4, 2), [SH(120)])
    says = march._replace(facts=march.facts + (SH(100),))
    assert last(year, says, half, at=D(2012, 8, 31)).value == 220 and last(year, stood, says, half, at=D(2012, 8, 31)).state == x.AMBIGUOUS
    nov = filing(30, "10-Q", "20120930", D(2012, 11, 9), [SH(200)])
    assert last(year, march, half, fix, nov, at=D(2012, 11, 30)).state == x.AMBIGUOUS and last(year, march, half, nov, at=D(2012, 11, 30)).value == 220
    for facts in ((SH(0),), (SH(120), SH(121, version="us-gaap/2012"))):
        before = filing(7, "10-K/A", "20111231", D(2012, 4, 2), facts)
        assert last(year, before, march, half, at=D(2012, 8, 31)).state == x.AMBIGUOUS
        assert last(year, march, half, fix._replace(facts=facts), at=D(2012, 9, 28)).state == x.AMBIGUOUS


def test_s4_one_comparison_confirms_one_split():
    """ChatGPT, 22 Dec 2026: one 100 that became 200 confirmed two splits of 2 for 1, and 100 shares were 400."""
    one, two = TWO, x.Split(D(2012, 10, 1), N(2))
    year = YEAR._replace(facts=YEAR.facts + (SH(100),))
    q3 = lambda v: filing(30, "10-Q", "20120930", D(2012, 11, 9), [SH(v)])  # noqa: E731
    known = lambda *f: (lambda b: x.Basis(D(2012, 11, 30), [one, two], b.reports))(books(year, *f, day=D(2012, 11, 30)))  # noqa: E731
    got = known(q3(200))
    assert not got.documented(one) and not got.documented(two) and last(year, q3(200), at=D(2012, 11, 30), splits=(one, two)).state == x.AMBIGUOUS
    got = known(q3(400))
    assert got.documented(one) and got.documented(two) and last(year, q3(400), at=D(2012, 11, 30), splits=(one, two)).value == 400
    between = Q2._replace(facts=(SH(200),))                                                  # a filing between the two tells them apart
    got = known(between, q3(400))
    assert got.documented(one) and got.documented(two) and known(between, q3(200)).documented(one) and not known(between, q3(200)).documented(two)
    back = x.Split(D(2012, 10, 1), N("0.5"))                                                 # one there and one back: 100 again, or neither
    b = books(year, q3(100), day=D(2012, 11, 30))
    got = x.Basis(D(2012, 11, 30), [one, back], b.reports)
    assert not got.documented(one) and not got.documented(back)


def test_s5_each_number_by_its_own_filing():
    """ChatGPT, 22 Dec 2026: 110 issued less 10 held, a split, and an amendment with 20 held gave 180 and not 200."""
    year = YEAR._replace(facts=YEAR.facts + (IN_ISSUE(110), HELD(10)))
    fix = filing(7, "10-K/A", "20111231", D(2012, 8, 10), [HELD(20)])
    assert last(year, fix, at=D(2012, 8, 31)).value == 200 and last(year, fix, at=D(2012, 8, 31), splits=()).value == 90
    assert last(year, at=D(2012, 7, 13)).value == 100 and last(year, at=D(2012, 7, 31)).state == x.AMBIGUOUS


def test_s6_the_change_in_the_shares_of_several_classes():
    """ChatGPT's ruling of 22 Dec 2026: the company's printed total, where its classes add up to it at each end and are the same."""
    def ends(new, old, *more, was=()):
        b = books(YEAR._replace(facts=YEAR.facts + new + old), *more, *was)
        got = x.two_year_ends(b, x.Basis(D(2012, 6, 29), [], b.reports))
        return [g.value for g in got] if all(g.there for g in got) else next(g.state for g in got if not g.there)
    two = lambda a, b, d="20111231", total=None: (CLASS("A", a, d), CLASS("B", b, d), SH(total or a + b, d))  # noqa: E731
    assert ends(two(60, 41), two(60, 40, "20101231")) == [101, 100]
    assert ends(two(60, 41, total=110), two(60, 40, "20101231")) == x.MISSING                # they do not add up
    assert ends(two(60, 41), (SH(100, "20101231"),)) == x.MISSING                            # nobody says what is in the 100
    assert ends(two(60, 41), (CLASS("A", 60, "20101231"), CLASS("C", 40, "20101231"), SH(100, "20101231"))) == x.AMBIGUOUS       # other classes
    turned = fact("StockIssuedDuringPeriodSharesConversionOfConvertibleSecurities", 5, qtrs=4, uom="shares", segments="ClassOfStock=CommonClassA;EquityComponents=CommonStock;")
    assert ends(two(60, 41), two(60, 40, "20101231") + (turned,)) == x.AMBIGUOUS and ends((SH(101),), (SH(100, "20101231"), turned)) == [101, 100]
    assert ends((SH(101), CLASS("A", 101)), (SH(100, "20101231"),)) == [101, 100]            # one class, named at one end and not at the other
    later = Q1._replace(facts=two(60, 42, "20120331"))                                        # the next report shows two classes: nobody says what the year's totals held
    assert ends((SH(101),), (SH(100, "20101231"),), later) == x.MISSING and ends((SH(101),), (SH(100, "20101231"),), later._replace(facts=(SH(102, "20120331"),))) == [101, 100]
    # by the month: the same company, and one that shows its classes for the first time in the last report
    b = books(YEAR._replace(facts=YEAR.facts + two(60, 41)), Q1._replace(facts=two(60, 42, "20120331")))
    basis = x.Basis(D(2012, 6, 29), [], b.reports)
    first = [r for r in b.reports if r.annual]
    assert [g.value for g in x.monthly_counts(b.reports, [b.reports, first], basis)] == [102, 102, 101] and x.latest_count(b.reports, basis) == x.NONE
    c = books(YEAR._replace(facts=YEAR.facts + (SH(101),)), Q1._replace(facts=two(60, 42, "20120331")))
    assert x.monthly_counts(c.reports, [c.reports, [r for r in c.reports if r.annual]], basis)[0].state == x.AMBIGUOUS
    assert x.monthly_counts(b.reports, [b.reports, []], basis) == [x.NONE] * 3
    # ChatGPT, on 25c5952f: in between the classes are others, some were turned, or they do not add up, and no total is printed
    ab = YEAR._replace(facts=YEAR.facts + two(60, 40))
    for march in ((CLASS("A", 60, "20120331"), CLASS("C", 41, "20120331")), (CLASS("A", 61, "20120331"), CLASS("B", 40, "20120331")),
                  (*two(60, 40, "20120331"), fact("ConversionOfStockSharesConverted1", 5, "20120331", 1, "shares")), two(60, 40, "20120331", total=101)):
        m = books(ab, Q1._replace(facts=march))
        assert x.monthly_counts(m.reports, [[r for r in m.reports if r.annual]], x.Basis(D(2012, 6, 29), [], m.reports))[0].state in (x.AMBIGUOUS, x.MISSING), march
    m = books(ab, Q1._replace(facts=two(60, 40, "20120331")))
    assert [g.value for g in x.monthly_counts(m.reports, [[r for r in m.reports if r.annual]], x.Basis(D(2012, 6, 29), [], m.reports))] == [100, 100]
    assert x.monthly_counts(b.reports, [first], x.Basis(D(2013, 5, 5), [], b.reports))[0].there and x.monthly_counts(b.reports, [first], x.Basis(D(2013, 5, 6), [], b.reports)) == [x.NONE]        # 400 days, and 401


def test_s6_two_year_ends():
    ends = lambda *f, at=D(2012, 8, 31), splits=(TWO,): (lambda b: [g.value for g in x.two_year_ends(b, x.Basis(at, splits, b.reports))])(books(*f, day=at))  # noqa: E731
    both = YEAR._replace(facts=YEAR.facts + (SH(100), SH(90, "20101231")))
    assert ends(both) == [100, 90]                                                           # one filing before the split: its own shares
    was = filing(20, period="20101231", known=D(2011, 3, 1), facts=[SH(45, "20101231"), fact("NetIncomeLoss", 3, "20101231", 4)])
    split = x.Split(D(2011, 10, 3), N(2))
    assert ends(both, was, splits=(split,)) == [100, 90]                                     # between the two ends; the 10-K tells both in the new shares
    assert ends(both, splits=(split,)) == [100, None] == ends(both._replace(facts=both.facts[:-1] + (SH(45, "20101231"),)), was, splits=(split,))              # nothing says so; or it does not
    alone = YEAR._replace(facts=YEAR.facts + (SH(100),))
    assert ends(alone, was, splits=()) == [100, 45] and ends(alone, was, splits=(split,)) == [100, None]
