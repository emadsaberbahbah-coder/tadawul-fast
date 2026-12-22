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
OP = x.FLOWS["operating_income"]


def test_f2_a_report_is_in_force_from_its_day_and_for_400_days():
    assert books(YEAR, day=D(2012, 2, 29)) is None and books(YEAR, day=D(2012, 3, 1)).last.period == "20111231"
    assert books(YEAR, day=D(2013, 2, 3)).last.period == "20111231" and books(YEAR, day=D(2013, 2, 4)) is None           # 400 and 401 days
    b = books(YEAR, Q1)
    assert (b.last.period, b.last.annual, b.year.period) == ("20120331", False, "20111231")
    assert b.instant("assets", b.last, b.last.period) == ("value", N(1100), "Assets") and b.instant("cash", b.year, "20111231").state == x.ZERO
    assert b.instant("cash", b.last, "20120331") == x.NONE and books(filing(9, "20-F")) is None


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
    rev = x.REVENUE
    year = YEAR._replace(facts=(fact(rev[0], 500, qtrs=4), fact(rev[1], 480, qtrs=4)))
    q = Q1._replace(facts=(fact(rev[1], 130, "20120331", 1), fact(rev[1], 100, "20110331", 1)))
    assert books(year).trailing(rev) == ("value", N(500), rev[0]) and books(year, q).trailing(rev) == ("value", N(510), rev[1])
    mixed = Q1._replace(facts=(fact(rev[2], 130, "20120331", 1), fact(rev[2], 100, "20110331", 1)))
    assert books(year, mixed).trailing(rev) == x.NONE                                       # the year has no such tag
    # gross profit as printed, or revenue less cost
    gp = YEAR._replace(facts=(fact(rev[0], 500, qtrs=4), fact("CostOfRevenue", 300, qtrs=4)))
    assert books(gp).gross_trailing().value == 200 and books(gp._replace(facts=gp.facts + (fact("GrossProfit", 210, qtrs=4),))).gross_trailing().value == 210
    assert books(gp._replace(facts=gp.facts[:1])).gross_trailing() == x.NONE


def test_f3_a_transition_period_is_no_year():
    kt = filing(5, "10-KT", "20120331", D(2012, 5, 20), [fact("OperatingIncomeLoss", 30, "20120331", 1), fact("Assets", 1, "20120331")])
    b = books(YEAR, kt)
    assert b.last.period == "20120331" and b.year.period == "20111231" and b.trailing(OP) == x.NONE
    odd = filing(6, "10-Q", "20120229", D(2012, 5, 10), [fact("OperatingIncomeLoss", 30, "20120229", 1)])
    assert books(YEAR, odd).trailing(OP) == x.NONE                                          # two months after the year: no quarter of it


def test_f4_an_amendment_replaces_what_it_states_from_its_own_day_on():
    fix = filing(7, "10-K/A", "20111231", D(2012, 4, 2), [fact("OperatingIncomeLoss", 90, qtrs=4), fact("Liabilities", None)])
    b = books(YEAR, fix)
    assert b.trailing(OP).value == 90 and b.instant("assets", b.year, "20111231").value == 1000 and (b.year.of[("Assets", "20111231", 0, "USD", None)], b.year.known) == ("a1", D(2012, 3, 1))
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
    assert books(two).instant("assets", books(two).year, "20111231").state == x.AMBIGUOUS
    same = YEAR._replace(facts=YEAR.facts + (fact("Assets", 1000, version="ifrs/2011"), fact("Assets", 3, uom="EUR"), fact("Assets", 4, segments="Segments=Chips;")))
    assert books(same).instant("assets", books(same).year, "20111231").value == 1000


def test_f6_debt_equity_and_their_parts():
    def of(*facts):
        b = books(YEAR._replace(facts=tuple(facts) + (fact("NetIncomeLoss", 7, qtrs=4),)))
        return lambda item: b.instant(item, b.year, "20111231")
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
    assert [g.value for g in b.yearly(x.FLOWS["net_income"], 2)] == [9, 4]
    assert books(now).year_ends("assets", 3)[2] == x.NONE
    old = was._replace(period="20091231")
    lean = YEAR._replace(facts=(fact("Assets", 1000), fact("NetIncomeLoss", 9, qtrs=4)))      # the last report gives its own year alone
    b = books(was, lean)
    assert [g.value for g in b.year_ends("assets", 3)] == [1000, 880, 700] and [g.value for g in b.yearly(x.FLOWS["net_income"], 2)] == [9, 3]
    assert books(old, now).before is None                                                   # the report before is of another year


BS = [("CashAndCashEquivalentsAtCarryingValue", 100), ("Assets", 1000), ("AccountsPayableCurrent", 60), ("AccruedLiabilitiesCurrent", 40), ("LiabilitiesCurrent", 100),
      ("DeferredRevenueNoncurrent", 50), ("Liabilities", 150), ("CommonStockValue", 1), ("RetainedEarningsAccumulatedDeficit", 849), ("StockholdersEquity", 850),
      ("LiabilitiesAndStockholdersEquity", 1000)]


def sheet(rows, unit=1, stmt="BS", qtrs=0, own=(), brackets=()):
    lines = tuple(x.Line(n, t, "own" if t in own else G, t in brackets) for n, (t, _v) in enumerate(rows, 1))
    facts = tuple(fact(t, None if v is None else v * unit, qtrs=qtrs, version="own" if t in own else G) for t, v in rows)
    return x.Statement(stmt, 2, lines, facts)


def zero(rows, item="debt_total", unit=1, **k):
    s = sheet(rows, unit, **k)
    b = books(YEAR._replace(facts=tuple(f for f in s.facts if f.version == G) + (fact("NetIncomeLoss", 7, qtrs=4),), statements=(s,)))
    return b.instant(item, b.year, "20111231").state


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
    assert zero(BS[:-1]) == x.MISSING and zero(BS[2:]) == x.MISSING
    assert zero(BS + [("CommonStockSharesAuthorized", None)], brackets={"CommonStockSharesAuthorized"}) == x.PROVEN
    off = [(t, v + 1 if t == "RetainedEarningsAccumulatedDeficit" else v) for t, v in BS]    # one unit of rounding
    assert zero(off, unit=1000) == x.PROVEN and zero([(t, v + 3 if t == "RetainedEarningsAccumulatedDeficit" else v) for t, v in BS], unit=1000) == x.MISSING
    # an explicit zero needs none of it
    assert zero([("LongTermDebtNoncurrent", 0), ("DebtCurrent", 0)]) == x.ZERO


CF = [("NetCashProvidedByUsedInOperatingActivities", 90), ("NetCashProvidedByUsedInInvestingActivities", -40), ("ProceedsFromStockOptionsExercised", 6),
      ("PaymentsForRepurchaseOfCommonStock", 26), ("NetCashProvidedByUsedInFinancingActivities", -20), ("CashAndCashEquivalentsPeriodIncreaseDecrease", 30)]


def paid(rows, **k):
    s = sheet(rows, stmt="CF", qtrs=4, **k)
    return books(YEAR._replace(facts=tuple(f for f in s.facts if f.version == G), statements=(s,))).dividends()


def test_f9_dividends_apart_and_their_zero():
    b = books(YEAR._replace(facts=YEAR.facts + (fact("CommonStockDividendsPerShareDeclared", "0.40", qtrs=4), fact("PaymentsOfDividendsCommonStock", 12, qtrs=4))))
    got = b.dividends()
    assert (got["declared"].value, got["paid"], got["in_all"].value) == (N("0.40"), x.NONE, 12)
    a_share = books(YEAR._replace(facts=YEAR.facts + (fact("CommonStockDividendsPerShareCashPaid", "0.40", qtrs=4, uom="USD/shares"),)))
    assert a_share.dividends()["paid"].value == N("0.40")
    assert paid(CF)["in_all"].state == x.PROVEN
    assert paid(CF + [("OwnLast", 1)], own={"OwnLast"})["in_all"].state == x.PROVEN         # after the total
    for bad in ([(t, v + 5) if t == "ProceedsFromStockOptionsExercised" else (t, v) for t, v in CF], [("PaymentsOfDividends" if t.startswith("PaymentsFor") else t, v) for t, v in CF],
                [("ProceedsFromPaymentsForOtherFinancingActivities" if t.startswith("Proceeds") else t, v) for t, v in CF], [r for r in CF if "Investing" not in r[0]]):
        assert paid(bad)["in_all"] == x.NONE
    assert paid(CF, own={"ProceedsFromStockOptionsExercised"})["in_all"] == x.NONE


def test_f10_shares_issued():
    seg = "EquityComponents=CommonStock;"

    def issued(*facts, eq=()):
        s = x.Statement("EQ", 5, tuple(x.Line(n, f.tag, G, False) for n, f in enumerate(eq, 1)), tuple(eq))
        return books(YEAR._replace(facts=YEAR.facts + tuple(facts), statements=(s,))).issued()
    assert issued(fact("StockIssuedDuringPeriodSharesNewIssues", 10, qtrs=4, uom="shares", segments=seg)).state == x.VALUE
    assert issued(fact("ProceedsFromIssuanceOfCommonStock", 5, qtrs=4), fact("StockIssuedDuringPeriodSharesNewIssues", 0, qtrs=4, uom="shares")).value == 5
    assert issued(fact("StockIssuedDuringPeriodValueNewIssues", 0, qtrs=4)).state == x.ZERO
    assert issued(fact("ProceedsFromIssuanceOfCommonStock", 0, qtrs=4)) == x.NONE == issued()      # no cash proves nothing, silence neither
    held = lambda v, d: fact("SharesOutstanding", v, d, uom="shares", segments=seg)  # noqa: E731
    back = fact("StockRepurchasedDuringPeriodShares", 10, qtrs=4, uom="shares", segments=seg)
    assert issued(eq=(held(100, "20101231"), back, held(90, "20111231"))).state == x.PROVEN
    # ten issued and ten bought back: the same number at both ends, and the lines say so
    new = fact("StockIssuedDuringPeriodSharesShareBasedCompensation", 10, qtrs=4, uom="shares", segments=seg)
    assert issued(eq=(held(100, "20101231"), new, back, held(100, "20111231"))) == x.NONE == issued(eq=(held(100, "20101231"), held(90, "20111231")))
    assert issued(eq=(held(100, "20101231"), held(100, "20111231"))).state == x.PROVEN


def test_f11_every_tag_of_the_registry_is_here_and_no_other():
    import json
    items = json.loads((ROOT / "config" / "research_published_rules_coverage_v1.json").read_text(encoding="utf-8"))["R6_facts"]["items"]
    for name, tags in {**x.FLOWS, **x.INSTANTS, "gross_profit": ("GrossProfit",), "equity": ("StockholdersEquity",), "debt_short": ("DebtCurrent",),
                       "debt_total": ("DebtLongtermAndShorttermCombinedAmount",), "equity_issued": tuple(t for t, _u in x.ISSUED),
                       "dividends_declared_per_share": (x.PER_SHARE["declared"],), "dividends_paid_per_share": (x.PER_SHARE["paid"],)}.items():
        assert tuple(items[name]["tags"]) == tuple(tags), name


@pytest.mark.parametrize("a,b,word", [(x.got(N(3)), x.got(N(2)), x.VALUE), (x.got(N(3)), x.NONE, x.MISSING), (x.got(N(0)), x.Got(x.PROVEN, N(0)), x.PROVEN), (x.got(N(3)), x.Got(x.AMBIGUOUS), x.AMBIGUOUS),
                                      (x.got(N(0)), x.got(N(0)), x.ZERO)])
def test_f12_sums(a, b, word):
    assert x.plus(a, b).state == word


SH = lambda v, d="20111231", **k: fact("CommonStockSharesOutstanding", v, d, uom="shares", **k)  # noqa: E731


def test_s1_a_count_as_stated_or_issued_less_treasury():
    of = lambda *f: (lambda b: x.shares_at(b, b.year, "20111231"))(books(YEAR._replace(facts=YEAR.facts + f)))  # noqa: E731
    assert of(SH(100)).value == 100
    issued, held = fact("CommonStockSharesIssued", 110, uom="shares"), fact("TreasuryStockCommonShares", 10, uom="shares")
    assert of(issued, held).value == 100 and of(issued) == x.NONE                           # nobody spoke of treasury shares
    a, b = (SH(v, segments=f"ClassOfStock=CommonClass{c};") for v, c in ((60, "A"), (40, "B")))
    assert of(SH(100), a, b) == x.NONE and of(SH(100), a).value == 100                      # two classes: each needs its own symbol and close
    assert x._class_of("StatementClassOfStock=CommonClassA;") == "CommonClassA" and x._class_of("ClassOfStock=CommonClassA;EquityComponents=CommonStock;") is None


def test_s2_the_latest_observation_that_is_known():
    q = Q1._replace(facts=(SH(105, "20120331"), SH(100), fact(x.COVER, 107, "20120430", uom="shares")))
    b = books(YEAR._replace(facts=YEAR.facts + (SH(101),)), q)
    assert [(c.ddate, c.value, c.cover) for c in x.counts(b)] == [("20120430", 107, True), ("20120331", 105, False), ("20111231", 100, False)]
    assert x.latest_count(b, D(2012, 6, 29), []).value == 107
    # the latest report has two classes: the one class of the year before is no answer
    two = tuple(SH(v, "20120331", segments=f"ClassOfStock=CommonClass{c};") for v, c in ((60, "A"), (45, "B"))) + (SH(105, "20120331"),)
    assert x.latest_count(books(YEAR._replace(facts=YEAR.facts + (SH(101),)), Q1._replace(facts=two)), D(2012, 6, 29), []) == x.NONE


def test_s3_a_split_is_applied_once_and_only_when_the_filings_agree():
    """2 for 1 on 16 July 2012. The 10-K says 100; the next 10-Q says 210 at its own date and 200 for the year's end."""
    two = x.Split(D(2012, 7, 16), N(2))
    year = YEAR._replace(facts=YEAR.facts + (SH(100),))
    q = Q2._replace(facts=(SH(210, "20120630"), SH(200)))
    known, early = books(year, q, day=D(2012, 8, 31)), books(year, day=D(2012, 7, 31))
    said = x.stated(known.reports)
    assert x.documented(two, said) and not x.documented(two, x.stated(early.reports))
    of_year, of_q = x.Count("20111231", D(2012, 3, 1), "a1", x.VALUE, N(100)), x.counts(known)[0]
    assert x.on_basis(of_year, D(2012, 8, 31), [two], said).value == 200                    # doubled, once
    assert (of_q.ddate, of_q.value) == ("20120630", 210) and x.on_basis(of_q, D(2012, 8, 31), [two], said).value == 210          # already on the new basis
    assert x.latest_count(early, D(2012, 7, 31), [two]).state == x.AMBIGUOUS                 # no filing has confirmed it yet
    assert x.latest_count(early, D(2012, 7, 31), []).value == 100 and x.on_basis(of_year, D(2012, 7, 13), [two], said).value == 100
    # a filing accepted after the split that still gives the old basis
    old = Q2._replace(facts=(SH(105, "20120630"), SH(100)))
    later = filing(30, "10-Q", "20120930", D(2012, 11, 9), [SH(212, "20120930"), SH(200)])
    b = books(year, old, later, day=D(2012, 11, 30))
    c = x.Count("20120630", D(2012, 8, 10), "a3", x.VALUE, N(105))
    assert x.on_basis(c, D(2012, 11, 30), [two], x.stated(b.reports)).value == 210
    # without an earlier date in the filing nothing says which basis it is on; nor does a ratio that is nearly one
    bare = books(year, Q2._replace(facts=(SH(210, "20120630"),)), later, day=D(2012, 11, 30))
    assert x.on_basis(c._replace(value=N(210)), D(2012, 11, 30), [two], x.stated(bare.reports)).state == x.AMBIGUOUS
    near = x.Split(D(2012, 7, 16), N("1.03"))
    q3 = Q2._replace(facts=(SH(103, "20120630"), SH("101.5")))
    b = books(year, q3, day=D(2012, 8, 31))
    assert x.on_basis(x.counts(b)[0], D(2012, 8, 31), [near], x.stated(b.reports)).state == x.AMBIGUOUS
