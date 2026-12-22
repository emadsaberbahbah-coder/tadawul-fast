"""The cases of ChatGPT's sixth review of study Y's rules (881f3758, 22 Dec 2026): seven P1 and one P2. All of them are rebuilt here from
the words of its findings, on the helpers of the three test files. Its own file of 43 cases (10,888 bytes, SHA-256
08f436314dfa4fc396d50249dabcfe73e442038a823ae9e279e4e3587fb06524) stayed in its workspace: nothing is fetched from there without the
owner's word. Every defect has the control that it named, or one beside it."""
import datetime as dt
import sys
from decimal import Decimal as N
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "scripts"), str(ROOT / "tests")]

import research_rules_facts as rf  # noqa: E402
import research_rules_gates as rg  # noqa: E402
import test_research_rules_facts as f  # noqa: E402
import test_research_rules_gates as g  # noqa: E402

D = dt.date
ENDS = ("20101231", "20111231")
A_, B_ = "ClassOfStock=CommonClassA;EquityComponents=CommonStock;", "ClassOfStock=CommonClassB;EquityComponents=CommonStock;"
OLD, FLAT = f.held(100, "20101231"), (f.held(100, "20101231"), f.held(100))
LESS = (OLD, f.moved(10), f.held(90))                                                         # ten bought back, and ten fewer at the end
GRANT = "StockIssuedDuringPeriodSharesShareBasedCompensation"
annual = lambda *facts: f.YEAR._replace(facts=f.YEAR.facts + tuple(facts))  # noqa: E731
both = lambda make, *v: tuple(make(n, d) for n, d in zip(v, ENDS))  # noqa: E731
columns = lambda **of: tuple(f.held(v, d, seg) for seg, v in of.items() for d in ENDS)  # noqa: E731
CLASSES = {A_: 100, B_: 40}


# --------------------------------------------------------------------- P1-1: every printed column of all against its classes
@pytest.mark.parametrize("all_,ok", [(150, False), (140, True)])
def test_p1_1_a_column_of_all_is_the_sum_of_its_classes(all_, ok):
    eq = columns(**CLASSES) + columns(**{f.STOCK: all_})
    got = f.why(*both(f.SH, 140, 140), eq=eq)
    assert got == (("", rf.PROVEN) if ok else ("the classes are not the column of all", rf.AMBIGUOUS))
    assert f.why(*both(f.SH, 140, 140), eq=columns(**CLASSES)) == ("", rf.PROVEN)             # without a column of all: the sheet alone


def test_p1_1_with_a_treasury_the_column_of_all_may_be_before_it_or_after_it():
    own = tuple(f.held(5, d, f.OWN, "TreasuryStockShares") for d in ENDS)
    for all_, ok in ((140, True), (145, True), (135, True), (150, False)):
        assert (f.why(eq=columns(**CLASSES) + columns(**{f.STOCK: all_}) + own)[1] == rf.PROVEN) == ok, all_


# --------------------------------------------------------------------- P1-2: a class is one wherever it is told
A = f.CLASS("A", 100)
NO_A = f.fact("CommonStockSharesOutstanding", 0, uom="shares", segments="ClassOfStock=CommonClassAMember;")       # the same class, spelled otherwise


@pytest.mark.parametrize("rows,value", [((A, NO_A), None), ((NO_A, A), None), ((A,), 100), ((A, f.CLASS("B", 0)), 100)])
def test_p1_2_one_class_with_a_number_and_a_zero(rows, value):
    b = f.books(annual(f.SH(100), *rows))
    got = rf.latest_count(b.reports, f.PLAIN)
    assert got.value == value and got.there == (value is not None)


@pytest.mark.parametrize("printed", [False, True])
def test_p1_2_classes_that_only_the_columns_of_equity_tell(printed):
    def now(*cols):
        st = (rf.Statement("EQ", 5, (), tuple(cols)),) if printed else ()
        b = f.books(f.YEAR._replace(facts=f.YEAR.facts + (f.SH(100),) + (() if printed else tuple(cols)), statements=st))
        return rf.latest_count(b.reports, f.PLAIN), rf.one_class(b.reports)
    got, single = now(f.held(60, seg=A_), f.held(40, seg=B_))
    assert not got.there and not single                                                      # two classes: no market value of one
    got, single = now(f.held(100, seg=A_))
    assert got.value == 100 and single                                                       # one class with all the shares
    got, single = now(f.held(60, seg=A_))
    assert not got.there and not single                                                      # class A has 60 of the 100: somebody else has the rest
    got, single = now(f.held(100, seg=f.STOCK))
    assert got.value == 100 and single                                                       # the column of all common stock is no class


def test_p1_2_what_is_a_class_of_common_stock():
    a = "CommonClassA"
    assert rf._class_in("ClassOfStock=CommonClassA;") == a == rf._class_in("StatementClassOfStock=CommonClassAMember;") == rf._class_in(A_) == rf._class_in("EquityComponents=CommonStockMember;ClassOfStock=CommonClassA;")
    for other in (None, "", f.STOCK, "ClassOfStock=SeriesAPreferredStock;", "ClassOfStock=CommonClassA;EquityComponents=TreasuryStock;", "ClassOfStock=CommonClassA;EquityComponents=PreferredStock;",
                  "ClassOfStock=CommonClassA;EquityComponents=CommonStock;Scenario=Restated;", "ClassOfStock=CommonClassA;ClassOfStock=CommonClassB;", "CommonClassA;"):
        assert rf._class_in(other) is None, other
    # the treasury's shares of class A, and a class of preferred stock, are no classes of common stock with shares
    for seg in ("ClassOfStock=CommonClassA;EquityComponents=TreasuryStock;", "ClassOfStock=SeriesAPreferredStock;EquityComponents=CommonStock;"):
        b = f.books(annual(f.SH(100), f.held(5, seg=seg)))
        assert rf.latest_count(b.reports, f.PLAIN).value == 100 and rf.one_class(b.reports)
    # the columns tell two classes at the end of March, where the sheet of March has no number of its own
    q1 = f.Q1._replace(facts=(f.held(60, "20120331", A_), f.held(45, "20120331", B_)))
    b = f.books(annual(f.SH(100)), q1)
    assert not rf.one_class(b.reports) and not rf.latest_count(b.reports, f.PLAIN).there


def test_p1_2_the_change_of_classes_that_the_columns_tell():
    cols = lambda a, b, d: (f.held(a, d, A_), f.held(b, d, B_), f.SH(a + b, d))  # noqa: E731
    b = f.books(annual(*cols(60, 41, "20111231"), *cols(60, 40, "20101231")))
    assert [v.value for v in rf.two_year_ends(b, f.PLAIN)] == [101, 100]                      # they add up to the sheet's number at each end
    b = f.books(annual(*cols(60, 41, "20111231"), *cols(60, 40, "20101231"), f.held(110, seg=f.STOCK)))
    assert not all(v.there for v in rf.two_year_ends(b, f.PLAIN))                            # the statement's own column of all says 110
    b = f.books(annual(*cols(60, 41, "20111231"), *cols(60, 40, "20101231"), f.held(101, seg=f.STOCK), f.held(110, seg=None)))
    assert not all(v.there for v in rf.two_year_ends(b, f.PLAIN))                            # one of its two columns of all does
    b = f.books(annual(*cols(60, 41, "20111231"), *cols(60, 40, "20101231"), f.held(101, seg=f.STOCK), f.held(101, seg=None)))
    assert [v.value for v in rf.two_year_ends(b, f.PLAIN)] == [101, 100]


# --------------------------------------------------------------------- P1-3: the parts of a year, also where they overlap
part = lambda v, qtrs, ddate="20111231": f.moved(v)._replace(qtrs=qtrs, ddate=ddate)  # noqa: E731
NOT_THE_YEAR = ("the parts of the year are not the year", rf.AMBIGUOUS)


@pytest.mark.parametrize("parts,ok", [
    ((part(9, 2, "20110630"), part(6, 3, "20110930")), False),                               # six months with 9 inside nine months with 6
    ((part(6, 2, "20110630"), part(9, 3, "20110930")), True),
    ((part(6, 2, "20110630"), part(7, 1, "20110630")), False),                               # the second quarter alone has more than the half year
    ((part(6, 2, "20110630"), part(9, 3, "20110930"), part(2, 1)), False),                   # nine months and the last quarter are eleven
    ((part(4, 1, "20110331"), part(9, 3, "20110930"), part(8, 3)), False),                   # January to March 4, to September 9, April to December 8
    ((part(4, 1, "20110331"), part(9, 3, "20110930"), part(6, 3)), True),
    ((part(10, 3, "20110930"), part(10, 2, "20110630"), part(10, 1, "20110331")), True)])     # all ten in the first quarter
def test_p1_3_the_parts_can_be_true_together(parts, ok):
    assert f.why(eq=LESS + parts) == (("", rf.PROVEN) if ok else NOT_THE_YEAR)


def test_p1_3_each_number_within_its_own_rounding():
    big = (f.held(100000, "20101231"), f.moved(10000), f.held(90000))                        # told in thousands
    assert f.why(eq=big + (part(9000, 2, "20110630"), part(8000, 3, "20110930")))[1] == rf.PROVEN          # 8,500 both times, rounded
    assert f.why(eq=big + (part(9000, 2, "20110630"), part(7000, 3, "20110930"))) == NOT_THE_YEAR


# --------------------------------------------------------------------- P1-4: a reconciliation that is not complete proves nothing
ALL_BACK = f.fact("StockRepurchasedDuringPeriodShares", 10, qtrs=4, uom="shares")             # ten bought back, of the company


def test_p1_4_a_repurchase_in_all_beside_shares_that_do_not_move():
    no = ("a repurchase that no column takes up", rf.MISSING)
    assert f.why(ALL_BACK, eq=FLAT) == no == f.why(eq=(*FLAT, ALL_BACK))                      # beside the statement, and in its column of the total
    assert f.why(ALL_BACK, eq=LESS) == ("", rf.PROVEN) == f.why(eq=(*LESS, ALL_BACK))         # the column of common stock takes it up
    issued_ = tuple(f.held(100, d, tag="SharesIssued") for d in ENDS)
    own = lambda was, bought, now: (f.held(was, "20101231", f.OWN, "TreasuryStockShares"), f.moved(bought, seg=f.OWN), f.held(now, seg=f.OWN, tag="TreasuryStockShares"))  # noqa: E731
    assert f.why(ALL_BACK, eq=issued_ + own(5, 10, 15))[1] == rf.PROVEN and f.why(ALL_BACK, eq=issued_ + own(5, 7, 12))[0] == no[0]       # the treasury's column does
    assert f.why(ALL_BACK._replace(value=N(0)), eq=LESS)[0] == no[0]                         # none in all, and ten in the column
    assert f.why(ALL_BACK._replace(value=N(0)), eq=issued_ + own(5, 10, 15))[0] == no[0] and f.why(ALL_BACK._replace(value=N(0)), eq=FLAT)[1] == rf.PROVEN
    retired = (f.held(100, "20101231", tag="SharesIssued"), f.moved(4), f.held(96, tag="SharesIssued"))
    assert f.why(ALL_BACK, eq=retired + own(5, 6, 11))[1] == rf.PROVEN and f.why(ALL_BACK, eq=retired + own(5, 5, 10))[0] == no[0]       # four retired and six kept
    assert f.why(ALL_BACK, eq=LESS + own(5, 10, 15))[1] == rf.PROVEN                         # ten fewer outstanding, and the same ten in the treasury
    assert f.why(ALL_BACK, eq=retired + own(5, 10, 15))[0] == no[0]                          # four and ten are not ten
    of_a = ALL_BACK._replace(segments="ClassOfStock=CommonClassA;")                           # told of a class, beside a statement that has no such column
    assert f.why(of_a, eq=FLAT) == ("a column without its counts", rf.MISSING) and f.why(of_a._replace(segments="ClassOfStock=SeriesAPreferredStock;"), eq=FLAT)[1] == rf.PROVEN
    assert f.why(ALL_BACK._replace(qtrs=1), eq=FLAT) == NOT_THE_YEAR                         # ten in the last quarter of a year that has none


def test_p1_4_a_movement_without_its_amount():
    no = ("a movement without its amount", rf.MISSING)
    assert f.why(eq=(*FLAT, f.moved(None, GRANT))) == no
    st = lambda *lines, facts=FLAT: rf.Statement("EQ", 5, tuple(rf.Line(n, tag, f.G, br) for n, (tag, br) in enumerate(lines, 1)), tuple(facts))  # noqa: E731
    told = lambda s: (lambda b: (rf.roll(b.annual).why, b.issued().state))(f.books(f.YEAR._replace(statements=(s,))))  # noqa: E731
    rows = (("SharesOutstanding", False), (GRANT, False))
    assert told(st(*rows)) == no                                                             # the line is printed, and no number in any column or year
    assert told(st(("SharesOutstanding", False), (GRANT, True))) == ("", rf.PROVEN)          # in brackets: no line of the statement
    last_year = f.moved(5, GRANT)._replace(ddate="20101231")
    assert told(st(*rows, facts=(*FLAT, last_year))) == ("", rf.PROVEN)                      # five the year before, and a dash this year
    assert f.why(eq=(f.held(None, "20101231"), f.held(100)))[0] == "a column without its counts"
    amended = f.filing(7, "10-K/A", "20111231", D(2012, 4, 2), statements=(rf.Statement("EQ", 5, (), (f.moved(0, GRANT),)),))
    first = f.YEAR._replace(statements=(st(*rows, facts=(*FLAT, f.moved(None, GRANT))),))
    assert f.books(first).issued() == rf.NONE and f.books(first, amended).issued().state == rf.PROVEN      # the amendment gives the number


def test_p1_4_treasury_shares_of_a_class_and_no_column_of_the_treasury():
    held_a = tuple(f.CLASS("A", 5, d, rf.HELD) for d in ENDS)
    own = lambda n: tuple(f.held(n, d, f.OWN, "TreasuryStockShares") for d in ENDS)  # noqa: E731
    assert f.why(*held_a, eq=columns(**CLASSES)) == ("a treasury that no column tells of", rf.MISSING)
    assert f.why(eq=columns(**CLASSES)) == ("", rf.PROVEN) == f.why(*held_a, eq=columns(**CLASSES) + own(5))
    assert f.why(*held_a, eq=columns(**CLASSES) + own(8)) == ("the treasury of the balance sheet is not the statement's", rf.AMBIGUOUS)


# --------------------------------------------------------------------- P1-5: a zero of issues is the statement of equity's
@pytest.mark.parametrize("zero", [f.fact(f.NEW, 0, qtrs=4, uom="shares"), f.fact(f.VALUE_NEW, 0, qtrs=4)])
def test_p1_5_a_bare_zero_is_no_evidence(zero):
    assert f.issued(zero) == rf.NONE and f.issued(eq=(zero,)).state == rf.ZERO
    printed = lambda stmt, fact: f.books(f.YEAR._replace(statements=(rf.Statement(stmt, 5, (), (fact,)),))).issued()  # noqa: E731
    assert printed("EQ", zero).state == rf.ZERO and printed("CF", zero) == rf.NONE == printed("BS", zero)                 # another statement is not the one of equity
    own_tag = f.YEAR._replace(facts=f.YEAR.facts + (zero,), statements=(rf.Statement("EQ", 5, (), (zero._replace(version="own"),)),))
    assert f.books(own_tag).issued() == rf.NONE                                              # the statement prints the filer's own tag of that name
    assert f.issued(zero, eq=LESS).state == rf.PROVEN                                        # then the columns say it, or nobody


def test_p1_5_and_does_not_make_y3_complete():
    def states(printed):
        made = g.company() if printed else g.company(**{g.NEW_ISSUES: None})
        filings = [x for some in made.sets.values() for x in some]
        bare = () if printed else lambda x: tuple(f.fact(g.NEW_ISSUES, 0, d, 4) for d in (x.period, rf.back(x.period, 12)))
        return rg.inputs(rf.Issuer([x if printed else x._replace(facts=x.facts + bare(x)) for x in filings]), g.F, [], g.FULL)[0]
    assert rg.complete(states(True), "Y3") and states(True)["equity_issued"] == rf.ZERO
    assert not rg.complete(states(False), "Y3") and states(False)["equity_issued"] == rf.MISSING
    assert all(rg.complete(states(False), r) for r in rg.RULES if r != "Y3")


# --------------------------------------------------------------------- P1-6: figures that contradict one another are used by nobody
DEBT = ("debt_total", "debt_short", "debt_long")
debt = lambda **of: (lambda b: [b.instant(item).state if b.instant(item).value is None else b.instant(item).value for item in DEBT])(  # noqa: E731
    f.books(annual(*(f.fact(tag, v) for tag, v in of.items()))))


def test_p1_6_a_total_of_debt_that_is_less_than_its_parts():
    assert debt(DebtLongtermAndShorttermCombinedAmount=0, DebtCurrent=10, LongTermDebtNoncurrent=100) == [rf.AMBIGUOUS] * 3
    assert debt(DebtLongtermAndShorttermCombinedAmount=110, DebtCurrent=10, LongTermDebtNoncurrent=100) == [110, 10, 100]
    assert debt(DebtLongtermAndShorttermCombinedAmount=130, DebtCurrent=10, LongTermDebtNoncurrent=100) == [130, 10, 100]     # a whole may hold more than the two
    assert debt(DebtLongtermAndShorttermCombinedAmount=0, LongTermDebtNoncurrent=100)[0] == rf.AMBIGUOUS                    # one part is enough to say so
    assert debt(DebtLongtermAndShorttermCombinedAmount=5, LongTermDebtCurrent=4, ShortTermBorrowings=4) == [rf.AMBIGUOUS, rf.AMBIGUOUS, rf.AMBIGUOUS]
    assert debt(DebtCurrent=10, LongTermDebtCurrent=8, ShortTermBorrowings=5, LongTermDebtNoncurrent=100) == [rf.AMBIGUOUS, rf.AMBIGUOUS, 100]
    assert debt(DebtCurrent=10, LongTermDebtCurrent=8, ShortTermBorrowings=5, LongTermDebtNoncurrent=100, DebtLongtermAndShorttermCombinedAmount=110) == [110, rf.AMBIGUOUS, 100]
    assert debt(DebtCurrent=13, LongTermDebtCurrent=8, ShortTermBorrowings=5, LongTermDebtNoncurrent=100) == [113, 13, 100]
    thousands = debt(DebtLongtermAndShorttermCombinedAmount=110000, DebtCurrent=10000, LongTermDebtNoncurrent=101000)
    assert thousands == [110000, 10000, 101000] and debt(DebtLongtermAndShorttermCombinedAmount=110000, DebtCurrent=10000, LongTermDebtNoncurrent=102000) == [rf.AMBIGUOUS] * 3
    # the year ends of Y3 read the same verdict
    b = f.books(annual(f.fact("DebtLongtermAndShorttermCombinedAmount", 0, "20101231"), f.fact("LongTermDebtNoncurrent", 100, "20101231"), f.fact("LongTermDebtNoncurrent", 90)))
    assert [v.state for v in b.year_ends("debt_long", 2)] == [rf.VALUE, rf.AMBIGUOUS]


def test_p1_6_the_three_numbers_of_shares_on_one_sheet():
    def count(*facts):
        b = f.books(annual(*facts))
        return rf.count_at(b.year, "20111231").state, rf.latest_count(b.reports, f.PLAIN).value
    assert count(f.SH(100), f.IN_ISSUE(100), f.HELD(5)) == (rf.AMBIGUOUS, None)                # issued less treasury is 95
    assert count(f.SH(95), f.IN_ISSUE(100), f.HELD(5)) == (rf.VALUE, 95) == count(f.SH(95), f.IN_ISSUE(100), f.HELD(-5))
    assert count(f.SH(100), f.IN_ISSUE(90)) == (rf.AMBIGUOUS, None) and count(f.SH(90), f.IN_ISSUE(100)) == (rf.VALUE, 90)       # more outstanding than issued
    assert count(f.SH(95000), f.IN_ISSUE(100000), f.HELD(5000)) == (rf.VALUE, 95000) and count(f.SH(96000), f.IN_ISSUE(100000), f.HELD(5000))[0] == rf.AMBIGUOUS
    # the roll of the year reads the same verdict
    issued_ = tuple(f.held(100, d, tag="SharesIssued") for d in ENDS)
    assert f.why(*both(f.SH, 100, 100), *both(f.IN_ISSUE, 90, 90), eq=issued_) == ("the balance sheet contradicts itself", rf.AMBIGUOUS)


def test_p1_6_the_owners_and_the_minority_are_one_sum():
    eq = lambda own, everyone, minority: (lambda b: [b.instant(i).state for i in ("equity", "minority")])(  # noqa: E731
        f.books(annual(f.fact("StockholdersEquity", own), f.fact(rf.WITH_MINORITY, everyone), f.fact("MinorityInterest", minority))))
    assert eq(500, 520, 20) == [rf.VALUE, rf.VALUE] and eq(500, 520, 0) == [rf.AMBIGUOUS] * 2 == eq(500, 500, 20)
    assert eq(500, 500, 0) == [rf.VALUE, rf.ZERO]


# --------------------------------------------------------------------- P1-7: a month that waits, and a month that lacks the evidence
def test_p1_7_a_fully_observed_month_without_a_verdict_breaks_the_run():
    fs = g.months(D(2010, 1, 1), 121)
    passes = lambda n: g.rows((100, 60), (20, 12), tag=str(n))  # noqa: E731
    fails, few = g.rows((100, 59), (20, 12), tag="x"), g.rows((100, 60), (19, 12), tag="y")
    wide = rg.judge({**{d: passes(n) for n, d in enumerate(fs[:120])}, fs[120]: fails}, set(fs))
    main = rg.judge({**{d: passes(n) for n, d in enumerate(fs[:120])}, fs[120]: few}, set(fs))
    assert (wide[fs[120]].word, main[fs[120]].word, main[fs[120]].observed) == ("fail", "unassessed", True)
    assert rg.start(wide, main, fs) is None
    six = {r: (wide, main) for r in rg.RULES}
    assert rg.common({r: rg.start(wide, main, fs) for r in rg.RULES}, six, fs)["all"]["enough"] is False
    assert rg.common(dict.fromkeys(rg.RULES, fs[0]), six, fs)["all"] == {"start": fs[0], "months": 120, "enough": False}
    # the same month while its twelve months are not over: it waits, and the 120 stand
    wide, main = (rg.judge({**{d: passes(n) for n, d in enumerate(fs[:120])}, fs[120]: last}, set(fs[:120])) for last in (fails, few))
    assert (wide[fs[120]].word, wide[fs[120]].observed) == ("unassessed", False) and rg.start(wide, main, fs) == fs[0]
    assert rg.common(dict.fromkeys(rg.RULES, fs[0]), {r: (wide, main) for r in rg.RULES}, fs)["all"] == {"start": fs[0], "months": 120, "enough": True}


# --------------------------------------------------------------------- P2: shares that were turned between the two counts
def test_p2_a_conversion_after_both_counts_does_not_touch_them():
    two = lambda a, b, d: (f.CLASS("A", a, d), f.CLASS("B", b, d), f.SH(a + b, d))  # noqa: E731
    turned = lambda d, q: f.fact("ConversionOfStockSharesConverted1", 5, d, q, "shares")  # noqa: E731
    year = annual(*two(60, 41, "20111231"), *two(60, 40, "20101231"))

    def ends(*march):
        b = f.books(year, f.Q1._replace(facts=(*two(60, 41, "20120331"), *march)))
        return [v.value for v in rf.two_year_ends(b, rf.Basis(D(2012, 6, 29), [], b.reports))]
    assert ends() == [101, 100] == ends(turned("20120331", 1))                               # in the first quarter of 2012: after both year ends
    assert ends(turned("20111231", 4)) == [None, None] == ends(turned("20111231", 1))        # a later filing says some were turned within the year
    assert ends(turned("20101231", 4)) == [101, 100]                                         # the year before the first count
    # month by month the last quarter lies between the counts
    b = f.books(year, f.Q1._replace(facts=(*two(60, 41, "20120331"), turned("20120331", 1))))
    basis = rf.Basis(D(2012, 6, 29), [], b.reports)
    assert rf.monthly_counts(b.reports, [[r for r in b.reports if r.annual]], basis)[0].state == rf.AMBIGUOUS
