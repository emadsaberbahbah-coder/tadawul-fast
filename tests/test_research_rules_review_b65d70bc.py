"""ChatGPT's regression cases of its fifth review of study Y's rules (b65d70bc, 22 Dec 2026), on the helpers of the three test files. They
are its own, but for what did not arrive whole and is rebuilt from its findings, each marked so: P1-1, the helpers of P1-2, the end of P1-6
and the head of P2. In P1-7, b1 is the availability of B1's own two prices. One rebuilt expectation was wrong and is corrected: P1-6, the
zero of new issues (its sixth review, on 881f3758)."""
import datetime as dt
import sys
from decimal import Decimal as N
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "scripts"), str(ROOT / "tests")]

import research_rules_audit as audit  # noqa: E402
import research_rules_facts as rf  # noqa: E402
import research_rules_gates as rg  # noqa: E402
import research_rules_identity as rid  # noqa: E402
import test_research_rules_facts as f  # noqa: E402
import test_research_rules_gates as g  # noqa: E402
import test_research_rules_identity as i  # noqa: E402

D = dt.date
ENDS = ("20101231", "20111231")


@pytest.mark.parametrize("cut", [False, True])
def test_p1_1(cut):
    """Rebuilt: the first security has no bar in the ten sessions to 29 June 2012 and trades again on 2 July; the second trades throughout.
    A suspension hands no symbol over, with the later bars and without them."""
    old, new = "ZQA_OLD.US", "ZQA.US"
    at = D(2012, 6, 29)
    days = [d for d in i.DAYS if not cut or d <= at]
    k = i.DAYS.index(at)
    halted = [d for d in days if not i.DAYS[k - 9] <= d <= at]
    since = audit.holders({old: halted, new: days}, i.DAYS)
    for day in (i.DAYS[k - 1], at, *(() if cut else (i.DAYS[k + 1],))):
        assert since(new, day) is None and since(old, day) is None
    trading = i.DAYS[k - 9]
    assert rid.sole_holder({old: (i.DAYS[0], i.DAYS[k - 10]), new: (i.DAYS[0], at)}, trading) == {old: None, new: None}


annual = lambda *facts: f.YEAR._replace(facts=f.YEAR.facts + tuple(facts))  # noqa: E731
A = f.CLASS("A", 100)
ALIAS = f.fact("CommonStockSharesOutstanding", 60, uom="shares", segments="ClassOfStock=CommonClassAMember;")                 # rebuilt
COVER_B = (f.fact(rf.COVER, 100, uom="shares", segments="ClassOfStock=CommonClassB;", version="dei/2011"),                    # rebuilt
           f.fact(rf.COVER, 100, uom="shares", version="dei/2011"))


@pytest.mark.parametrize("rows", [(A, ALIAS), (ALIAS, A), (A, *COVER_B)])
def test_p1_2(rows):
    b = f.books(annual(f.SH(100), *rows))
    assert not rf.latest_count(b.reports, f.PLAIN).there


def test_p1_3():
    conv = f.fact("ConversionOfStockSharesConverted1", 90, "20111231", 4, "shares")
    b = f.books(annual(f.SH(100), A, f.SH(90, "20101231"), f.CLASS("B", 90, "20101231"), conv))
    assert not all(v.there for v in rf.two_year_ends(b, f.PLAIN))


@pytest.mark.parametrize("a,ok", [(60, False), (120, True)])
def test_p1_4(a, ok):
    year = annual(f.SH(100), f.CLASS("A", 60), f.CLASS("B", 40))
    q = f.Q2._replace(facts=(f.SH(200), f.CLASS("A", a), f.CLASS("B", 200 - a)))
    day = D(2012, 8, 31)
    b = f.books(year, q, day=day)
    basis = rf.Basis(day, [f.TWO], b.reports)
    assert basis.documented(f.TWO) == ok
    got = rf.monthly_counts(b.reports, [[r for r in b.reports if r.annual]], basis)
    if ok:
        assert [v.value for v in got] == [200, 200]
    else:
        assert not all(v.there for v in got)


OLD = f.held(100, "20101231")
FLAT = (OLD, f.held(100))
GRANT = f.moved(10, "StockIssuedDuringPeriodSharesShareBasedCompensation")


@pytest.mark.parametrize("nine,q4,ok", [(9, 9, False), (None, -2, False), (9, 1, True)])
def test_p1_5(nine, q4, ok):
    eq = [OLD, f.moved(10), f.held(90), f.moved(q4)._replace(qtrs=1)]
    if nine is not None:
        eq.append(f.moved(nine)._replace(qtrs=3, ddate="20110930"))
    got = f.issued(eq=eq)
    assert got.state == rf.PROVEN if ok else not got.there


@pytest.mark.parametrize("n", [5, 9])
def test_p1_6_treasury(n):
    eq = [f.held(100, d, tag="SharesIssued") for d in ENDS]
    eq += [f.held(5, d, f.OWN, "TreasuryStockShares") for d in ENDS]
    sheet = [v for d in ENDS for v in (f.IN_ISSUE(100, d), f.SH(95, d), f.HELD(n, d))]
    got = f.issued(*sheet, eq=eq)                                                             # rebuilt from here
    assert (got.state == rf.PROVEN) == (n == 5)


def test_p1_6_zero():
    """Rebuilt: a reported zero of new issues beside a grant of ten shares and ten bought back. Corrected after the sixth review (881f3758),
    which found the rebuilt expectation wrong: the zero counts only as a statement of equity prints it (R6), and a bare one says nothing."""
    zero = f.fact(f.NEW, 0, qtrs=4, uom="shares")
    assert not f.issued(zero).there and f.issued(eq=(zero,)).state == rf.ZERO == f.issued(eq=(*FLAT, zero)).state
    assert not f.issued(eq=(*FLAT, GRANT, f.moved(10), zero)).there and not f.issued(eq=(*FLAT, GRANT, zero)).there
    assert not f.issued(zero, eq=(*FLAT, GRANT, f.moved(10))).there and not f.issued(zero, eq=(*FLAT, GRANT)).there


def test_p2():
    stmt = lambda *facts: rf.Statement("EQ", 5, (), facts)  # noqa: E731            rebuilt
    first = f.YEAR._replace(statements=(stmt(*FLAT, GRANT),))
    fixed = GRANT._replace(value=N(0))
    amendment = f.filing(7, "10-K/A", "20111231", D(2012, 4, 2), statements=(stmt(fixed),))
    assert not f.books(first, amendment, day=D(2012, 3, 30)).issued().there
    assert f.books(first, amendment).issued() == f.issued(eq=(*FLAT, fixed)) == rf.Got(rf.PROVEN, N(0))


@pytest.mark.parametrize("months,b1", [(12, True), (13, False)])
def test_p1_7(months, b1):
    closes = SimpleNamespace(month_ends=months, formation=True, b1=b1)
    states, _ = rg.inputs(g.company(), g.F, [], closes)
    assert rg.complete(states, "Y4")
    assert rg.complete(states, "Y6") == b1


@pytest.mark.parametrize("case", ["gap", "subset", "complete"])
def test_p1_8_calendar(case):
    dates = g.months(D(2010, 1, 1), 121 if case == "gap" else 120)
    dates = [d - dt.timedelta(days=max(0, d.weekday() - 4)) for d in dates]
    if case == "gap":
        dates.remove(D(2015, 1, 30))
    rules = ("Y1",) if case == "subset" else rg.RULES
    try:
        table = rg.judge({d: g.rows((100, 60), (20, 12)) for d in dates}, set(dates))
        starts = {r: rg.start(table, table) for r in rules}
        result = rg.common(starts, {r: (table, table) for r in rules})
    except ValueError:
        assert case != "complete"
        return
    assert result["all"]["enough"] == (case == "complete")


def test_p1_8_duplicate():
    ms = g.rows((100, 60), (19, 11))
    assert g.one(ms).word == "unassessed"
    try:
        result = g.one(ms + [ms[-19]])
    except ValueError:
        return
    assert result.word == "unassessed"
