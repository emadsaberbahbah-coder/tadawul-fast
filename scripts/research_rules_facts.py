#!/usr/bin/env python3
"""scripts/research_rules_facts.py - study Y, stage 0: what an issuer had reported by a day, item by item.

VERSION 1.0.0 (2026-12-22)

R5 and R6 of config/research_published_rules_coverage_v1.json (frozen on 22 Dec 2026), as pure functions on the rows that
scripts/research_sec_sets.py has fetched: no file, no table, no network, no price, no return.

IN FORCE    A report is an original 10-K or 10-Q with its amendments that were known by the day. An amendment replaces the values it
            states itself, from its own availability on. The latest report is the one with the latest balance sheet date; of two
            for one date the later accepted. Its balance sheet is at most 400 days old, else nothing rests on it.
AN ITEM     The first of its tags that has a value for the period in the report wins, US dollars (shares in shares), the whole
            company. Only the taxonomy's own tags count, never a filer's tag of the same name. Two values that differ under one
            standard tag are ambiguous.
A YEAR      Trailing: the last fiscal year; with a later quarter that year plus this year to date less last year to date, one tag in all
            three; else four single quarters in a row, one tag. A transition period is no year.
ZERO        An explicit 0, or every line of the statement as printed is a standard line that cannot hold the item and the lines add up
            to the printed total. A line that is not there proves nothing; what it would give is told apart, outside every gate.
"""
from __future__ import annotations

import datetime as _dt
from decimal import Decimal
from typing import Any, Callable, Dict, FrozenSet, Iterable, List, NamedTuple, Optional, Sequence, Set, Tuple

__version__ = "1.0.0"

Date = _dt.date
ANNUAL = ("10-K", "10-K405", "10-KT")
QUARTERLY = ("10-Q", "10-QT")
OLDEST = 400                                                                  # days from the balance sheet to the formation
VALUE, ZERO, PROVEN, MISSING, AMBIGUOUS = "value", "explicit zero", "proven zero", "missing", "ambiguous"
HAS = (VALUE, ZERO, PROVEN)


class Got(NamedTuple):
    state: str
    value: Optional[Decimal] = None
    tag: Optional[str] = None

    @property
    def there(self) -> bool:
        return self.state in HAS


NONE = Got(MISSING)


def got(v: Optional[Decimal], tag: Optional[str] = None) -> Got:
    return NONE if v is None else Got(ZERO if v == 0 else VALUE, v, tag)


def month(day: str) -> int:
    """20111231 -> a number that grows by one a month. The data sets give month ends."""
    return int(day[:4]) * 12 + int(day[4:6]) - 1


def back(day: str, months: int) -> str:
    """The month end `months` before another one."""
    n = month(day) - months
    first = _dt.date((n + 1) // 12, (n + 1) % 12 + 1, 1)
    return (first - _dt.timedelta(days=1)).strftime("%Y%m%d")


class Fact(NamedTuple):
    tag: str
    version: str
    ddate: str
    qtrs: int
    uom: str
    segments: Optional[str]
    value: Optional[Decimal]


class Line(NamedTuple):
    place: int
    tag: str
    version: str                                                              # 'own' for the filer's own tag
    brackets: bool


class Statement(NamedTuple):
    stmt: str                                                                 # BS, CF or EQ
    report: int
    lines: Tuple[Line, ...]
    facts: Tuple[Fact, ...]


class Filing(NamedTuple):
    adsh: str
    form: str
    period: str                                                               # the balance sheet date, a month end
    accepted: str
    known: Date                                                               # R5
    sic: Optional[int]
    facts: Tuple[Fact, ...]
    statements: Tuple[Statement, ...]


Key = Tuple[str, str, int, str, Optional[str]]                                # tag, ddate, quarters, unit, segments
CLASH = object()


class Report:
    """One balance sheet date: the original with its amendments that are known, each value from the last one that states it."""

    def __init__(self, filings: Sequence[Filing]) -> None:
        self.filings = tuple(filings)
        first = self.filings[0]
        self.period, self.annual, self.sic = first.period, first.form.split("/")[0] in ANNUAL, first.sic
        self.known = first.known
        self.at: Dict[Key, Any] = {}
        self.of: Dict[Key, str] = {}
        for f in self.filings:
            mine: Dict[Key, Any] = {}
            for x in f.facts:
                if x.version == f.adsh or x.value is None:                    # the filer's own tag; a value that was left out
                    continue
                key = (x.tag, x.ddate, x.qtrs, x.uom, x.segments)
                mine[key] = x.value if mine.get(key, x.value) == x.value else CLASH
            self.at.update(mine)
            self.of.update(dict.fromkeys(mine, f.adsh))

    def value(self, tag: str, ddate: str, qtrs: int, uom: str = "USD", segments: Optional[str] = None) -> Got:
        v = self.at.get((tag, ddate, qtrs, uom, segments))
        return Got(AMBIGUOUS, None, tag) if v is CLASH else got(v, tag)

    def first(self, tags: Iterable[str], ddate: str, qtrs: int, uom: str = "USD") -> Got:
        return next((g for g in (self.value(t, ddate, qtrs, uom) for t in tags) if g.state != MISSING), NONE)

    def statement(self, stmt: str, total: str) -> Optional[Statement]:
        """The last one filed that shows this total."""
        return next((s for f in reversed(self.filings) for s in f.statements if s.stmt == stmt and any(ln.tag == total and ln.version != "own" for ln in s.lines)), None)


# --------------------------------------------------------------------- what is in force
class Issuer:
    def __init__(self, filings: Sequence[Filing]) -> None:
        """Every 10-K and 10-Q of one issuer. A report whose original is not on file starts with its first amendment."""
        self.sets: Dict[Tuple[str, bool], List[Filing]] = {}
        for f in sorted(filings, key=lambda f: ("/" in f.form, f.known, f.accepted, f.adsh)):
            kind = f.form.split("/")[0]
            if kind not in ANNUAL + QUARTERLY or not f.period:
                continue
            self.sets.setdefault((f.period, kind in ANNUAL), []).append(f)
        self._made: Dict[Tuple[str, ...], Report] = {}

    def reports(self, day: Date) -> List[Report]:
        """Those known by the close of a day, the latest balance sheet first."""
        out = []
        for (period, annual), filings in self.sets.items():
            there = [f for f in filings if f.known <= day]
            plain = [f for f in there if "/" not in f.form]
            if not there:
                continue
            chain = ([max(plain, key=lambda f: (f.known, f.accepted, f.adsh))] if plain else []) + [f for f in there if "/" in f.form]
            name = tuple(f.adsh for f in chain)
            if name not in self._made:
                self._made[name] = Report(chain)
            out.append(self._made[name])
        return sorted(out, key=lambda r: (r.period, r.annual, r.known), reverse=True)

    def books(self, day: Date) -> Optional["Books"]:
        """None without a report whose balance sheet is at most 400 days old."""
        there = self.reports(day)
        if not there or (day - _dt.datetime.strptime(there[0].period, "%Y%m%d").date()).days > OLDEST:
            return None
        return Books(there)


# --------------------------------------------------------------------- the items
REVENUE = ("Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax", "RevenueFromContractWithCustomerIncludingAssessedTax", "SalesRevenueNet")
COST = ("CostOfRevenue", "CostOfGoodsAndServicesSold", "CostOfGoodsSold")
FLOWS: Dict[str, Tuple[str, ...]] = {
    "operating_income": ("OperatingIncomeLoss",), "net_income": ("NetIncomeLoss", "ProfitLoss"), "revenue": REVENUE, "cost_of_revenue": COST,
    "operating_cash_flow": ("NetCashProvidedByUsedInOperatingActivities", "NetCashProvidedByUsedInOperatingActivitiesContinuingOperations")}
INSTANTS: Dict[str, Tuple[str, ...]] = {
    "assets": ("Assets",), "current_assets": ("AssetsCurrent",), "current_liabilities": ("LiabilitiesCurrent",), "cash": ("CashAndCashEquivalentsAtCarryingValue", "Cash"),
    "property_net": ("PropertyPlantAndEquipmentNet",), "debt_long": ("LongTermDebtNoncurrent", "LongTermDebtAndCapitalLeaseObligations"),
    "preferred": ("PreferredStockValue", "PreferredStockValueOutstanding"), "minority": ("MinorityInterest",)}
PER_SHARE = {"declared": "CommonStockDividendsPerShareDeclared", "paid": "CommonStockDividendsPerShareCashPaid"}
A_SHARE = ("USD/shares", "USD")                                              # how the data sets may write dollars a share
ISSUED = (("ProceedsFromIssuanceOfCommonStock", "USD"), ("StockIssuedDuringPeriodValueNewIssues", "USD"), ("StockIssuedDuringPeriodSharesNewIssues", "shares"))


def plus(*parts: Got) -> Got:
    """A sum of parts that are all there."""
    if any(p.state == AMBIGUOUS for p in parts):
        return Got(AMBIGUOUS)
    if not all(p.there for p in parts):
        return NONE
    total = sum((p.value or Decimal(0) for p in parts), Decimal(0))
    return Got(PROVEN if total == 0 and any(p.state == PROVEN for p in parts) else ZERO if total == 0 else VALUE, total, "+".join(p.tag or "0" for p in parts))


def less(a: Got, b: Got) -> Got:
    return plus(a, b._replace(value=-b.value) if b.there and b.value is not None else b)


class Books:
    """What an issuer had reported by one day."""

    def __init__(self, reports: Sequence[Report]) -> None:
        self.reports = list(reports)
        self.last = self.reports[0]
        years = [r for r in self.reports if r.annual and any(k[2] == 4 and k[1] == r.period for k in r.at)]          # a transition period is no year
        self.year = years[0] if years else None
        self.before = next((r for r in years[1:] if self.year and month(r.period) == month(self.year.period) - 12), None)

    # one report, one date
    def instant(self, item: str, r: Report, ddate: str) -> Got:
        if item == "debt_short":
            whole = r.first(("DebtCurrent",), ddate, 0)
            if whole.state != MISSING:
                return whole
            part = plus(r.first(("LongTermDebtCurrent", "LongTermDebtAndCapitalLeaseObligationsCurrent"), ddate, 0), r.first(("ShortTermBorrowings",), ddate, 0))
            return part if part.state != MISSING else self.zero(item, r, ddate)
        if item == "debt_total":
            whole = r.first(("DebtLongtermAndShorttermCombinedAmount",), ddate, 0)
            return whole if whole.state != MISSING else plus(self.instant("debt_long", r, ddate), self.instant("debt_short", r, ddate))
        if item == "equity":
            own = r.first(("StockholdersEquity",), ddate, 0)
            return own if own.state != MISSING else less(
                r.first(("StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest",), ddate, 0), self.instant("minority", r, ddate))
        g = r.first(INSTANTS[item], ddate, 0)
        return g if g.state != MISSING or item not in CANNOT_HOLD else self.zero(item, r, ddate)

    def zero(self, item: str, r: Report, ddate: str) -> Got:
        leaves = reconciled(r, ddate)
        return Got(PROVEN, Decimal(0)) if leaves is not None and all(CANNOT_HOLD[item](t) for t in leaves) else NONE

    # a year of a flow
    def trailing(self, tags: Sequence[str], uom: str = "USD") -> Got:
        """R6: the year, the year with the quarters since and without last year's, or four quarters; one tag in all of them."""
        r = self.last
        steps = 4 if r is self.year else None
        if self.year is not None and r is not self.year:
            gap = month(r.period) - month(self.year.period)
            steps = gap // 3 if gap in (3, 6, 9) else None
        if steps:
            g = r.first(tags, r.period, steps, uom)
            if g.state == AMBIGUOUS:
                return g
            if g.there and steps == 4:
                return g
            if g.there:
                was, whole = r.value(g.tag, back(r.period, 12), steps, uom), self.year.value(g.tag, self.year.period, 4, uom)
                if AMBIGUOUS in (was.state, whole.state):
                    return Got(AMBIGUOUS, None, g.tag)
                if was.there and whole.there:
                    return got(whole.value + g.value - was.value, g.tag)
        g = r.first(tags, r.period, 1, uom)
        if not g.there:
            return g
        total = g.value
        for n in (3, 6, 9):
            q = next((v for v in (x.value(g.tag, back(r.period, n), 1, uom) for x in self.reports) if v.state != MISSING), NONE)
            if not q.there:
                return q if q.state == AMBIGUOUS else NONE
            total += q.value
        return got(total, g.tag)

    def gross_trailing(self) -> Got:
        g = self.trailing(("GrossProfit",))
        return g if g.state != MISSING else less(self.trailing(REVENUE), self.trailing(COST))

    # fiscal years: the last one and the one before, from one report wherever it gives both
    def yearly(self, tags: Sequence[str], years: int) -> List[Got]:
        if self.year is None:
            return [NONE] * years
        y = self.year
        out = [y.first(tags, y.period, 4)]
        for n in range(1, years):
            g = y.value(out[0].tag, back(y.period, 12 * n), 4) if out[0].tag else NONE
            if g.state == MISSING and n == 1 and self.before is not None and out[0].tag:
                g = self.before.value(out[0].tag, self.before.period, 4)          # the year before as its own report has it
            out.append(g)
        return out

    def gross_yearly(self, years: int) -> List[Got]:
        whole = self.yearly(("GrossProfit",), years)
        return whole if whole[0].state != MISSING else [less(a, b) for a, b in zip(self.yearly(REVENUE, years), self.yearly(COST, years))]

    def year_ends(self, item: str, count: int) -> List[Got]:
        """At the last fiscal year end and the ones before it. A report gives its own and the one before; where it does not, the
        report of that year does."""
        out: List[Got] = []
        for n in range(count):
            g = NONE
            for r in (self.year, self.before) if n == 1 else (self.year,) if n == 0 else (self.before,):
                if g.state == MISSING and r is not None and self.year is not None:
                    g = self.instant(item, r, back(self.year.period, 12 * n))
            out.append(g)
        return out

    def issued(self) -> Got:
        """Common stock issued in the last fiscal year: above zero when any of the three says so; zero only as R6 allows."""
        y = self.year
        if y is None:
            return NONE
        found = [g for tag, uom in ISSUED for g in [y.value(tag, y.period, 4, uom)] if g.state != MISSING]
        found += [got(v, k[0]) if v is not CLASH else Got(AMBIGUOUS, None, k[0]) for k, v in y.at.items()
                  if k[0] == ISSUED[2][0] and k[1:4] == (y.period, 4, "shares") and k[4]]
        above = next((g for g in found if g.state == VALUE and g.value > 0), None)
        if above:
            return above
        if any(g.state in (AMBIGUOUS, VALUE) for g in found):
            return Got(AMBIGUOUS)
        if any(g.state == ZERO and g.tag != ISSUED[0][0] for g in found):          # the shares or the value issued, not the cash received
            return Got(ZERO, Decimal(0), ISSUED[2][0])
        return Got(PROVEN, Decimal(0)) if shares_roll(y) else NONE

    def dividends(self) -> Dict[str, Got]:
        """Of a trailing year: declared a share, paid a share, and paid in all. The three are never mixed."""
        paid = self.trailing(("PaymentsOfDividendsCommonStock",))
        if paid.state == MISSING and self.last is self.year and no_dividend(self.last):
            paid = Got(PROVEN, Decimal(0))
        return {**{k: next((g for g in (self.trailing((t,), u) for u in A_SHARE) if g.state != MISSING), NONE) for k, t in PER_SHARE.items()}, "in_all": paid}


# --------------------------------------------------------------------- zero by reconciliation
TOTAL = "LiabilitiesAndStockholdersEquity"
SUMS = {"LiabilitiesCurrent", "LiabilitiesNoncurrent", "Liabilities", "StockholdersEquity", "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"}
OPERATING = {                                                                 # what a business owes that is no borrowing
    "AccountsPayableCurrent", "AccountsPayableTradeCurrent", "AccruedLiabilitiesCurrent", "EmployeeRelatedLiabilitiesCurrent", "AccruedSalariesCurrent",
    "DeferredRevenueCurrent", "DeferredRevenueNoncurrent", "ContractWithCustomerLiabilityCurrent", "ContractWithCustomerLiabilityNoncurrent", "CustomerDepositsCurrent",
    "AccruedIncomeTaxesCurrent", "AccruedIncomeTaxesNoncurrent", "TaxesPayableCurrent", "DeferredTaxLiabilitiesCurrent", "DeferredTaxLiabilitiesNoncurrent",
    "DeferredIncomeTaxLiabilitiesNet", "OperatingLeaseLiabilityCurrent", "OperatingLeaseLiabilityNoncurrent", "DividendsPayableCurrent",
    "AssetRetirementObligationCurrent", "AssetRetirementObligationsNoncurrent", "UnrecognizedTaxBenefitsThatWouldImpactEffectiveTaxRate", "LiabilityForUncertainTaxPositionsNoncurrent"}
OWNERS = {"CommonStockValue", "AdditionalPaidInCapital", "AdditionalPaidInCapitalCommonStock", "CommonStocksIncludingAdditionalPaidInCapital", "RetainedEarningsAccumulatedDeficit",
          "AccumulatedOtherComprehensiveIncomeLossNetOfTax"}
BORROWED = {"LongTermDebtCurrent", "LongTermDebtNoncurrent", "ShortTermBorrowings", "DebtCurrent", "LongTermDebtAndCapitalLeaseObligations",
            "LongTermDebtAndCapitalLeaseObligationsCurrent"}
CANNOT_HOLD: Dict[str, Callable[[str], bool]] = {
    "debt_long": lambda t: t in OPERATING | OWNERS | {"TreasuryStockValue", "MinorityInterest", "PreferredStockValue", "LongTermDebtCurrent", "ShortTermBorrowings", "DebtCurrent"},
    "debt_short": lambda t: t in OPERATING | OWNERS | {"TreasuryStockValue", "MinorityInterest", "PreferredStockValue", "LongTermDebtNoncurrent"},
    "preferred": lambda t: t in OPERATING | OWNERS | BORROWED | {"TreasuryStockValue", "MinorityInterest"},
    "minority": lambda t: t in OPERATING | OWNERS | BORROWED | {"TreasuryStockValue", "PreferredStockValue"},
    "treasury_shares": lambda t: t in OPERATING | OWNERS | BORROWED | {"MinorityInterest", "PreferredStockValue"}}


def _unit(values: Sequence[Decimal]) -> Decimal:
    """In what the statement is printed: dollars, thousands or millions."""
    for u in (Decimal(1000000), Decimal(1000)):
        if values and all(v % u == 0 for v in values):
            return u
    return Decimal(1)


def _printed(r: Report, s: Statement, ddate: str, qtrs: int, uom: str = "USD") -> Optional[List[Tuple[str, Decimal]]]:
    """(tag, value) line by line, those in brackets left out. None when a line is the filer's own or has no one value."""
    at: Dict[Tuple[str, str], Any] = {}
    for x in s.facts:
        if (x.ddate, x.qtrs, x.uom, x.segments) == (ddate, qtrs, uom, None):
            key = (x.tag, x.version)
            at[key] = x.value if key not in at else CLASH
    out = []
    for ln in s.lines:
        if ln.brackets:
            continue
        v = at.get((ln.tag, ln.version))
        if ln.version == "own" or v is None or v is CLASH:
            return None
        out.append((ln.tag, v))
    return out


def reconciled(r: Report, ddate: str) -> Optional[Set[str]]:
    """The tags of the single lines between the assets and the total of the balance sheet when every one of them is a standard
    line and they add up, sum by sum; else None."""
    s = r.statement("BS", TOTAL)
    rows = _printed(r, s, ddate, 0) if s else None
    if rows is None:
        return None
    tags = [t for t, _v in rows]
    if tags.count("Assets") != 1 or tags.count(TOTAL) != 1 or tags.index("Assets") > tags.index(TOTAL):
        return None
    part = rows[tags.index("Assets") + 1: tags.index(TOTAL) + 1]
    unit, stack, leaves = _unit([v for _t, v in part]), [], set()
    for tag, v in part:
        if tag in SUMS or tag == TOTAL:
            size = next((k for k in range(1, len(stack) + 1) if abs(sum(stack[-k:]) - v) <= unit * k / 2 and (tag != TOTAL or k == len(stack))), None)
            if size is None:
                return None
            del stack[-size:]
        else:
            leaves.add(tag)
        stack.append(v)
    return leaves


FINANCING = "NetCashProvidedByUsedInFinancingActivities"
INVESTING = "NetCashProvidedByUsedInInvestingActivities"
NO_DIVIDEND = {                                                               # tag -> its sign in the total
    "ProceedsFromIssuanceOfLongTermDebt": 1, "ProceedsFromIssuanceOfCommonStock": 1, "ProceedsFromStockOptionsExercised": 1, "ProceedsFromLongTermLinesOfCredit": 1,
    "ProceedsFromLinesOfCredit": 1, "ProceedsFromShortTermDebt": 1, "ExcessTaxBenefitFromShareBasedCompensationFinancingActivities": 1, "ProceedsFromNotesPayable": 1,
    "ProceedsFromIssuanceOrSaleOfEquity": 1, "ProceedsFromIssuanceInitialPublicOffering": 1,
    "RepaymentsOfLongTermDebt": -1, "RepaymentsOfDebt": -1, "RepaymentsOfLinesOfCredit": -1, "RepaymentsOfLongTermLinesOfCredit": -1, "RepaymentsOfShortTermDebt": -1,
    "RepaymentsOfNotesPayable": -1, "PaymentsForRepurchaseOfCommonStock": -1, "PaymentsOfDebtIssuanceCosts": -1, "PaymentsRelatedToTaxWithholdingForShareBasedCompensation": -1,
    "PaymentsOfStockIssuanceCosts": -1, "RepaymentsOfLongTermCapitalLeaseObligations": -1, "FinanceLeasePrincipalPayments": -1}


def no_dividend(r: Report) -> bool:
    """The financing part of a year's cash flow statement: only lines that are no dividend and none that could hold one, and
    they add up to its total."""
    s = r.statement("CF", FINANCING)
    rows = _printed_flows(s, r.period) if s else None
    if rows is None:
        return False
    tags = [t for t, _v in rows]
    if tags.count(FINANCING) != 1 or tags.count(INVESTING) != 1 or tags.index(INVESTING) > tags.index(FINANCING):
        return False
    part = rows[tags.index(INVESTING) + 1: tags.index(FINANCING)]
    if not part or any(t not in NO_DIVIDEND for t, _v in part):
        return False
    total = rows[tags.index(FINANCING)][1]
    return abs(sum(NO_DIVIDEND[t] * v for t, v in part) - total) <= _unit([v for _t, v in part] + [total]) * (len(part) + 1) / 2


def _printed_flows(s: Statement, ddate: str) -> Optional[List[Tuple[str, Decimal]]]:
    """The year's lines of the cash flow statement up to its financing total; the balances of cash have no duration."""
    at: Dict[Tuple[str, str], Any] = {}
    for x in s.facts:
        if (x.ddate, x.qtrs, x.uom, x.segments) == (ddate, 4, "USD", None):
            key = (x.tag, x.version)
            at[key] = x.value if key not in at else CLASH
    out: List[Tuple[str, Decimal]] = []
    inside = False
    for ln in s.lines:
        if ln.brackets:
            continue
        v = at.get((ln.tag, ln.version))
        if inside and (ln.version == "own" or v is None or v is CLASH):
            return None
        if ln.version != "own" and v is not None and v is not CLASH:
            out.append((ln.tag, v))
        inside = (inside or ln.tag == INVESTING) and ln.tag != FINANCING
    return out


SHARES_HELD = ("SharesOutstanding", "CommonStockSharesOutstanding", "SharesIssued", "CommonStockSharesIssued")
BOUGHT_BACK = {"StockRepurchasedDuringPeriodShares", "StockRepurchasedAndRetiredDuringPeriodShares", "TreasuryStockSharesAcquired"}


def shares_roll(r: Report) -> bool:
    """The statement of equity: the year's shares from the opening to the closing count by printed lines that are no issue."""
    for s in (s for f in reversed(r.filings) for s in f.statements if s.stmt == "EQ"):
        own = {ln.tag for ln in s.lines if ln.version == "own"}
        for seg in sorted({x.segments or "" for x in s.facts if x.tag in SHARES_HELD}):
            mine = [x for x in s.facts if (x.segments or "") == seg and x.uom == "shares"]
            flows = [x for x in mine if x.ddate == r.period and x.qtrs == 4]
            for tag in SHARES_HELD:
                ends = [[x.value for x in mine if x.tag == tag and x.qtrs == 0 and x.ddate == d] for d in (back(r.period, 12), r.period)]
                if any(len(e) != 1 or e[0] is None for e in ends) or any(x.value is None or x.tag not in BOUGHT_BACK or x.tag in own for x in flows) or len({x.tag for x in flows}) != len(flows):
                    continue
                if ends[0][0] - sum((x.value for x in flows), Decimal(0)) == ends[1][0]:
                    return True
    return False


# --------------------------------------------------------------------- share counts and their split basis
COUNTED = ("CommonStockSharesOutstanding",)
COVER = "EntityCommonStockSharesOutstanding"
CLOSE = Decimal("0.02")                                                       # a quotient is a ratio within 2 %


class Split(NamedTuple):
    """The provider's word for a split: the first day on the new basis, and new shares for one old."""
    day: Date
    ratio: Decimal


class Count(NamedTuple):
    """A share count as one filing states it."""
    ddate: str
    accepted: Date                                                            # the day the filing was accepted
    adsh: str
    state: str
    value: Optional[Decimal]                                                  # on the basis that the filing presents
    cover: bool = False


def _class_of(segments: Optional[str]) -> Optional[str]:
    """The class in 'ClassOfStock=CommonClassA;'; None when there is more in it, or nothing."""
    parts = [p for p in (segments or "").split(";") if p]
    if len(parts) != 1 or "=" not in parts[0]:
        return None
    axis, member = parts[0].split("=", 1)
    return member if axis.replace("Statement", "") == "ClassOfStock" else None


def classes(r: Report, ddate: str) -> Set[str]:
    """The classes of common stock with a count of their own at a date."""
    return {c for (tag, d, q, uom, seg), v in r.at.items() if tag in COUNTED + ("CommonStockSharesIssued", COVER) and (d, q, uom) == (ddate, 0, "shares")
            for c in [_class_of(seg)] if c and "Preferred" not in c and v is not CLASH and v}


def shares_at(b: Books, r: Report, ddate: str) -> Got:
    """The common shares outstanding at a balance sheet date, of an issuer with one class: as stated, else issued less treasury."""
    if len(classes(r, ddate)) > 1:
        return NONE                                                           # R4: each class needs its own symbol and close
    g = r.first(COUNTED, ddate, 0, "shares")
    if g.state != MISSING:
        return g
    held = r.first(("TreasuryStockCommonShares",), ddate, 0, "shares")
    return less(r.first(("CommonStockSharesIssued",), ddate, 0, "shares"), held if held.state != MISSING else b.zero("treasury_shares", r, ddate))


def counts(b: Books) -> List[Count]:
    """Every count that the reports in force state, the latest observation first; of one date the filing accepted last. Cover
    counts are among them where the data sets hold them. A date with two classes is there without a value: an older count of
    the one class before it is not the latest."""
    out: Dict[Tuple[str, bool], Count] = {}
    for r in b.reports:
        day = {f.adsh: _dt.date.fromisoformat(f.accepted[:10]) for f in r.filings}
        dates = {d for (tag, d, q, uom, _s) in r.at if tag in COUNTED + ("CommonStockSharesIssued",) and q == 0 and uom == "shares"}
        for d in dates:
            g = shares_at(b, r, d)
            if g.state == MISSING and len(classes(r, d)) < 2:                 # with two classes the date stands, without a count of the company
                continue
            adsh = next((r.of[k] for t in COUNTED + ("CommonStockSharesIssued",) for k in [(t, d, 0, "shares", None)] if k in r.of), r.filings[-1].adsh)
            c = Count(d, day[adsh], adsh, g.state, g.value)
            if (d, False) not in out or c.accepted > out[d, False].accepted:
                out[d, False] = c
        for (tag, d, q, uom, seg), v in r.at.items():
            if tag == COVER and seg is None and q == 0 and uom == "shares" and v is not CLASH and len(classes(r, d)) < 2:
                c = Count(d, day[r.of[tag, d, q, uom, seg]], r.of[tag, d, q, uom, seg], VALUE, v, True)
                if (d, True) not in out or c.accepted > out[d, True].accepted:
                    out[d, True] = c
    return sorted(out.values(), key=lambda c: (c.ddate, c.accepted, c.cover), reverse=True)


def _is(a: Decimal, b: Decimal, ratio: Decimal) -> bool:
    return b != 0 and abs(a / b / ratio - 1) <= CLOSE


def stated(reports: Sequence[Report]) -> Dict[str, List[Tuple[Date, str, Decimal]]]:
    """Date -> what each filing says the count of that date was, by the day it was accepted."""
    out: Dict[str, List[Tuple[Date, str, Decimal]]] = {}
    for r in reports:
        for f in r.filings:
            day = _dt.date.fromisoformat(f.accepted[:10])
            seen: Dict[str, Set[Decimal]] = {}
            for x in f.facts:
                if x.tag in COUNTED and x.version != f.adsh and (x.qtrs, x.uom, x.segments) == (0, "shares", None) and x.value:
                    seen.setdefault(x.ddate, set()).add(x.value)
            for d, v in seen.items():
                if len(v) == 1:
                    out.setdefault(d, []).append((day, f.adsh, v.pop()))
    return {d: sorted(v) for d, v in out.items()}


def documented(s: Split, said: Dict[str, List[Tuple[Date, str, Decimal]]]) -> bool:
    """R6: the provider's split counts where the filings' own numbers agree: one accepted before it and one after it state the
    count of one date, and the quotient is the ratio within 2 %."""
    return any(_is(new, old, s.ratio) for rows in said.values() for a, _x, old in rows for b, _y, new in rows if a < s.day <= b)


def presents(c: Count, s: Split, said: Dict[str, List[Tuple[Date, str, Decimal]]]) -> Optional[bool]:
    """Whether a filing accepted after a split, on an observation before it, already gives the new basis: its value for an earlier
    date against the earlier filing's for that same date. None: both at once, neither, or no earlier value."""
    words = set()
    for rows in said.values():
        mine = [v for _d, adsh, v in rows if adsh == c.adsh]
        for a, adsh, old in rows:
            if mine and adsh != c.adsh and a < s.day:
                new, same = _is(mine[0], old, s.ratio), _is(mine[0], old, Decimal(1))
                words.add(None if new == same else new)
    return words.pop() if len(words) == 1 else None


def on_basis(c: Count, formation: Date, splits: Sequence[Split], said: Dict[str, List[Tuple[Date, str, Decimal]]]) -> Got:
    """The count in the shares of the formation day. A split is applied once, and only where its evidence is there by then."""
    if c.state not in HAS or c.value is None:
        return Got(c.state)
    value, seen = c.value, _dt.datetime.strptime(c.ddate, "%Y%m%d").date()
    for s in splits:
        if not seen < s.day <= formation:
            continue
        if not documented(s, said):
            return Got(AMBIGUOUS)
        if s.day <= c.accepted:
            word = presents(c, s, said)
            if word is None:
                return Got(AMBIGUOUS)
            if word:
                continue
        value *= s.ratio
    return got(value)


def latest_count(b: Books, formation: Date, splits: Sequence[Split]) -> Got:
    """For the market value: the latest observation known, the cover's where it is the later one."""
    all_ = counts(b)
    return on_basis(all_[0], formation, splits, stated(b.reports)) if all_ else NONE
