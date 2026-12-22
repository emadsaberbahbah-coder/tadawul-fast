#!/usr/bin/env python3
"""scripts/research_rules_facts.py - study Y, stage 0: what an issuer had reported by a day, item by item.

VERSION 1.0.0 (2026-12-22)

R5 and R6 of config/research_published_rules_coverage_v1.json (frozen on 22 Dec 2026), as pure functions on the rows that
scripts/research_sec_sets.py has fetched: no file, no table, no network, no price, no return.

IN FORCE    A report is an original 10-K or 10-Q with its amendments that were known by the day. An amendment replaces the values it
            states itself, from its own availability on. The latest report is the one with the latest balance sheet date; of two
            for one date the later accepted. The latest balance sheet that a rule rests on is at most 400 days old: the last report's
            for what is of today, the last fiscal year's own for what is counted in fiscal years, the count's own for a share count.
AN ITEM     The first of its tags that has a value for the period in the report wins, US dollars (shares in shares, dollars a share in
            USD/shares), the whole company. Only the taxonomy's own tags count, never a filer's tag of the same name. Two values that
            differ under one standard tag are ambiguous. Revenue less its cost only where one filing states both for the period.
A YEAR      Trailing: the last fiscal year; with a later quarter that year plus this year to date less last year to date, one tag in all
            three; else four single quarters in a row, one tag. A transition period is no year, and nothing trails over it: there is
            no trailing year until a full year or four quarters have followed.
ZERO        An explicit 0; or the statement as printed last, every line of it a standard line with the value in force, adds up to its
            printed totals, no line with an amount can hold the item, and no other fact in force speaks of it. Every item proves its own
            zero. A line that is not there proves nothing; what it would give is told apart, outside every gate. A sum that comes
            to nothing is a value and no explicit zero.
SPLITS      Every count and every amount a share is put on the shares of one day by its own filing's basis, before it is added to
            or taken from another one. The ratio is the provider's, and counts only where the filings' own numbers can mean this split
            and no other.
"""
from __future__ import annotations

import datetime as _dt
import itertools
import re
from decimal import Decimal
from typing import Any, Callable, Dict, FrozenSet, Iterable, List, NamedTuple, Optional, Sequence, Set, Tuple

__version__ = "1.0.0"

Date = _dt.date
ANNUAL = ("10-K", "10-K405", "10-KT")
QUARTERLY = ("10-Q", "10-QT")
TRANSITION = ("10-KT", "10-QT")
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
    """One value as a filing states it."""
    return NONE if v is None else Got(ZERO if v == 0 else VALUE, v, tag)


def plus(*parts: Got) -> Got:
    """A sum of parts that are all there. It is a zero only when each of them is one."""
    if any(p.state == AMBIGUOUS for p in parts):
        return Got(AMBIGUOUS)
    if not all(p.there for p in parts):
        return NONE
    states, tags = {p.state for p in parts}, list(dict.fromkeys(p.tag for p in parts if p.tag))
    return Got(VALUE if VALUE in states else PROVEN if PROVEN in states else ZERO, sum((p.value or Decimal(0) for p in parts), Decimal(0)), "+".join(tags) or None)


def less(a: Got, b: Got) -> Got:
    return plus(a, b._replace(value=-b.value) if b.there and b.value else b)


def month(day: str) -> int:
    """20111231 -> a number that grows by one a month. The data sets give month ends."""
    return int(day[:4]) * 12 + int(day[4:6]) - 1


def back(day: str, months: int) -> str:
    """The month end `months` before another one."""
    n = month(day) - months
    first = _dt.date((n + 1) // 12, (n + 1) % 12 + 1, 1)
    return (first - _dt.timedelta(days=1)).strftime("%Y%m%d")


def date_of(day: str) -> Date:
    return _dt.date(int(day[:4]), int(day[4:6]), int(day[6:8]))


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
        kind = first.form.split("/")[0]
        self.period, self.annual, self.sic, self.known = first.period, kind in ANNUAL, first.sic, first.known
        self.accepted = {f.adsh: _dt.date.fromisoformat(f.accepted[:10]) for f in self.filings}
        self.clock = {f.adsh: f.accepted for f in self.filings}               # New York's, all printed alike
        self.at: Dict[Key, Any] = {}
        self.of: Dict[Key, str] = {}
        for f in self.filings:
            mine: Dict[Key, Any] = {}
            for x in (*f.facts, *(x for s in f.statements for x in s.facts)):
                if x.version in ("own", f.adsh) or x.value is None:           # the filer's own tag; a value that was left out
                    continue
                key = (x.tag, x.ddate, x.qtrs, x.uom, x.segments)
                mine[key] = x.value if mine.get(key, x.value) == x.value else CLASH
            self.at.update(mine)
            self.of.update(dict.fromkeys(mine, f.adsh))
        spans = {k[2] for k in self.at if k[1] == self.period and k[2] > 0}
        self.year = self.annual and kind not in TRANSITION and 4 in spans      # it states a whole fiscal year
        self.transition = kind in TRANSITION
        self.stated = max((self.clock[a] for k, a in self.of.items() if k[1] == self.period), default=first.accepted)       # when its own date was spoken of last
        self._counts: Optional[List["Count"]] = None

    def value(self, tag: str, ddate: str, qtrs: int, uom: str = "USD", segments: Optional[str] = None) -> Got:
        v = self.at.get((tag, ddate, qtrs, uom, segments))
        return Got(AMBIGUOUS, None, tag) if v is CLASH else got(v, tag)

    def filing(self, tag: str, ddate: str, qtrs: int, uom: str = "USD") -> Optional[str]:
        return self.of.get((tag, ddate, qtrs, uom, None))

    def first(self, tags: Iterable[str], ddate: str, qtrs: int, uom: str = "USD") -> Got:
        return next((g for g in (self.value(t, ddate, qtrs, uom) for t in tags) if g.state != MISSING), NONE)

    def in_force(self, x: Fact) -> bool:
        """The value that a statement prints is the one that stands."""
        return x.value is not None and self.at.get((x.tag, x.ddate, x.qtrs, x.uom, x.segments)) == x.value

    def printed(self, stmt: str, ddate: str, qtrs: int) -> List[Statement]:
        """The statements of this kind with values of this period, of the last filing that prints any."""
        for f in reversed(self.filings):
            mine = [s for s in f.statements if s.stmt == stmt and any((x.ddate, x.qtrs) == (ddate, qtrs) for x in s.facts)]
            if mine:
                return mine
        return []

    def whole(self, stmt: str, ddate: str, qtrs: int, total: str) -> Optional[Statement]:
        """The one of them that shows this total; None when none does, or two."""
        mine = [s for s in self.printed(stmt, ddate, qtrs) if any(ln.tag == total and ln.version != "own" for ln in s.lines)]
        return mine[0] if len(mine) == 1 else None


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
        for filings in self.sets.values():
            there = [f for f in filings if f.known and f.known <= day]
            plain = [f for f in there if "/" not in f.form]
            if not there:
                continue
            first = max(plain, key=lambda f: (f.known, f.accepted, f.adsh), default=None)
            chain = ([first] if first else []) + [f for f in there if "/" in f.form and (first is None or (f.known, f.accepted) > (first.known, first.accepted))]
            name = tuple(f.adsh for f in chain)
            if name not in self._made:
                self._made[name] = Report(chain)
            out.append(self._made[name])
        return sorted(out, key=lambda r: (r.period, r.stated, r.annual), reverse=True)

    def books(self, day: Date) -> Optional["Books"]:
        """None without a report whose balance sheet is at most 400 days old."""
        there = self.reports(day)
        return Books(there, day) if there and fresh(there[0].period, day) else None


def fresh(period: str, day: Date) -> bool:
    return (day - date_of(period)).days <= OLDEST


# --------------------------------------------------------------------- the items
REVENUE = ("Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax", "RevenueFromContractWithCustomerIncludingAssessedTax", "SalesRevenueNet")
COST = ("CostOfRevenue", "CostOfGoodsAndServicesSold", "CostOfGoodsSold")
FLOWS: Dict[str, Tuple[str, ...]] = {
    "operating_income": ("OperatingIncomeLoss",), "net_income": ("NetIncomeLoss", "ProfitLoss"), "revenue": REVENUE, "cost_of_revenue": COST,
    "operating_cash_flow": ("NetCashProvidedByUsedInOperatingActivities", "NetCashProvidedByUsedInOperatingActivitiesContinuingOperations")}
INSTANTS: Dict[str, Tuple[str, ...]] = {
    "assets": ("Assets",), "current_assets": ("AssetsCurrent",), "current_liabilities": ("LiabilitiesCurrent",), "cash": ("CashAndCashEquivalentsAtCarryingValue", "Cash"),
    "property_net": ("PropertyPlantAndEquipmentNet",), "debt_long": ("LongTermDebtNoncurrent", "LongTermDebtAndCapitalLeaseObligations"),
    "debt_long_current": ("LongTermDebtCurrent", "LongTermDebtAndCapitalLeaseObligationsCurrent"), "borrowings_short": ("ShortTermBorrowings",),
    "preferred": ("PreferredStockValue", "PreferredStockValueOutstanding"), "minority": ("MinorityInterest",)}
PER_SHARE = {"declared": "CommonStockDividendsPerShareDeclared", "paid": "CommonStockDividendsPerShareCashPaid"}
A_SHARE = "USD/shares"
ISSUED = (("ProceedsFromIssuanceOfCommonStock", "USD"), ("StockIssuedDuringPeriodValueNewIssues", "USD"), ("StockIssuedDuringPeriodSharesNewIssues", "shares"))
Read = Callable[[Report, str, int], Got]                                      # one way to read a flow: a report, the end of the period, its quarters
Pick = Callable[[Report, str, int], Optional[Read]]                           # the way that has a value there, for all the terms of a year


def by_tag(tags: Sequence[str]) -> Pick:
    def pick(r: Report, ddate: str, qtrs: int) -> Optional[Read]:
        tag = r.first(tags, ddate, qtrs).tag
        return (lambda r, d, q: r.value(tag, d, q)) if tag else None
    return pick


def gross(r: Report, ddate: str, qtrs: int) -> Optional[Read]:
    """Revenue less its cost, each by its first tag that has a value, where one filing states both for the period."""
    a, c = r.first(REVENUE, ddate, qtrs).tag, r.first(COST, ddate, qtrs).tag

    def read(r: Report, d: str, q: int) -> Got:
        return less(r.value(a, d, q), r.value(c, d, q)) if r.filing(a, d, q) == r.filing(c, d, q) else NONE
    return read if a and c else None


def instant(r: Report, item: str, ddate: str) -> Got:
    if item == "debt_short":
        whole = r.first(("DebtCurrent",), ddate, 0)
        return whole if whole.state != MISSING else plus(instant(r, "debt_long_current", ddate), instant(r, "borrowings_short", ddate))
    if item == "debt_total":
        whole = r.first(("DebtLongtermAndShorttermCombinedAmount",), ddate, 0)
        return whole if whole.state != MISSING else plus(instant(r, "debt_long", ddate), instant(r, "debt_short", ddate))
    if item == "equity":
        own = r.first(("StockholdersEquity",), ddate, 0)
        return own if own.state != MISSING else less(r.first((WITH_MINORITY,), ddate, 0), instant(r, "minority", ddate))
    g = r.first(INSTANTS[item], ddate, 0)
    return g if g.state != MISSING or item not in CANNOT_HOLD else proven_zero(r, item, ddate)


class Books:
    """What an issuer had reported by one day."""

    def __init__(self, reports: Sequence[Report], day: Date) -> None:
        self.reports, self.day = list(reports), day
        self.last = self.reports[0]
        annual, ends, years = [r for r in self.reports if r.annual], {r.period for r in self.reports if r.transition}, []
        for r, was in reversed(list(zip(annual, [*annual[1:], None]))):       # the oldest first
            # no whole year: one that does not say so; one that has the end of a transition period within its twelve months; or one that ends
            # ten, eleven, thirteen or fourteen months after the last one, because the data round such a period to four quarters, with no
            # transition period to explain it
            odd = was and month(r.period) - month(was.period) in (10, 11, 13, 14) and back(r.period, 12) not in ends
            if r.year and not odd and not any(back(r.period, 12) < e < r.period for e in ends):
                years.insert(0, r)
            else:
                ends.add(r.period)
        self.year = years[0] if years else None                               # the last fiscal year, for a trailing one
        self.annual = self.year if self.year and fresh(self.year.period, day) else None                              # for what is counted in fiscal years
        self.before = next((r for r in years[1:] if self.year and month(r.period) == month(self.year.period) - 12), None)
        self.changed = max(ends, default="")                                  # the end of the last transition period

    def instant(self, item: str) -> Got:
        return instant(self.last, item, self.last.period)

    # a year of a flow
    def trailing(self, pick: Pick) -> Got:
        """R6: the year, the year with the quarters since and without last year's, or four quarters; one way in all of them."""
        r, y = self.last, self.year
        if y is not None and y.period == r.period:                            # a quarterly report of the same date has no year in it
            r = y
        steps = 4 if r is y else None
        if y is not None and r is not y and y.period > self.changed:
            gap = month(r.period) - month(y.period)
            steps = gap // 3 if gap in (3, 6, 9) else None
        read = pick(r, r.period, steps) if steps else None
        if read and steps:
            g = read(r, r.period, steps)
            if g.state == AMBIGUOUS or steps == 4 and g.there:
                return g
            if g.there:
                total = less(plus(read(y, y.period, 4), g), read(r, back(r.period, 12), steps))
                if total.state != MISSING:
                    return total
        if back(r.period, 12) < self.changed:                                 # fewer than four quarters since the transition period
            return NONE
        read = pick(r, r.period, 1)
        return NONE if read is None else plus(read(r, r.period, 1), *(
            next((v for v in (read(x, back(r.period, n), 1) for x in self.reports) if v.state != MISSING), NONE) for n in (3, 6, 9)))

    def flow(self, item: str) -> Got:
        return self.trailing(by_tag(FLOWS[item]))

    def gross_trailing(self) -> Got:
        g = self.trailing(by_tag(("GrossProfit",)))
        return g if g.state != MISSING else self.trailing(gross)

    # fiscal years: the last one and the one before, from one report wherever it gives both
    def yearly(self, pick: Pick, years: int) -> List[Got]:
        y = self.annual
        read = pick(y, y.period, 4) if y else None
        if y is None or read is None:
            return [NONE] * years
        out = [read(y, y.period, 4)]
        for n in range(1, years):
            g = read(y, back(y.period, 12 * n), 4)
            if g.state == MISSING and n == 1 and self.before is not None:
                g = read(self.before, self.before.period, 4)                  # the year before as its own report has it
            out.append(g)
        return out

    def flow_yearly(self, item: str, years: int) -> List[Got]:
        return self.yearly(by_tag(FLOWS[item]), years)

    def gross_yearly(self, years: int) -> List[Got]:
        out = self.yearly(by_tag(("GrossProfit",)), years)
        return out if out[0].state != MISSING else self.yearly(gross, years)

    def year_ends(self, item: str, count: int) -> List[Got]:
        """At the last fiscal year end and the ones before it. A report gives its own and the one before; where it does not, the
        report of that year does."""
        out: List[Got] = []
        for n in range(count):
            g = NONE
            for r in (self.annual,) if n == 0 else (self.annual, self.before) if n == 1 else (self.before,):
                if g.state == MISSING and r is not None and self.annual is not None:
                    g = instant(r, item, back(self.annual.period, 12 * n))
            out.append(g)
        return out

    def issued(self) -> Got:
        """Common stock issued in the last fiscal year: above zero when any of the three says so; zero only as R6 allows."""
        y = self.annual
        if y is None:
            return NONE
        found = [(k, v) for k, v in y.at.items() if k[1:3] == (y.period, 4) and (k[0], k[3]) in ISSUED
                 and not (k[4] and ("Preferred" in k[4] or k[0] == ISSUED[0][0]))]
        above = next(((k, v) for k, v in found if v is not CLASH and v > 0), None)
        if above:
            return Got(VALUE, above[1], above[0][0])
        if any(v is CLASH or v < 0 for _k, v in found) or self.within(y.period, lambda tag, uom: (tag, uom) in ISSUED):
            return Got(AMBIGUOUS)                                             # or a part of the year has some
        if any(k[0] != ISSUED[0][0] and (k[4] is None or k[4] == "EquityComponents=CommonStock;" and not several(y)) for k, _v in found):
            return Got(ZERO, Decimal(0), ISSUED[2][0])                        # the shares or the value issued, of the whole company, not the cash
        return Got(PROVEN, Decimal(0)) if shares_roll(y) else NONE

    def within(self, period: str, about: Callable[[str, str], bool]) -> bool:
        """Whether any report states an amount of this kind, of common stock, for any part of the year that ends then."""
        end = month(period)
        return any(v and q > 0 and end - 12 <= month(d) - 3 * q and month(d) <= end and about(tag, uom) and "Preferred" not in (seg or "")
                   for r in self.reports for (tag, d, q, uom, seg), v in r.at.items())

    def dividends(self, basis: "Basis") -> Dict[str, Got]:
        """Of a trailing year: declared a share, paid a share, and paid in all. The three are never mixed. A share is one of
        basis.day's, in every term."""
        def a_share(tag: str) -> Pick:
            def read(r: Report, d: str, q: int) -> Got:
                g = r.value(tag, d, q, A_SHARE)
                adsh = r.filing(tag, d, q, A_SHARE)
                return basis.put(g, adsh, r.accepted[adsh], back(d, 3 * q), d, a_share=True) if g.there and adsh else g
            return lambda r, d, q: read if r.value(tag, d, q, A_SHARE).state != MISSING else None
        out = {**{k: self.trailing(a_share(t)) for k, t in PER_SHARE.items()}, "in_all": self.trailing(by_tag(("PaymentsOfDividendsCommonStock",)))}
        y = self.year if self.year is not None and self.year.period == self.last.period else None
        if out["in_all"].state == MISSING and y is not None and no_dividend(y):
            out["in_all"] = Got(PROVEN, Decimal(0))
        some = self.within(self.last.period, lambda tag, _uom: bool(PAID_OUT.search(tag)))
        return {k: Got(AMBIGUOUS) if some and g.there and not g.value else g for k, g in out.items()}                 # no zero, printed, proven or calculated


# --------------------------------------------------------------------- zero by reconciliation
TOTAL = "LiabilitiesAndStockholdersEquity"
WITH_MINORITY = "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"
SUMS = {"LiabilitiesCurrent", "LiabilitiesNoncurrent", "Liabilities", "StockholdersEquity", WITH_MINORITY}
ASSET_SUMS = {"AssetsCurrent", "AssetsNoncurrent"}
MAYBE_SUMS = {"PropertyPlantAndEquipmentNet", "PropertyPlantAndEquipmentGross", "InventoryNet"}                      # of the lines above it, or a line by itself
TAKEN_OFF = {"TreasuryStockValue", "AccumulatedDepreciationDepletionAndAmortizationPropertyPlantAndEquipment", "AllowanceForDoubtfulAccountsReceivableCurrent"}
CAPTION = "CommitmentsAndContingencies"                                       # printed without an amount
OPERATING = {                                                                 # what a business owes that is no borrowing
    "AccountsPayableCurrent", "AccountsPayableTradeCurrent", "AccruedLiabilitiesCurrent", "EmployeeRelatedLiabilitiesCurrent", "AccruedSalariesCurrent",
    "DeferredRevenueCurrent", "DeferredRevenueNoncurrent", "ContractWithCustomerLiabilityCurrent", "ContractWithCustomerLiabilityNoncurrent", "CustomerDepositsCurrent",
    "AccruedIncomeTaxesCurrent", "AccruedIncomeTaxesNoncurrent", "TaxesPayableCurrent", "DeferredTaxLiabilitiesCurrent", "DeferredTaxLiabilitiesNoncurrent",
    "DeferredIncomeTaxLiabilitiesNet", "OperatingLeaseLiabilityCurrent", "OperatingLeaseLiabilityNoncurrent", "DividendsPayableCurrent",
    "AssetRetirementObligationCurrent", "AssetRetirementObligationsNoncurrent", "LiabilityForUncertainTaxPositionsNoncurrent"}
OWNERS = {"CommonStockValue", "AdditionalPaidInCapital", "AdditionalPaidInCapitalCommonStock", "CommonStocksIncludingAdditionalPaidInCapital", "RetainedEarningsAccumulatedDeficit",
          "AccumulatedOtherComprehensiveIncomeLossNetOfTax"}
EQUITY = OWNERS | {"TreasuryStockValue", *INSTANTS["preferred"]}
LONG, LONG_NOW, SHORT = set(INSTANTS["debt_long"]), set(INSTANTS["debt_long_current"]), set(INSTANTS["borrowings_short"])
_BASE = OPERATING | OWNERS
CANNOT_HOLD: Dict[str, Set[str]] = {
    "debt_long": _BASE | LONG_NOW | SHORT | {"DebtCurrent", "TreasuryStockValue", "MinorityInterest", "PreferredStockValue"},
    "debt_long_current": _BASE | LONG | SHORT | {"TreasuryStockValue", "MinorityInterest", "PreferredStockValue"},
    "borrowings_short": _BASE | LONG | LONG_NOW | {"TreasuryStockValue", "MinorityInterest", "PreferredStockValue"},
    "preferred": _BASE | LONG | LONG_NOW | SHORT | {"DebtCurrent", "TreasuryStockValue", "MinorityInterest"},
    "minority": _BASE | LONG | LONG_NOW | SHORT | {"DebtCurrent", "TreasuryStockValue", "PreferredStockValue"},
    "treasury_shares": _BASE | LONG | LONG_NOW | SHORT | {"DebtCurrent", "MinorityInterest", "PreferredStockValue"}}
_DEBT = (r"Debt|Borrowing|Notes?Payable|LineOfCredit|LinesOfCredit|Loans?Payable|CommercialPaper|Bonds?Payable|ConvertibleNotes|SeniorNotes|CapitalLeaseObligation|"
         r"FinanceLeaseLiability|Overdraft")
SPEAKS_OF = {**dict.fromkeys(("debt_long", "debt_long_current", "borrowings_short"), re.compile(_DEBT)),
             "preferred": re.compile(r"PreferredStock(?!.*(Authorized|ParOrStated|NoPar))|TemporaryEquity"), "minority": re.compile(r"MinorityInterest|NoncontrollingInterest"),
             "treasury_shares": re.compile(r"TreasuryStock")}


def _unit(values: Sequence[Decimal]) -> Decimal:
    """In what the statement is printed: dollars, thousands or millions."""
    for u in (Decimal(1000000), Decimal(1000)):
        if any(values) and all(v % u == 0 for v in values):
            return u
    return Decimal(1)


def _near(a: Decimal, b: Decimal, unit: Decimal, lines: int) -> bool:
    """Rounding: half a printed unit for each line that is added, and never more than two units."""
    return abs(a - b) <= unit * min(lines, 4) / 2


def _rows(r: Report, s: Statement, ddate: str, qtrs: int) -> Optional[List[Tuple[str, Optional[Decimal]]]]:
    """(tag, value in dollars or None) line by line, those in brackets left out. None when a line is the filer's own, or a value
    that it prints is not the one in force."""
    lines = [(ln.tag, ln.version) for ln in s.lines if not ln.brackets]
    at: Dict[Tuple[str, str], Any] = dict.fromkeys(lines)
    for x in s.facts:
        if (x.tag, x.version) in at and (x.ddate, x.qtrs, x.uom, x.segments) == (ddate, qtrs, "USD", None) and x.value is not None:
            if not r.in_force(x):
                return None
            at[x.tag, x.version] = x.value
    return None if any(version == "own" for _tag, version in lines) else [(ln[0], at[ln]) for ln in lines]


def _section(tag: str, stack: Sequence[Tuple[str, Decimal]], end: bool) -> int:
    """How many of the lines and sums above it a printed sum takes in: all of its own section, never a part of it."""
    if tag in ("AssetsNoncurrent", "LiabilitiesNoncurrent") and stack and stack[0][0] == tag.replace("Noncurrent", "Current"):
        return len(stack) - 1
    if end or tag not in ("StockholdersEquity", WITH_MINORITY):
        return len(stack)
    mine = EQUITY if tag == "StockholdersEquity" else EQUITY | {"StockholdersEquity", "MinorityInterest"}
    return next((n for n, (t, _v) in enumerate(reversed(stack)) if t not in mine), len(stack))


def _adds(part: Sequence[Tuple[str, Decimal]]) -> Optional[Set[str]]:
    """The tags of the single lines above the total that ends this part, when they add up to it by way of every sum in between, each of
    its whole section; else None."""
    unit, single = _unit([v for _t, v in part]), set()
    stack: List[Tuple[str, Decimal]] = []
    for n, (tag, v) in enumerate(part):
        end, size = n == len(part) - 1, 0
        if not end and tag in MAYBE_SUMS:
            size = next((k for k in range(2, len(stack) + 1) if _near(sum((w for _t, w in stack[-k:]), Decimal(0)), v, unit, k)), 0)
        elif end or tag in SUMS | ASSET_SUMS:
            size = _section(tag, stack, end)
            if not size or not _near(sum((w for _t, w in stack[-size:]), Decimal(0)), v, unit, size):
                return None
        if size:
            del stack[-size:]
        else:
            single.add(tag)
        stack.append((tag, -v if tag in TAKEN_OFF else v))
    return single


def reconciled(r: Report, ddate: str) -> Optional[Tuple[Set[str], Set[str]]]:
    """The tags of the single lines above the assets, and of those between the assets and the total of the balance sheet, when the whole
    of it adds up: the assets, the liabilities with the equity, and the one to the other; else None."""
    s = r.whole("BS", ddate, 0, TOTAL)
    rows = _rows(r, s, ddate, 0) if s else None
    rows = [(t, v) for t, v in rows if t != CAPTION or v is not None] if rows else rows
    if not rows or any(v is None for _t, v in rows):
        return None
    tags = [t for t, _v in rows]
    if tags.count("Assets") != 1 or tags.count(TOTAL) != 1 or tags.index("Assets") > tags.index(TOTAL) or tags[-1] != TOTAL:
        return None
    n = tags.index("Assets")
    owned, owed = _adds(rows[: n + 1]), _adds(rows[n + 1:])
    return (owned, owed) if rows[n][1] == rows[-1][1] and owned is not None and owed is not None else None


def proven_zero(r: Report, item: str, ddate: str) -> Got:
    sides = reconciled(r, ddate)
    if sides is None or not sides[1] <= CANNOT_HOLD[item]:
        return NONE
    own, everyone = r.value("StockholdersEquity", ddate, 0), r.value(WITH_MINORITY, ddate, 0)
    if item == "minority" and MISSING not in (own.state, everyone.state) and (own.value is None or own.value != everyone.value):
        return NONE                                                           # the two differ by somebody's part
    lines = sides[0] | sides[1] | SUMS
    for (tag, d, q, _uom, _seg), v in r.at.items():                           # an amount that no line shows is within one of them
        if (d, q) == (ddate, 0) and v and SPEAKS_OF[item].search(tag) and tag not in lines:
            return NONE
    return Got(PROVEN, Decimal(0))


OPERATIONS, INVESTING, FINANCING = ("NetCashProvidedByUsedInOperatingActivities", "NetCashProvidedByUsedInInvestingActivities", "NetCashProvidedByUsedInFinancingActivities")
EXCHANGE = ("EffectOfExchangeRateOnCashAndCashEquivalents", "EffectOfExchangeRateOnCashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents")
CASH_CHANGE = {                                                               # tag -> the exchange effect that is in it, of the same kind of cash
    "CashAndCashEquivalentsPeriodIncreaseDecrease": EXCHANGE[0], "CashAndCashEquivalentsPeriodIncreaseDecreaseExcludingExchangeRateEffect": None,
    "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseIncludingExchangeRateEffect": EXCHANGE[1],
    "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseExcludingExchangeRateEffect": None}
NO_DIVIDEND = {                                                               # tag -> its sign in the total
    "ProceedsFromIssuanceOfLongTermDebt": 1, "ProceedsFromIssuanceOfCommonStock": 1, "ProceedsFromStockOptionsExercised": 1, "ProceedsFromLongTermLinesOfCredit": 1,
    "ProceedsFromLinesOfCredit": 1, "ProceedsFromShortTermDebt": 1, "ExcessTaxBenefitFromShareBasedCompensationFinancingActivities": 1, "ProceedsFromNotesPayable": 1,
    "ProceedsFromIssuanceOrSaleOfEquity": 1, "ProceedsFromIssuanceInitialPublicOffering": 1,
    "RepaymentsOfLongTermDebt": -1, "RepaymentsOfDebt": -1, "RepaymentsOfLinesOfCredit": -1, "RepaymentsOfLongTermLinesOfCredit": -1, "RepaymentsOfShortTermDebt": -1,
    "RepaymentsOfNotesPayable": -1, "PaymentsForRepurchaseOfCommonStock": -1, "PaymentsOfDebtIssuanceCosts": -1, "PaymentsRelatedToTaxWithholdingForShareBasedCompensation": -1,
    "PaymentsOfStockIssuanceCosts": -1, "RepaymentsOfLongTermCapitalLeaseObligations": -1, "FinanceLeasePrincipalPayments": -1}
PAID_OUT = re.compile(r"^(Dividends(?!Receiv)|PaymentsOf(Ordinary)?Dividends|PaymentsOfCapitalDistribution|CommonStockDividends|DistributionsMade)")


def no_dividend(r: Report) -> bool:
    """The year's cash flow statement has standard lines only; those of its financing part are no dividend and none that could hold one,
    each with its amount, and add up to its total; and the three totals add up to every change in cash that is printed, with the
    exchange effect of its own kind of cash where the tag has it in."""
    s = r.whole("CF", r.period, 4, FINANCING)
    rows = _rows(r, s, r.period, 4) if s else None
    if not rows:
        return False
    tags, value = [t for t, _v in rows], dict(rows)
    if any(tags.count(t) != 1 or value[t] is None for t in (OPERATIONS, INVESTING, FINANCING)) or tags.index(INVESTING) > tags.index(FINANCING):
        return False
    part = rows[tags.index(INVESTING) + 1: tags.index(FINANCING)]
    if not part or any(t not in NO_DIVIDEND or v is None for t, v in part):
        return False
    unit = _unit([v for _t, v in rows if v is not None])
    three = sum((value[t] for t in (OPERATIONS, INVESTING, FINANCING)), Decimal(0))
    if any(tags.count(t) > 1 or t in value and value[t] is None for t in (*EXCHANGE, *CASH_CHANGE)):
        return False                                                          # a line is there and its amount is not
    change = [t for t in tags if t in CASH_CHANGE]
    if any(CASH_CHANGE[t] and CASH_CHANGE[t] not in value and any(e in value for e in EXCHANGE) for t in change):
        return False                                                          # the effect that is printed is on another kind of cash
    return (_near(sum((NO_DIVIDEND[t] * v for t, v in part), Decimal(0)), value[FINANCING], unit, len(part))
            and bool(change) and all(_near(three + (value.get(CASH_CHANGE[t]) or 0), value[t], unit, 4) for t in change))


# --------------------------------------------------------------------- share counts
OUTSTANDING, IN_ISSUE, HELD = "CommonStockSharesOutstanding", "CommonStockSharesIssued", "TreasuryStockCommonShares"
COVER = "EntityCommonStockSharesOutstanding"
SHARES_HELD = ("SharesOutstanding", OUTSTANDING, "SharesIssued", IN_ISSUE)
IN_TREASURY = ("TreasuryStockShares", HELD, "SharesOutstanding", "SharesIssued")
BOUGHT_BACK = {"StockRepurchasedDuringPeriodShares", "StockRepurchasedAndRetiredDuringPeriodShares", "TreasuryStockSharesAcquired"}


def _members(segments: Optional[str]) -> FrozenSet[str]:
    """'ClassOfStock=CommonClassA;EquityComponents=CommonStock;' -> the two names, without the word Member at the end."""
    return frozenset(re.sub(r"Member$", "", p.split("=", 1)[1]) for p in (segments or "").split(";") if "=" in p)


def _class_of(segments: Optional[str]) -> Optional[str]:
    """The class in 'ClassOfStock=CommonClassA;'; None when there is more in it, or nothing, and for a preferred one."""
    parts = [p for p in (segments or "").split(";") if p]
    if len(parts) != 1 or "=" not in parts[0] or "Preferred" in parts[0] or parts[0].split("=", 1)[0].replace("Statement", "") != "ClassOfStock":
        return None
    return next(iter(_members(segments)))


def several(r: Report) -> bool:
    """Whether anything in the report is told by class of common stock."""
    return any(seg and "Preferred" not in seg and re.search(r"ClassOfStock=|Class[A-Z]+(Member)?;", seg) for (_t, _d, _q, uom, seg) in r.at if uom == "shares")


def shares_roll(r: Report) -> bool:
    """The statement of equity with its amendments has standard lines only; every column of common and of treasury stock goes from the
    opening to the closing count of the year by lines that are no issue, and no part of the year has another movement; the balance
    sheet's shares issued and outstanding, of the company and of each class, are those of the columns before and after the treasury's,
    and do not grow; and the classes together are the company."""
    was, end = back(r.period, 12), month(r.period)
    printed = [s for f in r.filings for s in f.statements if s.stmt == "EQ"]
    if any(ln.version == "own" and not ln.brackets for s in printed for ln in s.lines):
        return False
    columns: Dict[str, Set[Fact]] = {}
    parts_of: Dict[str, Dict[str, Decimal]] = {}                              # what was bought back in parts of the year, by column and tag
    for x in {x for s in printed for x in s.facts if x.uom == "shares" and "Preferred" not in (x.segments or "") and x.value is not None}:
        within = x.qtrs > 0 and end - 12 <= month(x.ddate) - 3 * x.qtrs and month(x.ddate) <= end
        if within and x.tag not in BOUGHT_BACK and x.value != 0:
            return False                                                      # an issue, or what may be one, in the year or a part of it, in any filing
        if x.version == "own" or not r.in_force(x):
            if (x.ddate, x.qtrs) in ((was, 0), (r.period, 0)) or within:
                if x.version == "own" or r.at.get((x.tag, x.ddate, x.qtrs, x.uom, x.segments)) is CLASH:
                    return False
            continue                                                          # an amendment has another number: that one is looked at
        name = x.segments or ""
        if (x.ddate, x.qtrs) in ((was, 0), (r.period, 0), (r.period, 4)):
            columns.setdefault(name, set()).add(x)
        elif within:
            parts_of.setdefault(name, {})[x.tag] = max(x.value, parts_of.get(name, {}).get(x.tag, Decimal(0)))
    if any(v and k[2] > 0 and k[3] == "shares" and "Preferred" not in (k[4] or "") and end - 12 <= month(k[1]) - 3 * k[2] and month(k[1]) <= end
           and k[0] not in BOUGHT_BACK and re.search(r"^(Stock|Shares|CommonStock|PartnersCapitalAccountUnits)", k[0]) for k, v in r.at.items()):
        return False                                                          # nor may a value beside the statement say so
    rolled: Dict[str, List[Tuple[str, Decimal, Decimal]]] = {}
    kept = [Decimal(0), Decimal(0)]                                           # in treasury at both ends
    for name in {*columns, *parts_of}:
        facts = columns.get(name, set())
        flows = [x for x in facts if x.qtrs == 4]
        if any(x.value < 0 for x in flows) or len({x.tag for x in flows}) != len(flows):
            return False
        if any(v > next((x.value for x in flows if x.tag == tag), Decimal(0)) or v < 0 for tag, v in parts_of.get(name, {}).items()):
            return False                                                      # a part of the year with more than the whole of it
        bought, treasury = sum((x.value for x in flows), Decimal(0)), "TreasuryStock" in name
        ends = {tag: [[x.value for x in facts if (x.tag, x.ddate, x.qtrs) == (tag, d, 0)] for d in (was, r.period)] for tag in (IN_TREASURY if treasury else SHARES_HELD)}
        ends = {tag: e for tag, e in ends.items() if any(e)}
        if not ends and not name:                                             # the column of the total, without a count of its own
            continue
        if not ends or any(len(a) != 1 or len(b) != 1 or ((abs(b[0]) - abs(a[0])) if treasury else a[0] - b[0]) != bought for a, b in ends.values()):
            return False
        if treasury:
            a, b = next(iter(ends.values()))
            kept = [kept[0] + abs(a[0]), kept[1] + abs(b[0])]
        else:
            rolled[name] = [(tag, a[0], b[0]) for tag, (a, b) in ends.items()]
    if not rolled:
        return False
    unit = _unit([v for pairs in rolled.values() for _t, a, b in pairs for v in (a, b)])
    classes = {c: pairs for name, pairs in rolled.items() for c in _members(name) - {"CommonStock", "TreasuryStock"}} if several(r) else {}
    if sum(len(_members(name) & set(classes)) for name in rolled) != len(classes):
        return False                                                          # a class in two columns
    if {_class_of(k[4]) for k, v in r.at.items() if k[0] in (OUTSTANDING, IN_ISSUE, COVER) and k[3] == "shares" and _class_of(k[4]) and v} - set(classes):
        return False                                                          # a class that no column tells of
    if classes:                                                               # the company is the sum of its classes, each by its first count
        whole = [("SharesIssued" if all("Issued" in p[0][0] for p in classes.values()) else "SharesOutstanding", sum((p[0][1] for p in classes.values()), Decimal(0)),
                  sum((p[0][2] for p in classes.values()), Decimal(0)))]
    else:
        whole = [pair for pairs in rolled.values() for pair in pairs]
    for seg in {None, *(k[4] for k in r.at if k[0] in (OUTSTANDING, IN_ISSUE) and k[1] in (was, r.period) and k[3] == "shares" and _class_of(k[4]))}:
        sheet = {tag: [r.value(tag, d, 0, "shares", seg) for d in (was, r.period)] for tag in (OUTSTANDING, IN_ISSUE)}
        if any(AMBIGUOUS in (old.state, new.state) or old.there and new.there and new.value > old.value for old, new in sheet.values()):
            return False
        mine = whole if seg is None else classes.get(_class_of(seg) or "", [])
        off = kept if seg is None or len(classes) == 1 else [Decimal(0), Decimal(0)]         # nobody says of which class the treasury's shares are

        def fits(gross: Sequence[Decimal], net: Sequence[Decimal]) -> bool:
            return all(not g.there or abs(g.value - v) < unit for tag, want in ((IN_ISSUE, gross), (OUTSTANDING, net)) for g, v in zip(sheet[tag], want))
        # a column of shares issued is the number before the treasury's; one of shares outstanding may be either, and then both numbers of
        # the sheet have to be read one way
        if any(g.there for ends_ in sheet.values() for g in ends_) and not any(
                fits((a, b), (a - off[0], b - off[1])) or "Issued" not in tag and fits((a + off[0], b + off[1]), (a, b)) for tag, a, b in mine):
            return False
    return True


class Part(NamedTuple):
    """One number of shares as one filing states it, added or taken off."""
    sign: int
    value: Decimal
    adsh: str
    accepted: Date                                                            # the day the filing was accepted


class Count(NamedTuple):
    """The company's common shares outstanding at one date, by the numbers as filed, and the classes that the filing tells."""
    ddate: str
    clock: str                                                                # when a filing spoke of it last
    state: str                                                                # of the number for the whole company
    parts: Tuple[Part, ...] = ()
    cover: bool = False
    classes: FrozenSet[str] = frozenset()                                     # with shares of their own
    whole: bool = False                                                       # the classes add up to the number of the company

    @property
    def filings(self) -> Set[str]:
        return {p.adsh for p in self.parts}

    @property
    def one(self) -> bool:
        """The company has one class at this date, as far as the filing tells it."""
        return not self.classes or len(self.classes) == 1 and self.whole


def _classes(r: Report, ddate: str, tags: Sequence[str]) -> Tuple[FrozenSet[str], bool]:
    """The classes of common stock with shares at a date, and whether they add up to the company's number under the same tag."""
    there: Dict[str, Dict[str, Any]] = {}
    for k, v in r.at.items():
        if k[0] in tags and k[1:4] == (ddate, 0, "shares") and _class_of(k[4]) and v:
            there.setdefault(k[0], {})[_class_of(k[4]) or ""] = v
    sums = [CLASH not in by.values() and sum(by.values(), Decimal(0)) == r.value(tag, ddate, 0, "shares").value for tag, by in there.items()]
    return frozenset(c for by in there.values() for c in by), bool(sums) and all(sums) and len({frozenset(by) for by in there.values()}) == 1


def _clock(r: Report, ddate: str, tags: Sequence[str]) -> str:
    return max((r.clock[a] for k, a in r.of.items() if k[0] in tags and k[1:4] == (ddate, 0, "shares")), default=r.clock[r.filings[0].adsh])


def _part(r: Report, sign: int, tag: str, ddate: str, value: Decimal) -> Part:
    adsh = r.of[tag, ddate, 0, "shares", None]
    return Part(sign, value, adsh, r.accepted[adsh])


def count_at(r: Report, ddate: str) -> Count:
    """At a balance sheet date: as stated, else issued less treasury."""
    clock, (there, whole) = _clock(r, ddate, (OUTSTANDING, IN_ISSUE, HELD)), _classes(r, ddate, (OUTSTANDING, IN_ISSUE))
    g, issued, held = (r.value(t, ddate, 0, "shares") for t in (OUTSTANDING, IN_ISSUE, HELD))
    if g.state != MISSING:
        return Count(ddate, clock, g.state, (_part(r, 1, OUTSTANDING, ddate, g.value),) if g.there else (), False, there, whole)
    if held.state == MISSING:
        held = proven_zero(r, "treasury_shares", ddate)
    elif held.there and held.value < 0:                                       # nobody says which way it counts
        held = Got(AMBIGUOUS)
    state = less(issued, held).state
    parts = (_part(r, 1, IN_ISSUE, ddate, issued.value), *((_part(r, -1, HELD, ddate, held.value),) if held.value else ())) if state in HAS else ()
    return Count(ddate, clock, state, parts, False, there, whole)


def _of_report(r: Report) -> List[Count]:
    if r._counts is None:
        out = [count_at(r, d) for d in {k[1] for k in r.at if k[0] in (OUTSTANDING, IN_ISSUE) and k[2:4] == (0, "shares")}]
        for d in {k[1] for k in r.at if k[0] == COVER and k[2:4] == (0, "shares")}:
            g = r.value(COVER, d, 0, "shares")
            out.append(Count(d, _clock(r, d, (COVER,)), g.state, (_part(r, 1, COVER, d, g.value),) if g.there else (), True, *_classes(r, d, (COVER,))))
        r._counts = out
    return r._counts


def told_by_class(reports: Sequence[Report]) -> List[Count]:
    return [c for r in reports for c in _of_report(r) if c.classes]


def one_class(reports: Sequence[Report]) -> bool:
    """Whether everything that was told by class of the latest such date, by any filing and on the sheet or the cover, has one class with
    all the shares. Time alone does not end a class (ChatGPT, 22 Dec 2026)."""
    there = told_by_class(reports)
    last = max((c.ddate for c in there), default="")
    return all(c.one for c in there if c.ddate == last)


def counts(reports: Sequence[Report]) -> List[Count]:
    """The counts that the reports state, the latest observation first; of one date the filing accepted last, and the balance sheet's
    before the cover's. Of a company with one class: every number of it. Of one that has shown several: only those that its classes add
    up to, because any other sum may leave one of them out."""
    single = one_class(reports)
    out: Dict[Tuple[str, bool], Count] = {}
    for c in (c for r in reports for c in _of_report(r)):
        if (c.state != MISSING if single else c.whole and len(c.classes) > 1) and ((c.ddate, c.cover) not in out or c.clock > out[c.ddate, c.cover].clock):
            out[c.ddate, c.cover] = c
    return sorted(out.values(), key=lambda c: (c.ddate, not c.cover), reverse=True)


def comparable(some: Sequence[Count], reports: Sequence[Report]) -> bool:
    """Whether the change between these counts is one in the number of shares: everything that was told by class since the first of them,
    also where it gives no count, has the same classes and adds up, and no share of one class was turned into another."""
    first = min(c.ddate for c in some)
    since = [c for c in told_by_class(reports) if c.ddate >= first]
    several_ = [c for c in (*some, *since) if not c.one]
    if not several_:
        return True
    if len({c.classes for c in (*some, *since)}) > 1 or any(not c.whole for c in since):
        return False
    return not any(v and q > 0 and uom == "shares" and "Conver" in tag and month(d) > month(first) for r in reports for (tag, d, q, uom, _seg), v in r.at.items())


# --------------------------------------------------------------------- splits
CLOSE = Decimal("0.02")                                                       # a quotient is a ratio within 2 %
ROUNDED = _dt.timedelta(days=15)                                              # the data sets round a date to the nearest month end
MANY = 6


class Split(NamedTuple):
    """The provider's word for a split: the first day on the new basis, and new shares for one old."""
    day: Date
    ratio: Decimal


class Basis:
    """The shares of one day: puts a number that a filing states on them, by the splits until then and what the filings of the issuer
    that are known by then say themselves."""

    def __init__(self, day: Date, splits: Sequence[Split], reports: Sequence[Report]) -> None:
        self.day = day
        self.splits = sorted({s for s in splits if s.day <= day and s.ratio != 1})
        # what each filing said of a date when it came, by its report, and what of it still stands; None: two numbers
        self.said: Dict[Tuple[str, str], List[Tuple[str, Date, Optional[Decimal], int]]] = {}
        self.stands: Dict[Tuple[str, str], List[Tuple[str, Date, Optional[Decimal]]]] = {}
        for r in reports if self.splits else ():
            for f in r.filings:
                seen: Dict[Tuple[str, str], Set[Optional[Decimal]]] = {}
                for x in (*f.facts, *(x for st in f.statements for x in st.facts)):
                    if x.tag in (OUTSTANDING, IN_ISSUE, HELD) and x.version not in ("own", f.adsh) and (x.qtrs, x.uom, x.segments) == (0, "shares", None) and x.value is not None:
                        seen.setdefault((x.tag, x.ddate), set()).add(x.value)
                for key, v in seen.items():
                    self.said.setdefault(key, []).append((f.accepted, r.accepted[f.adsh], v.pop() if len(v) == 1 else None, id(r)))
            for (tag, d, q, uom, seg), v in r.at.items():
                if tag in (OUTSTANDING, IN_ISSUE, HELD) and (q, uom, seg) == (0, "shares", None):
                    self.stands.setdefault((tag, d), []).append((r.of[tag, d, q, uom, seg], r.accepted[r.of[tag, d, q, uom, seg]], None if v is CLASH else v))
        for rows in self.said.values():
            rows.sort(key=lambda x: x[0])
        self._words: Dict[Split, List[Tuple[str, str]]] = {}

    def reads(self, old: Date, new: Date, quotient: Decimal) -> List[FrozenSet[Split]]:
        """Every set of the splits between two filings that the quotient of their numbers for one date can mean. Two splits of 2 for 1 and
        a quotient of 2 mean the one or the other; an empty list: it is no split of the provider's at all."""
        between = [s for s in self.splits if old < s.day <= new]
        if len(between) > MANY:
            return []
        fits = []
        for n in range(len(between) + 1):
            for some in itertools.combinations(between, n):
                ratio = Decimal(1)
                for s in some:
                    ratio *= s.ratio
                if abs(quotient / ratio - 1) <= CLOSE:
                    fits.append(frozenset(some))
        return fits

    def words(self, s: Split) -> List[Tuple[str, str]]:
        """Every number that a filing accepted after a split still gives for a date, against the one that stood when the split came, which
        is the last one said before it: (filing, 'new' or 'old' shares, 'open' when it can mean both, 'neither'). An amendment takes
        the place of what its own report said; two reports that stood then and differ by no split leave nothing to hold it against. A zero
        that stays one says nothing of a split."""
        if s not in self._words:
            out: List[Tuple[str, str]] = []
            for key, rows in self.stands.items():
                last = {report: (day, v) for _c, day, v, report in self.said.get(key, ()) if day < s.day}                       # of each report the last word
                before = sorted(last.values(), key=lambda x: x[0])
                if not before or all(v is not None and not v for _d, v in before) and all(v is not None and not v for _a, day, v in rows if day >= s.day):
                    continue
                agree = all(v for _d, v in before) and all(self.reads(a, b, w / v) for (a, v), (b, w) in zip(before, before[1:]))
                for adsh, day, v in rows:
                    if day >= s.day:
                        fits = self.reads(before[-1][0], day, v / before[-1][1]) if v and agree else []
                        out.append((adsh, "neither" if not fits else "open" if len(fits) > 1 else "new" if s in fits[0] else "old"))
            self._words[s] = out
        return self._words[s]

    def presents(self, adsh: str, s: Split) -> Optional[bool]:
        """Whether a filing accepted after a split gives earlier dates in the new shares already. None: its numbers say both, or
        neither, or it has none for an earlier date."""
        return {("new",): True, ("old",): False}.get(tuple({w for a, w in self.words(s) if a == adsh}))

    def documented(self, s: Split) -> bool:
        """R6: the provider's split counts where the filings' own numbers agree: one accepted after it gives every earlier date and count
        that it has in the new shares, and none gives a number that is neither the old one nor the new."""
        said = self.words(s)
        return any(self.presents(adsh, s) for adsh in {a for a, _w in said}) and all(w != "neither" for _a, w in said)

    def put(self, g: Got, adsh: str, accepted: Date, start: str, end: str, a_share: bool = False) -> Got:
        """A number of a filing in the shares of the day. start and end: the period it is of, one day for a count. A split is applied once,
        and only where its evidence is there."""
        if not g.value:
            return g
        value, first, last = g.value, date_of(start) - ROUNDED, date_of(end) + ROUNDED
        for s in self.splits:
            if s.day <= first:                                                # all of the period is after it
                continue
            if not self.documented(s):
                return Got(AMBIGUOUS, None, g.tag)
            if s.day <= accepted:
                new = self.presents(adsh, s)
                if new is None or not new and s.day <= last:                  # part of the period may be after it, on the old basis
                    return Got(AMBIGUOUS, None, g.tag)
                if new:
                    continue
            value = value / s.ratio if a_share else value * s.ratio
        return Got(VALUE, value, g.tag)

    def of(self, c: Count) -> Got:
        """Each number of a count by its own filing's basis, then their sum. A company without a share outstanding has no count."""
        if c.state not in HAS:
            return Got(c.state)
        g = plus(*(self.put(Got(VALUE, p.sign * p.value), p.adsh, p.accepted, c.ddate, c.ddate) for p in c.parts))
        return g if not g.there or g.value > 0 else Got(AMBIGUOUS)


def latest_count(reports: Sequence[Report], basis: Basis) -> Got:
    """For the market value: the latest observation known, the cover's where it is the later one, at most 400 days old; of a company with
    one class, because each class needs a count and a close of its own (R4)."""
    top = next(iter(counts(reports)), None)
    return basis.of(top) if top and one_class(reports) and fresh(top.ddate, basis.day) else NONE


def two_year_ends(b: Books, basis: Basis) -> List[Got]:
    """The counts at the last two fiscal year ends, for the change between them. Of one filing where one gives both: then they are on its
    basis, and no split after it matters."""
    y = b.annual
    if y is None:
        return [NONE, NONE]
    ends = [y.period, back(y.period, 12)]
    there = counts(b.reports)
    mine = {c.ddate: c for c in counts([y]) if not c.cover} if one_class(b.reports) == one_class([y]) else {}
    both = [mine.get(d) for d in ends]
    if all(c and c.state in HAS for c in both) and len(both[0].filings | both[1].filings) == 1:
        basis = Basis(both[0].parts[0].accepted, basis.splits, b.reports)
    else:
        at = {c.ddate: c for c in there if not c.cover}
        both = [at.get(d) for d in ends]
    if all(both) and not comparable(both, b.reports):
        return [Got(AMBIGUOUS)] * 2
    return [basis.of(c) if c else NONE for c in both]


def monthly_counts(now: Sequence[Report], then: Sequence[Sequence[Report]], basis: Basis) -> List[Got]:
    """Y5: the latest count known at the formation, at most 400 days old, and at each of the days before it, for the change between them."""
    tops = [next(iter(counts(reports)), None) for reports in (now, *then)]
    if not tops[0] or not fresh(tops[0].ddate, basis.day):
        return [NONE]
    if not all(tops):
        return [NONE] * len(tops)
    return [basis.of(c) for c in tops] if comparable(tops, now) else [Got(AMBIGUOUS)]
