#!/usr/bin/env python3
"""scripts/research_track_a.py - track A of the research registry: the checks, then the four Protection rules.

VERSION 1.0.4 (2026-12-18)

WHY
Owner, 18 Dec 2026 00:58 Riyadh: cut the time it takes the system to be live with a real, positive return.
The research registry (config/research_registry_v1.json 1.0.3, frozen 16-17 Dec before any return) runs
thirteen fixed rules once on 2005-2026. Its seven Return rules share one bootstrap, so they wait for the stock
history to be reconciled. Its four fund Protection rules (A1, A3, A5, A6) are not in that family and need only
fund bars and the bill series, both archived. ChatGPT ruled on 18 Dec 2026 that they may run first, on
conditions: nothing is measured before the order of the runs is frozen and hashed, and before the fund-bar check,
the bill check and the shared implementation checks are published; A2's standalone performance stays withheld until
the joint run. Registry 1.0.4 (config/research_registry_v1_0_4.json, the dated successor of the byte-for-byte 1.0.3
file that other files pin) freezes that order in its staging section. It changes no rule, route, threshold or
statistic. This script verifies both files by SHA-256 and records both hashes in every row it writes.

TWO MODES
  check   reads the fund bars and the bill series, checks them and publishes a dated report with the
          digests of the data it read. No return of any rule is computed. The workflow runs this file's tests
          first; the report records them (the shared implementation checks).
  run     computes A1, A3, A5 and A6 once, with their neighbours and the cost stress, against SPY, and applies
          the registry's Protection gate. It refuses unless the acceptance file names a published check report by
          its SHA-256 (config/research_track_a_acceptance_v1.json), the data read now has that report's digests,
          and no result exists for registry 1.0.4.
          A2 is computed only as A6's holdings: no figure of A2 is printed, stored or reported. A4 is not run.

WHAT IT WRITES (only with --write; every load is an append)
  research_track_a_checks    one row a check run: the report (counts, flags, the formation-date bill quotes),
                             its SHA-256 and the data digests
  research_track_a_results   one row a rule and setting of the one run: its figures, the gate and the verdict
No code path truncates, replaces or deletes these tables. Nothing live reads them.

THE LOG prints counts, fund codes and figures of track A only. Track A holds funds, never a stock.

CONVENTIONS (registry 1.0.4, staging.conventions)
  C1  A trade's cost is the rate times the notional traded at pre-trade wealth; the post-trade book is then
      scaled by (1 - cost / available wealth), so every position and bills pay it pro rata.
  C2  A rule's look-back to "formation dates" earlier than December 2004 uses the last session of those calendar
      months on the same calendar; nothing after the formation close is read.
  C3  A month's bill return yield / 1200 is accrued over that month's sessions geometrically:
      (1 + m) ** (1 / n) - 1 a session, so the month compounds to exactly 1 + m. A factor 1 + m not above zero
      fails the check.
  C4  Compound annual growth is final wealth ** (12 / months) - 1, months = 263.
  C5  Ranks are ordinal. A2's 6-month ranking orders equal returns by the higher 12-month return, then the code;
      its 12-month ranking by the code; the mean ranks by the registry's tie rule (the higher 12-month return, then
      the code). A3 orders equal 12-month returns by the code.
  C6  Every gate comparison is made on the difference rounded to 12 decimal places in decimal-return units: equality
      never satisfies a strict inequality. Wealth keeps full precision; turnover and costs are summed with math.fsum.
      A rebalance at or below 1e-12 of wealth is reported as not executed.
  C7  Signals compare exact decimal values (fractions), A5's variance included, against the squared target.

1.0.1 (18 Dec 2026): ChatGPT's review of #1286 at 1652fa6e (eleven synthetic regression cases, kept in
tests/test_track_a_review_1286.py). C5's six-month tie and C6 (a false pass from rounding: four equal years counted
as beaten). The check refuses unusable inputs: a fund with fewer than 253 valid observations, a stored date outside
SPY's calendar, a SPY lookback without a valid observation, a non-finite yield, and fund rows that differ from their
fetch receipt. The acceptance is bound to the report: exactly one stored report whose bytes hash to the accepted
SHA-256, both registry hashes, the fund, Treasury and provider digests (of the rows the period reads only), and the
digests of this script and its tests; the report file is those exact bytes. The run happens once: a run without
--write measures nothing; a reservation is written before any measurement and refused if one exists; the seven rows
are written in one load and read back before any figure is printed or saved; an uncertain write leaves no result.
Reporting: the holdings after each trade beside the targets, months in bills from those holdings, executed trades
apart from scheduled ones, the valid-observation impact counts, and no ratio formatted when SPY has no fall.

1.0.2 (18 Dec 2026): ChatGPT's recheck of 3838f76e (tests/test_track_a_signal_review.py and
tests/test_track_a_archive_review.py, 18 failing cases, all passing now). C7: signals compare exact decimal values (ten
equal prices are not above their mean; equal returns go to the code; a fund return equal to the bill proxy keeps the
fund). C6: equal worst years keep the earlier year; a dust rebalance is not reported as executed. C8: the
valid-observation report counts eligibility, targets, actual holdings and exits per rule and EW_ASSETS, persisted in the
seven rows. The 253 observations are counted through the end of the period; a missing or inconsistent receipt blocks its
fund; the review suites are bound with the tests. The run step receives the tests' result and no log text turns a
refusal into success: a run already complete and verified is the only no-op; an orphan reservation, a partial result
or a contested reservation is reported for reconciliation. Publication needs exactly the seven rules, an exclusive
reservation before and after the write, and a field-by-field read-back.

1.0.3 (18 Dec 2026): ChatGPT's recheck of f7906a4a (tests/test_track_a_recheck_f7906a4a.py, 9 of 11 failing, all
passing now). Recovery: a verified publication ends with a completion record in the reservations table carrying the
SHA-256 of the seven stored rows; every later invocation recomputes that digest from the stored rows and is a no-op
only when it matches. A read-back that failed, a completion that is missing, or rows that no longer match their
digest exit non-zero for reconciliation and are never measured again. A reservation must be the only one, by count
(the same token delivered twice is contested), and its stored fields - the accepted report's SHA-256 above all - are
read back before any measurement. Data: an executable bar (close and volume above zero) without a valid adjusted
close fails its fund's check. C7: A5 compares the exact annualised variance with the squared target before any square
root. C3: a bill yield whose monthly factor 1 + yield / 1200 is not above zero fails the check (ordinary negative
yields stay valid). C6's wording now says what the code does: a rebalance at or below 1e-12 of wealth is not executed.

1.0.4 (18 Dec 2026): ChatGPT's patch on c58b3c03 (tests/test_track_a_completion_c58.py). A completion record carrying
another accepted-report hash had still read as complete. The reservation, the completion and the seven rows must now
carry the same token, accepted report, registry hash, commit and workflow run, and the reservations hold exactly those
two rows; the exclusivity check admits no row of any other kind. A retry from another workflow run or commit is still
verified against the original evidence. ChatGPT cleared the merge for the checks only, with acceptance null.
"""
from __future__ import annotations

import argparse
import datetime as _dt
from decimal import Decimal
from fractions import Fraction
import hashlib
import json
import math
import os
import re
import sys
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

__version__ = "1.0.4"

ROOT = Path(__file__).resolve().parents[1]
REGISTRY_PATH = ROOT / "config" / "research_registry_v1.json"            # 1.0.3, byte-for-byte
REGISTRY_NEXT_PATH = ROOT / "config" / "research_registry_v1_0_4.json"   # 1.0.4, its dated successor
ACCEPT_PATH = ROOT / "config" / "research_track_a_acceptance_v1.json"
REGISTRY_SHA256 = "6060fecc3d52a12abe944374892151e8c1ff875cef88eeff2ce8fb9ebb74d2b5"
REGISTRY_NEXT_SHA256 = "139aac70f12331101d959a74050469af4280cc3f5c4605d4a832a128c707de84"
TABLE_CHECKS = "research_track_a_checks"
TABLE_RESULTS = "research_track_a_results"
QUERY_LABEL = "research-track-a"
UTC = _dt.timezone.utc
Date = _dt.date

PROTECTION = ("A1", "A3", "A5", "A6")
SEALED = ("A2", "A4")
TRADING_DAYS = 252
GAP_STOP = 10                    # a fund with this many missing sessions in a row inside the period stops the check


class Stop(RuntimeError):
    """A condition of the registry 1.0.3 or 1.0.4 is not met: nothing is measured."""


def _out(msg: str) -> None:
    print(msg, flush=True)


def sha_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def load_json(path: Path) -> Tuple[Dict[str, Any], str]:
    raw = path.read_bytes()
    return json.loads(raw.decode("utf-8")), hashlib.sha256(raw).hexdigest()


def iso(d: Date) -> str:
    return d.isoformat()


def parse_date(v: Any) -> Date:
    if isinstance(v, _dt.datetime):
        return v.date()
    if isinstance(v, Date):
        return v
    return _dt.date.fromisoformat(str(v)[:10])


# --------------------------------------------------------------------- the inputs
class Fund:
    """One fund's stored bars: every row as given, and the valid observations (close > 0 and volume > 0)."""

    def __init__(self, code: str, rows: Iterable[Dict[str, Any]], stored: bool = False):
        """stored=True counts every stored bar with a positive close and return price, whatever its volume: only
        for the registry's report of how many decisions the valid-observation definition changes."""
        self.code = code
        self.rows: List[Dict[str, Any]] = sorted(rows, key=lambda r: parse_date(r["date"]))
        self.px: Dict[Date, float] = {}
        for r in self.rows:
            if valid(r) or (stored and valid(dict(r, volume=1.0))):
                self.px[parse_date(r["date"])] = float(r["adj_close"])
        self.valid_dates: List[Date] = sorted(self.px)

    def at(self, d: Date) -> Optional[float]:
        """The return price of a valid observation on d, else None."""
        return self.px.get(d)


def valid(r: Dict[str, Any]) -> bool:
    """Registry 1.0.3 'observations': a close above zero and a volume above zero. The return price must exist too."""
    def num(k: str) -> Optional[float]:
        v = r.get(k)
        try:
            f = float(v)
        except (TypeError, ValueError):
            return None
        return f if math.isfinite(f) else None
    c, v, a = num("close"), num("volume"), num("adj_close")
    return c is not None and c > 0 and v is not None and v > 0 and a is not None and a > 0


def executable(r: Dict[str, Any]) -> bool:
    """A bar that traded: a close above zero and a volume above zero (its adjusted close aside)."""
    try:
        c, v = float(r.get("close")), float(r.get("volume"))
    except (TypeError, ValueError):
        return False
    return math.isfinite(c) and math.isfinite(v) and c > 0 and v > 0


class Calendar:
    """The sessions: the dates on which SPY has a bar as stored. Month ends are the last session of a month."""

    def __init__(self, spy_rows: Iterable[Dict[str, Any]]):
        self.sessions: List[Date] = sorted({parse_date(r["date"]) for r in spy_rows})
        if not self.sessions:
            raise Stop("SPY has no stored bar: there is no calendar")
        self.index = {d: i for i, d in enumerate(self.sessions)}
        ends: Dict[Tuple[int, int], Date] = {}
        for d in self.sessions:
            ends[(d.year, d.month)] = d                     # sorted, so the last write is the month's last session
        self.month_end = ends

    def end_of(self, year: int, month: int) -> Date:
        k = (year, month)
        if k not in self.month_end:
            raise Stop(f"the calendar has no session in {year}-{month:02d}")
        return self.month_end[k]

    def next_session(self, d: Date) -> Date:
        i = self.index[d] + 1
        if i >= len(self.sessions):
            raise Stop(f"no session after {d}")
        return self.sessions[i]

    def sessions_of_month(self, year: int, month: int) -> List[Date]:
        return [d for d in self.sessions if d.year == year and d.month == month]


def add_months(year: int, month: int, k: int) -> Tuple[int, int]:
    n = year * 12 + (month - 1) + k
    return n // 12, n % 12 + 1


class Bills:
    """The Treasury's 4-week coupon-equivalent yield in percent, by quote date (one source's accepted rows)."""

    def __init__(self, quotes: Dict[Date, float]):
        for d, v in quotes.items():
            if not isinstance(v, (int, float)) or not math.isfinite(float(v)):
                raise Stop(f"a non-finite bill yield on {d}")
        self.quotes = dict(sorted(quotes.items()))
        self.dates = list(self.quotes)

    def at(self, d: Date, max_days: int = 10) -> Tuple[Date, float]:
        """The last quote on or before d; none within max_days calendar days stops the run (registry 'cash')."""
        lo, hi = 0, len(self.dates)
        while lo < hi:
            mid = (lo + hi) // 2
            if self.dates[mid] <= d:
                lo = mid + 1
            else:
                hi = mid
        if lo == 0 or (d - self.dates[lo - 1]).days > max_days:
            raise Stop(f"no bill quote within {max_days} days before {d}")
        q = self.dates[lo - 1]
        return q, self.quotes[q]


# --------------------------------------------------------------------- the period
class Period:
    """Formation dates (last session of each month, Dec 2004 to the month before the last), trades, bill accrual."""

    def __init__(self, cal: Calendar, bills: Bills, first: str, last: str):
        fy, fm = (int(x) for x in first.split("-"))
        ly, lm = (int(x) for x in last.split("-"))
        self.cal = cal
        self.months: List[Tuple[int, int]] = []
        y, m = fy, fm
        while (y, m) <= (ly, lm):
            self.months.append((y, m))
            y, m = add_months(y, m, 1)
        py, pm = add_months(fy, fm, -1)
        self.start = cal.end_of(py, pm)                     # wealth is 1 in bills at this close
        self.end = cal.end_of(ly, lm)
        self.formations: List[Date] = [cal.end_of(*add_months(y, m, -1)) for (y, m) in self.months]
        self.trades: Dict[Date, Date] = {cal.next_session(f): f for f in self.formations}
        self.days: List[Date] = [d for d in cal.sessions if self.start < d <= self.end]
        self.bill_daily: Dict[Date, float] = {}
        self.bill_monthly: Dict[Tuple[int, int], float] = {}
        self.bill_quote: Dict[Date, Tuple[Date, float]] = {}
        for (y, m), f in zip(self.months, self.formations):
            q = bills.at(f)
            self.bill_quote[f] = q
            mr = q[1] / 1200.0
            if not 1.0 + mr > 0:
                raise Stop(f"the bill yield quoted {q[0]} gives a monthly factor of {1.0 + mr} (C3): not above zero")
            self.bill_monthly[(y, m)] = mr
            sess = cal.sessions_of_month(y, m)
            daily = (1.0 + mr) ** (1.0 / len(sess)) - 1.0      # C3
            for d in sess:
                self.bill_daily[d] = daily
        self.bills = bills

    def month_end_back(self, f: Date, k: int) -> Date:
        """The last session of the calendar month k months before f's month (C2)."""
        y, m = add_months(f.year, f.month, -k)
        return self.cal.end_of(y, m)

    def bill_proxy_12(self, f: Date) -> Fraction:
        """The compounded bill proxy over the 12 months that end at formation f: each month's yield is the quote
        at the formation before it. Exact (C7): the yields as their decimal source values."""
        out = Fraction(1)
        for k in range(12, 0, -1):
            prev = self.month_end_back(f, k)
            q = self.bills.at(prev)
            factor = 1 + exact(q[1]) / 1200
            if factor <= 0:
                raise Stop(f"the bill yield quoted {q[0]} gives a monthly factor not above zero (C3)")
            out *= factor
        return out - 1


# --------------------------------------------------------------------- the rules: targets at a formation
def exact(x: float) -> Fraction:
    """C7: a stored number as the exact decimal it was given as (its shortest round-trip text), so equal decimal
    prices, returns and bill proxies compare as equal."""
    return Fraction(Decimal(repr(float(x))))


def ret(fund: Fund, f: Date, back: Date) -> Optional[Fraction]:
    a, b = fund.at(f), fund.at(back)
    if a is None or b is None:
        return None
    return exact(a) / exact(b) - 1


def a1_holds_spy(spy: Fund, per: Period, f: Date, months: int) -> bool:
    """A1: SPY's return price at f above the mean of its return prices at the last `months` formation dates, f
    included. A missing price at any of them is not 'above' (bills). Exact (C7)."""
    pts = [spy.at(per.month_end_back(f, k)) for k in range(months - 1, -1, -1)]
    if any(p is None for p in pts):
        return False
    xs = [exact(p) for p in pts]
    return xs[-1] > sum(xs) / len(xs)


def a2_picks(sectors: Dict[str, Fund], per: Period, f: Date, held: int) -> List[str]:
    """A2: rank by 6- and 12-month return (rank 1 the highest), score = mean rank, the `held` lowest scores.
    Ties: the higher 12-month return, then the code (C5). Sealed: used only as A6's holdings."""
    r6: Dict[str, Fraction] = {}
    r12: Dict[str, Fraction] = {}
    for code, fund in sectors.items():
        x6 = ret(fund, f, per.month_end_back(f, 6))
        x12 = ret(fund, f, per.month_end_back(f, 12))
        if x6 is not None and x12 is not None:
            r6[code], r12[code] = x6, x12
    codes = sorted(r6)
    rank6 = {c: i + 1 for i, c in enumerate(sorted(codes, key=lambda c: (-r6[c], -r12[c], c)))}
    rank12 = {c: i + 1 for i, c in enumerate(sorted(codes, key=lambda c: (-r12[c], c)))}
    order = sorted(codes, key=lambda c: (Fraction(rank6[c] + rank12[c], 2), -r12[c], c))
    return order[:held]


def targets_a1(funds: Dict[str, Fund], per: Period, f: Date, months: int = 10) -> Dict[str, float]:
    return {"SPY": 1.0} if a1_holds_spy(funds["SPY"], per, f, months) else {}


def targets_a3(assets: Dict[str, Fund], per: Period, f: Date, held: int = 3) -> Dict[str, float]:
    r12: Dict[str, Fraction] = {}
    for code, fund in assets.items():
        x = ret(fund, f, per.month_end_back(f, 12))
        if x is not None:
            r12[code] = x
    top = sorted(r12, key=lambda c: (-r12[c], c))[:held]
    proxy = per.bill_proxy_12(f)
    out: Dict[str, float] = {}
    for c in top:
        if r12[c] >= proxy:                                  # a slot below the proxy holds bills
            out[c] = out.get(c, 0.0) + 1.0 / held
    return out


def targets_a5(funds: Dict[str, Fund], per: Period, f: Date, target: float = 0.12) -> Dict[str, float]:
    spy = funds["SPY"]
    i = per.cal.index[f]
    days = per.cal.sessions[i - 63:i + 1]
    if len(days) != 64:
        raise Stop(f"SPY has fewer than 63 returns before {f}")
    px = [spy.at(d) for d in days]
    if any(p is None for p in px):
        raise Stop(f"SPY lacks a valid observation in the 63 sessions to {f}")
    xs = [exact(p) for p in px]
    rs = [xs[k] / xs[k - 1] - 1 for k in range(1, 64)]               # C7: exact returns, mean and variance
    mean = sum(rs, Fraction(0)) / len(rs)
    var = sum(((x - mean) ** 2 for x in rs), Fraction(0)) / (len(rs) - 1) * TRADING_DAYS
    cap = exact(target) ** 2
    if var <= cap:                                                   # at or under the target: fully invested
        return {"SPY": 1.0}
    return {"SPY": min(1.0, float(exact(target)) / math.sqrt(float(var)))}


def targets_a6(funds: Dict[str, Fund], sectors: Dict[str, Fund], per: Period, f: Date, months: int = 10) -> Dict[str, float]:
    if not a1_holds_spy(funds["SPY"], per, f, months):
        return {}
    picks = a2_picks(sectors, per, f, 3)
    return {c: 1.0 / 3 for c in picks}


def targets_ew(group: Dict[str, Fund], per: Period, f: Date, months_back: int) -> Dict[str, float]:
    """An equal-weight comparator of the funds eligible at f (EW_ASSETS: those A3 can rank)."""
    ok = [c for c, fund in group.items() if ret(fund, f, per.month_end_back(f, months_back)) is not None]
    return {c: 1.0 / len(ok) for c in ok} if ok else {}


# --------------------------------------------------------------------- the book
class Result:
    def __init__(self, name: str):
        self.name = name
        self.wealth: List[Tuple[Date, float]] = []
        self.cost_items: List[float] = []
        self.notional_items: List[float] = []
        self.trades = 0                                      # scheduled rebalances
        self.executed = 0                                    # rebalances that traded
        self.unfilled = 0
        self.unfilled_weight = 0.0
        self.locked = 0
        self.locked_weight = 0.0
        self.holdings: List[Tuple[Date, Dict[str, float], Dict[str, float]]] = []   # (formation, targets, actual)

    @property
    def costs(self) -> float:
        return math.fsum(self.cost_items)

    @property
    def notional(self) -> float:
        return math.fsum(self.notional_items)


EXECUTED_TOLERANCE = 1e-12          # a rebalance whose notional is below this share of wealth is counted as not executed


def total(cash: float, vals: Dict[str, float]) -> float:
    return math.fsum([cash] + [vals[c] for c in sorted(vals)])


def simulate(name: str, funds: Dict[str, Fund], per: Period, targets: Dict[Date, Dict[str, float]],
             rate: float, hold_from_first_trade: Optional[str] = None) -> Result:
    """Daily wealth at closes, net of costs. Every series starts at 1 in bills at per.start.

    targets: formation date -> {fund: weight}; the rest is bills. hold_from_first_trade: a fund bought at the first
    trade close with no cost and held throughout (the SPY comparator)."""
    res = Result(name)
    cash, vals = 1.0, {}                                    # vals: fund -> value
    last: Dict[str, float] = {}
    res.wealth.append((per.start, 1.0))
    first_trade = min(per.trades)
    for d in per.days:
        cash *= 1.0 + per.bill_daily[d]
        for c in sorted(vals):
            p = funds[c].at(d)
            if p is not None:
                vals[c] *= p / last[c]
                last[c] = p
        if hold_from_first_trade is not None:
            if d == first_trade:
                p = funds[hold_from_first_trade].at(d)
                if p is None:
                    raise Stop(f"{hold_from_first_trade} has no executable price at the first trade")
                vals[hold_from_first_trade], last[hold_from_first_trade], cash = cash, p, 0.0
        elif d in per.trades:
            f = per.trades[d]
            cash, vals, last = rebalance(res, funds, d, targets.get(f, {}), cash, vals, last, rate)
            w = total(cash, vals)
            res.holdings.append((f, dict(targets.get(f, {})), {c: v / w for c, v in sorted(vals.items())}))
        res.wealth.append((d, total(cash, vals)))
    return res


def rebalance(res: Result, funds: Dict[str, Fund], d: Date, tgt: Dict[str, float], cash: float,
              vals: Dict[str, float], last: Dict[str, float], rate: float):
    """Registry 'execution': targets apply to available wealth; a fund with no executable price is not traded."""
    w = total(cash, vals)
    locked = {c: v for c, v in sorted(vals.items()) if funds[c].at(d) is None}
    avail = w - math.fsum(locked.values())
    new: Dict[str, float] = {}
    for c, v in locked.items():                              # stays as it is, finances nothing
        if tgt.get(c, 0.0) <= 0:
            res.locked += 1
            res.locked_weight += v / w
        new[c] = v
    for c, wt in sorted(tgt.items()):
        if wt <= 0 or c in locked:
            continue
        if funds[c].at(d) is None:                           # an unfilled purchase stays in bills
            res.unfilled += 1
            res.unfilled_weight += wt * avail / w
            continue
        new[c] = wt * avail
    notional = math.fsum(abs(new.get(c, 0.0) - vals.get(c, 0.0)) for c in sorted(set(vals) | set(new)) if c not in locked)
    cost = rate * notional
    scale = 1.0 - cost / avail if avail > 0 else 1.0         # C1: available positions and bills only
    invested = math.fsum(v for c, v in sorted(new.items()) if c not in locked)
    out = {c: (v if c in locked else v * scale) for c, v in new.items() if v > 0}
    cash = (avail - invested) * scale
    res.cost_items.append(cost)
    res.notional_items.append(notional / w)
    res.trades += 1
    if notional / w > EXECUTED_TOLERANCE:                    # reporting only: dust is not a trade
        res.executed += 1
    newlast = {c: (last[c] if c in locked else funds[c].at(d)) for c in out}
    return cash, out, newlast


# --------------------------------------------------------------------- the figures
def max_drawdown(wealth: Sequence[Tuple[Date, float]], lo: Optional[Date] = None, hi: Optional[Date] = None) -> float:
    peak, mdd = None, 0.0
    for d, v in wealth:
        if (lo and d < lo) or (hi and d > hi):
            continue
        peak = v if peak is None or v > peak else peak
        mdd = max(mdd, 1.0 - v / peak)
    return mdd


def at_or_before(wealth: Sequence[Tuple[Date, float]], d: Date) -> float:
    out = None
    for x, v in wealth:
        if x > d:
            break
        out = v
    if out is None:
        raise Stop(f"no wealth on or before {d}")
    return out


def cagr(w_end: float, months: int) -> float:
    return w_end ** (12.0 / months) - 1.0                     # C4


def monthly_returns(res: Result, per: Period) -> List[float]:
    out, prev = [], 1.0
    for (y, m) in per.months:
        cur = at_or_before(res.wealth, per.cal.end_of(y, m))
        out.append(cur / prev - 1.0)
        prev = cur
    return out


def annual_returns(res: Result, per: Period, years: Sequence[int]) -> Dict[int, float]:
    return {y: at_or_before(res.wealth, per.cal.end_of(y, 12)) / at_or_before(res.wealth, per.cal.end_of(y - 1, 12)) - 1.0
            for y in years}


def figures(res: Result, per: Period, years: Sequence[int]) -> Dict[str, Any]:
    months = len(per.months)
    mr = monthly_returns(res, per)
    mean = sum(mr) / len(mr)
    vol = math.sqrt(sum((x - mean) ** 2 for x in mr) / (len(mr) - 1)) * math.sqrt(12)
    falls = [res.wealth[k][1] / res.wealth[k - 1][1] - 1.0 for k in range(1, len(res.wealth))]
    w_end = res.wealth[-1][1]
    return {"cagr": cagr(w_end, months), "final_wealth": w_end, "vol_monthly_ann": vol,
            "max_drawdown": max_drawdown(res.wealth), "largest_daily_fall": min(falls),
            "turnover_per_year": res.notional / (months / 12.0), "costs_paid": res.costs,
            "rebalances_scheduled": res.trades, "rebalances_executed": res.executed,
            "months_in_bills": sum(1 for _f, _t, act in res.holdings if not any(v > 0 for v in act.values())),
            "annual": {str(y): v for y, v in annual_returns(res, per, years).items()},
            "unfilled_purchases": res.unfilled, "unfilled_weight": res.unfilled_weight,
            "locked_sales": res.locked, "locked_weight": res.locked_weight}


def window(res: Result, per: Period, first: Tuple[int, int], last: Tuple[int, int]) -> Dict[str, float]:
    """Growth and drawdown over the months first..last (each half; the months after a rule's source year)."""
    py, pm = add_months(first[0], first[1], -1)
    lo, hi = per.cal.end_of(py, pm), per.cal.end_of(*last)
    n = (last[0] * 12 + last[1]) - (first[0] * 12 + first[1]) + 1
    g = at_or_before(res.wealth, hi) / at_or_before(res.wealth, lo)
    return {"months": n, "cagr": cagr(g, n), "max_drawdown": max_drawdown(res.wealth, lo, hi)}


# --------------------------------------------------------------------- the gate
DECIMALS = 12                                               # C6


def diff(a: float, b: float) -> float:
    """a - b rounded to 12 decimal places (C6): equality never satisfies a strict inequality."""
    return round(a - b, DECIMALS)


def protection_gate(rule: Dict[str, Any], spy: Dict[str, Any], bills: Dict[str, Any], years: Sequence[int]) -> Dict[str, Any]:
    worst = sorted(years, key=lambda y: (round(spy["annual"][str(y)], DECIMALS), y))[:5]   # C6: equal -> earlier year
    beat = [y for y in worst if diff(rule["annual"][str(y)], spy["annual"][str(y)]) > 0]
    out = {
        "growth": diff(rule["cagr"], spy["cagr"] - 0.01) >= 0,
        "drawdown": diff(0.60 * spy["max_drawdown"], rule["max_drawdown"]) >= 0,
        "worst_years": len(beat) >= 4,
        "bills": diff(rule["cagr"], bills["cagr"]) > 0,
        "worst_years_list": worst, "worst_years_beaten": beat,
        "growth_margin": rule["cagr"] - (spy["cagr"] - 0.01),
        "drawdown_ratio": (rule["max_drawdown"] / spy["max_drawdown"]) if spy["max_drawdown"] > 0 else None,
    }
    out["meets"] = out["growth"] and out["drawdown"] and out["worst_years"] and out["bills"]
    return out


def verdict(base: Dict[str, Any], stress: Dict[str, Any], neighbours: Sequence[Dict[str, Any]],
            spy_mdd: float) -> Tuple[str, str]:
    if not base["meets"]:
        failed = [k for k in ("growth", "drawdown", "worst_years", "bills") if not base[k]]
        return "fail", "base case: " + ", ".join(failed)
    if not (stress["growth"] and stress["drawdown"] and stress["worst_years"]):
        failed = [k for k in ("growth", "drawdown", "worst_years") if not stress[k]]
        return "fail", "cost stress veto: " + ", ".join(failed)
    for nb in neighbours:
        if not diff(spy_mdd, nb["max_drawdown"]) > 0:
            return "fail", f"neighbour veto: {nb['setting']}"
    return "pass", "base case meets the four conditions; no veto applies"


# --------------------------------------------------------------------- one run of the four rules
def full_years(per: Period) -> List[int]:
    first = per.months[0][0]
    last = per.months[-1][0] - (0 if per.months[-1][1] == 12 else 1)
    return list(range(first, last + 1))


def build_targets(funds: Dict[str, Fund], reg: Dict[str, Any], per: Period) -> Dict[str, Dict[Date, Dict[str, float]]]:
    sectors = {c: funds[c] for c in reg["track_a"]["sector_funds"]}
    assets = {c: funds[c] for c in reg["track_a"]["asset_funds"]}
    rules = reg["rules"]
    out: Dict[str, Dict[Date, Dict[str, float]]] = {}

    def each(fn: Callable[[Date], Dict[str, float]]) -> Dict[Date, Dict[str, float]]:
        return {f: fn(f) for f in per.formations}

    out["A1"] = each(lambda f: targets_a1(funds, per, f, 10))
    for m in rules["A1"]["neighbours"]["months"]:
        out[f"A1@months={m}"] = each(lambda f, m=m: targets_a1(funds, per, f, m))
    out["A3"] = each(lambda f: targets_a3(assets, per, f, 3))
    for h in rules["A3"]["neighbours"]["held"]:
        out[f"A3@held={h}"] = each(lambda f, h=h: targets_a3(assets, per, f, h))
    out["A5"] = each(lambda f: targets_a5(funds, per, f, 0.12))
    for t in rules["A5"]["neighbours"]["target"]:
        out[f"A5@target={t}"] = each(lambda f, t=t: targets_a5(funds, per, f, t))
    out["A6"] = each(lambda f: targets_a6(funds, sectors, per, f, 10))
    for m in rules["A6"]["neighbours"]["months"]:
        out[f"A6@months={m}"] = each(lambda f, m=m: targets_a6(funds, sectors, per, f, m))
    out["EW_ASSETS"] = each(lambda f: targets_ew(assets, per, f, 12))
    return out


def run_rules(funds: Dict[str, Fund], reg: Dict[str, Any], per: Period) -> Dict[str, Any]:
    """Every figure the gate and the report use. Never A2's or A4's."""
    base_rate, stress_rate = reg["costs"]["base_per_side"], reg["costs"]["stress_per_side"]
    years = full_years(per)
    tg = build_targets(funds, reg, per)
    spy_res = simulate("SPY", funds, per, {}, 0.0, hold_from_first_trade="SPY")
    bills_res = simulate("BILLS", funds, per, {}, 0.0)
    spy = figures(spy_res, per, years)
    bills = figures(bills_res, per, years)
    halves = reg["calendar"]["halves"]
    h1 = (tuple(int(x) for x in halves["first"][0].split("-")), tuple(int(x) for x in halves["first"][1].split("-")))
    h2 = (tuple(int(x) for x in halves["second"][0].split("-")), tuple(int(x) for x in halves["second"][1].split("-")))
    last_m = per.months[-1]
    out: Dict[str, Any] = {"SPY": dict(spy, halves=[window(spy_res, per, *h1), window(spy_res, per, *h2)]),
                           "BILLS": {"cagr": bills["cagr"], "final_wealth": bills["final_wealth"]}, "rules": {}}
    ew = figures(simulate("EW_ASSETS", funds, per, tg["EW_ASSETS"], base_rate), per, years)
    out["EW_ASSETS"] = ew
    impact = observation_impact(funds, reg, per, tg, base_rate)
    out["valid_observation_impact"] = impact
    out["EW_ASSETS"]["valid_observation_impact"] = impact["EW_ASSETS"]
    for k in ("SPY", "BILLS"):
        out[k]["valid_observation_impact"] = {"eligibility": 0, "targets": 0, "holdings": 0, "exits": 0}
    for rid in PROTECTION:
        rule = reg["rules"][rid]
        base_res = simulate(rid, funds, per, tg[rid], base_rate)
        base = figures(base_res, per, years)
        stress = figures(simulate(rid + "@stress", funds, per, tg[rid], stress_rate), per, years)
        nbs = []
        for key, vals in rule["neighbours"].items():
            for v in vals:
                name = f"{rid}@{key}={v}"
                nb = figures(simulate(name, funds, per, tg[name], base_rate), per, years)
                nbs.append({"setting": f"{key}={v}", "cagr": nb["cagr"], "max_drawdown": nb["max_drawdown"],
                            "vol_monthly_ann": nb["vol_monthly_ann"]})
        g_base = protection_gate(base, spy, bills, years)
        g_stress = protection_gate(stress, spy, bills, years)
        v, why = verdict(g_base, g_stress, nbs, spy["max_drawdown"])
        src = int(rule["source_year"])
        after = window(base_res, per, (src + 1, 1), last_m) if (src + 1, 1) <= last_m else None
        spy_after = window(spy_res, per, (src + 1, 1), last_m) if after else None
        rep = {"name": rule["name"], "route": rule["route"], "comparator": rule["comparator"],
               "base": base, "gate": g_base, "stress": {"cagr": stress["cagr"], "max_drawdown": stress["max_drawdown"],
                                                        "costs_paid": stress["costs_paid"], "gate": g_stress},
               "neighbours": nbs, "verdict": v, "reason": why,
               "halves": [window(base_res, per, *h1), window(base_res, per, *h2)],
               "after_source_year": {"rule": after, "SPY": spy_after, "from": f"{src + 1}-01"},
               "holdings": [[iso(f), t, a] for f, t, a in base_res.holdings]}
        if rid == "A3":
            rep["reported_against"] = {"EW_ASSETS": {"cagr": ew["cagr"], "max_drawdown": ew["max_drawdown"]}}
        if rid == "A6":
            rep["reported_against"] = {"A2": "withheld until the joint run (registry 1.0.4, staging, step 4)"}
        rep["valid_observation_impact"] = impact[rid]
        out["rules"][rid] = rep
    return out


def _eligibility(funds: Dict[str, Fund], reg: Dict[str, Any], per: Period, f: Date) -> Dict[str, Any]:
    """What each rule may use at f: A1 and A5 a SPY history, A3 and EW_ASSETS the asset funds with a 12-month return,
    A6 the A1 history and the sector funds A2 may rank (A2 itself is never reported)."""
    spy = funds["SPY"]
    a1 = all(spy.at(per.month_end_back(f, k)) is not None for k in range(10))
    i = per.cal.index[f]
    a5 = i >= 63 and all(spy.at(d) is not None for d in per.cal.sessions[i - 63:i + 1])
    assets = {c for c in reg["track_a"]["asset_funds"] if ret(funds[c], f, per.month_end_back(f, 12)) is not None}
    sectors = {c for c in reg["track_a"]["sector_funds"]
               if ret(funds[c], f, per.month_end_back(f, 6)) is not None and ret(funds[c], f, per.month_end_back(f, 12)) is not None}
    return {"A1": {"SPY"} if a1 else set(), "A5": {"SPY"} if a5 else set(), "A3": assets, "EW_ASSETS": assets,
            "A6": ({"SPY"} if a1 else set()) | sectors}


def observation_impact(funds: Dict[str, Fund], reg: Dict[str, Any], per: Period, tg: Dict[str, Dict[Date, Dict[str, float]]],
                       rate: float) -> Dict[str, Dict[str, int]]:
    """Registry 'observations.report': against counting every stored bar (any volume), how many eligibility decisions
    (formation x fund), targets (formations), actual holdings (trades) and exits the valid-observation definition
    changes, per rule and EW_ASSETS. Funds have no exits: 0."""
    stored = {c: Fund(c, f.rows, stored=True) for c, f in funds.items()}
    tg_stored = build_targets(stored, reg, per)
    keys = ("A1", "A3", "A5", "A6", "EW_ASSETS")
    out = {k: {"eligibility": 0, "targets": 0, "holdings": 0, "exits": 0} for k in keys}
    for f in per.formations:
        e1, e2 = _eligibility(funds, reg, per, f), _eligibility(stored, reg, per, f)
        for k in keys:
            out[k]["eligibility"] += len(e1[k] ^ e2[k])
            out[k]["targets"] += int(tg[k][f] != tg_stored[k][f])
    for k in keys:
        a = simulate(k, funds, per, tg[k], rate).holdings
        b = simulate(k + "@stored", stored, per, tg_stored[k], rate).holdings
        for (_f1, _t1, h1), (_f2, _t2, h2) in zip(a, b):
            if set(h1) != set(h2) or any(abs(h1[c] - h2[c]) > 1e-9 for c in h1):
                out[k]["holdings"] += 1
    return out


# --------------------------------------------------------------------- the check (no return is computed)
def fund_digest(funds: Dict[str, Fund], upto: Optional[Date] = None) -> str:
    """The rows the period reads (dates up to `upto`): a later bar does not change a reviewed vintage."""
    h = hashlib.sha256()
    for code in sorted(funds):
        for r in funds[code].rows:
            d = parse_date(r["date"])
            if upto is not None and d > upto:
                continue
            h.update(f"{code},{d},{r.get('close')!r},{r.get('adj_close')!r},{r.get('volume')!r}\n".encode())
    return h.hexdigest()


def bill_digest(bills: Bills, upto: Optional[Date] = None) -> str:
    h = hashlib.sha256()
    for d, y in bills.quotes.items():
        if upto is not None and d > upto:
            continue
        h.update(f"{d},{y!r}\n".encode())
    return h.hexdigest()


REVIEW_TESTS = ("test_track_a_review_1286.py", "test_track_a_signal_review.py", "test_track_a_archive_review.py",
                "test_track_a_recheck_f7906a4a.py", "test_track_a_completion_c58.py")


def code_digests() -> Dict[str, str]:
    """The script, its own tests and ChatGPT's review suites, each bound by SHA-256 into the accepted report."""
    review = hashlib.sha256("".join(f"{n}:{sha_file(ROOT / 'tests' / n)}\n" for n in REVIEW_TESTS).encode()).hexdigest()
    return {"script_sha256": sha_file(Path(__file__).resolve()),
            "tests_sha256": sha_file(ROOT / "tests" / "test_research_track_a.py"),
            "review_tests_sha256": review}


MIN_VALID = 253                    # the registry's eligibility count of valid observations


def check_fund(fund: Fund, cal: Calendar, end: Date) -> Dict[str, Any]:
    dates = [parse_date(r["date"]) for r in fund.rows]
    dup = len(dates) - len(set(dates))
    outside = sum(1 for d in set(dates) if d not in cal.index)
    zero_vol = sum(1 for r in fund.rows if not valid(r))
    bad_adj = [iso(parse_date(r["date"])) for r in fund.rows
               if parse_date(r["date"]) <= end and executable(r) and not valid(r)]
    valid_to_end = sum(1 for d in fund.valid_dates if d <= end)
    rep: Dict[str, Any] = {"rows": len(fund.rows), "valid": len(fund.valid_dates), "valid_to_period_end": valid_to_end,
                           "not_valid": zero_vol,
                           "duplicates": dup, "outside_calendar": outside,
                           "executable_without_adjusted_close": len(bad_adj), "adjustment_defects": bad_adj[:20],
                           "first_valid": iso(fund.valid_dates[0]) if fund.valid_dates else None,
                           "last_valid": iso(fund.valid_dates[-1]) if fund.valid_dates else None}
    runs: List[Tuple[Date, int]] = []
    if fund.valid_dates:
        span = [d for d in cal.sessions if fund.valid_dates[0] <= d <= end]
        k, run_start = 0, None
        for d in span:
            if fund.at(d) is None:
                if run_start is None:
                    run_start, k = d, 0
                k += 1
            elif run_start is not None:
                runs.append((run_start, k))
                run_start = None
        if run_start is not None:
            runs.append((run_start, k))
    rep["missing_sessions"] = sum(n for _d, n in runs)
    rep["longest_missing_run"] = max((n for _d, n in runs), default=0)
    rep["missing_runs_3_or_more"] = [[iso(d), n] for d, n in runs if n >= 3]
    jumps, ratio = [], []
    prev: Optional[Tuple[Date, Dict[str, Any]]] = None
    for r in fund.rows:
        if not valid(r):
            continue
        d = parse_date(r["date"])
        if prev is not None:
            a0, a1 = float(prev[1]["adj_close"]), float(r["adj_close"])
            x = a1 / a0 - 1.0
            if abs(x) > 0.20:
                jumps.append([iso(d), round(x, 6)])
            q0 = float(prev[1]["adj_close"]) / float(prev[1]["close"])
            q1 = float(r["adj_close"]) / float(r["close"])
            if abs(q1 / q0 - 1.0) > 0.15:
                ratio.append([iso(d), round(q1 / q0 - 1.0, 6)])
        prev = (d, r)
    rep["daily_moves_over_20pct"] = jumps
    rep["adjustment_steps_over_15pct"] = ratio
    rep["ok"] = (dup == 0 and outside == 0 and rep["longest_missing_run"] < GAP_STOP
                 and valid_to_end >= MIN_VALID                       # counted through the reviewed period only
                 and not bad_adj)                                    # a traded day without a return price is a defect
    return rep


def check_report(funds: Dict[str, Fund], bills: Bills, provider: Bills, reg: Dict[str, Any],
                 tests_passed: bool, made_at: _dt.datetime,
                 receipts: Optional[Dict[str, Dict[str, Any]]] = None) -> Dict[str, Any]:
    cal = Calendar(funds["SPY"].rows)
    first, last = reg["calendar"]["months"]["first"], reg["calendar"]["months"]["last"]
    ly, lm = (int(x) for x in last.split("-"))
    end = cal.end_of(ly, lm)
    rep: Dict[str, Any] = {"made_at": made_at.strftime("%Y-%m-%dT%H:%M:%SZ"), "script_version": __version__,
                           "sessions": len(cal.sessions), "funds": {}, "blocks": []}
    for code in sorted(funds):
        rep["funds"][code] = check_fund(funds[code], cal, end)
        if receipts is not None:
            rc = receipts.get(code)
            if rc is None:
                rep["funds"][code]["ok"] = False
                rep["funds"][code]["receipt"] = None                 # absent, incomplete or inconsistent
                rep["blocks"].append(f"fund {code}")
                continue
            got = {"rows": len(funds[code].rows),
                   "first": iso(parse_date(funds[code].rows[0]["date"])) if funds[code].rows else None,
                   "last": iso(parse_date(funds[code].rows[-1]["date"])) if funds[code].rows else None}
            want = {"rows": rc.get("bars"), "first": rc.get("first_date"), "last": rc.get("last_date")}
            rep["funds"][code]["receipt"] = want
            if got != {k: (int(v) if k == "rows" and v is not None else (str(v)[:10] if v is not None else None))
                       for k, v in want.items()}:
                rep["funds"][code]["ok"] = False
                rep["funds"][code]["receipt_mismatch"] = got
        if not rep["funds"][code]["ok"]:
            rep["blocks"].append(f"fund {code}")
    # every SPY session a lookback reads: 63 returns before the first formation, the month ends 12 months before it
    fy0, fm0 = (int(x) for x in first.split("-"))
    first_f = cal.end_of(*add_months(fy0, fm0, -1))
    i0 = cal.index[first_f]
    lb_start = min(cal.sessions[max(i0 - 64, 0)], cal.end_of(*add_months(first_f.year, first_f.month, -12)))
    spy_need = [d for d in cal.sessions if lb_start <= d <= end]
    spy_missing = [iso(d) for d in spy_need if funds["SPY"].at(d) is None]
    rep["spy_lookback"] = {"from": iso(lb_start), "to": iso(end), "sessions": len(spy_need), "missing": spy_missing[:20],
                           "missing_count": len(spy_missing)}
    if spy_missing or i0 < 64:
        rep["blocks"].append("SPY lookback")
    fy, fm = (int(x) for x in first.split("-"))
    need: List[Date] = []                                    # every month end a bill quote is read for
    y, m = add_months(fy, fm, -13)
    while (y, m) <= add_months(ly, lm, -1):
        need.append(cal.end_of(y, m))
        y, m = add_months(y, m, 1)
    quotes, flagged, missing, nonpositive = [], [], [], []
    for d in need:
        try:
            q, yv = bills.at(d)
        except Stop:
            missing.append(iso(d))
            continue
        row = {"month_end": iso(d), "quote_date": iso(q), "yield": yv}
        if not 1 + exact(yv) / 1200 > 0:
            nonpositive.append(iso(q))
        pv = provider.quotes.get(q)
        row["provider"] = pv
        if pv is None or abs(pv - yv) > 0.01 + 1e-12:
            flagged.append(row)
        quotes.append(row)
    rep["bills"] = {"needed": len(need), "found": len(quotes), "missing": missing, "provider_differs_or_absent": flagged,
                    "nonpositive_monthly_factor": nonpositive,
                    "quotes": quotes, "first_needed": iso(need[0]), "last_needed": iso(need[-1])}
    if missing or nonpositive:
        rep["blocks"].append("bills")
    rep["implementation"] = {"tests": "tests/test_research_track_a.py", "passed": bool(tests_passed)}
    if not tests_passed:
        rep["blocks"].append("implementation")
    last_needed = need[-1]
    rep["digests"] = {"funds": fund_digest(funds, end), "bills": bill_digest(bills, last_needed),
                      "provider": bill_digest(provider, last_needed)}
    rep["period_end"], rep["bills_last_needed"] = iso(end), iso(last_needed)
    rep["status"] = "pass" if not rep["blocks"] else "fail"
    return rep


# --------------------------------------------------------------------- the registry, 1.0.3 and 1.0.4
UNCHANGED_EXCEPT = ("version", "amended_on", "status", "authority", "amendments", "before_the_run", "staging")


def load_registries(path: Path = REGISTRY_PATH, next_path: Path = REGISTRY_NEXT_PATH,
                    pins: Tuple[str, str] = (REGISTRY_SHA256, REGISTRY_NEXT_SHA256)) -> Tuple[Dict[str, Any], str, str]:
    """(registry 1.0.4, SHA-256 of 1.0.3, SHA-256 of 1.0.4). Any other bytes stop; 1.0.4 must equal 1.0.3 in every
    part but the amendment record and the order of the runs."""
    old, old_sha = load_json(path)
    new, new_sha = load_json(next_path)
    if old_sha != pins[0]:
        raise Stop("the registry 1.0.3 file is not the pinned one")
    if new_sha != pins[1]:
        raise Stop("the registry 1.0.4 file is not the pinned one")
    check_amendment(old, old_sha, new)
    return new, old_sha, new_sha


def check_amendment(old: Dict[str, Any], old_sha: str, new: Dict[str, Any]) -> None:
    if old.get("version") != "1.0.3" or new.get("version") != "1.0.4":
        raise Stop("the registry versions are not 1.0.3 and 1.0.4")
    last = (new.get("amendments") or [{}])[-1]
    if last.get("version") != "1.0.4" or last.get("replaces_sha256") != old_sha or not last.get("before_the_first_return"):
        raise Stop("1.0.4 does not record that it replaces this 1.0.3 before the first return")
    if new.get("amendments")[:-1] != old.get("amendments") or new.get("authority")[:len(old["authority"])] != old["authority"]:
        raise Stop("1.0.4 does not keep 1.0.3's amendment record")
    for k in set(old) | set(new):
        if k in UNCHANGED_EXCEPT:
            continue
        if old.get(k) != new.get(k):
            raise Stop(f"1.0.4 changes '{k}', which only a new registry may change")
    if set(old) - set(new):
        raise Stop("1.0.4 drops a section of 1.0.3")
    st = new.get("staging") or {}
    if set(st.get("protection_first") or []) != set(PROTECTION):
        raise Stop("the staging section does not name the four Protection rules")
    if set(st.get("sealed") or {}) != set(SEALED):
        raise Stop("the staging section does not seal A2 and A4")


def accepted_check(acceptance: Dict[str, Any]) -> Optional[str]:
    sha = str((acceptance or {}).get("accepted") or "")
    return sha if re.fullmatch(r"[0-9a-f]{64}", sha) else None


# --------------------------------------------------------------------- BigQuery
def sql_fund_bars(project: str, dataset: str, codes: Sequence[str]) -> str:
    for c in codes:
        if not re.fullmatch(r"[A-Z]{2,5}", c):
            raise ValueError("a fund code is not plain")
    arr = ", ".join(f"'{c}.US'" for c in codes)
    return f"""WITH ok AS (
  SELECT symbol, ARRAY_AGG(fetch_id ORDER BY fetched_at DESC, fetch_id DESC LIMIT 1)[OFFSET(0)] AS fetch_id
  FROM `{project}.{dataset}.research_fetches` WHERE track = 'fund' AND status = 'ok' AND symbol IN ({arr})
  GROUP BY symbol)
SELECT b.symbol, CAST(b.date AS STRING) AS date, b.close, b.adj_close, b.volume,
  fe.bars AS receipt_bars, CAST(fe.first_date AS STRING) AS receipt_first, CAST(fe.last_date AS STRING) AS receipt_last
FROM `{project}.{dataset}.research_fund_bars` b JOIN ok USING (symbol, fetch_id)
JOIN `{project}.{dataset}.research_fetches` fe ON fe.symbol = b.symbol AND fe.fetch_id = b.fetch_id
ORDER BY b.symbol, b.date"""


def sql_bills(project: str, dataset: str, part: str, source: str) -> str:
    if part not in ("bills_treasury", "bills_provider") or source not in ("treasury", "provider"):
        raise ValueError("unknown bill part")
    return f"""WITH ok AS (
  SELECT key, ARRAY_AGG(fetch_id ORDER BY fetched_at DESC, fetch_id DESC LIMIT 1)[OFFSET(0)] AS fetch_id
  FROM `{project}.{dataset}.research_reference_fetches` WHERE part = '{part}' AND status = 'ok' GROUP BY key)
SELECT CAST(r.date AS STRING) AS date, r.coupon
FROM `{project}.{dataset}.research_bill_rates` r JOIN ok ON r.fetch_id = ok.fetch_id
WHERE r.source = '{source}' AND r.tenor = '4WK' AND r.coupon IS NOT NULL
ORDER BY r.date"""


def bills_from(rows: Iterable[Dict[str, Any]]) -> Bills:
    q: Dict[Date, float] = {}
    for r in rows:
        d, v = parse_date(r["date"]), float(r["coupon"])
        if d in q and q[d] != v:
            raise Stop(f"two bill yields for {d}")
        q[d] = v
    return Bills(q)


def receipts_from(rows: Iterable[Dict[str, Any]]) -> Dict[str, Optional[Dict[str, Any]]]:
    """The accepted fetch's receipt of each fund (rows, first and last date), judged fund by fund: a fund whose rows
    carry no receipt, an incomplete one or two different ones has None, and the check blocks that fund."""
    seen: Dict[str, set] = {}
    for r in rows:
        code = str(r["symbol"]).split(".")[0]
        seen.setdefault(code, set()).add((r.get("receipt_bars"), r.get("receipt_first"), r.get("receipt_last")))
    out: Dict[str, Optional[Dict[str, Any]]] = {}
    for code, vals in seen.items():
        if len(vals) != 1 or any(v is None for v in next(iter(vals))):
            out[code] = None
            continue
        b, f, l = next(iter(vals))
        out[code] = {"bars": b, "first_date": f, "last_date": l}
    return out


def funds_from(rows: Iterable[Dict[str, Any]], codes: Sequence[str]) -> Dict[str, Fund]:
    by: Dict[str, List[Dict[str, Any]]] = {c: [] for c in codes}
    for r in rows:
        c = str(r["symbol"]).split(".")[0]
        if c in by:
            by[c].append(r)
    missing = [c for c, rs in by.items() if not rs]
    if missing:
        raise Stop("no accepted bars for " + ", ".join(sorted(missing)))
    return {c: Fund(c, rs) for c, rs in by.items()}


# --------------------------------------------------------------------- tables
def _f(name: str, typ: str, mode: str, desc: str) -> Dict[str, str]:
    return {"name": name, "type": typ, "mode": mode, "description": desc}


_S = "STRING"
SCHEMA_CHECKS = [
    _f("checked_at", "TIMESTAMP", "REQUIRED", "when the report was made (UTC)"),
    _f("status", _S, "REQUIRED", "pass or fail"),
    _f("blocks", _S, "REQUIRED", "what failed, comma separated; empty when none"),
    _f("report", _S, "REQUIRED", "the report as JSON: counts, flags, the formation-date bill quotes; no return"),
    _f("report_sha256", _S, "REQUIRED", "SHA-256 of the report as stored"),
    _f("funds_sha256", _S, "REQUIRED", "digest of the fund bars read"),
    _f("bills_sha256", _S, "REQUIRED", "digest of the Treasury 4-week yields read"),
    _f("provider_sha256", _S, "REQUIRED", "digest of the provider's 4-week yields read"),
    _f("registry_sha256", _S, "REQUIRED", "SHA-256 of config/research_registry_v1.json (1.0.3)"),
    _f("registry_1_0_4_sha256", _S, "REQUIRED", "SHA-256 of config/research_registry_v1_0_4.json"),
    _f("script_sha256", _S, "REQUIRED", "SHA-256 of scripts/research_track_a.py"),
    _f("tests_sha256", _S, "REQUIRED", "SHA-256 of tests/test_research_track_a.py"),
    _f("review_tests_sha256", _S, "REQUIRED", "digest of ChatGPT's review suites (REVIEW_TESTS)"),
    _f("script_version", _S, "REQUIRED", "version of this script"),
    _f("code_commit", _S, "NULLABLE", "the commit the run checked out"),
    _f("run_id", _S, "NULLABLE", "the workflow run"),
]
SCHEMA_RESERVATIONS = [
    _f("reserved_at", "TIMESTAMP", "REQUIRED", "when the row was written (UTC); a reserve row precedes any measurement"),
    _f("kind", _S, "REQUIRED", "reserve (before the measurement) or complete (after the seven rows read back)"),
    _f("reservation", _S, "REQUIRED", "identity of the reservation; the result rows carry it"),
    _f("results_sha256", _S, "NULLABLE", "complete rows: SHA-256 of the seven stored result rows (results_digest())"),
    _f("check_report_sha256", _S, "REQUIRED", "the accepted check report"),
    _f("registry_1_0_4_sha256", _S, "REQUIRED", "SHA-256 of config/research_registry_v1_0_4.json"),
    _f("code_commit", _S, "NULLABLE", "the commit the run checked out"),
    _f("run_id", _S, "NULLABLE", "the workflow run"),
]
SCHEMA_RESULTS = [
    _f("run_at", "TIMESTAMP", "REQUIRED", "when the one run was made (UTC)"),
    _f("reservation", _S, "REQUIRED", "the reservation of the one run (research_track_a_reservations)"),
    _f("rule", _S, "REQUIRED", "A1, A3, A5, A6, or a comparator (SPY, BILLS, EW_ASSETS)"),
    _f("verdict", _S, "NULLABLE", "pass or fail, for a rule"),
    _f("reason", _S, "NULLABLE", "why"),
    _f("figures", _S, "REQUIRED", "JSON: every figure the gate and the report use"),
    _f("check_report_sha256", _S, "REQUIRED", "the accepted check report the run rests on"),
    _f("funds_sha256", _S, "REQUIRED", "digest of the fund bars read"),
    _f("bills_sha256", _S, "REQUIRED", "digest of the bill yields read"),
    _f("registry_sha256", _S, "REQUIRED", "SHA-256 of config/research_registry_v1.json (1.0.3)"),
    _f("registry_1_0_4_sha256", _S, "REQUIRED", "SHA-256 of config/research_registry_v1_0_4.json"),
    _f("script_version", _S, "REQUIRED", "version of this script"),
    _f("code_commit", _S, "NULLABLE", "the commit the run checked out"),
    _f("run_id", _S, "NULLABLE", "the workflow run"),
]
SPEC_CHECKS = (SCHEMA_CHECKS, None, ["status"],
               "Research track A: the fund-bar, bill and implementation checks before any return "
               "(research_track_a.py); append-only")
SPEC_RESULTS = (SCHEMA_RESULTS, None, ["rule"],
                "Research track A: the one run of the four Protection rules (research_track_a.py); append-only")
TABLE_RESERVATIONS = "research_track_a_reservations"
SPEC_RESERVATIONS = (SCHEMA_RESERVATIONS, None, ["reservation"],
                     "Research track A: the reservation of the one run, written before any measurement; append-only")
RESULT_RULES = ("SPY", "BILLS", "EW_ASSETS") + PROTECTION


def summary_check(rep: Dict[str, Any]) -> List[str]:
    lines = [f"track A check {rep['status']}: {len(rep['funds'])} funds, {rep['sessions']} sessions"]
    for code, f in rep["funds"].items():
        lines.append(f"  {code}: valid {f['valid']} of {f['rows']}, first {f['first_valid']}, longest gap "
                     f"{f['longest_missing_run']}, moves>20% {len(f['daily_moves_over_20pct'])}, "
                     f"adjustment steps>15% {len(f['adjustment_steps_over_15pct'])}{'' if f['ok'] else '  BLOCK'}")
    b = rep["bills"]
    lines.append(f"  bills: {b['found']} of {b['needed']} month ends quoted ({b['first_needed']} to {b['last_needed']}); "
                 f"missing {len(b['missing'])}; provider differs or absent {len(b['provider_differs_or_absent'])}")
    lines.append(f"  implementation tests passed: {rep['implementation']['passed']}")
    lines.append(f"  digests: funds {rep['digests']['funds'][:12]}, bills {rep['digests']['bills'][:12]}")
    if rep["blocks"]:
        lines.append("  blocks: " + ", ".join(rep["blocks"]))
    return lines


def summary_run(out: Dict[str, Any]) -> List[str]:
    s = out["SPY"]
    lines = [f"SPY: growth {s['cagr']:.4%} a year, largest fall from a peak {s['max_drawdown']:.2%}; "
             f"bills {out['BILLS']['cagr']:.4%}"]
    for rid, r in out["rules"].items():
        b, g = r["base"], r["gate"]
        ratio = g.get("drawdown_ratio")
        rtxt = f"{ratio:.2f} of SPY's" if isinstance(ratio, (int, float)) else "SPY had no fall"
        lines.append(f"{rid} {r['name']}: {r['verdict'].upper()} ({r['reason']}); growth {b['cagr']:.4%}, "
                     f"largest fall {b['max_drawdown']:.2%} ({rtxt}), worst years beaten "
                     f"{len(g['worst_years_beaten'])} of 5")
    return lines


ROW_FIELDS = ("rule", "verdict", "reason", "figures", "reservation", "check_report_sha256", "funds_sha256",
              "bills_sha256", "registry_sha256", "registry_1_0_4_sha256", "script_version", "code_commit", "run_id")


def _instant(v: Any) -> Optional[float]:
    if v is None:
        return None
    t = str(v).strip()
    if re.fullmatch(r"-?\d+(\.\d+)?(E\d+)?", t):
        return round(float(t), 3)
    t = t.replace(" UTC", "+00:00").replace("Z", "+00:00")
    x = _dt.datetime.fromisoformat(t)
    return round((x if x.tzinfo else x.replace(tzinfo=UTC)).timestamp(), 3)


def _canon(row: Dict[str, Any]) -> str:
    keep = {k: (None if row.get(k) in (None, "") and k in ("verdict", "reason", "code_commit", "run_id") else row.get(k))
            for k in ROW_FIELDS}
    keep["run_at"] = _instant(row.get("run_at"))
    return json.dumps(keep, sort_keys=True, default=str)


def same_rows(back: Sequence[Dict[str, Any]], prepared: Sequence[Dict[str, Any]]) -> bool:
    """R5: the stored rows are exactly the prepared ones - every field, each rule once."""
    if len(back) != len(prepared):
        return False
    return sorted(_canon(r) for r in back) == sorted(_canon(r) for r in prepared)


def results_digest(rows: Sequence[Dict[str, Any]]) -> str:
    """SHA-256 of result rows in their canonical form (every field, the instant of run_at), in sorted order."""
    return hashlib.sha256("\n".join(sorted(_canon(r) for r in rows)).encode("utf-8")).hexdigest()


def _kind(r: Dict[str, Any]) -> str:
    return str(r.get("kind") or "reserve")


def _blank(v: Any) -> Optional[str]:
    return None if v in (None, "") else str(v)


def reservation_rows(query: Callable[[str], List[Dict[str, Any]]], project: str, dataset: str,
                     next_sha: str) -> List[Dict[str, Any]]:
    rows = query(f"SELECT * FROM `{project}.{dataset}.{TABLE_RESERVATIONS}` WHERE registry_1_0_4_sha256 = '{next_sha}'")
    return [r for r in rows if r.get("registry_1_0_4_sha256") == next_sha]


def run_state(query: Callable[[str], List[Dict[str, Any]]], session: Any, project: str, dataset: str, next_sha: str,
              cs: Any, acc: Optional[str] = None) -> str:
    """'empty' (never reserved), 'complete' (one reservation bound to the accepted report, its seven rows, and one
    completion record whose digest the stored rows still hash to), or what needs reconciliation: 'contested' (no
    single reservation, by count, or one bound to another report), 'reserved without results', 'partial',
    'results without a verified completion', 'corrupted' (the stored rows no longer match their completion)."""
    res = (reservation_rows(query, project, dataset, next_sha)
           if asd_table_present(session, project, dataset, TABLE_RESERVATIONS, cs) else [])
    out = (query(f"SELECT * FROM `{project}.{dataset}.{TABLE_RESULTS}` WHERE registry_1_0_4_sha256 = '{next_sha}'")
           if asd_table_present(session, project, dataset, TABLE_RESULTS, cs) else [])
    reserves = [r for r in res if _kind(r) == "reserve"]
    completes = [r for r in res if _kind(r) == "complete"]
    if not res and not out:
        return "empty"
    if len(reserves) != 1:
        return "contested" if reserves else "partial"
    owner = reserves[0].get("reservation")
    if acc is not None and reserves[0].get("check_report_sha256") != acc:
        return "contested"
    if not out:
        return "reserved without results" if not completes else "corrupted"
    rules = sorted(r.get("rule") for r in out)
    if rules != sorted(RESULT_RULES) or any(r.get("reservation") != owner for r in out):
        return "partial"
    if len(completes) != 1 or completes[0].get("reservation") != owner or not completes[0].get("results_sha256"):
        return "results without a verified completion"
    # 1.0.4 (ChatGPT's patch on c58b3c03): the completion and the seven rows are bound to the original reservation's
    # evidence - token, accepted report, registry, commit and workflow run - whatever run retries it.
    claim = reserves[0]
    if len(res) != 2 or claim.get("kind") != "reserve" or claim.get("results_sha256"):
        return "corrupted"
    shared = ("reservation", "check_report_sha256", "registry_1_0_4_sha256", "code_commit", "run_id")
    if any(_blank(row.get(k)) != _blank(claim.get(k)) for row in [completes[0], *out] for k in shared):
        return "corrupted"
    if results_digest(out) != completes[0]["results_sha256"]:
        return "corrupted"
    return "complete"


def verify_accepted(rows: Sequence[Dict[str, Any]], acc: str, current: Dict[str, str]) -> Dict[str, Any]:
    """R4: exactly one stored report; its bytes hash to the accepted SHA-256; it is a pass; and its registry hashes,
    data digests and code digests equal today's, in the report and in the row alike."""
    if len(rows) != 1:
        raise Stop(f"{len(rows)} stored reports carry the accepted SHA-256; exactly one is required")
    row = rows[0]
    text = str(row.get("report") or "")
    if hashlib.sha256(text.encode("utf-8")).hexdigest() != acc or row.get("report_sha256") != acc:
        raise Stop("the stored report's bytes do not hash to the accepted SHA-256")
    rep = json.loads(text)
    if rep.get("status") != "pass" or row.get("status") != "pass" or rep.get("blocks"):
        raise Stop("the accepted report is not a pass")
    seen = {"registry": rep.get("registry_sha256"), "registry_1_0_4": rep.get("registry_1_0_4_sha256"),
            "funds": rep.get("digests", {}).get("funds"), "bills": rep.get("digests", {}).get("bills"),
            "provider": rep.get("digests", {}).get("provider"), "script": rep.get("code", {}).get("script_sha256"),
            "tests": rep.get("code", {}).get("tests_sha256"), "review_tests": rep.get("code", {}).get("review_tests_sha256")}
    cols = {"registry": row.get("registry_sha256"), "registry_1_0_4": row.get("registry_1_0_4_sha256"),
            "funds": row.get("funds_sha256"), "bills": row.get("bills_sha256"), "provider": row.get("provider_sha256"),
            "script": row.get("script_sha256"), "tests": row.get("tests_sha256"),
            "review_tests": row.get("review_tests_sha256")}
    for k, v in current.items():
        if seen.get(k) != v or cols.get(k) != v:
            raise Stop(f"the accepted report's {k} digest differs from today's")
    return rep


def main(argv: Optional[Sequence[str]] = None, session: Any = None,
         now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(UTC)) -> int:
    ap = argparse.ArgumentParser(description="Track A of the research registry: the checks, then the Protection rules.")
    ap.add_argument("mode", choices=("check", "run"))
    ap.add_argument("--write", action="store_true")
    ap.add_argument("--out", default="research_track_a.json")
    args = ap.parse_args(argv)
    if os.environ.get("TFB_RESEARCH_TRACK_A", "on").strip().lower() in ("off", "0", "false", "no"):
        _out("TFB_RESEARCH_TRACK_A is off: nothing was read")
        return 0
    if args.mode == "run" and not args.write:
        _out("stopped: a run without --write measures nothing (track A runs once, recorded); use check")
        return 1
    import archive_market_series as ams    # same folder: the BigQuery session
    import archive_symbol_deep as asd      # same folder: table and load helpers
    import capture_safety as cs            # same folder: a query read in full
    project = os.environ.get("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36")
    dataset = os.environ.get("TFB_BQ_DATASET", "tfb_archive")
    location = os.environ.get("TFB_BQ_LOCATION", "US")
    run_id = os.environ.get("GITHUB_RUN_ID") or None
    commit = os.environ.get("GITHUB_SHA") or None
    try:
        reg, reg_sha, next_sha = load_registries()
        session = session if session is not None else ams.make_session()
        query = lambda sql: cs.query_all(session, project, location, sql, label=QUERY_LABEL)  # noqa: E731
        codes = sorted(set(reg["track_a"]["sector_funds"]) | set(reg["track_a"]["asset_funds"]))
        fund_rows = query(sql_fund_bars(project, dataset, codes))
        funds = funds_from(fund_rows, codes)
        receipts = receipts_from(fund_rows)
        bills = bills_from(query(sql_bills(project, dataset, "bills_treasury", "treasury")))
        provider = bills_from(query(sql_bills(project, dataset, "bills_provider", "provider")))
        now = now_fn()
        tests = os.environ.get("TFB_TRACK_A_TESTS", "").strip().lower() == "passed"
        rep = check_report(funds, bills, provider, reg, tests, now, receipts)
        rep["registry_sha256"], rep["registry_1_0_4_sha256"] = reg_sha, next_sha
        rep["code"] = code_digests()
        current = {"registry": reg_sha, "registry_1_0_4": next_sha, "funds": rep["digests"]["funds"],
                   "bills": rep["digests"]["bills"], "provider": rep["digests"]["provider"],
                   "script": rep["code"]["script_sha256"], "tests": rep["code"]["tests_sha256"],
                   "review_tests": rep["code"]["review_tests_sha256"]}
        if args.mode == "check":
            text = json.dumps(rep, sort_keys=True, separators=(",", ":"))
            Path(args.out).write_bytes(text.encode("utf-8"))           # the file is the hashed bytes, exactly
            sha = hashlib.sha256(text.encode("utf-8")).hexdigest()
            for line in summary_check(rep):
                _out(line)
            _out(f"report sha256 {sha}")
            if args.write:
                asd.ensure_table(session, project, dataset, TABLE_CHECKS, spec=SPEC_CHECKS)
                asd.load(session, project, dataset, location, TABLE_CHECKS, None, [{
                    "checked_at": rep["made_at"], "status": rep["status"], "blocks": ",".join(rep["blocks"]),
                    "report": text, "report_sha256": sha, "funds_sha256": current["funds"],
                    "bills_sha256": current["bills"], "provider_sha256": current["provider"],
                    "registry_sha256": reg_sha, "registry_1_0_4_sha256": next_sha,
                    "script_sha256": current["script"], "tests_sha256": current["tests"],
                    "review_tests_sha256": current["review_tests"],
                    "script_version": __version__, "code_commit": commit, "run_id": run_id}], run_id,
                    schema=SCHEMA_CHECKS, disposition="WRITE_APPEND")
                _out("recorded in " + TABLE_CHECKS)
            return 0 if rep["status"] == "pass" else 1
        # ---- run: once, bound to the accepted report, reserved before any measurement
        acc = accepted_check(load_json(ACCEPT_PATH)[0])
        if acc is None:
            raise Stop("no check report is accepted (config/research_track_a_acceptance_v1.json): nothing is measured")
        if rep["status"] != "pass":
            raise Stop("today's check does not pass: nothing is measured")
        verify_accepted(query(f"SELECT * FROM `{project}.{dataset}.{TABLE_CHECKS}` WHERE report_sha256 = '{acc}'"),
                        acc, current)
        state = run_state(query, session, project, dataset, next_sha, cs, acc)
        if state == "complete":
            _out("track A has already run under registry 1.0.4 and its seven rows verify: nothing to do")
            return 0
        if state != "empty":
            raise Stop(f"track A under registry 1.0.4 is {state}: reconcile it; nothing is measured again")
        reservation = "ta-" + now.strftime("%Y%m%dT%H%M%SZ") + "-" + hashlib.sha256(os.urandom(16)).hexdigest()[:8]
        stamp = now.strftime("%Y-%m-%dT%H:%M:%SZ")
        asd.ensure_table(session, project, dataset, TABLE_RESERVATIONS, spec=SPEC_RESERVATIONS)
        claim = {"reserved_at": stamp, "kind": "reserve", "reservation": reservation, "results_sha256": None,
                 "check_report_sha256": acc, "registry_1_0_4_sha256": next_sha, "code_commit": commit,
                 "run_id": run_id}
        asd.load(session, project, dataset, location, TABLE_RESERVATIONS, None, [claim], run_id,
                 schema=SCHEMA_RESERVATIONS, disposition="WRITE_APPEND")

        def exclusive() -> bool:
            """Exactly one reserve row under registry 1.0.4, by count, and it is ours, field by field: the accepted
            report's SHA-256, the registry hash, the token, the commit and the workflow run."""
            held = reservation_rows(query, project, dataset, next_sha)
            if len(held) != 1 or held[0].get("kind") != "reserve":      # 1.0.4: no other row of any kind
                return False
            h = held[0]
            return (h.get("reservation") == reservation and h.get("check_report_sha256") == acc
                    and h.get("registry_1_0_4_sha256") == next_sha and _blank(h.get("code_commit")) == _blank(commit)
                    and _blank(h.get("run_id")) == _blank(run_id) and not h.get("results_sha256")
                    and _instant(h.get("reserved_at")) == _instant(stamp))

        if not exclusive():
            raise Stop("the reservation under registry 1.0.4 is not ours alone or does not read back as written "
                       "(the accepted report, the token): nothing is measured; reconcile")
        first, last = reg["calendar"]["months"]["first"], reg["calendar"]["months"]["last"]
        per = Period(Calendar(funds["SPY"].rows), bills, first, last)
        out = run_rules(funds, reg, per)
        common = {"run_at": stamp, "reservation": reservation, "check_report_sha256": acc,
                  "funds_sha256": current["funds"], "bills_sha256": current["bills"], "registry_sha256": reg_sha,
                  "registry_1_0_4_sha256": next_sha, "script_version": __version__, "code_commit": commit,
                  "run_id": run_id}
        rows_out = [dict(common, rule=k, verdict=None, reason=None,
                         figures=json.dumps(out.get(k), sort_keys=True, default=str)) for k in ("SPY", "BILLS", "EW_ASSETS")]
        rows_out += [dict(common, rule=rid, verdict=r.get("verdict"), reason=r.get("reason"),
                          figures=json.dumps(r, sort_keys=True, default=str)) for rid, r in sorted(out.get("rules", {}).items())]
        if sorted(r["rule"] for r in rows_out) != sorted(RESULT_RULES) or any(r["figures"] == "null" for r in rows_out):
            _out(f"stopped: the measurement did not give exactly {', '.join(RESULT_RULES)} once each; nothing is "
                 f"published; reconcile reservation {reservation}")
            return 2
        if not exclusive():
            _out(f"stopped: another reservation appeared during the measurement; nothing is published; reconcile "
                 f"reservation {reservation}")
            return 2
        try:
            asd.ensure_table(session, project, dataset, TABLE_RESULTS, spec=SPEC_RESULTS)
            asd.load(session, project, dataset, location, TABLE_RESULTS, None, rows_out, run_id,
                     schema=SCHEMA_RESULTS, disposition="WRITE_APPEND")
            back = query(f"SELECT * FROM `{project}.{dataset}.{TABLE_RESULTS}` WHERE reservation = '{reservation}'")
            ok_back = same_rows(back, rows_out)
            ok_owner = exclusive()
        except Exception as exc:  # noqa: BLE001
            _out(f"stopped: the write is uncertain ({type(exc).__name__}); no result is published; reconcile "
                 f"reservation {reservation} - never run again automatically")
            return 2
        if not ok_back:
            _out(f"stopped: the stored rows do not match what was measured; no result is published; reconcile "
                 f"reservation {reservation}")
            return 2
        if not ok_owner:
            _out(f"stopped: the reservation is not exclusive at publication; no result is published; reconcile "
                 f"reservation {reservation}")
            return 2
        digest = results_digest(back)
        try:
            asd.load(session, project, dataset, location, TABLE_RESERVATIONS, None, [dict(
                claim, kind="complete", results_sha256=digest, reserved_at=now_fn().strftime("%Y-%m-%dT%H:%M:%SZ"))],
                run_id, schema=SCHEMA_RESERVATIONS, disposition="WRITE_APPEND")
            done = run_state(query, session, project, dataset, next_sha, cs, acc)
        except Exception as exc:  # noqa: BLE001
            _out(f"stopped: the completion record is uncertain ({type(exc).__name__}); no result is published; "
                 f"reconcile reservation {reservation}")
            return 2
        if done != "complete":
            _out(f"stopped: after the completion record the run reads as '{done}'; no result is published; reconcile "
                 f"reservation {reservation}")
            return 2
        text = json.dumps(out, sort_keys=True, separators=(",", ":"), default=str)
        Path(args.out).write_bytes(text.encode("utf-8"))
        for line in summary_run(out):
            _out(line)
        _out(f"recorded in {TABLE_RESULTS} under reservation {reservation}")
        return 0
    except Stop as exc:
        _out(f"stopped: {exc}")
        return 1
    except Exception as exc:  # noqa: BLE001
        _out(f"stopped: {type(exc).__name__}: {str(exc)[:300]}")
        return 1


def asd_table_present(session: Any, project: str, dataset: str, table: str, cs: Any) -> bool:
    return bool(cs.table_present(session, project, dataset, table))


if __name__ == "__main__":  # pragma: no cover
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    sys.exit(main())
