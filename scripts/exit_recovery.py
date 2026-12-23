#!/usr/bin/env python3
"""A close the primary source did not give: what a second reading may and may not stand for.

v1.0.0 (2026-12-23) - WHY: on 23 Dec 2026 the primary's daily bar of the 22 Dec session carried no close. Since
scripts/exit_plan.py 1.16.0 [EVIDENCE] such a row gives no action (CHECK, the stop of record). The close did exist
elsewhere: the primary's own closing quote, and a second vendor's end-of-day record. They differed by 1.8 basis points -
and ChatGPT showed, on the real exit engine with an invented history, that 1.8 basis points can turn a TAKE PROFIT into a
RAISE STOP. So agreement on a price is not agreement on a decision.

WHAT (ruled with ChatGPT, 23 Dec): this release is RECOVERED PROVISIONAL only.
  - A recovered close is EVIDENCE shown beside the row. The row stays CHECK with its stop of record: no new stop, no raise,
    no sale, no issuance mark, no change of the market's state comes from a recovered close. Whether every admissible
    reading would lead to the same result is shown as a diagnostic; even a unanimous one is not an instruction.
  - accept() is pure. A close is accepted as evidence only when ALL of these hold; otherwise it is refused with its reasons:
      1. at least two readings that came by independent delivery channels (two endpoints, mirrors or extracts of one
         vendor are one reading: SAME_CHANNEL), of the same security, currency and venue as the row;
      2. every pair of them within LIMIT_BP basis points of the reference reading, by exact decimals; no floor in cents
         (2.00 against 2.01 is 50 basis points). Three readings of which one stands apart are a contradiction, recorded
         as one: the convenient pair is not chosen;
      3. a quote counts as a closing reading only when the vendor stamps it with the session's closing second itself, by
         the exchange's own calendar (13:00 New York on a half day): the time a value was observed, not the time it was
         published or read. A trade stamped after the close is no closing observation. An index has its own dissemination
         clock and holiday schedule, which are not derived here: for an index no quote is a closing reading in this
         release - its close comes from the index provider's own daily record and a second vendor's;
      4. the second vendor matches the primary on each of the HISTORY_SESSIONS scheduled sessions before the missing one
         (none absent, none itself recovered, none replaced by an earlier day);
      5. the corporate-action record was read, and no split or dividend goes ex on the missing session or the one after
         it (the basis the bars stand on could not be reconciled here).
  - The reference reading (the denominator of rule 2, and the value written down) is the first by PRECEDENCE: the
    exchange's or index provider's own record, then the primary's stamped closing quote, then the second vendor.
  - Nothing here reads the network, the sheet or the clock: the caller hands in what it read. Rollback: git revert; with
    no second source configured the caller finds no reading and every row stays as 1.16.0 leaves it.
NOT HERE: authority. A later, separately reviewed change may let a recovered close decide (RECOVERED VERIFIED).
"""
from __future__ import annotations

import copy
import datetime as _dt
import json
import math
import urllib.parse
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from typing import Any, Dict, List, Optional, Sequence, Tuple

try:  # the package layout of the repository and of the tests
    from scripts import us_sessions
except ImportError:  # pragma: no cover - run as a script from scripts/
    import us_sessions  # type: ignore

__version__ = "1.0.0"

RULE = "recovery %s" % __version__
PROVISIONAL = "RECOVERED PROVISIONAL"          # never ' - ' or ';' in it: the row's Why is read by them (NOT READ - ...)
LIMIT_BP = Decimal("5")                        # two readings further apart than this are not one close
HISTORY_SESSIONS = 20                          # scheduled sessions before the missing one on which the vendors must match
PRECEDENCE = ("official", "primary_quote", "second_source")
KINDS = ("share", "index")
# one delivery channel under several names: a mirror host, a second endpoint or a repeated extract is not a second reading
SAME_CHANNEL = {"eodhistoricaldata": "eodhd", "eodhistoricaldata.com": "eodhd", "eodhd.com": "eodhd",
                "query1.finance.yahoo.com": "yahoo", "query2.finance.yahoo.com": "yahoo", "yahoo finance": "yahoo",
                "cdn.cboe.com": "cboe", "cboe.com": "cboe"}


def channel(vendor: str) -> str:
    name = str(vendor or "").strip().lower()
    return SAME_CHANNEL.get(name, name)


@dataclass(frozen=True)
class Reading:
    """One vendor's close of one session. `source` = which endpoint (PRECEDENCE), `vendor` = whose observation it is (two
    endpoints of one vendor are one reading), `stamped` = the time the vendor gives for the value (a quote; None for an
    end-of-day record), `recovered` = the value is itself a recovery (it validates nothing)."""
    source: str
    vendor: str
    security: str
    currency: str
    venue: str
    session: _dt.date
    close: Decimal
    stamped: Optional[_dt.datetime] = None
    read_at: Optional[_dt.datetime] = None
    recovered: bool = False
    high: Optional[Decimal] = None
    low: Optional[Decimal] = None
    open: Optional[Decimal] = None


@dataclass
class Verdict:
    """What accept() found. `accepted` = the close stands as PROVISIONAL evidence (never as an instruction). `value` and
    `reference` only when accepted. `apart_bp` = the widest distance between two readings, in basis points of the
    reference. `reasons` = why it was refused; `contradictions` = readings that are not one close; `set_aside` = what was
    handed in and is no closing reading of this session by the rules (never by its value). Sentences without ';' or ' - '."""
    accepted: bool
    session: _dt.date
    security: str
    value: Optional[Decimal] = None
    reference: Optional[Reading] = None
    readings: List[Reading] = field(default_factory=list)
    apart_bp: Optional[Decimal] = None
    contradictions: List[str] = field(default_factory=list)
    reasons: List[str] = field(default_factory=list)
    set_aside: List[str] = field(default_factory=list)
    rule: str = RULE


def dec(x: Any) -> Optional[Decimal]:
    """An exact positive decimal of a price as the source wrote it; None for nothing, a boolean, zero, a negative, an
    infinity, a not-a-number or text that is no number. A float is taken by its shortest exact writing (728.7, not
    728.70000000000004547)."""
    if x is None or isinstance(x, bool):
        return None
    try:
        if isinstance(x, Decimal):
            d = x
        elif isinstance(x, int):
            d = Decimal(x)
        elif isinstance(x, float):
            if math.isnan(x) or math.isinf(x):
                return None
            d = Decimal(repr(x))
        elif isinstance(x, str):
            d = Decimal(x.strip())
        else:
            return None
    except (InvalidOperation, ValueError):
        return None
    return d if d.is_finite() and d > 0 else None


def apart_bp(a: Decimal, b: Decimal, ref: Decimal) -> Decimal:
    """The distance between two closes in basis points of the reference close (exact)."""
    return abs(a - b) * Decimal(10000) / ref


def within(a: Decimal, b: Decimal, ref: Decimal) -> bool:
    """The two closes are one close: no further apart than LIMIT_BP basis points of the reference. No division, so the
    boundary is exact: 100.00 and 100.05 are within, 100.00 and 100.0501 are not. No floor in cents."""
    return abs(a - b) * Decimal(10000) <= LIMIT_BP * ref


def close_instant(session: _dt.date) -> Optional[_dt.datetime]:
    """The second the exchange closes that session, by its own calendar (13:00 New York on a half day); None on a day it is
    closed. A share's and a fund's close; an index's clock is its provider's and is not derived from this one."""
    h = us_sessions.hours(session)
    if h is None:
        return None
    return _dt.datetime(session.year, session.month, session.day, h[1][0], h[1][1], tzinfo=us_sessions.NEW_YORK)


def stamp_is_close(stamped: Optional[_dt.datetime], session: _dt.date, kind: str = "share") -> bool:
    """The vendor stamps the value with the session's closing second itself: an observation of the close. A second before
    is the session still trading; a second, fourteen minutes or three hours after is a later trade or a later publication,
    and no closing observation. A stamp without a zone is no evidence, and for an index no quote is (rule 3)."""
    at = close_instant(session)
    if kind != "share" or at is None or stamped is None or stamped.tzinfo is None:
        return False
    return stamped.replace(microsecond=0) == at and stamped.microsecond == 0


def preceding_sessions(session: _dt.date, n: int = HISTORY_SESSIONS) -> Optional[List[_dt.date]]:
    """The `n` scheduled sessions before `session`, oldest first; None when they reach outside the calendar's table (a
    weekday there is not known to be a session)."""
    lo = _dt.date.fromisoformat(us_sessions.TABLE_FROM)
    out: List[_dt.date] = []
    day = session
    while len(out) < n:
        day -= _dt.timedelta(days=1)
        if day < lo:
            return None
        if us_sessions.is_session(day):
            out.append(day)
    return out[::-1]


def one_per_vendor(readings: Sequence[Reading]) -> List[Reading]:
    """Two endpoints, mirrors or extracts of one delivery channel carry one observation: of each channel the reading first by
    PRECEDENCE, in PRECEDENCE order (an unknown source goes last)."""
    def rank(r: Reading) -> int:
        return PRECEDENCE.index(r.source) if r.source in PRECEDENCE else len(PRECEDENCE)
    best: Dict[str, Reading] = {}
    for r in sorted(readings, key=rank):
        best.setdefault(channel(r.vendor), r)
    return sorted(best.values(), key=rank)


def history_gap(primary: Dict[_dt.date, Any], second: Dict[_dt.date, Any], session: _dt.date,
                recovered_days: Sequence[_dt.date] = ()) -> str:
    """Why the second vendor's record does not vouch for itself on the HISTORY_SESSIONS scheduled sessions before `session`
    ('' when it does): each of them must be in both records as a close, not itself recovered, and within LIMIT_BP of the
    primary's. An absent session is not made up for by an earlier one."""
    days = preceding_sessions(session)
    if days is None:
        return "the %d sessions before %s reach outside the exchange calendar this page holds" % (HISTORY_SESSIONS, session.isoformat())
    made = set(recovered_days)
    for day in days:
        if day in made:
            return "the close of %s is itself a recovered one and cannot vouch for another" % day.isoformat()
        a, b = dec(primary.get(day)), dec(second.get(day))
        if a is None:
            return "the primary source holds no close of %s, one of the %d sessions before" % (day.isoformat(), HISTORY_SESSIONS)
        if b is None:
            return "the second source holds no close of %s, one of the %d sessions before" % (day.isoformat(), HISTORY_SESSIONS)
        if not within(a, b, a):
            return "the two sources differ on the close of %s (%s against %s)" % (day.isoformat(), a, b)
    return ""


def actions_gap(actions: Optional[Sequence[Tuple[_dt.date, str]]], session: _dt.date) -> str:
    """Why the basis of the bars cannot be taken as reconciled ('' when it can). `actions` = [(ex-date, 'dividend' | 'split')]
    as read from the corporate-action record, None when that record was not read. An ex-date on the missing session or on
    the scheduled session after it moves the adjusted closes around the gap, and that is not reconciled here."""
    if actions is None:
        return "the corporate-action record was not read"
    after = session
    while True:
        after += _dt.timedelta(days=1)
        if us_sessions.is_session(after) or after > _dt.date.fromisoformat(us_sessions.TABLE_TO):
            break
    hit = sorted({(day, what) for day, what in actions if day in (session, after)})
    if hit:
        return "a %s %s ex on %s, at the missing session or right after it" % (
            " and a ".join(what for _day, what in hit), "goes" if len(hit) == 1 else "go",
            " and ".join(sorted({day.isoformat() for day, _what in hit})))
    return ""


def accept(session: _dt.date, security_key: str, currency: str, venue: str, readings: Sequence[Reading],
           primary_closes: Dict[_dt.date, Any], second_closes: Dict[_dt.date, Any],
           actions: Optional[Sequence[Tuple[_dt.date, str]]], kind: str = "share",
           recovered_days: Sequence[_dt.date] = (), key_of=None) -> Verdict:
    """Whether the close of `session` stands as PROVISIONAL evidence for the row's security (see the module's rules 1 to 5).
    `key_of` = the function that names a security (exit_plan.security_key: 'QQA.B' is 'QQA-B.US', never 'QQAB.US'); the
    readings' own names are compared through it. Pure; every refusal carries its reasons, every contradiction is kept."""
    name = key_of or (lambda s: str(s or "").strip().upper())
    out = Verdict(False, session, security_key)
    if close_instant(session) is None:
        out.reasons.append("%s is not a session of the exchange" % session.isoformat())
        return out
    usable: List[Reading] = []
    for r in readings:
        if name(r.security) != name(security_key):
            out.reasons.append("a reading of %s is of %s, another security" % (r.vendor, r.security))
        elif r.currency.strip().upper() != currency.strip().upper() or r.venue.strip().upper() != venue.strip().upper():
            out.reasons.append("a reading of %s is in another currency or of another venue (%s, %s)" % (r.vendor, r.currency, r.venue))
        elif r.session != session:
            out.set_aside.append("a reading of %s is of %s, another session" % (r.vendor, r.session.isoformat()))
        elif r.recovered:
            out.set_aside.append("a reading of %s is itself a recovered close" % r.vendor)
        elif dec(r.close) is None:
            out.set_aside.append("a reading of %s carries no usable close" % r.vendor)
        elif r.source == "primary_quote" and not stamp_is_close(r.stamped, session, kind):
            out.set_aside.append("the quote of %s is not stamped at the close of %s" % (r.vendor, session.isoformat()))
        else:
            usable.append(r)
    out.readings = one_per_vendor(usable)
    if out.reasons:                                # a reading of another security, currency or venue was offered: nothing is built on it
        return out
    if len(out.readings) < 2:
        out.reasons.append("fewer than two independent channels gave a usable close of %s" % session.isoformat())
        return out
    ref = out.readings[0]
    widest = Decimal(0)
    for i, a in enumerate(out.readings):
        for b in out.readings[i + 1:]:
            gap = apart_bp(a.close, b.close, ref.close)
            widest = max(widest, gap)
            if not within(a.close, b.close, ref.close):
                out.contradictions.append("%s gives %s and %s gives %s, %s basis points apart" % (
                    a.vendor, a.close, b.vendor, b.close, gap.quantize(Decimal("0.001"))))
    out.apart_bp = widest
    if out.contradictions:
        out.reasons.append("the readings do not agree within %s basis points" % LIMIT_BP)
        return out
    gap = history_gap(primary_closes, second_closes, session, recovered_days)
    if gap:
        out.reasons.append(gap)
    gap = actions_gap(actions, session)
    if gap:
        out.reasons.append(gap)
    if out.reasons:
        return out
    out.accepted, out.value, out.reference = True, ref.close, ref
    return out


# ----------------------------------------------------------------------------- #
# What each source answered, as readings. Total: an answer that is no answer gives (None, ..., why) and never raises,
# so a source that fails for one security does not interrupt another.
# ----------------------------------------------------------------------------- #
US_ZONES = ("America/New_York", "America/Chicago")          # the exchange's and the index provider's own zones


def _day(x: Any) -> Optional[_dt.date]:
    try:
        return _dt.date.fromisoformat(str(x).strip()[:10]) if len(str(x).strip()) == 10 else None
    except ValueError:
        return None


def coherent_range(open_: Any, high: Any, low: Any, close: Decimal) -> Tuple[Optional[Decimal], Optional[Decimal], Optional[Decimal]]:
    """(open, high, low) when the three stand with the close as one bar on one basis (low <= open, close <= high); else three
    Nones: a range is never made up around a close, and an impossible bar is not kept."""
    o, h, lo = dec(open_), dec(high), dec(low)
    if o is None or h is None or lo is None or not (lo <= min(o, close) and max(o, close) <= h):
        return None, None, None
    return o, h, lo


def primary_quote(payload: Any, vendor: str, read_at: _dt.datetime) -> Tuple[Optional[Reading], str]:
    """The primary's own last regular price with its stamp (the chart answer's meta), as a reading of the session its stamp
    falls in. Whether that stamp is the session's close is accept()'s rule, not this reader's."""
    try:
        chart = payload["chart"]
        if chart.get("error"):
            return None, "the primary answered with an error"
        meta = chart["result"][0]["meta"]
        price, stamp = dec(meta.get("regularMarketPrice")), meta.get("regularMarketTime")
        if price is None or isinstance(stamp, bool) or not isinstance(stamp, (int, float)) or not math.isfinite(stamp) or stamp <= 0:
            return None, "the primary's quote carries no usable price or stamp"
        stamped = _dt.datetime.fromtimestamp(float(stamp), tz=_dt.timezone.utc)
        if stamped > read_at:
            return None, "the primary's quote is stamped after it was read"
        zone = str(meta.get("exchangeTimezoneName") or "")
        return Reading("primary_quote", vendor, str(meta.get("symbol") or ""), str(meta.get("currency") or ""),
                       "US" if zone in US_ZONES else (zone or "?"), stamped.astimezone(us_sessions.NEW_YORK).date(), price,
                       stamped=stamped, read_at=read_at), ""
    except (KeyError, IndexError, TypeError, AttributeError, ValueError, OverflowError, OSError):
        return None, "the primary's answer is not a quote"


def daily_record(rows: Any, session: _dt.date, source: str, vendor: str, security: str, currency: str, venue: str,
                 read_at: _dt.datetime) -> Tuple[Optional[Reading], Dict[_dt.date, Decimal], str]:
    """A vendor's end-of-day record ([{date, open, high, low, close}], raw prices) as (the reading of `session` or None, every
    day's close, why the record is refused or ''). The whole record is refused - not the one bad row skipped - when it is no
    list of rows (an error object under a good status), a date is no date or stands twice, a close is no price, or a row is
    dated after the day it was read: a record that is wrong in one place is not trusted in another."""
    if not isinstance(rows, list) or not rows:
        return None, {}, "the record is not a list of days"
    today = read_at.astimezone(us_sessions.NEW_YORK).date()
    closes: Dict[_dt.date, Decimal] = {}
    mine: Optional[Dict[str, Any]] = None
    for row in rows:
        if not isinstance(row, dict):
            return None, {}, "the record holds a row that is no day"
        day, close = _day(row.get("date")), dec(row.get("close"))
        if day is None:
            return None, {}, "the record holds a date that is no date"
        if day in closes:
            return None, {}, "the record holds %s twice" % day.isoformat()
        if day > today:
            return None, {}, "the record holds %s, a day after it was read" % day.isoformat()
        if close is None:
            return None, {}, "the record holds no usable close of %s" % day.isoformat()
        closes[day] = close
        if day == session:
            mine = row
    if mine is None:
        return None, closes, ""
    o, h, lo = coherent_range(mine.get("open"), mine.get("high"), mine.get("low"), closes[session])
    return Reading(source, vendor, security, currency, venue, session, closes[session], read_at=read_at, open=o, high=h, low=lo), closes, ""


def index_history(text_: Any, session: _dt.date, vendor: str, security: str, read_at: _dt.datetime
                  ) -> Tuple[Optional[Reading], Dict[_dt.date, Decimal], str]:
    """The index provider's own daily history (lines 'MM/DD/YYYY,open,high,low,close' under a DATE,OPEN,HIGH,LOW,CLOSE header) as
    daily_record() reads a vendor's: the official reading of `session`, every day's close, why it is refused."""
    if not isinstance(text_, str):
        return None, {}, "the index history is not text"
    lines = [ln.strip() for ln in text_.strip().splitlines() if ln.strip()]
    if not lines or [c.strip().upper() for c in lines[0].split(",")] != ["DATE", "OPEN", "HIGH", "LOW", "CLOSE"]:
        return None, {}, "the index history does not open with its header"
    rows: List[Dict[str, Any]] = []
    for ln in lines[1:]:
        cells = [c.strip() for c in ln.split(",")]
        parts = cells[0].split("/") if len(cells) == 5 else []
        if len(parts) != 3 or not all(x.isdigit() for x in parts) or len(parts[2]) != 4:
            return None, {}, "the index history holds a line that is no day"
        rows.append({"date": "%s-%s-%s" % (parts[2], parts[0].zfill(2), parts[1].zfill(2)),
                     "open": cells[1], "high": cells[2], "low": cells[3], "close": cells[4]})
    return daily_record(rows, session, "official", vendor, security, "USD", "US", read_at)


def actions_record(dividends: Any, splits: Any) -> Optional[List[Tuple[_dt.date, str]]]:
    """[(ex-date, 'dividend' | 'split')] from a vendor's two lists ([{date: ...}]); None - not read - when either is no list or
    holds a row without a date: an unread record is never taken as 'no action'."""
    out: List[Tuple[_dt.date, str]] = []
    for rows, what in ((dividends, "dividend"), (splits, "split")):
        if not isinstance(rows, list):
            return None
        for row in rows:
            day = _day(row.get("date")) if isinstance(row, dict) else None
            if day is None:
                return None
            out.append((day, what))
    return sorted(out)


# ----------------------------------------------------------------------------- #
# The what-if: the run's own inputs, read once, with one close put in. A what-if reads nothing new and writes nothing.
# ----------------------------------------------------------------------------- #
class WhatIfWrites(PermissionError):
    """A what-if tried to write, or to read what the run itself did not read."""


class _Answer:
    def __init__(self, body: bytes):
        self._body = body

    def __enter__(self):
        return self

    def __exit__(self, *exc: Any) -> None:
        return None

    def read(self) -> bytes:
        return self._body


def _address(req: Any) -> str:
    return str(getattr(req, "full_url", req))


def _place(url: str) -> str:
    """An address without its query: what was asked for, never a credential."""
    parts = urllib.parse.urlsplit(url)
    return parts.netloc + parts.path


class RecordingOpener:
    """The run's opener, keeping every request in its order with what it was answered: the body, or the status of a refusal.
    Behaviour is unchanged."""

    def __init__(self, inner: Any):
        self.inner, self.calls = inner, []          # [(address, "body" | "error", body | status)]

    def __call__(self, req: Any, timeout: float) -> _Answer:
        url = _address(req)
        try:
            with self.inner(req, timeout) as resp:
                body = resp.read()
        except Exception as exc:  # noqa: BLE001 - kept, and raised as it came
            self.calls.append((url, "error", getattr(exc, "code", None)))
            raise
        self.calls.append((url, "body", body))
        return _Answer(body)

    def body_of(self, symbol: str) -> Optional[bytes]:
        """The last chart body the run was answered for a provider symbol (None when it read none)."""
        got = [what for url, kind, what in self.calls if kind == "body" and chart_symbol(url) == symbol]
        return got[-1] if got else None


def chart_symbol(url: str) -> str:
    """The provider symbol a chart address asks for ('' when the address is no chart address)."""
    path = urllib.parse.urlsplit(url).path
    return urllib.parse.unquote(path.split("/chart/", 1)[1]) if "/chart/" in path else ""


class ReplayOpener:
    """An opener that answers only from what a RecordingOpener kept: the n-th request of an address gets its n-th answer, a
    refusal included. `patches` ({provider symbol: function(payload) -> payload}) change the chart answers of those symbols.
    A request the run did not make - another address, or one more of the same - raises WhatIfWrites AND is written to
    `violations`: the readers catch exceptions and go on, so the list, not the exception, is what invalidates a what-if."""

    def __init__(self, calls: Sequence[Tuple[str, str, Any]], patches: Optional[Dict[str, Any]] = None):
        self.queues: Dict[str, List[Tuple[str, Any]]] = {}
        for url, kind, what in calls:
            self.queues.setdefault(url, []).append((kind, what))
        self.patches, self.violations = dict(patches or {}), []

    def __call__(self, req: Any, timeout: float) -> _Answer:
        url = _address(req)
        queue = self.queues.get(url)
        if not queue:
            self.violations.append("a request the run did not make: %s" % _place(url))
            raise WhatIfWrites("a what-if reads only what the run read")
        kind, what = queue.pop(0)
        if kind == "error":
            exc = Exception("recorded refusal")
            exc.code = what  # type: ignore[attr-defined]
            raise exc
        fix = self.patches.get(chart_symbol(url))
        if fix is None:
            return _Answer(what)
        return _Answer(json.dumps(fix(json.loads(what.decode("utf-8", "replace")))).encode("utf-8"))


class _SheetView:
    READS = ("get", "batch_get")

    def __init__(self, sheet: Any, log: Dict[str, Any], name: str, replay: bool):
        self._sheet, self._log, self._name, self._replay = sheet, log, name, replay

    def __getattr__(self, attr: str) -> Any:
        if attr not in self.READS:
            if not self._replay:
                return getattr(self._sheet, attr)                      # the run's own worksheet: every write as before
            self._log["violations"].append("a write or an unknown call: %s.%s" % (self._name, attr))
            raise WhatIfWrites("a what-if writes nothing (%s)" % attr)

        def read(*args: Any, **kwargs: Any) -> Any:
            key = (self._name, attr, json.dumps([args, kwargs], sort_keys=True, default=str))
            if self._replay:
                queue = self._log["reads"].get(key)
                if not queue:
                    self._log["violations"].append("a read the run did not make: %s %s" % (self._name, attr))
                    raise WhatIfWrites("a what-if reads only what the run read")
                return copy.deepcopy(queue.pop(0))
            got = getattr(self._sheet, attr)(*args, **kwargs)              # the read itself: its faults are the run's, as before
            try:
                self._log["reads"].setdefault(key, []).append(copy.deepcopy(got))
            except Exception:  # noqa: BLE001 - keeping must never cost the run its read
                self._log["faithful"] = False
            return got
        return read


class RecordingBook:
    """The run's workbook, keeping every read in its order with what it answered. Everything else - every write - goes to the
    workbook itself, unchanged. what_if() is the workbook as the run read it: the n-th read of a range answers as it did, a
    read the run did not make and every write raise WhatIfWrites and are written to the view's `violations`."""

    def __init__(self, book: Any):
        self._book = book
        self._log: Dict[str, Any] = {"reads": {}, "missing": {}, "violations": [], "faithful": True}

    @property
    def faithful(self) -> bool:
        return bool(self._log["faithful"])

    def worksheet(self, name: str) -> Any:
        try:
            sheet = self._book.worksheet(name)
        except Exception as exc:  # noqa: BLE001 - a tab that is not there is not there in the what-if either
            self._log["missing"][name] = exc
            raise
        return _SheetView(sheet, self._log, name, False)

    def what_if(self) -> "_BookView":
        return _BookView({"reads": {k: list(v) for k, v in self._log["reads"].items()}, "missing": dict(self._log["missing"]),
                          "violations": [], "faithful": True})

    def __getattr__(self, attr: str) -> Any:
        return getattr(self._book, attr)


class _BookView:
    def __init__(self, log: Dict[str, Any]):
        self._log = log

    @property
    def violations(self) -> List[str]:
        return self._log["violations"]

    def worksheet(self, name: str) -> Any:
        if name in self._log["missing"]:
            raise self._log["missing"][name]
        return _SheetView(None, self._log, name, True)

    def __getattr__(self, attr: str) -> Any:
        self._log["violations"].append("a write or an unknown call on the workbook: %s" % attr)
        raise WhatIfWrites("a what-if writes nothing (%s)" % attr)


def raw_closes(payload: Any) -> Dict[_dt.date, Decimal]:
    """{day: the unadjusted close} of a primary chart answer, for the days it holds one ({} when it is no chart): what the
    second vendor's raw closes are compared with on the sessions before."""
    try:
        r = payload["chart"]["result"][0]
        off = int((r.get("meta") or {}).get("gmtoffset") or 0)
        cells = r["indicators"]["quote"][0]["close"]
        out: Dict[_dt.date, Decimal] = {}
        for t, c in zip(r.get("timestamp") or [], cells):
            d = dec(c)
            if d is not None:
                out[_dt.datetime.fromtimestamp(int(t) + off, _dt.timezone.utc).date()] = d
        return out
    except (KeyError, IndexError, TypeError, ValueError, AttributeError, OverflowError, OSError):
        return {}


def patch_chart(payload: Any, session: _dt.date, last_closed: Optional[_dt.date], close: Decimal,
                rng: Tuple[Optional[Decimal], Optional[Decimal], Optional[Decimal]] = (None, None, None)) -> Tuple[Optional[Dict[str, Any]], str]:
    """A copy of the primary's chart answer with the close of `session` put in, for a what-if - or (None, why not). Only the
    last closed session is filled (its adjusted close is its close; an older gap's adjustment is not established here), only
    where the primary holds no close of it (a whole bar of the primary always wins), and only as one bar on one basis: the
    primary's own open, high and low when it gives all three and the close stands inside them, else all three from `rng`
    (one source's own range, never a mixture, never a made-up one)."""
    try:
        new = copy.deepcopy(payload)
        r = new["chart"]["result"][0]
        ts, q = r.get("timestamp") or [], r["indicators"]["quote"][0]
        off = int((r.get("meta") or {}).get("gmtoffset") or 0)
        days = [_dt.datetime.fromtimestamp(int(t) + off, _dt.timezone.utc).date() for t in ts]
    except (KeyError, IndexError, TypeError, ValueError, AttributeError, OverflowError, OSError):
        return None, "the primary's answer is not a chart"
    if last_closed is None or session != last_closed:
        return None, "only the last closed session is filled"
    for key in ("open", "high", "low", "close"):
        if not isinstance(q.get(key), list) or len(q[key]) != len(ts):
            return None, "the primary's answer is not a chart"
    adj = None
    try:
        adj = r["indicators"]["adjclose"][0]["adjclose"]
    except (KeyError, IndexError, TypeError):
        adj = None
    if adj is not None and (not isinstance(adj, list) or len(adj) != len(ts)):
        return None, "the primary's answer is not a chart"
    c = float(close)
    if session in days:
        i = days.index(session)
        if dec(q["close"][i]) is not None:
            return None, "the primary holds a close of that session"
        own = tuple(dec(q[key][i]) for key in ("open", "high", "low"))
    else:
        i = sum(1 for d in days if d < session)
        own = (None, None, None)
        noon = _dt.datetime(session.year, session.month, session.day, 12, tzinfo=_dt.timezone.utc)
        ts.insert(i, int(noon.timestamp()) - off)
        for key, cells in q.items():
            if isinstance(cells, list):
                cells.insert(i, None)
        if adj is not None:
            adj.insert(i, None)
        r["timestamp"] = ts
    if all(x is not None for x in own):
        o, h, lo = coherent_range(own[0], own[1], own[2], close)
        if o is None:
            return None, "the close does not stand inside the primary's own range of that session"
    elif any(x is not None for x in own):
        return None, "the primary gives part of that session's range, and a bar is not put together from two sources"
    else:
        o, h, lo = coherent_range(rng[0], rng[1], rng[2], close)
        if o is None:
            return None, "no source gives that session's range as one bar with the close"
    q["open"][i], q["high"][i], q["low"][i], q["close"][i] = float(o), float(h), float(lo), c
    if adj is not None:
        adj[i] = c
    return new, ""
