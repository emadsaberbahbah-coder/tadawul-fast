#!/usr/bin/env python3
"""One calendar of the US exchange for every page of the plan: closed days and half days.

v1.0.0 (2026-12-23) - WHY: the Daily Plan, the Exit Plan, the Today Action Plan and the consistency check counted every
weekday as a full US session. On 25 Dec 2026 that would cut orders for a session that does not exist, call a page stale
for hours in which nothing traded, and read the 24 Dec half day as open until 16:00 New York (ChatGPT's E3, 23 Dec 2026).
WHAT: hours(day) gives a day's opening and closing time in New York, or None on a closed day. The closed days are the
table of scripts/capture_safety.py by value (a test holds the two together); the half days close at 13:00. A date
outside the table is read as before, by its weekday alone. Regular exchange hours only; an unscheduled closure is not
known here. bar_state(day, now) says whether a daily bar of a US stock is of a finished session; us_stock() says which provider
symbols are US stocks or funds. Pure: no read, no write, no setting. Rollback: git revert.
"""
from __future__ import annotations

import datetime as _dt
import re
from typing import Any, Optional, Tuple
from zoneinfo import ZoneInfo

__version__ = "1.0.0"

TABLE_FROM, TABLE_TO = "2025-07-01", "2027-12-31"
CLOSED = frozenset({
    "2025-07-04", "2025-09-01", "2025-11-27", "2025-12-25",
    "2026-01-01", "2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25", "2026-06-19", "2026-07-03", "2026-09-07",
    "2026-11-26", "2026-12-25",
    "2027-01-01", "2027-01-18", "2027-02-15", "2027-03-26", "2027-05-31", "2027-06-18", "2027-07-05", "2027-09-06",
    "2027-11-25", "2027-12-24",
})
HALF_DAYS = frozenset({"2025-07-03", "2025-11-28", "2025-12-24", "2026-11-27", "2026-12-24", "2027-11-26"})
OPEN, CLOSE, HALF_CLOSE = (9, 30), (16, 0), (13, 0)
NEW_YORK = ZoneInfo("America/New_York")
_US_STOCK = re.compile(r"^[A-Z][A-Z0-9]{0,5}(?:-[A-Z]{1,2}[A-Z0-9]?)?$")
_CURRENCY = re.compile(r"-(?:USD|EUR|GBP|JPY|CAD|AUD|CHF|SAR|INR|KRW|CNY)$")


def hours(day: _dt.date) -> Optional[Tuple[Tuple[int, int], Tuple[int, int]]]:
    """((open hour, minute), (close hour, minute)) in New York on `day`; None when the exchange is closed."""
    key = day.isoformat()[:10]
    if day.weekday() > 4 or key in CLOSED:
        return None
    return OPEN, HALF_CLOSE if key in HALF_DAYS else CLOSE


def is_session(day: _dt.date) -> bool:
    return hours(day) is not None


def us_stock(provider_symbol: Any) -> bool:
    """The provider's symbol is a US-listed stock or fund ('QQA', 'QQB-B'): no exchange suffix, no index, future or currency pair."""
    s = str(provider_symbol or "").strip().upper()
    return bool(_US_STOCK.match(s)) and not _CURRENCY.search(s)


def bar_state(day: _dt.date, now: _dt.datetime) -> str:
    """The session of a daily bar dated `day`, at `now`: 'none' (the exchange is closed that day), 'ahead', 'open' or 'done'."""
    h = hours(day)
    if h is None:
        return "none"
    start, end = (_dt.datetime(day.year, day.month, day.day, *t, tzinfo=NEW_YORK) for t in h)
    return "ahead" if now < start else "open" if now < end else "done"
