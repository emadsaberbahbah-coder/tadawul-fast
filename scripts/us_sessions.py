#!/usr/bin/env python3
"""One calendar of the US exchange for every page of the plan: closed days and half days.

v1.0.0 (2026-12-23) - WHY: the Daily Plan, the Exit Plan, the Today Action Plan and the consistency check counted every
weekday as a full US session. On 25 Dec 2026 that would cut orders for a session that does not exist, call a page stale
for hours in which nothing traded, and read the 24 Dec half day as open until 16:00 New York (ChatGPT's E3, 23 Dec 2026).
WHAT: hours(day) gives a day's opening and closing time in New York, or None on a closed day. The closed days are the
table of scripts/capture_safety.py by value (a test holds the two together); the half days close at 13:00. A date
outside the table is read as before, by its weekday alone. Regular exchange hours only; an unscheduled closure is not
known here. Pure: no read, no write, no setting. Rollback: git revert.
"""
from __future__ import annotations

import datetime as _dt
from typing import Optional, Tuple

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


def hours(day: _dt.date) -> Optional[Tuple[Tuple[int, int], Tuple[int, int]]]:
    """((open hour, minute), (close hour, minute)) in New York on `day`; None when the exchange is closed."""
    key = day.isoformat()[:10]
    if day.weekday() > 4 or key in CLOSED:
        return None
    return OPEN, HALF_CLOSE if key in HALF_DAYS else CLOSE


def is_session(day: _dt.date) -> bool:
    return hours(day) is not None
