"""Has a name's own exchange held a session since its last price? Version 1.0.0 (2026-12-26).

WHY. The engine counts every weekday after a price as a session ("exchange holidays are NOT modeled - the default
tolerance of 1 session absorbs single-holiday gaps", data_engine_v2 _BAR_AGE_SESSION_TABLE). Two closed weekdays in a
row are more than that. On 26 December 2026 every price of the exchanges that were closed on 24 and 25 December was
tagged price_bar_stale, although it is the newest price there is; the refresh counted those names as not acquired, the
page fell to 93.8 % against a limit of 95 %, the main page was withheld and no daily plan was cut.

WHAT. market_day(symbol, quote, upto) says, by the calendar of the name's own exchange, on which day the price was made,
whether the exchange held a session on that day, whether that session had opened by then, and how many sessions opened
after the price and were over by `upto`: a price of 04:30 on a session's morning is older than that whole session (P1-1 of
ChatGPT's review of 7c802854). The table of exchanges is the one the decision builder already uses (opportunity_builder
_VENUE_CAL_MAP and its extension), read under the other spellings of the very same exchange too; the days come from the
pinned exchange_calendars package. None means no answer (an exchange without a calendar, a day outside the calendar, the
package missing, any error), and no answer excuses nobody. No network, no clock of its own, no setting.
"""
from __future__ import annotations

import functools
from bisect import bisect_right
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

EXCHANGE_SESSIONS_VERSION = "1.0.0"
_KEPT = 800          # sessions kept of one calendar: the year ahead that the package builds and about two years back


# One exchange under another spelling that the project's symbol mappings know (core/symbols/normalize.py EXCHANGE_SUFFIXES
# and _EODHD_TO_YAHOO_SUFFIX; the calendar provider's LSE and KLSE): the exchange itself, never another one of its country.
# Berlin, Duesseldorf, Hamburg, Shenzhen and the NSE have no calendar here and get none.
_SPELLINGS = {
    "LSE": "L", "LN": "L", "XETRA": "DE", "FP": "PA", "IM": "MI", "VX": "SW", "DUB": "IR", "BU": "BD",
    "JSE": "JO", "ZA": "JO", "TASE": "TA", "SAU": "SR", "TADAWUL": "SR", "BSE": "BO", "KO": "KS", "KOSDAQ": "KQ",
    "TYO": "T", "HKG": "HK", "SHG": "SS", "SGX": "SI", "KLSE": "KL", "IDX": "JK", "SET": "BK", "AU": "AX", "ASX": "AX",
    "NZSE": "NZ", "CNQ": "CN", "NYSE": "US", "N": "US", "NASDAQ": "US", "OQ": "US", "NM": "US", "NG": "US",
}


@dataclass(frozen=True)
class MarketDay:
    venue: str       # the exchange's calendar code
    day: date        # the price's day by the exchange's own clock
    session: bool    # False: by the calendar the exchange was closed on that day
    opened: bool     # True: that day's session had opened by the time of the price
    held: int        # sessions that opened after the price and were over by `upto`


@functools.lru_cache(maxsize=None)
def _calendar(venue: str) -> tuple[Any, tuple[date, ...], tuple[datetime, ...], tuple[datetime, ...]]:
    """(time zone, session days, openings, ends of the sessions), oldest first."""
    import exchange_calendars                       # pinned in requirements.txt; the lean test lane has none
    cal = exchange_calendars.get_calendar(venue)
    return (cal.tz, tuple(day.date() for day in cal.sessions[-_KEPT:]),
            tuple(start.to_pydatetime() for start in cal.opens.iloc[-_KEPT:]),
            tuple(end.to_pydatetime() for end in cal.closes.iloc[-_KEPT:]))


@functools.lru_cache(maxsize=20000)
def venue_of(symbol: str) -> str | None:
    """The calendar code of the name's exchange; None for a currency, a coin, an index and an exchange without a calendar."""
    from core.analysis.opportunity_builder import _venue_cal_code
    from core.symbols.normalize import US_SHARE_CLASS_DOT_RE, split_symbol_exchange
    name = symbol.strip().upper()
    if not name or not name.isascii() or name.startswith("^") or "=" in name or name.endswith("-USD"):
        return None
    suffix = name.rsplit(".", 1)[1] if "." in name else "US"
    if "." in name and US_SHARE_CLASS_DOT_RE.fullmatch(name) and split_symbol_exchange(name)[1] is None:
        suffix = "US"                               # BRK.B: a share class, not an exchange
    return _venue_cal_code(_SPELLINGS.get(suffix, suffix))


def market_day(symbol: Any, quote: datetime | None, upto: datetime | None) -> MarketDay | None:
    """The price's day on its own exchange and the sessions held since; None: no answer. Never raises."""
    try:
        if quote is None or upto is None or quote.utcoffset() is None or upto.utcoffset() is None or quote > upto:
            return None
        venue = venue_of(str(symbol or ""))
        if venue is None:
            return None
        zone, days, opens, ends = _calendar(venue)
        day = quote.astimezone(zone).date()
        so_far = bisect_right(days, day)            # sessions up to that day, the day itself included
        if so_far == 0 or upto >= ends[-1]:
            return None                             # before the first day kept, or the calendar has run out
        session, begun = days[so_far - 1] == day, bisect_right(opens, quote)
        return MarketDay(venue, day, session, session and begun >= so_far, max(0, bisect_right(ends, upto) - begun))
    except Exception:
        return None
