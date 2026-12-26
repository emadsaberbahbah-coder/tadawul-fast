"""A price is not stale because its exchange was closed (core.data_validity 1.0.3, core.exchange_sessions 1.0.0).

26 December 2026: the exchanges closed on 24 and 25 December had their newest price of the 23rd. The engine counts
weekdays, tagged every one of them price_bar_stale, the census called them not acquired, Global_Markets fell under its
95 % and the main page and the daily plan stopped. The rows here carry the tag the ENGINE writes for that hour, not a
tag written by hand. Invented names; the calendars of the lean lane are checked against the pinned package where it is
installed.
"""
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest

from core import data_engine_v2 as engine
from core import exchange_sessions as xs
from core.data_validity import acquisition_census, coverage_validity, row_acquisition
from core.sheets.schema_registry import get_sheet_headers
from scripts import run_dashboard_sync as sync
from scripts.audit_full_refresh_coverage import Rule, audit_grid

HEADERS = list(get_sheet_headers("Global_Markets"))
AGE = 30 * 3600
SAT = datetime(2026, 12, 26, 3, 40, tzinfo=timezone.utc)          # the sync of 26 December
MON = datetime(2026, 12, 28, 3, 40, tzinfo=timezone.utc)          # the one before the plan of the 28th
JAN4 = datetime(2027, 1, 4, 3, 40, tzinfo=timezone.utc)           # the one before the first day of record
VENUES = {  # zone, end of a session, closed weekdays, short days
    "XETR": ("Europe/Berlin", (17, 30), "12-24 12-25 12-31 01-01", {"12-30": (14, 0)}),
    "XLON": ("Europe/London", (16, 30), "12-25 12-28 01-01", {"12-24": (12, 30), "12-31": (12, 30)}),
    "XNYS": ("America/New_York", (16, 0), "12-25 01-01", {"12-24": (13, 0)}),
}
FIRST, LAST = date(2026, 12, 14), date(2027, 1, 8)


def calendar(venue):
    zone, end, closed, short = VENUES[venue]                      # a venue that is not listed here has no calendar
    tz, days = ZoneInfo(zone), []
    day = FIRST
    while day <= LAST:
        if day.weekday() < 5 and day.strftime("%m-%d") not in closed.split():
            days.append(day)
        day += timedelta(days=1)
    ends = [datetime(d.year, d.month, d.day, *short.get(d.strftime("%m-%d"), end), tzinfo=tz).astimezone(timezone.utc) for d in days]
    return tz, tuple(days), tuple(ends)


@pytest.fixture(autouse=True)
def _lean_calendars(monkeypatch):
    monkeypatch.setattr(xs, "_calendar", calendar)


def quote(symbol, bar, seen=SAT, also="", status="success", tag=None):
    """One row as the engine sends it: its own bar-age check at the hour of the retrieval, its own receipt."""
    row = {"price_bar_ts": bar.isoformat(), "current_price": 101.5, "warnings": also}
    hit = engine._bar_age_check(symbol, row, now_utc=seen)
    if tag is None and hit:
        tag = "price_bar_stale:%s:%ds" % hit
    if tag:
        engine._aq_append_warning(row, tag)
        engine._aq_append_warning(row, "bar_age_failover_exhausted:2")
    engine._publish_price_acquisition(row, live_priced=status == "success", fallback_source="" if status == "success" else "snapshot",
                                      acquired_at=seen.isoformat(), provider="yahoo_chart", quote_asof=bar.isoformat())
    cells = {"Symbol": symbol, "Name": "Invented " + symbol, "Current Price": 101.5, "Data Provider": "yahoo_chart",
             "Last Updated (UTC)": seen.isoformat(), "Last Updated (Riyadh)": seen.astimezone(timezone(timedelta(hours=3))).isoformat(),
             "Warnings": row["warnings"]}
    return [cells.get(header, "") for header in HEADERS]


def xetra(day, hour=16, minute=35):
    return datetime(2026, 12, day, hour, minute, tzinfo=timezone.utc)


def census(rows, now=SAT, **more):
    return acquisition_census(HEADERS, rows, now=now, max_age_seconds=AGE, **more)


def test_the_newest_price_of_a_closed_exchange_is_acquired():
    rows = [quote("QQA.DE", xetra(23)), quote("QQB.DE", xetra(23, 16, 29)), quote("QQC", datetime(2026, 12, 24, 18, 0, tzinfo=timezone.utc))]
    assert "price_bar_stale:2026-12-23:2s" in rows[0][HEADERS.index("Warnings")]             # what the engine wrote that morning
    assert "price_bar_stale" not in rows[2][HEADERS.index("Warnings")]
    seen = census(rows)
    assert seen.successful == {"QQA.DE", "QQB.DE", "QQC"} and not seen.invalid
    assert seen.exchange_closed == {"QQA.DE", "QQB.DE"} and seen.quote_asof_known == seen.successful
    assert seen.reason_counts == {"exchange_closed_counted": 2}
    # The row's own verdict is as it was: whoever judges a price alone still sees the tag.
    alone = row_acquisition(dict(zip(HEADERS, rows[0])), SAT, AGE)
    assert (alone.status, alone.reason) == ("INVALID", "failed_or_quarantined_or_preserved")


@pytest.mark.parametrize("now,bar", [
    (MON, xetra(23)),                                                       # Monday morning: Xetra has not opened yet
    (JAN4, xetra(30, 13, 5)),                                               # 31 December and 1 January closed
])
def test_the_mornings_of_the_28th_and_of_the_first_day_of_record(now, bar):
    row = quote("QQA.DE", bar, now)
    assert "price_bar_stale" in row[HEADERS.index("Warnings")]
    assert census([row], now).successful == {"QQA.DE"}


@pytest.mark.parametrize("row", [
    quote("QQA.DE", xetra(22)),                                             # Xetra did hold a session on the 23rd
    quote("QQL.L", datetime(2026, 12, 23, 16, 35, tzinfo=timezone.utc)),    # London did, a short one, on the 24th
    quote("QQU", datetime(2026, 12, 23, 21, 0, tzinfo=timezone.utc)),       # New York too
    quote("QQU", datetime(2026, 11, 5, 21, 0, tzinfo=timezone.utc)),        # a fund that stopped trading
    quote("QQN.VI", xetra(23)),                                             # no calendar of that exchange here
    quote("QQA.DE", xetra(23), also="fetch_failed:HTTP 402"),
    quote("QQA.DE", xetra(23), also="kept_last_good:price"),
    quote("QQA.DE", xetra(23), also="price_unverified_live:snapshot"),
    quote("QQA.DE", xetra(23), also="xprovider_price_conflict:a=1:b=2:9%"),
    quote("QQA.DE", xetra(23), status="preserved"),                         # the price of an earlier run
    quote("QQA.DE", xetra(23), tag="price_bar_stale:2026-12-22:3s"),        # the tag speaks of another day than the receipt
    quote("QQA.DE", xetra(23), tag="price_bar_stale:2026-12-23:2s; price_bar_stale:2026-12-22:3s"),         # two tags
    quote("QQA.DE", xetra(23), tag="price_bar_stale:5"),                    # not the engine's form
    quote("QQA.DE", datetime(2026, 12, 25, 9, 0, tzinfo=timezone.utc), tag="price_bar_stale:2026-12-25:2s"),   # priced on a closed day
])
def test_everything_else_stays_not_acquired(row):
    seen = census([row])
    assert not seen.successful and len(seen.invalid) == 1
    assert not seen.exchange_closed and seen.reason_counts == {"failed_or_quarantined_or_preserved": 1} or \
        seen.reason_counts == {"acquisition_preserved": 1}


def test_a_price_without_its_own_time_is_not_excused():
    row = quote("QQA.DE", xetra(23))
    w = HEADERS.index("Warnings")
    row[w] = "; ".join(part for part in row[w].split("; ") if not part.startswith("acquisition_quote_asof"))
    assert not census([row]).successful


def test_a_price_on_a_closed_day_proves_the_calendar_wrong():
    behind = [quote("QQA.DE", xetra(23)), quote("QQB.DE", xetra(23))]
    fresh = quote("QQT.DE", xetra(24, 12, 0))                               # the calendar has Xetra closed on the 24th
    assert "price_bar_stale" not in fresh[HEADERS.index("Warnings")]
    seen = census([*behind, fresh, quote("QQC", datetime(2026, 12, 24, 18, 0, tzinfo=timezone.utc))])
    assert seen.successful == {"QQT.DE", "QQC"} and not seen.exchange_closed
    # the same proof when the newer price is itself tagged by then
    tagged = quote("QQT.DE", xetra(24, 12, 0), MON, tag="price_bar_stale:2026-12-24:2s")
    assert not census([quote("QQA.DE", xetra(23), MON), tagged], MON).successful
    # an older day off the calendar proves nothing about the days that came after the price
    older = quote("QQO.DE", datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc), tag="price_bar_stale:2026-12-20:4s")
    assert census([*behind, older]).successful == {"QQA.DE", "QQB.DE"}
    for rows in ([*behind, older, fresh], [fresh, older, *behind]):
        assert census(rows).successful == {"QQT.DE"}


def test_the_hour_of_the_retrieval_decides():
    """Read again after Xetra's Monday session, a price of Monday 03:40 UTC is as good as any other of that hour (30 hours)."""
    row, evening = quote("QQA.DE", xetra(23), MON), datetime(2026, 12, 28, 18, 0, tzinfo=timezone.utc)
    assert census([row], evening).successful == {"QQA.DE"}
    assert not census([quote("QQA.DE", xetra(23), evening)], evening).successful              # asked for after the session: too old
    late = census([row], MON + timedelta(hours=31))                                           # and 30 hours are 30 hours
    assert not late.successful and not late.exchange_closed and not late.quote_asof_known


def test_one_bad_copy_of_a_name_still_counts():
    good, bad = quote("QQA.DE", xetra(23)), quote("QQA.DE", xetra(23), also="fetch_failed:timeout")
    for rows in ([good, bad], [bad, good]):
        seen = census(rows)
        assert not seen.successful and seen.duplicates == {"QQA.DE"} and "exchange_closed_counted" not in seen.reason_counts
    assert census([good, good]).successful == {"QQA.DE"}


def test_no_calendar_no_change(monkeypatch):
    def broken(_venue):
        raise ImportError("exchange_calendars is not installed")
    monkeypatch.setattr(xs, "_calendar", broken)
    seen = census([quote("QQA.DE", xetra(23)), quote("QQC", datetime(2026, 12, 24, 18, 0, tzinfo=timezone.utc))])
    assert seen.successful == {"QQC"} and seen.reason_counts == {"failed_or_quarantined_or_preserved": 1}


def page(closed, fresh, dead):
    """A page of a closed exchange's names, names with yesterday's price and funds that stopped trading."""
    return ([quote(f"QA{i}.DE", xetra(23)) for i in range(closed)]
            + [quote(f"QF{i}", datetime(2026, 12, 24, 18, 0, tzinfo=timezone.utc)) for i in range(fresh)]
            + [quote(f"QD{i}", datetime(2026, 11, 5, 21, 0, tzinfo=timezone.utc)) for i in range(dead)])


def test_the_refresh_and_the_audit_count_alike(monkeypatch):
    """26 December in small: 60 of 1,000 names on closed exchanges, 3 dead funds. 93.7 % became 99.7 %."""
    rows = page(60, 937, 3)
    names = [row[HEADERS.index("Symbol")] for row in rows]
    task = sync.TaskResult(key="GLOBAL_MARKETS", sheet_name="Global_Markets", status="success", start_utc=SAT.isoformat())
    task._stamp_meta = {}
    first = sync._record_acquisition_census(task, HEADERS, rows, names, now=SAT)
    sync._record_acquisition_census(task, HEADERS, rows, names, origins=first, now=SAT)
    assert (task._stamp_meta["requested"], task._stamp_meta["acquired_fresh"], task._stamp_meta["acquisition_invalid"]) == (1000, 997, 3)
    assert task._stamp_meta["acquisition_reasons"] == {"exchange_closed_counted": 60, "failed_or_quarantined_or_preserved": 3}
    audit = audit_grid([HEADERS] + rows, Rule("Global_Markets", 1000, 30, 95, 99, 95), HEADERS, SAT)
    assert audit.fresh == 997 and not [line for line in audit.failures if "acquisition coverage" in line]
    # Without the calendars both say what they said on that morning.
    monkeypatch.setattr(xs, "market_day", lambda *_: None)
    assert len(sync._record_acquisition_census(task, HEADERS, rows, names, now=SAT)) == 937
    assert not coverage_validity(1000, 937).valid
    audit = audit_grid([HEADERS] + rows, Rule("Global_Markets", 1000, 30, 95, 99, 95), HEADERS, SAT)
    assert [line for line in audit.failures if "acquisition coverage 93.7 below 95%" in line]


def test_an_outage_is_not_a_holiday():
    """Every name of an open exchange two sessions behind: the page is under its limit, as before."""
    rows = [quote(f"QL{i}.L", datetime(2026, 12, 22, 16, 35, tzinfo=timezone.utc)) for i in range(60)] + page(0, 940, 0)
    seen = census(rows)
    assert len(seen.successful) == 940 and not coverage_validity(1000, len(seen.successful)).valid


@pytest.mark.parametrize("symbol,venue", [
    ("QQA.DE", "XETR"), ("QQU", "XNYS"), ("QQU.US", "XNYS"), ("QQ.B", "XNYS"), ("QQL.L", "XLON"), ("2222.SR", "XSAU"),
    ("QQN.NS", None), ("QQQ=X", None), ("QQ-USD", None), ("^QQQ", None), ("", None), ("QQ\u00e9.DE", None),
])
def test_the_exchange_of_a_name(symbol, venue):
    assert xs.venue_of(symbol) == venue


def test_market_day_answers_only_what_it_knows():
    day = xs.market_day("QQA.DE", xetra(23), SAT)
    assert day == xs.MarketDay("XETR", date(2026, 12, 23), True, 0)
    assert xs.market_day("QQL.L", datetime(2026, 12, 23, 16, 35, tzinfo=timezone.utc), SAT).held == 1
    assert xs.market_day("QQA.DE", xetra(25), SAT).session is False
    assert xs.market_day("QQA.DE", xetra(23, 23, 30), SAT).day == date(2026, 12, 24)          # Berlin's own midnight has passed
    early = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)
    for quote_at, upto in ((None, SAT), (xetra(23), None), (xetra(23).replace(tzinfo=None), SAT), (SAT, xetra(23)), (early, SAT),
                           (xetra(23), datetime(2027, 1, 9, tzinfo=timezone.utc))):
        assert xs.market_day("QQA.DE", quote_at, upto) is None


def test_the_pinned_package_knows_these_days(monkeypatch):
    """Whole-suite lane: the lean calendars above are the package's, and the closings of this winter are in it."""
    pytest.importorskip("exchange_calendars")
    monkeypatch.undo()
    for venue in VENUES:
        zone, days, ends = calendar(venue)
        real_zone, real_days, real_ends = xs._calendar(venue)
        assert str(real_zone) == str(zone)
        kept = [(d, e) for d, e in zip(real_days, real_ends) if FIRST <= d <= LAST]
        assert kept == list(zip(days, ends)), venue
    # Seen in the prices of 26 December: these exchanges had no session on the 24th and 25th, and the others had one on the 24th.
    for suffix in ("DE", "ST", "SW", "MI", "OL", "CO", "HE", "AT", "WA", "VI"):
        assert xs.market_day("QQ." + suffix, xetra(23, 15, 0), SAT).held == 0, suffix
        if suffix != "AT":                                                  # Athens trades on the 31st
            assert xs.market_day("QQ." + suffix, xetra(30, 15, 0), JAN4).held == 0, suffix
    for suffix in ("L", "PA", "AS", "BR", "MC", "LS", "US", "TO"):
        assert xs.market_day("QQ." + suffix, xetra(23, 15, 0), SAT).held == 1, suffix
