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
VENUES = {  # zone, opening, end of a session, closed weekdays, short days
    "XETR": ("Europe/Berlin", (9, 0), (17, 30), "12-24 12-25 12-31 01-01", {"12-30": (14, 0)}),
    "XLON": ("Europe/London", (8, 0), (16, 30), "12-25 12-28 01-01", {"12-24": (12, 30), "12-31": (12, 30)}),
    "XNYS": ("America/New_York", (9, 30), (16, 0), "12-25 01-01", {"12-24": (13, 0)}),
}
FIRST, LAST = date(2026, 12, 14), date(2027, 1, 8)


def calendar(venue):
    zone, begin, end, closed, short = VENUES[venue]               # a venue that is not listed here has no calendar
    tz, days = ZoneInfo(zone), []
    day = FIRST
    while day <= LAST:
        if day.weekday() < 5 and day.strftime("%m-%d") not in closed.split():
            days.append(day)
        day += timedelta(days=1)
    opens = [datetime(d.year, d.month, d.day, *begin, tzinfo=tz).astimezone(timezone.utc) for d in days]
    ends = [datetime(d.year, d.month, d.day, *short.get(d.strftime("%m-%d"), end), tzinfo=tz).astimezone(timezone.utc) for d in days]
    return tz, tuple(days), tuple(opens), tuple(ends)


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
    for hour, counted in ((12, True), (16, True), (17, False)):                               # while the session runs none has been held; it ends at 16:30
        asked = datetime(2026, 12, 28, hour, 0, tzinfo=timezone.utc)
        assert bool(census([quote("QQA.DE", xetra(23), asked)], asked).successful) is counted, hour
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


# ---------------------------------------------------------------- after ChatGPT's review of 7c802854 (HOLD: 9 of its 23 cases failed)
@pytest.mark.parametrize("bar,counted", [
    (xetra(22), False), (xetra(22, 23, 30), False), (xetra(23, 4, 30), False), (xetra(23, 7, 59), False), (xetra(23, 8, 0), True), (xetra(23, 16, 29), True), (xetra(23), True)])
def test_a_price_from_before_the_opening_is_older_than_that_session(bar, counted):
    """P1-1. Xetra held 08:00 to 16:30 UTC on the 23rd: a price of 04:30 that morning is older than all of it, and took 18 of 20 names over the 95 %."""
    rows = [quote("QQA.DE", bar), *page(0, 18, 1)]
    assert "price_bar_stale" in rows[0][HEADERS.index("Warnings")]
    seen = census(rows)
    assert len(seen.successful) == 18 + counted and coverage_validity(20, len(seen.successful)).valid is counted
    day = xs.market_day("QQA.DE", bar, SAT)
    assert (day.session, day.opened and day.held == 0) == (True, counted)


@pytest.mark.parametrize("hour,counted", [(7, False), (9, True)])
def test_a_price_belongs_to_a_session_that_has_opened(hour, counted):
    """The session of Monday is not over at 09:30, and a price of 07:00 is of no session at all (a tag of the engine is never that young: it is set by hand)."""
    row = quote("QQA.DE", datetime(2026, 12, 28, hour, 0, tzinfo=timezone.utc), datetime(2026, 12, 28, 9, 30, tzinfo=timezone.utc), tag="price_bar_stale:2026-12-28:2s")
    assert bool(census([row], datetime(2026, 12, 28, 9, 40, tzinfo=timezone.utc)).successful) is counted


def without(row, *tokens, sheet=None):
    """The row less these tokens of its receipt; sheet: the hour that the older stamps of the sheet say."""
    row, w = list(row), HEADERS.index("Warnings")
    row[w] = "; ".join(part for part in row[w].split("; ") if part.partition(":")[0] not in tokens)
    if sheet:
        row[HEADERS.index("Last Updated (UTC)")] = sheet.isoformat()
        row[HEADERS.index("Last Updated (Riyadh)")] = sheet.astimezone(timezone(timedelta(hours=3))).isoformat()
    return row


@pytest.mark.parametrize("evening", [False, True])
@pytest.mark.parametrize("gone", ["", "acquisition_status", "acquisition_acquired_at", "acquisition_quote_asof", "acquisition_provider"])
def test_only_a_whole_receipt_says_when_a_price_was_asked_for(gone, evening):
    """P1-2. Asked for on Monday evening, after Xetra's session, in a row whose sheet stamp says 03:40 that morning: without the word "success" the older
    stamp took the place of the receipt's own hour, and the price of the 23rd was counted."""
    asked = datetime(2026, 12, 28, 18, 40, tzinfo=timezone.utc) if evening else MON
    row = without(quote("QQA.DE", xetra(23), asked), gone, sheet=MON)
    assert ("price_bar_stale" in row[HEADERS.index("Warnings")]) and (gone or "acquisition_status:success" in row[HEADERS.index("Warnings")])
    assert census([row], asked).successful == ({"QQA.DE"} if not gone and not evening else set())
    # An ordinary row, without the tag, is judged as ever: by the sheet's stamp where it carries no receipt.
    plain = without(quote("QQB.DE", MON - timedelta(minutes=5), asked), "acquisition_status", "acquisition_acquired_at", "acquisition_provider", sheet=MON)
    assert "price_bar_stale" not in plain[HEADERS.index("Warnings")] and census([plain], asked).successful == {"QQB.DE"}


@pytest.mark.parametrize("asked", [SAT, datetime(2026, 12, 28, 18, 40, tzinfo=timezone.utc)])
@pytest.mark.parametrize("token", ["acquisition_status", "acquisition_acquired_at", "acquisition_provider", "acquisition_quote_asof", "note"])
def test_the_tag_inside_another_word_is_no_tag(token, asked):
    """Taken out of the status "price_bar_stale:2026-12-23:2s" it left no status at all, and the sheet's older stamp said the hour again. The tag is a word of its
    own; a receipt that holds it holds no receipt, and the row stays what the tag makes it."""
    w, tag = HEADERS.index("Warnings"), "price_bar_stale:2026-12-23:2s"
    own = without(quote("QQA.DE", xetra(23), asked), "price_bar_stale", sheet=SAT if asked == SAT else MON)
    inside, both = without(own, token), without(quote("QQA.DE", xetra(23), asked), token, sheet=SAT if asked == SAT else MON)
    for row in (inside, both):                                               # in place of the word's value alone, and beside a tag that is one
        row[w] += "; %s:%s" % (token, tag)
    beside = list(own)
    beside[w] += "; %s %s" % (token, tag)
    assert tag not in own[w] and all(tag in row[w] for row in (inside, both, beside))
    for row in (inside, both, beside):
        assert not census([row], asked).successful, (token, row[w])
    assert bool(census([own], asked).successful) and not census([own], asked).exchange_closed      # without the tag it is an ordinary row, as ever


def test_a_damaged_receipt_takes_no_page_over_its_limit():
    """The reviewer's case on 10459636: the refresh said 19 of 20 instead of 18, and the audit 95 % and a pass instead of 90 %."""
    evening = datetime(2026, 12, 28, 18, 40, tzinfo=timezone.utc)
    damaged = without(quote("QQA.DE", xetra(23), evening), "acquisition_status", "price_bar_stale", sheet=MON)
    damaged[HEADERS.index("Warnings")] += "; acquisition_status:price_bar_stale:2026-12-23:3s"
    rows = [damaged, *[quote(f"QF{i}", evening - timedelta(hours=1), evening) for i in range(18)], quote("QD0", datetime(2026, 11, 5, 21, 0, tzinfo=timezone.utc), evening)]
    seen = census(rows, evening)
    audit = audit_grid([HEADERS, *rows], Rule("Global_Markets", 20, 30, 95, 99, 95), HEADERS, evening)
    assert (len(seen.successful), audit.fresh) == (18, 18) and not seen.exchange_closed
    assert not coverage_validity(20, 18).valid and [line for line in audit.failures if "acquisition coverage 90.0 below 95%" in line]


@pytest.mark.parametrize("change,counted", [({}, True), ({"acquisition_status": "preserved"}, False), ({"acquisition_status": "Success"}, True), ({"acquisition_provider": "eodhd"}, False), ({"acquisition_provider": ""}, False), ({"acquisition_acquired_at": "2026-12-26"}, False)])
def test_the_receipt_may_stand_in_fields_of_its_own(change, counted):
    row = quote("QQA.DE", xetra(23))
    said = {part.partition(":")[0]: part.partition(":")[2] for part in row[HEADERS.index("Warnings")].split("; ") if part.startswith("acquisition_")}
    heads, cells = [*HEADERS, *said], [*without(row, *said), *{**said, **change}.values()]
    assert (acquisition_census(heads, [cells], now=SAT, max_age_seconds=AGE).successful == {"QQA.DE"}) is counted


def test_every_spelling_is_of_the_same_exchange_and_of_no_other():
    """P1-3: "Use explicit known venue aliases for this check. Avoid mapping every exchange in a country to a single calendar"."""
    from core.analysis import opportunity_builder as builder
    from core.symbols import normalize
    known, table = normalize.EXCHANGE_SUFFIXES, {**builder._VENUE_CAL_EXT_MAP, **builder._VENUE_CAL_MAP}
    for other, suffix in xs._SPELLINGS.items():
        assert "." + other in known and other not in table and suffix in table, other      # the project's mappings know it, and it has no calendar of its own
        assert xs.venue_of("QQA." + other) == xs.venue_of("QQA." + suffix) == table[suffix]
        assert "." + suffix not in known or known["." + suffix] == known["." + other], other
    for yahoo, eodhd in normalize._YAHOO_TO_EODHD_SUFFIX.items():
        assert xs.venue_of("QQA." + yahoo) == xs.venue_of("QQA." + eodhd)      # (the NSE: none under either)
    for alone in ("BE", "DU", "HM", "SZ", "SHE", "NS", "NSE", "VN", "HOSE", "AE", "DFM", "ADX", "QA", "KW", "EG", "PS"):
        assert "." + alone in known and xs.venue_of("QQA." + alone) is None, alone


LONDON = (datetime(2026, 12, 24, 12, 35, tzinfo=timezone.utc), datetime(2026, 12, 28, 12, 0, tzinfo=timezone.utc), datetime(2026, 12, 29, 3, 40, tzinfo=timezone.utc))
XETRA = (xetra(23), xetra(24, 12), SAT)


@pytest.mark.parametrize("name,witness,when", [("QQA.DE", "QQT.DE", XETRA), ("QQA.DE", "QQT.XETRA", XETRA), ("QQA.XETRA", "QQT.DE", XETRA), ("QQA.L", "QQT.L", LONDON), ("QQA.L", "QQT.LSE", LONDON), ("QQA.L", "QQT.LN", LONDON)])
def test_a_calendar_is_proved_wrong_under_any_spelling_of_its_exchange(name, witness, when):
    bar, off_day, seen = when
    assert census([quote(name, bar, seen)], seen).successful == {name}
    rows = [quote(name, bar, seen), quote(witness, off_day, seen)]
    for order in (rows, rows[::-1]):
        assert census(order, seen).successful == {witness}


@pytest.mark.parametrize("state,also", [("success", ""), ("preserved", ""), ("success", "fetch_failed:HTTP 402"), ("success", "xprovider_price_conflict:a=1:b=2:9%"), ("preserved", "kept_last_good:price")])
def test_a_price_that_is_not_counted_itself_still_speaks_of_its_exchange(state, also):
    """P1-3: "Keep the evidence that contradicts a calendar separate from eligibility for a successful acquisition"."""
    witness, w = quote("QQB.DE", xetra(24, 12)), HEADERS.index("Warnings")
    witness[w] += "; " + also if also else ""                              # said of the row after its receipt was written
    if state == "preserved":
        assert sync._mark_preserved_acquisitions(HEADERS, [witness], {"QQB.DE"}) == 1
    seen = census([quote("QQA.DE", xetra(23)), witness])
    assert seen.successful == ({"QQB.DE"} if (state, also) == ("success", "") else set()) and not seen.exchange_closed
    for silent in (without(witness, "acquisition_quote_asof"), quote("QQB.DE", xetra(23, 12)), quote("QQB.OL", xetra(24, 12)), quote("QQB.DE", xetra(24, 12), also="fetch_failed:HTTP 402")):
        assert "QQA.DE" in census([quote("QQA.DE", xetra(23)), silent]).successful      # no time of a price, a day with a session, another exchange, the engine's own word for a failed request
    later = without(witness, "acquisition_quote_asof")
    later[w] += "; acquisition_quote_asof:2026-12-27T12:00:00+00:00"                     # a time that has not come yet shows nothing
    assert "QQA.DE" in census([quote("QQA.DE", xetra(23)), later]).successful


@pytest.mark.parametrize("kept", [False, True])
def test_the_refresh_and_the_audit_count_alike_beside_a_kept_witness(kept):
    """P1-3: the kept price lost its word between the two, and the audit reached the 95 % that the refresh had missed."""
    rows = [quote("QQA.DE", xetra(23)), quote("QQB.DE", xetra(24, 12)), *page(0, 18, 0)]
    names = [row[HEADERS.index("Symbol")] for row in rows]
    task = sync.TaskResult(key="GLOBAL_MARKETS", sheet_name="Global_Markets", status="success", start_utc=SAT.isoformat())
    task._stamp_meta = {}
    first = sync._record_acquisition_census(task, HEADERS, rows, names, now=SAT)
    held = {"QQB.DE"} if kept else set()
    assert "QQA.DE" not in first and sync._mark_preserved_acquisitions(HEADERS, rows, held) == kept
    last = sync._record_acquisition_census(task, HEADERS, rows, names, origins=first, noncurrent=held, now=SAT)
    audit = audit_grid([HEADERS, *rows], Rule("Global_Markets", 20, 30, 95, 99, 95), HEADERS, SAT)
    assert audit.fresh == len(last) == 19 - kept and "exchange_closed_counted" not in task._stamp_meta["acquisition_reasons"]
    asked = sync._record_acquisition_census(task, HEADERS, rows, [name for name in names if name != "QQB.DE"], now=SAT)      # a row that nobody asked for speaks too
    assert "QQA.DE" not in asked and len(asked) == 18


@pytest.mark.parametrize("origins,noncurrent,counted", [({"QQA.DE", "QQB.DE"}, (), 2), ({"QQA.DE"}, (), 1), ({"QQA.DE", "QQB.DE"}, {"QQB.DE"}, 1), (set(), (), 0), ({"QQC"}, (), 0)])
def test_the_number_told_is_that_of_the_final_count(origins, noncurrent, counted):
    """P2: none was counted in the end, and one was told."""
    rows = [quote("QQA.DE", xetra(23)), quote("QQB.DE", xetra(23)), quote("QQC", datetime(2026, 12, 24, 18, 0, tzinfo=timezone.utc))]
    task = sync.TaskResult(key="GLOBAL_MARKETS", sheet_name="Global_Markets", status="success", start_utc=SAT.isoformat())
    task._stamp_meta = {}
    last = sync._record_acquisition_census(task, HEADERS, rows, ["QQA.DE", "QQB.DE", "QQC"], origins=origins, noncurrent=noncurrent, now=SAT)
    assert last == origins - set(noncurrent)
    told = task._stamp_meta["acquisition_reasons"]
    assert told.get("exchange_closed_counted", 0) == counted == len(last - {"QQC"}) and (counted or "exchange_closed_counted" not in told)


def test_market_day_answers_only_what_it_knows():
    day = xs.market_day("QQA.DE", xetra(23), SAT)
    assert day == xs.MarketDay("XETR", date(2026, 12, 23), True, True, 0)
    assert xs.market_day("QQA.DE", xetra(23, 7, 59), SAT) == xs.MarketDay("XETR", date(2026, 12, 23), True, False, 1)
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
        zone, days, opens, ends = calendar(venue)
        real_zone, real_days, real_opens, real_ends = xs._calendar(venue)
        assert str(real_zone) == str(zone)
        kept = [one for one in zip(real_days, real_opens, real_ends) if FIRST <= one[0] <= LAST]
        assert kept == list(zip(days, opens, ends)), venue
    # Seen in the prices of 26 December: these exchanges had no session on the 24th and 25th, and the others had one on the 24th.
    for suffix in ("DE", "ST", "SW", "MI", "OL", "CO", "HE", "AT", "WA", "VI"):
        assert xs.market_day("QQ." + suffix, xetra(23, 15, 0), SAT).held == 0, suffix
        if suffix != "AT":                                                  # Athens trades on the 31st
            assert xs.market_day("QQ." + suffix, xetra(30, 15, 0), JAN4).held == 0, suffix
    for suffix in ("L", "PA", "AS", "BR", "MC", "LS", "US", "TO"):
        assert xs.market_day("QQ." + suffix, xetra(23, 15, 0), SAT).held == 1, suffix
