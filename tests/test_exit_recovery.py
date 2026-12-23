"""scripts/exit_recovery.py 1.0.0: a close the primary did not give, as PROVISIONAL evidence. Invented symbols and prices.

  A1  the limit is exact: five basis points of the reference are one close, a hair more is not; no floor in cents
  A2  three readings of which one stands apart are a contradiction, and the convenient pair is not chosen
  A3  two endpoints, mirrors or extracts of one delivery channel are one reading
  A4  one security under every spelling, and no other: another security, currency or venue refuses
  A5  the twenty scheduled sessions before: none absent, none replaced by an earlier day, none further apart than the limit
  A6  a recovered close vouches for nothing: not as a reading, not as one of the sessions before
  A7  a number that is no price
  A8  a quote is a closing reading only when stamped with the closing second itself; for an index no quote is
  A9  the corporate-action record: not read, and an ex-date at the missing session or right after it
  A10 what an accepted close is: the first reading by precedence, with the distance kept, and what was set aside
  A11 the words: nothing that the row's Why is read by
  B1  the primary's quote as a reading: its stamp's session, and an answer that is no quote
  B2  a vendor's daily record: refused whole when it is wrong in one place; one bar on one basis or no range
  B3  the index provider's own history
  B4  the corporate-action record: unread is never 'none'
  C1  the what-if's opener: only what the run read, refusals included, and a patch for the named symbol alone
  C2  the what-if's workbook: the run's own reads, no other read, no write
  C3  one close put into the primary's answer: the last closed session only, one bar on one basis, a whole bar always wins
"""
import datetime as dt
import json
import urllib.request
from decimal import Decimal as Dc

import pytest

from scripts import exit_plan as ep
from scripts import exit_recovery as R
from scripts import us_sessions

NY, UTC = us_sessions.NEW_YORK, dt.timezone.utc
S = dt.date(2026, 12, 22)                    # the missing session: a full day
HALF = dt.date(2026, 12, 24)                 # a half day
CLOSE = dt.datetime(2026, 12, 22, 16, 0, tzinfo=NY)


def rd(source, vendor, close, sec="QQA.US", cur="USD", venue="US", session=S, stamped=None, recovered=False):
    return R.Reading(source, vendor, sec, cur, venue, session, Dc(str(close)), stamped, None, recovered)


def hist(base="100.00", session=S, drop=(), put=None):
    out = {d: Dc(base) for d in R.preceding_sessions(session) if d not in drop}
    out.update(put or {})
    return out


def judge(readings, primary=None, second=None, actions=(), kind="share", session=S, recovered_days=(), sec="QQA.US"):
    return R.accept(session, sec, "USD", "US", readings, hist(session=session) if primary is None else primary,
                    hist(session=session) if second is None else second, None if actions is None else list(actions),
                    kind=kind, recovered_days=recovered_days, key_of=ep.security_key)


def pair(a="100.00", b="100.00", **kw):
    return [rd("primary_quote", "prima", a, stamped=CLOSE, **kw), rd("second_source", "secunda", b, **kw)]


# ---------------------------------------------------------------- A1
def test_a1_five_basis_points_of_the_reference_are_one_close_and_a_hair_more_is_not():
    assert R.within(Dc("100.00"), Dc("100.05"), Dc("100.00")) and not R.within(Dc("100.00"), Dc("100.0501"), Dc("100.00"))
    at = judge(pair("100.00", "100.05"))
    assert at.accepted and at.value == Dc("100.00") and at.apart_bp == Dc("5") and at.contradictions == []
    over = judge(pair("100.00", "100.0501"))
    assert not over.accepted and over.value is None and over.apart_bp == Dc("5.01")
    assert over.contradictions == ["prima gives 100.00 and secunda gives 100.0501, 5.010 basis points apart"]
    assert over.reasons == ["the readings do not agree within 5 basis points"]
    # the reference is the first reading by precedence, whichever way round the two are handed in
    assert judge(pair("100.00", "100.05")[::-1]).accepted and judge(pair("100.05", "100.00")).accepted
    assert not judge(pair("99.95", "100.00")).accepted                  # 5.0025 basis points of 99.95


def test_a1_no_floor_in_cents():
    cheap = judge(pair("2.00", "2.01"), primary=hist("2.00"), second=hist("2.00"))
    assert not cheap.accepted and cheap.apart_bp == Dc("50")
    assert judge(pair("2.00", "2.001"), primary=hist("2.00"), second=hist("2.00")).accepted      # exactly five basis points of 2.00
    assert R.apart_bp(Dc("728.70"), Dc("728.5656"), Dc("728.70")).quantize(Dc("0.001")) == Dc("1.844")


# ---------------------------------------------------------------- A2
def test_a2_two_that_agree_and_one_that_does_not_are_a_contradiction():
    three = [rd("official", "bourse", "100.00"), rd("primary_quote", "prima", "100.01", stamped=CLOSE), rd("second_source", "secunda", "101.00")]
    v = judge(three)
    assert not v.accepted and v.value is None and v.reference is None
    assert v.contradictions == ["bourse gives 100.00 and secunda gives 101.00, 100.000 basis points apart",
                                "prima gives 100.01 and secunda gives 101.00, 99.000 basis points apart"]
    assert [r.vendor for r in v.readings] == ["bourse", "prima", "secunda"]              # all three kept in the verdict
    assert judge(three[:2]).accepted and judge(three[:2]).value == Dc("100.00")          # without the third the two are one close


# ---------------------------------------------------------------- A3
def test_a3_two_endpoints_of_one_vendor_are_one_reading():
    same = [rd("primary_quote", "Prima", "100.00", stamped=CLOSE), rd("second_source", "prima ", "100.00")]
    v = judge(same)
    assert not v.accepted and [r.source for r in v.readings] == ["primary_quote"]
    assert v.reasons == ["fewer than two independent channels gave a usable close of 2026-12-22"]
    assert judge(same + [rd("second_source", "secunda", "100.02")]).accepted
    # a mirror host and a second endpoint are the vendor again, under another name
    assert R.channel(" EODHistoricalData ") == R.channel("eodhd.com") == "eodhd" and R.channel("query2.finance.yahoo.com") == "yahoo"
    mirror = judge([rd("second_source", "eodhd", "100.00"), rd("second_source", "eodhistoricaldata", "100.00"), rd("official", "cdn.cboe.com", "100.00"),
                    rd("official", "cboe", "100.00")])
    assert mirror.accepted and [R.channel(r.vendor) for r in mirror.readings] == ["cboe", "eodhd"]
    assert not judge([rd("second_source", "eodhd", "100.00"), rd("second_source", "eodhistoricaldata.com", "100.00")]).accepted


# ---------------------------------------------------------------- A4
def test_a4_one_security_under_every_spelling_and_no_other():
    def of(first, second, row="QQA.B"):
        return judge([rd("primary_quote", "prima", "100.00", sec=first, stamped=CLOSE), rd("second_source", "secunda", "100.00", sec=second)], sec=row)
    assert of("QQA.B", "QQA-B.US").accepted and of("QQA-B", "QQA.B.US", row="QQA-B.US").accepted
    other = of("QQA.B", "QQAB.US")
    assert not other.accepted and other.reasons == ["a reading of secunda is of QQAB.US, another security"]
    assert not of("QQAB.US", "QQAB.US").accepted                                          # both of the other security: nothing is built on them
    cur = judge([rd("primary_quote", "prima", "100.00", stamped=CLOSE), rd("second_source", "secunda", "100.00", cur="CAD")])
    ven = judge([rd("primary_quote", "prima", "100.00", stamped=CLOSE), rd("second_source", "secunda", "100.00", venue="TO")])
    for v in (cur, ven):
        assert not v.accepted and "in another currency or of another venue" in v.reasons[0]
    # a third vendor's good reading does not rescue a recovery that was offered another security's close
    assert not judge(pair() + [rd("official", "bourse", "100.00", sec="QQAB.US")]).accepted


# ---------------------------------------------------------------- A5
def test_a5_the_twenty_sessions_before_none_absent_none_replaced():
    days = R.preceding_sessions(S)
    assert len(days) == 20 and days[-1] == dt.date(2026, 12, 21) and days[0] == dt.date(2026, 11, 23) and dt.date(2026, 11, 26) not in days
    assert judge(pair()).accepted
    earlier = {dt.date(2026, 11, 20): Dc("100.00"), dt.date(2026, 11, 19): Dc("100.00")}    # more history does not stand in
    lost = judge(pair(), second=hist(drop=[dt.date(2026, 12, 9)], put=earlier))
    assert not lost.accepted and lost.reasons == ["the second source holds no close of 2026-12-09, one of the 20 sessions before"]
    mine = judge(pair(), primary=hist(drop=[dt.date(2026, 12, 21)], put=earlier))
    assert not mine.accepted and mine.reasons == ["the primary source holds no close of 2026-12-21, one of the 20 sessions before"]
    off = judge(pair(), second=hist(put={dt.date(2026, 12, 3): Dc("100.06")}))
    assert not off.accepted and off.reasons == ["the two sources differ on the close of 2026-12-03 (100.00 against 100.06)"]
    assert judge(pair(), second=hist(put={dt.date(2026, 12, 3): Dc("100.05")})).accepted
    assert R.preceding_sessions(dt.date(2025, 7, 10)) is None                              # before the calendar's table: not known
    out = R.accept(dt.date(2025, 7, 10), "QQA.US", "USD", "US", [rd("primary_quote", "prima", "100.00", session=dt.date(2025, 7, 10),
                   stamped=dt.datetime(2025, 7, 10, 16, 0, tzinfo=NY)), rd("second_source", "secunda", "100.00", session=dt.date(2025, 7, 10))],
                   {}, {}, [], key_of=ep.security_key)
    assert not out.accepted and "reach outside the exchange calendar" in out.reasons[0]


# ---------------------------------------------------------------- A6
def test_a6_a_recovered_close_vouches_for_nothing():
    v = judge(pair() + [rd("official", "bourse", "100.00", recovered=True)])
    assert v.accepted and v.set_aside == ["a reading of bourse is itself a recovered close"] and [r.vendor for r in v.readings] == ["prima", "secunda"]
    only = judge([rd("primary_quote", "prima", "100.00", stamped=CLOSE), rd("second_source", "secunda", "100.00", recovered=True)])
    assert not only.accepted and only.reasons == ["fewer than two independent channels gave a usable close of 2026-12-22"]
    # two missing sessions in a row: the first one's recovered close is in the history the second one would lean on
    chain = judge(pair(), recovered_days=[dt.date(2026, 12, 21)])
    assert not chain.accepted and chain.reasons == ["the close of 2026-12-21 is itself a recovered one and cannot vouch for another"]


# ---------------------------------------------------------------- A7
def test_a7_a_number_that_is_no_price():
    for bad in (None, True, False, 0, 0.0, -1, "0", "", "n/a", "1e", float("nan"), float("inf"), float("-inf"), "NaN", "Infinity", [], {}):
        assert R.dec(bad) is None, repr(bad)
    assert R.dec(728.7) == Dc("728.7") and R.dec("728.5656") == Dc("728.5656") and R.dec(17) == Dc("17") and R.dec(" 2.50 ") == Dc("2.50")
    assert R.dec(100.05) == Dc("100.05")                                                   # the shortest writing of the float, not its binary tail


# ---------------------------------------------------------------- A8
def test_a8_a_quote_is_a_closing_reading_only_when_stamped_with_the_closing_second():
    def at(day, hh, mm, ss=0, us=0):
        return dt.datetime(day.year, day.month, day.day, hh, mm, ss, us, tzinfo=NY)
    is_close = R.stamp_is_close
    assert R.close_instant(HALF) == at(HALF, 13, 0) and R.close_instant(S) == at(S, 16, 0) and R.close_instant(dt.date(2026, 12, 25)) is None
    # the half day: a second before, the close itself, a second after, fourteen minutes after, the ordinary closing hour
    assert [is_close(x, HALF) for x in (at(HALF, 12, 59, 59), at(HALF, 13, 0), at(HALF, 13, 0, 1), at(HALF, 13, 14), at(HALF, 16, 0))] == [
        False, True, False, False, False]
    assert is_close(at(S, 16, 0), S) and is_close(dt.datetime(2026, 12, 22, 21, 0, tzinfo=UTC), S)
    assert [is_close(x, S) for x in (at(S, 15, 59, 59), at(S, 16, 0, 1), at(S, 16, 14), at(S, 16, 0, 0, 500000))] == [False] * 4
    assert not is_close(dt.datetime(2026, 12, 22, 16, 0), S) and not is_close(None, S)     # no zone, no stamp: no evidence
    assert not is_close(at(dt.date(2026, 12, 23), 16, 0), S)                               # the next session's close is not this one's
    # an index has its own clock and holiday schedule: no quote of it is a closing reading here, whatever its stamp
    assert not any(is_close(x, S, "index") for x in (at(S, 16, 0), at(S, 16, 15), at(S, 16, 15, 1)))
    late = judge([rd("primary_quote", "prima", "100.00", stamped=at(S, 16, 14)), rd("second_source", "secunda", "100.00")])
    assert not late.accepted and late.set_aside == ["the quote of prima is not stamped at the close of 2026-12-22"]
    assert late.reasons == ["fewer than two independent channels gave a usable close of 2026-12-22"]
    half = [rd("primary_quote", "prima", "100.00", session=HALF, stamped=at(HALF, 16, 0)), rd("second_source", "secunda", "100.00", session=HALF)]
    assert not judge(half, session=HALF).accepted
    half[0] = rd("primary_quote", "prima", "100.00", session=HALF, stamped=at(HALF, 13, 0))
    assert judge(half, session=HALF).accepted
    closed = judge(pair(session=dt.date(2026, 12, 25)), session=dt.date(2026, 12, 25))
    assert not closed.accepted and closed.reasons == ["2026-12-25 is not a session of the exchange"]
    idx = [rd("primary_quote", "prima", "17.35", sec="^VIX", stamped=at(S, 16, 15)), rd("second_source", "secunda", "17.35", sec="^VIX")]
    only = judge(idx, primary=hist("17.00"), second=hist("17.00"), kind="index", sec="^VIX")
    assert not only.accepted and only.set_aside == ["the quote of prima is not stamped at the close of 2026-12-22"]
    assert judge(idx[1:] + [rd("official", "bourse", "17.35", sec="^VIX")], primary=hist("17.00"), second=hist("17.00"), kind="index", sec="^VIX").accepted


# ---------------------------------------------------------------- A9
def test_a9_the_corporate_action_record():
    assert judge(pair(), actions=None).reasons == ["the corporate-action record was not read"]
    assert judge(pair(), actions=[]).accepted
    assert judge(pair(), actions=[(dt.date(2026, 12, 21), "dividend"), (dt.date(2026, 12, 28), "dividend")]).accepted    # before, and well after
    on = judge(pair(), actions=[(S, "dividend")])
    assert not on.accepted and on.reasons == ["a dividend goes ex on 2026-12-22, at the missing session or right after it"]
    after = judge(pair(), actions=[(dt.date(2026, 12, 23), "dividend")])
    assert not after.accepted and after.reasons == ["a dividend goes ex on 2026-12-23, at the missing session or right after it"]
    both = judge(pair(), actions=[(S, "split"), (S, "dividend")])
    assert both.reasons == ["a dividend and a split go ex on 2026-12-22, at the missing session or right after it"]
    # "right after" is the next scheduled session: after Thursday 24 Dec that is Monday 28 Dec
    late = judge(pair(session=HALF)[:1] + [rd("second_source", "secunda", "100.00", session=HALF)], session=HALF,
                 actions=[(dt.date(2026, 12, 28), "split")])
    assert late.set_aside == ["the quote of prima is not stamped at the close of 2026-12-24"]      # CLOSE is of 22 Dec
    stamped = [rd("primary_quote", "prima", "100.00", session=HALF, stamped=dt.datetime(2026, 12, 24, 13, 0, tzinfo=NY)),
               rd("second_source", "secunda", "100.00", session=HALF)]
    assert judge(stamped, session=HALF, actions=[(dt.date(2026, 12, 28), "split")]).reasons == [
        "a split goes ex on 2026-12-28, at the missing session or right after it"]
    assert judge(stamped, session=HALF, actions=[(dt.date(2026, 12, 29), "split")]).accepted


# ---------------------------------------------------------------- A10
def test_a10_an_accepted_close_is_the_first_reading_by_precedence():
    three = [rd("second_source", "secunda", "100.02"), rd("primary_quote", "prima", "100.01", stamped=CLOSE), rd("official", "bourse", "100.00")]
    v = judge(three)
    assert v.accepted and v.value == Dc("100.00") and v.reference.vendor == "bourse" and v.rule == "recovery 1.0.0"
    assert [r.vendor for r in v.readings] == ["bourse", "prima", "secunda"] and v.apart_bp == Dc("2")
    two = judge(three[:2])
    assert two.accepted and two.value == Dc("100.01") and two.reference.source == "primary_quote"
    # a quote that is no closing reading is set aside by the rule, and the other two still stand
    idx = [rd("official", "bourse", "17.35", sec="^VIX"), rd("second_source", "secunda", "17.35", sec="^VIX"),
           rd("primary_quote", "prima", "17.30", sec="^VIX", stamped=dt.datetime(2026, 12, 23, 9, 41, tzinfo=UTC))]
    w = judge(idx, primary=hist("17.00"), second=hist("17.00"), kind="index", sec="^VIX")
    assert w.accepted and w.value == Dc("17.35") and w.set_aside == ["the quote of prima is not stamped at the close of 2026-12-22"]
    other_day = judge(pair() + [rd("official", "bourse", "55.00", session=dt.date(2026, 12, 21))])
    assert other_day.accepted and other_day.set_aside == ["a reading of bourse is of 2026-12-21, another session"]


# ---------------------------------------------------------------- A11
def test_a11_no_word_that_the_rows_why_is_read_by():
    assert " - " not in R.PROVISIONAL and ";" not in R.PROVISIONAL
    said = []
    for v in (judge(pair("100.00", "101.00")), judge(pair(), actions=None), judge(pair(), actions=[(S, "split")]),
              judge(pair(), second=hist(drop=[dt.date(2026, 12, 9)])), judge(pair(), recovered_days=[dt.date(2026, 12, 21)]),
              judge(pair() + [rd("official", "bourse", "1.00", recovered=True)]), judge(pair(sec="QQAB.US")),
              judge([rd("primary_quote", "prima", "100.00", stamped=None), rd("second_source", "secunda", "100.00", cur="CAD")])):
        said += v.reasons + v.contradictions + v.set_aside
    assert len(said) >= 8
    for words in said:
        assert " - " not in words and ";" not in words and not words.startswith("NOT READ"), words


# ---------------------------------------------------------------- B1
READ = dt.datetime(2026, 12, 23, 10, 0, tzinfo=UTC)


def chart(price=100.0, stamp=1797973200, symbol="QQA", currency="USD", zone="America/New_York", error=None):
    return {"chart": {"result": [{"meta": {"symbol": symbol, "currency": currency, "exchangeTimezoneName": zone,
                                             "regularMarketPrice": price, "regularMarketTime": stamp}}], "error": error}}


def test_b1_the_primarys_quote_is_a_reading_of_the_session_its_stamp_falls_in():
    r, why = R.primary_quote(chart(), "prima", READ)
    assert why == "" and (r.source, r.vendor, r.security, r.currency, r.venue) == ("primary_quote", "prima", "QQA", "USD", "US")
    assert r.session == S and r.close == Dc("100.0") and r.stamped == dt.datetime(2026, 12, 22, 21, 0, tzinfo=UTC) and R.stamp_is_close(r.stamped, S)
    late, _ = R.primary_quote(chart(stamp=1797973200 + 13 * 3600), "prima", READ)                # 10:00 UTC of the 23rd: before that day's open
    assert late.session == dt.date(2026, 12, 23) and not R.stamp_is_close(late.stamped, S)
    assert R.primary_quote(chart(zone="Europe/Paris"), "prima", READ)[0].venue == "Europe/Paris"
    assert R.primary_quote(chart(zone="America/Chicago", symbol="^VIX"), "prima", READ)[0].venue == "US"
    for bad, said in ((chart(error={"code": "Not Found"}), "the primary answered with an error"),
                      (chart(price=None), "the primary's quote carries no usable price or stamp"),
                      (chart(price=0), "the primary's quote carries no usable price or stamp"),
                      (chart(price=float("inf")), "the primary's quote carries no usable price or stamp"),
                      (chart(stamp=None), "the primary's quote carries no usable price or stamp"),
                      (chart(stamp=True), "the primary's quote carries no usable price or stamp"),
                      (chart(stamp=float("nan")), "the primary's quote carries no usable price or stamp"),
                      (chart(stamp=1797973200 + 86400), "the primary's quote is stamped after it was read"),
                      ({}, "the primary's answer is not a quote"), (None, "the primary's answer is not a quote"),
                      ({"chart": {"result": [], "error": None}}, "the primary's answer is not a quote"),
                      ({"chart": {"result": None, "error": None}}, "the primary's answer is not a quote"),
                      ("<html>", "the primary's answer is not a quote"), ({"chart": []}, "the primary's answer is not a quote")):
        assert R.primary_quote(bad, "prima", READ) == (None, said), said


# ---------------------------------------------------------------- B2
def eod(*rows):
    return [{"date": d, "open": o, "high": h, "low": lo, "close": c} for d, o, h, lo, c in rows]


def test_b2_a_daily_record_is_refused_whole_when_it_is_wrong_in_one_place():
    def rec(rows, session=S):
        return R.daily_record(rows, session, "second_source", "secunda", "QQA.US", "USD", "US", READ)
    good = eod(("2026-12-21", 99.0, 101.0, 98.5, 100.0), ("2026-12-22", 100.2, 100.9, 99.8, 100.5))
    r, closes, why = rec(good)
    assert why == "" and closes == {dt.date(2026, 12, 21): Dc("100.0"), S: Dc("100.5")}
    assert (r.source, r.vendor, r.session, r.close, r.open, r.high, r.low, r.stamped) == (
        "second_source", "secunda", S, Dc("100.5"), Dc("100.2"), Dc("100.9"), Dc("99.8"), None)
    none, closes, why = rec(good[:1])
    assert none is None and why == "" and list(closes) == [dt.date(2026, 12, 21)]                # the session is simply not there yet
    for bad, said in (({"error": "Unauthenticated"}, "the record is not a list of days"), ([], "the record is not a list of days"),
                      ("Forbidden", "the record is not a list of days"), (None, "the record is not a list of days"),
                      (good + ["x"], "the record holds a row that is no day"),
                      (good + eod(("22/12/2026", 1, 1, 1, 1)), "the record holds a date that is no date"),
                      (good + eod(("2026-12-22", 1, 1, 1, 1)), "the record holds 2026-12-22 twice"),
                      (good + eod(("2026-12-24", 1, 1, 1, 1)), "the record holds 2026-12-24, a day after it was read"),
                      (eod(("2026-12-21", 1, 1, 1, 0)) + good[1:], "the record holds no usable close of 2026-12-21"),
                      (eod(("2026-12-21", 1, 1, 1, float("inf"))) + good[1:], "the record holds no usable close of 2026-12-21"),
                      (eod(("2026-12-21", 1, 1, 1, "n/a")) + good[1:], "the record holds no usable close of 2026-12-21"),
                      (eod(("2026-12-21", 1, 1, 1, None)) + good[1:], "the record holds no usable close of 2026-12-21")):
        assert rec(bad) == (None, {}, said), said


def test_b2_one_bar_on_one_basis_or_no_range_at_all():
    def bar(o, h, lo, c):
        return R.daily_record(eod(("2026-12-22", o, h, lo, c)), S, "second_source", "secunda", "QQA.US", "USD", "US", READ)[0]
    whole = bar(100.2, 100.9, 99.8, 100.5)
    assert (whole.open, whole.high, whole.low) == (Dc("100.2"), Dc("100.9"), Dc("99.8"))
    for o, h, lo, c in ((100.2, 100.4, 99.8, 100.5),          # a close above the high
                        (100.2, 100.9, 100.6, 100.5),          # a close under the low
                        (101.0, 100.9, 99.8, 100.5),           # an open above the high
                        (None, 100.9, 99.8, 100.5), (100.2, None, 99.8, 100.5), (100.2, 100.9, 0, 100.5), (100.2, "x", 99.8, 100.5)):
        r = bar(o, h, lo, c)
        assert r.close == Dc("100.5") and (r.open, r.high, r.low) == (None, None, None), (o, h, lo, c)
    assert R.coherent_range(17.5, 18.22, 17.08, Dc("17.35")) == (Dc("17.5"), Dc("18.22"), Dc("17.08"))
    assert R.coherent_range(None, None, None, Dc("17.35")) == (None, None, None)              # a close-only index: no range is made up


# ---------------------------------------------------------------- B3
def test_b3_the_index_providers_own_history():
    text = "DATE,OPEN,HIGH,LOW,CLOSE\n12/18/2026,21.190000,21.190000,17.150000,17.390000\n12/21/2026,17.74,17.94,16.85,17.00\n12/22/2026,17.50,18.22,17.08,17.35\n"
    r, closes, why = R.index_history(text, S, "bourse", "^VIX", READ)
    assert why == "" and (r.source, r.vendor, r.security, r.currency, r.venue, r.close) == ("official", "bourse", "^VIX", "USD", "US", Dc("17.35"))
    assert closes[dt.date(2026, 12, 18)] == Dc("17.390000") and (r.open, r.high, r.low) == (Dc("17.50"), Dc("18.22"), Dc("17.08"))
    assert R.index_history(text.replace("12/22/2026,17.50,18.22,17.08,17.35\n", ""), S, "bourse", "^VIX", READ)[0] is None
    for bad, said in ((None, "the index history is not text"), ("", "the index history does not open with its header"),
                      ("<html>Access denied</html>", "the index history does not open with its header"),
                      ("DATE,CLOSE\n12/22/2026,17.35", "the index history does not open with its header"),
                      ("DATE,OPEN,HIGH,LOW,CLOSE\n2026-12-22,1,1,1,1", "the index history holds a line that is no day"),
                      ("DATE,OPEN,HIGH,LOW,CLOSE\n12/22/2026,1,1,1", "the index history holds a line that is no day"),
                      ("DATE,OPEN,HIGH,LOW,CLOSE\n12/22/26,1,1,1,1", "the index history holds a line that is no day"),
                      ("DATE,OPEN,HIGH,LOW,CLOSE\n13/45/2026,1,1,1,1", "the record holds a date that is no date"),
                      ("DATE,OPEN,HIGH,LOW,CLOSE\n12/22/2026,1,1,1,1\n12/22/2026,1,1,1,1", "the record holds 2026-12-22 twice"),
                      ("DATE,OPEN,HIGH,LOW,CLOSE\n12/24/2026,1,1,1,1", "the record holds 2026-12-24, a day after it was read"),
                      ("DATE,OPEN,HIGH,LOW,CLOSE\n12/22/2026,1,1,1,", "the record holds no usable close of 2026-12-22"),
                      ("DATE,OPEN,HIGH,LOW,CLOSE", "the record is not a list of days")):
        assert R.index_history(bad, S, "bourse", "^VIX", READ) == (None, {}, said), said


# ---------------------------------------------------------------- B4
def test_b4_an_unread_corporate_action_record_is_never_none():
    got = R.actions_record([{"date": "2026-12-18", "value": 2.26}], [{"date": "2026-06-10", "split": "2.000000/1.000000"}])
    assert got == [(dt.date(2026, 6, 10), "split"), (dt.date(2026, 12, 18), "dividend")]
    assert R.actions_record([], []) == []
    for dividends, splits in ((None, []), ([], None), ({"error": "x"}, []), ([{"date": "soon"}], []), ([], ["x"]), ([{"value": 1}], [])):
        assert R.actions_record(dividends, splits) is None
    assert judge(pair(), actions=R.actions_record([{"date": "2026-12-23"}], [])).reasons == [
        "a dividend goes ex on 2026-12-23, at the missing session or right after it"]


# ---------------------------------------------------------------- C1
from tests.test_exit_plan import Book, Resp, Sheet  # noqa: E402 - the workbook and answer doubles of the exit plan's own tests


def ychart(rows, off=-18000, adj=True, symbol="QQA"):
    """rows = [(day, open, high, low, close)]; a None price is a null cell; the stamp is the session's open in New York."""
    ts = [int(dt.datetime(d.year, d.month, d.day, 14, 30, tzinfo=UTC).timestamp()) for d, *_ in rows]
    cols = {key: [r[i + 1] for r in rows] for i, key in enumerate(("open", "high", "low", "close"))}
    ind = {"quote": [dict(cols, volume=[1000] * len(rows))]}
    if adj:
        ind["adjclose"] = [{"adjclose": list(cols["close"])}]
    return {"chart": {"result": [{"meta": {"symbol": symbol, "gmtoffset": off, "currency": "USD"}, "timestamp": ts, "indicators": ind}], "error": None}}


def req(sym, host="query1.example"):
    return urllib.request.Request("https://%s/v8/finance/chart/%s?range=1y&interval=1d" % (host, sym))


def test_c1_the_what_if_reads_only_what_the_run_read():
    served = {"QQA": ychart([(dt.date(2026, 12, 21), 99.0, 101.0, 98.0, 100.0)]), "%5EVIX": ychart([(dt.date(2026, 12, 21), 17.0, 18.0, 16.0, 17.0)], symbol="^VIX")}
    calls, flaky = [], {"n": 0}

    def inner(r, timeout):
        calls.append(r.full_url)
        sym = r.full_url.split("/chart/")[1].split("?")[0]
        if sym == "TWICE":                                   # refused once, answered the second time: the order is part of the answer
            flaky["n"] += 1
            if flaky["n"] == 1:
                raise TimeoutError("slow")
            return Resp(b"second")
        if sym not in served:
            e = Exception("404")
            e.code = 404
            raise e
        return Resp(json.dumps(served[sym]).encode())
    rec = R.RecordingOpener(inner)
    with rec(req("QQA"), 5) as a:
        first = a.read()
    assert json.loads(first) == served["QQA"] and len(calls) == 1
    with rec(req("%5EVIX"), 5) as a:
        a.read()
    with pytest.raises(Exception) as gone:
        rec(req("NONE"), 5)
    assert gone.value.code == 404
    with pytest.raises(TimeoutError):
        rec(req("TWICE"), 5)
    with rec(req("TWICE"), 5) as a:
        assert a.read() == b"second"
    assert [(R.chart_symbol(u), kind) for u, kind, _ in rec.calls] == [("QQA", "body"), ("^VIX", "body"), ("NONE", "error"), ("TWICE", "error"), ("TWICE", "body")]
    assert json.loads(rec.body_of("^VIX")) == served["%5EVIX"] and rec.body_of("NONE") is None and rec.body_of("ZZZ") is None
    assert R.chart_symbol(req("%5EVIX").full_url) == "^VIX" and R.chart_symbol("https://x/y") == ""
    replay = R.ReplayOpener(rec.calls, {"^VIX": lambda p: {"patched": p["chart"]["result"][0]["meta"]["symbol"]}})
    with replay(req("QQA"), 5) as a:
        assert a.read() == first                                                        # byte for byte
    with replay(req("%5EVIX"), 5) as a:
        assert json.loads(a.read()) == {"patched": "^VIX"}
    with pytest.raises(Exception) as again:
        replay(req("NONE"), 5)
    assert again.value.code == 404 and not isinstance(again.value, R.WhatIfWrites)
    with pytest.raises(Exception) as slow:
        replay(req("TWICE"), 5)
    assert slow.value.code is None and not isinstance(slow.value, R.WhatIfWrites)      # the first answer: the refusal
    with replay(req("TWICE"), 5) as a:
        assert a.read() == b"second"
    assert replay.violations == []
    # a request the run did not make: one more of the same address, and another address. A reader that catches the exception
    # and goes on does not hide it: the list holds it, without the query
    for extra in (req("QQA"), req("QQA", host="query2.example"), urllib.request.Request("https://second.example/api/eod/QQA.US?api_token=SECRET")):
        try:
            replay(extra, 5)
        except Exception as exc:  # noqa: BLE001 - as fetch_chart() does
            assert isinstance(exc, R.WhatIfWrites)
    assert replay.violations == ["a request the run did not make: query1.example/v8/finance/chart/QQA",
                                 "a request the run did not make: query2.example/v8/finance/chart/QQA",
                                 "a request the run did not make: second.example/api/eod/QQA.US"]
    assert len(calls) == 5 and "SECRET" not in "".join(replay.violations)                # the replay asked nobody


# ---------------------------------------------------------------- C2
def test_c2_the_what_if_workbook_reads_the_runs_reads_and_writes_nothing():
    real = Book({"Lots": Sheet([["Symbol", "Shares"], ["QQA.US", 240]]), "Page": Sheet([["old"]])})
    book = R.RecordingBook(real)
    assert book.worksheet("Lots").get("A1:B") == [["Symbol", "Shares"], ["QQA.US", 240]]
    assert book.worksheet("Lots").batch_get(["A1:A"]) == [[["Symbol"], ["QQA.US"]]]
    real.tabs["Lots"].values[1][1] = 241
    assert book.worksheet("Lots").get("A1:B")[1][1] == 241                              # the run's second read of the range: the order is kept
    with pytest.raises(Exception) as none:
        book.worksheet("Nowhere")
    assert type(none.value).__name__ == "WorksheetNotFound"
    book.worksheet("Page").update(values=[["new"]], range_name="A1")                    # the run itself writes as before
    assert real.tabs["Page"].values == [["new"]] and real.tabs["Page"].updates == 1 and book.worksheet("Page").row_count == 500
    assert book.add_worksheet("Made", 1, 1) is real.tabs["Made"] and book.faithful
    what = book.what_if()
    real.tabs["Lots"].values[1][1] = 999                                                # the sheet moves on: the what-if does not
    assert what.worksheet("Lots").get("A1:B")[1][1] == 240 and what.worksheet("Lots").get("A1:B")[1][1] == 241
    assert what.worksheet("Lots").batch_get(["A1:A"]) == [[["Symbol"], ["QQA.US"]]] and what.violations == []
    for unread in (lambda: what.worksheet("Lots").get("A1:B"),                          # a third read of a range the run read twice
                   lambda: what.worksheet("Lots").get("A1:Z"), lambda: what.worksheet("Page").get("A1"),
                   lambda: what.worksheet("Lots").batch_get(["B1:B"])):
        with pytest.raises(R.WhatIfWrites):
            unread()
    for write in (lambda: what.worksheet("Page").update(values=[["x"]], range_name="A1"), lambda: what.worksheet("Page").resize(rows=1),
                  lambda: what.add_worksheet("T", 1, 1), lambda: what.worksheet("Lots").clear()):
        with pytest.raises(R.WhatIfWrites):
            write()
    assert len(what.violations) == 8 and what.violations[0] == "a read the run did not make: Lots get"
    assert what.violations[4] == "a write or an unknown call: Page.update" and what.violations[6] == "a write or an unknown call on the workbook: add_worksheet"
    with pytest.raises(Exception) as still:
        what.worksheet("Nowhere")
    assert type(still.value).__name__ == "WorksheetNotFound"
    assert real.tabs["Page"].values == [["new"]] and real.tabs["Page"].updates == 1 and "T" not in real.tabs
    again = book.what_if()                                                              # each what-if starts from the run's reads, whole
    assert again.worksheet("Lots").get("A1:B")[1][1] == 240 and again.violations == []
    assert R.raw_closes(ychart([(dt.date(2026, 12, 21), 99.0, 101.0, 98.0, 100.0), (dt.date(2026, 12, 22), 100.2, 100.9, 99.8, None)])) == {
        dt.date(2026, 12, 21): Dc("100.0")} and R.raw_closes(None) == {} and R.raw_closes({"chart": {}}) == {}


# ---------------------------------------------------------------- C3
D21, D22, D23 = dt.date(2026, 12, 21), dt.date(2026, 12, 22), dt.date(2026, 12, 23)


def test_c3_one_close_put_into_the_primarys_answer():
    lost = ychart([(D21, 99.0, 101.0, 98.0, 100.0), (D22, 100.2, 100.9, 99.8, None)])       # the range is there, the close is not
    assert [b[0] for b in ep.parse_chart(lost)] == [D21]
    new, why = R.patch_chart(lost, D22, D22, Dc("100.5"))
    assert why == "" and [b[0] for b in ep.parse_chart(new)] == [D21, D22]
    assert ep.parse_chart(new)[-1] == (D22, 100.2, 100.9, 99.8, 100.5, 1.0) and ep.unadjusted_days(new) == []
    assert lost["chart"]["result"][0]["indicators"]["quote"][0]["close"][1] is None       # the run's own answer is untouched
    assert R.patch_chart(lost, D22, D22, Dc("101.0")) == (None, "the close does not stand inside the primary's own range of that session")
    assert R.patch_chart(lost, D22, D22, Dc("99.7"))[0] is None
    assert R.patch_chart(lost, D21, D22, Dc("100.0")) == (None, "only the last closed session is filled")
    assert R.patch_chart(lost, D22, None, Dc("100.5")) == (None, "only the last closed session is filled")
    whole = ychart([(D21, 99.0, 101.0, 98.0, 100.0), (D22, 100.2, 100.9, 99.8, 100.4)])
    assert R.patch_chart(whole, D22, D22, Dc("100.5")) == (None, "the primary holds a close of that session")


def test_c3_a_bar_missing_whole_takes_one_sources_own_range_or_none():
    empty = ychart([(D21, 17.74, 17.94, 16.85, 17.0), (D22, None, None, None, None), (D23, 17.26, 17.38, 17.15, 17.3)], off=-21600, symbol="^VIX")
    rng = (Dc("17.50"), Dc("18.22"), Dc("17.08"))
    new, why = R.patch_chart(empty, D22, D22, Dc("17.35"), rng)
    assert why == "" and [b[:5] for b in ep.parse_chart(new)] == [(D21, 17.74, 17.94, 16.85, 17.0), (D22, 17.5, 18.22, 17.08, 17.35), (D23, 17.26, 17.38, 17.15, 17.3)]
    assert R.patch_chart(empty, D22, D22, Dc("17.35")) == (None, "no source gives that session's range as one bar with the close")
    assert R.patch_chart(empty, D22, D22, Dc("18.50"), rng)[0] is None                    # the close outside that source's range
    part = ychart([(D21, 99.0, 101.0, 98.0, 100.0), (D22, 100.2, None, 99.8, None)])
    assert R.patch_chart(part, D22, D22, Dc("100.5"), (Dc("100.2"), Dc("100.9"), Dc("99.8"))) == (
        None, "the primary gives part of that session's range, and a bar is not put together from two sources")
    absent = ychart([(D21, 99.0, 101.0, 98.0, 100.0), (D23, 100.6, 100.8, 100.1, 100.7)])      # no cell at all for the 22nd
    new, why = R.patch_chart(absent, D22, D22, Dc("100.5"), (Dc("100.2"), Dc("100.9"), Dc("99.8")))
    assert why == "" and [b[0] for b in ep.parse_chart(new)] == [D21, D22, D23] and ep.parse_chart(new)[1][4] == 100.5
    stamps = new["chart"]["result"][0]["timestamp"]
    assert stamps == sorted(stamps) and len(stamps) == 3 and len(new["chart"]["result"][0]["indicators"]["quote"][0]["volume"]) == 3
    bare = ychart([(D21, 99.0, 101.0, 98.0, 100.0), (D22, 100.2, 100.9, 99.8, None)], adj=False)
    new, why = R.patch_chart(bare, D22, D22, Dc("100.5"))
    assert why == "" and "adjclose" not in new["chart"]["result"][0]["indicators"] and ep.unadjusted_days(new) is None      # no adjustment is made up
    for junk in (None, {}, [], "x", {"chart": {"result": []}}, {"chart": {"result": [{"timestamp": [1], "indicators": {"quote": [{"open": []}]}}]}}):
        assert R.patch_chart(junk, D22, D22, Dc("100.5")) == (None, "the primary's answer is not a chart")
