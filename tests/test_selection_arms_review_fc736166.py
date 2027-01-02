"""PR 1406, the review of its second head (ChatGPT's ruling on message 208). The reviewer's reproductions, as they were written
in the ruling, each against the behaviour that the ruling asks for. All data are synthetic; the recorder and the ledger use the
offline fixtures of test_selection_arms_record.py. Every case here fails on fc736166.
"""
import datetime as dt

import pytest

import test_selection_arms_record as t

x, lake = t.x, t.lake
UTC = dt.timezone.utc
ROW = {"investability_status": "WATCHLIST", "recommendation": "HOLD", "final_action": "WATCH", "asset_class": "EQUITY"}


@pytest.mark.parametrize("kind", ["ETF", "FUND"])
def test_p1_1_a_held_fund_is_not_taken_out_by_its_risk(lake, kind):
    """The engine holds such an instrument for the market and does not ask its selection tier of it: a risk of 41 explains nothing."""
    ruled, _ = t.a_held_week(lake)
    lake.reading()
    lake.week["captures"] = {**t.PAGES, **t.ML}
    lake.more = [t.on(lake, ruled[0], asset_class=kind, industry="Asset Management", risk_score="41")]
    with pytest.raises(x.Contradiction):
        t.look(lake, t.SUNDAY)
    assert lake.weeks() == [] and not lake.weeks(x.TABLES[1])


@pytest.mark.parametrize("state, figure", [
    ("under stress", "VIX 2.0"),
    ("in a drawdown", "S&P 500 fund +2.0% over 5 closes"),
    ("on a crash day", "S&P 500 fund +4.0% on the day"),
    ("weak", "S&P 500 fund 200.0% under its 50-close average"),
])
def test_p1_2_a_reading_that_the_state_cannot_have_proves_no_hold(lake, state, figure):
    reason = f"Market on hold: the US market {state} as of 2026-12-31 ({figure})"
    assert x.hold_of({**ROW, "block_reason": reason}, x.clarification()["terms"], ["2026-12-31"]) is False
    ruled, _ = t.a_held_week(lake)
    lake.reading()
    lake.said[ruled[0]]["block_reason"] = reason
    with pytest.raises(x.Contradiction, match="a row speaks of a market hold that it does not prove"):
        t.look(lake, t.SUNDAY)
    assert lake.weeks() == [] and not lake.weeks(x.TABLES[1])


def test_p1_2_what_stays():
    """The sentence without a figure, and a weak reading that rounds to 0.0 per cent."""
    terms = x.clarification()["terms"]
    for sentence in ("weak as of 2026-12-31", "weak as of 2026-12-31 (S&P 500 fund 0.0% under its 50-close average)", "on a crash day as of 2026-12-31",
                     "in a drawdown as of 2026-12-31", "under stress as of 2026-12-31"):
        assert x.hold_of({**ROW, "block_reason": "Market on hold: the US market " + sentence}, terms, ["2026-12-31"]) is True, sentence
    assert x.hold_of({**ROW, "block_reason": "Market on hold: the US market on a crash day as of 2026-12-31 (S&P 500 fund +3.1% on the day)"}, terms, ["2026-12-31"]) is False


def test_p2_a_half_day_closes_early():
    """26 Nov 2027 closes at 18:00 UTC by the registered calendar: right before it, at it, and after it."""
    assert t.pr._calendar(dt.datetime(2027, 11, 26, 19, tzinfo=UTC))[0].close_at("2027-11-26") == dt.datetime(2027, 11, 26, 18, tzinfo=UTC)
    assert x.hold_days("2027-11-26", dt.datetime(2027, 11, 26, 17, 59, 59, 999999, tzinfo=UTC)) == ["2027-11-24"]
    assert x.hold_days("2027-11-26", dt.datetime(2027, 11, 26, 18, tzinfo=UTC)) == ["2027-11-24", "2027-11-26"]
    assert x.hold_days("2027-11-26", dt.datetime(2027, 11, 26, 19, tzinfo=UTC)) == ["2027-11-24", "2027-11-26"]
