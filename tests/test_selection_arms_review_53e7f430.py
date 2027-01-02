"""PR 1406, the review of its third head (ChatGPT's ruling on message 209). The reviewer's sentences, as the ruling wrote them,
each against the behaviour that the ruling asks for; what must go on proving a hold comes from series of closes through the
engine's own arithmetic. All data are synthetic; the recorder and the ledger use the offline fixtures of
test_selection_arms_record.py. The sentences of the first two tests reached "kept (the same)" on 53e7f430.
"""
import datetime as dt

import pytest

import test_selection_arms_record as t
from core import market_condition as mc

x, lake = t.x, t.lake
DAY = dt.date(2026, 12, 31)
ROW = {"investability_status": "WATCHLIST", "recommendation": "HOLD", "final_action": "WATCH", "asset_class": "EQUITY"}
FLAT = [100.0] * 250                                    # a year at the 250-close high


def _says(closes, vix=None):
    """(the state, the reason) that the engine gives for the US market on a series of closes."""
    m = mc.metrics(closes, vix, "us")
    return mc.classify(m), "Market on hold: " + mc.describe("us", mc.classify(m), m, DAY)


def _proves(reason):
    return x.hold_of({**ROW, "block_reason": reason}, x.clarification()["terms"], ["2026-12-31"])


def _week(k, reason):
    """The held week of the ruling, every held row with this reason."""
    ruled, _risky = t.a_held_week(k)
    k.reading()
    for r in k.said.values():
        if r["block_reason"] == t.HELD:
            r["block_reason"] = reason
    return ruled


def _stops(k, reason):
    assert _proves(reason) is False
    _week(k, reason)
    with pytest.raises(x.Contradiction, match="a row speaks of a market hold that it does not prove"):
        t.look(k, t.SUNDAY)
    assert k.weeks() == [] and not k.weeks(x.TABLES[1])


def _kept(k, reason):
    assert _proves(reason) is True
    _week(k, reason)
    assert t.look(k, t.SUNDAY) == "recorded" and t.the_record(k)["reference"] == []
    t.fixed(k)
    assert x.reconcile(t.shelf(), t.REG, t.PROTO, lambda: t.TUESDAY)[t.F] == "kept (the same)"


@pytest.mark.parametrize("figures", [
    "S&P 500 fund -20.0% over 5 closes, S&P 500 fund 9.0% under its 250-close high",
    "S&P 500 fund -12.0% over 5 closes",
])
def test_p1_drawdown_figures_that_closes_cannot_give_together(lake, figures):
    """The 250-close high includes the close five sessions earlier."""
    _stops(lake, f"Market on hold: the US market in a drawdown as of 2026-12-31 ({figures})")


@pytest.mark.parametrize("figure", ["8.0", "7.9", "7.6"])
def test_c_a_weak_reading_over_the_most_that_closes_can_show(lake, figure):
    """Today's close is one of the 50, and a weak market meets none of the lines that come first."""
    _stops(lake, f"Market on hold: the US market weak as of 2026-12-31 (S&P 500 fund {figure}% under its 50-close average)")


@pytest.mark.parametrize("closes, state, figures", [
    ([100.0 * (1 - 0.0799) ** (i / 5) for i in range(1, 6)], "drawdown", "S&P 500 fund -8.0% over 5 closes"),                # a fall of 7.99 per cent: the figure alone, at its most
    ([100.0 * (1 - 0.08) ** (i / 5) for i in range(1, 6)], "drawdown", "S&P 500 fund -8.0% over 5 closes, S&P 500 fund 8.0% under its 250-close high"),
    ([100.0 * (1 - 0.12) ** (i / 10) for i in range(1, 11)], "drawdown", "S&P 500 fund -6.2% over 5 closes, S&P 500 fund 12.0% under its 250-close high"),
    (t.WEAKEST, "weak", "S&P 500 fund 7.5% under its 50-close average"),                                                      # the most that a weak market can show
    ([99.98], "weak", "S&P 500 fund 0.0% under its 50-close average"),
])
def test_what_closes_do_give_goes_on_proving_a_hold(lake, closes, state, figures):
    label, reason = _says(FLAT + closes)
    words = {"drawdown": "in a drawdown", "weak": "weak"}[state]
    assert label == state and reason == f"Market on hold: the US market {words} as of 2026-12-31 ({figures})"
    _kept(lake, reason)


def test_the_bounds_of_a_weak_market_follow_from_the_closes():
    """A <= (49 H + C) / 50 and C / H > 0.92 keep the reading under 7.852565; the lines of the states that come first leave 7.5."""
    assert round(49 * 0.08 / 49.92 * 100, 6) == 7.852564 and 49 * 0.08 / 49.92 * 100 < 7.852565
    m = mc.metrics(FLAT + t.WEAKEST, None, "us")
    assert mc.classify(m) == "weak" and 7.45 <= -m["vs50"] < 7.55 and m["r1"] > -2.0 and m["r5"] > -3.0 and m["dd"] > -8.0 and m["vol20"] < 25.0
    # the same closes with one of them moved to a line that a weak market does not meet are no weak market any more
    tail = t.WEAKEST[-7:]
    for moved, state in (([*tail[:-1], 91.99], "crash_day"), ([*tail[:-2], 93.86, 92.0], "drawdown"), ([*tail[:2], 99.5, *tail[3:]], "stress")):
        assert mc.classify(mc.metrics(FLAT + [100.0] * 43 + moved, None, "us")) == state, moved
