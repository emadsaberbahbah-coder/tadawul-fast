"""PR 1316, 55420bee39c130c72532b6b874306919bca4b8b7. Run alongside the evidence suites.

Offline synthetic 104-week replays. Only a single stock has a stray holiday
row. The SPY calendar and every exchange-session price are unchanged within
each pair of tests. The registered bootstrap memoizes identical calls only.
These checks assume the extra row is ignored. If the implementation instead
rejects it, assert the specific calendar error only in the extra-row cases.
"""
from __future__ import annotations

import sys
from functools import lru_cache
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_portfolio_evidence_review_a1859e8b as a  # noqa: E402

pe, q, x = a.pe, a.q, a.x
FRIDAY, HOLIDAY, TUESDAY = "2027-01-15", "2027-01-18", "2027-01-19"
_boot = lru_cache(None)(pe.stationary_bootstrap_lower)


@pytest.fixture(autouse=True)
def _cache_identical_draws(monkeypatch):
    def lower(data, block, **kwargs):
        return _boot(tuple(data), block, **kwargs)
    monkeypatch.setattr(pe, "stationary_bootstrap_lower", lower)
    assert q.cal.sessions(FRIDAY, TUESDAY) == [FRIDAY, TUESDAY]


def _feed(factor, holiday_factor=None):
    def edit(args):
        bars = args[2]
        for row in bars:
            if row["symbol"] == q.CODE and row["date"] < TUESDAY:
                row["adj_close"] = row["close"] * factor
        if holiday_factor is not None:
            friday, = [r for r in bars if (r["symbol"], r["date"]) == (q.CODE, FRIDAY)]
            bars.append(dict(friday, date=HOLIDAY, volume=0, adj_close=friday["close"] * holiday_factor))
            bars.sort(key=lambda r: (r["symbol"], r["date"]))
    return a._feed(edit)


def _finish(prior):
    result = x._report(q._run(x.END, q._at_cutoff(prior)))
    assert result["weeks"] == 104
    return result


@pytest.mark.parametrize("extra", [False, True])
@pytest.mark.parametrize("factor,kind", [(0.50, "corporate_action"), (0.99, "dividend")])
def test_first_observation_uses_the_exchange_pair(extra, factor, kind):
    # The optional holiday row copies Friday's prices with zero volume.
    with _feed(factor, factor if extra else None):
        first = q._run(q.EARLY)
        result = _finish(x._save(first, q.EARLY))
    events = [(e["date"], e["kind"]) for e in first["new_events"] if e["symbol"] == q.CODE]
    assert events == [(TUESDAY, kind)], (events, result["reading"], result["unresolved_corporate_actions"])
    expected = kind == "dividend"
    if expected:
        assert x._holding(first)["dividends"] == pytest.approx(19.096)
    assert result["checks"]["corporate_actions_resolved"] is expected
    assert x._good(result) is expected


@pytest.mark.parametrize("extra", [False, True])
@pytest.mark.parametrize("revised", [False, True])
def test_dispute_uses_the_same_exchange_pair_as_freezing(extra, revised):
    # Freeze the Jan 19 dividend before any holiday row is present.
    with _feed(0.99):
        first = q._run(q.EARLY)
        assert x._holding(first)["dividends"] == pytest.approx(19.096)
        prior = x._save(first, q.EARLY)
    # A stale holiday adjustment can conceal a revision. An unadjusted
    # holiday row can create a false withdrawal for an unchanged pair.
    holiday_factor = 0.99 if revised else 1.0
    with _feed(0.50 if revised else 0.99, holiday_factor if extra else None):
        seen = q._run(q.OBSERVED, prior)
        result = _finish(x._save(seen, q.OBSERVED, prior))
    assert x._holding(seen)["dividends"] == pytest.approx(19.096)
    disputes = [d for d in seen["new_disputes"] if (d["symbol"], d["date"], d["kind"]) ==
                (q.CODE, TUESDAY, "event")]
    assert bool(disputes) is revised, (disputes, result["reading"], result["unresolved_corporate_actions"])
    assert result["checks"]["corporate_actions_resolved"] is (not revised)
    assert x._good(result) is (not revised)
