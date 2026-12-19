"""PR 1316 at 11520c98bad8d7a74a6e67601671dfd87e4d543a. Offline synthetic tests.

Run alongside the other portfolio evidence tests. A zero-volume holiday
observation can appear more than once across provider vintages. Its price
must never create or date an economic event. Keep the veto for a genuine
exchange-session restatement. Only identical bootstrap calls are memoized.
"""
from __future__ import annotations

import sys
from functools import lru_cache
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_portfolio_evidence_review_55420bee as t  # noqa: E402

pe, q, x, a = t.pe, t.q, t.x, t.a
_boot = lru_cache(None)(pe.stationary_bootstrap_lower)


@pytest.fixture(autouse=True)
def _memoize(monkeypatch):
    def lower(data, block, **kw):
        return _boot(tuple(data), block, **kw)
    monkeypatch.setattr(pe, "stationary_bootstrap_lower", lower)
    assert q.cal.sessions(t.FRIDAY, t.TUESDAY) == [t.FRIDAY, t.TUESDAY]


def _feed(holiday_close, friday_close=11.0):
    def edit(args):
        rows = args[2]
        friday, = [r for r in rows if (r["symbol"], r["date"]) == (q.CODE, t.FRIDAY)]
        if holiday_close is not None:
            # Only this close varies in the holiday-only revision cases.
            rows.append(dict(friday, date=t.HOLIDAY, volume=0, close=holiday_close))
        friday.update(close=friday_close, adj_close=friday_close)
        rows.sort(key=lambda r: (r["symbol"], r["date"]))
    return a._feed(edit)


def _prior():
    with _feed(11.0):
        first = q._run(q.EARLY)
    assert x._holding(first)["exit_date"] == q.EXIT
    assert not [e for e in first["new_events"] if e["symbol"] == q.CODE]
    return x._save(first, q.EARLY)


def _replay(prior, holiday_close, friday_close=11.0):
    with _feed(holiday_close, friday_close):
        seen = q._run(q.OBSERVED, prior)
    saved = x._save(seen, q.OBSERVED, prior)
    # The source returns to its original values. No verified resolution
    # arrived, so a genuine dispute must still count.
    with _feed(11.0):
        result = t._finish(saved)
    return seen, result


@pytest.mark.parametrize("holiday_close", [None, 11.0, 10.90, 10.75, 5.50])
def test_holiday_close_alone_never_changes_the_trade_or_decision(holiday_close):
    seen, result = _replay(_prior(), holiday_close)
    assert result["weeks"] == 104
    assert x._good(result), (seen["new_events"], x._holding(seen)["status"],
                             result["unresolved_corporate_actions"], result["reading"])
    assert result["checks"]["corporate_actions_resolved"]
    assert result["unresolved_corporate_actions"] == 0
    assert x._holding(seen)["exit_date"] == q.EXIT
    assert not [e for e in seen["new_events"] if e["symbol"] == q.CODE]


def test_preexisting_holiday_price_is_inert_before_first_decision():
    prior = _prior()
    # Represent a pre-decision store written by 11520c98 even if a future
    # collector filters the holiday on input. Preserve all original clocks.
    if not any(r["symbol"] == q.CODE and r["date"] == t.HOLIDAY for r in prior["bars"]):
        friday, = [r for r in prior["bars"] if (r["symbol"], r["date"]) == (q.CODE, t.FRIDAY)]
        prior["bars"].append(dict(friday, date=t.HOLIDAY, volume=0))
    assert not prior["decisions"]
    seen, result = _replay(prior, 10.75)
    assert x._holding(seen)["exit_date"] == q.EXIT
    assert result["checks"]["corporate_actions_resolved"] and x._good(result)


@pytest.mark.parametrize("holiday_close", [None, 11.0])
def test_real_friday_restatement_still_withholds(holiday_close):
    seen, result = _replay(_prior(), holiday_close, friday_close=10.75)
    assert any(d["symbol"] == q.CODE and d["date"] == t.FRIDAY and d["field"] == "close"
               for d in seen["new_disputes"])
    assert not result["checks"]["corporate_actions_resolved"] and not x._good(result)
    assert not [e for e in seen["new_events"] if e["date"] == t.HOLIDAY]
