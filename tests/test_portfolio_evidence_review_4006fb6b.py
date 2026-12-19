"""Independent offline review of PR 1316, 4006fb6bd3c848e71503bd2fb15cbc56691c5155.

Run this file alongside the existing portfolio evidence tests with pytest.
The dates, calendar extension, instruments and trades are synthetic. These
tests use the registered bootstrap with identical calls memoized. They do
not need credentials or access to a live archive.
"""
from __future__ import annotations

import sys
from functools import lru_cache
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_portfolio_evidence_review_a1859e8b as a  # noqa: E402

pe, q, x, v = a.pe, a.q, a.x, a.v
_bootstrap = lru_cache(None)(pe.stationary_bootstrap_lower)


@pytest.fixture(autouse=True)
def _memoize_only(monkeypatch):
    def lower(data, block, **kw):
        return _bootstrap(tuple(data), block, **kw)
    monkeypatch.setattr(pe, "stationary_bootstrap_lower", lower)


@pytest.mark.parametrize("gap", ["none", "adj_close", "row"])
def test_frozen_dividend_cannot_move_and_pay_again(gap):
    first = q._run(q.EARLY, dividend=True)
    old = x._save(first, q.EARLY)
    h = x._holding(first)
    assert h["shares"] == 248 and h["dividends"] == pytest.approx(19.096)
    assert q.cal.sessions("2027-01-19", "2027-01-21") == ["2027-01-19", x.ACTION, "2027-01-21"]

    def edit(args):
        if gap == "none":
            return
        live = []
        for r in args[2]:
            if (r["symbol"], r["date"]) == (q.CODE, x.ACTION):
                if gap == "row":
                    continue
                r = dict(r, adj_close=None)
            live.append(r)
        args[2] = live

    with a._feed(edit):
        seen = q._run(q.OBSERVED, old, dividend=True)
        saved = x._save(seen, q.OBSERVED, old)
        at = q._at_cutoff(saved, dividend=True)
        final = q._run(x.END, at, dividend=True)
    result = x._report(final)
    assert result["weeks"] == 104
    assert x._holding(final)["dividends"] == pytest.approx(h["dividends"]), (
        seen["new_events"], result["unresolved_corporate_actions"], result["reading"])
    assert not [e for e in seen["new_events"] if e["symbol"] == q.CODE and e["date"] == "2027-01-21"]
    assert result["checks"]["corporate_actions_resolved"] and x._good(result)


@pytest.mark.parametrize("timing", ["original", "after_lock"])
def test_earlier_memberships_require_ownership_on_record(timing):
    with a._terminal():
        day = "2029-01-03"
        prior = x._save(q._run(day), day)
    assert len(prior["owner_receipts"]) == 1
    assert prior["members"] and prior["owners"]
    if timing == "after_lock":
        # Simulate an archive inconsistency before the first decision.
        # Keep the earlier memberships and every digest unchanged.
        for k in ("owners", "owner_receipts"):
            prior[k] = [dict(row, recorded_on="2029-01-05T21:01:00.000000Z") for row in prior[k]]
    with a._terminal(change_from=a.JAN4):
        try:
            res = q._run(x.END, prior)
        except pe.Stop:
            if timing == "original":
                raise
            return
    result = x._report(res)
    assert not x._good(result), (res["new_decision"]["owners"], result["max_drawdown"], result["reading"])
    if timing == "original":
        assert result["max_drawdown"] < -0.38
        assert res["new_decision"]["owners"] == len(prior["owners"])
        assert res["late_discoveries"]["owners"] == 2 * len(a.HELD)


@pytest.mark.parametrize("projected", [True, False])
@pytest.mark.parametrize("case", ["different_ids", "bad_first", "bad_last", "blank"])
def test_claim_validation_is_order_independent(projected, case):
    good = v._claim(projected=projected)
    later = v._claim(projected=projected, **v.LATER_RUN)
    if case == "different_ids":
        pe.check_decision_origin([v._record()], [later, good])
        return
    if case == "blank":
        rows = [good, v._claim(projected=projected, at="", **v.LATER_RUN)]
    else:
        wrong = v._claim(projected=projected, at="2029-01-09T21:59:59.000000Z")
        rows = [wrong, good] if case == "bad_first" else [good, wrong]
    with pytest.raises(pe.Stop):
        pe.check_decision_origin([v._record()], rows)


def test_restatement_through_exit_even_if_action_is_later():
    # P2 comment 4985951062. Affected sessions include the exit itself.
    first = q._run(q.EARLY)
    assert x._holding(first)["exit_date"] == q.EXIT
    prior = x._save(first, q.EARLY)

    def restate(args):
        for row in args[2]:
            if row["symbol"] == q.CODE and row["date"] <= q.EXIT:
                for key in ("open", "close", "adj_close"):
                    row[key] *= 0.5

    with a._feed(restate):
        seen = q._run(q.OBSERVED, prior)
    assert any(d["symbol"] == q.CODE and d["date"] == q.EXIT and d["field"] == "open"
               for d in seen["new_disputes"])
    assert any(e["symbol"] == q.CODE and e["date"] < q.EXIT and e["basis"] == "discrepancy"
               for e in a._base(seen)["ca_events"])
    saved = x._save(seen, q.OBSERVED, prior)
    result = x._report(q._run(x.END, q._at_cutoff(saved)))
    assert not result["checks"]["corporate_actions_resolved"] and not x._good(result)
