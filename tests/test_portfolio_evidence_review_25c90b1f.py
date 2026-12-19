"""Offline PR 1316 review, exact head 25c90b1f. All data are synthetic.

Use the two preceding review fixtures. The calendar extension is synthetic.
Only the bootstrap is stubbed here. Adapter changes to pass genuine receipt
or timing fields through the fixture are fine. Do not reseal damaged inputs
or assign pre-cutoff availability to a missing input first supplied later.
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_portfolio_evidence_review_86899234 as q  # noqa: E402

pe, x = q.pe, q.x


@pytest.fixture(autouse=True)
def fast_boot(monkeypatch):
    monkeypatch.setattr(pe, "stationary_bootstrap_lower", lambda data, block, **kw: 1e-4 if data else None)


@pytest.mark.parametrize("omit", [None, "entries", "calls"])
def test_the_first_complete_run_cannot_add_old_backfills(omit):
    # Both have identical evidence at the formation close. Only one receives
    # restored old inputs between that close and the first full report.
    prior = q._at_cutoff(omit=omit)
    same = x._report(q._run(x.END, prior, omit=omit))
    if omit == "entries":
        assert len(q.GAPS) == 12
        assert same["c3_completed_issuers"] == 29 and not x._good(same)
    if omit is None:
        assert x._good(same)
    later = x._report(q._run(x.END, prior))
    q._assert_same(same, later)


@pytest.fixture(scope="module")
def locked_store():
    prior = q._at_cutoff()
    first = q._run(x.END, prior)
    return x._save(first, x.END, prior)


@pytest.mark.parametrize("fault", [
    None, "wrong_cutoff", "wrong_evidence_clock", "future_clock", "wrong_run",
    "duplicate", "lost_bars", "changed_bar",
])
def test_decision_integrity_or_stop(locked_store, fault):
    saved = dict(locked_store)
    assert len(saved["decisions"]) == 1
    d = dict(saved["decisions"][0])
    saved["decisions"] = [d]
    if fault == "wrong_cutoff":
        d["cutoff"] = "2029-01-06"
    elif fault == "wrong_evidence_clock":
        d["evidence_cutoff"] = "2029-01-08T14:30:00.000000Z"
    elif fault == "future_clock":
        d["recorded_on"] = "2099-01-01T00:00:00.000000Z"
    elif fault == "wrong_run":
        d["recorded_run"] = "pe-20290109T220000Z-abcdef98"
    elif fault == "duplicate":
        saved["decisions"].append(dict(d, recorded_run="pe-20290109T220000Z-abcdef98"))
    elif fault == "lost_bars":
        saved["bars"] = [r for r in saved["bars"] if (r["symbol"], r["date"]) not in q.GAPS]
        assert len(locked_store["bars"]) - len(saved["bars"]) == 12
    elif fault == "changed_bar":
        saved["bars"] = [dict(r, open=12.0) if (r["symbol"], r["date"]) == (q.CODE, q.ENTRY)
                         else r for r in saved["bars"]]
    if fault is None:
        again = q._run("2029-01-10", saved)
        assert again["new_decision"] is None
        assert x._good(x._report(again))
    else:
        with pytest.raises(pe.Stop):
            x._report(q._run("2029-01-10", saved))


def _base(res):
    return res["periods"]["forward"]["sims"]["c3"]["base"]


@pytest.mark.parametrize("venue", ["NYSE", "NASDAQ"])
def test_future_lists_cannot_reprice_a_past_halt(venue):
    first = q._run(q.EARLY, omit="halt", venue="NYSE")
    saved = x._save(first, q.EARLY)
    replay = q._run("2027-09-30", saved, omit="halt", venue=venue)
    assert _base(first)["flags"]["provisional"] > 0
    old = [(r["date"], r["wealth"]) for r in _base(first)["daily"]]
    new = [(r["date"], r["wealth"]) for r in _base(replay)["daily"] if r["date"] <= q.EARLY]
    assert new == old


@pytest.mark.parametrize("missing", [None, "previous", "ex_date"])
def test_withdrawal_needs_the_actual_frozen_price_pair(missing):
    # An older valid Jan 15 bar exists. It cannot replace the Jan 19
    # predecessor of the Jan 20 event when the Jan 19 adjustment is missing.
    a = q._run(q.EARLY, dividend=True)
    saved = x._save(a, q.EARLY)
    assert any(r["date"] == x.ACTION and r["kind"] == "dividend" for r in saved["events"])
    change = None
    if missing:
        day = "2027-01-19" if missing == "previous" else x.ACTION
        change = (day, {"adj_close": None})
    mid = q._run(q.OBSERVED, saved, dividend=False, change=change)
    withdrawn = [r for r in mid["new_disputes"]
                 if (r["symbol"], r["date"], r["kind"]) == (q.CODE, x.ACTION, "event")]
    assert bool(withdrawn) is (missing is None)
    assert x._holding(mid)["dividends"] == x._holding(a)["dividends"]


@pytest.mark.parametrize("prices,crosses", [
    ((2490.2395, 2490.2395), False),
    ((2490.241, 2490.2395), True),
    ((2490.2395, 2490.241), True),
])
def test_every_minor_revision_can_cross_the_same_boundary(prices, crosses):
    base = 2490.240
    assert pe.whole_shares(2500, base, 1.0) == 1
    assert any(pe.whole_shares(2500, p, 1.0) == 0 for p in prices) is crosses
    prior = None
    for day, price in zip((q.EARLY, q.OBSERVED, "2027-03-02"), (base, *prices)):
        res = q._run(day, prior, change=(q.ENTRY, {"open": price}))
        prior = x._save(res, day, prior)
    # Restoring the old quote is not independent evidence of resolution.
    original = (q.ENTRY, {"open": base})
    frozen = q._at_cutoff(prior, change=original)
    final = x._report(q._run(x.END, frozen, change=original))
    assert final["checks"]["corporate_actions_resolved"] is (not crosses)
    assert x._good(final) is (not crosses)


@pytest.mark.parametrize("initial,revised,veto", [
    (None, 11.0, True), (11.0, None, True), (11.0, 11.1, False),
])
def test_restoration_depends_on_open_validity_even_without_a_trade(initial, revised, veto):
    day = "2027-02-04"
    assert day not in {ex for _, ex in q.FORMS}
    first = q._run(q.EARLY, omit="halt", change=(day, {"open": initial}))
    other = q._run(q.EARLY, omit="halt", change=(day, {"open": revised}))

    def wealth(res):
        return next(r["wealth"] for r in _base(res)["daily"] if r["date"] == day)

    assert _base(first)["flags"]["provisional"] > 0
    assert (wealth(first) != wealth(other)) is veto
    saved = x._save(first, q.EARLY)
    seen = q._run(q.OBSERVED, saved, omit="halt", change=(day, {"open": revised}))
    assert wealth(seen) == wealth(first)
    prior = x._save(seen, q.OBSERVED, saved)
    kwargs = dict(omit="halt", change=(day, {"open": initial}))
    final = x._report(q._run(x.END, q._at_cutoff(prior, **kwargs), **kwargs))
    assert final["checks"]["corporate_actions_resolved"] is (not veto)
