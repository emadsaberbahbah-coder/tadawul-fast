"""PR 1316, head 86899234. Offline synthetic replays only.

Uses the previous review's synthetic calendar and cohort generator. Nothing
here asserts that any 2029 exchange calendar has been published. Adapt only
the input/output helpers for new evidence fields. Preserve the original
receipts and recorded times, including absences. Pytest uses a fast bootstrap
stub to isolate the vetoes. The same cases can be run with the real bootstrap
by disabling that fixture.
"""
from __future__ import annotations

import datetime as dt
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_portfolio_evidence_review_573aa119 as x  # noqa: E402

pe, tp, cal = x.pe, x.tp, x.CAL
CUT = "2029-01-05"
CLOSE = cal.close_at(CUT)
FORM = pe.FORWARD_FROM
CODE, ENTRY, EXIT = "ZQB00.US", "2027-01-11", "2027-02-08"
EARLY, OBSERVED = "2027-02-26", "2027-03-01"
FORMS = [(f, e) for f, e in pe.formations(cal.sessions(pe.SINCE, x.END), FORM) if e]
GAPS = {(f"ZQB{j % 32:02d}.US", e) for j, (_, e) in enumerate(FORMS[:104]) if j % 32 < 3}


@pytest.fixture(autouse=True)
def fast_boot(monkeypatch):
    monkeypatch.setattr(pe, "stationary_bootstrap_lower", lambda data, block, **kw: 1e-4 if data else None)


def _run(day, saved=None, *, omit=None, change=None, venue=None, dividend=False, now=None):
    # Alter only incoming data before calling the real compute, not its outputs.
    compute = pe.compute

    def inputs(*args, **kw):
        a = list(args)
        if omit == "calls":
            a[0] = [r for r in a[0] if str(r["recorded_at"])[:10] != FORM]
        bars = []
        for r in a[2]:
            sym, d = r["symbol"], r["date"]
            if omit == "entries" and (sym, d) in GAPS:
                continue
            if omit == "halt" and sym == CODE and "2027-01-12" <= d <= "2027-02-03":
                continue
            if change and sym == CODE and d == change[0]:
                r = dict(r, **change[1])
            bars.append(r)
        a[2] = bars
        if venue:
            a[5] = {CODE: venue}
        if now:
            a[12] = now
        return compute(*a, **kw)

    with patch.object(pe, "compute", inputs):
        return x._compute(day, saved=saved, dividend=dividend)


def _save(res, stamp, prior=None):
    batch = pe.freeze_rows(res, stamp.strftime("pe-%Y%m%dT%H%M%SZ-00000002"), tp.iso(stamp), x.VINTAGE)
    return {key: (prior or {}).get(key, []) + rows for key, rows in batch.items()}


def _at_cutoff(prior=None, **kwargs):
    return _save(_run(CUT, prior, now=CLOSE, **kwargs), CLOSE, prior)


def _assert_same(first, later):
    for field in ("terminal_cutoff", "reading", "checks", "c3_completed_issuers",
                  "genuine_differences", "mean_vs_c2", "mean_vs_matched",
                  "max_drawdown", "stress_advantage_vs_matched", "scenario_vetoes"):
        assert first[field] == later[field], field


def test_decision_evidence_stops_at_the_last_formation_close():
    assert FORMS[104][0] == CUT
    assert pe.decision_lock(FORMS, cal) == CLOSE


@pytest.mark.parametrize("delay", [dt.timedelta(0), dt.timedelta(microseconds=1), dt.timedelta(days=1)])
def test_lock_distinguishes_the_close_from_later_discovery(delay):
    # Same in-window effective date. Only the evidence receipt moves.
    before = "2029-01-04"
    prior = x._save(_run(before), before)
    at = CLOSE + delay
    correction = _run(CUT, prior, now=at, change=(ENTRY, {"open": 10.01}))
    assert any(d["date"] == ENTRY and d["kind"] == "bar" for d in correction["new_disputes"])
    result = _run(x.END, _save(correction, at, prior))
    final = x._report(result)
    assert final["terminal_cutoff"] == CUT
    assert final["checks"]["corporate_actions_resolved"] is (at > CLOSE)
    assert x._good(final) is (at > CLOSE)
    assert result["late_discoveries"]["discrepancies"] == int(at > CLOSE)


@pytest.mark.parametrize("omit", [None, "entries", "calls", "halt"])
def test_late_inputs_do_not_rewrite_the_decision(omit):
    # Entries case omits 12 historical opens across only three issuers.
    # Halt case holds every bar fixed and changes only the later venue lookup.
    assert len(GAPS) == 12
    options = dict(omit=omit, venue="NYSE" if omit == "halt" else None)
    before = _at_cutoff(**options)
    first = _run(x.END, before, **options)
    locked = x._report(first)
    assert locked["weeks"] == 104 and locked["terminal_cutoff"] == CUT
    if omit == "entries":
        assert locked["c3_completed_issuers"] == 29 and not x._good(locked)
    if omit is None:
        assert locked["c3_completed_issuers"] == 32 and x._good(locked)
    saved = x._save(first, x.END, before)
    after = dict(omit="halt", venue="NASDAQ") if omit == "halt" else {}
    later = _run("2029-01-10", saved, **after)
    _assert_same(locked, x._report(later))
    # Repeat with the late data already in the append-only store, if retained.
    again = _run("2029-01-11", x._save(later, "2029-01-10", saved), **after)
    _assert_same(locked, x._report(again))


@pytest.mark.parametrize("still_pays", [True, False])
def test_frozen_dividend_vs_complete_pair_implying_zero(still_pays):
    first = _run(EARLY, dividend=True)
    assert x._holding(first)["dividends"] > 0
    old = x._save(first, EARLY)
    seen = _run(OBSERVED, old, dividend=still_pays)
    assert x._holding(seen)["dividends"] == x._holding(first)["dividends"]
    # The evidence cannot vanish when the old series returns.
    saved = x._save(seen, OBSERVED, old)
    out = x._report(_run(x.END, _at_cutoff(saved, dividend=True), dividend=True))
    assert out["checks"]["corporate_actions_resolved"] is still_pays
    assert x._good(out) is still_pays


@pytest.mark.parametrize("initial,day,revision,veto", [
    (10.0, ENTRY, {"open": 10.0}, False),
    (10.0, ENTRY, {"open": 10.1}, True),
    (2500.0, ENTRY, {"open": 10.0}, True),
    (10.0, ENTRY, {"open": 0.0}, True),
    (10.0, ENTRY, {"volume": 0.0}, True),
    (2490.240, ENTRY, {"open": 2490.241}, True),
    (10.0, EXIT, {"open": 11.1}, True),
    (10.0, EXIT, {"close": 11.1, "adj_close": 11.1}, False),
])
def test_dispute_scope_includes_eligibility_and_respects_exit_time(initial, day, revision, veto):
    # The changed close on EXIT has no effect after an unchanged executable
    # open. The paired adjusted close prevents a new ex-date event.
    start = (ENTRY, {"open": initial})
    first = _run(EARLY, change=start)
    entries = [t for t in first["periods"]["forward"]["sims"]["c3"]["base"]["trades"]
               if t["formation"] == FORM]
    assert len(entries) == int(initial != 2500.0)
    if initial == 2490.240:
        assert entries[0]["shares"] == 1
        assert pe.whole_shares(2500.0, revision["open"], 1.0) == 0
    old = x._save(first, EARLY)
    mid = _run(OBSERVED, old, change=(day, revision))
    saved = x._save(mid, OBSERVED, old)
    final = x._report(_run(x.END, _at_cutoff(saved, change=start), change=start))
    assert final["checks"]["corporate_actions_resolved"] is (not veto)
    assert x._good(final) is (not veto)


@pytest.mark.parametrize("kind,expected", [("bar", True), ("event", False)])
def test_pending_matched_buy_fills_at_disputed_open(kind, expected):
    days = tp.sess("2026-08-26", "2026-11-27")
    forms = [(f, e) for f, e in pe.formations(days, "2026-09-04") if e]
    f, ex = forms[0]
    next_day = days[days.index(ex) + 1]
    mem = tp.mem_of({d: {CODE: 1} for d in days})
    rows = [dict(r, open=None) if r["symbol"] == pe.SPY and r["date"] == ex else r
            for r in tp.flat([pe.SPY, CODE], days)]
    sim = pe.simulate("c3", forms, days, mem,
                      pe.Bars(rows, {}, {pe.SPY: {next_day: kind}}),
                      {}, {}, {}, {}, "base", days[-1], {f})
    assert sim["trades"][0]["entry_date"] == ex
    assert sim["meta"][f]["matched_inconclusive"]
    assert next(r for r in sim["daily"] if r["date"] == next_day)["matched_cash"] < pe.CAPITAL
    assert any(e["kind"] == "benchmark" and e["date"] == next_day for e in sim["ca_events"]) is expected
