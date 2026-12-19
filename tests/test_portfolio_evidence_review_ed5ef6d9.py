"""PR 1315 follow-up at ed5ef6d9. Install beside the three earlier reviews.

All data are synthetic. The last group tests the reporting boundary with an
explicit expected calendar. If the session vector or frozen identity storage
has a new interface, adapt only the fixture plumbing, retaining the assertions.
"""
from __future__ import annotations

import datetime as dt
import re
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_portfolio_evidence_review_1570df7b as t  # noqa: E402
import test_portfolio_evidence_review_8eea6f2d as rv  # noqa: E402

pe, tp = t.pe, t.tp
A, B, C, F = t.A, t.B, t.C, t.F


def _freeze(result):
    return pe.freeze_rows(result, "pe-replay", tp.iso(t.NOW), "pre_open_snapshot")


def _old_position(result):
    sim = result["periods"]["forward"]["sims"]["c3"]["base"]
    rows = [x for x in sim["trades"] if x["issuer"] == "S1" and x["symbol"] == A]
    assert len(rows) == 1
    return rows[0]


@pytest.mark.parametrize("later_calls", [True, False], ids=["on-list", "off-list"])
@pytest.mark.parametrize("current", ["original", "empty", "contradiction"])
def test_frozen_reassignment_cannot_be_undone_by_latest_mapping(later_calls, current):
    days, calls = t._world()
    start = "2027-01-15"
    if not later_calls:
        calls = [x for x in calls if x["symbol"] != A or x["record_id"][-10:] < start]
    episodes = [t._episode(A, "S1", end="2027-01-14"), t._episode(A, "S2", start=start)]
    bars = tp.Archive(days, calls).query("symbol_bars_daily")
    for row in bars:
        if row["symbol"] == A and row["date"] >= start:
            for key in ("open", "close", "adj_close"):
                row[key] *= 5
    first = t._compute(days, calls, episodes, live=bars)
    expected = _old_position(first)
    assert expected["status"] == "identity"
    saved = _freeze(first)
    mem = pe.read_frozen(saved["sessions"], saved["members"])
    if later_calls:
        assert mem[start]["names"][A]["issuer"] == "S2"
    latest = {"original": episodes, "empty": [], "contradiction": [t._episode(A, "S1")]}[current]
    try:
        replay = t._compute(days, calls, latest, frozen=mem, bars=saved["bars"], live=bars,
                            owners=saved["owners"], receipts=saved["owner_receipts"])  # ADAPTED (plumbing, approved)
    except pe.Stop as exc:
        assert current != "original"
        assert re.search(r"issu|ident|episode|mapping|continu|owner|frozen|conflict|replay", str(exc), re.I)
        return
    actual = _old_position(replay)
    assert actual["result"] == pytest.approx(expected["result"])
    assert actual["status"] == "identity"


@pytest.mark.parametrize("reassigned", [False, True])
def test_shadow_does_not_charge_the_actual_book_for_hypothetical_unfilled_orders(reassigned):
    days, calls = t._world()
    episodes = [t._episode(A, "S1")]
    if reassigned:
        episodes = [t._episode(A, "S1", end="2027-01-10"), t._episode(A, "S2", start="2027-01-11")]
    sims = t._compute(days, calls, episodes)["periods"]["forward"]["sims"]
    f = sims["c3"]["base"]["flags"]
    assert f["dropped"] == int(reassigned)
    assert f["identity_unfilled"] == int(reassigned)


@pytest.mark.parametrize("field", ["recorded_at", "known_at"])
@pytest.mark.parametrize("changed", [False, True], ids=["equivalent-utc", "one-microsecond"])
def test_frozen_membership_authenticates_both_clocks(field, changed):
    days, calls = t._world()
    episodes = [t._episode(A, "S1"), t._episode(B, "S1"), t._episode(C, "S2")]
    saved = _freeze(t._compute(days, calls, episodes))
    sessions, rows = saved["sessions"], saved["members"]
    clean = pe.read_frozen(sessions, rows)
    assert pe.candidates("champion", F, days, clean, {}) == [A, C]
    row = next(x for x in rows if x["session_date"] == F and x["symbol"] == A)
    before = pe._ts(row[field])
    if changed:
        # Moving A earlier makes B the latest alias without violating recorded <= known.
        delta = -1 if field == "recorded_at" else 1
        row[field] = pe._iso(before + dt.timedelta(microseconds=delta))
        with pytest.raises(pe.Stop):
            pe.read_frozen(sessions, rows)
    else:
        row[field] = before.astimezone(dt.timezone(dt.timedelta(hours=3))).isoformat()
        loaded = pe.read_frozen(sessions, rows)
        assert pe.candidates("champion", F, days, loaded, {}) == [A, C]


def _reading(monkeypatch, level, fault):
    original = pe.report_of

    def probe(res, bootstrap=True):
        period = res["periods"]["forward"]
        forms = period["forms"]
        # Synthetic weekly clock plus one required inter-formation day for every book.
        middle = (dt.date.fromisoformat(forms[20][0]) - dt.timedelta(days=1)).isoformat()
        dates = [f for f, _ in forms]
        dates.insert(20, middle)
        period["session_dates"] = dates
        res["sessions"] = len(dates)
        # ADAPTED (amendment B, approved at 573aa119): the veto replays get the same inter-formation day
        for arm in list(period["sims"].values()) + list(period.get("veto_sims", {}).values()):
            for sim in arm.values():
                daily = sim["daily"]
                daily.insert(20, dict(daily[19], date=middle))
        rows = period["sims"]["c3"][level]["daily"]
        if fault == "missing_session":
            rows.pop(20)
        elif fault == "missing_formation_day":
            rows.pop(21)  # at_formation itself remains intact
        elif fault == "duplicate_for_missing":
            rows[20] = dict(rows[19])
        elif fault == "empty":
            rows.clear()
        elif fault == "post_cutoff":
            assert rows[-1]["date"] > forms[104][0]
            rows.pop()
        return original(res, bootstrap=bootstrap)

    monkeypatch.setattr(pe, "report_of", probe)
    # Isolate the evidence veto. The same empty-base failure reproduces with the full bootstrap.
    monkeypatch.setattr(pe, "stationary_bootstrap_lower", lambda *a, **kw: 0.001)
    return rv._decision(105)


@pytest.mark.parametrize("level", ["base", "stress"])
@pytest.mark.parametrize("fault", ["clean", "post_cutoff", "missing_session", "missing_formation_day",
                                   "duplicate_for_missing", "empty"])
def test_decision_requires_daily_dates_in_the_fixed_window(monkeypatch, level, fault):
    clean = fault in ("clean", "post_cutoff")
    try:
        reading = _reading(monkeypatch, level, fault)
    except pe.Stop as exc:
        assert not clean
        assert re.search(r"daily|day|date|session|evidence|wealth|incomplete|empty|gap|matched", str(exc), re.I)
        return
    if clean:
        assert reading["checks"] and all(reading["checks"].values())
    else:
        assert not reading.get("checks", {}).get("evidence_complete", False)
        assert not reading.get("checks") or not all(reading["checks"].values())
        metric = "mean_vs_matched" if level == "base" else "stress_advantage_vs_matched"
        assert reading.get(metric) is None
