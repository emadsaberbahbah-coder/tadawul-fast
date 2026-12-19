"""Offline PR 1315 probes for e28b567d. Install beside the previous reviews.

Synthetic data only. Adapt _run / _save for a separate frozen ownership
store if needed. The missing-price days must stay missing in the price series.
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

pe, tp, A = t.pe, t.tp, t.A
LAST, CHANGE, PRIOR, END = "2027-01-11", "2027-01-12", "2027-01-28", "2027-01-29"


def _run(*, end=PRIOR, changed=True, calls_after=True, mapping="original",
         replacement_bar=False, continuous_prices=False, saved=None):
    days, calls = t._world()
    days = [d for d in days if d <= end]
    calls = [r for r in calls if r["record_id"][-10:] <= end and
             (calls_after or r["symbol"] != A or r["record_id"][-10:] < CHANGE)]
    owners = [t._episode(A, "S1", end=LAST), t._episode(A, "S2", start=CHANGE)]
    if not changed or mapping == "contradictory":
        owners = [t._episode(A, "S1")]
    if mapping == "absent":
        owners = []
    live = tp.Archive(days, calls).query("symbol_bars_daily")
    if not continuous_prices:
        live = [b for b in live if b["symbol"] != A or b["date"] < CHANGE
                or (replacement_bar and b["date"] == END)]
    snaps = [tp.iso(tp.CAL.open_at(d) - dt.timedelta(hours=1)) for d in days]
    mem = pe.read_frozen(saved["sessions"], saved["members"]) if saved else {}
    now = tp.CAL.close_at(end) + dt.timedelta(hours=2)
    return pe.compute(calls, snaps, live, t.SECTORS, {d: "calm" for d in days}, {}, owners,
                      mem, saved["bars"] if saved else [], saved["events"] if saved else [],
                      tp.CAL, "pre_open_snapshot", now, forward_enabled=True,
                      # ADAPTED by Claude at 1.0.3 under the reviewer's permission: the separate ownership store
                      # and its receipts (passed through, never resealed)
                      frozen_owners=saved["owners"] if saved else [],
                      owner_receipts=saved["owner_receipts"] if saved else [])


def _save(res):
    stamp = tp.iso(tp.CAL.close_at(PRIOR) + dt.timedelta(hours=2))
    return pe.freeze_rows(res, "pe-first", stamp, "pre_open_snapshot")


def _book(res):
    return res["periods"]["forward"]["sims"]["c3"]["base"]


def _old(res):
    rows = [x for x in _book(res)["trades"] if x["symbol"] == A and x["issuer"] == "S1"]
    assert len(rows) == 1 and rows[0]["entry_date"] == LAST
    return rows[0]


def _path(res):
    return {r["date"]: r["wealth"] for r in _book(res)["daily"] if r["date"] <= PRIOR}


@pytest.mark.parametrize("calls_after", [True, False], ids=["listed", "no-later-call"])
@pytest.mark.parametrize("replacement_bar", [False, True], ids=["still-missing", "first-price"])
def test_appending_a_later_session_cannot_rewrite_prior_wealth(calls_after, replacement_bar):
    earlier = _run(calls_after=calls_after)
    assert _old(earlier)["status"] == "identity" and _book(earlier)["flags"]["provisional"] == 0
    saved = _save(earlier)
    later = _run(end=END, calls_after=calls_after, saved=saved, replacement_bar=replacement_bar)
    assert _path(later) == pytest.approx(_path(earlier), abs=1e-8, rel=0)
    assert _old(later)["result"] == pytest.approx(_old(earlier)["result"])
    assert _book(later)["flags"]["provisional"] == 0
    assert "c3" not in later["periods"]["forward"]["scenarios"]


@pytest.mark.parametrize("calls_after", [True, False], ids=["listed", "no-later-call"])
@pytest.mark.parametrize("mapping", ["original", "absent", "contradictory"])
def test_owner_while_price_missing_is_frozen(calls_after, mapping):
    earlier = _run(calls_after=calls_after)
    saved = _save(earlier)
    if calls_after:
        members = pe.read_frozen(saved["sessions"], saved["members"])
        assert members[CHANGE]["names"][A]["issuer"] == "S2"
    try:
        replay = _run(calls_after=calls_after, mapping=mapping, saved=saved)
    except pe.Stop as exc:
        assert mapping != "original"
        assert re.search(r"ident|issuer|owner|episode|mapping|frozen|conflict", str(exc), re.I)
        return
    assert _old(replay)["status"] == "identity"
    assert _path(replay) == pytest.approx(_path(earlier), abs=1e-8, rel=0)


@pytest.mark.parametrize("returned", [True, False])
def test_unchanged_issuer_still_gets_the_missing_price_haircut(returned):
    earlier = _run(changed=False)
    assert _old(earlier)["status"] == "provisional"
    assert _book(earlier)["flags"]["provisional"] == 1
    later = _run(end=END, changed=False, replacement_bar=returned, saved=_save(earlier))
    assert _path(later) == pytest.approx(_path(earlier), abs=1e-8, rel=0)
    assert _old(later)["status"] == ("open" if returned else "provisional")


@pytest.mark.parametrize("damage", [False, True], ids=["intact", "owner-null"])
def test_price_with_absent_owner_cannot_be_lent_to_previous_issuer(damage):
    earlier = _run(continuous_prices=True)
    saved = _save(earlier)
    if damage:
        row = next(r for r in saved["bars"] if r["symbol"] == A and r["date"] == CHANGE)
        row["issuer"] = None
    try:
        replay = _run(continuous_prices=True, saved=saved)
    except pe.Stop as exc:
        assert damage
        assert re.search(r"ident|issuer|owner|episode|bar|frozen|digest|integrity", str(exc), re.I)
        return
    assert _old(replay)["result"] == pytest.approx(_old(earlier)["result"])
    assert _path(replay) == pytest.approx(_path(earlier), abs=1e-8, rel=0)


@pytest.mark.parametrize("empty", [False, True])
def test_summary_can_render_an_unavailable_stress_result(monkeypatch, empty):
    original = pe.report_of

    def probe(res, bootstrap=True):
        if empty:
            res["periods"]["forward"]["sims"]["c3"]["stress"]["daily"].clear()
        report = original(res, bootstrap=bootstrap)
        period = report["periods"]["forward"]
        assert (period["arms"]["c3"]["return_stress_pct"] is None) == empty
        assert period["c3_vs_c2"]["checks"]["evidence_complete"] is (not empty)
        lines = pe.summary(report)
        assert any("c3:" in line.lower() for line in lines)
        return report

    monkeypatch.setattr(pe, "report_of", probe)
    monkeypatch.setattr(pe, "stationary_bootstrap_lower", lambda *a, **kw: 0.001)
    rv._decision(105)
