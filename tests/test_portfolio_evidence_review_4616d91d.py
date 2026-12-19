"""PR 1315 at 4616d91d. Offline synthetic regressions for frozen ownership.

Install alongside the e28b567d review. The first group uses two normal
captures. The second group models the persistence boundary by changing the
stored owner rows only. If additional freeze receipts are introduced, adapt
the previous _save / _run adapters to pass them through without resealing.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_portfolio_evidence_review_e28b567d as x  # noqa: E402

pe = x.pe


def _reason(exc):
    assert re.search(r"own|ident|issu|frozen|mapping|evidence|integrity|conflict|incomplete|digest|receipt",
                     str(exc), re.I), str(exc)


@pytest.mark.parametrize("mapping", ["original", "absent", "contradictory"])
def test_friday_owner_precedes_friday_membership(monkeypatch, mapping):
    """Friday's bar exists before the price calendar has its next session."""
    friday = "2027-01-08"
    monkeypatch.setattr(x, "LAST", "2027-01-07")
    monkeypatch.setattr(x, "CHANGE", friday)
    monkeypatch.setattr(x, "PRIOR", friday)
    first = x._run(end=friday, continuous_prices=True)
    saved = x._save(first)
    assert max(first["new_frozen"]) == "2027-01-07"
    rows = [o for o in saved["owners"] if (o["symbol"], o["date"]) == (x.A, friday)]
    assert [(o["issuer"], o["issuer_basis"]) for o in rows] == [("S2", "security_id")]
    try:
        second = x._run(end="2027-01-11", continuous_prices=True, saved=saved, mapping=mapping)
    except pe.Stop as exc:
        assert mapping != "original"
        _reason(exc)
        return
    member = second["new_frozen"][friday]["names"][x.A]
    entries = [t for t in x._book(second)["trades"] if t["formation"] == friday and t["symbol"] == x.A]
    assert not entries, "the new owner cannot inherit the previous owner's four appearances"
    assert (member["issuer"], member["issuer_basis"]) == ("S2", "security_id")
    assert not any(r["symbol"] == x.A and r["date"] == friday for r in second["new_owners"])


@pytest.mark.parametrize("later_calls", [True, False], ids=["listed", "off-list"])
@pytest.mark.parametrize("fault", ["intact", "missing_batch", "missing_day", "wrong_owner"])
def test_replay_cannot_reconstruct_an_old_owner_from_a_later_map(later_calls, fault):
    earlier = x._run(continuous_prices=True, calls_after=later_calls)
    assert x._old(earlier)["status"] == "identity"
    saved = x._save(earlier)
    row = next(o for o in saved["owners"] if o["symbol"] == x.A and o["date"] == x.CHANGE)
    assert row["issuer"] == "S2"
    if fault == "missing_batch":
        # At this head these tables can exist if loading the owner batch failed.
        saved["owners"] = []
    elif fault == "missing_day":
        saved["owners"].remove(row)
    elif fault == "wrong_owner":
        row["issuer"] = "S1"
    try:
        replay = x._run(continuous_prices=True, calls_after=later_calls,
                        saved=saved, mapping="contradictory")
    except pe.Stop as exc:
        assert fault != "intact"
        _reason(exc)
        return
    assert x._old(replay)["result"] == pytest.approx(x._old(earlier)["result"])
    assert x._old(replay)["status"] == "identity"
    assert x._path(replay) == pytest.approx(x._path(earlier), abs=1e-8, rel=0)


@pytest.mark.parametrize("later_calls", [True, False], ids=["listed", "off-list"])
def test_unpriced_ownership_cannot_disappear_on_replay(later_calls):
    earlier = x._run(calls_after=later_calls)
    saved = x._save(earlier)
    assert not any(b["symbol"] == x.A and b["date"] >= x.CHANGE for b in saved["bars"])
    saved["owners"] = [o for o in saved["owners"] if o["symbol"] != x.A or o["date"] < x.CHANGE]
    try:
        replay = x._run(calls_after=later_calls, mapping="contradictory", saved=saved)
    except pe.Stop as exc:
        _reason(exc)
        return
    assert x._old(replay)["status"] == "identity"
    assert x._path(replay) == pytest.approx(x._path(earlier), abs=1e-8, rel=0)


@pytest.mark.parametrize("later_calls", [True, False], ids=["listed", "off-list"])
def test_real_calendar_extension_is_still_allowed(later_calls):
    first = x._run(calls_after=later_calls)
    second = x._run(end=x.END, calls_after=later_calls, saved=x._save(first), replacement_bar=True)
    assert x._path(second) == pytest.approx(x._path(first), abs=1e-8, rel=0)
    added = [(r["date"], r["issuer"]) for r in second["new_owners"] if r["symbol"] == x.A]
    assert added == [(x.END, "S2")]
