"""PR 1406 review. Put this file under tests/ beside test_selection_arms_record.py.
Run python -m pytest -q tests/test_selection_arms_review_717038e6.py
All data are synthetic. Both recorder and ledger use the existing offline fixtures.
Negative cases assert the intended behavior and should fail on 717038e6.
"""
import datetime as dt

import pytest

import test_selection_arms_record as t
from core import market_condition as mc

lake = t.lake
archive = t.archive


def _reason(day="2026-12-31", drop=1.2):
    return "Market on hold: " + mc.describe(
        "us", "weak", {"k": 1.0, "vs50": -drop}, dt.date.fromisoformat(day)
    )


def _week(k):
    ruled, risky = t.a_held_week(k)
    for r in k.said.values():
        r["block_reason"] = _reason()
    return ruled[0], risky[0]


def _verdict():
    return t.x.reconcile(t.shelf(), t.REG, t.PROTO, lambda: t.TUESDAY)[t.F]


def _stop(k, when=t.SUNDAY, ledger=None):
    try:
        result = t.look(k, when)
    except t.x.Contradiction:
        assert not k.weeks()
        return
    assert result == "recorded"
    if ledger is None:
        t.fixed(k)
    else:
        assert ledger.ledger(t.OPEN + t.hours(3)) == 0
        wk = t.pr.read_weeks(t.shelf(), t.TUESDAY, t.F, t.F, False)["formations"][0]
        assert wk["names"] == [(k.more[0]["symbol"], "Market_Leaders")]
    pytest.fail(f"Expected a contradiction before writing, got {result} -> {_verdict()}")


def _monday(k, day):
    s, _ = _week(k)
    k.reading()
    k.week["captures"] = t.page("2027-01-04T03:30:00.000000Z", "2027-01-04T03:35:00.000000Z")
    k.said[s]["block_reason"] = _reason(day)


def test_early_monday_cannot_know_mondays_close(lake):
    _monday(lake, "2027-01-04")
    _stop(lake, t.OPEN - t.hours(9))


@pytest.mark.parametrize("day", ["2026-12-30", "2026-12-31"])
def test_completed_days_still_work(lake, day):
    _monday(lake, day)
    assert t.look(lake, t.OPEN - t.hours(9)) == "recorded"
    assert t.the_record(lake)["reference"] == []
    t.fixed(lake)
    assert _verdict() == "kept (the same)"


@pytest.mark.parametrize("reason", [
    _reason() + " (Selection gate: risk 60 >= 40)",
    _reason().split(" (")[0] + " (not a reading)",
    _reason().split(" (")[0] + " (VIX 25.0)",
])
def test_unproven_reason(lake, reason):
    s, _ = _week(lake)
    lake.reading()
    lake.said[s]["block_reason"] = reason
    _stop(lake)


def test_truncated_reason_on_row_excluded_by_risk(lake):
    _, risky = _week(lake)
    lake.reading()
    lake.said[risky]["block_reason"] = "Market on hold:"
    _stop(lake)


def test_only_label_comes_from_page_that_fails_risk(archive):
    t.the_year_turns(archive)
    k = archive.lake
    s, _ = _week(k)
    archive.labels[:] = [q for q in archive.labels if q["captured_at"] < "2027-01-03"]
    page = "Market_Leaders"
    at = t.ML[page]["captured_at"]
    done = t.ML[page]["completed_at"]
    archive.caps.append(dict(source_page=page, captured_at=at, completed_at=done, rows_n="300"))
    archive.done.append(dict(source_page=page, captured_at=at, completed_at=done,
                             partition_day=at[:10], symbols_n="300", replaced="[]", held="true"))
    archive.labels.append(dict(source_page=page, captured_at=at, symbol=s))
    k.more = [{**t.raw(t.F, {s: k.names[s]}, page)[0], **k.said[s],
               "investability_status": "INVESTABLE", "recommendation": "BUY",
               "final_action": "INVEST", "risk_score": "41", "block_reason": ""}]
    _stop(k, ledger=archive)


def test_hold_cannot_be_proved_by_a_bond_copy(lake):
    s, _ = _week(lake)
    lake.reading()
    lake.week["captures"] = {**t.PAGES, **t.ML}
    lake.more = [{**t.raw(t.F, {s: lake.names[s]}, "Market_Leaders")[0], **lake.said[s],
                  "asset_class": "BOND"}]
    _stop(lake)


@pytest.mark.parametrize("whole_rows", [False, True], ids=["swap_warnings", "reorder_whole_rows"])
def test_bind_warnings_to_the_numeric_row(lake, whole_rows):
    s, _ = _week(lake)
    lake.names[s]["risk_score"] = 28.0
    lake.reading()
    b = {**t.raw(t.F, {s: lake.names[s]})[0], **lake.said[s],
         "risk_score": "35", "warnings": "provider_single"}
    lake.more = [b]
    assert t.look(lake, t.SUNDAY) == "recorded"
    t.fixed(lake)
    a = lake.said[s]
    a["warnings"], b["warnings"] = b["warnings"], a["warnings"]
    if whole_rows:
        lake.names[s]["risk_score"], b["risk_score"] = 35.0, "28"
        assert _verdict() == "kept (the same)"
    else:
        assert _verdict().startswith("lost")
