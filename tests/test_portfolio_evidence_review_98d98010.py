"""Offline PR 1315 follow-up at 98d98010. Install beside both previous reviews.

Only synthetic data. The SQLite adapter models the aggregation order AND limit
over the first-version signal rows. It does not exercise BigQuery. If the
candidate interface changes, adapt _project only, keeping the assertions.
The final tests perturb simulator output to check fail-closed reporting.
"""
from __future__ import annotations

import datetime as dt
import json
import re
import sqlite3
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_portfolio_evidence_review_1570df7b as t  # noqa: E402
import test_portfolio_evidence_review_8eea6f2d as rv  # noqa: E402

pe, tp = t.pe, t.tp
A, B, C, F = t.A, t.B, t.C, t.F


# An old 40% alias, a newer 10% alias and a separate 20% issuer.
@pytest.mark.parametrize("reloaded", [False, True], ids=["fresh", "frozen"])
@pytest.mark.parametrize("arm", ["c2", "c3", "champion", "ew_universe"])
def test_one_latest_representative_and_one_budget_share_per_issuer(arm, reloaded):
    days, calls = t._world()
    stamp = "2027-01-08T23:00:00Z"
    row = next(c for c in calls if c["record_id"] == f"{B}-{F}")
    row.update(recorded_at=stamp, known_at=stamp, after_at=stamp, after_known_at=stamp, after_upside="10")
    episodes = [t._episode(A, "S1"), t._episode(B, "S1"), t._episode(C, "S2")]
    res = t._compute(days, calls, episodes)
    if reloaded:
        saved = pe.freeze_rows(res, "pe-offline", tp.iso(t.NOW), "pre_open_snapshot")
        mem = pe.read_frozen(saved["sessions"], saved["members"])
        res = t._compute(days, calls, episodes, frozen=mem, bars=saved["bars"],
                         owners=saved["owners"], receipts=saved["owner_receipts"])  # ADAPTED (plumbing, approved)
    trades = res["periods"]["forward"]["sims"][arm]["base"]["trades"]
    entries = {x["symbol"]: x for x in trades if x["formation"] == F}
    if arm == "ew_universe":
        for entry in entries.values():
            assert entry["shares"] == pe.whole_shares(pe.CAPITAL * 2 * pe.SLOT / 2, entry["entry_price"], 1)
    assert set(entries) == ({C} if arm in ("c2", "c3") else {B, C})


def _project(side, late_count, pre_open):
    sql = pe.sql_records("p", "d", pe.SINCE)
    match = re.search(r"\b" + side + r" AS \(SELECT r\.record_id, TO_JSON_STRING\(ARRAY_AGG\(STRUCT\(.*?\)\s+"
                      r"ORDER BY (.*?)\)\) AS c FROM rec AS r JOIN sig AS s\s+ON (.*?)\s+GROUP BY r\.record_id\)",
                      sql, re.S)
    assert match, "adapt _project to the new query interface"
    order_with_limit, condition = match.groups()
    statement = ("SELECT s.recorded_at AS t, s.captured_at AS k, s.target_upside_pp AS u "
                 f"FROM rec AS r JOIN sig AS s ON {condition} ORDER BY {order_with_limit}")
    statement = statement.replace("TIMESTAMP_ADD(r.recorded_at, INTERVAL 60 SECOND)",
                                  "datetime(r.recorded_at,'+60 seconds')")
    statement = statement.replace("TIMESTAMP_SUB(r.recorded_at, INTERVAL 3 DAY)",
                                  "datetime(r.recorded_at,'-3 days')")
    db = sqlite3.connect(":memory:")
    try:
        db.row_factory = sqlite3.Row
        db.execute("CREATE TABLE rec(record_id, symbol, recorded_at)")
        db.execute("CREATE TABLE sig(symbol, recorded_at, captured_at, target_upside_pp, sid, row_num)")
        base = dt.datetime(2027, 1, 5, 22)
        db.execute("INSERT INTO rec VALUES (1, ?, ?)", (A, str(base)))
        direction = 1 if side == "after" else -1
        valid = base + dt.timedelta(seconds=55 * direction)
        db.execute("INSERT INTO sig VALUES (?, ?, '2027-01-06 02:00:00', 40, 'held', 1)", (A, str(valid)))
        for i in range(late_count):
            near = base + dt.timedelta(milliseconds=direction * (i + 1) * 100)
            db.execute("INSERT INTO sig VALUES (?, ?, '2027-01-06 15:00:00', 90, ?, ?)",
                       (A, str(near), f"late-{i}", i + 2))
        rows = [dict(row) for row in db.execute(statement)]
    finally:
        db.close()
    return pe.record_upside({side + "_candidates": json.dumps(rows)},
                            tp.CAL.open_at("2027-01-06"), captured=pre_open)


@pytest.mark.parametrize("side", ["after", "before"])
@pytest.mark.parametrize("backfill", [399, 400])
def test_availability_must_precede_any_top_k(side, backfill):
    assert _project(side, backfill, False) == 90
    assert _project(side, backfill, True) == 40


# A new owner of the same code has no verified bridge to the open position.
def _reassigned(start, factor, *, remove_later_calls=False, pay_dividend=False):
    days, calls = t._world()
    if remove_later_calls:
        calls = [c for c in calls if c["symbol"] != A or c["record_id"][-10:] < start]
    last = (dt.date.fromisoformat(start) - dt.timedelta(days=1)).isoformat()
    episodes = [t._episode(A, "S1", end=last), t._episode(A, "S2", start=start)]
    bars = tp.Archive(days, calls).query("symbol_bars_daily")
    for bar in bars:
        if bar["symbol"] == A and bar["date"] >= start:
            for key in ("open", "close", "adj_close"):
                bar[key] *= factor
            if pay_dividend:
                bar["adj_close"] *= 1.05
    try:
        res = t._compute(days, calls, episodes, live=bars)
    except pe.Stop as exc:
        assert re.search(r"issu|ident|reassign|episode|continu|overlap|reuse|conflict|transition", str(exc), re.I)
        return None
    sim = res["periods"]["forward"]["sims"]["c3"]["base"]
    return [x for x in sim["trades"] if x["symbol"] == A and x["issuer"] == "S1"]


def test_reassignment_between_formation_and_execution_forbids_old_fill():
    trades = _reassigned("2027-01-11", 5)
    assert not trades, "the replacement's open filled the original issuer"


@pytest.mark.parametrize("no_call", [False, True])
def test_replacement_prices_cannot_change_original_position(no_call):
    first = _reassigned("2027-01-15", 1, remove_later_calls=no_call)
    second = _reassigned("2027-01-15", 5, remove_later_calls=no_call)
    if first is None or second is None:
        assert first is second is None
        return
    assert len(first) == len(second) == 1
    assert first[0]["result"] == pytest.approx(second[0]["result"])


def test_replacement_event_cannot_pay_old_position():
    trades = _reassigned("2027-01-15", 1, pay_dividend=True)
    if trades is not None:
        assert len(trades) == 1 and trades[0]["dividends"] == 0


def test_new_episode_after_replay_has_no_effect():
    first = _reassigned("2027-02-01", 1)
    second = _reassigned("2027-02-01", 5)
    assert first == second and len(first) == 1


# Observe the verdict at the same boundary as the old 104-week positive control.
@pytest.mark.parametrize("level", ["base", "stress"])
@pytest.mark.parametrize("fault", ["missing_mark", "missing_c2", "missing_daily", "clean", "after_cutoff"])
def test_missing_evidence_cannot_slide_or_complete_the_trial(monkeypatch, level, fault):
    report = pe.report_of
    boundary = []

    def probe(res, bootstrap=True):
        p = res["periods"]["forward"]
        forms = p["forms"]
        boundary.append(forms[104][0])
        book = p["sims"]["c3"][level]
        if fault == "missing_c2":
            p["sims"]["c2"][level]["at_formation"].pop(forms[20][0])
        if fault == "missing_mark":
            book["at_formation"].pop(forms[20][0])
        if fault in ("missing_daily", "after_cutoff"):
            i = 20 if fault == "missing_daily" else 105
            day = dt.date.fromisoformat(forms[i][0]) - dt.timedelta(days=1)
            book["daily"].insert(i, dict(book["daily"][i], date=day.isoformat(), matched_wealth=None))
        return report(res, bootstrap=bootstrap)

    monkeypatch.setattr(pe, "report_of", probe)
    monkeypatch.setattr(pe, "stationary_bootstrap_lower", lambda *a, **k: 0.001)
    try:
        reading = rv._decision(105)
    except pe.Stop as exc:
        assert fault in ("missing_mark", "missing_c2", "missing_daily")
        assert re.search(r"miss|incomplete|evidence|benchmark|matched|align|formation|wealth", str(exc), re.I)
        return
    assert reading["terminal_cutoff"] == boundary[0]
    if fault in ("clean", "after_cutoff"):
        assert all(reading["checks"].values())
    else:
        assert not reading.get("checks") or not all(reading["checks"].values())
        if fault != "missing_c2":
            key = "stress_advantage_vs_matched" if level == "stress" else "mean_vs_matched"
            assert reading.get(key) is None
