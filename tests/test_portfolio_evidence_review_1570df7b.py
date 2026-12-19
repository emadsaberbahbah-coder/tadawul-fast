"""Offline PR 1315 probes at 1570df7b. Put beside the portfolio_evidence tests.

Only synthetic data. No API access. The SQL adapter executes the two ranking
expressions in SQLite, not the full GoogleSQL query. If target selection moves
to Python or the CTE interface changes, update _target only, retaining the
pre-open and historical assertions. Tests of matched evidence operate on
synthetic simulator output, with a positive bootstrap stub to isolate vetoes.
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
import test_portfolio_evidence as tp  # noqa: E402
import test_portfolio_evidence_review_8eea6f2d as rv  # noqa: E402

pe = tp.pe
A, B, C = "ZQA.US", "ZQB.US", "ZQC.US"
SECTORS = {A: "Tech", B: "Retail", C: "Energy"}
NOW = dt.datetime(2027, 1, 30, tzinfo=tp.UTC)
F = "2027-01-08"


def _world():
    days, calls = tp.world()
    return days, [dict(c, after_known_at=c["after_at"], before_known_at=c["before_at"]) for c in calls]


def _compute(days, calls, episodes=(), frozen=None, bars=None, vintage="pre_open_snapshot", live=None, owners=None,
             receipts=None):
    # owners: ADAPTED by Claude at 1.0.3 (plumbing only, approved in the reviews of ed5ef6d9 and e28b567d): the
    # separate frozen ownership store; omitted, nothing is frozen, exactly as before
    snaps = [tp.iso(tp.CAL.open_at(d) - dt.timedelta(hours=1)) for d in days]
    live = tp.Archive(days, calls).query("symbol_bars_daily") if live is None else live
    return pe.compute(calls, snaps, live, SECTORS, {d: "calm" for d in days}, {}, episodes,
                      frozen or {}, bars or [], [], tp.CAL, vintage, NOW, forward_enabled=True, frozen_owners=owners or [],
                      owner_receipts=receipts or [])


def _episode(code, issuer, start=None, end=None):
    return dict(symbol=code, security_id=issuer, status="verified", valid_from=start, valid_to=end)


@pytest.mark.parametrize("later,high,want", [
    (False, False, A),   # simultaneous aliases, existing upside tie resolution
    (True, False, C),    # newer 10 replaces 40, so the other issuer's 20 wins
    (True, True, C),     # newest capture is ineligible, no revival of 40
])
def test_latest_issuer_capture_precedes_eligibility_and_ranking(later, high, want):
    days, calls = _world()
    row = next(c for c in calls if c["record_id"] == f"{B}-{F}")
    t = tp.iso(tp.CAL.close_at(F) + dt.timedelta(hours=2 if later else 1))
    row.update(recorded_at=t, known_at=t, after_at=t, after_known_at=t, after_upside="10",
               conf="HIGH" if high else "MEDIUM")
    res = _compute(days, calls, [_episode(A, "S1"), _episode(B, "S1"), _episode(C, "S2")])
    mem = res["new_frozen"]
    for arm in ("c2", "c3"):
        assert pe.candidates(arm, F, days, mem, {}) == [want]


def test_no_two_open_issuers_on_one_reassigned_code():
    days, calls = _world()
    episodes = [_episode(A, "S1", end="2027-01-14"), _episode(A, "S2", start="2027-01-15")]
    try:
        res = _compute(days, calls, episodes)
    except pe.Stop as exc:
        assert re.search(r"issu|ident|reassign|episode|continu|overlap|reuse", str(exc), re.I)
        return
    trades = res["periods"]["forward"]["sims"]["c3"]["base"]["trades"]
    opened = [t for t in trades if t["symbol"] == A and not t["exit_date"]]
    assert len({t["issuer"] for t in opened}) <= 1, "two live positions use one code's bars"


def test_later_sector_change_cannot_rewrite_empty_book_comparison():
    days, calls = _world()
    # B enters the Jan 8 C-2 list, with only one sighting in the five sessions.
    calls = [c for c in calls if not (c["symbol"] == B and pe.FREEZE_FROM <= c["record_id"][-10:] < F)]
    res = _compute(days, calls)
    frozen = pe.freeze_rows(res, "pe-test", tp.iso(NOW), "pre_open_snapshot")
    mem = pe.read_frozen(frozen["sessions"], frozen["members"])
    for day in mem:
        if day >= "2027-01-19":
            mem[day]["names"][A]["sector"] = SECTORS[B]
    changed = _compute(days, calls, frozen=mem, bars=frozen["bars"],
                       owners=frozen["owners"], receipts=frozen["owner_receipts"])  # ADAPTED (plumbing, approved)
    for r in (res, changed):
        fwd = r["periods"]["forward"]
        assert fwd["sims"]["c3"]["base"]["meta"][F]["differs"]
        assert fwd["empty_book_differences"] == 1


def test_history_remains_first_appearance_when_preopen_is_used_for_forward():
    days, calls = tp.world()  # no target capture clocks
    hist = _compute(days, calls, vintage="first_appearance")["periods"]["history"]
    both = _compute(days, calls)["periods"]
    for arm in ("c2", "c3"):
        expected = hist["sims"][arm]["base"]["trades"]
        assert expected
        assert both["history"]["sims"][arm]["base"]["trades"] == expected
        assert not both["forward"]["sims"][arm]["base"]["trades"]


def test_primary_arms_execute_and_same_day_closes_leave_open_fills_intact():
    days, calls = _world()
    bars = tp.Archive(days, calls).query("symbol_bars_daily")

    def fills(rows):
        sim = _compute(days, calls, live=rows)["periods"]["forward"]["sims"]
        return {(a, t["symbol"], t["entry_date"]): (t["entry_price"], t["shares"], t["entry_fee"])
                for a in ("c2", "c3") for t in sim[a]["base"]["trades"]}

    original = fills(bars)
    assert {k[0] for k in original} == {"c2", "c3"}
    for day in sorted({k[2] for k in original}):
        changed = [dict(r, close=3 * r["close"], adj_close=3 * r["adj_close"])
                   if r["date"] == day else r for r in bars]
        assert pe.detect_events(changed, pe.SINCE) == pe.detect_events(bars, pe.SINCE)
        assert {k: v for k, v in fills(changed).items() if k[2] == day} == {
            k: v for k, v in original.items() if k[2] == day}


# Execute the actual after/before CTE on synthetic rec and already de-duplicated sig.
# Translate QUALIFY into an outer WHERE and use SQLite timestamp arithmetic.
# ADAPTED by Claude at 1.0.3 under the reviewer's permission ("update _target only, retaining the pre-open and
# historical assertions"): each side's CTE now returns every candidate (its join condition and its ORDER BY are
# executed here exactly as written) and record_upside() makes the choice.
def _target(side, backfill, pre_open):
    sql = pe.sql_records("p", "d", pe.SINCE)
    match = re.search(r"\b" + side + r" AS \(SELECT r\.record_id, TO_JSON_STRING\(ARRAY_AGG\(STRUCT\(.*?\)\s+"
                      r"ORDER BY (.*?)\)\) AS c FROM rec AS r JOIN sig AS s\s+ON (.*?)\s+GROUP BY r\.record_id\)",
                      sql, re.S)
    assert match, "adapt _target to the new target-selection interface"
    order, condition = match.groups()
    statement = (f"SELECT s.recorded_at AS t, s.captured_at AS k, s.target_upside_pp AS u "
                 f"FROM rec AS r JOIN sig AS s ON {condition} ORDER BY {order}")
    statement = statement.replace("TIMESTAMP_ADD(r.recorded_at, INTERVAL 60 SECOND)",
                                  "datetime(r.recorded_at,'+60 seconds')")
    statement = statement.replace("TIMESTAMP_SUB(r.recorded_at, INTERVAL 3 DAY)",
                                  "datetime(r.recorded_at,'-3 days')")
    conn = sqlite3.connect(":memory:")
    try:
        conn.row_factory = sqlite3.Row
        conn.execute("CREATE TABLE rec(record_id, symbol, recorded_at)")
        conn.execute("CREATE TABLE sig(symbol, recorded_at, captured_at, target_upside_pp)")
        conn.execute("INSERT INTO rec VALUES (1, ?, '2027-01-05 22:00:00')", (A,))
        far, near = ("22:00:10", "22:00:05") if side == "after" else ("21:50:00", "21:55:00")
        conn.execute("INSERT INTO sig VALUES (?, ?, '2027-01-06 02:00:00', 40)", (A, "2027-01-05 " + far))
        if backfill:
            conn.execute("INSERT INTO sig VALUES (?, ?, '2027-01-06 15:00:00', 90)", (A, "2027-01-05 " + near))
        rows = conn.execute(statement).fetchall()
    finally:
        conn.close()
    record = {side + "_candidates": [{"t": row["t"], "k": row["k"], "u": row["u"]} for row in rows]}
    return pe.record_upside(record, tp.CAL.open_at("2027-01-06"), captured=pre_open)


@pytest.mark.parametrize("side", ["after", "before"])
def test_post_open_backfill_cannot_erase_a_preopen_target(side):
    assert _target(side, False, True) == 40
    assert _target(side, True, True) == 40


@pytest.mark.parametrize("side", ["after", "before"])
def test_historical_target_selection_still_uses_its_original_rule(side):
    assert _target(side, True, False) == 90


@pytest.mark.parametrize("side", ["after", "before"])
def test_record_digest_binds_target_capture_time(monkeypatch, tmp_path, side):
    days, calls = _world()
    if side == "before":
        for c in calls:
            t = pe._ts(c["recorded_at"]) - dt.timedelta(minutes=1)
            c.update(before_at=tp.iso(t), before_known_at=tp.iso(t), before_upside="20",
                     after_at=None, after_known_at=None, after_upside=None)

    def digest():
        archive = tp.Archive(days, calls)
        code, _ = tp.run(monkeypatch, archive, tmp_path, "--write")
        assert code == 0
        run, = dict(archive.loads)[pe.T_RUNS]
        return json.loads(run["inputs"])["records"]["digest"]

    original = digest()
    for c in calls:
        c[side + "_known_at"] = "2027-02-02T00:00:00Z"
    assert digest() != original


@pytest.mark.parametrize("fault", ["clean", "missing_queue", "queued", "unresolved", "negative", "zero", "after"])
def test_stress_matched_path_must_itself_verify(monkeypatch, fault):
    original = pe.report_of

    def probe(res, bootstrap=True):
        p = res["periods"]["forward"]
        forms = p["forms"]
        for levels in p["sims"].values():
            for sim in levels.values():
                sim["queued_at"] = {f: 0 for f, _ in forms}
        stress = p["sims"]["c3"]["stress"]
        cutoff = forms[104][0]
        if fault == "missing_queue":
            stress["queued_at"].pop(cutoff)
        if fault == "queued":
            stress["queued_at"][cutoff] = 1
        if fault == "unresolved":
            stress["meta"][forms[15][0]]["matched_inconclusive"] = True
        if fault in ("negative", "zero"):
            value = -1.0 if fault == "negative" else 0.0
            day = forms[20][0]
            stress["daily"][20]["matched_wealth"] = value
            stress["at_formation"][day] = (stress["at_formation"][day][0], value)
        if fault == "after":
            stress["queued_at"][forms[105][0]] = 1
        return original(res, bootstrap=bootstrap)

    monkeypatch.setattr(pe, "report_of", probe)
    monkeypatch.setattr(pe, "stationary_bootstrap_lower", lambda *a, **k: 0.001)
    reading = rv._decision(105)
    if fault in ("clean", "after"):
        assert all(reading["checks"].values())
    else:
        assert not all(reading["checks"].values()), "stress-only failure qualified"
        assert not reading["checks"]["stress_vs_matched"]
        assert reading["stress_advantage_vs_matched"] is None


@pytest.mark.parametrize("scenario", ["D0", "D1", "D2"])
def test_provisional_mark_survives_a_close_without_an_executable_open(scenario):
    # Portfolio amendment 1.0.1 requires an executable open for restoration.
    days = tp.sess("2026-09-04", "2026-11-27")
    form, first = pe.formations(days, days[0])[0]
    i = days.index(first)
    rows = [r for r in tp.flat([pe.SPY, A], days)
            if r["symbol"] != A or not first < r["date"] <= days[i + 10]]
    for row in rows:
        if row["symbol"] == A and row["date"] == days[i + 11]:
            row.update(open=None, close=12.0, adj_close=12.0)
    sim, _, _ = tp.book("c2", lambda d: {A: 1}, rows=rows, entry={form}, end=days[i + 11],
                        level="gross", scenario=scenario, venues={A: "NYSE"})
    assert sim["flags"]["provisional"] == 1
    assert sim["flags"]["restored"] == 0
    assert sim["trades"][0]["status"] == "provisional"
    assert sim["daily"][-1]["wealth"] == sim["daily"][-2]["wealth"]
