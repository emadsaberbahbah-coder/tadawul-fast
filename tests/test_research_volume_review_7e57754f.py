"""PR 1299 at 7e57754f. Offline synthetic regressions, using the PR's own Archive.

Run beside test_research_volume.py. tv.run substitutes in-memory query, load and
table helpers and passes a dummy session. No live read or write is needed.
"""
import datetime as dt
import json
import re
import sys
from fractions import Fraction
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_research_volume as tv  # noqa: E402

rv = tv.rv


def _archive():
    """Two MAIN and four WIDE candidates on date 1. No blocking uncertainty."""
    a = tv.world()
    for ep in a.eps:
        if ep["security_id"] in {"RSD", "RSG"}:
            ep.update(tier=2, status="single")
    # The code with unknown coverage and a clean reserve both fail the price test.
    a.rows["ZQC.US"] = tv.series(tv.SESSIONS, close=4.0)
    a.rows["ZQD.US"] = tv.series(tv.SESSIONS, close=4.0)
    original = a.ireport

    def report():
        rep = original()
        rep["status"].setdefault("quarantined", 0)
        return dict(rep, clear=not rep["status"]["quarantined"],
                    config_sha256=rv.ri.CONFIG_SHA256, registry_sha256=rv.REGISTRY_SHA256)

    a.ireport = report
    a.bound["accepted_bars"]["n"] = len(a.rows)
    query = a.query

    def with_count(sql):
        rows = query(sql)
        if "STRING_AGG(CONCAT(acc.symbol, ' ', acc.f.fetch_id)" in sql:
            rows[0]["n"] = len(a.rows)
        return rows

    a.query = with_count
    return a


def _book(arc):
    first = next(r for t, rows in arc.loads if t == rv.TABLE_ELIG for r in rows
                 if r["formation_date"] == tv.FORMS[0] and r["universe"] == "MAIN")
    return [(sid, Fraction(median)) for sid, _, median in json.loads(first["members"])]


def test_control_correct_split_and_clean_publication(monkeypatch, tmp_path):
    arc = _archive()
    rc, report = tv.run(monkeypatch, arc, tmp_path, "--write")
    assert rc == 0 and report["complete"] and report["clear"] and report["recorded"]
    assert _book(arc) == [("RSE", 1_500_000), ("RSA", 1_000_000)]


@pytest.mark.parametrize("fault", ["tier_substitution", "foreign_code"])
def test_candidate_reconciliation(monkeypatch, tmp_path, fault):
    arc = _archive()
    first = tv.FORMS[0]
    assert sorted(w["tier"] for w in arc.windows(first) if w["reason"] == "candidate") == [1, 1, 2, 2]
    query = arc.query
    injected = []

    def changed(sql):
        rows = query(sql)
        if "FROM dec WHERE reason = 'candidate'" in sql:
            same_date = [r for r in rows if r["f"] == first]
            row = next(r for r in same_date if r["security_id"] == "RSA")
            if fault == "tier_substitution":
                # A different mapped security replaces one tier 1 candidate.
                # All submitted tiers agree with their canonical codes.
                row.update(security_id="RSD", tier=2, codes='["ZQD.US"]',
                           close_f=20.0, naive="1000000")
                assert sorted(r["tier"] for r in same_date) == [1, 2, 2, 2]
            else:
                # Keep ID, tier, naive median and counts. Borrow another code's
                # split plan, so the actual 2:1 adjustment disappears.
                row["codes"] = '["ZQB.US"]'
            injected.append(fault)
        return rows

    arc.query = changed
    rc, report = tv.run(monkeypatch, arc, tmp_path, "--write")
    assert injected == [fault]
    assert rc != 0 or not report["clear"], _book(arc)


def test_identity_clear_column_cannot_override_hashed_report(monkeypatch, tmp_path):
    arc = _archive()
    # Out of the volume pool on both dates. Its quarantine still blocks identity.
    next(ep for ep in arc.eps if ep["security_id"] == "RSD")["status"] = "quarantined"
    assert arc.ireport()["clear"] is False
    # tv.Archive hashes the actual report but always supplies True in the column.
    rc, report = tv.run(monkeypatch, arc, tmp_path)
    assert rc != 0 or (not report["identity_clear"] and not report["clear"])


def test_disjoint_price_windows_cannot_create_a_jump(monkeypatch, tmp_path):
    arc = _archive()
    days = tv.SESSIONS
    early, late = days[50], days[370]
    code = "ZQA.US"
    fetch = arc.events[0]["fetch_id"]
    events = [dict(tv.ev(d), symbol=code, fetch_id=fetch) for d in (early, late)]
    arc.events = events
    page = tv.page_of(code, fetch, [dict(date=d, split="2/1") for d in (early, late)])
    arc.raw[0] = page
    next(r for r in arc.cov if r["symbol"] == code).update(**tv.cov_receipt(tv.receipt_of(code, [page])))
    # One true split, then a price adjustment far from both events. A halt
    # removes every pre-event bar in the second +/-40 calendar-day slice.
    # The last valid close before the late event and the first after are both 10.
    bars = [dict(date=d, close=40.0 if i < 50 else 20.0 if i < 200 else 10.0,
                 adj_close=10.0, volume=50_000.0)
            for i, d in enumerate(days) if i <= 335 or i >= 370]
    arc.rows[code] = bars
    assert rv.confirmed_dates(bars, events, days) == {early}
    assert dt.date.fromisoformat(late) - dt.date.fromisoformat(days[335]) > dt.timedelta(days=40)
    query = arc.query
    exercised = []

    def as_queried(sql):
        rows = query(sql)
        # tv.Archive normally returns all prices. Model the actual predicate
        # at this head. If SQL later supplies full-history LAG fields, adapt
        # this fixture to return those fields from bars before slicing.
        if "SELECT DISTINCT b.symbol" in sql and "DATE_SUB(evs.date" in sql and "LAG(" not in sql.upper():
            rows = [r for r in rows if any(
                abs((dt.date.fromisoformat(r["date"]) - dt.date.fromisoformat(d)).days) <= rv.NEAR_DAYS
                for d in (early, late))]
            exercised.append(True)
        elif "DATE_SUB(evs.date" in sql and "LAG(" in sql.upper():
            # Adapter updated as the README asks (Claude, 18 Dec): the query now computes each row's predecessor
            # on the complete series; tv.Archive returns those fields from the full ordered series and applies the
            # same +/-40-day slices after them.
            assert all(abs((dt.date.fromisoformat(r["date"]) - dt.date.fromisoformat(d)).days) <= rv.NEAR_DAYS
                       for r in rows if r["symbol"] == code for d in [min((early, late), key=lambda e: abs(
                           (dt.date.fromisoformat(r["date"]) - dt.date.fromisoformat(e)).days))])
            assert any(r["date"] == late and r["prev_date"] == days[335] for r in rows)
            exercised.append(True)
        return rows

    arc.query = as_queried
    rc, report = tv.run(monkeypatch, arc, tmp_path, "--write")
    assert exercised, "Update the Archive adapter if the event query now computes predecessors in SQL"
    if rc == 0:
        treatments = {r["date"]: r["treatment"] for t, rows in arc.loads
                      if t == rv.TABLE_SPLITS for r in rows if r["symbol"] == code}
        assert treatments[early] == "applied"
        assert treatments[late] != "applied", (treatments, _book(arc), report["clear"])
        assert not report["clear"]


def test_a_saturday_bar_cannot_confirm_a_monday_event():
    sessions = ["2024-06-06", "2024-06-07", "2024-06-10", "2024-06-11"]
    rows = [dict(date=d, close=p, adj_close=50, volume=1000) for d, p in
            [("2024-06-06", 100), ("2024-06-07", 50), ("2024-06-08", 50)]]
    assert not rv.confirmed_dates(rows, [tv.ev("2024-06-10")], sessions)


def test_strict_json_rejects_non_json_numeric_constant():
    assert rv.parse_split_body(b'[{"date":"2024-06-10","split":"2/1","extra":NaN}]') is None


@pytest.mark.parametrize("field", ["bound_sha256", "report", "clear"])
def test_changed_run_must_not_be_marked_recorded(monkeypatch, tmp_path, field):
    arc = _archive()
    if field == "clear":
        # Create a real volume contender. The manifest must never promote
        # this diagnostic run to clear even if its digest columns survive.
        arc.rows["ZQC.US"] = tv.series(tv.SESSIONS, close=20.0)
    query = arc.query
    injected = []

    def changed(sql):
        rows = query(sql)
        if rv.TABLE_RUNS in sql and "WHERE x.volume_run" in sql:
            assert len(rows) == 1
            bad = {"bound_sha256": "0" * 64, "report": "{}", "clear": True}[field]
            assert rows[0][field] != bad
            rows[0][field] = bad
            # Use only the columns the read-back actually selects. tv.Archive
            # normally returns the entire row even for a short projection.
            projection = sql.partition(" FROM ")[0]
            if "*" not in projection:
                names = set(re.findall(r"\bx\.(\w+)", projection))
                rows = [{k: v for k, v in rows[0].items() if k in names}]
            injected.append(field)
        return rows

    arc.query = changed
    rc, report = tv.run(monkeypatch, arc, tmp_path, "--write")
    assert injected == [field]
    assert rc != 0 and report["recorded"] is False, (rc, report.get("recorded"), field)
