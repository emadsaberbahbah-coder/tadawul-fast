"""Independent recovery probes for f7906a4a. Synthetic in-memory archives only.

Copy into tests/ beside test_track_a_archive_review.py.
Run python -m pytest -q tests/test_track_a_recheck_f7906a4a.py
Update the shared double if the persistence API changes. Keep the verified control.
The bill-domain cases are preflight safeguards using deliberately impossible rates.
"""
import datetime as dt
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_track_a_archive_review import archive, asd, cs, ta  # noqa: E402,F401


def test_verified_repeat_is_noop(archive, tmp_path):
    state, _, invoke = archive
    assert invoke("run") == 0
    (tmp_path / "run").unlink()
    assert invoke("run") == 0 and state["measurements"] == 1
    assert not (tmp_path / "run").exists()


@pytest.mark.parametrize("case", ["payload", "metadata"])
def test_rejected_readback_stays_blocked(archive, tmp_path, case):
    state, _, invoke = archive
    state["case"] = case
    assert invoke("run") == 2
    assert not (tmp_path / "run").exists()
    assert invoke("run") != 0, "an unverified write must remain visible for reconciliation"
    assert state["measurements"] == 1 and not (tmp_path / "run").exists()


def test_duplicate_claim_with_same_token_blocks_repeat(archive, monkeypatch, tmp_path):
    state, _, invoke = archive
    original = asd.load
    def duplicate(session, project, dataset, location, table, day, rows, *args, **kwargs):
        if table == ta.TABLE_RESULTS:
            # Model the reservation append being delivered again while the results are being loaded.
            x = rows[0]
            claim = dict(reserved_at=x["run_at"], **{k: x[k] for k in
                         ("reservation", "registry_1_0_4_sha256", "check_report_sha256", "code_commit", "run_id")})
            original(session, project, dataset, location, ta.TABLE_RESERVATIONS, day, [claim], *args, **kwargs)
        return original(session, project, dataset, location, table, day, rows, *args, **kwargs)
    monkeypatch.setattr(asd, "load", duplicate)
    assert invoke("run") != 0
    assert invoke("run") != 0, "inconsistent reservation multiplicity on repeat"
    assert state["measurements"] == 1 and not (tmp_path / "run").exists()


def test_reservation_must_bind_accepted_report_before_measurement(archive, monkeypatch, tmp_path):
    state, _, invoke = archive
    original = asd.load
    def change_claim(session, project, dataset, location, table, day, rows, *args, **kwargs):
        if table == ta.TABLE_RESERVATIONS:
            rows = [dict(row, check_report_sha256="0" * 64) for row in rows]
        return original(session, project, dataset, location, table, day, rows, *args, **kwargs)
    monkeypatch.setattr(asd, "load", change_claim)
    status = invoke("run")
    assert (status != 0, state["measurements"], (tmp_path / "run").exists()) == (True, 0, False)


def test_corruption_after_success_prevents_verified_noop(archive, monkeypatch, tmp_path):
    state, _, invoke = archive
    assert invoke("run") == 0
    (tmp_path / "run").unlink()
    query = cs.query_all

    def damaged(session, project, location, sql, **kwargs):
        rows = query(session, project, location, sql, **kwargs)
        if ta.TABLE_RESULTS in sql and rows:
            rows[0]["figures"] = "{}"
        return rows

    monkeypatch.setattr(cs, "query_all", damaged)
    assert invoke("run") != 0
    assert state["measurements"] == 1 and not (tmp_path / "run").exists()


DAYS = [dt.date(2003, 12, 1) + dt.timedelta(days=i) for i in range(1127)]
DAYS = [d for d in DAYS if d.weekday() < 5 and d.year <= 2006]


def bars():
    return [dict(date=d.isoformat(), close=100, adj_close=100, volume=1000) for d in DAYS]


def test_executable_bar_with_missing_adjustment_is_a_data_defect():
    reg, _, _ = ta.load_registries()
    reg["calendar"]["months"] = {"first": "2005-01", "last": "2006-12", "count": 24}
    codes = reg["track_a"]["asset_funds"] + reg["track_a"]["sector_funds"]
    bills = ta.Bills({d: 0.0 for d in DAYS})
    cal = ta.Calendar(bars())
    per = ta.Period(cal, bills, "2005-01", "2006-12")
    funds = {c: ta.Fund(c, bars()) for c in codes}
    receipts = {c: dict(bars=len(DAYS), first_date=str(DAYS[0]), last_date=str(DAYS[-1])) for c in codes}
    today = dt.datetime(2026, 12, 18, tzinfo=dt.timezone.utc)
    assert ta.check_report(funds, bills, bills, reg, True, today, receipts)["status"] == "pass"
    rows = bars()
    rows[cal.index[min(per.trades)]]["adj_close"] = None
    funds["EFA"] = ta.Fund("EFA", rows)
    rep = ta.check_report(funds, bills, bills, reg, True, today, receipts)
    assert rep["status"] == "fail" and not rep["funds"]["EFA"]["ok"]


def test_a5_exact_cap_boundary():
    # 62 flat returns plus one 6% return have annualized sample volatility of
    # 0.06 * sqrt(252 / 63) = 0.12 exactly. Compare squared values before sqrt.
    rows = bars()
    cal = ta.Calendar(rows)
    per = ta.Period(cal, ta.Bills({d: 0.0 for d in DAYS}), "2005-01", "2006-12")
    rows[cal.index[per.start]].update(close=106, adj_close=106)
    assert ta.targets_a5({"SPY": ta.Fund("SPY", rows)}, per, per.start) == {"SPY": 1.0}


@pytest.mark.parametrize("yield_pct", [-1200.0, -1201.0, -0.1])
def test_bill_accrual_has_positive_gross_factor(yield_pct):
    reg, _, _ = ta.load_registries()
    reg["calendar"]["months"] = {"first": "2005-01", "last": "2006-12", "count": 24}
    codes = reg["track_a"]["asset_funds"] + reg["track_a"]["sector_funds"]
    funds = {c: ta.Fund(c, bars()) for c in codes}
    receipts = {c: dict(bars=len(DAYS), first_date=str(DAYS[0]), last_date=str(DAYS[-1])) for c in codes}
    today = dt.datetime(2026, 12, 18, tzinfo=dt.timezone.utc)
    quotes = {d: 0.0 for d in DAYS}
    quotes[dt.date(2004, 12, 31)] = yield_pct
    try:
        bills = ta.Bills(quotes)
        rep = ta.check_report(funds, bills, bills, reg, True, today, receipts)
    except ta.Stop:
        assert yield_pct <= -1200
        return
    assert (rep["status"] == "pass") == (yield_pct > -1200)
