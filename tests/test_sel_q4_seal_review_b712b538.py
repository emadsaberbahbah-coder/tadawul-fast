"""SEL-Q4-LR-01 sealer review at b712b5383fbd5b7659232e7b6ded0a5d7995d183.

Run alongside the supplied test_sel_q4_seal.py in tests/ with
python -m pytest -q tests/test_sel_q4_seal_review_b712b538.py

All inputs are synthetic. The artifact tests use the actual LiveSource
reader with network and spreadsheet I/O replaced. For a revised adapter
carry these fixtures across at the transport boundary. If the commit
receipt becomes immutable, simulate its *initial* timing there rather than
mutating it after the fact. Keep both on-time and ambiguous cases.
The final two tests model a full check before relying on a preflight day.
They can use a separate strict reader in place of an hourly audit.
"""
import copy
import datetime as dt
import io
import json
import sys
import zipfile
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_sel_q4_seal as fx  # noqa: E402

sq = fx.sq
DAY = "2026-12-21"
RETRY = "2026-12-22T15:17:00Z"


# Publication identity. The page result end precedes the status stamp
# in run_dashboard_sync.py. The enclosing report ends after stamping.
def _report(pick=3, start="04:00:00", end="04:19:59", status="success"):
    start, end = [f"2026-12-22T{t}Z" for t in (start, end)]
    receipt = fx.market_payload_evidence(sq.PAGE, fx.HEADER, fx.universe(invest=(pick,)))
    receipt.update(live_readback=False, evidence="successful_RAW_update", rows=20,
                   start_a1="A1", written_range="'Global_Markets'!A1")
    summary_end = "2026-12-22T04:21:00Z" if start.endswith("04:00:00Z") else "2026-12-22T03:52:00Z"
    return {"summary": {"start_utc": start, "end_utc": summary_end},
            "results": [{"sheet_name": sq.PAGE, "key": "GLOBAL_MARKETS", "status": status,
                         "start_utc": start, "end_utc": end, "rows_written": 20,
                         "write_receipt": receipt}]}


def _capture(reports, attempt=2, recovery=False, truncated=False):
    # Use the real methods between the Sheets and GitHub transport boundaries.
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        for name, report in reports.items():
            z.writestr(name, json.dumps(report))
    clock = fx.FakeClock(fx.EVENING)
    src = object.__new__(sq.LiveSource)
    prefix = "page-refresh" if recovery else "tadawul-sync-logs"
    artifact = {"name": f"{prefix}-777001-global-markets", "expired": False, "id": 12345,
                "workflow_run": {"id": 777001}, "archive_download_url": "offline",
                "created_at": "2026-12-22T04:23:00Z"}

    def offline(path):
        if "/artifacts" not in path:
            return dict(fx.RUN, run_attempt=attempt)
        # If the implementation follows pagination, make the short read explicit.
        if "page=2" in path.replace("per_page=", "limit="):
            return {"total_count": 2, "artifacts": []}
        return {"total_count": 2 if truncated else 1, "artifacts": [artifact]}

    src._gh = offline
    src._artifact = lambda _: buf.getvalue()
    src.syncs_running = lambda: False
    src.read_status = lambda: fx.status_grid(20, updated="2026-12-21 23:20:00-05:00")
    src.read_page = lambda: fx.page(fx.universe(invest=(3,)))
    return sq.capture(fx.FakeStore(clock), src, sq.Clock(clock), "preflight", True, fx.IDS)


CURRENT = "sync_runner_global-markets_market_777001_2.json"


def test_correct_attempt_and_payload():
    assert _capture({CURRENT: _report()})["status"] == "complete"


@pytest.mark.parametrize("report,attempt", [
    ("sync_runner_global-markets_market_777001_1.json", 2),
    ("sync_runner_global-markets_market_777002_2.json", 2),
    ("sync_summary.json", 2),
    (CURRENT, None),
])
def test_same_grid_wrong_writer_evidence_is_not_a_publication(report, attempt):
    assert _capture({report: _report()}, attempt)["status"] != "complete"


def test_earlier_recovery_cannot_certify_latest_stamp():
    # The sheet matches only the first write. The stamp is in the second cycle,
    # whose receipt shows a different INVEST name. Script run_inline_page_recovery.py
    # produces these paths at lines 303-305.
    reports = {"sync_runner_receipt.json": _report(3, "03:30:00", "03:51:00"),
               "cycle2/sync_runner_receipt.json": _report(9)}
    assert _capture(reports, attempt=1, recovery=True)["status"] != "complete"


def test_matching_page_with_failed_writer_is_not_attested_success():
    assert _capture({CURRENT: _report(status="failed")})["status"] != "complete"


def test_unfinished_artifact_listing_cannot_prove_final_writer():
    try:
        result = _capture({CURRENT: _report()}, truncated=True)
    except (RuntimeError, sq.Refusal):
        return
    assert result["status"] != "complete"


def test_later_recovery_can_prove_the_page_when_order_is_clear():
    reports = {"sync_runner_receipt.json": _report(9, "03:30:00", "03:51:00"),
               "cycle2/sync_runner_receipt.json": _report(3)}
    assert _capture(reports, attempt=1, recovery=True)["status"] == "complete"


# Admission, capture storage and cutoff.
def test_registration_rejected_before_any_table_access(tmp_path):
    path = tmp_path / "registration.json"
    path.write_text("{}")
    clock = fx.FakeClock(fx.EVENING)
    store = fx.FakeStore(clock)
    accessed = []
    store.ensure_tables = lambda: accessed.append("ensure")
    with pytest.raises(sq.IntegrityError):
        fx.run_at(store, fx.good(), clock, fx.EVENING, reg_path=path)
    assert not accessed


@pytest.mark.parametrize("fault", ["missing", "duplicate", "altered"])
def test_capture_marker_must_read_back_exactly_once(fault):
    clock = fx.FakeClock(fx.EVENING)
    store = fx.FakeStore(clock)
    append = store.append

    def faulty(table, rows, base):
        append(table, rows, base)
        if table == sq.TABLE_CAPTURES:
            back = store.t[table]
            if fault == "missing":
                back.clear()
            elif fault == "duplicate":
                back.append(copy.deepcopy(back[0]))
            else:
                back[0]["manifest_sha256"] = "a" * 64

    store.append = faulty
    try:
        rc, log = fx.run_at(store, fx.good(), clock, fx.EVENING)
    except sq.IntegrityError:
        return
    assert rc != 0, log


@pytest.mark.parametrize("evidence", ["intact", "at_cutoff", "unknown"])
def test_known_late_and_unknown_commit_are_distinct(evidence):
    # A proven late morning commit leaves the evening as the latest eligible
    # capture. With unknown timing, resolve the ambiguity before sealing.
    clock = fx.FakeClock(fx.EVENING)
    store = fx.FakeStore(clock)
    assert fx.run_at(store, fx.good(), clock, fx.EVENING)[0] == 0
    src = fx.good(invest=(8,))
    src.statuses = [fx.status_grid(20, run="777777", updated="2026-12-22 07:10:00-05:00")]
    src.run_info.update(id=777777, run_started_at="2026-12-22T11:14:00Z", updated_at="2026-12-22T12:15:00Z")
    src.run = lambda _: fx.FakeSource.run(src, fx.RUN_ID)
    assert fx.run_at(store, src, clock, "2026-12-22T12:21:00Z")[0] == 0
    evening, morning = store.t[sq.TABLE_CAPTURES]
    assert evening["status"] == morning["status"] == "complete"
    lost = f"selq4_cap_{sq._jid(morning['capture_id'])}"
    if evidence != "unknown":
        expected = morning
        if evidence == "at_cutoff":
            store.jobs[lost] = fx.T("2026-12-22T12:30:00Z")
            expected = evening
        assert fx.run_at(store, src, clock, fx.SEAL_AT)[0] == 0
        assert store.t[sq.TABLE_SEALS][0]["capture_id"] == expected["capture_id"]
        return
    del store.jobs[lost]  # completed marker still present but no server time
    try:
        rc, log = fx.run_at(store, src, clock, fx.SEAL_AT)
    except sq.IntegrityError:
        return
    assert not any(r["status"].startswith("VALID") for r in store.t[sq.TABLE_SEALS]), (rc, log)


def test_impossible_capture_commit_chronology():
    clock = fx.FakeClock(fx.EVENING)
    store = fx.FakeStore(clock)
    assert fx.run_at(store, fx.good(), clock, fx.EVENING)[0] == 0
    marker = store.t[sq.TABLE_CAPTURES][0]
    store.jobs[f"selq4_cap_{sq._jid(marker['capture_id'])}"] = fx.T("2026-12-21T19:00:00Z")
    try:
        rc, log = fx.run_at(store, fx.good(), clock, fx.SEAL_AT)
    except sq.IntegrityError:
        return
    assert not any(r["status"].startswith("VALID") for r in store.t[sq.TABLE_SEALS]), (rc, log)


# Seal and discrepancy evidence.
def _committed(late=False):
    clock = fx.FakeClock(fx.EVENING)
    store, src = fx.FakeStore(clock), fx.good()
    assert fx.run_at(store, src, clock, fx.EVENING)[0] == 0
    append = store.append

    def after_load(table, rows, base):
        if table == sq.TABLE_SEALS and late:
            clock.set("2026-12-22T14:30:01Z")
        append(table, rows, base)

    store.append = after_load
    rc, log = fx.run_at(store, src, clock, fx.SEAL_AT)
    assert rc == int(late)
    assert len(store.t[sq.TABLE_SEALS]) == 1
    return store, src, clock, log


def _must_fail(store, src, clock, when=RETRY):
    try:
        rc, log = fx.run_at(store, src, clock, when)
    except sq.IntegrityError:
        return
    assert rc != 0, log


def test_effective_late_status_in_summary():
    _, _, _, log = _committed(late=True)
    assert "LATE" in log
    assert "(preflight): VALID_ACTIVE" not in log, log


@pytest.mark.parametrize("fault", ["duplicate", "wrong_day", "wrong_seal_digest", "invalid_detail", "orphan"])
def test_discrepancy_integrity(fault):
    store, src, clock, _ = _committed(late=True)
    evidence = store.t[sq.TABLE_DISCREPANCIES]
    assert len(evidence) == 1
    d = evidence[0]
    if fault == "duplicate":
        evidence.append(copy.deepcopy(d))
    elif fault == "wrong_day":
        d["formation_date"] = "2026-12-18"
    elif fault == "wrong_seal_digest":
        body = json.loads(d["detail"])
        body["seal_manifest_sha256"] = "0" * 64
        d["detail"] = sq.canonical(body).decode()
    elif fault == "invalid_detail":
        d["detail"] = "{"
    elif fault == "orphan":
        evidence.append(dict(d, seal_id="selq4-preflight-2026-12-18"))
    _must_fail(store, src, clock)


def test_missing_discrepancy_must_not_be_reported_as_recorded_again():
    store, src, clock, _ = _committed(late=True)
    # The append job ID has already succeeded. Recovery cannot simply append
    # again and claim a marker was recorded if the row is absent.
    store.t[sq.TABLE_DISCREPANCIES].clear()
    try:
        rc, log = fx.run_at(store, src, clock, RETRY)
    except sq.IntegrityError:
        return
    assert rc != 0
    assert store.t[sq.TABLE_DISCREPANCIES] or "recorded LATE_COMMIT" not in log


def test_ordinary_on_time_commit_remains_valid():
    store, src, clock, log = _committed()
    assert "VALID_ACTIVE" in log and not store.t[sq.TABLE_DISCREPANCIES]
    assert fx.run_at(store, src, clock, RETRY)[0] == 0


# Before a date can count as readiness evidence, check the original
# captured payload and the membership, including older dates. A separate
# full verification entry point is fine. Keep lighter incremental checks.
def _four_days():
    clock = fx.FakeClock(fx.EVENING)
    store = fx.FakeStore(clock)
    for day in ("2026-12-21", "2026-12-22", "2026-12-23", "2026-12-24"):
        src = fx.good()
        stamp = day + " 20:00:00-05:00"
        run_id = "77" + day.replace("-", "")
        src.statuses = [fx.status_grid(20, run=run_id, updated=stamp)]
        src.run_info["id"] = int(run_id)
        src.run = lambda _, src=src: fx.FakeSource.run(src, fx.RUN_ID)
        for row in src.pages[0][1:]:
            row[-1] = day + "T19:20:00-05:00"
        src.run_info.update(run_started_at=day + "T19:00:00-05:00", updated_at=day + "T20:00:00-05:00")
        assert fx.run_at(store, src, clock, day + "T20:10:00-05:00")[0] == 0
        seal_at = sq.iso(fx.CAL.cutoff_at(day) + dt.timedelta(minutes=10))
        assert fx.run_at(store, src, clock, seal_at)[0] == 0
    assert [r["status"] for r in store.t[sq.TABLE_SEALS]] == ["VALID_ACTIVE"] * 4
    return store, src, clock


def test_old_committed_membership_corruption():
    store, src, clock = _four_days()
    member = store.t[sq.TABLE_MEMBERS][0]
    assert member["formation_date"] == DAY
    member["in_i"] = not member["in_i"]
    _must_fail(store, src, clock, "2026-12-28T13:00:00Z")


def test_sealed_capture_payload_remains_verifiable():
    store, src, clock, _ = _committed()
    store.t[sq.TABLE_ROWS][1]["cells_json"] = "[]"
    _must_fail(store, src, clock)
