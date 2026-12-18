"""Offline SEL-Q4-LR-01 review at 93c95f45aec1f22ce90a267a7839519106a2c336.

Place beside the existing 1.0.2 tests and run
python -m pytest -q tests/test_sel_q4_seal_review_93c95f45.py

The writer cases exercise the real artifact reader using the previous
review's ZIP fixture. The other cases use synthetic captures and a fake
append-only clocked store. All tests are local and measure no returns.
"""

import copy
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_sel_q4_seal as fx  # noqa: E402
import test_sel_q4_seal_review_b712b538 as archive  # noqa: E402

sq = fx.sq


@pytest.mark.parametrize("end,accepted", [
    ("04:19:59.978123", True),
    ("04:20:00.123456", True),
    ("04:20:01.000000", False),
])
def test_producer_seconds_and_result_microseconds(end, accepted):
    # The producer records end_utc with fractional seconds *before*
    # _status_ts_str() drops fractional seconds. The fixture stamp is 04:20:00Z.
    r = archive._capture({archive.CURRENT: archive._report(end=end)})
    assert (r["status"] == "complete") is accepted, r["reason"]


def test_recovery_cannot_attest_a_different_attempt():
    # The stamped run attempt began at 03:23:13Z. The only matching write
    # completed before then. Recovery filenames contain no attempt identifier.
    earlier = archive._report(start="02:00:00", end="03:10:00")
    earlier["summary"]["end_utc"] = "2026-12-22T03:12:00Z"
    r = archive._capture({"sync_runner_receipt.json": earlier}, attempt=2, recovery=True)
    assert r["status"] != "complete"


def test_recovery_whose_report_finished_before_stamp_is_not_the_writer():
    # _Status was stamped at 04:20:00Z. The only recovery report began
    # after this run started but finished at 03:52:00Z, long before stamping.
    earlier = archive._report(start="03:30:00", end="03:51:00")
    r = archive._capture({"sync_runner_receipt.json": earlier}, attempt=1, recovery=True)
    assert r["status"] != "complete"


def test_recovery_in_current_report():
    current = archive._report(end="04:19:59.901231")
    result = archive._capture({"sync_runner_receipt.json": current}, recovery=True)
    assert result["status"] == "complete", result["reason"]


def test_ordering_keeps_fractional_seconds():
    # Selection uses the full precision even within a _Status second.
    reports = {"sync_runner_receipt.json": archive._report(9, "03:30:00", "04:19:59.123456"),
               "cycle2/sync_runner_receipt.json": archive._report(3, "04:19:59.456700", "04:19:59.999900")}
    reports["sync_runner_receipt.json"]["summary"]["end_utc"] = "2026-12-22T04:19:59.300000Z"
    reports["cycle2/sync_runner_receipt.json"]["summary"]["end_utc"] = "2026-12-22T04:20:01Z"
    result = archive._capture(reports, recovery=True)
    assert result["status"] == "complete", result["reason"]


def _evidence(invalid=False):
    clock = fx.FakeClock(fx.EVENING)
    store, source = fx.FakeStore(clock), fx.good()
    if invalid:
        source.pages[0][1][fx.HEADER.index("Final Action")] = "INVALID_ACTION"
    fx.run_at(store, source, clock, fx.EVENING)
    fx.run_at(store, source, clock, fx.SEAL_AT)
    seal, = store.t[sq.TABLE_SEALS]
    assert seal["status"] == ("INVALID" if invalid else "VALID_ACTIVE")
    assert seal["capture_id"] == store.t[sq.TABLE_CAPTURES][0]["capture_id"]
    return clock, store, source


def _verify(clock, store, source):
    return sq.main(["--verify-all"], store=store, source=source, now_fn=clock)


@pytest.mark.parametrize("fault", ["none", "lost_receipt", "duplicate", "corrupt_receipt", "other_attempt"])
def test_full_check_requires_exactly_one_intact_source_receipt(monkeypatch, fault):
    monkeypatch.setenv("TFB_SEL_Q4_SEAL", "on")
    clock, store, source = _evidence()
    markers = store.t[sq.TABLE_CAPTURES]
    if fault == "lost_receipt":
        markers.clear()
    elif fault == "duplicate":
        markers.append(copy.deepcopy(markers[0]))
    elif fault == "corrupt_receipt":
        markers[0]["manifest_sha256"] = "0" * 64
    elif fault == "other_attempt":
        # Simulate a different internally consistent receipt with identical page cells.
        row = markers[0]
        manifest = json.loads(row["manifest"])
        row["source_run_attempt"] = 2
        manifest["columns"]["source_run_attempt"] = 2
        manifest["source_run"]["run_attempt"] = 2
        row["manifest"] = sq.canonical(manifest).decode()
        row["manifest_sha256"] = sq.sha(row["manifest"].encode())
    assert _verify(clock, store, source) == (0 if fault == "none" else 1)


def test_full_check_reads_captured_pages_even_when_no_members(monkeypatch):
    monkeypatch.setenv("TFB_SEL_Q4_SEAL", "on")
    clock, store, source = _evidence(invalid=True)
    assert not store.t[sq.TABLE_MEMBERS]
    store.t[sq.TABLE_ROWS].clear()
    assert _verify(clock, store, source) == 1


def test_invalid_with_intact_page_is_auditable(monkeypatch):
    monkeypatch.setenv("TFB_SEL_Q4_SEAL", "on")
    clock, store, source = _evidence(invalid=True)
    before = copy.deepcopy(store.t)
    assert _verify(clock, store, source) == 0
    assert store.t == before


def _first_capture():
    clock = fx.FakeClock(fx.EVENING)
    store, source = fx.FakeStore(clock), fx.good()
    assert fx.run_at(store, source, clock, fx.EVENING)[0] == 0
    return clock, store, source


@pytest.mark.parametrize("target", [sq.TABLE_MEMBERS, sq.TABLE_SEALS])
def test_server_confirms_storage_before_cutoff_cannot_count_as_valid(target):
    # The runner believes it is time to seal. The authoritative server still
    # places the actual write before the 07:30 ET cutoff.
    clock, store, source = _first_capture()
    append = store.append

    def early(table, rows, base):
        append(table, rows, base)
        if table == target:
            store.jobs[base] = fx.T("2026-12-22T12:29:59Z")

    store.append = early
    try:
        rc, log = fx.run_at(store, source, clock, "2026-12-22T12:30:01Z")
    except sq.IntegrityError:
        return
    assert rc != 0 or not any(r["status"].startswith("VALID") for r in store.t[sq.TABLE_SEALS]), log


@pytest.mark.parametrize("fault", ["missing", "nonsense", "on_time", "other_late"])
def test_late_discrepancy_time_needs_verification(fault):
    clock, store, source = _first_capture()
    append = store.append

    def late(table, rows, base):
        if table == sq.TABLE_SEALS:
            clock.set("2026-12-22T14:30:01Z")
        append(table, rows, base)

    store.append = late
    assert fx.run_at(store, source, clock, fx.SEAL_AT)[0] == 1
    d = store.t[sq.TABLE_DISCREPANCIES][0]
    detail = json.loads(d["detail"])
    assert fx.T(detail["committed_at"]) == fx.T("2026-12-22T14:30:01Z")
    if fault == "missing":
        detail.pop("committed_at")
    else:
        detail["committed_at"] = {"nonsense": "garbage", "on_time": "2026-12-22T14:29:00Z",
                                  "other_late": "2026-12-22T14:31:00Z"}[fault]
    d["detail"] = sq.canonical(detail).decode()
    try:
        rc, log = fx.run_at(store, source, clock, "2026-12-22T15:00:00Z")
    except sq.IntegrityError:
        return
    assert rc != 0, log



def test_seal_cannot_commit_before_its_members():
    clock, store, source = _first_capture()
    append = store.append

    def reversed_time(table, rows, base):
        append(table, rows, base)
        if table == sq.TABLE_SEALS:
            store.jobs[base] = fx.T("2026-12-22T12:39:59Z")

    store.append = reversed_time
    try:
        rc, log = fx.run_at(store, source, clock, fx.SEAL_AT)  # members committed at 12:40
    except sq.IntegrityError:
        return
    assert rc != 0, log


def test_no_evidence_of_time_never_makes_late_valid():
    clock, store, source = _first_capture()
    append = store.append

    def unknown_time(table, rows, base):
        append(table, rows, base)
        if table == sq.TABLE_SEALS:
            store.jobs[base] = None

    store.append = unknown_time
    try:
        rc, log = fx.run_at(store, source, clock, fx.SEAL_AT)
    except sq.IntegrityError:
        return
    assert rc != 0 and "VALID_ACTIVE -" not in log
    assert "LATE" in log or "UNVERIFIED" in log


def test_discrepancy_id_verified_during_first_write():
    clock, store, source = _first_capture()
    append = store.append

    def faulty(table, rows, base):
        if table == sq.TABLE_SEALS:
            clock.set("2026-12-22T14:30:01Z")
        append(table, rows, base)
        if table == sq.TABLE_DISCREPANCIES:
            store.t[table][0]["discrepancy_id"] = "unrelated"

    store.append = faulty
    try:
        rc, log = fx.run_at(store, source, clock, fx.SEAL_AT)
    except sq.IntegrityError:
        return
    assert rc != 0 and "recorded LATE_COMMIT" not in log
