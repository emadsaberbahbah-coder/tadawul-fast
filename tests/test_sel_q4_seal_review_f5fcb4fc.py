"""Offline regression probes for SEL-Q4-LR-01 at f5fcb4fce4832934aba9a01aeb031eb6580e9722.

Put beside tests/test_sel_q4_seal.py and run with
python -m pytest -q tests/test_sel_q4_seal_review_f5fcb4fc.py

Synthetic inputs only. No credentials, network, prices or trial outcomes.
The fixture store mirrors the date-only reader in the reviewed commit. When
adding a durable acceptance reader, mirror its interface in FakeStore too.
The writer fixture supplies write_receipt with the run record. If the
adapter reads an artifact separately, move that fixture to the new adapter
boundary. A later discrepancy may use any persistent private evidence table.
An integrity error or a failed run is acceptable for invalid stored evidence.
"""
import copy
import datetime as dt
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_sel_q4_seal as fx  # noqa: E402
from test_sel_q4_seal import (  # noqa: E402
    CAL, EVENING, SEAL_AT, T, FakeClock, FakeStore, good, run_at, sq,
)
from core.sheet_payload_digest import market_payload_evidence  # noqa: E402


DAY = "2026-12-21"


# A. Publication and time
@pytest.mark.parametrize("status,run", [
    pytest.param({"updated": "2026-12-21 14:00:00-05:00"}, fx.RUN, id="publication-before-close-and-source-attempt"),
    pytest.param({"updated": "2026-12-21 21:59:59-05:00"}, fx.RUN, id="after-close-before-source-attempt"),
    pytest.param({"updated": "2026-12-21 23:28:00-05:00"}, fx.RUN, id="publication-after-source-ended"),
    pytest.param({}, dict(fx.RUN, id=777002), id="different-run-id"),
])
def test_bad_provenance_is_never_eligible(status, run):
    clock = fx.FakeClock("2026-12-22T04:30:00Z")
    store = fx.FakeStore(clock)
    source = fx.FakeSource([fx.status_grid(20, **status)], [fx.page(fx.universe())], run)
    sq.capture(store, source, sq.Clock(clock), "preflight", True, fx.IDS)
    chosen = sq.choose(store.captures(dt.date.fromisoformat(DAY)), DAY, fx.CAL)
    assert chosen is None


def test_status_unchanged_does_not_hide_page_change():
    clock = fx.FakeClock("2026-12-22T04:30:00Z")
    store = fx.FakeStore(clock)
    first = sq.capture(store, fx.good(), sq.Clock(clock), "preflight", True, fx.IDS)
    assert first["status"] == "complete"
    clock.set("2026-12-22T05:30:00Z")
    # Same status, shape and row count. Another sync changed the INVEST set
    # but did not update its stamp (see daily_sync.yml lines 154-160).
    count_before = sum(map(len, store.t.values()))
    result = sq.capture(store, fx.good(invest=(4,)), sq.Clock(clock), "preflight", True, fx.IDS)
    assert result["status"] not in ("complete", "already")
    assert sum(map(len, store.t.values())) > count_before
    assert store.t[sq.TABLE_CAPTURES][0] == first["row"]


@pytest.mark.parametrize("match", [True, False], ids=["same-payload", "other-invest-members"])
def test_source_receipt_binds_first_capture(match):
    # A double read is stable even when the status row survived a failed stamp.
    # Model the producer's final matrix receipt for the claimed run and page.
    clock = FakeClock(EVENING)
    store = FakeStore(clock)
    receipt = market_payload_evidence(sq.PAGE, fx.HEADER, fx.universe(invest=(3,)))
    source = good(invest=(3,) if match else (4,))
    source.run_info.update(run_attempt=1, write_receipt=receipt)
    result = sq.capture(store, source, sq.Clock(clock), "preflight", True, fx.IDS)
    assert (result["status"] == "complete") is match


@pytest.mark.parametrize("bad", [
    {"status": "PASS"},
    {"status": "VALID"},
    {"status": "COMPLETE"},
    {"data": "COMPLETE-PARTIAL"},
    {"acq": "COMPLETE123"},
    {"updated": "2026-12-32 23:25:00-05:00"},
])
def test_reject_bad_stamp_as_refusal(bad):
    with pytest.raises(sq.Refusal):
        sq.publication(fx.status_grid(20, **bad))


# B. Commit evidence and integrity
RETRY = "2026-12-22T13:10:00Z"


def _setup():
    clock = FakeClock(EVENING)
    store, source = FakeStore(clock), good()
    assert run_at(store, source, clock, EVENING)[0] == 0
    return store, source, clock


def _must_stop(store, source, clock, when):
    try:
        rc, log = run_at(store, source, clock, when)
    except sq.IntegrityError:
        return
    assert rc != 0, log


def _live_caps(store):
    """Real LiveStore.captures() with completed-job receipts and fake query results."""
    live = object.__new__(sq.LiveStore)
    live.s, live.p, live.d = None, "offline", "offline"
    live.cs = SimpleNamespace(table_present=lambda *_: True)
    live.committed_at = store.committed_at
    live._q = lambda *_: copy.deepcopy(store.t[sq.TABLE_CAPTURES])
    return live.captures(T(EVENING).date())


def test_intact_live_capture_and_stable_retry():
    store, source, clock = _setup()
    assert sq.choose(_live_caps(store), "2026-12-21", CAL)
    assert run_at(store, source, clock, SEAL_AT)[0] == 0
    assert run_at(store, source, clock, RETRY)[0] == 0
    assert len(store.t[sq.TABLE_SEALS]) == 1
    assert len(store.t[sq.TABLE_MEMBERS]) == 20


@pytest.mark.parametrize("field,value", [
    ("source_run_id", "999999"),
    ("source_started_at", "2026-12-21T20:00:00Z"),
    ("source_completed_at", "2026-12-22T13:00:00Z"),
    ("read_completed_at", "2026-12-22T13:00:00Z"),
    ("row_count", 1),
    ("page_sha256", "0" * 64),
    ("status", "refused"),
])
def test_outer_capture_columns_must_agree_with_manifest(field, value):
    store, _, _ = _setup()
    cap = store.t[sq.TABLE_CAPTURES][0]
    assert cap[field] != value
    cap[field] = value  # body and its digest are still intact
    with pytest.raises(sq.IntegrityError):
        _live_caps(store)


@pytest.mark.parametrize("fault", ["missing", "duplicate", "corrupt"])
def test_publication_must_read_back_the_exact_seal_once(fault):
    store, source, clock = _setup()
    append = store.append

    def altered(table, rows, base):
        append(table, rows, base)
        if table == sq.TABLE_SEALS:
            saved = store.t[table]
            if fault == "missing":
                saved.clear()
            elif fault == "duplicate":
                saved.append(copy.deepcopy(saved[0]))
            else:
                saved[0]["manifest_sha256"] = "0" * 64

    store.append = altered
    _must_stop(store, source, clock, SEAL_AT)


@pytest.mark.parametrize("fault", ["duplicate", "corrupt", "changed_member", "lost_member"])
def test_committed_corruption_is_a_trial_level_failure_on_retry(fault):
    store, source, clock = _setup()
    assert run_at(store, source, clock, SEAL_AT)[0] == 0
    seals, members = store.t[sq.TABLE_SEALS], store.t[sq.TABLE_MEMBERS]
    if fault == "duplicate":
        seals.append(copy.deepcopy(seals[0]))
    elif fault == "corrupt":
        seals[0]["manifest_sha256"] = "0" * 64
    elif fault == "lost_member":
        members.pop()
    else:
        members[0]["in_q"] = not members[0]["in_q"]
    _must_stop(store, source, clock, RETRY)


def test_after_open_seal_cannot_recover_as_valid_after_lost_ack():
    store, source, clock = _setup()
    append = store.append

    def lost_ack(table, rows, base):
        append(table, rows, base)
        if table == sq.TABLE_SEALS:
            store.jobs[base] = T("2026-12-22T14:30:01Z")  # server endTime
            raise TimeoutError("load committed, acknowledgment lost")

    store.append = lost_ack
    with pytest.raises(TimeoutError):
        run_at(store, source, clock, SEAL_AT)
    store.append = append
    try:
        rc, log = run_at(store, source, clock, "2026-12-22T14:35:00Z")
    except sq.IntegrityError:
        return
    assert rc != 0 or "LATE" in log or any(
        "LATE" in json.dumps(r) for rows in store.t.values() for r in rows
    ), (log, store.t[sq.TABLE_SEALS][0]["status"])


@pytest.mark.parametrize("target", [sq.TABLE_MEMBERS, sq.TABLE_SEALS])
def test_commit_after_open_must_not_stay_valid(target):
    clock = fx.FakeClock(fx.EVENING)

    class SlowStore(fx.FakeStore):
        def append(self, table, rows, base):
            if table == target:
                clock.set('2026-12-22T14:30:01Z')
            super().append(table, rows, base)

    store, source = SlowStore(clock), fx.good()
    fx.run_at(store, source, clock, fx.EVENING)
    try:
        rc, _ = fx.run_at(store, source, clock, '2026-12-22T14:27:00Z')
        assert rc != 0
    except sq.IntegrityError:
        pass
    # A late marker must survive a new read. A transient Python flag is insufficient.
    try:
        retry, _ = fx.run_at(store, source, clock, '2026-12-22T14:35:00Z')
    except sq.IntegrityError:
        return
    assert retry != 0 or any("LATE" in json.dumps(row)
                             for rows in store.t.values() for row in rows)


# C. Registration and separation of preflight from trial evidence
def test_no_readiness_manifest_no_trial(tmp_path):
    # Pin this negative case independently of future positive fixtures.
    path = tmp_path / "registration.json"
    path.write_text(json.dumps({"trial_id": sq.TRIAL_ID, "protocol_sha256": sq.PROTOCOL_SHA256,
                                "registering_pr": 1300}), encoding="utf-8")
    blobs = {"config/sel_q4_lr_01/registration.json": sq.git_blob_sha(path.read_bytes()),
             "config/sel_q4_lr_01/TFB_SEL_Q4_LR_01_v1.0.0.json": sq.git_blob_sha(sq.PROTOCOL_PATH.read_bytes())}
    pull = {"merged": True, "merged_at": "2026-12-21T14:00:00Z", "merge_sha": "f" * 40, "base": "main"}
    clock = FakeClock(EVENING)
    store = FakeStore(clock)
    source = fx.FakeSource([], [], pull=pull, blobs=blobs)
    try:
        reg = sq.registration_state(store, source, CAL, True, clock(), path=path)
    except sq.IntegrityError:
        pass
    else:
        assert reg["mode"] != "trial"
    assert not store.registration()


def test_trial_must_not_take_a_preflight_capture():
    store, _, clock = _setup()
    assert store.t[sq.TABLE_CAPTURES][0]["mode"] == "preflight"
    clock.set(SEAL_AT)
    try:
        result = sq.seal_day(store, CAL, DAY, 1, "trial", sq.Clock(clock), True, fx.IDS)
    except sq.IntegrityError:
        return
    assert not result["status"].startswith("VALID")
    assert not store.t[sq.TABLE_MEMBERS]


# D. Population and diagnostics
START = dt.datetime(2026, 12, 22, 3, 23, 13, tzinfo=dt.timezone.utc)
NEW = "2026-12-22T03:40:00Z"
OLD = "2026-12-21T03:40:00Z"
HEADER = ["Symbol", "Asset Class", "Currency", "Current Price", "Sector", "Overall Score",
          "Risk Score", "Final Action", "Last Updated (UTC)", "Scoring Schema Version"]


def sample():
    # In a ten-name U, 06 and 07 are the only Q names. Only 00 is INVEST.
    return [[f"XX{i:02}.US", "EQUITY", "USD", 10, "Tech", i*10, risk,
             "INVEST" if i == 0 else "WATCH", NEW, "5.12.0"]
            for i, risk in enumerate([5, 6, 7, 8, 9, 10, 1, 2, 3, 4])]


def test_equivalent_duplicate_is_safe_to_collapse():
    rows = sample()
    extra = rows[0].copy()
    extra[0] = "  xx00.us "
    result = sq.form(HEADER, rows + [extra], START)
    assert result["status"] == "VALID_ACTIVE"
    assert result["counts"]["duplicates_collapsed"] == 1
    assert result["counts"]["universe"] == 10


@pytest.mark.parametrize("index,replacement", [
    pytest.param(1, "ETF", id="class"),
    pytest.param(2, "EUR", id="currency"),
    pytest.param(3, 0, id="price"),
    pytest.param(8, OLD, id="vintage"),
    pytest.param(9, "5.13.0", id="version"),
])
def test_conflicting_trial_inputs_in_selected_capture_invalidate_day(index, replacement):
    rows = sample()
    extra = rows[0].copy()
    extra[0] = "  xx00.us "
    extra[index] = replacement
    for page in (rows + [extra], [extra] + rows):
        result = sq.form(HEADER, page, START)
        assert result["status"] == "INVALID", result["counts"]
        assert "DUPLICATE_CONFLICT" in result["reasons"]


def test_size_diagnostic_preserves_decimal_order():
    rows = sample()
    rows[6][5] = "60.000000000000000000000000000001"
    rows[7][5] = "60.000000000000000000000000000002"
    result = sq.form(HEADER, rows, START)
    assert result["status"] == "VALID_ACTIVE"
    assert [m["security_id"] for m in result["members"] if m["in_q"]] == ["XX06.US", "XX07.US"]
    assert [m["security_id"] for m in result["members"] if m["size_diag"]] == ["XX07.US"]


def test_age_counts_include_the_matched_control():
    rows = sample()
    rows[6][8] = OLD
    rows[7][8] = ""
    result = sq.form(HEADER, rows, START)
    assert result["status"] == "VALID_ACTIVE"
    assert [m["security_id"] for m in result["members"] if m["m_weight"]] == ["XX06.US", "XX07.US"]
    assert result["counts"]["stale_M"] == 1
    assert result["counts"]["stamp_missing_M"] == 1
