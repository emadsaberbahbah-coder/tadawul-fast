"""Independent #1292 recheck. Run from repo root with
python -m pytest -q tests/test_research_daily_bulk_review_a21f893e.py

Uses the checked-in test_research_daily_bulk.py doubles. The partial HTTP
and clock checks exercise LiveSource with an offline opener. The load test
exercises LiveStore.append and the real retry loop, without a BigQuery call.
"""
import datetime as dt
import io
import socket
import sys
import urllib.parse
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_research_daily_bulk import FakeSource, FakeStore, body, eod_rows, go, rb  # noqa: E402

DAY = "2026-12-17"
S = dict(date=DAY, exchange="US", code="ZQ001", split="2/1")
D = dict(date=DAY, exchange="US", code="ZQ001", dividend=0.50,
         currency="USD", unadjustedValue=0.50)


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("The review suite never uses a live service")
    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(socket.socket, "connect", forbidden)
    monkeypatch.setenv("TFB_RESEARCH_BULK", "on")
    monkeypatch.setenv("TFB_RESEARCH_BULK_SHARE", "0.10")
    monkeypatch.setenv("EODHD_API_KEY", "OFFLINE_ONLY")


class Reply(io.BytesIO):
    def __init__(self, data, status=200):
        super().__init__(data)
        self.code = self.status = status
        self.headers = {"Content-Length": str(len(data))}
        if status == 206:
            self.headers["Content-Range"] = f"bytes 0-{len(data)-1}/{len(data)+20}"

    def getcode(self):
        return self.status


def answer(req, split_http=200):
    params = urllib.parse.parse_qs(urllib.parse.urlsplit(req.full_url).query)
    kind = params.get("type", ["eod"])[0]
    rows = {"eod": eod_rows(DAY), "splits": [S], "dividends": [D]}
    return Reply(body(rows[kind]), split_http if kind == "splits" else 200)


# R2. The validity of a counter must be checked before applying the lazy reset.
def test_impossible_quota_date_cannot_erase_usage(monkeypatch):
    usage = dict(apiRequests=99990, dailyRateLimit=100000, apiRequestsDate="2026-02-31")
    monkeypatch.setattr(rb.asd, "eodhd_get", lambda *a, **k: usage)
    ok, detail = rb.budget_check("TEST", 400, 0.1, "2026-12-18")
    assert not ok, detail


def test_allowance_does_not_cross_utc_midnight():
    clock = [dt.datetime(2026, 12, 18, 23, 59, 59, tzinfo=dt.timezone.utc)]
    calls = []

    def opener(req, timeout):
        calls.append(clock[0].date().isoformat())
        clock[0] += dt.timedelta(seconds=2)
        return answer(req)

    def guard(units, part, today):
        return today == "2026-12-18", "only December 18 authorized"

    src = rb.LiveSource("TEST", opener=opener, sleep=lambda _: None)
    try:
        rb.run(FakeStore(), src, write=True, first=DAY, min_rows=3,
               now_fn=lambda: clock[0], budget=guard)
    except rb.Stop:
        pass
    assert "2026-12-19" not in calls, calls


# R3. The bytes are deliberately parseable even for the partial response.
@pytest.mark.parametrize("status", [200, 206])
def test_live_source_honors_http_status(status):
    src = rb.LiveSource("TEST", opener=lambda req, timeout: answer(req, status),
                        attempts=1, sleep=lambda _: None)
    rc, store, _ = go(first=DAY, source=src, budget=lambda *args: (True, "offline"))
    rec, = [r for r in store.tables[rb.TABLE_BODIES] if r["kind"] == "splits"]
    if status == 200:
        assert rc == 0 and len(store.tables[rb.TABLE_MANIFEST]) == 1
    else:
        assert rc != 0 and not store.tables[rb.TABLE_MANIFEST], (rec["http"], rec["status"])
    assert rec["http"] == status


@pytest.mark.parametrize("kind,rows", [
    ("dividends", [dict(S, value=2)]),
    ("splits", [dict(D, split="2/1")]),
    ("dividends", [dict(D, code=["ZQ001"])]),
    ("dividends", [dict(D, unadjustedValue=float("nan"))]),
    ("eod", eod_rows(DAY, open=float("inf"))),
    ("splits", b'[{"code":"ZQ001","date":"2026-12-17","exchange":"US","split":"1/2","split":"2/1"}]'),
], ids=["split-as-cash", "mixed-action", "array-code", "nan-unadjusted-cash",
        "infinite-open", "conflicting-json-keys"])
def test_invalid_payload_cannot_be_committed(kind, rows):
    rc, store, _ = go(first=DAY, source=FakeSource({kind: rows}))
    assert rc != 0 and not store.tables[rb.TABLE_MANIFEST]
    refusal, = [b for b in store.tables[rb.TABLE_BODIES] if b["kind"] == kind]
    assert refusal["status"] != "accepted"


# R4/R5. Neither raw bytes nor derived bars/events are changed.
@pytest.mark.parametrize("table,field,bad", [
    (rb.TABLE_MANIFEST, "made_at", "2026-12-01T08:00:00.000000Z"),
    (rb.TABLE_MANIFEST, "code_commit", "f" * 40),
    (rb.TABLE_BODIES, "kind", "dividends"),
    (rb.TABLE_BODIES, "http", 403),
    (rb.TABLE_BODIES, "answer_bytes", 0),
    (rb.TABLE_BODIES, "rows_kept", 0),
    (rb.TABLE_BODIES, "fetched_at", "2027-12-01T08:00:00.000000Z"),
])
def test_tampered_evidence_fails_restore(table, field, bad):
    rc, store, _ = go(first=DAY, commit="a" * 40, run_id="42")
    assert rc == 0 and DAY in rb.check_completed(store, DAY)
    row = store.tables[table][0]
    assert row[field] != bad
    row[field] = bad
    with pytest.raises(RuntimeError):
        rb.check_completed(store, DAY)


def test_equal_empty_action_bodies_still_need_two_distinct_receipts():
    rc, store, _ = go(first=DAY)
    assert rc == 0
    m, = store.tables[rb.TABLE_MANIFEST]
    assert m["splits_sha256"] == m["dividends_sha256"]
    # Simulate a writer that accidentally bound its splits receipt twice.
    m["dividends_fetch_id"] = m["splits_fetch_id"]
    m["manifest_sha256"] = rb.manifest_digest(m)
    with pytest.raises(RuntimeError):
        rb.verify_session(store, m)


def test_good_session_survives_read_only_recheck():
    rc, store, _ = go(first=DAY, source=FakeSource({"splits": [S], "dividends": [D]}))
    assert rc == 0
    rc, _, src = go(first=DAY, store=store, write=False)
    assert rc == 0 and not src.calls
    assert len(store.tables[rb.TABLE_MANIFEST]) == 1


def test_real_load_loop_waits_for_retry_instead_of_resubmitting(monkeypatch):
    store = rb.LiveStore(None, "project", "dataset", "US", "42", sleep=lambda _: None)
    rows = [{"session": DAY}]
    base = rb.job_base(rb.TABLE_MANIFEST, rows)
    responses = iter([
        {"status": {"state": "DONE", "errorResult": {"message": "failed earlier"}}},
        {"status": {"state": "RUNNING"}},
        {"status": {"state": "DONE"}, "statistics": {"load": {"outputRows": "1"}}},
    ])
    seen = []

    def lookup(job):
        seen.append(job)
        return next(responses)

    monkeypatch.setattr(store, "_job_get", lookup)
    monkeypatch.setattr(store, "_load_job", lambda *a: pytest.fail("retry duplicated"))
    assert store.append(rb.TABLE_MANIFEST, rows) == 0
    assert seen == [base, base + "_r1", base + "_r1"]


def test_prewrite_time_cannot_establish_cutoff_eligibility():
    """Adapt the receipt lookup to the chosen durable job-completion evidence.
    made_at alone is the only manifest clock on 1.0.1. The test measures the
    gap, without asserting that a downstream trial already used that field.
    """
    start = dt.datetime(2026, 12, 18, 6, 41, tzinfo=dt.timezone.utc)
    clock = [start]

    class TimedStore(FakeStore):
        def rows(self, table, day, fetch_ids):
            clock[0] += dt.timedelta(seconds=1)
            return super().rows(table, day, fetch_ids)

        def append(self, table, rows):
            if table == rb.TABLE_MANIFEST:
                clock[0] += dt.timedelta(minutes=12)
                self.committed = clock[0]
            return super().append(table, rows)

    store = TimedStore()
    assert rb.run(store, FakeSource(), write=True, first=DAY,
                  now_fn=lambda: clock[0], min_rows=3) == 0
    marker, = store.tables[rb.TABLE_MANIFEST]
    # If the completion evidence is kept separately, read that evidence here.
    evidence_time = marker.get("committed_at") or [c for c in store.tables[rb.TABLE_COMMITS]
                                                    if c["manifest_sha256"] == marker["manifest_sha256"]][0]["committed_at"]
    parsed = dt.datetime.fromisoformat(evidence_time.replace("Z", "+00:00"))
    assert parsed >= store.committed, (evidence_time, rb.stamp(store.committed))
