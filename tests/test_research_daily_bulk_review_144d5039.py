"""PR #1292, 144d5039. Standalone review with the PR's own test doubles.

Place in tests/ beside test_research_daily_bulk.py. Run with
python -m pytest -q tests/test_research_daily_bulk_review_144d5039.py
Synthetic only. No provider, credential, BigQuery or production access required.
When changing the archive interface, extend the fake's read-back too. Do not
make the failure tests green by allowing a broken happy path or by weakening
the verification. Amend tests that assume a different opt-in or payload shape.
"""
import io
import socket
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_research_daily_bulk import FakeSource, FakeStore, go, rb, eod_rows, body, NOW

@pytest.fixture(autouse=True)
def isolate(monkeypatch):
    def no_network(*args, **kwargs):
        pytest.fail("No live connections in this suite")
    monkeypatch.setattr(socket, "create_connection", no_network)
    monkeypatch.setattr(socket.socket, "connect", no_network)
    monkeypatch.setenv("TFB_RESEARCH_BULK", "on")
    monkeypatch.setenv("EODHD_API_KEY", "TEST_ONLY")


DAY = "2026-12-17"
S = {"date": DAY, "code": "ZQ001", "exchange": "US", "split": "2/1"}
D = {"date": DAY, "code": "ZQ002", "exchange": "US", "dividend": 0.5, "currency": "USD"}


def attempt(answers):
    store = FakeStore()
    try:
        go(store=store, source=FakeSource(answers), first=DAY)
    except rb.Stop:
        pass
    return store


def test_clean_actions_and_two_distinct_distributions():
    store = attempt({"splits": [S], "dividends": [D, dict(D, dividend=0.25, type="special")]})
    manifest, = store.tables[rb.TABLE_MANIFEST]
    assert (manifest['bars'], manifest['splits'], manifest['dividends']) == (6, 1, 2)


@pytest.mark.parametrize("kind,rows", [
    ("splits", eod_rows(DAY)),
    ("splits", [dict(S, split="1/0")]),
    ("splits", [S, dict(S, split="3/1")]),
    ("dividends", [dict(D, dividend="NaN")]),
    ("dividends", [dict(D, metadata=[{"error": "not authorized"}])]),
    ("dividends", [dict(D, exchange="LSE")]),
    ("eod", eod_rows(DAY, exchange_short_name="LSE")),
    ("eod", eod_rows(DAY + "-bogus")),
    ("eod", eod_rows(DAY, 4) + [dict(eod_rows(DAY)[0], close=20.0)]),
], ids=["wrong-kind-as-no-events", "bad-split", "conflicting-split", "nonfinite-dividend", "nested-error",
        "wrong-exchange-dividend", "wrong-exchange-eod", "invalid-date-prefix", "conflicting-price"])
def test_unreliable_response_cannot_publish_a_clean_manifest(kind, rows):
    store = attempt({kind: rows})
    assert not store.tables[rb.TABLE_MANIFEST]
    saved = [b for b in store.tables[rb.TABLE_BODIES] if b["kind"] == kind]
    assert any(r["status"] != "accepted" and r["answer_sha256"] == rb.sha(body(rows)) for r in saved)


# Default isolation in both entry points. A write flag cannot turn on network reads.
@pytest.mark.parametrize("setting", [None, "typo"])
def test_must_explicitly_enable_before_any_io(monkeypatch, setting):
    if setting is None:
        monkeypatch.delenv("TFB_RESEARCH_BULK", raising=False)
    else:
        monkeypatch.setenv("TFB_RESEARCH_BULK", setting)
    src, store = FakeSource(), FakeStore(exists=False)
    rb.main(["--write", "--first", DAY], source=src, store=store, now_fn=lambda: NOW)
    assert not (src.calls or store.created or store.appends)


def test_workflow_never_injects_default_on():
    wf = Path(rb.__file__).resolve().parents[1] / ".github/workflows/research_daily_bulk.yml"
    assert "vars.TFB_RESEARCH_BULK || 'on'" not in wf.read_text()


# The authorization below is a run-wide total, not a refill on each retry.
def test_four_hundred_units_never_buy_nine_attempts():
    calls = []
    def timeout(req, seconds):
        calls.append(1)
        raise TimeoutError("simulated lost response")
    src = rb.LiveSource("TEST_ONLY", opener=timeout, sleep=lambda _: None)
    try:
        go(first=DAY, source=src, budget=lambda units, fraction, today: (units <= 400, "400 cap"))
    except rb.Stop:
        pass
    assert len(calls) * rb.UNITS_PER_REQUEST <= 400


def test_full_clean_pass_needs_three_attempts():
    import urllib.parse
    calls = []
    class Reply(io.BytesIO):
        status = 200
        def getcode(self):
            return 200
    def ok(req, seconds):
        kind = urllib.parse.parse_qs(urllib.parse.urlsplit(req.full_url).query).get("type", ["eod"])[0]
        calls.append(kind)
        return Reply(body({"splits": [S], "dividends": [D], "eod": eod_rows(DAY)}[kind]))
    src = rb.LiveSource("TEST_ONLY", opener=ok, sleep=lambda _: None)
    rc, store, _ = go(first=DAY, source=src, budget=lambda units, fraction, today: (units <= 400, "400 cap"))
    assert rc == 0 and sorted(calls) == sorted(rb.KINDS) and len(store.tables[rb.TABLE_MANIFEST]) == 1


@pytest.mark.parametrize("counter", [
    {"apiRequests": 0, "apiRequestsDate": "2099-12-31"},
    {"apiRequestsDate": "2026-12-18"},
    {"apiRequests": -1, "apiRequestsDate": "2026-12-18"}
], ids=["future-counter", "absent-usage", "negative-usage"])
def test_invalid_quota_metadata_blocks_bulk_http(monkeypatch, counter):
    monkeypatch.setenv("TFB_RESEARCH_BULK", "on")
    monkeypatch.setenv("TFB_RESEARCH_BULK_SHARE", "0.10")
    monkeypatch.setenv("EODHD_API_KEY", "TEST_ONLY")
    monkeypatch.setattr(rb.asd, "eodhd_get", lambda *a, **k: dict(counter, dailyRateLimit=100000))
    calls = []
    def block_request(self, kind, day):
        calls.append(kind)
        return {"status": "failed", "http": None, "body": b"", "tries": 1}
    monkeypatch.setattr(rb.LiveSource, "bulk", block_request)
    rb.main(["--first", DAY], store=FakeStore(), now_fn=lambda: NOW)
    assert not calls


def test_4000_prices_misrouted_as_splits_do_not_mean_a_zero_split_day():
    store = FakeStore()
    src = FakeSource({"splits": eod_rows(DAY, n=4000), "dividends": [D]}, n=4000)
    try:
        rb.run(store, src, write=True, now_fn=lambda: NOW, first=DAY)
    except rb.Stop:
        pass
    assert not store.tables[rb.TABLE_MANIFEST]


def test_bad_date_refusal_retains_the_count():
    got = rb.collect(FakeSource({"eod": eod_rows(DAY, 4)+eod_rows("2026-12-16", 1)}),
                     DAY, lambda: NOW, "run", "commit", min_rows=3)
    row, = [r for r in got["bodies"] if r["kind"] == "eod"]
    assert (row["status"], row["rows_in"], row["other_dates"]) == ("date_mismatch", 5, 1)


def test_unreadable_bytes_are_recoverable_in_private_receipt():
    import base64
    data = b"\xff\xfe\x01"
    got = rb.collect(FakeSource({"splits": data}), DAY, lambda: NOW, "run", "commit", min_rows=3)
    rec, = [r for r in got["bodies"] if r["kind"] == "splits"]
    assert rec["status"] != "accepted" and rec["answer_sha256"] == rb.sha(data)
    # Adapt this decoder to the chosen lossless private encoding/object store.
    saved = base64.b64decode(rec["body_b64"]) if rec.get("body_b64") else (rec.get("body") or "").encode()
    assert saved == data


# Only the fake archive's copy changes, never the intended values. The PR's
# FakeStore.readback deliberately mirrors LiveStore's COUNT and hash-column logic.
@pytest.mark.parametrize("change", ["body", "bar", "split", "event-fetch-id"])
def test_equal_counts_do_not_prove_child_contents(change):
    class Damaged(FakeStore):
        def append(self, table, rows):
            n = super().append(table, rows)
            saved = self.tables[table]
            if table == rb.TABLE_BODIES and change == "body":
                saved[0]["body"] = saved[0]["body"].replace("ZQ000", "ZQ999")
            if table == rb.TABLE_BARS and change == "bar":
                saved[0]["close"] += 0.25
            if table == rb.TABLE_EVENTS and change == "split":
                saved[0]["split_new"] = 7.0
            if table == rb.TABLE_EVENTS and change == "event-fetch-id":
                saved[0]["fetch_id"], saved[1]["fetch_id"] = saved[1]["fetch_id"], saved[0]["fetch_id"]
            return n
    store = Damaged()
    try:
        go(store=store, source=FakeSource({"splits": [S], "dividends": [D]}), first=DAY)
    except (rb.Stop, RuntimeError):
        pass
    assert not store.tables[rb.TABLE_MANIFEST]


@pytest.mark.parametrize("problem", ["dropped", "duplicate", "changed"])
def test_commit_must_itself_read_back_exactly_once(problem):
    class Lost(FakeStore):
        def append(self, table, rows):
            if table == rb.TABLE_MANIFEST:
                if problem == "dropped":
                    return 0
                n = super().append(table, rows)
                if problem == "duplicate":
                    super().append(table, rows)
                else:
                    self.tables[table][0]["eod_fetch_id"] = "wrong"
                return n
            return super().append(table, rows)
    try:
        rc, store, _ = go(store=Lost(), first=DAY)
    except (rb.Stop, RuntimeError):
        return
    if rc == 0:
        # An implementation that repairs safely must prove the repaired marker.
        markers = store.tables[rb.TABLE_MANIFEST]
        assert len(markers) == 1 and markers[0]["eod_fetch_id"] != "wrong"


@pytest.mark.parametrize("field", ["manifest_sha256", "eod_fetch_id", "bar"])
def test_bad_completed_session_never_an_unverified_no_op(field):
    _, store, _ = go(first=DAY)
    if field == "bar":
        store.tables[rb.TABLE_BARS][0]["close"] += 1
    else:
        store.tables[rb.TABLE_MANIFEST][0][field] = "0" * 64
    src = FakeSource()
    try:
        rc, _, _ = go(first=DAY, source=src, store=store)
    except (rb.Stop, RuntimeError):
        rc = 1
    assert rc != 0 and not src.calls and len(store.tables[rb.TABLE_MANIFEST]) == 1


# Real LiveStore query path with a transport double, no network.
@pytest.mark.parametrize("mode", ["pending", "page"])
def test_manifest_lookup_must_finish_or_stop(mode):
    def page(day):
        return {"jobReference": {"jobId": "job1"}, "jobComplete": True,
                "schema": {"fields": [{"name": "s"}, {"name": "n"}]},
                "totalRows": "2" if mode == "page" else "1",
                "rows": [{"f": [{"v": day}, {"v": "1"}]}]}
    class Resp:
        status_code = 200
        def __init__(self, obj):
            self.obj = obj
        def json(self):
            return self.obj
    class Session:
        def post(self, *args, **kwargs):
            if mode == "pending":
                return Resp({"jobReference": {"jobId": "job1"}, "jobComplete": False})
            return Resp(dict(page("2026-12-16"), pageToken="second"))
        def get(self, *args, **kwargs):
            return Resp(page(DAY))
    store = rb.LiveStore(Session(), "p", "d", "US", "test")
    try:
        found = store.manifests("2026-12-16")
    except (rb.Stop, RuntimeError):
        return
    assert found.get(DAY) == 1


def test_dry_refusal_is_visible_to_workflow():
    rc, store, _ = go(first=DAY, source=FakeSource({"eod": b"not-json"}), write=False)
    assert not store.appends and rc != 0


def test_mixed_batch_status_cannot_conceal_rejection():
    rc, store, _ = go(first="2026-12-16", source=FakeSource({("eod", DAY): b"not-json"}))
    assert [r["session"] for r in store.tables[rb.TABLE_MANIFEST]] == ["2026-12-16"]
    assert rc != 0


def test_permanently_bad_backlog_must_not_starve_current_session():
    store = FakeStore()
    bad = ["2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04", "2026-12-07"]
    src = FakeSource({("eod", d): b"not-json" for d in bad})
    for _ in range(3):
        go(first=bad[0], store=store, source=src, max_sessions=5)
    assert ("eod", DAY) in src.calls


def test_committed_but_response_lost_is_not_reapplied():
    class LostReply(FakeStore):
        def append(self, table, rows):
            count = super().append(table, rows)
            if table == rb.TABLE_MANIFEST:
                raise TimeoutError("manifest committed, reply lost")
            return count
    store = LostReply()
    try:
        go(store=store, first=DAY)
    except (TimeoutError, rb.Stop, RuntimeError):
        pass
    rc, _, src = go(store=store, first=DAY)
    assert rc == 0 and not src.calls and len(store.tables[rb.TABLE_MANIFEST]) == 1


def test_late_manifest_commit_cannot_create_two_first_publications():
    class InFlight(FakeStore):
        pending = None
        first = True
        def append(self, table, rows):
            if table == rb.TABLE_MANIFEST:
                if self.first:
                    self.first = False
                    self.pending = rows
                    raise TimeoutError("job accepted, completion still unknown")
                # The original job finishes between the retry's last lookup and append.
                # An idempotent store must have reconciled the pending job by now.
                if self.pending:
                    super().append(table, self.pending)
                    self.pending = None
            return super().append(table, rows)
    store = InFlight()
    for _ in range(2):
        try:
            go(store=store, first=DAY)
        except (TimeoutError, rb.Stop, RuntimeError):
            pass
    assert len(store.tables[rb.TABLE_MANIFEST]) <= 1


def test_403_cannot_establish_an_absent_manifest_table():
    class Session:
        def get(self, *args, **kwargs):
            return type("Denied", (), {"status_code": 403, "text": "denied"})()
    store = rb.LiveStore(Session(), "p", "d", "US", "test")
    src = FakeSource()
    try:
        go(first=DAY, store=store, source=src, write=False)
    except (RuntimeError, rb.Stop):
        pass
    assert not src.calls
