"""Offline review #1292 (2325d260). Place beside test_research_daily_bulk.py.
Run python -m pytest -q tests/test_research_daily_bulk_review_2325d260.py.
All credentials, domains, messages and prices are synthetic.
"""
import datetime as dt
import http.client
import io
import json
import socket
import sys
import urllib.error
import urllib.parse
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_research_daily_bulk import rb, body, go, eod_rows, FakeStore, FakeSource, NOW  # noqa: E402

DAY = "2026-12-17"
TOKEN = "Dummy123+/Fake=Only"
ENC = urllib.parse.quote_plus(TOKEN)


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def denied(*a, **kw):
        pytest.fail("Unexpected network request")
    monkeypatch.setattr(socket, "create_connection", denied)
    monkeypatch.setattr(socket.socket, "connect", denied)
    monkeypatch.setenv("EODHD_API_KEY", TOKEN)
    monkeypatch.setenv("TFB_RESEARCH_BULK", "on")


class Reply(io.BytesIO):
    status = 200


def one_day(opener, attempts=1):
    src = rb.LiveSource(TOKEN, opener=opener, attempts=attempts, sleep=lambda _: None)
    return go(first=DAY, source=src, budget=lambda *a: (True, "synthetic allowance"))


@pytest.mark.parametrize("mode", ["403-url", "403-plain", "200-error", "200-data", "binary"])
def test_credential_echo_never_reaches_storage_or_output(mode, capsys):
    def opener(req, timeout):
        kind = urllib.parse.parse_qs(urllib.parse.urlsplit(req.full_url).query).get("type", ["eod"])[0]
        if kind != "eod":
            return Reply(b"[]")
        if mode == "200-error":
            return Reply(body({"error": "Rejected " + req.full_url}))
        if mode == "200-data":
            return Reply(body(eod_rows(DAY, meta={"trace": TOKEN})))
        data = ("Forbidden " + (TOKEN if mode == "403-plain" else req.full_url)).encode()
        if mode == "binary":
            data = b"\xff" + data
        raise urllib.error.HTTPError(req.full_url, 403, "Denied", {}, io.BytesIO(data))

    rc, store, _ = one_day(opener)
    assert rc != 0 and not store.tables[rb.TABLE_MANIFEST] and not store.tables[rb.TABLE_COMMITS]
    receipts = [r for r in store.tables[rb.TABLE_BODIES] if r["kind"] == "eod"]
    assert receipts and receipts[0]["status"] != "accepted"
    captured = capsys.readouterr()
    stored = (json.dumps(store.tables) + captured.out + captured.err).encode()
    for rec in receipts:
        stored += rb.body_bytes(rec) or b""
    for value in (TOKEN, ENC):
        assert value.encode() not in stored, "Synthetic key reached receipt or output"


def test_invalid_counter_metadata_cannot_reach_log(monkeypatch, capsys):
    def malformed(*a, **kw):
        return dict(apiRequests=0, dailyRateLimit=100000,
                    apiRequestsDate="bad-counter-echo ?api_token=" + TOKEN)
    monkeypatch.setattr(rb.asd, "eodhd_get", malformed)
    def guard(units, share, date):
        return rb.budget_check(TOKEN, units, share, date)
    _, store, src = go(first=DAY, budget=guard, write=False)
    assert not src.calls and not store.appends
    log = capsys.readouterr().err
    assert TOKEN not in log and "bad-counter-echo" not in log


def test_interrupted_error_response_preserves_partial_evidence():
    partial = b'{"error":"unavailable"'
    class Short(io.BytesIO):
        def read(self, *a, **kw):
            raise http.client.IncompleteRead(partial, 1)
    def opener(req, timeout):
        raise urllib.error.HTTPError(req.full_url, 403, "Denied", {}, Short())
    rc, store, _ = one_day(opener)
    assert rc != 0 and not store.tables[rb.TABLE_MANIFEST]
    rec = store.tables[rb.TABLE_BODIES][0]
    assert rec["http"] == 403 and rb.body_bytes(rec) == partial
    assert rec["answer_sha256"] == rb.sha(partial)


def test_retry_timeout_does_not_detach_bytes_from_http_status():
    sent = []
    def opener(req, timeout):
        sent.append(1)
        if len(sent) == 1:
            raise urllib.error.HTTPError(req.full_url, 503, "Busy", {}, io.BytesIO(b"busy"))
        raise TimeoutError("synthetic timeout")
    rc, store, _ = one_day(opener, attempts=2)
    assert rc != 0 and not store.tables[rb.TABLE_MANIFEST]
    saved = [r for r in store.tables[rb.TABLE_BODIES] if rb.body_bytes(r) == b"busy"]
    assert len(saved) == 1 and saved[0]["http"] == 503


def test_ordinary_refusal_stays_private_and_replayable(capsys):
    data = b'{"error":"synthetic private refusal"}'
    def opener(req, timeout):
        raise urllib.error.HTTPError(req.full_url, 403, "Denied", {}, io.BytesIO(data))
    rc, store, _ = one_day(opener)
    assert rc != 0 and not store.tables[rb.TABLE_MANIFEST]
    assert all(rb.body_bytes(r) == data for r in store.tables[rb.TABLE_BODIES])
    assert "synthetic private refusal" not in capsys.readouterr().err


def test_clean_retry_is_still_published_once():
    calls = []
    def opener(req, timeout):
        calls.append(1)
        if len(calls) == 1:
            raise urllib.error.HTTPError(req.full_url, 503, "Busy", {}, io.BytesIO(b"busy"))
        return Reply(b"[]" if "type=" in req.full_url else body(eod_rows(DAY)))
    rc, store, _ = one_day(opener, attempts=2)
    assert rc == 0 and len(calls) == 4
    m, = store.tables[rb.TABLE_MANIFEST]
    rb.verify_session(store, m)
    assert sum(r["tries"] for r in store.tables[rb.TABLE_BODIES]) == len(calls)
    assert len(store.tables[rb.TABLE_COMMITS]) == 1
    assert go(first=DAY, store=store, write=False)[0] == 0


@pytest.mark.parametrize("field", ["run_id", "committed_at", "manifest_sha256", "script_version", "session"])
@pytest.mark.parametrize("write", [False, True])
def test_commit_damage_blocks_both_modes(field, write):
    store = FakeStore()
    assert go(store=store, first=DAY)[0] == 0
    rec, = store.tables[rb.TABLE_COMMITS]
    rec[field] = {"committed_at": "2026-12-19T06:42:00Z", "session": "2026-12-18"}.get(field, "changed")
    src = FakeSource()
    with pytest.raises(rb.Stop):
        go(first=DAY, store=store, source=src, write=write)
    assert not src.calls


def test_rehashed_wrong_day_is_not_ok():
    store = FakeStore()
    assert go(store=store, first=DAY)[0] == 0
    rec, = store.tables[rb.TABLE_COMMITS]
    rec["committed_at"] = "2026-12-16T00:00:00Z"
    rec["commit_sha256"] = rb.commit_digest(rec)
    with pytest.raises(rb.Stop):
        go(store=store, first=DAY)


def test_lost_after_commit():
    class Lost(FakeStore):
        def append(self, table, rows):
            count = super().append(table, rows)
            if table == rb.TABLE_COMMITS:
                raise TimeoutError()
            return count

    store = Lost()
    with pytest.raises(TimeoutError):
        go(store=store, first=DAY, run_id="one")
    rc, _, src = go(first=DAY, store=store, run_id="two", now=NOW + dt.timedelta(minutes=42))
    assert not src.calls and rc == 0
    rec, = store.tables[rb.TABLE_COMMITS]
    assert rec["run_id"] == "one"
