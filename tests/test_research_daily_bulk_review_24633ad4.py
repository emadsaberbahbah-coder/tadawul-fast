"""PR #1292, 24633ad4. Synthetic checks for session cutoff evidence and input validation.

Place beside test_research_daily_bulk.py and run
python -m pytest -q tests/test_research_daily_bulk_review_24633ad4.py

Use the same full receipt read-back in FakeStore and LiveStore when extending
the store interface. A missing receipt can be recovered after verification.
A contradictory receipt must instead stop the run without a second write.
"""
import datetime as dt
import http.client
import io
import socket
import sys
import urllib.error
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_research_daily_bulk import FakeSource, FakeStore, NOW, body, eod_rows, go, rb  # noqa: E402

DAY = "2026-12-17"


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("This suite needs no external service")
    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(socket.socket, "connect", forbidden)
    monkeypatch.setenv("TFB_RESEARCH_BULK", "on")
    monkeypatch.setenv("TFB_RESEARCH_BULK_SHARE", "0.10")
    monkeypatch.setenv("EODHD_API_KEY", "TEST_ONLY")


def stopped(**kwargs):
    try:
        rc, _, _ = go(**kwargs)
    except RuntimeError:
        return True
    return rc != 0


# R12. A set-membership test against the manifest hash is insufficient.
@pytest.mark.parametrize("change", ["backdated", "duplicate", "conflicting"])
def test_new_commit_is_read_back_in_full_exactly_once(change):
    class BadCommit(FakeStore):
        def append(self, table, rows):
            n = super().append(table, rows)
            if table == rb.TABLE_COMMITS:
                seen, = self.tables[table]
                if change == "backdated":
                    seen["committed_at"] = "2000-01-01T00:00:00.000000Z"
                elif change == "duplicate":
                    self.tables[table].append(dict(seen))
                else:
                    self.tables[table].append(dict(seen, manifest_sha256="f" * 64))
            return n

    store = BadCommit()
    assert stopped(store=store, first=DAY), store.tables[rb.TABLE_COMMITS]


def test_plausible_earlier_timestamp_cannot_move_an_existing_bundle_across_cutoff():
    # The manifest is actually seen at 06:51. A corrupted time of 06:42
    # would qualify it for a 06:45 cutoff even though it still follows made_at.
    clock = [NOW]

    class SlowManifest(FakeStore):
        def append(self, table, rows):
            if table == rb.TABLE_MANIFEST:
                clock[0] += dt.timedelta(minutes=10)
            return super().append(table, rows)

    store = SlowManifest()
    assert rb.run(store, FakeSource(), first=DAY, write=True, min_rows=3,
                  now_fn=lambda: clock[0]) == 0
    m, = store.tables[rb.TABLE_MANIFEST]
    c, = store.tables[rb.TABLE_COMMITS]
    adjusted = rb.stamp(NOW + dt.timedelta(minutes=1))
    assert m["made_at"] < adjusted < rb.stamp(NOW + dt.timedelta(minutes=4)) <= c["committed_at"]
    c["committed_at"] = adjusted
    src = FakeSource()
    assert stopped(first=DAY, store=store, source=src, now=clock[0])
    assert not src.calls and len(store.tables[rb.TABLE_COMMITS]) == 1


@pytest.mark.parametrize("damage", [False, True], ids=["intact", "changed-close"])
def test_old_manifest_awaiting_first_receipt_is_fully_verified(damage):
    first = "2026-12-10"  # 6 sessions through Dec 17, outside VERIFY_RECENT = 5

    class CrashBeforeCommit(FakeStore):
        crash = True

        def append(self, table, rows):
            if table == rb.TABLE_COMMITS and rows[0]["session"] == first and self.crash:
                self.crash = False
                raise TimeoutError("interrupted before first receipt")
            return super().append(table, rows)

    store = CrashBeforeCommit()
    with pytest.raises(TimeoutError):
        go(store=store, first=first, max_sessions=6)
    # A manual job with a later --first finishes the other dates.
    assert go(store=store, first="2026-12-11", max_sessions=6)[0] == 0
    assert len(store.tables[rb.TABLE_MANIFEST]) == 6
    assert not any(r["session"] == first for r in store.tables[rb.TABLE_COMMITS])
    if damage:
        next(b for b in store.tables[rb.TABLE_BARS] if b["session"] == first)["close"] += 0.5
    src = FakeSource()
    blocked = stopped(store=store, source=src, first=first, max_sessions=6)
    assert not src.calls
    certs = [r for r in store.tables[rb.TABLE_COMMITS] if r["session"] == first]
    if damage:
        assert not certs, "A changed older close was certified without revalidation"
        assert blocked
    else:
        assert not blocked and len(certs) == 1


def test_committed_retry_keeps_the_original_receipt_and_time():
    rc, store, _ = go(first=DAY, run_id="one")
    assert rc == 0
    before, = [dict(c) for c in store.tables[rb.TABLE_COMMITS]]
    rc, _, src = go(first=DAY, store=store, run_id="two", now=NOW + dt.timedelta(hours=1))
    assert rc == 0 and not src.calls and store.tables[rb.TABLE_COMMITS] == [before]


# R8. Validate the whole value before deciding the usage is from a prior day.
@pytest.mark.parametrize("date,allowed", [
    ("2026-12-18", False), ("2026-12-17-garbage", False)
])
def test_invalid_counter_date_cannot_reset_usage(monkeypatch, date, allowed):
    user = dict(apiRequests=99990, dailyRateLimit=100000, apiRequestsDate=date)
    monkeypatch.setattr(rb.asd, "eodhd_get", lambda *a, **k: user)
    ok, why = rb.budget_check("TEST_ONLY", 400, 0.1, "2026-12-18")
    assert ok is allowed, why


# R9. Real urllib error responses and interrupted reads do not follow the
# normal response path. Keep the available bytes privately, never log them.
def test_urllib_http_error_does_not_lose_available_response_bytes():
    payload = b'{"error":"entitlement denied"}'

    def opener(req, timeout):
        raise urllib.error.HTTPError(req.full_url, 403, "Forbidden", {}, io.BytesIO(payload))

    src = rb.LiveSource("TEST_ONLY", opener=opener, attempts=1, sleep=lambda _: None)
    rc, store, _ = go(first=DAY, source=src, budget=lambda *a: (True, "offline"))
    assert rc and not store.tables[rb.TABLE_MANIFEST]
    rec = store.tables[rb.TABLE_BODIES][0]
    assert rec["http"] == 403
    assert rb.body_bytes(rec) == payload and rec["answer_sha256"] == rb.sha(payload)


def test_announced_length_truncation_keeps_partial_bytes():
    class Reply(io.BytesIO):
        status = 200
        headers = {"Content-Length": "3"}

        def read(self):
            raise http.client.IncompleteRead(b"[]", 1)

    src = rb.LiveSource("TEST_ONLY", opener=lambda *a: Reply(), attempts=1, sleep=lambda _: None)
    reply = src.bulk("splits", DAY)
    assert (reply["status"], reply["http"], reply["body"]) == ("partial", 200, b"[]")


# R10. parse_constant is not called for numeric exponents.
def test_nonfinite_exponent_is_not_a_missing_open():
    raw = body(eod_rows(DAY)).replace(b'"open": 10.0', b'"open": 1e309', 1)
    assert b"1e309" in raw
    rc, store, _ = go(first=DAY, source=FakeSource({"eod": raw}))
    assert rc != 0 and not store.tables[rb.TABLE_MANIFEST]
