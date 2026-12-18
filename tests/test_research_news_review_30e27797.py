"""PR #1306, head 30e2779712caa72db4637db7ea98f29de4a94255.

Place beside test_research_news.py and the two preceding review modules.
Run with pytest. Everything is synthetic. Simulated provider time. No network or warehouse.
The archive adapter emulates the existing SQL and REST interfaces. If an
atomic reservation replaces SUM and append, adapt the interleaving hook to
that interface. The invariant is that both launchers share the same room.
"""

from __future__ import annotations

import datetime as dt
import email.utils
import json
import sys
import threading
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_research_news as tv  # noqa: E402
import test_research_news_review_0ea24402 as rv  # noqa: E402
import test_research_news_review_2570e70b as prev  # noqa: E402
from test_research_news_review_2570e70b import offline  # noqa: E402,F401

rn = tv.rn


# R4. The report can be intact while its enclosing manifest is invalid.
def retry_after_damage(mp, w):
    """Either fail closed for recovery or commit the complete returned revision."""
    before = len(rv.rows(w, rn.TABLE_RUNS))
    assert before == 1
    try:
        prev.sweep(mp, w, clock=prev.Clock(tv.NOW + dt.timedelta(minutes=1)))
    except rn.Stop as error:
        assert len(rv.rows(w, rn.TABLE_RUNS)) == before
        assert any(word in str(error).lower() for word in (
            "manifest", "invalid", "unverified", "proof", "integrity", "corrupt", "recover",
            "mismatch", "evidence", "digest", "hash", "run row", "does not match", "incomplete",
            "not valid", "not trusted", "not verified",
        )), "an unrelated stop must not pass an evidence-integrity test"
        return
    runs = rv.rows(w, rn.TABLE_RUNS)
    assert len(runs) == before + 1
    last = runs[-1]
    assert last["report_sha256"] == rn.rc.sha_text(last["report"])
    assert rv.card(w)["statuses"]["found"] == 1
    counts = [sum(row["news_run"] == last["news_run"] for row in rv.rows(w, table))
              for table in (rn.TABLE_ITEMS, rn.TABLE_MATCHES, rn.TABLE_CLUSTERS)]
    assert counts == [1, 1, 1], "an invalid origin suppressed the retry's evidence"


@pytest.mark.parametrize("field", [
    "report_sha256", "digests", "bound_sha256", "news_sha256", "sources_sha256",
])
def test_rejected_manifest_cannot_authorize_reuse(monkeypatch, field):
    w = rv.one(tv.item(1))
    original = w.load
    changed = []

    def damage(*args, **kwargs):
        result = original(*args, **kwargs)
        runs = rv.rows(w, rn.TABLE_RUNS)
        if runs and not changed:
            row = runs[-1]
            if field == "digests":
                # Keep valid JSON, the same tables and counts, and the real report.
                digests = json.loads(row[field])
                assert digests[rn.TABLE_MATCHES]["rows"] == 1
                digests[rn.TABLE_MATCHES]["sha256"] = "0" * 64
                row[field] = json.dumps(digests, sort_keys=True, separators=(",", ":"))
            else:
                row[field] = "0" * 64
            changed.append(field)
        return result

    w.load = damage
    with pytest.raises(rn.Stop):
        prev.sweep(monkeypatch, w)
    assert changed == [field]
    bad = rv.rows(w, rn.TABLE_RUNS)[0]
    assert (bad["report_sha256"] == rn.rc.sha_text(bad["report"])) == (field != "report_sha256")
    w.load = original
    retry_after_damage(monkeypatch, w)


@pytest.mark.parametrize("damage", ["missing-match", "changed-cluster"])
def test_intact_manifest_with_broken_evidence_is_not_reusable(monkeypatch, damage):
    w = rv.one(tv.item(1))
    prev.sweep(monkeypatch, w)
    original = rv.rows(w, rn.TABLE_RUNS)[0]
    assert original["report_sha256"] == rn.rc.sha_text(original["report"])
    table = rn.TABLE_MATCHES if damage == "missing-match" else rn.TABLE_CLUSTERS
    expected = json.loads(original["digests"])[table]
    assert expected["rows"] == len(rv.rows(w, table)) == 1
    if damage == "missing-match":
        w.loads[:] = [(t, rows) for t, rows in w.loads if t != table]
    else:
        rv.rows(w, table)[0]["cluster_id"] = "0" * 64
    assert expected["sha256"] != rn.rc.rows_digest(rv.rows(w, table), rn.FIELDS[table])
    retry_after_damage(monkeypatch, w)


def test_intact_origin_can_still_be_reused(monkeypatch):
    w = rv.one(tv.item(1))
    prev.sweep(monkeypatch, w)
    prev.sweep(monkeypatch, w, clock=prev.Clock(tv.NOW + dt.timedelta(minutes=1)))
    assert len(rv.rows(w, rn.TABLE_RUNS)) == 2
    assert rv.card(w)["new_revisions"] == 0 and rv.card(w)["statuses"]["found"] == 1
    for table in (rn.TABLE_ITEMS, rn.TABLE_MATCHES, rn.TABLE_CLUSTERS):
        assert len(rv.rows(w, table)) == 1


# R3. A lower provider-wide guard can bind before the news ceiling.
@pytest.mark.parametrize("timing", ["before-ledger-read", "after-ledger-read"])
def test_overlap_obeys_provider_guard_as_well_as_news_ceiling(monkeypatch, timing):
    # Account limit 1,000. News ceiling 100. Provider guard 900. Only 10 remain.
    w = rv.Archive(symbols=(rv.A, rv.B), user=rv.budget(used=890, limit=1000))
    original = w.query
    overlapped = []

    def interleave(sql):
        if overlapped or "SUM(x.calls)" not in sql:
            return original(sql)
        overlapped.append(True)
        if timing == "after-ledger-read":
            snapshot = original(sql)
        # Both runs sampled the same provider usage. The diagnostic finishes
        # before the outer reservation. The provider now reports the 10 calls.
        prev.sweep(monkeypatch, w, write=False)
        assert rv.calls(w) == 2
        w.user = rv.budget(used=900, limit=1000)
        return snapshot if timing == "after-ledger-read" else original(sql)

    w.query = interleave
    try:
        prev.sweep(monkeypatch, w)
    except rn.Stop as error:
        assert any(k in str(error).lower() for k in (
            "provider", "budget", "guard", "ceiling", "reservation", "reserved", "concurrent", "headroom",
        ))
    assert overlapped, "adapt the interleaving hook if the reservation API changes"
    assert 890 + rv.calls(w) * 5 <= 900, "two sweeps used the same 10 calls of account headroom"
    assert sum(r["calls"] for r in rv.rows(w, rn.TABLE_BUDGET)) == 10


def test_serial_sweeps_with_real_headroom_keep_working(monkeypatch):
    w = rv.Archive(symbols=(rv.A, rv.B), user=rv.budget(used=880, limit=1000))
    prev.sweep(monkeypatch, w, write=False)
    w.user = rv.budget(used=890, limit=1000)
    prev.sweep(monkeypatch, w)
    assert rv.calls(w) == 4
    assert sum(r["calls"] for r in rv.rows(w, rn.TABLE_BUDGET)) == 20


# R3. A storage bound cannot shorten a valid provider cooldown.
@pytest.mark.parametrize("header", ["120", "121", "86400", "86401", "0000121", "http-date"])
def test_cooldown_does_not_fall_back_to_a_shorter_delay(header):
    clock = prev.Clock()
    throttle = rn.Throttle(clock, clock.sleep)
    meter = rn.Extra(20, first=10, day=rv.DAY, now_fn=clock)
    if header == "http-date":
        header = email.utils.format_datetime(clock() + dt.timedelta(days=2), usegmt=True)
        seconds = 172800
    else:
        seconds = int(header)
    sent = []

    def opener(req, timeout):
        sent.append(clock())
        if len(sent) == 1:
            return tv.Resp(429, b"busy", {"Content-Length": "4", "Retry-After": header})
        return tv.Resp(200, b"[]")

    first = prev.collect(rv.A, opener, clock, meter, throttle)
    second = prev.collect(rv.B, opener, clock, meter, throttle)
    assert sent and first["attempts"][0]["http"] == 429
    assert "retry_after" not in first["attempts"][0], "do not retain the raw header"
    if seconds > 120:
        assert len(sent) == 1, "long delay did not suspend requests across names"
        assert meter.spent == 5 and not second["attempts"]
    else:
        assert len(sent) == 3 and (sent[1] - sent[0]).total_seconds() >= seconds


def test_worker_queued_for_a_minute_cannot_miss_a_suspension():
    # A request is in flight. Another worker reaches the minute cap and waits.
    # During that wait the first worker receives a long 429 and calls suspend().
    # Use real events only to synchronize, never to simulate the provider delay.
    clock = prev.Clock()
    start = threading.Event()
    finished = threading.Event()
    sent = []

    def suspend_from_other_worker():
        start.set()
        throttle.suspend()
        finished.set()

    worker = threading.Thread(target=suspend_from_other_worker, daemon=True)

    def queued_wait(seconds):
        if not start.is_set():
            worker.start()
            assert start.wait(timeout=5)
            # A lock held across sleep prevents the response worker from
            # registering the suspension. Bound the wait to avoid a deadlock.
            finished.wait(timeout=1)
        clock.sleep(seconds)

    def opener(req, timeout):
        sent.append(clock())
        return tv.Resp(200, b"[]")

    throttle = rn.Throttle(clock, queued_wait, per_minute=1)
    throttle.wait()  # the first worker was admitted
    meter = rn.Extra(0, first=5, day=rv.DAY, now_fn=clock)
    r = prev.collect(rv.B, opener, clock, meter, throttle)
    assert start.is_set() and finished.wait(timeout=5)
    worker.join(timeout=5)
    assert not sent and meter.spent == 0, "queued worker escaped the shared suspension"
    assert not r["attempts"]
