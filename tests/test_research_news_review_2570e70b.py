"""PR #1306 second review, 2570e70ba243168f3e26139b39d8b615fcb4af8e.

Place next to test_research_news.py and test_research_news_review_0ea24402.py.
Run with pytest. Synthetic responses, fake time and in-memory archive only.

The earlier Archive executes select queries using SQLite and simulates the
BigQuery REST readback. The alias check separately inspects emitted GoogleSQL.
If the storage API changes, adapt only the fake storage interface as needed.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import io
import json
import re
import sqlite3
import sys
from pathlib import Path
from urllib.error import HTTPError

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_research_news as tv  # noqa: E402
import test_research_news_review_0ea24402 as rv  # noqa: E402

rn = tv.rn
A, B = rv.A, rv.B


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def forbidden(*a, **k):
        pytest.fail("unexpected live access")

    monkeypatch.setattr(rn.ams, "make_session", forbidden)
    monkeypatch.setattr(rn.ams, "_default_opener", forbidden)
    monkeypatch.setenv("TFB_RESEARCH_NEWS", "on")
    # Allow a simple TO_HEX(SHA256(report)) guard in the actual lookup SQL.
    connect = sqlite3.connect

    def memory(*args, **kwargs):
        db = connect(*args, **kwargs)
        db.create_function("SHA256", 1, lambda s: hashlib.sha256(s.encode()).digest() if s is not None else None)
        db.create_function("TO_HEX", 1, lambda b: b.hex() if b is not None else None)
        return db

    monkeypatch.setattr(sqlite3, "connect", memory)


class Clock:
    def __init__(self, now=tv.NOW):
        self.now = now

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        assert seconds >= 0
        self.now += dt.timedelta(seconds=seconds)


def sweep(mp, w, *, write=True, clock=None):
    clock = clock or Clock()
    w.install(mp)
    return rn.run(object(), "p", "d", "US", tv.KEY, rn.check_conventions(),
                  opener=w.opener, user_fn=lambda: w.user, sleep=clock.sleep,
                  now_fn=clock, write=write, workers=1)


def collect(symbol, opener, clock, meter, throttle):
    return rn.collect_name(symbol, tv.KEY, rv.START, rv.DAY, opener, clock.sleep,
                           clock, meter, throttle=throttle)


# 1. The first actual budget SELECT must parse in GoogleSQL.
def test_ledger_readback_does_not_emit_bare_reserved_at_alias():
    sql = rn.sql_readback("p", "d", rn.TABLE_BUDGET, "rn2-20261219T213700Z-aabbccdd")
    # x.at is allowed as a path. AS at is an unquoted reserved identifier.
    assert rn.TABLE_BUDGET in sql and "news_run" in sql
    assert not re.search(r"\bAS\s+AT\b", sql, re.I), sql


# 2. A provider header must never bypass the credential and metadata checks.
@pytest.mark.parametrize("kind", ["200", "429", "HTTPError"])
def test_header_echo_cannot_enter_a_fetch_row(monkeypatch, kind):
    w = rv.one(tv.item(1))
    clean = w.opener
    received = []
    echoed = "api_token=" + tv.KEY

    def opener(req, timeout):
        received.append(True)
        if len(received) > 1:
            return clean(req, timeout)
        if kind == "200":
            response = clean(req, timeout)
            response.headers["Retry-After"] = echoed
            return response
        headers = {"Content-Length": "4", "Retry-After": echoed}
        if kind == "HTTPError":
            raise HTTPError(req.full_url, 429, "rate limited", headers, io.BytesIO(b"busy"))
        return tv.Resp(429, b"busy", headers)

    w.opener = opener
    sweep(monkeypatch, w)
    assert received and rv.rows(w, rn.TABLE_FETCHES)
    persisted = json.dumps(w.loads)
    assert not any(v in persisted for v in (tv.KEY, "api_token=")), "unsafe header text was retained"


# 3. Re-check the charge day after the wait. Apply a cooldown across names.
@pytest.mark.parametrize("crosses", [False, True], ids=["same-day", "midnight"])
def test_minute_queue_rechecks_day_before_spending(crosses):
    now = tv.NOW.replace(hour=23, minute=59, second=58) if crosses else tv.NOW
    clock = Clock(now)
    throttle = rn.Throttle(clock, clock.sleep, per_minute=1)
    meter = rn.Extra(0, first=10, day=rv.DAY, now_fn=clock)
    sent = []

    def opener(req, timeout):
        sent.append(clock())
        return tv.Resp(200, b"[]")

    first = collect(A, opener, clock, meter, throttle)
    assert first["status"] == "none_found" and sent == [now]
    second = collect(B, opener, clock, meter, throttle)
    if crosses:
        assert sent == [now], "a request escaped on yesterday's reservation"
        assert meter.spent == 5 and not second["attempts"]
        assert second["status"] == "budget_skipped"
    else:
        assert len(sent) == 2 and (sent[1] - sent[0]).total_seconds() >= 60
        assert meter.spent == 10 and second["status"] == "none_found"


@pytest.mark.parametrize("delay", [37, 3600])
def test_retry_after_is_shared_even_if_this_name_will_not_retry(delay):
    clock = Clock()
    throttle = rn.Throttle(clock, clock.sleep)
    meter = rn.Extra(20, first=10, day=rv.DAY, now_fn=clock)
    sent = []

    def opener(req, timeout):
        sent.append(clock())
        if len(sent) == 1:
            return tv.Resp(429, b"busy", {"Retry-After": str(delay), "Content-Length": "4"})
        return tv.Resp(200, b"[]")

    try:
        collect(A, opener, clock, meter, throttle)
        collect(B, opener, clock, meter, throttle)
    except rn.Stop as exc:
        assert re.search("limit|cooldown|retry|throttl|429", str(exc), re.I)
    assert sent
    assert all((t - sent[0]).total_seconds() >= delay for t in sent[1:])
    if delay == 37:
        assert len(sent) == 3


# An external invocation can complete after a balance read, before this
# invocation appends its reservation. Simulate that ordering without threads.
def test_interleaved_dry_run_cannot_spend_the_same_remaining_budget(monkeypatch):
    w = rv.Archive(symbols=(A, B), user=rv.budget())
    original = w.query
    overlap = []

    def interleave(sql):
        answer = original(sql)
        if not overlap and "SUM(x.calls)" in sql:
            overlap.append(True)
            sweep(monkeypatch, w, write=False)
            assert rv.calls(w) == 2
        return answer

    w.query = interleave
    try:
        sweep(monkeypatch, w)
    except rn.Stop as exc:
        assert re.search("budget|quota|reserv|allowance|ceiling|concurrent|overlap|spent", str(exc), re.I)
    assert overlap, "adapt the storage hook to the new reservation API"
    assert rv.calls(w) * 5 <= 10, "two reservations spent one daily allocation twice"


def test_verified_zero_headroom_still_accounts_for_all_names(monkeypatch):
    # First scheduled write, valid account counter, no previous evidence today.
    w = rv.Archive(symbols=(A, B), user=rv.budget(used=90))
    sweep(monkeypatch, w)
    assert rv.calls(w) == 0
    assert sum(row["calls"] for row in rv.rows(w, rn.TABLE_BUDGET)) == 0
    coverage = rv.rows(w, rn.TABLE_COVERAGE)
    assert sorted((c["symbol"], c["status"]) for c in coverage) == [(A, "budget_skipped"), (B, "budget_skipped")]
    assert rv.card(w)["collection_coverage"] == 0
    assert rv.card(w)["news_availability"] is None


# 4. A manifest that fails its own verification must not suppress the retry.
def test_manifest_rejected_on_readback_is_not_proof_of_prior_commit(monkeypatch):
    w = rv.one(tv.item(1))
    load = w.load

    def damage_manifest(*a, **kw):
        n = load(*a, **kw)
        if rv.rows(w, rn.TABLE_RUNS):
            rv.rows(w, rn.TABLE_RUNS)[-1]["report_sha256"] = "0" * 64
        return n

    w.load = damage_manifest
    with pytest.raises(rn.Stop):
        sweep(monkeypatch, w)
    bad = rv.rows(w, rn.TABLE_RUNS)
    assert len(bad) == 1 and bad[0]["report_sha256"] != rn.rc.sha_text(bad[0]["report"])
    w.load = load
    try:
        sweep(monkeypatch, w, clock=Clock(tv.NOW + dt.timedelta(minutes=1)))
    except rn.Stop as exc:
        assert re.search("invalid|manifest|run row|recover|hash|digest|unverified|corrupt|report|proof", str(exc), re.I)
        assert len(rv.rows(w, rn.TABLE_RUNS)) == 1
        return
    runs = rv.rows(w, rn.TABLE_RUNS)
    assert len(runs) == 2 and runs[-1]["report_sha256"] == rn.rc.sha_text(runs[-1]["report"])
    counts = [sum(r["news_run"] == runs[-1]["news_run"] for r in rv.rows(w, t))
              for t in (rn.TABLE_ITEMS, rn.TABLE_MATCHES, rn.TABLE_CLUSTERS)]
    assert counts == [1, 1, 1], "the retry trusted an explicitly rejected manifest"


def test_genuine_repeat_preserves_one_committed_revision(monkeypatch):
    w = rv.one(tv.item(1))
    sweep(monkeypatch, w)
    sweep(monkeypatch, w, clock=Clock(tv.NOW + dt.timedelta(minutes=1)))
    assert len(rv.rows(w, rn.TABLE_RUNS)) == 2
    assert len(rv.rows(w, rn.TABLE_ITEMS)) == 1
    assert rv.card(w)["statuses"]["found"] == 1 and rv.card(w)["new_revisions"] == 0


# 5. Malformed input must stay local to the entry or page.
@pytest.mark.parametrize("field,value", [
    ("date", "2026-12-19T11:10:09+00:99"),
    ("date", "0001-01-01T00:00:00+01:00"),
    ("title", "Broken \ud800 title"),
], ids=["impossible-offset", "utc-underflow", "unpaired-surrogate"])
def test_invalid_entry_does_not_abort_or_contaminate_other_names(monkeypatch, field, value):
    broken = dict(tv.item(1), **{field: value})
    w = rv.Archive({A: [[broken]], B: [[tv.item(2, syms=(B,))]]}, symbols=(A, B))
    sweep(monkeypatch, w)
    assert {c["symbol"]: c["status"] for c in rv.rows(w, rn.TABLE_COVERAGE)} == {A: "failed", B: "found"}
    assert [it["title"] for it in rv.rows(w, rn.TABLE_ITEMS)] == ["Headline 2"]
    assert rv.card(w)["collection_coverage"] == 0.5


def test_oversized_page_does_not_certify_coverage():
    w = rv.one(*(tv.item(i) for i in range(rn.PAGE + 1)))
    r = tv.collect(w, A)
    assert r["status"] in {"failed", "partial"} and r["reason"]


def test_all_rejected_on_first_full_page_is_failed():
    r = tv.collect(rv.one(*([{}] * rn.PAGE)), A)
    assert r["status"] == "failed" and r["items"] == 0 and r["reason"]


# 6. N7 includes incomplete attempts even when the transport succeeded.
@pytest.mark.parametrize("page,expected,rate", [
    ([], "none_found", 0.0),
    ([tv.item(1)], "found", 0.0),
    ([{}], "failed", 1.0),
    ([tv.item(1), {}], "partial", 1.0),
], ids=["empty", "complete", "invalid", "incomplete"])
def test_failure_rate_includes_validation_failures(monkeypatch, page, expected, rate):
    w = rv.one(*page)
    sweep(monkeypatch, w)
    assert rv.rows(w, rn.TABLE_COVERAGE)[0]["status"] == expected
    assert rv.card(w)["failure_rate"] == rate
    if expected == "partial":
        assert len(rv.rows(w, rn.TABLE_ITEMS)) == 1


def test_replayed_page_is_an_incomplete_attempt(monkeypatch):
    page = rv.full_page()
    w = rv.Archive({A: [page, page]}, symbols=(A,))
    sweep(monkeypatch, w)
    assert rv.rows(w, rn.TABLE_COVERAGE)[0]["status"] == "partial"
    assert rv.card(w)["attempts"] == 2 and rv.card(w)["failure_rate"] == 0.5
