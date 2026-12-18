"""PR #1306 at 47b6fc8df5ecc5588b3b87d4b1f8d981e29eacb8.

Place alongside the previous research_news tests. All examples use the PR's
synthetic responses and the earlier in-memory archive. No service access.
"""

from __future__ import annotations

import datetime as dt
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_research_news as tv  # noqa: E402
import test_research_news_review_0ea24402 as rv  # noqa: E402
import test_research_news_review_2570e70b as prev  # noqa: E402
from test_research_news_review_2570e70b import offline  # noqa: E402,F401
from test_research_news_review_30e27797 import retry_after_damage  # noqa: E402

rn = tv.rn


def later():
    return prev.Clock(tv.NOW + dt.timedelta(minutes=1))


# R4. An unsuccessful read says nothing about the integrity of stored data.
@pytest.mark.parametrize("table", [rn.TABLE_RUNS, rn.TABLE_MATCHES, rn.TABLE_COVERAGE])
def test_query_outage_cannot_turn_a_good_revision_into_new_evidence(monkeypatch, table):
    w = rv.one(tv.item(1))
    prev.sweep(monkeypatch, w)
    run = rv.rows(w, rn.TABLE_RUNS)[0]["news_run"]
    initial = dict(rv.rows(w, rn.TABLE_ITEMS)[0])
    real_query = w.query
    target = rn.sql_readback("p", "d", table, run)
    failures = []

    def fail_once(sql):
        if sql == target and not failures:
            failures.append(table)
            raise RuntimeError("query: 503 synthetic archive outage")
        return real_query(sql)

    w.query = fail_once
    try:
        prev.sweep(monkeypatch, w, clock=later())
    except (rn.Stop, RuntimeError):
        # It is safe to abort this sweep before evidence publication.
        # The calls already made must stay charged.
        assert len(rv.rows(w, rn.TABLE_RUNS)) == 1
        assert all(row["news_run"] == run for t in rn.ORDER for row in rv.rows(w, t))
    else:
        # A successful retry of the read can still publish the receipt.
        assert len(rv.rows(w, rn.TABLE_RUNS)) == 2
        assert rv.card(w)["new_revisions"] == 0, "read failure caused duplicate publication"
    assert failures == [table], "the origin verification read was not exercised"
    assert rn.verify_origin(real_query, "p", "d", run)
    assert rv.rows(w, rn.TABLE_ITEMS) == [initial]
    assert sum(r["calls"] for r in rv.rows(w, rn.TABLE_BUDGET)) == rv.calls(w) * 5


def test_good_origin_is_reused_without_an_outage(monkeypatch):
    w = rv.one(tv.item(1))
    prev.sweep(monkeypatch, w)
    initial = dict(rv.rows(w, rn.TABLE_ITEMS)[0])
    prev.sweep(monkeypatch, w, clock=later())
    assert len(rv.rows(w, rn.TABLE_RUNS)) == 2
    assert rv.card(w)["new_revisions"] == 0 and rv.rows(w, rn.TABLE_ITEMS) == [initial]


def test_confirmed_damage_remains_distinct_from_an_outage(monkeypatch):
    w = rv.one(tv.item(1))
    prev.sweep(monkeypatch, w)
    rv.rows(w, rn.TABLE_MATCHES)[0]["symbol"] = rv.B
    retry_after_damage(monkeypatch, w)


# R4. A manifest that failed the original readback must not authorize reuse.
@pytest.mark.parametrize("field,change", [
    ("bound_names", 99),  # control for an already detected failure
    ("list_id", "rl-20261218T072551Z-d20c92bb"),
    ("collection_date", "2026-12-17"),
    ("started_at", "2026-12-18T01:10:11.000000Z"),
    ("budget", "{}"),
])
def test_other_manifest_fields_are_bound_too(monkeypatch, field, change):
    w = rv.one(tv.item(1))
    original = w.load
    damaged = []

    def damage_once(*args, **kwargs):
        n = original(*args, **kwargs)
        manifests = rv.rows(w, rn.TABLE_RUNS)
        if manifests and not damaged:
            assert manifests[0][field] != change
            manifests[0][field] = change
            damaged.append(field)
        return n

    w.load = damage_once
    with pytest.raises(rn.Stop):
        prev.sweep(monkeypatch, w)
    assert damaged == [field]
    man = rv.rows(w, rn.TABLE_RUNS)[0]
    assert rn.rc.sha_text(man["report"]) == man["report_sha256"]
    w.load = original
    retry_after_damage(monkeypatch, w)


# R3. A second counter can lower the news cap even when the 90% guard passes.
@pytest.mark.parametrize("write,new_limit", [(True, 1000), (True, 100), (False, 100)])
def test_reservation_obeys_the_fresh_daily_allowance(monkeypatch, write, new_limit):
    w = rv.Archive(symbols=(rv.A, rv.B, rv.C))
    w.install(monkeypatch)
    reads = []

    def user():
        limit = 1000 if not reads else new_limit
        reads.append(limit)
        return rv.budget(used=0, limit=limit)

    try:
        rn.run(object(), "p", "d", "US", tv.KEY, rn.check_conventions(),
               opener=w.opener, user_fn=user, sleep=lambda _: None, now_fn=lambda: tv.NOW,
               write=write, workers=1)
    except rn.Stop:
        assert new_limit == 100 and rv.calls(w) == 0
        assert not rv.rows(w, rn.TABLE_RUNS)
    assert reads[:2] == [1000, new_limit]
    spent = rv.calls(w) * 5
    assert spent <= new_limit // 10, "used the old ceiling after the refreshed allowance fell"
    assert sum(r["calls"] for r in rv.rows(w, rn.TABLE_BUDGET)) == spent
    if new_limit == 1000:
        assert spent == 15


# R3. Exercise Python 3.11's integer digit limit without changing interpreter settings.
@pytest.mark.parametrize("value,delay", [
    ("0000121", 121),
    ("0" * 5000 + "37", 37),
    ("9" * 5000, None),
], ids=["leading-zero-control", "padded-short", "above-storage-range"])
def test_long_delta_seconds_do_not_abort_the_sweep(value, delay):
    clock = prev.Clock()
    throttle = rn.Throttle(clock, clock.sleep)
    meter = rn.Extra(20, first=10, day=rv.DAY, now_fn=clock)
    sent = []

    def opener(req, timeout):
        sent.append(clock())
        if len(sent) == 1:
            return tv.Resp(429, b"busy", {"Content-Length": "4", "Retry-After": value})
        return tv.Resp(200, b"[]")

    first = prev.collect(rv.A, opener, clock, meter, throttle)
    prev.collect(rv.B, opener, clock, meter, throttle)
    assert first["attempts"][0]["retry_after_s"] == delay
    if delay == 37:
        assert len(sent) == 3 and (sent[1] - sent[0]).total_seconds() >= delay
    else:
        assert len(sent) == 1 and meter.spent == 5
