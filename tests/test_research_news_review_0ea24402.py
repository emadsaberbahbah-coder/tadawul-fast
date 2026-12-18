"""PR #1306 review at 0ea2440261a6e4ef4e5f855eae5cfaa529948694.

Place alongside test_research_news.py and run with pytest. Synthetic data only.
No request goes to a service. The provider and archive use the PR's World.
The adapter below additionally models absent tables, separate run commits and
old rows. It executes the actual known-revision SELECT with SQLite, translating
only BigQuery DATE literals. Extend the adapter if the SQL dialect or storage
interface changes. Preserve the behavioral assertions.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import io
import json
import re
import sqlite3
import sys
import threading
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_research_news as tv  # noqa: E402

rn = tv.rn
A, B, C = "ZQA.US", "ZQB.US", "ZQC.US"
DAY = tv.NOW.date().isoformat()
START = (tv.NOW.date() - dt.timedelta(days=1)).isoformat()
stamp = rn.rc._stamp
rows = tv.rows


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("a live connection was attempted")

    monkeypatch.setattr(rn.ams, "make_session", forbidden)
    monkeypatch.setattr(rn.ams, "_default_opener", forbidden)
    monkeypatch.setenv("TFB_RESEARCH_NEWS", "on")
    monkeypatch.setenv("TFB_BQ_PROJECT", "p")
    monkeypatch.setenv("TFB_BQ_DATASET", "d")
    monkeypatch.setenv("EODHD_API_KEY", tv.KEY)


class Archive(tv.World):
    def __init__(self, *args, fresh=False, **kwargs):
        super().__init__(*args, **kwargs)
        self.present = set() if fresh else set(rn.SCHEMAS)
        self.fail_load = None

    def ensure(self, session, project, dataset, table, *args, **kwargs):
        new = table not in self.present
        self.present.add(table)
        return new

    def query(self, sql):
        if "research_symbols" in sql or "x.news_run = '" in sql:
            return super().query(sql)
        self.sql.append(sql)
        # Keep table presence distinct from having no rows. No SQL is sent
        # to BigQuery. The SQL under review decides which revisions qualify.
        with contextlib.closing(sqlite3.connect(":memory:")) as db:
            db.row_factory = sqlite3.Row
            for table in self.present:
                fields = [f["name"] for f in rn.SCHEMAS[table]]
                target = f'"p.d.{table}"'
                columns = ", ".join(f'"{field}"' for field in fields)
                db.execute(f"CREATE TABLE {target} ({columns})")
                placeholders = ", ".join("?" for _ in fields)
                db.executemany(f"INSERT INTO {target} VALUES ({placeholders})",
                               [[r.get(k) for k in fields] for r in rows(self, table)])
            sql = re.sub(r"\bDATE\s+('[0-9-]+')", r"\1", sql, flags=re.I)
            return [dict(row) for row in db.execute(sql)]

    def load(self, s, p, d, loc, table, day, rows, run_id, **kwargs):
        assert table in self.present, f"load before creation of {table}"
        if table == self.fail_load:
            raise RuntimeError("synthetic interruption before matches")
        return super().load(s, p, d, loc, table, day, rows, run_id, **kwargs)

    def install(self, mp):
        mp.setattr(rn.cs, "table_present", lambda s, p, d, table: table in self.present)
        mp.setattr(rn.cs, "query_all", lambda s, p, loc, sql, **kwargs: self.query(sql))
        mp.setattr(rn.asd, "ensure_table", self.ensure)
        mp.setattr(rn.asd, "load", self.load)


def sweep(mp, w, *, now=lambda: tv.NOW, write=True, limit=None, workers=1):
    w.install(mp)
    return rn.run(object(), "p", "d", "US", tv.KEY, rn.check_conventions(),
                  opener=w.opener, user_fn=lambda: w.user, sleep=lambda _: None,
                  now_fn=now, write=write, limit_names=limit, workers=workers)


def one(*items, **kwargs):
    return Archive({A: [list(items)]}, symbols=(A,), **kwargs)


def card(w):
    return json.loads(rows(w, rn.TABLE_RUNS)[-1]["report"])["scorecard"]


def calls(w):
    return sum(url.startswith(rn.NEWS_URL) for url in w.urls)


# R1. Bootstrap and durable evidence.
def test_first_write_can_start_from_only_the_names_list(monkeypatch):
    w = one(tv.item(1), fresh=True)
    sweep(monkeypatch, w)
    assert len(rows(w, rn.TABLE_RUNS)) == 1
    assert all(len(rows(w, t)) == 1 for t in (rn.TABLE_ITEMS, rn.TABLE_MATCHES, rn.TABLE_CLUSTERS))


def test_interrupted_write_cannot_suppress_evidence_on_retry(monkeypatch):
    w = one(tv.item(1))
    w.fail_load = rn.TABLE_MATCHES
    with pytest.raises(RuntimeError, match="synthetic interruption"):
        sweep(monkeypatch, w)
    assert rows(w, rn.TABLE_ITEMS) and not rows(w, rn.TABLE_RUNS)
    w.fail_load = None
    try:
        sweep(monkeypatch, w, now=lambda: tv.NOW + dt.timedelta(minutes=1))
    except rn.Stop as exc:
        # A deliberate stop for reviewed recovery is also safe.
        assert re.search(r"orphan|uncommitted|incomplete|recover|interrupted|unproven", str(exc), re.I)
        assert not rows(w, rn.TABLE_RUNS)
        return
    manifests = rows(w, rn.TABLE_RUNS)
    assert len(manifests) == 1
    run = manifests[0]["news_run"]
    committed = [sum(r["news_run"] == run for r in rows(w, table))
                 for table in (rn.TABLE_ITEMS, rn.TABLE_MATCHES, rn.TABLE_CLUSTERS)]
    assert committed == [1, 1, 1], "retry lost evidence by trusting an uncommitted item"


def test_committed_repeat_is_not_another_discovery(monkeypatch):
    w = one(tv.item(1))
    sweep(monkeypatch, w)
    sweep(monkeypatch, w, now=lambda: tv.NOW + dt.timedelta(minutes=1))
    assert len(rows(w, rn.TABLE_RUNS)) == 2
    assert len(rows(w, rn.TABLE_ITEMS)) == 1
    assert card(w)["new_revisions"] == 0


def test_existing_revision_is_still_known_after_eight_days(monkeypatch):
    # Test the lookup itself, without inventing a stale provider response.
    w = one(tv.item(1))
    sweep(monkeypatch, w)
    stored = rows(w, rn.TABLE_ITEMS)[0]
    later = tv.NOW.date() + dt.timedelta(days=8)
    cutoff = (later - dt.timedelta(days=7)).isoformat()
    known = w.query(rn.sql_known("p", "d", cutoff))
    assert (stored["item_id"], stored["revision_id"]) in {
        (r["item_id"], r["revision_id"]) for r in known
    }, "a cache miss needs a durable lookup before treating a revision as new"


# R2. The public artifact is the file passed to --out, including on dry runs.
@pytest.mark.parametrize("write", [False, True], ids=["dry", "recorded"])
def test_uploaded_report_excludes_private_metrics_and_account_usage(monkeypatch, tmp_path, write):
    w = one(tv.item(1))
    w.install(monkeypatch)
    out = tmp_path / "research_news.json"
    args = ["--out", str(out)] + (["--write"] if write else [])
    assert rn.main(args, session=object(), opener=w.opener, sleep=lambda _: None,
                   now_fn=lambda: tv.NOW) == 0
    if write:
        assert card(w)["news_availability"] == 1
    if out.exists():
        text = out.read_text(encoding="utf-8")
        assert isinstance(json.loads(text), dict)
        forbidden = ("scorecard", "collection_coverage", "news_availability", "latency_minutes",
                     "failure_rate", "duplicate_rate", "used_before", "allowance", tv.LIST,
                     tv.KEY, tv.ARTICLE, A, "Headline 1", "news.example.com")
        assert not [key for key in forbidden if key in text], "private fields in the upload"


# R3. Daily budget, account counters and rate limits.
def budget(used=0, date=DAY, limit=100):
    return {"dailyRateLimit": limit, "apiRequests": used, "apiRequestsDate": date}


@pytest.mark.parametrize("bad", [
    {"dailyRateLimit": 100, "apiRequests": 100}, budget(100, "2026-02-31"),
    budget(100, "2026-12-20"), budget(-1), budget(limit=-100),
], ids=["missing-day", "impossible-day", "future-day", "negative-used", "negative-limit"])
def test_unverified_counter_never_authorizes_a_news_call(monkeypatch, bad):
    w = Archive(user=bad, symbols=(A, B, C))
    try:
        sweep(monkeypatch, w)
    except rn.Stop:
        pass
    assert calls(w) == 0, "an invalid counter authorized spending"


def test_valid_prior_day_may_reset_but_exhausted_today_must_not():
    assert rn.plan_budget(budget(100, START), 3, DAY)["planned_names"] == 2
    assert rn.plan_budget(budget(100), 3, DAY)["planned_names"] == 0


def test_same_day_rerun_does_not_multiply_the_news_allowance(monkeypatch):
    w = Archive(user=budget(), symbols=(A, B, C))
    sweep(monkeypatch, w)
    assert calls(w) == 2
    w.user = budget(used=10)
    try:
        sweep(monkeypatch, w, now=lambda: tv.NOW + dt.timedelta(minutes=2))
    except rn.Stop as exc:
        assert re.search("budget|allowance|reserved|already|ceiling|quota", str(exc), re.I)
    assert calls(w) * 5 <= 10, "the allowance is per UTC day across runs"


def test_unpublished_run_still_consumes_its_allocation(monkeypatch):
    w = Archive({A: [[tv.item(1)]]}, user=budget(), symbols=(A, B))
    w.fail_load = rn.TABLE_MATCHES
    with pytest.raises(RuntimeError, match="synthetic interruption"):
        sweep(monkeypatch, w)
    assert calls(w) == 2 and not rows(w, rn.TABLE_RUNS)
    w.fail_load = None
    w.user = budget(used=10)
    try:
        sweep(monkeypatch, w, now=lambda: tv.NOW + dt.timedelta(minutes=2))
    except rn.Stop:
        pass
    assert calls(w) == 2, "failed publication cannot refund spent calls"


def test_midnight_does_not_carry_yesterdays_retry_pool_forward(monkeypatch):
    w = one(tv.item(1), user=budget())
    w.fail[A, 0] = 1
    opener = w.opener
    now = [tv.NOW.replace(hour=23, minute=59, second=59)]
    next_day = (now[0] + dt.timedelta(days=1)).date().isoformat()

    def cross_midnight(req, timeout):
        response = opener(req, timeout)
        if req.full_url.startswith(rn.NEWS_URL):
            now[0] += dt.timedelta(seconds=2)
            w.user = budget(used=100, date=next_day)
        return response

    w.opener = cross_midnight
    try:
        sweep(monkeypatch, w, now=lambda: now[0])
    except rn.Stop:
        pass
    assert calls(w) == 1, "the renewed counter has no headroom for the second attempt"


@pytest.mark.parametrize("raised", [False, True], ids=["response", "urllib-HTTPError"])
def test_429_waits_for_provider_or_stops(raised):
    w = one(tv.item(1))
    elapsed, attempts = [0.0], []

    def opener(req, timeout):
        attempts.append(elapsed[0])
        if len(attempts) == 1:
            headers = {"Retry-After": "37", "Content-Length": "4"}
            if raised:
                raise HTTPError(req.full_url, 429, "Too Many Requests", headers, io.BytesIO(b"busy"))
            return tv.Resp(429, b"busy", headers)
        return w.opener(req, timeout)

    def sleep(seconds):
        elapsed[0] += seconds

    r = rn.collect_name(A, tv.KEY, START, DAY, opener, sleep,
                        lambda: tv.NOW + dt.timedelta(seconds=elapsed[0]), rn.Extra(100))
    assert attempts
    if len(attempts) == 1:
        assert r["status"] in {"failed", "partial"}
    else:
        assert attempts[1] >= 37, "retry preceded the provider's Retry-After"


# R4. A limited dispatch must not create a false census.
def test_write_with_limit_never_certifies_a_subset_against_the_whole_list(monkeypatch):
    w = Archive(symbols=(A, B, C))
    try:
        sweep(monkeypatch, w, limit=1)
    except rn.Stop as exc:
        assert "limit" in str(exc).lower()
        assert not calls(w) and not rows(w, rn.TABLE_RUNS)
        return
    run = rows(w, rn.TABLE_RUNS)[0]
    covered = sorted(x["symbol"] for x in rows(w, rn.TABLE_COVERAGE))
    assert run["bound_sha256"] == rn.rc.sha_text("\n".join(covered))
    assert covered == [A, B, C] and run["bound_names"] == 3
    assert card(w)["collection_coverage"] <= round(calls(w) / 3, 6)


# R5. Only proven complete, qualifying answers can be counted as covered.
@pytest.mark.parametrize("page, expected", [
    ([], "none_found"),
    ([tv.item(1)], "found"),
    ([{}], "failed"),
    ([tv.item(1), {}], "partial"),
    ([tv.item(1, syms=(B,))], "failed"),
    ([tv.item(1, date="2026-11-08T11:00:00Z")], "failed"),
    ([tv.item(1, date="2026-12-19T27:01:02Z")], "failed"),
    ([tv.item(1, link="https://")], "failed"),
], ids=["empty", "valid", "malformed-only", "mixed", "other-code", "stale", "invalid-time", "broken-url"])
def test_coverage_means_complete_validated_collection(monkeypatch, page, expected):
    w = one(*page)
    sweep(monkeypatch, w)
    c = rows(w, rn.TABLE_COVERAGE)[0]
    assert c["status"] == expected
    good = expected in {"found", "none_found"}
    assert card(w)["collection_coverage"] == int(good)
    if not good:
        assert c["reason"] and card(w)["news_availability"] is None
    if expected == "partial":
        assert len(rows(w, rn.TABLE_ITEMS)) == 1


def test_bad_link_is_isolated_from_the_next_name(monkeypatch):
    w = Archive({A: [[tv.item(1, link="https://[bad")]], B: [[tv.item(2, syms=(B,))]]}, symbols=(A, B))
    sweep(monkeypatch, w)
    assert {c["symbol"]: c["status"] for c in rows(w, rn.TABLE_COVERAGE)} == {A: "failed", B: "found"}
    assert card(w)["collection_coverage"] == 0.5


def full_page():
    return [tv.item(i) for i in range(rn.PAGE)]


def test_forward_paging_is_stable_and_offsets_are_preserved():
    w = Archive({A: [full_page(), [tv.item(1001)]]}, symbols=(A,))
    result = tv.collect(w, A)
    assert result["status"] == "found"
    qs = [parse_qs(urlsplit(u).query) for u in w.urls]
    assert [p["offset"] for p in qs] == [["0"], [str(rn.PAGE)]]
    assert all(p.get("direction") == ["1"] and p["from"] == [START] and p["to"] == [DAY] for p in qs)


def test_replayed_full_page_then_empty_does_not_prove_completion():
    w = Archive({A: [full_page(), full_page(), []]}, symbols=(A,))
    r = tv.collect(w, A)
    assert r["status"] == "partial" and r["reason"]


def test_failed_second_page_keeps_first_page_and_marks_partial(monkeypatch):
    w = Archive({A: [full_page()]}, symbols=(A,))
    w.fail[A, 1] = 10
    sweep(monkeypatch, w)
    assert len(rows(w, rn.TABLE_ITEMS)) == rn.PAGE
    assert rows(w, rn.TABLE_COVERAGE)[0]["status"] == "partial"
    assert card(w)["news_availability"] is None


# R6. Receipt order, publication precision and decision clocks.
def timed_sweep(mp):
    shared = tv.item(7, syms=(A, B))
    w = Archive({A: [[shared, tv.item(8)]], B: [[shared]]}, symbols=(A, B))
    original = rn.collect_name
    delays = {A: 20, B: 10}
    latest = [tv.NOW]
    lock = threading.Lock()

    def timed(symbol, token, start, end, opener, sleep, now_fn, extra, *args, **kwargs):
        # Two overlapping requests finish in the opposite order to the names.
        receipt = tv.NOW + dt.timedelta(seconds=delays[symbol])
        result = original(symbol, token, start, end, opener, sleep, lambda: receipt, extra, *args, **kwargs)
        with lock:
            latest[0] = max(latest[0], receipt)
        return result

    mp.setattr(rn, "collect_name", timed)
    sweep(mp, w, now=lambda: latest[0], workers=2)
    return w


def test_duplicate_uses_earliest_receipt_and_its_hash(monkeypatch):
    w = timed_sweep(monkeypatch)
    got = [i for i in rows(w, rn.TABLE_ITEMS) if i["title"] == "Headline 7"]
    assert len(got) == 1
    early = next(f for f in rows(w, rn.TABLE_FETCHES) if f["symbol"] == B)
    assert early["retrieved_at"] == stamp(tv.NOW + dt.timedelta(seconds=10))
    assert (got[0]["first_seen_at"], got[0]["response_sha256"]) == (early["retrieved_at"], early["response_sha256"])


def test_run_cannot_decide_before_receiving_the_evidence(monkeypatch):
    w = timed_sweep(monkeypatch)
    last = max(f["retrieved_at"] for f in rows(w, rn.TABLE_FETCHES))
    assert rows(w, rn.TABLE_RUNS)[0]["decided_at"] >= last


def test_no_offset_is_retained_but_not_timed(monkeypatch):
    date = "2026-12-19T11:00:00"
    w = one(tv.item(1, date=date))
    sweep(monkeypatch, w)
    stored = rows(w, rn.TABLE_ITEMS)[0]
    assert stored["published_at"] == date and stored["published_precision"] == "unknown"
    assert card(w)["latency_unknown"] == 1 and card(w)["latency_minutes_median"] is None


def test_normalization_does_not_collapse_unrelated_unicode_headlines(monkeypatch):
    w = one(tv.item(1, title="رفع التوزيعات"), tv.item(2, title="إلغاء الاندماج"))
    sweep(monkeypatch, w)
    assert len({r["cluster_id"] for r in rows(w, rn.TABLE_CLUSTERS)}) == 2


# R7. Operational scorecard.
def test_retry_success_does_not_erase_the_failed_attempt(monkeypatch):
    w = one(tv.item(1))
    w.fail[A, 0] = 1
    sweep(monkeypatch, w)
    assert calls(w) == 2 and card(w)["statuses"]["found"] == 1
    assert json.loads(rows(w, rn.TABLE_RUNS)[0]["budget"])["spent"] == 10
    assert card(w)["failure_rate"] == 0.5


def test_median_of_two_latencies_uses_both_observations(monkeypatch):
    w = one(*(tv.item(i, date=stamp(tv.NOW - dt.timedelta(minutes=i))) for i in (10, 30)))
    sweep(monkeypatch, w)
    assert card(w)["latency_unknown"] == 0
    assert card(w)["latency_minutes_median"] == 20


def test_private_metadata_still_excludes_article_and_key(monkeypatch):
    w = one(tv.item(1))
    sweep(monkeypatch, w)
    persisted = json.dumps(w.loads)
    assert tv.ARTICLE not in persisted and tv.KEY not in persisted
    stored = rows(w, rn.TABLE_ITEMS)[0]
    assert stored["replayable"] is False and stored["retention_mode"] == "metadata_only"
    assert stored["title"] == "Headline 1"
