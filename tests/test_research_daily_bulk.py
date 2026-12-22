"""research_daily_bulk 1.0.6 - every US share's session, kept going forward.

Every code here is invented (ZQ...). No real share appears, nothing is ranked and no return is measured.
ChatGPT's review suite for 144d5039 (tests/test_research_daily_bulk_review_144d5039.py) imports the doubles below.

B1   sessions: NYSE sessions only, after the close plus the lag, without a manifest, oldest first; the calendar's end stops
B2   eod: a date that is not exactly the session refuses the answer, and the refusal keeps its counts
B3   eod: a code and a close above zero (else dropped and counted); a code twice with the same numbers is one row,
     with different numbers the answer is refused
B4   eod: fewer rows than the floor is a partial day - refused
B5   splits and dividends: every row a valid event of its kind and of the US exchange, else the answer is refused;
     an empty answer is a day without events
B6   the provider: date and type in the request, a retry that waits longer on 429, the key never comes back, and a
     run-wide allowance reserved before each attempt
B7   run(): bodies first, then bars and events, then the read-back, then the manifest - last, with its digests
B8   run(): stored rows that differ from what was written stop the run before the manifest is written
B9   run(): a refused answer keeps every body, writes no rows and no manifest, and the session stays due
B10  run(): a completed session is never read again; two manifests for one session stop the run
B11  run(): without --write nothing is created or loaded, only the latest due session is read, a refusal fails
B12  run(): the provider's day - fewer sessions are tried, and "no" reads nothing; the latest session goes first
B13  main(): the switch is off unless "on", a missing key, the arguments; a stop names no key; the usage counter
B14  the log names no code; the pin, the workflow and the append-only source
"""
import datetime as dt
import io
import json
import re
import sys
import urllib.error
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import research_daily_bulk as rb  # noqa: E402

UTC = dt.timezone.utc
NOW = dt.datetime(2026, 12, 18, 6, 41, tzinfo=UTC)          # Fri 18 Dec 06:41 UTC: Thu 17 Dec is due


def eod_rows(day, n=6, codes=None, **override):
    codes = codes or [f"ZQ{i:03d}" for i in range(n)]
    out = []
    for i, c in enumerate(codes):
        r = {"code": c, "exchange_short_name": "US", "date": day, "open": 10.0 + i, "high": 11.0 + i,
             "low": 9.0 + i, "close": 10.5 + i, "adjusted_close": 10.5 + i, "volume": 1000 + i}
        r.update(override)
        out.append(r)
    return out


def body(rows):
    return json.dumps(rows).encode("utf-8")


class FakeSource:
    def __init__(self, answers=None, n=6):
        self.answers, self.n, self.calls = answers or {}, n, []

    def bulk(self, kind, day):
        self.calls.append((kind, day))
        v = self.answers.get((kind, day), self.answers.get(kind))
        if v is None:
            v = body(eod_rows(day, self.n)) if kind == "eod" else body([])
        if isinstance(v, str):                                   # a failure
            return {"status": v, "body": b"", "http": 500, "tries": 3}
        return {"status": "ok", "body": v if isinstance(v, bytes) else body(v), "http": 200, "tries": 1}


class FakeStore:
    """The archive as LiveStore uses it. A load is applied at most once per deterministic job id (rb.job_base), as
    BigQuery refuses a second job with an id that succeeded; every read returns what is stored."""

    def __init__(self, exists=True):
        self.tables = {t: [] for t in rb.TABLES}
        self.created, self.appends, self._exists, self.jobs = False, [], exists, set()

    def exists(self):
        return self._exists or self.created

    def ensure(self):
        self.created = True

    def append(self, table, rows):
        if not rows:
            return 0
        job = rb.job_base(table, rows)
        if job in self.jobs:
            return 0
        self.jobs.add(job)
        self.appends.append(table)
        self.tables[table].extend(json.loads(json.dumps(rows)))
        return len(rows)

    def manifests(self, first):
        out = {}
        for r in self.tables[rb.TABLE_MANIFEST]:
            if r["session"] >= first:
                out[r["session"]] = out.get(r["session"], 0) + 1
        return out

    def manifest_rows(self, first):
        return [dict(r) for r in self.tables[rb.TABLE_MANIFEST] if r["session"] >= first]

    def rows(self, table, day, fetch_ids):
        return [dict(r) for r in self.tables[table] if r["session"] == day and r["fetch_id"] in set(fetch_ids)]

    def commit_rows(self, first):
        return [dict(r) for r in self.tables[rb.TABLE_COMMITS] if r["session"] >= first]

    def attempts(self, first):
        out = {}
        for r in self.tables[rb.TABLE_BODIES]:
            if r["session"] >= first and r["status"] != "accepted":
                out[r["session"]] = max(out.get(r["session"], ""), r["fetched_at"])
        return out


def go(store=None, source=None, write=True, now=NOW, budget=None, first="2026-12-15", **kw):
    store = store if store is not None else FakeStore()
    source = source if source is not None else FakeSource()
    rc = rb.run(store, source, write=write, now_fn=lambda: now, budget=budget, first=first, min_rows=3, **kw)
    return rc, store, source


# B1 ------------------------------------------------------------------------------------------------
def test_b1_sessions_due():
    assert rb.sessions_due(NOW, "2026-12-14", set()) == ["2026-12-14", "2026-12-15", "2026-12-16", "2026-12-17"]
    assert rb.sessions_due(NOW, "2026-12-14", {"2026-12-15"}) == ["2026-12-14", "2026-12-16", "2026-12-17"]
    early = dt.datetime(2026, 12, 18, 1, 0, tzinfo=UTC)                   # 17 Dec close + 6 h = 03:00 UTC
    assert rb.sessions_due(early, "2026-12-16", set()) == ["2026-12-16"]
    xmas = dt.datetime(2026, 12, 29, 6, 41, tzinfo=UTC)                     # 25 Dec closed, the weekend skipped
    assert rb.sessions_due(xmas, "2026-12-24", set()) == ["2026-12-24", "2026-12-28"]
    with pytest.raises(rb.Stop, match="calendar ends"):
        rb.sessions_due(dt.datetime(2028, 1, 5, 12, 0, tzinfo=UTC), "2027-12-30", set())


def test_b1_the_two_weeks_that_end_after_the_history_are_whole():
    """1.0.6: entries 23 and 30 November, exits 21 and 28 December: five sessions more, and nothing before them."""
    early = dt.datetime(2026, 12, 1, 6, 41, tzinfo=UTC)
    assert rb.FIRST_SESSION == "2026-11-23"
    assert rb.sessions_due(early, rb.FIRST_SESSION, set()) == ["2026-11-23", "2026-11-24", "2026-11-25", "2026-11-27", "2026-11-30"]
    due = rb.sessions_due(dt.datetime(2026, 12, 29, 6, 41, tzinfo=UTC), rb.FIRST_SESSION, set())
    assert {"2026-11-23", "2026-12-21", "2026-11-30", "2026-12-28"} <= set(due) and len(due) == 24
    wf = (ROOT / ".github" / "workflows" / "research_daily_bulk.yml").read_text(encoding="utf-8")
    assert "the script's default, %s)" % rb.FIRST_SESSION in wf


# B2 ------------------------------------------------------------------------------------------------
def test_b2_a_date_that_is_not_exactly_the_session_refuses_the_answer():
    for bad in ("2026-12-16", "2026-12-17-x", None):
        rows = eod_rows("2026-12-17", 5)
        rows[3]["date"] = bad
        with pytest.raises(rb.Refused) as why:
            rb.parse_eod(body(rows), "2026-12-17", "f", min_rows=1)
        assert why.value.reason == "date_mismatch" and why.value.counts["other_dates"] == 1
        assert why.value.counts["rows_in"] == 5
    for bad in (b"{}", b"not json", b'{"a": 1}', b"\xff\xfe"):
        with pytest.raises(rb.Refused, match="unreadable"):
            rb.parse_eod(bad, "2026-12-17", "f", min_rows=1)
    with pytest.raises(rb.Refused, match="malformed"):
        rb.parse_eod(body(eod_rows("2026-12-17", 3) + ["x"]), "2026-12-17", "f", min_rows=1)
    with pytest.raises(rb.Refused, match="other_exchange"):
        rb.parse_eod(body(eod_rows("2026-12-17", 3, exchange_short_name="LSE")), "2026-12-17", "f", min_rows=1)
    with pytest.raises(rb.Refused, match="provider_error"):
        rb.parse_eod(body(eod_rows("2026-12-17", 3, meta={"errors": ["x"]})), "2026-12-17", "f", min_rows=1)


# B3 ------------------------------------------------------------------------------------------------
def test_b3_codes_closes_and_duplicates():
    day = "2026-12-17"
    rows = eod_rows(day, 4)
    rows.append(dict(rows[0]))                                               # same numbers: one row
    rows.append(dict(rows[2], code=""))                                      # no code: dropped
    rows.append(dict(rows[2], code="ZQBAD", close=0))                        # no close: dropped
    rows.append(dict(rows[2], code="ZQVOL", volume=-5, open=None))           # a negative volume is no volume
    bars, counts = rb.parse_eod(body(rows), day, "fid", min_rows=1)
    assert [b["symbol"] for b in bars] == ["ZQ000.US", "ZQ001.US", "ZQ002.US", "ZQ003.US", "ZQVOL.US"]
    assert counts == {"rows_in": 8, "other_dates": 0, "rows_dropped": 2, "conflicts": 0, "rows_kept": 5}
    vol = bars[-1]
    assert vol["volume"] is None and vol["open"] is None and vol["fetch_id"] == "fid" and vol["session"] == day
    with pytest.raises(rb.Refused) as why:                                   # two prices for one code: refused
        rb.parse_eod(body(rows + [dict(rows[1], close=99.0)]), day, "fid", min_rows=1)
    assert why.value.reason == "conflict" and why.value.counts["conflicts"] == 1
    with pytest.raises(rb.Refused, match="wrong_kind"):
        rb.parse_eod(body(eod_rows(day, 3, split="2/1")), day, "fid", min_rows=1)


# B4 ------------------------------------------------------------------------------------------------
def test_b4_a_partial_day_is_refused():
    with pytest.raises(rb.Refused, match="thin"):
        rb.parse_eod(body(eod_rows("2026-12-17", 3)), "2026-12-17", "f", min_rows=4)
    assert rb.parse_eod(body(eod_rows("2026-12-17", 4)), "2026-12-17", "f", min_rows=4)[1]["rows_kept"] == 4
    assert rb.MIN_EOD_ROWS >= 4000


# B5 ------------------------------------------------------------------------------------------------
def test_b5_splits_and_dividends():
    day = "2026-12-17"
    splits = [{"code": "ZQA", "exchange": "US", "date": day, "split": "2.000000/1.000000"},
              {"code": "ZQB", "exchange": "US", "date": day, "split": "1/10"},
              {"code": "ZQA", "exchange": "US", "date": day, "split": "2.000000/1.000000"}]   # the same event again
    ev, counts = rb.parse_events(body(splits), day, "s", "splits")
    assert [(e["symbol"], e["kind"], e["split_new"], e["split_old"]) for e in ev] == \
        [("ZQA.US", "split", 2.0, 1.0), ("ZQB.US", "split", 1.0, 10.0)]
    assert counts["rows_kept"] == 2 and json.loads(ev[0]["raw"])["split"] == "2.000000/1.000000"
    for bad in ("0/1", "garbage", "1/0", None):
        with pytest.raises(rb.Refused, match="malformed"):
            rb.parse_events(body([dict(splits[0], split=bad)]), day, "s", "splits")
    with pytest.raises(rb.Refused, match="conflict"):
        rb.parse_events(body([splits[0], dict(splits[0], split="3/1")]), day, "s", "splits")
    divs = [{"code": "ZQA", "exchange": "US", "date": day, "dividend": "0.25", "unadjustedValue": 0.5,
             "currency": "usd"},
            {"code": "ZQA", "exchange": "US", "date": day, "dividend": "0.10", "type": "special"}]
    ev, counts = rb.parse_events(body(divs), day, "d", "dividends")
    assert [(e["symbol"], e["value"], e["unadjusted_value"], e["currency"]) for e in ev] == \
        [("ZQA.US", .25, .5, "USD"), ("ZQA.US", .1, None, None)]
    for bad in (0, "NaN", None, "x"):
        with pytest.raises(rb.Refused, match="malformed"):
            rb.parse_events(body([dict(divs[0], dividend=bad)]), day, "d", "dividends")
    with pytest.raises(rb.Refused, match="other_exchange"):
        rb.parse_events(body([dict(divs[0], exchange="LSE")]), day, "d", "dividends")
    with pytest.raises(rb.Refused, match="other_exchange"):                  # a price list sent as splits
        rb.parse_events(body(eod_rows(day, 3)), day, "s", "splits")
    assert rb.parse_events(b"[]", day, "x", "dividends") == ([], {"rows_in": 0, "other_dates": 0, "rows_dropped": 0,
                                                                  "conflicts": 0, "rows_kept": 0})
    with pytest.raises(rb.Refused, match="date_mismatch"):
        rb.parse_events(body([dict(splits[0], date="2026-12-16")]), day, "s", "splits")


# B6 ------------------------------------------------------------------------------------------------
class _Resp(io.BytesIO):
    status = 200
    headers = {}

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def test_b6_the_provider_request_retries_and_allowance():
    seen, waits = [], []

    def opener(req, timeout):
        seen.append(req.full_url)
        if len(seen) < 3:
            raise urllib.error.HTTPError(req.full_url, 429 if len(seen) == 1 else 500, "x", {}, None)
        return _Resp(b"[]")

    src = rb.LiveSource("SECRETKEY", opener=opener, sleep=waits.append)
    ans = src.bulk("splits", "2026-12-17")
    assert ans["status"] == "ok" and ans["body"] == b"[]" and ans["tries"] == 3 and "SECRETKEY" not in json.dumps(
        {k: v for k, v in ans.items() if k != "body"})
    assert waits == [20.0, 4.0]
    assert "eod-bulk-last-day/US?" in seen[0] and "date=2026-12-17" in seen[0] and "type=splits" in seen[0]
    assert "type=" not in rb.LiveSource("K").url("eod", "2026-12-17")

    def dead(req, timeout):
        seen.append(1)
        raise urllib.error.HTTPError(req.full_url, 503, "x", {}, None)

    ans = rb.LiveSource("K", opener=dead, sleep=lambda s: None).bulk("eod", "2026-12-17")
    assert ans == {"status": "http_error", "body": b"", "http": 503, "tries": 3}
    seen.clear()
    src = rb.LiveSource("K", opener=dead, sleep=lambda s: None)
    src.allow(250)                                                           # two attempts, not three
    assert src.bulk("eod", "2026-12-17")["tries"] == 2 and len(seen) == 2
    assert src.bulk("splits", "2026-12-17") == {"status": "budget", "body": b"", "http": None, "tries": 0}


# B7 ------------------------------------------------------------------------------------------------
def test_b7_write_order_and_the_manifest_last():
    src = FakeSource({"splits": [{"code": "ZQ001", "exchange": "US", "date": "2026-12-17", "split": "3/1"}],
                      "dividends": [{"code": "ZQ002", "exchange": "US", "date": "2026-12-17", "dividend": 0.1}]})
    rc, store, _ = go(source=src, first="2026-12-17")
    assert rc == 0 and store.created
    assert store.appends == [rb.TABLE_BODIES, rb.TABLE_BARS, rb.TABLE_EVENTS, rb.TABLE_MANIFEST, rb.TABLE_COMMITS]
    m, = store.tables[rb.TABLE_MANIFEST]
    c, = store.tables[rb.TABLE_COMMITS]
    assert c["manifest_sha256"] == m["manifest_sha256"] and c["committed_at"] >= m["made_at"]
    assert m["receipts_sha256"] == rb.rows_digest(rb.TABLE_BODIES, store.tables[rb.TABLE_BODIES])
    bodies = {b["kind"]: b for b in store.tables[rb.TABLE_BODIES]}
    assert (m["session"], m["bars"], m["splits"], m["dividends"]) == ("2026-12-17", 6, 1, 1)
    assert m["eod_fetch_id"] == bodies["eod"]["fetch_id"] and m["eod_sha256"] == bodies["eod"]["answer_sha256"]
    assert all(b["status"] == "accepted" and b["body"] and len(b["answer_sha256"]) == 64 for b in bodies.values())
    assert m["manifest_sha256"] == rb.manifest_digest(m)
    assert m["bars_sha256"] == rb.rows_digest(rb.TABLE_BARS, store.tables[rb.TABLE_BARS])
    assert m["events_sha256"] == rb.rows_digest(rb.TABLE_EVENTS, store.tables[rb.TABLE_EVENTS])
    assert {r["fetch_id"] for r in store.tables[rb.TABLE_BARS]} == {m["eod_fetch_id"]}
    assert rb.job_base(rb.TABLE_MANIFEST, [m]) == "tfb_bulk_manifest_20261217"


# B8 ------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("damage", ["bars", "events", "body", "extra-bar"])
def test_b8_stored_rows_that_differ_stop_before_the_manifest(damage):
    class Damaged(FakeStore):
        def append(self, table, rows):
            n = super().append(table, rows)
            saved = self.tables[table]
            if table == rb.TABLE_BARS and damage == "bars":
                saved[1]["volume"] = 1.0
            if table == rb.TABLE_EVENTS and damage == "events":
                saved[0]["value"] = 9.0
            if table == rb.TABLE_BODIES and damage == "body":
                saved[0]["body"] = saved[0]["body"] + " "
            if table == rb.TABLE_BARS and damage == "extra-bar":
                saved.append(dict(saved[0], symbol="ZQXTRA.US"))
            return n

    store = Damaged()
    src = FakeSource({"dividends": [{"code": "ZQ002", "exchange": "US", "date": "2026-12-17", "dividend": 0.1}]})
    with pytest.raises(rb.Stop):
        go(store=store, source=src, first="2026-12-17")
    assert store.tables[rb.TABLE_MANIFEST] == []


# B9 ------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("answer", ["failed", b"{}", "mismatch"])
def test_b9_a_refused_answer_writes_bodies_only_and_the_session_stays_due(answer):
    if answer == "mismatch":
        answer = body(eod_rows("2026-12-16", 6))
    rc, store, _ = go(source=FakeSource({("eod", "2026-12-17"): answer}), first="2026-12-17")
    assert rc == 1
    assert store.appends == [rb.TABLE_BODIES] and len(store.tables[rb.TABLE_BODIES]) == 3
    status = {b["kind"]: b["status"] for b in store.tables[rb.TABLE_BODIES]}
    assert status["eod"] in ("failed", "unreadable", "date_mismatch") and status["splits"] == "accepted"
    assert store.attempts("2026-12-01") == {"2026-12-17": store.tables[rb.TABLE_BODIES][0]["fetched_at"]}
    rc, store, src = go(store=store, first="2026-12-17")                     # the next run reads it again
    assert rc == 0 and len(store.tables[rb.TABLE_MANIFEST]) == 1 and src.calls[0] == ("eod", "2026-12-17")


# B10 -----------------------------------------------------------------------------------------------
def test_b10_complete_sessions_are_not_read_again_and_two_manifests_stop():
    rc, store, src = go(first="2026-12-15")
    assert rc == 0 and sorted(m["session"] for m in store.tables[rb.TABLE_MANIFEST]) == ["2026-12-15", "2026-12-16",
                                                                                         "2026-12-17"]
    rc, store, src = go(store=store, first="2026-12-15")
    assert rc == 0 and src.calls == []
    store.tables[rb.TABLE_MANIFEST].append(dict(store.tables[rb.TABLE_MANIFEST][0]))
    with pytest.raises(rb.Stop, match="more than one manifest"):
        go(store=store, first="2026-12-15")


def test_b10_max_sessions_bounds_a_backlog_and_the_latest_goes_first():
    rc, store, src = go(first="2026-12-01", max_sessions=3)
    assert [m["session"] for m in store.tables[rb.TABLE_MANIFEST]] == ["2026-12-17", "2026-12-01", "2026-12-02"]
    assert rb.plan(["a", "b", "c", "d"], {"a": "2026-12-18T01", "b": "2026-12-17T01"}, 3) == ["d", "c", "b"]
    assert rb.plan([], {}, 3) == [] and rb.plan(["a"], {}, 0) == []


# B11 -----------------------------------------------------------------------------------------------
def test_b11_a_look_writes_nothing_reads_the_latest_session_and_a_refusal_fails():
    store = FakeStore(exists=False)
    rc, store, src = go(store=store, write=False, first="2026-12-01")
    assert rc == 0 and not store.created and store.appends == []
    assert {d for _k, d in src.calls} == {"2026-12-17"} and len(src.calls) == 3
    rc, _store, _src = go(store=FakeStore(exists=False), write=False, source=FakeSource({"eod": b"x"}))
    assert rc == 1


# B12 -----------------------------------------------------------------------------------------------
def test_b12_the_providers_day():
    asked = []

    def budget(planned, part, today):
        asked.append(planned)
        return planned <= 700, f"{planned}"

    rc, store, src = go(first="2026-12-15", budget=budget)
    assert asked == [1000, 700]
    assert [m["session"] for m in store.tables[rb.TABLE_MANIFEST]] == ["2026-12-17", "2026-12-15"]
    rc, store, src = go(first="2026-12-15", budget=lambda p, s, t: (False, "no"))
    assert rc == 0 and src.calls == [] and store.tables[rb.TABLE_BODIES] == []


# B13 -----------------------------------------------------------------------------------------------
def test_b13_main(monkeypatch, capsys):
    for off in (None, "off", "typo", ""):
        if off is None:
            monkeypatch.delenv("TFB_RESEARCH_BULK", raising=False)
        else:
            monkeypatch.setenv("TFB_RESEARCH_BULK", off)
        src = FakeSource()
        assert rb.main(["--write"], store=FakeStore(), source=src) == 0 and src.calls == []
    assert 'not "on"' in capsys.readouterr().err
    monkeypatch.setenv("TFB_RESEARCH_BULK", "on")
    monkeypatch.delenv("EODHD_API_KEY", raising=False)
    assert rb.main([]) == 2 and "EODHD_API_KEY is missing" in capsys.readouterr().err
    assert rb.main(["--first", "18-12-2026"], store=FakeStore(), source=FakeSource()) == 2
    assert rb.main(["--max-sessions", "0"], store=FakeStore(), source=FakeSource()) == 2

    class Boom(FakeStore):
        def manifest_rows(self, first):
            raise RuntimeError("query failed for KEY123 https://eodhd.com/api?api_token=KEY123")

    monkeypatch.setenv("EODHD_API_KEY", "KEY123")
    assert rb.main(["--write"], store=Boom(), source=FakeSource(), now_fn=lambda: NOW) == 1
    err = capsys.readouterr().err
    assert "KEY123" not in err and "stopped:" in err and "at research_daily_bulk.py" in err
    monkeypatch.setenv("TFB_RESEARCH_BULK_SHARE", "0.9")
    assert rb.share() == rb.MAX_SHARE
    monkeypatch.setenv("TFB_RESEARCH_BULK_SHARE", "x")
    assert rb.share() == rb.DEFAULT_SHARE


@pytest.mark.parametrize("user,ok", [
    ({"apiRequests": 1000, "dailyRateLimit": 100000, "apiRequestsDate": "2026-12-18"}, True),
    ({"apiRequests": 99000, "dailyRateLimit": 100000, "apiRequestsDate": "2026-12-17"}, True),   # not reset yet
    ({"apiRequests": 9800, "dailyRateLimit": 100000, "apiRequestsDate": "2026-12-18"}, False),   # over 10%
    ({"apiRequests": 0, "dailyRateLimit": 100000, "apiRequestsDate": "2026-12-19"}, False),      # dated after today
    ({"dailyRateLimit": 100000, "apiRequestsDate": "2026-12-18"}, False),                        # no count
    ({"apiRequests": -1, "dailyRateLimit": 100000, "apiRequestsDate": "2026-12-18"}, False),     # negative
    ({"apiRequests": 0, "apiRequestsDate": "2026-12-18"}, False),                                # no limit
    ({"apiRequests": 0, "dailyRateLimit": 100000}, False),                                       # no date
    ({"apiRequests": 99990, "dailyRateLimit": 100000, "apiRequestsDate": "2026-02-31"}, False),  # not a real date
])
def test_b13_the_usage_counter(monkeypatch, user, ok):
    monkeypatch.setattr(rb.asd, "eodhd_get", lambda *a, **k: user)
    assert rb.budget_check("K", 400, 0.10, "2026-12-18")[0] is ok


@pytest.mark.parametrize("used,ok", [(168303, True), (130260, True), (239600, True), (239601, False)])
def test_b13_the_providers_day_is_shared_with_the_other_jobs(monkeypatch, used, ok):
    """1.0.5: the counter is one for every job; the first two are what the runs of 18 and 19 Dec met and refused."""
    monkeypatch.delenv("TFB_RESEARCH_BULK_SHARE", raising=False)
    monkeypatch.setattr(rb.asd, "eodhd_get", lambda *a, **k: {
        "apiRequests": used, "dailyRateLimit": 400000, "apiRequestsDate": "2026-12-18"})
    assert rb.budget_check("K", 400, rb.share(), "2026-12-18")[0] is ok
    assert rb.MAX_SHARE == rb.DEFAULT_SHARE == rb.asd.DEFAULT_MAX_SHARE == 0.60


def test_b13_a_runs_own_calls_stay_small_and_both_gates_stay_off():
    assert rb.MAX_SESSIONS_PER_RUN * len(rb.KINDS) * rb.UNITS_PER_REQUEST + rb.RETRY_RESERVE == 1600
    wf = (ROOT / ".github" / "workflows" / "research_daily_bulk.yml").read_text(encoding="utf-8")
    assert "vars.TFB_RESEARCH_BULK_WRITE || 'off'" in wf and "vars.TFB_RESEARCH_BULK || 'off'" in wf


# B14 -----------------------------------------------------------------------------------------------
def test_b14_log_pin_workflow_and_append_only(capsys):
    go(first="2026-12-16")
    err = capsys.readouterr().err
    assert "ZQ" not in err and "complete" in err
    src = (ROOT / "scripts" / "research_daily_bulk.py").read_text(encoding="utf-8")
    code = src.split('"""', 2)[2]
    assert "WRITE_TRUNCATE" not in src and not re.search(r"\b(DELETE|TRUNCATE|MERGE|UPDATE)\s", code)
    assert "research_stock_bars" not in code
    pins = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("research_daily_bulk", "%s", "research daily bulk")' % rb.__version__ in pins
    wf = (ROOT / ".github" / "workflows" / "research_daily_bulk.yml").read_text(encoding="utf-8")
    assert "scripts/research_daily_bulk.py" in wf and "TFB_RESEARCH_BULK_WRITE" in wf and "EODHD_API_KEY" in wf
    assert "--write" in wf and "secrets.EODHD_API_KEY" in wf
    assert "vars.TFB_RESEARCH_BULK || 'off'" in wf and "vars.TFB_RESEARCH_BULK || 'on'" not in wf
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "tests/test_research_daily_bulk.py" in ci and "tests/test_research_daily_bulk_review_144d5039.py" in ci
    assert "tests/test_research_daily_bulk_review_a21f893e.py" in ci and "tests/test_research_daily_bulk_review_24633ad4.py" in ci
    assert "tests/test_research_daily_bulk_review_2325d260.py" in ci
