"""research_daily_bulk 1.0.0 - every US share's session, kept going forward.

Every code here is invented (ZQ...). No real share appears, nothing is ranked and no return is measured.

B1   sessions: NYSE sessions only, after the close plus the lag, without a manifest, oldest first; the calendar's end stops
B2   eod: every row must carry the session's date - one other date refuses the answer
B3   eod: a code and a close above zero; a code twice with the same numbers is one row, with different numbers none
B4   eod: fewer rows than the floor is a partial day - refused
B5   splits and dividends: a positive ratio or value; an empty answer is a day without events; other dates refuse
B6   the provider: date and type in the request, a retry that waits longer on 429, the key never comes back
B7   run(): bodies first, then bars and events, then the read-back, then the manifest - last, with its digest
B8   run(): a read-back that differs stops the run before the manifest is written
B9   run(): a refused answer keeps every body, writes no rows and no manifest, and the session stays due
B10  run(): a completed session is never read again; two manifests for one session stop the run
B11  run(): without --write nothing is created or loaded, and only the latest due session is read
B12  run(): the provider's day - fewer sessions are tried, and "no" reads nothing
B13  main(): the switch, a missing key, the arguments; a stop names no key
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
    def __init__(self, exists=True):
        self.tables = {t: [] for t in rb.TABLES}
        self.created, self.appends, self._exists = False, [], exists
        self.corrupt = None

    def exists(self):
        return self._exists or self.created

    def ensure(self):
        self.created = True

    def append(self, table, rows):
        if rows:
            self.appends.append(table)
            self.tables[table].extend(json.loads(json.dumps(rows)))
        return len(rows)

    def manifests(self, first):
        out = {}
        for r in self.tables[rb.TABLE_MANIFEST]:
            if r["session"] >= first:
                out[r["session"]] = out.get(r["session"], 0) + 1
        return out

    def readback(self, day, ids):
        bars = [r for r in self.tables[rb.TABLE_BARS] if r["session"] == day and r["fetch_id"] == ids["eod"]]
        ev = {}
        for r in self.tables[rb.TABLE_EVENTS]:
            if r["session"] == day and r["fetch_id"] in ids.values():
                ev[r["kind"]] = ev.get(r["kind"], 0) + 1
        bodies = {}
        for r in self.tables[rb.TABLE_BODIES]:
            if r["session"] == day and r["fetch_id"] in ids.values():
                k = r["fetch_id"]
                bodies[k] = (r["answer_sha256"], bodies.get(k, (None, 0))[1] + 1)
        back = {"bars": len(bars), "bar_symbols": len({r["symbol"] for r in bars}), "events": ev, "bodies": bodies}
        if self.corrupt:
            self.corrupt(back)
        return back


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


# B2 ------------------------------------------------------------------------------------------------
def test_b2_one_row_of_another_date_refuses_the_answer():
    rows = eod_rows("2026-12-17", 5)
    rows[3]["date"] = "2026-12-16"
    with pytest.raises(rb.Stop, match="date_mismatch"):
        rb.parse_eod(body(rows), "2026-12-17", "f", min_rows=1)
    rows[3].pop("date")
    with pytest.raises(rb.Stop, match="date_mismatch"):
        rb.parse_eod(body(rows), "2026-12-17", "f", min_rows=1)
    for bad in (b"{}", b"not json", b'{"a": 1}', b"\xff\xfe"):
        with pytest.raises(rb.Stop, match="unreadable"):
            rb.parse_eod(bad, "2026-12-17", "f", min_rows=1)


# B3 ------------------------------------------------------------------------------------------------
def test_b3_codes_closes_and_duplicates():
    day = "2026-12-17"
    rows = eod_rows(day, 4)
    rows.append(dict(rows[0]))                                               # same numbers: one row
    rows.append(dict(rows[1], close=99.0))                                   # other numbers: neither row
    rows.append(dict(rows[2], code=""))                                      # no code
    rows.append(dict(rows[2], code="ZQBAD", close=0))                        # no close
    rows.append(dict(rows[2], code="ZQVOL", volume=-5, open=None))           # a negative volume is no volume
    bars, counts = rb.parse_eod(body(rows), day, "fid", min_rows=1)
    syms = [b["symbol"] for b in bars]
    assert syms == ["ZQ000.US", "ZQ002.US", "ZQ003.US", "ZQVOL.US"]
    assert counts == {"rows_in": 9, "other_dates": 0, "rows_dropped": 2, "conflicts": 1, "rows_kept": 4}
    vol = bars[-1]
    assert vol["volume"] is None and vol["open"] is None and vol["fetch_id"] == "fid" and vol["session"] == day
    assert bars[0]["adj_close"] == 10.5 and bars[0]["close"] == 10.5


# B4 ------------------------------------------------------------------------------------------------
def test_b4_a_partial_day_is_refused():
    with pytest.raises(rb.Stop, match="thin"):
        rb.parse_eod(body(eod_rows("2026-12-17", 3)), "2026-12-17", "f", min_rows=4)
    assert rb.parse_eod(body(eod_rows("2026-12-17", 4)), "2026-12-17", "f", min_rows=4)[1]["rows_kept"] == 4
    assert rb.MIN_EOD_ROWS >= 4000


# B5 ------------------------------------------------------------------------------------------------
def test_b5_splits_and_dividends():
    day = "2026-12-17"
    splits = [{"code": "ZQA", "exchange": "US", "date": day, "split": "2.000000/1.000000"},
              {"code": "ZQB", "exchange": "US", "date": day, "split": "1/10"},
              {"code": "ZQC", "exchange": "US", "date": day, "split": "0/1"},
              {"code": "ZQD", "exchange": "US", "date": day, "split": "garbage"}]
    ev, counts = rb.parse_events(body(splits), day, "s", "splits")
    assert [(e["symbol"], e["kind"], e["split_new"], e["split_old"]) for e in ev] == \
        [("ZQA.US", "split", 2.0, 1.0), ("ZQB.US", "split", 1.0, 10.0)]
    assert counts["rows_dropped"] == 2 and json.loads(ev[0]["raw"])["split"] == "2.000000/1.000000"
    divs = [{"code": "ZQA", "date": day, "dividend": "0.25", "unadjustedValue": 0.5, "currency": "usd"},
            {"code": "ZQB", "date": day, "dividend": 0}]
    ev, counts = rb.parse_events(body(divs), day, "d", "dividends")
    assert [(e["symbol"], e["value"], e["unadjusted_value"], e["currency"]) for e in ev] == [("ZQA.US", .25, .5, "USD")]
    assert counts["rows_dropped"] == 1
    assert rb.parse_events(b"[]", day, "x", "dividends") == ([], {"rows_in": 0, "other_dates": 0, "rows_dropped": 0,
                                                                  "conflicts": 0, "rows_kept": 0})
    with pytest.raises(rb.Stop, match="date_mismatch"):
        rb.parse_events(body([dict(splits[0], date="2026-12-16")]), day, "s", "splits")


# B6 ------------------------------------------------------------------------------------------------
class _Resp(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def test_b6_the_provider_request_and_retries():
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
        raise urllib.error.HTTPError(req.full_url, 503, "x", {}, None)

    ans = rb.LiveSource("K", opener=dead, sleep=lambda s: None).bulk("eod", "2026-12-17")
    assert ans == {"status": "failed", "body": b"", "http": 503, "tries": 3}


# B7 ------------------------------------------------------------------------------------------------
def test_b7_write_order_and_the_manifest_last():
    src = FakeSource({"splits": [{"code": "ZQ001", "date": "2026-12-17", "split": "3/1"}],
                      "dividends": [{"code": "ZQ002", "date": "2026-12-17", "dividend": 0.1}]})
    rc, store, _ = go(source=src, first="2026-12-17")
    assert rc == 0 and store.created
    assert store.appends == [rb.TABLE_BODIES, rb.TABLE_BARS, rb.TABLE_EVENTS, rb.TABLE_MANIFEST]
    m, = store.tables[rb.TABLE_MANIFEST]
    bodies = {b["kind"]: b for b in store.tables[rb.TABLE_BODIES]}
    assert (m["session"], m["bars"], m["splits"], m["dividends"]) == ("2026-12-17", 6, 1, 1)
    assert m["eod_fetch_id"] == bodies["eod"]["fetch_id"] and m["eod_sha256"] == bodies["eod"]["answer_sha256"]
    assert all(b["status"] == "accepted" and b["body"] and len(b["answer_sha256"]) == 64 for b in bodies.values())
    core = {k: m[k] for k in ("session", "eod_fetch_id", "splits_fetch_id", "dividends_fetch_id", "eod_sha256",
                               "splits_sha256", "dividends_sha256", "bars", "splits", "dividends")}
    assert m["manifest_sha256"] == rb.sha(rb.canon(core).encode())
    assert {r["fetch_id"] for r in store.tables[rb.TABLE_BARS]} == {m["eod_fetch_id"]}


# B8 ------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("damage", ["bars", "events", "body"])
def test_b8_a_readback_that_differs_stops_before_the_manifest(damage):
    store = FakeStore()

    def corrupt(back):
        if damage == "bars":
            back["bars"] -= 1
        elif damage == "events":
            back["events"]["split"] = 1
        else:
            k = next(iter(back["bodies"]))
            back["bodies"][k] = (back["bodies"][k][0], 2)

    store.corrupt = corrupt
    with pytest.raises(rb.Stop):
        go(store=store, first="2026-12-17")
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
    rc, store, src = go(store=store, first="2026-12-17")                     # the next run reads it again
    assert rc == 0 and len(store.tables[rb.TABLE_MANIFEST]) == 1 and src.calls[0] == ("eod", "2026-12-17")


# B10 -----------------------------------------------------------------------------------------------
def test_b10_complete_sessions_are_not_read_again_and_two_manifests_stop():
    rc, store, src = go(first="2026-12-15")
    assert rc == 0 and [m["session"] for m in store.tables[rb.TABLE_MANIFEST]] == ["2026-12-15", "2026-12-16",
                                                                                   "2026-12-17"]
    rc, store, src = go(store=store, first="2026-12-15")
    assert rc == 0 and src.calls == []
    store.tables[rb.TABLE_MANIFEST].append(dict(store.tables[rb.TABLE_MANIFEST][0]))
    with pytest.raises(rb.Stop, match="more than one manifest"):
        go(store=store, first="2026-12-15")


def test_b10_max_sessions_bounds_a_backlog():
    rc, store, src = go(first="2026-12-01", max_sessions=2)
    assert [m["session"] for m in store.tables[rb.TABLE_MANIFEST]] == ["2026-12-01", "2026-12-02"]


# B11 -----------------------------------------------------------------------------------------------
def test_b11_a_look_writes_nothing_and_reads_the_latest_session():
    store = FakeStore(exists=False)
    rc, store, src = go(store=store, write=False, first="2026-12-01")
    assert rc == 0 and not store.created and store.appends == []
    assert {d for _k, d in src.calls} == {"2026-12-17"} and len(src.calls) == 3


# B12 -----------------------------------------------------------------------------------------------
def test_b12_the_providers_day():
    asked = []

    def budget(planned, part, today):
        asked.append(planned)
        return planned <= 700, f"{planned}"

    rc, store, src = go(first="2026-12-15", budget=budget)
    assert asked == [1000, 700] and [m["session"] for m in store.tables[rb.TABLE_MANIFEST]] == ["2026-12-15",
                                                                                              "2026-12-16"]
    rc, store, src = go(first="2026-12-15", budget=lambda p, s, t: (False, "no"))
    assert rc == 0 and src.calls == [] and store.tables[rb.TABLE_BODIES] == []


# B13 -----------------------------------------------------------------------------------------------
def test_b13_main(monkeypatch, capsys):
    monkeypatch.setenv("TFB_RESEARCH_BULK", "off")
    assert rb.main([]) == 0 and "off" in capsys.readouterr().err
    monkeypatch.setenv("TFB_RESEARCH_BULK", "on")
    monkeypatch.delenv("EODHD_API_KEY", raising=False)
    assert rb.main([]) == 2 and "EODHD_API_KEY is missing" in capsys.readouterr().err
    assert rb.main(["--first", "18-12-2026"], store=FakeStore(), source=FakeSource()) == 2
    assert rb.main(["--max-sessions", "0"], store=FakeStore(), source=FakeSource()) == 2

    class Boom(FakeStore):
        def manifests(self, first):
            raise RuntimeError("query failed for KEY123 https://eodhd.com/api?api_token=KEY123")

    monkeypatch.setenv("EODHD_API_KEY", "KEY123")
    assert rb.main(["--write"], store=Boom(), source=FakeSource(), now_fn=lambda: NOW) == 1
    err = capsys.readouterr().err
    assert "KEY123" not in err and "stopped:" in err and "at research_daily_bulk.py" in err
    monkeypatch.setenv("TFB_RESEARCH_BULK_SHARE", "0.9")
    assert rb.share() == rb.MAX_SHARE
    monkeypatch.setenv("TFB_RESEARCH_BULK_SHARE", "x")
    assert rb.share() == rb.DEFAULT_SHARE


# B14 -----------------------------------------------------------------------------------------------
def test_b14_log_pin_workflow_and_append_only(capsys):
    go(first="2026-12-16")
    err = capsys.readouterr().err
    assert "ZQ" not in err and "complete" in err
    src = (ROOT / "scripts" / "research_daily_bulk.py").read_text(encoding="utf-8")
    assert "WRITE_TRUNCATE" not in src and not re.search(r"\b(DELETE|TRUNCATE|MERGE|UPDATE)\s", src.split('"""', 2)[2])
    assert "research_stock_bars" not in src.split('"""', 2)[2]
    pins = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("research_daily_bulk", "%s", "research daily bulk")' % rb.__version__ in pins
    wf = (ROOT / ".github" / "workflows" / "research_daily_bulk.yml").read_text(encoding="utf-8")
    assert "scripts/research_daily_bulk.py" in wf and "TFB_RESEARCH_BULK_WRITE" in wf and "EODHD_API_KEY" in wf
    assert "--write" in wf and "secrets.EODHD_API_KEY" in wf
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "tests/test_research_daily_bulk.py" in ci
