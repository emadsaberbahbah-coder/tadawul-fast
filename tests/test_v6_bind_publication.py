"""v6_bind_publication 1.0.0 (B1, diagnostic): publication evidence for one production sync. Offline; every
identifier is synthetic."""
from __future__ import annotations

import copy
import datetime as dt
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
for p in (str(ROOT), str(ROOT / "scripts"), str(ROOT / "tests")):
    if p not in sys.path:
        sys.path.insert(0, p)

import scripts.v6_bind_publication as vb  # noqa: E402
import test_await_cockpit_receipts as ar  # noqa: E402

SRC = ar.SOURCE
UTC = dt.timezone.utc
START = dt.datetime(2026, 12, 18, 3, 23, tzinfo=UTC)
HEADER = ["Symbol", "Asset Class", "Overall Score", "Scoring Schema Version", "Scoring Reco Source",
          "Last Updated (UTC)", "Warnings"]
FULL = "acquisition_status:success"


def prov(**chg):
    run = {"id": int(SRC), "path": ".github/workflows/daily_sync.yml", "head_branch": "main", "event": "schedule",
           "status": "completed", "conclusion": "success", "run_attempt": 1, "head_sha": "a" * 40,
           "run_started_at": "2026-12-18T03:23:00Z"}
    run.update(chg)
    return {"run": run, "jobs": [{"name": ar.FINAL_JOB, "status": "completed", "conclusion": "success"}]}


def feed(page, run=SRC, state="OK", at="2026-12-18 07:14:00+03:00"):
    if page == "Global_Markets":
        return f"{state if state != 'OK' else 'PARTIAL_FRESH'} | cov=99.6 | run={run} | {at}"
    return f"{state} | run={run} | {at}"


def status(run=SRC, **over):
    rows = [[""] * 11 + ["Backend URL", "https://synthetic.invalid"]]
    for page in vb.PAGES:
        rows.append([""] * 11 + [vb.FEED_KEY % page, over.get(page, feed(page, run))])
    return rows


def row(sym, cls="EQUITY", score="61", ver="5.12.0", upd="2026-12-18 03:40:00", warn=FULL):
    return [sym, cls, score, ver, "scoring.py v" + ver, upd, warn]


def pages():
    return {"Commodities_FX": [HEADER, row("ZQGLD.US", "FUTURE")],
            "Global_Markets": [HEADER, row("ZQAAA.US"), row("ZQBBB.US", upd="2026-12-17 20:00:00"),
                               row("ZQCCC.US", warn="acquisition_status:preserved"), row("ZQDDD.US", ver="5.11.0"),
                               row("ZQEEE.US", score="70"), [], row("ZQFFF.SR")],
            "Market_Leaders": [HEADER, row("ZQEEE.US", score="88"), row("ZQGGG.US", upd="")],
            "Mutual_Funds": [HEADER, row("ZQFND.US", "MUTUALFUND")]}


class World:
    def __init__(self):
        self.grids = {"_Status": status(), "Portfolio_Decision": ar.pf(ar.verified(SRC)),
                      "Top_10_Investments": ar.t10(ar.verified(SRC)), **pages()}
        self.t = START + dt.timedelta(hours=1, minutes=30)
        self.prov = [prov()]
        self.busy = []
        self.reads = []
        self.on_read = None

    def now(self):
        self.t += dt.timedelta(seconds=1)
        return self.t

    def sleep(self, s):
        self.t += dt.timedelta(seconds=s)

    def read(self, tab):
        self.reads.append(tab)
        if self.on_read:
            self.on_read(self, tab)
        return copy.deepcopy(self.grids[tab])

    def provenance(self, source):
        return copy.deepcopy(self.prov[0] if len(self.prov) == 1 else self.prov.pop(0))

    def inflight(self):
        return list(self.busy)


def bind(w, attempt=1, **kw):
    return vb.bind(SRC, attempt, trigger="dispatch", provenance=w.provenance, inflight=w.inflight, read=w.read,
                   now=w.now, sleep=w.sleep, **kw)


# --------------------------------------------------------------------------- the published case
def test_a_published_sync_is_bound_as_diagnostic_evidence_only():
    w = World()
    res = bind(w)
    assert res["publication_verified"] is True and res["scorer_verified"] is None
    assert res["common_vintage_verified"] is None and res["bound"] is False
    assert res["reason"] == "producer_receipts_unavailable"
    assert res["formation_date"] == "2026-12-17" and res["formation_close"] == dt.datetime(2026, 12, 17, 21, tzinfo=UTC)
    assert res["deadline"] == dt.datetime(2026, 12, 18, 12, 30, tzinfo=UTC)
    assert res["publication_at"] == dt.datetime(2026, 12, 18, 4, 14, tzinfo=UTC)
    assert len(res["pages"]) == 8 and {p["read_no"] for p in res["pages"]} == {1, 2}
    rec = res["evidence"]["reconcile"]
    assert rec["rows"] == 10 and rec["symbols"] == 9 and rec["duplicates"] == 1
    assert rec["conflicts"]["overall_score"] == 1 and rec["conflicts"]["asset_class"] == 0
    d = res["diagnostics"]
    assert d["us_equities"] == 6                                     # AAA BBB CCC DDD EEE(GM) GGG
    assert d["full_run"] == 5 and d["preserved"] == 1 and d["pinned_scorer"] == 5
    assert d["updated_unreadable"] == 1 and d["updated_after_close"] == 4
    assert d["eligible_vintage"] == 2                                # AAA and EEE: after close, in window, full, pinned
    assert d["publication_latency_min"] == pytest.approx(434.0) and d["minutes_left_at_binding"] > 0


def test_the_kept_duplicate_is_the_first_by_page_order_never_the_one_that_qualifies():
    w = World()
    w.grids["Global_Markets"][5] = row("ZQEEE.US", warn="acquisition_status:preserved")   # the first copy fails
    res = bind(w)
    kept = [r for r in res["rows"] if r["symbol"] == "ZQEEE.US" and r["kept"]]
    dup = [r for r in res["rows"] if r["symbol"] == "ZQEEE.US" and not r["kept"]]
    assert kept[0]["page"] == "Global_Markets" and dup[0]["duplicate_of"] == ("Global_Markets", 6)
    assert res["diagnostics"]["eligible_vintage"] == 1


def test_duplicates_are_reconciled_before_any_asset_class_filter():
    w = World()
    w.grids["Commodities_FX"].append(row("ZQAAA.US", "FUTURE"))   # an earlier page lists it as another class
    res = bind(w)
    assert res["evidence"]["reconcile"]["conflicts"]["asset_class"] == 1
    kept = [r for r in res["rows"] if r["symbol"] == "ZQAAA.US" and r["kept"]][0]
    assert kept["page"] == "Commodities_FX" and res["diagnostics"]["us_equities"] == 5


# --------------------------------------------------------------------------- not published
def test_a_newer_run_supersedes():
    w = World()
    w.grids["_Status"] = status(**{"Mutual_Funds": feed("Mutual_Funds", str(int(SRC) + 5))})
    res = bind(w)
    assert res["reason"] == "superseded" and res["publication_verified"] is False and not res["pages"]


def test_pending_receipts_wait_then_end_unpublished_without_reading_pages():
    w = World()
    w.grids["Top_10_Investments"] = ar.t10(ar.verified(str(int(SRC) - 1)))
    res = bind(w, wait_s=300)
    assert res["reason"] == "unpublished" and res["publication_verified"] is False
    assert not any(t in vb.PAGES for t in w.reads)


@pytest.mark.parametrize("state", ["FAILED", "STALE", ""])
def test_a_page_whose_feed_line_is_not_written_is_not_published(state):
    w = World()
    w.grids["_Status"] = status(**{"Market_Leaders": feed("Market_Leaders", state=state)})
    res = bind(w, wait_s=120)
    assert res["reason"] == "unpublished" and "Market_Leaders" in res["evidence"]["detail"]


def test_a_missing_or_duplicated_feed_line_is_not_published():
    w = World()
    st = status()
    w.grids["_Status"] = [r for r in st if r[11] != vb.FEED_KEY % "Mutual_Funds"]
    assert bind(w, wait_s=60)["reason"] == "unpublished"
    w = World()
    w.grids["_Status"] = status() + [[""] * 11 + [vb.FEED_KEY % "Mutual_Funds", feed("Mutual_Funds")]]
    assert bind(w, wait_s=60)["reason"] == "unpublished"


def test_publication_that_appears_during_the_wait_is_accepted():
    w = World()
    good = w.grids["Top_10_Investments"]
    w.grids["Top_10_Investments"] = ar.t10(ar.verified(str(int(SRC) - 1)))

    def later(world, tab):
        if world.t > START + dt.timedelta(hours=1, minutes=33):
            world.grids["Top_10_Investments"] = good
    w.on_read = later
    res = bind(w, wait_s=900)
    assert res["publication_verified"] is True


def test_pages_that_change_between_reads_are_unstable():
    w = World()
    n = {"c": 0}

    def change(world, tab):
        if tab == "Market_Leaders":
            n["c"] += 1
            if n["c"] == 2:
                world.grids["Market_Leaders"].append(row("ZQNEW.US"))
    w.on_read = change
    res = bind(w)
    assert res["reason"] == "unstable" and res["publication_verified"] is False


def test_a_feed_line_that_changes_during_the_reads_is_unstable():
    w = World()

    def change(world, tab):
        if tab == "Mutual_Funds":
            world.grids["_Status"] = status(**{"Market_Leaders": feed("Market_Leaders", at="2026-12-18 07:20:00+03:00")})
    w.on_read = change
    assert bind(w)["reason"] == "unstable"


def test_a_writer_in_flight_is_not_evaluated():
    w = World()
    w.busy = [{"id": 1}]
    res = bind(w)
    assert res["reason"] == "writer_active" and res["publication_verified"] is None
    w = World()
    w.inflight = lambda: (_ for _ in ()).throw(RuntimeError("api"))
    assert bind(w)["reason"] == "writer_active"


def test_attempts_must_be_unambiguous():
    w = World()
    w.prov = [prov(run_attempt=2)]
    assert bind(w, attempt=1)["reason"] == "ambiguous_attempt"
    w = World()
    w.prov = [prov(), prov(run_attempt=2)]                           # re-attempted during the binding
    assert bind(w)["reason"] == "ambiguous_attempt"


@pytest.mark.parametrize("chg,reason", [
    ({"head_branch": "dev"}, "identity_refused"), ({"event": "push"}, "identity_refused"),
    ({"conclusion": "failure"}, "unpublished"), ({"run_started_at": None}, "identity_refused"),
    ({"head_sha": "xyz"}, "identity_refused"),
])
def test_identity(chg, reason):
    w = World()
    w.prov = [prov(**chg)]
    res = bind(w)
    assert res["reason"] == reason and res["publication_verified"] is False and not w.reads


def test_a_failed_final_job_is_not_published():
    w = World()
    p = prov()
    p["jobs"][0]["conclusion"] = "failure"
    w.prov = [p]
    assert bind(w)["reason"] == "unpublished"


def test_a_read_fault_is_recorded_not_evaluated():
    w = World()

    def boom(world, tab):
        if tab == "Global_Markets":
            raise TimeoutError("read")
    w.on_read = boom
    res = bind(w)
    assert res["reason"] == "read_failed" and res["publication_verified"] is None


# --------------------------------------------------------------------------- the calendar
def test_formation_close_uses_early_closes_and_holidays():
    cal = vb.load_calendar()
    day, close, deadline = vb.formation_of(dt.datetime(2026, 12, 25, 3, 0, tzinfo=UTC), cal)
    assert day == "2026-12-24" and close == dt.datetime(2026, 12, 24, 18, tzinfo=UTC)          # 13:00 New York
    assert deadline == dt.datetime(2026, 12, 28, 12, 30, tzinfo=UTC)                           # Christmas, weekend
    day, close, deadline = vb.formation_of(dt.datetime(2027, 1, 1, 3, 23, tzinfo=UTC), cal)
    assert day == "2026-12-31" and close == dt.datetime(2026, 12, 31, 21, tzinfo=UTC)
    assert deadline == dt.datetime(2027, 1, 4, 12, 30, tzinfo=UTC)
    day, close, _ = vb.formation_of(dt.datetime(2026, 12, 18, 20, 59, tzinfo=UTC), cal)
    assert day == "2026-12-17"                                                                 # before the close
    with pytest.raises(ValueError):
        vb.formation_of(dt.datetime(2025, 6, 2, 3, 0, tzinfo=UTC), cal)


def test_outside_the_calendar_the_binding_records_no_formation():
    w = World()
    w.prov = [prov(run_started_at="2029-02-01T03:23:00Z")]
    res = bind(w)
    assert res["formation_close"] is None and "calendar" in res["evidence"]
    assert res["diagnostics"]["updated_after_close"] == 0 and res["diagnostics"]["eligible_vintage"] == 0


@pytest.mark.parametrize("text,want", [
    ("2026-12-18 03:40:00", dt.datetime(2026, 12, 18, 3, 40, tzinfo=UTC)),
    ("2026-12-18T03:40:00Z", dt.datetime(2026, 12, 18, 3, 40, tzinfo=UTC)),
    ("2026-12-18 06:40:00+03:00", dt.datetime(2026, 12, 18, 3, 40, tzinfo=UTC)),
    ("2026-12-18 3:40", dt.datetime(2026, 12, 18, 3, 40, tzinfo=UTC)),
    ("18/12/2026", None), ("", None), (None, None),
])
def test_parse_time(text, want):
    assert vb.parse_time(text) == want


@pytest.mark.parametrize("warn,why", [
    (FULL, None), ("acquisition_status:preserved", "preserved"), ("x:y; intraday_quote_at:1", "preserved"),
    ("acquisition_status:success;acquisition_status:partial", "not_full_run"), ("", "not_full_run"),
])
def test_row_run(warn, why):
    assert vb.row_run(warn) == why


# --------------------------------------------------------------------------- the rows written
class Store:
    def __init__(self):
        self.t = {}

    def load(self, session, project, dataset, location, table, day, rows, run_id, schema=None, disposition=None):
        assert disposition == "WRITE_APPEND" and schema == vb.SCHEMAS[table]
        self.t.setdefault(table, []).extend(copy.deepcopy(rows))

    def rq(self, sql):
        table = sql.split("`p.d.")[1].split("`")[0]
        bid = sql.split("binding_id = '")[1].split("'")[0]
        return [{k: v for k, v in r.items() if k != "recorded_at"} for r in self.t.get(table, []) if r["binding_id"] == bid]


def test_rows_are_written_rows_first_run_last_and_read_back():
    w = World()
    res = bind(w)
    tables = vb.rows_of(res, code_sha="c" * 40, recorded=w.now())
    s = Store()
    bid = vb.publish(None, "p", "d", "US", tables, s.rq, s.load)
    assert bid == tables[vb.TABLE_RUNS][0]["binding_id"] and bid.startswith("v6b-")
    assert len(s.t[vb.TABLE_ROWS]) == 10 and len(s.t[vb.TABLE_PAGES]) == 8 and len(s.t[vb.TABLE_RUNS]) == 1
    run = s.t[vb.TABLE_RUNS][0]
    m = json.loads(run["manifest"])
    assert vb.hashlib.sha256(run["manifest"].encode()).hexdigest() == run["manifest_sha256"]
    assert m["flags"] == {"publication_verified": True, "scorer_verified": None, "common_vintage_verified": None,
                          "bound": False} and m["contract"] == vb.CONTRACT
    assert run["bound"] is False and run["scorer_verified"] is None
    assert vb.publish(None, "p", "d", "US", tables, s.rq, s.load) == bid and len(s.t[vb.TABLE_RUNS]) == 1


def test_a_failed_binding_is_recorded_with_its_reason_and_no_rows():
    w = World()
    w.grids["_Status"] = status(**{"Mutual_Funds": feed("Mutual_Funds", str(int(SRC) + 5))})
    tables = vb.rows_of(bind(w), code_sha="c" * 40, recorded=w.now())
    s = Store()
    vb.publish(None, "p", "d", "US", tables, s.rq, s.load)
    assert vb.TABLE_ROWS not in s.t and s.t[vb.TABLE_RUNS][0]["reason"] == "superseded"
    assert s.t[vb.TABLE_RUNS][0]["publication_verified"] is False


def test_a_readback_that_differs_stops_before_the_run_row():
    w = World()
    tables = vb.rows_of(bind(w), code_sha="c" * 40, recorded=w.now())
    s = Store()
    orig = s.load

    def lossy(*a, **k):
        orig(*a, **k)
        if a[4] == vb.TABLE_ROWS:
            s.t[vb.TABLE_ROWS].pop()
    with pytest.raises(vb.Stop):
        vb.publish(None, "p", "d", "US", tables, s.rq, lossy)
    assert vb.TABLE_RUNS not in s.t


def test_readback_sql_refuses_what_it_does_not_make():
    with pytest.raises(vb.Stop):
        vb.sql_readback("p", "d", vb.TABLE_RUNS, "x'; DROP")
    with pytest.raises(vb.Stop):
        vb.sql_readback("p", "d", "other", "v6b-" + "0" * 24)


# --------------------------------------------------------------------------- main and the catch-up
def test_automated_runs_need_the_gate(monkeypatch, tmp_path):
    monkeypatch.delenv(vb.GATE, raising=False)
    assert vb.main(["--trigger", "workflow_run", "--out", str(tmp_path / "o.json")]) == 0


def test_a_named_run_needs_its_attempt(monkeypatch, tmp_path):
    monkeypatch.setenv("TFB_BQ_PROJECT", "p")
    monkeypatch.setenv("DEFAULT_SPREADSHEET_ID", "s")
    assert vb.main(["--run-id", SRC, "--out", str(tmp_path / "o.json")], session=object()) == 1


def test_main_binds_a_named_run_read_only(monkeypatch, tmp_path, capsys):
    monkeypatch.setenv("TFB_BQ_PROJECT", "p")
    monkeypatch.setenv("DEFAULT_SPREADSHEET_ID", "s")
    w = World()
    deps = {"read": w.read, "now": w.now, "sleep": w.sleep, "provenance": w.provenance, "inflight": w.inflight,
            "rq": lambda sql: pytest.fail("a read-only run reads no table")}
    out = tmp_path / "o.json"
    assert vb.main(["--run-id", SRC, "--run-attempt", "1", "--out", str(out)], session=object(), deps=deps) == 0
    rep = json.loads(out.read_text())
    assert rep[0]["published"] is True and "written" not in rep[0]
    log = capsys.readouterr().out
    assert "ZQ" not in log and "binding_id" in log


def test_missed_runs_picks_recent_successful_unbound_syncs():
    now = START + dt.timedelta(hours=5)
    runs = [{"id": 1, "run_attempt": 1, "conclusion": "success", "event": "schedule", "run_started_at": "2026-12-18T03:23:00Z"},
            {"id": 2, "run_attempt": 2, "conclusion": "success", "event": "workflow_dispatch", "run_started_at": "2026-12-17T20:00:00Z"},
            {"id": 3, "run_attempt": 1, "conclusion": "failure", "event": "schedule", "run_started_at": "2026-12-18T01:00:00Z"},
            {"id": 4, "run_attempt": 1, "conclusion": "success", "event": "push", "run_started_at": "2026-12-18T01:00:00Z"},
            {"id": 5, "run_attempt": 1, "conclusion": "success", "event": "schedule", "run_started_at": "2026-12-15T01:00:00Z"},
            {"id": 6, "run_attempt": 1, "conclusion": "success", "event": "schedule", "run_started_at": "2026-12-18T02:00:00Z"}]
    assert vb.missed_runs(lambda: runs, {("6", 1)}, now) == [("1", 1), ("2", 2)]


# --------------------------------------------------------------------------- isolated guards
def test_a_feed_line_naming_an_older_run_is_still_pending():
    w = World()
    w.grids["_Status"] = status(**{"Market_Leaders": feed("Market_Leaders", str(int(SRC) - 1))})
    assert bind(w, wait_s=60)["reason"] == "unpublished"


def test_a_writer_seen_only_before_or_only_after_the_reads_stops_the_binding():
    w = World()
    seen = {"n": 0}

    def first_only():
        seen["n"] += 1
        return [{"id": 1}] if seen["n"] == 1 else []
    w.inflight = first_only
    assert bind(w)["reason"] == "writer_active"
    w = World()
    seen = {"n": 0}

    def second_only():
        seen["n"] += 1
        return [{"id": 1}] if seen["n"] == 2 else []
    w.inflight = second_only
    res = bind(w)
    assert res["reason"] == "writer_active" and "during the reads" in res["evidence"]["detail"]


def _r(upd, warn=FULL, ver="5.12.0", page="Global_Markets"):
    rec = {"Symbol": "ZQAAA.US", "Asset Class": "EQUITY", "Overall Score": "1", "Scoring Schema Version": ver,
           "Scoring Reco Source": "scoring.py v" + ver, "Last Updated (UTC)": upd, "Warnings": warn}
    return {"page": page, "kept": True, "symbol": "ZQAAA.US", "asset_class": "EQUITY", "rec": rec}


def test_eligible_vintage_needs_after_close_inside_the_run_window_full_run_and_pinned():
    close = dt.datetime(2026, 12, 17, 21, tzinfo=UTC)
    started = dt.datetime(2026, 12, 17, 20, 30, tzinfo=UTC)               # a run that began before the close
    pub = {"Global_Markets": dt.datetime(2026, 12, 18, 4, 14, tzinfo=UTC)}
    go = lambda rows: vb.diagnostics(rows, started=started, close=close, published=pub, deadline=None,  # noqa: E731
                                     bound_at=close)
    assert go([_r("2026-12-18 03:40:00")])["eligible_vintage"] == 1
    assert go([_r("2026-12-17 20:45:00")])["eligible_vintage"] == 0       # inside the run, before the close
    assert go([_r("2026-12-18 05:00:00")])["eligible_vintage"] == 0       # after the close, after publication
    assert go([_r("2026-12-18 03:40:00", warn="acquisition_status:preserved")])["eligible_vintage"] == 0
    assert go([_r("2026-12-18 03:40:00", ver="5.11.0")])["eligible_vintage"] == 0
    assert go([_r("2026-12-18 03:40:00", page="Market_Leaders")])["eligible_vintage"] == 0   # page unpublished
    d = go([_r("2026-12-17 20:45:00"), _r("2026-12-18 05:00:00")])
    assert d["updated_after_close"] == 1 and d["updated_in_run_window"] == 1


def test_a_readback_with_the_same_count_but_other_values_stops():
    w = World()
    tables = vb.rows_of(bind(w), code_sha="c" * 40, recorded=w.now())
    s = Store()
    orig = s.load

    def altered(*a, **k):
        orig(*a, **k)
        if a[4] == vb.TABLE_PAGES:
            s.t[vb.TABLE_PAGES][0]["grid_sha256"] = "0" * 64
    with pytest.raises(vb.Stop):
        vb.publish(None, "p", "d", "US", tables, s.rq, altered)
    assert vb.TABLE_RUNS not in s.t


def test_a_row_updated_after_the_close_but_before_the_run_started_is_not_this_runs():
    close = dt.datetime(2026, 12, 17, 21, tzinfo=UTC)
    pub = {"Global_Markets": dt.datetime(2026, 12, 18, 4, 14, tzinfo=UTC)}
    d = vb.diagnostics([_r("2026-12-18 01:00:00")], started=START, close=close, published=pub, deadline=None,
                       bound_at=close)
    assert d["updated_after_close"] == 1 and d["updated_in_run_window"] == 0 and d["eligible_vintage"] == 0
