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
    a, sha_ = run["run_attempt"], run["head_sha"]
    legs = [{"name": f"\U0001F680 Data Sync ({leg})", "status": "completed", "conclusion": "success", "run_attempt": a,
             "head_sha": sha_, "started_at": "2026-12-18T03:25:00Z", "completed_at": "2026-12-18T04:16:00Z"}
            for leg in ("core-pages", "global-markets", "mutual-funds")]
    return {"run": run, "jobs": legs + [{"name": ar.FINAL_JOB, "status": "completed", "conclusion": "success",
                                         "run_attempt": a, "head_sha": sha_}]}


def feed(page, run=SRC, state="OK", at="2026-12-18 07:14:00+03:00"):
    if page == "Global_Markets":
        return f"{state if state != 'OK' else 'PARTIAL_FRESH'} | cov=99.6 | run={run} | {at}"
    return f"{state} | run={run} | {at}"


PUBLISHED = {"Commodities_FX": 1, "Global_Markets": 6, "Market_Leaders": 2, "Mutual_Funds": 1}


def status(run=SRC, counts=None, **over):
    rows = [["Page", "Last Updated", "Status", "Message", "Endpoint", "HTTP Code", "Rows", "Columns", "ms", "Warnings",
             "", "Backend URL", "https://synthetic.invalid"]]
    for page in vb.PAGES:
        n = (counts or PUBLISHED)[page]
        rows.append([page, "2026-12-18 07:13:59+03:00", "OK", f"data=OK run={run}", "sheet", 200, n, 7, 1, 0, "",
                     vb.FEED_KEY % page, over.get(page, feed(page, run))])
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


def pf_g(receipt):
    return ar.surface("MY PORTFOLIO - DECISION", "Last run 2026-12-18 07:25:00 | status: ok | holdings 10", receipt)


def t10_g(receipt):
    return ar.surface("TOP 10 INVESTMENTS - DECISION", "Last run 2026-12-18 07:26:00 | status: ok | pool", receipt)


class World:
    def __init__(self):
        self.grids = {"_Status": status(), "Portfolio_Decision": pf_g(ar.verified(SRC)),
                      "Top_10_Investments": t10_g(ar.verified(SRC)), **pages()}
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
    w.grids["_Status"] = status(counts=dict(PUBLISHED, Commodities_FX=2))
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
    w.grids["Top_10_Investments"] = t10_g(ar.verified(str(int(SRC) - 1)))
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
    w.grids["_Status"] = [r[:11] + ["", ""] if r[11] == vb.FEED_KEY % "Mutual_Funds" else r for r in st]
    assert bind(w, wait_s=60)["reason"] == "unpublished"
    w = World()
    w.grids["_Status"] = status() + [["x"] + [""] * 10 + [vb.FEED_KEY % "Mutual_Funds", feed("Mutual_Funds")]]
    assert bind(w, wait_s=60)["reason"] == "unpublished"


def test_publication_that_appears_during_the_wait_is_accepted():
    w = World()
    good = w.grids["Top_10_Investments"]
    w.grids["Top_10_Investments"] = t10_g(ar.verified(str(int(SRC) - 1)))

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
                world.grids["Market_Leaders"][1] = row("ZQNEW.US")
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
    p = prov(run_started_at="2029-02-01T03:23:00Z")
    for j in p["jobs"][:3]:
        j.update(started_at="2029-02-01T03:25:00Z", completed_at="2029-02-01T04:16:00Z")
    w.prov = [p]
    res = bind(w)
    assert res["formation_close"] is None and "calendar" in res["evidence"]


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



# --------------------------------------------------------------------------- R1-R6 of the review of d0b4c415 (own)
def test_page_rows_must_match_what_the_sync_published():
    w = World()
    w.grids["_Status"] = status(counts=dict(PUBLISHED, Global_Markets=7))
    res = bind(w)
    assert res["reason"] == "unpublished" and "Global_Markets" in res["evidence"]["detail"]


def test_a_page_row_naming_another_run_or_not_written_is_not_published():
    for i, val in ((3, f"data=OK run={int(SRC) - 1}"), (2, "FAILED"), (1, "2026-12-18 07:13:59"), (6, "x")):
        w = World()
        r = next(x for x in w.grids["_Status"] if x[0] == "Market_Leaders")
        r[i] = val
        assert bind(w, wait_s=60)["reason"] == "unpublished", (i, val)


def test_a_writer_leg_missing_from_attempt_one_is_unpublished_and_from_a_rerun_ambiguous():
    w = World()
    w.prov[0]["jobs"] = [j for j in w.prov[0]["jobs"] if "mutual-funds" not in j["name"]]
    assert bind(w)["reason"] == "unpublished"
    w = World()
    w.prov = [prov(run_attempt=2)]
    w.prov[0]["jobs"][0]["run_attempt"] = 1
    assert bind(w, attempt=2)["reason"] == "ambiguous_attempt"


def test_the_two_sweeps_are_a_minute_apart_and_the_evidence_is_read_between_them():
    w = World()
    res = bind(w)
    first = max(p["read_ended"] for p in res["pages"] if p["read_no"] == 1)
    second = min(p["read_started"] for p in res["pages"] if p["read_no"] == 2)
    assert second - first >= dt.timedelta(seconds=vb.SWEEP_GAP_S)
    i = w.reads.index("Mutual_Funds")
    assert "_Status" in w.reads[i + 1:i + 4]


def test_readback_normalises_rest_text_by_type_and_requires_every_field():
    rows = [{"binding_id": "v6b-" + "0" * 24, "page": "P", "read_no": 1, "read_started": "2026-12-18T04:45:00Z",
             "read_ended": "2026-12-18T04:45:01Z", "row_count": 3, "header_sha256": "h", "grid_sha256": "g"}]
    wire = [dict(rows[0], read_no="1", row_count="3", read_started="2026-12-18T04:45:00.000000Z")]
    assert vb.digest_rows(wire, vb.TABLE_PAGES) == vb.digest_rows(rows, vb.TABLE_PAGES)
    with pytest.raises(vb.Stop):
        vb.digest_rows([{k: v for k, v in rows[0].items() if k != "grid_sha256"}], vb.TABLE_PAGES)
    assert vb._norm("true", "BOOLEAN") is True and vb._norm("false", "BOOLEAN") is False
    with pytest.raises(vb.Stop):
        vb._norm("yes", "BOOLEAN")
    with pytest.raises(vb.Stop):
        vb._norm(True, "INTEGER")


def test_listed_runs_pages_until_thirty_hours_back():
    now = START + dt.timedelta(hours=2)
    calls = []

    def gh(path):
        calls.append(path)
        page = int(path.rsplit("page=", 1)[1])
        t = (now - dt.timedelta(hours=page * 12)).strftime("%Y-%m-%dT%H:%M:%SZ")
        return {"workflow_runs": [{"id": page * 1000 + i, "run_started_at": t} for i in range(100)]}
    got = vb.listed_runs(gh, now)
    assert len(calls) == 3 and len(got) == 300                 # 12 h, 24 h, then 36 h ends it


@pytest.mark.parametrize("fault", ["duplicate_leg", "other_head", "before_run", "inverted"])
def test_a_writer_leg_must_be_one_job_of_this_head_inside_the_run(fault):
    w = World()
    jobs = w.prov[0]["jobs"]
    if fault == "duplicate_leg":
        jobs.insert(0, dict(jobs[1]))
    elif fault == "other_head":
        jobs[1]["head_sha"] = "b" * 40
    elif fault == "before_run":
        jobs[1]["started_at"] = "2026-12-18T03:00:00Z"
    else:
        jobs[1]["completed_at"] = "2026-12-18T03:20:00Z"
    assert bind(w)["reason"] == "unpublished"


def test_an_offsetless_stamp_is_refused_even_inside_the_interval():
    w = World()
    w.grids["_Status"] = status(**{"Market_Leaders": feed("Market_Leaders", at="2026-12-18 04:14:00")})
    assert bind(w, wait_s=60)["reason"] == "unpublished"


def test_a_stamp_in_the_future_is_refused_even_inside_a_long_writer_interval():
    w = World()
    for j in w.prov[0]["jobs"][:3]:
        j["completed_at"] = "2026-12-18T09:00:00Z"
    w.grids["_Status"] = status(**{"Market_Leaders": feed("Market_Leaders", at="2026-12-18 08:30:00+03:00")})
    assert bind(w)["reason"] == "unpublished"                         # 05:30 UTC; the binding runs at about 04:53


def test_a_required_header_twice_is_refused():
    w = World()
    for page in vb.PAGES:
        w.grids[page][0] = w.grids[page][0] + ["Symbol"]
    assert bind(w)["reason"] == "unpublished"


def test_the_catch_up_retries_transient_failures_and_does_not_wait(monkeypatch, tmp_path):
    monkeypatch.setenv("TFB_BQ_PROJECT", "p")
    monkeypatch.setenv("DEFAULT_SPREADSHEET_ID", "s")
    monkeypatch.setenv(vb.GATE, "on")
    sqls, waits = [], []
    monkeypatch.setattr(vb.asd, "ensure_table", lambda *a, **k: None)
    monkeypatch.setattr(vb, "publish", lambda *a, **k: "synthetic")
    real = vb.bind

    def spy(*a, **k):
        waits.append(k["wait_s"])
        return real(*a, **k)
    monkeypatch.setattr(vb, "bind", spy)
    w = World()
    run = dict(w.prov[0]["run"])

    def rq(sql):
        sqls.append(sql)
        return []
    deps = {"read": w.read, "now": w.now, "sleep": w.sleep, "provenance": w.provenance, "inflight": w.inflight,
            "rq": rq, "github": lambda path: {"workflow_runs": [run]}}
    assert vb.main(["--trigger", "schedule", "--write", "--out", str(tmp_path / "o.json")], session=object(),
                   deps=deps) == 0
    assert waits == [0] and "reason NOT IN ('writer_active', 'read_failed')" in sqls[0]


# --------------------------------------------------------------------------- round 3 of the review (own)
@pytest.mark.parametrize("text,ok", [("2026-12-18 07:14:00+03:00", True), ("2026-12-18 07:14:00+02:60", False),
                                     ("2026-12-18 07:14:00+15:00", False), ("2026-12-18 07:14:00-05:00", True),
                                     ("2026-12-18T07:14:00+03:00", False), ("2026-12-18 07:14+03:00", False)])
def test_strict_time(text, ok):
    assert (vb.strict_time(text) is not None) is ok


@pytest.mark.parametrize("col_c,ok", [("SUCCESS", True), ("OK", True), ("PARTIAL_FRESH", True), ("SKIPPED", False),
                                      ("FAILED", False), ("UNPROVEN", False)])
def test_a_page_row_status_uses_the_producers_own_vocabulary(col_c, ok):
    w = World()
    next(x for x in w.grids["_Status"] if x[0] == "Mutual_Funds")[2] = col_c
    assert (bind(w, wait_s=60)["publication_verified"] is True) is ok


@pytest.mark.parametrize("when", ["2026-12-18 06:20:00", "2026-12-18 09:00:00"])    # before the writers; future
def test_a_cockpit_rendered_outside_the_attempt_is_not_this_runs(when):
    w = World()
    w.grids["Portfolio_Decision"] = ar.surface("MY PORTFOLIO - DECISION", f"Last run {when} | status: ok",
                                               ar.verified(SRC))
    assert bind(w)["reason"] == "unpublished"


def test_the_header_must_be_as_wide_as_the_sync_published():
    w = World()
    w.grids["Global_Markets"][0] = w.grids["Global_Markets"][0] + ["Extra"]
    assert bind(w)["reason"] == "unpublished"


def test_the_manifest_commits_to_the_publication_evidence_and_writers():
    w = World()
    res = bind(w)
    m = json.loads(vb.rows_of(res, code_sha="c" * 40, recorded=w.now())[vb.TABLE_RUNS][0]["manifest"])
    ev = m["evidence"]
    assert len(ev["publication_sha256"]) == 64 and set(ev["writers"]) == {"core-pages", "global-markets", "mutual-funds"}
    assert set(ev["cockpits"]) == {"Portfolio_Decision", "Top_10_Investments"}


def test_on_a_rerun_an_earlier_cockpit_render_is_ambiguous_not_unpublished():
    w = World()
    w.prov = [prov(run_attempt=2)]
    assert bind(w, attempt=2)["publication_verified"] is True                     # control: rendered this attempt
    w = World()
    w.prov = [prov(run_attempt=2)]
    w.grids["Top_10_Investments"] = ar.surface("TOP 10 INVESTMENTS - DECISION",
                                               "Last run 2026-12-17 07:26:00 | status: ok", ar.verified(SRC))
    assert bind(w, attempt=2)["reason"] == "ambiguous_attempt"


@pytest.mark.parametrize("tab,head", [("Portfolio_Decision", "MY PORTFOLIO - DECISION"),
                                      ("Top_10_Investments", "TOP 10 INVESTMENTS - DECISION")])
@pytest.mark.parametrize("at_read", [2, 3])                              # between the sweeps; on the final read
def test_a_cockpit_clock_that_moves_during_the_reads_is_unstable(tab, head, at_read):
    w = World()
    seen = {"n": 0}

    def move(world, read_tab):
        if read_tab == tab:
            seen["n"] += 1
            if seen["n"] == at_read:
                world.grids[tab] = ar.surface(head, "Last run 2026-12-18 07:40:00 | status: ok", ar.verified(SRC))
    w.on_read = move
    assert bind(w)["reason"] == "unstable"
