"""Offline B1 review for d0b4c415. Put this file in tests/ and run pytest on it.

All names, times, jobs, receipts and archives here are synthetic. The miniature
market grids exercise publication identity, never the real coverage threshold.
No credentials, live API, real workbook or database are used.
"""
from __future__ import annotations

import copy
import datetime as dt
import json
import re
import runpy
import sys
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest

ROOT = Path(__file__).resolve().parents[1]
for directory in (ROOT, ROOT / "scripts", ROOT / "tests"):
    if str(directory) not in sys.path:
        sys.path.insert(0, str(directory))

import scripts.v6_bind_publication as vb  # noqa: E402

SRC = "41000000001"
SHA = "a" * 40
REPO = "emadsaberbahbah-coder/tadawul-fast"
GM = "Global_Markets"
PF, TOP = "Portfolio_Decision", "Top_10_Investments"
STAMP = "2026-12-18 07:14:00+03:00"
WRITERS = ("core-pages", "global-markets", "mutual-funds")
HEADER = ["Symbol", "Asset Class", "Overall Score", "Scoring Schema Version",
          "Scoring Reco Source", "Last Updated (UTC)", "Warnings"]


def provenance(attempt=1):
    run = dict(id=int(SRC), path=".github/workflows/daily_sync.yml", head_branch="main",
               event="workflow_dispatch", status="completed", conclusion="success",
               run_attempt=attempt, head_sha=SHA, run_started_at="2026-12-18T03:23:00Z",
               updated_at="2026-12-18T04:36:00Z", repository={"full_name": REPO},
               head_repository={"full_name": REPO}, inputs={"run_mode": "full_sync"})
    names = [f"🚀 Data Sync ({leg})" for leg in WRITERS] + ["🛡️ Verify final decision publication"]
    jobs = [dict(name=name, id=100 + i, run_id=int(SRC), run_attempt=attempt,
                 status="completed", conclusion="success", head_sha=SHA,
                 started_at="2026-12-18T03:25:00Z" if i < 3 else "2026-12-18T04:18:00Z",
                 completed_at="2026-12-18T04:16:00Z" if i < 3 else "2026-12-18T04:35:00Z")
            for i, name in enumerate(names)]
    return {"run": run, "jobs": jobs}


def market_row(i):
    return [f"ZQ{i:03d}.US", "EQUITY", 64, "5.12.0", "scoring.py v5.12.0",
            "2026-12-18 03:40:00", "acquisition_status:success"]


class World:
    def __init__(self, attempt=1):
        self.t = dt.datetime(2026, 12, 18, 4, 45, tzinfo=dt.timezone.utc)
        self.proof = provenance(attempt)
        self.attempt = attempt
        self.reads = []
        self.grids = {}
        header = ["Page", "Last Updated", "Status", "Message", "Endpoint", "HTTP Code",
                  "Rows", "Columns", "Duration ms", "Warnings", "", "Backend URL", "https://test.invalid"]
        self.grids["_Status"] = [header]
        for i, page in enumerate(vb.PAGES):
            self.grids[page] = [HEADER[:], market_row(2*i), market_row(2*i+1)]
            self.grids["_Status"].append(
                [page, "2026-12-18 07:13:59+03:00", "OK", f"data=OK run={SRC}", "sheet", 200,
                 2, len(HEADER), 1, 0, "", f"TFB Feed {page}", f"OK | cov=100.0 | run={SRC} | {STAMP}"])
        for tab in (PF, TOP):
            status = "Last run 2026-12-18 07:25:00 | status: ok"
            if tab == TOP:
                status += " | sheets pool 8 rows [" + ", ".join(f"{p} 2/2" for p in vb.PAGES) + "] (full universe)"
            self.grids[tab] = [[tab], ["Status:", status + f" | source readiness VERIFIED (run {SRC})"]]
        self.change = None

    def status(self, page=GM):
        return next(r for r in self.grids["_Status"] if r[0] == page)

    def now(self):
        self.t += dt.timedelta(seconds=1)
        return self.t

    def sleep(self, seconds):
        self.t += dt.timedelta(seconds=seconds)

    def read(self, tab):
        self.reads.append(tab)
        if self.change and tab == "_Status" and self.reads.count(tab) == 2:
            self.change(self)
        return copy.deepcopy(self.grids[tab])

    def bind(self):
        return vb.bind(SRC, self.attempt, trigger="dispatch", provenance=lambda s: copy.deepcopy(self.proof),
                       inflight=lambda: [], read=self.read, now=self.now, sleep=self.sleep, wait_s=0)


def test_positive_publication_stays_diagnostic():
    r = World().bind()
    assert r["publication_verified"] is True, r["evidence"]
    assert r["diagnostics"]["us_equities"] == 8
    assert r["bound"] is False and r["scorer_verified"] is None and r["common_vintage_verified"] is None


@pytest.mark.parametrize("fault", ["final_only", "prior_leg", "skipped_leg", "writer_finished_early"])
def test_cannot_relabel_prior_writes_as_the_new_attempt(fault):
    w = World(attempt=2)
    jobs = w.proof["jobs"]
    if fault == "final_only":
        del jobs[:-1]
    elif fault == "prior_leg":
        jobs[1]["run_attempt"] = 1
    elif fault == "skipped_leg":
        jobs[1]["conclusion"] = "skipped"
    else:
        jobs[1]["completed_at"] = "2026-12-18T03:55:00Z"
    assert w.bind()["publication_verified"] is not True


@pytest.mark.parametrize("bad", ["2026-12-18 07:14:00", "2026-12-18",
                                 "2026-12-18 05:30:00+03:00", "2026-12-18 08:30:00+03:00",
                                 "2026-12-18 07:13:00+03:00 | " + STAMP])
def test_every_feed_has_one_explicit_in_attempt_stamp(bad):
    w = World()
    w.status()[12] = w.status()[12].replace(STAMP, bad)
    assert w.bind()["publication_verified"] is not True


@pytest.mark.parametrize("tab", [PF, TOP])
def test_verified_marker_in_failed_cockpit_is_insufficient(tab):
    w = World()
    w.grids[tab][1][1] = w.grids[tab][1][1].replace("status: ok", "status: failed")
    assert vb.awaiter.surface_receipt(w.grids[tab])["consumed_run"] == SRC
    assert w.bind()["publication_verified"] is not True


def test_page_message_contradicts_feed_key():
    w = World()
    w.status()[3] = f"data=OK run={int(SRC)+1}"
    assert w.bind()["publication_verified"] is not True


def test_page_stamp_survives_but_coverage_changed():
    w = World()

    def change(world):
        world.status()[12] = world.status()[12].replace("cov=100.0", "cov=98.0")

    w.change = change
    assert w.bind()["publication_verified"] is not True


@pytest.mark.parametrize("fault", ["empty", "header_only", "wrong_header", "two_symbols", "short"])
def test_stability_does_not_establish_page_completeness(fault):
    w = World()
    grid = w.grids[GM]
    if fault == "empty":
        grid.clear()
    elif fault == "header_only":
        del grid[1:]
    elif fault == "wrong_header":
        grid[0][0] = "Unrelated"
    elif fault == "two_symbols":
        grid[0][1] = "Symbol"
    else:
        grid.pop()  # _Status and the cockpit each still attest two names
    assert w.bind()["publication_verified"] is not True


def test_two_sweeps_have_a_minute_between_them():
    r = World().bind()
    assert r["publication_verified"] is True
    first_done = max(p["read_ended"] for p in r["pages"] if p["read_no"] == 1)
    second_start = min(p["read_started"] for p in r["pages"] if p["read_no"] == 2)
    assert second_start - first_done >= dt.timedelta(minutes=1)


def test_changed_grid_is_withheld():
    w = World()
    orig = w.read

    def read(tab):
        grid = orig(tab)
        if tab == GM and w.reads.count(GM) > 1:
            grid[1][2] = 77
        return grid

    w.read = read
    assert w.bind()["publication_verified"] is not True


# A narrow fake for the three SELECTs. Pass wire cells through the real query reader.
class Archive:
    def __init__(self, wire=False):
        self.data = {name: [] for name in vb.SCHEMAS}
        self.wire = wire
        self.writes = []

    def load(self, session, project, dataset, location, table, day, rows, run_id, **kw):
        assert kw["disposition"] == "WRITE_APPEND"
        self.writes.append(table)
        self.data[table].extend(copy.deepcopy(rows))

    @staticmethod
    def cell(value):
        if isinstance(value, bool):
            return "true" if value else "false"
        if type(value) is int:
            return str(value)
        return value

    def select(self, sql):
        table = next(t for t in self.data if f"p.d.{t}" in sql)
        fields = vb.FIELDS[table]
        return [{k: r[k] for k in fields if k in r} for r in self.data[table]]

    def post(self, url, *, json, **kwargs):
        rows = self.select(json["query"])
        names = list(rows[0]) if rows else []
        doc = {"jobComplete": True, "totalRows": str(len(rows)),
               "schema": {"fields": [{"name": k} for k in names]},
               "rows": [{"f": [{"v": self.cell(r[k])} for k in names]} for r in rows]}

        class Reply:
            status_code = 200

            def json(self):
                return doc

        return Reply()

    def read(self, sql):
        if self.wire:
            return vb.cs.query_all(self, "p", "US", sql)
        return self.select(sql)

    def publish(self, tables):
        return vb.publish(self, "p", "d", "US", tables, self.read, self.load)


def bundle(published=True):
    w = World()
    if not published:
        w.grids[TOP][1][1] = "No receipt"
    result = w.bind()
    assert result["publication_verified"] is published
    return vb.rows_of(result, code_sha="c" * 40, recorded=w.now())


def test_sql_never_selects_bare_reserved_rows():
    sql = vb.sql_readback("p", "d", vb.TABLE_PAGES, "v6b-" + "a" * 24)
    assert not re.search(r"(?<![.`])\brows\b(?!`)", sql, flags=re.I), sql


@pytest.mark.parametrize("published", [True, False])
def test_rest_round_trip_including_wire_booleans(published):
    tables = bundle(published)
    db = Archive(wire=True)
    assert db.publish(tables) == tables[vb.TABLE_RUNS][0]["binding_id"]
    assert db.writes[-1] == vb.TABLE_RUNS


def test_retry_of_intact_binding_does_not_append():
    db = Archive()
    tables = bundle()
    original = db.publish(tables)
    db.writes.clear()
    assert db.publish(tables) == original
    assert not db.writes


@pytest.mark.parametrize("fault", ["manifest", "two_runs", "lost_page", "edited_item", "kept_flag"])
def test_retry_requires_original_evidence(fault):
    db = Archive()
    tables = bundle()
    db.publish(tables)
    runs = db.data[vb.TABLE_RUNS]
    if fault == "manifest":
        runs[0]["manifest"] = "{}"
    elif fault == "two_runs":
        runs.append(copy.deepcopy(runs[0]))
    elif fault == "lost_page":
        db.data[vb.TABLE_PAGES].pop()
    elif fault == "edited_item":
        db.data[vb.TABLE_ROWS][0]["row_json"] = "{}"
    else:
        db.data[vb.TABLE_ROWS][0]["kept"] = False
    db.writes.clear()
    with pytest.raises(vb.Stop):
        db.publish(tables)
    assert not db.writes


def test_absent_nullable_field_is_not_explicit_null():
    db = Archive()
    original = db.load

    def drop(*args, **kwargs):
        original(*args, **kwargs)
        if args[4] == vb.TABLE_ROWS:
            del db.data[vb.TABLE_ROWS][0]["duplicate_of_page"]

    db.load = drop
    with pytest.raises(vb.Stop):
        db.publish(bundle())
    assert vb.TABLE_RUNS not in db.writes


def test_a_different_boolean_still_fails():
    db = Archive()
    original = db.load

    def flip(*args, **kwargs):
        original(*args, **kwargs)
        if args[4] == vb.TABLE_ROWS:
            db.data[vb.TABLE_ROWS][0]["kept"] = False

    db.load = flip
    with pytest.raises(vb.Stop):
        db.publish(bundle())
    assert vb.TABLE_RUNS not in db.writes


def configure(monkeypatch):
    monkeypatch.setenv("TFB_BQ_PROJECT", "p")
    monkeypatch.setenv("TFB_BQ_DATASET", "d")
    monkeypatch.setenv("DEFAULT_SPREADSHEET_ID", "synthetic")
    monkeypatch.setenv("GITHUB_REPOSITORY", REPO)
    monkeypatch.setenv("TFB_V6_BIND", "on")


def test_catch_up_sees_a_sync_behind_one_page_of_ci(monkeypatch, tmp_path):
    configure(monkeypatch)
    w = World()
    run = w.proof["run"]
    listing = [dict(run, id=int(SRC)+i, event="push", run_started_at="2026-12-18T04:37:00Z")
               for i in range(105, 0, -1)] + [run]
    tried = []

    def github(path):
        q = {k: v[0] for k, v in parse_qs(urlsplit(path).query).items()}
        size, page = int(q.get("per_page", 30)), int(q.get("page", 1))
        rows = [r for r in listing if "event" not in q or r["event"] == q["event"]]
        assert page <= 20, "unbounded paging"
        return {"total_count": len(rows), "workflow_runs": rows[(page-1)*size:page*size]}

    def proof(source):
        tried.append(source)
        return copy.deepcopy(w.proof)

    deps = {"read": w.read, "now": w.now, "sleep": w.sleep, "github": github,
            "provenance": proof, "inflight": lambda: [], "rq": lambda sql: []}
    monkeypatch.setattr(vb.asd, "ensure_table", lambda *args, **kw: None)
    monkeypatch.setattr(vb, "publish", lambda *args, **kw: "synthetic")
    code = vb.main(["--trigger", "schedule", "--write", "--out", str(tmp_path / "report.json")],
                   session=object(), deps=deps)
    assert code == 0 and SRC in tried


def test_api_error_text_never_escapes_the_cli(monkeypatch, tmp_path, capsys):
    configure(monkeypatch)
    marker = "ZQ-SYNTHETIC-ROW-PRIVATE"

    def rejected(*args, **kwargs):
        raise RuntimeError("BigQuery rejected row value " + marker)

    monkeypatch.setattr(vb.arc, "make_session", lambda: object())
    monkeypatch.setattr(vb.asd, "ensure_table", rejected)
    monkeypatch.setattr(vb.release, "_github_json", rejected)
    target = tmp_path / "report.json"
    monkeypatch.setattr(sys, "argv", [vb.__file__, "--run-id", SRC, "--run-attempt", "1",
                                     "--write", "--out", str(target)])
    with pytest.raises(SystemExit) as exited:
        runpy.run_path(vb.__file__, run_name="__main__")
    assert exited.value.code != 0
    out, err = capsys.readouterr()
    assert marker not in out + err + str(exited.value)
    if target.exists():
        assert marker not in json.dumps(json.loads(target.read_text()))
