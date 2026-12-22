"""scripts/archive_to_bigquery.py v1.1.0 - the read-only daily BigQuery
archive of the decision workbook (program register C8, Phase 1).

REAL module; the only stub is the HTTP session (an AuthorizedSession-like
fake that answers the Sheets values.get, BigQuery datasets/tables/jobs and
the resumable upload endpoints offline). No network, no google libraries.

A1 gate off / missing configuration: no request at all, exit 0 / 2
A2 dry run: every tab read, the dataset checked, nothing created or loaded
A3 write: a missing table is created DAY-partitioned on snapshot_date with
   the fixed schema; each tab loads into table$YYYYMMDD with WRITE_TRUNCATE
   and CREATE_NEVER; the uploaded NDJSON holds the expected rows; the job is
   polled until DONE; a re-run the same day targets the same partition
A4 failures: a tab the Sheets API rejects, a job errorResult, a missing
   dataset - the other tabs are still archived, exit 1 (2 for the dataset)
A5 pure helpers: table names, cell text, header names, the row builder (empty
   rows skipped, record_json, caps), the tab selection, the date option
A6 the workflow: schedule, arming, credentials, dry-run dispatch default
A7 v1.1.0: the four market pages and the three news gate tabs are archived
   with header row 1, every archive table is a source apply_bq_views knows,
   and a 115-column market row keeps every cell and its record_json
A9 v1.4.0: when each market page's load finished is recorded once
A10 v1.4.1: on the day a week is entered, the capture from before the open
   is not replaced by a later run of the same day
"""
from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
from urllib.parse import unquote

import pytest

from scripts import archive_to_bigquery as arc

ROOT = Path(__file__).resolve().parents[1]
NOW = dt.datetime(2026, 10, 27, 23, 5, 7, 123456, tzinfo=dt.timezone.utc)
PROJECT, DATASET, SID = "proj-x", "tfb_archive", "SHEET123"

SHEETS = {
    "Top_10_Investments": [["TOP 10 INVESTMENTS - DECISION"], [], ["Status:", "OK | earn 1/9"],
                           ["Rank", "Symbol", "Advisor Note"], [1, "FRST.US", "INVEST"]],
    "_Selection_Log": [["Logged At", "Symbol", "Rank", "Engine ROI %"],
                       ["2026-10-27 10:48:41", "FRST.US", 1, 18.25],
                       ["", "", "", ""],
                       ["2026-10-27 10:48:41", "OPBK.US", 2, 19.0]],
    "Calendar_Events": [["Symbol", "Next Earnings Date", "Days To Earnings", "", "Last Earnings Date",
                         "EPS Surprise %", "Symbol"],
                        ["FRST.US", "2027-01-28", 93, "x", "2026-10-22", -22.2, "dup"]],
}


class Resp:
    def __init__(self, status=200, body=None, headers=None):
        self.status_code = status
        self._body = body if body is not None else {}
        self.headers = headers or {}
        self.text = json.dumps(self._body)

    def json(self):
        return self._body


class FakeSession:
    """Offline Sheets + BigQuery. `tables` = existing table ids."""

    def __init__(self, sheets=None, tables=(), dataset=True, job_error=None, bad_tabs=(),
                 polls_before_done=1):
        self.sheets = dict(SHEETS if sheets is None else sheets)
        self.tables = set(tables)
        self.dataset = dataset
        self.job_error = job_error or {}
        self.bad_tabs = set(bad_tabs)
        self.polls_before_done = polls_before_done
        self.calls = []
        self.created = []
        self.jobs = {}
        self.uploads = {}

    def get(self, url, timeout=None, **_):
        self.calls.append(("GET", url))
        if url.startswith(arc.SHEETS_API):
            tab = unquote(url.split("/values/")[1].split("?")[0]).strip("'").replace("''", "'")
            if tab in self.bad_tabs or tab not in self.sheets:
                return Resp(400, {"error": {"message": "Unable to parse range: " + tab}})
            return Resp(200, {"range": tab, "values": self.sheets[tab]})
        if "/jobs/" in url:
            job_id = url.split("/jobs/")[1].split("?")[0]
            job = self.jobs[job_id]
            job["polls"] += 1
            state = "DONE" if job["polls"] >= self.polls_before_done else "RUNNING"
            status = {"state": state}
            if state == "DONE" and job["table"] in self.job_error:
                status["errorResult"] = {"message": self.job_error[job["table"]]}
            return Resp(200, {"jobReference": {"jobId": job_id}, "status": status,
                              "statistics": {"load": {"outputRows": str(job["rows"])}}})
        if url.endswith(f"/datasets/{DATASET}"):
            return Resp(200 if self.dataset else 404, {"error": {"message": "Not found: Dataset"}} if not self.dataset else {})
        if f"/datasets/{DATASET}/tables/" in url:
            tid = url.rsplit("/", 1)[1]
            return Resp(200 if tid in self.tables else 404, {})
        raise AssertionError("unexpected GET " + url)

    def post(self, url, json=None, timeout=None, headers=None, **_):
        self.calls.append(("POST", url))
        if url.endswith(f"/datasets/{DATASET}/tables"):
            self.created.append(json)
            self.tables.add(json["tableReference"]["tableId"])
            return Resp(200, json)
        if url.startswith(arc.BQ_UPLOAD) and "uploadType=resumable" in url:
            job_id = json["jobReference"]["jobId"]
            dest = json["configuration"]["load"]["destinationTable"]["tableId"]
            self.jobs[job_id] = {"config": json, "table": dest.split("$")[0], "polls": 0, "rows": 0,
                                 "length": int(headers["X-Upload-Content-Length"])}
            return Resp(200, {}, {"Location": "https://upload.invalid/session/" + job_id})
        raise AssertionError("unexpected POST " + url)

    def put(self, url, data=None, timeout=None, headers=None, **_):
        self.calls.append(("PUT", url))
        job_id = url.rsplit("/", 1)[1]
        job = self.jobs[job_id]
        assert job["length"] == len(data)
        lines = [l for l in data.decode("utf-8").split("\n") if l]
        job["rows"] = len(lines)
        self.uploads[job["table"]] = [json.loads(l) for l in lines]
        return Resp(200, {"jobReference": {"jobId": job_id}, "status": {"state": "RUNNING"}})


@pytest.fixture
def env(monkeypatch):
    monkeypatch.setenv("TFB_BQ_ARCHIVE", "on")
    monkeypatch.setenv("TFB_BQ_PROJECT", PROJECT)
    monkeypatch.setenv("TFB_BQ_DATASET", DATASET)
    monkeypatch.setenv("DEFAULT_SPREADSHEET_ID", SID)
    monkeypatch.setenv("GITHUB_RUN_ID", "40500000001")
    monkeypatch.setattr(arc.time, "sleep", lambda s: None)
    return monkeypatch


TABS3 = "Top_10_Investments,_Selection_Log,Calendar_Events"


# --------------------------------------------------------------------- A1
@pytest.mark.parametrize("gate", [None, "", "off", "0", "onn"])
def test_a1_gate_off_makes_no_request(env, gate):
    if gate is None:
        env.delenv("TFB_BQ_ARCHIVE")
    else:
        env.setenv("TFB_BQ_ARCHIVE", gate)
    s = FakeSession()
    assert arc.main(["--write"], session=s, now=NOW) == 0
    assert s.calls == []


def test_a1_missing_configuration(env):
    env.delenv("TFB_BQ_PROJECT")
    s = FakeSession()
    assert arc.main(["--write"], session=s, now=NOW) == 2 and s.calls == []


# --------------------------------------------------------------------- A2
def test_a2_dry_run_reads_and_creates_nothing(env, capsys):
    s = FakeSession()
    assert arc.main(["--tabs", TABS3], session=s, now=NOW) == 0
    assert [c for c in s.calls if c[0] != "GET"] == [] and s.created == [] and s.jobs == {}
    err = capsys.readouterr().err
    assert "_Selection_Log -> tfb_archive.selection_log$20261027: 3 rows (12 cells) | dry run" in err
    assert "done: 3/3 tab(s), 9 rows, snapshot 2026-10-27 (dry run)" in err


# --------------------------------------------------------------------- A3
def test_a3_write_creates_partitioned_tables_and_loads_each_day(env, capsys):
    s = FakeSession(tables={"top_10_investments"})
    assert arc.main(["--write", "--tabs", TABS3], session=s, now=NOW) == 0
    # only the two missing tables are created, DAY-partitioned on snapshot_date
    assert [c["tableReference"]["tableId"] for c in s.created] == ["selection_log", "calendar_events"]
    for c in s.created:
        assert c["timePartitioning"] == {"type": "DAY", "field": "snapshot_date"}
        assert c["schema"]["fields"] == arc.SCHEMA
        assert c["tableReference"] == {"projectId": PROJECT, "datasetId": DATASET,
                                       "tableId": c["tableReference"]["tableId"]}
    loads = {j["table"]: j["config"]["configuration"]["load"] for j in s.jobs.values()}
    assert set(loads) == {"top_10_investments", "selection_log", "calendar_events"}
    for table, load in loads.items():
        assert load["destinationTable"] == {"projectId": PROJECT, "datasetId": DATASET,
                                            "tableId": table + "$20261027"}
        assert load["writeDisposition"] == "WRITE_TRUNCATE" and load["createDisposition"] == "CREATE_NEVER"
        assert load["sourceFormat"] == "NEWLINE_DELIMITED_JSON" and load["schema"]["fields"] == arc.SCHEMA
    sel = s.uploads["selection_log"]
    assert [r["row_num"] for r in sel] == [1, 2, 4], "the blank row 3 is skipped"
    assert sel[0]["record_json"] is None, "the header row itself carries no record"
    assert json.loads(sel[1]["record_json"]) == {"Logged At": "2026-10-27 10:48:41", "Symbol": "FRST.US",
                                                 "Rank": "1", "Engine ROI %": "18.25"}
    assert sel[1]["cells"] == ["2026-10-27 10:48:41", "FRST.US", "1", "18.25"]
    assert all(r["snapshot_date"] == "2026-10-27" and r["captured_at"] == "2026-10-27T23:05:07.123456Z"
               and r["run_id"] == "40500000001" and r["tab"] == "_Selection_Log" for r in sel)
    top = s.uploads["top_10_investments"]
    assert [r["row_num"] for r in top] == [1, 3, 4, 5] and all(r["record_json"] is None for r in top)
    cal = json.loads(s.uploads["calendar_events"][1]["record_json"])
    assert cal == {"Symbol": "FRST.US", "Next Earnings Date": "2027-01-28", "Days To Earnings": "93",
                   "col_4": "x", "Last Earnings Date": "2026-10-22", "EPS Surprise %": "-22.2",
                   "Symbol_2": "dup"}, "blank and duplicate headers get stable names"
    err = capsys.readouterr().err
    assert "_Selection_Log -> tfb_archive.selection_log$20261027: 3 rows (12 cells) | loaded 3 | table created" in err
    assert "done: 3/3 tab(s), 9 rows, snapshot 2026-10-27" in err
    # a re-run the same day replaces the same partition (WRITE_TRUNCATE), creates nothing
    s2 = FakeSession(tables={"top_10_investments", "selection_log", "calendar_events"}, polls_before_done=3)
    assert arc.main(["--write", "--tabs", TABS3], session=s2, now=NOW) == 0
    assert s2.created == [] and {j["config"]["configuration"]["load"]["destinationTable"]["tableId"]
                                 for j in s2.jobs.values()} == {t + "$20261027" for t in loads}
    assert all(j["polls"] == 3 for j in s2.jobs.values()), "polled until DONE"


def test_a3_date_option_and_default_tabs(env):
    s = FakeSession(sheets={t: [["h"], ["v"]] for t, _ in arc.TABS}, tables={arc.table_name(t) for t, _ in arc.TABS})
    assert arc.main(["--write", "--date", "2026-10-20"], session=s, now=NOW) == 0
    dests = sorted(j["config"]["configuration"]["load"]["destinationTable"]["tableId"] for j in s.jobs.values())
    assert dests == sorted(arc.table_name(t) + "$20261020" for t, _ in arc.TABS) and len(dests) == 18
    assert arc.main(["--write", "--date", "27-10-2026"], session=FakeSession(), now=NOW) == 2


# --------------------------------------------------------------------- A4
def test_a4_one_bad_tab_or_job_does_not_stop_the_others(env, capsys):
    s = FakeSession(bad_tabs={"_Selection_Log"}, job_error={"calendar_events": "Provided Schema does not match"},
                    tables={"top_10_investments", "selection_log", "calendar_events"})
    assert arc.main(["--write", "--tabs", TABS3], session=s, now=NOW) == 1
    assert "top_10_investments" in s.uploads
    err = capsys.readouterr().err
    assert "ERROR _Selection_Log: read _Selection_Log: HTTP 400: Unable to parse range: _Selection_Log" in err
    assert "ERROR Calendar_Events: load calendar_events: Provided Schema does not match" in err
    assert "done: 1/3 tab(s)" in err and "FAILED: _Selection_Log, Calendar_Events" in err


def test_a4_dataset_not_readable_is_a_configuration_error(env, capsys):
    class Denied(FakeSession):
        def get(self, url, timeout=None, **kw):
            if url.endswith(f"/datasets/{DATASET}"):
                self.calls.append(("GET", url))
                return Resp(403, {"error": {"message": "Access Denied: Dataset proj-x:tfb_archive"}})
            return super().get(url, timeout=timeout, **kw)
    s = Denied()
    assert arc.main(["--write", "--tabs", TABS3], session=s, now=NOW) == 2 and len(s.calls) == 1
    assert "ERROR: dataset proj-x.tfb_archive: HTTP 403: Access Denied" in capsys.readouterr().err


def test_a4_missing_dataset_stops_before_any_read(env, capsys):
    s = FakeSession(dataset=False)
    assert arc.main(["--write", "--tabs", TABS3], session=s, now=NOW) == 2
    assert s.calls == [("GET", f"{arc.BQ_API}/projects/{PROJECT}/datasets/{DATASET}")]
    assert "dataset proj-x.tfb_archive not found" in capsys.readouterr().err


def test_a4_empty_tab_loads_nothing_and_keeps_the_partition(env, capsys):
    s = FakeSession(sheets={"_Run_Log": [[], ["", ""]]}, tables={"run_log"})
    assert arc.main(["--write", "--tabs", "_Run_Log"], session=s, now=NOW) == 0
    assert s.jobs == {} and "nothing to load" in capsys.readouterr().err


# --------------------------------------------------------------------- A5
@pytest.mark.parametrize("tab,name", [("_Selection_Log", "selection_log"), ("Top_10_Investments", "top_10_investments"),
                                      ("My Portfolio (v2)", "my_portfolio_v2"), ("___", "tab")])
def test_a5_table_name(tab, name):
    assert arc.table_name(tab) == name


@pytest.mark.parametrize("value,text", [(None, ""), ("", ""), (True, "TRUE"), (False, "FALSE"), (174, "174"),
                                        (18.0, "18"), (18.25, "18.25"), (-22.2, "-22.2"), (1e16, "1e+16"),
                                        (0.1 + 0.2, "0.30000000000000004"), ("2026-10-22", "2026-10-22")])
def test_a5_cell_text(value, text):
    assert arc.cell_text(value) == text


def test_a5_header_names_and_caps(monkeypatch):
    assert arc.header_names(["Symbol", "", "Symbol", None, "Rank"]) == ["Symbol", "col_2", "Symbol_2", "col_4", "Rank"]
    monkeypatch.setattr(arc, "MAX_ROWS_PER_TAB", 2)
    rows, n = arc.build_rows("T", [["h"], ["a"], ["b"], ["c"]], 1, "2026-10-27", "x", "")
    assert [r["row_num"] for r in rows] == [1, 2] and n["truncated"] == 2 and rows[0]["run_id"] is None
    rows, n = arc.build_rows("T", [["a", "b"], ["1", "2", "3"]], 1, "2026-10-27", "x", "r")
    assert json.loads(rows[1]["record_json"]) == {"a": "1", "b": "2", "col_3": "3"}, "cells past the header get col_N"
    assert arc._select_tabs("") == list(arc.TABS)
    assert arc._select_tabs("Calendar_Events, NewTab") == [("Calendar_Events", 1), ("NewTab", 1)]
    assert arc.ndjson([{"a": "\u0645"}]) == '{"a":"\u0645"}\n'.encode("utf-8")


def test_a5_import_is_side_effect_free():
    src = (ROOT / "scripts" / "archive_to_bigquery.py").read_text(encoding="utf-8")
    assert "\nimport google" not in src and "\nfrom google" not in src and "\nimport requests" not in src
    assert arc.__version__ in ("1.2.0", "1.3.0", "1.4.0", "1.4.1")


# --------------------------------------------------------------------- A6
def test_a6_workflow():
    import yaml
    wf_text = (ROOT / ".github" / "workflows" / "bq_archive.yml").read_text(encoding="utf-8")
    wf = yaml.safe_load(wf_text)
    on = wf.get(True) or wf.get("on")
    assert on["schedule"] == [{"cron": "5 23 * * *"}]
    assert on["workflow_dispatch"]["inputs"]["write"]["default"] is False
    assert wf["permissions"] == {"contents": "read", "actions": "read"}
    step = [s for s in wf["jobs"]["archive"]["steps"] if s.get("name", "").endswith("Run the archive")][0]
    env = step["env"]
    assert env["TFB_BQ_ARCHIVE"] == "${{ vars.TFB_BQ_ARCHIVE || 'on' }}"
    assert env["TFB_BQ_PROJECT"] == "${{ vars.TFB_BQ_PROJECT || 'project-2e3530e6-2311-4aa3-b36' }}"
    assert env["TFB_BQ_DATASET"] == "${{ vars.TFB_BQ_DATASET || 'tfb_archive' }}"
    assert "secrets.GOOGLE_SHEETS_CREDENTIALS" in env["GOOGLE_SHEETS_CREDENTIALS"]
    assert 'MODE="--dry-run"' in step["run"] and "--write" in step["run"]


# --------------------------------------------------------------------- A7
def test_a7_market_and_news_tabs():
    from scripts import apply_bq_views as bv
    from core.sheets import schema_registry as reg
    added = [("Market_Leaders", 1), ("Global_Markets", 1), ("Mutual_Funds", 1), ("Commodities_FX", 1),
             ("_News_Items", 1), ("_News_Gate", 1), ("_Econ_Events", 1)]
    assert list(arc.TABS[10:17]) == added and len(arc.TABS) == 18
    assert len({t for t, _ in arc.TABS}) == len({arc.table_name(t) for t, _ in arc.TABS}) == 18
    assert {arc.table_name(t) for t, _ in arc.TABS} == bv.ARCHIVE_TABLES
    head = reg.get_sheet_headers("Global_Markets")
    row = ["AAPL.US", "Apple Inc."] + [""] * 6 + [271.4, 270.1] + [""] * 104 + ["warn"]
    assert len(head) == len(row) == 115 <= arc.MAX_COLS
    rows, n = arc.build_rows("Global_Markets", [head, row], 1, "2026-10-31", "x", "r")
    assert n == {"rows": 2, "cells": 230, "truncated": 0} and rows[0]["record_json"] is None
    assert rows[1]["cells"][8] == "271.4" and rows[1]["cells"][114] == "warn"
    assert json.loads(rows[1]["record_json"]) == {"Symbol": "AAPL.US", "Name": "Apple Inc.",
                                                  "Current Price": "271.4", "Previous Close": "270.1",
                                                  "Warnings": "warn"}


# --------------------------------------------------------------------- A8
def test_a8_news_llm_tab():
    """archive 1.2.0: the language model's reading of the gate's headlines (scripts/news_llm_reader.py, tab
    _News_LLM) is copied nightly with its header row, so v_news_llm can read every column by name."""
    from scripts import apply_bq_views as bv
    from scripts import news_llm_reader as llm
    assert arc.__version__ in ("1.2.0", "1.3.0", "1.4.0", "1.4.1") and arc.TABS[-1] == ("_News_LLM", 1) == (llm.TAB, 1)
    assert arc.table_name(llm.TAB) == "news_llm" and "news_llm" in bv.ARCHIVE_TABLES
    row = ["n1", "2026-11-26 16:42:10", "2026-11-26 13:20", "ACME.US", "Declares a dividend", "dividend", 1, "L",
           "dividend", 1, "L", 80, "same", "gemini-3.5-flash-lite", "run-1"]
    assert len(row) == len(llm.HEADER) == 15 <= arc.MAX_COLS
    rows, n = arc.build_rows(llm.TAB, [llm.HEADER, row], 1, "2026-11-26", "x", "r")
    assert n == {"rows": 2, "cells": 30, "truncated": 0}
    assert rows[1]["cells"][6] == "1" and rows[1]["cells"][11] == "80"
    rec = json.loads(rows[1]["record_json"])
    assert rec["LLM Event"] == "dividend" and rec["Agree"] == "same" and rec["Scope"] == "ACME.US"


# --------------------------------------------------------------------- A9
class Dated(FakeSession):
    """Finished jobs carry BigQuery's own end time, and appended rows add up."""
    END = 1797991117210                                    # 2026-12-23T01:58:37.210Z

    def __init__(self, *a, held=(), queries=200, **k):
        super().__init__(*a, **k)
        self.done, self.held, self.queries, self.asked = [], list(held), queries, []

    def post(self, url, json=None, **kw):
        if url.endswith("/queries"):
            self.asked.append((json["query"], len(self.jobs)))
            return Resp(self.queries, {"jobComplete": True, "totalRows": str(len(self.held)),
                                       "rows": [{"f": [{"v": v}]} for v in self.held]})
        return super().post(url, json=json, **kw)

    def get(self, url, timeout=None, **kw):
        resp = super().get(url, timeout=timeout, **kw)
        if "/jobs/" in url:
            resp.json()["statistics"]["endTime"] = str(self.END)
        return resp

    def put(self, url, data=None, **kw):
        resp = super().put(url, data=data, **kw)
        job = self.jobs[url.rsplit("/", 1)[1]]
        if job["table"] == arc.COMPLETION_TABLE:
            self.done += [json.loads(l) for l in data.decode("utf-8").split("\n") if l]
        return resp


PAGES9 = {"Global_Markets": [["Symbol", "Name"], ["ZQ1.US", "One"], ["ZQ2.US", "Two"]],
         "Market_Leaders": [["Symbol", "Name"], ["ZQ1.US", "One"]], "_News_Gate": [["a"], ["b"]]}
NOW9 = dt.datetime(2026, 12, 23, 1, 58, 6, 312789, tzinfo=dt.timezone.utc)


def test_a9_a_finished_capture_is_recorded_once_a_page(env, capsys):
    s = Dated(sheets=PAGES9)
    assert arc.main(["--write", "--tabs", ",".join(PAGES9)], session=s, now=NOW9) == 0
    assert sorted(r["source_page"] for r in s.done) == ["Global_Markets", "Market_Leaders"]      # not the news gate
    row = [r for r in s.done if r["source_page"] == "Global_Markets"][0]
    rows, _n = arc.build_rows("Global_Markets", PAGES9["Global_Markets"], 1, "2026-12-23", "x", "")
    assert row["captured_at"] == "2026-12-23T01:58:06.312789Z" and row["snapshot_date"] == "2026-12-23"
    assert row["completed_at"] == "2026-12-23T01:58:37.210000Z" and row["rows_n"] == 3 and row["symbols_n"] == 2
    assert row["replaced"] == "[]" and [n for _q, n in s.asked] == [0, 2]       # asked before each page's load
    assert "`proj-x.tfb_archive.global_markets` WHERE snapshot_date = DATE '2026-12-23'" in s.asked[0][0]
    assert row["content_sha256"] == arc.content_digest(rows) and row["load_job"].startswith("tfb_archive_global_markets_")
    cfg = {j: c["config"]["configuration"]["load"] for j, c in s.jobs.items() if c["table"] == arc.COMPLETION_TABLE}
    assert sorted(cfg) == ["tfb_capture_done_global_markets_20261223015806312789",
                           "tfb_capture_done_market_leaders_20261223015806312789"]          # one job id a capture
    assert {c["writeDisposition"] for c in cfg.values()} == {"WRITE_APPEND"}
    assert {c["destinationTable"]["tableId"] for c in cfg.values()} == {arc.COMPLETION_TABLE}
    body = [c for c in s.created if c["tableReference"]["tableId"] == arc.COMPLETION_TABLE]
    assert len(body) == 1 and [f["name"] for f in body[0]["schema"]["fields"]] == list(row)
    assert "finished 2026-12-23T01:58:37.210000Z" in capsys.readouterr().err


def test_a9_what_a_load_replaced_is_kept_and_not_known_is_said(env):
    s = Dated(sheets=PAGES9, held=["2026-12-23T00:10:00.000000Z"])
    assert arc.main(["--write", "--tabs", "Global_Markets"], session=s, now=NOW9) == 0
    assert s.done[0]["replaced"] == '["2026-12-23T00:10:00.000000Z"]'
    s = Dated(sheets=PAGES9, queries=403)
    assert arc.main(["--write", "--tabs", "Global_Markets"], session=s, now=NOW9) == 0
    assert s.done[0]["replaced"] is None and len(s.asked) == 2                   # asked twice, then "not known"


@pytest.mark.parametrize("first_was_taken", [True, False])
def test_a9_a_completion_row_is_tried_twice_and_written_once(env, capsys, first_was_taken):
    class Flaky(Dated):
        """The first upload of the completion row gets no answer; its job may have been taken all the same."""
        tries = 0

        def post(self, url, json=None, **kw):
            job = ((json or {}).get("jobReference") or {}).get("jobId", "")
            if job.startswith("tfb_capture_done_"):
                self.tries += 1
                if self.tries == 2 and first_was_taken:
                    return Resp(409, {"error": {"message": f"Already Exists: Job {job}"}})
            return super().post(url, json=json, **kw)

        def put(self, url, data=None, **kw):
            if "tfb_capture_done_" in url and self.tries == 1:
                if first_was_taken:
                    super().put(url, data=data, **kw)
                raise ConnectionError("no answer")
            return super().put(url, data=data, **kw)
    s = Flaky(sheets=PAGES9)
    assert arc.main(["--write", "--tabs", "Global_Markets"], session=s, now=NOW9) == 0
    assert s.tries == 2 and len(s.done) == 1 and "completion NOT recorded" not in capsys.readouterr().err


def test_a9_an_end_before_the_capture_is_refused(env, capsys):
    """ChatGPT's P2: a completion earlier than its capture is impossible and is never appended."""
    s = Dated(sheets=PAGES9)
    s.END = 1797818377210                                                        # 21 December
    assert arc.main(["--write", "--tabs", "Global_Markets"], session=s, now=NOW9) == 0 and s.done == []
    assert "ended before the capture began" in capsys.readouterr().err


def test_a9_symbols_are_counted_as_the_view_counts_them():
    rows, _n = arc.build_rows("Global_Markets", [["Symbol", "Name"], ["ZQ1.US", "a"], ["ZQ1.US ", "b"], ["", "c"], ["ZQ2.US"]],
                              1, "2026-12-23", "x", "")
    assert arc.symbols_count(rows) == 2 and arc.symbols_count([{"row_num": 1, "cells": ["Loading..."]}]) == 0


@pytest.mark.parametrize("how", ["no end time", "the completion load fails"])
def test_a9_a_missing_proof_is_said_and_never_fails_the_archive(env, capsys, how):
    s = FakeSession(sheets=PAGES9) if how == "no end time" else \
        Dated(sheets=PAGES9, job_error={arc.COMPLETION_TABLE: "quota"})
    assert arc.main(["--write", "--tabs", "Global_Markets,_News_Gate"], session=s, now=NOW9) == 0
    err = capsys.readouterr().err
    assert "WARNING Global_Markets: completion not recorded" in err and "completion NOT recorded" in err
    assert len(s.uploads["global_markets"]) == 3 and "done: 2/2 tab(s)" in err


def test_a9_off_switch_dry_run_and_failed_page_record_nothing(env):
    env.setenv("TFB_BQ_COMPLETIONS", "off")
    s = Dated(sheets=PAGES9)
    assert arc.main(["--write", "--tabs", "Global_Markets"], session=s, now=NOW9) == 0 and s.done == []
    env.delenv("TFB_BQ_COMPLETIONS")
    s = Dated(sheets=PAGES9)
    assert arc.main(["--tabs", "Global_Markets"], session=s, now=NOW9) == 0 and s.done == [] and s.jobs == {}
    s = Dated(sheets=PAGES9, job_error={"global_markets": "bad"})
    assert arc.main(["--write", "--tabs", "Global_Markets"], session=s, now=NOW9) == 1 and s.done == []


def test_a9_the_digest_is_the_one_bigquery_computes():
    """The value on the right is BigQuery's own answer (22 Dec 2026) to content_digest_sql() over these three rows."""
    rows = [{"row_num": 2, "cells": ["a", "", 'ß"\\ 日本']}, {"row_num": 1, "cells": []}, {"row_num": 10, "cells": [""]}]
    want = "623c44dbae0f80b1aabc54b7cc9d0f61f66f90594adca976aba48a13b2d30d0a"
    assert arc.content_digest(rows) == want == arc.content_digest(rows[::-1])
    assert arc.content_digest([dict(rows[0], cells=["a", 'ß"\\ 日本', ""])] + rows[1:]) != want
    assert arc.content_digest_sql().startswith("TO_HEX(SHA256(STRING_AGG(") and "ORDER BY row_num" in arc.content_digest_sql()


# --------------------------------------------------------------------- A10
ENTRY, NIGHT = dt.datetime(2026, 12, 28, tzinfo=dt.timezone.utc), "2026-12-28T01:58:06.312789Z"      # Monday; the open is 14:30 UTC


def at(hour, minute=0, day=ENTRY):
    return day + dt.timedelta(hours=hour, minutes=minute)


def markets(s):
    return sorted(j["table"] for j in s.jobs.values() if j["table"] in ("global_markets", "market_leaders"))


@pytest.mark.parametrize("now", [at(12, 30), at(14, 30), at(16, 40), at(23, 59)])
def test_a10_a_late_run_leaves_the_capture_from_before_the_open(env, capsys, now):
    """2, 3 and 15 Dec 2026: the nightly slot came at 18:07, 22:03 and 16:40 and replaced the day that the catch-up had written."""
    s = Dated(sheets=PAGES9, held=[NIGHT])
    assert arc.main(["--write", "--tabs", ",".join(PAGES9)], session=s, now=now) == 0
    assert markets(s) == [] and s.done == [] and [j["table"] for j in s.jobs.values()] == ["news_gate"]     # every other tab is copied
    err = capsys.readouterr().err
    assert err.count("loaded nothing: the capture from before this week's entry open stays") == 2 and "done: 3/3 tab(s)" in err


@pytest.mark.parametrize("now,held", [
    (at(12, 29), [NIGHT]),                                                      # early enough: the later capture takes its place
    (at(16, 40), []),                                                           # the day was not written yet
    (at(22, 0), ["2026-12-28T16:40:00.000000Z"]),                               # nor was it before the open
    (at(16, 40, ENTRY - dt.timedelta(days=1)), ["2026-12-27T01:58:06.312789Z"]),                  # Sunday: the entry has not come
    (at(16, 40, ENTRY + dt.timedelta(days=1)), ["2026-12-29T01:58:06.312789Z"]),                  # Tuesday: another partition
    (dt.datetime(2027, 1, 18, 16, 40, tzinfo=dt.timezone.utc), ["2027-01-18T01:58:06.312789Z"])])  # a Monday without a session
def test_a10_every_other_load_is_as_before(env, now, held):
    s = Dated(sheets=PAGES9, held=held)
    s.END = int((now + dt.timedelta(minutes=1)).timestamp() * 1000)
    assert arc.main(["--write", "--tabs", ",".join(PAGES9)], session=s, now=now) == 0
    assert markets(s) == ["global_markets", "market_leaders"] and [json.loads(r["replaced"]) for r in s.done] == [held, held]


def test_a10_after_a_holiday_the_entry_is_on_tuesday(env):
    tuesday = dt.datetime(2027, 1, 19, 16, 40, tzinfo=dt.timezone.utc)
    s = Dated(sheets=PAGES9, held=["2027-01-19T01:58:06.312789Z"])
    assert arc.main(["--write", "--tabs", "Global_Markets"], session=s, now=tuesday) == 0 and markets(s) == []
    assert arc.entry_open("2027-07-06") == dt.datetime(2027, 7, 6, 13, 30, tzinfo=dt.timezone.utc)                # New York's summer time
    assert [arc.entry_open(d) for d in ("2027-07-05", "2027-01-02", "2026-12-24", "2026-12-25")] == [None] * 4


def test_a10_what_cannot_be_read_is_not_replaced(env):
    s = Dated(sheets=PAGES9, queries=403)
    assert arc.main(["--write", "--tabs", "Global_Markets"], session=s, now=at(16, 40)) == 0 and markets(s) == []


@pytest.mark.parametrize("now,held,loaded", [
    (at(16, 40), [NIGHT], False), (at(16, 40, ENTRY + dt.timedelta(days=2)), ["2026-12-30T01:58:06.312789Z"], False), (at(11, 30), [NIGHT], False),
    (at(11, 29), [NIGHT], True), (at(16, 40), [], True), (at(22, 0), ["2026-12-28T16:40:00.000000Z"], True)])
def test_a10_without_the_calendar_every_day_is_such_a_day(env, capsys, now, held, loaded):
    """ChatGPT on f616f03e: a calendar that cannot be read must not let the capture go."""
    env.setattr(arc, "entry_open", lambda day: 1 / 0)
    s = Dated(sheets=PAGES9, held=held)
    s.END = int((now + dt.timedelta(minutes=1)).timestamp() * 1000)
    assert arc.main(["--write", "--tabs", "Global_Markets"], session=s, now=now) == 0 and markets(s) == ["global_markets"] * loaded
    assert "WARNING: the calendar of the weekly entries was not read" in capsys.readouterr().err


def test_a10_the_partition_is_asked_once(env):
    """ChatGPT on f616f03e: with two questions, the guard could go by one answer and `replaced` by another."""
    class Turning(Dated):
        def post(self, url, json=None, **kw):
            resp = super().post(url, json=json, **kw)
            if url.endswith("/queries"):
                self.held = [NIGHT]                                             # what a second question would find
            return resp
    s = Turning(sheets=PAGES9)
    s.END = int(at(16, 41).timestamp() * 1000)
    assert arc.main(["--write", "--tabs", "Global_Markets"], session=s, now=at(16, 40)) == 0
    assert len(s.asked) == 1 and markets(s) == ["global_markets"] and s.done[0]["replaced"] == "[]"


@pytest.mark.parametrize("name", ["global_markets", "Global Markets", "market-leaders", "GLOBAL_MARKETS"])
def test_a10_a_page_has_one_name(env, capsys, name):
    """ChatGPT on f616f03e: --tabs global_markets reached the same table past the rule."""
    s = Dated(sheets={**PAGES9, name: PAGES9["Global_Markets"]}, held=[NIGHT])
    assert arc.main(["--write", "--tabs", name], session=s, now=at(16, 40)) == 2 and s.calls == [] and s.asked == []
    assert "is written" in capsys.readouterr().err


def test_a10_the_switch_and_the_dry_run(env):
    assert "TFB_BQ_ENTRY_GUARD: ${{ vars.TFB_BQ_ENTRY_GUARD || 'on' }}" in (ROOT / ".github" / "workflows" / "bq_archive.yml").read_text(encoding="utf-8")
    s = Dated(sheets=PAGES9, held=[NIGHT])
    assert arc.main(["--tabs", "Global_Markets"], session=s, now=at(16, 40)) == 0 and s.asked == [] and s.jobs == {}
    env.setenv("TFB_BQ_ENTRY_GUARD", "off")
    s.END = int(at(16, 41).timestamp() * 1000)
    assert arc.main(["--write", "--tabs", "Global_Markets"], session=s, now=at(16, 40)) == 0 and markets(s) == ["global_markets"]
