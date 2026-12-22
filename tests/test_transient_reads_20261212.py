"""Two readers that gave up at the first passing fault (12 Dec 2026).

archive_to_bigquery 1.3.0 - run 48931287178 (12 Dec 04:32 UTC) met HTTP 429 "Read requests per minute per user" on
sixteen of its eighteen tabs, in the minutes after the morning sync when about twenty jobs read the workbook, and
gave each tab up at once: 2/18 tabs, a red run. read_tab() now reads a tab again as scripts/sheets_quota says.

evidence_board 1.2.2 - run 48937853068 (12 Dec 05:44 UTC): the Selection Audit ended red on one BigQuery read
time-out and wrote nothing. bq_query(), which sixteen other scripts share, now asks again.

Pinned here:
  A1 a quota answer is waited out and the tab is read (65 s, then 65 s), two more tries at most
  A2 a passing server fault and a read with no answer use their own waits (15/30 and 30/60)
  A3 a refusal that will not pass is raised at once, with the 1.2.0 words
  A4 the run's waiting budget: every tab shares it; past it a tab is given up as before
  A5 a whole run: the morning of 12 Dec played again ends with every tab loaded and exit 0
  A6 a workbook that stays shut ends the run in bounded time with the failed tabs listed
  B1 bq_passing_fault: what passes by itself and what does not
  B2 bq_query asks again after a lost answer and returns the rows; two more tries at most
  B3 a refused query, a 4xx and a query that did not finish are not asked again
  B4 only a SELECT runs, and a refused statement never reaches the session
  C1 versions, headers, pins and the lane

Offline fakes only. Every tab name is the archive's own; no symbol or figure of a holding appears.
Run: pytest -q tests/test_transient_reads_20261212.py
"""
from __future__ import annotations

import pytest

from scripts import archive_to_bigquery as arc
from scripts import evidence_board as eb
from scripts import sheets_quota as sq
from tests.test_bq_archive import DATASET, NOW, PROJECT, ROOT, SID, TABS3, FakeSession, Resp


@pytest.fixture
def env(monkeypatch):
    """The archive suite's environment (tests/test_bq_archive.py)."""
    monkeypatch.setenv("TFB_BQ_ARCHIVE", "on")
    monkeypatch.setenv("TFB_BQ_PROJECT", PROJECT)
    monkeypatch.setenv("TFB_BQ_DATASET", DATASET)
    monkeypatch.setenv("DEFAULT_SPREADSHEET_ID", SID)
    monkeypatch.setenv("GITHUB_RUN_ID", "40500000001")
    monkeypatch.setattr(arc.time, "sleep", lambda s: None)
    return monkeypatch


QUOTA = {"error": {"message": "Quota exceeded for quota metric 'Read requests' and limit 'Read requests per minute "
                              "per user' of service 'sheets.googleapis.com'"}}


class Busy(FakeSession):
    """The Sheets API answers `status` to the first `times` reads of each tab in `tabs` (all tabs when None)."""

    def __init__(self, *a, status=429, times=1, tabs=None, body=None, raises=None, **k):
        super().__init__(*a, **k)
        self.status, self.times, self.only, self.body, self.raises = status, times, tabs, body, raises
        self.seen = {}

    def get(self, url, timeout=None, **kw):
        if url.startswith(arc.SHEETS_API):
            tab = url.split("/values/")[1].split("?")[0]
            if self.only is None or any(t in tab for t in self.only):
                self.seen[tab] = self.seen.get(tab, 0) + 1
                if self.seen[tab] <= self.times:
                    self.calls.append(("GET", url))
                    if self.raises is not None:
                        raise self.raises
                    return Resp(self.status, QUOTA if self.body is None else self.body)
        return super().get(url, timeout=timeout, **kw)


def reads(session, tab):
    return sum(1 for kind, url in session.calls if kind == "GET" and url.startswith(arc.SHEETS_API) and tab in url)


# ----------------------------------------------------------------------------- A1
@pytest.mark.parametrize("times, waits", [(1, [65.0]), (2, [65.0, 65.0])])
def test_a1_a_quota_answer_is_waited_out(times, waits):
    s, slept, said = Busy(times=times), [], []
    values = arc.read_tab(s, "sheet", "Calendar_Events", sleep=slept.append, say=said.append)
    assert values == s.sheets["Calendar_Events"] and slept == waits and reads(s, "Calendar_Events") == times + 1
    assert said[0] == "Calendar_Events: HTTP 429 - waiting 65 s, then try 2 of 3"
    assert len(said) == times and (times == 1 or said[1] == "Calendar_Events: HTTP 429 - waiting 65 s, then try 3 of 3")


def test_a1_a_quota_answer_without_words_is_known_by_its_status():
    s, slept = Busy(times=1, body={}), []                                     # HTTP 429 and an empty body
    assert arc.read_tab(s, "sheet", "Calendar_Events", sleep=slept.append, say=lambda m: None) == s.sheets["Calendar_Events"]
    assert slept == [65.0]


def test_a1_three_quota_answers_give_the_tab_up():
    s, slept = Busy(times=3), []
    with pytest.raises(arc.SheetReadError) as e:
        arc.read_tab(s, "sheet", "Calendar_Events", sleep=slept.append, say=lambda m: None)
    assert slept == [65.0, 65.0] and reads(s, "Calendar_Events") == 3 == arc.READ_RETRIES + 1
    assert str(e.value).startswith("read Calendar_Events: HTTP 429: Quota exceeded for quota metric 'Read requests'")
    assert e.value.response.status_code == 429 and isinstance(e.value, RuntimeError)


# ----------------------------------------------------------------------------- A2
@pytest.mark.parametrize("status, waits", [(503, [15.0, 30.0]), (500, [15.0, 30.0]), (502, [15.0, 30.0]),
                                           (504, [15.0, 30.0])])
def test_a2_a_passing_server_fault_uses_its_own_waits(status, waits):
    s, slept, said = Busy(status=status, times=2, body={"error": {"message": "The service is currently unavailable."}}), [], []
    assert arc.read_tab(s, "sheet", "Calendar_Events", sleep=slept.append, say=said.append) == s.sheets["Calendar_Events"]
    assert slept == waits and said[0] == "Calendar_Events: HTTP %d - waiting 15 s, then try 2 of 3" % status


def test_a2_a_read_with_no_answer_uses_its_own_waits():
    lost = type("ReadTimeout", (Exception,), {})("HTTPSConnectionPool(host='sheets.googleapis.com'): Read timed out.")
    s, slept, said = Busy(times=2, raises=lost), [], []
    assert arc.read_tab(s, "sheet", "Calendar_Events", sleep=slept.append, say=said.append) == s.sheets["Calendar_Events"]
    assert slept == [30.0, 60.0] == list(sq.READ_WAITS)
    assert said == ["Calendar_Events: ReadTimeout - waiting 30 s, then try 2 of 3",
                    "Calendar_Events: ReadTimeout - waiting 60 s, then try 3 of 3"]
    s = Busy(times=3, raises=lost)
    with pytest.raises(Exception) as e:
        arc.read_tab(s, "sheet", "Calendar_Events", sleep=lambda w: None, say=lambda m: None)
    assert e.value is lost                                                   # the fault itself, unchanged


def test_a2_the_waits_are_the_shared_rule():
    assert arc.READ_RETRIES == sq.RETRIES == 2
    for attempt in (1, 2):
        assert sq.wait_for_read(arc.SheetReadError("read x: HTTP 429", Resp(429, QUOTA)), attempt) == sq.WAITS[attempt - 1]
        assert sq.wait_for_read(arc.SheetReadError("read x: HTTP 503", Resp(503)), attempt) == sq.SERVER_WAITS[attempt - 1]
    assert sq.wait_for_read(arc.SheetReadError("read x: HTTP 429", Resp(429, {})), 1) == 65.0   # no message: the status


# ----------------------------------------------------------------------------- A3
@pytest.mark.parametrize("status, message", [(400, "Unable to parse range: Calendar_Events"), (403, "The caller does not have permission"),
                                             (401, "Request had invalid authentication credentials"), (404, "Not found")])
def test_a3_a_refusal_that_will_not_pass_is_raised_at_once(status, message):
    s, slept = Busy(status=status, times=5, body={"error": {"message": message}}), []
    with pytest.raises(arc.SheetReadError) as e:
        arc.read_tab(s, "sheet", "Calendar_Events", sleep=slept.append, say=lambda m: None)
    assert slept == [] and reads(s, "Calendar_Events") == 1
    assert str(e.value) == "read Calendar_Events: HTTP %d: %s" % (status, message)   # the 1.2.0 words


def test_a3_the_busy_workbooks_404_is_read_again():
    """sheets_quota 1.2.0: a workbook that has just been written answers 'Requested entity was not found'."""
    s, slept = Busy(status=404, times=1, body={"error": {"message": "Requested entity was not found."}}), []
    assert arc.read_tab(s, "sheet", "Calendar_Events", sleep=slept.append, say=lambda m: None) == s.sheets["Calendar_Events"]
    assert slept == [30.0]


# ----------------------------------------------------------------------------- A4
def test_a4_the_runs_waiting_budget_is_shared():
    budget, slept = {"left": 100.0}, []
    s = Busy(times=1)
    assert arc.read_tab(s, "sheet", "Calendar_Events", sleep=slept.append, say=lambda m: None, budget=budget)
    assert slept == [65.0] and budget == {"left": 35.0}
    with pytest.raises(arc.SheetReadError):                                   # 65 s is more than the 35 s left
        arc.read_tab(Busy(times=1), "sheet", "Calendar_Events", sleep=slept.append, say=lambda m: None, budget=budget)
    assert slept == [65.0] and budget == {"left": 35.0}                       # nothing more was waited
    budget = {"left": 65.0}                                                   # exactly enough for one wait
    assert arc.read_tab(Busy(times=1), "sheet", "Calendar_Events", sleep=slept.append, say=lambda m: None, budget=budget)
    assert budget == {"left": 0.0}
    assert arc.READ_WAIT_BUDGET_S == 600.0


def test_a4_no_budget_means_the_tabs_own_limit_only():
    s, slept = Busy(times=2), []
    assert arc.read_tab(s, "sheet", "Calendar_Events", sleep=slept.append, say=lambda m: None, budget=None)
    assert slept == [65.0, 65.0]


# ----------------------------------------------------------------------------- A5
def test_a5_the_morning_of_12_dec_played_again(env, capsys):
    """Every tab meets the quota once, as on 12 Dec; each is read again and the run ends whole."""
    slept = []
    s = Busy(times=1, tables={"top_10_investments", "selection_log", "calendar_events"})
    assert arc.main(["--write", "--tabs", TABS3], session=s, now=NOW, sleep=slept.append) == 0
    err = capsys.readouterr().err
    assert slept == [65.0, 65.0, 65.0] and "done: 3/3 tab(s)" in err and "FAILED" not in err
    assert err.count("HTTP 429 - waiting 65 s, then try 2 of 3") == 3
    assert sorted(s.uploads) == ["calendar_events", "selection_log", "top_10_investments"]
    plain = FakeSession(tables={"top_10_investments", "selection_log", "calendar_events"})
    assert arc.main(["--write", "--tabs", TABS3], session=plain, now=NOW, sleep=slept.append) == 0
    assert sorted(plain.uploads) == sorted(s.uploads)
    for table in plain.uploads:                                               # the same rows reach BigQuery
        assert len(s.uploads[table]) == len(plain.uploads[table])


def test_a5_a_clean_run_waits_for_nothing(env, capsys):
    slept = []
    s = FakeSession(tables={"top_10_investments", "selection_log", "calendar_events"})
    assert arc.main(["--write", "--tabs", TABS3], session=s, now=NOW, sleep=slept.append) == 0
    assert slept == [] and "waiting" not in capsys.readouterr().err


# ----------------------------------------------------------------------------- A6
def test_a6_a_workbook_that_stays_shut_ends_in_bounded_time(env, capsys, monkeypatch):
    slept = []
    monkeypatch.setattr(arc, "READ_WAIT_BUDGET_S", 200.0)
    s = Busy(times=99, tables={"top_10_investments", "selection_log", "calendar_events"})
    assert arc.main(["--write", "--tabs", TABS3], session=s, now=NOW, sleep=slept.append) == 1
    err = capsys.readouterr().err
    assert slept == [65.0, 65.0, 65.0] and sum(slept) <= 200.0                # 2 waits on the first tab, 1 on the next
    assert "done: 0/3 tab(s)" in err and "FAILED: Top_10_Investments, _Selection_Log, Calendar_Events" in err
    assert err.count("ERROR ") == 3 and "HTTP 429: Quota exceeded" in err
    assert s.uploads == {}


def test_a6_one_tab_that_stays_refused_does_not_stop_the_others(env, capsys):
    slept = []
    s = Busy(times=99, tabs=("_Selection_Log",), tables={"top_10_investments", "selection_log", "calendar_events"})
    assert arc.main(["--write", "--tabs", TABS3], session=s, now=NOW, sleep=slept.append) == 1
    err = capsys.readouterr().err
    assert slept == [65.0, 65.0] and "done: 2/3 tab(s)" in err and "FAILED: _Selection_Log" in err
    assert sorted(s.uploads) == ["calendar_events", "top_10_investments"]


# ----------------------------------------------------------------------------- B: bq_query
class BQ:
    """A BigQuery session: the first `fail` posts raise `fault` or answer `status`; then one finished result."""

    def __init__(self, fail=0, fault=None, status=200, text="", complete=True):
        self.fail, self.fault, self.status, self.text, self.complete = fail, fault, status, text, complete
        self.posts, self.gets = 0, 0

    def _answer(self):
        return type("R", (), {"status_code": 200, "text": "", "json": lambda self_: {
            "jobComplete": True, "schema": {"fields": [{"name": "n", "type": "INTEGER"}]},
            "rows": [{"f": [{"v": "7"}]}]}})()

    def post(self, url, timeout=None, json=None):
        self.posts += 1
        if self.posts <= self.fail:
            if self.fault is not None:
                raise self.fault
            return type("R", (), {"status_code": self.status, "text": self.text, "json": lambda self_: {}})()
        if not self.complete:
            return type("R", (), {"status_code": 200, "text": "", "json": lambda self_: {
                "jobComplete": False, "jobReference": {"jobId": "j1", "location": "US"}}})()
        return self._answer()

    def get(self, url, timeout=None):
        self.gets += 1
        return type("R", (), {"status_code": 200, "text": "", "json": lambda self_: {
            "jobComplete": False, "jobReference": {"jobId": "j1", "location": "US"}}})()


def named(name, base=Exception, text="x"):
    return type(name, (base,), {})(text)


LOST = [named("ReadTimeout", text="HTTPSConnectionPool(host='bigquery.googleapis.com', port=443): Read timed out. "
                                  "(read timeout=120)"),
        named("ConnectTimeout"), named("ConnectionError"), named("ChunkedEncodingError"), named("ProtocolError"),
        TimeoutError("timed out"), ConnectionResetError("reset by peer"),
        RuntimeError("BigQuery refused the query (HTTP 503): backendError"),
        RuntimeError("BigQuery refused the query (HTTP 500): internal"), RuntimeError("BigQuery refused the query (HTTP 502): x"),
        RuntimeError("BigQuery refused the query (HTTP 504): x"), RuntimeError("BigQuery refused the query (HTTP 429): rateLimitExceeded"),
        RuntimeError("BigQuery refused the result read (HTTP 503)")]
STAYS = [RuntimeError("BigQuery refused the query (HTTP 400): Syntax error: Unexpected keyword"),
         RuntimeError("BigQuery refused the query (HTTP 403): Access Denied"), RuntimeError("BigQuery refused the query (HTTP 404): Not found"),
         RuntimeError("BigQuery refused the result read (HTTP 401)"), RuntimeError("BigQuery did not finish the query in 300 s"),
         RuntimeError("only a SELECT may run here"), ValueError("HTTP 503 in a value, not this module's wording"),
         KeyError("rows"), RuntimeError("a table named HTTP 503 is not a status")]


# ----------------------------------------------------------------------------- B1
@pytest.mark.parametrize("fault", LOST, ids=lambda e: type(e).__name__ + ":" + str(e)[:28])
def test_b1_what_passes_by_itself(fault):
    assert eb.bq_passing_fault(fault)


@pytest.mark.parametrize("fault", STAYS, ids=lambda e: type(e).__name__ + ":" + str(e)[:28])
def test_b1_what_does_not(fault):
    assert not eb.bq_passing_fault(fault)


# ----------------------------------------------------------------------------- B2
@pytest.mark.parametrize("fail, waits", [(0, []), (1, [15.0]), (2, [15.0, 45.0])])
def test_b2_a_lost_answer_is_asked_again(fail, waits, capsys):
    s, slept = BQ(fail=fail, fault=LOST[0]), []
    assert eb.bq_query(s, "p", "US", "SELECT 7 AS n", sleep=slept.append) == [{"n": "7"}]
    assert slept == waits and s.posts == fail + 1
    out = capsys.readouterr().out
    assert out.count("BigQuery: ReadTimeout - waiting") == fail
    if fail:
        assert "[evidence %s] BigQuery: ReadTimeout - waiting 15 s, then try 2 of 3" % eb.__version__ in out
    if fail == 2:
        assert "BigQuery: ReadTimeout - waiting 45 s, then try 3 of 3" in out


def test_b2_three_lost_answers_end_the_query():
    s, slept = BQ(fail=3, fault=LOST[0]), []
    with pytest.raises(Exception) as e:
        eb.bq_query(s, "p", "US", "SELECT 7 AS n", sleep=slept.append)
    assert e.value is LOST[0] and slept == [15.0, 45.0] and s.posts == 3 == len(eb.BQ_RETRY_WAITS) + 1


def test_b2_a_passing_http_answer_is_asked_again(capsys):
    s, slept = BQ(fail=1, status=503, text="backendError"), []
    assert eb.bq_query(s, "p", "US", "SELECT 7 AS n", sleep=slept.append) == [{"n": "7"}]
    assert slept == [15.0] and s.posts == 2
    assert "BigQuery: HTTP 503 - waiting 15 s, then try 2 of 3" in capsys.readouterr().out


def test_b2_the_selection_audit_reads_through_it():
    src = (ROOT / "scripts/selection_audit.py").read_text(encoding="utf-8")
    assert "from scripts.evidence_board import bq_query as query" in src
    sharers = [p.name for p in sorted((ROOT / "scripts").glob("*.py"))
               if "from scripts.evidence_board import bq_query" in p.read_text(encoding="utf-8")]
    assert len(sharers) == 16 and "selection_audit.py" in sharers           # the header's count


# ----------------------------------------------------------------------------- B3
@pytest.mark.parametrize("status, text", [(400, "Syntax error"), (403, "Access Denied"), (404, "Not found: Table")])
def test_b3_a_refused_query_is_not_asked_again(status, text):
    s, slept = BQ(fail=9, status=status, text=text), []
    with pytest.raises(RuntimeError) as e:
        eb.bq_query(s, "p", "US", "SELECT 7 AS n", sleep=slept.append)
    assert slept == [] and s.posts == 1
    assert str(e.value) == "BigQuery refused the query (HTTP %d): %s" % (status, text)   # the 1.2.1 words


def test_b3_a_query_that_did_not_finish_is_not_asked_again():
    s, slept = BQ(complete=False), []
    with pytest.raises(RuntimeError) as e:
        eb.bq_query(s, "p", "US", "SELECT 7 AS n", wait_s=-1.0, sleep=slept.append)
    assert "did not finish the query" in str(e.value) and s.posts == 1 and 15.0 not in slept and 45.0 not in slept


# ----------------------------------------------------------------------------- B4
@pytest.mark.parametrize("sql", ["DELETE FROM t WHERE TRUE", "SELECT 1; DROP TABLE t", "INSERT INTO t VALUES (1)",
                                 "  UPDATE t SET a = 1", "CREATE TABLE t AS SELECT 1"])
def test_b4_only_a_select_runs(sql):
    s, slept = BQ(fail=0), []
    with pytest.raises(RuntimeError, match="only a SELECT may run here"):
        eb.bq_query(s, "p", "US", sql, sleep=slept.append)
    assert s.posts == 0 and slept == []


# ----------------------------------------------------------------------------- C1
def test_c1_versions_headers_pins_and_the_lane():
    assert arc.__version__ in ("1.3.0", "1.4.0", "1.4.1") and "TFB BigQuery Archive - v%s" % arc.__version__ in (arc.__doc__ or "")   # 1.4.0: completion rows; 1.4.1: the entry day
    assert "v1.2.0 (26 Nov 2026" in (arc.__doc__ or "")                       # the history stays
    assert eb.__version__ in ("1.2.2", "1.3.0", "1.3.1") and "1.2.2: A QUERY BIGQUERY DID NOT ANSWER IS ASKED AGAIN" in (eb.__doc__ or "")
    assert "1.2.1: THE SHEETS QUOTA IS WAITED OUT" in (eb.__doc__ or "")
    assert sq.__version__ == "1.2.0"                                          # the shared rule is unchanged
    man = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("archive_to_bigquery", "%s", "bigquery archive")' % arc.__version__ in man
    assert '("evidence_board", "%s", "evidence board")' % eb.__version__ in man
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_transient_reads_20261212.py" in ci and "tests/test_release_read_timeout_v151.py" in ci
    assert "# VERSION 1.1.163 (2026-12-12)" in ci and "# VERSION 1.1.162 (2026-12-12)" in ci
    wf = (ROOT / ".github/workflows/bq_archive.yml").read_text(encoding="utf-8")
    assert "timeout-minutes: 75" in wf and arc.READ_WAIT_BUDGET_S < 75 * 60 / 4   # the budget fits the job
