"""evidence_board 1.3.0 (12 Dec 2026): a newer session in the archive rebuilds the board inside its gap.

WHY. On Saturday 12 Dec the board was built at 07:29 Riyadh on bars to 10 Dec; Friday's bars reached the archive
later in the morning, and the three runs that followed the Daily Plan's cuts were each held back by the 6-hour gap.
The market-state row and the chance figures the action page copies stayed one session behind until the afternoon.

Pinned here:
  F1 page_bars reads the board's own "Bars to" per market; a page without the table gives {}
  F2 newer_sessions: later is newer; equal, earlier, unreadable or a market the page does not show is not
  F3 sql_last_session: one SELECT on the date-partitioned source table, 14 days, 200 names
  F4 fresh_reason: the floor, the page without a date, no newer session, a newer one, an archive that does not answer;
     the row the page keeps (seen_line, page_seen, later_of)
  F5 a run inside the gap: the 12 Dec case rebuilds; an up-to-date board asks one question and writes nothing;
     one session rebuilds the board once, by the row the page keeps; a build past the gap carries the row forward
  F6 a board younger than the floor is left alone without a question; the floor is a setting
  F7 by hand (gap 0) and past the gap nothing changes: no question is asked
  F8 the question never ends a run: a fault leaves the board as the gap would
  F9 version, header, workflow setting and pins

Offline fakes only (the harness of tests/test_evidence_board.py). No symbol or figure of a holding appears.
Run: pytest -q tests/test_evidence_board_v130_fresh.py
"""
from __future__ import annotations

import pytest
import yaml

from scripts import evidence_board as eb
from tests.test_evidence_board import LEDGER, NOW, ROOT, Book, Sheet, fake_query


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    """The suite's own environment (tests/test_evidence_board.py)."""
    for name in list(__import__("os").environ):
        if name.startswith("TFB_EVIDENCE") or name.startswith("TFB_BQ_"):
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("TFB_BQ_PROJECT", "proj-1")

BUILT_2H = "Built 2026-11-12 05:40 Riyadh · evidence_board 1.2.2 · SHADOW"            # 2 h before NOW


def page(us="2026-11-10", sr="2026-11-10", built=BUILT_2H, seen=""):
    return [["EVIDENCE BOARD - what the archive says works, measured again on every run"], [built], [seen] if seen else [],
            ["1. MARKET STATE"],
            ["Market", "Bars to", "Above 50-day avg", "Above 200-day avg", "State"],
            ["US", us, "20.4%", "24.7%", "WASHED OUT"], ["Tadawul", sr, "36.6%", "18.7%", "WASHED OUT"], [],
            ["2. NAMES - Daily Plan picks first, then INVESTABLE names by shadow score (10)"],
            ["Symbol", "Name"], ["QQA.US", "Invented name"]]


def asker(rows=None, fault=None):
    """fake_query of the suite, plus the 1.3.0 question; `seen` collects every SQL."""
    def q(session, project, location, sql, **kw):
        if "symbol_bars_daily" in sql:
            session.append(sql)
            if fault is not None:
                raise fault
            return list(rows or [])
        return fake_query(session, project, location, sql, **kw)
    return q


def run(monkeypatch, values, rows=None, fault=None, gap="6", floor=None):
    monkeypatch.setenv("TFB_EVIDENCE_MIN_GAP_H", gap)
    if floor is None:
        monkeypatch.delenv("TFB_EVIDENCE_FRESH_MIN_H", raising=False)
    else:
        monkeypatch.setenv("TFB_EVIDENCE_FRESH_MIN_H", floor)
    book, sqls = Book({"Evidence_Board": Sheet(values), "_Daily_Plan": Sheet(LEDGER)}), []
    code = eb.run_once(False, book=book, session=sqls, now=NOW, query=asker(rows, fault))
    return code, book, sqls


# ----------------------------------------------------------------------------- F1
def test_f1_page_bars_reads_the_boards_own_dates():
    assert eb.page_bars(page()) == {"US": "2026-11-10", "SR": "2026-11-10"}
    assert eb.page_bars(page(us="2026-11-11", sr="2026-11-09")) == {"US": "2026-11-11", "SR": "2026-11-09"}
    assert eb.page_bars(page(sr="")) == {"US": "2026-11-10"}                      # a market without a date is left out
    assert eb.page_bars(page(us="yesterday")) == {"SR": "2026-11-10"}             # so is a date that does not read
    assert eb.page_bars([["EVIDENCE BOARD"], [BUILT_2H]]) == {} == eb.page_bars([]) == eb.page_bars([[]])
    only_us = page()
    del only_us[6]                                                                # the table ends at the first empty row
    assert eb.page_bars(only_us) == {"US": "2026-11-10"}
    other = page()
    other.insert(7, ["Other", "2026-11-11", "x", "y", "z"])
    assert eb.page_bars(other) == {"US": "2026-11-10", "SR": "2026-11-10", "OTHER": "2026-11-11"}
    names = page()
    names[9:9] = [["Market", "not the header"], ["US", "2026-01-01"]]             # only the "Market | Bars to" table
    assert eb.page_bars(names)["US"] == "2026-11-10"
    odd = page()
    odd.insert(7, ["Qatar", "2026-11-11", "x", "y", "z"])                        # a market the board has no code for
    assert eb.page_bars(odd) == {"US": "2026-11-10", "SR": "2026-11-10"}
    early = page()
    early[3:3] = [["Market", "a note"], ["US", "2026-01-01"], []]                 # a look-alike above the real table
    assert eb.page_bars(early) == {"US": "2026-11-10", "SR": "2026-11-10"}


def test_f1_the_run_reads_the_stamp_and_the_table_in_one_read(monkeypatch):
    asked = []

    class Recording(Sheet):
        def get(self, rng):
            asked.append(rng)
            return super().get(rng)
    monkeypatch.setenv("TFB_EVIDENCE_MIN_GAP_H", "6")
    book, sqls = Book({"Evidence_Board": Recording(page()), "_Daily_Plan": Sheet(LEDGER)}), []
    assert eb.run_once(False, book=book, session=sqls, now=NOW,
                       query=asker([{"m": "US", "d": "2026-11-10"}])) == 0
    assert asked == ["A1:B12"]                                                    # one read: rows 1-3 and the table


# ----------------------------------------------------------------------------- F2
@pytest.mark.parametrize("rows, want", [
    ([{"m": "US", "d": "2026-11-11"}, {"m": "SR", "d": "2026-11-10"}], ["US 2026-11-11 (the board: 2026-11-10)"]),
    ([{"m": "US", "d": "2026-11-11"}, {"m": "SR", "d": "2026-11-11"}],
     ["Tadawul 2026-11-11 (the board: 2026-11-10)", "US 2026-11-11 (the board: 2026-11-10)"]),
    ([{"m": "US", "d": "2026-11-10"}, {"m": "SR", "d": "2026-11-10"}], []),       # the same session
    ([{"m": "US", "d": "2026-11-09"}], []),                                       # an older one
    ([{"m": "US", "d": None}, {"m": "SR", "d": ""}, {"m": "US", "d": "11 Nov"}], []),
    ([{"m": "US", "d": "tomorrow"}, {"m": "SR", "d": "2026-11-11T00:00:00"}], []),   # a date that does not read
    ([{"m": "OTHER", "d": "2026-12-31"}, {"m": "XX", "d": "2026-12-31"}], []),    # a market the page does not show
    ([], []), (None, []),
])
def test_f2_newer_sessions(rows, want):
    assert eb.newer_sessions({"US": "2026-11-10", "SR": "2026-11-10"}, rows) == want
    assert eb.newer_sessions({}, rows) == []


# ----------------------------------------------------------------------------- F3
def test_f3_the_question_is_one_small_select():
    sql = eb.sql_last_session("proj-1.tfb_archive")
    assert sql.startswith("SELECT m, CAST(MAX(date) AS STRING) d FROM (SELECT CASE WHEN symbol LIKE '%.SR' THEN 'SR' ELSE 'US' END m")
    assert "FROM `proj-1.tfb_archive.symbol_bars_daily` WHERE close>0" in sql     # the partitioned source, not the view
    assert "date >= DATE_SUB(CURRENT_DATE(), INTERVAL 14 DAY)" in sql and "HAVING n >= 200" in sql
    assert "v_symbol_candles" not in sql and sql.count("SELECT") == 2
    assert eb.FRESH_MIN_NAMES == 200 > 150 and eb.FRESH_DAYS == 14                # stricter than the state query's 150
    assert "HAVING n>=150" in eb.sql_state("proj-1.tfb_archive")
    seen = []

    class S:
        def post(self, url, timeout=None, json=None):
            seen.append(json["query"])
            return type("R", (), {"status_code": 200, "text": "", "json": lambda s: {
                "jobComplete": True, "schema": {"fields": [{"name": "m"}, {"name": "d"}]},
                "rows": [{"f": [{"v": "US"}, {"v": "2026-11-11"}]}]}})()
    assert eb.bq_query(S(), "proj-1", "US", sql) == [{"m": "US", "d": "2026-11-11"}] and seen == [sql]   # it passes the SELECT-only check


# ----------------------------------------------------------------------------- F4
def test_f4_fresh_reason(monkeypatch):
    monkeypatch.delenv("TFB_EVIDENCE_FRESH_MIN_H", raising=False)
    calls = []

    def ask(rows=None, fault=None):
        def f():
            calls.append(1)
            if fault is not None:
                raise fault
            return rows or []
        return f
    newer = [{"m": "US", "d": "2026-11-11"}]
    assert eb.fresh_reason(page(), 0.5, ask(newer)) == {"rebuild": False, "asked": False, "words": "", "seen": {}} and calls == []
    assert eb.fresh_reason([["x"]], 2.0, ask(newer)) == {
        "rebuild": False, "asked": False, "words": "; its page shows no bars date to compare", "seen": {}} and calls == []
    assert eb.fresh_reason(page(), 2.0, ask([{"m": "US", "d": "2026-11-10"}])) == {
        "rebuild": False, "asked": True, "words": "; no newer session in the archive", "seen": {}}
    assert eb.fresh_reason(page(), 2.0, ask(newer)) == {
        "rebuild": True, "asked": True, "words": "US 2026-11-11 (the board: 2026-11-10)", "seen": {"US": "2026-11-11"}}
    assert eb.fresh_reason(page(), 1.0, ask(newer))["rebuild"] is True            # exactly the floor
    lost = type("ReadTimeout", (Exception,), {})("no answer")
    assert eb.fresh_reason(page(), 2.0, ask(fault=lost)) == {
        "rebuild": False, "asked": True, "seen": {},
        "words": "; the archive did not say whether a newer session is in (ReadTimeout)"}
    assert len(calls) == 4


def test_f4_the_row_the_page_keeps():
    """The sessions a rebuild was made for: written in the third row, read back, and the later date kept."""
    assert eb.seen_line({}) == "" == eb.seen_line({"US": "soon"})
    assert eb.seen_line({"SR": "2026-11-10", "US": "2026-11-11"}) == "Archive sessions seen: Tadawul 2026-11-10 · US 2026-11-11"
    line = eb.seen_line({"US": "2026-11-11"})
    assert line == "Archive sessions seen: US 2026-11-11"
    assert eb.page_seen(page(seen=line)) == {"US": "2026-11-11"}
    assert eb.page_seen(page(seen="Archive sessions seen: Tadawul 2026-11-10 · US 2026-11-11")) == {
        "SR": "2026-11-10", "US": "2026-11-11"}
    assert eb.page_seen(page()) == {} == eb.page_seen([]) == eb.page_seen([[], ["x"]])
    assert eb.page_seen(page(seen="Archive sessions seen: Qatar 2026-11-11 · US someday")) == {}
    far = page() + [["x"], ["y"], [line]]                                         # row 14: only the top 12 rows are read
    assert eb.page_seen(far) == {} and eb.page_seen(page() + [[line]]) == {"US": "2026-11-11"}   # row 12 is
    assert eb.later_of({"US": "2026-11-10"}, {"US": "2026-11-11", "SR": "2026-11-09"}) == {"US": "2026-11-11", "SR": "2026-11-09"}
    assert eb.later_of({"US": "2026-11-11"}, {"US": "2026-11-10"}) == {"US": "2026-11-11"}
    assert eb.later_of({}, {}) == {}
    rows = eb.page_rows({"states": [], "names": [], "factors": [], "stability": [], "sr_shadow": [], "gate": [],
                         "archive_line": line}, "2026-11-12 07:40")
    assert rows[2][0] == line and rows[3][0] == "1. MARKET STATE" and eb.page_seen(rows) == {"US": "2026-11-11"}
    blank = eb.page_rows({"states": [], "names": [], "factors": [], "stability": [], "sr_shadow": [], "gate": []},
                         "2026-11-12 07:40")
    assert blank[2] == [""] * eb.WIDTH and blank[3][0] == "1. MARKET STATE"       # no row to keep: the 1.2.2 page


# ----------------------------------------------------------------------------- F5
def test_f5_the_morning_of_12_dec_rebuilds(monkeypatch, capsys):
    code, book, sqls = run(monkeypatch, page(), rows=[{"m": "US", "d": "2026-11-11"}, {"m": "SR", "d": "2026-11-10"}])
    out = capsys.readouterr().out
    assert code == 0 and len(sqls) == 6 and "symbol_bars_daily" in sqls[0]        # the question, then the five queries
    assert book.tabs["Evidence_Board"].updates >= 1 and "_Evidence_Log" in book.tabs
    assert ("the board was built 2.0 h ago (under the 6 h gap) and the archive holds a newer session - "
            "US 2026-11-11 (the board: 2026-11-10): rebuilding") in out
    assert "nothing queried" not in out and "nothing written" not in out


def test_f5_an_up_to_date_board_asks_once_and_writes_nothing(monkeypatch, capsys):
    code, book, sqls = run(monkeypatch, page(), rows=[{"m": "US", "d": "2026-11-10"}, {"m": "SR", "d": "2026-11-10"}])
    out = capsys.readouterr().out
    assert code == 0 and len(sqls) == 1 and "symbol_bars_daily" in sqls[0]
    assert book.tabs["Evidence_Board"].updates == 0 and "_Evidence_Log" not in book.tabs
    assert "the board was built 2.0 h ago (under the 6 h gap); no newer session in the archive: nothing written" in out
    assert "queried" not in out                                                   # one question was asked, and the line says so


def test_f5_one_session_rebuilds_the_board_once(monkeypatch, capsys):
    """The outside review's case: the archive shows a session the board's stricter state query cannot date yet, so
    a rebuild leaves "Bars to" where it was. The rebuild wrote the session in the page's third row; the next runs
    read it there and do not rebuild again."""
    newer = [{"m": "US", "d": "2026-11-11"}, {"m": "SR", "d": "2026-11-10"}]
    code, book, sqls = run(monkeypatch, page(), rows=newer)                       # the first run: one rebuild
    written = book.tabs["Evidence_Board"].values
    assert code == 0 and len(sqls) == 6
    assert written[2][0] == "Archive sessions seen: Tadawul 2026-11-10 · US 2026-11-11"
    capsys.readouterr()
    # the fake state query still dates the board 2026-11-10 or earlier; make the page say so, two hours on
    stuck = page(seen=written[2][0])
    code, book, sqls = run(monkeypatch, stuck, rows=newer)
    assert code == 0 and len(sqls) == 1 and book.tabs["Evidence_Board"].updates == 0
    assert "no newer session in the archive: nothing written" in capsys.readouterr().out
    code, book, sqls = run(monkeypatch, stuck, rows=[{"m": "US", "d": "2026-11-12"}])   # a later session: again once
    assert code == 0 and len(sqls) == 6
    assert book.tabs["Evidence_Board"].values[2][0] == "Archive sessions seen: Tadawul 2026-11-10 · US 2026-11-12"
    assert "US 2026-11-12 (the board: 2026-11-11)" in capsys.readouterr().out     # against the session it was rebuilt for


def test_f5_a_build_past_the_gap_carries_the_row_forward(monkeypatch):
    old = page(built="Built 2026-11-12 01:39 Riyadh · evidence_board 1.3.0", seen="Archive sessions seen: US 2026-11-11")
    code, book, sqls = run(monkeypatch, old)                                      # just over 6 h: built, no question
    assert code == 0 and len(sqls) == 5 and not any("symbol_bars_daily" in q for q in sqls)
    assert book.tabs["Evidence_Board"].values[2][0] == "Archive sessions seen: US 2026-11-11"
    code, book, sqls = run(monkeypatch, old, gap="0")                             # by hand: the page is not read first
    assert code == 0 and len(sqls) == 5 and book.tabs["Evidence_Board"].values[2][0] == ""
    code, book, sqls = run(monkeypatch, page(built="Built 2026-11-12 01:39 Riyadh · evidence_board 1.2.2"))
    assert code == 0 and book.tabs["Evidence_Board"].values[2][0] == ""           # nothing to carry: the row stays blank


# ----------------------------------------------------------------------------- F6
def test_f6_a_board_younger_than_the_floor_is_left_alone(monkeypatch, capsys):
    young = page(built="Built 2026-11-12 07:10 Riyadh · evidence_board 1.3.0")    # 30 minutes before NOW
    newer = [{"m": "US", "d": "2026-11-11"}]
    code, book, sqls = run(monkeypatch, young, rows=newer)
    assert code == 0 and sqls == [] and book.tabs["Evidence_Board"].updates == 0
    assert "the board was built 0.5 h ago (under the 6 h gap): nothing queried, nothing written" in capsys.readouterr().out
    code, book, sqls = run(monkeypatch, young, rows=newer, floor="0")             # the floor is a setting
    assert code == 0 and len(sqls) == 6
    code, book, sqls = run(monkeypatch, page(), rows=newer, floor="6")            # at the gap or more: the rule is off
    assert code == 0 and sqls == [] and book.tabs["Evidence_Board"].updates == 0
    code, book, sqls = run(monkeypatch, page(), rows=newer, floor="48")           # the workflow's rollback value
    assert code == 0 and sqls == []


# ----------------------------------------------------------------------------- F7
def test_f7_by_hand_and_past_the_gap_nothing_changes(monkeypatch):
    for gap in ("0", ""):                                                         # by hand: always rebuilt, no question
        code, book, sqls = run(monkeypatch, page(), rows=[{"m": "US", "d": "2026-11-11"}], gap=gap)
        assert code == 0 and len(sqls) == 5 and not any("symbol_bars_daily" in q for q in sqls)
    old = page(built="Built 2026-11-12 01:39 Riyadh · evidence_board 1.2.2")      # just over 6 h: rebuilt, no question
    code, book, sqls = run(monkeypatch, old, rows=[{"m": "US", "d": "2026-11-10"}])
    assert code == 0 and len(sqls) == 5 and not any("symbol_bars_daily" in q for q in sqls)


def test_f7_a_page_without_the_table_is_the_gap_as_before(monkeypatch, capsys):
    bare = [["EVIDENCE BOARD"], [BUILT_2H]]
    code, book, sqls = run(monkeypatch, bare, rows=[{"m": "US", "d": "2026-11-11"}])
    assert code == 0 and sqls == [] and book.tabs["Evidence_Board"].updates == 0
    assert ("the board was built 2.0 h ago (under the 6 h gap); its page shows no bars date to compare: "
            "nothing queried, nothing written") in capsys.readouterr().out


# ----------------------------------------------------------------------------- F8
@pytest.mark.parametrize("fault", [RuntimeError("BigQuery refused the query (HTTP 403): Access Denied"),
                                   type("ReadTimeout", (Exception,), {})("Read timed out."), KeyError("rows")])
def test_f8_the_question_never_ends_a_run(fault, monkeypatch, capsys):
    code, book, sqls = run(monkeypatch, page(), fault=fault)
    out = capsys.readouterr().out
    assert code == 0 and len(sqls) == 1 and book.tabs["Evidence_Board"].updates == 0
    assert "the archive did not say whether a newer session is in (%s): nothing written" % type(fault).__name__ in out
    assert "ERROR" not in out


# ----------------------------------------------------------------------------- F9
def test_f9_version_header_workflow_and_pins():
    doc = eb.__doc__ or ""
    assert eb.__version__ in ("1.3.0", "1.3.1") and "v%s (2026-12-12)" % eb.__version__ in doc
    assert "1.3.0: A NEWER SESSION IN THE ARCHIVE REBUILDS THE BOARD INSIDE ITS GAP" in doc
    assert "1.2.2: A QUERY BIGQUERY DID NOT ANSWER IS ASKED AGAIN" in doc         # the history stays
    raw = (ROOT / ".github/workflows/evidence_board.yml").read_text(encoding="utf-8")
    wf = yaml.safe_load(raw)
    step = [s for s in wf["jobs"]["evidence"]["steps"] if "evidence_board.py" in str(s.get("run", ""))][0]
    assert step["env"]["TFB_EVIDENCE_FRESH_MIN_H"] == "${{ vars.TFB_EVIDENCE_FRESH_MIN_H || '1' }}"
    assert step["env"]["TFB_EVIDENCE_MIN_GAP_H"] == (
        "${{ github.event_name == 'workflow_run' && (vars.TFB_EVIDENCE_MIN_GAP_H || '6') || '0' }}")
    assert "# VERSION 1.3.0 (2026-12-12)" in raw and "# (1.2.0, 2026-11-12)" in raw
    assert "Rollback: repository variable TFB_EVIDENCE_FRESH_MIN_H=48." in raw
    assert '("evidence_board", "%s", "evidence board")' % eb.__version__ in (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
