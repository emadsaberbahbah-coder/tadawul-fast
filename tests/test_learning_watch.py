"""tests/test_learning_watch.py - scripts/learning_watch.py 1.0.0 (every learning record, read daily; observe only)."""
from __future__ import annotations

import datetime as dt
import re
import sys
from pathlib import Path

import pytest
import yaml

from scripts import learning_watch as lw
from tests.test_news_board import Book

UTC = dt.timezone.utc
NOW = dt.datetime(2026, 11, 25, 9, 40, tzinfo=UTC)          # Wed 25 Nov 2026, 12:40 Riyadh
SQL_DIR = Path("sql/bigquery")

ROWS = {
    "v_confidence_calibration": [
        {"item": "SA | HIGH", "period": None, "reading": "inverted: HIGH below MEDIUM", "n": "449", "effect": "-2.93",
         "t": None},
        {"item": "US | ALL", "period": None, "reading": None, "n": "1497", "effect": "1.21", "t": None},
        {"item": "SA | MEDIUM", "period": None, "reading": "inverted: HIGH below MEDIUM", "n": "171",
         "effect": "2.19", "t": None}],
    "v_trial_c2": [
        {"item": "forward from 2026-11-20 | 1W | C2_MINUS_CHAMPION", "period": "forward from 2026-11-20",
         "reading": "collecting: 3 of 20 days, 12 of 40 calls", "n": "12", "effect": "0.4", "t": "0.6"},
        {"item": "in-sample | 1W | C2_MINUS_CHAMPION", "period": "in-sample",
         "reading": "C-2 ahead: the owner may consider it", "n": "300", "effect": "1.1", "t": "3.0"}],
    "v_news_trend_learning": [
        {"item": "forward from 2026-11-24 | good news, price agreed | all | 5", "period": "forward from 2026-11-24",
         "reading": "works as expected", "n": "30", "effect": "0.9", "t": "2.4"},
        {"item": "history, rules fixed before reading it | big rise, no news | all | 5",
         "period": "history, rules fixed before reading it", "reading": "works as expected", "n": "80", "effect": "1.0",
         "t": "2.5"}],
    "v_signal_edge": [{"item": "US | momentum | 1M", "period": None, "reading": "inverse", "n": "25", "effect": "-0.05",
                       "t": "-2.2"}],
}
PREVIOUS = [
    {"view_name": "v_news_trend_learning", "item": "forward from 2026-11-24 | good news, price agreed | all | 5",
     "grp": "COLLECTING", "reading": "collecting", "snapshot_date": "2026-11-24"},
    {"view_name": "v_signal_edge", "item": "US | momentum | 1M", "grp": "AGAINST", "reading": "inverse",
     "snapshot_date": "2026-11-24"},
    {"view_name": "v_confidence_calibration", "item": "US | ALL", "grp": "NEUTRAL", "reading": None,
     "snapshot_date": "2026-11-24"}]


class Query:
    def __init__(self, missing=("v_driver_learning",), previous=PREVIOUS, table=True):
        self.sql, self.missing, self.previous, self.table = [], set(missing), previous, table

    def __call__(self, session, project, location, sql):
        self.sql.append(sql)
        if ".learning_watch_log`" in sql:
            if not self.table:
                raise RuntimeError("BigQuery refused the query (HTTP 404): Not found: Table x")
            return [dict(r) for r in self.previous]
        view = re.search(r"\.(v_[a-z0-9_]+)`", sql).group(1)
        if view in self.missing:
            raise RuntimeError("BigQuery refused the query (HTTP 404): Not found: Table %s" % view)
        return [dict(r) for r in ROWS.get(view, [])]


class BQ:
    def __init__(self, fail=False):
        self.loads, self.fail = [], fail

    def ensure(self, session, project, dataset, table, spec=None):
        assert spec is lw.SPEC

    def load(self, session, project, dataset, location, table, day, rows, run_id, schema=None,
             disposition="WRITE_TRUNCATE"):
        if self.fail:
            raise RuntimeError("refused")
        names = {f["name"] for f in schema}
        for r in rows:
            assert set(r) <= names
            assert all(r.get(f["name"]) is not None for f in schema if f["mode"] == "REQUIRED")
        self.loads.append({"table": table, "day": day, "rows": rows, "disposition": disposition})
        return len(rows)


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.delenv("TFB_LEARNING_WATCH", raising=False)
    monkeypatch.setenv("TFB_BQ_PROJECT", "proj-1")
    monkeypatch.setenv("GITHUB_RUN_ID", "88")
    monkeypatch.setattr(lw, "_SLEEP", lambda s: None)


def run(query=None, bq=None, dry=False):
    query, bq, book = query or Query(), bq or BQ(), Book({})
    rc = lw.run_once(dry, book=book, session=object(), now=NOW, query=query, ensure=bq.ensure, load=bq.load)
    return rc, book, query, bq


# ----------------------------------------------------------------------------- the registry and the words
def test_every_registry_column_exists_in_its_view_file():
    """Each view, key, reading, n, effect and t column of the registry is a column its SQL file outputs."""
    for view, _label, keys, reading, n, effect, t, where in lw.REGISTRY:
        f = list(SQL_DIR.glob("*_%s.sql" % view))
        assert len(f) == 1, view
        src = f[0].read_text(encoding="utf-8")
        for col in list(keys) + [reading, n, effect] + ([t] if t else []) + re.findall(r"^(\w+) =", where):
            assert re.search(r"\b%s\b" % col, src), (view, col)
    assert len(lw.REGISTRY) == 24 and len({e[0] for e in lw.REGISTRY}) == 24          # v1.4.0: the screen record
    # v1.2.1: a record whose words can read PROVEN or AGAINST is read with a t, or is a pair reading, or is in-sample
    by = {e[0]: e for e in lw.REGISTRY}
    assert by["v_outcome_sector"][6] == "t_adj"
    sector = list(SQL_DIR.glob("*_v_outcome_sector.sql"))[0].read_text(encoding="utf-8")
    assert "AND tt.t_adj >= 2 THEN 'beats its market'" in sector and "AND tt.t_adj <= -2 THEN 'loses to its market'" in sector
    no_t = sorted(e[0] for e in lw.REGISTRY if e[6] is None)
    assert no_t == ["v_company_news_eval", "v_confidence_calibration", "v_market_driver_learning", "v_news_signal_eval"]
    for view in no_t:                       # none of them can put a row under PROVEN
        src = list(SQL_DIR.glob("*_%s.sql" % view))[0].read_text(encoding="utf-8")
        words = re.findall(r"(?:THEN|ELSE) '([^']+)'", src)
        assert view in lw.IN_SAMPLE_VIEWS or not [w for w in words if lw.classify(w) == "PROVEN"], (view, words)
    assert [e[0] for e in lw.REGISTRY[-6:]] == ["v_stop_cause_learning", "v_trial_value_screen", "v_cash_entry_trial",
                                                "v_forward_signal_gates", "v_hit_rate_trial", "v_screen_robust"]
    # Codex P1 on #1074: a record that defines every row as in-sample is never read as evidence
    declared = {view for view, *_ in lw.REGISTRY
                if "every row is in-sample" in list(SQL_DIR.glob("*_%s.sql" % view))[0].read_text(encoding="utf-8").lower()}
    assert declared == lw.IN_SAMPLE_VIEWS == {"v_driver_learning", "v_market_driver_learning"}


def test_in_sample_records_never_prove(monkeypatch):
    rows = {"v_driver_learning": [{"item": "momentum", "period": None, "reading": "higher is better", "n": "40",
                                   "effect": "0.05", "t": "2.4"}],
            "v_market_driver_learning": [{"item": "VIX | low", "period": None, "reading": "weaker than usual",
                                          "n": "200", "effect": "-0.4", "t": None}]}
    monkeypatch.setattr(sys.modules[__name__], "ROWS", rows)
    got, missing = lw.read_all(object(), "p", "US", "p.d", Query(missing=()))
    assert {(r["view_name"], r["grp"]) for r in got} == {("v_driver_learning", "IN-SAMPLE"),
                                                         ("v_market_driver_learning", "IN-SAMPLE")}


@pytest.mark.parametrize("reading,grp", [
    ("works as expected", "PROVEN"), ("works: beats SPY", "PROVEN"), ("holds", "PROVEN"), ("edge", "PROVEN"),
    ("BETTER THAN THE BASELINE", "PROVEN"), ("C-1 ahead: the owner may consider it", "PROVEN"), ("proven", "PROVEN"),
    ("holds: the expected way, t 2 or more", "PROVEN"), ("beats its market", "PROVEN"), ("higher is better", "PROVEN"),
    ("opposite of expected", "AGAINST"), ("inverted: HIGH below MEDIUM", "AGAINST"), ("WORSE THAN THE BASELINE", "AGAINST"),
    ("fails: trails SPY", "AGAINST"), ("inverse", "AGAINST"), ("C-1 not ahead: keep the champion", "AGAINST"),
    ("not the expected way", "AGAINST"), ("loses to its market", "AGAINST"),
    ("collecting", "COLLECTING"), ("collecting: 3 of 20 days", "COLLECTING"), ("THIN", "COLLECTING"),
    ("too few weeks", "COLLECTING"), ("TOO FEW TO JUDGE (3 of 20 days, 5 of 40 calls)", "COLLECTING"),
    ("no edge yet", "COLLECTING"), ("C-1 ahead but not yet clear (t under 2): keep collecting", "COLLECTING"),
    ("no clear edge", "NEUTRAL"), ("NO EDGE", "NEUTRAL"), ("not proven", "NEUTRAL"), ("in order", "NEUTRAL"),
    ("the expected way, not clear (t under 2)", "NEUTRAL"), ("BIASED (class > 90 %)", "NEUTRAL"), (None, "NEUTRAL"),
    ("NOT MEASURABLE (one class)", "NEUTRAL"), ("no expectation", "NEUTRAL"), ("unstable", "NEUTRAL"),
    ("in-sample, not evidence", "IN-SAMPLE"), ("CANDIDATE (forward test)", "IN-SAMPLE"),
    ("in-sample: shows why the rule was chosen, not evidence", "IN-SAMPLE")])
def test_the_fixed_words(reading, grp):
    assert lw.classify(reading) == grp


@pytest.mark.parametrize("view,reading,grp", [
    ("v_stop_cause_learning", "works: waiting beat selling at the fall", "PROVEN"),
    ("v_stop_cause_learning", "fails: waiting lost to selling at the fall", "AGAINST"),
    ("v_stop_cause_learning", "works: selling at the fall was right", "PROVEN"),
    ("v_stop_cause_learning", "fails: it rose after the fall", "AGAINST"),
    ("v_trial_value_screen", "works: beats the US names", "PROVEN"),
    ("v_trial_value_screen", "fails: trails the US names", "AGAINST"),
    ("v_cash_entry_trial", "works: entering beat cash", "PROVEN"),
    ("v_cash_entry_trial", "fails: entering lost to cash", "AGAINST")])
def test_the_words_of_the_three_new_records(view, reading, grp):
    """v1.1.0: every reading the three views of 26 Nov can give lands in the group it means, and only forward."""
    sql = list(SQL_DIR.glob("*_%s.sql" % view))[0].read_text(encoding="utf-8")
    assert "THEN '%s'" % reading in sql
    assert lw.group_of(view, "x", reading, "forward from 2026-11-26") == grp
    for period in ("history, in-sample", "history, rule fixed before reading it"):
        assert lw.group_of(view, "x", reading, period) == "IN-SAMPLE"
    for word, want in (("collecting", "COLLECTING"), ("no clear edge", "NEUTRAL"), ("in-sample, not evidence", "IN-SAMPLE")):
        assert "'%s'" % word in sql and lw.group_of(view, "x", word, "forward from 2026-11-26") == want


@pytest.mark.parametrize("reading,grp", [
    ("works: the names kept out trailed their benchmark", "PROVEN"),
    ("fails: the names kept out beat their benchmark", "AGAINST"),
    ("works: the admitted names beat their benchmark", "PROVEN"),
    ("fails: the admitted names trailed their benchmark", "AGAINST")])
def test_the_words_of_the_gate_record(reading, grp):
    """v1.2.0: every reading v_forward_signal_gates can give lands in the group it means, and only forward."""
    view = "v_forward_signal_gates"
    sql = list(SQL_DIR.glob("*_%s.sql" % view))[0].read_text(encoding="utf-8")
    assert "THEN '%s'" % reading in sql
    assert lw.group_of(view, "x", reading, "forward from 2026-11-26") == grp
    assert lw.group_of(view, "x", reading, "history, tally fixed before reading it") == "IN-SAMPLE"
    for word, want in (("collecting", "COLLECTING"), ("no clear edge", "NEUTRAL"), ("in-sample, not evidence", "IN-SAMPLE")):
        assert "'%s'" % word in sql and lw.group_of(view, "x", word, "forward from 2026-11-26") == want
    # the ledger writes the two periods the gate record reads, and no other
    led = list(SQL_DIR.glob("*_v_forward_signals.sql"))[0].read_text(encoding="utf-8")
    assert "THEN 'history, tally fixed before reading it' ELSE 'forward from 2026-11-26' END AS period" in led
    assert "WHEN period != 'forward from 2026-11-26' THEN 'in-sample, not evidence'" in sql


def test_the_gate_record_is_read_by_its_main_rows():
    entry = lw.REGISTRY[-3]                                                     # v1.4.0: two records follow it
    assert entry[0] == "v_forward_signal_gates" and entry[2] == ("period", "market_group", "horizon", "gate",
                                                                 "block_reason_class")
    sql = lw.sql_view("p.d", entry)
    assert sql.endswith("FROM `p.d.v_forward_signal_gates` WHERE block_reason_class IN ('(admitted)', '(all reasons)') "
                        "OR with_outcome >= 30")
    assert "SAFE_CAST(with_outcome AS FLOAT64) AS n" in sql and "SAFE_CAST(mean_active_net_pp AS FLOAT64) AS effect" in sql
    assert "SAFE_CAST(t_adj AS FLOAT64) AS t" in sql and "CAST(period AS STRING) AS period" in sql
    # the two fixed row names of the filter are the ones the view writes
    gates = list(SQL_DIR.glob("*_v_forward_signal_gates.sql"))[0].read_text(encoding="utf-8")
    led = list(SQL_DIR.glob("*_v_forward_signals.sql"))[0].read_text(encoding="utf-8")
    assert "'(all reasons)'" in gates and "THEN '(admitted)'" in led


@pytest.mark.parametrize("reading,grp", [
    ("works: ahead of its rival", "PROVEN"), ("fails: behind its rival", "AGAINST"), ("collecting", "COLLECTING"),
    ("no edge", "NEUTRAL"), ("unstable", "NEUTRAL")])
def test_the_words_of_the_hit_rate_record(reading, grp):
    """v1.3.0: every forward reading v_hit_rate_trial can give lands in the group it means; its in-sample rows (and
    the level rows, which are not read) never count as evidence."""
    view = "v_hit_rate_trial"
    sql = list(SQL_DIR.glob("*_%s.sql" % view))[0].read_text(encoding="utf-8")
    assert "'%s'" % reading in sql
    assert lw.group_of(view, "x", reading, "forward from 10 Dec 2026") == grp
    assert lw.group_of(view, "x", "in-sample: ahead", "in-sample to 9 Dec 2026") == "IN-SAMPLE"
    assert lw.group_of(view, "x", reading, "in-sample to 9 Dec 2026") == "IN-SAMPLE"
    assert "'in-sample to 9 Dec 2026'" in sql and "'forward from 10 Dec 2026'" in sql
    assert "THEN CONCAT('in-sample: ', IFNULL(w.word, 'thin'))" in sql


def test_the_hit_rate_record_is_read_by_its_trial_rows():
    entry = lw.REGISTRY[-2]                                                     # v1.4.0: the screen record is last
    assert entry[:2] == ("v_hit_rate_trial", "Hit rate: the narrow US list and the selection, against their rivals")
    sql = lw.sql_view("p.d", entry)
    assert sql.endswith("FROM `p.d.v_hit_rate_trial` WHERE rival IS NOT NULL")
    assert "SAFE_CAST(trial_days AS FLOAT64) AS n" in sql and "SAFE_CAST(gap_pp AS FLOAT64) AS effect" in sql
    assert "SAFE_CAST(t_adj AS FLOAT64) AS t" in sql and "CAST(period AS STRING) AS period" in sql
    src = list(SQL_DIR.glob("*_v_hit_rate_trial.sql"))[0].read_text(encoding="utf-8")
    assert "WHEN g.rival IS NULL THEN 'level only'" in src          # the level rows carry no rival: never read here


@pytest.mark.parametrize("reading,grp", [
    ("works: ahead of the market", "PROVEN"),
    ("works: ahead of the market, also without deal names, earnings week and its best name", "PROVEN"),
    ("ahead, but not proven without what was left out", "NEUTRAL"),
    ("fails: behind the market", "AGAINST"), ("collecting", "COLLECTING"), ("no edge", "NEUTRAL"),
    ("unstable", "NEUTRAL")])
def test_the_words_of_the_screen_record(reading, grp):
    """v1.4.0: every forward reading v_screen_robust can give lands in the group it means - a list that is ahead only
    with its best name, its deal names or its earnings-week names is NEUTRAL, never PROVEN; in-sample rows never
    count as evidence."""
    view = "v_screen_robust"
    sql = list(SQL_DIR.glob("*_%s.sql" % view))[0].read_text(encoding="utf-8")
    assert "'%s'" % reading in sql
    assert lw.group_of(view, "x", reading, "forward from 10 Dec 2026") == grp
    assert lw.group_of(view, "x", "in-sample: ahead", "in-sample to 9 Dec 2026") == "IN-SAMPLE"
    assert lw.group_of(view, "x", reading, "in-sample to 9 Dec 2026") == "IN-SAMPLE"
    assert "'in-sample to 9 Dec 2026'" in sql and "'forward from 10 Dec 2026'" in sql
    assert "THEN CONCAT('in-sample: ', IFNULL(w.word, 'thin'))" in sql


def test_the_screen_record_is_read_whole_and_names_no_holding():
    entry = lw.REGISTRY[-1]
    assert entry[:2] == ("v_screen_robust",
                         "Plan screen: every name, and without deal names, earnings week and its best name")
    sql = lw.sql_view("p.d", entry)
    assert sql.endswith("FROM `p.d.v_screen_robust`")                           # every row: the arms are the point
    assert "SAFE_CAST(days AS FLOAT64) AS n" in sql and "SAFE_CAST(gap_pp AS FLOAT64) AS effect" in sql
    assert "SAFE_CAST(t_adj AS FLOAT64) AS t" in sql and "CAST(period AS STRING) AS period" in sql
    for key in ("period", "horizon", "days_set", "arm"):
        assert "IFNULL(CAST(%s AS STRING), '-')" % key in sql
    assert "top_name" not in sql and "symbol" not in sql                        # the best name is never read here
    src = list(SQL_DIR.glob("*_v_screen_robust.sql"))[0].read_text(encoding="utf-8")
    assert "IF(g.arm = 'no top name', w.top_name, NULL) AS top_name" in src


def test_history_rows_are_never_evidence():
    assert lw.classify("works as expected", "history, rules fixed before reading it") == "IN-SAMPLE"
    assert lw.classify("holds", "backtest") == "IN-SAMPLE"
    assert lw.classify("works as expected", "forward from 2026-11-24") == "PROVEN"


def test_the_view_query():
    sql = lw.sql_view("p.d", lw.REGISTRY[0])
    assert sql == ("SELECT CONCAT(IFNULL(CAST(market AS STRING), '-'), ' | ', IFNULL(CAST(confidence AS STRING), '-')) "
                   "AS item, CAST(NULL AS STRING) AS period, CAST(reading AS STRING) AS reading, SAFE_CAST(records AS "
                   "FLOAT64) AS n, SAFE_CAST(mean_excess_pp AS FLOAT64) AS effect, CAST(NULL AS FLOAT64) AS t FROM "
                   "`p.d.v_confidence_calibration` WHERE period = 'all'")
    assert re.match(r"^\s*SELECT\b", sql) and "CURRENT_" not in sql


# ----------------------------------------------------------------------------- a full run
def test_a_full_run(capsys):
    rc, book, query, bq = run()
    assert rc == 0
    out = capsys.readouterr().out
    # v1.0.1: SA | MEDIUM carries the pair reading but is the better row - NEUTRAL, not AGAINST
    assert ("LEARNING WATCH: 8 row(s) in 4 record(s); positive evidence, review required 1, AGAINST 2, collecting 1, neutral 2, in-sample 2; "
            "6 new or changed since 2026-11-24; 1 record(s) not readable") in out
    log = bq.loads[0]
    assert log["table"] == "learning_watch_log" and log["day"] == "2026-11-25" and log["disposition"] == "WRITE_TRUNCATE"
    by = {(r["view_name"], r["item"]): r for r in log["rows"]}
    assert by[("v_trial_c2", "in-sample | 1W | C2_MINUS_CHAMPION")]["grp"] == "IN-SAMPLE"
    assert by[("v_news_trend_learning", "forward from 2026-11-24 | good news, price agreed | all | 5")]["grp"] == "PROVEN"
    page = book.tabs["Learning_Watch"].values
    firsts = [str(r[0]) for r in page]
    assert "OBSERVE ONLY" in page[1][0] and page[2][0].startswith("LEARNING WATCH: 8 row(s)")
    assert "Not readable this run: v_driver_learning" in firsts
    i = firsts.index("1. CHANGED SINCE 2026-11-24")
    changed = page[i + 2:i + 4]
    # the promoted state first (PROVEN before the rest), then a row new since the last day
    assert changed[0][:3] == ["News and trend states (nightly)", "forward from 2026-11-24 | good news, price agreed | all | 5",
                              "POSITIVE EVIDENCE - REVIEW REQUIRED"] and changed[0][7] == "COLLECTING"
    assert changed[1][2] == "AGAINST" and changed[1][7] == "new" and changed[1][1] == "SA | HIGH"
    j = firsts.index("2. POSITIVE EVIDENCE - REVIEW REQUIRED - forward rows whose fixed reading says the signal works")
    assert page[j + 2][1] == "forward from 2026-11-24 | good news, price agreed | all | 5"
    assert page[j + 3] == [""] * lw.WIDTH                                        # one PROVEN row: the history row is not one
    assert "PROVEN" not in " ".join(str(c) for r in page for c in r)                 # v1.4.1: the page never says it
    a = firsts.index("3. AGAINST - forward rows whose fixed reading says the signal works the other way (or worse than "
                     "its baseline)")
    assert [r[1] for r in page[a + 2:a + 4]] == ["SA | HIGH", "US | momentum | 1M"]
    k = firsts.index("4. EACH RECORD")
    tally = {r[1]: r[2:8] for r in page[k + 2:k + 2 + len(lw.REGISTRY)]}
    assert tally["v_driver_learning"][0] == "not readable" and tally["v_trial_c2"] == [2, 0, 0, 1, 0, 1]
    assert all(len(r) == lw.WIDTH for r in page)


def test_first_day_and_failures(capsys):
    rc, book, query, bq = run(query=Query(table=False))
    assert rc == 0 and "first day: nothing to compare" in capsys.readouterr().out
    assert any("the first day" in str(c) for r in book.tabs["Learning_Watch"].values for c in r)
    rc, book, query, bq = run(bq=BQ(fail=True))
    assert rc == 1 and "Learning_Watch" in book.tabs                             # the page still goes out
    rc, book, query, bq = run(query=Query(missing={e[0] for e in lw.REGISTRY}))
    assert rc == 2 and bq.loads == [] and "Learning_Watch" not in book.tabs      # nothing readable: nothing written


def test_dry_run_and_switch(monkeypatch):
    rc, book, query, bq = run(dry=True)
    assert rc == 0 and bq.loads == [] and "Learning_Watch" not in book.tabs
    monkeypatch.setenv("TFB_LEARNING_WATCH", "off")
    rc, book, query, bq = run()
    assert rc == 0 and query.sql == []


def test_source_and_workflow():
    src = Path(lw.__file__).read_text(encoding="utf-8")
    assert src.isascii() and lw.__version__ == "1.4.1" and "v1.4.0 (2026-12-09)" in src and "v1.3.0 (2026-12-09)" in src
    wf = yaml.safe_load(Path(".github/workflows/learning_watch.yml").read_text(encoding="utf-8"))
    on = wf[True] if True in wf else wf["on"]
    assert on["workflow_run"]["workflows"] == ["🎯 Exit Plan"] and "schedule" not in on
    assert wf["jobs"]["due"]["steps"][0]["env"]["CHAIN_HOURS"] == "${{ vars.TFB_LEARNING_WATCH_CHAIN_HOURS || '9' }}"
    job = wf["jobs"]["watch"]
    assert job["if"] == "needs.due.outputs.run == 'true'" and job["concurrency"]["group"] == "tfb-learning-watch"
    env = [s for s in job["steps"] if s.get("name", "").startswith("🎓")][0]["env"]
    assert env["TFB_LEARNING_WATCH"] == "${{ vars.TFB_LEARNING_WATCH || 'on' }}" and "EODHD_API_KEY" not in env
    assert wf["permissions"] == {"contents": "read"}


def test_pair_reading_and_counts():
    """v1.0.1: the calibration's pair reading is AGAINST only on the HIGH row; a count has no sign."""
    assert lw.group_of("v_confidence_calibration", "SA | HIGH", "inverted: HIGH below MEDIUM") == "AGAINST"
    assert lw.group_of("v_confidence_calibration", "SA | MEDIUM", "inverted: HIGH below MEDIUM") == "NEUTRAL"
    assert lw.group_of("v_signal_edge", "US | m | 1M", "inverse") == "AGAINST"            # other records unchanged
    assert lw._count(230.0) == "230" and lw._count(None) == ""
