"""tests/test_decision_ledger.py - every row's decision, frozen once a day, before any result (4 Dec 2026).

  D1  the days: the archive's snapshot days and the ledger's; what is frozen (missing, before today, oldest first,
      MAX_DAYS); the first run without a ledger
  Q1  the freeze read: SELECT only, the days and pages asked, one row per day / page / symbol, the key, the rating
      rule of every ladder rule in its order, the ladder rating, the flags, the frozen ranks
  J1  the freeze job: one query job appending to the partitioned ledger, created on the first run; refusals
  S1  the summary read and its parse
  G1  the page: the header, the two markets day by day, what held the names first, the widths
  N1  the run: off / bad dataset / failed read / a missing ledger / a dry run / nothing to freeze / a run; the log
      gives counts and dates only
  Y1  the workflow, the deployment pin, the CI lane

Synthetic figures only. Run: pytest -q tests/test_decision_ledger.py
"""
from __future__ import annotations

import datetime as dt
import re
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import decision_ledger as dl  # noqa: E402
from scripts import selection_audit as sa  # noqa: E402
from tests.test_daily_plan import Book, Sheet  # noqa: E402

UTC = dt.timezone.utc
PROJECT = "project-2e3530e6-2311-4aa3-b36"
DS = PROJECT + ".tfb_archive"
WRITES = re.compile(r"\b(INSERT|UPDATE|DELETE|MERGE|CREATE|DROP|ALTER|TRUNCATE)\b", re.I)   # as the reader refuses


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for k in ("TFB_DECISION_LEDGER", "TFB_BQ_LOCATION"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("TFB_BQ_PROJECT", PROJECT)
    monkeypatch.setenv("TFB_BQ_DATASET", "tfb_archive")
    monkeypatch.setenv("GITHUB_RUN_ID", "4711")
    monkeypatch.setattr(dl, "_SLEEP", lambda s: None)


def D(s):
    return dt.date.fromisoformat(s)


def at(day, hour=7):
    return dt.datetime.combine(D(day), dt.time(hour, 0), tzinfo=UTC)


def span(a, b):
    return [D(a) + dt.timedelta(days=i) for i in range((D(b) - D(a)).days + 1)]


# ----------------------------------------------------------------------------- D1
def test_d1_the_days():
    assert dl.sql_days(DS) == (
        "SELECT DISTINCT CAST(snapshot_date AS STRING) AS d FROM `%s.global_markets` "
        "WHERE snapshot_date >= DATE '2026-10-31' AND row_num > 1 ORDER BY d" % DS)
    assert dl.sql_frozen(DS) == (
        "SELECT DISTINCT CAST(cut_date AS STRING) AS d FROM `%s.decision_ledger` WHERE cut_date >= DATE '2026-10-31' "
        "ORDER BY d" % DS)
    assert (dl.FIRST_DAY, dl.MAX_DAYS, dl.TABLE, dl.PAGES) == (
        D("2026-10-31"), 40, "decision_ledger", ("Global_Markets", "Market_Leaders"))
    avail = span("2026-11-01", "2026-11-06")
    # missing, before today (the archive may still replace today), oldest first
    assert dl.to_freeze(avail, [D("2026-11-02"), D("2026-11-04")], D("2026-11-06")) == [
        D("2026-11-01"), D("2026-11-03"), D("2026-11-05")]
    assert dl.to_freeze(avail, avail, D("2026-12-01")) == []
    assert dl.to_freeze(avail + avail, [], D("2026-11-03")) == [D("2026-11-01"), D("2026-11-02")]   # each day once
    many = span("2026-10-31", "2026-12-31")
    got = dl.to_freeze(many, [], D("2027-01-01"))
    assert len(got) == 40 and got[0] == D("2026-10-31") and got[-1] == D("2026-12-09")      # at most MAX_DAYS
    assert dl.table_missing(RuntimeError("BigQuery refused the query (HTTP 404): Not found: Table p:tfb_archive."
                                         "decision_ledger was not found in location US"))
    assert not dl.table_missing(RuntimeError("HTTP 403: Access Denied: Table decision_ledger"))
    assert not dl.table_missing(RuntimeError("Not found: Table p:tfb_archive.v_universe"))


# ----------------------------------------------------------------------------- Q1
def test_q1_the_freeze_read():
    q = dl.sql_freeze(DS, [D("2026-11-02"), D("2026-11-01")], "47/11")
    assert q.startswith("WITH u AS (SELECT * FROM `%s.v_universe` WHERE snapshot_date IN (DATE '2026-11-01', "
                        "DATE '2026-11-02') AND source_page IN ('Global_Markets', 'Market_Leaders') "
                        "QUALIFY ROW_NUMBER() OVER (PARTITION BY snapshot_date, source_page, symbol ORDER BY "
                        "captured_at DESC) = 1), " % DS)
    assert not WRITES.search(q)
    # the key: day, page, symbol and the ledger version - a retry reproduces it
    assert "CONCAT(CAST(snapshot_date AS STRING), '|', source_page, '|', symbol, '|1.0.0') AS decision_key" in q
    assert "'1.0.0' AS ledger_version, CURRENT_TIMESTAMP() AS frozen_at, '4711' AS source_run FROM k2" in q   # cleaned id
    # the tradable US names: the floor of the Selection Audit
    assert ("ENDS_WITH(symbol, '.US') AND current_price >= 5 AND market_cap >= 300000000 "
            "AND avg_volume_30d * current_price >= 1000000 AS tradable_us FROM u") in q
    assert (dl.MIN_PRICE, dl.MIN_CAP, dl.MIN_DOLLAR_VOLUME) == (sa.MIN_PRICE, sa.MIN_CAP, sa.MIN_DOLLAR_VOLUME)
    # the rating rule: every ladder rule, in the order the ladder tests them, else 'other'
    case = dl._rule_case()
    assert case.startswith("CASE WHEN REGEXP_CONTAINS(why, r'Overall score critically low') THEN 'avoid_low_score' ")
    assert case.endswith("WHEN REGEXP_CONTAINS(why, r'current price unavailable') THEN 'not_actionable' ELSE 'other' END")
    assert case in q and "k AS (SELECT r.*, %s AS rating_rule FROM r)" % case in q
    names = [n for _, n, _ in dl.RULES]
    assert len(names) == len(set(names)) == 18
    order = [case.index("'%s'" % n) for n in names]
    assert order == sorted(order)
    # the reduce-risk rules before the score-only fallback, as in compute_recommendation
    assert names.index("reduce_risk_negative") < names.index("reduce_risk") < names.index("reduce_score_only")
    assert names.index("accumulate") < names.index("hold_floor")
    ladder = dl._ladder_case()
    assert ("WHEN rating_rule IN ('reduce_risk_negative', 'reduce_risk', 'reduce_score_only') THEN 'REDUCE'" in ladder
            and "WHEN rating_rule IN ('accumulate') THEN 'ACCUMULATE'" in ladder and ladder in q)
    assert "IFNULL(ladder_rating != recommendation, FALSE) AS rating_changed" in q
    # the gate: the first reason, the investable names named
    assert ("IF(investability_status = 'INVESTABLE', '(investable)', TRIM(SPLIT(REGEXP_REPLACE(IFNULL(NULLIF("
            "block_reason, ''), '(none)'), r'\\s*\\(.*$', ''), ':')[OFFSET(0)])) AS first_binding") in q
    # the flags the trials need
    assert "rating_rule = 'reduce_score_only' AS score_only_reduce" in q
    assert "rating_rule = 'accumulate' AND IFNULL(recommendation, '') != 'ACCUMULATE' AS accumulate_held_back" in q
    assert "IFNULL(SIGN(expected_roi_3m_pct) != SIGN(expected_roi_12m_pct), FALSE) AS horizon_disagree" in q
    assert "expected_roi_1m_pct IS NULL AS forecast_1m_missing" in q
    assert ("IFNULL(tradable_us AND market_cap >= 2000000000 AND IFNULL(recommendation, '') NOT IN ('STRONG_SELL', "
            "'AVOID') AND from_52w_high_pct >= -30 AND IFNULL(sector, '') != '', FALSE) AS eligible_pool_us") in q
    assert (dl.POOL_CAP, dl.POOL_OFF_HIGH) == (sa.ARM_CAP, sa.ARM_OFF_HIGH)
    # the frozen ranks: among the tradable US names of the day and page only
    assert ("IF(trd, ROW_NUMBER() OVER (PARTITION BY snapshot_date, source_page, trd, IFNULL(sector, '') "
            "ORDER BY overall_score DESC, symbol), NULL) AS sector_rank_us") in q
    assert ("IF(trd AND overall_score IS NOT NULL, NTILE(5) OVER (PARTITION BY snapshot_date, source_page, trd, "
            "overall_score IS NULL ORDER BY overall_score), NULL) AS score_fifth_us") in q
    assert ("DATE(captured_at) = snapshot_date AND EXTRACT(HOUR FROM captured_at) * 60 + EXTRACT(MINUTE FROM "
            "captured_at) < 480 AS cut_before_us_open") in q
    assert ("CASE WHEN ENDS_WITH(symbol, '.US') THEN 'US' WHEN ENDS_WITH(symbol, '.SR') THEN 'SA' "
            "ELSE IFNULL(REGEXP_EXTRACT(symbol, r'\\.([A-Z0-9]+)$'), 'OTHER') END AS market") in q
    for col in ("overall_score", "value_score", "quality_score", "momentum_score", "growth_score", "risk_score",
                "expected_roi_1m_pct", "expected_roi_3m_pct", "expected_roi_12m_pct", "forecast_source",
                "data_quality", "reliability", "forecast_confidence_pts", "block_reason"):
        assert " %s," % col in q, col
    assert dl.sql_freeze(DS, [D("2026-11-01")], "") .count("'local' AS source_run") == 1


@pytest.mark.parametrize("reason,rule", [
    ("REDUCE: Score is below preferred quality threshold. | overall=52 risk=40", "reduce_score_only"),
    ("SELL: Weak score profile does not support holding the position.", "sell_score_only"),
    ("HOLD: Scale in / accumulate — moderate 3M return (score 61)", "accumulate"),
    ("HOLD: no new capital now; pre-gate view: Scale in / accumulate — moderate", "accumulate"),
    ("REDUCE: High risk overrides otherwise acceptable score.", "reduce_risk"),
    ("REDUCE: High risk combined with negative expected return does not support exposure.", "reduce_risk_negative"),
    ("HOLD: Positive 3M expected return with acceptable confidence and risk.", "buy"),
    ("STRONG_BUY: High 3M expected return with strong confidence and controlled risk.", "strong_buy"),
    ("STRONG_SELL: Extreme risk and weak support require urgent exit.", "strong_sell_risk"),
    ("Provider rating", "other"),
    ("", "other"),
])
def test_q1_each_reason_names_its_rule(reason, rule):
    """The same patterns in Python: the first that matches, in the ladder's order."""
    got = next((name for pat, name, _ in dl.RULES if re.search(pat, reason)), "other")
    assert got == rule


# ----------------------------------------------------------------------------- J1
class Resp:
    def __init__(self, body, status=200):
        self._body, self.status_code = body, status

    def json(self):
        return self._body


class Session:
    """Query jobs: RUNNING when posted, DONE (or failed) on the first poll. `taken` names jobs an earlier run left
    behind: {job id: its state as read ("RUNNING", "DONE" or an error message)}; posting that name answers 409."""

    def __init__(self, http=200, poll_http=200, error=None, taken=None, read_http=200):
        self.jobs, self.polls, self.http, self.poll_http, self.error = [], [], http, poll_http, error
        self.taken, self.read_http, self.read = dict(taken or {}), read_http, []

    def post(self, url, json=None, timeout=None):
        assert url == "https://bigquery.googleapis.com/bigquery/v2/projects/%s/jobs" % PROJECT
        self.jobs.append(json)
        if json["jobReference"]["jobId"] in self.taken:
            return Resp({"error": {"message": "Already Exists"}}, 409)
        return Resp({"status": {"state": "RUNNING"}}, self.http)

    def get(self, url, timeout=None):
        jid = url.split("/jobs/")[1].split("?")[0]
        if jid in self.taken:
            self.read.append(jid)
            state = self.taken[jid]
            if state == "RUNNING":                       # read once running, then done
                self.taken[jid] = "DONE"
                return Resp({"status": {"state": "RUNNING"}}, self.read_http)
            if state != "DONE":
                return Resp({"status": {"state": "DONE", "errorResult": {"message": state}}}, self.read_http)
            return Resp({"status": {"state": "DONE"}, "statistics": {"query": {"totalBytesProcessed": "1000"}}},
                        self.read_http)
        self.polls.append(url)
        if self.error:
            return Resp({"status": {"state": "DONE", "errorResult": {"message": self.error}}}, self.poll_http)
        return Resp({"status": {"state": "DONE"}, "statistics": {"query": {"totalBytesProcessed": "21373850"}}},
                    self.poll_http)


def test_j1_the_freeze_job():
    s, first = Session(), D("2026-10-31")
    assert dl.freeze(s, PROJECT, "tfb_archive", "US", "SELECT 1", first, sleep=lambda x: None) == (21373850, False)
    job = s.jobs[0]
    q = job["configuration"]["query"]
    assert q == {"query": "SELECT 1", "useLegacySql": False,
                 "destinationTable": {"projectId": PROJECT, "datasetId": "tfb_archive", "tableId": "decision_ledger"},
                 "writeDisposition": "WRITE_APPEND", "createDisposition": "CREATE_IF_NEEDED",
                 "timePartitioning": {"type": "DAY", "field": "cut_date"},
                 "clustering": {"fields": ["page", "market", "symbol"]}}            # appended, never truncated
    assert job["configuration"]["labels"] == {"tfb": "decision_ledger"}
    # the name is fixed by the layout and the oldest day, never by the run: a rerun meets the earlier job
    assert job["jobReference"] == {"projectId": PROJECT, "jobId": "tfb_ledger_1-0-0_2026-10-31_0", "location": "US"}
    assert dl.job_id(D("2026-12-02"), 3) == "tfb_ledger_1-0-0_2026-12-02_3"
    assert s.polls == ["https://bigquery.googleapis.com/bigquery/v2/projects/%s/jobs/tfb_ledger_1-0-0_2026-10-31_0"
                       "?location=US" % PROJECT]
    with pytest.raises(RuntimeError, match=r"refused \(HTTP 403\)"):
        dl.freeze(Session(http=403), PROJECT, "tfb_archive", "US", "SELECT 1", first, sleep=lambda x: None)
    with pytest.raises(RuntimeError, match="the freeze failed: Quota exceeded"):
        dl.freeze(Session(error="Quota exceeded"), PROJECT, "tfb_archive", "US", "SELECT 1", first, sleep=lambda x: None)
    with pytest.raises(RuntimeError, match=r"could not be read \(HTTP 500\)"):
        dl.freeze(Session(poll_http=500), PROJECT, "tfb_archive", "US", "SELECT 1", first, sleep=lambda x: None)
    ticks = iter([0.0, 700.0])
    with pytest.raises(RuntimeError, match="not done after 600 s; the next run waits for it, and adds no second one"):
        dl.freeze(Session(), PROJECT, "tfb_archive", "US", "SELECT 1", first, sleep=lambda x: None,
                  clock=lambda: next(ticks))


def test_j1_an_earlier_runs_job_is_waited_for_never_doubled():
    """Codex review on #1161: a job left running by an earlier run is adopted; no second WRITE_APPEND."""
    first, n0, n1 = D("2026-10-31"), "tfb_ledger_1-0-0_2026-10-31_0", "tfb_ledger_1-0-0_2026-10-31_1"
    s = Session(taken={n0: "RUNNING"})                   # still running: waited for, then adopted
    assert dl.freeze(s, PROJECT, "tfb_archive", "US", "SELECT 1", first, sleep=lambda x: None) == (1000, True)
    assert len(s.jobs) == 1 and s.read == [n0, n0] and s.polls == []
    s = Session(taken={n0: "DONE"})                      # done already: adopted, nothing posted again
    assert dl.freeze(s, PROJECT, "tfb_archive", "US", "SELECT 1", first, sleep=lambda x: None) == (1000, True)
    assert len(s.jobs) == 1
    s = Session(taken={n0: "Quota exceeded"})            # it failed and wrote nothing: the next name is tried
    assert dl.freeze(s, PROJECT, "tfb_archive", "US", "SELECT 1", first, sleep=lambda x: None) == (21373850, False)
    assert [j["jobReference"]["jobId"] for j in s.jobs] == [n0, n1]
    s = Session(taken={n0: "Quota exceeded", n1: "DONE"})
    assert dl.freeze(s, PROJECT, "tfb_archive", "US", "SELECT 1", first, sleep=lambda x: None) == (1000, True)
    with pytest.raises(RuntimeError, match=r"an earlier freeze job could not be read \(HTTP 403\)"):
        dl.freeze(Session(taken={n0: "DONE"}, read_http=403), PROJECT, "tfb_archive", "US", "SELECT 1", first,
                  sleep=lambda x: None)
    s = Session(taken={dl.job_id(first, k): "failed" for k in range(dl.MAX_ATTEMPTS)})
    with pytest.raises(RuntimeError, match="the freeze jobs of 2026-10-31 failed 20 times; nothing written"):
        dl.freeze(s, PROJECT, "tfb_archive", "US", "SELECT 1", first, sleep=lambda x: None)
    assert len(s.jobs) == 20


# ----------------------------------------------------------------------------- S1
def srow(kind, d, market, grp, names, inv=0, sor=0, acc=0, hd=0, f1=0, pool=0):
    return {"kind": kind, "d": d, "market": market, "grp": grp, "names": str(names), "investable": str(inv),
            "score_only_reduce": str(sor), "accumulate_held_back": str(acc), "horizon_disagree": str(hd),
            "forecast_1m_missing": str(f1), "eligible_pool": str(pool)}


SUMMARY = [
    srow("day", "2026-12-02", "US", "", 2952, 7, 610, 470, 0, 1, 1340),
    srow("day", "2026-12-01", "US", "", 2950, 66, 607, 480, 2, 1, 1345),
    srow("day", "2026-12-02", "SA", "", 255, 0, 43, 13),
    srow("bind", "2026-12-02", "US", "Engine recommends REDUCE", 1200, 0, 610),
    srow("bind", "2026-12-02", "US", "Conservative gate", 470, 0, 0, 470),
    srow("bind", "2026-12-02", "US", "(investable)", 7, 7),
    srow("bind", "2026-12-02", "SA", "Engine neutral", 120),
    {"kind": "day", "d": "bad", "market": "US"}, {"kind": "day", "d": "2026-12-02", "market": ""},
]


def test_s1_the_summary():
    q = dl.sql_summary(DS, D("2026-10-23"))
    assert q.startswith("WITH l AS (SELECT * FROM `%s.decision_ledger` WHERE cut_date >= DATE '2026-10-23' AND "
                        "((market = 'US' AND tradable_us) OR market = 'SA')), " % DS) and not WRITES.search(q)
    assert "FROM l WHERE cut_date = (SELECT d FROM last) GROUP BY cut_date, market, first_binding" in q
    days, binds = dl.parse_summary(SUMMARY)
    assert len(days) == 3 and len(binds) == 4
    assert days[0] == {"d": D("2026-12-02"), "market": "US", "grp": "", "names": 2952, "investable": 7,
                       "score_only_reduce": 610, "accumulate_held_back": 470, "horizon_disagree": 0,
                       "forecast_1m_missing": 1, "eligible_pool": 1340}
    assert binds[1]["grp"] == "Conservative gate" and binds[1]["accumulate_held_back"] == 470
    assert dl.parse_summary([]) == ([], []) and dl.parse_summary(None) == ([], [])


# ----------------------------------------------------------------------------- G1
def test_g1_the_page():
    days, binds = dl.parse_summary(SUMMARY)
    p = dl.page_rows(days, binds, "2026-12-04 10:00", {"held": 33, "first": "2026-10-31", "last": "2026-12-02",
                                                       "froze": 1})
    assert all(len(r) == dl.WIDTH == 9 for r in p)
    cut = [[c for c in r if c != ""] for r in p]
    assert cut[0] == ["DECISION LEDGER - what the engine decided for every name each day, and why, frozen before any "
                      "result is known"]
    assert cut[1] == ["Built 2026-12-04 10:00 Riyadh | decision_ledger %s | OBSERVE ONLY: nothing reads the ledger or "
                      "this page to decide; it changes no rating, gate, plan or order." % dl.__version__]
    assert cut[2] == ["The ledger (BigQuery table decision_ledger) holds 33 day(s), from 2026-10-31 to 2026-12-02; this "
                      "run froze 1 new day(s). A day is written once and never replaced."]
    i = cut.index(["US names an account can trade (price 5 or more, value 300 million or more, 1 million dollars or "
                   "more a day) - DAY BY DAY, the last 20 days"])
    assert cut[i + 1] == ["Day", "Names", "Investable", "REDUCE on the score alone",
                          "Rated ACCUMULATE by the ladder, held back", "3-month and 12-month forecasts disagree in sign",
                          "No 1-month forecast",
                          "In the eligible pool (2 billion+, not STRONG SELL / AVOID, within 30% of the high)"]
    assert cut[i + 2] == ["2026-12-02", 2952, 7, 610, 470, 0, 1, 1340]       # newest first; a count of 0 is shown
    assert cut[i + 3] == ["2026-12-01", 2950, 66, 607, 480, 2, 1, 1345] and cut[i + 4] == []
    j = cut.index(["SAUDI NAMES OF THE MARKET_LEADERS PAGE - DAY BY DAY, the last 20 days"])
    assert cut[j + 1] == ["Day", "Names", "Investable", "REDUCE on the score alone",
                          "Rated ACCUMULATE by the ladder, held back", "3-month and 12-month forecasts disagree in sign",
                          "No 1-month forecast"]
    assert p[j + 2][:7] == ["2026-12-02", 255, 0, 43, 13, 0, 0]
    k = cut.index(["WHAT HELD THE NAMES FIRST - US, 2026-12-02 (the first reason the gate wrote; the investable names "
                   "shown as '(investable)')"])
    assert cut[k + 1] == ["First binding reason", "Names", "Share %", "Of them REDUCE on the score alone",
                          "Of them rated ACCUMULATE by the ladder", "Of them with forecasts that disagree"]
    assert p[k + 2][:6] == ["Engine recommends REDUCE", 1200, "72", 610, 0, 0]       # largest first
    assert p[k + 3][:6] == ["Conservative gate", 470, "28", 0, 470, 0]
    assert p[k + 4][:3] == ["(investable)", 7, "0"]
    assert ["WHAT HELD THE NAMES FIRST - SA, 2026-12-02 (the first reason the gate wrote; the investable names shown "
            "as '(investable)')"] in cut
    assert cut[-2][0].startswith("How to read: each day the engine's universe snapshot is frozen into the ledger once")
    assert cut[-1][0].startswith("The trials of the agreed build order read the ledger")
    empty = [[c for c in r if c != ""] for r in dl.page_rows([], [], "s")]
    assert empty.count(["no day in the ledger yet"]) == 2 and not [r for r in empty if r and "WHAT HELD" in str(r[0])]
    assert empty[2][0].startswith("The ledger (BigQuery table decision_ledger) holds 0 day(s), from - to -")
    assert dl._pct(1, 0) == "" and dl._pct(1, 3) == "33"


# ----------------------------------------------------------------------------- N1
class _Query:
    def __init__(self, days=None, frozen=None, summary=None, error=None, frozen_error=None):
        self.sql, self.error, self.frozen_error = [], error, frozen_error
        self.days = [d.isoformat() for d in span("2026-10-31", "2026-12-03")] if days is None else days
        self.frozen = [d.isoformat() for d in span("2026-10-31", "2026-12-01")] if frozen is None else frozen
        self.summary = SUMMARY if summary is None else summary

    def __call__(self, session, project, location, sql):
        assert (project, location) == (PROJECT, "US") and not WRITES.search(sql)
        self.sql.append(sql)
        if self.error and len(self.sql) >= self.error[0]:
            raise self.error[1]
        if ".global_markets` " in sql:
            return [{"d": d} for d in self.days]
        if sql.startswith("SELECT DISTINCT CAST(cut_date"):
            if self.frozen_error:
                raise self.frozen_error
            return [{"d": d} for d in self.frozen]
        return list(self.summary)


def test_n1_nothing_is_written(monkeypatch, capsys):
    q, b, s = _Query(), Book({"Decision_Ledger": Sheet([["old"]])}), Session()
    monkeypatch.setenv("TFB_DECISION_LEDGER", "off")
    assert dl.run_once(False, book=b, session=s, query=q, now=at("2026-12-03")) == 0 and q.sql == [] and s.jobs == []
    monkeypatch.setenv("TFB_DECISION_LEDGER", "on")
    monkeypatch.setenv("TFB_BQ_DATASET", "bad`; DROP")
    assert dl.run_once(False, book=b, session=s, query=q, now=at("2026-12-03")) == 2 and q.sql == []
    monkeypatch.setenv("TFB_BQ_DATASET", "tfb_archive")
    for nth in (1, 2, 3):                                   # the days, the ledger's days, the summary
        q = _Query(error=(nth, RuntimeError("HTTP 403")))
        assert dl.run_once(False, book=b, session=Session(), query=q, now=at("2026-12-03")) == 2 and len(q.sql) == nth
    # a refused read of the ledger that is not "no ledger yet" is an error, and nothing is frozen
    s = Session()
    q = _Query(frozen_error=RuntimeError("HTTP 403: Access Denied: Table decision_ledger"))
    assert dl.run_once(False, book=b, session=s, query=q, now=at("2026-12-03")) == 2 and s.jobs == []
    # a failed freeze: nothing written
    s = Session(error="Quota exceeded")
    assert dl.run_once(False, book=b, session=s, query=_Query(), now=at("2026-12-03")) == 2 and len(s.jobs) == 1
    # a dry run freezes nothing and writes nothing
    s = Session()
    assert dl.run_once(True, book=b, session=s, query=_Query(), now=at("2026-12-03")) == 0 and s.jobs == []
    assert b.tabs["Decision_Ledger"].values == [["old"]]
    out = capsys.readouterr().out
    assert "TFB_DECISION_LEDGER is off: nothing read, nothing written" in out and "malformed" in out
    assert out.count("ERROR: RuntimeError: HTTP 403; nothing written") == 3
    assert "ERROR: RuntimeError: HTTP 403: Access Denied: Table decision_ledger; nothing written" in out
    assert "ERROR: RuntimeError: the freeze failed: Quota exceeded; nothing written" in out
    assert "dry run: would freeze 2 day(s), 2026-12-01 to 2026-12-02" not in out          # 1 Dec is in the ledger
    assert "dry run: would freeze 1 day(s), 2026-12-02 to 2026-12-02" in out
    # the dry run's page counts only what the ledger holds: nothing frozen, the planned day not counted
    assert re.search(r"dry run: \d+ line\(s\) computed, nothing written \| The ledger \(BigQuery table "
                     r"decision_ledger\) holds 32 day\(s\), from 2026-10-31 to 2026-12-01; this run froze 0 new day", out)
    # a dry run of the first run: no ledger yet, so nothing to show and no summary read
    q = _Query(frozen_error=RuntimeError("HTTP 404: Not found: Table p:tfb_archive.decision_ledger"))
    s = Session()
    assert dl.run_once(True, book=b, session=s, query=q, now=at("2026-12-03")) == 0 and len(q.sql) == 2 and s.jobs == []
    out = capsys.readouterr().out
    assert "dry run: would freeze 33 day(s), 2026-10-31 to 2026-12-02" in out
    assert "the ledger holds no day yet: nothing written" in out


def test_n1_the_first_run_and_an_empty_archive(capsys):
    missing = RuntimeError("BigQuery refused the query (HTTP 404): Not found: Table p:tfb_archive.decision_ledger")
    s, b = Session(), Book({})
    q = _Query(frozen_error=missing)
    assert dl.run_once(False, book=b, session=s, query=q, now=at("2026-12-04")) == 0
    sql = s.jobs[0]["configuration"]["query"]["query"]
    assert "snapshot_date IN (DATE '2026-10-31', DATE '2026-11-01'," in sql and "DATE '2026-12-03')" in sql
    assert sql.count("DATE '2026-") == 34 + 0 and "DATE '2026-12-04'" not in sql           # every day before today
    out = capsys.readouterr().out
    assert "DAYS 34 archived snapshot day(s) from 2026-10-31, 0 in the ledger, 34 to freeze in this run (at most 40)" in out
    assert "FROZE 34 day(s), 2026-10-31 to 2026-12-03 (0.02 GB processed)" in out
    # no snapshot day at all: nothing to freeze, nothing to show
    s = Session()
    assert dl.run_once(False, book=Book({}), session=s, query=_Query(days=[], frozen=[]),
                       now=at("2026-12-04")) == 0 and s.jobs == []
    assert "the ledger holds no day yet: nothing written" in capsys.readouterr().out


def test_n1_the_run(capsys):
    s, b = Session(), Book({})
    q = _Query()
    assert dl.run_once(False, book=b, session=s, query=q, now=at("2026-12-04", 13)) == 0
    assert len(s.jobs) == 1                                  # 2 and 3 Dec, in one job
    sql = s.jobs[0]["configuration"]["query"]["query"]
    assert "snapshot_date IN (DATE '2026-12-02', DATE '2026-12-03') AND" in sql
    assert q.sql[0] == dl.sql_days(DS) and q.sql[1] == dl.sql_frozen(DS)
    assert q.sql[2] == dl.sql_summary(DS, D("2026-12-03") - dt.timedelta(days=40))
    got = [[c for c in r if c != ""] for r in b.tabs["Decision_Ledger"].values]
    assert got[0][0].startswith("DECISION LEDGER") and "Built 2026-12-04 16:00 Riyadh" in got[1][0]
    assert got[2][0].startswith("The ledger (BigQuery table decision_ledger) holds 34 day(s), from 2026-10-31 to "
                                "2026-12-03; this run froze 2 new day(s).")
    out = capsys.readouterr().out
    assert "DAYS 34 archived snapshot day(s) from 2026-10-31, 32 in the ledger, 2 to freeze in this run (at most 40)" in out
    assert "FROZE 2 day(s), 2026-12-02 to 2026-12-03 (0.02 GB processed)" in out
    assert ("RECORD latest day 2026-12-02, US tradable names 2952: investable 7, REDUCE on the score alone 610, rated "
            "ACCUMULATE and held back 470, forecasts disagreeing 0, no 1-month forecast 1, eligible pool 1340") in out
    assert re.search(r"wrote the Decision_Ledger tab \(\d+ line\(s\)\)", out) and "ERROR" not in out
    assert not re.search(r"\b[A-Z]{1,5}\.(US|SR)\b", out)     # counts and dates only, never a symbol
    # nothing new to freeze: no job, the page is still written
    s = Session()
    assert dl.run_once(False, book=b, session=s, query=_Query(frozen=[d.isoformat() for d in span("2026-10-31",
                                                                                                  "2026-12-03")]),
                       now=at("2026-12-04")) == 0 and s.jobs == []
    assert "0 to freeze in this run" in capsys.readouterr().out


def test_n1_a_rerun_adopts_the_earlier_runs_job(capsys):
    """The earlier run's job froze 2 Dec (and more, as it may): its days are read back, nothing is posted twice."""
    s, b = Session(taken={"tfb_ledger_1-0-0_2026-12-02_0": "RUNNING"}), Book({})
    q = _Query()
    after = [d.isoformat() for d in span("2026-10-31", "2026-12-03")]
    real = q.__call__

    def query(session, project, location, sql):
        if s.read and sql.startswith("SELECT DISTINCT CAST(cut_date"):
            q.frozen = after                             # the earlier job is done: the ledger holds its days
        return real(session, project, location, sql)
    assert dl.run_once(False, book=b, session=s, query=query, now=at("2026-12-04")) == 0
    assert len(s.jobs) == 1 and q.sql[2] == dl.sql_frozen(DS)
    got = [[c for c in r if c != ""] for r in b.tabs["Decision_Ledger"].values]
    assert got[2][0].startswith("The ledger (BigQuery table decision_ledger) holds 34 day(s), from 2026-10-31 to "
                                "2026-12-03; this run froze 0 new day(s).")
    out = capsys.readouterr().out
    assert ("an earlier run's freeze job from 2026-12-02 was found and is done; nothing more frozen in this run, the "
            "ledger now holds 34 day(s)") in out and "FROZE" not in out


def test_n1_a_failed_write(capsys):
    class Broken:
        def worksheet(self, *a, **k):
            raise RuntimeError("sheets down")

        add_worksheet = worksheet
    assert dl.run_once(False, book=Broken(), session=Session(), query=_Query(), now=at("2026-12-04")) == 2
    assert "the tab was not written" in capsys.readouterr().out


# ----------------------------------------------------------------------------- Y1
def test_y1_workflow_pin_and_lane():
    wf = yaml.safe_load((ROOT / ".github/workflows/decision_ledger.yml").read_text(encoding="utf-8"))
    on = wf.get(True) or wf.get("on")
    assert on["workflow_run"]["workflows"] == ["🗄️ BigQuery Archive"]
    assert on["workflow_run"]["branches"] == ["main"] and "schedule" not in on
    assert list(on["workflow_dispatch"]["inputs"]) == ["dry_run"]
    assert wf["permissions"] == {"contents": "read"} and wf["name"] == "📒 Decision Ledger"
    job = wf["jobs"]["ledger"]
    assert "github.event.workflow_run.conclusion == 'success'" in job["if"]
    assert job["concurrency"] == {"group": "tfb-decision-ledger", "cancel-in-progress": False}
    env = {}
    for step in job["steps"]:
        env.update(step.get("env") or {})
    assert env["TFB_DECISION_LEDGER"] == "${{ vars.TFB_DECISION_LEDGER || 'on' }}"
    assert env["TFB_BQ_DATASET"] == "${{ vars.TFB_BQ_DATASET || 'tfb_archive' }}"
    assert not [k for k in env if "EODHD" in k or "IBKR" in k or "TOKEN" in k]
    run = next(s["run"] for s in job["steps"] if "python scripts/decision_ledger.py" in (s.get("run") or ""))
    assert re.search(r'if \[\[ "\$EVENT_NAME" == "workflow_dispatch" && "\$IN_DRY_RUN" == "true" \]\]; then\n\s+'
                     r'ARGS\+=\(--dry-run\)\nfi\n', run)
    for name in on["workflow_run"]["workflows"]:
        assert any("name: %s\n" % name in p.read_text(encoding="utf-8") for p in (ROOT / ".github/workflows").glob("*.yml"))
    manifest = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("decision_ledger", "%s", "decision ledger")' % dl.__version__ in manifest
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_selection_audit.py \\\n            tests/test_decision_ledger.py \\\n" in ci
