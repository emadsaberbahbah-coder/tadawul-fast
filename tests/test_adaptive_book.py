"""tests/test_adaptive_book.py - a broad, diversified daily book beside the investable list (4 Dec 2026).

  D1  the days: what is booked (missing, from FIRST_DAY, before today, oldest first, MAX_DAYS); the first run
  Q1  the book read: SELECT only, built on the ledger's own definitions, the eligible pool, the composite, the
      three arms, the weights
  J1  the booking job: a fixed name per oldest day; an earlier run's job is waited for, adopted or passed over
  S1  the score read, its parse, the scoreboard and the weekly chain
  G1  the page
  N1  the run: off / bad dataset / failed read / a missing book / a dry run / nothing new / a run / a failed write;
      the log gives counts and dates only
  Y1  the workflow, the deployment pin, the CI lane

Synthetic figures only. Run: pytest -q tests/test_adaptive_book.py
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

from scripts import adaptive_book as ab  # noqa: E402
from scripts import decision_ledger as dl  # noqa: E402
from tests.test_daily_plan import Book, Sheet  # noqa: E402

UTC = dt.timezone.utc
PROJECT = "project-2e3530e6-2311-4aa3-b36"
DS = PROJECT + ".tfb_archive"
WRITES = re.compile(r"\b(INSERT|UPDATE|DELETE|MERGE|CREATE|DROP|ALTER|TRUNCATE)\b", re.I)


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for k in ("TFB_ADAPTIVE_BOOK", "TFB_BQ_LOCATION"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("TFB_BQ_PROJECT", PROJECT)
    monkeypatch.setenv("TFB_BQ_DATASET", "tfb_archive")
    monkeypatch.setenv("GITHUB_RUN_ID", "4711")
    monkeypatch.setattr(ab, "_SLEEP", lambda s: None)


def D(s):
    return dt.date.fromisoformat(s)


def at(day, hour=7):
    return dt.datetime.combine(D(day), dt.time(hour, 0), tzinfo=UTC)


def span(a, b):
    return [D(a) + dt.timedelta(days=i) for i in range((D(b) - D(a)).days + 1)]


# ----------------------------------------------------------------------------- D1
def test_d1_the_days():
    assert ab.sql_booked(DS) == ("SELECT DISTINCT CAST(book_date AS STRING) AS d FROM `%s.adaptive_book` "
                                 "WHERE book_date >= DATE '2026-10-31' ORDER BY d" % DS)
    assert (ab.FIRST_DAY, ab.MAX_DAYS, ab.TABLE, ab.TAB) == (D("2026-10-31"), 40, "adaptive_book", "Adaptive_Book")
    got = ab.to_book([D("2026-12-03"), D("2026-10-30"), D("2026-11-02"), D("2026-11-01"), D("2026-12-02"),
                      D("2026-11-02")], [D("2026-11-01")], D("2026-12-03"))
    assert got == [D("2026-11-02"), D("2026-12-02")]          # not booked, from FIRST_DAY, before today, oldest first
    assert ab.to_book(span("2026-10-31", "2026-12-31"), [], D("2027-01-01")) == span("2026-10-31", "2026-12-09")
    assert ab.table_missing(RuntimeError("HTTP 404: Not found: Table p:tfb_archive.adaptive_book"))
    assert not ab.table_missing(RuntimeError("HTTP 404: Not found: Table p:tfb_archive.decision_ledger"))
    assert not ab.table_missing(RuntimeError("HTTP 403: Access Denied: Table adaptive_book"))


# ----------------------------------------------------------------------------- Q1
def test_q1_the_book_read():
    q = ab.sql_book(DS, [D("2026-12-02"), D("2026-11-02")], "4711; DROP")
    assert q.startswith("WITH x AS (%s), " % dl.sql_freeze(DS, [D("2026-12-02"), D("2026-11-02")], "4711; DROP"))
    assert not WRITES.search(q.replace(dl.sql_freeze(DS, [D("2026-11-02"), D("2026-12-02")], "x"), ""))
    assert "'4711DROP' AS source_run" in q and "'1.0.0' AS book_version" in q
    # the analyst consensus of the same capture, joined; one row per day and US symbol an account can trade
    assert ("t AS (SELECT snapshot_date AS cut_date, source_page AS page, symbol, target_price FROM `%s.v_universe` "
            "WHERE snapshot_date IN (DATE '2026-11-02', DATE '2026-12-02') AND source_page IN ('Global_Markets', "
            "'Market_Leaders') QUALIFY ROW_NUMBER() OVER (PARTITION BY snapshot_date, source_page, symbol ORDER BY "
            "captured_at DESC) = 1)" % DS) in q
    assert ("e AS (SELECT x.*, t.target_price FROM x LEFT JOIN t USING (cut_date, page, symbol) WHERE market = 'US' "
            "AND tradable_us QUALIFY ROW_NUMBER() OVER (PARTITION BY cut_date, symbol ORDER BY page) = 1)") in q
    assert "target_price, 100 * (target_price / price - 1) AS analyst_upside_pct" in q
    # the eligible pool (its own clause: the ledger's freeze carries a pool of its own)
    pool = q[q.index("p AS (SELECT * FROM e WHERE"):q.index("r AS (SELECT *, (PERCENT_RANK()")]
    for part in ("market_cap >= 2000000000", "IFNULL(sector, '') != ''", "overall_score IS NOT NULL",
                 "momentum_score IS NOT NULL", "from_52w_high_pct IS NOT NULL", "from_52w_high_pct >= -30",
                 "IFNULL(status, '') != 'BLOCKED'", "IFNULL(rating, '') NOT IN ('STRONG_SELL', 'AVOID')",
                 "NOT (IFNULL(rating, '') IN ('REDUCE', 'SELL') AND NOT (score_only_reduce OR score_only_sell))",
                 "IFNULL(first_binding, '') NOT IN ('Incomplete fundamentals', 'Market on hold', "
                 "'Scoring unresolved after settlement passes')", "IFNULL(target_price, 0) > 0"):
        assert part in pool, part
    # the composite: three percentile ranks within the pool of the day
    assert ("(PERCENT_RANK() OVER (PARTITION BY cut_date ORDER BY overall_score) + PERCENT_RANK() OVER (PARTITION BY "
            "cut_date ORDER BY momentum_score) + PERCENT_RANK() OVER (PARTITION BY cut_date ORDER BY "
            "from_52w_high_pct)) / 3 AS comp FROM p") in q
    # the arms
    assert ("a AS (SELECT 'core' AS arm, k.* FROM k WHERE IFNULL(risk_score, 0) <= 45 AND sector_rank_capped <= 3 "
            "UNION ALL SELECT 'broad' AS arm, k.* FROM k WHERE sector_rank <= 3 UNION ALL SELECT 'pool' AS arm, k.* "
            "FROM k)") in q
    assert ("ROW_NUMBER() OVER (PARTITION BY cut_date, sector, IFNULL(risk_score, 0) <= 45 ORDER BY comp DESC, "
            "symbol) AS sector_rank_capped") in q
    assert "ROW_NUMBER() OVER (PARTITION BY cut_date, sector ORDER BY comp DESC, symbol) AS sector_rank" in q
    # the weights: inverse volatility (a floor, a missing value), equal for the pool, the cap by water-filling
    assert "IF(arm = 'pool', 1.0, 1.0 / GREATEST(IFNULL(volatility_30d_pct, 45), 10)) AS raw" in q
    assert ("ROW_NUMBER() OVER (PARTITION BY cut_date, arm ORDER BY raw DESC, symbol) AS j, SUM(raw) OVER (PARTITION "
            "BY cut_date, arm ORDER BY raw DESC, symbol ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS tail, "
            "COUNT(*) OVER (PARTITION BY cut_date, arm) AS nn FROM w") in q
    assert ("MIN(IF(1 - (j - 1) * 0.08 > 0 AND raw * (1 - (j - 1) * 0.08) <= 0.08 * tail, j, NULL)) OVER (PARTITION BY "
            "cut_date, arm) AS js FROM w1") in q
    assert "MAX(IF(j = js, tail, NULL)) OVER (PARTITION BY cut_date, arm) AS tail_js FROM w2" in q
    assert ("CASE WHEN nn * 0.08 < 1 OR js IS NULL THEN 1.0 / nn WHEN j < js THEN 0.08 ELSE raw * (1 - (js - 1) * 0.08) / "
            "tail_js END AS weight") in q and "'4711DROP' AS source_run FROM w3 UNION ALL" in q
    # one 'day' row a day, typed column by column (a bare NULL reads as INT64), so an empty day is still booked
    day_row = ("UNION ALL SELECT DISTINCT cut_date, 'day', " + ", ".join(
        "CAST(NULL AS %s)" % t for t in ["STRING"] * 4 + ["FLOAT64", "TIMESTAMP"] + ["FLOAT64"] * 3 + ["INT64"] +
        ["FLOAT64"] * 7 + ["STRING"] * 5) + ", '1.0.0', CURRENT_TIMESTAMP(), '4711DROP' FROM x")
    assert q.endswith(day_row)
    assert len(ab._DAY_ROW_TYPES) == 22
    assert "SELECT cut_date AS book_date, arm, symbol, page, sector" in q and "decision_key" in q
    t = ab.sql_today(DS, D("2026-12-03"))
    assert t.startswith("WITH b AS (%s) " % ab.sql_book(DS, [D("2026-12-03")], "page"))
    assert t.endswith("FROM b WHERE arm = 'core' ORDER BY weight DESC, comp DESC, symbol")


def _weights(vols, cap=ab.NAME_CAP):
    """The weight rule of the read, in Python, step for step as the SQL: raw = 1 / max(vol, floor) (missing = 45),
    sorted largest first (ties by order); js = the first j whose share fits under the cap once the j-1 before it are
    capped; a book under 1 / cap names is equal-weighted."""
    raw = [1.0 / max(v if v is not None else ab.VOL_MISSING, ab.VOL_FLOOR) for v in vols]
    order = sorted(range(len(raw)), key=lambda i: (-raw[i], i))
    n = len(raw)
    tail = {}
    acc = 0.0
    for pos in range(n - 1, -1, -1):
        acc += raw[order[pos]]
        tail[pos + 1] = acc
    js = next((j for j in range(1, n + 1)
               if 1 - (j - 1) * cap > 0 and raw[order[j - 1]] * (1 - (j - 1) * cap) <= cap * tail[j]), None)
    out = [0.0] * n
    for pos, i in enumerate(order, start=1):
        if n * cap < 1 or js is None:
            out[i] = 1.0 / n
        elif pos < js:
            out[i] = cap
        else:
            out[i] = raw[i] * (1 - (js - 1) * cap) / tail[js]
    return out


def test_q1_the_weights_steady_names_weigh_more_and_no_name_passes_the_cap():
    # 64 names, none at the cap: weights in proportion to 1 / volatility
    vols = [20.0, 40.0, None, 5.0] + [45.0] * 60
    w = _weights(vols)
    assert sum(w) == pytest.approx(1.0) and max(w) <= ab.NAME_CAP + 1e-12
    assert w[3] == pytest.approx(2 * w[0]) and w[0] == pytest.approx(2 * w[1]) and w[2] == pytest.approx(w[1] * 40 / 45)
    # the review case (Codex on #1162): one name at 10 %, 32 at 45 % - a clip then a renormalisation gave 8.36 %;
    # water-filling holds the cap and shares the rest
    w = _weights([10.0] + [45.0] * 32)
    assert w[0] == pytest.approx(0.08) and sum(w) == pytest.approx(1.0)
    assert all(x == pytest.approx(0.92 / 32) for x in w[1:])
    clip = [min(x / sum(1 / max(v, 10) for v in [10.0] + [45.0] * 32), 0.08)
            for x in [1 / 10.0] + [1 / 45.0] * 32]
    assert clip[0] / sum(clip) > 0.083                            # what 1.0.0 as first written gave
    # several names at the cap
    w = _weights([5.0, 8.0, 10.0] + [60.0] * 20)
    assert w[:3] == pytest.approx([0.08] * 3) and sum(w) == pytest.approx(1.0) and max(w) <= 0.08 + 1e-12
    # fewer than 1 / cap names: equal weights (the cap cannot hold)
    assert _weights([20.0, 40.0, None, 5.0]) == pytest.approx([0.25] * 4)
    # the pool: equal raw, equal weights
    assert _weights([None] * 1200) == pytest.approx([1 / 1200] * 1200)


# ----------------------------------------------------------------------------- J1
class Resp:
    def __init__(self, body, status=200):
        self._body, self.status_code = body, status

    def json(self):
        return self._body


class Session:
    """Query jobs: RUNNING when posted, DONE (or failed) on the first poll; `taken`: jobs an earlier run left."""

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
            if state == "RUNNING":
                self.taken[jid] = "DONE"
                return Resp({"status": {"state": "RUNNING"}}, self.read_http)
            if state != "DONE":
                return Resp({"status": {"state": "DONE", "errorResult": {"message": state}}}, self.read_http)
            return Resp({"status": {"state": "DONE"}, "statistics": {"query": {"totalBytesProcessed": "1000"}}},
                        self.read_http)
        self.polls.append(url)
        if self.error:
            return Resp({"status": {"state": "DONE", "errorResult": {"message": self.error}}}, self.poll_http)
        return Resp({"status": {"state": "DONE"}, "statistics": {"query": {"totalBytesProcessed": "700000000"}}},
                    self.poll_http)


def test_j1_the_booking_job():
    s, first = Session(), D("2026-10-31")
    assert ab.append(s, PROJECT, "tfb_archive", "US", "SELECT 1", first, sleep=lambda x: None) == (700000000, False)
    job = s.jobs[0]
    assert job["configuration"]["query"] == {
        "query": "SELECT 1", "useLegacySql": False,
        "destinationTable": {"projectId": PROJECT, "datasetId": "tfb_archive", "tableId": "adaptive_book"},
        "writeDisposition": "WRITE_APPEND", "createDisposition": "CREATE_IF_NEEDED",
        "timePartitioning": {"type": "DAY", "field": "book_date"}, "clustering": {"fields": ["arm", "symbol"]}}
    assert job["configuration"]["labels"] == {"tfb": "adaptive_book"}
    assert job["jobReference"] == {"projectId": PROJECT, "jobId": "tfb_book_1-0-0_2026-10-31_0", "location": "US"}
    assert s.polls == ["https://bigquery.googleapis.com/bigquery/v2/projects/%s/jobs/tfb_book_1-0-0_2026-10-31_0"
                       "?location=US" % PROJECT]
    with pytest.raises(RuntimeError, match=r"refused \(HTTP 403\)"):
        ab.append(Session(http=403), PROJECT, "tfb_archive", "US", "SELECT 1", first, sleep=lambda x: None)
    with pytest.raises(RuntimeError, match="the booking failed: Quota exceeded"):
        ab.append(Session(error="Quota exceeded"), PROJECT, "tfb_archive", "US", "SELECT 1", first,
                  sleep=lambda x: None)
    with pytest.raises(RuntimeError, match=r"could not be read \(HTTP 500\)"):
        ab.append(Session(poll_http=500), PROJECT, "tfb_archive", "US", "SELECT 1", first, sleep=lambda x: None)
    ticks = iter([0.0, 700.0])
    with pytest.raises(RuntimeError, match="not done after 600 s; the next run waits for it"):
        ab.append(Session(), PROJECT, "tfb_archive", "US", "SELECT 1", first, sleep=lambda x: None,
                  clock=lambda: next(ticks))


def test_j1_an_earlier_runs_job_is_never_doubled():
    first, n0, n1 = D("2026-10-31"), "tfb_book_1-0-0_2026-10-31_0", "tfb_book_1-0-0_2026-10-31_1"
    s = Session(taken={n0: "RUNNING"})
    assert ab.append(s, PROJECT, "tfb_archive", "US", "SELECT 1", first, sleep=lambda x: None) == (1000, True)
    assert len(s.jobs) == 1 and s.read == [n0, n0] and s.polls == []
    s = Session(taken={n0: "Quota exceeded"})
    assert ab.append(s, PROJECT, "tfb_archive", "US", "SELECT 1", first, sleep=lambda x: None) == (700000000, False)
    assert [j["jobReference"]["jobId"] for j in s.jobs] == [n0, n1]
    with pytest.raises(RuntimeError, match=r"an earlier booking job could not be read \(HTTP 403\)"):
        ab.append(Session(taken={n0: "DONE"}, read_http=403), PROJECT, "tfb_archive", "US", "SELECT 1", first,
                  sleep=lambda x: None)
    s = Session(taken={ab.job_id(first, k): "failed" for k in range(ab.MAX_ATTEMPTS)})
    with pytest.raises(RuntimeError, match="the booking jobs of 2026-10-31 failed 20 times; nothing written"):
        ab.append(s, PROJECT, "tfb_archive", "US", "SELECT 1", first, sleep=lambda x: None)


# ----------------------------------------------------------------------------- S1
def srow(arm, d, gap, n, ret, mkt):
    return {"arm": arm, "d": d, "gap": str(gap), "n": str(n), "ret": str(ret), "mkt": str(mkt)}


def scores_fixture():
    """Two weeks of book days; the champion lags, the pool leads; one day without the champion."""
    rows = []
    for d, mkt, (core, broad, pool, champ, allr) in (
            ("2026-11-02", 1.0, (2.0, 3.0, 2.5, 0.5, 1.5)),
            ("2026-11-03", -1.0, (-0.5, -2.0, 0.0, -1.5, -0.8)),
            ("2026-11-09", 0.5, (0.0, 1.0, 1.0, 1.0, 0.7))):
        for arm, ret in (("core", core), ("broad", broad), ("pool", pool), ("champion", champ), ("all", allr)):
            rows.append(srow(arm, d, 7, 30 if arm in ("core", "broad") else 900, ret, mkt))
    rows += [srow("core", "2026-11-10", 7, 33, 9.0, 0.0),                     # no champion that day: not compared
             srow("core", "2026-11-02", 14, 33, 4.0, 2.0), srow("champion", "2026-11-02", 14, 50, 1.0, 2.0),
             srow("ghost", "2026-11-02", 7, 1, 1, 1), srow("core", "bad", 7, 1, 1, 1), srow("core", "2026-11-02", 5, 1, 1, 1),
             srow("core", "2026-11-02", 7, 0, 1, 1), {"arm": "core", "d": "2026-11-02", "gap": "7", "n": "3"}]
    return rows


def test_s1_the_scores():
    q = ab.sql_score(DS)
    assert not WRITES.search(q) and q.startswith("WITH s0 AS (")
    assert "FROM `%s.market_series_daily` WHERE symbol = 'SPY' AND close > 0 AND date >= DATE '2026-10-21'" % DS in q
    assert "FROM `%s.decision_ledger` WHERE cut_date >= DATE '2026-10-31'" % DS in q
    assert "UNION ALL SELECT cut_date, 'champion', symbol, page, price, price_at, 1.0 FROM L WHERE market = 'US' AND " \
           "tradable_us AND status = 'INVESTABLE'" in q
    assert "ON DATE_DIFF(c.d, b.d, DAY) IN (7, 14, 28)" in q
    # both prices are the close of the session SPY is read at: from that close, and before the US open of the day
    # (Codex on #1162: a capture after the close holds that day's close, a session SPY does not read)
    assert ("AND B.price_at >= TIMESTAMP(DATETIME(pm.s0d, TIME '21:05:00')) AND B.price_at < TIMESTAMP(DATETIME(B.d0, "
            "TIME '13:30:00')) AND e.price_at >= TIMESTAMP(DATETIME(pm.s1d, TIME '21:05:00')) AND e.price_at < "
            "TIMESTAMP(DATETIME(pm.d1, TIME '13:30:00'))") in q
    assert "e.price / B.price BETWEEN 1 / 3 AND 3" in q and "SUM(w * r) / SUM(w) AS ret" in q
    got = ab.parse_scores(scores_fixture())
    assert len(got) == 18 and {g["arm"] for g in got} == {"core", "broad", "pool", "champion", "all"}
    assert got[0] == {"arm": "core", "d": D("2026-11-02"), "gap": 7, "n": 30, "ret": 2.0, "mkt": 1.0}
    assert ab.parse_scores(None) == []
    board = {(r["gap"], r["arm"]): r for r in ab.scoreboard(got)}
    core = board[(7, "core")]                       # +1.0, +0.5, -0.5 over SPY; +1.5, +1.0, -1.0 over the champion
    assert core["days"] == 3 and core["names"] == 30
    assert core["x_spy"] == pytest.approx(1.0 / 3) and core["x_champ"] == pytest.approx(0.5)
    assert core["beat"] == 2 and core["worst"] == pytest.approx(-0.5)
    assert board[(7, "champion")]["x_champ"] == 0 and board[(7, "champion")]["beat"] == 0
    assert board[(14, "core")]["days"] == 1 and board[(14, "core")]["x_champ"] == pytest.approx(3.0)
    assert board[(14, "pool")]["days"] == 0 and board[(14, "pool")]["x_spy"] is None
    assert board[(28, "core")]["days"] == 0 and len(board) == 15
    weeks, cum = ab.weekly_chain(got)
    assert weeks == [D("2026-11-02"), D("2026-11-09")]            # 3 Nov is under 7 days after 2 Nov: left out
    assert cum["core"] == pytest.approx(100 * (1.02 * 1.0 - 1))
    assert cum["pool"] == pytest.approx(100 * (1.025 * 1.01 - 1))
    assert cum["spy"] == pytest.approx(100 * (1.01 * 1.005 - 1))
    # a Saturday book and the Monday after it start from the same close: never both
    sat = [dict(g, d=D("2026-10-31")) for g in got if g["d"] == D("2026-11-02") and g["gap"] == 7]
    assert ab.weekly_chain(sat + got)[0] == [D("2026-10-31"), D("2026-11-09")]
    assert ab.weekly_chain([]) == ([], {"core": 0.0, "broad": 0.0, "pool": 0.0, "champion": 0.0, "all": 0.0,
                                        "spy": 0.0})


# ----------------------------------------------------------------------------- G1
def today_fixture():
    rows = []
    for i, (sym, sec, w, vol) in enumerate((("AAA.US", "Technology", 0.05, 20.0), ("BBB.US", "Technology", 0.03, 40.0),
                                            ("CCC.US", "Energy", 0.02, None))):
        rows.append({"d": "2026-12-03", "symbol": sym, "sector": sec, "weight": str(w), "comp": "0.9%d" % i,
                     "sector_rank": str(i + 1), "overall_score": "61.5", "momentum_score": "70", "from_52w_high_pct":
                     "-4.26", "risk_score": "40", "volatility_30d_pct": "" if vol is None else str(vol),
                     "rating": "REDUCE" if i == 1 else "HOLD", "status": "INVESTABLE" if i == 0 else "WATCHLIST",
                     "first_binding": "" if i == 0 else "Engine recommends REDUCE"})
    rows.append({"d": "2026-12-03", "symbol": "", "weight": "0.1"})
    rows.append({"d": "2026-12-03", "symbol": "DDD.US", "weight": ""})
    return rows


def test_g1_the_page():
    today = ab.parse_today(today_fixture())
    assert [r["symbol"] for r in today] == ["AAA.US", "BBB.US", "CCC.US"] and today[2]["vol"] is None
    board = ab.scoreboard(ab.parse_scores(scores_fixture()))
    weeks, cum = ab.weekly_chain(ab.parse_scores(scores_fixture()))
    p = ab.page_rows(today, board, weeks, cum, "2026-12-04 10:00", {"held": 33, "first": "2026-10-31",
                                                                     "last": "2026-12-02", "booked": 33})
    assert all(len(r) == ab.WIDTH for r in p)
    g = [[c for c in r if c != ""] for r in p]
    assert g[0][0].startswith("ADAPTIVE BOOK") and "OBSERVE ONLY" in g[1][0] and "adaptive_book 1.0.0" in g[1][0]
    assert g[2] == ["The book (BigQuery table adaptive_book) holds 33 day(s), from 2026-10-31 to 2026-12-02; this run "
                    "booked 33 new day(s)."]
    i = next(n for n, r in enumerate(g) if r and str(r[0]).startswith("1. TODAY'S CORE BOOK"))
    assert "snapshot of 2026-12-03" in g[i][0]
    assert g[i + 1] == ["3 names in 2 sectors; the largest sector Technology at 8.0 % of the book; the largest name at "
                        "5.0 %."]
    assert g[i + 3] == ["AAA.US", "Technology", "5.0", "90", 1, "61.5", "70.0", "-4.3", "40", "20", "HOLD",
                        "(investable)"]
    assert g[i + 4][-2:] == ["REDUCE", "Engine recommends REDUCE"]
    assert p[i + 5][9] == ""                                       # no volatility read: blank, not 0
    j = next(n for n, r in enumerate(g) if r and str(r[0]).startswith("2. SCOREBOARD"))
    assert g[j + 2] == [7, ab.ARMS[0][1], 3, 30, "+0.33", "+0.50", 2, "-0.50"]
    champ = next(r for r in g[j + 2:] if len(r) > 1 and r[1] == ab.ARMS[3][1])
    assert champ == [7, ab.ARMS[3][1], 3, 900, "-0.17", "-0.50"]      # no comparison with itself
    k = next(n for n, r in enumerate(g) if r and str(r[0]).startswith("3. WEEKLY CHAIN"))
    assert "2 week(s) from 2026-11-02" in g[k][0] and g[k + 2] == [ab.ARMS[0][1], "+2.00"]
    assert g[k + 7] == ["SPY", "+1.51"]
    empty = [[c for c in r if c != ""] for r in ab.page_rows([], ab.scoreboard([]), [], {}, "s")]
    assert ["no snapshot read for today"] in empty and ["no booked day has its later snapshot yet"] in empty
    assert ab._f(-0.001) == "+0.00" and ab._f(None) == ""


# ----------------------------------------------------------------------------- N1
class _Query:
    def __init__(self, days=None, booked=None, error=None, booked_error=None, today=None, scores=None):
        self.sql, self.error, self.booked_error = [], error, booked_error
        self.days = [d.isoformat() for d in span("2026-10-31", "2026-12-03")] if days is None else days
        self.booked = [d.isoformat() for d in span("2026-10-31", "2026-12-01")] if booked is None else booked
        self.today = today_fixture() if today is None else today
        self.scores = scores_fixture() if scores is None else scores

    def __call__(self, session, project, location, sql):
        assert (project, location) == (PROJECT, "US")
        self.sql.append(sql)
        if self.error and len(self.sql) >= self.error[0]:
            raise self.error[1]
        if sql == dl.sql_days(DS):
            return [{"d": d} for d in self.days]
        if sql == ab.sql_booked(DS):
            if self.booked_error:
                raise self.booked_error
            return [{"d": d} for d in self.booked]
        if sql.startswith("WITH b AS ("):
            return list(self.today)
        if sql == ab.sql_score(DS):
            return list(self.scores)
        raise AssertionError("unexpected read")


def test_n1_nothing_is_written(monkeypatch, capsys):
    q, b, s = _Query(), Book({"Adaptive_Book": Sheet([["old"]])}), Session()
    monkeypatch.setenv("TFB_ADAPTIVE_BOOK", "off")
    assert ab.run_once(False, book=b, session=s, query=q, now=at("2026-12-03")) == 0 and q.sql == [] and s.jobs == []
    monkeypatch.setenv("TFB_ADAPTIVE_BOOK", "on")
    monkeypatch.setenv("TFB_BQ_DATASET", "bad`; DROP")
    assert ab.run_once(False, book=b, session=s, query=q, now=at("2026-12-03")) == 2 and q.sql == []
    monkeypatch.setenv("TFB_BQ_DATASET", "tfb_archive")
    for nth in (1, 2, 3, 4):                                # the days, the booked days, today's book, the scores
        q = _Query(error=(nth, RuntimeError("HTTP 403")))
        assert ab.run_once(False, book=b, session=Session(), query=q, now=at("2026-12-03")) == 2 and len(q.sql) == nth
    s = Session()
    q = _Query(booked_error=RuntimeError("HTTP 403: Access Denied: Table adaptive_book"))
    assert ab.run_once(False, book=b, session=s, query=q, now=at("2026-12-03")) == 2 and s.jobs == []
    s = Session(error="Quota exceeded")
    assert ab.run_once(False, book=b, session=s, query=_Query(), now=at("2026-12-03")) == 2 and len(s.jobs) == 1
    s = Session()
    assert ab.run_once(True, book=b, session=s, query=_Query(), now=at("2026-12-03")) == 0 and s.jobs == []
    assert b.tabs["Adaptive_Book"].values == [["old"]]
    out = capsys.readouterr().out
    assert "TFB_ADAPTIVE_BOOK is off: nothing read, nothing written" in out and "malformed" in out
    assert out.count("ERROR: RuntimeError: HTTP 403; nothing written") == 4
    assert "ERROR: RuntimeError: the booking failed: Quota exceeded; nothing written" in out
    assert "dry run: would book 1 day(s), 2026-12-02 to 2026-12-02" in out
    assert re.search(r"dry run: \d+ line\(s\) computed, nothing written \| The book \(BigQuery table adaptive_book\) "
                     r"holds 32 day\(s\), from 2026-10-31 to 2026-12-01; this run booked 0 new day", out)


def test_n1_the_first_run(capsys):
    missing = RuntimeError("BigQuery refused the query (HTTP 404): Not found: Table p:tfb_archive.adaptive_book")
    s, b = Session(), Book({})
    q = _Query(booked_error=missing)
    assert ab.run_once(False, book=b, session=s, query=q, now=at("2026-12-04")) == 0
    sql = s.jobs[0]["configuration"]["query"]["query"]
    assert sql == ab.sql_book(DS, span("2026-10-31", "2026-12-03"), "4711")
    assert s.jobs[0]["jobReference"]["jobId"] == "tfb_book_1-0-0_2026-10-31_0"
    assert q.sql[2] == ab.sql_today(DS, D("2026-12-03")) and q.sql[3] == ab.sql_score(DS)
    out = capsys.readouterr().out
    assert "DAYS 34 archived snapshot day(s), 0 booked, 34 to book in this run (at most 40)" in out
    assert "BOOKED 34 day(s), 2026-10-31 to 2026-12-03 (0.70 GB processed)" in out
    assert "RECORD 7 days on, core: 3 day(s), +0.33 points over SPY, +0.50 over the investable names, better on 2" in out
    assert "RECORD 7 days on, pool: 3 day(s), +1.00 points over SPY, +1.17 over the investable names, better on 2" in out
    assert "RECORD 7 days on, broad" not in out and "RECORD 7 days on, champion" not in out
    assert "TODAY core book of 2026-12-03: 3 name(s) in 2 sector(s)" in out
    assert re.search(r"wrote the Adaptive_Book tab \(\d+ line\(s\)\)", out) and "ERROR" not in out
    assert not re.search(r"\b[A-Z]{1,5}\.(US|SR)\b", out)         # counts and dates only, never a symbol
    # no snapshot day at all: nothing booked, nothing scored, the page says so
    s, b = Session(), Book({})
    q = _Query(days=[], booked=[])
    assert ab.run_once(False, book=b, session=s, query=q, now=at("2026-12-04")) == 0 and s.jobs == []
    assert len(q.sql) == 2
    assert ["no snapshot read for today"] in [[c for c in r if c != ""] for r in b.tabs["Adaptive_Book"].values]


def test_n1_a_rerun_adopts_the_earlier_job(capsys):
    s, b = Session(taken={"tfb_book_1-0-0_2026-12-02_0": "RUNNING"}), Book({})
    q = _Query()
    real = q.__call__

    def query(session, project, location, sql):
        if s.read and sql == ab.sql_booked(DS):
            q.booked = [d.isoformat() for d in span("2026-10-31", "2026-12-02")]
        return real(session, project, location, sql)
    assert ab.run_once(False, book=b, session=s, query=query, now=at("2026-12-04")) == 0
    assert len(s.jobs) == 1 and q.sql[2] == ab.sql_booked(DS)
    got = [[c for c in r if c != ""] for r in b.tabs["Adaptive_Book"].values]
    assert got[2][0].startswith("The book (BigQuery table adaptive_book) holds 33 day(s), from 2026-10-31 to "
                                "2026-12-02; this run booked 0 new day(s).")
    assert "an earlier run's booking job from 2026-12-02 was found and is done" in capsys.readouterr().out


def test_n1_a_failed_write(capsys):
    class Broken:
        def worksheet(self, *a, **k):
            raise RuntimeError("sheets down")

        add_worksheet = worksheet
    assert ab.run_once(False, book=Broken(), session=Session(), query=_Query(), now=at("2026-12-04")) == 2
    assert "the tab was not written" in capsys.readouterr().out


def test_n1_main_parses_its_flags(monkeypatch):
    seen = {}
    monkeypatch.setattr(ab, "run_once", lambda dry, **kw: seen.setdefault("dry", dry) and 0)
    ab.main(["--dry-run"])
    assert seen["dry"] is True


# ----------------------------------------------------------------------------- Y1
def test_y1_workflow_pin_and_lane():
    wf = yaml.safe_load((ROOT / ".github/workflows/adaptive_book.yml").read_text(encoding="utf-8"))
    on = wf.get(True) or wf.get("on")
    assert on["workflow_run"] == {"workflows": ["📒 Decision Ledger"], "types": ["completed"], "branches": ["main"]}
    assert on["workflow_dispatch"]["inputs"]["dry_run"]["default"] is False
    assert wf["permissions"] == {"contents": "read"}
    job = wf["jobs"]["book"]
    assert job["if"] == ("github.event_name == 'workflow_dispatch' || github.event.workflow_run.conclusion == "
                         "'success'")
    assert job["concurrency"] == {"group": "tfb-adaptive-book", "cancel-in-progress": False}
    run = job["steps"][-1]
    assert run["env"]["TFB_ADAPTIVE_BOOK"] == "${{ vars.TFB_ADAPTIVE_BOOK || 'on' }}"
    assert "python scripts/adaptive_book.py" in run["run"]
    from scripts import verify_deployment as vd
    assert ("adaptive_book", "1.0.0", "adaptive book") in vd.SCRIPTS
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_adaptive_book.py" in ci
