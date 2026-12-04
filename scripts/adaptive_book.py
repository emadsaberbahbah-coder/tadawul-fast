#!/usr/bin/env python3
"""
scripts/adaptive_book.py
================================================================================
TFB Adaptive Book - a broad, diversified daily book beside the engine's investable list (observe)
--------------------------------------------------------------------------------
v1.1.1 (2026-12-04) [TODAY-ONCE]
  WHY: the first live run of 1.1.0 (4 Dec, after the merge) ended with a read timeout and wrote nothing: "Read timed
       out (read timeout=120)" on today's lists. BigQuery runs a CTE again for every reference to it, and 1.1.0's
       sql_today referred to the day's own book - which reads the archive - again and again down its chain. The page
       of the run before stayed in place; the booked rows were not touched. 1.1.0's query had been run live only
       with the day's rows read from the table, not as generated.
  WHAT: sql_today reads the day's own book ONCE (t0: one row a name, with its weight in the core arm) and takes the
       day down one line of CTEs, each read once (m0 to m5). The booked days come from the book's table: the steady
       books of the day before and the day a week before by _steady_ctes, and for the day itself each name's
       composite summed over the booked days of its window. The lists, their columns and their order are unchanged.
       With no booked day a typed empty pool stands in for the table.
       Run live as generated for 4 Dec: 47 slot-seconds, 23 MB, 33 steady names and 20 fresh. On a booked day (3 Dec)
       the day's steady book from this query equals the derived arm name for name: 33 of 33, weights equal, the
       steady composite equal to 3e-16.
  NOT IN THIS VERSION: sql_book, sql_score, sql_churn, the scoreboard, the chain and the page are unchanged.

v1.1.0 (2026-12-04) [STEADY] [ALL-DAYS]
  WHY: owner, 4 Dec 2026 11:09 Riyadh: apply the recommendations so the final decision improves and no opportunity is
       missed. Read that morning on the book's own table (34 booked days, 31 Oct - 3 Dec 2026):
         - the core arm is not a list a person can follow: on average 14 of its 33 names are new each day (58 % are
           kept from one day to the next, 23 % from one week to the next; 226 different names in 34 days). Of the
           names that left, 3 in 4 were still eligible: their composite had moved a few ranks. The paper record of
           the core arm buys a fresh book every time, at no cost.
         - the scoreboard counted only the days on which the engine's investable names had a result. That list has
           shrunk (3 names on 2 Dec), so the newest days - rising days, on which the book trailed SPY - were left
           out: one week on, the core arm read +1.56 points over SPY (11 days) when all 14 scored days give +0.86.
           The weekly chain waited for the investable names too, and so had stopped at 22 Nov.
  WHAT:
    [ALL-DAYS] An arm's average over SPY, its worst day and its names use EVERY scored day of the arm. The comparison
       with the engine's investable names keeps to the days both have, and the page shows that count beside it. The
       weekly chain takes the weeks the book's own arms and all tradable names have; a week on which no investable
       name has a result counts as cash (0 %) for the investable arm, and the page says how many such weeks.
    [STEADY] A fourth arm, 'steady', DERIVED at read time from the frozen pool rows (nothing new is booked; the table
       and BOOK_VERSION are unchanged): the 3 best names of each sector by the STEADY composite - the sum of a name's
       composite over the booked days of the last STEADY_DAYS days, divided by the number of those days (a day on
       which the name was not eligible counts as 0, so a newcomer rises over days, not in one) - among names
       eligible that day with a risk score of 45 or less; the same inverse-volatility weights and name cap as core.
       It is scored on the scoreboard and the weekly chain beside the others, from its first day.
       The page now lists TODAY'S STEADY BOOK (with the analyst upside, whether each name is new since the day
       before, and what holds it on the engine's page; before any day is booked the table is not read and the day
       stands on its own snapshot), then FRESH TODAY - the names of today's core arm that are
       not in the steady book yet - and a new section, how much each book changes from one day to the next.
  NOT IN THIS VERSION: the booked arms, their weights, the pool, the composite and every booked row are unchanged
       (sql_book is byte-identical). Observe only, as before.
  Rollback: git revert (the derived arm leaves no rows behind); TFB_ADAPTIVE_BOOK=off still stops everything.

v1.0.0 (2026-12-04)
  WHY: owner, 4 Dec 2026 02:52 Riyadh (in Arabic): review everything that keeps the system from the best names or
       from a correct evaluation, then correct or rebuild - the system needs substantial changes that move it from a
       conservative design that prevents taking opportunities to one more flexible, able to adapt, financially stable
       and growing gradually every day.
       Read that night on the decision ledger (33 frozen days, 31 Oct - 2 Dec 2026, about 2,900 US names an account
       can trade each day, against SPY, only prices refreshed after the close):
         - the engine's investable names lagged the whole tradable universe at every horizon: -0.55 points over one
           week (11 days), -0.64 over two (9 days), -2.64 over four (5 days); on 2 Dec only 3 names were investable;
         - the names held ONLY by the score (REDUCE / SELL from the mid-score fallbacks, no risk rule) beat the
           universe: +1.23 / +1.15 points over two weeks, +1.36 / +1.93 over four;
         - the names held by a stated reason did not (REDUCE other -0.45, SELL other -1.60 over two weeks), and
           STRONG SELL / AVOID lagged by -4.84 (two weeks) and -7.03 (four): those vetoes work;
         - the eligible pool (2 billion or more, not STRONG SELL / AVOID, no stated-reason REDUCE / SELL, within 30 %
           of the 52-week high, with a sector; about 1,200 names) beat the investable names on 10 of 11, 9 of 9 and 5
           of 5 days: +0.92, +1.63 and +3.55 points;
         - on 15 months of price history (about 500 US names), the lowest-volatility third lagged all names by 0.86
           points a month (t -2.4; above them in 5 months of 15): the engine's low-risk preference costs return.
       So breadth and evidence-backed vetoes beat a narrow, score-and-risk-filtered list. Five weeks are a short
       record: this script does not change the engine. It builds the broad book every day, freezes it before any
       result, and measures it against the engine's investable names and SPY, so the owner can see - day by day -
       whether a more flexible design earns its place.
  WHAT, each run (after the decision ledger, and on dispatch):
    1. The days: the archived snapshot days from FIRST_DAY, and the days already booked.
    2. BOOK each day not yet booked, before the current UTC day (as the ledger), oldest first, MAX_DAYS a run: ONE
       query job builds the day's rows from the archive with the ledger's own definitions
       (decision_ledger.sql_freeze) and appends them to the table adaptive_book (partitioned by book_date). A day
       is written once and never replaced (a fixed job name per day: a rerun waits for, or adopts, an earlier job);
       each day also gets one 'day' row (no symbol, no price), so a day with no eligible name is still booked and
       never holds back the days after it.
       The ELIGIBLE POOL of a day: US names an account can trade, market value 2 billion or more, a sector, an
       overall score, a momentum score and a 52-week distance, within 30 % of the 52-week high, not BLOCKED, not
       rated STRONG SELL or AVOID, not REDUCE / SELL for a stated reason (the score-only fallbacks are admitted),
       not held by 'Incomplete fundamentals', 'Market on hold' or unresolved scoring, and WITH an analyst
       consensus price (read from the same capture of the archive: on the ledger the names without one did worse
       than those with one in every group - among names that passed the conservative gate -1.35 points over SPY
       in two weeks against +0.01 to +0.20; among the rest +0.41 in four weeks against +1.22 to +2.92).
       The COMPOSITE: the mean of three percentile ranks within the pool of the day - overall score, momentum score
       and nearness to the 52-week high (each tested on the ledger and, for the last two, on 15 months of prices).
       Three ARMS, each frozen with its weights:
         core  - the 3 best composites of each sector among names with a risk score of 45 or less; weights by
                 inverse 30-day volatility, no name above NAME_CAP (water-filling: the largest take the cap, the rest
                 share what is left in proportion; a book too small for the cap - under 1 / NAME_CAP names - is
                 equal-weighted) (the steadier book);
         broad - the 3 best composites of each sector, any risk; the same weights;
         pool  - the whole eligible pool, equal weights (the reference: breadth alone).
    3. SCORE every booked day once its later snapshot exists, 7, 14 and 28 days on (the price in the later frozen
       ledger day, a close at both ends), weighted, against SPY over the same sessions; and the engine's investable
       names and all tradable names of the same day, from the ledger. Both prices must be the close of the session
       SPY is read at - the last session before each day: refreshed at or after that close and before the US open
       of the day (13:30 UTC). A day captured after the close (its prices are that day's close) scores no name.
    4. The page, Adaptive_Book: today's provisional core book (from the latest snapshot, not frozen until the day
       has passed), the scoreboard of the arms, and a weekly chain (one book a week, held a week, compounded).
  OBSERVE ONLY: nothing reads the book to decide; no rating, gate, plan or order changes. The page lists names for
       the owner to read; any trade is his.
  LOGS: the repository's run logs are public: counts and dates only - never a symbol.
  ROLLBACK: repository Variable TFB_ADAPTIVE_BOOK=off (nothing read, nothing written).

ENV
    DEFAULT_SPREADSHEET_ID, GOOGLE_SHEETS_CREDENTIALS, TFB_BQ_PROJECT, TFB_BQ_DATASET (tfb_archive),
    TFB_BQ_LOCATION (US), TFB_ADAPTIVE_BOOK (on | off), GITHUB_RUN_ID (recorded on each booked row).
Exit: 0 written (or computed in a dry run, or nothing new, or switched off), 2 a read, a booking or the write failed.

Not a licensed financial adviser; the owner decides and executes every trade.
================================================================================
"""
from __future__ import annotations

import argparse
import datetime as _dt
import os
import re
import sys
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from scripts import decision_ledger as dl
from scripts import news_board as nb

__version__ = "1.1.1"
BOOK_VERSION = "1.0.0"
_SLEEP = time.sleep

UTC = _dt.timezone.utc
RIYADH = _dt.timezone(_dt.timedelta(hours=3))
BQ_API = dl.BQ_API
TABLE = "adaptive_book"
TAB = "Adaptive_Book"
WIDTH = 15
FIRST_DAY = dl.FIRST_DAY
MAX_DAYS = 40
MAX_ATTEMPTS = 20
POOL_CAP = 2e9                                     # market value, the same pool as the ledger's eligible_pool_us
POOL_OFF_HIGH = -30.0                              # within 30 % of the 52-week high
PER_SECTOR = 3                                     # names a sector in the core and broad arms
CORE_RISK_CAP = 45.0                               # the core arm's risk-score ceiling (the engine's conservative cap)
NAME_CAP = 0.08                                    # no name above 8 % of an arm (one clip, then renormalised)
VOL_FLOOR = 10.0                                   # a 30-day volatility under 10 % weighs as 10 %
VOL_MISSING = 45.0                                 # no volatility read: weighed as the universe median (about 45 %)
STEADY_DAYS = 20                                   # days of composite summed for the steady arm (1.1.0)
GAPS = (7, 14, 28)                                 # days from the book to its later snapshot
CLOSE_UTC = "21:05:00"                             # a price refreshed from this time of a session's day is its close
OPEN_UTC = "13:30:00"                              # the earliest US open in UTC: a day's price must be from before it
VETO_BINDING = ("Incomplete fundamentals", "Market on hold", "Scoring unresolved after settlement passes")
ARMS: Tuple[Tuple[str, str], ...] = (
    ("core", "Core: 3 best of each sector, risk 45 or less, weighted by inverse volatility"),
    ("steady", "Steady: 3 best of each sector by the %d-day composite, risk 45 or less, the same weights" % STEADY_DAYS),
    ("broad", "Broad: 3 best of each sector, any risk, weighted by inverse volatility"),
    ("pool", "Pool: every eligible name, equal weights"),
    ("champion", "The engine's investable names (today's system)"),
    ("all", "All tradable US names"),
)
DERIVED = ("steady",)                              # arms derived at read time from the frozen pool rows
BOOK_ARMS = ("core", "steady", "broad", "pool", "all")   # the weekly chain needs these; the investable arm may be cash
SHOW_BOOK = 60                                     # names shown in a list of the page at most
_ID_RE = re.compile(r"^[A-Za-z0-9_\-]+$")

text, num, day = nb.text, nb.num, dl.day


def _out(msg: str) -> None:
    print("[adaptive_book %s] %s" % (__version__, msg), flush=True)


def enabled() -> bool:
    return (os.environ.get("TFB_ADAPTIVE_BOOK") or "on").strip().lower() not in ("off", "0", "false", "no")


# ----------------------------------------------------------------------------- #
# The book of a day (one SELECT, the ledger's own definitions)
# ----------------------------------------------------------------------------- #
def sql_book(ds: str, days: Sequence[_dt.date], run_id: str) -> str:
    """The rows of the three arms for `days`, from the archive, as known at each day's cut."""
    run = re.sub(r"[^0-9A-Za-z_-]", "", run_id or "") or "local"
    veto = ", ".join("'%s'" % v for v in VETO_BINDING)
    return (
        "WITH x AS ({freeze}), "
        # the analyst consensus of the same capture (the ledger does not keep it): names without one lagged in every
        # group of the ledger, so the pool requires one
        "t AS (SELECT snapshot_date AS cut_date, source_page AS page, symbol, target_price FROM `{ds}.v_universe` "
        "WHERE snapshot_date IN ({days}) AND source_page IN ({pages}) "
        "QUALIFY ROW_NUMBER() OVER (PARTITION BY snapshot_date, source_page, symbol ORDER BY captured_at DESC) = 1), "
        "e AS (SELECT x.*, t.target_price FROM x LEFT JOIN t USING (cut_date, page, symbol) "
        "WHERE market = 'US' AND tradable_us "
        "QUALIFY ROW_NUMBER() OVER (PARTITION BY cut_date, symbol ORDER BY page) = 1), "
        "p AS (SELECT * FROM e WHERE market_cap >= {cap} AND IFNULL(sector, '') != '' AND overall_score IS NOT NULL "
        "AND momentum_score IS NOT NULL AND from_52w_high_pct IS NOT NULL AND from_52w_high_pct >= {off} "
        "AND IFNULL(status, '') != 'BLOCKED' AND IFNULL(rating, '') NOT IN ('STRONG_SELL', 'AVOID') "
        "AND NOT (IFNULL(rating, '') IN ('REDUCE', 'SELL') AND NOT (score_only_reduce OR score_only_sell)) "
        "AND IFNULL(first_binding, '') NOT IN ({veto}) AND IFNULL(target_price, 0) > 0), "
        "r AS (SELECT *, (PERCENT_RANK() OVER (PARTITION BY cut_date ORDER BY overall_score) "
        "+ PERCENT_RANK() OVER (PARTITION BY cut_date ORDER BY momentum_score) "
        "+ PERCENT_RANK() OVER (PARTITION BY cut_date ORDER BY from_52w_high_pct)) / 3 AS comp FROM p), "
        "k AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY cut_date, sector ORDER BY comp DESC, symbol) AS sector_rank, "
        "ROW_NUMBER() OVER (PARTITION BY cut_date, sector, IFNULL(risk_score, 0) <= {risk} "
        "ORDER BY comp DESC, symbol) AS sector_rank_capped FROM r), "
        "a AS (SELECT 'core' AS arm, k.* FROM k WHERE IFNULL(risk_score, 0) <= {risk} AND sector_rank_capped <= {per} "
        "UNION ALL SELECT 'broad' AS arm, k.* FROM k WHERE sector_rank <= {per} "
        "UNION ALL SELECT 'pool' AS arm, k.* FROM k), "
        "w AS (SELECT a.*, IF(arm = 'pool', 1.0, 1.0 / GREATEST(IFNULL(volatility_30d_pct, {vmiss}), {vfloor})) AS raw "
        "FROM a), "
        # the cap by water-filling: the j-1 largest raws take the cap, the rest share what is left in proportion to
        # their raw; js = the first j whose share fits under the cap (a threshold on raw, so the capped are a prefix)
        "w1 AS (SELECT w.*, ROW_NUMBER() OVER (PARTITION BY cut_date, arm ORDER BY raw DESC, symbol) AS j, "
        "SUM(raw) OVER (PARTITION BY cut_date, arm ORDER BY raw DESC, symbol ROWS BETWEEN CURRENT ROW AND UNBOUNDED "
        "FOLLOWING) AS tail, COUNT(*) OVER (PARTITION BY cut_date, arm) AS nn FROM w), "
        "w2 AS (SELECT w1.*, MIN(IF(1 - (j - 1) * {ncap} > 0 AND raw * (1 - (j - 1) * {ncap}) <= {ncap} * tail, j, NULL)) "
        "OVER (PARTITION BY cut_date, arm) AS js FROM w1), "
        "w3 AS (SELECT w2.*, MAX(IF(j = js, tail, NULL)) OVER (PARTITION BY cut_date, arm) AS tail_js FROM w2) "
        "SELECT cut_date AS book_date, arm, symbol, page, sector, industry, price, price_at, market_cap, "
        "CASE WHEN nn * {ncap} < 1 OR js IS NULL THEN 1.0 / nn WHEN j < js THEN {ncap} "
        "ELSE raw * (1 - (js - 1) * {ncap}) / tail_js END AS weight, comp, sector_rank, "
        "overall_score, momentum_score, from_52w_high_pct, risk_score, volatility_30d_pct, target_price, "
        "100 * (target_price / price - 1) AS analyst_upside_pct, rating, rating_rule, "
        "status, first_binding, decision_key, '{bv}' AS book_version, CURRENT_TIMESTAMP() AS booked_at, "
        "'{run}' AS source_run FROM w3 "
        # one 'day' row per day booked, so a day with no eligible name (an outage of the consensus, say) is still
        # booked once and never blocks the days after it (no symbol, no price: it is scored nowhere)
        "UNION ALL SELECT DISTINCT cut_date, 'day', {nulls}, '{bv}', CURRENT_TIMESTAMP(), '{run}' FROM x"
    ).format(nulls=", ".join("CAST(NULL AS %s)" % t for t in _DAY_ROW_TYPES), freeze=dl.sql_freeze(ds, days, run_id), ds=ds,
             days=", ".join("DATE '%s'" % d.isoformat() for d in sorted(days)),
             pages=", ".join("'%s'" % p for p in dl.PAGES), cap="%d" % POOL_CAP, off="%g" % POOL_OFF_HIGH, veto=veto,
             risk="%g" % CORE_RISK_CAP, per=PER_SECTOR, vmiss="%g" % VOL_MISSING, vfloor="%g" % VOL_FLOOR,
             ncap="%g" % NAME_CAP, bv=BOOK_VERSION, run=run)


# the types of the 22 columns between arm and book_version, for the 'day' row (a bare NULL reads as INT64)
_DAY_ROW_TYPES = ("STRING",) * 4 + ("FLOAT64", "TIMESTAMP") + ("FLOAT64",) * 3 + ("INT64",) + ("FLOAT64",) * 7 + \
    ("STRING",) * 5


def sql_booked(ds: str) -> str:
    """The days the book already holds (its partition column only)."""
    return ("SELECT DISTINCT CAST(book_date AS STRING) AS d FROM `{ds}.{t}` WHERE book_date >= DATE '{first}' "
            "ORDER BY d").format(ds=ds, t=TABLE, first=FIRST_DAY.isoformat())


def table_missing(err: Exception) -> bool:
    msg = text(err)
    return "Not found" in msg and TABLE in msg


def to_book(available: Sequence[_dt.date], booked: Sequence[_dt.date], today: _dt.date) -> List[_dt.date]:
    have = set(booked)
    return sorted(d for d in set(available) if d not in have and FIRST_DAY <= d < today)[:MAX_DAYS]


def job_id(first: _dt.date, attempt: int) -> str:
    """Fixed by the book layout, the oldest day and the attempt (as the ledger's): never a second append."""
    return "tfb_book_%s_%s_%d" % (BOOK_VERSION.replace(".", "-"), first.isoformat(), attempt)


def _job_url(project: str, jid: str, location: str) -> str:
    return "%s/projects/%s/jobs/%s?location=%s" % (BQ_API, project, jid, location)


def _wait(session: Any, project: str, jid: str, location: str, job: Dict[str, Any], poll_s: float, timeout_s: float,
          sleep: Callable[[float], None], clock: Callable[[], float]) -> Dict[str, Any]:
    deadline = clock() + timeout_s
    while ((job.get("status") or {}).get("state")) != "DONE":
        if clock() > deadline:
            raise RuntimeError("the booking job was not done after %d s; the next run waits for it, and adds no "
                               "second one" % int(timeout_s))
        sleep(poll_s)
        r = session.get(_job_url(project, jid, location), timeout=60)
        if r.status_code != 200:
            raise RuntimeError("the booking job could not be read (HTTP %s)" % r.status_code)
        job = r.json() or {}
    return job


def append(session: Any, project: str, dataset: str, location: str, sql: str, first: _dt.date,
           poll_s: float = 2.0, timeout_s: float = 600.0, sleep: Callable[[float], None] = time.sleep,
           clock: Callable[[], float] = time.monotonic) -> Tuple[int, bool]:
    """One query job APPENDING the books (created on the first run, partitioned by book_date): all the rows of the
    run, or none. Returns (bytes processed, whether the job was an earlier run's)."""
    for attempt in range(MAX_ATTEMPTS):
        jid = job_id(first, attempt)
        body = {
            "jobReference": {"projectId": project, "jobId": jid, "location": location},
            "configuration": {"query": {
                "query": sql, "useLegacySql": False,
                "destinationTable": {"projectId": project, "datasetId": dataset, "tableId": TABLE},
                "writeDisposition": "WRITE_APPEND", "createDisposition": "CREATE_IF_NEEDED",
                "timePartitioning": {"type": "DAY", "field": "book_date"},
                "clustering": {"fields": ["arm", "symbol"]},
            }, "labels": {"tfb": "adaptive_book"}},
        }
        resp = session.post("%s/projects/%s/jobs" % (BQ_API, project), json=body, timeout=60)
        earlier = resp.status_code == 409
        if earlier:
            resp = session.get(_job_url(project, jid, location), timeout=60)
            if resp.status_code != 200:
                raise RuntimeError("an earlier booking job could not be read (HTTP %s)" % resp.status_code)
        elif resp.status_code not in (200, 201):
            raise RuntimeError("the booking job was refused (HTTP %s)" % resp.status_code)
        job = _wait(session, project, jid, location, resp.json() or {}, poll_s, timeout_s, sleep, clock)
        err = (job.get("status") or {}).get("errorResult")
        if err and earlier:
            continue
        if err:
            raise RuntimeError("the booking failed: %s" % text(err.get("message", "failed"))[:300])
        return int(float(((job.get("statistics") or {}).get("query") or {}).get("totalBytesProcessed") or 0)), earlier
    raise RuntimeError("the booking jobs of %s failed %d times; nothing written" % (first.isoformat(), MAX_ATTEMPTS))


# ----------------------------------------------------------------------------- #
# Today's provisional book (read, not frozen)
# ----------------------------------------------------------------------------- #
_POOL_COLS = "book_date, symbol, page, sector, price, price_at, risk_score, volatility_30d_pct, comp"


def _steady_ctes() -> str:
    """The steady arm as CTEs over a CTE `pl` the caller defines (the pool rows of the days it needs, _POOL_COLS):
    dn (the booked days of each day's window), sm (every pool row with its steady composite: the sum of the name's
    composite over the window divided by the window's booked days - a day the name was not in the pool counts as 0 -
    and sdays, the days of the window it was in the pool), sk (ranked within the day and sector among risk 45 or
    less), then the same inverse-volatility weights and water-filled cap as the booked arms, and sd: one row a day
    and name (weight, scomp, sdays, srank)."""
    win = "RANGE BETWEEN %d PRECEDING AND CURRENT ROW" % (STEADY_DAYS - 1)
    return (
        "dn AS (SELECT book_date, COUNT(*) OVER (ORDER BY UNIX_DATE(book_date) {win}) AS ndays "
        "FROM (SELECT DISTINCT book_date FROM pl)), "
        "sm AS (SELECT pl.*, dn.ndays, SUM(comp) OVER (PARTITION BY symbol ORDER BY UNIX_DATE(book_date) {win}) "
        "/ dn.ndays AS scomp, COUNT(*) OVER (PARTITION BY symbol ORDER BY UNIX_DATE(book_date) {win}) AS sdays "
        "FROM pl JOIN dn USING (book_date)), "
        "sk AS (SELECT sm.*, ROW_NUMBER() OVER (PARTITION BY book_date, sector ORDER BY scomp DESC, symbol) AS srank "
        "FROM sm WHERE IFNULL(risk_score, 0) <= {risk}), "
        "sw AS (SELECT sk.*, 1.0 / GREATEST(IFNULL(volatility_30d_pct, {vmiss}), {vfloor}) AS rawx FROM sk "
        "WHERE srank <= {per}), "
        "sx1 AS (SELECT sw.*, ROW_NUMBER() OVER (PARTITION BY book_date ORDER BY rawx DESC, symbol) AS jx, "
        "SUM(rawx) OVER (PARTITION BY book_date ORDER BY rawx DESC, symbol ROWS BETWEEN CURRENT ROW AND UNBOUNDED "
        "FOLLOWING) AS tailx, COUNT(*) OVER (PARTITION BY book_date) AS nnx FROM sw), "
        "sx2 AS (SELECT sx1.*, MIN(IF(1 - (jx - 1) * {ncap} > 0 AND rawx * (1 - (jx - 1) * {ncap}) <= {ncap} * tailx, "
        "jx, NULL)) OVER (PARTITION BY book_date) AS jsx FROM sx1), "
        "sx3 AS (SELECT sx2.*, MAX(IF(jx = jsx, tailx, NULL)) OVER (PARTITION BY book_date) AS tail_jsx FROM sx2), "
        "sd AS (SELECT book_date, symbol, page, sector, price, price_at, scomp, sdays, srank, "
        "CASE WHEN nnx * {ncap} < 1 OR jsx IS NULL THEN 1.0 / nnx WHEN jx < jsx THEN {ncap} "
        "ELSE rawx * (1 - (jsx - 1) * {ncap}) / tail_jsx END AS weight FROM sx3)"
    ).format(win=win, risk="%g" % CORE_RISK_CAP, vmiss="%g" % VOL_MISSING, vfloor="%g" % VOL_FLOOR, per=PER_SECTOR,
             ncap="%g" % NAME_CAP)


_EMPTY_POOL = ("SELECT * FROM UNNEST(ARRAY<STRUCT<book_date DATE, symbol STRING, page STRING, sector STRING, "
               "price FLOAT64, price_at TIMESTAMP, risk_score FLOAT64, volatility_30d_pct FLOAT64, comp FLOAT64>>[])")
_SHOW = ("comp", "overall_score", "momentum_score", "from_52w_high_pct", "risk_score", "volatility_30d_pct",
         "analyst_upside_pct", "rating", "status", "first_binding")


def sql_today(ds: str, d: _dt.date, history: bool = True) -> str:
    """Day `d` before it is booked: the steady book (lst 'steady', heaviest first) and the names of the day's core
    arm that are not in it (lst 'fresh'), each with what the page shows; was_1 / was_7 = the name was in the steady
    book 1 / 7 days before (n_1 / n_7 = the names that book held: 0 when that day is not booked).
    1.1.1 [TODAY-ONCE]: BigQuery runs a CTE again for every reference to it, and the day's own book (b) reads the
    archive - so b is read ONCE (t0: one row a name), and the day goes down one line of CTEs, each read once (m0 to
    m5). The booked days come from the book's table (cheap, read as often as needed): the steady books of the day
    before and the day a week before by _steady_ctes over the 26 days before `d`, and, for `d` itself, each name's
    composite summed over the booked days of its window (hs) and those days' count (hn) - so the steady composite,
    the rank and the weights of `d` are exactly what _steady_ctes will give once the day is booked.
    history False = no day is booked yet (a first run, or a dry run before the table exists): the table is not read."""
    since = d - _dt.timedelta(days=STEADY_DAYS - 1 + 7)          # the steady books of d-1 and d-7, whole windows
    back = d - _dt.timedelta(days=STEADY_DAYS - 1)               # the first day of d's own window
    past = ("SELECT {cols} FROM `{ds}.{t}` WHERE arm = 'pool' AND book_date >= DATE '{since}' AND book_date < DATE "
            "'{d}'").format(cols=_POOL_COLS, ds=ds, t=TABLE, since=since.isoformat(), d=d.isoformat())
    return (
        "WITH b AS ({book}), "
        "t0 AS (SELECT symbol, {pooled}, MAX(IF(arm = 'core', weight, NULL)) AS core_w FROM b "
        "WHERE arm IN ('pool', 'core') GROUP BY symbol), "
        "pl AS ({past}), {steady}, "
        "hs AS (SELECT symbol, SUM(comp) AS hsum, COUNT(*) AS hdays FROM pl WHERE book_date >= DATE '{back}' "
        "GROUP BY symbol), "
        "hn AS (SELECT COUNT(DISTINCT book_date) AS hcnt FROM pl WHERE book_date >= DATE '{back}'), "
        "yy AS (SELECT symbol, COUNTIF(book_date = DATE '{d1}') > 0 AS was_1, COUNTIF(book_date = DATE '{d7}') > 0 "
        "AS was_7 FROM sd WHERE book_date IN (DATE '{d1}', DATE '{d7}') GROUP BY symbol), "
        "nx AS (SELECT COUNTIF(book_date = DATE '{d1}') AS n_1, COUNTIF(book_date = DATE '{d7}') AS n_7 FROM sd), "
        "m0 AS (SELECT t0.*, (IFNULL(hs.hsum, 0) + t0.comp) / (hn.hcnt + 1) AS scomp, IFNULL(hs.hdays, 0) + 1 AS sdays "
        "FROM t0 LEFT JOIN hs USING (symbol) CROSS JOIN hn), "
        "m1 AS (SELECT m0.*, IFNULL(risk_score, 0) <= {risk} AND ROW_NUMBER() OVER (PARTITION BY IFNULL(risk_score, 0) "
        "<= {risk}, sector ORDER BY scomp DESC, symbol) <= {per} AS in_steady FROM m0), "
        "m2 AS (SELECT m1.*, 1.0 / GREATEST(IFNULL(volatility_30d_pct, {vmiss}), {vfloor}) AS rawx FROM m1 "
        "WHERE in_steady OR core_w IS NOT NULL), "
        "m3 AS (SELECT m2.*, ROW_NUMBER() OVER (PARTITION BY in_steady ORDER BY rawx DESC, symbol) AS jx, "
        "SUM(rawx) OVER (PARTITION BY in_steady ORDER BY rawx DESC, symbol ROWS BETWEEN CURRENT ROW AND UNBOUNDED "
        "FOLLOWING) AS tailx, COUNT(*) OVER (PARTITION BY in_steady) AS nnx FROM m2), "
        "m4 AS (SELECT m3.*, MIN(IF(1 - (jx - 1) * {ncap} > 0 AND rawx * (1 - (jx - 1) * {ncap}) <= {ncap} * tailx, "
        "jx, NULL)) OVER (PARTITION BY in_steady) AS jsx FROM m3), "
        "m5 AS (SELECT m4.*, MAX(IF(jx = jsx, tailx, NULL)) OVER (PARTITION BY in_steady) AS tail_jsx FROM m4) "
        "SELECT IF(in_steady, 'steady', 'fresh') AS lst, '{d}' AS d, symbol, sector, IF(in_steady, "
        "CASE WHEN nnx * {ncap} < 1 OR jsx IS NULL THEN 1.0 / nnx WHEN jx < jsx THEN {ncap} "
        "ELSE rawx * (1 - (jsx - 1) * {ncap}) / tail_jsx END, core_w) AS weight, scomp, sdays, {show}, "
        "core_w IS NOT NULL AS in_core, in_steady AND IFNULL(yy.was_1, FALSE) AS was_1, "
        "in_steady AND IFNULL(yy.was_7, FALSE) AS was_7, nx.n_1, nx.n_7 "
        "FROM m5 CROSS JOIN nx LEFT JOIN yy USING (symbol) ORDER BY lst DESC, weight DESC, scomp DESC, symbol"
    ).format(book=sql_book(ds, [d], "page"), d=d.isoformat(), steady=_steady_ctes(), show=", ".join(_SHOW),
             pooled=", ".join("MAX(IF(arm = 'pool', %s, NULL)) AS %s" % (c, c) for c in ("sector",) + _SHOW),
             past=past if history else _EMPTY_POOL, back=back.isoformat(),
             d1=(d - _dt.timedelta(days=1)).isoformat(), d7=(d - _dt.timedelta(days=7)).isoformat(),
             risk="%g" % CORE_RISK_CAP, per=PER_SECTOR, vmiss="%g" % VOL_MISSING, vfloor="%g" % VOL_FLOOR,
             ncap="%g" % NAME_CAP)


def _flag(v: Any) -> bool:
    return v is True or text(v).lower() == "true"


def parse_today(rows: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Typed rows of the two lists; a row with no symbol, no weight or an unknown list is dropped."""
    out = []
    for r in rows or []:
        sym, w, lst = text(r.get("symbol")), num(r.get("weight")), text(r.get("lst"))
        if not sym or w is None or lst not in ("steady", "fresh"):
            continue
        out.append({"lst": lst, "d": day(r.get("d")), "symbol": sym, "sector": text(r.get("sector")), "weight": w,
                    "scomp": num(r.get("scomp")), "sdays": num(r.get("sdays")),
                    "comp": num(r.get("comp")), "overall": num(r.get("overall_score")),
                    "momentum": num(r.get("momentum_score")), "off_high": num(r.get("from_52w_high_pct")),
                    "risk": num(r.get("risk_score")), "vol": num(r.get("volatility_30d_pct")),
                    "upside": num(r.get("analyst_upside_pct")), "rating": text(r.get("rating")),
                    "status": text(r.get("status")), "binding": text(r.get("first_binding")),
                    "in_core": _flag(r.get("in_core")), "was_1": _flag(r.get("was_1")), "was_7": _flag(r.get("was_7")),
                    "n_1": int(num(r.get("n_1")) or 0), "n_7": int(num(r.get("n_7")) or 0)})
    return out


def sql_churn(ds: str) -> str:
    """Per arm (core as booked, steady as derived): the booked days that have the day before booked too, the average
    names a day, and the average names that were not in the book the day before."""
    return (
        "WITH pl AS (SELECT {cols} FROM `{ds}.{t}` WHERE arm = 'pool'), {steady}, "
        "mb AS (SELECT 'steady' AS arm, book_date AS d, symbol FROM sd UNION ALL SELECT 'core', book_date, symbol "
        "FROM `{ds}.{t}` WHERE arm = 'core'), "
        "dy AS (SELECT DISTINCT arm, d FROM mb), "
        "ov AS (SELECT cur.arm, cur.d, COUNT(*) AS n, COUNTIF(prv.symbol IS NULL) AS fresh FROM mb cur "
        "JOIN dy ON dy.arm = cur.arm AND dy.d = DATE_SUB(cur.d, INTERVAL 1 DAY) "
        "LEFT JOIN mb prv ON prv.arm = cur.arm AND prv.symbol = cur.symbol AND prv.d = dy.d GROUP BY cur.arm, cur.d) "
        "SELECT arm, COUNT(*) AS days, AVG(n) AS names, AVG(fresh) AS fresh FROM ov GROUP BY arm ORDER BY arm"
    ).format(cols=_POOL_COLS, ds=ds, t=TABLE, steady=_steady_ctes())


def parse_churn(rows: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Typed rows, core first; an arm that is not core or steady, or with no day or no names, is dropped."""
    out = []
    for r in rows or []:
        arm, days, names, fresh = text(r.get("arm")), num(r.get("days")), num(r.get("names")), num(r.get("fresh"))
        if arm not in ("core", "steady") or not days or not names or fresh is None:
            continue
        out.append({"arm": arm, "days": int(days), "names": names, "fresh": fresh})
    return sorted(out, key=lambda r: r["arm"])


# ----------------------------------------------------------------------------- #
# The scores (a close at both ends; the later price from the frozen ledger)
# ----------------------------------------------------------------------------- #
def sql_score(ds: str) -> str:
    """Per arm, book day and gap: names with a result, the weighted average result %, and SPY % over the same
    sessions (the last session before each of the two days). The engine's investable names and all tradable names
    of the same days come from the ledger."""
    gaps = ", ".join(str(g) for g in GAPS)
    return (
        "WITH s0 AS (SELECT date, ARRAY_AGG(COALESCE(adj_close, close) ORDER BY captured_at DESC LIMIT 1)[OFFSET(0)] AS px "
        "FROM `{ds}.market_series_daily` WHERE symbol = 'SPY' AND close > 0 AND date >= DATE '{since}' GROUP BY date), "
        "L AS (SELECT cut_date, page, symbol, price, price_at, status, market, tradable_us FROM `{ds}.{ledger}` "
        "WHERE cut_date >= DATE '{first}'), "
        "bd AS (SELECT DISTINCT book_date AS d FROM `{ds}.{t}`), "
        "pl AS (SELECT {cols} FROM `{ds}.{t}` WHERE arm = 'pool'), {steady}, "
        "B AS (SELECT book_date AS d0, arm, symbol, page, price, price_at, weight FROM `{ds}.{t}` "
        "UNION ALL SELECT book_date, 'steady', symbol, page, price, price_at, weight FROM sd "
        "UNION ALL SELECT cut_date, 'champion', symbol, page, price, price_at, 1.0 FROM L "
        "WHERE market = 'US' AND tradable_us AND status = 'INVESTABLE' AND cut_date IN (SELECT d FROM bd) "
        "UNION ALL SELECT cut_date, 'all', symbol, page, price, price_at, 1.0 FROM L "
        "WHERE market = 'US' AND tradable_us AND cut_date IN (SELECT d FROM bd)), "
        "cdl AS (SELECT DISTINCT cut_date AS d FROM L), "
        "ps AS (SELECT x.d, MAX(s0.date) AS sess FROM (SELECT d FROM bd UNION DISTINCT SELECT d FROM cdl) x "
        "JOIN s0 ON s0.date < x.d GROUP BY x.d), "
        "pairs AS (SELECT b.d AS d0, c.d AS d1, DATE_DIFF(c.d, b.d, DAY) AS gap FROM bd b JOIN cdl c "
        "ON DATE_DIFF(c.d, b.d, DAY) IN ({gaps})), "
        "pm AS (SELECT pairs.*, pa.sess AS s0d, pb.sess AS s1d, 100 * (sb.px / sa.px - 1) AS mkt FROM pairs "
        "JOIN ps pa ON pa.d = pairs.d0 JOIN ps pb ON pb.d = pairs.d1 JOIN s0 sa ON sa.date = pa.sess "
        "JOIN s0 sb ON sb.date = pb.sess), "
        "J AS (SELECT B.arm, B.d0, pm.gap, B.weight AS w, 100 * (e.price / B.price - 1) AS r, pm.mkt FROM B "
        "JOIN pm ON pm.d0 = B.d0 JOIN L e ON e.cut_date = pm.d1 AND e.symbol = B.symbol AND e.page = B.page "
        "WHERE B.price > 0 AND e.price / B.price BETWEEN 1 / 3 AND 3 "
        "AND B.price_at >= TIMESTAMP(DATETIME(pm.s0d, TIME '{close}')) "
        "AND B.price_at < TIMESTAMP(DATETIME(B.d0, TIME '{open}')) "
        "AND e.price_at >= TIMESTAMP(DATETIME(pm.s1d, TIME '{close}')) "
        "AND e.price_at < TIMESTAMP(DATETIME(pm.d1, TIME '{open}'))) "
        "SELECT arm, CAST(d0 AS STRING) AS d, gap, COUNT(*) AS n, SUM(w * r) / SUM(w) AS ret, ANY_VALUE(mkt) AS mkt "
        "FROM J GROUP BY arm, d0, gap ORDER BY d0, gap, arm"
    ).format(ds=ds, t=TABLE, ledger=dl.TABLE, first=FIRST_DAY.isoformat(),
             since=(FIRST_DAY - _dt.timedelta(days=10)).isoformat(), gaps=gaps, close=CLOSE_UTC, open=OPEN_UTC,
             cols=_POOL_COLS, steady=_steady_ctes())


def parse_scores(rows: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Typed rows; an unknown arm or gap, a missing day, count, result or market move is dropped."""
    arms = {a for a, _ in ARMS}
    out = []
    for r in rows or []:
        d, n, ret, mkt = day(r.get("d")), num(r.get("n")), num(r.get("ret")), num(r.get("mkt"))
        arm, gap = text(r.get("arm")), num(r.get("gap"))
        if d is None or arm not in arms or gap is None or int(gap) not in GAPS or not n or ret is None or mkt is None:
            continue
        out.append({"arm": arm, "d": d, "gap": int(gap), "n": int(n), "ret": ret, "mkt": mkt})
    return out


def scoreboard(scores: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Per arm and gap. Over EVERY scored day of the arm: the days, the names a day, the average result over SPY and
    the worst day. Over the days the engine's investable names have a result too (vs_days): the average over them
    and the days the arm did better (1.1.0: the investable list can be empty, so its days no longer bound the arm's)."""
    by = {(s["arm"], s["d"], s["gap"]): s for s in scores}
    out = []
    for gap in GAPS:
        for arm, name in ARMS:
            rows = [by[k] for k in sorted(k for k in by if k[0] == arm and k[2] == gap)]
            pairs = [(a, by[("champion", a["d"], gap)]) for a in rows if ("champion", a["d"], gap) in by]
            xs = [a["ret"] - a["mkt"] for a in rows]
            vs = [a["ret"] - c["ret"] for a, c in pairs]
            out.append({"gap": gap, "arm": arm, "name": name, "days": len(rows),
                        "names": round(sum(a["n"] for a in rows) / len(rows)) if rows else 0,
                        "x_spy": sum(xs) / len(xs) if xs else None, "vs_days": len(pairs),
                        "x_champ": sum(vs) / len(vs) if vs else None,
                        "beat": sum(1 for v in vs if v > 0), "worst": min(xs) if xs else None})
    return out


def weekly_chain(scores: Sequence[Dict[str, Any]]) -> Tuple[List[_dt.date], Dict[str, float], int]:
    """One book a week, held a week and compounded: the first book day whose 7-day result exists for every arm of
    BOOK_ARMS, then each next such day 7 or more days after the last one taken (so no two weeks share a session: a
    Saturday book and the Monday after it start from the same close). Returns the weeks used, the cumulative % of
    each arm and of SPY, and the weeks on which no investable name had a result: those count as cash, 0 %, for the
    investable arm (1.1.0: an empty investable list no longer stops the chain)."""
    by = {(s["arm"], s["d"]): s for s in scores if s["gap"] == 7}
    weeks: List[_dt.date] = []
    for d in sorted({d for (_, d) in by}):
        if all((a, d) in by for a in BOOK_ARMS) and (not weeks or d >= weeks[-1] + _dt.timedelta(days=7)):
            weeks.append(d)
    cum = {}
    for a in [a for a, _ in ARMS] + ["spy"]:
        v = 1.0
        for d in weeks:
            if a == "spy":
                v *= 1 + by[("core", d)]["mkt"] / 100.0
            elif (a, d) in by:
                v *= 1 + by[(a, d)]["ret"] / 100.0
        cum[a] = 100.0 * (v - 1)
    return weeks, cum, sum(1 for d in weeks if ("champion", d) not in by)


# ----------------------------------------------------------------------------- #
# The page
# ----------------------------------------------------------------------------- #
def _f(v: Optional[float], nd: int = 2, sign: bool = True) -> str:
    if v is None:
        return ""
    v = round(v, nd) or 0.0
    return ("{:" + ("+" if sign else "") + ",." + str(nd) + "f}").format(v)


_LIST_HEAD = ("Symbol", "Sector", "Weight %", "Steady composite (0-100)", "Today's composite (0-100)",
              "Days eligible of the last %d" % STEADY_DAYS, "New since the day before", "Overall score",
              "Momentum score", "Under the 52-week high %", "Risk score", "Volatility 30 days %", "Analyst upside %",
              "Engine rating", "What held it on the engine's page")


def _name_line(r: Dict[str, Any]) -> List[Any]:
    new = "" if r["lst"] != "steady" else ("-" if not r["n_1"] else ("" if r["was_1"] else "new"))
    return [r["symbol"], r["sector"], _f(100 * r["weight"], 1, False),
            _f(100 * r["scomp"] if r["scomp"] is not None else None, 0, False),
            _f(100 * r["comp"] if r["comp"] is not None else None, 0, False),
            int(r["sdays"]) if r["sdays"] is not None else "", new,
            _f(r["overall"], 1, False), _f(r["momentum"], 1, False), _f(r["off_high"], 1), _f(r["risk"], 0, False),
            _f(r["vol"], 0, False), _f(r["upside"], 0), r["rating"],
            r["binding"] if r["status"] != "INVESTABLE" else "(investable)"]


def page_rows(today: Sequence[Dict[str, Any]], board: Sequence[Dict[str, Any]], weeks: Sequence[_dt.date],
              cum: Dict[str, float], stamp: str, meta: Optional[Dict[str, Any]] = None,
              churn: Sequence[Dict[str, Any]] = (), cash_weeks: int = 0) -> List[List[Any]]:
    meta = meta or {}
    pad = [""] * WIDTH

    def line(*cells: Any) -> List[Any]:
        r = list(cells)[:WIDTH]
        return r + pad[len(r):]

    out = [line("ADAPTIVE BOOK - a broad, diversified book beside the engine's investable list, frozen every day and "
                "measured against it"),
           line("Built %s Riyadh | adaptive_book %s | OBSERVE ONLY: nothing reads this book to decide; it changes no "
                "rating, gate, plan or order. Any trade is the owner's." % (stamp, __version__)),
           line("The book (BigQuery table %s) holds %d day(s), from %s to %s; this run booked %d new day(s)."
                % (TABLE, meta.get("held", 0), meta.get("first", "-"), meta.get("last", "-"), meta.get("booked", 0)))]
    out.append(line())
    steady = [r for r in today if r["lst"] == "steady"]
    fresh = [r for r in today if r["lst"] == "fresh"]
    d = today[0]["d"].isoformat() if today and today[0]["d"] else "-"
    out.append(line("1. TODAY'S STEADY BOOK - from the snapshot of %s (provisional until the day is booked): the 3 "
                    "best names of each sector by the steady composite (a name's composite summed over the booked "
                    "days of the last %d days, a day it was not eligible counting as 0), risk score %g or less, "
                    "weighted by inverse volatility" % (d, STEADY_DAYS, CORE_RISK_CAP)))
    if not steady:
        out.append(line("no snapshot read for today"))
    else:
        sectors: Dict[str, float] = {}
        for r in steady:
            sectors[r["sector"]] = sectors.get(r["sector"], 0.0) + r["weight"]
        top = max(sectors.items(), key=lambda kv: (kv[1], kv[0]))
        out.append(line("%d names in %d sectors; the largest sector %s at %s %% of the book; the largest name at %s %%."
                        % (len(steady), len(sectors), top[0], _f(100 * top[1], 1, False),
                           _f(100 * max(r["weight"] for r in steady), 1, False))))
        n1, n7 = steady[0]["n_1"], steady[0]["n_7"]
        out.append(line("%s %s" % (
            ("New since the day before: %d of %d." % (sum(1 for r in steady if not r["was_1"]), len(steady))) if n1
            else "The day before is not booked: no count of new names.",
            ("New since a week before: %d of %d." % (sum(1 for r in steady if not r["was_7"]), len(steady))) if n7
            else "The day a week before is not booked.")))
        out.append(line(*_LIST_HEAD))
        for r in steady[:SHOW_BOOK]:
            out.append(line(*_name_line(r)))
    out.append(line())
    out.append(line("FRESH TODAY - %d name(s) of today's core arm (the 3 best of each sector on today's composite "
                    "alone, risk %g or less) that are not in the steady book yet; the weight is the name's weight in "
                    "the core arm" % (len(fresh), CORE_RISK_CAP)))
    if fresh:
        out.append(line(*_LIST_HEAD))
        for r in fresh[:SHOW_BOOK]:
            out.append(line(*_name_line(r)))
    out.append(line())
    out.append(line("2. SCOREBOARD - every scored day of each arm, against SPY over the same sessions (a close at both "
                    "ends; weighted as booked); and, on the days the engine's investable names have a result too, "
                    "against them"))
    out.append(line("Days on", "Arm", "Days scored", "Names a day (with a result)", "Average over SPY, points",
                    "Worst day over SPY, points", "Days the investable names have a result",
                    "Average over the investable names, points", "Days it did better than them"))
    for r in board:
        if not r["days"]:
            continue
        champ = r["arm"] == "champion"
        out.append(line(r["gap"], r["name"], r["days"], r["names"], _f(r["x_spy"]), _f(r["worst"]),
                        "" if champ else r["vs_days"], "" if champ else _f(r["x_champ"]),
                        "" if champ or not r["vs_days"] else r["beat"]))
    if not any(r["days"] for r in board):
        out.append(line("no booked day has its later snapshot yet"))
    out.append(line())
    out.append(line("3. WEEKLY CHAIN - one book a week (7 days or more apart), held a week, compounded: %d "
                    "week(s)%s" % (len(weeks), (" from %s" % weeks[0].isoformat()) if weeks else "")))
    if weeks:
        out.append(line("Arm", "Cumulative %"))
        for a, name in ARMS:
            out.append(line(name, _f(cum.get(a))))
        out.append(line("SPY", _f(cum.get("spy"))))
        if cash_weeks:
            out.append(line("On %d of the %d week(s) no investable name had a result: that week counts as cash, 0 %%, "
                            "for the investable arm." % (cash_weeks, len(weeks))))
    out.append(line())
    out.append(line("4. HOW MUCH EACH BOOK CHANGES - over the booked days that have the day before booked too"))
    if churn:
        out.append(line("Arm", "Days compared", "Names a day", "New names a day (not in the book the day before)",
                        "Kept from the day before %"))
        for r in churn:
            out.append(line(dict(ARMS)[r["arm"]], r["days"], _f(r["names"], 0, False), _f(r["fresh"], 1, False),
                            _f(100 * (1 - r["fresh"] / r["names"]), 0, False)))
    else:
        out.append(line("no two booked days in a row yet"))
    out.append(line())
    for h in ("How to read: each day is booked once, after it has passed, from the archived snapshot - the same "
              "definitions as the decision ledger - and never replaced; a result uses the price in the snapshot 7, "
              "14 or 28 days later, a close at both ends, against SPY between the last sessions before the two days. "
              "A name with no later close is left out of that day's result, never replaced.",
              "Eligible pool: US names an account can trade, %s billion or more, a sector, within %g %% of the 52-week "
              "high, not BLOCKED, not rated STRONG SELL or AVOID, not REDUCE / SELL for a stated reason (the "
              "score-only REDUCE / SELL are admitted: on the ledger they beat the universe), not held by incomplete "
              "fundamentals, a market hold or unresolved scoring, and with an analyst consensus price. Composite: the "
              "mean percentile, within the pool, "
              "of the overall score, the momentum score and the nearness to the 52-week high."
              % ("{:,.0f}".format(POOL_CAP / 1e9), -POOL_OFF_HIGH),
              "Steady arm: derived each run from the frozen pool rows (nothing more is booked). A name's composite "
              "moves several ranks from day to day, so the core arm replaces many names daily; the steady composite "
              "moves slowly, so its book can be followed. A name that has just become strong shows under FRESH TODAY "
              "first, and enters the steady book if it stays strong.",
              "Weights: inverse 30-day volatility (a volatility under %g %% counts as %g %%; none read counts as "
              "%g %%), no name above %g %% (the largest take the cap, the rest share what is left): steadier names "
              "weigh more, so the book moves less than its names." % (VOL_FLOOR, VOL_FLOOR, VOL_MISSING,
                                                                     100 * NAME_CAP),
              "No result here pays a commission or a spread, and each scored day buys a whole new book: an arm that "
              "replaces many names a day would cost more to follow than one that replaces few (section 4).",
              "Five weeks of decisions are a short record: a case to change the engine needs months. The page decides "
              "nothing; adopting any arm is the owner's."):
        out.append(line(h))
    return out


# ----------------------------------------------------------------------------- #
# The run
# ----------------------------------------------------------------------------- #
def run_once(dry_run: bool, book=None, session=None, now: Optional[_dt.datetime] = None, query=None,
             sleep: Optional[Callable[[float], None]] = None) -> int:
    now = now or _dt.datetime.now(UTC)
    if not enabled():
        _out("TFB_ADAPTIVE_BOOK is off: nothing read, nothing written")
        return 0
    project, dataset = nb._env("TFB_BQ_PROJECT"), nb._env("TFB_BQ_DATASET", "tfb_archive")
    if not _ID_RE.match(project) or not _ID_RE.match(dataset):
        _out("ERROR: TFB_BQ_PROJECT / TFB_BQ_DATASET missing or malformed; nothing written")
        return 2
    ds, loc = "%s.%s" % (project, dataset), nb._env("TFB_BQ_LOCATION", "US")
    today = now.astimezone(UTC).date()
    run_id = nb._env("GITHUB_RUN_ID", "local")
    try:
        if query is None:
            from scripts.evidence_board import bq_query as query  # noqa: PLC0415 - one SELECT-only reader
        if session is None:
            from scripts.archive_to_bigquery import make_session  # noqa: PLC0415
            session = make_session()
        available = [d for d in (day(r.get("d")) for r in query(session, project, loc, dl.sql_days(ds))) if d]
        try:
            booked = [d for d in (day(r.get("d")) for r in query(session, project, loc, sql_booked(ds))) if d]
        except Exception as e:  # noqa: BLE001 - the first run: no book yet
            if not table_missing(e):
                raise
            booked = []
        todo = to_book(available, booked, today)
        _out("DAYS %d archived snapshot day(s), %d booked, %d to book in this run (at most %d)"
             % (len(available), len(booked), len(todo), MAX_DAYS))
        if todo and not dry_run:
            processed, earlier = append(session, project, dataset, loc, sql_book(ds, todo, run_id), todo[0],
                                        sleep=sleep or _SLEEP)
            if earlier:
                booked = [d for d in (day(r.get("d")) for r in query(session, project, loc, sql_booked(ds))) if d]
                _out("an earlier run's booking job from %s was found and is done; nothing more booked in this run"
                     % todo[0].isoformat())
                todo = []
            else:
                _out("BOOKED %d day(s), %s to %s (%.2f GB processed)" % (len(todo), todo[0].isoformat(),
                                                                         todo[-1].isoformat(), processed / 1e9))
        elif todo:
            _out("dry run: would book %d day(s), %s to %s" % (len(todo), todo[0].isoformat(), todo[-1].isoformat()))
        held = sorted(set(booked) | (set(todo) if not dry_run else set()))
        latest = max(available) if available else None
        # no booked day = no table yet (a first run with nothing to book, or a dry run): today stands alone
        now_book = parse_today(query(session, project, loc, sql_today(ds, latest, bool(held)))) if latest else []
        scores = parse_scores(query(session, project, loc, sql_score(ds))) if held else []
        churn = parse_churn(query(session, project, loc, sql_churn(ds))) if held else []
    except Exception as e:  # noqa: BLE001 - the book appends atomically; a failure leaves the previous page in place
        _out("ERROR: %s: %s; nothing written" % (type(e).__name__, text(e)[:300]))
        return 2
    board = scoreboard(scores)
    weeks, cum, cash_weeks = weekly_chain(scores)
    for r in board:
        if r["arm"] in ("core", "steady", "pool") and r["days"]:
            _out("RECORD %s days on, %s: %d day(s), %s points over SPY; on %d day(s) with investable names, %s over "
                 "them, better on %d" % (r["gap"], r["arm"], r["days"], _f(r["x_spy"]), r["vs_days"],
                                         _f(r["x_champ"]), r["beat"]))
    for r in churn:
        _out("CHANGE %s: %s new name(s) a day of %s, over %d day(s)" % (r["arm"], _f(r["fresh"], 1, False),
                                                                        _f(r["names"], 0, False), r["days"]))
    in_steady = [r for r in now_book if r["lst"] == "steady"]
    _out("TODAY steady book of %s: %d name(s) in %d sector(s); %d more in the core arm only"
         % (latest.isoformat() if latest else "-", len(in_steady), len({r["sector"] for r in in_steady}),
            len(now_book) - len(in_steady)))
    page = page_rows(now_book, board, weeks, cum, now.astimezone(RIYADH).strftime("%Y-%m-%d %H:%M"),
                     {"held": len(held), "first": held[0].isoformat() if held else "-",
                      "last": held[-1].isoformat() if held else "-", "booked": 0 if dry_run else len(todo)},
                     churn, cash_weeks)
    if dry_run:
        _out("dry run: %d line(s) computed, nothing written | %s" % (len(page), page[2][0]))
        return 0
    try:
        if book is None:
            from scripts.run_calendar_sync import _open_book  # noqa: PLC0415
            book = _open_book()
        from scripts.daily_plan import write_grid  # noqa: PLC0415
        from scripts.sheets_quota import call as _quota_call  # noqa: PLC0415
        _quota_call(lambda: write_grid(book, TAB, page, WIDTH, 80), _SLEEP, _out, "writing %s" % TAB)
    except Exception as e:  # noqa: BLE001
        _out("ERROR: %s: %s; the tab was not written" % (type(e).__name__, text(e)[:300]))
        return 2
    _out("wrote the %s tab (%d line(s))" % (TAB, len(page)))
    return 0


def main(argv: Optional[Sequence[str]] = None, **kw) -> int:
    ap = argparse.ArgumentParser(description="TFB Adaptive Book (a broad daily book beside the investable list; observe)")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(list(argv) if argv is not None else None)
    return run_once(a.dry_run, **kw)


if __name__ == "__main__":
    sys.exit(main())
