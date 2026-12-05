#!/usr/bin/env python3
"""
scripts/decision_ledger.py
================================================================================
TFB Decision Ledger - every row's decision, frozen once a day, before any result is known
--------------------------------------------------------------------------------
v1.1.1 (2026-12-05) [SESSIONS-AND-VETOES] - the label-stability part counts US sessions, not snapshot days. OBSERVE ONLY.
  WHY: outside review by ChatGPT, 5 Dec 2026 (findings 3, 4 and 5), checked on the ledger the same day:
    - a ledger day is a snapshot, weekends and holidays included: the 35 ledger days to 4 Dec are 23 US sessions, and
      a Saturday, Sunday and Monday snapshot all read Friday's session. Counted on sessions, today's label is still
      INVEST the next session 62% of the time (68% counted on ledger days) and 3 sessions later 40% (49%);
    - the same session read again changed a label 134 times (70 in, 64 out) with no new session at all; in 75 of
      them the growth score moved 8 points or more (about 20 on average) while revenue, margins and the growth field
      switched between two values - the declared provider stayed the same;
    - on 9 of the 35 ledger days the page's quotes were from about 14:50 New York, 70 minutes before the close;
    - the 2-of-3 label kept 11 name-sessions that another gate held that day (or that left the tradable list);
    - an exit with the growth score RISING 8 points was called "growth", and an exit with a missing score "on the line".
  WHAT (the page only; the ledger, its keys and the other reads do not change):
    (a) one step per US SESSION (the NYSE calendar 2026-2027, holidays and 1 p.m. closes): the session's snapshot is
        the last one taken after its close; the other ledger days of the session are replays. "The next session" is
        the next session with a snapshot; a session without one is listed. Beside each session's snapshot, where its
        quotes were taken: after the close, or during the session (and when).
    (b) THE LABEL WITHOUT A NEW SESSION: per session read more than once, how many labels changed between its
        snapshots, how many of them with the growth score moving 8 points or more, how many with another price.
    (c) the shadow label "INVEST on 2 of the last 3 sessions" keeps a name only when, that session, the name is in the
        tradable list and nothing but the Conservative gate holds it: any other gate ends it at once. The names held
        back by a gate are counted beside it.
    (d) the exit causes: only a growth score that FELL 8 points or more is "growth"; when a score or a price needed to
        read the cause is missing, the cause is "unknown", not "on the line".
  ROLLBACK: as 1.1.0, TFB_DECISION_LEDGER_STABILITY=off.
v1.1.0 (2026-12-05) [LABEL-STABILITY] - how long an INVEST label lasts, on the page every day. OBSERVE ONLY.
  WHY: owner, 4 Dec 2026 22:59 Riyadh (in Arabic): a stock is bought while it reads INVEST and, the same day or the
       next, it shows a loss and reads WATCH or DO NOT INVEST - why, how do we avoid it, and is it solved? Read on
       the ledger that night (tradable US names of the Global_Markets page, 34 days): 29% of investable names lose
       the label the next day and half within 3 days; 6 of the 11 names bought as INVEST since 2 Nov lost it within 3
       days. Replayed, a label decided over several days ("INVEST on 2 of the last 3 days") kept 81% the next day
       against 68% for today's label, with about as many names a day. The build order agreed that night starts here:
       a daily figure of label stability, and the 2-of-3 label beside today's, in observe mode, before any change.
  WHAT, on the Decision_Ledger page (one more read of the ledger, after the freeze; nothing else changes):
    (a) LABEL STABILITY, per ledger day, the last SHOW_DAYS days: the INVEST names; how many still read INVEST the
        next ledger day and 3 ledger days later; the same two counts for a SHADOW label, "INVEST on 2 of the last 3
        days"; the names new to INVEST that day; and when the day's snapshot was taken (Riyadh) against the US
        session - this repository's schedules start hours late, so a ledger day is not always the same point of the
        US trading day. Totals over the days, pooled.
    (b) WHY NAMES LEFT INVEST, the last EXIT_DAYS ledger days, each name with its cause, read in this order:
        a Conservative-gate exit where the price fell and the momentum score was cut by 5 points or more; one where
        the momentum score was cut as much while the price held or rose (the page's RSI is a plain 14-bar average:
        old up-days leaving the window cut it - on the whole ledger 28 of 312 exits, the momentum score 12 points
        lower on average); one where the growth score moved 8 points or more; any other Conservative-gate exit ("on
        the line": 61 of 312, the overall score 0.8 points lower on average); anything else (another gate, or the
        name left the tradable list). With the scores before and after, and whether it came back to INVEST. The
        replay of 4 Dec had the second kind inside "on the line" (84) and "growth" (74).
    (c) TODAY'S INVESTABLE NAMES, and the names the shadow label would keep: on how many of the last 3 and of the
        last 5 ledger days each read INVEST, its overall score against the line at 70, and whether its growth score
        jumped 20 points or more between two of the last 5 ledger days (the fundamentals switched provider).
  The log gives counts only. A failed read of this part fails the run as any other read does: the previous page stays.
  OBSERVE ONLY: the shadow label decides nothing; no rating, gate, plan or order reads the page.
  ROLLBACK: repository variable TFB_DECISION_LEDGER_STABILITY=off (the page as in 1.0.0, one read less).
v1.0.0 (2026-12-04)
  WHY: owner, 4 Dec 2026 00:19 Riyadh (in Arabic): take ChatGPT's advice on every script that contributes to the
       investable / watch / do-not-invest decision and discuss until the best way is found - the decisions have been
       of low quality, ignore facts that affect the whole system and miss the most profitable companies. The outside
       review (two rounds, docs/reviews/) agreed with Claude on a build order whose first step is a PRE-GATE DECISION
       LEDGER: one record per name and day, frozen at the cut, of what the engine decided and why - "it starts the
       evidence clock for rejected and accepted names on the same day, and lets us count score-only exclusions and
       3M/12M disagreements immediately, before waiting for returns to mature" (round 2, question 8). Read that night
       on the archive (1 Nov 2026, the US names an account can trade): 607 names were REDUCE only because their
       overall score sat between 50 and the live HOLD floor of 55 (the canonical fallback, no risk rule); 480 names the
       recommendation ladder rated ACCUMULATE (a positive three-month forecast, score 58-68) were shown as HOLD and
       held at the watch list by the conservative gate (score 68 or more); and no record kept any of this per day.
  WHAT, each run (after the universe is archived, and on dispatch):
    1. The days: the snapshot days of the universe archive from FIRST_DAY, and the days the ledger already holds.
    2. FREEZE each day not yet in the ledger, oldest first, at most MAX_DAYS a run, never the current UTC day (the
       archive may still replace it): ONE query job appends the rows of those days to the ledger table
       (partitioned by cut_date, clustered by page, market, symbol). The ledger is APPEND-ONLY: a day is written
       once and never replaced; a retry of a day already there writes nothing. One record per day, page and symbol
       (Global_Markets and Market_Leaders), keyed `decision_key` = day|page|symbol|ledger version, holding what was
       known at the cut:
         - the cut: cut_date, captured_at, cut_before_us_open (the capture was before 08:00 UTC of its day);
         - the listing: page, market (US, SA, or the symbol's suffix), symbol, asset class, sector, industry,
           currency, price and its refresh time, market value, dollar volume, tradable_us (the floor of the
           Selection Audit: price 5 or more, value 300 million or more, a million dollars a day or more);
         - the rating: the final rating, its detail, its source, the scorer's version, and RATING_RULE: which rule
           of core/scoring.py::compute_recommendation fired, read from the reason the engine wrote (the reason keeps
           the ladder's words even when a later stage changed the rating), with LADDER_RATING (the rating that rule
           gives) and rating_changed (the final rating differs from it); no_new_capital (the 'pre-gate view' tag);
         - the gate: investability status, final action, block reason, and FIRST_BINDING (the reason's lead words:
           the first gate that held the name, or '(investable)');
         - the inputs: overall, value, quality, momentum, growth, opportunity, sector-adjusted and conviction scores,
           risk score and bucket, data quality, reliability, forecast confidence, the 1, 3 and 12-month forecasts and
           their source, the distance from the 52-week high, the 30-day volatility;
         - the flags the trials need: score_only_reduce / score_only_sell (the mid-score fallbacks),
           accumulate_held_back (rated ACCUMULATE by the ladder, shown as something else), horizon_disagree (the
           3-month and 12-month forecasts differ in sign), forecast_1m_missing, eligible_pool_us (2 billion or more,
           not STRONG SELL / AVOID, within 30 % of the high, with a sector), and the FROZEN RANKS among the tradable
           US names of the day: sector_rank_us (by overall score within the sector) and score_fifth_us (5 = best).
    3. The page, Decision_Ledger: day by day, the counts the trials need (US tradable names and the Saudi names),
       and for the latest day what held the names first (first_binding).
  NOT HERE (later steps of the agreed order): the outcomes (joined later, in their own table, keyed to
       decision_key - a join never overwrites a decision); every gate's own verdict (only the first binding one is
       on the archive; recording each needs the engine); fills, costs and cash.
  COST: the freeze reads each new snapshot day once (about 15 MB a day for both pages: about 0.5 GB for the first
       backfill from 31 Oct 2026, then 15 MB a day); the page reads the ledger's last 40 days (small).
  OBSERVE ONLY: nothing reads the ledger or the page to decide; no rating, gate, plan or order changes.
  LOGS: the repository's run logs are public, so the job prints counts and dates only - never a symbol.
  ROLLBACK: repository Variable TFB_DECISION_LEDGER=off (nothing read, nothing written). The table is research data;
       the live system never reads BigQuery.

ENV
    DEFAULT_SPREADSHEET_ID, GOOGLE_SHEETS_CREDENTIALS, TFB_BQ_PROJECT, TFB_BQ_DATASET (tfb_archive),
    TFB_BQ_LOCATION (US), TFB_DECISION_LEDGER (on | off), TFB_DECISION_LEDGER_STABILITY (on | off, 1.1.0),
    GITHUB_RUN_ID (recorded on each frozen row).
Exit: 0 written (or computed in a dry run, or nothing new, or switched off), 2 a read, the freeze or the write failed.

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

from scripts import news_board as nb

__version__ = "1.1.1"
LEDGER_VERSION = "1.0.0"                          # part of every decision_key: a new layout is a new key (1.1.0 and
                                                   # 1.1.1 add to the page only: the ledger's layout and keys are unchanged)
_SLEEP = time.sleep

UTC = _dt.timezone.utc
RIYADH = _dt.timezone(_dt.timedelta(hours=3))
BQ_API = "https://bigquery.googleapis.com/bigquery/v2"
TABLE = "decision_ledger"
TAB = "Decision_Ledger"
WIDTH = 9
PAGES = ("Global_Markets", "Market_Leaders")      # the US universe, and the Saudi / regional leaders
DAY_TABLE = "global_markets"                       # the page table whose snapshot days define a day
FIRST_DAY = _dt.date(2026, 10, 31)                 # the first full universe snapshot in the archive
MAX_DAYS = 40                                      # days frozen in one run (the first backfill fits in one)
MAX_ATTEMPTS = 20                                  # failed freeze jobs of the same oldest day before the run stops
SHOW_DAYS = 20                                     # days on the page
CUT_UTC_MINUTE = 8 * 60                            # a capture before 08:00 UTC precedes the US pre-market
MIN_PRICE, MIN_CAP, MIN_DOLLAR_VOLUME = 5.0, 3e8, 1e6
POOL_CAP, POOL_OFF_HIGH = 2e9, -30.0
# the reason words of each rule of core/scoring.py::compute_recommendation, in the order they are tested, the rule's
# name, and the rating the rule gives (the ladder's own rating, before any later stage)
RULES: Tuple[Tuple[str, str, str], ...] = (
    (r"Overall score critically low", "avoid_low_score", "AVOID"),
    (r"Bearish fundamentals AND bearish technicals", "avoid_consensus", "AVOID"),
    (r"Extreme risk and weak support", "strong_sell_risk", "STRONG_SELL"),
    (r"Very high risk overrides", "sell_risk", "SELL"),
    (r"High risk combined with negative expected return", "reduce_risk_negative", "REDUCE"),
    (r"High risk overrides otherwise acceptable", "reduce_risk", "REDUCE"),
    (r"Low confidence", "hold_low_confidence", "HOLD"),
    (r"Short-term setup is positive", "buy_short", "BUY"),
    (r"Short-term technical setup has broken down", "sell_short", "SELL"),
    (r"High \S+ expected return with strong confidence", "strong_buy", "STRONG_BUY"),
    (r"Positive \S+ expected return with acceptable confidence", "buy", "BUY"),
    (r"Scale in / accumulate", "accumulate", "ACCUMULATE"),
    (r"Strong profile, but expected return", "hold_strong", "HOLD"),
    (r"Score is acceptable but risk, confidence, or ROI", "hold_floor", "HOLD"),
    (r"Score is below preferred quality threshold", "reduce_score_only", "REDUCE"),
    (r"Weak score profile does not support", "sell_score_only", "SELL"),
    (r"Insufficient data to score", "hold_no_score", "HOLD"),
    (r"current price unavailable", "not_actionable", "HOLD"),
)
# 1.1.0 [LABEL-STABILITY]: the tradable US names of this page; a step is one ledger day
STAB_PAGE = "Global_Markets"
EXIT_DAYS = 7                                      # ledger days whose exits are listed one by one
LINE = 70.0                                        # the Conservative gate's overall-score line (68 until 9 Nov 2026)
SHADOW_OF, SHADOW_NEED = 3, 2                      # the shadow label: INVEST on 2 of the last 3 ledger days
AHEAD = 3                                          # "3 ledger days later"
MOMENTUM_CUT, GROWTH_MOVE = 5.0, 8.0               # the exit causes (the replay of 4 Dec 2026)
GROWTH_JUMP, JUMP_DAYS = 20.0, 5                   # a growth-score jump of 20 points between two of the last 5 days
CONSERVATIVE = "Conservative gate"                 # the first binding reason of the score line
CAUSES = (
    ("momentum", "The price fell and the momentum score was cut by %g points or more" % MOMENTUM_CUT),
    ("momentum_held", "The momentum score was cut by %g points or more while the price held or rose" % MOMENTUM_CUT),
    ("growth", "The growth score fell %g points or more" % GROWTH_MOVE),                       # 1.1.1: fell, not moved
    ("line", "On the line: the Conservative gate held it, with none of the above"),
    ("unknown", "Unknown: a score or the price needed to read the cause is missing"),          # 1.1.1
    ("other", "Other: another gate held it, or it left the tradable list"),
)
# 1.1.1 [SESSIONS-AND-VETOES]: the NYSE sessions - its holidays and the days it closes at 1 p.m., 2026 and 2027
# (nyse.com, Holidays & Trading Hours, read 5 Dec 2026). After 2027 a weekday counts as a full session.
US_HOLIDAYS = frozenset(_dt.date.fromisoformat(x) for x in (
    "2026-01-01", "2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25", "2026-06-19", "2026-07-03", "2026-09-07",
    "2026-11-26", "2026-12-25", "2027-01-01", "2027-01-18", "2027-02-15", "2027-03-26", "2027-05-31", "2027-06-18",
    "2027-07-05", "2027-09-06", "2027-11-25", "2027-12-24"))
US_EARLY = frozenset(_dt.date.fromisoformat(x) for x in ("2026-11-27", "2026-12-24", "2027-11-26"))
READ_DAYS = 40                                     # calendar days of the ledger read: 20 sessions shown, and theirs
SOFT = ("(investable)", CONSERVATIVE)              # the only first-binding reasons the shadow label may look past
_ID_RE = re.compile(r"^[A-Za-z0-9_\-]+$")

text, num = nb.text, nb.num


def _out(msg: str) -> None:
    print("[decision_ledger %s] %s" % (__version__, msg), flush=True)


def enabled() -> bool:
    return (os.environ.get("TFB_DECISION_LEDGER") or "on").strip().lower() not in ("off", "0", "false", "no")


def stability_on() -> bool:
    """1.1.0: the label-stability part of the page (TFB_DECISION_LEDGER_STABILITY, default on)."""
    return (os.environ.get("TFB_DECISION_LEDGER_STABILITY") or "on").strip().lower() not in ("off", "0", "false", "no")


def day(v: Any) -> Optional[_dt.date]:
    try:
        return _dt.date.fromisoformat(text(v)[:10])
    except ValueError:
        return None


# ----------------------------------------------------------------------------- #
# The days
# ----------------------------------------------------------------------------- #
def sql_days(ds: str) -> str:
    """The snapshot days of the universe archive (two small columns of the page's own table)."""
    return ("SELECT DISTINCT CAST(snapshot_date AS STRING) AS d FROM `{ds}.{t}` "
            "WHERE snapshot_date >= DATE '{first}' AND row_num > 1 ORDER BY d").format(
                ds=ds, t=DAY_TABLE, first=FIRST_DAY.isoformat())


def sql_frozen(ds: str) -> str:
    """The days the ledger already holds (its partition column only)."""
    return ("SELECT DISTINCT CAST(cut_date AS STRING) AS d FROM `{ds}.{t}` WHERE cut_date >= DATE '{first}' "
            "ORDER BY d").format(ds=ds, t=TABLE, first=FIRST_DAY.isoformat())


def table_missing(err: Exception) -> bool:
    """The first run: the ledger does not exist yet (BigQuery answers 'Not found: Table ...')."""
    msg = text(err)
    return "Not found" in msg and TABLE in msg


def to_freeze(available: Sequence[_dt.date], frozen: Sequence[_dt.date], today: _dt.date) -> List[_dt.date]:
    """The days to freeze in this run: archived, not yet in the ledger, before today (UTC), oldest first, MAX_DAYS."""
    have = set(frozen)
    return sorted(d for d in set(available) if d not in have and d < today)[:MAX_DAYS]


# ----------------------------------------------------------------------------- #
# The freeze (one query job, appended)
# ----------------------------------------------------------------------------- #
def _rule_case() -> str:
    return "CASE " + " ".join("WHEN REGEXP_CONTAINS(why, r'%s') THEN '%s'" % (pat, name) for pat, name, _ in RULES) + \
        " ELSE 'other' END"


def _ladder_case() -> str:
    groups: Dict[str, List[str]] = {}
    for _, name, rating in RULES:
        groups.setdefault(rating, []).append(name)
    return "CASE " + " ".join("WHEN rating_rule IN (%s) THEN '%s'" % (", ".join("'%s'" % n for n in names), rating)
                              for rating, names in groups.items()) + " END"


def sql_freeze(ds: str, days: Sequence[_dt.date], run_id: str) -> str:
    """The rows of `days`: one per day, page and symbol (the latest capture of the day), as known at the cut."""
    dl = ", ".join("DATE '%s'" % d.isoformat() for d in sorted(days))
    pages = ", ".join("'%s'" % p for p in PAGES)
    run = re.sub(r"[^0-9A-Za-z_-]", "", run_id or "") or "local"
    return (
        "WITH u AS (SELECT * FROM `{ds}.v_universe` WHERE snapshot_date IN ({days}) AND source_page IN ({pages}) "
        "QUALIFY ROW_NUMBER() OVER (PARTITION BY snapshot_date, source_page, symbol ORDER BY captured_at DESC) = 1), "
        "r AS (SELECT u.*, IFNULL(recommendation_reason, '') AS why, "
        "ENDS_WITH(symbol, '.US') AND current_price >= {price} AND market_cap >= {cap} "
        "AND avg_volume_30d * current_price >= {dv} AS tradable_us FROM u), "
        "k AS (SELECT r.*, {rule} AS rating_rule FROM r), "
        "k2 AS (SELECT k.*, {ladder} AS ladder_rating, IFNULL(tradable_us, FALSE) AS trd, "
        "IFNULL(tradable_us AND market_cap >= {pool_cap} AND IFNULL(recommendation, '') NOT IN ('STRONG_SELL', 'AVOID') "
        "AND from_52w_high_pct >= {pool_off} AND IFNULL(sector, '') != '', FALSE) AS eligible_pool_us FROM k) "
        "SELECT snapshot_date AS cut_date, captured_at, "
        "DATE(captured_at) = snapshot_date AND EXTRACT(HOUR FROM captured_at) * 60 + EXTRACT(MINUTE FROM captured_at) "
        "< {cut} AS cut_before_us_open, "
        "source_page AS page, CASE WHEN ENDS_WITH(symbol, '.US') THEN 'US' WHEN ENDS_WITH(symbol, '.SR') THEN 'SA' "
        "ELSE IFNULL(REGEXP_EXTRACT(symbol, r'\\.([A-Z0-9]+)$'), 'OTHER') END AS market, symbol, "
        "CONCAT(CAST(snapshot_date AS STRING), '|', source_page, '|', symbol, '|{lv}') AS decision_key, "
        "asset_class, sector, industry, currency, current_price AS price, last_updated_at AS price_at, market_cap, "
        "avg_volume_30d * current_price AS dollar_volume, trd AS tradable_us, "
        "recommendation AS rating, recommendation_detail AS rating_detail, recommendation_source AS rating_source, "
        "scoring_reco_source AS scorer, rating_rule, ladder_rating, "
        "IFNULL(ladder_rating != recommendation, FALSE) AS rating_changed, "
        "REGEXP_CONTAINS(why, r'no new capital now') AS no_new_capital, "
        "investability_status AS status, final_action AS action, block_reason, "
        "IF(investability_status = 'INVESTABLE', '(investable)', TRIM(SPLIT(REGEXP_REPLACE(IFNULL(NULLIF(block_reason, "
        "''), '(none)'), r'\\s*\\(.*$', ''), ':')[OFFSET(0)])) AS first_binding, "
        "overall_score, value_score, quality_score, momentum_score, growth_score, opportunity_score, sector_adj_score, "
        "conviction_score, risk_score, risk_bucket, data_quality, reliability, forecast_confidence_pts, "
        "expected_roi_1m_pct, expected_roi_3m_pct, expected_roi_12m_pct, forecast_source, from_52w_high_pct, "
        "volatility_30d_pct, "
        "rating_rule = 'reduce_score_only' AS score_only_reduce, rating_rule = 'sell_score_only' AS score_only_sell, "
        "rating_rule = 'accumulate' AND IFNULL(recommendation, '') != 'ACCUMULATE' AS accumulate_held_back, "
        "IFNULL(SIGN(expected_roi_3m_pct) != SIGN(expected_roi_12m_pct), FALSE) AS horizon_disagree, "
        "expected_roi_1m_pct IS NULL AS forecast_1m_missing, eligible_pool_us, "
        "IF(trd, ROW_NUMBER() OVER (PARTITION BY snapshot_date, source_page, trd, IFNULL(sector, '') "
        "ORDER BY overall_score DESC, symbol), NULL) AS sector_rank_us, "
        "IF(trd AND overall_score IS NOT NULL, NTILE(5) OVER (PARTITION BY snapshot_date, source_page, trd, "
        "overall_score IS NULL ORDER BY overall_score), NULL) AS score_fifth_us, "
        "'{lv}' AS ledger_version, CURRENT_TIMESTAMP() AS frozen_at, '{run}' AS source_run "
        "FROM k2"
    ).format(ds=ds, days=dl, pages=pages, price="%g" % MIN_PRICE, cap="%d" % MIN_CAP, dv="%d" % MIN_DOLLAR_VOLUME,
             rule=_rule_case(), ladder=_ladder_case(), pool_cap="%d" % POOL_CAP, pool_off="%g" % POOL_OFF_HIGH,
             cut=CUT_UTC_MINUTE, lv=LEDGER_VERSION, run=run)


def job_id(first: _dt.date, attempt: int) -> str:
    """The freeze job's name: fixed by the ledger layout, the oldest day to freeze and the attempt. A run that finds
    the name taken is looking at an earlier run's job for the same days: it waits for that job, never adds a second
    one (a second WRITE_APPEND would duplicate every row)."""
    return "tfb_ledger_%s_%s_%d" % (LEDGER_VERSION.replace(".", "-"), first.isoformat(), attempt)


def _job_url(project: str, jid: str, location: str) -> str:
    return "%s/projects/%s/jobs/%s?location=%s" % (BQ_API, project, jid, location)


def _wait(session: Any, project: str, jid: str, location: str, job: Dict[str, Any], poll_s: float, timeout_s: float,
          sleep: Callable[[float], None], clock: Callable[[], float]) -> Dict[str, Any]:
    deadline = clock() + timeout_s
    while ((job.get("status") or {}).get("state")) != "DONE":
        if clock() > deadline:
            raise RuntimeError("the freeze job was not done after %d s; the next run waits for it, and adds no "
                               "second one" % int(timeout_s))
        sleep(poll_s)
        r = session.get(_job_url(project, jid, location), timeout=60)
        if r.status_code != 200:
            raise RuntimeError("the freeze job could not be read (HTTP %s)" % r.status_code)
        job = r.json() or {}
    return job


def freeze(session: Any, project: str, dataset: str, location: str, sql: str, first: _dt.date,
           poll_s: float = 2.0, timeout_s: float = 600.0, sleep: Callable[[float], None] = time.sleep,
           clock: Callable[[], float] = time.monotonic) -> Tuple[int, bool]:
    """One query job APPENDING to the ledger (created on the first run, partitioned by cut_date). A query job is
    atomic: all the rows of the run, or none. Returns (the bytes processed, whether the job was an earlier run's).
    The job's name is fixed (job_id): an earlier run's job of the same name, still running or done, is waited for
    and adopted; one that failed wrote nothing, and the next attempt's name is tried."""
    for attempt in range(MAX_ATTEMPTS):
        jid = job_id(first, attempt)
        body = {
            "jobReference": {"projectId": project, "jobId": jid, "location": location},
            "configuration": {"query": {
                "query": sql, "useLegacySql": False,
                "destinationTable": {"projectId": project, "datasetId": dataset, "tableId": TABLE},
                "writeDisposition": "WRITE_APPEND", "createDisposition": "CREATE_IF_NEEDED",
                "timePartitioning": {"type": "DAY", "field": "cut_date"},
                "clustering": {"fields": ["page", "market", "symbol"]},
            }, "labels": {"tfb": "decision_ledger"}},
        }
        resp = session.post("%s/projects/%s/jobs" % (BQ_API, project), json=body, timeout=60)
        earlier = resp.status_code == 409                # the name is taken: an earlier run's job
        if earlier:
            resp = session.get(_job_url(project, jid, location), timeout=60)
            if resp.status_code != 200:
                raise RuntimeError("an earlier freeze job could not be read (HTTP %s)" % resp.status_code)
        elif resp.status_code not in (200, 201):
            raise RuntimeError("the freeze job was refused (HTTP %s)" % resp.status_code)
        job = _wait(session, project, jid, location, resp.json() or {}, poll_s, timeout_s, sleep, clock)
        err = (job.get("status") or {}).get("errorResult")
        if err and earlier:
            continue                                     # it failed and wrote nothing: the next name
        if err:
            raise RuntimeError("the freeze failed: %s" % text(err.get("message", "failed"))[:300])
        return int(float(((job.get("statistics") or {}).get("query") or {}).get("totalBytesProcessed") or 0)), earlier
    raise RuntimeError("the freeze jobs of %s failed %d times; nothing written" % (first.isoformat(), MAX_ATTEMPTS))


# ----------------------------------------------------------------------------- #
# The page
# ----------------------------------------------------------------------------- #
def sql_summary(ds: str, since: _dt.date) -> str:
    """Per day and market (the tradable US names; the Saudi names): the counts the trials need; and for the latest
    day, what held the names first."""
    scope = "((market = 'US' AND tradable_us) OR market = 'SA')"
    return (
        "WITH l AS (SELECT * FROM `{ds}.{t}` WHERE cut_date >= DATE '{since}' AND {scope}), "
        "last AS (SELECT MAX(cut_date) AS d FROM l) "
        "SELECT 'day' AS kind, CAST(cut_date AS STRING) AS d, market, '' AS grp, COUNT(*) AS names, "
        "COUNTIF(status = 'INVESTABLE') AS investable, COUNTIF(score_only_reduce) AS score_only_reduce, "
        "COUNTIF(accumulate_held_back) AS accumulate_held_back, COUNTIF(horizon_disagree) AS horizon_disagree, "
        "COUNTIF(forecast_1m_missing) AS forecast_1m_missing, COUNTIF(eligible_pool_us) AS eligible_pool "
        "FROM l GROUP BY cut_date, market "
        "UNION ALL SELECT 'bind', CAST(cut_date AS STRING), market, IFNULL(first_binding, '(none)'), COUNT(*), "
        "COUNTIF(status = 'INVESTABLE'), COUNTIF(score_only_reduce), COUNTIF(accumulate_held_back), "
        "COUNTIF(horizon_disagree), COUNTIF(forecast_1m_missing), COUNTIF(eligible_pool_us) "
        "FROM l WHERE cut_date = (SELECT d FROM last) GROUP BY cut_date, market, first_binding "
        "ORDER BY kind DESC, d DESC, market DESC, names DESC"
    ).format(ds=ds, t=TABLE, since=since.isoformat(), scope=scope)


COUNTS = ("names", "investable", "score_only_reduce", "accumulate_held_back", "horizon_disagree",
          "forecast_1m_missing", "eligible_pool")


def parse_summary(rows: Sequence[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """(the day rows, the latest day's first-binding rows), typed; a row without a day or a market is dropped."""
    days, binds = [], []
    for r in rows or []:
        d, m = day(r.get("d")), text(r.get("market"))
        if d is None or not m:
            continue
        x = {"d": d, "market": m, "grp": text(r.get("grp"))}
        x.update({k: int(num(r.get(k)) or 0) for k in COUNTS})
        (binds if text(r.get("kind")) == "bind" else days).append(x)
    return days, binds


def _pct(part: int, whole: int) -> str:
    return "%.0f" % (100.0 * part / whole) if whole else ""


# ----------------------------------------------------------------------------- #
# 1.1.0 [LABEL-STABILITY]: how long an INVEST label lasts (observe only)
# ----------------------------------------------------------------------------- #
_FIELDS = ("action", "overall", "momentum", "growth", "price", "fb")


def sql_stability(ds: str, since: _dt.date) -> str:
    """The ledger days from `since` with the time each day's snapshot was taken; and, one row per name, every day of
    each tradable US name of the page that read INVEST on at least one of those days, packed into one text (a name
    a row keeps the read far under the reader's 5,000 rows): day|action|overall|momentum|growth|price|first binding,
    the days joined by ';'. 1.1.1: each day also carries the median refresh time of its tradable US quotes."""
    return (
        "WITH l AS (SELECT cut_date, symbol, sector, action, overall_score, momentum_score, growth_score, price, "
        "first_binding FROM `{ds}.{t}` WHERE cut_date >= DATE '{since}' AND page = '{page}' AND market = 'US' "
        "AND tradable_us), "
        "s AS (SELECT DISTINCT symbol FROM l WHERE action = 'INVEST') "
        "SELECT 'day' AS kind, CAST(cut_date AS STRING) AS d, "
        "FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', MIN(captured_at)) AS cap, '' AS symbol, '' AS sector, '' AS days, "
        "IFNULL(FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', APPROX_QUANTILES(IF(market = 'US' AND tradable_us, price_at, "
        "NULL), 2)[OFFSET(1)]), '') AS quote "
        "FROM `{ds}.{t}` WHERE cut_date >= DATE '{since}' AND page = '{page}' GROUP BY cut_date "
        "UNION ALL SELECT 'name', '', '', symbol, "
        "ARRAY_AGG(IFNULL(sector, '') ORDER BY cut_date DESC LIMIT 1)[OFFSET(0)], "
        "STRING_AGG(CONCAT(CAST(cut_date AS STRING), '|', IFNULL(action, ''), '|', "
        "IFNULL(CAST(overall_score AS STRING), ''), '|', IFNULL(CAST(momentum_score AS STRING), ''), '|', "
        "IFNULL(CAST(growth_score AS STRING), ''), '|', IFNULL(CAST(price AS STRING), ''), '|', "
        "REPLACE(REPLACE(IFNULL(first_binding, ''), '|', '/'), ';', ',')), ';' ORDER BY cut_date), '' "
        "FROM l JOIN s USING (symbol) GROUP BY symbol "
        "ORDER BY kind, d, symbol"
    ).format(ds=ds, t=TABLE, since=since.isoformat(), page=STAB_PAGE)


def unpack(packed: Any) -> Dict[_dt.date, Dict[str, Any]]:
    """One name's days, from the packed text of sql_stability; a day that cannot be read is dropped."""
    out: Dict[_dt.date, Dict[str, Any]] = {}
    for part in text(packed).split(";"):
        bits = part.split("|")
        d = day(bits[0]) if bits else None
        if d is None or len(bits) < len(_FIELDS) + 1:
            continue
        row = {"action": text(bits[1]).strip().upper(), "fb": text(bits[6]).strip()}
        for k, v in zip(("overall", "momentum", "growth", "price"), bits[2:6]):
            row[k] = num(v)
        out[d] = row
    return out


def _stamp(v: Any) -> Optional[_dt.datetime]:
    try:
        t = _dt.datetime.fromisoformat(text(v).replace("Z", "+00:00"))
    except ValueError:
        return None
    return t if t.tzinfo else t.replace(tzinfo=UTC)


def parse_stability(rows: Sequence[Dict[str, Any]], quotes: Optional[Dict[_dt.date, Optional[_dt.datetime]]] = None
                    ) -> Tuple[List[Tuple[_dt.date, Optional[_dt.datetime]]], Dict[str, Dict[str, Any]]]:
    """(the ledger days, oldest first, each with the time its snapshot was taken; the names: symbol -> sector and
    days). Only the days listed as days count: a name's day outside them is dropped. 1.1.1: `quotes`, when given, is
    filled with each day's median quote refresh time."""
    days: Dict[_dt.date, Optional[_dt.datetime]] = {}
    names: Dict[str, Dict[str, Any]] = {}
    for r in rows or []:
        kind = text(r.get("kind"))
        if kind == "day":
            d = day(r.get("d"))
            if d is not None:
                days[d] = _stamp(r.get("cap"))
                if quotes is not None:
                    quotes[d] = _stamp(r.get("quote"))
        elif kind == "name" and text(r.get("symbol")):
            names[text(r.get("symbol"))] = {"sector": text(r.get("sector")), "rows": unpack(r.get("days"))}
    for rec in names.values():
        rec["rows"] = {d: v for d, v in rec["rows"].items() if d in days}
    return sorted(days.items()), names


def _invest(names: Dict[str, Dict[str, Any]], d: _dt.date) -> set:
    return {sym for sym, rec in names.items() if (rec["rows"].get(d) or {}).get("action") == "INVEST"}


def _counted(inv: Sequence[set], i: int) -> Optional[set]:
    """The names INVEST on SHADOW_NEED of the SHADOW_OF steps up to step i; None without those steps."""
    if i < SHADOW_OF - 1:
        return None
    seen: Dict[str, int] = {}
    for got in inv[i - SHADOW_OF + 1:i + 1]:
        for sym in got:
            seen[sym] = seen.get(sym, 0) + 1
    return {sym for sym, n in seen.items() if n >= SHADOW_NEED}


def _free(names: Dict[str, Dict[str, Any]], d: _dt.date) -> set:
    """1.1.1: the names in the tradable list on step d that nothing but the Conservative gate holds (or none)."""
    return {sym for sym, rec in names.items()
            if (rec["rows"].get(d) or {}).get("action") == "INVEST" or (rec["rows"].get(d) or {}).get("fb") in SOFT}


def _shadow(inv: Sequence[set], i: int, free: Optional[set] = None) -> Optional[set]:
    """The names INVEST on SHADOW_NEED of the SHADOW_OF steps up to step i; None without those steps. 1.1.1: given
    `free` (the step's names that only the Conservative gate holds, or none), only those: another gate - or leaving
    the tradable list - ends the shadow label at once."""
    got = _counted(inv, i)
    return got if got is None or free is None else got & free


def _kept(group: Optional[set], later: Optional[set]) -> Optional[Tuple[int, int]]:
    """(kept, of) - how many of a day's group are in the later day's; None when that later day is not in yet."""
    if group is None or later is None:
        return None
    return len(group & later), len(group)


def stability(days: Sequence[Tuple[_dt.date, Optional[_dt.datetime]]], names: Dict[str, Dict[str, Any]],
              show: int = SHOW_DAYS) -> List[Dict[str, Any]]:
    """Per step (1.1.1: a US session; 1.1.0: a ledger day), the last `show` steps, newest first: the INVEST names, how
    many still read INVEST the next step and AHEAD steps later, the names new to INVEST, and the same two counts for
    the shadow label. 1.1.1: the shadow label keeps only names no other gate holds that step ("vetoed": the names
    the 2-of-3 count alone would have kept)."""
    ds = [d for d, _ in days]
    inv = [_invest(names, d) for d in ds]
    free = [_free(names, d) for d in ds]
    sh = [_shadow(inv, i, free[i]) for i in range(len(ds))]
    out = []
    for i in range(max(0, len(ds) - show), len(ds)):
        nxt = i + 1 if i + 1 < len(ds) else None
        far = i + AHEAD if i + AHEAD < len(ds) else None
        counted = _counted(inv, i)
        out.append({
            "d": ds[i], "cap": days[i][1], "invest": len(inv[i]),
            "new": len(inv[i] - inv[i - 1]) if i > 0 else None,
            "next": _kept(inv[i], inv[nxt] if nxt is not None else None),
            "ahead": _kept(inv[i], inv[far] if far is not None else None),
            "shadow": None if sh[i] is None else len(sh[i]),
            "vetoed": None if counted is None else len(counted - free[i]),
            "shadow_next": _kept(sh[i], sh[nxt] if nxt is not None else None),
            "shadow_ahead": _kept(sh[i], sh[far] if far is not None else None),
        })
    return out[::-1]


def pooled(stats: Sequence[Dict[str, Any]], key: str) -> Tuple[int, int]:
    """(kept, of) over the days whose later day is in."""
    got = [r[key] for r in stats if r.get(key) is not None]
    return sum(k for k, _ in got), sum(n for _, n in got)


def exit_cause(before: Dict[str, Any], after: Optional[Dict[str, Any]]) -> str:
    """Why a name that read INVEST did not the next step, read in the order of CAUSES. 1.1.1: a growth score that
    ROSE cannot have held a name back, so only a fall counts; when a figure needed to read a cause is missing and no
    cause was found, the answer is "unknown", not "on the line"."""
    if after is None or text(after.get("fb")) != CONSERVATIVE:
        return "other"
    p0, p1, m0, m1 = before.get("price"), after.get("price"), before.get("momentum"), after.get("momentum")
    if None not in (p0, p1, m0, m1) and m1 <= m0 - MOMENTUM_CUT:
        return "momentum" if p1 < p0 else "momentum_held"   # held or rose: the 14-bar RSI window
    g0, g1 = before.get("growth"), after.get("growth")
    if None not in (g0, g1) and g1 <= g0 - GROWTH_MOVE:
        return "growth"
    return "unknown" if None in (p0, p1, m0, m1, g0, g1) else "line"


def exits(days: Sequence[Tuple[_dt.date, Optional[_dt.datetime]]], names: Dict[str, Dict[str, Any]],
          last: int = EXIT_DAYS) -> List[Dict[str, Any]]:
    """Each name that read INVEST on a step and not on the next, for the last `last` steps (the step it stopped;
    1.1.1: a US session), newest first: its cause, its scores before and after, and the first later step it read
    INVEST again."""
    ds = [d for d, _ in days]
    inv = [_invest(names, d) for d in ds]
    out = []
    for i in range(max(1, len(ds) - last), len(ds)):
        for sym in sorted(inv[i - 1] - inv[i]):
            rows = names[sym]["rows"]
            before, after = rows.get(ds[i - 1]) or {}, rows.get(ds[i])
            back = next((ds[j] for j in range(i + 1, len(ds)) if sym in inv[j]), None)
            out.append({"d": ds[i], "symbol": sym, "cause": exit_cause(before, after), "before": before,
                        "after": after, "back": back})
    return sorted(out, key=lambda r: (-r["d"].toordinal(), r["symbol"]))


def _growth_jump(rows: Dict[_dt.date, Dict[str, Any]], ds: Sequence[_dt.date]) -> Optional[Tuple[float, float,
                                                                                                    _dt.date]]:
    """The largest move of the growth score between two consecutive ledger days of `ds`, when GROWTH_JUMP or more:
    (from, to, the later day)."""
    best = None
    for a, b in zip(ds, ds[1:]):
        g0, g1 = (rows.get(a) or {}).get("growth"), (rows.get(b) or {}).get("growth")
        if g0 is None or g1 is None or abs(g1 - g0) < GROWTH_JUMP:
            continue
        if best is None or abs(g1 - g0) > abs(best[1] - best[0]):
            best = (g0, g1, b)
    return best


def today_names(days: Sequence[Tuple[_dt.date, Optional[_dt.datetime]]],
                names: Dict[str, Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The names reading INVEST on the latest step, then those only the shadow label keeps: on how many of the last 3
    and the last 5 steps each read INVEST, its overall score against LINE, and a growth-score jump. 1.1.1: also the
    names the 2-of-3 count would keep that another gate holds today ("vetoed", with what holds them)."""
    ds = [d for d, _ in days]
    if not ds:
        return []
    inv = [_invest(names, d) for d in ds]
    counted = _counted(inv, len(ds) - 1) or set()
    sh = counted & _free(names, ds[-1])                                 # 1.1.1: no other gate today
    out = []
    for sym in inv[-1] | counted:
        rows = names[sym]["rows"]
        today = rows.get(ds[-1])
        overall = (today or {}).get("overall")
        out.append({
            "symbol": sym, "sector": names[sym]["sector"], "invest": sym in inv[-1], "shadow": sym in sh,
            "vetoed": sym in counted and sym not in sh, "fb": (today or {}).get("fb") or "",
            "in_list": today is not None, "label": (today or {}).get("action") or "",
            "k3": (sum(sym in got for got in inv[-3:]), len(inv[-3:])),
            "k5": (sum(sym in got for got in inv[-5:]), len(inv[-5:])),
            "overall": overall, "vs_line": None if overall is None else overall - LINE,
            "jump": _growth_jump(rows, ds[-JUMP_DAYS:]),
        })
    return sorted(out, key=lambda r: (not r["invest"], -(r["overall"] if r["overall"] is not None else -1e9),
                                      r["symbol"]))


def _et() -> _dt.tzinfo:
    try:
        from zoneinfo import ZoneInfo  # noqa: PLC0415 - the standard library
        return ZoneInfo("America/New_York")
    except Exception:  # noqa: BLE001 - no time-zone data: US standard time
        return _dt.timezone(_dt.timedelta(hours=-5))


def snapshot_when(cap: Optional[_dt.datetime]) -> str:
    """When a day's snapshot was taken, in Riyadh, against the US regular session (09:30 to 16:00 New York)."""
    if cap is None:
        return "unknown"
    ny = cap.astimezone(_et())
    minute = ny.hour * 60 + ny.minute
    where = ("weekend in New York" if ny.weekday() >= 5 else "before the US open" if minute < 9 * 60 + 30
             else "during the US session" if minute < 16 * 60 else "after the US close")
    return "%s, %s" % (cap.astimezone(RIYADH).strftime("%a %H:%M"), where)


# ----------------------------------------------------------------------------- #
# 1.1.1 [SESSIONS-AND-VETOES]: one step per US session
# ----------------------------------------------------------------------------- #
def us_session(d: _dt.date) -> bool:
    """A NYSE session day: a weekday, not a holiday of US_HOLIDAYS."""
    return d.weekday() < 5 and d not in US_HOLIDAYS


def us_close(d: _dt.date) -> _dt.datetime:
    """The session's close: 13:00 New York on a day of US_EARLY, else 16:00."""
    h = 13 if d in US_EARLY else 16
    return _dt.datetime(d.year, d.month, d.day, h, 0, tzinfo=_et())


def session_of(cap: Optional[_dt.datetime]) -> Optional[_dt.date]:
    """The US session a snapshot reads: the latest session whose close is at or before the snapshot. None without a
    time."""
    if cap is None:
        return None
    d = cap.astimezone(_et()).date()
    for _ in range(15):
        if us_session(d) and us_close(d) <= cap:
            return d
        d -= _dt.timedelta(days=1)
    return None


def session_view(days: Sequence[Tuple[_dt.date, Optional[_dt.datetime]]], names: Dict[str, Dict[str, Any]],
                 quotes: Optional[Dict[_dt.date, Optional[_dt.datetime]]] = None
                 ) -> Tuple[List[Tuple[_dt.date, Optional[_dt.datetime]]], Dict[str, Dict[str, Any]],
                            List[Dict[str, Any]], List[_dt.date], List[_dt.date]]:
    """(steps, the names by session, the sessions, the ledger days without a snapshot time, the sessions without a
    snapshot). A step is a US session; its snapshot is the ledger day taken last after its close - the one read
    before the next session opens. The session's other ledger days are replays of it (a weekend, a holiday, another
    snapshot before the next session): they are not steps. The names' rows are keyed by session."""
    by: Dict[_dt.date, List[Tuple[_dt.datetime, _dt.date]]] = {}
    unplaced = []
    for d, cap in days:
        sd = session_of(cap)
        if sd is None:
            unplaced.append(d)
            continue
        by.setdefault(sd, []).append((cap, d))
    info = []
    for sd in sorted(by):
        got = sorted(by[sd])
        info.append({"session": sd, "day": got[-1][1], "cap": got[-1][0], "days": [d for _, d in got],
                     "quote": (quotes or {}).get(got[-1][1])})
    steps = [(i["session"], i["cap"]) for i in info]
    snames = {sym: {"sector": rec["sector"],
                    "rows": {i["session"]: rec["rows"][i["day"]] for i in info if i["day"] in rec["rows"]}}
              for sym, rec in names.items()}
    gaps = []
    if info:
        d = info[0]["session"]
        while d < info[-1]["session"]:
            if us_session(d) and d not in by:
                gaps.append(d)
            d += _dt.timedelta(days=1)
    return steps, snames, info, sorted(unplaced), gaps


def replays(info: Sequence[Dict[str, Any]], names: Dict[str, Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Per session read by more than one snapshot, newest first: the label changes between its snapshots (a name
    reading INVEST on one and not on the next, in the order they were taken), how many of them with the growth score
    moving GROWTH_MOVE points or more, and how many with another price. No new session lies between them."""
    out = []
    for i in info:
        if len(i["days"]) < 2:
            continue
        entered = left = growth = price = 0
        for a, b in zip(i["days"], i["days"][1:]):
            for rec in names.values():
                ra, rb = rec["rows"].get(a), rec["rows"].get(b)
                ia, ib = (ra or {}).get("action") == "INVEST", (rb or {}).get("action") == "INVEST"
                if ia == ib:
                    continue
                entered, left = entered + ib, left + ia
                g0, g1 = (ra or {}).get("growth"), (rb or {}).get("growth")
                growth += g0 is not None and g1 is not None and abs(g1 - g0) >= GROWTH_MOVE
                p0, p1 = (ra or {}).get("price"), (rb or {}).get("price")
                price += bool(p0) and p1 is not None and abs(p1 / p0 - 1.0) > 0.0005
        out.append({"session": i["session"], "days": len(i["days"]), "changes": entered + left, "entered": entered,
                    "left": left, "growth": growth, "price": price})
    return out[::-1]


def quote_note(sd: _dt.date, quote: Optional[_dt.datetime]) -> str:
    """Where a session's snapshot took its quotes (the median refresh time of the tradable US names)."""
    if quote is None:
        return "quote time unknown"
    if quote >= us_close(sd):
        return "quotes after the close"
    ny = quote.astimezone(_et())
    if ny.date() == sd:
        return "quotes from %s New York, before the close" % ny.strftime("%H:%M")
    return "quotes from %s, before the session" % ny.strftime("%a %H:%M New York")


def _kn(v: Optional[Tuple[int, int]], share: bool = False) -> str:
    if v is None:
        return "not yet"
    kept, of = v
    if not of:
        return "-"
    return "%d of %d (%s%%)" % (kept, of, _pct(kept, of)) if share else "%d of %d" % (kept, of)


def _sc(v: Optional[float]) -> str:
    return "" if v is None else "%.1f" % v


def _move(a: Optional[float], b: Optional[float]) -> str:
    return "%s -> %s" % (_sc(a) or "?", _sc(b) or "?")


def stability_rows(stats: Sequence[Dict[str, Any]], outs: Sequence[Dict[str, Any]], today: Sequence[Dict[str, Any]],
                   line: Callable[..., List[Any]], extra: Optional[Dict[str, Any]] = None) -> List[List[Any]]:
    """The page's stability part: (a) label stability per US session, (b) the label without a new session, (c) why
    names left INVEST, (d) today's names. `extra` (1.1.1): the replays, the quote notes, the sessions without a
    snapshot and the ledger days without a time."""
    extra = extra or {}
    notes = extra.get("notes") or {}
    out = [line(), line("LABEL STABILITY - the tradable US names of the %s page, the last %d US sessions (a session's "
                        "snapshot is the last one taken after its close). OBSERVE ONLY: the shadow label decides "
                        "nothing; it shows what a label decided over %d sessions would have kept." %
                        (STAB_PAGE, len(stats), SHADOW_OF))]
    if not stats:
        return out + [line("no US session to read yet")]
    out.append(line("US session", "Snapshot used (Riyadh), and its quotes", "INVEST", "Still INVEST the next session",
                    "Still INVEST %d sessions later" % AHEAD,
                    "Shadow label: INVEST on %d of the last %d sessions, no other gate that session"
                    % (SHADOW_NEED, SHADOW_OF),
                    "Shadow label still on the next session", "Shadow label still on %d sessions later" % AHEAD,
                    "New to INVEST that session"))
    for r in stats:
        sh = "-" if r["shadow"] is None else (r["shadow"] if not r.get("vetoed") else
                                              "%d (%d held by another gate)" % (r["shadow"], r["vetoed"]))
        when = snapshot_when(r["cap"])
        if r["d"] in notes:
            when = "%s; %s" % (when, notes[r["d"]])
        out.append(line("%s %s" % (r["d"].isoformat(), r["d"].strftime("%a")), when, r["invest"],
                        _kn(r["next"]), _kn(r["ahead"]), sh, _kn(r["shadow_next"]), _kn(r["shadow_ahead"]),
                        "" if r["new"] is None else r["new"]))
    vet = sum(r.get("vetoed") or 0 for r in stats)
    out.append(line("All %d sessions" % len(stats), "", sum(r["invest"] for r in stats), _kn(pooled(stats, "next"), True),
                    _kn(pooled(stats, "ahead"), True),
                    "%d (%d held by another gate)" % (sum(r["shadow"] or 0 for r in stats), vet) if vet else
                    sum(r["shadow"] or 0 for r in stats),
                    _kn(pooled(stats, "shadow_next"), True), _kn(pooled(stats, "shadow_ahead"), True),
                    sum(r["new"] or 0 for r in stats)))
    early = sum(1 for r in stats if "before the" in notes.get(r["d"], ""))
    if early:
        out.append(line("Sessions read with quotes taken before the close: %d of %d - their label was decided on "
                        "prices that were not the session's close." % (early, len(stats))))
    if extra.get("gaps"):
        out.append(line("US sessions without a snapshot (the next session with one is used): %s"
                        % ", ".join(d.isoformat() for d in extra["gaps"])))
    if extra.get("unplaced"):
        out.append(line("Ledger days without a snapshot time, left out: %s"
                        % ", ".join(d.isoformat() for d in extra["unplaced"])))
    rep = [r for r in (extra.get("replays") or []) if r["session"] >= stats[-1]["d"]]
    if extra.get("replays") is not None:
        n, g, pr = (sum(r[k] for r in rep) for k in ("changes", "growth", "price"))
        out += [line(), line("THE LABEL WITHOUT A NEW SESSION - the same US session read again (a weekend, a holiday, "
                             "a second snapshot): %d label change(s) on %d session(s), %d of them with the growth "
                             "score moving %g points or more, %d with another price" %
                             (n, len(rep), g, GROWTH_MOVE, pr))]
        if rep:
            out.append(line("US session", "Snapshots of it", "Label changes", "Came to INVEST", "Left INVEST",
                            "With the growth score moving %g+" % GROWTH_MOVE, "With another price"))
            for r in rep:
                out.append(line("%s %s" % (r["session"].isoformat(), r["session"].strftime("%a")), r["days"],
                                r["changes"], r["entered"], r["left"], r["growth"], r["price"]))
    first = min(r["d"] for r in stats[:EXIT_DAYS]) if stats else None
    out += [line(), line("WHY NAMES LEFT INVEST - the last %d US sessions, from %s (the cause is read in this order)"
                         % (min(EXIT_DAYS, len(stats)), first.isoformat() if first else "-")),
            line("Cause", "Names")]
    for key, label in CAUSES:
        out.append(line(label, sum(1 for r in outs if r["cause"] == key)))
    if outs:
        out.append(line("Session it stopped", "Name", "Cause", "Overall, before -> after", "Price change %",
                        "Momentum score, before -> after", "Growth score, before -> after", "What held it",
                        "Back to INVEST"))
        labels = dict(CAUSES)
        for r in outs:
            b, a = r["before"], r["after"] or {}
            p0, p1 = b.get("price"), a.get("price")
            chg = "%+.1f" % (100.0 * (p1 / p0 - 1.0)) if p0 and p1 is not None else ""
            out.append(line(r["d"].isoformat(), r["symbol"], labels[r["cause"]].split(":")[0],
                            _move(b.get("overall"), a.get("overall")), chg,
                            _move(b.get("momentum"), a.get("momentum")), _move(b.get("growth"), a.get("growth")),
                            "left the tradable list" if r["after"] is None else (a.get("fb") or "(none)"),
                            r["back"].isoformat() if r["back"] else "not since"))
    latest = stats[0]["d"]
    out += [line(), line("TODAY'S INVESTABLE NAMES, US session %s, and the names only the shadow label would keep" %
                         latest.isoformat())]
    if not today:
        return out + [line("none on either label")]
    out.append(line("Name", "Sector", "Today's label", "Shadow label (%d of %d sessions)" % (SHADOW_NEED, SHADOW_OF),
                    "INVEST on the last 3 sessions", "INVEST on the last 5 sessions", "Overall score",
                    "Against the line at %g" % LINE,
                    "Growth score jump of %g+ in the last %d sessions" % (GROWTH_JUMP, JUMP_DAYS)))
    for r in today:
        j = r["jump"]
        sh = "yes" if r["shadow"] else ("no: %s" % ("not in the tradable list" if not r["in_list"] else r["fb"])
                                        if r.get("vetoed") else "no")
        out.append(line(r["symbol"], r["sector"], r["label"] if r["in_list"] else "not in the tradable list today",
                        sh, "%d of %d" % r["k3"], "%d of %d" % r["k5"], _sc(r["overall"]),
                        "" if r["vs_line"] is None else "%+.1f" % r["vs_line"],
                        "yes: %s -> %s on %s" % (_sc(j[0]), _sc(j[1]), j[2].isoformat()) if j else "no"))
    return out


STABILITY_HOW = ("How to read the label stability: a step is one US session (the NYSE calendar, holidays and 1 p.m. "
                 "closes). Its snapshot is the last one taken after its close; a snapshot taken on a weekend, a "
                 "holiday or again before the next session reads the same session (a replay) and is not a step. Of "
                 "the names reading INVEST in a session, 'still INVEST' counts those reading INVEST in the later "
                 "session; a name that left the tradable list counts as not. The shadow label reads INVEST for a name "
                 "that read INVEST in %d of the last %d sessions and that, in this session, is in the tradable list "
                 "and held by nothing but the Conservative gate; it decides nothing. Only a growth score that fell "
                 "is an exit cause; a missing figure makes the cause unknown. The totals pool every session whose "
                 "later session is in. A session with a handful of names says little on its own; the totals say "
                 "more." % (SHADOW_NEED, SHADOW_OF))


def page_rows(days: Sequence[Dict[str, Any]], binds: Sequence[Dict[str, Any]], stamp: str,
              meta: Optional[Dict[str, Any]] = None, stab: Optional[Dict[str, Any]] = None) -> List[List[Any]]:
    meta = meta or {}
    pad = [""] * WIDTH

    def line(*cells: Any) -> List[Any]:
        r = list(cells)[:WIDTH]
        return r + pad[len(r):]

    out = [line("DECISION LEDGER - what the engine decided for every name each day, and why, frozen before any "
                "result is known"),
           line("Built %s Riyadh | decision_ledger %s | OBSERVE ONLY: nothing reads the ledger or this page to decide; "
                "it changes no rating, gate, plan or order." % (stamp, __version__)),
           line("The ledger (BigQuery table %s) holds %d day(s), from %s to %s; this run froze %d new day(s). A day is "
                "written once and never replaced." % (TABLE, meta.get("held", 0), meta.get("first", "-"),
                                                        meta.get("last", "-"), meta.get("froze", 0)))]
    if stab is not None:                                 # 1.1.0: first on the page, the owner's question of 4 Dec
        out += stability_rows(stab.get("stats") or [], stab.get("exits") or [], stab.get("today") or [], line,
                              stab.get("extra"))
        out.append(line(STABILITY_HOW))
    for market, title, cols in (
            ("US", "US names an account can trade (price %g or more, value %s million or more, %s million dollars or "
                   "more a day)" % (MIN_PRICE, "{:,.0f}".format(MIN_CAP / 1e6), "{:,.0f}".format(MIN_DOLLAR_VOLUME / 1e6)),
             ("names", "investable", "score_only_reduce", "accumulate_held_back", "horizon_disagree",
              "forecast_1m_missing", "eligible_pool")),
            ("SA", "Saudi names of the Market_Leaders page",
             ("names", "investable", "score_only_reduce", "accumulate_held_back", "horizon_disagree",
              "forecast_1m_missing"))):
        got = sorted((r for r in days if r["market"] == market), key=lambda r: r["d"], reverse=True)[:SHOW_DAYS]
        out.append(line())
        out.append(line("%s - DAY BY DAY, the last %d days" % (title.upper() if market == "SA" else title, SHOW_DAYS)))
        if not got:
            out.append(line("no day in the ledger yet"))
            continue
        heads = {"names": "Names", "investable": "Investable", "score_only_reduce": "REDUCE on the score alone",
                 "accumulate_held_back": "Rated ACCUMULATE by the ladder, held back",
                 "horizon_disagree": "3-month and 12-month forecasts disagree in sign",
                 "forecast_1m_missing": "No 1-month forecast",
                 "eligible_pool": "In the eligible pool (2 billion+, not STRONG SELL / AVOID, within 30% of the high)"}
        out.append(line("Day", *[heads[c] for c in cols]))
        for r in got:
            out.append(line(r["d"].isoformat(), *[r[c] for c in cols]))
    for market in ("US", "SA"):
        got = sorted((r for r in binds if r["market"] == market), key=lambda r: (-r["names"], r["grp"]))
        if not got:
            continue
        total = sum(r["names"] for r in got)
        out.append(line())
        out.append(line("WHAT HELD THE NAMES FIRST - %s, %s (the first reason the gate wrote; the investable names "
                        "shown as '(investable)')" % (market, got[0]["d"].isoformat())))
        out.append(line("First binding reason", "Names", "Share %", "Of them REDUCE on the score alone",
                        "Of them rated ACCUMULATE by the ladder", "Of them with forecasts that disagree"))
        for r in got:
            out.append(line(r["grp"], r["names"], _pct(r["names"], total), r["score_only_reduce"],
                            r["accumulate_held_back"], r["horizon_disagree"]))
    out.append(line())
    for h in ("How to read: each day the engine's universe snapshot is frozen into the ledger once, the day after it "
              "is archived, and never replaced - the record of what was decided and why, before any result. The "
              "rating rule is the rule of the recommendation ladder that fired (from the reason the engine wrote); "
              "'REDUCE on the score alone' is the ladder's mid-score fallback (a score under the HOLD floor, no risk "
              "rule); 'rated ACCUMULATE, held back' are names the ladder rated ACCUMULATE that the page shows as "
              "something else (a later gate held them).",
              "The trials of the agreed build order read the ledger: admitting the REDUCE names of the score alone, "
              "one forecast horizon for the rating and the veto, the sector ranks frozen here. Results are joined "
              "later, in their own table; nothing here is a recommendation, and every change is the owner's."):
        out.append(line(h))
    return out


# ----------------------------------------------------------------------------- #
# The run
# ----------------------------------------------------------------------------- #
def run_once(dry_run: bool, book=None, session=None, now: Optional[_dt.datetime] = None, query=None,
             sleep: Optional[Callable[[float], None]] = None) -> int:
    now = now or _dt.datetime.now(UTC)
    if not enabled():
        _out("TFB_DECISION_LEDGER is off: nothing read, nothing written")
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
        available = [d for d in (day(r.get("d")) for r in query(session, project, loc, sql_days(ds))) if d]
        try:
            frozen = [d for d in (day(r.get("d")) for r in query(session, project, loc, sql_frozen(ds))) if d]
        except Exception as e:  # noqa: BLE001 - the first run: no ledger yet
            if not table_missing(e):
                raise
            frozen = []
        todo = to_freeze(available, frozen, today)
        _out("DAYS %d archived snapshot day(s) from %s, %d in the ledger, %d to freeze in this run (at most %d)"
             % (len(available), FIRST_DAY.isoformat(), len(frozen), len(todo), MAX_DAYS))
        if todo and not dry_run:
            processed, earlier = freeze(session, project, dataset, loc, sql_freeze(ds, todo, run_id), todo[0],
                                        sleep=sleep or _SLEEP)
            if earlier:                                  # its days, not this run's plan: read the ledger again
                frozen = [d for d in (day(r.get("d")) for r in query(session, project, loc, sql_frozen(ds))) if d]
                _out("an earlier run's freeze job from %s was found and is done; nothing more frozen in this run, "
                     "the ledger now holds %d day(s)" % (todo[0].isoformat(), len(set(frozen))))
                todo = []
            else:
                _out("FROZE %d day(s), %s to %s (%.2f GB processed)" % (len(todo), todo[0].isoformat(),
                                                                         todo[-1].isoformat(), processed / 1e9))
        elif todo:
            _out("dry run: would freeze %d day(s), %s to %s" % (len(todo), todo[0].isoformat(), todo[-1].isoformat()))
        held = sorted(set(frozen) | (set(todo) if not dry_run else set()))
        if not held:
            _out("the ledger holds no day yet: nothing written")
            return 0
        days, binds = parse_summary(query(session, project, loc,
                                          sql_summary(ds, held[-1] - _dt.timedelta(days=40))))
        stab = None
        if stability_on():                               # 1.1.0: the label-stability part, one read more
            since = max(held[0], held[-1] - _dt.timedelta(days=READ_DAYS))
            quotes: Dict[_dt.date, Optional[_dt.datetime]] = {}
            sdays, snames = parse_stability(query(session, project, loc, sql_stability(ds, since)), quotes)
            steps, by_session, info, unplaced, gaps = session_view(sdays, snames, quotes)    # 1.1.1: US sessions
            stab = {"stats": stability(steps, by_session), "exits": exits(steps, by_session),
                    "today": today_names(steps, by_session),
                    "extra": {"replays": replays(info, snames), "gaps": gaps, "unplaced": unplaced,
                              "notes": {i["session"]: quote_note(i["session"], i["quote"]) for i in info}}}
    except Exception as e:  # noqa: BLE001 - the ledger appends atomically; a failure leaves the previous page in place
        _out("ERROR: %s: %s; nothing written" % (type(e).__name__, text(e)[:300]))
        return 2
    latest = max((r["d"] for r in days), default=None)
    us = next((r for r in days if r["d"] == latest and r["market"] == "US"), None)
    if us:
        _out("RECORD latest day %s, US tradable names %d: investable %d, REDUCE on the score alone %d, rated ACCUMULATE "
             "and held back %d, forecasts disagreeing %d, no 1-month forecast %d, eligible pool %d"
             % (latest.isoformat(), us["names"], us["investable"], us["score_only_reduce"],
                us["accumulate_held_back"], us["horizon_disagree"], us["forecast_1m_missing"], us["eligible_pool"]))
    if stab is not None:
        st, ex, td, xt = stab["stats"], stab["exits"], stab["today"], stab["extra"]
        nx, ah, sn, sa = (pooled(st, k) for k in ("next", "ahead", "shadow_next", "shadow_ahead"))
        rep = [r for r in xt["replays"] if st and r["session"] >= st[-1]["d"]]
        _out("STABILITY the last %d US session(s) to %s: still INVEST the next session %d of %d, %d sessions later "
             "%d of %d; shadow label (%d of %d sessions, no other gate) %d of %d and %d of %d, %d name-session(s) held "
             "by another gate; label changes without a new session %d (%d with the growth score moving %g+); quotes "
             "before the close on %d session(s); sessions without a snapshot %d; left INVEST in the last %d "
             "session(s): %d (%s); the latest session: %d INVEST, %d only under the shadow label"
             % (len(st), st[0]["d"].isoformat() if st else "-", nx[0], nx[1], AHEAD, ah[0], ah[1], SHADOW_NEED,
                SHADOW_OF, sn[0], sn[1], sa[0], sa[1], sum(r.get("vetoed") or 0 for r in st),
                sum(r["changes"] for r in rep), sum(r["growth"] for r in rep), GROWTH_MOVE,
                sum(1 for r in st if "before the" in xt["notes"].get(r["d"], "")), len(xt["gaps"]),
                min(EXIT_DAYS, len(st)), len(ex),
                ", ".join("%s %d" % (k, sum(1 for r in ex if r["cause"] == k)) for k, _ in CAUSES),
                sum(1 for r in td if r["invest"]), sum(1 for r in td if r["shadow"] and not r["invest"])))
    page = page_rows(days, binds, now.astimezone(RIYADH).strftime("%Y-%m-%d %H:%M"),
                     {"held": len(held), "first": held[0].isoformat(), "last": held[-1].isoformat(),
                      "froze": 0 if dry_run else len(todo)}, stab)
    if dry_run:
        _out("dry run: %d line(s) computed, nothing written | %s" % (len(page), page[2][0]))
        return 0
    try:
        if book is None:
            from scripts.run_calendar_sync import _open_book  # noqa: PLC0415
            book = _open_book()
        from scripts.daily_plan import write_grid  # noqa: PLC0415
        from scripts.sheets_quota import call as _quota_call  # noqa: PLC0415
        _quota_call(lambda: write_grid(book, TAB, page, WIDTH, 60), _SLEEP, _out, "writing %s" % TAB)
    except Exception as e:  # noqa: BLE001 - reported, with the exit code that marks the run failed
        _out("ERROR: %s: %s; the tab was not written" % (type(e).__name__, text(e)[:300]))
        return 2
    _out("wrote the %s tab (%d line(s))" % (TAB, len(page)))
    return 0


def main(argv: Optional[Sequence[str]] = None, **kw) -> int:
    ap = argparse.ArgumentParser(description="TFB Decision Ledger (every row's decision, frozen once a day; observe)")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(list(argv) if argv is not None else None)
    return run_once(a.dry_run, **kw)


if __name__ == "__main__":
    sys.exit(main())
