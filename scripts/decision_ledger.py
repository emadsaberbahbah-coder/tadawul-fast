#!/usr/bin/env python3
"""
scripts/decision_ledger.py
================================================================================
TFB Decision Ledger - every row's decision, frozen once a day, before any result is known
--------------------------------------------------------------------------------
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
    TFB_BQ_LOCATION (US), TFB_DECISION_LEDGER (on | off), GITHUB_RUN_ID (recorded on each frozen row).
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

__version__ = "1.0.0"
LEDGER_VERSION = "1.0.0"                          # part of every decision_key: a new layout is a new key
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
_ID_RE = re.compile(r"^[A-Za-z0-9_\-]+$")

text, num = nb.text, nb.num


def _out(msg: str) -> None:
    print("[decision_ledger %s] %s" % (__version__, msg), flush=True)


def enabled() -> bool:
    return (os.environ.get("TFB_DECISION_LEDGER") or "on").strip().lower() not in ("off", "0", "false", "no")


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


def page_rows(days: Sequence[Dict[str, Any]], binds: Sequence[Dict[str, Any]], stamp: str,
              meta: Optional[Dict[str, Any]] = None) -> List[List[Any]]:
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
    page = page_rows(days, binds, now.astimezone(RIYADH).strftime("%Y-%m-%d %H:%M"),
                     {"held": len(held), "first": held[0].isoformat(), "last": held[-1].isoformat(),
                      "froze": 0 if dry_run else len(todo)})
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
