#!/usr/bin/env python3
"""
scripts/evidence_board.py
================================================================================
TFB Evidence Board - what the archive says works, measured again every day
--------------------------------------------------------------------------------
v1.3.1 (2026-12-12)
  1.3.1: THE PUBLIC RUN LOG COUNTS THE BOARD'S NAMES AND DOES NOT LIST THEM. Each build printed one "NAME <symbol>
         ..." line for every name on the board and one "SR-SHADOW <symbol> ..." line for the Saudi shadow list. The
         repository is public, so its run logs are; the board's names are the day's picks and the engine's
         INVESTABLE names, and some of those are names the account holds. The read-back of 1.3.0 (run 48962721936,
         12 Dec 10:21 UTC) found two such lines among the eight. The log said nothing about holding them, but the
         owner's rule is that a public log does not name them at all.
         log_detail(): TFB_EVIDENCE_LOG_DETAIL = on | off | auto (default auto: the names are listed only when the
         run is not on GitHub Actions), the rule the Today Action Plan has used since its 1.8.2. Without detail the
         two blocks are two lines: "NAMES 8 on the board: 0 of today's plan, 8 by shadow score" and "SR-SHADOW 10
         name(s)". The page, the ledger and every figure are unchanged; the STATE, EDGE and STABILITY lines name no
         stock and stay as they were.
  1.3.0: A NEWER SESSION IN THE ARCHIVE REBUILDS THE BOARD INSIDE ITS GAP. On Saturday 12 Dec the board was built at
         07:29 Riyadh, after the morning sync, on bars to 10 Dec: Friday's bars had not reached the archive yet.
         They arrived later in the morning, and the three runs that followed the day's Daily Plan cuts each found
         "the board was built N h ago (under the 6 h gap)" and returned. The market-state row, and the chance
         figures the action page copies, stayed one session behind until the afternoon schedule.
         A run that finds the board younger than the gap now asks the archive one small question first - the last
         date on which 200 or more names of a market have a bar (sql_last_session: the date-partitioned source
         table of the last 14 days, about 25 MB) - and rebuilds when that date is later than the page's own
         "Bars to" for the market, provided the board is at least TFB_EVIDENCE_FRESH_MIN_H old (1 hour; set it to
         the gap or more to switch the rule off). The board's own state query is stricter about a name's history
         than the question can be at that price, so a session the archive shows may not move the page's date. A
         rebuild made for a session therefore writes it in the page's third row ("Archive sessions seen: US
         2026-12-11 · Tadawul 2026-12-10"), later builds on follow-runs carry the row forward, and the question
         counts as newer only a date later than both that row and "Bars to": one session rebuilds the board once.
         No newer session, a page without a date, or a question the archive does not answer: the run returns as
         before and says which. By hand (gap 0) nothing changes.
  1.2.2: A QUERY BIGQUERY DID NOT ANSWER IS ASKED AGAIN. On 12 Dec 2026 (run 48937853068, 05:44 UTC) the Selection
         Audit ended red on "ReadTimeout: HTTPSConnectionPool(host='bigquery.googleapis.com', port=443): Read timed
         out. (read timeout=120)" and wrote nothing; the same audit had run clean an hour before. bq_query() asked
         once. Sixteen other scripts read the archive through it, so each ended on the first lost connection.
         bq_query() now asks again after a call that got no answer, a dropped connection or an HTTP 429/500/502/
         503/504 from BigQuery: BQ_RETRY_WAITS = (15, 45) seconds, two more tries at most. It runs SELECT only, so
         asking again changes nothing. A query BigQuery refuses (bad SQL, no permission, HTTP 4xx) and one that did
         not finish inside its own wait are not asked again. No page, query or figure changes.
  1.2.1: THE SHEETS QUOTA IS WAITED OUT. The 17:42 Riyadh run of 13 Nov ended red on Sheets HTTP 429 with no retry.
         Each workbook read now waits 65 s after a quota answer and tries again, twice at most
         (scripts/sheets_quota.py); the BigQuery queries are not repeated. Every other error ends the run as before.
  1.2.0: FOLLOWS THE DAILY PLAN. GitHub did not start the 07:40 schedule on 12 Nov, so the morning's new picks had
         no board row and no ledger row. The workflow now also runs after every successful Daily Plan; with
         TFB_EVIDENCE_MIN_GAP_H (6 on those runs, 0 by hand) a run that finds a board younger than that returns
         before any BigQuery query, so the board is rebuilt about four times a day, not eighteen.
  1.1.0: THE FORWARD RECORD STARTS (owner, 12 Nov 02:05: "go with the best option"). Decisions recorded in the
         project doc TFB_Decisions_Learning_Gate_and_Tadawul_2026-11-12:
         - the shadow score and the chance figures can only be judged on records made BEFORE the outcome, so every
           run now appends its names to _Evidence_Log (one row per symbol and day; a re-run replaces the day);
         - Tadawul stays closed to new entries while the engine lists no INVESTABLE Saudi name; the board shows the
           ten Saudi names with the strongest price trend as a SHADOW LIST and logs them, so the trend rule has a
           forward record when the question of reopening comes up;
         - the learning gate's own page (S1_Gate, first rows) is copied onto the board, so its verdict is read next
           to the picks.
  1.0.0: the board (market state, names, factor edge, label stability).

WHY
    Reviews of 12 Nov 2026 (Claude and ChatGPT, consolidated plan in the project
    docs): the overall score shows no reliable link to later returns, 66-86% of
    forecasts are synthetic, and the 1M / 3M "forecast" is a fixed fraction of
    the 12M one. The owner asked for the improved analysis to be in the scripts
    now, not in a document. This script re-runs the measurements of that review
    on the BigQuery archive on every run and publishes them on one page.

WHAT IT WRITES (its page Evidence_Board and its ledger _Evidence_Log; nothing else)
    1. MARKET STATE per market (US, Tadawul): the share of names above their
       50-day average, the state (WASHED OUT < 40% / MIXED / BROAD >= 60%) and
       what followed that state in the last year of weekly dates.
    2. NAMES: every INVESTABLE name of the latest signal day and every Daily
       Plan pick, with
         - a SHADOW SCORE (equal-weight challenger: analyst-target upside rank,
           price-trend rank, low risk; Tadawul: price trend only; minus 5 points
           per missing core field). It is a registered challenger, not an
           optimum, and it changes no recommendation;
         - the HISTORICAL chance of finishing up over the next 21 bars for names
           in the same market, market state and trend bucket (a frequency with
           its sample size, not a calibrated probability);
         - a 10%-90% price range for 21 bars from the stock's own 60-day
           volatility (no drift assumed).
    3. FACTOR EDGE: the rank correlation of each price factor with the return of
       the next 21 bars, per market, with a t value scaled for overlap.
    4. LABEL STABILITY: next-day retention of the INVESTABLE label, today's rule
       against the two-level rule (enter 72, leave below 67).

SAFETY
    Read-only on BigQuery (SELECT only) and on every tab but its own. TFB_EVIDENCE
    = on (default) | off. --dry-run prints and writes nothing. Advisory only: no
    order is placed, no recommendation is changed.

ENV
    DEFAULT_SPREADSHEET_ID, GOOGLE_SHEETS_CREDENTIALS, TFB_BQ_PROJECT,
    TFB_BQ_DATASET (default tfb_archive), TFB_BQ_LOCATION (default US),
    TFB_EVIDENCE, TFB_EVIDENCE_ENTER (72), TFB_EVIDENCE_EXIT (67),
    TFB_EVIDENCE_MIN_WEEKS (4).
================================================================================
"""
from __future__ import annotations

import argparse
import datetime as _dt
import math
import os
import re
import sys
import time
from typing import Any, Dict, List, Optional, Sequence, Tuple

__version__ = "1.3.1"
_SLEEP = time.sleep                                     # 1.2.1: the wait after a Sheets quota answer

UTC = _dt.timezone.utc
RIYADH = _dt.timezone(_dt.timedelta(hours=3))
TAB = "Evidence_Board"
LOG_TAB = "_Evidence_Log"
LOG_HEADERS = ["Date", "Symbol", "Market", "Kind", "Engine Label", "Engine Score", "Shadow Score", "Chance Up 21",
               "Basis", "Close", "Range Low", "Range High", "Market State", "Trend Rank", "Version"]
LOG_MAX_ROWS = 6000
GATE_TAB = "S1_Gate"
PLAN_LEDGER_TAB = "_Daily_Plan"
WIDTH = 12
BQ_API = "https://bigquery.googleapis.com/bigquery/v2"
Z80 = 1.2816            # 10% / 90% points of a normal distribution
HORIZON = 21            # bars
CORE_FIELDS = ("P/E", "revenue growth", "free cash flow", "analyst target")
STATE_TEXT = {"WASHED_OUT": "WASHED OUT", "MIXED": "MIXED", "BROAD": "BROAD"}
MARKET_TEXT = {"US": "US", "SR": "Tadawul", "OTHER": "Other"}
FACTOR_TEXT = {"mom12_1": "12-month momentum", "hi52": "Close to 52-week high", "vs200": "Price above 200-day average",
               "lowvol": "Low volatility", "ret1m": "Last-month return", "volsurge": "Volume surge"}
_ID_RE = re.compile(r"^[A-Za-z0-9_\-]+$")
_SYM_RE = re.compile(r"^[A-Z0-9][A-Z0-9.\-]{0,14}$")


def _out(msg: str) -> None:
    print("[evidence %s] %s" % (__version__, msg), flush=True)


def log_detail() -> bool:
    """1.3.1: may the run log list the board's names? TFB_EVIDENCE_LOG_DETAIL = on | off | auto (default auto: not
    on GitHub Actions, whose logs are public for this repository)."""
    v = (os.environ.get("TFB_EVIDENCE_LOG_DETAIL") or "auto").strip().lower()
    if v in ("on", "1", "true", "yes"):
        return True
    if v in ("off", "0", "false", "no"):
        return False
    return (os.environ.get("GITHUB_ACTIONS") or "").strip().lower() != "true"


def _env(name: str, default: str = "") -> str:
    return (os.environ.get(name) or default).strip()


def _env_num(name: str, default: float, lo: float, hi: float) -> float:
    try:
        v = float(_env(name, str(default)))
    except ValueError:
        return default
    return v if lo <= v <= hi else default


def enabled() -> bool:
    return _env("TFB_EVIDENCE", "on").lower() not in ("off", "0", "false", "no")


def num(v: Any) -> Optional[float]:
    if v is None or isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return float(v) if math.isfinite(float(v)) else None
    try:
        x = float(str(v).replace(",", "").replace("%", "").strip())
    except ValueError:
        return None
    return x if math.isfinite(x) else None


def text(v: Any) -> str:
    return "" if v is None else str(v).strip()


# ----------------------------------------------------------------------------- #
# Pure analysis
# ----------------------------------------------------------------------------- #
def market_of(symbol: str) -> str:
    s = text(symbol).upper()
    return "SR" if s.endswith(".SR") else ("US" if s.endswith(".US") else "OTHER")


def state_of(above50: Optional[float]) -> str:
    """The market state from the share (0-1) of names above their 50-day average."""
    if above50 is None:
        return ""
    return "BROAD" if above50 >= 0.6 else ("MIXED" if above50 >= 0.4 else "WASHED_OUT")


def bucket_of(pmom: Optional[float], phi: Optional[float]) -> str:
    """STRONG = top fifth by 12-month momentum and upper 40% by closeness to the 52-week high; WEAK = bottom fifth."""
    if pmom is None or phi is None:
        return ""
    if pmom >= 0.8 and phi >= 0.6:
        return "STRONG"
    return "WEAK" if pmom <= 0.2 else "MIDDLE"


def history_cells(rows: Sequence[Dict[str, Any]]) -> Dict[Tuple[str, str, str], Dict[str, float]]:
    """{(market, state, bucket | 'ALL'): {up, ret, n, weeks}} from the per-bucket history rows."""
    out: Dict[Tuple[str, str, str], Dict[str, float]] = {}
    for r in rows:
        m, st, b = text(r.get("m")), text(r.get("state")), text(r.get("bucket"))
        n, up, ret, weeks = num(r.get("n")), num(r.get("up")), num(r.get("ret")), num(r.get("weeks"))
        if not m or not st or not b or not n or up is None:
            continue
        out[(m, st, b)] = {"up": up, "ret": ret or 0.0, "n": n, "weeks": weeks or 0.0}
        a = out.setdefault((m, st, "ALL"), {"up": 0.0, "ret": 0.0, "n": 0.0, "weeks": 0.0})
        tot = a["n"] + n
        a["up"], a["ret"] = (a["up"] * a["n"] + up * n) / tot, (a["ret"] * a["n"] + (ret or 0.0) * n) / tot
        a["n"], a["weeks"] = tot, max(a["weeks"], weeks or 0.0)
    return out


def chance_up(cells: Dict[Tuple[str, str, str], Dict[str, float]], market: str, state: str, bucket: str,
              min_weeks: float) -> Tuple[Optional[float], str]:
    """(share 0-1 | None, the basis in words). Falls back from the bucket to all names of that state."""
    for b, label in ((bucket, bucket.lower() + " trend"), ("ALL", "all names")):
        c = cells.get((market, state, b)) if b else None
        if c and c["weeks"] >= min_weeks and c["n"] >= 30:
            return c["up"], "%s, %s market, %s: %d name-weeks over %d weeks" % (
                MARKET_TEXT.get(market, market), STATE_TEXT.get(state, state).lower(), label, c["n"], c["weeks"])
    return None, "not enough history for this market state"


def price_range(close: Optional[float], vol_daily: Optional[float], bars: int = HORIZON) -> Tuple[Optional[float], Optional[float]]:
    """The 10% and 90% points of the price after `bars` bars from the daily volatility; no drift assumed."""
    if not close or close <= 0 or vol_daily is None or vol_daily <= 0 or vol_daily > 0.25:
        return None, None
    w = Z80 * vol_daily * math.sqrt(bars)
    return close * math.exp(-w), close * math.exp(w)


def missing_fields(r: Dict[str, Any]) -> List[str]:
    keys = ("has_pe", "has_g", "has_fcf", "has_tp")
    return [CORE_FIELDS[i] for i, k in enumerate(keys) if not num(r.get(k))]


def trend_rank(r: Dict[str, Any]) -> Optional[float]:
    parts = [x for x in (num(r.get("pmom")), num(r.get("phi")), num(r.get("p200"))) if x is not None]
    return sum(parts) / len(parts) if len(parts) == 3 else None


def shadow_score(r: Dict[str, Any]) -> Tuple[Optional[float], str]:
    """Equal-weight challenger, 0-100, minus 5 per missing core field. Returns (score | None, the parts in words)."""
    market, miss = market_of(r.get("symbol")), missing_fields(r)
    trend = trend_rank(r)
    parts: List[Tuple[str, float]] = []
    if trend is not None:
        parts.append(("trend %d" % round(trend * 100), trend))
    if market != "SR":
        pup, rk = num(r.get("pup")), num(r.get("rk"))
        if pup is not None and num(r.get("has_tp")):
            parts.append(("analyst upside %d" % round(pup * 100), pup))
        if rk is not None:
            lr = 1.0 if rk < 30 else (0.5 if rk < 45 else 0.0)
            parts.append(("low risk %d" % round(lr * 100), lr))
    if market == "SR" and trend is None:
        return None, "no price history: a Tadawul name is scored on trend only"
    if not parts:
        return None, "no input available"
    score = max(0.0, 100.0 * sum(p[1] for p in parts) / len(parts) - 5.0 * len(miss))
    why = ", ".join(p[0] for p in parts) + ("; -%d for missing %s" % (5 * len(miss), ", ".join(miss)) if miss else "")
    return round(score, 1), why


def edge_reading(t: Optional[float], ic: Optional[float]) -> str:
    if t is None or ic is None:
        return ""
    if abs(t) >= 2:
        return "edge" if ic > 0 else "works in reverse"
    return "weak" if abs(t) >= 1 else "no edge"


def name_rows(names: Sequence[Dict[str, Any]], now_state: Dict[str, str],
              cells: Dict[Tuple[str, str, str], Dict[str, float]], picks: Sequence[str], min_weeks: float) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    pset = {text(p).upper() for p in picks}
    for r in names:
        sym = text(r.get("symbol")).upper()
        if not sym:
            continue
        m = market_of(sym)
        score, why = shadow_score(r)
        bucket = bucket_of(num(r.get("pmom")), num(r.get("phi")))
        chance, basis = chance_up(cells, m, now_state.get(m, ""), bucket, min_weeks) if now_state.get(m) else (
            None, "no market state for this market")
        lo, hi = price_range(num(r.get("close")), num(r.get("vol60")))
        px, tp = num(r.get("px")), num(r.get("tp"))
        out.append({"symbol": sym, "name": text(r.get("name")), "pick": sym in pset,
                    "label": "INVESTABLE" if num(r.get("inv")) else "not investable", "score": num(r.get("sc")),
                    "shadow": score, "shadow_why": why, "chance": chance, "basis": basis, "lo": lo, "hi": hi,
                    "close": num(r.get("close")), "upside": (tp / px - 1.0) if (px and tp and px > 0) else None,
                    "trend": trend_rank(r), "missing": missing_fields(r)})
    out.sort(key=lambda d: (0 if d["pick"] else 1, -(d["shadow"] if d["shadow"] is not None else -1.0), d["symbol"]))
    return out


def fmt(v: Any, nd: int = 2) -> str:
    x = num(v)
    return "" if x is None else ("{:,.%df}" % nd).format(x)


def pct(v: Any, nd: int = 1) -> str:
    x = num(v)
    return "" if x is None else ("{:.%df}%%" % nd).format(x * 100.0)


def page_rows(data: Dict[str, Any], stamp: str) -> List[List[Any]]:
    def pad(r: Sequence[Any]) -> List[Any]:
        return (list(r) + [""] * WIDTH)[:WIDTH]

    out = [pad(["EVIDENCE BOARD - what the archive says works, measured again on every run"]),
           pad(["Built %s Riyadh · evidence_board %s · SHADOW: nothing on this page changes a recommendation or places "
                "an order · figures are historical frequencies, not calibrated probabilities" % (stamp, __version__)]),
           pad([text(data.get("archive_line"))]), pad(["1. MARKET STATE"]),      # 1.3.0: the sessions seen, or blank
           pad(["Market", "Bars to", "Above 50-day avg", "Above 200-day avg", "State", "After this state: all names up",
                "Avg return", "Strong-trend names up", "Weeks seen", "Reading"])]
    for s in data["states"]:
        out.append(pad([MARKET_TEXT.get(s["m"], s["m"]), s["date"], pct(s["above50"]), pct(s["above200"]),
                        STATE_TEXT.get(s["state"], ""), pct(s.get("all_up")), pct(s.get("all_ret"), 2),
                        pct(s.get("strong_up")), fmt(s.get("weeks"), 0), s.get("reading", "")]))
    out += [pad([]), pad(["2. NAMES - Daily Plan picks first, then INVESTABLE names by shadow score (%d)" % len(data["names"])]),
            pad(["Symbol", "Name", "Engine label", "Engine score", "Shadow score", "Chance up, 21 bars", "Based on",
                 "Range low (10%)", "Range high (90%)", "Analyst upside", "Trend rank", "Shadow parts / missing data"])]
    for d in data["names"]:
        out.append(pad([d["symbol"] + (" (pick)" if d["pick"] else ""), d["name"], d["label"], fmt(d["score"], 1),
                        fmt(d["shadow"], 1), pct(d["chance"]), d["basis"], fmt(d["lo"]), fmt(d["hi"]),
                        pct(d["upside"]), pct(d["trend"], 0), d["shadow_why"]]))
    if not data["names"]:
        out.append(pad(["", "No INVESTABLE name and no pick on the latest signal day."]))
    out += [pad([]), pad(["3. FACTOR EDGE - rank correlation of each factor with the return of the next 21 bars"]),
            pad(["Market", "Factor", "Rank correlation", "t (overlap-scaled)", "Top fifth: up", "Top fifth: beat market",
                 "All names: up", "Weeks", "Reading"])]
    for f in data["factors"]:
        out.append(pad([MARKET_TEXT.get(f["m"], f["m"]), FACTOR_TEXT.get(f["feat"], f["feat"]), fmt(f["ic"], 3),
                        fmt(f["t"], 2), pct(f["top_up"]), pct(f["top_beat"]), pct(f["all_up"]), fmt(f["weeks"], 0),
                        edge_reading(f["t"], f["ic"])]))
    out += [pad([]), pad(["4. LABEL STABILITY - names outside Tadawul, last 60 days"]),
            pad(["Rule", "Name-days", "Kept the label next day", "Drops", "Names a day"])]
    for s in data["stability"]:
        out.append(pad([s["rule"], fmt(s["name_days"], 0), pct(s["kept"]), fmt(s["drops"], 0), fmt(s["per_day"], 1)]))
    out += [pad([]), pad(["5. TADAWUL SHADOW LIST - the ten Saudi names with the strongest price trend. Tadawul is closed to "
                          "new entries; this list is recorded so the trend rule has a forward record"]),
            pad(["Symbol", "Name", "Trend rank", "Chance up, 21 bars", "Based on", "Close", "Range low (10%)", "Range high (90%)"])]
    for d in data.get("sr_shadow") or []:
        out.append(pad([d["symbol"], d["name"], pct(d["trend"], 0), pct(d["chance"]), d["basis"], fmt(d["close"]),
                        fmt(d["lo"]), fmt(d["hi"])]))
    if not data.get("sr_shadow"):
        out.append(pad(["", "No Saudi name with enough price history on a recent bar."]))
    out += [pad([]), pad(["6. LEARNING GATE - copied from the %s page; while it reads FAIL no new scoring is promoted" % GATE_TAB])]
    for r in data.get("gate") or [["", "The %s page could not be read." % GATE_TAB]]:
        out.append(pad(r))
    out += [pad([]), pad(["How to read: 'Chance up' is how often names in the same market, market state and trend bucket "
                          "finished higher 21 bars later in the past year. The range assumes no drift. The shadow score "
                          "is an equal-weight challenger (analyst-target upside, price trend, low risk; Tadawul: trend "
                          "only), minus 5 per missing core field. Sources: BigQuery tfb_archive. Not investment advice."])]
    return out


# ----------------------------------------------------------------------------- #
# SQL (SELECT only)
# ----------------------------------------------------------------------------- #
def _base(ds: str, extra: str = "") -> str:
    return (
        "b AS (SELECT symbol, CASE WHEN symbol LIKE '%.SR' THEN 'SR' WHEN symbol LIKE '%.US' THEN 'US' ELSE 'OTHER' END m, "
        "date, close, volume, COUNT(*) OVER (PARTITION BY symbol) nb, ROW_NUMBER() OVER w rn, LAG(close,1) OVER w c1, "
        "LAG(close,21) OVER w c21, LAG(close,252) OVER w c252, LEAD(close,21) OVER w f21, "
        "MAX(high) OVER (w ROWS BETWEEN 251 PRECEDING AND CURRENT ROW) hi252, "
        "AVG(close) OVER (w ROWS BETWEEN 49 PRECEDING AND CURRENT ROW) sma50, "
        "AVG(close) OVER (w ROWS BETWEEN 199 PRECEDING AND CURRENT ROW) sma200, "
        "AVG(volume) OVER (w ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) v5, "
        "AVG(volume) OVER (w ROWS BETWEEN 59 PRECEDING AND CURRENT ROW) v60 "
        "FROM `{DS}.v_symbol_candles` WHERE close>0 {EXTRA} QUALIFY nb>=250 WINDOW w AS (PARTITION BY symbol ORDER BY date))"
    ).replace("{DS}", ds).replace("{EXTRA}", extra)


def sql_state(ds: str) -> str:
    return (
        "WITH " + _base(ds, "AND (symbol LIKE '%.SR' OR symbol LIKE '%.US')") + ", "
        "br AS (SELECT m, date, AVG(IF(close>sma50,1,0)) above50, AVG(IF(close>sma200,1,0)) above200, COUNT(*) n "
        "FROM b WHERE rn>=200 GROUP BY 1,2 HAVING n>=150), "
        "k AS (SELECT b.m, b.date, f21/close-1 fwd, PERCENT_RANK() OVER (PARTITION BY b.m,b.date ORDER BY c21/c252) pmom, "
        "PERCENT_RANK() OVER (PARTITION BY b.m,b.date ORDER BY close/hi252) phi, br.above50 FROM b JOIN br USING (m,date) "
        "WHERE rn>=253 AND f21 IS NOT NULL AND EXTRACT(DAYOFWEEK FROM b.date)=4 AND ABS(f21/close-1)<0.8), "
        "g AS (SELECT m, date, fwd, CASE WHEN above50>=0.6 THEN 'BROAD' WHEN above50>=0.4 THEN 'MIXED' ELSE 'WASHED_OUT' END state, "
        "CASE WHEN pmom>=0.8 AND phi>=0.6 THEN 'STRONG' WHEN pmom<=0.2 THEN 'WEAK' ELSE 'MIDDLE' END bucket FROM k) "
        "SELECT 'HIST' kind, m, state, bucket, COUNT(DISTINCT date) weeks, COUNT(*) n, AVG(IF(fwd>0,1,0)) up, AVG(fwd) ret, "
        "CAST(NULL AS STRING) date FROM g GROUP BY 2,3,4 "
        "UNION ALL SELECT 'NOW', m, CAST(NULL AS STRING), CAST(NULL AS STRING), NULL, n, above50, above200, CAST(date AS STRING) "
        "FROM br QUALIFY ROW_NUMBER() OVER (PARTITION BY m ORDER BY date DESC)=1")


def sql_factors(ds: str) -> str:
    return (
        "WITH " + _base(ds) + ", "
        "s AS (SELECT *, STDDEV(SAFE_DIVIDE(close,c1)-1) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN 59 PRECEDING AND CURRENT ROW) vol60 FROM b), "
        "k AS (SELECT m, date, f21/close-1 fwd, c21/c252-1 mom12_1, close/c21-1 ret1m, close/hi252 hi52, close/sma200-1 vs200, "
        "-vol60 lowvol, v5/NULLIF(v60,0) volsurge FROM s WHERE rn>=253 AND f21 IS NOT NULL AND EXTRACT(DAYOFWEEK FROM date)=4 "
        "AND ABS(f21/close-1)<0.8 AND v60>0), "
        "u AS (SELECT m, date, fwd, f.name feat, f.val FROM k, UNNEST([STRUCT('mom12_1' AS name, mom12_1 AS val),('hi52',hi52),"
        "('vs200',vs200),('lowvol',lowvol),('ret1m',ret1m),('volsurge',volsurge)]) f WHERE f.val IS NOT NULL), "
        "p AS (SELECT m, date, feat, fwd, PERCENT_RANK() OVER (PARTITION BY m,date,feat ORDER BY val) pv, "
        "PERCENT_RANK() OVER (PARTITION BY m,date,feat ORDER BY fwd) pf, AVG(fwd) OVER (PARTITION BY m,date,feat) mk FROM u), "
        "d AS (SELECT m, date, feat, COUNT(*) n, CORR(pv,pf) ic, AVG(IF(pv>=0.8,IF(fwd>0,1,0),NULL)) top_up, "
        "AVG(IF(pv>=0.8,IF(fwd>mk,1,0),NULL)) top_beat, AVG(IF(fwd>0,1,0)) all_up FROM p GROUP BY 1,2,3 HAVING n>=100) "
        "SELECT m, feat, COUNT(*) weeks, AVG(ic) ic, AVG(ic)/NULLIF(STDDEV(ic),0)*SQRT(COUNT(*)/4) t, AVG(top_up) top_up, "
        "AVG(top_beat) top_beat, AVG(all_up) all_up FROM d GROUP BY 1,2 ORDER BY 1, ic DESC")


def clean_symbols(symbols: Sequence[Any]) -> List[str]:
    out: List[str] = []
    for s in symbols:
        t = text(s).upper()
        if _SYM_RE.match(t) and t not in out:
            out.append(t)
    return out[:60]


def sql_names(ds: str, symbols: Sequence[Any]) -> str:
    lst = ",".join("'%s'" % s for s in clean_symbols(symbols))
    return (
        "WITH " + _base(ds) + ", "
        "r AS (SELECT *, STDDEV(SAFE_DIVIDE(close,c1)-1) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN 59 PRECEDING AND CURRENT ROW) vol60 FROM b), "
        "f AS (SELECT symbol, close, vol60, PERCENT_RANK() OVER (PARTITION BY m ORDER BY c21/c252) pmom, "
        "PERCENT_RANK() OVER (PARTITION BY m ORDER BY close/hi252) phi, PERCENT_RANK() OVER (PARTITION BY m ORDER BY close/sma200) p200 "
        "FROM r WHERE rn=nb AND rn>=253 AND date>=DATE_SUB(CURRENT_DATE(), INTERVAL 10 DAY)), "
        "sg0 AS (SELECT symbol, signal_date d, MAX(IF(investability='INVESTABLE',1,0)) inv, AVG(overall_score) sc, "
        "AVG(risk_score) rk, AVG(price) px, AVG(target_price) tp FROM `{DS}.v_signal_history` "
        "WHERE signal_date>=DATE_SUB(CURRENT_DATE(), INTERVAL 14 DAY) GROUP BY 1,2), "
        "sg AS (SELECT symbol, IF(d=MAX(d) OVER (), inv, 0) inv, sc, rk, px, tp FROM sg0 "
        "QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY d DESC)=1), "
        "u AS (SELECT symbol, ANY_VALUE(name) name, MAX(IF(pe_ttm IS NULL,0,1)) has_pe, MAX(IF(revenue_growth_yoy_pct IS NULL,0,1)) has_g, "
        "MAX(IF(free_cash_flow_ttm IS NULL,0,1)) has_fcf, MAX(IF(target_price IS NULL,0,1)) has_tp, MAX(target_upside_pct) up_pct "
        "FROM `{DS}.v_universe_latest` GROUP BY 1), "
        "uu AS (SELECT symbol, PERCENT_RANK() OVER (PARTITION BY symbol LIKE '%.SR' ORDER BY up_pct) pup FROM u "
        "WHERE has_tp=1 AND up_pct BETWEEN -80 AND 300), "
        "x AS (SELECT symbol FROM sg WHERE inv=1 UNION DISTINCT SELECT s FROM UNNEST(ARRAY<STRING>[{LIST}]) s) "
        "SELECT x.symbol, u.name, sg.inv, sg.sc, sg.rk, sg.px, sg.tp, f.close, f.vol60, f.pmom, f.phi, f.p200, uu.pup, "
        "u.has_pe, u.has_g, u.has_fcf, u.has_tp FROM x LEFT JOIN sg USING (symbol) LEFT JOIN f USING (symbol) "
        "LEFT JOIN u USING (symbol) LEFT JOIN uu USING (symbol)"
    ).replace("{DS}", ds).replace("{LIST}", lst)


def sql_sr_shadow(ds: str, top: int = 10) -> str:
    """The `top` Tadawul names by price trend (the mean of three ranks) on their latest bar."""
    return (
        "WITH " + _base(ds, "AND symbol LIKE '%.SR'") + ", "
        "r AS (SELECT *, STDDEV(SAFE_DIVIDE(close,c1)-1) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN 59 PRECEDING AND CURRENT ROW) vol60 FROM b), "
        "f AS (SELECT symbol, close, vol60, PERCENT_RANK() OVER (ORDER BY c21/c252) pmom, PERCENT_RANK() OVER (ORDER BY close/hi252) phi, "
        "PERCENT_RANK() OVER (ORDER BY close/sma200) p200 FROM r WHERE rn=nb AND rn>=253 AND date>=DATE_SUB(CURRENT_DATE(), INTERVAL 10 DAY)), "
        "u AS (SELECT symbol, ANY_VALUE(name) name FROM `{DS}.v_universe_latest` WHERE symbol LIKE '%.SR' GROUP BY 1) "
        "SELECT f.symbol, u.name, f.close, f.vol60, f.pmom, f.phi, f.p200 FROM f LEFT JOIN u USING (symbol) "
        "ORDER BY (f.pmom+f.phi+f.p200) DESC, f.symbol LIMIT {TOP}"
    ).replace("{DS}", ds).replace("{TOP}", str(max(1, min(50, int(top)))))


def sql_stability(ds: str, enter: float, leave: float) -> str:
    return (
        "WITH s AS (SELECT symbol, signal_date d, MAX(IF(investability='INVESTABLE',1,0)) inv, "
        "MAX(IF(investability='BLOCKED',1,0)) blk, AVG(overall_score) sc FROM `%s.v_signal_history` "
        "WHERE signal_date>=DATE_SUB(CURRENT_DATE(), INTERVAL 90 DAY) AND NOT symbol LIKE '%%.SR' GROUP BY 1,2), "
        "e AS (SELECT *, CASE WHEN blk=1 OR sc<%s THEN 0 WHEN inv=1 AND sc>=%s THEN 1 END ev FROM s), "
        "h AS (SELECT *, IFNULL(LAST_VALUE(ev IGNORE NULLS) OVER (PARTITION BY symbol ORDER BY d ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),0) hb FROM e), "
        "j AS (SELECT *, LEAD(inv) OVER w n_inv, LEAD(hb) OVER w n_hb FROM h WINDOW w AS (PARTITION BY symbol ORDER BY d)), "
        "u AS (SELECT 'Current label' rule, inv x, n_inv nx, d FROM j WHERE d>=DATE_SUB(CURRENT_DATE(), INTERVAL 60 DAY) "
        "UNION ALL SELECT 'Two-level: enter %s, leave below %s', hb, n_hb, d FROM j WHERE d>=DATE_SUB(CURRENT_DATE(), INTERVAL 60 DAY)) "
        "SELECT rule, COUNTIF(x=1) name_days, SAFE_DIVIDE(COUNTIF(x=1 AND nx=1), COUNTIF(x=1 AND nx IS NOT NULL)) kept, "
        "COUNTIF(x=1 AND nx=0) drops, SAFE_DIVIDE(COUNTIF(x=1), COUNT(DISTINCT d)) per_day FROM u GROUP BY 1 ORDER BY 1"
        % (ds, _n(leave), _n(enter), _n(enter), _n(leave)))


def _n(v: float) -> str:
    return ("%g" % float(v))


# ----------------------------------------------------------------------------- #
# BigQuery (REST, read-only)
# ----------------------------------------------------------------------------- #
def parse_result(payload: Dict[str, Any]) -> List[Dict[str, Any]]:
    fields = [text(f.get("name")) for f in ((payload.get("schema") or {}).get("fields") or [])]
    out: List[Dict[str, Any]] = []
    for row in payload.get("rows") or []:
        vals = [c.get("v") if isinstance(c, dict) else None for c in (row.get("f") or [])]
        out.append({fields[i]: (vals[i] if i < len(vals) else None) for i in range(len(fields))})
    return out


BQ_RETRY_WAITS = (15.0, 45.0)   # 1.2.2: seconds before each new try of a SELECT that got no answer
_BQ_PASSING_HTTP = ("429", "500", "502", "503", "504")
_BQ_LOST_NAMES = ("ReadTimeout", "ConnectTimeout", "Timeout", "ReadTimeoutError", "ConnectionError",
                  "ChunkedEncodingError", "ProtocolError", "RemoteDisconnected")


def bq_passing_fault(e: BaseException) -> bool:
    """1.2.2 PURE: True for a fault that can pass by itself - a call that got no answer, a dropped connection, or
    BigQuery's HTTP 429/500/502/503/504 (this module's own "(HTTP nnn)" wording). Never a refused query, another
    4xx, or a query that did not finish inside its own wait."""
    if isinstance(e, (TimeoutError, ConnectionError)) or type(e).__name__ in _BQ_LOST_NAMES:
        return True
    m = re.search(r"\(HTTP (\d{3})\)", "%s" % (e,))
    return bool(m and m.group(1) in _BQ_PASSING_HTTP)


def bq_query(session: Any, project: str, location: str, sql: str, wait_s: float = 300.0, sleep=time.sleep) -> List[Dict[str, Any]]:
    """Run one SELECT and return its rows as dicts. Raises RuntimeError on any refusal or timeout. 1.2.2: a
    passing fault (bq_passing_fault) is asked again after BQ_RETRY_WAITS, two more tries at most; a SELECT reads
    only, so asking again changes nothing."""
    if not re.match(r"^\s*(WITH|SELECT)\b", sql, re.I) or re.search(r"\b(INSERT|UPDATE|DELETE|MERGE|CREATE|DROP|ALTER|TRUNCATE)\b", sql, re.I):
        raise RuntimeError("only a SELECT may run here")
    tries = 0
    while True:
        try:
            return _bq_query_once(session, project, location, sql, wait_s, sleep)
        except Exception as e:  # noqa: BLE001 - raised again unless it is a passing fault and tries remain
            if tries >= len(BQ_RETRY_WAITS) or not bq_passing_fault(e):
                raise
            wait = BQ_RETRY_WAITS[tries]
            tries += 1
            http = re.search(r"\(HTTP (\d{3})\)", "%s" % (e,))
            _out("BigQuery: %s - waiting %d s, then try %d of %d" % (
                ("HTTP %s" % http.group(1)) if http else type(e).__name__, wait, tries + 1, len(BQ_RETRY_WAITS) + 1))
            sleep(wait)


def _bq_query_once(session: Any, project: str, location: str, sql: str, wait_s: float, sleep) -> List[Dict[str, Any]]:
    """One try of bq_query (the 1.2.1 body, unchanged)."""
    resp = session.post("%s/projects/%s/queries" % (BQ_API, project), timeout=120,
                        json={"query": sql, "useLegacySql": False, "location": location, "timeoutMs": 50000,
                              "maxResults": 5000})
    if getattr(resp, "status_code", 500) != 200:
        raise RuntimeError("BigQuery refused the query (HTTP %s): %s" % (getattr(resp, "status_code", "?"), text(getattr(resp, "text", ""))[:300]))
    payload = resp.json()
    end = time.monotonic() + wait_s
    while not payload.get("jobComplete"):
        if time.monotonic() > end:
            raise RuntimeError("BigQuery did not finish the query in %d s" % wait_s)
        sleep(2)
        ref = payload.get("jobReference") or {}
        resp = session.get("%s/projects/%s/queries/%s?location=%s&timeoutMs=50000&maxResults=5000"
                           % (BQ_API, project, ref.get("jobId"), ref.get("location") or location), timeout=120)
        if getattr(resp, "status_code", 500) != 200:
            raise RuntimeError("BigQuery refused the result read (HTTP %s)" % getattr(resp, "status_code", "?"))
        payload = resp.json()
    return parse_result(payload)


def collect(session: Any, project: str, dataset: str, location: str, picks: Sequence[str], k: Dict[str, float],
            query=bq_query) -> Dict[str, Any]:
    ds = "%s.%s" % (project, dataset)
    st = query(session, project, location, sql_state(ds))
    cells = history_cells([r for r in st if text(r.get("kind")) == "HIST"])
    states, now_state = [], {}
    for r in sorted((r for r in st if text(r.get("kind")) == "NOW"), key=lambda r: text(r.get("m")), reverse=True):
        m, a50 = text(r.get("m")), num(r.get("up"))
        state = state_of(a50)
        now_state[m] = state
        allc, strong = cells.get((m, state, "ALL")), cells.get((m, state, "STRONG"))
        thin = (not allc) or allc["weeks"] < k["min_weeks"]
        states.append({"m": m, "date": text(r.get("date")), "above50": a50, "above200": num(r.get("ret")), "state": state,
                       "all_up": allc["up"] if allc else None, "all_ret": allc["ret"] if allc else None,
                       "strong_up": strong["up"] if strong else None, "weeks": allc["weeks"] if allc else 0,
                       "reading": "seen in too few weeks to read" if thin else ""})
    names = name_rows(query(session, project, location, sql_names(ds, picks)), now_state, cells, picks, k["min_weeks"])
    factors = [{"m": text(r.get("m")), "feat": text(r.get("feat")), "weeks": num(r.get("weeks")), "ic": num(r.get("ic")),
                "t": num(r.get("t")), "top_up": num(r.get("top_up")), "top_beat": num(r.get("top_beat")),
                "all_up": num(r.get("all_up"))} for r in query(session, project, location, sql_factors(ds))]
    stability = [{"rule": text(r.get("rule")), "name_days": num(r.get("name_days")), "kept": num(r.get("kept")),
                  "drops": num(r.get("drops")), "per_day": num(r.get("per_day"))}
                 for r in query(session, project, location, sql_stability(ds, k["enter"], k["leave"]))]
    sr_state = now_state.get("SR", "")
    sr_shadow: List[Dict[str, Any]] = []
    for r in query(session, project, location, sql_sr_shadow(ds)):
        tr = trend_rank(r)
        chance, basis = chance_up(cells, "SR", sr_state, bucket_of(num(r.get("pmom")), num(r.get("phi"))), k["min_weeks"]) \
            if sr_state else (None, "no market state for this market")
        lo, hi = price_range(num(r.get("close")), num(r.get("vol60")))
        sr_shadow.append({"symbol": text(r.get("symbol")).upper(), "name": text(r.get("name")), "trend": tr,
                          "shadow": round(tr * 100.0, 1) if tr is not None else None, "chance": chance, "basis": basis,
                          "close": num(r.get("close")), "lo": lo, "hi": hi})
    return {"states": states, "names": names, "factors": factors, "stability": stability, "sr_shadow": sr_shadow,
            "now_state": now_state}


def plan_picks(values: Sequence[Sequence[Any]], today: _dt.date) -> List[str]:
    """Symbols of the latest plan day's PICK rows in the Daily Plan ledger (at most 7 days old)."""
    rows = [list(r) for r in values if r]
    if not rows:
        return []
    hdr = [text(c) for c in rows[0]]
    if not {"Plan Date", "Kind", "Symbol"} <= set(hdr):
        return []
    di, ki, si = hdr.index("Plan Date"), hdr.index("Kind"), hdr.index("Symbol")
    days = sorted({text(r[di]) for r in rows[1:] if len(r) > max(di, ki, si) and text(r[di])})
    if not days:
        return []
    last = days[-1]
    try:
        if (today - _dt.date.fromisoformat(last[:10])).days > 7:
            return []
    except ValueError:
        return []
    return clean_symbols(r[si] for r in rows[1:] if len(r) > max(di, ki, si) and text(r[di]) == last and text(r[ki]) == "PICK")


FRESH_MIN_NAMES = 200     # 1.3.0: names with a bar that make a date "a session in the archive" (the board needs 150)
FRESH_DAYS = 14           # 1.3.0: how far back the question looks; the source table is partitioned by date


def sql_last_session(ds: str) -> str:
    """1.3.0: one row a market - the last date on which FRESH_MIN_NAMES or more of its names have a bar. It reads
    the date-partitioned source table of v_symbol_candles for the last FRESH_DAYS days only."""
    return (
        "SELECT m, CAST(MAX(date) AS STRING) d FROM (SELECT CASE WHEN symbol LIKE '%.SR' THEN 'SR' ELSE 'US' END m, "
        "date, COUNT(DISTINCT symbol) n FROM `{DS}.symbol_bars_daily` WHERE close>0 "
        "AND date >= DATE_SUB(CURRENT_DATE(), INTERVAL {DAYS} DAY) AND (symbol LIKE '%.SR' OR symbol LIKE '%.US') "
        "GROUP BY 1, 2 HAVING n >= {N}) GROUP BY m"
    ).replace("{DS}", ds).replace("{DAYS}", str(FRESH_DAYS)).replace("{N}", str(FRESH_MIN_NAMES))


_DAY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def page_bars(values: Sequence[Sequence[Any]]) -> Dict[str, str]:
    """1.3.0 PURE: the board's own "Bars to" date per market code, read from its MARKET STATE table (the rows under
    the header "Market | Bars to"). {} when the page has no such table."""
    code = dict((v, k) for k, v in MARKET_TEXT.items())
    rows, out = [list(r) for r in values], {}
    for i, r in enumerate(rows):
        if len(r) >= 2 and text(r[0]) == "Market" and text(r[1]) == "Bars to":
            for q in rows[i + 1:]:
                if not q or not text(q[0]):
                    break
                day = text(q[1]) if len(q) > 1 else ""
                if text(q[0]) in code and _DAY_RE.match(day):
                    out[code[text(q[0])]] = day
            break
    return out


ARCHIVE_LINE = "Archive sessions seen: "     # 1.3.0: the page's third row, written by a rebuild made for a session


def seen_line(seen: Dict[str, str]) -> str:
    """1.3.0 PURE: the page's third row for the sessions the archive has shown, '' when there is none."""
    parts = ["%s %s" % (MARKET_TEXT.get(m, m), seen[m]) for m in sorted(seen, key=lambda k: MARKET_TEXT.get(k, k))
             if _DAY_RE.match(text(seen[m]))]
    return (ARCHIVE_LINE + " · ".join(parts)) if parts else ""


def page_seen(values: Sequence[Sequence[Any]]) -> Dict[str, str]:
    """1.3.0 PURE: the sessions an earlier rebuild was made for, read back from the page's top rows. {} when the
    page has no such row."""
    code = dict((v, k) for k, v in MARKET_TEXT.items())
    out: Dict[str, str] = {}
    for r in list(values)[:12]:
        c = text(r[0]) if r else ""
        if c.startswith(ARCHIVE_LINE):
            for part in c[len(ARCHIVE_LINE):].split(" · "):
                name, _, day = part.strip().rpartition(" ")
                if name in code and _DAY_RE.match(day):
                    out[code[name]] = day
            break
    return out


def later_of(a: Dict[str, str], b: Dict[str, str]) -> Dict[str, str]:
    """1.3.0 PURE: per market, the later of two dates (ISO dates compare as text)."""
    out = dict(a)
    for m, day in b.items():
        if day > out.get(m, ""):
            out[m] = day
    return out


def newer_sessions(page: Dict[str, str], archive: Sequence[Dict[str, Any]]) -> List[str]:
    """1.3.0 PURE: the markets whose last session in the archive is later than the page's "Bars to", in words. A
    market the page does not show, or a date that does not read, is never newer."""
    out = []
    for r in archive or []:
        m, day = text(r.get("m")), text(r.get("d"))
        if m in page and _DAY_RE.match(day) and day > page[m]:
            out.append("%s %s (the board: %s)" % (MARKET_TEXT.get(m, m), day, page[m]))
    return sorted(out)


def board_age_h(values: Sequence[Sequence[Any]], now: _dt.datetime) -> Optional[float]:
    """Hours since the 'Built YYYY-MM-DD HH:MM Riyadh' stamp in the board's top rows; None when there is none."""
    for r in list(values)[:3]:
        for c in r:
            m = re.search(r"Built (\d{4})-(\d{2})-(\d{2}) (\d{2}):(\d{2}) Riyadh", text(c))
            if m:
                try:
                    built = _dt.datetime(*[int(x) for x in m.groups()], tzinfo=RIYADH)
                except ValueError:
                    return None
                return (now - built).total_seconds() / 3600.0
    return None


def fresh_reason(head: Sequence[Sequence[Any]], age_h: float, ask) -> Dict[str, Any]:
    """1.3.0: inside the gap, is there a newer session to rebuild for? `ask()` runs sql_last_session and returns its
    rows; it is called only when the board is TFB_EVIDENCE_FRESH_MIN_H old or more and its page shows a "Bars to"
    date. Returns rebuild (bool), asked (the archive was queried) and words for the log. Never raises: a question
    the archive does not answer leaves the board as the gap would."""
    floor = _env_num("TFB_EVIDENCE_FRESH_MIN_H", 1, 0, 48)
    seen = page_seen(head)
    page = later_of(page_bars(head), seen)          # what the board shows, or was already rebuilt for
    if age_h < floor:
        return {"rebuild": False, "asked": False, "words": "", "seen": seen}
    if not page:
        return {"rebuild": False, "asked": False, "words": "; its page shows no bars date to compare", "seen": seen}
    try:
        rows = list(ask() or [])
        newer = newer_sessions(page, rows)
    except Exception as e:  # noqa: BLE001 - the gap's own answer stands
        return {"rebuild": False, "asked": True, "seen": seen,
                "words": "; the archive did not say whether a newer session is in (%s)" % type(e).__name__}
    if not newer:
        return {"rebuild": False, "asked": True, "words": "; no newer session in the archive", "seen": seen}
    shown = dict((text(r.get("m")), text(r.get("d"))) for r in rows
                 if text(r.get("m")) in MARKET_TEXT and _DAY_RE.match(text(r.get("d"))))
    return {"rebuild": True, "asked": True, "words": "; ".join(newer), "seen": later_of(seen, shown)}


def gate_rows(values: Sequence[Sequence[Any]], limit: int = 8, width: int = 8) -> List[List[str]]:
    """The first `limit` non-empty rows of the learning-gate page, as text, `width` cells each (a copy, not a reading)."""
    out: List[List[str]] = []
    for r in values or []:
        cells = [text(c)[:160] for c in list(r)[:width]]
        if any(cells):
            out.append(cells)
        if len(out) >= limit:
            break
    return out


def log_rows(data: Dict[str, Any], day: str) -> List[List[Any]]:
    """Today's ledger rows: every name of section 2 (PICK / INVESTABLE) and every row of the Tadawul shadow list."""
    state = data.get("now_state") or {}
    out: List[List[Any]] = []

    def row(d: Dict[str, Any], kind: str, label: str, score: Any) -> List[Any]:
        m = market_of(d["symbol"])
        v = lambda x, nd=4: "" if x is None else round(float(x), nd)   # noqa: E731
        return [day, d["symbol"], m, kind, label, v(score, 1), v(d.get("shadow"), 1), v(d.get("chance")), d.get("basis", ""),
                v(d.get("close")), v(d.get("lo")), v(d.get("hi")), state.get(m, ""), v(d.get("trend")), __version__]
    for d in data.get("names") or []:
        out.append(row(d, "PICK" if d["pick"] else "INVESTABLE", d["label"], d.get("score")))
    seen = {r[1] for r in out}
    for d in data.get("sr_shadow") or []:
        if d["symbol"] not in seen:
            out.append(row(d, "SR_SHADOW", "", None))
    return out


def merge_log(existing: Sequence[Sequence[Any]], new_rows: Sequence[Sequence[Any]], day: str) -> List[List[Any]]:
    """The ledger with `day` replaced by new_rows: header first, oldest rows dropped past LOG_MAX_ROWS."""
    keep: List[List[Any]] = []
    for r in list(existing)[1:] if existing and [text(c) for c in existing[0]][:2] == LOG_HEADERS[:2] else []:
        if r and text(r[0]) and text(r[0]) != day:
            keep.append((list(r) + [""] * len(LOG_HEADERS))[:len(LOG_HEADERS)])
    body = (keep + [list(r) for r in new_rows])[-LOG_MAX_ROWS:]
    return [list(LOG_HEADERS)] + body


# ----------------------------------------------------------------------------- #
def run_once(dry_run: bool, book=None, session=None, now: Optional[_dt.datetime] = None, query=bq_query) -> int:
    now = now or _dt.datetime.now(UTC)
    if not enabled():
        _out("TFB_EVIDENCE is off: nothing read, nothing written")
        return 0
    project, dataset = _env("TFB_BQ_PROJECT"), _env("TFB_BQ_DATASET", "tfb_archive")
    if not _ID_RE.match(project) or not _ID_RE.match(dataset):
        _out("ERROR: TFB_BQ_PROJECT / TFB_BQ_DATASET missing or malformed; nothing written")
        return 2
    k = {"enter": _env_num("TFB_EVIDENCE_ENTER", 72, 0, 100), "leave": _env_num("TFB_EVIDENCE_EXIT", 67, 0, 100),
         "min_weeks": _env_num("TFB_EVIDENCE_MIN_WEEKS", 4, 1, 52)}
    try:
        if book is None:
            from scripts.run_calendar_sync import _open_book  # noqa: PLC0415
            book = _open_book()
        if session is None:
            from scripts.archive_to_bigquery import make_session  # noqa: PLC0415
            session = make_session()
        from scripts.daily_plan import _read as _raw_read, write_grid  # noqa: PLC0415
        from scripts.sheets_quota import call as _quota_call  # noqa: PLC0415

        def _read(b, tab, rng):                                     # 1.2.1: a quota answer is waited out
            return _quota_call(lambda: _raw_read(b, tab, rng), _SLEEP, _out, "reading %s" % tab)
        gap = _env_num("TFB_EVIDENCE_MIN_GAP_H", 0, 0, 48)
        head = _read(book, TAB, "A1:B12") if gap > 0 else []        # 1.3.0: the stamp and the MARKET STATE rows
        age = board_age_h(head, now) if gap > 0 else None
        seen = page_seen(head)                                      # 1.3.0: carried forward by a build on a follow-run
        if gap > 0 and age is not None and 0 <= age < gap:
            why = fresh_reason(head, age, lambda: query(session, project, _env("TFB_BQ_LOCATION", "US"),
                                                        sql_last_session("%s.%s" % (project, dataset))))
            if not why["rebuild"]:
                _out("the board was built %.1f h ago (under the %g h gap)%s: nothing %swritten" % (
                    age, gap, why["words"], "" if why["asked"] else "queried, nothing "))
                return 0
            _out("the board was built %.1f h ago (under the %g h gap) and the archive holds a newer session - %s: "
                 "rebuilding" % (age, gap, why["words"]))
            seen = why["seen"]
        picks = plan_picks(_read(book, PLAN_LEDGER_TAB, "A1:Z2100"), now.astimezone(RIYADH).date())
        data = collect(session, project, dataset, _env("TFB_BQ_LOCATION", "US"), picks, k, query=query)
        data["gate"] = gate_rows(_read(book, GATE_TAB, "A1:H40"))
        data["archive_line"] = seen_line(seen)                      # 1.3.0: '' unless a rebuild was made for a session
        day = now.astimezone(RIYADH).strftime("%Y-%m-%d")
        ledger = merge_log(_read(book, LOG_TAB, "A1:O%d" % (LOG_MAX_ROWS + 50)), log_rows(data, day), day)
    except Exception as e:  # noqa: BLE001 - one page; a failed read leaves the previous page in place
        _out("ERROR: %s: %s; nothing written" % (type(e).__name__, text(e)[:300]))
        return 2
    for s in data["states"]:
        _out("STATE %-7s %s above-50d %s -> %s | after this state: all up %s, strong-trend up %s (%s weeks)" % (
            MARKET_TEXT.get(s["m"], s["m"]), s["date"], pct(s["above50"]), STATE_TEXT.get(s["state"], "?"),
            pct(s["all_up"]), pct(s["strong_up"]), fmt(s["weeks"], 0)))
    detail = log_detail()                                           # 1.3.1: a public log counts, it does not list
    if not detail:
        picks_n = sum(1 for d in data["names"] if d.get("pick"))
        _out("NAMES %d on the board: %d of today's plan, %d by shadow score" % (
            len(data["names"]), picks_n, len(data["names"]) - picks_n))
    for d in data["names"][:25] if detail else []:
        _out("NAME %-9s %s engine %s shadow %s chance-up %s range %s-%s | %s" % (
            d["symbol"], "PICK" if d["pick"] else "    ", fmt(d["score"], 1) or "-", fmt(d["shadow"], 1) or "-",
            pct(d["chance"]) or "-", fmt(d["lo"]) or "-", fmt(d["hi"]) or "-", d["shadow_why"]))
    for f in data["factors"]:
        if edge_reading(f["t"], f["ic"]) in ("edge", "works in reverse"):
            _out("EDGE %-7s %-28s corr %s t %s" % (MARKET_TEXT.get(f["m"], f["m"]), FACTOR_TEXT.get(f["feat"], f["feat"]),
                                                   fmt(f["ic"], 3), fmt(f["t"], 2)))
    for s in data["stability"]:
        _out("STABILITY %-40s kept %s drops %s names/day %s" % (s["rule"], pct(s["kept"]), fmt(s["drops"], 0), fmt(s["per_day"], 1)))
    if not detail:
        _out("SR-SHADOW %d name(s)" % len(data["sr_shadow"]))
    for d in data["sr_shadow"] if detail else []:
        _out("SR-SHADOW %-8s trend %s chance-up %s close %s" % (d["symbol"], pct(d["trend"], 0), pct(d["chance"]) or "-",
                                                             fmt(d["close"]) or "-"))
    rows = page_rows(data, now.astimezone(RIYADH).strftime("%Y-%m-%d %H:%M"))
    if dry_run:
        _out("dry run: %d page row(s) computed, nothing written" % len(rows))
        return 0
    write_grid(book, TAB, rows, WIDTH, 120)
    write_grid(book, LOG_TAB, ledger, len(LOG_HEADERS), 200)
    _out("wrote the %s page (%d rows: %d market(s), %d name(s), %d factor row(s), %d Saudi shadow name(s)) and %d "
         "ledger row(s) in %s" % (TAB, len(rows), len(data["states"]), len(data["names"]), len(data["factors"]),
                                  len(data["sr_shadow"]), len(ledger) - 1, LOG_TAB))
    return 0


def main(argv: Optional[Sequence[str]] = None, **kw) -> int:
    ap = argparse.ArgumentParser(description="TFB Evidence Board (read-only analysis page)")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(list(argv) if argv is not None else None)
    return run_once(a.dry_run, **kw)


if __name__ == "__main__":
    sys.exit(main())
