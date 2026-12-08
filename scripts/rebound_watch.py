#!/usr/bin/env python3
"""
scripts/rebound_watch.py
================================================================================
TFB Rebound Watch - the US names that fell hard and that analysts still see well above the price (observe only)
--------------------------------------------------------------------------------
v1.3.0 (2026-12-08) [EARN-UNKNOWN] a name whose own last report was not read is left out
  WHY: the outside review's second round of 8 Dec (CG-21): 1.2.1 reads the last-report calendar as not read only when
       it dated under a quarter of the names. Above that, a single name the calendar gave no date for carried no
       report date and passed the fresh-report check as if it had not reported - "not known" read as "no report".
  WHAT: TFB_REBOUND_EARN_UNKNOWN keep (the code's default = 1.2.1) | out (the workflow). With out and the check on, a
       name the last-report read gave no date for (any age in its 100 days; nearly every US name reports once a
       quarter) reads "fresh report (its last report was not read)" and is left out. The log counts them; the page
       names the rule. A list whose calendar is not read at all is 1.2.1's case, unchanged.
v1.2.1 (2026-12-08) [EARN-DROP] an unread last-report calendar leaves the names out
  WHY: the outside review of 8 Dec (CG-10): when the last-report read fails, no name has a report date, so the
       fresh-report check has nothing to test and every name passes - an outage reads as "no recent report".
  WHAT: with the check on, the last-report read counts as not read when it raises, or when it gives a date (any age
       in its 100 days) for under a quarter of the names (EARN_COVERAGE, as for the next dates: nearly every US name
       reports once a quarter). Every name then reads "fresh report (the last reports were not read)" and is left
       out: the list feeds a buy, so an unread case is not passed. The log says so, with counts only.
v1.2.0 (2026-12-08) [EARN-DROP]
  WHY: owner, 8 Dec 2026 09:51 Riyadh: "morning sessions review ... check errors in system wrong analysis". The day's
       Daily Plan took its one pick from this list's first place: a name that had reported on 1 Dec and fallen 19 % the
       next session on the report (net new customers the fewest in two years, the next quarter's growth guided lower),
       then 5 % more. Its analyst target on the page was 443 on every day from 3 to 8 Dec, while the consensus read
       elsewhere had moved to about 416 - targets are revised days after a report - so the list's ranking signal, the
       analysts' upside, was at its least reliable exactly there. The plan's own measurement (v_target_revision, 7 Dec)
       found no edge for a target that was cut or left unchanged; the edge sat with targets raised in the last 14 days.
  WHAT: a name whose last report (the EODHD calendar, read as in 1.1.0) is TFB_REBOUND_EARN_DROP_D (20) days old or
       less is checked against the last daily close before that report (EODHD daily bars). A price TFB_REBOUND_EARN_
       DROP_PCT (10) % or more under that close leaves the name out: "fresh report drop (fell N % since the report of
       YYYY-MM-DD)". A name in that window whose close could not be read is left out too ("fresh report (...not
       read)"): the list feeds a buy, so an unread case is not passed. A run given its own calendar reads only what it
       is given (the rule is off there unless a close reader is given), as in 1.1.0. 0 days turns the check off.
  The page names the rule and lists the names it left out. The screen, the ranking, the freeze and arm E are unchanged.
v1.1.0 (2026-12-07)
  WHY: owner, 7 Dec 15:06 Riyadh (in Arabic): apply the proposed updates to the live system now; no purchase or sale
       without a review first. From daily_plan 1.31.0 [REBOUND] the Daily Plan reads this list while the US market is
       weak or in a shock and may buy one of its first names at half the usual size. Read that afternoon: the
       earnings check had read "unchecked" on each of the list's six days, and none of the first five names carried
       a date on five of them. The EODHD calendar lists a report only once the company has announced it, so a name
       that reported last week has no "next" date for about two months.
  [EARN-LAST] For a name with no next date, the calendar's last report is read (EARN_LOOKBACK days back). A report
       in the last TFB_REBOUND_EARN_CLEAR_D (60) days means the next one is weeks away: the name's earnings cell
       reads "reported YYYY-MM-DD", it counts as answered, and it is not left out. 0 turns the read off (= 1.0.0).
       A name with neither date stays on the list as before; the Daily Plan does not buy it.
  The page's words: it said "observe only" and "real money after four weeks"; it now says what the plan does with
       the list. The screen's other tests, the list's order, the freeze and arm E's rules are unchanged.
v1.0.0 (2026-11-29)
  WHY: owner, 29 Nov 2026 11:26 Riyadh (in Arabic): is the market's fall temporary, and if so are there names that
       fell a lot and should rise more soon? About 14 investable names out of more than 6,000 on the Global page - is
       that normal, or are there opportunities the system cannot read? The answer of 11:30: the binding gate is the
       engine's recommendation, whose score showed no edge in the scored record, and its momentum and risk tilt turns
       every fallen name into SELL or REDUCE; the one signal with a measured edge is the analysts' upside. Owner,
       11:32 (in Arabic: go ahead) - build arm E, "the rebound list", in the paper book, with a daily page, observe only.
  WHAT, once per US weekday (Riyadh Monday to Friday), on the first run of the day:
    1. read Global_Markets (only the columns below, one header read and one batch read);
    2. keep the US equities (NYSE/NASDAQ, USD) whose price data is sound (no identity or stale-price block, the row
       synced in the last TFB_REBOUND_MAX_AGE_H hours), with a market cap of at least TFB_REBOUND_MIN_MCAP_B billion
       USD, that are TFB_REBOUND_FALL_MIN to TFB_REBOUND_FALL_MAX % under their 52-week high (deeper falls are left
       out as falling knives) and whose analyst target is at least TFB_REBOUND_MIN_UPSIDE % above the price;
    3. leave out the names that report earnings within TFB_REBOUND_EARN_DAYS days (the EODHD earnings calendar for
       these names; when it answers for under a quarter of them the check reads "unchecked" and Calendar_Events, the
       workbook's own calendar, is used for the names it carries);
    4. rank by the analyst upside, at most TFB_REBOUND_PER_SECTOR names a sector, TFB_REBOUND_LIST names on the list;
       the top TFB_REBOUND_BUY of them are arm E's: the paper book (scripts/paper_book.py 1.1.0) buys them on paper
       with a DAY limit 1 % over the price, TFB_REBOUND_TICKET_SAR a name, a stop TFB_REBOUND_STOP_PCT % under it;
    5. freeze every candidate once into BigQuery rebound_watch_log (that day's partition; a later run of the same day
       changes nothing), so the list can never be redrawn with hindsight, and write the page Rebound_Watch.
     Codex on #1120, fixed before the merge: the page is read as stored numbers (the upside column is formatted as a
     percent; P1); a day on which no name passes is frozen too, by one marker row, so it is never redrawn (P2); a
     frozen day whose page was not written is rebuilt from the frozen rows, never screened again (P2).
  OBSERVE ONLY: nothing here places an order, changes a plan, a gate or a page other than its own tab. Real money only
       with the owner's approval after about four weeks of the paper record (first look in the 8 Dec review).
  LOGS: the repository's run logs are public, so the job prints counts only - never a symbol, a quantity or an amount.
  ROLLBACK: repository Variable TFB_REBOUND_WATCH=off (nothing read, nothing written).

ENV
    DEFAULT_SPREADSHEET_ID, GOOGLE_SHEETS_CREDENTIALS, TFB_BQ_PROJECT, TFB_BQ_DATASET (tfb_archive),
    TFB_BQ_LOCATION (US), EODHD_API_KEY with TFB_CALENDAR_ENABLED=1 (the earnings check), TFB_REBOUND_WATCH (on | off),
    TFB_REBOUND_MIN_MCAP_B (2), TFB_REBOUND_FALL_MIN (20), TFB_REBOUND_FALL_MAX (50), TFB_REBOUND_MIN_UPSIDE (25),
    TFB_REBOUND_EARN_DAYS (7), TFB_REBOUND_EARN_CLEAR_D (60; 0 = no last-report read), TFB_REBOUND_PER_SECTOR (2),
    TFB_REBOUND_EARN_DROP_D (20; 0 = off), TFB_REBOUND_EARN_DROP_PCT (10),
    TFB_REBOUND_LIST (20), TFB_REBOUND_BUY (3),
    TFB_REBOUND_TICKET_SAR (8000), TFB_REBOUND_STOP_PCT (8), TFB_REBOUND_MAX_AGE_H (36).
Exit: 0 frozen and written (or already frozen today, a weekend day, a dry run, switched off), 1 the page was written
      but the list was not frozen, 2 a read or the write failed.

Not a licensed financial adviser; the owner decides and executes every trade.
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
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

__version__ = "1.3.0"

UTC = _dt.timezone.utc
RIYADH = _dt.timezone(_dt.timedelta(hours=3))
TAB = "Rebound_Watch"
SOURCE_TAB = "Global_Markets"
CALENDAR_TAB = "Calendar_Events"
TABLE = "rebound_watch_log"
WIDTH = 16
USD_SAR = 3.75
US_EXCHANGE = "NYSE/NASDAQ"
COLUMNS = ("Symbol", "Name", "Asset Class", "Exchange", "Currency", "Sector", "Current Price", "52W High",
           "Market Cap", "Upside/Downside %", "Target Price", "Recommendation", "Block Reason", "Last Updated (UTC)")
NEED = ("Symbol", "Exchange", "Currency", "Current Price", "52W High", "Market Cap", "Upside/Downside %")
DATA_BLOCKS = ("identity unverified", "stale price")      # a block reason that says the price itself is not sound
EARN_COVERAGE = 0.25                                       # under this share answered, the earnings check is unchecked
EARN_LOOKAHEAD = 100                                       # days asked of the calendar (most names have a date)
EARN_LOOKBACK = 100                                        # 1.1.0 [EARN-LAST]: days back for the last report
_ID_RE = re.compile(r"^[A-Za-z0-9_\-]+$")
_SYM_RE = re.compile(r"^[A-Z0-9][A-Z0-9.\-=^]{0,19}$")
_SLEEP = time.sleep
_F = "FLOAT"
SCHEMA: List[Dict[str, str]] = [
    {"name": "plan_date", "type": "DATE", "mode": "REQUIRED", "description": "the Riyadh day the list was cut"},
    {"name": "cut_at", "type": "STRING", "mode": "REQUIRED", "description": "when it was cut, Riyadh YYYY-MM-DD HH:MM"},
    {"name": "captured_at", "type": "TIMESTAMP", "mode": "REQUIRED", "description": "when it was frozen"},
    {"name": "upside_rank", "type": "INTEGER", "mode": "REQUIRED", "description": "rank by analyst upside among the candidates"},
    {"name": "list_rank", "type": "INTEGER", "mode": "NULLABLE", "description": "place on the published list (none: left out)"},
    {"name": "arm_e", "type": "BOOLEAN", "mode": "REQUIRED", "description": "the paper book's arm E buys it"},
    {"name": "left_out", "type": "STRING", "mode": "NULLABLE", "description": "why it is not on the list"},
    {"name": "symbol", "type": "STRING", "mode": "REQUIRED", "description": "TFB symbol"},
    {"name": "name", "type": "STRING", "mode": "NULLABLE", "description": "name"},
    {"name": "sector", "type": "STRING", "mode": "NULLABLE", "description": "sector as the page has it"},
    {"name": "ccy", "type": "STRING", "mode": "REQUIRED", "description": "currency (USD)"},
    {"name": "price", "type": _F, "mode": "REQUIRED", "description": "the page's price at the cut"},
    {"name": "high52", "type": _F, "mode": "NULLABLE", "description": "52-week high"},
    {"name": "fall_pct", "type": _F, "mode": "NULLABLE", "description": "percent under the 52-week high (negative)"},
    {"name": "target", "type": _F, "mode": "NULLABLE", "description": "mean analyst target"},
    {"name": "upside_pct", "type": _F, "mode": "NULLABLE", "description": "analyst upside, percent"},
    {"name": "mcap_b", "type": _F, "mode": "NULLABLE", "description": "market cap, billion USD"},
    {"name": "engine", "type": "STRING", "mode": "NULLABLE", "description": "the engine's recommendation that day"},
    {"name": "earn_date", "type": "STRING", "mode": "NULLABLE", "description": "next earnings date known at the cut"},
    {"name": "earn_days", "type": "INTEGER", "mode": "NULLABLE", "description": "days from the cut to it"},
    {"name": "earn_status", "type": "STRING", "mode": "NULLABLE", "description": "checked | unchecked"},
    {"name": "qty", "type": "INTEGER", "mode": "NULLABLE", "description": "paper shares for one ticket"},
    {"name": "zone_high", "type": _F, "mode": "NULLABLE", "description": "the paper DAY limit (price x 1.01)"},
    {"name": "stop", "type": _F, "mode": "NULLABLE", "description": "the paper stop"},
    {"name": "funnel", "type": "STRING", "mode": "NULLABLE", "description": "the day's funnel, as the page shows it"},
    {"name": "earn_answered", "type": "INTEGER", "mode": "NULLABLE", "description": "names the earnings calendar answered for"},
    {"name": "run_id", "type": "STRING", "mode": "NULLABLE", "description": "GitHub Actions run id"},
]
MARKER = "-"                                      # the row that freezes a day on which no name passed every check
SPEC = (SCHEMA, "plan_date", ["symbol"],
        "TFB Rebound Watch candidates frozen once a US weekday by scripts/rebound_watch.py (one partition per day): "
        "the fallen US names analysts still see well above the price, and the ones arm E of the paper book buys. "
        "Observe only.")


# ----------------------------------------------------------------------------- #
# Small helpers
# ----------------------------------------------------------------------------- #
def _out(msg: str) -> None:
    print("[rebound_watch %s] %s" % (__version__, msg), flush=True)


def _env(name: str, default: str = "") -> str:
    return (os.environ.get(name) or default).strip()


def _env_num(name: str, default: float, lo: float, hi: float) -> float:
    try:
        v = float(_env(name, str(default)))
    except ValueError:
        return default
    return v if lo <= v <= hi else default


def enabled() -> bool:
    return _env("TFB_REBOUND_WATCH", "on").lower() not in ("off", "0", "false", "no")


def text(v: Any) -> str:
    return "" if v is None else str(v).strip()


def num(v: Any) -> Optional[float]:
    if v is None or isinstance(v, bool):
        return None
    try:
        f = float(str(v).replace(",", "").strip())
    except ValueError:
        return None
    return f if math.isfinite(f) else None


def frac(v: Any) -> Optional[float]:
    """A fraction from a cell: 0.6 stays 0.6; a formatted '60.00%' (Codex P1 on #1120) reads 0.6."""
    if isinstance(v, str) and v.strip().endswith("%"):
        f = num(v.strip()[:-1])
        return None if f is None else f / 100.0
    return num(v)


def fmt(v: Optional[float], nd: int = 2, sign: bool = False) -> str:
    if v is None:
        return ""
    if nd == 0:
        return ("{:+,.0f}" if sign else "{:,.0f}").format(v)
    return ("{:+,.%df}" % nd if sign else "{:,.%df}" % nd).format(v)


def when(v: Any) -> Optional[_dt.datetime]:
    s = text(v)
    if not s:
        return None
    try:
        t = _dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        return None
    return t if t.tzinfo else t.replace(tzinfo=UTC)


def knobs() -> Dict[str, Any]:
    return {
        "min_mcap_b": _env_num("TFB_REBOUND_MIN_MCAP_B", 2.0, 0.0, 10000.0),
        "fall_min": _env_num("TFB_REBOUND_FALL_MIN", 20.0, 0.0, 95.0),
        "fall_max": _env_num("TFB_REBOUND_FALL_MAX", 50.0, 1.0, 99.0),
        "min_upside": _env_num("TFB_REBOUND_MIN_UPSIDE", 25.0, 0.0, 500.0),
        "earn_days": int(_env_num("TFB_REBOUND_EARN_DAYS", 7, 0, 30)),
        "earn_clear_d": int(_env_num("TFB_REBOUND_EARN_CLEAR_D", 60, 0, 90)),      # 1.1.0 [EARN-LAST]: 0 = off
        "earn_drop_d": int(_env_num("TFB_REBOUND_EARN_DROP_D", 20, 0, 60)),        # 1.2.0 [EARN-DROP]: 0 = off
        "earn_drop_pct": _env_num("TFB_REBOUND_EARN_DROP_PCT", 10.0, 1.0, 60.0),   # 1.2.0 [EARN-DROP]
        "earn_unknown": "out" if _env("TFB_REBOUND_EARN_UNKNOWN", "keep").strip().lower() == "out" else "keep",   # 1.3.0
        "per_sector": int(_env_num("TFB_REBOUND_PER_SECTOR", 2, 1, 50)),
        "list_n": int(_env_num("TFB_REBOUND_LIST", 20, 1, 100)),
        "buy_n": int(_env_num("TFB_REBOUND_BUY", 3, 0, 20)),
        "ticket_sar": _env_num("TFB_REBOUND_TICKET_SAR", 8000.0, 100.0, 1e8),
        "stop_pct": _env_num("TFB_REBOUND_STOP_PCT", 8.0, 0.5, 50.0),
        "max_age_h": _env_num("TFB_REBOUND_MAX_AGE_H", 36.0, 1.0, 720.0),
    }


def _col(n: int) -> str:
    s = ""
    while n > 0:
        n, r = divmod(n - 1, 26)
        s = chr(65 + r) + s
    return s


# ----------------------------------------------------------------------------- #
# The source page
# ----------------------------------------------------------------------------- #
def read_page(book, tab: str = SOURCE_TAB) -> List[Dict[str, Any]]:
    """The rows of `tab` as {column: value} for COLUMNS only (one header read, one batch read). [] when the page
    lacks a column the filter needs."""
    ws = book.worksheet(tab)
    head = ws.get("A1:EZ8")
    h, col = None, {}
    for i, r in enumerate(list(head)[:8]):
        cells = [text(c) for c in r]
        if all(n in cells for n in NEED):
            h, col = i, {name: cells.index(name) for name in cells if name}
            break
    if h is None:
        return []
    names = [n for n in COLUMNS if n in col]
    ranges = ["%s%d:%s" % (_col(col[n] + 1), h + 2, _col(col[n] + 1)) for n in names]
    # Codex P1 on #1120: the numbers as stored (the page formats the upside as 0.00 %), the dates as text
    cols = ws.batch_get(ranges, value_render_option="UNFORMATTED_VALUE", date_time_render_option="FORMATTED_STRING")
    height = max((len(c) for c in cols), default=0)
    out: List[Dict[str, Any]] = []
    for i in range(height):
        out.append({n: (c[i][0] if i < len(c) and c[i] else "") for n, c in zip(names, cols)})
    return out


def screen(rows: Sequence[Dict[str, Any]], k: Dict[str, Any], now: _dt.datetime
           ) -> Tuple[List[Dict[str, Any]], List[Tuple[str, int]]]:
    """(the candidates, the funnel [(step, names left)]). PURE. A candidate carries its price, fall and upside."""
    steps = [("rows read", 0), ("US equities", 0), ("price data sound", 0),
             ("market cap >= %g B USD" % k["min_mcap_b"], 0),
             ("%g-%g %% under the 52-week high" % (k["fall_min"], k["fall_max"]), 0),
             ("analyst upside >= %g %%" % k["min_upside"], 0)]
    count = [0] * len(steps)
    out: List[Dict[str, Any]] = []
    seen = set()
    for r in rows:
        sym = text(r.get("Symbol")).upper()
        if not sym:
            continue
        count[0] += 1
        if (not _SYM_RE.match(sym) or text(r.get("Exchange")) != US_EXCHANGE or text(r.get("Currency")).upper() != "USD"
                or text(r.get("Asset Class")).lower() not in ("equity", "") or sym in seen):
            continue
        seen.add(sym)
        count[1] += 1
        price, high = num(r.get("Current Price")), num(r.get("52W High"))
        block = text(r.get("Block Reason")).lower()
        synced = when(r.get("Last Updated (UTC)"))
        if (not price or price <= 0 or not high or high <= 0 or any(b in block for b in DATA_BLOCKS)
                or synced is None or (now - synced).total_seconds() > k["max_age_h"] * 3600.0):
            continue
        count[2] += 1
        mcap = num(r.get("Market Cap"))
        if mcap is None or mcap < k["min_mcap_b"] * 1e9:
            continue
        count[3] += 1
        fall = round((price / high - 1.0) * 100.0, 6)          # 80 / 100 is 20 % under the high, not 19.99...
        if fall > -k["fall_min"] or fall < -k["fall_max"]:
            continue
        count[4] += 1
        up = frac(r.get("Upside/Downside %"))
        if up is None or up * 100.0 < k["min_upside"]:
            continue
        count[5] += 1
        out.append({"symbol": sym, "name": text(r.get("Name")), "sector": text(r.get("Sector")), "price": price,
                    "high52": high, "fall_pct": round(fall, 2), "upside_pct": round(up * 100.0, 2),
                    "target": num(r.get("Target Price")), "mcap_b": round(mcap / 1e9, 3),
                    "engine": text(r.get("Recommendation")).upper()})
    out.sort(key=lambda c: (-c["upside_pct"], c["symbol"]))
    return out, [(s, n) for (s, _z), n in zip(steps, count)]


# ----------------------------------------------------------------------------- #
# Earnings
# ----------------------------------------------------------------------------- #
def eodhd_earnings(symbols: Sequence[str], days_ahead: int = EARN_LOOKAHEAD) -> Dict[str, str]:  # pragma: no cover
    """{SYMBOL: next earnings date} from the EODHD earnings calendar (batched; {} when the key or gate is missing)."""
    import logging  # noqa: PLC0415
    from core.providers import calendar_provider as cp  # noqa: PLC0415
    # the provider's own error and split lines can name the codes asked; the run logs are public, so they stay quiet
    logging.getLogger("core.providers.calendar_provider").setLevel(logging.CRITICAL + 1)
    return cp._run_sync(cp.fetch_earnings_map(list(symbols), days_ahead))


def eodhd_last_earnings(symbols: Sequence[str], days_back: int = EARN_LOOKBACK) -> Dict[str, str]:  # pragma: no cover
    """1.1.0 [EARN-LAST]: {SYMBOL: its last earnings report's date} from the EODHD calendar ({} without the key)."""
    import logging  # noqa: PLC0415
    from core.providers import calendar_provider as cp  # noqa: PLC0415
    logging.getLogger("core.providers.calendar_provider").setLevel(logging.CRITICAL + 1)
    got = cp._run_sync(cp.fetch_last_earnings_map(list(symbols), days_back)) or {}
    return {s: v["last_earnings_date"] for s, v in got.items() if isinstance(v, dict) and v.get("last_earnings_date")}


def _iso_day(v: Any) -> Optional[_dt.date]:
    try:
        return _dt.date.fromisoformat(text(v)[:10]) if v else None
    except ValueError:
        return None


def earnings(cands: Sequence[Dict[str, Any]], plan_day: _dt.date, fetch: Callable[..., Dict[str, str]],
             calendar: Dict[str, Dict[str, Any]], fetch_last: Optional[Callable[..., Dict[str, str]]] = None,
             clear_d: int = 0, keep_d: int = 0) -> Tuple[str, int]:
    """Set earn_date / earn_days on each candidate; (checked | unchecked, the names the calendar answered for).
    The EODHD calendar first; under a quarter answered, the check is 'unchecked' and the workbook's own
    Calendar_Events fills the names it carries. 1.1.0 [EARN-LAST]: with `fetch_last` and `clear_d` above 0, a name
    with no next date whose last report is `clear_d` days old or less reads 'reported YYYY-MM-DD' and is answered.
    1.2.0 [EARN-DROP]: with `keep_d` above 0 every name's last report is asked (a name whose next date is known
    may have reported last week too - Codex P2 on #1210) and kept as `earn_last` when `keep_d` days old or less;
    the labels and the answered count stay as in 1.1.0."""
    syms = [c["symbol"] for c in cands]
    try:
        got = fetch(syms) if syms else {}
    except Exception as e:  # noqa: BLE001 - the list is still cut; the check reads unchecked
        _out("WARNING: the earnings calendar failed (%s)" % type(e).__name__)
        got = {}
    got = {text(s).upper(): v for s, v in (got or {}).items()}
    last: Dict[str, _dt.date] = {}
    seen: Dict[str, _dt.date] = {}                                  # 1.2.0 [EARN-DROP]: every name's last report
    known: set = set()                                              # 1.3.0 [EARN-UNKNOWN]: the names it dated
    dated = 0                                                       # 1.2.1: names the read gave any date for
    failed = False
    ask: List[str] = []
    if fetch_last is not None:
        if keep_d > 0:
            ask = list(syms)
        elif clear_d > 0:
            ask = [s for s in syms if s not in got]
    if ask:
        try:
            for s, v in (fetch_last(ask) or {}).items():
                d0, sym = _iso_day(v), text(s).upper()
                if d0 is None:
                    continue
                dated += 1
                known.add(sym)
                age = (plan_day - d0).days
                if 0 <= age <= keep_d:
                    seen[sym] = d0
                if clear_d > 0 and sym not in got and 0 <= age <= clear_d:
                    last[sym] = d0
        except Exception as e:  # noqa: BLE001 - the names keep an empty cell, as in 1.0.0
            _out("WARNING: the last-report read failed (%s)" % type(e).__name__)
            last, seen, failed = {}, {}, True
            known = set()
    # 1.2.1 (CG-10): with the fresh-report check on, a read that raised or dated under a quarter of the names is unread
    unread = bool(keep_d > 0 and ask and (failed or dated < EARN_COVERAGE * len(ask)))
    if unread and not failed:
        _out("WARNING: the last-report read dated %d of %d name(s): read as not read" % (dated, len(ask)))
    answered = sum(1 for s in syms if s in got or s in last)
    status = "checked" if syms and answered >= EARN_COVERAGE * len(syms) else "unchecked"
    for c in cands:
        d = None
        try:
            d = _dt.date.fromisoformat(text(got.get(c["symbol"]))[:10]) if got.get(c["symbol"]) else None
        except ValueError:
            d = None
        days = (d - plan_day).days if d else None
        if d is None:
            cal = calendar.get(c["symbol"]) or {}
            if cal.get("earn_days") is not None:
                days = int(round(cal["earn_days"]))
                d = plan_day + _dt.timedelta(days=days)
        c["earn_date"] = d.isoformat() if d else ""
        c["earn_days"] = days
        c["earn_status"] = status
        c["earn_last"] = seen.get(c["symbol"]) if keep_d > 0 else last.get(c["symbol"])   # 1.2.0 [EARN-DROP]
        c["earn_unread"] = unread                                                        # 1.2.1 (CG-10)
        # 1.3.0 [EARN-UNKNOWN] (CG-21): the read answered, but not for this name
        c["earn_undated"] = bool(keep_d > 0 and ask and not unread and c["symbol"] not in known)
        if d is None and c["symbol"] in last:                       # 1.1.0 [EARN-LAST]: the next one is weeks away
            c["earn_date"] = "reported %s" % last[c["symbol"]].isoformat()
    return status, answered


def eodhd_close_before(asks: Sequence[Tuple[str, _dt.date]]) -> Dict[str, float]:  # pragma: no cover - network
    """1.2.0 [EARN-DROP]: {SYMBOL: the last daily close before its report day} from EODHD's daily bars (the ten days
    before the report). A symbol whose bars could not be read is absent."""
    import asyncio  # noqa: PLC0415
    from core.providers import calendar_provider as cp  # noqa: PLC0415

    async def go() -> Dict[str, float]:
        out: Dict[str, float] = {}
        async with cp._client() as client:
            for sym, day in asks:
                try:
                    bars = await cp._get_json(client, "/eod/%s" % sym, {
                        "from": (day - _dt.timedelta(days=10)).isoformat(),
                        "to": (day - _dt.timedelta(days=1)).isoformat(), "period": "d"})
                except Exception:  # noqa: BLE001 - absent: the rule reads it as not read
                    continue
                got = sorted((text(b.get("date"))[:10], num(b.get("close"))) for b in (bars or [])
                             if isinstance(b, dict))
                got = [(d, c) for d, c in got if d and d < day.isoformat() and c and c > 0]
                if got:
                    out[sym] = got[-1][1]
                await asyncio.sleep(0)
        return out
    return cp._run_sync(go()) or {}


def earn_drop(cands: Sequence[Dict[str, Any]], plan_day: _dt.date, k: Dict[str, Any],
              fetch_close: Optional[Callable[..., Dict[str, float]]]) -> int:
    """1.2.0 [EARN-DROP]: set `earn_drop` (a left-out reason, or "") on each candidate; returns the names checked.
    A name whose last report is k['earn_drop_d'] days old or less is compared with the last close before the report:
    k['earn_drop_pct'] % or more under it, or a close that could not be read, leaves it out."""
    for c in cands:
        c["earn_drop"] = ""
    if fetch_close is None or k.get("earn_drop_d", 0) <= 0:
        return 0
    if any(c.get("earn_unread") for c in cands):                     # 1.2.1 (CG-10): no report date can be trusted
        for c in cands:
            c["earn_drop"] = "fresh report (the last reports were not read)"
        return len(cands)
    unknown = 0
    if k.get("earn_unknown") == "out":                               # 1.3.0 [EARN-UNKNOWN] (CG-21)
        for c in cands:
            if c.get("earn_undated"):
                c["earn_drop"] = "fresh report (its last report was not read)"
                unknown += 1
    due = [c for c in cands if isinstance(c.get("earn_last"), _dt.date)
           and 0 <= (plan_day - c["earn_last"]).days <= k["earn_drop_d"]]
    if not due:
        return unknown
    try:
        closes = {text(s).upper(): v for s, v in (fetch_close([(c["symbol"], c["earn_last"]) for c in due]) or {}).items()}
    except Exception as e:  # noqa: BLE001 - every name in the window reads "not read" and is left out
        _out("WARNING: the closes before the reports were not read (%s)" % type(e).__name__)
        closes = {}
    for c in due:
        day = c["earn_last"].isoformat()
        base = num(closes.get(c["symbol"]))
        if base is None or base <= 0:
            c["earn_drop"] = "fresh report (the move since the report of %s was not read)" % day
            continue
        chg = round((c["price"] / base - 1.0) * 100.0, 6)          # 90 / 100 is 10 % under, not 9.99...
        if chg <= -k["earn_drop_pct"]:
            c["earn_drop"] = "fresh report drop (fell %.1f %% since the report of %s)" % (-chg, day)
    return len(due) + unknown


# ----------------------------------------------------------------------------- #
# The list
# ----------------------------------------------------------------------------- #
def build_list(cands: Sequence[Dict[str, Any]], k: Dict[str, Any]) -> Dict[str, int]:
    """Set upside_rank, list_rank, arm_e, left_out, qty, zone_high and stop on each candidate (in upside order).
    Returns the counts of the names left out by each reason."""
    per: Dict[str, int] = {}
    placed = 0
    buys = 0
    left: Dict[str, int] = {}
    for i, c in enumerate(cands, start=1):
        c["upside_rank"] = i
        c["list_rank"] = None
        c["arm_e"] = False
        c["left_out"] = ""
        c["qty"] = int(k["ticket_sar"] // (c["price"] * USD_SAR))
        c["zone_high"] = round(c["price"] * 1.01, 4)
        c["stop"] = round(c["price"] * (1.0 - k["stop_pct"] / 100.0), 4)
        sec = c["sector"] or "?"
        d = c.get("earn_days")
        if d is not None and 0 <= d <= k["earn_days"]:
            c["left_out"] = "earnings in %d day(s)" % d
        elif c.get("earn_drop"):                                   # 1.2.0 [EARN-DROP]
            c["left_out"] = c["earn_drop"]
        elif per.get(sec, 0) >= k["per_sector"]:
            c["left_out"] = "sector limit (%d a sector)" % k["per_sector"]
        elif placed >= k["list_n"]:
            c["left_out"] = "past the list's %d names" % k["list_n"]
        else:
            per[sec] = per.get(sec, 0) + 1
            placed += 1
            c["list_rank"] = placed
            if buys < k["buy_n"] and c["qty"] >= 1:
                c["arm_e"] = True
                buys += 1
        if c["left_out"]:
            key = left_key(c["left_out"])
            left[key] = left.get(key, 0) + 1
    return left


def left_key(why: str) -> str:
    """'earnings in 3 day(s)' -> 'earnings'; 'sector limit (2 a sector)' -> 'sector limit'."""
    return why.split(" (")[0].split(" in ")[0]


def sql_frozen(ds: str, plan_day: _dt.date) -> str:
    return "SELECT COUNT(*) AS n FROM `%s.%s` WHERE plan_date = DATE '%s'" % (ds, TABLE, plan_day.isoformat())


def sql_day(ds: str, plan_day: _dt.date) -> str:
    return ("SELECT * FROM `%s.%s` WHERE plan_date = DATE '%s' ORDER BY upside_rank, symbol"
            % (ds, TABLE, plan_day.isoformat()))


def funnel_text(funnel: Sequence[Tuple[str, int]]) -> str:
    return " | ".join("%s %d" % (s, n) for s, n in funnel)


def parse_funnel(v: Any) -> List[Tuple[str, int]]:
    out: List[Tuple[str, int]] = []
    for part in text(v).split(" | "):
        step, _, n = part.rpartition(" ")
        if step and n.isdigit():
            out.append((step, int(n)))
    return out


def from_frozen(rows: Sequence[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], List[Tuple[str, int]], str, int, str]:
    """Codex P2 on #1120: (the candidates, the funnel, the earnings status, the names answered, the cut) of a frozen
    day, so a page that was not written can be rebuilt from the list exactly as it was frozen."""
    cands: List[Dict[str, Any]] = []
    for r in rows:
        sym = text(r.get("symbol")).upper()
        if not sym or sym == MARKER:
            continue
        lr = num(r.get("list_rank"))
        ed = num(r.get("earn_days"))
        cands.append({"symbol": sym, "name": text(r.get("name")), "sector": text(r.get("sector")),
                      "price": num(r.get("price")) or 0.0, "high52": num(r.get("high52")),
                      "fall_pct": num(r.get("fall_pct")), "upside_pct": num(r.get("upside_pct")),
                      "target": num(r.get("target")), "mcap_b": num(r.get("mcap_b")),
                      "engine": text(r.get("engine")), "earn_date": text(r.get("earn_date")),
                      "earn_days": int(ed) if ed is not None else None, "earn_status": text(r.get("earn_status")),
                      "upside_rank": int(num(r.get("upside_rank")) or 0), "list_rank": int(lr) if lr else None,
                      "arm_e": text(r.get("arm_e")).lower() == "true", "left_out": text(r.get("left_out")),
                      "qty": int(num(r.get("qty")) or 0), "zone_high": num(r.get("zone_high")),
                      "stop": num(r.get("stop"))})
    cands.sort(key=lambda c: (c["upside_rank"], c["symbol"]))
    first = rows[0] if rows else {}
    return (cands, parse_funnel(first.get("funnel")), text(first.get("earn_status")) or "unchecked",
            int(num(first.get("earn_answered")) or 0), text(first.get("cut_at")))


def session_note_of(plan_day: _dt.date, cut_utc: _dt.datetime) -> str:
    from scripts.paper_book import ny_open  # noqa: PLC0415 - the same open the paper book fills at
    if cut_utc < ny_open(plan_day):
        return "for the US session of %s" % plan_day.isoformat()
    return "after that day's US open: arm E's orders go to the next session"


def page_is_current(book, plan_day: _dt.date) -> bool:
    """True when the page's second row names today's cut."""
    from scripts.daily_plan import _read  # noqa: PLC0415
    got = _read(book, TAB, "A1:A2")
    return any(r and ("Cut %s " % plan_day.isoformat()) in text(r[0]) for r in list(got)[:2])


# ----------------------------------------------------------------------------- #
# The page
# ----------------------------------------------------------------------------- #
def page_rows(cands: Sequence[Dict[str, Any]], funnel: Sequence[Tuple[str, int]], left: Dict[str, int],
              k: Dict[str, Any], status: str, answered: int, cut: str, session_note: str,
              notes: Sequence[str]) -> List[List[Any]]:
    pad = [""] * WIDTH

    def line(*cells: Any) -> List[Any]:
        r = list(cells)[:WIDTH]
        return r + pad[len(r):]

    listed = sorted([c for c in cands if c.get("list_rank")], key=lambda c: c["list_rank"])
    out = [line("REBOUND WATCH - US names %g-%g %% under their 52-week high that analysts still see %g %% or more above "
                "the price" % (k["fall_min"], k["fall_max"], k["min_upside"])),
           line("Cut %s Riyadh (%s) | rebound_watch %s | Arm E of the Paper_Book page buys the top %d on paper. While "
                "the US market is weak or in a shock the Daily Plan may take one of the first names at half the usual "
                "size; only the Today Action Plan gives orders, each one after a review."
                % (cut, session_note, __version__, k["buy_n"])),
           line("Funnel: " + funnel_text(funnel) +
                " | no earnings within %d day(s) %d | on the list %d" % (
                    k["earn_days"], sum(1 for c in cands if not text(c.get("left_out")).startswith("earnings")),
                    len(listed))),
           line("Earnings check: %s (the EODHD calendar answered for %d of %d name(s)%s)%s" % (
               status, answered, len(cands),
               "" if status == "checked" else "; Calendar_Events used for the names it carries",
               (" | 'reported <date>' = its last report, %d days ago or less: the next one is weeks away"
                % k["earn_clear_d"]) if k.get("earn_clear_d") else "")),
           line(("Fresh-report check (1.2.0): a name that reported in the last %d days and trades %g %% or more under "
                 "its last close before the report is left out - analyst targets are revised days after a report, so "
                 "the upside reads high exactly then" % (k["earn_drop_d"], k["earn_drop_pct"]))
                + (" A name whose own last report the calendar did not date is left out too (1.3.0)."
                   if k.get("earn_unknown") == "out" else "")
                if k.get("earn_drop_d") else "Fresh-report check: off")]
    if left:
        out.append(line("Left out after the upside screen: " + ", ".join("%s %d" % (w, n) for w, n in sorted(left.items()))))
    out += [line("Note: " + n) for n in notes]
    out.append(line())
    out.append(line("List", "Symbol", "Name", "Sector", "Price USD", "52W high", "Under high %", "Analyst target",
                    "Upside %", "Mkt cap B USD", "Engine says", "Next earnings", "Arm E (paper)", "Paper shares",
                    "Paper limit", "Paper stop"))
    for c in listed:
        out.append(line(c["list_rank"], c["symbol"], c["name"], c["sector"], fmt(c["price"]), fmt(c["high52"]),
                        fmt(c["fall_pct"], 1), fmt(c["target"]), fmt(c["upside_pct"], 1), fmt(c["mcap_b"], 1),
                        c["engine"], c.get("earn_date") or "", "paper buy" if c["arm_e"] else "",
                        c["qty"] if c["arm_e"] else "", fmt(c["zone_high"]) if c["arm_e"] else "",
                        fmt(c["stop"]) if c["arm_e"] else ""))
    if not listed:
        out.append(line("No name passed every check today."))
    fresh = [c for c in cands if text(c.get("left_out")).startswith("fresh report")][:15]
    if fresh:
        out.append(line())
        out.append(line("Left out after a fresh report (the best by upside): " +
                        "; ".join("%s - %s" % (c["symbol"], c["left_out"]) for c in fresh)))
    soon = [c for c in cands if text(c.get("left_out")).startswith("earnings")][:15]
    if soon:
        out.append(line())
        out.append(line("Left out for earnings within %d day(s) (the best by upside): " % k["earn_days"] +
                        ", ".join("%s (%s)" % (c["symbol"], c["earn_date"]) for c in soon)))
    out.append(line())
    for h in ("How to read: the engine's own gate lists about a dozen investable names a day out of more than 6,000, "
              "because its score showed no edge in the scored record and its momentum and risk tilt keeps a fallen "
              "name at HOLD, REDUCE or SELL (the 'Engine says' column). This list asks the one signal with a "
              "measured edge, the analysts' upside, of the US names that fell %g-%g %% from their 52-week high (deeper falls are left out as falling "
              "knives), at least %g B USD in size, with no earnings report within %d days, at most %d a sector."
              % (k["fall_min"], k["fall_max"], k["min_mcap_b"], k["earn_days"], k["per_sector"]),
              "Arm E: the top %d buy on paper at the first US session after the cut, %s SAR a name, a DAY limit 1 %% "
              "over the price, a stop %g %% under it, out at the stop or the paper book's horizon - the same rules "
              "as the other arms, on the same capital, beside the Daily Plan, the upside arm, doing nothing and SPY."
              % (k["buy_n"], "{:,.0f}".format(k["ticket_sar"]), k["stop_pct"]),
              "The list is frozen once a US weekday in BigQuery rebound_watch_log and never redrawn. From 7 Dec 2026 "
              "the Daily Plan reads it (its first names, re-checked on the day's price, through the plan's own rules, "
              "the size halved) while the US market is weak or in a shock; the paper record had five days then, so the "
              "weekly review measures it forward. Not investment advice."):
        out.append(line(h))
    return out


# ----------------------------------------------------------------------------- #
# The run
# ----------------------------------------------------------------------------- #
def run_once(dry_run: bool, book=None, session=None, now: Optional[_dt.datetime] = None, query=None,
             ensure=None, load=None, fetch_earnings=None, fetch_last_earnings=None, fetch_close=None) -> int:
    now = now or _dt.datetime.now(UTC)
    if not enabled():
        _out("TFB_REBOUND_WATCH is off: nothing read, nothing written")
        return 0
    local = now.astimezone(RIYADH)
    plan_day = local.date()
    if plan_day.weekday() >= 5:
        _out("a Riyadh Saturday or Sunday has no US session of its own: nothing cut")
        return 0
    project, dataset = _env("TFB_BQ_PROJECT"), _env("TFB_BQ_DATASET", "tfb_archive")
    location = _env("TFB_BQ_LOCATION", "US")
    if not _ID_RE.match(project) or not _ID_RE.match(dataset):
        _out("ERROR: TFB_BQ_PROJECT / TFB_BQ_DATASET missing or malformed; nothing written")
        return 2
    ds = "%s.%s" % (project, dataset)
    k = knobs()
    run_id = _env("GITHUB_RUN_ID", "local")
    try:
        if query is None:
            from scripts.evidence_board import bq_query as query  # noqa: PLC0415 - one SELECT-only reader
        if session is None:
            from scripts.archive_to_bigquery import make_session  # noqa: PLC0415
            session = make_session()
    except Exception as e:  # noqa: BLE001
        _out("ERROR: %s while opening BigQuery; nothing written" % type(e).__name__)
        return 2
    # 1. once a day: a frozen list is never redrawn
    try:
        got = query(session, project, location, sql_frozen(ds, plan_day))
        frozen = int(num((got or [{}])[0].get("n")) or 0)
    except RuntimeError as e:
        if "Not found" not in text(e):
            _out("ERROR: the frozen lists were not read (%s); nothing written" % type(e).__name__)
            return 2
        frozen = 0
    try:
        if book is None:
            from scripts.run_calendar_sync import _open_book  # noqa: PLC0415
            book = _open_book()
        from scripts.sheets_quota import call as _quota_call  # noqa: PLC0415
        from scripts.daily_plan import write_grid  # noqa: PLC0415
    except Exception as e:  # noqa: BLE001
        _out("ERROR: %s while opening the workbook; nothing written" % type(e).__name__)
        return 2

    def publish(page: List[List[Any]], rc: int) -> int:
        try:
            _quota_call(lambda: write_grid(book, TAB, page, WIDTH, 60), _SLEEP, _out, "writing %s" % TAB)
        except Exception as e:  # noqa: BLE001
            _out("ERROR: %s: the page was not written" % type(e).__name__)
            return 2
        _out("wrote the %s page (%d rows)" % (TAB, len(page)))
        return rc

    if frozen and not dry_run:
        # Codex P2 on #1120: the frozen list stays as it is; a page that was not written is rebuilt from it
        try:
            current = _quota_call(lambda: page_is_current(book, plan_day), _SLEEP, _out, "reading %s" % TAB)
        except Exception as e:  # noqa: BLE001
            _out("ERROR: %s while reading the page; nothing written" % type(e).__name__)
            return 2
        if current:
            _out("today's list is already frozen (%d row(s)) and on the page; nothing changes" % frozen)
            return 0
        try:
            got = query(session, project, location, sql_day(ds, plan_day))
        except RuntimeError as e:
            _out("ERROR: today's frozen list was not read (%s); nothing written" % type(e).__name__)
            return 2
        cands, funnel, status, answered, cut = from_frozen(got)
        left: Dict[str, int] = {}
        for c in cands:
            if c["left_out"]:
                left[left_key(c["left_out"])] = left.get(left_key(c["left_out"]), 0) + 1
        cut_t = None
        try:
            cut_t = _dt.datetime.strptime(cut, "%Y-%m-%d %H:%M").replace(tzinfo=RIYADH).astimezone(UTC)
        except ValueError:
            cut_t = now
        _out("today's list is frozen but not on the page: rebuilt from %d frozen row(s)" % len(got))
        page = page_rows(cands, funnel, left, k, status, answered, cut, session_note_of(plan_day, cut_t),
                         ["rebuilt from the list frozen at %s (the first write of the page did not complete)" % cut])
        return publish(page, 0)
    try:
        if ensure is None or load is None:
            import archive_symbol_deep as asd  # noqa: PLC0415 - same folder: the BigQuery loader
            ensure, load = ensure or asd.ensure_table, load or asd.load
        from scripts.daily_plan import _read, read_calendar  # noqa: PLC0415
        rows = _quota_call(lambda: read_page(book), _SLEEP, _out, "reading %s" % SOURCE_TAB)
        cal = read_calendar(_quota_call(lambda: _read(book, CALENDAR_TAB, "A1:J4000"), _SLEEP, _out,
                                        "reading %s" % CALENDAR_TAB), [], plan_day)
    except Exception as e:  # noqa: BLE001 - a failed read leaves the previous page in place
        _out("ERROR: %s while reading the workbook; nothing written" % type(e).__name__)
        return 2
    if not rows:
        _out("ERROR: %s has none of the rows or columns the screen needs; nothing written" % SOURCE_TAB)
        return 2
    cands, funnel = screen(rows, k, now)
    # 1.1.0 [EARN-LAST]: the live run reads the last reports too; a run given its own calendar reads only what it gives
    fetch_last = fetch_last_earnings if fetch_last_earnings is not None else (
        eodhd_last_earnings if fetch_earnings is None else None)
    # 1.2.0 [EARN-DROP]: as with the last reports, a run given its own calendar reads only the closes it is given
    closer = fetch_close if fetch_close is not None else (eodhd_close_before if fetch_earnings is None else None)
    keep_d = k["earn_drop_d"] if closer is not None else 0
    status, answered = earnings(cands, plan_day, fetch_earnings or eodhd_earnings, cal, fetch_last, k["earn_clear_d"],
                                keep_d)
    drop_checked = earn_drop(cands, plan_day, k, closer)
    left = build_list(cands, k)
    listed = sum(1 for c in cands if c["list_rank"])
    sectors = len({c["sector"] or "?" for c in cands if c["list_rank"]})
    _out("funnel: " + funnel_text(funnel))
    _out("earnings check %s (%d of %d answered); listed %d name(s) in %d sector(s); arm E buys %d" % (
        status, answered, len(cands), listed, sectors, sum(1 for c in cands if c["arm_e"])))
    _out("fresh-report check: %d name(s) reported in the last %d day(s); %d left out" % (
        drop_checked, k["earn_drop_d"], sum(1 for c in cands if text(c.get("left_out")).startswith("fresh report"))))
    if keep_d > 0:                                                    # 1.3.0 [EARN-UNKNOWN]: counts only
        _out("last reports: %d of %d name(s) not dated by the calendar - %s" % (
            sum(1 for c in cands if c.get("earn_undated")), len(cands),
            "left out" if k.get("earn_unknown") == "out" else "kept (TFB_REBOUND_EARN_UNKNOWN=keep)"))
    cut = local.strftime("%Y-%m-%d %H:%M")
    session_note = session_note_of(plan_day, now)
    notes: List[str] = []
    rc = 0
    if dry_run:
        page = page_rows(cands, funnel, left, k, status, answered, cut, session_note, notes)
        _out("dry run: %d candidate(s), %d page row(s) computed, nothing written" % (len(cands), len(page)))
        return 0
    stamp = now.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    base = {"plan_date": plan_day.isoformat(), "cut_at": cut, "captured_at": stamp, "ccy": "USD",
            "funnel": funnel_text(funnel), "earn_status": status, "earn_answered": answered, "run_id": run_id}
    frozen_rows = [dict(base, **{f["name"]: c.get(f["name"]) for f in SCHEMA if f["name"] in c and f["name"] not in base})
                   for c in cands]
    for r in frozen_rows:
        r["left_out"] = r.get("left_out") or None
        r["earn_date"] = r.get("earn_date") or None
    if not frozen_rows:                           # Codex P2 on #1120: an empty day is frozen too, never redrawn
        frozen_rows = [dict(base, symbol=MARKER, upside_rank=0, arm_e=False, price=0.0,
                            left_out="no name passed every check: the day is cut")]
    try:
        ensure(session, project, dataset, TABLE, spec=SPEC)
        n = load(session, project, dataset, location, TABLE, plan_day.isoformat(), frozen_rows, run_id,
                 schema=SCHEMA)
        _out("froze %d row(s) into %s$%s" % (n, TABLE, plan_day.strftime("%Y%m%d")))
    except Exception as e:  # noqa: BLE001 - the page is still written; the next run tries again
        _out("ERROR: the list was not frozen (%s: %s)" % (type(e).__name__, text(e)[:200]))
        notes.append("this list was not frozen in BigQuery: arm E does not buy it; the next run tries again")
        rc = 1
    return publish(page_rows(cands, funnel, left, k, status, answered, cut, session_note, notes), rc)


def main(argv: Optional[Sequence[str]] = None, **kw) -> int:
    ap = argparse.ArgumentParser(description="TFB Rebound Watch (the fallen names analysts still like; observe only)")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(list(argv) if argv is not None else None)
    return run_once(a.dry_run, **kw)


if __name__ == "__main__":
    sys.exit(main())
