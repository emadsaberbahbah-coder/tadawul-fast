#!/usr/bin/env python3
"""
scripts/ipo_watch.py
================================================================================
TFB IPO Watch - every new listing, followed from its filing to the end of its seasoning (observe only)
--------------------------------------------------------------------------------
v1.0.0 (2026-11-30)
  WHY: owner, 30 Nov 2026 13:02 Riyadh: "system should add and recognize new IPO's before starting ... if you agrred
       with new IPO should be all process automtic", and 13:13 (in Arabic): start all the improvements. Until now a
       new listing was seen only by scripts/universe_maintenance.py 1.1.0: once a week, only once PRICED, only 30
       days after its first trade, and in observe mode - nothing before the first trade.
       What the evidence says (Ritter, 9,253 US IPOs of 1980-2024): the first-day gain (18.9 % on average) goes to
       holders allotted at the offer price, which this account cannot be (IBKR's US IPO programme needs US
       residence); bought at the first close, the average IPO then lagged the market by 20.5 points over three years
       (30.7 for firms unprofitable at listing, 2.1 for firms with sales of 1 billion USD or more), and the gap
       opens in the second six months, when insider lock-ups usually end. So the system must KNOW every listing
       early and must NOT buy it early.
  WHAT, once a Riyadh day, on the first run of the day:
    1. read the provider's IPO calendar (EODHD calendar/ipos) for the first-trade dates from TFB_IPO_BACK_DAYS ago
       to TFB_IPO_AHEAD_DAYS ahead - one call;
    2. make one row per deal (a repeated deal is read once: a priced line wins, then the later date), with its
       market (US | Saudi | other), its kind (a blank-check company is left out), its deal size (offer price, else
       the middle of the range, x the shares), where the offer sits in its range, and an estimated lock-up end (the
       first trade + TFB_IPO_LOCKUP_DAYS days);
    3. give each its STAGE: FILED (no date) -> EXPECTED (a date and a range) -> PRICED (the offer price is set) ->
       FIRST DAY -> SEASONING (session n of TFB_IPO_SEASON_SESSIONS) -> SEASONED; DATE PASSED when an expected date
       went by without a price;
    4. give each its READING, in words: WATCH before the first trade; NO BUY in the first TFB_IPO_SEASON_SESSIONS
       sessions; after that the universe lane (universe_maintenance) decides, and NO NEW BUY in the
       TFB_IPO_LOCKUP_GUARD sessions before the estimated lock-up end; LEFT OUT for a blank-check company or a deal
       under TFB_IPO_MIN_DEAL_M million USD (a SAR deal is converted at the peg, 3.75);
    5. mark what is NEW or whose stage CHANGED since the previous snapshot;
    6. freeze the day's snapshot once into BigQuery ipo_watch_log (that day's partition; a later run of the same
       day changes nothing), so the record can never be redrawn with hindsight, and write the page IPO_Watch.
  OBSERVE ONLY: nothing here places an order, adds a symbol to a page, or changes a plan or a gate. Adding a
       seasoned listing to Global_Markets stays the universe lane's job (TFB_UNIVERSE_IPO, the owner's switch).
  NOT IN 1.0.0: a Saudi feed. The provider's calendar carries Saudi offerings rarely or never; a Saudi row is shown
       when it does. The Saudi retail window (subscribe at the offer price through a receiving agent) is the owner's
       own step; a Saudi source is the next version.
  LOGS: the repository's run logs are public, so the job prints counts only - never a symbol, a name or an amount.
  ROLLBACK: repository Variable TFB_IPO_WATCH=off (nothing read, nothing written).

ENV
    DEFAULT_SPREADSHEET_ID, GOOGLE_SHEETS_CREDENTIALS, TFB_BQ_PROJECT, TFB_BQ_DATASET (tfb_archive),
    TFB_BQ_LOCATION (US), EODHD_API_KEY, TFB_IPO_WATCH (on | off), TFB_IPO_BACK_DAYS (200), TFB_IPO_AHEAD_DAYS (45),
    TFB_IPO_SEASON_SESSIONS (30), TFB_IPO_MIN_DEAL_M (100), TFB_IPO_LOCKUP_DAYS (180), TFB_IPO_LOCKUP_GUARD (10),
    TFB_IPO_ROWS (40).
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

__version__ = "1.0.0"

_HERE = os.path.dirname(os.path.abspath(__file__))
_ROOT = os.path.dirname(_HERE)
for _p in (_ROOT, _HERE):
    if _p not in sys.path:
        sys.path.insert(0, _p)

UTC = _dt.timezone.utc
RIYADH = _dt.timezone(_dt.timedelta(hours=3))
TAB = "IPO_Watch"
TABLE = "ipo_watch_log"
WIDTH = 12
MARKER = "-"                                      # the row that freezes a day on which the feed carried no deal
US_VENUES = ("NYSE", "NASDAQ", "AMEX", "BATS", "ARCA")
SA_VENUES = ("SAUDI", "TADAWUL", "NOMU")
SESSION_DAYS = {"US": (0, 1, 2, 3, 4), "SA": (6, 0, 1, 2, 3)}       # date.weekday(): Mon-Fri, Sun-Thu
MARKET_CCY = {"US": "USD", "SA": "SAR"}                             # when the feed leaves the currency empty
TO_USD = {"USD": 1.0, "SAR": 1.0 / 3.75}                           # the riyal's peg; any other currency: not compared
UPCOMING = ("FILED", "EXPECTED", "PRICED", "DATE PASSED")
LISTED = ("FIRST DAY", "SEASONING")
_ID_RE = re.compile(r"^[A-Za-z0-9_\-]+$")
_BLANK_RE = re.compile(r"\bacquisition\s+(corp|corporation|co|company|holdings?)\b|\bspac\b|\bblank[\s-]?check\b|"
                       r"\bmerger\s+(corp|corporation|co)\b", re.I)
_SLEEP = time.sleep
_F = "FLOAT"
SCHEMA: List[Dict[str, str]] = [
    {"name": "seen_date", "type": "DATE", "mode": "REQUIRED", "description": "the Riyadh day of the snapshot"},
    {"name": "captured_at", "type": "TIMESTAMP", "mode": "REQUIRED", "description": "when it was frozen"},
    {"name": "deal_key", "type": "STRING", "mode": "REQUIRED", "description": "the deal: its symbol, else its name"},
    {"name": "symbol", "type": "STRING", "mode": "NULLABLE", "description": "TFB symbol, when the feed has a ticker"},
    {"name": "name", "type": "STRING", "mode": "NULLABLE", "description": "company name as filed"},
    {"name": "exchange", "type": "STRING", "mode": "NULLABLE", "description": "listing venue as the feed names it"},
    {"name": "market", "type": "STRING", "mode": "REQUIRED", "description": "US | SA | other"},
    {"name": "ccy", "type": "STRING", "mode": "NULLABLE", "description": "offering currency"},
    {"name": "deal_type", "type": "STRING", "mode": "NULLABLE", "description": "the feed's stage: Filed | Expected | Amended | Priced"},
    {"name": "stage", "type": "STRING", "mode": "REQUIRED", "description": "FILED | EXPECTED | PRICED | DATE PASSED | FIRST DAY | SEASONING | SEASONED"},
    {"name": "stage_detail", "type": "STRING", "mode": "NULLABLE", "description": "the stage in words"},
    {"name": "start_date", "type": "DATE", "mode": "NULLABLE", "description": "expected or actual first trade"},
    {"name": "filing_date", "type": "DATE", "mode": "NULLABLE", "description": "first filing"},
    {"name": "amended_date", "type": "DATE", "mode": "NULLABLE", "description": "latest amended filing"},
    {"name": "price_low", "type": _F, "mode": "NULLABLE", "description": "indicated range, low"},
    {"name": "price_high", "type": _F, "mode": "NULLABLE", "description": "indicated range, high"},
    {"name": "offer_price", "type": _F, "mode": "NULLABLE", "description": "final offer price"},
    {"name": "shares", "type": _F, "mode": "NULLABLE", "description": "shares offered"},
    {"name": "deal_m", "type": _F, "mode": "NULLABLE", "description": "deal size, million of the offering currency"},
    {"name": "deal_usd_m", "type": _F, "mode": "NULLABLE", "description": "deal size, million USD (USD and SAR deals only)"},
    {"name": "vs_range", "type": "STRING", "mode": "NULLABLE", "description": "where the offer sits in its range"},
    {"name": "kind", "type": "STRING", "mode": "REQUIRED", "description": "company | blank-check"},
    {"name": "sessions", "type": "INTEGER", "mode": "NULLABLE", "description": "sessions traded, the first day = 1"},
    {"name": "lockup_date", "type": "DATE", "mode": "NULLABLE", "description": "estimated lock-up end"},
    {"name": "reading", "type": "STRING", "mode": "REQUIRED", "description": "what the rules say, in words (observe only)"},
    {"name": "change", "type": "STRING", "mode": "NULLABLE", "description": "NEW or the stage it came from, against the previous snapshot"},
    {"name": "run_id", "type": "STRING", "mode": "NULLABLE", "description": "GitHub Actions run id"},
]
SPEC = (SCHEMA, "seen_date", ["market", "stage"],
        "TFB IPO Watch: one snapshot a Riyadh day of every new listing the provider's IPO calendar carries, with its "
        "stage and the rules' reading, frozen once by scripts/ipo_watch.py (one partition per day). Observe only.")


# ----------------------------------------------------------------------------- #
# Small helpers
# ----------------------------------------------------------------------------- #
def _out(msg: str) -> None:
    print("[ipo_watch %s] %s" % (__version__, msg), flush=True)


def _env(name: str, default: str = "") -> str:
    return (os.environ.get(name) or default).strip()


def _env_num(name: str, default: float, lo: float, hi: float) -> float:
    try:
        v = float(_env(name, str(default)))
    except ValueError:
        return default
    return min(hi, max(lo, v)) if v == v else default


def enabled() -> bool:
    return _env("TFB_IPO_WATCH", "on").lower() not in ("off", "0", "false", "no")


def text(v: Any) -> str:
    return "" if v is None else str(v).strip()


def num(v: Any) -> Optional[float]:
    """A positive number, else None: the feed writes 0 for "not known yet"."""
    try:
        f = float(str(v).replace(",", "").strip())
    except (TypeError, ValueError):
        return None
    return f if f == f and f > 0 else None


def day_of(v: Any) -> Optional[_dt.date]:
    m = re.match(r"^(\d{4})-(\d{2})-(\d{2})", text(v))
    if not m:
        return None
    try:
        return _dt.date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
    except ValueError:
        return None


def fmt(v: Optional[float], nd: int = 2) -> str:
    return "" if v is None else "{:,.{n}f}".format(v, n=nd)


def knobs() -> Dict[str, Any]:
    return {
        "back": int(_env_num("TFB_IPO_BACK_DAYS", 200, 30, 400)),
        "ahead": int(_env_num("TFB_IPO_AHEAD_DAYS", 45, 7, 120)),
        "season": int(_env_num("TFB_IPO_SEASON_SESSIONS", 30, 5, 120)),
        "min_deal_m": _env_num("TFB_IPO_MIN_DEAL_M", 100, 0, 100000),
        "lockup_days": int(_env_num("TFB_IPO_LOCKUP_DAYS", 180, 30, 720)),
        "lockup_guard": int(_env_num("TFB_IPO_LOCKUP_GUARD", 10, 0, 60)),
        "rows": int(_env_num("TFB_IPO_ROWS", 40, 5, 200)),
    }


# ----------------------------------------------------------------------------- #
# The feed (network) and its rows (pure)
# ----------------------------------------------------------------------------- #
def eodhd_ipos(start: _dt.date, end: _dt.date) -> List[Dict[str, Any]]:  # pragma: no cover - network
    """The provider's raw IPO rows whose first-trade date is between the two days. Raises on any failure."""
    key = _env("EODHD_API_KEY")
    if not key:
        raise RuntimeError("EODHD_API_KEY is not set")
    from scripts.universe_maintenance import Eodhd  # noqa: PLC0415 - the one EODHD client of the universe scripts
    data = Eodhd(key)._json("calendar/ipos", {"from": start.isoformat(), "to": end.isoformat()})
    rows = data.get("ipos") if isinstance(data, dict) else data
    if not isinstance(rows, list):
        raise RuntimeError("the calendar answered without an ipos list")
    return [r for r in rows if isinstance(r, dict)]


def market_of(code: str, exchange: str) -> str:
    c, x = code.upper(), exchange.upper()
    if c.endswith(".SR") or any(v in x for v in SA_VENUES):
        return "SA"
    if c.endswith(".US") or (("." not in c) and any(v in x for v in US_VENUES)):
        return "US"
    return "other"


def vs_range(offer: Optional[float], low: Optional[float], high: Optional[float]) -> str:
    """Where the offer price sits in its indicated range, in words ('' when any of the three is unknown)."""
    if offer is None or low is None or high is None or high < low:
        return ""
    if offer > high + 1e-9:
        return "above the range"
    if offer < low - 1e-9:
        return "below the range"
    if abs(offer - high) <= 1e-9 and high > low:
        return "top of the range"
    if abs(offer - low) <= 1e-9 and high > low:
        return "bottom of the range"
    return "inside the range"


def normalize(raw: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """One deal from one raw row of the feed, or None for a row with neither a ticker nor a name."""
    get = lambda *keys: next((raw[k] for k in keys if raw.get(k) not in (None, "")), "")  # noqa: E731
    code, name = text(get("code", "Code")).upper(), text(get("name", "Name"))
    if not code and not name:
        return None
    exchange = text(get("exchange", "Exchange"))
    market = market_of(code, exchange)
    symbol = (code if "." in code else code + {"US": ".US", "SA": ".SR"}.get(market, "")) if code else ""
    low, high = num(get("price_from")), num(get("price_to"))
    offer, shares = num(get("offer_price")), num(get("shares"))
    px = offer if offer is not None else ((low + high) / 2.0 if low is not None and high is not None else None)
    deal = text(get("deal_type", "DealType")).capitalize()
    ccy = text(get("currency", "Currency")).upper() or MARKET_CCY.get(market, "")
    deal_m = round(px * shares / 1e6, 2) if px is not None and shares is not None else None
    # Codex P2 on #1130: the size floor is in USD, so a deal is compared in USD (a SAR deal at the peg; a deal in
    # another currency has no USD size and is not held to the floor)
    usd = round(deal_m * TO_USD[ccy], 2) if deal_m is not None and ccy in TO_USD else None
    return {"deal_key": symbol or "name:" + re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")[:60],
            "symbol": symbol, "name": name, "exchange": exchange, "market": market,
            "ccy": ccy, "deal_type": deal,
            "start": day_of(get("start_date", "date", "Date")), "filed": day_of(get("filing_date")),
            "amended": day_of(get("amended_date")), "price_low": low, "price_high": high, "offer_price": offer,
            "shares": shares, "deal_m": deal_m, "deal_usd_m": usd,
            "vs_range": vs_range(offer, low, high),
            "kind": "blank-check" if _BLANK_RE.search(name) else "company"}


def deals_of(raw: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """One row per deal: a priced line wins over the others, then the later first-trade date, then the first read."""
    best: Dict[str, Dict[str, Any]] = {}
    for r in raw:
        d = normalize(r) if isinstance(r, dict) else None
        if d is None:
            continue
        old = best.get(d["deal_key"])
        rank = lambda x: (1 if x["deal_type"] == "Priced" else 0, x["start"] or _dt.date.min)  # noqa: E731
        if old is None or rank(d) > rank(old):
            best[d["deal_key"]] = d
    return list(best.values())


def sessions_from(first: _dt.date, last: _dt.date, market: str) -> int:
    """Trading days from `first` to `last`, both counted (weekdays of the market; holidays are not modelled)."""
    days = SESSION_DAYS.get(market, SESSION_DAYS["US"])
    n, d = 0, first
    while d <= last:
        n += 1 if d.weekday() in days else 0
        d += _dt.timedelta(days=1)
    return n


def stage_of(d: Dict[str, Any], today: _dt.date, season: int) -> Tuple[str, str, Optional[int]]:
    """(stage, the stage in words, sessions traded or None)."""
    start, deal = d.get("start"), d.get("deal_type") or ""
    if start is None:
        return "FILED", "filed, no first-trade date yet", None
    if start > today or (start == today and deal != "Priced" and d.get("offer_price") is None):
        days = (start - today).days
        when = ("first trade %s (in %d day%s)" % (start.isoformat(), days, "" if days == 1 else "s") if days else
                "first trade expected today, not priced yet")
        if deal == "Priced":
            return "PRICED", "priced; " + when, None
        if deal == "Filed":
            return "FILED", "filed; " + when, None
        return "EXPECTED", "expected; " + when, None
    if deal != "Priced" and d.get("offer_price") is None:
        return "DATE PASSED", "expected %s; the date passed without a price" % start.isoformat(), None
    n = max(1, sessions_from(start, today, d.get("market") or "US"))
    if start == today:
        return "FIRST DAY", "first trade today", 1
    if n <= season:
        return "SEASONING", "session %d of %d" % (n, season), n
    return "SEASONED", "%d sessions traded" % n, n


def reading_of(d: Dict[str, Any], today: _dt.date, k: Dict[str, Any]) -> str:
    """What the rules say about one deal, in words. Observe only: no order follows from it."""
    if d["kind"] == "blank-check":
        return "LEFT OUT: a blank-check company"
    if d.get("deal_usd_m") is not None and d["deal_usd_m"] < k["min_deal_m"]:
        return "LEFT OUT: the deal is under %s million USD" % fmt(k["min_deal_m"], 0)
    size = "" if d.get("deal_usd_m") is not None else " (deal size not known yet)"
    stage = d["stage"]
    if stage == "DATE PASSED":
        return "CHECK: postponed or withdrawn?"
    if stage in ("FILED", "EXPECTED", "PRICED"):
        return "WATCH: no buy before the first trade, none on the first day" + size
    if stage in LISTED:
        return "NO BUY: first %d sessions (%d to go)" % (k["season"], max(0, k["season"] - (d.get("sessions") or 0)))
    lock = d.get("lockup")
    if lock is not None and today <= lock and sessions_from(today, lock, d["market"]) - 1 <= k["lockup_guard"]:
        return "NO NEW BUY: the lock-up ends about %s" % lock.isoformat()
    return "SEASONED: the universe lane decides" + size


def assess(deals: Sequence[Dict[str, Any]], today: _dt.date, k: Dict[str, Any],
           prev: Optional[Dict[str, str]] = None) -> List[Dict[str, Any]]:
    """Each deal with its stage, sessions, estimated lock-up end, reading and change against the previous snapshot
    (prev: {deal_key: stage}; None = there is no previous snapshot, so nothing is called new)."""
    out: List[Dict[str, Any]] = []
    for d in deals:
        d = dict(d)
        d["stage"], d["stage_detail"], d["sessions"] = stage_of(d, today, k["season"])
        d["lockup"] = (d["start"] + _dt.timedelta(days=k["lockup_days"])
                       if d.get("start") is not None and d["stage"] in LISTED + ("SEASONED",) else None)
        d["reading"] = reading_of(d, today, k)
        was = None if prev is None else prev.get(d["deal_key"])
        d["change"] = "" if prev is None else ("NEW" if was is None else "" if was == d["stage"] else "was " + was)
        out.append(d)
    return out


def counts_of(rows: Sequence[Dict[str, Any]]) -> Dict[str, int]:
    shown = [d for d in rows if d["market"] != "other"]
    kept = [d for d in shown if not d["reading"].startswith("LEFT OUT")]
    return {"read": len(rows), "us": sum(1 for d in rows if d["market"] == "US"),
            "sa": sum(1 for d in rows if d["market"] == "SA"), "other": len(rows) - len(shown),
            "upcoming": sum(1 for d in kept if d["stage"] in UPCOMING),
            "listed": sum(1 for d in kept if d["stage"] in LISTED),
            "seasoned": sum(1 for d in kept if d["stage"] == "SEASONED"),
            "blank": sum(1 for d in shown if d["kind"] == "blank-check"),
            "small": sum(1 for d in shown if d["reading"].startswith("LEFT OUT: the deal")),
            "new": sum(1 for d in kept if d["change"] == "NEW"),
            "changed": sum(1 for d in kept if d["change"].startswith("was "))}


# ----------------------------------------------------------------------------- #
# BigQuery (the frozen snapshots)
# ----------------------------------------------------------------------------- #
def sql_frozen(ds: str, day: _dt.date) -> str:
    return "SELECT COUNT(*) AS n FROM `%s.%s` WHERE seen_date = DATE '%s'" % (ds, TABLE, day.isoformat())


def sql_day(ds: str, day: _dt.date) -> str:
    return "SELECT * FROM `%s.%s` WHERE seen_date = DATE '%s'" % (ds, TABLE, day.isoformat())


def sql_prev(ds: str, day: _dt.date) -> str:
    return ("SELECT CAST(seen_date AS STRING) AS seen_date, deal_key, stage FROM `%s.%s` WHERE seen_date = (SELECT "
            "MAX(seen_date) FROM `%s.%s` WHERE seen_date < DATE '%s')" % (ds, TABLE, ds, TABLE, day.isoformat()))


def frozen_row(d: Dict[str, Any], base: Dict[str, Any]) -> Dict[str, Any]:
    iso = lambda v: v.isoformat() if v is not None else None  # noqa: E731
    return dict(base, deal_key=d["deal_key"], symbol=d["symbol"] or None, name=d["name"] or None,
                exchange=d["exchange"] or None, market=d["market"], ccy=d["ccy"] or None,
                deal_type=d["deal_type"] or None, stage=d["stage"], stage_detail=d["stage_detail"],
                start_date=iso(d.get("start")), filing_date=iso(d.get("filed")), amended_date=iso(d.get("amended")),
                price_low=d.get("price_low"), price_high=d.get("price_high"), offer_price=d.get("offer_price"),
                shares=d.get("shares"), deal_m=d.get("deal_m"), deal_usd_m=d.get("deal_usd_m"), vs_range=d.get("vs_range") or None, kind=d["kind"],
                sessions=d.get("sessions"), lockup_date=iso(d.get("lockup")), reading=d["reading"],
                change=d.get("change") or None)


def from_frozen(rows: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The day's deals back from its frozen rows (BigQuery answers every value as text)."""
    out: List[Dict[str, Any]] = []
    for r in rows:
        if text(r.get("deal_key")) in ("", MARKER):
            continue
        n = num(r.get("sessions"))
        out.append({"deal_key": text(r.get("deal_key")), "symbol": text(r.get("symbol")), "name": text(r.get("name")),
                    "exchange": text(r.get("exchange")), "market": text(r.get("market")) or "other",
                    "ccy": text(r.get("ccy")), "deal_type": text(r.get("deal_type")), "stage": text(r.get("stage")),
                    "stage_detail": text(r.get("stage_detail")), "start": day_of(r.get("start_date")),
                    "filed": day_of(r.get("filing_date")), "amended": day_of(r.get("amended_date")),
                    "price_low": num(r.get("price_low")), "price_high": num(r.get("price_high")),
                    "offer_price": num(r.get("offer_price")), "shares": num(r.get("shares")),
                    "deal_m": num(r.get("deal_m")), "deal_usd_m": num(r.get("deal_usd_m")),
                    "vs_range": text(r.get("vs_range")),
                    "kind": text(r.get("kind")) or "company", "sessions": int(n) if n is not None else None,
                    "lockup": day_of(r.get("lockup_date")), "reading": text(r.get("reading")),
                    "change": text(r.get("change"))})
    return out


# ----------------------------------------------------------------------------- #
# The page
# ----------------------------------------------------------------------------- #
def page_is_current(book, day: _dt.date) -> bool:
    """True when the page's second row names today's snapshot."""
    try:
        got = book.worksheet(TAB).get("A1:A2")
    except Exception as e:  # noqa: BLE001
        if type(e).__name__ == "WorksheetNotFound":
            return False
        raise
    return any(r and ("Snapshot %s " % day.isoformat()) in text(r[0]) for r in list(got)[:2])


def page_rows(rows: Sequence[Dict[str, Any]], k: Dict[str, Any], stamp: str, prev_day: str,
              notes: Sequence[str] = (), first: bool = False) -> List[List[Any]]:
    def line(*cells: Any) -> List[Any]:
        return (list(cells) + [""] * WIDTH)[:WIDTH]

    c = counts_of(rows)
    shown = [d for d in rows if d["market"] != "other" and not d["reading"].startswith("LEFT OUT")]
    far = _dt.date.max
    up = sorted([d for d in shown if d["stage"] in UPCOMING], key=lambda d: (d["start"] or far, d["deal_key"]))
    new = sorted([d for d in shown if d["stage"] in LISTED], key=lambda d: (d["start"] or far, d["deal_key"]), reverse=True)
    old = sorted([d for d in shown if d["stage"] == "SEASONED"], key=lambda d: (d["start"] or far, d["deal_key"]), reverse=True)
    rng = lambda d: ("%s - %s" % (fmt(d["price_low"]), fmt(d["price_high"]))  # noqa: E731
                     if d.get("price_low") is not None and d.get("price_high") is not None else "")
    mkt = lambda d: "%s%s" % (d["exchange"] or d["market"], " (Saudi)" if d["market"] == "SA" else "")  # noqa: E731
    iso = lambda v: v.isoformat() if v is not None else ""  # noqa: E731
    out: List[List[Any]] = [
        line("IPO WATCH - every new listing, followed from its filing to the end of its seasoning"),
        line("Snapshot %s Riyadh | ipo_watch %s | OBSERVE ONLY: nothing here places an order, adds a symbol or changes "
             "a plan." % (stamp, __version__)),
        line("Feed: %d deal(s) read - US %d, Saudi %d, other markets %d (not shown) | not trading yet %d | first %d "
             "sessions %d | seasoned %d | left out %d (blank-check %d, under %s million USD %d)" % (
                 c["read"], c["us"], c["sa"], c["other"], c["upcoming"], k["season"], c["listed"], c["seasoned"],
                 c["blank"] + c["small"], c["blank"], fmt(k["min_deal_m"], 0), c["small"])),
        line("First snapshot: nothing is marked new yet" if first else
             "Since the %s: %d new, %d moved to another stage" % (
                 "snapshot of " + prev_day if prev_day else "previous snapshot", c["new"], c["changed"])),
    ]
    for note in notes:
        out.append(line("NOTE: " + note))
    out += [line(), line("NOT TRADING YET (%d) - no money at risk; the first trade is not a buy" % len(up)),
            line("#", "Symbol", "Name", "Exchange", "Stage", "First trade", "Price range", "Offer", "Shares (M)",
                 "Deal (M USD)", "Reading", "Change")]
    for i, d in enumerate(up[:k["rows"]], 1):
        out.append(line(i, d["symbol"], d["name"], mkt(d), d["stage"], iso(d["start"]), rng(d), fmt(d["offer_price"]),
                        fmt(d["shares"] / 1e6 if d.get("shares") else None, 1), fmt(d["deal_usd_m"], 0), d["reading"],
                        d["change"]))
    if not up:
        out.append(line("", "none in the feed's window"))
    for title, block in (("JUST LISTED (%d) - first %d sessions: NO BUY" % (len(new), k["season"]), new),
                         ("SEASONED (%d) - listed in the last %d days and past %d sessions" % (len(old), k["back"], k["season"]), old)):
        out += [line(), line(title),
                line("#", "Symbol", "Name", "Exchange", "Stage", "First trade", "Offer", "Offer vs range", "Deal (M USD)",
                     "Lock-up ends (est.)", "Reading", "Change")]
        for i, d in enumerate(block[:k["rows"]], 1):
            out.append(line(i, d["symbol"], d["name"], mkt(d), "%s (%s)" % (d["stage"], d["stage_detail"]),
                            iso(d["start"]), fmt(d["offer_price"]), d["vs_range"], fmt(d["deal_usd_m"], 0),
                            iso(d.get("lockup")), d["reading"], d["change"]))
        if not block:
            out.append(line("", "none"))
        elif len(block) > k["rows"]:
            out.append(line("", "%d more not shown" % (len(block) - k["rows"])))
    out += [line(), line("HOW TO READ THIS PAGE"),
            line("Stages: FILED (no date) -> EXPECTED (a date and a range) -> PRICED (the offer price is set) -> FIRST "
                 "DAY -> SEASONING (session n of %d) -> SEASONED. DATE PASSED: an expected date went by without a "
                 "price." % k["season"]),
            line("Why no buy in the first %d sessions: the first-day gain goes to holders allotted at the offer price. "
                 "Bought at the first close, the average US IPO of 1980-2024 lagged the market by 20.5 points over "
                 "three years (Ritter, 9,253 IPOs)." % k["season"]),
            line("The lock-up end is an estimate: the first trade + %d days. No new buy in the %d sessions before it. "
                 "Left out: a blank-check company, and a deal under %s million USD (a SAR deal at 3.75)." % (
                     k["lockup_days"], k["lockup_guard"], fmt(k["min_deal_m"], 0))),
            line("After seasoning, a listing enters Global_Markets through the universe lane (TFB_UNIVERSE_IPO, the "
                 "owner's switch); the engine then scores it like any other share, and the owner approves every order."),
            line("Saudi offerings: the feed carries them rarely or never. A Saudi retail window (subscribing at the "
                 "offer price through a receiving agent) is the owner's own step; a Saudi source is the next version."),
            line("Each day's snapshot is frozen once in BigQuery ipo_watch_log and never redrawn.")]
    return out


# ----------------------------------------------------------------------------- #
# One run
# ----------------------------------------------------------------------------- #
def run_once(dry_run: bool, book=None, session=None, now: Optional[_dt.datetime] = None, query=None,
             ensure=None, load=None, fetch: Optional[Callable[[_dt.date, _dt.date], List[Dict[str, Any]]]] = None) -> int:
    now = now or _dt.datetime.now(UTC)
    if not enabled():
        _out("TFB_IPO_WATCH is off: nothing read, nothing written")
        return 0
    local = now.astimezone(RIYADH)
    day = local.date()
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

    def ask(sql: str, what: str) -> Optional[List[Dict[str, Any]]]:
        """The rows; [] when the table does not exist yet; None (after an ERROR line) on any other refusal."""
        try:
            return list(query(session, project, location, sql) or [])
        except RuntimeError as e:
            if "Not found" in text(e):
                return []
            _out("ERROR: %s not read (%s); nothing written" % (what, type(e).__name__))
            return None

    got = ask(sql_frozen(ds, day), "the frozen snapshots were")
    if got is None:
        return 2
    frozen = int(num((got or [{}])[0].get("n")) or 0)
    try:
        if book is None and not dry_run:
            from scripts.run_calendar_sync import _open_book  # noqa: PLC0415
            book = _open_book()
        from scripts.sheets_quota import call as _quota_call  # noqa: PLC0415
        from scripts.daily_plan import write_grid  # noqa: PLC0415
    except Exception as e:  # noqa: BLE001
        _out("ERROR: %s while opening the workbook; nothing written" % type(e).__name__)
        return 2

    def publish(page: List[List[Any]], rc: int) -> int:
        try:
            _quota_call(lambda: write_grid(book, TAB, page, WIDTH, 80), _SLEEP, _out, "writing %s" % TAB)
        except Exception as e:  # noqa: BLE001
            _out("ERROR: %s: the page was not written" % type(e).__name__)
            return 2
        _out("wrote the %s page (%d rows)" % (TAB, len(page)))
        return rc

    stamp = local.strftime("%Y-%m-%d %H:%M")
    if frozen and not dry_run:                    # once a day: a frozen snapshot is never redrawn
        try:
            current = _quota_call(lambda: page_is_current(book, day), _SLEEP, _out, "reading %s" % TAB)
        except Exception as e:  # noqa: BLE001
            _out("ERROR: %s while reading the page; nothing written" % type(e).__name__)
            return 2
        if current:
            _out("today's snapshot is already frozen (%d row(s)) and on the page; nothing changes" % frozen)
            return 0
        got = ask(sql_day(ds, day), "today's frozen snapshot was")
        if got is None:
            return 2
        rows = from_frozen(got)
        _out("today's snapshot is frozen but not on the page: rebuilt from %d frozen row(s)" % len(got))
        return publish(page_rows(rows, k, stamp, "", ["rebuilt from today's frozen snapshot (the first write of the "
                                                      "page did not complete)"]), 0)
    try:
        raw = (fetch or eodhd_ipos)(day - _dt.timedelta(days=k["back"]), day + _dt.timedelta(days=k["ahead"]))
    except Exception as e:  # noqa: BLE001 - a failed read leaves the previous page in place
        _out("ERROR: the IPO calendar was not read (%s); nothing written" % type(e).__name__)
        return 2
    got = ask(sql_prev(ds, day), "the previous snapshot was")
    if got is None:
        return 2
    prev = {text(r.get("deal_key")): text(r.get("stage")) for r in got if text(r.get("deal_key")) not in ("", MARKER)}
    prev_day = text(got[0].get("seen_date")) if got else ""
    rows = assess(deals_of(raw), day, k, prev if got else None)
    c = counts_of(rows)
    _out("feed: %d row(s) read, %d deal(s) - US %d, Saudi %d, other %d | not trading yet %d | first sessions %d | "
         "seasoned %d | left out %d | new %d | stage changed %d" % (
             len(raw), c["read"], c["us"], c["sa"], c["other"], c["upcoming"], c["listed"], c["seasoned"],
             c["blank"] + c["small"], c["new"], c["changed"]))
    if dry_run:
        _out("dry run: %d page row(s) computed, nothing written" % len(page_rows(rows, k, stamp, prev_day, (), not got)))
        return 0
    base = {"seen_date": day.isoformat(), "captured_at": now.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "run_id": run_id}
    frozen_rows = [frozen_row(d, base) for d in rows] or [
        dict(base, deal_key=MARKER, market="other", stage="FILED", kind="company",
             reading="the feed carried no deal: the day is frozen")]
    notes: List[str] = []
    rc = 0
    try:
        if ensure is None or load is None:
            import archive_symbol_deep as asd  # noqa: PLC0415 - same folder: the BigQuery loader
            ensure, load = ensure or asd.ensure_table, load or asd.load
        ensure(session, project, dataset, TABLE, spec=SPEC)
        n = load(session, project, dataset, location, TABLE, day.isoformat(), frozen_rows, run_id, schema=SCHEMA)
        _out("froze %d row(s) into %s$%s" % (n, TABLE, day.strftime("%Y%m%d")))
    except Exception as e:  # noqa: BLE001 - the page is still written; the next run tries again
        _out("ERROR: the snapshot was not frozen (%s)" % type(e).__name__)
        notes.append("this snapshot was not frozen in BigQuery; the next run tries again")
        rc = 1
    return publish(page_rows(rows, k, stamp, prev_day, notes, not got), rc)


def main(argv: Optional[Sequence[str]] = None, **kw) -> int:
    ap = argparse.ArgumentParser(description="TFB IPO Watch (new listings from filing to seasoning; observe only)")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(list(argv) if argv is not None else None)
    return run_once(a.dry_run, **kw)


if __name__ == "__main__":
    sys.exit(main())
