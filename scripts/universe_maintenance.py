#!/usr/bin/env python3
"""scripts/universe_maintenance.py -- Global_Markets universe maintenance v1.2.0 (2026-12-08)
v1.2.0 (2026-12-08) -- OTHER MARKETS IN DOLLARS, AND WEAK NAMES OUT.
WHY (owner, 8 Dec 2026 01:12 Riyadh): add the other markets, traded in dollars, for diversification and a
better return; the system must add the best missing names and remove incomplete or poor ones on its own.
Read on 8 Dec: since 29 Nov every weekly additions run found nothing ("added: none" - the US top 1,000 is
all on the page); 75 of the 81 largest foreign companies already trade on the page through their US
dollar line, and four of the six missing (HSBC, Unilever, RELX, Lloyds) are refused only because their
London line is on the page ("same company"), although a London line cannot be funded (the Daily Plan
funds dollars only); of the 4,933 US rows, 401 trade under USD 1, 1,041 are worth under USD 100 million
and 28 carry a blank-check (SPAC) name - none of them ever leaves.
WHAT (two new lanes, each with its own switch; v1.1.0 behaviour is unchanged when both are off):
  6. USD LINE -- TFB_UNIVERSE_USD_LINE = off | observe (DEFAULT) | enforce. A screener candidate whose
     company is on the page ONLY through lines outside the US (every line has a non-US suffix: VOD.L,
     ASML.AS) is no longer refused as "same company": its US dollar line goes through every other
     addition filter, the foreign-issuer filter excepted (that line is the reason it is added). A
     company with any US line on the page is still refused, as before. In observe the candidate is
     reported ("USD line of a company listed only abroad") and not added, with no fundamentals call.
  7. WEAK NAMES -- TFB_UNIVERSE_QUALITY = off | observe (DEFAULT) | enforce; read only when the park
     lane is not off. A `.US` row whose Current Price is under TFB_UNIVERSE_PENNY_USD (1.00), whose
     Market Cap is under TFB_UNIVERSE_MICRO_CAP_M (50 = USD 50 million), or whose name is a blank-check
     company ("Acquisition Corp", "SPAC", "Merger Corp", "blank check") joins `_Universe_Watch` with a
     "quality: weak:" reason, counted like any quality row: a row that reads well one day leaves the
     watch and its count restarts, so only a name that stays weak for TFB_UNIVERSE_PARK_DAYS (20)
     trading days in a row is parked. It is parked through the park lane (same cap, same row floor,
     never a held symbol) and only when this lane is enforce; in observe it is reported as "would park".
     A blank cell never flags; a held name is never parked.
GATE: a lane writes only when TFB_UNIVERSE_MAINT is enforce AND its own switch is enforce. The workflow
maps, from 1.2.0, TFB_UNIVERSE_IPO, TFB_UNIVERSE_USD_LINE and TFB_UNIVERSE_QUALITY to enforce and
TFB_UNIVERSE_ADD_FOREIGN to 1 when their repository variables are empty (owner approval, 8 Dec).
Rollback: the repository variables TFB_UNIVERSE_USD_LINE=off and TFB_UNIVERSE_QUALITY=off give v1.1.0
exactly; TFB_UNIVERSE_IPO=observe and TFB_UNIVERSE_ADD_FOREIGN=0 give the v1.1.0 defaults.
--- v1.1.0 (2026-11-22) ---

v1.1.0 (2026-11-22) -- NEW LISTINGS, STALE PRICE BARS, AND A PARKED LIST.
WHY (owner request, 22 Nov 2026): "new IPOs should be added automatically ... the bad symbols should be
removed ... automatic, without need me". v1.0.0 adds only from the US top 1,000 by market value, so a
new listing arrives only once it is that large; and it watches only rows the sync could not READ. On
22 Nov the page carried 41 rows whose block reason is "Stale price bar (provider data N session(s)
old)" (one 98 sessions old) and 26 whose identity has never verified: each is refreshed every day, so
none was red, none was watched, and none could ever leave.
WHAT (two new lanes, each with its own switch; v1.0.0 behaviour is unchanged when both are off):
  4. NEW LISTINGS -- TFB_UNIVERSE_IPO = off | observe (DEFAULT) | enforce. In the weekly additions
     run, EODHD's IPO calendar is read for the last TFB_UNIVERSE_IPO_MAX_DAYS (180) days. A PRICED US
     listing that began trading at least TFB_UNIVERSE_IPO_MIN_DAYS (30) days ago, is missing from the
     page and is worth at least TFB_UNIVERSE_IPO_MIN_CAP_M (1,000 = USD 1.0 billion) goes through
     every v1.0.0 addition filter (Common Stock, NYSE / Nasdaq venue, same-company match,
     _Retired_Symbols, foreign issuer, owner exclusion policy). At most TFB_UNIVERSE_IPO_MAX (5) a
     week, inside the same weekly cap and row cap as the top-1,000 additions, and ahead of them.
  5. QUALITY WATCH AND PARK -- TFB_UNIVERSE_PARK = off | observe (DEFAULT) | enforce. A row that reads
     well but whose Block Reason is a stale price bar or an unverified identity joins `_Universe_Watch`
     with a "quality:" reason. A stale bar counts its own sessions, so a bar 98 sessions old is 98
     days of evidence on the first run. From there:
       - a `.US` row absent from the active US list is retired by the v1.0.0 rule (delisted);
       - any other quality row, and a non-US row unreadable for the same time, is PARKED once it
         reaches TFB_UNIVERSE_PARK_DAYS (20) trading days: appended to `_Retired_Symbols` with a
         reason that starts "parked", so the sync's retirement seam removes it.
     Never parked: a held symbol, an unreadable `.US` row still on the active list (a data problem on
     our side), anything past the shared per-run cap or below the row floor.
     A parked row comes back the same way a retired one does: delete its `_Retired_Symbols` line and
     paste the symbol into Global_Markets column A. v1.1.0 does not bring it back by itself.
A lane in observe is computed and reported even when TFB_UNIVERSE_MAINT is enforce; it writes only
when both the main mode and its own switch are enforce. Not in v1.1.0: additions outside the US (the
row cap leaves 148 seats, the account funds US dollars only, and Market_Leaders is an owner-approved
roster), and removal for low traded value (the row floor leaves room for 90 removals).
Rollback: TFB_UNIVERSE_IPO=off and TFB_UNIVERSE_PARK=off give v1.0.0 exactly.

--- v1.0.0 (2026-10-20) ---

WHY (owner request, 20 Oct 2026): the Global_Markets universe is maintained by hand (the 18 Oct
Top-200 additions paste, the 196-row retirement list of the same day). Dead tickers stay on the
page, fail every provider leg and pull the coverage gates down; important new companies arrive only
when someone remembers. The owner asked for automatic additions with the US market first, and for
dead rows to be flagged red (27_Decision_Pages_v2 v1.2.24) and removed once confirmed dead.

WHAT (one run = three parts; no other tab of the workbook changes):
  1. WATCH (every run). A Global_Markets row the sync could not read is "red" -- the same predicate
     as the v1.2.24 red-row rule: the Warnings cell carries acquisition_status:unavailable|preserved,
     identity_quarantined or quote_current_price_missing, or Last Updated (UTC) is blank or older
     than TFB_UNIVERSE_STALE_DAYS (2) days. `_Universe_Watch` keeps one streak per red symbol: +1 on
     each weekday (UTC) it is seen red; the first run that reads it well again drops it (the streak
     restarts from zero, exactly like the red colour clears).
  2. RETIRE (every run). A `.US` row red for >= TFB_UNIVERSE_RED_DAYS (10) trading days that is
     ABSENT from EODHD's active US exchange list (delisted, merged or renamed) is appended to
     `_Retired_Symbols` with Page = Global_Markets. The sync's own retirement seam
     (run_dashboard_sync v6.64.0) removes it on its next write when TFB_SYNC_RETIRE_TAB=enforce.
     Never: a symbol held on My_Portfolio (and nothing at all when My_Portfolio cannot be found), a
     symbol still on the active list (a data problem, not a delisting), a non-US row (no confirmable
     list in v1.0.0 -- reported for a manual check), more than TFB_UNIVERSE_RETIRE_MAX (25) per run, or
     below TFB_UNIVERSE_MIN_ROWS (6,512 = the publication floor of finalize_decision_publication.py)
     once the rows `_Retired_Symbols` already lists for the page are counted as gone.
  3. ADD (once a week, from TFB_UNIVERSE_ADD_WEEKDAY = SUN, Riyadh). The largest US common stocks by
     market cap (EODHD screener, top TFB_UNIVERSE_SCREEN_N = 1,000) that are missing from the page
     are appended to its column A, at most TFB_UNIVERSE_ADD_MAX (25) per week and never above
     TFB_UNIVERSE_MAX_ROWS (6,750 = the name-identity roster bound) counting the rows on the page now
     (a planned retirement frees no seat until the sync removes it). Not added: a symbol already on
     the page (also as a bare ticker) or on `_Retired_Symbols`; the same company under another line,
     ADR or share class (normalised-name match against every row); anything that is not a Common
     Stock on NYSE / Nasdaq / NYSE American / Arca / Cboe BZX (no OTC); a foreign issuer
     (fundamentals country not US) unless TFB_UNIVERSE_ADD_FOREIGN=1; Israeli-domiciled or
     Israeli-founded companies (owner policy 28 Jul 2026: ISIN IL, fundamentals country or address
     Israel, or config/universe_exclusions.json).

MODES -- TFB_UNIVERSE_MAINT = off (DEFAULT: nothing is read or written) | observe | enforce.
  observe  computes everything and writes only its own tabs (`_Universe_Watch`, `_Universe_Report`)
           plus one `_Run_Log` row. Global_Markets and `_Retired_Symbols` are untouched; the report
           lists what enforce would add and retire.
  enforce  also appends the additions to Global_Markets column A and the retirements to
           `_Retired_Symbols`. Degrades to observe when the pure self-test fails.
The workflow skips a run while a Daily Sync is queued or in progress, and enforce repeats that check
right before its writes (a sync in flight or an unknown state defers them to the next run). The
weekly marker is written before the page append, so a failure later in the run can never add a
second batch in the same week. Every read precedes the first write; an unreadable tab stops the run
with nothing written. Rollback: TFB_UNIVERSE_MAINT=off. Appended rows are ordinary rows (delete them,
or list them on `_Retired_Symbols`); retired rows come back by deleting their `_Retired_Symbols` line
and pasting the symbol into Global_Markets column A.
"""
from __future__ import annotations

import argparse
import base64
import datetime as dt
import json
import os
import re
import sys
import tempfile
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

SCRIPT_VERSION = "1.2.0"
PAGE = "Global_Markets"
WATCH_TAB = "_Universe_Watch"
REPORT_TAB = "_Universe_Report"
RUNLOG_TAB = "_Run_Log"
HELD_TAB = "My_Portfolio"
WATCH_HEADER = ["Symbol", "First Red (UTC)", "Last Red (UTC)", "Red Trading Days", "Reason", "Name"]
RETIRE_HEADER = ["Symbol", "Retired On", "Reason", "Replacement", "Page"]
STATE_LABEL = "Last additions run (Riyadh date)"
EXCLUSIONS_PATH = Path(__file__).resolve().parents[1] / "config" / "universe_exclusions.json"
WEEKDAYS = ("MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN")
# Same venue set as scripts/name_identity_evidence.py US_VENUES (+ the legacy AMEX spelling).
US_VENUES = {"NYSE", "NASDAQ", "NYSE ARCA", "BATS", "NYSE MKT", "NYSE AMERICAN", "AMEX"}
US_LIST_MIN = 5000          # a shorter active US list is treated as a partial download
RIYADH = dt.timedelta(hours=3)

RED_RE = re.compile(r"acquisition_status:(unavailable|preserved)|identity_quarantined|quote_current_price_missing")
# v1.1.0: rows that READ well and still cannot be used; the wording is the engine's own Block Reason.
STALE_BAR_RE = re.compile(r"stale price bar \(provider data (\d+) session", re.I)
IDENTITY_RE = re.compile(r"identity unverified", re.I)
QUALITY = "quality: "
WEAK = "weak: "                     # v1.2.0: the reason stem of the weak-name lane (after QUALITY)
SHELL_RE = re.compile(r"acquisition\s+(corp|co\b|company|inc|ltd|limited|holdings)|merger\s+corp|blank\s+check"
                      r"|\bspac\b", re.I)
LANES = ("off", "observe", "enforce")
_US_CODE = re.compile(r"^[A-Z][A-Z0-9]{0,5}(-[A-Z])?$")
_NAME_DROP = {
    "inc", "incorporated", "corp", "corporation", "co", "company", "plc", "ltd", "limited", "llc", "lp",
    "holdings", "holding", "group", "sa", "ag", "nv", "se", "spa", "asa", "ab", "oyj", "adr", "ads",
    "class", "cl", "a", "b", "c", "ordinary", "shares", "share", "common", "stock", "the", "new",
    "sponsored", "depositary", "receipt", "receipts", "unit", "units",
}


# --------------------------------------------------------------------------- #
# configuration                                                               #
# --------------------------------------------------------------------------- #
def mode() -> str:
    raw = (os.getenv("TFB_UNIVERSE_MAINT") or "off").strip().lower()
    return raw if raw in ("off", "observe", "enforce") else "off"


def env_int(name: str, default: int, lo: int, hi: int) -> int:
    try:
        v = int(float((os.getenv(name) or "").strip()))
    except Exception:
        return default
    return max(lo, min(hi, v))


def env_float(name: str, default: float, lo: float, hi: float) -> float:
    try:
        v = float((os.getenv(name) or "").strip())
    except Exception:
        return default
    if v != v:
        return default
    return max(lo, min(hi, v))


def lane(name: str) -> str:
    """v1.1.0 lane switch: off | observe | enforce; unset or unreadable = observe (reported, never written)."""
    raw = (os.getenv(name) or "observe").strip().lower()
    return raw if raw in LANES else "observe"


def settings() -> Dict[str, Any]:
    wd = (os.getenv("TFB_UNIVERSE_ADD_WEEKDAY") or "SUN").strip().upper()[:3]
    return {
        "ipo": lane("TFB_UNIVERSE_IPO"),
        "ipo_max": env_int("TFB_UNIVERSE_IPO_MAX", 5, 0, 50),
        "ipo_min_days": env_int("TFB_UNIVERSE_IPO_MIN_DAYS", 30, 5, 365),
        "ipo_max_days": env_int("TFB_UNIVERSE_IPO_MAX_DAYS", 180, 30, 730),
        "ipo_min_cap_m": env_int("TFB_UNIVERSE_IPO_MIN_CAP_M", 1000, 50, 1000000),
        "park": lane("TFB_UNIVERSE_PARK"),
        "park_days": env_int("TFB_UNIVERSE_PARK_DAYS", 20, 5, 120),
        "usd_line": lane("TFB_UNIVERSE_USD_LINE"),                                  # v1.2.0
        "quality": lane("TFB_UNIVERSE_QUALITY"),                                    # v1.2.0
        "penny_usd": env_float("TFB_UNIVERSE_PENNY_USD", 1.0, 0.1, 5.0),
        "micro_cap_m": env_int("TFB_UNIVERSE_MICRO_CAP_M", 50, 5, 2000),
        "mode": mode(),
        "add_max": env_int("TFB_UNIVERSE_ADD_MAX", 25, 0, 200),
        "retire_max": env_int("TFB_UNIVERSE_RETIRE_MAX", 25, 0, 200),
        "max_rows": env_int("TFB_UNIVERSE_MAX_ROWS", 6750, 1000, 20000),
        "min_rows": env_int("TFB_UNIVERSE_MIN_ROWS", 6512, 1, 20000),
        "red_days": env_int("TFB_UNIVERSE_RED_DAYS", 10, 3, 60),
        "stale_days": env_int("TFB_UNIVERSE_STALE_DAYS", 2, 1, 14),
        "screen_n": env_int("TFB_UNIVERSE_SCREEN_N", 1000, 100, 1000),
        "fund_max": env_int("TFB_UNIVERSE_FUNDAMENTALS_MAX", 120, 10, 500),
        "add_weekday": wd if wd in WEEKDAYS else "SUN",
        "add_foreign": (os.getenv("TFB_UNIVERSE_ADD_FOREIGN") or "0").strip().lower() in ("1", "true", "on", "yes"),
        "retire_tab": (os.getenv("TFB_SYNC_RETIRE_TAB_NAME") or "").strip() or "_Retired_Symbols",
        "retire_mode": (os.getenv("TFB_SYNC_RETIRE_TAB") or "off").strip().lower(),
    }


# --------------------------------------------------------------------------- #
# pure rules                                                                  #
# --------------------------------------------------------------------------- #
def is_red(warnings: Any, last_utc: Any, today: dt.date, stale_days: int = 2) -> Tuple[bool, str]:
    """(red, reason). Same predicate as the v1.2.24 conditional-format rule."""
    m = RED_RE.search(str(warnings or ""))
    if m:
        return True, m.group(0)
    d = re.match(r"^(\d{4})-(\d{2})-(\d{2})", str(last_utc or "").strip())
    if not d:
        return True, "never read (no Last Updated)"
    try:
        age = (today - dt.date(int(d.group(1)), int(d.group(2)), int(d.group(3)))).days
    except ValueError:
        return True, "unreadable Last Updated"
    if age > stale_days:
        return True, f"no successful update for {age} days"
    return False, ""


def quality_flag(block: Any) -> Tuple[bool, str, int]:
    """v1.1.0 (flagged, reason, sessions). A row the sync reads every day and still cannot use: its
    price bar stopped N sessions ago, or its identity never verified. sessions = N for a stale bar."""
    text = str(block or "")
    m = STALE_BAR_RE.search(text)
    if m:
        n = int(m.group(1))
        return True, f"stale price bar ({n} sessions)", n
    if IDENTITY_RE.search(text):
        return True, "identity unverified", 0
    return False, "", 0


_NUM_RE = re.compile(r"^\(?(-?[0-9]*\.?[0-9]+)\)?\s*([KMBT])?$", re.I)
_NUM_MULT = {"K": 1e3, "M": 1e6, "B": 1e9, "T": 1e12}


def parse_num(cell: Any) -> Optional[float]:
    """v1.2.0 PURE: a sheet cell as a number - 1234.5, "$1,234.50", "USD 3.2B", "350M", "12.3K" -
    or None for a blank, a dash, "N/A" or any other text. A shown value is read as shown."""
    if isinstance(cell, (int, float)) and not isinstance(cell, bool):
        return float(cell) if cell == cell else None
    t = str(cell or "").strip().upper().replace(",", "").replace("$", "").replace("USD", "").strip()
    m = _NUM_RE.match(t)
    if not m:
        return None
    try:
        return float(m.group(1)) * _NUM_MULT.get(m.group(2) or "", 1.0)
    except ValueError:
        return None


def weak_flag(row: Dict[str, Any], penny_usd: float, micro_cap_m: float) -> Tuple[bool, str]:
    """v1.2.0 PURE (flagged, reason) for a `.US` row: a blank-check (SPAC) name, a price under
    penny_usd, a market value under micro_cap_m million. A blank or unreadable cell never flags;
    a row outside the US never flags (its price and value are not in dollars)."""
    sym = str(row.get("symbol") or "").strip().upper()
    if not sym.endswith(".US"):
        return False, ""
    why: List[str] = []
    if SHELL_RE.search(str(row.get("name") or "")):
        why.append("blank-check (SPAC) name")
    px = parse_num(row.get("price"))
    if px is not None and 0 < px < penny_usd:
        why.append(f"price {px:.2f} under {penny_usd:.2f}")
    cap = parse_num(row.get("mcap"))
    if cap is not None and 0 < cap < micro_cap_m * 1e6:
        why.append(f"market value USD {cap / 1e6:.0f}M under {micro_cap_m:.0f}M")
    return (True, WEAK + "; ".join(why)) if why else (False, "")


def is_weak_reason(reason: Any) -> bool:
    return str(reason or "").startswith(QUALITY + WEAK)


def evidence_kind(reason: Any) -> str:
    """v1.2.0: the kind of evidence a watch row counts - "red" (unreadable), "quality" (stale bar,
    identity) or "weak" (the weak-name lane). Each kind keeps its own count (review on PR #1208)."""
    r = str(reason or "")
    return "weak" if is_weak_reason(r) else "quality" if r.startswith(QUALITY) else "red"


def weak_order(reason: Any) -> int:
    """v1.2.0: among rows watched for the same number of days, the worst leaves first: a blank-check
    name, then a price under the floor, then a small market value. Every other reason sorts as 0, so
    the v1.1.0 order of the stale-bar and identity rows is unchanged."""
    r = str(reason or "")
    if not is_weak_reason(r):
        return 0
    return 1 if "blank-check" in r else 2 if "price " in r else 3


def norm_name(name: Any) -> str:
    """Company identity for duplicate detection across lines, ADRs and share classes."""
    s = re.sub(r"[^a-z0-9 ]+", " ", str(name or "").lower().replace("&", " and "))
    return " ".join(t for t in s.split() if t not in _NAME_DROP)


def sym_keys(sym: Any) -> set:
    """A symbol and its US twin spelling (ABC <-> ABC.US): both count as the same line."""
    s = str(sym or "").strip().upper()
    if not s:
        return set()
    out = {s}
    if s.endswith(".US"):
        out.add(s[:-3])
    elif "." not in s:
        out.add(s + ".US")
    return out


def key_set(symbols: Iterable[Any]) -> set:
    out: set = set()
    for s in symbols:
        out |= sym_keys(s)
    return out


def update_watch(prev: Dict[str, Dict[str, Any]], rows: Sequence[Dict[str, Any]], today: dt.date,
                 stale_days: int,
                 weak_of: Optional[Callable[[Dict[str, Any]], Tuple[bool, str]]] = None,
                 ) -> Tuple[Dict[str, Dict[str, Any]], int]:
    """New streak state: a red row keeps or extends its streak (+1 on each new weekday); a row that
    reads well again leaves the watch, so its count restarts. Returns (state, red_today).
    v1.1.0: an unreadable row (red) and a quality flag are two kinds of evidence, and each keeps its
    own count. When a watched row changes kind, its count starts again that day: a stale bar of 98
    sessions that becomes unreadable is 1 red day, not 99, so it still has to stay red for the full
    red_days before the retirement rule can take it (Codex P2 on #1056)."""
    out: Dict[str, Dict[str, Any]] = {}
    iso, weekday = today.isoformat(), today.weekday() < 5
    red_n = 0
    for r in rows:
        red, why = is_red(r.get("warnings"), r.get("last_utc"), today, stale_days)
        sessions = 0
        if red:
            red_n += 1
        else:
            flagged, qwhy, sessions = quality_flag(r.get("block"))      # v1.1.0
            if not flagged and weak_of is not None:                     # v1.2.0
                flagged, qwhy = weak_of(r)
            if not flagged:
                continue
            why = QUALITY + qwhy
        sym = r["symbol"]
        p = prev.get(sym) or {}
        if p and evidence_kind(p.get("reason")) != evidence_kind(why):
            p = {"name": p.get("name")}     # another kind of evidence: its own count starts today
            # (v1.2.0: a weak name is a third kind - a stale bar of 30 sessions that turns into a
            # weak name starts at 1, and a weak name is never carried on by a stale bar; PR #1208)
        days = int(p.get("days") or 0)
        last = str(p.get("last") or "")
        if weekday and last != iso:
            days += 1
            last = iso
        days = max(days, sessions)          # a stale bar is its own evidence: N sessions old = N days
        out[sym] = {"first": p.get("first") or iso, "last": last or iso, "days": days,
                    "reason": why, "name": r.get("name") or p.get("name") or ""}
    return out, red_n


def plan_retire(watch: Dict[str, Dict[str, Any]], rows_on_page: int, held: Optional[Iterable[str]],
                retired: Iterable[str], us_active: Optional[set], red_days: int, min_rows: int,
                retire_max: int, pending: int = 0,
                taken: int = 0) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """(retire, kept). Kept = red long enough but not retired, each with the reason.
    held None = My_Portfolio could not be found: holdings unknown, so nothing is retired (fail closed).
    pending = rows still on the page that _Retired_Symbols already lists for it; the sync removes them
    together with this run's lines once its seam is armed, so they count against the floor first.
    taken (v1.1.0) = slots of the same per-run cap and row floor already planned by an earlier pass."""
    held_k, retired_k = key_set(held or []), key_set(retired)
    room = max(0, min(retire_max - taken, rows_on_page - pending - taken - min_rows))
    retire: List[Dict[str, Any]] = []
    kept: List[Dict[str, Any]] = []
    for sym, w in sorted(watch.items(), key=lambda kv: (-int(kv[1].get("days") or 0), kv[0])):
        days = int(w.get("days") or 0)
        if days < red_days:
            continue
        su = sym.strip().upper()
        item = {"symbol": sym, "name": w.get("name", ""), "days": days, "reason": w.get("reason", "")}
        if su in retired_k:
            continue
        if held is None:
            kept.append(dict(item, why="My_Portfolio not found - holdings unknown, nothing retired"))
        elif sym_keys(su) & held_k:
            kept.append(dict(item, why="held on My_Portfolio - never retired"))
        elif not su.endswith(".US"):
            kept.append(dict(item, why="non-US line - no confirmable exchange list in v1.0.0; check by hand"))
        elif us_active is None:
            kept.append(dict(item, why="US exchange list unavailable this run - not confirmed"))
        elif su[:-3] in us_active:
            kept.append(dict(item, why="still on the active US list - a data problem, not a delisting"))
        elif len(retire) >= room:
            kept.append(dict(item, why=f"cap reached ({retire_max} per run; floor {min_rows} rows after "
                                       f"{pending} already-listed rows) - next run"))
        else:
            retire.append(dict(item, why="delisted: absent from the active US exchange list"))
    return retire, kept


def plan_park(watch: Dict[str, Dict[str, Any]], retire: Sequence[Dict[str, Any]], rows_on_page: int,
              held: Optional[Iterable[str]], retired: Iterable[str], us_active: Optional[set],
              park_days: int, min_rows: int, retire_max: int,
              pending: int = 0, weak_lane: str = "enforce") -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """v1.1.0 (park, kept). Rows the page cannot use for park_days trading days and that the
    retirement rule left in place. A quality row of any market, or a non-US row the sync cannot read.
    Never: a held symbol (nothing at all when holdings are unknown), a `.US` row that is only
    unreadable while still on the active list, a `.US` quality row while the active list is
    unavailable (it may be a delisting, which retires it properly), or past the room left under the
    shared per-run cap and the row floor once this run's retirements are counted."""
    held_k, retired_k = key_set(held or []), key_set(retired)
    gone = {str(r["symbol"]).strip().upper() for r in retire}
    room = max(0, min(retire_max - len(retire), rows_on_page - pending - min_rows - len(retire)))
    park: List[Dict[str, Any]] = []
    kept: List[Dict[str, Any]] = []
    for sym, w in sorted(watch.items(), key=lambda kv: (-int(kv[1].get("days") or 0),
                                                        weak_order(kv[1].get("reason")), kv[0])):
        days = int(w.get("days") or 0)
        su = sym.strip().upper()
        reason = str(w.get("reason") or "")
        quality = reason.startswith(QUALITY)
        if days < park_days or su in gone or su in retired_k:
            continue
        if not quality and su.endswith(".US"):
            continue                        # unreadable but listed: a data problem, never parked
        item = {"symbol": sym, "name": w.get("name", ""), "days": days, "reason": reason}
        cause = reason[len(QUALITY):] if quality else "unreadable non-US line"
        if held is None:
            kept.append(dict(item, why="My_Portfolio not found - holdings unknown, nothing parked"))
        elif sym_keys(su) & held_k:
            kept.append(dict(item, why="held on My_Portfolio - never parked"))
        elif su.endswith(".US") and us_active is None:
            kept.append(dict(item, why="US exchange list unavailable this run - delisting not ruled out"))
        elif is_weak_reason(reason) and weak_lane != "enforce":                   # v1.2.0
            kept.append(dict(item, why=f"weak name for {days} trading days - quality lane {weak_lane}: would park"))
        elif len(park) >= room:
            kept.append(dict(item, why=f"cap reached ({retire_max} per run with retirements; floor {min_rows} rows) - next run"))
        else:
            park.append(dict(item, why=f"parked: {cause} for {days} trading days"))
    return park, kept


def ipo_candidates(ipos: Sequence[Dict[str, Any]], today: dt.date, min_days: int,
                   max_days: int) -> List[Dict[str, Any]]:
    """v1.1.0: priced US listings that began trading between min_days and max_days ago, oldest first,
    in the shape plan_add ranks (Code, Name, MarketCap) plus Date and Exchange."""
    out: List[Dict[str, Any]] = []
    seen: set = set()
    for r in ipos:
        if not isinstance(r, dict) or str(r.get("DealType") or "").strip().lower() != "priced":
            continue
        code = str(r.get("Code") or "").strip().upper()
        venue = str(r.get("Exchange") or "").strip().upper()
        if code.endswith(".US"):
            code = code[:-3]
        elif "." in code or not any(v in venue for v in ("NYSE", "NASDAQ", "BATS", "AMEX")):
            continue                        # another market's line, or a bare code with no US venue
        m = re.match(r"^(\d{4})-(\d{2})-(\d{2})", str(r.get("Date") or "").strip())
        if not m or not _US_CODE.match(code) or code in seen:
            continue
        try:
            day = dt.date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
        except ValueError:
            continue
        age = (today - day).days
        if age < min_days or age > max_days:
            continue
        seen.add(code)
        out.append({"Code": code, "Name": str(r.get("Name") or "").strip(), "MarketCap": None,
                    "Date": day.isoformat(), "Exchange": str(r.get("Exchange") or "").strip()})
    out.sort(key=lambda c: (c["Date"], c["Code"]))
    return out


def ipo_cap_check(min_cap_m: int) -> Callable[[Dict[str, Any], Optional[Dict[str, Any]]], Optional[str]]:
    """v1.1.0: the market-value floor of a new listing, read from fundamentals Highlights."""
    def check(cand: Dict[str, Any], fund: Optional[Dict[str, Any]]) -> Optional[str]:
        hl = (fund or {}).get("Highlights") if isinstance(fund, dict) else None
        try:
            cap = float((hl or {}).get("MarketCapitalization"))
        except (TypeError, ValueError):
            return "market value unknown - not added this week"
        cand["MarketCap"] = cap
        if cap < min_cap_m * 1e6:
            return f"market value USD {cap / 1e6:,.0f}M is under the new-listing floor (USD {min_cap_m:,}M)"
        return None
    return check


def is_israeli(code: str, isin: Any, fundamentals: Optional[Dict[str, Any]], curated: Iterable[str]) -> Optional[str]:
    """Reason when the owner's 28 Jul 2026 exclusion applies, else None."""
    if code.upper() in {str(c).upper() for c in curated}:
        return "owner exclusion list (Israeli-founded)"
    if str(isin or "").strip().upper().startswith("IL"):
        return "ISIN IL (Israeli-domiciled)"
    g = (fundamentals or {}).get("General") if isinstance(fundamentals, dict) else None
    if isinstance(g, dict):
        if str(g.get("ISIN") or "").strip().upper().startswith("IL"):
            return "ISIN IL (Israeli-domiciled)"
        if str(g.get("CountryISO") or "").strip().upper() == "IL" or str(g.get("CountryName") or "").strip().lower() == "israel":
            return "fundamentals: country Israel"
        addr = g.get("AddressData") if isinstance(g.get("AddressData"), dict) else {}
        if str(addr.get("Country") or "").strip().lower() == "israel" or re.search(r"\bisrael\b", str(g.get("Address") or ""), re.I):
            return "fundamentals: headquarters in Israel"
    return None


def foreign_country(fundamentals: Optional[Dict[str, Any]]) -> Optional[str]:
    """The issuer country when it is not the US (ADRs, foreign private issuers), else None."""
    g = (fundamentals or {}).get("General") if isinstance(fundamentals, dict) else None
    if not isinstance(g, dict):
        return None
    iso = str(g.get("CountryISO") or "").strip().upper()
    return iso if iso and iso != "US" else None


def plan_add(candidates: Sequence[Dict[str, Any]], page_symbols: Iterable[str], page_names: Iterable[str],
             retired: Iterable[str], us_list: Dict[str, Dict[str, Any]], curated: Iterable[str],
             fundamentals_of: Callable[[str], Dict[str, Any]], cap: int, fund_max: int = 120,
             add_foreign: bool = False,
             extra_check: Optional[Callable[[Dict[str, Any], Optional[Dict[str, Any]]], Optional[str]]] = None,
             why_of: Optional[Callable[[int, Dict[str, Any]], str]] = None,
             usd_line: str = "off",
             ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], List[str]]:
    """(add, skipped, notes). candidates = screener rows ranked by market cap (Code, Name, MarketCap).
    v1.1.0: extra_check(candidate, fundamentals) may refuse a candidate that passed every other
    filter (the new-listing value floor); why_of(rank, candidate) words the reason it is added."""
    page_symbols, page_names = list(page_symbols), list(page_names)
    have, retired_k = key_set(page_symbols), key_set(retired)
    names = {n for n in (norm_name(x) for x in page_names) if n}
    # v1.2.0: the page's lines of each company, to tell a company listed only abroad (USD line lane).
    lines_of: Dict[str, List[str]] = {}
    if len(page_symbols) == len(page_names):
        for sym_p, nm_p in zip(page_symbols, page_names):
            k = norm_name(nm_p)
            if k:
                lines_of.setdefault(k, []).append(str(sym_p).strip().upper())
    curated = list(curated)
    add: List[Dict[str, Any]] = []
    skipped: List[Dict[str, Any]] = []
    notes: List[str] = []
    fund_calls = 0
    for rank, c in enumerate(candidates, 1):
        if len(add) >= cap:
            break
        code = str(c.get("Code") or "").strip().upper()
        sym = code + ".US"
        if not _US_CODE.match(code) or sym in have:
            continue
        nm = str(c.get("Name") or "").strip()
        base = {"symbol": sym, "name": nm, "rank": rank, "market_cap": c.get("MarketCap")}
        nn = norm_name(nm)
        meta = us_list.get(code)
        usd_ok = False
        abroad = [x for x in lines_of.get(nn, []) if "." in x and not x.endswith(".US")] if nn else []
        only_abroad = bool(nn) and nn in names and bool(abroad) and len(abroad) == len(lines_of.get(nn, []))
        if sym in retired_k:
            why = "listed on _Retired_Symbols"
        elif only_abroad and usd_line == "enforce":
            why, usd_ok = None, True                                    # v1.2.0: the dollar line of it
        elif only_abroad and usd_line == "observe":
            why = f"USD line of a company listed only abroad ({', '.join(abroad[:3])}) - lane observe, not added"
        elif nn and nn in names:
            why = "same company already on the page (another line, ADR or share class)"
        else:
            why = None
        if why is not None:
            pass                                                        # refused above
        elif meta is None or str(meta.get("Type") or "") != "Common Stock":
            why = "not a Common Stock on the active US list"
        elif str(meta.get("Exchange") or "").strip().upper() not in US_VENUES:
            why = f"venue {meta.get('Exchange') or '?'} is not NYSE / Nasdaq (OTC lines are never added)"
        else:
            pol = is_israeli(code, meta.get("Isin"), None, curated)
            if pol:
                why = "policy: " + pol
        if why is None:
            if fund_calls >= fund_max:
                notes.append(f"fundamentals budget ({fund_max} calls) used - remaining candidates wait for next week")
                break
            fund_calls += 1
            try:
                fund = fundamentals_of(code)
            except Exception as e:  # noqa: BLE001
                fund = None
                why = f"fundamentals unavailable ({type(e).__name__}) - not added this week"
            if why is None:
                pol = is_israeli(code, meta.get("Isin"), fund, curated)
                g = (fund or {}).get("General") if isinstance(fund, dict) else None
                fc = foreign_country(fund)
                if pol:
                    why = "policy: " + pol
                elif not isinstance(g, dict) or not g:
                    why = "fundamentals empty - not added this week"
                elif str(g.get("IsDelisted") or "").strip().lower() in ("true", "1"):
                    why = "fundamentals: delisted"
                elif fc and not add_foreign and not usd_ok:
                    why = f"foreign issuer ({fc}) - add by hand if its home line is not on the page"
                elif extra_check is not None:
                    why = extra_check(c, fund)
                    base["market_cap"] = c.get("MarketCap")
        if why:
            skipped.append(dict(base, why=why))
            continue
        if usd_ok:                                                      # v1.2.0
            add.append(dict(base, why=f"USD line of a company on {PAGE} only abroad ({', '.join(abroad[:3])}); "
                                      f"US #{rank} by market cap"))
        else:
            add.append(dict(base, why=why_of(rank, c) if why_of else f"US #{rank} by market cap, missing from {PAGE}"))
        have |= sym_keys(sym)
        if nn:
            names.add(nn)
            lines_of.setdefault(nn, []).append(sym)                     # v1.2.0: now a US line exists
    return add, skipped, notes


def add_room(rows_on_page: int, max_rows: int, add_max: int) -> int:
    """Seats under the cap, from the rows physically on the page now. Planned retirements free no seat:
    this job only lists them; the page shrinks on a later sync."""
    return max(0, min(add_max, max_rows - rows_on_page))


def norm_page(page: Any) -> str:
    return re.sub(r"[^a-z0-9]+", "", str(page or "").lower())


def pending_on_page(rows: Sequence[Dict[str, Any]], retired_rows: Sequence[Tuple[str, str]]) -> int:
    """Page rows already listed on _Retired_Symbols for this page (blank Page = every ranked page)."""
    scoped = key_set(s for s, p in retired_rows if p in ("", norm_page(PAGE)))
    return sum(1 for r in rows if sym_keys(r["symbol"]) & scoped)


def week_start(today_riyadh: dt.date, weekday: str) -> dt.date:
    """The most recent add weekday on or before today (the add week starts on it)."""
    return today_riyadh - dt.timedelta(days=(today_riyadh.weekday() - WEEKDAYS.index(weekday)) % 7)


def additions_due(today_riyadh: dt.date, weekday: str, last_add: Optional[dt.date], last_mode: str,
                  run_mode: str) -> bool:
    """Once per add week. A switch from observe to enforce runs the additions on the next run."""
    if last_add is None or last_add < week_start(today_riyadh, weekday):
        return True
    return run_mode == "enforce" and last_mode != "enforce"


def load_curated(path: Path = EXCLUSIONS_PATH) -> List[str]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return []
    out = []
    for item in data.get("israeli_founded_us_listed", []) if isinstance(data, dict) else []:
        code = str(item.get("code") if isinstance(item, dict) else item).strip().upper()
        if code:
            out.append(code)
    return out


# --------------------------------------------------------------------------- #
# EODHD (read-only)                                                           #
# --------------------------------------------------------------------------- #
class Eodhd:
    def __init__(self, key: str, base: str = "https://eodhd.com/api"):
        self.key = key
        self.base = base.rstrip("/")

    def _json(self, path: str, params: Dict[str, Any], timeout: float = 90.0) -> Any:
        q = dict(params, api_token=self.key, fmt="json")
        url = f"{self.base}/{path}?" + urllib.parse.urlencode(q)
        req = urllib.request.Request(url, headers={"User-Agent": f"TFB-universe-maintenance/{SCRIPT_VERSION}"})
        last: Optional[Exception] = None
        for attempt in range(2):
            try:
                with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310 (fixed https host)
                    return json.loads(resp.read().decode("utf-8"))
            except Exception as e:  # noqa: BLE001 -- the URL (with the key) is never printed
                last = e
                time.sleep(2.0 * (attempt + 1))
        raise RuntimeError(f"EODHD {path.split('/')[0]} failed: {type(last).__name__}")

    def us_list(self) -> Dict[str, Dict[str, Any]]:
        data = self._json("exchange-symbol-list/US", {})
        out: Dict[str, Dict[str, Any]] = {}
        for r in data if isinstance(data, list) else []:
            code = str(r.get("Code") or "").strip().upper()
            if code:
                out[code] = {"Type": r.get("Type"), "Isin": r.get("Isin"), "Name": r.get("Name"),
                             "Exchange": r.get("Exchange")}
        return out

    def screener_us(self, want: int) -> List[Dict[str, Any]]:
        out: List[Dict[str, Any]] = []
        seen: set = set()
        offset = 0
        while len(out) < want and offset <= 900:          # the screener caps the offset at 999
            try:
                data = self._json("screener", {"sort": "market_capitalization.desc",
                                               "filters": json.dumps([["exchange", "=", "US"]]),
                                               "limit": 100, "offset": offset})
            except Exception:
                if not out:
                    raise
                break                                       # keep the ranked head we already have
            rows = data.get("data") if isinstance(data, dict) else None
            if not rows:
                break
            for r in rows:
                code = str(r.get("code") or r.get("Code") or "").strip().upper()
                if code and code not in seen:
                    seen.add(code)
                    out.append({"Code": code, "Name": r.get("name") or r.get("Name") or "",
                                "MarketCap": r.get("market_capitalization")})
            if len(rows) < 100:
                break
            offset += 100
            time.sleep(0.25)
        return out[:want]

    def fundamentals(self, code: str) -> Dict[str, Any]:
        g = self._json(f"fundamentals/{code}.US", {"filter": "General"})
        return {"General": g if isinstance(g, dict) else {}}

    def fundamentals_cap(self, code: str) -> Dict[str, Any]:
        """v1.1.0: General plus Highlights (market value) in one call, for the new-listing lane."""
        data = self._json(f"fundamentals/{code}.US", {"filter": "General,Highlights"})
        data = data if isinstance(data, dict) else {}
        pick = lambda k: data.get(k) if isinstance(data.get(k), dict) else {}  # noqa: E731
        return {"General": pick("General"), "Highlights": pick("Highlights")}

    def ipos(self, start: dt.date, end: dt.date) -> List[Dict[str, Any]]:
        """v1.1.0: the IPO calendar between two dates (Code, Name, Exchange, Date, DealType)."""
        data = self._json("calendar/ipos", {"from": start.isoformat(), "to": end.isoformat()})
        rows = data.get("ipos") if isinstance(data, dict) else data
        if not isinstance(rows, list):
            raise RuntimeError("EODHD calendar answered without an ipos list")
        out: List[Dict[str, Any]] = []
        for r in rows:
            if not isinstance(r, dict):
                continue
            get = lambda *keys: next((r[k] for k in keys if r.get(k) not in (None, "")), "")  # noqa: E731
            out.append({"Code": str(get("code", "Code")).strip().upper(), "Name": get("name", "Name"),
                        "Exchange": get("exchange", "Exchange"),
                        "Date": str(get("start_date", "date", "Date"))[:10],
                        "DealType": str(get("deal_type", "DealType"))})
        return out


# --------------------------------------------------------------------------- #
# Sheets                                                                      #
# --------------------------------------------------------------------------- #
def open_sheet():
    import gspread
    from google.oauth2.service_account import Credentials
    sid = (os.getenv("DEFAULT_SPREADSHEET_ID") or os.getenv("TARGET_SHEET_ID") or "").strip()
    if not sid:
        raise SystemExit("::error::Spreadsheet ID missing (DEFAULT_SPREADSHEET_ID).")
    path = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
    raw, b64 = os.getenv("GOOGLE_SHEETS_CREDENTIALS"), os.getenv("GOOGLE_SHEETS_CREDENTIALS_B64")
    if not path and (raw or b64):
        data = raw if (raw or "").lstrip().startswith("{") else base64.b64decode(raw or b64).decode("utf-8")
        f = tempfile.NamedTemporaryFile("w", suffix=".json", delete=False)
        f.write(data)
        f.close()
        path = f.name
    if not path:
        raise SystemExit("::error::Google credentials missing.")
    creds = Credentials.from_service_account_file(path, scopes=["https://www.googleapis.com/auth/spreadsheets"])
    return gspread.authorize(creds).open_by_key(sid)


def _col_letter(n: int) -> str:
    s = ""
    while n > 0:
        n, r = divmod(n - 1, 26)
        s = chr(65 + r) + s
    return s


def _worksheet(sh, name: str):
    """The tab, or None when it does not exist. Any other error (quota, transport) propagates: every
    read happens before the first write, so an unreadable tab stops the run with nothing written."""
    try:
        return sh.worksheet(name)
    except Exception as e:  # noqa: BLE001
        if type(e).__name__ == "WorksheetNotFound":     # gspread.exceptions.WorksheetNotFound
            return None
        raise


def read_page(ws) -> Tuple[List[Dict[str, Any]], int]:
    """Global_Markets rows (Symbol, Name, Warnings, Last Updated (UTC)) and the last used row.
    v1.1.0: Block Reason is read too when the page has that column ("block"; blank otherwise).
    v1.2.0: Current Price ("price") and Market Cap ("mcap") too, when the page has them."""
    header = [str(h).strip() for h in ws.row_values(1)]
    need = ["Symbol", "Name", "Warnings", "Last Updated (UTC)"]
    missing = [n for n in need if n not in header]
    if missing:
        raise RuntimeError(f"{PAGE} header is missing {missing}")
    has_block = "Block Reason" in header
    if has_block:
        need = need + ["Block Reason"]
    extra = [n for n in ("Current Price", "Market Cap") if n in header]         # v1.2.0 (weak-name lane)
    need = need + extra
    cols = ws.batch_get([f"{_col_letter(header.index(n) + 1)}2:{_col_letter(header.index(n) + 1)}" for n in need])
    flat = [[(r[0] if r else "") for r in c] for c in cols]
    rows: List[Dict[str, Any]] = []
    last = 1
    for i in range(max((len(c) for c in flat), default=0)):
        cell = lambda k: flat[k][i] if i < len(flat[k]) else ""  # noqa: E731
        sym = str(cell(0)).strip()
        if not sym:
            continue
        last = i + 2
        k = 5 if has_block else 4
        row = {"symbol": sym, "name": cell(1), "warnings": cell(2), "last_utc": cell(3),
               "block": cell(4) if has_block else ""}
        for j, n in enumerate(extra):
            row["price" if n == "Current Price" else "mcap"] = cell(k + j)
        rows.append(row)
    return rows, last


def _header_row(values: List[List[Any]], label: str = "symbol") -> int:
    """Index of the first of the top 10 rows holding a `label` cell (title rows above are fine)."""
    for r, row in enumerate(values[:10]):
        if any(str(c).strip().lower() == label for c in row):
            return r
    return -1


def read_symbols(sh, tab: str) -> Optional[List[str]]:
    """Symbols under the tab's Symbol header; None when the tab does not exist."""
    rows = read_retired(sh, tab)
    return None if rows is None else [s for s, _ in rows]


def read_retired(sh, tab: str) -> Optional[List[Tuple[str, str]]]:
    """(symbol, normalised Page) per row under the Symbol header (blank Page = every ranked page, the
    sync's own reading); None when the tab does not exist, [] when it has no header row."""
    ws = _worksheet(sh, tab)
    if ws is None:
        return None
    values = ws.get_all_values()
    h = _header_row(values)
    if h < 0:
        return []
    header = [str(c).strip().lower() for c in values[h]]
    col = header.index("symbol")
    pcol = next((header.index(a) for a in ("page", "sheet", "tab") if a in header), -1)
    out = []
    for r in values[h + 1:]:
        sym = str(r[col]).strip() if col < len(r) else ""
        if sym:
            out.append((sym, norm_page(r[pcol]) if 0 <= pcol < len(r) else ""))
    return out


def read_watch(sh) -> Tuple[Dict[str, Dict[str, Any]], Tuple[int, int]]:
    ws = _worksheet(sh, WATCH_TAB)
    if ws is None:
        return {}, (0, 0)
    values = ws.get_all_values()
    out: Dict[str, Dict[str, Any]] = {}
    for r in values[1:]:
        if not r or not str(r[0]).strip():
            continue
        r = list(r) + [""] * (len(WATCH_HEADER) - len(r))
        try:
            days = int(float(r[3] or 0))
        except Exception:
            days = 0
        out[str(r[0]).strip()] = {"first": r[1], "last": r[2], "days": days, "reason": r[4], "name": r[5]}
    return out, (len(values), max((len(r) for r in values), default=0))


def read_state(sh) -> Tuple[Optional[dt.date], str, Tuple[int, int]]:
    """(last additions date, mode of that run, report extent) from the report's state row."""
    ws = _worksheet(sh, REPORT_TAB)
    if ws is None:
        return None, "", (0, 0)
    values = ws.get_all_values()
    extent = (len(values), max((len(r) for r in values), default=0))
    for r in values[:10]:
        if r and str(r[0]).strip() == STATE_LABEL:
            m = re.match(r"^(\d{4})-(\d{2})-(\d{2})", str(r[1] if len(r) > 1 else "").strip())
            last = dt.date(int(m.group(1)), int(m.group(2)), int(m.group(3))) if m else None
            return last, (str(r[3]).strip().lower() if len(r) > 3 else ""), extent
    return None, "", extent


def _write_rect(sh, name: str, body: List[List[Any]], prev: Tuple[int, int]) -> None:
    """One overwrite from A1, padded to the previous extent (never clear-then-write: a failed second
    call would leave the tab empty and lose every streak)."""
    width = max([len(r) for r in body] + [prev[1], 1])
    height = max(len(body), prev[0], 1)
    rect = [list(r) + [""] * (width - len(r)) for r in body] + [[""] * width for _ in range(height - len(body))]
    ws = _worksheet(sh, name)
    if ws is None:
        ws = sh.add_worksheet(title=name, rows=max(height + 50, 100), cols=max(width, 8))
    if ws.row_count < height:
        ws.add_rows(height - ws.row_count)
    if ws.col_count < width:
        ws.add_cols(width - ws.col_count)
    ws.update(values=rect, range_name="A1", value_input_option="RAW")


def write_state(sh, state: Dict[str, Any]) -> None:
    """The weekly marker, written BEFORE the page append so additions stay at most once per week even
    if a later write of this run fails (row 2 of the report, where read_state finds it)."""
    ws = _worksheet(sh, REPORT_TAB)
    if ws is None:
        ws = sh.add_worksheet(title=REPORT_TAB, rows=300, cols=8)
    ws.update(values=[[STATE_LABEL, state.get("date", ""), state.get("n", ""), state.get("mode", "")]],
              range_name="A2:D2", value_input_option="RAW")


def sync_in_flight() -> Optional[bool]:
    """Is a scheduled or dispatched Daily Sync queued or running? None when it cannot be known.
    Re-checked right before the enforce writes: the workflow's own check runs minutes earlier, and a
    shared concurrency group is not an option (a newly queued member cancels the PENDING sync - see
    track_performance.yml, 2026-10-06)."""
    token = (os.getenv("GH_TOKEN") or os.getenv("GITHUB_TOKEN") or "").strip()
    repo = (os.getenv("GITHUB_REPOSITORY") or "").strip()
    if not token or not repo:
        return None
    api = (os.getenv("GITHUB_API_URL") or "https://api.github.com").rstrip("/")
    req = urllib.request.Request(f"{api}/repos/{repo}/actions/workflows/daily_sync.yml/runs?per_page=30",
                                 headers={"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json",
                                          "User-Agent": f"TFB-universe-maintenance/{SCRIPT_VERSION}"})
    try:
        with urllib.request.urlopen(req, timeout=25) as resp:  # noqa: S310 (fixed https API)
            data = json.loads(resp.read().decode("utf-8"))
    except Exception:  # noqa: BLE001
        return None
    runs = data.get("workflow_runs") if isinstance(data, dict) else None
    if not isinstance(runs, list):
        return None
    live = ("in_progress", "queued", "waiting", "pending", "requested")
    return any(isinstance(r, dict) and r.get("event") in ("schedule", "workflow_dispatch") and r.get("status") in live
               for r in runs)


def write_watch(sh, watch: Dict[str, Dict[str, Any]], prev: Tuple[int, int]) -> None:
    body = [WATCH_HEADER] + [[s, w["first"], w["last"], w["days"], w["reason"], w.get("name", "")]
                             for s, w in sorted(watch.items(), key=lambda kv: (-kv[1]["days"], kv[0]))]
    _write_rect(sh, WATCH_TAB, body, prev)


def append_retired(sh, tab: str, items: Sequence[Dict[str, Any]], today: str) -> None:
    ws = _worksheet(sh, tab)
    if ws is None:
        ws = sh.add_worksheet(title=tab, rows=500, cols=len(RETIRE_HEADER))
        ws.update(values=[RETIRE_HEADER], range_name="A1", value_input_option="RAW")
        values = [RETIRE_HEADER]
    else:
        values = ws.get_all_values()
    h = _header_row(values)
    if h < 0:
        raise RuntimeError(f"{tab} has no Symbol header row - nothing appended")
    header = [str(c).strip().lower() for c in values[h]]
    rows = []
    for it in items:
        row = [""] * len(header)
        tail = "" if str(it["why"]).startswith("parked") else f" (red {it['days']} trading days)"
        for k, v in (("symbol", it["symbol"]), ("retired on", today), ("page", PAGE),
                     ("reason", f"universe_maintenance v{SCRIPT_VERSION}: {it['why']}{tail}")):
            if k in header:
                row[header.index(k)] = v
        rows.append(row)
    ws.append_rows(rows, value_input_option="RAW")


def append_page_symbols(ws, last_row: int, symbols: Sequence[str]) -> None:
    if not symbols:
        return
    start, end = last_row + 1, last_row + len(symbols)
    if ws.row_count < end:
        ws.add_rows(end - ws.row_count)
    ws.update(values=[[s] for s in symbols], range_name=f"A{start}:A{end}", value_input_option="RAW")


def runlog(sh, now_utc: dt.datetime, status: str, msg: str, details: Dict[str, Any]) -> None:
    try:
        ws = sh.worksheet(RUNLOG_TAB)
        ws.append_row([now_utc.strftime("%Y-%m-%d %H:%M:%S"), "INFO" if status in ("OK", "OBSERVE") else "WARNING",
                       "universe_maintenance", PAGE, status, msg, "", "", "",
                       json.dumps(details, sort_keys=True)[:4000]], value_input_option="RAW")
    except Exception as e:  # noqa: BLE001
        print(f"::warning::_Run_Log row skipped: {type(e).__name__}")


# --------------------------------------------------------------------------- #
# run                                                                         #
# --------------------------------------------------------------------------- #
def ipo_lane(eod, cfg: Dict[str, Any], rows: Sequence[Dict[str, Any]], retired: Sequence[str],
             us_list: Dict[str, Dict[str, Any]], today: dt.date, room: int, out: Dict[str, Any]) -> List[Dict[str, Any]]:
    """v1.1.0: seasoned priced US listings missing from the page, through every addition filter and
    the market-value floor. A calendar that cannot be read is a note, never an error: the top-1,000
    additions of the same run go ahead."""
    fetch = getattr(eod, "ipos", None)
    if fetch is None:
        out["notes"].append("new listings: this provider client has no IPO calendar")
        return []
    try:
        raw = fetch(today - dt.timedelta(days=int(cfg.get("ipo_max_days", 180))), today)
    except Exception as e:  # noqa: BLE001
        out["notes"].append(f"new listings: IPO calendar unavailable ({type(e).__name__}) - retried next week")
        return []
    cands = ipo_candidates(raw, today, int(cfg.get("ipo_min_days", 30)), int(cfg.get("ipo_max_days", 180)))
    out["ipo_seen"] = len(cands)
    cap = min(int(cfg.get("ipo_max", 5)), room)
    if cap <= 0:
        return []
    adds, skipped, notes = plan_add(
        cands, [r["symbol"] for r in rows], [r["name"] for r in rows], retired, us_list, load_curated(),
        getattr(eod, "fundamentals_cap", eod.fundamentals), cap, min(40, int(cfg["fund_max"])), cfg["add_foreign"],
        extra_check=ipo_cap_check(int(cfg.get("ipo_min_cap_m", 1000))),
        why_of=lambda rank, c: f"new listing of {c.get('Date')} on {c.get('Exchange') or 'a US venue'}, missing from {PAGE}")
    out["ipo_added"], out["ipo_skipped"] = adds, skipped
    out["notes"] += ["new listings: " + n for n in notes]
    return adds


def run(sh, eod, cfg: Dict[str, Any], now_utc: dt.datetime, force_add: bool = False,
        sync_check: Callable[[], Optional[bool]] = sync_in_flight) -> Dict[str, Any]:
    today, today_r = now_utc.date(), (now_utc + RIYADH).date()
    out: Dict[str, Any] = {"version": SCRIPT_VERSION, "mode": cfg["mode"], "today_utc": today.isoformat(),
                           "rows": 0, "red_today": 0, "added": [], "retired": [], "skipped_add": [],
                           "kept_red": [], "notes": [], "additions_ran": False, "deferred": False, "wrote": False,
                           "ipo_added": [], "ipo_skipped": [], "parked": [], "quality_delisted": [], "kept_quality": []}
    lane_ipo, lane_park = cfg.get("ipo", "off"), cfg.get("park", "off")     # v1.1.0 (a cfg without them = v1.0.0)
    lane_usd, lane_q = cfg.get("usd_line", "off"), cfg.get("quality", "off")   # v1.2.0 (without them = v1.1.0)
    if lane_park == "off":
        lane_q = "off"                      # weak names leave only through the park lane
    ipo_writes = cfg["mode"] == "enforce" and lane_ipo == "enforce"
    park_writes = cfg["mode"] == "enforce" and lane_park == "enforce"
    out["lanes"] = {"ipo": lane_ipo, "park": lane_park, "usd_line": lane_usd, "quality": lane_q}
    # ---- reads (all before the first write: an unreadable tab stops the run with nothing written)
    ws = sh.worksheet(PAGE)
    rows, last_row = read_page(ws)
    out["rows"] = n_rows = len(rows)
    if n_rows < cfg["min_rows"]:
        out["notes"].append(f"{PAGE} read {n_rows} rows (< floor {cfg['min_rows']}): partial read suspected - nothing written")
        return out
    held = read_symbols(sh, HELD_TAB)
    if held is None:
        out["notes"].append("My_Portfolio not found: holdings unknown, so nothing is retired this run")
    retired_rows = read_retired(sh, cfg["retire_tab"]) or []
    retired = [s for s, _ in retired_rows]
    out["pending_retired"] = pending = pending_on_page(rows, retired_rows)
    prev_watch, watch_extent = read_watch(sh)
    last_add, last_mode, report_extent = read_state(sh)
    # v1.1.0: with the park lane off, Block Reason is ignored, so only unreadable rows are watched (v1.0.0).
    watch_rows = rows if lane_park != "off" else [dict(r, block="") for r in rows]
    weak_of = None
    if lane_q != "off":                                                  # v1.2.0
        penny, micro = float(cfg.get("penny_usd", 1.0)), float(cfg.get("micro_cap_m", 50))
        weak_of = lambda r: weak_flag(r, penny, micro)  # noqa: E731
    watch, out["red_today"] = update_watch(prev_watch, watch_rows, today, cfg["stale_days"], weak_of)
    out["weak_today"] = sum(1 for w in watch.values() if is_weak_reason(w.get("reason")))
    out["quality_today"] = sum(1 for w in watch.values() if str(w.get("reason") or "").startswith(QUALITY))
    us_list: Optional[Dict[str, Dict[str, Any]]] = None
    try:
        us_list = eod.us_list()
        if len(us_list) < US_LIST_MIN:
            out["notes"].append(f"active US list has only {len(us_list)} codes - treated as unavailable")
            us_list = None
    except Exception as e:  # noqa: BLE001
        out["notes"].append(f"active US list unavailable ({type(e).__name__}) - no retirement or addition this run")
    us_active = set(us_list) if us_list is not None else None
    # v1.1.0: a delisting found through a quality reason belongs to the park lane: written only when
    # that lane is enforce, reported otherwise. It is planned AFTER the unreadable rows and from the
    # room they leave, so a lane that only observes can never take a slot (cap or row floor) from a
    # retirement the main mode would write (Codex P2 on #1056).
    quality_watch = {s: w for s, w in watch.items() if str(w.get("reason") or "").startswith(QUALITY)
                     and (lane_q == "enforce" or not is_weak_reason(w.get("reason")))}
    # v1.2.0: an observe-only weak name never reaches the retirement plan either: it is reported by
    # plan_park as "would park" (review on PR #1208)
    legacy_watch = {s: w for s, w in watch.items() if not str(w.get("reason") or "").startswith(QUALITY)}
    retire_legacy, kept = plan_retire(legacy_watch, n_rows, held, retired, us_active,
                                      cfg["red_days"], cfg["min_rows"], cfg["retire_max"], pending)
    q_delisted, kept_q = plan_retire(quality_watch, n_rows, held, retired, us_active, cfg["red_days"], cfg["min_rows"],
                                     cfg["retire_max"], pending, taken=len(retire_legacy))
    retire_all, kept = retire_legacy + q_delisted, kept + kept_q
    park: List[Dict[str, Any]] = []
    if lane_park != "off":
        park, out["kept_quality"] = plan_park(watch, retire_all, n_rows, held, retired, us_active,
                                              int(cfg.get("park_days", 20)), cfg["min_rows"], cfg["retire_max"], pending,
                                              weak_lane=lane_q)
        seen = {i["symbol"] for i in park} | {i["symbol"] for i in out["kept_quality"]}
        kept = [k for k in kept if k["symbol"] not in seen]
    retire = retire_all if park_writes else retire_legacy
    out["retired"], out["kept_red"] = retire, kept
    out["parked"], out["quality_delisted"] = park, ([] if park_writes else q_delisted)

    # ---- weekly additions (planned here; written below)
    prev_state = {"date": last_add.isoformat() if last_add else "", "n": "", "mode": last_mode}
    state = dict(prev_state)
    due = force_add or additions_due(today_r, cfg["add_weekday"], last_add, last_mode, cfg["mode"])
    room = add_room(n_rows, cfg["max_rows"], cfg["add_max"])
    if not due:
        out["notes"].append(f"additions already ran this week ({state['date']}, {last_mode}); next week starts "
                            f"{(week_start(today_r, cfg['add_weekday']) + dt.timedelta(days=7)).isoformat()} (Riyadh)")
    elif us_list is None:
        out["notes"].append("additions postponed: the active US list is needed to vet candidates")
    elif room <= 0:
        out["notes"].append(f"no room for additions: {n_rows} rows, cap {cfg['max_rows']}")
        state = {"date": today_r.isoformat(), "n": 0, "mode": cfg["mode"]}
        out["additions_ran"] = True
    else:
        try:
            cands = eod.screener_us(cfg["screen_n"])
        except Exception as e:  # noqa: BLE001
            cands = None
            out["notes"].append(f"US screener unavailable ({type(e).__name__}) - additions retried next run")
        if cands is not None:
            # v1.1.0: new listings first. When that lane writes, its additions use the same weekly
            # room and are not added twice; when it only observes, the top-1,000 lane is untouched.
            ipo = ipo_lane(eod, cfg, rows, retired, us_list, today, room, out) if lane_ipo != "off" else []
            taken = ipo if ipo_writes else []
            adds, skipped, notes = plan_add(cands, [r["symbol"] for r in rows] + [a["symbol"] for a in taken],
                                            [r["name"] for r in rows] + [a["name"] for a in taken],
                                            retired, us_list, load_curated(), eod.fundamentals,
                                            room - len(taken), cfg["fund_max"], cfg["add_foreign"],
                                            usd_line=lane_usd)
            out["added"], out["skipped_add"] = adds, skipped
            out["notes"] += notes
            out["screened"] = len(cands)
            state = {"date": today_r.isoformat(), "n": len(adds), "mode": cfg["mode"]}
            out["additions_ran"] = True

    # ---- enforce writes: re-check the sync, marker first, then the page and the retirement list
    page_adds = (out["ipo_added"] if ipo_writes else []) + out["added"]
    listed = retire + (park if park_writes else [])
    if cfg["mode"] == "enforce" and (page_adds or listed or state != prev_state):
        busy = sync_check()
        if busy is not False:
            out["deferred"] = True
            state = prev_state
            out["additions_ran"] = False
            out["notes"].append("Daily Sync queued or running at write time (or its state unknown) - additions and "
                                "retirements deferred to the next run")
        else:
            if state != prev_state:
                write_state(sh, state)
            if page_adds:
                append_page_symbols(ws, last_row, [a["symbol"] for a in page_adds])
            if listed:
                append_retired(sh, cfg["retire_tab"], listed, today.isoformat())
                for it in listed:
                    watch.pop(it["symbol"], None)
                if cfg["retire_mode"] != "enforce":
                    out["notes"].append(f"TFB_SYNC_RETIRE_TAB={cfg['retire_mode']}: the sync removes listed rows only under enforce")
    write_watch(sh, watch, watch_extent)
    _write_rect(sh, REPORT_TAB, report_lines(out, cfg, state), report_extent)
    out["wrote"] = True
    enf = cfg["mode"] == "enforce"
    status = "DEFERRED" if out["deferred"] else ("OK" if enf else "OBSERVE")
    applied = enf and not out["deferred"]
    runlog(sh, now_utc, status,
           f"[UNIVERSE-MAINT v{SCRIPT_VERSION}] mode={cfg['mode']} rows={n_rows} red={out['red_today']} "
           f"{'added' if applied else 'would_add'}={len(out['added'])} "
           f"{'retired' if applied else 'would_retire'}={len(retire)}"
           + (f" {'new_listings' if applied and ipo_writes else 'would_add_new_listings'}={len(out['ipo_added'])}"
              if lane_ipo != "off" else "")
           + (f" {'parked' if applied and park_writes else 'would_park'}={len(park) + len(out['quality_delisted'])}"
              if lane_park != "off" else ""),
           {"added": [a["symbol"] for a in out["added"]], "retired": [r["symbol"] for r in retire],
            "kept_red": len(kept), "skipped_add": len(out["skipped_add"]), "pending_retired": pending,
            "new_listings": [a["symbol"] for a in out["ipo_added"]],
            "parked": [i["symbol"] for i in park] + [i["symbol"] for i in out["quality_delisted"]],
            "kept_quality": len(out["kept_quality"]), "lanes": out["lanes"], "notes": out["notes"],
            "weak_today": out.get("weak_today", 0),
            "usd_lines": [a["symbol"] for a in out["added"] if str(a.get("why", "")).startswith("USD line")]})
    return out


def report_lines(out: Dict[str, Any], cfg: Dict[str, Any], state: Dict[str, Any]) -> List[List[Any]]:
    enf, deferred = out["mode"] == "enforce", bool(out.get("deferred"))
    if not enf:
        verb_add, verb_ret, banner = "WOULD ADD (observe)", "WOULD RETIRE (observe)", "observe writes only this tab and _Universe_Watch"
    elif deferred:
        verb_add, verb_ret, banner = "DEFERRED ADD", "DEFERRED RETIRE", "enforce: deferred - a Daily Sync was in flight at write time"
    else:
        verb_add, verb_ret, banner = "ADDED", "RETIRED", "enforce: additions and retirements applied"
    L: List[List[Any]] = [
        [f"UNIVERSE MAINTENANCE v{SCRIPT_VERSION} - {PAGE}", f"mode {out['mode']}", f"run {out['today_utc']} (UTC)", banner],
        [STATE_LABEL, state.get("date", ""), state.get("n", ""), state.get("mode", "")],
        ["rows", out["rows"], "red today", out["red_today"], "floor / cap", f"{cfg['min_rows']} / {cfg['max_rows']}",
         "already listed on _Retired_Symbols", out.get("pending_retired", 0), "quality rows watched", out.get("quality_today", 0),
         "of them weak names", out.get("weak_today", 0)],
        [],
        [verb_add, "Name", "US rank by market cap", "Market cap", "Why"],
    ]
    L += [[a["symbol"], a["name"], a["rank"], a.get("market_cap") or "", a["why"]] for a in out["added"]] or [["(none)"]]
    lanes = out.get("lanes") or {}
    if lanes.get("ipo", "off") != "off":                                    # v1.1.0
        wrote = enf and not deferred and lanes["ipo"] == "enforce"
        L += [[], ["ADDED NEW LISTING" if wrote else f"WOULD ADD NEW LISTING (lane {lanes['ipo']})",
                   "Name", "Market value (USD)", "Why", f"seasoned priced listings seen: {out.get('ipo_seen', 0)}"]]
        L += [[a["symbol"], a["name"], a.get("market_cap") or "", a["why"]] for a in out.get("ipo_added", [])] or [["(none)"]]
    L += [[], [verb_ret, "Name", "Red trading days", "Last red reason", "Why"]]
    L += [[r["symbol"], r["name"], r["days"], r["reason"], r["why"]] for r in out["retired"]] or [["(none)"]]
    if lanes.get("park", "off") != "off":                                   # v1.1.0
        wrote = enf and not deferred and lanes["park"] == "enforce"
        L += [[], ["PARKED" if wrote else f"WOULD PARK OR RETIRE FOR QUALITY (lane {lanes['park']})",
                   "Name", "Trading days", "Reason", "Why"]]
        L += [[r["symbol"], r["name"], r["days"], r["reason"], r["why"]]
              for r in list(out.get("quality_delisted", [])) + list(out.get("parked", []))] or [["(none)"]]
        L += [[], ["QUALITY ROWS KEPT", "Name", "Trading days", "Reason", "Why"]]
        L += [[r["symbol"], r["name"], r["days"], r["reason"], r["why"]] for r in out.get("kept_quality", [])[:150]] or [["(none)"]]
    L += [[], [f"RED {cfg['red_days']}+ TRADING DAYS, KEPT", "Name", "Red trading days", "Last red reason", "Why"]]
    L += [[r["symbol"], r["name"], r["days"], r["reason"], r["why"]] for r in out["kept_red"][:150]] or [["(none)"]]
    L += [[], ["NOT ADDED", "Name", "US rank", "Market cap", "Why"]]
    L += [[s["symbol"], s["name"], s["rank"], s.get("market_cap") or "", s["why"]] for s in out["skipped_add"][:150]] or [["(none)"]]
    if lanes.get("ipo", "off") != "off":
        L += [[], ["NEW LISTINGS NOT ADDED", "Name", "Market value (USD)", "Why"]]
        L += [[s["symbol"], s["name"], s.get("market_cap") or "", s["why"]] for s in out.get("ipo_skipped", [])[:150]] or [["(none)"]]
    L += [[], ["NOTES"]] + ([[n] for n in out["notes"]] or [["(none)"]])
    return L


# --------------------------------------------------------------------------- #
# self-test (pure; enforce degrades to observe when it fails)                 #
# --------------------------------------------------------------------------- #
def selftest() -> List[str]:
    bad: List[str] = []
    d = dt.date(2026, 10, 20)                         # a Tuesday
    if is_red("x; identity_quarantined:kept_last_good", "2026-10-20T01:00:00+00:00", d)[0] is not True:
        bad.append("red regex")
    if is_red("", "2026-10-18T23:00:00+00:00", d)[0] is not False:
        bad.append("2-day stale boundary")
    if is_red("", "2026-10-17T23:00:00+00:00", d)[0] is not True or is_red("", "", d)[0] is not True:
        bad.append("stale / blank Last Updated")
    if norm_name("Alphabet Inc. Class A") != norm_name("ALPHABET INC CLASS C"):
        bad.append("share-class name match")
    w, _ = update_watch({"X.US": {"first": "2026-10-01", "last": "2026-10-19", "days": 9}},
                        [{"symbol": "X.US", "warnings": "acquisition_status:unavailable", "last_utc": ""},
                         {"symbol": "Y.US", "warnings": "", "last_utc": "2026-10-20"}], d, 2)
    if w.get("X.US", {}).get("days") != 10 or "Y.US" in w:
        bad.append("watch streak")
    r, k = plan_retire({"X.US": {"days": 10}, "H.US": {"days": 12}, "L.US": {"days": 11}, "Z.L": {"days": 30}},
                       6600, ["H.US"], [], {"L", "AAPL"}, 10, 6512, 25)
    if [i["symbol"] for i in r] != ["X.US"] or len(k) != 3:
        bad.append("retire rules")
    if plan_retire({"X.US": {"days": 10}}, 6512, [], [], set(), 10, 6512, 25)[0]:
        bad.append("floor")
    if is_israeli("ABC", "IL0011", None, []) is None or is_israeli("ABC", "US0001", {"General": {"CountryISO": "US"}}, []) is not None:
        bad.append("policy")
    if additions_due(d, "SUN", dt.date(2026, 10, 18), "observe", "observe") or not additions_due(d, "SUN", dt.date(2026, 10, 17), "observe", "observe"):
        bad.append("weekly cadence")
    # v1.1.0
    if (quality_flag("Stale price bar (provider data 27 session(s) old)") != (True, "stale price bar (27 sessions)", 27)
            or quality_flag("Identity unverified — re-fetch required")[:2] != (True, "identity unverified")
            or quality_flag("Engine recommends SELL")[0]):
        bad.append("quality flag")
    w2, n2 = update_watch({}, [{"symbol": "S.US", "warnings": "", "last_utc": "2026-10-20",
                                "block": "Stale price bar (provider data 27 session(s) old)"}], d, 2)
    if n2 != 0 or w2.get("S.US", {}).get("days") != 27 or not w2["S.US"]["reason"].startswith(QUALITY):
        bad.append("quality watch")
    pk, pkept = plan_park({"S.US": {"days": 27, "reason": QUALITY + "stale price bar (27 sessions)"},
                           "R.US": {"days": 40, "reason": "identity_quarantined"},
                           "N.L": {"days": 25, "reason": "quote_current_price_missing"},
                           "H.US": {"days": 30, "reason": QUALITY + "identity unverified"},
                           "Y.L": {"days": 19, "reason": QUALITY + "identity unverified"}},
                          [], 6600, ["H.US"], [], {"S", "R", "H"}, 20, 6512, 25)
    if [i["symbol"] for i in pk] != ["S.US", "N.L"] or [i["symbol"] for i in pkept] != ["H.US"]:
        bad.append("park rules")
    if plan_park({"S.US": {"days": 27, "reason": QUALITY + "x"}}, [], 6512, [], [], {"S"}, 20, 6512, 25)[0]:
        bad.append("park floor")
    c = ipo_candidates([{"Code": "NEW.US", "Name": "New Co", "Exchange": "NASDAQ", "Date": "2026-09-10", "DealType": "Priced"},
                        {"Code": "SOON.US", "Exchange": "NYSE", "Date": "2026-10-15", "DealType": "Priced"},
                        {"Code": "EXP.US", "Exchange": "NYSE", "Date": "2026-09-01", "DealType": "Expected"},
                        {"Code": "ABC.L", "Exchange": "LSE", "Date": "2026-09-01", "DealType": "Priced"}], d, 30, 180)
    if [x["Code"] for x in c] != ["NEW"]:
        bad.append("new listings")
    chk = ipo_cap_check(1000)
    if chk({}, {"Highlights": {"MarketCapitalization": 2.5e9}}) is not None or chk({}, {"Highlights": {"MarketCapitalization": 4e8}}) is None or chk({}, {}) is None:
        bad.append("new-listing value floor")
    # v1.2.0
    if (parse_num("$1,234.50") != 1234.5 or parse_num("3.2B") != 3.2e9 or parse_num("350M") != 3.5e8
            or parse_num("") is not None or parse_num("N/A") is not None or parse_num("-") is not None):
        bad.append("number parse")
    if (not weak_flag({"symbol": "Q.US", "name": "Q Acquisition Corp", "price": "10.10", "mcap": "2B"}, 1.0, 50)[0]
            or not weak_flag({"symbol": "Q.US", "name": "Q Inc", "price": "0.40", "mcap": ""}, 1.0, 50)[0]
            or not weak_flag({"symbol": "Q.US", "name": "Q Inc", "price": "3", "mcap": "20M"}, 1.0, 50)[0]
            or weak_flag({"symbol": "Q.US", "name": "Q Inc", "price": "3", "mcap": "2B"}, 1.0, 50)[0]
            or weak_flag({"symbol": "Q.L", "name": "Q plc", "price": "0.40", "mcap": "20M"}, 1.0, 50)[0]):
        bad.append("weak flag")
    a, sk, _ = plan_add([{"Code": "ABRD", "Name": "Abroad Plc", "MarketCap": 5e10}], ["ABRD.L"], ["Abroad plc"], [],
                        {"ABRD": {"Type": "Common Stock", "Exchange": "NYSE", "Isin": "US0000000009"}}, [],
                        lambda c: {"General": {"CountryISO": "GB", "Name": "Abroad"}}, 5, usd_line="enforce")
    b, _, _ = plan_add([{"Code": "ABRD", "Name": "Abroad Plc", "MarketCap": 5e10}], ["ABRD.L", "ABRD2"], ["Abroad plc", "Abroad plc"], [],
                       {"ABRD": {"Type": "Common Stock", "Exchange": "NYSE", "Isin": "US0000000009"}}, [],
                       lambda c: {"General": {"CountryISO": "GB", "Name": "Abroad"}}, 5, usd_line="enforce")
    if [x["symbol"] for x in a] != ["ABRD.US"] or b:
        bad.append("usd line")
    return bad


def for_artifact(out: Dict[str, Any]) -> Dict[str, Any]:
    """v1.1.0: the run result as it may leave the workbook. The artifact of a public repository never
    names a holding: a kept row whose reason is that it is held keeps the reason and loses its symbol
    and name (the private report tab keeps both)."""
    safe = dict(out)
    for k in ("kept_red", "kept_quality"):
        safe[k] = [dict(i, symbol="(held)", name="") if str(i.get("why") or "").startswith("held on My_Portfolio") else i
                   for i in out.get(k, [])]
    return safe


def main(argv: Optional[Sequence[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="Global_Markets universe maintenance (see the module docstring).")
    ap.add_argument("--force-add", action="store_true", help="run the weekly additions on this run")
    ap.add_argument("--json-out", default="", help="write the full run result here (workflow artifact)")
    ap.add_argument("--selftest", action="store_true", help="run the pure self-test only")
    args = ap.parse_args(argv)
    if args.selftest:
        bad = selftest()
        print("selftest: " + ("PASS" if not bad else "FAIL " + ", ".join(bad)))
        return 0 if not bad else 1
    cfg = settings()
    if cfg["mode"] == "off":
        print("TFB_UNIVERSE_MAINT=off - nothing read or written.")
        return 0
    bad = selftest()
    if bad and cfg["mode"] == "enforce":
        print(f"::warning::self-test failed ({', '.join(bad)}); enforce degraded to observe for this run.")
        cfg["mode"] = "observe"
    key = (os.getenv("EODHD_API_KEY") or os.getenv("EODHD_API_TOKEN") or "").strip()
    if not key:
        print("::error::EODHD_API_KEY missing.")
        return 1
    out = run(open_sheet(), Eodhd(key, os.getenv("EODHD_BASE_URL") or "https://eodhd.com/api"), cfg,
              dt.datetime.now(dt.timezone.utc).replace(tzinfo=None), force_add=args.force_add)
    if args.json_out:
        Path(args.json_out).write_text(json.dumps(for_artifact(out), indent=1, default=str), encoding="utf-8")
    enf = cfg["mode"] == "enforce"
    lines = [f"## Universe maintenance v{SCRIPT_VERSION} ({cfg['mode']})", "",
             f"- rows {out['rows']}, red today {out['red_today']}",
             f"- {'added' if enf else 'would add'}: {', '.join(a['symbol'] for a in out['added']) or 'none'}",
             f"- {'retired' if enf else 'would retire'}: {', '.join(r['symbol'] for r in out['retired']) or 'none'}",
             f"- red {cfg['red_days']}+ trading days but kept: {len(out['kept_red'])}"]
    lanes = out.get("lanes") or {}
    if lanes.get("ipo", "off") != "off":
        wrote = enf and lanes["ipo"] == "enforce" and not out.get("deferred")
        lines.append(f"- new listings {'added' if wrote else 'that would be added'} (lane {lanes['ipo']}): "
                     f"{', '.join(a['symbol'] for a in out['ipo_added']) or 'none'}")
    if lanes.get("park", "off") != "off":
        wrote = enf and lanes["park"] == "enforce" and not out.get("deferred")
        named = [i["symbol"] for i in out["quality_delisted"]] + [i["symbol"] for i in out["parked"]]
        lines.append(f"- quality rows {'parked or retired' if wrote else 'that would be parked or retired'} "
                     f"(lane {lanes['park']}): {', '.join(named) or 'none'}; watched {out.get('quality_today', 0)}, "
                     f"kept {len(out['kept_quality'])}")
    lines += [f"- {n}" for n in out["notes"]]
    print("\n".join(lines))
    summary = os.getenv("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as fh:
            fh.write("\n".join(lines) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
