#!/usr/bin/env python3
"""
scripts/consistency_check.py - TFB cross-page consistency check
===============================================================
VERSION 1.7.0 (2026-12-23) - first written 2026-11-11 (1.0.0)

1.7.0: [US-CALENDAR] a closed day of the US exchange is no session and a half day ends at 13:00 New York
(scripts/us_sessions.py), so a page is not called stale for hours in which nothing traded. Rollback: git revert.

1.6.0: C16 GATE RULES - ONE LIST OF MARKET STATES ON EVERY PAGE (owner, 28 Nov
2026 14:24 Riyadh, in Arabic: the important thing is that the pages agree and
do not contradict each other). That day the owner narrowed the buy hold to
drawdown and crash_day in two places by hand: TFB_MARKET_GATE_HOLD on Render
(the main page's market gate) and the repository variable
TFB_PLAN_REGIME_BLOCK (the Daily Plan; the Markets_Board and, from
exit_plan.yml 1.8.0, the Exit Plan's sell note read the same variable). Two
settings on two systems drift apart unseen: a market the main page holds and
the plan buys, or the reverse. C16 reads the engine's own list from Render's
/health (engine_gates.market_gate_hold and .market_gate) and compares it with
TFB_PLAN_REGIME_BLOCK and TFB_EXIT_MARKET_TURN_LABELS as this run receives
them: MATCH when the three are the same set of states; MISMATCH naming each
list; INFO when /health cannot be read (TFB_BACKEND_URL, 20 s; without the URL - a run outside the
workflow - C16 is not run). No figure of
the account is involved, so the run log shows the detail.

1.5.0: C15 READS THE TABS THE PAGE ACTUALLY USES (owner, 20 Nov 23:34 Riyadh:
"Keep review the file for coming 3 hours and give me next update and
improvements"). scripts/ibkr_history.py 1.0.0 now writes _IBKR_NAV_History and
_IBKR_Trades from IBKR's own figures and stamps _IBKR_Trades with an as_of in
H:I. C15 reads that as_of (a record with rows and no as_of is a hand-filled
snapshot of unknown age: STALE). _IBKR_Account is read only while no IBKR
capture is read: with a capture, Portfolio_Decision_v2 takes the account and
the orders from the capture, so the account tab's age no longer says anything
about the page. Every other check is the 1.4.0 one.

1.4.0: THE BROKER, THE LEARNING GATE AND THE BROKER TABS (owner, 20 Nov 2026
22:40 Riyadh, in Arabic: "a full review of the file against the market ... the
most important differences between the pages ... and if something is missing
we can develop it"). Read on the workbook of 20 Nov 22:41, while this page
said "0 mismatch(es)":
  - IBKR had sold all 24 NMM shares at 17:30 Riyadh (the stop filled at the
    open). The ledger, My_Portfolio, both portfolio pages and the Exit Plan
    still held them; C5 compares the ledger with Portfolio_Decision, both of
    which read the ledger, so the broker was never in the comparison.
  - S1_Gate read PASS (as of 20 Nov) while the Evidence Board - and the Today
    Action Plan, which copies it - still showed FAIL (as of 19 Nov).
  - _IBKR_NAV_History ended on 17 Oct and _IBKR_Account was "as of 2026-10-17":
    Portfolio_Decision_v2 showed the account's return since 11 Aug as -0.1%
    (the broker: -4.1%) and a closed-trade record a month old.
Three checks are added; every other check is the 1.3.0 one:
  C13 broker   the ledger's shares against the newest IBKR capture
               (ibkr_capture.latest): a US holding the broker no longer holds
               ("sold at IBKR today" when the capture lists it at 0 shares
               with the day's P&L), a different count, or a broker position
               the ledger lacks is a MISMATCH. A holding kept elsewhere (not a
               US listing, not at IBKR) is not compared. A capture that cannot
               be read, or one older than TFB_CONS_IBKR_MAX_AGE_H (30), gives
               INFO. Detail stays off the run log.
  C14 S-1 gate the Evidence Board's copy of the gate against S1_Gate: an older
               copy is STALE, the same day with another verdict a MISMATCH.
  C15 broker tabs  the last date of _IBKR_NAV_History and the as_of of
               _IBKR_Account against TFB_CONS_IBKR_TAB_DAYS (7): older is
               STALE - the figures Portfolio_Decision_v2 reads from them are
               not the broker's today.

WHY (owner, Wed 11 Nov 2026 11:24 Riyadh): "improve and accurate output data
matching in all pages". Read on the live workbook at 11:30 the same day:
  - the main page showed one executable ticket, ZTO.US (earnings in 6 days),
    while the Daily Plan's picks were TEN.US, NMM.US and LADR.US and the plan
    refuses a name with earnings inside 7 days;
  - Top_10_Investments_v2 and Portfolio_Decision_v2 still showed the render
    of 10 Nov 16:03 (19 hours old) beside a main page rendered at 11:11;
  - DDI.US carried four different stops: broker 12.90, Portfolio_Decision
    14.44, the Exit Plan 14.24, the v2 page 15.01;
  - the ledger valued USD at 3.7570 and Portfolio_Decision at 3.7500;
  - Portfolio_Decision's total (82,353 SAR, the broker account) and the Daily
    Plan's NAV (92,114 SAR, with the sukuk held elsewhere) carried one name.
Nothing compared the pages, so each difference was found by the owner.

WHAT: one read of the decision pages and one page of results, Consistency_
Check: a row per check with MATCH / MISMATCH / STALE / INFO, the two figures
and the pages they come from. It changes no other page and decides nothing.
  C1 decision      main-page executable tickets vs the Daily Plan's open picks
  C2 earnings      a main-page ticket whose earnings fall inside the plan's window
  C3 v2 freshness  the v2 pages' render vs the main pages' render
  C4 prices        each holding's price on My_Portfolio, the ledger, Portfolio_Decision
  C5 quantities    Portfolio_Decision quantity vs the ledger's shares
  C6 FX            the ledger's USD rate vs the 3.75 peg
  C7 NAV           Portfolio_Decision total vs ledger total (named difference)
  C8 cash          Portfolio_Decision cash vs the main page's cash panel
  C13 broker       the ledger's shares vs the newest IBKR capture (1.4.0)
  C14 S-1 gate     the Evidence Board's copy of the S-1 gate vs S1_Gate (1.4.0)
  C15 broker tabs  the age of _IBKR_NAV_History and _IBKR_Trades (1.4.0, 1.5.0)
  C16 gate rules   the market states that hold a new buy: the main page's market
                   gate (Render /health) vs the Daily Plan vs the Exit Plan's sell
                   note (1.6.0)
  C9 stops         Portfolio_Decision stop vs the Exit Plan's stop per holding
  C10 actions      Portfolio_Decision action vs the Exit Plan's action

1.1.0 (2026-11-11): HOURLY, AND C11 PAGE FRESHNESS (owner, 12:52 Riyadh: the
outcome pages refresh at least every hour, automatically). The workflow runs
every hour at minute 50. C11 reads the time each output page was last built -
Top_10_Investments and Portfolio_Decision ('Last run'), Daily_Plan ('checked'),
Exit_Plan ('As of'), both v2 pages ('page built') - and reads STALE when it is
older than TFB_CONS_PAGE_MAX_AGE_H hours (2), so a page that stopped refreshing
shows within the hour.

1.2.0 (2026-11-13): THE FIVE DIFFERENCES OF 13 NOV (owner, 12:34 Riyadh, with
the page's rows: "need to solve it"). Read on the live workbook that hour:
  C11 Portfolio_Decision read STALE at 3.2 h on a Friday morning. It is rebuilt
      once per broker capture; no market had been open since its 08:42 build,
      so nothing it shows could have changed. C11 now counts the hours a market
      was in session since the build (Tadawul Sun-Thu 10:00-15:00 Riyadh, US
      Mon-Fri 09:30-16:00 New York; holidays are not known and count as
      sessions): STALE past TFB_CONS_PAGE_MAX_AGE_H (2) of those, or past
      TFB_CONS_PAGE_IDLE_MAX_H (26) hours of any kind.
  C10 two holdings read MISMATCH: Portfolio_Decision TRIM against the Exit
      Plan's RAISE STOP / HOLD. The TRIM was the position cap, a sizing rule
      the Exit Plan does not judge. A TRIM on a
      holding above 'PF: Max Position %' is now its own row, C12 position cap
      (status OVER CAP), and is no longer a sell-side disagreement.
  C1  three open picks read MISMATCH because the main page had sized nothing.
      The Today Action Plan is the order of record (decision of 13 Nov): only a
      ticket on the main page that is not an open pick is a MISMATCH; an open
      pick the main page has not sized is INFO.
  C8  compared one typed cell. It now names each typed cell that differs from
      Portfolio_Decision's cash (the broker's when a capture is applied).
  C9  unchanged in logic (two stop engines); the row now says which stop rules.
Portfolio_Decision is read to column Z (the Advisor Note).
INTERNAL CONTROL (owner, 13 Nov 18:35: "solve the misalignment between different
pages; consider that part of internal control rather than a problem"). Each
check is a control with a written rule: which page rules when two disagree,
and what an exception means. The page carries the rule in a seventh column,
'Control rule', and its title says INTERNAL CONTROL. The Today Action Plan is
the page that gives orders; every other page is analysis and is held to it.
THE RUN LOG IS PUBLIC (the repository is): since 1.2.0 it prints the detail of
C1, C2, C3 and C11 only (names and times). Every row that can carry cash, a
total, a quantity, a weight or a stop prints its status alone; the figures are
on the Consistency_Check page.

1.3.0 (2026-11-18): A PLAN WITH NO PICK IS A PLAN (external audit of 17 Nov). C1 read 'no Daily Plan for
<date> yet' on days the plan was cut with zero picks, because it looked for PICK rows only. Today's rows of any
Kind now prove the plan exists: zero PICK with PIPELINE rows reads 'Daily Plan for <date> was cut with no pick
(N in the pipeline)' - MATCH when the main page holds no ticket, MISMATCH when it does.

GATE: TFB_CONSISTENCY = off (default) | observe (print only) | on.
Rollback: repository variable TFB_CONSISTENCY=off.
"""
from __future__ import annotations

import argparse
import datetime as _dt
import os
import re
import sys
import time
from typing import Any, Dict, List, Optional, Sequence, Tuple

if __package__ in (None, ""):
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from scripts.us_sessions import hours as us_hours  # noqa: E402
from scripts.daily_plan import _read, cell, fmt, num, read_calendar, riyadh_str, text, write_grid  # noqa: E402

__version__ = "1.7.0"

UTC = _dt.timezone.utc
RIYADH = _dt.timezone(_dt.timedelta(hours=3))
PAGE_TAB = "Consistency_Check"
PAGE_WIDTH = 7
PEG = 3.75
READ_ATTEMPTS = 3
READ_RETRY_S = 20
_SLEEP = time.sleep
_TS = re.compile(r"(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2})")
try:                                                                # the US session follows New York's clock
    from zoneinfo import ZoneInfo  # noqa: E402
    _NEW_YORK: _dt.tzinfo = ZoneInfo("America/New_York")
except Exception:  # noqa: BLE001 - no tz database: winter time
    _NEW_YORK = _dt.timezone(_dt.timedelta(hours=-5))
# (clock, weekdays as date.weekday(), open, close): Tadawul Sun-Thu, the US market Mon-Fri
SESSIONS = ((RIYADH, (6, 0, 1, 2, 3), (10, 0), (15, 0)), (_NEW_YORK, (0, 1, 2, 3, 4), (9, 30), (16, 0)))
_CAP_NOTE = re.compile(r"max\s+position|trim\s+to\s+cap", re.I)


def _out(msg: str) -> None:
    print("[consistency %s] %s" % (__version__, msg), flush=True)


def _env(name: str, default: str = "") -> str:
    return (os.environ.get(name) or default).strip()


def _env_num(name: str, default: float, lo: float, hi: float) -> float:
    try:
        v = float(_env(name, str(default)))
    except ValueError:
        return default
    return min(hi, max(lo, v)) if v == v else default


def mode() -> str:
    v = _env("TFB_CONSISTENCY", "off").lower()
    return v if v in ("off", "observe", "on") else "off"


def knobs() -> Dict[str, float]:
    return {"price_tol": _env_num("TFB_CONS_PRICE_TOL_PCT", 0.5, 0.0, 20.0),
            "stale_h": _env_num("TFB_CONS_STALE_H", 3.0, 0.1, 240.0),
            "fx_tol": _env_num("TFB_CONS_FX_TOL_PCT", 0.05, 0.0, 5.0),
            "stop_tol": _env_num("TFB_CONS_STOP_TOL_PCT", 1.0, 0.0, 50.0),
            "earn_days": _env_num("TFB_PLAN_EARN_DAYS", 7, 0, 30),
            "sar_tol": _env_num("TFB_CONS_SAR_TOL", 50.0, 0.0, 1e6),
            "page_h": _env_num("TFB_CONS_PAGE_MAX_AGE_H", 2.0, 0.25, 240.0),
            "idle_h": _env_num("TFB_CONS_PAGE_IDLE_MAX_H", 26.0, 1.0, 720.0),
            "ibkr_h": _env_num("TFB_CONS_IBKR_MAX_AGE_H", 30.0, 0.5, 240.0),                 # 1.4.0
            "ibkr_tab_days": _env_num("TFB_CONS_IBKR_TAB_DAYS", 7.0, 1.0, 365.0)}


# ----------------------------------------------------------------------------- #
# Pure parsers
# ----------------------------------------------------------------------------- #
def find_table(values: Sequence[Sequence[Any]], need: Sequence[str]) -> Tuple[Optional[int], Dict[str, int]]:
    """(header row index, {header: column}) for the first row anywhere that carries every `need`."""
    for i, r in enumerate(values):
        cells = [text(c) for c in r]
        if all(n in cells for n in need):
            col: Dict[str, int] = {}
            for j, name in enumerate(cells):
                if name and name not in col:
                    col[name] = j
            return i, col
    return None, {}


def table_rows(values: Sequence[Sequence[Any]], need: Sequence[str], key: str) -> List[Dict[str, Any]]:
    """The rows under the header until the first row whose `key` cell is blank."""
    h, col = find_table(values, need)
    out: List[Dict[str, Any]] = []
    if h is None:
        return out
    for r in list(values)[h + 1:]:
        if not text(cell(r, col.get(key))):
            break
        out.append({name: cell(r, j) for name, j in col.items()})
    return out


def stamp_in(values: Sequence[Sequence[Any]], rows: int = 4, after: str = "") -> Optional[_dt.datetime]:
    """The first 'YYYY-MM-DD HH:MM' in the top rows (after the word `after` when given), as Riyadh time."""
    for r in list(values)[:rows]:
        for c in r:
            s = text(c)
            if after and after not in s:
                continue
            m = _TS.search(s[s.index(after):] if after else s)
            if m:
                return _dt.datetime.strptime(m.group(1) + " " + m.group(2), "%Y-%m-%d %H:%M").replace(tzinfo=RIYADH)
    return None


def panel(values: Sequence[Sequence[Any]], label: str) -> Any:
    for r in list(values)[:14]:
        cells = [text(c) for c in r]
        if label in cells and cells.index(label) + 1 < len(r):
            return r[cells.index(label) + 1]
    return None


def row(check: str, status: str, detail: str, a: str = "", b: str = "", pages: str = "") -> List[str]:
    return [check, status, detail, a, b, pages]


def _pct(a: float, b: float) -> float:
    return abs(a - b) / abs(b) * 100.0 if b else (0.0 if not a else 100.0)


# ----------------------------------------------------------------------------- #
# The checks (pure)
# ----------------------------------------------------------------------------- #
FRESHNESS = (("Top_10_Investments", "Last run"), ("Portfolio_Decision", "Last run"), ("Daily_Plan", "checked"),
             ("Exit_Plan", "As of"), ("Top_10_Investments_v2", "page built"), ("Portfolio_Decision_v2", "page built"))


def session_hours(tz: _dt.tzinfo, days: Sequence[int], opens: Tuple[int, int], closes: Tuple[int, int],
                  day: _dt.date) -> Optional[Tuple[Tuple[int, int], Tuple[int, int]]]:
    """1.7.0 [US-CALENDAR] (pure): one market's hours on one day, None when it is closed: the US row of SESSIONS by the
    exchange's calendar (us_sessions: closed days, half days), Tadawul by its weekdays."""
    if tz is _NEW_YORK:
        return us_hours(day)
    return (opens, closes) if day.weekday() in days else None


def open_hours(a: _dt.datetime, b: _dt.datetime) -> float:
    """Hours between a and b in which Tadawul or the US market was in session. The two sessions never overlap, so
    their hours add. US holidays and half days are known (1.7.0); a Tadawul holiday counts as a session."""
    if b <= a:
        return 0.0
    total = 0.0
    for tz, days, opens, closes in SESSIONS:
        d, last = a.astimezone(tz).date(), b.astimezone(tz).date()
        while d <= last:
            hours = session_hours(tz, days, opens, closes, d)
            if hours:
                lo = max(a, _dt.datetime(d.year, d.month, d.day, *hours[0], tzinfo=tz))
                hi = min(b, _dt.datetime(d.year, d.month, d.day, *hours[1], tzinfo=tz))
                if hi > lo:
                    total += (hi - lo).total_seconds() / 3600.0
            d += _dt.timedelta(days=1)
    return total


def freshness(g: Dict[str, List[List[Any]]], now: _dt.datetime, max_h: float, idle_h: float = 26.0) -> List[List[str]]:
    """C11: one row per output page - when it was last built. STALE when a market was in session for more than
    max_h hours since the build (1.2.0), or when the page is older than idle_h hours whatever the markets did."""
    out: List[List[str]] = []
    for page, mark in FRESHNESS:
        at = stamp_in(g.get(page) or [], after=mark)
        if at is None:
            out.append(row("C11 freshness", "INFO", "%s: no build time found (page missing or not built)" % page,
                           pages=page))
            continue
        age = (now - at).total_seconds() / 3600.0
        live = open_hours(at, now)
        if live > max_h:
            tail = ", %.1f h of it with a market open (limit %g h)" % (live, max_h)
        elif age > idle_h:
            tail = " (limit %g h with the markets closed)" % idle_h
        elif age > max_h:
            tail = ", %.1f h of it with a market open" % live if live > 0 else ", no market open since"
        else:
            tail = ""
        out.append(row("C11 freshness", "STALE" if live > max_h or age > idle_h else "MATCH",
                       "%s: built %s Riyadh, %.1f h ago%s" % (page, at.strftime("%Y-%m-%d %H:%M"), max(0.0, age), tail),
                       at.strftime("%Y-%m-%d %H:%M"), "", page))
    return out


_NOT_SET = re.compile(r"^(TFB_IBKR_CAPTURE is off|capture folder not set)")   # 1.4.0: no capture configured
_VERDICT = re.compile(r"verdict:\s*(PASS|FAIL|NOT[_ ]DECIDABLE)", re.I)          # every verdict the gate writes
_AS_OF = re.compile(r"as of\s*(\d{4}-\d{2}-\d{2})", re.I)
_DATE = re.compile(r"(\d{4}-\d{2}-\d{2})")


def gate_reading(values: Sequence[Sequence[Any]]) -> Tuple[Optional[str], Optional[str]]:
    """1.4.0: (verdict, as-of date) of the first row that names the S-1 gate and carries 'verdict: PASS | FAIL |
    NOT_DECIDABLE' (run_shadow_scorer's three verdicts; Codex P2, #1039)."""
    for r in values or []:
        if not text(cell(r, 0)).upper().startswith("S-1 GATE"):
            continue
        line = " ".join(text(c) for c in r)
        v, d = _VERDICT.search(line), _AS_OF.search(line)
        if v:
            return v.group(1).upper().replace(" ", "_"), d.group(1) if d else None
    return None, None


def broker_check(lots: Dict[str, Dict[str, Any]], cap: Dict[str, Any], k: Dict[str, float]) -> List[str]:
    """1.4.0 C13: the ledger's shares against the newest IBKR capture (the broker's count)."""
    pages = "_Portfolio_CostBasis / IBKR capture"
    if not cap.get("ok"):
        return row("C13 broker", "INFO", "IBKR capture not read: %s - not compared" % (cap.get("reason") or "unknown"),
                   pages=pages)
    if cap.get("age_h") is not None and cap["age_h"] > k["ibkr_h"]:
        return row("C13 broker", "INFO", "the newest IBKR capture is %.0f h old (limit %.0f h) - not compared" % (
            cap["age_h"], k["ibkr_h"]), pages=pages)
    held, closed = cap.get("positions") or {}, cap.get("closed_today") or {}
    bad, n = [], 0
    for s, lot in sorted(lots.items()):
        b = held.get(s)
        if b is None and s not in closed and not s.endswith(".US"):
            continue                                                # kept elsewhere (the sukuk): not at IBKR
        n += 1
        if abs((b or 0.0) - lot["shares"]) > 1e-6:
            bad.append("%s ledger %s vs IBKR %s%s" % (s, fmt(lot["shares"], 0), fmt(b or 0.0, 0),
                                                      " (sold at IBKR today)" if s in closed else ""))
    for s in sorted(set(held) - set(lots)):
        bad.append("%s ledger 0 vs IBKR %s (not in the ledger)" % (s, fmt(held[s], 0)))
    at = cap["as_of"].astimezone(RIYADH).strftime("%Y-%m-%d %H:%M") if cap.get("as_of") else "?"
    return row("C13 broker", "MISMATCH" if bad else "MATCH",
               ("%s - the share count is the broker's: record each difference in the ledger (capture of %s Riyadh)" % (
                   "; ".join(bad), at)) if bad else
               "the ledger's shares equal IBKR's for %d holding(s) (capture of %s Riyadh)" % (n, at), pages=pages)


def gate_check(g: Dict[str, List[List[Any]]]) -> Optional[List[str]]:
    """1.4.0 C14: the Evidence Board's copy of the S-1 gate against the gate's own page (None: neither page read)."""
    pages = "S1_Gate / Evidence_Board"
    gv, gd = gate_reading(g.get("S1_Gate") or [])
    ev, ed = gate_reading(g.get("Evidence_Board") or [])
    if not gv and not ev:
        return None
    if not gv or not ev:
        return row("C14 S-1 gate", "INFO", "not compared: the verdict is not readable on %s" % (
            "S1_Gate" if not gv else "Evidence_Board"), pages=pages)
    a, b = "%s as of %s" % (gv, gd or "?"), "%s as of %s" % (ev, ed or "?")
    if gd and ed and ed < gd:
        return row("C14 S-1 gate", "STALE", "the Evidence Board (and the Today Action Plan, which copies it) shows S-1 "
                   "%s; S1_Gate reads %s - read S1_Gate until the board is rebuilt" % (b, a), a, b, pages)
    if gv != ev:
        return row("C14 S-1 gate", "MISMATCH", "the Evidence Board shows S-1 %s; S1_Gate reads %s" % (b, a), a, b, pages)
    return row("C14 S-1 gate", "MATCH", "the Evidence Board shows the gate's own reading: %s" % a, a, b, pages)


def broker_tabs_check(g: Dict[str, List[List[Any]]], today: _dt.date, k: Dict[str, float],
                      cap: Optional[Dict[str, Any]] = None) -> Optional[List[str]]:
    """1.4.0 C15: the age of the broker tabs Portfolio_Decision_v2 reads the account's return and trade record from
    (None: no date on any of them). 1.5.0: _IBKR_Trades by the as_of ibkr_history writes in H:I (a record with rows
    and no as_of is a hand-filled snapshot of unknown age); _IBKR_Account only while no IBKR capture is read - with
    one, the page takes the account and the orders from the capture."""
    pages = "_IBKR_NAV_History / _IBKR_Trades / _IBKR_Account / Portfolio_Decision_v2"
    found: List[Tuple[str, Optional[_dt.date]]] = []
    nav = [_DATE.search(text(cell(r, 0))) for r in g.get("_IBKR_NAV_History") or []]
    days = sorted(_dt.date.fromisoformat(m.group(1)) for m in nav if m)
    if days:
        found.append(("_IBKR_NAV_History ends %s" % days[-1].isoformat(), days[-1]))
    rec = g.get("_IBKR_Trades") or []
    stamp = [_DATE.search(text(cell(r, 8))) for r in rec if text(cell(r, 7)).lower() == "as_of"]
    if stamp and stamp[0]:
        d = _dt.date.fromisoformat(stamp[0].group(1))
        found.append(("_IBKR_Trades as of %s" % d.isoformat(), d))
    elif any(text(cell(r, 0)) for r in rec[1:]):
        found.append(("_IBKR_Trades has no as_of (a hand-filled snapshot)", None))
    if not (cap or {}).get("ok"):
        for r in g.get("_IBKR_Account") or []:
            if text(cell(r, 0)).lower() == "as_of":
                m = _DATE.search(text(cell(r, 1)))
                if m:
                    d = _dt.date.fromisoformat(m.group(1))
                    found.append(("_IBKR_Account as of %s" % d.isoformat(), d))
    if not found:
        return None
    old = [(t, None if d is None else (today - d).days) for t, d in found
           if d is None or (today - d).days > k["ibkr_tab_days"]]
    if old:
        return row("C15 broker tabs", "STALE", "%s - Portfolio_Decision_v2 reads the account's return and trade record "
                   "from these tabs, so those figures are not the broker's today (limit %d days)" % (
                       "; ".join(t if n is None else "%s (%d days)" % (t, n) for t, n in old), k["ibkr_tab_days"]),
                   pages=pages)
    return row("C15 broker tabs", "MATCH", "; ".join(t for t, _ in found) + " - within %d days" % k["ibkr_tab_days"],
               pages=pages)


GATE_LABELS = ("crash_day", "drawdown", "stress", "weak")         # 1.6.0: the states a gate can hold on (calm never)
GATE_DEFAULT = "weak,stress,drawdown,crash_day"                     # every rule's own default


def gate_set(raw: Any) -> Tuple[str, ...]:
    """1.6.0: a comma list of states as an ordered tuple of the known holdable ones (calm and unknown words skipped)."""
    words = {w.strip().lower() for w in text(raw).split(",")}
    return tuple(w for w in GATE_LABELS if w in words)


def gate_rules(env: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
    """1.6.0: the Daily Plan's and the Exit Plan's lists as this run receives them (each rule's own defaults)."""
    env = os.environ if env is None else env
    plan = env.get("TFB_PLAN_REGIME_BLOCK")
    plan = GATE_DEFAULT if plan is None else plan
    sell = env.get("TFB_EXIT_MARKET_TURN_LABELS")
    return {"plan_mode": (env.get("TFB_PLAN_REGIME") or "off").strip().lower(), "plan": gate_set(plan),
            "sell_mode": (env.get("TFB_EXIT_MARKET_TURN") or "observe").strip().lower(),
            "sell": gate_set(plan if sell is None else sell)}


def find_engine_gates(payload: Any) -> Dict[str, Any]:
    """1.6.0: the engine_gates block of a /health payload (top level or one level down); {} without one."""
    if isinstance(payload, dict):
        if isinstance(payload.get("engine_gates"), dict):
            return payload["engine_gates"]
        for v in payload.values():
            if isinstance(v, dict) and isinstance(v.get("engine_gates"), dict):
                return v["engine_gates"]
    return {}


def gate_rules_check(engine: Optional[Dict[str, Any]], rules: Dict[str, Any], why: str = "") -> List[str]:
    """1.6.0 C16 PURE: the main page's market gate (engine_gates from /health), the Daily Plan's hold and the Exit
    Plan's sell note - the same set of market states, or a MISMATCH naming each."""
    pages = "Render /health (main page) / Daily_Plan / Exit_Plan / Markets_Board"
    words = lambda t: ", ".join(t) or "no state"                                       # noqa: E731
    if not engine or "market_gate_hold" not in engine:
        return row("C16 gate rules", "INFO", "the main page's market gate was not read (%s); the Daily Plan holds a buy "
                   "on %s, the Exit Plan's sell note reads %s" % (why or "no engine_gates in /health",
                                                                  words(rules["plan"]), words(rules["sell"])),
                   pages=pages)
    mode = text(engine.get("market_gate")).lower() or "off"
    main = gate_set(engine.get("market_gate_hold"))
    a = "main page (%s): %s" % (mode, words(main))
    b = "Daily Plan (%s): %s; Exit Plan sell note (%s): %s" % (rules["plan_mode"], words(rules["plan"]),
                                                               rules["sell_mode"], words(rules["sell"]))
    if main == rules["plan"] == rules["sell"]:
        return row("C16 gate rules", "MATCH", "every page holds a new buy on the same states: %s (main page %s, Daily "
                   "Plan %s, sell note %s)" % (words(main), mode, rules["plan_mode"], rules["sell_mode"]), a, b, pages)
    return row("C16 gate rules", "MISMATCH", "the pages hold on different market states - %s; %s. Set TFB_MARKET_GATE_HOLD "
               "on Render and the repository variable TFB_PLAN_REGIME_BLOCK to the same list (the sell note follows the "
               "plan unless TFB_EXIT_MARKET_TURN_LABELS is set)" % (a, b), a, b, pages)


def _get_json(url: str, timeout: float) -> Tuple[int, Any]:
    """1.6.0: (HTTP status, decoded JSON) of one GET - the standard library only."""
    import json  # noqa: PLC0415
    import urllib.request  # noqa: PLC0415
    req = urllib.request.Request(url, headers={"Accept": "application/json", "User-Agent": "tfb-consistency-check"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:              # noqa: S310 - https only, checked below
        return int(getattr(resp, "status", 200)), json.loads(resp.read().decode("utf-8"))


def read_engine_gates(base_url: str, get: Any = None, timeout: float = 20.0) -> Tuple[Optional[Dict[str, Any]], str]:
    """1.6.0: (engine_gates, '') from GET <base_url>/health, or (None, why); never raises. `get(url, timeout)` ->
    (status, payload)."""
    url = text(base_url).rstrip("/")
    if not url.startswith("https://"):
        return None, "no https TFB_BACKEND_URL"
    try:
        status, payload = (get or _get_json)(url + "/health", timeout)
        if status != 200:
            return None, "/health answered HTTP %s" % status
        gates = find_engine_gates(payload)
        return (gates, "") if gates else (None, "no engine_gates in /health")
    except Exception as e:  # noqa: BLE001
        return None, "/health not read (%s)" % type(e).__name__


def run_checks(g: Dict[str, List[List[Any]]], today: _dt.date, k: Dict[str, float],
               now: Optional[_dt.datetime] = None, cap: Optional[Dict[str, Any]] = None) -> List[List[str]]:
    out: List[List[str]] = []
    capture = cap                                                   # 1.5.0: C12 reuses the name `cap` for its own cap
    t10, pd = g.get("Top_10_Investments") or [], g.get("Portfolio_Decision") or []
    seats = table_rows(t10, ("Rank", "Symbol", "Ticket SAR", "Shares"), "Symbol")
    tickets = {text(s["Symbol"]).upper(): s for s in seats if (num(s.get("Ticket SAR")) or 0) > 0
               and (num(s.get("Shares")) or 0) > 0}
    day = [d for d in table_rows(g.get("_Daily_Plan") or [], ("Plan Date", "Kind", "Symbol", "Status"), "Plan Date")
           if text(d["Plan Date"]) == today.isoformat()]
    plan = [d for d in day if text(d["Kind"]) == "PICK"]
    pipeline = [d for d in day if text(d["Kind"]) == "PIPELINE"]
    open_picks = {text(d["Symbol"]).upper(): d for d in plan if text(d["Status"]).upper() not in (
        "INVALIDATED", "EXECUTED")}
    # C1
    if not plan and pipeline:
        # 1.3.0: a plan cut with no pick is a plan (its rows are PIPELINE only). No ticket on the main page agrees
        # with it; a ticket would be a buy the plan of record did not make.
        out.append(row("C1 decision", "MISMATCH" if tickets else "MATCH",
                       "Daily Plan for %s was cut with no pick (%d in the pipeline)%s" % (
                           today.isoformat(), len(pipeline),
                           "; main page tickets the plan does not hold: %s" % ", ".join(sorted(tickets))
                           if tickets else "; the main page has sized nothing"),
                       ", ".join(sorted(tickets)) or "none", "none", "Top_10_Investments / Daily_Plan"))
    elif not plan:
        out.append(row("C1 decision", "INFO", "no Daily Plan for %s yet; main page tickets: %s" % (
            today.isoformat(), ", ".join(sorted(tickets)) or "none"), pages="Top_10_Investments / Daily_Plan"))
    else:
        only_main = sorted(set(tickets) - set(open_picks))
        only_plan = sorted(set(open_picks) - set(tickets))
        if not only_main and not only_plan:
            out.append(row("C1 decision", "MATCH", "the main page's tickets are the plan's open picks",
                           ", ".join(sorted(tickets)) or "none", ", ".join(sorted(open_picks)) or "none",
                           "Top_10_Investments / Daily_Plan"))
        else:
            seat_of = {text(s["Symbol"]).upper(): text(s.get("Funds From")) for s in seats}
            why = "; ".join(["%s: ticket on the main page, not an open pick" % s for s in only_main] +
                            ["%s: open pick, main page says '%s'" % (s, seat_of.get(s) or "not seated")
                             for s in only_plan])
            # 1.2.0: the plan is the order of record. A main-page ticket the plan does not hold could be bought by
            # mistake (MISMATCH); a pick the main page has not sized cannot (INFO).
            if not only_main:
                why += " - the Today Action Plan is the order of record; the main page ranks and has sized nothing else"
            out.append(row("C1 decision", "MISMATCH" if only_main else "INFO", why, ", ".join(sorted(tickets)) or "none",
                           ", ".join(sorted(open_picks)) or "none", "Top_10_Investments / Daily_Plan"))
    # C2
    cal = read_calendar(g.get("Calendar_Events") or [], g.get("Dividend_Events") or [], today)
    soon = ["%s (earnings in %d day(s))" % (s, cal[s]["earn_days"]) for s in sorted(tickets)
            if s in cal and cal[s].get("earn_days") is not None and 0 <= cal[s]["earn_days"] <= k["earn_days"]]
    out.append(row("C2 earnings", "MISMATCH" if soon else "MATCH",
                   ("main-page ticket inside the plan's %d-day earnings window: %s" % (k["earn_days"], ", ".join(soon)))
                   if soon else "no main-page ticket inside the plan's %d-day earnings window" % k["earn_days"],
                   pages="Top_10_Investments / Calendar_Events"))
    # C3
    for main, v2, mark in (("Top_10_Investments", "Top_10_Investments_v2", "Last run"),
                           ("Portfolio_Decision", "Portfolio_Decision_v2", "page built")):
        a, b = stamp_in(g.get(main) or [], after="Last run"), stamp_in(g.get(v2) or [], after=mark)
        if a is None or b is None:
            out.append(row("C3 v2 freshness", "INFO", "%s: a render time is not readable" % v2, pages=main + " / " + v2))
            continue
        lag = (a - b).total_seconds() / 3600.0
        out.append(row("C3 v2 freshness", "STALE" if lag > k["stale_h"] else "MATCH",
                       "%s shows a render %.1f h older than %s" % (v2, lag, main) if lag > k["stale_h"]
                       else "%s is within %.1f h of %s" % (v2, k["stale_h"], main),
                       a.strftime("%Y-%m-%d %H:%M"), b.strftime("%Y-%m-%d %H:%M"), main + " / " + v2))
    # holdings
    lots: Dict[str, Dict[str, float]] = {}
    for d in table_rows(g.get("_Portfolio_CostBasis") or [], ("Symbol", "Status", "Shares"), "Symbol"):
        if text(d["Status"]).lower() != "active":
            continue
        o = lots.setdefault(text(d["Symbol"]).upper(), {"shares": 0.0, "mv": 0.0, "px": None, "fx": None, "ccy": ""})
        o["shares"] += num(d.get("Shares")) or 0.0
        o["mv"] += num(d.get("Market Value SAR")) or 0.0
        o["px"], o["fx"], o["ccy"] = num(d.get("Current Price")), num(d.get("FX→SAR")), text(d.get("Ccy")).upper()
    mp = {text(d["Symbol"]).upper(): num(d.get("Current Price")) for d in table_rows(
        g.get("My_Portfolio") or [], ("Symbol", "Current Price"), "Symbol")}
    pdr = {text(d["Symbol"]).upper(): d for d in table_rows(pd, ("Action", "Symbol", "Qty", "Price"), "Symbol")}
    # C4 / C5
    bad_px, bad_qty, alone = [], [], []
    for s, lot in sorted(lots.items()):
        prices = {"ledger": lot["px"], "My_Portfolio": mp.get(s), "Portfolio_Decision": num((pdr.get(s) or {}).get("Price"))}
        have = {n: p for n, p in prices.items() if p}
        if len(have) < 2:
            alone.append(s)
        if len(have) >= 2 and _pct(max(have.values()), min(have.values())) > k["price_tol"]:
            bad_px.append("%s %s" % (s, ", ".join("%s %s" % (n, fmt(p)) for n, p in have.items())))
        q = num((pdr.get(s) or {}).get("Qty"))
        if q is not None and abs(q - lot["shares"]) > 1e-6:
            bad_qty.append("%s ledger %s vs Portfolio_Decision %s" % (s, fmt(lot["shares"], 0), fmt(q, 0)))
    pages3 = "My_Portfolio / _Portfolio_CostBasis / Portfolio_Decision"
    missing = [n for n, v in (("the ledger", lots), ("My_Portfolio", mp), ("Portfolio_Decision", pdr)) if not v]
    if bad_px:
        out.append(row("C4 prices", "MISMATCH", "; ".join(bad_px), pages=pages3))
    elif missing or alone:
        # a page that could not be read is not agreement
        out.append(row("C4 prices", "INFO", "not compared: " + "; ".join(
            (["no rows read from " + ", ".join(missing)] if missing else []) +
            (["one price only for " + ", ".join(alone)] if alone else [])), pages=pages3))
    else:
        out.append(row("C4 prices", "MATCH", "%d holding(s) priced within %.1f%% on every page that lists them" % (
            len(lots), k["price_tol"]), pages=pages3))
    out.append(row("C5 quantities", "MISMATCH" if bad_qty else "MATCH", "; ".join(bad_qty) or
                   "quantities agree for %d holding(s)" % len([s for s in lots if s in pdr]),
                   pages="_Portfolio_CostBasis / Portfolio_Decision"))
    if cap is not None and not _NOT_SET.match(cap.get("reason") or ""):   # 1.4.0: the broker itself
        out.append(broker_check(lots, cap, k))
    # C6
    fx = sorted({round(lot["fx"], 4) for lot in lots.values() if lot["ccy"] == "USD" and lot["fx"]})
    off = [f for f in fx if _pct(f, PEG) > k["fx_tol"]]
    usd_mv = sum(lot["mv"] for lot in lots.values() if lot["ccy"] == "USD")
    out.append(row("C6 FX", "MISMATCH" if off else "MATCH",
                   "the ledger values USD at %s, not the %.2f peg: USD holdings read %s SAR higher" % (
                       ", ".join("%.4f" % f for f in off), PEG, fmt(usd_mv * (1 - PEG / off[0]), 0)) if off
                   else "the ledger values USD at the %.2f peg" % PEG,
                   ", ".join("%.4f" % f for f in fx), "%.4f" % PEG, "_Portfolio_CostBasis / Portfolio_Decision"))
    # C7 / C8
    kp = table_rows(pd, ("Portfolio (SAR)", "Holdings (SAR)", "Cash (SAR)"), "Holdings (SAR)")
    pd_total = num(kp[0].get("Portfolio (SAR)")) if kp else None
    pd_kpi = num(kp[0].get("Cash (SAR)")) if kp else None
    pd_typed = num(panel(pd, "PF: Cash Available SAR"))
    pd_cash = pd_kpi if pd_kpi is not None else pd_typed
    t10_cash = num(panel(t10, "Cash Available (SAR)"))
    if pd_total is not None and pd_cash is not None and lots:
        ledger_total = sum(lot["mv"] for lot in lots.values()) + pd_cash
        outside = [s for s in lots if s not in pdr]
        gap = ledger_total - pd_total
        named = sum(lots[s]["mv"] for s in outside)
        ok = abs(gap - named) <= max(k["sar_tol"], abs(ledger_total) * 0.005)
        out.append(row("C7 NAV", "INFO" if ok else "MISMATCH",
                       "two totals: Portfolio_Decision counts the broker account; the ledger total adds %s (%s SAR)" % (
                           ", ".join(sorted(outside)) or "nothing", fmt(named, 0)) if ok else
                       "Portfolio_Decision and the ledger differ by %s SAR; holdings outside Portfolio_Decision "
                       "explain %s SAR" % (fmt(gap, 0), fmt(named, 0)),
                       fmt(pd_total, 0), fmt(ledger_total, 0), "Portfolio_Decision / _Portfolio_CostBasis"))
    if pd_cash is not None and t10_cash is not None:
        # 1.2.0: every typed cash cell against Portfolio_Decision's cash (the broker's when a capture is applied)
        typed = [("Top_10_Investments 'Cash Available (SAR)'", t10_cash)]
        if pd_kpi is not None and pd_typed is not None:
            typed.append(("Portfolio_Decision 'PF: Cash Available SAR'", pd_typed))
        off = [(n, v) for n, v in typed if abs(v - pd_cash) > k["sar_tol"]]
        out.append(row("C8 cash", "MISMATCH" if off else "MATCH", "cash agrees" if not off else
                       "typed cash is not Portfolio_Decision's cash of %s SAR: %s - a page sizes from its typed cell "
                       "when no fresh broker capture is applied" % (fmt(pd_cash, 0), "; ".join(
                           "%s reads %s SAR (%s SAR %s)" % (n, fmt(v, 0), fmt(abs(v - pd_cash), 0),
                                                           "more" if v > pd_cash else "less") for n, v in off)),
                       fmt(pd_cash, 0), fmt(t10_cash, 0), "Portfolio_Decision / Top_10_Investments"))
    # C9 / C10
    ex = {text(d["Symbol"]).upper(): d for d in table_rows(g.get("_Exit_Plan") or [], ("Date", "Symbol", "Stop", "Action"),
                                                           "Date") if text(d["Date"]) == today.isoformat()}
    if not ex:
        out.append(row("C9 stops", "INFO", "no Exit Plan rows for %s yet" % today.isoformat(),
                       pages="Portfolio_Decision / Exit_Plan"))
    else:
        bad_stop, bad_act, over = [], [], []
        cap = num(panel(pd, "PF: Max Position %"))
        for s, d in sorted(ex.items()):
            p = pdr.get(s) or {}
            ps, px, pxs = num(p.get("Stop SAR")), num(p.get("Price")), num(p.get("Price SAR"))
            es = num(d.get("Stop"))
            if ps and px and pxs and es:
                pstop = ps * px / pxs                       # back to the listing currency at the page's own rate
                if _pct(pstop, es) > k["stop_tol"]:
                    bad_stop.append("%s Portfolio_Decision %s vs Exit Plan %s" % (s, fmt(pstop), fmt(es)))
            act, eact = text(p.get("Action")).upper(), text(d.get("Action")).upper()
            sells = ("TRIM", "EXIT", "SELL")
            exits = eact in ("SELL", "TAKE PROFIT")
            weight = num(p.get("Weight %"))
            # 1.2.0: a TRIM on a holding above the position cap is a sizing rule, which the Exit Plan does not judge
            capped = act == "TRIM" and not exits and (
                (cap is not None and weight is not None and weight > cap) or bool(_CAP_NOTE.search(text(p.get("Advisor Note")))))
            if capped:
                over.append("%s%s (Exit Plan: %s)" % (s, " %s%%" % fmt(weight, 1) if weight is not None else "", eact or "no action"))
            elif act and ((act in sells) != exits):
                bad_act.append("%s Portfolio_Decision %s vs Exit Plan %s" % (s, act, eact))
        out.append(row("C9 stops", "MISMATCH" if bad_stop else "MATCH", ("; ".join(bad_stop) + " - the stop to place is "
                       "the Exit Plan's (the Today Action Plan shows it)") if bad_stop else
                       "stops agree within %.1f%%" % k["stop_tol"], pages="Portfolio_Decision / Exit_Plan"))
        out.append(row("C10 actions", "MISMATCH" if bad_act else "MATCH", "; ".join(bad_act) or
                       "sell-side actions agree", pages="Portfolio_Decision / Exit_Plan"))
        if over:
            out.append(row("C12 position cap", "OVER CAP", "above the position cap%s: %s - Portfolio_Decision says TRIM to "
                           "the cap; a trim is a sizing decision, not a price exit" % (
                               " of %s%%" % fmt(cap, 0) if cap is not None else "", "; ".join(over)),
                           pages="Portfolio_Decision / Exit_Plan"))
    gate = gate_check(g)                                            # 1.4.0 (None: neither page read)
    if gate:
        out.append(gate)
    tabs = broker_tabs_check(g, today, k, capture)                  # 1.4.0 (None: no date on any tab)
    if tabs:
        out.append(tabs)
    if now is not None:
        out += freshness(g, now, k["page_h"], k.get("idle_h", 26.0))
    return out


# The control rule of each check: which page rules, and what an exception means (owner, 13 Nov 18:35).
CONTROLS = {
    "C1": "Orders come from the Today Action Plan. A Top 10 ticket that is not an open pick is not bought; an open "
          "pick the Top 10 has not sized is still an order of the plan.",
    "C2": "No new buy inside the earnings window (the Daily Plan's rule).",
    "C3": "The v2 pages mirror the main pages. Read the main page while a v2 page is older.",
    "C4": "One price per holding within tolerance. The ledger's price rules until the page is refreshed.",
    "C5": "The share count is the broker's; the ledger must equal it.",
    "C6": "USD is valued at the 3.75 peg on every page.",
    "C7": "Portfolio_Decision totals the broker account; the ledger total adds holdings kept elsewhere.",
    "C8": "Cash is the broker's (IBKR capture). The typed cash cells follow it; a different cell is corrected.",
    "C9": "The stop to place is the Exit Plan's. Another page's stop is analysis.",
    "C10": "A price exit is the Exit Plan's call. Another page's sell-side action is analysis.",
    "C11": "A page not rebuilt within the limit is analysis only until it is rebuilt.",
    "C12": "The position cap is the owner's rule. A holding above it is reported; trimming is the owner's decision.",
    "C13": "The share count is the broker's. A holding the broker no longer holds is recorded as sold in the ledger; "
           "a position the ledger lacks is added.",
    "C14": "S1_Gate rules. A page that copies the gate shows its newest reading; an older copy is rebuilt.",
    "C16": "One list of market states holds a new buy everywhere: the main page's market gate (Render "
           "TFB_MARKET_GATE_HOLD) and the Daily Plan (TFB_PLAN_REGIME_BLOCK) are set to the same list by the owner.",
    "C15": "The account's return and trade record are the broker's. A broker tab older than the limit is refreshed "
           "(the IBKR History workflow writes them from the daily IBKR history file), or the figures read from it are "
           "not used.",
}

LOG_DETAIL = ("C1", "C2", "C3", "C11", "C14", "C15", "C16")                             # names and times only; nothing of the account


def log_detail(r: Sequence[str]) -> str:
    """What the public run log may say about a result row."""
    return r[2] if r[0].split(" ")[0] in LOG_DETAIL else "(figures on the %s page)" % PAGE_TAB


def page_rows(results: List[List[str]], stamp: str) -> List[List[str]]:
    n = {s: sum(1 for r in results if r[1] == s) for s in ("MISMATCH", "STALE", "OVER CAP", "MATCH", "INFO")}
    rows = [["INTERNAL CONTROL - CONSISTENCY CHECK: the same figure on every page, and which page rules"],
            ["As of %s Riyadh · %d mismatch(es) · %d stale · %s%d match · %d note(s) · consistency_check %s" % (
                stamp, n["MISMATCH"], n["STALE"], "%d over the position cap · " % n["OVER CAP"] if n["OVER CAP"] else "",
                n["MATCH"], n["INFO"], __version__)],
            [],
            ["Check", "Status", "Detail", "First page", "Second page", "Pages compared", "Control rule"]]
    order = {"MISMATCH": 0, "STALE": 1, "OVER CAP": 2, "INFO": 3, "MATCH": 4}
    rows += [(list(r) + [""] * 6)[:6] + [CONTROLS.get(r[0].split(" ")[0], "")]
             for r in sorted(results, key=lambda r: (order.get(r[1], 9), r[0]))]
    return [(list(r) + [""] * PAGE_WIDTH)[:PAGE_WIDTH] for r in rows]


# ----------------------------------------------------------------------------- #
# IO
# ----------------------------------------------------------------------------- #
RANGES = {"Top_10_Investments": "A1:AE60", "Portfolio_Decision": "A1:Z60", "Top_10_Investments_v2": "A1:Z4",
          "Portfolio_Decision_v2": "A1:Z4", "_Portfolio_CostBasis": "A1:Z600", "My_Portfolio": "A1:K60",
          "_Daily_Plan": "A1:AB2001", "_Exit_Plan": "A1:Q3001", "Daily_Plan": "A1:B4", "Exit_Plan": "A1:B4", "Calendar_Events": "A1:J4000",
          "Dividend_Events": "A1:J4000",
          # 1.4.0: the S-1 gate and its copy, and the broker tabs
          "S1_Gate": "A1:D3", "Evidence_Board": "A1:E120", "_IBKR_NAV_History": "A1:B800", "_IBKR_Account": "A1:B12",
          "_IBKR_Trades": "A1:I6"}


def broker_capture(now: _dt.datetime) -> Dict[str, Any]:
    """1.4.0: the newest IBKR capture, read-only; never raises."""
    try:
        from scripts import ibkr_capture  # noqa: PLC0415
        return ibkr_capture.latest(now, out=_out)
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "reason": "capture not read (%s)" % type(e).__name__}


def run(dry_run: bool, book=None, now: Optional[_dt.datetime] = None, capture: Optional[Dict[str, Any]] = None,
        gates: Optional[Tuple[Optional[Dict[str, Any]], str]] = None) -> int:
    write = mode() == "on" and not dry_run
    now = now or _dt.datetime.now(UTC)
    today = now.astimezone(RIYADH).date()
    if book is None:
        from scripts.run_calendar_sync import _open_book  # noqa: PLC0415
        try:
            book = _open_book()
        except Exception as e:  # noqa: BLE001
            _out("ERROR: cannot open workbook: %s" % type(e).__name__)
            return 2
    grids: Dict[str, List[List[Any]]] = {}
    for attempt in range(1, READ_ATTEMPTS + 1):
        try:
            grids = {tab: _read(book, tab, rng) for tab, rng in RANGES.items()}
            break
        except Exception as e:  # noqa: BLE001
            if attempt == READ_ATTEMPTS:
                _out("ERROR: cannot read the workbook: %s; nothing written" % type(e).__name__)
                return 2
            _out("read failed (%s) - attempt %d of %d" % (type(e).__name__, attempt, READ_ATTEMPTS))
            _SLEEP(READ_RETRY_S)
    cap = capture if capture is not None else broker_capture(now)
    results = run_checks(grids, today, knobs(), now, cap)
    url = text(os.environ.get("TFB_BACKEND_URL"))
    if gates is None and url:                                       # 1.6.0 C16: the engine's own list, from Render
        gates = read_engine_gates(url)                              # (the workflow always passes the URL)
    if gates is not None:
        results.append(gate_rules_check(gates[0], gate_rules(), gates[1]))
    for r in results:
        _out("%-16s %-8s %s" % (r[0], r[1], log_detail(r)))
    if not write:
        _out("%s - nothing written" % ("dry run" if dry_run else "observe"))
        return 0
    try:
        write_grid(book, PAGE_TAB, page_rows(results, riyadh_str(now)), PAGE_WIDTH, 30)
    except Exception as e:  # noqa: BLE001
        _out("ERROR: publication unconfirmed: %s" % type(e).__name__)
        return 3
    _out("wrote the %s page (%d checks)" % (PAGE_TAB, len(results)))
    return 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="Compare the same figures across the decision pages.")
    ap.add_argument("--dry-run", action="store_true", help="compute and print, write nothing")
    args = ap.parse_args(list(argv) if argv is not None else None)
    if mode() == "off":
        _out("TFB_CONSISTENCY=off - nothing to do")
        return 0
    return run(args.dry_run)


if __name__ == "__main__":
    sys.exit(main())
