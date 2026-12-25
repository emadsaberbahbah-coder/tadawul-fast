"""
scripts/run_shadow_board.py — TFB Gen-2 Shadow Board Writer
============================================================
VERSION 1.0.0  (2026-07-18)  — NEW SCRIPT (Wave S, deliverable #10)

WHY (Master Plan v2.1 §3 Champion-Challenger, §15 Gate S-1): the S-1 verdict
(~Aug 31) needs a daily, workbook-visible record of what Gen-2 WOULD do.
This script reads the CHAMPION's own outputs from the workbook (Top_10 board
+ Portfolio_Decision holdings), runs the full Gen-2 stack shipped in Wave
A0/A — compliance_gate + shariah_authority + opportunity_builder cost/edge +
portfolio_actions switch scan + regime stamp — and rewrites the
`Shadow_Board` tab. It never writes to any champion page.

HOME: GitHub Actions (workflow shadow_board.yml, 2x daily + dispatch), where
Sheets credentials provably live. Runs equally from the Render shell.
Gate env is job-scoped here (exported by the workflow) — independent of the
operator's pending Render flag set.

HONESTY RULES: missing columns/fields degrade to INSUFFICIENT_DATA per row;
authority absence prints in the meta block; regime fetch failure prints in
the meta block; the script never fabricates and never raises past main().
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import tempfile
from datetime import date, datetime, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from core import compliance_gate as cg          # noqa: E402
from core import shariah_authority as sa        # noqa: E402
from core import regime as rg                   # noqa: E402
from core import risk_limits as rl              # noqa: E402
from core.analysis import opportunity_builder as ob   # noqa: E402
from core.analysis import portfolio_actions as pa     # noqa: E402

# v1.0.1 (2026-07-18): header scan deepened to 40 rows (cockpit control-panel
# preambles run past row 12 in the real workbook); table-end detection added —
# break on a repeated header row or a non-symbol-shaped symbol cell (stops
# ingestion at "ALL QUALIFIED" / "SECTOR SUMMARY" sections); dedupe by symbol.
# Root-caused from export __44_ after live dry-run returned cands=0.
# v1.1.0 (2026-07-18): BOARD FUNDAMENTALS — per-symbol market cap + total debt
# + sector/industry fetched via yfinance inside the job (<=12 symbols, gentle
# pacing) so the Rajhi-style model screen resolves REAL pass/fail instead of
# UNKNOWN. Mapper fixes from export-evidence: `Conf` and `Ticket SAR` header
# tokens (both were missed -> p defaulted to 0.50 and tickets to venue
# floors); board `Sector` captured. ROI binding verified CORRECT: col `ROI %`
# is the champion's stability-adjusted display ROI (17.5 vs Engine 34.8 on
# 2269.T is real data, not a bug). Board gains Sector + Debt/MCap %% columns;
# verdict line now carries fundamentals coverage + regime summary.
# v1.1.1 (2026-07-18): live-memo findings. (1) Yahoo-native symbol mapping —
# `.US` suffix stripped for fundamentals queries (TRMD.US -> TRMD); Tokyo/
# Brussels/HK suffixes are Yahoo-native and pass through. (2) Coverage
# honesty — yfinance returns an empty shell instead of raising on unknown
# symbols; a symbol now counts as covered ONLY if it actually carried data
# (market cap, debt, or sector), else it lands in the error list. (3) Regime
# history widened to 5y (2y left ^TASI.SR under the 10-month minimum).
# v1.1.2 (2026-07-18): ELIGIBILITY-COHERENT SWITCH SCAN. The live memo caught
# the scan proposing to BUY names Gen-2 itself blocks (TRMD.US/MRP.US,
# MODEL_SCREEN_FAIL). Plan rule (§4): non-eligible can never be a BUY —
# candidates are now filtered to Gen2-eligible before advisor_switch_scan,
# via the shared eligible_symbols() helper (the weekly brief imports it).
# v1.1.3 (2026-07-19): CONCENTRATION VERDICT. risk_limits v1.0.0 is live but
# nothing called it. The eligible book is now scored for correlation-adjusted
# heat and country/sector/theme caps, and the verdict lands in the meta block
# + the [SHADOW-BOARD] line. Measured on the live board this reports
# BREACH (Japan 60% vs 40% cap) with the honest structural note. Advisory:
# it annotates, never filters the board.
# -----------------------------------------------------------------------------
# v1.2.0 (2026-07-27) - REGIME HISTORY. One append per run to `Regime_History`.
# WHY: regime is computed every run and written into `Shadow_Board`, which is
# REWRITTEN each run. Today's reading (global=RISK_ON, saudi=UNKNOWN) is gone
# tomorrow. Nothing anywhere retains it.
# WHY IT MATTERS MORE THAN IT LOOKS: when a forecast matures and misses,
# scoring it WITHOUT the regime it was made in pools incomparable
# observations. A call made in RISK_ON that matured in RISK_OFF failed for
# reasons that have nothing to do with model skill. Pooling across regimes
# when the effect is regime-dependent yields an estimate that is wrong in
# EVERY regime - and the Min-t-stat gate waves it through, because the
# arithmetic is fine and only the pooling is broken.
# CANNOT BE BACKFILLED. Regime derives from a rolling monthly series as it
# stood at the time; reconstructing "what the model would have said last
# Tuesday" is not the same fact. Every day without this is a day of
# permanently unconditioned evidence, which is why it ships now rather than
# with the rest of the conditioned-scoring work.
# SHAPE: LONG, not wide - one row per SLEEVE per run, so a new sleeve never
# forces a schema change. ~2 sleeves x 2 runs/day = ~1,460 rows/year.
# Append-only; never updated, never deleted.
# FAIL-SOFT: wrapped exactly like the existing _Run_Log append. A history
# failure can never undo the board write that precedes it. The board is the
# product; this is evidence about the board.
# GATE: TFB_SB_REGIME_HISTORY (default ON - evidence capture, and the lesson
# of default-OFF guards is that they stay off). =0 restores v1.1.3 exactly.
# Zero functions removed. Two helpers added.
# -----------------------------------------------------------------------------
# -----------------------------------------------------------------------------
# v1.3.1 (2026-09-12) — D-2 ATOMIC BOARD WRITE (kill-switch, default ON)
# WHY: write_board() was clear() THEN update() — two API calls with a gap in
# which the tab is EMPTY. The S-1 scorer reads this exact tab and was
# observed racing the board on 2026-09-11 (board completed 17:44:11, after
# the scorer's scheduled start); a reader in the gap sees nothing and the
# day records no-challenger. FIX: pad the body to a fixed 17-wide x >=60-row
# blank rectangle and write it in ONE update() with no clear() — residue
# from any previous, longer body is overwritten by the pad, and a
# concurrent reader sees either the old full board or the new full board,
# never an empty one. End-state cell content is identical to v1.3.0
# (trailing blanks instead of cleared cells; every consumer — the scorer's
# _board_extract/shape guard, eligible_symbols, GAS — filters on the symbol
# cell, so blanks are inert). DEFAULT ON, deliberately: the OFF state IS
# the defect (a race window), the end-state content is unchanged, and this
# file's own convention ships mechanics fixes ON with a kill switch
# (TFB_SB_COST_LEGACY precedent). Kill: TFB_SB_ATOMIC_WRITE=0 restores the
# v1.3.0 clear()+update() order byte-for-byte. Functions added: 1
# (_sb_atomic_write). Removed: 0.
# -----------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# VERSION 1.4.0 (2026-09-13) — ENGINE-ROI SOURCING FOR CANDIDATES (P-139/S-1)
# FORENSIC WHY (operator Shadow_Board paste, 2026-09-13 20:24 board): all 9
# candidate rows carried ROI %% = blank -> Edge Verdict NO_ROI -> Gen2
# Eligible NO -> chal fresh 0/0 every non-anomalous day. Root: this script
# sources ROI from the Top_10 sheet's FIRST data table, and the cockpit
# DELIBERATELY blanks ROI on carried/grace rows (a stale printed ROI would
# mislead the operator). Reading a display surface as a data source starved
# the challenger pipeline; the 0->4->0 eligibility flap tracked whichever
# rows happened to have printed ROI at read time. Adjudicated with operator
# 2026-09-13: Option A — the board sources Engine ROI itself.
# FIX: TFB_BOARD_ENGINE_ROI = off (default) | observe | enforce.
#   observe: fetch Expected ROI 12M from Global_Markets/Market_Leaders for
#     blank-ROI candidates; annotate the new "ROI Src" column (obs:<v>);
#     ELIGIBILITY MATH BYTE-UNCHANGED. enforce: blank roi_pct is filled from
#     the engine map (row tagged engine[/frac]); verdict math proceeds
#     normally. Unit guard on parse: a bare 0<|v|<1 cell is the known
#     fraction-scale residual class -> x100, tagged fraction_fixed; |v|>300
#     is dropped (ROI cap doctrine); '%%'-formatted strings parse as points.
# SCHEMA: "ROI Src" is inserted BEFORE "Gen2 Eligible" because BOTH this
# script (eligible_symbols) and run_shadow_scorer v1.8.0 L1996 read Gen2
# POSITIONALLY as r[-1] — Gen2 must stay the last column. Column is present
# in all modes (stable schema); off-mode rows carry it empty.
# Meta gains one line: engine_roi: mode/applied/fraction_fixed/unresolved.
# Rollback: env off (or git revert). Functions added: 4. Removed: 0.
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# VERSION 1.5.0 (2026-09-29) - NON-TRADING-DAY FREEZE (P-175 / S-1 fresh-floor)
# EVIDENCE (_Run_Log S1-GATE lines, 2026-09-16 .. 09-28): every EXCLUDED_INFRA
#   day since the engine-ROI fix came from CHALLENGER TURNOVER across
#   non-trading days, not from stale prices. 09-27 (Sun) scorer: new=[ADAM,
#   GOOGL, ITRN] stale=[PINFRA, NVDA]; 09-28 (Mon): excluded_reason=fresh-floor,
#   chal fresh 1/5, new=[GOOGL, ITRN, PINE, PINFRA] - four of five seats had
#   no prior scored-day pair because this script REBUILT the board twice on
#   Saturday and twice on Sunday from a cockpit that drifts on weekends. The
#   scorer pairs a seat only with the last SCORED day (Friday), so anything
#   seated after Friday 15:20Z is NEW on Monday. Same mechanism on 09-20.
#   Counter 11/28 with 41 excluded days; each weekend leak moves the earliest
#   decidable date out by a day.
# FIX: TFB_BOARD_FREEZE_NONTRADING = off (default) | observe | enforce.
#   enforce: on a non-trading day (Sat/Sun by the UTC run date, plus any date
#     in TFB_BOARD_FREEZE_HOLIDAYS) the script writes NOTHING - no Top_10 read,
#     no yfinance, no board, no Regime_History - except one _Run_Log evidence
#     row "[SHADOW-BOARD-FREEZE v1.5.0] frozen: <reason>"; the tab keeps
#     Friday's board, so Monday's rebuild is the only turnover the scorer
#     sees. observe: the run proceeds byte-identical to v1.4.0 and prints /
#     logs "would freeze" (countable read-back). off: byte-identical.
#   TFB_BOARD_FREEZE_TODAY=YYYY-MM-DD overrides the clock (harness hook).
# S-1 BOUNDARY: this is a board-INPUT cadence change of the same class as
#   v1.4.0 (P-139): gate criteria, benchmark, fresh floor and counter are
#   byte-untouched; prior excluded days stand; the counter continues.
# Rollback: env off (or git revert). Functions added: 5. Removed: 0.
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# VERSION 1.6.0 (2026-10-28) - READ A SETTLED TOP-10 (weekly review D7)
# EVIDENCE (shadow_board.yml logs, [SHADOW-BOARD] cands=): morning runs read
#   6-25 candidates every day; evening runs read 0 on 20, 21, 23 and 27 Oct
#   (5, 10, 10, 10 on the other evenings). 27 Oct: this job started 19:24:47Z
#   (22:24:47 Riyadh, board stamp "as of 2026-10-27 22:25") while
#   26_Decision_Chain was re-rendering Top_10_Investments every ~5 min (its
#   _Run_Log rows at 22:14:35, 22:19:58 and 22:27:32 Riyadh close renders of
#   about 2 min each). A render writes "status: running..." into B2, then
#   clears every zone from row 18 down (dt10RenderPayload_) before repainting,
#   so a read inside that window finds no "Symbol" header and rows_to_records
#   returns []: cands=0, Shadow_Board rows 0, and the S-1 scorer reads
#   board_rows=0 for that day.
# FIX: TFB_SHADOW_T10_READ_RETRIES = 0 (default, one read: byte-identical to
#   v1.5.0) .. 20. When > 0 and the first read is empty (no candidate rows)
#   or B2 says the cockpit is rendering ("status: running"), the tab is read
#   again after TFB_SHADOW_T10_READ_WAIT_S seconds (default 30, 5..120), up to
#   that many times, and the first settled read (rows present, not rendering)
#   is used. A read that never settles keeps v1.5.0's result (whatever the
#   last read parsed). One log line when armed:
#   "[SHADOW-BOARD-READ v1.6.0] retries=<n> first=<empty|rendering|ok>
#   final=<ok|empty|rendering> cands=<k>". No gate, verdict, ranking, sizing,
#   freeze, regime or ROI path changes.
# Functions added: 4 (_t10_read_retries, _t10_read_wait_s, top10_rendering,
#   read_top10_settled). Removed: 0. Rollback: env 0 (or git revert).
# ---------------------------------------------------------------------------
# v1.6.1 (2026-12-26) [OPEN-QUOTA-WAIT]: the run of 24 Dec 12:20 UTC died in
#   _open_sheet on HTTP 429 "Read requests per minute per user" - the shared
#   quota of the service account, spent by workflows in the same minute. The
#   open call now waits 20, 40 then 65 s on HTTP 429/500/502/503/504 only; any
#   other error raises at once. TFB_SHEETS_OPEN_RETRY=0 restores 1.6.0.
#   Functions added: 3 (_sheets_status, _open_retry_enabled,
#   _open_by_key_waiting). Removed: 0. No gate, verdict or ranking change.
SCRIPT_VERSION = "1.6.1"
# -----------------------------------------------------------------------------
# v1.3.0 (2026-08-30) - BLOCKED NAMES GET NO COST MODEL (source-level D-1 fix)
# -----------------------------------------------------------------------------
# EVIDENCE (2026-08-30 weekly brief): 1015.KL carried Edge Verdict=TRADE with
# RT 0.55% / net edge 8.23% while its own row said BROKER_UNTRADABLE and
# Gen2 Eligible=NO - the F-06 class on the Gen-2 surface. run_weekly_brief
# v1.0.3 now terminalizes at render; this closes it AT SOURCE so no consumer
# of Shadow_Board rows can ever see edge economics on a hard-blocked name:
#   * When compliance says not eligible, the verdict is
#     "BLOCKED - <status>" and rt/net-edge/hurdle are never computed
#     (cells empty). Debt/MCap stays - it IS the block evidence.
#   * Eligible names: byte-identical to v1.2.0 (TRADE / EDGE_BELOW_COST /
#     NO_COST_MODEL / NO_ROI unchanged).
#   * FLOOR_LOCKED counter semantics unchanged; the blocked counter and
#     the "FLIP" diffing keep working (a name flipping TRADE->BLOCKED is a
#     legitimate, visible flip).
# KILL SWITCH: TFB_SB_COST_LEGACY=1 restores v1.2.0 exactly.
# Functions added: 1 (_sb_cost_legacy). Removed: 0.
# -----------------------------------------------------------------------------
TAB_OUT = "Shadow_Board"

# v1.2.0 - regime history
TAB_REGIME_HISTORY = "Regime_History"
REGIME_HISTORY_HEADER = ["Captured At (UTC)", "Date (Riyadh)", "Sleeve",
                         "State", "Distance Pct", "Months In State",
                         "Abs Momentum Pct", "Suggested Weight", "Errors",
                         "Regime Version"]


def _regime_history_enabled() -> bool:
    return (os.getenv("TFB_SB_REGIME_HISTORY") or "1").strip().lower() \
        not in ("0", "false", "off", "no")


def build_regime_history_rows(regime_block, captured_utc, date_riyadh):
    """v1.2.0 - LONG-format rows, one per sleeve. Pure: no IO, selftestable.

    A sleeve with no state still emits a row. An absent reading at time t is
    itself point-in-time evidence - the same contract pit_snapshot uses for a
    symbol missing from every page."""
    block = regime_block or {}
    sleeves = block.get("sleeves") or {}
    weights = block.get("suggested_weights") or {}
    errs = ";".join(block.get("errors") or [])
    ver = str(block.get("version") or "")
    out = []
    for name in sorted(sleeves.keys()):
        v = sleeves.get(name) or {}
        def _c(key):
            val = v.get(key)
            return "" if val is None else val
        out.append([captured_utc, date_riyadh, str(name),
                    "" if v.get("state") is None else str(v.get("state")),
                    _c("distance_pct"), _c("months_in_state"),
                    _c("abs_mom_pct"),
                    "" if weights.get(name) is None else weights.get(name),
                    errs, ver])
    return out
TAB_TOP10 = "Top_10_Investments"
TAB_HOLDINGS = "Portfolio_Decision"
TAB_ENGINE_ROI = ("Global_Markets", "Market_Leaders")   # v1.4.0 ROI source
ENV_ENGINE_ROI = "TFB_BOARD_ENGINE_ROI"                 # off|observe|enforce
ENGINE_ROI_CAP_PCT = 300.0
ENV_FREEZE = "TFB_BOARD_FREEZE_NONTRADING"              # v1.5.0 off|observe|enforce
ENV_FREEZE_HOLIDAYS = "TFB_BOARD_FREEZE_HOLIDAYS"      # v1.5.0 comma ISO dates
ENV_FREEZE_TODAY = "TFB_BOARD_FREEZE_TODAY"            # v1.5.0 harness clock hook
FREEZE_TAG = f"[SHADOW-BOARD-FREEZE v{SCRIPT_VERSION}]"

OUT_HEADER = ["Symbol", "Name", "Champion Action", "Sector", "ROI %",
              "Confidence", "Shariah Status", "Shariah Source", "Tradability",
              "Venue", "Floor OK", "RT Cost %", "Net Edge %", "Hurdle %",
              "Edge Verdict", "Debt/MCap %", "ROI Src", "Gen2 Eligible"]

YAHOO_CHART = "https://query1.finance.yahoo.com/v8/finance/chart/{sym}?range=5y&interval=1mo"
REGIME_SLEEVES = {"Global": "SPUS", "Saudi": "^TASI.SR"}


def _now_riyadh() -> str:
    from datetime import timedelta
    return (datetime.now(timezone.utc) + timedelta(hours=3)).strftime("%Y-%m-%d %H:%M")


# v1.5.0 [P-175] non-trading-day freeze - pure helpers (selftested offline)
def _freeze_mode() -> str:
    """TFB_BOARD_FREEZE_NONTRADING = off | observe | enforce (explicit words;
    anything else = off). Never throws."""
    try:
        raw = (os.getenv(ENV_FREEZE) or "off").strip().lower()
        return raw if raw in ("observe", "enforce") else "off"
    except Exception:  # noqa: BLE001
        return "off"


def _freeze_holidays(raw: Optional[str] = None) -> set:
    """Comma/space separated ISO dates -> set of date; junk tokens dropped."""
    out: set = set()
    try:
        src = raw if raw is not None else (os.getenv(ENV_FREEZE_HOLIDAYS) or "")
        for tok in str(src).replace(";", ",").replace(" ", ",").split(","):
            t = tok.strip()
            if not t:
                continue
            try:
                out.add(date.fromisoformat(t))
            except Exception:  # noqa: BLE001
                continue
    except Exception:  # noqa: BLE001
        pass
    return out


def _freeze_today() -> date:
    """UTC run date (the scorer's session date); TFB_BOARD_FREEZE_TODAY
    overrides for harnesses. Never throws."""
    try:
        raw = (os.getenv(ENV_FREEZE_TODAY) or "").strip()
        if raw:
            return date.fromisoformat(raw)
    except Exception:  # noqa: BLE001
        pass
    return datetime.now(timezone.utc).date()


def _is_nontrading_day(d: date, holidays: Optional[set] = None) -> Tuple[bool, str]:
    """Weekend (Sat/Sun, US venue calendar the scorer also uses) or a listed
    holiday -> (True, reason); else (False, '')."""
    try:
        if d.weekday() >= 5:
            return True, "weekend:" + d.strftime("%a")
        if holidays and d in holidays:
            return True, "holiday:" + d.isoformat()
    except Exception:  # noqa: BLE001
        return False, ""
    return False, ""


def freeze_verdict(mode: str, today: date, holidays: Optional[set] = None
                   ) -> Dict[str, Any]:
    """Pure: {mode, date, nontrading, reason, skip, note}. skip is True only
    under enforce on a non-trading day; note is the printable line (empty in
    off mode or on trading days)."""
    nt, why = _is_nontrading_day(today, holidays)
    skip = bool(mode == "enforce" and nt)
    note = ""
    if mode == "enforce" and nt:
        note = f"{FREEZE_TAG} frozen: {why} - board kept, nothing written"
    elif mode == "observe" and nt:
        note = f"{FREEZE_TAG} would freeze (observe): {why} - run proceeds"
    return {"mode": mode, "date": today.isoformat(), "nontrading": nt,
            "reason": why, "skip": skip, "note": note}


# --------------------------------------------------------------------------- #
# pure mapping (selftested offline)                                            #
# --------------------------------------------------------------------------- #
def _norm(s: Any) -> str:
    return "".join(ch for ch in str(s or "").lower() if ch.isalnum())


def resolve_columns(header: Sequence[Any]) -> Dict[str, Optional[int]]:
    """Tolerant column resolution: first header containing the token(s)."""
    toks = [_norm(h) for h in header]
    def find(*needles: str, prefer: str = "") -> Optional[int]:
        if prefer:
            for i, t in enumerate(toks):
                if prefer in t:
                    return i
        for i, t in enumerate(toks):
            if any(n in t for n in needles):
                return i
        return None
    return {
        "symbol": find("symbol", "ticker"),
        "name": find("companyname", "name"),
        "action": find("action", "recommendation"),
        "sector": find("sector"),
        "roi": find("roi", prefer="expectedroi"),
        "confidence": find("confidence", "conf"),
        "value_sar": find("ticketsar", "valuesar", "marketvalue", "suggestedsar"),
    }


_SYM_SHAPE = None  # compiled lazily


def _symbol_shaped(s: str) -> bool:
    global _SYM_SHAPE
    if _SYM_SHAPE is None:
        import re
        _SYM_SHAPE = (re.compile(r"[A-Z0-9\-\^]{1,10}\.[A-Z]{1,3}"),
                      re.compile(r"[A-Z\-\^]{1,6}"))
    return bool(_SYM_SHAPE[0].fullmatch(s) or _SYM_SHAPE[1].fullmatch(s))


ENV_T10_READ_RETRIES = "TFB_SHADOW_T10_READ_RETRIES"    # v1.6.0 0..20, default 0
ENV_T10_READ_WAIT_S = "TFB_SHADOW_T10_READ_WAIT_S"      # v1.6.0 5..120, default 30


def _t10_read_retries() -> int:
    """v1.6.0: re-reads of an unsettled Top_10 read; 0 (default/junk) = off."""
    try:
        v = int(str(os.getenv(ENV_T10_READ_RETRIES) or "0").strip())
    except (TypeError, ValueError):
        return 0
    return max(0, min(20, v))


def _t10_read_wait_s() -> float:
    """v1.6.0: seconds between re-reads (default 30, clamped 5..120)."""
    try:
        v = float(str(os.getenv(ENV_T10_READ_WAIT_S) or "30").strip())
    except (TypeError, ValueError):
        return 30.0
    return max(5.0, min(120.0, v))


def top10_rendering(values: Sequence[Sequence[Any]]) -> bool:
    """v1.6.0 PURE: True when the cockpit status row (row 2) says a render is
    in progress ("Last run <stamp> | status: running..."). 16_Decision_Top10
    writes that line before it clears and repaints the zones."""
    import re
    rows = values or []
    if len(rows) < 2:
        return False
    for cell in rows[1] or []:
        if re.search(r"status:\s*running", str(cell or ""), re.IGNORECASE):
            return True
    return False


def read_top10_settled(read_fn, retries: int, wait_s: float, sleep_fn=None
                       ) -> Tuple[List[Sequence[Any]], List[Dict[str, Any]],
                                  Dict[str, Any]]:
    """v1.6.0: read Top_10 until it is settled (candidate rows present and the
    cockpit not rendering), at most `retries` re-reads `wait_s` apart.
    -> (values, cands, info{retries, first, final}). A failed re-read keeps
    the last good values; the result of the last read is used when the tab
    never settles (v1.5.0 behaviour). Injectable read/sleep for tests."""
    if sleep_fn is None:
        import time
        sleep_fn = time.sleep

    def state(vals, recs):
        if top10_rendering(vals):
            return "rendering"
        return "ok" if recs else "empty"

    values = read_fn()
    cands = rows_to_records(values)
    first = state(values, cands)
    st = first
    n = 0
    while st != "ok" and n < max(0, int(retries)):
        sleep_fn(wait_s)
        n += 1
        try:
            values = read_fn()
        except Exception:  # noqa: BLE001
            continue
        cands = rows_to_records(values)
        st = state(values, cands)
    return values, cands, {"retries": n, "first": first, "final": st}


def rows_to_records(values: Sequence[Sequence[Any]],
                    max_scan: int = 40) -> List[Dict[str, Any]]:
    """Find the FIRST data-table header (cockpit preambles run deep), map its
    rows, and STOP at the table's end: a repeated header or a non-symbol-shaped
    symbol cell means a new section (ALL QUALIFIED / SECTOR SUMMARY / ALERTS)
    has begun. Blank symbol cells are spacers and are skipped, not terminal."""
    for h_i in range(min(max_scan, len(values or []))):
        cols = resolve_columns(values[h_i])
        if cols["symbol"] is not None and _norm(values[h_i][cols["symbol"]]) in (
                "symbol", "ticker"):
            out = []
            seen = set()
            for row in values[h_i + 1:]:
                if cols["symbol"] >= len(row):
                    continue
                sym = str(row[cols["symbol"]]).strip().upper()
                if not sym or sym == "-":
                    continue
                if sym in ("SYMBOL", "TICKER"):
                    break            # second table header -> this table ended
                if not _symbol_shaped(sym):
                    break            # section title / summary block reached
                if sym in seen:
                    continue
                seen.add(sym)
                def g(key):
                    c = cols.get(key)
                    return row[c] if c is not None and c < len(row) else None
                def f(v):
                    try:
                        x = float(str(v).replace("%", "").replace(",", "").strip())
                        return x
                    except Exception:
                        return None
                out.append({
                    "symbol": sym,
                    "name": str(g("name") or "").strip(),
                    "action": str(g("action") or "").strip(),
                    "roi_pct": f(g("roi")),
                    "confidence_band": str(g("confidence") or "").strip().title() or None,
                    "market_value_sar": f(g("value_sar")),
                    "sector": str(g("sector") or "").strip(),
                })
            return out
    return []


# --------------------------------------------------------------------------- #
# v1.4.0 engine-ROI sourcing (pure parse/apply selftested; fetch is IO)        #
# --------------------------------------------------------------------------- #
def _engine_roi_mode() -> str:
    m = str(os.getenv(ENV_ENGINE_ROI) or "off").strip().lower()
    return m if m in ("off", "observe", "enforce") else "off"


def _parse_engine_roi_cell(raw: Any) -> Tuple[Optional[float], str]:
    """Display-string -> (roi_pct, tag). Pure. Tags: pct | fraction_fixed |
    capped | unparsed | '' (empty cell). A bare 0<|v|<1 with no %% sign is
    the known fraction-scale residual class -> x100."""
    s = str(raw if raw is not None else "").strip()
    if not s or s in ("\u2014", "-"):
        return None, ""
    has_pct = "%" in s
    cleaned = "".join(ch for ch in s if ch.isdigit() or ch in ".-")
    if cleaned in ("", "-", ".", "-."):
        return None, "unparsed"
    try:
        v = float(cleaned)
    except Exception:  # noqa: BLE001
        return None, "unparsed"
    tag = "pct"
    if not has_pct and 0.0 < abs(v) < 1.0:
        v *= 100.0
        tag = "fraction_fixed"
    if abs(v) > ENGINE_ROI_CAP_PCT:
        return None, "capped"
    return round(v, 2), tag


def apply_engine_roi(cands: List[Dict[str, Any]],
                     roi_map: Dict[str, Dict[str, Any]],
                     mode: str) -> Dict[str, int]:
    """Pure. observe: annotate roi_src_cell only (eligibility byte-unchanged).
    enforce: fill blank roi_pct from the map and tag the row."""
    n = {"blank": 0, "applied": 0, "fraction_fixed": 0, "unresolved": 0}
    if mode not in ("observe", "enforce"):
        for c in cands:
            c.setdefault("roi_src_cell", "")
        return n
    for c in cands:
        c.setdefault("roi_src_cell", "")
        if c.get("roi_pct") is not None:
            continue
        n["blank"] += 1
        hit = roi_map.get(str(c.get("symbol") or "").upper())
        if not hit or hit.get("roi") is None:
            n["unresolved"] += 1
            continue
        frac = hit.get("tag") == "fraction_fixed"
        if frac:
            n["fraction_fixed"] += 1
        if mode == "enforce":
            c["roi_pct"] = hit["roi"]
            c["roi_src_cell"] = "engine/frac" if frac else "engine"
            n["applied"] += 1
        elif mode == "observe":
            c["roi_src_cell"] = ("obs:%g" % hit["roi"]) + ("\u2020" if frac else "")
            n["applied"] += 1
    return n


def fetch_engine_roi_map(sh, symbols: Sequence[str]
                         ) -> Tuple[Dict[str, Dict[str, Any]], List[str]]:
    """Read Expected ROI 12M for `symbols` from the engine pages. Tolerant:
    per-tab errors are reported, never raised; first tab hit wins."""
    need = {str(s).upper() for s in symbols if s}
    out: Dict[str, Dict[str, Any]] = {}
    errs: List[str] = []
    for tab in TAB_ENGINE_ROI:
        if not (need - set(out)):
            break
        try:
            ws = sh.worksheet(tab)
            toks = [_norm(h) for h in ws.row_values(1)]
            si = next((i for i, t in enumerate(toks)
                       if t in ("symbol", "ticker")), None)
            ri = next((i for i, t in enumerate(toks)
                       if "expectedroi12m" in t), None)
            if si is None or ri is None:
                errs.append(tab + ":cols")
                continue
            syms = ws.col_values(si + 1)
            rois = ws.col_values(ri + 1)
            for s_raw, r_raw in zip(syms[1:], rois[1:]):
                u = str(s_raw).strip().upper()
                if u in need and u not in out:
                    val, tag = _parse_engine_roi_cell(r_raw)
                    if val is not None:
                        out[u] = {"roi": val, "tag": tag}
        except Exception as exc:  # noqa: BLE001
            errs.append(tab + ":" + type(exc).__name__)
    return out, errs


def build_risk_block(cands: List[Dict[str, Any]], eligible: set,
                     fnd: Optional[Dict[str, Dict[str, Any]]] = None
                     ) -> Dict[str, Any]:
    """v1.1.3: concentration + correlation-adjusted heat on the ELIGIBLE book
    (what Gen-2 would actually hold). Never raises; never edits the board."""
    try:
        fnd = fnd or {}
        rows = [{"symbol": c["symbol"], "name": c.get("name", ""),
                 "sector": (fnd.get(c["symbol"], {}).get("sector")
                            or c.get("sector") or ""),
                 "industry": fnd.get(c["symbol"], {}).get("industry") or ""}
                for c in cands if c["symbol"] in eligible]
        pos = rl.enrich_positions(rows)
        res = rl.check_limits(pos)
        trims = rl.suggest_trims(pos)
        return {"verdict": res["verdict"],
                "naive_heat_pct": res["heat"]["naive_heat_pct"],
                "effective_heat_pct": res["heat"]["effective_heat_pct"],
                "diversification_ratio": res["heat"]["diversification_ratio"],
                "country": res["concentration"]["country"],
                "theme": res["concentration"]["theme"],
                "breaches": [b["detail"] for b in res["breaches"]],
                "trims": [d["symbol"] for d in trims["drops"]],
                "feasible": trims["feasible"], "note": trims["note"],
                "rho": res["rho"]}
    except Exception as exc:  # noqa: BLE001
        return {"verdict": "ERROR", "error": f"{type(exc).__name__}:{exc}"}


def eligible_symbols(rows: List[List[Any]]) -> set:
    """Symbols whose board row says Gen2 Eligible == YES (last column)."""
    return {r[0] for r in rows or [] if r and r[-1] == "YES"}


def fetch_board_fundamentals(symbols: Sequence[str], sleep_s: float = 0.4
                             ) -> Tuple[Dict[str, Dict[str, Any]], List[str]]:
    """Per-symbol marketCap/totalDebt/sector/industry for the model screen.
    Board-sized only (<=12), gently paced; every miss is reported, never
    fabricated. yfinance absent => empty coverage with the reason."""
    out: Dict[str, Dict[str, Any]] = {}
    errs: List[str] = []
    try:
        import yfinance as yf
    except Exception as exc:  # noqa: BLE001
        return out, [f"yfinance_unavailable:{type(exc).__name__}"]
    import time as _t
    for sym in list(symbols)[:12]:
        try:
            info = yf.Ticker(_yahoo_symbol(sym)).get_info()
            rec = {"market_cap": info.get("marketCap"),
                   "interest_debt": info.get("totalDebt"),
                   "sector": info.get("sector") or "",
                   "industry": info.get("industry") or ""}
            if _fnd_valid(rec):
                out[sym] = rec
            else:
                errs.append(f"{sym}:no_data")
        except Exception as exc:  # noqa: BLE001
            errs.append(f"{sym}:{type(exc).__name__}")
        _t.sleep(sleep_s)
    return out, errs


def _yahoo_symbol(sym: str) -> str:
    """Yahoo-native mapping: `.US` is a TFB convention, not a Yahoo suffix."""
    s = str(sym).strip().upper()
    return s[:-3] if s.endswith(".US") else s


def _fnd_valid(rec: Dict[str, Any]) -> bool:
    return bool(rec.get("market_cap") or rec.get("interest_debt")
                or rec.get("sector"))


def _sb_cost_legacy() -> bool:
    """v1.3.0 kill switch: TFB_SB_COST_LEGACY=1 -> v1.2.0 behaviour
    (cost model computed for blocked names)."""
    return str(os.getenv("TFB_SB_COST_LEGACY") or "").strip().lower() in {
        "1", "true", "yes", "on"}


def evaluate_board(cands: List[Dict[str, Any]],
                   auth_index: Dict[str, Dict[str, Any]],
                   monitor: Dict[str, str],
                   equity: float,
                   fundamentals: Optional[Dict[str, Dict[str, Any]]] = None
                   ) -> Tuple[List[List[Any]], Dict[str, Any]]:
    """-> (Shadow_Board data rows, summary dict). Pure given inputs."""
    rows: List[List[Any]] = []
    eligible = 0
    blocked: Dict[str, int] = {}
    fnd_all = fundamentals or {}
    for c in cands:
        fnd = fnd_all.get(c["symbol"], {})
        sector = fnd.get("sector") or c.get("sector") or ""
        gate_row = {"name": c["name"], "sector": sector,
                    "industry": fnd.get("industry") or "",
                    "market_cap": fnd.get("market_cap"),
                    "interest_debt": fnd.get("interest_debt")}
        v = cg.evaluate(c["symbol"], gate_row, auth_index,
                        monitor=monitor, equity_sar=equity)
        roi = c.get("roi_pct")
        rt = ne = hurdle = None
        if v.invest_eligible or _sb_cost_legacy():
            ticket = c.get("market_value_sar") or (
                ob._venue_floor(c["symbol"]) or 10000.0)
            rt = ob.rt_cost_pct(c["symbol"], ticket)
            p = {"High": 0.65, "Medium": 0.55, "Low": 0.45}.get(
                c.get("confidence_band") or "", 0.50)
            verdict = "NO_COST_MODEL" if rt is None else "NO_ROI"
            if rt is not None and roi is not None:
                hurdle = max(3.0 * rt, 1.5)
                ne = p * roi - rt
                verdict = "TRADE" if ne >= hurdle else "EDGE_BELOW_COST"
        else:
            # v1.3.0: hard block terminates BEFORE the cost model exists.
            verdict = "BLOCKED — " + str(v.shariah_status or "INELIGIBLE")
        gen2 = bool(v.invest_eligible and verdict == "TRADE")
        if v.invest_eligible:
            eligible += 1
        else:
            key = ("FLOOR_LOCKED" if v.shariah_status in cg.INVEST_OK_STATUSES
                   else v.shariah_status)
            blocked[key] = blocked.get(key, 0) + 1
        mc, dbt = fnd.get("market_cap"), fnd.get("interest_debt")
        ratio = round(float(dbt) / float(mc) * 100.0, 1) if (mc and dbt) else ""
        rows.append([
            c["symbol"], c["name"], c["action"], sector,
            roi if roi is not None else "",
            c.get("confidence_band") or "",
            v.shariah_status, v.shariah_source, v.tradability, v.venue or "",
            "YES" if v.floor_unlocked else ("NO" if v.floor_unlocked is False else ""),
            round(rt, 2) if rt is not None else "",
            round(ne, 2) if ne is not None else "",
            round(hurdle, 2) if hurdle is not None else "",
            verdict, ratio,
            c.get("roi_src_cell") or "",                 # v1.4.0 ROI Src
            "YES" if gen2 else "NO",
        ])
    return rows, {"evaluated": len(cands), "compliance_eligible": eligible,
                  "blocked": blocked}


# --------------------------------------------------------------------------- #
# regime (network; failure-tolerant)                                           #
# --------------------------------------------------------------------------- #
def fetch_monthly_closes(symbol: str) -> List[Tuple[date, float]]:
    import httpx
    r = httpx.get(YAHOO_CHART.format(sym=symbol), timeout=30.0,
                  headers={"User-Agent": "Mozilla/5.0 (TFB shadow_board)"})
    r.raise_for_status()
    res = r.json()["chart"]["result"][0]
    ts = res.get("timestamp") or []
    closes = res["indicators"]["quote"][0].get("close") or []
    out = []
    for t, c in zip(ts, closes):
        if c is None:
            continue
        out.append((datetime.fromtimestamp(t, tz=timezone.utc).date(), float(c)))
    return rg.monthly_from_daily(out)


def build_regime_block() -> Dict[str, Any]:
    states: Dict[str, Dict[str, Any]] = {}
    errors: List[str] = []
    for sleeve, sym in REGIME_SLEEVES.items():
        try:
            mo = fetch_monthly_closes(sym)
            cur = rg.current_regime(mo)
            cur["abs_mom_pct"] = rg.abs_momentum_pct(mo)
            cur["regime"] = cur.get("state")
            states[sleeve] = cur
        except Exception as exc:  # noqa: BLE001
            errors.append(f"{sleeve}({sym}): {type(exc).__name__}")
    alloc = rg.allocate(states) if states else {"weights": {}, "rationale": []}
    stamp = rg.regime_stamp(states, alloc)
    if errors:
        stamp["errors"] = errors
    return stamp


# --------------------------------------------------------------------------- #
# sheets I/O                                                                   #
# --------------------------------------------------------------------------- #
def _open_sheet(cli: Optional[str]):
    import gspread
    from google.oauth2.service_account import Credentials
    sid = None
    for v in (cli, os.getenv("TARGET_SHEET_ID"), os.getenv("TRACK_SHEET_ID"),
              os.getenv("DEFAULT_SPREADSHEET_ID")):
        if v and str(v).strip():
            sid = str(v).strip(); break
    if not sid:
        raise SystemExit("::error::Spreadsheet ID missing.")
    path = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
    raw, b64 = os.getenv("GOOGLE_SHEETS_CREDENTIALS"), os.getenv("GOOGLE_SHEETS_CREDENTIALS_B64")
    if not path and (raw or b64):
        data = raw or base64.b64decode(b64).decode("utf-8")
        f = tempfile.NamedTemporaryFile("w", suffix=".json", delete=False)
        f.write(data); f.close(); path = f.name
    if not path:
        raise SystemExit("::error::Google credentials missing.")
    creds = Credentials.from_service_account_file(
        path, scopes=["https://www.googleapis.com/auth/spreadsheets"])
    return _open_by_key_waiting(gspread.authorize(creds), sid)


_SHEETS_TRANSIENT_STATUS = frozenset({429, 500, 502, 503, 504})
_SHEETS_OPEN_WAITS_S = (20.0, 40.0, 65.0)


def _sheets_status(exc: BaseException) -> Optional[int]:
    """v1.6.1: the HTTP status of a gspread APIError, or None."""
    resp = getattr(exc, "response", None)
    code = getattr(resp, "status_code", None)
    if code is None:
        code = getattr(exc, "code", None)
    try:
        return int(code) if code is not None else None
    except (TypeError, ValueError):
        return None


def _open_retry_enabled() -> bool:
    return str(os.getenv("TFB_SHEETS_OPEN_RETRY") or "1").strip().lower() not in (
        "0", "off", "false", "no")


def _open_by_key_waiting(gc: Any, sid: str, *, sleep=None, waits=_SHEETS_OPEN_WAITS_S) -> Any:
    """v1.6.1: gc.open_by_key(sid), waiting out a quota or server answer."""
    import time
    sleep = sleep or time.sleep
    if not _open_retry_enabled():
        return gc.open_by_key(sid)
    for attempt in range(len(waits) + 1):
        try:
            return gc.open_by_key(sid)
        except Exception as exc:
            status = _sheets_status(exc)
            if status not in _SHEETS_TRANSIENT_STATUS or attempt >= len(waits):
                raise
            print(f"[SHADOW-BOARD-OPEN v{SCRIPT_VERSION}] HTTP {status} - waiting "
                  f"{waits[attempt]:.0f} s, then try {attempt + 2} of {len(waits) + 1}", flush=True)
            sleep(waits[attempt])
    raise RuntimeError("unreachable")  # pragma: no cover


def _sb_atomic_write() -> bool:
    """v1.3.1 kill switch: TFB_SB_ATOMIC_WRITE=0 -> v1.3.0 clear()+update()."""
    return str(os.getenv("TFB_SB_ATOMIC_WRITE") or "1").strip().lower() not in (
        "0", "false", "off", "no")


_SB_PAD_ROWS = 60      # >= any real body (meta ~7 + blank + header + <=20 data)


def write_board(sh, data_rows: List[List[Any]], meta_lines: List[List[Any]]):
    """v1.3.1 [D-2]: one-shot rectangle write; see the version WHY block."""
    try:
        ws = sh.worksheet(TAB_OUT)
    except Exception:  # noqa: BLE001
        ws = sh.add_worksheet(title=TAB_OUT, rows=200, cols=len(OUT_HEADER))
    body = meta_lines + [[]] + [OUT_HEADER] + data_rows
    if not _sb_atomic_write():
        ws.clear()
        ws.update(values=body, range_name="A1")
        return
    width = max([len(OUT_HEADER)] + [len(r) for r in body if r])
    rect = [list(r) + [""] * (width - len(r)) for r in body]
    while len(rect) < _SB_PAD_ROWS:
        rect.append([""] * width)
    ws.update(values=rect, range_name="A1")


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--selftest", action="store_true")
    ap.add_argument("--sheet-id")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args(argv)
    if args.selftest:
        return _selftest()

    fz = freeze_verdict(_freeze_mode(), _freeze_today(), _freeze_holidays())  # v1.5.0
    if fz["note"]:
        print(fz["note"])
    if fz["skip"]:
        # v1.5.0 [P-175] enforce on a non-trading day: zero writes except the
        # evidence row. No Top_10 read, no yfinance, no board, no history.
        if not args.dry_run:
            try:
                _fsh = _open_sheet(args.sheet_id)
                _fsh.worksheet("_Run_Log").append_row(
                    [datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                     "INFO", "shadow_board", TAB_OUT, "FROZEN", fz["note"],
                     "", "", "", json.dumps({"version": SCRIPT_VERSION,
                                             "freeze": fz["reason"],
                                             "date": fz["date"]})],
                    value_input_option="RAW")
            except Exception:  # noqa: BLE001
                pass
        return 0

    os.environ.setdefault("TFB_COMPLIANCE_GATE_ENABLED", "1")
    equity = float(os.getenv("TFB_SHADOW_EQUITY_SAR") or "130000")

    sh = _open_sheet(args.sheet_id)
    _t10_tries = _t10_read_retries()                    # v1.6.0 (D7)
    if _t10_tries > 0:
        _t10_vals, cands, _t10_info = read_top10_settled(
            lambda: sh.worksheet(TAB_TOP10).get_all_values(),
            _t10_tries, _t10_read_wait_s())
        print(f"[SHADOW-BOARD-READ v{SCRIPT_VERSION}] "
              f"retries={_t10_info['retries']} first={_t10_info['first']} "
              f"final={_t10_info['final']} cands={len(cands)}")
    else:
        cands = rows_to_records(sh.worksheet(TAB_TOP10).get_all_values())
    try:
        holds = rows_to_records(sh.worksheet(TAB_HOLDINGS).get_all_values())
    except Exception:  # noqa: BLE001
        holds = []

    auth = sa.get_authority_index(force=True)
    monitor = sa.get_monitor_map()
    ameta = sa.get_meta()

    roi_mode = _engine_roi_mode()                        # v1.4.0
    roi_counters = {"blank": 0, "applied": 0, "fraction_fixed": 0,
                    "unresolved": 0}
    roi_errs: List[str] = []
    if roi_mode != "off":
        blanks = [c["symbol"] for c in cands if c.get("roi_pct") is None]
        roi_map, roi_errs = fetch_engine_roi_map(sh, blanks) if blanks \
            else ({}, [])
        roi_counters = apply_engine_roi(cands, roi_map, roi_mode)

    fnd, fnd_errs = fetch_board_fundamentals([c["symbol"] for c in cands])
    data_rows, summary = evaluate_board(cands, auth, monitor, equity, fnd)
    ok = eligible_symbols(data_rows)
    risk_block = build_risk_block(cands, ok, fnd)
    scan = pa.advisor_switch_scan(
        holds, [c for c in cands if c["symbol"] in ok])
    regime_block = build_regime_block()

    meta = [
        [f"SHADOW BOARD v{SCRIPT_VERSION}", f"as of {_now_riyadh()} Riyadh",
         f"equity={int(equity):,} SAR"],
        [f"authority rows={ameta.get('rows', 0)} as_of={ameta.get('as_of')}",
         f"authority_error={sa.last_error() or '-'}"],
        [f"evaluated={summary['evaluated']}",
         f"compliance_eligible={summary['compliance_eligible']}",
         "blocked=" + json.dumps(summary["blocked"])],
        ["switch scan: " + scan["verdict"],
         json.dumps(scan["proposals"][:3], ensure_ascii=False),
         f"pairs={scan['pairs_checked']}"],
        [f"fundamentals coverage={len(fnd)}/{len(cands)}",
         ";".join(fnd_errs[:4]) or "-"],
        ["risk: " + risk_block.get("verdict", "?"),
         (f"heat naive {risk_block.get('naive_heat_pct')}% -> effective "
          f"{risk_block.get('effective_heat_pct')}% "
          f"(div ratio {risk_block.get('diversification_ratio')})"),
         "country=" + json.dumps(risk_block.get("country") or {}),
         "breaches=" + json.dumps(risk_block.get("breaches") or [])],
        [risk_block.get("note", ""), "rho=" + json.dumps(risk_block.get("rho") or {})],
        ["regime: " + json.dumps(regime_block.get("sleeves", {}), default=str),
         "weights=" + json.dumps(regime_block.get("suggested_weights") or {}),
         ";".join(regime_block.get("errors", []) or [])],
        ["engine_roi: mode=" + roi_mode +
         " applied=%d/%d" % (roi_counters["applied"], roi_counters["blank"]) +
         " fraction_fixed=%d" % roi_counters["fraction_fixed"] +
         " unresolved=%d" % roi_counters["unresolved"],
         ";".join(roi_errs[:3]) or "-"],
        [regime_block.get("governance", "")],
    ]

    verdict = (f"[SHADOW-BOARD v{SCRIPT_VERSION}] cands={summary['evaluated']} "
               f"eligible={summary['compliance_eligible']} "
               f"blocked={summary['blocked']} switch={scan['verdict']} "
               f"auth_rows={ameta.get('rows', 0)} fnd={len(fnd)}/{len(cands)} "
               f"risk={risk_block.get('verdict')} "
               f"heat={risk_block.get('effective_heat_pct')}% "
               f"regime={'ERR' if regime_block.get('errors') else 'OK'} "
               f"w={json.dumps(regime_block.get('suggested_weights') or {})}")
    print(verdict)
    if args.dry_run:
        for r in data_rows[:10]:
            print("  ", r)
        return 0

    write_board(sh, data_rows, meta)

    # v1.2.0: append the regime reading, fail-soft. The board is already
    # written and must never be undone by evidence capture.
    if _regime_history_enabled():
        try:
            _cap = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
            _hrows = build_regime_history_rows(
                regime_block, _cap, _now_riyadh()[:10])
            if _hrows:
                try:
                    _hws = sh.worksheet(TAB_REGIME_HISTORY)
                except Exception:  # noqa: BLE001
                    _hws = sh.add_worksheet(
                        title=TAB_REGIME_HISTORY, rows=4000,
                        cols=len(REGIME_HISTORY_HEADER))
                    _hws.update(values=[REGIME_HISTORY_HEADER],
                                range_name="A1")
                    try:
                        _hws.freeze(rows=1)
                    except Exception:  # noqa: BLE001
                        pass
                _hws.append_rows(_hrows, value_input_option="RAW")
                print("[REGIME-HISTORY v1.2.0] appended "
                      + str(len(_hrows)) + " sleeve row(s)")
        except Exception as _e:  # noqa: BLE001
            print("[REGIME-HISTORY v1.2.0] WARN append failed "
                  "(board unaffected): " + str(_e))

    _rl_details: Dict[str, Any] = {"version": SCRIPT_VERSION}
    if fz["mode"] == "observe" and fz["nontrading"]:      # v1.5.0 read-back
        _rl_details["freeze_observe"] = fz["reason"]
    try:
        sh.worksheet("_Run_Log").append_row(
            [datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"), "INFO",
             "shadow_board", TAB_OUT, "OK", verdict, "", "", "",
             json.dumps(_rl_details)],
            value_input_option="RAW")
    except Exception:  # noqa: BLE001
        pass
    return 0


# --------------------------------------------------------------------------- #
# SELFTEST (offline; no sheets, no network)                                    #
# --------------------------------------------------------------------------- #
def _selftest() -> int:
    os.environ["TFB_COMPLIANCE_GATE_ENABLED"] = "1"
    checks: List[Tuple[str, bool]] = []
    hdr = ["Rank", "Symbol", "Company Name", "Action", "Expected ROI %",
           "Confidence", "Suggested SAR"]
    cols = resolve_columns(hdr)
    checks.append(("column resolution",
                   cols["symbol"] == 1 and cols["name"] == 2 and cols["roi"] == 4
                   and cols["confidence"] == 5 and cols["value_sar"] == 6))
    values = [["junk"], hdr,
              ["1", "7010.SR", "Saudi Telecom", "INVEST", "14.5%", "High", "18,000"],
              ["2", "9628.SR", "Lamasat", "INVEST", "22", "Medium", "9,000"],
              ["", "", "", "", "", "", ""]]
    recs = rows_to_records(values)
    checks.append(("records mapped + %% and comma parsed",
                   len(recs) == 2 and recs[0]["roi_pct"] == 14.5
                   and recs[0]["market_value_sar"] == 18000.0))
    # real-workbook clone: 18-row control preamble, SELECTED table, spacer,
    # second table ("ALL QUALIFIED") and a summary block — v1.0.1 must ingest
    # exactly the SELECTED rows and stop.
    pre = [["TOP 10 INVESTMENTS"], ["Status:", "Last run"], [""],
           ["CONTROL PANEL"]] + [[f"T10: knob {i}", "1.0"] for i in range(9)] + \
          [["KPIs"], ["Deployable (SAR)", "Exp. Gain"], ["100000", "17484"],
           [""], ["SELECTED — EXECUTABLE"]]
    tbl = [["Rank", "Symbol", "Name", "Expected ROI %", "Confidence"],
           ["1", "6960.T", "Fukuda Denshi", "35", "High"],
           ["2", "2269.T", "Meiji Holdings", "35", "High"],
           ["3", "0083.HK", "Sino Land", "35", "Medium"],
           [""],
           ["ALL QUALIFIED — TOP 30"],
           ["Rank", "Symbol", "Name", "ROI %", "Confidence"],
           ["1", "2269.T", "Meiji Holdings", "35", "High"],
           ["2", "9999.HK", "Tencent-ish", "22", "High"]]
    deep = rows_to_records(pre + tbl)
    checks.append(("deep preamble: exactly the 3 SELECTED rows, no bleed",
                   [r["symbol"] for r in deep] == ["6960.T", "2269.T", "0083.HK"]))
    pd_vals = [["MY PORTFOLIO"], ["Status:", "x"], [""], ["CONTROL"],
               ["PF: k", "1"], ["PF: k", "1"], ["PF: Rebalance", "Advisory"],
               [""], ["KPIs"],
               ["Portfolio (SAR)", "Holdings (SAR)"], ["30075", "30075"], [""],
               ["ACTIONS — one per holding"],
               ["Action", "Symbol", "Name", "Qty", "Market Value (SAR)",
                "Confidence", "Expected ROI %"],
               ["TRIM", "1050.SR", "Banque Saudi", "290", "5,684", "Low", "2"],
               ["HOLD", "5023.SR", "5023.SR", "100", "10,126", "", ""],
               [""],
               ["SECTOR SUMMARY (vs caps)"],
               ["Sector", "Value SAR", "Weight %"],
               ["Financials", "10302.0", "34.3"]]
    pd_recs = rows_to_records(pd_vals)
    checks.append(("PD: holdings only, summary block never parsed as symbols",
                   [r["symbol"] for r in pd_recs] == ["1050.SR", "5023.SR"]
                   and pd_recs[0]["market_value_sar"] == 5684.0))
    auth = cg.build_authority_index([
        {"symbol": "7010.SR", "status": "PASS", "as_of": str(date.today())}])
    rows, summary = evaluate_board(recs, auth, {}, equity=130000)
    by = {r[0]: r for r in rows}
    checks.append(("board: STC authority-pass + TRADE + Gen2 YES",
                   by["7010.SR"][6] == "AUTHORITY_PASS"
                   and by["7010.SR"][14] == "TRADE"
                   and by["7010.SR"][17] == "YES"))
    checks.append(("board: Nomu venue-blocked, Gen2 NO",
                   by["9628.SR"][6] == "VENUE_BLOCK" and by["9628.SR"][17] == "NO"))
    checks.append(("summary counts", summary["evaluated"] == 2
                   and summary["compliance_eligible"] == 1
                   and summary["blocked"] == {"VENUE_BLOCK": 1}))
    checks.append(("header width matches rows",
                   all(len(r) == len(OUT_HEADER) for r in rows)))
    # v1.4.0 engine-ROI battery (pure paths)
    checks.append(("roi parse: arrow-percent points",
                   _parse_engine_roi_cell("\u25b2 35.00%") == (35.0, "pct")))
    checks.append(("roi parse: bare fraction fixed x100",
                   _parse_engine_roi_cell("0.325") == (32.5, "fraction_fixed")))
    checks.append(("roi parse: cap drops implausible",
                   _parse_engine_roi_cell("999") == (None, "capped")))
    checks.append(("roi parse: dash empty",
                   _parse_engine_roi_cell("\u2014") == (None, "")))
    _c1 = [{"symbol": "AAA.US", "name": "a", "action": "", "roi_pct": None,
            "confidence_band": "High", "market_value_sar": 10000,
            "sector": ""},
           {"symbol": "BBB.US", "name": "b", "action": "", "roi_pct": 9.0,
            "confidence_band": "High", "market_value_sar": 10000,
            "sector": ""}]
    _m = {"AAA.US": {"roi": 21.5, "tag": "pct"}}
    _n_obs = apply_engine_roi([dict(x) for x in _c1], _m, "observe")
    _c_enf = [dict(x) for x in _c1]
    _n_enf = apply_engine_roi(_c_enf, _m, "enforce")
    checks.append(("apply observe: annotate only, roi stays None",
                   _n_obs["applied"] == 1 and _n_obs["blank"] == 1))
    checks.append(("apply enforce: blank filled + tagged, cockpit untouched",
                   _c_enf[0]["roi_pct"] == 21.5
                   and _c_enf[0]["roi_src_cell"] == "engine"
                   and _c_enf[1]["roi_pct"] == 9.0
                   and _n_enf["applied"] == 1))
    checks.append(("schema: Gen2 Eligible is STILL the last column",
                   OUT_HEADER[-1] == "Gen2 Eligible"
                   and OUT_HEADER[-2] == "ROI Src"))
    # cockpit header variant: `Conf` + `Ticket SAR` + `Sector` must bind
    v_hdr = ["Rank", "Symbol", "Name", "Sector", "Ticket SAR", "ROI %",
             "Engine ROI %", "Conf"]
    vcols = resolve_columns(v_hdr)
    checks.append(("cockpit tokens bind (Conf/Ticket SAR/Sector, ROI=first)",
                   vcols["confidence"] == 7 and vcols["value_sar"] == 4
                   and vcols["sector"] == 3 and vcols["roi"] == 5))
    fnd = {"2269.T": {"market_cap": 1.1e12, "interest_debt": 2.0e11,
                      "sector": "Consumer Staples", "industry": "Food"},
           "BBD.US": {"market_cap": 3.0e10, "interest_debt": 5.0e9,
                      "sector": "Financials", "industry": "Banks"}}
    f_cands = [{"symbol": "2269.T", "name": "Meiji Holdings", "action": "",
                "roi_pct": 17.5, "confidence_band": "High",
                "market_value_sar": 18000, "sector": ""},
               {"symbol": "BBD.US", "name": "Banco Bradesco", "action": "",
                "roi_pct": 9.0, "confidence_band": "High",
                "market_value_sar": 8000, "sector": ""},
               {"symbol": "4502.T", "name": "Takeda", "action": "",
                "roi_pct": 12.0, "confidence_band": "High",
                "market_value_sar": 15000, "sector": "Health Care"}]
    f_rows, _ = evaluate_board(f_cands, {}, {}, 130000, fnd)
    fb = {r[0]: r for r in f_rows}
    checks.append(("fundamentals -> Meiji real MODEL_SCREEN pass + ratio + YES",
                   fb["2269.T"][6] == "MODEL_SCREEN_PASS_NOT_FATWA"
                   and fb["2269.T"][15] == 18.2 and fb["2269.T"][16] == "YES"))
    checks.append(("fundamentals -> bank fails the screen",
                   fb["BBD.US"][6] == "MODEL_SCREEN_FAIL"
                   and fb["BBD.US"][16] == "NO"))
    checks.append(("no fundamentals -> honest UNKNOWN persists",
                   fb["4502.T"][6] == "UNKNOWN"))
    checks.append(("yahoo symbol mapping (.US stripped, natives pass)",
                   _yahoo_symbol("TRMD.US") == "TRMD"
                   and _yahoo_symbol("2269.T") == "2269.T"
                   and _yahoo_symbol("0083.HK") == "0083.HK"))
    checks.append(("coverage honesty: empty shell rejected, partial accepted",
                   not _fnd_valid({"market_cap": None, "interest_debt": None,
                                   "sector": "", "industry": ""})
                   and _fnd_valid({"market_cap": None, "interest_debt": None,
                                   "sector": "Energy", "industry": ""})))
    checks.append(("eligibility filter reads the YES column",
                   eligible_symbols(rows) == {"7010.SR"}))
    rb = build_risk_block(
        [{"symbol": "6960.T", "name": "Fukuda Denshi", "sector": "Healthcare"},
         {"symbol": "4503.T", "name": "Astellas Pharma", "sector": "Healthcare"},
         {"symbol": "2269.T", "name": "Meiji Holdings", "sector": "Consumer Defensive"},
         {"symbol": "TNK.US", "name": "Teekay Tankers", "sector": "Energy"},
         {"symbol": "EXE.US", "name": "Expand Energy", "sector": "Energy"}],
        {"6960.T", "4503.T", "2269.T", "TNK.US", "EXE.US"})
    checks.append(("risk block: live board reports BREACH + Japan 60%",
                   rb["verdict"] == "BREACH" and rb["country"]["Japan"] == 60.0))
    checks.append(("risk block: heat is correlation-adjusted below naive",
                   0 < rb["effective_heat_pct"] < rb["naive_heat_pct"]))
    checks.append(("risk block: structural infeasibility surfaced",
                   rb["feasible"] is False and "ADDING" in rb["note"]))
    checks.append(("risk block: only the eligible subset is scored",
                   build_risk_block(
                       [{"symbol": "A.US", "name": "A", "sector": "Energy"},
                        {"symbol": "B.T", "name": "B", "sector": "Utilities"}],
                       {"A.US"})["country"] == {"USA": 100.0}))
    mo = rg.monthly_from_daily([(date(2026, m, 1), 100.0 + m) for m in range(1, 13)])
    checks.append(("regime helpers importable end-to-end",
                   rg.current_regime(mo)["state"] in ("RISK_ON", "RISK_OFF")))
    # v1.5.0 freeze battery (pure paths; 2026-09-26 Sat / 09-27 Sun / 09-28 Mon)
    _hol = _freeze_holidays("2026-11-26, junk;2026-12-25")
    checks.append(("freeze: holiday env parses, junk dropped",
                   _hol == {date(2026, 11, 26), date(2026, 12, 25)}))
    checks.append(("freeze: weekend + holiday detection",
                   _is_nontrading_day(date(2026, 9, 26)) == (True, "weekend:Sat")
                   and _is_nontrading_day(date(2026, 9, 27))[0]
                   and _is_nontrading_day(date(2026, 9, 28)) == (False, "")
                   and _is_nontrading_day(date(2026, 11, 26), _hol)
                   == (True, "holiday:2026-11-26")))
    _f_off = freeze_verdict("off", date(2026, 9, 27))
    _f_obs = freeze_verdict("observe", date(2026, 9, 27))
    _f_enf = freeze_verdict("enforce", date(2026, 9, 27))
    _f_mon = freeze_verdict("enforce", date(2026, 9, 28))
    checks.append(("freeze: off never skips and prints nothing",
                   _f_off["skip"] is False and _f_off["note"] == ""))
    checks.append(("freeze: observe never skips, notes 'would freeze'",
                   _f_obs["skip"] is False and "would freeze" in _f_obs["note"]))
    checks.append(("freeze: enforce skips on Sunday with the frozen note",
                   _f_enf["skip"] is True and "frozen: weekend:Sun" in _f_enf["note"]))
    checks.append(("freeze: enforce on Monday runs normally",
                   _f_mon["skip"] is False and _f_mon["note"] == ""))
    checks.append(("freeze: mode parser explicit words only",
                   _freeze_mode() in ("off", "observe", "enforce")))
    passed = sum(1 for _, ok in checks if ok)
    for name, ok in checks:
        print(("PASS " if ok else "FAIL ") + name)
    print(f"[shadow_board v{SCRIPT_VERSION}] SELFTEST {passed}/{len(checks)}")
    return 0 if passed == len(checks) else 1


if __name__ == "__main__":
    sys.exit(main())
