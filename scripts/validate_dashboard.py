#!/usr/bin/env python3
# scripts/validate_dashboard.py
"""
================================================================================
TADAWUL FAST BRIDGE — DASHBOARD CONTRACT & GATE-INTEGRITY VALIDATOR (v1.3.7)
================================================================================

================================================================================
CHANGELOG
================================================================================
v1.3.7 (2026-12-11) — NO EXAMPLE FROM THE PORTFOLIO PAGE IN THE PUBLIC REPORT
--------------------------------------------------------------------------------
WHY: the repository is public, so this script's printed report and its JSON
(validate_dashboard.json and final_dashboard_validation.json, both uploaded)
are public. A check that warns or fails lists up to ten example symbols. On
My_Portfolio those examples are the owner's holdings. The page's checks passed
in every run read on 11 Dec, so nothing was shown; one duplicate row or one
price outside its day range would have named the holding.
WHAT: for a page in PRIVATE_EXAMPLE_PAGES (My_Portfolio) the printed report and
the JSON give the count ("N example(s), not printed (public log)") and no
example. The JSON gains "examples_withheld" on those results. The private
Dashboard_Audit tab keeps the examples, and every other page prints as before.
Checks, statuses, counts, thresholds and exit codes are unchanged.

v1.3.6 (2026-12-09) — A READ THE BUSY WORKBOOK DID NOT ANSWER IS WAITED OUT TOO
--------------------------------------------------------------------------------
WHY: sync run 48220463249 (9 Dec 2026, 06:23 Riyadh) wrote all 6,567
Global_Markets rows. From 07:17:49 this validator read the page back: three
60-second time-outs, then "HttpError 404 ... Requested entity was not found" on
the workbook the run had just written (it read again a minute later). Neither is
a quota answer or a 5xx, so v1.3.5 did not wait: the read fell back to 8 logical
engine rows, scope.coverage read "UNKNOWN literal-sheet extent" (FAIL, exit 2),
the global-markets leg went red and the tracker step after it was skipped.
WHAT: _transient_wait asks scripts/sheets_quota.py 1.2.0 wait_for_read: a read
that timed out, or the busy workbook's "Requested entity was not found", waits
30 s and then 60 s, inside the same READ_RETRIES (2). A quota answer and a
passing server fault keep their v1.3.5 waits. Any other error (another 404
included), or the last try, goes on exactly as before. With a sheets_quota
older than 1.2.0 the waits are those of v1.3.5. Checks, statuses, thresholds
and exit codes are unchanged; a workbook that stays busy still fails.

v1.3.5 (2026-11-21) — A PASSING SHEETS FAULT IS WAITED OUT, NOT A FAILED AUDIT
--------------------------------------------------------------------------------
WHY (owner, 21 Nov 2026 02:20 Riyadh, in Arabic: review the updates for 6 hours
and the updates they need): sync run 44801530434 (20 Nov, 22:22 Riyadh) wrote
all 6,602 Global_Markets rows, then this validator's literal read got Google's
"HttpError 500 ... Internal error encountered" once. The read fell back to the
logical engine rows, scope.coverage read "UNKNOWN literal-sheet extent" (FAIL,
exit 2), and the leg and the final-publication check went red. The same passing
fault ended three other runs that hour; sheets_quota 1.1.0 (PR 1040) taught
those scripts to wait it out, and this read was the one left.
WHAT: both literal reads - every page, and the decision surface - go through
_read_literal. A Sheets quota answer (429: 65 s, 65 s) or a passing server
fault (500/502/503/504: 15 s, then 30 s), as scripts/sheets_quota.py reads
them, is waited out and the read tried again, at most READ_RETRIES (2) times.
Any other error, or the last try, goes on exactly as in v1.3.4: the fallback
reader for a page, decision.read FAIL for the surface. Without
scripts/sheets_quota.py nothing is retried. Checks, statuses, thresholds and
exit codes are unchanged; a fault that lasts still fails.

v1.3.4 (2026-10-28) — FULL FEED BANNER IN THE EVIDENCE
--------------------------------------------------------------------------------
WHY (audit 2026-10-28): decision.feed_banner_present kept only the first 120
characters of the cockpit FEED banner, so every withheld verdict in the
19 failed daily_sync runs since 21 Oct reached the log, Dashboard_Audit and
final_dashboard_validation.json cut mid-reason ("... pool receipt cohort
unverified; Glob"), and the blocking reason had to be reconstructed from
other artifacts. WHAT: the detail keeps up to FEED_BANNER_DETAIL_MAX (1,000)
characters. Statuses, exit codes and every other check are unchanged.

v1.3.3 (2026-10-24) — SUPPORTED INSIGHTS REPORT CONTRACTS
--------------------------------------------------------------------------------
Match the sync writer's current and legacy seven-column Insights reports,
including their preserved order and normalized header aliases. Resolve row
checks using that actual contract. Mixed, duplicate and unsupported headers
still fail; all other page contracts and full-scope gates are unchanged.

v1.3.2 (2026-10-24) — FULL SOURCE SCOPE BY DEFAULT
--------------------------------------------------------------------------------
The old 1,500-row default left the tails of Global_Markets and Mutual_Funds
unchecked. The default bounded read now covers 20,000 data rows per page with
the existing over-read sentinel; the Sheets request count is unchanged. Any
observed overflow is a failed incomplete audit, with an explicitly UNKNOWN
tail, rather than a warning tolerated by daily_sync. An explicit lower bound
still limits work, but cannot certify a longer page. No trade gate is relaxed.

v1.3.1 (2026-10-21) — DECISION SURFACE: IN-PROGRESS RENDER + COCKPIT STATUS
--------------------------------------------------------------------------------
WHY: in sync run 39513589733 the global-markets and mutual-funds legs failed
on "cockpit data-grid header (Rank|Symbol) not found in first 16 rows". The
Top_10 cockpit run begun ~16:20 UTC had died hours earlier while its status
line still read "status: running…" (it writes that line first, then the
board), and the FAIL gave no hint why the grid was absent.
WHAT: (1) a header FAIL quotes the cockpit status line ("Last run ... |
status: ..."); (2) a running stamp older than VALIDATE_T10_INPROGRESS_MAX_AGE_MIN
(default 8; Apps Script stops runs at 6 minutes) FAILs at once as a stuck
cockpit run that must be re-run; (3) a RECENT running stamp (a render really
in progress) is re-read VALIDATE_T10_INPROGRESS_READS times (default 3; 0 =
v1.3.0) after VALIDATE_T10_INPROGRESS_WAIT_S (default 30). The checks, their
statuses and the exit-code contract are unchanged: a board that never appears
still FAILs, and nothing is skipped or downgraded.

v1.3.0 (2026-08-23) — W1A-1: ROUTE-AWARE SCOPE, OPEN VALIDATION, HONEST SAMPLING
--------------------------------------------------------------------------------
WHY (external audits 2026-08-22/23, adjudicated): (a) P1-1 — this validator
sampled the first 1,500 rows of 6,617-row pages and reported page-level
verdicts with no sampling label, and never validated Open although 465 GM /
118 CFX / 82 MF rows carried Open outside [Day Low, Day High] on the 08-23
export; (b) Top_10_Investments had ZERO default-scope coverage since v1.1.0
(correctly — the registry contract can't read a decision cockpit), so the
P0-5 class (funded ticket while the feed is NOT ACTIONABLE) had no
backend-side tripwire.

WHAT v1.3.0 ADDS (all additive; every v1.2.0 check byte-identical):
  1  sanity.open_present — blank-Open census per page. PASS when none blank,
     SKIP when the whole column is blank (structural source gap, e.g.
     Market_Leaders 255/255 — not a per-row anomaly), WARN on partial blanks.
  2  sanity.open_in_day_range — Open outside [day_low, day_high], WARN class
     (Class-B statistical per project taxonomy; report, never page-kill).
     Canonical key: open_price (registry: Price/"Open").
  3  scope.coverage — every market page now carries FULL(rows=N) as PASS or
     SAMPLE_ONLY(first N; more exist) as WARN. WARN exits 1, which
     daily_sync explicitly tolerates (it reds only on exit >= 2) — the page
     is labeled, production is not broken. --full / VALIDATE_FULL=1 lifts
     the cap to VALIDATE_FULL_MAX (default 20,000) for a certified run.
     Sampling detection is mechanical: the reader asks for one row beyond
     the cap (read_range already over-fetches +25; get_sheet_rows now asks
     limit=max_rows+1) and flags when it arrives.
  4  ROUTE-AWARE DECISION SURFACE — Top_10_Investments RETURNS to default
     scope, but through its own path, never the 118-col registry contract
     (the v1.1.0 rationale stands and is honored): a dedicated reader scans
     up to VALIDATE_T10_HEADER_SCAN (60) rows for the cockpit data-grid
     header (Rank|Symbol...), locates the FEED banner, and runs
     check_top10_surface:
       decision.header_found            FAIL if the cockpit grid is absent
       decision.feed_banner_present     FAIL if no FEED verdict line renders
       decision.sizing_withheld_when_blocked
                                        FAIL if the banner says NOT
                                        ACTIONABLE yet any selected row
                                        carries a numeric Ticket SAR or
                                        Shares — the P0-5 regression
                                        tripwire, now backend-side with
                                        exit-2 authority (daily_sync reds).
       decision.price_present           WARN on missing/non-positive Price
                                        when the feed is executable.
     check_top10 (v1.0.0 legacy) is retained verbatim and still reachable
     via the old orchestrator tail for any non-decision alias.
REVERSIBILITY: VALIDATE_DECISION_SURFACE=0 removes Top_10 from default scope
again (v1.2.0 scope, byte-equivalent); the sampling label and Open checks are
pure additions with no behavior flag — they only ever ADD result lines.

v1.2.0 (2026-07-01) — gate.buy_has_no_block_reason MADE GOVERNANCE-AWARE
--------------------------------------------------------------------------------
WHY: A live audit of the production workbook (2026-07-01) found 461 of the
gate's 462 total flagged rows across Market_Leaders/Global_Markets/
Mutual_Funds/My_Portfolio were NOT contradictions -- they were the engine's
OWN Conservative gate correctly demoting a moderate-score BUY-family signal.
Concrete example live on the sheet: My_Portfolio RCI.US carries
Recommendation=ACCUMULATE (the raw signal) with Final Action=WATCH,
Investability Status=WATCHLIST, and Block Reason="Conservative gate: overall
65 < 68". The row is NOT actionable and will NOT be invested in -- final_action
already says so. The gate as written reads only the raw Recommendation column,
so it flagged the leftover BUY-family LABEL as a hard FAIL even though the
engine's own governance layer (data_engine_v2's Conservative/Strict gates) had
already withheld the row from action. This is a validator false positive on
CORRECT two-layer behavior (Recommendation = raw signal, Final Action /
Investability Status = governed decision), not a data-integrity defect --
confirmed by cross-checking the actual Block Reason text on all 461: ~445 read
"Conservative gate: overall NN < 68", the remainder "Incomplete fundamentals
(D/E, FCF)" or (My_Portfolio) "Engine neutral (HOLD)" -- all engine-side
demotions, none a raw contradiction.

FIX: the check now only flags a BUY-family + block_reason row as a genuine
gate violation when the row is STILL marked actionable/investable despite the
block -- i.e. final_action == INVEST (preferred; falls back to
investability_status == INVESTABLE when final_action isn't on the page). A
BUY-family row correctly demoted to WATCH/WATCHLIST no longer fires. This is
the real contradiction the check was meant to catch (a row the engine still
intends to act on, yet also blocked) -- narrower, not weaker: it still fires
on that case exactly as before.

FAIL-SAFE WHEN GOVERNANCE STATE IS UNREADABLE: if a page carries block_reason
+ recommendation but exposes NEITHER final_action NOR investability_status
(so governance state can't be determined at all), the check falls back to the
prior v1.1.0 strict behavior (any BUY-family + block_reason = FAIL) rather
than silently passing -- never masks a genuine gap in unknown data.

REVERSIBILITY: set VALIDATE_GATE_BUY_BLOCK_STRICT=1 (or any truthy value) to
force the prior v1.1.0 strict behavior on every page regardless of governance
columns. Unset/0 (default) runs the v1.2.0 governance-aware check described
above. No schema, contract, or other gate/sanity/top10 check is touched.

v1.1.0 (2026-06-29) — Top_10_Investments REMOVED FROM DEFAULT PAGE SCOPE
--------------------------------------------------------------------------------
WHY: Top_10_Investments was redesigned (16_Decision_Top10.gs) from a flat
118-column ranked dump into a DECISION COCKPIT — a title / CONTROL-PANEL / KPI
band in rows 1-15, then dynamic SELECTED / ALL QUALIFIED / NEAR MISS / DATA GAPS
/ CANDIDATES grids whose columns (Symbol/Price/Score/Verdict/...) deliberately
do NOT match the registry's canonical 118-column Top_10 schema. Two consequences
made this validator's Top_10 audit a FALSE ALARM on every run:

  1. _detect_header_row scans only the top `scan`=14 rows for the registry
     headers. The cockpit's data-grid headers sit far below that (the CANDIDATES
     header is ~row 40), so the read_range header detector finds nothing, the
     literal-sheet path is abandoned, and the validator SILENTLY FALLS BACK to
     core.data_engine_v2.get_sheet_rows("Top_10_Investments") — i.e. it audits
     the engine's OWN placeholder Top_10 build, NOT the rendered cockpit. Proof
     from the live 2026-06-29 run: top10.no_missing_price flagged 2222.SR,
     1120.SR, AAPL, MSFT, NVDA as price-less while those exact rows carried
     prices on the cockpit tab — two different row sources. And the failure's
     own check name was `contract.keys_present` (the LOGICAL-path contract
     check), which ONLY the get_sheet_rows fallback ever emits — confirming the
     validator never read the literal cockpit.

  2. The eight keys it reported missing (sector_relative_score, conviction_score,
     top_factors, top_risks, position_size_hint, candlestick_pattern,
     candlestick_signal, candlestick_strength) belong to the ABANDONED
     118-column schema, which the cockpit no longer renders by design.

So both Top_10 FAILs (contract.keys_present, top10.no_missing_price) were
auditing a schema the page intentionally replaced, against a build the validator
could not even read — failing the whole sync job over a tab the cockpit OWNS and
carries its own audit for (NEAR MISS / DATA GAPS / CANDIDATES). Top_10 also has
NO hand-entered columns to protect (unlike My_Portfolio).

FIX: Top_10_Investments is removed from `_DEFAULT_PAGES` (commented, not deleted
— one line to restore). The contract/gate/sanity pages that PASS are unchanged.
check_top10() and the orchestrator's Top-10 branch are intentionally LEFT INTACT,
so an explicit `--pages Top_10_Investments` (or a future cockpit-aware header
scan) still runs the Top-10 checks on demand — NOTHING is removed.

REVERSIBILITY: uncomment the Top_10_Investments line in _DEFAULT_PAGES (or pass
--pages Top_10_Investments / set VALIDATE_PAGES) to restore prior behavior
exactly.

NOTE (out of scope of this file): daily_sync.yml currently sets
TFB_SYNC_DECISION_GUARD="0", which would let the sync OVERWRITE the cockpit with
a flat 118-col dump (to satisfy the OLD validator). It is inert only because
DEFAULT_SYNC_KEYS omits TOP_10_INVESTMENTS. Keep it "1" if Top_10 is to remain
the cockpit. No change is made here.

v1.0.0 — initial release (see body docstring below).
================================================================================

Post-refresh "System_Validation" gate. Reads the LIVE rendered sheet and checks
it against the DEPLOYED core.sheets.schema_registry, then asserts the
investability-gate verdicts are internally consistent. Designed to run in CI /
daily_sync with a meaningful exit code so a broken deploy fails loudly instead
of silently shipping a truncated or inconsistent sheet.

WHY THIS SCRIPT (and why it is NOT audit_data_quality.py)
---------------------------------------------------------
audit_data_quality.py audits each symbol's ENRICHED QUOTE (engine per-symbol
output) for freshness / unit-drift / provider-repair warnings. drift_detection.py
measures ML feature-distribution drift. Neither inspects the RENDERED SHEET for
structural correctness or gate-verdict consistency -- and the recurring failure
mode in this project is exactly the deploy gap where the engine emits the full
schema (e.g. 115 canonical keys) but the sheet header was never re-widened, so
the writer silently drops the extra columns. Auditing the engine's quote output
cannot see that, because it never looks at what actually landed on the sheet.

This validator therefore reads the LITERAL sheet cells (read_range) and compares
the actual header row to schema_registry.get_sheet_headers(page). It pulls the
EXPECTED width/order/headers from whatever registry is deployed at runtime, so:
  - sheet narrower than registry  -> CONTRACT FAIL (the classic deploy gap)
  - registry narrower than current code -> still surfaced (registry didn't deploy)
  - header order/content mismatch -> CONTRACT FAIL with the first divergence

It does NOT predict anything and assigns no reliability score. It checks that the
output is STRUCTURALLY INTACT and the gate's own fields agree with each other.
The forward-return question lives in track_performance.py; data freshness lives
in audit_data_quality.py. This is the third, orthogonal leg: output integrity.

WHAT IT CHECKS (per page)
-------------------------
CONTRACT (hard fail):
  - header count == registry width
  - last header == registry last header (e.g. "Block Reason")
  - header order/content == registry headers (reports first divergence,
    missing headers, and extra headers)

GATE INTEGRITY (hard fail; SKIPPED if the required columns are absent -- which
the CONTRACT check will already have flagged):
  - INVESTABLE rows with no current price OR no 12M forecast
  - final_action == INVEST on a REDUCE / SELL / STRONG_SELL / AVOID reco
  - BUY-family reco (STRONG_BUY / BUY / ACCUMULATE) STILL MARKED ACTIONABLE
    (final_action == INVEST, or investability_status == INVESTABLE when
    final_action isn't on the page) while carrying a non-empty block_reason
    (v1.2.0; a BUY-family row correctly demoted to WATCH/WATCHLIST by the
    engine's own gate is NOT flagged -- see CHANGELOG. Falls back to the prior
    strict "any block_reason" check when governance columns are both absent,
    or when VALIDATE_GATE_BUY_BLOCK_STRICT is set)
  - provider_engine_conflict == TRUE with a blank conflict_type

SANITY (warn):
  - duplicate symbols
  - current price outside [day_low, day_high]
  - current price outside [week_52_low, week_52_high]
  - expected_roi_12m beyond the v5.79.3 soft-cap ceiling (lenient; the cap
    asymptotes near +35%, this flags well past it)

TOP-10 (hard fail; only on the Top_10_Investments page):
  - any REDUCE / SELL / STRONG_SELL / AVOID reco
  - any row with a missing current price

READING THE SHEET (lesson from drift_detection.py v4.3.0)
---------------------------------------------------------
drift_detection.py v4.2.0 assumed `google_sheets_service.get_rows_for_sheet`,
which is NOT in that module's public API, collected zero rows, and failed
silently. This validator does not guess: it probes the documented surface and
degrades gracefully.
  PRIMARY:  google_sheets_service.read_range(spreadsheet_id, "<page>!A1:..N")
            -> raw rendered cells -> auto-detected header row -> dict rows.
            This is the literal sheet and is required for a TRUE contract check.
  FALLBACK: core.data_engine.get_sheet_rows / core.data_engine_v2.get_sheet_rows
            -> logical rows. The contract check is DEGRADED on this path (no
            literal header row), so it is reported as WARN with a note; gate /
            sanity checks still run on the logical rows.
Row-field resolution is dual: row.get(<canonical_key>) then row.get(<header>),
so the gate checks work whether rows are snake_case-keyed or header-keyed.

EXIT CODES
----------
  0  clean (all PASS / SKIP)
  1  WARN only (sanity flags, no structural or gate failure)
  2  FAIL (contract / gate-integrity / top-10 failure)
  3  could not run (registry unimportable, or no sheet reader available)

ENVIRONMENT
-----------
  VALIDATE_SHEET_ID / DEFAULT_SPREADSHEET_ID   spreadsheet id
  VALIDATE_PAGES                               comma-separated page list
  VALIDATE_MAX_ROWS                            max data rows per page (default 20000)
  VALIDATE_JSON_OUT                            write JSON report to this path
  VALIDATE_WRITE_SHEET                         truthy = also write Dashboard_Audit tab
  VALIDATE_AUDIT_TAB                           audit tab name (default Dashboard_Audit)
  VALIDATE_GATE_BUY_BLOCK_STRICT                truthy = force v1.1.0 strict
                                                 buy_has_no_block_reason on
                                                 every page (default off; see
                                                 v1.2.0 CHANGELOG)
  GOOGLE_SHEETS_CREDENTIALS / GOOGLE_CREDENTIALS   service account (JSON or b64)
  LOG_LEVEL                                    logger level (default INFO)
================================================================================
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import importlib
import inspect
import json
import logging
import math
import os
import sys
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple

# ---------------------------------------------------------------------------
# Version
# ---------------------------------------------------------------------------
SCRIPT_VERSION = "1.3.7"
SERVICE_VERSION = SCRIPT_VERSION
SCRIPT_NAME = "DashboardValidator"

# ---------------------------------------------------------------------------
# Project-wide truthy/falsy vocabulary (matches main._TRUTHY / _FALSY)
# ---------------------------------------------------------------------------
_TRUTHY = {"1", "true", "yes", "y", "on", "t", "enabled", "enable"}
_FALSY = {"0", "false", "no", "n", "off", "f", "disabled", "disable"}


def _env_bool(name: str, default: bool = False) -> bool:
    try:
        raw = (os.getenv(name, "") or "").strip().lower()
    except Exception:
        return bool(default)
    if not raw:
        return bool(default)
    if raw in _TRUTHY:
        return True
    if raw in _FALSY:
        return False
    return bool(default)


def _env_int(name: str, default: int, *, lo: Optional[int] = None) -> int:
    try:
        raw = (os.getenv(name, "") or "").strip()
        v = int(float(raw)) if raw else default
    except Exception:
        return default
    if lo is not None and v < lo:
        v = lo
    return v


def _env_csv(name: str, default: List[str]) -> List[str]:
    raw = (os.getenv(name, "") or "").strip()
    if not raw:
        return list(default)
    items = [x.strip() for x in raw.split(",") if x.strip()]
    return items or list(default)


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").strip().upper(),
    format="%(asctime)s | %(levelname)8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("DashboardValidator")

_RIYADH_TZ = timezone(timedelta(hours=3))


def _out(s: str) -> None:
    sys.stdout.write(s + "\n")


def _riyadh_now_str() -> str:
    return datetime.now(_RIYADH_TZ).strftime("%Y-%m-%d %H:%M:%S")


# ---------------------------------------------------------------------------
# Safe coercion
# ---------------------------------------------------------------------------
def _safe_str(x: Any) -> str:
    try:
        if x is None:
            return ""
        return str(x).strip()
    except Exception:
        return ""


def _safe_float(x: Any) -> Optional[float]:
    if x is None:
        return None
    try:
        if isinstance(x, bool):
            return None
        if isinstance(x, (int, float)):
            f = float(x)
            return None if (math.isnan(f) or math.isinf(f)) else f
        s = _safe_str(x)
        if not s or s.lower() in {"na", "n/a", "null", "none", "-", "—"}:
            return None
        s = s.replace(",", "").replace("%", "")
        f = float(s)
        return None if (math.isnan(f) or math.isinf(f)) else f
    except Exception:
        return None


def _norm_token(x: Any) -> str:
    """Upper-case, strip, collapse separators -> matches RecommendationType
    value strings ('STRONG_BUY' -> 'STRONG BUY')."""
    s = _safe_str(x).upper().replace("_", " ").replace("-", " ").replace("/", " ")
    while "  " in s:
        s = s.replace("  ", " ")
    return s.strip()


# Canonical 8-tier vocabulary (engine schemas.py authority).
_BUY_FAMILY = {"STRONG BUY", "BUY", "ACCUMULATE"}
_SELL_FAMILY = {"REDUCE", "SELL", "STRONG SELL", "AVOID"}

# Canonical engine keys the gate/sanity checks reference.
_K_SYMBOL = "symbol"
_K_PRICE = "current_price"
_K_F12 = "forecast_price_12m"
_K_ROI12 = "expected_roi_12m"
_K_RECO = "recommendation"
_K_INVEST = "investability_status"
_K_ACTION = "final_action"
_K_BLOCK = "block_reason"
_K_CONFLICT = "provider_engine_conflict"
_K_CTYPE = "conflict_type"
_K_DAY_HI = "day_high"
_K_DAY_LO = "day_low"
_K_W52_HI = "week_52_high"
_K_W52_LO = "week_52_low"
_K_OPEN = "open_price"          # v1.3.0: registry Price/"Open"


# ---------------------------------------------------------------------------
# Result model
# ---------------------------------------------------------------------------
# v1.3.7: pages whose example symbols are the owner's holdings. The printed report and the JSON are public
# (repository logs and uploaded files); the Dashboard_Audit tab is private and keeps the examples.
PRIVATE_EXAMPLE_PAGES = frozenset({"My_Portfolio"})
PRIVATE_EXAMPLE_NOTE = "%d example(s), not printed (public log)"


@dataclass
class CheckResult:
    page: str
    name: str
    status: str  # PASS | FAIL | WARN | SKIP
    count: int = 0
    examples: List[str] = field(default_factory=list)
    detail: str = ""

    def examples_private(self) -> bool:
        """v1.3.7: the examples of this page are the owner's holdings."""
        return str(self.page or "").strip() in PRIVATE_EXAMPLE_PAGES

    def public_examples(self, limit: int = 10) -> List[str]:
        """v1.3.7: the examples a public report may carry (none for a private page)."""
        return [] if self.examples_private() else list(self.examples[:limit])

    def to_dict(self) -> Dict[str, Any]:
        out = {
            "page": self.page,
            "name": self.name,
            "status": self.status,
            "count": self.count,
            "examples": self.public_examples(10),
            "detail": self.detail,
        }
        if self.examples_private() and self.examples:
            out["examples_withheld"] = len(self.examples)
        return out


# ---------------------------------------------------------------------------
# Registry loader (probe documented module paths; no guessing)
# ---------------------------------------------------------------------------
@dataclass
class _Registry:
    module: Any
    version: str

    def headers(self, page: str) -> List[str]:
        return list(self.module.get_sheet_headers(page))

    def keys(self, page: str) -> List[str]:
        return list(self.module.get_sheet_keys(page))

    def normalize(self, page: str) -> str:
        fn = getattr(self.module, "normalize_sheet_name", None)
        if callable(fn):
            try:
                return fn(page)
            except Exception:
                return page
        return page


def _load_registry() -> Optional[_Registry]:
    for modpath in (
        "core.sheets.schema_registry",
        "schema_registry",
        "core.schema_registry",
        "sheets.schema_registry",
    ):
        try:
            mod = importlib.import_module(modpath)
        except Exception:
            continue
        if all(callable(getattr(mod, fn, None)) for fn in ("get_sheet_headers", "get_sheet_keys")):
            ver = _safe_str(getattr(mod, "SCHEMA_VERSION", "")) or _safe_str(getattr(mod, "__version__", "")) or "unknown"
            logger.info("schema_registry loaded from %s (SCHEMA_VERSION=%s)", modpath, ver)
            return _Registry(module=mod, version=ver)
    return None


def _engine_version() -> str:
    for modpath in ("core.data_engine_v2", "core.data_engine"):
        try:
            mod = importlib.import_module(modpath)
        except Exception:
            continue
        v = _safe_str(getattr(mod, "__version__", ""))
        if v:
            return f"{modpath}={v}"
    return "unknown"


# ---------------------------------------------------------------------------
# Sheet reader: read_range (literal cells) primary; get_sheet_rows fallback
# ---------------------------------------------------------------------------
def _project_root_on_path() -> None:
    try:
        here = os.path.dirname(os.path.abspath(__file__))
        root = os.path.dirname(here)
        for p in (here, root):
            if p and p not in sys.path:
                sys.path.insert(0, p)
    except Exception:
        pass


_project_root_on_path()

from core.sheets.insights_contract import (  # noqa: E402
    INSIGHTS_PAGE, aligned_keys as insights_keys, header_token as insights_header_token,
    find_header_row as insights_header_row, trim_headers as insights_trim_headers,
)

# A1 end column wide enough to catch over-width sheets (DZ = 130 columns).
_READ_END_COL = "DZ"


def _resolve_read_range() -> Optional[Callable]:
    for modpath in (
        "integrations.google_sheets_service",
        "core.integrations.google_sheets_service",
        "google_sheets_service",
        "core.google_sheets_service",
    ):
        try:
            mod = importlib.import_module(modpath)
        except Exception:
            continue
        fn = getattr(mod, "read_range", None)
        if callable(fn):
            logger.info("sheet reader: %s.read_range", modpath)
            return fn
    return None


async def _resolve_get_sheet_rows() -> Optional[Tuple[Callable, bool, str]]:
    for modpath in ("core.data_engine", "core.data_engine_v2"):
        try:
            mod = importlib.import_module(modpath)
        except Exception:
            continue
        fn = getattr(mod, "get_sheet_rows", None)
        if callable(fn):
            return fn, inspect.iscoroutinefunction(fn), modpath
    return None


def _detect_header_row(
    grid: List[List[Any]], expected_tokens: set, scan: int = 14, normalizer: Callable = _safe_str
) -> int:
    """Return the index of the row most resembling the header (max overlap
    with expected headers/keys). -1 if nothing plausible."""
    best_idx, best_overlap = -1, 0
    for i, row in enumerate(grid[:scan]):
        if not isinstance(row, list):
            continue
        cells = {normalizer(c) for c in row if normalizer(c)}
        if not cells:
            continue
        overlap = len(cells & expected_tokens)
        if overlap > best_overlap:
            best_overlap, best_idx = overlap, i
    return best_idx if best_overlap >= 3 else -1


def _grid_to_rows(
    header_cells: List[Any], data_grid: List[List[Any]]
) -> List[Dict[str, Any]]:
    headers = [_safe_str(h) for h in header_cells]
    rows: List[Dict[str, Any]] = []
    for raw in data_grid:
        if not isinstance(raw, list):
            continue
        if not any(_safe_str(c) for c in raw):
            continue  # skip fully blank rows
        padded = list(raw) + [None] * max(0, len(headers) - len(raw))
        d: Dict[str, Any] = {}
        for i, h in enumerate(headers):
            if h:
                d[h] = padded[i]
        rows.append(d)
    return rows


@dataclass
class _PageData:
    page: str
    source: str            # "read_range" | "get_sheet_rows" | "none"
    header_cells: List[Any]  # literal header row (empty on get_sheet_rows path)
    rows: List[Dict[str, Any]]
    error: str = ""
    sampled: bool = False   # v1.3.0: more rows existed beyond max_rows


# v1.3.5 [TRANSIENT-READ]: a passing Sheets fault is waited out, not scored as a failed audit
READ_RETRIES = 2
_SLEEP: Optional[Callable] = None         # the wait between tries; None = asyncio.sleep (a test replaces it)


def _transient_wait(exc: BaseException, attempt: int) -> Optional[float]:
    """v1.3.5: seconds to wait before another literal read after a Sheets quota answer (429) or a passing
    server fault (500/502/503/504), else None. Without scripts/sheets_quota.py nothing is retried (v1.3.4).
    v1.3.6: with sheets_quota 1.2.0 a read that timed out, or the busy workbook's "Requested entity was not
    found", waits too (wait_for_read: 30 s, then 60 s)."""
    try:
        from scripts.sheets_quota import wait_for_transient  # noqa: PLC0415
    except Exception:  # noqa: BLE001 - the helper missing is the v1.3.4 behaviour, never a new failure
        return None
    try:
        from scripts.sheets_quota import wait_for_read  # noqa: PLC0415 - v1.3.6: sheets_quota 1.2.0
    except Exception:  # noqa: BLE001 - an older helper keeps the v1.3.5 waits
        return wait_for_transient(exc, attempt)
    return wait_for_read(exc, attempt)


async def _read_literal(read_range: Callable, sid: str, rng: str, page: str) -> Any:
    """v1.3.5: one literal read; a transient Sheets fault is waited out at most READ_RETRIES times, then raised."""
    loop = asyncio.get_running_loop()
    n = 0
    while True:
        try:
            grid = await loop.run_in_executor(None, lambda: read_range(sid, rng))
            return await _maybe_await(grid)
        except Exception as e:
            wait = _transient_wait(e, n + 1)
            if wait is None or n >= READ_RETRIES:
                raise
            n += 1
            logger.warning("v1.3.5 Sheets transient fault reading %s (%s); waiting %.0f s, then read %d of %d",
                           page, str(e)[:160], wait, n, READ_RETRIES)
            await (_SLEEP or asyncio.sleep)(wait)


async def _read_page(
    page: str,
    sid: str,
    reg: _Registry,
    read_range: Optional[Callable],
    rows_reader: Optional[Tuple[Callable, bool, str]],
    max_rows: int,
) -> _PageData:
    normalizer = insights_header_token if page == INSIGHTS_PAGE else _safe_str
    expected_tokens = {normalizer(value) for value in reg.headers(page) + reg.keys(page)}

    # PRIMARY: literal cells via read_range
    if read_range is not None and sid:
        rng = f"{page}!A1:{_READ_END_COL}{max(2, max_rows + 25)}"
        grid: Any = None
        try:
            grid = await _read_literal(read_range, sid, rng, page)        # v1.3.5: transient faults waited out
        except Exception as e:
            logger.warning("read_range failed for %s: %s", page, e)
            grid = None
        if isinstance(grid, list) and len(grid) >= 1:
            hr = insights_header_row(grid, 14) if page == INSIGHTS_PAGE else -1
            if hr < 0:
                hr = _detect_header_row(grid, expected_tokens, normalizer=normalizer)
            if hr >= 0:
                header_cells = list(grid[hr])
                avail = max(0, len(grid) - (hr + 1))
                rows = _grid_to_rows(header_cells, grid[hr + 1 : hr + 1 + max_rows])
                # v1.3.0: the range already over-fetches (+25), so any grid
                # rows beyond the cap prove the page continues -> SAMPLE_ONLY.
                return _PageData(page, "read_range", header_cells, rows,
                                 sampled=(avail > max_rows))
            logger.warning("read_range: header row not detected for %s", page)

    # FALLBACK: logical rows via engine get_sheet_rows (no literal header row)
    if rows_reader is not None:
        fn, is_async, modpath = rows_reader
        probe = max_rows + 1  # v1.3.0: one past the cap => sampling proof
        attempts: Tuple[Tuple[Tuple, Dict[str, Any]], ...] = (
            ((), {"sheet": page, "limit": probe}),
            ((), {"sheet_name": page, "limit": probe}),
            ((), {"page": page, "limit": probe}),
            ((page,), {"limit": probe}),
            ((page,), {}),
        )
        for args, kwargs in attempts:
            try:
                res = fn(*args, **kwargs) if is_async else fn(*args, **kwargs)
                res = await res if is_async else await _maybe_await(res)
                rows = _extract_rows(res)
                sampled = len(rows) > max_rows
                return _PageData(page, "get_sheet_rows", [], rows[:max_rows],
                                 sampled=sampled)
            except TypeError:
                continue
            except Exception as e:
                return _PageData(page, "none", [], [], error=f"{modpath}.get_sheet_rows: {e}")

    return _PageData(page, "none", [], [], error="no reader produced rows")


async def _maybe_await(x: Any) -> Any:
    return await x if inspect.isawaitable(x) else x


def _extract_rows(payload: Any) -> List[Dict[str, Any]]:
    if payload is None:
        return []
    if isinstance(payload, list):
        return [r for r in payload if isinstance(r, dict)]
    if isinstance(payload, dict):
        for k in ("rows", "row_objects", "items", "records", "data", "quotes", "results"):
            seq = payload.get(k)
            if isinstance(seq, list) and seq and isinstance(seq[0], dict):
                return [r for r in seq if isinstance(r, dict)]
    return []


# ---------------------------------------------------------------------------
# Row-field resolution (dual: canonical key, then header name)
# ---------------------------------------------------------------------------
def _resolve(row: Dict[str, Any], k2h: Dict[str, str], key: str) -> Any:
    if key in row:
        return row.get(key)
    h = k2h.get(key)
    if h and h in row:
        return row.get(h)
    return None


def _present(row: Dict[str, Any], k2h: Dict[str, str], key: str) -> bool:
    return (key in row) or (k2h.get(key, "") in row)


def _has_column(actual_set: set, k2h: Dict[str, str], key: str) -> bool:
    """True if the page can carry this canonical key (its header is on the
    sheet, or the registry maps it)."""
    h = k2h.get(key, "")
    return bool(h) and (h in actual_set or not actual_set)


# ---------------------------------------------------------------------------
# CONTRACT check
# ---------------------------------------------------------------------------
def check_contract(page: str, expected_headers: List[str], actual_headers: List[str]) -> CheckResult:
    exp = [_safe_str(h) for h in expected_headers]
    # trim trailing empties from the actual header row
    act = [_safe_str(h) for h in actual_headers]
    while act and act[-1] == "":
        act.pop()

    if page == INSIGHTS_PAGE and insights_keys(insights_trim_headers(actual_headers)) is not None:
        return CheckResult(page, "contract.header_match", "PASS",
                           detail="7 columns, supported current/legacy Insights report in its written order")

    if act == exp and page != INSIGHTS_PAGE:
        return CheckResult(page, "contract.header_match", "PASS",
                           detail=f"{len(act)} columns, ends with '{act[-1] if act else ''}'")

    detail_bits: List[str] = [f"expected {len(exp)} cols, found {len(act)}"]
    if page == INSIGHTS_PAGE:
        detail_bits.append("headers do not match one complete supported Insights report")
    if exp:
        exp_last = exp[-1]
        act_last = act[-1] if act else "(none)"
        if act_last != exp_last:
            detail_bits.append(f"last col '{act_last}' != expected '{exp_last}'")
    missing = [h for h in exp if h not in act]
    extra = [h for h in act if h not in exp]
    if missing:
        detail_bits.append("missing: " + ", ".join(missing[:8]) + (" ..." if len(missing) > 8 else ""))
    if extra:
        detail_bits.append("extra: " + ", ".join(extra[:8]) + (" ..." if len(extra) > 8 else ""))
    if not missing and not extra:
        # same set, different order -> find first divergence
        for i in range(min(len(exp), len(act))):
            if exp[i] != act[i]:
                detail_bits.append(f"order diverges at col {i + 1}: '{act[i]}' vs '{exp[i]}'")
                break
    examples = (missing[:5] or extra[:5])
    return CheckResult(page, "contract.header_match", "FAIL",
                       count=len(missing) + len(extra), examples=examples,
                       detail="; ".join(detail_bits))


def check_contract_logical(page: str, expected_keys: List[str], rows: List[Dict[str, Any]]) -> CheckResult:
    """Degraded contract check for the get_sheet_rows path (no literal header
    row). Verifies the logical rows expose the expected canonical keys."""
    if not rows:
        return CheckResult(page, "contract.keys_present", "WARN", detail="no rows to inspect (logical path)")
    seen = set()
    for r in rows[:50]:
        seen |= set(r.keys())
    missing = [k for k in expected_keys if k not in seen]
    if not missing:
        return CheckResult(page, "contract.keys_present", "WARN",
                           detail="logical rows expose all expected keys, but the LITERAL sheet header was not read (read_range unavailable) -- run with a reachable google_sheets_service for a true contract check")
    return CheckResult(page, "contract.keys_present", "FAIL", count=len(missing),
                       examples=missing[:8],
                       detail="logical rows missing expected keys: " + ", ".join(missing[:8]))


# ---------------------------------------------------------------------------
# GATE INTEGRITY checks
# ---------------------------------------------------------------------------
def check_gate(page: str, k2h: Dict[str, str], actual_set: set, rows: List[Dict[str, Any]]) -> List[CheckResult]:
    out: List[CheckResult] = []

    def sym(r: Dict[str, Any]) -> str:
        return _safe_str(_resolve(r, k2h, _K_SYMBOL)) or "?"

    # 1) INVESTABLE with no price or no 12M forecast
    if _has_column(actual_set, k2h, _K_INVEST):
        bad: List[str] = []
        for r in rows:
            if _norm_token(_resolve(r, k2h, _K_INVEST)) != "INVESTABLE":
                continue
            price = _safe_float(_resolve(r, k2h, _K_PRICE))
            f12 = _safe_float(_resolve(r, k2h, _K_F12))
            if price is None or price <= 0 or f12 is None or f12 <= 0:
                bad.append(sym(r))
        out.append(CheckResult(page, "gate.investable_has_price_and_forecast",
                               "FAIL" if bad else "PASS", count=len(bad), examples=bad,
                               detail="INVESTABLE rows missing current price or 12M forecast" if bad else ""))
    else:
        out.append(CheckResult(page, "gate.investable_has_price_and_forecast", "SKIP",
                               detail="investability_status column not present (see contract)"))

    # 2) final_action == INVEST on a sell-family reco
    if _has_column(actual_set, k2h, _K_ACTION) and _has_column(actual_set, k2h, _K_RECO):
        bad = []
        for r in rows:
            if _norm_token(_resolve(r, k2h, _K_ACTION)) != "INVEST":
                continue
            if _norm_token(_resolve(r, k2h, _K_RECO)) in _SELL_FAMILY:
                bad.append(sym(r))
        out.append(CheckResult(page, "gate.no_invest_on_sell_reco",
                               "FAIL" if bad else "PASS", count=len(bad), examples=bad,
                               detail="final_action=INVEST on a REDUCE/SELL/STRONG_SELL/AVOID reco" if bad else ""))
    else:
        out.append(CheckResult(page, "gate.no_invest_on_sell_reco", "SKIP",
                               detail="final_action or recommendation column not present"))

    # 3) BUY-family reco STILL MARKED ACTIONABLE carrying a non-empty
    #    block_reason (v1.2.0 -- see CHANGELOG). A BUY-family row the engine's
    #    own Conservative/Strict gate has already demoted to WATCH/WATCHLIST
    #    (final_action != INVEST / investability_status != INVESTABLE) is
    #    CORRECTLY governed, not a contradiction -- only fire when the row is
    #    STILL treated as actionable/investable despite the block. Falls back
    #    to the prior v1.1.0 strict rule (any BUY-family + block_reason) when
    #    neither governance column is present, or when
    #    VALIDATE_GATE_BUY_BLOCK_STRICT is set -- fail-safe, never masks a
    #    genuine gap when governance state can't be read.
    if _has_column(actual_set, k2h, _K_BLOCK) and _has_column(actual_set, k2h, _K_RECO):
        has_action = _has_column(actual_set, k2h, _K_ACTION)
        has_invest = _has_column(actual_set, k2h, _K_INVEST)
        strict_mode = _env_bool("VALIDATE_GATE_BUY_BLOCK_STRICT", False) or not (has_action or has_invest)
        bad = []
        for r in rows:
            if _norm_token(_resolve(r, k2h, _K_RECO)) not in _BUY_FAMILY:
                continue
            if not _safe_str(_resolve(r, k2h, _K_BLOCK)):
                continue
            if strict_mode:
                bad.append(sym(r))
                continue
            # governance-aware: only a genuine contradiction if the row is
            # STILL marked actionable/investable despite carrying the block.
            if has_action:
                still_actionable = _norm_token(_resolve(r, k2h, _K_ACTION)) == "INVEST"
            else:
                still_actionable = _norm_token(_resolve(r, k2h, _K_INVEST)) == "INVESTABLE"
            if still_actionable:
                bad.append(sym(r))
        mode_note = "strict" if strict_mode else "governance-aware"
        out.append(CheckResult(page, "gate.buy_has_no_block_reason",
                               "FAIL" if bad else "PASS", count=len(bad), examples=bad,
                               detail=(f"BUY-family reco still marked actionable with a non-empty block_reason [{mode_note}]" if bad else "")))
    else:
        out.append(CheckResult(page, "gate.buy_has_no_block_reason", "SKIP",
                               detail="block_reason or recommendation column not present"))

    # 4) provider_engine_conflict TRUE with blank conflict_type
    if _has_column(actual_set, k2h, _K_CONFLICT) and _has_column(actual_set, k2h, _K_CTYPE):
        bad = []
        for r in rows:
            if _norm_token(_resolve(r, k2h, _K_CONFLICT)) not in {"TRUE", "YES", "1"}:
                continue
            if not _safe_str(_resolve(r, k2h, _K_CTYPE)):
                bad.append(sym(r))
        out.append(CheckResult(page, "gate.conflict_has_type",
                               "FAIL" if bad else "PASS", count=len(bad), examples=bad,
                               detail="provider_engine_conflict=TRUE with blank conflict_type" if bad else ""))
    else:
        out.append(CheckResult(page, "gate.conflict_has_type", "SKIP",
                               detail="provider_engine_conflict or conflict_type column not present"))

    return out


# ---------------------------------------------------------------------------
# SANITY checks (warn)
# ---------------------------------------------------------------------------
def check_sanity(page: str, k2h: Dict[str, str], actual_set: set, rows: List[Dict[str, Any]]) -> List[CheckResult]:
    out: List[CheckResult] = []

    def sym(r: Dict[str, Any]) -> str:
        return _safe_str(_resolve(r, k2h, _K_SYMBOL)) or "?"

    # duplicate symbols
    seen: Dict[str, int] = {}
    for r in rows:
        s = sym(r)
        if s and s != "?":
            seen[s] = seen.get(s, 0) + 1
    dups = [f"{s}x{n}" for s, n in seen.items() if n > 1]
    out.append(CheckResult(page, "sanity.no_duplicate_symbols",
                           "WARN" if dups else "PASS", count=len(dups), examples=dups,
                           detail="duplicate symbols on page" if dups else ""))

    # price outside day range
    if _has_column(actual_set, k2h, _K_DAY_HI) and _has_column(actual_set, k2h, _K_DAY_LO):
        bad: List[str] = []
        for r in rows:
            p = _safe_float(_resolve(r, k2h, _K_PRICE))
            hi = _safe_float(_resolve(r, k2h, _K_DAY_HI))
            lo = _safe_float(_resolve(r, k2h, _K_DAY_LO))
            if p is None or hi is None or lo is None or hi <= 0 or lo <= 0:
                continue
            if p < lo or p > hi:
                bad.append(sym(r))
        out.append(CheckResult(page, "sanity.price_in_day_range",
                               "WARN" if bad else "PASS", count=len(bad), examples=bad,
                               detail="current price outside [day_low, day_high]" if bad else ""))

    # v1.3.0 (W1A-1 / audit P1-1): Open census + Open-vs-day-range.
    if _has_column(actual_set, k2h, _K_OPEN):
        blanks = [sym(r) for r in rows
                  if _safe_float(_resolve(r, k2h, _K_OPEN)) is None]
        if rows and len(blanks) == len(rows):
            out.append(CheckResult(page, "sanity.open_present", "SKIP",
                                   count=len(blanks),
                                   detail="Open column entirely blank "
                                          "(structural source gap, not "
                                          "per-row anomalies)"))
        else:
            out.append(CheckResult(page, "sanity.open_present",
                                   "WARN" if blanks else "PASS",
                                   count=len(blanks), examples=blanks,
                                   detail="rows with blank Open"
                                   if blanks else ""))
        if _has_column(actual_set, k2h, _K_DAY_HI) and _has_column(
                actual_set, k2h, _K_DAY_LO):
            bad = []
            for r in rows:
                o = _safe_float(_resolve(r, k2h, _K_OPEN))
                hi = _safe_float(_resolve(r, k2h, _K_DAY_HI))
                lo = _safe_float(_resolve(r, k2h, _K_DAY_LO))
                if o is None or hi is None or lo is None or hi <= 0 or lo <= 0:
                    continue
                if o < lo or o > hi:
                    bad.append(f"{sym(r)}={o}")
            out.append(CheckResult(
                page, "sanity.open_in_day_range",
                "WARN" if bad else "PASS", count=len(bad), examples=bad,
                detail="Open outside [day_low, day_high]" if bad else ""))

    # price outside 52w range
    if _has_column(actual_set, k2h, _K_W52_HI) and _has_column(actual_set, k2h, _K_W52_LO):
        bad = []
        for r in rows:
            p = _safe_float(_resolve(r, k2h, _K_PRICE))
            hi = _safe_float(_resolve(r, k2h, _K_W52_HI))
            lo = _safe_float(_resolve(r, k2h, _K_W52_LO))
            if p is None or hi is None or lo is None or hi <= 0 or lo <= 0:
                continue
            if p < lo or p > hi:
                bad.append(sym(r))
        out.append(CheckResult(page, "sanity.price_in_52w_range",
                               "WARN" if bad else "PASS", count=len(bad), examples=bad,
                               detail="current price outside [week_52_low, week_52_high]" if bad else ""))

    # expected_roi_12m beyond soft-cap ceiling (lenient; cap asymptotes ~+0.35)
    if _has_column(actual_set, k2h, _K_ROI12):
        bad = []
        for r in rows:
            v = _safe_float(_resolve(r, k2h, _K_ROI12))
            if v is None:
                continue
            # value may be fraction (0.35) or points (35); use a lenient ceiling either way
            over = (abs(v) <= 1.5 and abs(v) > 0.40) or (abs(v) > 1.5 and abs(v) > 40.0)
            if over:
                bad.append(f"{sym(r)}={v}")
        out.append(CheckResult(page, "sanity.roi12_within_softcap",
                               "WARN" if bad else "PASS", count=len(bad), examples=bad,
                               detail="expected_roi_12m beyond soft-cap ceiling (review)" if bad else ""))

    return out


# ---------------------------------------------------------------------------
# TOP-10 checks (hard fail)
# ---------------------------------------------------------------------------
def check_top10(page: str, k2h: Dict[str, str], actual_set: set, rows: List[Dict[str, Any]]) -> List[CheckResult]:
    out: List[CheckResult] = []

    def sym(r: Dict[str, Any]) -> str:
        return _safe_str(_resolve(r, k2h, _K_SYMBOL)) or "?"

    if _has_column(actual_set, k2h, _K_RECO):
        bad = [sym(r) for r in rows if _norm_token(_resolve(r, k2h, _K_RECO)) in _SELL_FAMILY]
        out.append(CheckResult(page, "top10.no_sell_family",
                               "FAIL" if bad else "PASS", count=len(bad), examples=bad,
                               detail="Top 10 contains a REDUCE/SELL/STRONG_SELL/AVOID reco" if bad else ""))
    else:
        out.append(CheckResult(page, "top10.no_sell_family", "SKIP",
                               detail="recommendation column not present"))

    bad = []
    for r in rows:
        p = _safe_float(_resolve(r, k2h, _K_PRICE))
        if p is None or p <= 0:
            bad.append(sym(r))
    out.append(CheckResult(page, "top10.no_missing_price",
                           "FAIL" if bad else "PASS", count=len(bad), examples=bad,
                           detail="Top 10 row with missing current price" if bad else ""))
    return out


# ---------------------------------------------------------------------------
# Orchestrator
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# v1.3.0 (W1A-1) — ROUTE-AWARE DECISION SURFACE (Top_10 cockpit)
# ---------------------------------------------------------------------------
_DECISION_PAGES = ("Top_10_Investments",)
_T10_BANNER_TOKENS = ("FEED", "ACTIONABLE")


def _decision_surface_enabled() -> bool:
    """VALIDATE_DECISION_SURFACE=0 restores the exact v1.2.0 default scope."""
    return _env_bool("VALIDATE_DECISION_SURFACE", True)


def _is_decision_page(page: str) -> bool:
    p = _safe_str(page).strip().lower()
    return any(p == d.lower() for d in _DECISION_PAGES)


def _find_decision_header(grid: List[List[Any]]) -> int:
    """Cockpit data-grid header: first cell 'Rank' with 'Symbol' among the
    first four cells. Registry-token detection can't find it (v1.1.0 WHY),
    so this looks for the cockpit's own signature."""
    for i, row in enumerate(grid):
        if not isinstance(row, list) or not row:
            continue
        c0 = _safe_str(row[0]).strip()
        first4 = {_safe_str(c).strip() for c in row[:4]}
        if c0 == "Rank" and "Symbol" in first4:
            return i
    return -1


def _find_feed_banner(grid: List[List[Any]], upto: int) -> str:
    """First row above the data grid whose joined text carries the FEED
    verdict tokens. Returns the joined text ('' = banner absent)."""
    for row in grid[: max(0, upto)]:
        if not isinstance(row, list):
            continue
        txt = " ".join(_safe_str(c) for c in row if _safe_str(c)).strip()
        up = txt.upper()
        if all(tok in up for tok in _T10_BANNER_TOKENS):
            return txt
    return ""


def _cockpit_status_line(grid: List[List[Any]]) -> str:
    """v1.3.1: the cockpit's own run line ('Last run <stamp> | status: <s>
    ...', 16_Decision_Top10.gs dt10StatusLine_) from the scanned rows, or ''.
    Read-only; used to explain a missing grid and to detect a render in
    progress."""
    for row in grid or []:
        if not isinstance(row, list):
            continue
        for c in row:
            txt = _safe_str(c).strip()
            if "| status:" in txt and txt.lower().startswith("last run"):
                return txt
    return ""


def _cockpit_render_in_progress(grid: List[List[Any]]) -> bool:
    """v1.3.1: True while the cockpit says 'status: running' (it writes that
    line first, then the board). A grid read in that window is an
    in-progress table, not a published one."""
    line = _cockpit_status_line(grid).lower()
    return "| status: running" in line


def _cockpit_status_age_min(line: str, now_utc: Optional[datetime] = None) -> Optional[float]:
    """v1.3.1: minutes since the cockpit's 'Last run yyyy-MM-dd HH:mm:ss'
    stamp, or None when it cannot be read. dt10StatusLine_ formats the stamp
    in the Apps Script project time zone (Riyadh, UTC+3);
    VALIDATE_T10_COCKPIT_UTC_OFFSET_MIN overrides the 180-minute offset."""
    txt = _safe_str(line).strip()
    if not txt.lower().startswith("last run "):
        return None
    try:
        stamp = datetime.strptime(txt[9:28], "%Y-%m-%d %H:%M:%S")
    except Exception:
        return None
    offset = _env_int("VALIDATE_T10_COCKPIT_UTC_OFFSET_MIN", 180)
    stamp_utc = (stamp - timedelta(minutes=offset)).replace(tzinfo=timezone.utc)
    now = now_utc or datetime.now(timezone.utc)
    return (now - stamp_utc).total_seconds() / 60.0


# v1.3.4: the banner is the cockpit's own blocking reason; keep it whole.
FEED_BANNER_DETAIL_MAX = 1000


def check_top10_surface(page: str, grid: List[List[Any]]) -> List[CheckResult]:
    """Decision-surface checks for the Top_10 cockpit — the backend-side
    P0-5 tripwire. FAIL here exits 2 and daily_sync goes RED by design."""
    out: List[CheckResult] = []
    hr = _find_decision_header(grid)
    if hr < 0:
        # v1.3.1: name the cockpit's own status line, so a FAIL says whether
        # the board is mid-render, failed, or genuinely missing.
        status_line = _cockpit_status_line(grid)
        out.append(CheckResult(page, "decision.header_found", "FAIL",
                               detail=f"cockpit data-grid header (Rank|Symbol) "
                                      f"not found in first {len(grid)} rows"
                                      + (f"; cockpit says: {status_line[:160]}"
                                         if status_line else "")))
        return out
    out.append(CheckResult(page, "decision.header_found", "PASS"))

    banner = _find_feed_banner(grid, hr)
    out.append(CheckResult(page, "decision.feed_banner_present",
                           "PASS" if banner else "FAIL",
                           detail=banner[:FEED_BANNER_DETAIL_MAX] if banner
                           else "no FEED verdict line above the data grid"))
    blocked = "NOT ACTIONABLE" in banner.upper()

    header = [_safe_str(c).strip() for c in grid[hr]]

    def col(name: str) -> int:
        try:
            return header.index(name)
        except ValueError:
            return -1

    i_sym, i_tkt = col("Symbol"), col("Ticket SAR")
    i_shr, i_prc = col("Shares"), col("Price")

    def cell(row: List[Any], i: int) -> str:
        return _safe_str(row[i]).strip() if 0 <= i < len(row) else ""

    data: List[List[Any]] = []
    for row in grid[hr + 1:]:
        if not isinstance(row, list) or not cell(row, i_sym):
            break  # first symbol-blank row ends the SELECTED grid
        data.append(row)

    if blocked:
        sized = []
        for row in data:
            t = _safe_float(cell(row, i_tkt))
            sh = _safe_float(cell(row, i_shr))
            if (t is not None and t > 0) or (sh is not None and sh > 0):
                sized.append(f"{cell(row, i_sym)}"
                             f"(ticket={cell(row, i_tkt) or '-'},"
                             f"shares={cell(row, i_shr) or '-'})")
        out.append(CheckResult(
            page, "decision.sizing_withheld_when_blocked",
            "FAIL" if sized else "PASS", count=len(sized) or len(data),
            examples=sized,
            detail="feed NOT ACTIONABLE yet row carries numeric sizing "
                   "(P0-5 regression)" if sized else
                   f"feed blocked; all {len(data)} selected row(s) unsized"))
    else:
        out.append(CheckResult(page, "decision.sizing_withheld_when_blocked",
                               "SKIP", detail="feed not blocked"))
        missing = [cell(r, i_sym) for r in data
                   if (_safe_float(cell(r, i_prc)) or 0) <= 0]
        out.append(CheckResult(page, "decision.price_present",
                               "WARN" if missing else "PASS",
                               count=len(missing), examples=missing,
                               detail="selected row without positive Price"
                               if missing else ""))
    return out


async def _run_decision_surface(page: str, sid: str,
                                read_range: Optional[Callable]
                                ) -> List[CheckResult]:
    if read_range is None or not sid:
        return [CheckResult(page, "decision.read", "SKIP",
                            detail="decision surface requires the "
                                   "read_range reader")]
    depth = _env_int("VALIDATE_T10_HEADER_SCAN", 60, lo=20) + 60
    rng = f"{page}!A1:AZ{depth}"
    # v1.3.1 (2026-10-21): the cockpit writes "status: running…" before it
    # draws the board, so a read in that short window sees banner rows and no
    # grid. A RECENT running stamp (<= VALIDATE_T10_INPROGRESS_MAX_AGE_MIN,
    # default 8: Apps Script stops any run at 6 minutes) is re-read up to
    # VALIDATE_T10_INPROGRESS_READS times (default 3), waiting
    # VALIDATE_T10_INPROGRESS_WAIT_S (default 30) before each. An OLDER
    # running stamp is a run that died without finishing (sync run
    # 39513589733: the cockpit run begun ~16:20 UTC still said running hours
    # later and the validator found "no header in first 16 rows"): no re-read,
    # and the FAIL says the cockpit is stuck. An unreadable stamp keeps the
    # bounded re-read. Statuses are unchanged: a missing board still FAILs.
    # VALIDATE_T10_INPROGRESS_READS=0 = v1.3.0 behaviour.
    rereads = _env_int("VALIDATE_T10_INPROGRESS_READS", 3, lo=0)
    wait_s = _env_int("VALIDATE_T10_INPROGRESS_WAIT_S", 30, lo=0)
    max_age = _env_int("VALIDATE_T10_INPROGRESS_MAX_AGE_MIN", 8, lo=0)
    attempt = 0
    stuck_note = ""
    while True:
        try:
            grid = await _read_literal(read_range, sid, rng, page)        # v1.3.5: transient faults waited out
        except Exception as e:
            return [CheckResult(page, "decision.read", "FAIL", detail=str(e))]
        if not isinstance(grid, list) or not grid:
            return [CheckResult(page, "decision.read", "FAIL",
                                detail="read_range returned no grid")]
        if (_find_decision_header(grid) >= 0 or attempt >= rereads
                or not _cockpit_render_in_progress(grid)):
            break
        age = _cockpit_status_age_min(_cockpit_status_line(grid))
        if age is not None and age > max_age:
            stuck_note = (f"cockpit still 'running' {age:.0f} min after its Last run stamp "
                          f"(> {max_age} min): that run ended without finishing; "
                          f"re-run refreshDecisionTop10")
            break
        attempt += 1
        logger.info("v1.3.1 %s: cockpit render in progress (%s); re-read %d/%d in %ds",
                    page, _cockpit_status_line(grid)[:80], attempt, rereads, wait_s)
        await asyncio.sleep(wait_s)
    results = check_top10_surface(page, grid)
    for r in results:
        if r.name == "decision.header_found" and r.status != "PASS":
            notes = []
            if attempt:
                notes.append(f"after {attempt} in-progress re-read(s)")
            if stuck_note:
                notes.append(stuck_note)
            if notes:
                r.detail = "; ".join(([r.detail] if r.detail else []) + notes)
    return results


_DEFAULT_PAGES = [
    "Market_Leaders",
    "Global_Markets",
    "Commodities_FX",
    "Mutual_Funds",
    "My_Portfolio",
    # v1.1.0: Top_10_Investments REMOVED from the default page scope. It is a
    # DECISION COCKPIT (16_Decision_Top10.gs), not the registry's 118-col dump:
    # its data-grid headers sit ~row 40, below _detect_header_row's 14-row scan,
    # so read_range can't find them and the validator silently audits the
    # engine's placeholder build instead of the cockpit (full rationale in the
    # CHANGELOG at top of file). The cockpit carries its own audit (NEAR MISS /
    # DATA GAPS / CANDIDATES) and has no hand-entered columns to protect.
    # check_top10() and the orchestrator's Top-10 branch are intentionally kept,
    # so an explicit `--pages Top_10_Investments` still runs the Top-10 checks.
    # v1.3.0 (W1A-1): Top_10 RETURNS to default scope through the
    # DECISION-SURFACE path above (never the registry contract — the v1.1.0
    # rationale stands). VALIDATE_DECISION_SURFACE=0 removes it again.
    "Top_10_Investments",
]


async def validate(
    *, pages: List[str], sid: str, max_rows: int
) -> Tuple[List[CheckResult], Dict[str, Any]]:
    reg = _load_registry()
    if reg is None:
        return [], {"fatal": "schema_registry not importable (tried core.sheets.schema_registry and fallbacks)"}

    read_range = _resolve_read_range()
    rows_reader = await _resolve_get_sheet_rows()
    if read_range is None and rows_reader is None:
        return [], {"fatal": "no sheet reader available (neither google_sheets_service.read_range nor get_sheet_rows)"}

    meta = {
        "registry_version": reg.version,
        "engine_version": _engine_version(),
        "reader": "read_range" if read_range is not None else "get_sheet_rows",
        "generated_riyadh": _riyadh_now_str(),
    }

    results: List[CheckResult] = []
    for raw_page in pages:
        page = reg.normalize(raw_page) or raw_page
        # v1.3.0: decision cockpit pages take their own surface path and
        # never touch the 118-col registry contract.
        if _is_decision_page(raw_page) or _is_decision_page(page):
            if _decision_surface_enabled():
                results.extend(
                    await _run_decision_surface(raw_page, sid, read_range))
            continue
        try:
            expected_headers = reg.headers(page)
            expected_keys = reg.keys(page)
        except Exception as e:
            results.append(CheckResult(page, "contract.header_match", "FAIL",
                                       detail=f"registry has no spec for page: {e}"))
            continue

        k2h = dict(zip(expected_keys, expected_headers))
        pdata = await _read_page(page, sid, reg, read_range, rows_reader, max_rows)

        if pdata.error and not pdata.rows:
            results.append(CheckResult(page, "read", "FAIL", detail=pdata.error))
            continue

        # A bounded partial audit cannot certify the unchecked tail. Logical
        # engine rows cannot establish the extent of the literal source sheet.
        # The failed scope remains separate from checks on observed rows.
        incomplete = pdata.sampled or pdata.source != "read_range"
        results.append(CheckResult(
            page, "scope.coverage",
            "FAIL" if incomplete else "PASS",
            count=len(pdata.rows),
            detail=(f"SAMPLE_ONLY: first {len(pdata.rows)} rows validated; "
                    "unchecked tail UNKNOWN — NOT a full-page certificate; "
                    "increase the verified row bound and rerun")
            if pdata.sampled else
            (f"UNKNOWN literal-sheet extent: {len(pdata.rows)} logical engine "
             "rows checked; restore the literal sheet reader and rerun")
            if pdata.source != "read_range" else
            f"FULL ({len(pdata.rows)} rows)"))

        # CONTRACT
        if pdata.source == "read_range":
            results.append(check_contract(page, expected_headers, pdata.header_cells))
            actual_set = {_safe_str(h) for h in pdata.header_cells if _safe_str(h)}
            if page == INSIGHTS_PAGE:
                headers = insights_trim_headers(pdata.header_cells)
                keys = insights_keys(headers)
                if keys is not None:
                    # Legacy Symbol and timestamp aliases must resolve against
                    # the real written report, rather than the current registry.
                    k2h = dict(zip(keys, headers))
        else:
            results.append(check_contract_logical(page, expected_keys, pdata.rows))
            actual_set = set()  # empty => _has_column relies on registry mapping

        logger.info("Page=%s | source=%s | rows=%d", page, pdata.source, len(pdata.rows))

        # GATE + SANITY
        results.extend(check_gate(page, k2h, actual_set, pdata.rows))
        results.extend(check_sanity(page, k2h, actual_set, pdata.rows))

        # TOP-10 (only on the Top10 page)
        if reg.normalize("Top_10_Investments") in (page, reg.normalize(page)):
            results.extend(check_top10(page, k2h, actual_set, pdata.rows))

    return results, meta


# ---------------------------------------------------------------------------
# Optional: write a Dashboard_Audit tab (best-effort, gspread)
# ---------------------------------------------------------------------------
def _write_audit_tab(sid: str, tab: str, results: List[CheckResult], meta: Dict[str, Any]) -> bool:
    try:
        import gspread  # type: ignore
        from google.oauth2 import service_account  # type: ignore
    except Exception:
        logger.warning("Dashboard_Audit write skipped: gspread/google-auth not installed")
        return False

    raw = (os.getenv("GOOGLE_SHEETS_CREDENTIALS") or os.getenv("GOOGLE_CREDENTIALS") or "").strip()
    gc = None
    try:
        if raw:
            s = raw
            if not s.startswith("{"):
                try:
                    dec = base64.b64decode(s).decode("utf-8", errors="replace").strip()
                    if dec.startswith("{"):
                        s = dec
                except Exception:
                    pass
            info = json.loads(s)
            creds = service_account.Credentials.from_service_account_info(
                info, scopes=["https://www.googleapis.com/auth/spreadsheets"]
            )
            gc = gspread.authorize(creds)
        else:
            gc = gspread.service_account()
    except Exception as e:
        logger.warning("Dashboard_Audit write skipped: credential load failed: %s", e)
        return False

    try:
        sh = gc.open_by_key(sid)
        try:
            ws = sh.worksheet(tab)
        except Exception:
            ws = sh.add_worksheet(title=tab, rows=400, cols=8)
        block: List[List[Any]] = [
            ["Dashboard Validation", f"Generated: {meta.get('generated_riyadh','')}", "", "", ""],
            [f"registry={meta.get('registry_version','')}", f"engine={meta.get('engine_version','')}",
             f"reader={meta.get('reader','')}", "", ""],
            ["Page", "Check", "Status", "Count", "Examples"],
        ]
        for r in results:
            block.append([r.page, r.name, r.status, r.count, ", ".join(r.examples[:6])])
        # pad to a stable height is unnecessary; clear then write
        try:
            ws.batch_clear(["A1:E10000"])
        except Exception:
            pass
        ws.update("A1", block)
        logger.info("Wrote %d check rows to '%s'", len(results), tab)
        return True
    except Exception as e:
        logger.warning("Dashboard_Audit write failed: %s", e)
        return False


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def _exit_code(results: List[CheckResult]) -> int:
    has_fail = any(r.status == "FAIL" for r in results)
    has_warn = any(r.status == "WARN" for r in results)
    if has_fail:
        return 2
    if has_warn:
        return 1
    return 0


def _print_report(results: List[CheckResult], meta: Dict[str, Any]) -> None:
    _out("=" * 72)
    _out("DASHBOARD VALIDATION  |  registry=%s  engine=%s  reader=%s" % (
        meta.get("registry_version", "?"), meta.get("engine_version", "?"), meta.get("reader", "?")))
    _out("=" * 72)
    by_page: Dict[str, List[CheckResult]] = {}
    for r in results:
        by_page.setdefault(r.page, []).append(r)
    for page, checks in by_page.items():
        _out(f"\n[{page}]")
        for c in checks:
            line = f"  {c.status:<4} | {c.name}"
            if c.count:
                line += f"  (n={c.count})"
            if c.detail:
                line += f"  — {c.detail}"
            _out(line)
            if c.examples and c.status in {"FAIL", "WARN"}:
                if c.examples_private():
                    _out("         e.g. " + PRIVATE_EXAMPLE_NOTE % len(c.examples))
                else:
                    _out(f"         e.g. {', '.join(c.examples[:8])}")
    fails = [r for r in results if r.status == "FAIL"]
    warns = [r for r in results if r.status == "WARN"]
    _out("\n" + "-" * 72)
    _out(f"RESULT: {len(fails)} FAIL, {len(warns)} WARN, "
         f"{sum(1 for r in results if r.status == 'PASS')} PASS, "
         f"{sum(1 for r in results if r.status == 'SKIP')} SKIP")


def create_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=f"TFB Dashboard Validator v{SCRIPT_VERSION}")
    p.add_argument("--sheet-id", default=os.getenv("VALIDATE_SHEET_ID") or None,
                   help="Spreadsheet ID (also VALIDATE_SHEET_ID / DEFAULT_SPREADSHEET_ID env).")
    p.add_argument("--pages", nargs="+", default=_env_csv("VALIDATE_PAGES", _DEFAULT_PAGES),
                   help="Pages to validate (also VALIDATE_PAGES env as CSV).")
    p.add_argument("--max-rows", type=int, default=_env_int("VALIDATE_MAX_ROWS", 20000, lo=1),
                   help="Max data rows per page (also VALIDATE_MAX_ROWS env).")
    p.add_argument("--full", action="store_true",
                   default=_env_bool("VALIDATE_FULL", False),
                   help="Lift --max-rows to VALIDATE_FULL_MAX (default 20000) "
                        "for a certified full-page run (also VALIDATE_FULL).")
    p.add_argument("--json-out", default=os.getenv("VALIDATE_JSON_OUT") or "",
                   help="Write JSON report to this path (also VALIDATE_JSON_OUT env).")
    p.add_argument("--write-sheet", type=int, default=(1 if _env_bool("VALIDATE_WRITE_SHEET", False) else 0),
                   help="1 = also write the Dashboard_Audit tab (also VALIDATE_WRITE_SHEET env).")
    p.add_argument("--audit-tab", default=os.getenv("VALIDATE_AUDIT_TAB", "Dashboard_Audit"),
                   help="Audit tab name (also VALIDATE_AUDIT_TAB env).")
    return p


def _resolve_sid(args: argparse.Namespace) -> str:
    for v in (args.sheet_id, os.getenv("VALIDATE_SHEET_ID"), os.getenv("DEFAULT_SPREADSHEET_ID"),
              os.getenv("SPREADSHEET_ID")):
        s = _safe_str(v)
        if s:
            return s
    return ""


async def async_main() -> int:
    args = create_parser().parse_args()
    sid = _resolve_sid(args)
    if not sid:
        logger.error("No spreadsheet ID. Use --sheet-id or set VALIDATE_SHEET_ID / DEFAULT_SPREADSHEET_ID.")
        return 3

    max_rows = int(args.max_rows)
    if getattr(args, "full", False):
        max_rows = max(max_rows, _env_int("VALIDATE_FULL_MAX", 20000, lo=1))
        logger.info("v1.3.0 --full: max_rows lifted to %d", max_rows)

    results, meta = await validate(pages=list(args.pages or _DEFAULT_PAGES), sid=sid, max_rows=max_rows)

    if meta.get("fatal"):
        logger.error("Cannot validate: %s", meta["fatal"])
        return 3

    _print_report(results, meta)

    if args.json_out:
        try:
            payload = {"meta": meta, "results": [r.to_dict() for r in results]}
            from pathlib import Path
            Path(args.json_out).parent.mkdir(parents=True, exist_ok=True)
            Path(args.json_out).write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
            logger.info("JSON report written to %s", args.json_out)
        except Exception as e:
            logger.warning("Failed to write JSON report: %s", e)

    if int(args.write_sheet) == 1:
        _write_audit_tab(sid, args.audit_tab, results, meta)

    code = _exit_code(results)
    logger.info("Validation complete | exit=%d", code)
    return code


def main() -> int:
    try:
        return asyncio.run(async_main())
    except KeyboardInterrupt:
        return 130
    except Exception as e:
        logger.exception("Fatal error: %s", e)
        return 3


__all__ = [
    "SCRIPT_VERSION",
    "SERVICE_VERSION",
    "CheckResult",
    "check_contract",
    "check_contract_logical",
    "check_gate",
    "check_sanity",
    "check_top10",
    "check_top10_surface",
    "validate",
    "create_parser",
    "main",
]


if __name__ == "__main__":
    raise SystemExit(main())
