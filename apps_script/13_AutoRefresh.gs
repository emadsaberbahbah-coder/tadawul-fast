/**
 * 13_AutoRefresh.gs / 09_AutoRefresh.gs
 * Tadawul Tracker — Time-Based Auto-Refresh Trigger
 * Version: 1.11.0
 *
 * v1.11.0 (2026-09-01) — ONE WRITER PER MARKET PAGE + HEARTBEAT LOGGING
 *
 * FORENSIC WHY (2026-08-31 acceptance run, measured): the four market pages
 * carry two writers. The backend sync (run_dashboard_sync v6.54.0) writes the
 * whole page in one pass; this trigger then resumes a batch-walk checkpoint
 * on Global_Markets every five minutes for days (nextIndex 1300 of 6609 on
 * 08-30/31) and re-writes rows in the GAS display format. Result: 38% of GM,
 * 54% of MF, 87% of CFX and 100% of ML cells carried "▲ x%" strings where the
 * backend wrote numerics, the backend's readback guard flagged 429-503 rows
 * as divergent every run, the decision feed went NOT_ACTIONABLE, and the
 * trigger's own "Resuming…/advanced…" lines added ~700 rows/day to _Run_Log
 * (a third of the 10M-cell exhaustion on 08-22 and again on 08-30).
 *
 *   1. SINGLE-WRITER GUARD: pages listed in Script Property
 *      TFB_BACKEND_OWNED_PAGES (default the four market pages) are never
 *      resumed or auto-started by this trigger. A pending checkpoint on such
 *      a page is cleared once (via _clearStuckCheckpoint_) and logged ONCE per
 *      page per day. Manual refreshes from the menu are untouched (05_Refresh).
 *      Kill-switch: TFB_SINGLE_WRITER_GUARD = '0' restores v1.10.x.
 *   2. HEARTBEAT LOGGING: "Resuming batch refresh…" and "Batch refresh
 *      advanced…" are logged at most once per TFB_AUTO_LOG_HEARTBEAT_MIN
 *      minutes per page (default 60; 0 = every fire, v1.10.x). Completion,
 *      errors, yields and lock-busy skips are always logged.
 *   Nothing else moves: trigger interval, checkpoints, priority, counters.
 *
 * Recommended Apps Script tab name: 13_AutoRefresh.gs
 * Existing name 09_AutoRefresh.gs is still functional, but 13_AutoRefresh.gs
 * avoids confusion with 09_Mutual_Funds.gs.
 *
 * Current alignment — June 2026 / 115-118 contract
 * - 00_Config.gs        v1.12.6  isDecisionOwnedPage_ authority
 * - 01_Menu.gs          v2.16.0  ledger surface + decision-owned REDIRECT
 * - 03_Schema.gs        v2.7.0   schema contract status for 115/118 + investability gate
 * - 04_Format.gs        v2.16.0  decision-wire + proposal palette
 * - 02_Core.gs          v2.11.0  manual-priority coordinator + shared locks
 * - 05_Refresh.gs       v1.17.0  checkpointed batch refresh (v1.18.0 yield alignment next)
 * - 07_Global_Markets.gs v1.7.1  Global_Markets as full 115-column investment page
 * - 11_SpecialPages.gs  v1.8.3   strict 118-column Top_10_Investments shortlist
 * - 12_Diagnostics.gs   v1.7.0   full sweep aligned with 115/118
 * - 16_Decision_Top10.gs v1.2.5  cockpit owner of Top_10_Investments
 * - 21_Portfolio_Ledger.gs v1.0.0 investment ledger (scheduled member)
 * - 99_Data_Audit.gs    v1.3.0   investment-gate audit rules
 * - 99_Diag.gs          v2.3.0   completeness classification includes Block Reason / Warnings
 *
 * Purpose
 * -------
 * Runs/resumes long batch refreshes using a 5-minute Apps Script trigger.
 * It resumes saved checkpoints from 05_Refresh.gs and can optionally start
 * scheduled fresh refreshes. After a page completes, it can run a post-refresh
 * completeness audit using 99_Diag.gs.
 *
 * v1.10.0 changes vs v1.9.1 — MANUAL REFRESH PRIORITY (2026-07-30)
 * --------------------------------------------------------------------------
 * OPERATOR PROBLEM: a five-minute automatic resume or scheduled cockpit run
 * could occupy the shared document lock while the operator clicked a manual
 * refresh. The manual path then timed out, while the automatic trigger kept
 * retrying. The expected control is the opposite: manual intent takes priority,
 * automation yields safely, the manual run executes alone, and the existing
 * schedule continues afterward.
 *
 * FIX — aligned with 02_Core.gs v2.11.0:
 *   1. Every trigger fire checks tfbAutomaticYieldPoint_ before selecting work
 *      and again immediately before entering a page refresh. A live manual
 *      request returns a clean skipped-manual-priority result; it never counts
 *      as a failure or lock-busy incident.
 *   2. Scheduled Top-10, Portfolio Decision and Portfolio Ledger refreshers are
 *      now executed through withAutomaticRefreshPriorityLock_. They previously
 *      ran without the common DocumentLock and could overlap manual writers.
 *   3. A check-after-lock inside the Core wrapper closes the precheck/lock race.
 *   4. A future 05_Refresh cooperative yield result is recognized as normal
 *      progress. Its saved checkpoint remains intact and the next trigger fire
 *      continues after the manual request clears.
 *   5. Auto-start last-run timestamps are restored when a run yields specifically
 *      for manual priority, so the scheduled page is still due on the next fire
 *      instead of being delayed for the full configured interval.
 *   6. Auto-Refresh Status displays the live manual-priority state and a lifetime
 *      manual-priority skip counter. The normal five-minute trigger is never
 *      deleted or duplicated by this feature.
 *
 * DEPLOYMENT ORDER: 02_Core v2.11.0 first, then this file, then 05_Refresh's
 * cooperative batch-yield revision, then 01_Menu's manual wrappers. This file
 * degrades safely when the new Core helpers are absent, but full priority
 * behavior requires the four aligned files. No scoring, recommendation, provider,
 * schema, sheet-write or trading logic changes.
 *
 * v1.9.1 changes vs v1.9.0 — VERSION-CONSTANT HEAL (2026-07-11 audit)
 * --------------------------------------------------------------------------
 * WHY: the v1.9.0 build wired the entire Portfolio_Ledger schedule path
 * (dispatch mapping, kickoff resolution, schedule acceptance, batch-guard
 * protection, THREE ledger self-test checks — all verified present) but
 * left SCRIPT_AUTOREFRESH_VERSION at '1.8.0' and the self-test's first
 * check + banner asserting/printing 1.8.0. The self-test therefore PASSES
 * while REPORTING the wrong version — a truthful-diagnostics defect, not a
 * functional one. FIX (three strings, nothing else): the constant, the
 * first check, and the Logger banner now say 1.9.1. ZERO functions added
 * or removed; every other line byte-identical to v1.9.0.
 * OPERATIONAL REMINDER (the reason the ledger has never auto-fired): the
 * v1.9.0 schedule step was never applied — run "Configure Auto-Refresh
 * Schedule" and enter
 *   My_Portfolio, Insights_Analysis, Portfolio_Ledger, Top_10_Investments,
 *   Portfolio_Decision
 * (interval 4). Until that one-time step, this file's ledger wiring is
 * installed but dormant.
 *
 * v1.9.0 changes vs v1.8.0 — PORTFOLIO_LEDGER JOINS THE COCKPIT SCHEDULE
 * --------------------------------------------------------------------------
 * WHY: 21_Portfolio_Ledger.gs v1.0.0 made _Portfolio_CostBasis the investment
 * ledger — its refreshPortfolioLedger() prices ACTIVE lots from My_Portfolio,
 * auto-syncs dividend events from Yahoo Chart into _Dividend_Log, finalizes
 * Inactive closes exactly once, and re-runs the ACTIVE-lots feeder into
 * My_Portfolio. Without a scheduled slot, dividends and lot valuations only
 * moved on manual clicks — the same staleness class as the 12-day
 * _Selection_Log silence that 16 v1.3.1 closed. The ledger is not a page in
 * getSupportedPages() and must never enter refreshPageInBatches_ (it is not
 * a sheet page at all), so the v1.8.0 cockpit-dispatch pattern is the exact
 * fit for scheduling it.
 *
 * FIX (surgical; everything else byte-identical to v1.8.0):
 *   1. _autoRefreshCockpitRefresherNameFor_ gains the third mapping:
 *      Portfolio_Ledger -> refreshPortfolioLedger. Because the decision-owned
 *      literal guard AND the schedule-config acceptance both DERIVE from this
 *      dispatch, that single mapping wires the whole path.
 *   2. _kickoffDecisionCockpitRefresh_ resolves the new refresher
 *      (typeof-guarded); the unavailable-module WARN names
 *      'Deploy 21_Portfolio_Ledger.gs v1.0.0 (refreshPortfolioLedger)'.
 *      refreshPortfolioLedger takes no withScriptLock_, so the v1.7.0
 *      no-lock-timeout guarantee holds for this branch too.
 *   3. menuConfigureAutoStartSchedule_ prompt lists Portfolio_Ledger and its
 *      example shows the recommended fire order.
 *   4. verifyAutoRefreshVersion_ updated for 1.9.0 + three ledger checks
 *      (dispatch mapping, batch-guard protection, module-loaded).
 *   ZERO functions added or removed — pure wiring inside existing bodies.
 *
 * OPERATIONAL: reconfigure the schedule ("Configure Auto-Refresh Schedule")
 * to
 *   My_Portfolio, Insights_Analysis, Portfolio_Ledger, Top_10_Investments,
 *   Portfolio_Decision
 * (interval 4). One page per 5-minute fire, in list order — the ledger runs
 * ~5 minutes AFTER My_Portfolio (fresh Current Price for lot valuation) and
 * BEFORE the two cockpits, so Portfolio_Decision reads a freshly fed book.
 * Deploy order: 21_Portfolio_Ledger.gs first, then this file, then
 * reconfigure the schedule (10_My_Portfolio v1.5.9 and 01_Menu v2.14.0
 * complete the suite).
 *
 * v1.8.0 changes vs v1.7.0 — PORTFOLIO_DECISION JOINS THE COCKPIT SCHEDULE
 * --------------------------------------------------------------------------
 * WHY: Portfolio_Decision is the second decision cockpit (owner:
 * 10_My_Portfolio.gs, refresher refreshPortfolioDecision(), menu item
 * "Refresh Portfolio Decision") and — like Top_10 — is deliberately skipped
 * by both the GitHub sync and the batch path. v1.7.0 automated ONLY the
 * Top_10 cockpit: _kickoffDecisionCockpitRefresh_ hard-called
 * refreshDecisionTop10, and "Configure Auto-Refresh Schedule" REJECTED
 * Portfolio_Decision because it is not in getSupportedPages(). So the
 * user's holdings cockpit (Add/Hold/Reduce/Sell per holding) could never
 * be scheduled and went stale between manual clicks.
 *
 * FIX (surgical; everything else byte-identical to v1.7.0):
 *   1. NEW _autoRefreshCockpitRefresherNameFor_(pageName) — per-cockpit
 *      dispatch table: Top_10_Investments -> refreshDecisionTop10;
 *      Portfolio_Decision -> refreshPortfolioDecision. Unknown pages -> ''.
 *   2. _kickoffDecisionCockpitRefresh_ resolves the refresher through (1)
 *      (typeof-guarded via this[name]); the unavailable-module WARN now
 *      names the correct file to deploy per page.
 *   3. _autoRefreshIsDecisionOwnedPage_ ORs the 00_Config authority with
 *      the KNOWN-cockpit literals ('Top_10_Investments',
 *      'Portfolio_Decision'), so an older isDecisionOwnedPage_ that does
 *      not know Portfolio_Decision can never route the cockpit into the
 *      guard-skipped batch path.
 *   4. menuConfigureAutoStartSchedule_ accepts pages that are EITHER in
 *      getSupportedPages() OR known cockpits, and its prompt lists the
 *      cockpit pages explicitly.
 *   5. verifyAutoRefreshVersion_ updated for 1.8.0 + the new dispatch.
 *
 * OPERATIONAL: reconfigure the schedule to
 *   My_Portfolio, Insights_Analysis, Top_10_Investments, Portfolio_Decision
 * (interval 4). One page per 5-minute fire, in list order — so
 * Portfolio_Decision refreshes LAST, ~15 minutes after My_Portfolio, which
 * is the correct dependency order (the cockpit reads holdings + engine
 * output that the earlier pages just refreshed).
 *
 * v1.7.0 changes vs v1.6.0 — DECISION-COCKPIT AUTO-START REDIRECT
 * ----------------------------------------------------------------
 * ROOT CAUSE: the v1.2.0 scheduled auto-start kicks off every due page via
 * refreshPageInBatches_ — but Top_10_Investments is DECISION-OWNED
 * (00_Config v1.12.6 isDecisionOwnedPage_), and 05_Refresh v1.12.0's MASTER
 * GUARD in refreshPageCore_ (which the batch path routes Top_10 into)
 * correctly SKIPS it with action='skipped_decision_owned'. Net effect: with
 * Top_10_Investments in TFB_AUTOSTART_PAGES, every scheduled cycle marked its
 * last-run timestamp and then silently did NOTHING — the cockpit could never
 * be refreshed automatically, only through the Decision menu.
 *
 * FIX (surgical; everything else byte-identical to v1.6.0):
 *   1. NEW _autoRefreshIsDecisionOwnedPage_(pageName) — consults 00_Config
 *      isDecisionOwnedPage_ when available (typeof-guarded, same convention
 *      as 05_Refresh's _refreshIsDecisionOwnedPage_); falls back to the
 *      literal 'Top_10_Investments' when that Config is not yet installed.
 *   2. NEW _kickoffDecisionCockpitRefresh_(pageName, startedAt) — runs the
 *      cockpit's OWN refresher, refreshDecisionTop10() from
 *      16_Decision_Top10.gs (typeof-guarded; logs WARN and returns
 *      action='auto-start-cockpit-unavailable' when that file is absent).
 *      Success/failure logging, the consecutive-fail counter, and the
 *      5-strike give-up mirror the legacy _kickoffAutoStart_ semantics.
 *      NO lock-timeout branch: refreshDecisionTop10 does not take
 *      withScriptLock_, so the LockService timeout class cannot arise here.
 *   3. _kickoffAutoStart_ redirects decision-owned pages to (2) immediately
 *      after stamping the last-run timestamp (stamp-first preserved so a
 *      throwing cockpit refresh cannot tight-loop).
 *   4. verifyAutoRefreshVersion_ checks updated for 1.7.0 + the new helpers.
 *
 * WHY THIS MATTERS OPERATIONALLY: with this file deployed, setting
 *   TFB_AUTOSTART_ENABLED=1, TFB_AUTOSTART_INTERVAL_HOURS=4,
 *   TFB_AUTOSTART_PAGES=My_Portfolio, Insights_Analysis, Top_10_Investments
 * (via the "Configure Auto-Refresh Schedule" menu) gives a full DECISION-PAGE
 * refresh every 4 hours through each page's CORRECT path: My_Portfolio via
 * the advisor endpoint + client-side economics fill (the public
 * refreshPageInBatches_ wrapper fires _refreshRunMyPortfolioEconomics_),
 * Insights via its single-shot positional path, and the Top_10 cockpit via
 * refreshDecisionTop10. The four instrument pages + Data_Dictionary remain
 * owned by the scheduled GitHub sync (daily_sync.yml, 0 *\/4 * * *) — keep
 * them OUT of TFB_AUTOSTART_PAGES to avoid doubling Yahoo request volume and
 * hours-long GAS batch walks of the ~3,000-row Global_Markets sheet.
 *
 * v1.6.0 changes vs v1.5.0
 * -------------------------
 * 1. Updates version/alignment from the old 106/109/46-column contract to the
 *    current 115/118 contract.
 * 2. Adds 99_Diag v2.3.0 detection through _investabilityGateFieldHeaders_.
 * 3. Broadens the local fallback expected-blank set to include Block Reason
 *    and Warnings, matching 99_Diag v2.3.0 semantics.
 * 4. Updates audit status/dialog labels to describe v2.3.0 native classification.
 * 5. Fixes Fire Auto-Refresh Now so it can start a due auto-start page when
 *    no checkpoint exists, instead of always reporting no-work.
 * 6. Adds verifyAutoRefreshVersion_() and verifyAutoRefreshVersion() helpers.
 *
 * Notes
 * -----
 * - The 5-minute trigger interval and all Script Property keys are preserved.
 * - Lock-timeout graceful skip behavior from v1.4.1 is preserved.
 * - Function names used by 01_Menu.gs are preserved.
 */

'use strict';

var SCRIPT_AUTOREFRESH_VERSION = '1.10.1';
/* -----------------------------------------------------------------------------
 * v1.10.1 (2026-08-27) — CLASSIFIER ACCEPTS BACKEND-HOLD YIELDS
 * -----------------------------------------------------------------------------
 * FORENSIC WHY: coordinator v1.2.0 yields now carry
 * action='yield-backend-hold' / reason='backend_hold_active'.
 * _autoRefreshResultIsManualPriorityYield_ classified only manual-priority
 * shapes, so a page refresh paused by a backend hold would have been treated
 * as a failure (counter increment, checkpoint suspicion) instead of a healthy
 * deferral. TWO tokens appended to the accept list; nothing removed. Behavior
 * for all pre-existing shapes: byte-identical to v1.10.0.
 * -------------------------------------------------------------------------- */

/* =========================================================
 * Constants
 * ========================================================= */

// 5-minute trigger interval. Render free tier cold-start (~30s)
// plus refresh runtime cap (4 min) plus margin = ~4.5 min. The
// 5-min interval guarantees the previous fire has finished before
// the next one starts, and Apps Script's 6-min ceiling is never hit.
var TFB_TRIGGER_INTERVAL_MIN_ = 5;

// Function name the trigger calls. Must match the exported function
// below. ScriptApp.newTrigger requires the function name as a string,
// so renaming the function requires renaming this constant too.
var TFB_TRIGGER_HANDLER_NAME_ = 'tfbAutoRefreshTrigger_';

// Sentinel ScriptProperty used to remember whether the user has
// explicitly disabled auto-resume on open.
var TFB_AUTORESUME_DISABLED_PROP_ = 'TFB_AUTORESUME_ON_OPEN_DISABLED';

// v1.1.0: stuck-checkpoint detection threshold. After N consecutive
// failed fires for the same page, the trigger gives up and clears
// the checkpoint with a CRITICAL log.
//
// v1.4.1: lock-timeout exceptions are NO LONGER counted toward this
// threshold. They route through the graceful-skip path instead. See
// _isLockTimeoutError_ and the v1.4.1 catch-block extension.
var TFB_MAX_CONSECUTIVE_FAILURES_ = 5;

// v1.1.0: Script Property prefixes for fail-counter and fire-counter.
var TFB_FAIL_COUNTER_PREFIX_ = 'TFB_AUTO_FAIL_COUNT::';
var TFB_FIRE_COUNTER_PROP_ = 'TFB_AUTO_FIRE_TOTAL';
var TFB_LAST_FIRE_PROP_ = 'TFB_AUTO_LAST_FIRE_AT';

// v1.4.1: lifetime counter for trigger fires that were skipped because
// another execution held withScriptLock_. Surfaced in the Auto-Refresh
// Status menu as a diagnostic. Persisted via Script Property.
var TFB_LOCK_BUSY_COUNTER_PROP_ = 'TFB_AUTO_LOCK_BUSY_TOTAL';

// v1.10.0: lifetime count of automatic fires/cockpit starts that yielded
// specifically because an operator-owned manual refresh had priority.
var TFB_MANUAL_PRIORITY_SKIP_COUNTER_PROP_ = 'TFB_AUTO_MANUAL_PRIORITY_SKIP_TOTAL';

// v1.2.0: scheduled auto-start configuration. All Script Properties.
// Default OFF — when none are set, trigger behaves identically to v1.1.0.
var TFB_AUTOSTART_ENABLED_PROP_ = 'TFB_AUTOSTART_ENABLED';
var TFB_AUTOSTART_INTERVAL_HOURS_PROP_ = 'TFB_AUTOSTART_INTERVAL_HOURS';
var TFB_AUTOSTART_PAGES_PROP_ = 'TFB_AUTOSTART_PAGES';

// v1.11.0: SINGLE-WRITER GUARD + HEARTBEAT LOGGING (see header).
var TFB_BACKEND_OWNED_PAGES_PROP_ = 'TFB_BACKEND_OWNED_PAGES';
var TFB_BACKEND_OWNED_PAGES_DEFAULT_ =
  'Market_Leaders,Global_Markets,Commodities_FX,Mutual_Funds';
var TFB_SINGLE_WRITER_GUARD_PROP_ = 'TFB_SINGLE_WRITER_GUARD';       // '0' disables
var TFB_AUTO_LOG_HEARTBEAT_MIN_PROP_ = 'TFB_AUTO_LOG_HEARTBEAT_MIN'; // default 60
var TFB_AUTO_LOG_LAST_PREFIX_ = 'TFB_AUTO_LOG_LAST_';
var TFB_SINGLE_WRITER_LOGGED_PREFIX_ = 'TFB_SW_LOGGED_';

/**
 * v1.11.0: is the single-writer guard armed? Default ON.
 */
function _singleWriterGuardEnabled_() {
  try {
    var raw = PropertiesService.getScriptProperties()
      .getProperty(TFB_SINGLE_WRITER_GUARD_PROP_);
    if (raw === null || raw === undefined || String(raw).trim() === '') return true;
    var v = String(raw).trim().toLowerCase();
    return !(v === '0' || v === 'false' || v === 'off' || v === 'no');
  } catch (e) {
    return true;
  }
}

/**
 * v1.11.0: pages the backend sync owns (never resumed/started by automation).
 */
function _backendOwnedPages_() {
  var raw = '';
  try {
    raw = PropertiesService.getScriptProperties()
      .getProperty(TFB_BACKEND_OWNED_PAGES_PROP_) || '';
  } catch (e) {
    raw = '';
  }
  if (!String(raw).trim()) raw = TFB_BACKEND_OWNED_PAGES_DEFAULT_;
  var out = [];
  var parts = String(raw).split(/[,;]/);
  for (var i = 0; i < parts.length; i++) {
    var p = String(parts[i]).trim();
    if (p && out.indexOf(p) < 0) out.push(p);
  }
  return out;
}

/**
 * v1.11.0: drop backend-owned pages from a pending list; clear their
 * checkpoints (best effort) and log once per page per day.
 */
function _filterBackendOwnedPending_(pendingPages, context) {
  if (!_singleWriterGuardEnabled_()) return pendingPages;
  var owned = _backendOwnedPages_();
  var kept = [];
  var today = Utilities.formatDate(new Date(), 'Asia/Riyadh', 'yyyy-MM-dd');
  for (var i = 0; i < pendingPages.length; i++) {
    var page = pendingPages[i];
    if (owned.indexOf(page) < 0) {
      kept.push(page);
      continue;
    }
    _clearCheckpointQuiet_(page);   // never the 5-strike "GIVING UP" path
    var props = null;
    var stamp = '';
    try {
      props = PropertiesService.getScriptProperties();
      stamp = props.getProperty(TFB_SINGLE_WRITER_LOGGED_PREFIX_ + page) || '';
    } catch (e2) {
      props = null;
    }
    if (stamp !== today) {
      try {
        logRun_('INFO', 'tfbAutoRefreshTrigger', page,
          'Automatic refresh skipped: ' + page +
          ' is written by the backend sync (one writer per page, v1.11.0). ' +
          'Pending checkpoint cleared.',
          { status: 'OK', reason: 'single_writer_guard', context: context || '' });
      } catch (e3) {
        // logging must never break the trigger
      }
      if (props) {
        try {
          props.setProperty(TFB_SINGLE_WRITER_LOGGED_PREFIX_ + page, today);
        } catch (e4) {
          // ignore
        }
      }
    }
  }
  return kept;
}

/**
 * v1.11.0: clear a page's batch checkpoint WITHOUT the 5-strike helper's
 * CRITICAL "GIVING UP" log line (that helper is for genuine failures).
 */
function _clearCheckpointQuiet_(pageName) {
  if (typeof clearBatchCheckpoint_ === 'function') {
    try {
      clearBatchCheckpoint_(pageName);
      return true;
    } catch (e) {
      // fall through to the direct property delete
    }
  }
  if (typeof REFRESH_CHECKPOINT_PREFIX_ !== 'undefined') {
    try {
      PropertiesService.getScriptProperties()
        .deleteProperty(REFRESH_CHECKPOINT_PREFIX_ + pageName);
      return true;
    } catch (e2) {
      // give up silently — the skip still protects the page this fire
    }
  }
  return false;
}

/**
 * v1.11.0: heartbeat throttle for per-fire progress lines.
 * Returns true when the line should be written (force, or the last
 * throttled line for this page is older than TFB_AUTO_LOG_HEARTBEAT_MIN).
 */
function _autoLogAllowed_(pageName, force) {
  if (force) return true;
  var minutes = 60;
  var props = null;
  try {
    props = PropertiesService.getScriptProperties();
    var raw = props.getProperty(TFB_AUTO_LOG_HEARTBEAT_MIN_PROP_);
    if (raw !== null && raw !== undefined && String(raw).trim() !== '') {
      var parsed = parseFloat(raw);
      if (!isNaN(parsed) && parsed >= 0) minutes = parsed;
    }
  } catch (e) {
    props = null;
  }
  if (minutes <= 0) return true;
  var key = TFB_AUTO_LOG_LAST_PREFIX_ + pageName;
  var now = new Date().getTime();
  try {
    var last = props ? parseFloat(props.getProperty(key) || '0') : 0;
    if (last && (now - last) < minutes * 60 * 1000) return false;
    if (props) props.setProperty(key, String(now));
  } catch (e2) {
    return true;
  }
  return true;
}
var TFB_AUTOSTART_LAST_RUN_PROP_PREFIX_ = 'TFB_AUTOSTART_LAST_RUN::';
var TFB_AUTOSTART_DEFAULT_INTERVAL_HOURS_ = 24;

// v1.2.0: post-refresh completeness audit configuration. Default OFF.
// When ON, the trigger calls verifyAllColumnsComplete (from 99_Diag.gs)
// after a page completes its full refresh, and logs WARN if any
// non-manual non-preserve column is blank.
//
// v1.3.0: Candlestick fields are filtered from the problem-cols
// analysis at the AutoRefresh layer (local helper).
//
// v1.4.0: Filter logic relocated to 99_Diag v2.1.0 (centralised
// classification). _runPostRefreshAudit_ prefers the v2.1.0 native
// classification when present, with the v1.3.0 local filter retained
// as fallback for v2.0.0 deployments. See _runPostRefreshAudit_
// docstring for the detection mechanism.
var TFB_AUDIT_AFTER_REFRESH_PROP_ = 'TFB_AUDIT_AFTER_REFRESH';

/* =========================================================
 * Trigger handler — called by Apps Script every 5 minutes
 * ========================================================= */

/**
 * Time-based trigger entry point. Called every 5 minutes by Apps
 * Script when the trigger is installed.
 *
 * v1.4.1: catch block extended with _isLockTimeoutError_ detection.
 * When the exception matches the LockService timeout pattern, the
 * fire is treated as a graceful skip rather than a refresh failure:
 *   - lock-busy counter increments (observability)
 *   - INFO log emitted (not WARN)
 *   - fail counter is NOT incremented
 *   - 5-strike _clearStuckCheckpoint_ is NOT triggered
 *   - return shape is { ok: true, action: 'skipped-lock-busy', ... }
 *
 * v1.4.0 mechanics OTHERWISE unchanged. The audit-after-refresh
 * branch calls _runPostRefreshAudit_, which internally chooses the
 * v2.1.0 native vs v1.3.0 local-fallback classification source.
 *
 * Underscore suffix: this is an internal handler, not user-facing.
 * It still has to be a top-level function so ScriptApp can find it
 * by name when the trigger fires.
 */
function tfbAutoRefreshTrigger_() {
  var startedAt = new Date().getTime();

  // v1.1.0: increment global fire counter (lightweight, runs every fire)
  _incrementFireCounter_();

  // v1.10.0: manual intent wins before this fire selects or starts work.
  // This is a normal deferral, not a failure and not a lock-busy event.
  var manualPriorityAtEntry = _autoRefreshManualPriorityProbe_(
    'tfbAutoRefreshTrigger_:preflight'
  );
  if (manualPriorityAtEntry.yield) {
    return _autoRefreshManualPrioritySkip_(
      'tfbAutoRefreshTrigger_:preflight',
      '',
      startedAt,
      manualPriorityAtEntry
    );
  }

  try {
    var pendingPages = listPagesWithActiveCheckpoints_();
    // v1.11.0: backend-owned pages never resume here (one writer per page).
    pendingPages = _filterBackendOwnedPending_(pendingPages, 'resume');

    if (pendingPages.length === 0) {
      // v1.2.0: if auto-start is enabled and a page is due for a
      // scheduled fresh refresh, kick it off. Otherwise fall through
      // to v1.1.0 silent-idle behavior.
      if (_isAutoStartEnabled_()) {
        var autoStartTarget = _findAutoStartTarget_();
        if (autoStartTarget) {
          return _kickoffAutoStart_(autoStartTarget, startedAt);
        }
      }

      // v1.1.0: silent on idle — was an INFO log every 5 min in v1.0.0,
      // which produced ~2000 noise rows per week. Fire counter still
      // increments so operators can see the trigger is alive via
      // "Show Auto-Refresh Status".
      return { ok: true, action: 'idle', pendingPages: 0 };
    }

    // v1.1.0: deterministic priority by PAGE_ORDER position.
    var targetPage = pendingPages[0];

    if (_autoLogAllowed_(targetPage, false)) {   // v1.11.0 heartbeat
      logRun_('INFO', 'tfbAutoRefreshTrigger', targetPage,
        'Resuming batch refresh from checkpoint.',
        {
          status: 'OK',
          pendingPages: pendingPages.length,
          allPending: pendingPages.join(', '),
          fireCount: _getFireCounter_()
        });
    }

    // refreshPageInBatches_ wraps refreshPageInBatchesCore_ in
    // withScriptLock_, so this call is safe even if a manual refresh
    // is mid-flight on another page. v1.4.1: when withScriptLock_
    // throws "Lock timeout" because the lock is held by another
    // execution, that exception is detected below and routed through
    // the graceful-skip path (not the fail-counter path).
    var result;
    var threwError = null;

    // v1.10.0: close most of the preflight-to-refresh race. The matching
    // 05_Refresh revision performs the final check after lock acquisition and
    // at saved checkpoint boundaries.
    var manualPriorityBeforeBatch = _autoRefreshManualPriorityProbe_(
      'tfbAutoRefreshTrigger_:before-batch:' + targetPage
    );
    if (manualPriorityBeforeBatch.yield) {
      return _autoRefreshManualPrioritySkip_(
        'tfbAutoRefreshTrigger_:before-batch',
        targetPage,
        startedAt,
        manualPriorityBeforeBatch
      );
    }

    try {
      result = refreshPageInBatches_(targetPage, {});
    } catch (refreshErr) {
      threwError = (refreshErr && refreshErr.message)
        ? refreshErr.message
        : String(refreshErr);
      result = null;
    }

    var durationMs = new Date().getTime() - startedAt;

    if (threwError !== null) {
      // ──────────────────────────────────────────────────────────
      // v1.4.1 NEW: detect transient lock contention.
      //
      // A "Lock timeout" exception means another execution holds
      // withScriptLock_. This is NOT a refresh failure — it's a
      // concurrency state that resolves itself on the next fire.
      //
      // Route through graceful-skip:
      //   - DO NOT increment fail counter (would eventually fire
      //     the destructive 5-strike _clearStuckCheckpoint_)
      //   - DO NOT log WARN (logs INFO to keep _Run_Log clean)
      //   - DO increment lock-busy counter for observability
      //   - Return action='skipped-lock-busy' so menu callers can
      //     distinguish the two states
      // ──────────────────────────────────────────────────────────
      if (_isLockTimeoutError_(threwError)) {
        _incrementLockBusyCounter_();

        try {
          logRun_('INFO', 'tfbAutoRefreshTrigger', targetPage,
            'Trigger skipped: another execution holds the script ' +
            'lock (concurrent refresh in progress). Will retry on ' +
            'next fire.',
            {
              status: 'OK',
              durationMs: durationMs,
              reason: 'lock_busy',
              consecutiveFailures: _getFailCounter_(targetPage),
              lockBusySkips: _getLockBusyCounter_()
            });
        } catch (logErr) { /* swallow logging failures */ }

        return {
          ok: true,
          action: 'skipped-lock-busy',
          pageName: targetPage,
          durationMs: durationMs,
          reason: 'lock_busy'
        };
      }

      // v1.1.0: track consecutive failures (non-lock errors only).
      var failCount = _incrementFailCounter_(targetPage);

      logRun_('WARN', 'tfbAutoRefreshTrigger', targetPage,
        'Refresh threw: ' + threwError,
        {
          status: 'WARN',
          durationMs: durationMs,
          consecutiveFailures: failCount,
          maxFailures: TFB_MAX_CONSECUTIVE_FAILURES_,
          error: threwError
        });

      // After N consecutive failures, give up
      if (failCount >= TFB_MAX_CONSECUTIVE_FAILURES_) {
        _clearStuckCheckpoint_(targetPage, threwError, failCount);
      }

      return {
        ok: false,
        action: 'failed',
        pageName: targetPage,
        consecutiveFailures: failCount,
        error: threwError
      };
    }

    // v1.10.0: 05_Refresh may return after a completed/saved batch when a
    // manual request appears. Treat it as healthy progress and leave the
    // checkpoint for the next five-minute fire.
    if (_autoRefreshResultIsManualPriorityYield_(result)) {
      _resetFailCounter_(targetPage);
      return _autoRefreshManualPrioritySkip_(
        'tfbAutoRefreshTrigger_:cooperative-yield',
        targetPage,
        startedAt,
        result && result.priority ? result.priority : result
      );
    }

    // Successful fire — reset fail counter
    _resetFailCounter_(targetPage);

    // Success log — note whether the page completed or just made progress
    var completed = !result.partial && !result.paused;
    if (_autoLogAllowed_(targetPage, completed)) {   // v1.11.0: completion always logs
      logRun_('INFO', 'tfbAutoRefreshTrigger', targetPage,
        completed
          ? 'Batch refresh completed.'
          : 'Batch refresh advanced; will resume on next fire.',
        {
          status: completed ? 'OK' : 'PARTIAL',
          durationMs: durationMs,
          nextIndex: result.nextIndex,
          totalSymbols: result.totalSymbols,
          successfulBatches: result.successfulBatches,
          failedBatches: result.failedBatches
        });
    }

    // v1.2.0: post-refresh completeness audit. Only when the page
    // FULLY completed (not just advanced) AND audit is enabled.
    // Informational only — never blocks or undoes the refresh.
    // v1.3.0: audit applied local Candlestick filter.
    // v1.4.0: audit prefers 99_Diag v2.1.0 native classification;
    //         falls back to v1.3.0 local filter when only v2.0.0 deployed.
    var auditResult = null;
    if (completed && _isAuditAfterRefreshEnabled_()) {
      auditResult = _runPostRefreshAudit_(targetPage);
    }

    return {
      ok: true,
      action: completed ? 'completed' : 'advanced',
      pageName: targetPage,
      durationMs: durationMs,
      remainingPages: pendingPages.length - (completed ? 1 : 0),
      auditResult: auditResult
    };

  } catch (err) {
    // Top-level catchall — anything else (e.g., Config not loaded,
    // listPagesWithActiveCheckpoints_ throwing) lands here.
    var msg = (err && err.message) ? err.message : String(err);
    try {
      logRun_('ERROR', 'tfbAutoRefreshTrigger', '',
        'Trigger fire failed at top level: ' + msg,
        {
          status: 'FAIL',
          durationMs: new Date().getTime() - startedAt,
          error: msg
        });
    } catch (e2) { /* swallow logging failures */ }
    return { ok: false, error: msg };
  }
}

/* =========================================================
 * Helpers
 * (v1.1.0/v1.2.0/v1.3.0/v1.4.0 — PRESERVED byte-identical in v1.4.1
 *  except for the v1.4.1 lock-timeout detection helpers and the
 *  lock-busy counter helpers)
 * ========================================================= */

/**
 * Returns the list of supported pages that currently have an active
 * checkpoint. Pages are returned in PAGE_ORDER, so callers can use
 * the order as deterministic priority.
 *
 * Uses 05_Refresh.gs's loadBatchCheckpoint_ as the source of truth.
 */
function listPagesWithActiveCheckpoints_() {
  if (typeof getSupportedPages !== 'function') {
    // Defensive: 00_Config.gs not loaded → no pages to check
    return [];
  }

  var pages = getSupportedPages();
  var pending = [];

  for (var i = 0; i < pages.length; i++) {
    var pageName = pages[i];
    var cp = null;

    try {
      cp = loadBatchCheckpoint_(pageName);
    } catch (e) {
      // If checkpoint load fails, skip this page rather than crash.
      continue;
    }

    // A valid checkpoint has nextIndex < totalSymbols.
    if (cp
        && typeof cp.nextIndex === 'number'
        && typeof cp.totalSymbols === 'number'
        && cp.nextIndex < cp.totalSymbols) {
      pending.push(pageName);
    }
  }

  return pending;
}

/**
 * Returns the existing time-based trigger that calls our handler, or
 * null if none is installed.
 */
function findExistingAutoRefreshTrigger_() {
  var triggers = ScriptApp.getProjectTriggers();
  for (var i = 0; i < triggers.length; i++) {
    if (triggers[i].getHandlerFunction() === TFB_TRIGGER_HANDLER_NAME_) {
      return triggers[i];
    }
  }
  return null;
}

/**
 * Installs the time-based trigger. Idempotent — if a trigger already
 * exists for this handler, it's removed first.
 */
function installAutoRefreshTrigger_() {
  // Remove any existing trigger first
  var existing = findExistingAutoRefreshTrigger_();
  if (existing) {
    ScriptApp.deleteTrigger(existing);
  }

  var trigger = ScriptApp.newTrigger(TFB_TRIGGER_HANDLER_NAME_)
    .timeBased()
    .everyMinutes(TFB_TRIGGER_INTERVAL_MIN_)
    .create();

  logRun_('INFO', 'installAutoRefreshTrigger', '',
    'Installed ' + TFB_TRIGGER_INTERVAL_MIN_ + '-minute auto-refresh trigger.',
    {
      status: 'OK',
      triggerId: trigger.getUniqueId(),
      intervalMinutes: TFB_TRIGGER_INTERVAL_MIN_
    });

  return {
    ok: true,
    triggerId: trigger.getUniqueId(),
    intervalMinutes: TFB_TRIGGER_INTERVAL_MIN_
  };
}

/**
 * Removes the time-based trigger if installed. Idempotent.
 */
function removeAutoRefreshTrigger_() {
  var existing = findExistingAutoRefreshTrigger_();
  if (!existing) {
    return { ok: true, action: 'not-installed' };
  }

  var triggerId = existing.getUniqueId();
  ScriptApp.deleteTrigger(existing);

  logRun_('INFO', 'removeAutoRefreshTrigger', '',
    'Removed auto-refresh trigger.',
    {
      status: 'OK',
      triggerId: triggerId
    });

  return { ok: true, action: 'removed', triggerId: triggerId };
}

/* =========================================================
 * v1.1.0 — Fail counter / fire counter / stuck-checkpoint
 * (PRESERVED in v1.4.1 — byte-identical bodies)
 * ========================================================= */

/**
 * Increments the consecutive-failure counter for a specific page.
 * Returns the new count.
 */
function _incrementFailCounter_(pageName) {
  var props = PropertiesService.getScriptProperties();
  var key = TFB_FAIL_COUNTER_PREFIX_ + pageName;
  var current = parseInt(props.getProperty(key) || '0', 10);
  if (isNaN(current)) current = 0;
  var next = current + 1;
  props.setProperty(key, String(next));
  return next;
}

/**
 * Resets the consecutive-failure counter for a page.
 */
function _resetFailCounter_(pageName) {
  var props = PropertiesService.getScriptProperties();
  var key = TFB_FAIL_COUNTER_PREFIX_ + pageName;
  props.deleteProperty(key);
}

/**
 * Reads the current consecutive-failure counter for a page.
 */
function _getFailCounter_(pageName) {
  var props = PropertiesService.getScriptProperties();
  var key = TFB_FAIL_COUNTER_PREFIX_ + pageName;
  var v = parseInt(props.getProperty(key) || '0', 10);
  return isNaN(v) ? 0 : v;
}

/**
 * Increments the global fire counter and updates last-fire timestamp.
 */
function _incrementFireCounter_() {
  var props = PropertiesService.getScriptProperties();
  var current = parseInt(props.getProperty(TFB_FIRE_COUNTER_PROP_) || '0', 10);
  if (isNaN(current)) current = 0;
  props.setProperty(TFB_FIRE_COUNTER_PROP_, String(current + 1));
  props.setProperty(TFB_LAST_FIRE_PROP_, new Date().toISOString());
}

/**
 * Reads the global fire counter.
 */
function _getFireCounter_() {
  var props = PropertiesService.getScriptProperties();
  var v = parseInt(props.getProperty(TFB_FIRE_COUNTER_PROP_) || '0', 10);
  return isNaN(v) ? 0 : v;
}

/**
 * Reads the last-fire timestamp (ISO string) or null.
 */
function _getLastFireAt_() {
  return PropertiesService.getScriptProperties().getProperty(TFB_LAST_FIRE_PROP_);
}

/**
 * Clears a checkpoint that has failed N times in a row. Logs a
 * CRITICAL so the user sees the give-up event in _Run_Log.
 *
 * v1.4.1: this function is NO LONGER invoked for "Lock timeout"
 * exceptions. The graceful-skip path in tfbAutoRefreshTrigger_ and
 * _kickoffAutoStart_ short-circuits before the fail-counter increment
 * that would eventually fire this function via the 5-strike rule.
 * Lock timeouts and real refresh failures are now cleanly separated.
 */
function _clearStuckCheckpoint_(pageName, lastError, failCount) {
  // Try to clear the checkpoint via 05_Refresh.gs's helper if exposed,
  // otherwise delete the Script Property directly using the known prefix.
  var cleared = false;

  if (typeof clearBatchCheckpoint_ === 'function') {
    try {
      clearBatchCheckpoint_(pageName);
      cleared = true;
    } catch (e) {
      // fall through to direct property delete
    }
  }

  if (!cleared && typeof REFRESH_CHECKPOINT_PREFIX_ !== 'undefined') {
    try {
      var props = PropertiesService.getScriptProperties();
      props.deleteProperty(REFRESH_CHECKPOINT_PREFIX_ + pageName);
      cleared = true;
    } catch (e) {
      // give up silently
    }
  }

  // Reset the fail counter regardless of whether checkpoint cleared
  _resetFailCounter_(pageName);

  logRun_('ERROR', 'tfbAutoRefreshTrigger', pageName,
    'GIVING UP: page failed ' + failCount + ' consecutive times. ' +
    'Checkpoint cleared. Investigate the underlying error and retry manually.',
    {
      status: 'CRITICAL',
      consecutiveFailures: failCount,
      lastError: lastError,
      checkpointCleared: cleared
    });
}

/* =========================================================
 * v1.4.1 — Lock-timeout detection + lock-busy counter
 * ========================================================= */

/**
 * v1.4.1 — Detects whether an exception message indicates a transient
 * Apps Script LockService timeout rather than a real refresh failure.
 *
 * The canonical Apps Script LockService waitLock(ms) failure produces:
 *   "Lock timeout: another process was holding the lock for too long."
 *
 * v1.4.1 also matches reasonable variants in case future Apps Script
 * releases reword the message:
 *   - any message containing "lock timeout"
 *   - any message containing "lock" AND "another process"
 *   - any message containing "lockservice" AND "timeout"
 *
 * Returns true on any of those matches, false otherwise. Defensive
 * against null/undefined/empty inputs (returns false).
 *
 * Whitespace-tolerant, case-insensitive substring match. The matching
 * rules are intentionally conservative: we'd rather a future variant
 * wording fall through to the fail-counter path (false negative,
 * recoverable) than misclassify a real error as a lock timeout (false
 * positive, masks the real problem).
 *
 * If Apps Script ever introduces a new waitLock failure phrasing, add
 * it here. Do NOT broaden to substrings like "timeout" alone — that
 * would match unrelated network timeouts from refresh providers.
 */
function _isLockTimeoutError_(errMsg) {
  if (!errMsg) return false;
  var s = String(errMsg).toLowerCase();

  // Pattern 1: canonical wording.
  if (s.indexOf('lock timeout') !== -1) return true;

  // Pattern 2: rephrased wording containing "lock" + "another process".
  if (s.indexOf('lock') !== -1 && s.indexOf('another process') !== -1) return true;

  // Pattern 3: API-name-mentioned wording (defensive against future
  // Apps Script error formats).
  if (s.indexOf('lockservice') !== -1 && s.indexOf('timeout') !== -1) return true;

  return false;
}

/**
 * v1.4.1 — Increments the lifetime lock-busy counter and persists.
 *
 * Tracks how many trigger fires were skipped because another
 * execution held withScriptLock_. Surfaced in the Auto-Refresh Status
 * menu panel; never reset automatically (operators can clear via
 * the Script Property editor if desired).
 */
function _incrementLockBusyCounter_() {
  try {
    var props = PropertiesService.getScriptProperties();
    var current = parseInt(props.getProperty(TFB_LOCK_BUSY_COUNTER_PROP_) || '0', 10);
    if (isNaN(current)) current = 0;
    props.setProperty(TFB_LOCK_BUSY_COUNTER_PROP_, String(current + 1));
  } catch (e) {
    // Don't block a refresh because we couldn't bump a counter.
  }
}

/**
 * v1.4.1 — Reads the lifetime lock-busy counter.
 */
function _getLockBusyCounter_() {
  try {
    var props = PropertiesService.getScriptProperties();
    var v = parseInt(props.getProperty(TFB_LOCK_BUSY_COUNTER_PROP_) || '0', 10);
    return isNaN(v) ? 0 : v;
  } catch (e) {
    return 0;
  }
}

/* =========================================================
 * v1.10.0 — Manual-refresh priority bridge
 * ========================================================= */

/**
 * Safe bridge to 02_Core v2.11.0. Old Core deployments return continue, so
 * this file remains deploy-order tolerant. The helper never throws.
 */
function _autoRefreshManualPriorityProbe_(context) {
  try {
    if (typeof tfbAutomaticYieldPoint_ === 'function') {
      var result = tfbAutomaticYieldPoint_(String(context || 'auto-refresh'));
      if (result && result.yield === true) return result;
    } else if (typeof isManualRefreshPriorityRequested_ === 'function' &&
               isManualRefreshPriorityRequested_() === true) {
      return {
        yield: true,
        action: 'yield-manual-priority',
        reason: 'manual_refresh_requested',
        context: String(context || 'auto-refresh')
      };
    }
  } catch (e) {
    // Priority observability must never break the existing automatic path.
  }
  return { yield: false, action: 'continue' };
}

function _incrementManualPrioritySkipCounter_() {
  try {
    var props = PropertiesService.getScriptProperties();
    var current = parseInt(
      props.getProperty(TFB_MANUAL_PRIORITY_SKIP_COUNTER_PROP_) || '0',
      10
    );
    if (isNaN(current)) current = 0;
    props.setProperty(
      TFB_MANUAL_PRIORITY_SKIP_COUNTER_PROP_,
      String(current + 1)
    );
  } catch (e) {}
}

function _getManualPrioritySkipCounter_() {
  try {
    var raw = PropertiesService.getScriptProperties()
      .getProperty(TFB_MANUAL_PRIORITY_SKIP_COUNTER_PROP_);
    var n = parseInt(raw || '0', 10);
    return isNaN(n) ? 0 : n;
  } catch (e) {
    return 0;
  }
}

/**
 * Accepts both this file's skip shape and the aligned 05_Refresh/Core shapes.
 */
function _autoRefreshResultIsManualPriorityYield_(result) {
  if (!result || typeof result !== 'object') return false;
  var action = String(result.action || '').toLowerCase();
  var reason = String(result.reason || '').toLowerCase();
  if (reason === 'manual_refresh_requested') return true;
  if (reason === 'backend_hold_active') return true;          // v1.10.1
  if (action === 'yield-backend-hold') return true;           // v1.10.1
  if (result.priority &&
      String(result.priority.reason || '').toLowerCase() ===
        'manual_refresh_requested') return true;
  return action === 'skipped-manual-priority' ||
         action === 'yield-manual-priority' ||
         action === 'yielded-manual-priority' ||
         action === 'paused-manual-priority' ||
         action === 'auto-start-skipped-manual-priority' ||
         action === 'auto-start-cockpit-skipped-manual-priority';
}

/**
 * Standard healthy deferral result. No checkpoint is cleared and no fail
 * counter is incremented. The installed trigger naturally continues later.
 */
function _autoRefreshManualPrioritySkip_(context, pageName, startedAt, priority) {
  _incrementManualPrioritySkipCounter_();
  var durationMs = startedAt
    ? new Date().getTime() - startedAt
    : 0;
  var page = String(pageName || '');
  try {
    logRun_('INFO', 'tfbAutoRefreshTrigger', page,
      'Automatic refresh yielded to an operator-requested manual refresh. ' +
      'The existing trigger remains installed and will continue afterward.',
      {
        status: 'OK',
        reason: 'manual_refresh_requested',
        context: String(context || ''),
        durationMs: durationMs,
        manualPrioritySkips: _getManualPrioritySkipCounter_(),
        priority: priority || {}
      });
  } catch (e) {}
  return {
    ok: true,
    skipped: true,
    paused: true,
    action: 'skipped-manual-priority',
    reason: 'manual_refresh_requested',
    pageName: page,
    durationMs: durationMs,
    priority: priority || null
  };
}

/* =========================================================
 * v1.2.0 — Scheduled auto-start
 * (PRESERVED in v1.4.1 — byte-identical bodies except for the
 *  v1.4.1 lock-timeout detection in _kickoffAutoStart_)
 * (EXTENDED in v1.7.0 — decision-owned pages redirect to the
 *  cockpit's own refresher; see _kickoffDecisionCockpitRefresh_)
 *
 * Default OFF. When enabled via "Configure Auto-Refresh Schedule"
 * menu item, the trigger — when otherwise idle — can start a fresh
 * batch refresh on a configurable per-page interval. At most one
 * page per fire so the budget stays predictable.
 * ========================================================= */

/**
 * Reads the auto-start enabled flag from Script Properties.
 * Returns true only when explicitly set to '1'.
 */
function _isAutoStartEnabled_() {
  var v = PropertiesService.getScriptProperties()
    .getProperty(TFB_AUTOSTART_ENABLED_PROP_);
  return v === '1';
}

/**
 * Reads the configured auto-start interval in hours. Defaults to 24
 * (daily) if not set or invalid.
 */
function _getAutoStartIntervalHours_() {
  var raw = PropertiesService.getScriptProperties()
    .getProperty(TFB_AUTOSTART_INTERVAL_HOURS_PROP_);
  var n = parseInt(raw || '0', 10);
  if (isNaN(n) || n < 1) return TFB_AUTOSTART_DEFAULT_INTERVAL_HOURS_;
  return n;
}

/**
 * Reads the list of pages eligible for auto-start. If no list is
 * configured, returns ALL supported pages.
 */
function _getAutoStartPages_() {
  var raw = PropertiesService.getScriptProperties()
    .getProperty(TFB_AUTOSTART_PAGES_PROP_);

  if (!raw || !raw.trim()) {
    if (typeof getSupportedPages === 'function') {
      return getSupportedPages();
    }
    return [];
  }

  return raw.split(',')
    .map(function (s) { return s.trim(); })
    .filter(function (s) { return s.length > 0; });
}

/**
 * Reads the last-auto-start ISO timestamp for a page, or null.
 */
function _getAutoStartLastRun_(pageName) {
  return PropertiesService.getScriptProperties()
    .getProperty(TFB_AUTOSTART_LAST_RUN_PROP_PREFIX_ + pageName);
}

/**
 * Records the current time as the last-auto-start timestamp for a page.
 */
function _setAutoStartLastRun_(pageName) {
  PropertiesService.getScriptProperties().setProperty(
    TFB_AUTOSTART_LAST_RUN_PROP_PREFIX_ + pageName,
    new Date().toISOString()
  );
}

/**
 * v1.10.0: restore the exact prior schedule stamp when a start was deferred
 * specifically for manual priority. Null/blank means delete the stamp so the
 * page remains immediately due.
 */
function _restoreAutoStartLastRun_(pageName, previousValue) {
  var props = PropertiesService.getScriptProperties();
  var key = TFB_AUTOSTART_LAST_RUN_PROP_PREFIX_ + pageName;
  if (previousValue === null || previousValue === undefined ||
      String(previousValue).trim() === '') {
    props.deleteProperty(key);
  } else {
    props.setProperty(key, String(previousValue));
  }
}

/**
 * Returns the first page in the auto-start list that is due for a
 * fresh refresh (last run > intervalHours ago, or never run), or
 * null if no page is due.
 *
 * Pages are checked in PAGE_ORDER (the order returned by
 * getSupportedPages, modulo any user-configured subset). Picking
 * the first due page makes scheduling deterministic across fires.
 */
function _findAutoStartTarget_() {
  var pages = _getAutoStartPages_();
  if (!pages.length) return null;
  // v1.11.0: automation never auto-starts a backend-owned page either.
  pages = _filterBackendOwnedPending_(pages, 'auto-start');
  if (!pages.length) return null;

  var intervalMs = _getAutoStartIntervalHours_() * 60 * 60 * 1000;
  var nowMs = new Date().getTime();

  for (var i = 0; i < pages.length; i++) {
    var pageName = pages[i];
    var lastRun = _getAutoStartLastRun_(pageName);

    if (!lastRun) {
      // Never run before — eligible immediately.
      return pageName;
    }

    var lastMs = new Date(lastRun).getTime();
    if (isNaN(lastMs)) continue;

    if (nowMs - lastMs >= intervalMs) {
      return pageName;
    }
  }

  return null;
}

/* =========================================================
 * v1.7.0 — Decision-cockpit auto-start redirect
 * ========================================================= */

/**
 * v1.7.0 — True when a page is DECISION-OWNED and must never be
 * refreshed through the engine batch path. Authority is 00_Config
 * v1.12.6 isDecisionOwnedPage_ (typeof-guarded, same convention as
 * 05_Refresh's _refreshIsDecisionOwnedPage_). When that Config is
 * not yet installed, falls back to the one known decision-owned
 * page name so the redirect still protects the cockpit.
 */
function _autoRefreshIsDecisionOwnedPage_(pageName) {
  var name = String(pageName || '');
  // v1.8.0: the known-cockpit literals are ALWAYS honored, even when an
  // older 00_Config isDecisionOwnedPage_ does not know Portfolio_Decision —
  // otherwise the cockpit would fall into the guard-skipped batch path and
  // silently refresh nothing (the exact v1.6.0 Top_10 defect).
  // v1.9.0: Portfolio_Ledger inherits the same protection through the
  // dispatch below — it must never enter refreshPageInBatches_ (it is not a
  // sheet page at all; its refresher owns _Portfolio_CostBasis directly).
  if (_autoRefreshCockpitRefresherNameFor_(name) !== '') {
    return true;
  }
  try {
    if (typeof isDecisionOwnedPage_ === 'function') {
      return isDecisionOwnedPage_(name) === true;
    }
  } catch (ownErr) {}
  return false;
}


/**
 * v1.8.0 — Per-cockpit refresher dispatch. Returns the GLOBAL FUNCTION NAME
 * of the cockpit's own refresher, or '' for pages that are not known
 * cockpits. Kept as a name (resolved via this[name] at call time) so a
 * missing suite file degrades to the WARN path instead of a load error.
 *
 *   Top_10_Investments -> refreshDecisionTop10      (16_Decision_Top10.gs)
 *   Portfolio_Decision -> refreshPortfolioDecision  (10_My_Portfolio.gs)
 *   Portfolio_Ledger   -> refreshPortfolioLedger    (21_Portfolio_Ledger.gs)
 *
 * v1.9.0: Portfolio_Ledger is a schedulable member of this dispatch. It is
 * not a sheet page in getSupportedPages() — the name routes to the ledger's
 * own refresher, which prices ACTIVE lots from My_Portfolio, auto-syncs
 * dividends, finalizes closes, and re-runs the My_Portfolio feeder. Because
 * membership here also drives _autoRefreshIsDecisionOwnedPage_ and the
 * schedule-config acceptance, the single mapping below is the whole wiring.
 */
function _autoRefreshCockpitRefresherNameFor_(pageName) {
  var name = String(pageName || '');
  if (name === 'Top_10_Investments') return 'refreshDecisionTop10';
  if (name === 'Portfolio_Decision') return 'refreshPortfolioDecision';
  if (name === 'Portfolio_Ledger') return 'refreshPortfolioLedger';
  return '';
}

/**
 * v1.7.0 — Scheduled auto-start for a DECISION-OWNED page.
 *
 * WHY: routing Top_10_Investments into refreshPageInBatches_ hits
 * 05_Refresh v1.12.0's MASTER GUARD, which (correctly) skips the
 * cockpit with action='skipped_decision_owned' — so the v1.6.0
 * auto-start marked the page's last-run timestamp every cycle and
 * refreshed NOTHING. The cockpit's only correct refresher is its own
 * refreshDecisionTop10() (16_Decision_Top10.gs), which collects the
 * pool from the already-refreshed instrument sheets, POSTs to
 * /sheet-rows/opportunity-candidates, and renders the §5 zones.
 *
 * Semantics mirror _kickoffAutoStart_: the last-run timestamp is
 * stamped by the CALLER before this runs (stamp-first, so a throwing
 * refresh cannot tight-loop); success resets the fail counter;
 * a throw increments it and the 5-strike give-up logs CRITICAL via
 * _clearStuckCheckpoint_ (no checkpoint exists for the cockpit —
 * the helper handles that gracefully and still resets the counter).
 * There is deliberately NO lock-timeout branch: refreshDecisionTop10
 * does not take withScriptLock_, so the LockService timeout class
 * cannot arise from this call.
 */
function _kickoffDecisionCockpitRefresh_(pageName, startedAt) {
  // v1.10.0: a manual request that arrived before cockpit resolution wins.
  var priorityBeforeCockpit = _autoRefreshManualPriorityProbe_(
    'auto-cockpit:preflight:' + pageName
  );
  if (priorityBeforeCockpit.yield) {
    return _autoRefreshManualPrioritySkip_(
      'auto-cockpit:preflight',
      pageName,
      startedAt,
      priorityBeforeCockpit
    );
  }

  // Per-cockpit dispatch. Resolve the refresher NAME first, then the function
  // through safe bare-identifier typeof guards.
  var refresherName = _autoRefreshCockpitRefresherNameFor_(pageName);
  var refresherFn = null;
  if (refresherName === 'refreshDecisionTop10' &&
      typeof refreshDecisionTop10 === 'function') {
    refresherFn = refreshDecisionTop10;
  } else if (refresherName === 'refreshPortfolioDecision' &&
      typeof refreshPortfolioDecision === 'function') {
    refresherFn = refreshPortfolioDecision;
  } else if (refresherName === 'refreshPortfolioLedger' &&
      typeof refreshPortfolioLedger === 'function') {
    refresherFn = refreshPortfolioLedger;
  }

  if (refresherFn === null) {
    var deployHint = (pageName === 'Portfolio_Decision')
      ? 'Deploy 10_My_Portfolio.gs v1.5.0+ (refreshPortfolioDecision)'
      : (pageName === 'Portfolio_Ledger')
        ? 'Deploy 21_Portfolio_Ledger.gs v1.0.0 (refreshPortfolioLedger)'
        : 'Deploy 16_Decision_Top10.gs (refreshDecisionTop10)';
    try {
      logRun_('WARN', 'tfbAutoRefreshTrigger', pageName,
        'Auto-start skipped: "' + pageName + '" is decision-owned but its ' +
        'cockpit refresher ' + (refresherName || '(unknown page)') +
        ' is not loaded. ' + deployHint +
        ' to enable scheduled cockpit refreshes.',
        { status: 'WARN', reason: 'cockpit_module_not_loaded' });
    } catch (logErr) {}
    return {
      ok: false,
      action: 'auto-start-cockpit-unavailable',
      pageName: pageName,
      reason: 'cockpit_module_not_loaded'
    };
  }

  logRun_('INFO', 'tfbAutoRefreshTrigger', pageName,
    'Auto-start: scheduled DECISION-COCKPIT refresh kicking off ' +
    '(' + refresherName + ').',
    {
      status: 'OK',
      intervalHours: _getAutoStartIntervalHours_(),
      fireCount: _getFireCounter_()
    });

  var threwError = null;
  var cockpitResult = null;

  try {
    // v1.10.0: these refreshers were historically lockless. Core v2.11.0
    // serializes them with every manual/sheet writer and rechecks priority
    // after lock acquisition. Older Core deployments use a safe fallback.
    if (typeof withAutomaticRefreshPriorityLock_ === 'function') {
      cockpitResult = withAutomaticRefreshPriorityLock_(
        'auto-cockpit:' + pageName,
        function () { return refresherFn(); },
        { lockWaitMs: 1000 }
      );
    } else {
      var fallbackPriority = _autoRefreshManualPriorityProbe_(
        'auto-cockpit:fallback:' + pageName
      );
      if (fallbackPriority.yield) {
        cockpitResult = {
          ok: true,
          skipped: true,
          action: 'skipped-manual-priority',
          reason: 'manual_refresh_requested',
          priority: fallbackPriority
        };
      } else {
        cockpitResult = refresherFn();
      }
    }
  } catch (refreshErr) {
    threwError = (refreshErr && refreshErr.message)
      ? refreshErr.message
      : String(refreshErr);
  }

  var durationMs = new Date().getTime() - startedAt;

  if (threwError !== null) {
    var failCount = _incrementFailCounter_(pageName);
    logRun_('WARN', 'tfbAutoRefreshTrigger', pageName,
      'Auto-start cockpit refresh threw: ' + threwError,
      {
        status: 'WARN',
        durationMs: durationMs,
        consecutiveFailures: failCount,
        maxFailures: TFB_MAX_CONSECUTIVE_FAILURES_,
        error: threwError
      });
    if (failCount >= TFB_MAX_CONSECUTIVE_FAILURES_) {
      _clearStuckCheckpoint_(pageName, threwError, failCount);
    }
    return {
      ok: false,
      action: 'auto-start-cockpit-failed',
      pageName: pageName,
      durationMs: durationMs,
      consecutiveFailures: failCount,
      error: threwError
    };
  }

  if (_autoRefreshResultIsManualPriorityYield_(cockpitResult)) {
    _resetFailCounter_(pageName);
    var priorityResult = _autoRefreshManualPrioritySkip_(
      'auto-cockpit:after-lock',
      pageName,
      startedAt,
      cockpitResult && cockpitResult.priority
        ? cockpitResult.priority
        : cockpitResult
    );
    priorityResult.action = 'auto-start-cockpit-skipped-manual-priority';
    return priorityResult;
  }

  // A busy document lock is normal contention. It must not feed the failure
  // counter or the destructive five-strike checkpoint cleanup.
  if (cockpitResult && cockpitResult.action === 'skipped-lock-busy') {
    _incrementLockBusyCounter_();
    try {
      logRun_('INFO', 'tfbAutoRefreshTrigger', pageName,
        'Auto-start cockpit skipped: document lock busy. Will retry later.',
        {
          status: 'OK',
          durationMs: durationMs,
          reason: 'lock_busy',
          lockBusySkips: _getLockBusyCounter_()
        });
    } catch (e) {}
    return {
      ok: true,
      skipped: true,
      action: 'auto-start-cockpit-skipped-lock-busy',
      pageName: pageName,
      durationMs: durationMs,
      reason: 'lock_busy'
    };
  }

  _resetFailCounter_(pageName);
  logRun_('INFO', 'tfbAutoRefreshTrigger', pageName,
    'Auto-start: decision-cockpit refresh completed ' +
    '(see the cockpit Status line for payload status).',
    { status: 'OK', durationMs: durationMs });

  return {
    ok: true,
    action: 'auto-start-cockpit-completed',
    pageName: pageName,
    durationMs: durationMs,
    cockpitResult: cockpitResult || null
  };
}
/**
 * Kicks off a fresh batch refresh for an auto-start target.
 *
 * v1.4.1: catch block extended with _isLockTimeoutError_ detection
 * (symmetric with tfbAutoRefreshTrigger_). On lock-timeout: logs
 * INFO, increments lock-busy counter, returns action='auto-start-
 * skipped-lock-busy'. Notably the auto-start last-run timestamp is
 * NOT rolled back on lock-busy — the timestamp was set BEFORE the
 * refresh attempt to prevent tight retry loops if locks are
 * persistently held. Operators can manually delete
 * TFB_AUTOSTART_LAST_RUN::<page> via the Script Property editor
 * if they want immediate retry.
 *
 * v1.7.0: decision-owned pages (per _autoRefreshIsDecisionOwnedPage_)
 * are redirected to _kickoffDecisionCockpitRefresh_ immediately after
 * the last-run stamp — the batch path below would only hit 05_Refresh's
 * MASTER GUARD and silently no-op on the cockpit. Everything below the
 * redirect is byte-identical to v1.6.0.
 */
function _kickoffAutoStart_(pageName, startedAt) {
  var previousLastRun = _getAutoStartLastRun_(pageName);

  // v1.10.0: do not stamp a scheduled run that never started because the
  // operator requested manual control. The page remains due next fire.
  var priorityBeforeStart = _autoRefreshManualPriorityProbe_(
    'auto-start:preflight:' + pageName
  );
  if (priorityBeforeStart.yield) {
    return _autoRefreshManualPrioritySkip_(
      'auto-start:preflight', pageName, startedAt, priorityBeforeStart
    );
  }

  // Mark first so real errors cannot tight-loop. Manual-priority deferrals
  // restore this exact prior value below.
  _setAutoStartLastRun_(pageName);

  // The cockpit has its own refresher; the batch path would be guard-skipped.
  if (_autoRefreshIsDecisionOwnedPage_(pageName)) {
    var cockpitStartResult = _kickoffDecisionCockpitRefresh_(pageName, startedAt);
    if (_autoRefreshResultIsManualPriorityYield_(cockpitStartResult)) {
      _restoreAutoStartLastRun_(pageName, previousLastRun);
    }
    return cockpitStartResult;
  }

  logRun_('INFO', 'tfbAutoRefreshTrigger', pageName,
    'Auto-start: scheduled fresh refresh kicking off.',
    {
      status: 'OK',
      intervalHours: _getAutoStartIntervalHours_(),
      fireCount: _getFireCounter_()
    });

  var result;
  var threwError = null;

  var priorityBeforeAutoBatch = _autoRefreshManualPriorityProbe_(
    'auto-start:before-batch:' + pageName
  );
  if (priorityBeforeAutoBatch.yield) {
    _restoreAutoStartLastRun_(pageName, previousLastRun);
    return _autoRefreshManualPrioritySkip_(
      'auto-start:before-batch',
      pageName,
      startedAt,
      priorityBeforeAutoBatch
    );
  }

  try {
    result = refreshPageInBatches_(pageName, {});
  } catch (refreshErr) {
    threwError = (refreshErr && refreshErr.message)
      ? refreshErr.message
      : String(refreshErr);
    result = null;
  }

  var durationMs = new Date().getTime() - startedAt;

  if (threwError !== null) {
    // ──────────────────────────────────────────────────────────
    // v1.4.1 NEW: detect transient lock contention. Same logic
    // as in tfbAutoRefreshTrigger_, preserved symmetric. See that
    // function's docstring for full rationale.
    // ──────────────────────────────────────────────────────────
    if (_isLockTimeoutError_(threwError)) {
      _incrementLockBusyCounter_();

      try {
        logRun_('INFO', 'tfbAutoRefreshTrigger', pageName,
          'Auto-start skipped: another execution holds the script ' +
          'lock. Will retry on next fire after the auto-start ' +
          'interval elapses.',
          {
            status: 'OK',
            durationMs: durationMs,
            reason: 'lock_busy',
            consecutiveFailures: _getFailCounter_(pageName),
            lockBusySkips: _getLockBusyCounter_()
          });
      } catch (logErr) { /* swallow */ }

      return {
        ok: true,
        action: 'auto-start-skipped-lock-busy',
        pageName: pageName,
        durationMs: durationMs,
        reason: 'lock_busy'
      };
    }

    var failCount = _incrementFailCounter_(pageName);
    logRun_('WARN', 'tfbAutoRefreshTrigger', pageName,
      'Auto-start refresh threw: ' + threwError,
      {
        status: 'WARN',
        durationMs: durationMs,
        consecutiveFailures: failCount,
        maxFailures: TFB_MAX_CONSECUTIVE_FAILURES_,
        error: threwError
      });

    if (failCount >= TFB_MAX_CONSECUTIVE_FAILURES_) {
      _clearStuckCheckpoint_(pageName, threwError, failCount);
    }

    return {
      ok: false,
      action: 'auto-start-failed',
      pageName: pageName,
      consecutiveFailures: failCount,
      error: threwError
    };
  }

  if (_autoRefreshResultIsManualPriorityYield_(result)) {
    _restoreAutoStartLastRun_(pageName, previousLastRun);
    _resetFailCounter_(pageName);
    var autoPriorityResult = _autoRefreshManualPrioritySkip_(
      'auto-start:cooperative-yield',
      pageName,
      startedAt,
      result && result.priority ? result.priority : result
    );
    autoPriorityResult.action = 'auto-start-skipped-manual-priority';
    return autoPriorityResult;
  }

  _resetFailCounter_(pageName);

  var completed = !result.partial && !result.paused;

  logRun_('INFO', 'tfbAutoRefreshTrigger', pageName,
    completed
      ? 'Auto-start: refresh completed in single fire.'
      : 'Auto-start: refresh started; will resume on next fire.',
    {
      status: completed ? 'OK' : 'PARTIAL',
      durationMs: durationMs,
      nextIndex: result.nextIndex,
      totalSymbols: result.totalSymbols,
      successfulBatches: result.successfulBatches,
      failedBatches: result.failedBatches
    });

  // v1.2.0: post-refresh audit if completed and enabled
  // v1.4.0: audit dual-source classification (see _runPostRefreshAudit_)
  var auditResult = null;
  if (completed && _isAuditAfterRefreshEnabled_()) {
    auditResult = _runPostRefreshAudit_(pageName);
  }

  return {
    ok: true,
    action: completed ? 'auto-start-completed' : 'auto-start-advanced',
    pageName: pageName,
    durationMs: durationMs,
    auditResult: auditResult
  };
}

/* =========================================================
 * v1.2.0 — Post-refresh completeness audit
 * (EXTENDED in v1.3.0 with local Candlestick filter;
 *  EXTENDED in v1.4.0 with dual-source classification;
 *  PRESERVED byte-identical in v1.4.1)
 *
 * Default OFF. When enabled via "Toggle Audit After Refresh" menu
 * item, the trigger calls verifyAllColumnsComplete (from 99_Diag.gs)
 * after a page COMPLETES its full refresh, and logs the result.
 * Informational only — never blocks or undoes the refresh.
 *
 * v1.3.0 added a local Candlestick filter as a stopgap because
 * 99_Diag v2.0.0 didn't classify blanks.
 *
 * v1.4.0 prefers 99_Diag v2.1.0+ native classification via
 * result.realBlankColCount / result.bestEffortColCount, falling
 * back to the v1.3.0 local filter only when v2.0.0 is deployed.
 * ========================================================= */

/**
 * Reads the audit-after-refresh enabled flag.
 */
function _isAuditAfterRefreshEnabled_() {
  var v = PropertiesService.getScriptProperties()
    .getProperty(TFB_AUDIT_AFTER_REFRESH_PROP_);
  return v === '1';
}

/**
 * v1.3.0 — identifies the 5 Candlestick column headers.
 *
 * v1.4.0 PRESERVATION RATIONALE: kept as a fallback helper for the
 * v2.0.0 99_Diag deployment scenario. When 99_Diag v2.1.0+ is
 * deployed, the v2.1.0 native classification is used and this helper
 * is not called from `_runPostRefreshAudit_`. When only v2.0.0 is
 * deployed, this helper is the only filter mechanism.
 *
 * Apps Script flat-namespace shadowing note: 99_Diag v2.1.0 also
 * defines `_isCandlestickFieldHeader_` at top level. Apps Script
 * loads files alphabetically — 09_AutoRefresh.gs loads first, then
 * 99_Diag.gs. The LATER definition wins, so when v2.1.0 is loaded,
 * 99_Diag's version is the live one. Both implementations are
 * byte-identical, so the shadowing is functionally harmless. The
 * key invariant: the matching rule (5 specific Candlestick header
 * strings, whitespace-trimmed exact match) MUST stay in sync
 * across both files. If 99_Diag's header list ever changes, this
 * helper must change in lockstep.
 *
 * Headers list matches:
 *   - 00_Config v1.7.0 HEADER_TO_KEY entries for Candlestick fields
 *   - 04_Format v2.7.0 _MEDIUM_COLUMNS_ / _WIDE_COLUMNS_ /
 *     _RATIO_COLUMNS_ canonical labels
 *   - 99_Diag v2.1.0 _candlestickFieldHeaders_() / same-named helper
 *
 * Whitespace-trimmed exact match. Returns false for null/undefined/
 * empty.
 *
 * Per-batch Candlestick coverage observability is owned by
 * 02_Core.gs v2.6.0 [v2.5.1 VERDICT] line which carries
 * `candlestick_populated=G/H`. This filter operates at the audit
 * layer, not the per-batch layer.
 *
 * Decision Matrix fields ('Recommendation Detail', 'Reco Priority')
 * are NOT matched — they're deterministic and blanks there are
 * concerning. Same convention applies to the v2.1.0 native
 * classification.
 *
 * @param {string} header  The column header text to check
 * @returns {boolean}      True if header matches one of the 5
 *                         Candlestick fields
 */
function _isCandlestickFieldHeader_(header) {
  if (!header) return false;
  var h = String(header).trim();
  return h === 'Candle Pattern' ||
         h === 'Candle Signal' ||
         h === 'Candle Strength' ||
         h === 'Candle Confidence' ||
         h === 'Recent Patterns (5D)';
}

/**
 * v1.5.0 NEW — Identifies the 'Scoring Errors' column header.
 *
 * `Scoring Errors` is an INVERSE signal in the v5.74 scoring contract:
 *   empty string  == engine ran cleanly (common case — most rows)
 *   non-empty     == engine had a per-row issue worth investigating
 *
 * Counting blank `Scoring Errors` cells as "concerning" would invert
 * the signal's meaning and generate false-positive WARN logs on
 * every healthy row — exactly the kind of noise 99_Diag v2.2.0's
 * centralised classification eliminates.
 *
 * Cross-file mirror with 99_Diag v2.2.0 `_isScoringErrorsHeader_`.
 * Both implementations are byte-identical so the Apps Script flat-
 * namespace shadowing (when both files are loaded, 99_Diag's
 * definition wins due to alphabetical loading order) is functionally
 * harmless.
 *
 * Used by `_isLocalBestEffortHeader_` (composite) which is used
 * by the v1.3.0-local-fallback path in `_runPostRefreshAudit_`
 * when 99_Diag v2.0.0 is the live version (no centralised
 * classification). Under 99_Diag v2.1.0+ (centralised path), this
 * helper is not called from the audit logic.
 *
 * Whitespace-trimmed exact match. Returns false for null/undefined/
 * empty.
 *
 * @param {string} header  The column header text to check
 * @returns {boolean}      True if header is 'Scoring Errors'
 */
function _isScoringErrorsHeader_(header) {
  if (!header) return false;
  return String(header).trim() === 'Scoring Errors';
}

/**
 * v1.6.0 NEW — Identifies text columns that are expected to be blank in
 * healthy rows under the current 115-column investment gate.
 *
 * Block Reason is intentionally blank for INVESTABLE rows.
 * Warnings is intentionally blank for clean rows.
 *
 * In 99_Diag.gs v2.3.0 these are handled centrally by
 * _isExpectedBlankHeader_. This helper exists only for degraded local
 * fallback mode when the native 99_Diag classification surface is absent.
 */
function _isExpectedBlankTextHeader_(header) {
  if (!header) return false;
  var h = String(header).trim();
  return h === 'Block Reason' || h === 'Warnings';
}

/**
 * v1.5.0 NEW — Composite classification helper. Returns true if the
 * given column header is in the v5.74-broadened "expected blank"
 * set:
 *
 *   - Any of the 5 Candlestick fields (engine-null when OHLC
 *     history insufficient — preserved from v1.3.0)
 *   - 'Scoring Errors' (INVERSE signal: blank == success — v1.5.0)
 *
 * Used by `_runPostRefreshAudit_` v1.3.0-local-fallback path
 * (replaces the bare `_isCandlestickFieldHeader_` call from v1.4.x).
 * Mirrors 99_Diag v2.2.0's `_isExpectedBlankHeader_` semantically
 * — when 99_Diag v2.2.0+ is deployed, the central classification
 * applies the same broadening and the fallback path is not invoked.
 *
 * Native paths (v2.2.0-native / v2.1.0-native) use the centralised
 * classification in `verifyAllColumnsComplete` directly via
 * `result.bestEffortBlanks` / `result.bestEffortColCount` — this
 * helper is fallback-only.
 *
 * Decision Matrix headers ('Recommendation Detail', 'Reco Priority')
 * are NOT matched — they're deterministic given upstream scoring
 * inputs, and blanks there are concerning. Same convention as
 * 99_Diag v2.2.0.
 *
 * @param {string} header  The column header text to check
 * @returns {boolean}      True if header is expected to often be
 *                         blank under normal v5.74 operation
 */
function _isLocalBestEffortHeader_(header) {
  return _isCandlestickFieldHeader_(header) ||
         _isScoringErrorsHeader_(header) ||
         _isExpectedBlankTextHeader_(header);
}

/**
 * Runs verifyAllColumnsComplete for the given page. Logs INFO on
 * pass, WARN on missing columns or width-delta. Returns the audit
 * result object verbatim so the caller can attach it to the trigger
 * return shape.
 *
 * Defensive: if 99_Diag.gs is not loaded, logs a single INFO line
 * explaining the skip and returns { ok: false, reason: ... }.
 *
 * v1.5.0 THREE-WAY CASCADE CLASSIFICATION (extends v1.4.0)
 * ────────────────────────────────────────────────────────
 * v1.3.0 applied a local Candlestick filter on result.problemCols.
 * v1.4.0 introduced dual-source detection: prefer 99_Diag v2.1.0's
 * centralised classification, fall back to v1.3.0 local filter
 * when only v2.0.0 deployed.
 * v1.5.0 extends to THREE-WAY detection to distinguish v2.2.0
 * (full v5.74 awareness — Candlestick + scoring_errors centrally
 * classified) from v2.1.0 (Candlestick only) AND broadens the
 * local fallback to include scoring_errors via
 * `_isLocalBestEffortHeader_`.
 *
 * Detection cascade (first match wins):
 *   1. `typeof _scoringV574FieldHeaders_ === 'function'`
 *      → 99_Diag v2.2.0+ detected. classificationSource =
 *        'v2.2.0-native', cascadeVersion = 'v2.2.0'. Native path
 *        reads result.realBlankColCount / realBlanks /
 *        bestEffortColCount directly — same code as v2.1.0 native.
 *
 *   2. `typeof _candlestickFieldHeaders_ === 'function'`
 *      → 99_Diag v2.1.0 detected. classificationSource =
 *        'v2.1.0-native', cascadeVersion = 'v2.1.0'. Same code
 *        as path 1 (the contract field realBlankColCount exists in
 *        both v2.1.0 and v2.2.0). Under v5.74 + v2.1.0, scoring_errors
 *        blanks surface as Real (degraded mode — operator should
 *        upgrade 99_Diag to v2.2.0+).
 *
 *   3. Neither probe matches → 99_Diag v2.0.0 detected.
 *      classificationSource = 'v1.3.0-local-fallback', cascadeVersion
 *      = 'v1.3.0'. Iterates result.problemCols and applies
 *      `_isLocalBestEffortHeader_` (v1.5.0 broadened — catches
 *      Candlestick AND scoring_errors). This preserves the
 *      INVERSE-signal handling for scoring_errors even when the
 *      centralised classification is unavailable.
 *
 * The path-1/path-2 distinction is observational only — the
 * data-reading code is identical because both v2.1.0 and v2.2.0
 * expose the same result.realBlankColCount contract. v5.74 cascade
 * awareness lives inside 99_Diag (v2.2.0 broadens isBestEffort
 * to include scoring_errors centrally); v1.5.0 of this file only
 * needs to OBSERVE which 99_Diag version is live.
 *
 * The classification metadata is recorded in three places:
 *   - The Logger payload as `classificationSource` (v1.4.0)
 *     and `cascadeVersion` (v1.5.0)
 *   - The augmented audit-result field `result.v140_classificationSource`
 *     (v1.4.0)
 *   - The augmented audit-result field `result.v150_cascadeVersion`
 *     (v1.5.0)
 *
 * The v1.3.0 augmentation `result.v130_candlestickFiltered` is
 * preserved unchanged regardless of classification path — any
 * existing consumer reading it continues to work.
 *
 * Verdict logic (INFO vs WARN) uses `effectiveProblemCount` from
 * whichever path. Width-delta check is UNCHANGED across all three
 * paths (legitimately surfaces v1.10.0 Config "sheet-behind" state
 * during migration).
 *
 * Decision Matrix fields are NOT filtered in any path — they're
 * deterministic given upstream scoring inputs.
 *
 * v1.5.0: function body extended for three-way detection. Lock-
 * timeout handling lives one layer up (in tfbAutoRefreshTrigger_
 * and _kickoffAutoStart_) — this function is only invoked after a
 * successful refresh completion, by which time no lock contention
 * is possible.
 */
function _runPostRefreshAudit_(pageName) {
  if (typeof verifyAllColumnsComplete !== 'function') {
    try {
      logRun_('INFO', 'tfbAutoRefreshTrigger', pageName,
        'Audit-after-refresh skipped: verifyAllColumnsComplete not loaded ' +
        '(deploy 99_Diag.gs v2.0.0+ to enable; v2.1.0+ recommended).',
        { status: 'OK', reason: 'diag_module_not_loaded' });
    } catch (e) {}
    return { ok: false, reason: 'diag_module_not_loaded' };
  }

  var result;
  try {
    result = verifyAllColumnsComplete(pageName);
  } catch (auditErr) {
    var msg = (auditErr && auditErr.message)
      ? auditErr.message
      : String(auditErr);
    try {
      logRun_('WARN', 'tfbAutoRefreshTrigger', pageName,
        'Audit-after-refresh threw: ' + msg,
        { status: 'WARN', error: msg });
    } catch (e2) {}
    return { ok: false, error: msg };
  }

  if (!result || result.ok === false) {
    var resultErr = (result && result.error) ? result.error : 'unknown_error';
    try {
      logRun_('WARN', 'tfbAutoRefreshTrigger', pageName,
        'Audit-after-refresh failed: ' + resultErr,
        { status: 'WARN', error: resultErr, auditResult: result });
    } catch (e3) {}
    return result || { ok: false, error: resultErr };
  }

  // ─────────────────────────────────────────────────────────
  // v1.5.0: THREE-WAY CASCADE DETECTION.
  //
  // Replaces the v1.4.0 dual-source probe with three-way dispatch:
  //
  //   1. probe `typeof _scoringV574FieldHeaders_ === 'function'`
  //      → 99_Diag v2.2.0+ detected (full v5.74 awareness:
  //        Candlestick + scoring_errors centrally classified).
  //
  //   2. probe `typeof _candlestickFieldHeaders_ === 'function'`
  //      → 99_Diag v2.1.0 detected (v2.8.0 era — Candlestick only;
  //        scoring_errors NOT classified centrally, but under v5.74
  //        canonical pages will surface scoring_errors blanks as
  //        "real" in result.realBlanks — degraded mode).
  //
  //   3. neither → 99_Diag v2.0.0 detected (no centralisation —
  //      local fallback using v1.5.0-broadened
  //      _isLocalBestEffortHeader_).
  //
  // Detection of the centralised classification CONTRACT (paths 1
  // and 2) is via `typeof result.realBlankColCount === 'number'` —
  // identical to v1.4.0. The version probes above only distinguish
  // v2.2.0 from v2.1.0 for the cascadeVersion / classificationSource
  // observability tags; the data-reading code path is identical.
  //
  // The native path (v2.2.0 or v2.1.0) reads
  // result.realBlankColCount / result.realBlanks /
  // result.bestEffortColCount directly — same as v1.4.0.
  // ─────────────────────────────────────────────────────────

  var hasCentralisedContract = (typeof result.realBlankColCount === 'number');
  var hasV230Probe = (typeof _investabilityGateFieldHeaders_ === 'function');
  var hasV220Probe = (typeof _scoringV574FieldHeaders_ === 'function');
  var hasV210Probe = (typeof _candlestickFieldHeaders_ === 'function');

  var classificationSource;
  var cascadeVersion;
  var effectiveProblemCount;
  var candlestickFilteredCount;
  var candlestickFilteredNames;
  var realProblemCols;

  if (hasCentralisedContract) {
    // NATIVE PATH (v2.2.0 or v2.1.0).
    // 99_Diag has already partitioned the blanks. We read the
    // partitions directly — no local filter loop needed.
    //
    // The version probes above pick the right tag:
    //   v2.2.0+ → 'v2.2.0-native' (full v5.74 awareness)
    //   v2.1.0  → 'v2.1.0-native' (Candlestick only)
    //
    // Functional behavior is identical between v2.2.0 and v2.1.0
    // here because the contract (realBlankColCount field) is the
    // same in both. The semantic difference (v2.2.0 also catches
    // scoring_errors as best-effort, v2.1.0 doesn't) lives inside
    // 99_Diag itself.
    if (hasV230Probe) {
      classificationSource = 'v2.3.0-native';
      cascadeVersion = 'v2.3.0';
    } else if (hasV220Probe) {
      classificationSource = 'v2.2.0-native';
      cascadeVersion = 'v2.2.0';
    } else if (hasV210Probe) {
      classificationSource = 'v2.1.0-native';
      cascadeVersion = 'v2.1.0';
    } else {
      // Edge case: realBlankColCount exists but no helper probe
      // matches. Treat as v2.1.0 conservatively.
      classificationSource = 'v2.1.0-native';
      cascadeVersion = 'v2.1.0';
    }

    realProblemCols = Array.isArray(result.realBlanks) ? result.realBlanks : [];
    effectiveProblemCount = result.realBlankColCount;
    candlestickFilteredCount = (typeof result.bestEffortColCount === 'number')
      ? result.bestEffortColCount
      : 0;
    candlestickFilteredNames = [];
    if (Array.isArray(result.bestEffortBlanks)) {
      for (var bi = 0; bi < result.bestEffortBlanks.length; bi++) {
        var bePc = result.bestEffortBlanks[bi];
        if (bePc && bePc.header) {
          candlestickFilteredNames.push(bePc.header);
        }
      }
    }
  } else {
    // v1.3.0-LOCAL-FALLBACK PATH
    // 99_Diag v2.0.0 didn't centralise classification. Iterate
    // result.problemCols and apply the local filter.
    //
    // v1.5.0 CHANGE: filter is _isLocalBestEffortHeader_ (broadened
    // to Candlestick + scoring_errors), not just
    // _isCandlestickFieldHeader_. Mirrors 99_Diag v2.2.0 centralised
    // semantics for the fallback path.
    classificationSource = 'v1.3.0-local-fallback';
    cascadeVersion = 'v1.3.0';
    var rawProblemCols = Array.isArray(result.problemCols) ? result.problemCols : [];
    realProblemCols = [];
    candlestickFilteredCount = 0;
    candlestickFilteredNames = [];

    for (var fi = 0; fi < rawProblemCols.length; fi++) {
      var pcRaw = rawProblemCols[fi];
      var pcHeader = (pcRaw && pcRaw.header) ? pcRaw.header : '';

      if (_isLocalBestEffortHeader_(pcHeader)) {
        candlestickFilteredCount++;
        candlestickFilteredNames.push(pcHeader);
      } else {
        realProblemCols.push(pcRaw);
      }
    }
    effectiveProblemCount = realProblemCols.length;
  }

  var widthDelta = (typeof result.widthDelta === 'number')
    ? result.widthDelta
    : 0;

  // ─────────────────────────────────────────────────────────
  // Verdict logging — same INFO/WARN decision as v1.3.0,
  // shared across both classification paths.
  // ─────────────────────────────────────────────────────────

  if (effectiveProblemCount === 0 && widthDelta === 0) {
    // PASS path — no real problems. Surface filter behavior in
    // the log payload (including classificationSource +
    // cascadeVersion so operators can confirm the v5.74 cascade
    // deployment level).
    try {
      // v1.5.0: suffix text now mentions Candlestick + scoring_errors
      // because under v5.74 + v2.2.0 the bestEffortBlanks list can
      // include both. v2.1.0 sees Candlestick only; v1.3.0-fallback
      // (under v5.74 via _isLocalBestEffortHeader_) sees both too.
      var bestEffortLabel = (cascadeVersion === 'v2.3.0')
        ? 'Candlestick + scoring_errors + Block Reason/Warnings'
        : (cascadeVersion === 'v2.2.0' || cascadeVersion === 'v1.3.0')
          ? 'Candlestick + scoring_errors'
        : 'Candlestick';
      var passSuffix = candlestickFilteredCount > 0
        ? ' (' + candlestickFilteredCount + ' ' + bestEffortLabel +
          ' best-effort blank(s) filtered via ' + classificationSource + ')'
        : '';
      logRun_('INFO', 'tfbAutoRefreshTrigger', pageName,
        'Audit-after-refresh: all ' + result.totalCols +
        ' columns populated across ' + result.totalRows + ' rows' +
        passSuffix + '.',
        {
          status: 'OK',
          totalCols: result.totalCols,
          totalRows: result.totalRows,
          expectedCols: result.expectedCols,
          classificationSource: classificationSource,         // v1.4.0
          cascadeVersion: cascadeVersion,                     // v1.5.0
          candlestickFilteredCount: candlestickFilteredCount,
          candlestickFiltered: candlestickFilteredNames
        });
    } catch (e4) {}
  } else {
    // WARN path — at least one real (non-Candlestick) problem OR
    // width-delta != 0. Build the problem-cols summary from
    // realProblemCols so Candlestick noise doesn't crowd out
    // Decision Matrix / Insights propagation gaps.
    var problemSummary = '';
    if (realProblemCols.length > 0) {
      var first5 = realProblemCols.slice(0, 5).map(function (pc) {
        var name = (pc && pc.header) ? pc.header : '(unknown)';
        var blank = (pc && typeof pc.blank === 'number') ? pc.blank : '?';
        var pop = (pc && typeof pc.populated === 'number') ? pc.populated : '?';
        return name + ' (' + blank + ' blank / ' + pop + ' pop)';
      });
      problemSummary = first5.join('; ');
    }

    try {
      // v1.5.0: suffix mentions Candlestick + scoring_errors when
      // under v5.74 cascade (v2.2.0 or v1.3.0-fallback paths).
      var bestEffortLabel2 = (cascadeVersion === 'v2.3.0')
        ? 'Candlestick + scoring_errors + Block Reason/Warnings'
        : (cascadeVersion === 'v2.2.0' || cascadeVersion === 'v1.3.0')
          ? 'Candlestick + scoring_errors'
        : 'Candlestick';
      var warnSuffix = candlestickFilteredCount > 0
        ? ' (plus ' + candlestickFilteredCount + ' ' + bestEffortLabel2 +
          ' best-effort blank(s) filtered via ' + classificationSource + ')'
        : '';
      logRun_('WARN', 'tfbAutoRefreshTrigger', pageName,
        'Audit-after-refresh: ' + effectiveProblemCount +
        ' incomplete column(s)' +
        (widthDelta !== 0 ? ' AND width-delta=' + widthDelta : '') +
        warnSuffix +
        '. First 5: ' + problemSummary,
        {
          status: 'WARN',
          totalCols: result.totalCols,
          totalRows: result.totalRows,
          expectedCols: result.expectedCols,
          widthDelta: widthDelta,
          classificationSource: classificationSource,         // v1.4.0
          cascadeVersion: cascadeVersion,                     // v1.5.0
          // v1.3.0: report BOTH raw and filtered counts
          rawProblemColCount: result.problemColCount,
          effectiveProblemColCount: effectiveProblemCount,
          candlestickFilteredCount: candlestickFilteredCount,
          candlestickFiltered: candlestickFilteredNames,
          problemColsSample: problemSummary
        });
    } catch (e5) {}
  }

  // ─────────────────────────────────────────────────────────
  // Return shape augmentation
  //
  // v1.3.0 added result.v130_candlestickFiltered — preserved
  // verbatim regardless of which classification path was used
  // (backward-compat for any consumer reading this field).
  //
  // v1.4.0 added result.v140_classificationSource so downstream
  // consumers can inspect which path was taken.
  //
  // v1.5.0 ADDS result.v150_cascadeVersion ('v2.2.0' | 'v2.1.0' |
  // 'v1.3.0') as a more parseable form of the same information.
  // ─────────────────────────────────────────────────────────

  result.v130_candlestickFiltered = {
    count: candlestickFilteredCount,
    names: candlestickFilteredNames,
    effectiveProblemColCount: effectiveProblemCount
  };

  result.v140_classificationSource = classificationSource;
  result.v150_cascadeVersion = cascadeVersion;  // preserved for backward compatibility
  result.v160_classificationSource = classificationSource;
  result.v160_cascadeVersion = cascadeVersion;

  return result;
}

/* =========================================================
 * onOpen extension — auto-start when checkpoint detected
 * (PRESERVED in v1.4.1 — byte-identical body)
 *
 * The existing 01_Menu.gs has its own onOpen() that calls buildMenu_().
 * Apps Script only calls ONE onOpen() per project, so we don't define
 * another one here. Instead, we expose tfbAutoResumeOnOpen_() which
 * 01_Menu.gs's onOpen() can call after building the menu.
 * ========================================================= */

/**
 * Called from onOpen() in 01_Menu.gs. Checks whether any page has
 * an active checkpoint, and if so, ensures the trigger is installed
 * so the refresh resumes automatically within 5 minutes.
 *
 * v1.1.0: distinguishes permission errors (sheet opened read-only)
 * from generic failures.
 * v1.4.1: function body UNCHANGED.
 */
function tfbAutoResumeOnOpen_() {
  try {
    // User opt-out: respect their preference
    var props = PropertiesService.getScriptProperties();
    if (props.getProperty(TFB_AUTORESUME_DISABLED_PROP_) === '1') {
      return { ok: true, action: 'disabled' };
    }

    var pending = listPagesWithActiveCheckpoints_();
    if (pending.length === 0) {
      return { ok: true, action: 'no-checkpoints' };
    }

    var existing = findExistingAutoRefreshTrigger_();
    if (existing) {
      // Trigger already installed; it'll fire within 5 min naturally.
      try {
        SpreadsheetApp.getActive().toast(
          'Resuming refresh of ' + pending.length + ' page(s) within 5 min.',
          'Tadawul Auto-Refresh',
          5
        );
      } catch (e) {}
      return { ok: true, action: 'already-installed', pendingPages: pending };
    }

    // Install trigger and tell the user
    try {
      installAutoRefreshTrigger_();
    } catch (installErr) {
      // v1.1.0: distinguish permission errors from generic failures
      var errMsg = (installErr && installErr.message)
        ? installErr.message
        : String(installErr);
      var lower = errMsg.toLowerCase();
      var isPermissionIssue = lower.indexOf('authorization') > -1 ||
                              lower.indexOf('permission') > -1 ||
                              lower.indexOf('not authorized') > -1;

      try {
        if (isPermissionIssue) {
          SpreadsheetApp.getActive().toast(
            'Sheet opened read-only — auto-resume needs write access. ' +
            'Open with edit permission to resume in-progress refreshes.',
            'Tadawul Auto-Refresh',
            10
          );
        } else {
          SpreadsheetApp.getActive().toast(
            'Auto-resume install failed: ' + errMsg,
            'Tadawul Auto-Refresh',
            10
          );
        }
      } catch (e) {}

      try {
        logRun_('WARN', 'tfbAutoResumeOnOpen', '',
          (isPermissionIssue ? 'Permission error: ' : 'Install failed: ') + errMsg,
          { status: 'WARN', error: errMsg, permissionIssue: isPermissionIssue });
      } catch (e2) {}

      return { ok: false, action: 'install-failed', error: errMsg };
    }

    try {
      SpreadsheetApp.getActive().toast(
        'Found ' + pending.length + ' page(s) mid-refresh. ' +
        'Auto-resume started; first fire in ~5 min.',
        'Tadawul Auto-Refresh',
        7
      );
    } catch (e) {}

    return { ok: true, action: 'installed', pendingPages: pending };

  } catch (err) {
    // Never throw from onOpen — that would block the menu from building.
    try {
      var msg = (err && err.message) ? err.message : String(err);
      logRun_('WARN', 'tfbAutoResumeOnOpen', '',
        'Auto-resume on open failed (non-fatal): ' + msg,
        { status: 'WARN', error: msg });
    } catch (e2) {}
    return { ok: false };
  }
}

/* =========================================================
 * Menu wrappers — add these items to 01_Menu.gs's
 * buildConfigurationMenu_() (see patch instructions below)
 *
 * v1.4.1 changes from v1.4.0:
 *   - menuShowAutoRefreshStatus_  — Fire history section now
 *                                   surfaces lock-busy skips count
 *
 * All other menu wrappers PRESERVED byte-identical from v1.4.0.
 * ========================================================= */

/**
 * v1.1.0 NEW: defensive wrapper for invokeMenuAction_. If the helper
 * from 01_Menu.gs is loaded, use it. Otherwise execute the action
 * inline with basic try/catch + UI alert behavior.
 *
 * v1.4.1: function body UNCHANGED.
 */
function _invokeMenuActionDefensive_(label, fn, options) {
  options = options || {};

  if (typeof invokeMenuAction_ === 'function') {
    try {
      return invokeMenuAction_(label, fn, options);
    } catch (e) {
      // Fall through to inline path on unexpected helper failure
    }
  }

  // Inline fallback: just execute, alert on success/failure
  try {
    var result = fn();
    if (options.showSuccess !== false) {
      try {
        SpreadsheetApp.getUi().alert(
          label,
          options.successMessage || 'Done.',
          SpreadsheetApp.getUi().ButtonSet.OK
        );
      } catch (uiErr) { /* swallow */ }
    }
    return result;
  } catch (e) {
    var errMsg = (e && e.message) ? e.message : String(e);
    try {
      SpreadsheetApp.getUi().alert(
        label + ' — Error',
        errMsg,
        SpreadsheetApp.getUi().ButtonSet.OK
      );
    } catch (uiErr) { /* swallow */ }
    return { ok: false, error: errMsg };
  }
}

/**
 * Menu item: install (or reinstall) the 5-minute auto-refresh trigger.
 */
function menuInstallAutoRefreshTrigger_() {
  return _invokeMenuActionDefensive_('Install Auto-Refresh Trigger', function () {
    return installAutoRefreshTrigger_();
  }, {
    skipValidation: true,
    successMessage:
      'Auto-refresh trigger installed.\n\n' +
      'It will fire every ' + TFB_TRIGGER_INTERVAL_MIN_ + ' minutes and ' +
      'automatically resume any page that has a saved checkpoint.\n\n' +
      'To start a refresh, use "Refresh Current Page In Batches" or ' +
      '"Refresh All Pages" from the menu — the trigger will continue ' +
      'where the manual run paused.'
  });
}

/**
 * Menu item: remove the auto-refresh trigger.
 */
function menuRemoveAutoRefreshTrigger_() {
  return _invokeMenuActionDefensive_('Remove Auto-Refresh Trigger', function () {
    return removeAutoRefreshTrigger_();
  }, {
    skipValidation: true,
    successMessage: 'Auto-refresh trigger removed.'
  });
}

/**
 * v1.1.0 NEW menu item: fire the trigger immediately, on demand.
 * Useful after deploying a fix or for debugging.
 *
 * v1.4.1: function body UNCHANGED. The result-summary path
 * automatically handles the new action='skipped-lock-busy' by
 * falling through to the default else branch and displaying the
 * action verbatim (so operators see "Action: skipped-lock-busy"
 * when a manual fire hits a concurrent lock holder).
 * v1.7.0: the default else branch likewise displays the new
 * 'auto-start-cockpit-*' actions verbatim — no change required.
 */
function menuFireAutoRefreshNow_() {
  return _invokeMenuActionDefensive_('Fire Auto-Refresh Now', function () {
    var ui = SpreadsheetApp.getUi();
    var pending = listPagesWithActiveCheckpoints_();

    if (pending.length === 0) {
      var dueAutoStartPage = _isAutoStartEnabled_() ? _findAutoStartTarget_() : null;

      if (!dueAutoStartPage) {
        ui.alert(
          'Fire Auto-Refresh Now',
          'No active checkpoints and no scheduled auto-start page is due.\n\n' +
          'Start a batch refresh first, or configure an auto-refresh schedule.',
          ui.ButtonSet.OK
        );
        return { ok: true, action: 'no-work' };
      }

      var confirmAuto = ui.alert(
        'Fire Auto-Refresh Now',
        'No active checkpoint was found, but scheduled auto-start has a due page:\n\n' +
        dueAutoStartPage + '\n\n' +
        'Run the trigger now and start this page?',
        ui.ButtonSet.YES_NO
      );

      if (confirmAuto !== ui.Button.YES) {
        return { ok: true, action: 'cancelled' };
      }

      var autoResult = tfbAutoRefreshTrigger_();
      ui.alert(
        'Fire Auto-Refresh Now',
        'Trigger fired.\n\nAction: ' +
          (autoResult && autoResult.action ? autoResult.action : 'unknown') +
          (autoResult && autoResult.pageName ? '\nPage: ' + autoResult.pageName : ''),
        ui.ButtonSet.OK
      );
      return autoResult;
    }

    var confirm = ui.alert(
      'Fire Auto-Refresh Now',
      'Will resume the first pending page (' + pending[0] + ').\n\n' +
      'This may take up to ~4 minutes depending on backend response time. ' +
      'The sheet may appear unresponsive during the run.\n\n' +
      'Continue?',
      ui.ButtonSet.YES_NO
    );

    if (confirm !== ui.Button.YES) {
      return { ok: true, action: 'cancelled' };
    }

    var result = tfbAutoRefreshTrigger_();

    var resultLines = ['Fire complete.'];
    if (result.action === 'completed') {
      resultLines.push('Page completed: ' + result.pageName);
    } else if (result.action === 'advanced') {
      resultLines.push('Page advanced: ' + result.pageName);
      resultLines.push('Will resume on next scheduled fire (within 5 min).');
    } else if (result.action === 'failed') {
      resultLines.push('FAILED on page: ' + result.pageName);
      resultLines.push('Consecutive failures: ' + result.consecutiveFailures + '/' +
        TFB_MAX_CONSECUTIVE_FAILURES_);
      resultLines.push('Error: ' + result.error);
    } else if (result.action === 'skipped-lock-busy') {
      // v1.4.1: explicit handling for the new graceful-skip action.
      resultLines.push('Skipped: another execution holds the script lock.');
      resultLines.push('Page: ' + result.pageName);
      resultLines.push('Lock-busy skips (lifetime): ' + _getLockBusyCounter_());
      resultLines.push('');
      resultLines.push('This is normal when a manual refresh is mid-flight. ' +
        'The trigger will retry on its next scheduled fire.');
    } else {
      resultLines.push('Action: ' + result.action);
    }

    ui.alert('Fire Auto-Refresh Now', resultLines.join('\n'), ui.ButtonSet.OK);
    return result;
  }, { skipValidation: true, showSuccess: false });
}

/**
 * Menu item: show trigger + checkpoint status. Useful for confirming
 * "is the auto-refresh actually running?" without leaving the sheet.
 *
 * v1.1.0: total fire count, last fire timestamp, per-page consecutive-
 *         failure counts.
 * v1.2.0: extended with auto-start schedule + audit-after-refresh sections.
 * v1.4.0: Audit section surfaces detected classification source
 *         (v2.1.0 native vs v1.3.0 local fallback).
 * v1.4.1: Fire history section now includes a "Lock-busy skips" line
 *         showing the lifetime counter and an explanatory note when
 *         non-zero. Helps operators distinguish "trigger isn't firing"
 *         from "trigger fires but consistently finds the lock held."
 * v1.5.0: Audit section extended to THREE-WAY cascade detection —
 *         v2.2.0 native (full v5.74 awareness) / v2.1.0 native
 *         (Candlestick only) / v1.3.0 local fallback (broadened to
 *         cover scoring_errors).
 * v1.7.0: Auto-start schedule section marks decision-owned pages with
 *         a "(cockpit)" suffix so the operator can see which pages
 *         will route through refreshDecisionTop10.
 */
function menuShowAutoRefreshStatus_() {
  return _invokeMenuActionDefensive_('Show Auto-Refresh Status', function () {
    var ui = SpreadsheetApp.getUi();
    var existing = findExistingAutoRefreshTrigger_();
    var pending = listPagesWithActiveCheckpoints_();
    var props = PropertiesService.getScriptProperties();
    var resumeOnOpenDisabled = props.getProperty(TFB_AUTORESUME_DISABLED_PROP_) === '1';

    var lines = [];
    lines.push('── Trigger ──');
    if (existing) {
      lines.push('  Installed: yes');
      lines.push('  Trigger ID: ' + existing.getUniqueId());
      lines.push('  Interval: every ' + TFB_TRIGGER_INTERVAL_MIN_ + ' min');
    } else {
      lines.push('  Installed: NO');
      lines.push('  → Use "Install Auto-Refresh Trigger" to enable.');
    }
    lines.push('');

    // v1.1.0: fire counter visibility
    // v1.4.1: lock-busy skips counter added
    lines.push('── Fire history ──');
    lines.push('  Total fires: ' + _getFireCounter_());
    var lastFire = _getLastFireAt_();
    lines.push('  Last fire: ' + (lastFire || '(never)'));
    var lockBusy = _getLockBusyCounter_();
    lines.push('  Lock-busy skips (lifetime): ' + lockBusy);
    if (lockBusy > 0) {
      lines.push('    (trigger fires that found the script lock held by ');
      lines.push('     another execution; not failures, just deferred)');
    }
    lines.push('');

    lines.push('── On-open auto-resume ──');
    lines.push('  Enabled: ' + (resumeOnOpenDisabled ? 'NO (user-disabled)' : 'yes'));
    lines.push('');

    // v1.10.0: surface the cross-file manual-priority state.
    lines.push('── Manual refresh priority (v1.10.0) ──');
    var manualPriorityStatus = null;
    try {
      if (typeof getManualRefreshPriorityStatus_ === 'function') {
        manualPriorityStatus = getManualRefreshPriorityStatus_();
      } else if (typeof getManualRefreshPriorityStatus === 'function') {
        manualPriorityStatus = getManualRefreshPriorityStatus();
      }
    } catch (priorityStatusErr) {}
    if (manualPriorityStatus) {
      lines.push('  Coordinator loaded: yes');
      lines.push('  Pending/active: ' + (manualPriorityStatus.pending ? 'YES' : 'no'));
      lines.push('  Phase: ' + (manualPriorityStatus.phase || 'idle'));
      if (manualPriorityStatus.label) {
        lines.push('  Request: ' + manualPriorityStatus.label);
      }
      if (manualPriorityStatus.requestedAt) {
        lines.push('  Requested at: ' + manualPriorityStatus.requestedAt);
      }
      if (manualPriorityStatus.expiresAt) {
        lines.push('  Safety expiry: ' + manualPriorityStatus.expiresAt);
      }
    } else {
      lines.push('  Coordinator loaded: NO');
      lines.push('  → Deploy 02_Core.gs v2.11.0 before enabling priority.');
    }
    lines.push('  Automatic yields (lifetime): ' +
      _getManualPrioritySkipCounter_());
    lines.push('');

    // v1.2.0: auto-start schedule section
    lines.push('── Auto-start schedule (v1.2.0) ──');
    if (_isAutoStartEnabled_()) {
      lines.push('  Enabled: yes');
      lines.push('  Interval: every ' + _getAutoStartIntervalHours_() + ' hours');
      var asPages = _getAutoStartPages_();
      lines.push('  Pages: ' + (asPages.length ? asPages.join(', ') : '(none)'));

      if (asPages.length > 0) {
        var nowMs = new Date().getTime();
        var intervalMs = _getAutoStartIntervalHours_() * 60 * 60 * 1000;
        for (var ai = 0; ai < asPages.length; ai++) {
          var apn = asPages[ai];
          var alr = _getAutoStartLastRun_(apn);
          var dueText;
          if (!alr) {
            dueText = 'last=never, next=now';
          } else {
            var alrMs = new Date(alr).getTime();
            if (isNaN(alrMs)) {
              dueText = 'last=invalid';
            } else {
              var nextMs = alrMs + intervalMs;
              if (nextMs <= nowMs) {
                dueText = 'last=' + alr.substring(0, 16).replace('T', ' ') +
                          ', next=DUE NOW';
              } else {
                var hAway = Math.round((nextMs - nowMs) / 360000) / 10;
                dueText = 'last=' + alr.substring(0, 16).replace('T', ' ') +
                          ', next=in ~' + hAway + 'h';
              }
            }
          }
          // v1.7.0: decision-owned pages refresh through the cockpit.
          var ownedSuffix = _autoRefreshIsDecisionOwnedPage_(apn)
            ? ' (cockpit)'
            : '';
          lines.push('    • ' + apn + ownedSuffix + ': ' + dueText);
        }
      }
    } else {
      lines.push('  Enabled: NO');
      lines.push('  → Use "Configure Auto-Refresh Schedule" to enable.');
    }
    lines.push('');

    // v1.2.0: audit-after-refresh section
    // v1.4.0: surfaced detected classification source (two-way)
    // v1.5.0: three-way cascade detection — v2.2.0 / v2.1.0 / v2.0.0
    lines.push('── Audit after refresh (v1.2.0) ──');
    if (_isAuditAfterRefreshEnabled_()) {
      lines.push('  Enabled: yes');
      var diagPresent = (typeof verifyAllColumnsComplete === 'function');
      lines.push('  Diag module loaded: ' + (diagPresent ? 'yes' : 'NO'));

      if (!diagPresent) {
        lines.push('  → Deploy 99_Diag.gs v2.0.0+ for audit to take effect.');
        lines.push('    v2.2.0+ recommended for full v5.74 awareness.');
      } else {
        // v1.5.0: three-way cascade detection.
        //   _scoringV574FieldHeaders_ → v2.2.0+ (full v5.74 awareness)
        //   _candlestickFieldHeaders_ → v2.1.0 (Candlestick only)
        //   neither                   → v2.0.0 (local fallback)
        var hasV230Probe2 = (typeof _investabilityGateFieldHeaders_ === 'function');
        var hasV220Probe2 = (typeof _scoringV574FieldHeaders_ === 'function');
        var hasV210Probe2 = (typeof _candlestickFieldHeaders_ === 'function');

        if (hasV230Probe2) {
          lines.push('  Classification: v2.3.0 native');
          lines.push('    (115/118-aware: Candlestick + scoring_errors +');
          lines.push('     Block Reason / Warnings centrally classified in 99_Diag)');
        } else if (hasV220Probe2) {
          lines.push('  Classification: v2.2.0 native');
          lines.push('    (v5.74-aware: Candlestick + scoring_errors only)');
          lines.push('    → Deploy 99_Diag.gs v2.3.0+ for 115/118 expected-blank handling.');
        } else if (hasV210Probe2) {
          lines.push('  Classification: v2.1.0 native (Candlestick only)');
          lines.push('    → Deploy 99_Diag.gs v2.3.0+ for full 115/118 awareness.');
        } else {
          lines.push('  Classification: v1.6.0 local fallback');
          lines.push('    (catches Candlestick + scoring_errors + Block Reason / Warnings locally)');
          lines.push('    → Deploy 99_Diag.gs v2.3.0+ to centralise.');
        }
      }
    } else {
      lines.push('  Enabled: NO');
      lines.push('  → Use "Toggle Audit After Refresh" to enable.');
    }
    lines.push('');

    lines.push('── Active checkpoints (' + pending.length + ') ──');
    if (pending.length === 0) {
      lines.push('  (none — no refresh in progress)');
    } else {
      for (var i = 0; i < pending.length; i++) {
        var pname = pending[i];
        var cp = null;
        try { cp = loadBatchCheckpoint_(pname); } catch (e) {}

        var pct = cp ? Math.floor((cp.nextIndex / cp.totalSymbols) * 100) : 0;
        var failCount = _getFailCounter_(pname);
        var failNote = failCount > 0
          ? ' [' + failCount + '/' + TFB_MAX_CONSECUTIVE_FAILURES_ + ' fails]'
          : '';

        lines.push('  • ' + pname + ': ' +
                   (cp ? cp.nextIndex : '?') + ' / ' +
                   (cp ? cp.totalSymbols : '?') + ' (' + pct + '%)' +
                   failNote);
      }
    }

    ui.alert('Auto-Refresh Status', lines.join('\n'), ui.ButtonSet.OK);
    return { ok: true };
  }, { skipValidation: true, showSuccess: false });
}

/**
 * Menu item: toggle the on-open auto-resume behavior.
 * v1.4.1: function body UNCHANGED.
 */
function menuToggleAutoResumeOnOpen_() {
  return _invokeMenuActionDefensive_('Toggle Auto-Resume On Open', function () {
    var ui = SpreadsheetApp.getUi();
    var props = PropertiesService.getScriptProperties();
    var currentlyDisabled = props.getProperty(TFB_AUTORESUME_DISABLED_PROP_) === '1';

    if (currentlyDisabled) {
      props.deleteProperty(TFB_AUTORESUME_DISABLED_PROP_);
      ui.alert(
        'Auto-Resume On Open',
        'Auto-resume on open is now ENABLED.\n\n' +
        'When you open the sheet, any page with a saved checkpoint ' +
        'will automatically resume refreshing within 5 minutes.',
        ui.ButtonSet.OK
      );
    } else {
      props.setProperty(TFB_AUTORESUME_DISABLED_PROP_, '1');
      ui.alert(
        'Auto-Resume On Open',
        'Auto-resume on open is now DISABLED.\n\n' +
        'You will need to manually start refreshes from the menu. ' +
        'The 5-minute trigger (if installed) will still fire to resume ' +
        'in-progress refreshes.',
        ui.ButtonSet.OK
      );
    }
    return { ok: true, disabled: !currentlyDisabled };
  }, { skipValidation: true, showSuccess: false });
}

/**
 * v1.2.0 NEW menu item: configure scheduled auto-start.
 * v1.4.1: function body UNCHANGED.
 */
function menuConfigureAutoStartSchedule_() {
  return _invokeMenuActionDefensive_('Configure Auto-Refresh Schedule', function () {
    var ui = SpreadsheetApp.getUi();
    var props = PropertiesService.getScriptProperties();

    // Show current state first
    var currentEnabled = _isAutoStartEnabled_();
    var currentHours = _getAutoStartIntervalHours_();
    var currentPagesRaw = props.getProperty(TFB_AUTOSTART_PAGES_PROP_) || '';
    var currentPagesText = currentPagesRaw ? currentPagesRaw : '(all supported pages)';

    var resp1 = ui.prompt(
      'Configure Auto-Refresh Schedule',
      'Current state:\n' +
      '  Enabled: ' + (currentEnabled ? 'YES' : 'no') + '\n' +
      '  Interval: every ' + currentHours + ' hours\n' +
      '  Pages: ' + currentPagesText + '\n\n' +
      'Enter interval in hours (1-168). Examples:\n' +
      '  24 = daily (recommended)\n' +
      '  12 = twice daily\n' +
      '  168 = weekly\n\n' +
      'Enter 0 to DISABLE auto-start.',
      ui.ButtonSet.OK_CANCEL
    );

    if (resp1.getSelectedButton() !== ui.Button.OK) {
      return { ok: true, action: 'cancelled' };
    }

    var hoursText = resp1.getResponseText().trim();
    var hours = parseInt(hoursText, 10);

    if (isNaN(hours) || hours < 0) {
      ui.alert(
        'Invalid Input',
        'Please enter a non-negative integer (e.g. 24 for daily, 0 to disable).',
        ui.ButtonSet.OK
      );
      return { ok: false, error: 'invalid_input' };
    }

    if (hours === 0) {
      props.deleteProperty(TFB_AUTOSTART_ENABLED_PROP_);
      ui.alert(
        'Auto-Refresh Schedule',
        'Auto-start DISABLED.\n\n' +
        'The trigger will only resume in-progress refreshes (v1.1.0 ' +
        'behavior). To resume scheduled fresh refreshes, configure ' +
        'auto-start again with a non-zero interval.',
        ui.ButtonSet.OK
      );
      return { ok: true, action: 'disabled' };
    }

    if (hours > 168) {
      ui.alert(
        'Invalid Input',
        'Interval must be 168 hours (1 week) or less. Got: ' + hours,
        ui.ButtonSet.OK
      );
      return { ok: false, error: 'interval_too_large' };
    }

    // Prompt for pages
    var allPages = (typeof getSupportedPages === 'function')
      ? getSupportedPages()
      : [];
    var allPagesText = allPages.length ? allPages.join(', ') : '(none)';

    var resp2 = ui.prompt(
      'Auto-Refresh Pages',
      'Enter comma-separated page names to auto-refresh, OR leave ' +
      'BLANK for ALL supported pages.\n\n' +
      'Supported pages:\n' + allPagesText + '\n\n' +
      'Decision cockpits (also accepted; refresh via their own suites):\n' +
      '  Top_10_Investments, Portfolio_Decision, Portfolio_Ledger\n\n' +
      'Examples:\n' +
      '  (blank) = all pages\n' +
      '  My_Portfolio, Insights_Analysis, Portfolio_Ledger, Top_10_Investments, Portfolio_Decision',
      ui.ButtonSet.OK_CANCEL
    );

    if (resp2.getSelectedButton() !== ui.Button.OK) {
      return { ok: true, action: 'cancelled' };
    }

    var pagesText = resp2.getResponseText().trim();
    var requestedPages = pagesText
      ? pagesText.split(',').map(function (s) { return s.trim(); })
                 .filter(function (s) { return s.length > 0; })
      : [];

    // Validate that requested pages are supported.
    // v1.8.0: decision cockpits (Top_10_Investments, Portfolio_Decision) are
    // ALSO accepted even when getSupportedPages() does not list them — they
    // route through their own refreshers, not the batch path.
    if (requestedPages.length > 0 && allPages.length > 0) {
      var unknownPages = requestedPages.filter(function (p) {
        return allPages.indexOf(p) === -1 &&
               _autoRefreshCockpitRefresherNameFor_(p) === '';
      });
      if (unknownPages.length > 0) {
        ui.alert(
          'Invalid Page Names',
          'These pages are not supported:\n  ' + unknownPages.join(', ') +
          '\n\nSupported pages:\n  ' + allPagesText,
          ui.ButtonSet.OK
        );
        return { ok: false, error: 'unknown_pages', unknownPages: unknownPages };
      }
    }

    // Persist
    props.setProperty(TFB_AUTOSTART_ENABLED_PROP_, '1');
    props.setProperty(TFB_AUTOSTART_INTERVAL_HOURS_PROP_, String(hours));
    if (pagesText) {
      props.setProperty(TFB_AUTOSTART_PAGES_PROP_, pagesText);
    } else {
      props.deleteProperty(TFB_AUTOSTART_PAGES_PROP_);
    }

    var finalPages = _getAutoStartPages_();

    // Confirm trigger is installed
    var triggerInstalled = !!findExistingAutoRefreshTrigger_();
    var triggerWarning = triggerInstalled
      ? ''
      : '\n\nWARNING: 5-minute trigger is NOT installed. Use ' +
        '"Install Auto-Refresh Trigger" to activate the schedule.';

    ui.alert(
      'Auto-Refresh Schedule Configured',
      'Auto-start ENABLED.\n\n' +
      'Interval: every ' + hours + ' hours\n' +
      'Pages (' + finalPages.length + '): ' + finalPages.join(', ') + '\n\n' +
      'The next time the trigger fires with no in-progress checkpoints, ' +
      'it will start a fresh refresh on the first page that\'s due.' +
      triggerWarning,
      ui.ButtonSet.OK
    );

    logRun_('INFO', 'menuConfigureAutoStartSchedule', '',
      'Auto-start schedule configured.',
      {
        status: 'OK',
        intervalHours: hours,
        pages: finalPages.join(', '),
        pageCount: finalPages.length
      });

    return {
      ok: true,
      action: 'configured',
      intervalHours: hours,
      pages: finalPages
    };
  }, { skipValidation: true, showSuccess: false });
}

/**
 * v1.2.0 NEW menu item: toggle the post-refresh completeness audit.
 * v1.3.0: narrative mentioned local Candlestick filter.
 * v1.4.0: narrative refreshed to describe dual-source classification.
 * v1.5.0: narrative refreshed for THREE-WAY cascade detection
 *         (v2.2.0 / v2.1.0 / v2.0.0). Each detection tier gets
 *         tailored messaging about scoring_errors awareness.
 */
function menuToggleAuditAfterRefresh_() {
  return _invokeMenuActionDefensive_('Toggle Audit After Refresh', function () {
    var ui = SpreadsheetApp.getUi();
    var props = PropertiesService.getScriptProperties();
    var currentlyEnabled = _isAuditAfterRefreshEnabled_();
    var diagPresent = (typeof verifyAllColumnsComplete === 'function');
    // v1.5.0: three-way cascade probes
    var hasV230 = (typeof _investabilityGateFieldHeaders_ === 'function');
    var hasV220 = (typeof _scoringV574FieldHeaders_ === 'function');
    var hasV210 = (typeof _candlestickFieldHeaders_ === 'function');

    if (currentlyEnabled) {
      props.deleteProperty(TFB_AUDIT_AFTER_REFRESH_PROP_);
      ui.alert(
        'Audit After Refresh',
        'Audit-after-refresh is now DISABLED.\n\n' +
        'The trigger will continue refreshing pages without ' +
        'verifying column completeness.',
        ui.ButtonSet.OK
      );
    } else {
      props.setProperty(TFB_AUDIT_AFTER_REFRESH_PROP_, '1');

      var classificationMsg;
      if (!diagPresent) {
        classificationMsg = '99_Diag.gs is NOT loaded — audit will be ' +
                            'silently skipped on each fire until you ' +
                            'deploy v2.0.0 or later (v2.2.0+ recommended ' +
                            'for full v5.74 awareness).';
      } else if (hasV230) {
        classificationMsg = '99_Diag.gs v2.3.0+ detected. Best-effort ' +
                            'classification is CENTRALISED with full 115/118 ' +
                            'awareness: Candlestick, Scoring Errors, Block ' +
                            'Reason, and Warnings blanks are informational ' +
                            'when appropriate. Deterministic gate fields are ' +
                            'still audited as real issues.';
      } else if (hasV220) {
        classificationMsg = '99_Diag.gs v2.2.0 detected. Candlestick and ' +
                            'Scoring Errors are centrally classified, but ' +
                            'Block Reason / Warnings expected-blank handling ' +
                            'requires 99_Diag.gs v2.3.0+. Upgrade recommended.';
      } else if (hasV210) {
        classificationMsg = '99_Diag.gs v2.1.0 detected. Candlestick ' +
                            'classification is centralised only. Deploy ' +
                            '99_Diag.gs v2.3.0+ for full 115/118 awareness.';
      } else {
        classificationMsg = '99_Diag.gs v2.0.0 or older detected. v1.6.0 ' +
                            'uses a local fallback that catches Candlestick, ' +
                            'Scoring Errors, Block Reason, and Warnings blanks. ' +
                            'Deploy 99_Diag.gs v2.3.0+ to centralise.';
      }

      ui.alert(
        'Audit After Refresh',
        'Audit-after-refresh is now ENABLED.\n\n' +
        'After a page completes its full batch refresh, the trigger ' +
        'will run verifyAllColumnsComplete (from 99_Diag.gs) and log ' +
        'a WARN if any non-manual non-best-effort column is blank.\n\n' +
        classificationMsg,
        ui.ButtonSet.OK
      );
    }

    return {
      ok: true,
      enabled: !currentlyEnabled,
      diagPresent: diagPresent,
      hasV23Classification: hasV230,
      hasV22Classification: hasV220,
      hasV21Classification: hasV210
    };
  }, { skipValidation: true, showSuccess: false });
}

/**
 * v1.2.0 NEW menu item: run completeness audit on demand for the
 * active page.
 *
 * v1.4.1: function body UNCHANGED. The on-demand audit displays
 * the FULL verifyAllColumnsComplete result.
 * v1.5.0: function body UNCHANGED; bottom-note narrative refreshed
 * to describe the three-way cascade detection (v2.2.0 / v2.1.0 /
 * v1.3.0-fallback) and scoring_errors INVERSE handling.
 */
function menuRunCompletenessAuditNow_() {
  return _invokeMenuActionDefensive_('Run Completeness Audit Now', function () {
    var ui = SpreadsheetApp.getUi();

    if (typeof verifyAllColumnsComplete !== 'function') {
      ui.alert(
        'Run Completeness Audit',
        'verifyAllColumnsComplete is not defined.\n\n' +
        'Deploy 99_Diag.gs v2.0.0 or later to enable this menu item.',
        ui.ButtonSet.OK
      );
      return { ok: false, error: 'diag_module_not_loaded' };
    }

    var sheet;
    try {
      sheet = SpreadsheetApp.getActiveSpreadsheet().getActiveSheet();
    } catch (e) {
      ui.alert(
        'Run Completeness Audit',
        'Could not determine active sheet. Please switch to a data ' +
        'page (Market_Leaders, Mutual_Funds, etc.) and try again.',
        ui.ButtonSet.OK
      );
      return { ok: false, error: 'no_active_sheet' };
    }

    var pageName = sheet.getName();
    var supportedPages = (typeof getSupportedPages === 'function')
      ? getSupportedPages()
      : [];

    if (supportedPages.length > 0 && supportedPages.indexOf(pageName) === -1) {
      var resp = ui.alert(
        'Run Completeness Audit',
        'Active sheet "' + pageName + '" is not a recognized data page.\n\n' +
        'Audit on Market_Leaders instead?',
        ui.ButtonSet.YES_NO
      );
      if (resp !== ui.Button.YES) {
        return { ok: true, action: 'cancelled' };
      }
      pageName = 'Market_Leaders';
    }

    var result;
    try {
      result = verifyAllColumnsComplete(pageName);
    } catch (e) {
      var msg = (e && e.message) ? e.message : String(e);
      ui.alert(
        'Run Completeness Audit — Error',
        'Audit threw on page "' + pageName + '":\n\n' + msg,
        ui.ButtonSet.OK
      );
      return { ok: false, error: msg };
    }

    if (!result || result.ok === false) {
      var resultErr = (result && result.error) ? result.error : 'unknown';
      ui.alert(
        'Run Completeness Audit',
        'Audit failed on page "' + pageName + '":\n\n' + resultErr,
        ui.ButtonSet.OK
      );
      return result || { ok: false, error: resultErr };
    }

    var lines = [];
    lines.push('Page: ' + result.page);
    lines.push('Total columns: ' + result.totalCols + ' / expected ' + result.expectedCols);
    lines.push('Total data rows: ' + result.totalRows);
    lines.push('Width delta: ' + result.widthDelta +
               (result.widthDelta === 0 ? ' (OK)' : ' (off by ' + result.widthDelta + ')'));
    lines.push('Problem columns: ' + result.problemColCount);
    lines.push('');

    if (result.problemColCount === 0 && result.widthDelta === 0) {
      lines.push('VERDICT: OK — all columns populated.');
    } else {
      lines.push('VERDICT: ATTENTION NEEDED');
      if (Array.isArray(result.problemCols) && result.problemCols.length > 0) {
        lines.push('');
        lines.push('First incomplete columns:');
        var first10 = result.problemCols.slice(0, 10);
        for (var i = 0; i < first10.length; i++) {
          var pc = first10[i];
          var name = (pc && pc.header) ? pc.header : '(unknown)';
          var blank = (pc && typeof pc.blank === 'number') ? pc.blank : '?';
          var pop = (pc && typeof pc.populated === 'number') ? pc.populated : '?';
          lines.push('  • ' + name + ': ' + blank + ' blank / ' + pop + ' populated');
        }
      }
    }

    lines.push('');
    lines.push('See "_Diag_Column_Completeness" sheet for full per-column report.');
    lines.push('');
    lines.push('Note: when audit-after-refresh is enabled, the trigger\'s ' +
               'WARN-log decision filters out expected informational blanks. ' +
               'v1.6.0 prefers 99_Diag v2.3.0 central classification ' +
               '(Candlestick + Scoring Errors + Block Reason + Warnings); ' +
               'falls back to v2.2.0/v2.1.0 or the local v1.6.0 filter ' +
               'when older 99_Diag deployments are present. This dialog ' +
               'shows the raw audit output including all categories.');

    ui.alert('Completeness Audit — ' + result.page, lines.join('\n'), ui.ButtonSet.OK);
    return result;
  }, { skipValidation: true, showSuccess: false });
}


/* =========================================================
 * v1.7.0 — Deployment verification helpers
 * ========================================================= */

function verifyAutoRefreshVersion_() {
  var checks = [];
  var pass = 0;
  var fail = 0;

  function check(label, ok, detail) {
    if (ok) pass++; else fail++;
    checks.push((ok ? 'PASS' : 'FAIL') + ' — ' + label + (detail ? ' (' + detail + ')' : ''));
  }

  check('SCRIPT_AUTOREFRESH_VERSION is 1.10.0', SCRIPT_AUTOREFRESH_VERSION === '1.10.0', 'actual=' + SCRIPT_AUTOREFRESH_VERSION);
  check('trigger handler name is tfbAutoRefreshTrigger_', TFB_TRIGGER_HANDLER_NAME_ === 'tfbAutoRefreshTrigger_');
  check('lock-timeout helper exists', typeof _isLockTimeoutError_ === 'function');
  check('manual-priority probe exists', typeof _autoRefreshManualPriorityProbe_ === 'function');
  check('manual-priority result detector exists', typeof _autoRefreshResultIsManualPriorityYield_ === 'function');
  check('Core v2.11.0 automatic lock wrapper loaded',
    typeof withAutomaticRefreshPriorityLock_ === 'function',
    typeof withAutomaticRefreshPriorityLock_ === 'function'
      ? 'automatic cockpit serialization active'
      : 'deploy 02_Core.gs v2.11.0');
  check('Core v2.11.0 yield point loaded',
    typeof tfbAutomaticYieldPoint_ === 'function',
    typeof tfbAutomaticYieldPoint_ === 'function'
      ? 'manual-priority preflight active'
      : 'deploy 02_Core.gs v2.11.0');
  check('auto-start stamp restore exists', typeof _restoreAutoStartLastRun_ === 'function');
  check('v2.3.0 investability-gate probe available or optional', true,
    typeof _investabilityGateFieldHeaders_ === 'function' ? '99_Diag v2.3.0 detected' : '99_Diag v2.3.0 probe not detected yet');
  check('local fallback treats Block Reason as expected blank', _isExpectedBlankTextHeader_('Block Reason') === true);
  check('local fallback treats Warnings as expected blank', _isExpectedBlankTextHeader_('Warnings') === true);
  check('local fallback excludes deterministic Final Action', _isExpectedBlankTextHeader_('Final Action') === false);
  check('cockpit redirect helper exists', typeof _kickoffDecisionCockpitRefresh_ === 'function');
  check('decision-owned detection helper exists', typeof _autoRefreshIsDecisionOwnedPage_ === 'function');
  check('Top_10_Investments detected as decision-owned', _autoRefreshIsDecisionOwnedPage_('Top_10_Investments') === true);
  check('Market_Leaders NOT decision-owned', _autoRefreshIsDecisionOwnedPage_('Market_Leaders') === false);
  check('cockpit refresher loaded (16_Decision_Top10.gs)', typeof refreshDecisionTop10 === 'function',
    typeof refreshDecisionTop10 === 'function' ? 'refreshDecisionTop10 present' : 'deploy 16_Decision_Top10.gs for scheduled cockpit refreshes');
  check('cockpit dispatch maps Top_10 -> refreshDecisionTop10', _autoRefreshCockpitRefresherNameFor_('Top_10_Investments') === 'refreshDecisionTop10');
  check('cockpit dispatch maps Portfolio_Decision -> refreshPortfolioDecision', _autoRefreshCockpitRefresherNameFor_('Portfolio_Decision') === 'refreshPortfolioDecision');
  check('Portfolio_Decision detected as decision-owned', _autoRefreshIsDecisionOwnedPage_('Portfolio_Decision') === true);
  check('portfolio cockpit refresher loaded (10_My_Portfolio.gs)', typeof refreshPortfolioDecision === 'function',
    typeof refreshPortfolioDecision === 'function' ? 'refreshPortfolioDecision present' : 'deploy 10_My_Portfolio.gs v1.5.0+ for scheduled Portfolio_Decision refreshes');
  check('cockpit dispatch maps Portfolio_Ledger -> refreshPortfolioLedger', _autoRefreshCockpitRefresherNameFor_('Portfolio_Ledger') === 'refreshPortfolioLedger');
  check('Portfolio_Ledger detected as decision-owned (batch-guard protected)', _autoRefreshIsDecisionOwnedPage_('Portfolio_Ledger') === true);
  check('ledger refresher loaded (21_Portfolio_Ledger.gs)', typeof refreshPortfolioLedger === 'function',
    typeof refreshPortfolioLedger === 'function' ? 'refreshPortfolioLedger present' : 'deploy 21_Portfolio_Ledger.gs v1.0.0 for scheduled ledger refreshes');

  Logger.log('=== verifyAutoRefreshVersion_ — v1.10.0 ===');
  Logger.log('Total checks: ' + checks.length + ' | PASS: ' + pass + ' | FAIL: ' + fail);
  Logger.log('---');
  for (var i = 0; i < checks.length; i++) Logger.log(checks[i]);
  Logger.log('---');

  return { ok: fail === 0, pass: pass, fail: fail, total: checks.length, checks: checks };
}

function verifyAutoRefreshVersion() {
  return verifyAutoRefreshVersion_();
}


/* =========================================================
 * v1.10.0 setup note
 * =========================================================
 *
 * Recommended Apps Script tab name: 13_AutoRefresh.gs.
 * Keeping the old 09_AutoRefresh.gs name is still functional.
 *
 * After pasting:
 *   1. Confirm 02_Core.gs v2.11.0 is already installed.
 *   2. Run verifyAutoRefreshVersion()
 *   3. Reload the spreadsheet, or run onOpen()
 *   4. From the menu, use Configuration → Show Auto-Refresh Status
 *   5. Install the trigger only if it is not already installed
 *
 * 4-HOUR DECISION-PAGE SCHEDULE (v1.7.0 + v1.8.0):
 *   Configuration → Configure Auto-Refresh Schedule →
 *     interval: 4
 *     pages:    My_Portfolio, Insights_Analysis, Top_10_Investments, Portfolio_Decision
 *   Keep the four instrument pages + Data_Dictionary OUT of this list —
 *   the scheduled GitHub sync (daily_sync.yml, every 4 hours) owns them,
 *   and duplicating them here doubles Yahoo request volume and walks the
 *   ~3,000-row Global_Markets sheet through hours of GAS batches.
 *
 * For the cleanest 115/118 audit logs, deploy 99_Diag.gs v2.3.0
 * before enabling Audit After Refresh.
 */