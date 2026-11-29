/**
 * 99_Diag.gs
 * Tadawul Tracker — Response-Shape Diagnostic + Manual Refresh + Completeness Audit
 * Version: 2.6.0
 *
 * v2.6.0 (2026-07-16) — COMPLETENESS AUDIT SEES THE EXPANDED UNIVERSE
 * --------------------------------------------------------------------------
 * WHY: verifyAllColumnsComplete defaulted maxRows to a hardcoded 1000, so
 * _auditAllRowsForCompleteness_ scanned rows 2..1001 only. After the 2026-07
 * universe expansion (Global_Markets 6,512 data rows, Mutual_Funds 4,496),
 * the 2,750 new GM symbols living at rows 3,763+ (and 3,427 new MF symbols
 * at rows 1,070+) were PERMANENTLY INVISIBLE to the post-refresh audit — the
 * rows most likely to carry gaps in their first days were exactly the rows
 * the green check never read. A check that cannot see cannot fail (the same
 * defect class as the 04_Format v2.17.0 FIX 2 finding).
 * FIX: the default now comes from _diagMaxRowsDefault_() — Script Property
 * TFB_DIAG_MAX_ROWS, clamped 100..20000, DEFAULT 8000 (covers the largest
 * page, 6,512, with headroom; ML/CFX are unaffected because rowsToScan is
 * already min(lastRow-1, maxRows)). An explicit optMaxRows argument from a
 * caller still wins, unchanged. Cost: the per-page audit read grows from
 * ~115k cells to at most ~920k on GM — a single ranged read once per
 * completed page refresh, well inside the execution budget; pages smaller
 * than the cap pay exactly what they paid before.
 * ROLLBACK: set Script Property TFB_DIAG_MAX_ROWS = 1000 to restore the
 * v2.5.0 sampling behavior exactly (no code path was removed).
 *
 * Aligned with current June 2026 Apps Script cascade:
 * - 00_Config.gs v1.12.6 (isDecisionOwnedPage_ authority)
 * - 03_Schema.gs v2.7.0
 * - 05_Refresh.gs v1.12.2
 * - 07_Global_Markets.gs v1.7.1
 * - 11_SpecialPages.gs v1.8.5
 * - 12_Diagnostics.gs v1.7.0
 * - 09_AutoRefresh.gs v1.6.0 (tab 13)
 * - 16_Decision_Top10.gs v1.0.1 (Top_10 cockpit owner)
 * - 99_Data_Audit.gs v1.4.1
 *
 * Current schema contract:
 * - Main investment pages = 115 columns
 * - Global_Markets = full 115-column investment page, not old Layout A / 46 columns
 * - My_Portfolio = 122 columns (115 + Option-A engine decision columns)
 * - Top_10_Investments = DECISION COCKPIT owned by 16_Decision_Top10.gs;
 *   all three modes here SKIP it (decision-owned guard). The legacy 118
 *   contract is kept in DIAG_KNOWN_PAGES_ only for graceful degradation
 *   when 00_Config v1.12.6 is not yet installed.
 * - Insights_Analysis remains a narrow 7-column special page
 * - Main-page final column is Warnings; Block Reason is an investability-gate field, not the final column.
 *
 * v2.5.0 MAIN CHANGES  (view-field contract realignment)
 * -------------------
 * 1. FIX: the view-field round-trip check now expects ONLY the view field
 *    that is actually a live sheet column — 'Upside %' (upside_pct). The four
 *    other view fields ('Fundamental View', 'Technical View', 'Risk View',
 *    'Value View') are still COMPUTED inside data_engine_v2 and remain in its
 *    LEGACY INSTRUMENT_CANONICAL_HEADERS, but the engine projects via the
 *    schema registry (Fix AE, engine v5.85.3+), whose canonical 115 does NOT
 *    include them — so they are never written to any page. Confirmed against
 *    the live Market_Leaders sheet (115 headers: 'Upside %' present; the four
 *    view headers absent). The stale 5-field expectation made _buildVerdict_'s
 *    PIPELINE-OK branch UNREACHABLE on every canonical page — it required
 *    sheetHas === 5, but the sheet can carry at most 1 of the 5 — so Modes 1
 *    and 2 always returned INVESTIGATION-NEEDED / mixed-signal on a healthy
 *    pipeline. _viewFieldKeys_ / _viewFieldHeaders_ are reduced to the single
 *    live field; _buildVerdict_ now gates on sheetHas === _viewFieldHeaders_()
 *    .length (currently 1) and reports the view count dynamically. If the four
 *    view columns are ever added back to the registry's canonical set, restore
 *    them in those two helpers and the threshold follows automatically.
 * 2. Headline tags + operator-facing version strings bumped 2.4.0 -> 2.5.0,
 *    and the "Aligned with" banner refreshed to the live cascade (05_Refresh
 *    v1.12.2, 11_SpecialPages v1.8.5, 16_Decision_Top10 v1.0.1, 99_Data_Audit
 *    v1.4.1). All 47 functions carried verbatim — no function added or removed;
 *    the decision-owned guard, completeness audit, and every stage tracker are
 *    unchanged.
 *
 * v2.4.0 MAIN CHANGES  (Plan v5.0 decision-wiring pass)
 * -------------------
 * 1. FIX: DIAG_KNOWN_PAGES_.My_Portfolio.expectedCols 115 -> 122. The page
 *    has been 122 columns since the Option-A widen (data_engine_v2 v5.80.0 /
 *    schema_registry v2.14.0 / 00_Config v1.12.3); the stale 115 produced a
 *    false widthDelta=7 on every My_Portfolio completeness audit and forced
 *    the WARN path in 09_AutoRefresh's post-refresh audit on a healthy page.
 * 2. DECISION-OWNED GUARD: diagnoseResponseShape, manualRefreshAndVerify,
 *    and verifyAllColumnsComplete now SKIP Top_10_Investments (and any page
 *    00_Config v1.12.6 isDecisionOwnedPage_ reports as decision-owned) with
 *    an INFO log pointing the operator to tfbDecisionDiagnostics
 *    (18_Decision_Diagnostics.gs). The cockpit has no 118-column contract,
 *    no canonical header row, and no /v1/advanced/sheet-rows backing — all
 *    three legacy modes produce garbage against it. The skip happens BEFORE
 *    any network call or sheet read. verifyAllColumnsComplete's skip result
 *    carries zeroed numeric fields (totalCols/totalRows/expectedCols/
 *    widthDelta/problemColCount = 0) so 09_AutoRefresh's audit consumer
 *    lands on its PASS/INFO path if it ever receives one.
 * 3. GRACEFUL DEGRADATION: when isDecisionOwnedPage_ is absent (00_Config
 *    pre-v1.12.6), behavior is byte-identical to v2.3.0 — Top_10 proceeds
 *    under the legacy 118 metadata.
 * 4. Everything else carried verbatim from v2.3.0 (45 functions unchanged;
 *    +2 guard helpers).
 *
 * v2.3.0 MAIN CHANGES
 * -------------------
 * 1. Updates DIAG_KNOWN_PAGES_ from old 106/109 + Global_Markets 46 Layout A to current 115/118 contract.
 * 2. Adds investability-gate tracking to response-shape diagnostics.
 * 3. Corrects Scoring v5.74 display headers to current canonical names.
 * 4. Updates _buildVerdict_ so PIPELINE-OK requires View + Insights + Scoring + Investability Gate round-trip.
 * 5. Fixes manual refresh diagnostic routing for the current 05_Refresh.gs options object.
 * 6. Keeps diagnostic output sheets unchanged: _Diag_Response_Shape and _Diag_Column_Completeness.
 *
 * Read-only against business pages. This file only writes diagnostic output tabs.
 */

'use strict';

/* =========================================================
 * Module-level constants
 * ========================================================= */

var DIAG_TAG_ = '[v2.5.0 RESPONSE-SHAPE]';
var DIAG_TAG_REFRESH_ = '[v2.5.0 MANUAL-REFRESH]';
var DIAG_TAG_COMPLETENESS_ = '[v2.5.0 COMPLETENESS]';

var DIAG_OUTPUT_SHEET_ = '_Diag_Response_Shape';
var DIAG_COMPLETENESS_SHEET_ = '_Diag_Column_Completeness';

// Hardcoded fallback used only when no Script Property and no helper
// is available. Logged when used so operators know to fix it.
var DIAG_DEFAULT_URL_ = 'https://tadawul-fast-bridge.onrender.com';

var DIAG_PAGE_DEFAULT_ = 'Global_Markets';

// Page metadata aligned with current 115/118 schema.
// layout='canonical' means full investment schema with Insights, Scoring,
// and Investability Gate fields. Global_Markets is now canonical too.
var DIAG_KNOWN_PAGES_ = Object.freeze({
  'Global_Markets':     { layout: 'canonical', expectedCols: 115, hasInsights: true  },
  'Insights_Analysis':  { layout: 'special',    expectedCols:   7, hasInsights: false },
  'Market_Leaders':     { layout: 'canonical', expectedCols: 115, hasInsights: true  },
  'Commodities_FX':     { layout: 'canonical', expectedCols: 115, hasInsights: true  },
  'Mutual_Funds':       { layout: 'canonical', expectedCols: 115, hasInsights: true  },
  'My_Portfolio':       { layout: 'canonical', expectedCols: 122, hasInsights: true  },  // v2.4.0: Option-A 122
  'Top_10_Investments': { layout: 'canonical', expectedCols: 118, hasInsights: true  }
});

/* =========================================================
 * v2.4.0 — DECISION-OWNED PAGE GUARD
 * Top_10_Investments is a decision cockpit rendered by
 * 16_Decision_Top10.gs; it has no canonical header row and no
 * /v1/advanced/sheet-rows backing, so the three legacy modes in
 * this file must not run against it. Authority: 00_Config v1.12.6
 * isDecisionOwnedPage_ (typeof-guarded; absent => legacy behavior).
 * ========================================================= */

function _diagIsDecisionOwnedPage_(pageName) {
  try {
    if (typeof isDecisionOwnedPage_ === 'function') {
      return isDecisionOwnedPage_(pageName) === true;
    }
  } catch (e) {
    // Config guard threw — treat as not decision-owned (legacy).
  }
  return false;
}

function _diagSkipDecisionOwned_(modeName, pageName) {
  var msg = pageName + ' is a decision cockpit (16_Decision_Top10.gs) — ' +
      modeName + ' does not apply. Use tfbDecisionDiagnostics ' +
      '(18_Decision_Diagnostics.gs) to verify the decision chain.';
  Logger.log('[v2.5.0 DECISION-GUARD] INFO skip: ' + msg);
  return msg;
}

/* =========================================================
 * Public entry points
 * ========================================================= */

/**
 * Mode 1: Response-shape diagnostic.
 * Runs the v1.0.0 4-stage diagnostic plus v2.0.0 Stage 5 full-
 * column scan. Tracks view fields and (on canonical pages) the 5
 * Wave 3 Insights fields.
 *
 * v2.1.0: Stage 5 classifies blanks into 3 buckets (manual /
 * best-effort / real). Decision Matrix blanks classified as Real.
 *
 * @param {string|string[]} [optSymbols]  Symbol(s) to test. Defaults
 *                                         to ['AAPL', 'TRV.US', 'BPOP.US'].
 * @param {string} [optPage]              Page name. Defaults to
 *                                         'Global_Markets'.
 * @returns {object}  Structured report
 */
function diagnoseResponseShape(optSymbols, optPage) {
  var symbols = _resolveDiagSymbols_(optSymbols);
  var pageRes = _resolveDiagPage_(optPage);

  if (!pageRes.ok) {
    Logger.log(DIAG_TAG_ + ' INVALID PAGE: ' + pageRes.error);
    return { ok: false, error: pageRes.error };
  }

  var page = pageRes.page;

  // v2.4.0: decision-owned pages are skipped BEFORE any network call.
  if (_diagIsDecisionOwnedPage_(page)) {
    return {
      ok: true,
      skipped: true,
      page: page,
      action: 'skipped_decision_owned',
      message: _diagSkipDecisionOwned_('diagnoseResponseShape', page)
    };
  }

  var hasInsights = pageRes.meta.hasInsights;

  Logger.log(DIAG_TAG_ + ' ============================================================');
  Logger.log(DIAG_TAG_ + ' Response shape diagnostic v2.5.0');
  Logger.log(DIAG_TAG_ + ' Target page: ' + page +
             ' (layout=' + pageRes.meta.layout +
             ' cols=' + pageRes.meta.expectedCols +
             ' hasInsights=' + hasInsights + ')');
  Logger.log(DIAG_TAG_ + ' Target symbols: ' + symbols.join(', '));
  Logger.log(DIAG_TAG_ + ' ============================================================');

  // --- Setup
  var setup = _resolveDiagSetup_();
  if (!setup.ok) {
    Logger.log(DIAG_TAG_ + ' SETUP FAILED: ' + setup.error);
    _writeDiagSheet_([{
      stage: 'SETUP',
      symbol: '',
      key: 'setup',
      value: 'ERROR: ' + setup.error
    }]);
    return { ok: false, error: setup.error };
  }

  Logger.log(DIAG_TAG_ + ' baseUrl=' + setup.baseUrl + ' (source: ' + setup.urlSource + ')');
  Logger.log(DIAG_TAG_ + ' tokenSource=' + setup.tokenSource);
  Logger.log(DIAG_TAG_ + ' Cold-start hint: backend may take up to 30s on first request');

  var endpoint = '/v1/advanced/sheet-rows';
  var fullUrl = setup.baseUrl.replace(/\/+$/, '') + endpoint;

  var sheetRows = []; // accumulated for the diag sheet
  var report = {
    ok: true,
    symbols: symbols,
    page: page,
    pageMeta: pageRes.meta,
    baseUrl: setup.baseUrl,
    endpoint: endpoint,
    paths: {}
  };

  // --- Test POST path
  Logger.log(DIAG_TAG_ + ' --------------------------------------------');
  Logger.log(DIAG_TAG_ + ' TESTING POST PATH');
  Logger.log(DIAG_TAG_ + ' --------------------------------------------');
  report.paths.POST = _testPath_('POST', fullUrl, setup.token, symbols, sheetRows, page, hasInsights);

  // --- Test GET path
  Logger.log(DIAG_TAG_ + ' --------------------------------------------');
  Logger.log(DIAG_TAG_ + ' TESTING GET PATH');
  Logger.log(DIAG_TAG_ + ' --------------------------------------------');
  report.paths.GET = _testPath_('GET', fullUrl, setup.token, symbols, sheetRows, page, hasInsights);

  // --- Stage 4: sheet-side comparison (single symbol — the first one)
  Logger.log(DIAG_TAG_ + ' --------------------------------------------');
  Logger.log(DIAG_TAG_ + ' STAGE 4: SHEET-SIDE COMPARISON (' + page + ')');
  Logger.log(DIAG_TAG_ + ' --------------------------------------------');
  var stage4 = _readSheetSnapshot_(symbols[0], sheetRows, page, hasInsights);
  report.sheetSnapshot = stage4;

  // --- Stage 5: full-column scan (v2.0.0; v2.1.0 adds classification)
  Logger.log(DIAG_TAG_ + ' --------------------------------------------');
  Logger.log(DIAG_TAG_ + ' STAGE 5: FULL-COLUMN SCAN (' + page + ')');
  Logger.log(DIAG_TAG_ + ' --------------------------------------------');
  var stage5 = _scanAllColumnsForSymbol_(symbols[0], sheetRows, page);
  report.fullColumnScan = stage5;

  // --- Build verdict
  var verdict = _buildVerdict_(report);
  Logger.log(DIAG_TAG_ + ' --------------------------------------------');
  Logger.log(DIAG_TAG_ + ' VERDICT: ' + verdict.label);
  Logger.log(DIAG_TAG_ + ' Diagnosis: ' + verdict.diagnosis);
  Logger.log(DIAG_TAG_ + ' --------------------------------------------');

  report.verdict = verdict;

  // Write diag sheet
  sheetRows.unshift({
    stage: 'VERDICT',
    symbol: '',
    key: 'verdict',
    value: verdict.label + ' — ' + verdict.diagnosis
  });
  sheetRows.unshift({
    stage: 'CONTEXT',
    symbol: '',
    key: 'page',
    value: page + ' (layout=' + pageRes.meta.layout +
           ' cols=' + pageRes.meta.expectedCols +
           ' hasInsights=' + hasInsights + ')'
  });
  _writeDiagSheet_(sheetRows);

  Logger.log(DIAG_TAG_ + ' ============================================================');
  Logger.log(DIAG_TAG_ + ' DONE — see "' + DIAG_OUTPUT_SHEET_ + '" sheet for full output');
  Logger.log(DIAG_TAG_ + ' ============================================================');

  return report;
}

/**
 * Mode 2: Manual refresh + verify.
 * Triggers a fresh refresh through the project's refresh chain,
 * then runs diagnoseResponseShape to verify the round-trip.
 *
 * v2.1.0: function body UNCHANGED from v2.0.0. Benefits from
 * upstream Stage 5 classification improvements automatically
 * via diagnoseResponseShape.
 *
 * Refresh entry-point detection (best-effort, in priority order):
 *   1. refreshPage_(page, symbols)
 *   2. refreshPageWithSymbols_(page, symbols)
 *   3. refresh<PageCamelCase>(symbols)  (e.g. refreshGlobalMarkets)
 *
 * @param {string|string[]} [optSymbols]  Symbol(s) to refresh.
 * @param {string} [optPage]              Page name. Defaults to
 *                                         'Global_Markets'.
 * @returns {object}  Combined report { ok, refreshResult, diagReport }
 */
function manualRefreshAndVerify(optSymbols, optPage) {
  var symbols = _resolveDiagSymbols_(optSymbols);
  var pageRes = _resolveDiagPage_(optPage);

  Logger.log(DIAG_TAG_REFRESH_ + ' ============================================================');
  Logger.log(DIAG_TAG_REFRESH_ + ' Manual refresh & verify v2.5.0');
  Logger.log(DIAG_TAG_REFRESH_ + ' ============================================================');

  if (!pageRes.ok) {
    Logger.log(DIAG_TAG_REFRESH_ + ' INVALID PAGE: ' + pageRes.error);
    return { ok: false, error: pageRes.error };
  }

  var page = pageRes.page;

  // v2.4.0: decision-owned pages are skipped BEFORE any refresh attempt.
  if (_diagIsDecisionOwnedPage_(page)) {
    return {
      ok: true,
      skipped: true,
      page: page,
      symbols: symbols,
      action: 'skipped_decision_owned',
      message: _diagSkipDecisionOwned_('manualRefreshAndVerify', page),
      refreshResult: null,
      diagReport: null
    };
  }

  Logger.log(DIAG_TAG_REFRESH_ + ' Page: ' + page);
  Logger.log(DIAG_TAG_REFRESH_ + ' Symbols: ' + symbols.join(', '));

  // Step 1: Trigger refresh
  Logger.log(DIAG_TAG_REFRESH_ + ' Step 1/2: Triggering refresh...');
  var t0 = new Date().getTime();
  var refreshResult = _triggerPageRefresh_(page, symbols);
  var refreshMs = new Date().getTime() - t0;

  if (!refreshResult.ok) {
    Logger.log(DIAG_TAG_REFRESH_ + ' REFRESH FAILED: ' + refreshResult.error);
    if (refreshResult.attempts && refreshResult.attempts.length) {
      Logger.log(DIAG_TAG_REFRESH_ + ' Attempts (in order):');
      refreshResult.attempts.forEach(function (a) {
        Logger.log(DIAG_TAG_REFRESH_ + '   - ' + a);
      });
    }
    Logger.log(DIAG_TAG_REFRESH_ + ' Hint: ensure 05_Refresh.gs exposes one of:');
    Logger.log(DIAG_TAG_REFRESH_ + '   refreshPage_(page, symbols)');
    Logger.log(DIAG_TAG_REFRESH_ + '   refreshPageWithSymbols_(page, symbols)');
    Logger.log(DIAG_TAG_REFRESH_ + '   refresh<PageCamelCase>(symbols)');
    return {
      ok: false,
      page: page,
      symbols: symbols,
      refreshResult: refreshResult,
      diagReport: null,
      refreshMs: refreshMs
    };
  }

  Logger.log(DIAG_TAG_REFRESH_ + ' Refresh OK in ' + refreshMs + 'ms (via: ' + refreshResult.via + ')');

  // Step 2: Run diagnose
  Logger.log(DIAG_TAG_REFRESH_ + ' Step 2/2: Running response-shape diagnostic...');
  var diagReport;
  try {
    diagReport = diagnoseResponseShape(symbols, page);
  } catch (diagErr) {
    var em = diagErr && diagErr.message ? diagErr.message : String(diagErr);
    Logger.log(DIAG_TAG_REFRESH_ + ' DIAG THREW: ' + em);
    return {
      ok: false,
      page: page,
      symbols: symbols,
      refreshResult: refreshResult,
      diagReport: { ok: false, error: em },
      refreshMs: refreshMs
    };
  }

  var combinedOk = refreshResult.ok &&
    diagReport && diagReport.ok &&
    diagReport.verdict &&
    diagReport.verdict.label === 'PIPELINE-OK';

  Logger.log(DIAG_TAG_REFRESH_ + ' ============================================================');
  Logger.log(DIAG_TAG_REFRESH_ + ' COMBINED RESULT: ' + (combinedOk ? 'OK' : 'NEEDS-INVESTIGATION'));
  Logger.log(DIAG_TAG_REFRESH_ + '   refresh:  ' + (refreshResult.ok ? 'OK via ' + refreshResult.via : 'FAILED'));
  if (diagReport && diagReport.verdict) {
    Logger.log(DIAG_TAG_REFRESH_ + '   diagnose: ' + diagReport.verdict.label);
  }
  Logger.log(DIAG_TAG_REFRESH_ + ' ============================================================');

  return {
    ok: combinedOk,
    page: page,
    symbols: symbols,
    refreshResult: refreshResult,
    diagReport: diagReport,
    refreshMs: refreshMs
  };
}

/**
 * Mode 3: All-columns completeness audit.
 * Scans every data row in the target page sheet and reports
 * per-column completeness: total rows, populated count, blank
 * count, populated %.
 *
 * v2.1.0: blank columns are CLASSIFIED into 3 buckets:
 *   - Manual         from getPreserveManualColumns() (v2.0.0)
 *   - Best-Effort    Candlestick fields — engine-null is correct
 *                    (v2.1.0 NEW)
 *   - Real           everything else, including Decision Matrix
 *                    (v2.1.0 NEW)
 *
 * Designed for post-auto-refresh verification — 09_AutoRefresh
 * v1.3.0 already calls this on completion. v1.3.0's consumer
 * iterates result.problemCols and applies its own Candlestick
 * filter; v2.1.0's centralised classification makes that local
 * filter redundant (a future AutoRefresh v1.4.0 may consume
 * result.realBlanks directly and remove its filter).
 *
 * Return shape (v2.1.0):
 *   - ok                       boolean
 *   - page                     string
 *   - pageMeta                 object  (from DIAG_KNOWN_PAGES_)
 *   - totalCols                number  (in sheet)
 *   - totalRows                number  (scanned)
 *   - expectedCols             number  (from DIAG_KNOWN_PAGES_)
 *   - widthDelta               number  (sheet - expected)
 *   - problemColCount          number  (v2.0.0; ALL blank cols)
 *   - problemCols              array   (v2.0.0; preserved)
 *   - bestEffortColCount       number  (v2.1.0 NEW)
 *   - bestEffortBlanks         array   (v2.1.0 NEW; Candlestick)
 *   - realBlankColCount        number  (v2.1.0 NEW; the
 *                                       should-WARN count)
 *   - realBlanks               array   (v2.1.0 NEW)
 *   - colStats                 array   (v2.0.0)
 *
 * Each problemCol entry now carries:
 *   - isManual       (v2.0.0)
 *   - isBestEffort   (v2.1.0 NEW)
 *
 * @param {string} [optPage]      Page name. Defaults to 'Global_Markets'.
 * @param {number} [optMaxRows]   Cap on data rows to scan (default 1000).
 * @returns {object}  Audit report
 */
function _diagMaxRowsDefault_() {
  /* v2.6.0: default row-scan depth for the completeness audit. Script
   * Property TFB_DIAG_MAX_ROWS overrides; clamped 100..20000; unset /
   * blank / unparsable -> 8000 (sized above the 2026-07 expanded
   * Global_Markets, 6,512 data rows, with headroom). Set 1000 to restore
   * the v2.5.0 sampling depth exactly. */
  try {
    var v = PropertiesService.getScriptProperties().getProperty('TFB_DIAG_MAX_ROWS');
    if (v === null || v === undefined || String(v).trim() === '') return 8000;
    var n = parseInt(String(v).trim(), 10);
    if (isNaN(n)) return 8000;
    return Math.max(100, Math.min(n, 20000));
  } catch (e) {
    return 8000;
  }
}

function verifyAllColumnsComplete(optPage, optMaxRows) {
  var pageRes = _resolveDiagPage_(optPage);
  var maxRows = optMaxRows && optMaxRows > 0 ? optMaxRows : _diagMaxRowsDefault_();

  Logger.log(DIAG_TAG_COMPLETENESS_ + ' ============================================================');
  Logger.log(DIAG_TAG_COMPLETENESS_ + ' All-columns completeness audit v2.5.0');
  Logger.log(DIAG_TAG_COMPLETENESS_ + ' ============================================================');

  if (!pageRes.ok) {
    Logger.log(DIAG_TAG_COMPLETENESS_ + ' INVALID PAGE: ' + pageRes.error);
    return { ok: false, error: pageRes.error };
  }

  var page = pageRes.page;

  // v2.4.0: decision-owned pages are skipped BEFORE any sheet read.
  // Zeroed numeric fields keep 09_AutoRefresh's audit consumer on its
  // PASS/INFO fallback path (no centralised contract, empty problemCols).
  if (_diagIsDecisionOwnedPage_(page)) {
    return {
      ok: true,
      skipped: true,
      page: page,
      action: 'skipped_decision_owned',
      message: _diagSkipDecisionOwned_('verifyAllColumnsComplete', page),
      totalCols: 0,
      totalRows: 0,
      expectedCols: 0,
      widthDelta: 0,
      problemColCount: 0
    };
  }

  Logger.log(DIAG_TAG_COMPLETENESS_ + ' Page: ' + page +
             ' (layout=' + pageRes.meta.layout +
             ' expectedCols=' + pageRes.meta.expectedCols +
             ' hasInsights=' + pageRes.meta.hasInsights + ')');
  Logger.log(DIAG_TAG_COMPLETENESS_ + ' Max rows to scan: ' + maxRows);

  var audit;
  try {
    audit = _auditAllRowsForCompleteness_(page, maxRows);
  } catch (e) {
    var em = e && e.message ? e.message : String(e);
    Logger.log(DIAG_TAG_COMPLETENESS_ + ' AUDIT FAILED: ' + em);
    return { ok: false, error: em };
  }

  if (!audit.ok) {
    Logger.log(DIAG_TAG_COMPLETENESS_ + ' AUDIT FAILED: ' + audit.error);
    return audit;
  }

  // Width sanity check vs expected
  var widthDelta = audit.totalCols - pageRes.meta.expectedCols;
  Logger.log(DIAG_TAG_COMPLETENESS_ + ' Total columns in sheet: ' + audit.totalCols +
             ' (expected ' + pageRes.meta.expectedCols + ', delta ' + widthDelta + ')');
  Logger.log(DIAG_TAG_COMPLETENESS_ + ' Total rows scanned: ' + audit.totalRows);

  // ─────────────────────────────────────────────────────────
  // v2.1.0: 3-way classification of problem columns
  //
  // Manual:       isManual=true (set by _auditAllRowsForCompleteness_
  //                via getPreserveManualColumns)
  // Best-Effort:  isBestEffort=true (Candlestick fields)
  // Real:         everything else
  //
  // Each colStat entry receives an isBestEffort flag. problemCols
  // is the filtered list (blank > 0 AND header != ''), preserving
  // v2.0.0 contract. realBlanks / bestEffortBlanks are derived
  // partitions.
  // ─────────────────────────────────────────────────────────

  for (var ci = 0; ci < audit.colStats.length; ci++) {
    var cs = audit.colStats[ci];
    cs.isBestEffort = _isExpectedBlankHeader_(cs.header);  // v2.2.0: Candlestick OR scoring_errors
  }

  var problemCols = audit.colStats.filter(function (c) {
    return c.blank > 0 && c.header && c.header !== '';
  });
  problemCols.sort(function (a, b) { return b.blank - a.blank; });

  // v2.1.0: partition problemCols into the 3 classes
  var bestEffortBlanks = [];
  var realBlanks = [];
  var manualBlankCount = 0;

  for (var pi = 0; pi < problemCols.length; pi++) {
    var pc = problemCols[pi];
    if (pc.isManual) {
      manualBlankCount++;
    } else if (pc.isBestEffort) {
      bestEffortBlanks.push(pc);
    } else {
      realBlanks.push(pc);
    }
  }

  var bestEffortColCount = bestEffortBlanks.length;
  var realBlankColCount = realBlanks.length;

  Logger.log(DIAG_TAG_COMPLETENESS_ + ' Columns with at least one blank cell: ' +
             problemCols.length + ' of ' + audit.totalCols);
  Logger.log(DIAG_TAG_COMPLETENESS_ + '   Classification: real=' + realBlankColCount +
             ' bestEffort=' + bestEffortColCount +
             ' manual=' + manualBlankCount);

  if (realBlankColCount === 0 && bestEffortColCount === 0 && manualBlankCount === 0) {
    Logger.log(DIAG_TAG_COMPLETENESS_ + ' RESULT: COMPLETE — every column has full coverage on every row.');
  } else if (realBlankColCount === 0) {
    Logger.log(DIAG_TAG_COMPLETENESS_ + ' RESULT: COMPLETE-WITH-INFORMATIONAL — no real problems' +
               ' (best-effort and manual blanks are expected).');
  } else {
    Logger.log(DIAG_TAG_COMPLETENESS_ + ' RESULT: ' + realBlankColCount +
               ' REAL problem column(s) need investigation.');
    Logger.log(DIAG_TAG_COMPLETENESS_ + ' Worst-offender real columns (top 10 by blank count):');
    realBlanks.slice(0, 10).forEach(function (c) {
      Logger.log(DIAG_TAG_COMPLETENESS_ +
        '   "' + c.header + '" col=' + c.colIndex +
        ' populated=' + c.populated + '/' + c.total +
        ' (' + c.pct.toFixed(1) + '%) blank=' + c.blank);
    });

    if (bestEffortColCount > 0) {
      Logger.log(DIAG_TAG_COMPLETENESS_ + ' Best-effort blank columns ' +
                 '(Candlestick engine-null + scoring_errors INVERSE — ' +
                 'these are informational, not concerning):');
      bestEffortBlanks.slice(0, 5).forEach(function (c) {
        Logger.log(DIAG_TAG_COMPLETENESS_ +
          '   "' + c.header + '" col=' + c.colIndex +
          ' populated=' + c.populated + '/' + c.total +
          ' (' + c.pct.toFixed(1) + '%) blank=' + c.blank);
      });
    }
  }

  // Manual columns are expected to be partly blank — flag them as informational
  var manualNote = '';
  try {
    if (typeof getPreserveManualColumns === 'function') {
      var manuals = getPreserveManualColumns(page) || [];
      if (manuals.length > 0) {
        manualNote = 'Manual cols (expected partly blank): ' + manuals.join(', ');
        Logger.log(DIAG_TAG_COMPLETENESS_ + ' ' + manualNote);
      }
    }
  } catch (e) {
    // optional helper, ignore
  }

  // Write completeness sheet (v2.1.0 8-column schema with Class)
  _writeCompletenessSheet_(page, audit.colStats, {
    totalRows: audit.totalRows,
    totalCols: audit.totalCols,
    expectedCols: pageRes.meta.expectedCols,
    widthDelta: widthDelta,
    problemColCount: problemCols.length,
    realBlankColCount: realBlankColCount,
    bestEffortColCount: bestEffortColCount,
    manualBlankCount: manualBlankCount,
    manualNote: manualNote
  });

  Logger.log(DIAG_TAG_COMPLETENESS_ + ' ============================================================');
  Logger.log(DIAG_TAG_COMPLETENESS_ + ' DONE — see "' + DIAG_COMPLETENESS_SHEET_ +
             '" sheet for sortable per-column report');
  Logger.log(DIAG_TAG_COMPLETENESS_ + ' ============================================================');

  return {
    ok: true,
    page: page,
    pageMeta: pageRes.meta,
    totalCols: audit.totalCols,
    totalRows: audit.totalRows,
    expectedCols: pageRes.meta.expectedCols,
    widthDelta: widthDelta,
    // v2.0.0 backward-compat fields (preserved unchanged)
    problemColCount: problemCols.length,
    problemCols: problemCols,
    colStats: audit.colStats,
    // v2.1.0 NEW classification fields
    realBlankColCount: realBlankColCount,
    realBlanks: realBlanks,
    bestEffortColCount: bestEffortColCount,
    bestEffortBlanks: bestEffortBlanks,
    manualBlankColCount: manualBlankCount
  };
}

/* =========================================================
 * Setup helpers
 * (v2.0.0 — PRESERVED byte-identical in v2.1.0)
 * ========================================================= */

function _resolveDiagSymbols_(optSymbols) {
  if (Array.isArray(optSymbols) && optSymbols.length > 0) {
    return optSymbols.map(function (s) { return String(s).trim().toUpperCase(); })
                     .filter(function (s) { return !!s; });
  }
  if (typeof optSymbols === 'string' && optSymbols.trim()) {
    return [String(optSymbols).trim().toUpperCase()];
  }
  return ['AAPL', 'TRV.US', 'BPOP.US'];
}

/**
 * v2.0.0 — validates the page parameter and returns its metadata.
 * Returns { ok, page, meta, error }.
 *
 * v2.1.0: function body UNCHANGED. The DIAG_KNOWN_PAGES_ constant
 * was updated above to v2.8.0 expectedCols, so this helper
 * automatically returns the new metadata.
 */
function _resolveDiagPage_(optPage) {
  var page = (typeof optPage === 'string' && optPage.trim())
    ? optPage.trim()
    : DIAG_PAGE_DEFAULT_;

  if (!Object.prototype.hasOwnProperty.call(DIAG_KNOWN_PAGES_, page)) {
    var known = Object.keys(DIAG_KNOWN_PAGES_).join(', ');
    return {
      ok: false,
      page: page,
      meta: null,
      error: 'Unknown page "' + page + '". Known pages: ' + known
    };
  }

  return {
    ok: true,
    page: page,
    meta: DIAG_KNOWN_PAGES_[page]
  };
}

/**
 * Resolves base URL and token from project setup. Tries multiple
 * sources in priority order, logs which one was used.
 *
 * v2.1.0: function body UNCHANGED.
 */
function _resolveDiagSetup_() {
  // --- Resolve base URL
  var baseUrl = '';
  var urlSource = '';

  // Strategy 1: Script Property TFB_BASE_URL
  try {
    var prop = PropertiesService.getScriptProperties().getProperty('TFB_BASE_URL');
    if (prop && prop.trim()) {
      baseUrl = prop.trim();
      urlSource = 'Script Property TFB_BASE_URL';
    }
  } catch (e) {
    // Properties service unavailable — continue to next strategy
  }

  // Strategy 2: getBaseUrl_ helper from 02_Core
  if (!baseUrl && typeof getBaseUrl_ === 'function') {
    try {
      var resolved = getBaseUrl_();
      if (resolved && String(resolved).trim()) {
        baseUrl = String(resolved).trim();
        urlSource = 'getBaseUrl_() helper';
      }
    } catch (e) {
      // Helper threw — continue
    }
  }

  // Strategy 2b: getBaseUrl public helper
  if (!baseUrl && typeof getBaseUrl === 'function') {
    try {
      var resolved2 = getBaseUrl();
      if (resolved2 && String(resolved2).trim()) {
        baseUrl = String(resolved2).trim();
        urlSource = 'getBaseUrl() helper';
      }
    } catch (e) {
      // continue
    }
  }

  // Strategy 3: APP_INFO.BASE_URL or similar Config exports
  if (!baseUrl && typeof APP_INFO !== 'undefined' && APP_INFO &&
      APP_INFO.BASE_URL) {
    baseUrl = String(APP_INFO.BASE_URL).trim();
    urlSource = 'APP_INFO.BASE_URL';
  }

  // Strategy 4: Hardcoded fallback (logs a warning)
  if (!baseUrl) {
    baseUrl = DIAG_DEFAULT_URL_;
    urlSource = 'HARDCODED DEFAULT (fix Script Property TFB_BASE_URL)';
  }

  // --- Resolve token
  var token = '';
  var tokenSource = '';

  // Strategy 1: getApiToken_ (private, project convention)
  if (typeof getApiToken_ === 'function') {
    try {
      var t1 = getApiToken_();
      if (t1) { token = t1; tokenSource = 'getApiToken_()'; }
    } catch (e) {
      // continue
    }
  }

  // Strategy 2: getApiToken (public)
  if (!token && typeof getApiToken === 'function') {
    try {
      var t2 = getApiToken();
      if (t2) { token = t2; tokenSource = 'getApiToken()'; }
    } catch (e) {
      // continue
    }
  }

  // Strategy 3: Script Property TFB_TOKEN
  if (!token) {
    try {
      var t3 = PropertiesService.getScriptProperties().getProperty('TFB_TOKEN');
      if (t3) { token = t3; tokenSource = 'Script Property TFB_TOKEN'; }
    } catch (e) {
      // continue
    }
  }

  if (!token) {
    return {
      ok: false,
      error: 'No API token available. Set Script Property TFB_TOKEN, ' +
             'or ensure 02_Core.gs getApiToken_() is loaded.'
    };
  }

  return {
    ok: true,
    baseUrl: baseUrl,
    urlSource: urlSource,
    token: token,
    tokenSource: tokenSource
  };
}

/* =========================================================
 * Path testing
 * (v2.0.0 — PRESERVED byte-identical in v2.1.0)
 * ========================================================= */

/**
 * v2.0.0 — extended with page and hasInsights parameters.
 * v1.0.0 behavior preserved when page='Global_Markets', hasInsights=false.
 * v2.1.0: function body UNCHANGED.
 */
function _testPath_(method, fullUrl, token, symbols, sheetRowsAccum, page, hasInsights) {
  page = page || DIAG_PAGE_DEFAULT_;

  var pathReport = {
    method: method,
    page: page,
    httpCode: 0,
    error: null,
    stages: {}
  };

  var payload = {
    page: page,
    sheet: page,
    symbols: symbols,
    limit: symbols.length,
    schema_check_mode: 'min'
  };

  var requestUrl = fullUrl;
  var options = {
    method: method.toLowerCase(),
    headers: {
      'X-APP-TOKEN': token,
      'Authorization': 'Bearer ' + token,
      'X-API-Key': token
    },
    muteHttpExceptions: true
  };

  if (method === 'POST') {
    options.contentType = 'application/json';
    options.payload = JSON.stringify(payload);
  } else {
    // GET: encode symbols and other params as query string
    var params = [];
    params.push('page=' + encodeURIComponent(payload.page));
    params.push('sheet=' + encodeURIComponent(payload.sheet));
    params.push('symbols=' + encodeURIComponent(payload.symbols.join(',')));
    params.push('limit=' + payload.limit);
    params.push('schema_check_mode=' + payload.schema_check_mode);
    requestUrl = fullUrl + '?' + params.join('&');
  }

  Logger.log(DIAG_TAG_ + ' ' + method + ' ' + requestUrl.substring(0, 150));

  var resp;
  try {
    resp = UrlFetchApp.fetch(requestUrl, options);
  } catch (fetchErr) {
    var errMsg = fetchErr && fetchErr.message ? fetchErr.message : String(fetchErr);
    Logger.log(DIAG_TAG_ + ' FETCH ERROR: ' + errMsg);
    pathReport.error = errMsg;
    sheetRowsAccum.push({
      stage: method + ':error',
      symbol: '',
      key: 'fetch_error',
      value: errMsg
    });
    return pathReport;
  }

  var code = resp.getResponseCode();
  pathReport.httpCode = code;
  Logger.log(DIAG_TAG_ + ' HTTP ' + code);
  sheetRowsAccum.push({
    stage: method + ':http',
    symbol: '',
    key: 'status_code',
    value: String(code)
  });

  if (code !== 200) {
    var bodyExcerpt = resp.getContentText().substring(0, 500);
    Logger.log(DIAG_TAG_ + ' body excerpt: ' + bodyExcerpt);
    sheetRowsAccum.push({
      stage: method + ':error',
      symbol: '',
      key: 'body_excerpt',
      value: bodyExcerpt
    });
    pathReport.error = 'HTTP ' + code;
    return pathReport;
  }

  // --- Parse JSON
  var raw;
  try {
    raw = JSON.parse(resp.getContentText());
  } catch (parseErr) {
    var pErrMsg = parseErr && parseErr.message ? parseErr.message : String(parseErr);
    Logger.log(DIAG_TAG_ + ' JSON PARSE ERROR: ' + pErrMsg);
    pathReport.error = 'JSON parse: ' + pErrMsg;
    sheetRowsAccum.push({
      stage: method + ':error',
      symbol: '',
      key: 'json_parse_error',
      value: pErrMsg
    });
    return pathReport;
  }

  // --- Stage 1: Raw response inspection
  pathReport.stages.stage1 = _inspectStage1_(method, raw, sheetRowsAccum, hasInsights);

  // --- Stage 2: After unwrapPayload_
  pathReport.stages.stage2 = _inspectStage2_(method, raw, sheetRowsAccum);

  // --- Stage 3: After normalizeTablePayload_
  pathReport.stages.stage3 = _inspectStage3_(method, raw, symbols[0], sheetRowsAccum, hasInsights);

  return pathReport;
}

/**
 * Stage 1: Raw response. What the backend actually sent before any
 * Apps Script processing.
 *
 * v2.0.0 — also tracks the 5 Insights fields when hasInsights=true.
 * v2.1.0: function body UNCHANGED. Decision Matrix Stage-level
 * tracking deferred — Stage 5 full-column scan covers DM via
 * 3-way classification (DM blanks classified as Real).
 *
 * v2.2.0: extended to ALSO track the 7 Scoring v5.74 fields when
 * hasInsights=true. Parallel pattern to Insights tracking — new
 * return fields rowsScoringV574Values and rowObjectsScoringV574Values.
 */
function _inspectStage1_(method, raw, sheetRowsAccum, hasInsights) {
  Logger.log(DIAG_TAG_ + ' --- STAGE 1: RAW RESPONSE (' + method + ') ---');

  var topLevelKeys = Object.keys(raw).slice(0, 30);
  Logger.log(DIAG_TAG_ + ' top-level keys: ' + topLevelKeys.join(', '));
  sheetRowsAccum.push({ stage: method + ':stage1', symbol: '', key: 'top_level_keys', value: topLevelKeys.join(', ') });

  Logger.log(DIAG_TAG_ + ' version: ' + raw.version);
  Logger.log(DIAG_TAG_ + ' status: ' + raw.status);

  var responseKeys = raw.keys || raw.fields || raw.columns || [];
  Logger.log(DIAG_TAG_ + ' schema keys (length=' + responseKeys.length + ')');
  sheetRowsAccum.push({ stage: method + ':stage1', symbol: '', key: 'schema_keys_count', value: String(responseKeys.length) });

  var viewKeys = _viewFieldKeys_();
  var keyPositions = {};
  viewKeys.forEach(function (k) {
    var idx = responseKeys.indexOf(k);
    keyPositions[k] = idx;
    sheetRowsAccum.push({ stage: method + ':stage1:keys', symbol: '', key: k, value: 'indexOf=' + idx });
  });

  var insightsKeys = hasInsights ? _insightsFieldKeys_() : [];
  var insightsKeyPositions = {};
  insightsKeys.forEach(function (k) {
    var idx = responseKeys.indexOf(k);
    insightsKeyPositions[k] = idx;
    sheetRowsAccum.push({ stage: method + ':stage1:keys', symbol: '', key: k, value: 'indexOf=' + idx + ' (Insights)' });
  });

  var scoringV574Keys = hasInsights ? _scoringV574FieldKeys_() : [];
  var scoringV574KeyPositions = {};
  scoringV574Keys.forEach(function (k) {
    var idx = responseKeys.indexOf(k);
    scoringV574KeyPositions[k] = idx;
    sheetRowsAccum.push({ stage: method + ':stage1:keys', symbol: '', key: k, value: 'indexOf=' + idx + ' (Scoring)' });
  });

  var gateKeys = hasInsights ? _investabilityGateFieldKeys_() : [];
  var gateKeyPositions = {};
  gateKeys.forEach(function (k) {
    var idx = responseKeys.indexOf(k);
    gateKeyPositions[k] = idx;
    sheetRowsAccum.push({ stage: method + ':stage1:keys', symbol: '', key: k, value: 'indexOf=' + idx + ' (Investability Gate)' });
  });

  var rows = raw.rows || [];
  Logger.log(DIAG_TAG_ + ' rows.length: ' + rows.length);

  var rowsViewValues = {};
  var rowsInsightsValues = {};
  var rowsScoringV574Values = {};
  var rowsInvestabilityGateValues = {};

  if (Array.isArray(rows[0])) {
    Logger.log(DIAG_TAG_ + ' rows[0] is array, length=' + rows[0].length);
    viewKeys.forEach(function (k) {
      var idx = keyPositions[k];
      var v = idx >= 0 ? rows[0][idx] : undefined;
      rowsViewValues[k] = v;
      sheetRowsAccum.push({ stage: method + ':stage1:rows[0]', symbol: '', key: k, value: JSON.stringify(v) });
    });
    insightsKeys.forEach(function (k) {
      var idx = insightsKeyPositions[k];
      var v = idx >= 0 ? rows[0][idx] : undefined;
      rowsInsightsValues[k] = v;
      sheetRowsAccum.push({ stage: method + ':stage1:rows[0]', symbol: '', key: k, value: JSON.stringify(v) + ' (Insights)' });
    });
    scoringV574Keys.forEach(function (k) {
      var idx = scoringV574KeyPositions[k];
      var v = idx >= 0 ? rows[0][idx] : undefined;
      rowsScoringV574Values[k] = v;
      sheetRowsAccum.push({ stage: method + ':stage1:rows[0]', symbol: '', key: k, value: JSON.stringify(v) + ' (Scoring)' });
    });
    gateKeys.forEach(function (k) {
      var idx = gateKeyPositions[k];
      var v = idx >= 0 ? rows[0][idx] : undefined;
      rowsInvestabilityGateValues[k] = v;
      sheetRowsAccum.push({ stage: method + ':stage1:rows[0]', symbol: '', key: k, value: JSON.stringify(v) + ' (Investability Gate)' });
    });
  }

  var rowObjs = raw.row_objects || [];
  Logger.log(DIAG_TAG_ + ' row_objects.length: ' + rowObjs.length);
  var roViewValues = {};
  var roInsightsValues = {};
  var roScoringV574Values = {};
  var roInvestabilityGateValues = {};

  if (rowObjs.length > 0) {
    var ro = rowObjs[0];
    sheetRowsAccum.push({ stage: method + ':stage1:row_objects[0]', symbol: ro.symbol || '', key: 'symbol', value: JSON.stringify(ro.symbol) });
    viewKeys.forEach(function (k) {
      var v = ro[k];
      roViewValues[k] = v;
      sheetRowsAccum.push({ stage: method + ':stage1:row_objects[0]', symbol: ro.symbol || '', key: k, value: JSON.stringify(v) });
    });
    insightsKeys.forEach(function (k) {
      var v = ro[k];
      roInsightsValues[k] = v;
      sheetRowsAccum.push({ stage: method + ':stage1:row_objects[0]', symbol: ro.symbol || '', key: k, value: JSON.stringify(v) + ' (Insights)' });
    });
    scoringV574Keys.forEach(function (k) {
      var v = ro[k];
      roScoringV574Values[k] = v;
      sheetRowsAccum.push({ stage: method + ':stage1:row_objects[0]', symbol: ro.symbol || '', key: k, value: JSON.stringify(v) + ' (Scoring)' });
    });
    gateKeys.forEach(function (k) {
      var v = ro[k];
      roInvestabilityGateValues[k] = v;
      sheetRowsAccum.push({ stage: method + ':stage1:row_objects[0]', symbol: ro.symbol || '', key: k, value: JSON.stringify(v) + ' (Investability Gate)' });
    });
  }

  return {
    topLevelKeys: topLevelKeys,
    schemaKeysCount: responseKeys.length,
    viewKeyPositions: keyPositions,
    insightsKeyPositions: insightsKeyPositions,
    scoringV574KeyPositions: scoringV574KeyPositions,
    investabilityGateKeyPositions: gateKeyPositions,
    rowsLength: rows.length,
    rowObjectsLength: rowObjs.length,
    rowsViewValues: rowsViewValues,
    rowObjectsViewValues: roViewValues,
    rowsInsightsValues: rowsInsightsValues,
    rowObjectsInsightsValues: roInsightsValues,
    rowsScoringV574Values: rowsScoringV574Values,
    rowObjectsScoringV574Values: roScoringV574Values,
    rowsInvestabilityGateValues: rowsInvestabilityGateValues,
    rowObjectsInvestabilityGateValues: roInvestabilityGateValues,
    hasInsights: !!hasInsights
  };
}

/**
 * Stage 2: After unwrapPayload_. Some endpoints wrap the data in an
 * envelope ({ data: {...}, meta: {...} }); unwrapPayload_ removes
 * that wrapper.
 *
 * v2.1.0: function body UNCHANGED.
 */
function _inspectStage2_(method, raw, sheetRowsAccum) {
  Logger.log(DIAG_TAG_ + ' --- STAGE 2: AFTER unwrapPayload_ (' + method + ') ---');

  if (typeof unwrapPayload_ !== 'function') {
    Logger.log(DIAG_TAG_ + ' unwrapPayload_ NOT defined — skipping stage 2');
    sheetRowsAccum.push({
      stage: method + ':stage2',
      symbol: '',
      key: 'note',
      value: 'unwrapPayload_ not defined'
    });
    return { skipped: true };
  }

  var unwrapped;
  try {
    unwrapped = unwrapPayload_(raw);
  } catch (e) {
    var errMsg = e && e.message ? e.message : String(e);
    Logger.log(DIAG_TAG_ + ' unwrapPayload_ THREW: ' + errMsg);
    sheetRowsAccum.push({
      stage: method + ':stage2:error',
      symbol: '',
      key: 'threw',
      value: errMsg
    });
    return { error: errMsg };
  }

  var changed = unwrapped !== raw;
  Logger.log(DIAG_TAG_ + ' unwrapped !== raw: ' + changed);
  sheetRowsAccum.push({
    stage: method + ':stage2',
    symbol: '',
    key: 'envelope_unwrapped',
    value: String(changed)
  });

  var unwrappedKeys = unwrapped && typeof unwrapped === 'object'
    ? Object.keys(unwrapped).slice(0, 30)
    : [];
  Logger.log(DIAG_TAG_ + ' unwrapped top-level keys: ' + unwrappedKeys.join(', '));
  sheetRowsAccum.push({
    stage: method + ':stage2',
    symbol: '',
    key: 'top_level_keys',
    value: unwrappedKeys.join(', ')
  });

  return {
    envelopeChanged: changed,
    topLevelKeys: unwrappedKeys
  };
}

/**
 * Stage 3: After normalizeTablePayload_. This is the shape the
 * writer chain (writeRowsBySymbol_) actually consumes.
 *
 * v2.0.0 — also tracks the 5 Insights fields when hasInsights=true.
 * v2.1.0: function body UNCHANGED.
 * v2.2.0: extended to ALSO track the 7 Scoring v5.74 fields when
 * hasInsights=true. New return field: scoringV574Values.
 */
function _inspectStage3_(method, raw, firstSymbol, sheetRowsAccum, hasInsights) {
  Logger.log(DIAG_TAG_ + ' --- STAGE 3: AFTER normalizeTablePayload_ (' + method + ') ---');

  if (typeof normalizeTablePayload_ !== 'function') {
    Logger.log(DIAG_TAG_ + ' normalizeTablePayload_ NOT defined — skipping stage 3');
    sheetRowsAccum.push({ stage: method + ':stage3', symbol: '', key: 'note', value: 'normalizeTablePayload_ not defined' });
    return { skipped: true };
  }

  var input = raw;
  if (typeof unwrapPayload_ === 'function') {
    try { input = unwrapPayload_(raw); } catch (e) { input = raw; }
  }

  var normalized;
  try {
    normalized = normalizeTablePayload_(input);
  } catch (e) {
    var errMsg = e && e.message ? e.message : String(e);
    Logger.log(DIAG_TAG_ + ' normalizeTablePayload_ THREW: ' + errMsg);
    sheetRowsAccum.push({ stage: method + ':stage3:error', symbol: '', key: 'threw', value: errMsg });
    return { error: errMsg };
  }

  var rowObjects = (normalized && normalized.rowObjects) || [];
  Logger.log(DIAG_TAG_ + ' normalized.rowObjects.length: ' + rowObjects.length);
  sheetRowsAccum.push({ stage: method + ':stage3', symbol: '', key: 'rowObjects_length', value: String(rowObjects.length) });

  var firstRow = rowObjects[0] || {};
  var keyCount = Object.keys(firstRow).length;
  sheetRowsAccum.push({ stage: method + ':stage3', symbol: firstRow.symbol || '', key: 'rowObjects[0]_key_count', value: String(keyCount) });

  var viewValues = {};
  _viewFieldKeys_().forEach(function (k) {
    var v = firstRow[k];
    viewValues[k] = v;
    var hasKey = k in firstRow;
    sheetRowsAccum.push({ stage: method + ':stage3:rowObjects[0]', symbol: firstRow.symbol || '', key: k, value: JSON.stringify(v) + ' (key present: ' + hasKey + ')' });
  });

  var insightsValues = {};
  if (hasInsights) {
    _insightsFieldKeys_().forEach(function (k) {
      var v = firstRow[k];
      insightsValues[k] = v;
      var hasKey = k in firstRow;
      sheetRowsAccum.push({ stage: method + ':stage3:rowObjects[0]', symbol: firstRow.symbol || '', key: k, value: JSON.stringify(v) + ' (key present: ' + hasKey + ', Insights)' });
    });
  }

  var scoringV574Values = {};
  if (hasInsights) {
    _scoringV574FieldKeys_().forEach(function (k) {
      var v = firstRow[k];
      scoringV574Values[k] = v;
      var hasKey = k in firstRow;
      sheetRowsAccum.push({ stage: method + ':stage3:rowObjects[0]', symbol: firstRow.symbol || '', key: k, value: JSON.stringify(v) + ' (key present: ' + hasKey + ', Scoring)' });
    });
  }

  var investabilityGateValues = {};
  if (hasInsights) {
    _investabilityGateFieldKeys_().forEach(function (k) {
      var v = firstRow[k];
      investabilityGateValues[k] = v;
      var hasKey = k in firstRow;
      sheetRowsAccum.push({ stage: method + ':stage3:rowObjects[0]', symbol: firstRow.symbol || '', key: k, value: JSON.stringify(v) + ' (key present: ' + hasKey + ', Investability Gate)' });
    });
  }

  return {
    rowObjectsLength: rowObjects.length,
    firstRowKeyCount: keyCount,
    viewValues: viewValues,
    insightsValues: insightsValues,
    scoringV574Values: scoringV574Values,
    investabilityGateValues: investabilityGateValues,
    hasInsights: !!hasInsights
  };
}

/**
 * Stage 4: What's currently in the target page sheet for the symbol.
 *
 * v2.0.0 — multi-page support; also reads Insights values on
 * canonical pages.
 * v2.1.0: function body UNCHANGED.
 * v2.2.0: extended to ALSO read the 7 Scoring v5.74 values from
 * sheet when hasInsights=true. New return field: scoringV574Values.
 */
function _readSheetSnapshot_(symbol, sheetRowsAccum, page, hasInsights) {
  page = page || DIAG_PAGE_DEFAULT_;

  var ss = SpreadsheetApp.getActiveSpreadsheet();
  var sheet = ss.getSheetByName(page);

  if (!sheet) {
    Logger.log(DIAG_TAG_ + ' ' + page + ' sheet not found');
    sheetRowsAccum.push({ stage: 'stage4', symbol: symbol, key: 'error', value: page + ' sheet not found' });
    return { ok: false, error: page + ' sheet not found' };
  }

  var lastRow = sheet.getLastRow();
  var lastCol = sheet.getLastColumn();

  if (lastRow < 2 || lastCol < 1) {
    sheetRowsAccum.push({ stage: 'stage4', symbol: symbol, key: 'note', value: 'sheet has no data rows yet' });
    return { ok: false, error: 'no data rows' };
  }

  var headers = sheet.getRange(1, 1, 1, lastCol).getValues()[0]
    .map(function (h) { return String(h || '').trim(); });
  var symbolColIdx = headers.indexOf('Symbol');

  if (symbolColIdx < 0) {
    sheetRowsAccum.push({ stage: 'stage4', symbol: symbol, key: 'error', value: 'Symbol column not found in sheet' });
    return { ok: false, error: 'Symbol column not found' };
  }

  var dataRange = sheet.getRange(2, 1, lastRow - 1, lastCol).getValues();
  var matchIdx = -1;
  for (var i = 0; i < dataRange.length; i++) {
    if (String(dataRange[i][symbolColIdx] || '').trim().toUpperCase() === symbol) {
      matchIdx = i;
      break;
    }
  }

  if (matchIdx < 0) {
    Logger.log(DIAG_TAG_ + ' Symbol ' + symbol + ' not found in ' + page + ' sheet');
    sheetRowsAccum.push({ stage: 'stage4', symbol: symbol, key: 'note', value: 'symbol not present in sheet' });
    return { ok: false, error: 'symbol not in sheet', symbol: symbol };
  }

  var row = dataRange[matchIdx];
  Logger.log(DIAG_TAG_ + ' Found ' + symbol + ' at row ' + (matchIdx + 2));

  var viewValues = {};
  _viewFieldHeaders_().forEach(function (h) {
    var idx = headers.indexOf(h);
    var v = idx >= 0 ? row[idx] : '(column not present)';
    viewValues[h] = v;
    sheetRowsAccum.push({ stage: 'stage4:sheet', symbol: symbol, key: h, value: JSON.stringify(v) });
  });

  var insightsValues = {};
  if (hasInsights) {
    _insightsFieldHeaders_().forEach(function (h) {
      var idx = headers.indexOf(h);
      var v = idx >= 0 ? row[idx] : '(column not present)';
      insightsValues[h] = v;
      sheetRowsAccum.push({ stage: 'stage4:sheet', symbol: symbol, key: h, value: JSON.stringify(v) + ' (Insights)' });
    });
  }

  var scoringV574Values = {};
  if (hasInsights) {
    _scoringV574FieldHeaders_().forEach(function (h) {
      var idx = headers.indexOf(h);
      var v = idx >= 0 ? row[idx] : '(column not present)';
      scoringV574Values[h] = v;
      sheetRowsAccum.push({ stage: 'stage4:sheet', symbol: symbol, key: h, value: JSON.stringify(v) + ' (Scoring)' });
    });
  }

  var investabilityGateValues = {};
  if (hasInsights) {
    _investabilityGateFieldHeaders_().forEach(function (h) {
      var idx = headers.indexOf(h);
      var v = idx >= 0 ? row[idx] : '(column not present)';
      investabilityGateValues[h] = v;
      sheetRowsAccum.push({ stage: 'stage4:sheet', symbol: symbol, key: h, value: JSON.stringify(v) + ' (Investability Gate)' });
    });
  }

  return {
    ok: true,
    page: page,
    symbol: symbol,
    sheetRow: matchIdx + 2,
    values: viewValues,
    insightsValues: insightsValues,
    scoringV574Values: scoringV574Values,
    investabilityGateValues: investabilityGateValues,
    hasInsights: !!hasInsights
  };
}

/**
 * Stage 5 (v2.0.0 NEW): full-column scan for the target symbol.
 * Iterates every column in the matched row and reports any blank
 * cells with their column header name.
 *
 * v2.1.0 EXTENSION: classifies blank cells into 3 buckets:
 *   - manualBlanks      preserve columns (informational)
 *   - bestEffortBlanks  Candlestick fields (informational; v2.1.0 NEW)
 *   - concerningBlanks  everything else (real problems)
 *
 * The existing concerningBlankCount return field is now strictly
 * Real-only (manual AND best-effort filtered out). bestEffortBlankCount
 * added as a sibling field.
 *
 * Backward-compat: v2.0.0 consumers still see concerningBlankCount and
 * concerningBlanks — the meaning narrows from "non-manual" to
 * "non-manual AND non-best-effort", which matches the natural
 * interpretation of "concerning".
 */
function _scanAllColumnsForSymbol_(symbol, sheetRowsAccum, page) {
  page = page || DIAG_PAGE_DEFAULT_;

  var ss = SpreadsheetApp.getActiveSpreadsheet();
  var sheet = ss.getSheetByName(page);

  if (!sheet) {
    return { ok: false, error: page + ' sheet not found' };
  }

  var lastRow = sheet.getLastRow();
  var lastCol = sheet.getLastColumn();

  if (lastRow < 2 || lastCol < 1) {
    return { ok: false, error: 'no data rows' };
  }

  var headers = sheet.getRange(1, 1, 1, lastCol).getValues()[0]
                  .map(function (h) { return String(h || '').trim(); });
  var symbolColIdx = headers.indexOf('Symbol');

  if (symbolColIdx < 0) {
    return { ok: false, error: 'Symbol column not found' };
  }

  var dataRange = sheet.getRange(2, 1, lastRow - 1, lastCol).getValues();
  var matchIdx = -1;
  for (var i = 0; i < dataRange.length; i++) {
    if (String(dataRange[i][symbolColIdx] || '').trim().toUpperCase() === symbol) {
      matchIdx = i;
      break;
    }
  }

  if (matchIdx < 0) {
    sheetRowsAccum.push({
      stage: 'stage5',
      symbol: symbol,
      key: 'note',
      value: 'symbol not present in sheet'
    });
    return { ok: false, error: 'symbol not in sheet', symbol: symbol };
  }

  var row = dataRange[matchIdx];
  var blankCols = [];
  var populatedCount = 0;
  var totalCols = headers.length;

  // Manual columns are expected to be partly blank — flag them as informational
  var manualSet = {};
  try {
    if (typeof getPreserveManualColumns === 'function') {
      var manuals = getPreserveManualColumns(page) || [];
      for (var mi = 0; mi < manuals.length; mi++) {
        manualSet[String(manuals[mi]).trim()] = true;
      }
    }
  } catch (e) {
    // optional helper, ignore
  }

  for (var c = 0; c < totalCols; c++) {
    var header = headers[c];
    if (!header) continue;  // skip empty trailing headers

    var v = row[c];
    var isBlank = (v === null || v === undefined || String(v).trim() === '');

    if (isBlank) {
      blankCols.push({
        colIndex: c + 1,
        header: header,
        isManual: !!manualSet[header],
        isBestEffort: _isExpectedBlankHeader_(header)  // v2.2.0: Candlestick OR scoring_errors
      });
    } else {
      populatedCount++;
    }
  }

  // v2.1.0: 3-way partition (was 2-way in v2.0.0)
  var manualBlanks = blankCols.filter(function (b) { return b.isManual; });
  var bestEffortBlanks = blankCols.filter(function (b) {
    return !b.isManual && b.isBestEffort;
  });
  var concerningBlanks = blankCols.filter(function (b) {
    return !b.isManual && !b.isBestEffort;
  });

  Logger.log(DIAG_TAG_ + ' Stage 5: full-column scan for ' + symbol + ' on ' + page);
  Logger.log(DIAG_TAG_ + '   total cols: ' + totalCols);
  Logger.log(DIAG_TAG_ + '   populated:  ' + populatedCount);
  Logger.log(DIAG_TAG_ + '   blank total: ' + blankCols.length +
             ' (manual=' + manualBlanks.length +
             ' bestEffort=' + bestEffortBlanks.length +
             ' concerning=' + concerningBlanks.length + ')');

  sheetRowsAccum.push({
    stage: 'stage5:summary',
    symbol: symbol,
    key: 'totals',
    value: 'cols=' + totalCols + ' populated=' + populatedCount +
           ' blank_total=' + blankCols.length +
           ' blank_manual=' + manualBlanks.length +
           ' blank_bestEffort=' + bestEffortBlanks.length +
           ' blank_concerning=' + concerningBlanks.length
  });

  if (concerningBlanks.length > 0) {
    Logger.log(DIAG_TAG_ + '   concerning (REAL) blank columns (top 10):');
    concerningBlanks.slice(0, 10).forEach(function (b) {
      Logger.log(DIAG_TAG_ + '     col ' + b.colIndex + ': "' + b.header + '"');
      sheetRowsAccum.push({
        stage: 'stage5:blank:real',
        symbol: symbol,
        key: b.header,
        value: 'col=' + b.colIndex + ' BLANK (real)'
      });
    });

    if (concerningBlanks.length > 10) {
      Logger.log(DIAG_TAG_ + '     ... and ' + (concerningBlanks.length - 10) + ' more');
    }
  }

  if (bestEffortBlanks.length > 0) {
    Logger.log(DIAG_TAG_ + '   best-effort blank columns ' +
               '(Candlestick engine-null + scoring_errors INVERSE: ' +
               'these blanks are correct, informational):');
    bestEffortBlanks.slice(0, 5).forEach(function (b) {
      Logger.log(DIAG_TAG_ + '     col ' + b.colIndex + ': "' + b.header + '" (best-effort)');
      sheetRowsAccum.push({
        stage: 'stage5:blank:bestEffort',
        symbol: symbol,
        key: b.header,
        value: 'col=' + b.colIndex + ' BLANK (best-effort)'
      });
    });
  }

  if (manualBlanks.length > 0) {
    Logger.log(DIAG_TAG_ + '   manual blank columns (informational, expected):');
    manualBlanks.slice(0, 10).forEach(function (b) {
      Logger.log(DIAG_TAG_ + '     col ' + b.colIndex + ': "' + b.header + '" (manual)');
    });
  }

  return {
    ok: true,
    page: page,
    symbol: symbol,
    totalCols: totalCols,
    populatedCount: populatedCount,
    blankCount: blankCols.length,
    concerningBlankCount: concerningBlanks.length,
    bestEffortBlankCount: bestEffortBlanks.length,   // v2.1.0 NEW
    manualBlankCount: manualBlanks.length,           // v2.1.0 NEW
    blankCols: blankCols,
    concerningBlanks: concerningBlanks,
    bestEffortBlanks: bestEffortBlanks,              // v2.1.0 NEW
    manualBlanks: manualBlanks                        // v2.1.0 NEW
  };
}

/* =========================================================
 * Refresh trigger (v2.0.0 — PRESERVED byte-identical in v2.1.0)
 * ========================================================= */

/**
 * Best-effort refresh trigger. Tries multiple known entry-point
 * patterns, returns first successful one with details.
 *
 * Priority order:
 *   1. refreshPage_(page, symbols)
 *   2. refreshPageWithSymbols_(page, symbols)
 *   3. refresh<PageCamelCase>(symbols)  e.g. refreshGlobalMarkets
 *   4. refresh<PageCamelCase>_(symbols)
 *   5. refreshAll_() / refreshAllPages() — last resort
 */
function _triggerPageRefresh_(page, symbols) {
  var attempts = [];
  var safeSymbols = Array.isArray(symbols) ? symbols : [];
  var refreshOptions = {
    payloadOverrides: {
      symbols: safeSymbols,
      tickers: safeSymbols.slice(),
      direct_symbols: safeSymbols.slice(),
      limit: Math.max(safeSymbols.length, 1)
    },
    allowAutoBatch: false,
    applyFormat: true,
    applySort: true
  };

  if (typeof refreshPage_ === 'function') {
    attempts.push('refreshPage_(page, options)');
    try {
      var r1 = refreshPage_(page, refreshOptions);
      return { ok: true, via: 'refreshPage_', result: r1, attempts: attempts };
    } catch (e1) {
      attempts[attempts.length - 1] += ' — THREW: ' + (e1.message || e1);
    }
  } else {
    attempts.push('refreshPage_ — not defined');
  }

  if (typeof refreshPageWithSymbols_ === 'function') {
    attempts.push('refreshPageWithSymbols_(page, symbols)');
    try {
      var r2 = refreshPageWithSymbols_(page, safeSymbols);
      return { ok: true, via: 'refreshPageWithSymbols_', result: r2, attempts: attempts };
    } catch (e2) {
      attempts[attempts.length - 1] += ' — THREW: ' + (e2.message || e2);
    }
  } else {
    attempts.push('refreshPageWithSymbols_ — not defined');
  }

  var camel = String(page).replace(/_([a-zA-Z])/g, function (_, ch) {
    return String(ch).toUpperCase();
  });
  var pascal = camel.charAt(0).toUpperCase() + camel.slice(1);
  var fnNames = ['refresh' + pascal, 'refresh' + pascal + '_'];

  for (var i = 0; i < fnNames.length; i++) {
    var fnName = fnNames[i];
    var fn = null;

    try {
      fn = eval(fnName);  // eslint-disable-line no-eval
    } catch (lookupErr) {
      fn = null;
    }

    if (typeof fn === 'function') {
      attempts.push(fnName + '(options)');
      try {
        var rN = fn({
          symbols: safeSymbols,
          limit: Math.max(safeSymbols.length, 1),
          allowAutoBatch: false,
          applyFormat: true,
          applySort: true
        });
        return { ok: true, via: fnName, result: rN, attempts: attempts };
      } catch (eN) {
        attempts[attempts.length - 1] += ' — THREW: ' + (eN.message || eN);
        attempts.push(fnName + '(symbols) legacy fallback');
        try {
          var rLegacy = fn(safeSymbols);
          return { ok: true, via: fnName + ' legacy-symbols', result: rLegacy, attempts: attempts };
        } catch (eLegacy) {
          attempts[attempts.length - 1] += ' — THREW: ' + (eLegacy.message || eLegacy);
        }
      }
    } else {
      attempts.push(fnName + ' — not defined');
    }
  }

  var fallbackNames = ['refreshAll_', 'refreshAllPages', 'refreshAllPages_'];
  for (var j = 0; j < fallbackNames.length; j++) {
    var fbName = fallbackNames[j];
    var fbFn = null;

    try {
      fbFn = eval(fbName);  // eslint-disable-line no-eval
    } catch (lookupErr2) {
      fbFn = null;
    }

    if (typeof fbFn === 'function') {
      attempts.push(fbName + '() [refreshes ALL pages — slow]');
      try {
        var rF = fbFn();
        return { ok: true, via: fbName + ' (full refresh)', result: rF, attempts: attempts };
      } catch (eF) {
        attempts[attempts.length - 1] += ' — THREW: ' + (eF.message || eF);
      }
    } else {
      attempts.push(fbName + ' — not defined');
    }
  }

  return {
    ok: false,
    error: 'No working refresh entry point found. See attempts.',
    attempts: attempts
  };
}

/* =========================================================
 * Completeness audit core (v2.0.0 — PRESERVED byte-identical
 * in v2.1.0; isBestEffort flagging happens in
 * verifyAllColumnsComplete after this returns)
 * ========================================================= */

/**
 * Scans every data row in the target page and computes per-column
 * stats. Returns { ok, totalRows, totalCols, colStats }.
 *
 * v2.1.0: function body UNCHANGED. The isBestEffort flag is added
 * by verifyAllColumnsComplete after this returns — keeps this
 * helper focused purely on row-counting.
 */
function _auditAllRowsForCompleteness_(page, maxRows) {
  var ss = SpreadsheetApp.getActiveSpreadsheet();
  var sheet = ss.getSheetByName(page);

  if (!sheet) {
    return { ok: false, error: 'Page sheet not found: ' + page };
  }

  var lastRow = sheet.getLastRow();
  var lastCol = sheet.getLastColumn();

  if (lastRow < 2 || lastCol < 1) {
    return { ok: false, error: 'No data rows in: ' + page };
  }

  var rowsToScan = Math.min(lastRow - 1, maxRows);
  var headers = sheet.getRange(1, 1, 1, lastCol).getValues()[0]
                  .map(function (h) { return String(h || '').trim(); });

  var data = sheet.getRange(2, 1, rowsToScan, lastCol).getValues();

  // Manual cols are expected to be partly blank
  var manualSet = {};
  try {
    if (typeof getPreserveManualColumns === 'function') {
      var manuals = getPreserveManualColumns(page) || [];
      for (var mi = 0; mi < manuals.length; mi++) {
        manualSet[String(manuals[mi]).trim()] = true;
      }
    }
  } catch (e) {
    // optional helper, ignore
  }

  // Per-column counts
  var colStats = headers.map(function (h, i) {
    var populated = 0;
    var blank = 0;

    for (var r = 0; r < data.length; r++) {
      var v = data[r][i];
      if (v === null || v === undefined || String(v).trim() === '') {
        blank++;
      } else {
        populated++;
      }
    }

    var total = data.length;
    var pct = total > 0 ? (populated / total * 100) : 0;

    return {
      colIndex: i + 1,
      header: h,
      populated: populated,
      blank: blank,
      total: total,
      pct: pct,
      isManual: !!manualSet[h]
      // isBestEffort added by verifyAllColumnsComplete post-call
    };
  });

  return {
    ok: true,
    totalRows: data.length,
    totalCols: headers.length,
    colStats: colStats
  };
}

/* =========================================================
 * Verdict builder
 * (v2.0.0 — preserves all label paths in v2.1.0; only
 * version-referenced diagnosis strings updated)
 * ========================================================= */

function _buildVerdict_(report) {
  var post = report.paths.POST || {};
  var get = report.paths.GET || {};
  var hasInsights = (report.pageMeta && report.pageMeta.hasInsights) || false;

  var postStage1 = (post.stages && post.stages.stage1) || {};
  var getStage1 = (get.stages && get.stages.stage1) || {};
  var postStage3 = (post.stages && post.stages.stage3) || {};
  var getStage3 = (get.stages && get.stages.stage3) || {};

  var postBackendHas = _viewFieldsBackendHas_(postStage1);
  var getBackendHas = _viewFieldsBackendHas_(getStage1);
  var postNormalizeHas = _viewFieldsNormalizeHas_(postStage3);
  var getNormalizeHas = _viewFieldsNormalizeHas_(getStage3);
  var sheetHas = _viewFieldsSheetHas_(report.sheetSnapshot);

  // v2.5.0: number of view fields that are live sheet columns (currently 1 —
  // 'Upside %'). The PIPELINE-OK gate and the view-count diagnosis strings use
  // this instead of a hardcoded 5; see _viewFieldKeys_ for the rationale. If
  // the four computed-but-unprojected view fields are ever added back to the
  // registry's canonical set, restoring them in _viewFieldHeaders_ lifts this
  // automatically.
  var viewExpected = _viewFieldHeaders_().length;

  var postInsightsBackend = hasInsights ? _insightsFieldsBackendHas_(postStage1) : -1;
  var postInsightsNormalize = hasInsights ? _insightsFieldsNormalizeHas_(postStage3) : -1;
  var sheetInsights = hasInsights ? _insightsFieldsSheetHas_(report.sheetSnapshot) : -1;

  var postScoringV574Backend = hasInsights ? _scoringV574FieldsBackendHas_(postStage1) : -1;
  var postScoringV574Normalize = hasInsights ? _scoringV574FieldsNormalizeHas_(postStage3) : -1;
  var sheetScoringV574 = hasInsights ? _scoringV574FieldsSheetHas_(report.sheetSnapshot) : -1;

  var postGateBackend = hasInsights ? _investabilityGateFieldsBackendHas_(postStage1) : -1;
  var postGateNormalize = hasInsights ? _investabilityGateFieldsNormalizeHas_(postStage3) : -1;
  var sheetGate = hasInsights ? _investabilityGateFieldsSheetHas_(report.sheetSnapshot) : -1;

  var fullScan = report.fullColumnScan || {};
  var concerningBlanks = (fullScan.ok && typeof fullScan.concerningBlankCount === 'number')
    ? fullScan.concerningBlankCount
    : -1;
  var bestEffortBlanks = (fullScan.ok && typeof fullScan.bestEffortBlankCount === 'number')
    ? fullScan.bestEffortBlankCount
    : -1;

  var label = 'INVESTIGATION-NEEDED';
  var diagnosis = '';

  if (postBackendHas === 0 && getBackendHas === 0) {
    label = 'BACKEND-MISSING';
    diagnosis = 'Backend is not sending view fields on either GET or POST.';
  } else if (postBackendHas > 0 && postNormalizeHas === 0) {
    label = 'NORMALIZE-DROPS';
    diagnosis = 'Backend sends view fields but normalizeTablePayload_ produces zero. Check 02_Core normalizeTablePayload_.';
  } else if (postBackendHas > 0 && postNormalizeHas > 0 && sheetHas === 0) {
    label = 'WRITER-DROPS';
    diagnosis = 'Backend and normalize keep view fields, but sheet has none. Check 05_Refresh header-mapped writer.';
  } else if (postBackendHas > 0 && postNormalizeHas > 0 && sheetHas === viewExpected) {
    if (hasInsights && postInsightsBackend < 5) {
      label = 'INSIGHTS-MISSING';
      diagnosis = 'View fields OK, but backend sends only ' + postInsightsBackend + '/5 Insights fields.';
    } else if (hasInsights && sheetInsights < 5 && postInsightsBackend >= 5) {
      label = 'INSIGHTS-MISSING';
      diagnosis = 'View fields OK, backend sends Insights, but sheet has only ' + sheetInsights + '/5 Insights fields.';
    } else if (hasInsights && postScoringV574Backend < 7) {
      label = 'SCORING-V574-MISSING';
      diagnosis = 'View and Insights OK, but backend sends only ' + postScoringV574Backend + '/7 Scoring fields.';
    } else if (hasInsights && sheetScoringV574 < 7 && postScoringV574Backend >= 7) {
      label = 'SCORING-V574-MISSING';
      diagnosis = 'View and Insights OK, backend sends Scoring fields, but sheet has only ' + sheetScoringV574 + '/7 Scoring fields.';
    } else if (hasInsights && postGateBackend < 9) {
      label = 'INVESTABILITY-GATE-MISSING';
      diagnosis = 'View, Insights, and Scoring OK, but backend sends only ' + postGateBackend + '/9 investability-gate fields.';
    } else if (hasInsights && sheetGate < 9 && postGateBackend >= 9) {
      label = 'INVESTABILITY-GATE-MISSING';
      diagnosis = 'Backend sends investability-gate fields, but sheet has only ' + sheetGate + '/9. Check 00_Config HEADER_TO_KEY and 03_Schema fallback headers.';
    } else if (concerningBlanks > 0) {
      label = 'INCOMPLETE-COLUMNS';
      diagnosis = 'Pipeline field groups are present, but Stage 5 found ' + concerningBlanks + ' real concerning blank columns' +
        (bestEffortBlanks > 0 ? ' plus ' + bestEffortBlanks + ' best-effort blanks.' : '.');
    } else {
      label = 'PIPELINE-OK';
      diagnosis = 'Full 115/118 pipeline verified: view ' + sheetHas + '/' + viewExpected +
        (hasInsights ? '; Insights ' + sheetInsights + '/5' : '') +
        (hasInsights ? '; Scoring ' + sheetScoringV574 + '/7' : '') +
        (hasInsights ? '; Investability Gate ' + sheetGate + '/9' : '') +
        '; zero real concerning blanks. Current schema round-trip verified.';
    }
  } else {
    diagnosis = 'Mixed signal: POST backend=' + postBackendHas + '/' + viewExpected + ', POST normalize=' + postNormalizeHas + '/' + viewExpected + ', ' +
      'GET backend=' + getBackendHas + '/' + viewExpected + ', GET normalize=' + getNormalizeHas + '/' + viewExpected + ', sheet view=' + sheetHas + '/' + viewExpected +
      (hasInsights ? ', sheet Insights=' + sheetInsights + '/5' : '') +
      (hasInsights ? ', sheet Scoring=' + sheetScoringV574 + '/7' : '') +
      (hasInsights ? ', sheet Gate=' + sheetGate + '/9' : '') +
      '. Review per-stage details.';
  }

  return {
    label: label,
    diagnosis: diagnosis,
    counts: {
      postBackend: postBackendHas,
      postNormalize: postNormalizeHas,
      getBackend: getBackendHas,
      getNormalize: getNormalizeHas,
      sheet: sheetHas,
      insightsBackend: postInsightsBackend,
      insightsNormalize: postInsightsNormalize,
      insightsSheet: sheetInsights,
      scoringV574Backend: postScoringV574Backend,
      scoringV574Normalize: postScoringV574Normalize,
      scoringV574Sheet: sheetScoringV574,
      investabilityGateBackend: postGateBackend,
      investabilityGateNormalize: postGateNormalize,
      investabilityGateSheet: sheetGate,
      concerningBlanks: concerningBlanks,
      bestEffortBlanks: bestEffortBlanks
    }
  };
}

function _viewFieldsBackendHas_(stage1) {
  if (!stage1 || !stage1.rowObjectsViewValues) return 0;
  var count = 0;
  var values = stage1.rowObjectsViewValues;
  Object.keys(values).forEach(function (k) {
    if (values[k] !== null && values[k] !== undefined && values[k] !== '') {
      count++;
    }
  });
  return count;
}

function _viewFieldsNormalizeHas_(stage3) {
  if (!stage3 || !stage3.viewValues) return 0;
  var count = 0;
  var values = stage3.viewValues;
  Object.keys(values).forEach(function (k) {
    if (values[k] !== null && values[k] !== undefined && values[k] !== '') {
      count++;
    }
  });
  return count;
}

function _viewFieldsSheetHas_(snapshot) {
  if (!snapshot || !snapshot.ok || !snapshot.values) return 0;
  var count = 0;
  Object.keys(snapshot.values).forEach(function (k) {
    var v = snapshot.values[k];
    if (v !== null && v !== undefined && String(v).trim() !== '' &&
        String(v) !== '(column not present)') {
      count++;
    }
  });
  return count;
}

/* v2.0.0 — Insights field counters (parallel to view-field counters)
 * v2.1.0: PRESERVED byte-identical
 */

function _insightsFieldsBackendHas_(stage1) {
  if (!stage1 || !stage1.rowObjectsInsightsValues) return 0;
  var count = 0;
  var values = stage1.rowObjectsInsightsValues;
  Object.keys(values).forEach(function (k) {
    if (values[k] !== null && values[k] !== undefined && values[k] !== '') {
      count++;
    }
  });
  return count;
}

function _insightsFieldsNormalizeHas_(stage3) {
  if (!stage3 || !stage3.insightsValues) return 0;
  var count = 0;
  var values = stage3.insightsValues;
  Object.keys(values).forEach(function (k) {
    if (values[k] !== null && values[k] !== undefined && values[k] !== '') {
      count++;
    }
  });
  return count;
}

function _insightsFieldsSheetHas_(snapshot) {
  if (!snapshot || !snapshot.ok || !snapshot.insightsValues) return 0;
  var count = 0;
  Object.keys(snapshot.insightsValues).forEach(function (k) {
    var v = snapshot.insightsValues[k];
    if (v !== null && v !== undefined && String(v).trim() !== '' &&
        String(v) !== '(column not present)') {
      count++;
    }
  });
  return count;
}

/* =========================================================
 * Diag sheet writers
 * ========================================================= */

/**
 * Writes the 4-column response-shape diagnostic sheet.
 *
 * v2.1.0: function body UNCHANGED.
 */
function _writeDiagSheet_(rows) {
  var ss = SpreadsheetApp.getActiveSpreadsheet();
  var sheet = ss.getSheetByName(DIAG_OUTPUT_SHEET_);

  if (!sheet) {
    sheet = ss.insertSheet(DIAG_OUTPUT_SHEET_);
  } else {
    sheet.clear();
  }

  var headers = ['Stage', 'Symbol', 'Key', 'Value'];
  var values = [headers];

  for (var i = 0; i < rows.length; i++) {
    var r = rows[i];
    values.push([
      r.stage || '',
      r.symbol || '',
      r.key || '',
      r.value === null || r.value === undefined ? '' : String(r.value)
    ]);
  }

  if (values.length === 0) return;

  sheet.getRange(1, 1, values.length, 4).setValues(values);
  sheet.getRange(1, 1, 1, 4).setFontWeight('bold').setBackground('#D9EAF7');
  sheet.setFrozenRows(1);
  sheet.setColumnWidth(1, 200);
  sheet.setColumnWidth(2, 120);
  sheet.setColumnWidth(3, 200);
  sheet.setColumnWidth(4, 600);

  // Highlight context + verdict rows
  for (var hi = 1; hi < Math.min(values.length, 4); hi++) {
    var stage0 = String(values[hi][0] || '');
    if (stage0 === 'VERDICT') {
      sheet.getRange(hi + 1, 1, 1, 4).setBackground('#FEF7E0').setFontWeight('bold');
    } else if (stage0 === 'CONTEXT') {
      sheet.getRange(hi + 1, 1, 1, 4).setBackground('#E8F0FE');
    }
  }

  try {
    SpreadsheetApp.getActiveSpreadsheet().setActiveSheet(sheet);
  } catch (e) {
    // ignore activate errors
  }
}

/**
 * v2.0.0 NEW — writes per-column completeness output sheet.
 *
 * v2.1.0 SCHEMA CHANGE: 8 columns (was 7). New Class column shows
 * 3-way classification: Real / Best-Effort / Manual / (blank when
 * fully populated).
 *
 * Color coding:
 *   green       fully populated
 *   gray        manual (informational)
 *   light blue  best-effort Candlestick (informational, v2.1.0 NEW)
 *   yellow      < 10% blank (real, low severity)
 *   orange      10-50% blank (real, medium severity)
 *   red         > 50% blank (real, high severity)
 *
 * Summary block also extended with 3-way classification counts.
 */
function _writeCompletenessSheet_(page, colStats, summary) {
  var ss = SpreadsheetApp.getActiveSpreadsheet();
  var sheet = ss.getSheetByName(DIAG_COMPLETENESS_SHEET_);

  if (!sheet) {
    sheet = ss.insertSheet(DIAG_COMPLETENESS_SHEET_);
  } else {
    sheet.clear();
  }

  // Header rows: summary block, then per-column table
  // v2.1.0: 8 cols (was 7); summary block extended with classification
  var summaryRows = [
    ['Completeness Audit v2.5.0', '', '', '', '', '', '', ''],
    ['Page', page, '', '', '', '', '', ''],
    ['Run At', new Date(), '', '', '', '', '', ''],
    ['Total Cols (sheet)', summary.totalCols, '', '', '', '', '', ''],
    ['Total Cols (expected)', summary.expectedCols, '', '', '', '', '', ''],
    ['Width Delta', summary.widthDelta, '', '', '', '', '', ''],
    ['Total Rows Scanned', summary.totalRows, '', '', '', '', '', ''],
    ['Cols With Blanks (total)', summary.problemColCount, '', '', '', '', '', ''],
    ['  → Real (concerning)', summary.realBlankColCount || 0, '', '', '', '', '', ''],
    ['  → Best-Effort (Candlestick + scoring_errors)', summary.bestEffortColCount || 0, '', '', '', '', '', ''],
    ['  → Manual (preserve)', summary.manualBlankCount || 0, '', '', '', '', '', ''],
    ['Manual Cols Note', summary.manualNote || '(none)', '', '', '', '', '', ''],
    ['', '', '', '', '', '', '', '']
  ];

  // Per-column rows, sorted with 3-way priority:
  //   1. Real problems (worst blank count first)
  //   2. Best-effort blanks
  //   3. Manual blanks
  //   4. Fully-populated cols last
  var sorted = colStats.slice().sort(function (a, b) {
    // Compute classification rank: 0=real-problem, 1=best-effort,
    // 2=manual, 3=fully-populated
    function classRank(c) {
      if (c.blank === 0) return 3;
      if (c.isManual) return 2;
      if (c.isBestEffort) return 1;
      return 0;
    }
    var ra = classRank(a);
    var rb = classRank(b);
    if (ra !== rb) return ra - rb;
    // Within same class, sort by blank count desc
    if (b.blank !== a.blank) return b.blank - a.blank;
    return a.colIndex - b.colIndex;
  });

  var tableHeader = ['Col Idx', 'Header', 'Populated', 'Blank',
                     'Total', 'Populated %', 'Class', 'Manual'];
  var tableRows = sorted.map(function (c) {
    var className;
    if (c.blank === 0) {
      className = '';
    } else if (c.isManual) {
      className = 'Manual';
    } else if (c.isBestEffort) {
      className = 'Best-Effort';
    } else {
      className = 'Real';
    }

    return [
      c.colIndex,
      c.header,
      c.populated,
      c.blank,
      c.total,
      Math.round(c.pct * 10) / 10,  // 1 decimal place
      className,                      // v2.1.0 NEW Class column
      c.isManual ? 'YES' : ''
    ];
  });

  var allRows = summaryRows.concat([tableHeader]).concat(tableRows);
  sheet.getRange(1, 1, allRows.length, 8).setValues(allRows);

  // Format
  sheet.getRange(1, 1, 1, 8).setFontWeight('bold').setBackground('#1F4E79').setFontColor('#FFFFFF');
  sheet.getRange(1, 1, summaryRows.length, 1).setFontWeight('bold');

  var tableHeaderRow = summaryRows.length + 1;
  sheet.getRange(tableHeaderRow, 1, 1, 8).setFontWeight('bold').setBackground('#D9EAF7');
  sheet.setFrozenRows(tableHeaderRow);

  // Color-code rows by class + blank count
  // v2.1.0: 4 cases instead of 3 (added Best-Effort light blue)
  for (var i = 0; i < tableRows.length; i++) {
    var rowNum = tableHeaderRow + 1 + i;
    var cc = sorted[i];
    var bg;

    if (cc.blank === 0) {
      bg = '#D9EAD3';            // green — fully populated
    } else if (cc.isManual) {
      bg = '#F3F3F3';            // gray — manual (expected)
    } else if (cc.isBestEffort) {
      bg = '#D0E0F0';            // light blue — best-effort (informational)
    } else {
      // Real problem: severity by blank ratio
      var redIntensity = Math.min(cc.blank / Math.max(cc.total, 1), 1);
      bg = redIntensity > 0.5 ? '#F4CCCC' :        // red
           redIntensity > 0.1 ? '#FCE5CD' :        // orange
           '#FFF2CC';                              // yellow
    }
    sheet.getRange(rowNum, 1, 1, 8).setBackground(bg);
  }

  sheet.setColumnWidth(1, 70);
  sheet.setColumnWidth(2, 280);
  sheet.setColumnWidth(3, 90);
  sheet.setColumnWidth(4, 80);
  sheet.setColumnWidth(5, 70);
  sheet.setColumnWidth(6, 110);
  sheet.setColumnWidth(7, 100);  // Class
  sheet.setColumnWidth(8, 70);

  try {
    SpreadsheetApp.getActiveSpreadsheet().setActiveSheet(sheet);
  } catch (e) {
    // ignore
  }
}

/* =========================================================
 * Field list helpers
 *
 * v2.0.0 provided _viewFieldKeys_/_viewFieldHeaders_ and
 * _insightsFieldKeys_/_insightsFieldHeaders_.
 *
 * v2.1.0 NEW:
 *   _decisionMatrixFieldKeys_  / _decisionMatrixFieldHeaders_
 *   _candlestickFieldKeys_     / _candlestickFieldHeaders_
 *   _isCandlestickFieldHeader_ (classification helper)
 * ========================================================= */

/**
 * The view field(s) that are actual live sheet columns, in API key
 * (snake_case) form.
 *
 * v2.5.0: reduced from 5 to 1. 'upside_pct' ('Upside %') is the ONLY view
 * field the schema registry projects onto the canonical 115, so it is the
 * only one ever written to a page — confirmed against the live Market_Leaders
 * sheet (115 headers: 'Upside %' present; the four view headers absent). The
 * other four — fundamental_view / technical_view / risk_view / value_view —
 * are still COMPUTED by data_engine_v2 and remain in its legacy
 * INSTRUMENT_CANONICAL_HEADERS, but the engine projects via the registry
 * (Fix AE, v5.85.3+) which omits them, so they never reach a sheet. Gating the
 * pipeline verdict on all five made PIPELINE-OK unreachable (sheetHas could
 * never equal 5). Restore the four here (and in _viewFieldHeaders_) only if
 * they are added back to the registry's canonical set — _buildVerdict_'s
 * viewExpected threshold follows _viewFieldHeaders_().length automatically.
 */
function _viewFieldKeys_() {
  return [
    'upside_pct'
  ];
}

/**
 * The same live view field(s) in display-header (Title Case) form, for sheet
 * lookup.
 *
 * v2.5.0: reduced to the single live column — see _viewFieldKeys_ for the full
 * rationale. _buildVerdict_ reads .length of this list as its PIPELINE-OK view
 * threshold, so this is the single source of truth for "how many view columns
 * the sheet should carry".
 */
function _viewFieldHeaders_() {
  return [
    'Upside %'
  ];
}

/**
 * v2.0.0 — the 5 Wave 3 Insights fields in API key form.
 * Mirrors core/insights_builder v7.0.0 backend output and Config
 * v1.7.0 HEADER_TO_KEY entries.
 */
function _insightsFieldKeys_() {
  return [
    'sector_relative_score',
    'conviction_score',
    'top_factors',
    'top_risks',
    'position_size_hint'
  ];
}

/**
 * v2.0.0 — the same 5 Insights fields in display-header form.
 * Matches the canonical headers wired in 00_Config.gs v1.7.0
 * HEADER_TO_KEY map.
 */
function _insightsFieldHeaders_() {
  return [
    'Sector-Adj Score',
    'Conviction Score',
    'Top Factors',
    'Top Risks',
    'Position Size Hint'
  ];
}

/**
 * v2.1.0 NEW — the 2 Decision Matrix fields in API key form.
 * Mirrors 02_Core v2.6.0 _DECISION_MATRIX_FIELD_ALIASES_ and
 * Config v1.7.0 HEADER_TO_KEY entries.
 *
 * Decision Matrix fields are DETERMINISTIC given upstream scoring
 * inputs — blanks indicate real propagation gaps. NOT treated as
 * best-effort by the v2.1.0 classification.
 *
 * Available for future Stage-level tracking (not wired into Stages
 * 1/3/4 in v2.1.0 — Stage 5 full-column scan with classification
 * surfaces DM blanks as Real, the existing INCOMPLETE-COLUMNS
 * verdict catches them correctly).
 */
function _decisionMatrixFieldKeys_() {
  return [
    'recommendation_detailed',
    'recommendation_priority'
  ];
}

/**
 * v2.1.0 NEW — the same 2 Decision Matrix fields in display-header form.
 * Matches 00_Config v1.7.0 HEADER_TO_KEY and 04_Format v2.7.0 CF rules.
 */
function _decisionMatrixFieldHeaders_() {
  return [
    'Recommendation Detail',
    'Reco Priority'
  ];
}

/**
 * v2.1.0 NEW — the 5 Candlestick fields in API key form.
 * Mirrors 02_Core v2.6.0 _CANDLESTICK_FIELD_ALIASES_ and Config
 * v1.7.0 HEADER_TO_KEY entries.
 *
 * Candlestick fields are BEST-EFFORT — core/candlesticks v1.0.0
 * legitimately returns null when OHLC history is insufficient or
 * signal too weak to classify. Blanks here are informational, not
 * contract violations.
 *
 * Available for future Stage-level tracking; in v2.1.0 used by
 * _isCandlestickFieldHeader_ for classification in
 * verifyAllColumnsComplete and _scanAllColumnsForSymbol_.
 */
function _candlestickFieldKeys_() {
  return [
    'candle_pattern',
    'candle_signal',
    'candle_strength',
    'candle_confidence',
    'recent_patterns_5d'
  ];
}

/**
 * v2.1.0 NEW — the same 5 Candlestick fields in display-header form.
 * Matches 00_Config v1.7.0 HEADER_TO_KEY and 04_Format v2.7.0 CF rules.
 * Header list duplicated in 09_AutoRefresh v1.3.0
 * _isCandlestickFieldHeader_ — keep both in sync if backend headers
 * change.
 */
function _candlestickFieldHeaders_() {
  return [
    'Candle Pattern',
    'Candle Signal',
    'Candle Strength',
    'Candle Confidence',
    'Recent Patterns (5D)'
  ];
}

/**
 * v2.1.0 NEW — classification helper. Returns true if the given
 * column header matches one of the 5 Candlestick fields
 * (whitespace-trimmed exact match). Mirrors 09_AutoRefresh v1.3.0
 * _isCandlestickFieldHeader_ for cross-layer symmetry.
 *
 * Rationale: core.candlesticks v1.0.0 emits null when OHLC history
 * is insufficient. Treating those blanks as "problems" would
 * generate false-positive WARN logs every refresh cycle. The
 * classification system surfaces Candlestick blanks as
 * informational/best-effort rather than concerning.
 *
 * Used by:
 *   - verifyAllColumnsComplete (Mode 3) — flags isBestEffort on
 *     each colStat and partitions problemCols accordingly
 *   - _scanAllColumnsForSymbol_ (Stage 5) — partitions blank cells
 *     into manual/bestEffort/concerning
 *
 * Decision Matrix headers ('Recommendation Detail', 'Reco Priority')
 * are NOT matched — they're deterministic and blanks there are
 * concerning.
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

/* =========================================================
 * v5.74 SCORING FIELD HELPERS (v2.2.0 NEW)
 *
 * The 7 Scoring v5.74 fields emitted by data_engine_v2 v5.74.0:
 *   provider_rating               — float (e.g. 4.2)
 *   scoring_recommendation_source — str  (e.g. "scoring_engine")
 *   scoring_schema_version        — str  (e.g. "v5.4.2")
 *   scoring_errors                — str  (INVERSE: "" = success;
 *                                          non-empty = engine had
 *                                          issues with this row)
 *   opportunity_source            — str  (e.g. "top10_selector")
 *   overall_score_raw             — float (pre-multiplier score)
 *   overall_penalty_factor        — float 0.0-1.0 (FRACTIONAL
 *                                          MULTIPLIER, NEVER a
 *                                          percent; engine identity:
 *                                          overall_score ==
 *                                          overall_score_raw *
 *                                          overall_penalty_factor)
 *
 * Mirrored from 00_Config v1.10.0 HEADER_TO_KEY entries and
 * schema_registry v2.10.0 column definitions.
 * ========================================================= */

/**
 * v2.2.0 NEW — the 7 Scoring v5.74 fields in API key form
 * (snake_case). Matches backend data_engine_v2 v5.74.0 +
 * scoring v5.4.2+ output.
 */
function _scoringV574FieldKeys_() {
  return [
    'provider_rating',
    'scoring_recommendation_source',
    'scoring_schema_version',
    'scoring_errors',
    'opportunity_source',
    'overall_score_raw',
    'overall_penalty_factor'
  ];
}

/**
 * v2.2.0 NEW — the same 7 Scoring v5.74 fields in display-header
 * (Title Case) form, for sheet lookup. Matches headers wired in
 * 00_Config.gs v1.10.0 HEADER_TO_KEY map.
 */
function _scoringV574FieldHeaders_() {
  return [
    'Provider Rating',
    'Scoring Reco Source',
    'Scoring Schema Version',
    'Scoring Errors',
    'Opportunity Source',
    'Overall Score (Raw)',
    'Overall Penalty Factor'
  ];
}

/**
 * v2.2.0 NEW — classification helper. Returns true if the given
 * column header is 'Scoring Errors' (whitespace-trimmed).
 *
 * Rationale: scoring_errors is an INVERSE signal in the v5.74
 * contract — empty string is the common-case SUCCESS state
 * (engine completed cleanly), non-empty indicates a per-row engine
 * issue worth investigating. Counting blank scoring_errors cells
 * as "concerning" would invert the signal's meaning and generate
 * false-positive WARNs on every healthy row.
 *
 * Used by _isExpectedBlankHeader_ to broaden the isBestEffort
 * classification under v5.74.
 *
 * @param {string} header  The column header text to check
 * @returns {boolean}      True if header is 'Scoring Errors'
 */
function _isScoringErrorsHeader_(header) {
  if (!header) return false;
  return String(header).trim() === 'Scoring Errors';
}

/**
 * v2.2.0 NEW — combined classification helper. Returns true if
 * the given column header is in the v5.74-broadened "expected
 * blank" set:
 *
 *   - Any of the 5 Candlestick fields (engine-null when OHLC
 *     history insufficient — preserved from v2.1.0)
 *   - 'Scoring Errors' (INVERSE signal: blank == success — v2.2.0)
 *
 * Used by _scanAllColumnsForSymbol_ (Stage 5) and
 * verifyAllColumnsComplete (Mode 3) to set the isBestEffort flag
 * on blank cells / colStat entries. Replaces the direct call to
 * _isCandlestickFieldHeader_ at those two sites.
 *
 * _isCandlestickFieldHeader_ itself is preserved byte-identical
 * for cross-file symmetry with 09_AutoRefresh v1.3.0
 * (Tier 1 frozen tag).
 *
 * @param {string} header  The column header text to check
 * @returns {boolean}      True if the header is expected to often
 *                         be blank as part of normal v5.74
 *                         operation
 */
function _isExpectedBlankHeader_(header) {
  if (!header) return false;
  var h = String(header).trim();
  return _isCandlestickFieldHeader_(h) ||
    _isScoringErrorsHeader_(h) ||
    h === 'Block Reason' ||
    h === 'Warnings';
}

/**
 * v2.2.0 NEW — counts how many of the 7 Scoring v5.74 fields are
 * present in the raw backend response (Stage 1 row_objects).
 *
 * Returns an integer 0-7.
 *
 * INVERSE handling: scoring_errors is counted as "present" if the
 * key exists in row_objects[0], REGARDLESS of its value. The
 * column existing in the backend contract is what matters — the
 * empty string is the expected success case, not a missing field.
 *
 * Other 6 fields: standard "non-null, non-undefined, non-empty"
 * count.
 *
 * @param {object} stage1   The stage1 object from _inspectStage1_
 * @returns {number}        Count 0-7 of present v5.74 fields
 */
function _scoringV574FieldsBackendHas_(stage1) {
  if (!stage1 || !stage1.rowObjectsScoringV574Values) return 0;
  var values = stage1.rowObjectsScoringV574Values;
  var count = 0;
  Object.keys(values).forEach(function (k) {
    if (k === 'scoring_errors') {
      // INVERSE: counts as "present" if the key was in the response,
      // i.e. if it appears in the values object at all (even with "")
      if (k in values) count++;
    } else if (values[k] !== null && values[k] !== undefined && values[k] !== '') {
      count++;
    }
  });
  return count;
}

/**
 * v2.2.0 NEW — counts how many of the 7 Scoring v5.74 fields are
 * present after normalizeTablePayload_ (Stage 3 viewValues
 * equivalent for v5.74 group).
 *
 * Returns an integer 0-7.
 *
 * Same INVERSE handling as _scoringV574FieldsBackendHas_:
 * scoring_errors counts as "present" if the key was in the
 * normalized row_object, regardless of value.
 *
 * @param {object} stage3   The stage3 object from _inspectStage3_
 * @returns {number}        Count 0-7 of present v5.74 fields
 */
function _scoringV574FieldsNormalizeHas_(stage3) {
  if (!stage3 || !stage3.scoringV574Values) return 0;
  var values = stage3.scoringV574Values;
  var count = 0;
  Object.keys(values).forEach(function (k) {
    if (k === 'scoring_errors') {
      if (k in values) count++;
    } else if (values[k] !== null && values[k] !== undefined && values[k] !== '') {
      count++;
    }
  });
  return count;
}

/**
 * v2.2.0 NEW — counts how many of the 7 Scoring v5.74 fields are
 * present in the sheet snapshot (Stage 4).
 *
 * Returns an integer 0-7.
 *
 * INVERSE handling: 'Scoring Errors' header counts as "present" if
 * it exists in the sheet (value != '(column not present)' marker),
 * regardless of cell value. For the other 6, standard non-blank
 * check.
 *
 * @param {object} snapshot   The sheetSnapshot object from
 *                            _readSheetSnapshot_
 * @returns {number}          Count 0-7 of present v5.74 fields
 */
function _scoringV574FieldsSheetHas_(snapshot) {
  if (!snapshot || !snapshot.ok || !snapshot.scoringV574Values) return 0;
  var values = snapshot.scoringV574Values;
  var count = 0;
  Object.keys(values).forEach(function (h) {
    var v = values[h];
    if (h === 'Scoring Errors') {
      // INVERSE: counts as "present" if the column exists in the
      // sheet (regardless of cell value being blank for clean rows)
      if (v !== '(column not present)') count++;
    } else if (v !== null && v !== undefined && String(v).trim() !== '' &&
               String(v) !== '(column not present)') {
      count++;
    }
  });
  return count;
}

/* =========================================================
 * INVESTABILITY GATE FIELD HELPERS (v2.3.0 NEW)
 * ========================================================= */

function _investabilityGateFieldKeys_() {
  return [
    'forecast_source',
    'data_quality_score',
    'forecast_reliability_score',
    'provider_engine_conflict',
    'conflict_type',
    'final_decision_basis',
    'investability_status',
    'final_action',
    'block_reason'
  ];
}

function _investabilityGateFieldHeaders_() {
  return [
    'Forecast Source',
    'Data Quality Score',
    'Forecast Reliability Score',
    'Provider/Engine Conflict',
    'Conflict Type',
    'Final Decision Basis',
    'Investability Status',
    'Final Action',
    'Block Reason'
  ];
}

function _investabilityGateFieldsBackendHas_(stage1) {
  if (!stage1 || !stage1.rowObjectsInvestabilityGateValues) return 0;
  return _countPresentDiagValues_(stage1.rowObjectsInvestabilityGateValues);
}

function _investabilityGateFieldsNormalizeHas_(stage3) {
  if (!stage3 || !stage3.investabilityGateValues) return 0;
  return _countPresentDiagValues_(stage3.investabilityGateValues);
}

function _investabilityGateFieldsSheetHas_(snapshot) {
  if (!snapshot || !snapshot.ok || !snapshot.investabilityGateValues) return 0;
  var values = snapshot.investabilityGateValues;
  var count = 0;
  Object.keys(values).forEach(function (h) {
    var v = values[h];
    if (v !== null && v !== undefined && String(v) !== '(column not present)') {
      if (h === 'Block Reason') {
        count++;
      } else if (String(v).trim() !== '') {
        count++;
      }
    }
  });
  return count;
}

function _countPresentDiagValues_(values) {
  var count = 0;
  Object.keys(values || {}).forEach(function (k) {
    var v = values[k];
    if (k === 'block_reason') {
      if (k in values) count++;
    } else if (v !== null && v !== undefined && String(v).trim() !== '') {
      count++;
    }
  });
  return count;
}