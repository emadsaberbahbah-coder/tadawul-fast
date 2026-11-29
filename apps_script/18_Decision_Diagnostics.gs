/**
 * ============================================================================
 * 18_Decision_Diagnostics.gs — End-to-end decision-chain health check
 * Version: 1.4.1   (TFB Final Execution Plan v5.0 — Phase P8)
 * Runtime: ES5 ONLY (V8 exceptions are 01_Menu.gs / 03_Schema.gs only).
 * ============================================================================
 *
 * v1.4.1 CHANGES  (2026-08-11 — FALSE BACKEND WARN KILLED + PANEL
 *                  CONTRACT CAUGHT UP TO DT10 v1.8.8 + OBSERVED REFRESH)
 * ------------------------------------------------------------------------------
 * (1) FALSE WARN, every run, on a perfectly configured system: the CONFIG
 *     'Backend URL' check warned whenever the RESOLVED url string-equaled
 *     DD_DEFAULT_BACKEND — but the operator's canonical TFB_BASE_URL IS
 *     that same production URL, so the 00_Config v1.12.6 adapter path
 *     (getBackendUrl_) resolved correctly and still read
 *     'hardcoded default — set BACKEND_URL script property'. The check now
 *     warns on the SOURCE, not the string: new ddBackendUrlSource_()
 *     re-walks the exact ddBackendUrl_ resolution order and returns
 *     'config' | 'property' | 'default'; only 'default' warns.
 * (2) PANEL CONTRACT: DD_T10_PANEL_LABELS_FALLBACK verified 17 'T10:'
 *     labels while 16_Decision_Top10 v1.8.8 DT10_PANEL carries 23 (v1.2.7
 *     Require Investable + the five v1.3.0 stability knobs) and
 *     15_Lists_Config v1.3.3 now seeds all 23 — the six new labels were
 *     invisible to diagnostics. Appended verbatim; the PASS text derives
 *     its count from the list ('/17' literal removed).
 * (3) DD_OBSERVED_* informational baselines refreshed to the 2026-08-11
 *     live deploy (route 4.16.0, opportunity_builder 1.10.3,
 *     portfolio_actions 1.7.4 — req 4d20c841fd26). FLOORS untouched per
 *     the v1.1.0 ruling.
 * (4) HYGIENE: this revision's source round-tripped through Word, which
 *     salted 2,481 U+00A0 (NBSP) into indentation; all normalized. ES5.
 *     ZERO functions removed; ONE added (ddBackendUrlSource_).
 * ------------------------------------------------------------------------------
 * v1.4.0 CHANGES  (LIVE-/health SHAPE + PD ACTION LOG SHIPPED)
 * ------------------------------------------------------------------------------
 * EVIDENCE (2026-07-12, live probes): (a) GET /health on the production
 * service now returns app_version / entry_version / service_version /
 * engine_version — and NO `version` key at all (full JSON pasted from the
 * operator's own curl, engine_version "5.115.0"). ddCheckBackend_ read ONLY
 * health.json.version, so the /health detail line has been silently dropping
 * the engine version — the single most direct signal for the deploy-banner-
 * vs-live-import failure class this module exists to catch. (b) The
 * "_Portfolio_Action_Log absent — planned to move into 10" hint is STALE:
 * 10_My_Portfolio v1.5.9 SHIPPED the cockpit-owned _Portfolio_Action_Log
 * (26 logged rows in the 2026-07-12 workbook export). The absence hint must
 * name the real creator, exactly like the other two logs.
 *
 *  1. NEW pure helper ddPickVersion_(obj, keys): first non-empty value among
 *     the given keys, returned as { value, key } — node-testable, added to
 *     ddSelfTest (legacy {version} shape, live {engine_version} shape, {}).
 *  2. ddCheckBackend_ /health detail: engine version resolved via
 *     ddPickVersion_(json, ['version','engine_version','app_version',
 *     'service_version']); when the winning key is not the legacy 'version',
 *     the detail names it — e.g. "engine 5.115.0 (engine_version)" — so a
 *     future shape change is visible, never silent. PASS/FAIL semantics
 *     unchanged (the version was always informational on this check).
 *  3. The '(first call wakes the free tier)' suffix is corrected to
 *     '(first call may be slow on a cold start)' — the service runs on a
 *     paid plan now; the old wording asserted a hosting tier that is no
 *     longer true.
 *  4. ddCheckLogs_: _Portfolio_Action_Log absence now reads "not created
 *     yet — refreshPortfolioDecision (10 v1.5.9) writes it (cockpit-owned)";
 *     the section comment drops the capability-gap language. WARN severity
 *     on absence is retained — same semantics as the other two logs.
 * All 21 v1.3.0 functions carried verbatim; ONE function added
 * (ddPickVersion_); ONE body edited (ddCheckBackend_ detail); ONE hint
 * string + comment edited (ddCheckLogs_); ddSelfTest extended. Floors and
 * OBSERVED baselines UNTOUCHED (no new route/opp/pf live confirmations in
 * this revision's evidence set). node --check + ES6-token scan +
 * function-inventory diff verified before delivery.
 *
 * v1.3.0 CHANGES  (LEDGER ERA: 17 retired, 21_Portfolio_Ledger wired in)
 * ------------------------------------------------------------------------------
 * CONTEXT (2026-07-10): the decision-audit architecture changed underneath
 * this module. 16_Decision_Top10 v1.3.1 now OWNS _Selection_Log (appends its
 * rendered board in-memory every run — the sheet-scraping 17_Selection_Log.gs
 * is retired and will be DELETED). 21_Portfolio_Ledger v1.0.0 rebuilt
 * _Portfolio_CostBasis as the source-of-truth investment ledger (auto
 * dividends via _Dividend_Log, freeze-on-Inactive, ACTIVE-only feeder into
 * My_Portfolio via syncLedgerToPortfolio — superseding 14's
 * seedPortfolioInputsFromCostBasis_ path). Left unrevised, this module would
 * perpetually WARN on 17's four vanished entry points, credit a deleted
 * function as the _Selection_Log creator, and point the cost-basis fix at
 * the superseded seed path.
 *
 *  1. DD_WIRING: the 17_Selection_Log.gs entry is REPLACED by
 *     21_Portfolio_Ledger.gs (buildPortfolioLedgerLayout /
 *     refreshPortfolioLedger / syncLedgerToPortfolio / plSelfTest).
 *     DEPLOY ORDER: paste 21 BEFORE this file, else WIRING warns honestly.
 *     14_Portfolio_PnL stays listed (file still present); its feeder role is
 *     superseded but its audit/clean entry points remain live.
 *  2. NEW SECTION [3b] LEDGER (ddCheckLedger_, +1 function): read-only check
 *     of _Portfolio_CostBasis — v2 layout fingerprint (header row 4
 *     'Symbol'..'Holding Days'; a v1 seed layout is named as such), lot
 *     counts split active / closed / pending-finalize (pending>0 = WARN:
 *     Inactive rows missing Sell Date/Price are deliberately unfinalized),
 *     and the B2 last-refresh recency line.
 *  3. ddCheckLogs_ body: per-log creator hints replace the one-size line —
 *     _Selection_Log is created by refreshDecisionTop10 (16 v1.3.1);
 *     _Portfolio_Action_Log absence now reads "17 retired; PD action
 *     logging is planned to move into 10_My_Portfolio" (WARN is kept: the
 *     capability gap is real until that port ships); _Dividend_Log (NEW,
 *     third entry) is created by the first refreshPortfolioLedger run.
 *     Header/recency semantics unchanged ('Logged At' anchor fits all 3).
 *  4. ddCheckSources_ cost-basis detail: the fill action is now "run
 *     refreshPortfolioLedger (21)" — the ledger's ACTIVE lots are the
 *     feeder; tfbAuditPortfolioInputs stays referenced for the per-symbol
 *     breakdown while 14 remains installed. Severity logic unchanged.
 *  5. OBSERVED baselines refreshed per their contract (floors UNTOUCHED per
 *     the v1.1.0 ruling): opportunity_builder 1.0.19 -> 1.0.23 (confirmed
 *     live 2026-07-10, T10 status line, req d2c0445a-b62);
 *     portfolio_actions 1.0.4 -> 1.0.5 (confirmed 2026-07-09, PD status
 *     line); route 4.11.0 re-confirmed 2026-07-10.
 * All 20 v1.2.0 functions carried verbatim; ONE function added
 * (ddCheckLedger_); TWO bodies extended (ddCheckLogs_, ddCheckSources_
 * detail string); ONE section call added in tfbDecisionDiagnostics; DD_WIRING
 * + observed constants + header updated. node --check + ES6-token scan +
 * function-inventory diff verified before delivery.
 *
 * v1.2.0 CHANGES  (OBSERVED-BASELINE REFRESH — constants only, zero logic change)
 * ------------------------------------------------------------------------------
 * WHY: the DD_OBSERVED_* constants are the "last-CONFIRMED production build"
 * drift baseline (their documented contract: update when a newer deploy is
 * verified live). Production has moved well past the v1.1.0 baseline and was
 * verified live on 2026-07-02 (boot log + green sync run 28572078147):
 *   route (advanced_analysis)  4.9.0  -> 4.11.0
 *   opportunity_builder        1.0.9  -> 1.0.19  (panel defaults 10/10)
 *   portfolio_actions          1.0.4  -> 1.0.4   (unchanged; re-confirmed)
 * Left stale, the BEHIND-last-observed drift note could not flag a regression
 * to (say) 1.0.12 — it would still read as ahead of the 1.0.9 baseline.
 * FLOORS (DD_EXPECT_*) are deliberately UNCHANGED per the v1.1.0 ruling:
 * raising a floor to the currently-deployed build would false-FAIL a valid
 * older-but-sufficient deploy. Panel checks are label-keyed and value-agnostic,
 * so the Max Selected / Max Per Market 10/10 recalibration (15_Lists_Config
 * v1.2.0, 16_Decision_Top10 v1.2.6, opportunity_builder v1.0.19) requires no
 * change here. Three constants + header/version strings changed; all 20
 * functions carried verbatim; zero logic edits.
 *
 * v1.1.0 CHANGES  (data + strategy alignment — additive, zero removals)
 * --------------------------------------------------------------------
 * All 19 v1.0.1 functions are carried verbatim; v1.1.0 ADDS one pure helper
 * (ddScanGhostHeaderRows_) and enriches three existing section reporters. No
 * pass/fail SEMANTICS change for any pre-existing check — the additions are
 * new signals and richer detail strings only.
 *
 *  1. VERSION DRIFT VISIBILITY (alignment, NOT a floor change). The live
 *     backend now reports route v4.9.0 / opportunity_builder v1.0.9 /
 *     portfolio_actions v1.0.4. The FLOORS are deliberately LEFT at the
 *     contract minimums (route>=4.8.0, opp>=1.0.5, pf>=1.0.1) — raising a floor
 *     to the currently-deployed build would convert a valid older-but-
 *     sufficient deploy into a false FAIL, and the route floor in particular
 *     cannot be tightened without the route handler source (unchanged from the
 *     v1.0.1 reasoning). Instead, three OBSERVED-version constants record the
 *     last-confirmed production build, and each backend version check now
 *     reports "live X vs floor >= Y (last observed Z)" plus a "BEHIND last-
 *     observed" note if a deploy ever regresses below Z while still clearing the
 *     hard floor. This gives deploy-drift visibility without weakening or over-
 *     tightening the gate.
 *  2. GHOST-ROW DETECTION (data defect #2). ddCheckSources_ now scans the
 *     My_Portfolio Symbol column for the literal header token ("Symbol" /
 *     "Ticker") — the row-10 half-header ghost signature. Because the
 *     HIDE-UNHELD refresh filter (10_My_Portfolio.gs v1.5.6+) drops the literal
 *     "Symbol" from the upsert payload, the ghost can never be pruned by a
 *     refresh; it must be deleted directly. The new SOURCES check names the
 *     offending sheet row(s). Logic lives in the pure, node-testable
 *     ddScanGhostHeaderRows_ (covered by ddSelfTest).
 *  3. COST-BASIS COVERAGE CLARITY (data defect #1). The My_Portfolio manual-
 *     input check is renamed "cost-basis coverage" and its detail now shows the
 *     numeric Position-Qty coverage as a percentage and points explicitly at
 *     reconciling _Portfolio_CostBasis (the single data action that fills the
 *     blank-P&L holdings). Severity logic is unchanged.
 *  4. LOG RECENCY (strategy substrate). ddCheckLogs_ now reports the most-recent
 *     "Logged At" timestamp for each decision log. The _Selection_Log /
 *     _Portfolio_Action_Log trails are the durable memory the Calibrator and
 *     self-learning loop consume once the Performance_Log cohorts mature, so
 *     surfacing their freshness is a readiness signal, not decoration.
 *
 * Read-only contract, empty-body backend probes, and the decision-owned skip
 * are all unchanged. ES5-only; node --check + ES6-token scan + function-
 * inventory diff (19 carried verbatim, +1 helper) verified before delivery.
 *
 * v1.0.1 CHANGES  (accuracy of the guardrails — no structural change)
 * ------------------------------------------------------------------
 *  - ddCompareVersions_ now tolerates a leading 'v' on EITHER operand. The
 *    backend reports versions WITH the prefix (GET /health returns
 *    "v5.90.0"); the route meta very likely follows suit. Without the strip,
 *    'v4.8.0' parsed as an non-numeric major and compared as OLDER than the
 *    expected '4.8.0', so a perfectly current route could read FAIL. The strip
 *    can only fix false-fails (it is a no-op on un-prefixed strings).
 *  - Backend version FLOORS corrected to the live decision contract: the
 *    Engine ROI % display column the frontend now carries (16_Decision_Top10
 *    SELECTED table / 10_My_Portfolio PD ACTION table) is served by
 *    opportunity_builder >= 1.0.5 and portfolio_actions >= 1.0.1. The previous
 *    floors (opp >= 1.0.1, pf >= 1.0.0) predated that column and would pass a
 *    builder too old to populate it. A too-old-but-present builder reads WARN
 *    (not FAIL) — the column simply degrades to blank. The route floor stays
 *    4.8.0: the route handler that stamps meta.route is not in hand to verify a
 *    newer minimum, and >= 4.8.0 still passes a route that has since advanced.
 *  - DD_WIRING labels no longer embed other files' versions. That check is
 *    typeof-only (it never validated a version), so embedded versions just went
 *    stale (the v1.0.0 labels still read 10 v1.5.0 / 14 v2.1.0 — actually
 *    v1.5.7 / v2.1.1). Each file's authoritative version lives in its own
 *    header; the report shows only which entry points are loaded.
 *  - GET /health now surfaces the live engine version in its detail line, the
 *    most direct signal for the deploy-banner-vs-live-import class this module
 *    exists to catch.
 *
 * WHY THIS FILE EXISTS
 * --------------------
 * Every production incident in the decision pipeline so far has been
 * CROSS-LAYER: a route registered but filtered by main.py's mount allowlist;
 * a module deployed but the live container still importing the old version;
 * selector budgets starving the pool; a named range missing so panels fall
 * back silently; manual inputs corrupted by a retired bug. Per-module
 * self-tests (dt10SelfTest / pdSelfTest / slSelfTest / tfbAuditPortfolioInputs)
 * each see one layer. This module walks the WHOLE chain in one read-only
 * pass and writes a single PASS/WARN/FAIL report:
 *
 *   [1] CONFIG    backend URL + token; named ranges TFB_PANEL_DEFAULTS
 *                 (the 17 'T10:' + 7 'PF:' labels), TFB_FX_LOOKUP (SAR
 *                 anchor + positive rates), TFB_DESIGN_TOKENS.
 *   [2] BACKEND   GET /health (engine up, version); POST {} to
 *                 /sheet-rows/opportunity-candidates and
 *                 /sheet-rows/portfolio-actions — expects honest
 *                 empty/no_candidates statuses and reads the live
 *                 route/builder versions out of meta.route (catches the
 *                 deploy-banner-vs-live-import class of failure from GAS).
 *   [3] SOURCES   ML / GM / CFX / MF presence, row counts, pool-critical
 *                 headers; My_Portfolio 122-width + Position Qty / Avg Cost
 *                 fill counts (what the PD pool will actually send); v1.1.0
 *                 also flags half-header ghost rows in the Symbol column.
 *   [4] DECISION  Top_10_Investments + Portfolio_Decision panels intact
 *                 (every expected label present), last-run status lines.
 *   [3b] LEDGER   _Portfolio_CostBasis v2 layout fingerprint, lot counts
 *                 (active / closed / pending-finalize) and last-refresh
 *                 recency (v1.3.0).
 *   [5] LOGS      _Selection_Log / _Portfolio_Action_Log / _Dividend_Log
 *                 header schema and most-recent logged-at recency.
 *   [6] WIRING    typeof presence of the suite's entry points across files
 *                 (15 / 16 / 10 / 14 / 21) — catches a missing or stale
 *                 file in the Apps Script project.
 *
 * READ-ONLY by contract: the only sheet it writes is its own
 * '_Decision_Diagnostics' report tab. No decision page, source page, log,
 * or named range is mutated. Backend probes use empty bodies, which the
 * v4.7.x/v4.8.x routes answer with honest-empty payloads (L13) — no pool
 * scan, no selector run, no quota burn.
 *
 * NOTE ON FREE-TIER COLD STARTS: the first backend call after idle can take
 * 30-60s while Render wakes the service. The /health probe runs FIRST as the
 * warm-up; the two POST probes after it reflect warm latency.
 *
 * EXPECTED VERSIONS (FLOORS — bump only when a newer minimum is REQUIRED):
 *   route >= 4.8.0, opportunity_builder >= 1.0.5, portfolio_actions >= 1.0.1
 * OBSERVED IN PRODUCTION (informational drift baseline — v1.1.0):
 *   route 4.11.0, opportunity_builder 1.0.23, portfolio_actions 1.0.5  (v1.3.0)
 *
 * ENTRY POINTS (wire into 01_Menu.gs; no onOpen here):
 *   tfbDecisionDiagnostics()  — full chain, writes the report sheet
 *   ddSelfTest()              — pure-helper dry checks only, no network
 * ============================================================================
 */

var DD_VERSION = '1.4.1';
var DD_REPORT_SHEET = '_Decision_Diagnostics';
var DD_DEFAULT_BACKEND = 'https://tadawul-fast-bridge.onrender.com';

/* Floors — the MINIMUM versions that satisfy the live decision contract
 * (Engine ROI % display). Left unchanged in v1.1.0 on purpose: raising a floor
 * to the currently-deployed build would false-FAIL a valid older-but-
 * sufficient deploy. See header note 1. */
var DD_EXPECT_ROUTE_VERSION = '4.8.0';
var DD_EXPECT_OPP_VERSION = '1.0.5';   /* Engine ROI % display floor (opportunity_builder) */
var DD_EXPECT_PF_VERSION = '1.0.1';    /* Engine ROI % display floor (portfolio_actions) */

/* v1.1.0 — last-CONFIRMED production build (informational drift baseline, NOT
 * a floor). Update these when a newer deploy is verified live. A live version
 * at/above the floor but BELOW the observed value flags a "BEHIND last-
 * observed" note — a deploy regression that still clears the hard minimum. */
var DD_OBSERVED_ROUTE_VERSION = '4.16.0';  /* v1.4.1: confirmed live 2026-08-11 (req 4d20c841fd26) */
var DD_OBSERVED_OPP_VERSION = '1.10.3';   /* v1.4.1: confirmed live 2026-08-11 (req 4d20c841fd26) */
var DD_OBSERVED_PF_VERSION = '1.7.4';     /* v1.4.1: = HEAD PORTFOLIO_ACTIONS_VERSION, deploy of 2026-08-11 */

var DD_T10_SHEET = 'Top_10_Investments';
var DD_PD_SHEET = 'Portfolio_Decision';
var DD_T10_LOG = '_Selection_Log';
var DD_PD_LOG = '_Portfolio_Action_Log';
var DD_DIV_LOG = '_Dividend_Log';          /* v1.3.0: 21_Portfolio_Ledger */
var DD_LEDGER_SHEET = '_Portfolio_CostBasis';
var DD_SOURCE_PAGES = ['Market_Leaders', 'Global_Markets', 'Commodities_FX',
                       'Mutual_Funds'];

/* Pool-critical headers every source page must expose (16_Decision_Top10
 * sends these; tolerant resolution, but their absence guts the pool). */
var DD_SOURCE_KEY_HEADERS = ['Symbol', 'Name', 'Current Price',
  'Expected ROI 12M', 'Forecast Reliability Score', 'Data Quality Score'];

/* Panel contracts — labels mirror 16_Decision_Top10.gs DT10_PANEL and
 * 10_My_Portfolio.gs PD_PANEL; live globals preferred at runtime. The labels
 * are stable across the Engine ROI % rollout (that added a TABLE column, not a
 * panel input), so these fallbacks hold for 16 v1.0.1 / 10 v1.5.7. */
var DD_T10_PANEL_LABELS_FALLBACK = ['T10: Universe Scope', 'T10: Max Selected',
  'T10: Period (Months)', 'T10: Required ROI %',
  'T10: Required Annualized ROI %', 'T10: Risk Profile',
  'T10: Min Reliability', 'T10: Min Data Quality', 'T10: Min Risk/Reward',
  'T10: Max Risk Level', 'T10: Allow Conflict', 'T10: Allow Negative News',
  'T10: Allow Negative Sector', 'T10: Max Per Sector', 'T10: Max Per Market',
  'T10: Include Portfolio Holdings', 'T10: Base Currency',
  'T10: Require Investable', 'T10: Stability Enabled',
  'T10: Stability Confirm Days', 'T10: Stability Exit Days',
  'T10: Stability Rank Buffer', 'T10: Stability Smooth Days',
  'Cash Available (SAR)', 'Pending Proceeds (SAR)', 'Pool Source',
  'Pool Limit'];
var DD_PF_PANEL_LABELS_FALLBACK = ['PF: Cash Available SAR',
  'PF: Target Cash %', 'PF: Max Position %', 'PF: Max Sector %',
  'PF: Min Reliability to Add', 'PF: Min DQ to Add', 'PF: Rebalance Mode'];

/* The suite's cross-file wiring (file -> entry points expected global). The
 * check is typeof-only; each file's version is in its own header, not here. */
var DD_WIRING = [
  { file: '15_Lists_Config.gs', fns: ['buildListsConfig'] },
  { file: '16_Decision_Top10.gs',
    fns: ['buildDecisionTop10Layout', 'refreshDecisionTop10',
          'dt10SelfTest'] },
  { file: '10_My_Portfolio.gs',
    fns: ['buildPortfolioDecisionLayout', 'refreshPortfolioDecision',
          'pdSelfTest'] },
  { file: '14_Portfolio_PnL.gs',
    fns: ['seedPortfolioInputsFromCostBasis_', 'tfbAuditPortfolioInputs',
          'tfbCleanCorruptManualInputs'] },
  { file: '21_Portfolio_Ledger.gs',
    fns: ['buildPortfolioLedgerLayout', 'refreshPortfolioLedger',
          'syncLedgerToPortfolio', 'plSelfTest'] }
];

/* ---- pure helpers (node-testable) ----------------------------------------- */

function ddTrim_(v) {
  return String(v === null || v === undefined ? '' : v).replace(
      /^\s+|\s+$/g, '');
}

function ddCheck_(section, name, level, detail) {
  return { section: section, name: name, level: level,
           detail: detail === null || detail === undefined ? ''
                                                           : String(detail) };
}

/** 'PASS' < 'WARN' < 'FAIL' rollup. */
function ddWorst_(checks) {
  var worst = 'PASS';
  for (var i = 0; i < checks.length; i++) {
    if (checks[i].level === 'FAIL') { return 'FAIL'; }
    if (checks[i].level === 'WARN') { worst = 'WARN'; }
  }
  return worst;
}

/**
 * Compare dotted versions: -1 / 0 / +1 (null-safe; null counts as older).
 * A leading 'v'/'V' on either operand is stripped first — the backend stamps
 * versions as "v5.90.0", and comparing that against an un-prefixed expected
 * must not parse the major as non-numeric and read as older.
 */
function ddCompareVersions_(a, b) {
  var pa = ddTrim_(a).replace(/^[vV]/, '').split('.');
  var pb = ddTrim_(b).replace(/^[vV]/, '').split('.');
  var n = Math.max(pa.length, pb.length);
  for (var i = 0; i < n; i++) {
    var x = parseInt(pa[i] || '0', 10);
    var y = parseInt(pb[i] || '0', 10);
    if (isNaN(x)) { x = -1; }
    if (isNaN(y)) { y = -1; }
    if (x < y) { return -1; }
    if (x > y) { return 1; }
  }
  return 0;
}

/**
 * v1.4.0 NEW — pure, node-testable. First non-empty string among obj[keys],
 * returned as { value: <string>, key: <winning key> } — or
 * { value: '', key: '' } when none hit. WHY: the live /health payload
 * (verified 2026-07-12) carries engine_version / app_version /
 * service_version and NO legacy `version` key; reading only .version
 * silently blanked the engine line in the /health detail.
 */
function ddPickVersion_(obj, keys) {
  var o = obj || {};
  var ks = keys || [];
  for (var i = 0; i < ks.length; i++) {
    var v = o[ks[i]];
    if (v !== null && v !== undefined && ddTrim_(v) !== '') {
      return { value: ddTrim_(v), key: ks[i] };
    }
  }
  return { value: '', key: '' };
}

/** Which expected labels are missing from a list of found labels. */
function ddMissingLabels_(expected, found) {
  var have = {};
  for (var i = 0; i < (found || []).length; i++) {
    have[ddTrim_(found[i])] = true;
  }
  var missing = [];
  for (var j = 0; j < expected.length; j++) {
    if (!have[ddTrim_(expected[j])]) { missing.push(expected[j]); }
  }
  return missing;
}

/**
 * v1.1.0 NEW — pure, node-testable. Given an array of Symbol-column cell
 * values (data rows only, top-to-bottom), return the 0-based indices whose
 * value is a literal header token ("Symbol" / "Ticker"). That is the row-10
 * half-header ghost signature: a corrupt row whose first cell carries the
 * column header instead of a real ticker. The HIDE-UNHELD refresh filter
 * (10_My_Portfolio.gs v1.5.6+) drops the literal "Symbol" from the upsert
 * payload, so the upsert never prunes such a row — it must be deleted
 * directly (or via 14_Portfolio_PnL.gs tfbDeleteGhostRows_ if installed).
 */
function ddScanGhostHeaderRows_(symbolValues) {
  var ghosts = [];
  var vals = symbolValues || [];
  for (var i = 0; i < vals.length; i++) {
    var t = ddTrim_(vals[i]).toLowerCase();
    if (t === 'symbol' || t === 'ticker') { ghosts.push(i); }
  }
  return ghosts;
}

/* ---- runtime helpers -------------------------------------------------------- */

function ddBackendUrl_() {
  try {
    if (typeof getBackendUrl_ === 'function') {
      var u = getBackendUrl_();
      if (u) { return String(u).replace(/\/+$/, ''); }
    }
  } catch (e1) {}
  try {
    var props = PropertiesService.getScriptProperties();
    var keys = ['BACKEND_URL', 'TFB_BACKEND_URL', 'BACKEND_BASE_URL'];
    for (var i = 0; i < keys.length; i++) {
      var v = props.getProperty(keys[i]);
      if (v) { return String(v).replace(/\/+$/, ''); }
    }
  } catch (e2) {}
  return DD_DEFAULT_BACKEND;
}

/* v1.4.1: WHERE ddBackendUrl_ resolved from — 'config' (00_Config adapter /
 * TFB_BASE_URL), 'property' (legacy BACKEND_URL-family script property) or
 * 'default' (the hardcoded fallback). Mirrors ddBackendUrl_'s resolution
 * order exactly; only 'default' is a misconfiguration worth a WARN. */
function ddBackendUrlSource_() {
  try {
    if (typeof getBackendUrl_ === 'function') {
      var u = getBackendUrl_();
      if (u) { return 'config'; }
    }
  } catch (e1) {}
  try {
    var props = PropertiesService.getScriptProperties();
    var keys = ['BACKEND_URL', 'TFB_BACKEND_URL', 'BACKEND_BASE_URL'];
    for (var i = 0; i < keys.length; i++) {
      var v = props.getProperty(keys[i]);
      if (v) { return 'property'; }
    }
  } catch (e2) {}
  return 'default';
}

function ddAppToken_() {
  try {
    if (typeof getAppToken_ === 'function') {
      var t = getAppToken_();
      if (t) { return String(t); }
    }
  } catch (e1) {}
  try {
    var props = PropertiesService.getScriptProperties();
    var keys = ['APP_TOKEN', 'TFB_APP_TOKEN', 'X_APP_TOKEN'];
    for (var i = 0; i < keys.length; i++) {
      var v = props.getProperty(keys[i]);
      if (v) { return String(v); }
    }
  } catch (e2) {}
  return '';
}

function ddFetchJson_(method, path, body) {
  var url = ddBackendUrl_() + path;
  var options = {
    method: method,
    muteHttpExceptions: true,
    followRedirects: true,
    headers: {}
  };
  if (method === 'post') {
    options.contentType = 'application/json';
    options.payload = JSON.stringify(body || {});
  }
  var token = ddAppToken_();
  if (token) { options.headers['X-APP-TOKEN'] = token; }
  var t0 = new Date().getTime();
  var resp = UrlFetchApp.fetch(url, options);
  var ms = new Date().getTime() - t0;
  var json = null;
  try { json = JSON.parse(resp.getContentText() || ''); } catch (e) {}
  return { code: resp.getResponseCode(), json: json, ms: ms, url: url };
}

function ddNamedRange_(ss, name) {
  try { return ss.getRangeByName(name); } catch (e) { return null; }
}

/* ---- section runners --------------------------------------------------------- */

function ddCheckConfig_(ss, checks) {
  var url = ddBackendUrl_();
  /* v1.4.1: warn on the SOURCE, not the string — the canonical TFB_BASE_URL
   * legitimately equals the production default (see header WHY (1)). */
  var urlSrc = ddBackendUrlSource_();
  checks.push(ddCheck_('CONFIG', 'Backend URL',
      urlSrc === 'default' ? 'WARN' : 'PASS',
      url + (urlSrc === 'default'
          ? ' (hardcoded default — set TFB_BASE_URL script property)'
          : ' (' + urlSrc + ')')));
  checks.push(ddCheck_('CONFIG', 'App token',
      ddAppToken_() ? 'PASS' : 'WARN',
      ddAppToken_() ? 'present' : 'NOT SET — backend may answer 401'));

  var pd = ddNamedRange_(ss, 'TFB_PANEL_DEFAULTS');
  if (!pd) {
    checks.push(ddCheck_('CONFIG', 'TFB_PANEL_DEFAULTS', 'FAIL',
        'named range missing — run buildListsConfig (15_Lists_Config.gs)'));
  } else {
    var labels = [];
    var vals = pd.getValues();
    for (var i = 0; i < vals.length; i++) {
      var l = ddTrim_(vals[i][0]);
      if (l) { labels.push(l); }
    }
    var t10exp = [];
    var j;
    for (j = 0; j < DD_T10_PANEL_LABELS_FALLBACK.length; j++) {
      if (DD_T10_PANEL_LABELS_FALLBACK[j].indexOf('T10: ') === 0) {
        t10exp.push(DD_T10_PANEL_LABELS_FALLBACK[j]);
      }
    }
    var missT10 = ddMissingLabels_(t10exp, labels);
    var missPF = ddMissingLabels_(DD_PF_PANEL_LABELS_FALLBACK, labels);
    checks.push(ddCheck_('CONFIG', 'Panel defaults: T10 labels',
        missT10.length ? 'WARN' : 'PASS',
        missT10.length ? 'missing: ' + missT10.join('; ')
                       : t10exp.length + '/' + t10exp.length + ' expected present'));
    checks.push(ddCheck_('CONFIG', 'Panel defaults: PF labels',
        missPF.length ? 'WARN' : 'PASS',
        missPF.length ? 'missing: ' + missPF.join('; ') : '7/7 present'));
  }

  var fx = ddNamedRange_(ss, 'TFB_FX_LOOKUP');
  if (!fx) {
    checks.push(ddCheck_('CONFIG', 'TFB_FX_LOOKUP', 'FAIL',
        'named range missing — SAR conversion will fall back to backend ' +
        'defaults'));
  } else {
    var fxv = fx.getValues();
    var rates = 0;
    var sar = false;
    var nonpos = [];
    for (var r = 0; r < fxv.length; r++) {
      var ccy = ddTrim_(fxv[r][0]);
      if (!ccy) { continue; }
      var eff = fxv[r][3];
      if (typeof eff === 'number' && isFinite(eff) && eff > 0) {
        rates = rates + 1;
        if (ccy.toUpperCase() === 'SAR') { sar = true; }
      } else {
        nonpos.push(ccy);
      }
    }
    checks.push(ddCheck_('CONFIG', 'FX lookup',
        (rates > 0 && sar) ? 'PASS' : 'WARN',
        rates + ' positive rate(s); SAR anchor ' + (sar ? 'present' : 'MISSING')
        + (nonpos.length ? '; non-positive: ' + nonpos.join(', ') : '')));
  }

  checks.push(ddCheck_('CONFIG', 'TFB_DESIGN_TOKENS',
      ddNamedRange_(ss, 'TFB_DESIGN_TOKENS') ? 'PASS' : 'WARN',
      ddNamedRange_(ss, 'TFB_DESIGN_TOKENS')
          ? 'present'
          : 'missing — renderers use hardcoded fallback palette'));
}

function ddCheckBackend_(checks) {
  var health;
  try {
    health = ddFetchJson_('get', '/health', null);
  } catch (eH) {
    checks.push(ddCheck_('BACKEND', 'GET /health', 'FAIL', String(eH)));
    checks.push(ddCheck_('BACKEND', 'POST probes', 'WARN',
        'skipped — health unreachable'));
    return;
  }
  /* v1.4.0: the live /health shape has NO `version` key (verified
   * 2026-07-12) — resolve through the fallback chain and NAME the winning
   * key when it is not the legacy one, so shape changes stay visible. */
  var engPick = ddPickVersion_(health.json,
      ['version', 'engine_version', 'app_version', 'service_version']);
  var engineV = engPick.value;
  checks.push(ddCheck_('BACKEND', 'GET /health',
      health.code === 200 ? 'PASS' : 'FAIL',
      'HTTP ' + health.code + ' in ' + health.ms + 'ms' +
      (engineV ? ' \u00B7 engine ' + engineV +
          (engPick.key !== 'version' ? ' (' + engPick.key + ')' : '') : '') +
      ' (first call may be slow on a cold start)'));

  var opp;
  try {
    opp = ddFetchJson_('post', '/sheet-rows/opportunity-candidates', {});
  } catch (eO) { opp = { code: -1, json: null, ms: 0 }; }
  if (opp.code !== 200 || !opp.json) {
    checks.push(ddCheck_('BACKEND', 'POST /opportunity-candidates', 'FAIL',
        'HTTP ' + opp.code + (opp.code === 401
            ? ' — token rejected' : ' — route missing or filtered ' +
              '(mount allowlist?)')));
  } else {
    var oMeta = opp.json.meta || {};
    var oRoute = oMeta.route || {};
    var routeV = oRoute.version || '';
    var oppV = oRoute.opportunity_builder_version || '';
    var routeOk = ddCompareVersions_(routeV, DD_EXPECT_ROUTE_VERSION) >= 0;
    var oppOk = ddCompareVersions_(oppV, DD_EXPECT_OPP_VERSION) >= 0;
    /* v1.1.0: drift note — at/above floor but behind last-observed build. */
    var routeDrift = (routeV &&
        ddCompareVersions_(routeV, DD_OBSERVED_ROUTE_VERSION) < 0)
        ? ' \u2014 BEHIND last-observed ' + DD_OBSERVED_ROUTE_VERSION : '';
    var oppDrift = (oppV &&
        ddCompareVersions_(oppV, DD_OBSERVED_OPP_VERSION) < 0)
        ? ' \u2014 BEHIND last-observed ' + DD_OBSERVED_OPP_VERSION : '';
    checks.push(ddCheck_('BACKEND', 'POST /opportunity-candidates',
        'PASS', 'status=' + opp.json.status + ' in ' + opp.ms + 'ms'));
    checks.push(ddCheck_('BACKEND', 'Route version',
        routeOk ? 'PASS' : 'FAIL',
        'live ' + (routeV || '?') + ' vs floor >= ' +
        DD_EXPECT_ROUTE_VERSION + ' (last observed ' +
        DD_OBSERVED_ROUTE_VERSION + ')' +
        (routeOk ? routeDrift
                 : ' \u2014 deploy did not reach the container')));
    checks.push(ddCheck_('BACKEND', 'opportunity_builder version',
        oppOk ? 'PASS' : (oppV ? 'WARN' : 'FAIL'),
        'live ' + (oppV || 'UNBOUND') + ' vs floor >= ' +
        DD_EXPECT_OPP_VERSION + ' (last observed ' +
        DD_OBSERVED_OPP_VERSION + ')' +
        (oppOk ? oppDrift
               : (oppV ? ' \u2014 too old to populate Engine ROI %' : ''))));
  }

  var pf;
  try {
    pf = ddFetchJson_('post', '/sheet-rows/portfolio-actions', {});
  } catch (eP) { pf = { code: -1, json: null, ms: 0 }; }
  if (pf.code !== 200 || !pf.json) {
    checks.push(ddCheck_('BACKEND', 'POST /portfolio-actions', 'FAIL',
        'HTTP ' + pf.code + (pf.code === 404
            ? ' — v4.8.0 not deployed or path filtered' : '')));
  } else {
    var pMeta = pf.json.meta || {};
    var pRoute = pMeta.route || {};
    var pfV = pRoute.portfolio_actions_version || '';
    var pfOk = ddCompareVersions_(pfV, DD_EXPECT_PF_VERSION) >= 0;
    /* v1.1.0: drift note — at/above floor but behind last-observed build. */
    var pfDrift = (pfV &&
        ddCompareVersions_(pfV, DD_OBSERVED_PF_VERSION) < 0)
        ? ' \u2014 BEHIND last-observed ' + DD_OBSERVED_PF_VERSION : '';
    checks.push(ddCheck_('BACKEND', 'POST /portfolio-actions',
        'PASS', 'status=' + pf.json.status + ' in ' + pf.ms + 'ms'));
    checks.push(ddCheck_('BACKEND', 'portfolio_actions version',
        pfOk ? 'PASS' : (pfV ? 'WARN' : 'FAIL'),
        'live ' + (pfV || 'UNBOUND') + ' vs floor >= ' +
        DD_EXPECT_PF_VERSION + ' (last observed ' +
        DD_OBSERVED_PF_VERSION + ')' +
        (pfOk ? pfDrift
              : (pfV ? ' \u2014 too old to populate Engine ROI %' : ''))));
  }
}

function ddCheckSources_(ss, checks) {
  for (var i = 0; i < DD_SOURCE_PAGES.length; i++) {
    var name = DD_SOURCE_PAGES[i];
    var sheet = ss.getSheetByName(name);
    if (!sheet) {
      checks.push(ddCheck_('SOURCES', name, 'WARN',
          'sheet absent — excluded from the Top_10 pool'));
      continue;
    }
    var lastRow = sheet.getLastRow();
    var rows = Math.max(0, lastRow - 1);
    var hdr = [];
    if (sheet.getLastColumn() >= 1) {
      hdr = sheet.getRange(1, 1, 1, sheet.getLastColumn()).getValues()[0];
    }
    var found = [];
    for (var h = 0; h < hdr.length; h++) {
      found.push(ddTrim_(hdr[h]));
    }
    var missing = ddMissingLabels_(DD_SOURCE_KEY_HEADERS, found);
    checks.push(ddCheck_('SOURCES', name,
        rows > 0 && !missing.length ? 'PASS' : 'WARN',
        rows + ' row(s)' +
        (missing.length ? '; missing pool headers: ' + missing.join('; ')
                        : '')));
  }

  var mp = ss.getSheetByName('My_Portfolio');
  if (!mp) {
    checks.push(ddCheck_('SOURCES', 'My_Portfolio', 'FAIL',
        'sheet absent — Portfolio_Decision has no holdings source'));
    return;
  }
  var width = mp.getLastColumn();
  var mpRows = Math.max(0, mp.getLastRow() - 1);
  checks.push(ddCheck_('SOURCES', 'My_Portfolio width',
      width === 122 ? 'PASS' : 'WARN',
      width + ' column(s); 122 expected'));
  if (mpRows > 0) {
    var hdr2 = mp.getRange(1, 1, 1, width).getValues()[0];
    var cQty = 0, cAvg = 0;
    var qtyCol = 0, avgCol = 0, symCol = 0;
    for (var c = 0; c < hdr2.length; c++) {
      var t = ddTrim_(hdr2[c]);
      if (t === 'Position Qty') { qtyCol = c + 1; }
      if (t === 'Avg Cost') { avgCol = c + 1; }
      if (t === 'Symbol') { symCol = c + 1; }  /* v1.1.0: ghost scan */
    }

    /* v1.1.0: half-header ghost detection (data defect #2). A row whose
     * Symbol cell carries the literal "Symbol"/"Ticker" header is the
     * row-10 ghost; the HIDE-UNHELD refresh filter cannot prune it, so it
     * must be deleted directly. */
    if (symCol) {
      var symVals = mp.getRange(2, symCol, mpRows, 1).getValues();
      var flat = [];
      for (var sv = 0; sv < symVals.length; sv++) { flat.push(symVals[sv][0]); }
      var ghosts = ddScanGhostHeaderRows_(flat);
      if (ghosts.length) {
        var ghostRows = [];
        for (var gi = 0; gi < ghosts.length; gi++) {
          ghostRows.push(ghosts[gi] + 2);
        }
        checks.push(ddCheck_('SOURCES', 'My_Portfolio ghost rows', 'WARN',
            ghosts.length + ' half-header ghost row(s) at sheet row ' +
            ghostRows.join(', ') + ' (Symbol cell reads the literal header) ' +
            '\u2014 delete the row(s); the HIDE-UNHELD refresh filter cannot ' +
            'prune them'));
      } else {
        checks.push(ddCheck_('SOURCES', 'My_Portfolio ghost rows', 'PASS',
            'no half-header ghost rows detected'));
      }
    }

    if (qtyCol && avgCol) {
      var qv = mp.getRange(2, qtyCol, mpRows, 1).getValues();
      var av = mp.getRange(2, avgCol, mpRows, 1).getValues();
      for (var r2 = 0; r2 < mpRows; r2++) {
        if (typeof qv[r2][0] === 'number' && isFinite(qv[r2][0]) &&
            qv[r2][0] > 0) { cQty = cQty + 1; }
        if (typeof av[r2][0] === 'number' && isFinite(av[r2][0]) &&
            av[r2][0] > 0) { cAvg = cAvg + 1; }
      }
      /* v1.1.0: coverage clarity (data defect #1) — show the numeric
       * Position-Qty coverage as a percentage and point at the single data
       * action (reconcile _Portfolio_CostBasis) that fills blank-P&L rows.
       * Severity logic unchanged: PASS if any qty present, else WARN. */
      var qtyPct = mpRows > 0 ? Math.round((cQty / mpRows) * 100) : 0;
      checks.push(ddCheck_('SOURCES', 'My_Portfolio cost-basis coverage',
          cQty > 0 ? 'PASS' : 'WARN',
          'Position Qty numeric>0 on ' + cQty + '/' + mpRows + ' (' + qtyPct +
          '%); Avg Cost on ' + cAvg + '/' + mpRows +
          (cQty < mpRows || cAvg < mpRows
              ? ' \u2014 run refreshPortfolioLedger (21_Portfolio_Ledger:' +
                ' ACTIVE lots feed these inputs); tfbAuditPortfolioInputs' +
                ' (14) still gives the per-symbol breakdown' : '')));
    } else {
      checks.push(ddCheck_('SOURCES', 'My_Portfolio cost-basis coverage',
          'FAIL', 'Position Qty / Avg Cost header not found'));
    }
  } else {
    checks.push(ddCheck_('SOURCES', 'My_Portfolio rows', 'WARN',
        'no data rows — refresh My_Portfolio'));
  }
}

/**
 * v1.3.0 NEW — [3b] LEDGER. Read-only health of _Portfolio_CostBasis
 * (21_Portfolio_Ledger v1.0.0): v2 layout fingerprint (header row 4 runs
 * 'Symbol'..'Holding Days'), lot counts split active / closed /
 * pending-finalize, and the B2 last-refresh line. A v1 seed layout
 * (header at row 1: Symbol|Buy Date|Buy Price|Quantity) is named as such —
 * buildPortfolioLedgerLayout migrates it. Pending>0 is WARN by design:
 * Inactive rows missing Sell Date/Price stay deliberately unfinalized (the
 * ledger fabricates nothing).
 */
function ddCheckLedger_(ss, checks) {
  var sheet = ss.getSheetByName(DD_LEDGER_SHEET);
  if (!sheet) {
    checks.push(ddCheck_('LEDGER', DD_LEDGER_SHEET, 'WARN',
        'sheet absent — run buildPortfolioLedgerLayout (21)'));
    return;
  }
  var a4 = ddTrim_(sheet.getRange(4, 1).getValue());
  var w4 = sheet.getMaxColumns() >= 23
      ? ddTrim_(sheet.getRange(4, 23).getValue()) : '';
  if (a4 !== 'Symbol' || w4 !== 'Holding Days') {
    var a1 = ddTrim_(sheet.getRange(1, 1).getValue());
    checks.push(ddCheck_('LEDGER', DD_LEDGER_SHEET, 'WARN',
        a1 === 'Symbol'
            ? 'v1 seed layout — run buildPortfolioLedgerLayout to migrate'
            : 'layout not v2 (row-4 header fingerprint failed) — run ' +
              'buildPortfolioLedgerLayout'));
    return;
  }
  var lastRow = sheet.getLastRow();
  var active = 0, closed = 0, pending = 0;
  if (lastRow >= 5) {
    var vals = sheet.getRange(5, 1, lastRow - 4, 23).getValues();
    for (var i = 0; i < vals.length; i++) {
      if (!ddTrim_(vals[i][0])) { continue; }
      var status = ddTrim_(vals[i][3]);
      if (status !== 'Inactive') {
        active = active + 1;
      } else {
        var hasSell = vals[i][8] !== '' && vals[i][8] !== null &&
                      typeof vals[i][9] === 'number' && vals[i][9] > 0;
        if (hasSell) { closed = closed + 1; } else { pending = pending + 1; }
      }
    }
  }
  checks.push(ddCheck_('LEDGER', 'Lots',
      (active + closed + pending) > 0 && pending === 0 ? 'PASS' : 'WARN',
      active + ' active \u00B7 ' + closed + ' closed \u00B7 ' + pending +
      ' pending' +
      (pending > 0 ? ' — complete Sell Date/Price, then refresh finalizes'
                   : '') +
      ((active + closed + pending) === 0 ? ' — ledger is empty' : '')));
  var b2 = ddTrim_(sheet.getRange(2, 2).getValue());
  checks.push(ddCheck_('LEDGER', 'Last refresh',
      b2.indexOf('Last refresh') === 0 ? 'PASS' : 'WARN',
      b2 || 'never refreshed — run refreshPortfolioLedger'));
}

function ddPanelLabelsOnSheet_(sheet, firstRow, rows) {
  var grid = sheet.getRange(firstRow, 1, rows, 8).getValues();
  var labels = [];
  for (var r = 0; r < grid.length; r++) {
    for (var s = 0; s < 3; s++) {
      var l = ddTrim_(grid[r][s * 3]);
      if (l) { labels.push(l); }
    }
  }
  return labels;
}

function ddCheckDecisionPages_(ss, checks) {
  var t10exp = (typeof DT10_PANEL !== 'undefined' && DT10_PANEL &&
                DT10_PANEL.length)
      ? (function () {
          var out = [];
          for (var i = 0; i < DT10_PANEL.length; i++) {
            out.push(DT10_PANEL[i].label);
          }
          return out;
        })()
      : DD_T10_PANEL_LABELS_FALLBACK;
  var pfExp = (typeof PD_PANEL !== 'undefined' && PD_PANEL && PD_PANEL.length)
      ? (function () {
          var out = [];
          for (var i = 0; i < PD_PANEL.length; i++) {
            out.push(PD_PANEL[i].label);
          }
          return out;
        })()
      : DD_PF_PANEL_LABELS_FALLBACK;

  var t10 = ss.getSheetByName(DD_T10_SHEET);
  if (!t10) {
    checks.push(ddCheck_('DECISION', DD_T10_SHEET, 'WARN',
        'sheet absent — run buildDecisionTop10Layout'));
  } else {
    var t10Labels = ddPanelLabelsOnSheet_(t10, 5, 7);
    var missT = ddMissingLabels_(t10exp, t10Labels);
    var status = ddTrim_(t10.getRange(2, 2).getValue());
    checks.push(ddCheck_('DECISION', 'Top_10 panel',
        missT.length ? 'WARN' : 'PASS',
        missT.length ? 'missing inputs: ' + missT.join('; ')
                     : t10exp.length + '/' + t10exp.length + ' inputs present'));
    checks.push(ddCheck_('DECISION', 'Top_10 last run',
        status && status.indexOf('Never run') < 0 ? 'PASS' : 'WARN',
        status || 'no status line'));
  }

  var pdSheet = ss.getSheetByName(DD_PD_SHEET);
  if (!pdSheet) {
    checks.push(ddCheck_('DECISION', DD_PD_SHEET, 'WARN',
        'sheet absent — run buildPortfolioDecisionLayout'));
  } else {
    var pdLabels = ddPanelLabelsOnSheet_(pdSheet, 5, 3);
    var missP = ddMissingLabels_(pfExp, pdLabels);
    var pdStatus = ddTrim_(pdSheet.getRange(2, 2).getValue());
    checks.push(ddCheck_('DECISION', 'Portfolio panel',
        missP.length ? 'WARN' : 'PASS',
        missP.length ? 'missing inputs: ' + missP.join('; ')
                     : '7/7 inputs present'));
    checks.push(ddCheck_('DECISION', 'Portfolio last run',
        pdStatus && pdStatus.indexOf('Never run') < 0 ? 'PASS' : 'WARN',
        pdStatus || 'no status line'));
  }
}

function ddCheckLogs_(ss, checks) {
  /* v1.3.0 per-log creator hints; v1.4.0: the PD action-log port SHIPPED —
   * 10_My_Portfolio v1.5.9 owns _Portfolio_Action_Log (26 rows live in the
   * 2026-07-12 export), so its absence hint names that creator like the
   * other two. 17_Selection_Log.gs stays retired. */
  var logs = [
    { name: DD_T10_LOG,
      absent: 'not created yet — refreshDecisionTop10 (16 v1.3.1) writes it' },
    { name: DD_PD_LOG,
      absent: 'not created yet — refreshPortfolioDecision (10 v1.5.9) ' +
              'writes it (cockpit-owned)' },
    { name: DD_DIV_LOG,
      absent: 'not created yet — first refreshPortfolioLedger (21) writes it' }
  ];
  for (var i = 0; i < logs.length; i++) {
    var sheet = ss.getSheetByName(logs[i].name);
    if (!sheet) {
      checks.push(ddCheck_('LOGS', logs[i].name, 'WARN', logs[i].absent));
      continue;
    }
    var lastRow = sheet.getLastRow();
    var rows = Math.max(0, lastRow - 1);
    var first = ddTrim_(sheet.getRange(1, 1).getValue());
    /* v1.1.0: recency — most-recent logged-at stamp. The decision logs are
     * the durable substrate the Calibrator / self-learning loop consume once
     * the Performance_Log cohorts mature, so freshness is a readiness signal. */
    var recency = '';
    if (first === 'Logged At' && rows > 0) {
      var lastStamp = ddTrim_(sheet.getRange(lastRow, 1).getValue());
      if (lastStamp) { recency = '; last logged ' + lastStamp; }
    }
    checks.push(ddCheck_('LOGS', logs[i].name,
        first === 'Logged At' ? 'PASS' : 'FAIL',
        first === 'Logged At'
            ? rows + ' logged row(s)' + recency
            : 'unexpected header "' + first + '" — schema drift; archive ' +
              'the sheet'));
  }
}

function ddCheckWiring_(checks) {
  for (var i = 0; i < DD_WIRING.length; i++) {
    var w = DD_WIRING[i];
    var missing = [];
    for (var f = 0; f < w.fns.length; f++) {
      var present = false;
      try {
        present = (typeof this[w.fns[f]] === 'function');
      } catch (e) { present = false; }
      if (!present) {
        try {
          present = (eval('typeof ' + w.fns[f]) === 'function');
        } catch (e2) { present = false; }
      }
      if (!present) { missing.push(w.fns[f]); }
    }
    checks.push(ddCheck_('WIRING', w.file,
        missing.length ? 'WARN' : 'PASS',
        missing.length ? 'missing: ' + missing.join(', ')
                       : w.fns.length + ' entry point(s) present'));
  }
}

/* ---- report writer ----------------------------------------------------------- */

function ddWriteReport_(ss, checks, durationMs) {
  var sheet = ss.getSheetByName(DD_REPORT_SHEET);
  if (!sheet) { sheet = ss.insertSheet(DD_REPORT_SHEET); }
  sheet.clear();
  if (sheet.getMaxColumns() < 4) {
    sheet.insertColumnsAfter(sheet.getMaxColumns(),
        4 - sheet.getMaxColumns());
  }

  var overall = ddWorst_(checks);
  var stamp;
  try {
    stamp = Utilities.formatDate(new Date(),
        Session.getScriptTimeZone() || 'Asia/Riyadh', 'yyyy-MM-dd HH:mm:ss');
  } catch (e) { stamp = new Date().toString(); }

  sheet.getRange(1, 1, 1, 4).merge()
      .setValue('DECISION CHAIN DIAGNOSTICS \u2014 ' + overall)
      .setFontWeight('bold').setFontSize(13)
      .setBackground(overall === 'PASS' ? '#E6F4EA'
          : overall === 'WARN' ? '#FEF3C7' : '#FDE8E8')
      .setFontColor(overall === 'PASS' ? '#137333'
          : overall === 'WARN' ? '#B45309' : '#B91C1C');
  sheet.getRange(2, 1, 1, 4).merge()
      .setValue('dd v' + DD_VERSION + ' | ' + stamp + ' | ' +
                checks.length + ' check(s) in ' +
                Math.round(durationMs / 100) / 10 + 's')
      .setFontColor('#5F6368').setFontSize(9);

  var header = ['Section', 'Check', 'Level', 'Detail'];
  sheet.getRange(4, 1, 1, 4).setValues([header]).setFontWeight('bold')
      .setBackground('#1F2937').setFontColor('#FFFFFF');
  var rows = [];
  for (var i = 0; i < checks.length; i++) {
    rows.push([checks[i].section, checks[i].name, checks[i].level,
               checks[i].detail]);
  }
  if (rows.length) {
    sheet.getRange(5, 1, rows.length, 4).setValues(rows);
    for (var r = 0; r < rows.length; r++) {
      var cell = sheet.getRange(5 + r, 3);
      if (rows[r][2] === 'PASS') {
        cell.setBackground('#E6F4EA').setFontColor('#137333');
      } else if (rows[r][2] === 'WARN') {
        cell.setBackground('#FEF3C7').setFontColor('#B45309');
      } else {
        cell.setBackground('#FDE8E8').setFontColor('#B91C1C');
      }
      cell.setFontWeight('bold');
    }
  }
  sheet.setColumnWidth(1, 90);
  sheet.setColumnWidth(2, 220);
  sheet.setColumnWidth(3, 60);
  sheet.setColumnWidth(4, 560);
  sheet.setFrozenRows(4);
  return overall;
}

/* ---- entry points --------------------------------------------------------------- */

function tfbDecisionDiagnostics() {
  var t0 = new Date().getTime();
  var ss = SpreadsheetApp.getActiveSpreadsheet();
  var checks = [];

  try { ddCheckConfig_(ss, checks); } catch (e1) {
    checks.push(ddCheck_('CONFIG', 'section error', 'FAIL', String(e1)));
  }
  try { ddCheckBackend_(checks); } catch (e2) {
    checks.push(ddCheck_('BACKEND', 'section error', 'FAIL', String(e2)));
  }
  try { ddCheckSources_(ss, checks); } catch (e3) {
    checks.push(ddCheck_('SOURCES', 'section error', 'FAIL', String(e3)));
  }
  try { ddCheckLedger_(ss, checks); } catch (e3b) {
    checks.push(ddCheck_('LEDGER', 'section error', 'WARN', String(e3b)));
  }
  try { ddCheckDecisionPages_(ss, checks); } catch (e4) {
    checks.push(ddCheck_('DECISION', 'section error', 'FAIL', String(e4)));
  }
  try { ddCheckLogs_(ss, checks); } catch (e5) {
    checks.push(ddCheck_('LOGS', 'section error', 'FAIL', String(e5)));
  }
  try { ddCheckWiring_(checks); } catch (e6) {
    checks.push(ddCheck_('WIRING', 'section error', 'WARN', String(e6)));
  }

  var overall = ddWriteReport_(ss, checks, new Date().getTime() - t0);
  var fails = 0, warns = 0;
  for (var i = 0; i < checks.length; i++) {
    if (checks[i].level === 'FAIL') { fails = fails + 1; }
    if (checks[i].level === 'WARN') { warns = warns + 1; }
  }
  var msg = '[DD v' + DD_VERSION + '] ' + overall + ' \u2014 ' +
      checks.length + ' checks, ' + fails + ' FAIL, ' + warns +
      ' WARN. Report: ' + DD_REPORT_SHEET;
  Logger.log(msg);
  try { SpreadsheetApp.getActive().toast(msg, 'TFB Diagnostics', 8); }
  catch (e7) {}
  return { ok: overall !== 'FAIL', overall: overall, fails: fails,
           warns: warns, checks: checks };
}

function ddSelfTest() {
  var report = ['[DD v' + DD_VERSION + '] self-test (pure helpers)'];
  var pass = true;

  if (ddCompareVersions_('4.8.0', '4.8.0') !== 0) { pass = false; }
  if (ddCompareVersions_('4.10.0', '4.8.0') !== 1) { pass = false; }
  if (ddCompareVersions_(null, '1.0.0') !== -1) { pass = false; }
  /* v1.0.1: a leading 'v' on either operand must not change the ordering. */
  if (ddCompareVersions_('v4.8.0', '4.8.0') !== 0) { pass = false; }
  if (ddCompareVersions_('v5.90.0', '5.89.0') !== 1) { pass = false; }
  if (ddCompareVersions_('1.0.4', 'v1.0.5') !== -1) { pass = false; }
  report.push('version comparator: ' + (pass ? 'OK' : 'BROKEN'));

  var miss = ddMissingLabels_(['A', 'B'], ['B']);
  var missOk = miss.length === 1 && miss[0] === 'A';
  report.push('label diff: ' + (missOk ? 'OK' : 'BROKEN'));
  pass = pass && missOk;

  var rollOk = ddWorst_([ddCheck_('X', 'a', 'PASS', ''),
                         ddCheck_('X', 'b', 'WARN', '')]) === 'WARN' &&
               ddWorst_([ddCheck_('X', 'a', 'FAIL', '')]) === 'FAIL' &&
               ddWorst_([]) === 'PASS';
  report.push('severity rollup: ' + (rollOk ? 'OK' : 'BROKEN'));
  pass = pass && rollOk;

  /* v1.4.0: /health version fallback — legacy shape, live shape (no
   * `version` key; engine_version wins), and the empty payload. */
  var pkLegacy = ddPickVersion_({ version: 'v5.90.0' },
      ['version', 'engine_version', 'app_version']);
  var pkLive = ddPickVersion_(
      { app_version: '5.111.0', engine_version: '5.115.0' },
      ['version', 'engine_version', 'app_version']);
  var pkEmpty = ddPickVersion_({}, ['version', 'engine_version']);
  var pickOk = pkLegacy.value === 'v5.90.0' && pkLegacy.key === 'version' &&
               pkLive.value === '5.115.0' &&
               pkLive.key === 'engine_version' &&
               pkEmpty.value === '' && pkEmpty.key === '';
  report.push('/health version fallback: ' + (pickOk ? 'OK' : 'BROKEN'));
  pass = pass && pickOk;

  /* v1.1.0: ghost-row scanner — literal header tokens in the Symbol column
   * are flagged, real tickers are not. */
  var ghostScan = ddScanGhostHeaderRows_(['AAPL', 'Symbol', '2222.SR',
                                          'Ticker', '']);
  var ghostOk = ghostScan.length === 2 && ghostScan[0] === 1 &&
                ghostScan[1] === 3;
  var ghostClean = ddScanGhostHeaderRows_(['AAPL', '2222.SR']).length === 0;
  report.push('ghost-row scanner: ' + (ghostOk && ghostClean ? 'OK' : 'BROKEN'));
  pass = pass && ghostOk && ghostClean;

  report.push('expected floors: route>=' + DD_EXPECT_ROUTE_VERSION +
              ', opp>=' + DD_EXPECT_OPP_VERSION + ', pf>=' +
              DD_EXPECT_PF_VERSION);
  report.push('last observed: route ' + DD_OBSERVED_ROUTE_VERSION +
              ', opp ' + DD_OBSERVED_OPP_VERSION + ', pf ' +
              DD_OBSERVED_PF_VERSION);
  report.push(pass ? 'ALL OK' : 'FAILURES PRESENT');
  var msg = report.join('\n');
  Logger.log(msg);
  try { SpreadsheetApp.getUi().alert(msg); } catch (e) {}
  return pass;
}