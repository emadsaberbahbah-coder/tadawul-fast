/***************************************************************************************************
 * 15_Lists_Config.gs - v1.3.3  (TFB Decision Layer - Phase P1; header kept in lockstep with LC_VERSION)
 * =================================================================================================
 * v1.3.3 (2026-08-11) - SIX MISSING T10 PANEL DEFAULTS JOIN (17 -> 23)
 * ------------------------------------------------------------------------------
 * EVIDENCE (2026-08-11 DT10 v1.8.8 self-test, live): "T10 panel defaults
 * found: 17 (expect 23)". 16_Decision_Top10 DT10_PANEL grew to 23 'T10:'
 * inputs (v1.2.7 Require Investable + the five v1.3.0 stability knobs:
 * Enabled / Confirm Days / Exit Days / Rank Buffer / Smooth Days), but this
 * seeder still published the original 17 - so those six panel cells could
 * never take an operator-configurable default from _Lists_Config and every
 * self-test warned. DT10's built-ins covered the gap with the SAME values,
 * so seeding them here changes NOTHING behaviorally (S-1 window law):
 * 'No' / 'Yes' / 3 / 3 / 15 / 5 are copied verbatim from DT10_PANEL /
 * DT10_STAB_DEF_* at v1.8.8. THREE ADDITIVE CHANGES: six rows in
 * lcDefaults_(), six mappings in lcPanelLabelByKey_(), self-test T10 count
 * 17 -> 23 (the living contract comment above lcPanelLabelByKey_ updated to
 * 23; historical WHY text untouched). ALSO: full-file NBSP normalization -
 * this revision's source round-tripped through Word, which salted 1,822
 * U+00A0 characters into indentation (4 more inside display-only section
 * titles); all normalized to plain spaces. ES5. ZERO functions removed.
 * ------------------------------------------------------------------------------
 * v1.3.2 (2026-08-08) - 18 CURRENCIES JOIN (the FX table reaches 55)
 * ------------------------------------------------------------------------------
 * EVIDENCE (2026-08-08 acceptance audit): the four pool pages carry 51
 * distinct trading currencies while this table seeded 37 - every row priced
 * in BDT BHD BRL CNH COP CZK HUF JOD KES LKR MAD NGN OMR PEN PHP PKR RON or
 * VND fails the Top_10 builder's FX MAJOR gate on missing FX alone, the
 * exact KRW class v1.3.1 closed (that fix cleared 49 Korean names in one
 * row). GCC names (BHD/OMR/JOD books), Brazil, the Philippines and Vietnam
 * were all invisible to selection for want of one generator row each.
 * FIX: 18 rows appended between KRW and the ILA subunit row - live
 * GOOGLEFINANCE pair primary, operator-editable 2026-08 static fallback
 * (SAR pegged 3.75/USD), div 1, no subunits. The LC_Currency dropdown
 * derives 37 -> 55 automatically. LOCKSTEP: opportunity_builder v1.10.1
 * extends its FX_STATIC_TO_SAR safety net with the 16 of these it lacked
 * (BHD/OMR were already pegged there), so the sheet and the backend
 * fallback stay matched per the v1.3.1 doctrine. Rebuild the sheet once
 * (menu: Build _Lists_Config) to publish the new rows into TFB_FX_LOOKUP.
 *
 * v1.3.1 (2026-08-05) - KRW JOINS (the 37th currency)
 * ---------------------------------------------------------------------
 * Same-day follow-up: the 15:12 Top_10 run (first full-eligibility scan
 * after TFB_OPP_MAX_CANDIDATES was raised) surfaced missing_fx: KRW - 49
 * Global_Markets rows including 005930.KS (Samsung Electronics) are
 * FX-blocked, an entire market invisible to selection. One generator row
 * (KRWSAR live, fallback 0.0027 = 2026-08-05 rate rounded), inserted
 * between TWD and ILA; the LC_Currency dropdown derives to 37 codes
 * automatically. Zero removals; every v1.3.0 row byte-identical.
 *
 * v1.3.0 (2026-08-05) - THIRTEEN MISSING CURRENCIES JOIN THE GENERATOR
 * ---------------------------------------------------------------------
 * OPERATOR AUDIT (2026-08-05 Top_10 board): 37 candidates in 13 currencies
 * (ARS CLP DKK IDR MXN MYR NOK NZD PLN SEK SGD THB TWD) failed the FX MAJOR
 * gate - 12.3% of the scan - because those codes were absent from this
 * table, and therefore absent from TFB_FX_LOOKUP and from the backend's
 * FX_STATIC_TO_SAR fallback (the missing sets match exactly). The operator
 * added the 13 rows to the live sheet by hand the same day (all LIVE via
 * GOOGLEFINANCE, cross-checked within 0.6% of rates independently derived
 * from the Commodities_FX page), which cleared missing_fx 94 -> 0 and
 * unblocked the wall. But this file's builder is deliberately destructive
 * ("removes any previous copy of the sheet ... then rebuilds everything"),
 * so one click of Build _Lists_Config Defaults would have silently wiped
 * the hand-added rows and re-raised the wall.
 *
 * FIX: the 13 currencies join lcFxRows_() between ILS and ILA, matching
 * the live sheet's row order exactly, so a rebuild now reproduces the
 * operator's working table. Static fallbacks are the 2026-08-05 live
 * rates (rounded), not 2026-06 approximations. The LC_Currency dropdown
 * needs no edit: lcLists_() derives it from lcFxRows_() at runtime, so
 * the dropdown grows to 36 automatically. All rows div=1, no subunits.
 * Zero removals; every v1.2.0 row is byte-identical.
 *
 * Also in v1.3.0 - two PRE-EXISTING v1.2.0 defects found on full read:
 *   (a) LC_VERSION still read '1.1.0' (header promises lockstep; the sheet
 *       title, toasts and Logger tags mis-reported the version) -> '1.3.0'.
 *   (b) listsConfigSelfTest asserted label-keyed 'T10: Max Selected' === 3.
 *       The v1.2.0 changelog claims the check was updated to 10, but only
 *       the CODE-keyed check was; the label-keyed one still expected the
 *       pre-v1.2.0 seed, so the acceptance test reported a spurious FAIL
 *       on every healthy build. -> === 10.
 *
 * WHY THIS FILE EXISTS
 * --------------------
 * Single source of truth for every dropdown list, FX conversion rate, design token, and
 * control-panel default consumed by the two decision pages (Top_10_Investments, My_Portfolio)
 * and their renderers (16_Decision_Top10.gs, 10_My_Portfolio.gs, 14_Portfolio_PnL.gs).
 *
 *   - Plan ref: FINAL EXECUTION PLAN v5.0 - section 3.3 (helper sheets), 3.4 (design tokens),
 *     4.1 (panel defaults); rulings L6 (FX law), L9 (tokens), L14 (operator-blue inputs).
 *   - Builds the "_Lists_Config" sheet from scratch. Idempotent: removes any previous copy of
 *     the sheet plus all LC_* named ranges AND the TFB_* consumer aliases this file owns, then
 *     rebuilds everything.
 *   - FX law (L6): one row per currency with a live GOOGLEFINANCE rate, an operator-editable
 *     static fallback, an Effective rate (live if numeric, else fallback), and a Source flag
 *     (LIVE / FALLBACK). Subunits (GBp/GBX, ZAc/ZAC, ILA) derive as parent rate divided by 100.
 *     Downstream, a missing FX rate means gate fail / BLOCK - this sheet guarantees a numeric
 *     Effective rate for every listed currency code.
 *   - Rollback: delete the "_Lists_Config" sheet. No other surface is touched (plan section 6 P1).
 *
 * v1.2.0 CHANGES  (PANEL-SEED RECALIBRATION - Max Selected 3->10, Max Per Market 4->10)
 * -----------------------------------------------------------------------------------------
 * WHY: the owner's standing instruction (2026-07-02) is a TEN-pick Selected list on the
 * Top_10 cockpit. This file SEEDS the _Lists_Config panel-defaults table, so every
 * "build/rebuild lists config" run re-wrote 'T10: Max Selected' back to 3 and
 * 'T10: Max Per Market' back to 4 - silently reverting the operator's 10/10 cells.
 * With Max Per Market at 4, ten picks were UNREACHABLE for the KSA-heavy universe
 * regardless of Max Selected (four picks from any one market was the hard ceiling).
 * CHANGES (three lines; everything else byte-identical to v1.1.0):
 *   1. Seed T10_MAX_SELECTED   3 -> 10   (section 4.1 defaults table)
 *   2. Seed T10_MAX_PER_MARKET 4 -> 10   (same table)
 *   3. lcVerify check updated to expect 10 (it asserted the old seed of 3 and would
 *      have reported FAIL against the intended new default).
 * T10_MAX_PER_SECTOR stays at 2 ON PURPOSE - the remaining diversification guard; with
 * 5+ qualifying sectors it does not block a ten-pick list. The backend fallback
 * (core/analysis/opportunity_builder.py v1.0.19 DEFAULT_CRITERIA) carries the same
 * 10/10 values, so panel-present and panel-absent behaviour agree. Ten is a CEILING,
 * never a forced fill - all qualification / funding / min-ticket gates unchanged.
 * Reversibility: edit the two panel cells on _Lists_Config at any time; they win at
 * every cockpit refresh without any rebuild or deploy.
 *
 * v1.1.0 CHANGES  (DECISION-WIRING ALIGNMENT - publish the TFB_* names the renderers read)
 * ---------------------------------------------------------------------------------------
 * The renderers were built reading workbook named ranges directly, under DIFFERENT names and
 * (for panel defaults) a DIFFERENT key vocabulary than this file published in v1.0.0:
 *
 *     This file (v1.0.0) published     The three consumers actually read
 *     ----------------------------     ---------------------------------------------------------
 *     LC_FX_Table       (CCY @0,       TFB_FX_LOOKUP        10_My_Portfolio pdFxRates_,
 *                        Effective@3)                       16_Decision_Top10 dt10FxRates_,
 *                                                           18_Decision_Diagnostics ddCheckConfig_
 *                                                           (all read CCY @col0, Effective @col3)
 *     LC_DesignTokens   (name@0,       TFB_DESIGN_TOKENS    pdTokens_ / dt10Tokens_
 *                        fg@1, bg@2)                        (read name@0, fg@1, bg@2)
 *     LC_PanelDefaults  (CODE key,     TFB_PANEL_DEFAULTS   pdPanelDefaults_ / dt10PanelDefaults_
 *                        e.g.                               (read LABEL key, e.g.
 *                        T10_MAX_SELECTED)                  'T10: Max Selected', 'PF: ...';
 *                                                           18 verifies the 17 'T10:' + 7 'PF:')
 *
 * Result with v1.0.0: the consumers never found TFB_*, so tokens and panel defaults silently fell
 * back to each renderer's hardcoded built-ins, and - the consequential one - FX returned EMPTY,
 * so both decision POSTs carried fx_rates:{} and non-SAR holdings/candidates could mis-convert to
 * SAR (Price SAR / MV SAR / Ticket SAR / Stop SAR wrong or blank).
 *
 * v1.1.0 closes this from the SOURCE (one file; the verified renderers are untouched):
 *   1. TFB_FX_LOOKUP and TFB_DESIGN_TOKENS are published as ADDITIONAL named ranges over the
 *      SAME cells as LC_FX_Table / LC_DesignTokens - the column layouts already match exactly
 *      what the consumers read (CCY@0/Effective@3; name@0/fg@1/bg@2), so these are pure aliases,
 *      no data duplication and no drift.
 *   2. TFB_PANEL_DEFAULTS is a NEW label-keyed view (Section 5) mapping each consumer panel
 *      LABEL verbatim ('T10: Universe Scope' ... 'PF: Rebalance Mode') to its default VALUE.
 *      The VALUE is taken from lcDefaults_() and the LABEL from lcPanelLabelByKey_(), so the
 *      code-keyed LC_PanelDefaults (still published for the LC_getDefault API) and the
 *      label-keyed TFB_PANEL_DEFAULTS are derived from one definition and cannot diverge.
 * Backward compatible: LC_* ranges, the LC_* API, and the self-test are all preserved; v1.1.0
 * only ADDS the three TFB_* ranges plus the Section 5 table and extends the self-test.
 * Verification tool: 18_Decision_Diagnostics.gs tfbDecisionDiagnostics CONFIG section flips to
 * PASS for TFB_PANEL_DEFAULTS / TFB_FX_LOOKUP / TFB_DESIGN_TOKENS once this build is run.
 *
 * RUNTIME: Google Apps Script, ES5 ONLY (no arrow functions, no template literals, no block
 *          scoped declarations). Safe under both Rhino and V8.
 *
 * ENTRY POINTS
 *   buildListsConfig()     - create / rebuild the sheet. Menu wiring (01_Menu.gs, one line):
 *                            .addItem('Build _Lists_Config', 'buildListsConfig')
 *   listsConfigSelfTest()  - acceptance checks: named ranges resolve, FX USD live-or-3.75 with
 *                            flag, subunit math, tokens, defaults, data validation resolves, AND
 *                            (v1.1.0) the TFB_* aliases resolve with the right shapes/label keys.
 *
 * PUBLIC API (used by later phases P2/P4/P6)
 *   LC_getList(namedRange) - returns array of values for a list named range, e.g. 'LC_RiskProfile'
 *   LC_getFxToSar(ccy)     - Number effective rate to SAR, or null (exact match first so that
 *                            subunit codes like 'GBp'/'ZAc' never collide with 'GBP'/'ZAR')
 *   LC_getToken(token)     - {v1, v2, v3, usage} design-token row, e.g. 'COLOR_POSITIVE'
 *   LC_getDefault(key)     - default value from panel-defaults table, e.g. 'T10_MAX_SELECTED'
 *   (The TFB_* ranges above are read by the renderers DIRECTLY as named ranges, not via this API.)
 *
 * LOGGER TAGS: headline '[LC v1.1.0]' (bumps with file version); stable internal tag '[LC]'.
 ***************************************************************************************************/
var LC_VERSION = '1.3.3';
var LC_SHEET_NAME = '_Lists_Config';
var LC_NR_PREFIX = 'LC_';
var LC_TZ = 'Asia/Riyadh';
// Production workbook "Market Share Deepseek-V3" - fallback only; active spreadsheet wins.
var LC_FALLBACK_SPREADSHEET_ID = '1QaOSNHqKlCaqlnaB45O4RlajWeMNe5cAE-r2HGwsG04';
/* v1.1.0: the TFB_* consumer aliases this file OWNS and re-publishes on every rebuild. Removed
 * by exact name (NOT a blanket TFB_ prefix sweep) so a TFB_* range owned by another file - should
 * one ever exist - is never disturbed. */
var LC_TFB_OWNED_RANGES = ['TFB_FX_LOOKUP', 'TFB_DESIGN_TOKENS', 'TFB_PANEL_DEFAULTS'];
/** Resolve the working spreadsheet: container-bound active first, then by ID. */
function lcSs_() {
  var ss = null;
  try { ss = SpreadsheetApp.getActiveSpreadsheet(); } catch (e) { ss = null; }
  if (ss) return ss;
  return SpreadsheetApp.openById(LC_FALLBACK_SPREADSHEET_ID);
}
/** Timestamp string in workbook timezone. */
function lcNow_() {
  try { return Utilities.formatDate(new Date(), LC_TZ, 'yyyy-MM-dd HH:mm'); }
  catch (e) { return String(new Date()); }
}
/***************************************************************************************************
 * DATA DEFINITIONS (pure functions - no side effects; the mock harness loads these directly)
 ***************************************************************************************************/
/**
 * FX rows. pair = GOOGLEFINANCE currency pair quoted to SAR; div = divisor applied to the live
 * quote (100 for subunit codes); fallback = static rate (operator-editable in-sheet, values are
 * 2026-06 approximations - SAR is USD-pegged at 3.75); sub = parent currency for subunit codes.
 */
function lcFxRows_() {
  return [
    { ccy: 'SAR', pair: '',       div: 1,   fallback: 1.0,     sub: '' },
    { ccy: 'USD', pair: 'USDSAR', div: 1,   fallback: 3.75,    sub: '' },
    { ccy: 'EUR', pair: 'EURSAR', div: 1,   fallback: 4.05,    sub: '' },
    { ccy: 'GBP', pair: 'GBPSAR', div: 1,   fallback: 4.75,    sub: '' },
    { ccy: 'GBp', pair: 'GBPSAR', div: 100, fallback: 0.0475,  sub: 'GBP' },
    { ccy: 'GBX', pair: 'GBPSAR', div: 100, fallback: 0.0475,  sub: 'GBP' },
    { ccy: 'CHF', pair: 'CHFSAR', div: 1,   fallback: 4.20,    sub: '' },
    { ccy: 'JPY', pair: 'JPYSAR', div: 1,   fallback: 0.0245,  sub: '' },
    { ccy: 'CAD', pair: 'CADSAR', div: 1,   fallback: 2.74,    sub: '' },
    { ccy: 'AUD', pair: 'AUDSAR', div: 1,   fallback: 2.45,    sub: '' },
    { ccy: 'HKD', pair: 'HKDSAR', div: 1,   fallback: 0.48,    sub: '' },
    { ccy: 'CNY', pair: 'CNYSAR', div: 1,   fallback: 0.52,    sub: '' },
    { ccy: 'INR', pair: 'INRSAR', div: 1,   fallback: 0.0435,  sub: '' },
    { ccy: 'ZAR', pair: 'ZARSAR', div: 1,   fallback: 0.205,   sub: '' },
    { ccy: 'ZAc', pair: 'ZARSAR', div: 100, fallback: 0.00205, sub: 'ZAR' },
    { ccy: 'ZAC', pair: 'ZARSAR', div: 100, fallback: 0.00205, sub: 'ZAR' },
    { ccy: 'AED', pair: 'AEDSAR', div: 1,   fallback: 1.0211,  sub: '' },
    { ccy: 'KWD', pair: 'KWDSAR', div: 1,   fallback: 12.20,   sub: '' },
    { ccy: 'QAR', pair: 'QARSAR', div: 1,   fallback: 1.0302,  sub: '' },
    { ccy: 'EGP', pair: 'EGPSAR', div: 1,   fallback: 0.0750,  sub: '' },
    { ccy: 'TRY', pair: 'TRYSAR', div: 1,   fallback: 0.0900,  sub: '' },
    { ccy: 'ILS', pair: 'ILSSAR', div: 1,   fallback: 1.05,    sub: '' },
    // v1.3.0: thirteen currencies the 2026-08-05 audit found missing.
    // Order matches the operator's live sheet (inserted between ILS and
    // ILA). Fallbacks are that day's live rates, rounded.
    { ccy: 'ARS', pair: 'ARSSAR', div: 1,   fallback: 0.0025,  sub: '' },
    { ccy: 'CLP', pair: 'CLPSAR', div: 1,   fallback: 0.0041,  sub: '' },
    { ccy: 'DKK', pair: 'DKKSAR', div: 1,   fallback: 0.5791,  sub: '' },
    { ccy: 'IDR', pair: 'IDRSAR', div: 1,   fallback: 0.00021, sub: '' },
    { ccy: 'MXN', pair: 'MXNSAR', div: 1,   fallback: 0.2176,  sub: '' },
    { ccy: 'MYR', pair: 'MYRSAR', div: 1,   fallback: 0.9166,  sub: '' },
    { ccy: 'NOK', pair: 'NOKSAR', div: 1,   fallback: 0.3939,  sub: '' },
    { ccy: 'NZD', pair: 'NZDSAR', div: 1,   fallback: 2.1996,  sub: '' },
    { ccy: 'PLN', pair: 'PLNSAR', div: 1,   fallback: 1.0057,  sub: '' },
    { ccy: 'SEK', pair: 'SEKSAR', div: 1,   fallback: 0.3935,  sub: '' },
    { ccy: 'SGD', pair: 'SGDSAR', div: 1,   fallback: 2.9264,  sub: '' },
    { ccy: 'THB', pair: 'THBSAR', div: 1,   fallback: 0.1130,  sub: '' },
    { ccy: 'TWD', pair: 'TWDSAR', div: 1,   fallback: 0.1160,  sub: '' },
    // v1.3.1: KRW - 49 GM names (incl. 005930.KS Samsung) were FX-blocked.
    { ccy: 'KRW', pair: 'KRWSAR', div: 1,   fallback: 0.0027,  sub: '' },
    // v1.3.2 (2026-08-08): the 18 currencies below close the FX MAJOR gate
    // gap surfaced by the 2026-08-08 acceptance audit (51 currencies in
    // live use across the four pool pages vs 37 seeded). Every one of
    // these currently fails a candidate on missing FX alone — the same
    // KRW class v1.3.1 fixed. Fallbacks are 2026-08 approximations
    // (SAR is USD-pegged at 3.75; live GOOGLEFINANCE remains primary).
    { ccy: 'BDT', pair: 'BDTSAR', div: 1,   fallback: 0.0307,  sub: '' },
    { ccy: 'BHD', pair: 'BHDSAR', div: 1,   fallback: 9.97,    sub: '' },
    { ccy: 'BRL', pair: 'BRLSAR', div: 1,   fallback: 0.68,    sub: '' },
    { ccy: 'CNH', pair: 'CNHSAR', div: 1,   fallback: 0.525,   sub: '' },
    { ccy: 'COP', pair: 'COPSAR', div: 1,   fallback: 0.00091, sub: '' },
    { ccy: 'CZK', pair: 'CZKSAR', div: 1,   fallback: 0.163,   sub: '' },
    { ccy: 'HUF', pair: 'HUFSAR', div: 1,   fallback: 0.0106,  sub: '' },
    { ccy: 'JOD', pair: 'JODSAR', div: 1,   fallback: 5.29,    sub: '' },
    { ccy: 'KES', pair: 'KESSAR', div: 1,   fallback: 0.029,   sub: '' },
    { ccy: 'LKR', pair: 'LKRSAR', div: 1,   fallback: 0.0125,  sub: '' },
    { ccy: 'MAD', pair: 'MADSAR', div: 1,   fallback: 0.38,    sub: '' },
    { ccy: 'NGN', pair: 'NGNSAR', div: 1,   fallback: 0.0024,  sub: '' },
    { ccy: 'OMR', pair: 'OMRSAR', div: 1,   fallback: 9.75,    sub: '' },
    { ccy: 'PEN', pair: 'PENSAR', div: 1,   fallback: 1.00,    sub: '' },
    { ccy: 'PHP', pair: 'PHPSAR', div: 1,   fallback: 0.065,   sub: '' },
    { ccy: 'PKR', pair: 'PKRSAR', div: 1,   fallback: 0.0133,  sub: '' },
    { ccy: 'RON', pair: 'RONSAR', div: 1,   fallback: 0.82,    sub: '' },
    { ccy: 'VND', pair: 'VNDSAR', div: 1,   fallback: 0.000148, sub: '' },
    { ccy: 'ILA', pair: 'ILSSAR', div: 100, fallback: 0.0105,  sub: 'ILS' }
  ];
}
/** Dropdown lists. One workbook-scoped named range per list (data rows only, no header). */
function lcLists_() {
  var fx = lcFxRows_();
  var ccys = [];
  var i;
  for (i = 0; i < fx.length; i++) { ccys.push(fx[i].ccy); }
  return [
    { nr: 'LC_UniverseScope', header: 'Universe Scope',
      values: ['All Main Sheets', 'Market_Leaders', 'Global_Markets', 'Mutual_Funds', 'Commodities_FX'] },
    { nr: 'LC_RiskProfile', header: 'Risk Profile',
      values: ['Conservative', 'Moderate', 'Aggressive'] },
    { nr: 'LC_RiskLevel', header: 'Risk Level',
      values: ['Low', 'Medium', 'High'] },
    { nr: 'LC_YesNo', header: 'Yes / No',
      values: ['Yes', 'No'] },
    { nr: 'LC_NewsTrend', header: 'News Trend',
      values: ['Positive', 'Neutral', 'Unknown', 'Negative'] },
    { nr: 'LC_SectorTrend', header: 'Sector Trend',
      values: ['Positive', 'Neutral', 'Unknown', 'Negative'] },
    { nr: 'LC_VerdictOpportunity', header: 'Verdict (Opportunity)',
      values: ['INVEST', 'WATCH', 'DO_NOT_INVEST'] },
    { nr: 'LC_PortfolioAction', header: 'Portfolio Action',
      values: ['ADD', 'HOLD', 'TRIM', 'EXIT', 'BLOCK'] },
    { nr: 'LC_ConfidenceBand', header: 'Confidence',
      values: ['High', 'Medium', 'Low'] },
    { nr: 'LC_RebalanceMode', header: 'Rebalance Mode',
      values: ['Advisory', 'To Target', 'Off'] },
    { nr: 'LC_PeriodMonths', header: 'Period (Months)',
      values: [3, 6, 12, 18, 24, 36] },
    { nr: 'LC_BaseCurrency', header: 'Base Currency',
      values: ['SAR', 'USD'] },
    { nr: 'LC_AssetClass', header: 'Asset Class',
      values: ['Equity', 'ETF', 'REIT', 'Mutual Fund', 'Index Fund', 'Commodity', 'FX', 'Bond', 'Cash'] },
    { nr: 'LC_Market', header: 'Market',
      values: ['Saudi Arabia', 'USA', 'UK', 'Europe', 'Japan', 'Hong Kong', 'China', 'India', 'South Africa', 'GCC', 'Other'] },
    { nr: 'LC_Currency', header: 'Currency', values: ccys }
  ];
}
/** Design tokens and number formats (plan section 3.4). Renderers read these - never hardcode. */
function lcTokens_() {
  return [
    { t: 'COLOR_POSITIVE', v1: '#137333', v2: '#E6F4EA', v3: '\u25B2', usage: 'INVEST / ADD / positive deltas (L9: color always paired with symbol + word)' },
    { t: 'COLOR_WATCH',    v1: '#B45309', v2: '#FEF3C7', v3: '\u25CF', usage: 'WATCH / HOLD' },
    { t: 'COLOR_NEGATIVE', v1: '#B91C1C', v2: '#FDE8E8', v3: '\u25BC', usage: 'EXIT / DO_NOT_INVEST / negative deltas' },
    { t: 'COLOR_BLOCK',    v1: '#5F6368', v2: '#F1F3F4', v3: '\u25A0', usage: 'BLOCK / stale / missing data' },
    { t: 'COLOR_HEADER',   v1: '#FFFFFF', v2: '#1F2937', v3: '',       usage: 'table headers (white on slate)' },
    { t: 'COLOR_OPERATOR', v1: '#1A73E8', v2: '#E8F0FE', v3: '',       usage: 'operator-editable cells (L14)' },
    { t: 'COLOR_ZEBRA',    v1: '#F8F9FA', v2: '',        v3: '',       usage: 'zebra row shading' },
    { t: 'COLOR_BORDER',   v1: '#E0E0E0', v2: '',        v3: '',       usage: 'thin table borders' },
    { t: 'FMT_SAR',        v1: '#,##0 "SAR"', v2: '',    v3: '',       usage: 'SAR money values' },
    { t: 'FMT_PCT',        v1: '0.0"%"',  v2: '',        v3: '',       usage: 'percents 1dp (renderer pairs with up/down symbol)' },
    { t: 'FMT_PRICE',      v1: '#,##0.00', v2: '',       v3: '',       usage: 'prices, original currency, 2dp' },
    { t: 'FMT_DATE',       v1: 'yyyy-mm-dd HH:mm', v2: '', v3: '',     usage: 'timestamps / freshness stamps' }
  ];
}
/** Control panel defaults: plan section 4.1 (Top_10, T10_*) and 3.2 (My_Portfolio, PF_*).
 * CODE-keyed; published as LC_PanelDefaults and read by the LC_getDefault API. The label-keyed
 * TFB_PANEL_DEFAULTS (Section 5) derives its VALUES from this same table - see
 * lcTfbPanelDefaultsRows_ / lcPanelLabelByKey_ - so the two views cannot drift. */
function lcDefaults_() {
  return [
    ['T10_UNIVERSE_SCOPE', 'All Main Sheets', '4.1 - scan all four source pages'],
    ['T10_MAX_SELECTED', 10, '4.1 / L2 - Selected zone cap; no forced fill (v1.2.0: 3->10)'],
    ['T10_PERIOD_MONTHS', 12, '4.1 - horizon; days = months x 30.4375 (L5)'],
    ['T10_REQUIRED_ROI_PCT', 12, '4.1 - valuation ROI gate'],
    ['T10_REQUIRED_ANN_ROI_PCT', 10, '4.1 - annualized ROI gate'],
    ['T10_RISK_PROFILE', 'Moderate', '4.1'],
    ['T10_MIN_RELIABILITY', 70, '4.1 - MAJOR fail if below min minus 15 (4.2)'],
    ['T10_MIN_DQ', 80, '4.1 - data quality gate'],
    ['T10_MIN_RR', 2, '4.1 - risk/reward gate (4.4 downside math)'],
    ['T10_MAX_RISK_LEVEL', 'Medium', '4.1'],
    ['T10_ALLOW_CONFLICT', 'No', '4.1 - provider vs engine conflict'],
    ['T10_ALLOW_NEG_NEWS', 'No', '4.1 - Unknown passes (L6)'],
    ['T10_ALLOW_NEG_SECTOR', 'No', '4.1 - Unknown passes (L6)'],
    ['T10_MAX_PER_SECTOR', 2, '4.1 - diversification'],
    ['T10_MAX_PER_MARKET', 10, '4.1 - diversification (v1.2.0: 4->10)'],
    ['T10_INCLUDE_HOLDINGS', 'No', '4.1 - exclude current holdings from scan'],
    ['T10_BASE_CURRENCY', 'SAR', '4.1 / L1'],
    ['T10_REQUIRE_INVESTABLE', 'No', '4.1 investability gate (v1.3.3 seed; = DT10 built-in)'],
    ['T10_STABILITY_ENABLED', 'Yes', 'v1.3.0 stability master switch (v1.3.3 seed; = DT10 built-in)'],
    ['T10_STABILITY_CONFIRM_DAYS', 3, 'v1.3.0 stability entry-confirm days (v1.3.3 seed; = DT10_STAB_DEF_CONFIRM)'],
    ['T10_STABILITY_EXIT_DAYS', 3, 'v1.3.0 stability exit days (v1.3.3 seed; = DT10_STAB_DEF_EXIT)'],
    ['T10_STABILITY_RANK_BUFFER', 15, 'v1.3.0 stability rank buffer (v1.3.3 seed; = DT10_STAB_DEF_BUFFER)'],
    ['T10_STABILITY_SMOOTH_DAYS', 5, 'v1.3.0 stability smoothing window (v1.3.3 seed; = DT10_STAB_DEF_SMOOTH)'],
    ['PF_CASH_SAR', 0, '3.2 - operator sets real cash on My_Portfolio (operator-blue)'],
    ['PF_TARGET_CASH_PCT', 10, '3.2 control inputs'],
    ['PF_MAX_POSITION_PCT', 15, '3.2'],
    ['PF_MAX_SECTOR_PCT', 30, '3.2'],
    ['PF_MIN_REL_TO_ADD', 70, '3.2'],
    ['PF_MIN_DQ_TO_ADD', 80, '3.2'],
    ['PF_REBALANCE_MODE', 'Advisory', '3.2']
  ];
}
/**
 * v1.1.0 - maps each CODE key in lcDefaults_() to the VERBATIM panel LABEL the consumers look up.
 * The 23 'T10:' labels match 16_Decision_Top10.gs DT10_PANEL exactly (v1.3.3: +6); the 7 'PF:' labels match
 * 10_My_Portfolio.gs PD_PANEL / 18_Decision_Diagnostics.gs DD_PF_PANEL_LABELS_FALLBACK exactly
 * (plan section 3.2). A code without an entry here is intentionally omitted from TFB_PANEL_DEFAULTS
 * (it is not a consumer-facing panel input); lcTfbPanelDefaultsRows_ logs a WARN if that happens.
 */
function lcPanelLabelByKey_() {
  return {
    'T10_UNIVERSE_SCOPE':       'T10: Universe Scope',
    'T10_MAX_SELECTED':         'T10: Max Selected',
    'T10_PERIOD_MONTHS':        'T10: Period (Months)',
    'T10_REQUIRED_ROI_PCT':     'T10: Required ROI %',
    'T10_REQUIRED_ANN_ROI_PCT': 'T10: Required Annualized ROI %',
    'T10_RISK_PROFILE':         'T10: Risk Profile',
    'T10_MIN_RELIABILITY':      'T10: Min Reliability',
    'T10_MIN_DQ':               'T10: Min Data Quality',
    'T10_MIN_RR':               'T10: Min Risk/Reward',
    'T10_MAX_RISK_LEVEL':       'T10: Max Risk Level',
    'T10_ALLOW_CONFLICT':       'T10: Allow Conflict',
    'T10_ALLOW_NEG_NEWS':       'T10: Allow Negative News',
    'T10_ALLOW_NEG_SECTOR':     'T10: Allow Negative Sector',
    'T10_MAX_PER_SECTOR':       'T10: Max Per Sector',
    'T10_MAX_PER_MARKET':       'T10: Max Per Market',
    'T10_INCLUDE_HOLDINGS':     'T10: Include Portfolio Holdings',
    'T10_BASE_CURRENCY':        'T10: Base Currency',
    'T10_REQUIRE_INVESTABLE':   'T10: Require Investable',
    'T10_STABILITY_ENABLED':    'T10: Stability Enabled',
    'T10_STABILITY_CONFIRM_DAYS': 'T10: Stability Confirm Days',
    'T10_STABILITY_EXIT_DAYS':  'T10: Stability Exit Days',
    'T10_STABILITY_RANK_BUFFER': 'T10: Stability Rank Buffer',
    'T10_STABILITY_SMOOTH_DAYS': 'T10: Stability Smooth Days',
    'PF_CASH_SAR':              'PF: Cash Available SAR',
    'PF_TARGET_CASH_PCT':       'PF: Target Cash %',
    'PF_MAX_POSITION_PCT':      'PF: Max Position %',
    'PF_MAX_SECTOR_PCT':        'PF: Max Sector %',
    'PF_MIN_REL_TO_ADD':        'PF: Min Reliability to Add',
    'PF_MIN_DQ_TO_ADD':         'PF: Min DQ to Add',
    'PF_REBALANCE_MODE':        'PF: Rebalance Mode'
  };
}
/**
 * v1.1.0 - builds the label-keyed TFB_PANEL_DEFAULTS rows as [label, value, notes], deriving the
 * VALUE/notes from lcDefaults_() and the LABEL from lcPanelLabelByKey_(). Single source of truth:
 * editing a default in lcDefaults_() updates BOTH LC_PanelDefaults (code-keyed) and this view.
 */
function lcTfbPanelDefaultsRows_() {
  var defs = lcDefaults_();
  var labelByKey = lcPanelLabelByKey_();
  var out = [];
  var i;
  for (i = 0; i < defs.length; i++) {
    var key = defs[i][0];
    var label = labelByKey[key];
    if (!label) {
      Logger.log('[LC] WARN panel default key has no consumer label, omitted from '
                 + 'TFB_PANEL_DEFAULTS: ' + key);
      continue;
    }
    out.push([label, defs[i][1], defs[i][2]]);
  }
  return out;
}
/***************************************************************************************************
 * BUILDER
 ***************************************************************************************************/
/** MAIN ENTRY: create / rebuild the _Lists_Config sheet. Returns a one-line summary string. */
function buildListsConfig() {
  var t0 = new Date().getTime();
  var ss = lcSs_();
  lcRemoveNamedRanges_(ss);
  var old = ss.getSheetByName(LC_SHEET_NAME);
  if (old) { ss.deleteSheet(old); }
  var sh = ss.insertSheet(LC_SHEET_NAME);
  try { sh.setTabColor('#9AA0A6'); } catch (eTab) {}
  // Title block
  sh.getRange(1, 1).setValue('_Lists_Config \u2014 TFB reference lists, FX table, design tokens & panel defaults (v' + LC_VERSION + ')')
    .setFontWeight('bold').setFontSize(12);
  sh.getRange(2, 1).setValue('Generated: ' + lcNow_() + ' \u00B7 Owner: 15_Lists_Config.gs \u00B7 Named ranges: LC_* (API) + TFB_* (consumer aliases for 16/10/18) \u2014 do not rename \u00B7 Rollback: delete this sheet')
    .setFontColor('#5F6368').setFontStyle('italic');
  var opRanges = [];   // operator-blue ranges, excluded from sheet protection (L14)
  var row = 4;
  row = lcWriteLists_(ss, sh, row);
  row = row + 2;
  row = lcWriteFx_(ss, sh, row, opRanges);
  row = row + 2;
  row = lcWriteTokens_(ss, sh, row);
  row = row + 2;
  row = lcWriteDefaults_(ss, sh, row);
  row = row + 2;
  row = lcWriteTfbPanelDefaults_(ss, sh, row);   // v1.1.0: label-keyed TFB_PANEL_DEFAULTS
  // Chrome
  try {
    sh.setFrozenRows(2);
    sh.setColumnWidths(1, lcLists_().length, 170);
  } catch (eChrome) {}
  lcApplyProtection_(sh, opRanges);
  SpreadsheetApp.flush();
  var ms = new Date().getTime() - t0;
  var msg = '[LC v' + LC_VERSION + '] _Lists_Config built in ' + ms + ' ms \u00B7 lists=' + lcLists_().length +
            ' \u00B7 fx=' + lcFxRows_().length + ' \u00B7 tokens=' + lcTokens_().length +
            ' \u00B7 defaults=' + lcDefaults_().length +
            ' \u00B7 TFB aliases=3 (FX/tokens/panel-defaults, ' + lcTfbPanelDefaultsRows_().length + ' labels)';
  Logger.log(msg);
  try { ss.toast(msg, 'Lists_Config', 8); } catch (eToast) {}
  return msg;
}
/** Remove every workbook-scoped named range owned by this file: the LC_* family (by prefix) and
 *  the TFB_* consumer aliases (by EXACT name - never a blanket TFB_ sweep). */
function lcRemoveNamedRanges_(ss) {
  var owned = {};
  var k;
  for (k = 0; k < LC_TFB_OWNED_RANGES.length; k++) { owned[LC_TFB_OWNED_RANGES[k]] = true; }
  var nrs = ss.getNamedRanges();
  var i;
  for (i = 0; i < nrs.length; i++) {
    var nm = nrs[i].getName();
    if (nm.indexOf(LC_NR_PREFIX) === 0 || owned[nm] === true) {
      nrs[i].remove();
    }
  }
}
/** Section 1: dropdown lists, one column each, named range per list (data rows only). */
function lcWriteLists_(ss, sh, row) {
  var lists = lcLists_();
  lcSectionTitle_(sh, row, '1. DROPDOWN LISTS \u2014 one named range per column (data-only, no header)');
  var headRow = row + 1;
  var i, j, maxLen = 0;
  var headers = [];
  for (i = 0; i < lists.length; i++) {
    headers.push(lists[i].header + '\n(' + lists[i].nr + ')');
    if (lists[i].values.length > maxLen) { maxLen = lists[i].values.length; }
  }
  lcHeaderStyle_(sh.getRange(headRow, 1, 1, lists.length).setValues([headers]));
  for (i = 0; i < lists.length; i++) {
    var col = [];
    for (j = 0; j < lists[i].values.length; j++) { col.push([lists[i].values[j]]); }
    var rng = sh.getRange(headRow + 1, i + 1, col.length, 1);
    rng.setValues(col);
    ss.setNamedRange(lists[i].nr, rng);
  }
  try {
    sh.getRange(headRow, 1, maxLen + 1, lists.length)
      .setBorder(true, true, true, true, true, true, '#E0E0E0', SpreadsheetApp.BorderStyle.SOLID);
  } catch (eB) {}
  return headRow + maxLen;
}
/** Section 2: FX table to SAR - live + fallback + effective + flag (L6).
 *  v1.1.0: also published as TFB_FX_LOOKUP (same range; consumers read CCY@col0, Effective@col3). */
function lcWriteFx_(ss, sh, row, opRanges) {
  var fx = lcFxRows_();
  var n = fx.length;
  lcSectionTitle_(sh, row, '2. FX TABLE \u2192 SAR \u2014 live GOOGLEFINANCE + operator-editable static fallback (L6: missing FX \u21D2 gate fail / BLOCK)  [LC_FX_Table = TFB_FX_LOOKUP]');
  var headRow = row + 1;
  var headers = ['CCY', 'Live Rate (GOOGLEFINANCE)', 'Static Fallback (operator-editable)',
                 'Effective \u2192 SAR', 'Source', 'Subunit Of', 'Updated'];
  lcHeaderStyle_(sh.getRange(headRow, 1, 1, headers.length).setValues([headers]));
  var r0 = headRow + 1;
  var ccyVals = [], liveF = [], fbVals = [], effF = [], srcF = [], subVals = [], updF = [];
  var i, r;
  for (i = 0; i < n; i++) {
    r = r0 + i;
    ccyVals.push([fx[i].ccy]);
    if (fx[i].pair === '') {
      liveF.push(['=1']);  // SAR base
    } else if (fx[i].div === 1) {
      liveF.push(['=IFERROR(GOOGLEFINANCE("CURRENCY:' + fx[i].pair + '"),"")']);
    } else {
      liveF.push(['=IFERROR(GOOGLEFINANCE("CURRENCY:' + fx[i].pair + '")/' + String(fx[i].div) + ',"")']);
    }
    fbVals.push([fx[i].fallback]);
    effF.push(['=IF(ISNUMBER(B' + r + '),B' + r + ',C' + r + ')']);
    srcF.push(['=IF(ISNUMBER(B' + r + '),"LIVE","FALLBACK")']);
    subVals.push([fx[i].sub]);
    updF.push(['=IF(ISNUMBER(B' + r + '),TEXT(NOW(),"yyyy-mm-dd HH:mm"),"\u2014")']);
  }
  sh.getRange(r0, 1, n, 1).setValues(ccyVals);
  sh.getRange(r0, 2, n, 1).setFormulas(liveF);
  var fbRange = sh.getRange(r0, 3, n, 1);
  fbRange.setValues(fbVals).setFontColor('#1A73E8').setBackground('#E8F0FE'); // COLOR_OPERATOR
  sh.getRange(r0, 4, n, 1).setFormulas(effF);
  sh.getRange(r0, 5, n, 1).setFormulas(srcF);
  sh.getRange(r0, 6, n, 1).setValues(subVals);
  sh.getRange(r0, 7, n, 1).setFormulas(updF);
  try { sh.getRange(r0, 2, n, 3).setNumberFormat('0.00####'); } catch (eF) {}
  try {
    sh.getRange(headRow, 1, n + 1, headers.length)
      .setBorder(true, true, true, true, true, true, '#E0E0E0', SpreadsheetApp.BorderStyle.SOLID);
  } catch (eB2) {}
  var fxRange = sh.getRange(r0, 1, n, 7);
  ss.setNamedRange('LC_FX_Table', fxRange);
  ss.setNamedRange('TFB_FX_LOOKUP', fxRange);   // v1.1.0 alias (CCY@0, Effective@3 - what consumers read)
  opRanges.push(fbRange);
  // Source flag conditional colors: LIVE = positive token, FALLBACK = watch token
  try {
    var rules = sh.getConditionalFormatRules();
    rules.push(SpreadsheetApp.newConditionalFormatRule()
      .whenTextEqualTo('LIVE').setFontColor('#137333').setBackground('#E6F4EA')
      .setRanges([sh.getRange(r0, 5, n, 1)]).build());
    rules.push(SpreadsheetApp.newConditionalFormatRule()
      .whenTextEqualTo('FALLBACK').setFontColor('#B45309').setBackground('#FEF3C7')
      .setRanges([sh.getRange(r0, 5, n, 1)]).build());
    sh.setConditionalFormatRules(rules);
  } catch (eCF) {
    Logger.log('[LC] conditional format skipped: ' + eCF);
  }
  return r0 + n - 1;
}
/** Section 3: design tokens + number formats, with live color swatches on token cells.
 *  v1.1.0: also published as TFB_DESIGN_TOKENS (same range; consumers read name@0, fg@1, bg@2). */
function lcWriteTokens_(ss, sh, row) {
  var toks = lcTokens_();
  lcSectionTitle_(sh, row, '3. DESIGN TOKENS & NUMBER FORMATS (3.4) \u2014 renderers read these, never hardcode  [LC_DesignTokens = TFB_DESIGN_TOKENS]');
  var headRow = row + 1;
  var headers = ['Token', 'Value 1 (fg / format)', 'Value 2 (bg)', 'Value 3 (symbol)', 'Usage'];
  lcHeaderStyle_(sh.getRange(headRow, 1, 1, headers.length).setValues([headers]));
  var r0 = headRow + 1;
  var rows = [];
  var i;
  for (i = 0; i < toks.length; i++) {
    rows.push([toks[i].t, toks[i].v1, toks[i].v2, toks[i].v3, toks[i].usage]);
  }
  sh.getRange(r0, 1, rows.length, 5).setValues(rows);
  sh.getRange(r0, 5, rows.length, 1).setWrap(true);
  // Swatches
  for (i = 0; i < toks.length; i++) {
    if (toks[i].t.indexOf('COLOR_') === 0) {
      try {
        if (toks[i].v2) {
          sh.getRange(r0 + i, 1).setFontColor(toks[i].v1).setBackground(toks[i].v2);
        } else {
          sh.getRange(r0 + i, 1).setBackground(toks[i].v1);
        }
      } catch (eSw) {}
    }
  }
  try {
    sh.getRange(headRow, 1, rows.length + 1, 5)
      .setBorder(true, true, true, true, true, true, '#E0E0E0', SpreadsheetApp.BorderStyle.SOLID);
  } catch (eB3) {}
  var tokRange = sh.getRange(r0, 1, rows.length, 5);
  ss.setNamedRange('LC_DesignTokens', tokRange);
  ss.setNamedRange('TFB_DESIGN_TOKENS', tokRange);   // v1.1.0 alias
  return r0 + rows.length - 1;
}
/** Section 4: control panel defaults (key / default / notes). CODE-keyed; LC_PanelDefaults. */
function lcWriteDefaults_(ss, sh, row) {
  var defs = lcDefaults_();
  lcSectionTitle_(sh, row, '4. CONTROL PANEL DEFAULTS \u2014 CODE-keyed (4.1 Top_10 \u00B7 3.2 My_Portfolio), read by the LC_getDefault API  [LC_PanelDefaults]');
  var headRow = row + 1;
  var headers = ['Key', 'Default', 'Notes'];
  lcHeaderStyle_(sh.getRange(headRow, 1, 1, headers.length).setValues([headers]));
  var r0 = headRow + 1;
  sh.getRange(r0, 1, defs.length, 3).setValues(defs);
  sh.getRange(r0, 3, defs.length, 1).setWrap(true).setFontColor('#5F6368');
  try {
    sh.getRange(headRow, 1, defs.length + 1, 3)
      .setBorder(true, true, true, true, true, true, '#E0E0E0', SpreadsheetApp.BorderStyle.SOLID);
  } catch (eB4) {}
  ss.setNamedRange('LC_PanelDefaults', sh.getRange(r0, 1, defs.length, 3));
  return r0 + defs.length - 1;
}
/** Section 5 (v1.1.0): CONSUMER panel defaults - LABEL-keyed view published as TFB_PANEL_DEFAULTS.
 *  Read VERBATIM by 16_Decision_Top10.gs (dt10PanelDefaults_), 10_My_Portfolio.gs
 *  (pdPanelDefaults_) and verified by 18_Decision_Diagnostics.gs (ddCheckConfig_). Consumers read
 *  Label@col0, Default@col1. */
function lcWriteTfbPanelDefaults_(ss, sh, row) {
  var rows = lcTfbPanelDefaultsRows_();
  lcSectionTitle_(sh, row, '5. CONSUMER PANEL DEFAULTS \u2014 LABEL-keyed (verbatim), read by 16/10 + verified by 18  [TFB_PANEL_DEFAULTS]');
  var headRow = row + 1;
  var headers = ['Panel Label (verbatim)', 'Default', 'Notes'];
  lcHeaderStyle_(sh.getRange(headRow, 1, 1, headers.length).setValues([headers]));
  var r0 = headRow + 1;
  if (rows.length > 0) {
    sh.getRange(r0, 1, rows.length, 3).setValues(rows);
    sh.getRange(r0, 3, rows.length, 1).setWrap(true).setFontColor('#5F6368');
    ss.setNamedRange('TFB_PANEL_DEFAULTS', sh.getRange(r0, 1, rows.length, 3));
  } else {
    Logger.log('[LC] WARN TFB_PANEL_DEFAULTS not published - zero label rows produced.');
  }
  try {
    sh.getRange(headRow, 1, (rows.length > 0 ? rows.length : 1) + 1, 3)
      .setBorder(true, true, true, true, true, true, '#E0E0E0', SpreadsheetApp.BorderStyle.SOLID);
  } catch (eB5) {}
  return r0 + (rows.length > 0 ? rows.length - 1 : 0);
}
/** Bold dark section title. */
function lcSectionTitle_(sh, row, text) {
  sh.getRange(row, 1).setValue(text).setFontWeight('bold').setFontColor('#1F2937').setFontSize(11);
}
/** Header token styling (COLOR_HEADER). */
function lcHeaderStyle_(rng) {
  return rng.setFontColor('#FFFFFF').setBackground('#1F2937').setFontWeight('bold')
            .setWrap(true).setVerticalAlignment('middle');
}
/** Warning-only sheet protection; operator-blue ranges stay freely editable (L14). */
function lcApplyProtection_(sh, opRanges) {
  try {
    var prot = sh.protect();
    prot.setDescription('_Lists_Config v' + LC_VERSION + ' \u2014 generated sheet; only operator-blue cells are intended for edits');
    prot.setWarningOnly(true);
    if (opRanges && opRanges.length > 0) { prot.setUnprotectedRanges(opRanges); }
  } catch (eP) {
    Logger.log('[LC] protection skipped: ' + eP);
  }
}
/***************************************************************************************************
 * PUBLIC API (consumed by P2 panel echo, P4 16_Decision_Top10.gs, P6 portfolio renderers)
 ***************************************************************************************************/
/** Values of a list named range (e.g. 'LC_RiskProfile') as a flat array. Empty array if missing. */
function LC_getList(namedRange) {
  var rng = lcSs_().getRangeByName(namedRange);
  if (!rng) return [];
  var vals = rng.getValues();
  var out = [];
  var i;
  for (i = 0; i < vals.length; i++) {
    if (vals[i][0] !== '' && vals[i][0] !== null) { out.push(vals[i][0]); }
  }
  return out;
}
/**
 * Effective FX rate to SAR for a currency code, or null.
 * Pass 1 is exact (case-sensitive) so subunit codes 'GBp'/'ZAc' never collide with 'GBP'/'ZAR'.
 * Pass 2 is case-insensitive but only against fully-uppercase row codes ('usd' resolves to USD,
 * 'gbx' to GBX) - it can never silently remap a subunit.
 */
function LC_getFxToSar(ccy) {
  if (!ccy) return null;
  var rng = lcSs_().getRangeByName('LC_FX_Table');
  if (!rng) return null;
  var vals = rng.getValues();
  var want = String(ccy);
  var i, eff, code;
  for (i = 0; i < vals.length; i++) {
    if (String(vals[i][0]) === want) {
      eff = vals[i][3];
      return (typeof eff === 'number' && isFinite(eff) && eff > 0) ? eff : null;
    }
  }
  var wantUp = want.toUpperCase();
  for (i = 0; i < vals.length; i++) {
    code = String(vals[i][0]);
    if (code === code.toUpperCase() && code === wantUp) {
      eff = vals[i][3];
      return (typeof eff === 'number' && isFinite(eff) && eff > 0) ? eff : null;
    }
  }
  return null;
}
/** Design-token row as {v1, v2, v3, usage}, or null. */
function LC_getToken(token) {
  var rng = lcSs_().getRangeByName('LC_DesignTokens');
  if (!rng) return null;
  var vals = rng.getValues();
  var i;
  for (i = 0; i < vals.length; i++) {
    if (String(vals[i][0]) === String(token)) {
      return { v1: vals[i][1], v2: vals[i][2], v3: vals[i][3], usage: vals[i][4] };
    }
  }
  return null;
}
/** Default value for a panel key (e.g. 'T10_MAX_SELECTED'), or null. */
function LC_getDefault(key) {
  var rng = lcSs_().getRangeByName('LC_PanelDefaults');
  if (!rng) return null;
  var vals = rng.getValues();
  var i;
  for (i = 0; i < vals.length; i++) {
    if (String(vals[i][0]) === String(key)) { return vals[i][1]; }
  }
  return null;
}
/***************************************************************************************************
 * SELF-TEST (P1 acceptance: named ranges resolve, validations resolve, FX USD live-or-3.75 + flag,
 *            AND v1.1.0 TFB_* aliases resolve with the right shapes / label keys)
 ***************************************************************************************************/
function listsConfigSelfTest() {
  var ss = lcSs_();
  var results = [];
  var pass = true;
  function check(name, ok, detail) {
    results.push((ok ? 'PASS' : 'FAIL') + ' \u00B7 ' + name + (detail ? ' \u00B7 ' + detail : ''));
    if (!ok) { pass = false; }
  }
  var sh = ss.getSheetByName(LC_SHEET_NAME);
  check('sheet exists', !!sh, LC_SHEET_NAME);
  // 1) Every list named range resolves with the expected length
  var lists = lcLists_();
  var i;
  for (i = 0; i < lists.length; i++) {
    var got = LC_getList(lists[i].nr);
    check('named range ' + lists[i].nr, got.length === lists[i].values.length,
          got.length + '/' + lists[i].values.length + ' values');
  }
  // 2) FX table: USD live-or-3.75 with flag; all effective rates numeric; subunit math
  var fxRng = ss.getRangeByName('LC_FX_Table');
  check('named range LC_FX_Table', !!fxRng, fxRng ? fxRng.getA1Notation() : 'missing');
  var usd = LC_getFxToSar('USD');
  check('FX USD effective numeric', usd !== null, 'effective=' + usd);
  check('FX USD plausible (3.5\u20134.0)', usd !== null && usd >= 3.5 && usd <= 4.0, String(usd));
  if (fxRng) {
    var fv = fxRng.getValues();
    var usdSrc = '';
    var allOk = true;
    var bad = '';
    for (i = 0; i < fv.length; i++) {
      if (String(fv[i][0]) === 'USD') { usdSrc = String(fv[i][4]); }
      var e3 = fv[i][3];
      if (!(typeof e3 === 'number' && isFinite(e3) && e3 > 0)) { allOk = false; bad = bad + fv[i][0] + ' '; }
    }
    check('FX USD source flag LIVE/FALLBACK', usdSrc === 'LIVE' || usdSrc === 'FALLBACK', usdSrc);
    check('all FX Effective rates numeric > 0', allOk, bad === '' ? (fv.length + ' rows') : ('bad: ' + bad));
  }
  var gbp = LC_getFxToSar('GBP');
  var gbpSub = LC_getFxToSar('GBp');
  check('subunit GBp = GBP/100', gbp !== null && gbpSub !== null && Math.abs(gbpSub - gbp / 100) < 0.000001,
        gbpSub + ' vs ' + gbp + '/100');
  var gbxAlias = LC_getFxToSar('gbx');
  check('alias gbx resolves to GBX row', gbxAlias !== null && gbpSub !== null && Math.abs(gbxAlias - gbpSub) < 0.000001,
        String(gbxAlias));
  // 3) Tokens + defaults resolve
  var tok = LC_getToken('COLOR_POSITIVE');
  check('token COLOR_POSITIVE', !!tok && tok.v1 === '#137333' && tok.v2 === '#E6F4EA',
        tok ? (tok.v1 + ' / ' + tok.v2) : 'missing');
  var fmt = LC_getToken('FMT_SAR');
  check('token FMT_SAR', !!fmt && String(fmt.v1).indexOf('SAR') >= 0, fmt ? String(fmt.v1) : 'missing');
  var ms = LC_getDefault('T10_MAX_SELECTED');
  check('default T10_MAX_SELECTED = 10', ms === 10, String(ms));
  var bc = LC_getDefault('T10_BASE_CURRENCY');
  check('default T10_BASE_CURRENCY = SAR', bc === 'SAR', String(bc));
  // 4) Data validation resolves from a list named range (built on scratch cell, then cleared)
  var okVal = false;
  try {
    if (sh) {
      var scratch = sh.getRange(1, 20);
      var rule = SpreadsheetApp.newDataValidation()
        .requireValueInRange(ss.getRangeByName('LC_RiskProfile'), true).build();
      scratch.setDataValidation(rule);
      okVal = scratch.getDataValidation() !== null;
      scratch.clearDataValidations();
    }
  } catch (eV) { okVal = false; }
  check('validation resolves from LC_RiskProfile', okVal, '');
  // 5) v1.1.0 TFB_* consumer aliases resolve with the EXACT shapes / label keys the renderers read
  var tfbFx = ss.getRangeByName('TFB_FX_LOOKUP');
  check('alias TFB_FX_LOOKUP resolves', !!tfbFx, tfbFx ? tfbFx.getA1Notation() : 'missing');
  if (tfbFx) {
    var tfv = tfbFx.getValues();
    var tfbUsdEff = null, tfbSarOk = false;
    for (i = 0; i < tfv.length; i++) {
      var c0 = String(tfv[i][0]);
      var ev = tfv[i][3];
      var evOk = (typeof ev === 'number' && isFinite(ev) && ev > 0);
      if (c0 === 'USD') { tfbUsdEff = evOk ? ev : null; }
      if (c0.toUpperCase() === 'SAR' && evOk) { tfbSarOk = true; }
    }
    check('TFB_FX_LOOKUP USD effective at col3 (3.5\u20134.0)', tfbUsdEff !== null && tfbUsdEff >= 3.5 && tfbUsdEff <= 4.0, String(tfbUsdEff));
    check('TFB_FX_LOOKUP SAR anchor present', tfbSarOk, '');
  }
  var tfbTok = ss.getRangeByName('TFB_DESIGN_TOKENS');
  check('alias TFB_DESIGN_TOKENS resolves', !!tfbTok, tfbTok ? tfbTok.getA1Notation() : 'missing');
  if (tfbTok) {
    var ttv = tfbTok.getValues();
    var tfbPosOk = false;
    for (i = 0; i < ttv.length; i++) {
      if (String(ttv[i][0]) === 'COLOR_POSITIVE') {
        tfbPosOk = (String(ttv[i][1]) === '#137333' && String(ttv[i][2]) === '#E6F4EA');
      }
    }
    check('TFB_DESIGN_TOKENS COLOR_POSITIVE fg@col1 / bg@col2', tfbPosOk, '');
  }
  var tfbPd = ss.getRangeByName('TFB_PANEL_DEFAULTS');
  check('alias TFB_PANEL_DEFAULTS resolves', !!tfbPd, tfbPd ? tfbPd.getA1Notation() : 'missing');
  if (tfbPd) {
    var pv = tfbPd.getValues();
    var byLabel = {};
    var t10Count = 0, pfCount = 0;
    for (i = 0; i < pv.length; i++) {
      var lab = String(pv[i][0]);
      byLabel[lab] = pv[i][1];
      if (lab.indexOf('T10: ') === 0) { t10Count++; }
      if (lab.indexOf('PF: ') === 0) { pfCount++; }
    }
    check('TFB_PANEL_DEFAULTS T10 labels = 23', t10Count === 23, String(t10Count));
    check('TFB_PANEL_DEFAULTS PF labels = 7', pfCount === 7, String(pfCount));
    check('TFB_PANEL_DEFAULTS label-keyed "T10: Max Selected" = 10', byLabel['T10: Max Selected'] === 10, String(byLabel['T10: Max Selected']));
    check('TFB_PANEL_DEFAULTS label-keyed "PF: Rebalance Mode" = Advisory', byLabel['PF: Rebalance Mode'] === 'Advisory', String(byLabel['PF: Rebalance Mode']));
    check('TFB_PANEL_DEFAULTS is label-keyed (no CODE key T10_MAX_SELECTED)', byLabel['T10_MAX_SELECTED'] === undefined, '');
  }
  var head = '[LC v' + LC_VERSION + '] SELF-TEST ' + (pass ? 'PASS' : 'FAIL') + ' (' + results.length + ' checks)';
  Logger.log(head + '\n' + results.join('\n'));
  try { ss.toast(head, 'Lists_Config', 8); } catch (eT) {}
  return { pass: pass, checks: results };
}