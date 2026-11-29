/**
 * 99_Data_Audit.gs
 * Tadawul Tracker — Per-Row Data Audit
 * Version: 1.4.1
 *
 * Aligned with current dashboard contract:
 * - 00_Config.gs        v1.12.6 (isDecisionOwnedPage_ authority)
 * - 03_Schema.gs        v2.7.0
 * - 04_Format.gs        v2.15.0
 * - 05_Refresh.gs       v1.12.2
 * - 07_Global_Markets   v1.7.1
 * - 11_SpecialPages     v1.8.5
 * - 16_Decision_Top10   v1.0.1 (Top_10 cockpit owner)
 * - 99_Diag.gs          v2.4.0
 *
 * v1.4.1 ALIGNMENT  (no logic change — banner + documentation sync only)
 * -----------------
 * 1. "Aligned with" banner refreshed to the live cascade: 05_Refresh
 *    v1.12.0 -> v1.12.2, 11_SpecialPages v1.8.4 -> v1.8.5, 16_Decision_Top10
 *    v1.0.0 -> v1.0.1, and 04_Format v2.15.0 added. These are comment-only
 *    references; the audit logic is typeof-guarded and version-independent,
 *    so refreshing them changes no behavior.
 * 2. KNOWN-STALE view fields DOCUMENTED, not changed (no guessing). The five
 *    _layoutAViewFields_() entries predate a schema/vocabulary change: four
 *    of them — 'Fundamental View', 'Technical View', 'Risk View', 'Value
 *    View' — are no longer present on the live 115-column pages (only
 *    'Upside %' remains). In THIS file the impact is NIL:
 *    _countLayoutAViewsPopulated_ skips columns it cannot resolve (idxMap
 *    miss => not counted), so no false finding is produced, and the resulting
 *    `layoutAViewsPopulated` tally is informational only — it is never
 *    written to the audit sheet and never drives a severity. The list is
 *    preserved verbatim (zero removals) pending the authoritative current
 *    "view" vocabulary from the engine/schema, the same dependency that gates
 *    the 99_Diag.gs view-field fix. See the in-place note on
 *    _layoutAViewFields_().
 * 3. Audit-version string in _writeAuditSheet_ bumped 1.4.0 -> 1.4.1. Every
 *    function and check carried verbatim from v1.4.0 (58 functions; nothing
 *    added or removed).
 *
 * Current expected sheet widths:
 * - Market_Leaders       115 columns
 * - Global_Markets       115 columns
 * - Commodities_FX       115 columns
 * - Mutual_Funds         115 columns
 * - My_Portfolio         122 columns (115 + Option-A engine decision columns)
 * - Top_10_Investments   DECISION COCKPIT (16_Decision_Top10.gs) — audits SKIP
 *   it via the decision-owned guard; the legacy 118 contract applies only when
 *   00_Config v1.12.6 is not installed (graceful degradation).
 *
 * v1.4.0 MAIN FIXES  (Plan v5.0 decision-wiring pass)
 * -----------------
 * 1. FIX: My_Portfolio expected width 115 -> 122 (Option-A widen,
 *    data_engine_v2 v5.80.0 / schema_registry v2.14.0 / 00_Config v1.12.3).
 *    The stale 115 produced a false "Width mismatch" schema warning on every
 *    My_Portfolio audit. The final-header check is SKIPPED for My_Portfolio
 *    (the 122 tail ends in engine decision columns, not Warnings).
 * 2. DECISION-OWNED GUARD: _runAudit_ skips decision cockpit pages (Top_10)
 *    BEFORE any sheet read, returning a skip report the writer prints as a
 *    single informational line pointing to tfbDecisionDiagnostics
 *    (18_Decision_Diagnostics.gs). auditAllPages therefore stays clean of
 *    cockpit noise; auditTop10Investments returns the skip. Without
 *    isDecisionOwnedPage_ (00_Config pre-v1.12.6), behavior is byte-identical
 *    to v1.3.0.
 * 3. Everything else carried verbatim from v1.3.0 (56 functions unchanged;
 *    +2 guard helpers).
 *
 * v1.3.0 MAIN FIXES
 * -----------------
 * 1. Replaces old v5.74 / 106-column / 109 Top10 assumptions with
 *    the current 115 / 118 schema contract.
 *
 * 2. Adds full Investability Gate audit:
 *      Forecast Source
 *      Data Quality Score
 *      Forecast Reliability Score
 *      Provider/Engine Conflict
 *      Conflict Type
 *      Final Decision Basis
 *      Investability Status
 *      Final Action
 *      Block Reason
 *
 * 3. Adds direct investment reliability checks:
 *      - INVEST with blank Current Price
 *      - INVEST with Expected ROI 3M <= 0
 *      - INVEST with Expected ROI 12M <= 0
 *      - INVEST with HIGH Risk Bucket
 *      - INVEST with Provider/Engine Conflict = TRUE
 *      - INVEST with nonblank Block Reason
 *      - INVEST with Data Quality Score below threshold
 *      - INVEST with Forecast Reliability Score below threshold
 *      - REDUCE / SELL / AVOID with Final Action = INVEST
 *
 * 4. Adds Top_10_Investments strict shortlist audit:
 *      Top10 rows must be strict-approved investment candidates.
 *
 * 5. Corrects canonical scoring v5.74 header names:
 *      Scoring Reco Source
 *      Overall Score (Raw)
 *
 * 6. Main pages are expected to end with Warnings, not Block Reason.
 *    Block Reason is an investability-gate column, not the final column.
 *
 * Usage:
 *   auditGlobalMarkets()
 *   auditMarketLeaders()
 *   auditTop10Investments()
 *   auditPage('Global_Markets')
 *   auditAllPages()
 *   auditPageWithHistory('Global_Markets')
 */

'use strict';

/* =========================================================
 * Public entry points
 * ========================================================= */

function auditGlobalMarkets() {
  return auditPage('Global_Markets');
}

function auditMarketLeaders() {
  return auditPage('Market_Leaders');
}

function auditTop10Investments() {
  return auditPage('Top_10_Investments');
}

function auditAllPages() {
  var pages = _auditStandardPages_();
  var ss = SpreadsheetApp.getActiveSpreadsheet();
  var existing = pages.filter(function (p) { return !!ss.getSheetByName(p); });
  var reports = existing.map(function (p) { return _runAudit_(p); });
  _writeAuditSheet_(reports, '_Data_Audit');
  return { ok: true, pagesAudited: existing.length, reports: reports };
}

function auditPage(pageName) {
  var report = _runAudit_(pageName);
  _writeAuditSheet_([report], '_Data_Audit');
  return report;
}

function auditPageWithHistory(pageName) {
  var report = _runAudit_(pageName);
  _writeAuditSheet_([report], '_Data_Audit');

  var tz;
  try {
    tz = Session.getScriptTimeZone();
  } catch (e) {
    tz = 'UTC';
  }

  var stamp = Utilities.formatDate(new Date(), tz, 'yyyyMMdd_HHmm');
  var archiveName = '_Data_Audit_' + stamp;
  _writeAuditSheet_([report], archiveName);

  return {
    ok: true,
    report: report,
    archiveSheet: archiveName
  };
}

/* =========================================================
 * v1.4.0 — DECISION-OWNED PAGE GUARD
 * Top_10_Investments is a decision cockpit rendered by
 * 16_Decision_Top10.gs; it has no canonical header row, so the
 * per-row audit produces garbage against it. Authority: 00_Config
 * v1.12.6 isDecisionOwnedPage_ (typeof-guarded; absent => legacy
 * v1.3.0 behavior, Top_10 audited under the retired 118 contract).
 * ========================================================= */

function _daIsDecisionOwnedPage_(pageName) {
  try {
    if (typeof isDecisionOwnedPage_ === 'function') {
      return isDecisionOwnedPage_(pageName) === true;
    }
  } catch (e) {
    // Config guard threw — treat as not decision-owned (legacy).
  }
  return false;
}

function _daSkipReport_(pageName) {
  var msg = pageName + ' is a decision cockpit (16_Decision_Top10.gs) — ' +
      'per-row data audit does not apply. Use tfbDecisionDiagnostics ' +
      '(18_Decision_Diagnostics.gs) to verify the decision chain.';
  return {
    ok: true,
    skipped: true,
    action: 'skipped_decision_owned',
    pageName: pageName,
    message: msg,
    rows: 0,
    rowFindings: [],
    top10InvalidRows: []
  };
}

/* =========================================================
 * Core audit
 * ========================================================= */

function _runAudit_(pageName) {
  pageName = String(pageName || '').trim();

  // v1.4.0: decision-owned pages are skipped BEFORE any sheet read.
  if (_daIsDecisionOwnedPage_(pageName)) {
    return _daSkipReport_(pageName);
  }

  var ss = SpreadsheetApp.getActiveSpreadsheet();
  var sheet = ss.getSheetByName(pageName);

  if (!sheet) {
    return { ok: false, pageName: pageName, error: 'Sheet not found' };
  }

  var lastRow = sheet.getLastRow();
  var lastCol = sheet.getLastColumn();

  if (lastRow < 1 || lastCol < 1) {
    return _emptyAuditReport_(pageName, 'Empty sheet');
  }

  var values = sheet.getRange(1, 1, lastRow, lastCol).getValues();
  var headers = values[0].map(function (h) { return String(h || '').trim(); });
  var dataRows = values.slice(1).filter(function (r) {
    return r.some(function (c) { return String(c || '').trim() !== ''; });
  });

  var idxMap = _buildIndexMap_(headers);
  var schemaAudit = _auditSchemaContract_(pageName, headers);
  var gateSettings = _auditGateSettings_();

  var symIdx = idxMap['Symbol'];
  var dupCounts = {};

  if (symIdx !== undefined) {
    dataRows.forEach(function (r) {
      var s = String(r[symIdx] || '').trim();
      if (!s) return;
      dupCounts[s] = (dupCounts[s] || 0) + 1;
    });
  }

  var duplicates = Object.keys(dupCounts).filter(function (s) {
    return dupCounts[s] > 1;
  }).map(function (s) {
    return { symbol: s, count: dupCounts[s] };
  });

  var structuralFallbackClusters = _detectStructuralFallbackClusters_(dataRows, idxMap);

  var rowFindings = [];
  var seenSymbols = {};
  var requiredViolationsTotal = 0;
  var layoutAViewsPopulated = 0;
  var scoringV574Populated = 0;
  var investGatePopulated = 0;
  var scoringErrorsCount = 0;
  var multiplierCorruptionCount = 0;
  var engineIdentityViolationCount = 0;

  var investmentControlCounts = _newInvestmentControlCounts_();
  var top10InvalidRows = [];

  dataRows.forEach(function (r, rowIdx) {
    var sheetRowNum = rowIdx + 2;
    var sym = symIdx !== undefined ? String(r[symIdx] || '').trim() : '';

    var dupOccurrence = null;
    if (sym) {
      seenSymbols[sym] = (seenSymbols[sym] || 0) + 1;
      if (dupCounts[sym] > 1) {
        dupOccurrence = seenSymbols[sym] + ' of ' + dupCounts[sym];
      }
    }

    var requiredViolations = _findRequiredViolations_(pageName, r, idxMap);
    if (requiredViolations.length) requiredViolationsTotal++;

    var missingCritical = _findMissingCritical_(r, idxMap);
    var fallbackSignature = _detectFallbackSignature_(r, idxMap);
    var suspicious = _detectSuspiciousValues_(r, idxMap);
    var structuralFallback = _matchesFallbackCluster_(r, idxMap, structuralFallbackClusters);

    var viewsPopulated = _countLayoutAViewsPopulated_(r, idxMap);
    if (viewsPopulated === 5) layoutAViewsPopulated++;

    var v574Populated = _countScoringV574Populated_(r, idxMap);
    if (v574Populated === _scoringV574Fields_().length) scoringV574Populated++;

    var gatePopulated = _countInvestabilityGatePopulated_(r, idxMap);
    if (gatePopulated === _investabilityGateFields_().length) investGatePopulated++;

    var multiplierCorruption = _detectMultiplierCorruption_(r, idxMap);
    if (multiplierCorruption) multiplierCorruptionCount++;

    var engineIdentityViolation = _detectEngineIdentityViolation_(r, idxMap);
    if (engineIdentityViolation) engineIdentityViolationCount++;

    var scoringErrors = _getScoringErrors_(r, idxMap);
    if (scoringErrors) scoringErrorsCount++;

    var investmentAudit = _auditInvestmentGateRow_(pageName, r, idxMap, gateSettings, sheetRowNum, sym);
    _accumulateInvestmentControlCounts_(investmentControlCounts, investmentAudit);

    if (investmentAudit.issues.length) {
      suspicious = suspicious.concat(investmentAudit.issues);
    }

    var top10Audit = null;
    if (pageName === 'Top_10_Investments') {
      top10Audit = _auditTop10Row_(r, idxMap, gateSettings, sheetRowNum, sym);
      if (top10Audit && top10Audit.invalid) {
        top10InvalidRows.push(top10Audit);
        suspicious = suspicious.concat(top10Audit.issues);
      }
    }

    var severity = 'OK';

    if (
      suspicious.length ||
      missingCritical.length >= 10 ||
      fallbackSignature ||
      structuralFallback ||
      investmentAudit.issues.length ||
      (top10Audit && top10Audit.invalid)
    ) {
      severity = 'WARN';
    }

    if (dupOccurrence || missingCritical.length >= 20) {
      severity = 'CRITICAL';
    }

    if (engineIdentityViolation) {
      severity = severity === 'CRITICAL' ? 'CRITICAL' : 'WARN';
    }

    if (requiredViolations.length) {
      severity = 'CRITICAL';
    }

    if (multiplierCorruption && multiplierCorruption.kind === 'percent_corruption') {
      severity = 'CRITICAL';
    }

    if (investmentAudit.critical) {
      severity = 'CRITICAL';
    }

    rowFindings.push({
      sheetRow: sheetRowNum,
      symbol: sym,
      severity: severity,
      duplicate: dupOccurrence,
      requiredViolations: requiredViolations,
      missingCriticalCount: missingCritical.length,
      missingCritical: missingCritical,
      fallbackSignature: fallbackSignature,
      structuralFallback: structuralFallback,
      layoutAViewsPopulated: viewsPopulated,
      suspicious: suspicious,
      scoringV574Populated: v574Populated,
      investGatePopulated: gatePopulated,
      multiplierCorruption: multiplierCorruption,
      engineIdentityViolation: engineIdentityViolation,
      scoringErrors: scoringErrors,
      investmentAudit: investmentAudit,
      top10Audit: top10Audit
    });
  });

  var colBlanks = {};
  headers.forEach(function (h) { colBlanks[h] = 0; });
  dataRows.forEach(function (r) {
    headers.forEach(function (h, i) {
      if (_isBlank_(r[i])) colBlanks[h] += 1;
    });
  });

  var refreshFreshness = _auditRefreshFreshness_(pageName, dataRows, idxMap);

  return {
    ok: true,
    pageName: pageName,
    rows: dataRows.length,
    headers: headers,
    schemaAudit: schemaAudit,
    gateSettings: gateSettings,
    duplicates: duplicates,
    rowFindings: rowFindings,
    colBlanks: colBlanks,
    layoutAViewsPopulated: layoutAViewsPopulated,
    requiredViolationsTotal: requiredViolationsTotal,
    structuralFallbackClusters: structuralFallbackClusters,
    scoringV574Populated: scoringV574Populated,
    investGatePopulated: investGatePopulated,
    scoringErrorsCount: scoringErrorsCount,
    multiplierCorruptionCount: multiplierCorruptionCount,
    engineIdentityViolationCount: engineIdentityViolationCount,
    investmentControlCounts: investmentControlCounts,
    top10InvalidRows: top10InvalidRows,
    refreshFreshness: refreshFreshness
  };
}

function _emptyAuditReport_(pageName, message) {
  return {
    ok: true,
    pageName: pageName,
    rows: 0,
    headers: [],
    schemaAudit: {
      ok: false,
      warnings: [message || 'No data'],
      expectedWidth: _expectedWidthForPage_(pageName),
      actualWidth: 0
    },
    duplicates: [],
    rowFindings: [],
    colBlanks: {},
    layoutAViewsPopulated: 0,
    requiredViolationsTotal: 0,
    structuralFallbackClusters: {},
    scoringV574Populated: 0,
    investGatePopulated: 0,
    scoringErrorsCount: 0,
    multiplierCorruptionCount: 0,
    engineIdentityViolationCount: 0,
    investmentControlCounts: _newInvestmentControlCounts_(),
    top10InvalidRows: [],
    refreshFreshness: { ok: true, warnings: [] }
  };
}

/* =========================================================
 * Page contract helpers
 * ========================================================= */

function _auditStandardPages_() {
  return [
    'Market_Leaders',
    'Global_Markets',
    'Commodities_FX',
    'Mutual_Funds',
    'My_Portfolio',
    'Top_10_Investments'
  ];
}

function _mainInstrumentPages_() {
  return [
    'Market_Leaders',
    'Global_Markets',
    'Commodities_FX',
    'Mutual_Funds',
    'My_Portfolio'
  ];
}

function _isMainInstrumentPage_(pageName) {
  return _mainInstrumentPages_().indexOf(pageName) >= 0;
}

function _isInvestmentAuditPage_(pageName) {
  return _auditStandardPages_().indexOf(pageName) >= 0;
}

function _expectedWidthForPage_(pageName) {
  if (pageName === 'My_Portfolio') return 122;  // v1.4.0: Option-A 122
  if (_isMainInstrumentPage_(pageName)) return 115;
  if (pageName === 'Top_10_Investments') return 118;  // legacy degrade only
  return 0;
}

function _expectedFinalHeaderForPage_(pageName) {
  // v1.4.0: My_Portfolio's 122 layout ends in engine decision columns, not
  // Warnings — returning '' skips the final-header assertion for this page.
  if (pageName === 'My_Portfolio') return '';
  if (_isMainInstrumentPage_(pageName)) return 'Warnings';
  if (pageName === 'Top_10_Investments') return 'Criteria Snapshot';  // legacy degrade only
  return '';
}

function _auditSchemaContract_(pageName, headers) {
  headers = headers || [];

  var expectedWidth = _expectedWidthForPage_(pageName);
  var actualWidth = headers.length;
  var expectedFinal = _expectedFinalHeaderForPage_(pageName);
  var actualFinal = actualWidth ? headers[actualWidth - 1] : '';
  var missingGateHeaders = [];
  var missingScoringV574Headers = [];
  var warnings = [];

  if (expectedWidth && actualWidth !== expectedWidth) {
    warnings.push('Width mismatch: expected ' + expectedWidth + ', actual ' + actualWidth);
  }

  if (expectedFinal && actualFinal !== expectedFinal) {
    warnings.push('Final header mismatch: expected ' + expectedFinal + ', actual ' + (actualFinal || '<blank>'));
  }

  if (_isInvestmentAuditPage_(pageName)) {
    missingGateHeaders = _missingHeaders_(headers, _investabilityGateFields_());
    if (missingGateHeaders.length) {
      warnings.push('Missing investability-gate headers: ' + missingGateHeaders.join(', '));
    }

    missingScoringV574Headers = _missingHeaders_(headers, _scoringV574Fields_());
    if (missingScoringV574Headers.length) {
      warnings.push('Missing scoring/provenance headers: ' + missingScoringV574Headers.join(', '));
    }
  }

  if (pageName === 'Top_10_Investments') {
    var missingTop10 = _missingHeaders_(headers, _top10RequiredHeaders_());
    if (missingTop10.length) {
      warnings.push('Missing Top10 headers: ' + missingTop10.join(', '));
    }
  }

  return {
    ok: warnings.length === 0,
    expectedWidth: expectedWidth,
    actualWidth: actualWidth,
    expectedFinalHeader: expectedFinal,
    actualFinalHeader: actualFinal,
    missingGateHeaders: missingGateHeaders,
    missingScoringV574Headers: missingScoringV574Headers,
    warnings: warnings
  };
}

function _missingHeaders_(headers, required) {
  var set = {};
  headers.forEach(function (h) { set[String(h || '').trim()] = true; });
  return (required || []).filter(function (h) { return !set[h]; });
}

function _top10RequiredHeaders_() {
  return [
    'Top 10 Rank',
    'Selection Reason',
    'Criteria Snapshot'
  ];
}

/* =========================================================
 * Field group definitions
 * ========================================================= */

function _requiredFields_(pageName) {
  if (!_isInvestmentAuditPage_(pageName)) return [];

  if (pageName === 'Commodities_FX') {
    return ['Symbol', 'Current Price'];
  }

  return ['Symbol', 'Name', 'Current Price'];
}

function _criticalFieldGroups_() {
  return {
    'Identity': [
      'Symbol',
      'Name',
      'Asset Class',
      'Exchange',
      'Currency',
      'Country',
      'Sector',
      'Industry'
    ],
    'Trading': [
      'Current Price',
      'Previous Close',
      'Open',
      'Day High',
      'Day Low',
      '52W High',
      '52W Low',
      'Volume',
      'Avg Volume 10D',
      'Avg Volume 30D',
      'Market Cap'
    ],
    'Fundamentals': [
      'P/E (TTM)',
      'P/E (Forward)',
      'EPS (TTM)',
      'Dividend Yield',
      'Revenue (TTM)',
      'Revenue Growth YoY',
      'Gross Margin',
      'Operating Margin',
      'Profit Margin',
      'Debt/Equity',
      'Free Cash Flow (TTM)',
      'P/B',
      'P/S',
      'EV/EBITDA',
      'PEG'
    ],
    'Risk': [
      'Risk Score',
      'Risk Bucket',
      'Sharpe (1Y)',
      'Volatility 30D',
      'Volatility 90D',
      'Max Drawdown 1Y',
      'VaR 95% (1D)'
    ],
    'Forecast': [
      'Forecast Price 1M',
      'Forecast Price 3M',
      'Forecast Price 12M',
      'Expected ROI 1M',
      'Expected ROI 3M',
      'Expected ROI 12M',
      'Forecast Confidence',
      'Intrinsic Value',
      'Valuation Score'
    ],
    'Scoring': [
      'Value Score',
      'Quality Score',
      'Momentum Score',
      'Growth Score',
      'Overall Score',
      'Opportunity Score',
      'Rank (Overall)',
      'Confidence Score',
      'Confidence Bucket'
    ],
    'Scoring v5.74+': _scoringV574Fields_(),
    'Investability Gate': _investabilityGateFields_(),
    'Recommendation': [
      'Recommendation',
      'Recommendation Detail',
      'Recommendation Reason',
      'Reco Priority',
      'Priority Band',
      'Recommendation Source',
      'Final Action',
      'Investability Status'
    ],
    'Provenance': [
      'Data Provider',
      'Provider Secondary',
      'Last Updated (UTC)',
      'Last Updated (Riyadh)',
      'Row Source',
      'Warnings'
    ]
  };
}

function _allCriticalFields_() {
  var groups = _criticalFieldGroups_();
  var all = [];
  Object.keys(groups).forEach(function (g) {
    all = all.concat(groups[g]);
  });
  return _uniqueArray_(all);
}

/**
 * The 5 "Layout A" view fields.
 *
 * v1.4.1 KNOWN-STALE (preserved verbatim, intentionally NOT changed): on the
 * current 115-column live pages, four of these — 'Fundamental View',
 * 'Technical View', 'Risk View', 'Value View' — are no longer present (only
 * 'Upside %' remains). They predate a schema/vocabulary change whose
 * authoritative replacement is not yet confirmed, so the list is left intact
 * rather than guessed (a guessed list would just become a fresh stale
 * contract). IMPACT HERE IS NIL: _countLayoutAViewsPopulated_ skips any field
 * it cannot resolve in idxMap (idxMap miss => not counted), so absent columns
 * produce no false finding, and the resulting `layoutAViewsPopulated` tally is
 * informational only — it is never written to the audit sheet by
 * _writeAuditSheet_ and never drives a severity. Update this list once the
 * current "view" vocabulary is supplied (the same dependency that gates the
 * 99_Diag.gs view-field fix).
 */
function _layoutAViewFields_() {
  return [
    'Fundamental View',
    'Technical View',
    'Risk View',
    'Value View',
    'Upside %'
  ];
}

function _scoringV574Fields_() {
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

function _investabilityGateFields_() {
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

function _countScoringV574Populated_(row, idxMap) {
  var fields = _scoringV574Fields_();
  var count = 0;

  fields.forEach(function (f) {
    var i = idxMap[f];
    if (i === undefined) return;

    if (f === 'Scoring Errors') {
      count++;
    } else if (!_isBlank_(row[i])) {
      count++;
    }
  });

  return count;
}

function _countInvestabilityGatePopulated_(row, idxMap) {
  var fields = _investabilityGateFields_();
  var count = 0;

  fields.forEach(function (f) {
    var i = idxMap[f];
    if (i === undefined) return;

    if (f === 'Block Reason' || f === 'Conflict Type') {
      count++;
    } else if (!_isBlank_(row[i])) {
      count++;
    }
  });

  return count;
}

function _getScoringErrors_(row, idxMap) {
  var i = idxMap['Scoring Errors'];
  if (i === undefined) return null;
  var v = row[i];
  if (_isBlank_(v)) return null;
  return String(v).trim();
}

/* =========================================================
 * Investment-gate audit
 * ========================================================= */

function _auditGateSettings_() {
  var dqDefault = 80;
  var relDefault = 70;
  var strictDefault = true;

  try {
    var props = PropertiesService.getScriptProperties();
    return {
      strictEnabled: _toBoolean_(props.getProperty('TFB_STRICT_INVEST_GATE'), strictDefault),
      dqMin: _toNumberWithFallback_(props.getProperty('TFB_STRICT_INVEST_DQ_MIN'), dqDefault),
      reliabilityMin: _toNumberWithFallback_(props.getProperty('TFB_STRICT_INVEST_RELIABILITY_MIN'), relDefault)
    };
  } catch (e) {
    return {
      strictEnabled: strictDefault,
      dqMin: dqDefault,
      reliabilityMin: relDefault
    };
  }
}

function _newInvestmentControlCounts_() {
  return {
    investRows: 0,
    blankPriceInvest: 0,
    negativeRoi3mInvest: 0,
    negativeRoi12mInvest: 0,
    highRiskInvest: 0,
    lowDataQualityInvest: 0,
    lowForecastReliabilityInvest: 0,
    providerConflictInvest: 0,
    blockReasonInvest: 0,
    notInvestableInvest: 0,
    reduceSellAvoidInvest: 0,
    top10InvalidRows: 0
  };
}

function _auditInvestmentGateRow_(pageName, row, idxMap, settings, sheetRowNum, symbol) {
  var result = {
    isInvest: false,
    critical: false,
    issues: [],
    flags: {}
  };

  if (!_isInvestmentAuditPage_(pageName)) return result;

  var finalAction = _getCellUpper_(row, idxMap, 'Final Action');
  if (finalAction !== 'INVEST') return result;

  result.isInvest = true;

  var tag = (symbol || '<blank>') + '@R' + sheetRowNum;
  var price = _getCell_(row, idxMap, 'Current Price');
  var roi3m = _getNumberCell_(row, idxMap, 'Expected ROI 3M');
  var roi12m = _getNumberCell_(row, idxMap, 'Expected ROI 12M');
  var risk = _getCellUpper_(row, idxMap, 'Risk Bucket');
  var dq = _getNumberCell_(row, idxMap, 'Data Quality Score');
  var rel = _getNumberCell_(row, idxMap, 'Forecast Reliability Score');
  var conflict = _getBooleanCell_(row, idxMap, 'Provider/Engine Conflict');
  var blockReason = _getCellString_(row, idxMap, 'Block Reason');
  var investability = _getCellUpper_(row, idxMap, 'Investability Status');
  var recommendation = _getCellUpper_(row, idxMap, 'Recommendation');

  if (_isBlank_(price)) {
    result.flags.blankPriceInvest = true;
    result.critical = true;
    result.issues.push('INVEST with blank Current Price: ' + tag);
  }

  if (roi3m !== null && roi3m <= 0) {
    result.flags.negativeRoi3mInvest = true;
    result.critical = true;
    result.issues.push('INVEST with Expected ROI 3M <= 0: ' + tag + ' = ' + roi3m);
  }

  if (roi12m !== null && roi12m <= 0) {
    result.flags.negativeRoi12mInvest = true;
    result.critical = true;
    result.issues.push('INVEST with Expected ROI 12M <= 0: ' + tag + ' = ' + roi12m);
  }

  if (risk === 'HIGH') {
    result.flags.highRiskInvest = true;
    result.critical = true;
    result.issues.push('INVEST with HIGH Risk Bucket: ' + tag);
  }

  if (dq !== null && dq < settings.dqMin) {
    result.flags.lowDataQualityInvest = true;
    result.critical = true;
    result.issues.push('INVEST with Data Quality Score < ' + settings.dqMin + ': ' + tag + ' = ' + dq);
  }

  if (rel !== null && rel < settings.reliabilityMin) {
    result.flags.lowForecastReliabilityInvest = true;
    result.critical = true;
    result.issues.push('INVEST with Forecast Reliability Score < ' + settings.reliabilityMin + ': ' + tag + ' = ' + rel);
  }

  if (conflict === true) {
    result.flags.providerConflictInvest = true;
    result.critical = true;
    result.issues.push('INVEST with Provider/Engine Conflict = TRUE: ' + tag);
  }

  if (blockReason) {
    result.flags.blockReasonInvest = true;
    result.critical = true;
    result.issues.push('INVEST with nonblank Block Reason: ' + tag + ' = ' + blockReason);
  }

  if (investability && investability !== 'INVESTABLE') {
    result.flags.notInvestableInvest = true;
    result.critical = true;
    result.issues.push('INVEST with Investability Status <> INVESTABLE: ' + tag + ' = ' + investability);
  }

  if (['REDUCE', 'SELL', 'AVOID'].indexOf(recommendation) >= 0) {
    result.flags.reduceSellAvoidInvest = true;
    result.critical = true;
    result.issues.push('REDUCE/SELL/AVOID with Final Action INVEST: ' + tag + ' = ' + recommendation);
  }

  return result;
}

function _auditTop10Row_(row, idxMap, settings, sheetRowNum, symbol) {
  var rank = _getCellString_(row, idxMap, 'Top 10 Rank');
  var rowHasContent = !!rank || !!symbol;

  if (!rowHasContent) {
    return { invalid: false, issues: [] };
  }

  var issues = [];
  var tag = (symbol || '<blank>') + '@R' + sheetRowNum;

  var price = _getCell_(row, idxMap, 'Current Price');
  var finalAction = _getCellUpper_(row, idxMap, 'Final Action');
  var investability = _getCellUpper_(row, idxMap, 'Investability Status');
  var dq = _getNumberCell_(row, idxMap, 'Data Quality Score');
  var rel = _getNumberCell_(row, idxMap, 'Forecast Reliability Score');
  var conflict = _getBooleanCell_(row, idxMap, 'Provider/Engine Conflict');
  var risk = _getCellUpper_(row, idxMap, 'Risk Bucket');
  var roi3m = _getNumberCell_(row, idxMap, 'Expected ROI 3M');
  var roi12m = _getNumberCell_(row, idxMap, 'Expected ROI 12M');
  var blockReason = _getCellString_(row, idxMap, 'Block Reason');

  if (finalAction !== 'INVEST') issues.push('Top10 non-strict: Final Action <> INVEST: ' + tag + ' = ' + finalAction);
  if (investability !== 'INVESTABLE') issues.push('Top10 non-strict: Investability Status <> INVESTABLE: ' + tag + ' = ' + investability);
  if (_isBlank_(price)) issues.push('Top10 non-strict: blank Current Price: ' + tag);
  if (dq !== null && dq < settings.dqMin) issues.push('Top10 non-strict: Data Quality Score < ' + settings.dqMin + ': ' + tag + ' = ' + dq);
  if (rel !== null && rel < settings.reliabilityMin) issues.push('Top10 non-strict: Forecast Reliability Score < ' + settings.reliabilityMin + ': ' + tag + ' = ' + rel);
  if (conflict === true) issues.push('Top10 non-strict: Provider/Engine Conflict TRUE: ' + tag);
  if (risk === 'HIGH') issues.push('Top10 non-strict: HIGH Risk Bucket: ' + tag);
  if (roi3m !== null && roi3m <= 0) issues.push('Top10 non-strict: Expected ROI 3M <= 0: ' + tag + ' = ' + roi3m);
  if (roi12m !== null && roi12m <= 0) issues.push('Top10 non-strict: Expected ROI 12M <= 0: ' + tag + ' = ' + roi12m);
  if (blockReason) issues.push('Top10 non-strict: Block Reason not blank: ' + tag + ' = ' + blockReason);

  return {
    invalid: issues.length > 0,
    issues: issues,
    row: sheetRowNum,
    symbol: symbol,
    rank: rank
  };
}

function _accumulateInvestmentControlCounts_(counts, audit) {
  if (!audit || !audit.isInvest) return;

  counts.investRows++;

  Object.keys(audit.flags || {}).forEach(function (flag) {
    if (audit.flags[flag] && counts[flag] !== undefined) {
      counts[flag]++;
    }
  });
}

/* =========================================================
 * Detection helpers
 * ========================================================= */

function _findRequiredViolations_(pageName, row, idxMap) {
  var required = _requiredFields_(pageName);
  var missing = [];

  required.forEach(function (f) {
    var i = idxMap[f];
    if (i === undefined) {
      missing.push(f + ' column missing');
      return;
    }
    if (_isBlank_(row[i])) missing.push(f);
  });

  return missing;
}

function _findMissingCritical_(row, idxMap) {
  var critical = _allCriticalFields_();
  var missing = [];

  critical.forEach(function (f) {
    var i = idxMap[f];
    if (i === undefined) return;
    if (_isBlank_(row[i])) missing.push(f);
  });

  return missing;
}

function _countLayoutAViewsPopulated_(row, idxMap) {
  var fields = _layoutAViewFields_();
  var count = 0;

  fields.forEach(function (f) {
    var i = idxMap[f];
    if (i === undefined) return;
    if (!_isBlank_(row[i])) count++;
  });

  return count;
}

function _detectFallbackSignature_(row, idxMap) {
  var checks = [
    { col: 'Value Score',       expect: 55,    tol: 0.5 },
    { col: 'Quality Score',     expect: 43.23, tol: 0.5 },
    { col: 'Momentum Score',    expect: 50,    tol: 0.5 },
    { col: 'Growth Score',      expect: 50,    tol: 0.5 },
    { col: 'Overall Score',     expect: 27.29, tol: 0.5 },
    { col: 'Opportunity Score', expect: 25.11, tol: 0.5 }
  ];

  var hits = 0;
  var checked = 0;

  checks.forEach(function (c) {
    var i = idxMap[c.col];
    if (i === undefined) return;
    var v = _toNumber_(row[i]);
    if (v === null) return;
    checked++;
    if (Math.abs(v - c.expect) <= c.tol) hits++;
  });

  var ci = idxMap['Confidence Bucket'];
  var bucketMatches = false;
  if (ci !== undefined) {
    bucketMatches = String(row[ci] || '').trim().toLowerCase() === 'low';
  }

  return hits >= 4 || (hits >= 3 && bucketMatches);
}

function _detectStructuralFallbackClusters_(dataRows, idxMap) {
  var clusters = {};
  var scoringCols = [
    'Value Score',
    'Quality Score',
    'Momentum Score',
    'Growth Score',
    'Overall Score',
    'Opportunity Score'
  ];
  var clusterThreshold = 30;

  scoringCols.forEach(function (col) {
    var i = idxMap[col];
    if (i === undefined) return;

    var valueCounts = {};
    dataRows.forEach(function (r) {
      var v = _toNumber_(r[i]);
      if (v === null) return;
      var key = (Math.round(v * 100) / 100).toFixed(2);
      valueCounts[key] = (valueCounts[key] || 0) + 1;
    });

    var topKey = null;
    var topCount = 0;

    Object.keys(valueCounts).forEach(function (k) {
      if (valueCounts[k] > topCount) {
        topKey = k;
        topCount = valueCounts[k];
      }
    });

    if (topKey !== null && topCount >= clusterThreshold) {
      clusters[col] = {
        value: Number(topKey),
        count: topCount
      };
    }
  });

  return clusters;
}

function _matchesFallbackCluster_(row, idxMap, clusters) {
  if (!clusters || Object.keys(clusters).length === 0) return false;

  var matches = 0;

  Object.keys(clusters).forEach(function (col) {
    var i = idxMap[col];
    if (i === undefined) return;
    var v = _toNumber_(row[i]);
    if (v === null) return;
    if (Math.abs(v - clusters[col].value) <= 0.5) matches++;
  });

  return matches >= 3;
}

function _detectMultiplierCorruption_(row, idxMap) {
  var i = idxMap['Overall Penalty Factor'];
  if (i === undefined) return null;

  var v = _toNumber_(row[i]);
  if (v === null) return null;

  if (v > 1.5) {
    return { value: v, kind: 'percent_corruption' };
  }

  if (v < 0) {
    return { value: v, kind: 'negative' };
  }

  return null;
}

function _detectEngineIdentityViolation_(row, idxMap) {
  var overallIdx = idxMap['Overall Score'];
  var rawIdx = idxMap['Overall Score (Raw)'];
  var factorIdx = idxMap['Overall Penalty Factor'];

  if (overallIdx === undefined || rawIdx === undefined || factorIdx === undefined) {
    return null;
  }

  var overall = _toNumber_(row[overallIdx]);
  var raw = _toNumber_(row[rawIdx]);
  var factor = _toNumber_(row[factorIdx]);

  if (overall === null || raw === null || factor === null) return null;
  if (factor > 1.5 || factor < 0) return null;

  var expected = raw * factor;
  var drift = Math.abs(overall - expected);

  if (drift > 0.5) {
    return {
      overall: overall,
      raw: raw,
      factor: factor,
      expected: Math.round(expected * 100) / 100,
      drift: Math.round(drift * 100) / 100
    };
  }

  return null;
}

function _detectSuspiciousValues_(row, idxMap) {
  var issues = [];

  function getNum(col) {
    var i = idxMap[col];
    if (i === undefined) return null;
    return _toNumber_(row[i]);
  }

  var v30 = getNum('Volatility 30D');
  if (v30 !== null && Math.abs(v30) > 200) {
    issues.push('Volatility 30D = ' + v30 + ' (>200, likely corrupted)');
  }

  var v90 = getNum('Volatility 90D');
  if (v90 !== null && Math.abs(v90) > 200) {
    issues.push('Volatility 90D = ' + v90 + ' (>200, likely corrupted)');
  }

  var mdd = getNum('Max Drawdown 1Y');
  if (mdd !== null && (mdd > 5 || mdd < -200)) {
    issues.push('Max Drawdown 1Y = ' + mdd + ' (out of range)');
  }

  var var95 = getNum('VaR 95% (1D)');
  if (var95 !== null && Math.abs(var95) > 100) {
    issues.push('VaR 95% (1D) = ' + var95 + ' (>100, likely corrupted)');
  }

  var price = getNum('Current Price');
  var hi52 = getNum('52W High');
  var lo52 = getNum('52W Low');

  if (price !== null && hi52 !== null && lo52 !== null) {
    if (lo52 > hi52) {
      issues.push('52W Low > 52W High (' + lo52 + ' > ' + hi52 + ')');
    }
    if (price > hi52 * 1.2 || price < lo52 * 0.8) {
      issues.push('Current Price ' + price + ' outside 52W range [' + lo52 + ', ' + hi52 + ']');
    }
  }

  var dayHi = getNum('Day High');
  var dayLo = getNum('Day Low');

  if (price !== null && dayHi !== null && dayLo !== null) {
    if (dayLo > dayHi) issues.push('Day Low > Day High');
    if (price > dayHi * 1.05 || price < dayLo * 0.95) {
      issues.push('Current Price outside Day range');
    }
  }

  var rs = getNum('Risk Score');
  if (rs !== null && (rs < 0 || rs > 100)) {
    issues.push('Risk Score = ' + rs + ' (must be 0-100)');
  }

  [
    'Value Score',
    'Quality Score',
    'Momentum Score',
    'Growth Score',
    'Overall Score',
    'Opportunity Score',
    'Confidence Score',
    'Valuation Score',
    'Data Quality Score',
    'Forecast Reliability Score'
  ].forEach(function (col) {
    var s = getNum(col);
    if (s !== null && (s < 0 || s > 100)) {
      issues.push(col + ' = ' + s + ' (must be 0-100)');
    }
  });

  return issues;
}

function _auditRefreshFreshness_(pageName, dataRows, idxMap) {
  var result = {
    ok: true,
    warnings: [],
    distinctRiyadhDates: [],
    missingRiyadhTimestampRows: 0
  };

  var i = idxMap['Last Updated (Riyadh)'];
  if (i === undefined) return result;

  var dateCounts = {};
  var missing = 0;

  dataRows.forEach(function (r) {
    var ts = String(r[i] || '').trim();
    if (!ts) {
      missing++;
      return;
    }
    var day = ts.length >= 10 ? ts.substring(0, 10) : ts;
    dateCounts[day] = (dateCounts[day] || 0) + 1;
  });

  result.distinctRiyadhDates = Object.keys(dateCounts).sort();
  result.dateCounts = dateCounts;
  result.missingRiyadhTimestampRows = missing;

  if (missing > 0) {
    result.ok = false;
    result.warnings.push('Rows missing Last Updated (Riyadh): ' + missing);
  }

  if (pageName === 'Global_Markets' && result.distinctRiyadhDates.length > 1) {
    result.ok = false;
    result.warnings.push('Global_Markets has mixed refresh dates: ' + JSON.stringify(dateCounts));
  }

  return result;
}

/* =========================================================
 * Audit-sheet writer
 * ========================================================= */

function _writeAuditSheet_(reports, targetSheetName) {
  targetSheetName = targetSheetName || '_Data_Audit';

  var ss = SpreadsheetApp.getActiveSpreadsheet();
  var sheet = ss.getSheetByName(targetSheetName);
  if (!sheet) sheet = ss.insertSheet(targetSheetName);
  sheet.clear();

  var rowsOut = [];
  var COLS = 10;

  function pad(arr) {
    while (arr.length < COLS) arr.push('');
    return arr;
  }

  rowsOut.push(pad(['DATA AUDIT REPORT']));
  rowsOut.push(pad(['Generated:', new Date().toISOString()]));
  rowsOut.push(pad(['Pages audited:', reports.length]));
  rowsOut.push(pad(['Audit version:', '1.4.1']));
  rowsOut.push(pad(['Contract:', 'Main pages = 115 columns; My_Portfolio = 122; Top_10_Investments = decision cockpit (skipped); main final column = Warnings']));
  rowsOut.push(pad(['']));

  reports.forEach(function (rep) {
    // v1.4.0: decision-owned skip — one informational line, no audit zones.
    if (rep.skipped === true && rep.action === 'skipped_decision_owned') {
      rowsOut.push(pad(['PAGE: ' + rep.pageName, 'SKIPPED', rep.message || 'decision cockpit']));
      rowsOut.push(pad(['']));
      return;
    }
    if (!rep.ok) {
      rowsOut.push(pad(['PAGE: ' + rep.pageName, 'ERROR', rep.error || '']));
      rowsOut.push(pad(['']));
      return;
    }

    var schema = rep.schemaAudit || { ok: true, warnings: [] };
    var critCount = rep.rowFindings.filter(function (f) { return f.severity === 'CRITICAL'; }).length;
    var warnCount = rep.rowFindings.filter(function (f) { return f.severity === 'WARN'; }).length;
    var fallbackCount = rep.rowFindings.filter(function (f) { return f.fallbackSignature; }).length;
    var structFallbackCount = rep.rowFindings.filter(function (f) { return f.structuralFallback; }).length;
    var controls = rep.investmentControlCounts || _newInvestmentControlCounts_();

    rowsOut.push(pad(['========== PAGE: ' + rep.pageName + ' ==========']));
    rowsOut.push(pad(['Rows analyzed:', rep.rows, 'Headers:', rep.headers.length]));
    rowsOut.push(pad(['Schema contract:', schema.ok ? 'PASS' : 'WARN', 'Expected width:', schema.expectedWidth || '', 'Actual width:', schema.actualWidth || '', 'Final header:', schema.actualFinalHeader || '']));

    if (schema.warnings && schema.warnings.length) {
      rowsOut.push(pad(['Schema warnings:', schema.warnings.join(' | ')]));
    }

    rowsOut.push(pad(['Critical:', critCount, 'Warn:', warnCount, 'Fallback (magic):', fallbackCount, 'Fallback (cluster):', structFallbackCount]));

    if (rep.refreshFreshness && rep.refreshFreshness.warnings && rep.refreshFreshness.warnings.length) {
      rowsOut.push(pad(['Refresh freshness:', 'WARN', rep.refreshFreshness.warnings.join(' | ')]));
    } else {
      rowsOut.push(pad(['Refresh freshness:', 'OK']));
    }

    rowsOut.push(pad(['Required fields:', rep.requiredViolationsTotal > 0 ? 'WARN' : 'OK', rep.requiredViolationsTotal + ' rows with missing required fields']));
    rowsOut.push(pad(['Scoring v5.74+ populated (7/7):', rep.scoringV574Populated + '/' + rep.rows, rep.rows > 0 ? ((rep.scoringV574Populated / rep.rows) * 100).toFixed(0) + '%' : 'n/a']));
    rowsOut.push(pad(['Investability Gate populated (9/9):', rep.investGatePopulated + '/' + rep.rows, rep.rows > 0 ? ((rep.investGatePopulated / rep.rows) * 100).toFixed(0) + '%' : 'n/a']));

    if (controls.investRows > 0) {
      rowsOut.push(pad(['INVEST rows:', controls.investRows, 'Investment gate thresholds:', 'DQ >= ' + rep.gateSettings.dqMin + ', Reliability >= ' + rep.gateSettings.reliabilityMin]));
      rowsOut.push(pad(['INVEST violations:',
        'blank price=' + controls.blankPriceInvest,
        'ROI3M<=0=' + controls.negativeRoi3mInvest,
        'ROI12M<=0=' + controls.negativeRoi12mInvest,
        'HIGH risk=' + controls.highRiskInvest,
        'conflict=' + controls.providerConflictInvest,
        'block reason=' + controls.blockReasonInvest,
        'low DQ=' + controls.lowDataQualityInvest,
        'low reliability=' + controls.lowForecastReliabilityInvest,
        'not investable=' + controls.notInvestableInvest
      ]));
    } else {
      rowsOut.push(pad(['INVEST rows:', 0, 'No Final Action = INVEST rows found.']));
    }

    if (rep.pageName === 'Top_10_Investments') {
      rowsOut.push(pad(['Top10 strict shortlist:', rep.top10InvalidRows.length === 0 ? 'PASS' : 'WARN', 'Invalid rows:', rep.top10InvalidRows.length]));
    }

    if (rep.multiplierCorruptionCount > 0) {
      rowsOut.push(pad(['** PENALTY-FACTOR PERCENT-CORRUPTION **', rep.multiplierCorruptionCount + ' rows', '(overall_penalty_factor > 1.5; must be 0.0-1.0)']));
    } else {
      rowsOut.push(pad(['Overall Penalty Factor:', 'OK', '(all values within expected fractional range)']));
    }

    if (rep.engineIdentityViolationCount > 0) {
      rowsOut.push(pad(['Engine identity violations:', rep.engineIdentityViolationCount + ' rows', '(overall != raw * factor; drift > 0.5 pts)']));
    }

    if (rep.scoringErrorsCount > 0) {
      rowsOut.push(pad(['Scoring errors reported:', rep.scoringErrorsCount + ' rows', '(info: engine flagged scoring issues)']));
    }

    rowsOut.push(pad(['']));

    if (rep.structuralFallbackClusters && Object.keys(rep.structuralFallbackClusters).length > 0) {
      rowsOut.push(pad(['STRUCTURAL FALLBACK CLUSTERS DETECTED']));
      rowsOut.push(pad(['Column', 'Identical Value', 'Cluster Size']));
      Object.keys(rep.structuralFallbackClusters).forEach(function (col) {
        var c = rep.structuralFallbackClusters[col];
        rowsOut.push(pad([col, c.value, c.count]));
      });
      rowsOut.push(pad(['']));
    }

    if (rep.duplicates && rep.duplicates.length) {
      rowsOut.push(pad(['DUPLICATE SYMBOLS']));
      rowsOut.push(pad(['Symbol', 'Count']));
      rep.duplicates.forEach(function (d) {
        rowsOut.push(pad([d.symbol, d.count]));
      });
      rowsOut.push(pad(['']));
    }

    rowsOut.push(pad(['PER-ROW FINDINGS']));
    rowsOut.push(['Sheet Row', 'Symbol', 'Severity', 'Duplicate?', 'Missing#', 'Gate 9/9?', 'Final Action', 'Investability', 'Suspicious Values', 'Missing Summary']);

    var sortedFindings = rep.rowFindings.slice().sort(function (a, b) {
      var sevOrder = { 'CRITICAL': 0, 'WARN': 1, 'OK': 2 };
      var sa = sevOrder[a.severity], sb = sevOrder[b.severity];
      if (sa !== sb) return sa - sb;
      return b.missingCriticalCount - a.missingCriticalCount;
    });

    sortedFindings.forEach(function (f) {
      if (f.severity === 'OK') return;

      var suspiciousStr = _buildSuspiciousString_(f);
      var missingStr = f.missingCritical && f.missingCritical.length ? _summarizeMissing_(f.missingCritical) : '';
      var finalAction = f.investmentAudit && f.investmentAudit.isInvest ? 'INVEST' : '';
      var investability = '';

      rowsOut.push([
        f.sheetRow,
        f.symbol,
        f.severity,
        f.duplicate || '',
        f.missingCriticalCount,
        f.investGatePopulated === _investabilityGateFields_().length ? 'Yes' : f.investGatePopulated + '/9',
        finalAction,
        investability,
        suspiciousStr,
        missingStr
      ]);
    });

    rowsOut.push(pad(['']));

    var okRows = rep.rowFindings.filter(function (f) { return f.severity === 'OK'; });
    rowsOut.push(pad(['Clean rows (no findings):', okRows.length]));
    if (okRows.length) {
      rowsOut.push(pad(['Symbols:', okRows.map(function (f) { return f.symbol; }).join(', ')]));
    }
    rowsOut.push(pad(['']));

    rowsOut.push(pad(['PER-COLUMN BLANK COUNTS']));
    rowsOut.push(pad(['Column', 'Blank', '%', 'Status']));

    var colItems = Object.keys(rep.colBlanks)
      .map(function (col) { return { col: col, blanks: rep.colBlanks[col] }; })
      .filter(function (item) { return item.blanks > 0; })
      .sort(function (a, b) { return b.blanks - a.blanks; });

    var critFields = _allCriticalFields_();
    var requiredFields = _requiredFields_(rep.pageName);
    var gateFields = _investabilityGateFields_();

    colItems.forEach(function (item) {
      var pct = rep.rows > 0 ? (item.blanks / rep.rows) * 100 : 0;
      var status;

      if (requiredFields.indexOf(item.col) > -1) {
        status = '** REQUIRED-MISSING **';
      } else if (gateFields.indexOf(item.col) > -1) {
        status = pct >= 50 ? '** GATE-FIELD GAP **' : pct >= 25 ? 'gate gap' : 'minor gate gap';
      } else if (critFields.indexOf(item.col) > -1) {
        status = pct >= 50 ? '** BUG-LIKELY **' : pct >= 25 ? 'data gap' : 'minor gap';
      } else {
        status = 'diagnostic/optional';
      }

      rowsOut.push(pad([item.col, item.blanks, pct.toFixed(0) + '%', status]));
    });

    rowsOut.push(pad(['']));
    rowsOut.push(pad(['']));
  });

  if (rowsOut.length) {
    sheet.getRange(1, 1, rowsOut.length, COLS).setValues(rowsOut);
  }

  _formatAuditSheet_(sheet, rowsOut, COLS);

  if (targetSheetName === '_Data_Audit') {
    try {
      SpreadsheetApp.getActiveSpreadsheet().setActiveSheet(sheet);
    } catch (e) {}
  }

  return sheet;
}

function _buildSuspiciousString_(f) {
  var suspiciousStr = (f.suspicious || []).join('; ');

  if (f.fallbackSignature) {
    suspiciousStr = (suspiciousStr ? suspiciousStr + '; ' : '') + 'FALLBACK (magic numbers)';
  }

  if (f.structuralFallback) {
    suspiciousStr = (suspiciousStr ? suspiciousStr + '; ' : '') + 'FALLBACK (cluster match)';
  }

  if (f.multiplierCorruption) {
    var mc = f.multiplierCorruption;
    if (mc.kind === 'percent_corruption') {
      suspiciousStr = '** PENALTY-FACTOR PERCENT-CORRUPTION: ' + mc.value + ' (must be 0.0-1.0) **' + (suspiciousStr ? '; ' + suspiciousStr : '');
    } else if (mc.kind === 'negative') {
      suspiciousStr = '** PENALTY-FACTOR NEGATIVE: ' + mc.value + ' (must be 0.0-1.0) **' + (suspiciousStr ? '; ' + suspiciousStr : '');
    }
  }

  if (f.engineIdentityViolation) {
    var iv = f.engineIdentityViolation;
    suspiciousStr = (suspiciousStr ? suspiciousStr + '; ' : '') +
      'ENGINE IDENTITY: overall=' + iv.overall + ', expected=' + iv.expected +
      ' (' + iv.raw + ' * ' + iv.factor + '), drift=' + iv.drift;
  }

  if (f.scoringErrors) {
    var scoringErrStr = f.scoringErrors;
    if (scoringErrStr.length > 80) scoringErrStr = scoringErrStr.substring(0, 77) + '...';
    suspiciousStr = (suspiciousStr ? suspiciousStr + '; ' : '') + 'SCORING_ERRORS: ' + scoringErrStr;
  }

  if (f.requiredViolations && f.requiredViolations.length) {
    suspiciousStr = '** REQUIRED MISSING: ' + f.requiredViolations.join(', ') + ' **' + (suspiciousStr ? '; ' + suspiciousStr : '');
  }

  return suspiciousStr;
}

function _formatAuditSheet_(sheet, rowsOut, COLS) {
  try {
    sheet.setFrozenRows(1);
    sheet.getRange(1, 1).setFontWeight('bold').setFontSize(14);

    var allValues = sheet.getRange(1, 1, rowsOut.length, COLS).getValues();
    for (var i = 0; i < allValues.length; i++) {
      var first = String(allValues[i][0] || '');
      var third = String(allValues[i][2] || '');

      if (first.indexOf('===') === 0) {
        sheet.getRange(i + 1, 1, 1, COLS).setBackground('#1F4E78').setFontColor('#FFFFFF').setFontWeight('bold');
      } else if (
        first === 'PER-ROW FINDINGS' ||
        first === 'PER-COLUMN BLANK COUNTS' ||
        first === 'DUPLICATE SYMBOLS' ||
        first === 'STRUCTURAL FALLBACK CLUSTERS DETECTED' ||
        first === 'DATA AUDIT REPORT'
      ) {
        sheet.getRange(i + 1, 1, 1, COLS).setBackground('#D9EAF7').setFontWeight('bold');
      } else if (third === 'CRITICAL') {
        sheet.getRange(i + 1, 1, 1, COLS).setBackground('#FCE8E6');
      } else if (third === 'WARN') {
        sheet.getRange(i + 1, 1, 1, COLS).setBackground('#FEF7E0');
      } else if (first.indexOf('**') > -1) {
        sheet.getRange(i + 1, 1, 1, COLS).setBackground('#FCE8E6').setFontWeight('bold');
      }
    }

    sheet.setColumnWidth(1, 90);
    sheet.setColumnWidth(2, 140);
    sheet.setColumnWidth(3, 90);
    sheet.setColumnWidth(4, 100);
    sheet.setColumnWidth(5, 80);
    sheet.setColumnWidth(6, 90);
    sheet.setColumnWidth(7, 110);
    sheet.setColumnWidth(8, 130);
    sheet.setColumnWidth(9, 520);
    sheet.setColumnWidth(10, 380);
  } catch (e) {
    // Formatting errors are non-fatal.
  }
}

/* =========================================================
 * Utility helpers
 * ========================================================= */

function _summarizeMissing_(missingFields) {
  var groups = _criticalFieldGroups_();
  var groupHits = {};

  Object.keys(groups).forEach(function (g) {
    groupHits[g] = missingFields.filter(function (f) {
      return groups[g].indexOf(f) > -1;
    }).length;
  });

  var parts = [];
  Object.keys(groupHits).forEach(function (g) {
    if (groupHits[g] > 0) parts.push(g + ': ' + groupHits[g]);
  });

  return 'Missing — ' + parts.join(', ');
}

function _buildIndexMap_(headers) {
  var idxMap = {};

  headers.forEach(function (h, i) {
    var raw = String(h || '').trim();
    if (!raw) return;
    idxMap[raw] = i;
  });

  return idxMap;
}

function _isBlank_(v) {
  if (v === null || v === undefined) return true;
  var s = String(v).trim();
  if (s === '') return true;
  var lower = s.toLowerCase();
  return lower === '-' ||
         lower === '--' ||
         lower === 'n/a' ||
         lower === 'na' ||
         lower === '#n/a' ||
         lower === 'null' ||
         lower === 'nan' ||
         lower === 'none' ||
         lower === 'undefined' ||
         lower === '?';
}

function _toNumber_(v) {
  if (v === null || v === undefined) return null;
  if (typeof v === 'number' && !isNaN(v) && isFinite(v)) return v;
  var s = String(v).trim();
  if (!s || _isBlank_(v)) return null;

  var isPercent = s.indexOf('%') >= 0;
  s = s.replace(/[▲▼,\s%]/g, '');
  if (!s) return null;

  var n = Number(s);
  if (isNaN(n) || !isFinite(n)) return null;

  if (isPercent) return n / 100;
  return n;
}

function _toNumberWithFallback_(v, fallback) {
  var n = _toNumber_(v);
  return n === null ? fallback : n;
}

function _toBoolean_(value, fallback) {
  if (value === null || value === undefined || value === '') return !!fallback;
  if (typeof value === 'boolean') return value;

  var s = String(value).trim().toLowerCase();
  if (['1', 'true', 'yes', 'y', 'on', 't', 'enabled', 'enable'].indexOf(s) >= 0) return true;
  if (['0', 'false', 'no', 'n', 'off', 'f', 'disabled', 'disable'].indexOf(s) >= 0) return false;

  return !!fallback;
}

function _getCell_(row, idxMap, header) {
  var i = idxMap[header];
  if (i === undefined) return '';
  return row[i];
}

function _getCellString_(row, idxMap, header) {
  var v = _getCell_(row, idxMap, header);
  if (v === null || v === undefined) return '';
  return String(v).trim();
}

function _getCellUpper_(row, idxMap, header) {
  return _getCellString_(row, idxMap, header).toUpperCase();
}

function _getNumberCell_(row, idxMap, header) {
  var i = idxMap[header];
  if (i === undefined) return null;
  return _toNumber_(row[i]);
}

function _getBooleanCell_(row, idxMap, header) {
  var i = idxMap[header];
  if (i === undefined) return false;
  return _toBoolean_(row[i], false);
}

function _uniqueArray_(arr) {
  var out = [];
  var seen = {};

  (arr || []).forEach(function (x) {
    var s = String(x || '').trim();
    if (!s || seen[s]) return;
    seen[s] = true;
    out.push(s);
  });

  return out;
}