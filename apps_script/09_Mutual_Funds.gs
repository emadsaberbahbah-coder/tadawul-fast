/**
 * 09_Mutual_Funds.gs
 * Tadawul Tracker — Mutual Funds Page Module
 * Version: 1.4.0
 *
 * Aligned with — current 115/118 investment reliability contract
 * - 00_Config.gs        v1.12.2
 * - 01_Menu.gs          v2.9.0
 * - 02_Core.gs          v2.8.0
 * - 03_Schema.gs        v2.6.1
 * - 04_Format.gs        v2.12.0
 * - 05_Refresh.gs       v1.11.2
 * - 06_Market_Leaders.gs v1.6.0
 * - 07_Global_Markets.gs v1.7.1
 * - 08_Commodities_FX.gs v1.3.0
 * - 11_SpecialPages.gs  v1.8.0
 *
 * v1.4.0 MAIN CHANGES
 * -------------------
 * 1. [CRITICAL] Removes the duplicate shared dispatcher
 *    manageSymbolsForPage_() from this file. The complete global
 *    dispatcher is owned exclusively by 11_SpecialPages.gs to avoid
 *    Apps Script global-namespace overwrite risk. The previous
 *    "last-wins cascade" comment was also factually wrong: files
 *    concatenate by numeric prefix, so 11_SpecialPages loads AFTER
 *    09_Mutual_Funds and its definition wins by last-declaration —
 *    meaning this file's partial 4-page chain was dead code that did
 *    not even cover My_Portfolio. This file now keeps only
 *    manageMutualFundsSymbols_().
 *
 * 2. Updates Mutual_Funds from the old v1.3.x dependency chain to the
 *    current 115-column main-page contract. Mutual_Funds is one of the
 *    five main investment pages enforced at 115 columns by
 *    05_Refresh.validateExpectedRefreshWidth_.
 *
 * 3. Adds explicit investability-gate header tracking:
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
 * 4. validateMutualFunds_ now runs the current 05_Refresh validators
 *    when available:
 *      validateExpectedRefreshWidth_
 *      validatePostRefreshIntegrity_
 *    plus a local gate fallback (validateMutualFundsGateLocally_) so
 *    the menu-level validation matches the same layer as
 *    Market_Leaders / Global_Markets / Commodities_FX. The structured
 *    result (mappingResult / strictResult / validationMode) from
 *    v1.3.2 is preserved and extended with widthValidation /
 *    postRefreshValidation / gateCoverage / strictApprovedRows.
 *
 * 5. Required business headers now end with 'Warnings' to match the
 *    canonical 115-column final column. ('Last Updated (Riyadh)' was
 *    the previous tail.)
 *
 * 6. refreshMutualFundsInBatches_ now also forwards options.forceHeaders
 *    (v1.3.2 forwarded it on the single-shot path only).
 *    refreshMutualFundsSelectedRow_ now accepts an options object and
 *    forwards it, matching the sister page modules.
 *
 * 7. Adds debugMutualFundsInvestmentGate_(symbol) for a direct
 *    row-level check of the current investment-gate fields, and
 *    getMutualFundsStrictApprovedRows_() for strict-INVEST selection.
 *
 * PRESERVED from v1.3.2 (verbatim behavior)
 * -----------------------------------------
 * - ES5 conventions (var / function / string concat — no const, arrow,
 *   template literal, spread, or default parameters).
 * - Whitespace-normalized header map (raw + trimmed + normalized +
 *   lowercased variants) in getHeaderMapMutualFunds_, matching 06/07/08.
 * - All v1.3.2 public function signatures and return shapes.
 *
 * v1.3.1 HOTFIX NOTE — still relevant, preserved
 * ----------------------------------------------
 * Top-level identifiers MUTUAL_FUNDS_PAGE_ and
 * MUTUAL_FUNDS_REQUIRED_BUSINESS_HEADERS_ remain `var` (not `const`).
 * Apps Script flattens every .gs file into a single global scope at
 * parse time, and `const` forbids re-declaration anywhere in the
 * project. If a sister file accidentally declares the same identifier,
 * parsing fails for the WHOLE project and EVERY menu item disappears.
 */

'use strict';

/* =========================================================
 * Top-level identifiers
 *
 * Declared with `var` (not `const`) to tolerate re-declaration across
 * .gs files in Apps Script's flattened global scope.
 * ========================================================= */

var MUTUAL_FUNDS_PAGE_ = SHEET_NAMES.MUTUAL_FUNDS;
var MUTUAL_FUNDS_EXPECTED_COLUMNS_ = 115;

var MUTUAL_FUNDS_REQUIRED_BUSINESS_HEADERS_ = Object.freeze([
  'Symbol',
  'Name',
  'Asset Class',
  'Current Price',
  'Percent Change',
  'Opportunity Score',
  'Overall Score',
  'Rank (Overall)',
  'Recommendation',
  'Recommendation Detail',
  'Recommendation Reason',
  'Data Provider',
  'Last Updated (Riyadh)',
  'Warnings'
]);

var MUTUAL_FUNDS_INVESTMENT_GATE_HEADERS_ = Object.freeze([
  'Forecast Source',
  'Data Quality Score',
  'Forecast Reliability Score',
  'Provider/Engine Conflict',
  'Conflict Type',
  'Final Decision Basis',
  'Investability Status',
  'Final Action',
  'Block Reason'
]);

/* =========================================================
 * Public page module entry points
 * ========================================================= */

function buildMutualFunds_() {
  return buildPage_(MUTUAL_FUNDS_PAGE_);
}

function refreshMutualFunds_(options) {
  options = options || {};

  var symbols = normalizeMutualFundSymbols_(
    options.symbols && options.symbols.length
      ? options.symbols
      : getMutualFundsSymbols_()
  );

  var payloadOverrides = {
    symbols: symbols,
    tickers: symbols,
    direct_symbols: symbols
  };

  if (options.limit) {
    payloadOverrides.limit = options.limit;
  }

  if (options.mode) {
    payloadOverrides.mode = options.mode;
  }

  var refreshOpts = {
    payloadOverrides: payloadOverrides,
    applyFormat: options.applyFormat !== false,
    applySort: options.applySort !== false,
    allowAutoBatch: options.allowAutoBatch !== false
  };

  if (options.forceHeaders === true) {
    refreshOpts.forceHeaders = true;
  }

  if (options.forceHeaders === false) {
    refreshOpts.forceHeaders = false;
  }

  if (options.legacyPath === true) {
    refreshOpts.legacyPath = true;
  }

  var result = refreshPage_(MUTUAL_FUNDS_PAGE_, refreshOpts);
  result = _mutualFundsAppendFallbackWarning_(result);

  if (!result || result.paused || result.partial) {
    return result;
  }

  result = _mutualFundsRunOptionalPostProcessors_(result, options);
  return result;
}

function refreshMutualFundsSelectedRow_(options) {
  options = options || {};
  var result = refreshSelectedRow_(MUTUAL_FUNDS_PAGE_, options);
  result = _mutualFundsRunOptionalPostProcessors_(result, {
    skipValidation: false
  });
  return result;
}

function refreshMutualFundsInBatches_(options) {
  options = options || {};

  var symbols = normalizeMutualFundSymbols_(
    options.symbols && options.symbols.length
      ? options.symbols
      : getMutualFundsSymbols_()
  );

  var payloadOverrides = {
    symbols: symbols,
    tickers: symbols,
    direct_symbols: symbols,
    mode: options.mode || getDefaultMode()
  };

  if (options.limit) {
    payloadOverrides.limit = options.limit;
  }

  var batchOpts = {
    batchSize: options.batchSize || REFRESH_BATCH_SIZE_DEFAULT_,
    payloadOverrides: payloadOverrides,
    applyFormat: options.applyFormat !== false,
    applySort: options.applySort !== false
  };

  if (options.forceHeaders === true) {
    batchOpts.forceHeaders = true;
  }

  if (options.forceHeaders === false) {
    batchOpts.forceHeaders = false;
  }

  if (options.legacyPath === true) {
    batchOpts.legacyPath = true;
  }

  var result = refreshPageInBatches_(MUTUAL_FUNDS_PAGE_, batchOpts);
  result = _mutualFundsAppendFallbackWarning_(result);

  if (!result || result.paused || result.partial) {
    return result;
  }

  result = _mutualFundsRunOptionalPostProcessors_(result, options);
  return result;
}

function validateMutualFunds_() {
  var page = getPageConfig(MUTUAL_FUNDS_PAGE_);
  var sheet = ensureSheetExists_(MUTUAL_FUNDS_PAGE_);
  var headers = readCurrentSheetHeaders_(sheet);
  var rowCount = Math.max(0, sheet.getLastRow() - 1);
  var headerMap = getHeaderMapMutualFunds_(headers);

  var expectedWidth = Number(page.expectedColumnCount || MUTUAL_FUNDS_EXPECTED_COLUMNS_);
  var missingBusinessHeaders = getMissingMutualFundsBusinessHeaders_(headerMap);
  var missingGateHeaders = getMissingMutualFundsInvestmentGateHeaders_(headerMap);
  var inferredLayout = inferMutualFundsLayout_(headerMap);

  var strictResult = null;
  var mappingResult = null;
  var widthValidation = null;
  var postRefreshValidation = null;

  try {
    strictResult = validatePage_(MUTUAL_FUNDS_PAGE_);
  } catch (e) {
    strictResult = {
      ok: false,
      error: e && e.message ? e.message : String(e),
      missingHeaders: [],
      extraHeaders: [],
      missingRequiredKeys: [],
      unmappedHeaders: []
    };
  }

  if (strictResult && strictResult.mappingModeUsed) {
    mappingResult = {
      ok: (strictResult.unmappedHeaders || []).length === 0,
      pageName: strictResult.pageName || MUTUAL_FUNDS_PAGE_,
      unmapped: (strictResult.unmappedHeaders || []).slice(),
      backendNew: [],
      counts: {
        total: strictResult.actualHeadersCount || headers.length,
        mapped: Math.max(0, (strictResult.actualHeadersCount || headers.length) -
          (strictResult.unmappedHeaders || []).length),
        unmapped: (strictResult.unmappedHeaders || []).length,
        userOwned: 0,
        backendNew: 0
      }
    };
  }

  if (typeof validateExpectedRefreshWidth_ === 'function') {
    try {
      widthValidation = validateExpectedRefreshWidth_(MUTUAL_FUNDS_PAGE_, sheet);
    } catch (e1) {
      widthValidation = {
        ok: false,
        warnings: ['Width validation failed: ' + (e1 && e1.message ? e1.message : String(e1))]
      };
    }
  } else {
    widthValidation = {
      ok: expectedWidth <= 0 || headers.length === expectedWidth,
      expected: expectedWidth,
      actual: headers.length,
      warnings: headers.length === expectedWidth
        ? []
        : ['Width mismatch: expected ' + expectedWidth + ', actual ' + headers.length]
    };
  }

  if (typeof validatePostRefreshIntegrity_ === 'function') {
    try {
      postRefreshValidation = validatePostRefreshIntegrity_(MUTUAL_FUNDS_PAGE_, sheet, {
        expectedSymbolCount: getMutualFundsSymbols_().length
      });
    } catch (e2) {
      postRefreshValidation = {
        ok: false,
        warnings: ['Post-refresh validation failed: ' + (e2 && e2.message ? e2.message : String(e2))]
      };
    }
  } else {
    postRefreshValidation = validateMutualFundsGateLocally_(sheet, headers);
  }

  var strictOk = !strictResult || strictResult.ok !== false;
  var mappingOk = !mappingResult || mappingResult.ok !== false;
  var widthOk = !widthValidation || widthValidation.ok !== false;
  var postOk = !postRefreshValidation || postRefreshValidation.ok !== false;

  var ok = strictOk && mappingOk && widthOk && postOk &&
    headers.length === expectedWidth &&
    missingBusinessHeaders.length === 0 &&
    missingGateHeaders.length === 0;

  var warningsList = []
    .concat(missingBusinessHeaders.map(function (h) { return 'Missing business header: ' + h; }))
    .concat(missingGateHeaders.map(function (h) { return 'Missing gate header: ' + h; }))
    .concat(strictResult && strictResult.missingHeaders ? strictResult.missingHeaders : [])
    .concat(strictResult && strictResult.extraHeaders ? strictResult.extraHeaders : [])
    .concat(strictResult && strictResult.missingRequiredKeys ? strictResult.missingRequiredKeys : [])
    .concat(strictResult && strictResult.unmappedHeaders ? strictResult.unmappedHeaders : [])
    .concat(widthValidation && widthValidation.warnings ? widthValidation.warnings : [])
    .concat(postRefreshValidation && postRefreshValidation.warnings ? postRefreshValidation.warnings : []);

  warningsList = mutualFundsUniqueStrings_(warningsList);

  var enrichedResult = {
    ok: ok,
    pageName: MUTUAL_FUNDS_PAGE_,
    expectedColumnCount: expectedWidth,
    actualHeadersCount: headers.length,
    rowCount: rowCount,
    inferredLayout: inferredLayout,
    missingBusinessHeaders: missingBusinessHeaders,
    missingGateHeaders: missingGateHeaders,
    missingHeaders: strictResult.missingHeaders || [],
    extraHeaders: strictResult.extraHeaders || [],
    orderMatches: !!strictResult.orderMatches,
    missingRequiredKeys: strictResult.missingRequiredKeys || [],
    strictResult: strictResult,
    mappingResult: mappingResult,
    widthValidation: widthValidation,
    postRefreshValidation: postRefreshValidation,
    gateCoverage: getMutualFundsInvestmentGateCoverage_(headerMap),
    strictApprovedRows: getMutualFundsStrictApprovedRows_(),
    validationMode: mappingResult ? 'header-map' : 'strict-positional'
  };

  logRun_(
    enrichedResult.ok ? 'INFO' : 'WARN',
    'validateMutualFunds',
    MUTUAL_FUNDS_PAGE_,
    enrichedResult.ok
      ? 'Mutual_Funds validation passed as full 115-column investment page (' + enrichedResult.validationMode + ').'
      : 'Mutual_Funds validation found issues (' + enrichedResult.validationMode + ').',
    {
      status: enrichedResult.ok ? 'PASS' : 'WARN',
      details: {
        ok: enrichedResult.ok,
        validationMode: enrichedResult.validationMode,
        expectedColumnCount: expectedWidth,
        actualHeadersCount: enrichedResult.actualHeadersCount,
        rowCount: enrichedResult.rowCount,
        inferredLayout: inferredLayout,
        missingBusinessHeaders: missingBusinessHeaders,
        missingGateHeaders: missingGateHeaders,
        widthValidation: widthValidation,
        postRefreshValidation: postRefreshValidation
      }
    }
  );

  writePageStatus_(MUTUAL_FUNDS_PAGE_, {
    status: enrichedResult.ok ? 'VALID' : 'WARN',
    message: enrichedResult.ok
      ? 'Mutual_Funds validation passed - full 115-column investment page'
      : 'Mutual_Funds validation issues found',
    endpoint: '',
    httpCode: '',
    rows: rowCount,
    columns: headers.length,
    durationMs: '',
    warnings: warningsList
  });

  return enrichedResult;
}

function sortMutualFunds_() {
  return withScriptLock_(function () {
    var page = getPageConfig(MUTUAL_FUNDS_PAGE_);
    var sheet = ensureSheetExists_(MUTUAL_FUNDS_PAGE_);
    var headers = readCurrentSheetHeaders_(sheet);
    var lastRow = sheet.getLastRow();

    if (lastRow <= 2 || !headers.length) {
      return {
        ok: true,
        pageName: MUTUAL_FUNDS_PAGE_,
        skipped: true,
        message: 'No data rows to sort.'
      };
    }

    var headerMap = getHeaderMapMutualFunds_(headers);
    var sortPlan = resolveMutualFundsSortPlan_(page, headerMap);

    if (!sortPlan || !sortPlan.column) {
      return {
        ok: true,
        pageName: MUTUAL_FUNDS_PAGE_,
        skipped: true,
        message: 'No usable Mutual_Funds sort field found.'
      };
    }

    var expectedWidth = Number(page.expectedColumnCount || MUTUAL_FUNDS_EXPECTED_COLUMNS_);
    var sortRangeCols = Math.min(
      Math.max(1, headers.length),
      Math.max(1, sheet.getLastColumn())
    );

    if (expectedWidth > 0) {
      sortRangeCols = Math.min(sortRangeCols, expectedWidth);
    }

    if (sortPlan.column > sortRangeCols) {
      sortRangeCols = Math.min(sortPlan.column, sheet.getLastColumn());
    }

    sheet.getRange(2, 1, lastRow - 1, sortRangeCols).sort({
      column: sortPlan.column,
      ascending: sortPlan.ascending
    });

    logRun_(
      'INFO',
      'sortMutualFunds',
      MUTUAL_FUNDS_PAGE_,
      'Mutual_Funds sorted successfully.',
      {
        status: 'OK',
        sortField: sortPlan.field,
        ascending: sortPlan.ascending,
        sortRangeCols: sortRangeCols
      }
    );

    writePageStatus_(MUTUAL_FUNDS_PAGE_, {
      status: 'SORT_OK',
      message: 'Sorted by ' + sortPlan.field,
      endpoint: '',
      httpCode: '',
      rows: lastRow - 1,
      columns: headers.length,
      durationMs: '',
      warnings: []
    });

    return {
      ok: true,
      pageName: MUTUAL_FUNDS_PAGE_,
      sortedBy: sortPlan.field,
      ascending: sortPlan.ascending,
      sortRangeCols: sortRangeCols
    };
  });
}

function manageMutualFundsSymbols_() {
  var symbols = getMutualFundsSymbols_();
  var ui = SpreadsheetApp.getUi();

  ui.alert(
    'Mutual Funds Symbols',
    symbols.length ? symbols.join(', ') : 'No symbols configured.',
    ui.ButtonSet.OK
  );

  return {
    ok: true,
    pageName: MUTUAL_FUNDS_PAGE_,
    symbols: symbols
  };
}

/* =========================================================
 * Optional post-processors
 * ========================================================= */

function _mutualFundsRunOptionalPostProcessors_(result, options) {
  options = options || {};
  result = result || {};

  if (options.skipValidation !== true) {
    try {
      result.mutualFundsValidation = validateMutualFunds_();
    } catch (e) {
      result.warnings = (result.warnings || []).concat([
        'Mutual_Funds validation failed: ' + (e && e.message ? e.message : String(e))
      ]);
    }
  }

  return result;
}

function _mutualFundsAppendFallbackWarning_(result) {
  if (typeof appendGenericFallbackWarning_ === 'function' && result) {
    return appendGenericFallbackWarning_(MUTUAL_FUNDS_PAGE_, result) || result;
  }
  return result;
}

/* =========================================================
 * Header diagnostic / non-destructive merge entry points
 * ========================================================= */

function mergeMutualFundsHeaders_(options) {
  if (typeof mergeBackendHeadersIntoSheet_ !== 'function') {
    throw new Error(
      'mergeMutualFundsHeaders_ requires 03_Schema.gs v2.6.0 or later. '
      + 'Update 03_Schema.gs first, then re-run this command.'
    );
  }

  options = options || {};

  if (options.force !== false) {
    options.force = true;
  }

  return mergeBackendHeadersIntoSheet_(MUTUAL_FUNDS_PAGE_, options);
}

function proposeMutualFundsHeaderUpgrades_() {
  if (typeof proposeHeaderUpgrades_ !== 'function') {
    throw new Error(
      'proposeMutualFundsHeaderUpgrades_ requires 03_Schema.gs v2.6.0 or later.'
    );
  }

  return proposeHeaderUpgrades_(MUTUAL_FUNDS_PAGE_);
}

function diagnoseMutualFunds_() {
  var page = getPageConfig(MUTUAL_FUNDS_PAGE_);
  var sheet = ensureSheetExists_(MUTUAL_FUNDS_PAGE_);
  var headers = readCurrentSheetHeaders_(sheet);
  var headerMap = getHeaderMapMutualFunds_(headers);

  var expectedWidth = Number(page.expectedColumnCount || MUTUAL_FUNDS_EXPECTED_COLUMNS_);
  var missingBusinessHeaders = getMissingMutualFundsBusinessHeaders_(headerMap);
  var missingGateHeaders = getMissingMutualFundsInvestmentGateHeaders_(headerMap);
  var symbols = getMutualFundsSymbols_();
  var sortPlan = resolveMutualFundsSortPlan_(page, headerMap);

  var coverage = null;
  if (typeof getMappedHeaderCoverage_ === 'function') {
    try {
      coverage = getMappedHeaderCoverage_(MUTUAL_FUNDS_PAGE_);
    } catch (e) {
      coverage = null;
    }
  }

  var ok = headers.length === expectedWidth &&
    missingBusinessHeaders.length === 0 &&
    missingGateHeaders.length === 0 &&
    (!coverage || coverage.unmapped === 0);

  var report = {
    ok: ok,
    pageName: MUTUAL_FUNDS_PAGE_,
    expectedColumnCount: expectedWidth,
    headerCount: headers.length,
    rowCount: Math.max(0, sheet.getLastRow() - 1),
    inferredLayout: inferMutualFundsLayout_(headerMap),
    missingBusinessHeaders: missingBusinessHeaders,
    missingGateHeaders: missingGateHeaders,
    gateCoverage: getMutualFundsInvestmentGateCoverage_(headerMap),
    strictApprovedRows: getMutualFundsStrictApprovedRows_(),
    symbolsCount: symbols.length,
    sortField: sortPlan ? sortPlan.field : '',
    sortAscending: sortPlan ? sortPlan.ascending : null,
    coverage: coverage
  };

  logRun_(
    ok ? 'INFO' : 'WARN',
    'diagnoseMutualFunds',
    MUTUAL_FUNDS_PAGE_,
    ok ? 'Mutual_Funds diagnostic passed.' : 'Mutual_Funds diagnostic flagged issues.',
    {
      status: ok ? 'OK' : 'WARN',
      details: report
    }
  );

  return report;
}

/* =========================================================
 * Row-level diagnostics
 * ========================================================= */

function debugMutualFundsInvestmentGate_(optSymbol) {
  var sheet = ensureSheetExists_(MUTUAL_FUNDS_PAGE_);
  var headers = readCurrentSheetHeaders_(sheet);
  var headerMap = getHeaderMapMutualFunds_(headers);
  var lastRow = sheet.getLastRow();

  if (lastRow < 2 || headers.length === 0) {
    var emptyMsg = 'Mutual_Funds has no data — run buildMutualFunds_() first.';
    Logger.log('[v1.4.0 GATE DIAG] ' + emptyMsg);
    return { ok: false, message: emptyMsg };
  }

  var symbolCol = mutualFundsResolveHeaderColumn_(headerMap, 'Symbol');
  if (!symbolCol) {
    var noSymMsg = 'Mutual_Funds has no Symbol column.';
    Logger.log('[v1.4.0 GATE DIAG] ' + noSymMsg);
    return { ok: false, message: noSymMsg };
  }

  var target = resolveMutualFundsTargetRow_(sheet, symbolCol, optSymbol);
  if (!target.ok) {
    Logger.log('[v1.4.0 GATE DIAG] ' + target.message);
    return target;
  }

  var rowValues = sheet.getRange(target.row, 1, 1, Math.max(headers.length, sheet.getLastColumn())).getValues()[0];

  var fields = MUTUAL_FUNDS_INVESTMENT_GATE_HEADERS_.concat([
    'Current Price',
    'Risk Bucket',
    'Expected ROI 3M',
    'Expected ROI 12M',
    'Recommendation',
    'Recommendation Detail',
    'Warnings'
  ]);

  var fieldReport = {};
  var missingColumns = [];
  var blankFields = [];

  fields.forEach(function (field) {
    var col = mutualFundsResolveHeaderColumn_(headerMap, field);

    if (!col) {
      missingColumns.push(field);
      fieldReport[field] = {
        present: false,
        blank: true,
        value: null
      };
      return;
    }

    var value = rowValues[col - 1];
    var blank = mutualFundsIsBlank_(value);

    if (blank) {
      blankFields.push(field);
    }

    fieldReport[field] = {
      present: true,
      blank: blank,
      value: value
    };
  });

  var ok = missingColumns.length === 0 &&
    blankFields.indexOf('Final Action') === -1 &&
    blankFields.indexOf('Investability Status') === -1;

  Logger.log('[v1.4.0 GATE DIAG] ' +
    (ok ? 'OK' : 'WARN') +
    ' symbol=' + target.symbol +
    ' row=' + target.row +
    ' missingColumns=' + missingColumns.length +
    ' blankFields=' + blankFields.length);

  return {
    ok: ok,
    symbol: target.symbol,
    row: target.row,
    missingColumns: missingColumns,
    blankFields: blankFields,
    fields: fieldReport
  };
}

/* =========================================================
 * Helpers — local gate audit
 * ========================================================= */

function validateMutualFundsGateLocally_(sheet, headers) {
  var result = {
    ok: true,
    pageName: MUTUAL_FUNDS_PAGE_,
    checkedRows: 0,
    investRows: 0,
    warnings: [],
    investWithBlankPrice: [],
    investWithNegativeRoi3m: [],
    investWithNegativeRoi12m: [],
    investWithHighRisk: [],
    investWithConflict: [],
    investWithBlockReason: [],
    investWithLowDataQuality: [],
    investWithLowReliability: []
  };

  headers = headers || readCurrentSheetHeaders_(sheet);

  if (!headers.length || sheet.getLastRow() < 2) {
    result.ok = false;
    result.warnings.push('Mutual_Funds has no data rows.');
    return result;
  }

  var headerMap = getHeaderMapMutualFunds_(headers);

  var cols = {
    symbol: mutualFundsResolveHeaderColumn_(headerMap, 'Symbol'),
    price: mutualFundsResolveHeaderColumn_(headerMap, 'Current Price'),
    finalAction: mutualFundsResolveHeaderColumn_(headerMap, 'Final Action'),
    investability: mutualFundsResolveHeaderColumn_(headerMap, 'Investability Status'),
    risk: mutualFundsResolveHeaderColumn_(headerMap, 'Risk Bucket'),
    roi3m: mutualFundsResolveHeaderColumn_(headerMap, 'Expected ROI 3M'),
    roi12m: mutualFundsResolveHeaderColumn_(headerMap, 'Expected ROI 12M'),
    dq: mutualFundsResolveHeaderColumn_(headerMap, 'Data Quality Score'),
    rel: mutualFundsResolveHeaderColumn_(headerMap, 'Forecast Reliability Score'),
    conflict: mutualFundsResolveHeaderColumn_(headerMap, 'Provider/Engine Conflict'),
    blockReason: mutualFundsResolveHeaderColumn_(headerMap, 'Block Reason')
  };

  if (!cols.symbol || !cols.finalAction) {
    result.ok = false;
    result.warnings.push('Local gate validation cannot run because Symbol or Final Action column is missing.');
    return result;
  }

  var dqMin = getMutualFundsStrictThreshold_('TFB_STRICT_INVEST_DQ_MIN', 80);
  var relMin = getMutualFundsStrictThreshold_('TFB_STRICT_INVEST_RELIABILITY_MIN', 70);

  var values = sheet.getRange(2, 1, sheet.getLastRow() - 1, Math.max(headers.length, sheet.getLastColumn())).getValues();

  for (var i = 0; i < values.length; i++) {
    var row = values[i];
    var rowNum = i + 2;
    var symbol = String(row[cols.symbol - 1] || '').trim();

    if (!symbol) continue;

    result.checkedRows++;

    var finalAction = String(row[cols.finalAction - 1] || '').trim().toUpperCase();
    if (finalAction !== 'INVEST') continue;

    result.investRows++;

    var tag = symbol + '@R' + rowNum;

    if (cols.price && mutualFundsIsBlank_(row[cols.price - 1])) {
      result.investWithBlankPrice.push(tag);
    }

    if (cols.roi3m) {
      var roi3m = mutualFundsNumber_(row[cols.roi3m - 1], null);
      if (roi3m !== null && roi3m <= 0) result.investWithNegativeRoi3m.push(tag + '=' + roi3m);
    }

    if (cols.roi12m) {
      var roi12m = mutualFundsNumber_(row[cols.roi12m - 1], null);
      if (roi12m !== null && roi12m <= 0) result.investWithNegativeRoi12m.push(tag + '=' + roi12m);
    }

    if (cols.risk) {
      var risk = String(row[cols.risk - 1] || '').trim().toUpperCase();
      if (risk === 'HIGH') result.investWithHighRisk.push(tag);
    }

    if (cols.conflict) {
      var conflict = mutualFundsBoolean_(row[cols.conflict - 1], false);
      if (conflict) result.investWithConflict.push(tag);
    }

    if (cols.blockReason) {
      var blockReason = String(row[cols.blockReason - 1] || '').trim();
      if (blockReason) result.investWithBlockReason.push(tag);
    }

    if (cols.dq) {
      var dq = mutualFundsNumber_(row[cols.dq - 1], null);
      if (dq !== null && dq < dqMin) result.investWithLowDataQuality.push(tag + '=' + dq);
    }

    if (cols.rel) {
      var rel = mutualFundsNumber_(row[cols.rel - 1], null);
      if (rel !== null && rel < relMin) result.investWithLowReliability.push(tag + '=' + rel);
    }
  }

  mutualFundsPushWarning_(result.warnings, 'INVEST with blank Current Price', result.investWithBlankPrice);
  mutualFundsPushWarning_(result.warnings, 'INVEST with Expected ROI 3M <= 0', result.investWithNegativeRoi3m);
  mutualFundsPushWarning_(result.warnings, 'INVEST with Expected ROI 12M <= 0', result.investWithNegativeRoi12m);
  mutualFundsPushWarning_(result.warnings, 'INVEST with HIGH risk', result.investWithHighRisk);
  mutualFundsPushWarning_(result.warnings, 'INVEST with Provider/Engine Conflict', result.investWithConflict);
  mutualFundsPushWarning_(result.warnings, 'INVEST with nonblank Block Reason', result.investWithBlockReason);
  mutualFundsPushWarning_(result.warnings, 'INVEST with Data Quality below ' + dqMin, result.investWithLowDataQuality);
  mutualFundsPushWarning_(result.warnings, 'INVEST with Forecast Reliability below ' + relMin, result.investWithLowReliability);

  result.ok = result.warnings.length === 0;
  return result;
}

function getMutualFundsStrictApprovedRows_() {
  var sheet = ensureSheetExists_(MUTUAL_FUNDS_PAGE_);
  var headers = readCurrentSheetHeaders_(sheet);

  if (!headers.length || sheet.getLastRow() < 2) {
    return [];
  }

  var headerMap = getHeaderMapMutualFunds_(headers);

  var cols = {
    symbol: mutualFundsResolveHeaderColumn_(headerMap, 'Symbol'),
    recommendation: mutualFundsResolveHeaderColumn_(headerMap, 'Recommendation'),
    finalAction: mutualFundsResolveHeaderColumn_(headerMap, 'Final Action'),
    investability: mutualFundsResolveHeaderColumn_(headerMap, 'Investability Status'),
    price: mutualFundsResolveHeaderColumn_(headerMap, 'Current Price'),
    dq: mutualFundsResolveHeaderColumn_(headerMap, 'Data Quality Score'),
    rel: mutualFundsResolveHeaderColumn_(headerMap, 'Forecast Reliability Score'),
    conflict: mutualFundsResolveHeaderColumn_(headerMap, 'Provider/Engine Conflict'),
    risk: mutualFundsResolveHeaderColumn_(headerMap, 'Risk Bucket'),
    roi3m: mutualFundsResolveHeaderColumn_(headerMap, 'Expected ROI 3M'),
    roi12m: mutualFundsResolveHeaderColumn_(headerMap, 'Expected ROI 12M'),
    blockReason: mutualFundsResolveHeaderColumn_(headerMap, 'Block Reason')
  };

  if (!cols.symbol || !cols.finalAction || !cols.investability) {
    return [];
  }

  var dqMin = getMutualFundsStrictThreshold_('TFB_STRICT_INVEST_DQ_MIN', 80);
  var relMin = getMutualFundsStrictThreshold_('TFB_STRICT_INVEST_RELIABILITY_MIN', 70);

  var values = sheet.getRange(2, 1, sheet.getLastRow() - 1, Math.max(headers.length, sheet.getLastColumn())).getValues();
  var out = [];

  values.forEach(function (row, i) {
    var symbol = String(row[cols.symbol - 1] || '').trim();
    if (!symbol) return;

    var finalAction = String(row[cols.finalAction - 1] || '').trim().toUpperCase();
    var investability = String(row[cols.investability - 1] || '').trim().toUpperCase();
    var price = cols.price ? row[cols.price - 1] : '';
    var dq = cols.dq ? mutualFundsNumber_(row[cols.dq - 1], null) : null;
    var rel = cols.rel ? mutualFundsNumber_(row[cols.rel - 1], null) : null;
    var conflict = cols.conflict ? mutualFundsBoolean_(row[cols.conflict - 1], false) : false;
    var risk = cols.risk ? String(row[cols.risk - 1] || '').trim().toUpperCase() : '';
    var roi3m = cols.roi3m ? mutualFundsNumber_(row[cols.roi3m - 1], null) : null;
    var roi12m = cols.roi12m ? mutualFundsNumber_(row[cols.roi12m - 1], null) : null;
    var blockReason = cols.blockReason ? String(row[cols.blockReason - 1] || '').trim() : '';

    if (
      finalAction === 'INVEST' &&
      investability === 'INVESTABLE' &&
      !mutualFundsIsBlank_(price) &&
      dq !== null && dq >= dqMin &&
      rel !== null && rel >= relMin &&
      conflict === false &&
      risk !== 'HIGH' &&
      (roi3m === null || roi3m > 0) &&
      (roi12m === null || roi12m > 0) &&
      !blockReason
    ) {
      out.push({
        row: i + 2,
        symbol: symbol,
        recommendation: cols.recommendation ? String(row[cols.recommendation - 1] || '').trim() : '',
        finalAction: finalAction,
        investabilityStatus: investability,
        dataQualityScore: dq,
        forecastReliabilityScore: rel,
        expectedRoi3m: roi3m,
        expectedRoi12m: roi12m,
        riskBucket: risk
      });
    }
  });

  return out;
}

/* =========================================================
 * Shared symbol manager hook
 * =========================================================
 *
 * v1.4.0: Intentionally no manageSymbolsForPage_ definition here.
 * The complete global dispatcher is owned by 11_SpecialPages.gs to
 * avoid Apps Script global-namespace overwrite risk. (See the v1.4.0
 * change note at the top of this file.)
 */

/* =========================================================
 * Helpers — symbols
 * ========================================================= */

function getMutualFundsSymbols_() {
  var page = getPageConfig(MUTUAL_FUNDS_PAGE_);
  var symbols = getWorkingSymbolsForPage_(page.pageName);

  if (!symbols || !symbols.length) {
    symbols = getDefaultSymbols(page.pageName);
  }

  return normalizeMutualFundSymbols_(symbols);
}

function normalizeMutualFundSymbols_(symbols) {
  var safeInput = Array.isArray(symbols) ? symbols : [];

  return mutualFundsUniqueStrings_(
    safeInput
      .map(function (x) {
        return String(x || '').trim().toUpperCase();
      })
      .filter(function (x) {
        return !!x;
      })
  );
}

/* =========================================================
 * Helpers — headers and layout
 * ========================================================= */

function getHeaderMapMutualFunds_(headers) {
  var safeHeaders = Array.isArray(headers) ? headers : [];
  var map = {};

  for (var i = 0; i < safeHeaders.length; i++) {
    var raw = String(safeHeaders[i] == null ? '' : safeHeaders[i]);
    var trimmed = raw.trim();
    var normalized = mutualFundsNormalizeHeader_(raw);
    var col = i + 1;

    if (raw && map[raw] === undefined) {
      map[raw] = col;
    }

    if (trimmed && map[trimmed] === undefined) {
      map[trimmed] = col;
    }

    if (normalized && map[normalized] === undefined) {
      map[normalized] = col;
    }

    if (normalized && map[String(normalized).toLowerCase()] === undefined) {
      map[String(normalized).toLowerCase()] = col;
    }
  }

  return map;
}

function mutualFundsNormalizeHeader_(text) {
  if (text === null || text === undefined) return '';

  if (typeof _normalizeHeaderText_ === 'function') {
    return _normalizeHeaderText_(text);
  }

  var s = String(text);
  s = s.replace(/[\u200B\u200C\u200D\uFEFF]/g, '');
  s = s.replace(/[\s\u00A0\u1680\u2000-\u200A\u2028\u2029\u202F\u205F\u3000]+/g, ' ');
  return s.trim();
}

function mutualFundsResolveHeaderColumn_(headerMap, headerName) {
  if (!headerMap || !headerName) return null;

  var raw = String(headerName);
  var trimmed = raw.trim();
  var normalized = mutualFundsNormalizeHeader_(raw);

  return headerMap[raw] ||
         headerMap[trimmed] ||
         headerMap[normalized] ||
         headerMap[String(normalized).toLowerCase()] ||
         null;
}

function getMissingMutualFundsBusinessHeaders_(headerMap) {
  var missing = [];

  MUTUAL_FUNDS_REQUIRED_BUSINESS_HEADERS_.forEach(function (h) {
    if (!mutualFundsResolveHeaderColumn_(headerMap, h)) {
      missing.push(h);
    }
  });

  return missing;
}

function getMissingMutualFundsInvestmentGateHeaders_(headerMap) {
  var missing = [];

  MUTUAL_FUNDS_INVESTMENT_GATE_HEADERS_.forEach(function (h) {
    if (!mutualFundsResolveHeaderColumn_(headerMap, h)) {
      missing.push(h);
    }
  });

  return missing;
}

function getMutualFundsInvestmentGateCoverage_(headerMap) {
  var present = [];
  var missing = [];

  MUTUAL_FUNDS_INVESTMENT_GATE_HEADERS_.forEach(function (h) {
    if (mutualFundsResolveHeaderColumn_(headerMap, h)) {
      present.push(h);
    } else {
      missing.push(h);
    }
  });

  return {
    total: MUTUAL_FUNDS_INVESTMENT_GATE_HEADERS_.length,
    presentCount: present.length,
    missingCount: missing.length,
    present: present,
    missing: missing,
    complete: missing.length === 0
  };
}

function inferMutualFundsLayout_(headerMap) {
  var hasFinalAction = !!mutualFundsResolveHeaderColumn_(headerMap, 'Final Action');
  var hasBlockReason = !!mutualFundsResolveHeaderColumn_(headerMap, 'Block Reason');
  var hasDataQuality = !!mutualFundsResolveHeaderColumn_(headerMap, 'Data Quality Score');
  var hasForecastReliability = !!mutualFundsResolveHeaderColumn_(headerMap, 'Forecast Reliability Score');

  if (hasFinalAction && hasBlockReason && hasDataQuality && hasForecastReliability) {
    return 'full_115_investment_schema';
  }

  if (
    mutualFundsResolveHeaderColumn_(headerMap, 'Rank (Overall)') ||
    mutualFundsResolveHeaderColumn_(headerMap, 'Opportunity Score') ||
    mutualFundsResolveHeaderColumn_(headerMap, 'Percent Change')
  ) {
    return 'partial_canonical_schema_missing_gate';
  }

  return 'unknown_or_minimal_schema';
}

/**
 * Sort cascade for Mutual_Funds:
 *   configured -> Rank (Overall) ASC -> Opportunity Score DESC ->
 *   Overall Score DESC -> Expected ROI 12M DESC -> Percent Change DESC.
 */
function resolveMutualFundsSortPlan_(page, headerMap) {
  var configured = (page && page.sort) ? page.sort.activeField : '';
  var configuredCol = configured
    ? mutualFundsResolveHeaderColumn_(headerMap, configured)
    : null;

  if (configured && configuredCol) {
    return {
      field: configured,
      column: configuredCol,
      ascending: !!(page.sort && page.sort.ascending)
    };
  }

  var rankCol = mutualFundsResolveHeaderColumn_(headerMap, 'Rank (Overall)');
  if (rankCol) {
    return {
      field: 'Rank (Overall)',
      column: rankCol,
      ascending: true
    };
  }

  var opportunityCol = mutualFundsResolveHeaderColumn_(headerMap, 'Opportunity Score');
  if (opportunityCol) {
    return {
      field: 'Opportunity Score',
      column: opportunityCol,
      ascending: false
    };
  }

  var overallCol = mutualFundsResolveHeaderColumn_(headerMap, 'Overall Score');
  if (overallCol) {
    return {
      field: 'Overall Score',
      column: overallCol,
      ascending: false
    };
  }

  var roi12mCol = mutualFundsResolveHeaderColumn_(headerMap, 'Expected ROI 12M');
  if (roi12mCol) {
    return {
      field: 'Expected ROI 12M',
      column: roi12mCol,
      ascending: false
    };
  }

  var pctChangeCol = mutualFundsResolveHeaderColumn_(headerMap, 'Percent Change');
  if (pctChangeCol) {
    return {
      field: 'Percent Change',
      column: pctChangeCol,
      ascending: false
    };
  }

  return null;
}

function resolveMutualFundsTargetRow_(sheet, symbolCol, optSymbol) {
  var lastRow = sheet.getLastRow();
  var targetSymbol = optSymbol ? String(optSymbol).trim().toUpperCase() : '';
  var targetRow = 0;
  var resolvedSymbol = '';

  if (targetSymbol) {
    var symbolValues = sheet.getRange(2, symbolCol, lastRow - 1, 1).getValues();

    for (var i = 0; i < symbolValues.length; i++) {
      if (String(symbolValues[i][0] || '').trim().toUpperCase() === targetSymbol) {
        targetRow = i + 2;
        resolvedSymbol = targetSymbol;
        break;
      }
    }

    if (!targetRow) {
      return {
        ok: false,
        message: 'Symbol "' + targetSymbol + '" not found in Mutual_Funds.',
        requestedSymbol: targetSymbol
      };
    }
  } else {
    targetRow = 2;
    resolvedSymbol = String(sheet.getRange(2, symbolCol).getValue() || '').trim().toUpperCase();

    if (!resolvedSymbol) {
      return {
        ok: false,
        message: 'First data row has no Symbol value.'
      };
    }
  }

  return {
    ok: true,
    row: targetRow,
    symbol: resolvedSymbol
  };
}

/* =========================================================
 * Helpers — small utilities
 * ========================================================= */

function mutualFundsPushWarning_(warnings, label, items) {
  if (!items || !items.length) return;
  warnings.push(label + ': ' + items.slice(0, 15).join(', ') + (items.length > 15 ? ' ...(+' + (items.length - 15) + ')' : ''));
}

function mutualFundsIsBlank_(value) {
  return value === null || value === undefined || String(value).trim() === '';
}

function mutualFundsNumber_(value, fallback) {
  if (value === null || value === undefined || value === '') return fallback;

  if (typeof value === 'number') {
    if (!isFinite(value) || isNaN(value)) return fallback;
    return value;
  }

  var s = String(value).trim();
  if (!s) return fallback;

  var isPercent = s.indexOf('%') >= 0;
  s = s.replace(/,/g, '').replace(/%/g, '');

  var n = Number(s);
  if (!isFinite(n) || isNaN(n)) return fallback;

  if (isPercent) return n / 100;
  return n;
}

function mutualFundsBoolean_(value, fallback) {
  if (value === null || value === undefined || value === '') return !!fallback;
  if (typeof value === 'boolean') return value;

  var s = String(value).trim().toLowerCase();

  if (['1', 'true', 'yes', 'y', 'on', 't', 'enabled', 'enable'].indexOf(s) >= 0) return true;
  if (['0', 'false', 'no', 'n', 'off', 'f', 'disabled', 'disable'].indexOf(s) >= 0) return false;

  return !!fallback;
}

function mutualFundsUniqueStrings_(arr) {
  if (typeof uniqueStrings_ === 'function') {
    return uniqueStrings_(arr);
  }

  var seen = {};
  var out = [];
  var safe = Array.isArray(arr) ? arr : [];

  for (var i = 0; i < safe.length; i++) {
    var s = String(safe[i] || '').trim();
    if (!s) continue;
    if (seen[s]) continue;
    seen[s] = true;
    out.push(s);
  }

  return out;
}

function getMutualFundsStrictThreshold_(propertyName, fallback) {
  try {
    var props = PropertiesService.getScriptProperties();
    var raw = props.getProperty(propertyName);
    if (raw === null || raw === undefined || raw === '') return fallback;
    var n = Number(raw);
    return isNaN(n) || !isFinite(n) ? fallback : n;
  } catch (e) {
    return fallback;
  }
}