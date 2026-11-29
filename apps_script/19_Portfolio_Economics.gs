/**
 * 19_Portfolio_Economics.gs
 * Tadawul Tracker — My_Portfolio derived position economics (client-side SAFETY NET)
 * Version: 1.1.0
 *
 * WHY THIS EXISTS  (v1.1.0 — premise corrected against the engine source)
 * ----------------------------------------------------------------------
 * Position Cost / Position Value / Unrealized P/L / Unrealized P/L % are the
 * four DERIVED position columns on My_Portfolio. The authoritative producer of
 * these values is the BACKEND, not this file:
 *
 *   data_engine_v2._compute_position_math (added v5.85.4 "Fix AF") fills exactly
 *   these four fields, with formulas, units and scale this file mirrors EXACTLY:
 *       position_value    = position_qty * current_price        (native currency)
 *       position_cost     = position_qty * avg_cost             (native currency)
 *       unrealized_pl     = position_value - position_cost
 *       unrealized_pl_pct = (unrealized_pl / position_cost) * 100  (percent points)
 *   It is FILL-ONLY (writes a field only when it is currently None) and
 *   fail-open (a missing qty / cost / price just leaves the dependent column
 *   blank). That pass is present in every deployed engine build available here
 *   (v5.87.0 through v5.90.0), i.e. at and above the live v5.87.0.
 *
 * The engine's own docstring also CORRECTS the root cause an earlier draft of
 * this file assumed. Position Qty + Avg Cost are NOT "never sent to the
 * backend" — they are MANUAL sheet columns that are PRESERVED on the row
 * through the merge (they sit in the engine's _V577_MANUAL_FIELDS, deliberately
 * excluded from the live overwrite) and arrive correctly. The historical bug
 * was simply that nothing downstream multiplied them out; v5.85.4 closed that.
 *
 * CONSEQUENCE — read before wiring anything
 * -----------------------------------------
 * With the engine at v5.87.0+, these columns are produced server-side. So:
 *   - If they render POPULATED on My_Portfolio, this file is redundant: do NOT
 *     wire its tail call (a destructive overwrite would only clobber identical
 *     engine values, and risks divergence if inputs ever differ).
 *   - If they render BLANK despite the engine carrying _compute_position_math,
 *     the gap is DOWNSTREAM of the engine compute — the sync/projection
 *     (run_dashboard_sync) not writing the engine's output back to the sheet —
 *     NOT the engine being unable to compute. The real fix lives there.
 * Run pecoCheckMyPortfolioEconomics() (read-only) FIRST to see which case you
 * are in; it prints a go/no-go verdict and never writes.
 *
 * WHAT THIS FILE NOW DOES (safe by default)
 * -----------------------------------------
 * It is a NON-DESTRUCTIVE client-side safety net. By default it fills a derived
 * cell ONLY when that cell is currently blank — exactly the engine's own
 * is-None gating — using the SAME formulas / native-currency units / percent-
 * point scale / 6-dp rounding as the engine. It therefore can NEVER overwrite
 * or contradict an engine-authored value; where the engine already wrote, this
 * pass is a no-op. That makes it safe to wire as belt-and-suspenders regardless
 * of deployment state, though if the engine is healthy you should not need it.
 *
 *   pecoFillMyPortfolioEconomics_()                 -> fill-blank-only (safe)
 *   pecoFillMyPortfolioEconomics_({ force: true })  -> overwrite ALL four cells
 *       (the old v1.0.0 behavior; only for a deliberate LOCAL recompute when you
 *        explicitly distrust the engine output — it WILL replace engine values)
 *
 * Each derived field is independent: a row with Qty + Price but no Avg Cost
 * still gets Position Value. Rows without a usable Position Qty are left
 * untouched (watchlist / no-position rows stay clean — and, in the default
 * mode, any engine value on them is preserved). Only the four derived columns
 * are ever written.
 *
 * RUN ORDER (only relevant if you decide to wire the fill at all)
 * --------------------------------------------------------------
 * The fill reads Position Qty + Avg Cost (manual, preserved) and Current Price
 * (engine-populated), so it must run AFTER a My_Portfolio refresh has written
 * the rows:
 *   1. Automatic: add ONE line at the END of your My_Portfolio refresh, after
 *      the engine rows are written:  pecoFillMyPortfolioEconomics_();
 *   2. Manual: run pecoRunMyPortfolioEconomics() from the editor or a menu item.
 *
 * ES5 (no const / let / arrow) per project convention. Self-contained: no
 * dependency on 00_Config / 02_Core / 05_Refresh. peco* names are uniquely
 * prefixed to avoid collisions. The file-number prefix is cosmetic (Apps Script
 * shares one global namespace across all .gs files); place the file anywhere.
 */

'use strict';

var PECO_VERSION_ = '1.1.0';
var PECO_SHEET_NAME_ = 'My_Portfolio';

/* Header labels — verified against data_engine_v2 INSTRUMENT_CANONICAL_HEADERS
 * (all seven present) and the My_Portfolio 122-column contract (00_Config
 * _MY_PORTFOLIO_FALLBACK_HEADERS_). Resolved case/whitespace-insensitively. */
var PECO_H_QTY_   = 'Position Qty';
var PECO_H_AVG_   = 'Avg Cost';
var PECO_H_PRICE_ = 'Current Price';
var PECO_H_COST_  = 'Position Cost';
var PECO_H_VALUE_ = 'Position Value';
var PECO_H_PL_    = 'Unrealized P/L';
var PECO_H_PLPCT_ = 'Unrealized P/L %';

/* Numeric tolerance when comparing an engine value to a local recompute. */
var PECO_MATCH_TOL_ = 0.01;

/* ============================================================================
 * PUBLIC ENTRY POINTS
 * ========================================================================== */

/* Runner — safe to call from a menu item or the editor.
 * Pass { force: true } to overwrite engine values (local recompute). */
function pecoRunMyPortfolioEconomics(options) {
  var res = pecoFillMyPortfolioEconomics_(options);
  try {
    Logger.log('[PECO v' + PECO_VERSION_ + '] My_Portfolio economics fill (' + res.mode + '): ok=' + res.ok +
      ' rows=' + res.rows + ' positions=' + res.positions +
      ' filledCost=' + res.filledCost +
      ' filledValue=' + res.filledValue +
      ' filledPL=' + res.filledPL +
      ' filledPLpct=' + res.filledPLpct +
      ' preservedEngine=' + res.preservedEngine +
      ' skipped=' + res.skipped +
      (res.message ? ' msg=' + res.message : ''));
  } catch (e) {}
  return res;
}

/* READ-ONLY verification probe — the go/no-go tool. Run it after a
 * My_Portfolio refresh. It NEVER writes. It reports, for every position row,
 * whether the engine populated each of the four economics columns and whether
 * that value matches a local recompute, then prints a verdict. */
function pecoCheckMyPortfolioEconomics() {
  var out = {
    ok: false, mode: 'read-only-probe',
    rows: 0, positions: 0,
    engineFilled: { cost: 0, value: 0, pl: 0, plpct: 0 },
    blankButComputable: { cost: 0, value: 0, pl: 0, plpct: 0 },
    mismatch: 0, mismatchExamples: [],
    message: '', verdict: ''
  };

  var R = pecoResolveSheet_();
  if (!R.ok) { out.message = R.message; out.verdict = 'Cannot assess: ' + R.message; pecoLogCheck_(out); return out; }
  if (R.nRows === 0) { out.ok = true; out.message = R.message || 'No data rows.'; out.verdict = 'No data rows to assess.'; pecoLogCheck_(out); return out; }

  var sheet = R.sheet, c = R.c, nRows = R.nRows;
  var qtyCol   = sheet.getRange(2, c.qty   + 1, nRows, 1).getValues();
  var avgCol   = sheet.getRange(2, c.avg   + 1, nRows, 1).getValues();
  var priceCol = sheet.getRange(2, c.price + 1, nRows, 1).getValues();
  var costCol  = sheet.getRange(2, c.cost  + 1, nRows, 1).getValues();
  var valueCol = sheet.getRange(2, c.value + 1, nRows, 1).getValues();
  var plCol    = sheet.getRange(2, c.pl    + 1, nRows, 1).getValues();
  var plpctCol = sheet.getRange(2, c.plpct + 1, nRows, 1).getValues();

  for (var r = 0; r < nRows; r++) {
    out.rows++;
    var qty = pecoNum_(qtyCol[r][0]);
    if (qty === null) { continue; }
    out.positions++;

    var avg = pecoNum_(avgCol[r][0]);
    var price = pecoNum_(priceCol[r][0]);

    var expCost  = (avg   !== null) ? pecoRound_(qty * avg,   6) : null;
    var expValue = (price !== null) ? pecoRound_(qty * price, 6) : null;
    var expPL    = (expCost !== null && expValue !== null) ? pecoRound_(expValue - expCost, 6) : null;
    var expPct   = (expPL !== null && expCost !== null && expCost !== 0) ? pecoRound_((expPL / expCost) * 100, 6) : null;

    pecoAssessCell_(out, 'cost',  costCol[r][0],  expCost,  r + 2);
    pecoAssessCell_(out, 'value', valueCol[r][0], expValue, r + 2);
    pecoAssessCell_(out, 'pl',    plCol[r][0],    expPL,    r + 2);
    pecoAssessCell_(out, 'plpct', plpctCol[r][0], expPct,   r + 2);
  }

  out.ok = true;
  out.verdict = pecoVerdict_(out);
  pecoLogCheck_(out);
  return out;
}

/* ============================================================================
 * CORE FILL — non-destructive by default; options.force overwrites everything
 * ========================================================================== */

function pecoFillMyPortfolioEconomics_(options) {
  options = options || {};
  var force = options.force === true;

  var out = {
    ok: false, mode: force ? 'force-overwrite' : 'fill-blank-only',
    rows: 0, positions: 0, skipped: 0,
    filledCost: 0, filledValue: 0, filledPL: 0, filledPLpct: 0,
    preservedEngine: 0, message: ''
  };

  var R = pecoResolveSheet_();
  if (!R.ok) { out.message = R.message; return out; }
  if (R.nRows === 0) { out.ok = true; out.message = R.message || 'No data rows.'; return out; }

  var sheet = R.sheet, c = R.c, nRows = R.nRows;

  var qtyCol   = sheet.getRange(2, c.qty   + 1, nRows, 1).getValues();
  var avgCol   = sheet.getRange(2, c.avg   + 1, nRows, 1).getValues();
  var priceCol = sheet.getRange(2, c.price + 1, nRows, 1).getValues();

  /* Existing derived cells are read so the default (non-destructive) mode can
   * preserve any value the engine already wrote. These columns carry static
   * engine output (no formulas), so writing the arrays back is value-safe. */
  var costCol  = sheet.getRange(2, c.cost  + 1, nRows, 1).getValues();
  var valueCol = sheet.getRange(2, c.value + 1, nRows, 1).getValues();
  var plCol    = sheet.getRange(2, c.pl    + 1, nRows, 1).getValues();
  var plpctCol = sheet.getRange(2, c.plpct + 1, nRows, 1).getValues();

  for (var r = 0; r < nRows; r++) {
    out.rows++;

    var qty   = pecoNum_(qtyCol[r][0]);
    var avg   = pecoNum_(avgCol[r][0]);
    var price = pecoNum_(priceCol[r][0]);

    if (qty === null) {
      out.skipped++;
      if (force) {
        /* v1.0.0 behavior: blank the four cells on no-position rows. */
        costCol[r] = ['']; valueCol[r] = ['']; plCol[r] = ['']; plpctCol[r] = [''];
      }
      /* default: leave the row's four cells exactly as they are. */
      continue;
    }

    out.positions++;

    var cost  = (avg   !== null) ? pecoRound_(qty * avg,   6) : null;
    var value = (price !== null) ? pecoRound_(qty * price, 6) : null;
    var pl    = (cost !== null && value !== null) ? pecoRound_(value - cost, 6) : null;
    var plpct = (pl !== null && cost !== null && cost !== 0) ? pecoRound_((pl / cost) * 100, 6) : null;

    out.filledCost   += pecoApplyCell_(costCol,  r, cost,  force);
    out.filledValue  += pecoApplyCell_(valueCol, r, value, force);
    out.filledPL     += pecoApplyCell_(plCol,    r, pl,    force);
    out.filledPLpct  += pecoApplyCell_(plpctCol, r, plpct, force);

    if (!force) {
      out.preservedEngine += pecoCountPreserved_(costCol[r][0], cost) +
                             pecoCountPreserved_(valueCol[r][0], value) +
                             pecoCountPreserved_(plCol[r][0], pl) +
                             pecoCountPreserved_(plpctCol[r][0], plpct);
    }
  }

  /* Write only the four derived columns; every other column is untouched. */
  sheet.getRange(2, c.cost  + 1, nRows, 1).setValues(costCol);
  sheet.getRange(2, c.value + 1, nRows, 1).setValues(valueCol);
  sheet.getRange(2, c.pl    + 1, nRows, 1).setValues(plCol);
  sheet.getRange(2, c.plpct + 1, nRows, 1).setValues(plpctCol);

  out.ok = true;
  return out;
}

/* ============================================================================
 * SHARED RESOLUTION + CELL HELPERS
 * ========================================================================== */

/* Resolve the sheet, row count and the seven column indices once, for both the
 * fill and the probe. Returns { ok, sheet, lastRow, nRows, c:{...}, message }.
 * ok=true with nRows=0 means "sheet present, no data rows"; ok=false carries a
 * message ("sheet not found" / "missing column(s)") and no write should occur. */
function pecoResolveSheet_() {
  var res = { ok: false, sheet: null, lastRow: 0, nRows: 0, c: {}, message: '' };

  var ss = SpreadsheetApp.getActiveSpreadsheet();
  var sheet = ss ? ss.getSheetByName(PECO_SHEET_NAME_) : null;
  if (!sheet) { res.message = 'Sheet not found: ' + PECO_SHEET_NAME_; return res; }

  var lastRow = sheet.getLastRow();
  var lastCol = sheet.getLastColumn();
  if (lastRow < 2 || lastCol < 1) { res.ok = true; res.sheet = sheet; res.message = 'No data rows.'; return res; }

  var header = sheet.getRange(1, 1, 1, lastCol).getValues()[0];
  var idx = pecoBuildHeaderIndex_(header);

  var c = {
    qty:   idx[pecoNorm_(PECO_H_QTY_)],
    avg:   idx[pecoNorm_(PECO_H_AVG_)],
    price: idx[pecoNorm_(PECO_H_PRICE_)],
    cost:  idx[pecoNorm_(PECO_H_COST_)],
    value: idx[pecoNorm_(PECO_H_VALUE_)],
    pl:    idx[pecoNorm_(PECO_H_PL_)],
    plpct: idx[pecoNorm_(PECO_H_PLPCT_)]
  };

  var missing = [];
  if (c.qty   === undefined) missing.push(PECO_H_QTY_);
  if (c.avg   === undefined) missing.push(PECO_H_AVG_);
  if (c.price === undefined) missing.push(PECO_H_PRICE_);
  if (c.cost  === undefined) missing.push(PECO_H_COST_);
  if (c.value === undefined) missing.push(PECO_H_VALUE_);
  if (c.pl    === undefined) missing.push(PECO_H_PL_);
  if (c.plpct === undefined) missing.push(PECO_H_PLPCT_);
  if (missing.length) { res.sheet = sheet; res.message = 'Missing column(s): ' + missing.join(', '); return res; }

  res.ok = true;
  res.sheet = sheet;
  res.lastRow = lastRow;
  res.nRows = lastRow - 1;
  res.c = c;
  return res;
}

/* Apply one computed value to a column array entry. Returns 1 if a value was
 * written, else 0. force=true overwrites (writing '' for a null computation);
 * default writes a computed value only into a currently-blank cell. */
function pecoApplyCell_(colArr, r, computed, force) {
  if (force) {
    colArr[r] = [computed === null ? '' : computed];
    return computed === null ? 0 : 1;
  }
  if (computed !== null && pecoIsBlank_(colArr[r][0])) {
    colArr[r] = [computed];
    return 1;
  }
  return 0;
}

/* In default mode, a cell we did NOT write but COULD have computed means the
 * engine already supplied it — count it as preserved. */
function pecoCountPreserved_(existingVal, computed) {
  return (computed !== null && !pecoIsBlank_(existingVal)) ? 1 : 0;
}

/* Probe assessment for one cell. */
function pecoAssessCell_(out, field, existingVal, expected, rowNum) {
  if (!pecoIsBlank_(existingVal)) {
    out.engineFilled[field]++;
    if (expected !== null) {
      var e = pecoNum_(existingVal);
      if (e === null || Math.abs(e - expected) > PECO_MATCH_TOL_) {
        out.mismatch++;
        if (out.mismatchExamples.length < 8) {
          out.mismatchExamples.push('row ' + rowNum + ' ' + field +
            ': sheet=' + String(existingVal) + ' recompute=' + String(expected));
        }
      }
    }
  } else if (expected !== null) {
    out.blankButComputable[field]++;
  }
}

/* Turn the probe tallies into a plain-language go/no-go verdict. */
function pecoVerdict_(out) {
  var ef = out.engineFilled, bc = out.blankButComputable;
  var efTotal = ef.cost + ef.value + ef.pl + ef.plpct;
  var bcTotal = bc.cost + bc.value + bc.pl + bc.plpct;

  if (out.positions === 0) {
    return 'No position rows (numeric Position Qty) found — nothing to assess.';
  }
  if (out.mismatch > 0) {
    return 'DIVERGENCE on ' + out.mismatch + ' cell(s): the engine value differs from a local recompute. ' +
           'Do NOT wire any fill until understood (examples logged); this usually means a units or price mismatch.';
  }
  if (bcTotal === 0 && efTotal > 0) {
    return 'Engine already populates every computable economics cell (no blanks, no divergence). ' +
           'The fill is REDUNDANT here — leave the tail call UNWIRED; the engine (>= v5.85.4) owns these columns.';
  }
  if (bcTotal > 0 && efTotal === 0) {
    return 'The engine left ALL ' + bcTotal + ' computable cell(s) blank, although the inputs are on the row. ' +
           'The compute exists in the engine, so the gap is downstream: check the sync/projection ' +
           '(run_dashboard_sync) and that the DEPLOYED engine carries _compute_position_math. ' +
           'The default non-destructive fill will safely populate only these blanks as a stopgap.';
  }
  return 'Mixed: engine filled ' + efTotal + ' cell(s) and left ' + bcTotal + ' computable cell(s) blank, no divergence. ' +
         'The default fill will populate only the blanks; the partial blanks still suggest a sync/qty-delivery gap worth checking.';
}

/* Read-only logging + toast for the probe. */
function pecoLogCheck_(out) {
  try {
    var ef = out.engineFilled, bc = out.blankButComputable;
    Logger.log('[PECO v' + PECO_VERSION_ + '] CHECK (read-only): ok=' + out.ok +
      ' rows=' + out.rows + ' positions=' + out.positions +
      ' | engineFilled cost/val/pl/pct=' + ef.cost + '/' + ef.value + '/' + ef.pl + '/' + ef.plpct +
      ' | blankButComputable=' + bc.cost + '/' + bc.value + '/' + bc.pl + '/' + bc.plpct +
      ' | mismatch=' + out.mismatch +
      (out.message ? ' | msg=' + out.message : '') +
      '\nVERDICT: ' + out.verdict +
      (out.mismatchExamples.length ? '\n  ' + out.mismatchExamples.join('\n  ') : ''));
  } catch (e) {}
  try { SpreadsheetApp.getActive().toast(out.verdict, 'PECO economics check', 10); } catch (e2) {}
}

/* ============================================================================
 * PURE HELPERS (carried verbatim from v1.0.0)
 * ========================================================================== */

function pecoBuildHeaderIndex_(headerRow) {
  var map = {};
  for (var i = 0; i < headerRow.length; i++) {
    var key = pecoNorm_(headerRow[i]);
    if (key && map[key] === undefined) map[key] = i;
  }
  return map;
}

function pecoNorm_(text) {
  if (text === null || text === undefined) return '';
  var s = String(text);
  s = s.replace(/[\u200B\u200C\u200D\uFEFF]/g, '');
  s = s.replace(/[\s\u00A0]+/g, ' ');
  return s.trim().toLowerCase();
}

function pecoNum_(v) {
  if (v === null || v === undefined || v === '') return null;
  if (typeof v === 'number') return isFinite(v) ? v : null;
  var s = String(v).trim().replace(/,/g, '');
  if (s === '') return null;
  var n = Number(s);
  return isFinite(n) ? n : null;
}

function pecoRound_(n, dp) {
  var f = Math.pow(10, dp || 0);
  return Math.round(n * f) / f;
}

/* Blank test used by the non-destructive fill and the probe. */
function pecoIsBlank_(v) {
  if (v === null || v === undefined) return true;
  if (typeof v === 'number') return false;
  return String(v).replace(/^\s+|\s+$/g, '') === '';
}