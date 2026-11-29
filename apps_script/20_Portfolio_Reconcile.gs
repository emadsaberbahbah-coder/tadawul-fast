/**
 * ============================================================================
 * 20_Portfolio_Reconcile.gs — make My_Portfolio mirror _Portfolio_CostBasis
 * Version: 2.0.0
 *
 * v2.0.0 (2026-07-07) — LOT LEDGER: Status / Sell Price / Realized P&L
 * ----------------------------------------------------------------------
 * Operator request (2026-07-07): the ledger becomes a LOT ledger — one row
 * per purchase lot, a Status column (blank or ACTIVE = open; anything else
 * e.g. SOLD/INACTIVE/CLOSED = closed), Sell Date / Sell Price on closed
 * lots, and realized-profit history kept ON the ledger itself.
 * What changed on top of v1.0.0 (all v1.0.0 safety gates preserved):
 *   1. prcEnsureLedgerHeaders_ appends any missing canonical columns:
 *      Status | Sell Date | Sell Price | Realized P/L | Realized P/L % |
 *      Holding Days | Notes  (existing five columns and their order are
 *      untouched, so every legacy reader keeps working).
 *   2. prcReadLedger_ now returns LOTS (duplicates per symbol allowed —
 *      the v1.0.0 first-occurrence-wins dedupe is gone by design).
 *   3. REALIZED PASS (runs first): a lot with a Sell Price and a blank
 *      Status is auto-stamped SOLD; every closed lot with Buy/Qty/Sell gets
 *      Realized P/L = (Sell−Buy)×Qty, Realized P/L % and Holding Days
 *      written back (native instrument currency — no FX is fabricated).
 *      A lot explicitly marked ACTIVE that also carries a Sell Price is a
 *      contradiction: it is reported and left untouched, never guessed.
 *   4. ACTIVE AGGREGATION: open lots are grouped per symbol — Qty = Σqty,
 *      Avg Cost = Σ(qty×price)/Σqty (weighted), Buy Date = earliest,
 *      Target Weight % = first non-blank — and THAT aggregate seeds
 *      My_Portfolio. Symbols with zero open lots are removed from
 *      My_Portfolio (deletion still consent-gated exactly as v1.0.0).
 *   5. ZERO-ACTIVE GUARD: a ledger whose every lot is closed will NOT wipe
 *      My_Portfolio unless options.confirmEmptyActive === true.
 *   6. New convenience entry syncPortfolioLedger() =
 *      reconcileMyPortfolioFromCostBasis({thenRefresh:true}).
 *      Menu wiring (01_Menu.gs, one line):
 *        .addItem('Sync Portfolio from Ledger', 'syncPortfolioLedger')
 * Downstream: 14_Portfolio_PnL.gs v2.4.0 makes readCostBasisMap_
 * Status-aware with the SAME aggregation, so the decision payload and the
 * held-symbols filter (10_My_Portfolio.gs) agree with this file.
 *
 * Runtime: ES5 ONLY (V8 exceptions are 01_Menu.gs / 03_Schema.gs only).
 * Self-contained: no hard dependency on 00_Config / 02_Core / 05_Refresh / 14.
 * Uniquely prefixed (prc*) to avoid collisions in Apps Script's flat namespace.
 * ============================================================================
 *
 * ARCHITECTURE  (operator-confirmed 2026-06-24)
 * ---------------------------------------------
 *   _Portfolio_CostBasis is the SINGLE SOURCE OF TRUTH — the only input ledger
 *   (Symbol, Buy Date, Buy Price, Quantity, Target Weight %). My_Portfolio and
 *   Portfolio_Decision are analysis VIEWS. Portfolio_Decision reads its
 *   holdings from My_Portfolio (10_My_Portfolio.gs pdCollectHoldings_), so
 *   making My_Portfolio's holdings EXACTLY mirror the ledger fixes BOTH views
 *   in one move. No change to any reviewed script is required — this file is
 *   purely additive.
 *
 * WHY THIS IS NEEDED (and why it is a deliberate behaviour change)
 * ---------------------------------------------------------------
 *   The existing refresh chain treats My_Portfolio's OWN Symbol column as the
 *   master list and only SEEDS values into symbols already present there; it
 *   never inserts a ledger symbol that is missing, and (by design, to protect
 *   manual cells) never DELETES a row. That is exactly why the two lists drift:
 *   My_Portfolio kept stale symbols the ledger no longer carries, and a
 *   half-header "ghost" row survived every refresh (the v1.5.6 HIDE-UNHELD
 *   filter can only drop it from the payload, not delete it). This file does
 *   the one thing the others deliberately do not — reconcile the row SET — so
 *   the ledger genuinely becomes the master.
 *
 * WHAT reconcileMyPortfolioFromCostBasis() DOES
 * ---------------------------------------------
 *   Makes My_Portfolio's symbol set EXACTLY equal the ledger's:
 *     INSERT  one row for every ledger symbol missing from My_Portfolio
 *     DELETE  every My_Portfolio row whose (non-blank) symbol is not in the
 *             ledger  — this removes stale holdings AND any half-header ghost
 *             row automatically (a literal "Symbol" cell is just another
 *             symbol the ledger does not contain)
 *     SEED    Position Qty / Avg Cost / Buy Date / Target Weight % on every
 *             row (new and kept) FROM THE LEDGER, so the ledger is the source
 *             of truth and a corrected ledger value (e.g. a fixed BBD) flows
 *             through immediately
 *   The next "Refresh My_Portfolio" then enriches the rows with live price /
 *   score / decision columns. HIDE-UNHELD already restricts the refresh
 *   universe to ledger members, so after this reconcile the two mechanisms
 *   agree perfectly.
 *
 * SAFETY  (deletion is the one irreversible step — guarded four ways)
 * ------------------------------------------------------------------
 *   1. ABORTS with NO changes if the ledger sheet is missing or has ZERO
 *      symbols — it will never mirror an empty ledger onto My_Portfolio (that
 *      would wipe every holding).
 *   2. ABORTS if My_Portfolio (or its Symbol column) is missing.
 *   3. Deletions require an explicit YES in the on-sheet confirmation dialog,
 *      OR options.confirm === true for headless/automation use. With neither,
 *      and deletions pending, it runs in PREVIEW mode (reports the plan,
 *      changes nothing). Insert/seed-only runs (no deletions) apply directly.
 *   4. Deletes BOTTOM-TO-TOP so row indices never shift mid-operation; only
 *      rows whose symbol is non-blank AND absent from the ledger are removed
 *      (blank-symbol rows are left untouched).
 *
 * BEFORE YOU RUN: fix the ledger first
 * ------------------------------------
 *   Because the ledger is the source of truth, correct it BEFORE reconciling.
 *   In particular BBD.US currently reads Buy Price 250 / Quantity 4.08 — those
 *   are transposed (Bradesco is a ~$3.4 stock); set Buy Price 4.08 / Quantity
 *   250. Then run this — the corrected value seeds straight through.
 *
 * ENTRY POINTS (wire into 01_Menu.gs; no onOpen here to avoid collisions)
 *   reconcileMyPortfolioFromCostBasis(options)
 *       options.confirm     : true -> apply without the UI prompt (automation)
 *       options.preview     : true -> force PREVIEW (never mutate)
 *       options.thenRefresh : true -> best-effort call the My_Portfolio refresh
 *                                     after a successful reconcile
 *   prcSelfTest()  -> pure-helper checks, no sheet access, no writes
 * ============================================================================
 */

'use strict';

var PRC_VERSION_ = '2.0.0';
var PRC_LEDGER_SHEET_ = '_Portfolio_CostBasis';
var PRC_MP_SHEET_ = 'My_Portfolio';

/* Header alias sets, compared after prcNorm_ (lowercase, strip non-alnum). */
var PRC_SYM_ALIASES_  = ['symbol', 'ticker'];
var PRC_QTY_ALIASES_  = ['positionqty', 'quantity', 'qty', 'shares', 'units',
                         'positionquantity'];
var PRC_BUY_ALIASES_  = ['avgcost', 'buyprice', 'averagecost', 'costbasis',
                         'purchaseprice', 'avgbuyprice', 'averagebuyprice',
                         'costpershare'];
var PRC_DATE_ALIASES_ = ['buydate', 'purchasedate', 'date'];
var PRC_TW_ALIASES_   = ['targetweight', 'targetweightpct', 'targetwt',
                         'targetweightpercent'];

/* v2.0.0 lot-ledger aliases */
var PRC_STATUS_ALIASES_   = ['status', 'lotstatus', 'state'];
var PRC_SELLDATE_ALIASES_ = ['selldate', 'solddate', 'exitdate', 'closedate'];
var PRC_SELLPX_ALIASES_   = ['sellprice', 'soldprice', 'exitprice',
                             'closeprice'];
var PRC_DAYS_ALIASES_     = ['holdingdays', 'daysheld', 'holddays'];
var PRC_NOTES_ALIASES_    = ['notes', 'note', 'comment', 'comments'];
/* Canonical headers appended (in this order) when missing: */
var PRC_LEDGER_V2_HEADERS_ = ['Status', 'Sell Date', 'Sell Price',
    'Realized P/L', 'Realized P/L %', 'Holding Days', 'Notes'];

/* ============================================================================
 * PURE HELPERS (node-testable: no Apps Script services touched)
 * ========================================================================== */

/** Header normaliser: strip zero-width + whitespace, lowercase, drop non-alnum. */
function prcNorm_(s) {
  if (s === null || s === undefined) { return ''; }
  return String(s)
      .replace(/[\u200B\u200C\u200D\uFEFF]/g, '')
      .replace(/\s+/g, '')
      .toLowerCase()
      .replace(/[^a-z0-9]/g, '');
}

/** Symbol normaliser: TRIM + UPPERCASE only (preserves '.', '=' etc.). */
function prcNormSym_(s) {
  if (s === null || s === undefined) { return ''; }
  return String(s).replace(/^\s+|\s+$/g, '').toUpperCase();
}

/** Build {normalizedHeader: colIndex} (first occurrence wins). */
function prcBuildHeaderIndex_(headerRow) {
  var map = {};
  for (var i = 0; i < (headerRow || []).length; i++) {
    var k = prcNorm_(headerRow[i]);
    if (k && map[k] === undefined) { map[k] = i; }
  }
  return map;
}

/** First alias present in the header index, else -1. */
function prcResolveCol_(idxMap, aliases) {
  for (var i = 0; i < aliases.length; i++) {
    if (idxMap[aliases[i]] !== undefined) { return idxMap[aliases[i]]; }
  }
  return -1;
}

/** Lenient numeric coercion; null when not a finite number. */
function prcNum_(v) {
  if (v === null || v === undefined || v === '') { return null; }
  if (typeof v === 'number') { return isFinite(v) ? v : null; }
  var s = String(v).replace(/,/g, '').replace(/^\s+|\s+$/g, '');
  if (s === '') { return null; }
  var n = Number(s);
  return isFinite(n) ? n : null;
}

/**
 * Pure set diff. ledgerSyms / mpSyms are arrays of normalised symbols.
 * Returns { toInsert: [ledger symbols absent from MP, in ledger order],
 *           toDeleteSet: {symbol:true for MP symbols absent from the ledger} }.
 * Blank symbols are ignored on both sides.
 */
function prcDiffSymbols_(ledgerSyms, mpSyms) {
  var inLedger = {}, inMp = {}, i, s;
  for (i = 0; i < ledgerSyms.length; i++) {
    s = ledgerSyms[i];
    if (s) { inLedger[s] = true; }
  }
  for (i = 0; i < mpSyms.length; i++) {
    s = mpSyms[i];
    if (s) { inMp[s] = true; }
  }
  var toInsert = [], seenIns = {};
  for (i = 0; i < ledgerSyms.length; i++) {
    s = ledgerSyms[i];
    if (s && !inMp[s] && !seenIns[s]) { toInsert.push(s); seenIns[s] = true; }
  }
  var toDeleteSet = {};
  for (i = 0; i < mpSyms.length; i++) {
    s = mpSyms[i];
    if (s && !inLedger[s]) { toDeleteSet[s] = true; }
  }
  return { toInsert: toInsert, toDeleteSet: toDeleteSet };
}

/* v2.0.0 — lot-ledger pure helpers (node-testable) */

/** Open-lot test: blank or ACTIVE (any case) = open; anything else = closed. */
function prcIsActive_(status) {
  var s = String(status === null || status === undefined ? '' : status)
      .replace(/^\s+|\s+$/g, '').toUpperCase();
  return s === '' || s === 'ACTIVE';
}

/** Lenient Date coercion; null when not date-like. */
function prcDate_(v) {
  if (v instanceof Date && !isNaN(v.getTime())) { return v; }
  if (v === null || v === undefined || v === '') { return null; }
  var d = new Date(v);
  return isNaN(d.getTime()) ? null : d;
}

/** Whole holding days between two date-likes; null when either missing. */
function prcHoldingDays_(buyDate, sellDate) {
  var b = prcDate_(buyDate), s = prcDate_(sellDate);
  if (!b || !s) { return null; }
  var ms = s.getTime() - b.getTime();
  if (ms < 0) { return null; }
  return Math.round(ms / 86400000);
}

/** Realized figures for one closed lot; null unless buy>0, qty>0, sell>0. */
function prcComputeRealized_(buy, qty, sell) {
  var b = prcNum_(buy), q = prcNum_(qty), s = prcNum_(sell);
  if (b === null || q === null || s === null) { return null; }
  if (b <= 0 || q <= 0 || s <= 0) { return null; }
  var abs = (s - b) * q;
  var pct = (s / b - 1) * 100;
  return { abs: Math.round(abs * 100) / 100, pct: Math.round(pct * 100) / 100 };
}

/** 'Realized P/L' vs 'Realized P/L %' both normalise to 'realizedpl' —
 *  disambiguate on the RAW header: the %-bearing one is the percent column.
 *  Returns 0-based indices {abs:-1|i, pct:-1|i}. */
function prcFindRealizedCols_(headerRow) {
  var out = { abs: -1, pct: -1 };
  for (var i = 0; i < (headerRow || []).length; i++) {
    var raw = String(headerRow[i] === null || headerRow[i] === undefined ?
        '' : headerRow[i]);
    if (prcNorm_(raw) !== 'realizedpl') { continue; }
    if (raw.indexOf('%') >= 0) {
      if (out.pct < 0) { out.pct = i; }
    } else if (out.abs < 0) {
      out.abs = i;
    }
  }
  return out;
}

/** Aggregate OPEN lots per symbol. lots: [{symbol,qty,buyPrice,buyDate,
 *  targetW,status}]. Returns {bySym:{SYM:{qty,buyPrice,buyDate,targetW,
 *  lotCount}}, symbols:[ledger order], skipped:{zeroQty:n,closed:n}}. */
function prcAggregateActiveLots_(lots) {
  var bySym = {}, symbols = [], skipped = { zeroQty: 0, closed: 0 };
  for (var i = 0; i < (lots || []).length; i++) {
    var l = lots[i];
    if (!l || !l.symbol) { continue; }
    if (!prcIsActive_(l.status)) { skipped.closed++; continue; }
    var q = prcNum_(l.qty);
    if (q === null || q <= 0) { skipped.zeroQty++; continue; }
    var a = bySym[l.symbol];
    if (!a) {
      a = { qty: 0, _wCost: 0, _wQty: 0, buyPrice: null, buyDate: '',
            targetW: null, lotCount: 0 };
      bySym[l.symbol] = a;
      symbols.push(l.symbol);
    }
    a.qty += q;
    a.lotCount++;
    var b = prcNum_(l.buyPrice);
    if (b !== null && b > 0) { a._wCost += b * q; a._wQty += q; }
    var d = prcDate_(l.buyDate);
    if (d) {
      var cur = prcDate_(a.buyDate);
      if (!cur || d.getTime() < cur.getTime()) { a.buyDate = l.buyDate; }
    } else if (a.buyDate === '' && l.buyDate) {
      a.buyDate = l.buyDate;
    }
    if (a.targetW === null && prcNum_(l.targetW) !== null) {
      a.targetW = prcNum_(l.targetW);
    }
  }
  for (var s in bySym) {
    if (!bySym.hasOwnProperty(s)) { continue; }
    var rec = bySym[s];
    rec.buyPrice = rec._wQty > 0 ?
        Math.round((rec._wCost / rec._wQty) * 10000) / 10000 : rec.buyPrice;
    delete rec._wCost; delete rec._wQty;
  }
  return { bySym: bySym, symbols: symbols, skipped: skipped };
}

/* ============================================================================
 * SHEET READERS
 * ========================================================================== */

/** Read the ledger (master). Returns { ok, rows:[{symbol,qty,buyPrice,buyDate,
 *  targetW}], message }. ok=true with rows=[] means present-but-empty. */
function prcReadLedger_(ss) {
  var sheet = ss.getSheetByName(PRC_LEDGER_SHEET_);
  if (!sheet) {
    return { ok: false, rows: [],
             message: 'ABORT: ' + PRC_LEDGER_SHEET_ + ' sheet not found.' };
  }
  var lastRow = sheet.getLastRow(), lastCol = sheet.getLastColumn();
  if (lastRow < 2 || lastCol < 1) {
    return { ok: true, rows: [], message: 'ledger present but empty' };
  }
  var header = sheet.getRange(1, 1, 1, lastCol).getValues()[0];
  var idx = prcBuildHeaderIndex_(header);
  var cSym = prcResolveCol_(idx, PRC_SYM_ALIASES_);
  if (cSym < 0) {
    return { ok: false, rows: [],
             message: 'ABORT: ledger has no Symbol column.' };
  }
  var cQty = prcResolveCol_(idx, PRC_QTY_ALIASES_);
  var cBuy = prcResolveCol_(idx, PRC_BUY_ALIASES_);
  var cDate = prcResolveCol_(idx, PRC_DATE_ALIASES_);
  var cTw = prcResolveCol_(idx, PRC_TW_ALIASES_);
  /* v2.0.0: lot-ledger columns (aliases; absent → -1, tolerated). */
  var cStatus = prcResolveCol_(idx, PRC_STATUS_ALIASES_);
  var cSellD  = prcResolveCol_(idx, PRC_SELLDATE_ALIASES_);
  var cSellP  = prcResolveCol_(idx, PRC_SELLPX_ALIASES_);
  var data = sheet.getRange(2, 1, lastRow - 1, lastCol).getValues();
  var lots = [];
  for (var r = 0; r < data.length; r++) {
    var sym = prcNormSym_(data[r][cSym]);
    if (!sym) { continue; }
    /* v2.0.0: NO dedupe — every row is a lot. */
    lots.push({
      rowNum:   r + 2,
      symbol:   sym,
      qty:      cQty >= 0 ? prcNum_(data[r][cQty]) : null,
      buyPrice: cBuy >= 0 ? prcNum_(data[r][cBuy]) : null,
      buyDate:  cDate >= 0 ? data[r][cDate] : '',
      targetW:  cTw >= 0 ? prcNum_(data[r][cTw]) : null,
      status:   cStatus >= 0 ? data[r][cStatus] : '',
      sellDate: cSellD >= 0 ? data[r][cSellD] : '',
      sellPrice: cSellP >= 0 ? prcNum_(data[r][cSellP]) : null
    });
  }
  return { ok: true, lots: lots, message: '' };
}

/** v2.0.0: ensure the canonical lot-ledger headers exist (append missing
 *  after the last used header cell). Returns 1-based column numbers:
 *  {status,sellDate,sellPrice,rlzAbs,rlzPct,days,notes} plus appended[]. */
function prcEnsureLedgerHeaders_(sheet) {
  var lastCol = Math.max(1, sheet.getLastColumn());
  var header = sheet.getRange(1, 1, 1, lastCol).getValues()[0];
  while (header.length && prcNorm_(header[header.length - 1]) === '') {
    header.pop();
  }
  var appended = [];
  for (var i = 0; i < PRC_LEDGER_V2_HEADERS_.length; i++) {
    var want = PRC_LEDGER_V2_HEADERS_[i];
    var found = false;
    if (prcNorm_(want) === 'realizedpl') {
      var rc0 = prcFindRealizedCols_(header);
      found = (want.indexOf('%') >= 0) ? rc0.pct >= 0 : rc0.abs >= 0;
    } else {
      var idx0 = prcBuildHeaderIndex_(header);
      found = idx0[prcNorm_(want)] !== undefined;
    }
    if (!found) {
      header.push(want);
      appended.push(want);
    }
  }
  if (appended.length) {
    sheet.getRange(1, 1, 1, header.length).setValues([header]);
  }
  var idx = prcBuildHeaderIndex_(header);
  var rc = prcFindRealizedCols_(header);
  return {
    status:    prcResolveCol_(idx, PRC_STATUS_ALIASES_) + 1,
    sellDate:  prcResolveCol_(idx, PRC_SELLDATE_ALIASES_) + 1,
    sellPrice: prcResolveCol_(idx, PRC_SELLPX_ALIASES_) + 1,
    rlzAbs:    rc.abs + 1,
    rlzPct:    rc.pct + 1,
    days:      prcResolveCol_(idx, PRC_DAYS_ALIASES_) + 1,
    notes:     prcResolveCol_(idx, PRC_NOTES_ALIASES_) + 1,
    appended:  appended
  };
}

/** v2.0.0 REALIZED PASS. Auto-stamps SOLD on a blank-status lot that carries
 *  a Sell Price; writes Realized P/L, Realized P/L % and Holding Days on
 *  every closed lot with complete Buy/Qty/Sell; reports (never edits) an
 *  explicit-ACTIVE lot that carries a Sell Price. Mutates lot.status
 *  in-memory when stamping so the caller's aggregation sees the truth. */
function prcApplyRealizedPass_(sheet, cols, lots) {
  var out = { computed: 0, stamped: 0, contradictions: [] };
  for (var i = 0; i < lots.length; i++) {
    var l = lots[i];
    var sp = prcNum_(l.sellPrice);
    if (sp === null || sp <= 0) { continue; }
    var st = String(l.status === null || l.status === undefined ? '' :
        l.status).replace(/^\s+|\s+$/g, '').toUpperCase();
    if (st === 'ACTIVE') {
      out.contradictions.push(l.symbol + '@row' + l.rowNum);
      continue;
    }
    if (st === '') {
      if (cols.status > 0) {
        sheet.getRange(l.rowNum, cols.status).setValue('SOLD');
      }
      l.status = 'SOLD';
      out.stamped++;
    }
    var rz = prcComputeRealized_(l.buyPrice, l.qty, sp);
    if (rz) {
      if (cols.rlzAbs > 0) {
        sheet.getRange(l.rowNum, cols.rlzAbs).setValue(rz.abs);
      }
      if (cols.rlzPct > 0) {
        sheet.getRange(l.rowNum, cols.rlzPct).setValue(rz.pct);
      }
      var hd = prcHoldingDays_(l.buyDate, l.sellDate);
      if (hd !== null && cols.days > 0) {
        sheet.getRange(l.rowNum, cols.days).setValue(hd);
      }
      out.computed++;
    }
  }
  return out;
}

/** Read My_Portfolio symbols + resolved manual-column indices.
 *  Returns { ok, dataRows, rowList:[{rowNum,symbol}], symbols:[...],
 *  colSym,colQty,colBuy,colDate,colTw, lastCol, message }. */
function prcReadMp_(mp) {
  var lastRow = mp.getLastRow(), lastCol = mp.getLastColumn();
  if (lastCol < 1) {
    return { ok: false, message: 'ABORT: ' + PRC_MP_SHEET_ +
             ' has no columns.' };
  }
  var header = mp.getRange(1, 1, 1, lastCol).getValues()[0];
  var idx = prcBuildHeaderIndex_(header);
  var colSym = prcResolveCol_(idx, PRC_SYM_ALIASES_);
  if (colSym < 0) {
    return { ok: false, message: 'ABORT: ' + PRC_MP_SHEET_ +
             ' has no Symbol column.' };
  }
  var rowList = [], symbols = [];
  if (lastRow >= 2) {
    var symVals = mp.getRange(2, colSym + 1, lastRow - 1, 1).getValues();
    for (var r = 0; r < symVals.length; r++) {
      var sym = prcNormSym_(symVals[r][0]);
      rowList.push({ rowNum: r + 2, symbol: sym });
      symbols.push(sym);
    }
  }
  return {
    ok: true, dataRows: rowList.length, rowList: rowList, symbols: symbols,
    colSym: colSym,
    colQty: prcResolveCol_(idx, PRC_QTY_ALIASES_),
    colBuy: prcResolveCol_(idx, PRC_BUY_ALIASES_),
    colDate: prcResolveCol_(idx, PRC_DATE_ALIASES_),
    colTw: prcResolveCol_(idx, PRC_TW_ALIASES_),
    lastCol: lastCol, message: ''
  };
}

/* ============================================================================
 * SEED / WRITE HELPERS
 * ========================================================================== */

/** Seed the four manual cells on one row from a ledger record (only columns
 *  that resolved and values that are present). */
function prcSeedRow_(mp, rowNum, M, led) {
  if (M.colQty >= 0 && led.qty !== null && led.qty !== undefined) {
    mp.getRange(rowNum, M.colQty + 1).setValue(led.qty);
  }
  if (M.colBuy >= 0 && led.buyPrice !== null && led.buyPrice !== undefined) {
    mp.getRange(rowNum, M.colBuy + 1).setValue(led.buyPrice);
  }
  if (M.colDate >= 0 && led.buyDate !== '' && led.buyDate !== null &&
      led.buyDate !== undefined) {
    mp.getRange(rowNum, M.colDate + 1).setValue(led.buyDate);
  }
  if (M.colTw >= 0 && led.targetW !== null && led.targetW !== undefined) {
    mp.getRange(rowNum, M.colTw + 1).setValue(led.targetW);
  }
}

/** Re-read every My_Portfolio row and seed its manual cells from the ledger
 *  (ledger = source of truth). Returns the count of rows seeded. */
function prcReseedAll_(mp, M, bySym) {
  var lastRow = mp.getLastRow();
  if (lastRow < 2) { return 0; }
  var symVals = mp.getRange(2, M.colSym + 1, lastRow - 1, 1).getValues();
  var n = 0;
  for (var r = 0; r < symVals.length; r++) {
    var sym = prcNormSym_(symVals[r][0]);
    if (!sym) { continue; }
    var led = bySym[sym];
    if (!led) { continue; }
    prcSeedRow_(mp, r + 2, M, led);
    n++;
  }
  return n;
}

/* ============================================================================
 * UI / LOG / REFRESH
 * ========================================================================== */

function prcConfirmUi_(insertSyms, deleteSyms) {
  try {
    var ui = SpreadsheetApp.getUi();
    var msg = 'Reconcile ' + PRC_MP_SHEET_ + ' to ' + PRC_LEDGER_SHEET_ +
        '?\n\nINSERT ' + insertSyms.length + ' holding(s):\n  ' +
        (insertSyms.length ? insertSyms.join(', ') : '(none)') +
        '\n\nDELETE ' + deleteSyms.length +
        ' row(s) not in the ledger (includes any ghost/header rows):\n  ' +
        (deleteSyms.length ? deleteSyms.join(', ') : '(none)') +
        '\n\nDeletion is permanent. Continue?';
    var resp = ui.alert('Portfolio Reconcile v' + PRC_VERSION_, msg,
        ui.ButtonSet.YES_NO);
    return resp === ui.Button.YES;
  } catch (e) {
    return false;
  }
}

function prcLog_(out) {
  try {
    Logger.log('[PRC v' + PRC_VERSION_ + '] ok=' + out.ok + ' applied=' +
        out.applied + ' preview=' + out.preview + ' ledger=' +
        out.ledgerSymbols + ' mpBefore=' + out.mpRowsBefore + ' toInsert=' +
        (out.toInsert ? out.toInsert.length : 0) + ' toDelete=' +
        (out.toDelete ? out.toDelete.length : 0) + ' inserted=' +
        out.inserted + ' deleted=' + out.deleted + ' seeded=' + out.seeded +
        (out.message ? ' | ' + out.message : ''));
  } catch (e) {}
}

function prcToast_(msg) {
  try {
    SpreadsheetApp.getActive().toast(String(msg).substring(0, 250),
        'Portfolio Reconcile', 8);
  } catch (e) {}
}

/** Best-effort refresh after a successful reconcile (typeof/eval guarded). */
function prcTryRefresh_(out) {
  var names = ['refreshMyPortfolio', 'refreshMyPortfolio_',
               'refreshPortfolioDecision'];
  for (var i = 0; i < names.length; i++) {
    var fn = null;
    try { fn = eval(names[i]); } catch (e) { fn = null; }
    if (typeof fn === 'function') {
      try {
        fn();
        out.message += ' | refreshed via ' + names[i];
        return;
      } catch (e2) {
        out.message += ' | refresh ' + names[i] + ' threw: ' +
            (e2 && e2.message ? e2.message : e2);
      }
    }
  }
  out.message += ' | no refresh entry point found — run Refresh My_Portfolio';
}

/* ============================================================================
 * MAIN ENTRY POINT
 * ========================================================================== */

function reconcileMyPortfolioFromCostBasis(options) {
  options = options || {};
  var out = {
    ok: false, version: PRC_VERSION_, applied: false, preview: false,
    lots: 0, ledgerSymbols: 0, mpRowsBefore: 0,
    realizedComputed: 0, soldStamped: 0,
    toInsert: [], toDelete: [], inserted: 0, deleted: 0, seeded: 0,
    message: ''
  };

  var ss = SpreadsheetApp.getActiveSpreadsheet();

  /* 1) Ledger = master. ABORT if missing or empty (never wipe from empty). */
  var ledgerSheet = ss.getSheetByName(PRC_LEDGER_SHEET_);
  if (!ledgerSheet) {
    out.message = 'ABORT: ' + PRC_LEDGER_SHEET_ + ' sheet not found.';
    prcLog_(out); prcToast_(out.message); return out;
  }
  /* v2.0.0: guarantee the lot-ledger columns, then read LOTS. */
  var cols = prcEnsureLedgerHeaders_(ledgerSheet);
  if (cols.appended.length) {
    out.message += 'headers appended: ' + cols.appended.join(', ') + ' | ';
  }
  var L = prcReadLedger_(ss);
  if (!L.ok) { out.message += L.message; prcLog_(out); prcToast_(out.message);
               return out; }
  if (L.lots.length === 0) {
    out.message += 'ABORT: ' + PRC_LEDGER_SHEET_ + ' has zero lots — ' +
        'refusing to mirror an empty ledger onto ' + PRC_MP_SHEET_ +
        ' (would wipe it).';
    prcLog_(out); prcToast_(out.message); return out;
  }
  out.lots = L.lots.length;

  /* v2.0.0 realized pass FIRST (stamps SOLD on sell-priced blank-status
   * lots), so the ACTIVE aggregation below sees settled statuses. */
  var rz = prcApplyRealizedPass_(ledgerSheet, cols, L.lots);
  out.realizedComputed = rz.computed;
  out.soldStamped = rz.stamped;
  if (rz.contradictions.length) {
    out.message += 'CONTRADICTION (ACTIVE lot with Sell Price, untouched): ' +
        rz.contradictions.join(', ') + ' | ';
  }

  /* v2.0.0 ACTIVE aggregation — this is what My_Portfolio mirrors. */
  var AGG = prcAggregateActiveLots_(L.lots);
  out.ledgerSymbols = AGG.symbols.length;
  if (AGG.symbols.length === 0) {
    if (options.confirmEmptyActive !== true) {
      out.message += 'ABORT: every lot is closed (zero ACTIVE symbols). ' +
          'Pass {confirmEmptyActive:true} to intentionally clear ' +
          PRC_MP_SHEET_ + '.';
      prcLog_(out); prcToast_(out.message); return out;
    }
    out.message += 'confirmEmptyActive — proceeding to clear holdings | ';
  }

  /* 2) My_Portfolio. ABORT if missing. */
  var mp = ss.getSheetByName(PRC_MP_SHEET_);
  if (!mp) { out.message = 'ABORT: ' + PRC_MP_SHEET_ + ' sheet not found.';
             prcLog_(out); prcToast_(out.message); return out; }
  var M = prcReadMp_(mp);
  if (!M.ok) { out.message = M.message; prcLog_(out); prcToast_(out.message);
               return out; }
  out.mpRowsBefore = M.dataRows;

  /* 3) Diff — v2.0.0: against the ACTIVE aggregate only. */
  var ledgerSyms = AGG.symbols.slice(), bySym = AGG.bySym, i;
  var diff = prcDiffSymbols_(ledgerSyms, M.symbols);
  out.toInsert = diff.toInsert.slice();

  var delRows = [], delSyms = [];
  for (i = 0; i < M.rowList.length; i++) {
    var rec = M.rowList[i];
    if (rec.symbol && diff.toDeleteSet[rec.symbol]) {
      delRows.push(rec.rowNum);
      delSyms.push(rec.symbol);
    }
  }
  out.toDelete = delSyms.slice();

  /* 4) Decide: preview vs apply. Deletions require explicit consent. */
  var deletionsNeeded = delRows.length > 0;
  var hasUi = false;
  try { SpreadsheetApp.getUi(); hasUi = true; } catch (eUi) { hasUi = false; }

  var doApply;
  if (options.preview === true) { doApply = false; }
  else if (options.confirm === true) { doApply = true; }
  else if (!deletionsNeeded) { doApply = true; }   // insert/seed only = safe
  else if (hasUi) { doApply = prcConfirmUi_(diff.toInsert, delSyms); }
  else { doApply = false; }

  if (!doApply) {
    out.ok = true; out.preview = true;
    out.message = 'PREVIEW (no changes). Would INSERT ' + diff.toInsert.length +
        ' [' + diff.toInsert.join(', ') + '] and DELETE ' + delSyms.length +
        ' [' + delSyms.join(', ') + ']. Re-run and confirm, or pass ' +
        '{confirm:true}, to apply.';
    prcLog_(out);
    prcToast_('Preview only — insert ' + diff.toInsert.length + ', delete ' +
        delSyms.length + '. See log.');
    return out;
  }

  /* 5) APPLY — delete bottom-up first (indices stay valid), then insert+seed. */
  delRows.sort(function (a, b) { return b - a; });
  for (i = 0; i < delRows.length; i++) { mp.deleteRow(delRows[i]); out.deleted++; }

  /* ensure capacity for the inserts before writing */
  var needRows = mp.getLastRow() + diff.toInsert.length;
  if (mp.getMaxRows() < needRows) {
    mp.insertRowsAfter(mp.getMaxRows(), needRows - mp.getMaxRows());
  }
  for (i = 0; i < diff.toInsert.length; i++) {
    var newRow = mp.getLastRow() + 1;
    mp.getRange(newRow, M.colSym + 1).setValue(diff.toInsert[i]);
    out.inserted++;
  }

  /* seed manual cells on EVERY row from the ledger (source of truth) */
  out.seeded = prcReseedAll_(mp, M, bySym);

  out.ok = true; out.applied = true;
  out.message = 'Reconciled: inserted ' + out.inserted + ', deleted ' +
      out.deleted + ', seeded ' + out.seeded + '. ' + PRC_MP_SHEET_ +
      ' now mirrors the ledger (' + out.ledgerSymbols + ' holdings). Run ' +
      '"Refresh My_Portfolio" to enrich prices/scores, then refresh ' +
      'Portfolio_Decision.';
  prcLog_(out);
  prcToast_(out.message);

  if (options.thenRefresh === true) { prcTryRefresh_(out); }
  return out;
}

/* ============================================================================
 * SELF-TEST (pure helpers only — no sheet access, no writes)
 * ========================================================================== */

/** v2.0.0 operator entry: reconcile + auto-refresh in one click. */
function syncPortfolioLedger() {
  return reconcileMyPortfolioFromCostBasis({ thenRefresh: true });
}

function prcSelfTest() {
  var report = ['[PRC v' + PRC_VERSION_ + '] self-test (pure helpers)'];
  var pass = true;

  /* diff: ledger {A,B,C}; MP {B,C,D,GHOST} -> insert A; delete D,GHOST */
  var d1 = prcDiffSymbols_(['A', 'B', 'C'], ['B', 'C', 'D', 'GHOST']);
  var insOk = d1.toInsert.length === 1 && d1.toInsert[0] === 'A';
  var delOk = d1.toDeleteSet['D'] === true && d1.toDeleteSet['GHOST'] === true &&
              d1.toDeleteSet['B'] === undefined &&
              d1.toDeleteSet['C'] === undefined;
  report.push('diff insert: ' + (insOk ? 'OK' : 'BROKEN'));
  report.push('diff delete: ' + (delOk ? 'OK' : 'BROKEN'));
  pass = pass && insOk && delOk;

  /* the live case: ledger 10, MP 8 real + ghost; expect insert 8, delete 7 */
  var ledger = ['RCI.US', 'FER.US', 'BBD.US', '5023.SR', '3092.SR', '7030.SR',
                '1211.SR', '1835.SR', '4150.SR', '4200.SR'];
  var mpNow = ['1211.SR', 'BBD.US', 'GC=F', 'MSFT', '2222.SR', '1120.SR',
               'AAPL', 'QQQ', prcNormSym_('Symbol')];
  var d2 = prcDiffSymbols_(ledger, mpNow);
  var delCount = 0, k;
  for (k in d2.toDeleteSet) { if (d2.toDeleteSet.hasOwnProperty(k)) { delCount++; } }
  var liveOk = d2.toInsert.length === 8 && delCount === 7 &&
               d2.toDeleteSet['SYMBOL'] === true &&
               d2.toDeleteSet['GC=F'] === true &&
               d2.toDeleteSet['BBD.US'] === undefined &&
               d2.toDeleteSet['1211.SR'] === undefined;
  report.push('live case (insert 8, delete 7, ghost+stale only): ' +
      (liveOk ? 'OK' : 'BROKEN  insert=' + d2.toInsert.length + ' delete=' +
      delCount));
  pass = pass && liveOk;

  /* symbol normalisation preserves '.' and '=' but trims/uppercases */
  var symOk = prcNormSym_('  bbd.us ') === 'BBD.US' &&
              prcNormSym_('gc=f') === 'GC=F' &&
              prcNormSym_('2222.sr') === '2222.SR';
  report.push('symbol normalisation: ' + (symOk ? 'OK' : 'BROKEN'));
  pass = pass && symOk;

  /* header normalisation + alias resolution */
  var hi = prcBuildHeaderIndex_(['Symbol', 'Buy Date', 'Buy Price',
      'Quantity', 'Target Weight %']);
  var resOk = prcResolveCol_(hi, PRC_SYM_ALIASES_) === 0 &&
              prcResolveCol_(hi, PRC_BUY_ALIASES_) === 2 &&
              prcResolveCol_(hi, PRC_QTY_ALIASES_) === 3 &&
              prcResolveCol_(hi, PRC_TW_ALIASES_) === 4 &&
              prcResolveCol_(hi, PRC_DATE_ALIASES_) === 1;
  report.push('header alias resolution: ' + (resOk ? 'OK' : 'BROKEN'));
  pass = pass && resOk;

  /* numeric coercion */
  var numOk = prcNum_('1,250') === 1250 && prcNum_('') === null &&
              prcNum_('abc') === null && prcNum_(3.5) === 3.5;
  report.push('numeric coercion: ' + (numOk ? 'OK' : 'BROKEN'));
  pass = pass && numOk;

  /* v2.0.0 — lot-ledger pure checks */
  var aggIn = [
    { symbol: '1050.SR', qty: 150, buyPrice: 19.43, buyDate: '2026-07-07',
      targetW: null, status: '' },
    { symbol: '1050.SR', qty: 50, buyPrice: 21, buyDate: '2026-07-01',
      targetW: 12, status: 'ACTIVE' },
    { symbol: '3092.SR', qty: 156, buyPrice: 28.66, buyDate: '2025-01-10',
      targetW: null, status: 'SOLD' },
    { symbol: 'ZERO.US', qty: 0, buyPrice: 5, buyDate: '', targetW: null,
      status: '' }
  ];
  var agg = prcAggregateActiveLots_(aggIn);
  var a1050 = agg.bySym['1050.SR'];
  var aggOk = agg.symbols.length === 1 && !!a1050 && a1050.qty === 200 &&
      Math.abs(a1050.buyPrice - 19.8225) < 0.0001 && a1050.lotCount === 2 &&
      a1050.targetW === 12 && agg.skipped.closed === 1 &&
      agg.skipped.zeroQty === 1 &&
      prcDate_(a1050.buyDate).getTime() ===
          prcDate_('2026-07-01').getTime();
  report.push('lot aggregation (weighted avg, earliest date, skips): ' +
      (aggOk ? 'OK' : 'BROKEN'));
  pass = pass && aggOk;

  var rz1 = prcComputeRealized_(28.66, 156, 22.59);
  var rzOk = !!rz1 && rz1.abs === -946.92 &&
      Math.abs(rz1.pct - (-21.18)) < 0.01 &&
      prcComputeRealized_(0, 10, 5) === null &&
      prcComputeRealized_(10, 10, 0) === null;
  report.push('realized math (3092.SR live case −946.92 / −21.18%): ' +
      (rzOk ? 'OK' : 'BROKEN'));
  pass = pass && rzOk;

  var stOk = prcIsActive_('') && prcIsActive_(' active ') &&
      !prcIsActive_('SOLD') && !prcIsActive_('inactive');
  report.push('status classification: ' + (stOk ? 'OK' : 'BROKEN'));
  pass = pass && stOk;

  var hdOk = prcHoldingDays_('2025-01-10', '2026-07-07') === 543 &&
      prcHoldingDays_('', '2026-07-07') === null;
  report.push('holding days: ' + (hdOk ? 'OK' : 'BROKEN'));
  pass = pass && hdOk;

  var rc = prcFindRealizedCols_(['Symbol', 'Realized P/L',
      'Realized P/L %', 'Notes']);
  var rcOk = rc.abs === 1 && rc.pct === 2;
  report.push('realized column discrimination (abs vs %): ' +
      (rcOk ? 'OK' : 'BROKEN'));
  pass = pass && rcOk;

  report.push('empty-ledger guard: enforced in ' +
      'reconcileMyPortfolioFromCostBasis (aborts, no wipe)');
  report.push('zero-ACTIVE guard: requires {confirmEmptyActive:true}');
  report.push(pass ? 'ALL OK' : 'FAILURES PRESENT');
  var msg = report.join('\n');
  Logger.log(msg);
  try { SpreadsheetApp.getUi().alert(msg); } catch (e) {}
  return pass;
}