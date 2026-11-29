/**
 * 22_Cash_Ledger.gs — v1.0.1 — 2026-08-16
 * =============================================================================
 * WHAT THIS DOES
 *   Creates and maintains "_Cash_Snapshot": the CANONICAL record of how much
 *   cash is actually available to trade, and the only manual record of capital
 *   entering or leaving the brokerage account.
 *
 * WHY IT EXISTS  (evidence, 2026-08-15 board run 069c99f783f7)
 *   Top_10's "Cash Available" was a TYPED CONSTANT of 100,000 SAR while the
 *   real Available-to-Trade balance was approximately ZERO (nearly all cash
 *   encumbered by the resting IRM GTC buy). The board therefore issued two
 *   funded tickets totalling 38,212 SAR against cash that could not fund them.
 *   The typed number never moves on a buy, a sell, a dividend or a deposit, so
 *   the error is permanent, not drift.
 *
 * WHY A BROKER READING AND NOT A CALCULATION
 *   The Derayah/IBKR "Available to Trade" figure ALREADY has deducted:
 *     - commissions and VAT
 *     - FX conversion costs (~USD 30 per leg)
 *     - cash encumbered by resting orders (the IRM case)
 *     - unsettled sale proceeds
 *   One primary reading with a timestamp beats reconstructing the same number
 *   from 30 ledger rows and hoping nothing was missed. NEVER adjust the number
 *   by hand after reading it — subtracting a resting order yourself would
 *   double-count it.
 *
 * WHY DEPOSITS/WITHDRAWALS ARE STILL MANUAL
 *   If the balance moves 100,000 -> 120,000, no other sheet can tell whether
 *   that was PROFIT or CONTRIBUTED CAPITAL. Trades, fees and dividends are all
 *   recoverable from _Portfolio_CostBasis; capital flows are not observable by
 *   any system here. Without them every performance and calibration figure
 *   (including the n>=50 maturity target) is wrong. A few rows per year.
 *
 * WHAT IS DELIBERATELY *NOT* HERE
 *   - Realized P&L: NOT a cash flow. It is the difference between the buy and
 *     sell lines already recorded. Adding it would count the same money twice.
 *   - Dividends / trades / fees: already inside the broker reading.
 *   - Share values: live in Portfolio_Decision. Cash only, never cash+equity —
 *     a share cannot buy a share.
 *
 * SCOPE / SAFETY
 *   This file WRITES ONLY to the "_Cash_Snapshot" tab. It reads nothing else
 *   and changes no recommendation. Nothing consumes this sheet yet: the
 *   Python-side consumption (Deployable = latest reading, Sources >= Uses,
 *   zero-cash => no funded tickets, snapshot-freshness gate) is registered as
 *   IR-067 under W1B and is ENV-gated, operator-armed, default OFF.
 * =============================================================================
 * v1.0.1 — SELF-AUDIT REVISION (2026-08-16, pre-paste review)
 *   (R1) DATE/TIME STORED AS TEXT. v1.0.0 wrote Utilities.formatDate(...)
 *        strings into A and B, so the column number formats never applied and
 *        sorting was lexical. Fixed: real Date objects are written; the
 *        column formats render them. getLatest() keeps string tolerance for
 *        any v1.0.0 rows already present.
 *   (R2) STALE DELTA CELLS. writeFormulas_ skipped column F when no delta
 *        formula applied, so a rebuild left stale content behind. Fixed: the
 *        cell is explicitly cleared in that branch.
 *   (R3) NO SIGN GUARD. A WITHDRAWAL typed positive (or DEPOSIT negative)
 *        silently corrupted the running balance. Fixed with idempotent
 *        conditional formats: red row on a sign mismatch, amber on an OPENING
 *        row awaiting its amount. Formatting warns; it never mutates the
 *        operator's number.
 *   (R4) MENU WIRING. cashLedger_addMenuItems(menu) extends the project's one
 *        existing onOpen() menu in a single call, replacing three copied
 *        .addItem lines. No onOpen is defined here (only one allowed).
 *   (R5) statusLine() printed a raw Date object; now formatted.
 *   All v1.0.0 functions are retained; nothing removed.
 * =============================================================================
 */

var CASH_LEDGER_VERSION = '1.1.0';
/* v1.1.0 (2026-08-28) - ACCEPT THE LIVE SNAPSHOT TYPE + DELTA BACKFILL.
 * FORENSIC WHY: every live row since 2026-08-16 carries Type
 * 'SNAPSHOT (broker read)' with the figure typed directly into Balance E -
 * a pattern this script's own contract (OPENING + Amount D + formulas)
 * rejects, which is why validation flags the rows and 'Delta vs Prev' has
 * been blank on all twelve of them. Changes: (1) SNAPSHOT is a first-class
 * type, treated everywhere exactly like OPENING; (2) NEW
 * cashLedger_backfillDeltas(): idempotent, fills BLANK Delta cells only, as
 * VALUES (never fights the manually-typed Balance column), skipping any row
 * whose Delta already holds a value or formula; wired into the menu.
 * Functions added: 1 (cashLedger_backfillDeltas). Removed: 0. */
var CASH_SHEET_NAME     = '_Cash_Snapshot';

var CASH_TYPE_OPENING    = 'OPENING (broker read)';
var CASH_TYPE_DEPOSIT    = 'DEPOSIT';
var CASH_TYPE_WITHDRAWAL = 'WITHDRAWAL';
var CASH_TYPE_SNAPSHOT   = 'SNAPSHOT (broker read)';   // v1.1.0

var CASH_HEADERS = [
  'Date',            // A
  'Time',            // B
  'Type',            // C
  'Amount SAR',      // D
  'Balance SAR',     // E  (formula)
  'Delta vs Prev',   // F  (formula, opening rows only)
  'Note'             // G
];

/**
 * Create the sheet if missing, with headers, validation, formats and
 * protection on the two computed columns. Safe to run repeatedly.
 */
function cashLedger_ensureSheet() {
  var ss = SpreadsheetApp.getActiveSpreadsheet();
  var sh = ss.getSheetByName(CASH_SHEET_NAME);
  var created = false;

  if (!sh) {
    sh = ss.insertSheet(CASH_SHEET_NAME);
    created = true;
  }

  // --- header row -----------------------------------------------------------
  sh.getRange(1, 1, 1, CASH_HEADERS.length)
    .setValues([CASH_HEADERS])
    .setFontWeight('bold')
    .setBackground('#1f3864')
    .setFontColor('#ffffff');
  sh.setFrozenRows(1);

  // --- column formats -------------------------------------------------------
  sh.getRange('A2:A').setNumberFormat('yyyy-mm-dd');
  sh.getRange('B2:B').setNumberFormat('hh:mm');
  sh.getRange('D2:F').setNumberFormat('#,##0.00');
  sh.setColumnWidth(3, 165);
  sh.setColumnWidth(7, 320);

  // --- Type validation ------------------------------------------------------
  var rule = SpreadsheetApp.newDataValidation()
    .requireValueInList([CASH_TYPE_OPENING, CASH_TYPE_SNAPSHOT, CASH_TYPE_DEPOSIT, CASH_TYPE_WITHDRAWAL], true)
    .setAllowInvalid(false)
    .setHelpText('OPENING = read "Available to Trade" from the broker. '
               + 'DEPOSIT / WITHDRAWAL = money actually entering or leaving.')
    .build();
  sh.getRange('C2:C').setDataValidation(rule);

  // --- v1.0.1 (R3): sign-guard conditional formats, replaced idempotently ---
  // This sheet is owned wholly by this file, so replacing ALL of its
  // conditional-format rules with our set is safe and prevents duplication
  // when ensureSheet runs again.
  var cf = [];
  cf.push(SpreadsheetApp.newConditionalFormatRule()
    .whenFormulaSatisfied('=AND($C2="' + CASH_TYPE_WITHDRAWAL + '",N($D2)>0)')
    .setBackground('#f4cccc')
    .setRanges([sh.getRange('A2:G')])
    .build());
  cf.push(SpreadsheetApp.newConditionalFormatRule()
    .whenFormulaSatisfied('=AND($C2="' + CASH_TYPE_DEPOSIT + '",N($D2)<0)')
    .setBackground('#f4cccc')
    .setRanges([sh.getRange('A2:G')])
    .build());
  cf.push(SpreadsheetApp.newConditionalFormatRule()
    .whenFormulaSatisfied('=AND($C2="' + CASH_TYPE_OPENING + '",$D2="")')
    .setBackground('#fff2cc')
    .setRanges([sh.getRange('A2:G')])
    .build());
  sh.setConditionalFormatRules(cf);

  // --- protect the computed columns ----------------------------------------
  try {
    var existing = sh.getProtections(SpreadsheetApp.ProtectionType.RANGE);
    for (var i = 0; i < existing.length; i++) {
      if (existing[i].getDescription() === 'cash_ledger_computed') existing[i].remove();
    }
    var prot = sh.getRange('E2:F').protect()
      .setDescription('cash_ledger_computed')
      .setWarningOnly(true);
  } catch (e) {
    // protection is a convenience, never a blocker
  }

  if (created) {
    sh.getRange('I1').setValue('_Cash_Snapshot v' + CASH_LEDGER_VERSION
      + ' — Balance = "Available to Trade" ONLY (cash, never cash+shares). '
      + 'Paste the broker figure UNADJUSTED: resting orders, fees and FX are '
      + 'already deducted inside it.');
    sh.getRange('I1').setFontStyle('italic').setFontColor('#666666');
  }

  return sh;
}

/**
 * Append today's OPENING row. Put the broker's "Available to Trade" figure in
 * the Amount SAR cell; Balance and Delta compute themselves.
 */
function cashLedger_addOpeningRow() {
  var sh = cashLedger_ensureSheet();
  var now = new Date();
  var row = sh.getLastRow() + 1;

  sh.getRange(row, 1).setValue(now);   // v1.0.1 (R1): real Date, renders yyyy-mm-dd
  sh.getRange(row, 2).setValue(now);   // v1.0.1 (R1): real Date, renders hh:mm
  sh.getRange(row, 3).setValue(CASH_TYPE_OPENING);
  sh.getRange(row, 4).setValue('');                       // <-- you type it
  cashLedger_writeFormulas_(sh, row);
  sh.getRange(row, 7).setValue('read from broker: Available to Trade');

  sh.getRange(row, 4).activate();
  SpreadsheetApp.getActiveSpreadsheet().toast(
    'Row ' + row + ' added. Type the broker "Available to Trade" figure in Amount SAR.',
    '_Cash_Snapshot', 8);
}

/** Append a DEPOSIT row (positive amount). */
function cashLedger_addDepositRow() {
  cashLedger_addFlowRow_(CASH_TYPE_DEPOSIT, 'capital in — enter a POSITIVE amount');
}

/** Append a WITHDRAWAL row (negative amount). */
function cashLedger_addWithdrawalRow() {
  cashLedger_addFlowRow_(CASH_TYPE_WITHDRAWAL, 'capital out — enter a NEGATIVE amount');
}

function cashLedger_addFlowRow_(type, note) {
  var sh = cashLedger_ensureSheet();
  var now = new Date();
  var row = sh.getLastRow() + 1;

  sh.getRange(row, 1).setValue(now);   // v1.0.1 (R1)
  sh.getRange(row, 2).setValue(now);
  sh.getRange(row, 3).setValue(type);
  sh.getRange(row, 4).setValue('');
  cashLedger_writeFormulas_(sh, row);
  sh.getRange(row, 7).setValue(note);

  sh.getRange(row, 4).activate();
  SpreadsheetApp.getActiveSpreadsheet().toast(
    'Row ' + row + ' added (' + type + '). Enter the amount.', '_Cash_Snapshot', 8);
}

/**
 * Balance:  OPENING -> the broker figure itself (it REPLACES the running
 *           total, because trades/fees/dividends happened outside this sheet).
 *           DEPOSIT/WITHDRAWAL -> previous balance + amount.
 *
 * Delta:    on OPENING rows only — today's reading minus yesterday's closing
 *           balance. That difference IS the net cash effect of everything the
 *           sheet does not record: trades, commissions, FX, dividends. It is
 *           expected to be non-zero; it is a diagnostic, not an error.
 */
function cashLedger_writeFormulas_(sh, row) {
  var prev = row - 1;
  var balF, dltF;

  if (row <= 2) {
    balF = '=IF($D' + row + '="","",$D' + row + ')';
    dltF = '';
  } else {
    balF = '=IF($D' + row + '="","",'
         + 'IF(OR($C' + row + '="' + CASH_TYPE_OPENING + '",$C' + row + '="' + CASH_TYPE_SNAPSHOT + '"),$D' + row + ','
         + 'N($E' + prev + ')+$D' + row + '))';
    dltF = '=IF(AND($C' + row + '<>"' + CASH_TYPE_OPENING + '",$C' + row + '<>"' + CASH_TYPE_SNAPSHOT + '"),"",'
         + 'IF(OR($D' + row + '="",$E' + prev + '=""),"",'
         + '$D' + row + '-$E' + prev + '))';
  }

  sh.getRange(row, 5).setFormula(balF);
  if (dltF) {
    sh.getRange(row, 6).setFormula(dltF);
  } else {
    sh.getRange(row, 6).clearContent();                   // v1.0.1 (R2)
  }
}

/** v1.1.0 - Fill BLANK 'Delta vs Prev' cells as values on OPENING/SNAPSHOT
 * rows, using the previous row that has a Balance. Idempotent: cells that
 * already hold anything (value or formula) are never touched, and the
 * manually-typed Balance column is read, never written. */
function cashLedger_backfillDeltas() {
  var sh = cashLedger_ensureSheet();
  var last = sh.getLastRow();
  if (last < 2) { return { filled: 0 }; }
  var grid = sh.getRange(2, 1, last - 1, 7).getValues();
  var fmls = sh.getRange(2, 6, last - 1, 1).getFormulas();
  var prevBal = null;
  var filled = 0;
  for (var i = 0; i < grid.length; i++) {
    var type = String(grid[i][2] || '');
    var bal = grid[i][4];
    var hasBal = !(bal === '' || bal === null);
    var isReading = (type === CASH_TYPE_OPENING || type === CASH_TYPE_SNAPSHOT);
    var deltaEmpty = (grid[i][5] === '' || grid[i][5] === null) &&
                     !String((fmls[i] || [''])[0] || '');
    if (isReading && hasBal && deltaEmpty && prevBal !== null) {
      sh.getRange(i + 2, 6).setValue(Number(bal) - Number(prevBal));
      filled++;
    }
    if (hasBal) { prevBal = bal; }
  }
  try {
    SpreadsheetApp.getActiveSpreadsheet().toast(
      'Delta backfill: ' + filled + ' cell(s) filled.', '_Cash_Snapshot', 5);
  } catch (tErr) {}
  return { filled: filled };
}

/** Repair/replace formulas across every existing data row. */
function cashLedger_rebuildFormulas() {
  var sh = cashLedger_ensureSheet();
  var last = sh.getLastRow();
  for (var r = 2; r <= last; r++) cashLedger_writeFormulas_(sh, r);
  SpreadsheetApp.getActiveSpreadsheet().toast(
    'Formulas rebuilt for rows 2..' + last, '_Cash_Snapshot', 5);
}

/**
 * Latest reading, for the Python consumer and for on-sheet display.
 * Returns {balance, date, time, ageDays, stale} or null when empty.
 */
function cashLedger_getLatest() {
  var ss = SpreadsheetApp.getActiveSpreadsheet();
  var sh = ss.getSheetByName(CASH_SHEET_NAME);
  if (!sh || sh.getLastRow() < 2) return null;

  var last = sh.getLastRow();
  var vals = sh.getRange(2, 1, last - 1, 7).getValues();
  for (var i = vals.length - 1; i >= 0; i--) {
    var bal = vals[i][4];
    if (bal === '' || bal === null) continue;
    var d = vals[i][0];
    var age = null;
    if (d) {
      var dd = (d instanceof Date) ? d : new Date(String(d));
      if (!isNaN(dd.getTime())) {
        age = Math.floor((new Date() - dd) / 86400000);
      }
    }
    return {
      balance : Number(bal),
      date    : d,
      time    : vals[i][1],
      type    : vals[i][2],
      ageDays : age,
      stale   : (age === null || age > 3)   // matches the quote-freshness convention
    };
  }
  return null;
}

/** One-line status, safe to call from anywhere. */
function cashLedger_statusLine() {
  var s = cashLedger_getLatest();
  if (!s) return '[cash_ledger v' + CASH_LEDGER_VERSION + '] NO READING — board must not size tickets.';
  var tz = SpreadsheetApp.getActiveSpreadsheet().getSpreadsheetTimeZone() || 'Asia/Riyadh';
  var dTxt = (s.date instanceof Date) ? Utilities.formatDate(s.date, tz, 'yyyy-MM-dd') : String(s.date);
  var tTxt = (s.time instanceof Date) ? Utilities.formatDate(s.time, tz, 'HH:mm')      : String(s.time);
  return '[cash_ledger v' + CASH_LEDGER_VERSION + '] available=' + s.balance.toFixed(2)
       + ' SAR | as of ' + dTxt + ' ' + tTxt
       + ' | age=' + s.ageDays + 'd' + (s.stale ? ' | STALE' : '')
       + (s.balance <= 0 ? ' | ZERO CASH — research-only board' : '');
}

/**
 * v1.0.1 (R4): call this from the project's ONE existing onOpen() menu
 * builder — a single line instead of three copied .addItem calls:
 *
 *     cashLedger_addMenuItems(menu);   // before menu.addToUi()
 *
 * No onOpen() is defined in this file: Apps Script allows only one per
 * project, and it already exists elsewhere. Until wired, every function here
 * runs directly from the Apps Script editor.
 */
function cashLedger_addMenuItems(menu) {
  return menu
    .addSeparator()
    .addItem('Cash: add today opening row', 'cashLedger_addOpeningRow')
    .addItem('Cash: add deposit',           'cashLedger_addDepositRow')
    .addItem('Cash: add withdrawal',        'cashLedger_addWithdrawalRow')
    .addItem('Cash: backfill deltas (v1.1.0)', 'cashLedger_backfillDeltas');
}

function cashLedger_selftest() {
  var out = [];
  var sh = cashLedger_ensureSheet();
  out.push('sheet present: ' + (sh !== null));
  out.push('headers: ' + sh.getRange(1, 1, 1, CASH_HEADERS.length).getValues()[0].join(' | '));
  out.push('cond-format rules: ' + sh.getConditionalFormatRules().length + ' (expected 3)');
  out.push('version: ' + CASH_LEDGER_VERSION);
  out.push('status: ' + cashLedger_statusLine());
  Logger.log(out.join('\n'));
  return out.join('\n');
}