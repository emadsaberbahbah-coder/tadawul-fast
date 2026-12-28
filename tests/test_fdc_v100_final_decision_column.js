#!/usr/bin/env node
/* tests/test_fdc_v100_final_decision_column.js
 * Harness for apps_script/31_Final_Decision_Column.gs v1.0.0: the FINAL DECISION column on Top_10_Investments,
 * Portfolio_Decision and My_Portfolio (owner, Mon 16 Nov 2026: one final decision per stock on every page).
 * The REAL file runs in a vm with a small Sheets shim. Every symbol and row below is synthetic.
 *   S1  Top_10_Investments: the column sits one column right of the seats table; a formula on every seat row and
 *       nowhere else; every other cell is unchanged; outside the range the Today Action Plan reads (A1:AE60)
 *   S2  Portfolio_Decision: only the ACTIONS table rows; outside A1:AA150
 *   S3  My_Portfolio: no column (its refresh and validator count the columns), a note on its engine decision headers
 *   S4  a second tick reuses the column (no second header), keeps the page's own colour rules, replaces its own
 *   S5  the header: the time, OLD past FDC_STALE_H, "not read" without the tab; formulas look up their own row
 *   S6  the lock: a busy lock writes nothing; install / status / remove trigger; fdcRemoveColumn rolls back
 *   S7  the self-test core, ES5 / ASCII, version lockstep
 *   S11 (1.3.0) Portfolio_Decision: the two Holding_Read columns directly right of FINAL DECISION, a formula pair on
 *       every holding row and nowhere else; the page's own cells unchanged; Top_10_Investments gets neither
 *   S12 (1.3.0) the Holding_Read columns are found by header name; the header carries the session, OLD past 5 days,
 *       "not read" without the tab or the table; a holding not on the page reads n/a
 *   S13 (1.3.0) a second tick reuses the columns; colour rules; a header left elsewhere is cleared; rebuild; rollback
 *   S14 (1.4.0) the two Trial_Labels columns: Top_10_Investments right of FINAL DECISION (AG-AH), Portfolio_Decision
 *       right of the Holding Read columns (AE-AF); a formula pair on every stock row and nowhere else; the page's own
 *       cells unchanged; My_Portfolio gets none
 *   S15 (1.4.0) the Trial_Labels columns are found by header name; the header carries the call day and the news week,
 *       OLD past 3 days, "not read" without the tab or the table, and no formula then
 *   S16 (1.4.0) colours of their own; a second tick reuses the columns; a header left elsewhere is cleared; rebuild;
 *       rollback
 *   S17 (1.4.0, Codex P2 on #1036) news labels past the end of their window: EXPIRED in the header and the cells,
 *       the C-2 cells untouched; the last day of the window still shows the tilt
 *   S18 (1.5.0 [ONE-WORD]) row 3 names each order in the plan's own words (its Do today: a TAKE PROFIT sells half,
 *       a working buy asks for nothing new - Codex P1 on #1121), coloured by the day's orders;
 *       FDC_ONE_WORD = off is the 1.4.0 line
 *   S19 (1.5.0) the engine and the plan differ: the feed line and the KPI 'Selected' cell get this file's grey rule
 *       and a note; they agree: rule and note go; no value or formula of the page changes
 *   S20 (1.5.0) the seats: green Rank / Symbol for a BUY, red for a SELL, grey Ticket SAR / Shares for a BUY the
 *       engine sized 0 - rules that look up their own row in Final_Decisions; replaced, never duplicated, per tick
 *   S21 (1.5.0) an OLD Final_Decisions marks nothing; FDC_ONE_WORD = off and fdcRemoveColumn take rules and notes off
 *   S22 (1.6.0 [PICK-PLACE]) a buy of the plan without a seat: row 3 says where it stands on the page (its rank in
 *       ALL QUALIFIED and the engine's reason up to its dash, or that it is on none of the lists); every buy seated,
 *       or no buy: the 1.5.0 line byte for byte
 *   S23 (1.6.0) ALL QUALIFIED: green Rank / Symbol for a BUY, red for a SELL - rules that look up their own row,
 *       one set per tick, with the 1.5.0 marker; no value or formula of the page changes
 *   S24 (1.6.0) FDC_PICK_PLACE = off is the 1.5.0 page; FDC_ONE_WORD = off, OLD decisions and the rollback leave no
 *       rule of this file
 *   S25 (1.6.0) the pure rules: the table by header name, the places, the sentence, the property's spellings
 *   S26-S31 (1.7.0 [FEED-GUARD]) the states in the cells; the end of the validity without a tick; a table rewritten or removed;
 *       every kind of table that is not shown; presentation only; the pure rules
 *   S32 (1.7.0, the reviewer's findings of 28 Dec) a purchase withdrawn under the same time, and any one changed cell, leaves the
 *       headline, the cells and the colours without a tick
 *   S33 (1.7.0) the table is checked to its end and only the checked copy is looked up (row 401, a row that comes in later, an
 *       order that says it is none, a word that is no decision)
 *   S34 (1.7.0) a tick cut at any write, no check tab, a check tab that was removed or edited: nothing on show
 *   S35 (1.7.0) an unknown workbook clock shows nothing; a ticket kept as text counts as its number
 *   S36 (1.7.0, his findings on a8d289dc) the name of the copy and the copy are one write: every order of two runs' writes
 *   S37 (1.7.0) a tab of that name of somebody else is left as it is, also by fdcRemoveColumn
 *   S38 (1.7.0) a row without a usable symbol, a withdrawn order that still says BUY, one share under two spellings
 * The last line is 'PASS k/k' (exit 1 on any failure).
 */
'use strict';
const fs = require('fs');
const path = require('path');
const vm = require('vm');
const ROOT = path.join(__dirname, '..');
const SRC = fs.readFileSync(process.argv[2] || path.join(ROOT, 'apps_script', '31_Final_Decision_Column.gs'), 'utf8');
const NOW = Date.UTC(2026, 10, 16, 6, 0);   // 09:00 Riyadh

let passed = 0, failed = 0;
function test(name, fn) {
  try { fn(); passed++; console.log('PASS ' + name); }
  catch (e) { failed++; console.log('FAIL ' + name + '\n  ' + String(e && e.stack || e).split('\n').slice(0, 6).join('\n  ')); }
}
function ok(c, m) { if (!c) throw new Error(m || 'assertion failed'); }
function eq(a, b, m) { if (a !== b) throw new Error((m || 'not equal') + ': ' + JSON.stringify(a) + ' !== ' + JSON.stringify(b)); }

// ----------------------------------------------------------------------------- 1.7.0: the sheet's own arithmetic
// tests/sheet_formula_eval.js evaluates the formulas this file writes, so that a test can ask what a cell or a rule shows at
// a later minute WITHOUT another tick of the script.
const { FErr, fEval, TZ } = require('./sheet_formula_eval.js');
function evalIn(book, sheet, row, col, nowMs, shift, formula) {
  const env = { tz: book.getSpreadsheetTimeZone(), sheet, row, col, nowMs, shift,
    lastRow: n => { const sh = book.getSheetByName(n); if (!sh) throw new FErr('#REF!'); return sh.getLastRow(); },
    read: (n, r, c) => {
      const sh = book.getSheetByName(n); if (!sh) throw new FErr('#REF!');
      const x = sh._cells.get(r + ':' + c);
      if (x && x.f && x.live) return fEval(x.f, Object.assign({}, env, { sheet: n, row: r, col: c, shift: 0 }));
      return x && x.v !== undefined ? x.v : '';
    } };
  return fEval(formula, env);
}
// What the cell shows at nowMs (default: the script's own clock), and whether a rule holds for a cell of its range.
const clockOf = book => book && book._ctx ? new book._ctx.Date().getTime() : NOW;
function shown(sh, r, c, nowMs) {
  const x = sh._cells.get(r + ':' + c);
  if (!x || !x.f) return x && x.v !== undefined ? x.v : '';
  try { return evalIn(sh._book, sh.getName(), r, c, nowMs === undefined ? clockOf(sh._book) : nowMs, 0, x.f); }
  catch (e) { if (e instanceof FErr) return e.message; throw e; }
}
function holds(sh, rule, r, c, nowMs) {   // the rule's formula is written for the first cell of its first range
  const rg = rule.spec.ranges[0];
  try { return evalIn(sh._book, sh.getName(), r, c, nowMs === undefined ? clockOf(sh._book) : nowMs, r - rg.getRow(), rule.spec.formula) === true; }
  catch (e) { if (e instanceof FErr) return false; throw e; }
}

function makeSheet(name, grid) {
  const cells = new Map(), key = (r, c) => r + ':' + c;
  let maxCols = Math.max(26, ...grid.map(r => r.length)), maxRows = Math.max(100, grid.length + 20), rules = [];
  const widths = {};
  grid.forEach((row, i) => row.forEach((v, j) => { if (v !== '' && v !== null && v !== undefined) cells.set(key(i + 1, j + 1), { v }); }));
  const cell = (r, c) => { let x = cells.get(key(r, c)); if (!x) { x = {}; cells.set(key(r, c), x); } return x; };
  const has = x => x && ((x.v !== undefined && x.v !== '') || x.f);
  const sh = {
    _cells: cells, _rules: () => rules, _widths: widths,
    getName: () => name,
    getLastRow() { let m = 0; for (const [k, x] of cells) if (has(x)) m = Math.max(m, +k.split(':')[0]); return m; },
    getLastColumn() { let m = 0; for (const [k, x] of cells) if (has(x)) m = Math.max(m, +k.split(':')[1]); return m; },
    getMaxColumns: () => maxCols, getMaxRows: () => maxRows, insertRowsAfter(a, n) { maxRows += n; }, hideSheet() { sh.hidden = true; },
    insertColumnsAfter(a, n) { maxCols += n; },
    setColumnWidth(c, w) { widths[c] = w; },
    getConditionalFormatRules: () => rules.slice(),
    setConditionalFormatRules(rs) { rules = rs.slice(); },
    getRange(r, c, nr, nc) {
      nr = nr || 1; nc = nc || 1;
      if (c + nc - 1 > maxCols) throw new Error('beyond the sheet: column ' + (c + nc - 1) + ' > ' + maxCols);
      const self = {
        getRow: () => r, getColumn: () => c, getNumRows: () => nr, getNumColumns: () => nc,
        getValues() { return Array.from({ length: nr }, (_, i) => Array.from({ length: nc }, (_, j) => { const x = cells.get(key(r + i, c + j)); return x && x.live ? shown(sh, r + i, c + j) : x && x.v !== undefined ? x.v : ''; })); },
        getDisplayValues() { return self.getValues().map(row => row.map(v => v === '' || v === null || v === undefined ? '' : v instanceof Date ? v.toISOString() : v === true ? 'TRUE' : v === false ? 'FALSE' : String(v))); },
        setValues(g) { if (g.length !== nr || g.some(row => row.length !== nc)) throw new Error('shape'); g.forEach((row, i) => row.forEach((v, j) => { const x = cell(r + i, c + j); if (typeof v === 'string' && v[0] === '=') throw new Error('a formula by setValues'); x.v = x.format === '@' ? String(v) : v; delete x.f; delete x.live; })); return self; },
        setNumberFormat(f) { for (let i = 0; i < nr; i++) for (let j = 0; j < nc; j++) cell(r + i, c + j).format = f; return self; },
        // 1.7.0: a single formula is shown as the sheet would show it (its text also stands in .v, as of the moment it was written)
        setFormula(f) { const x = cell(r, c); x.f = f; x.live = true; x.v = shown(sh, r, c); return self; },
        getFormula() { const x = cells.get(key(r, c)); return x && x.f ? x.f : ''; },
        setValue(v) { const x = cell(r, c); x.v = v; delete x.f; delete x.live; return self; },
        setFormulas(g) { if (g.length !== nr || g.some(row => row.length !== nc)) throw new Error('shape'); g.forEach((row, i) => row.forEach((f, j) => { const x = cell(r + i, c + j); if (f) { x.f = f; x.v = ''; } else { delete x.f; x.v = ''; } })); return self; },
        clearContent() { for (let i = 0; i < nr; i++) for (let j = 0; j < nc; j++) { const x = cells.get(key(r + i, c + j)); if (x) { delete x.f; x.v = ''; } } return self; },
        clear() { for (let i = 0; i < nr; i++) for (let j = 0; j < nc; j++) cells.delete(key(r + i, c + j)); return self; },
        setNote(t) { const x = cell(r, c); if (t) x.note = t; else delete x.note; return self; },
        getNote() { const x = cells.get(key(r, c)); return x && x.note ? x.note : ''; }
      };
      ['setFontWeight', 'setFontColor', 'setBackground', 'setWrap', 'setVerticalAlignment', 'setFontSize'].forEach(m => { self[m] = v => { for (let i = 0; i < nr; i++) for (let j = 0; j < nc; j++) cell(r + i, c + j)[m] = v; return self; }; });
      return self;
    }
  };
  return sh;
}
function makeEnv(sheets, opts) {
  opts = opts || {};
  const book = { _s: new Map(), toasts: [], getSheetByName(n) { return this._s.get(n) || null; }, toast(m) { this.toasts.push(String(m)); },
    insertSheet(n) { if (opts.noInsert) throw new Error('no new tab'); if (this._s.has(n)) throw new Error('sheet exists'); const sh1 = makeSheet(n, []); sh1._book = book; this._s.set(n, sh1); return sh1; }, deleteSheet(sh1) { this._s.delete(sh1.getName()); },
    getSpreadsheetTimeZone: () => opts.tz || 'Asia/Riyadh', getRecalculationInterval: () => opts.recalc || 'ON_CHANGE' };
  for (const n of Object.keys(sheets)) { const sh0 = makeSheet(n, sheets[n]); sh0._book = book; book._s.set(n, sh0); }
  const props = Object.assign({}, opts.props || {}), triggers = [], logs = [];
  class FakeDate extends Date { constructor(...a) { if (a.length === 0) super(NOW); else super(...a); } static now() { return NOW; } }
  const ruleBuilder = () => { const spec = {}; const b = { whenTextStartsWith(t) { spec.text = t; return b; }, whenFormulaSatisfied(f) { spec.formula = f; return b; }, setBackground(v) { spec.bg = v; return b; }, setFontColor(v) { spec.fg = v; return b; }, setItalic(v) { spec.italic = v; return b; }, setBold(v) { spec.bold = v; return b; }, setRanges(rs) { spec.ranges = rs; return b; }, build() { return { spec, getRanges: () => spec.ranges, getBooleanCondition: () => ({ getCriteriaValues: () => [spec.formula !== undefined ? spec.formula : spec.text] }) }; } }; return b; };
  const ctx = {
    Date: FakeDate,
    Utilities: { formatDate: (d, tz, fmt) => { if (fmt !== 'Z') throw new Error('format'); return TZ[tz]; } },
    SpreadsheetApp: { getActive: () => book, flush() {}, newConditionalFormatRule: ruleBuilder },
    PropertiesService: { getScriptProperties: () => ({ getProperty: k => (k in props ? props[k] : null), setProperty: (k, v) => { props[k] = String(v); }, deleteProperty: k => { delete props[k]; } }) },
    LockService: { getScriptLock: () => ({ tryLock: () => !opts.busy, releaseLock() {} }) },
    ScriptApp: {
      getProjectTriggers: () => triggers.slice(),
      deleteTrigger(t) { const i = triggers.indexOf(t); if (i >= 0) triggers.splice(i, 1); },
      newTrigger(h) { const t = { h, every: null, after: null, getHandlerFunction: () => h }; const b = { timeBased() { return b; }, everyMinutes(n) { t.every = n; return b; }, after(ms) { t.after = ms; return b; }, create() { triggers.push(t); return t; } }; return b; }
    },
    Logger: { log(m) { logs.push(String(m)); } }
  };
  vm.createContext(ctx);
  vm.runInContext(SRC, ctx, { filename: '31_Final_Decision_Column.gs' });
  book._ctx = ctx;
  return { ctx, book, props, triggers, logs };
}
const pad = (row, n) => { const r = row.slice(); while (r.length < n) r.push(''); return r; };
const T10_HEAD = ['Rank', 'Symbol', 'Name', 'Market', 'Sector', 'Ccy', 'FX', 'Price', 'Price SAR', 'Entry Zone', 'Ticket SAR', 'Shares', 'Stop SAR', 'TP1 SAR', 'TP2 SAR',
  'ROI % (TP1)', 'Engine ROI % (12M)', 'Ann ROI %', 'Gain 12M SAR', 'Rel', 'DQ', 'Conf', 'Funds From', 'Review By', 'Stability', 'Days', 'Since', 'Sm Score', 'Trend', 'Advisor Note'];
function top10() {
  const g = [['TOP 10 INVESTMENTS'], ['Status', 'Last run 2026-11-16 08:30'], [''], ['CONTROL PANEL'], ['Cash Available (SAR)', 17547]];
  while (g.length < 17) g.push(['']);
  g.push(['FEED NOT ACTIONABLE banner']); g.push(T10_HEAD);
  [['AX.US', 0, 0], ['MBIN.US', 0, 0], ['TEN.US', 5117, 29]].forEach((s, i) => g.push(pad([i + 1, s[0], 'Name ' + i, 'NYSE', 'Fin', 'USD', 3.75, 90, 337.5, '88-92', s[1], s[2]], 30)));
  g.push(['']); g.push(['ALERTS']); g.push(['Type', 'Count', 'Required action']); g.push(['STALE', 1, 'refresh']);
  return g.map(r => pad(r, 30));
}
const PD_HEAD = ['Action', 'Symbol', 'Name', 'Sector', 'Ccy', 'Qty', 'Avg Cost', 'Price', 'Price SAR', 'MV SAR', 'Cost SAR', 'P&L SAR', 'P&L %', 'Weight %', 'D SAR', 'D Shares',
  'Funds From', 'Stop SAR', 'TP1 SAR', 'TP2 SAR', 'ROI %', 'Engine ROI %', 'Rel', 'DQ', 'Conf', 'Advisor Note'];
function pd() {
  return [['MY PORTFOLIO - DECISION'], ['Status:', 'Last run 2026-11-16 08:19'], [''], ['ACTIONS - one per holding (3)'], PD_HEAD,
    pad(['TRIM', 'DDI.US', 'DoubleDown'], 26), pad(['HOLD', 'SUPN.US', 'Supernus'], 26), pad(['HOLD', 'GLPI.US', 'Gaming'], 26), [''],
    ['SECTOR SUMMARY (2)'], ['Sector', 'Weight'], ['Fin', 0.2]].map(r => pad(r, 26));
}
function mp() {
  const head = ['Symbol', 'Name', 'Recommendation', 'Position Qty', 'Final Action', 'User Notes'];
  return [head, ['SUPN.US', 'Supernus', 'BUY', 95, 'ACCUMULATE', ''], ['DDI.US', 'DoubleDown', 'HOLD', 240, 'HOLD', ''], ['', '', '', '', '', ''],
    ['1120.SR', 'Al Rajhi', 'WATCH', '', 'WATCH', 'mine'], ['TOTAL ROW', '', '', '', '', '']];
}
function finals(at) {
  return [['Symbol', 'Decision', 'Do today', 'Qty', 'Limit', 'Stop', 'Cost SAR', 'Why', 'Rule of record', 'Other', 'Analysis differs on', 'Decided At (Riyadh)', 'Version'],
    ['AX.US', 'BUY', 'Buy 8 AX.US ...', 8, '', 83.88, 2735, '', 'Daily Plan', '', 'none', at || '2026-11-16 08:41', '1.6.1'],
    ['SUPN.US', 'HOLD', 'Hold; stop 24.28.', 95, '', 24.28, '', '', 'Exit Plan', '', 'none', at || '2026-11-16 08:41', '1.6.1']];
}
const world = o => Object.assign({ Top_10_Investments: top10(), Portfolio_Decision: pd(), My_Portfolio: mp(), Final_Decisions: finals() }, o || {});
const snapshot = (sh, maxCol) => { const out = {}; for (const [k, x] of sh._cells) if (+k.split(':')[1] <= maxCol) out[k] = JSON.stringify(x); return out; };
const colOf = (sh, re) => { for (const [k, x] of sh._cells) if (typeof x.v === 'string' && re.test(x.v)) return k.split(':').map(Number); return null; };
const formulaRows = (sh, col) => { const out = []; for (const [k, x] of sh._cells) { const [r, c] = k.split(':').map(Number); if (c === col && x.f) out.push(r); } return out.sort((a, b) => a - b); };

// 1.7.0: the hidden tab with the checked copy of the decisions
const checkId = env => env.book.getSheetByName('_Decision_Check')._cells.get('3:1').v;
const checkRange = (env, col) => '_Decision_Check!$A$4:$' + col + '$' + env.book.getSheetByName('_Decision_Check').getLastRow();

test('S1 Top_10_Investments: one column right of the seats table, a formula per seat, nothing else changes', () => {
  const env = makeEnv(world());
  const t10 = env.book.getSheetByName('Top_10_Investments');
  const before = snapshot(t10, 30);
  const line = env.ctx.fdcTick();
  ok(/Top_10_Investments: 3 row\(s\) in column AF/.test(line), line);
  const [hr, hc] = colOf(t10, /^FINAL DECISION/);
  eq(hr, 19, 'the header row'); eq(hc, 32, 'column AF: one empty column after the 30-column table');
  eq(formulaRows(t10, 32).join(','), '20,21,22', 'the three seat rows');
  ok(t10._cells.get('20:32').f.indexOf('INDIRECT("R"&ROW()&"C2",FALSE)') > 0, 'the formula reads its own row\'s Symbol (column B)');
  const after = snapshot(t10, 30); delete after['3:1'];   // 1.1.0: A3 carries the today line (S8)
  ok(/^ENGINE RESEARCH, NOT TODAY'S ORDERS/.test(t10._cells.get('18:1').note), '1.5.0: the feed line carries a note (S19)');
  after['18:1'] = JSON.stringify({ v: t10._cells.get('18:1').v });   // the note only: its value stays
  eq(JSON.stringify(after), JSON.stringify(before), 'every other cell of the page itself is unchanged');
  ok(hc > 31, 'outside A1:AE60, the range the Today Action Plan reads');
  eq(t10._widths[32], 330);
});

test('S2 Portfolio_Decision: only the ACTIONS rows, outside A1:AA150', () => {
  const env = makeEnv(world());
  env.ctx.fdcTick();
  const sh = env.book.getSheetByName('Portfolio_Decision');
  const [hr, hc] = colOf(sh, /^FINAL DECISION/);
  eq(hr, 5); eq(hc, 28, 'column AB'); ok(hc > 27, 'outside A1:AA150');
  eq(formulaRows(sh, 28).join(','), '6,7,8', 'the three action rows, not the sector table');
});

test('S3 My_Portfolio: no column (schema-checked width), a note on its engine decision headers (Codex P2 x2, #1001)', () => {
  const env = makeEnv(world());
  const sh = env.book.getSheetByName('My_Portfolio');
  const before = JSON.stringify(Array.from(sh._cells.entries()).map(([k, x]) => [k, x.v, x.f]));
  const line = env.ctx.fdcTick();
  ok(/My_Portfolio: 2 header note\(s\), no column/.test(line), line);
  eq(JSON.stringify(Array.from(sh._cells.entries()).map(([k, x]) => [k, x.v, x.f])), before, 'no value, formula or header changes');
  eq(sh.getLastColumn(), 6, 'the width the validator expects');
  ok(/^Engine field \(analysis\), not the decision/.test(sh._cells.get('1:3').note) && sh._cells.get('1:5').note === sh._cells.get('1:3').note, 'Recommendation and Final Action');
  ok(!sh._cells.get('1:1').note && !sh._cells.get('1:4').note, 'no other header');
  // the finding's two writers: a refresh that rewrites every row by its values, then a sort, cannot misplace anything
  env.ctx.fdcTick();
  eq(sh.getLastColumn(), 6, 'a second tick adds nothing');
});

test('S4 a second tick reuses the column and replaces only its own colour rules', () => {
  const env = makeEnv(world());
  const sh = env.book.getSheetByName('Top_10_Investments');
  const other = { spec: { text: 'theirs' }, getRanges: () => [sh.getRange(20, 11, 3, 1)] };
  sh.setConditionalFormatRules([other]);
  env.ctx.fdcTick(); env.ctx.fdcTick();
  const heads = []; for (const [k, x] of sh._cells) if (typeof x.v === 'string' && /^FINAL DECISION/.test(x.v)) heads.push(k);
  eq(heads.join(','), '19:32', 'one header');
  const rules = sh._rules();
  eq(rules.length, 16, 'the page\'s own rule + nine of ours (1.7.0: the three states) + six of [ONE-WORD] (1.7.0: row 3 and the research ticket)');
  ok(rules[0] === other, 'the page\'s rule kept first');
  eq(rules.slice(1, 10).map(r => r.spec.text).join('|'), 'SELL|BUY|HOLD|WATCH|DO NOT INVEST|n/a|DECISION UNAVAILABLE|PAPER PURCHASE|RESEARCH ONLY');
  ok(rules.slice(10).every(r => r.spec.formula.indexOf('fdc-one-word') > 0), 'the [ONE-WORD] rules last, each marked');
  // a rebuilt page (cleared) gets the column back
  const fresh = makeEnv(world());
  fresh.ctx.fdcTick();
  const t = fresh.book.getSheetByName('Top_10_Investments');
  t.getRange(1, 1, 40, 32).clear();
  top10().forEach((row, i) => row.forEach((v, j) => { if (v !== '') t.getRange(i + 1, j + 1).setValue(v); }));
  fresh.ctx.fdcTick();
  eq(formulaRows(t, 32).join(','), '20,21,22', 'back after a rebuild');
});

test('S5 the header: time, OLD past the limit, not read without the tab', () => {
  let env = makeEnv(world());
  env.ctx.fdcTick();
  let sh = env.book.getSheetByName('Top_10_Investments');
  eq(sh._cells.get('19:32').v, 'FINAL DECISION · Today Action Plan 2026-11-16 08:41 · shown until 14:41 Riyadh');   // 1.7.0 [FEED-GUARD]
  eq(sh._cells.get('19:32').setBackground, '#0f5c63');
  env = makeEnv(world({ Final_Decisions: finals('2026-11-16 01:00') }));
  env.ctx.fdcTick();
  sh = env.book.getSheetByName('Top_10_Investments');
  eq(sh._cells.get('19:32').v, 'FINAL DECISION · DECISION UNAVAILABLE — CHECK ACTION PLAN (the decisions of 2026-11-16 01:00 are 8 h old (limit 6 h))');
  eq(sh._cells.get('19:32').setBackground, '#b45309');
  env = makeEnv(world({ Final_Decisions: finals('2026-11-16 01:00') }), { props: { FDC_STALE_H: '12' } });
  env.ctx.fdcTick();
  eq(env.book.getSheetByName('Top_10_Investments')._cells.get('19:32').v, 'FINAL DECISION · Today Action Plan 2026-11-16 01:00 · shown until 13:00 Riyadh', 'FDC_STALE_H widens the limit');
  const w = world(); delete w.Final_Decisions;
  env = makeEnv(w);
  const line = env.ctx.fdcTick();
  ok(/Final_Decisions not read/.test(line), line);
  eq(env.book.getSheetByName('Top_10_Investments')._cells.get('19:32').v, 'FINAL DECISION · DECISION UNAVAILABLE — CHECK ACTION PLAN (Final_Decisions not read: tab missing or empty)');
  eq(formulaRows(env.book.getSheetByName('Top_10_Investments'), 32).length, 3, 'the cells still go in');
  eq(env.book.getSheetByName('Top_10_Investments')._cells.get('20:32').f, '="DECISION UNAVAILABLE — CHECK ACTION PLAN (Final_Decisions not read: tab missing or empty)"', 'and say so, with no lookup');
  const D = 'VLOOKUP(TRIM(INDIRECT("R"&ROW()&"C2",FALSE)),_Decision_Check!$A$4:$C$9,2,FALSE)', T = D.replace(',2,FALSE)', ',3,FALSE)');
  eq(env.ctx.fdcFormula_(2, { guard: 'G()', range: '_Decision_Check!$A$4:$C$9', at: 'AT' }), '=IF(G(),"DECISION UNAVAILABLE — CHECK ACTION PLAN (the decisions of AT are no longer current)",IFERROR(IF(AND(' + D + '="WATCH",ISNUMBER(SEARCH("PAPER BUY - no real order",' + T + '))),"PAPER PURCHASE — NO REAL ORDER — "&' + T + ',' + D + '&" — "&' + T +
    '),"DECISION UNAVAILABLE — CHECK ACTION PLAN (not on Final_Decisions: no order)"))', 'the lookup reads the checked copy: the paper purchase told apart, a missing row unavailable');
});

test('S6 the lock, the trigger and the rollback', () => {
  let env = makeEnv(world(), { busy: true });
  ok(/^busy/.test(env.ctx.fdcTick()), 'busy');
  ok(!colOf(env.book.getSheetByName('Top_10_Investments'), /^FINAL DECISION/), 'nothing written under a busy lock');
  env = makeEnv(world());
  env.ctx.fdcInstallTrigger(); env.ctx.fdcInstallTrigger();
  eq(env.triggers.length, 1, 'one trigger'); eq(env.triggers[0].h, 'fdcTick'); eq(env.triggers[0].every, 10);
  ok(colOf(env.book.getSheetByName('Portfolio_Decision'), /^FINAL DECISION/), 'install stamps the pages now');
  ok(/trigger installed .* self-test ok .* last tick: 2026-11-16T06:00Z/.test(env.ctx.fdcStatus()), env.ctx.fdcStatus());
  const out = env.ctx.fdcRemoveColumn();
  eq(out.join(' | '), 'Top_10_Investments: removed from column AF and 2 trial column(s) | Portfolio_Decision: removed from column AB and 2 Holding Read column(s) and 2 trial column(s) | My_Portfolio: 2 note(s) removed | one word: 6 rule(s) taken off | A3 today line removed | _Decision_Check removed');
  ok(!colOf(env.book.getSheetByName('Portfolio_Decision'), /^(LAST SESSION|NEXT SESSION READ)/), 'the Holding Read columns are gone too');
  ok(!env.book.getSheetByName('My_Portfolio')._cells.get('1:3').note, 'the note is gone');
  eq(env.book.getSheetByName('Top_10_Investments')._cells.get('3:1').v, '', 'the today line is gone');
  ok(!colOf(env.book.getSheetByName('Top_10_Investments'), /^FINAL DECISION/) && formulaRows(env.book.getSheetByName('Top_10_Investments'), 32).length === 0, 'gone');
  eq(env.ctx.fdcRemoveTrigger(), 1); eq(env.triggers.length, 0);
  // a missing page or table is reported, the others are still stamped
  const w = world(); delete w.Portfolio_Decision; w.My_Portfolio = [['no table here'], ['x']];
  const line = makeEnv(w).ctx.fdcTick();
  ok(/Portfolio_Decision: tab missing/.test(line) && /My_Portfolio: 0 header note\(s\), no column/.test(line) && /Top_10_Investments: 3 row/.test(line), line);
});

test('S7 the self-test core, ES5 / ASCII, version lockstep', () => {
  const env = makeEnv(world());
  ok(env.ctx.fdcCoreOk_() === true, 'core');
  ok(!/[^\x00-\x7F]/.test(SRC), 'ASCII');
  ok(!/\b(let|const)\s|=>|`/.test(SRC), 'ES5');
  ok(/ \* Version: 1\.7\.0 \(2026-12-28\)/.test(SRC) && /var FDC_VERSION = '1\.7\.0';/.test(SRC), 'version lockstep');
  ok(SRC.indexOf(' *   1.7.0: [FEED-GUARD]') > 0 && SRC.indexOf(' *   1.6.0: [PICK-PLACE]') > SRC.indexOf(' *   1.7.0: [FEED-GUARD]') &&
     SRC.indexOf(' *   1.5.0: [ONE-WORD]') > SRC.indexOf(' *   1.6.0: [PICK-PLACE]'), 'the new WHY block is first');
  ok(env.ctx.fdcGuardCoreOk_() === true, 'the 1.7.0 core');
});

test('S8 (1.1.0) the today line in Top_10_Investments!A3: written when empty, kept current, never over other text', () => {
  const env = makeEnv(world(), { props: { FDC_ONE_WORD: 'off' } });   // the 1.4.0 line (1.5.0: S18)
  env.ctx.fdcTick();
  const t10 = env.book.getSheetByName('Top_10_Investments');
  eq(t10._cells.get('3:1').v, 'TODAY (Today Action Plan 2026-11-16 08:41): BUY AX.US \u00b7 SELL none. The FINAL DECISION of every seat is in the FINAL DECISION column at the right; orders come from Today_Action_Plan - this page is the engine\'s research.');
  eq(t10._cells.get('3:1').setFontWeight, 'bold');
  env.book.getSheetByName('Final_Decisions').getRange(2, 2).setValue('WATCH');   // the plan changes
  env.ctx.fdcTick();
  ok(/BUY none/.test(t10._cells.get('3:1').v), 'kept current');
  const w = world(); w.Top_10_Investments[2][0] = 'something of the page';
  const e2 = makeEnv(w); const line = e2.ctx.fdcTick();
  eq(e2.book.getSheetByName('Top_10_Investments')._cells.get('3:1').v, 'something of the page', 'never over other text');
  ok(/A3: not empty, left/.test(line), line);
  const w3 = world(); delete w3.Final_Decisions;
  const e3 = makeEnv(w3); e3.ctx.fdcTick();
  const OFF = 'TODAY (Today Action Plan not read): DECISION UNAVAILABLE — CHECK ACTION PLAN (Final_Decisions not read: tab missing or empty). ' +
    'No order is shown here: take orders from Today_Action_Plan. The board below is the engine\'s research.';
  eq(e3.book.getSheetByName('Top_10_Investments')._cells.get('3:1').v, OFF, '1.7.0: without the decisions the line says so and names no order');
  // a written line goes when Final_Decisions is removed or renamed (Codex P2, #1003)
  env.book._s.delete('Final_Decisions');
  ok(/A3: decisions unavailable \(missing\)/.test(env.ctx.fdcTick()), 'reported');
  eq(t10._cells.get('3:1').v, OFF, 'no old decisions left on screen');
  ok(!t10._cells.get('3:1').f, 'a plain text then');
  // the readers' landmarks stay: row 2 status, row 4 panel, the seats header
  eq(t10._cells.get('2:2').v, 'Last run 2026-11-16 08:30'); eq(t10._cells.get('4:1').v, 'CONTROL PANEL');
});

test('S9 (1.1.0) a render stopped by Google is re-run once, in its own execution, in hours', () => {
  const stuck = 'Last run 2026-11-16 08:30:00 | status: running…';   // NOW = 09:00 Riyadh: 30 min
  const mk = (status, props, busy) => { const w = world(); w.Top_10_Investments[1][1] = status; return makeEnv(w, { props: props || {}, busy }); };
  const reruns = e => e.triggers.filter(t => t.h === 'fdcRerunTop10');
  let e = mk(stuck);
  ok(/re-run of the stopped 2026-11-16 08:30:00 render started/.test(e.ctx.fdcTick()), 'due');
  eq(reruns(e).length, 1, 'one one-off trigger'); eq(reruns(e)[0].after, 60000, 'a minute on'); eq(e.props.FDC_RERUN_FOR, '2026-11-16 08:30:00');
  e.ctx.fdcTick(); eq(reruns(e).length, 1, 'never twice for the same stopped run');
  // the handler removes its trigger, then runs the refresh
  let calls = 0; e.ctx.refreshDecisionTop10 = () => { calls++; };
  eq(e.ctx.fdcRerunTop10(), 'ran'); eq(calls, 1); eq(reruns(e).length, 0, 'removed itself');
  const e0 = mk(stuck); eq(e0.ctx.fdcRerunTop10(), 'missing', 'no refresh function in the project: reported, nothing thrown');
  for (const [status, props, busy, why] of [['Last run 2026-11-16 08:50:00 | status: running…', {}, false, '10 minutes is a render still going'],
      ['Last run 2026-11-16 08:00:00 | status: ok', {}, false, 'a finished render'], [stuck, { FDC_RERUN: 'off' }, false, 'off'], [stuck, {}, true, 'a busy lock decides nothing']]) {
    const x = mk(status, props, busy); x.ctx.fdcTick(); eq(reruns(x).length, 0, why);
  }
  const c = makeEnv(world()).ctx;
  ok(!c.fdcRerunDue_({ run: 'r', minutes: 90 }, '', 6, true) && !c.fdcRerunDue_({ run: 'r', minutes: 90 }, '', 23, true) && c.fdcRerunDue_({ run: 'r', minutes: 90 }, '', 22, true), 'only 07:00-23:00 Riyadh');
  // a scheduling failure clears the reservation, so the next tick tries again (Codex P2, #1003)
  const f = mk(stuck); let fail = true; const realNew = f.ctx.ScriptApp.newTrigger;
  f.ctx.ScriptApp.newTrigger = h => { if (fail) throw new Error('quota'); return realNew(h); };
  f.ctx.fdcTick();
  ok(!('FDC_RERUN_FOR' in f.props) && reruns(f).length === 0 && f.book.toasts.some(t => /could not be scheduled \(the next tick tries again\): quota/.test(t)), 'released');
  fail = false; f.ctx.fdcTick();
  eq(reruns(f).length, 1, 'scheduled on the next tick'); eq(f.props.FDC_RERUN_FOR, '2026-11-16 08:30:00');
  // the 10-minute trigger is never touched by the re-run bookkeeping
  const t = mk(stuck); t.ctx.fdcInstallTrigger(); eq(t.triggers.filter(x => x.h === 'fdcTick').length, 1); eq(reruns(t).length, 1);
});

test('S10 (1.2.0) a SKIPPED render (16 v1.30.0 [PAINT-BUDGET]) is re-run on the next tick, once, at most 4 a Riyadh day', () => {
  const PREV = 'Last run 2026-11-16 08:10:08 | status: ok | output: EXECUTABLE';
  const skipped = PREV + ' | SKIPPED render 2026-11-16 08:55:00 (out of time: t+331.9s, paint budget 300s) - the board below is the previous render, unchanged; nothing was cleared';
  const mk = (status, props) => { const w = world(); w.Top_10_Investments[1][1] = status; return makeEnv(w, { props: props || {} }); };
  const reruns = e => e.triggers.filter(t => t.h === 'fdcRerunTop10');
  const e = mk(skipped);   // NOW = 09:00 Riyadh: 5 minutes after the skip, no 20-minute wait
  ok(/re-run of the skipped 2026-11-16 08:55:00 render started/.test(e.ctx.fdcTick()), 'due at once');
  eq(reruns(e).length, 1, 'one one-off trigger'); eq(e.props.FDC_RERUN_FOR, 'skipped 2026-11-16 08:55:00'); eq(e.props.FDC_RERUN_DAY, '2026-11-16|1', 'counted');
  e.ctx.fdcTick(); eq(reruns(e).length, 1, 'never twice for the same skipped run'); eq(e.props.FDC_RERUN_DAY, '2026-11-16|1');
  const n = mk(skipped, { FDC_RERUN_DAY: '2026-11-16|3' }); n.ctx.fdcTick(); eq(reruns(n).length, 1, 'the 4th of the day runs'); eq(n.props.FDC_RERUN_DAY, '2026-11-16|4');
  for (const [props, why] of [[{ FDC_RERUN_DAY: '2026-11-16|4' }, 'the day cap'], [{ FDC_RERUN: 'off' }, 'off'], [{ FDC_RERUN_FOR: 'skipped 2026-11-16 08:55:00' }, 'already done']]) {
    const x = mk(skipped, props); x.ctx.fdcTick(); eq(reruns(x).length, 0, why);
  }
  const y = mk(skipped, { FDC_RERUN_DAY: '2026-11-15|4' }); y.ctx.fdcTick(); eq(reruns(y).length, 1, 'yesterday\'s count does not hold today'); eq(y.props.FDC_RERUN_DAY, '2026-11-16|1');
  // the stopped-run rule counts against the same cap
  const st = mk('Last run 2026-11-16 08:30:00 | status: running\u2026', { FDC_RERUN_DAY: '2026-11-16|4' }); st.ctx.fdcTick(); eq(reruns(st).length, 0, 'cap covers stopped runs');
  // a scheduling failure is not counted
  const f = mk(skipped); f.ctx.ScriptApp.newTrigger = () => { throw new Error('quota'); }; f.ctx.fdcTick();
  ok(!('FDC_RERUN_DAY' in f.props) && !('FDC_RERUN_FOR' in f.props), 'not counted, released');
  ok(f.book.toasts.some(t => /re-run of the skipped 2026-11-16 08:55:00 render could not be scheduled/.test(t)), 'toast names the skipped run');
  const c = makeEnv(world()).ctx;
  eq(c.fdcStuck_('Last run 2026-11-16 08:44:11 | status: running\u2026 | SKIPPED render 2026-11-16 08:50:00 (x)', Date.UTC(2026, 10, 16, 6, 0)).run, 'skipped 2026-11-16 08:50:00', 'the tail wins over running');
  ok(!c.fdcRerunDue_({ run: 's', minutes: 0, skipped: true }, '', 23, true), 'still 07:00-23:00 only');
  ok(/re-runs today 1\/4/.test(e.ctx.fdcStatus()), 'fdcStatus shows the count');
});

const HR_HEAD = ['Symbol', 'Name', 'Last session', 'Stock %', 'Market %', 'Sector %', 'Driver', 'Main news (last session)', 'Next session read', 'Up after similar days', 'Why', 'After the close'];
function hread(session, head) {
  head = head || HR_HEAD;
  const row = o => head.map(h => (h in o ? o[h] : ''));
  return [['HOLDING READ - what moved each holding last session, and the read for the next one'], ['Written 2026-11-18 00:40 Riyadh'], ['How to read: ...'], ['Score: 0 of 0'], [],
    head.slice(),
    row({ Symbol: 'DDI.US', Name: 'DoubleDown', 'Last session': session || '2026-11-17', 'Stock %': '+0.06%', 'Market %': '-1.00%', 'Sector %': '-0.80%', Driver: 'NORMAL RANGE',
          'Main news (last session)': 'No company item; market -1.00%', 'Next session read': 'PINNED BY AN OFFER', 'Up after similar days': '' }),
    row({ Symbol: 'GLPI.US', Name: 'Gaming', 'Last session': session || '2026-11-17', 'Stock %': '-1.84%', 'Market %': '-1.00%', 'Sector %': '-1.50%', Driver: 'SECTOR',
          'Main news (last session)': 'No company item; real estate -1.50%', 'Next session read': 'FURTHER FALL MORE LIKELY', 'Up after similar days': '39% of 77 (any day 52%)' })];
}
const worldR = o => world(Object.assign({ Holding_Read: hread() }, o || {}));
const KEY = 'TRIM(INDIRECT("R"&ROW()&"C2",FALSE))';
const at = L => 'INDEX(Holding_Read!$' + L + ':$' + L + ',MATCH(' + KEY + ',Holding_Read!$A:$A,0))';

test('S11 (1.3.0) Portfolio_Decision: the two Holding_Read columns right of FINAL DECISION, one formula pair per holding row', () => {
  const env = makeEnv(worldR());
  const sh = env.book.getSheetByName('Portfolio_Decision');
  const before = snapshot(sh, 27);
  const line = env.ctx.fdcTick();
  ok(/Portfolio_Decision: 3 row\(s\) in column AB · read: session 2026-11-17 in columns AC-AD/.test(line), line);
  eq(sh._cells.get('5:28').v, 'FINAL DECISION · Today Action Plan 2026-11-16 08:41 · shown until 14:41 Riyadh', 'the FINAL DECISION column is where it was');
  eq(sh._cells.get('5:29').v, 'LAST SESSION · what moved it · Holding Read, newest session 2026-11-17 · analysis, not an order');
  eq(sh._cells.get('5:30').v, 'NEXT SESSION READ · Holding Read, newest session 2026-11-17 · a count from its own history, not a forecast of size');
  eq(sh._cells.get('5:29').setBackground, '#1b2a41');
  eq(formulaRows(sh, 29).join(','), '6,7,8', 'what moved it: the three holding rows, not the sector table');
  eq(formulaRows(sh, 30).join(','), '6,7,8', 'next session read: the same rows');
  eq(sh._cells.get('6:29').f, '=IFERROR(IF(' + at('C') + '="","",' + at('C') + '&": ")&' + at('D') + '&" · "&' + at('G') + '&" — "&' + at('H') + ',"n/a — not on Holding_Read")', 'the cell starts with the session of its own row');
  eq(sh._cells.get('6:30').f, '=IFERROR(' + at('I') + '&IF(' + at('J') + '="",""," — closed up after similar days: "&' + at('J') + '),"n/a — not on Holding_Read")');
  eq(sh._cells.get('7:29').f, sh._cells.get('6:29').f, 'every row carries the same formula: it reads its own row\'s symbol');
  eq(JSON.stringify(snapshot(sh, 27)), JSON.stringify(before), 'every cell of the page itself (A:AA) is unchanged');
  eq(sh._widths[29], 430); eq(sh._widths[30], 300); eq(sh._cells.get('6:29').setFontSize, 9); ok(sh._cells.get('6:30').setWrap === true, 'wrapped');
  // Top_10_Investments holds candidates, not holdings: no Holding Read column there
  const t10 = env.book.getSheetByName('Top_10_Investments');
  ok(!colOf(t10, /^(LAST SESSION|NEXT SESSION READ)/) && formulaRows(t10, 33).length === 0 && formulaRows(t10, 34).length === 0, 'none on the Top 10');
  ok(/Top_10_Investments: 3 row\(s\) in column AF(?! · read)/.test(line), line);
  ok(!colOf(env.book.getSheetByName('My_Portfolio'), /^(LAST SESSION|NEXT SESSION READ)/) && env.book.getSheetByName('My_Portfolio').getLastColumn() === 6, 'My_Portfolio keeps its width');
});

test('S12 (1.3.0) columns by header name; session, OLD, not read; never a stale formula', () => {
  // a column added on the left of Holding_Read moves every letter; the tick follows the names
  const moved = ['Rank'].concat(HR_HEAD);
  let env = makeEnv(worldR({ Holding_Read: hread('2026-11-17', moved).map((r, i) => (i < 5 ? r : r)) }));
  env.ctx.fdcTick();
  let sh = env.book.getSheetByName('Portfolio_Decision');
  const at2 = L => 'INDEX(Holding_Read!$' + L + ':$' + L + ',MATCH(' + KEY + ',Holding_Read!$B:$B,0))';
  eq(sh._cells.get('6:29').f, '=IFERROR(IF(' + at2('D') + '="","",' + at2('D') + '&": ")&' + at2('E') + '&" · "&' + at2('H') + '&" — "&' + at2('I') + ',"n/a — not on Holding_Read")', 'one column to the right');
  // NOW is 16 Nov 09:00 Riyadh. A session 6 days back is OLD; 5 days is not (a long weekend)
  env = makeEnv(worldR({ Holding_Read: hread('2026-11-10') })); env.ctx.fdcTick();
  sh = env.book.getSheetByName('Portfolio_Decision');
  eq(sh._cells.get('5:29').v, 'LAST SESSION · what moved it · Holding Read, newest session 2026-11-10 · OLD (6 days) · analysis, not an order');
  eq(sh._cells.get('5:29').setBackground, '#b45309'); ok(/OLD \(6 days\)/.test(sh._cells.get('5:30').v), 'both headers say so');
  eq(formulaRows(sh, 29).length, 3, 'the cells still read the page: the header is the warning');
  env = makeEnv(worldR({ Holding_Read: hread('2026-11-11') })); env.ctx.fdcTick();
  ok(!/OLD/.test(env.book.getSheetByName('Portfolio_Decision')._cells.get('5:29').v), '5 days is not old');
  // a date cell instead of text (a hand edit) is read as its day
  const dated = hread(); dated[6][2] = new Date(Date.UTC(2026, 10, 12, 21, 0)); dated[7][2] = dated[6][2];   // 13 Nov 00:00 Riyadh
  env = makeEnv(worldR({ Holding_Read: dated })); env.ctx.fdcTick();
  ok(/session 2026-11-13 /.test(env.book.getSheetByName('Portfolio_Decision')._cells.get('5:29').v), env.book.getSheetByName('Portfolio_Decision')._cells.get('5:29').v);
  // a holding without a session (a fixed-income holding sorts first; a name with too little history) never hides the
  // others: the header takes the newest session of any row (Codex P2 on #1024)
  const undated = hread(); undated.splice(6, 0, HR_HEAD.map(h => ({ Symbol: '5023.SR', Name: 'Sukuk', Driver: 'n/a', 'Main news (last session)': 'Fixed income: no session read', 'Next session read': 'NO EDGE' }[h] || '')));
  undated[8][2] = '2026-11-16';   // the last row closed a day earlier (another market)
  env = makeEnv(worldR({ Holding_Read: undated }));
  ok(/read: session 2026-11-17 in columns AC-AD/.test(env.ctx.fdcTick()), 'the newest dated row, not the first row');
  sh = env.book.getSheetByName('Portfolio_Decision');
  ok(/newest session 2026-11-17 /.test(sh._cells.get('5:29').v), sh._cells.get('5:29').v);
  eq(formulaRows(sh, 29).join(',') + ';' + formulaRows(sh, 30).join(','), '6,7,8;6,7,8', 'every holding row keeps its formulas');
  eq(env.ctx.fdcReadFromValues_(undated).session, '2026-11-17');
  // no row carries a session at all: still shown, and the header says so instead of a date
  const none = hread().map((r, i) => (i > 5 ? r.map((v, j) => (j === 2 ? '' : v)) : r));
  env = makeEnv(worldR({ Holding_Read: none }));
  ok(/read: session \(none\) in columns AC-AD/.test(env.ctx.fdcTick()), 'no date to name');
  sh = env.book.getSheetByName('Portfolio_Decision');
  eq(sh._cells.get('5:29').v, 'LAST SESSION · what moved it · Holding Read, no dated session · analysis, not an order');
  eq(formulaRows(sh, 29).length, 3, 'the cells are still written'); eq(sh._cells.get('5:29').setBackground, '#1b2a41');
  // no tab: headers say so, no formula is written, and formulas of an earlier tick are removed
  env = makeEnv(worldR()); env.ctx.fdcTick();
  sh = env.book.getSheetByName('Portfolio_Decision');
  eq(formulaRows(sh, 29).length, 3);
  env.book._s.delete('Holding_Read');
  const line = env.ctx.fdcTick();
  ok(/Portfolio_Decision: 3 row\(s\) in column AB · read: headers only \(tab missing or empty\)/.test(line), line);
  eq(sh._cells.get('5:29').v, 'LAST SESSION · what moved it · Holding_Read not read (tab missing or empty)');
  eq(sh._cells.get('5:30').v, 'NEXT SESSION READ · Holding_Read not read (tab missing or empty)');
  eq(formulaRows(sh, 29).length + formulaRows(sh, 30).length, 0, 'no formula pointing at a missing tab');
  eq(formulaRows(sh, 28).join(','), '6,7,8', 'the FINAL DECISION column is not affected');
  // a page without the read table, or with no holding rows
  for (const [grid, why] of [[[['HOLDING READ'], ['Symbol', 'Name']], 'no read table on the page'], [hread().slice(0, 6), 'no holding rows']]) {
    const e = makeEnv(worldR({ Holding_Read: grid }));
    ok(e.ctx.fdcTick().indexOf('read: headers only (' + why + ')') > 0, why);
    eq(formulaRows(e.book.getSheetByName('Portfolio_Decision'), 29).length, 0, why);
  }
  // pure: the day count is in Riyadh calendar days
  const c = makeEnv(worldR()).ctx;
  eq(c.fdcSessionAgeD_('2026-11-17', Date.UTC(2026, 10, 17, 21, 30)), 1, '00:30 Riyadh on the 18th');
  eq(c.fdcSessionAgeD_('2026-11-17', Date.UTC(2026, 10, 17, 20, 30)), 0, '23:30 Riyadh on the 17th');
  eq(c.fdcSessionAgeD_('17 Nov', 0), null);
});

test('S13 (1.3.0) a second tick reuses the columns; colours; a header left elsewhere is cleared; rebuild; rollback', () => {
  const env = makeEnv(worldR());
  const sh = env.book.getSheetByName('Portfolio_Decision');
  const other = { spec: { text: 'theirs' }, getRanges: () => [sh.getRange(6, 1, 3, 1)] };
  sh.setConditionalFormatRules([other]);
  env.ctx.fdcTick(); env.ctx.fdcTick();
  const heads = []; for (const [k, x] of sh._cells) if (typeof x.v === 'string' && /^(FINAL DECISION|LAST SESSION|NEXT SESSION READ)/.test(x.v)) heads.push(k);
  eq(heads.sort().join(','), '5:28,5:29,5:30', 'one header each after two ticks');
  const rules = sh._rules();
  eq(rules.length, 1 + 9 + 11, 'the page\'s own rule, nine for FINAL DECISION, eleven for the read');
  ok(rules[0] === other, 'the page\'s rule kept first');
  eq(rules.slice(10).map(r => r.spec.text).join('|'), 'REBOUND MORE LIKELY|RISE MORE LIKELY|UP MORE LIKELY|FURTHER FALL MORE LIKELY|PULLBACK MORE LIKELY|DOWN MORE LIKELY|PINNED BY AN OFFER|EARNINGS DUE|NO EDGE|NOT ENOUGH HISTORY|n/a');
  ok(rules.slice(10).every(r => r.spec.ranges[0].getColumn() === 30 && r.spec.ranges[0].getRow() === 6 && r.spec.ranges[0].getNumRows() === 3), 'on the NEXT SESSION READ cells only');
  ok(rules.slice(1, 10).every(r => r.spec.ranges[0].getColumn() === 28), 'the FINAL DECISION rules stay on their column');
  // a Holding Read header left further right by another layout is cleared, with its cells
  sh.insertColumnsAfter(sh.getMaxColumns(), 6);
  sh.getRange(5, 33).setValue('NEXT SESSION READ · old place'); sh.getRange(6, 33).setValue('stale text');
  env.ctx.fdcTick();
  ok(!sh._cells.get('5:33') && !sh._cells.get('6:33'), 'cleared');
  eq(sh._cells.get('5:28').v.indexOf('FINAL DECISION'), 0, 'our own headers never push FINAL DECISION to the right');
  // a rebuilt page (cleared by its own script) gets all three columns back in the same place
  sh.getRange(1, 1, 40, 34).clear();
  pd().forEach((row, i) => row.forEach((v, j) => { if (v !== '') sh.getRange(i + 1, j + 1).setValue(v); }));
  env.ctx.fdcTick();
  eq(formulaRows(sh, 28).join(',') + ';' + formulaRows(sh, 29).join(',') + ';' + formulaRows(sh, 30).join(','), '6,7,8;6,7,8;6,7,8', 'back after a rebuild');
  // a page rebuilt with only the read headers left behind: FINAL DECISION goes back to its own column
  const e2 = makeEnv(worldR()); e2.ctx.fdcTick();
  const s2 = e2.book.getSheetByName('Portfolio_Decision');
  s2.getRange(5, 28, 4, 1).clear();
  e2.ctx.fdcTick();
  eq(colOf(s2, /^FINAL DECISION/).join(':'), '5:28'); eq(colOf(s2, /^LAST SESSION/).join(':'), '5:29');
  // rollback
  eq(env.ctx.fdcRemoveColumn()[1], 'Portfolio_Decision: removed from column AB and 2 Holding Read column(s) and 2 trial column(s)');
  eq(formulaRows(sh, 29).length + formulaRows(sh, 30).length + formulaRows(sh, 28).length, 0, 'all three gone');
  // a holding table with no rows: headers only
  const w = worldR(); w.Portfolio_Decision = [['MY PORTFOLIO - DECISION'], [''], PD_HEAD, [''], ['SECTOR SUMMARY']].map(r => pad(r, 26));
  const e3 = makeEnv(w);
  ok(/Portfolio_Decision: header only \(no rows\) · read: headers only \(no rows\)/.test(e3.ctx.fdcTick()), 'no rows');
});

const TL_HEAD = ['Symbol', 'Final decision', 'C-2 trial', 'News trial', 'Call day', 'News week', 'News until', 'Sector'];
function tlabels(callDay, head, until) {
  head = head || TL_HEAD;
  const row = o => head.map(h => (h in o ? o[h] : ''));
  const day = callDay === undefined ? '2026-11-16' : callDay, upto = until === undefined ? '2026-11-22' : until;
  return [['TRIAL LABELS - what the two open trials would do with each stock. OBSERVE ONLY: not a decision, not an order.'], ['Built 2026-11-16 08:05 Riyadh'],
    ['C-2 ...'], ['NEWS ...'], [], head.slice(),
    row({ Symbol: 'AX.US', 'Final decision': 'BUY', 'C-2 trial': 'KEEPS (all horizons) - analyst upside +20.0%, 1st of 4 eligible US calls, top 2 kept',
          'News trial': 'AVOIDED - Financials: political events AVOIDED, events + news themes AVOIDED', 'Call day': day, 'News week': '2026-11-09', 'News until': upto, Sector: 'Financials' }),
    row({ Symbol: 'DDI.US', 'Final decision': 'HOLD', 'C-2 trial': 'NO BUY CALL - none on 16 Nov; C-2 judges buy calls only',
          'News trial': 'FAVOURED - Communication Services: political events FAVOURED', 'Call day': day, 'News week': '2026-11-09', 'News until': upto, Sector: 'Communication Services' })];
}
const worldT = o => worldR(Object.assign({ Trial_Labels: tlabels() }, o || {}));
const atT = (L, S) => 'INDEX(Trial_Labels!$' + L + ':$' + L + ',MATCH(TRIM(INDIRECT("R"&ROW()&"C2",FALSE)),Trial_Labels!$' + (S || 'A') + ':$' + (S || 'A') + ',0))';

test('S14 (1.4.0) the two Trial_Labels columns: Top 10 right of FINAL DECISION, Portfolio_Decision right of the Holding Read', () => {
  const env = makeEnv(worldT());
  const t10 = env.book.getSheetByName('Top_10_Investments'), pdS = env.book.getSheetByName('Portfolio_Decision');
  const b10 = snapshot(t10, 30), bpd = snapshot(pdS, 27);
  const line = env.ctx.fdcTick();
  ok(/Top_10_Investments: 3 row\(s\) in column AF · trials: calls of 2026-11-16 in columns AG-AH/.test(line), line);
  ok(/Portfolio_Decision: 3 row\(s\) in column AB · read: session 2026-11-17 in columns AC-AD · trials: calls of 2026-11-16 in columns AE-AF/.test(line), line);
  const HC2 = 'C-2 TRIAL · buy calls of 2026-11-16 · observe only, not a decision or an order';
  const HNW = 'NEWS TRIAL · news week of 2026-11-09 · observe only, not a decision or an order';
  eq(t10._cells.get('19:33').v, HC2); eq(t10._cells.get('19:34').v, HNW);
  eq(pdS._cells.get('5:31').v, HC2); eq(pdS._cells.get('5:32').v, HNW);
  eq(t10._cells.get('19:33').setBackground, '#4527a0', 'violet: never the decision colours');
  eq(formulaRows(t10, 33).join(',') + ';' + formulaRows(t10, 34).join(','), '20,21,22;20,21,22', 'the three seat rows');
  eq(formulaRows(pdS, 31).join(',') + ';' + formulaRows(pdS, 32).join(','), '6,7,8;6,7,8', 'the three holding rows, not the sector table');
  eq(t10._cells.get('20:33').f, '=IFERROR(' + atT('C') + '&"","n/a — not on Trial_Labels")');
  eq(t10._cells.get('20:34').f, '=IFERROR(' + atT('D') + '&"","n/a — not on Trial_Labels")');
  eq(t10._cells.get('21:33').f, t10._cells.get('20:33').f, 'every row carries the same formula: it reads its own row\'s symbol');
  eq(pdS._cells.get('6:31').f, t10._cells.get('20:33').f, 'both pages: Symbol in column B');
  eq(JSON.stringify(snapshot(t10, 30)) === JSON.stringify(b10) || (() => { const a = snapshot(t10, 30); delete a['3:1']; const b = Object.assign({}, b10); delete b['3:1'];
    if (a['18:1']) a['18:1'] = JSON.stringify({ v: t10._cells.get('18:1').v });   // 1.5.0: a note on the feed line, its value unchanged (S19)
    return JSON.stringify(a) === JSON.stringify(b); })(), true, 'Top 10: the page itself is unchanged');
  eq(JSON.stringify(snapshot(pdS, 27)), JSON.stringify(bpd), 'Portfolio_Decision: A:AA unchanged');
  eq(colOf(t10, /^FINAL DECISION/).join(':'), '19:32', 'FINAL DECISION stays in AF');
  eq(colOf(pdS, /^FINAL DECISION/).join(':') + ' ' + colOf(pdS, /^LAST SESSION/).join(':'), '5:28 5:29', 'and the Holding Read where they were');
  eq(t10._widths[33], 340); eq(t10._widths[34], 380); eq(t10._cells.get('20:33').setFontSize, 9); ok(t10._cells.get('20:34').setWrap === true, 'wrapped');
  const mpS = env.book.getSheetByName('My_Portfolio');
  ok(!colOf(mpS, /^(C-2 TRIAL|NEWS TRIAL)/) && mpS.getLastColumn() === 6, 'My_Portfolio keeps its width');
});

test('S15 (1.4.0) by header name; call day and news week; OLD; not read; never a stale formula', () => {
  // a column added on the left of Trial_Labels moves every letter; the tick follows the names
  let env = makeEnv(worldT({ Trial_Labels: tlabels('2026-11-16', ['Rank'].concat(TL_HEAD)) }));
  env.ctx.fdcTick();
  let t10 = env.book.getSheetByName('Top_10_Investments');
  eq(t10._cells.get('20:33').f, '=IFERROR(' + atT('D', 'B') + '&"","n/a — not on Trial_Labels")', 'one column to the right');
  // NOW is 16 Nov 09:00 Riyadh: calls of 12 Nov are 4 days old (OLD), of 13 Nov 3 days (not)
  env = makeEnv(worldT({ Trial_Labels: tlabels('2026-11-12') })); env.ctx.fdcTick();
  t10 = env.book.getSheetByName('Top_10_Investments');
  eq(t10._cells.get('19:33').v, 'C-2 TRIAL · buy calls of 2026-11-12 · OLD (4 days) · observe only, not a decision or an order');
  eq(t10._cells.get('19:33').setBackground, '#b45309'); eq(formulaRows(t10, 33).length, 3, 'the cells still read the tab: the header is the warning');
  env = makeEnv(worldT({ Trial_Labels: tlabels('2026-11-13') })); env.ctx.fdcTick();
  ok(!/OLD/.test(env.book.getSheetByName('Top_10_Investments')._cells.get('19:33').v), '3 days is not old');
  // a date cell instead of text is read as its day; the newest call day of any row is shown
  const dated = tlabels(); dated[6][4] = new Date(Date.UTC(2026, 10, 14, 21, 0)); dated[7][4] = '2026-11-14';   // 15 Nov 00:00 Riyadh
  env = makeEnv(worldT({ Trial_Labels: dated })); env.ctx.fdcTick();
  ok(/buy calls of 2026-11-15 /.test(env.book.getSheetByName('Top_10_Investments')._cells.get('19:33').v), 'a Date cell');
  // no call day and no news week on the tab
  const blank = tlabels(''); blank[6][5] = ''; blank[7][5] = '';
  env = makeEnv(worldT({ Trial_Labels: blank })); env.ctx.fdcTick();
  t10 = env.book.getSheetByName('Top_10_Investments');
  eq(t10._cells.get('19:33').v, 'C-2 TRIAL · no call day · observe only, not a decision or an order');
  eq(t10._cells.get('19:34').v, 'NEWS TRIAL · no news tilt in force · observe only, not a decision or an order');
  // no tab: headers say so, no formula, and formulas of an earlier tick are removed
  env = makeEnv(worldT()); env.ctx.fdcTick();
  t10 = env.book.getSheetByName('Top_10_Investments');
  eq(formulaRows(t10, 33).length, 3);
  env.book._s.delete('Trial_Labels');
  const line = env.ctx.fdcTick();
  ok(/Top_10_Investments: 3 row\(s\) in column AF · trials: headers only \(tab missing or empty\)/.test(line), line);
  eq(t10._cells.get('19:33').v, 'C-2 TRIAL · Trial_Labels not read (tab missing or empty)');
  eq(t10._cells.get('19:34').v, 'NEWS TRIAL · Trial_Labels not read (tab missing or empty)');
  eq(formulaRows(t10, 33).length + formulaRows(t10, 34).length, 0, 'no formula pointing at a missing tab');
  eq(formulaRows(t10, 32).join(','), '20,21,22', 'the FINAL DECISION column is not affected');
  // a tab without the label table, or with no stock rows
  for (const [grid, why] of [[[['TRIAL LABELS'], ['Symbol', 'C-2 trial']], 'no label table on the tab'], [tlabels().slice(0, 6), 'no stock rows']]) {
    const e = makeEnv(worldT({ Trial_Labels: grid }));
    ok(e.ctx.fdcTick().indexOf('trials: headers only (' + why + ')') > 0, why);
    eq(formulaRows(e.book.getSheetByName('Portfolio_Decision'), 31).length, 0, why);
  }
  // pure: the newest call day and news week over the rows; a label cell is never read as a symbol
  const c = makeEnv(worldT()).ctx;
  const two = tlabels(); two[7][4] = '2026-11-17'; two[6][5] = '2026-11-02';
  const r = c.fdcTrialsFromValues_(two);
  eq(r.callDay + ' ' + r.newsWeek, '2026-11-17 2026-11-09');
  const lab = tlabels(); lab.push(['No stock could be read from Final_Decisions', '', '', '', '2026-11-20', '', '']);
  eq(c.fdcTrialsFromValues_(lab).callDay, '2026-11-16', 'a sentence in the Symbol column is not a stock');
});

test('S16 (1.4.0) colours of their own; a second tick reuses the columns; a header left elsewhere; rebuild; rollback', () => {
  const env = makeEnv(worldT());
  const sh = env.book.getSheetByName('Top_10_Investments');
  const other = { spec: { text: 'theirs' }, getRanges: () => [sh.getRange(20, 11, 3, 1)] };
  sh.setConditionalFormatRules([other]);
  env.ctx.fdcTick(); env.ctx.fdcTick();
  const heads = []; for (const [k, x] of sh._cells) if (typeof x.v === 'string' && /^(FINAL DECISION|C-2 TRIAL|NEWS TRIAL)/.test(x.v)) heads.push(k);
  eq(heads.sort().join(','), '19:32,19:33,19:34', 'one header each after two ticks');
  const rules = sh._rules();
  eq(rules.length, 1 + 9 + 5 + 7 + 6, 'the page\'s rule, nine for FINAL DECISION, five for C-2, seven for the news, six of [ONE-WORD]');
  ok(rules[0] === other, 'the page\'s rule kept first');
  eq(rules.slice(10, 15).map(r => r.spec.text).join('|'), 'KEEPS|PARTLY|DROPS|NO |n/a');
  eq(rules.slice(15, 22).map(r => r.spec.text).join('|'), 'FAVOURED|AVOIDED|MIXED|NEUTRAL|NO |EXPIRED|n/a');
  ok(rules.slice(10, 15).every(r => r.spec.ranges[0].getColumn() === 33 && r.spec.ranges[0].getRow() === 20 && r.spec.ranges[0].getNumRows() === 3), 'C-2 rules on the C-2 cells');
  ok(rules.slice(15, 22).every(r => r.spec.ranges[0].getColumn() === 34), 'news rules on the news cells');
  ok(rules.slice(22).every(r => /fdc-one-word/.test(r.spec.formula)), '[ONE-WORD]: its six rules last');
  ok(!rules.slice(10, 22).some(r => /^#(e6f4ea|fdecea)$/.test(r.spec.bg)), 'never the BUY green or the SELL red');
  // Portfolio_Decision: FINAL DECISION, the read and the trials, each with their own rules
  const pdS = env.book.getSheetByName('Portfolio_Decision');
  eq(pdS._rules().length, 9 + 11 + 5 + 7);
  // a trial header left further right by another layout is cleared, with its cells
  sh.insertColumnsAfter(sh.getMaxColumns(), 6);
  sh.getRange(19, 37).setValue('NEWS TRIAL · old place'); sh.getRange(20, 37).setValue('stale text');
  env.ctx.fdcTick();
  ok(!sh._cells.get('19:37') && !sh._cells.get('20:37'), 'cleared');
  eq(colOf(sh, /^FINAL DECISION/).join(':'), '19:32', 'our own headers never push FINAL DECISION to the right');
  // a rebuilt page (cleared by its own script) gets the columns back in the same place
  sh.getRange(1, 1, 40, 36).clear();
  top10().forEach((row, i) => row.forEach((v, j) => { if (v !== '') sh.getRange(i + 1, j + 1).setValue(v); }));
  env.ctx.fdcTick();
  eq(formulaRows(sh, 32).join(',') + ';' + formulaRows(sh, 33).join(',') + ';' + formulaRows(sh, 34).join(','), '20,21,22;20,21,22;20,21,22', 'back after a rebuild');
  // rollback
  const out = env.ctx.fdcRemoveColumn();
  eq(out[0], 'Top_10_Investments: removed from column AF and 2 trial column(s)');
  eq(out[1], 'Portfolio_Decision: removed from column AB and 2 Holding Read column(s) and 2 trial column(s)');
  eq(formulaRows(sh, 33).length + formulaRows(sh, 34).length + formulaRows(pdS, 31).length + formulaRows(pdS, 32).length, 0, 'all gone');
  ok(!colOf(sh, /^(C-2 TRIAL|NEWS TRIAL)/) && !colOf(pdS, /^(C-2 TRIAL|NEWS TRIAL)/), 'headers gone');
  // only trial headers left (FINAL DECISION removed by hand): the rollback still takes them
  const e2 = makeEnv(worldT()); e2.ctx.fdcTick();
  const s2 = e2.book.getSheetByName('Top_10_Investments');
  s2.getRange(19, 32, 4, 1).clear();
  eq(e2.ctx.fdcRemoveColumn()[0], 'Top_10_Investments: no column (2 trial column(s) removed)');
  ok(!colOf(s2, /^(C-2 TRIAL|NEWS TRIAL)/), 'gone');
});

test('S17 (1.4.0, Codex P2 on #1036) news labels past the end of their window say EXPIRED; C-2 untouched', () => {
  // NOW is 16 Nov 09:00 Riyadh. A window that ended on the 15th has expired; one ending today has not
  let env = makeEnv(worldT({ Trial_Labels: tlabels('2026-11-16', undefined, '2026-11-15') }));
  const line = env.ctx.fdcTick();
  ok(/trials: calls of 2026-11-16, news EXPIRED in columns AG-AH/.test(line), line);
  const t10 = env.book.getSheetByName('Top_10_Investments');
  eq(t10._cells.get('19:34').v, 'NEWS TRIAL · news week of 2026-11-09 · EXPIRED (its window ended 2026-11-15; Trial_Labels not rebuilt since) · observe only, not a decision or an order');
  eq(t10._cells.get('19:34').setBackground, '#b45309', 'the news header is amber');
  eq(t10._cells.get('19:33').setBackground, '#4527a0', 'the C-2 header is not');
  eq(t10._cells.get('20:34').f, '="EXPIRED — the news window ended 2026-11-15; Trial_Labels has not been rebuilt since"', 'no old tilt is shown');
  eq(formulaRows(t10, 34).join(','), '20,21,22', 'on every seat row');
  eq(t10._cells.get('20:33').f, '=IFERROR(' + atT('C') + '&"","n/a — not on Trial_Labels")', 'the C-2 cells read the tab as before');
  const pdS = env.book.getSheetByName('Portfolio_Decision');
  ok(/^="EXPIRED/.test(pdS._cells.get('6:32').f), 'Portfolio_Decision too');
  ok(pdS._rules().some(r => r.spec.text === 'EXPIRED' && r.spec.ranges[0].getColumn() === 32), 'grey, by its own rule');
  // the tab rebuilt with the next window: the labels come back on the next tick
  env.book._s.set('Trial_Labels', makeSheet('Trial_Labels', tlabels('2026-11-16', undefined, '2026-11-22')));
  env.ctx.fdcTick();
  eq(t10._cells.get('20:34').f, '=IFERROR(' + atT('D') + '&"","n/a — not on Trial_Labels")');
  ok(!/EXPIRED/.test(t10._cells.get('19:34').v), 'header current again');
  // the last day of the window is still inside it; no window at all is never 'expired'
  env = makeEnv(worldT({ Trial_Labels: tlabels('2026-11-16', undefined, '2026-11-16') })); env.ctx.fdcTick();
  ok(!/EXPIRED/.test(env.book.getSheetByName('Top_10_Investments')._cells.get('19:34').v), 'today is the last day');
  env = makeEnv(worldT({ Trial_Labels: tlabels('2026-11-16', undefined, '') })); env.ctx.fdcTick();
  ok(!/EXPIRED/.test(env.book.getSheetByName('Top_10_Investments')._cells.get('19:34').v), 'no window, nothing to expire');
  const c = env.ctx;
  ok(!c.fdcNewsExpired_({ ok: false, newsUntil: '2026-11-01' }, Date.UTC(2026, 10, 16, 6, 0)), 'an unread tab is not called expired');
  ok(c.fdcNewsExpired_({ ok: true, newsUntil: '2026-11-15' }, Date.UTC(2026, 10, 15, 21, 0)), '00:00 Riyadh on the 16th');
  ok(!c.fdcNewsExpired_({ ok: true, newsUntil: '2026-11-15' }, Date.UTC(2026, 10, 15, 20, 59)), '23:59 Riyadh on the 15th');
});

// ----------------------------------------------------------------------------- 1.5.0 [ONE-WORD]
function mainPage(rows) {   // the live layout: panel, KPIs at rows 14-16, the feed line at row 18, the seats from row 19
  const g = [['TOP 10 INVESTMENTS — DECISION'], ['Status:', 'Last run 2026-11-29 14:13:00 | status: ok | output: HELD'], [''], ['CONTROL PANEL'], ['Cash Available (SAR)', 30688]];
  while (g.length < 13) g.push(['']);
  g.push(['KPIs']);
  g.push(['Entered cash (SAR)', 'Exp. Gain TP1 (SAR)', 'Selected', 'Blended Reliability', 'Blended R/R (TP2)', 'Scanned', 'Passed']);
  g.push([22610, '—', '0 exec + 5 fast-track suspended + 4 grace / 10', '', '', 9727, 10]);
  g.push(['']);
  g.push(['ℹ FEED ACTIONABLE — HELD (verdict age 468m) — SELECTED — 0 EXECUTABLE TICKETS + 5 FAST-TRACK (SIZING SUSPENDED) + 4 GRACE-HELD (NO PLAN TODAY)']);
  g.push(T10_HEAD);
  (rows || [['BBB.US', 0, 0], ['CCC.US', 0, 0], ['DDD.US', 0, 0]]).forEach((s, i) => g.push(pad([i + 1, s[0], 'Name ' + i, 'NYSE', 'Ind', 'USD', 3.75, 40, 150, '', s[1], s[2]], 30)));
  g.push(['']); g.push(['ALL QUALIFIED — INVEST opportunity set (3)']);
  return g.map(r => pad(r, 30));
}
function finalsOW(rows, at) {
  const head = ['Symbol', 'Decision', 'Do today', 'Qty', 'Limit', 'Stop', 'Cost SAR', 'Why', 'Rule of record', 'Other', 'Analysis differs on', 'Decided At (Riyadh)', 'Version'];
  const todo = r => r[5] !== undefined ? r[5] : r[1] === 'BUY' ? 'Buy ' + r[2] + ' shares with a limit between ' + String(r[3]).replace(' - ', ' and ') + '; place the stop at ' + r[4].toFixed(2) + '.'
    : r[1] === 'SELL' ? 'Sell all ' + r[2] + '.' : 'Hold.';   // today_action_plan.py's own wording
  return [head].concat(rows.map(r => [r[0], r[1], todo(r), r[2] || '', r[3] || '', r[4] || '', '', '', 'Daily Plan', '', 'none', at || '2026-11-29 14:42', '1.9.0']));
}
const OW_NOW = Date.UTC(2026, 10, 29, 11, 50);   // 14:50 Riyadh
function envOW(o, opts) {
  const w = Object.assign({ Top_10_Investments: mainPage(), Portfolio_Decision: pd(), My_Portfolio: mp(),
    Final_Decisions: finalsOW([['BBB.US', 'BUY', 99, '28.01 - 29.17', 26.5696], ['CCC.US', 'BUY', 71, '38.88 - 40.48', 36.8736], ['DDD.US', 'WATCH']]) }, o || {});
  const env = makeEnv(w, opts);
  env.ctx.Date = class extends Date { constructor(...a) { if (a.length === 0) super(OW_NOW); else super(...a); } static now() { return OW_NOW; } };
  vm.runInContext('Date = this.Date;', env.ctx);
  return env;
}

test('S18 (1.5.0) row 3 names each order in the plan\'s own words (its Do today); off is the 1.4.0 line', () => {
  let env = envOW();
  const line = env.ctx.fdcTick();
  const a3 = env.book.getSheetByName('Top_10_Investments')._cells.get('3:1');
  eq(a3.v, 'TODAY (Today Action Plan 2026-11-29 14:42): BUY BBB.US - Buy 99 shares with a limit between 28.01 and 29.17; place the stop at 26.57 | ' +
    'CCC.US - Buy 71 shares with a limit between 38.88 and 40.48; place the stop at 36.87 · SELL none. ' +
    'These are today\'s orders (Today_Action_Plan). The feed line, the KPIs and Ticket SAR / Shares below are the engine\'s research sizing and do not change them; ' +
    'each seat\'s decision is in the FINAL DECISION column at the right.');
  eq(a3.setBackground, '#e6f4ea'); eq(a3.setFontColor, '#2e7d32'); ok(/A3: today line \(2 buy, 0 sell\)/.test(line), line);
  ok(!/FEED|SELECTED|EXECUTABLE TICKET/.test(a3.v), 'never the words the readers look for in the feed line');
  env = envOW({ Final_Decisions: finalsOW([['DDD.US', 'WATCH'], ['EEE.US', 'SELL', 5]]) });
  env.ctx.fdcTick();
  const s3 = env.book.getSheetByName('Top_10_Investments')._cells.get('3:1');
  ok(/: BUY none · SELL EEE\.US - Sell all 5\. These are today's orders/.test(s3.v), s3.v); eq(s3.setBackground, '#fdecea');
  // Codex P1 on #1121: a TAKE PROFIT row carries the whole position in Qty; the line says what the plan says - half
  env = envOW({ Final_Decisions: finalsOW([['EEE.US', 'SELL', 10, '', 80, 'Sell half (5 shares); keep a stop at 80.00 on the rest.']]) });
  env.ctx.fdcTick();
  const h3 = env.book.getSheetByName('Top_10_Investments')._cells.get('3:1').v;
  ok(/: BUY none · SELL EEE\.US - Sell half \(5 shares\); keep a stop at 80\.00 on the rest\. These are today's orders/.test(h3), h3);
  ok(!/EEE\.US 10/.test(h3), 'never the whole position as the order');
  // a buy already working at the broker asks for nothing new
  env = envOW({ Final_Decisions: finalsOW([['BBB.US', 'BUY', 99, '28.01 - 29.17', 26.5696, 'The buy order is working at IBKR (99 shares); nothing new to place.']]) });
  env.ctx.fdcTick();
  ok(/: BUY BBB\.US - The buy order is working at IBKR \(99 shares\); nothing new to place · SELL none\./.test(env.book.getSheetByName('Top_10_Investments')._cells.get('3:1').v), 'working order');
  env = envOW({ Final_Decisions: finalsOW([['DDD.US', 'WATCH']]) });
  env.ctx.fdcTick();
  const n3 = env.book.getSheetByName('Top_10_Investments')._cells.get('3:1');
  ok(/: BUY none · SELL none\. No new order today; the board below is the engine's research\.$/.test(n3.v), n3.v); eq(n3.setBackground, '#eef1f5');
  env = envOW({}, { props: { FDC_ONE_WORD: 'off' } });
  env.ctx.fdcTick();
  ok(/: BUY BBB\.US, CCC\.US · SELL none\. The FINAL DECISION of every seat/.test(env.book.getSheetByName('Top_10_Investments')._cells.get('3:1').v), 'off: 1.4.0');
});

test('S19 (1.5.0) engine and plan differ: the feed line and the KPI cell marked engine research; agree: unmarked', () => {
  const env = envOW();
  const sh = env.book.getSheetByName('Top_10_Investments');
  const before = snapshot(sh, 30);
  const line = env.ctx.fdcTick();
  ok(/one word: plan BUY 2, engine 0 sized - the feed line and KPI marked engine research/.test(line), line);
  const feed = sh._cells.get('18:1'), kpi = sh._cells.get('16:3');
  eq(feed.note, 'ENGINE RESEARCH, NOT TODAY\'S ORDERS - the engine\'s own feed and sizing (it sizes no ticket). Today\'s orders are the Today Action Plan\'s: ' +
    'row 3 and the FINAL DECISION column carry them with their shares, limit and stop, and say so when they are no longer current.');   // 1.7.0: a note cannot expire, so it names no order
  eq(kpi.note, feed.note);
  const grey = sh._rules().filter(r => r.spec.formula === '=LEN("fdc-one-word")>0');
  eq(grey.length, 1); eq(grey[0].spec.fg, '#6b7785'); eq(grey[0].spec.italic, true); eq(grey[0].spec.bg, '#f1f3f4');
  eq(grey[0].spec.ranges.map(r => [r.getRow(), r.getColumn(), r.getNumRows(), r.getNumColumns()].join(':')).join('|'), '18:1:1:30|16:3:1:1', 'the feed line across the seats table, and the KPI cell');
  const after = snapshot(sh, 30); delete after['3:1'];
  for (const k of ['16:3', '18:1']) after[k] = JSON.stringify({ v: sh._cells.get(k).v });
  eq(JSON.stringify(after), JSON.stringify(before), 'no value or formula of the page changes');
  // the engine sizes the plan's two buys: they agree, the rule and the notes go
  sh.getRange(20, 11).setValue(10828); sh.getRange(20, 12).setValue(99); sh.getRange(21, 11).setValue(10778); sh.getRange(21, 12).setValue(71);
  const l2 = env.ctx.fdcTick();
  ok(/plan BUY 2, engine 2 sized - they agree/.test(l2), l2);
  ok(!sh._cells.get('18:1').note && !sh._cells.get('16:3').note, 'notes gone');
  eq(sh._rules().filter(r => r.spec.formula === '=LEN("fdc-one-word")>0').length, 0, 'grey rule gone');
  // a note somebody else wrote on the feed line is never taken off
  sh.getRange(18, 1).setNote('the owner\'s own note');
  env.ctx.fdcTick();
  eq(sh._cells.get('18:1').note, 'the owner\'s own note');
});

test('S20 (1.5.0) the seats: decision colours from Final_Decisions, one set of rules per tick', () => {
  const env = envOW();
  const sh = env.book.getSheetByName('Top_10_Investments');
  const theirs = { spec: { text: 'theirs' }, getRanges: () => [sh.getRange(20, 3, 3, 1)] };
  sh.setConditionalFormatRules([theirs]);
  env.ctx.fdcTick(); env.ctx.fdcTick(); env.ctx.fdcTick();
  const mine = sh._rules().filter(r => /fdc-one-word/.test(r.spec.formula || ''));
  eq(mine.length, 6, 'grey + row 3 + sell + buy + unsized + the research ticket (1.7.0), once');
  const G = env.ctx.fdcGuard_(checkId(env), true), R = checkRange(env, 'B'), NUM = env.ctx.fdcNumF_('$K20') + '*' + env.ctx.fdcNumF_('$L20');
  ok(sh._rules()[0] === theirs, 'the page\'s own rule kept');
  const by = f => mine.filter(r => r.spec.formula.indexOf(f) > 0)[0];
  const buy = by('="BUY")'), sell = by('="SELL")'), uns = by('=0)');
  eq(buy.spec.formula, '=AND(LEN("fdc-one-word")>0,NOT(' + G + '),IFERROR(VLOOKUP(TRIM($B20),INDIRECT("' + R + '"),2,FALSE),"")="BUY")');
  eq(buy.spec.bg, '#e6f4ea'); eq(buy.spec.bold, true); eq(sell.spec.bg, '#fdecea');
  eq(buy.spec.ranges.map(r => [r.getRow(), r.getColumn(), r.getNumRows(), r.getNumColumns()].join(':')).join('|'), '20:1:3:2', 'Rank and Symbol of the seat rows');
  eq(uns.spec.formula, '=AND(LEN("fdc-one-word")>0,NOT(' + G + '),IFERROR(VLOOKUP(TRIM($B20),INDIRECT("' + R + '"),2,FALSE),"")="BUY",' + NUM + '=0)');
  eq(uns.spec.ranges.map(r => [r.getRow(), r.getColumn(), r.getNumRows(), r.getNumColumns()].join(':')).join('|'), '20:11:3:2', 'Ticket SAR and Shares');
  eq(uns.spec.italic, true); eq(uns.spec.fg, '#6b7785');
  const res = by('<>"BUY"))');   // 1.7.0: the engine's sized ticket of a seat that is not the plan's buy reads as research
  eq(res.spec.formula, '=AND(LEN("fdc-one-word")>0,' + NUM + '>0,OR(' + G + ',IFERROR(VLOOKUP(TRIM($B20),INDIRECT("' + R + '"),2,FALSE),"")<>"BUY"))');
  eq(res.spec.ranges.map(r => [r.getRow(), r.getColumn(), r.getNumRows(), r.getNumColumns()].join(':')).join('|'), '20:11:3:2|20:23:3:1|20:30:3:1', 'Ticket SAR and Shares, Funds From, Advisor Note');
  eq(res.spec.italic, true); eq(res.spec.fg, '#6b7785'); eq(res.spec.bg, '#f1f3f4');
  const off = by('SEARCH("DECISION UNAVAILABLE",$A$3)');
  eq(off.spec.ranges.map(r => [r.getRow(), r.getColumn(), r.getNumRows(), r.getNumColumns()].join(':')).join('|'), '3:1:1:1', 'row 3 alone');
  // the FINAL DECISION column keeps its own nine rules
  eq(sh._rules().filter(r => r.spec.text && r.spec.text !== 'theirs').length, 9);
});

test('S21 (1.5.0) OLD decisions mark nothing; off and the rollback take this file\'s rules and notes off', () => {
  let env = envOW({ Final_Decisions: finalsOW([['BBB.US', 'BUY', 99, '28.01 - 29.17', 26.57]], '2026-11-29 05:00') });
  let line = env.ctx.fdcTick();
  let sh = env.book.getSheetByName('Top_10_Investments');
  ok(/one word: decisions unavailable, the engine sizes no ticket/.test(line) && /decisions UNAVAILABLE \(expired\)/.test(line), line);
  const left = sh._rules().filter(r => /fdc-one-word/.test(r.spec.formula || '')).map(r => r.spec.formula);
  ok(!sh._cells.get('18:1').note && left.length === 2 && left.every(f => !/"(BUY|SELL)"/.test(f)), '1.7.0: no order colour; row 3\'s rule and the research-ticket rule stay, and no ticket is sized');
  env = envOW();
  env.ctx.fdcTick();
  sh = env.book.getSheetByName('Top_10_Investments');
  ok(sh._cells.get('18:1').note && sh._rules().some(r => /fdc-one-word/.test(r.spec.formula || '')), 'marked');
  env.props.FDC_ONE_WORD = 'off';
  line = env.ctx.fdcTick();
  ok(/one word: 6 rule\(s\) taken off/.test(line), line);
  ok(!sh._cells.get('18:1').note && !sh._cells.get('16:3').note && sh._rules().every(r => !/fdc-one-word/.test(r.spec.formula || '')), 'off: gone');
  delete env.props.FDC_ONE_WORD;
  env.ctx.fdcTick();
  const out = env.ctx.fdcRemoveColumn();
  ok(out.indexOf('one word: 6 rule(s) taken off') >= 0, out.join(' | '));
  ok(!sh._cells.get('18:1').note && sh._rules().every(r => !/fdc-one-word/.test(r.spec.formula || '')), 'rollback: gone');
  ok(env.ctx.fdcOneCoreOk_() === true && env.ctx.fdcCoreOk_() === true, 'self-test');
});

// ----------------------------------------------------------------------------- 1.6.0 [PICK-PLACE]
const Q_HEAD = ['Rank', 'Symbol', 'Name', 'Market', 'Sector', 'ROI % (TP1)', 'Engine ROI % (12M)', 'Ann ROI %', 'R/R (TP2)', 'Rel', 'DQ', 'Risk', 'Score', 'Selected', 'Why Not Selected'];
const WHY_AWAIT = 'stability: awaiting confirmation (1/3 days) \u2014 qualified on merit, seat withheld until confirmed';
const Q_ROWS = [[1, 'QAA.US', 'Held target (analyst_lkg:8h) \u2014 no new money until the provider leg returns'],
  [2, 'BBB.US', 'Held research seat \u2014 RESEARCH (NO ALLOCATION); stability: ACTIVE (day 5); no executable allocation today'],
  [3, 'QCC.US', WHY_AWAIT], [4, 'PPP.US', WHY_AWAIT], [5, 'QEE.US', '']];
function mainPageQ(seats, qrows) {   // the live layout: the seats, a blank row, the ALL QUALIFIED title, its header and its rows
  const g = mainPage(seats).map(r => r.slice());
  g.push(pad(Q_HEAD, 30));
  (qrows || Q_ROWS).forEach(q => g.push(pad([q[0], q[1], 'Name of ' + q[1], 'NYSE', 'Fin', '\u2014', 31.4, 79.1, 3.93, 71.5, 100, 'Low', 78.4, 'No', q[2]], 30)));
  g.push(pad([''], 30)); g.push(pad(['NEAR MISS \u2014 just under the bar (2)'], 30)); g.push(pad(['Rank', 'Symbol', 'Name'], 30)); g.push(pad([1, 'NMA.US', 'Near'], 30));
  return g;
}
const PICK = ['PPP.US', 'BUY', 40, '12.00 - 12.50', 11.2];   // the plan's buy: the engine's 4th qualified name, without a seat
const LINE_150 = 'TODAY (Today Action Plan 2026-11-29 14:42): BUY PPP.US - Buy 40 shares with a limit between 12.00 and 12.50; place the stop at 11.20 \u00b7 SELL none. ' +
  'These are today\'s orders (Today_Action_Plan). The feed line, the KPIs and Ticket SAR / Shares below are the engine\'s research sizing and do not change them; ' +
  'each seat\'s decision is in the FINAL DECISION column at the right.';
const PLACE_PPP = ' PPP.US holds no seat on this page yet: it is rank 4 in ALL QUALIFIED below (awaiting confirmation (1/3 days)), marked green there. ' +
  'The plan\'s order stands: the seats follow the engine\'s stability rule, the order follows the Daily Plan.';
const withPlace = (line, place) => line.replace('(Today_Action_Plan).', '(Today_Action_Plan).' + place);
const a3of = env => env.book.getSheetByName('Top_10_Investments')._cells.get('3:1').v;
const span = r => [r.getRow(), r.getColumn(), r.getNumRows(), r.getNumColumns()].join(':');

test('S22 (1.6.0) a buy without a seat: row 3 says where it stands; every buy seated, or none: the 1.5.0 line', () => {
  let env = envOW({ Top_10_Investments: mainPageQ(), Final_Decisions: finalsOW([PICK, ['DDD.US', 'WATCH']]) });
  let line = env.ctx.fdcTick();
  eq(a3of(env), withPlace(LINE_150, PLACE_PPP), 'the order, then where its name stands, then what the rest of the page is');
  ok(/A3: today line \(1 buy, 0 sell, 1 buy without a seat\)/.test(line), line);
  ok(!/FEED|SELECTED|EXECUTABLE TICKET/.test(a3of(env)), 'never the words the readers look for in the feed line');
  // the buy is on neither list of the page
  env = envOW({ Top_10_Investments: mainPageQ(), Final_Decisions: finalsOW([['XXX.US', 'BUY', 40, '12.00 - 12.50', 11.2]]) });
  env.ctx.fdcTick();
  ok(a3of(env).indexOf('(Today_Action_Plan). XXX.US is on none of this page\'s lists. The plan\'s order stands: the seats follow the engine\'s stability rule, the order follows the Daily Plan. The feed line') > 0, a3of(env));
  // two buys: one seated (nothing said of it), one in ALL QUALIFIED with another reason; a third on no list
  env = envOW({ Top_10_Investments: mainPageQ(), Final_Decisions: finalsOW([['CCC.US', 'BUY', 7, '1 - 2', 0.9], ['QAA.US', 'BUY', 7, '1 - 2', 0.9], ['XXX.US', 'BUY', 7, '1 - 2', 0.9]]) });
  line = env.ctx.fdcTick();
  ok(a3of(env).indexOf('(Today_Action_Plan). QAA.US holds no seat on this page yet: it is rank 1 in ALL QUALIFIED below (Held target (analyst_lkg:8h)), marked green there; ' +
    'XXX.US is on none of this page\'s lists. The plan\'s order stands') > 0, a3of(env));
  ok(a3of(env).indexOf('CCC.US holds no seat') < 0 && /3 buy, 0 sell, 2 buy without a seat/.test(line), 'a seated buy is not named: ' + line);
  // a seat that is also a qualified row is seated
  env = envOW({ Top_10_Investments: mainPageQ(), Final_Decisions: finalsOW([['BBB.US', 'BUY', 40, '12.00 - 12.50', 11.2]]) });
  line = env.ctx.fdcTick();
  eq(a3of(env), LINE_150.split('PPP.US').join('BBB.US'), 'every buy seated: the 1.5.0 line byte for byte');
  ok(/A3: today line \(1 buy, 0 sell\)/.test(line), line);
  // no buy: nothing is read and nothing said; a sale is never looked for among the seats
  env = envOW({ Top_10_Investments: mainPageQ(), Final_Decisions: finalsOW([['PPP.US', 'SELL', 5]]) });
  env.ctx.fdcTick();
  ok(/: BUY none \u00b7 SELL PPP\.US - Sell all 5\. These are today's orders \(Today_Action_Plan\)\. The feed line/.test(a3of(env)), a3of(env));
  env = envOW({ Top_10_Investments: mainPageQ(), Final_Decisions: finalsOW([['DDD.US', 'WATCH']]) });
  env.ctx.fdcTick();
  ok(/: BUY none \u00b7 SELL none\. No new order today; the board below is the engine's research\.$/.test(a3of(env)), a3of(env));
  // a page without the ALL QUALIFIED table (a render stopped before it): the buy is on none of its lists
  env = envOW({ Final_Decisions: finalsOW([PICK]) });
  env.ctx.fdcTick();
  ok(a3of(env).indexOf('PPP.US is on none of this page\'s lists.') > 0, a3of(env));
  // the engine's reason is cut at its dash and at 90 characters; a qualified row without a reason has none
  const long = 'x'.repeat(120);
  env = envOW({ Top_10_Investments: mainPageQ(null, [[9, 'PPP.US', long], [10, 'QEE.US', '']]), Final_Decisions: finalsOW([PICK, ['QEE.US', 'BUY', 1, '1 - 2', 0.9]]) });
  env.ctx.fdcTick();
  ok(a3of(env).indexOf('it is rank 9 in ALL QUALIFIED below (' + 'x'.repeat(87) + '...), marked green there; QEE.US holds no seat on this page yet: it is rank 10 in ALL QUALIFIED below, marked green there.') > 0, a3of(env));
});

test('S23 (1.6.0) ALL QUALIFIED: decision colours on Rank and Symbol, one set of rules per tick, nothing else changes', () => {
  const env = envOW({ Top_10_Investments: mainPageQ(), Final_Decisions: finalsOW([PICK, ['DDD.US', 'WATCH']]) });
  const sh = env.book.getSheetByName('Top_10_Investments');
  const theirs = { spec: { text: 'theirs' }, getRanges: () => [sh.getRange(26, 1, 5, 15)] };   // a rule of the page over the qualified rows
  sh.setConditionalFormatRules([theirs]);
  const before = snapshot(sh, 30);
  env.ctx.fdcTick(); env.ctx.fdcTick(); env.ctx.fdcTick();
  const mine = sh._rules().filter(r => /fdc-one-word/.test(r.spec.formula || ''));
  eq(mine.length, 8, 'grey + row 3 + the seats\' sell, buy, unsized and research ticket (1.7.0) + the qualified rows\' sell and buy, once');
  const G = env.ctx.fdcGuard_(checkId(env), true), R = checkRange(env, 'B');
  ok(sh._rules()[0] === theirs, 'the page\'s own rule over the same rows is kept');
  const q = mine.filter(r => r.spec.ranges.map(span).join('|') === '26:1:5:2');
  eq(q.length, 2, 'two rules on Rank and Symbol of the five qualified rows');
  const buy = q.filter(r => /="BUY"\)$/.test(r.spec.formula))[0], sell = q.filter(r => /="SELL"\)$/.test(r.spec.formula))[0];
  eq(buy.spec.formula, '=AND(LEN("fdc-one-word")>0,NOT(' + G + '),IFERROR(VLOOKUP(TRIM($B26),INDIRECT("' + R + '"),2,FALSE),"")="BUY")', 'anchored on the first qualified row: each row looks up its own symbol');
  eq(sell.spec.formula, '=AND(LEN("fdc-one-word")>0,NOT(' + G + '),IFERROR(VLOOKUP(TRIM($B26),INDIRECT("' + R + '"),2,FALSE),"")="SELL")');
  eq(buy.spec.bg, '#e6f4ea'); eq(buy.spec.fg, '#2e7d32'); eq(buy.spec.bold, true); eq(sell.spec.bg, '#fdecea'); eq(sell.spec.fg, '#b3261e');
  // the seats keep their own three, on their own rows
  eq(mine.filter(r => r.spec.ranges.map(span).join('|') === '20:1:3:2').length, 2, 'the seats\' sell and buy');
  eq(mine.filter(r => r.spec.ranges.map(span).join('|') === '20:11:3:2').length, 1, 'the seats\' unsized');
  // formats only: no value or formula of the engine's tables changes (row 3 is this file's own cell; the feed line and KPI carry a note)
  const after = snapshot(sh, 30); delete after['3:1']; delete before['3:1'];
  for (const k of ['16:3', '18:1']) after[k] = JSON.stringify({ v: sh._cells.get(k).v });
  eq(JSON.stringify(after), JSON.stringify(before), 'no value or formula of the page changes');
  eq(formulaRows(sh, 17).length + formulaRows(sh, 16).length, 0, 'nothing is written beside the qualified rows');
  // the NEAR MISS table under it is never taken for the qualified list
  ok(mine.every(r => r.spec.ranges.every(g => g.getRow() + g.getNumRows() - 1 <= 30)), 'no rule reaches the next table');
});

test('S24 (1.6.0) FDC_PICK_PLACE off is the 1.5.0 page; one word off, OLD decisions and the rollback leave no rule', () => {
  for (const word of ['off', '0', 'false', 'no', ' OFF ']) {
    const env = envOW({ Top_10_Investments: mainPageQ(), Final_Decisions: finalsOW([PICK]) }, { props: { FDC_PICK_PLACE: word } });
    const line = env.ctx.fdcTick(), sh = env.book.getSheetByName('Top_10_Investments');
    eq(a3of(env), LINE_150, 'off (' + word + '): the 1.5.0 line byte for byte');
    eq(sh._rules().filter(r => /fdc-one-word/.test(r.spec.formula || '')).length, 6, 'off: no rule on the qualified rows (the seats\' and row 3\'s six stay)');
    ok(/A3: today line \(1 buy, 0 sell\)/.test(line) && !/without a seat/.test(line), line);
  }
  let env = envOW({ Top_10_Investments: mainPageQ(), Final_Decisions: finalsOW([PICK]) }, { props: { FDC_PICK_PLACE: 'yes' } });
  env.ctx.fdcTick();
  eq(a3of(env), withPlace(LINE_150, PLACE_PPP), 'any other word = on');
  // FDC_ONE_WORD off: the 1.4.0 line and no rule of either kind
  env = envOW({ Top_10_Investments: mainPageQ(), Final_Decisions: finalsOW([PICK]) }, { props: { FDC_ONE_WORD: 'off' } });
  env.ctx.fdcTick();
  let sh = env.book.getSheetByName('Top_10_Investments');
  ok(/: BUY PPP\.US \u00b7 SELL none\. The FINAL DECISION of every seat/.test(a3of(env)) && a3of(env).indexOf('holds no seat') < 0, a3of(env));
  eq(sh._rules().filter(r => /fdc-one-word/.test(r.spec.formula || '')).length, 0, 'one word off: no rule');
  // 1.7.0 [FEED-GUARD]: decisions past their limit name no order and no place, and colour no name
  env = envOW({ Top_10_Investments: mainPageQ(), Final_Decisions: finalsOW([PICK], '2026-11-29 05:00') });
  let line = env.ctx.fdcTick();
  sh = env.book.getSheetByName('Top_10_Investments');
  ok(/one word: decisions unavailable, the engine sizes no ticket/.test(line), line);
  ok(sh._rules().filter(r => /fdc-one-word/.test(r.spec.formula || '')).every(r => !/"(BUY|SELL)"/.test(r.spec.formula)), 'expired: no order colour, on the seats or the qualified rows');
  eq(a3of(env), 'TODAY (Today Action Plan 2026-11-29 05:00): DECISION UNAVAILABLE — CHECK ACTION PLAN (the decisions of 2026-11-29 05:00 are 9.8 h old (limit 6 h)). ' +
    'No order is shown here: take orders from Today_Action_Plan. The board below is the engine\'s research.');
  ok(a3of(env).indexOf('PPP.US') < 0 && a3of(env).indexOf('ALL QUALIFIED') < 0, 'expired: no order, no place');
  // switched off after a tick, and the rollback: the eight rules go
  env = envOW({ Top_10_Investments: mainPageQ(), Final_Decisions: finalsOW([PICK]) });
  env.ctx.fdcTick();
  sh = env.book.getSheetByName('Top_10_Investments');
  eq(sh._rules().filter(r => /fdc-one-word/.test(r.spec.formula || '')).length, 8);
  env.props.FDC_PICK_PLACE = 'off';
  env.ctx.fdcTick();
  eq(sh._rules().filter(r => /fdc-one-word/.test(r.spec.formula || '')).length, 6, 'off on the next tick: the qualified rows\' two rules go');
  eq(a3of(env), LINE_150, 'and the sentence');
  delete env.props.FDC_PICK_PLACE;
  env.ctx.fdcTick();
  const out = env.ctx.fdcRemoveColumn();
  ok(out.indexOf('one word: 8 rule(s) taken off') >= 0, out.join(' | '));
  ok(sh._rules().every(r => !/fdc-one-word/.test(r.spec.formula || '')), 'rollback: gone');
});

test('S25 (1.6.0) the pure rules: the table by header name, the places, the sentence', () => {
  const c = makeEnv(world()).ctx, page = mainPageQ();
  const q = JSON.parse(JSON.stringify(c.fdcQualTable_(page)));
  eq([q.hdr, q.first, q.last, q.symCol, q.rankCol].join(','), '25,26,30,2,1'); eq(q.rows.length, 5);
  eq(JSON.stringify(q.rows[3]), JSON.stringify({ row: 29, sym: 'PPP.US', rank: '4', why: WHY_AWAIT }));
  // the columns are found by name, wherever the engine puts them; a rank written as text is kept; a symbol in lower case is matched
  const moved = [['x'], ['Why Not Selected', 'Selected', 'Symbol', 'Rank'], ['because', 'No', 'ppp.us', '#7'], ['', '', '', '']];
  const m = JSON.parse(JSON.stringify(c.fdcQualTable_(moved)));
  eq([m.hdr, m.first, m.last, m.symCol, m.rankCol].join(','), '2,3,3,3,4'); eq(JSON.stringify(m.rows[0]), JSON.stringify({ row: 3, sym: 'PPP.US', rank: '#7', why: 'because' }));
  eq(c.fdcQualTable_([['Rank', 'Symbol', 'Ticket SAR', 'Shares'], [1, 'AAA.US', 0, 0]]), null, 'the seats table is not the qualified list');
  eq(c.fdcQualTable_([Q_HEAD, ['']]), null, 'a header without a row'); eq(c.fdcQualTable_([]), null); eq(c.fdcQualTable_(null), null);
  eq(JSON.parse(JSON.stringify(c.fdcQualTable_([Q_HEAD, [7.0, 'AAA.US'], [7.5, 'BBB.US']]))).rows.map(r => r.rank).join(','), '7,7.5', 'a whole rank reads without a decimal');
  const fin = [{ sym: 'BBB.US', dec: 'BUY' }, { sym: 'PPP.US', dec: 'BUY' }, { sym: 'XXX.US', dec: 'BUY' }, { sym: 'QAA.US', dec: 'WATCH' }, { sym: 'QCC.US', dec: 'SELL' }];
  const ps = JSON.parse(JSON.stringify(c.fdcPickPlaces_(page, fin)));
  eq(JSON.stringify(ps), JSON.stringify([{ sym: 'BBB.US', seat: true, listed: true, rank: '2', why: Q_ROWS[1][2] }, { sym: 'PPP.US', seat: false, listed: true, rank: '4', why: WHY_AWAIT },
    { sym: 'XXX.US', seat: false, listed: false, rank: '', why: '' }]), 'buys only, in the plan\'s order');
  eq(JSON.stringify(c.fdcPickPlaces_([], fin).map(p => [p.seat, p.listed])), '[[false,false],[false,false],[false,false]]', 'an empty page');
  eq(c.fdcPickPlaces_(page, []).length, 0); eq(c.fdcPickPlaces_(page, null).length, 0);
  eq(c.fdcPlaceText_(ps, true), PLACE_PPP.replace('. The plan', '; XXX.US is on none of this page\'s lists. The plan'));
  eq(c.fdcPlaceText_(ps, false), PLACE_PPP.replace(', marked green there. The plan', '; XXX.US is on none of this page\'s lists. The plan'), 'not marked: no word of the colour');
  eq(c.fdcPlaceText_([ps[0]], true), ''); eq(c.fdcPlaceText_([], true), ''); eq(c.fdcPlaceText_(null, true), '');
  eq(c.fdcPlaceText_([{ sym: 'A.US', seat: false, listed: true, rank: '', why: 'reason - more' }], true),
    ' A.US holds no seat on this page yet: it is in ALL QUALIFIED below (reason), marked green there. The plan\'s order stands: the seats follow the engine\'s stability rule, the order follows the Daily Plan.', 'no rank; a plain dash ends the reason too');
  for (const on of ['', null, undefined, 'on', '1', 'yes']) eq(c.fdcPlaceOn_(on), true, 'on: ' + on);
  for (const off of ['0', 'off', 'OFF', 'false', 'no', ' no ']) eq(c.fdcPlaceOn_(off), false, 'off: ' + off);
  ok(c.fdcPlaceCoreOk_() === true && c.fdcCoreOk_() === true, 'self-test');
  // the self-test notices a broken rule
  for (const [from, to] of [["    if (p.seat) continue;\n", ""], ["      out.push(p.sym + ' holds no seat on this page yet: it is '", "      out.push(p.sym + ' has a seat: it is '"],
                            ["    if (finals[i].dec !== 'BUY') continue;\n", ""], ["  var t = fdcFindTable_(vals, FDC.PLACE.NEED, 'blank');", "  var t = fdcFindTable_(vals, FDC.PAGES[0].need, 'blank');"]]) {
    eq(SRC.split(from).length, 2, 'site: ' + from.slice(0, 40));
    const ctx2 = {}; vm.createContext(ctx2); vm.runInContext(SRC.replace(from, () => to), ctx2);
    eq(ctx2.fdcPlaceCoreOk_(), false, 'the self-test fails on: ' + to.trim().slice(0, 50));
    eq(ctx2.fdcCoreOk_(), false, 'and the status line\'s self-test with it');
  }
  // the sentence belongs to a buy: a line with a sale only never carries one, whatever it is handed
  const src0 = { ok: true, at: '2026-11-29 14:42', ageH: 0 };
  const sellOnly = c.fdcTodayLine_(finalsOW([['EEE.US', 'SELL', 5]]), src0, 6, true, PLACE_PPP);
  ok(sellOnly.indexOf('holds no seat') < 0 && sellOnly.indexOf('(Today_Action_Plan). The feed line') > 0, sellOnly);
  eq(c.fdcTodayLine_(finalsOW([PICK]), src0, 6, true, PLACE_PPP), withPlace(LINE_150, PLACE_PPP));
  eq(c.fdcTodayLine_(finalsOW([PICK]), src0, 6, true), LINE_150, 'without a place: the 1.5.0 line');
  eq(c.fdcTodayLine_(finalsOW([PICK]), src0, 6, false, PLACE_PPP).indexOf('holds no seat'), -1, 'the 1.4.0 line never carries it');
});

// ----------------------------------------------------------------------------- 1.7.0 [FEED-GUARD]
// Invented names only. The engine sizes a ticket for QQA (which the plan holds back) and for QQC (the plan's buy); QQB is
// the plan's paper purchase; QQD holds a seat and has no row in the decisions.
const U = 'DECISION UNAVAILABLE — CHECK ACTION PLAN';
const PAPER_TODO = 'QQB.US: PAPER BUY - no real order: 30 shares, limit 67.32 - 70.09, stop 62.24 are recorded and measured as if bought.';
const HELD_TODO = 'Not today\'s pick: evidence rule not met.';
const FG_AT = '2026-11-29 14:42', FG_UNTIL = Date.UTC(2026, 10, 29, 17, 42);   // 20:42 Riyadh: FDC_STALE_H (6) after the decisions
function fgFinals(at, more) {
  return finalsOW([['QQA.US', 'WATCH', '', '', '', HELD_TODO], ['QQB.US', 'WATCH', '', '', '', PAPER_TODO], ['QQC.US', 'BUY', 99, '28.01 - 29.17', 26.5696],
    ['QQH.US', 'HOLD', 95, '', 24.28, 'Hold; stop 24.28.']].concat(more || []), at || FG_AT);
}
function fgPd() {
  return [['MY PORTFOLIO - DECISION'], ['Status:', 'Last run 2026-11-29 14:19'], [''], ['ACTIONS - one per holding (1)'], PD_HEAD, pad(['HOLD', 'QQH.US', 'Held'], 26), ['']].map(r => pad(r, 26));
}
function envFG(o, opts) {
  return envOW(Object.assign({ Top_10_Investments: mainPage([['QQA.US', 5002, 97], ['QQB.US', 0, 0], ['QQC.US', 10828, 99], ['QQD.US', 0, 0]]), Portfolio_Decision: fgPd(),
    Final_Decisions: fgFinals() }, o || {}), opts);
}
const fgCells = (sh, col, rows, nowMs) => rows.map(r => shown(sh, r, col, nowMs));
const fgRule = (sh, re) => sh._rules().filter(r => re.test(r.spec.formula || ''))[0];

test('S26 (1.7.0 [FEED-GUARD]) the states in the cell: paper purchase, held back by the plan, an order, no row', () => {
  const env = envFG(), line = env.ctx.fdcTick();
  const t10 = env.book.getSheetByName('Top_10_Investments'), pdS = env.book.getSheetByName('Portfolio_Decision');
  ok(/decisions shown until 20:42 Riyadh \(recalculation ON_CHANGE\)/.test(line), line);
  eq(t10._cells.get('19:32').v, 'FINAL DECISION · Today Action Plan 2026-11-29 14:42 · shown until 20:42 Riyadh');
  const c = fgCells(t10, 32, [20, 21, 22, 23]);
  eq(c[0], 'RESEARCH ONLY — HELD BACK BY PLAN — WATCH: ' + HELD_TODO, 'the engine sizes a ticket the plan holds back');
  eq(c[1], 'PAPER PURCHASE — NO REAL ORDER — ' + PAPER_TODO, 'the plan words its paper purchase WATCH: the cell says what it is');
  eq(c[2], 'BUY — Buy 99 shares with a limit between 28.01 and 29.17; place the stop at 26.57.', 'an order reads as before');
  eq(c[3], U + ' (not on Final_Decisions: no order)', 'a seat without a row');
  eq(shown(pdS, 6, 28), 'HOLD — Hold; stop 24.28.', 'a holding reads as before');
  ok(pdS._cells.get('6:28').f.indexOf('RESEARCH ONLY') < 0 && t10._cells.get('20:32').f.indexOf(['11', '12'].map(n => env.ctx.fdcNumF_('INDIRECT("R"&ROW()&"C' + n + '",FALSE)')).join('*') + '>0') > 0,
    'the research wording only where the page has an engine ticket, read from the row\'s own Ticket SAR and Shares');
  // the order of the states: a paper purchase the engine also sizes is still the plan's paper purchase; an unsized name the plan holds back is a plain WATCH
  t10.getRange(21, 11).setValue(2000); t10.getRange(21, 12).setValue(30); t10.getRange(20, 11).setValue(0); t10.getRange(20, 12).setValue(0);
  eq(shown(t10, 21, 32), 'PAPER PURCHASE — NO REAL ORDER — ' + PAPER_TODO); eq(shown(t10, 20, 32), 'WATCH — ' + HELD_TODO);
  // row 3: the order in the plan's words, and the paper purchase named as what it is
  const a3 = envFG(); a3.ctx.fdcTick();
  eq(a3of(a3), 'TODAY (Today Action Plan 2026-11-29 14:42): BUY QQC.US - Buy 99 shares with a limit between 28.01 and 29.17; place the stop at 26.57 · SELL none · ' +
    'PAPER PURCHASE — NO REAL ORDER: QQB.US. These are today\'s orders (Today_Action_Plan). The feed line, the KPIs and Ticket SAR / Shares below are the engine\'s research sizing and do not change them; ' +
    'each seat\'s decision is in the FINAL DECISION column at the right.');
  // the colours of the states are their own: never the BUY green
  const txt = t10._rules().filter(r => r.spec.text && /^(DECISION UNAVAILABLE|PAPER PURCHASE|RESEARCH ONLY)$/.test(r.spec.text));
  eq(txt.length, 3); ok(txt.every(r => r.spec.bg !== '#e6f4ea' && r.spec.ranges[0].getColumn() === 32), 'on the FINAL DECISION cells');
});

test('S27 (1.7.0) the decisions leave the page at the end of their validity WITHOUT another tick', () => {
  const env = envFG(); env.ctx.fdcTick();
  const t10 = env.book.getSheetByName('Top_10_Investments'), pdS = env.book.getSheetByName('Portfolio_Decision');
  const gone = U + ' (the decisions of 2026-11-29 14:42 are no longer current)';
  const lineOff = 'TODAY (Today Action Plan 2026-11-29 14:42): ' + gone + '. No order is shown here: take orders from Today_Action_Plan. The board below is the engine\'s research.';
  const buy = fgRule(t10, /NOT\(.*="BUY"\)$/), research = fgRule(t10, /<>"BUY"\)\)$/), off = fgRule(t10, /\$A\$3/);
  // one minute before: everything as at the tick
  let at = FG_UNTIL - 60000;
  ok(/^RESEARCH ONLY/.test(shown(t10, 20, 32, at)) && /^BUY — /.test(shown(t10, 22, 32, at)) && /^HOLD — /.test(shown(pdS, 6, 28, at)), 'still shown');
  ok(/: BUY QQC\.US - Buy 99/.test(shown(t10, 3, 1, at)), 'row 3 still names the order');
  ok(holds(t10, buy, 22, 1, at) && !holds(t10, buy, 20, 1, at) && holds(t10, research, 20, 11, at) && !holds(t10, research, 22, 11, at) && !holds(t10, off, 3, 1, at),
    'green on the plan\'s buy, grey on the ticket the plan holds back, never on the buy\'s own ticket');
  // at the end: no script ran, and no cell, line or colour shows a decision
  at = FG_UNTIL;
  eq(fgCells(t10, 32, [20, 21, 22, 23], at).join('|'), [gone, gone, gone, gone].join('|'), 'every FINAL DECISION cell of the main page');
  eq(shown(pdS, 6, 28, at), gone, 'and of the portfolio page');
  eq(shown(t10, 3, 1, at), lineOff, 'row 3 names no order');
  ok(shown(t10, 3, 1, at).indexOf('QQC.US') < 0 && shown(t10, 3, 1, at).indexOf('QQB.US') < 0, 'no name of the day');
  ok(!holds(t10, buy, 22, 1, at) && holds(t10, off, 3, 1, at), 'no green; row 3 turns to its warning colour');
  ok(holds(t10, research, 20, 11, at) && holds(t10, research, 22, 11, at) && !holds(t10, research, 21, 11, at), 'every sized ticket of the engine reads as research, an unsized seat is left');
  eq(t10._cells.get('19:32').v, 'FINAL DECISION · Today Action Plan 2026-11-29 14:42 · shown until 20:42 Riyadh', 'the header named the end beforehand');
  // midnight Riyadh ends the day's decisions before the six hours do
  const late = envOW({ Top_10_Investments: mainPage([['QQC.US', 0, 0]]), Portfolio_Decision: fgPd(), Final_Decisions: fgFinals('2026-11-29 22:30') });
  const L = Date.UTC(2026, 10, 29, 20, 0);   // 23:00 Riyadh
  late.ctx.Date = class extends Date { constructor(...a) { if (a.length === 0) super(L); else super(...a); } static now() { return L; } };
  vm.runInContext('Date = this.Date;', late.ctx);
  ok(/shown until 00:00 Riyadh/.test(late.ctx.fdcTick()), 'until midnight');
  const lt = late.book.getSheetByName('Top_10_Investments');
  ok(/^BUY — /.test(shown(lt, 20, 32, Date.UTC(2026, 10, 29, 20, 59))), '23:59 Riyadh: still today\'s');
  eq(shown(lt, 20, 32, Date.UTC(2026, 10, 29, 21, 0)), U + ' (the decisions of 2026-11-29 22:30 are no longer current)', '00:00 Riyadh: another day');
  // a workbook on another clock: the same instant
  for (const tz of ['Etc/UTC', 'America/New_York']) {
    const e = envFG(null, { tz }); e.ctx.fdcTick();
    const sh = e.book.getSheetByName('Top_10_Investments');
    ok(/^BUY — /.test(shown(sh, 22, 32, FG_UNTIL - 60000)) && shown(sh, 22, 32, FG_UNTIL) === gone, tz + ': the end is an instant, not a wall clock');
  }
});

test('S28 (1.7.0) decisions rewritten or removed since the tick are not shown until a tick has checked them', () => {
  const env = envFG(); env.ctx.fdcTick();
  const t10 = env.book.getSheetByName('Top_10_Investments'), fd = env.book.getSheetByName('Final_Decisions');
  const gone = U + ' (the decisions of 2026-11-29 14:42 are no longer current)';
  // the plan writes again (a new time on every row, QQC no longer a buy) and no tick has run
  for (let r = 2; r <= 5; r++) fd.getRange(r, 12).setValue('2026-11-29 14:49');
  fd.getRange(4, 2).setValue('WATCH'); fd.getRange(4, 3).setValue(HELD_TODO);
  eq(shown(t10, 22, 32), gone, 'not the old decision, not the unchecked new one');
  ok(shown(t10, 3, 1).indexOf('QQC.US') < 0 && !holds(t10, fgRule(t10, /NOT\(.*="BUY"\)$/), 22, 1), 'row 3 and the colours with it');
  env.ctx.fdcTick();
  eq(shown(t10, 22, 32), 'RESEARCH ONLY — HELD BACK BY PLAN — WATCH: ' + HELD_TODO, 'the tick checked the new table: shown');
  eq(t10._cells.get('19:32').v, 'FINAL DECISION · Today Action Plan 2026-11-29 14:49 · shown until 20:49 Riyadh');
  // the tab is removed and no tick has run: the cells say unavailable, never an error
  env.book._s.delete('Final_Decisions');
  eq(shown(t10, 22, 32), U + ' (the decisions of 2026-11-29 14:49 are no longer current)');
  ok(/^TODAY \(Today Action Plan 2026-11-29 14:49\): DECISION UNAVAILABLE/.test(shown(t10, 3, 1)), 'row 3 too');
  ok(/A3: decisions unavailable \(missing\)/.test(env.ctx.fdcTick()), 'and the next tick rewrites its own line');
});

test('S29 (1.7.0) a table that is not one current decision of today is UNAVAILABLE everywhere, and names no order', () => {
  const dup = fgFinals(null, [['QQC.US', 'SELL', 5]]);
  const mixed = fgFinals(); mixed[2][11] = '2026-11-29 13:42';
  const asDate = fgFinals(); for (let r = 1; r < asDate.length; r++) asDate[r][11] = new Date(Date.UTC(2026, 10, 29, 11, 42));   // the sheet turned the text into a date value
  const noTodo = fgFinals(); noTodo[0][2] = 'Why';
  const cases = [
    [fgFinals('2026-11-29 08:49'), 'expired', 'the decisions of 2026-11-29 08:49 are 6 h old (limit 6 h)'],
    [fgFinals('2026-11-28 23:50'), 'other_day', 'the decisions are of 2026-11-28, not of today'],
    [fgFinals('2026-11-29 14:53'), 'future', 'the decision time 2026-11-29 14:53 is ahead of the clock'],
    [fgFinals('this afternoon'), 'malformed', 'a decision time is not a Riyadh time (row 2)'],
    [asDate, 'malformed', 'a decision time is not a Riyadh time (row 2)'],
    [mixed, 'mixed', 'the rows carry more than one decision time'],
    [dup, 'duplicate', 'a stock stands twice in the decisions (row 6)'],
    [noTodo, 'missing', 'Final_Decisions not read: column C of the decisions table is not Do today'],
    [[fgFinals()[0]], 'missing', 'Final_Decisions not read: tab missing or empty']];
  for (const [table, state, why] of cases) {
    const env = envFG({ Final_Decisions: table }), line = env.ctx.fdcTick();
    const t10 = env.book.getSheetByName('Top_10_Investments'), pdS = env.book.getSheetByName('Portfolio_Decision');
    ok(line.indexOf('decisions UNAVAILABLE (' + state + ')') > 0 && line.indexOf('A3: decisions unavailable (' + state + ')') > 0, state + ': ' + line);
    eq(t10._cells.get('19:32').v, 'FINAL DECISION · ' + U + ' (' + why + ')', state + ': the header'); eq(t10._cells.get('19:32').setBackground, '#b45309');
    for (const r of [20, 21, 22, 23]) { eq(t10._cells.get(r + ':32').f, '="' + U + ' (' + why + ')"', state + ': a plain text, no lookup'); eq(shown(t10, r, 32), U + ' (' + why + ')'); }
    eq(shown(pdS, 6, 28), U + ' (' + why + ')', state + ': the portfolio page');
    const a3 = t10._cells.get('3:1');
    ok(!a3.f && a3.v.indexOf(': ' + U + ' (' + why + '). No order is shown here') > 0 && a3.v.indexOf('TODAY (') === 0, state + ': row 3 ' + a3.v);
    ok(!/QQ[A-D]\.US/.test(a3.v) && a3.setBackground === '#fff3e0', state + ': no name, the warning colour');
    const mine = t10._rules().filter(r => /fdc-one-word/.test(r.spec.formula || ''));
    ok(mine.every(r => !/"(BUY|SELL)"/.test(r.spec.formula)), state + ': no order colour');
    const research = mine.filter(r => r.spec.formula === '=AND(LEN("fdc-one-word")>0,' + env.ctx.fdcNumF_('$K20') + '*' + env.ctx.fdcNumF_('$L20') + '>0)')[0];
    ok(research && holds(t10, research, 20, 11) && holds(t10, research, 22, 11) && !holds(t10, research, 21, 11), state + ': every sized ticket of the engine reads as research');
    eq(t10._cells.get('18:1').note, 'ENGINE RESEARCH, NOT TODAY\'S ORDERS - the engine\'s own feed and sizing (2 sized ticket(s): QQA.US, QQC.US). The day\'s decisions are unavailable: take orders from Today_Action_Plan.', state + ': the note');
    ok(/one word: decisions unavailable - 2 sized ticket\(s\) of the engine marked research/.test(line), line);
  }
  // the limits themselves: one minute inside each
  for (const [at, what] of [['2026-11-29 08:51', 'a minute under six hours'], ['2026-11-29 14:52', 'two minutes ahead is the same minute on another clock'], ['2026-11-29 00:00', 'the first minute of the day (with FDC_STALE_H 15)']]) {
    const env = envFG({ Final_Decisions: fgFinals(at) }, at === '2026-11-29 00:00' ? { props: { FDC_STALE_H: '15' } } : undefined);
    ok(/decisions shown until/.test(env.ctx.fdcTick()), what);
  }
});

test('S30 (1.7.0) presentation only: no value or formula of the engine\'s tables or of the decisions changes, in any state', () => {
  for (const table of [fgFinals(), fgFinals('2026-11-29 08:00'), null]) {
    const o = table ? { Final_Decisions: table } : {};
    const env = envFG(o); if (!table) env.book._s.delete('Final_Decisions');
    const t10 = env.book.getSheetByName('Top_10_Investments'), pdS = env.book.getSheetByName('Portfolio_Decision'), fd = env.book.getSheetByName('Final_Decisions');
    const b10 = snapshot(t10, 30), bpd = snapshot(pdS, 26), bfd = fd ? JSON.stringify(Array.from(fd._cells.entries())) : '';
    env.ctx.fdcTick(); env.ctx.fdcTick();
    const a10 = snapshot(t10, 30); delete a10['3:1']; delete b10['3:1'];   // row 3 is this file's own cell
    for (const k of ['16:3', '18:1']) if (t10._cells.get(k)) a10[k] = JSON.stringify({ v: t10._cells.get(k).v });   // a note only
    eq(JSON.stringify(a10), JSON.stringify(b10), 'the main page: Ticket SAR, Shares, Funds From, Advisor Note and every other cell as the engine wrote them');
    eq(JSON.stringify(snapshot(pdS, 26)), JSON.stringify(bpd), 'the portfolio page');
    if (fd) eq(JSON.stringify(Array.from(fd._cells.entries())), bfd, 'the decisions are only read');
  }
});

test('S31 (1.7.0) the pure rules of the guard, and the words the plan writes', () => {
  const c = makeEnv(world()).ctx;
  ok(c.fdcGuardCoreOk_() === true && c.fdcCoreOk_() === true, 'self-test');
  eq(c.fdcStampMs_('2026-11-29 14:42'), Date.UTC(2026, 10, 29, 11, 42)); eq(c.fdcStampMs_(' 2026-11-29 14:42 '), Date.UTC(2026, 10, 29, 11, 42));
  for (const bad of ['', '2026-11-29', '14:42', '2026-11-29T14:42', '2026-11-29 14:42:10', '2026-11-29 14:42:99', '2026-11-31 10:00', '2026-11-29 24:00', '2026-11-29 14:42 x', new Date(0), null, 46385.5]) eq(c.fdcStampMs_(bad), null, String(bad));
  eq(c.fdcEndMin_(Date.UTC(2026, 10, 29, 17, 42), 180) - c.fdcEndMin_(Date.UTC(2026, 10, 29, 17, 42), 0), 180, 'three hours of the sheet\'s clock');
  for (const off of [180, 0, -300, 330]) for (let k = 0; k < 400; k++) {   // never later than the instant itself, and under a minute earlier
    const ms = Date.UTC(2026, 10, 29, 0, 0) + k * 217000, exact = (ms / 86400000 + 25569) * 1440 + off, got = c.fdcEndMin_(ms, off);
    ok(got === Math.round(got) && got <= exact + 2e-6 && exact - got < 1, 'minute of ' + ms + ' at ' + off + ': ' + (exact - got));
  }
  eq(c.fdcQ_('a "b" c'), 'a ""b"" c');
  // the evaluator used above reads the sheet's own functions as the sheet does
  const sh = makeSheet('P', [['x', 'QQA.US', 3, 0]]); sh._book = { getSheetByName: n => n === 'P' ? sh : null, getSpreadsheetTimeZone: () => 'Asia/Riyadh' };   // no sheet Q: a reference to it is an error
  const ev = f => evalIn(sh._book, 'P', 1, 5, Date.UTC(2026, 10, 29, 12, 0), 0, f);
  eq(ev('=IF(AND(TRIM(INDIRECT("R"&ROW()&"C2",FALSE))="qqa.us",N($C$1)*N($D$1)=0),"a ""b"""&1+2,"no")'), 'a "b"3');
  eq(ev('=IFERROR(VLOOKUP("none",P!$B:$C,2,FALSE),"n/a")'), 'n/a'); eq(ev('=VLOOKUP("QQA.US",P!$B:$C,2,FALSE)'), 3);
  eq(ev('=ISNUMBER(SEARCH("paper buy","x: PAPER BUY - no real order"))'), true); eq(ev('=IFERROR(OR(INDEX(Q!$A:$Z,1,1)<>"x",NOW()>=1),TRUE)'), true);
  for (const day of [Date.UTC(2026, 10, 2, 21, 0), Date.UTC(2026, 10, 28, 21, 0)]) for (let m = 0; m < 1440; m++) {   // the end itself, to the second, at every minute of two days
    const at_ = day + m * 60000, end = c.fdcEndMin_(at_, 180), f = '=NOW()*1440+0.001>=VALUE("' + end + '")';
    eq(evalIn(sh._book, 'P', 1, 5, at_, 0, f), true, 'at ' + new Date(at_).toISOString()); if (m % 60 === 0) eq(evalIn(sh._book, 'P', 1, 5, at_ - 1000, 0, f), false, 'a second before');
  }
  eq(ev('=NOW()*1440>=VALUE("' + c.fdcEndMin_(Date.UTC(2026, 10, 29, 12, 0), 180) + '")'), true); eq(ev('=NOW()*1440>=VALUE("' + c.fdcEndMin_(Date.UTC(2026, 10, 29, 12, 1), 180) + '")'), false);
  // the paper purchase is told by the words scripts/today_action_plan.py writes into 'Do today'
  const plan = fs.readFileSync(path.join(ROOT, 'scripts', 'today_action_plan.py'), 'utf8');
  ok(plan.indexOf('PAPER BUY - no real order') > 0, 'the marker stands in the plan\'s own text');
  eq(c.FDC.PAPER_MARK, 'PAPER BUY - no real order');
});

// ----------------------------------------------------------------------------- the reviewer's findings of 28 Dec on 6eacdc99
const GONE = U + ' (the decisions of ' + FG_AT + ' are no longer current)';
function nothingShown(env, why, nowMs) {   // no cell, line or colour of either page names a decision
  const t10 = env.book.getSheetByName('Top_10_Investments'), pdS = env.book.getSheetByName('Portfolio_Decision');
  for (const r of [20, 21, 22, 23]) ok(shown(t10, r, 32, nowMs).indexOf(U) === 0, why + ': row ' + r + ' reads ' + shown(t10, r, 32, nowMs));
  ok(shown(pdS, 6, 28, nowMs).indexOf(U) === 0, why + ': the portfolio page');
  const a3 = shown(t10, 3, 1, nowMs); ok(a3.indexOf(U) > 0 && !/QQ[A-Z0-9]+\.US/.test(a3), why + ': row 3 reads ' + a3);
  for (const rule of t10._rules().filter(r => /"(BUY|SELL)"\)$/.test(r.spec.formula || '') && r.spec.ranges[0].getColumn() === 1)) for (const r of [20, 21, 22, 23]) ok(!holds(t10, rule, r, 1, nowMs), why + ': a colour of an order');
}
const allShown = env => { const t10 = env.book.getSheetByName('Top_10_Investments'); return /^BUY — Buy 99/.test(shown(t10, 22, 32)) && /: BUY QQC\.US - Buy 99/.test(shown(t10, 3, 1)); };

test('S32 (1.7.0) a purchase that the plan withdrew under the same time leaves the headline too, and so does any other change of a cell', () => {
  const env = envFG(); env.ctx.fdcTick(); ok(allShown(env), 'as checked');
  const fd = env.book.getSheetByName('Final_Decisions'), t10 = env.book.getSheetByName('Top_10_Investments');
  // what retired_buys() of scripts/today_action_plan.py writes: WATCH, its words, no size - and the time that stood there
  const old = [2, 3, 4, 5, 6].map(c => fd.getRange(4, c).getValues()[0][0]), OLD_BUY = 'No order: this BUY was decided by an earlier run, before new buys were kept on paper or before today\'s page was built.';
  ok(fs.readFileSync(path.join(ROOT, 'scripts', 'today_action_plan.py'), 'utf8').indexOf(OLD_BUY) > 0, 'the plan\'s own words');
  fd.getRange(4, 2).setValue('WATCH'); fd.getRange(4, 3).setValue(OLD_BUY); for (const c of [4, 5, 6]) fd.getRange(4, c).setValue('');
  eq(fd.getRange(4, 12).getValues()[0][0], FG_AT, 'the time is the old one');
  nothingShown(env, 'withdrawn'); eq(shown(t10, 22, 32), GONE);
  env.ctx.fdcTick();
  eq(shown(t10, 22, 32), 'RESEARCH ONLY — HELD BACK BY PLAN — WATCH: ' + OLD_BUY, 'after the next tick: what the plan says now');
  ok(/: BUY none · SELL none · PAPER PURCHASE — NO REAL ORDER: QQB\.US\. No new order today/.test(shown(t10, 3, 1)), shown(t10, 3, 1));
  [2, 3, 4, 5, 6].forEach((c, k) => fd.getRange(4, c).setValue(old[k])); env.ctx.fdcTick(); ok(allShown(env), 'and back');
  // one cell at a time, each on a page as checked: a stock, a decision, an instruction, a size, a reason, the time, the letter case, a row more, a row less
  const one = [[4, 1, 'QQZ.US'], [4, 2, 'SELL'], [4, 2, 'buy'], [4, 3, 'Buy 98 shares.'], [4, 4, 98], [4, 5, '28.01 - 29.18'], [4, 6, 26.57], [4, 8, 'another reason'], [2, 12, '2026-11-29 14:41'], [5, 12, '2026-11-29 14:43'],
    [6, 1, 'QQN.US'], [5, 1, ''], [1, 5, 'Ceiling']];
  for (const [r, c, v] of one) {
    const e = envFG(); e.ctx.fdcTick(); ok(allShown(e));
    const cell = e.book.getSheetByName('Final_Decisions').getRange(r, c), was = cell.getValues()[0][0];
    cell.setValue(v); nothingShown(e, 'cell ' + r + ':' + c + ' = ' + v);
    cell.setValue(was); ok(allShown(e), 'the same table again is the checked one');
  }
});

test('S33 (1.7.0) the whole table is checked, and only what was checked is looked up', () => {
  const many = (n, last) => { const t = fgFinals(); while (t.length < n) t.push(finalsOW([['QQX' + t.length + '.US', 'HOLD', 1, '', 1, 'Hold.']], FG_AT)[1]); if (last) t[t.length - 1] = last; return t; };
  // 400 rows with the header: read to the end
  const full = envFG({ Final_Decisions: many(400) }); ok(/decisions shown until/.test(full.ctx.fdcTick())); ok(allShown(full));
  // a row 401: not shown - whatever stands in it
  const yesterday = finalsOW([['QQD.US', 'BUY', 5, '', 9, 'Buy 5 shares.']], '2026-11-28 14:42')[1], twice = finalsOW([['QQC.US', 'SELL', 5]], FG_AT)[1];
  for (const last of [yesterday, twice, null]) {
    const e = envFG({ Final_Decisions: many(401, last) }), line = e.ctx.fdcTick();
    ok(/decisions UNAVAILABLE \(too_long\)/.test(line), line); nothingShown(e, 'row 401');
  }
  // a row that comes in below after the tick, inside or beyond the 400
  for (const r of [6, 401]) { const e = envFG(); e.ctx.fdcTick(); yesterday.forEach((v, k) => { if (v !== '') e.book.getSheetByName('Final_Decisions').getRange(r, k + 1).setValue(v); }); nothingShown(e, 'a new row ' + r); }
  // an order that says of itself that it is none, and a word that is no decision
  for (const [row, state] of [[['QQC.US', 'BUY', 99, '', 26.5, 'QQC.US: PAPER BUY - no real order: 99 shares'], 'contradiction'], [['QQC.US', 'STRONG BUY', 99, '', 26.5, 'Buy 99 shares.'], 'malformed'], [['QQC.US', 'BUY', 99, '', 26.5, '=HYPERLINK("x")'], 'malformed']]) {
    const t = fgFinals(); t[3] = finalsOW([row], FG_AT)[1]; const e = envFG({ Final_Decisions: t }), line = e.ctx.fdcTick();
    ok(line.indexOf('decisions UNAVAILABLE (' + state + ')') > 0, line); nothingShown(e, state);
  }
});

test('S34 (1.7.0) a tick that is cut short leaves nothing on show', () => {
  // cut between the parts of the check tab: whatever write fails, the pages read UNAVAILABLE
  for (const breakAt of [1, 2, 3]) {   // cleared, the copy with its name, the test
    const e = envFG(); e.ctx.fdcTick(); ok(allShown(e));
    const fd = e.book.getSheetByName('Final_Decisions'), ck = e.book.getSheetByName('_Decision_Check');
    fd.getRange(4, 4).setValue(98); fd.getRange(4, 3).setValue('Buy 98 shares.');
    const real = ck.getRange; let n = 0;
    ck.getRange = (r, c, nr, nc) => { const g = real(r, c, nr, nc); for (const w of ['clearContent', 'setValues', 'setFormula']) { const f = g[w]; g[w] = x => { if (++n === breakAt) throw new Error('cut'); return f(x); }; } return g; };
    const line = e.ctx.fdcTick(); ck.getRange = real;
    ok(/decisions UNAVAILABLE \(unchecked\)/.test(line), breakAt + ': ' + line); nothingShown(e, 'cut at write ' + breakAt);
    e.ctx.fdcTick(); ok(/^BUY — Buy 98/.test(shown(e.book.getSheetByName('Top_10_Investments'), 22, 32)), 'the next tick puts it right');
  }
  // cut after the new check, before the pages: their texts were written from another table
  const e = envFG(); e.ctx.fdcTick();
  const fd = e.book.getSheetByName('Final_Decisions'); fd.getRange(4, 4).setValue(98); fd.getRange(4, 3).setValue('Buy 98 shares.');
  vm.runInContext('fdcStampPage_ = fdcStampToday_ = fdcStampOneWord_ = function () { throw new Error("cut"); };', e.ctx);
  e.ctx.fdcTick(); eq(shown(e.book.getSheetByName('_Decision_Check'), 2, 1), 'CURRENT'); nothingShown(e, 'the old texts beside the new check');
  // no tab can be made: nothing is shown
  const none = envFG(null, { noInsert: true }), line = none.ctx.fdcTick(); ok(/UNAVAILABLE \(unchecked\)/.test(line), line); nothingShown(none, 'no check tab');
  // the tab is removed, or its verdict overwritten, between two ticks
  const gone = envFG(); gone.ctx.fdcTick(); gone.book._s.delete('_Decision_Check'); nothingShown(gone, 'the check tab is gone');
  const typed = envFG(); typed.ctx.fdcTick(); typed.book.getSheetByName('_Decision_Check').getRange(2, 1).setValue(''); nothingShown(typed, 'its verdict emptied');
  // a copy that was touched by hand: withheld, and the next tick writes it again although the decisions are the same
  const touched = envFG(); touched.ctx.fdcTick(); touched.book.getSheetByName('_Decision_Check').getRange(7, 3).setValue('Buy 990 shares.'); nothingShown(touched, 'the copy was edited');
  touched.ctx.fdcTick(); ok(allShown(touched), 'the next tick puts it right');
  // a tick on the same table writes the copy once
  const same = envFG(); same.ctx.fdcTick(); const c2 = same.book.getSheetByName('_Decision_Check'); ok(c2.hidden, 'hidden');
  const get = c2.getRange; let writes = 0; c2.getRange = (...a) => { const g = get(...a); for (const w of ['setValue', 'setValues', 'setFormula', 'clearContent']) { const f = g[w]; g[w] = x => { writes++; return f(x); }; } return g; };
  same.ctx.fdcTick(); eq(writes, 0, 'nothing is written again'); ok(allShown(same));
});

test('S35 (1.7.0) a workbook whose clock cannot be read shows nothing, on whatever time zone; text numbers count as numbers', () => {
  for (const tz of ['Etc/UTC', 'Asia/Riyadh']) {
    const e = envFG(null, { tz }); vm.runInContext('Utilities.formatDate = function () { throw new Error("service"); };', e.ctx);
    const line = e.ctx.fdcTick(); ok(/UNAVAILABLE \(clock\)/.test(line), line); nothingShown(e, 'clock ' + tz); nothingShown(e, 'two hours after the end', FG_UNTIL + 2 * 3600000);
  }
  const t = envFG({ Top_10_Investments: mainPage([['QQA.US', '5,002', '97'], ['QQB.US', 0, 0], ['QQC.US', '10,828', '99'], ['QQD.US', '', '-']]) }); t.ctx.fdcTick();
  const t10 = t.book.getSheetByName('Top_10_Investments'), research = fgRule(t10, /<>"BUY"\)\)$/);
  eq(shown(t10, 20, 32), 'RESEARCH ONLY — HELD BACK BY PLAN — WATCH: ' + HELD_TODO, 'a ticket kept as text');
  ok(holds(t10, research, 20, 11) && !holds(t10, research, 22, 11) && !holds(t10, research, 23, 11), 'the grey rule reads it as well');
  ok(shown(t10, 23, 32).indexOf(U) === 0, 'a dash is no ticket');
});

test('S36 (1.7.0) the name of the copy and the copy are one write: two runs at the same time show what now stands, or nothing', () => {
  // what one tick writes on the check tab and in row 3, from a page that shows the table before
  const buy = fgFinals(), held = fgFinals(), before = fgFinals(); held[3][1] = 'WATCH'; held[3][2] = 'Not today\'s pick.'; before[1][2] = 'as before';
  const more = held.concat([finalsOW([['QQN.US', 'BUY', 7, '', 9, 'Buy 7 shares.']], FG_AT)[1]]), T10 = 'Top_10_Investments', CK = '_Decision_Check';
  const load_ = (e, t) => { const g = e.book.getSheetByName('Final_Decisions'); g.getRange(1, 1, 12, t[0].length).clearContent(); g.getRange(1, 1, t.length, t[0].length).setValues(t); };
  const record = t => {
    const e = envFG({ Final_Decisions: before }), ops = []; e.ctx.fdcTick(); load_(e, t); const ck = e.book.getSheetByName(CK), real = ck.getRange;
    ck.getRange = (r, c, nr, nc) => { const g = real(r, c, nr, nc); for (const m of ['setValue', 'setValues', 'setFormula', 'clearContent']) { const f = g[m]; g[m] = a => { ops.push([r, c, nr, nc, m, a]); return f(a); }; } return g; };
    e.ctx.fdcTick(); const t10 = e.book.getSheetByName(T10); return { ops, three: t10.getRange(3, 1).getFormula(), cell: t10.getRange(22, 32).getFormula(), line: shown(t10, 3, 1) };
  };
  const mixes = (a, b) => { const out = []; const go = (i, j, m) => { if (i === a.length && j === b.length) { out.push(m); return; } if (i < a.length) go(i + 1, j, m.concat([a[i]])); if (j < b.length) go(i, j + 1, m.concat([b[j]])); }; go(0, 0, []); return out; };
  const R = { buy: record(buy), held: record(held), more: record(more) }, T = { buy, held, more };
  ok(/QQC\.US - Buy 99/.test(R.buy.line) && /BUY none/.test(R.held.line) && /QQN\.US - Buy 7/.test(R.more.line), 'each by itself');
  for (const [x, y] of [['buy', 'held'], ['more', 'held'], ['held', 'buy'], ['held', 'more']]) {   // x read the table before it changed, y after
    const e = envFG({ Final_Decisions: before }); e.ctx.fdcTick(); load_(e, T[y]); const t10 = e.book.getSheetByName(T10), ck = e.book.getSheetByName(CK), all = mixes(R[x].ops, R[y].ops); let seen = 0; ok(all.length >= 70, String(all.length));
    for (const last of [x, y]) {
      t10.getRange(3, 1).setFormula(R[last].three); t10.getRange(22, 32).setFormula(R[last].cell);
      for (const m of all) {
        for (const [r, c, nr, nc, op, a] of m) ck.getRange(r, c, nr, nc)[op](a);
        const line = shown(t10, 3, 1); if (line === R[y].line) seen++; else { ok(line.indexOf(U) > 0 && !/QQ[A-Z0-9]+\.US/.test(line), x + ' and ' + y + ', ' + last + ' wrote the page last: ' + line); ok(shown(t10, 22, 32).indexOf(U) === 0, 'the cell'); }
      }
    }
    ok(seen > 0, 'what stands now is shown when its writer came last');
  }
});

test('S38 (1.7.0) a row without a usable symbol, a withdrawn order that still says BUY, one share under two spellings: nothing is shown', () => {
  const OLD_BUY = /^OLD_BUY = "(.*)"$/m.exec(fs.readFileSync(path.join(ROOT, 'scripts', 'today_action_plan.py'), 'utf8'))[1], r = (...a) => finalsOW([a], FG_AT)[1];
  for (const [why, rows, state] of [['no symbol', [r('', 'BUY', 7, '', 9, 'Buy 7.')], 'malformed'], ['blanks', [r('  ', 'BUY', 7, '', 9, 'Buy 7.')], 'malformed'], ['an instruction alone', [['', '', 'Buy 7.']], 'malformed'], ['a space', [r('QQK B', 'HOLD', 7, '', 9, 'Hold.')], 'malformed'], ['an exchange before it', [r('NYSE:QQC', 'SELL', 7, '', 9, 'Sell all.')], 'malformed'], ['a second suffix', [r('QQC.N', 'SELL', 7, '', 9, 'Sell all.')], 'malformed'],
    ['withdrawn', [r('QQK.US', 'BUY', 7, '', 9, OLD_BUY)], 'contradiction'], ['withdrawn sale', [r('QQK.US', 'SELL', 7, '', 9, OLD_BUY)], 'contradiction'],
    ['two spellings', [r('QQK-B.US', 'HOLD', 7, '', 9, 'Hold.'), r('QQK.B', 'WATCH', '', '', '', 'x')], 'duplicate'], ['a stroke', [r('QQK/B', 'HOLD', 7, '', 9, 'Hold.'), r('QQK-B.US', 'WATCH', '', '', '', 'x')], 'duplicate'], ['no suffix', [r('QQC', 'HOLD', 7, '', 9, 'Hold.')], 'duplicate']]) {
    const width = fgFinals()[0].length, pad = x => x.concat(new Array(width - x.length).fill('')), e = envFG({ Final_Decisions: fgFinals().concat(rows.map(pad)) }), line = e.ctx.fdcTick();
    ok(line.indexOf('decisions UNAVAILABLE (' + state + ')') > 0, why + ': ' + line); nothingShown(e, why);
  }
  const apart = envFG({ Final_Decisions: fgFinals().concat([r('QQK-B.US', 'HOLD', 7, '', 9, 'Hold.'), r('QQKB.US', 'WATCH', '', '', '', 'x')]) }); apart.ctx.fdcTick(); ok(allShown(apart), 'QQKB is another company');
  for (const [row, col] of [[7, 2], [7, 3], [300, 2], [900, 3]]) { const e = envFG(); e.ctx.fdcTick(); ok(allShown(e)); e.book.getSheetByName('Final_Decisions').getRange(row, col).setValue('BUY'); nothingShown(e, 'row ' + row + ', column ' + col); }
});

test('S37 (1.7.0) a tab of that name that is not this file\'s is left as it is, also with this file\'s own words at its head, and by fdcRemoveColumn', () => {
  const MARK = makeEnv(world()).ctx.FDC.CHECK_MARK;
  for (const mine of [[['my notes', 1], ['', 'keep']], [['31_Final_Decision_Column.gs upgrade notes'], [''], [''], ['KEEP THIS']], [[MARK + ' copy'], ['CURRENT']], [[MARK.toLowerCase()]], [[''], ['', 'x']]]) {
    const e = envFG({ _Decision_Check: mine }), ck = e.book.getSheetByName('_Decision_Check'), was = JSON.stringify(Array.from(ck._cells.entries()));
    const line = e.ctx.fdcTick(); ok(/UNAVAILABLE \(unchecked\)/.test(line), line); nothingShown(e, 'a tab of somebody else');
    ok(shown(e.book.getSheetByName('Top_10_Investments'), 3, 1).indexOf('the workbook has a tab _Decision_Check that is not this file\'s: rename or remove it') > 0, shown(e.book.getSheetByName('Top_10_Investments'), 3, 1));
    e.book.getSheetByName('Final_Decisions').getRange(2, 12).setValue('x'); e.ctx.fdcTick(); eq(JSON.stringify(Array.from(ck._cells.entries())), was, 'nor when the decisions are not valid');
    e.ctx.fdcRemoveColumn(); ok(e.book.getSheetByName('_Decision_Check') === ck, 'not removed'); eq(JSON.stringify(Array.from(ck._cells.entries())), was);
    e.book._s.delete('_Decision_Check'); e.book.getSheetByName('Final_Decisions').getRange(2, 12).setValue(FG_AT); e.ctx.fdcTick(); ok(allShown(e), 'when that tab is gone the file makes its own');
  }
  const own = envFG(); own.ctx.fdcTick(); eq(shown(own.book.getSheetByName('_Decision_Check'), 1, 1), MARK); own.ctx.fdcRemoveColumn(); ok(!own.book.getSheetByName('_Decision_Check'), 'its own tab goes with the column');
  // a quite empty tab: left alone without a valid table and by fdcRemoveColumn; taken, and marked first, with one
  const t = envFG({ _Decision_Check: [] }), ck = t.book.getSheetByName('_Decision_Check'), fd = t.book.getSheetByName('Final_Decisions');
  fd.getRange(2, 12).setValue('x'); t.ctx.fdcTick(); eq(ck._cells.size, 0, 'not touched'); t.ctx.fdcRemoveColumn(); ok(t.book.getSheetByName('_Decision_Check') === ck, 'an empty tab is not removed');
  fd.getRange(2, 12).setValue(FG_AT); const real = ck.getRange; let first = null; ck.getRange = (r, c, nr, nc) => { const g = real(r, c, nr, nc); for (const w of ['setValue', 'setValues', 'setFormula', 'clearContent']) { const f = g[w]; g[w] = x => { if (!first) first = [r, c, w, x]; return f(x); }; } return g; };
  t.ctx.fdcTick(); ok(allShown(t), 'taken'); eq(JSON.stringify(first), JSON.stringify([1, 1, 'setValue', MARK]), 'marked before anything else');
  // a number as the sheet shows it: its grouping must be right
  for (const [x, v] of [['5,002', 5002], ['1,234,567.5', 1234567.5], ['5,2', null], ['1,5', null], ['1234,567', null], ['12,345', 12345], ['-3', -3], [5, 5], ['', null]]) eq(t.ctx.fdcNum_(x), v, String(x));
});

console.log((failed ? 'FAIL ' : 'PASS ') + passed + '/' + (passed + failed));
process.exit(failed ? 1 : 0);
