#!/usr/bin/env node
/* tests/test_dp2_v14180_feed_guard.js
 * Harness for apps_script/27_Decision_Pages_v2.gs v1.4.18 [FEED-GUARD] (the reviewer's rulings of 28 Dec 2026): nothing on
 * Portfolio_Decision_v2 or Top_10_Investments_v2 reads as the plan's decision after the decisions table has changed or ended.
 * The REAL files 27 and 31 (31_Final_Decision_Column.gs) run together in one vm; tests/sheet_formula_eval.js evaluates the
 * formulas and the conditional rules, so a test can ask what a page SHOWS at a later minute without another build. Sheet shim
 * from tests/test_dp2_v14170_inception_twr.js. Every decision, size and price below is invented; the board is the old fixture.
 * The v1.4.17 file (OLD, SHA-256 pinned d7ed21e9 = origin/main 884b9ad) is rebuilt by reversing the enumerated v1.4.18 hunks
 * (tests/js/dp2_edits_v14180.json).
 *   C0  oracle: reversal = v1.4.17; versions; both compile; the functions added and removed; ES5 / ASCII of the new lines
 *   C1  GOLDEN NEGATIVE: DP2_FINAL = off gives the 1.4.17 pages cell for cell, with file 31 or without it
 *   C2  while the table stands, the pages show what 1.4.17 wrote: every cell, colour and row; the one line added is named
 *   C3  the table has changed or ended: two builds from opposite decisions show the SAME pages - no word, number or colour of
 *       the decisions is left - for each way in which it can end, without a build
 *   C4  the reviewer's cases: a cost rewritten under the same time, a SELL added after the build, a row taken away
 *   C5  no literal of the plan is ever written outside a guard, in no order of the writes; the grey rule stands first
 *   C6  no table, no file 31, an older file 31, each kind of invalid table: no decision, no order, and the page says why
 *   C7  numbers of the table: 5,002 is 5002; 5,2 is no number and no order size
 *   C8  a SELL e-mail: sent when the table still stands; held back, with no cooldown used, when it changed or ended meanwhile
 *   C9  ACTIONS TODAY: the plan asks for nothing - said once, guarded; a holding without a row is named
 *   C10 the pure helpers
 *   The reviewer's findings on 2aff24b3 (28 Dec 2026, 14 failures of his own cases):
 *   C12 a heading that is read here stands twice (a second Decision, Symbol, Do today, Qty ...): no decision, not another one
 *   C13 a BUY or a SELL without an instruction: no decision, no e-mail, no cooldown; an e-mail never carries this page's own order
 *   C14 one security under two spellings (QQA, QQA.US): holdings, seats, qualified names, places and the quiet line; a class
 *       share is another security; a step for a holding that is not matched is shown, never an all-clear
 *   C15 the last look before the e-mail: check tab gone, WITHHELD, other id, typed over, the clock past the end during the read
 *   C16 the stop cell falls back to the same words for every holding, with a stop of record, without one, without a row; this
 *       page's own stop never asks for anything
 *   C17 a page BUILT without the decisions reads as one whose decisions have ended: chip, tiles, list, count of open sales
 *   The reviewer's findings on 701f3809 (28 Dec 2026):
 *   C18 one security in several rows: one instruction in ACTIONS TODAY and in the e-mail, one ticket on the seats, whatever the
 *       spellings; the lots keep their own analysis
 *   C19 one protective stop covers its shares once: the same words for two lots under one spelling and under two
 *   C20 a decision is given to a proven identity only: a class of one letter, never a longer one under another sign (the grid
 *       against core/symbols/security.py stands in tests/test_dp2_v14180_feed_guard.py); no step is left out in silence
 *   The reviewer's findings on 8effb2b7 (28 Dec 2026):
 *   C21 the broker's orders by a proven name: a class behind a space, a dot, a dash or a stroke, in any order of the ledger's rows,
 *       for a part, after the end, without file 31; another security's order is never credited; a doubtful one asks to verify
 *   C22 the one ticket stands on the last seat of its security under the plan's own spelling (what the plan reads back is tested
 *       with its own reader in tests/test_dp2_v14180_feed_guard.py)
 *   The reviewer's findings on 935cd19e (28 Dec 2026):
 *   C23 only a row that proves a working sale covers shares (status, what is left, one side, one kind, one price, good till cancelled), and
 *       two rows of one order are one; held to scripts/ibkr_capture.py by a drawn comparison in tests/test_dp2_v14180_feed_guard.py
 *   C24 where the broker's side is in doubt VERIFY AT IBKR FIRST stands before the plan's step: both pages, the e-mail and its subject
 *   The reviewer's findings on fb9d4381 (28 Dec 2026):
 *   C25 the broker's side is known from a whole, dated and recent capture alone; fresh tabs do not stand in for one
 *   C26 only the plan's two plain sentences are quiet; stops for more than is held, a sale limit beside a sale and shares that differ
 *       between the plan, the ledger and IBKR are verified first
 *   The reviewer's findings on 183c94cc (28 Dec 2026):
 *   C27 a step of the plan is repeated only beside the capture, the shares and the stops that it was decided on; a position that is
 *       not read cannot prove that there is none
 *   C28 the last look before an e-mail asks the broker's side too: the same capture, and not too old at that moment
 *   The reviewer's findings on 30de8c3b (28 Dec 2026):
 *   Two captures of one minute, the plan's step on the first and the page on the second:
 *   C29 a position sold today: its step stands while the position is closed there and the orders that it names are those that work
 *   C30 what contradicts a step comes before what is only in doubt: another position, an old stop that is gone, the sale limits and the orders in
 *       doubt that the words count in; the stop cell asks for no stop that the plan warns of
 *   C31 a purchase stands beside its own order and its stop alone; a share outside the plain US names counts under its very letters
 *   C32 the last look asks the plan's own page too: its run, its capture and the decisions that it shows
 *   The reviewer's findings on 6eaf5245 (28 Dec 2026), beside new cases of C29 and C31:
 *   C33 the plan's page and its table are apart: no decision at all, with a capture or without, on every market; two headers are none
 *   C34 the plan's page changes after a build: words, sizes and colours of the decisions go at once
 *   C35 the shares of a step are those of the ledger, with a capture or without, on every market, and still so at the last look
 *   C11 mutants
 * The last line is 'PASS k/k' (exit 1 on any failure).
 */
'use strict';
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const vm = require('vm');
const ROOT = path.join(__dirname, '..');
const NEW_PATH = process.argv[2] || path.join(ROOT, 'apps_script', '27_Decision_Pages_v2.gs');
const FDC_SRC = fs.readFileSync(path.join(ROOT, 'apps_script', '31_Final_Decision_Column.gs'), 'utf8');
const HISTORY = require(path.join(ROOT, 'tests', 'js', 'dp2_history.js'));
const { FErr, fEval, TZ } = require('./sheet_formula_eval.js');
const NEW = fs.readFileSync(NEW_PATH, 'utf8');
const FIX = JSON.parse(fs.readFileSync(path.join(ROOT, 'tests', 'fixtures', 'dp2_board_2026-11-02.json'), 'utf8'));
const EDITS = HISTORY.EDITS_V14180;
const V14170_SHA256 = 'd7ed21e9b72d6c4edb5c8d613071650987c9408c45874858e70ff0b37891aa6a';   // v1.4.17 (origin/main 884b9ad)
const NOW = Date.parse(FIX.frozen_now);   // 2026-11-02T06:24:00Z = 09:24 Riyadh
const MIN = 60000, HOUR = 60 * MIN;
const DASH = '\u2014';
const PDV = 'Portfolio_Decision_v2', T10 = 'Top_10_Investments_v2', TAB = 'Final_Decisions', CHECK = '_Decision_Check';
const OFF = 'DECISION UNAVAILABLE';
const sha256 = s => crypto.createHash('sha256').update(s).digest('hex');
const plain = v => (v === undefined ? undefined : JSON.parse(JSON.stringify(v)));
const clone = plain;

let passed = 0, failed = 0;
function test(name, fn) {
  try { fn(); passed++; console.log('PASS ' + name); }
  catch (e) { failed++; console.log('FAIL ' + name + '\n  ' + String(e && e.stack || e).split('\n').slice(0, 7).join('\n  ')); }
}
function ok(c, m) { if (!c) throw new Error(m || 'assertion failed'); }
function eq(a, b, m) { if (a !== b) throw new Error((m || 'not equal') + ': ' + JSON.stringify(a) + ' !== ' + JSON.stringify(b)); }
function deq(a, b, m) {
  const ja = JSON.stringify(a), jb = JSON.stringify(b);
  if (ja !== jb) {
    let i = 0; while (i < ja.length && ja[i] === jb[i]) i++;
    throw new Error((m || 'deep-equal') + ' differs at ' + i + ': ...' + ja.slice(Math.max(0, i - 160), i + 200) + ' | ...' + jb.slice(Math.max(0, i - 160), i + 200));
  }
}

/* ------------------------------------------------------------ what a cell shows */
function evalAt(sh, r, c, formula, shift, across) {
  const book = sh._book, env = { tz: book.getSpreadsheetTimeZone(), sheet: sh.getName(), row: r, col: c, nowMs: book.clock.ms, shift: shift || 0, across: across || 0,
    lastRow: n => { const s = book.getSheetByName(n); if (!s) throw new FErr('#REF!'); return s.getLastRow(); },
    read: (n, R, C) => {
      const s = book.getSheetByName(n); if (!s) throw new FErr('#REF!');
      const x = s._cells.get(R + ':' + C);
      if (x && x.f) return /SPARKLINE\(/.test(x.f) ? 0 : fEval(x.f, Object.assign({}, env, { sheet: n, row: R, col: C, shift: 0, across: 0 }));
      return x && x.v !== undefined && x.v !== null ? x.v : '';
    } };
  if (memo) {
    if (!split.has(formula)) { const m = GUARD.exec(formula); split.set(formula, m ? [formula.slice(0, m.index), m[0], formula.slice(m.index + m[0].length)] : null); }
    const p = split.get(formula); if (p) { if (!memo.has(p[1])) memo.set(p[1], fEval('=' + p[1], env) ? 'TRUE' : 'FALSE'); formula = p[0] + memo.get(p[1]) + p[2]; }
  }
  return fEval(formula, env);
}
/* one question stands in every guarded cell and rule: while one page is read nothing is written, so it is worked out once */
const GUARD = /OR\(IFERROR\(OR\((?:INDIRECT\(")?_Decision_Check!.*?,TRUE\),IFERROR\(OR\(SUMPRODUCT\(.*?,3\*ROWS\(.*?,TRUE\)\)/;
let memo = null; const split = new Map();
const once = f => (...a) => { const own = !memo; if (own) memo = new Map(); try { return f(...a); } finally { if (own) memo = null; } };
function shown(sh, r, c) {
  const x = sh._cells.get(r + ':' + c);
  if (!x) return '';
  if (!x.f) return x.v !== undefined && x.v !== null ? x.v : '';
  if (/SPARKLINE\(/.test(x.f)) return x.f;   // the price line of a seat: this file's own, not a decision
  try { return evalAt(sh, r, c, x.f); } catch (e) { if (e instanceof FErr) return e.message; throw e; }
}
const val = (sh, r, c) => { const x = sh._cells.get(r + ':' + c); return x && x.v !== undefined && x.v !== null ? x.v : ''; };
const rowsWhere = (sh, c, pred) => { const out = []; for (let r = 1; r <= sh.getLastRow(); r++) if (pred(String(val(sh, r, c)))) out.push(r); return out; };
/* the cell as it is seen: its words, and its colours after the first rule of the page that holds for it */
function seen(sh, r, c) {
  const x = sh._cells.get(r + ':' + c) || {}, out = { t: shown(sh, r, c), fg: x.fg || '', bg: x.bg || '', fw: x.fw || '', fst: x.fst || '' };
  for (const rule of out.t === '' ? [] : sh._rules()) {   // both kinds of rules speak of words or of the colour of words
    const rg = rule.spec.ranges.find(g => r >= g.getRow() && r < g.getRow() + g.getNumRows() && c >= g.getColumn() && c < g.getColumn() + g.getNumColumns());
    if (!rg) continue;
    let on = false;
    try { on = evalAt(sh, r, c, rule.spec.formula, r - rule.spec.ranges[0].getRow(), c - rule.spec.ranges[0].getColumn()) === true; } catch (e) { if (!(e instanceof FErr)) throw e; }
    if (!on) continue;
    if (rule.spec.bg) out.bg = rule.spec.bg; if (rule.spec.fg) out.fg = rule.spec.fg; if (rule.spec.bold === false) out.fw = '';
    break;
  }
  if (out.fw === 'normal') out.fw = '';
  return out;
}
const page = once(function (sh, plainColours) {   // every cell with words, and every cell with a colour of its own
  const out = {};
  for (const k of sh._cells.keys()) {
    const [r, c] = k.split(':').map(Number), s = plainColours ? Object.assign({ t: shown(sh, r, c) }, (({ fg, bg, fw, fst }) => ({ fg: fg || '', bg: bg || '', fw: fw && fw !== 'normal' ? fw : '', fst: fst || '' }))(sh._cells.get(k))) : seen(sh, r, c);
    if (s.t === '') { s.fg = ''; s.fw = ''; s.fst = ''; }   // the colour of letters shows on letters only
    if (s.t !== '' || s.bg) out[k] = s;
  }
  return out;
});
const words = p => Object.keys(p).map(k => String(p[k].t)).filter(t => t !== '');
function colLetter(n) { let s = ''; while (n > 0) { const m = (n - 1) % 26; s = String.fromCharCode(65 + m) + s; n = Math.floor((n - 1) / 26); } return s; }
function makeBook() {
  const sheets = new Map();
  const book = {
    calls: [], toasts: [],
    getSheetByName(n) { return sheets.get(n) || null; },
    insertSheet(n) { const s = makeSheet(book, n); sheets.set(n, s); book.calls.push('insertSheet|' + n); return s; },
    toast(msg, title, sec) { book.toasts.push([String(msg), String(title), sec]); book.calls.push('toast|' + msg + '|' + title + '|' + sec); },
    getSpreadsheetTimeZone() { return 'Asia/Riyadh'; },
    setActiveSheet(sh) { book.calls.push('setActiveSheet|' + sh.getName()); return sh; },
    getName() { return 'TFB'; }, getRecalculationInterval() { return 'ON_CHANGE'; }, deleteSheet(s) { sheets.delete(s.getName()); }
  };
  book._sheets = sheets;
  book.load = (name, grid) => { const s = makeSheet(book, name); sheets.set(name, s); s._load(grid); return s; };
  return book;
}
function makeSheet(book, name) {
  const cells = new Map();
  let maxRows = 1000, maxCols = 26, frozen = 0, hidden = false, gridHidden = false;
  let merges = [], borders = [], charts = [], cf = [];
  const rowH = {}, colW = {};
  const key = (r, c) => r + ':' + c;
  const log = m => book.calls.push(name + '|' + m);
  const cell = (r, c) => { const k = key(r, c); let x = cells.get(k); if (!x) { x = {}; cells.set(k, x); } return x; };
  const has = x => x && (x.f || (x.v !== undefined && x.v !== '' && x.v !== null));
  const sheet = {
    _cells: cells, _book: book, _rules: () => cf,
    _state() {
      const cl = [];
      for (const [k, x] of cells) cl.push(k + '=' + JSON.stringify(x));
      cl.sort();
      return { cells: cl, merges: merges.slice().sort(), borders: borders.slice(), rowH: Object.assign({}, rowH), colW: Object.assign({}, colW),
               frozen, hidden, gridHidden, charts: charts.map(c => c.spec), maxRows, maxCols };
    },
    _load(grid) {
      for (let i = 0; i < grid.length; i++) for (let j = 0; j < grid[i].length; j++) { const v = grid[i][j]; if (v !== '' && v !== null && v !== undefined) cell(i + 1, j + 1).v = v; }
      maxRows = Math.max(maxRows, grid.length); maxCols = Math.max(maxCols, grid.reduce((m, r) => Math.max(m, r.length), 0));
    },
    _rows(n) { maxRows = n; }, getName: () => name, getParent: () => book,
    getLastRow() { let m = 0; for (const [k, x] of cells) if (has(x)) m = Math.max(m, +k.split(':')[0]); return m; },
    getLastColumn() { let m = 0; for (const [k, x] of cells) if (has(x)) m = Math.max(m, +k.split(':')[1]); return m; },
    getMaxRows: () => maxRows, getMaxColumns: () => maxCols,
    getRange(r, c, nr, nc) {
      if (typeof r !== 'number') throw new Error('A1 notation is not modelled');
      nr = nr === undefined ? 1 : nr; nc = nc === undefined ? 1 : nc;
      if (!(r >= 1 && c >= 1 && nr >= 1 && nc >= 1)) throw new Error('range shape ' + [r, c, nr, nc]);
      if (c + nc - 1 > maxCols || r + nr - 1 > maxRows) throw new Error('beyond the sheet: ' + [r, c, nr, nc] + ' > ' + [maxRows, maxCols]);   // Codex P1, #1002: Sheets enforces the bounds
      return makeRange(r, c, nr, nc);
    },
    getDataRange() { return makeRange(1, 1, Math.max(1, sheet.getLastRow()), Math.max(1, sheet.getLastColumn())); },
    insertColumnsAfter(a, n) { maxCols += n; log('insertColumnsAfter|' + a + '|' + n); },
    deleteColumns(s, n) { maxCols -= n; for (const k of Array.from(cells.keys())) { const c = +k.split(':')[1]; if (c >= s && c < s + n) cells.delete(k); } log('deleteColumns|' + s + '|' + n); },
    insertRowsAfter(a, n) { maxRows += n; log('insertRowsAfter|' + a + '|' + n); },
    setColumnWidth(c, w) { colW[c] = w; log('setColumnWidth|' + c + '|' + w); },
    setRowHeight(r, h) { rowH[r] = h; log('setRowHeight|' + r + '|' + h); },
    setRowHeightsForced(r, n, h) { for (let i = 0; i < n; i++) rowH[r + i] = h; log('setRowHeightsForced|' + r + '|' + n + '|' + h); },
    setHiddenGridlines(b) { gridHidden = b; log('setHiddenGridlines|' + b); },
    setFrozenRows(n) { frozen = n; log('setFrozenRows|' + n); },
    getFrozenRows: () => frozen,
    clear() { cells.clear(); merges = []; borders = []; log('clear'); },
    clearConditionalFormatRules() { cf = []; log('clearConditionalFormatRules'); },
    getConditionalFormatRules: () => cf.slice(),
    setConditionalFormatRules(rules) { cf = rules.slice(); log('setConditionalFormatRules|' + rules.map(x => x.spec.formula).join(' || ')); },
    getCharts: () => charts.slice(),
    removeChart(ch) { charts = charts.filter(x => x !== ch); log('removeChart'); },
    newChart() { return makeChartBuilder(); },
    insertChart(ch) { charts.push(ch); log('insertChart|' + JSON.stringify(ch.spec)); },
    hideSheet() { hidden = true; log('hideSheet'); }
  };
  function makeRange(r, c, nr, nc) {
    const self = {};
    const tag = r + ',' + c + ',' + nr + ',' + nc;
    const each = fn => { for (let i = 0; i < nr; i++) for (let j = 0; j < nc; j++) fn(r + i, c + j, i, j); };
    const setAll = (field, m) => v => { each((R, C) => { cell(R, C)[field] = v; }); log(m + '|' + tag + '|' + JSON.stringify(v)); return self; };
    Object.assign(self, {
      // as the sheet does it: a text that begins with '=' is a formula, unless the cell holds plain text ('@')
      setValue(v) { const x = cell(r, c); if (typeof v === 'string' && v[0] === '=' && x.nf !== '@') { x.f = v; x.v = ''; } else { x.v = v; delete x.f; } log('setValue|' + tag + '|' + JSON.stringify(v)); return self; },
      setValues(g) {
        if (!(Array.isArray(g) && g.length === nr && g.every(row => Array.isArray(row) && row.length === nc))) throw new Error('setValues shape ' + tag);
        each((R, C, i, j) => { const x = cell(R, C); x.v = x.nf === '@' ? String(g[i][j]) : g[i][j]; delete x.f; }); log('setValues|' + tag + '|' + JSON.stringify(g)); return self;
      },
      setFormula(f) { const x = cell(r, c); if (x.nf === '@') throw new Error('a formula into a plain-text cell: ' + name + ' ' + tag); x.f = f; x.v = ''; log('setFormula|' + tag + '|' + f); return self; },
      getValues() { return Array.from({ length: nr }, (_, i) => Array.from({ length: nc }, (_, j) => { const x = cells.get(key(r + i, c + j)); return x && x.f ? shown(sheet, r + i, c + j) : x && x.v !== undefined && x.v !== null ? x.v : ''; })); },
      getDisplayValues() { return self.getValues().map(row => row.map(v => v === true ? 'TRUE' : v === false ? 'FALSE' : String(v))); },
      getFormula() { const x = cells.get(key(r, c)); return x && x.f ? x.f : ''; },
      clearContent() { each((R, C) => { const x = cells.get(key(R, C)); if (x) { delete x.f; x.v = ''; } }); log('clearContent|' + tag); return self; },
      clear() { each((R, C) => cells.delete(key(R, C))); log('clear|' + tag); return self; },
      setBackground: setAll('bg', 'setBackground'), setFontColor: setAll('fg', 'setFontColor'), setFontWeight: setAll('fw', 'setFontWeight'),
      setFontSize: setAll('fs', 'setFontSize'), setFontFamily: setAll('ff', 'setFontFamily'), setFontStyle: setAll('fst', 'setFontStyle'),
      setNumberFormat: setAll('nf', 'setNumberFormat'), setWrap: setAll('wrap', 'setWrap'),
      setHorizontalAlignment: setAll('ha', 'setHorizontalAlignment'), setVerticalAlignment: setAll('va', 'setVerticalAlignment'),
      setBorder(...a) { borders.push(tag + '|' + a.map(String).join('|')); log('setBorder|' + tag + '|' + a.map(String).join('|')); return self; },
      merge() { merges.push(tag); log('merge|' + tag); return self; },
      breakApart() {
        merges = merges.filter(m => { const [mr, mc, mnr, mnc] = m.split(',').map(Number); return mr + mnr - 1 < r || mr > r + nr - 1 || mc + mnc - 1 < c || mc > c + nc - 1; });
        log('breakApart|' + tag); return self;
      },
      getA1Notation() { return name + '!' + colLetter(c) + r + ':' + colLetter(c + nc - 1) + (r + nr - 1); },
      getRow: () => r, getColumn: () => c, getNumRows: () => nr, getNumColumns: () => nc
    });
    return self;
  }
  return sheet;
}
function makeChartBuilder() {
  const spec = { ranges: [], options: {}, type: null, pos: null, headers: null };
  const b = {
    addRange(rg) { spec.ranges.push(rg.getA1Notation()); return b; },
    setNumHeaders(n) { spec.headers = n; return b; },
    setPosition(r, c, ox, oy) { spec.pos = [r, c, ox, oy]; return b; },
    setOption(k, v) { spec.options[k] = plain(v); return b; },
    setChartType(t) { spec.type = t; return b; },
    build() { return { spec: plain(spec) }; }
  };
  return b;
}
function fakeDate(nowMs) {
  const RealDate = Date;
  class FakeDate extends RealDate {
    constructor(...a) { if (a.length === 0) super(nowMs); else super(...a); }
    static now() { return nowMs; }
  }
  return FakeDate;
}
function formatDate(d, tz, pattern) {
  const ms = (d && typeof d.getTime === 'function') ? d.getTime() : Date.parse(String(d));
  const off = /Riyadh/.test(String(tz)) ? 3 : (/New_York/.test(String(tz)) ? -4 : 0);
  const t = new Date(ms + off * 3600000), p = n => (n < 10 ? '0' : '') + n;
  return String(pattern).replace('yyyy', t.getUTCFullYear()).replace('MM', p(t.getUTCMonth() + 1)).replace('dd', p(t.getUTCDate()))
    .replace('HH', p(t.getUTCHours())).replace('mm', p(t.getUTCMinutes())).replace('ss', p(t.getUTCSeconds()));
}
/* ------------------------------------------------------------ fixture -> workbook */
function padRow(row, n) { const r = row.slice(); while (r.length < n) r.push(''); return r; }
function top10Grid(t) {
  const W = 30, g = [];
  const put = (r, row) => { while (g.length < r) g.push(padRow([], W)); g[r - 1] = padRow(row, W); };
  put(1, [t.title]); put(2, ['Status', t.status]); put(4, ['CONTROL PANEL']);
  t.panel.forEach((row, i) => put(5 + i, row));
  put(14, ['KPIs']); put(15, t.kpi_labels); put(16, t.kpi_values);
  put(18, [t.banner]); put(19, t.seat_headers);
  t.seats.forEach((s, i) => put(20 + i, s));
  let r = 20 + t.seats.length + 1;
  put(r++, ['ALERTS']); put(r++, ['Type', 'Count', 'Required action']); t.alerts.forEach(a => put(r++, a)); r++;
  put(r++, ['ALL QUALIFIED ' + DASH + ' INVEST opportunity set (' + t.qualified.length + ')']); put(r++, t.qualified_headers); t.qualified.forEach(q => put(r++, q)); r++;
  put(r++, [t.gaps_title]); put(r++, t.gaps_headers); t.gaps.forEach(x => put(r++, x));
  return g;
}
const statusGrid = kv => [['Global Key', 'Value']].concat(Object.keys(kv).map(k => [k, kv[k]]));
const pdGrid = pd => [['PORTFOLIO DECISION'], ['Status', pd.status], ['']].concat(pd.panel);
const s1Grid = s1 => [s1.title, [''], ['#', 'Criterion', 'Status', 'Detail']].concat(s1.criteria);
const ledgerGrid = l => [['PORTFOLIO COST BASIS'], ['Status', l.status], [''], l.headers].concat(l.lots);
const mpGrid = m => [m.headers].concat(m.rows);
function gmGrid(counts) {
  const g = [['Symbol', 'Name', 'Investability Status']];
  let n = 0;
  for (const k of Object.keys(counts)) for (let i = 0; i < counts[k]; i++) { n++; g.push(['GM' + n + '.US', 'Global name ' + n, k]); }
  return g;
}
function perfGrid(rows) {
  const g = [['Record ID', 'Status', 'Outcome', 'Entry Investability', 'Entry Recommendation', 'Horizon']];
  rows.forEach((x, i) => g.push(['PL-' + (i + 1), 'matured', x[0], x[1], x[2], x[3]]));
  return g;
}
function barsGrid(spec) {
  const g = [['Symbol', 'Key', 'Date', 'Open', 'High', 'Low', 'Close', 'Source', 'Fetched (Riyadh)']];
  for (const sym of Object.keys(spec)) {
    const b = spec[sym];
    let d = Date.UTC(2026, 8, 21), n = 0;
    while (n < 30) {
      const wd = new Date(d).getUTCDay();
      if (wd !== 0 && wd !== 6) {
        const c = Math.round((b.base + b.step * ((n % 7) - 3)) * 100) / 100;
        g.push([sym, sym.replace(/\.US$/, ''), new Date(d).toISOString().slice(0, 10), Math.round((c - b.step * 0.3) * 100) / 100,
                Math.round((c + b.step * 1.2) * 100) / 100, Math.round((c - b.step * 1.1) * 100) / 100, c, 'yahoo', '2026-11-01 18:00']);
        n++;
      }
      d += 86400000;
    }
  }
  return g;
}
/* ------------------------------------------------------------ environments and builds */
const FHEAD = ['Symbol', 'Decision', 'Do today', 'Qty', 'Limit', 'Stop', 'Cost SAR', 'Why', 'Rule of record', "Other pages' own rules",
               'Analysis differs on', 'Decided At (Riyadh)', 'Version'];
const AT = '2026-11-02 09:00';
// a second US holding beside the fixture's one
const H2 = 'ZQA.US';
FIX.ledger.lots.splice(1, 0, [H2, 'Invented Two Corp', 'USD', 'Active', '2026-10-19', 20, 50, 1000, 21, 3.75, 3937.5, 187.5, 0, 187.5, 0.05, 14]);
FIX.my_portfolio.rows.splice(1, 0, [H2, 'Equity', 'Industrials', 'Tools', 'NYSE', 21, 24, 15, 66, 55, 1, 4, 14, 70, 'Medium', 'HOLD', 'invented', 50, 20, 25, 'engine', '']);
FIX.ibkr_capture.json.positions.positions.forEach(p => { p.contract_description = p.symbol; });
FIX.ibkr_capture.json.positions.positions.push({ symbol: 'ZQA', contract_description: 'ZQA', position: 50 });
FIX.ibkr_capture.json.orders.orders.push({ primary_description: 'SELL 50 ZQA STP 15.00', secondary_description: 'STP 15.00 GTC', order_type: 'STP', side: 'SELL', total_shares_qty: 50, remaining_shares_qty: 50, order_status: 'SUBMITTED', order_time: '2026-10-19T14:40:00Z' });
// the stocks of the board, by their places: two holdings, three seats, two qualified names without a seat
const col = (h, n) => h.indexOf(n);
const seatSyms = FIX.top10.seats.map(s => s[col(FIX.top10.seat_headers, 'Symbol')]);
const qualSyms = FIX.top10.qualified.map(s => s[col(FIX.top10.qualified_headers, 'Symbol')]);
const HOLD_SYMS = FIX.ledger.lots.map(l => l[0]).filter((s, i, a) => a.indexOf(s) === i);
const H1 = HOLD_SYMS[0];
const [S1, S2, S3] = seatSyms.filter(s => HOLD_SYMS.indexOf(s) < 0);
const [Q1, Q2] = qualSyms.filter(s => seatSyms.indexOf(s) < 0 && HOLD_SYMS.indexOf(s) < 0);
const row = (sym, dec, todo, qty, limit, stop, cost, at) => [sym, dec, todo, qty === undefined ? '' : qty, limit || '', stop === undefined ? '' : stop, cost === undefined ? '' : cost,
  'synthetic', dec === 'BUY' || dec === 'WATCH' ? 'Daily Plan' : 'Exit Plan', '', 'none', at || AT, '1.20.2'];
const table = rows => [FHEAD].concat(rows);
/* two tables of the same shape and time, with opposite decisions */
const tableA = at => table([
  row(H1, 'SELL', 'Sell all 7311 sh at the market: alpha stop.', 174, '', 71.11, '', at), row(H2, 'HOLD', 'Hold; stop 81.13.', 50, '', 81.13, '', at),
  row(S1, 'BUY', 'Buy 7313 sh, limit 91.17, alpha.', 7313, '91.17', 82.17, 73131, at), row(S2, 'WATCH', 'No order today.', '', '', '', '', at),
  row(Q1, 'DO NOT INVEST', 'No order today.', '', '', '', '', at), row(Q2, 'BUY', 'Buy 7314 sh, limit 92.19, alpha.', 7314, '92.19', 83.19, 73141, at)]);
const tableB = at => table([
  row(H1, 'HOLD', 'Hold; stop 61.11.', 174, '', 61.11, '', at), row(H2, 'SELL', 'Sell all 6312 sh at the market: beta stop.', 50, '', 62.13, '', at),
  row(S1, 'WATCH', 'No order today.', '', '', '', '', at), row(S2, 'BUY', 'Buy 6313 sh, limit 63.17, beta.', 6313, '63.17', 60.17, 63131, at),
  row(Q1, 'BUY', 'Buy 6314 sh, limit 64.19, beta.', 6314, '64.19', 60.19, 63141, at), row(Q2, 'DO NOT INVEST', 'No order today.', '', '', '', '', at)]);
const PLAN = /ONE DECISION PER STOCK:|alpha|beta|FINAL: (?!DECISION UNAVAILABLE)[A-Z]|7,?31\d|6,?31\d|73,?131|73,?141|63,?131|63,?141|71\.11|81\.13|61\.11|62\.13|8[23]\.1[79]|60\.1[79]|9[12]\.1[79]|6[34]\.1[79]|\bBUY \d|NO NEW BUY|TODAY'S DECISIONS|asks for no action|no buy|stop of record/;

const NO_NET = { fetch() { return { getResponseCode: () => 404, getContentText: () => '{}' }; } };
function dropped(to = 15) {   // a live history of the invented holding: about 20 until the entry day, then 15 - its own rule reads a stop hit
  const ts = [], o = [], h = [], l = [], c = [];
  for (let d = Date.UTC(2026, 8, 1, 14, 30); d <= Date.UTC(2026, 9, 30, 14, 30); d += 24 * HOUR) {
    const wd = new Date(d).getUTCDay(); if (wd === 0 || wd === 6) continue;
    const base = d > Date.UTC(2026, 9, 20, 23, 0) ? to : 20 + ((ts.length % 3) - 1) * 0.05;
    ts.push(d / 1000); o.push(base); h.push(base + 0.15); l.push(base - 0.15); c.push(base);
  }
  const body = JSON.stringify({ chart: { result: [{ meta: { regularMarketPrice: to, currency: 'USD', exchangeTimezoneName: 'America/New_York' }, timestamp: ts, indicators: { quote: [{ open: o, high: h, low: l, close: c }] } }] } });
  return { fetch(url) { return /chart\/ZQA\b/.test(url) ? { getResponseCode: () => 200, getContentText: () => body } : { getResponseCode: () => 404, getContentText: () => '{}' }; } };
}
/* what the plan writes beside the decisions: its record of the broker's side (Order status, from the capture that it has read: opts.first, else the one of the
 * build), and its own page of the same run with the same decisions, which names that capture (opts.saw: another time, or null = none; opts.plan: another run,
 * or null = no page) */
let REF = null;
function orderWords(r, cap) {
  if (!REF) { REF = { Logger: { log() {} } }; vm.createContext(REF); compiled(FDC_SRC, '31_Final_Decision_Column.gs').runInContext(REF); compiled(NEW, '27_Decision_Pages_v2.gs').runInContext(REF); }
  if (r[1] === 'BUY') return /^Reduce the buy order/.test(r[2]) ? 'WORKING at IBKR: 250 share(s) at 33.30 - reduce it to the plan\'s 222' : /^Cancel the duplicate/.test(r[2]) ? '2 WORKING orders at IBKR: 444 share(s) at 33.30 - duplicate, keep 222' : /^The buy order/.test(r[2]) ? 'WORKING at IBKR: 222 share(s) at 33.30' : 'NOT PLACED';
  if ((r[1] !== 'HOLD' && r[1] !== 'SELL') || /\.SR$/.test(r[0]) || r[5] === '') return '';
  const book = cap && cap.json && cap.json.orders && cap.json.orders.orders;
  if (/ sold today: the position is 0/.test(r[2])) { const b = REF.dp2PosBracket_({ sales: REF.dp2BrokerRows_(book), held: {}, there: null }, r[0]); return 'SOLD at IBKR today (position 0)' + (b.live.length ? '; sell order still working: ' + b.live.map(o => (o.type === 'LIMIT' ? 'limit ' : 'stop ') + o.price.toFixed(2) + ' for ' + o.qty + ' shares').join('; ') : ''); }
  const orders = cap && cap.json && cap.json.orders && cap.json.orders.orders; if (!Array.isArray(orders)) return 'stop orders at IBKR not known (no capture)';
  const br = REF.dp2PosBracket_({ sales: REF.dp2BrokerRows_(orders), held: {}, there: null }, r[0]);
  return br.stopQty > 0 ? 'stop ' + br.stop.toFixed(2) + ' working on ' + br.stopQty + ' share(s)' : 'NO STOP WORKING at IBKR';
}
/* the orders that the plan names in its words beside a step: those in doubt, and with a sale the working sale limits (its unsure_text, sales_there) */
function alsoListed(r, cap) {
  const orders = cap && cap.json && cap.json.orders && cap.json.orders.orders; if (!Array.isArray(orders) || (r[1] !== 'HOLD' && r[1] !== 'SELL') || /\.SR$/.test(r[0]) || /that the capture does not confirm|a sale limit at |^(Hold\. )?Verify\b/.test(r[2])) return '';
  const br = REF.dp2PosBracket_({ sales: REF.dp2BrokerRows_(orders), held: {}, there: null }, r[0]), said = (r[1] === 'SELL' ? br.live.filter(o => o.type === 'LIMIT') : []).map(o => 'a sale limit at ' + o.price.toFixed(2) + ' for ' + o.qty + ' shares')
    .concat(br.unsure.filter(o => o !== undefined).map(o => (o.type.charAt(0) !== '?' ? 'a stop order ' + (o.price === null ? '' : 'at ' + o.price.toFixed(2) + ' ') + 'on ' + o.qty + ' share(s) that the capture does not confirm as working (its row says so)' : 'an order that may sell, on ' + o.qty + ' share(s) that the capture does not confirm as working (its row ' + o.type.slice(2) + ' so)')));
  return said.length ? ' IBKR also lists ' + said.join(' and ') + ': check there whether it sells ' + REF.dp2SecKey_(r[0]) + '.' : '';
}
const recorded = (t, cap, plain) => (JSON.stringify(t[0]) !== JSON.stringify(FHEAD) ? t : t.map((r, i) => { const words = i ? orderWords(r, cap) : 'Order status', more = i && !plain ? alsoListed(r, cap) : ''; return r.map((v, c) => (c === 2 && more ? v + more : v)).concat(i ? 'OK' : 'Control status', words); }));
const HOME_ = '2222.SR', atHome = (n, l) => { l = clone(l || FIX.ledger); l.lots.push([HOME_, 'Invented Home Corp', 'SAR', 'Active', '2026-10-19', 30, n, 30 * n, 31, 1, 31 * n, n, 0, n, 0.0333, 14]); return l; };   // a share of Tadawul in the ledger
function planPage(book, opts) {
  const t = ((opts.first || opts.capture || FIX.ibkr_capture).json || {}).captured_at, ms = Date.parse(t), saw = opts.saw !== undefined ? opts.saw : (isNaN(ms) ? null : formatDate(new Date(ms), 'Asia/Riyadh', 'yyyy-MM-dd HH:mm'));
  const rows = [], sh = book.getSheetByName(TAB); for (let r = 2; r <= sh.getLastRow(); r++) rows.push([1, 2, 3].map(c => val(sh, r, c)));
const plan_ = book.load('Today_Action_Plan', [['TODAY ACTION PLAN - Mon 2 Nov 2026'], ['Built ' + (opts.plan || (opts.final[1] || [])[11]) + ' Riyadh \u00b7 today_action_plan 1.20.3 \u00b7 copied from Exit_Plan'], ['1 step(s) on holdings'], ['STOP CHECK - the Exit Plan\'s word per holding \u00b7 IBKR capture of 2026-11-01 00:10 Riyadh: 2 aligned'],
    ['Step', 'Symbol \u00b7 from', 'What to do'], ['1', 'ZQX.US', 'an invented step'], [''], ['ONE DECISION PER STOCK - every page shows this decision'], ['Symbol', 'Decision', 'Do today']].concat(rows, [[''], ['Symbol', 'This plan', 'Top 10 (main)'], ['ZQX.US', 'none', 'none'], [''], ['B. HOLDINGS (2)' + (saw ? ' - broker stops from the IBKR capture of ' + saw + ' Riyadh' : '')], ['Symbol', 'Name', 'Shares']])); plan_._rows(plan_.getLastRow() + 1);   // the plan gives its page one line more than it writes
}
const COMPILED = new Map();   // one compilation a source: the battery builds the pages some hundred times
function compiled(source, filename) { if (!COMPILED.has(source)) { if (COMPILED.size > 8) COMPILED.delete(COMPILED.keys().next().value); COMPILED.set(source, new vm.Script(source, { filename })); } return COMPILED.get(source); }
function makeEnv(source, opts) {
  opts = opts || {};
  const b = { top10: clone(opts.top10 || FIX.top10), kv: clone(FIX.status_kv) };
  const book = opts.book || makeBook();
  if (!opts.book) {
    book.clock = { ms: opts.now || NOW };
    book.load('Top_10_Investments', top10Grid(b.top10));
    book.load('_Status', statusGrid(b.kv));
    book.load('Portfolio_Decision', pdGrid(FIX.pd));
    book.load('S1_Gate', s1Grid(FIX.s1));
    book.load('_Portfolio_CostBasis', ledgerGrid(opts.ledger || ((opts.final || []).some(r => r[0] === HOME_) ? atHome(9) : FIX.ledger)));   // a table that names the home share: nine of it are held
    book.load('My_Portfolio', mpGrid(FIX.my_portfolio));
    book.load('Global_Markets', gmGrid(FIX.global_markets_status));
    book.load('Performance_Log', perfGrid(FIX.performance_log));
    book.load('_DP2_Exit_Engine', barsGrid(FIX.bars));
    if (opts.final) book.load(TAB, recorded(opts.final, opts.first || opts.capture || FIX.ibkr_capture, opts.words === 'plain'));
    if (opts.final && opts.plan !== null) planPage(book, opts);
    if (opts.edit) opts.edit(book);
    if (opts.calls) book.calls = opts.calls;
  }
  const props = opts.props || {}, logs = [], mails = [];
  class BookDate extends Date { constructor(...a) { if (a.length === 0) super(book.clock.ms); else super(...a); } static now() { return book.clock.ms; } }
  const ruleBuilder = () => { const spec = {}; const rb = { whenFormulaSatisfied(f) { spec.formula = f; return rb; }, setBackground(v) { spec.bg = v; return rb; }, setFontColor(v) { spec.fg = v; return rb; },
    setBold(v) { spec.bold = v; return rb; }, setRanges(g) { spec.ranges = g; return rb; }, build() { return { spec, getRanges: () => spec.ranges }; } }; return rb; };
  const ctx = {
    Date: BookDate,
    SpreadsheetApp: { getActive: () => book, getActiveSpreadsheet: () => book, flush() {}, newConditionalFormatRule: ruleBuilder, getUi() { throw new Error('no ui in the harness'); }, BorderStyle: { SOLID: 'SOLID' } },
    PropertiesService: { getScriptProperties() { return { getProperty: k => (Object.prototype.hasOwnProperty.call(props, k) ? props[k] : null), setProperty(k, v) { props[k] = String(v); }, deleteProperty(k) { delete props[k]; }, getProperties: () => Object.assign({}, props) }; } },
    Utilities: { formatDate: (d, tz, f) => (f === 'Z' ? TZ[tz] : formatDate(d, tz, f)), sleep() {} },
    LockService: { getScriptLock() { return { tryLock() { const f = opts.onLock; opts.onLock = null; if (f) f(book); return true; }, releaseLock() {} }; } },
    MailApp: { sendEmail(...a) { mails.push(plain(a)); }, getRemainingDailyQuota() { return 100; } },
    Session: { getEffectiveUser() { return { getEmail() { return 'owner@example.test'; } }; }, getActiveUser() { return { getEmail() { return 'owner@example.test'; } }; }, getScriptTimeZone() { return 'Asia/Riyadh'; } },
    UrlFetchApp: opts.fetch || NO_NET, Logger: { log(m) { logs.push(String(m)); } },
    Charts: { ChartType: { BAR: 'BAR', COLUMN: 'COLUMN', LINE: 'LINE', SCATTER: 'SCATTER', AREA: 'AREA', PIE: 'PIE' } },
    HtmlService: { createHtmlOutput() { throw new Error('no html in the harness'); } },
    ScriptApp: { getProjectTriggers() { return []; } }
  };
  ctx.pdIbkrLatestCapture_ = () => clone(opts.capture || FIX.ibkr_capture);
  vm.createContext(ctx);
  if (opts.fdc !== null) compiled(opts.fdc || FDC_SRC, '31_Final_Decision_Column.gs').runInContext(ctx);
  compiled(source, '27_Decision_Pages_v2.gs').runInContext(ctx);
  return { ctx, book, logs, mails, props };
}
function build(source, which, opts) {
  const env = makeEnv(source, opts);
  env.ret = plain(env.ctx[which === 'pd' ? 'buildPortfolioDecisionV2' : (which === 't10' ? 'buildTop10V2' : 'buildDecisionPagesV2')]());
  env.sheet = n => env.book.getSheetByName(n);
  env.page = n => page(env.sheet(n));
  env.text = once(n => { const sh = env.sheet(n), out = {}; for (const [k, x] of sh._cells) if (x.f || (x.v !== undefined && x.v !== null && x.v !== '')) { const [r, c] = k.split(':').map(Number), t = shown(sh, r, c); if (t !== '') out[k] = { t }; } return out; });   // the words alone
  return env;
}
const setCell = (book, name, r, c, v) => { const s = book.getSheetByName(name); const x = s._cells.get(r + ':' + c) || {}; x.v = v; delete x.f; s._cells.set(r + ':' + c, x); };
const neutral = s => String(s).split('1.4.18').join('1.4.17');
const neutralPage = p => { const o = {}; for (const k of Object.keys(p)) o[k] = Object.assign({}, p[k], { t: typeof p[k].t === 'string' ? neutral(p[k].t) : p[k].t }); return o; };
const lineOf = (p, re) => Object.keys(p).filter(k => typeof p[k].t === 'string' && re.test(p[k].t));

let OLD = null;
try { let s = NEW; for (const [cur, prev] of EDITS) { eq(s.split(cur).length - 1, 1, 'one approved hunk'); s = s.replace(cur, () => prev); } OLD = s; } catch (e) { OLD = null; }

/* ============================================================ v1.4.18 battery */
function checkOracle() {
  ok(OLD !== null, 'the hunks reverse'); eq(sha256(OLD), V14170_SHA256, 'v1.4.17 SHA-256'); eq(HISTORY.V14170_SHA256, V14170_SHA256, 'history pin');
  eq(sha256(HISTORY.v14170Source(NEW)), V14170_SHA256, 'history chain'); eq(sha256(HISTORY.v14160Source(NEW)), HISTORY.V14160_SHA256, 'the older harnesses chain through it');
  eq(EDITS.length, 94, 'hunks'); eq(HISTORY.EDITS_V14180.length, 94, 'history reads the same hunks');
  ok(/ \* Version: 1\.4\.18 \(2026-12-28\)/.test(NEW) && /var DP2_VERSION = '1\.4\.18';/.test(NEW), 'version lockstep');
  ok(NEW.indexOf(' *   1.4.18: [FEED-GUARD]') > 0 && NEW.indexOf(' *   1.4.17: [INCEPTION-TWR]') > NEW.indexOf(' *   1.4.18: [FEED-GUARD]'), 'the new WHY block is first');
  new vm.Script(NEW, { filename: '27_Decision_Pages_v2.gs' }); new vm.Script(OLD, { filename: 'old.gs' });
  const fns = s => (s.match(/^function\s+([A-Za-z_$][\w$]*)/mg) || []).map(x => x.slice(9)).sort(), a = fns(OLD), b = fns(NEW);
  deq(b.filter(x => a.indexOf(x) < 0), ['dp2Amount_', 'dp2BookId_', 'dp2BrokerKey_', 'dp2BrokerRows_', 'dp2BrokerShare_', 'dp2BuyClash_', 'dp2CaptureWhy_', 'dp2FinBroker_', 'dp2FinInk_', 'dp2FinLit_', 'dp2FinLive_', 'dp2FinLoose_', 'dp2FinN_', 'dp2FinOffRule_', 'dp2FinPlan_', 'dp2FinQuiet_', 'dp2FinRow_', 'dp2FinStill_', 'dp2FinT_', 'dp2FinalVerdict_', 'dp2LedgerClash_', 'dp2LedgerOf_', 'dp2LedgerOpen_', 'dp2NoStopNow_', 'dp2OrderCount_', 'dp2OrderDoubt_', 'dp2OrderName_', 'dp2OrderTerms_', 'dp2PlanGuard_', 'dp2PlanSaw_', 'dp2PlanShares_', 'dp2PosBracket_', 'dp2Put_', 'dp2Said_', 'dp2SaleWord_', 'dp2SaleWords_', 'dp2SameSales_', 'dp2SecKey_', 'dp2Shares_', 'dp2StepClash_'], 'added');
  deq(a.filter(x => b.indexOf(x) < 0), ['dp2FinalAgeH_', 'dp2FinalState_'], 'removed');
  // the names of files 27 and 31 do not meet
  deq(b.filter(x => fns(FDC_SRC).indexOf(x) >= 0), [], 'one project, no name twice');
  const had = new Map(); OLD.split('\n').forEach(l => had.set(l, (had.get(l) || 0) + 1));
  const added = []; NEW.split('\n').forEach(l => { const k = had.get(l) || 0; if (k) had.set(l, k - 1); else added.push(l); });
  eq(added.length, 689, 'lines new or changed');
  let nonAscii = 0;
  for (const l of added) {
    if (!/^[\x09\x20-\x7e]*$/.test(l)) nonAscii++;
    ok(!/=>|\blet\s|\bconst\s|`/.test(l.replace(/^ \*.*/, '')), 'ES5 only: ' + l.slice(0, 80));
  }
  eq(nonAscii, 5, 'five changed lines carry the dash that they had');
  ok(!/DP2_FINAL_MAX_H'/.test(NEW), 'the old limit is read by nothing');
}

/* C1 */
function checkOff(src) {
  for (const which of ['pd', 't10', 'both']) for (const fdc of [undefined, null]) {
    const o = { final: tableA(), fdc, props: { DP2_FINAL: 'off' } }, a = build(OLD, which, Object.assign({}, o, { props: { DP2_FINAL: 'off' } })), b = build(src, which, o);
    for (const n of [PDV, T10]) {
      if (!a.sheet(n)) { ok(!b.sheet(n)); continue; }
      const sa = a.sheet(n)._state(), sb = b.sheet(n)._state();
      deq(sb.cells.map(neutral), sa.cells.map(neutral), which + ' ' + n + ': the cells'); sa.cells = sb.cells = 0; deq(sb, sa, which + ' ' + n + ': the layout');
      eq(b.sheet(n)._rules().length, 0, 'no rule on the page');
    }
    ok(!b.sheet(CHECK), 'file 31 is not called'); deq(b.mails.map(x => neutral(JSON.stringify(x))), a.mails.map(x => neutral(JSON.stringify(x))), 'e-mails');
  }
}

/* C2: OLD's words, evaluated against NEW's */
const QUIET = /^\d\. The Today Action Plan of .* asks for no action/;
function checkStanding(src) {
  for (const [name, t] of [['A', tableA()], ['B', tableB()], ['numbers', tableA().map((r, i) => i ? r.map((v, j) => (j === 6 && v !== '' ? '73,131' : v)) : r)]]) {
    // a sale of a share that a sale limit at the broker sells too is verified first (C26): here the capture is without it
    const capture = clone(FIX.ibkr_capture); if (name !== 'B') capture.json.orders.orders = capture.json.orders.orders.filter(o => o.order_type !== 'LMT');
    // and the stops of the two holdings stand where the plan has them: a hold beside another stop is verified first (C27)
    capture.json.orders.orders.forEach(o => { if (o.order_type !== 'STP') return; const px = t[/ZQA/.test(o.primary_description) ? 2 : 1][5]; o.primary_description = o.primary_description.replace(/STP [\d.]+/, 'STP ' + px.toFixed(2)); o.secondary_description = o.secondary_description.replace(/STP [\d.]+/, 'STP ' + px.toFixed(2)); });
    const a = build(OLD, 'both', { final: t, capture }), b = build(src, 'both', { final: t, capture });
    for (const n of [PDV, T10]) {
      deq(neutralPage(b.page(n)), neutralPage(page(a.sheet(n), true)), name + ' ' + n);
      const sa = a.sheet(n)._state(), sb = b.sheet(n)._state(); sa.cells = sb.cells = 0;
      deq(sb, sa, name + ' ' + n + ': the layout');
    }
    eq(b.book.getSheetByName(CHECK)._cells.get('2:1').f !== undefined, true, 'the check tab says CURRENT by a formula');
  }
}

/* C3: every way in which the decisions end, without a build */
const ENDS = {
  'the end of the six hours': b => { b.clock.ms = Date.parse('2026-11-02T12:00:00Z'); },
  'a day later': b => { b.clock.ms = NOW + 24 * HOUR; },
  'a quantity rewritten under the same time': b => setCell(b, TAB, 2, 4, 1),
  'a stop rewritten': b => setCell(b, TAB, 3, 6, 5.5),
  'one letter of an instruction': b => setCell(b, TAB, 6, 3, 'No order today'),
  'a decision turned round': b => setCell(b, TAB, 5, 2, 'HOLD'),
  'a new row below': b => row('ZQN.US', 'SELL', 'Sell all 9 sh.', 9).forEach((v, i) => setCell(b, TAB, 8, i + 1, v)),
  'the last row gone': b => row('', '', '').forEach((v, i) => setCell(b, TAB, 7, i + 1, '')),
  'a new time, the rest the same': b => { for (let r = 2; r <= 7; r++) setCell(b, TAB, r, 12, '2026-11-02 09:20'); },
  'the table removed': b => b.deleteSheet(b.getSheetByName(TAB)),
  'the check tab removed': b => b.deleteSheet(b.getSheetByName(CHECK)),
  'the check tab edited': b => setCell(b, CHECK, 5, 2, 'BUY'),
  'another run of file 31 on another table': b => { const s = b.getSheetByName(CHECK); s._cells.get('2:1').f = undefined; setCell(b, CHECK, 2, 1, 'WITHHELD'); }
};
const noStops = t => t.map((r, i) => i ? r.map((v, j) => (j === 5 ? '' : v)) : r);   // then the stop cell shows this page's own stop, in the decision's colour
function checkEnds(src) {
  endsOf(src, [tableA(), tableB()], Object.keys(ENDS));
  endsOf(src, [noStops(tableA()), noStops(tableB())], ['the end of the six hours', 'a quantity rewritten under the same time']);
  // with a live history of the second holding: this page's own rule reads a stop hit, and one of the two builds has sent an e-mail
  endsOf(src, [tableA(), tableB()], ['a day later', 'a decision turned round', 'the check tab removed'], dropped());
}
function endsOf(src, tables, names, fetch) {
  const [A, B] = tables.map(t => build(src, 'both', { final: t, fetch }));
  // that a build sent an e-mail is a fact of that build and stays on the page, in two places
  const sent = v => { for (const k of Object.keys(v)) if (/^Exit engine: |^ON \u2192 /.test(String(v[k].t))) v[k].t = v[k].t.replace(/(1 e-mail sent this run \(1 signal\)|nothing new to send)/, '<sent>').replace(/ \u00b7 e-mail sent \(1\)$/, ''); return v; };
  for (const name of names) {
    const views = [A, B].map(env => {
      const sheets = env.book._sheets, saved = [TAB, CHECK].map(n => [n, sheets.get(n), new Map(Array.from(sheets.get(n)._cells, ([k, x]) => [k, Object.assign({}, x)]))]), ms = env.book.clock.ms;
      env.book.calls.length = 0; ENDS[name](env.book);
      const v = [PDV, T10].map(n => sent(env.page(n)));
      eq(env.book.calls.length, 0, 'no script ran');
      env.book.clock.ms = ms; for (const [n, s, cells] of saved) { sheets.set(n, s); s._cells.clear(); for (const [k, x] of cells) s._cells.set(k, x); }
      return v;
    });
    [PDV, T10].forEach((n, i) => {
      for (const v of [views[0][i], views[1][i]]) {
        const left = words(v).filter(t => PLAN.test(t)); deq(left, [], name + ', ' + n + ': words of the plan');
        ok(words(v).filter(t => t.indexOf(OFF) >= 0).length >= 3, name + ', ' + n + ': the page says so');
      }
      deq(views[0][i], views[1][i], name + ', ' + n + ': two builds of opposite decisions show one page');
    });
  }
  // back as it was, the page stands again without a build
  ok(words(A.page(T10)).some(t => /^BUY 2 TODAY$/.test(t)), 'the same table: the same page');
}
/* what is not a page: the chart data, the exit state, the layout of the pages - the same after opposite decisions */
function checkElsewhere(src) {
  const A = build(src, 'both', { final: tableA() }), B = build(src, 'both', { final: tableB() });
  for (const n of A.book._sheets.keys()) {
    if (n === TAB || n === CHECK || n === 'Today_Action_Plan') continue;   // the plan's own pages
    const a = A.sheet(n)._state(), b = B.sheet(n)._state();
    if (n === PDV || n === T10) { a.cells = b.cells = 0; }
    deq(a, b, n);
  }
}

/* C4 */
function checkReported(src) {
  const t = tableA(); t[3][6] = 10500; t[6][6] = 10400;
  const env = build(src, 'both', { final: t }), alloc = () => words(env.page(T10)).filter(x => /10,?[45]00|73,?131/.test(x));
  ok(alloc().length >= 2, 'the cost is shown'); ok(words(env.page(PDV)).some(x => /^1\. SELL /.test(x)), 'the sale is asked');
  setCell(env.book, TAB, 4, 7, 10900);
  deq(alloc(), [], 'cost 10,500 -> 10,900 under the same time and words'); ok(!words(env.page(PDV)).some(x => /^1\. SELL /.test(x)), 'the sale too: one table');
  setCell(env.book, TAB, 4, 7, 10500); ok(alloc().length >= 2, 'as it was');
  // a table that asks for nothing, then a SELL comes in
  const q = table([row(H1, 'HOLD', 'Hold; stop 14.00.', 174, '', 14), row(H2, 'HOLD', 'Hold; stop 15.00.', 50, '', 15), row(S1, 'WATCH', 'No order today.')]);
  const calm = build(src, 'both', { final: q }), said = () => words(calm.page(PDV)).concat(words(calm.page(T10))).filter(x => QUIET.test(x) || /^NO NEW BUY TODAY$|0 BUY \u00b7 0 SELL|today's orders: no buy|^HOLD \(2\)/.test(x));
  ok(said().length >= 4, 'nothing is asked, and said so: ' + JSON.stringify(said()));
  row('ZQS.US', 'SELL', 'Sell all 5 sh.', 5).forEach((v, i) => setCell(calm.book, TAB, 5, i + 1, v));
  deq(said(), [], 'a SELL that came in later');
  const p = calm.page(PDV), open = lineOf(p, /^SELL NOW signals open$/)[0].split(':')[0]; eq(p[open + ':14'].t, OFF, 'the count of open sales is gone too');
}

/* C5 */
const guarded = t => /^=IF\(OR\(IFERROR\(OR\(_Decision_Check!\$A\$2<>"CURRENT",_Decision_Check!\$A\$3<>"[0-9a-f]{14}"\),TRUE\),IFERROR\(OR\(SUMPRODUCT\(--EXACT\(LEFT\(INDIRECT\("Today_Action_Plan!\$A:\$A"\),6\),"Built "\)\)<>1,SUMPRODUCT\(--EXACT\(LEFT\(INDIRECT\("Today_Action_Plan!\$A:\$A"\),12\),"B\. HOLDINGS "\)\)<>1,NOT\(EXACT\(INDIRECT\("Today_Action_Plan!\$A\$2"\),"Built 2026-11-02 09:00 Riyadh[^"]*"\)\),NOT\(EXACT\(INDIRECT\("Today_Action_Plan!\$A\$\d+"\),"B\. HOLDINGS [^"]*"\)\),SUMPRODUCT\(--EXACT\(INDIRECT\("Today_Action_Plan!\$A:\$A"\),"Symbol"\),--EXACT\(INDIRECT\("Today_Action_Plan!\$B:\$B"\),"Decision"\),--EXACT\(INDIRECT\("Today_Action_Plan!\$C:\$C"\),"Do today"\)\)<>1,SUMPRODUCT\(--EXACT\(INDIRECT\("Today_Action_Plan!\$A\$(\d+):\$C\$\1"\),""\)\)<>3,3\*ROWS\(INDIRECT\("Today_Action_Plan!\$A:\$A"\)\)-SUMPRODUCT\(--EXACT\(INDIRECT\("Today_Action_Plan!\$A:\$C"\),""\)\)<>\d+,SUMPRODUCT\(--EXACT\(TO_TEXT\(INDIRECT\("Today_Action_Plan!\$A\$9:\$C\$\d+"\)\),_Decision_Check!\$A\$4:\$C\$\d+\)\)<>\d+\),TRUE\)\),"/.test(t);
function checkWrites(src) {
  for (const t of [tableA(), tableB()]) {
    const env = build(src, 'both', { final: t });
    let n = 0; const from = {};
    env.book.calls.forEach((m, i) => {
      const at = /^(Portfolio_Decision_v2|Top_10_Investments_v2)\|(\w+)\|?(.*)$/s.exec(m); if (!at) return;
      if (at[2] === 'clear') from[at[1]] = { cleared: i };
      if (at[2] === 'setConditionalFormatRules' && from[at[1]] && from[at[1]].grey === undefined && at[3].indexOf('=ISNUMBER(SEARCH("DECISION UNAVAILABLE",A1))') === 0) from[at[1]].grey = i;
      if (!/^set(Value|Values|Formula)$/.test(at[2])) return;
      ok(from[at[1]] && from[at[1]].grey > from[at[1]].cleared, 'the grey rule stands before the first words of ' + at[1]);
      let v = at[3].slice(at[3].indexOf('|') + 1); if (at[2] !== 'setFormula') v = JSON.parse(v);
      for (const x of [].concat(v).flat()) if (typeof x === 'string' && PLAN.test(x)) { n++; ok(guarded(x), at[1] + ': a word of the plan without a guard: ' + x.slice(0, 160)); }
    });
    ok(n >= 18, 'guarded texts: ' + n);
    // the numbers of a buy: no plain cell of the pages holds one
    for (const p of [PDV, T10]) for (const [k, x] of env.sheet(p)._cells) ok(x.f || !/^(7313|73131|6313|63131)$/.test(String(x.v)), p + ' ' + k + ': a plain number of the plan');
  }
}
class Cut extends Error {}
function checkCut(src) {   // a build that stops at any write, and a table that changes afterwards
  const full = build(src, 'both', { final: tableA() }), total = full.book.calls.length, inked = [];
  for (const p of [PDV, T10]) for (const rule of full.sheet(p)._rules().slice(1)) for (const g of rule.spec.ranges) for (let r = 0; r < g.getNumRows(); r++) for (let c = 0; c < g.getNumColumns(); c++) inked.push([p, g.getRow() + r, g.getColumn() + c]);
  ok(inked.length >= 8, 'cells whose colour alone speaks: ' + inked.length);
  const cells = ['pd', 't10'].map(w => [w, w === 'pd' ? PDV : T10]);
  let seenWords = 0;
  for (const [w, p] of cells) {
    const all = build(src, w, { final: tableA() }).book.calls.length;
    for (let cut = 60; cut < all; cut += 61) {
      const calls = []; const push = Array.prototype.push;
      calls.push = function (x) { if (this.length >= cut) throw new Cut('cut'); return push.call(this, x); };
      let env = null; const opts = { final: tableA(), calls };
      env = makeEnv(src, opts);
      try { env.ctx[w === 'pd' ? 'buildPortfolioDecisionV2' : 'buildTop10V2'](); } catch (e) { if (!(e instanceof Cut) && !/cut/.test(String(e))) throw e; }
      const sh = env.book.getSheetByName(p); if (!sh) continue;
      if (words(page(sh)).some(t => PLAN.test(t))) seenWords++;
      setCell(env.book, TAB, 2, 4, 1);
      deq(words(page(sh)).filter(t => PLAN.test(t)), [], w + ' cut at ' + cut);
      for (const [q, r, c] of inked) if (q === p && shown(sh, r, c) !== '') ok(['#1a7f37', '#b42318'].indexOf(seen(sh, r, c).fg) < 0, w + ' cut at ' + cut + ': colour of ' + r + ':' + c);
    }
  }
  ok(seenWords >= 5, 'the cuts do fall into pages that show decisions: ' + seenWords + ' of ' + total);
}

/* C6 */
const REASONS = {
  'no table': [null, /tab missing or empty|no decisions table/], 'an empty table': [table([]), /tab missing or empty|no decision rows/],
  'six hours old': [tableA('2026-11-02 03:20'), /6\.1 h old \(limit 6 h\)/], 'of yesterday': [tableA('2026-11-01 23:50'), /are of 2026-11-01, not of today/],
  'ahead of the clock': [tableA('2026-11-02 09:30'), /is ahead of the clock/],
  'two times': [tableA().map((r, i) => i === 4 ? r.map((v, j) => j === 11 ? '2026-11-02 09:01' : v) : r), /more than one decision time/],
  'a stock twice': [tableA().concat([row(H1, 'HOLD', 'Hold.')]), /stands twice/], 'an unknown word': [tableA().concat([row('ZQX.US', 'MAYBE', 'Think.')]), /none of the plan's five words/],
  'a row without a symbol': [tableA().concat([row('', 'SELL', 'Sell all.')]), /no usable symbol/],
  'an order that says it is none': [tableA().concat([row('ZQY.US', 'BUY', 'No order today: withdrawn.')]), /own words say that it is no real order/]
};
const none = (env, name) => {
    for (const p of [PDV, T10]) {
      deq(words(env.page(p)).filter(t => PLAN.test(t) && !/^ONE DECISION PER STOCK: .*\(Final_Decisions: /.test(t)), [], name + ', ' + p); eq(env.sheet(p)._rules().length, 1, name + ': the grey rule alone');
      for (const [k, x] of env.sheet(p)._cells) ok(!x.f || /SPARKLINE/.test(x.f), name + ': no guarded cell: ' + k);
    }
    eq(env.mails.length, 0, name + ': no e-mail');
};
function checkInvalid(src) {
  for (const name of Object.keys(REASONS)) {
    const [t, re] = REASONS[name], env = build(src, 'both', { final: t, fetch: dropped() }); none(env, name);
    const act = words(env.page(PDV)).filter(x => /^1\. Final decisions not available/.test(x)); eq(act.length, 1, name + ': ACTIONS TODAY says it first'); ok(re.test(act[0]), name + ': ' + act[0]);
    ok(words(env.page(T10)).some(x => /^ONE DECISION/.test(x) && re.test(x)), name + ': and the Top 10 page');
    ok(words(env.page(PDV)).filter(x => /^FINAL: n\/a \(/.test(x) && re.test(x)).length === 2, name + ': both holdings');
  }
  const old31 = FDC_SRC.replace('function fdcGuards_(', 'function fdcGuardsX_(');
  for (const [name, fdc] of [['no file 31', null], ['a file 31 without the guards', old31]]) {
    const env = build(src, 'both', { final: tableA(), fdc, fetch: dropped() }); none(env, name);
    ok(words(env.page(PDV)).some(x => /^1\. Final decisions not available \(Final_Decisions is checked by 31_Final_Decision_Column 1\.7\.0 or later: paste that file first\)/.test(x)), name);
  }
  // a tab of the check tab's name that is somebody else's: left as it is, and nothing is shown
  const other = build(src, 'both', { final: tableA(), fetch: dropped(), edit: b => b.load(CHECK, [['my own notes'], ['keep']]) }); none(other, 'a foreign check tab');
  eq(val(other.sheet(CHECK), 1, 1), 'my own notes'); eq(val(other.sheet(CHECK), 2, 1), 'keep');
}

/* C7 */
function checkNumbers(src) {
  const t = tableA(); t[3][3] = '5,002'; t[3][6] = '27,511'; t[3][5] = '5.2';
  const env = build(src, 't10', { final: t }), p = env.page(T10), at = lineOf(p, /^FINAL: BUY/)[0].split(':')[0];
  eq(p[at + ':8'].t, 5002, 'Buy qty'); eq(p[at + ':7'].t, 27511, 'Alloc SAR');
  for (const [c, h] of [[3, 'Qty'], [5, 'Stop'], [6, 'Cost SAR']]) {
    const u = tableA(); u[3][c] = '5,2'; const bad = build(src, 'both', { final: u, fetch: dropped() }); none(bad, h + ' 5,2');
    ok(words(bad.page(T10)).some(x => x.indexOf('the ' + h + ' of a decision is no number (row 4)') > 0), h + ': 5,2 is neither 5 nor 52, and the page says so');
  }
  // a BUY whose quantity is left empty: the plan's words, no size, and never the engine's size as today's
  const e = tableA(); e[3][3] = ''; e[3][6] = ''; const empty = build(src, 't10', { final: e }).page(T10);
  ok(/^the Today Action Plan's order \(its size is on that page\): /.test(empty[at + ':15'].t) && !/engine sizing/.test(empty[at + ':15'].t), empty[at + ':15'].t); eq(empty[at + ':8'].t, DASH);
}

/* C8 */
const saleB = () => table([row(H1, 'HOLD', 'Hold; stop 14.00.', 174, '', 14), row(H2, 'SELL', 'Sell all 50 sh at the market.', 50, '', 18)]);
const stateOf = env => { const s = env.sheet('_DP2_Exit_State'), hdr = {}; for (let c = 1; c <= 24; c++) hdr[val(s, 1, c)] = c; const r = rowsWhere(s, 1, v => v === H2)[0]; return { at: val(s, r, hdr['Last alert at (ms)']), signal: val(s, r, hdr['Last alert signal']) }; };
function checkMail(src) {
  const sent = build(src, 'pd', { final: saleB(), fetch: dropped() });
  eq(sent.mails.length, 1, 'the table stands: one e-mail'); ok(/FINAL DECISION SELL \(Today Action Plan\): Sell all 50 sh at the market\./.test(JSON.stringify(sent.mails[0])), 'in the words of the plan'); eq(stateOf(sent).at, NOW, 'the cooldown runs');
  ok(words(sent.page(PDV)).some(x => x === H2), 'SELL NOW signals open names it');
  // between the reading of the build and the e-mail
  const cases = {
    'the sale became a hold': b => { setCell(b, TAB, 3, 2, 'HOLD'); setCell(b, TAB, 3, 3, 'Hold; stop 18.00.'); }, 'its quantity changed': b => setCell(b, TAB, 3, 4, 25), 'another row changed': b => setCell(b, TAB, 2, 6, 14.5),
    'the validity ended': b => { b.clock.ms = Date.parse('2026-11-02T12:00:01Z'); }, 'the table went': b => b.deleteSheet(b.getSheetByName(TAB))
  };
  for (const name of Object.keys(cases)) {
    const env = build(src, 'pd', { final: saleB(), fetch: dropped(), onLock: cases[name] });
    eq(env.mails.length, 0, name + ': no e-mail'); eq(stateOf(env).at, '', name + ': no cooldown used'); eq(stateOf(env).signal, '', name);
    ok(words(env.page(PDV)).some(x => /held back: the decisions changed or ended since this build/.test(x)), name + ': the page says why');
    // the next build, with a table that asks for the sale: the e-mail goes out
    const later = saleB().map((r, i) => i ? r.map((v, j) => j === 11 ? '2026-11-02 09:30' : v) : r); env.book.clock.ms = NOW + 10 * MIN; env.book.load(TAB, recorded(later, FIX.ibkr_capture)); planPage(env.book, { final: later });
    const next = makeEnv(src, { book: env.book, fetch: dropped() }); next.ctx.buildPortfolioDecisionV2(); eq(next.mails.length, 1, name + ': the next build sends it');
  }
  // off: the 1.4.17 e-mail, whatever the table does
  eq(build(src, 'pd', { final: saleB(), fetch: dropped(), props: { DP2_FINAL: 'off' }, onLock: b => setCell(b, TAB, 2, 6, 1) }).mails.length, 1, 'off: this page\'s own sale');
}

/* C9 */
function checkQuiet(src) {
  const q = (rows) => words(build(src, 'pd', { final: table(rows) }).page(PDV)).filter(x => QUIET.test(x));
  const h1 = row(H1, 'HOLD', 'Hold; stop 14.00.', 174, '', 14), h2 = row(H2, 'HOLD', 'Hold; stop 15.00.', 50, '', 15), other = row(S1, 'WATCH', 'No order today.');
  const said = q([h1, h2, other]); eq(said.length, 1); ok(/asks for no action on the holdings it lists\.$/.test(said[0]), said[0]);
  ok(/asks for no action on the holdings it lists\. It has no decision for ZQA\.US\.$/.test(q([h1, other])[0]), 'a holding without a row');
  ok(/asks for no action on any holding\. It has no decision for [^,]+, ZQA\.US\.$/.test(q([other])[0]), 'none of them has one: ' + q([other])[0]);
  eq(q([h1, row(H2, 'SELL', 'Sell all 50 sh.', 50), other]).length, 0, 'an order: no such line'); eq(q([h1, row(H2, 'HOLD', 'Hold; raise the stop to 19.00.', 50, '', 19)]).length, 0, 'a step on a hold: no such line');
  // the state of a holding without a row, once the table has changed
  const env = build(src, 'pd', { final: table([h1, other]) }); setCell(env.book, TAB, 3, 3, 'x');
  eq(words(env.page(PDV)).filter(x => /not on Final_Decisions/.test(x)).length, 0, '"not on Final_Decisions" is a statement about the table too');
}

/* C10 */
function checkPure(src) {
  const c = makeEnv(src, {}).ctx;
  ok(c.dp2FinalCoreOk_(), 'the self-test core');
  const fin = { on: true, ok: true, at: AT, guard: 'IFERROR(OR(x),TRUE)', rule: 'IFERROR(OR(y),TRUE)' };
  eq(c.dp2FinT_(fin, 'say "hi"'), '=IF(IFERROR(OR(x),TRUE),"DECISION UNAVAILABLE ' + DASH + ' CHECK ACTION PLAN (the decisions of ' + AT + ' are no longer current)","say ""hi""")');
  eq(c.dp2FinT_(fin, '=1+1', ''), '=IF(IFERROR(OR(x),TRUE),"","=1+1")', 'a text that begins with = stays a text'); eq(c.dp2FinN_(fin, 0, '-'), '=IF(IFERROR(OR(x),TRUE),"-",0)');
  for (const off of [null, { on: false }, { on: true, ok: false, guard: '' }, { on: true, ok: true, guard: '' }]) { eq(c.dp2FinT_(off, 'a', 'b'), 'a'); eq(c.dp2FinN_(off, 7, '-'), 7); eq(c.dp2FinStill_(off), false); }
  for (const v of [null, '', NaN, Infinity, '7']) eq(String(c.dp2FinN_(fin, v)), String(v), 'only a number becomes a guarded number');
  // the off words are those of files 28 and 31
  eq(c.DP2_FIN_OFF, 'DECISION UNAVAILABLE \u2014 CHECK ACTION PLAN'); eq(c.FDC.UNAVAILABLE, c.DP2_FIN_OFF);
  const T = env => env.ctx.dp2SelfTest && true; ok(T({ ctx: c }));
}

/* C12 */
function checkHeadings(src) {
  const second = (t, name, values) => t.map((r, i) => r.concat([i ? values(r, i) : name]));
  const cases = {
    'a second Decision that sells': second(quietB(), 'Decision', r => (r[0] === H2 ? 'SELL' : r[1])), 'a second Decision that buys': second(tableB(), 'Decision', r => (r[0] === S1 ? 'BUY' : r[1])),
    'a second Symbol that moves the sale': second(saleB(), 'Symbol', r => (r[0] === H2 ? H1 : H2)), 'a second Do today': second(saleB(), 'Do today', () => 'Sell nothing.'),
    'a second Qty': second(tableA(), ' Qty ', () => 1), 'a second Stop': second(tableA(), 'Stop', () => 1), 'a second Cost SAR': second(tableA(), 'Cost SAR', () => 1), 'a second Limit': second(tableA(), 'Limit', () => '1')
  };
  for (const name of Object.keys(cases)) {
    const env = build(src, 'both', { final: cases[name], fetch: dropped() }); none(env, name);
    ok(words(env.page(T10)).some(x => /the heading (Decision|Symbol|Do today|Qty|Stop|Cost SAR|Limit) stands twice in Final_Decisions/.test(x)), name + ': the page says why');
    eq(stateOf(env).at, '', name + ': no cooldown used');
  }
  // a second heading that is not read here, and other columns after it, change nothing
  const other = build(src, 'pd', { final: second(saleB(), 'Why', () => 'x'), fetch: dropped() }); eq(other.mails.length, 1, 'a second Why is nobody\'s business');
}
const quietB = () => table([row(H1, 'HOLD', 'Hold; stop 14.00.', 174, '', 14), row(H2, 'HOLD', 'Hold; stop 15.00.', 50, '', 15), row(S1, 'WATCH', 'No order today.')]);

/* C13 */
function checkInstruction(src) {
  for (const [name, text] of [['an empty instruction', ''], ['three spaces', '   ']]) for (const [t, r] of [[saleB(), 2], [tableA(), 3]]) {
    t[r][2] = text; const env = build(src, 'both', { final: t, fetch: dropped() }); none(env, t[r][1] + ' with ' + name); eq(stateOf(env).at, '', 'no cooldown');
    ok(words(env.page(PDV)).some(x => x.indexOf('a ' + t[r][1] + ' without its instruction (row ' + (r + 1) + ')') > 0), 'the reason');
  }
  // whatever reaches the writer of the e-mail: with the final decisions on it has the plan's words or none
  const c = makeEnv(src, {}).ctx, it = { symbol: H2, qty: 50, entry: 20, fx: 3.75, finalOn: true, sig: { code: 'STOP_HIT', text: 'SELL NOW', alert: true }, x: { last: 15, stop: 19.45, atr: 0.3, hi: 20, trailMult: 2, entry: 20, lastDate: '2026-10-30' } };
  const own = c.dp2ExitLine_(it, 3.75).action, plans = c.dp2ExitLine_(Object.assign({}, it, { finalTodo: 'Sell half.' }), 3.75).action, off = c.dp2ExitLine_(Object.assign({}, it, { finalOn: false }), 3.75).action;
  ok(/^NO INSTRUCTION in this message\./.test(own) && !/market|limit/i.test(own), own); ok(/Sell half\./.test(plans) && !/market/.test(plans), plans); ok(/Sell now \(market/.test(off), 'off: this page\'s own');
}

/* C14 */
const bare = s => s.replace(/\.US$/, '');
function checkSpelling(src) {
  const respell = (t, f) => t.map((r, i) => (i ? [f(r[0])].concat(r.slice(1)) : r));
  // the sale of a holding that the table writes without .US
  const env = build(src, 'both', { final: respell(saleB(), s => (s === H2 ? bare(s) : s)), fetch: dropped() }), p = env.page(PDV);
  eq(env.mails.length, 1, 'the sale is mailed'); ok(words(p).some(x => /^1\. SELL ZQA\.US \(Today Action Plan\): Sell all 50 sh/.test(x)), 'and stands first in ACTIONS TODAY'); ok(!words(p).some(x => QUIET.test(x) || /no decision for/.test(x)), 'no all-clear');
  ok(words(env.page(T10)).some(x => /^SELL {2}ZQA \u2014 Sell all 50 sh/.test(x)), 'the list keeps the spelling of the table');
  // the pages of both spellings are the same, but for the spelling itself
  for (const f of [bare, s => s.toLowerCase(), s => ' ' + s + ' ']) {
    const a = build(src, 'both', { final: tableA() }), b = build(src, 'both', { final: respell(tableA(), f) });
    const strip = v => { const o = {}; for (const k of Object.keys(v)) o[k] = typeof v[k].t === 'string' ? Object.assign({}, v[k], { t: /^(TODAY|SELL|BUY|HOLD|WATCH|DO NOT)/.test(v[k].t) || /^3\d:2$/.test(k) ? v[k].t.replace(/ \(listed here as [^)]*\)/, '').replace(/\.US\b/g, '') : v[k].t }) : v[k]; return o; };
    for (const n of [PDV, T10]) deq(strip(b.page(n)), strip(a.page(n)), n + ' under another spelling');
  }
  // a class share is another company's paper: its sale is no sale of the holding, and it is not swallowed either
  for (const other of ['ZQA-B.US', 'ZQA.B', 'ZQAB.US', 'ZQA.L']) {
    const c = build(src, 'pd', { final: respell(saleB(), s => (s === H2 ? other : s)), fetch: dropped() }), q = words(c.page(PDV));
    eq(c.mails.length, 0, other + ': no e-mail for ZQA.US'); ok(q.some(x => x.indexOf('SELL ' + other + ' (Today Action Plan): ' + 'VERIFY AT IBKR FIRST (the plan counted on 50 shares, and 0 are held') > 0 && x.indexOf('Sell all 50 sh') < 0 && / No holding of this page carries this symbol: check the ledger\.$/.test(x)), other + ': the sale is shown, and its step is not');
    ok(!q.some(x => QUIET.test(x)), other + ': no all-clear beside it');
  }
  // fixed income has no row with a decision: a sale of it is a step, a hold of it is none, and it is on the page
  const bond = FIX.ledger.lots[FIX.ledger.lots.length - 1][0], fi = r => words(build(src, 'pd', { final: table([row(H1, 'HOLD', 'Hold; stop 14.00.', 174, '', 14), row(H2, 'HOLD', 'Hold; stop 15.00.', 50, '', 15), r]) }).page(PDV)).filter(x => /^\d\. (SELL|HOLD|The Today)/.test(x));
  const sold = fi(row(bond, 'SELL', 'Sell all 9.', 9)), kept = fi(row(bond, 'HOLD', 'Hold to the coupon.', 9));
  eq(sold.length, 1); ok(/^\d\. SELL .* \(Today Action Plan\): Sell all 9\.$/.test(sold[0]), sold[0]); eq(kept.length, 1); ok(QUIET.test(kept[0]), kept[0]);
  // the ledger's own spelling is one that is matched to nothing: the sale is shown all the same
  const odd = build(src, 'pd', { final: saleB(), fetch: dropped(), edit: b => { const s = b.getSheetByName('_Portfolio_CostBasis'); for (const [k, x] of s._cells) if (x.v === H2) x.v = 'NYSE:ZQA'; } }), oq = words(odd.page(PDV));
  ok(oq.some(x => /^1\. SELL ZQA\.US .*No holding of this page carries this symbol/.test(x)) && !oq.some(x => QUIET.test(x)), 'an unmatched holding: ' + JSON.stringify(oq.filter(x => /^\d\. /.test(x)))); eq(odd.mails.length, 0);
}

/* C15 */
const NOON = Date.parse('2026-11-02T12:00:00Z');   // the end of the six hours of 09:00 Riyadh
const slowRead = (at, by) => b => {   // the clock stands at `at` when the table is asked for, and `by` ms later when it has come
  b.clock.ms = at; const s = b.getSheetByName(TAB), g = s.getRange;
  s.getRange = (...a) => { const r = g(...a), d = r.getDisplayValues; r.getDisplayValues = () => { const v = d(); b.clock.ms += by; return v; }; return r; };
};
// the workbook has not worked its formulas out again yet: what the check tab shows is what it showed a moment ago
const lagging = f => b => { const s = b.getSheetByName(CHECK), g = s.getRange, was = g(2, 1, 2, 1).getDisplayValues(); s.getRange = (r, c, nr, nc) => { const x = g(r, c, nr, nc); if (r === 2) x.getDisplayValues = () => clone(was).slice(0, nr || 1); return x; }; f(b); };
function checkLastLook(src) {
  const cases = {
    'the check tab is gone': b => b.deleteSheet(b.getSheetByName(CHECK)), 'the check tab says WITHHELD': b => setCell(b, CHECK, 2, 1, 'WITHHELD'), 'the check tab holds another copy': b => setCell(b, CHECK, 3, 1, '00000000000000'),
    'CURRENT typed over the check': b => setCell(b, CHECK, 2, 1, 'CURRENT'), 'the check tab is somebody else\'s': b => setCell(b, CHECK, 1, 1, 'my notes'), 'the end comes while the table is read': slowRead(NOON - 500, 700), 'one cell of the copy edited': b => setCell(b, CHECK, 5, 3, 'x'),
    'a quantity changed, and the check not worked out again yet': lagging(b => setCell(b, TAB, 3, 4, 25)), 'the end comes during the read, and the check not worked out again yet': lagging(slowRead(NOON - 500, 700))
  };
  for (const name of Object.keys(cases)) {
    const env = build(src, 'pd', { final: saleB(), fetch: dropped(), onLock: cases[name] });
    eq(env.mails.length, 0, name + ': no e-mail'); eq(stateOf(env).at, '', name + ': no cooldown used'); ok(words(env.page(PDV)).some(x => /held back: the decisions changed or ended since this build/.test(x)), name + ': the page says why');
  }
  eq(build(src, 'pd', { final: saleB(), fetch: dropped(), onLock: slowRead(NOON - 2000, 700) }).mails.length, 1, 'a slow read that ends in time');
  // the look stands right before the sending: nothing else is read or written between them
  const body = src.slice(src.indexOf('function dp2ExitSendMail_('), src.indexOf('\n}\n', src.indexOf('function dp2ExitSendMail_('))), lines = body.trim().split('\n');
  ok(/^ {2}MailApp\.sendEmail\(/.test(lines[lines.length - 1]) && /dp2FinStill_\(fin\)\) throw/.test(lines[lines.length - 2]), 'the last two lines');
}

/* C16 */
function checkStopCell(src) {
  const make = r2 => table([row(H1, 'HOLD', 'Hold; stop 14.00.', 174, '', 14)].concat(r2 ? [r2] : []).concat([row(S1, 'WATCH', 'No order today.')]));
  const tables = { 'a stop of record': make(row(H2, 'HOLD', 'Raise the IBKR stop to 18.00.', 50, '', 18)), 'a sale without a stop': make(row(H2, 'SELL', 'Sell all 50 sh at the market.', 50)), 'a hold without a stop': make(row(H2, 'HOLD', 'Hold; no stop.', 50)), 'no row': make(null) };
  const cellOf = env => { const p = env.page(PDV), r = lineOf(p, /^ZQA\.US$/).filter(k => /:1$/.test(k))[0].split(':')[0]; return p[r + ':12']; };
  let one = null, own = null;
  for (const name of Object.keys(tables)) {
    const env = build(src, 'pd', { final: tables[name], fetch: dropped() }), before = cellOf(env);
    ok(!/raise|place|verify/i.test(before.t) || name === 'a stop of record', name + ', standing: this page\'s own stop asks for nothing: ' + before.t);
    if (name === 'a stop of record') ok(/^18\.00 .* stop of record\nbroker 15\.00 \u2191 raise to 18\.00\nv2 rule 19\.\d\d \(analysis\)$/.test(before.t), 'the plan\'s own stop asks: ' + before.t); else own = before.t;
    env.book.clock.ms = NOON + 1000; const after = cellOf(env);
    ok(/^DECISION UNAVAILABLE \u2014 CHECK ACTION PLAN\n19\.\d\d \([^)]*\) v2 rule, analysis\nbroker 15\.00$/.test(after.t), name + ', ended: ' + after.t);
    if (one) deq(after, one, name + ': the same words and colours for every holding'); one = after;
    ok(!words(env.page(PDV)).some(x => /raise to|\u2191/.test(x)), name + ': no step of any kind is left');
  }
  eq(own, one.t.slice(one.t.indexOf('\n') + 1), 'the own words are the same, with the decisions and without');
  for (const [name, o] of [['no table', {}], ['no file 31', { final: saleB(), fdc: null }], ['an old table', { final: tableA('2026-11-02 03:20') }]]) deq(cellOf(build(src, 'pd', Object.assign({ fetch: dropped() }, o))), one, 'built with ' + name);
}

/* C17 */
function checkBuiltWithout(src) {
  const ended = build(src, 'both', { final: tableA(), fetch: dropped() }); setCell(ended.book, TAB, 2, 4, 1);
  const expl = t => /^ONE DECISION PER STOCK|^\d\. |^FINAL: (n\/a|DECISION UNAVAILABLE)|^DECISION UNAVAILABLE \u2014 CHECK ACTION PLAN \(the decisions of|^Exit engine: |engine sizing /.test(t);
  const bag = p => { const m = {}; for (const k of Object.keys(p)) { const x = p[k]; if (x.t !== '' && !expl(String(x.t))) { const s = JSON.stringify([x.t, x.fg, x.bg, x.fw]); m[s] = (m[s] || 0) + 1; } } return m; };
  for (const [name, o] of [['no table', {}], ['no file 31', { final: tableA(), fdc: null }], ['another day', { final: tableA('2026-11-01 23:50') }], ['a heading twice', { final: tableA().map((r, i) => r.concat([i ? 'BUY' : 'Decision'])) }]]) {
    const env = build(src, 'both', Object.assign({ fetch: dropped() }, o));
    for (const n of [PDV, T10]) {
      const a = bag(ended.page(n)), b = bag(env.page(n)), only = (x, y) => Object.keys(x).filter(k => (y[k] || 0) !== x[k] && !/Final decision|"1"|"2"/.test(k));
      // the flags of a seat keep the engine's own size, named as analysis; everything else reads the same
      deq(only(b, a).filter(k => !/ATR from cached bars|risk (Low|Medium|High)|R\/R/.test(k)), only(a, b).filter(k => !/ATR from cached bars|risk (Low|Medium|High)|R\/R/.test(k)), name + ', ' + n);
    }
    const p = env.page(PDV), open = lineOf(p, /^SELL NOW signals open$/)[0].split(':')[0]; eq(p[open + ':14'].t, OFF, name + ': the open sales are not known'); ok(p[open + ':14'].fg !== '#1a7f37', 'and not green');
    const t = env.page(T10); eq(t['1:11'].t, OFF, name + ': the chip'); ok(!/#1a7f37|#b42318/.test(t['1:11'].fg + t['1:11'].bg)); ok(!words(t).some(x => x === 'EXECUTABLE'), 'no engine tile that says executable');
    ok(words(t).filter(x => /^FINAL: DECISION UNAVAILABLE \u00b7 /.test(x)).length === FIX.top10.qualified.length, name + ': every qualified name');
  }
}

/* C18 */
const twoLots = (a, b) => { const l = clone(FIX.ledger), at = l.lots.findIndex(x => x[0] === H2), base = l.lots[at];
  const lot = (sym, day) => { const x = base.slice(); x[0] = sym; x[4] = day; x[6] = 25; x[7] = 500; x[10] = 1968.75; x[11] = 93.75; x[13] = 93.75; return x; };
  l.lots.splice(at, 1, lot(a, '2026-10-16'), lot(b, '2026-10-19')); return l; };
const stopFor = qty => { const c = clone(FIX.ibkr_capture), o = c.json.orders.orders.find(x => /ZQA/.test(x.primary_description)); o.primary_description = 'SELL ' + qty + ' ZQA STP 15.00'; o.total_shares_qty = o.remaining_shares_qty = qty; return c; };
function checkOnce(src) {
  let one = null;
  for (const [a, b] of [['ZQA.US', 'ZQA.US'], ['ZQA.US', 'ZQA'], ['ZQA', 'ZQA.US'], ['ZQA', 'zqa']]) {
    const env = build(src, 'pd', { final: saleB(), fetch: dropped(), ledger: twoLots(a, b) }), p = env.page(PDV), n = a + ' and ' + b;
    const acts = words(p).filter(x => /^\d\. .*\(Today Action Plan\)/.test(x)); eq(acts.length, 1, n + ': one instruction: ' + JSON.stringify(acts));
    const rows = lineOf(p, /^zqa(\.us)?$/i).filter(k => /:1$/.test(k)).map(k => k.split(':')[0]); eq(rows.length, 2, n + ': both lots stay'); for (const r of rows) ok(/^FINAL: SELL \(Today Action Plan\) \u00b7 v2 rule: /.test(p[r + ':16'].t), n + ': each with its own rule as analysis');
    eq(env.mails.length, 1, n + ': one e-mail'); const text = env.mails[0][0].body; eq(text.split('Sell all 50 sh at the market.').length, 2, n + ': the instruction stands once in it'); eq(text.split('See the single instruction above for this security (ZQA').length, 2, n); ok(!/ZQA.*ZQA/.test(env.mails[0][0].subject), n + ': once in the subject: ' + env.mails[0][0].subject); eq(text.split('SIGNAL: ').length, 3, n + ': the analysis of both lots');
    eq((env.mails[0][0].htmlBody.match(/Sell all 50 sh at the market\./g) || []).length, 1, n + ', html');
    const open = lineOf(p, /^SELL NOW signals open$/)[0].split(':')[0]; eq(p[open + ':14'].t, a.toUpperCase(), n + ': counted once');
  }
  // two seats of one security: one ticket
  const buy = sym => table([row(H1, 'HOLD', 'Hold; stop 14.00.', 174, '', 14), row(H2, 'HOLD', 'Hold; stop 15.00.', 50, '', 15), row(sym, 'BUY', 'Buy 222 sh, limit 33.30.', 222, '33.30', 31.3, 27722)]);
  const seats = (a, b) => { const t = clone(FIX.top10), c = col(t.seat_headers, 'Symbol'); t.seats[1][c] = a; t.seats[2][c] = b; return t; };
  for (const [a, b] of [['ZQD.US', 'ZQD'], ['ZQD', 'ZQD.US'], ['ZQD.US', 'ZQD.US'], ['ZQD-B.US', 'ZQD/B']]) {
    const p = build(src, 't10', { final: buy(a), top10: seats(a, b) }).page(T10), n = a + ' and ' + b;
    eq(Object.keys(p).filter(k => p[k].t === 222).length, 1, n + ': the shares once'); eq(Object.keys(p).filter(k => p[k].t === 27722).length, 1, n + ': the cost once');
    const second = lineOf(p, /^one order for this security: it stands on its last seat, below/); eq(second.length, 1, n + ': the other seat says where'); ok(words(p).some(x => /^BUY 1 TODAY$/.test(x)), n + ': one purchase');
    const at = +Object.keys(p).filter(k => p[k].t === 222)[0].split(':')[0]; ok(+second[0].split(':')[0] < at, n + ': on the last of its seats'); ok(String(p[at + ':2'].t).indexOf(a + ' \u00b7 ') === 0, n + ': under the plan\'s spelling: ' + p[at + ':2'].t); eq(/listed here as/.test(p[at + ':2'].t), a !== b, n + ': the page\'s own beside it');
  }
}

/* C19 */
function checkCover(src) {
  const held = table([row(H1, 'HOLD', 'Hold; stop 14.00.', 174, '', 14), row(H2, 'HOLD', 'Hold; stop 15.00.', 50, '', 15)]);
  const view = (a, b, qty, fdc) => { const p = build(src, 'pd', { final: held, fdc, fetch: dropped(), ledger: twoLots(a, b), capture: stopFor(qty) }).page(PDV);
    return lineOf(p, /^zqa(\.us)?$/i).filter(k => /:1$/.test(k)).map(k => k.split(':')[0]).map(r => [p[r + ':12'].t, p[r + ':15'].t, p[r + ':16'].t]).concat([words(p).filter(x => /quantity$|^\d\. |lot\(s\)|^pass$/.test(x)).map(x => x.replace(/ZQA(\.US)?/gi, 'ZQA'))]); };
  const same = view('ZQA.US', 'ZQA.US', 25); eq(same.length, 3, 'two lots');
  for (const v of same.slice(0, 2)) ok(/broker 15\.00 on 25 of 50 sh only/.test(v[0]), 'one stop for 25 of 50: ' + v[0]);
  for (const [a, b] of [['ZQA.US', 'ZQA'], ['ZQA', 'ZQA.US']]) deq(view(a, b, 25), same, a + ' and ' + b + ': as under one spelling');
  const full = view('ZQA.US', 'ZQA', 50); for (const v of full.slice(0, 2)) ok(/broker 15\.00 \u2014 in place/.test(v[0]), 'a stop for all 50: ' + v[0]); deq(full, view('ZQA.US', 'ZQA.US', 50));
  // without file 31 no decision is shown, and the lots are one position all the same
  const bareOne = view('ZQA.US', 'ZQA.US', 25, null); for (const v of bareOne.slice(0, 2)) ok(/^DECISION UNAVAILABLE .*\n.* v2 rule, analysis\nbroker 15\.00 on 25 of 50 sh only$/s.test(v[0]), 'the fact stays: ' + v[0]); for (const [a, b] of [['ZQA.US', 'ZQA'], ['ZQA', 'ZQA.US']]) deq(view(a, b, 25, null), bareOne, a + ' and ' + b + ', without file 31');
}

/* C20 */
function checkProven(src) {
  const c = makeEnv(src, {}).ctx, k = c.dp2SecKey_;
  for (const [a, b] of [['ZQA', 'ZQA.US'], ['zqa.us', ' ZQA '], ['ZQA/B', 'ZQA-B.US'], ['ZQA.B', 'ZQA-B.US'], ['ZQA/B.US', 'ZQA.B.US'], ['2222.SR', '2222.sr']]) ok(k(a) && k(a) === k(b), a + ' is ' + b);
  for (const [a, b] of [['ZQA/WS', 'ZQA-WS.US'], ['ZQA/AA.US', 'ZQA-AA.US'], ['ZQAB.US', 'ZQA-B.US'], ['ZQA.L', 'ZQA.US'], ['ZQA.L', 'ZQA-L.US'], ['ZQA', 'ZQB']]) ok(k(a) !== k(b), a + ' is not ' + b);
  for (const x of ['', ' ', null, 'NYSE:ZQA', 'ZQA US', '2222']) eq(k(x), '', 'matched to nothing: ' + x);
  ok(k('ZQA/WS') === 'ZQA/WS' && k('ZQA-WS.US') === 'ZQA-WS.US', 'a longer class is itself');
  for (const [mine, plans] of [['ZQA/WS', 'ZQA-WS.US'], ['ZQA/AA.US', 'ZQA-AA.US']]) {
    const l = clone(FIX.ledger); l.lots.find(x => x[0] === H2)[0] = mine;
    const env = build(src, 'pd', { final: saleB().map((r, i) => (i === 2 ? [plans].concat(r.slice(1)) : r)), fetch: { fetch: u => dropped().fetch(u.replace(/chart\/[^?]*/, 'chart/ZQA')) }, ledger: l }), p = env.page(PDV);
    eq(env.mails.length, 0, mine + ': no e-mail with the sale of ' + plans); ok(words(p).some(x => x.indexOf('SELL ' + plans + ' (Today Action Plan)') > 0 && /No holding of this page carries this symbol/.test(x)), plans + ': its sale is shown apart');
  }
  // six and more sales that no holding carries: none goes missing in silence, and the notice is guarded as they are
  const many = n => table([row(H1, 'HOLD', 'Hold; stop 14.00.', 174, '', 14), row(H2, 'HOLD', 'Hold; stop 15.00.', 50, '', 15)].concat(Array.from({ length: n }, (_, i) => row('ZQ' + 'KLMNOPQRST'[i] + '.US', 'SELL', 'Sell all ' + (i + 1) + ' sh.', i + 1))));
  for (const [n, told] of [[4, null], [5, null], [6, 1], [9, 4]]) {
    const env = build(src, 'pd', { final: many(n) }), lines = words(env.page(PDV)).filter(x => /^\d\. /.test(x)), note = lines.filter(x => /more step\(s\) of the Today Action Plan do not fit here/.test(x));
    eq(note.length, told === null ? 0 : 1, n + ' sales'); if (told !== null) { eq(note[0].slice(0, 5), '6. ' + told + ' ', n + ' sales: ' + note[0]); setCell(env.book, TAB, 2, 4, 1); ok(!words(env.page(PDV)).some(x => /more step\(s\)/.test(x)), 'guarded'); }
  }
}

/* C21 */
const brokerSays = (name, qty, extra) => { const c = clone(FIX.ibkr_capture), o = c.json.orders.orders.find(x => /ZQA/.test(x.primary_description)); o.primary_description = name === null ? 'an order' : 'SELL ' + qty + ' ' + name + ' STP 15.00'; o.total_shares_qty = o.remaining_shares_qty = qty; Object.assign(o, extra || {}); return c; };
const atBroker = (c, list) => { const kept = c.json.positions.positions.filter(p => p.contract_description !== 'ZQA'); c.json.positions.positions = kept.concat(list.map(([contract_description, position]) => ({ contract_description, position }))); return c; };
const lotsThere = (...lots) => { const by = {}; lots.filter(s => !/^ZQA\.L$/i.test(s)).forEach(s => { const n = s.toUpperCase().replace(/\.US$/, '').replace(/[.\-\/]/, ' '); by[n] = (by[n] || 0) + 25; }); return Object.entries(by); };
function stopsOf(src, a, b, broker, plans, o) {   // the stop cell, the order status and the whole page of two lots of 25
  const rows = plans.map(s => row(s, 'HOLD', (o && o.todo) || 'Hold; stop 15.00.', plans.length > 1 ? 25 : 50, '', 15)); if (!(o && o.there === null)) atBroker(broker, lotsThere(a, b));
  const env = build(src, 'pd', Object.assign({ final: table([row(H1, 'HOLD', 'Hold; stop 14.00.', 174, '', 14)].concat(rows)), fetch: dropped(), ledger: twoLots(a, b), capture: broker }, o || {}));
  const at = () => { const p = env.text(PDV); return Object.keys(p).filter(k => /:1$/.test(k) && (p[k].t === a || p[k].t === b) && /^2[0-9]:|^3[0-9]:/.test(k)).map(k => k.split(':')[0]).map(r => ({ who: p[r + ':1'].t, stop: p[r + ':12'].t, orders: p[r + ':15'].t, exit: p[r + ':16'].t })); };
  return { env, now: at(), later: () => { env.book.clock.ms = NOON + 1000; return at(); }, all: () => words(env.text(PDV)) };
}
const ASK = { todo: 'No stop order is working at IBKR for it: place one at 15.00 for all 50 shares.' };   // the plan's words for a holding without a stop
const PLACE = /\bplace \d|raise to|no broker stop/;
// what the orders of a capture prove for one holding, by the functions of the file; it is what the cells are written from
function proofOf(src) { const c = makeEnv(src, {}).ctx; return (cap, sym, held) => { const key = c.dp2SecKey_(sym); return c.dp2PosBracket_({ sales: c.dp2BrokerRows_(cap.json.orders.orders), held: { [key]: held }, there: { [key]: held } }, sym); }; }
function checkBroker(src) {
  const ledger = ['ZQA-B.US', 'ZQA.B.US', 'ZQA/B.US', 'ZQA-B', 'ZQA.B', 'ZQA/B'], broker = ['ZQA B', 'ZQA.B', 'ZQA-B', 'ZQA/B', 'ZQA B.US'];
  const read = proofOf(src);
  for (const a of ledger) for (const n of broker) for (const qty of [50, 25]) { const v = read(brokerSays(n, qty), a, 50); eq([v.doubt, v.stop, v.stopQty].join('|'), '|15|' + qty, a + ' and ' + n + ' at the broker'); }
  for (let i = 0; i < ledger.length; i++) {
    const a = ledger[i], b = ledger[(i + 1) % ledger.length], j = i % broker.length, n = a + ', ' + b + ' and ' + broker[j] + ' at the broker';
    for (const [x, y] of [[a, b], [b, a]]) { const qty = x === a ? 50 : 25, say = qty === 50 ? 'broker 15.00 \u2014 in place' : 'broker 15.00 on 25 of 50 sh only', v = stopsOf(src, x, y, brokerSays(broker[j], qty), ['ZQA-B.US']); eq(v.now.length, 2, n);
      for (const r of v.now) ok(r.stop.indexOf(say) > 0 && !PLACE.test(r.stop), n + ', ' + qty + ': ' + r.stop);
      if (i === 0) for (const r of v.later()) ok(new RegExp('\nbroker 15\\.00' + (qty === 25 ? ' on 25 of 50 sh only' : '') + '$').test(r.stop) && !PLACE.test(r.stop), n + ', ended: ' + r.stop); }
  }
  // without file 31 a class after a dot may be an exchange: to verify, never to place; the other spellings are matched all the same
  for (const [a, b, sure] of [['ZQA-B.US', 'ZQA/B', true], ['ZQA/B', 'ZQA-B.US', true], ['ZQA.B', 'ZQA.B', false]]) for (const r of stopsOf(src, a, b, brokerSays('ZQA B', 25), ['ZQA-B.US'], { fdc: null }).now) {
    ok(!PLACE.test(r.stop) && (sure ? /broker 15\.00 on 25 of 50 sh only$/ : /an order on ZQA B may be of this holding \u2014 verify first$/).test(r.stop), a + ' and ' + b + ' without file 31: ' + r.stop);
  }
  // an order of another security covers nothing
  for (const [mine, other] of [['ZQA.US', 'ZQA B'], ['ZQA-B.US', 'ZQA'], ['ZQA.US', 'ZQAB'], ['ZQA-B.US', 'ZQA.C']]) for (const r of stopsOf(src, mine, mine, brokerSays(other, 50), [mine], ASK).now) ok(/no broker stop \u2014 place 15\.00/.test(r.stop) && /^no orders in/.test(r.orders), mine + ' beside an order on ' + other + ': ' + r.stop);
  // London and the class L: the broker's QQA.L is the class, and whether it is London's nobody has proven
  for (const [a, b] of [['ZQA.L', 'ZQA.L.US'], ['ZQA.L.US', 'ZQA.L']]) for (const r of stopsOf(src, a, b, brokerSays('ZQA.L', 25), ['ZQA.L', 'ZQA.L.US']).now) {
    if (r.who === 'ZQA.L.US') ok(/broker 15\.00 \u2014 in place/.test(r.stop), 'the class: ' + r.stop); else ok(/an order on ZQA\.L may be of this holding \u2014 verify first/.test(r.stop) && !PLACE.test(r.stop) && /^VERIFY at the broker/.test(r.orders), 'London: ' + r.stop + ' | ' + r.orders);
  }
  // a name that is not read, or none: to verify first, on every holding that it may be of; not when the order is over, and not a purchase
  for (const [name, says] of [['ZQA WS', 'ZQA WS'], ['ZQA PR A', 'ZQA PR A'], ['ZQA TRAIL', 'ZQA TRAIL'], [null, 'an unnamed share']]) {
    const v = stopsOf(src, 'ZQA.US', 'ZQA', brokerSays(name, 50), ['ZQA.US']);
    for (const r of v.now) { ok(r.stop.indexOf('an order on ' + says + ' may be of this holding \u2014 verify first') > 0 && !PLACE.test(r.stop), says + ': ' + r.stop); ok(r.orders.indexOf('VERIFY at the broker: an order on ' + says) === 0, r.orders); ok(!/place \d|raise/i.test(r.exit), r.exit); }
    for (const r of v.later()) ok(/verify first$/.test(r.stop) && !PLACE.test(r.stop), says + ', ended: ' + r.stop);
    for (const over of [{ order_status: 'CANCELLED' }, { order_status: 'FILLED' }, { side: 'BUY', primary_description: name === null ? 'an order' : 'BUY 50 ' + name + ' STP 15.00' }]) for (const r of stopsOf(src, 'ZQA.US', 'ZQA', brokerSays(name, 50, over), ['ZQA.US'], ASK).now) ok(/no broker stop \u2014 place 15\.00/.test(r.stop), says + ', ' + JSON.stringify(over) + ': ' + r.stop);
  }
  // a proven stop beside a doubtful order: verify, whatever the proven one covers
  const c = brokerSays('ZQA', 25, { order_id: 1 }); c.json.orders.orders.push(Object.assign({}, c.json.orders.orders.find(x => /ZQA/.test(x.primary_description)), { order_id: 2, primary_description: 'SELL 25 ZQA WS STP 14.00' }));
  for (const r of stopsOf(src, 'ZQA.US', 'ZQA', c, ['ZQA.US']).now) ok(/ZQA WS may be of this holding \u2014 verify first/.test(r.stop) && !PLACE.test(r.stop) && /matched: SUBMITTED/.test(r.orders), r.stop + ' | ' + r.orders);
}

/* C22 */
function checkTicketSeat(src) {
  const buy = (sym, qty, cost) => table([row(H1, 'HOLD', 'Hold; stop 14.00.', 174, '', 14), row(H2, 'HOLD', 'Hold; stop 15.00.', 50, '', 15), row(sym, 'BUY', 'Buy 222 sh, limit 33.30.', qty, '33.30', 31.3, cost)]);
  const t = clone(FIX.top10), c = col(t.seat_headers, 'Symbol'); t.seats[1][c] = 'ZQD';
  const p = build(src, 't10', { final: buy('ZQD.US', 222, 27722), top10: t }).page(T10), at = Object.keys(p).filter(k => p[k].t === 222)[0].split(':')[0];
  ok(/^ZQD\.US \u00b7 .* \(listed here as ZQD\)\n/.test(p[at + ':2'].t), p[at + ':2'].t);
  // a purchase without its size or its cost: the words, and no half of a ticket
  for (const [q, k] of [[222, ''], ['', 27722], [0, 27722], [222, 0]]) { const v = build(src, 't10', { final: buy('ZQD.US', q, k), top10: t }).page(T10); eq(Object.keys(v).filter(x => v[x].t === 222 || v[x].t === 27722).length, 0, 'no half ticket: ' + q + ' / ' + k); eq(lineOf(v, /^the Today Action Plan's order \(its size is on that page\): Buy 222 sh/).length, 1); }
}

/* C23 */
const orderOf = extra => brokerSays('ZQA B', 50, extra);
const beside = (c, extra) => { const all = c.json.orders.orders; all.push(Object.assign({}, all.find(x => /ZQA/.test(x.primary_description)), extra)); return c; };
const cellsOf = (src, cap, o) => { const v = stopsOf(src, 'ZQA-B.US', 'ZQA-B.US', cap, ['ZQA-B.US'], o); return { now: v.now, later: v.later() }; };
function checkProof(src) {
  const good = [['as it came', {}], ['the terms in the second text alone', { primary_description: 'Sell 50 ZQA B', secondary_description: 'STP 15.00, GTC' }], ['in full words', { primary_description: 'Sell 50 ZQA B', secondary_description: 'Stop 15.00, Good Till Canceled', order_type: 'STOP' }],
    ['counts as texts', { total_shares_qty: '50', remaining_shares_qty: '50', cum_shares_qty: '0' }], ['what is left of more', { total_shares_qty: 70, cum_shares_qty: 20 }], ['size less fills', { remaining_shares_qty: undefined, cum_shares_qty: 0 }],
    ['a stop limit', { primary_description: 'Sell 50 ZQA B', secondary_description: 'STP LMT 15.00 14.50, GTC', order_type: 'STP LMT', limit_price: '14.5' }], ['edited and working', { order_status: 'REPLACED' }], ['pre-submitted', { order_status: 'Pre-Submitted' }]];
const read = proofOf(src), pages = n => ['as it came', 'a stop limit', 'being cancelled', 'nothing left', 'two triggers', 'a list for a count', 'one number', 'two numbers'].indexOf(n) >= 0;
  for (const [n, x] of good) { const p = read(orderOf(x), 'ZQA-B.US', 50); eq([p.doubt, p.stop, p.stopQty].join('|'), '|15|50', n); if (!pages(n)) continue; const v = cellsOf(src, orderOf(x)); eq(v.now.length, 2, n); for (const r of v.now) ok(/broker 15\.00 \u2014 in place/.test(r.stop) && !/VERIFY/.test(r.orders), n + ': ' + r.stop + ' | ' + r.orders); }
  const bad = [['being cancelled', { order_status: 'PENDING_CANCEL' }, /its status reads PENDING_CANCEL/], ['not accepted yet', { order_status: 'PENDING_SUBMIT' }, /PENDING_SUBMIT/], ['no status', { order_status: '' }, /its status is not stated/], ['not working', { order_status: 'NOT_WORKING' }, /NOT_WORKING/],
    ['nothing left', { remaining_shares_qty: 0 }, /remaining shares/], ['what is left is not stated', { remaining_shares_qty: undefined }, /remaining shares/], ['no number', { remaining_shares_qty: '5,0' }, /remaining shares/], ['more left than there is', { remaining_shares_qty: 60 }, /contradict/], ['more left than the fills leave', { cum_shares_qty: 10 }, /contradict/], ['another count in its text', { primary_description: 'SELL 40 ZQA B STP 15.00' }, /contradict/],
    ['a sale that its text calls a purchase', { primary_description: 'BUY 50 ZQA B STP 15.00' }, /does not say one side/], ['a side that is none', { side: 'SHORT' }, /does not say one side/],
    ['two triggers', { primary_description: 'SELL 50 ZQA B STP 17.00' }, /prices/], ['no trigger', { primary_description: 'SELL 50 ZQA B', secondary_description: 'GTC' }, /prices/], ['a limit on a stop', { limit_price: '14' }, /prices/], ['two kinds', { order_type: 'LMT' }, /terms/], ['a kind of its own', { order_type: 'TRAIL' }, /terms/],
    ['at once or not at all', { primary_description: 'SELL 50 ZQA B STP 15.00 IOC' }, /terms/], ['cancelled in its text', { secondary_description: 'STP 15.00, CANCELLED' }, /terms/], ['a day order', { secondary_description: 'STP 15.00, Day' }, /terms/], ['its time in force is not said', { secondary_description: 'STP 15.00' }, /good till cancelled/],
    ['a list for the kind', { order_type: ['STP'] }, /terms/], ['a list for the second text', { secondary_description: ['STP 15.00', 'GTC'] }, /terms/], ['a line break in it', { secondary_description: 'STP 15.00\nGTC' }, /terms/], ['a list for the status', { order_status: ['NEW'] }, /status/], ['a list for a count', { remaining_shares_qty: [50] }, /remaining shares/], ['a list for a limit', { limit_price: [] }, /prices/], ['a list for the side', { side: ['SELL'] }, /does not say one side/]];
  for (const [n, x, why] of bad) { const p = read(orderOf(x), 'ZQA-B.US', 50); ok(/^the order on ZQA B proves no working sale \(.*\)$/.test(p.doubt) && why.test(p.doubt) && p.stop === null && p.stopQty === 0, n + ': ' + p.doubt); if (!pages(n)) continue; const v = cellsOf(src, orderOf(x)); eq(v.now.length, 2, n);
    for (const r of v.now) ok(/the order on ZQA B proves no working sale \(.*\) \u2014 verify first/.test(r.stop) && why.test(r.stop) && !PLACE.test(r.stop) && !/in place/.test(r.stop) && /^VERIFY at the broker: the order on ZQA B/.test(r.orders), n + ': ' + r.stop + ' | ' + r.orders);
    for (const r of v.later) ok(/verify first$/.test(r.stop) && !PLACE.test(r.stop), n + ', ended: ' + r.stop); }
  // an order that is over covers nothing and hides nothing
  for (const st of ['CANCELLED', 'Api Cancelled', 'EXPIRED', 'INACTIVE', 'FILLED']) { const p = read(orderOf({ order_status: st }), 'ZQA-B.US', 50); eq([p.doubt, p.stop, p.stopQty].join('|'), '||0', st); }
  for (const r of cellsOf(src, orderOf({ order_status: 'CANCELLED' }), ASK).now) ok(/place 15\.00/.test(r.stop) && !/in place/.test(r.stop), r.stop);
  // one order in two rows is one order: the reviewer's case, and what makes two of them
  const two = (x, y) => beside(brokerSays('ZQA-B', 25, x), Object.assign({ primary_description: 'SELL 25 ZQA B STP 15.00' }, y));
  for (const [n, x, y, sure] of [['one number', { order_id: 808 }, { order_id: 808 }, false], ['two numbers', { order_id: 808 }, { order_id: 809 }, true], ['one number, two spellings of it', { order_id: 808 }, { order_id: '0808.0' }, false], ['a list for a number', { order_id: 808 }, { order_id: [809] }, false], ['a truth value for a number', { order_id: 808 }, { order_id: true }, false], ['no number', {}, {}, false], ['a number on one', { order_id: 808 }, {}, false],
    ['one permanent number', { order_id: 808, perm_id: 7 }, { order_id: 809, permanent_id: '7' }, false], ['two permanent numbers', { order_id: 808, perm_id: 7 }, { order_id: 808, perm_id: 8 }, true], ['two clients', { order_id: 808, client_id: 0 }, { order_id: 808, client_id: 3 }, true],
    ['beside its own cancellation', { order_id: 808 }, { order_id: 808, order_status: 'CANCELLED' }, false], ['a limit beside a stop', {}, { primary_description: 'SELL 25 ZQA B LMT 22.00', secondary_description: 'LMT 22.00 GTC', order_type: 'LMT' }, null]])
    { const p = read(two(x, y), 'ZQA-B.US', 50); ok(sure === false ? /another row may be the same order/.test(p.doubt) && p.stop === null : p.doubt === '' && p.stop === 15 && p.stopQty === (sure === true ? 50 : 25), n + ': ' + p.doubt + ' ' + p.stopQty); if (pages(n)) for (const r of cellsOf(src, two(x, y)).now) ok((sure === true ? /broker 15\.00 \u2014 in place/ : (sure === null ? /broker 15\.00 on 25 of 50 sh only/ : /proves no working sale \(another row may be the same order\).* \u2014 verify first/)).test(r.stop) && !PLACE.test(r.stop), n + ': ' + r.stop); }
  // a name that is not read may be of any holding, whatever the state it is in
  for (const x of [{ primary_description: 'SELL 50 ? STP 15.00' }, { primary_description: 'SELL 50 ZQA WS STP 15.00', order_status: 'PENDING_CANCEL' }, { primary_description: 'stop order' }, { primary_description: ['SELL 50 ZQA STP 15.00'] }, { primary_description: 'SELL 50 ZQA\nSTP 15.00' }, { side: 'BUY', primary_description: 'SELL\n50 ZQA STP 15.00' }]) {
    ok(/^an order on .* may be of this holding$/.test(read(orderOf(x), 'ZQA.US', 50).doubt) && /may be of this holding/.test(read(orderOf(x), H1, 174).doubt), JSON.stringify(x)); if (!/\?|WS/.test(String(x.primary_description))) continue;
    const v = stopsOf(src, 'ZQA.US', 'ZQA.US', orderOf(x), ['ZQA.US']); for (const r of v.now) ok(/an order on .* may be of this holding \u2014 verify first/.test(r.stop) && !PLACE.test(r.stop), JSON.stringify(x) + ': ' + r.stop);
    const p = v.env.text(PDV), at = lineOf(p, new RegExp('^' + H1.replace('.', '\\.') + '$')).filter(k => /:1$/.test(k))[0].split(':')[0]; ok(/verify first/.test(p[at + ':12'].t) && !PLACE.test(p[at + ':12'].t), 'the other holding too: ' + p[at + ':12'].t);
  }
}

/* C24 */
const bought = extra => beside(clone(FIX.ibkr_capture), Object.assign({ order_id: 909, side: 'BUY', primary_description: 'Buy 222 ZQD', secondary_description: 'Limit 33.30, GTC', order_type: 'LIMIT', limit_price: '33.3', total_shares_qty: 222, remaining_shares_qty: 222 }, extra || {}));
function checkVerify(src) {
  const RAISE = 'Hold; raise the stop to 18.00 for all 50 shares.', SALE = 'Sell all 50 sh at the market.', BUY = 'Buy 222 sh, limit 33.30.', LOOSE = 'Sell all 7 sh of it.', FIRST = 'VERIFY AT IBKR FIRST (';
  const t10 = clone(FIX.top10); t10.seats[1][col(t10.seat_headers, 'Symbol')] = 'ZQD.US';
  const plan = dec => table([row(H1, 'HOLD', 'Hold; stop 14.00.', 174, '', 14), row(H2, dec, dec === 'SELL' ? SALE : RAISE, 50, '', 18), row('ZQE.US', 'SELL', LOOSE, 7), row('ZQD.US', 'BUY', BUY, 222, '33.30', 31.3, 27722)]);
  const says = (cap, dec) => { if (cap.json) cap.json.positions.positions.push({ contract_description: 'ZQE', position: 7 }); const env = build(src, 'both', { final: plan(dec), fetch: dropped(), capture: cap, top10: t10 }); return { env, cells: words(env.text(PDV)).concat(words(env.text(T10))), mail: env.mails.map(m => m[0]) }; };
  const where = (list, w) => list.filter(x => x.indexOf(w) >= 0);
  const filled = clone(FIX.ibkr_capture); filled.json.positions.positions.push({ contract_description: 'ZQD', position: 222 });
  const doubts = [['a name that is not read', beside(clone(FIX.ibkr_capture), { primary_description: 'SELL 50 ZQA WS STP 15.00' }), true, true], ['the same without a stop of its own', brokerSays('ZQA WS', 50), true, true], ['its own order being cancelled', brokerSays('ZQA', 50, { order_status: 'PENDING_CANCEL' }), 'own', false],
    ['an order of either side', beside(clone(FIX.ibkr_capture), { side: '', primary_description: 'an order' }), true, true], ['a purchase of nobody knows what', beside(clone(FIX.ibkr_capture), { side: 'BUY', primary_description: 'BUY 5 ? LMT 3.00' }), false, true],
    ['a purchase that has filled', filled, false, 'gone'], ['a purchase that is listed', beside(clone(FIX.ibkr_capture), { side: 'BUY', primary_description: 'BUY 222 ZQD LMT 33.30' }), false, 'gone'], ['no capture', { ok: false, reason: 'none' }, 'all', true], ['all clear', clone(FIX.ibkr_capture), false, false]];
  for (const [at, [n, cap, held, buys]] of doubts.entries()) for (const dec of at === 0 ? ['HOLD', 'SELL'] : [at % 2 ? 'SELL' : 'HOLD']) {
    const v = says(cap, dec), mine = where(v.cells, dec === 'SELL' ? SALE : RAISE), other = where(v.cells, 'ZQE.US').filter(x => /SELL/.test(x) && /not repeated here/.test(x)), buy = where(v.cells, BUY), gone = buys === 'gone';
    ok(mine.length >= (dec === 'SELL' ? 2 : 1) && other.length === 2 && (gone ? !buy.length : buy.length >= 2), n + ', ' + dec + ': the decision stays on show ' + [mine.length, other.length, buy.length]);
    ok(!where(v.cells, LOOSE).length, 'seven shares that no ledger holds are not sold here');
    for (const [list, w, sure] of [[mine, dec === 'SELL' ? SALE : RAISE, !held], [buy, BUY, !buys]]) for (const x of list) { eq(x.indexOf(FIRST) >= 0, !sure, n + ', ' + dec + ': ' + x); if (!sure) ok(x.indexOf(FIRST) < x.indexOf(w) && /\)\. Then: /.test(x), 'before the step: ' + x); }
    eq(Object.values(v.env.text(T10)).filter(c => c.t === 222).length, gone ? 0 : 1, n + ': the size stays, or goes with the step');
    eq(v.mail.length, dec === 'SELL' ? 1 : 0, n + ', ' + dec);
    if (dec === 'SELL') for (const text of [v.mail[0].subject.replace('verify at IBKR first', FIRST), v.mail[0].body, v.mail[0].htmlBody]) { eq(text.indexOf(FIRST) >= 0, !!held, n + ', the e-mail: ' + text.slice(0, 300)); if (held && text.indexOf(SALE) >= 0) ok(text.indexOf(FIRST) < text.indexOf(SALE)); }
    setCell(v.env.book, TAB, 2, 4, 1); for (const w of [SALE, RAISE, LOOSE, BUY, FIRST]) eq(where(words(v.env.text(PDV)).concat(words(v.env.text(T10))), w).length, 0, n + ', ended: ' + w);
  }
  // a purchase that the plan itself calls working at IBKR, and a step that already asks to verify, are not told twice
  const said = (dec, todo, cap) => { const env = build(src, 'both', { final: table([row(H1, 'HOLD', 'Hold; stop 14.00.', 174, '', 14), row(dec === 'BUY' ? 'ZQD.US' : H2, dec, todo, 50, '33.30', 18, 27722)]), capture: cap, top10: t10 }); return where(words(env.text(PDV)).concat(words(env.text(T10))), todo); };
  eq(said('BUY', 'Buy 222 shares with a limit; none is working at IBKR yet.', doubts[6][1]).length, 0, 'it is working there');
  for (const x of said('HOLD', 'Hold; raise the stop to 18.00. Verify the news before any new buy.', doubts[0][1])) ok(x.indexOf(FIRST) >= 0, x);
  { const list = said('BUY', 'The buy order is working at IBKR (222 shares); nothing new to place.', bought()); ok(list.length >= 2 && list.every(x => x.indexOf(FIRST) < 0), 'the purchase that the plan has read is there: ' + list[0]); }
  for (const x of said('HOLD', 'Hold. Verify at IBKR before any change: the shares differ.', doubts[0][1])) ok(x.indexOf(FIRST) < 0, x);
}

/* C25 */
function checkEnvelope(src) {
  const FIRST = 'VERIFY AT IBKR FIRST (', SALE = 'Sell all 174 sh at the market.', PLAIN = ASK.todo;
  const plan = at => table([row(H1, 'SELL', SALE, 174, '', 14, '', at), row(H2, 'HOLD', PLAIN, 50, '', 15, '', at), row('2222.SR', 'SELL', 'Sell all 9 sh at Tadawul.', 9, '', 31, '', at), row(S1, 'BUY', 'Buy 222 sh, limit 33.30.', 222, '33.30', 31.3, 27722, at)]);
  const bare = f => { const c = clone(FIX.ibkr_capture); c.json.orders.orders = []; if (f) f(c, c.json); return c; };
  const view = (cap, o) => { const env = build(src, 'both', Object.assign({ final: plan(o && o.at), fetch: dropped(), capture: cap }, o || {})), p = env.text(PDV), r = lineOf(p, /^ZQA\.US$/).filter(k => /:1$/.test(k))[0].split(':')[0]; return { stop: p[r + ':12'].t, orders: p[r + ':15'].t, all: words(p).concat(words(env.text(T10))) }; };
  const tabs = b => { b.load('_IBKR_Account', [['Key', 'Value'], ['as_of', '2026-11-02 09:20 Riyadh'], ['cash_usd', 19000]]); b.load('_IBKR_Orders', [['Symbol', 'Side', 'Type', 'Qty', 'Price', 'Status', 'Placed'], ['ZQA.US', 'SELL', 'STP', 50, 15, 'SUBMITTED', '2026-11-01']]); };
  const known = v => { ok(/no broker stop \u2014 place 15\.00/.test(v.stop) && /^no orders/.test(v.orders), 'a list without an order is an answer: ' + v.stop + ' | ' + v.orders); ok(!v.all.some(x => x.indexOf(FIRST) >= 0), 'and nothing is to be verified'); };
  known(view(bare())); known(view(bare(c => { c.createdMs = Date.parse('2026-11-02T05:45:00Z'); }))); known(view(bare((c, j) => { j.captured_at = '2026-11-02T08:41:00.123+03:00'; })));
  known(view(bare((c, j) => { j.captured_at = '2026-11-02T13:30:00Z'; }), { now: Date.parse('2026-11-02T15:00:00Z'), at: '2026-11-02 17:50' }));
  const bad = [['no orders', (c, j) => { delete j.orders; }, /no list of orders/], ['no list in them', (c, j) => { delete j.orders.orders; }, /no list of orders/], ['an object for the list', (c, j) => { j.orders.orders = {}; }, /no list of orders/], ['a list for the object', (c, j) => { j.orders = []; }, /no list of orders/],
    ['an hour ahead', (c, j) => { j.captured_at = '2026-11-02T07:41:00Z'; }, /in the future/], ['no zone', (c, j) => { j.captured_at = '2026-11-02T05:41:00'; }, /cannot be read/], ['no such day', (c, j) => { j.captured_at = '2026-02-30T05:41:00Z'; }, /cannot be read/], ['no time', (c, j) => { delete j.captured_at; }, /cannot be read/], ['a number for the time', (c, j) => { j.captured_at = Date.parse('2026-11-02T05:41:00Z'); }, /cannot be read/],
    ['another time than its file', c => { c.createdMs = Date.parse('2026-11-02T05:20:00Z'); }, /not that of its file/], ['another schema', (c, j) => { j.schema = 'tfb.ibkr-capture/v2'; }, /schema/], ['no balance', (c, j) => { j.balances = {}; }, /no USD balance/], ['cash in another currency', (c, j) => { j.balances.balances.push({ currency: 'EUR', cash_balance: 7 }); }, /another currency/], ['the same as .25', (c, j) => { j.balances.balances.push({ currency: 'EUR', cash_balance: '.25' }); }, /another currency/], ['an amount that is not read', (c, j) => { j.balances.balances.push({ currency: 'EUR', cash_balance: 'seven' }); }, /another currency/], ['a list for the currency', (c, j) => { j.balances.balances.forEach(b => { b.currency = [b.currency]; }); }, /another currency/],
    ['no positions', (c, j) => { delete j.positions; }, /no list of positions/], ['31 hours old', (c, j) => { j.captured_at = '2026-10-31T23:00:00Z'; }, /h old \(limit 30 h\)/], ['not read', c => { c.ok = false; c.reason = 'capture read failed'; }, /capture read failed/], ['nothing in it', c => { c.json = null; }, /schema/]];
  for (const [n, f, why] of bad) for (const edit of /^(no orders|an hour ahead|not read|31 hours old)$/.test(n) ? [undefined, tabs] : [undefined]) {
    const v = view(bare(f), { edit }), sale = v.all.filter(x => x.indexOf(SALE) >= 0), buy = v.all.filter(x => x.indexOf('Buy 222 sh') >= 0);
    ok(/broker orders not read/.test(v.stop) && !PLACE.test(v.stop) && !/in place/.test(v.stop) && why.test(v.orders), n + (edit ? ', with fresh tabs' : '') + ': ' + v.stop + ' | ' + v.orders);
    ok(sale.length >= 2 && buy.length >= 2, n); for (const x of sale.concat(buy)) ok(x.indexOf(FIRST) >= 0 && why.test(x), n + ': ' + x);
    const home = v.all.filter(x => x.indexOf('at Tadawul.') >= 0); ok(home.length === 2 && home.every(x => x.indexOf(FIRST) < 0), n + ': a share of Tadawul is not held at IBKR');
    ok(v.all.some(x => x.indexOf('HOLD ZQA.US (Today Action Plan): ' + FIRST) >= 0) && !v.all.some(x => QUIET.test(x)), n + ': no all-clear');
  }
  const late = view(bare(), { now: Date.parse('2026-11-02T15:00:00Z'), at: '2026-11-02 17:50' }); ok(/broker orders not read/.test(late.stop) && /while the US market is open/.test(late.orders), 'nine hours old in a session: ' + late.stop + ' | ' + late.orders);
}

/* C26 */
function checkExcess(src) {
  const FIRST = 'VERIFY AT IBKR FIRST (', MORE = 'Hold; stop 15.00. The stop orders at IBKR cover 100 shares, and 50 are held: check there which of them is meant.';
  const view = (todo, dec, cap, stop, plain) => { const env = build(src, 'both', { words: plain, final: table([row(H1, 'HOLD', 'Hold; stop 14.00.', 174, '', 14), row(H2, dec, todo, 50, '', stop || 15)]), fetch: dropped(), capture: cap }), p = env.text(PDV), r = lineOf(p, /^ZQA\.US$/).filter(k => /:1$/.test(k))[0].split(':')[0]; return { stop: p[r + ':12'].t, all: words(p).concat(words(env.text(T10))), mail: env.mails.map(m => m[0].body).join('\n') }; };
  const stops = qty => stopFor(qty), line = (v, w) => v.all.filter(x => x.indexOf(w) >= 0), quiet = v => v.all.some(x => QUIET.test(x));
  const even = view('Hold; stop 15.00.', 'HOLD', stops(50)); ok(/in place/.test(even.stop) && quiet(even) && !line(even, FIRST).length, '50 of 50 stays quiet');
  const less = view('Hold; stop 15.00.', 'HOLD', stops(25)); ok(/on 25 of 50 sh only.* \u2014 verify first/.test(less.stop) && !quiet(less) && line(less, FIRST + 'the stops there cover 25 of the 50 shares, and the plan asks for none). Then: ').length === 1, 'a part, and the plan asks for nothing: ' + less.stop);
  const warned = view(MORE, 'HOLD', stops(100)); ok(/cover 100 shares, and 50 are held \u2014 verify first/.test(warned.stop) && !/in place/.test(warned.stop) && !quiet(warned), 'the reviewer\'s case: ' + warned.stop); ok(line(warned, MORE).length === 1 && line(warned, MORE)[0].indexOf(FIRST) > 0, line(warned, MORE)[0]);
  const silent = view('Hold; stop 15.00.', 'HOLD', stops(100)); ok(/verify first/.test(silent.stop) && !quiet(silent) && line(silent, 'Then: Hold; stop 15.00.').length === 1, 'the page sees it before the plan does');
  const older = view(MORE, 'HOLD', stops(50)); ok(line(older, MORE).length === 1 && !quiet(older), 'the warning of the plan is never swallowed');
  for (const t of ['Hold; stop 15.00. IBKR also lists a stop order at 14.00: check there whether it sells it.', 'Hold. Above the position cap: no new buys of it.', 'Hold; stop 15.00 on half; the rest is open.', 'Hold; the stop working at IBKR (15.00) already covers the plan\'s 15.00 on all 50 shares, and one more does - nothing to change.']) { const v = view(t, 'HOLD', stops(50)); ok(line(v, t).length === 1 && !quiet(v), 'shown: ' + t); }
  for (const t of ['Hold; stop 15.00.', 'Hold; stop 1,015.00.', 'Hold.', 'Hold', 'Hold; the stop working at IBKR (15.00) already covers the plan\'s 15.00 on all 50 shares - nothing to change.']) ok(quiet(view(t, 'HOLD', stops(50))), 'quiet: ' + t);
  const twelve = stops(50); { const o = twelve.json.orders.orders.find(x => /ZQA/.test(x.primary_description)); o.primary_description = 'SELL 50 ZQA STP 12.00'; o.secondary_description = 'STP 12.00 GTC'; }
  const far = view('Hold; stop 15.00.', 'HOLD', twelve); ok(!quiet(far) && line(far, FIRST + 'the stop there is 12.00, more than 1% under the 15.00 of the plan, and the plan asks for no change). Then: ').length === 1, 'far above its stop, and the plan asks for nothing: ' + far.stop);
  // a sale beside a sale limit that the capture shows
  const limit = beside(clone(FIX.ibkr_capture), { primary_description: 'SELL 50 ZQA LMT 22.00', secondary_description: 'LMT 22.00 GTC', order_type: 'LMT', limit_price: '22' }), SALE = 'Sell all 50 shares.';
  const twice = view(SALE, 'SELL', limit, 15, 'plain'), why = line(twice, FIRST + 'the plan names no sale limit at IBKR, and this page limit 22.00 for 50'); ok(!line(twice, SALE).length && twice.mail.indexOf(SALE) < 0 && twice.mail.indexOf(FIRST) > 0 && why.length >= 2, 'no share is sold twice: ' + why[0]);
  const told = 'First check at IBKR a sale limit at 22.00 for 50 shares: which share it sells, whether it works and what is left of it - no share is sold twice. Then sell what is left: 50 shares in total, with what those orders sell counted in.';
  ok(line(view(told, 'SELL', limit), told).every(x => x.indexOf(FIRST) < 0), 'not told twice'); ok(line(view('Hold; raise the stop to 18.00 for all 50 shares.', 'HOLD', limit, 18), FIRST).length === 0, 'a target beside the stop is nothing to verify for a holding');
  // the plan's ledger was older than the page's: both sides have 40 now, and the step still says 50
  { const l = clone(FIX.ledger); const lot = l.lots.find(x => x[0] === H2); lot[6] = 40; lot[7] = 800; const env = build(src, 'both', { final: table([row(H1, 'HOLD', 'Hold; stop 14.00.', 174, '', 14), row(H2, 'SELL', SALE, 50, '', 15)]), fetch: dropped(), ledger: l, capture: atBroker(stopFor(40), [['ZQA', 40]]) }), all = words(env.text(PDV)).concat(words(env.text(T10)), env.mails.map(m => m[0].body)); ok(all.filter(x => x.indexOf(FIRST + 'the plan counted on 50 shares, and 40 are held') >= 0).length >= 3 && !all.some(x => x.indexOf(SALE) >= 0), JSON.stringify(all.filter(x => x.indexOf(FIRST) >= 0)).slice(0, 400)); }
  // other shares at IBKR than in the ledger: sold already, in part, or not readable
  for (const [n, list, why] of [['sold already', [], /IBKR lists 0 shares of it, the ledger 50/], ['a part is gone', [['ZQA', 40]], /IBKR lists 40 shares of it, the ledger 50/], ['no number', [['ZQA', 'x']], /no readable number of shares/], ['another class', [['ZQA B', 50]], /IBKR lists 0 shares/], ['two rows', [['ZQA', 20], ['ZQA', '30']], null]]) {
    const v = view(SALE, 'SELL', atBroker(clone(FIX.ibkr_capture), list)); if (why) ok(!line(v, SALE).length && v.mail.indexOf(SALE) < 0 && line(v, FIRST).concat([v.mail]).every(x => why.test(x) && x.indexOf(FIRST) >= 0), n + ': ' + v.mail.slice(0, 200)); else ok(line(v, SALE).length >= 2 && line(v, SALE).every(x => x.indexOf(FIRST) < 0), n); ok(why ? why.test(v.stop) && !/in place/.test(v.stop) : /in place/.test(v.stop), n + ': ' + v.stop);
  }
}

/* C27 */
function checkSameEvidence(src) {
  const FIRST = 'VERIFY AT IBKR FIRST (', GONE = 'is not repeated here: see Today_Action_Plan after its next run.', NEW = '2026-11-02T06:10:00Z';   // 09:10 Riyadh: ten minutes after the decisions of 09:00
  const t10 = clone(FIX.top10); t10.seats[1][col(t10.seat_headers, 'Symbol')] = 'ZQD.US';
  const at = (cap, t) => { cap.json.captured_at = t; cap.name = 'TFB_IBKR_Capture_' + t; return cap; };
  const view = (dec, todo, qty, cap, o) => { const which = (o && o.which) || 'both', env = build(src, which, Object.assign({ final: table([row(H1, 'HOLD', 'Hold; stop 14.00.', 174, '', 14), row(H2, dec, todo, qty, '', 15), row('ZQD.US', 'BUY', 'Buy 222 sh, limit 33.30.', 222, '33.30', 31.3, 27722)]), fetch: dropped(), capture: cap, top10: t10 }, o || {})), p = env.text(PDV), r = lineOf(p, /^ZQA\.US$/).filter(k => /:1$/.test(k))[0].split(':')[0];
    return { env, stop: p[r + ':12'].t, all: words(p).concat(which === 'pd' ? [] : words(env.text(T10))), mail: env.mails.map(m => m[0]) }; };
  const has = (v, w) => v.all.concat(v.mail.map(m => m.body), v.mail.map(m => m.htmlBody)).filter(x => x.indexOf(w) >= 0);
  const none = c => { c.json.orders.orders = c.json.orders.orders.filter(o => !/ZQA/.test(o.primary_description)); return c; };
  const low = () => { const c = stopFor(50), o = c.json.orders.orders.find(x => /ZQA/.test(x.primary_description)); o.primary_description = 'SELL 50 ZQA STP 12.00'; o.secondary_description = 'STP 12.00 GTC'; return c; };
  const WORDS = [['HOLD', 'No stop order is working at IBKR for ZQA.US: place one at 15.00 for all 50 shares.', 50, () => none(clone(FIX.ibkr_capture)), () => stopFor(50)], ['HOLD', 'The stop on ZQA.US covers 25 of 50 shares: add a stop at 15.00 for the other 25.', 50, () => stopFor(25), () => stopFor(50)],
    ['HOLD', 'Hold; stop 15.00.', 50, () => stopFor(50), () => none(clone(FIX.ibkr_capture))], ['HOLD', 'Hold; stop 15.00.', 50, () => stopFor(50), () => low()], ['HOLD', 'The broker stop on ZQA.US (12.00) is below the plan\'s stop (15.00): raise it for all 50 shares.', 50, () => low(), () => none(clone(FIX.ibkr_capture))],
    ['SELL', 'Sell half of ZQA.US (25 shares); then set the stop at 15.00 for the 25 shares that remain (broker stop now: none read).', 25, () => none(clone(FIX.ibkr_capture)), () => stopFor(50)], ['SELL', 'Sell half of ZQA.US (25 shares) and keep a stop at 15.00 on the 25 shares that remain.', 25, () => stopFor(50), () => low()],
    ['HOLD', 'Hold; raise the stop to 15.00 for all 50 shares.', 50, () => low(), () => stopFor(50)],
    ['HOLD', 'Raise the stop on ZQA.US to 15.00 for all 50 shares.', 50, () => low(), () => atBroker(stopFor(40), [['ZQA', 40]]), 40],
    ['SELL', 'Sell half of ZQA.US (25 shares) and keep a stop at 15.00 on the 25 shares that remain.', 25, () => stopFor(50), () => atBroker(stopFor(40), [['ZQA', 40]]), 40], ['SELL', 'Sell half (25 shares); keep a stop at 15.00 on the rest (25 shares).', 25, () => stopFor(50), () => atBroker(stopFor(40), [['ZQA', 40]]), 40], ['SELL', 'Sell all 50 shares of ZQA.US.', 50, () => stopFor(50), () => atBroker(stopFor(40), [['ZQA', 40]]), 40]];
  for (const [dec, todo, qty, first, second, left] of WORDS) {
    const ledger = clone(FIX.ledger), lot = ledger.lots.find(x => x[0] === H2); if (left) { lot[6] = left; lot[7] = 20 * left; }
    const which = dec === 'HOLD' ? 'pd' : 'both', one = view(dec, todo, qty, first(), { which }); ok(has(one, todo).length >= (todo === 'Hold; stop 15.00.' ? 0 : 1) && !has(one, FIRST).length, 'the capture that the plan read: its words as they are: ' + todo);
    // the next capture, whole and in time, and the same decisions: nothing of the step is repeated, and there is no all-clear
    for (const [n, cap, o] of [['a newer capture', at(second(), NEW), { ledger, first: first(), which }], ['the same time, other facts', second(), { ledger, first: first(), which }]]) {
      const v = view(dec, todo, qty, cap, o), said = has(v, todo), first1 = has(v, FIRST); const quiet = todo === 'Hold; stop 15.00.';
      ok(first1.length >= (dec === 'SELL' ? 3 : 1), n + ': verified first: ' + todo); if (!(quiet && n !== 'a newer capture')) { eq(said.length, 0, n + ': not repeated: ' + todo + ' ' + said[0]); ok(first1.some(x => x.indexOf(GONE) > 0), n); }
      ok(!v.all.some(x => QUIET.test(x)) && !/\bplace \d|raise to/.test(v.stop), n + ': ' + v.stop); eq(v.mail.length, dec === 'SELL' ? 1 : 0, n);
    }
  }
  // a purchase that was decided on another capture has no size here; the plan's own page of another run, or without a capture, is no evidence either
  for (const [n, o, ok1] of [['the same capture', {}, true], ['a newer one', { capture: at(clone(FIX.ibkr_capture), NEW), saw: '2026-11-02 08:41' }, false], ['an older one', { saw: '2026-11-02 08:55' }, false], ['the plan names none', { saw: null }, false], ['the page of another run', { plan: '2026-11-02 08:21' }, false], ['no page of the plan', { plan: null }, false]]) {
    const v = view('HOLD', 'Hold; stop 15.00.', 50, clone(FIX.ibkr_capture), o), sized = Object.values(v.env.text(T10)).filter(c => c.t === 222 || c.t === 27722).length;
    eq(sized, ok1 ? 2 : 0, n); eq(has(v, 'Buy 222 sh').length > 0, ok1, n); const apart = /page of (another run|the plan)/.test(n); eq(has(v, FIRST).length > 0, !ok1 && !apart, n); eq(v.all.some(x => QUIET.test(x)), ok1, n); if (apart) ok(v.all.some(x => /^\d\. Final decisions not available \(the page Today_Action_Plan is /.test(x)), n + ': no decision at all');
  }
  // a position that is not read cannot prove that there is none
  const holds = (name, q) => { const c = clone(FIX.ibkr_capture); c.json.positions.positions.push({ contract_description: name, position: q === undefined ? 222 : q }); return c; };
  for (const [name, q, sure] of [['ZQD', 222, null], ['ZQD\u00a0', 222, null], ['ZQD\n', 222, null], [' zqd ', '222', null], ['ZQD.US', -5, null], [['ZQD'], 222, false], ['ZQD WS', 222, false], ['Z\u00a0QD', 222, false], [null, 5, false], ['ZQD', 'x', false], ['QQE WS', 5, true], ['0440', 5, true], ['ZQD', 0, true], ['?', 0, true]]) {
    const one = view('HOLD', 'Hold; stop 15.00.', 50, holds(name, q)), v = has(one, 'Buy 222 sh'), n = JSON.stringify([name, q]);
    if (sure === null) { eq(v.length, 0, n + ': it is there, so it is not bought again'); ok(has(one, FIRST).length >= 2 && !Object.values(one.env.text(T10)).some(c => c.t === 222 || c.t === 27722), n); }
    else ok(v.length >= 2 && v.every(x => (x.indexOf(FIRST) < 0) === sure), n + ': ' + v[0]);
  }
}

/* C28 */
function checkLastBook(src) {
  const SALE = 'Sell all 50 shares.', AT = '2026-11-02 17:50', late = Date.parse('2026-11-02T14:59:59Z');
  const cap = f => { const c = clone(FIX.ibkr_capture); c.json.captured_at = '2026-11-02T12:30:00Z'; if (f) f(c); return c; };
  const run = (change, tick) => { let now = cap(); const env = makeEnv(src, { final: table([row(H1, 'HOLD', 'Hold; stop 14.00.', 174, '', 14, '', AT), row(H2, 'SELL', SALE, 50, '', 15, '', AT)]), fetch: dropped(), capture: cap(), now: late, onLock: book => { if (change) now = change(now); if (tick) book.clock.ms = late + tick; } });
    env.ctx.pdIbkrLatestCapture_ = () => clone(now); const again = () => plain(env.ctx.buildPortfolioDecisionV2()); again(); return { env, again }; };
  const sure = run(); eq(sure.env.mails.length, 1, 'the evidence of the build stands'); ok(sure.env.mails[0][0].body.indexOf('(Today Action Plan): ' + SALE) > 0);
  const cases = [['the capture is 2.5 hours old now', null, 2000], ['the shares are gone', () => atBroker(cap(), []), 0], ['an order has come in', () => cap(c => { beside(c, { primary_description: 'SELL 50 ZQA LMT 22.00', secondary_description: 'LMT 22.00 GTC', order_type: 'LMT' }); }), 0], ['another time of the same facts', () => cap(c => { c.json.captured_at = '2026-11-02T14:58:00Z'; }), 0], ['none is read any more', () => ({ ok: false, reason: 'capture read failed' }), 0], ['the reader is gone', () => null, 0]];
  for (const [n, change, tick] of cases) { const v = run(change, tick); eq(v.env.mails.length, 0, n + ': held back'); v.again(); eq(v.env.mails.length, 1, n + ': no cooldown was used'); ok(/VERIFY AT IBKR FIRST \(/.test(v.env.mails[0][0].body) && /verify at IBKR first/.test(v.env.mails[0][0].subject), n + ': and the next build says what is to be verified'); }
}

const sameMinute = src => {   // two captures of one minute: the plan has read the first, the page reads the second
  const FIRST = 'VERIFY AT IBKR FIRST (', GONE = 'is not repeated here: see Today_Action_Plan after its next run.';
  const with_ = (name, s) => { const t = clone(FIX.top10); t.seats[1][col(t.seat_headers, 'Symbol')] = s || name; return t; };
  const view = (dec, todo, qty, first, second, o) => { const env = build(src, 'both', Object.assign({ final: table([row(H1, 'HOLD', 'Hold; stop 14.00.', 174, '', 14), row(H2, dec === 'BUY' ? 'HOLD' : dec, dec === 'BUY' ? 'Hold; stop 15.00.' : todo, dec === 'BUY' ? 50 : qty, '', 15)].concat(dec === 'BUY' ? [row((o && o.sym) || 'ZQD.US', 'BUY', todo, qty, '33.30', 31.3, 27722)] : [])), fetch: dropped(), first, capture: second, top10: with_((o && o.sym) || 'ZQD.US') }, o || {})), p = env.text(PDV), r = lineOf(p, /^ZQA\.US$/).filter(k => /:1$/.test(k))[0].split(':')[0];
    return { env, stop: p[r + ':12'].t, sized: Object.values(env.text(T10)).filter(c => c.t === 222 || c.t === 27722).length, all: words(p).concat(words(env.text(T10)), env.mails.map(m => m[0].body), env.mails.map(m => m[0].htmlBody.replace(/&#39;/g, "'"))) }; };
  const has = (v, w) => v.all.filter(x => x.indexOf(w) >= 0), none = c => { c.json.orders.orders = c.json.orders.orders.filter(o => !/ZQA/.test(o.primary_description)); return c; };
  const closed = (qty, pnl) => { const c = qty ? stopFor(qty) : none(clone(FIX.ibkr_capture)); atBroker(c, [['ZQA', 0]]); if (pnl !== null) c.json.positions.positions.find(p => p.contract_description === 'ZQA').daily_pnl = pnl === undefined ? 12.5 : pnl; return c; };
  const kept = (v, w, n, least) => ok(has(v, w).length >= (least || 1) && !has(v, GONE).length, n + ': the words stand'), gone = (v, w, n, least) => { eq(has(v, w).length, 0, n + ': the words are gone: ' + has(v, w)[0]); ok(has(v, FIRST).length >= (least || 1) && has(v, GONE).length >= (least || 1), n + ': and it says so'); ok(!/\bplace \d|raise to/.test(v.stop), n + ': ' + v.stop); };
  return { FIRST, GONE, view, has, none, closed, kept, gone };
};

/* C29 */
function checkSold(src) {
  const { FIRST, GONE, view, has, none, closed, kept, gone } = sameMinute(src);
  const other = (c, name, q) => { c.json.positions.positions.push({ contract_description: name, position: q }); return c; };
  // a position that is closed there: its step stands while it is still closed, and the order that is to be cancelled is still the one that works
  const CANCEL = 'IBKR shows ZQA.US sold today: the position is 0, but a sell order is still working on it (stop 15.00 for 50 shares). Cancel it at IBKR - with no shares it can open a short position.', RECORD = 'IBKR shows ZQA.US sold today: the position is 0 and no stop is working on it. Record the sale in the ledger; nothing to place.';
  { const v = view('SELL', CANCEL, '', closed(50), closed(50)); kept(v, CANCEL, 'closed, and its stop works', 4); }
  { const v = view('SELL', RECORD, '', closed(0), closed(0)); kept(v, RECORD, 'closed, and nothing works', 4); }
  for (const [n, todo, first, second] of [['50 held and protected', CANCEL, closed(50), stopFor(50)], ['the order is gone', CANCEL, closed(50), closed(0)], ['another order', CANCEL, closed(50), closed(40)], ['the position is no longer listed', CANCEL, closed(50), atBroker(stopFor(50), [])], ['zero without a sale of the day', CANCEL, closed(50), closed(50, null)], ['zero with a P&L of zero', CANCEL, closed(50), closed(50, 0)],
    ['a stop has come in', RECORD, closed(0), closed(50)], ['bought back', RECORD, closed(0), stopFor(50)], ['a purchase by its side', CANCEL, closed(50), (c => { c.json.orders.orders.find(x => /ZQA/.test(x.primary_description)).side = 'BUY'; return c; })(closed(50))], ['its stop is being cancelled', CANCEL, closed(50), (c => { c.json.orders.orders.find(x => /ZQA/.test(x.primary_description)).order_status = 'PENDING_CANCEL'; return c; })(closed(50))],
    ['an unread order in its place', CANCEL, closed(50), beside(closed(0), { order_id: 88, order_status: 'NEW', side: 'SELL', primary_description: 'Sell 50 ? STP 15.00', secondary_description: 'STP 15.00, GTC', order_type: 'STOP', total_shares_qty: 50, remaining_shares_qty: 50 })],
    ['a line of fifty under its exchange', CANCEL, closed(50), other(closed(50), 'ZQA.NYSE', 50)], ['the same beside no order', RECORD, closed(0), other(closed(0), 'ZQA.NYSE', 50)], ['a line that is not read', CANCEL, closed(50), other(closed(50), 'ZQA WS', 50)], ['a limit for the stop', CANCEL, closed(50), beside(closed(0), { order_id: 88, order_status: 'NEW', side: 'SELL', primary_description: 'Sell 50 ZQA', secondary_description: 'Limit 25.00, GTC', order_type: 'LIMIT', limit_price: 25, total_shares_qty: 50, remaining_shares_qty: 50 })]]) gone(view('SELL', todo, '', first, second), todo.slice(0, 40), 'sold: ' + n, 4);
  { const l = clone(FIX.ledger); l.lots = l.lots.filter(x => x[0] !== H2); const env = build(src, 'pd', { final: table([row(H1, 'HOLD', 'Hold; stop 14.00.', 174, '', 14), row(H2, 'SELL', RECORD, '', '', 15)]), capture: closed(0), ledger: l }); ok(words(env.text(PDV)).some(x => x.indexOf(FIRST + 'the plan has it sold at IBKR and still in the ledger, and the ledger holds none') > 0), 'the sale is recorded already'); }
  for (const cap of [{ ok: false, reason: 'none' }, (c => { c.json.captured_at = '2026-10-31T23:00:00Z'; return c; })(closed(50))]) gone(view('SELL', CANCEL, '', closed(50), cap), 'IBKR shows ZQA.US sold today: the position', 'sold: no capture that counts', 4);
  ok(!has(view('SELL', 'Sell the whole position.', '', stopFor(50), stopFor(50)), 'Sell the whole').length, 'a step without its size is not compared, and not repeated');
  { const env = build(src, 'pd', { final: table([row(H1, 'HOLD', 'Hold; stop 14.00.', 174, '', 14), row('ZQE.US', 'SELL', 'Sell the whole position.', '')]) }); ok(!words(env.text(PDV)).some(x => /Sell the whole/.test(x)), 'nor on a share that nobody holds'); }
}

/* C30 */
function checkHardFirst(src) {
  const { FIRST, GONE, view, has, none, closed, kept, gone } = sameMinute(src);
  // what contradicts the step comes before what is only in doubt
  const forty = () => { const l = clone(FIX.ledger), x = l.lots.find(y => y[0] === H2); x[6] = 40; x[7] = 800; return l; }, HALF = 'Sell half of ZQA.US (25 shares) and keep a stop at 15.00 on the 25 shares that remain.';
  for (const [todo, qty] of [['Sell all 50 shares of ZQA.US.', 50], [HALF, 25]]) {
    kept(view('SELL', todo, qty, stopFor(50), stopFor(50)), todo, todo, 4);
    gone(view('SELL', todo, qty, stopFor(50), atBroker(stopFor(50), [['ZQA', 40]]), { ledger: forty() }), todo, 'forty held and fifty stopped, ' + todo, 4);
    gone(view('SELL', todo, qty, stopFor(50), atBroker(beside(stopFor(40), { primary_description: 'SELL 5 ? STP 15.00' }), [['ZQA', 40]]), { ledger: forty() }), todo, 'forty held and an order in doubt, ' + todo, 4);
  }
  const at = px => { const c = stopFor(50), o = c.json.orders.orders.find(x => /ZQA/.test(x.primary_description)); o.primary_description = 'SELL 50 ZQA STP ' + px; o.secondary_description = 'STP ' + px + ' GTC'; return c; };
  const UNDER = 'ZQA.US is at 14.00, at or under the plan\'s stop 15.00: a sell stop at 15.00 now would fill at once - placing it is a sale at market today, not a protective stop. The Exit Plan\'s rule acts on the close.', STAYS = UNDER + ' The broker stop at 12.00 stays working on all 50 shares until then.';
  { const v = view('HOLD', STAYS, 50, at('12.00'), at('12.00')); kept(v, STAYS, 'the old stop is there'); ok(/broker 12\.00 \u2014 accepted by the plan/.test(v.stop) && !/raise to/.test(v.stop), v.stop); }
  { const v = view('HOLD', UNDER, 50, none(stopFor(50)), none(stopFor(50))); kept(v, UNDER, 'no stop is there'); ok(/no broker stop \u2014 the price is at or under it: read the decision/.test(v.stop), 'the cell asks for no order that the plan warns of: ' + v.stop); }
  gone(view('HOLD', STAYS, 50, at('12.00'), none(stopFor(50))), 'stays working', 'the stop of 12 is gone'); gone(view('HOLD', STAYS, 50, at('12.00'), at('11.00')), 'stays working', 'it is 11 now');
  ok(/no broker stop \u2014 none is asked for beside the sale/.test(view('SELL', 'Sell all 50 shares of ZQA.US.', 50, none(stopFor(50)), none(stopFor(50))).stop), 'and none beside a whole sale'); ok(/no broker stop \u2014 place 15\.00/.test(view('SELL', 'Sell half of ZQA.US (25 shares); then set the stop at 15.00 for the 25 shares that remain (broker stop now: none read).', 25, none(stopFor(50)), none(stopFor(50))).stop), 'a half sale keeps one');
  // a sale names the sale limits that it counts in, and the orders in doubt; others than those are other facts
  const LIMIT = 'First check at IBKR a sale limit at 22.00 for 50 shares: which share it sells, whether it works and what is left of it - no share is sold twice. Then sell what is left: 50 shares in total.', limit = px => beside(stopFor(50), { order_id: 88, primary_description: 'Sell 50 ZQA', secondary_description: 'Limit ' + px + ', GTC', order_type: 'LIMIT', limit_price: px });
  kept(view('SELL', LIMIT, 50, limit('22.00'), limit('22.00')), LIMIT, 'the limit is there', 4); gone(view('SELL', LIMIT, 50, limit('22.00'), stopFor(50)), 'Then sell what is left', 'the limit is gone', 4); gone(view('SELL', LIMIT, 50, limit('22.00'), limit('25.00')), 'Then sell what is left', 'another limit', 4);
  const ending = () => { const c = stopFor(50); Object.assign(c.json.orders.orders.find(x => /ZQA/.test(x.primary_description)), { order_status: 'PENDING_CANCEL' }); return c; }, IFGONE = 'No stop order is confirmed working at IBKR for ZQA.US, and IBKR lists a stop order at 15.00 on 50 share(s) that the capture does not confirm as working (its status reads PENDING_CANCEL). Check that order at IBKR first: if it is gone, place a stop at 15.00 for all 50 shares.', PLACE_ = 'No stop order is working at IBKR for ZQA.US: place one at 15.00 for all 50 shares.';
  kept(view('HOLD', IFGONE, 50, ending(), ending()), IFGONE, 'the order in doubt is there'); gone(view('HOLD', IFGONE, 50, ending(), none(stopFor(50))), 'if it is gone, place', 'it has ended'); gone(view('HOLD', PLACE_, 50, none(stopFor(50)), ending()), 'place one at 15.00', 'one in doubt has come in');
  const leaving = q => beside(stopFor(50), { order_id: 88, order_status: 'PENDING_CANCEL', primary_description: 'Sell ' + q + ' ZQA', secondary_description: 'Limit 25.00, GTC', order_type: 'LIMIT', limit_price: 25, total_shares_qty: q, remaining_shares_qty: q }), MAY = 'First check at IBKR an order that may sell, on 50 share(s) that the capture does not confirm as working (its row proves no working stop): which share it sells. Then sell what is left: 50 shares in total.';
  kept(view('SELL', MAY, 50, leaving(50), leaving(50)), MAY, 'a limit in doubt is there', 4); gone(view('SELL', MAY, 50, leaving(50), leaving(20)), 'Then sell what is left', 'another one', 4); gone(view('SELL', MAY, 50, leaving(50), stopFor(50)), 'Then sell what is left', 'it is gone', 4);
  kept(view('SELL', 'Sell all 50 shares of ZQA.US.', 50, stopFor(50), beside((c => { c.json.orders.orders.forEach((o, i) => { o.order_id = 700 + i; }); return c; })(stopFor(50)), { order_id: 88, primary_description: 'Sell 5 QQABCD', secondary_description: 'Limit 3.00, GTC', order_type: 'LIMIT', limit_price: 3 })), 'Sell all 50 shares of ZQA.US.', 'an order that names another share is no other fact', 4);
}

/* C31 */
function checkPurchase(src) {
  const { FIRST, GONE, view, has, none, closed, kept, gone } = sameMinute(src);
  // a purchase
  const WORKS = 'The buy order for ZQD.US is working at IBKR: 222 shares at 33.30. ', TODO = WORKS + 'After it fills, place the stop at 31.30.', HASIT = WORKS + 'Its stop at 31.30 is attached at IBKR; nothing more to place.', NEWBUY = 'Buy 222 ZQD.US with a limit between 33.00 and 33.30; place the stop at 31.30.', free = () => clone(FIX.ibkr_capture), CUT = 'Reduce the buy order for ZQD.US at IBKR from 250 to 222 shares - today\'s plan size (the limit 33.30 stays). After it fills, place the stop at 31.30.', TWICE = 'Cancel the duplicate: 2 buy orders for ZQD.US are working at IBKR (444 shares in all); the plan sizes 222. Keep one order of 222 shares and cancel the other. After it fills, place the stop at 31.30.';
  const more = (q = 250) => bought({ primary_description: 'Buy ' + q + ' ZQD', total_shares_qty: q, remaining_shares_qty: q }), two = () => beside(bought(), { order_id: 911, side: 'BUY', primary_description: 'Buy 222 ZQD', secondary_description: 'Limit 33.30, GTC', order_type: 'LIMIT', limit_price: '33.3', total_shares_qty: 222, remaining_shares_qty: 222 });
  const sells = (c, q) => beside(c, { order_id: 912, side: 'SELL', primary_description: 'Sell ' + q + ' ZQD', secondary_description: 'Limit 40.00, GTC', order_type: 'LIMIT', limit_price: 40, total_shares_qty: q, remaining_shares_qty: q });
  const stopOn = (c, px, q) => beside(c, { order_id: 910, side: 'SELL', primary_description: 'Sell ' + (q || 222) + ' ZQD', secondary_description: 'STP ' + px + ', GTC', order_type: 'STOP', total_shares_qty: q || 222, remaining_shares_qty: q || 222 });
  for (const [todo, cap] of [[NEWBUY, free], [CUT, () => more()], [CUT, () => sells(more(), 222)], [TWICE, two], [TODO, () => bought()], [HASIT, () => stopOn(bought(), '31.30')], ['The buy order is working at IBKR (222 shares); nothing new to place.', () => stopOn(bought(), '31.30')], [WORKS + 'The stop attached at IBKR is 29.00, below the plan\'s 31.30.', () => stopOn(bought(), '29.00')], [WORKS + 'The stop attached at IBKR covers 100 of 222 shares; the plan\'s stop is 31.30.', () => stopOn(bought(), '31.30', 100)]]) { const v = view('BUY', todo, 222, cap(), cap()); kept(v, todo, todo, 2); eq(v.sized, 2, todo + ': its size'); }
  for (const [n, todo, first, second] of [['the order and its stop are gone', HASIT, stopOn(bought(), '31.30'), free()], ['the order alone is there', HASIT, stopOn(bought(), '31.30'), bought()], ['its stop is 29 now', HASIT, stopOn(bought(), '31.30'), stopOn(bought(), '29.00')], ['its stop covers a part', HASIT, stopOn(bought(), '31.30'), stopOn(bought(), '31.30', 100)], ['the order is gone', TODO, bought(), free()], ['a stop has come in', TODO, bought(), stopOn(bought(), '31.30')],
    ['fewer shares', TODO, bought(), bought({ primary_description: 'Buy 100 ZQD', total_shares_qty: 100, remaining_shares_qty: 100 })], ['another price', TODO, bought(), bought({ secondary_description: 'Limit 33.00, GTC', limit_price: '33' })], ['twice', TODO, bought(), beside(bought(), { order_id: 911, side: 'BUY', primary_description: 'Buy 222 ZQD', secondary_description: 'Limit 33.30, GTC', order_type: 'LIMIT', limit_price: '33.3', total_shares_qty: 222, remaining_shares_qty: 222 })], ['it has filled', TODO, bought(), (c => { c.json.positions.positions.push({ contract_description: 'ZQD', position: 222 }); return c; })(bought())],
    ['a stop in doubt has come in', TODO, bought(), (c => { c.json.orders.orders.slice(-1)[0].order_status = 'PENDING_CANCEL'; return c; })(stopOn(bought(), '31.30'))], ['its stop would sell ten more', HASIT, stopOn(bought(), '31.30'), stopOn(bought(), '31.30', 232)],
    ['the cut would leave more sold than bought', CUT, more(), sells(more(), 250)], ['a stop for all of them', CUT, more(), stopOn(more(), '31.30', 250)], ['one of the two is gone', TWICE, two(), bought()], ['one order for both', TWICE, two(), more(444)], ['a line of it under its exchange', NEWBUY, free(), (c => { c.json.positions.positions.push({ contract_description: 'ZQD', position: 0 }, { contract_description: 'ZQD.NYSE', position: 222 }); return c; })(free())],
    ['one works already', NEWBUY, free(), bought()], ['a sale of it is there', NEWBUY, free(), stopOn(free(), '31.30')]]) { const v = view('BUY', todo, 222, first, second); gone(v, todo.slice(0, 30), 'purchase: ' + n, 2); eq(v.sized, 0, n + ': and its size'); }
  // a share outside the plain US names counts under its very letters
  for (const [name, sure] of [['ZQD-WS.US', null], ['zqd-ws.us', null], ['ZQD WS', false], ['ZQD', true], ['ZQE-WS.US', true]]) { const c = free(); c.json.positions.positions.push({ contract_description: name, position: 222 }); const todo = 'Buy 222 shares of the warrant.', v = view('BUY', todo, 222, free(), c, { sym: 'ZQD-WS.US' }); if (sure === null) { gone(v, todo, name, 2); eq(v.sized, 0, name); } else ok(has(v, todo).length >= 2 && has(v, todo).every(x => (x.indexOf(FIRST) < 0) === sure), name + ': ' + has(v, todo)[0]); }
  { const v = view('BUY', 'Buy 222 shares of the warrant.', 222, free(), bought({ primary_description: 'Buy 222 ZQD-WS.US' }), { sym: 'ZQD-WS.US' }); gone(v, 'Buy 222 shares of the warrant.', 'an order under its very letters', 2); eq(v.sized, 0, 'nor its size'); }
}

/* C32 */
const SALE_ = 'Sell all 50 shares.', PLAN_ = 'Today_Action_Plan', cell = (b, r, c, v) => setCell(b, PLAN_, r, c, v), at = (b, re) => { const sh = b.getSheetByName(PLAN_); for (let r = 1; r <= sh.getLastRow(); r++) if (re.test(String(shown(sh, r, 1)))) return r; return 0; };
function checkLastPage(src) {   // the plan writes its page and the table one after the other: the last look asks both
  const run = (change, plan) => { return build(src, 'pd', Object.assign({ final: table([row(H1, 'HOLD', 'Hold; stop 14.00.', 174, '', 14), row(H2, 'SELL', SALE_, 50, '', 15)]), fetch: dropped(), onLock: change }, plan || {})); };
  const sure = run(); eq(sure.mails.length, 1, 'the plan\'s page stands'); ok(sure.mails[0][0].body.indexOf('(Today Action Plan): ' + SALE_) > 0);
  const cases = [['the next run has written its page', b => { cell(b, 2, 1, 'Built 2026-11-02 09:11 Riyadh \u00b7 today_action_plan 1.20.3'); cell(b, at(b, /^ZQA\.US$/), 2, 'HOLD'); cell(b, at(b, /^ZQA\.US$/), 3, 'Hold; stop 15.00.'); }], ['another time of the run', b => cell(b, 2, 1, 'Built 2026-11-02 09:11 Riyadh')], ['two times of the run', b => cell(b, 3, 1, 'Built 2026-11-02 09:11 Riyadh')],
    ['another decision', b => cell(b, at(b, /^ZQA\.US$/), 2, 'HOLD')], ['another step', b => cell(b, at(b, /^ZQA\.US$/), 3, 'Sell half (25 shares); keep a stop at 15.00 on the rest (25 shares).')], ['another capture', b => cell(b, at(b, /^B\. HOLDINGS/), 1, 'B. HOLDINGS (2) - broker stops from the IBKR capture of 2026-11-02 08:55 Riyadh')], ['the page is gone', b => b.deleteSheet(b.getSheetByName(PLAN_))]];
  for (const [n, change] of cases) { const env = run(change); eq(env.mails.length, 0, n + ': held back'); eq(stateOf(env).at, '', n + ': no cooldown was used'); }
}

const twoApart = () => {   // a table, and the ways in which the plan's page is not of one mind with it
  const HOME = 'Sell all 9 sh at Tadawul.', BUY = 'Buy 222 sh, limit 33.30.', t10 = clone(FIX.top10); t10.seats[1][col(t10.seat_headers, 'Symbol')] = 'ZQD.US';
  const four = table([row(H1, 'HOLD', 'Hold; stop 14.00.', 174, '', 14), row(H2, 'SELL', SALE_, 50, '', 15), row('2222.SR', 'SELL', HOME, 9, '', 31), row('ZQD.US', 'BUY', BUY, 222, '33.30', 31.3, 27722)]);
  const apart = [['two times', b => cell(b, 3, 1, 'Built 2026-11-02 09:11 Riyadh')], ['one time twice', b => cell(b, 3, 1, 'Built 2026-11-02 09:00 Riyadh')], ['another run', b => cell(b, 2, 1, 'Built 2026-11-02 09:11 Riyadh \u00b7 today_action_plan 1.20.3')], ['two captures', b => cell(b, 3, 1, 'B. HOLDINGS (2) - broker stops from the IBKR capture of 2026-11-02 08:55 Riyadh')],
    ['another decision', b => cell(b, at(b, /^ZQA\.US$/), 2, 'HOLD')], ['another step', b => cell(b, at(b, /^ZQA\.US$/), 3, 'Sell half (25 shares).')], ['another step at home', b => cell(b, at(b, /^2222\.SR$/), 3, 'Hold; stop 30.00.')], ['another word behind the time', b => cell(b, 2, 1, 'Built 2026-11-02 09:00 RiyadhX \u00b7 today_action_plan 1.20.3 \u00b7 copied from Exit_Plan')], ['one more stock', b => cell(b, at(b, /^ZQD\.US$/) + 1, 1, 'ZQE.US')], ['no page', b => b.deleteSheet(b.getSheetByName(PLAN_))],
     // as many empty cells as before: a line under the last decision and three words less elsewhere; a second heading in the place of another one
     ['a line under the last', b => { const r = at(b, /^ZQD\.US$/) + 1; ['ZQA.US', 'HOLD', 'Hold; stop 15.00.'].forEach((v, c) => cell(b, r, c + 1, v)); const s = at(b, /^Step$/); [1, 2, 3].forEach(c => cell(b, s, c, '')); }],
     ['a second heading', b => { const r = at(b, /^ZQX\.US$/) - 1; cell(b, r, 2, 'Decision'); cell(b, r, 3, 'Do today'); cell(b, r + 1, 1, 'ZQA.US'); cell(b, r + 1, 2, 'HOLD'); }]];
  return { HOME, BUY, t10, four, apart };
};
/* C33 */
function checkApart(src) {
  // the two apart at a build: no decision at all, whatever is known of the broker, and on every market
  const { HOME, BUY, t10, four, apart } = twoApart();
  for (const [n, edit] of apart) for (const capture of /decision|home/.test(n) ? [clone(FIX.ibkr_capture), { ok: false, reason: 'none' }] : [{ ok: false, reason: 'none' }]) {
    const env = build(src, 'both', { final: four, fetch: dropped(), top10: t10, capture, edit }), all = words(env.text(PDV)).concat(words(env.text(T10)));
    eq(env.mails.length, 0, n + ': no e-mail'); for (const w of [SALE_, HOME, BUY]) ok(!all.some(x => x.indexOf(w) >= 0), n + ': ' + w); ok(!all.some(x => x === '222' || x === '27722') && all.some(x => /^\d\. Final decisions not available \(the page Today_Action_Plan /.test(x)), n + ': and it says so');
  }
}

/* C34 */
function checkAfter(src) {
  // the plan writes its page before its table: what a page shows of the decisions goes at once, words, sizes and colours, without a build
  const { HOME, BUY, t10, four, apart } = twoApart();
  const gone = build(src, 'both', { final: four, top10: t10 }); setCell(gone.book, TAB, 2, 4, 1); const ended = [PDV, T10].map(n => gone.page(n));
  for (const [n, edit] of apart.concat([['another capture', b => cell(b, at(b, /^B\. HOLDINGS/), 1, 'B. HOLDINGS (2) - broker stops from the IBKR capture of 2026-11-02 08:55 Riyadh')], ['a second list far below', b => { ['Symbol', 'Decision', 'Do today'].forEach((v, c) => cell(b, 601, c + 1, v)); ['ZQA.US', 'HOLD', 'Hold; stop 15.00.'].forEach((v, c) => cell(b, 602, c + 1, v)); }], ['one line far below', b => cell(b, 700, 1, 'ZQA.US')], ['a line at the end', b => { const r = b.getSheetByName(PLAN_).getLastRow() + 1; ['ZQA.US', 'HOLD', 'Hold; stop 15.00.'].forEach((v, c) => cell(b, r, c + 1, v)); }]])) {
    const env = build(src, 'both', { final: four, top10: t10 }); if (n === 'two times') ok([SALE_, HOME, BUY].every(w => words(env.page(PDV)).concat(words(env.page(T10))).some(x => x.indexOf(w) >= 0)), 'they are on show before'); edit(env.book);
    [PDV, T10].forEach((p, k) => deq(env.page(p), ended[k], n + ', after the build: ' + p));
  }
}

function checkLedger(src) {
  // the shares of the step are asked of the ledger on every market, with a capture or without; other shares: the step is not repeated, on neither page nor in the e-mail
  const HOME = 'Sell all 9 sh at Tadawul.', BUY = 'Buy 222 sh, limit 33.30.', HALF = 'Sell half of ZQA.US (25 shares) and keep a stop at 15.00 on the 25 shares that remain.', FIRST = 'VERIFY AT IBKR FIRST (', SHARES = 'VERIFY THE SHARES HELD FIRST (', NOTHING = { ok: false, reason: 'none' };
  const t10 = clone(FIX.top10); t10.seats[1][col(t10.seat_headers, 'Symbol')] = 'ZQD.US';
  const lots = (n, home, more) => { const l = atHome(home === undefined ? 9 : home), x = l.lots.find(y => y[0] === H2); x[6] = n; x[7] = 20 * n; (more || []).forEach(([sym, q]) => l.lots.push([sym, 'Invented More Corp', 'USD', 'Active', '2026-10-19', 30, q, 30 * q, 31, 3.75, 116 * q, 4 * q, 0, 4 * q, 0.0333, 14])); return l; };
  const plan = (h2, home) => table([row(H1, 'HOLD', 'Hold; stop 14.00.', 174, '', 14)].concat([h2 || row(H2, 'SELL', SALE_, 50, '', 15)], [home || row(HOME_, 'SELL', HOME, 9, '', 31), row('ZQD.US', 'BUY', BUY, 222, '33.30', 31.3, 27722)]));
  const view = (cap, o) => { const env = build(src, 'both', Object.assign({ final: plan(o.h2, o.home), fetch: dropped(), capture: cap, top10: t10 }, o)); return { env, all: words(env.text(PDV)).concat(words(env.text(T10))), mail: env.mails.map(m => m[0].subject + ' ' + m[0].body + ' ' + m[0].htmlBody).join(' ') }; };
  const line = (v, w) => v.all.filter(x => x.indexOf(w) >= 0), none = (v, w, n) => { ok(!line(v, w).length && v.mail.indexOf(w) < 0, n + ': not repeated: ' + (line(v, w)[0] || v.mail).slice(0, 300)); };
  for (const cap of [clone(FIX.ibkr_capture), NOTHING]) {
    const blind = cap === NOTHING, w = blind ? 'no capture' : 'a capture', at_ = (n, c) => (blind ? cap : c || atBroker(stopFor(Math.min(n, 50)), [['ZQA', n]]));
    { const v = view(cap, { ledger: lots(50) });   // the same shares: every step is there, the one at home with nothing before it
      for (const [step, n] of [[SALE_, 2], [HOME, 2], [BUY, 2]]) ok(line(v, step).length >= n, w + ', the same shares: ' + step + ' ' + line(v, step).length);
      ok(line(v, HOME).every(x => x.indexOf('VERIFY') < 0) && line(v, SALE_).every(x => (x.indexOf(FIRST) >= 0) === blind) && !line(v, SHARES).length, w + ': verified first only where the broker is not known'); ok(v.mail.indexOf(SALE_) > 0, w + ': the e-mail'); }
    { const v = view(at_(40), { ledger: lots(40) }); none(v, SALE_, w + ', forty of fifty'); ok(line(v, FIRST + 'the plan counted on 50 shares, and 40 are held').length >= 2 && v.mail.indexOf('the plan counted on 50 shares, and 40 are held') > 0, w + ': and it says why: ' + line(v, FIRST)[0]); ok(line(v, HOME).length >= 2, w + ': the others stay'); }
    for (const n of [40, 26]) none(view(at_(n), { h2: row(H2, 'SELL', HALF, 25, '', 15), ledger: lots(n) }), HALF, w + ', half of ' + n);
    ok(line(view(at_(50, stopFor(50)), { h2: row(H2, 'SELL', HALF, 25, '', 15), ledger: lots(50) }), HALF).length >= 2, w + ': half of fifty is half of fifty');
    { const ODD = 'Sell half of ZQA.US (24 shares) and keep a stop at 15.00 on the 25 shares that remain.', half = n => view(at_(n, atBroker(stopFor(49), [['ZQA', n]])), { h2: row(H2, 'SELL', ODD, 24, '', 15), ledger: lots(n) }); ok(line(half(49), ODD).length >= 2, w + ': 24 sold and 25 kept are 49'); none(half(48), ODD, w + ', half of 48'); }
    { const v = view(cap, { ledger: lots(50, 4) }); none(v, HOME, w + ', four of nine at home'); const said = line(v, SHARES + 'the plan counted on 9 shares, and 4 are held). The plan\'s step rests on other facts and is not repeated here'); ok(said.length >= 2 && !said.some(x => x.indexOf(FIRST) >= 0), w + ': the shares, not IBKR: ' + line(v, HOME_)[0]); ok(line(v, SALE_).length >= 2, w + ': the sale at IBKR stays'); }
    for (const [n, why] of [[4, 'the plan counted on 9 shares, and 4 are held'], [0, 'the plan counted on 9 shares, and 0 are held'], ['100x', 'the ledger has no readable number of shares of it']]) { const v = view(cap, { ledger: lots(50, n), home: row(HOME_, 'HOLD', 'Hold; stop 30.50.', 9, '', 30.5) }); ok(line(v, SHARES + why).length >= 1 && !line(v, 'Hold; stop 30.50.').length, w + ': a holding too'); const p = v.env.text(PDV), r = lineOf(p, /^2222\.SR$/).filter(k => /:1$/.test(k))[0].split(':')[0]; ok((blind ? /broker orders not read/ : /no broker stop \u2014 verify first/).test(p[r + ':12'].t) && !/place/.test(p[r + ':12'].t), w + ', its stop cell: ' + p[r + ':12'].t); const u = view(cap, { ledger: lots(50, 9, [['', 10]]), home: row(HOME_, 'HOLD', 'Hold; stop 30.50.', 9, '', 30.5) }).env.text(PDV), z = lineOf(u, /^2222\.SR$/).filter(k => /:1$/.test(k))[0].split(':')[0]; ok(!/place/.test(u[z + ':12'].t), w + ', beside a lot without a name: ' + u[z + ':12'].t); }
    for (const [sym, why, status] of [['ZQD', 'the ledger holds 10 shares of it already'], ['NYSE:ZQD', 'the ledger has a lot whose security is not to be told'], ['', 'the ledger has a lot whose security is not to be told'], ['ZQD.US', 'the ledger holds 10 shares of it already', 'active'], ['ZQD', 'the ledger holds 10 shares of it already', ' ACTIVE '], ['ZQD', 'the ledger has no readable number of shares of it', 'Open'], ['ZQD', 'the ledger has no readable number of shares of it', ''], [true, 'the ledger has a lot whose security is not to be told']]) { const l = lots(50, 9, [[sym, 10]]); if (status !== undefined) l.lots[l.lots.length - 1][3] = status; const v = view(cap, { ledger: l }); none(v, BUY, w + ', a purchase of ' + sym); ok(line(v, why).length >= 2 && !v.all.some(x => x === '222' || x === '27722'), w + ': ' + why); }
    // a purchase under a class of two letters: another spelling of it, which is matched to nothing, may be it
    for (const [mine, plans] of [['ZQD-AA', 'ZQD-AA.US'], ['ZQD/AA.US', 'ZQD-AA.US']]) { const t = plan(); t[4][0] = plans; const top = clone(t10); top.seats[1][col(top.seat_headers, 'Symbol')] = plans; const v = view(cap, { final: t, top10: top, ledger: lots(50, 9, [[mine, 10]]) }); none(v, BUY, w + ', ' + mine + ' is held'); ok(line(v, 'the ledger has a lot of ' + mine + ', which may be of it').length >= 1 && !v.all.some(x => x === '222' || x === '27722'), w + ': ' + mine); const free = view(cap, { final: t, top10: top, ledger: lots(50, 9, [[mine, 0]]) }); ok(line(free, BUY).length >= 1, w + ': none of ' + mine + ' is held'); }
    // what is known is the least that is held: no step for a whole position beside a lot that may be of it
    for (const [step, h2] of [[SALE_, null], [HALF, row(H2, 'SELL', HALF, 25, '', 15)], ['Hold; stop 15.00.', row(H2, 'HOLD', 'Hold; stop 15.00.', 50, '', 15)], ['Hold; place a stop at 15.00 for the 10 shares that have none.', row(H2, 'HOLD', 'Hold; place a stop at 15.00 for the 10 shares that have none.', 50, '', 15)]]) {
      const v = view(blind ? cap : atBroker(stopFor(50), [['ZQA', 50]]), { h2, ledger: lots(50, 9, [['', 10]]) }), p = v.env.text(PDV), r = lineOf(p, /^ZQA\.US$/).filter(k => /:1$/.test(k))[0].split(':')[0]; none(v, step, w + ', a lot without a name: ' + step); ok(line(v, 'the ledger has a lot whose security is not to be told').length >= 2, w + ': and it says so'); ok(!/in place/.test(p[r + ':12'].t), w + ': no cover is claimed: ' + p[r + ':12'].t); setCell(v.env.book, TAB, 2, 4, 1); ok(blind || /broker 15\.00 \u2014 the shares held are not certain in the ledger/.test(v.env.text(PDV)[r + ':12'].t), 'nor after the end: ' + v.env.text(PDV)[r + ':12'].t);
    }
    for (const text of ['fifty', '50x', '5,0', '50%', '(50)', '', '-50']) { const v = view(cap, { ledger: lots(text) }); none(v, SALE_, w + ', no number: ' + text); ok(line(v, 'the ledger has no readable number of shares of it').length >= 1, w + ': no number: ' + text); }
    for (const text of ['50', '50.0', ' 50 ']) ok(line(view(cap, { ledger: lots(text) }), SALE_).length >= 2, w + ': a number: ' + text);
    { const l = lots(50, 9, [[H2, 10]]); l.lots[l.lots.length - 1][3] = 'Inactive'; ok(line(view(cap, { ledger: l }), SALE_).length >= 2, w + ': a closed lot of it is none'); }
    { const l = lots(40, 9, [[H2, 10]]); l.lots[l.lots.length - 1][3] = 'active'; const v = view(cap, { ledger: l }); ok(!line(v, 'are held').length && line(v, SALE_).length >= 2, w + ': forty and ten in small letters are fifty'); }
    if (!blind) for (const [text, k] of [['100x', 40], ['100x', 50], ['5,0', 40], ['50%', 40]]) {   // forty and a lot that is no number: no sum of the two anywhere, before the end and after it
      const l = lots(40, 9, [[H2, 0]]); l.lots[l.lots.length - 1][6] = text; const v = view(atBroker(stopFor(k), [['ZQA', k]]), { ledger: l, h2: row(H2, 'HOLD', 'Hold; stop 15.00.', 40, '', 15) }), p = v.env.text(PDV), rows = lineOf(p, /^ZQA\.US$/).filter(x => /:1$/.test(x)).map(x => x.split(':')[0]); eq(rows.length, 2);
      for (const r of rows) { ok(/broker 15\.00 \u2014 the shares held are not certain in the ledger, verify first/.test(p[r + ':12'].t) && (p[r + ':15'].t.indexOf('VERIFY: working at the broker: a stop on ' + k + ' sh') === 0 || /^VERIFY at the broker: /.test(p[r + ':15'].t)), text + ': ' + p[r + ':12'].t + ' | ' + p[r + ':15'].t); ok(!/\b(140|90|40\.5)\b/.test(p[r + ':12'].t + p[r + ':15'].t) && ![3, 4, 5, 6, 7].some(c => ['100', '50'].includes(String((p[rows[1] + ':' + c] || { t: '' }).t))), text + ', the lot: ' + [3, 4, 5, 6, 7].map(c => JSON.stringify(p[rows[1] + ':' + c]))); }
      setCell(v.env.book, TAB, 2, 4, 1); const end = v.env.text(PDV); for (const r of rows) ok(/broker 15\.00 \u2014 the shares held are not certain in the ledger/.test(end[r + ':12'].t) && !/\b140\b|sh only/.test(end[r + ':12'].t), text + ', after the end: ' + end[r + ':12'].t);
    }
    if (!blind) for (const more of [[], [['', 10]], [['ZQA-AA', 10]]]) {   // forty that are known and a lot that may be of it: fifty under a stop are not too many
      const v = view(atBroker(stopFor(50), [['ZQA', more.length ? 50 : 40]]), { ledger: lots(40, 9, more), h2: row(H2, 'HOLD', 'Hold; stop 15.00.', more.length ? 50 : 40, '', 15) }), much = all => all.filter(x => /cover 50 shares, and 40 are held|the ledger 40|and 40 are held/.test(x)).length, least = more[0] && !more[0][0], was = much(v.all); ok(least ? was === 0 : was > 0, JSON.stringify(more) + ': ' + was); setCell(v.env.book, TAB, 2, 4, 1); const end = much(words(v.env.text(PDV))); ok(least ? end === 0 : end > 0, JSON.stringify(more) + ', after the end: ' + end);
    }
    if (!blind) for (const [text, sure] of [['10', true], ['100x', false]]) {   // this page's own rule, which stays as analysis, takes the broker's side for unknown there
      const l = lots(40, 9, [[H2, 0]]); l.lots[l.lots.length - 1][6] = text; const v = view(atBroker(stopFor(40), [['ZQA', 50]]), { ledger: l, h2: row(H2, 'HOLD', 'Hold; stop 15.00.', 50, '', 15), fetch: dropped(21) }); setCell(v.env.book, TAB, 2, 4, 1);
      const p = v.env.text(PDV), rows = lineOf(p, /^ZQA\.US$/).filter(x => /:1$/.test(x)).map(x => x.split(':')[0]); eq(/v2 rule: HOLD \u2014 broker orders unknown/.test(p[rows[0] + ':16'].t), !sure, text + ': ' + p[rows[0] + ':16'].t); eq(/v2 rule: RAISE STOP 15\.00/.test(p[rows[0] + ':16'].t), sure, text);
    }
    if (!blind) for (const [n, l] of [['no share', lots(0)], ['no share in two lots', (x => { x.lots.push([H2].concat(x.lots.find(y => y[0] === H2).slice(1))); return x; })(lots(0))]]) for (const at50 of [0, 50]) {   // a lot of no shares: whatever IBKR lists, no stop stands for it
      const v = view(atBroker(stopFor(50), at50 ? [['ZQA', 50]] : []), { ledger: l, h2: row(H2, 'HOLD', 'Hold; stop 15.00.', 50, '', 15) }), p = v.env.text(PDV), r = lineOf(p, /^ZQA\.US$/).filter(k => /:1$/.test(k))[0].split(':')[0]; ok(/broker 15\.00 \u2014 the ledger holds no shares of it, verify first/.test(p[r + ':12'].t), n + ': ' + p[r + ':12'].t); ok(/^VERIFY: working at the broker: a stop on 50 sh.*; the ledger holds no shares of it$/.test(p[r + ':15'].t), n + ', the order status: ' + p[r + ':15'].t); none(v, 'Hold; stop 15.00.', n);
      setCell(v.env.book, TAB, 2, 4, 1); ok(/broker 15\.00 \u2014 the ledger holds no shares of it/.test(v.env.text(PDV)[r + ':12'].t), n + ', after the end');
    }
    if (!blind) for (const [status, says] of [['active', /broker 15\.00 on 40 of 50 sh only/], ['Active', /broker 15\.00 on 40 of 50 sh only/], ['Inactive', /broker 15\.00 \u2014 in place/], ['Open', /broker 15\.00 \u2014 the shares held are not certain in the ledger, verify first/]]) {   // the stop cell counts the same lots
      const l = lots(40, 9, [[H2, 10]]); l.lots[l.lots.length - 1][3] = status; const n = status === 'Inactive' ? 40 : 50, v = view(atBroker(stopFor(40), [['ZQA', n]]), { ledger: l, h2: row(H2, 'HOLD', n === 40 ? 'Hold; stop 15.00.' : 'Hold; place a stop at 15.00 for the 10 shares that have none.', n, '', 15) }), p = v.env.text(PDV), r = lineOf(p, /^ZQA\.US$/).filter(k => /:1$/.test(k))[0].split(':')[0];
      ok(says.test(p[r + ':12'].t), 'forty covered, ten more under ' + status + ': ' + p[r + ':12'].t); eq(lineOf(p, /^ZQA\.US$/).filter(k => /:1$/.test(k)).length, /active$/i.test(status) && status !== 'Inactive' ? 2 : 1, 'a lot that counts is listed: ' + status);
      setCell(v.env.book, TAB, 2, 4, 1); const end = v.env.text(PDV)[r + ':12'].t; ok(status === 'Inactive' ? !/of 50|not certain/.test(end) : (status === 'Open' ? /not certain in the ledger/ : /on 40 of 50 sh only/).test(end), 'and after the end: ' + end);
    }
    for (const [n, edit] of [['no ledger', b => b.deleteSheet(b.getSheetByName('_Portfolio_CostBasis'))], ['no heading of the shares', b => setCell(b, '_Portfolio_CostBasis', 4, 7, 'Units')], ['no table', b => setCell(b, '_Portfolio_CostBasis', 4, 1, 'Ticker')], ['the shares twice', b => setCell(b, '_Portfolio_CostBasis', 4, 30, ' shares ')], ['small letters', b => setCell(b, '_Portfolio_CostBasis', 4, 7, 'shares')], ['another column', b => setCell(b, '_Portfolio_CostBasis', 4, 2, 'Symbol')], ['the table twice', b => { ['Symbol', 'Name', 'Ccy', 'Status', 'Buy Date', 'Buy Price', 'Shares'].forEach((v, c) => setCell(b, '_Portfolio_CostBasis', 90, c + 1, v)); }]]) { const v = view(cap, { ledger: lots(50), edit }); for (const step of [SALE_, HOME, BUY]) none(v, step, w + ', ' + n); ok(line(v, 'the ledger is not to be read here').length >= 3, w + ', ' + n + ': and it says so'); if (n === 'the shares twice') { const p = v.env.text(PDV), r = lineOf(p, /^ZQA\.US$/).filter(k => /:1$/.test(k))[0].split(':')[0]; ok(![3, 4, 5, 6, 7].some(c => String((p[r + ':' + c] || { t: '' }).t) === '50'), n + ': no number of shares is listed'); } }
  }
  { const c = makeEnv(src, { final: plan() }).ctx, sold = { decision: 'SELL', todo: 'Sold at IBKR today: record the sale in the ledger.', order: 'SOLD at IBKR today (position 0)' };   // sold today: the ledger still has it, has none, or has no number for it
    eq(c.dp2LedgerClash_(sold, { 'ZQA.US': 50, '': null }, 'ZQA.US'), ''); ok(/the ledger holds none$/.test(c.dp2LedgerClash_(sold, {}, 'ZQA.US'))); eq(c.dp2LedgerClash_(sold, { 'ZQA.US': null }, 'ZQA.US'), 'the ledger has no readable number of shares of it'); }
  // the last look before the e-mail asks it again, whatever is known of the broker
  const ask = (b, sym, c, v) => { const sh = b.getSheetByName('_Portfolio_CostBasis'); for (let r = 5; r <= sh.getLastRow(); r++) if (val(sh, r, 1) === sym) setCell(b, '_Portfolio_CostBasis', r, c, v); };
  for (const cap of [clone(FIX.ibkr_capture), NOTHING]) for (const [n, change] of [['forty now', b => ask(b, H2, 7, 40)], ['sold now', b => ask(b, H2, 4, 'Closed')], ['no number now', b => ask(b, H2, 7, 'x')], ['a letter behind it now', b => ask(b, H2, 7, '50x')], ['one more lot now', b => [H2, '', '', 'active', '2026-11-02', 20, 10].forEach((v, c) => setCell(b, '_Portfolio_CostBasis', 90, c + 1, v))], ['four at home now', b => ask(b, HOME_, 7, 4)], ['no ledger now', b => b.deleteSheet(b.getSheetByName('_Portfolio_CostBasis'))]]) {
    const run = f => build(src, 'pd', { final: plan(), fetch: dropped(), capture: cap, ledger: lots(50), onLock: f }); eq(run().mails.length, 1, 'the ledger stands'); const env = run(change); eq(env.mails.length, 0, n + ': held back'); eq(stateOf(env).at, '', n + ': no cooldown was used');
  }
}

const CHECKS = [['C1', checkOff], ['C2', checkStanding], ['C3', checkEnds], ['C3b', checkElsewhere], ['C4', checkReported], ['C5', checkWrites], ['C5b', checkCut], ['C6', checkInvalid], ['C7', checkNumbers], ['C8', checkMail], ['C9', checkQuiet], ['C10', checkPure],
  ['C12', checkHeadings], ['C13', checkInstruction], ['C14', checkSpelling], ['C15', checkLastLook], ['C16', checkStopCell], ['C17', checkBuiltWithout], ['C18', checkOnce], ['C19', checkCover], ['C20', checkProven], ['C21', checkBroker], ['C22', checkTicketSeat], ['C23', checkProof], ['C24', checkVerify], ['C25', checkEnvelope], ['C26', checkExcess], ['C27', checkSameEvidence], ['C28', checkLastBook], ['C29', checkSold], ['C30', checkHardFirst], ['C31', checkPurchase], ['C32', checkLastPage], ['C33', checkApart], ['C34', checkAfter], ['C35', checkLedger]];

/* the pages as another program reads them (values only), for tests/test_dp2_v14180_feed_guard.py: DP2_PAGES=1 */
if (process.env.DP2_PAGES) {
  const grid = sh => Array.from({ length: Math.min(200, sh.getLastRow()) }, (_, r) => Array.from({ length: 16 }, (__, c) => { const v = shown(sh, r + 1, c + 1); return typeof v === 'string' && /SPARKLINE\(/.test(v) ? '' : String(v); }));
  const env = build(NEW, 'both', { final: tableB().map((r, i) => (i === 2 ? row(H2, 'HOLD', 'Hold; stop 14.13.', 6312, '', 14.13) : r)), fetch: dropped() });
  const both = () => ({ pd: grid(env.sheet(PDV)), t10: grid(env.sheet(T10)) }), standing = both();
  setCell(env.book, TAB, 2, 4, 1);
  const ended = both(), tickets = [];
  for (const [plan, a, b] of [['ZQD.US', 'ZQD.US', 'ZQD'], ['ZQD.US', 'ZQD', 'ZQD.US'], ['ZQD', 'ZQD.US', 'ZQD'], ['ZQD.US', 'ZQD.US', 'ZQD.US'], ['ZQD.US', 'ZQD', 'ZQD'], ['ZQD.US', 'ZQD', null], ['ZQD.US', null, 'zqd'], ['ZQD-B.US', 'ZQD/B', 'ZQD-B'], ['ZQD/B', 'ZQD-B.US', null]]) {
    const t = clone(FIX.top10), c = col(t.seat_headers, 'Symbol'); if (a) t.seats[1][c] = a; if (b) t.seats[2][c] = b;
    const e = build(NEW, 't10', { final: table([row(H1, 'HOLD', 'Hold; stop 14.00.', 174, '', 14), row(H2, 'HOLD', 'Hold; stop 18.00.', 50, '', 18), row(plan, 'BUY', 'Buy 222 sh, limit 33.30.', 222, '33.30', 31.3, 27722)]), top10: t });
    const now = grid(e.sheet(T10)); e.book.clock.ms = NOON + 1000; tickets.push({ plan, listed: [a, b], standing: now, ended: grid(e.sheet(T10)) });
  }
  const out = Buffer.from(JSON.stringify({ standing, ended, hold: [H1, H2], buy: S2, seats: [S1, S2], tickets }) + '\n');
  for (let at = 0; at < out.length;) at += fs.writeSync(1, out, at);   // whole, before the exit: a pipe holds 64 kB
  process.exit(0);
}

const NAMES = {
  C1: 'golden negative: DP2_FINAL = off is the 1.4.17 page cell for cell, with file 31 or without it', C2: 'while the table stands the pages show what 1.4.17 wrote',
  C3: 'thirteen ways in which the decisions end: two builds of opposite decisions show one page, no word, number or colour of the plan', C3b: 'the chart data, the exit state and the layout carry no decision either',
  C4: 'the reviewer\'s cases: a rewritten cost, a SELL that comes in after the build', C5: 'every literal of the plan is written inside its guard; the grey rule stands before the first words', C5b: 'a build cut at any write',
  C6: 'no table, no file 31, an older one, a foreign check tab, eight kinds of invalid tables: no decision, and the reason', C7: 'numbers with a thousands comma; no number out of 5,2', C8: 'the SELL e-mail: held back without using the cooldown when the table is not the build\'s any more',
  C9: 'the plan asks for nothing: said once, guarded; a holding without a row is named', C10: 'the pure helpers',
  C12: 'a heading twice: no decision, not another one', C13: 'an order without its instruction; the e-mail has the plan\'s words or none', C14: 'one security under two spellings; a class share is another; an unmatched step is shown',
  C15: 'the last look before the e-mail, nine ways', C16: 'the stop cell falls back to the same words for every holding', C17: 'a page built without the decisions reads as one whose decisions have ended',
  C18: 'one security in several rows: one instruction, one ticket', C19: 'one protective stop covers its shares once', C20: 'a decision goes to a proven identity only; no step is left out in silence',
  C21: 'the broker\'s orders by a proven name; a doubtful one asks to verify', C22: 'the one ticket on the last seat, under the plan\'s spelling',
  C23: 'only a row that proves a working sale covers shares; one order in two rows is one order', C24: 'verification stands before the plan\'s step on every surface, the e-mail too',
  C25: 'the broker\'s side is known from a whole, dated and recent capture alone', C26: 'only the plan\'s plain words are quiet; stops, sale limits and shares that do not add up are verified first',
  C27: 'a step is repeated only beside the capture, the shares and the stops that it was decided on', C28: 'the last look asks the broker\'s side too, by the whole capture and its age',
  C29: 'a position sold today: only while it is closed there, with the orders that the plan names', C30: 'what contradicts a step comes before what is in doubt: the position, the old stop, the sale limits',
  C31: 'a purchase stands beside its own order and stop alone, and under the very letters of its name', C32: 'the last look asks the plan\'s own page too',
  C33: 'table and page of the plan apart: no decision at all, with a capture or without, on every market', C34: 'the plan\'s page changes after a build: words, sizes and colours go at once',
  C35: 'the shares of the step are those of the ledger: with a capture or without, at IBKR and at home, at the build and at the last look'
};
function battery(label) { test(label + 'C0 oracle: the v1.4.17 file + 94 hunks; versions; functions; ES5 / ASCII', checkOracle); for (const [n, f] of CHECKS) test(label + n + ' ' + NAMES[n], () => f(NEW)); }
const digest = () => sha256(JSON.stringify([tableA(), tableB()].map(t => { const e = build(NEW, 'both', { final: t }); return [PDV, T10, CHECK].map(n => e.sheet(n)._state().cells); })));
const d0 = digest();
battery('');
test('the pages are the same in a second run', () => eq(digest(), d0, 'two runs, one digest'));

const by = {}; for (const [n, f] of CHECKS) by[n] = f;
const MUTANTS = [   // [what is wrong, the sites, the checks that must see it (any one)]
  ['the chip without a guard', [["dp2FinT_(fin, today.chip, 'DECISION UNAVAILABLE')", 'today.chip']], ['C5']],
  ['the lines of TODAY\'S DECISIONS without a guard', [['dp2FinT_(fin, today.lines[td].t)', 'today.lines[td].t']], ['C5']],
  ['a seat\'s status without a guard', [["stability = dp2FinT_(fin, tfc.text.replace(' \\u00b7 v2 rule: ', ' \\u00b7 seat: '), tfc.off.replace(' \\u00b7 v2 rule: ', ' \\u00b7 seat: '));", "stability = tfc.text.replace(' \\u00b7 v2 rule: ', ' \\u00b7 seat: ');"]], ['C5']],
  ['Alloc SAR without a guard', [["dp2FinN_(fin, allocSar, isPlan ? '\\u2014' : '')", 'allocSar']], ['C5']],
  ['Buy qty without a guard', [["dp2FinN_(fin, shares, isPlan ? '\\u2014' : '')", 'shares']], ['C5']],
  ['an empty cell that tells the buy from the dashes', [["dp2FinN_(fin, allocSar, isPlan ? '\\u2014' : '')", 'dp2FinN_(fin, allocSar)']], ['C3']],
  ['Risk SAR without a guard', [["dp2FinN_(fin, riskSar, '\\u2014')", 'riskSar']], ['C3']],
  ['the gain without a guard', [["dp2FinN_(fin, gain3, '\\u2014')", 'gain3']], ['C3']],
  ['the flag of an order without a guard', [["fFlag ? dp2FinT_(fin, fText, flags.join(' \\u00b7 ')) : fText", 'fText']], ['C5']],
  ['the engine tile without a guard', [["dp2FinT_(fin, tiles[tf].sub, 'research sizing \\u00b7 DECISION UNAVAILABLE')", 'tiles[tf].sub']], ['C5']],
  ['the last column of ALL QUALIFIED without a guard', [["dp2FinT_(fin, 'FINAL: ' + (pickPl.rows", "dp2Str_('FINAL: ' + (pickPl.rows"]], ['C5']],
  ['the Exit signal without a guard', [['decision = dp2FinT_(fin, fc.text, fc.off);', 'decision = fc.text;']], ['C5']],
  ['the stop of record without a guard', [['dynTxt = !dp2FinLive_(fin) ? DP2_FIN_OFF', 'dynTxt = true ? (fc.row && fc.row.stop ? dp2Fmt_(fc.row.stop, 2) + \' stop of record\' : ownStop) : !dp2FinLive_(fin) ? DP2_FIN_OFF']], ['C5']],
  ['the plan\'s actions without a guard', [['acted[posOf(l.symbol)] = true; fAct.fin = true; actions.push(fAct);', 'acted[posOf(l.symbol)] = true; actions.push(fAct);']], ['C5']],
  ['"asks for no action" without a guard', [['actions.push({ p: 2, fin: true, quiet: true, t: dp2FinQuiet_(', 'actions.push({ p: 2, t: dp2FinQuiet_('], ['!actions.some(function (a) { return a.fin; })', '!actions.some(function (a) { return a.fin || /SELL|raise/.test(a.t); })']], ['C4']],
  ['no line when nothing is asked', [['if (dp2FinLive_(fin) && !actions.some(function (a) { return a.fin; }))', 'if (false)']], ['C9']],
  ['a holding without a row is not named', [["(miss.length ? ' It has no decision for ' + miss.join(', ') + '.' : '')", "''"]], ['C9']],
  ['the open sales without a guard', [["dp2FinT_(fin, (function () { var n = [];", "dp2FinT_(null, (function () { var n = [];"]], ['C4']],
  ['no grey rule', [["  sh.setConditionalFormatRules([SpreadsheetApp.newConditionalFormatRule().whenFormulaSatisfied('=ISNUMBER(", "  if (false) sh.setConditionalFormatRules([SpreadsheetApp.newConditionalFormatRule().whenFormulaSatisfied('=ISNUMBER("]], ['C5']],
  ['no rule for the colours that speak alone', [['  if (!dp2FinLive_(fin) || !ranges.length) return;', '  return;']], ['C3']],
  ['the risk cell keeps its colour', [['{ dp2FinInk_(sh, fin, [sh.getRange(srr, 10)]); sh.getRange(srr, 10)', '{ sh.getRange(srr, 10)']], ['C3']],
  ['the qualified names keep their colour', [['dp2FinInk_(sh, fin, [dp2Range_(sh, qTop + 1 + i, 1, 3)]);', '']], ['C3']],
  ['the qualified names are painted before their rule', [['    dp2FinInk_(sh, fin, [dp2Range_(sh, qTop + 1 + i, 1, 3)]);', '    dp2Range_(sh, qTop + 1 + i, 1, 3).setFontColor(DP2C.green); for (var zz = 0; zz < 70; zz++) sh.getRange(qTop + 1 + i, 4).setFontSize(9); dp2FinInk_(sh, fin, [dp2Range_(sh, qTop + 1 + i, 1, 3)]);']], ['C5b']],
  ['the rule leaves another colour than the plain one', [[".whenFormulaSatisfied('=' + fin.rule).setFontColor(DP2C.ink);", ".whenFormulaSatisfied('=' + fin.rule).setFontColor(DP2C.ink2);"]], ['C3']],
  ['file 31\'s verdict is not asked', [['if (src.feed.ok !== true || !guards || !guards.cell || !guards.rule || !id) {', 'if (!guards && false) {']], ['C6']],
  ['no guard from file 31, decisions all the same', [['if (src.feed.ok !== true || !guards || !guards.cell || !guards.rule || !id) {', 'if (src.feed.ok !== true) {']], ['C10']],
  ['the numbers by the loose rule', [["n = typeof fdcNum_ === 'function' ? fdcNum_(v) : dp2Num_(v);", 'n = dp2Num_(v);']], ['C7']],
  ['an older file 31 is taken', [["typeof fdcGuards_ !== 'function' || ", '']], ['C6']],
  ['the e-mail asks nothing before it goes', [["if (fin && fin.on && !dp2FinStill_(fin)) throw", 'if (false) throw']], ['C8']],
  ['the last look: the table need not be the same', [[' || fdcId_(fdcCopy_(src.vals, src.feed)) !== fin.id || !sh', ' || !sh']], ['C15', 'C8', 'C10']],
  ['the last look: the check tab may be anybody\'s', [[' || !fdcOwnTab_(sh)) return false;', ') return false;']], ['C15']],
  ['the last look: WITHHELD is not read', [["if (tab[0][0] !== 'CURRENT' || tab[1][0]", 'if (tab[1][0]'], [" || sh.getRange(2, 1).getFormula() !== fdcCheckFormula_(src.feed)) return false;", ') return false;']], ['C15']],
  ['the last look: the copy may be another one', [["|| tab[1][0] !== fin.id || sh", '|| sh']], ['C15']],
  ['the last look: a CURRENT typed by hand will do', [[" || sh.getRange(2, 1).getFormula() !== fdcCheckFormula_(src.feed)) return false;", ') return false;']], ['C15']],
  ['the last look: no clock after the reads', [['return now < src.feed.untilMs && ', 'return ']], ['C15']],
  ['the build does not hand its table to the e-mail', [['alertRes = dp2ExitAlerts_(exitItems, fx, fin);', 'alertRes = dp2ExitAlerts_(exitItems, fx);']], ['C8']],
  ['the last heading of a name wins', [["if (col.hasOwnProperty(k)) return no('the heading ' + k + ' stands twice in ' + DP2_FINAL_SHEET);", '']], ['C12']],
  ['an order without its words', [["if ((dec === 'BUY' || dec === 'SELL') && !todo) return", 'if (false) return']], ['C13']],
  ['the e-mail falls back to this page\'s own order', [['if (it.finalOn || it.finalTodo) {', 'if (it.finalTodo) {']], ['C13']],
  ['the decision by the spelling', [["var hit = fin.ok ? dp2FinRow_(fin, sym) : null, r = hit ? hit.row : null;", "var r = fin.ok ? (fin.rows[dp2Str_(sym).trim().toUpperCase()] || null) : null;"]], ['C14']],
  ['the seats by the spelling', [["s = dp2SecKey_(seats[i]['Symbol']); if (s) seated[s] = true;", "s = dp2Str_(seats[i]['Symbol']).trim().toUpperCase(); if (s) seated[s] = true;"], ["seated.hasOwnProperty(s)) continue;", 'seated.hasOwnProperty(k)) continue;']], ['C14']],
  ['the places by the spelling', [["if (!q.hasOwnProperty(s)) { out.by[k]", 'if (!q.hasOwnProperty(k)) { out.by[k]']], ['C14']],
  ['every class share is the common one', [['(-[A-Z])?\\.US$/.test(k) ? k : s);', '(-[A-Z])?\\.US$/.test(k) ? k.replace(/-[A-Z]\\.US$/, ".US") : s);']], ['C14', 'C20']],
  ['a possible double is taken for the same security', [["return !k ? '' : (k === s || /^[A-Z][A-Z0-9]{0,4}(-[A-Z])?\\.US$/.test(k) ? k : s);", 'return k;']], ['C20']],
  ['an instruction for each spelling', [['if (fAct && !acted[posOf(l.symbol)]) {', 'if (fAct) {']], ['C18']],
  ['the instruction for each lot in the e-mail', [['if (items[i].finalOn && told[pos]) L.action', 'if (false) L.action']], ['C18']],
  ['the ticket on every seat', [["tfr.decision === 'BUY' && lastSeat[dp2SecKey_(sym)] !== i) {", "tfr.decision === 'BUY' && false) {"]], ['C18']],
  ['the ticket on every seat of another spelling', [["lastSeat[dp2SecKey_(seats[i]['Symbol'])] = i;", "lastSeat[dp2Str_(seats[i]['Symbol'])] = i;"], ["lastSeat[dp2SecKey_(sym)] !== i", 'lastSeat[sym] !== i']], ['C18']],
  ['half a ticket', [['&& !(tfr.qty > 0 && tfr.cost > 0)) {', '&& false) {']], ['C22', 'C7']],
  ['the seat under the page\'s own spelling', [['if (tfc.sym) called = tfc.sym;', '']], ['C18', 'C22']],
  ['the broker\'s first word is the name', [['r.key = d ? dp2BrokerKey_(d[2]) : \'\';', "r.key = d ? dp2BrokerKey_(d[2].split(/[ .\\-\\/]/)[0]) : '';"]], ['C21']],
  ['a doubtful order is no order', [['    else { unsure.push(!mine ?', '    else if (false) { unsure.push(!mine ?']], ['C21']],
  ['a finished order is a doubt', [['else if (r.over || r.side === \'BUY\'', 'else if (r.side === \'BUY\'']], ['C21', 'C23']],
  ['a purchase is a doubt', [['else if (r.over || r.side === \'BUY\'', 'else if (r.over']], ['C21', 'C24']],
  ['an order of another class is a doubt', [['(r.key && !mine && (us || root(r.key) !== root(sym)))', '(r.key && !mine && root(r.key) !== root(sym))']], ['C21']],
  ['London\'s order is nobody\'s', [['(r.key && !mine && (us || root(r.key) !== root(sym)))', '(r.key && !mine)']], ['C21']],
  ['any status works', [["var why = /^(NEW|SUBMITTED|PRESUBMITTED|WORKING|PARTIALLYFILLED|REPLACED)$/.test(st) ? '' :", "var why = true ? '' :"]], ['C23']],
  ['a status that contains a working word works', [['/^(NEW|SUBMITTED|PRESUBMITTED|WORKING|PARTIALLYFILLED|REPLACED)$/.test(st)', '/(NEW|SUBMITTED|PRESUBMITTED|WORKING|PARTIALLYFILLED|REPLACED)/.test(st)']], ['C23']],
  ['the size for what is left', [["if (tot === null || rem === null || cum === null || !said || !(rem === undefined ? left > 0 : rem > 0)) why = why || 'its remaining shares are not stated';", 'if (false) why = why;'], ['else r.qty = rem === undefined ? left : rem;', 'else r.qty = rem || tot;']], ['C23']],
  ['shares that contradict each other', [["else if ((left !== undefined && left < 0) || rem > (left !== undefined ? left : tot) || [tot, rem, left].indexOf(said) < 0) why =", 'else if (false) why =']], ['C23']],
  ['the count of the text is not asked', [[' || [tot, rem, left].indexOf(said) < 0) why = why', ') why = why']], ['C23']],
  ['a second kind is passed over', [["if (kinds.length === 1 && kinds[0] !== '?') r.type = kinds[0];", "r.type = kinds.filter(function (x) { return x !== '?'; })[0] || '';"]], ['C23']],
  ['words that are no term are passed over', [["(w.length && !/^(GTC|GOOD[ -]TILL?[ -]CANCELL?ED)$/.test(w.join(' ')))", 'false']], ['C23']],
  ['the first trigger counts', [['var one = function (list) { return list.length > 0 && list[0] > 0 && list.every(function (x) { return x === list[0]; }); };', 'var one = function (list) { return list.length > 0; };']], ['C23']],
  ['a stop with a limit', [["r.type === 'STOP' ? !one(stops) || limits.length :", "r.type === 'STOP' ? !one(stops) :"]], ['C23']],
  ['the time in force is not asked', [["return why || (a.gtc || b.gtc ? '' :", "return why || (true ? '' :"]], ['C23']],
  ['a purchase without the verification', [['if (step.doubt) why +=', "if (step.doubt && r.decision !== 'BUY') why +="]], ['C24']],
  ['a purchase of what is there already', [["else if (br.there) out.clash =", 'else if (false) out.clash =']], ['C27']],
  ['the shares at IBKR are not asked', [['if (us && held > 0 && ib.there && !(Math.abs(there - held) <= 1e-6)) doubt.push(', 'if (false) doubt.push(']], ['C26']],
  ['a sale limit that has come in, or gone, is passed over', [['if (!hold && !dp2SameSales_(told, now)) return say(', 'if (false) return say(']], ['C26', 'C30']],
  ['a target beside a hold is another fact', [['if (!hold && !dp2SameSales_(told, now)) return say(', 'if (!dp2SameSales_(told, now)) return say(']], ['C26']],
  ['the orders in doubt are not compared with the words', [['if (!dp2SameSales_(told, br.unsure)) return say(', 'if (false) return say(']], ['C30']],
  ['an order that is gone is not missed', [['return told.length >= must.length && told.length <= rows.length && must.every(', 'return told.length >= must.length && must.every(']], ['C29', 'C30']],
  ['an order that has come in is not seen', [['return told.length >= must.length && told.length <= rows.length && must.every(', 'return told.length <= rows.length && must.slice(0, told.length).every(']], ['C29', 'C30']],
  ['an order that names another share is another fact', [['return told.length >= must.length && told.length <= rows.length &&', 'return told.length === rows.length &&']], ['C30']],
  ['a purchase under its very letters is only a doubt', [['return (o.key || o.name) === key; })', 'return o.key === key; })']], ['C31']],
  ['another price or size of a sell order will do', [['if (i >= 0) left.splice(i, 1); return i >= 0; });', 'return true; });']], ['C29']],
  ['another capture than the plan\'s will do', [['if (fin.plan !== mine) other =', 'if (false) other =']], ['C27']],
  ['the plan\'s page of another run will do', [['if (built.length !== 1 || built[0][1] !== at) return no(', 'if (built.length !== 1) return no(']], ['C33']],
  ['two times of the plan\'s page will do', [['if (built.length !== 1 || built[0][1] !== at) return no(', 'if (built[0][1] !== at) return no(']], ['C33']],
  ['the page may name two captures', [['if (head.length !== 1 || saw.length !== 1 || saw[0][1] === null ||', 'if (head.length !== 1 || saw[0][1] === null ||']], ['C33']],
  ['the decisions of the plan\'s page are not compared', [["for (r = 0; r <= copy.length; r++) for (c = 0; c < 3; c++) if (", 'for (r = copy.length; r <= copy.length; r++) for (c = 0; c < 3; c++) if (']], ['C33']],
  ['one more decision on the plan\'s page is passed over', [["for (r = 0; r <= copy.length; r++) for", 'for (r = 0; r < copy.length; r++) for']], ['C33']],
  ['the position of a step is not asked', [["return Math.abs(whole - own.n) <= 1e-6 ? ''", "return true ? ''"], ['if (br.there !== undefined && !(br.there !== null && Math.abs(whole - br.there) <= 1e-6)) return say(', 'if (false) return say(']], ['C26']],
  ['the shares at IBKR are only a doubt', [['if (br.there !== undefined && !(br.there !== null && Math.abs(whole - br.there) <= 1e-6)) return say(', 'if (false) return say(']], ['C26']],
  ['what remains of a half sale is not asked', [["(rest ? r.qty + Number(rest[1].replace(/,/g, '')) : null)", '2 * r.qty']], ['C35']],
  ['a step whose position is not named stands', [["if (whole === null) return 'the plan names no position", "if (false) return 'the plan names no position"]], ['C29']],
  ['the stops that the plan has read are not compared', [["if (!same) return say(", 'if (false) return say(']], ['C27']],
  ['their price is not compared', [['br.stop !== null && Math.abs(num(m[1]) - br.stop) <= 0.00501 && Math.abs(num(m[2])', 'Math.abs(num(m[2])']], ['C30']],
  ['their shares are not compared', [['<= 0.00501 && Math.abs(num(m[2]) - br.stopQty) <= 0.5 :', '<= 0.00501 :']], ['C27']],
  ['a hold without its stop is quiet', [['if (br.stopQty < held - 1e-6) out.doubt =', 'if (false) out.doubt =']], ['C26']],
  ['a hold far above its stop is quiet', [['else if (br.stop !== null && br.stop < r.stop * 0.99) out.doubt =', 'else if (false) out.doubt =']], ['C26']],
  ['what contradicts a step comes after what is in doubt', [["  if (/^SOLD at IBKR today \\(position 0\\)/.test(order)) {", "  if (br.doubt) return out;\n  if (/^SOLD at IBKR today \\(position 0\\)/.test(order)) {"]], ['C29']],
  ['a step behind the warning although the facts are others', [['var gone = (home ? \'\' : other) || moved || step.clash;', 'var gone = (home ? \'\' : other) || moved;']], ['C29']],
  ['its size stays', [["if (gone) { c.qty = null; c.cost = null; c.limit = ''; }", '']], ['C31']],
  ['a sold position is not looked up', [['if (!(br.there === 0 && br.closed)) return say(', 'if (false) return say(']], ['C29']],
  ['a sold position needs no capture here', [["else if (/^SOLD at IBKR today/.test(r.order || '')) step.clash =", 'else if (false) step.clash =']], ['C29']],
  ['a position that is not listed is closed', [['if (!(br.there === 0 && br.closed)) return say(', 'if (br.there !== 0) return say(']], ['C29']],
  ['zero shares are a sale of today', [['if (key && n === 0 && Math.abs(dp2Amount_(p.daily_pnl) || 0) > 0.005) ib.closed[key] = true;', 'if (key && n === 0) ib.closed[key] = true;']], ['C29']],
  ['the orders on a sold position are not compared', [["if (dp2SameSales_(dp2SaleWords_(order, ''), br.live) && dp2SameSales_(dp2SaleWords_(order, '?'), br.unsure)) return out;", 'return out;']], ['C29']],
  ['an order in doubt stands for the one to be cancelled', [["if (dp2SameSales_(dp2SaleWords_(order, ''), br.live) && dp2SameSales_(dp2SaleWords_(order, '?'), br.unsure)) return out;", "if (dp2SaleWords_(order, '').length <= br.live.length + br.unsure.length) return out;"]], ['C29']],
  ['a line beside a zero is not asked of a sold position', [["if (br.odd.length) return say('the plan has it sold", "if (false) return say('the plan has it sold"]], ['C29']],
  ['a zero hides the line beside it', [["return n ? n !== key && root(n) === root(key) : !(listed && there > 0); });", 'return !listed && (n ? n !== key && root(n) === root(key) : true); });']], ['C29']],
  ['a position under its exchange is another share', [["return (m && dp2BrokerKey_(m[1] || m[2])) || dp2BrokerKey_(name);", 'return dp2BrokerKey_(name);'], ["return n ? n !== key && root(n) === root(key) : !(listed && there > 0); });", 'return !listed && (n ? n !== key && root(n) === root(key) : true); });']], ['C31']],
  ['a sale that the ledger has already is asked again', [["return own.n > 0 ? '' : 'the plan has it sold", "return true ? '' : 'the plan has it sold"]], ['C29']],
  ['the working purchase is not looked up', [['else if (!near(qty, num(w[2])) ||', 'else if (false ||']], ['C31']],
  ['how many purchases work is not asked', [['(w[1] && buys.length !== Number(w[1])) ||', '']], ['C31']],
  ['a cut below what is sold', [["if (!said && (w[4] || w[5]) && most > num(w[4] || w[5]) + 1e-6) said =", 'if (false) said =']], ['C31']],
  ['the doubts beside a purchase are not compared', [["if (!said && !dp2SameSales_(dp2SaleWords_(t, '?'), br.unsure)) said =", 'if (false) said =']], ['C31']],
  ['a stop for more than is bought is its stop', [['said = near(br.stopQty, qty) && br.stop !== null', 'said = br.stopQty >= qty - 0.5 && br.stop !== null']], ['C31']],
  ['its price is not compared', [['!buys.every(function (o) { return Math.abs(o.price - num(w[3])) <= 0.00501; }) ||', '']], ['C31']],
  ['its stop is not compared with the words', [["    if (said) out.clash = 'the plan\\'s words on '", "    if (false) out.clash = 'the plan\\'s words on '"]], ['C31']],
  ['the price of its stop is not compared', [['&& br.stop !== null && Math.abs(br.stop - num(m[1])) <= 0.00501 ?', '?']], ['C31']],
  ['a purchase already there is bought again', [["else if (!w) { if (mine.length) out.clash =", 'else if (!w) { if (false) out.clash =']], ['C31']],
  ['a share outside the plain names is not found by its letters', [["|| (/^[A-Z0-9]+(?:[ .\\-\\/][A-Z0-9]+)*$/i.test(name) ? name.toUpperCase() : '');   // proven", ";   // proven"], ["&& n !== 0 && n !== undefined) ib.odd.push(key);", ') ib.odd.push(key);']], ['C31']],
  ['a cell that asks for the stop the plan warns of', [["return /\\bnow would fill at once\\b/.test(dp2Str_(r.todo)) ?", 'return false ?']], ['C30']],
  ['a cell that asks for a stop beside a whole sale', [["if (r.decision === 'SELL' && !/\\bhalf\\b/i.test(dp2Str_(r.todo))) return", 'if (false) return']], ['C30']],
  ['the last look does not ask the broker\'s side', [['return now < src.feed.untilMs && dp2BookId_(cap, dp2CaptureWhy_(cap, now)) === fin.book;', 'return now < src.feed.untilMs;']], ['C28']],
  ['the last look does not ask the plan\'s page', [['if (JSON.stringify(dp2PlanSaw_(fin.at, fdcCopy_(src.vals, src.feed))) !== fin.saw) return false;', '']], ['C32']],
  ['the plan\'s page is asked only beside a capture', [['    return dp2FinPlan_(dp2FinalVerdict_(', '    return (function (f) { return f; })(dp2FinalVerdict_(']], ['C33']],
  ['the cells do not ask the plan\'s page', [["fin.guard = 'OR(' + fin.guard + ',' + dp2PlanGuard_(saw, range, copy.length, false) + ')';", '']], ['C34']],
  ['the colours do not ask the plan\'s page', [["fin.rule = 'OR(' + fin.rule + ',' + dp2PlanGuard_(saw, range, copy.length, true) + ')';", '']], ['C34']],
  ['the cells do not ask its decisions', [[" : range) + '))<>' + 3 * rows + '),TRUE)';", " : range) + '))<0),TRUE)';"]], ['C34']],
  ['the cells do not ask for a second header', [["))<>1,'; };   // said once", "))<0,'; };   // said once"]], ['C34']],
  ['the cells do not count the lines', [["',\"\"))<>' + w[3] +", "',\"\"))<0' +"]], ['C34']],
  ['the cells take a second heading', [["col('C', 'Do today') + ')<>1,'", "col('C', 'Do today') + ')<1,'"]], ['C34']],
  ['the cells take a line under the last', [["',\"\"))<>3,3*ROWS(", "',\"\"))<0,3*ROWS("]], ['C34']],
  ['the ledger is asked beside a capture alone', [["moved = dp2LedgerClash_(r, ib.held, mineOf);", "moved = bad ? '' : dp2LedgerClash_(r, ib.held, mineOf);"]], ['C35']],
  ['the ledger is not asked at home', [["moved = dp2LedgerClash_(r, ib.held, mineOf);", "moved = home ? '' : dp2LedgerClash_(r, ib.held, mineOf);"]], ['C35']],
  ['a ledger that is not read is an empty one', [["  if (heads.length !== 1) return null;", "  if (heads.length !== 1) return { held: {}, id: '[]' };"], ["  if (twice || at.Symbol !== 0 || at.Status !== 3 || at.Shares === undefined) return null;", "  if (at.Shares === undefined) return { held: {}, id: '[]' };"]], ['C35']],
  ['a purchase of what is held', [["if (r.decision === 'BUY') return own.n > 0 ? ", "if (r.decision === 'BUY') return own.n < 0 ? "]], ['C35']],
  ['a lot without a security says nothing', [["held.hasOwnProperty('') ? 'the ledger has a lot whose security is not to be told' : ''", "''"]], ['C35']],
  ['a number that is not read is none', [["  if (own.n === null) return own.doubt;\n", '']], ['C35']],
  ['the last look does not ask the ledger', [["    var led = dp2ReadLedger_(); if (!fin.lots || !led.open || led.open.id !== fin.lots) return false;", ""]], ['C35']],
  ['at home it is verified at IBKR', [["(home ? DP2_FIN_VERIFY_HOME : DP2_FIN_VERIFY)", 'DP2_FIN_VERIFY']], ['C35']],
  ['the cells do not ask the capture', [["is(w[1], saw.line) + 'SUMPRODUCT(", "'SUMPRODUCT("]], ['C34']],
  ['the cells do not ask the whole line of the run', [["is(w[0], saw.built) + is(", "is("]], ['C34']],
  ['the page is watched to its last line of today', [["T('$A:$A') + ')-SUMPRODUCT(--EXACT(' + T('$A:$C')", "T('$A$1:$A$600') + ')-SUMPRODUCT(--EXACT(' + T('$A$1:$C$600')"]], ['C34']],
  ['a lot in small letters is no lot', [["n = status === 'active' ?", "if (dp2Str_(x[at.Status]).trim() !== 'Active') return; n = status === 'active' ?"]], ['C35']],
  ['a lot of another word is no lot', [["if (status === 'inactive' ||", "if (status !== 'active' ||"]], ['C35']],
  ['a number is read out of a text', [["n = status === 'active' ? dp2Shares_(n) : null;", "n = status === 'active' ? dp2Num_(n) : null;"]], ['C35']],
  ['a lot without a symbol is no lot', [["(!sym && !status && !text)) return;", "!sym) return;"]], ['C35']],
  ['a lot that may be of it says nothing of a position', [["  if (own.doubt) return own.doubt;   // what is known", "  // what is known"]], ['C35']],
  ['another spelling of a purchase is another share', [["kin.length ? 'the ledger has a lot of '", "false ? 'the ledger has a lot of '"]], ['C35']],
  ['a lot of no shares stands for it', [["held[k] !== 0 && name", 'name']], ['C35']],
  ['a tick box is a share', [["key = typeof x[at.Symbol] === 'string' ? dp2SecKey_(sym) : '';", 'key = dp2SecKey_(sym);']], ['C35']],
  ['a cover is claimed for shares that are not certain', [['shares: posShares, bare: bare,', 'shares: posShares,']], ['C35']],
  ['a cover is claimed after the end', [["(bare ? ' \\u2014 ' + bare : br.stopQty > 0", "(br.stopQty > 0"]], ['C35']],
  ['the listed lot is read by the older rule', [["shares: any ? (out.open ? dp2Shares_(o['Shares']) : null) : dp2Num_(o['Shares']),", "shares: dp2Num_(o['Shares']),"]], ['C35']],
  ['shares are listed out of a ledger that is not to be read', [["(out.open ? dp2Shares_(o['Shares']) : null)", "dp2Shares_(o['Shares'])"]], ['C35']],
  ['the order status claims a cover', [['else if (bare && br.active) ostat', 'else if (false) ostat']], ['C35']],
  ['the v2 rule counts a cover that is not certain', [['var lotCov = known && !bare ? ', 'var lotCov = known ? '], ['known: known && !bare, stopQty: lotCov', 'known: known, stopQty: lotCov']], ['C35']],
  ['at home a stop is asked for shares that are to be verified', [[" || dp2Str_(fc.row.todo).indexOf(DP2_FIN_VERIFY_HOME) === 0,", ',']], ['C35']],
  ['a stop is asked for shares that are not certain', [["var verify = cov.verifyOnly === true || !!cov.bare,", "var verify = cov.verifyOnly === true,"], [" || dp2Str_(fc.row.todo).indexOf(DP2_FIN_VERIFY_HOME) === 0,", ',']], ['C35']],
  ['what is known is taken for the whole', [['held = mine_ && !mine_.doubt ? mine_.n : 0', 'held = mine_ ? mine_.n || 0 : 0']], ['C35']],
  ['a stop stands for no shares', [["(own.n > 0 ? '' : 'the ledger holds no shares of it')", "''"]], ['C35']],
  ['a lot in small letters is not listed', [["&& !(any && /^\\s*active\\s*$/i.test(", "&& !(false && /^\\s*active\\s*$/i.test("]], ['C35']],
  ['a heading that stands twice is taken', [["  if (twice || at.Symbol !== 0 || at.Status !== 3 || at.Shares === undefined) return null;", "  if (at.Shares === undefined) return null;"]], ['C35']],
  ['a second ledger under the first is not seen', [["  if (heads.length !== 1) return null;", "  if (!heads.length) return null;"]], ['C35']],
  ['two sides are one', [["(r.side && said && r.side !== said) || dp2Said_", 'false || dp2Said_']], ['C23']],
  ['one order in two rows covers twice', [['if (!a.why && rows.some(', 'if (false && rows.some(']], ['C23']],
  ['the finished rows are not asked', [['return i !== j && !two(a, b);', 'return i !== j && !b.over && !two(a, b);']], ['C23']],
  ['every number is another order', [['if (a.number && b.number) return a.number !== b.number;', '']], ['C23']],
  ['a step without the verification', [["c.todo = (home ? DP2_FIN_VERIFY_HOME : DP2_FIN_VERIFY) + ' (' + [gone, why]", "c.todo = !gone ? r.todo : (home ? DP2_FIN_VERIFY_HOME : DP2_FIN_VERIFY) + ' (' + [gone, why]"]], ['C24']],
  ['orders that are not known are no doubt', [["    if (bad) why = 'its orders are not known here: ' + bad;", '']], ['C24']],
  ['the verification on one page alone', [["var fin = dp2FinBroker_(dp2ReadFinal_(), ib, led);   // v1.4.0 [ONE-DECISION]\n  var fx", 'var fin = dp2ReadFinal_();   // v1.4.0 [ONE-DECISION]\n  var fx']], ['C24']],
  ['the tabs stand in for a capture', [['ib.ordersKnown = !bad;', 'ib.ordersKnown = ib.ordersKnown || !bad;']], ['C25']],
  ['a missing list of orders is an empty one', [["if (!obj(j.orders) || !Array.isArray(j.orders.orders)) return 'the capture has no list of orders';", 'j.orders = obj(j.orders) && Array.isArray(j.orders.orders) ? j.orders : { orders: [] };']], ['C25']],
  ['a missing list of positions is an empty one', [["if (!obj(j.positions) || !Array.isArray(j.positions.positions)) return 'the capture has no list of positions';", 'j.positions = obj(j.positions) && Array.isArray(j.positions.positions) ? j.positions : { positions: [] };']], ['C25']],
  ['a capture from the future', [["if (at - nowMs > 300000) return", 'if (false) return']], ['C25']],
  ['a time without its zone', [['(Z|[+-]([01]\\d|2[0-3]):[0-5]\\d)$/.exec(t', '(Z|[+-]([01]\\d|2[0-3]):[0-5]\\d)?$/.exec(t']], ['C25']],
  ['the time of the file is not asked', [["if (cap.createdMs !== null && cap.createdMs !== undefined && !(Math.abs(at - cap.createdMs) <= 600000)) return", 'if (false) return']], ['C25']],
  ['any schema', [["!obj(j) || j.schema !== 'tfb.ibkr-capture/v1'", '!obj(j)']], ['C25']],
  ['a capture without a balance', [["if (!bal || (typeof num(bal.cash_balance) !== 'number' && typeof num(bal.settled_cash) !== 'number')) return", 'if (false) return']], ['C25']],
  ['any age', [['if (age > DP2.IBKR_TABS_STALE_H) return', 'if (false) return']], ['C25']],
  ['the open market is not asked', [["return age > 2.5 && day > 0", 'return false && day > 0']], ['C25']],
  ['a share of Tadawul is looked for at IBKR', [["home = /\\.SR$/i.test(k), step", 'home = false, step']], ['C25']],
  ['a list for a text', [["return typeof v === 'string' && /^[\\x20-\\x7e]*$/.test(v) ? v.trim() : null;", 'return String(v).trim();']], ['C23']],
  ['a line break in a text', [["/^[\\x20-\\x7e]*$/.test(v)", 'true']], ['C23']],
  ['a list for a number of an order', [["typeof o[n] === 'number' || typeof o[n] === 'string' ? String(o[n]).trim() : ''", "typeof o[n] === 'boolean' ? '' : String(o[n]).trim()"]], ['C23']],
  ['whatever follows the plain words is swallowed', [["/^Hold(; stop \\d[\\d,]*(\\.\\d+)?)?\\.?$/", '/^Hold(; stop [^;]*)?\\.?$/']], ['C26']],
  ['whatever stands in the second sentence is swallowed', [["\\([\\d.,]+\\) already covers the plan's [\\d.,]+ on all ([\\d.,]+ shares|the position) - nothing", '[^;]* nothing']], ['C26']],
  ['stops for more than is held are in place', [['if (held > 0 && br.stopQty > held + 1e-6) doubt.push(', 'if (false) doubt.push(']], ['C26']],
  ['a verification of anything stands for this one', [['if (!gone && (!why || (/^(Hold\\. )?Verify\\b/.test(r.todo) && dp2FinalVerifyOnly_(r)))) continue;', 'if (!gone && (!why || dp2FinalVerifyOnly_(r))) continue;']], ['C24']],
  ['a step on other facts is repeated', [["(gone ? 'The plan\\'s step rests", "(false ? 'The plan\\'s step rests"]], ['C27']],
  ['the size of a purchase stays', [["if (gone) { c.qty = null; c.cost = null; c.limit = ''; }", '']], ['C27']],
  ['a position that is not read is none', [['if (odd.length) doubt.push(', 'if (false) doubt.push('], ['br.odd = odd.length ? [', 'br.odd = false ? [']], ['C27']],
  ['the amount that is not read is nothing', [["!(cash === undefined || (cash !== null && Math.abs(cash) <= 0.005))", 'Math.abs(cash || 0) > 0.005']], ['C25']],
  ['the last look asks the capture and not its age', [['dp2BookId_(cap, dp2CaptureWhy_(cap, now)) === fin.book', 'dp2BookId_(cap, dp2CaptureWhy_(cap, 0)) === fin.book']], ['C28']],
  ['a holding that the plan leaves alone hides its doubt', [["if (r.decision !== 'BUY' && r.decision !== 'SELL' && r.decision !== 'HOLD') continue;", "if (r.decision !== 'BUY' && r.decision !== 'SELL' && !(r.decision === 'HOLD' && dp2FinalAction_(k, r))) continue;"]], ['C26']],
  ['the subject does not say it', [["indexOf(DP2_FIN_VERIFY) === 0; }) ? ' (verify at IBKR first)'", "indexOf(DP2_FIN_VERIFY) === 0; }) ? ''"]], ['C24']],
  ['a doubt leaves the broker\'s side known', [['known = ib.ordersKnown && !br.doubt;', 'known = ib.ordersKnown;']], ['C21']],
  ['the subject names every lot', [['once(sells).map(', 'sells.map(']], ['C18']],
  ['a position for each spelling', [['return fin.on ? (dp2SecKey_(sy) || sy) : sy; }', 'return sy; }']], ['C19', 'C18']],
  ['the words of the fallback hide how little a stop covers', [["bare : br.stopQty > 0 && br.stopQty < posShares - 1e-9 ? ' on '", "bare : false ? ' on '"]], ['C19']],
  ['the cover of a stop for each spelling', [['ck = posOf(lc.symbol), bq = bracketOf(lc.symbol);', 'ck = lc.symbol, bq = bracketOf(lc.symbol);']], ['C19']],
  ['the orders by the spelling of the ledger', [['return fin.on ? dp2PosBracket_(ib, sy) : dp2BracketFor_(', 'return dp2BracketFor_(']], ['C21']],
  ['the sixth step goes missing', [['  if (hid) actions.splice(', '  if (false) actions.splice(']], ['C20']],
  ['a sale of an unmatched holding is left out', [['actions = actions.concat(dp2FinLoose_(', '[].concat(dp2FinLoose_(']], ['C14']],
  ['this page\'s own stop asks for a raise', [["+ ') v2 rule, analysis' : '\\u2014') + '\\n' + (brokerStop ? 'broker ' + dp2Fmt_(brokerStop, 2) +", "+ ') v2 rule, analysis' : '\\u2014') + '\\n' + (brokerStop ? 'broker ' + dp2Fmt_(brokerStop, 2) + (x && x.stop > brokerStop ? ' \\u2191 raise' : '') +"]], ['C16']],
  ['a holding without a stop of record keeps its own words', [["dp2FinT_(fin, !(fc.row && fc.row.stop) ? ownStop : dp2StopOfRecordText_(", "!(fc.row && fc.row.stop) ? ownStop : dp2FinT_(fin, dp2StopOfRecordText_("]], ['C16']],
  ['no open sales when nothing is known', [["fin.on && !dp2FinLive_(fin) ? 'DECISION UNAVAILABLE' : dp2FinT_(fin, (function ()", 'dp2FinT_(fin, (function ()']], ['C17']],
  ['the chip of the engine when there is no decision', [['if (today || unav) dp2Header_(', 'if (today) dp2Header_(']], ['C17']],
  ['the tile of the engine when there is no decision', [["if (unav && tiles[tf].label === 'Executable') {", 'if (false) {']], ['C17']],
  ['a list without its decisions', [["if (pickPl.on || (unav && dp2PickPlaceOn_())) qRows", 'if (pickPl.on) qRows']], ['C17']],
  ['a guard with DP2_FINAL off', [["function dp2FinOffRule_(sh, fin) {\n  if (!fin || !fin.on) return;", "function dp2FinOffRule_(sh, fin) {"]], ['C1']],
  ['a quotation mark ends the literal', [['dp2Str_(s).replace(/"/g, \'""\')', 'dp2Str_(s)']], ['C10']],
  ['a line break stays in the literal', [[".split('\\n').join('\"&CHAR(10)&\"')", '']], ['C10']],
  ['a formula into a plain-text cell', [["rng.setNumberFormat('General').setFormula(x)", 'rng.setFormula(x)'], ["  return (typeof x === 'string' && x.charAt(0) === '=') ? ", "  rng.setNumberFormat('@'); return (typeof x === 'string' && x.charAt(0) === '=') ? "]], ['C2']]
];
test('C11 every mutant is caught (' + MUTANTS.length + ')', () => {
  const alive = [];
  for (const [name, sites, checks] of MUTANTS) {
    let src = NEW;
    for (const [from, to] of sites) { eq(src.split(from).length, 2, 'the site exists once: ' + name); src = src.replace(from, () => to); }
    let caught = false;
    for (const n of checks) { try { by[n](src); } catch (e) { caught = true; break; } }
    if (!caught) alive.push(name);
  }
  deq(alive, [], 'alive');
});

console.log((failed ? 'FAIL ' : 'PASS ') + passed + '/' + (passed + failed));
process.exit(failed ? 1 : 0);
