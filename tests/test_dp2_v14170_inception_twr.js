#!/usr/bin/env node
/* tests/test_dp2_v14170_inception_twr.js
 * Harness for apps_script/27_Decision_Pages_v2.gs v1.4.17 [INCEPTION-TWR] (found on 25 Dec 2026 in the review of the
 * owner's workbook): the tile RETURN (TWR) of Portfolio_Decision_v2 read its 'inception' from a cell typed on 17 Oct, so
 * it stood still while the broker's own series moved. Shims copied from tests/test_dp2_v14160_evidence_rest.js.
 * The v1.4.16 file (OLD, SHA-256 pinned 4cbac164 = origin/main 167307a) is rebuilt by reversing the enumerated v1.4.17
 * hunks (tests/js/dp2_edits_v14170.json). Every figure is invented.
 *   C0  oracle: reversal = v1.4.16; versions; both compile; no function added or removed; ES5 / ASCII of the new lines;
 *       no new write to a sheet
 *   C1  THE GAP: with a typed figure in _IBKR_Account and another end of the series, 1.4.16 shows the typed one and
 *       1.4.17 the series' last day; the figure and the return beside it stand on the same row
 *   C2  only that text and the version differ from the 1.4.16 build, on both pages
 *   C3  the typed cell is read by nothing: any value, an empty one and no tab give one page
 *   C4  GOLDEN NEGATIVE: no series, or one day of it, reads as in 1.4.16
 *   C5  signs, zero, a series that runs over the yearly reset, dates as dates
 *   C6  mutants
 * The battery runs twice and the digests must match; the last line is 'PASS k/k' (exit 1 on any failure).
 */
'use strict';
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const vm = require('vm');
const ROOT = path.join(__dirname, '..');
const NEW_PATH = process.argv[2] || path.join(ROOT, 'apps_script', '27_Decision_Pages_v2.gs');
const HISTORY = require(path.join(ROOT, 'tests', 'js', 'dp2_history.js'));
const NEW = HISTORY.v14170Source(fs.readFileSync(NEW_PATH, 'utf8'));   // v1.4.18 delivered: the v1.4.17 file rebuilt
const FIX = JSON.parse(fs.readFileSync(path.join(ROOT, 'tests', 'fixtures', 'dp2_board_2026-11-02.json'), 'utf8'));
const EDITS = JSON.parse(fs.readFileSync(path.join(ROOT, 'tests', 'js', 'dp2_edits_v14170.json'), 'utf8'));
const V14160_SHA256 = '4cbac1640c9da542c955d2eac9c1259ccb2cd4a1463ff97a2213cc6696a1f0dc';   // v1.4.16 (origin/main 167307a)
const NOW = Date.parse(FIX.frozen_now);   // 2026-11-02T06:24:00Z = 09:24 Riyadh
const DOT = '·', DASH = '—', GE = '≥';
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
    throw new Error((m || 'deep-equal') + ' differs at ' + i + ': ...' + ja.slice(Math.max(0, i - 140), i + 160) + ' | ...' + jb.slice(Math.max(0, i - 140), i + 160));
  }
}
function near(a, b, tol, m) { if (!(Math.abs(a - b) <= tol)) throw new Error((m || 'not near') + ': ' + a + ' vs ' + b); }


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
    getName() { return 'TFB'; }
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
  const has = x => x && x.v !== undefined && x.v !== '' && x.v !== null;
  const sheet = {
    _cells: cells,
    _state() {
      const cl = [];
      for (const [k, x] of cells) cl.push(k + '=' + JSON.stringify(x));
      cl.sort();
      return { cells: cl, merges: merges.slice().sort(), borders: borders.slice(), rowH: Object.assign({}, rowH), colW: Object.assign({}, colW),
               frozen, hidden, gridHidden, charts: charts.map(c => c.spec), cf: cf.length, maxRows, maxCols };
    },
    _load(grid) {
      for (let i = 0; i < grid.length; i++) for (let j = 0; j < grid[i].length; j++) { const v = grid[i][j]; if (v !== '' && v !== null && v !== undefined) cell(i + 1, j + 1).v = v; }
      maxRows = Math.max(maxRows, grid.length); maxCols = Math.max(maxCols, grid.reduce((m, r) => Math.max(m, r.length), 0));
    },
    getName: () => name, getParent: () => book,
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
    setConditionalFormatRules(rules) { cf = rules.slice(); log('setConditionalFormatRules|' + rules.length); },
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
      setValue(v) { const x = cell(r, c); x.v = v; delete x.f; log('setValue|' + tag + '|' + JSON.stringify(v)); return self; },
      setValues(g) {
        if (!(Array.isArray(g) && g.length === nr && g.every(row => Array.isArray(row) && row.length === nc))) throw new Error('setValues shape ' + tag);
        each((R, C, i, j) => { cell(R, C).v = g[i][j]; }); log('setValues|' + tag + '|' + JSON.stringify(g)); return self;
      },
      setFormula(f) { const x = cell(r, c); x.f = f; x.v = ''; log('setFormula|' + tag + '|' + f); return self; },
      getValues() { return Array.from({ length: nr }, (_, i) => Array.from({ length: nc }, (_, j) => { const x = cells.get(key(r + i, c + j)); return x && x.v !== undefined && x.v !== null ? x.v : ''; })); },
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
function makeEnv(source, opts) {
  opts = opts || {};
  const b = opts.board || { top10: clone(FIX.top10), kv: clone(FIX.status_kv) };
  const book = opts.book || makeBook();
  if (!opts.book) {
  book.load('Top_10_Investments', top10Grid(b.top10));
  book.load('_Status', statusGrid(b.kv));
  book.load('Portfolio_Decision', pdGrid(opts.pd || FIX.pd));
  book.load('S1_Gate', s1Grid(opts.s1 || FIX.s1));
  book.load('_Portfolio_CostBasis', ledgerGrid(opts.ledger || FIX.ledger));
  book.load('My_Portfolio', mpGrid(opts.mp || FIX.my_portfolio));
  book.load('Global_Markets', gmGrid(FIX.global_markets_status));
  book.load('Performance_Log', opts.perf || perfGrid(FIX.performance_log));   // v1.2.36 harness: a dated grid when given
  book.load('_DP2_Exit_Engine', barsGrid(FIX.bars));
  if (opts.divTab) book.load('Dividend_Events', opts.divTab);
  }
  const props = opts.propsRef || Object.assign({}, opts.props || {}), reads = {}, logs = [], mails = [];
  const capture = opts.capture === undefined ? FIX.ibkr_capture : opts.capture;
  const ctx = {
    Date: opts.DateCls || fakeDate(opts.now || NOW),
    SpreadsheetApp: { getActive: () => book, getActiveSpreadsheet: () => book, getUi() { throw new Error('no ui in the harness'); }, BorderStyle: { SOLID: 'SOLID' } },
    PropertiesService: { getScriptProperties() {
      if (opts.propsThrow) throw new Error('synthetic property outage');
      return { getProperty(k) { reads[k] = (reads[k] || 0) + 1; return Object.prototype.hasOwnProperty.call(props, k) ? props[k] : null; },
               setProperty(k, v) { props[k] = String(v); }, getProperties() { return Object.assign({}, props); } }; } },
    Utilities: { formatDate, sleep() {} },
    LockService: { getScriptLock() { return { tryLock() { return true; }, releaseLock() {} }; } },
    MailApp: { sendEmail(...a) { mails.push(plain(a)); }, getRemainingDailyQuota() { return 100; } },
    Session: { getEffectiveUser() { return { getEmail() { return 'owner@example.test'; } }; }, getActiveUser() { return { getEmail() { return 'owner@example.test'; } }; }, getScriptTimeZone() { return 'Asia/Riyadh'; } },
    UrlFetchApp: opts.fetch || { fetch() { throw new Error('no network in the harness'); } },
    Logger: { log(m) { logs.push(String(m)); } },
    Charts: { ChartType: { BAR: 'BAR', COLUMN: 'COLUMN', LINE: 'LINE', SCATTER: 'SCATTER', AREA: 'AREA', PIE: 'PIE' } },
    HtmlService: { createHtmlOutput() { throw new Error('no html in the harness'); } },
    ScriptApp: opts.scriptApp || { getProjectTriggers() { return []; } }
  };
  if (capture) ctx.pdIbkrLatestCapture_ = () => clone(capture);
  vm.createContext(ctx);
  vm.runInContext(source, ctx, { filename: '27_Decision_Pages_v2.gs' });
  return { ctx, book, logs, mails, reads, props };
}
/* which: 't10' | 'pd' | 'both' */
function build(source, which, opts) {
  const env = makeEnv(source, opts);
  const fn = which === 'pd' ? 'buildPortfolioDecisionV2' : (which === 't10' ? 'buildTop10V2' : 'buildDecisionPagesV2');
  const ret = env.ctx[fn]();
  const sheets = {};
  for (const [n, s] of env.book._sheets) sheets[n] = s._state();
  return { env, ret: plain(ret), sheets, calls: env.book.calls.slice(), toasts: env.book.toasts.slice(), logs: env.logs.slice(), mails: env.mails.slice() };
}
function norm(b) {   // the only bytes the pages may differ in while the gate is off: the version printed on both footers / the toast title
  const strip = o => { const x = Object.assign({}, o); delete x.env; return x; };
  let s = JSON.stringify(strip(b));
  for (const v of ['1.4.1', '1.4.0', '1.3.1', '1.3.0', '1.2.36', '1.2.35', '1.2.34', '1.2.33', '1.2.32', '1.2.31']) s = s.split('Decision Pages v2 ' + v).join('Decision Pages v2 1.2.30');
  return JSON.parse(s);
}
function sheet(b, name) { return b.env.book.getSheetByName(name); }
function val(sh, r, c) { const x = sh._cells.get(r + ':' + c); return x && x.v !== undefined && x.v !== null ? x.v : ''; }
function fmt(sh, r, c) { return sh._cells.get(r + ':' + c) || {}; }
function rowsWhere(sh, c, pred) { const out = [], last = sh.getLastRow(); for (let r = 1; r <= last; r++) if (pred(String(val(sh, r, c)), r)) out.push(r); return out; }
const NO_NET = { fetch() { return { getResponseCode: () => 404, getContentText: () => '{}' }; } };
const FHEAD = ['Symbol', 'Decision', 'Do today', 'Qty', 'Limit', 'Stop', 'Cost SAR', 'Why', 'Rule of record', "Other pages' own rules",
               'Analysis differs on', 'Decided At (Riyadh)', 'Version'];
function finalGrid(rows, at) {
  return [FHEAD].concat(rows.map(r => [r[0], r[1], r[2], r[3] === undefined ? '' : r[3], r[4] || '', r[5] === undefined ? '' : r[5],
    r[6] === undefined ? '' : r[6], 'synthetic', r[1] === 'BUY' || r[1] === 'WATCH' ? 'Daily Plan' : 'Exit Plan', '', 'none', at || '2026-11-02 09:00', '1.6.0']));
}
function buildWith(source, which, opts) {
  opts = Object.assign({ fetch: NO_NET }, opts || {});
  const env = makeEnv(source, opts);
  if (opts.final) env.book.load('Final_Decisions', opts.final);
  if (opts.bars) env.book.load('_DP2_Exit_Engine', barsGrid(Object.assign({}, FIX.bars, opts.bars)));
  const fn = which === 'pd' ? 'buildPortfolioDecisionV2' : (which === 't10' ? 'buildTop10V2' : 'buildDecisionPagesV2');
  const ret = env.ctx[fn]();
  const sheets = {};
  for (const [n, s] of env.book._sheets) sheets[n] = s._state();
  return { env, ret: plain(ret), sheets, calls: env.book.calls.slice(), toasts: env.book.toasts.slice(), logs: env.logs.slice(), mails: env.mails.slice() };
}
function cellsWith(sh, re) { const out = []; for (const [k, x] of sh._cells) if (x && typeof x.v === 'string' && re.test(x.v)) out.push([k, x.v]); return out; }
function actionLines(sh) { return cellsWith(sh, /^\d\. /).map(x => x[1]); }

/* ============================================================ v1.4.17 battery */
const PDV = 'Portfolio_Decision_v2', T10 = 'Top_10_Investments_v2', MINUS = '\u2212';
function reverseEdits(src) {
  let s = src;
  for (const [cur, prev] of EDITS) {
    eq(s.split(cur).length - 1, 1, 'exactly one approved v1.4.17 hunk: ' + cur.split('\n')[0].slice(0, 90));
    s = s.replace(cur, () => prev);
  }
  return s;
}
let OLD = null;
try { OLD = reverseEdits(NEW); } catch (e) { OLD = null; }

const HEAD = ['date', 'twr_cum_since_inception'];
// the series begins 2 % up (the account is older than the tab) and ends 3 % down; the typed figure says 0.99
const DOWN = [['2026-08-11', 0.02], ['2026-08-12', 0.05], ['2026-10-29', -0.01], ['2026-10-30', -0.03]];
const TYPED = [['key', 'value'], ['as_of', '2026-10-17 18:15 Riyadh'], ['twr_inception_pct', 0.99]];
function run(src, which, nav, account, opts) {
  opts = Object.assign({ fetch: NO_NET }, opts || {});
  const env = makeEnv(src, opts);
  if (nav) env.book.load('_IBKR_NAV_History', [HEAD].concat(nav));
  if (account) env.book.load('_IBKR_Account', account);
  const ret = env.ctx[which === 'pd' ? 'buildPortfolioDecisionV2' : (which === 't10' ? 'buildTop10V2' : 'buildDecisionPagesV2')]();
  const sheets = {};
  for (const [n, s] of env.book._sheets) sheets[n] = s._state();
  return { env, ret: plain(ret), sheets, calls: env.book.calls.slice(), toasts: env.book.toasts.slice(), logs: env.logs.slice(), mails: env.mails.slice() };
}
/* the tile's text under the figure, and the figure above it */
function tile(b) {
  const sh = sheet(b, PDV), hit = cellsWith(sh, / \u00b7 inception /);
  if (hit.length !== 1) return { n: hit.length, sub: '', big: '' };
  const [r, c] = hit[0][0].split(':').map(Number);
  return { n: 1, sub: hit[0][1], big: String(val(sh, r - 1, c)), at: hit[0][0] };
}
const inception = b => (/ \u00b7 inception (\S+) \u00b7 /.exec(tile(b).sub) || ['', ''])[1];
const neutral = s => s.split('1.4.17').join('1.4.16');

function checkOracle() {
  ok(OLD !== null, 'the hunks reverse'); eq(sha256(OLD), V14160_SHA256, 'v1.4.16 SHA-256');
  eq(HISTORY.V14160_SHA256, V14160_SHA256, 'history pin'); eq(sha256(HISTORY.v14160Source(NEW)), V14160_SHA256, 'history chain');
  eq(sha256(HISTORY.v14150Source(NEW)), HISTORY.V14150_SHA256, 'the older harnesses chain through it');
  eq(EDITS.length, 3, 'three hunks'); eq(HISTORY.EDITS_V14170.length, 3, 'history reads the same hunks');
  ok(/ \* Version: 1\.4\.17 \(2026-12-25\)/.test(NEW) && /var DP2_VERSION = '1\.4\.17';/.test(NEW), 'version lockstep');
  ok(NEW.indexOf(' *   1.4.17: [INCEPTION-TWR]') > 0 && NEW.indexOf(' *   1.4.16: [EVIDENCE-REST]') > NEW.indexOf(' *   1.4.17: [INCEPTION-TWR]'), 'the new WHY block is first');
  new vm.Script(NEW, { filename: '27_Decision_Pages_v2.gs' }); new vm.Script(OLD, { filename: 'old.gs' });
  const fns = s => (s.match(/^function\s+([A-Za-z_$][\w$]*)/mg) || []).sort();
  deq(fns(NEW), fns(OLD), 'no function added or removed');
  const had = new Map(); OLD.split('\n').forEach(l => had.set(l, (had.get(l) || 0) + 1));
  const added = []; NEW.split('\n').forEach(l => { const k = had.get(l) || 0; if (k) had.set(l, k - 1); else added.push(l); });
  eq(added.length, 12, 'twelve lines are new or changed');
  for (const l of added) {
    ok(/^[\x09\x20-\x7e]*$/.test(l), 'ASCII only: ' + l.slice(0, 80));
    ok(!/=>|\blet\s|\bconst\s|`/.test(l.replace(/^ \*.*/, '')), 'ES5 only: ' + l.slice(0, 80));
    ok(!/\.(setValue|setValues|setFormula|merge|clear|sendEmail|setProperty)\(/.test(l), 'no write: ' + l.slice(0, 80));
  }
  eq(NEW.split("twr_inception_pct'").length, 1, 'no code reads the typed cell any more');
}

function checkGap(src) {
  const was = run(OLD, 'pd', DOWN, TYPED), is = run(src, 'pd', DOWN, TYPED);
  eq(inception(was), '+1.0%', '1.4.16 shows what was typed in October');
  eq(inception(is), MINUS + '3.0%', '1.4.17 shows the series of the broker, its last day');
  // the return since the tab's first day is computed as before: (1 - 0.03) / (1 + 0.02) - 1 = -4.9 %
  eq(tile(is).big, MINUS + '4.9%'); eq(tile(was).big, tile(is).big, 'the large figure is untouched');
  ok(tile(is).sub.indexOf('since 2026-08-11 ' + DOT + ' inception ' + MINUS + '3.0% ' + DOT + ' max DD ') === 0, tile(is).sub);
}

function checkOnlyThat(src) {
  for (const which of ['pd', 't10', 'both']) {
    const a = run(OLD, which, DOWN, TYPED), b = run(src, which, DOWN, TYPED);
    deq(Object.keys(a.sheets).sort(), Object.keys(b.sheets).sort(), which + ': the same sheets');
    const moved = [];
    for (const n of Object.keys(a.sheets)) {
      const ca = a.sheets[n].cells.map(neutral), cb = b.sheets[n].cells.map(neutral);
      eq(ca.length, cb.length, which + ' ' + n + ': as many cells');
      for (let i = 0; i < ca.length; i++) if (ca[i] !== cb[i]) moved.push([n, ca[i], cb[i]]);
      const rest = s => { const x = Object.assign({}, s); delete x.cells; return x; };
      deq(rest(a.sheets[n]), rest(b.sheets[n]), which + ' ' + n + ': the layout and the charts');
    }
    if (which === 't10') { deq(moved, [], 'the Top 10 page is untouched'); }
    else {
      eq(moved.length, 1, which + ': one cell'); eq(moved[0][0], PDV);
      eq(moved[0][1].split('inception +1.0%').join('inception ' + MINUS + '3.0%'), moved[0][2], 'only the figure in it');
    }
    deq(a.mails, b.mails, 'e-mails'); deq(a.logs.map(neutral), b.logs.map(neutral), 'log'); deq(a.toasts.map(x => neutral(JSON.stringify(x))), b.toasts.map(x => neutral(JSON.stringify(x))), 'toasts');
    deq(a.ret && a.ret.rows, b.ret && b.ret.rows, 'rows');
  }
}

function checkTypedCell(src) {
  const page = acc => run(src, 'pd', DOWN, acc).sheets[PDV].cells;
  const base = page(TYPED);
  for (const v of ['', 'n/a', 12.5, -40, '3.1%']) deq(page([['key', 'value'], ['as_of', '2026-10-17 18:15 Riyadh'], ['twr_inception_pct', v]]), base, 'typed ' + JSON.stringify(v));
  eq(inception(run(src, 'pd', DOWN, null)), MINUS + '3.0%', 'without the tab');
}

function checkGolden(src) {
  for (const [name, nav] of [['no tab', null], ['a heading alone', []], ['one day', [['2026-10-30', -0.03]]]]) {
    const a = run(OLD, 'pd', nav, TYPED), b = run(src, 'pd', nav, TYPED);
    deq(b.sheets[PDV].cells.map(neutral), a.sheets[PDV].cells.map(neutral), name);
    eq(tile(b).n, 0, name + ': no figure since inception is shown'); eq(cellsWith(sheet(b, PDV), /add rows to _IBKR_NAV_History/).length, 1, name);
  }
}

function checkKinds(src) {
  const last = (v, d) => inception(run(src, 'pd', DOWN.slice(0, 3).concat([[d || '2026-10-30', v]]), TYPED));
  eq(last(0.0321), '+3.2%'); eq(last(-0.0321), MINUS + '3.2%'); eq(last(0.4), '+40.0%');
  ok(/^[+\u2212]?0\.0%$/.test(last(0)), 'zero: ' + last(0));
  // the tab carries on over the broker's yearly reset: the last row is the figure whatever year it is of
  const over = DOWN.concat([['2026-12-31', -0.02], ['2027-01-04', -0.012], ['2027-01-05', -0.008]]);
  eq(inception(run(src, 'pd', over, TYPED)), MINUS + '0.8%', 'over the turn of the year');
  // dates as Sheets returns them, and figures as text
  const asDates = DOWN.map(([d, v]) => [new Date(d + 'T00:00:00Z'), String(v)]);
  eq(inception(run(src, 'pd', asDates, TYPED)), MINUS + '3.0%', 'dates as dates');
  // a row without a figure is not the last day
  eq(inception(run(src, 'pd', DOWN.concat([['2026-11-01', '']]), TYPED)), MINUS + '3.0%', 'an empty last row');
}

function battery(label) {
  test(label + 'C0 oracle: the v1.4.16 file + three hunks; versions; no function added; ES5 / ASCII; no write', checkOracle);
  test(label + 'C1 the gap: the typed figure of October against the last day of the series', () => checkGap(NEW));
  test(label + 'C2 one cell of one page differs from the 1.4.16 build', () => checkOnlyThat(NEW));
  test(label + 'C3 the typed cell is read by nothing', () => checkTypedCell(NEW));
  test(label + 'C4 golden negative: without a series the page is the 1.4.16 page', () => checkGolden(NEW));
  test(label + 'C5 signs, zero, the turn of the year, dates and texts', () => checkKinds(NEW));
}
const digest = () => sha256(JSON.stringify([DOWN, []].map(nav => run(NEW, 'both', nav, TYPED).sheets[PDV].cells)));
battery('');
const d1 = digest();
battery('again: ');
test('the battery is deterministic', () => eq(digest(), d1, 'two runs, one digest'));

const LINE = 'var twrInception = ib.nav.length ? ib.nav[ib.nav.length - 1].cps * 100 : null;';
const MUTANTS = [
  ['the typed cell again', LINE, "var twrInception = dp2Num_(ib.account['twr_inception_pct']);"],
  ['the first day of the series', LINE, 'var twrInception = ib.nav.length ? ib.nav[0].cps * 100 : null;'],
  ['the day before the last', LINE, 'var twrInception = ib.nav.length > 1 ? ib.nav[ib.nav.length - 2].cps * 100 : null;'],
  ['a fraction shown as a percent', LINE, 'var twrInception = ib.nav.length ? ib.nav[ib.nav.length - 1].cps : null;'],
  ['the return since the first day of the tab', LINE, 'var twrInception = twr === null ? null : twr * 100;'],
  ['no figure at all', LINE, 'var twrInception = null;']
];
test('C6 every mutant is caught', () => {
  const alive = [];
  for (const [name, from, to] of MUTANTS) {
    eq(NEW.split(from).length, 2, 'the site exists once: ' + name);
    const src = NEW.replace(from, () => to);
    let caught = false;
    for (const f of [checkGap, checkOnlyThat, checkTypedCell, checkGolden, checkKinds]) { try { f(src); } catch (e) { caught = true; break; } }
    if (!caught) alive.push(name);
  }
  deq(alive, [], 'mutants alive');
});
console.log((failed ? 'FAIL ' : 'PASS ') + passed + '/' + (passed + failed));
process.exit(failed ? 1 : 0);
