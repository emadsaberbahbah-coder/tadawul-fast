#!/usr/bin/env node
/* tests/test_dp2_v14180_no_sample.js
 * Harness for apps_script/27_Decision_Pages_v2.gs v1.4.18 [NO-SAMPLE] (joint review of 1 Jan 2027, item D9): the menu
 * action Seed IBKR Tabs filled a missing or empty _IBKR_* tab with a connector read typed in October, so rows that no
 * read of the account had written could stand under a page. It now writes the heading row and nothing else.
 * Shims copied from tests/test_dp2_v14170_inception_twr.js. The v1.4.17 file (OLD, SHA-256 pinned d7ed21e9 =
 * origin/main 884b9ad) is rebuilt by reversing the enumerated v1.4.18 hunks (tests/js/dp2_edits_v14180.json).
 * Every figure written by this harness is invented; the sample of the old file is only counted, never read out.
 *   C0  oracle: reversal = v1.4.17; versions; both compile; no function added or removed; ES5 / ASCII of the new lines;
 *       no new write to a sheet; no code reads the four sample constants
 *   C1  THE ACTION: on a workbook without the tabs, and on one with empty tabs, 1.4.17 writes rows under the headings
 *       and 1.4.18 writes the headings alone; what the action says
 *   C2  a tab that holds rows is kept as it is, cell for cell
 *   C3  after the action the pages are the pages of a workbook without the tabs; the reader finds no account, order,
 *       trade or day; in 1.4.17 the page changed
 *   C4  GOLDEN NEGATIVE: without the action every page, e-mail, log and toast is the 1.4.17 build but for the version
 *       and the hint that named the action
 *   C5  the hint beside 'broker orders unknown', on the page and in the self-test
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
const NEW = fs.readFileSync(NEW_PATH, 'utf8');
const FIX = JSON.parse(fs.readFileSync(path.join(ROOT, 'tests', 'fixtures', 'dp2_board_2026-11-02.json'), 'utf8'));
const EDITS = JSON.parse(fs.readFileSync(path.join(ROOT, 'tests', 'js', 'dp2_edits_v14180.json'), 'utf8'));
const V14170_SHA256 = 'd7ed21e9b72d6c4edb5c8d613071650987c9408c45874858e70ff0b37891aa6a';   // v1.4.17 (origin/main 884b9ad)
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

/* ============================================================ v1.4.18 battery */
const PDV = 'Portfolio_Decision_v2', T10 = 'Top_10_Investments_v2';
const TABS = ['_IBKR_Account', '_IBKR_Orders', '_IBKR_Trades', '_IBKR_NAV_History'];
const HEADS = { _IBKR_Account: ['key', 'value'], _IBKR_Orders: ['symbol', 'side', 'type', 'qty', 'price', 'status', 'placed_utc'],
                _IBKR_Trades: ['symbol', 'name', 'ccy', 'exit_type', 'span', 'realized_usd'], _IBKR_NAV_History: ['date', 'twr_cum_since_inception'] };
const SAMPLES = ['DP2_SEED_ACCOUNT_', 'DP2_SEED_ORDERS_', 'DP2_SEED_TRADES_', 'DP2_SEED_NAV_'];
const OLD_HINT = ' (\uD83C\uDF31 Seed IBKR Tabs, or paste the connector read)', NEW_HINT = ' (paste the connector read, or wait for the IBKR capture)';
const OLD_TEST = '(\uD83C\uDF31 Seed IBKR Tabs or paste the connector read)', NEW_TEST = '(paste the connector read, or wait for the IBKR capture)';
function reverseEdits(src) {
  let s = src;
  for (const [cur, prev] of EDITS) {
    eq(s.split(cur).length - 1, 1, 'exactly one approved v1.4.18 hunk: ' + cur.split('\n')[0].slice(0, 90));
    s = s.replace(cur, () => prev);
  }
  return s;
}
let OLD = null;
try { OLD = reverseEdits(NEW); } catch (e) { OLD = null; }
const neutral = s => s.split('1.4.18').join('1.4.17').split(OLD_HINT).join(NEW_HINT).split(OLD_TEST).join(NEW_TEST);

/* a workbook of the fixture without a capture: the pages then stand on the _IBKR_* tabs alone */
function bare(src, opts) { return makeEnv(src, Object.assign({ fetch: NO_NET, capture: null }, opts || {})); }
function pages(env, which) {
  const ret = env.ctx[which === 'pd' ? 'buildPortfolioDecisionV2' : (which === 't10' ? 'buildTop10V2' : 'buildDecisionPagesV2')]();
  const sheets = {};
  for (const [n, s] of env.book._sheets) sheets[n] = s._state();
  return { env, ret: plain(ret), sheets, calls: env.book.calls.slice(), toasts: env.book.toasts.slice(), logs: env.logs.slice(), mails: env.mails.slice() };
}
const rowsOf = (env, tab) => { const sh = env.book.getSheetByName(tab); return sh ? sh.getLastRow() : -1; };
const headOf = (env, tab) => { const sh = env.book.getSheetByName(tab); return sh.getRange(1, 1, 1, HEADS[tab].length).getValues()[0]; };

function checkOracle() {
  ok(OLD !== null, 'the hunks reverse'); eq(sha256(OLD), V14170_SHA256, 'v1.4.17 SHA-256');
  eq(HISTORY.V14170_SHA256, V14170_SHA256, 'history pin'); eq(sha256(HISTORY.v14170Source(NEW)), V14170_SHA256, 'history chain');
  eq(sha256(HISTORY.v14160Source(NEW)), HISTORY.V14160_SHA256, 'the older harnesses chain through it');
  eq(EDITS.length, 7, 'seven hunks'); eq(HISTORY.EDITS_V14180.length, 7, 'history reads the same hunks');
  ok(/ \* Version: 1\.4\.18 \(2027-01-01\)/.test(NEW) && /var DP2_VERSION = '1\.4\.18';/.test(NEW), 'version lockstep');
  ok(NEW.indexOf(' *   1.4.18: [NO-SAMPLE]') > 0 && NEW.indexOf(' *   1.4.17: [INCEPTION-TWR]') > NEW.indexOf(' *   1.4.18: [NO-SAMPLE]'), 'the new WHY block is first');
  new vm.Script(NEW, { filename: '27_Decision_Pages_v2.gs' }); new vm.Script(OLD, { filename: 'old.gs' });
  const fns = s => (s.match(/^function\s+([A-Za-z_$][\w$]*)/mg) || []).sort();
  deq(fns(NEW), fns(OLD), 'no function added or removed');
  const had = new Map(); OLD.split('\n').forEach(l => had.set(l, (had.get(l) || 0) + 1));
  const added = []; NEW.split('\n').forEach(l => { const k = had.get(l) || 0; if (k) had.set(l, k - 1); else added.push(l); });
  eq(added.length, 25, 'twenty-five lines are new or changed');
  for (const l of added) {
    ok(/^[\x09\x20-\x7e]*$/.test(l), 'ASCII only: ' + l.slice(0, 80));
    ok(!/=>|\blet\s|\bconst\s|`/.test(l.replace(/^ \*.*/, '')), 'ES5 only: ' + l.slice(0, 80));
    ok(!/\.(setValue|setValues|setFormula|merge|clear|sendEmail|setProperty)\(/.test(l), 'no write: ' + l.slice(0, 80));
  }
  // the sample is read by no code: each constant is named once, where it is defined; 1.4.17 named it twice
  for (const name of SAMPLES) { eq(NEW.split(name).length - 1, 1, name + ' is only defined'); eq(OLD.split(name).length - 1, 2, name + ' was read in 1.4.17'); }
  const def = s => SAMPLES.map(name => (s.split('\n').filter(l => l.indexOf('var ' + name + ' = ') === 0)[0] || '').length);
  deq(def(NEW), def(OLD), 'the lines of the constants are untouched');
  eq(NEW.split('Seed IBKR Tabs or paste').length + NEW.split('Seed IBKR Tabs, or paste').length, 2, 'no hint names the action');
}

function checkAction(src) {
  for (const shape of ['no tabs', 'empty tabs']) {
    const mk = s => { const env = bare(s); if (shape === 'empty tabs') for (const t of TABS) env.book.load(t, []); return env; };
    const was = mk(OLD), is = mk(src);
    const wasSaid = plain(was.ctx.dp2SeedIbkrTabs()), isSaid = plain(is.ctx.dp2SeedIbkrTabs());
    for (const t of TABS) {
      ok(rowsOf(was, t) > 1, shape + ': 1.4.17 wrote rows under the headings of ' + t);
      eq(rowsOf(is, t), 1, shape + ': 1.4.18 writes one row in ' + t);
      deq(headOf(is, t), HEADS[t], shape + ': and it is the heading row of ' + t);
      deq(headOf(was, t), HEADS[t], shape + ': the headings are those of 1.4.17');
      eq(is.book.getSheetByName(t).getLastColumn(), HEADS[t].length, shape + ': no cell beside the headings of ' + t);
      eq(is.book.getSheetByName(t).getFrozenRows(), 1, shape + ': the heading row is frozen');
    }
    deq(isSaid, TABS.map(t => t + ' (created with its headings, no rows)'), shape + ': what the action returns');
    eq(wasSaid.length, 4); ok(wasSaid.every(x => / \(seeded \d+ rows\)$/.test(x)), shape + ': 1.4.17 said it seeded');
    const line = is.logs.filter(x => /IBKR tabs: /.test(x));
    eq(line.length, 1, shape + ': one notice');
    ok(/ - no sample row is written \(1\.4\.18\): the figures come from the IBKR capture or a pasted connector read$/.test(line[0]), line[0]);
    deq(is.mails, [], 'no e-mail');
  }
}

function checkKept(src) {
  const ROW = ['AAA.US', 'SELL', 'STOP', 10, 9.5, 'NEW', '2026-11-01 10:00Z'];
  for (const s of [OLD, src]) {
    const env = bare(s);
    env.book.load('_IBKR_Orders', [HEADS._IBKR_Orders, ROW]);
    const before = JSON.stringify(env.book.getSheetByName('_IBKR_Orders')._state());
    const said = plain(env.ctx.dp2SeedIbkrTabs());
    eq(JSON.stringify(env.book.getSheetByName('_IBKR_Orders')._state()), before, 'a tab that holds rows is untouched');
    eq(said[1], '_IBKR_Orders (kept, 1 rows)');
    eq(said.filter(x => / \(kept, /.test(x)).length, 1, 'the other three were missing');
  }
}

function checkAfter(src) {
  for (const which of ['pd', 't10', 'both']) {
    const never = pages(bare(src), which);
    const acted = bare(src); acted.ctx.dp2SeedIbkrTabs(); const after = pages(acted, which);
    for (const n of [PDV, T10]) if (never.sheets[n]) deq(after.sheets[n], never.sheets[n], which + ' ' + n + ': the page of a workbook without the tabs');
    deq(after.mails, never.mails, 'e-mails'); deq(after.ret && after.ret.rows, never.ret && never.ret.rows, 'rows');
  }
  const env = bare(src); env.ctx.dp2SeedIbkrTabs();
  const ib = plain(env.ctx.dp2ReadIbkr_());
  deq([ib.tabs.account, ib.tabs.orders, ib.tabs.trades, ib.tabs.nav], [false, false, false, false], 'no tab holds a row');
  deq([ib.orders.length, ib.trades.length, ib.nav.length, Object.keys(ib.account).length], [0, 0, 0, 0], 'no order, trade, day or account figure');
  eq(ib.ordersKnown, false); eq(ib.unknownWhy, '_IBKR_Orders tab missing or empty'); eq(ib.ageH, null); eq(ib.stale, false);
  // 1.4.17: the action put rows under the page
  const o = bare(OLD); o.ctx.dp2SeedIbkrTabs();
  const ob = plain(o.ctx.dp2ReadIbkr_());
  deq([ob.tabs.account, ob.tabs.orders, ob.tabs.trades, ob.tabs.nav], [true, true, true, true], '1.4.17: every tab held rows');
  ok(ob.orders.length > 0 && ob.trades.length > 0 && ob.nav.length > 0 && Object.keys(ob.account).length > 0, '1.4.17: and the reader took them');
  ok(JSON.stringify(pages(o, 'pd').sheets[PDV].cells) !== JSON.stringify(pages(bare(OLD), 'pd').sheets[PDV].cells), '1.4.17: the page changed with them');
}

function checkGolden(src) {
  for (const opts of [{}, { capture: null }]) {
    for (const which of ['pd', 't10', 'both']) {
      const a = pages(makeEnv(OLD, Object.assign({ fetch: NO_NET }, opts)), which), b = pages(makeEnv(src, Object.assign({ fetch: NO_NET }, opts)), which);
      deq(Object.keys(a.sheets).sort(), Object.keys(b.sheets).sort(), which + ': the same sheets');
      for (const n of Object.keys(a.sheets)) {
        deq(b.sheets[n].cells.map(neutral), a.sheets[n].cells.map(neutral), which + ' ' + n + ': every cell');
        const rest = s => { const x = Object.assign({}, s); delete x.cells; return x; };
        deq(rest(b.sheets[n]), rest(a.sheets[n]), which + ' ' + n + ': the layout and the charts');
      }
      deq(b.mails, a.mails, 'e-mails'); deq(b.logs.map(neutral), a.logs.map(neutral), 'log');
      deq(b.toasts.map(x => neutral(JSON.stringify(x))), a.toasts.map(x => neutral(JSON.stringify(x))), 'toasts');
      deq(b.calls.map(neutral), a.calls.map(neutral), 'every call on the workbook'); deq(b.ret && b.ret.rows, a.ret && a.ret.rows, 'rows');
    }
  }
}

function checkHint(src) {
  const was = pages(bare(OLD), 'pd'), is = pages(bare(src), 'pd');
  const old = cellsWith(sheet(was, PDV), /broker orders unknown/), now = cellsWith(sheet(is, PDV), /broker orders unknown/);
  ok(now.length > 0 && now.length === old.length, 'the page says broker orders unknown, as often as before');
  const hinted = now.filter(x => x[1].indexOf(NEW_HINT) > 0), hintedOld = old.filter(x => x[1].indexOf(OLD_HINT) > 0);
  ok(hinted.length > 0 && hinted.length === hintedOld.length, 'the hint stands where it stood');
  for (const x of now) ok(x[1].indexOf('Seed IBKR Tabs') < 0, 'no cell names the action: ' + x[1].slice(0, 90));
  ok(hinted.every(x => x[1].indexOf('broker orders unknown \u2014 _IBKR_Orders tab missing or empty' + NEW_HINT) >= 0), 'the dash, the reason and the way out');
  const ta = plain(bare(OLD).ctx.dp2SelfTest()), tb = plain(bare(src).ctx.dp2SelfTest());
  eq(ta.checks.length, tb.checks.length, 'as many checks'); deq(tb.checks.map(c => c.ok), ta.checks.map(c => c.ok), 'each passes or fails as before'); eq(tb.ok, ta.ok);
  deq(tb.checks.map(c => neutral(c.name)), ta.checks.map(c => neutral(c.name)), 'each reads as before but for the hint');
  const line = tb.checks.filter(c => /^IBKR tabs \(/.test(c.name));
  eq(line.length, 1); ok(line[0].name.indexOf(' \u2014 _IBKR_Orders missing/empty: refresh renders "broker orders unknown" ' + NEW_TEST) > 0, line[0].name);
}

function battery(label) {
  test(label + 'C0 oracle: the v1.4.17 file + seven hunks; versions; no function added; ES5 / ASCII; no write; the sample is read by no code', checkOracle);
  test(label + 'C1 the action writes the headings alone; 1.4.17 wrote rows under them', () => checkAction(NEW));
  test(label + 'C2 a tab that holds rows is kept cell for cell', () => checkKept(NEW));
  test(label + 'C3 after the action: the pages of a workbook without the tabs; the reader finds nothing', () => checkAfter(NEW));
  test(label + 'C4 golden negative: the 1.4.17 build but for the version and the hint', () => checkGolden(NEW));
  test(label + 'C5 the hint beside broker orders unknown, on the page and in the self-test', () => checkHint(NEW));
}
const digest = () => { const env = bare(NEW); env.ctx.dp2SeedIbkrTabs(); return sha256(JSON.stringify([pages(env, 'both').sheets, TABS.map(t => env.book.getSheetByName(t)._state())])); };
battery('');
const d1 = digest();
battery('again: ');
test('the battery is deterministic', () => eq(digest(), d1, 'two runs, one digest'));

const DATA = '      var data = [specs[i][1]];', PUSH = "      seeded.push(specs[i][0] + ' (created with its headings, no rows)');", IFNEW = '    if (fresh || sh.getLastRow() === 0) {';
const MUTANTS = [
  ['a row under the headings', DATA, '      var data = [specs[i][1]].concat([specs[i][1]]);'],
  ['no heading row', DATA, '      var data = [];'],
  ['a tab that holds rows is written over', IFNEW, '    if (true) {'],
  ['an empty tab is left without headings', IFNEW, '    if (fresh) {'],
  ['the action says it seeded', PUSH, "      seeded.push(specs[i][0] + ' (seeded 0 rows)');"],
  ['the hint names the action again', "' (paste the connector read, or wait for the IBKR capture)'; }", "' (Seed IBKR Tabs, or paste the connector read)'; }"],
  ['the notice says nothing', " + ' - no sample row is written (1.4.18): the figures come from the IBKR capture or a pasted connector read';", ';']
];
test('C6 every mutant is caught', () => {
  const alive = [];
  for (const [name, from, to] of MUTANTS) {
    eq(NEW.split(from).length, 2, 'the site exists once: ' + name);
    const src = NEW.replace(from, () => to);
    let caught = false;
    for (const f of [checkAction, checkKept, checkAfter, checkGolden, checkHint]) { try { f(src); } catch (e) { caught = true; break; } }
    if (!caught) alive.push(name);
  }
  deq(alive, [], 'mutants alive');
});
console.log((failed ? 'FAIL ' : 'PASS ') + passed + '/' + (passed + failed));
process.exit(failed ? 1 : 0);
