#!/usr/bin/env node
/* tests/test_dp2_v14140_stop_control.js
 * Harness for apps_script/27_Decision_Pages_v2.gs v1.4.14 [STOP-CONTROL] (outside review R6 and the workbook review of
 * Sun 13 Dec 2026: Portfolio_Decision_v2 read 'Broker stop >= dynamic stop on every lot, full quantity: pass' while
 * lots had a working stop under the page's own stop). The line counted lots by their signal code and a lot carries one
 * code, so a lot under STOP HIT, SELL NOW, STOP NEAR or a latched exit - or with unread orders - was never counted.
 * Shims copied from tests/test_dp2_v1490_one_word.js. The v1.4.13 file (OLD, SHA-256 pinned f87e8dad = origin/main
 * 1569d4c) is rebuilt by reversing the enumerated v1.4.14 hunks (tests/js/dp2_edits_v14140.json). Every lot, order and
 * Final_Decisions row is synthetic (the fixture's one equity lot).
 *   C0  oracle: reversal = v1.4.13; versions; both compile; +3 functions, 0 removed; ES5 / ASCII of the new lines
 *   C1  PURE dp2StopControlCore_: every kind of open lot, the margin, the order of the kinds, the two labels
 *   C2  THE DEFECT: a lot under STOP HIT with a working stop below the page's stop - 1.4.13 reads 'pass', 1.4.14 counts it
 *   C3  only the line's text, colour and row height differ from the 1.4.13 page; decisions, actions, e-mails and the return are equal
 *   C4  GOLDEN NEGATIVE: DP2_STOP_CONTROL off = the 1.4.13 page, in every scenario
 *   C5  the other kinds on the page: no working stop, a stop on part of the lot, orders not read, a stop in place
 *   C6  ONE DECISION PER STOCK on: the label says analysis and an open line ends 'analysis, no order'
 *   C7  dp2SelfTest's line and the property
 *   C8  mutants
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
const NEW = HISTORY.v14140Source(fs.readFileSync(NEW_PATH, 'utf8'));   // v1.4.15 delivered: the v1.4.14 file rebuilt
const FIX = JSON.parse(fs.readFileSync(path.join(ROOT, 'tests', 'fixtures', 'dp2_board_2026-11-02.json'), 'utf8'));
const EDITS = JSON.parse(fs.readFileSync(path.join(ROOT, 'tests', 'js', 'dp2_edits_v14140.json'), 'utf8'));
const V14130_SHA256 = 'f87e8dade63f9f023e3b8d3a6b9f54af21aad0f21aaabb35a70096cd86deb9dc';   // v1.4.13 (origin/main 1569d4c)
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
function frstYahoo() {   // a live FRST.US history: about 15.20 until the entry day (26 Oct), then 13.00 - a fresh stop hit
  const ts = [], o = [], h = [], l = [], c = [];
  for (let d = Date.UTC(2026, 8, 1, 14, 30); d <= Date.UTC(2026, 9, 30, 14, 30); d += 86400000) {
    const wd = new Date(d).getUTCDay(); if (wd === 0 || wd === 6) continue;
    const after = d > Date.UTC(2026, 9, 26, 23, 0), base = after ? 13.0 : 15.2 + ((ts.length % 3) - 1) * 0.05;
    ts.push(d / 1000); o.push(base); h.push(base + 0.15); l.push(base - 0.15); c.push(base);
  }
  const body = JSON.stringify({ chart: { result: [{ meta: { regularMarketPrice: 13.0, currency: 'USD', exchangeTimezoneName: 'America/New_York' }, timestamp: ts, indicators: { quote: [{ open: o, high: h, low: l, close: c }] } }] } });
  return { fetch(url) { return /chart\/FRST\b/.test(url) ? { getResponseCode: () => 200, getContentText: () => body } : { getResponseCode: () => 404, getContentText: () => '{}' }; } };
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

/* ============================================================ v1.4.14 battery */
const PDV = 'Portfolio_Decision_v2';
const LABEL = 'Broker stop ' + GE + ' dynamic stop on every lot, full quantity';
const LABEL_FIN = 'Broker stop ' + GE + ' v2 rule stop (analysis) on every lot, full quantity';
const TAIL = ' ' + DOT + ' analysis, no order';
const OLD_OPEN = ' lot(s) to raise / place / complete';
function reverseEdits(src) {
  let s = src;
  for (const [cur, prev] of EDITS) {
    eq(s.split(cur).length - 1, 1, 'exactly one approved v1.4.14 hunk: ' + cur.split('\n')[0].slice(0, 90));
    s = s.replace(cur, () => prev);
  }
  return s;
}
let OLD = null;
try { OLD = reverseEdits(NEW); } catch (e) { OLD = null; }

/* the fixture's one equity lot: 174 sh, entry 15.20 on 26 Oct; frstYahoo() takes it to 13.00, under the page's stop
 * (14.60): the lot's code is STOP_HIT, which outranks RAISE STOP. The capture's two sell orders are edited here. */
function cap(stop, status, qty) {
  const c = clone(FIX.ibkr_capture);
  c.json.orders.orders.forEach(o => {
    o.order_status = status || 'SUBMITTED';
    if (o.order_type === 'STP') {
      o.primary_description = 'SELL ' + (qty || 174) + ' FRST STP ' + stop; o.secondary_description = 'STP ' + stop + ' GTC';
      if (qty) { o.total_shares_qty = qty; o.remaining_shares_qty = qty; }
    }
  });
  return c;
}
const FINAL = finalGrid([['FRST.US', 'HOLD', 'Hold; stop 14.00.', 174, '', 14]]);
const OFF = { DP2_FINAL: 'off' };                                   // the page's own decision: the label names its dynamic stop
/* name -> [build options, the 1.4.13 value, the 1.4.14 value, green?] with ONE DECISION PER STOCK on (the default) */
const SCEN = {
  below:      [() => ({ fetch: frstYahoo(), capture: cap('12.50') }), 'pass', '1 of 1 lot(s): 1 below it', false],
  belowFinal: [() => ({ fetch: frstYahoo(), capture: cap('12.50'), final: FINAL }), 'pass', '1 of 1 lot(s): 1 below it', false],
  inMargin:   [() => ({ fetch: frstYahoo(), capture: cap('14.50') }), 'pass', 'pass', true],          // 0.7% under: inside the RAISE STOP margin
  atMargin:   [() => ({ fetch: frstYahoo(), capture: cap('14.45') }), 'pass', '1 of 1 lot(s): 1 below it', false],   // 14.60 >= 14.45 x 1.01
  inPlace:    [() => ({ fetch: frstYahoo(), capture: cap('14.60') }), 'pass', 'pass', true],
  noStop:     [() => ({ fetch: frstYahoo(), capture: cap('12.50', 'CANCELLED') }), 'pass', '1 of 1 lot(s): 1 no working stop', false],
  partly:     [() => ({ fetch: frstYahoo(), capture: cap('14.60', 'SUBMITTED', 100) }), 'pass', '1 of 1 lot(s): 1 covered in part', false],
  unread:     [() => ({ fetch: frstYahoo(), capture: null }), 'pass', '1 of 1 lot(s): 1 orders not read', false],
  noEngine:   [() => ({ capture: cap('12.50') }), 'pass', '1 of 1 lot(s): 1 no dynamic stop', false]
};
function lineOf(b) {   // the control's row on the rendered page: label, value and the value's colour
  const sh = sheet(b, PDV), hit = cellsWith(sh, /^Broker stop /);
  eq(hit.length, 1, 'one broker-stop line');
  const rc = hit[0][0].split(':').map(Number), r = rc[0], c = rc[1];
  let vc = 0; for (let cc = c + 1; cc <= 16; cc++) if (val(sh, r, cc) !== '') { vc = cc; break; }
  ok(vc > 0, 'the line has a value');
  return { r, c, vc, label: hit[0][1], text: String(val(sh, r, vc)), colour: fmt(sh, r, vc).fg };
}
function strip(b, row) {   // a build without the control's row (its cells and its height), the version text made neutral
  const o = { ret: b.ret, sheets: {}, toasts: b.toasts, logs: b.logs, mails: b.mails };
  for (const n of Object.keys(b.sheets)) {
    const st = clone(b.sheets[n]);
    if (n === PDV && row) { st.cells = st.cells.filter(x => +x.split(':')[0] !== row); delete st.rowH[row]; }   // a longer text may take a second line
    o.sheets[n] = st;
  }
  return JSON.parse(JSON.stringify(o).split('1.4.14').join('1.4.13'));
}
const whole = b => JSON.parse(JSON.stringify({ ret: b.ret, sheets: b.sheets, toasts: b.toasts, logs: b.logs, mails: b.mails, calls: b.calls }).split('1.4.14').join('1.4.13'));
const pure = src => makeEnv(src, { fetch: NO_NET }).ctx;

function checkOracle() {
  ok(OLD !== null, 'the hunks reverse'); eq(sha256(OLD), V14130_SHA256, 'v1.4.13 SHA-256');
  eq(HISTORY.V14130_SHA256, V14130_SHA256, 'history pin'); eq(sha256(HISTORY.v14130Source(NEW)), V14130_SHA256, 'history chain');
  eq(sha256(HISTORY.v14120Source(NEW)), HISTORY.V14120_SHA256, 'the older harnesses chain through it');
  eq(EDITS.length, 6, 'six hunks'); eq(HISTORY.EDITS_V14140.length, 6, 'history reads the same hunks');
  ok(/ \* Version: 1\.4\.14 \(2026-12-13\)/.test(NEW) && /var DP2_VERSION = '1\.4\.14';/.test(NEW), 'version lockstep');
  ok(NEW.indexOf(' *   1.4.14: [STOP-CONTROL]') > 0 && NEW.indexOf(' *   1.4.13: [PD-FOLLOW]') > NEW.indexOf(' *   1.4.14: [STOP-CONTROL]'), 'the new WHY block is first');
  new vm.Script(NEW, { filename: '27_Decision_Pages_v2.gs' }); new vm.Script(OLD, { filename: 'old.gs' });
  const fns = s => new Set((s.match(/^function\s+([A-Za-z_$][\w$]*)/mg) || []).map(x => x.split(/\s+/)[1]));
  const fo = fns(OLD), fn = fns(NEW);
  deq(Array.from(fn).filter(x => !fo.has(x)).sort(), ['dp2StopControlCoreOk_', 'dp2StopControlCore_', 'dp2StopControlOn_'], 'three functions added');
  deq(Array.from(fo).filter(x => !fn.has(x)), [], 'none removed');
  const had = new Map(); OLD.split('\n').forEach(l => had.set(l, (had.get(l) || 0) + 1));
  const added = []; NEW.split('\n').forEach(l => { const k = had.get(l) || 0; if (k) had.set(l, k - 1); else added.push(l); });
  ok(added.length >= 55 && added.length <= 75, 'about 66 lines added: ' + added.length);
  for (const l of added) {
    ok(/^[\x09\x20-\x7e]*$/.test(l), 'ASCII only: ' + l.slice(0, 80));
    ok(!/=>|\blet\s|\bconst\s|`/.test(l), 'ES5 only: ' + l.slice(0, 80));
  }
  // the hunk at the line itself adds one line and keeps the 1.4.13 expression after it, byte for byte
  const at = NEW.indexOf('    dp2StopControlOn_() ? '), nl = NEW.indexOf('\n', at);
  ok(at > 0 && NEW.slice(nl + 1).indexOf("    ['Broker stop " + GE + " dynamic stop on every lot, full quantity', (function () { var n = 0;") === 0, 'the 1.4.13 line follows as the other branch');
}

function checkCore(src) {
  const c = pure(src), f = c.dp2StopControlCore_, X = { stop: 10 };
  const lot = (stop, known, covered, shares) => ({ x: X, ctl: { stop, known: known === undefined ? true : known, covered: covered === undefined ? 5 : covered, shares: shares || 5 } });
  const t = (items, fin, m) => plain(f(items, m === undefined ? 1 : m, !!fin));
  deq(t([]), { label: LABEL, text: 'n/a ' + DASH + ' no equity lot', kind: 'grey' }, 'no lot');
  deq(t(null, true), { label: LABEL_FIN, text: 'n/a ' + DASH + ' no equity lot', kind: 'grey' }, 'no list; no tail on a grey line');
  deq(t([lot(10), lot(12), lot(9.95)]), { label: LABEL, text: 'pass', kind: 'green' }, 'every lot compared, none open');
  deq(t([lot(10)], true), { label: LABEL_FIN, text: 'pass', kind: 'green' }, 'no tail on pass');
  // the margin is the lot's own RAISE STOP margin: page stop >= broker stop x (1 + m%)
  eq(t([lot(9.91)]).text, 'pass', '0.9% under');
  eq(t([lot(9.90)]).text, '1 of 1 lot(s): 1 below it', '1.0% under');
  eq(t([lot(9.6)], false, 5).text, 'pass', 'a wider margin');
  eq(t([lot(9.5)], false, 5).text, '1 of 1 lot(s): 1 below it', 'a wider margin, reached');
  eq(t([lot(9.99)], false, 0).text, '1 of 1 lot(s): 1 below it', 'no margin');
  // one kind per lot, in this order: not read, no stop, part, below
  eq(t([lot(9, false)]).text, '1 of 1 lot(s): 1 orders not read', 'not read outranks the level');
  eq(t([lot(null, false, null)]).text, '1 of 1 lot(s): 1 orders not read', 'not read');
  eq(t([lot(null, true, 0)]).text, '1 of 1 lot(s): 1 no working stop', 'no stop');
  eq(t([lot(0, true, 0)]).text, '1 of 1 lot(s): 1 no working stop', 'a zero level is no stop');
  eq(t([lot(9, true, 2)]).text, '1 of 1 lot(s): 1 covered in part', 'part outranks below: the lot is counted once');
  eq(t([lot(10.5, true, 4.9999)]).text, '1 of 1 lot(s): 1 covered in part', 'part, with the stop above the page\'s');
  eq(t([lot(10.5, true, 5)]).text, 'pass', 'covered in full');
  eq(t([lot(10.5, true, 5 - 1e-12)]).text, 'pass', 'a rounding is not a part');
  eq(t([lot(10.5, true, null)]).text, 'pass', 'no cover figure: the level decides');
  eq(t([lot(9, true, null)]).text, '1 of 1 lot(s): 1 below it', 'no cover figure: the level decides (below)');
  // a lot without a dynamic stop is named, and is no pass
  for (const x of [null, undefined, {}, { stop: 0 }, { stop: -1 }, { stop: NaN }, { stop: null }]) {
    deq(t([{ x, ctl: { stop: 9, known: true, covered: 5, shares: 5 } }]), { label: LABEL, text: '1 of 1 lot(s): 1 no dynamic stop', kind: 'amber' }, 'no dynamic stop: ' + JSON.stringify(x));
  }
  eq(t([lot(10), { x: null }]).text, '1 of 2 lot(s): 1 no dynamic stop', 'one compared and fine, one not compared');
  eq(t([{ x: X }]).text, '1 of 1 lot(s): 1 no working stop', 'a lot with no ctl has no stop');
  // every kind at once, in the order of the line; the count is lots, not kinds
  const all = [lot(10), lot(9), lot(8), lot(null, true, 0), lot(9.95, true, 2), lot(null, false, null), { x: null, ctl: {} }, lot(11)];
  deq(t(all), { label: LABEL, text: '6 of 8 lot(s): 2 below it, 1 no working stop, 1 covered in part, 1 orders not read, 1 no dynamic stop', kind: 'amber' }, 'every kind');
  deq(t(all, true), { label: LABEL_FIN, text: '6 of 8 lot(s): 2 below it, 1 no working stop, 1 covered in part, 1 orders not read, 1 no dynamic stop' + TAIL, kind: 'amber' }, 'every kind, final decision on');
  // the lots the 1.4.13 line never counted: their code names something else
  for (const code of ['STOP_HIT', 'SELL_NOW', 'STOP_NEAR', 'EXIT_LATCHED', 'TP_WATCH', 'HOLD', 'HOLD_BE', 'HOLD_BROKER_UNKNOWN']) {
    const it = lot(9); it.sig = { code };
    eq(t([it]).text, '1 of 1 lot(s): 1 below it', 'the code is not read: ' + code);
  }
  eq(c.dp2StopControlCoreOk_(), true, 'self-check core');
  eq(c.DP2X.RAISE_MIN_PCT, 1, 'the margin the page passes');
}

function checkDefect(src) {
  // 1.4.13: a working stop 14% under the page's own stop, and the line reads 'pass' - the lot's code is STOP_HIT
  const o = buildWith(OLD, 'pd', Object.assign({ props: OFF }, SCEN.below[0]())), lo = lineOf(o);
  deq(o.ret.exits.map(e => [e.symbol, e.signal, e.stop, e.last]), [['FRST.US', 'STOP_HIT', 14.6, 13]], 'the lot is under the page\'s stop');
  deq([lo.label, lo.text], [LABEL, 'pass'], 'the 1.4.13 line');
  const n = buildWith(src, 'pd', Object.assign({ props: OFF }, SCEN.below[0]())), ln = lineOf(n), C = n.env.ctx.DP2C;
  deq(n.ret.exits, o.ret.exits, 'the same lot, code and stop');
  deq([ln.label, ln.text, ln.colour], [LABEL, '1 of 1 lot(s): 1 below it', C.amber], 'the 1.4.14 line');
  eq(lo.colour, C.green, '1.4.13 showed it green');
  deq([ln.r, ln.c, ln.vc], [lo.r, lo.c, lo.vc], 'the same cells');
}

function checkOnlyTheLine(src) {
  for (const name of ['below', 'belowFinal', 'noStop', 'partly', 'unread', 'noEngine', 'inPlace']) {
    for (const props of [{}, OFF]) {
      const mk = () => Object.assign({ props: Object.assign({}, props) }, SCEN[name][0]());
      const o = buildWith(OLD, 'both', mk()), n = buildWith(src, 'both', mk()), row = lineOf(o).r;
      eq(lineOf(n).r, row, name + ': the line stays on its row');
      deq(strip(n, row), strip(o, row), name + (props.DP2_FINAL ? ' (final off)' : '') + ': everything but the line equals 1.4.13');
      const v13 = x => JSON.parse(JSON.stringify(x).split('1.4.14').join('1.4.13'));   // the version printed in a footer or an e-mail
      deq(v13(n.mails), o.mails, name + ': the same e-mails'); deq(v13(n.ret), o.ret, name + ': the same return');
      const cells = st => st.cells.filter(x => +x.split(':')[0] === row).map(x => { const i = x.indexOf('='); return [x.slice(0, i), JSON.parse(x.slice(i + 1))]; });
      const co = cells(o.sheets[PDV]), cn = cells(n.sheets[PDV]);
      eq(cn.length, co.length, name + ': the row keeps its cells');
      const ln = lineOf(n), long = ln.text.length > 34;   // the panel's own rule for every value (dp2KV_, 1.2.27)
      for (let i = 0; i < co.length; i++) {
        eq(cn[i][0], co[i][0], name + ': cell order');
        const a = Object.assign({}, co[i][1]), b = Object.assign({}, cn[i][1]), valueCell = +cn[i][0].split(':')[1] >= ln.vc;
        if (valueCell) { deq([b.ha, b.wrap], [long ? 'left' : 'right', long], name + ': a long value wraps, left-aligned, in ' + cn[i][0]); delete a.ha; delete b.ha; delete a.wrap; delete b.wrap; }
        delete a.v; delete b.v; delete a.fg; delete b.fg;
        deq(b, a, name + ': only the text, its colour and its wrapping change in ' + cn[i][0]);
      }
      eq(n.sheets[PDV].rowH[row], long ? 40 : 22, name + ': the row height follows the length of the value');
    }
  }
}

function checkGolden(src) {
  for (const word of ['off', '0', 'false', 'no', 'OFF', ' off ']) {
    const mk = () => Object.assign({ props: { DP2_STOP_CONTROL: word } }, SCEN.below[0]());
    deq(whole(buildWith(src, 'both', mk())), whole(buildWith(OLD, 'both', mk())), 'DP2_STOP_CONTROL = ' + JSON.stringify(word) + ' is the 1.4.13 build');
  }
  for (const name of Object.keys(SCEN)) {
    for (const extra of [{}, OFF]) {
      const mk = () => Object.assign({ props: Object.assign({ DP2_STOP_CONTROL: 'off' }, extra) }, SCEN[name][0]());
      const n = buildWith(src, 'pd', mk()), o = buildWith(OLD, 'pd', mk());
      deq(whole(n), whole(o), name + (extra.DP2_FINAL ? ' (final off)' : '') + ': off is the 1.4.13 page, cell for cell and call for call');
      eq(lineOf(n).text, SCEN[name][1], name + ': the 1.4.13 value');
    }
  }
}

function checkKinds(src) {
  for (const name of Object.keys(SCEN)) {
    const s = SCEN[name];
    const on = buildWith(src, 'pd', s[0]()), lf = lineOf(on), C = on.env.ctx.DP2C;
    deq([lf.label, lf.text, lf.colour], [LABEL_FIN, s[2] + (s[3] ? '' : TAIL), s[3] ? C.green : C.amber], name + ': ONE DECISION PER STOCK on');
    const off = buildWith(src, 'pd', Object.assign({ props: OFF }, s[0]())), lo = lineOf(off);
    deq([lo.label, lo.text, lo.colour], [LABEL, s[2], s[3] ? C.green : C.amber], name + ': the page\'s own decision');
    eq(lineOf(buildWith(OLD, 'pd', s[0]())).text, s[1], name + ': what 1.4.13 read');
  }
  // the line counts what the lot's signal was given, whatever the final decision says of the lot
  const b = buildWith(src, 'pd', SCEN.belowFinal[0]()), sh = sheet(b, PDV);
  ok(cellsWith(sh, /^FINAL: HOLD \(Today Action Plan\)/).length === 1, 'the final decision is HOLD');
  ok(cellsWith(sh, /stop of record\n[\s\S]*v2 rule 14\.60 \(analysis\)/).length === 1, 'the lot\'s own cell names the same stop as analysis');
  ok(!actionLines(sh).some(x => /raise|place a stop/i.test(x)), 'the line adds no action');
}

function checkSelf(src) {
  const c = pure(src);
  eq(c.dp2StopControlOn_(), true, 'default on');
  for (const off of ['0', 'off', 'false', 'no', 'Off', ' no ']) eq(makeEnv(src, { fetch: NO_NET, props: { DP2_STOP_CONTROL: off } }).ctx.dp2StopControlOn_(), false, off);
  for (const on of ['yes', '1', 'on', '']) eq(makeEnv(src, { fetch: NO_NET, props: { DP2_STOP_CONTROL: on } }).ctx.dp2StopControlOn_(), true, 'any other word = on: ' + on);
  ok(src.indexOf("checks.push({ name: 'v1.4.14 core: the broker-stop control is counted from the levels (DP2_STOP_CONTROL: ' + (dp2StopControlOn_() ? 'on' : 'off') + ')', ok: dp2StopControlCoreOk_() });") > 0, 'self-test line');
  // dp2SelfTest's line is worth its place: the self-check fails when the rule is broken
  let tried = 0;
  for (const [from, to] of [["    else if (!c.stop) none++;", "    else if (!c.stop) n = n;"],
                            ["    else if (x.stop >= c.stop * (1 + (raiseMinPct || 0) / 100)) low++;", "    else if (false) low++;"],
                            ["    if (c.known === false) unread++;\n", "    if (c.known === false) n = n;\n"],
                            ["(finOn ? 'v2 rule stop (analysis)' : 'dynamic stop')", "'dynamic stop'"],
                            ["  else if (!open && !na) { text = 'pass'; kind = 'green'; }", "  else if (!open) { text = 'pass'; kind = 'green'; }"]]) {
    if (src.split(from).length !== 2) continue;   // a mutant of this very site: the other checks answer for it
    tried++;
    eq(pure(src.replace(from, () => to)).dp2StopControlCoreOk_(), false, 'the self-check notices: ' + to.trim().slice(0, 40));
  }
  ok(tried >= 4, 'the self-check was tried against a broken rule');
  eq(src.split('dp2StopControlCore_(exitItems, DP2X.RAISE_MIN_PCT, fin.on)').length, 2, 'one call on the page');
  eq(src.split('item.ctl = { stop: stopForLot, known: ib.ordersKnown, covered: lotCov, shares: l.shares };').length, 2, 'the lot keeps what its signal was given');
}

function battery(label) {
  test(label + 'C0 oracle: the v1.4.13 file + six hunks; versions; +3 functions; ES5 / ASCII', checkOracle);
  test(label + 'C1 the pure rule: every kind, the margin, the order, the labels', () => checkCore(NEW));
  test(label + 'C2 the defect: STOP HIT with a working stop below the page\'s stop', () => checkDefect(NEW));
  test(label + 'C3 only the line differs from the 1.4.13 page', () => checkOnlyTheLine(NEW));
  test(label + 'C4 golden negative: DP2_STOP_CONTROL off = the 1.4.13 page', () => checkGolden(NEW));
  test(label + 'C5 / C6 every kind on the page, with the final decision on and off', () => checkKinds(NEW));
  test(label + 'C7 the property and the self-test line', () => checkSelf(NEW));
}
const digest = () => sha256(JSON.stringify(Object.keys(SCEN).map(k => { const b = buildWith(NEW, 'pd', SCEN[k][0]()); return [k, b.sheets[PDV].cells]; })));
battery('');
const d1 = digest();
battery('(2) ');
test('the battery is deterministic', () => eq(digest(), d1, 'two runs, one digest'));

const MUTANTS = [
  ['the code is read again', "    if (c.known === false) unread++;\n", "    if (it.sig && it.sig.code !== 'RAISE_STOP') continue;\n    if (c.known === false) unread++;\n"],
  ['unread orders pass', "    if (c.known === false) unread++;\n    else if (!c.stop) none++;", "    if (c.known === false) n = n;\n    else if (!c.stop) none++;"],
  ['no stop passes', "    else if (!c.stop) none++;", "    else if (!c.stop) n = n;"],
  ['a part passes', "c.covered > 0 && c.covered < c.shares - 1e-9) part++;", "c.covered > 0 && c.covered < c.shares - 1e-9) n = n;"],
  ['no margin', "    else if (x.stop >= c.stop * (1 + (raiseMinPct || 0) / 100)) low++;", "    else if (x.stop >= c.stop) low++;"],
  ['strictly above', "    else if (x.stop >= c.stop * (1 + (raiseMinPct || 0) / 100)) low++;", "    else if (x.stop > c.stop * (1 + (raiseMinPct || 0) / 100) + 0.2) low++;"],
  ['a lot without a dynamic stop passes', "    if (!x || !(x.stop > 0)) { na++; continue; }", "    if (!x || !(x.stop > 0)) { continue; }"],
  ['pass with a lot not compared', "  else if (!open && !na) { text = 'pass'; kind = 'green'; }", "  else if (!open) { text = 'pass'; kind = 'green'; }"],
  ['pass without a lot', "  if (!n && !na) { text = 'n/a \\u2014 no equity lot'; kind = 'grey'; }\n  else if", "  if"],
  ['the count is of kinds', "(open + na) + ' of ' + (n + na) + ' lot(s): '", "bits.length + ' of ' + (n + na) + ' lot(s): '"],
  ['the total leaves out the lots not compared', "(open + na) + ' of ' + (n + na) + ' lot(s): '", "(open + na) + ' of ' + n + ' lot(s): '"],
  ['no tail under the final decision', "  if (finOn && kind === 'amber') text +=", "  if (false && kind === 'amber') text +="],
  ['the tail on a pass', "  if (finOn && kind === 'amber') text +=", "  if (finOn) text +="],
  ['the label does not say analysis', "(finOn ? 'v2 rule stop (analysis)' : 'dynamic stop')", "(finOn ? 'dynamic stop' : 'dynamic stop')"],
  ['the label always says analysis', "(finOn ? 'v2 rule stop (analysis)' : 'dynamic stop')", "(true ? 'v2 rule stop (analysis)' : 'dynamic stop')"],
  ['an open line is green', "c.kind === 'green' ? DP2C.green : (c.kind === 'grey' ? DP2C.grey : DP2C.amber)", "c.kind !== 'grey' ? DP2C.green : DP2C.grey"],
  ['the page ignores the final decision', "dp2StopControlCore_(exitItems, DP2X.RAISE_MIN_PCT, fin.on)", "dp2StopControlCore_(exitItems, DP2X.RAISE_MIN_PCT, false)"],
  ['the page passes no margin', "dp2StopControlCore_(exitItems, DP2X.RAISE_MIN_PCT, fin.on)", "dp2StopControlCore_(exitItems, 0, fin.on)"],
  ['the property is not read', "    dp2StopControlOn_() ? (function (c) {", "    true ? (function (c) {"],
  ['the property is read backwards', "function dp2StopControlOn_() { return !/^(0|off|false|no)$/i", "function dp2StopControlOn_() { return /^(0|off|false|no)$/i"],
  ['the lot is given the position\'s stop, not its own', "item.ctl = { stop: stopForLot, known: ib.ordersKnown, covered: lotCov, shares: l.shares };", "item.ctl = { stop: brokerStop, known: true, covered: lotCov, shares: l.shares };"],
  ['the lot is given no cover', "item.ctl = { stop: stopForLot, known: ib.ordersKnown, covered: lotCov, shares: l.shares };", "item.ctl = { stop: stopForLot, known: ib.ordersKnown, covered: null, shares: l.shares };"],
  ['the self-check always passes', "    return a.text === 'pass' && a.kind === 'green' && a.label ===", "    return true || a.label ==="]
];
test('C8 mutants: ' + MUTANTS.length + ' changes, each caught', () => {
  for (const [name, from, to] of MUTANTS) {
    eq(NEW.split(from).length, 2, 'mutant site unique: ' + name);
    const M = NEW.replace(from, () => to);
    let caught = false;
    try { new vm.Script(M, { filename: 'mutant.gs' }); checkCore(M); checkSelf(M); checkDefect(M); checkKinds(M); checkGolden(M); checkOnlyTheLine(M); } catch (e) { caught = true; }
    ok(caught, 'mutant survived: ' + name);
  }
});

console.log((failed ? 'FAIL ' : 'PASS ') + passed + '/' + (passed + failed));
process.exit(failed ? 1 : 0);
