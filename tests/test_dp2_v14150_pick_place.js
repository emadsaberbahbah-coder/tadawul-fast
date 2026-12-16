#!/usr/bin/env node
/* tests/test_dp2_v14150_pick_place.js
 * Harness for apps_script/27_Decision_Pages_v2.gs v1.4.15 [PICK-PLACE] (owner, Sun 13 Dec 2026: the Today Action
 * Plan's buy 'is not showing in other investment pages'). The plan's buy was a qualified name without a seat: the
 * engine withholds a seat until a name has qualified on three days, the Daily Plan does not wait. The header said BUY,
 * the name's row in ALL QUALIFIED said 'awaiting 1/3', and nothing joined the two.
 * Shims copied from tests/test_dp2_v14140_stop_control.js. The v1.4.14 file (OLD, SHA-256 pinned 8c79b242 = origin/main
 * afcabf9) is rebuilt by reversing the enumerated v1.4.15 hunks (tests/js/dp2_edits_v14150.json). Every
 * Final_Decisions row is synthetic; the names are the fixture's qualified names and invented ones.
 *   C0  oracle: reversal = v1.4.14; versions; both compile; +3 functions, 0 removed; ES5 / ASCII of the new lines
 *   C1  PURE dp2PickPlaces_ and dp2FinalToday_'s second argument
 *   C2  THE GAP: a buy of the plan that is a qualified name without a seat - 1.4.14 joins nothing, 1.4.15 says where
 *       it stands on the header's BUY line and marks its row in ALL QUALIFIED
 *   C3  only those cells differ from the 1.4.14 build; seats, sizes, alerts, e-mails, the return and
 *       Portfolio_Decision_v2 are equal
 *   C4  GOLDEN NEGATIVE: DP2_PICK_PLACE off, the final decisions off, old or missing = the 1.4.14 build
 *   C5  the other kinds: a seated buy, a buy on no list, a sale, no order, two buys, a long reason, no rank
 *   C6  the property and dp2SelfTest's line
 *   C7  mutants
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
const NEW = HISTORY.v14150Source(fs.readFileSync(NEW_PATH, 'utf8'));   // v1.4.16 delivered: the v1.4.15 file rebuilt
const FIX = JSON.parse(fs.readFileSync(path.join(ROOT, 'tests', 'fixtures', 'dp2_board_2026-11-02.json'), 'utf8'));
const EDITS = JSON.parse(fs.readFileSync(path.join(ROOT, 'tests', 'js', 'dp2_edits_v14150.json'), 'utf8'));
const V14140_SHA256 = '8c79b242bb0b6e5b7aa23ccd57f345d88836fba0e37187787687991c0c507bd4';   // v1.4.14 (origin/main afcabf9)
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

/* ============================================================ v1.4.15 battery */
const T10 = 'Top_10_Investments_v2', PDV = 'Portfolio_Decision_v2';
const GREEN = '#1a7f37', RED = '#b42318', INK = '#14202b';
const Q_HEAD_OLD = 'Why not selected / tags', Q_HEAD_NEW = 'Final decision / why not selected / tags';
function reverseEdits(src) {
  let s = src;
  for (const [cur, prev] of EDITS) {
    eq(s.split(cur).length - 1, 1, 'exactly one approved v1.4.15 hunk: ' + cur.split('\n')[0].slice(0, 90));
    s = s.replace(cur, () => prev);
  }
  return s;
}
let OLD = null;
try { OLD = reverseEdits(NEW); } catch (e) { OLD = null; }

/* The fixture's main page: ten seats and fourteen qualified names; SHG.US is rank 11 'awaiting confirmation (1/3
 * days)' and AER.US rank 13 'awaiting confirmation (2/3 days)', neither with a seat; ITRN.US is seat 1. */
const TODO = 'Buy 12 shares with a limit between 40.00 and 41.00; place the stop at 37.50.';
const PICK = ['SHG.US', 'BUY', TODO, 12, '40.00 - 41.00', 37.5, 1840];
const PLACE = 'no seat below yet: rank 11 in ALL QUALIFIED (awaiting confirmation (1/3 days)), marked FINAL: BUY there';
const NOLIST = "on none of this page's lists";
const SCEN = {
  gap:    () => ({ final: finalGrid([PICK, ['ITRN.US', 'WATCH', ''], ['AER.US', 'WATCH', '']]) }),
  seated: () => ({ final: finalGrid([['ITRN.US', 'BUY', 'Buy 3 shares.', 3, '30.00 - 31.00', 28, 900], ['SHG.US', 'WATCH', '']]) }),
  nolist: () => ({ final: finalGrid([['ZZZ.US', 'BUY', 'Buy 9 shares.', 9, '5.00 - 5.10', 4.5, 170]]) }),
  sell:   () => ({ final: finalGrid([['AER.US', 'SELL', 'Sell all 5.', 5], ['SHG.US', 'WATCH', '']]) }),
  none:   () => ({ final: finalGrid([['ITRN.US', 'WATCH', ''], ['SHG.US', 'DO NOT INVEST', '']]) }),
  three:  () => ({ final: finalGrid([PICK, ['ZZZ.US', 'BUY', 'Buy 9 shares.', 9, '5.00 - 5.10', 4.5, 170], ['ITRN.US', 'BUY', 'Buy 3 shares.', 3, '30.00 - 31.00', 28, 900], ['AER.US', 'SELL', 'Sell all 5.', 5]]) })
};
const neutral = s => s.split('1.4.15').join('1.4.14');
const whole = b => JSON.parse(neutral(JSON.stringify({ ret: b.ret, sheets: b.sheets, toasts: b.toasts, logs: b.logs, mails: b.mails, calls: b.calls })));
const pure = src => makeEnv(src, { fetch: NO_NET }).ctx;
const cellMap = b => { const m = new Map(); for (const line of b.sheets[T10].cells) { const i = line.indexOf('='); m.set(line.slice(0, i), JSON.parse(neutral(line.slice(i + 1)))); } return m; };
function page(b) {   // the rows this version touches
  const sh = sheet(b, T10);
  const qTitle = rowsWhere(sh, 1, v => /^ALL QUALIFIED/.test(v))[0], qHdr = qTitle + 2;
  const rows = {};
  for (let r = qHdr + 1; String(val(sh, r, 2)) !== ''; r++) rows[String(val(sh, r, 2)).split(' ' + DOT + ' ')[0]] = r;
  const line = (d, sym) => { const at = rowsWhere(sh, 1, v => v.indexOf(d + '  ' + sym + ' ' + DASH + ' ') === 0); return at.length === 1 ? String(val(sh, at[0], 1)) : (at.length ? 'x' + at.length : ''); };
  const lineRow = (d, sym) => rowsWhere(sh, 1, v => v.indexOf(d + '  ' + sym + ' ' + DASH + ' ') === 0)[0];
  return { sh, qHdr, rows, line, lineRow, head: String(val(sh, qHdr, 15)), last: sym => String(val(sh, rows[sym], 15)),
           marks: sym => [1, 2, 3, 15, 16].map(c => (fmt(sh, rows[sym], c).fg || '') + '/' + (fmt(sh, rows[sym], c).fw || '')).join(' '),
           rest: sym => [4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14].map(c => (fmt(sh, rows[sym], c).fg || '') + '/' + (fmt(sh, rows[sym], c).fw || '')).join(' ') };
}
const MARK = (col) => [1, 2, 3, 15, 16].map(() => col + '/bold').join(' ');
const PLAIN = [1, 2, 3, 15, 16].map(() => INK + '/').join(' ');
const PLAIN_REST = [4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14].map(() => INK + '/').join(' ');

function checkOracle() {
  ok(OLD !== null, 'the hunks reverse'); eq(sha256(OLD), V14140_SHA256, 'v1.4.14 SHA-256');
  eq(HISTORY.V14140_SHA256, V14140_SHA256, 'history pin'); eq(sha256(HISTORY.v14140Source(NEW)), V14140_SHA256, 'history chain');
  eq(sha256(HISTORY.v14130Source(NEW)), HISTORY.V14130_SHA256, 'the older harnesses chain through it');
  eq(EDITS.length, 9, 'nine hunks'); eq(HISTORY.EDITS_V14150.length, 9, 'history reads the same hunks');
  ok(/ \* Version: 1\.4\.15 \(2026-12-13\)/.test(NEW) && /var DP2_VERSION = '1\.4\.15';/.test(NEW), 'version lockstep');
  ok(NEW.indexOf(' *   1.4.15: [PICK-PLACE]') > 0 && NEW.indexOf(' *   1.4.14: [STOP-CONTROL]') > NEW.indexOf(' *   1.4.15: [PICK-PLACE]'), 'the new WHY block is first');
  new vm.Script(NEW, { filename: '27_Decision_Pages_v2.gs' }); new vm.Script(OLD, { filename: 'old.gs' });
  const fns = s => new Set((s.match(/^function\s+([A-Za-z_$][\w$]*)/mg) || []).map(x => x.split(/\s+/)[1]));
  const fo = fns(OLD), fn = fns(NEW);
  deq(Array.from(fn).filter(x => !fo.has(x)).sort(), ['dp2PickPlaceCoreOk_', 'dp2PickPlaceOn_', 'dp2PickPlaces_'], 'three functions added');
  deq(Array.from(fo).filter(x => !fn.has(x)), [], 'none removed');
  const had = new Map(); OLD.split('\n').forEach(l => had.set(l, (had.get(l) || 0) + 1));
  const added = []; NEW.split('\n').forEach(l => { const k = had.get(l) || 0; if (k) had.set(l, k - 1); else added.push(l); });
  ok(added.length >= 70 && added.length <= 90, 'about 80 lines added: ' + added.length);
  for (const l of added) {
    ok(/^[\x09\x20-\x7e]*$/.test(l), 'ASCII only: ' + l.slice(0, 80));
    ok(!/=>|\blet\s|\bconst\s|`/.test(l), 'ES5 only: ' + l.slice(0, 80));
  }
  // the engine's table is read, never written: no hunk names the main page or a setter on it
  for (const [cur] of EDITS) ok(cur.indexOf('SHEET_TOP10') < 0 && cur.indexOf("'Top_10_Investments'") < 0, 'no hunk touches the main page');
  // Portfolio_Decision_v2's builder is not in any hunk
  const pd = NEW.indexOf('function buildPortfolioDecisionV2'), pdOld = OLD.indexOf('function buildPortfolioDecisionV2');
  ok(pd > 0 && pdOld > 0, 'the holdings page builder is there');
}

function checkCore(src) {
  const c = pure(src);
  const fin = { on: true, ok: true, at: '2026-11-02 09:00', rows: { 'AAA.US': { decision: 'BUY', todo: 'Buy 1.' }, 'PPP.US': { decision: 'BUY', todo: 'Buy 2.', cost: 1500 },
    'ZZZ.US': { decision: 'BUY', todo: 'Buy 3.' }, 'QQQ.US': { decision: 'WATCH', todo: '' }, 'RRR.US': { decision: 'SELL', todo: 'Sell all.' }, 'HHH.US': { decision: 'HOLD', todo: 'Hold.' } } };
  const seats = [{ 'Symbol': 'AAA.US' }, { 'Symbol': ' hhh.us ' }, { 'Symbol': '' }];
  const why = 'stability: awaiting confirmation (1/3 days) ' + DASH + ' qualified on merit, seat withheld until confirmed';
  const qual = [{ 'Rank': 1, 'Symbol': 'AAA.US', 'Why Not Selected': 'selected' }, { 'Rank': 2, 'Symbol': ' ppp.us', 'Why Not Selected': why },
    { 'Rank': 3, 'Symbol': 'QQQ.US', 'Why Not Selected': '' }, { 'Rank': 4, 'Symbol': 'NNN.US', 'Why Not Selected': 'sector cap' }, { 'Rank': 5, 'Symbol': 'RRR.US', 'Why Not Selected': '' },
    { 'Rank': 9, 'Symbol': 'PPP.US', 'Why Not Selected': 'a second row of the same name' }, { 'Rank': 6, 'Symbol': '', 'Why Not Selected': '' }];
  const p = plain(c.dp2PickPlaces_(fin, seats, qual));
  const place = 'no seat below yet: rank 2 in ALL QUALIFIED (awaiting confirmation (1/3 days)), marked FINAL: BUY there';
  deq(p, { on: true, by: { 'PPP.US': place, 'ZZZ.US': NOLIST }, rows: { 'AAA.US': 'BUY', 'PPP.US': 'BUY', 'QQQ.US': 'WATCH', 'NNN.US': 'n/a', 'RRR.US': 'SELL' } },
    'buys without a seat are placed; every qualified name carries its decision; the first row of a name counts; a sale, a hold and a seated buy are not placed');
  // the reason: up to its dash, without the word 'stability:', cut at 90 characters; a hyphen inside a word is kept
  const one = (rank, w) => plain(c.dp2PickPlaces_({ on: true, ok: true, rows: { 'PPP.US': { decision: 'BUY', todo: '' } } }, [], [{ 'Rank': rank, 'Symbol': 'PPP.US', 'Why Not Selected': w }])).by['PPP.US'];
  eq(one(7, ''), 'no seat below yet: rank 7 in ALL QUALIFIED, marked FINAL: BUY there', 'no reason');
  eq(one('', 'sector cap'), 'no seat below yet: in ALL QUALIFIED (sector cap), marked FINAL: BUY there', 'no rank');
  eq(one(DASH, 'FAST-TRACK - held'), 'no seat below yet: in ALL QUALIFIED (FAST-TRACK), marked FINAL: BUY there', 'a rank that is not a number; a plain dash ends the reason, a hyphen does not');
  eq(one(3, 'Stability: GRACE (1/3 missed) – kept'), 'no seat below yet: rank 3 in ALL QUALIFIED (GRACE (1/3 missed)), marked FINAL: BUY there', 'an en dash too');
  eq(one(3, 'x'.repeat(120)), 'no seat below yet: rank 3 in ALL QUALIFIED (' + 'x'.repeat(87) + '...), marked FINAL: BUY there', 'cut at 90');
  eq(one(3, 'x'.repeat(90)), 'no seat below yet: rank 3 in ALL QUALIFIED (' + 'x'.repeat(90) + '), marked FINAL: BUY there', '90 fits');
  // off, old, missing: nothing
  for (const f of [null, undefined, { on: false, ok: false, rows: {} }, { on: true, ok: false, rows: fin.rows }, { on: false, ok: true, rows: fin.rows }])
    deq(plain(c.dp2PickPlaces_(f, seats, qual)), { on: false, by: {}, rows: {} }, 'not current: ' + String(JSON.stringify(f)).slice(0, 40));
  deq(plain(c.dp2PickPlaces_(fin, null, null)), { on: true, by: { 'AAA.US': NOLIST, 'PPP.US': NOLIST, 'ZZZ.US': NOLIST }, rows: {} }, 'a page without seats and without a qualified list');
  deq(plain(c.dp2PickPlaces_({ on: true, ok: true, rows: {} }, seats, qual)).by, {}, 'no decision, no place');
  // the header's lines: a place goes on its BUY line and nowhere else
  const t0 = plain(c.dp2FinalToday_(fin)), t = plain(c.dp2FinalToday_(fin, p.by));
  eq(t.lines.length, t0.lines.length); eq(t.chip, t0.chip); eq(t.kind, t0.kind);
  const texts = x => x.lines.map(l => l.t);
  deq(texts(t).filter((l, i) => l !== texts(t0)[i]), ['BUY  PPP.US ' + DASH + ' Buy 2. (≈ 1,500 SAR) ' + DOT + ' ' + place, 'BUY  ZZZ.US ' + DASH + ' Buy 3. ' + DOT + ' ' + NOLIST], 'two lines gain their place, after the cost');
  deq(t.lines.map(l => [l.color, l.bold]), t0.lines.map(l => [l.color, l.bold]), 'colours and weights as before');
  deq(plain(c.dp2FinalToday_(fin, {})), t0, 'no place: the 1.4.14 lines'); deq(plain(c.dp2FinalToday_(fin, null)), t0);
  deq(plain(c.dp2FinalToday_(fin, { 'RRR.US': 'x', 'QQQ.US': 'x', 'HHH.US': 'x', 'toString': 'x' })), t0, 'a place is for a BUY line only');
  eq(c.dp2FinalToday_({ on: true, ok: false, rows: {} }, p.by), null, 'not current: no header lines at all');
  const odd = { on: true, ok: true, at: 'x', rows: { 'constructor': { decision: 'BUY', todo: 'Buy.' } } };
  deq(plain(c.dp2FinalToday_(odd, {})), plain(c.dp2FinalToday_(odd)), 'only a place that was given is written');
  eq(c.dp2PickPlaceCoreOk_(), true, 'self-check');
}

function checkGap(src) {
  const o = page(buildWith(OLD, 't10', SCEN.gap())), n = page(buildWith(src, 't10', SCEN.gap()));
  const buy = 'BUY  SHG.US ' + DASH + ' ' + TODO + ' (≈ 1,840 SAR)';
  // 1.4.14: the order on the header, 'awaiting' in the list, nothing joining them
  eq(o.line('BUY', 'SHG.US'), buy); eq(o.head, Q_HEAD_OLD); eq(o.last('SHG.US'), 'awaiting confirmation (1/3 days)'); eq(o.marks('SHG.US'), PLAIN);
  ok(cellsWith(o.sh, /FINAL: BUY/).length === 0, '1.4.14: the page never says BUY beside the name');
  // 1.4.15
  eq(n.line('BUY', 'SHG.US'), buy + ' ' + DOT + ' ' + PLACE, 'the header says where the name stands');
  eq(n.head, Q_HEAD_NEW); eq(n.last('SHG.US'), 'FINAL: BUY ' + DOT + ' awaiting confirmation (1/3 days)'); eq(n.marks('SHG.US'), MARK(GREEN), 'green and bold: #, name, last cell');
  eq(n.rest('SHG.US'), PLAIN_REST, 'the figures of the row keep their ink');
  eq(String(val(n.sh, n.rows['SHG.US'], 13)), 'awaiting 1/3', 'the Stability cell is the engine\'s, unchanged');
  eq(n.last('ITRN.US'), 'FINAL: WATCH ' + DOT + ' selected'); eq(n.last('AER.US'), 'FINAL: WATCH ' + DOT + ' awaiting confirmation (2/3 days)');
  eq(n.last('PFLT.US'), 'FINAL: n/a ' + DOT + ' sector cap', 'a name without a row on Final_Decisions'); eq(n.last('T82U.SI'), 'FINAL: n/a ' + DOT + ' FLIP(strict)');
  for (const sym of Object.keys(n.rows)) if (sym !== 'SHG.US') { eq(n.marks(sym), PLAIN, 'only a BUY or a SELL is coloured: ' + sym); ok(/^FINAL: (WATCH|n\/a) /.test(n.last(sym)), sym + ': ' + n.last(sym)); }
  eq(Object.keys(n.rows).length, 14, 'fourteen qualified rows'); deq(Object.keys(n.rows), Object.keys(o.rows), 'the same names in the same order');
  eq(cellsWith(n.sh, /FINAL: BUY/).length, 2, 'BUY is said twice: on the header line and beside the name');
  // the name holds no seat on either build: the seats table is the engine's
  const seatHdr = rowsWhere(n.sh, 2, v => v === 'Symbol ' + DOT + ' name')[0];
  ok(seatHdr < n.qHdr, 'the seats table is above'); for (let r = seatHdr + 1; r < seatHdr + 11; r++) ok(String(val(n.sh, r, 2)).indexOf('SHG.US') < 0, 'no seat is invented');
  ok(cellsWith(n.sh, /^Decision Pages v2 /).some(x => x[1].indexOf('Decision Pages v2 ' + (src === OLD ? '1.4.14' : '1.4.15') + ' ') === 0), 'the footer names the version');
}

function checkOnlyThose(src) {
  for (const k of Object.keys(SCEN)) {
    const bo = buildWith(OLD, 'both', SCEN[k]()), bn = buildWith(src, 'both', SCEN[k]());
    const o = whole(bo), n = whole(bn);
    deq(n.ret, o.ret, k + ': the return'); deq(n.mails, o.mails, k + ': e-mails'); deq(n.toasts, o.toasts, k + ': toasts'); deq(n.logs, o.logs, k + ': logs');
    for (const name of Object.keys(o.sheets)) if (name !== T10) deq(n.sheets[name], o.sheets[name], k + ': sheet ' + name + ' is untouched');
    deq(Object.keys(n.sheets), Object.keys(o.sheets), k + ': the same sheets');
    const so = Object.assign({}, o.sheets[T10]), sn = Object.assign({}, n.sheets[T10]); delete so.cells; delete sn.cells;
    deq(sn, so, k + ': merges, borders, row heights, widths, charts');
    const co = cellMap(bo), cn = cellMap(bn), pg = page(bn), diff = [];
    deq(Array.from(cn.keys()).sort(), Array.from(co.keys()).sort(), k + ': the same cells exist');
    for (const [key, x] of cn) if (JSON.stringify(x) !== JSON.stringify(co.get(key))) diff.push(key);
    const allowed = new Map();   // cell -> the fields that may differ
    allowed.set(pg.qHdr + ':15', ['v']);
    const fin = SCEN[k]().final.slice(1);
    for (const sym of Object.keys(pg.rows)) {
      const f = fin.filter(r => r[0] === sym)[0], dec = f ? f[1] : 'n/a', r = pg.rows[sym];
      allowed.set(r + ':15', dec === 'BUY' || dec === 'SELL' ? ['v', 'fg', 'fw'] : ['v']);
      if (dec === 'BUY' || dec === 'SELL') for (const c of [1, 2, 3, 16]) allowed.set(r + ':' + c, ['fg', 'fw']);
    }
    for (const f of fin) if (f[1] === 'BUY' && !/^ITRN/.test(f[0])) allowed.set(pg.lineRow('BUY', f[0]) + ':1', ['v']);
    for (const key of diff) {
      ok(allowed.has(key), k + ': an unexpected cell differs: ' + key + ' ' + JSON.stringify(cn.get(key)).slice(0, 160));
      const a = cn.get(key), b = co.get(key), fields = Array.from(new Set(Object.keys(a).concat(Object.keys(b)))).filter(f => JSON.stringify(a[f]) !== JSON.stringify(b[f]));
      deq(fields.sort(), allowed.get(key).slice().sort(), k + ': the fields that differ at ' + key);
    }
    deq(diff.slice().sort(), Array.from(allowed.keys()).sort(), k + ': every expected cell differs, and no other');
    // the calls: the same sequence but for the changed texts and the added colours
    const strip = calls => calls.filter(c => !(c.indexOf(T10 + '|setFontColor|' ) === 0 && /\|(\d+),(1,1,3|15,1,2)\|"#(1a7f37|b42318)"$/.test(c)) && !(c.indexOf(T10 + '|setFontWeight|') === 0 && /\|\d+,(1,1,3|15,1,2)\|"bold"$/.test(c)));
    const tame = calls => calls.map(c => c.indexOf(T10 + '|setValue|') === 0 ? c.replace(/"FINAL: [A-Z/a-z ]+ · /, '"').replace(' ' + DOT + ' ' + PLACE, '').replace(' ' + DOT + ' ' + NOLIST, '').replace(Q_HEAD_NEW, Q_HEAD_OLD) : c);
    deq(tame(strip(n.calls)), tame(strip(o.calls)), k + ': the calls');
  }
}

function checkGolden(src) {
  const same = (label, optsOf) => { for (const k of Object.keys(SCEN)) deq(whole(buildWith(src, 'both', optsOf(SCEN[k]()))), whole(buildWith(OLD, 'both', optsOf(SCEN[k]()))), label + ' / ' + k); };
  for (const word of ['off', '0', 'false', 'no', ' OFF ']) {
    for (const k of Object.keys(SCEN)) deq(whole(buildWith(src, 'both', Object.assign(SCEN[k](), { props: { DP2_PICK_PLACE: word } }))), whole(buildWith(OLD, 'both', SCEN[k]())), 'DP2_PICK_PLACE ' + word + ' = the 1.4.14 build / ' + k);
  }
  same('the final decisions off', o => Object.assign(o, { props: { DP2_FINAL: 'off' } }));
  same('the final decisions old', o => Object.assign(o, { final: [o.final[0]].concat(o.final.slice(1).map(r => { const x = r.slice(); x[11] = '2026-11-01 09:00'; return x; })) }));
  same('no Final_Decisions tab', o => { const x = Object.assign({}, o); delete x.final; return x; });
  same('an empty Final_Decisions tab', o => Object.assign(o, { final: [o.final[0]] }));
  // on by any other word
  const n = page(buildWith(src, 't10', Object.assign(SCEN.gap(), { props: { DP2_PICK_PLACE: 'yes' } })));
  eq(n.head, Q_HEAD_NEW, 'any other word = on');
}

function checkKinds(src) {
  let n = page(buildWith(src, 't10', SCEN.seated())), o = page(buildWith(OLD, 't10', SCEN.seated()));
  eq(n.line('BUY', 'ITRN.US'), o.line('BUY', 'ITRN.US'), 'a seated buy: its line is the 1.4.14 line'); ok(n.line('BUY', 'ITRN.US').indexOf('no seat') < 0);
  eq(n.last('ITRN.US'), 'FINAL: BUY ' + DOT + ' selected'); eq(n.marks('ITRN.US'), MARK(GREEN)); eq(n.last('SHG.US'), 'FINAL: WATCH ' + DOT + ' awaiting confirmation (1/3 days)'); eq(n.marks('SHG.US'), PLAIN);
  n = page(buildWith(src, 't10', SCEN.nolist()));
  eq(n.line('BUY', 'ZZZ.US'), 'BUY  ZZZ.US ' + DASH + ' Buy 9 shares. (≈ 170 SAR) ' + DOT + ' ' + NOLIST, 'a buy on none of the lists');
  for (const sym of Object.keys(n.rows)) { eq(n.marks(sym), PLAIN, sym); ok(n.last(sym).indexOf('FINAL: n/a ' + DOT + ' ') === 0, sym); }
  n = page(buildWith(src, 't10', SCEN.sell())); o = page(buildWith(OLD, 't10', SCEN.sell()));
  eq(n.line('SELL', 'AER.US'), o.line('SELL', 'AER.US'), 'a sale: its line is the 1.4.14 line'); eq(n.line('SELL', 'AER.US'), 'SELL  AER.US ' + DASH + ' Sell all 5.');
  eq(n.last('AER.US'), 'FINAL: SELL ' + DOT + ' awaiting confirmation (2/3 days)'); eq(n.marks('AER.US'), MARK(RED), 'a sale is red and bold'); eq(n.marks('SHG.US'), PLAIN);
  n = page(buildWith(src, 't10', SCEN.none()));
  eq(n.last('SHG.US'), 'FINAL: DO NOT INVEST ' + DOT + ' awaiting confirmation (1/3 days)'); for (const sym of Object.keys(n.rows)) eq(n.marks(sym), PLAIN, 'no order, no colour: ' + sym);
  eq(n.head, Q_HEAD_NEW);
  n = page(buildWith(src, 't10', SCEN.three()));
  eq(n.line('BUY', 'SHG.US'), 'BUY  SHG.US ' + DASH + ' ' + TODO + ' (≈ 1,840 SAR) ' + DOT + ' ' + PLACE); eq(n.line('BUY', 'ZZZ.US').slice(-NOLIST.length), NOLIST); ok(n.line('BUY', 'ITRN.US').indexOf(DOT + ' no seat') < 0 && n.line('BUY', 'ITRN.US').indexOf(NOLIST) < 0);
  eq(n.marks('SHG.US'), MARK(GREEN)); eq(n.marks('ITRN.US'), MARK(GREEN)); eq(n.marks('AER.US'), MARK(RED));
  eq(Object.keys(n.rows).filter(s => n.marks(s) !== PLAIN).length, 3, 'three rows coloured');
  // the engine's own words: a reason with a dash, a long one, a rank that is not a number, a tag
  const board = edit => { const b = { top10: clone(FIX.top10), kv: clone(FIX.status_kv) }; const q = b.top10.qualified.filter(r => r[1] === 'SHG.US')[0]; edit(q); return b; };
  const withBoard = edit => page(buildWith(src, 't10', Object.assign(SCEN.gap(), { board: board(edit) })));
  n = withBoard(q => { q[q.length - 1] = 'stability: awaiting confirmation (1/3 days) ' + DASH + ' qualified on merit, seat withheld until confirmed'; });
  eq(n.line('BUY', 'SHG.US').slice(-PLACE.length), PLACE, 'the reason is quoted up to its dash');
  eq(n.last('SHG.US'), 'FINAL: BUY ' + DOT + ' awaiting confirmation (1/3 days) ' + DASH + ' qualified on merit, seat withheld until confirmed', 'the row keeps the page\'s own 90 characters after the decision');
  n = withBoard(q => { q[q.length - 1] = 'y'.repeat(140); });
  ok(n.line('BUY', 'SHG.US').indexOf('rank 11 in ALL QUALIFIED (' + 'y'.repeat(87) + '...), marked') > 0, 'a long reason is cut');
  n = withBoard(q => { q[0] = DASH; });
  ok(n.line('BUY', 'SHG.US').indexOf(DOT + ' no seat below yet: in ALL QUALIFIED (awaiting confirmation (1/3 days)), marked FINAL: BUY there') > 0, 'no rank: none is invented');
  n = withBoard(q => { q[q.length - 1] = 'FLIP(strict); stability: awaiting confirmation (1/3 days)'; });
  eq(n.last('SHG.US'), 'FINAL: BUY ' + DOT + ' FLIP(strict)', 'a tag keeps its place after the decision'); eq(n.marks('SHG.US'), MARK(GREEN));
}

function checkSelf(src) {
  const c = pure(src);
  eq(c.dp2PickPlaceOn_(), true, 'default on');
  for (const off of ['0', 'off', 'false', 'no', 'Off', ' no ']) eq(makeEnv(src, { fetch: NO_NET, props: { DP2_PICK_PLACE: off } }).ctx.dp2PickPlaceOn_(), false, off);
  for (const on of ['yes', '1', 'on', '']) eq(makeEnv(src, { fetch: NO_NET, props: { DP2_PICK_PLACE: on } }).ctx.dp2PickPlaceOn_(), true, 'any other word = on: ' + on);
  ok(src.indexOf("checks.push({ name: 'v1.4.15 core: a buy of the plan is shown where its name stands on the Top 10 page (DP2_PICK_PLACE: ' + (dp2PickPlaceOn_() ? 'on' : 'off') + ')', ok: dp2PickPlaceCoreOk_() });") > 0, 'self-test line');
  let tried = 0;
  for (const [from, to] of [["|| seated.hasOwnProperty(k)) continue;", ") continue;"],
                            ["    if (!q.hasOwnProperty(k)) { out.by[k] = 'on none of this page\\'s lists'; continue; }\n", "    if (!q.hasOwnProperty(k)) continue;\n"],
                            ["fin.rows.hasOwnProperty(s) ? fin.rows[s].decision : 'n/a';", "fin.rows.hasOwnProperty(s) ? fin.rows[s].decision : '';"],
                            ["  if (!fin || !fin.on || !fin.ok) return out;\n  out.on = true;", "  if (!fin || !fin.on) return out;\n  out.on = true;"],
                            ["(d === 'BUY' && places && places.hasOwnProperty(by[d][i]) ? ' \\u00b7 ' + places[by[d][i]] : '')", "''"]]) {
    if (src.split(from).length !== 2) continue;   // a mutant of this very site: the other checks answer for it
    tried++;
    eq(pure(src.replace(from, () => to)).dp2PickPlaceCoreOk_(), false, 'the self-check notices: ' + to.trim().slice(0, 40));
  }
  ok(tried >= 4, 'the self-check was tried against a broken rule');
  eq(src.split('? dp2PickPlaces_(fin, seats, qualified) :').length, 2, 'one call on the page');
  eq(src.split('dp2FinalToday_(fin, pickPl.by)').length, 2, 'the header is given the places');
  eq(src.split('dp2FinalToday_(').length, 6, 'the header builder: its definition, the page call and the self-check\'s three');
}

function battery(label) {
  test(label + 'C0 oracle: the v1.4.14 file + nine hunks; versions; +3 functions; ES5 / ASCII', checkOracle);
  test(label + 'C1 the pure rules: the places, the decisions of the list, the header lines', () => checkCore(NEW));
  test(label + 'C2 the gap: a buy of the plan without a seat is joined to its row', () => checkGap(NEW));
  test(label + 'C3 only those cells differ from the 1.4.14 build', () => checkOnlyThose(NEW));
  test(label + 'C4 golden negative: off, or no current final decision = the 1.4.14 build', () => checkGolden(NEW));
  test(label + 'C5 a seated buy, a buy on no list, a sale, no order, three orders, the engine\'s words', () => checkKinds(NEW));
  test(label + 'C6 the property and the self-test line', () => checkSelf(NEW));
}
const digest = () => sha256(JSON.stringify(Object.keys(SCEN).map(k => { const b = buildWith(NEW, 'both', SCEN[k]()); return [k, b.sheets[T10].cells, b.sheets[PDV].cells]; })));
battery('');
const d1 = digest();
battery('again: ');
test('the battery is deterministic', () => eq(digest(), d1, 'two runs, one digest'));

const MUTANTS = [
  ['the places are never computed', "  var pickPl = dp2PickPlaceOn_() ? dp2PickPlaces_(fin, seats, qualified) : { on: false, by: {}, rows: {} };", "  var pickPl = false ? dp2PickPlaces_(fin, seats, qualified) : { on: false, by: {}, rows: {} };"],
  ['the property is not read', "  var pickPl = dp2PickPlaceOn_() ? ", "  var pickPl = true ? "],
  ['on with no word of the property', "function dp2PickPlaceOn_() { return !/^(0|off|false|no)$/i.test(", "function dp2PickPlaceOn_() { return /^(1|on|true|yes)$/i.test("],
  ['a seated buy is placed', "|| seated.hasOwnProperty(k)) continue;", ") continue;"],
  ['a sale is placed', "fin.rows[k].decision !== 'BUY' ||", "(fin.rows[k].decision !== 'BUY' && fin.rows[k].decision !== 'SELL') ||"],
  ['old decisions are used', "  if (!fin || !fin.on || !fin.ok) return out;\n  out.on = true;", "  if (!fin || !fin.on) return out;\n  out.on = true;"],
  ['a place on a SELL line', "(d === 'BUY' && places && places.hasOwnProperty(by[d][i])", "(places && places.hasOwnProperty(by[d][i])"],
  ['an inherited name is a place', "places && places.hasOwnProperty(by[d][i]) ? ", "places && places[by[d][i]] ? "],
  ['the header is given the list\'s decisions', "dp2FinalToday_(fin, pickPl.by)", "dp2FinalToday_(fin, pickPl.rows)"],
  ['the header is given nothing', "dp2FinalToday_(fin, pickPl.by)", "dp2FinalToday_(fin)"],
  ['the list\'s header is not renamed', "  if (pickPl.on) qHdr[12] = ", "  if (false) qHdr[12] = "],
  ['the decision is not written beside the name', "    if (pickPl.on) qRows[qRows.length - 1][12] = 'FINAL: ' + ", "    if (false) qRows[qRows.length - 1][12] = 'FINAL: ' + "],
  ['the decision replaces the reason', " + ' \\u00b7 ' + qRows[qRows.length - 1][12];", " + ' \\u00b7 ';"],
  ['n/a is not recorded', "fin.rows.hasOwnProperty(s) ? fin.rows[s].decision : 'n/a';", "fin.rows.hasOwnProperty(s) ? fin.rows[s].decision : 'WATCH';"],
  ['the colours are swapped', "dp2Range_(sh, qTop + 1 + i, 1, 3).setFontColor(qDec === 'BUY' ? DP2C.green : DP2C.red)", "dp2Range_(sh, qTop + 1 + i, 1, 3).setFontColor(qDec === 'BUY' ? DP2C.red : DP2C.green)"],
  ['the last cell is not coloured', "    dp2Range_(sh, qTop + 1 + i, 15, 16).setFontColor(qDec === 'BUY' ? DP2C.green : DP2C.red).setFontWeight('bold');\n", ""],
  ['the name is not bold', "dp2Range_(sh, qTop + 1 + i, 1, 3).setFontColor(qDec === 'BUY' ? DP2C.green : DP2C.red).setFontWeight('bold');", "dp2Range_(sh, qTop + 1 + i, 1, 3).setFontColor(qDec === 'BUY' ? DP2C.green : DP2C.red);"],
  ['the row above is coloured', "dp2Range_(sh, qTop + 1 + i, 1, 3)", "dp2Range_(sh, qTop + i, 1, 3)"],
  ['the whole row is coloured', "dp2Range_(sh, qTop + 1 + i, 1, 3)", "dp2Range_(sh, qTop + 1 + i, 1, 16)"],
  ['a watch is coloured', "    if (qDec !== 'BUY' && qDec !== 'SELL') continue;\n", "    if (!qDec || qDec === 'n/a') continue;\n"],
  ['the rank is left out', "(rk !== null ? 'rank ' + rk + ' ' : '')", "''"],
  ['a rank is invented', "(rk !== null ? 'rank ' + rk + ' ' : '')", "'rank ' + (rk === null ? 0 : rk) + ' '"],
  ['the reason is not cut at its dash', ".split(/\\s+[\\u2014\\u2013-]\\s+/)[0].replace(/^stability:\\s*/i, '')", ".replace(/^stability:\\s*/i, '')"],
  ['the word stability stays', ".replace(/^stability:\\s*/i, '').trim();\n    if (why.length > 90)", ".trim();\n    if (why.length > 90)"],
  ['a long reason is not cut', "    if (why.length > 90) why = why.slice(0, 87) + '...';\n", ""],
  ['the second row of a name counts', "    if (!s || q.hasOwnProperty(s)) continue;\n", "    if (!s) continue;\n"],
  ['the case of a symbol matters', "    s = dp2Str_(qualified[i]['Symbol']).trim().toUpperCase();\n", "    s = dp2Str_(qualified[i]['Symbol']).trim();\n"],
  ['a buy on no list is not named', "    if (!q.hasOwnProperty(k)) { out.by[k] = 'on none of this page\\'s lists'; continue; }\n", "    if (!q.hasOwnProperty(k)) continue;\n"],
  ['the version is not raised', "var DP2_VERSION = '1.4.15';", "var DP2_VERSION = '1.4.14';"],
  ['the self-check always passes', "    return p.on === true && !p.by.hasOwnProperty('AAA.US') &&", "    return true || !p.by.hasOwnProperty('AAA.US') &&"]
];
test('C7 mutants: ' + MUTANTS.length + ' changes, each caught', () => {
  for (const [name, from, to] of MUTANTS) {
    eq(NEW.split(from).length, 2, 'mutant site unique: ' + name);
    const M = NEW.replace(from, () => to);
    let caught = false;
    try { new vm.Script(M, { filename: 'mutant.gs' }); checkCore(M); checkSelf(M); checkGap(M); checkKinds(M); checkGolden(M); checkOnlyThose(M); } catch (e) { caught = true; }
    ok(caught, 'mutant survived: ' + name);
  }
});

console.log((failed ? 'FAIL ' : 'PASS ') + passed + '/' + (passed + failed));
process.exit(failed ? 1 : 0);
