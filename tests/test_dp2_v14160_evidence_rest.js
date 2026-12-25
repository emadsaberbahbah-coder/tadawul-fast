#!/usr/bin/env node
/* tests/test_dp2_v14160_evidence_rest.js
 * Harness for apps_script/27_Decision_Pages_v2.gs v1.4.16 [EVIDENCE-REST] (owner, Wed 16 Dec 2026, on the Model evidence
 * tile: 'is learning curve going down?'). The tile counts the INVESTABLE calls whose price was higher at the target
 * date, so it falls with the market and cannot show whether the label still chose better than the names without it.
 * Shims copied from tests/test_dp2_v14150_pick_place.js. The v1.4.15 file (OLD, SHA-256 pinned 4c811a13 = origin/main
 * 9830308) is rebuilt by reversing the enumerated v1.4.16 hunks (tests/js/dp2_edits_v14160.json). Every record of the
 * Performance_Log is synthetic and every symbol invented.
 *   C0  oracle: reversal = v1.4.15; versions; both compile; +7 functions, 0 removed; ES5 / ASCII of the new lines; no
 *       new write to a sheet
 *   C1  PURE dp2MarketKey_, dp2WeekKey_, dp2EvidenceRestCore_, dp2EvidenceRestRead_, dp2EvidenceRestTxt_
 *   C2  THE GAP: 1.4.15 shows the label's share alone; 1.4.16 sets it beside the rest of the list in the same market,
 *       horizon and target week, on the tile and as two bars of the chart
 *   C3  only the tile's text, the hit-rate chart and its data rows differ from the 1.4.15 build; seats, sizes, alerts,
 *       e-mails, the return and Portfolio_Decision_v2 are equal
 *   C4  GOLDEN NEGATIVE: DP2_EVIDENCE_REST off, the recent window off, no Target Date column, nothing of the label in
 *       the window, or the fixture's undated log = the 1.4.15 build
 *   C5  a missing column, a 7-day window, the edge of the window, open records, records without a return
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
const NEW = HISTORY.v14160Source(fs.readFileSync(NEW_PATH, 'utf8'));   // v1.4.17 delivered: the v1.4.16 file rebuilt
const FIX = JSON.parse(fs.readFileSync(path.join(ROOT, 'tests', 'fixtures', 'dp2_board_2026-11-02.json'), 'utf8'));
const EDITS = JSON.parse(fs.readFileSync(path.join(ROOT, 'tests', 'js', 'dp2_edits_v14160.json'), 'utf8'));
const V14150_SHA256 = '4c811a13ed1bedac5f34f4872b50faefd75c40bdbf1daec0979b8e1cd259f20a';   // v1.4.15 (origin/main 9830308)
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

/* ============================================================ v1.4.16 battery */
const T10 = 'Top_10_Investments_v2', PDV = 'Portfolio_Decision_v2', CH = '_DP2_Charts_T10';
const MINUS = '−';
const HEAD = ' ' + DOT + ' against the rest of the list, like for like: ';
const BASE = 'INVESTABLE hit rate, matured records';
const TITLE_OLD = 'Hit rate by engine label - 50% is a coin flip', TITLE_NEW = TITLE_OLD + ' - like for like: same market, horizon and target week';
const FNS = ['dp2EvidenceRestCoreOk_', 'dp2EvidenceRestCore_', 'dp2EvidenceRestOn_', 'dp2EvidenceRestRead_', 'dp2EvidenceRestTxt_', 'dp2MarketKey_', 'dp2WeekKey_'];
function reverseEdits(src) {
  let s = src;
  for (const [cur, prev] of EDITS) {
    eq(s.split(cur).length - 1, 1, 'exactly one approved v1.4.16 hunk: ' + cur.split('\n')[0].slice(0, 90));
    s = s.replace(cur, () => prev);
  }
  return s;
}
let OLD = null;
try { OLD = reverseEdits(NEW); } catch (e) { OLD = null; }

/* A dated Performance_Log with the live tab's columns. NOW is 2026-11-02 09:24 Riyadh, so the 30 days begin on
 * 2026-10-03 09:24:00 and the 7 days on 2026-10-26 09:24:00. Week A is Mon 26 Oct to Sun 1 Nov, week B Mon 19 to Sun 25
 * Oct. Every symbol is invented (Z...). */
const COLS = ['Record ID', 'Key', 'Symbol', 'Horizon', 'Date Recorded (Riyadh)', 'Entry Recommendation', 'Target Date (Riyadh)', 'Status', 'Realized ROI %', 'Outcome', 'Entry Investability'];
function perf(rows, drop, rename) {
  const keep = COLS.filter(c => (drop || []).indexOf(c) < 0);
  const g = [keep.map(c => (rename && rename[c]) || c)];
  rows.forEach((x, i) => {
    const full = { 'Record ID': 'PL-' + (i + 1), 'Key': x.sym + '|' + x.hor, 'Symbol': x.sym, 'Horizon': x.hor, 'Date Recorded (Riyadh)': '2026-09-20 09:00:00', 'Entry Recommendation': 'BUY',
      'Target Date (Riyadh)': x.tgt, 'Status': x.status || 'matured', 'Realized ROI %': x.roi, 'Outcome': x.out === undefined ? (Number(x.roi) > 0 ? 'WIN' : 'LOSS') : x.out, 'Entry Investability': x.inv };
    g.push(keep.map(c => full[c]));
  });
  return g;
}
const A1 = '2026-10-27 10:00:00', A2 = '2026-10-28 16:30:00', B1 = '2026-10-21 10:00:00', B2 = '2026-10-20 09:00:00';
function group(prefix, n, ups, hor, tgt, inv, mkt) {
  const out = [];
  for (let i = 0; i < n; i++) out.push({ sym: prefix + i + '.' + (mkt || 'US'), hor, tgt, roi: i < ups ? 2.5 : -3.1, inv });
  return out;
}
const SCEN = {
  // week A, US, 1W: the rest 4 of 10 up, the label 3 of 12; week B, US, 1M: the rest 6 of 8, the label 4 of 8 (eight of
  // the same names); two records of the label on another market with nothing beside them
  gap: () => group('ZRA', 10, 4, '1W', A1, 'WATCHLIST').concat(group('ZIA', 12, 3, '1W', A2, 'INVESTABLE'), group('ZRB', 8, 6, '1M', B1, 'WATCHLIST'),
    group('ZIA', 8, 4, '1M', B2, 'INVESTABLE'), group('ZIS', 2, 2, '1W', A1, 'INVESTABLE', 'SR')),
  ahead: () => group('ZRA', 20, 10, '1W', A1, 'WATCHLIST').concat(group('ZIA', 40, 36, '1W', A2, 'INVESTABLE')),
  few: () => group('ZRA', 6, 3, '1W', A1, 'WATCHLIST').concat(group('ZIA', 6, 5, '1W', A2, 'INVESTABLE')),
  none: () => group('ZRA', 4, 2, '1W', A1, 'WATCHLIST').concat(group('ZIA', 12, 6, '1W', A2, 'INVESTABLE')),
  flat: () => group('ZRA', 10, 5, '1W', A1, '').concat(group('ZIA', 10, 5, '1W', A2, 'INVESTABLE'))
};
const WANT = {   // [the recent text of both versions, the text 1.4.16 adds, the two bars or null]
  gap: ['40.9% (n 22)', MINUS + '19.0 pts (within noise; n 20 of 22, 12 names)', ['INVESTABLE, last 30 d (n 20)', 0.35, 'Rest of list, like for like', 0.54]],
  ahead: ['90.0% (n 40)', '+40.0 pts (outside noise; n 40, 40 names)', ['INVESTABLE, last 30 d (n 40)', 0.9, 'Rest of list, like for like', 0.5]],
  few: ['83.3% (n 6)', '+33.3 pts (too few names to read; n 6, 6 names)', ['INVESTABLE, last 30 d (n 6)', 5 / 6, 'Rest of list, like for like', 0.5]],
  none: ['50.0% (n 12)', 'none to compare', null],
  flat: ['50.0% (n 10)', '0.0 pts (within noise; n 10, 10 names)', ['INVESTABLE, last 30 d (n 10)', 0.5, 'Rest of list, like for like', 0.5]]
};
const neutral = s => s.split('1.4.16').join('1.4.15');
const whole = b => JSON.parse(neutral(JSON.stringify({ ret: b.ret, sheets: b.sheets, toasts: b.toasts, logs: b.logs, mails: b.mails, calls: b.calls })));
const pure = src => makeEnv(src, { fetch: NO_NET }).ctx;
const tileOf = b => { const hit = cellsWith(sheet(b, T10), /INVESTABLE hit rate, matured records/); return hit.length === 1 ? hit[0] : ['', JSON.stringify(hit)]; };
const run = (src, rows, extra) => buildWith(src, 't10', Object.assign({ perf: perf(rows) }, extra || {}));
function chartOf(b) {   // the HitRate block of the chart data tab and the chart drawn from it
  const ch = sheet(b, CH), r0 = rowsWhere(ch, 1, v => v === '## HitRate')[0], rows = [];
  for (let r = r0 + 2; String(val(ch, r, 1)) !== ''; r++) rows.push([String(val(ch, r, 1)), val(ch, r, 2), val(ch, r, 3)]);
  const spec = b.sheets[T10].charts.filter(c => /^Hit rate by engine label/.test(String(c.options.title)));
  return { r0, rows, labels: rows.map(x => x[0]), title: spec.length === 1 ? spec[0].options.title : 'x' + spec.length, range: spec.length === 1 ? spec[0].ranges[0] : '' };
}

function checkOracle() {
  ok(OLD !== null, 'the hunks reverse'); eq(sha256(OLD), V14150_SHA256, 'v1.4.15 SHA-256');
  eq(HISTORY.V14150_SHA256, V14150_SHA256, 'history pin'); eq(sha256(HISTORY.v14150Source(NEW)), V14150_SHA256, 'history chain');
  eq(sha256(HISTORY.v14140Source(NEW)), HISTORY.V14140_SHA256, 'the older harnesses chain through it');
  eq(EDITS.length, 9, 'nine hunks'); eq(HISTORY.EDITS_V14160.length, 9, 'history reads the same hunks');
  ok(/ \* Version: 1\.4\.16 \(2026-12-16\)/.test(NEW) && /var DP2_VERSION = '1\.4\.16';/.test(NEW), 'version lockstep');
  ok(NEW.indexOf(' *   1.4.16: [EVIDENCE-REST]') > 0 && NEW.indexOf(' *   1.4.15: [PICK-PLACE]') > NEW.indexOf(' *   1.4.16: [EVIDENCE-REST]'), 'the new WHY block is first');
  new vm.Script(NEW, { filename: '27_Decision_Pages_v2.gs' }); new vm.Script(OLD, { filename: 'old.gs' });
  const fns = s => new Set((s.match(/^function\s+([A-Za-z_$][\w$]*)/mg) || []).map(x => x.split(/\s+/)[1]));
  const fo = fns(OLD), fn = fns(NEW);
  deq(Array.from(fn).filter(x => !fo.has(x)).sort(), FNS, 'seven functions added');
  deq(Array.from(fo).filter(x => !fn.has(x)), [], 'none removed');
  const had = new Map(); OLD.split('\n').forEach(l => had.set(l, (had.get(l) || 0) + 1));
  const added = []; NEW.split('\n').forEach(l => { const k = had.get(l) || 0; if (k) had.set(l, k - 1); else added.push(l); });
  ok(added.length >= 100 && added.length <= 115, 'about 108 lines added: ' + added.length);
  for (const l of added) {
    ok(/^[\x09\x20-\x7e]*$/.test(l), 'ASCII only: ' + l.slice(0, 80));
    ok(!/=>|\blet\s|\bconst\s|`/.test(l), 'ES5 only: ' + l.slice(0, 80));
    ok(!/\.(setValue|setValues|setFormula|setFontColor|setFontWeight|setBackground|setRowHeight|merge|clear)\(/.test(l) || l.indexOf('dp2Chart_(sh, ') > 0, 'no new write to a sheet: ' + l.slice(0, 80));
  }
  // display only: no hunk names the holdings page's builder, a seat, a size, an alert or an e-mail
  for (const [cur] of EDITS) ok(!/buildPortfolioDecisionV2|MailApp|dp2Alloc|dp2Seat|setProperty/.test(cur), 'a hunk outside the tile and its chart: ' + cur.split('\n')[0].slice(0, 80));
  eq(NEW.split('dp2EvidenceRestCore_(erRows, rd, rN)').length, 2, 'one call of the rule'); eq(NEW.split('dp2EvidenceRestTxt_(hit.rest)').length, 2, 'one text on the page');
}

function checkCore(src) {
  const c = pure(src);
  // the market of a symbol, the week of a date
  deq([' abc.us ', '1120.SR', 'ABC', 'ABC.', '.US', 'A.B.TO', '', null].map(x => c.dp2MarketKey_(x)), ['US', 'SR', 'US', 'US', 'US', 'TO', '', ''], 'markets');
  const w = k => c.dp2WeekKey_(k);
  eq(w('2026-10-26 00:00:00'), w('2026-11-01 23:59:59'), 'Monday to Sunday is one week'); eq(w('2026-11-02'), w('2026-10-26') + 1, 'the next Monday is the next week');
  eq(w('2026-10-25 23:59:59'), w('2026-10-26') - 1, 'Sunday belongs to the week before'); eq(w('1970-01-05'), 1, 'the first Monday of the epoch');
  eq(w(''), ''); eq(w('n/a'), ''); eq(w(null), '');
  // the rule
  const R = (sym, hor, tgt, roi, inv, out) => [sym, hor, tgt, roi, inv, out === undefined ? (Number(roi) > 0 ? 'WIN' : 'LOSS') : out];
  const restOf = (n, ups, hor, tgt, mkt) => Array.from({ length: n }, (_, i) => R('ZR' + i + '.' + (mkt || 'US'), hor || '1W', tgt || A1, i < ups ? 1 : -1, 'WATCHLIST'));
  const core = (rows, of) => plain(c.dp2EvidenceRestCore_(rows, 30, of === undefined ? 99 : of));
  const zero = { days: 30, col: true, n: 0, of: 99, ups: 0, base: 0, names: 0 };
  deq(core(null), zero, 'no rows'); deq(core([]), zero); deq(core(restOf(9, 3)), zero, 'the rest alone');
  const one = R('ZI1.US', '1W', A2, 4, 'INVESTABLE');
  deq(core(restOf(5, 2).concat([one])), { days: 30, col: true, n: 1, of: 99, ups: 1, base: 0.4, names: 1 }, 'five beside it are enough');
  deq(core(restOf(4, 2).concat([one])), zero, 'four are not');
  deq(core(restOf(5, 2, '2W').concat([one])), zero, 'another horizon is not beside it');
  deq(core(restOf(5, 2, '1W', A1, 'SR').concat([one])), zero, 'another market is not beside it');
  deq(core(restOf(5, 2, '1W', B1).concat([one])), zero, 'another week is not beside it');
  deq(core(restOf(5, 2, '1W', '2026-10-26 00:00:00').concat([R('ZI1.US', '1W', '2026-11-01 23:59:59', 4, 'INVESTABLE')])).n, 1, 'Monday and the Sunday after are one week');
  deq(core(restOf(5, 2).concat([R(' zi1.us ', ' 1w ', A2, 4, 'investable', 'win')])), { days: 30, col: true, n: 1, of: 99, ups: 1, base: 0.4, names: 1 }, 'case and spaces do not matter');
  deq(core(restOf(5, 2).concat([R('ZI1', '1W', A2, 4, 'INVESTABLE')])).n, 1, 'a symbol without a suffix is read as US');
  // the return's sign decides on both sides: a zero is not a rise; text and the page's minus sign are read
  deq(core(restOf(5, 5).concat([R('ZI1.US', '1W', A2, 0, 'INVESTABLE', 'WIN'), R('ZI2.US', '1W', A2, '2.5%', 'INVESTABLE'), R('ZI3.US', '1W', A2, MINUS + '1.2', 'INVESTABLE', 'WIN')])),
      { days: 30, col: true, n: 3, of: 99, ups: 1, base: 3, names: 3 }, 'zero, a percent text, a minus sign');
  deq(core(restOf(4, 4).concat([R('ZR9.US', '1W', A1, 0, 'WATCHLIST', 'WIN'), one])).base, 0.8, 'a zero of the rest is not a rise either');
  // what is left out
  for (const bad of ['', null, 'n/a', 'x']) deq(core(restOf(5, 2).concat([R('ZI1.US', '1W', A2, bad, 'INVESTABLE', 'WIN')])), zero, 'no return: ' + JSON.stringify(bad));
  deq(core(restOf(4, 2).concat([R('ZR9.US', '1W', A1, '', 'WATCHLIST', 'WIN'), one])), zero, 'a record of the rest without a return is not in its group');
  for (const out of ['', 'OPEN', 'PENDING']) deq(core(restOf(5, 2).concat([R('ZI1.US', '1W', A2, 4, 'INVESTABLE', out)])), zero, 'not a record the tile counts: ' + out);
  deq(core(restOf(4, 2).concat([R('ZI9.US', '1W', A1, 4, 'INVESTABLE', 'OPEN'), one])), zero, 'an unscored record of the label is not the rest either');
  deq(core(restOf(4, 2).concat([R('ZR9.US', '1W', A1, 1, 'WATCHLIST', ''), one])), { days: 30, col: true, n: 1, of: 99, ups: 1, base: 0.6, names: 1 }, 'the rest counts whatever its outcome');
  deq(core(restOf(4, 2).concat([R('ZR9.US', '1W', A1, 1, '', ''), one])).n, 1, 'a record without a label is the rest');
  for (const [sym, hor, tgt] of [['', '1W', A2], ['ZI1.US', '', A2], ['ZI1.US', '1W', ''], ['ZI1.US', '1W', 'soon']]) deq(core(restOf(5, 2).concat([R(sym, hor, tgt, 4, 'INVESTABLE')])), zero, 'no symbol, horizon or date');
  // names: a name with two records is one name; the count of the window is passed through
  const two = core(restOf(5, 2).concat(restOf(5, 5, '1M', B1), [one, R('ZI1.US', '1M', B2, -1, 'INVESTABLE'), R('ZI2.US', '1M', B2, 3, 'INVESTABLE')]), 7);
  deq(two, { days: 30, col: true, n: 3, of: 7, ups: 2, base: 2.4, names: 2 }, 'three records of two names, each beside its own group');
  eq(plain(c.dp2EvidenceRestCore_(restOf(5, 2).concat([one]), 7, 3)).days, 7, 'the days are the window\'s');
  // the reading
  const read = s => c.dp2EvidenceRestRead_(s);
  eq(read(null), 'too few names to read'); eq(read({ n: 0, names: 50, ups: 0, base: 0 }), 'too few names to read');
  eq(read({ n: 100, names: 9, ups: 90, base: 50 }), 'too few names to read', 'nine names'); eq(read({ n: 100, names: 10, ups: 90, base: 50 }), 'outside noise', 'ten names are read');
  eq(read({ n: 10, names: 100, ups: 6, base: 5 }), 'within noise', 'on the line: twice sqrt(0.25 / 100) = 0.10'); eq(read({ n: 10, names: 100, ups: 4, base: 5 }), 'within noise', 'the same below');
  eq(read({ n: 100, names: 100, ups: 61, base: 50 }), 'outside noise'); eq(read({ n: 100, names: 100, ups: 39, base: 50 }), 'outside noise');
  eq(read({ n: 100, names: 25, ups: 69, base: 50 }), 'within noise', 'fewer names, a wider band: 0.20'); eq(read({ n: 100, names: 25, ups: 71, base: 50 }), 'outside noise');
  eq(read({ n: 20, names: 20, ups: 0, base: 0 }), 'within noise', 'nothing rose on either side'); eq(read({ n: 20, names: 20, ups: 1, base: 0 }), 'outside noise');
  eq(read({ n: 20, names: 20, ups: 20, base: 20.000000001 }), 'within noise', 'a share a hair over one is one');
  // the text
  const txt = s => c.dp2EvidenceRestTxt_(s);
  eq(txt(null), ''); eq(txt(undefined), ''); eq(txt({ days: 0, col: true, n: 5 }), '');
  eq(txt({ days: 30, col: true, n: 200, of: 200, ups: 50, base: 70, names: 40 }), HEAD + MINUS + '10.0 pts (within noise; n 200, 40 names)');
  eq(txt({ days: 30, col: true, n: 200, of: 250, ups: 110, base: 70, names: 100 }), HEAD + '+20.0 pts (outside noise; n 200 of 250, 100 names)');
  eq(txt({ days: 30, col: true, n: 1200, of: 1500, ups: 600, base: 600.4, names: 1100 }), HEAD + '0.0 pts (within noise; n 1,200 of 1,500, 1,100 names)', 'a gap that rounds to zero has no sign');
  eq(txt({ days: 30, col: true, n: 3, of: 3, ups: 3, base: 1.5, names: 1 }), HEAD + '+50.0 pts (too few names to read; n 3, 1 name)', 'one name');
  eq(txt({ days: 7, col: true, n: 0, of: 5, ups: 0, base: 0, names: 0 }), HEAD + 'none to compare');
  eq(txt({ days: 7, col: false, miss: 'Realized ROI %' }), HEAD + 'n/a (no Realized ROI % column)');
  eq(c.dp2EvidenceRestCoreOk_(), true, 'self-check');
}

function checkGap(src) {
  for (const k of Object.keys(SCEN)) {
    const bo = run(OLD, SCEN[k]()), bn = run(src, SCEN[k]());
    const recent = BASE + ' ' + DOT + ' targets of the last 30 days: ' + WANT[k][0];
    eq(tileOf(bo)[1], recent, k + ': the 1.4.15 tile');
    eq(tileOf(bn)[1], recent + HEAD + WANT[k][1], k + ': the tile is read against the rest of the list');
    eq(tileOf(bn)[0], tileOf(bo)[0], k + ': the same cell');
    const co = chartOf(bo), cn = chartOf(bn);
    eq(co.title, TITLE_OLD); eq(co.labels.filter(l => /like for like|last 30 d/.test(l)).length, 0, k + ': 1.4.15 has no such bar');
    if (WANT[k][2]) {
      const at = cn.labels.indexOf(WANT[k][2][0]);
      ok(at === 1, k + ': the two bars follow the INVESTABLE bar: ' + JSON.stringify(cn.labels)); eq(cn.labels[at + 1], WANT[k][2][2]);
      ok(/^INVESTABLE \(n /.test(cn.labels[0]), k + ': the first bar is the all-time one');
      near(cn.rows[at][1], WANT[k][2][1], 1e-9, k + ': the label\'s matched share'); near(cn.rows[at + 1][1], WANT[k][2][3], 1e-9, k + ': the rest of the list');
      eq(cn.rows[at][2], 0.5); eq(cn.rows[at + 1][2], 0.5, k + ': the coin-flip column');
      eq(cn.title, TITLE_NEW, k + ': the title says what like for like means');
      deq(cn.rows.filter((x, i) => i !== at && i !== at + 1), co.rows, k + ': the other bars are the 1.4.15 bars');
      eq(cn.range, CH + '!A' + (cn.r0 + 1) + ':C' + (cn.r0 + 1 + cn.rows.length), k + ': the chart reads the longer block');
    } else {
      deq(cn.rows, co.rows, k + ': nothing to compare, no bar'); eq(cn.title, TITLE_OLD); eq(cn.range, co.range);
    }
    ok(cellsWith(sheet(bn, T10), /^Decision Pages v2 /).some(x => x[1].indexOf('Decision Pages v2 ' + (src === OLD ? '1.4.15' : '1.4.16') + ' ') === 0), k + ': the footer names the version');
  }
  // with the since figure: the order is all-time, since, recent, the rest; the bars follow the since bar
  const both = run(src, SCEN.gap(), { props: { DP2_EVIDENCE_SINCE: '2026-09-01' } });
  ok(new RegExp('^' + BASE + ' ' + DOT + ' since 2026-09-01: 40\\.9% \\(n 22\\) ' + DOT + ' targets of the last 30 days: 40\\.9% \\(n 22\\) ' + DOT + ' against the rest of the list, like for like: ').test(tileOf(both)[1]), 'with the since text: ' + tileOf(both)[1]);
  const cb = chartOf(both);
  ok(/^INVESTABLE \(n /.test(cb.labels[0]) && /^INVESTABLE since 2026-09-01 \(n 22\)$/.test(cb.labels[1]) && cb.labels[2] === 'INVESTABLE, last 30 d (n 20)' && cb.labels[3] === 'Rest of list, like for like', 'the bars follow the since bar: ' + JSON.stringify(cb.labels));
}

function checkOnlyThose(src) {
  for (const k of Object.keys(SCEN)) {
    const opts = () => ({ perf: perf(SCEN[k]()) });
    const bo = buildWith(OLD, 'both', opts()), bn = buildWith(src, 'both', opts());
    const o = whole(bo), n = whole(bn);
    deq(n.ret, o.ret, k + ': the return'); deq(n.mails, o.mails, k + ': e-mails'); deq(n.toasts, o.toasts, k + ': toasts'); deq(n.logs, o.logs, k + ': logs');
    deq(Object.keys(n.sheets), Object.keys(o.sheets), k + ': the same sheets');
    for (const name of Object.keys(o.sheets)) if (name !== T10 && name !== CH) deq(n.sheets[name], o.sheets[name], k + ': sheet ' + name + ' is untouched');
    const bars = !!WANT[k][2], tile = tileOf(bn)[0];
    // the page: one cell, and the one chart
    const so = Object.assign({}, o.sheets[T10]), sn = Object.assign({}, n.sheets[T10]);
    const diffCells = sn.cells.filter((l, i) => l !== so.cells[i]);
    eq(sn.cells.length, so.cells.length, k + ': the same cells exist'); eq(diffCells.length, 1, k + ': one cell of the page differs');
    eq(diffCells[0].split('=')[0], tile, k + ': it is the tile\'s text'); deq(Object.keys(JSON.parse(diffCells[0].slice(diffCells[0].indexOf('=') + 1))), Object.keys(JSON.parse(so.cells[sn.cells.indexOf(diffCells[0])].slice(tile.length + 1))), k + ': its format is as before');
    eq(sn.charts.length, so.charts.length, k + ': the same charts');
    const diffCharts = sn.charts.map((c, i) => JSON.stringify(c) === JSON.stringify(so.charts[i]) ? -1 : i).filter(i => i >= 0);
    deq(diffCharts, bars ? [sn.charts.length - 1] : [], k + ': only the hit-rate chart differs');
    if (bars) {
      const a = clone(sn.charts[diffCharts[0]]), b = clone(so.charts[diffCharts[0]]);
      eq(a.options.title, TITLE_NEW); eq(b.options.title, TITLE_OLD); a.options.title = b.options.title = ''; a.ranges = b.ranges = [];
      deq(a, b, k + ': its size, colours, place and every other option are as before');
    }
    delete so.cells; delete sn.cells; delete so.charts; delete sn.charts;
    deq(sn, so, k + ': merges, borders, row heights and widths');
    // the chart data tab: only the HitRate block, which is the last one
    const r0 = chartOf(bn).r0, co = new Map(o.sheets[CH].cells.map(l => [l.slice(0, l.indexOf('=')), l.slice(l.indexOf('=') + 1)])), cn = new Map(n.sheets[CH].cells.map(l => [l.slice(0, l.indexOf('=')), l.slice(l.indexOf('=') + 1)]));
    for (const [key, v] of cn) if (co.get(key) !== v) ok(+key.split(':')[0] > r0 + 1, k + ': a chart-data cell outside the hit-rate rows differs: ' + key);
    for (const key of co.keys()) ok(cn.has(key), k + ': no chart-data cell is lost: ' + key);
    eq(cn.size - co.size, bars ? 6 : 0, k + ': two rows of three cells are added');
    // the calls: the same sequence; the ones that differ write the tile, the hit-rate block and its chart
    eq(n.calls.length, o.calls.length, k + ': the same number of calls');
    const dc = n.calls.map((c, i) => c === o.calls[i] ? null : c).filter(Boolean);
    for (const c of dc) ok(c.indexOf(T10 + '|setValue|') === 0 && c.indexOf('against the rest of the list') > 0 || (bars && (c.indexOf(CH + '|setValues|') === 0 || c.indexOf(CH + '|setNumberFormat|') === 0 || c.indexOf(T10 + '|insertChart|') === 0)), k + ': an unexpected call differs: ' + c.slice(0, 150));
    eq(dc.length, bars ? 4 : 1, k + ': the tile, and with bars the block, its number format and its chart');
  }
}

function checkGolden(src) {
  const same = (label, optsOf) => { for (const k of Object.keys(SCEN)) { const mk = () => optsOf({ perf: perf(SCEN[k]()) }, k); deq(whole(buildWith(src, 'both', mk())), whole(buildWith(OLD, 'both', mk())), label + ' / ' + k); } };
  for (const word of ['off', '0', 'false', 'no', ' OFF ']) {
    for (const k of Object.keys(SCEN)) deq(whole(buildWith(src, 'both', { perf: perf(SCEN[k]()), props: { DP2_EVIDENCE_REST: word } })), whole(buildWith(OLD, 'both', { perf: perf(SCEN[k]()) })), 'DP2_EVIDENCE_REST ' + word + ' = the 1.4.15 build / ' + k);
  }
  same('the recent window off', o => Object.assign(o, { props: { DP2_EVIDENCE_RECENT_DAYS: 'off' } }));
  same('no Target Date column', (o, k) => Object.assign(o, { perf: perf(SCEN[k](), ['Target Date (Riyadh)']) }));
  same('nothing of the label in the window', (o, k) => Object.assign(o, { perf: perf(SCEN[k]().map(x => Object.assign({}, x, { tgt: '2026-09-15 10:00:00' }))) }));
  same('a one-day window with nothing in it', o => Object.assign(o, { props: { DP2_EVIDENCE_RECENT_DAYS: '1' } }));
  deq(whole(buildWith(src, 'both', {})), whole(buildWith(OLD, 'both', {})), 'the fixture\'s own log, which has no dates');
  deq(whole(buildWith(src, 'pd', { perf: perf(SCEN.gap()) })), whole(buildWith(OLD, 'pd', { perf: perf(SCEN.gap()) })), 'the holdings page alone');
  // on by any other word, and when the properties cannot be read
  for (const word of ['yes', 'on', '1', '']) eq(tileOf(run(src, SCEN.gap(), { props: { DP2_EVIDENCE_REST: word } }))[1].slice(-WANT.gap[1].length), WANT.gap[1], 'any other word = on: ' + JSON.stringify(word));
  eq(tileOf(run(src, SCEN.gap(), { propsThrow: true }))[1].slice(-WANT.gap[1].length), WANT.gap[1], 'a property outage reads the default');
}

function checkKinds(src) {
  const add = (rows, extra) => { const t = tileOf(run(src, rows, extra))[1], i = t.indexOf(HEAD); return i < 0 ? null : t.slice(i + HEAD.length); };
  // a column the rule needs is missing: the tile says which, and the chart is the 1.4.15 chart
  for (const col of ['Symbol', 'Horizon', 'Realized ROI %']) {
    const b = buildWith(src, 't10', { perf: perf(SCEN.gap(), [col]) });
    eq(tileOf(b)[1], BASE + ' ' + DOT + ' targets of the last 30 days: 40.9% (n 22)' + HEAD + 'n/a (no ' + col + ' column)', 'no ' + col + ' column');
    deq(chartOf(b), chartOf(buildWith(OLD, 't10', { perf: perf(SCEN.gap(), [col]) })), 'no ' + col + ' column: no bar');
  }
  eq(tileOf(buildWith(src, 't10', { perf: perf(SCEN.gap(), ['Symbol', 'Realized ROI %']) }))[1].slice(-HEAD.length - 22), HEAD + 'n/a (no Symbol column)', 'the first missing column is named');
  eq(tileOf(buildWith(src, 't10', { perf: perf(SCEN.gap(), [], { 'Target Date (Riyadh)': 'Target Date' }) }))[1].slice(-WANT.gap[1].length), WANT.gap[1], 'the older name of the target column is read');
  // the window: 7 days leave week A only; the bar names the days
  const seven = run(src, SCEN.gap(), { props: { DP2_EVIDENCE_RECENT_DAYS: '7' } });
  eq(tileOf(seven)[1], BASE + ' ' + DOT + ' targets of the last 7 days: 35.7% (n 14)' + HEAD + MINUS + '15.0 pts (within noise; n 12 of 14, 12 names)', 'seven days');
  eq(chartOf(seven).labels[1], 'INVESTABLE, last 7 d (n 12)'); near(chartOf(seven).rows[1][1], 0.25, 1e-9); near(chartOf(seven).rows[2][1], 0.4, 1e-9);
  // the edge of the window: a record of the rest one second before it is not in its group (5 become 4)
  const edge = at => group('ZRA', 4, 2, '1W', '2026-10-05 10:00:00', 'WATCHLIST').concat([{ sym: 'ZRA9.US', hor: '1W', tgt: at, roi: 2, inv: 'WATCHLIST' }], group('ZIA', 3, 3, '1W', '2026-10-06 10:00:00', 'INVESTABLE'));
  eq(add(edge('2026-10-05 09:00:00')), '+40.0 pts (too few names to read; n 3, 3 names)', 'inside the window');
  const wk = group('ZRA', 4, 2, '1W', '2026-10-03 10:00:00', 'WATCHLIST').concat(group('ZIA', 3, 3, '1W', '2026-10-04 10:00:00', 'INVESTABLE'));
  eq(add(wk.concat([{ sym: 'ZRA9.US', hor: '1W', tgt: '2026-10-03 09:24:00', roi: 2, inv: 'WATCHLIST' }])), '+40.0 pts (too few names to read; n 3, 3 names)', 'on the first second of the window');
  eq(add(wk.concat([{ sym: 'ZRA9.US', hor: '1W', tgt: '2026-10-03 09:23:59', roi: 2, inv: 'WATCHLIST' }])), 'none to compare', 'one second before it');
  // only matured records count, on both sides
  eq(add(group('ZRA', 4, 2, '1W', A1, 'WATCHLIST').concat([{ sym: 'ZRA9.US', hor: '1W', tgt: A1, roi: 2, inv: 'WATCHLIST', status: 'open' }], group('ZIA', 3, 3, '1W', A2, 'INVESTABLE'))), 'none to compare', 'an open record of the rest is not in its group');
  // the rest counts whatever its outcome; a record of the label without a return is left out and the tile says so
  eq(add(group('ZRA', 4, 2, '1W', A1, 'WATCHLIST').concat([{ sym: 'ZRA9.US', hor: '1W', tgt: A1, roi: 2, inv: 'WATCHLIST', out: '' }], group('ZIA', 3, 3, '1W', A2, 'INVESTABLE'))), '+40.0 pts (too few names to read; n 3, 3 names)', 'a record of the rest with no outcome');
  eq(add(group('ZRA', 5, 2, '1W', A1, 'WATCHLIST').concat(group('ZIA', 3, 3, '1W', A2, 'INVESTABLE'), [{ sym: 'ZIA9.US', hor: '1W', tgt: A2, roi: '', inv: 'INVESTABLE', out: 'WIN' }])), '+60.0 pts (too few names to read; n 3 of 4, 3 names)', 'a record of the label without a return');
  // the all-time figure on the tile is untouched
  const bo = run(OLD, SCEN.ahead()), bn = run(src, SCEN.ahead()), big = b => String(val(sheet(b, T10), +tileOf(b)[0].split(':')[0] - 1, +tileOf(b)[0].split(':')[1]));
  eq(big(bn), big(bo), 'the big figure'); eq(big(bn), '90.0%');
}

function checkSelf(src) {
  const c = pure(src);
  eq(c.dp2EvidenceRestOn_(), true, 'default on');
  for (const off of ['0', 'off', 'false', 'no', 'Off', ' no ']) eq(makeEnv(src, { fetch: NO_NET, props: { DP2_EVIDENCE_REST: off } }).ctx.dp2EvidenceRestOn_(), false, off);
  for (const on of ['yes', '1', 'on', '']) eq(makeEnv(src, { fetch: NO_NET, props: { DP2_EVIDENCE_REST: on } }).ctx.dp2EvidenceRestOn_(), true, 'any other word = on: ' + on);
  const LINE = "checks.push({ name: 'v1.4.16 core: the evidence tile is read against the rest of the list, like for like (DP2_EVIDENCE_REST: ' + (dp2EvidenceRestOn_() ? 'on' : 'off') + ')', ok: dp2EvidenceRestCoreOk_() });";
  ok(src.indexOf(LINE) > 0, 'self-test line');
  const st = c.dp2SelfTest().checks.filter(x => /^v1\.4\.16 core/.test(x.name));
  eq(st.length, 1); eq(st[0].ok, true); ok(/\(DP2_EVIDENCE_REST: on\)$/.test(st[0].name), st[0].name);
  ok(/\(DP2_EVIDENCE_REST: off\)$/.test(makeEnv(src, { fetch: NO_NET, props: { DP2_EVIDENCE_REST: 'off' } }).ctx.dp2SelfTest().checks.filter(x => /^v1\.4\.16 core/.test(x.name))[0].name), 'the line says off');
  let tried = 0;
  for (const [from, to] of [["    if (!g || g[1] < 5) continue;\n", "    if (!g || g[1] < 8) continue;\n"],
                            ["    k = mk + '|' + hz + '|' + wk; up = roi > 0 ? 1 : 0;", "    k = mk + '|' + wk; up = roi > 0 ? 1 : 0;"],
                            ["    if (!seen.hasOwnProperty(inv[i][2])) { seen[inv[i][2]] = true; out.names++; }", "    out.names++;"],
                            ["/ 86400000 + 3) / 7);", "/ 86400000 + 4) / 7);"],
                            ["(g > 0 ? '+' : (g < 0 ? '\\u2212' : ''))", "(g > 0 ? '+' : '')"],
                            ["<= 2 * Math.sqrt(p * (1 - p) / s.names)", "<= 2 * Math.sqrt(p * (1 - p) / s.n)"]]) {
    if (src.split(from).length !== 2) continue;   // a mutant of this very site: the other checks answer for it
    tried++;
    eq(pure(src.replace(from, () => to)).dp2EvidenceRestCoreOk_(), false, 'the self-check notices: ' + to.trim().slice(0, 50));
  }
  ok(tried >= 5, 'the self-check was tried against a broken rule');
  const env = makeEnv(src, { fetch: NO_NET, perf: perf(SCEN.gap()) }); env.ctx.buildTop10V2();
  eq(env.reads.DP2_EVIDENCE_REST, 1, 'the property is read once in a build');
}

function battery(label) {
  test(label + 'C0 oracle: the v1.4.15 file + nine hunks; versions; +7 functions; ES5 / ASCII; no new write to a sheet', checkOracle);
  test(label + 'C1 the pure rules: the market, the week, the groups, the reading, the text', () => checkCore(NEW));
  test(label + 'C2 the gap: the tile is read against the rest of the list, and the chart shows both', () => checkGap(NEW));
  test(label + 'C3 only the tile, the hit-rate chart and its data differ from the 1.4.15 build', () => checkOnlyThose(NEW));
  test(label + 'C4 golden negative: off, no window, no dates, nothing in the window = the 1.4.15 build', () => checkGolden(NEW));
  test(label + 'C5 a missing column, another window, the edge of the window, records left out', () => checkKinds(NEW));
  test(label + 'C6 the property and the self-test line', () => checkSelf(NEW));
}
const digest = () => sha256(JSON.stringify(Object.keys(SCEN).map(k => { const b = buildWith(NEW, 'both', { perf: perf(SCEN[k]()) }); return [k, b.sheets[T10].cells, b.sheets[CH].cells, b.sheets[PDV].cells]; })));
battery('');
const d1 = digest();
battery('again: ');
test('the battery is deterministic', () => eq(digest(), d1, 'two runs, one digest'));

const MUTANTS = [
  ['the comparison is never made', "  var er = !!rd && cTgt !== undefined && dp2EvidenceRestOn_(),", "  var er = false && cTgt !== undefined && dp2EvidenceRestOn_(),"],
  ['the property is not read', "cTgt !== undefined && dp2EvidenceRestOn_(), cSym", "cTgt !== undefined && true, cSym"],
  ['on with no word of the property', "function dp2EvidenceRestOn_() { return !/^(0|off|false|no)$/i.test(", "function dp2EvidenceRestOn_() { return /^(1|on|true|yes)$/i.test("],
  ['an empty window still speaks', "  if (er && rN) out.rest = ", "  if (er) out.rest = "],
  ['the window is ignored', "if (erKey >= rFrom) erRows.push(", "if (erKey !== '') erRows.push("],
  ['the missing column is not named', "{ days: rd, col: false, miss: erMiss }", "{ days: rd, col: false, miss: 'Symbol' }"],
  ['a missing return column is not noticed', "(cRoi === undefined ? 'Realized ROI %' : '')", "''"],
  ['the count of the window is not passed on', "dp2EvidenceRestCore_(erRows, rd, rN)", "dp2EvidenceRestCore_(erRows, rd, 0)"],
  ['the outcome is read for the investability', "vals[r][cRoi], vals[r][cInv], vals[r][cOut]]); }", "vals[r][cRoi], vals[r][cOut], vals[r][cInv]]); }"],
  ['a group of four is enough', "    if (!g || g[1] < 5) continue;\n", "    if (!g || g[1] < 4) continue;\n"],
  ['a group of five is not enough', "    if (!g || g[1] < 5) continue;\n", "    if (!g || g[1] < 6) continue;\n"],
  ['a zero return is a rise', "up = roi > 0 ? 1 : 0;", "up = roi >= 0 ? 1 : 0;"],
  ['the horizon is ignored', "    k = mk + '|' + hz + '|' + wk;", "    k = mk + '|' + wk;"],
  ['the market is ignored', "    k = mk + '|' + hz + '|' + wk;", "    k = hz + '|' + wk;"],
  ['the week is ignored', "    k = mk + '|' + hz + '|' + wk;", "    k = mk + '|' + hz;"],
  ['the case of the horizon matters', "hz = dp2Str_(rows[i][1]).trim().toUpperCase();", "hz = dp2Str_(rows[i][1]).trim();"],
  ['the label\'s own records are in the rest', "inv.push([k, up, dp2Str_(rows[i][0]).trim().toUpperCase()]);\n      continue;\n", "inv.push([k, up, dp2Str_(rows[i][0]).trim().toUpperCase()]);\n"],
  ['an unscored record of the label is compared', "      if (o === 'WIN' || o === 'LOSS') inv.push(", "      if (o !== 'x') inv.push("],
  ['a record without a return counts as a fall', "    if (roi === null || !mk || !hz || wk === '') continue;\n", "    if (!mk || !hz || wk === '') continue;\n"],
  ['the week starts on a Sunday', "/ 86400000 + 3) / 7);", "/ 86400000 + 4) / 7);"],
  ['a symbol without a suffix has no market', "  return i > 0 && i < s.length - 1 ? s.slice(i + 1) : 'US';", "  return i > 0 && i < s.length - 1 ? s.slice(i + 1) : '';"],
  ['a name is counted for each record', "    if (!seen.hasOwnProperty(inv[i][2])) { seen[inv[i][2]] = true; out.names++; }", "    out.names++;"],
  ['the base is the group\'s count of rises', "out.base += g[0] / g[1];", "out.base += g[0];"],
  ['the gap has the wrong sign', "(g > 0 ? '+' : (g < 0 ? '\\u2212' : ''))", "(g < 0 ? '+' : (g > 0 ? '\\u2212' : ''))"],
  ['the gap is the label\'s own share', "  var g = Math.round((s.ups - s.base) / s.n * 1000) / 10;", "  var g = Math.round(s.ups / s.n * 1000) / 10;"],
  ['the window\'s count is always shown', "(s.n < s.of ? ' of ' + dp2Fmt_(s.of) : '')", "(' of ' + dp2Fmt_(s.of))"],
  ['the reading counts records, not names', "<= 2 * Math.sqrt(p * (1 - p) / s.names)", "<= 2 * Math.sqrt(p * (1 - p) / s.n)"],
  ['one standard error is the band', "<= 2 * Math.sqrt(p * (1 - p) / s.names)", "<= 1 * Math.sqrt(p * (1 - p) / s.names)"],
  ['the band has no width', "<= 2 * Math.sqrt(p * (1 - p) / s.names) + 1e-9", "<= 1e-9"],
  ['nine names are read', "s.names < 10) return 'too few names to read';", "s.names < 9) return 'too few names to read';"],
  ['the tile is not given the text', " + dp2EvidenceRestTxt_(hit.rest), color: DP2C.amber }", ", color: DP2C.amber }"],
  ['no bars', "  if (hit.rest && hit.rest.col && hit.rest.n > 0) { var erAt = 0;", "  if (false) { var erAt = 0;"],
  ['bars with nothing to compare', "  if (hit.rest && hit.rest.col && hit.rest.n > 0) { var erAt = 0;", "  if (hit.rest && hit.rest.col) { var erAt = 0;"],
  ['the bars go to the top', "if (/^INVESTABLE /.test(hRows[rj][0])) erAt = rj + 1;", "if (false) erAt = rj + 1;"],
  ['the bars come before the since bar', "if (/^INVESTABLE /.test(hRows[rj][0])) erAt = rj + 1;", "if (/^INVESTABLE \\(/.test(hRows[rj][0])) erAt = rj + 1;"],
  ['the rest bar shows the label\'s share', "['Rest of list, like for like', hit.rest.base / hit.rest.n, 0.5]", "['Rest of list, like for like', hit.rest.ups / hit.rest.n, 0.5]"],
  ['the label\'s bar shows the window\'s count', "' d (n ' + dp2Fmt_(hit.rest.n) + ')', hit.rest.ups / hit.rest.n, 0.5]", "' d (n ' + dp2Fmt_(hit.rest.of) + ')', hit.rest.ups / hit.rest.n, 0.5]"],
  ['the title is not extended', "; hTitle += ' - like for like: same market, horizon and target week'; }", "; }"],
  ['the title is always extended', "  var hTitle = 'Hit rate by engine label - 50% is a coin flip';", "  var hTitle = 'Hit rate by engine label - 50% is a coin flip - like for like: same market, horizon and target week';"],
  ['the version is not raised', "var DP2_VERSION = '1.4.16';", "var DP2_VERSION = '1.4.15';"],
  ['the self-check always passes', "    return a && b && c && d;\n  } catch (x) { return false; }\n}\n/* PURE (v1.4.4 [PLAN-ACCEPT])", "    return true;\n  } catch (x) { return false; }\n}\n/* PURE (v1.4.4 [PLAN-ACCEPT])"]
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
