#!/usr/bin/env node
/* tests/test_refresh_v1210_reformat_resume.js
 * Harness for apps_script/05_Refresh.gs v1.21.0 [REFORMAT-RESUME] and apps_script/01_Menu.gs v2.20.4:
 * 'Reformat All Sheets' gets a time budget per run (Script Property REFORMAT_ALL_BUDGET_S, default 240 s) and a
 * cursor (REFORMAT_ALL_CURSOR), so a run stops between pages before Apps Script's 6-minute limit and the next run
 * continues where it stopped; the menu message says how many pages are left.
 *
 * Two trees over the REAL file, each in its own vm context: the delivered source (NEW) and the v1.20.0 file (OLD,
 * rebuilt from NEW through tests/js/refresh_history.js, SHA-256 pinned). Every dependency of reformatAllSheets_
 * is a stub that records what the run did; the clock is fake and each page advances it by its own duration.
 *   F1 version lockstep, inventory (+6, 0 removed), ASCII header block
 *   F2 GOLDEN NEGATIVE: a run from the first page that fits = the v1.20.0 run (pages, logs, statuses, result keys)
 *   F3 slow pages: the run stops before the budget, saves the cursor; the next runs continue; every page once
 *   F4 the first page of a run always starts, even when it alone passes the budget
 *   F5 an unusable cursor (other page list, older than 24 h, from the future, malformed, out of range) starts over
 *   F6 a failed page is counted and passed; the cursor still moves on
 *   F7 the budget property: bounds, default, junk
 *   F8 the admission rule
 *   F9 no Script Properties: the run still stops in time (no cursor kept)
 *   F10 01_Menu 2.20.4: the message comes from the result
 *   F11 a page that failed in an earlier run of the pass is named when the pass finishes (Codex P2 on #1193)
 * The last line is 'PASS k/k' (exit 1 on any failure).
 */
'use strict';
const fs = require('fs');
const path = require('path');
const vm = require('vm');
const ROOT = path.join(__dirname, '..');
const FILE = path.join(ROOT, 'apps_script', '05_Refresh.gs');
const MENU = path.join(ROOT, 'apps_script', '01_Menu.gs');
const NEW = fs.readFileSync(FILE, 'utf8');
const HISTORY = require('./js/refresh_history.js');
const OLD = HISTORY.v1200Source(NEW);

let passed = 0, failed = 0;
function test(name, fn) {
  try { fn(); passed++; console.log('PASS ' + name); } catch (e) { failed++; console.log('FAIL ' + name + ': ' + (e && e.stack || e)); }
}
function eq(a, b, msg) {
  const x = JSON.stringify(a), y = JSON.stringify(b);
  if (x !== y) throw new Error((msg || 'not equal') + '\n  got:  ' + x + '\n  want: ' + y);
}
function ok(c, msg) { if (!c) throw new Error(msg || 'assertion failed'); }
const plain = (v) => (v === undefined ? undefined : JSON.parse(JSON.stringify(v)));

const PAGES = ['Market_Leaders', 'Global_Markets', 'Commodities_FX', 'Mutual_Funds', 'My_Portfolio', 'Insights_Analysis',
  'Top_10_Investments', 'Data_Dictionary', 'Decision_Matrix', 'Signal_History', 'Portfolio_Decision_v2', 'Top_10_Investments_v2'];

/* One world: a fake clock, a property store and recorders shared by every run in it. */
function world(o) {
  o = o || {};
  const w = {clock: o.start || Date.UTC(2026, 11, 6, 6, 0, 0), props: Object.assign({}, o.props || {}), noProps: !!o.noProps,
    formatted: [], logs: [], status: [], propOps: []};
  return w;
}

function run(src, w, o) {
  o = o || {};
  const pages = o.pages || PAGES;
  const dur = o.durations || {};
  const fails = o.fails || {};
  class FakeDate extends Date {
    constructor(...a) { if (a.length) super(...a); else super(w.clock); }
    static now() { return w.clock; }
  }
  const ctx = vm.createContext({console: {log() {}, warn() {}, error() {}}, JSON, Math, Object, Array, String, Number,
    isFinite, Date: FakeDate});
  vm.runInContext(src, ctx, {filename: '05_Refresh.gs'});
  ctx.getSupportedPages = () => pages.slice();
  ctx.withScriptLock_ = (fn) => fn();
  ctx.applySheetFormatting_ = (name) => {
    w.formatted.push(name);
    w.clock += (dur[name] !== undefined ? dur[name] : (o.each !== undefined ? o.each : 5000));
    if (fails[name]) throw new Error('format failed: ' + name);
  };
  ctx.getRefreshErrorMessage_ = (err) => String(err && err.message || err);
  ctx.logRun_ = (level, action, page, msg, meta) => { w.logs.push([level, action, page, msg, plain(meta)]); };
  ctx.writeGlobalStatus_ = (s) => { w.status.push(plain(s)); };
  ctx.PropertiesService = {getScriptProperties() {
    if (w.noProps) throw new Error('no properties here');
    return {
      getProperty(k) { w.propOps.push(['get', k]); return Object.prototype.hasOwnProperty.call(w.props, k) ? w.props[k] : null; },
      setProperty(k, v) { w.propOps.push(['set', k]); w.props[k] = String(v); },
      deleteProperty(k) { w.propOps.push(['delete', k]); delete w.props[k]; }
    };
  }};
  const res = plain(ctx.reformatAllSheets_());
  return {res, ctx};
}

function fns(src) {
  const out = new Set();
  const re = /^function\s+([A-Za-z0-9_$]+)\s*\(/gm;
  let m;
  while ((m = re.exec(src))) out.add(m[1]);
  return out;
}

const OLD_KEYS = ['ok', 'action', 'successCount', 'failCount', 'totalSheets', 'durationMs', 'results'];
const pick = (r, keys) => keys.reduce((a, k) => { a[k] = r[k]; return a; }, {});

test('F1 version lockstep, inventory (+6, 0 removed), ASCII header block', () => {
  ok(OLD, 'the v1.20.0 rebuild is empty: tests/js/refresh_edits_v1210.json no longer matches');
  ok(NEW.indexOf(' * Version: 1.21.0') >= 0 && NEW.indexOf("var REFRESH_VERSION = '1.21.0';") >= 0, 'version 1.21.0');
  ok(OLD.indexOf(' * Version: 1.20.0') >= 0 && OLD.indexOf("var REFRESH_VERSION = '1.20.0';") >= 0, 'rebuilt 1.20.0');
  const a = fns(OLD), b = fns(NEW);
  eq([...a].filter((n) => !b.has(n)), [], 'removed');
  eq([...b].filter((n) => !a.has(n)).sort(), ['reformatAdmitCore_', 'reformatBudgetMsCore_', 'reformatCursorFailedCore_',
    'reformatCursorJsonCore_', 'reformatCursorStartCore_', 'reformatProps_'], 'added');
  ok(!/[^\x00-\x7F]/.test(NEW.split(' * v1.21.0 (2026-12-06)')[1].split(' * v1.20.0 (2026-11-25)')[0]), 'ASCII header');
});

test('F2 GOLDEN NEGATIVE: a run from the first page that fits = the v1.20.0 run', () => {
  for (const fails of [{}, {Mutual_Funds: true}]) {
    const w1 = world(), w2 = world();
    const a = run(OLD, w1, {fails}).res, b = run(NEW, w2, {fails}).res;
    eq(w2.formatted, w1.formatted, 'pages');
    eq(w2.logs, w1.logs, 'logs');
    eq(w2.status, w1.status, 'statuses');
    eq(pick(b, OLD_KEYS), pick(a, OLD_KEYS), 'result');
    eq([b.partial, b.startIndex, b.nextPage, b.remaining, b.failedPages], [false, 0, '', 0, Object.keys(fails)], 'new keys');
    eq(w2.propOps.filter((x) => x[0] !== 'get'), [], 'no property written');
    eq(w2.formatted, PAGES, 'every page once');
  }
});

test('F3 slow pages: stop before the budget, keep the cursor, continue next run; every page once', () => {
  const w = world();
  const r1 = run(NEW, w, {each: 60000}).res;     // 60 s a page, 240 s budget -> 3 pages
  eq([r1.partial, r1.successCount, r1.startIndex, r1.nextPage, r1.remaining], [true, 3, 0, 'Mutual_Funds', 9]);
  eq(JSON.parse(w.props.REFORMAT_ALL_CURSOR), {next: 3, pages: PAGES.join('|'), at: w.clock});
  eq(w.status[w.status.length - 1].healthStatus, 'REFORMAT_ALL_PARTIAL');
  const log1 = w.logs[w.logs.length - 1];
  eq([log1[0], log1[4].status, log1[4].nextPage, log1[4].remaining], ['INFO', 'PARTIAL', 'Mutual_Funds', 9]);
  ok(log1[3] === 'Reformat all sheets paused: 3 ok, 0 failed in 180000 ms; 9 page(s) left. ' +
    'Run Reformat All Sheets again to continue from Mutual_Funds.', log1[3]);
  w.clock += 600000;
  const r2 = run(NEW, w, {each: 60000}).res;
  eq([r2.partial, r2.startIndex, r2.nextPage], [true, 3, 'Top_10_Investments']);
  ok(w.logs[w.logs.length - 1][3].indexOf('(continued from page 4 of 12)') > 0, 'resumed note');
  w.clock += 600000;
  run(NEW, w, {each: 60000});
  w.clock += 600000;
  const r4 = run(NEW, w, {each: 60000}).res;
  eq([r4.partial, r4.startIndex, r4.remaining, r4.successCount], [false, 9, 0, 3]);
  eq(w.formatted, PAGES, 'every page exactly once, in order');
  ok(!('REFORMAT_ALL_CURSOR' in w.props), 'the finished run deletes the cursor');
  eq(w.status[w.status.length - 1].healthStatus, 'REFORMAT_ALL_DONE');
  ok(w.logs[w.logs.length - 1][3] === 'Reformat all sheets completed: 3 ok, 0 failed in 180000 ms (continued from page 10 of 12).',
    w.logs[w.logs.length - 1][3]);
  const w5 = world({props: {}});
  run(NEW, w5, {each: 1000});                    // after the cursor is gone: a fresh, complete run
  eq(w5.formatted, PAGES);
});

test('F4 the first page of a run always starts, even alone over the budget', () => {
  const w = world();
  const r = run(NEW, w, {durations: {Market_Leaders: 400000}}).res;
  eq([w.formatted, r.partial, r.nextPage], [['Market_Leaders'], true, 'Global_Markets']);
  const r2 = run(NEW, w, {durations: {Global_Markets: 400000}}).res;
  eq([w.formatted.slice(1), r2.startIndex, r2.nextPage], [['Global_Markets'], 1, 'Commodities_FX']);
});

test('F5 an unusable cursor starts over', () => {
  const now = Date.UTC(2026, 11, 6, 6, 0, 0);
  const good = {next: 4, pages: PAGES.join('|'), at: now - 3600000};
  const cases = [
    [JSON.stringify(good), 4],
    [JSON.stringify(Object.assign({}, good, {pages: PAGES.slice(1).join('|')})), 0],
    [JSON.stringify(Object.assign({}, good, {at: now - 86400001})), 0],
    [JSON.stringify(Object.assign({}, good, {at: now + 60000})), 0],
    [JSON.stringify(Object.assign({}, good, {next: 12})), 0],
    [JSON.stringify(Object.assign({}, good, {next: 0})), 0],
    [JSON.stringify(Object.assign({}, good, {next: 2.5})), 0],
    ['not json', 0], ['', 0], ['null', 0], ['[]', 0]
  ];
  const ctx = run(NEW, world(), {}).ctx;
  for (const [raw, want] of cases) eq(ctx.reformatCursorStartCore_(raw, PAGES, now), want, raw);
  const w = world({start: now, props: {REFORMAT_ALL_CURSOR: JSON.stringify(Object.assign({}, good, {pages: 'a|b'}))}});
  const r = run(NEW, w, {}).res;
  eq([r.startIndex, w.formatted.length, 'REFORMAT_ALL_CURSOR' in w.props], [0, 12, false]);
});

test('F6 a failed page is counted and passed; the cursor moves on', () => {
  const w = world();
  const r1 = run(NEW, w, {each: 60000, fails: {Commodities_FX: true}}).res;
  eq([r1.successCount, r1.failCount, r1.ok, r1.nextPage], [2, 1, false, 'Mutual_Funds']);
  eq(w.logs[0][0] + ' ' + w.logs[0][3], 'WARN Reformat failed for Commodities_FX: format failed: Commodities_FX');
  eq(w.logs[1][4].status, 'WARN');
  const r2 = run(NEW, w, {each: 60000}).res;
  eq(r2.startIndex, 3);
  eq(JSON.parse(w.props.REFORMAT_ALL_CURSOR).failed, ['Commodities_FX'], 'the cursor keeps the failure');
  eq(r2.failedPages, ['Commodities_FX']);
});

test('F11 a page that failed in an earlier run of the pass is named when the pass finishes', () => {
  const w = world();
  run(NEW, w, {each: 60000, fails: {Commodities_FX: true}});
  run(NEW, w, {each: 60000});
  run(NEW, w, {each: 60000});
  const r4 = run(NEW, w, {each: 60000}).res;
  eq([r4.partial, r4.failCount, r4.ok, r4.failedPages], [false, 0, false, ['Commodities_FX']]);
  const last = w.logs[w.logs.length - 1];
  eq([last[0], last[4].status], ['WARN', 'WARN']);
  ok(last[3] === 'Reformat all sheets completed: 3 ok, 0 failed in 180000 ms (continued from page 10 of 12); ' +
    '1 page(s) failed in an earlier run: Commodities_FX.', last[3]);
  ok(w.status[w.status.length - 1].message.indexOf('1 page(s) failed in an earlier run: Commodities_FX') > 0, 'status');
  ok(!('REFORMAT_ALL_CURSOR' in w.props), 'cursor deleted');
  const ctx = run(NEW, world(), {}).ctx;
  const now = Date.UTC(2026, 11, 6, 6, 0, 0);
  const cur = (o) => JSON.stringify(Object.assign({next: 4, pages: PAGES.join('|'), at: now - 1000}, o));
  eq(ctx.reformatCursorFailedCore_(cur({failed: ['Mutual_Funds', 'Nope', 'Mutual_Funds']}), PAGES, now), ['Mutual_Funds']);
  eq(ctx.reformatCursorFailedCore_(cur({failed: 'Mutual_Funds'}), PAGES, now), []);
  eq(ctx.reformatCursorFailedCore_(cur({failed: ['Mutual_Funds'], at: now - 86400001}), PAGES, now), [], 'stale cursor');
  eq(ctx.reformatCursorJsonCore_(3, ['a', 'b'], 7, ['a']), '{"next":3,"pages":"a|b","at":7,"failed":["a"]}');
  const msg = vm.runInContext('menuReformatMessageCore_', (() => { const c = vm.createContext({console, JSON, Math, Object,
    Array, String, Number, Date}); vm.runInContext(fs.readFileSync(MENU, 'utf8'), c); return c; })());
  eq(msg(r4), 'Reformat finished with 1 failed page(s): Commodities_FX.\n\nOpen each one and use "Apply Format To Current ' +
    'Page" (see _Run_Log).\n\nAction: Reformat All Sheets\nDuration: 180.00 sec');
});

test('F7 the budget property: bounds, default, junk', () => {
  const ctx = run(NEW, world(), {}).ctx;
  const cases = [['', 240000], [null, 240000], [undefined, 240000], ['100', 100000], [' 120 ', 120000], ['30', 60000],
    ['999', 330000], ['abc', 240000], ['0', 240000], ['-5', 240000], ['12.5', 60000], ['300', 300000]];
  for (const [raw, want] of cases) eq(ctx.reformatBudgetMsCore_(raw), want, String(raw));
  const w = world({props: {REFORMAT_ALL_BUDGET_S: '100'}});
  const r = run(NEW, w, {each: 30000}).res;    // 30 s pages, 100 s: 0->30->60 (+34.5 = 94.5 ok) ->90 (+34.5 > 100) stop
  eq([r.successCount, r.nextPage], [3, 'Mutual_Funds']);
});

test('F8 the admission rule', () => {
  const ctx = run(NEW, world(), {}).ctx;
  eq(ctx.reformatAdmitCore_(999999, 999999, 240000, true), true, 'first page');
  eq(ctx.reformatAdmitCore_(188250, 0, 240000, false), true, '188.25 s + 45 s x 1.15 = 240 s fits');
  eq(ctx.reformatAdmitCore_(188251, 0, 240000, false), false, 'one ms over');
  eq(ctx.reformatAdmitCore_(100000, 120000, 240000, false), true, '100 + 138 = 238');
  eq(ctx.reformatAdmitCore_(110000, 120000, 240000, false), false, '110 + 138 = 248');
  eq(ctx.reformatCursorJsonCore_(3, ['a', 'b'], 7), '{"next":3,"pages":"a|b","at":7}');
});

test('F9 no Script Properties: the run still stops in time, nothing kept', () => {
  const w = world({noProps: true});
  const r = run(NEW, w, {each: 60000}).res;
  eq([r.partial, r.successCount, r.nextPage], [true, 3, 'Mutual_Funds']);
  const r2 = run(NEW, w, {each: 60000}).res;
  eq(r2.startIndex, 0, 'no cursor: the next run starts over');
});

test('F10 01_Menu 2.20.4: the message comes from the result', () => {
  const src = fs.readFileSync(MENU, 'utf8');
  ok(src.indexOf(' * Version: 2.20.4') >= 0 && src.indexOf("var SCRIPT_MENU_VERSION = '2.20.4';") >= 0, 'menu version');
  ok(src.indexOf("}, { showSuccess: false });\n}\nfunction menuReformatMessageCore_(res) {") > 0, 'own alert');
  const ctx = vm.createContext({console, JSON, Math, Object, Array, String, Number, Date});
  vm.runInContext(src, ctx, {filename: '01_Menu.gs'});
  eq(ctx.menuReformatMessageCore_({partial: true, successCount: 3, failCount: 0, remaining: 9, nextPage: 'Mutual_Funds', durationMs: 180000}),
    'Reformatted 3 page(s) in this run; 9 page(s) left.\n\nRun "Reformat All Sheets" again to continue from Mutual_Funds.' +
    '\n\nAction: Reformat All Sheets\nDuration: 180.00 sec');
  eq(ctx.menuReformatMessageCore_({partial: true, successCount: 2, failCount: 1, remaining: 9, nextPage: 'X', durationMs: 1,
    failedPages: ['Y']}),
    'Reformatted 2 page(s) in this run (1 failed, see _Run_Log); 9 page(s) left.\n\nRun "Reformat All Sheets" again to continue from X.' +
    '\nFailed so far: Y.\n\nAction: Reformat All Sheets\nDuration: 0.00 sec');
  eq(ctx.menuReformatMessageCore_({partial: false, successCount: 11, failCount: 1, durationMs: 2500}),
    'Reformat finished: 11 page(s) ok, 1 failed (see _Run_Log).\n\nAction: Reformat All Sheets\nDuration: 2.50 sec');
  eq(ctx.menuReformatMessageCore_({partial: false, successCount: 12, failCount: 0, durationMs: 2500}),
    'All supported sheets were reformatted.\n\nAction: Reformat All Sheets\nDuration: 2.50 sec');
  eq(ctx.menuReformatMessageCore_(null), 'All supported sheets were reformatted.\n\nAction: Reformat All Sheets\nDuration: 0.00 sec');
});

console.log((failed ? 'FAIL ' : 'PASS ') + passed + '/' + (passed + failed));
process.exit(failed ? 1 : 0);
