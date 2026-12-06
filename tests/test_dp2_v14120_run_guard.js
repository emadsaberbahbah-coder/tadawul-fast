#!/usr/bin/env node
'use strict';
/* tests/test_dp2_v14120_run_guard.js - 27_Decision_Pages_v2.gs v1.4.12 [RUN-GUARD] (review of the Apps Script project,
 * 5 Dec 2026: buildDecisionPagesV2 stopped at the 6-minute limit on 16 hourly runs from 1 to 5 Dec; the 1.4.11 step
 * lines put 6 of the stops in the unbudgeted stale-row flags step, 9 inside a slow first page, 1 inside an admitted
 * second page).
 *   B0  the delivered file = the v1.4.11 file + the 13 enumerated hunks (tests/js/dp2_edits_v14120.json); lockstep
 *   G1  PURE: dp2DrawAdmitCore_, dp2DrawKeptNote_, dp2FlagsDueCore_, dp2GuardCoreOk_
 *   G2  a normal guarded run draws both pages, records the drawing times and makes one flags pass without the count
 *   G3  a first page that reaches its drawing step late is kept: nothing cleared, stamped, the run ends there
 *   G4  a second page whose drawing would not finish by 330 s is kept; one that fits is drawn
 *   G5  the flags pass: every 6 h, starts by 240 s, stops between market pages past 330 s, stamps only a full pass
 *   G6  DP2_RUN_GUARD off = the v1.4.11 run (same pages, toasts, properties, sheet calls and step words)
 *   G7  the real builders ask before they clear; slot and menu builds keep their rules; the run flag is reset
 *   mutants
 * Usage: node tests/test_dp2_v14120_run_guard.js [source]. The last line is 'PASS k/k'.
 */
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const vm = require('vm');
const ROOT = path.join(__dirname, '..');
const HISTORY = require(path.join(ROOT, 'tests', 'js', 'dp2_history.js'));
const NEW = HISTORY.v14120Source(fs.readFileSync(process.argv[2] || path.join(ROOT, 'apps_script', '27_Decision_Pages_v2.gs'), 'utf8'));   // v1.4.13 delivered: the v1.4.12 file rebuilt
const OLD = HISTORY.v14110Source(NEW);   // the v1.4.11 file rebuilt from the delivered one (SHA-256 pinned)
const sha256 = s => crypto.createHash('sha256').update(s).digest('hex');
let passed = 0, failed = 0;
function test(name, fn) {
  try { fn(); passed++; console.log('PASS ' + name); }
  catch (e) { failed++; console.log('FAIL ' + name + '\n  ' + String(e && e.stack || e).split('\n').slice(0, 6).join('\n  ')); }
}
function eq(a, b, m) { if (JSON.stringify(a) !== JSON.stringify(b)) throw new Error((m || 'eq') + ': ' + JSON.stringify(a) + ' !== ' + JSON.stringify(b)); }
function ok(c, m) { if (!c) throw new Error(m || 'not ok'); }

const FLAG_PAGES = ['Market_Leaders', 'Global_Markets', 'Commodities_FX', 'Mutual_Funds'];
/* one market page: a header row and three rows (one unread); conditional-format calls advance the clock by setMs */
function marketSheet(name, clock, calls, setMs, ruleInPlace) {
  const grid = [['Symbol', 'Price', 'Warnings', 'Last Updated (UTC)'], ['AAA.US', 1, '', '2026-12-04 10:00'],
    ['BBB.US', 2, 'acquisition_status:unavailable', '2026-12-04 10:00'], ['CCC.US', 3, '', '2026-12-04 10:00']];
  const maxRows = 1000, maxCols = 26;
  let cf = [];
  const sheet = {
    getName: () => name,
    getLastRow: () => grid.length, getLastColumn: () => grid[0].length,
    getMaxRows: () => maxRows, getMaxColumns: () => maxCols,
    getRange(r, c, nr, nc) {
      nr = nr === undefined ? 1 : nr; nc = nc === undefined ? 1 : nc;
      const a1 = name + '!R' + r + 'C' + c + ':R' + (r + nr - 1) + 'C' + (c + nc - 1);
      return {
        getA1Notation: () => a1,
        getValues() {
          calls.push('getValues|' + name + '|' + r + ',' + c + ',' + nr + ',' + nc);
          return Array.from({ length: nr }, (_, i) => Array.from({ length: nc }, (_, j) => { const row = grid[r - 1 + i]; return row && row[c - 1 + j] !== undefined ? row[c - 1 + j] : ''; }));
        }
      };
    },
    getConditionalFormatRules() { calls.push('getConditionalFormatRules|' + name); return cf.slice(); },
    setConditionalFormatRules(rules) { calls.push('setConditionalFormatRules|' + name + '|' + rules.length); clock.now += setMs || 0; cf = rules.slice(); }
  };
  sheet._cf = () => cf;
  sheet._seed = (rule) => { cf = [rule]; };
  return sheet;
}
function ruleBuilder() {
  const spec = { f: '', ranges: [] };
  const b = {
    whenFormulaSatisfied(f) { spec.f = f; return b; }, setBackground() { return b; }, setFontColor() { return b; },
    setRanges(rs) { spec.ranges = rs.slice(); return b; },
    build() { return { getBooleanCondition: () => ({ getCriteriaValues: () => [spec.f] }), getRanges: () => spec.ranges.slice(), _f: spec.f }; }
  };
  return b;
}
/* pages: { pd: { pre, draw, throws }, t10: {...} } - each stub spends `pre` ms, asks the drawing step exactly where the
 * real builders do (dp2DrawLate_ in v1.4.12, dp2SlotTooLate_ in v1.4.11) and spends `draw` ms only when admitted. */
function env(source, props, pages, opts) {
  opts = opts || {};
  const clock = { now: Date.UTC(2026, 11, 5, 13, 40, 50) };
  const P = Object.assign({}, props || {}), toasts = [], built = [], drawn = [], lines = [], calls = [];
  class FakeDate extends Date { constructor(...a) { if (a.length === 0) super(clock.now); else super(...a); } static now() { return clock.now; } }
  const sheets = {};
  for (const n of FLAG_PAGES) sheets[n] = marketSheet(n, clock, calls, (opts.setMs || {})[n] || 0);
  const book = { toast: (m) => toasts.push(String(m)), getSheetByName: (n) => sheets[n] || null, getSpreadsheetTimeZone: () => 'Asia/Riyadh' };
  const ctx = {
    Date: FakeDate, Math, JSON, Object, Array, String, Number, RegExp, isNaN, isFinite, parseFloat, parseInt, Error,
    console: { log: (m) => lines.push(String(m)) },
    SpreadsheetApp: { getActive: () => book, getActiveSpreadsheet: () => book, getUi() { throw new Error('no ui'); }, newConditionalFormatRule: ruleBuilder },
    PropertiesService: { getScriptProperties: () => ({ getProperty: k => Object.prototype.hasOwnProperty.call(P, k) ? P[k] : null, setProperty: (k, v) => { P[k] = String(v); }, getProperties: () => Object.assign({}, P) }) },
    Utilities: { formatDate: () => '2026-12-05 13:40', sleep() {} },
    Logger: { log() {} }, LockService: { getScriptLock: () => ({ tryLock: () => true, releaseLock() {} }) },
    ScriptApp: { getProjectTriggers: () => [] }, MailApp: {}, UrlFetchApp: {}, Session: {}, Charts: {}, HtmlService: {}
  };
  vm.createContext(ctx);
  vm.runInContext(source, ctx, { filename: '27_Decision_Pages_v2.gs' });
  const mk = name => () => {
    const spec = pages[name] || { pre: 1000, draw: 1000 };
    ctx.dp2RunStart_();
    built.push(name);
    clock.now += spec.pre || 0;
    if (spec.throws) throw new Error('synthetic ' + name + ' failure');
    const late = typeof ctx.dp2DrawLate_ === 'function' ? ctx.dp2DrawLate_(name) : ctx.dp2SlotTooLate_();
    if (late) return { rows: 0, late: true, ms: ctx.dp2RunElapsed_() };
    drawn.push(name);
    clock.now += spec.draw || 0;
    return { rows: 5 };
  };
  ctx.buildPortfolioDecisionV2 = mk('pd');
  ctx.buildTop10V2 = mk('t10');
  return { ctx, P, toasts, built, drawn, clock, lines, calls, sheets };
}
const words = e => e.lines.filter(l => l.indexOf('[DP2 ') === 0).map(l => l.replace(/^\[DP2 [0-9.]+\] /, ''));
const msOf = (e, k) => { const b = JSON.parse(e.P.DP2_PAGE_MS || '{}'); return b[k] || []; };
const countReads = e => e.calls.filter(c => /^getValues\|[A-Za-z_]+\|2,/.test(c)).length;   // the red-row count reads (row 2 on)

function battery(src, label) {
  test(label + 'B0 the v1.4.11 file + the 13 enumerated hunks; version lockstep', () => {
    if (src !== NEW) return;   // a mutant changes the file on purpose
    eq(sha256(HISTORY.v14110Source(src)), HISTORY.V14110_SHA256, 'history chain');
    eq(HISTORY.EDITS_V14120.length, 13, 'thirteen hunks');
    for (const [cur] of HISTORY.EDITS_V14120) {
      const code = cur.split('\n').filter(l => !/^\s*(\/?\*|\/\/)/.test(l)).join('\n').replace(/\/\*[\s\S]*?\*\//g, '').replace(/\/\/.*$/gm, '');
      ok(!/\b(let|const)\s|=>|`/.test(code), 'ES5: ' + cur.slice(0, 50));
    }
    ok(/ \* Version: 1\.4\.12 \(2026-12-05\)/.test(src) && /var DP2_VERSION = '1\.4\.12';/.test(src), 'version lockstep');
    ok(src.indexOf(' *   1.4.12: [RUN-GUARD]') > 0 && src.indexOf(' *   1.4.11: [STEP-LOG]') > src.indexOf(' *   1.4.12: [RUN-GUARD]'), 'the new WHY block is first');
  });

  test(label + 'G1 PURE: the drawing admission, its words, the flags schedule and the core self-test', () => {
    const { ctx } = env(src, {}, {});
    const f = (e) => ctx.dp2DrawAdmitCore_(e, true, [999999], 150000, 330000, 90000);
    ok(f(150000).admit && !f(150001).admit && f(0).admit, 'first page: by 150 s, whatever the history');
    eq(f(150001).need, null);
    const s = (e, h) => ctx.dp2DrawAdmitCore_(e, false, h, 150000, 330000, 90000);
    eq([s(200000, [100000, 40000]).admit, s(200000, [100000, 40000]).need], [true, 115000], 'second page: longest x 1.15');
    eq([s(215001, [100000]).admit, s(215000, [100000]).admit], [false, true], 'the 330 s edge');
    eq([s(226500, []).admit, s(226501, []).admit, s(226501, []).need], [true, false, 103500], 'default 90 s while none is recorded');
    eq(ctx.dp2DrawKeptNote_(f(160000), 160000, 150000), 'its drawing step would have started at 160 s (limit 150 s)');
    eq(ctx.dp2DrawKeptNote_(s(250000, [100000]), 250000, 150000), 'its drawing needs about 115 s and 80 s were left before 5.5 min');
    eq(ctx.dp2DrawKeptNote_(null, 1, 1), '');
    const t = Date.UTC(2026, 11, 5, 10, 0, 0), h6 = 21600000, due = (raw) => ctx.dp2FlagsDueCore_(t, raw, h6);
    eq([due(''), due(null), due(undefined), due('  '), due('x'), due('0'), due('-5'), due(String(t + 1))], [true, true, true, true, true, true, true, true], 'unread or later than now = due');
    eq([due(String(t - h6)), due(String(t - h6 + 1)), due(' ' + String(t - 60000) + ' ')], [true, false, false], 'every 6 h');
    ok(ctx.dp2GuardCoreOk_() === true, 'core');
    eq([ctx.dp2SlotDrawMaxMsCore_('90'), ctx.dp2SlotDrawMaxMsCore_('5'), ctx.dp2SlotDrawMaxMsCore_('')], [90000, 150000, 150000], 'DP2_RUN_DRAW_START_MAX_S reads like the slot limit');
  });

  test(label + 'G2 a normal guarded run: both pages drawn, drawing times recorded, one flags pass without the count', () => {
    const e = env(src, {}, { pd: { pre: 20000, draw: 25000 }, t10: { pre: 60000, draw: 80000 } });
    const r = e.ctx.buildDecisionPagesV2();
    eq(e.drawn, ['pd', 't10']);
    eq(words(e).map(w => w.replace(/ @\d+s$/, '').replace(/ in \d+s$/, ' in Ns')), ['run start: run budget', 'pd start', 'pd draw start', 'pd done in Ns',
      't10 start', 't10 draw start', 't10 done in Ns', 'stale-row flags: Market_Leaders rule set in Ns', 'stale-row flags: Global_Markets rule set in Ns',
      'stale-row flags: Commodities_FX rule set in Ns', 'stale-row flags: Mutual_Funds rule set in Ns', 'stale-row flags done']);
    eq(words(e)[2], 'pd draw start @20s');
    eq([msOf(e, 'pd'), msOf(e, 't10'), msOf(e, 'pd_draw'), msOf(e, 't10_draw')], [[45000], [140000], [25000], [80000]]);
    eq(e.P.DP2_FLAGS_AT, String(e.clock.now), 'a full pass is stamped');
    eq(countReads(e), 0, 'no red-row count in the run');
    for (const n of FLAG_PAGES) ok(e.sheets[n]._cf().length === 1 && /TFB-STALE-v1/.test(e.sheets[n]._cf()[0]._f), n + ' rule set');
    ok(r.ok && r.pd.rows === 5 && r.t10.rows === 5 && r.order === 'pd,t10', JSON.stringify(r));
    ok(/Portfolio_Decision_v2 \(5 rows\) · Top_10_Investments_v2 \(5 rows\)/.test(e.toasts[0]), e.toasts[0]);
    const again = e.ctx.dp2EnsureStaleFlags_();   // the menu item still counts
    eq(again.map(x => [x.page, x.rows, x.red, x.note]), FLAG_PAGES.map(n => [n, 3, 1, 'rule in place']));
    const rp = env(src, { TFB_RENDER_PRIORITY: 'on' }, { pd: { pre: 1000, draw: 1000 }, t10: { pre: 1000, draw: 1000 } });
    rp.ctx.buildDecisionPagesV2();
    eq(rp.drawn, ['pd', 't10'], 'the render-priority path (live) is guarded the same way');
    ok(words(rp)[0].indexOf('run start: render priority') === 0 && words(rp).indexOf('pd draw start @1s') > 0, words(rp).join(' | '));
  });

  test(label + 'G3 a first page late to its drawing step is kept, stamped, and the run ends', () => {
    const built0 = JSON.stringify({ pd: Date.UTC(2026, 11, 5, 12, 40, 0), t10: Date.UTC(2026, 11, 5, 11, 40, 0) });
    const e = env(src, { DP2_LAST_BUILT: built0 }, { t10: { pre: 160000, draw: 80000 }, pd: { pre: 20000, draw: 25000 } });
    const r = e.ctx.buildDecisionPagesV2();
    eq([e.built, e.drawn], [['t10'], []], 'nothing drawn, the second page not started');
    eq(words(e).map(w => w.replace(/ @\d+s$/, '')), ['run start: run budget', 't10 start', 't10 kept: its drawing step would have started at 160 s (limit 150 s)',
      'pd skipped: the first page was kept (a slow run)', 'stale-row flags skipped: the first page was kept (a slow run)']);
    const b = JSON.parse(e.P.DP2_LAST_BUILT);
    eq([b.t10, b.pd], [e.clock.now, Date.UTC(2026, 11, 5, 12, 40, 0)], 'the kept page is stamped as tried');
    eq(e.ctx.dp2RpOrderCore_(e.P.DP2_LAST_BUILT), ['pd', 't10'], 'the other page goes first next time');
    eq([msOf(e, 't10'), msOf(e, 't10_draw')], [[], []], 'no build time for a kept page');
    eq(e.calls.length, 0, 'no market page touched');
    ok(e.toasts[0].indexOf('Top_10_Investments_v2 kept as it was (its drawing step would have started at 160 s (limit 150 s); nothing on it was cleared)') > 0 &&
       e.toasts[0].indexOf('Portfolio_Decision_v2 NOT rebuilt (the first page was kept: a slow run)') > 0, e.toasts[0]);
    ok(r.ok && r.t10.late === true && r.pd.skipped === true, JSON.stringify(r));
    const wide = env(src, { DP2_LAST_BUILT: built0, DP2_RUN_DRAW_START_MAX_S: '200' }, { t10: { pre: 160000, draw: 80000 }, pd: { pre: 20000, draw: 25000 } });
    wide.ctx.buildDecisionPagesV2();
    eq(wide.drawn[0], 't10', 'DP2_RUN_DRAW_START_MAX_S moves the limit');
  });

  test(label + 'G4 the second page draws only when its drawing fits under 330 s', () => {
    const hist = (d) => JSON.stringify({ t10: [100000], t10_draw: [d] });
    const e = env(src, { DP2_PAGE_MS: hist(80000) }, { pd: { pre: 20000, draw: 25000 }, t10: { pre: 200000, draw: 80000 } });
    e.ctx.buildDecisionPagesV2();
    eq([e.built, e.drawn], [['pd', 't10'], ['pd']]);
    ok(words(e).indexOf('t10 kept: its drawing needs about 92 s and 85 s were left before 5.5 min @245s') >= 0, words(e).join(' | '));
    ok(words(e).indexOf('stale-row flags skipped: 245 s used (it starts by 240 s) @245s') >= 0, words(e).join(' | '));
    eq([msOf(e, 't10'), msOf(e, 't10_draw')], [[100000], [80000]], 'the kept page records nothing');
    ok(JSON.parse(e.P.DP2_LAST_BUILT).t10 === e.clock.now, 'stamped as tried');
    const fit = env(src, { DP2_PAGE_MS: hist(60000) }, { pd: { pre: 20000, draw: 25000 }, t10: { pre: 200000, draw: 60000 } });
    fit.ctx.buildDecisionPagesV2();
    eq(fit.drawn, ['pd', 't10'], 'a drawing that fits is drawn');
    eq(msOf(fit, 't10_draw'), [60000, 60000]);
  });

  test(label + 'G5 the flags pass: every 6 h, starts by 240 s, stops between market pages past 330 s', () => {
    const quick = { pd: { pre: 20000, draw: 25000 }, t10: { pre: 5000, draw: 5000 } };
    const now = Date.UTC(2026, 11, 5, 13, 40, 50);
    const recent = env(src, { DP2_FLAGS_AT: String(now - 3600000) }, quick);
    recent.ctx.buildDecisionPagesV2();
    ok(words(recent).some(w => /^stale-row flags skipped: a pass ran in the last 6 h @\d+s$/.test(w)), words(recent).join(' | '));
    eq([recent.calls.length, recent.P.DP2_FLAGS_AT], [0, String(now - 3600000)]);
    const slow = env(src, {}, { pd: { pre: 20000, draw: 25000 }, t10: { pre: 5000, draw: 5000 } }, { setMs: { Market_Leaders: 100000, Global_Markets: 100000, Commodities_FX: 150000 } });
    slow.ctx.buildDecisionPagesV2();
    eq(words(slow).filter(w => w.indexOf('stale-row flags') === 0).map(w => w.replace(/ in \d+s/, ' in Ns')),
      ['stale-row flags: Market_Leaders rule set in Ns @155s', 'stale-row flags: Global_Markets rule set in Ns @255s',
       'stale-row flags: Commodities_FX rule set in Ns @405s', 'stale-row flags: Mutual_Funds not checked (time) @405s', 'stale-row flags stopped @405s']);
    eq(slow.P.DP2_FLAGS_AT, undefined, 'a stopped pass is not stamped');
    const inPlace = env(src, {}, quick);
    const ff = inPlace.ctx.dp2StaleFlagFormula_('C', 'D');
    for (const n of FLAG_PAGES) inPlace.sheets[n]._seed(ruleBuilder().whenFormulaSatisfied(ff).setRanges([inPlace.sheets[n].getRange(2, 1, 999, 26)]).build());
    inPlace.ctx.buildDecisionPagesV2();
    eq(inPlace.calls.filter(c => c.indexOf('setConditionalFormatRules') === 0).length, 0, 'a rule in place is left alone');
    ok(words(inPlace).some(w => /^stale-row flags: Global_Markets rule in place in \d+s @\d+s$/.test(w)), words(inPlace).join(' | '));
    const late = env(src, {}, { pd: { pre: 20000, draw: 25000 }, t10: { pre: 100000, draw: 100000 } });
    late.ctx.buildDecisionPagesV2();
    ok(words(late).indexOf('stale-row flags skipped: 245 s used (it starts by 240 s) @245s') >= 0 && late.calls.length === 0, words(late).join(' | '));
  });

  test(label + 'G6 DP2_RUN_GUARD off is the v1.4.11 run', () => {
    const cases = [
      [{}, { pd: { pre: 20000, draw: 25000 }, t10: { pre: 60000, draw: 80000 } }],
      [{ DP2_LAST_BUILT: JSON.stringify({ pd: 2, t10: 1 }) }, { t10: { pre: 160000, draw: 80000 }, pd: { pre: 20000, draw: 25000 } }],
      [{ DP2_PAGE_MS: JSON.stringify({ t10: [100000] }) }, { pd: { pre: 20000, draw: 25000 }, t10: { pre: 200000, draw: 80000 } }],
      [{ TFB_RENDER_PRIORITY: 'on', DP2_FLAGS_AT: '1' }, { pd: { pre: 1000, draw: 1000 }, t10: { pre: 1000, draw: 1000 } }]
    ];
    for (const off of ['off', '0', 'false', 'no', ' OFF ']) {
      for (const [props, pages] of cases) {
        const a = env(src, Object.assign({ DP2_RUN_GUARD: off }, props), pages), b = env(OLD, Object.assign({ DP2_RUN_GUARD: off }, props), pages);
        const ra = a.ctx.buildDecisionPagesV2(), rb = b.ctx.buildDecisionPagesV2();
        eq([a.built, a.drawn, a.P, a.calls, words(a)], [b.built, b.drawn, b.P, b.calls, words(b)], 'off=' + off + ' ' + JSON.stringify(props));
        eq([JSON.stringify(ra), a.toasts.map(t => t.replace(/1\.4\.1[12]/g, 'v'))], [JSON.stringify(rb), b.toasts.map(t => t.replace(/1\.4\.1[12]/g, 'v'))]);
      }
    }
  });

  test(label + 'G7 the real builders ask before they clear; slot and menu builds keep their rules', () => {
    for (const [pg, sheet] of [['pd', 'SHEET_PD'], ['t10', 'SHEET_T10']]) {
      const at = src.indexOf("  if (dp2DrawLate_('" + pg + "')) return { rows: 0, late: true, ms: dp2RunElapsed_() };");
      ok(at > 0 && src.indexOf('  var sh = dp2Sheet_(DP2.' + sheet + ', true);\n  dp2ResetSheet_(sh);', at) === src.indexOf('\n', at) + 1, pg + ': asked right before the page is cleared');
    }
    ok(src.indexOf('if (dp2SlotTooLate_()) return { rows: 0') < 0, 'no builder asks the slot rule alone');
    const e = env(src, {}, { pd: { pre: 1000, draw: 1000 }, t10: { pre: 1000, draw: 1000 } });
    e.ctx.buildDecisionPagesV2();
    e.clock.now += 400000;
    ok(e.ctx.dp2DrawLate_('pd') === false, 'after the run, a menu build always draws (the run flag is reset)');
    const m = env(src, {}, {});
    m.ctx.dp2RunStart_(); m.clock.now += 300000;
    ok(m.ctx.dp2DrawLate_('t10') === false && words(m).length === 0, 'a menu build: no guard, no line');
    vm.runInContext('DP2_SLOT_RUN_ = true; DP2_SLOT_DRAW_MS_ = 150000;', m.ctx);
    ok(m.ctx.dp2DrawLate_('t10') === true, 'a late slot build keeps its page');
    vm.runInContext('DP2_SLOT_DRAW_MS_ = 400000;', m.ctx);
    ok(m.ctx.dp2DrawLate_('t10') === false, 'an early slot build draws');
    ok(src.indexOf("checks.push({ name: 'run guard (DP2_RUN_GUARD): '") > 0, 'dp2SelfTest line');
  });
}

battery(NEW, '');
const MUTANTS = [
  ['first-page limit ignored', 'if (first) return { admit: e <= startMaxMs,', 'if (first) return { admit: true,'],
  ['second page ignores its history', 'var a = dp2BudgetAdmitCore_(e, hist, true, hardMs, hardMs, defaultMs);', 'var a = dp2BudgetAdmitCore_(e, [], true, hardMs, hardMs, defaultMs);'],
  ['kept page not stamped', "      dp2RpStamp_(page, new Date().getTime());\n      continue;\n", "      continue;\n"],
  ['a kept first page does not end the run', 'if (i === 0) keptFirst = true;', ''],
  ['flags every run', 'else if (!dp2FlagsDueCore_(', 'else if (false && !dp2FlagsDueCore_('],
  ['flags start limit ignored', 'else if (e > DP2X.FLAGS_START_MAX_MS)', 'else if (false)'],
  ['count kept in the run', 'if (noCount) { out.push(', 'if (false) { out.push('],
  ['no deadline between market pages', 'if (deadline && dp2RunElapsed_() > deadline)', 'if (false)'],
  ['a stopped pass is stamped', 'if (done) { try { PropertiesService', 'if (true) { try { PropertiesService'],
  ['drawing time not recorded', "    if (guard && DP2_DRAW_T0_ && res[page] && res[page].error === undefined) dp2PageMsRecord_(page + '_draw', new Date().getTime() - DP2_DRAW_T0_);   // v1.4.12\n", ''],
  ['switch ignored', 'function dp2GuardOn_() { return !/', 'function dp2GuardOn_() { return true || !/'],
  ['guard never applied', '  if (!DP2_GUARD_RUN_) return false;\n', '  if (true) return false;\n'],
  ['every page treated as the first', 'DP2_GUARD_FIRST_ = i === 0;', 'DP2_GUARD_FIRST_ = true;'],
  ['run flag left on', '  DP2_GUARD_RUN_ = false;   // v1.4.12\n', ''],
  ['kept page records a build time', "      dp2StepLog_(page + ' kept: ' + DP2_GUARD_NOTE_);\n", "      dp2StepLog_(page + ' kept: ' + DP2_GUARD_NOTE_); dp2PageMsRecord_(page, 1);\n"],
  ['draw start not logged', "  dp2StepLog_(page + ' draw start');\n", '']
];
let killed = 0;
for (const [name, from, to] of MUTANTS) {
  if (NEW.split(from).length - 1 !== 1) { failed++; console.log('FAIL mutant anchor: ' + name); continue; }
  const before = failed, keep = passed;
  const log = console.log; console.log = () => {};
  try { battery(NEW.replace(from, () => to), 'M '); } finally { console.log = log; }
  const dead = failed > before;
  failed = before; passed = keep;
  if (dead) { killed++; passed++; console.log('PASS mutant killed: ' + name); } else { failed++; console.log('FAIL mutant survived: ' + name); }
}
console.log((failed ? 'FAIL ' : 'PASS ') + passed + '/' + (passed + failed));
process.exit(failed ? 1 : 0);
