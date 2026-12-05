#!/usr/bin/env node
'use strict';
/* tests/test_dp2_v14110_step_log.js - 27_Decision_Pages_v2.gs v1.4.11 [STEP-LOG / OFFER-STOP] (full review, 30 Nov
 * 2026: a run stopped at 6 minutes logged only the timeout; a cash-offer holding's stop cell said 'place' while its
 * final decision asks for no stop).
 *   B0  the delivered file = the v1.4.10 file + the 14 enumerated hunks (tests/js/dp2_edits_v14110.json); lockstep
 *   S1  PURE: dp2StepLine_, dp2FinalNoStop_, dp2StepCoreOk_
 *   S2  a run writes one console line per step (start, each page start / end, stale-row flags), none with the switch off
 *   S3  a skipped second page writes its skip line; a failed page writes 'failed'
 *   S4  the stop cell of a no-stop-asked holding reads 'none asked'; every other holding reads as before
 *   S5  the price-history download writes its total and a slow fetch
 *   mutants
 * Usage: node tests/test_dp2_v14110_step_log.js [source]. The last line is 'PASS k/k'.
 */
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const vm = require('vm');
const ROOT = path.join(__dirname, '..');
const HISTORY = require(path.join(ROOT, 'tests', 'js', 'dp2_history.js'));
const NEW = HISTORY.v14110Source(fs.readFileSync(process.argv[2] || path.join(ROOT, 'apps_script', '27_Decision_Pages_v2.gs'), 'utf8'));   // v1.4.12 delivered: the v1.4.11 file rebuilt
const sha256 = s => crypto.createHash('sha256').update(s).digest('hex');
let passed = 0, failed = 0;
function test(name, fn) {
  try { fn(); passed++; console.log('PASS ' + name); }
  catch (e) { failed++; console.log('FAIL ' + name + '\n  ' + String(e && e.stack || e).split('\n').slice(0, 6).join('\n  ')); }
}
function eq(a, b, m) { if (JSON.stringify(a) !== JSON.stringify(b)) throw new Error((m || 'eq') + ': ' + JSON.stringify(a) + ' !== ' + JSON.stringify(b)); }
function ok(c, m) { if (!c) throw new Error(m || 'not ok'); }

function env(source, props, pages, fetchMs) {
  const clock = { now: Date.UTC(2026, 10, 30, 0, 40, 50) };
  const P = Object.assign({}, props || {}), toasts = [], built = [], lines = [];
  class FakeDate extends Date { constructor(...a) { if (a.length === 0) super(clock.now); else super(...a); } static now() { return clock.now; } }
  const book = { toast: (m) => toasts.push(String(m)), getSheetByName: () => null, getSpreadsheetTimeZone: () => 'Asia/Riyadh' };
  const ctx = {
    Date: FakeDate, Math, JSON, Object, Array, String, Number, RegExp, isNaN, isFinite, parseFloat, parseInt, Error,
    console: { log: (m) => lines.push(String(m)) },
    SpreadsheetApp: { getActive: () => book, getActiveSpreadsheet: () => book, getUi() { throw new Error('no ui'); } },
    PropertiesService: { getScriptProperties: () => ({ getProperty: k => Object.prototype.hasOwnProperty.call(P, k) ? P[k] : null, setProperty: (k, v) => { P[k] = String(v); } }) },
    Utilities: { formatDate: () => '2026-11-30 03:40', sleep() {} },
    Logger: { log() {} }, LockService: { getScriptLock: () => ({ tryLock: () => true, releaseLock() {} }) },
    ScriptApp: { getProjectTriggers: () => [] }, MailApp: {}, UrlFetchApp: {}, Session: {}, Charts: {}, HtmlService: {}
  };
  vm.createContext(ctx);
  vm.runInContext(source, ctx, { filename: '27_Decision_Pages_v2.gs' });
  const mk = name => () => { const spec = pages[name]; built.push(name); clock.now += spec.ms; if (spec.throws) throw new Error('synthetic ' + name + ' failure'); return { rows: 5 }; };
  ctx.buildPortfolioDecisionV2 = mk('pd');
  ctx.buildTop10V2 = mk('t10');
  ctx.dp2EnsureStaleFlags_ = () => {};
  if (fetchMs) {   // the download: each provider call advances the clock; the third name answers from nobody (cached)
    let n = 0;
    ctx.dp2FetchBackend_ = () => { clock.now += fetchMs[n] || 0; n++; return n === 3 ? null : { bars: [{ date: '2026-11-27', o: 1, h: 1, l: 1, c: 1 }], last: 1, source: 'x' }; };
    ctx.dp2FetchYahoo_ = () => null; ctx.dp2FetchStooq_ = () => null;
    ctx.dp2BarsCacheRead_ = () => ({}); ctx.dp2BarsCacheWrite_ = () => true;
  }
  return { ctx, P, toasts, built, clock, lines };
}
const STEP = /^\[DP2 1\.4\.11\] .+ @\d+s$/;

function battery(src, label) {
  test(label + 'B0 the v1.4.10 file + the 14 enumerated hunks; version lockstep', () => {
    if (src !== NEW) return;   // a mutant changes the file on purpose
    eq(sha256(HISTORY.v14100Source(src)), HISTORY.V14100_SHA256, 'history chain');
    eq(HISTORY.EDITS_V14110.length, 14, 'fourteen hunks');
    for (const [cur] of HISTORY.EDITS_V14110) {
      const code = cur.split('\n').filter(l => !/^\s*(\/?\*|\/\/)/.test(l)).join('\n').replace(/\/\*[\s\S]*?\*\//g, '');
      ok(!/\b(let|const)\s|=>|`/.test(code), 'ES5: ' + cur.slice(0, 50));
    }
    ok(/ \* Version: 1\.4\.11 \(2026-11-30\)/.test(src) && /var DP2_VERSION = '1\.4\.11';/.test(src), 'version lockstep');
    ok(src.indexOf(' *   1.4.11: [STEP-LOG]') > 0 && src.indexOf(' *   1.4.10: [RUN-BUDGET]') > src.indexOf(' *   1.4.11: [STEP-LOG]'), 'the new WHY block is first');
  });

  test(label + 'S1 PURE: the step line, the no-stop final row and the core self-test', () => {
    const { ctx } = env(src, {}, {});
    eq(ctx.dp2StepLine_('pd start', 12400), '[DP2 1.4.11] pd start @12s');
    eq(ctx.dp2StepLine_('x', null), '[DP2 1.4.11] x @0s');
    ok(ctx.dp2FinalNoStop_({ todo: "Hold; cash offer 16.25 until 2026-12-10: the sale is the owner's manual decision - no stop order is asked for." }));
    ok(!ctx.dp2FinalNoStop_({ todo: 'Hold; stop 35.74.' }) && !ctx.dp2FinalNoStop_(null) && !ctx.dp2FinalNoStop_({}));
    ok(ctx.dp2StepCoreOk_() === true, 'core');
  });

  test(label + 'S2 a run writes one line per step; none with the switch off', () => {
    const e = env(src, {}, { pd: { ms: 45000 }, t10: { ms: 92000 } });
    e.ctx.buildDecisionPagesV2();
    const lines = e.lines.filter(l => l.indexOf('[DP2 ') === 0);
    ok(lines.every(l => STEP.test(l)), 'format: ' + lines.join(' | '));
    eq(lines.map(l => l.replace(/ @\d+s$/, '')), ['[DP2 1.4.11] run start: run budget', '[DP2 1.4.11] pd start', '[DP2 1.4.11] pd done in 45s',
      '[DP2 1.4.11] t10 start', '[DP2 1.4.11] t10 done in 92s', '[DP2 1.4.11] stale-row flags done']);
    eq(lines[4], '[DP2 1.4.11] t10 done in 92s @137s', 'the seconds used so far');
    for (const off of ['off', '0', 'false', 'no']) {
      const q = env(src, { DP2_STEP_LOG: off }, { pd: { ms: 45000 }, t10: { ms: 92000 } });
      q.ctx.buildDecisionPagesV2();
      eq(q.lines.filter(l => l.indexOf('[DP2 ') === 0).length, 0, 'off: ' + off);
      eq(q.built, ['pd', 't10'], 'the pages are built the same');
    }
    const rp = env(src, { TFB_RENDER_PRIORITY: 'on' }, { pd: { ms: 1000 }, t10: { ms: 1000 } });
    rp.ctx.buildDecisionPagesV2();
    ok(rp.lines[0].indexOf('[DP2 1.4.11] run start: render priority') === 0, rp.lines[0]);
  });

  test(label + 'S3 a skipped second page and a failed page say so', () => {
    const e = env(src, { DP2_PAGE_MS: JSON.stringify({ t10: [200000] }) }, { pd: { ms: 150000 }, t10: { ms: 1000 } });
    e.ctx.buildDecisionPagesV2();
    eq(e.built, ['pd'], 'second page skipped');
    ok(e.lines.some(l => /^\[DP2 1\.4\.11\] t10 skipped: it needs about 230 s and 180 s were left before 5\.5 min @150s$/.test(l)), e.lines.join(' | '));
    const f = env(src, {}, { pd: { ms: 2000, throws: true }, t10: { ms: 1000 } });
    let threw = false;
    try { f.ctx.buildDecisionPagesV2(); } catch (x) { threw = true; }
    ok(threw && f.lines.some(l => l.indexOf('[DP2 1.4.11] pd failed in 2s') === 0), f.lines.join(' | '));
  });

  test(label + 'S4 the stop cell of a no-stop-asked holding', () => {
    const { ctx } = env(src, {}, {});
    const no = ctx.dp2StopOfRecordText_(15.22, 15.54, null, true, null, 15.37, { noStopAsked: true });
    eq(no.split('\n'), ['15.22 (−2.1%) stop of record', 'no broker stop — none asked (cash offer, manual sale)', 'v2 rule 15.37 (analysis)']);
    ok(ctx.dp2StopOfRecordText_(15.22, 15.54, null, true, null, null, {}).split('\n')[1] === 'no broker stop — place 15.22', 'other holdings unchanged');
    ok(ctx.dp2StopOfRecordText_(15.22, 15.54, null, true, null, null, { noStopAsked: true, verifyOnly: true }).split('\n')[1].indexOf('none asked') > 0);
    ok(ctx.dp2StopOfRecordText_(15.22, 15.54, 15.22, true, null, null, { noStopAsked: true }).split('\n')[1] === 'broker 15.22 — in place', 'a working stop is still named');
    ok(ctx.dp2StopOfRecordText_(15.22, 15.54, null, false, null, null, { noStopAsked: true }).split('\n')[1] === 'broker orders not read');
  });

  test(label + 'S5 the price-history download writes its total and a slow fetch', () => {
    const e = env(src, {}, {}, [3000, 25000, 1000]);
    e.ctx.dp2RunStart_();
    const out = e.ctx.dp2LoadBars_(['AAA.US', 'BBB.US', 'CCC.US'], null);
    ok(Object.keys(out).length === 3);
    const lines = e.lines.filter(l => l.indexOf('[DP2 ') === 0);
    eq(lines.map(l => l.replace(/ @\d+s$/, '')), ['[DP2 1.4.11] bars: name 2 of 3 took 25s', '[DP2 1.4.11] bars: 3 names, 2 fetched, 1 cached, 29s']);
    ok(!lines.some(l => /AAA|BBB|CCC/.test(l)), 'no symbol in a step line');
  });
}

battery(NEW, '');
const MUTANTS = [
  ['no page start line', "    dp2StepLog_(page + ' start');   // v1.4.11 [STEP-LOG]\n", ''],
  ['switch ignored', "function dp2StepLogOn_() { return !/", "function dp2StepLogOn_() { return true || !/"],
  ['offer branch dropped', "  else if (cov.noStopAsked === true) line2 = 'no broker stop \\u2014 none asked (cash offer, manual sale)';   // v1.4.11 [OFFER-STOP]\n", ''],
  ['slow fetch never logged', "    if (new Date().getTime() - fT0 >= 20000) dp2StepLog_(", "    if (false) dp2StepLog_("],
  ['cached counted as fetched', "    if (res.stale) nCached++; else nFetched++;", "    nFetched++;"]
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
