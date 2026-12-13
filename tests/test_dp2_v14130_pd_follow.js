#!/usr/bin/env node
'use strict';
/* tests/test_dp2_v14130_pd_follow.js - 27_Decision_Pages_v2.gs v1.4.13 [PD-FOLLOW] (full review of Sun 6 Dec 2026: in a
 * slot hour Portfolio_Decision_v2 can be built before that hour's Portfolio_Decision run has finished, and then shows
 * the run before until the next slot).
 *   B0  the delivered file = the v1.4.12 file + the 8 enumerated hunks (tests/js/dp2_edits_v14130.json); lockstep
 *   F1  PURE: dp2RiyadhMsCore_, dp2RiyadhHmCore_, dp2PdRunMsCore_, dp2PdFollowCore_, dp2PdFollowCoreOk_
 *   F2  in the slot hour: a Portfolio_Decision run that finishes after the v2 build brings one more build, once
 *   F3  in the hour after the slot: the follow-up is still made; with nothing to do the tick writes no line and reads
 *       nothing, as in 1.4.12
 *   F4  a running render or a fresh slot claim makes the follow-up wait; it is made at a later tick
 *   F5  no follow-up for a run that is running, failed, earlier than the build or absent, nor without a build time
 *   F6  DP2_PD_FOLLOW off = the 1.4.12 ticks (returns, properties, lines, sheet reads); on, with no later run, the
 *       same returns, lines and reads (the slot state keeps 'pdAt')
 *   F7  the follow-up spends no try; a late follow-up keeps the page; a failed one is raised as a slot build is
 *   F8  dp2SlotStatus and dp2SelfTest
 *   mutants
 * Usage: node tests/test_dp2_v14130_pd_follow.js [source]. The last line is 'PASS k/k'.
 */
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const vm = require('vm');
const ROOT = path.join(__dirname, '..');
const HISTORY = require(path.join(ROOT, 'tests', 'js', 'dp2_history.js'));
const NEW = HISTORY.v14130Source(fs.readFileSync(process.argv[2] || path.join(ROOT, 'apps_script', '27_Decision_Pages_v2.gs'), 'utf8'));   // v1.4.14 delivered: the v1.4.13 file rebuilt
const OLD = HISTORY.v14120Source(NEW);   // the v1.4.12 file rebuilt from the delivered one (SHA-256 pinned)
const sha256 = s => crypto.createHash('sha256').update(s).digest('hex');
let passed = 0, failed = 0;
function test(name, fn) {
  try { fn(); passed++; console.log('PASS ' + name); }
  catch (e) { failed++; console.log('FAIL ' + name + '\n  ' + String(e && e.stack || e).split('\n').slice(0, 6).join('\n  ')); }
}
function eq(a, b, m) { if (JSON.stringify(a) !== JSON.stringify(b)) throw new Error((m || 'eq') + ': ' + JSON.stringify(a) + ' !== ' + JSON.stringify(b)); }
function ok(c, m) { if (!c) throw new Error(m || 'not ok'); }

const at = (h, m) => Date.UTC(2026, 11, 6, h - 3, m, 0);           // Riyadh h:m on Sun 6 Dec 2026
const pdLine = (hm, status) => 'Last run 2026-12-06 ' + hm + ' | status: ' + (status || 'ok') + ' | source readiness VERIFIED';
const t10Line = (hm) => 'Last run 2026-12-06 ' + hm + ' | status: ok | output: EXECUTABLE';
function formatDate(d, tz, pattern) {
  const ms = (d && typeof d.getTime === 'function') ? d.getTime() : Date.parse(String(d));
  const off = /Riyadh/.test(String(tz)) ? 3 : (/New_York/.test(String(tz)) ? -5 : 0);
  const t = new Date(ms + off * 3600000), p = n => (n < 10 ? '0' : '') + n;
  if (pattern === 'Z') return (off < 0 ? '-' : '+') + p(Math.abs(off)) + '00';
  return String(pattern).replace('yyyy', t.getUTCFullYear()).replace('MM', p(t.getUTCMonth() + 1)).replace('dd', p(t.getUTCDate()))
    .replace('HH', p(t.getUTCHours())).replace('mm', p(t.getUTCMinutes())).replace('ss', p(t.getUTCSeconds()));
}
/* a world: Script Properties, the two source pages' status lines and the two v2 builders (stubs) - shared by its ticks */
function world(source, props, opts) {
  opts = opts || {};
  return { source, P: Object.assign({}, props || {}), t10: opts.t10 === undefined ? t10Line('09:02:00') : opts.t10,
           pd: opts.pd === undefined ? pdLine('09:01:00') : opts.pd, pages: opts.pages || {}, built: [], reads: [], lines: [] };
}
function tick(w, nowMs, during) {
  const clock = { now: nowMs };
  class FakeDate extends Date { constructor(...a) { if (a.length === 0) super(clock.now); else super(...a); } static now() { return clock.now; } }
  const sheet = (name, line) => ({
    getMaxColumns: () => 26,
    getRange(r, c, nr, nc) {
      nr = nr || 1; nc = nc || 1;
      w.reads.push(name + '!' + r + ',' + c + ',' + nr + ',' + nc);
      const cell = (rr, cc) => (rr === 2 && cc === 2 ? line() : (rr === 2 && cc === 1 ? 'Status' : ''));
      return { getValues: () => Array.from({ length: nr }, (_, i) => Array.from({ length: nc }, (_, j) => cell(r + i, c + j))), getValue: () => cell(r, c) };
    }
  });
  const sheets = { Top_10_Investments: sheet('Top_10_Investments', () => w.t10), Portfolio_Decision: sheet('Portfolio_Decision', () => w.pd) };
  const book = { getSheetByName: n => sheets[n] || null, toast() {}, getSpreadsheetTimeZone: () => 'Asia/Riyadh' };
  const P = w.P;
  const ctx = {
    Date: FakeDate, Math, JSON, Object, Array, String, Number, RegExp, isNaN, isFinite, parseFloat, parseInt, Error,
    console: { log() {} },
    SpreadsheetApp: { getActive: () => book, getActiveSpreadsheet: () => book, getUi() { throw new Error('no ui'); } },
    PropertiesService: { getScriptProperties: () => ({ getProperty: k => Object.prototype.hasOwnProperty.call(P, k) ? P[k] : null, setProperty: (k, v) => { P[k] = String(v); }, getProperties: () => Object.assign({}, P) }) },
    Utilities: { formatDate, sleep() {} },
    Logger: { log: m => w.lines.push(String(m)) }, LockService: { getScriptLock: () => ({ tryLock: () => true, releaseLock() {} }) },
    ScriptApp: { getProjectTriggers: () => [] }, MailApp: {}, UrlFetchApp: {}, Charts: {}, HtmlService: {},
    Session: w.zone ? { getScriptTimeZone: () => w.zone } : {}
  };
  vm.createContext(ctx);
  vm.runInContext(w.source, ctx, { filename: '27_Decision_Pages_v2.gs' });
  const mk = name => () => {
    const spec = w.pages[name] || {};
    w.built.push(name);
    if (during) during(w, name);
    clock.now += spec.ms || 60000;
    if (spec.throws) throw new Error('synthetic ' + name + ' failure');
    if (spec.late) return { rows: 0, late: true, ms: 200000 };
    return { rows: 5 };
  };
  ctx.buildPortfolioDecisionV2 = mk('pd');
  ctx.buildTop10V2 = mk('t10');
  ctx.dp2EnsureStaleFlags_ = () => {};
  let ret = null, err = null;
  try { ret = JSON.parse(JSON.stringify(ctx.dp2SlotTick())); } catch (e) { err = String(e && e.message || e); }
  return { ret, err, ctx };
}
const H9 = { DP2_REFRESH_HOURS: '9,11' };
const ST = o => JSON.stringify(Object.assign({ slot: '2026-12-06 09', pd: 1, t10: 1, tries: { pd: 1, t10: 1 }, pdAt: at(9, 5) }, o));
const state = w => JSON.parse(w.P.DP2_SLOT_DONE || 'null');
const slotLines = w => w.lines.filter(l => /^v2 refresh slot/.test(l));
const pure = (src) => { const w = world(src, {}); const t = tick(w, at(9, 0)); return t.ctx; };

function battery(src, label) {
  test(label + 'B0 the v1.4.12 file + the 8 enumerated hunks; version lockstep', () => {
    if (src !== NEW) return;   // a mutant changes the file on purpose
    eq(sha256(OLD), HISTORY.V14120_SHA256, 'history chain');
    eq(HISTORY.EDITS_V14130.length, 8, 'eight hunks');
    for (const [cur] of HISTORY.EDITS_V14130) {
      const code = cur.split('\n').filter(l => !/^\s*(\/?\*|\/\/)/.test(l)).join('\n').replace(/\/\*[\s\S]*?\*\//g, '').replace(/\/\/.*$/gm, '');
      ok(!/\b(let|const)\s|=>|`/.test(code), 'ES5: ' + cur.slice(0, 50));
      ok(!/[^\x00-\x7f]/.test(cur), 'ASCII: ' + cur.slice(0, 50));
    }
    ok(/ \* Version: 1\.4\.13 \(2026-12-06\)/.test(src) && /var DP2_VERSION = '1\.4\.13';/.test(src), 'version lockstep');
    ok(src.indexOf(' *   1.4.13: [PD-FOLLOW]') > 0 && src.indexOf(' *   1.4.12: [RUN-GUARD]') > src.indexOf(' *   1.4.13: [PD-FOLLOW]'), 'the new WHY block is first');
    const names = s => { const o = {}; let m; const re = /^function\s+([A-Za-z_$][\w$]*)\s*\(/mg; while ((m = re.exec(s)) !== null) o[m[1]] = 1; return o; };
    const a = names(OLD), b = names(src);
    eq(Object.keys(a).filter(k => !b[k]), [], 'functions removed');
    eq(Object.keys(b).filter(k => !a[k]).sort(), ['dp2OffsetMinCore_', 'dp2PdFollowCoreOk_', 'dp2PdFollowCore_', 'dp2PdFollowOn_', 'dp2PdRunMsCore_',
      'dp2RiyadhHmCore_', 'dp2RiyadhMsCore_', 'dp2ScriptOffsetMin_', 'dp2ZoneMsCore_'], 'functions added');
  });

  test(label + 'F1 PURE: Riyadh time, the finished run, the follow rule and its self-test', () => {
    const c = pure(src);
    eq([c.dp2RiyadhMsCore_('2026-12-06 09'), c.dp2RiyadhMsCore_('2026-12-06 09:20:07'), c.dp2RiyadhMsCore_('2026-12-07 00:05')],
       [at(9, 0), at(9, 20) + 7000, Date.UTC(2026, 11, 6, 21, 5, 0)], 'Riyadh = UTC+3, across midnight');
    ok([null, undefined, '', 'x', '06/12/2026 09:00'].every(s => isNaN(c.dp2RiyadhMsCore_(s))), 'unreadable = NaN');
    eq([c.dp2RiyadhHmCore_(at(9, 3)), c.dp2RiyadhHmCore_(Date.UTC(2026, 11, 6, 21, 5)), c.dp2RiyadhHmCore_(NaN), c.dp2RiyadhHmCore_('1')], ['09:03', '00:05', '?', '?']);
    eq(c.dp2PdRunMsCore_(pdLine('09:20:00')), at(9, 20));
    eq(c.dp2PdRunMsCore_('Last run 2026-12-06 09:20:00 | status: OK'), at(9, 20), 'any case');
    ok([pdLine('09:20:00', 'running…'), pdLine('09:20:00', 'NETWORK ERROR'), pdLine('09:20:00', 'HTTP 500'), 'Last run 2026-12-06 09:20 | status: ok', '', null]
       .every(s => isNaN(c.dp2PdRunMsCore_(s))), 'only a finished run with seconds');
    const F = (st, line, busy, claim, built) => c.dp2PdFollowCore_(true, '2026-12-06 09', st, built || '', line, !!busy, claim === undefined ? null : claim);
    const f = F(ST({}), pdLine('09:20:00'));
    eq(f, { act: 'follow', why: 'rebuilt after the Portfolio_Decision run of 09:20 (the 09:05 build read the run before)' });
    eq(F(ST({}), pdLine('09:05:01')).act, 'follow', 'one second later');
    eq([F(ST({}), pdLine('09:05:00')).act, F(ST({}), pdLine('08:58:00')).act], ['none', 'none'], 'a run at or before the build start');
    eq(F(ST({ follow: 1 }), pdLine('09:20:00')).why, 'already built again in this slot');
    eq(F(ST({ pd: 0 }), pdLine('09:20:00')).why, 'not built in this slot');
    eq(F(JSON.stringify({ slot: '2026-12-06 07', pd: 1, t10: 1, pdAt: at(7, 5) }), pdLine('09:20:00')).why, 'not built in this slot', 'another slot');
    eq(F(ST({ pdAt: at(8, 59) }), pdLine('09:20:00')).why, 'no build time in this slot');
    eq(F(ST({ pdAt: undefined }), pdLine('09:20:00')).why, 'no build time in this slot');
    eq(F(ST({ pdAt: undefined }), pdLine('09:20:00'), false, null, JSON.stringify({ pd: at(9, 6), t10: 1 })).act, 'follow', 'the 1.4.12 stamp stands in');
    eq(F(ST({ pdAt: undefined }), pdLine('09:20:00'), false, null, JSON.stringify({ pd: at(9, 21) })).act, 'none');
    eq(F(ST({ pdAt: undefined }), pdLine('09:20:00'), false, null, '{bad').why, 'no build time in this slot');
    eq(F(ST({}), pdLine('09:20:00', 'running…')).why, 'no finished Portfolio_Decision run');
    eq(F(ST({}), pdLine('09:20:00'), true), { act: 'wait', why: 'a Top_10 / Portfolio_Decision render is running' });
    eq([F(ST({}), pdLine('09:20:00'), false, 6.9).act, F(ST({}), pdLine('09:20:00'), false, 7).act, F(ST({}), pdLine('09:20:00'), false, -1).act], ['wait', 'follow', 'follow'], 'the 7-minute claim');
    eq(F(ST({}), pdLine('08:58:00'), true).act, 'none', 'nothing to wait for');
    eq(c.dp2PdFollowCore_(false, '2026-12-06 09', ST({}), '', pdLine('09:20:00'), false, null).why, 'off');
    eq(c.dp2PdFollowCore_(true, 'x', ST({}), '', pdLine('09:20:00'), false, null).act, 'none', 'never throws');
    ok(c.dp2PdFollowCoreOk_() === true, 'self-test core');
    eq([c.dp2PdFollowOn_()], [true], 'default on');
  });

  test(label + 'F2 the slot hour: one more build after a later Portfolio_Decision run, once', () => {
    const w = world(src, H9);
    const a = tick(w, at(9, 5));
    eq([a.ret.act, a.ret.page, w.built], ['built', 'pd', ['pd']], 'the slot builds Portfolio_Decision_v2 first');
    eq(state(w).pdAt, at(9, 5), 'its build start is kept');
    const b = tick(w, at(9, 15));
    eq([b.ret.act, b.ret.page], ['built', 't10']);
    const c0 = tick(w, at(9, 25));
    eq(c0.ret.act, 'idle', 'no later run yet');
    w.pd = pdLine('09:31:12');
    const c = tick(w, at(9, 35));
    eq([c.ret.act, c.ret.page, c.ret.follow, c.ret.why], ['built', 'pd', true, 'rebuilt after the Portfolio_Decision run of 09:31 (the 09:05 build read the run before)']);
    eq(w.built, ['pd', 't10', 'pd']);
    eq([state(w).follow, state(w).tries, state(w).pdAt], [1, { pd: 1, t10: 1 }, at(9, 35)], 'recorded; no try spent');
    eq(JSON.parse(w.P.DP2_LAST_BUILT).pd, at(9, 36), 'stamped as a build');
    eq(w.P.DP2_SLOT_CLAIM, '', 'claim released');
    ok(slotLines(w).indexOf('v2 refresh slot 2026-12-06 09: Portfolio_Decision_v2 built - rebuilt after the Portfolio_Decision run of 09:31 (the 09:05 build read the run before)') >= 0, 'its line');
    w.pd = pdLine('09:48:00');
    const d = tick(w, at(9, 55));
    eq([d.ret.act, w.built.length], ['idle', 3], 'at most one follow-up per slot');
    ok(!slotLines(w).some(l => /[A-Z]{2,5}\.US|SAR|\d+\.\d{2}/.test(l)), 'no symbol, no amount');
  });

  test(label + 'F3 the hour after the slot: the follow-up is still made; nothing to do = no line, no read', () => {
    const w = world(src, H9, { pd: pdLine('10:12:30') });
    w.P.DP2_SLOT_DONE = ST({});
    const a = tick(w, at(10, 15));
    eq([a.ret.act, a.ret.page, a.ret.slot, a.ret.follow], ['built', 'pd', '2026-12-06 09', true]);
    eq(state(w).slot, '2026-12-06 09', 'the 09 slot state');
    const before = w.lines.length, reads = w.reads.length;
    const b = tick(w, at(10, 25));
    eq([b.ret, w.lines.length - before, w.reads.length - reads], [{ act: 'idle', page: '', why: 'not a refresh hour' }, 0, 0], 'followed: no line, no read');
    const w2 = world(src, H9, { pd: pdLine('09:01:00') });
    w2.P.DP2_SLOT_DONE = ST({});
    const c = tick(w2, at(10, 15));
    eq([c.ret, w2.lines.length, w2.reads], [{ act: 'idle', page: '', why: 'not a refresh hour' }, 0, ['Portfolio_Decision!2,2,1,1']], 'nothing later: one cell read, no line');
    const w3 = world(src, H9, { pd: pdLine('11:50:00') });
    w3.P.DP2_SLOT_DONE = ST({ slot: '2026-12-06 11', pdAt: at(11, 5), follow: 1 });
    const d = tick(w3, at(12, 15));
    eq([d.ret.act, w3.reads.length, w3.built, w3.lines.length], ['idle', 0, [], 0], 'the 11 slot already followed: no read, no line');
    const w4 = world(src, { DP2_REFRESH_HOURS: '9' }, { pd: pdLine('10:12:30') });
    w4.P.DP2_SLOT_DONE = ST({});
    eq(tick(w4, at(11, 15)).ret.act, 'idle', 'the hour before (10) is no slot hour');
    const w5 = world(src, { DP2_REFRESH_HOURS: '9' }, { pd: pdLine('10:12:30') });
    w5.P.DP2_SLOT_DONE = ST({ t10: 0, tries: { pd: 1, t10: 0 } });
    const e = tick(w5, at(10, 15));
    eq([e.ret.page, e.ret.why, e.ret.follow], ['t10', 'carried over from the 09:00 slot', undefined], 'a carried slot builds its open page first');
    const f = tick(w5, at(10, 25));
    eq([f.ret.page, f.ret.follow], ['pd', true], 'then the follow-up');
  });

  test(label + 'F4 a running render or a fresh claim makes the follow-up wait', () => {
    const w = world(src, H9, { pd: pdLine('10:12:30') });
    w.P.DP2_SLOT_DONE = ST({});
    w.P.DT10_RUN_MARKER = JSON.stringify({ started: new Date(at(10, 13)).toISOString() });
    const a = tick(w, at(10, 15));
    eq([a.ret, w.built, state(w).follow], [{ act: 'wait', page: 'pd', why: 'follow-up: a Top_10 / Portfolio_Decision render is running', slot: '2026-12-06 09' }, [], undefined]);
    ok(slotLines(w).indexOf('v2 refresh slot 2026-12-06 09: wait - follow-up: a Top_10 / Portfolio_Decision render is running') >= 0, 'its line');
    const b = tick(w, at(10, 25));
    eq([b.ret.act, b.ret.follow], ['built', true], 'made at the next tick');
    const w2 = world(src, H9, { pd: pdLine('09:31:00') });
    w2.P.DP2_SLOT_DONE = ST({});
    w2.P.DP2_SLOT_CLAIM = String(at(9, 33));
    const c = tick(w2, at(9, 35));
    eq([c.ret.act, w2.built], ['idle', []], 'in the slot hour the plan line stands');
    const d = tick(w2, at(9, 45));
    eq([d.ret.act, d.ret.follow], ['built', true]);
  });

  test(label + 'F5 no follow-up for a running, failed, earlier or absent run', () => {
    for (const line of [pdLine('09:31:00', 'running…'), pdLine('09:31:00', 'HTTP 503'), pdLine('09:04:59'), '', null]) {
      const w = world(src, H9, { pd: line });
      w.P.DP2_SLOT_DONE = ST({});
      const a = tick(w, at(9, 35));
      eq([a.ret.act, w.built], ['idle', []], String(line));
    }
    const w = world(src, H9, { pd: pdLine('09:31:00') });
    w.P.DP2_SLOT_DONE = ST({ pd: 0, t10: 1, tries: { pd: 2, t10: 1 } });
    eq([tick(w, at(9, 35)).ret.act, w.reads.filter(r => /^Portfolio_Decision/.test(r))], ['idle', []], 'a page not built in the slot: no read');
  });

  test(label + 'F6 off = the 1.4.12 ticks; on with no later run = the same returns, lines and reads', () => {
    const seq = (source, props, laterRun) => {
      const w = world(source, Object.assign({}, H9, props));
      const out = [];
      for (const [h, m] of [[8, 55], [9, 5], [9, 15], [9, 25], [9, 35], [10, 5], [10, 15], [11, 5]]) {
        if (laterRun && h === 9 && m === 25) w.pd = pdLine('09:22:00');
        if (h === 11) w.t10 = t10Line('11:02:00');
        out.push(tick(w, at(h, m)).ret);
      }
      return { out, P: w.P, lines: w.lines, reads: w.reads, built: w.built };
    };
    for (const later of [false, true]) {
      const o = seq(OLD, {}, later), n = seq(src, { DP2_PD_FOLLOW: 'off' }, later);
      eq(n.out, o.out, 'returns ' + later); eq(n.lines, o.lines, 'lines ' + later); eq(n.reads, o.reads, 'reads ' + later); eq(n.built, o.built, 'builds ' + later);
      const strip = P => { const q = Object.assign({}, P); delete q.DP2_PD_FOLLOW; return q; };
      eq(strip(n.P), o.P, 'properties ' + later);
    }
    for (const v of ['0', 'OFF', ' no ', 'false']) {
      const w = world(src, Object.assign({ DP2_PD_FOLLOW: v }, H9), { pd: pdLine('09:31:00') });
      w.P.DP2_SLOT_DONE = ST({});
      eq([tick(w, at(9, 35)).ret.act, w.built], ['idle', []], 'off: ' + v);
    }
    const o = seq(OLD, {}, false), n = seq(src, {}, false);
    eq(n.out, o.out, 'on: returns'); eq(n.lines, o.lines, 'on: lines'); eq(n.built, o.built, 'on: builds');
    eq(n.reads.filter(r => !/^Portfolio_Decision!2,2,1,1$/.test(r)), o.reads, 'on: reads, besides the status cell');
    const s = JSON.parse(n.P.DP2_SLOT_DONE); delete s.pdAt;
    eq(s, JSON.parse(o.P.DP2_SLOT_DONE), 'on: the slot state besides pdAt');
    const on = seq(src, {}, true), old = seq(OLD, {}, true);
    eq([on.built, old.built], [['pd', 't10', 'pd', 't10'], ['pd', 't10', 'pd']], 'one more pd at 09:25; the 11:00 slot then starts with the page built longest ago');
    eq(on.out[3], { act: 'built', page: 'pd', why: 'rebuilt after the Portfolio_Decision run of 09:22 (the 09:05 build read the run before)', slot: '2026-12-06 09', follow: true, rows: 5 });
  });

  test(label + 'F7 a follow-up spends no try; late keeps the page; a failure is raised', () => {
    const w = world(src, H9, { pd: pdLine('09:31:00'), pages: { pd: { late: true } } });
    w.P.DP2_SLOT_DONE = ST({});
    w.P.DP2_LAST_BUILT = JSON.stringify({ pd: at(9, 6), t10: at(9, 16) });
    const a = tick(w, at(9, 35));
    eq([a.ret.act, a.ret.follow, state(w).follow, state(w).tries, state(w).pdAt], ['kept', true, 1, { pd: 1, t10: 1 }, at(9, 5)]);
    eq(JSON.parse(w.P.DP2_LAST_BUILT).pd, at(9, 6), 'a kept page is not stamped');
    eq(tick(w, at(9, 45)).ret.act, 'idle', 'not tried again');
    const w2 = world(src, H9, { pd: pdLine('09:31:00'), pages: { pd: { throws: true } } });
    w2.P.DP2_SLOT_DONE = ST({});
    const b = tick(w2, at(9, 35));
    eq([b.err, state(w2).follow, w2.P.DP2_SLOT_CLAIM], ['synthetic pd failure', 1, ''], 'raised; recorded; claim released');
    ok(slotLines(w2).some(l => /Portfolio_Decision_v2 failed - synthetic pd failure/.test(l)), 'failed line');
  });

  test(label + 'F9 Portfolio_Decision\'s time is read in the script\'s own zone (Codex P2 on #1196)', () => {
    const c = pure(src);
    eq([c.dp2OffsetMinCore_('+0300'), c.dp2OffsetMinCore_('-0430'), c.dp2OffsetMinCore_('+0000')], [180, -270, 0]);
    ok([null, '', '0300', '+3:00', 'Z', '+03000'].every(z => isNaN(c.dp2OffsetMinCore_(z))), 'unreadable offsets');
    eq([c.dp2ZoneMsCore_('2026-12-06 06:20:00', 0), c.dp2ZoneMsCore_('2026-12-06 06:20:00', -300), c.dp2ZoneMsCore_('2026-12-06 06:20', 'x')],
       [Date.UTC(2026, 11, 6, 6, 20), Date.UTC(2026, 11, 6, 11, 20), NaN]);
    eq(c.dp2PdRunMsCore_('Last run 2026-12-06 06:20:00 | status: ok', 0), at(9, 20), 'UTC 06:20 = Riyadh 09:20');
    eq(c.dp2PdRunMsCore_('Last run 2026-12-06 09:20:00 | status: ok'), at(9, 20), 'no zone given: Riyadh');
    eq(c.dp2PdRunMsCore_('Last run 2026-12-06 09:20:00 | status: ok', NaN), at(9, 20), 'an unreadable zone: Riyadh');
    eq(c.dp2PdFollowCore_(true, '2026-12-06 09', ST({}), '', 'Last run 2026-12-06 06:20:00 | status: ok', false, null, 0).act, 'follow');
    eq(c.dp2PdFollowCore_(true, '2026-12-06 09', ST({}), '', 'Last run 2026-12-06 06:20:00 | status: ok', false, null).act, 'none', 'read as Riyadh it is before the build');
    // the tick: a UTC script writes 06:31 for 09:31 Riyadh
    const w = world(src, H9, { pd: 'Last run 2026-12-06 06:31:12 | status: ok' });
    w.zone = 'Etc/UTC';
    w.P.DP2_SLOT_DONE = ST({});
    const a = tick(w, at(9, 35));
    eq([a.ret.act, a.ret.follow, a.ret.why], ['built', true, 'rebuilt after the Portfolio_Decision run of 09:31 (the 09:05 build read the run before)']);
    const w2 = world(src, H9, { pd: 'Last run 2026-12-06 06:31:12 | status: ok' });   // no zone readable: Riyadh, so 06:31 is before
    w2.P.DP2_SLOT_DONE = ST({});
    eq(tick(w2, at(9, 35)).ret.act, 'idle');
    const w3 = world(src, H9, { pd: 'Last run 2026-12-06 09:31:12 | status: ok' });
    w3.zone = 'Asia/Riyadh';
    w3.P.DP2_SLOT_DONE = ST({});
    eq(tick(w3, at(9, 35)).ret.follow, true, 'the project zone');
    const w4 = world(src, H9, { pd: 'Last run 2026-12-06 01:31:12 | status: ok' });
    w4.zone = 'America/New_York';
    w4.P.DP2_SLOT_DONE = ST({});
    eq(tick(w4, at(9, 35)).ret.follow, true, 'a zone west of UTC');
  });

  test(label + 'F8 dp2SlotStatus and dp2SelfTest', () => {
    ok(src.indexOf("  if (slotN) { var slOk = dp2SlotCoreOk_() && dp2PdFollowCoreOk_(); checks.push(") > 0, 'self-test wiring');
    for (const [v, want] of [['', 'on - Portfolio_Decision_v2 is built once more in a slot when Portfolio_Decision finishes after it'], ['off', 'off']]) {
      const w = world(src, v ? { DP2_PD_FOLLOW: v } : {});
      const t = tick(w, at(9, 0));
      let msg = '';
      t.ctx.dp2Notify_ = m => { msg = m; };
      const r = t.ctx.dp2SlotStatus();
      ok(String(r).split('\n').pop() === 'Follow Portfolio_Decision (DP2_PD_FOLLOW): ' + want, 'status line: ' + String(r).split('\n').pop());
      ok(msg === r, 'notified');
    }
  });
}

battery(NEW, '');
const MUTANTS = [
  ['switch ignored', 'function dp2PdFollowOn_() { return !/', 'function dp2PdFollowOn_() { return true || !/'],
  ['the zone ignored', "+(m[5] || 0), +(m[6] || 0)) - offMin * 60000;", "+(m[5] || 0), +(m[6] || 0)) - 180 * 60000;"],
  ['Riyadh not 180', "function dp2RiyadhMsCore_(s) { return dp2ZoneMsCore_(s, 180); }", "function dp2RiyadhMsCore_(s) { return dp2ZoneMsCore_(s, 0); }"],
  ['west read as east', "return m ? (m[1] === '-' ? -1 : 1) *", "return m ? 1 *"],
  ['script zone not passed', "pdStatus, busyNow, claimAge, dp2ScriptOffsetMin_(nowMs));", "pdStatus, busyNow, claimAge);"],
  ['offset dropped in the run reader', "var run = dp2PdRunMsCore_(pdStatus, pdOffMin);", "var run = dp2PdRunMsCore_(pdStatus);"],
  ['the hour after returns the plan', "  if (follow && plan.act === 'idle') return { act: 'idle', page: '', why: 'not a refresh hour' };", "  if (follow && plan.act === 'idle') return plan;"],
  ['running read as finished', "return (m && st && st[1].toLowerCase() === 'ok') ? dp2ZoneMsCore_(", 'return m ? dp2ZoneMsCore_('],
  ['no once-per-slot', "    if (st.follow) return { act: 'none', why: 'already built again in this slot' };\n", ''],
  ['any slot', "if (!isFinite(at) || !isFinite(slotMs) || at < slotMs) return", "if (!isFinite(at) || !isFinite(slotMs)) return"],
  ['equal run follows', 'if (run <= at) return', 'if (run < at) return'],
  ['claim ignored', "if (claimAgeMin !== null && claimAgeMin >= 0 && claimAgeMin < DP2_RP_BUSY_MIN_) return { act: 'wait', why: 'a v2 build started '", "if (false) return { act: 'wait', why: 'a v2 build started '"],
  ['busy ignored', "    if (busy) return { act: 'wait', why: 'a Top_10 / Portfolio_Decision render is running' };\n    return { act: 'follow'", "    return { act: 'follow'"],
  ['finish stamp, not start', "if (plan.page === 'pd' && followOn) st.pdAt = nowMs;", "if (plan.page === 'pd' && followOn) st.pdAt = new Date().getTime();"],
  ['pdAt kept when off', "if (plan.page === 'pd' && followOn) st.pdAt = nowMs;", "if (plan.page === 'pd') st.pdAt = nowMs;"],
  ['follow spends a try', "if (plan.follow) st.follow = 1; else st.tries[plan.page]++;", "st.follow = plan.follow ? 1 : st.follow; st.tries[plan.page]++;"],
  ['follow not recorded first', "if (plan.follow) st.follow = 1; else st.tries[plan.page]++;", "if (!plan.follow) st.tries[plan.page]++;"],
  ['no follow in the hour after', "      if (!followOn || hours.indexOf(+prevKey.slice(11, 13)) < 0) return", "      if (true) return"],
  ['wait in the slot hour overrides', "else if (fl.act === 'wait' && follow) plan =", "else if (fl.act === 'wait') plan ="],
  ['busy read late', "busyNow = dp2RpBusy_(nowMs);", "busyNow = false;"],
  ['status line dropped', "    'Follow Portfolio_Decision (' + DP2_PD_FOLLOW_PROP_ + '): '", "    '' + DP2_PD_FOLLOW_PROP_ + '"]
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
