/* Harness for apps_script/27_Decision_Pages_v2.gs v1.4.10 [RUN-BUDGET] (full review of 29 Nov 2026: buildDecisionPagesV2
 * ran past the 6-minute limit on about 9.6% of its hourly runs). The second page starts only when the time used plus
 * its own longest recent build x 1.15 fits under 330 s; DP2_RUN_BUDGET = off is the 1.4.9 soft limit (270 s).
 *   B0  the delivered file = the v1.4.9 file + the 9 enumerated hunks (tests/js/dp2_edits_v14100.json); version lockstep
 *   B1  dp2BudgetAdmitCore_ pure cases (default need, longest x 1.15, boundary, off = the 1.4.9 rule)
 *   B2  dp2PageMsAddCore_ keeps the last 5, survives bad JSON and bad times
 *   B3  render priority on: a slow first page skips the second, a fast one admits it; times are recorded, a failed
 *       build is not; the skip line says why; the skipped page goes first next time
 *   B4  render priority off: the same admission and the same rotation, without the yield (Codex P2 on #1123: a skipped
 *       Top_10_v2 is never starved); DP2_RUN_BUDGET off = the 1.4.9 path, Portfolio_Decision_v2 first, 4.5 minutes
 *   B5  the self-test line and core
 *   mutants: no margin, the off path on the budget, a failed build recorded, render priority off without the rotation,
 *            the second page always admitted
 *
 *   node tests/test_dp2_v14100_run_budget.js [source]
 */
'use strict';
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const vm = require('vm');
const ROOT = path.join(__dirname, '..');
const HISTORY = require(path.join(ROOT, 'tests', 'js', 'dp2_history.js'));
// 2026-11-30: v1.4.11 [STEP-LOG / OFFER-STOP] is delivered; this harness proves the v1.4.10 diff, so it reads the
// v1.4.10 file rebuilt from the delivered one (tests/js/dp2_history.js: the v1.4.11 hunks reversed, SHA-256 pinned).
const NEW = HISTORY.v14100Source(fs.readFileSync(process.argv[2] || path.join(ROOT, 'apps_script', '27_Decision_Pages_v2.gs'), 'utf8'));
const EDITS = JSON.parse(fs.readFileSync(path.join(ROOT, 'tests', 'js', 'dp2_edits_v14100.json'), 'utf8'));
const V1490_SHA256 = 'cd3af3c18423b65a454acd5f038ab36febb407130e61a87a486aec9ea2bfdb6d';   // v1.4.9 (origin/main fadfd69)
const sha256 = s => crypto.createHash('sha256').update(s).digest('hex');
const plain = v => JSON.parse(JSON.stringify(v));
let passed = 0, failed = 0;
function test(name, fn) {
  try { fn(); passed++; console.log('PASS ' + name); }
  catch (e) { failed++; console.log('FAIL ' + name + '\n  ' + String(e && e.stack || e).split('\n').slice(0, 6).join('\n  ')); }
}
function eq(a, b, m) { if (JSON.stringify(a) !== JSON.stringify(b)) throw new Error((m || 'eq') + ': ' + JSON.stringify(a) + ' !== ' + JSON.stringify(b)); }
function ok(c, m) { if (!c) throw new Error(m || 'not ok'); }

function env(source, props, pages, shared) {
  const clock = { now: Date.UTC(2026, 10, 29, 13, 40, 50) };
  const P = shared || Object.assign({}, props || {}), toasts = [], built = [];
  class FakeDate extends Date { constructor(...a) { if (a.length === 0) super(clock.now); else super(...a); } static now() { return clock.now; } }
  const book = { toast: (m) => toasts.push(String(m)), getSheetByName: () => null };
  const ctx = {
    Date: FakeDate, Math, JSON, Object, Array, String, Number, RegExp, isNaN, isFinite, parseFloat, parseInt, Error, console,
    SpreadsheetApp: { getActive: () => book, getActiveSpreadsheet: () => book, getUi() { throw new Error('no ui'); } },
    PropertiesService: { getScriptProperties: () => ({ getProperty: k => Object.prototype.hasOwnProperty.call(P, k) ? P[k] : null, setProperty: (k, v) => { P[k] = String(v); } }) },
    Utilities: { formatDate: () => '2026-11-29 16:40', sleep() {} },
    Logger: { log() {} }, LockService: { getScriptLock: () => ({ tryLock: () => true, releaseLock() {} }) },
    ScriptApp: { getProjectTriggers: () => [] }, MailApp: {}, UrlFetchApp: {}, Session: {}, Charts: {}, HtmlService: {}
  };
  vm.createContext(ctx);
  vm.runInContext(source, ctx, { filename: '27_Decision_Pages_v2.gs' });
  const mk = name => () => { const spec = pages[name]; built.push(name); clock.now += spec.ms; if (spec.throws) throw new Error('synthetic ' + name + ' failure'); return { rows: 5 }; };
  ctx.buildPortfolioDecisionV2 = mk('pd');
  ctx.buildTop10V2 = mk('t10');
  ctx.dp2EnsureStaleFlags_ = () => {};
  return { ctx, P, toasts, built, clock };
}
const RP = { TFB_RENDER_PRIORITY: 'on' };

function battery(src, label) {
  test(label + 'B0 the v1.4.9 file + the enumerated hunks; version lockstep', () => {
    if (src !== NEW) return;   // a mutant changes the file on purpose
    eq(sha256(HISTORY.v1490Source(src)), V1490_SHA256, 'history chain');
    eq(EDITS.length, 9, 'nine hunks');
    let prior = src;
    for (const [cur, prev] of EDITS) { eq(prior.split(cur).length - 1, 1, 'exactly one hunk: ' + cur.split('\n')[0].slice(0, 70)); prior = prior.replace(cur, () => prev); }
    eq(sha256(prior), V1490_SHA256, 'nothing else changed');
    ok(/ \* Version: 1\.4\.10 \(2026-11-29\)/.test(src) && /var DP2_VERSION = '1\.4\.10';/.test(src), 'version lockstep');
    ok(src.indexOf(' *   1.4.10: [RUN-BUDGET]') > 0 && src.indexOf(' *   1.4.9: [ONE-WORD]') > src.indexOf(' *   1.4.10: [RUN-BUDGET]'), 'the new WHY block is first');
  });
  const c = env(src, {}, {}).ctx;
  test(label + 'B1 dp2BudgetAdmitCore_', () => {
    const f = (e, h, on) => plain(c.dp2BudgetAdmitCore_(e, h, on, 330000, 270000, 150000));
    eq(f(200000, [], true), { admit: false, need: 172500, left: 130000 }, 'no record: 150 s x 1.15');
    eq(f(150000, [], true), { admit: true, need: 172500, left: 180000 }, 'no record, early');
    eq(f(100000, [180000, 120000, 'x', -5], true), { admit: true, need: 207000, left: 230000 }, 'the longest x 1.15');
    eq(f(123001, [180000], true).admit, false, 'one ms over');
    eq(f(123000, [180000], true).admit, true, 'the boundary is in');
    eq(f(260000, [999999], false), { admit: true, need: null, left: 10000 }, 'off: the 1.4.9 rule');
    eq(f(270001, [], false).admit, false, 'off: past 4.5 min');
  });
  test(label + 'B2 dp2PageMsAddCore_', () => {
    eq(plain(c.dp2PageMsAddCore_('{"pd":[1,2,3,4,5],"t10":[9]}', 'pd', 6)), { pd: [2, 3, 4, 5, 6], t10: [9] });
    eq(plain(c.dp2PageMsAddCore_('not json', 't10', 7000.4)), { t10: [7000] });
    eq(plain(c.dp2PageMsAddCore_('{"pd":[1]}', 'pd', 'x')), { pd: [1] });
    eq(plain(c.dp2PageMsAddCore_('', 'pd', 0)), { pd: [] });
  });
  test(label + 'B3 render priority on: slow first page skips the second; fast admits; records', () => {
    let e = env(src, Object.assign({}, RP), { pd: { ms: 200000 }, t10: { ms: 90000 } });
    let r = e.ctx.buildDecisionPagesV2();
    eq(e.built, ['pd'], 'only the first page');
    ok(r.t10.skipped, 'the second is skipped');
    ok(/NOT rebuilt \(it needs about 173 s and 130 s were left before 5\.5 min; it goes first at the next hourly run\)/.test(e.toasts.at(-1)), e.toasts.at(-1));
    eq(JSON.parse(e.P.DP2_PAGE_MS), { pd: [200000] }, 'the first page recorded');
    eq(plain(e.ctx.dp2RpOrderCore_(e.P.DP2_LAST_BUILT)), ['t10', 'pd'], 'the skipped page goes first next time');
    e = env(src, Object.assign({ DP2_PAGE_MS: '{"t10":[100000]}' }, RP), { pd: { ms: 150000 }, t10: { ms: 95000 } });
    r = e.ctx.buildDecisionPagesV2();
    eq(e.built, ['pd', 't10'], 'both built: 150 + 115 fits');
    eq(JSON.parse(e.P.DP2_PAGE_MS), { t10: [100000, 95000], pd: [150000] }, 'both recorded');
    e = env(src, Object.assign({}, RP), { pd: { ms: 50000, throws: true }, t10: { ms: 60000 } });
    let threw = false;
    try { e.ctx.buildDecisionPagesV2(); } catch (x) { threw = true; }
    ok(threw, 'the first error is rethrown as before');
    eq(e.built, ['pd', 't10'], 'the second page is still built');
    eq(JSON.parse(e.P.DP2_PAGE_MS), { t10: [60000] }, 'a failed build is not a build time');
  });
  test(label + 'B4 render priority off: the same admission and rotation; DP2_RUN_BUDGET off = the 4.5-minute rule', () => {
    let e = env(src, {}, { pd: { ms: 200000 }, t10: { ms: 90000 } });
    let r = e.ctx.buildDecisionPagesV2();
    eq(e.built, ['pd'], 'skipped');
    ok(r.t10.skipped);
    eq(JSON.parse(e.P.DP2_PAGE_MS), { pd: [200000] });
    // Codex P2 on #1123: three hourly runs share their properties; Top_10_v2 is skipped once, then goes first
    const shared = {}, runs = [];
    for (let k = 0; k < 3; k++) {
      const h = env(src, null, { pd: { ms: 200000 }, t10: { ms: 90000 } }, shared);
      h.ctx.buildDecisionPagesV2();
      runs.push(h.built.join('+'));
    }
    eq(runs, ['pd', 't10+pd', 't10+pd'], 'never starved: the page built longest ago goes first');
    eq(JSON.parse(shared.DP2_PAGE_MS), { pd: [200000, 200000, 200000], t10: [90000, 90000] }, 'both recorded');
    e = env(src, { DP2_PAGE_MS: '{"t10":[60000]}' }, { pd: { ms: 200000 }, t10: { ms: 61000 } });
    e.ctx.buildDecisionPagesV2();
    eq(e.built, ['pd', 't10'], '200 + 69 fits');
    eq(JSON.parse(e.P.DP2_PAGE_MS).t10, [60000, 61000]);
    for (const v of ['off', ' 0 ', 'FALSE', 'no']) {
      e = env(src, { DP2_RUN_BUDGET: v }, { pd: { ms: 260000 }, t10: { ms: 10 } });
      e.ctx.buildDecisionPagesV2();
      eq(e.built, ['pd', 't10'], v + ': the 1.4.9 rule admits under 270 s');
      e = env(src, Object.assign({ DP2_RUN_BUDGET: v }, RP), { pd: { ms: 271000 }, t10: { ms: 10 } });
      e.ctx.buildDecisionPagesV2();
      eq(e.built, ['pd'], v + ': and skips past it');
      ok(/the first page used 271 s of the 6-minute limit/.test(e.toasts.at(-1)), e.toasts.at(-1));
    }
  });
  test(label + 'B5 the self-test line and core', () => {
    eq(c.dp2BudgetCoreOk_(), true);
    ok(src.indexOf("checks.push({ name: 'run budget (DP2_RUN_BUDGET): '") > 0);
  });
}
battery(NEW, '');
const MUTANTS = [
  ['no 1.15 margin', '  var need = Math.round((n ? mx : defaultMs) * 1.15);', '  var need = Math.round(n ? mx : defaultMs);'],
  ['off uses the budget', '  if (!on) return { admit: e <= softMs, need: null, left: softMs - e };', '  if (!on && false) return { admit: e <= softMs, need: null, left: softMs - e };'],
  ['a failed build recorded', '    if (res[page] && res[page].error === undefined) dp2PageMsRecord_(page, new Date().getTime() - pageT0);', '    dp2PageMsRecord_(page, new Date().getTime() - pageT0);'],
  ['render priority off without the rotation (Codex P2 on #1123)', "  if (dp2BudgetOn_()) return dp2RpBuildBoth_(ss, t0, true);", "  if (false) return dp2RpBuildBoth_(ss, t0, true);"],
  ['second page always admitted', "    if (adm && !adm.admit) { res[page] = { rows: 0, skipped: true }; skipped = page; skipNote = dp2BudgetSkipNote_(adm); continue; }", '']
];
for (const [name, from, to] of MUTANTS) {
  test('mutant killed: ' + name, () => {
    ok(NEW.indexOf(from) >= 0, 'mutation site present');
    const before = failed, bp = passed, log = console.log;
    console.log = () => {};
    try { battery(NEW.replace(from, to), 'mutant '); } finally { console.log = log; }
    const killed = failed > before; failed = before; passed = bp;
    ok(killed, 'the battery must fail on the mutant');
  });
}
console.log((failed ? 'FAIL ' : 'PASS ') + passed + '/' + (passed + failed));
process.exit(failed ? 1 : 0);
