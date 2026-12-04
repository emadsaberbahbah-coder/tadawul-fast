/* 21_Portfolio_Ledger v1.5.2: pounds are not pence; no dividend on the ex-date.
 * Runs the REAL source in a vm with service stubs (process TZ forced to Asia/Riyadh); all rates synthetic.
 *   P1  plCcyKey_: GBp -> GBX, ZAc -> ZAC, ILa -> ILA, everything else upper-cased
 *   P2  plFxRates_ over the TFB_FX_LOOKUP rows (GBP then GBp): GBP keeps the pound rate, GBX the pence rate
 *   P3  plSyncDividends_: a lot bought ON the ex-date is not credited; bought the day before is
 *   P4  mutants (old upper-case key; old epoch comparison) are caught
 *
 *   node tests/test_pl_v152_gbp_exdate.js [source]
 */
'use strict';
process.env.TZ = 'Asia/Riyadh';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const ROOT = path.join(__dirname, '..');
const SRC = fs.readFileSync(process.argv[2] || path.join(ROOT, 'apps_script', '21_Portfolio_Ledger.gs'), 'utf8');
let passed = 0, failed = 0;
function test(name, fn) {
  try { fn(); passed++; console.log('PASS ' + name); }
  catch (e) { failed++; console.log('FAIL ' + name + '\n  ' + String(e && e.message || e)); }
}
function load(src) {
  const ctx = {
    PropertiesService: { getScriptProperties: () => ({ getProperty: () => null }) },
    Logger: { log: () => {} },
    Session: { getScriptTimeZone: () => 'Asia/Riyadh' },
    SpreadsheetApp: { getActiveSpreadsheet: () => ({ getSheetByName: () => null, getRangeByName: () => null }) },
    Utilities: { formatDate: () => '2026-12-04 21:00:00', sleep: () => {} },
    console, Date, Math, JSON, Object, Array, String, Number, RegExp, isNaN, parseFloat, parseInt, Error,
  };
  vm.createContext(ctx);
  vm.runInContext(src, ctx);
  return ctx;
}
// CCY | live | fallback | rate (the plFxRates_ column order: rate col 3, then 1, then 2)
const FX_ROWS = [['USD', 3.75, 3.75, 3.75], ['GBP', 4.98, 4.75, 4.98], ['GBp', 0.0498, 0.0475, 0.0498],
                 ['GBX', 0.0498, 0.0475, 0.0498], ['ZAR', 0.21, 0.205, 0.21], ['ZAc', 0.0021, 0.00205, 0.0021],
                 ['ZAC', 0.0021, 0.00205, 0.0021]];
const SS = { getRangeByName: () => ({ getValues: () => FX_ROWS.map(r => r.slice()) }), getSheetByName: () => null };

function divRun(ctx, buyDate, exUtcIso) {
  const appended = [];
  ctx.plDivLogSheet_ = () => ({ getLastRow: () => 1, getRange: () => ({ setValues: v => appended.push(...v) }) });
  ctx.plDivLogIndex_ = () => ({ totals: {}, keys: {} });
  const ts = Date.parse(exUtcIso) / 1000;
  ctx.plFetchDividends_ = () => ({ ok: true, list: [{ ts, exKey: ctx.plDateKeyFromEpoch_(ts), amount: 0.5 }] });
  const lot = { sym: 'AAA.US', status: 'Active', bdate: buyDate, sh: 100, ccy: 'USD', bpx: 10, fees: 0 };
  ctx.plLotComplete_ = () => true;
  ctx.plContraOn_ = () => false;
  const out = ctx.plSyncDividends_({}, [lot]);
  return { totals: JSON.parse(JSON.stringify(out.totals)), added: out.added, appended };
}

function battery(src, label) {
  const c = load(src);
  test(label + 'P1 plCcyKey_ keeps sub-units apart', () => {
    assert.equal(c.plCcyKey_('GBp'), 'GBX');
    assert.equal(c.plCcyKey_(' GBP '), 'GBP');
    assert.equal(c.plCcyKey_('gbp'), 'GBP');
    assert.equal(c.plCcyKey_('ZAc'), 'ZAC');
    assert.equal(c.plCcyKey_('ILa'), 'ILA');
    assert.equal(c.plCcyKey_('usd'), 'USD');
    assert.equal(c.plCcyKey_(''), '');
  });
  test(label + 'P2 the pound rate is not overwritten by the pence row', () => {
    const fx = c.plFxRates_(SS);
    assert.equal(fx.GBP, 4.98);
    assert.equal(fx.GBX, 0.0498);
    assert.equal(fx.ZAR, 0.21);
    assert.equal(fx.ZAC, 0.0021);
    assert.equal(fx.USD, 3.75);
    assert.equal(fx.SAR, 1);
    // a GBP lot of 100 sh at 12 GBP is 100 * 12 * 4.98 = 5,976 SAR, not 59.76
    assert.equal(Math.round(100 * 12 * fx[c.plCcyKey_('GBP')]), 5976);
    assert.equal(Math.round(100 * 1200 * fx[c.plCcyKey_('GBp')]), 5976);
  });
  test(label + 'P3 no dividend for a lot bought on the ex-date; one for the day before', () => {
    const onEx = divRun(c, new Date(2026, 10, 10), '2026-11-10T14:30:00Z');
    assert.deepEqual(onEx.totals, {});
    assert.equal(onEx.added, 0);
    const before = divRun(c, new Date(2026, 10, 9), '2026-11-10T14:30:00Z');
    assert.deepEqual(before.totals, { 'AAA.US|2026-11-09': 50 });
    assert.equal(before.added, 1);
    const after = divRun(c, new Date(2026, 10, 11), '2026-11-10T14:30:00Z');
    assert.deepEqual(after.totals, {});
  });
  test(label + 'P4 version', () => { assert.equal(c.PL_VERSION, '1.5.2'); });
}

battery(SRC, '');
const MUTANTS = [
  ['old FX key (upper-case)', 'map[plCcyKey_(ccy)] = rate;', 'map[ccy.toUpperCase()] = rate;'],
  ['old ex-date test (epoch vs local midnight)', 'if (!(ev.exKey > buyKey)) { continue; }', 'if (ev.ts * 1000 < lot.bdate.getTime()) { continue; }'],
  ['ex-date on or after', 'if (!(ev.exKey > buyKey)) { continue; }', 'if (!(ev.exKey >= buyKey)) { continue; }'],
  ['GBp not mapped', "if (c === 'GBp') { return 'GBX'; }", ''],
];
for (const [name, from, to] of MUTANTS) {
  assert.ok(SRC.indexOf(from) >= 0, 'mutant anchor missing: ' + name);
  const before = failed;
  const quiet = console.log;
  console.log = () => {};
  try { battery(SRC.replace(from, to), 'M '); } finally { console.log = quiet; }
  const killed = failed > before;
  failed = before;
  if (killed) { passed++; console.log('PASS mutant killed: ' + name); }
  else { failed++; console.log('FAIL mutant survived: ' + name); }
}
const total = passed + failed;
console.log((failed ? 'FAIL ' : 'PASS ') + passed + '/' + total);
process.exit(failed ? 1 : 0);
