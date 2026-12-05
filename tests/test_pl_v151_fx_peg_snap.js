/* 21_Portfolio_Ledger v1.5.1: ACTIVE lots are valued at the 3.75 USD peg (consistency_check C6).
 * Runs the REAL source in a vm with service stubs; all rates are synthetic.
 *   K1  plFxPegSnap_: USD 3.7532 -> 3.75 (snapped), off = pass, SAR / SGD / a missing rate untouched
 *   K2  the ACTIVE branch applies the snap after the band guard; the FINALIZE branch never calls it
 *       (closed lots keep the rate frozen at their finalize)
 *   K3  the status line names a snap once: 'fx peg 3.75: USD (table 3.7532)'
 *   K4  plSelfTest reports the v1.5.1 fixture OK and the new property; version 1.5.1
 *   K5  mutants: the snap applied to closed lots, or ignoring the switch, are caught
 *
 *   node tests/test_pl_v151_fx_peg_snap.js [source]
 */
'use strict';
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
function load(src, props) {
  const logs = [];
  const ctx = {
    PropertiesService: { getScriptProperties: () => ({ getProperty: k => (props && Object.prototype.hasOwnProperty.call(props, k)) ? props[k] : null }) },
    Logger: { log: m => logs.push(String(m)) },
    SpreadsheetApp: { getActiveSpreadsheet: () => ({ getSheetByName: () => null, getRangeByName: () => null }), getUi: () => { throw new Error('no ui'); } },
    Utilities: { formatDate: () => '2026-11-29', sleep: () => {} },
    console, Date, Math, JSON, Object, Array, String, Number, RegExp, isNaN, parseFloat, parseInt, Error,
  };
  vm.createContext(ctx);
  vm.runInContext(src, ctx);
  ctx.__logs = logs;
  return ctx;
}
function battery(src, label) {
  const on = load(src, {});
  const off = load(src, { PL_FX_PEG_SNAP: ' Off ' });
  test(label + 'K1 plFxPegSnap_ pure cases', () => {
    const f = on.plFxPegSnap_;
    assert.deepEqual(JSON.parse(JSON.stringify(f('USD', 3.7532, true))), { rate: 3.75, snapped: true });
    assert.deepEqual(JSON.parse(JSON.stringify(f('usd', 3.7532, true))), { rate: 3.75, snapped: true });
    assert.deepEqual(JSON.parse(JSON.stringify(f('USD', 3.75, true))), { rate: 3.75, snapped: false });
    assert.deepEqual(JSON.parse(JSON.stringify(f('USD', 3.7532, false))), { rate: 3.7532, snapped: false });
    assert.deepEqual(JSON.parse(JSON.stringify(f('SAR', 1, true))), { rate: 1, snapped: false });
    assert.deepEqual(JSON.parse(JSON.stringify(f('SGD', 2.9597, true))), { rate: 2.9597, snapped: false });
    assert.deepEqual(JSON.parse(JSON.stringify(f('USD', null, true))), { rate: null, snapped: false });
    assert.deepEqual(JSON.parse(JSON.stringify(f('', 3.76, true))), { rate: 3.76, snapped: false });
  });
  test(label + 'K2 the ACTIVE branch snaps after the guard; FINALIZE never calls the snap', () => {
    const active = src.slice(src.indexOf('} else if (plIsActive_(lot)) {'), src.indexOf('/* finalize ONCE */'));
    const fin = src.slice(src.indexOf('/* finalize ONCE */'), src.indexOf('/* v1.4.1 status bits */'));
    assert.ok(active.indexOf('plFxGuard_(ccy, rate, pegOn)') > 0, 'guard in the active branch');
    assert.ok(active.indexOf('plFxPegSnap_(ccy, rate, snapOn)') > active.indexOf('plFxGuard_(ccy, rate, pegOn)'), 'snap after the guard');
    assert.ok(active.indexOf('rate = psA.rate;') > active.indexOf('plFxPegSnap_('), 'the snapped rate is the one used');
    assert.ok(active.indexOf('plComputeActive_(lot, price, rate, today)') > active.indexOf('rate = psA.rate;'), 'the computed cells use it');
    assert.equal(fin.indexOf('plFxPegSnap_'), -1, 'closed lots keep their frozen rate');
    assert.ok(/var snapOn = plProp_\(PL_PROP_FX_PEG_SNAP\)\.toLowerCase\(\) !== 'off';/.test(src), 'the switch');
  });
  test(label + 'K3 the status line names the snap once', () => {
    assert.ok(src.indexOf("bits.push('fx peg 3.75: ' + fsList.join(','))") > 0);
    assert.ok(src.indexOf("fsList.push(sk + ' (table ' + fxSnapped[sk] + ')')") > 0);
    assert.ok(src.indexOf('if (psA.snapped && !pgA.guarded) { fxSnapped[ccy] = rate; }') > 0, 'a band-guarded rate is named by the guard, not twice');
  });
  test(label + 'K4 plSelfTest: version, fixture OK, the property listed', () => {
    assert.ok(/^1\.5\.[1-9]\d*$/.test(on.PL_VERSION), on.PL_VERSION);   // 1.5.1 or a later 1.5.x
    const msg = on.plSelfTest();
    assert.ok(/^\[PL v1\.5\.[1-9]\d*\] self-test/.test(msg), msg.slice(0, 80));
    assert.ok(msg.indexOf('fx peg snap (active lots): OK') >= 0, msg);
    assert.ok(msg.indexOf('fx peg guard: OK') >= 0, 'the v1.4.1 fixture still passes');
    assert.ok(msg.indexOf('PL_FX_PEG_SNAP=(unset=on)') >= 0, msg);
    assert.ok(off.plSelfTest().indexOf('PL_FX_PEG_SNAP= Off ') >= 0, 'off shows its value');
  });
}
battery(SRC, '');
const MUTANTS = [
  ['snap ignores the switch', "    if (on === false || rate === null || rate === undefined) { return out; }\n    var c = plTrim_(ccy).toUpperCase();\n    if (!c || c === 'SAR'", "    if (rate === null || rate === undefined) { return out; }\n    var c = plTrim_(ccy).toUpperCase();\n    if (!c || c === 'SAR'"],
  ['snap not applied', '        rate = psA.rate;\n', ''],
  ['snap on closed lots too', "        var pgC = plFxGuard_(c2, frozenFx, pegOn);", "        frozenFx = plFxPegSnap_(c2, frozenFx, true).rate; var pgC = plFxGuard_(c2, frozenFx, pegOn);"],
];
for (const [name, from, to] of MUTANTS) {
  test('mutant killed: ' + name, () => {
    assert.ok(SRC.indexOf(from) >= 0, 'mutation site present: ' + name);
    const before = failed, bp = passed, log = console.log;
    console.log = () => {};
    try { battery(SRC.replace(from, to), 'mutant '); } finally { console.log = log; }
    const killed = failed > before; failed = before; passed = bp;
    assert.ok(killed, 'the battery must fail on the mutant');
  });
}
console.log((failed ? 'FAIL ' : 'PASS ') + passed + '/' + (passed + failed));
process.exit(failed ? 1 : 0);
