#!/usr/bin/env node
/* tests/test_pd_v1523_asset_class.js
 * Harness for apps_script/10_My_Portfolio.gs v1.5.23 [ASSET-CLASS] (full review, 30 Nov 2026: one position of the
 * 08:41 IBKR capture had no asset_class field, so Portfolio_Decision left that holding unlinked and showed it BLOCK).
 * The REAL file runs in a vm; the v1.5.22 base is rebuilt by reversing the enumerated hunks (SHA-256 pinned).
 * Every symbol and figure below is synthetic.
 *   T0  compile both; version lockstep; 3 hunks whose reversal is the v1.5.22 file; ES5 / ASCII; WHY newest first
 *   T1  pdIbkrNative_ (pure): a missing asset class reads as STK; a present non-STK class or another currency gets none
 *   T2  pdIbkrPlan_ (REAL): the position without an asset class links to its row; the base leaves it unlinked
 *   T3  a non-STK position with the same name still does not link, and two candidates still link none
 *   T4  mutants
 * The last line is 'PASS k/k' (exit 1 on any failure).
 */
'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const ROOT = path.join(__dirname, '..');
const hist = require(path.join(__dirname, 'js', 'pd_history.js'));
const NEW = fs.readFileSync(process.argv[2] || path.join(ROOT, 'apps_script', '10_My_Portfolio.gs'), 'utf8');
const BASE = hist.v1522Source(NEW);

function makeCtx(source) {
  const ctx = { Logger: { log() {} }, SHEET_NAMES: { MY_PORTFOLIO: 'My_Portfolio' } };
  vm.createContext(ctx);
  vm.runInContext(source, ctx, { filename: '10_My_Portfolio.gs' });
  return ctx;
}

const CAP_MS = Date.UTC(2026, 10, 30, 5, 41, 3);
function capture(positions) {
  return { schema: 'tfb.ibkr-capture/v1', captured_at: '2026-11-30T08:41:03+03:00', account_alias: 'ibkr-synthetic',
    producer: 'synthetic', positions: { positions: positions },
    balances: { balances: [{ currency: 'USD', cash_balance: 1000, settled_cash: 1000 }] },
    orders: { orders: [] } };
}
const POS = [
  { contract_id: 2000001, contract_description: 'SYNA', position: 10, currency: 'USD', asset_class: 'STK' },
  { contract_id: 2000002, contract_description: 'SYNB', position: 95, currency: 'USD' }          // asset_class missing
];
const ROWS = [{ Symbol: 'SYNA.US', Currency: 'USD' }, { Symbol: 'SYNB.US', Currency: 'USD' }];
const plain = (v) => JSON.parse(JSON.stringify(v));
const plan = (ctx, positions) => plain(ctx.pdIbkrPlan_(capture(positions), ROWS, CAP_MS + 60000, CAP_MS, 'x'));

function battery(source) {
  const results = [];
  let passed = 0, total = 0;
  const section = (label, fn) => { total++; try { fn(); passed++; results.push('PASS ' + label); } catch (e) { results.push('FAIL ' + label + ' ... ' + String(e && e.message || e).split('\n').slice(0, 3).join(' ')); } };

  section('T0 compile; version lockstep 1.5.23; 3 hunks whose reversal is the v1.5.22 file; ES5 / ASCII', () => {
    new vm.Script(source, { filename: 'new.gs' }); new vm.Script(BASE, { filename: 'base.gs' });
    assert.ok(/^ \* Version: 1\.5\.23$/m.test(source) && /^var PD_VERSION = '1\.5\.23';$/m.test(source), 'lockstep');
    assert.ok(/^var PD_VERSION = '1\.5\.22';$/m.test(BASE) && /^ \* Version: 1\.5\.22$/m.test(BASE), 'base is 1.5.22');
    assert.equal(hist.EDITS_V1523.length, 3);
    for (const [cur] of hist.EDITS_V1523) {
      assert.ok(!/[^\x00-\x7F]/.test(cur), 'ASCII: ' + cur.slice(0, 40));
      const code = cur.split('\n').filter((l) => !/^\s*(\/?\*|\/\/)/.test(l)).join('\n').replace(/\/\*[\s\S]*?\*\//g, '');
      assert.ok(!/\b(let|const)\s|=>|`/.test(code), 'ES5: ' + cur.slice(0, 40));
      assert.ok(!/getProperty|PropertiesService/.test(code), 'no Script Property read');
    }
    const h0 = source.indexOf(' * v1.5.23 (2026-11-30)'), h1 = source.indexOf(' * v1.5.22 (2026-11-19)');
    assert.ok(h0 > 0 && h1 > h0, 'WHY block newest first');
  });

  section('T1 pdIbkrNative_ (pure)', () => {
    const c = makeCtx(source), b = makeCtx(BASE);
    assert.equal(c.pdIbkrNative_('SYNB', 'USD', ''), 'SYNB.US', 'missing class reads as STK');
    assert.equal(c.pdIbkrNative_('SYNB', 'USD', 'STK'), 'SYNB.US');
    assert.equal(c.pdIbkrNative_('BRK B', 'USD', 'STK'), 'BRK-B.US', 'the stock pattern is unchanged');
    assert.equal(c.pdIbkrNative_('BRK B', 'USD', ''), '', 'a description with a space needs its class');
    for (const cls of ['OPT', 'FUND', 'BOND', 'CASH']) assert.equal(c.pdIbkrNative_('SYNB', 'USD', cls), '', cls);
    assert.equal(c.pdIbkrNative_('SYNB', 'EUR', ''), '', 'another currency gets none');
    assert.equal(c.pdIbkrNative_('SYNB JAN27 30 C', 'USD', ''), '', 'an option description fails the pattern');
    assert.equal(b.pdIbkrNative_('SYNB', 'USD', ''), '', 'base: a missing class got none');
  });

  section('T2 pdIbkrPlan_ (REAL): the position without an asset class links to its row', () => {
    const p = plan(makeCtx(source), POS);
    assert.ok(p.ok, p.reason);
    assert.equal(p.linked, 2);
    assert.deepEqual(p.unlinked, []);
    assert.deepEqual(p.packet.holding_links.map((l) => [l.row_index, l.instrument_id, l.symbol]),
      [[0, '2000001', 'SYNA.US'], [1, '2000002', 'SYNB.US']]);
    const b = plan(makeCtx(BASE), POS);
    assert.ok(b.ok && b.linked === 1 && b.unlinked.join() === 'SYNB.US' && b.unrepresented.join() === 'SYNB', 'base');
  });

  section('T3 a non-STK class still does not link; two candidates still link none', () => {
    const c = makeCtx(source);
    const opt = plan(c, [POS[0], Object.assign({}, POS[1], { asset_class: 'OPT' })]);
    assert.ok(opt.ok && opt.linked === 1 && opt.unlinked.join() === 'SYNB.US');
    const two = plan(c, [POS[0], POS[1], Object.assign({}, POS[1], { contract_id: 2000003 })]);
    assert.ok(two.ok && two.linked === 1 && two.unlinked.join() === 'SYNB.US', 'an ambiguous name links none');
  });

  return { passed, total, results };
}

const first = battery(NEW);
for (const r of first.results) console.log(r);
let ok = first.passed === first.total;

const MUTANTS = [
  ['class check dropped', "if ((assetClass && assetClass !== 'STK') || currency !== 'USD') return '';", "if (currency !== 'USD') return '';"],
  ['base condition restored', "if ((assetClass && assetClass !== 'STK') || currency !== 'USD') return '';", "if (assetClass !== 'STK' || currency !== 'USD') return '';"],
  ['space rule dropped', "  if (!assetClass && /\\s/.test(String(symbol || ''))) return '';", ''],
  ['currency check dropped', "if ((assetClass && assetClass !== 'STK') || currency !== 'USD') return '';", "if (assetClass && assetClass !== 'STK') return '';"]
];
let killed = 0;
for (const [label, from, to] of MUTANTS) {
  assert.equal(NEW.split(from).length - 1, 1, 'mutant anchor: ' + label);
  let res;
  try { res = battery(NEW.replace(from, () => to)); } catch (e) { res = { passed: 0, total: 1 }; }
  if (res.passed < res.total) killed++; else console.log('SURVIVED ' + label);
}
console.log('T4 mutants killed ' + killed + '/' + MUTANTS.length);
ok = ok && killed === MUTANTS.length;
console.log((ok ? 'PASS ' : 'FAIL ') + (first.passed + (killed === MUTANTS.length ? 1 : 0)) + '/' + (first.total + 1));
process.exit(ok ? 0 : 1);
