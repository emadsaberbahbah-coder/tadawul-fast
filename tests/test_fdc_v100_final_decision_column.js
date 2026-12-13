#!/usr/bin/env node
/* tests/test_fdc_v100_final_decision_column.js
 * Harness for apps_script/31_Final_Decision_Column.gs v1.0.0: the FINAL DECISION column on Top_10_Investments,
 * Portfolio_Decision and My_Portfolio (owner, Mon 16 Nov 2026: one final decision per stock on every page).
 * The REAL file runs in a vm with a small Sheets shim. Every symbol and row below is synthetic.
 *   S1  Top_10_Investments: the column sits one column right of the seats table; a formula on every seat row and
 *       nowhere else; every other cell is unchanged; outside the range the Today Action Plan reads (A1:AE60)
 *   S2  Portfolio_Decision: only the ACTIONS table rows; outside A1:AA150
 *   S3  My_Portfolio: no column (its refresh and validator count the columns), a note on its engine decision headers
 *   S4  a second tick reuses the column (no second header), keeps the page's own colour rules, replaces its own
 *   S5  the header: the time, OLD past FDC_STALE_H, "not read" without the tab; formulas look up their own row
 *   S6  the lock: a busy lock writes nothing; install / status / remove trigger; fdcRemoveColumn rolls back
 *   S7  the self-test core, ES5 / ASCII, version lockstep
 *   S11 (1.3.0) Portfolio_Decision: the two Holding_Read columns directly right of FINAL DECISION, a formula pair on
 *       every holding row and nowhere else; the page's own cells unchanged; Top_10_Investments gets neither
 *   S12 (1.3.0) the Holding_Read columns are found by header name; the header carries the session, OLD past 5 days,
 *       "not read" without the tab or the table; a holding not on the page reads n/a
 *   S13 (1.3.0) a second tick reuses the columns; colour rules; a header left elsewhere is cleared; rebuild; rollback
 *   S14 (1.4.0) the two Trial_Labels columns: Top_10_Investments right of FINAL DECISION (AG-AH), Portfolio_Decision
 *       right of the Holding Read columns (AE-AF); a formula pair on every stock row and nowhere else; the page's own
 *       cells unchanged; My_Portfolio gets none
 *   S15 (1.4.0) the Trial_Labels columns are found by header name; the header carries the call day and the news week,
 *       OLD past 3 days, "not read" without the tab or the table, and no formula then
 *   S16 (1.4.0) colours of their own; a second tick reuses the columns; a header left elsewhere is cleared; rebuild;
 *       rollback
 *   S17 (1.4.0, Codex P2 on #1036) news labels past the end of their window: EXPIRED in the header and the cells,
 *       the C-2 cells untouched; the last day of the window still shows the tilt
 *   S18 (1.5.0 [ONE-WORD]) row 3 names each order in the plan's own words (its Do today: a TAKE PROFIT sells half,
 *       a working buy asks for nothing new - Codex P1 on #1121), coloured by the day's orders;
 *       FDC_ONE_WORD = off is the 1.4.0 line
 *   S19 (1.5.0) the engine and the plan differ: the feed line and the KPI 'Selected' cell get this file's grey rule
 *       and a note; they agree: rule and note go; no value or formula of the page changes
 *   S20 (1.5.0) the seats: green Rank / Symbol for a BUY, red for a SELL, grey Ticket SAR / Shares for a BUY the
 *       engine sized 0 - rules that look up their own row in Final_Decisions; replaced, never duplicated, per tick
 *   S21 (1.5.0) an OLD Final_Decisions marks nothing; FDC_ONE_WORD = off and fdcRemoveColumn take rules and notes off
 *   S22 (1.6.0 [PICK-PLACE]) a buy of the plan without a seat: row 3 says where it stands on the page (its rank in
 *       ALL QUALIFIED and the engine's reason up to its dash, or that it is on none of the lists); every buy seated,
 *       or no buy: the 1.5.0 line byte for byte
 *   S23 (1.6.0) ALL QUALIFIED: green Rank / Symbol for a BUY, red for a SELL - rules that look up their own row,
 *       one set per tick, with the 1.5.0 marker; no value or formula of the page changes
 *   S24 (1.6.0) FDC_PICK_PLACE = off is the 1.5.0 page; FDC_ONE_WORD = off, OLD decisions and the rollback leave no
 *       rule of this file
 *   S25 (1.6.0) the pure rules: the table by header name, the places, the sentence, the property's spellings
 * The last line is 'PASS k/k' (exit 1 on any failure).
 */
'use strict';
const fs = require('fs');
const path = require('path');
const vm = require('vm');
const ROOT = path.join(__dirname, '..');
const SRC = fs.readFileSync(process.argv[2] || path.join(ROOT, 'apps_script', '31_Final_Decision_Column.gs'), 'utf8');
const NOW = Date.UTC(2026, 10, 16, 6, 0);   // 09:00 Riyadh

let passed = 0, failed = 0;
function test(name, fn) {
  try { fn(); passed++; console.log('PASS ' + name); }
  catch (e) { failed++; console.log('FAIL ' + name + '\n  ' + String(e && e.stack || e).split('\n').slice(0, 6).join('\n  ')); }
}
function ok(c, m) { if (!c) throw new Error(m || 'assertion failed'); }
function eq(a, b, m) { if (a !== b) throw new Error((m || 'not equal') + ': ' + JSON.stringify(a) + ' !== ' + JSON.stringify(b)); }

function makeSheet(name, grid) {
  const cells = new Map(), key = (r, c) => r + ':' + c;
  let maxCols = Math.max(26, ...grid.map(r => r.length)), rules = [];
  const widths = {};
  grid.forEach((row, i) => row.forEach((v, j) => { if (v !== '' && v !== null && v !== undefined) cells.set(key(i + 1, j + 1), { v }); }));
  const cell = (r, c) => { let x = cells.get(key(r, c)); if (!x) { x = {}; cells.set(key(r, c), x); } return x; };
  const has = x => x && ((x.v !== undefined && x.v !== '') || x.f);
  const sh = {
    _cells: cells, _rules: () => rules, _widths: widths,
    getName: () => name,
    getLastRow() { let m = 0; for (const [k, x] of cells) if (has(x)) m = Math.max(m, +k.split(':')[0]); return m; },
    getLastColumn() { let m = 0; for (const [k, x] of cells) if (has(x)) m = Math.max(m, +k.split(':')[1]); return m; },
    getMaxColumns: () => maxCols,
    insertColumnsAfter(a, n) { maxCols += n; },
    setColumnWidth(c, w) { widths[c] = w; },
    getConditionalFormatRules: () => rules.slice(),
    setConditionalFormatRules(rs) { rules = rs.slice(); },
    getRange(r, c, nr, nc) {
      nr = nr || 1; nc = nc || 1;
      if (c + nc - 1 > maxCols) throw new Error('beyond the sheet: column ' + (c + nc - 1) + ' > ' + maxCols);
      const self = {
        getRow: () => r, getColumn: () => c, getNumRows: () => nr, getNumColumns: () => nc,
        getValues() { return Array.from({ length: nr }, (_, i) => Array.from({ length: nc }, (_, j) => { const x = cells.get(key(r + i, c + j)); return x && x.v !== undefined ? x.v : ''; })); },
        setValue(v) { const x = cell(r, c); x.v = v; delete x.f; return self; },
        setFormulas(g) { if (g.length !== nr || g.some(row => row.length !== nc)) throw new Error('shape'); g.forEach((row, i) => row.forEach((f, j) => { const x = cell(r + i, c + j); if (f) { x.f = f; x.v = ''; } else { delete x.f; x.v = ''; } })); return self; },
        clearContent() { for (let i = 0; i < nr; i++) for (let j = 0; j < nc; j++) { const x = cells.get(key(r + i, c + j)); if (x) { delete x.f; x.v = ''; } } return self; },
        clear() { for (let i = 0; i < nr; i++) for (let j = 0; j < nc; j++) cells.delete(key(r + i, c + j)); return self; },
        setNote(t) { const x = cell(r, c); if (t) x.note = t; else delete x.note; return self; },
        getNote() { const x = cells.get(key(r, c)); return x && x.note ? x.note : ''; }
      };
      ['setFontWeight', 'setFontColor', 'setBackground', 'setWrap', 'setVerticalAlignment', 'setFontSize'].forEach(m => { self[m] = v => { for (let i = 0; i < nr; i++) for (let j = 0; j < nc; j++) cell(r + i, c + j)[m] = v; return self; }; });
      return self;
    }
  };
  return sh;
}
function makeEnv(sheets, opts) {
  opts = opts || {};
  const book = { _s: new Map(), toasts: [], getSheetByName(n) { return this._s.get(n) || null; }, toast(m) { this.toasts.push(String(m)); } };
  for (const n of Object.keys(sheets)) book._s.set(n, makeSheet(n, sheets[n]));
  const props = Object.assign({}, opts.props || {}), triggers = [], logs = [];
  class FakeDate extends Date { constructor(...a) { if (a.length === 0) super(NOW); else super(...a); } static now() { return NOW; } }
  const ruleBuilder = () => { const spec = {}; const b = { whenTextStartsWith(t) { spec.text = t; return b; }, whenFormulaSatisfied(f) { spec.formula = f; return b; }, setBackground(v) { spec.bg = v; return b; }, setFontColor(v) { spec.fg = v; return b; }, setItalic(v) { spec.italic = v; return b; }, setBold(v) { spec.bold = v; return b; }, setRanges(rs) { spec.ranges = rs; return b; }, build() { return { spec, getRanges: () => spec.ranges, getBooleanCondition: () => ({ getCriteriaValues: () => [spec.formula !== undefined ? spec.formula : spec.text] }) }; } }; return b; };
  const ctx = {
    Date: FakeDate,
    SpreadsheetApp: { getActive: () => book, newConditionalFormatRule: ruleBuilder },
    PropertiesService: { getScriptProperties: () => ({ getProperty: k => (k in props ? props[k] : null), setProperty: (k, v) => { props[k] = String(v); }, deleteProperty: k => { delete props[k]; } }) },
    LockService: { getScriptLock: () => ({ tryLock: () => !opts.busy, releaseLock() {} }) },
    ScriptApp: {
      getProjectTriggers: () => triggers.slice(),
      deleteTrigger(t) { const i = triggers.indexOf(t); if (i >= 0) triggers.splice(i, 1); },
      newTrigger(h) { const t = { h, every: null, after: null, getHandlerFunction: () => h }; const b = { timeBased() { return b; }, everyMinutes(n) { t.every = n; return b; }, after(ms) { t.after = ms; return b; }, create() { triggers.push(t); return t; } }; return b; }
    },
    Logger: { log(m) { logs.push(String(m)); } }
  };
  vm.createContext(ctx);
  vm.runInContext(SRC, ctx, { filename: '31_Final_Decision_Column.gs' });
  return { ctx, book, props, triggers, logs };
}
const pad = (row, n) => { const r = row.slice(); while (r.length < n) r.push(''); return r; };
const T10_HEAD = ['Rank', 'Symbol', 'Name', 'Market', 'Sector', 'Ccy', 'FX', 'Price', 'Price SAR', 'Entry Zone', 'Ticket SAR', 'Shares', 'Stop SAR', 'TP1 SAR', 'TP2 SAR',
  'ROI % (TP1)', 'Engine ROI % (12M)', 'Ann ROI %', 'Gain 12M SAR', 'Rel', 'DQ', 'Conf', 'Funds From', 'Review By', 'Stability', 'Days', 'Since', 'Sm Score', 'Trend', 'Advisor Note'];
function top10() {
  const g = [['TOP 10 INVESTMENTS'], ['Status', 'Last run 2026-11-16 08:30'], [''], ['CONTROL PANEL'], ['Cash Available (SAR)', 17547]];
  while (g.length < 17) g.push(['']);
  g.push(['FEED NOT ACTIONABLE banner']); g.push(T10_HEAD);
  [['AX.US', 0, 0], ['MBIN.US', 0, 0], ['TEN.US', 5117, 29]].forEach((s, i) => g.push(pad([i + 1, s[0], 'Name ' + i, 'NYSE', 'Fin', 'USD', 3.75, 90, 337.5, '88-92', s[1], s[2]], 30)));
  g.push(['']); g.push(['ALERTS']); g.push(['Type', 'Count', 'Required action']); g.push(['STALE', 1, 'refresh']);
  return g.map(r => pad(r, 30));
}
const PD_HEAD = ['Action', 'Symbol', 'Name', 'Sector', 'Ccy', 'Qty', 'Avg Cost', 'Price', 'Price SAR', 'MV SAR', 'Cost SAR', 'P&L SAR', 'P&L %', 'Weight %', 'D SAR', 'D Shares',
  'Funds From', 'Stop SAR', 'TP1 SAR', 'TP2 SAR', 'ROI %', 'Engine ROI %', 'Rel', 'DQ', 'Conf', 'Advisor Note'];
function pd() {
  return [['MY PORTFOLIO - DECISION'], ['Status:', 'Last run 2026-11-16 08:19'], [''], ['ACTIONS - one per holding (3)'], PD_HEAD,
    pad(['TRIM', 'DDI.US', 'DoubleDown'], 26), pad(['HOLD', 'SUPN.US', 'Supernus'], 26), pad(['HOLD', 'GLPI.US', 'Gaming'], 26), [''],
    ['SECTOR SUMMARY (2)'], ['Sector', 'Weight'], ['Fin', 0.2]].map(r => pad(r, 26));
}
function mp() {
  const head = ['Symbol', 'Name', 'Recommendation', 'Position Qty', 'Final Action', 'User Notes'];
  return [head, ['SUPN.US', 'Supernus', 'BUY', 95, 'ACCUMULATE', ''], ['DDI.US', 'DoubleDown', 'HOLD', 240, 'HOLD', ''], ['', '', '', '', '', ''],
    ['1120.SR', 'Al Rajhi', 'WATCH', '', 'WATCH', 'mine'], ['TOTAL ROW', '', '', '', '', '']];
}
function finals(at) {
  return [['Symbol', 'Decision', 'Do today', 'Qty', 'Limit', 'Stop', 'Cost SAR', 'Why', 'Rule of record', 'Other', 'Analysis differs on', 'Decided At (Riyadh)', 'Version'],
    ['AX.US', 'BUY', 'Buy 8 AX.US ...', 8, '', 83.88, 2735, '', 'Daily Plan', '', 'none', at || '2026-11-16 08:41', '1.6.1'],
    ['SUPN.US', 'HOLD', 'Hold; stop 24.28.', 95, '', 24.28, '', '', 'Exit Plan', '', 'none', at || '2026-11-16 08:41', '1.6.1']];
}
const world = o => Object.assign({ Top_10_Investments: top10(), Portfolio_Decision: pd(), My_Portfolio: mp(), Final_Decisions: finals() }, o || {});
const snapshot = (sh, maxCol) => { const out = {}; for (const [k, x] of sh._cells) if (+k.split(':')[1] <= maxCol) out[k] = JSON.stringify(x); return out; };
const colOf = (sh, re) => { for (const [k, x] of sh._cells) if (typeof x.v === 'string' && re.test(x.v)) return k.split(':').map(Number); return null; };
const formulaRows = (sh, col) => { const out = []; for (const [k, x] of sh._cells) { const [r, c] = k.split(':').map(Number); if (c === col && x.f) out.push(r); } return out.sort((a, b) => a - b); };

test('S1 Top_10_Investments: one column right of the seats table, a formula per seat, nothing else changes', () => {
  const env = makeEnv(world());
  const t10 = env.book.getSheetByName('Top_10_Investments');
  const before = snapshot(t10, 30);
  const line = env.ctx.fdcTick();
  ok(/Top_10_Investments: 3 row\(s\) in column AF/.test(line), line);
  const [hr, hc] = colOf(t10, /^FINAL DECISION/);
  eq(hr, 19, 'the header row'); eq(hc, 32, 'column AF: one empty column after the 30-column table');
  eq(formulaRows(t10, 32).join(','), '20,21,22', 'the three seat rows');
  ok(t10._cells.get('20:32').f.indexOf('INDIRECT("R"&ROW()&"C2",FALSE)') > 0, 'the formula reads its own row\'s Symbol (column B)');
  const after = snapshot(t10, 30); delete after['3:1'];   // 1.1.0: A3 carries the today line (S8)
  ok(/^ENGINE RESEARCH, NOT TODAY'S ORDERS/.test(t10._cells.get('18:1').note), '1.5.0: the feed line carries a note (S19)');
  after['18:1'] = JSON.stringify({ v: t10._cells.get('18:1').v });   // the note only: its value stays
  eq(JSON.stringify(after), JSON.stringify(before), 'every other cell of the page itself is unchanged');
  ok(hc > 31, 'outside A1:AE60, the range the Today Action Plan reads');
  eq(t10._widths[32], 330);
});

test('S2 Portfolio_Decision: only the ACTIONS rows, outside A1:AA150', () => {
  const env = makeEnv(world());
  env.ctx.fdcTick();
  const sh = env.book.getSheetByName('Portfolio_Decision');
  const [hr, hc] = colOf(sh, /^FINAL DECISION/);
  eq(hr, 5); eq(hc, 28, 'column AB'); ok(hc > 27, 'outside A1:AA150');
  eq(formulaRows(sh, 28).join(','), '6,7,8', 'the three action rows, not the sector table');
});

test('S3 My_Portfolio: no column (schema-checked width), a note on its engine decision headers (Codex P2 x2, #1001)', () => {
  const env = makeEnv(world());
  const sh = env.book.getSheetByName('My_Portfolio');
  const before = JSON.stringify(Array.from(sh._cells.entries()).map(([k, x]) => [k, x.v, x.f]));
  const line = env.ctx.fdcTick();
  ok(/My_Portfolio: 2 header note\(s\), no column/.test(line), line);
  eq(JSON.stringify(Array.from(sh._cells.entries()).map(([k, x]) => [k, x.v, x.f])), before, 'no value, formula or header changes');
  eq(sh.getLastColumn(), 6, 'the width the validator expects');
  ok(/^Engine field \(analysis\), not the decision/.test(sh._cells.get('1:3').note) && sh._cells.get('1:5').note === sh._cells.get('1:3').note, 'Recommendation and Final Action');
  ok(!sh._cells.get('1:1').note && !sh._cells.get('1:4').note, 'no other header');
  // the finding's two writers: a refresh that rewrites every row by its values, then a sort, cannot misplace anything
  env.ctx.fdcTick();
  eq(sh.getLastColumn(), 6, 'a second tick adds nothing');
});

test('S4 a second tick reuses the column and replaces only its own colour rules', () => {
  const env = makeEnv(world());
  const sh = env.book.getSheetByName('Top_10_Investments');
  const other = { spec: { text: 'theirs' }, getRanges: () => [sh.getRange(20, 11, 3, 1)] };
  sh.setConditionalFormatRules([other]);
  env.ctx.fdcTick(); env.ctx.fdcTick();
  const heads = []; for (const [k, x] of sh._cells) if (typeof x.v === 'string' && /^FINAL DECISION/.test(x.v)) heads.push(k);
  eq(heads.join(','), '19:32', 'one header');
  const rules = sh._rules();
  eq(rules.length, 11, 'the page\'s own rule + six of ours + four of 1.5.0 [ONE-WORD]');
  ok(rules[0] === other, 'the page\'s rule kept first');
  eq(rules.slice(1, 7).map(r => r.spec.text).join('|'), 'SELL|BUY|HOLD|WATCH|DO NOT INVEST|n/a');
  ok(rules.slice(7).every(r => r.spec.formula.indexOf('fdc-one-word') > 0), 'the 1.5.0 rules last, each marked');
  // a rebuilt page (cleared) gets the column back
  const fresh = makeEnv(world());
  fresh.ctx.fdcTick();
  const t = fresh.book.getSheetByName('Top_10_Investments');
  t.getRange(1, 1, 40, 32).clear();
  top10().forEach((row, i) => row.forEach((v, j) => { if (v !== '') t.getRange(i + 1, j + 1).setValue(v); }));
  fresh.ctx.fdcTick();
  eq(formulaRows(t, 32).join(','), '20,21,22', 'back after a rebuild');
});

test('S5 the header: time, OLD past the limit, not read without the tab', () => {
  let env = makeEnv(world());
  env.ctx.fdcTick();
  let sh = env.book.getSheetByName('Top_10_Investments');
  eq(sh._cells.get('19:32').v, 'FINAL DECISION · Today Action Plan 2026-11-16 08:41');
  eq(sh._cells.get('19:32').setBackground, '#0f5c63');
  env = makeEnv(world({ Final_Decisions: finals('2026-11-16 01:00') }));
  env.ctx.fdcTick();
  sh = env.book.getSheetByName('Top_10_Investments');
  eq(sh._cells.get('19:32').v, 'FINAL DECISION · Today Action Plan 2026-11-16 01:00 · OLD (8 h): take orders from Today_Action_Plan');
  env = makeEnv(world({ Final_Decisions: finals('2026-11-16 01:00') }), { props: { FDC_STALE_H: '12' } });
  env.ctx.fdcTick();
  ok(!/OLD/.test(env.book.getSheetByName('Top_10_Investments')._cells.get('19:32').v), 'FDC_STALE_H widens the limit');
  const w = world(); delete w.Final_Decisions;
  env = makeEnv(w);
  const line = env.ctx.fdcTick();
  ok(/Final_Decisions not read/.test(line), line);
  eq(env.book.getSheetByName('Top_10_Investments')._cells.get('19:32').v, 'FINAL DECISION · Final_Decisions not read (tab missing or empty): take orders from Today_Action_Plan');
  eq(formulaRows(env.book.getSheetByName('Top_10_Investments'), 32).length, 3, 'the formulas still go in: they read n/a until the tab exists');
  eq(env.ctx.fdcFormula_(2), '=IFERROR(VLOOKUP(TRIM(INDIRECT("R"&ROW()&"C2",FALSE)),Final_Decisions!$A:$C,2,FALSE)&" — "&VLOOKUP(TRIM(INDIRECT("R"&ROW()&"C2",FALSE)),Final_Decisions!$A:$C,3,FALSE),"n/a — not on Final_Decisions (no order)")');
});

test('S6 the lock, the trigger and the rollback', () => {
  let env = makeEnv(world(), { busy: true });
  ok(/^busy/.test(env.ctx.fdcTick()), 'busy');
  ok(!colOf(env.book.getSheetByName('Top_10_Investments'), /^FINAL DECISION/), 'nothing written under a busy lock');
  env = makeEnv(world());
  env.ctx.fdcInstallTrigger(); env.ctx.fdcInstallTrigger();
  eq(env.triggers.length, 1, 'one trigger'); eq(env.triggers[0].h, 'fdcTick'); eq(env.triggers[0].every, 10);
  ok(colOf(env.book.getSheetByName('Portfolio_Decision'), /^FINAL DECISION/), 'install stamps the pages now');
  ok(/trigger installed .* self-test ok .* last tick: 2026-11-16T06:00Z/.test(env.ctx.fdcStatus()), env.ctx.fdcStatus());
  const out = env.ctx.fdcRemoveColumn();
  eq(out.join(' | '), 'Top_10_Investments: removed from column AF and 2 trial column(s) | Portfolio_Decision: removed from column AB and 2 Holding Read column(s) and 2 trial column(s) | My_Portfolio: 2 note(s) removed | one word: 4 rule(s) taken off | A3 today line removed');
  ok(!colOf(env.book.getSheetByName('Portfolio_Decision'), /^(LAST SESSION|NEXT SESSION READ)/), 'the Holding Read columns are gone too');
  ok(!env.book.getSheetByName('My_Portfolio')._cells.get('1:3').note, 'the note is gone');
  eq(env.book.getSheetByName('Top_10_Investments')._cells.get('3:1').v, '', 'the today line is gone');
  ok(!colOf(env.book.getSheetByName('Top_10_Investments'), /^FINAL DECISION/) && formulaRows(env.book.getSheetByName('Top_10_Investments'), 32).length === 0, 'gone');
  eq(env.ctx.fdcRemoveTrigger(), 1); eq(env.triggers.length, 0);
  // a missing page or table is reported, the others are still stamped
  const w = world(); delete w.Portfolio_Decision; w.My_Portfolio = [['no table here'], ['x']];
  const line = makeEnv(w).ctx.fdcTick();
  ok(/Portfolio_Decision: tab missing/.test(line) && /My_Portfolio: 0 header note\(s\), no column/.test(line) && /Top_10_Investments: 3 row/.test(line), line);
});

test('S7 the self-test core, ES5 / ASCII, version lockstep', () => {
  const env = makeEnv(world());
  ok(env.ctx.fdcCoreOk_() === true, 'core');
  ok(!/[^\x00-\x7F]/.test(SRC), 'ASCII');
  ok(!/\b(let|const)\s|=>|`/.test(SRC), 'ES5');
  ok(/ \* Version: 1\.6\.0 \(2026-12-13\)/.test(SRC) && /var FDC_VERSION = '1\.6\.0';/.test(SRC), 'version lockstep');
  ok(SRC.indexOf(' *   1.6.0: [PICK-PLACE]') > 0 && SRC.indexOf(' *   1.5.0: [ONE-WORD]') > SRC.indexOf(' *   1.6.0: [PICK-PLACE]'), 'the new WHY block is first');
});

test('S8 (1.1.0) the today line in Top_10_Investments!A3: written when empty, kept current, never over other text', () => {
  const env = makeEnv(world(), { props: { FDC_ONE_WORD: 'off' } });   // the 1.4.0 line (1.5.0: S18)
  env.ctx.fdcTick();
  const t10 = env.book.getSheetByName('Top_10_Investments');
  eq(t10._cells.get('3:1').v, 'TODAY (Today Action Plan 2026-11-16 08:41): BUY AX.US \u00b7 SELL none. The FINAL DECISION of every seat is in the FINAL DECISION column at the right; orders come from Today_Action_Plan - this page is the engine\'s research.');
  eq(t10._cells.get('3:1').setFontWeight, 'bold');
  env.book.getSheetByName('Final_Decisions').getRange(2, 2).setValue('WATCH');   // the plan changes
  env.ctx.fdcTick();
  ok(/BUY none/.test(t10._cells.get('3:1').v), 'kept current');
  const w = world(); w.Top_10_Investments[2][0] = 'something of the page';
  const e2 = makeEnv(w); const line = e2.ctx.fdcTick();
  eq(e2.book.getSheetByName('Top_10_Investments')._cells.get('3:1').v, 'something of the page', 'never over other text');
  ok(/A3: not empty, left/.test(line), line);
  const w3 = world(); delete w3.Final_Decisions;
  const e3 = makeEnv(w3); e3.ctx.fdcTick();
  ok(!e3.book.getSheetByName('Top_10_Investments')._cells.get('3:1'), 'nothing without the decisions');
  // a written line goes when Final_Decisions is removed or renamed (Codex P2, #1003)
  env.book._s.delete('Final_Decisions');
  ok(/A3: cleared \(Final_Decisions missing\)/.test(env.ctx.fdcTick()), 'reported');
  eq(t10._cells.get('3:1').v, '', 'no old decisions left on screen');
  // the readers' landmarks stay: row 2 status, row 4 panel, the seats header
  eq(t10._cells.get('2:2').v, 'Last run 2026-11-16 08:30'); eq(t10._cells.get('4:1').v, 'CONTROL PANEL');
});

test('S9 (1.1.0) a render stopped by Google is re-run once, in its own execution, in hours', () => {
  const stuck = 'Last run 2026-11-16 08:30:00 | status: running…';   // NOW = 09:00 Riyadh: 30 min
  const mk = (status, props, busy) => { const w = world(); w.Top_10_Investments[1][1] = status; return makeEnv(w, { props: props || {}, busy }); };
  const reruns = e => e.triggers.filter(t => t.h === 'fdcRerunTop10');
  let e = mk(stuck);
  ok(/re-run of the stopped 2026-11-16 08:30:00 render started/.test(e.ctx.fdcTick()), 'due');
  eq(reruns(e).length, 1, 'one one-off trigger'); eq(reruns(e)[0].after, 60000, 'a minute on'); eq(e.props.FDC_RERUN_FOR, '2026-11-16 08:30:00');
  e.ctx.fdcTick(); eq(reruns(e).length, 1, 'never twice for the same stopped run');
  // the handler removes its trigger, then runs the refresh
  let calls = 0; e.ctx.refreshDecisionTop10 = () => { calls++; };
  eq(e.ctx.fdcRerunTop10(), 'ran'); eq(calls, 1); eq(reruns(e).length, 0, 'removed itself');
  const e0 = mk(stuck); eq(e0.ctx.fdcRerunTop10(), 'missing', 'no refresh function in the project: reported, nothing thrown');
  for (const [status, props, busy, why] of [['Last run 2026-11-16 08:50:00 | status: running…', {}, false, '10 minutes is a render still going'],
      ['Last run 2026-11-16 08:00:00 | status: ok', {}, false, 'a finished render'], [stuck, { FDC_RERUN: 'off' }, false, 'off'], [stuck, {}, true, 'a busy lock decides nothing']]) {
    const x = mk(status, props, busy); x.ctx.fdcTick(); eq(reruns(x).length, 0, why);
  }
  const c = makeEnv(world()).ctx;
  ok(!c.fdcRerunDue_({ run: 'r', minutes: 90 }, '', 6, true) && !c.fdcRerunDue_({ run: 'r', minutes: 90 }, '', 23, true) && c.fdcRerunDue_({ run: 'r', minutes: 90 }, '', 22, true), 'only 07:00-23:00 Riyadh');
  // a scheduling failure clears the reservation, so the next tick tries again (Codex P2, #1003)
  const f = mk(stuck); let fail = true; const realNew = f.ctx.ScriptApp.newTrigger;
  f.ctx.ScriptApp.newTrigger = h => { if (fail) throw new Error('quota'); return realNew(h); };
  f.ctx.fdcTick();
  ok(!('FDC_RERUN_FOR' in f.props) && reruns(f).length === 0 && f.book.toasts.some(t => /could not be scheduled \(the next tick tries again\): quota/.test(t)), 'released');
  fail = false; f.ctx.fdcTick();
  eq(reruns(f).length, 1, 'scheduled on the next tick'); eq(f.props.FDC_RERUN_FOR, '2026-11-16 08:30:00');
  // the 10-minute trigger is never touched by the re-run bookkeeping
  const t = mk(stuck); t.ctx.fdcInstallTrigger(); eq(t.triggers.filter(x => x.h === 'fdcTick').length, 1); eq(reruns(t).length, 1);
});

test('S10 (1.2.0) a SKIPPED render (16 v1.30.0 [PAINT-BUDGET]) is re-run on the next tick, once, at most 4 a Riyadh day', () => {
  const PREV = 'Last run 2026-11-16 08:10:08 | status: ok | output: EXECUTABLE';
  const skipped = PREV + ' | SKIPPED render 2026-11-16 08:55:00 (out of time: t+331.9s, paint budget 300s) - the board below is the previous render, unchanged; nothing was cleared';
  const mk = (status, props) => { const w = world(); w.Top_10_Investments[1][1] = status; return makeEnv(w, { props: props || {} }); };
  const reruns = e => e.triggers.filter(t => t.h === 'fdcRerunTop10');
  const e = mk(skipped);   // NOW = 09:00 Riyadh: 5 minutes after the skip, no 20-minute wait
  ok(/re-run of the skipped 2026-11-16 08:55:00 render started/.test(e.ctx.fdcTick()), 'due at once');
  eq(reruns(e).length, 1, 'one one-off trigger'); eq(e.props.FDC_RERUN_FOR, 'skipped 2026-11-16 08:55:00'); eq(e.props.FDC_RERUN_DAY, '2026-11-16|1', 'counted');
  e.ctx.fdcTick(); eq(reruns(e).length, 1, 'never twice for the same skipped run'); eq(e.props.FDC_RERUN_DAY, '2026-11-16|1');
  const n = mk(skipped, { FDC_RERUN_DAY: '2026-11-16|3' }); n.ctx.fdcTick(); eq(reruns(n).length, 1, 'the 4th of the day runs'); eq(n.props.FDC_RERUN_DAY, '2026-11-16|4');
  for (const [props, why] of [[{ FDC_RERUN_DAY: '2026-11-16|4' }, 'the day cap'], [{ FDC_RERUN: 'off' }, 'off'], [{ FDC_RERUN_FOR: 'skipped 2026-11-16 08:55:00' }, 'already done']]) {
    const x = mk(skipped, props); x.ctx.fdcTick(); eq(reruns(x).length, 0, why);
  }
  const y = mk(skipped, { FDC_RERUN_DAY: '2026-11-15|4' }); y.ctx.fdcTick(); eq(reruns(y).length, 1, 'yesterday\'s count does not hold today'); eq(y.props.FDC_RERUN_DAY, '2026-11-16|1');
  // the stopped-run rule counts against the same cap
  const st = mk('Last run 2026-11-16 08:30:00 | status: running\u2026', { FDC_RERUN_DAY: '2026-11-16|4' }); st.ctx.fdcTick(); eq(reruns(st).length, 0, 'cap covers stopped runs');
  // a scheduling failure is not counted
  const f = mk(skipped); f.ctx.ScriptApp.newTrigger = () => { throw new Error('quota'); }; f.ctx.fdcTick();
  ok(!('FDC_RERUN_DAY' in f.props) && !('FDC_RERUN_FOR' in f.props), 'not counted, released');
  ok(f.book.toasts.some(t => /re-run of the skipped 2026-11-16 08:55:00 render could not be scheduled/.test(t)), 'toast names the skipped run');
  const c = makeEnv(world()).ctx;
  eq(c.fdcStuck_('Last run 2026-11-16 08:44:11 | status: running\u2026 | SKIPPED render 2026-11-16 08:50:00 (x)', Date.UTC(2026, 10, 16, 6, 0)).run, 'skipped 2026-11-16 08:50:00', 'the tail wins over running');
  ok(!c.fdcRerunDue_({ run: 's', minutes: 0, skipped: true }, '', 23, true), 'still 07:00-23:00 only');
  ok(/re-runs today 1\/4/.test(e.ctx.fdcStatus()), 'fdcStatus shows the count');
});

const HR_HEAD = ['Symbol', 'Name', 'Last session', 'Stock %', 'Market %', 'Sector %', 'Driver', 'Main news (last session)', 'Next session read', 'Up after similar days', 'Why', 'After the close'];
function hread(session, head) {
  head = head || HR_HEAD;
  const row = o => head.map(h => (h in o ? o[h] : ''));
  return [['HOLDING READ - what moved each holding last session, and the read for the next one'], ['Written 2026-11-18 00:40 Riyadh'], ['How to read: ...'], ['Score: 0 of 0'], [],
    head.slice(),
    row({ Symbol: 'DDI.US', Name: 'DoubleDown', 'Last session': session || '2026-11-17', 'Stock %': '+0.06%', 'Market %': '-1.00%', 'Sector %': '-0.80%', Driver: 'NORMAL RANGE',
          'Main news (last session)': 'No company item; market -1.00%', 'Next session read': 'PINNED BY AN OFFER', 'Up after similar days': '' }),
    row({ Symbol: 'GLPI.US', Name: 'Gaming', 'Last session': session || '2026-11-17', 'Stock %': '-1.84%', 'Market %': '-1.00%', 'Sector %': '-1.50%', Driver: 'SECTOR',
          'Main news (last session)': 'No company item; real estate -1.50%', 'Next session read': 'FURTHER FALL MORE LIKELY', 'Up after similar days': '39% of 77 (any day 52%)' })];
}
const worldR = o => world(Object.assign({ Holding_Read: hread() }, o || {}));
const KEY = 'TRIM(INDIRECT("R"&ROW()&"C2",FALSE))';
const at = L => 'INDEX(Holding_Read!$' + L + ':$' + L + ',MATCH(' + KEY + ',Holding_Read!$A:$A,0))';

test('S11 (1.3.0) Portfolio_Decision: the two Holding_Read columns right of FINAL DECISION, one formula pair per holding row', () => {
  const env = makeEnv(worldR());
  const sh = env.book.getSheetByName('Portfolio_Decision');
  const before = snapshot(sh, 27);
  const line = env.ctx.fdcTick();
  ok(/Portfolio_Decision: 3 row\(s\) in column AB · read: session 2026-11-17 in columns AC-AD/.test(line), line);
  eq(sh._cells.get('5:28').v, 'FINAL DECISION · Today Action Plan 2026-11-16 08:41', 'the FINAL DECISION column is where it was');
  eq(sh._cells.get('5:29').v, 'LAST SESSION · what moved it · Holding Read, newest session 2026-11-17 · analysis, not an order');
  eq(sh._cells.get('5:30').v, 'NEXT SESSION READ · Holding Read, newest session 2026-11-17 · a count from its own history, not a forecast of size');
  eq(sh._cells.get('5:29').setBackground, '#1b2a41');
  eq(formulaRows(sh, 29).join(','), '6,7,8', 'what moved it: the three holding rows, not the sector table');
  eq(formulaRows(sh, 30).join(','), '6,7,8', 'next session read: the same rows');
  eq(sh._cells.get('6:29').f, '=IFERROR(IF(' + at('C') + '="","",' + at('C') + '&": ")&' + at('D') + '&" · "&' + at('G') + '&" — "&' + at('H') + ',"n/a — not on Holding_Read")', 'the cell starts with the session of its own row');
  eq(sh._cells.get('6:30').f, '=IFERROR(' + at('I') + '&IF(' + at('J') + '="",""," — closed up after similar days: "&' + at('J') + '),"n/a — not on Holding_Read")');
  eq(sh._cells.get('7:29').f, sh._cells.get('6:29').f, 'every row carries the same formula: it reads its own row\'s symbol');
  eq(JSON.stringify(snapshot(sh, 27)), JSON.stringify(before), 'every cell of the page itself (A:AA) is unchanged');
  eq(sh._widths[29], 430); eq(sh._widths[30], 300); eq(sh._cells.get('6:29').setFontSize, 9); ok(sh._cells.get('6:30').setWrap === true, 'wrapped');
  // Top_10_Investments holds candidates, not holdings: no Holding Read column there
  const t10 = env.book.getSheetByName('Top_10_Investments');
  ok(!colOf(t10, /^(LAST SESSION|NEXT SESSION READ)/) && formulaRows(t10, 33).length === 0 && formulaRows(t10, 34).length === 0, 'none on the Top 10');
  ok(/Top_10_Investments: 3 row\(s\) in column AF(?! · read)/.test(line), line);
  ok(!colOf(env.book.getSheetByName('My_Portfolio'), /^(LAST SESSION|NEXT SESSION READ)/) && env.book.getSheetByName('My_Portfolio').getLastColumn() === 6, 'My_Portfolio keeps its width');
});

test('S12 (1.3.0) columns by header name; session, OLD, not read; never a stale formula', () => {
  // a column added on the left of Holding_Read moves every letter; the tick follows the names
  const moved = ['Rank'].concat(HR_HEAD);
  let env = makeEnv(worldR({ Holding_Read: hread('2026-11-17', moved).map((r, i) => (i < 5 ? r : r)) }));
  env.ctx.fdcTick();
  let sh = env.book.getSheetByName('Portfolio_Decision');
  const at2 = L => 'INDEX(Holding_Read!$' + L + ':$' + L + ',MATCH(' + KEY + ',Holding_Read!$B:$B,0))';
  eq(sh._cells.get('6:29').f, '=IFERROR(IF(' + at2('D') + '="","",' + at2('D') + '&": ")&' + at2('E') + '&" · "&' + at2('H') + '&" — "&' + at2('I') + ',"n/a — not on Holding_Read")', 'one column to the right');
  // NOW is 16 Nov 09:00 Riyadh. A session 6 days back is OLD; 5 days is not (a long weekend)
  env = makeEnv(worldR({ Holding_Read: hread('2026-11-10') })); env.ctx.fdcTick();
  sh = env.book.getSheetByName('Portfolio_Decision');
  eq(sh._cells.get('5:29').v, 'LAST SESSION · what moved it · Holding Read, newest session 2026-11-10 · OLD (6 days) · analysis, not an order');
  eq(sh._cells.get('5:29').setBackground, '#b45309'); ok(/OLD \(6 days\)/.test(sh._cells.get('5:30').v), 'both headers say so');
  eq(formulaRows(sh, 29).length, 3, 'the cells still read the page: the header is the warning');
  env = makeEnv(worldR({ Holding_Read: hread('2026-11-11') })); env.ctx.fdcTick();
  ok(!/OLD/.test(env.book.getSheetByName('Portfolio_Decision')._cells.get('5:29').v), '5 days is not old');
  // a date cell instead of text (a hand edit) is read as its day
  const dated = hread(); dated[6][2] = new Date(Date.UTC(2026, 10, 12, 21, 0)); dated[7][2] = dated[6][2];   // 13 Nov 00:00 Riyadh
  env = makeEnv(worldR({ Holding_Read: dated })); env.ctx.fdcTick();
  ok(/session 2026-11-13 /.test(env.book.getSheetByName('Portfolio_Decision')._cells.get('5:29').v), env.book.getSheetByName('Portfolio_Decision')._cells.get('5:29').v);
  // a holding without a session (a fixed-income holding sorts first; a name with too little history) never hides the
  // others: the header takes the newest session of any row (Codex P2 on #1024)
  const undated = hread(); undated.splice(6, 0, HR_HEAD.map(h => ({ Symbol: '5023.SR', Name: 'Sukuk', Driver: 'n/a', 'Main news (last session)': 'Fixed income: no session read', 'Next session read': 'NO EDGE' }[h] || '')));
  undated[8][2] = '2026-11-16';   // the last row closed a day earlier (another market)
  env = makeEnv(worldR({ Holding_Read: undated }));
  ok(/read: session 2026-11-17 in columns AC-AD/.test(env.ctx.fdcTick()), 'the newest dated row, not the first row');
  sh = env.book.getSheetByName('Portfolio_Decision');
  ok(/newest session 2026-11-17 /.test(sh._cells.get('5:29').v), sh._cells.get('5:29').v);
  eq(formulaRows(sh, 29).join(',') + ';' + formulaRows(sh, 30).join(','), '6,7,8;6,7,8', 'every holding row keeps its formulas');
  eq(env.ctx.fdcReadFromValues_(undated).session, '2026-11-17');
  // no row carries a session at all: still shown, and the header says so instead of a date
  const none = hread().map((r, i) => (i > 5 ? r.map((v, j) => (j === 2 ? '' : v)) : r));
  env = makeEnv(worldR({ Holding_Read: none }));
  ok(/read: session \(none\) in columns AC-AD/.test(env.ctx.fdcTick()), 'no date to name');
  sh = env.book.getSheetByName('Portfolio_Decision');
  eq(sh._cells.get('5:29').v, 'LAST SESSION · what moved it · Holding Read, no dated session · analysis, not an order');
  eq(formulaRows(sh, 29).length, 3, 'the cells are still written'); eq(sh._cells.get('5:29').setBackground, '#1b2a41');
  // no tab: headers say so, no formula is written, and formulas of an earlier tick are removed
  env = makeEnv(worldR()); env.ctx.fdcTick();
  sh = env.book.getSheetByName('Portfolio_Decision');
  eq(formulaRows(sh, 29).length, 3);
  env.book._s.delete('Holding_Read');
  const line = env.ctx.fdcTick();
  ok(/Portfolio_Decision: 3 row\(s\) in column AB · read: headers only \(tab missing or empty\)/.test(line), line);
  eq(sh._cells.get('5:29').v, 'LAST SESSION · what moved it · Holding_Read not read (tab missing or empty)');
  eq(sh._cells.get('5:30').v, 'NEXT SESSION READ · Holding_Read not read (tab missing or empty)');
  eq(formulaRows(sh, 29).length + formulaRows(sh, 30).length, 0, 'no formula pointing at a missing tab');
  eq(formulaRows(sh, 28).join(','), '6,7,8', 'the FINAL DECISION column is not affected');
  // a page without the read table, or with no holding rows
  for (const [grid, why] of [[[['HOLDING READ'], ['Symbol', 'Name']], 'no read table on the page'], [hread().slice(0, 6), 'no holding rows']]) {
    const e = makeEnv(worldR({ Holding_Read: grid }));
    ok(e.ctx.fdcTick().indexOf('read: headers only (' + why + ')') > 0, why);
    eq(formulaRows(e.book.getSheetByName('Portfolio_Decision'), 29).length, 0, why);
  }
  // pure: the day count is in Riyadh calendar days
  const c = makeEnv(worldR()).ctx;
  eq(c.fdcSessionAgeD_('2026-11-17', Date.UTC(2026, 10, 17, 21, 30)), 1, '00:30 Riyadh on the 18th');
  eq(c.fdcSessionAgeD_('2026-11-17', Date.UTC(2026, 10, 17, 20, 30)), 0, '23:30 Riyadh on the 17th');
  eq(c.fdcSessionAgeD_('17 Nov', 0), null);
});

test('S13 (1.3.0) a second tick reuses the columns; colours; a header left elsewhere is cleared; rebuild; rollback', () => {
  const env = makeEnv(worldR());
  const sh = env.book.getSheetByName('Portfolio_Decision');
  const other = { spec: { text: 'theirs' }, getRanges: () => [sh.getRange(6, 1, 3, 1)] };
  sh.setConditionalFormatRules([other]);
  env.ctx.fdcTick(); env.ctx.fdcTick();
  const heads = []; for (const [k, x] of sh._cells) if (typeof x.v === 'string' && /^(FINAL DECISION|LAST SESSION|NEXT SESSION READ)/.test(x.v)) heads.push(k);
  eq(heads.sort().join(','), '5:28,5:29,5:30', 'one header each after two ticks');
  const rules = sh._rules();
  eq(rules.length, 1 + 6 + 11, 'the page\'s own rule, six for FINAL DECISION, eleven for the read');
  ok(rules[0] === other, 'the page\'s rule kept first');
  eq(rules.slice(7).map(r => r.spec.text).join('|'), 'REBOUND MORE LIKELY|RISE MORE LIKELY|UP MORE LIKELY|FURTHER FALL MORE LIKELY|PULLBACK MORE LIKELY|DOWN MORE LIKELY|PINNED BY AN OFFER|EARNINGS DUE|NO EDGE|NOT ENOUGH HISTORY|n/a');
  ok(rules.slice(7).every(r => r.spec.ranges[0].getColumn() === 30 && r.spec.ranges[0].getRow() === 6 && r.spec.ranges[0].getNumRows() === 3), 'on the NEXT SESSION READ cells only');
  ok(rules.slice(1, 7).every(r => r.spec.ranges[0].getColumn() === 28), 'the FINAL DECISION rules stay on their column');
  // a Holding Read header left further right by another layout is cleared, with its cells
  sh.insertColumnsAfter(sh.getMaxColumns(), 6);
  sh.getRange(5, 33).setValue('NEXT SESSION READ · old place'); sh.getRange(6, 33).setValue('stale text');
  env.ctx.fdcTick();
  ok(!sh._cells.get('5:33') && !sh._cells.get('6:33'), 'cleared');
  eq(sh._cells.get('5:28').v.indexOf('FINAL DECISION'), 0, 'our own headers never push FINAL DECISION to the right');
  // a rebuilt page (cleared by its own script) gets all three columns back in the same place
  sh.getRange(1, 1, 40, 34).clear();
  pd().forEach((row, i) => row.forEach((v, j) => { if (v !== '') sh.getRange(i + 1, j + 1).setValue(v); }));
  env.ctx.fdcTick();
  eq(formulaRows(sh, 28).join(',') + ';' + formulaRows(sh, 29).join(',') + ';' + formulaRows(sh, 30).join(','), '6,7,8;6,7,8;6,7,8', 'back after a rebuild');
  // a page rebuilt with only the read headers left behind: FINAL DECISION goes back to its own column
  const e2 = makeEnv(worldR()); e2.ctx.fdcTick();
  const s2 = e2.book.getSheetByName('Portfolio_Decision');
  s2.getRange(5, 28, 4, 1).clear();
  e2.ctx.fdcTick();
  eq(colOf(s2, /^FINAL DECISION/).join(':'), '5:28'); eq(colOf(s2, /^LAST SESSION/).join(':'), '5:29');
  // rollback
  eq(env.ctx.fdcRemoveColumn()[1], 'Portfolio_Decision: removed from column AB and 2 Holding Read column(s) and 2 trial column(s)');
  eq(formulaRows(sh, 29).length + formulaRows(sh, 30).length + formulaRows(sh, 28).length, 0, 'all three gone');
  // a holding table with no rows: headers only
  const w = worldR(); w.Portfolio_Decision = [['MY PORTFOLIO - DECISION'], [''], PD_HEAD, [''], ['SECTOR SUMMARY']].map(r => pad(r, 26));
  const e3 = makeEnv(w);
  ok(/Portfolio_Decision: header only \(no rows\) · read: headers only \(no rows\)/.test(e3.ctx.fdcTick()), 'no rows');
});

const TL_HEAD = ['Symbol', 'Final decision', 'C-2 trial', 'News trial', 'Call day', 'News week', 'News until', 'Sector'];
function tlabels(callDay, head, until) {
  head = head || TL_HEAD;
  const row = o => head.map(h => (h in o ? o[h] : ''));
  const day = callDay === undefined ? '2026-11-16' : callDay, upto = until === undefined ? '2026-11-22' : until;
  return [['TRIAL LABELS - what the two open trials would do with each stock. OBSERVE ONLY: not a decision, not an order.'], ['Built 2026-11-16 08:05 Riyadh'],
    ['C-2 ...'], ['NEWS ...'], [], head.slice(),
    row({ Symbol: 'AX.US', 'Final decision': 'BUY', 'C-2 trial': 'KEEPS (all horizons) - analyst upside +20.0%, 1st of 4 eligible US calls, top 2 kept',
          'News trial': 'AVOIDED - Financials: political events AVOIDED, events + news themes AVOIDED', 'Call day': day, 'News week': '2026-11-09', 'News until': upto, Sector: 'Financials' }),
    row({ Symbol: 'DDI.US', 'Final decision': 'HOLD', 'C-2 trial': 'NO BUY CALL - none on 16 Nov; C-2 judges buy calls only',
          'News trial': 'FAVOURED - Communication Services: political events FAVOURED', 'Call day': day, 'News week': '2026-11-09', 'News until': upto, Sector: 'Communication Services' })];
}
const worldT = o => worldR(Object.assign({ Trial_Labels: tlabels() }, o || {}));
const atT = (L, S) => 'INDEX(Trial_Labels!$' + L + ':$' + L + ',MATCH(TRIM(INDIRECT("R"&ROW()&"C2",FALSE)),Trial_Labels!$' + (S || 'A') + ':$' + (S || 'A') + ',0))';

test('S14 (1.4.0) the two Trial_Labels columns: Top 10 right of FINAL DECISION, Portfolio_Decision right of the Holding Read', () => {
  const env = makeEnv(worldT());
  const t10 = env.book.getSheetByName('Top_10_Investments'), pdS = env.book.getSheetByName('Portfolio_Decision');
  const b10 = snapshot(t10, 30), bpd = snapshot(pdS, 27);
  const line = env.ctx.fdcTick();
  ok(/Top_10_Investments: 3 row\(s\) in column AF · trials: calls of 2026-11-16 in columns AG-AH/.test(line), line);
  ok(/Portfolio_Decision: 3 row\(s\) in column AB · read: session 2026-11-17 in columns AC-AD · trials: calls of 2026-11-16 in columns AE-AF/.test(line), line);
  const HC2 = 'C-2 TRIAL · buy calls of 2026-11-16 · observe only, not a decision or an order';
  const HNW = 'NEWS TRIAL · news week of 2026-11-09 · observe only, not a decision or an order';
  eq(t10._cells.get('19:33').v, HC2); eq(t10._cells.get('19:34').v, HNW);
  eq(pdS._cells.get('5:31').v, HC2); eq(pdS._cells.get('5:32').v, HNW);
  eq(t10._cells.get('19:33').setBackground, '#4527a0', 'violet: never the decision colours');
  eq(formulaRows(t10, 33).join(',') + ';' + formulaRows(t10, 34).join(','), '20,21,22;20,21,22', 'the three seat rows');
  eq(formulaRows(pdS, 31).join(',') + ';' + formulaRows(pdS, 32).join(','), '6,7,8;6,7,8', 'the three holding rows, not the sector table');
  eq(t10._cells.get('20:33').f, '=IFERROR(' + atT('C') + '&"","n/a — not on Trial_Labels")');
  eq(t10._cells.get('20:34').f, '=IFERROR(' + atT('D') + '&"","n/a — not on Trial_Labels")');
  eq(t10._cells.get('21:33').f, t10._cells.get('20:33').f, 'every row carries the same formula: it reads its own row\'s symbol');
  eq(pdS._cells.get('6:31').f, t10._cells.get('20:33').f, 'both pages: Symbol in column B');
  eq(JSON.stringify(snapshot(t10, 30)) === JSON.stringify(b10) || (() => { const a = snapshot(t10, 30); delete a['3:1']; const b = Object.assign({}, b10); delete b['3:1'];
    if (a['18:1']) a['18:1'] = JSON.stringify({ v: t10._cells.get('18:1').v });   // 1.5.0: a note on the feed line, its value unchanged (S19)
    return JSON.stringify(a) === JSON.stringify(b); })(), true, 'Top 10: the page itself is unchanged');
  eq(JSON.stringify(snapshot(pdS, 27)), JSON.stringify(bpd), 'Portfolio_Decision: A:AA unchanged');
  eq(colOf(t10, /^FINAL DECISION/).join(':'), '19:32', 'FINAL DECISION stays in AF');
  eq(colOf(pdS, /^FINAL DECISION/).join(':') + ' ' + colOf(pdS, /^LAST SESSION/).join(':'), '5:28 5:29', 'and the Holding Read where they were');
  eq(t10._widths[33], 340); eq(t10._widths[34], 380); eq(t10._cells.get('20:33').setFontSize, 9); ok(t10._cells.get('20:34').setWrap === true, 'wrapped');
  const mpS = env.book.getSheetByName('My_Portfolio');
  ok(!colOf(mpS, /^(C-2 TRIAL|NEWS TRIAL)/) && mpS.getLastColumn() === 6, 'My_Portfolio keeps its width');
});

test('S15 (1.4.0) by header name; call day and news week; OLD; not read; never a stale formula', () => {
  // a column added on the left of Trial_Labels moves every letter; the tick follows the names
  let env = makeEnv(worldT({ Trial_Labels: tlabels('2026-11-16', ['Rank'].concat(TL_HEAD)) }));
  env.ctx.fdcTick();
  let t10 = env.book.getSheetByName('Top_10_Investments');
  eq(t10._cells.get('20:33').f, '=IFERROR(' + atT('D', 'B') + '&"","n/a — not on Trial_Labels")', 'one column to the right');
  // NOW is 16 Nov 09:00 Riyadh: calls of 12 Nov are 4 days old (OLD), of 13 Nov 3 days (not)
  env = makeEnv(worldT({ Trial_Labels: tlabels('2026-11-12') })); env.ctx.fdcTick();
  t10 = env.book.getSheetByName('Top_10_Investments');
  eq(t10._cells.get('19:33').v, 'C-2 TRIAL · buy calls of 2026-11-12 · OLD (4 days) · observe only, not a decision or an order');
  eq(t10._cells.get('19:33').setBackground, '#b45309'); eq(formulaRows(t10, 33).length, 3, 'the cells still read the tab: the header is the warning');
  env = makeEnv(worldT({ Trial_Labels: tlabels('2026-11-13') })); env.ctx.fdcTick();
  ok(!/OLD/.test(env.book.getSheetByName('Top_10_Investments')._cells.get('19:33').v), '3 days is not old');
  // a date cell instead of text is read as its day; the newest call day of any row is shown
  const dated = tlabels(); dated[6][4] = new Date(Date.UTC(2026, 10, 14, 21, 0)); dated[7][4] = '2026-11-14';   // 15 Nov 00:00 Riyadh
  env = makeEnv(worldT({ Trial_Labels: dated })); env.ctx.fdcTick();
  ok(/buy calls of 2026-11-15 /.test(env.book.getSheetByName('Top_10_Investments')._cells.get('19:33').v), 'a Date cell');
  // no call day and no news week on the tab
  const blank = tlabels(''); blank[6][5] = ''; blank[7][5] = '';
  env = makeEnv(worldT({ Trial_Labels: blank })); env.ctx.fdcTick();
  t10 = env.book.getSheetByName('Top_10_Investments');
  eq(t10._cells.get('19:33').v, 'C-2 TRIAL · no call day · observe only, not a decision or an order');
  eq(t10._cells.get('19:34').v, 'NEWS TRIAL · no news tilt in force · observe only, not a decision or an order');
  // no tab: headers say so, no formula, and formulas of an earlier tick are removed
  env = makeEnv(worldT()); env.ctx.fdcTick();
  t10 = env.book.getSheetByName('Top_10_Investments');
  eq(formulaRows(t10, 33).length, 3);
  env.book._s.delete('Trial_Labels');
  const line = env.ctx.fdcTick();
  ok(/Top_10_Investments: 3 row\(s\) in column AF · trials: headers only \(tab missing or empty\)/.test(line), line);
  eq(t10._cells.get('19:33').v, 'C-2 TRIAL · Trial_Labels not read (tab missing or empty)');
  eq(t10._cells.get('19:34').v, 'NEWS TRIAL · Trial_Labels not read (tab missing or empty)');
  eq(formulaRows(t10, 33).length + formulaRows(t10, 34).length, 0, 'no formula pointing at a missing tab');
  eq(formulaRows(t10, 32).join(','), '20,21,22', 'the FINAL DECISION column is not affected');
  // a tab without the label table, or with no stock rows
  for (const [grid, why] of [[[['TRIAL LABELS'], ['Symbol', 'C-2 trial']], 'no label table on the tab'], [tlabels().slice(0, 6), 'no stock rows']]) {
    const e = makeEnv(worldT({ Trial_Labels: grid }));
    ok(e.ctx.fdcTick().indexOf('trials: headers only (' + why + ')') > 0, why);
    eq(formulaRows(e.book.getSheetByName('Portfolio_Decision'), 31).length, 0, why);
  }
  // pure: the newest call day and news week over the rows; a label cell is never read as a symbol
  const c = makeEnv(worldT()).ctx;
  const two = tlabels(); two[7][4] = '2026-11-17'; two[6][5] = '2026-11-02';
  const r = c.fdcTrialsFromValues_(two);
  eq(r.callDay + ' ' + r.newsWeek, '2026-11-17 2026-11-09');
  const lab = tlabels(); lab.push(['No stock could be read from Final_Decisions', '', '', '', '2026-11-20', '', '']);
  eq(c.fdcTrialsFromValues_(lab).callDay, '2026-11-16', 'a sentence in the Symbol column is not a stock');
});

test('S16 (1.4.0) colours of their own; a second tick reuses the columns; a header left elsewhere; rebuild; rollback', () => {
  const env = makeEnv(worldT());
  const sh = env.book.getSheetByName('Top_10_Investments');
  const other = { spec: { text: 'theirs' }, getRanges: () => [sh.getRange(20, 11, 3, 1)] };
  sh.setConditionalFormatRules([other]);
  env.ctx.fdcTick(); env.ctx.fdcTick();
  const heads = []; for (const [k, x] of sh._cells) if (typeof x.v === 'string' && /^(FINAL DECISION|C-2 TRIAL|NEWS TRIAL)/.test(x.v)) heads.push(k);
  eq(heads.sort().join(','), '19:32,19:33,19:34', 'one header each after two ticks');
  const rules = sh._rules();
  eq(rules.length, 1 + 6 + 5 + 7 + 4, 'the page\'s rule, six for FINAL DECISION, five for C-2, seven for the news, four of 1.5.0');
  ok(rules[0] === other, 'the page\'s rule kept first');
  eq(rules.slice(7, 12).map(r => r.spec.text).join('|'), 'KEEPS|PARTLY|DROPS|NO |n/a');
  eq(rules.slice(12, 19).map(r => r.spec.text).join('|'), 'FAVOURED|AVOIDED|MIXED|NEUTRAL|NO |EXPIRED|n/a');
  ok(rules.slice(7, 12).every(r => r.spec.ranges[0].getColumn() === 33 && r.spec.ranges[0].getRow() === 20 && r.spec.ranges[0].getNumRows() === 3), 'C-2 rules on the C-2 cells');
  ok(rules.slice(12, 19).every(r => r.spec.ranges[0].getColumn() === 34), 'news rules on the news cells');
  ok(rules.slice(19).every(r => /fdc-one-word/.test(r.spec.formula)), '1.5.0: its four rules last');
  ok(!rules.slice(7, 19).some(r => /^#(e6f4ea|fdecea)$/.test(r.spec.bg)), 'never the BUY green or the SELL red');
  // Portfolio_Decision: FINAL DECISION, the read and the trials, each with their own rules
  const pdS = env.book.getSheetByName('Portfolio_Decision');
  eq(pdS._rules().length, 6 + 11 + 5 + 7);
  // a trial header left further right by another layout is cleared, with its cells
  sh.insertColumnsAfter(sh.getMaxColumns(), 6);
  sh.getRange(19, 37).setValue('NEWS TRIAL · old place'); sh.getRange(20, 37).setValue('stale text');
  env.ctx.fdcTick();
  ok(!sh._cells.get('19:37') && !sh._cells.get('20:37'), 'cleared');
  eq(colOf(sh, /^FINAL DECISION/).join(':'), '19:32', 'our own headers never push FINAL DECISION to the right');
  // a rebuilt page (cleared by its own script) gets the columns back in the same place
  sh.getRange(1, 1, 40, 36).clear();
  top10().forEach((row, i) => row.forEach((v, j) => { if (v !== '') sh.getRange(i + 1, j + 1).setValue(v); }));
  env.ctx.fdcTick();
  eq(formulaRows(sh, 32).join(',') + ';' + formulaRows(sh, 33).join(',') + ';' + formulaRows(sh, 34).join(','), '20,21,22;20,21,22;20,21,22', 'back after a rebuild');
  // rollback
  const out = env.ctx.fdcRemoveColumn();
  eq(out[0], 'Top_10_Investments: removed from column AF and 2 trial column(s)');
  eq(out[1], 'Portfolio_Decision: removed from column AB and 2 Holding Read column(s) and 2 trial column(s)');
  eq(formulaRows(sh, 33).length + formulaRows(sh, 34).length + formulaRows(pdS, 31).length + formulaRows(pdS, 32).length, 0, 'all gone');
  ok(!colOf(sh, /^(C-2 TRIAL|NEWS TRIAL)/) && !colOf(pdS, /^(C-2 TRIAL|NEWS TRIAL)/), 'headers gone');
  // only trial headers left (FINAL DECISION removed by hand): the rollback still takes them
  const e2 = makeEnv(worldT()); e2.ctx.fdcTick();
  const s2 = e2.book.getSheetByName('Top_10_Investments');
  s2.getRange(19, 32, 4, 1).clear();
  eq(e2.ctx.fdcRemoveColumn()[0], 'Top_10_Investments: no column (2 trial column(s) removed)');
  ok(!colOf(s2, /^(C-2 TRIAL|NEWS TRIAL)/), 'gone');
});

test('S17 (1.4.0, Codex P2 on #1036) news labels past the end of their window say EXPIRED; C-2 untouched', () => {
  // NOW is 16 Nov 09:00 Riyadh. A window that ended on the 15th has expired; one ending today has not
  let env = makeEnv(worldT({ Trial_Labels: tlabels('2026-11-16', undefined, '2026-11-15') }));
  const line = env.ctx.fdcTick();
  ok(/trials: calls of 2026-11-16, news EXPIRED in columns AG-AH/.test(line), line);
  const t10 = env.book.getSheetByName('Top_10_Investments');
  eq(t10._cells.get('19:34').v, 'NEWS TRIAL · news week of 2026-11-09 · EXPIRED (its window ended 2026-11-15; Trial_Labels not rebuilt since) · observe only, not a decision or an order');
  eq(t10._cells.get('19:34').setBackground, '#b45309', 'the news header is amber');
  eq(t10._cells.get('19:33').setBackground, '#4527a0', 'the C-2 header is not');
  eq(t10._cells.get('20:34').f, '="EXPIRED — the news window ended 2026-11-15; Trial_Labels has not been rebuilt since"', 'no old tilt is shown');
  eq(formulaRows(t10, 34).join(','), '20,21,22', 'on every seat row');
  eq(t10._cells.get('20:33').f, '=IFERROR(' + atT('C') + '&"","n/a — not on Trial_Labels")', 'the C-2 cells read the tab as before');
  const pdS = env.book.getSheetByName('Portfolio_Decision');
  ok(/^="EXPIRED/.test(pdS._cells.get('6:32').f), 'Portfolio_Decision too');
  ok(pdS._rules().some(r => r.spec.text === 'EXPIRED' && r.spec.ranges[0].getColumn() === 32), 'grey, by its own rule');
  // the tab rebuilt with the next window: the labels come back on the next tick
  env.book._s.set('Trial_Labels', makeSheet('Trial_Labels', tlabels('2026-11-16', undefined, '2026-11-22')));
  env.ctx.fdcTick();
  eq(t10._cells.get('20:34').f, '=IFERROR(' + atT('D') + '&"","n/a — not on Trial_Labels")');
  ok(!/EXPIRED/.test(t10._cells.get('19:34').v), 'header current again');
  // the last day of the window is still inside it; no window at all is never 'expired'
  env = makeEnv(worldT({ Trial_Labels: tlabels('2026-11-16', undefined, '2026-11-16') })); env.ctx.fdcTick();
  ok(!/EXPIRED/.test(env.book.getSheetByName('Top_10_Investments')._cells.get('19:34').v), 'today is the last day');
  env = makeEnv(worldT({ Trial_Labels: tlabels('2026-11-16', undefined, '') })); env.ctx.fdcTick();
  ok(!/EXPIRED/.test(env.book.getSheetByName('Top_10_Investments')._cells.get('19:34').v), 'no window, nothing to expire');
  const c = env.ctx;
  ok(!c.fdcNewsExpired_({ ok: false, newsUntil: '2026-11-01' }, Date.UTC(2026, 10, 16, 6, 0)), 'an unread tab is not called expired');
  ok(c.fdcNewsExpired_({ ok: true, newsUntil: '2026-11-15' }, Date.UTC(2026, 10, 15, 21, 0)), '00:00 Riyadh on the 16th');
  ok(!c.fdcNewsExpired_({ ok: true, newsUntil: '2026-11-15' }, Date.UTC(2026, 10, 15, 20, 59)), '23:59 Riyadh on the 15th');
});

// ----------------------------------------------------------------------------- 1.5.0 [ONE-WORD]
function mainPage(rows) {   // the live layout: panel, KPIs at rows 14-16, the feed line at row 18, the seats from row 19
  const g = [['TOP 10 INVESTMENTS — DECISION'], ['Status:', 'Last run 2026-11-29 14:13:00 | status: ok | output: HELD'], [''], ['CONTROL PANEL'], ['Cash Available (SAR)', 30688]];
  while (g.length < 13) g.push(['']);
  g.push(['KPIs']);
  g.push(['Entered cash (SAR)', 'Exp. Gain TP1 (SAR)', 'Selected', 'Blended Reliability', 'Blended R/R (TP2)', 'Scanned', 'Passed']);
  g.push([22610, '—', '0 exec + 5 fast-track suspended + 4 grace / 10', '', '', 9727, 10]);
  g.push(['']);
  g.push(['ℹ FEED ACTIONABLE — HELD (verdict age 468m) — SELECTED — 0 EXECUTABLE TICKETS + 5 FAST-TRACK (SIZING SUSPENDED) + 4 GRACE-HELD (NO PLAN TODAY)']);
  g.push(T10_HEAD);
  (rows || [['BBB.US', 0, 0], ['CCC.US', 0, 0], ['DDD.US', 0, 0]]).forEach((s, i) => g.push(pad([i + 1, s[0], 'Name ' + i, 'NYSE', 'Ind', 'USD', 3.75, 40, 150, '', s[1], s[2]], 30)));
  g.push(['']); g.push(['ALL QUALIFIED — INVEST opportunity set (3)']);
  return g.map(r => pad(r, 30));
}
function finalsOW(rows, at) {
  const head = ['Symbol', 'Decision', 'Do today', 'Qty', 'Limit', 'Stop', 'Cost SAR', 'Why', 'Rule of record', 'Other', 'Analysis differs on', 'Decided At (Riyadh)', 'Version'];
  const todo = r => r[5] !== undefined ? r[5] : r[1] === 'BUY' ? 'Buy ' + r[2] + ' shares with a limit between ' + String(r[3]).replace(' - ', ' and ') + '; place the stop at ' + r[4].toFixed(2) + '.'
    : r[1] === 'SELL' ? 'Sell all ' + r[2] + '.' : 'Hold.';   // today_action_plan.py's own wording
  return [head].concat(rows.map(r => [r[0], r[1], todo(r), r[2] || '', r[3] || '', r[4] || '', '', '', 'Daily Plan', '', 'none', at || '2026-11-29 14:42', '1.9.0']));
}
const OW_NOW = Date.UTC(2026, 10, 29, 11, 50);   // 14:50 Riyadh
function envOW(o, opts) {
  const w = Object.assign({ Top_10_Investments: mainPage(), Portfolio_Decision: pd(), My_Portfolio: mp(),
    Final_Decisions: finalsOW([['BBB.US', 'BUY', 99, '28.01 - 29.17', 26.5696], ['CCC.US', 'BUY', 71, '38.88 - 40.48', 36.8736], ['DDD.US', 'WATCH']]) }, o || {});
  const env = makeEnv(w, opts);
  env.ctx.Date = class extends Date { constructor(...a) { if (a.length === 0) super(OW_NOW); else super(...a); } static now() { return OW_NOW; } };
  vm.runInContext('Date = this.Date;', env.ctx);
  return env;
}

test('S18 (1.5.0) row 3 names each order in the plan\'s own words (its Do today); off is the 1.4.0 line', () => {
  let env = envOW();
  const line = env.ctx.fdcTick();
  const a3 = env.book.getSheetByName('Top_10_Investments')._cells.get('3:1');
  eq(a3.v, 'TODAY (Today Action Plan 2026-11-29 14:42): BUY BBB.US - Buy 99 shares with a limit between 28.01 and 29.17; place the stop at 26.57 | ' +
    'CCC.US - Buy 71 shares with a limit between 38.88 and 40.48; place the stop at 36.87 · SELL none. ' +
    'These are today\'s orders (Today_Action_Plan). The feed line, the KPIs and Ticket SAR / Shares below are the engine\'s research sizing and do not change them; ' +
    'each seat\'s decision is in the FINAL DECISION column at the right.');
  eq(a3.setBackground, '#e6f4ea'); eq(a3.setFontColor, '#2e7d32'); ok(/A3: today line \(2 buy, 0 sell\)/.test(line), line);
  ok(!/FEED|SELECTED|EXECUTABLE TICKET/.test(a3.v), 'never the words the readers look for in the feed line');
  env = envOW({ Final_Decisions: finalsOW([['DDD.US', 'WATCH'], ['EEE.US', 'SELL', 5]]) });
  env.ctx.fdcTick();
  const s3 = env.book.getSheetByName('Top_10_Investments')._cells.get('3:1');
  ok(/: BUY none · SELL EEE\.US - Sell all 5\. These are today's orders/.test(s3.v), s3.v); eq(s3.setBackground, '#fdecea');
  // Codex P1 on #1121: a TAKE PROFIT row carries the whole position in Qty; the line says what the plan says - half
  env = envOW({ Final_Decisions: finalsOW([['EEE.US', 'SELL', 10, '', 80, 'Sell half (5 shares); keep a stop at 80.00 on the rest.']]) });
  env.ctx.fdcTick();
  const h3 = env.book.getSheetByName('Top_10_Investments')._cells.get('3:1').v;
  ok(/: BUY none · SELL EEE\.US - Sell half \(5 shares\); keep a stop at 80\.00 on the rest\. These are today's orders/.test(h3), h3);
  ok(!/EEE\.US 10/.test(h3), 'never the whole position as the order');
  // a buy already working at the broker asks for nothing new
  env = envOW({ Final_Decisions: finalsOW([['BBB.US', 'BUY', 99, '28.01 - 29.17', 26.5696, 'The buy order is working at IBKR (99 shares); nothing new to place.']]) });
  env.ctx.fdcTick();
  ok(/: BUY BBB\.US - The buy order is working at IBKR \(99 shares\); nothing new to place · SELL none\./.test(env.book.getSheetByName('Top_10_Investments')._cells.get('3:1').v), 'working order');
  env = envOW({ Final_Decisions: finalsOW([['DDD.US', 'WATCH']]) });
  env.ctx.fdcTick();
  const n3 = env.book.getSheetByName('Top_10_Investments')._cells.get('3:1');
  ok(/: BUY none · SELL none\. No new order today; the board below is the engine's research\.$/.test(n3.v), n3.v); eq(n3.setBackground, '#eef1f5');
  env = envOW({}, { props: { FDC_ONE_WORD: 'off' } });
  env.ctx.fdcTick();
  ok(/: BUY BBB\.US, CCC\.US · SELL none\. The FINAL DECISION of every seat/.test(env.book.getSheetByName('Top_10_Investments')._cells.get('3:1').v), 'off: 1.4.0');
});

test('S19 (1.5.0) engine and plan differ: the feed line and the KPI cell marked engine research; agree: unmarked', () => {
  const env = envOW();
  const sh = env.book.getSheetByName('Top_10_Investments');
  const before = snapshot(sh, 30);
  const line = env.ctx.fdcTick();
  ok(/one word: plan BUY 2, engine 0 sized - the feed line and KPI marked engine research/.test(line), line);
  const feed = sh._cells.get('18:1'), kpi = sh._cells.get('16:3');
  eq(feed.note, 'ENGINE RESEARCH, NOT TODAY\'S ORDERS - the engine\'s own feed and sizing (it sizes no ticket). Today\'s orders come from Today_Action_Plan (2026-11-29 14:42): BUY BBB.US, CCC.US. Row 3 and the FINAL DECISION column carry them with their shares, limit and stop.');
  eq(kpi.note, feed.note);
  const grey = sh._rules().filter(r => r.spec.formula === '=LEN("fdc-one-word")>0');
  eq(grey.length, 1); eq(grey[0].spec.fg, '#6b7785'); eq(grey[0].spec.italic, true); eq(grey[0].spec.bg, '#f1f3f4');
  eq(grey[0].spec.ranges.map(r => [r.getRow(), r.getColumn(), r.getNumRows(), r.getNumColumns()].join(':')).join('|'), '18:1:1:30|16:3:1:1', 'the feed line across the seats table, and the KPI cell');
  const after = snapshot(sh, 30); delete after['3:1'];
  for (const k of ['16:3', '18:1']) after[k] = JSON.stringify({ v: sh._cells.get(k).v });
  eq(JSON.stringify(after), JSON.stringify(before), 'no value or formula of the page changes');
  // the engine sizes the plan's two buys: they agree, the rule and the notes go
  sh.getRange(20, 11).setValue(10828); sh.getRange(20, 12).setValue(99); sh.getRange(21, 11).setValue(10778); sh.getRange(21, 12).setValue(71);
  const l2 = env.ctx.fdcTick();
  ok(/plan BUY 2, engine 2 sized - they agree/.test(l2), l2);
  ok(!sh._cells.get('18:1').note && !sh._cells.get('16:3').note, 'notes gone');
  eq(sh._rules().filter(r => r.spec.formula === '=LEN("fdc-one-word")>0').length, 0, 'grey rule gone');
  // a note somebody else wrote on the feed line is never taken off
  sh.getRange(18, 1).setNote('the owner\'s own note');
  env.ctx.fdcTick();
  eq(sh._cells.get('18:1').note, 'the owner\'s own note');
});

test('S20 (1.5.0) the seats: decision colours from Final_Decisions, one set of rules per tick', () => {
  const env = envOW();
  const sh = env.book.getSheetByName('Top_10_Investments');
  const theirs = { spec: { text: 'theirs' }, getRanges: () => [sh.getRange(20, 3, 3, 1)] };
  sh.setConditionalFormatRules([theirs]);
  env.ctx.fdcTick(); env.ctx.fdcTick(); env.ctx.fdcTick();
  const mine = sh._rules().filter(r => /fdc-one-word/.test(r.spec.formula || ''));
  eq(mine.length, 4, 'grey + sell + buy + unsized, once');
  ok(sh._rules()[0] === theirs, 'the page\'s own rule kept');
  const by = f => mine.filter(r => r.spec.formula.indexOf(f) > 0)[0];
  const buy = by('="BUY")'), sell = by('="SELL")'), uns = by('=0)');
  eq(buy.spec.formula, '=AND(LEN("fdc-one-word")>0,IFERROR(VLOOKUP(TRIM($B20),INDIRECT("Final_Decisions!$A:$B"),2,FALSE),"")="BUY")');
  eq(buy.spec.bg, '#e6f4ea'); eq(buy.spec.bold, true); eq(sell.spec.bg, '#fdecea');
  eq(buy.spec.ranges.map(r => [r.getRow(), r.getColumn(), r.getNumRows(), r.getNumColumns()].join(':')).join('|'), '20:1:3:2', 'Rank and Symbol of the seat rows');
  eq(uns.spec.formula, '=AND(LEN("fdc-one-word")>0,IFERROR(VLOOKUP(TRIM($B20),INDIRECT("Final_Decisions!$A:$B"),2,FALSE),"")="BUY",N($K20)*N($L20)=0)');
  eq(uns.spec.ranges.map(r => [r.getRow(), r.getColumn(), r.getNumRows(), r.getNumColumns()].join(':')).join('|'), '20:11:3:2', 'Ticket SAR and Shares');
  eq(uns.spec.italic, true); eq(uns.spec.fg, '#6b7785');
  // the FINAL DECISION column keeps its own six rules
  eq(sh._rules().filter(r => r.spec.text && r.spec.text !== 'theirs').length, 6);
});

test('S21 (1.5.0) OLD decisions mark nothing; off and the rollback take this file\'s rules and notes off', () => {
  let env = envOW({ Final_Decisions: finalsOW([['BBB.US', 'BUY', 99, '28.01 - 29.17', 26.57]], '2026-11-29 05:00') });
  let line = env.ctx.fdcTick();
  let sh = env.book.getSheetByName('Top_10_Investments');
  ok(/one word: Final_Decisions OLD, nothing marked/.test(line), line);
  ok(!sh._cells.get('18:1').note && sh._rules().every(r => !/fdc-one-word/.test(r.spec.formula || '')), 'nothing');
  env = envOW();
  env.ctx.fdcTick();
  sh = env.book.getSheetByName('Top_10_Investments');
  ok(sh._cells.get('18:1').note && sh._rules().some(r => /fdc-one-word/.test(r.spec.formula || '')), 'marked');
  env.props.FDC_ONE_WORD = 'off';
  line = env.ctx.fdcTick();
  ok(/one word: 4 rule\(s\) taken off/.test(line), line);
  ok(!sh._cells.get('18:1').note && !sh._cells.get('16:3').note && sh._rules().every(r => !/fdc-one-word/.test(r.spec.formula || '')), 'off: gone');
  delete env.props.FDC_ONE_WORD;
  env.ctx.fdcTick();
  const out = env.ctx.fdcRemoveColumn();
  ok(out.indexOf('one word: 4 rule(s) taken off') >= 0, out.join(' | '));
  ok(!sh._cells.get('18:1').note && sh._rules().every(r => !/fdc-one-word/.test(r.spec.formula || '')), 'rollback: gone');
  ok(env.ctx.fdcOneCoreOk_() === true && env.ctx.fdcCoreOk_() === true, 'self-test');
});

// ----------------------------------------------------------------------------- 1.6.0 [PICK-PLACE]
const Q_HEAD = ['Rank', 'Symbol', 'Name', 'Market', 'Sector', 'ROI % (TP1)', 'Engine ROI % (12M)', 'Ann ROI %', 'R/R (TP2)', 'Rel', 'DQ', 'Risk', 'Score', 'Selected', 'Why Not Selected'];
const WHY_AWAIT = 'stability: awaiting confirmation (1/3 days) \u2014 qualified on merit, seat withheld until confirmed';
const Q_ROWS = [[1, 'QAA.US', 'Held target (analyst_lkg:8h) \u2014 no new money until the provider leg returns'],
  [2, 'BBB.US', 'Held research seat \u2014 RESEARCH (NO ALLOCATION); stability: ACTIVE (day 5); no executable allocation today'],
  [3, 'QCC.US', WHY_AWAIT], [4, 'PPP.US', WHY_AWAIT], [5, 'QEE.US', '']];
function mainPageQ(seats, qrows) {   // the live layout: the seats, a blank row, the ALL QUALIFIED title, its header and its rows
  const g = mainPage(seats).map(r => r.slice());
  g.push(pad(Q_HEAD, 30));
  (qrows || Q_ROWS).forEach(q => g.push(pad([q[0], q[1], 'Name of ' + q[1], 'NYSE', 'Fin', '\u2014', 31.4, 79.1, 3.93, 71.5, 100, 'Low', 78.4, 'No', q[2]], 30)));
  g.push(pad([''], 30)); g.push(pad(['NEAR MISS \u2014 just under the bar (2)'], 30)); g.push(pad(['Rank', 'Symbol', 'Name'], 30)); g.push(pad([1, 'NMA.US', 'Near'], 30));
  return g;
}
const PICK = ['PPP.US', 'BUY', 40, '12.00 - 12.50', 11.2];   // the plan's buy: the engine's 4th qualified name, without a seat
const LINE_150 = 'TODAY (Today Action Plan 2026-11-29 14:42): BUY PPP.US - Buy 40 shares with a limit between 12.00 and 12.50; place the stop at 11.20 \u00b7 SELL none. ' +
  'These are today\'s orders (Today_Action_Plan). The feed line, the KPIs and Ticket SAR / Shares below are the engine\'s research sizing and do not change them; ' +
  'each seat\'s decision is in the FINAL DECISION column at the right.';
const PLACE_PPP = ' PPP.US holds no seat on this page yet: it is rank 4 in ALL QUALIFIED below (awaiting confirmation (1/3 days)), marked green there. ' +
  'The plan\'s order stands: the seats follow the engine\'s stability rule, the order follows the Daily Plan.';
const withPlace = (line, place) => line.replace('(Today_Action_Plan).', '(Today_Action_Plan).' + place);
const a3of = env => env.book.getSheetByName('Top_10_Investments')._cells.get('3:1').v;
const span = r => [r.getRow(), r.getColumn(), r.getNumRows(), r.getNumColumns()].join(':');

test('S22 (1.6.0) a buy without a seat: row 3 says where it stands; every buy seated, or none: the 1.5.0 line', () => {
  let env = envOW({ Top_10_Investments: mainPageQ(), Final_Decisions: finalsOW([PICK, ['DDD.US', 'WATCH']]) });
  let line = env.ctx.fdcTick();
  eq(a3of(env), withPlace(LINE_150, PLACE_PPP), 'the order, then where its name stands, then what the rest of the page is');
  ok(/A3: today line \(1 buy, 0 sell, 1 buy without a seat\)/.test(line), line);
  ok(!/FEED|SELECTED|EXECUTABLE TICKET/.test(a3of(env)), 'never the words the readers look for in the feed line');
  // the buy is on neither list of the page
  env = envOW({ Top_10_Investments: mainPageQ(), Final_Decisions: finalsOW([['XXX.US', 'BUY', 40, '12.00 - 12.50', 11.2]]) });
  env.ctx.fdcTick();
  ok(a3of(env).indexOf('(Today_Action_Plan). XXX.US is on none of this page\'s lists. The plan\'s order stands: the seats follow the engine\'s stability rule, the order follows the Daily Plan. The feed line') > 0, a3of(env));
  // two buys: one seated (nothing said of it), one in ALL QUALIFIED with another reason; a third on no list
  env = envOW({ Top_10_Investments: mainPageQ(), Final_Decisions: finalsOW([['CCC.US', 'BUY', 7, '1 - 2', 0.9], ['QAA.US', 'BUY', 7, '1 - 2', 0.9], ['XXX.US', 'BUY', 7, '1 - 2', 0.9]]) });
  line = env.ctx.fdcTick();
  ok(a3of(env).indexOf('(Today_Action_Plan). QAA.US holds no seat on this page yet: it is rank 1 in ALL QUALIFIED below (Held target (analyst_lkg:8h)), marked green there; ' +
    'XXX.US is on none of this page\'s lists. The plan\'s order stands') > 0, a3of(env));
  ok(a3of(env).indexOf('CCC.US holds no seat') < 0 && /3 buy, 0 sell, 2 buy without a seat/.test(line), 'a seated buy is not named: ' + line);
  // a seat that is also a qualified row is seated
  env = envOW({ Top_10_Investments: mainPageQ(), Final_Decisions: finalsOW([['BBB.US', 'BUY', 40, '12.00 - 12.50', 11.2]]) });
  line = env.ctx.fdcTick();
  eq(a3of(env), LINE_150.split('PPP.US').join('BBB.US'), 'every buy seated: the 1.5.0 line byte for byte');
  ok(/A3: today line \(1 buy, 0 sell\)/.test(line), line);
  // no buy: nothing is read and nothing said; a sale is never looked for among the seats
  env = envOW({ Top_10_Investments: mainPageQ(), Final_Decisions: finalsOW([['PPP.US', 'SELL', 5]]) });
  env.ctx.fdcTick();
  ok(/: BUY none \u00b7 SELL PPP\.US - Sell all 5\. These are today's orders \(Today_Action_Plan\)\. The feed line/.test(a3of(env)), a3of(env));
  env = envOW({ Top_10_Investments: mainPageQ(), Final_Decisions: finalsOW([['DDD.US', 'WATCH']]) });
  env.ctx.fdcTick();
  ok(/: BUY none \u00b7 SELL none\. No new order today; the board below is the engine's research\.$/.test(a3of(env)), a3of(env));
  // a page without the ALL QUALIFIED table (a render stopped before it): the buy is on none of its lists
  env = envOW({ Final_Decisions: finalsOW([PICK]) });
  env.ctx.fdcTick();
  ok(a3of(env).indexOf('PPP.US is on none of this page\'s lists.') > 0, a3of(env));
  // the engine's reason is cut at its dash and at 90 characters; a qualified row without a reason has none
  const long = 'x'.repeat(120);
  env = envOW({ Top_10_Investments: mainPageQ(null, [[9, 'PPP.US', long], [10, 'QEE.US', '']]), Final_Decisions: finalsOW([PICK, ['QEE.US', 'BUY', 1, '1 - 2', 0.9]]) });
  env.ctx.fdcTick();
  ok(a3of(env).indexOf('it is rank 9 in ALL QUALIFIED below (' + 'x'.repeat(87) + '...), marked green there; QEE.US holds no seat on this page yet: it is rank 10 in ALL QUALIFIED below, marked green there.') > 0, a3of(env));
});

test('S23 (1.6.0) ALL QUALIFIED: decision colours on Rank and Symbol, one set of rules per tick, nothing else changes', () => {
  const env = envOW({ Top_10_Investments: mainPageQ(), Final_Decisions: finalsOW([PICK, ['DDD.US', 'WATCH']]) });
  const sh = env.book.getSheetByName('Top_10_Investments');
  const theirs = { spec: { text: 'theirs' }, getRanges: () => [sh.getRange(26, 1, 5, 15)] };   // a rule of the page over the qualified rows
  sh.setConditionalFormatRules([theirs]);
  const before = snapshot(sh, 30);
  env.ctx.fdcTick(); env.ctx.fdcTick(); env.ctx.fdcTick();
  const mine = sh._rules().filter(r => /fdc-one-word/.test(r.spec.formula || ''));
  eq(mine.length, 6, 'grey + the seats\' sell, buy and unsized + the qualified rows\' sell and buy, once');
  ok(sh._rules()[0] === theirs, 'the page\'s own rule over the same rows is kept');
  const q = mine.filter(r => r.spec.ranges.map(span).join('|') === '26:1:5:2');
  eq(q.length, 2, 'two rules on Rank and Symbol of the five qualified rows');
  const buy = q.filter(r => /="BUY"\)$/.test(r.spec.formula))[0], sell = q.filter(r => /="SELL"\)$/.test(r.spec.formula))[0];
  eq(buy.spec.formula, '=AND(LEN("fdc-one-word")>0,IFERROR(VLOOKUP(TRIM($B26),INDIRECT("Final_Decisions!$A:$B"),2,FALSE),"")="BUY")', 'anchored on the first qualified row: each row looks up its own symbol');
  eq(sell.spec.formula, '=AND(LEN("fdc-one-word")>0,IFERROR(VLOOKUP(TRIM($B26),INDIRECT("Final_Decisions!$A:$B"),2,FALSE),"")="SELL")');
  eq(buy.spec.bg, '#e6f4ea'); eq(buy.spec.fg, '#2e7d32'); eq(buy.spec.bold, true); eq(sell.spec.bg, '#fdecea'); eq(sell.spec.fg, '#b3261e');
  // the seats keep their own three, on their own rows
  eq(mine.filter(r => r.spec.ranges.map(span).join('|') === '20:1:3:2').length, 2, 'the seats\' sell and buy');
  eq(mine.filter(r => r.spec.ranges.map(span).join('|') === '20:11:3:2').length, 1, 'the seats\' unsized');
  // formats only: no value or formula of the engine's tables changes (row 3 is this file's own cell; the feed line and KPI carry a note)
  const after = snapshot(sh, 30); delete after['3:1']; delete before['3:1'];
  for (const k of ['16:3', '18:1']) after[k] = JSON.stringify({ v: sh._cells.get(k).v });
  eq(JSON.stringify(after), JSON.stringify(before), 'no value or formula of the page changes');
  eq(formulaRows(sh, 17).length + formulaRows(sh, 16).length, 0, 'nothing is written beside the qualified rows');
  // the NEAR MISS table under it is never taken for the qualified list
  ok(mine.every(r => r.spec.ranges.every(g => g.getRow() + g.getNumRows() - 1 <= 30)), 'no rule reaches the next table');
});

test('S24 (1.6.0) FDC_PICK_PLACE off is the 1.5.0 page; one word off, OLD decisions and the rollback leave no rule', () => {
  for (const word of ['off', '0', 'false', 'no', ' OFF ']) {
    const env = envOW({ Top_10_Investments: mainPageQ(), Final_Decisions: finalsOW([PICK]) }, { props: { FDC_PICK_PLACE: word } });
    const line = env.ctx.fdcTick(), sh = env.book.getSheetByName('Top_10_Investments');
    eq(a3of(env), LINE_150, 'off (' + word + '): the 1.5.0 line byte for byte');
    eq(sh._rules().filter(r => /fdc-one-word/.test(r.spec.formula || '')).length, 4, 'off: the four rules of 1.5.0');
    ok(/A3: today line \(1 buy, 0 sell\)/.test(line) && !/without a seat/.test(line), line);
  }
  let env = envOW({ Top_10_Investments: mainPageQ(), Final_Decisions: finalsOW([PICK]) }, { props: { FDC_PICK_PLACE: 'yes' } });
  env.ctx.fdcTick();
  eq(a3of(env), withPlace(LINE_150, PLACE_PPP), 'any other word = on');
  // FDC_ONE_WORD off: the 1.4.0 line and no rule of either kind
  env = envOW({ Top_10_Investments: mainPageQ(), Final_Decisions: finalsOW([PICK]) }, { props: { FDC_ONE_WORD: 'off' } });
  env.ctx.fdcTick();
  let sh = env.book.getSheetByName('Top_10_Investments');
  ok(/: BUY PPP\.US \u00b7 SELL none\. The FINAL DECISION of every seat/.test(a3of(env)) && a3of(env).indexOf('holds no seat') < 0, a3of(env));
  eq(sh._rules().filter(r => /fdc-one-word/.test(r.spec.formula || '')).length, 0, 'one word off: no rule');
  // OLD decisions: the line says OLD and names the place still (it is a fact of the page); nothing is coloured
  env = envOW({ Top_10_Investments: mainPageQ(), Final_Decisions: finalsOW([PICK], '2026-11-29 05:00') });
  let line = env.ctx.fdcTick();
  sh = env.book.getSheetByName('Top_10_Investments');
  ok(/one word: Final_Decisions OLD, nothing marked/.test(line), line);
  eq(sh._rules().filter(r => /fdc-one-word/.test(r.spec.formula || '')).length, 0, 'OLD: no rule');
  ok(/^TODAY \(Today Action Plan 2026-11-29 05:00, OLD\): BUY PPP\.US/.test(a3of(env)), a3of(env));
  ok(a3of(env).indexOf('it is rank 4 in ALL QUALIFIED below (awaiting confirmation (1/3 days)). The plan\'s order stands') > 0 && a3of(env).indexOf('marked green') < 0, 'OLD: the place, and no word of a colour that is not there');
  // switched off after a tick, and the rollback: the six rules go
  env = envOW({ Top_10_Investments: mainPageQ(), Final_Decisions: finalsOW([PICK]) });
  env.ctx.fdcTick();
  sh = env.book.getSheetByName('Top_10_Investments');
  eq(sh._rules().filter(r => /fdc-one-word/.test(r.spec.formula || '')).length, 6);
  env.props.FDC_PICK_PLACE = 'off';
  env.ctx.fdcTick();
  eq(sh._rules().filter(r => /fdc-one-word/.test(r.spec.formula || '')).length, 4, 'off on the next tick: the qualified rows\' two rules go');
  eq(a3of(env), LINE_150, 'and the sentence');
  delete env.props.FDC_PICK_PLACE;
  env.ctx.fdcTick();
  const out = env.ctx.fdcRemoveColumn();
  ok(out.indexOf('one word: 6 rule(s) taken off') >= 0, out.join(' | '));
  ok(sh._rules().every(r => !/fdc-one-word/.test(r.spec.formula || '')), 'rollback: gone');
});

test('S25 (1.6.0) the pure rules: the table by header name, the places, the sentence', () => {
  const c = makeEnv(world()).ctx, page = mainPageQ();
  const q = JSON.parse(JSON.stringify(c.fdcQualTable_(page)));
  eq([q.hdr, q.first, q.last, q.symCol, q.rankCol].join(','), '25,26,30,2,1'); eq(q.rows.length, 5);
  eq(JSON.stringify(q.rows[3]), JSON.stringify({ row: 29, sym: 'PPP.US', rank: '4', why: WHY_AWAIT }));
  // the columns are found by name, wherever the engine puts them; a rank written as text is kept; a symbol in lower case is matched
  const moved = [['x'], ['Why Not Selected', 'Selected', 'Symbol', 'Rank'], ['because', 'No', 'ppp.us', '#7'], ['', '', '', '']];
  const m = JSON.parse(JSON.stringify(c.fdcQualTable_(moved)));
  eq([m.hdr, m.first, m.last, m.symCol, m.rankCol].join(','), '2,3,3,3,4'); eq(JSON.stringify(m.rows[0]), JSON.stringify({ row: 3, sym: 'PPP.US', rank: '#7', why: 'because' }));
  eq(c.fdcQualTable_([['Rank', 'Symbol', 'Ticket SAR', 'Shares'], [1, 'AAA.US', 0, 0]]), null, 'the seats table is not the qualified list');
  eq(c.fdcQualTable_([Q_HEAD, ['']]), null, 'a header without a row'); eq(c.fdcQualTable_([]), null); eq(c.fdcQualTable_(null), null);
  eq(JSON.parse(JSON.stringify(c.fdcQualTable_([Q_HEAD, [7.0, 'AAA.US'], [7.5, 'BBB.US']]))).rows.map(r => r.rank).join(','), '7,7.5', 'a whole rank reads without a decimal');
  const fin = [{ sym: 'BBB.US', dec: 'BUY' }, { sym: 'PPP.US', dec: 'BUY' }, { sym: 'XXX.US', dec: 'BUY' }, { sym: 'QAA.US', dec: 'WATCH' }, { sym: 'QCC.US', dec: 'SELL' }];
  const ps = JSON.parse(JSON.stringify(c.fdcPickPlaces_(page, fin)));
  eq(JSON.stringify(ps), JSON.stringify([{ sym: 'BBB.US', seat: true, listed: true, rank: '2', why: Q_ROWS[1][2] }, { sym: 'PPP.US', seat: false, listed: true, rank: '4', why: WHY_AWAIT },
    { sym: 'XXX.US', seat: false, listed: false, rank: '', why: '' }]), 'buys only, in the plan\'s order');
  eq(JSON.stringify(c.fdcPickPlaces_([], fin).map(p => [p.seat, p.listed])), '[[false,false],[false,false],[false,false]]', 'an empty page');
  eq(c.fdcPickPlaces_(page, []).length, 0); eq(c.fdcPickPlaces_(page, null).length, 0);
  eq(c.fdcPlaceText_(ps, true), PLACE_PPP.replace('. The plan', '; XXX.US is on none of this page\'s lists. The plan'));
  eq(c.fdcPlaceText_(ps, false), PLACE_PPP.replace(', marked green there. The plan', '; XXX.US is on none of this page\'s lists. The plan'), 'not marked: no word of the colour');
  eq(c.fdcPlaceText_([ps[0]], true), ''); eq(c.fdcPlaceText_([], true), ''); eq(c.fdcPlaceText_(null, true), '');
  eq(c.fdcPlaceText_([{ sym: 'A.US', seat: false, listed: true, rank: '', why: 'reason - more' }], true),
    ' A.US holds no seat on this page yet: it is in ALL QUALIFIED below (reason), marked green there. The plan\'s order stands: the seats follow the engine\'s stability rule, the order follows the Daily Plan.', 'no rank; a plain dash ends the reason too');
  for (const on of ['', null, undefined, 'on', '1', 'yes']) eq(c.fdcPlaceOn_(on), true, 'on: ' + on);
  for (const off of ['0', 'off', 'OFF', 'false', 'no', ' no ']) eq(c.fdcPlaceOn_(off), false, 'off: ' + off);
  ok(c.fdcPlaceCoreOk_() === true && c.fdcCoreOk_() === true, 'self-test');
  // the self-test notices a broken rule
  for (const [from, to] of [["    if (p.seat) continue;\n", ""], ["      out.push(p.sym + ' holds no seat on this page yet: it is '", "      out.push(p.sym + ' has a seat: it is '"],
                            ["    if (finals[i].dec !== 'BUY') continue;\n", ""], ["  var t = fdcFindTable_(vals, FDC.PLACE.NEED, 'blank');", "  var t = fdcFindTable_(vals, FDC.PAGES[0].need, 'blank');"]]) {
    eq(SRC.split(from).length, 2, 'site: ' + from.slice(0, 40));
    const ctx2 = {}; vm.createContext(ctx2); vm.runInContext(SRC.replace(from, () => to), ctx2);
    eq(ctx2.fdcPlaceCoreOk_(), false, 'the self-test fails on: ' + to.trim().slice(0, 50));
    eq(ctx2.fdcCoreOk_(), false, 'and the status line\'s self-test with it');
  }
  // the sentence belongs to a buy: a line with a sale only never carries one, whatever it is handed
  const src0 = { ok: true, at: '2026-11-29 14:42', ageH: 0 };
  const sellOnly = c.fdcTodayLine_(finalsOW([['EEE.US', 'SELL', 5]]), src0, 6, true, PLACE_PPP);
  ok(sellOnly.indexOf('holds no seat') < 0 && sellOnly.indexOf('(Today_Action_Plan). The feed line') > 0, sellOnly);
  eq(c.fdcTodayLine_(finalsOW([PICK]), src0, 6, true, PLACE_PPP), withPlace(LINE_150, PLACE_PPP));
  eq(c.fdcTodayLine_(finalsOW([PICK]), src0, 6, true), LINE_150, 'without a place: the 1.5.0 line');
  eq(c.fdcTodayLine_(finalsOW([PICK]), src0, 6, false, PLACE_PPP).indexOf('holds no seat'), -1, 'the 1.4.0 line never carries it');
});

console.log((failed ? 'FAIL ' : 'PASS ') + passed + '/' + (passed + failed));
process.exit(failed ? 1 : 0);
