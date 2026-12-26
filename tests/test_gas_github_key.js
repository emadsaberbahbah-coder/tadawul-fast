// tests/test_gas_github_key.js - apps_script/zz_GitHub_Key.gs 1.0.0, the REAL file in a vm context (stubs for SpreadsheetApp, PropertiesService,
// UrlFetchApp and Logger only): a new GitHub key is stored only after GitHub took it, whatever else happens the old one stays, and no key is
// ever shown or logged. Run by tests/test_gas_github_key.py.
const fs = require('fs'), vm = require('vm'), assert = require('assert');
const src = fs.readFileSync(__dirname + '/../apps_script/zz_GitHub_Key.gs', 'utf8');
const GOOD = 'github_pat_' + 'A1b2C3d4E5f6G7h8I9j0_'.repeat(4), OLD = 'github_pat_' + 'Old0Old0Old0Old0Old0_'.repeat(4);
function run(fn, o) {
  const log = [], shown = [], calls = [], store = Object.assign({}, o.old === null ? {} : { TFB_GH_DISPATCH_TOKEN: o.old || OLD });
  const ui = { ButtonSet: { OK: 'OK', OK_CANCEL: 'OC' }, Button: { OK: 'b-ok', CANCEL: 'b-c', CLOSE: 'b-x' },
    alert: (t, m) => { shown.push(t + '|' + m); }, prompt: (t, m) => { shown.push(t + '|' + m); return { getSelectedButton: () => o.button || 'b-ok', getResponseText: () => o.typed }; } };
  const ctx = { Logger: { log: x => log.push(String(x)) }, SpreadsheetApp: { getUi: () => ui },
    PropertiesService: { getScriptProperties: () => ({ getProperty: k => (k in store ? store[k] : null), setProperty: (k, v) => { if (!(o.jam && v !== OLD)) store[k] = String(v); } }) },
    UrlFetchApp: { fetch: (u, q) => { calls.push({ u, q }); const c = (u.endsWith('/dispatches') ? o.may : o.known); if (c === 'throw') throw new Error('Request failed for ' + JSON.stringify(q)); return { getResponseCode: () => c, getHeaders: () => (o.head || { 'github-authentication-token-expiration': '2027-12-26 19:20:11 UTC' }) }; } } };
  vm.createContext(ctx); vm.runInContext(src, ctx);
  const got = vm.runInContext(fn + '()', ctx), all = log.concat(shown).join('\n');
  for (const k of [GOOD, OLD, String(o.typed || 'zzzz').trim() || 'zzzz']) assert(!all.includes(k), 'a key was shown or logged');
  assert(!/Bearer/.test(all));
  for (const c of calls) { assert(c.u.startsWith('https://api.github.com/repos/emadsaberbahbah-coder/tadawul-fast/actions/workflows/daily_sync.yml')); assert(c.q.muteHttpExceptions); if (c.q.method === 'post') assert.deepStrictEqual(JSON.parse(c.q.payload), { ref: 'tfb-key-check-no-such-branch' }); }
  return { got, store, shown, log, calls };
}
let n = 0; const t = (name, f) => { f(); n++; console.log('ok', name); };
t('works: stored, and the day it ends is shown', () => { const r = run('tfbGitHubKeyNew', { typed: '  ' + GOOD + '\n', known: 200, may: 422 }); assert.equal(r.got, 'stored'); assert.equal(r.store.TFB_GH_DISPATCH_TOKEN, GOOD); assert(r.shown.pop().includes('2027-12-26')); });
t('the header in capitals', () => { const r = run('tfbGitHubKeyNew', { typed: GOOD, known: 200, may: 422, head: { 'GitHub-Authentication-Token-Expiration': '2027-05-01 00:00:00 UTC' } }); assert(r.shown.pop().includes('2027-05-01')); });
t('no header: stored all the same', () => { const r = run('tfbGitHubKeyNew', { typed: GOOD, known: 200, may: 422, head: {} }); assert.equal(r.got, 'stored'); });
for (const [name, o, code] of [['cancel', { button: 'b-c', typed: GOOD }, 'cancelled'], ['closed box', { button: 'b-x', typed: GOOD }, 'cancelled'], ['empty', { typed: '' }, 'not a key'], ['null', { typed: null }, 'not a key'],
  ['not a key', { typed: 'hello world' }, 'not a key'], ['cut short', { typed: 'github_pat_abc' }, 'not a key'], ['the old one', { typed: OLD }, 'same key'], ['unknown', { typed: GOOD, known: 401 }, 'unknown key'],
  ['down', { typed: GOOD, known: 503 }, 'no answer 503'], ['network', { typed: GOOD, known: 'throw' }, 'no answer -1'], ['no right 403', { typed: GOOD, known: 200, may: 403 }, 'no right 403'], ['no right 404', { typed: GOOD, known: 200, may: 404 }, 'no right 404'],
  ['second question down', { typed: GOOD, known: 200, may: 500 }, 'no answer 500'], ['second question network', { typed: GOOD, known: 200, may: 'throw' }, 'no answer -1'], ['unexpected 204', { typed: GOOD, known: 200, may: 204 }, 'no answer 204'],
  ['the store does not take it', { typed: GOOD, known: 200, may: 422, jam: true }, 'not stored']])
  t(name + ': the old key stays', () => { const r = run('tfbGitHubKeyNew', o); assert.equal(r.got, code); assert.equal(r.store.TFB_GH_DISPATCH_TOKEN, OLD); assert(r.shown.length === 2); });
t('check: works', () => { const r = run('tfbGitHubKeyCheck', { known: 200, may: 422, head: { 'github-authentication-token-expiration': '2027-01-13 10:00:00 UTC' } }); assert.equal(r.got, 'works'); assert(r.shown[0].includes('2027-01-13')); assert.equal(r.store.TFB_GH_DISPATCH_TOKEN, OLD); });
t('check: no key', () => { const r = run('tfbGitHubKeyCheck', { old: null }); assert.equal(r.got, 'not a key'); assert.equal(r.calls.length, 0); });
t('check: no right', () => { const r = run('tfbGitHubKeyCheck', { known: 200, may: 403 }); assert.equal(r.got, 'no right 403'); });
t('check: ended', () => { const r = run('tfbGitHubKeyCheck', { known: 401 }); assert.equal(r.got, 'unknown key'); });
t('the menu calls the two functions of this file', () => { const menu = fs.readFileSync(__dirname + '/../apps_script/01_Menu.gs', 'utf8'); for (const f of ['tfbGitHubKeyCheck', 'tfbGitHubKeyNew']) { assert(menu.includes("', '" + f + "')")); assert(new RegExp('^function ' + f + '\\(\\)', 'm').test(src)); } });
console.log(n + ' passed');
