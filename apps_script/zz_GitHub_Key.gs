/**
 * zz_GitHub_Key.gs 1.0.0 (25 Dec 2026) - the GitHub key that starts the page refresh and the sync.
 *   tfbGitHubKeyCheck  tries the key in use and shows the day it ends. Changes nothing.
 *   tfbGitHubKeyNew    asks for a new key in a box on the workbook, tries it, and stores it only if it works.
 * WHY: above 50 properties Project Settings is read-only, and a key must never stand in code or in a log.
 * The box opens in the tab of the workbook, not in the editor.
 */
var TFB_GK_PROP = 'TFB_GH_DISPATCH_TOKEN';

function tfbGitHubKeyCheck() {
  var ui = SpreadsheetApp.getUi(), key = PropertiesService.getScriptProperties().getProperty(TFB_GK_PROP) || '';
  var r = tfbGkTry_(key);
  Logger.log('GitHub key in use: ' + r.code + (r.until ? ', ends ' + r.until : ''));
  ui.alert('TFB: مفتاح GitHub', (r.ok ? 'المفتاح الحالي يعمل.' : 'المفتاح الحالي لا يعمل: ' + r.why) + (r.until ? '\nينتهي في: ' + r.until : ''), ui.ButtonSet.OK);
  return r.code;
}

function tfbGitHubKeyNew() {
  var ui = SpreadsheetApp.getUi(), title = 'TFB: مفتاح GitHub الجديد', props = PropertiesService.getScriptProperties();
  var a = ui.prompt(title, 'الصق المفتاح الجديد هنا ثم اضغط OK.\nلن يُحفظ إلا إذا نجح اختباره.', ui.ButtonSet.OK_CANCEL);
  if (a.getSelectedButton() !== ui.Button.OK) { return tfbGkSay_(ui, title, 'cancelled', 'أُلغي. لم يتغير شيء.'); }
  var key = String(a.getResponseText() || '').replace(/\s+/g, ''), old = props.getProperty(TFB_GK_PROP) || '';
  if (key === old && key !== '') { return tfbGkSay_(ui, title, 'same key', 'هذا هو المفتاح القديم نفسه. لم يتغير شيء.'); }
  var r = tfbGkTry_(key);
  if (!r.ok) { return tfbGkSay_(ui, title, r.code, 'لم يُحفظ، والمفتاح القديم باقٍ كما هو.\nالسبب: ' + r.why); }
  props.setProperty(TFB_GK_PROP, key);
  if (props.getProperty(TFB_GK_PROP) !== key) {
    if (old) { props.setProperty(TFB_GK_PROP, old); }
    return tfbGkSay_(ui, title, 'not stored', 'لم يُحفظ. أعد المحاولة.');
  }
  return tfbGkSay_(ui, title, 'stored', 'تم الحفظ، والمفتاح الجديد يعمل.' + (r.until ? '\nينتهي في: ' + r.until : ''));
}

function tfbGkSay_(ui, title, code, text) {      // the log says what happened and never the key
  Logger.log('GitHub key: ' + code);
  ui.alert(title, text, ui.ButtonSet.OK);
  return code;
}

/** Two questions that start nothing: does GitHub know the key, and may it start a workflow? The second names a branch that does not
 *  exist: 422 (no such branch) can only be the answer to a key that has the right; without it the answer is 403 or 404. */
function tfbGkTry_(key) {
  if (!/^(github_pat_|ghp_)[A-Za-z0-9_]{30,}$/.test(key)) { return { ok: false, code: 'not a key', why: 'النص ليس مفتاح GitHub (يبدأ بـ github_pat_).' }; }
  var url = 'https://api.github.com/repos/emadsaberbahbah-coder/tadawul-fast/actions/workflows/daily_sync.yml', until = '';
  var ask = function (path, method, body) {
    var o = { method: method, muteHttpExceptions: true, headers: { Authorization: 'Bearer ' + key, Accept: 'application/vnd.github+json', 'X-GitHub-Api-Version': '2022-11-28' } };
    if (body) { o.contentType = 'application/json'; o.payload = JSON.stringify(body); }
    try {
      var resp = UrlFetchApp.fetch(url + path, o), h = resp.getHeaders() || {};
      Object.keys(h).forEach(function (k) { if (k.toLowerCase() === 'github-authentication-token-expiration') { until = String(h[k]).slice(0, 10); } });
      return resp.getResponseCode();
    } catch (e) { return -1; }                      // the error's text can hold the request: it is not shown
  };
  var known = ask('', 'get');
  if (known === 401) { return { ok: false, code: 'unknown key', why: 'GitHub لا يعرف هذا المفتاح.' }; }
  if (known !== 200) { return { ok: false, code: 'no answer ' + known, why: 'لم يُجب GitHub كما يجب (' + known + '). حاول بعد دقائق.' }; }
  var may = ask('/dispatches', 'post', { ref: 'tfb-key-check-no-such-branch' });
  if (may === 422) { return { ok: true, code: 'works', until: until, why: '' }; }
  if (may === 401 || may === 403 || may === 404) { return { ok: false, code: 'no right ' + may, until: until, why: 'المفتاح بلا صلاحية Actions: Read and write على tadawul-fast.' }; }
  return { ok: false, code: 'no answer ' + may, until: until, why: 'لم يُجب GitHub كما يجب (' + may + '). حاول بعد دقائق.' };
}
