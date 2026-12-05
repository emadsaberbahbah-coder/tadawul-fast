/* tests/js/refresh_history.js - the reviewed 05_Refresh.gs files rebuilt from the delivered one.
 * CI checks out one commit, so git history is not read: each version's hunks (old/new pairs) are put back
 * bottom-up and the result must match the SHA-256 pinned in its edits file, else '' (the harness then fails).
 *   v1200Source(current): the v1.20.0 file, from the v1.21.0 [REFORMAT-RESUME] hunks (refresh_edits_v1210.json).
 */
'use strict';
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const FILE = path.join(__dirname, '..', '..', 'apps_script', '05_Refresh.gs');
const EDITS_V1210 = JSON.parse(fs.readFileSync(path.join(__dirname, 'refresh_edits_v1210.json'), 'utf8'));
const V1200_SHA256 = EDITS_V1210.base_sha256;

function sha256(s) {
  return crypto.createHash('sha256').update(s).digest('hex');
}

function putBack(src, edits) {
  for (const e of edits) {
    if (src.split(e.new).length !== 2) return '';
  }
  let s = src;
  for (let i = edits.length - 1; i >= 0; i--) s = s.replace(edits[i].new, () => edits[i].old);
  return s;
}

function v1200Source(current) {
  const src = current === undefined ? fs.readFileSync(FILE, 'utf8') : current;
  const s = putBack(src, EDITS_V1210.edits);
  return s && sha256(s) === V1200_SHA256 ? s : '';
}

module.exports = { v1200Source, V1200_SHA256, EDITS_V1210 };
