'use strict';
/* tests/js/dp2_history.js - the reviewed 27_Decision_Pages_v2.gs files rebuilt from the delivered one.
 * 2026-12-28: v1.4.18 [FEED-GUARD] is delivered; the v1.4.17 harness reads the v1.4.17 file rebuilt by reversing the
 * enumerated v1.4.18 hunks (tests/js/dp2_edits_v14180.json), SHA-256 pinned; the older harnesses chain through it.
 * 2026-12-25: v1.4.17 [INCEPTION-TWR] is delivered; the v1.4.16 harness reads the v1.4.16 file rebuilt by reversing the
 * enumerated v1.4.17 hunks (tests/js/dp2_edits_v14170.json), SHA-256 pinned; the older harnesses chain through it.
 * 2026-12-16: v1.4.16 [EVIDENCE-REST] is delivered; the v1.4.15 harness reads the v1.4.15 file rebuilt by reversing the
 * enumerated v1.4.16 hunks (tests/js/dp2_edits_v14160.json), SHA-256 pinned; the older harnesses chain through it.
 * 2026-12-13: v1.4.15 [PICK-PLACE] is delivered; the v1.4.14 harness reads the v1.4.14 file rebuilt by reversing the
 * enumerated v1.4.15 hunks (tests/js/dp2_edits_v14150.json), SHA-256 pinned; the older harnesses chain through it.
 * 2026-12-13: v1.4.14 [STOP-CONTROL] is delivered; the v1.4.13 harness reads the v1.4.13 file rebuilt by reversing the
 * enumerated v1.4.14 hunks (tests/js/dp2_edits_v14140.json), SHA-256 pinned; the older harnesses chain through it.
 * 2026-12-06: v1.4.13 [PD-FOLLOW] is delivered; the v1.4.12 harness reads the v1.4.12 file rebuilt by reversing the
 * enumerated v1.4.13 hunks (tests/js/dp2_edits_v14130.json), SHA-256 pinned; the older harnesses chain through it.
 * 2026-12-05: v1.4.12 [RUN-GUARD] is delivered; the v1.4.11 harness reads the v1.4.11 file rebuilt by reversing the
 * enumerated v1.4.12 hunks (tests/js/dp2_edits_v14120.json), SHA-256 pinned; the older harnesses chain through it.
 * 2026-11-30: v1.4.11 [STEP-LOG / OFFER-STOP] is delivered; the v1.4.10 harness reads the v1.4.10 file rebuilt by
 * reversing the enumerated v1.4.11 hunks (tests/js/dp2_edits_v14110.json), SHA-256 pinned; the older harnesses chain
 * through it.
 * 2026-11-29 (evening): v1.4.10 [RUN-BUDGET] is delivered; the v1.4.9 harness reads the v1.4.9 file rebuilt by reversing
 * the enumerated v1.4.10 hunks (tests/js/dp2_edits_v14100.json), SHA-256 pinned; the older harnesses chain through it.
 * 2026-11-29: v1.4.9 [ONE-WORD] is delivered; the v1.4.8 harness reads the v1.4.8 file rebuilt by reversing the
 * enumerated v1.4.9 hunks (tests/js/dp2_edits_v1490.json), SHA-256 pinned; the older harnesses chain through it.
 * 2026-11-25 (afternoon): v1.4.8 [EMPTY-FINISHED] is delivered; the v1.4.7 harness reads the v1.4.7 file rebuilt by
 * reversing the enumerated v1.4.8 hunks (tests/js/dp2_edits_v1480.json), SHA-256 pinned; the older harnesses chain
 * through it.
 * 2026-11-25: v1.4.7 [DIV-LOG] is delivered; the v1.4.6 harness reads the v1.4.6 file rebuilt by reversing the
 * enumerated v1.4.7 hunks (tests/js/dp2_edits_v1470.json), SHA-256 pinned; the older harnesses chain through it.
 * 2026-11-19: v1.4.6 [RETURN-COL] is delivered; the v1.4.5 harness reads the v1.4.5 file rebuilt by reversing the
 * enumerated v1.4.6 hunks (tests/js/dp2_edits_v1460.json), SHA-256 pinned; the older harnesses chain through it.
 * 2026-11-17: v1.4.5 [DIV-NET] is delivered; the v1.4.4 harness reads the v1.4.4 file rebuilt by reversing the enumerated
 * v1.4.5 hunks (tests/js/dp2_edits_v1450.json), SHA-256 pinned; the older harnesses chain through it.
 * 2026-11-17: v1.4.4 [PLAN-ACCEPT / TOTAL-RETURN / EVIDENCE-RECENT] is delivered; the v1.4.3 harness reads the v1.4.3 file
 * rebuilt by reversing the enumerated v1.4.4 hunks (tests/js/dp2_edits_v1440.json), SHA-256 pinned; the older harnesses
 * chain through it.
 * 2026-11-16: v1.4.1 [LAST-GOOD / TODAY] is delivered; the v1.4.0 harness reads the v1.4.0 file rebuilt by reversing the
 * enumerated v1.4.1 hunks (tests/js/dp2_edits_v1410.json), SHA-256 pinned; the older harnesses chain through it.
 * 2026-11-16: v1.4.0 [ONE-DECISION] is delivered; the v1.3.1 harness reads the v1.3.1 file rebuilt by reversing the
 * enumerated v1.4.0 hunks (tests/js/dp2_edits_v1400.json), SHA-256 pinned; the older harnesses chain through it.
 * 2026-11-11: v1.3.1 [SLOT-CARRY] is delivered; the v1.3.0 harness reads the v1.3.0 file rebuilt by reversing the
 * enumerated v1.3.1 hunks (tests/js/dp2_edits_v1301.json), SHA-256 pinned; the older harnesses chain through it.
 * 2026-11-11: v1.3.0 [REFRESH-SLOTS] (the slot trigger, installed from the menu) is delivered; the v1.2.36 harness proves
 * its own diff, so it reads the v1.2.36 file rebuilt by reversing the enumerated v1.3.0 hunks
 * (tests/js/dp2_edits_v1300.json), SHA-256 pinned; the older harnesses chain through it.
 * 2026-11-09: v1.2.36 [EVIDENCE-SINCE] (DP2_EVIDENCE_SINCE, default off) is delivered; the v1.2.35 harness proves its own
 * diff, so it reads the v1.2.35 file rebuilt by reversing the enumerated v1.2.36 hunks (tests/js/dp2_edits_v1236.json),
 * SHA-256 pinned.
 * 2026-11-08: v1.2.35 [STOP-RULE] (DP2_STOP_RULE, default off) is delivered; the v1.2.31-v1.2.34 harnesses prove their
 * own diffs, so they read the v1.2.34 file rebuilt by reversing the enumerated v1.2.35 hunks
 * (tests/js/dp2_edits_v1235.json) from the v1.2.35 file, SHA-256 pinned. A source that already is the older file is
 * returned unchanged.
 */
const crypto = require('crypto');
const assert = require('assert');
const V14170_SHA256 = 'd7ed21e9b72d6c4edb5c8d613071650987c9408c45874858e70ff0b37891aa6a';   // v1.4.17 (origin/main 884b9ad)
const V14160_SHA256 = '4cbac1640c9da542c955d2eac9c1259ccb2cd4a1463ff97a2213cc6696a1f0dc';   // v1.4.16 (origin/main 167307a)
const V14150_SHA256 = '4c811a13ed1bedac5f34f4872b50faefd75c40bdbf1daec0979b8e1cd259f20a';   // v1.4.15 (origin/main 9830308)
const V14140_SHA256 = '8c79b242bb0b6e5b7aa23ccd57f345d88836fba0e37187787687991c0c507bd4';   // v1.4.14 (origin/main afcabf9)
const V14130_SHA256 = 'f87e8dade63f9f023e3b8d3a6b9f54af21aad0f21aaabb35a70096cd86deb9dc';   // v1.4.13 (origin/main 1569d4c)
const V14120_SHA256 = '092967e7735e81588e610d1946cd0d171811572c3c46c4b8715aafd6be36aff7';   // v1.4.12 (origin/main 92a9381)
const V14110_SHA256 = '834de45e7c500e9ea2ed5b6cbd6e30b56fabee95614ab1f686be6570d2451910';   // v1.4.11 (origin/main b0ba71f)
const V14100_SHA256 = '81c8ad12204ab1007524da3b867d97482f8ec65cc1724f5541c3a91289427ee7';   // v1.4.10 (origin/main 46904f6)
const V1490_SHA256 = 'cd3af3c18423b65a454acd5f038ab36febb407130e61a87a486aec9ea2bfdb6d';   // v1.4.9 (origin/main fadfd69)
const V1480_SHA256 = 'a6510253349dbc10645ae4a21f1812b25463fc8aeef0013002f02eef221d48ba';   // v1.4.8 (origin/main a4c8d99)
const V1470_SHA256 = '8d7e7daf0c0dfbb656e5386081e7d759eff76523fb21003e34b7c5200e6fefe1';   // v1.4.7 (origin/main a739438)
const V1460_SHA256 = '12fde2222c46c7803d718b153d69f7f15a6468ff2df4bb045880c209d3b2fb63';   // v1.4.6 (origin/main cd69829)
const V1450_SHA256 = 'dc15d4c47f7960569b951b5a3eb3fb2282aef58bb5aedcbd2115b9f383159cfc';   // v1.4.5 (origin/main ce5da63)
const V1440_SHA256 = '988c1f5367e9acbcce0203d2255ac53cea2bf417faa78dc931b1f50af6fd3575';   // v1.4.4 (origin/main 626f676)
const V1430_SHA256 = '58a3abcada56fa8f700ccbfa5e1c38496baffd740cdba1a0552a13e6917614cd';   // v1.4.3 (origin/main 7a80c83)
const V1420_SHA256 = 'fc90004f4febcbe77b414e53f49e08cf09099ac77104015db57ab97e5ad67df1';   // v1.4.2 (origin/main 2b66b51)
const V1410_SHA256 = '4cdf1c7926d9cfee2cbf4f155cd25ebd6b3db6dc45715eb55111597b5cab4ba5';   // v1.4.1 (origin/main 5fc749f)
const V1400_SHA256 = '6db804640810b023219d69dcda1043cc1b53aed5c7b1f5aabd94e559fb623597';   // v1.4.0 (origin/main b255102)
const V1301_SHA256 = 'adffdfeddf59ecdfafcb8ad8e13a72454ba42bc99afd7381b8e89df9efd041e6';   // v1.3.1 (origin/main c8c0d51)
const V1300_SHA256 = 'f670ad1cd2ccadfbd4a4b60028ceaeacf0939f51a6ea4407d0bbe4a03330c4c9';   // v1.3.0 (origin/main 53f2abd)
const V1236_SHA256 = '487c0778e1f509eb9ee60e91d4603ed884367719af1b065e6231b723bb1f10f3';   // v1.2.36 (origin/main 58910af)
const V1235_SHA256 = 'dc88cfab7cc706b391f6288dcc44d8e9e0cf6479015b22a725f134c6fd694abf';   // v1.2.35 (origin/main 772a497)
const V1234_SHA256 = '992fb7f77e0d4c4c59f1eb6fb42b7b45be41e1ffaa47957797222662246811c0';   // v1.2.34 (origin/main bdf2da2)
const EDITS_V14170 = require('./dp2_edits_v14170.json');
const EDITS_V14160 = require('./dp2_edits_v14160.json');
const EDITS_V14150 = require('./dp2_edits_v14150.json');
const EDITS_V14140 = require('./dp2_edits_v14140.json');
const EDITS_V14130 = require('./dp2_edits_v14130.json');
const EDITS_V14120 = require('./dp2_edits_v14120.json');
const EDITS_V14110 = require('./dp2_edits_v14110.json');
const EDITS_V14100 = require('./dp2_edits_v14100.json');
const EDITS_V1490 = require('./dp2_edits_v1490.json');
const EDITS_V1480 = require('./dp2_edits_v1480.json');
const EDITS_V1470 = require('./dp2_edits_v1470.json');
const EDITS_V1460 = require('./dp2_edits_v1460.json');
const EDITS_V1450 = require('./dp2_edits_v1450.json');
const EDITS_V1440 = require('./dp2_edits_v1440.json');
const EDITS_V1430 = require('./dp2_edits_v1430.json');
const EDITS_V1420 = require('./dp2_edits_v1420.json');
const EDITS_V1410 = require('./dp2_edits_v1410.json');
const EDITS_V1400 = require('./dp2_edits_v1400.json');
// v1.4.18 rewrites the self-test of the final decisions, which had not changed since v1.4.0: its old text is not repeated in
// dp2_edits_v14180.json but read from the v1.4.0 hunks
const CORE_V1400 = (() => { const t = EDITS_V1400.map(e => e[0]).find(x => x.includes('function dp2FinalCoreOk_() {')), i = t.indexOf('function dp2FinalCoreOk_() {'); return t.slice(i, t.indexOf('\n}\n', i) + 3); })();
const EDITS_V14180 = require('./dp2_edits_v14180.json').map(([current, previous]) => [current, /^<dp2FinalCoreOk_ of v1\.4\.0, /.test(previous) ? CORE_V1400 : previous]);
const EDITS_V1301 = require('./dp2_edits_v1301.json');
const EDITS_V1300 = require('./dp2_edits_v1300.json');
const EDITS_V1236 = require('./dp2_edits_v1236.json');
const EDITS_V1235 = require('./dp2_edits_v1235.json');
const sha = s => crypto.createHash('sha256').update(s).digest('hex');
function reverse(source, edits, label, pin) {
  let prior = source;
  for (const [current, previous] of edits) {
    assert.equal(prior.split(current).length - 1, 1, 'exactly one approved ' + label + ' hunk: ' + current.split('\n')[0].slice(0, 90));
    prior = prior.replace(current, () => previous);
  }
  assert.equal(sha(prior), pin, label + ' may change only its enumerated hunks');
  return prior;
}
function v14170Source(source) {
  const h = sha(source);
  if (h === V14170_SHA256 || h === V14160_SHA256 || h === V14150_SHA256 || h === V14140_SHA256 || h === V14130_SHA256 || h === V14120_SHA256 || h === V14110_SHA256 || h === V14100_SHA256 || h === V1490_SHA256 || h === V1480_SHA256 || h === V1470_SHA256 || h === V1460_SHA256 || h === V1450_SHA256 || h === V1440_SHA256 || h === V1430_SHA256 || h === V1420_SHA256 || h === V1410_SHA256 || h === V1400_SHA256 || h === V1301_SHA256 || h === V1300_SHA256 || h === V1236_SHA256 || h === V1235_SHA256 || h === V1234_SHA256) return source;
  return reverse(source, EDITS_V14180, 'v1.4.18', V14170_SHA256);
}
function v14160Source(source) {
  source = v14170Source(source);   // 2026-12-28: the v1.4.18 hunks come off first
  const h = sha(source);
  if (h === V14160_SHA256 || h === V14150_SHA256 || h === V14140_SHA256 || h === V14130_SHA256 || h === V14120_SHA256 || h === V14110_SHA256 || h === V14100_SHA256 || h === V1490_SHA256 || h === V1480_SHA256 || h === V1470_SHA256 || h === V1460_SHA256 || h === V1450_SHA256 || h === V1440_SHA256 || h === V1430_SHA256 || h === V1420_SHA256 || h === V1410_SHA256 || h === V1400_SHA256 || h === V1301_SHA256 || h === V1300_SHA256 || h === V1236_SHA256 || h === V1235_SHA256 || h === V1234_SHA256) return source;
  return reverse(source, EDITS_V14170, 'v1.4.17', V14160_SHA256);
}
function v14150Source(source) {
  source = v14160Source(source);   // 2026-12-25: the v1.4.17 hunks come off first
  const h = sha(source);
  if (h === V14150_SHA256 || h === V14140_SHA256 || h === V14130_SHA256 || h === V14120_SHA256 || h === V14110_SHA256 || h === V14100_SHA256 || h === V1490_SHA256 || h === V1480_SHA256 || h === V1470_SHA256 || h === V1460_SHA256 || h === V1450_SHA256 || h === V1440_SHA256 || h === V1430_SHA256 || h === V1420_SHA256 || h === V1410_SHA256 || h === V1400_SHA256 || h === V1301_SHA256 || h === V1300_SHA256 || h === V1236_SHA256 || h === V1235_SHA256 || h === V1234_SHA256) return source;
  return reverse(source, EDITS_V14160, 'v1.4.16', V14150_SHA256);
}
function v14140Source(source) {
  source = v14150Source(source);   // 2026-12-16: the v1.4.16 hunks come off first
  const h = sha(source);
  if (h === V14140_SHA256 || h === V14130_SHA256 || h === V14120_SHA256 || h === V14110_SHA256 || h === V14100_SHA256 || h === V1490_SHA256 || h === V1480_SHA256 || h === V1470_SHA256 || h === V1460_SHA256 || h === V1450_SHA256 || h === V1440_SHA256 || h === V1430_SHA256 || h === V1420_SHA256 || h === V1410_SHA256 || h === V1400_SHA256 || h === V1301_SHA256 || h === V1300_SHA256 || h === V1236_SHA256 || h === V1235_SHA256 || h === V1234_SHA256) return source;
  return reverse(source, EDITS_V14150, 'v1.4.15', V14140_SHA256);
}
function v14130Source(source) {
  source = v14140Source(source);   // 2026-12-13: the v1.4.15 hunks come off first
  const h = sha(source);
  if (h === V14130_SHA256 || h === V14120_SHA256 || h === V14110_SHA256 || h === V14100_SHA256 || h === V1490_SHA256 || h === V1480_SHA256 || h === V1470_SHA256 || h === V1460_SHA256 || h === V1450_SHA256 || h === V1440_SHA256 || h === V1430_SHA256 || h === V1420_SHA256 || h === V1410_SHA256 || h === V1400_SHA256 || h === V1301_SHA256 || h === V1300_SHA256 || h === V1236_SHA256 || h === V1235_SHA256 || h === V1234_SHA256) return source;
  return reverse(source, EDITS_V14140, 'v1.4.14', V14130_SHA256);
}
function v14120Source(source) {
  source = v14130Source(source);   // 2026-12-13: the v1.4.14 hunks come off first
  const h = sha(source);
  if (h === V14120_SHA256 || h === V14110_SHA256 || h === V14100_SHA256 || h === V1490_SHA256 || h === V1480_SHA256 || h === V1470_SHA256 || h === V1460_SHA256 || h === V1450_SHA256 || h === V1440_SHA256 || h === V1430_SHA256 || h === V1420_SHA256 || h === V1410_SHA256 || h === V1400_SHA256 || h === V1301_SHA256 || h === V1300_SHA256 || h === V1236_SHA256 || h === V1235_SHA256 || h === V1234_SHA256) return source;
  return reverse(source, EDITS_V14130, 'v1.4.13', V14120_SHA256);
}
function v14110Source(source) {
  source = v14120Source(source);   // 2026-12-06: the v1.4.13 hunks come off first
  const h = sha(source);
  if (h === V14110_SHA256 || h === V14100_SHA256 || h === V1490_SHA256 || h === V1480_SHA256 || h === V1470_SHA256 || h === V1460_SHA256 || h === V1450_SHA256 || h === V1440_SHA256 || h === V1430_SHA256 || h === V1420_SHA256 || h === V1410_SHA256 || h === V1400_SHA256 || h === V1301_SHA256 || h === V1300_SHA256 || h === V1236_SHA256 || h === V1235_SHA256 || h === V1234_SHA256) return source;
  return reverse(source, EDITS_V14120, 'v1.4.12', V14110_SHA256);
}
function v14100Source(source) {
  source = v14110Source(source);   // 2026-12-05: the v1.4.12 hunks come off first
  const h = sha(source);
  if (h === V14100_SHA256 || h === V1490_SHA256 || h === V1480_SHA256 || h === V1470_SHA256 || h === V1460_SHA256 || h === V1450_SHA256 || h === V1440_SHA256 || h === V1430_SHA256 || h === V1420_SHA256 || h === V1410_SHA256 || h === V1400_SHA256 || h === V1301_SHA256 || h === V1300_SHA256 || h === V1236_SHA256 || h === V1235_SHA256 || h === V1234_SHA256) return source;
  return reverse(source, EDITS_V14110, 'v1.4.11', V14100_SHA256);
}
function v1490Source(source) {
  source = v14100Source(source);   // 2026-11-30: the v1.4.11 hunks come off first
  const h = sha(source);
  if (h === V1490_SHA256 || h === V1480_SHA256 || h === V1470_SHA256 || h === V1460_SHA256 || h === V1450_SHA256 || h === V1440_SHA256 || h === V1430_SHA256 || h === V1420_SHA256 || h === V1410_SHA256 || h === V1400_SHA256 || h === V1301_SHA256 || h === V1300_SHA256 || h === V1236_SHA256 || h === V1235_SHA256 || h === V1234_SHA256) return source;
  return reverse(source, EDITS_V14100, 'v1.4.10', V1490_SHA256);
}
function v1480Source(source) {
  source = v1490Source(source);   // 2026-11-29 (evening): the v1.4.10 hunks come off first
  const h = sha(source);
  if (h === V1480_SHA256 || h === V1470_SHA256 || h === V1460_SHA256 || h === V1450_SHA256 || h === V1440_SHA256 || h === V1430_SHA256 || h === V1420_SHA256 || h === V1410_SHA256 || h === V1400_SHA256 || h === V1301_SHA256 || h === V1300_SHA256 || h === V1236_SHA256 || h === V1235_SHA256 || h === V1234_SHA256) return source;
  return reverse(source, EDITS_V1490, 'v1.4.9', V1480_SHA256);
}
function v1470Source(source) {
  source = v1480Source(source);   // 2026-11-29: the v1.4.9 hunks come off first
  const h = sha(source);
  if (h === V1470_SHA256 || h === V1460_SHA256 || h === V1450_SHA256 || h === V1440_SHA256 || h === V1430_SHA256 || h === V1420_SHA256 || h === V1410_SHA256 || h === V1400_SHA256 || h === V1301_SHA256 || h === V1300_SHA256 || h === V1236_SHA256 || h === V1235_SHA256 || h === V1234_SHA256) return source;
  return reverse(source, EDITS_V1480, 'v1.4.8', V1470_SHA256);
}
function v1460Source(source) {
  source = v1470Source(source);   // 2026-11-25 (afternoon): the v1.4.8 hunks come off first
  const h = sha(source);
  if (h === V1460_SHA256 || h === V1450_SHA256 || h === V1440_SHA256 || h === V1430_SHA256 || h === V1420_SHA256 || h === V1410_SHA256 || h === V1400_SHA256 || h === V1301_SHA256 || h === V1300_SHA256 || h === V1236_SHA256 || h === V1235_SHA256 || h === V1234_SHA256) return source;
  return reverse(source, EDITS_V1470, 'v1.4.7', V1460_SHA256);
}
function v1450Source(source) {
  source = v1460Source(source);   // 2026-11-25: the v1.4.7 hunks come off first
  const h = sha(source);
  if (h === V1450_SHA256 || h === V1440_SHA256 || h === V1430_SHA256 || h === V1420_SHA256 || h === V1410_SHA256 || h === V1400_SHA256 || h === V1301_SHA256 || h === V1300_SHA256 || h === V1236_SHA256 || h === V1235_SHA256 || h === V1234_SHA256) return source;
  return reverse(source, EDITS_V1460, 'v1.4.6', V1450_SHA256);
}
function v1440Source(source) {
  source = v1450Source(source);   // 2026-11-19: the v1.4.6 hunks come off first
  const h = sha(source);
  if (h === V1440_SHA256 || h === V1430_SHA256 || h === V1420_SHA256 || h === V1410_SHA256 || h === V1400_SHA256 || h === V1301_SHA256 || h === V1300_SHA256 || h === V1236_SHA256 || h === V1235_SHA256 || h === V1234_SHA256) return source;
  return reverse(source, EDITS_V1450, 'v1.4.5', V1440_SHA256);
}
function v1430Source(source) {
  source = v1440Source(source);   // 2026-11-17: the v1.4.5 hunks come off first
  const h = sha(source);
  if (h === V1430_SHA256 || h === V1420_SHA256 || h === V1410_SHA256 || h === V1400_SHA256 || h === V1301_SHA256 || h === V1300_SHA256 || h === V1236_SHA256 || h === V1235_SHA256 || h === V1234_SHA256) return source;
  return reverse(source, EDITS_V1440, 'v1.4.4', V1430_SHA256);
}
function v1420Source(source) {
  source = v1430Source(source);   // 2026-11-17: the v1.4.4 hunks come off first
  const h = sha(source);
  if (h === V1420_SHA256 || h === V1410_SHA256 || h === V1400_SHA256 || h === V1301_SHA256 || h === V1300_SHA256 || h === V1236_SHA256 || h === V1235_SHA256 || h === V1234_SHA256) return source;
  return reverse(source, EDITS_V1430, 'v1.4.3', V1420_SHA256);
}
function v1410Source(source) {
  source = v1420Source(source);   // 2026-11-16: the v1.4.3 hunks come off first
  const h = sha(source);
  if (h === V1410_SHA256 || h === V1400_SHA256 || h === V1301_SHA256 || h === V1300_SHA256 || h === V1236_SHA256 || h === V1235_SHA256 || h === V1234_SHA256) return source;
  return reverse(source, EDITS_V1420, 'v1.4.2', V1410_SHA256);
}
function v1400Source(source) {
  source = v1410Source(source);   // 2026-11-16: the v1.4.2 hunks come off first
  const h = sha(source);
  if (h === V1400_SHA256 || h === V1301_SHA256 || h === V1300_SHA256 || h === V1236_SHA256 || h === V1235_SHA256 || h === V1234_SHA256) return source;
  return reverse(source, EDITS_V1410, 'v1.4.1', V1400_SHA256);
}
function v1301Source(source) {
  const h = sha(source);
  if (h === V1301_SHA256 || h === V1300_SHA256 || h === V1236_SHA256 || h === V1235_SHA256 || h === V1234_SHA256) return source;
  return reverse(v1400Source(source), EDITS_V1400, 'v1.4.0', V1301_SHA256);
}
function v1300Source(source) {
  const h = sha(source);
  if (h === V1300_SHA256 || h === V1236_SHA256 || h === V1235_SHA256 || h === V1234_SHA256) return source;
  return reverse(v1301Source(source), EDITS_V1301, 'v1.3.1', V1300_SHA256);
}
function v1236Source(source) {
  const h = sha(source);
  if (h === V1236_SHA256 || h === V1235_SHA256 || h === V1234_SHA256) return source;
  return reverse(v1300Source(source), EDITS_V1300, 'v1.3.0', V1236_SHA256);
}
function v1235Source(source) {
  if (sha(source) === V1235_SHA256 || sha(source) === V1234_SHA256) return source;
  return reverse(v1236Source(source), EDITS_V1236, 'v1.2.36', V1235_SHA256);
}
function v1234Source(source) {
  if (sha(source) === V1234_SHA256) return source;
  return reverse(v1235Source(source), EDITS_V1235, 'v1.2.35', V1234_SHA256);
}
module.exports = { v14170Source, V14170_SHA256, EDITS_V14180, v14160Source, V14160_SHA256, EDITS_V14170, v14150Source, V14150_SHA256, EDITS_V14160, v14140Source, V14140_SHA256, EDITS_V14150, v14130Source, V14130_SHA256, EDITS_V14140, v14120Source, V14120_SHA256, EDITS_V14130, v14110Source, V14110_SHA256, EDITS_V14120, v14100Source, V14100_SHA256, EDITS_V14110, v1490Source, V1490_SHA256, EDITS_V14100, v1480Source, V1480_SHA256, EDITS_V1490, v1470Source, V1470_SHA256, EDITS_V1480, v1460Source, V1460_SHA256, EDITS_V1470, v1450Source, V1450_SHA256, EDITS_V1460, v1440Source, V1440_SHA256, EDITS_V1450, v1430Source, V1430_SHA256, EDITS_V1440, v1420Source, V1420_SHA256, EDITS_V1430, v1410Source, V1410_SHA256, EDITS_V1420, v1400Source, V1400_SHA256, EDITS_V1410, v1301Source, V1301_SHA256, EDITS_V1400, v1300Source, v1236Source, v1235Source, v1234Source, V1300_SHA256, V1236_SHA256, V1235_SHA256, V1234_SHA256, EDITS_V1301, EDITS_V1300, EDITS_V1236, EDITS_V1235 };
