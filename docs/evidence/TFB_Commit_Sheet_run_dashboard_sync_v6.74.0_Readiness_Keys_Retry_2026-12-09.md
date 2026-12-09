# Commit Sheet — run_dashboard_sync 6.74.0: the readiness keys survive a busy workbook (9 Dec 2026)

## Why

Three production syncs in a row ended red at "Verify final decision publication" with the same eight Top_10
findings, and no decision feed was released from 8 Dec 14:18 Riyadh until the next clean sync:

| Run | Started (Riyadh) | Global_Markets stamp | Readiness write | Handshake |
|---|---|---|---|---|
| 47978373896 | 8 Dec 06:23 | first try | written one second later | Top_10 receipt at 1,208 s |
| 48047782012 | 8 Dec 14:14 | second try (a read time-out first) | "could not read _Status L:M - TimeoutError" | no receipt in 1,750 s |
| 48141297972 | 8 Dec 22:22 | second try | same line | no receipt in 1,751 s |
| 48220463249 | 9 Dec 06:23 | second try | same line | no receipt in 1,754 s |

The cause is one line. After the page tasks, `_write_upstream_verdict` reads `_Status!L1:M60` once. In the three
red runs that read timed out while the workbook was busy after the Global_Markets write, and the function
returned. Nothing after it could work:

1. `TFB Feed Global_Markets` and `TFB Upstream Feed Diagnostic` kept the run before.
2. The cockpit's early Top_10 render needs `UPSTREAM_READY | run=N` and four page keys naming run N, so it was never
   planned. The handshake waited 30 minutes for a receipt nobody was going to write.
3. The final job published `decision_failed`. Release After Sync stopped at its first poll with
   `gm_feed_not_this_run`. Each scheduled release read the cohort from the Global_Markets key, found the veto naming
   a newer run and refused `newer_run`.
4. On 9 Dec the board rendered on its 08:07 clock and the surface audit that followed found nothing wrong
   (run 48231826529, both receipts verified, no finding). The data was good; the key that names the run was missing.

On 9 Dec the workbook answered no read from about 07:14 to 07:21 Riyadh: the stamp's first read, this read, three
reads of the leg's validator and two reads of the News Gate all timed out, and the validator's fourth read was
answered HTTP 404 "Requested entity was not found" on the workbook the run had just written. The stamp has retried
since 6.70.2 and is repaired at the end of the run since 6.72.0. This read was the one left with a single attempt.

## What changes

`scripts/run_dashboard_sync.py` 6.74.0:

- The read of the key block and the writes after it are one unit, `_write_upstream_verdict_once` (the 6.73.0 body,
  unchanged in what it reads, checks and writes). `_write_upstream_verdict` tries the unit again on a transient
  failure: a time-out, a reset, HTTP 429 or 5xx (`_is_transient_write_error`), or the busy workbook's
  "Requested entity was not found".
- `TFB_SYNC_VERDICT_RETRIES`: attempts in all, default 6, clamped 1..8. 1 is the single attempt of 6.73.0.
- Waits of 5, 15, 30, 60 and 90 seconds between attempts.
- `TFB_SYNC_VERDICT_DEADLINE_S`: retry budget, default 720 s, clamped 0..900, counted from the first failure. No new
  attempt starts once that time plus the next wait passes it. Six attempts that each time out after 120 s end about
  15 minutes after the first began; the leg's timeout is 115 minutes against a measured 65.
- Every attempt reads the block again and writes each key in place, so a write whose answer was lost is found, not
  written twice. The page keys keep the time of the first attempt that read the block.
- A non-transient error (a layout fault, a permission answer) stops at once, as before. The layout self-check
  refusal is not retried.
- A unit that heals prints `::notice:: ... readiness keys for run N written on attempt K of M`. A unit that still
  fails prints the 6.73.0 `::warning::` and one `::error::` line that names the run and the consequence. The exit
  code is unchanged: the write is still fail-open.

`.github/workflows/daily_sync.yml` 1.0.18: both page-writing jobs map the two variables with those defaults.

No page, score, gate, receipt rule, audit or release rule changes. The final veto is never written or replaced by
this path, on any attempt.

## Tests

- `tests/test_sync_verdict_retry.py` (42 cases, lean lane): a read that heals on the third attempt; a read that
  never answers; the budget at 720, 300, 290 and 0 seconds with 120-second time-outs; non-transient errors; the single
  attempt of 6.73.0; a key write whose answer was lost; a write that never lands; the busy 404; both clamps; the
  page-key time across attempts; the final veto across attempts; a failed page that still downgrades a non-final
  feed once the block is read; the self-check refusal; version pins and both workflow mappings.
- The suites that exercised the 6.73.0 writer pass unchanged: `tests/test_sync_publication_clock.py`,
  `tests/test_release_decision_feed.py`, and `scripts/harness_w1a6.py --deterministic` (94 of 94).
- Mutation run: 38 changes to the new code, 38 fail the suite.
- No function was removed (AST inventory before and after); seven names were added.
- Version pins moved to 6.74.0 in the older sync suites and in `scripts/verify_deployment.py`.

## Rollback

The Repository Variable `TFB_SYNC_VERDICT_RETRIES=1` (one attempt, the 6.73.0 behaviour with one more log line), or
`git revert` of this change.

## What this does not change

The workbook still stops answering reads for several minutes after the Global_Markets write. The write itself took
its usual time in the red runs; what changed on 8 Dec is how long the workbook stays busy after it, and this change
does not explain that. It makes the sync wait for the workbook instead of leaving the run unnamed.
