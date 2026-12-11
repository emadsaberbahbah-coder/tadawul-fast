# Commit sheet: a key-block read that got no answer waits as the audits do (release_decision_feed 1.5.1, 11 Dec 2026)

Found in the one-time audit of 11 Dec 2026 (21:25 UTC / 12 Dec 00:25 Riyadh). Merging is the owner's.

## Why

Release Decision Feed run 48868573911 (dispatched 11 Dec 20:25 UTC / 23:25 Riyadh) ended red:

    "outcome": "layout_fault", "reasons": ["layout_or_read_failed"],
    "fatal": "TimeoutError: The read operation timed out"

The run started one minute after Release After Sync 48868445175 had released the
feed from the 19:22 UTC sync, so the workbook (about 30 MB) was still settling
after that sync's writes. The 1.4.1 rule gives a timed-out read **one** retry
after `TFB_RELEASE_READ_RETRY_S` (5 s). The retry fell inside the same busy
period and timed out too. Same failure class as 18 Nov (the reason 1.4.1 exists).

The two audits that run beside the release already wait out the same fault
through `scripts/sheets_quota.wait_for_read`: 30 s, then 60 s, at most twice
(`audit_full_refresh_coverage` 1.3.5, `audit_decision_surface_freshness` 1.3.3).
The release was the one reader still on the 5 s schedule.

No data was harmed. The run failed closed and wrote nothing, and the release
before it had already published the feed.

## What changes

**`scripts/release_decision_feed.py` 1.5.0 -> 1.5.1.** This covers both the release path and the supersede path.

| Fault on the key-block read | 1.5.0 | 1.5.1 |
|---|---|---|
| Time-out (`sheets_quota.is_read_timeout`) | 1 retry after 5 s | up to 2 retries after max(5 s, 30 s), then max(5 s, 60 s) |
| HTTP 429 quota | 2 retries, 65 s each | unchanged |
| Connection reset, 5xx | 1 retry after 5 s | unchanged |
| Layout, auth, permission | none | unchanged |

Reads only. A write is never retried. No gate, rule, audit, value, slot or exit code changes.

Switch: environment `TFB_RELEASE_READ_TIMEOUT_WAIT`. The default is on; `0`, `off`, `false` or `no` restores 1.5.0 exactly.
The worst-case extra time is about 90 s of waiting plus two more read time-outs. That fits well inside the
job limits (30 min for release_decision_feed and 65 min for release_after_sync).

## Tests

- New `tests/test_release_read_timeout_wait.py`, added to the lean CI lane. It covers the schedule, a longer operator wait, quota and other faults unchanged, the switch off restoring 1.5.0, and the one-argument call.
- New case `n30b` in `tests/test_release_decision_feed.py`, on the release harness. Two time-outs then a clean read lead to a release with waits of [30, 60]. Three in a row fail closed with zero writes. The release path waits the same schedule.
- The case `n30` now pins the 1.4.1 schedule under the switch off. The case `n31` follows the new timeout wait. The version pins moved (`verify_deployment.py` and four test files). No assertion was weakened.
- Every suite that touches the release script or `sheets_quota`: 131 + 299 passed, 14 skipped (local, Python 3.13).

## Rollback

Revert the commit, or set `TFB_RELEASE_READ_TIMEOUT_WAIT=0` in the release step's environment.
Nothing needs to be deployed to Render: this script runs only in GitHub Actions.
