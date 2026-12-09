# Commit Sheet — validate_dashboard 1.3.6 + sheets_quota 1.2.0: a read the busy workbook did not answer is waited out (9 Dec 2026)

## Why

Sync run 48220463249 (9 Dec 2026, 06:23 Riyadh) wrote all 6,567 Global_Markets rows. The workbook then answered no
read for about seven minutes (07:14 to 07:21 Riyadh). The global-markets leg's validator read the page back in
that window:

| Time (Riyadh) | Read of `Global_Markets!A1:DZ20025` |
|---|---|
| 07:17:49 to 07:18:49 | time-out |
| 07:18:49 to 07:19:50 | time-out |
| 07:19:50 to 07:20:50 | time-out |
| 07:20:53 | HTTP 404 "Requested entity was not found" |

The four tries are those of the Sheets service itself, a few seconds apart. Since 1.3.5 the validator waits
out a quota answer (429) and a passing server fault (5xx). Neither a time-out nor that 404 is one of them, so it
did not wait. The read fell back to 8 logical engine rows, `scope.coverage` read "UNKNOWN literal-sheet extent"
(FAIL, exit 2), the leg went red, and the tracker step that follows it (`if: success()`) was skipped for that run.
The final job read the same page thirty minutes later, all 6,567 rows, with no failed check.

## What changes

`scripts/sheets_quota.py` 1.2.0 adds three pure helpers, for a read only:

- `is_read_timeout(e)`: a call that ended without an answer (a socket or client time-out, by type, name or text).
- `is_busy_not_found(e)`: the Sheets answer "Requested entity was not found". Any other 404 text is not it.
- `wait_for_read(e, n)`: the wait of `wait_for_transient` for a quota answer or a passing server fault, and
  `READ_WAITS` (30 s, then 60 s) for those two. Anything else gets None.

`wait_for_transient`, `wait_for` and `call` are unchanged, so no existing caller changes. A write must not use
`wait_for_read`: a write that timed out may have landed.

`scripts/validate_dashboard.py` 1.3.6: `_transient_wait` asks `wait_for_read`. Both literal reads (every page, and
the decision surface) wait for those two answers inside the same two further tries (`READ_RETRIES`). With a
sheets_quota older than 1.2.0 the waits are those of 1.3.5. Checks, statuses, thresholds and exit codes are
unchanged. A workbook that stays busy still fails, and a wrong spreadsheet ID fails after 90 seconds of waits
instead of at once.

## Tests

- `tests/test_validator_read_busy_workbook.py` (16 cases, lean lane): the helpers; the reads of 9 Dec (a time-out,
  then the 404, then the page: PASS, exit 0); one unanswered read of each kind; a workbook that stays busy (exit 2);
  another 404 and every other error (not retried); mixed answers sharing the two tries; the decision surface read;
  an older helper; versions, manifest, CI list and purity.
- Mutation run: 19 changes, 19 fail the suite.
- The 1.3.5 suite (`tests/test_validator_transient_read.py`) and the sheets_quota suites pass unchanged apart from
  the version pins.

## Rollback

`git revert` of this change.

## Not in this change

The News Gate run of 07:08 Riyadh failed in the same window on its own reads and write (time-outs of 120 s). Its
next run, started at 07:21, succeeded. Its write block appends to four tabs, so it is not retried as a whole here.
