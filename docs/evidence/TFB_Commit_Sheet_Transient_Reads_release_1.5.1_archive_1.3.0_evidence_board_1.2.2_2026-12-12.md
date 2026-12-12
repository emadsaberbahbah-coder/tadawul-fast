# Commit sheet: three readers that gave up at the first passing fault (12 Dec 2026)

release_decision_feed 1.5.1, archive_to_bigquery 1.3.0, evidence_board 1.2.2.

Built from the owner's word of 12 December 2026, 11:19 Riyadh: make the full review and do the required improvements. The review read every workflow run from Friday 20:00 UTC to Saturday 08:20 UTC: 315 runs, three of them red. All three were a read that met a fault which was gone minutes later, and a script that asked once or twice within seconds.

## The three runs

| Run | When (UTC) | What it met | What the script did | What it cost |
|---|---|---|---|---|
| Release 48868573911 | 11 Dec 20:25, one minute after the evening sync ended | "TimeoutError: The read operation timed out" on the key-block read | one retry 5 s later, the same answer, exit 3 | nothing was released until a scheduled slot ran 110 minutes later |
| BigQuery Archive 48931287178 | 12 Dec 04:32, with about twenty other jobs in the three minutes after the morning sync | HTTP 429 "Read requests per minute per user" on sixteen of eighteen tabs | gave each tab up at once | the day's archive held 2/18 tabs until a second run 70 minutes later |
| Selection Audit 48937853068 | 12 Dec 05:44 | "ReadTimeout ... bigquery.googleapis.com ... (read timeout=120)" | asked once | nothing written; the same audit had run clean an hour before |

No decision was lost: the release went out late, the archive was completed by the next run and the audit is a shadow page. But a red run that is no fault hides the red run that is one, and the release delay moved the evening feed by almost two hours.

## What changes

**`scripts/release_decision_feed.py` 1.5.0 -> 1.5.1.** A read that times out gets `TIMEOUT_RETRIES = 2` more tries, after `TIMEOUT_WAITS = (30, 60)` seconds. These are the waits `scripts/sheets_quota.READ_WAITS` gives every other reader of the workbook (measured on 9 Dec: a workbook that has just been written answered no read for about seven minutes). Both reads use it: the release read and the writer-start supersede read. `may_retry_read(exc, tries)` allows the second retry; `read_retry_wait(exc, retry)` takes the number of the retry. Unchanged: the quota answer (two retries, 65 s each), every other transient fault (one retry after `TFB_RELEASE_READ_RETRY_S`, 5 s), a layout or auth fault (none). `TFB_RELEASE_READ_RETRY_S = 0` still means "do not wait" for a fault that is not the quota answer. No write is retried. Three bounded reads and both waits fit the job's 30-minute limit.

**`scripts/archive_to_bigquery.py` 1.2.0 -> 1.3.0.** `read_tab()` reads a tab again after a quota answer (65 s, 65 s), a passing server fault (15 s, 30 s) or a read that got no answer (30 s, 60 s): the rule of `scripts/sheets_quota.wait_for_read`, at most `READ_RETRIES = 2` more times a tab. The run as a whole waits at most `READ_WAIT_BUDGET_S = 600` seconds this way, so a workbook that stays shut still ends the run in bounded time with the unread tabs listed, as before. A refusal that will not pass (a range it cannot parse, no permission) is raised at once with the 1.2.0 words. The refusal is now a `SheetReadError` (a `RuntimeError`) that carries the API's answer, so the shared rule can read the status. Reads only; no BigQuery load is repeated. The log gives each wait: `<tab>: HTTP 429 - waiting 65 s, then try 2 of 3`.

**`scripts/evidence_board.py` 1.2.1 -> 1.2.2.** `bq_query()`, the SELECT-only reader that sixteen other scripts share, asks again after a call that got no answer, a dropped connection or an HTTP 429/500/502/503/504 from BigQuery: `BQ_RETRY_WAITS = (15, 45)` seconds, two more tries at most. A query BigQuery refuses (bad SQL, no permission, another 4xx) and one that did not finish inside its own wait are not asked again. The statement check that lets only a SELECT run is before the loop and unchanged. No page, query or figure changes.

**What does not change.** No pick, size, level, decision or page content. No workflow, variable or schedule. `scripts/sheets_quota.py` is unchanged (1.2.0).

**Existing tests edited, because the behaviour they pinned is the behaviour changed:** in `tests/test_release_decision_feed.py`, "two time-outs fail closed" is now "two dropped connections fail closed" (three time-outs are in the new file), the time-out's wait reads 30 s and its retries two; in `tests/test_evidence_board.py`, an HTTP 500 on the result read is asked again and an HTTP 401 is added as the refusal that is not. Version pins moved in four more test files and in `scripts/verify_deployment.py`. `ci.yml` 1.1.163 adds the two new test files to their lanes.

## Checks

- `tests/test_release_read_timeout_v151.py`: 9 functions, 12 cases. The rule and its waits against the shared helper; the base wait of 0; the release read and the supersede read through two time-outs (the waits asked for are 30 and 60) and through three (exit 3, no write); a dropped connection keeps one retry; the quota answer is as before.
- `tests/test_transient_reads_20261212.py`: 24 functions, 59 cases. The archive: each kind of passing fault with its own waits; a refusal raised at once; the shared budget; the morning of 12 Dec played again (every tab meets the quota once, the run ends 3/3 with the same rows loaded); a workbook that stays shut (bounded waits, failed tabs listed); one tab refused while the others load. The BigQuery reader: what passes and what does not; asked again once and twice; three lost answers end it; a refused query, a query that did not finish and a statement that is not a SELECT are never asked again.
- 46 undo checks, each removing or reversing one part of the change: 46 fail a test.
- Release, archive, quota, Evidence Board and Selection Audit suites: pass. Whole suite: see the pull request.

## Read-back after the merge

- The next release whose first read times out: `"read_retries": 2` in the result line and a release on the same run; none may occur for days.
- The next archive run that meets the quota: `waiting 65 s, then try 2 of 3` lines and `done: 18/18 tab(s)`.
- Any of the seventeen BigQuery readers on a lost connection: `BigQuery: ReadTimeout - waiting 15 s, then try 2 of 3`.

## Not in this change

The cause behind the archive's quota answers is the burst itself: about twenty jobs start within three minutes of the sync and read one workbook through one service account. Spreading them is a larger change to the workflow chain and is listed in the review for its own pull request.
