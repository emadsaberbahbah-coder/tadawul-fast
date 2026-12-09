# Commit sheet: the decision audit waits out a passing fault, and an audit's fatal is named in the log (9 Dec 2026)

Scripts: `audit_decision_surface_freshness` 1.3.3, `audit_full_refresh_coverage` 1.3.5, `finalize_decision_publication` 1.2.1, `release_decision_feed` 1.4.4.

This is the next item of the accepted small-fix list: the release run retries a read the workbook did not answer in its decision audit, and prints the reason when an audit ends on a fatal. Built under the owner's standing instruction to go ahead with the recommended step. Merging is the owner's.

## What the live runs showed

Read on 9 Dec from the run logs. The decision feed was last released on 8 Dec 07:49 Riyadh (run 47989443572); that release expired at 14:24. The 14:18 slot was a green deferral with no release. The four release runs after it ended red.

| Run | Riyadh time | Outcome | Reason in the log |
|---|---|---|---|
| 48112890908 | 8 Dec 20:00 | refused | `newer_run` |
| 48189750231 | 9 Dec 02:45 | refused | `newer_run` |
| 48216826204 | 9 Dec 05:54 | refused | `newer_run` |
| 48302226056 | 9 Dec 15:30 | not accepted | audit exit codes `[0, 3]`, blocker `decision_failed`, `"fatal": null` |

The first three are correct refusals. The syncs of that evening ended red, so the feed cell carried the veto of a later sync run than the newest verified source run, and there was nothing to release. The sync was fixed on the morning of 9 Dec (6.74.0 and the busy-read fix). This change does not touch those refusals.

The fourth is the one this change is about. It was the first release after a clean sync, about a minute and a half after the sync's own final audit had passed `[0, 0]` on the same workbook.

- At 15:31:03 the coverage audit printed "Sheets transient fault reading Market_Leaders!A1:EZ20050: HttpError; waiting 65 s, then try 1 of 2". A wait of 65 s is the wait for the per-minute read quota. It read again and passed (exit 0).
- The decision audit read the workbook in the same second. It ended exit 3 with no finding and no run stamp.
- The release was refused. The log said `decision_failed` and `"fatal": null`.

**One thing is inferred, not read.** The decision audit's own reason is nested in the release artifact, and the artifact could not be opened from this session. The code gives exit 3 with no finding in three ways: a live read that raised, a `_Status` grid that could not be parsed, and an approved scope that could not be loaded. The last two had just passed in the sync's final audit. The first is the one that fits a quota answer in the same second. The new log line will say which it is the next time, by itself.

## Why it failed

The two audits of the final verdict run side by side. The coverage audit has waited out a quota answer or a passing 5xx since 1.3.3 (20 Nov). The decision audit had no wait at all: one failed read ended it "live read failed", exit 3, not executable.

The log could not say so. `"fatal"` at the top of the result is the release script's own fault. An audit's fatal sits inside `audits.<name>`, and since it has no finding, the finding codes of `finalize_decision_publication` 1.2.0 printed nothing either.

## What changes

### 1. The decision audit reads through the coverage audit's waited read (1.3.3)

`_read_range` now calls `audit_full_refresh_coverage._read_with_retry`. There is one implementation, used by both audits. A passing fault is waited out and the range is read again, at most twice. Any other error, and a third fault, ends the audit exactly as before: fatal, exit 3, not executable.

### 2. Both audits wait on the same four faults (coverage 1.3.5)

The waited read asked `sheets_quota.wait_for_transient`. It now asks `sheets_quota.wait_for_read`, the rule for a read that `sheets_quota` 1.2.0 added this morning.

| Fault | Waits | Before, coverage audit | Before, decision audit |
|---|---|---|---|
| per-minute read quota (HTTP 429) | 65 s, 65 s | waited | fatal |
| passing server fault (HTTP 500, 502, 503, 504) | 15 s, 30 s | waited | fatal |
| a read that timed out | 30 s, 60 s | fatal | fatal |
| the busy workbook's "Requested entity was not found" (HTTP 404) | 30 s, 60 s | fatal | fatal |

The last two are what the workbook answered for seven minutes after a large write on 9 Dec 07:14. Only a read is ever waited on. No write is retried anywhere.

### 3. An audit that ended on a fatal is named in the log (finalize 1.2.1, release 1.4.4)

New pure helpers in `finalize_decision_publication`: `audit_fatals(result)` and `fatal_label(text)`.

- The sync's final audit prints `[FINAL-DIAG] audit fatal: decision: live read failed: HttpError (quota answer)`.
- The release run prints `[RELEASE-DIAG] audit fatal: ...` with the same words, and its result carries them under `audit_fatals`.
- A result with no such fatal prints and carries exactly what it did before. The one-line JSON at the end of each log has the same keys.

The label is made for a public log. It keeps the audit's own words and the fault's type, at most two parts, and names the kind of fault (quota answer, passing server fault, no answer in time, busy workbook). It never prints the fault's message, which can carry a link, a project number or a workbook value. A part with a bare number in it is dropped.

## How long a run can wait

Each read already gets four quick tries inside the Sheets reader, seconds apart. They fall inside one quota minute, which is why the quota answer got through them on 9 Dec. The waits of this change come on top of those tries.

| Case | Added wait for one range |
|---|---|
| quota | 65 s, then 65 s |
| server fault | 15 s, then 30 s |
| time-out or busy workbook | 30 s, then 60 s, plus the time each unanswered try takes |

The ranges of one audit are read side by side, and so are the two audits, so a run waits about this long once, not once per range.

The last row is the long one. The Sheets client gives up on a read after 60 s by default and the reader tries four times, so in a workbook that answers nothing at all, one range can take about 13 minutes before the audit gives up. That is the price of getting through a workbook that is busy for a few minutes, as on 9 Dec 07:14.

- The release job's limit is 30 minutes. The sync's final job has 70.
- A refused or failed release writes nothing, and a run the job limit stops has written nothing either: acceptance is the last step.
- In the sync's final audit the structural witness must be at most 600 s old when the audits end. It was about 35 s old in the 15:29 run of 9 Dec, so a quota or server wait fits. A workbook that answers nothing for ten minutes would use the witness up, and the run would then fail closed and name the witness. That is the same outcome as the fatal it has today, later.

## What does not change

- No gate, rule, floor, finding or exit code. A refused release writes nothing, as before.
- A fault that does not pass still fails closed.
- The three refusals above (`newer_run`) are still red on a scheduled slot.
- No workflow file changes, apart from the test lane in `ci.yml`.
- No variable is added. Rollback is `git revert`.

## Tests

- `tests/test_decision_audit_read_retry.py`: 13 test functions, 16 cases, all on synthetic sheets and values. It runs in the lean lane (`ci.yml` 1.1.154).
  - the four faults and their waits, at most twice, any other error at once;
  - the live decision audit on a synthetic workbook passes through a quota minute on several reads, and reads no range more often than it must;
  - a fault that does not pass ends the audit closed, with the same fatal text;
  - the coverage audit waits on the same faults, and both audits call one function;
  - the label on real fault texts: no link, no number, no symbol;
  - the verdict of 9 Dec is rebuilt and gives the release run's six reasons, word for word;
  - the two log lines, and that a result with no fatal is printed and written as before.
- Version pins updated in four older test files and in `scripts/verify_deployment.py`.

### Mutation run

21 changes were made to the new code, one at a time. Each one failed at least one test.

| Area | Mutants | Killed |
|---|---|---|
| the waited read (used, rule, retries, wait) | 6 | 6 |
| the label (parts, numbers, plain words, kind, time-out by type, empty) | 7 | 7 |
| which fatal is read, and in what order | 3 | 3 |
| the two log lines and the result key | 5 | 5 |

One mutant survived the first pass: nothing tested a bare number in the middle of a part. Three cases now do.

## For the owner

1. Merge the pull request. Nothing else is needed.
2. The next release slot after the merge uses it (03:45, 08:30, 13:45, 15:45, 20:45, 23:45 Riyadh).
3. Read-back: a release that meets the quota now shows "Sheets transient fault reading ..." for the decision audit's ranges too and goes on. If an audit still ends on a fatal, the log names it in one line.

Still open from the same list: a `readiness_committed` field in the sync result.
