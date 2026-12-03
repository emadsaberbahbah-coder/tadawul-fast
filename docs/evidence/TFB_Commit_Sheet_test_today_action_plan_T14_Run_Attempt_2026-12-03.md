# TFB Commit Sheet — test fix: T14 no longer depends on which CI attempt runs it

Date: 2026-12-03 · Test only: no script, workflow or production change.

## Why
Owner, 3 Dec 2026 18:36 Riyadh: run 47135261728 (PR #1155) shows failure. Its third attempt failed one test in two jobs, `tests/test_today_action_plan.py::test_t14_the_live_page_is_archived_with_its_own_words`: `'555-3' == '555-1'`.

`scripts/plan_archive.py` writes the run id as `<GITHUB_RUN_ID>-<GITHUB_RUN_ATTEMPT>` (attempt 1 when unset). The test set `GITHUB_RUN_ID` but not the attempt, so it read the CI's own `GITHUB_RUN_ATTEMPT`: 1 on a first run, 3 on the third attempt. The test passes on every first attempt and fails on every re-run, whatever the change under test. The same commit's push run, and main's run after the merge (47137245480, all jobs green), passed.

The third attempt was a re-run started by Claude after the first two attempts were cancelled.

## What
The test pins `GITHUB_RUN_ATTEMPT=1` with `monkeypatch`, beside the `GITHUB_RUN_ID` it already pinned.

## Evidence
- Before: `GITHUB_RUN_ATTEMPT=2` or `3` → 1 failed; unset or `1` → passed.
- After: `tests/test_today_action_plan.py` and `tests/test_plan_archive.py`, 67 passed with the attempt unset, 1, 2 and 3.
- CI attempt 3 of run 47135261728 ran the whole suite on a re-run (8,756 passed): this was the only test that depended on the attempt.

## Rollback
`git revert`.
