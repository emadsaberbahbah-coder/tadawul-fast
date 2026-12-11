# Commit sheet: the daily brief is never uploaded (daily_brief.yml, 11 Dec 2026)

A privacy fault found on 11 December during the sweep of the files the workflows upload. Built at once and on its own. Merging is the owner's.

## Why

The repository is public, so the files its workflows upload are public: any signed-in GitHub user can download them from the run's page.

`daily_brief.yml` had a step "Upload rendered brief (for the record)". On every run it uploaded `daily_brief.html` and `daily_brief.pdf` as the artifact `daily-brief-<run>`, kept 14 days. The workflow runs four times a day.

The brief is the owner's own report. By the script's own code its portfolio table has one row per holding with the symbol, the quantity, the average cost, the value and the return, and its header carries the book's value.

## What was read first

- `daily_brief.yml`: the upload step, `if: always()`, on scheduled and manual runs alike.
- `scripts/run_daily_brief.py`: the file written to `--out` is the e-mail's own HTML; the PDF is written beside it; section 2 of the PDF is the per-holding table.
- The repository's artifact list: 36 unexpired `daily-brief-<run>` artifacts on 11 December, the latest from that day's runs. Names and sizes only were read. A file could not be opened from the build session, so its content is stated from the code.
- `weekly_brief.yml` and `digest.yml`: they upload nothing.

## What changes

`.github/workflows/daily_brief.yml`:

- The upload step is removed. The e-mail is the record.
- The brief is rendered to `$RUNNER_TEMP/daily_brief.html`, outside the workspace, so no later step can pick it up by a workspace path. The script writes its PDF beside it.
- A manual preview renders and reports how many bytes it wrote. It e-mails nothing and uploads nothing. To read a preview, run with `send=true`: the e-mail is private.

No script changes. The e-mail, its attachment, the schedule and the secrets are untouched.

## Limits

- **The 36 artifacts already uploaded stay public until they expire or are deleted.** Deleting them is the owner's decision; it was asked for on 11 December.
- Two log lines of the brief script are left for the sweep's next change: a failed news lookup prints its symbol, and the "emailed" line prints the recipients (GitHub masks a secret's exact value, which covers a single recipient).

## Tests

`tests/test_public_log_privacy.py`, two new cases (24 in the file):

- no upload step of any workflow has a path that names a brief or a digest, and the three workflows that compose a message to the owner upload nothing at all;
- the daily brief is rendered under `RUNNER_TEMP`, not into the workspace.

Putting the upload back in three forms (the old step, a workspace path, another artifact name) fails a test each time. The workflow, flag, brief and privacy suites: 493 passed.

## For the owner

1. Merge. Nothing to set. The next run uploads nothing.
2. Decide on deleting the 36 existing `daily-brief` artifacts.
3. Rollback: `git revert` (not advised).
