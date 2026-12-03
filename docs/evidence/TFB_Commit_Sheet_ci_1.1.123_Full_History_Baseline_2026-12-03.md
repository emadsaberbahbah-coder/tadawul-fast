# TFB Commit Sheet — ci.yml 1.1.123 [HISTORY] (the tests against an older revision run in CI; seven had been failing unseen)

Date: 2026-12-03 (Thursday) · Lane: tests and CI only · No production file changes · No gate · No Render change · No Apps Script change

## Why
Owner, 3 Dec 2026 at 11:54 Riyadh, with an external implementation brief: check it, then plan its execution. The brief reports a baseline of 72 passed and 3 failed on five test files with the Git history available, and says a shallow checkout hides the three. It asks for baseline parity before any edit.

The check on main `df4e210`:

- The 72 and 3 are reproduced. The three are the calendar off-parity cases of `tests/test_calendar_last_report_a4.py`. The log's version tag is the only difference: the test normalised `v1.3.0` and the script has been 1.3.1 since 25 Nov.
- The cause is wider than the three. `ci.yml` checked out at the default depth of 1 in every job. 20 test files read another revision of the repository through git, and the cases that compare with a pinned older revision of main skip when it is not in the clone. So every one of them was skipped in CI, in the blocking lanes as well.
- The whole suite with the history: 8 failed, 8,616 passed, 64 skipped. With a shallow clone: 1 failed, 104 skipped. So 40 more cases run with the history, 33 pass and 7 fail. The eighth failure is a library-version case on the build machine that also fails there on main.

## What
**The seven, each read before it was changed. None is a fault in a production file.**

| Case | What it had compared | Finding | Reconciled as |
|---|---|---|---|
| `test_calendar_last_report_a4` L3, 3 gates | the off run against the v1.1.4 base, the tag normalised as the literal `v1.3.0` | the literal was not moved when the script became 1.3.1 | the tag is each copy's own `__version__`; every other byte of the log, the reads, the update request and the return code must still match |
| `test_daily_sync_stamp_budget` B4 | the head's workflow, less its mapping, against the base | 13 later commits changed the workflow (new inputs and steps, a timeout, a run name, the schedule trigger removed) | read at the change's own commit `b5f5ff7f`, with a golden negative; the head's mapping stays B1's |
| `test_fw2_stale_pe` W1b | the same, for the v6.71.0 mapping | the same | read at the change's own commit `d1f71d88`; the head's mapping stays W1's |
| `test_fw2_stale_pe` A1b | every line added since the base to four files, as ASCII | a later workflow step was named with a symbol | the lines the change added are the diff base to `d1f71d88`: 407 lines, one non-ASCII (the title line it allows) |
| `test_track_performance_v6530_archive_bar` N2 | base lines removed at the head, at most 16 | v6.55.1 of 18 Nov replaced five more (the capacity limit's docstring and two defaults) | the bound is the count itself, 15 + 5; "no function gone" and the set of new functions are unchanged |

**`.github/workflows/ci.yml` 1.1.123.** The whole-suite job and the three blocking lanes that name such tests (lean-unit, contract, heavy) check out with `fetch-depth: 0`. The lean lane also runs the new harness.

**`tests/test_ci_full_history.py` 1.0.0 (new).** H1 finds the test files that run git themselves. H2 holds every `ci.yml` job that runs one of them, or the whole tests directory, to a full checkout. H3 is the golden negative (no depth, 1, 50). H4 fails, in those jobs on GitHub Actions, when the clone is shallow. H5 checks that every pinned revision resolves when the history is there.

## Evidence
- The four reconciled files with the history: 139 passed (7 failed before).
- Each re-anchored comparison holds at its own commit and has a subject: B4's and W1b's workflows differ from the base only by the mapping, and differ from it without the strip.
- Hand mutants, 9 of 9 killed:
  - a changed log line in the calendar script's off run fails L3, and so does the same tag on both sides;
  - one base line more removed from the tracker fails N2 (none removed passes);
  - the change's commit set to the base fails B4, and W1b and A1b; the stripped base compared with itself fails B4's golden negative; the old title literal fails A1b;
  - the depth removed from the whole-suite job, or set to 1 in the contract lane, fails H2.
- The whole suite with the history after the change: 1 failed (the library-version case), 8,630 passed, 65 skipped. The 14 more passes are the seven reconciled cases and seven of the harness; its eighth case, H4, runs only in CI.
- `ruff --select E9,F63,F7,F82`: clean. Workflow audit: 0 errors, 0 warnings.

## What changes for the next change of these scripts
The comparisons against an older revision now run in the blocking lanes. A change that alters what one of them pins (a log line of an off run, a function added to a script whose new functions are listed) fails CI until the test is updated with it. That is what these cases were written for; until today nothing ran them.

## Not covered
- **The other workflows that run tests** (`tests.yml` and six more) still check out at depth 1. They run single files and still skip any case that needs the history.
- **The history readers that take their revision from an environment variable** run only when it is set. H5 checks the 15 revisions pinned in the files themselves.
- **The cost of the full checkout** is one fetch of about 34 MB a job.

## Rollback
`git revert`. The seven cases then skip in CI again, as before.
