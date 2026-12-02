# TFB Commit Sheet — daily_plan 1.23.0 [SEAT-WAIT] (a name the main page has not sized waits)

Date: 2026-12-02 (Wednesday) · Lane: GitHub Actions (Daily Plan) · Gate: `TFB_PLAN_SEAT_WAIT`, **off in the code, observe in the workflow** — one label and one run-log line of counts; in observe no pick, size or reason changes · No Render change · No Apps Script change

## Why
Owner, 2 Dec 2026 at 16:07 Riyadh, pasting the Top_10_Investments page: "Still this page is not showing any investment which should be aligned to show that there is one opportunity need to buy".

The main page held the day's pick as a research seat: FAST-TRACK, day 2 of 3, sizing suspended. Its ticket was 0, its shares 0, and the feed line read "0 EXECUTABLE TICKETS + 2 FAST-TRACK (SIZING SUSPENDED) + 5 GRACE-HELD". The plan bought the same name that day. Only row 3 and the FINAL DECISION column, 30 columns to the right, said so.

The cause is two rules on one name. The main page sizes a fast-track name once it is confirmed. `engine_deferral()` reads a held research seat as a label, never as a reason to wait, so the plan buys before that. The same happened on 29 Nov with two names. `31_Final_Decision_Column` 1.5.0 then greyed the page's sizing and marked it as research: that explained the gap and did not close it.

There are two ways to make the pages agree: the page shows the plan's buy, or the plan waits for the page. This build is the second.
- The page's Ticket SAR and Shares are read as the engine's own record by the shadow board, the selection scorer, the consistency check, Decision Pages v2 and the pre-open check. Writing the plan's order into them would mix the plan's decisions into the engine's track record.
- Waiting gives one rule for both pages. A fast-track name is sized when it is confirmed, and the plan buys it that day.

## What
**`scripts/daily_plan.py` 1.23.0**
- `seat_unsized(label)`: the seat state of an `engine_deferral()` label when the main page holds the name as a research seat it has not sized yet (fast-track with its sizing suspended), else ''. A grace-held seat (confirmed before, missed since) and every other state are not "not sized".
- **[SEAT-WAIT] `TFB_PLAN_SEAT_WAIT = off | observe | on`.**
  - **observe** writes one label: "[observe] seat wait: the main page has not sized this seat (fast-track (sizing suspended)) - would wait".
  - **on** makes the name wait with the reason "main page seat not sized yet: ...", after the currency and re-entry rules and before the earnings rule.
- **The run log** gives counts only: "seat wait <mode>: N qualified name(s) on a main-page seat not sized yet; M of them a pick today".

**`.github/workflows/daily_plan.yml`** 1.20.0 maps the variable to `observe`. **`scripts/verify_deployment.py`** pins 1.23.0. **`.github/workflows/ci.yml`** 1.1.120 runs the new test file.

## What it would have done on 2 Dec
The 2 Dec ticket reads "main page seat: fast-track (sizing suspended)". With the switch on, that name would have waited, so the plan would have given no buy and both pages would have said the same. It enters the plan on the day the main page confirms and sizes it, if it still qualifies then. The same name also failed the re-entry test of 1.22.0 that day: it stood below the price it was last bought at.

## Evidence
- `tests/test_daily_plan_v1230_seat_wait.py`: 6 tests, S1 to S4, W1, K1 (which seat states count; observe against off; on, and what it leaves alone; off as it was; a whole run in observe and in on; the settings, the workflow, the pin, the CI lane).
- Hand mutants: 21 of 21 killed.
- Off is 1.22.0: `decide()` over 3,000 random cases whose qualified rows carry fast-track and grace seats among their reasons, the reader over 3,000 random ledgers, and six whole runs with the gate unset, off and misspelt: 0 differences.
- The Daily Plan suites with the forecast record, call outcomes and paper book: 246 passed. `ruff`: clean. Workflow audit: 0 errors, 0 warnings.

## Not covered
- How plan picks made on a not-yet-sized seat did against those made on a sized one has not been measured. The observe label is the record that measurement will read.
- On, the plan can give fewer picks. On a day when every qualified name is a fast-track seat, it gives none until the main page confirms one. That is the main page's own pace (three days).
- The page itself is unchanged. Its research sizing and the plan's order still stand apart until the switch is on.

## After the merge
The next cut writes the label on any such name and prints the count line. No pick or size changes while the variable is `observe`.

## Rollback
Repository variable `TFB_PLAN_SEAT_WAIT=off`, or `git revert`.
