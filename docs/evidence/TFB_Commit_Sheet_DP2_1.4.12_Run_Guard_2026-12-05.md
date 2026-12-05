# Commit sheet: 27_Decision_Pages_v2 1.4.12 [RUN-GUARD]

Date: Sat 5 Dec 2026, evening, Riyadh.

Owner's request (17:52): review every Google Apps Script file from the browser, update any part that still needs it,
and check that everything works.

## The review

**The live project matches main.** The bound project has 35 files: 34 `.gs` files and `zz_Property_Tool`. Each file was
read from the editor and hashed (SHA-256 of the text). All 35 match `main` at cb48861, apart from a trailing newline.
The names in the file list match each file's own header, and the editor showed no unsaved change.

**The project runs.** Over 7 days the project ran 10,562 executions. The error rate was 0.64%, between 0.4% and 0.9% a
day. All 17 triggers ran on schedule. Their error rates:

- 15 triggers are at 1.1% or less. Their failures are Google-side: "We're sorry, a server error occurred", "Service
  unavailable: Spreadsheets", or a storage read error. Each clears at the next tick.
- `refreshPortfolioDecision` shows 14.29%: one Google server error in 7 runs.
- `buildDecisionPagesV2` shows 11.32%: the 6-minute limit. This file fixes it.

**Two other findings need no change:**

- The two failed `tfbManualRefresh` runs of 16:53 and 16:54 were started with Run in the editor. That function is not
  wired to any menu item or trigger. It stops on purpose when Script Property `TFB_MANUAL_REFRESH_HANDLER` is unset
  (`11_Manual_Refresh_Coordinator`: the handler is checked before any pause state is created).
- Twelve global function names are declared twice. All 12 are in the reviewed list of
  `tests/test_gas_global_names_unique.py`. The live file order gives the same winner as the alphabetical order for each
  of them.

## Why

`buildDecisionPagesV2` stopped at the 6-minute limit on 16 hourly runs from 1 Dec 03:40 to 5 Dec 01:40 (Riyadh). The
1.4.11 step lines in the Cloud logs show where each run was when it stopped:

| Where the run stopped | Runs | What the step lines show |
|---|---|---|
| After both pages were done or skipped, in the stale-row flags step | 6 | The page steps ended at 160-334 s. The flags step had no budget; twice it ran about 200 s on its own. |
| Inside the run's first page (Top_10_Investments_v2) | 9 | The price-history step ended at 93-157 s, against about 55 s on a normal run. The page did not finish. |
| Inside a second page that the run budget had admitted | 1 | Started at 256 s, still running at 360 s. |

A run stopped while a page is drawing leaves that page partly drawn until the next run.

## What changes in 1.4.12

The new rules apply in a "both pages" run only: the render-priority path or the run-budget path of
`buildDecisionPagesV2`, which is what the hourly trigger and the menu's "Refresh both" use. Script Property
`DP2_RUN_GUARD` controls them; it is on by default, and 0 / off / false / no gives the 1.4.11 run.

**(a) A page is cleared only when its drawing can finish.**

- The run's first page clears and draws only when its drawing step starts within `DP2_RUN_DRAW_START_MAX_S` seconds.
  The default is 150 and the range is 30-330; this is the same limit the v1.3.0 slot builds used.
- The second page draws only when the time already used, plus its own longest recent drawing time x 1.15, fits under
  330 s. While no drawing time is recorded, 90 s is assumed.
- When a page is kept, nothing on it is cleared and the previous page stays. The page is stamped as tried, as a failed
  page already is, so the other page goes first at the next run. No build time is recorded for it.
- A run whose first page was kept is a slow run. It builds no second page and makes no flags pass.
- Each drawing time is recorded in `DP2_PAGE_MS` under keys `pd_draw` and `t10_draw` (the last 5). Each drawing writes
  a `draw start` step line.

**(b) The stale-row flags step fits the limit.** This step keeps the live red-row rule in place on the four market
pages.

- It runs at most once every 6 h in these runs. Script Property `DP2_FLAGS_AT` records the time of its last full pass.
- It starts only when no more than 240 s have been used.
- It skips the red-row count, which nothing in the run shows. The menu item "Market pages — flag unread rows red" still
  counts.
- It checks no further market page once 330 s are passed. One step line is written per market page.
- `DP2_FLAGS_AT` is stamped only after all four pages were checked.

**Unchanged:** a page built from the menu always draws, the slot trigger keeps its own rule, and the legacy order is
not touched. `dp2SelfTest` gains one line: "run guard (DP2_RUN_GUARD): on · recorded draws … · stale-row flags every
6 h · core ok". Nothing on either page changes when a page is drawn.

## Files

| File | Change |
|---|---|
| apps_script/27_Decision_Pages_v2.gs | 1.4.11 -> 1.4.12 (13 hunks, tests/js/dp2_edits_v14120.json) |
| tests/js/dp2_history.js | rebuilds v1.4.11 by reversing the v1.4.12 hunks (SHA-256 pinned); the chain reads on from it |
| tests/test_dp2_v14120_run_guard.js / .py | new: 8 checks + 16 mutants |
| tests/test_dp2_v14110_step_log.js | reads the v1.4.11 file from the history chain |

## Evidence

- `test_dp2_v14120_run_guard.js`: PASS 24/24. All 16 mutants are killed.
  - G6 proves that `DP2_RUN_GUARD` off is the v1.4.11 run. It runs the rebuilt v1.4.11 file and the new file side by
    side and compares pages, toasts, properties, market-page calls and step words, for five spellings of "off" and four
    run shapes.
  - Against the v1.4.11 file, the harness fails 7 of its 8 checks, as it should.
- Every older Decision Pages harness passes on the rebuilt history.
- The syntax of every versioned Apps Script source passes, and so do the global-name checks.

## Deploy

1. After the merge, Claude pastes `27_Decision_Pages_v2.gs` into the Apps Script project in the connected browser.
2. Claude checks the SHA-256 of the pasted text against the merge commit, and checks that the editor shows no unsaved
   change.
3. The next hourly run's Cloud log must read `[DP2 1.4.12] … draw start` for each page drawn.

No trigger, property or token change is needed. `DP2_RUN_GUARD` is on when the property is absent.

Rollback: set Script Property `DP2_RUN_GUARD` = off, or re-paste 1.4.11 from the commit before the merge.
