# Commit sheet: 05_Refresh.gs 1.21.0 [REFORMAT-RESUME] and 01_Menu.gs 2.20.4

Date: Sun 6 Dec 2026, early morning, Riyadh.

## Why

'Reformat All Sheets' formats every supported page in one execution. Together the pages take longer than Apps
Script's 6-minute limit, so the run was killed in the middle of a page and the last pages kept the old format. The
workaround was 'Apply Format To Current Page' on each remaining page by hand. The menu still said "All supported
sheets were reformatted." whatever happened, failed pages included.

## What changes

1. **A time budget per run** (05_Refresh.gs 1.21.0). Script Property `REFORMAT_ALL_BUDGET_S` holds the budget in
   seconds: default 240, bounds 60 to 330.
   - A page starts only if the time already used, plus the slowest page so far times 1.15, fits the budget. Before
     any page has run, 45 s stands in for the slowest page.
   - The first page of a run always starts, so every run makes progress.
2. **A cursor.** When a run stops early, Script Property `REFORMAT_ALL_CURSOR` keeps three things: the next page, the
   page list and the time.
   - The next run continues there, but only if the page list is the same and the cursor is less than 24 hours old;
     otherwise it starts from the first page.
   - A finished run deletes the cursor.
3. **Honest reporting.**
   - A stopped run logs `Reformat all sheets paused: ...` with the number of pages left and the page to continue
     from, and sets the status `REFORMAT_ALL_PARTIAL`.
   - A finished run that had resumed adds "(continued from page n of m)".
   - The result gains `partial`, `startIndex`, `nextPage`, `remaining` and `failedPages`.
   - A page that failed in an earlier run of the same pass is kept in the cursor. The run that finishes the pass names
     it in its log and status and returns `ok: false` with it in `failedPages` (Codex review on #1193).
4. **The menu message comes from the result** (01_Menu.gs 2.20.4).
   - A stopped run says how many pages are left and asks to run the action again.
   - A finished run with failed pages, from this run or an earlier one of the pass, names them.
   - The menu structure, titles and other actions are unchanged.

A run from the first page that finishes in time is the 1.20.0 run: same pages, log lines, statuses and result keys.

## Proof

| Check | Result |
|---|---|
| Harness | `tests/test_refresh_v1210_reformat_resume.js` runs the REAL files in a vm against the 1.20.0 file, which is rebuilt through `tests/js/refresh_history.js` (SHA-256 pinned): 11/11, three identical runs. The checks: golden negative, stop and resume over four runs with every page formatted once, the first page always running, unusable cursors, failed pages (also across runs), budget bounds, the admission rule, no Script Properties, and the menu messages. |
| Older harness | `tests/test_refresh_v1200_failed_ledger.js` now tests the rebuilt 1.20.0 file through the same chain: 11/11. |
| Mutants | 14 hand mutants: first page not guaranteed, no budget, page list unchecked, no cursor age limit, cursor never deleted, slowest page untracked, cursor ignored, default page time, menu hiding failures, menu fixed message, cursor dropping failures, `ok` ignoring earlier failures, the completion log hiding them, the menu ignoring `failedPages`. 14 of 14 caught. |
| Syntax | 05_Refresh.gs parses as ES5 (acorn, ecmaVersion 5), and so does the new menu block. `tests/js/apps_script_syntax.test.js` compiles all 34 sources; global names stay unique (`tests/test_gas_global_names_unique.py`). |
| Inventory | 05_Refresh: +6 functions (`reformatBudgetMsCore_`, `reformatAdmitCore_`, `reformatCursorStartCore_`, `reformatCursorFailedCore_`, `reformatCursorJsonCore_`, `reformatProps_`), 0 removed. 01_Menu: +1 (`menuReformatMessageCore_`), 0 removed. |
| CI | `ci.yml` runs `tests/test_refresh_v1210_reformat_resume.py` beside the 1.20.0 harness. The CI version header is left for the PR that bumps it next, to avoid a header conflict. |

## Owner steps

Merge, then paste the two files into the Apps Script project, or ask Claude to paste them from the browser and
check that the live files match main. No Script Property is required; `REFORMAT_ALL_BUDGET_S` is optional.
