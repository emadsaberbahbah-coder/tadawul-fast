# Commit sheet: the portfolio leg names no holding and leaves no old row (run_dashboard_sync 6.76.0, 11 Dec 2026)

Two faults of the My_Portfolio leg of the sync, both found while building the ledger catch-up (pull request 1231) on 10 and 11 December. Built under the owner's standing instruction to go ahead with the recommended step. Merging is the owner's, and so are the two repository variables named at the end.

## Why

**1. The public run log named holdings.** The repository is public, so the log of every sync is too. The portfolio leg's read-back line ends in a list:

`[OHLC-READBACK v6.41.0] My_Portfolio | prewrite=0/N readback=0/N delta=+0 rows_delta=+0 status=MATCHED | attr(1): <symbol>`

The list names the rows whose Open cell reads back differently from what was written. On the portfolio page every such symbol is a holding.

**2. The leg left old rows under its block.** The leg writes in place (`--no-clear`), because a clear before a failed fetch would lose the page. An in-place write of a shorter block leaves the rows that used to stand under it. After a sale the sold holding stayed on the page, or, since the rows are sorted, an active holding stood twice. The final audit fails on a holding that stands twice. The review of pull request 1231 found this; that change reports the state and names the menu action, it does not cure it.

## What was read first

- The core-pages logs of the last 29 dispatched syncs. Six carried a symbol of the portfolio page in the read-back line, three different symbols in all, each in the form the page gives it (with its exchange suffix). No other line of the leg carried one in those 29 logs. Older logs were not read.
- The code that prints. The same kind of list stands in other lines of the leg and would print when its guard fires: the guards' example lists (`ex: ...`), the manual-cell guard's note (`... for N holding(s) [...]`, which does not name the page), the retire list, error texts. The module has 47 annotation prints, and the uploaded report carries each result's warnings and error.
- `_trim_mode = clear_before_write and _write_then_trim_enabled()`: with `--no-clear` nothing under the block is ever trimmed. The existing trim clears to the end of the sheet and to the right of the table, which is why the portfolio page was kept out of it.
- The workbook's own feeder (`syncLedgerToPortfolio`) removes rows the ledger no longer lists, and refuses when more than two would go at once.
- The three jobs that write the page: `sync-dashboard` and `recover-missing-market-pages` in `daily_sync.yml`, `recover-page` in `page_refresh_recovery.yml`. The catch-up step replays the leg inside the second one.

## What changes

`scripts/run_dashboard_sync.py` 6.76.0.

### HOLDINGS-MASK: the public output prints `[holding]`

What the process knows to be on the portfolio page is kept in memory for the life of the process: the ledger's active symbols, the rows the leg writes, the rows it reads under its block. Nothing is written anywhere.

Those symbols are replaced by `[holding]` in the three public channels:

| Channel | How |
|---|---|
| the log | one filter on the log handlers; it rewrites the message, the exception text and the stack text |
| annotations (`::warning::...`) | the module's `print` passes the same mask; with nothing registered it is the built-in `print` |
| the uploaded report | `TaskResult.to_dict()` masks the warnings and the error of the portfolio page's result |

The filter is put on the handlers by the run, once its tasks are known and before any of them starts. Importing the module changes no handler.

Where it applies:

- **A run of the portfolio page alone**: every line. This is the leg the workflows run, and the catch-up's replay.
- **A run of several pages**: every line the portfolio page's own task logs (a context variable; the tasks of one run do not see each other's), and every line that names `My_Portfolio`. A market page that lists the same symbol among its own examples is left as it is.

What is matched:

- a symbol as the page gives it, in any letter case;
- its code before the exchange suffix, standing alone, when it is a number, or capitals that are not an ordinary word of a log line.

The last limit is deliberate. A code such as `ALL`, `ON`, `KEY` or `A` is also a word the log prints. Replacing the word where it stands would point at the holding instead of hiding it. Such a holding is masked in the page's form only. The list of ordinary words is in the code (`_HOLDINGS_PLAIN_WORDS`).

The registry holds 50,000 forms, above the largest cohort the ledger rebuild accepts (20,000) and the rows a read under the block can return. Should it ever fill, the mask fails closed: every capital token with an exchange suffix is then replaced in the lines in scope, whether it is known or not.

The count stays: `attr(1): [holding]`. The names stay where they are private: the workbook's `_Run_Log` row of the same read-back is unchanged.

A run that writes the page says once which lines it masks:

`[HOLDINGS-MASK v6.76.0] on | scope=every line of this run`

`TFB_SYNC_HOLDINGS_MASK` is on by default. `0`, `false`, `off` or `no` prints as 6.75.0 did.

### PF-TAIL: the rows under the portfolio block

After a complete, ledger-sourced, in-place write of the page:

1. The rows under the block are read: one read, the block's own columns, starting on the block's last row. That row must be found where it was written. If it is not, nothing under it is judged.
2. If a row with a symbol stands there, the ledger is read again, at that moment.
3. Each row is sorted:

   | Row | Meaning | Action |
   |---|---|---|
   | duplicate | the block already holds its symbol | clear |
   | stale | the ledger does not list it as active now | clear |
   | kept_new | the ledger lists it now and the block does not hold it | keep |
   | no symbol | a note, or anything else | never touched |

   A `kept_new` row is a holding recorded after the leg read the ledger, the case of 10 December. The next write places it.
4. Under `enforce` the rows to clear are cleared, and only within the block's columns. More than `TFB_SYNC_PF_TAIL_MAX` rows (default 3) are not cleared: that many at once is not a day's trading. Then the rows are read once more and what is left is counted.

It runs before the read-back, so the read-back reads the page as the leg leaves it.

`TFB_SYNC_PF_TAIL`: `off` (the script's default, and any other value) makes no read; `observe` reads and reports; `enforce` clears. The workflows pass `observe`.

One line in the log, with counts and sheet rows only:

`[PF-TAIL v6.76.0] My_Portfolio | mode=enforce block_rows=N | rows_below=1 (duplicate=1 stale=0 kept_new=0 unknown=0) other_rows=0 | cleared sheet rows R; remaining=0`

One line in the workbook's `_Run_Log`, which names the symbols, when rows with a symbol were found.

It is fail-open. It never changes the result's status, the rows written or the exit code. What it cannot judge it leaves:

| Case | Outcome |
|---|---|
| the rows could not be read | nothing cleared, a warning |
| the block's last row is not where it was written | nothing cleared, a warning |
| the ledger is not readable at that moment | nothing cleared, a warning |
| more rows than the bound | nothing cleared, a warning |
| the clear fails | the write stands, a warning with the error's type only |
| the clear did not take, or the rows could not be read again | a warning that says which |

`SheetsWriter.clear_ranges` is new. It takes closed rectangles only (`A12:DR13`) and refuses anything open-ended, so it can never become the clear-to-the-end of `clear_from`.

### Workflows

- `daily_sync.yml` 1.0.20 and `page_refresh_recovery.yml`: the three jobs that write the page pass `TFB_SYNC_HOLDINGS_MASK` (default `1`), `TFB_SYNC_PF_TAIL` (default `observe`) and `TFB_SYNC_PF_TAIL_MAX` (default `3`). No step changes. The catch-up step's replay runs inside one of these jobs and has the same settings.
- `ci.yml` 1.1.158: the new test file runs in the lean lane.

## What does not change

- The fetch, every guard, the write, the status stamp and the exit code. With `TFB_SYNC_PF_TAIL` unset and the mask turned off, the leg is 6.75.0: a test pins the same reads, the same page and the same line.
- The market pages. Their lines are not masked, and the tail runs for `My_Portfolio` only.
- The workbook's `_Run_Log`: every line there keeps its names.
- No function was removed. Seventeen module-level names were added, and one method.

The log tags carry the script version, so `[UPSTREAM-VERDICT v6.75.0]`, `[STATUS-STAMP v6.75.0]` and `[STAMP-REPAIR v6.75.0]` now read `v6.76.0`.

## Limits, said plainly

- **The logs already published stay as they are.** This change stops new lines. The six logs read, and any older one that carries the line, keep it until their runs' logs are deleted. Deleting them is the owner's decision.
- The mask knows symbols, not company names. No line of the leg printed a holding's name in the logs read.
- A holding whose bare code is an ordinary capital word is masked in the page's form only (above).
- Text a library writes straight to the terminal, past logging and past this module's `print`, is not seen.
- The number of holdings stays in the log, as before (`rows=N`, `sourced N active holding(s)`).
- `portfolio_ledger_catchup` keeps its own filter over the replay's output. It is not changed here.

## The first push and its review

The first push of this change was not right in three places. All three are corrected in the second commit.

| Found by | What | Correction |
|---|---|---|
| CI, `tests/test_no_import_side_effects.py` | the filter was put on the root logger's handlers when the module was imported; the tree's rule is that an import changes no logging | the run installs it; a test of its own now says so |
| the automated review (P2) | the registry kept 500 symbols and would have printed the 501st | 50,000, one pattern per 400 forms, and a fail-closed rule if it ever fills |
| the secret scanner | a made-up value in the new test file was read as a credential | it was no credential; the test now uses the wording the redaction suites use |

That CI test was the one failure of the whole suite on the first push (9,852 passed, 48 skipped). It was not in the files run before the push, because it names no file: it imports every test module. The scanner's mark sits on the first commit; a squash merge does not carry that commit.

## Tests

- `tests/test_sync_portfolio_mask_and_tail.py`: 43 test functions, 65 cases. Every symbol is invented. The task runner, its guards, its read-back, the ledger reader, the coverage audit and `clear_ranges` are the production code; only the backend and the Sheets service are in memory. The page is a real grid: a write lands in place, a read answers the rectangle asked for, a clear empties cells.
  - the mask: page forms in any case, bare codes, ordinary words left alone, longer tokens, decimals and dates left alone; what the registry accepts; a cohort of 1,400 masked whole, symbol by symbol; a full registry failing closed; the scope in a mixed run, inside the page's own task and in a portfolio-only run; the switch;
  - the three channels: the handler filter (message, exception text, stack text, a message that is an object, a record that cannot be formatted), under the secret-redaction formatter too, and an import that puts nothing on a handler (a fresh process); the annotations; the report, with the secret redaction still applied;
  - the production leg with the read-back on: the 10 December line reads `attr(3): [holding], [holding], [holding]`, nothing public carries a symbol or a bare code, and the `_Run_Log` row still names them; with the switch off the line is 6.75.0's;
  - a leg stopped by the manual-cell guard, in a run that is not portfolio-only: the guard's note names no holding in the log or the report;
  - the production run (`main_async`, `--keys MY_PORTFOLIO --no-clear`) after a sale: the log, the report file and the terminal carry no symbol; the row is cleared;
  - the tail: a duplicate after a shorter block, a sold holding left under the block, observe, a page with nothing under it (one read, no second ledger read), a holding bought while the leg ran (kept), the bound and its setting, an unreadable ledger, unreadable rows, a note without a symbol, a clear that fails, a clear that does not take, a re-read that fails, a write that did not land whole, the clearing path, holdings named by the caller, another page, a block that starts at another cell, a last row that is not where it was written, a sheet whose grid ends with the block;
  - the final audit's own code on the page: FAIL with a duplicate before, PASS after;
  - the read-back reads `rows_delta=+1 status=ROWS_DELTA` without the tail and `rows_delta=+0 status=MATCHED` with it;
  - the three jobs pass the three settings, and the ledger rebuild is armed nowhere else.
- The portfolio suites pass unchanged: `tests/test_portfolio_active_targets.py` and `tests/test_portfolio_ledger_catchup.py` (173 cases).
- `scripts/harness_w1a6.py --deterministic`: 94 of 94.
- Every test file that touches the sync script, the two workflows, `ci.yml` or the deployment verifier, 180 files: 4,764 passed, 29 skipped, none failed.
- Version pins moved to 6.76.0 in seven older sync suites and in `scripts/verify_deployment.py`; the windows five of them read of the script's head were widened for the new section.
- Function inventory against main: none removed.

### Mutation run

123 changes were made to the new code, one at a time, from a green base.

| Area | Mutants |
|---|---|
| what the mask matches and what the registry accepts and holds | 25 |
| scope, switch, report, filter, install, print, the seams in the task and the run | 38 |
| the tail's gate, bound, plan and ranges | 21 |
| the tail after the write (place, reads, order of decisions, clear, re-read, lines) | 28 |
| the call site, `clear_ranges`, the `_Run_Log` line, the version | 11 |

The first full run killed 98 of 106. The eight survivors showed one condition that could not matter (removed from the code), and seven missing cases: the secret redaction on warnings, a message that is an object, a handler added after import that is first in line, the block's own letter case, each half of "the write was complete" on its own, and the `_Run_Log` line called with nothing found. After the read was moved to start on the block's last row, its mutants were added, 113 in all; one survived (a last row without a symbol) and got its case. After the review the patterns, the capacity and the install were rewritten and their mutants with them, 123 in all; one survived (a form lost at the edge of a pattern) and the cohort test now checks every symbol. All 123 now fail at least one test.

## For the owner

1. Merge the pull request. Nothing is needed for the mask: it is on from the next sync.
2. Read-back after the next sync, in the portfolio leg's log:
   - `[HOLDINGS-MASK v6.76.0] on | scope=every line of this run`
   - the read-back line ends in `attr(N): [holding]...` or carries no `attr` at all
   - `[PF-TAIL v6.76.0] My_Portfolio | mode=observe block_rows=N | rows_below=0 other_rows=0 | nothing under the block`, or a `would clear` line with counts
3. When that line has been seen once, set the repository variable `TFB_SYNC_PF_TAIL` to `enforce`. Until then nothing is cleared.
4. Decide whether the logs of the past runs that carry the line are to be deleted.
5. Rollback: `TFB_SYNC_PF_TAIL=off`, `TFB_SYNC_HOLDINGS_MASK=0`, or `git revert`.
