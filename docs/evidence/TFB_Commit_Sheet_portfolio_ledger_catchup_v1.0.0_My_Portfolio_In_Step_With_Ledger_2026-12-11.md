# Commit Sheet — portfolio_ledger_catchup 1.0.0: My_Portfolio catches up with the ledger before the final audit (11 Dec 2026)

## Why

The 22:22 Riyadh sync of 10 Dec 2026 (run 48627356032) ended red at "Verify final decision publication" with
`coverage_failed`. The decision feed was not promoted and the digest that followed read NOT ACTIONABLE. Every page
had been written and no page needed recovery.

| Time (Riyadh) | Job | What the log says |
|---|---|---|
| 22:23:46 to 22:24:07 | Data Sync (core-pages), portfolio leg | `[PAGE-VERDICT] page=My_Portfolio status=success ... sourced N active holding(s) from _Portfolio_CostBasis` |
| 22:24 to 23:15:33 | Data Sync (global-markets) | the long leg of the run |
| 23:15:37 to 23:16:25 | Recover missing market pages | "All required market pages refreshed; inline recovery not needed" |
| 23:16:27 to 23:25:02 | Verify final decision publication | `My_Portfolio: FAIL, rows=N ... active ledger symbols missing: 1 symbol(s) ...; missing/non-positive quantity: 1 symbol(s) ...; missing/non-positive cost: 1 symbol(s) ...` |

The ledger `_Portfolio_CostBasis` is kept by hand. Entries were recorded in it after the portfolio leg had read it
and before the final audit read it again, an hour later. The page carried the same number of rows as the ledger had
active holdings at both reads, and the fingerprint of the active ledger that the final audit printed is that of the
ledger after the entries (checked against the owner's own record, which is not shown here). So the three failure
lines are one holding: active in the ledger at 23:24 and not on the page built at 22:24. The page was right when it
was built. The page and the ledger were read an hour apart.

Nothing in the run looks at the two again between the portfolio leg (the first step of the first leg) and the final
audit (the last job).

## What changes

New script `scripts/portfolio_ledger_catchup.py` 1.0.0, run as one step at the end of the recovery job.

- It reads `_Portfolio_CostBasis` and `My_Portfolio` with the coverage audit's own reader and judges them with the
  audit's own functions (`ledger_symbols`, `audit_grid`), under a rule that keeps only the ledger comparison. "In
  step" is therefore what the final audit tests: an active ledger holding that the page lacks, or that has no
  positive quantity or no positive cost on the page. The clock of the page and its name and price coverage stay with
  the final audit.
- `TFB_PORTFOLIO_CATCHUP` selects what it does when one of the three is found:
  - `observe`: one line "would replay", a report, no write.
  - `enforce`: one replay of the sync's own portfolio leg, the command the core-pages leg runs first in every sync
    (`run_dashboard_sync.py --keys MY_PORTFOLIO --start-cell A1 --no-clear`), then one more read. The report says
    whether the page is in step.
  - `off`, or any other value: nothing is read.
- The replay needs `TFB_PORTFOLIO_REBUILD` on, which the recovery job already sets; without it the step reports and
  does not replay. It is bounded by `TFB_PORTFOLIO_CATCHUP_TIMEOUT_S` (default 600 seconds, clamped 60 to 1800).
- Rows the replay cannot remove. The leg writes in place (`--no-clear`) and does not clear below its block, so a
  rebuild with fewer holdings leaves the old last rows. Such a row is counted and never called in step:
  - a holding the ledger no longer lists as active: the audit warns on it and does not fail;
  - a second row of an active holding, when the shorter block moved up over it: the audit fails on a duplicate
    symbol. The state is `stale_rows` before a replay and `replayed_stale_rows_remain` after one (review finding P2
    on #1231: the first version called that page in step).
  The report names the action that removes them: workbook menu Portfolio Ledger > Sync Portfolio from Ledger.
- Every outcome exits 0. An unreadable ledger, an unreadable page, a failed or timed-out replay and an unexpected
  error are outcomes in the report and a `::warning::` line. The final audit is unchanged and stays the only judge.

`.github/workflows/daily_sync.yml` 1.0.19: the step "Bring My_Portfolio in step with the ledger" sits after
"Recover only pages that did not refresh" and before the uploads. It maps `TFB_PORTFOLIO_CATCHUP` (default here
`observe`) and the timeout, carries `continue-on-error: true`, and has no `if:`, so it runs only when the supersede
step and the recovery before it succeeded, like every writer of that job. `portfolio-ledger-catchup.json` joins the
recovery artifact.

`.github/workflows/ci.yml` 1.1.157: the new suite runs in the blocking lean lane.

No page, score, gate, receipt rule, audit threshold or release rule changes. No Apps Script file changes. No Render
deploy is needed.

## What the log shows

```
[PF-CATCHUP v1.0.0 observe] before: state=out_of_step | ledger active=N (sha256 <12 characters>) | page rows=N | to cure=1 (missing from page=1, no quantity=1, no cost=1) | on page, not active in ledger=1 | on page more than once=0
[PF-CATCHUP v1.0.0 observe] outcome: would_replay
[PF-CATCHUP v1.0.0 observe] The next sync rebuilds My_Portfolio from the ledger; to bring it in step now: workbook menu Portfolio Ledger > Sync Portfolio from Ledger.
```

In `enforce` one line announces the replay before the leg's own output, and the lines above are followed by
`replay of the portfolio leg: exit=0 timed_out=false`, an `after:` line and `outcome: in_step_after_replay`.

The same lines go to the step summary. The fingerprint is the one the final audit prints (`active_holdings`: count
and sha256), so the two reads of one run can be compared: when they differ, the ledger changed again after this step.

## Public repository

The script prints and writes counts and that fingerprint only. No holding symbol, quantity or cost is in the log,
the report, the annotation or the step summary, and an error is named by its type, not its text. The replayed leg's
output is printed with every symbol of the ledger and of the page replaced by `[holding]`: the leg's read-back line
can name a symbol of the page it wrote. The leg's own JSON report stays on the runner and is not uploaded.

## Tests

`tests/test_portfolio_ledger_catchup.py`, 107 cases, in the lean lane. Every symbol, quantity and price is synthetic.

- The comparison against the real final-audit rule on eleven page and ledger states: the state is `out_of_step`
  exactly when the rule fails on one of its three ledger lines, `stale_rows` exactly when it fails on a duplicate
  symbol alone, `in_step` only when it fails on neither, and the five counts are the audit's.
- The 10 Dec case end to end with the production portfolio runner (`run_dashboard_sync._run_one_task`, the harness
  of `tests/test_portfolio_active_targets.py`): a page built from the ledger, then one holding sold and one bought in
  the ledger. The final audit fails with the three lines of the run. `observe` launches nothing and changes nothing.
  `enforce` launches the leg once with the sync's command, the leg asks the backend for the new active set, and the
  final audit then passes on the page with no warning.
- Two holdings sold and one bought, with the production runner and an in-place write: the shorter block leaves a
  second row of an active holding, the outcome is `replayed_stale_rows_remain` and the final audit fails on the
  duplicate, as the report says it will.
- No replay without the rebuild switch or a backend; none for an unreadable or empty ledger or an unreadable page; a
  failed, timed-out or crashing replay and a read that fails after it are outcomes, never errors; a passing read fault
  is waited out by the audit's own read (30 and 60 seconds, the production rule).
- Privacy on all eleven states in both modes: report, log lines, annotation and step summary carry no symbol, bare
  code, quantity or cost of the synthetic workbook.
- The redactor; a real child process printed through it (exit code and output); a child that hangs stopped at the
  bound.
- `main()` exits 0 on every path, including an unexpected error and a report that cannot be written.
- The workflow: the step's place, its two mappings, `continue-on-error`, no `if:`, the artifact line, that no other
  job or workflow runs the script, and that the replay's flags are those of `run_sync_group "--no-clear"`.
- The gate takes explicit words only; the rebuild switch is read exactly as `_portfolio_rebuild_enabled` reads it.

Also run, unchanged and green: the 30 other suites that read `daily_sync.yml`, `tests/test_full_refresh_coverage.py`,
`tests/test_inline_page_recovery.py`, `tests/test_portfolio_active_targets.py` and
`tests/test_portfolio_blank_fee_witness.py` (1,069 passed and 15 skipped, beside the 107 of the new suite).

Mutation run: 45 changes to the new script, 45 fail the suite. The run starts from a green suite.

## Arming (the owner's steps)

1. Merge. `observe` is live with the next sync; no variable is needed for it.
2. Read one sync: the recovery job's step "Bring My_Portfolio in step with the ledger" prints the
   `[PF-CATCHUP v1.0.0 observe]` lines. `outcome: in_step` on a quiet day is the expected line.
3. Then set the repository variable `TFB_PORTFOLIO_CATCHUP` = `enforce`.

## Rollback

Repository variable `TFB_PORTFOLIO_CATCHUP=off`, or `git revert` of this change.

## What this does not change

- The window is narrower, not closed. The final audit job waits for the cockpit render before it reads: about eight
  minutes on 10 Dec, 35 at most. A ledger entry made in that wait is still seen by the audit and not by the page.
  Before this change the window was the whole run, about an hour.
- A replay rewrites My_Portfolio after the legs. The cockpit pages are rendered by Apps Script from the workbook;
  whether a render that began in the same minute reads the page before or after the replay is not controlled here.
  The final audit judges the cockpit as it finds it, as it does after a recovery replay.
- In `enforce`, the replay is a sync process like any other: it stamps My_Portfolio and writes the run's readiness
  diagnostic again from the page keys already on `_Status`, with the same run id.
- An old row left below the block by a `--no-clear` write is still removed only by the workbook's own ledger sync.
  This change counts it, names that action and does not call the page in step while a holding is on it twice. The
  cure belongs in the portfolio leg itself (a clear below the block after a ledger-sourced write), which would serve
  every sync and not only a replay; it is not part of this change.
- The digest and the run verdict message are unchanged. A run that still ends red says so as before.
