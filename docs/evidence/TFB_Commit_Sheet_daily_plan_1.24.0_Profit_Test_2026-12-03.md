# TFB Commit Sheet — daily_plan 1.24.0 [PROFIT-TEST] (the re-entry test reads the chance of profit)

Date: 2026-12-03 (Thursday) · Lane: GitHub Actions (Daily Plan) · Gate: `TFB_PLAN_REENTRY_BASIS`, **price in the code (1.22.0), profit in the workflow**; the test's own mode is unchanged (`TFB_PLAN_REENTRY_TEST`, observe in the workflow) — labels and run-log counts only · No Render change · No Apps Script change

## Why
Owner, 2 Dec 2026 at 16:27 Riyadh: "more attractive" means a higher credibility of making a profit, not only the price; profit is what matters.

1.22.0 passed a name back after a loss when its price stood above the price it was last bought at. A higher price is not a higher chance of profit. A name can trade higher and still belong to a kind of call that has not made money.

## What
**`scripts/daily_plan.py` 1.24.0**
- `reentry_basis()`: `TFB_PLAN_REENTRY_BASIS = price` (the code's default, 1.22.0) `| profit`.
- `entry_reads(rows)` (pure): for each name, the one-month record reading on the plan row of its newest bought lot. That row is the newest EXECUTED pick in the ledger's 30 days, and the reading is parsed from its honest 1M label.
- `profit_test(now, then, price, paid, unsized, k)` (pure) returns PASS, FAIL or UNREAD with words that name every number:
  1. **The losing streak** is unchanged from 1.22.0 and read first.
  2. **The record now.** The Forecast_Record row of buy calls like it at one month (`honest_read`) needs:
     - at least `TFB_PLAN_REENTRY_ROSE_MIN` (55) % rose;
     - at least `TFB_PLAN_REENTRY_BEAT_MIN` (50) % beat the index;
     - at least `TFB_PLAN_REENTRY_MIN_CALLS` (20) calls.
  3. **The record then.** Now must stand at least `TFB_PLAN_REENTRY_MARGIN` (5) points above the reading at the losing entry.
  4. **The main page.** A seat it has not sized (fast-track, sizing suspended) fails the test.
  5. **The price is one factor.** At or below the last buy price, the margin is doubled. With no reading kept from the losing entry, the 55 % floor rises by that doubled margin, to 65 %.
- Not measured now is "not read" and holds nothing, as in 1.22.0. That covers no record row, too few calls and no 1M forecast.
- **The record is read for the test.** `run_once()` reads the Forecast_Record whenever the test is armed on the profit basis (`profit_needs_record`), even with `TFB_PLAN_HONEST=off`. With honest off, no honest label is written. Codex P2 on #1144: before this, honest off left every name "not read".
- **The run log** names the basis and gives counts only: "re-entry test observe (chance of profit): ...".

**`.github/workflows/daily_plan.yml`** 1.21.0 maps `TFB_PLAN_REENTRY_BASIS` to `profit` and the four settings to their defaults. **`scripts/verify_deployment.py`** pins 1.24.0. **`.github/workflows/ci.yml`** 1.1.121 runs the new test file after the 1.23.0 file.

## Evidence
- `tests/test_daily_plan_v1240_profit_test.py`: 7 tests, P1 to P4, W1, W2, K1. They cover:
  - the entry reading;
  - each step of the test and its boundaries;
  - `decide()` under profit in observe and on, with what it never holds;
  - price basis = 1.23.0;
  - the run log, the settings, the workflow, the pin and the CI lane.
- Hand mutants: 29 of 29 killed (3 for the Codex fix).
- The price basis is 1.23.0. Over 3,000 random cases (re-entry test and seat wait each off, observe or on) and 6 whole runs, there were 0 differences in `decide()`, in `read_ledger_lots()` and in the whole runs.
- Daily Plan, paper book and manifest pin suites after the Codex fix: 226 passed. Across the workflow, manifest, pin and lane tests, the only 2 failures are also on main: libsmoke tracestate and tracker log read precision. `ruff`: clean. Workflow audit: 0 errors, 0 warnings.

## Not covered
- The honest label reached the ledger from 1.12.0 (28 Nov). Entries bought before that have no reading, so step 3 is left out for them and the price rule raises the floor instead.
- The record's rows are buy calls like it, not re-entries alone. A re-entry-only base rate needs the archive of past re-entries. In the 2 Dec analysis, re-entries rose 38.7 % at or below the earlier price against 48.9 % above it. That is the next measure.
- The Evidence_Board market-state chance ("names like it finished up N % over 21 bars") is not read by the plan. It stays on the Today Action Plan.

## After the merge
The next cut writes the profit-test label on any name back after a loss and prints the count line with "(chance of profit)". No pick or size changes while `TFB_PLAN_REENTRY_TEST` is observe.

## Rollback
Repository variable `TFB_PLAN_REENTRY_BASIS=price` (1.22.0's test), or `git revert`.
