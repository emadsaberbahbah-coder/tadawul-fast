# Commit Sheet — today_action_plan 1.16.0: one first target per stock (11 Dec 2026)

## Why

The Today Action Plan showed a pick's "first target" in two places: the levels of its buy step in section A and the
First target column of section C. Both carried the Daily Plan's TP1, which is half-way to the 12-month forecast.

The Exit Plan is the exit rule of record from the moment a buy is recorded, and its first target is another level:
one risk unit above the entry, as far above it as the first stop is below (`exit_plan.pick_levels`: `entry + r`
beside `entry - r`). Section B of the same page shows that level for a holding.

On 10 Dec the TP1 of the day's pick was 16.5% above its entry, and the Exit Plan's first target after the buy was
8.0% above the price paid. One stock had two first targets within a day, and the larger one was passed on as the
level to act on. The stop had the same seam: the step names the stop at the plan's entry, and the Exit Plan sets it
again from the price actually paid.

## What changes

`scripts/today_action_plan.py` 1.16.0 `[EXIT-SET]`, for a pick whose plan row carries an entry and a stop under it:

- The levels of the buy step, and of the step for a buy order already working, read

  `stop S · first target T (one risk unit each side of the entry E: the Exit Plan's first levels, set again from the fill price) · 12-month forecast half-way F`

  where `T = E + (E - S)` and `F` is the plan's TP1.
- The First target column of section C carries `T`. One line under the table says what the Stop and First target
  columns are, that both are set again from the fill price once the buy is recorded, and that the forecast's levels
  are on the Daily_Plan page.
- A pick with no entry, or no stop under it, has no first target to show: its First target cell is empty. The
  forecast is never shown under that name. (The ticket check of 1.11.0 already turns such a pick into a step to
  verify.)

With `daily_plan` `[STOP-MATCH]` on, which is the workflow's setting, `S` is the first stop the Exit Plan gives the
pick, so `T` is its first target for the same entry. A test builds the Exit Plan's own levels for a pick and checks
that the two agree.

Text on the page only. The "do" sentence of every step, every decision, size, status and order text, the
Final_Decisions tab and the run's exit code are unchanged. The Daily Plan, its ledger `_Daily_Plan` and the TP1 and
TP2 columns the paper books read are not touched. Nothing places, changes or cancels an order.

`TFB_TAP_EXIT_SET` = `on` (default) | `off` (= 1.15.0, text for text). `.github/workflows/today_action_plan.yml`
1.14.0 maps it. No Render deploy is needed; the page changes with the workflow's next run after the merge.

## Tests

- `tests/test_tap_v1160_exit_set.py`, 9 tests in the lean lane, every symbol and price invented: the rule and its
  agreement with `exit_plan.pick_levels`; the sentence; the buy step and the working-order step with an unchanged
  "do"; the key set and removed by `build()`; the page end to end (section A, section C, the line under the table);
  off against on, cell by cell: three cells and one line differ and Final_Decisions is identical; a pick with no
  stop; version, pins, the workflow mapping and the lane.
- `tests/test_today_action_plan.py`: one pinned levels string moved to the new sentence (the working-order step
  of the broker test). The direct `pick_step` test keeps the 1.15.0 string: it is the setting-off path.
- Version pins moved to 1.16.0 in five older action-page suites and in `scripts/verify_deployment.py`.
- Every suite that reads the action page or the verifier: 2,725 passed, 22 skipped.
- Mutation run: 23 changes to the new code, 23 fail the suites. The run starts from a green suite.
- No function was removed (AST inventory before and after); three names were added.

`.github/workflows/ci.yml` gains the test's line beside the other action-page suites. Its version header is left
as it is so that this change and #1231, which writes that header, merge in either order.

## Rollback

Repository variable `TFB_TAP_EXIT_SET=off`, or `git revert` of this change.

## What this does not change

- The Daily_Plan page still titles its two columns TP1 and TP2 and explains them in its rules line. Renaming them
  there is a separate, smaller change.
- The step still names the stop as a price at the plan's entry. After a fill at another price the Exit Plan's stop
  of record is the one section B shows; the new sentence says so, and the number to place follows the fill.
- When `[STOP-MATCH]` is off the plan's stop is a fixed percentage and not the Exit Plan's first stop. The first
  target shown is then one risk unit above the entry for the plan's stop, which is still the Exit Plan's rule but
  not necessarily its number.
