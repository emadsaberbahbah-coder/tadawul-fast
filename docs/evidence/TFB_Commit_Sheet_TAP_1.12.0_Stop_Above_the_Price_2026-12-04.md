# Commit sheet: Today Action Plan 1.12.0 [STOP-UNDER]: a stop above the price is a sale, and the step says so

Date: Fri 4 Dec 2026, evening, Riyadh.

The owner asked at 21:23 for a full review of the workbook. The review found this step on AX.US.

## Why

On 4 Dec AX.US was at 83.65 on the Exit Plan's live quote, and at 83.45 at 21:19 on IBKR. Both prices are under the
plan's stop of 83.88. The broker stop is at 82.00. The step and the FINAL DECISION read:

> The broker stop on AX.US (82.00) is below the plan's stop (83.88): raise it for all 10 shares.

A sell stop above the price triggers at once, so the step asked for a sale at market. The Exit Plan's own rule acts on
the close; its note says "a broker stop fills intraday; the rule acts on the close".

## What

When a holding's price is at or under the plan's stop, any step that would raise or place a sell stop at that stop
reads instead:

> AX.US is at 83.65, at or under the plan's stop 83.88: a sell stop at 83.88 now would fill at once - placing it is a
> sale at market today, not a protective stop. The Exit Plan's rule acts on the close: if AX.US closes at or under
> 83.88, its next run asks for the sale. The broker stop at 82.00 stays working on 10 shares until then.

- The price is the Exit Plan's live quote, or its last close when no quote is given.
- The rewording covers four cases:
  - RAISE STOP;
  - no stop working;
  - a stop on part of the shares;
  - a broker stop below the plan's stop, read either from the IBKR capture or from the Exit Plan's broker column.
- The decision is still the Exit Plan's: HOLD until its rule says SELL.
- The step is coloured as a stop step (urgency 2.0).

Unchanged:
- SELL, TAKE PROFIT, NO RULE, a holding under a tender offer, and a holding whose sale is manual under a cash offer.
- A price above the stop reads exactly as in 1.11.0.
- A holding whose sale is the owner's manual decision under a cash offer also reads exactly as in 1.11.0. The Exit
  Plan does not sell such a holding on its stop, so the new step's "its next run asks for the sale" would be wrong
  there (Codex P2 on #1176).

Switch: `TFB_TAP_STOP_UNDER` = on (default) | off (= 1.11.0).

## Files

| File | Change |
|---|---|
| scripts/today_action_plan.py | 1.11.0 -> 1.12.0 |
| .github/workflows/today_action_plan.yml | 1.8.0 -> 1.9.0, `TFB_TAP_STOP_UNDER` |
| scripts/verify_deployment.py | the version pin |
| .github/workflows/ci.yml | the new test file in the lean lane |
| tests/test_tap_v1120_stop_under.py | new: 12 tests, including the page, the Final_Decisions row and a manual-sale offer |
| tests/test_today_action_plan.py, test_tap_v1100_order_size.py, test_tap_v1101_duplicate.py, test_tap_v1110_ticket.py | the version checks accept 1.12.0 |

## Evidence

- `tests/test_tap_v1120_stop_under.py`: 12 passed.
- Every suite that imports the Today Action Plan: 278 passed.
- Hand mutants: 19 of 19 killed.
- ruff (E9, F63, F7, F82): clean.

## Deploy

No deploy step. The page runs from GitHub Actions on main, after each Daily Plan and Exit Plan run.
