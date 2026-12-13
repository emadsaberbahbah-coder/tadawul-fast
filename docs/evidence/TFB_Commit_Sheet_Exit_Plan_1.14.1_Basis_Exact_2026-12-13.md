# Commit sheet - exit_plan 1.14.1 [BASIS-EXACT]

13 December 2026. A stop of record no longer rises by a rounding of its dividend basis.

## What was wrong

The Exit Plan keeps the highest stop it has ever recommended for a lot ("the stop never moves down"). To survive a
dividend, which re-adjusts the price history, the ledger stores each row's Stop together with the dividend Basis it
was computed on, and the next run turns the pair back into a stop on today's bars:

    stop today = stored Stop / stored Basis x exact factor of today's bars

Both stored figures are rounded to four decimals. For a lot that has not been paid a dividend the Basis is 1 and the
arithmetic is exact. For a lot that has, the stored Basis is a rounding of the factor, so the product is the stored
stop times (factor / rounded factor):

| Factor | Stored | A run multiplied the stop by | At twenty runs a day |
|---|---|---|---|
| 1.000000 | 1.0000 | 1.000000 | no change |
| 0.978134 | 0.9781 | 1.000035 | +0.07 % a day |
| 0.843138 | 0.8431 | 1.000045 | +0.09 % a day |
| 0.991011 | 0.9910 | 1.000011 | +0.02 % a day |
| 0.843168 | 0.8432 | 0.999962 | held one rounding under the stored figure |

When the factor rounds down the product is higher than the stored stop, "never moves down" keeps it, the run writes
it, and the next run does the same to the new figure. The stop of record of such a lot rose on every run - weekends
included - with no new close, no new high and no rule asking for it. Three things followed:

1. the stop of record crept towards the price, about two percent of the price in a month;
2. RAISE STOP was issued on closes whose only change was the creep;
3. the working stop at the broker, placed at the stop of record, fell behind it and in time past the stop check's
   tolerance, which asks for the stop to be raised.

The workbook's ledger shows it plainly: among the lots held, those with Basis 1 have the same Stop on every row
since their purchase; those with a Basis under 1 rise by the same few hundredths every calendar day.

## What changes

`prior_row()` takes the lot's exact dividend factor on today's bars. A row whose stored Basis is the four-decimal
rounding of that factor (`BASIS_SNAP`, half a unit of the fourth decimal) is read on the exact factor, so the stop
comes back as the figure that was stored. A row stored on another basis - a dividend was paid since it was written -
is rebased as before, once; from the next run its own rows are exact.

| Where | Change |
|---|---|
| `_row_basis(row, factor)` | new, pure: the basis a row's stop stands on |
| `prior_row(..., factor=None)` | Stop, Was and the stop without the news are normalised on `_row_basis`; `BasisExact` for the log |
| `carried_row(..., factor_of=None)` | a carried record (LOT-CARRY) is read on the earlier lot's factor |
| `run()` | passes `factor_at(bars, the lot's buy date)`; one log line counts the lots read on the exact factor |
| `basis_snap_mode()`, `knobs()["basis_snap"]` | `TFB_EXIT_BASIS_SNAP` = on (default) or off |
| `.github/workflows/exit_plan.yml` 1.14.1 | passes the setting |

No rule changes: the first stop, the trail, the break-even step, the market-state rule, the broker floor and the
stop check are 1.14.0's. Nothing is lowered: the stops already in the ledger stay where they are, and stop rising
for no reason. Whether a stop that crept is taken back to the rule's figure is the owner's decision and is not part
of this change.

## Checks

| Check | Result |
|---|---|
| `tests/test_exit_plan_v1141_basis_exact.py` | 45 cases pass |
| The defect, reproduced | `run()` eight times on one close: 1.14.0's arithmetic writes a higher stop each time; 1.14.1 writes one |
| Twelve closes, twenty runs a close | the stop moves on no close that gives no reason |
| A dividend paid after the row | rebased once, as in 1.14.0, then held |
| A factor that rounds up | no longer one rounding under the stored figure |
| A lot with no dividend | the same stop with the setting on and off |
| Undo checks | 22 of 22 changes undone one at a time are caught by a test |
| Exit plan suites and the files that pin versions | pass |
| The workbook's own ledger, read with both versions | 1.14.1 returns each stored stop to the fourth decimal; 1.14.0 returns it a rounding higher |

## Read-back after the merge

1. The run log of the next Exit Plan run prints `dividend basis (1.14.1): N of M lot(s) read their stop record on
   the exact factor of today's bars (TFB_EXIT_BASIS_SNAP=on)`.
2. In the `_Exit_Plan` tab, the Stop of every lot with a Basis under 1 is the same on two runs of the same close.

## Rollback

Repository variable `TFB_EXIT_BASIS_SNAP` = `off` returns 1.14.0's arithmetic at the next run. No data is changed by
either setting beyond the day's own ledger row.
