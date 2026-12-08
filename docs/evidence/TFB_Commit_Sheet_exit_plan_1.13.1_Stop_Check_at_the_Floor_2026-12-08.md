# Commit Sheet — exit_plan 1.13.1: on a row the state rule holds, the stop is set beside the floor (8 Dec 2026)

## Why

The first live run of exit_plan 1.13.0 (8 Dec 2026, 19:41 Riyadh) gave one holding the word CONFLICT. The state
rule held it down to a close of its floor, 15 % under the entry, while a sell stop worked at IBKR above the floor.
At 19:49 Riyadh the owner moved the broker's stop to the floor, the level the page sells on while the rule holds.

1.13.0 set the working stop beside the stop of record, which the rule was holding. It would have named that row
BROKER LOOSER, with a sentence saying only the page's close rule sells between the two levels. While the rule
holds, the page does not sell between them either. The word was wrong, and it pointed away from the alignment the
owner had just made.

## What changes

On a row the state rule holds, the working stops are set beside the floor, under the same tolerance
(`TFB_EXIT_STOP_CHECK_TOL_PCT`, 1 %):

| Working stops on a held row | Word |
|---|---|
| the highest more than 1 % above the floor | CONFLICT (as before; 1.13.0 named any stop above the floor) |
| the lowest more than 1 % under the floor | BROKER LOOSER, beside the floor |
| every stop within 1 % of the floor | ALIGNED, or SHARES DIFFER when IBKR's share count is not the page's |

The cover (NO STOP, PART COVERED, OVER COVERED, PRICE NOT READ), the facts (SOLD AT BROKER, NOT AT IBKR, NOT KNOWN),
BY DECISION and every row the rule does not hold are judged as in 1.13.0.

No level, action, column, ledger field or knob changes. Nothing here places, changes or cancels an order.

## Tests

- `tests/test_exit_plan_v1130_stop_check.py`:
  - C6: ALIGNED at the floor, at both edges of the tolerance; BROKER LOOSER beside the floor; SHARES DIFFER at the
    floor; a row the rule does not hold is still set beside its stop of record.
  - C9c: a whole run in which the stop is moved to the floor reads ALIGNED, with no new sentence in the Why.
- Mutation run: 27 changes, 27 fail the suite. Five changes are new: the held branch, the tolerance on each side,
  the looser word set beside the stop of record, and SHARES DIFFER on a held row.
- Version pins widened to 1.13.1.

## Rollback

`git revert` of this change (1.13.0). Or the Repository Variable `TFB_EXIT_STOP_CHECK=off`, which removes the
column.
