# Commit sheet - daily_plan 1.35.1 [FILL-NOTE]

13 December 2026. A pick bought after its plan day's last run is noted, in a column of its own.

## What was wrong

A pick is marked EXECUTED when the portfolio ledger shows a lot of that name bought on or after the plan's date. The
check runs only while the plan day is still being refreshed; the statuses of earlier days are frozen. US orders fill
in the evening, Riyadh time, and the portfolio ledger records them later still, so a pick bought on its plan day after
that day's last run stays OPEN for good. The outside review R6 found three such picks of one day: bought, and still
OPEN on the page. A count of "picks executed" made from the Status column undercounts.

## Why the status is not corrected

The status of an earlier day is read by the next cut. A pick that is not EXECUTED is yesterday's pick to keep
(`prev_picks`) and its size is the size to keep (KEEP-SIZE); an EXECUTED one is neither. Rewriting old statuses would
change what later cuts keep and how large they are - a change to decisions made by a reconciliation. The outside
reviewer's condition for this fix was that the record of fills stays apart from the decision logic.

## What changes

- The ledger `_Daily_Plan` gains a 29th and last column, **Filled**. The 28 columns before it keep their names, order
  and meaning. Blank at the cut.
- On every run, for the rows of earlier days only: a PICK whose status is neither EXECUTED nor INVALIDATED, whose
  Filled cell is blank, and whose name has a lot in `_Portfolio_CostBasis` bought on the plan's own date gets
  `bought <date>: <n> share(s), lot <key> - recorded after the plan day's last run; the status is left as cut`.
  Written once. Status, Status Reason and every other cell stay as they were cut.
- Nothing in the plan reads the column: no gate, no size, no status, no page text. A test holds this from the source.
- `parse_ledger` reads a ledger written by 1.35.0 (28 columns) as well as the new one. Before this, any change of the
  header would have made the ledger read as empty and its history would have been dropped on the next write.
- The other readers of the ledger (the exit plan, the consistency check, the action plan, the paper book, the evidence
  board) read its first 28 columns by position and are not touched.
- Setting: `TFB_PLAN_FILL_NOTE` on (default) | off. Off writes the column and leaves it empty.
- The run log prints a count: `fill notes (1.35.1): N earlier pick(s) newly noted ...`. No name, no figure.

## Checks

| Check | Result |
|---|---|
| `tests/test_daily_plan_v1351_fill_note.py` | 38 cases pass |
| Every test file that names the daily plan, the forecast record or the deployment pins (139 files) | pass |
| Undo checks | 19 of 19 changes undone one at a time are caught by a test |
| Replay of the 13 December cut on the workbook's copy, 1.35.0 against 1.35.1 | the 28 columns of every ledger row equal; the page equal apart from the version text |
| The same replay with the setting on and off | the 28 columns of every row equal; the page equal; the rows that differ differ in column 29 only |
| The same replay, earlier days against the copy | every plan day unchanged in its 28 columns; the old 28-column ledger read in full |
| The notes on the real ledger | the picks the review named, and no other row; a second pass notes nothing |

## Read-back after the merge

The first Daily Plan run on the merged code prints the `fill notes (1.35.1)` line; `_Daily_Plan` has the header
`Filled` in its 29th column; the rows of earlier days are otherwise as they were.

## Rollback

`TFB_PLAN_FILL_NOTE=off` stops new notes at once. Reverting the commit is safe only after the 29th column has been
cleared from the sheet: 1.35.0 does not read a ledger with 29 columns. The setting is the rollback to use.
