# run_calendar_sync 1.3.5 - the columns H to J of the calendar's tab belong to its run

**Date:** 24 Dec 2026. **Class:** a warning. It changes no cell, no exit code, no record and no decision.

## Why
ChatGPT's last review of #1359 (25541bd9) left one P2 that fails safely. With `TFB_CAL_LAST_REPORT` off the run fills A to G. A note that a person wrote in H, I or J outlives that update. The run ends well, its page then differs from what it wrote, and no record of the run is left (`plan_publication.proved`). Until now only a count in the record step said so.

## What changed
- `scripts/run_calendar_sync.py` 1.3.5: `reserved_cells()` names the cells of H to J that hold text. The run warns with the cells' names, never their content, and says what to do: clear them by hand and run the calendar again.
- Nothing is erased to obtain a proof. The check of the evidence is as it was.

## What did not change
- The columns that an earlier run with the lane on left there are still cleared, as before (`_stale_last_report_cols`).
- With the lane on the run fills A to J itself.
- Columns from K on are nobody's here: they are not read, not judged and not in the proof.

## Tests
`tests/test_calendar_reserved_columns.py` (11): a worksheet that keeps every cell outside the written range, at widths 7, 8, 9, 10 and 12; notes in H, I and J; a cell of spaces; text in K; the lane on; the header of an earlier run.

## Rollback
Revert the commit. No setting, table or tab depends on it.
