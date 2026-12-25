# daily_plan 1.40.3 [CAP-BLANK]: a blank forecast is not under the cap (25 December 2026)

## The fault

The rule of 15 November says: no new money for a name whose 12-month forecast is at the cap (`TFB_PLAN_ROI_CAP` on, `TFB_PLAN_ROI_CAP_PCT` 34). The plan reads that forecast from the main page's column "Engine ROI % (12M)".

The pages leave the cell empty when the stored return and the row's own price and forecast price disagree (`core/sheet_presentation.py`, tag `sheet_tuple_conflict:expected_roi_12m`). That is right: a figure of an older price must not be shown. But the rule passed an empty cell as if the forecast were low.

Measured on the page archive, 16 November to 25 December (40 days):

- On 28 of the 35 days with a qualified list, one to eight qualified names had an empty cell.
- Two names stood on that list with 40 % and 41 % by their own row, on three days (12 to 14 December). The rule did not name them.
- Neither was picked: another rule held them. No purchase of the period would have been different.

It matters because the order of the list follows the analyst upside. A name at the cap therefore stands near the top, and in a calm market the risk limit that held these two is higher.

## The change

- `read_sources()` also reads "Forecast Price 12M" and works out the row's own 12-month figure at the page's price (`page_roi12()`), before any live price replaces it.
- `cap_forecast()`: the cap rule reads the main page's figure where it has one, and the row's own figure where the cell is empty. The words on the page say which one was read.
- `plan_publication` 1.1.3: the record of a cut holds the source pages to the new column, as to every column that a reader takes.

## What does not change

The table, the ranks, the evidence rule, the honest forecast, the sizes, the stops. A name with neither figure is not at the cap, as before. The second list keeps its cap off. No new setting.

## Tests

- New: the blank cell through the live reader, at, above and under the line; the main page's figure goes first; observe and off; the second list is not capped.
- Eight seeded faults, all caught.
- The plan's suites, the record, the receipt, the freeze registry: all pass.
- Replay of the 19 sessions from 30 November to 24 December on the archived pages: every line of the output is the same as before.

## Merge and rollback

It stands on the stack (#1362, #1364, #1365, #1363, #1366). A cut whose record was written by the older code does not hold the new column, so it belongs before the complete rehearsal or after the freeze, not between. Rollback: git revert.
