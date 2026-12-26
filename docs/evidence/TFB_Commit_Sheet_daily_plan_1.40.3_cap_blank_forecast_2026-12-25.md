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

- `read_sources()` also keeps the cells "Current Price" and "Forecast Price 12M" of the row as they stand on the page, before any live price replaces the price.
- `cap_reading()`: the cap rule reads the main page's figure where it has one, and the row's own forecast price against its own price where the cell is empty. The words on the page say which one was read.
- `plan_publication` 1.1.3: the record of a cut holds the source pages to the new column, as to every column that a reader takes.

## After the review of b4d509f9 (26 December; HOLD: 3 of the reviewer's 8 cases failed)

| Finding | What was wrong | What it does now |
|---|---|---|
| P1-1 | `num()` takes the first ordinary number of a cell. A forecast price of 70 that the sheet shows as 7.00E+01 was 7, and a name 40 % above its price was picked. | `whole_cell()` reads the number that is the whole cell, exactly as it is written: plain, with thousands, with an exponent, with a currency or a percent beside it, in brackets for a negative one. An empty cell is no forecast, as before. A cell that holds something else, or a price that is nought or less, cannot be read: the name waits, and the page says "12-month forecast cannot be read, so it counts as at the cap". |
| P1-2 | The figure was rounded to four places before it was compared: 33.9999 % was held at 34. | The comparison is exact, forecast * 100 >= price * (100 + cap), on the numbers as they are written. Only what is shown is rounded. |
| P2 | The record of a cut was the same for a name without a forecast and for one whose forecast was misread. | The candidate's evidence in the record (`considered`) holds `cap` for each name that the rule judged from its source row: the main page's cell, the price and the forecast price as they stood, the figure, the cap and the verdict (at the cap, under the cap, no forecast, cannot be read). |

The main page's own figure is read by the same reader. On the archived pages of 30 November to 24 December the main page's cell is a plain number 146 times and empty 78 times, and all 1,262 prices and forecast prices of the source pages are plain numbers. No decision of those days changes.

A choice of mine, for the reviewer to confirm: a forecast that cannot be read holds that one name. It does not make the day technical.

It now stands directly on #1365, before the paper ledger and the freeze tool, which it does not need.

## After the review of 5a925119 (26 December; HOLD: 6 of the reviewer's 10 cases failed)

One finding. The cap rule read the source row's price as a whole number, exponent and all; the ticket was still sized by the older reader, which takes the mantissa of such a figure. A price cell of `5.00E+01` was 50 for the cap and 5 for the ticket: the receipt sealed a purchase of ten times the shares at a tenth of the entry and of the stop, and `500E-1` the other way round. Seen in constructed cases only; on the archived pages every price is a plain number.

The source price has one reading at the cut now (`read_sources()`): the whole positive number that `whole_cell()` reads of the cell. The ticket is written for it, the cap is worked out from the same cells, and the cut's evidence keeps the cells as they stood. A cell that is no whole positive number is no price, and the name waits with "no price on its source page", where a mantissa sized a ticket before. Every other cell of the row keeps its reader, and a later price with its own time is taken as before.

The reviewer agreed the choice on a forecast that stands there and cannot be read: it holds that one name by rule, with its own verdict and reason, and the day may stay economic.

## What does not change

The table, the ranks, the evidence rule, the honest forecast, the sizes, the stops. A name with neither figure is not at the cap, as before. The second list keeps its cap off. No new setting.

## Tests

- New: the blank cell through the live reader, at, above and under the line; the main page's figure goes first; observe and off; the second list is not capped.
- After the review: 38 numbers and 32 cells that are none; the same forecast in eleven formats against six formats of the price; thirteen pairs on either side of the line; eleven cells that cannot be read; the record of ten cuts.
- The reviewer's suite stands byte for byte in `tests/test_cap_review_b4d509f9.py` (sha256 62189aca...): all 8 pass.
- 26 seeded faults of the correction, all caught.
- After the review of 5a925119: the reviewer's suite stands byte for byte in `tests/test_cap_review_5a925119.py` (sha256 a08196e4...): all 10 pass. 32 cells of a price, each read once for the ticket and for the cap; six cells that are no price, through the plan; four tickets written for the price that the cap rule read. 7 seeded faults, all caught. The replay of the 19 archived sessions gives the same output again, byte for byte.
- Replay of the 19 sessions from 30 November to 24 December on the archived pages, with the settings of the receipt of 24 December: the output is the same as before, byte for byte.
- The plan's suites, the record, the receipt, the freeze registry: all pass.
- Replay of the 19 sessions from 30 November to 24 December on the archived pages: every line of the output is the same as before.

## Merge and rollback

It stands on #1362, #1364 and #1365. A cut whose record was written by the older code does not hold the new column, so it belongs before the complete rehearsal or after the freeze, not between. Rollback: git revert.
