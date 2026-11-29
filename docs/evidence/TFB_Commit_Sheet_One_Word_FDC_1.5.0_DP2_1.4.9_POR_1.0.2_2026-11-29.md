# Commit sheet: [ONE-WORD] — no page says "no order" while the plan has one

Apps Script `31_Final_Decision_Column` 1.5.0, `27_Decision_Pages_v2` 1.4.9 and `28_Plan_Of_Record` 1.0.2.

Date: 2026-11-29 · Branch `one-word-pages-29nov` from `main` b7713a5

## Why

At 14:50 Riyadh on 29 Nov 2026 the owner pasted this line from Top_10_Investments:

> ℹ FEED ACTIONABLE — HELD (verdict age 468m) — SELECTED — 0 EXECUTABLE TICKETS + 5 FAST-TRACK (SIZING SUSPENDED) +
> 4 GRACE-HELD (NO PLAN TODAY)

He wrote: "but there is recommdadtions of 2 investable symboles I need all pages to be alinged".

At 14:42 the Today Action Plan (the order of record) bought two US names (99 and 71 shares). Instructions 100 and 101 were
ready in the broker app. Several pages still said the opposite:

| Page | What it said | Whose word |
|---|---|---|
| Top_10_Investments | KPI "0 exec + 5 fast-track suspended + 4 grace / 10"; the feed line above; both seats "Research — no allocation", Ticket 0, Shares 0 | the engine: its feed HELD, fast-track sizing suspended |
| Top_10_Investments_v2 | "BUY 2 TODAY" at the top; below it a red "Executable 0" tile and "preview only - nothing executable today" | the engine's tiles |
| Plan_Of_Record | Title "TODAY'S PLAN OF RECORD - the plan you can act on"; "No locked plan in the last 36 hours" | the engine's own ticket lock |

Row 3 of the main page and its FINAL DECISION column already carried the order. But that column sits 30 columns to the
right, and nothing told the reader that the rest of the page was the engine's research sizing.

## What changes

Display only. No value, formula, row or column that another page or script reads changes. That covers Decision Pages
v2, the Daily Plan cut, the pre-open check, and the acceptance and audit scripts.

**31_Final_Decision_Column 1.5.0.** This file runs on the existing 10-minute tick, which needs no new trigger. It
changes Top_10_Investments only:

- **Row 3** names each order in the plan's own words, its "Do today". For example: "BUY AAA.US - Buy 99 shares with a
  limit between 28.01 and 29.17; place the stop at 26.57 | BBB.US - ...".
  - A TAKE PROFIT row reads "Sell half (5 shares); keep a stop at ... on the rest", never the whole position that its
    Qty column holds. A buy already working at IBKR reads "nothing new to place" (Codex P1 on this PR).
  - A row with no "Do today" falls back to shares, limit and stop for a BUY, and to the symbol alone for a SELL.
  - It also says that the feed line, the KPIs and Ticket SAR / Shares below are the engine's research sizing and do
    not change these orders.
  - Its colour is green for a buy, red for a sell, and grey when there is no order.
  - It never uses the words the readers look for in the feed line: FEED, SELECTED, EXECUTABLE TICKET.
- **The feed line and the KPI "Selected" cell** turn grey and italic, and carry a note starting "ENGINE RESEARCH, NOT
  TODAY'S ORDERS ...", whenever the engine's sized tickets are not the plan's buys.
  - The note names the plan's buys.
  - When the two agree, the rule and the note are taken off.
  - A note someone else wrote is never touched.
- **Seat rows.** Rank and Symbol turn green for a BUY and red for a SELL. Ticket SAR / Shares turn grey and italic on
  a BUY that the engine sized at 0.
  - These rules look each row's own symbol up in Final_Decisions (INDIRECT), so they follow the plan between ticks.
  - Every rule of this file carries the marker `fdc-one-word` in its formula. Those are the only rules it replaces.
- **Switches.** Script Property `FDC_ONE_WORD` = 0 / off / false / no gives the 1.4.0 row 3, and takes the rules and
  notes off on the next tick. `fdcRemoveColumn` also takes them off.

**27_Decision_Pages_v2 1.4.9.** These changes apply only while the final decisions are read:

- The "Executable" tile reads "Engine tickets".
  - Its line adds "research sizing; today's orders: BUY n (above)".
  - It is amber when the engine's count is not the plan's buys, green when both size the same buys, and navy when
    neither buys.
- "Sizing preview only" reads "the engine's preview, not an order" instead of "nothing executable today" when the plan
  buys.
- Script Property `DP2_ONE_WORD` = off gives the 1.4.8 tiles.

**28_Plan_Of_Record 1.0.2.**

- The title becomes "ENGINE TICKET LOCK - the engine's own tickets, locked per market session (research, not today's
  orders ...)".
- A new third row lists today's orders from Final_Decisions, in the plan's own words as on the main page. It says
  that an empty lock means the engine sized nothing, not that there is no order.
- That row checks the table's "Decided At (Riyadh)" against the render time (Codex P2 on this PR). A table older than
  6 hours, or with no time, is not shown as today's orders. The row then says how old it is and sends the reader to
  Today_Action_Plan.
- The empty-lock line says the same.
- The ledger, the locks and the statuses are unchanged.
- Script Property `POR_ONE_WORD` = off gives the 1.0.1 page.

## Files

| File | Change |
|---|---|
| apps_script/31_Final_Decision_Column.gs | 1.4.0 -> 1.5.0 |
| apps_script/27_Decision_Pages_v2.gs | 1.4.8 -> 1.4.9 (5 enumerated hunks, tests/js/dp2_edits_v1490.json) |
| apps_script/28_Plan_Of_Record.gs | 1.0.1 -> 1.0.2 |
| tests/test_fdc_v100_final_decision_column.js / .py | S18-S21 added (S18 covers TAKE PROFIT and a working buy); S1, S4, S6-S8 and S14-S16 follow 1.5.0; 21/21 |
| tests/test_dp2_v1490_one_word.js / .py | new: W0-W4 (golden negative on the v1.4.8 file, SHA-256 pinned; 4 mutants); 5/5 |
| tests/js/dp2_history.js, tests/test_dp2_v1480_empty_finished.js | the history chain reads v1.4.8 through the v1.4.9 hunks |
| tests/test_por_v100.js / .py | T14 added (Do today, stale, undated); 5 mutants; the version and inventory checks follow; 69/69 |

## Evidence

- All 24 DP2 harnesses and `tests/js/*.test.js` pass.
- The Apps Script syntax check compiles all 23 sources.
- `pytest` passes for the FDC, POR, DP2 v1.4.8 / v1.4.9, trial-labels and universe-maintenance suites.
- The live page (screenshot, 14:55 Riyadh) showed the conflict this fixes:
  - Row 3 read "TODAY (Today Action Plan 2026-11-29 14:42): BUY" with the two names.
  - Row 16 read "0 exec + 5 fast-track suspended + 4 grace / 10".
  - Row 18 read "... 0 EXECUTABLE TICKETS ... (NO PLAN TODAY)".
  - Top_10_Investments_v2 showed "BUY 2 TODAY" over a red "EXECUTABLE 0".

## Deploy

After the merge, paste the three files into the Apps Script project. Claude can do it in the connected browser if
asked. No trigger, property or token changes are needed:

- `fdcTick` stamps the main page within 10 minutes.
- The next refresh slot rebuilds the v2 pages.
- The next 15-minute `porRefresh` rebuilds Plan_Of_Record.

Then run `fdcStatus`. It must read "FINAL DECISION column 1.5.0 · ... self-test ok".

## Rollback

Set the Script Properties `FDC_ONE_WORD=off`, `DP2_ONE_WORD=off` and `POR_ONE_WORD=off`, or paste back the previous
files.
