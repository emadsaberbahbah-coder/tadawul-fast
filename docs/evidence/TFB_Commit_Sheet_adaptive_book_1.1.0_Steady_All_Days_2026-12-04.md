# Commit sheet - adaptive_book 1.1.0 [STEADY] [ALL-DAYS] (4 Dec 2026)

## Why
The owner asked on 4 Dec 2026 at 11:09 Riyadh to apply the recommendations so that the final decision improves and no opportunity is missed. Two things were found that morning on the book's own table (34 booked days, 31 Oct to 3 Dec 2026). Both stand between the book and a decision.

**1. The core arm cannot be followed as a list.**

| Measure (core arm, 33 names a day) | Value |
|---|---|
| New names each day, on average | 14.0 |
| Names kept from one day to the next | 58 % |
| Names kept from one week to the next | 23 % |
| Different names in 34 days | 226 |

Of the 461 name-days that left the core arm from one day to the next, 447 were still eligible the next day: their composite had moved a few ranks (185 to rank 4-6 of the sector, 175 to rank 7-15, 87 lower). The record of the core arm buys a whole new book on every scored day, and pays nothing for it.

**2. The scoreboard left out the newest days.**
It counted only the days on which the engine's investable names had a result. That list has shrunk to 3 names (2 Dec), so the days booked from 23 Nov - rising days, on which the book trailed SPY - were not counted. The weekly chain waited for the investable names too, so it had stopped at the week of 22 Nov.

| Core arm, one week on, over SPY | Days | Points |
|---|---|---|
| As 1.0.0 showed it (days with investable names) | 11 | +1.56 |
| Every scored day | 14 | +0.86 |

## What
- `scripts/adaptive_book.py` 1.1.0:
  - **[ALL-DAYS] scoreboard.** An arm's average over SPY, its worst day and its names use every scored day of the arm. The comparison with the investable names keeps to the days both have, and the page shows that count in its own column.
  - **[ALL-DAYS] weekly chain.** A week needs the book's own arms and all tradable names (`BOOK_ARMS`). A week on which no investable name has a result counts as cash (0 %) for the investable arm, and the page says how many such weeks there are.
  - **[STEADY] a fourth arm, `steady`, derived at read time** from the frozen pool rows. Nothing new is booked: the table, `sql_book` and `BOOK_VERSION` (1.0.0) are unchanged.
    - Steady composite: the sum of a name's composite over the booked days of the last 20 days, divided by the number of those days. A day on which the name was not eligible counts as 0, so a newcomer rises over days.
    - The 3 best of each sector by the steady composite, among names eligible that day with a risk score of 45 or less (the day's own risk, read after the sum).
    - The same inverse-volatility weights and water-filled 8 % cap as the booked arms.
    - Scored on the scoreboard and the weekly chain from its first day.
  - **The page.**
    - Section 1 is now TODAY'S STEADY BOOK: weight, steady and today's composite, days eligible of the last 20, new since the day before, the scores, the analyst upside, the engine's rating and what holds the name on the engine's page.
    - FRESH TODAY lists the names of today's core arm that are not in the steady book yet. A name that has just become strong shows here first.
    - Section 4 (new) shows how much each book changes from one day to the next.
    - A new line says that no result pays a commission or a spread.
  - Run log: `RECORD` lines now give both day counts and include the steady arm; `CHANGE` lines give the new names a day. Counts and dates only, as before.
- `tests/test_adaptive_book.py` - 14 tests (Q2 new; S1, G1 and N1 rewritten for the new board, chain, page and reads).
- `scripts/verify_deployment.py` pins adaptive_book 1.1.0.

## Evidence
- **The three new queries ran in BigQuery on the live table** (4 Dec, read-only):
  - churn: core 14.0 new names a day of 33, steady 2.9 (3.0 on the days with a whole 20-day window); steady weights sum to 1 on every day, largest name 7.2 %, 33 names every day;
  - score (the generated SQL, steady arm included), every scored day:

| Arm | 1 week over SPY (14 days) | 2 weeks (9 days) | 4 weeks (5 days) |
|---|---|---|---|
| core | +0.86 (worst -2.66) | +1.94 (worst -1.35) | +3.17 (worst +0.78) |
| steady | +0.67 (worst -3.33) | +2.35 (worst -0.03) | +3.12 (worst +0.92) |
| broad | +0.68 | +1.71 | +2.94 |
| pool | +0.53 | +1.46 | +2.62 |
| all tradable names | +0.44 | 0.00 | +1.08 |
| investable | -0.09 (11 days) | -0.31 | -0.90 |

  - today's lists for 3 Dec (the new part of `sql_today`, with the day's rows read from the table): 33 steady names in 11 sectors, weights summing to 1, largest 7.0 %; 5 new since the day before and 14 since a week before; 13 also in the day's core arm; 20 fresh names; none investable on the engine's page.
- **Reading.** The steady arm keeps the core arm's result on this record and replaces one fifth as many names. Three new names a day is still a lot to follow by hand; a hold rule (keep a name until it leaves the sector's top ranks) needs state from day to day and is the next refinement, once this record shows the steady arm holds up.
- **Honest limits.**
  - All tradable names, equal-weighted, were themselves +0.44 / 0.00 / +1.08 over SPY: part of each arm's lead over SPY is breadth, not selection.
  - November 2026 was a falling month and the book moves about half as much as SPY: on the three newest one-week days the core arm trailed SPY by 1.9, 0.5 and 2.7 points.
  - The first 19 days of the steady arm use a shorter window (the record starts on 31 Oct).
  - No costs: section 4 is the measure of what following each arm would cost in trades.
- Review fix (Codex, one P2 finding): **before any day is booked there is no table, and today's lists read it.** A dry run on a fresh deployment, or a first run with only today's snapshot, would have ended with an error instead of showing the day. `sql_today` now takes `history`; with no booked day the table is not read and the day stands on its own snapshot (`run_once` passes `bool(held)`). Two new cases in N1, one in Q2.
- Hand mutants: 86 of 86 killed on the new code (7 first survived; the tests were strengthened), run with `PYTHONDONTWRITEBYTECODE=1`. The 1.0.0 set was rerun: 51 of the 51 that still apply are killed (3 targeted lines this version rewrote; their replacements are in the new set).
- Checks: ruff (E9, F63, F7, F82) clean; workflow audit 0 errors; render env contract current.

## Cost
Two more reads of the small `adaptive_book` table a run (about 3 MB each). The booking is unchanged.

## Not covered
- No engine change and no live setting: the investable list, the gates and the ratings are as they were. Observe only.
- No hold rule and no trading cost in the results (see Reading).
- No news column: the archive links news to about 80 of 2,900 names, so the column would be blank for nearly every name.
- US only, as 1.0.0.

## Rollback
`git revert` of this change (the derived arm leaves no rows behind). `TFB_ADAPTIVE_BOOK=off` still stops everything.
