# Commit sheet - adaptive_book 1.1.1 [TODAY-ONCE] (4 Dec 2026)

## Why
The first live run of 1.1.0, dispatched on main after the merge of #1164 (4 Dec, 09:05 UTC), ended with exit 2 and wrote nothing:

`ERROR: ReadTimeout: ... bigquery.googleapis.com ... Read timed out. (read timeout=120); nothing written`

- **Cause.** BigQuery runs a CTE again for every reference to it. 1.1.0's `sql_today` referred to the day's own book (`b`, which reads the archive) again and again down its chain: the pool rows, the display rows and the core rows each read it, and the steady chain above them was itself read several times.
- **Effect.** The run failed closed: the page of the run before stayed in place, and no booked row was touched. Every run would have failed the same way, the nightly one included.
- **Why it was missed.** 1.1.0's query had been run live only with the day's rows read from the table, not as generated. The table read is cheap, so the repeated reads did not show.

## What
- `scripts/adaptive_book.py` 1.1.1 - `sql_today` only:
  - The day's own book is read **once** (`t0`: one row a name, with its weight in the core arm).
  - The day goes down one line of CTEs, each read once (`m0` to `m5`): the steady composite, the rank within the sector, the weights.
  - The booked days come from the book's table, which is cheap to read: the steady books of the day before and the day a week before by `_steady_ctes`, and, for the day itself, each name's composite summed over the booked days of its window (`hs`) and the count of those days (`hn`).
  - With no booked day, a typed empty pool stands in for the table (the case Codex raised on #1164).
  - The two lists, their columns and their order are unchanged, so `parse_today` and the page are unchanged.
- `sql_book`, `sql_score`, `sql_churn`, the scoreboard, the weekly chain and the page are unchanged.
- `tests/test_adaptive_book.py` - Q2 rewritten for the new query, with a count of the references: `b`, `t0` and `m0` to `m5` are each read exactly once.
- `scripts/verify_deployment.py` pins adaptive_book 1.1.1.

## Evidence
- **The query ran live exactly as generated** for 4 Dec (the day the next run reads), read-only, inside a 110-second limit: 47 slot-seconds, 23 MB.

| List | Names | Sectors | Weights sum | Largest name | In the steady book the day before | A week before |
|---|---|---|---|---|---|---|
| steady | 33 | 11 | 1.0 | 7.1 % | 30 of 33 | 18 of 33 |
| fresh | 20 | 11 | - | - | - | - |

- **Same book as the derived arm.** On a booked day (3 Dec) the steady book of this query was compared with the derived arm of `sql_score`, name for name: 33 of 33 names, 0 mismatched, weights equal, days eligible equal, the steady composite equal to 3e-16.
- **No booked day.** The typed empty pool ran live: the steady composite is the day's own composite, 1 day eligible, 0 names the day before.
- Hand mutants: 27 of 27 killed on the rewritten query, run with `PYTHONDONTWRITEBYTECODE=1`.
- Checks: ruff (E9, F63, F7, F82) clean; manifest pin tests pass.

## Not covered
- The read limit of 120 seconds is the shared reader's and is not changed here.
- `sql_score` and `sql_churn` read only the book's table, the ledger and SPY; both ran live as generated for 1.1.0.

## Rollback
`git revert` of this change returns 1.1.0, whose run fails closed. `TFB_ADAPTIVE_BOOK=off` stops everything.
