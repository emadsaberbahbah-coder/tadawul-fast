# Commit sheet - the bar loaders read on the clock of the read

**Date:** 15 Dec 2026 · **Files:** `scripts/archive_market_series.py` 1.6.1, `scripts/archive_symbol_deep.py` 1.5.1 [LIVE-CLOCK]

## What was wrong

The daily review of 15 Dec read the bar of 14 Dec for the S&P 500 fund in `symbol_bars_daily`: 709.16. The session
closed at 697.43. The archive held a price from the first minutes of the session as that day's close until the next
load, about 16 hours later.

Cause, in two parts:

1. The Yahoo reader (`parse_chart`) leaves out the bars of a regular session that is open at the clock it is given.
   Every read of a run was given the run's **starting** clock. A run that starts before a venue opens and reads it
   after is told the session is not open, and keeps the in-progress bar.
2. The symbol loader's scheduled run (cron 00:20 UTC, 03:20 Riyadh) started 11 to 15 hours late on each of the six
   days 9 to 14 Dec (11:37, 14:33, 15:19, 14:53, 13:34 and 14:24 UTC). On 14 Dec it began at 14:24 UTC, six minutes
   before the US open, and the table was written at 14:39 UTC.

The morning run that follows the collector catch-up (about 06:30 UTC) reloads the table whole, so the bar was
corrected each morning. Between the two loads the research views and pages that read the archive saw the wrong bar.

## What changed

- `archive_market_series.live_ts(now_ts, tick)`: the clock of one read is the run's start plus the seconds the run
  has taken; the start alone without a tick, or when the tick fails or runs backwards.
- `archive_market_series.run` and `archive_symbol_deep.run` start a stopwatch (`wall`, default `time.monotonic`)
  beside `now` and give each read its own clock, the retry of a failed series included. `main` passes `wall` on.
- `collect_bars` and `collect_outcome_bars` take the tick. The budget clock of the outcome set (`clock`) is untouched.
- Version pins moved together: `scripts/verify_deployment.py`, four test files.
- `ci.yml` 1.1.166 runs `tests/test_bars_live_clock.py` with the symbol loader's suite.

The schedule itself is not changed: GitHub decides when a scheduled run starts, and with this change a late start no
longer matters.

## What does not change

No decision, gate, page of the workbook or broker action reads these tables. Rows already in the archive are not
edited: the next whole reload replaces them. A run that injects `now` and no `wall` (the tests) reads as before.

## Tests

- `tests/test_bars_live_clock.py`, 9 cases: the reader's rule; the defect pinned without a tick; the open bar left
  out with one; the tick read at every symbol; the outcome set; `live_ts`; the market-series run and its retry;
  versions and pins; the loader's run wiring both sets.
- Four undo checks, each caught: the read in `collect_bars`, the read in `_one`, and each of the two wiring lines of
  `archive_symbol_deep.run`.
- 141 test files that touch the two scripts or the deployment pins: 3,422 passed. 93 files that read the workflow
  files: 4,340 passed.

## Rollback

Revert this commit. No setting, variable or table layout is involved.

## Owner steps

None. The fix takes effect at the next run of each loader after the merge.
