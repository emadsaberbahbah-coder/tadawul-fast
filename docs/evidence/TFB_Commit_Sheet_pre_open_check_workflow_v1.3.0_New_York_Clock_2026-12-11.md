# Commit sheet: the pre-open check follows the New York clock (pre_open_check.yml v1.3.0, 11 Dec 2026)

Development item D7 of the 11 December review. Merging is the owner's.

## Why

The pre-open check runs after the hourly Exit Plan, at about :42 of an hour. Its window is 75 minutes before the US open to 15 minutes after.

The hours it was allowed to run in were UTC hours, "12 13". In winter those are 15:42 and 16:42 Riyadh, and the open is 17:30: only the second run fell inside the window, and the look just after the open never ran. The owner moved the Variable to "13 14" on 11 December. That setting is right until 14 March 2027, and would then be wrong again until November.

## What changes

`.github/workflows/pre_open_check.yml`, the gate step only:

- A chained run is due when the **New York** hour is one of `TFB_PREOPEN_CHAIN_NY_HOURS` (a new repository Variable; default `8 9`), Monday to Friday in New York.
- That gives two looks in every season: about 08:42 New York (48 minutes before the 09:30 open) and about 09:42 (12 minutes after it).
- `TFB_PREOPEN_CHAIN_HOURS` now only arms the chain. Any number, or `ny` (the new default), means the New York hours. `off`, or a value with no number, still means cron only. Its numbers are no longer read as UTC hours.
- The log line reads `Chained run at New York hour H, weekday D (New York hours: 8 9; chain: ...): run=...`.

The owner's current value, `13 14`, keeps working and needs no change now or in March.

The script, its window, the cron entries, the page job and its concurrency group are unchanged. The other three chained workflows keep their UTC hours.

## Tests

`tests/test_page_chains.py` (32 cases; the gate step is run in bash with the instant fixed, and the real time-zone rules turn it into a New York hour):

- winter and summer: hours 8 and 9 run, 7 and 10 do not;
- the weeks the clocks change (March 2027 and November 2026), on both sides;
- Saturday and Sunday in New York never, including a Monday in UTC that is still Sunday evening in New York;
- `off`, an empty value and values with no number: no chained run; schedule and dispatch always run;
- the second Variable: whole numbers only, base 10, spaces only;
- in both seasons the gate lets exactly two hours of the day through, and the script's own window function finds the first before the open and the second inside the 15 minutes after it.

Undoing each part of the gate, 16 ways, fails a test each time. Every suite that touches the pre-open workflow or a chain gate: 577 passed, 1 skipped.

## For the owner

1. Merge. Nothing to set, nothing to deploy.
2. Read-back: the next weekday, the "Is a chained run due this hour?" job prints the New York line, and two runs write the tab (about 16:42 and 17:42 Riyadh in winter).
3. Rollback: `git revert`.
