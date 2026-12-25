# Two jobs that ended well without a result (25 December 2026)

Found by reading the last good run of every workflow, not by a failure: both jobs were green on every run read. No decision, gate, size, stop or order reads either result today. Nothing here changes a rule or a limit.

## 1. Options reading (`scripts/archive_options_reading.py` 1.0.2 -> 1.0.3)

**What happened.** A run kept the trading day that most chains were of. From 24 November more than half of the answers of the source stood still at 20 November. So that day won every night, was written over itself, and the chains of the real day were left out. The run of 25 December: 476 rows for 2026-11-20 loaded, 373 "left out (another day)", success. After a month the table `options_daily` held one day.

**What changes.**
- The day of a run is the newest trading day that any chain is of, never one after the run's own date.
- An answer of an older day is left out, as before, and never written.
- The line of the run gives the number of chains per day, with a WARN when the newest day is not the day of most of them. Counts only, no symbol.
- When no chain is of the last 7 days, the run fails and writes nothing.

**What does not change.** The names read, the source, the features, the schema, the load, the switch `TFB_BQ_OPTIONS`.

**What is lost.** The days from 23 November to 24 December cannot be read again: the source gives the current day only. A view that reads this table has one day of data until new days arrive.

**What to expect.** Fewer rows a night (about 370 in place of 476) of the real day. Names whose answer stands still stay without a reading. Why the source stands still for them is not known.

## 2. Intraday quote refresh (`scripts/intraday_quote_refresh.py` 1.0.5 -> 1.0.6)

**What happened.** Every run read from 27 October to 24 December got its quotes back and could use none (23 December: 397 returned, 0 usable; 24 December: 11 returned, 0 usable). It wrote no cell, logged INFO / OK and ended green. The provider's US quotes run about 17 minutes behind; the in-session limit is 15 minutes. That gap was measured on 16 November and left as the owner's decision.

**What changes.** When quotes came back and none was usable on any page, the run says NO USABLE QUOTE with the count, raises one warning on the run in GitHub Actions, and logs WARN / NO_USABLE_QUOTE. Beside a failed batch the row keeps FETCH_PARTIAL, as a WARN. The exit code stays 0.

**What does not change.** The 15-minute limit, the freshness rule, the write rules, the schedule, the workflow file, the installed packages.

**Open, not decided here.** Whether the job is worth keeping: raise the limit above the provider's delay, use a real-time source for a short list, or retire the job. The daily plan does not depend on it: it reads its own live price.

## Tests

- Options: two new tests (the day of the run; an old day alone). Five seeded faults, all caught.
- Refresh: two new tests (all quotes too old; one usable quote on either page, a failed batch, a failed fetch). Seven seeded faults, all caught.

## After the merge

Read the log of the next options run (night cron). Expected: rows for the last US session, the counts by day, a WARN while most answers stand still. Nothing to set, nothing to deploy.
