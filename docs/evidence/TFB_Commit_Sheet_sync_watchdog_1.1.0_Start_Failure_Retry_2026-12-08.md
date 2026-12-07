# Commit sheet: sync_watchdog 1.1.0 [START-FAIL] + sync_watchdog.yml 1.1.0: a sync that never started is not a sync

Date: Tue 8 Dec 2026, just after midnight, Riyadh.

Owner's message (00:03, in English): any update required, or any enhancement that would improve the project, please
do it. It follows the evening audit of 7 Dec. The audit found one live fault: the evening sync never ran.

## Why

**7 Dec, 22:22 Riyadh (19:22 UTC):** the Apps Script dispatcher sent the evening full sync. GitHub created run
47900255376 and ended it `startup_failure`: no job was ever given to it. A Daily Plan run sent one minute earlier
(47900181264) stayed `queued` with no job, and was still queued after midnight Riyadh. The next Daily Plan run, at 23:21,
ran normally, so this was a GitHub-side failure at that minute. Our workflow files were not the cause: `daily_sync.yml`
on the same commit ran green at 16:25 Riyadh.

**The safety net did not catch it.** `scripts/sync_watchdog.py` 1.0.0 exists to cover a missed sync, but:

1. It read the run that never started as "the newest sync started 0.5 h ago" and skipped. A sync whose start fails
   always looks recent, so even a dispatcher whose every request fails to start would never be covered.
2. A sync stuck in `queued` would read as "a sync is queued" (active) for as long as it stays on the first page of
   runs, which can be days.
3. Its cron (`37 */2`) was delivered only twice on 7 Dec (06:46 and 19:11 Riyadh), and not at all from 19:11 to
   past midnight. A correct rule on that cron would still act hours late.

The evening sync was therefore lost. The pages kept the 14:14 Riyadh sync, and the next sync is the morning slot.

## What

**`scripts/sync_watchdog.py` 1.1.0 [START-FAIL]**

- **A run that never started is not a sync.** It is either a `startup_failure`, or a run still `queued` more than
  `TFB_SYNC_WATCHDOG_STUCK_MIN` minutes (default 60, clamped 30 to 720) while no sync is `in_progress`. A run queued
  behind a running sync is waiting, not stuck. A sync that started and failed (`failure`) still counts as a start,
  as in 1.0.0.
- **One prompt retry.** When the newest production run never started, and it was created at most
  `TFB_SYNC_WATCHDOG_RETRY_H` hours ago (default 3, clamped 0 to 6; 0 = off), the watchdog sends one full sync. It
  sends the same request as the dispatcher: `run_mode=full_sync`, `include_portfolio=true`. Past the window, the
  10-hour gap rule decides, measured from the newest sync that did start.
- **No loop.** When the two newest production runs both never started, nothing is sent and the run exits 1, so it
  shows red. A third request would not help; GitHub or `daily_sync.yml` needs a look.
- The run log line now carries the two new settings: `mode on | retry 3 h | stuck 60 min | <verdict>: <reason>`.
- **A stuck run is cancelled before it is replaced** (review on PR #1207). A run queued past the limit could still
  start later and run a second full sync. Before it sends the retry, the watchdog reads that run again:
  - still `queued`: it cancels it, then sends the retry;
  - started meanwhile: it sends nothing;
  - finished meanwhile: it does not cancel, and sends the retry.

  A cancel that fails sends nothing and exits 1. A `startup_failure` is already finished and needs no cancel.

**`.github/workflows/sync_watchdog.yml` 1.1.0**

- Also runs on `workflow_run` of `🧮 Consistency Check` (completed). The dispatcher sends a Consistency Check every
  hour at :51 (17 on 7 Dec, all on time), so the watchdog checks every hour without waiting on GitHub's cron. The cron
  stays as the backstop for a dispatcher that stops.
- `concurrency.cancel-in-progress: false`: two triggers seconds apart queue instead of cancelling each other. The
  second one then reads the run the first one sent, so it never sends a second request.
- Maps `TFB_SYNC_WATCHDOG_RETRY_H` (default 3) and `TFB_SYNC_WATCHDOG_STUCK_MIN` (default 60) from repository
  variables.

**Other files:** `ci.yml` 1.1.147 runs the new suite in the lean lane. `verify_deployment.py` pins sync_watchdog 1.1.0.

## What 7 Dec would have looked like

| Time (Riyadh) | 1.0.0 | 1.1.0 |
|---|---|---|
| 22:22 | sync run created, never started | same |
| 22:54 (after the 22:51 Consistency Check) | no watchdog run (cron not delivered) | "sync run 47900255376 never started (startup_failure) 0.5 h ago: one retry (window 3.0 h)": one full sync sent |
| 22:55 to about 00:00 | none | the retry sync runs (about 65 minutes) |
| if the retry also fails to start | - | "blocked": red, no third request |

## When it acts, by slot

The dispatcher's slots are 06:23, 14:14 and 22:22 Riyadh. With the hourly check and a 3-hour window:

- **Morning:** a failed 06:23 start is retried by about 06:54, so the sync finishes before the Saudi open.
- **Midday:** a failed 14:14 start is retried by about 14:54, before the US open.
- **Evening:** a failed 22:22 start is retried by about 22:54, so the board is dark until about 00:00. That is one
  hour later than the slot's own dark hour.

## Tests

`tests/test_sync_watchdog_v110.py` (S1 to S6) uses the real 7 Dec run ids and times:

- **S1:** what counts as never started.
- **S2:** the single retry, the window, and the gap rule after it. A young queued run, or one queued behind a running
  sync, is not stuck.
- **S3:** two in a row is blocked, and one good start clears it.
- **S4:** the knobs and their clamps.
- **S5:** `main` posts once on a retry, posts nothing when observing or blocked, and posts nothing with retry 0.
- **S6:** the workflow's trigger, its concurrency and the knob mapping. The `workflow_run` name is read from
  `consistency_check.yml` itself, so a rename breaks the test, not the trigger.
- **S7:** a stuck run is read again and cancelled only while still queued. A run that started is never cancelled, and
  a failed cancel sends nothing.

`tests/test_sync_watchdog.py` (1.0.0, W1 to W6) passes unchanged apart from its version pin, which is widened to
`1.`. The repository workflow audit shows 0 errors and 0 warnings.

## Owner steps

Merge. Nothing else: no Render deploy and no ENV. To turn the prompt retry off, set the repository variable
`TFB_SYNC_WATCHDOG_RETRY_H=0`. To turn the watchdog off, set `TFB_SYNC_WATCHDOG=off`.

## Rollback

Revert this commit, or set `TFB_SYNC_WATCHDOG=off`.
