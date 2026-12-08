# Commit sheet: chain_dispatch 1.1.0 [SYNC-CHAIN]. A sync started by the watchdog now starts its next steps

Date: 8 Dec 2026. This closes the gap that chain_dispatch 1.0.0 (#1209) named in its own commit sheet.

## What was wrong

The sync watchdog (`scripts/sync_watchdog.py`) starts the full sync with the workflow token. GitHub raises no `workflow_run` event for a run started that way, so nothing that normally follows the sync would run after it:

- the Daily Plan refresh;
- the Decision Surface Freshness audit;
- the Full Refresh Coverage audit;
- the Sync Outcome Audit.

The watchdog has not had to start a sync yet. Syncs started by the dispatcher use the owner's token, so they chain normally.

## The change

**`chain_dispatch` 1.1.0**
- New `CHAIN["daily_sync.yml"]` entry. It starts the Daily Plan, the two surface audits, and the Sync Outcome Audit. The audit is started with `run_id` set to this sync's run: an input value of `{run_id}` is replaced with `GITHUB_RUN_ID`. If that id is missing, nothing is started.
- New `NOT_CHAINED["daily_sync.yml"]` entry, listing the two steps left out on purpose and why:

| Step left out | Why |
| --- | --- |
| BigQuery Archive | Its own cron and Collector Catch-up start it. |
| Release After Sync | It has no dispatch trigger. The decision feed is released by `release_decision_feed.yml`'s own slots, with every gate of the release unchanged. |

**`daily_sync.yml` 1.0.17**
- A last job, `chain`, after `sync-dashboard` and `verify-final-decision-publication`. It runs for a `workflow_dispatch` run started by `github-actions[bot]` whose sync job ended in success or failure. (The final job vetoes pre-render, so a healthy sync can still end red.)
- Only this job holds `actions: write`. The workflow's own token stays read-only for actions.

## Rollback

Set the repository Variable `TFB_CHAIN_DISPATCH=off`.

## Tests

- `tests/test_chain_dispatch.py`:
  - K1 now reads `NOT_CHAINED`.
  - K2 accepts `run_id` set to `{run_id}`.
  - K3 checks the sync's chain job.
  - K6 checks version 1.1.0.
  - K7 checks the four dispatches, the run id, and that nothing is started when the run id is missing.
- Every suite that reads `daily_sync.yml` was re-run, together with the chain, manifest-pin and workflow-audit suites: 888 passed, 16 skipped.

Not a licensed financial adviser; the owner decides and executes every trade.
