# Commit sheet — chain_dispatch 1.0.0 [BOT-CHAIN]: the steps after a collector run that a workflow started

Date: 8 Dec 2026 (morning review, owner 09:51 Riyadh: "morning sessions review health check analysis deep review check errors in system").

## What was wrong

GitHub raises no `workflow_run` event for a run started with the workflow token (`GITHUB_TOKEN`). Collector Catch-up starts the BigQuery collectors with that token when their cron is late, so nothing chains after those runs.

- 8 Dec: the archive's 23:05 UTC cron had not arrived by 06:55 UTC. Catch-up started the archive at 04:32 UTC (run 47987359946, success). No Decision Ledger, Adaptive Book, Selection Audit or Snapshots run followed. The only after-archive runs of the day were the skipped ones that follow the sync (04:48 UTC).
- `decision_ledger` and `adaptive_book` were last written on 7 Dec 04:14 UTC (26.6 h old at the check). `regime_shadow_log` was 27 h old, and `paper_book_plans` was 22 h old.
- The same happened on 3 and 4 Dec: the ledger waited for the cron run delivered at 11:29 UTC. It also happens every day for the Symbol Deep Data and Market Series runs that catch-up starts: the chained steps wait for the late cron run, or miss the day when GitHub drops it.

## The change

- **New `scripts/chain_dispatch.py` 1.0.0.**
  - The `CHAIN` table maps each upstream workflow file to the steps that follow it by `workflow_run`. A test checks the table against every trigger, in both directions.
  - Each step is dispatched on main with the inputs of a writing run (`write=true` where the form has it; `dry_run` defaults to false).
  - One failed dispatch does not stop the others; the run ends red.
  - The logs show file names and HTTP codes only.
- **A last job `chain` in four workflows:**
  - `bq_archive.yml`
  - `bq_symbol_deep.yml` (1.6.0)
  - `bq_markets.yml` (1.1.0)
  - `decision_ledger.yml` (1.2.0)

  The job runs only when all of these hold:
  - the main job succeeded;
  - the event is `workflow_dispatch`;
  - `github.triggering_actor == 'github-actions[bot]'`;
  - the run was a full write (archive: write, no tab subset, no staging dataset; symbol deep: write, `only=all`, no extra symbols; markets: write, no symbol subset; ledger: not a dry run).

  The job alone holds `actions: write`; the main jobs keep their read-only token.
- **A ledger started by the chain starts the Adaptive Book in turn.** A dispatch made with the workflow token does start a run (GitHub's one exception).
- **Runs started by a person or by a cron are unchanged:** GitHub chains them itself, and the job is skipped.
- **A late cron run arriving afterwards** repeats the day, as it does now. Every chained step rewrites or freezes its own day.

## Gate and rollback

The `TFB_CHAIN_DISPATCH` repository Variable takes three values:
- `off`: nothing is started.
- `observe`: the job says what it would start.
- `on`: the workflows' default.

Rollback: set `TFB_CHAIN_DISPATCH=off`.

## Not covered here (named for a later change)

The sync watchdog (`sync_watchdog.yml`) also dispatches the full sync with the workflow token. A sync the watchdog starts would therefore not chain the Daily Plan, Release After Sync, or the surface and coverage audits. `release_after_sync.yml` has no dispatch trigger, and `sync_outcome_audit.yml` needs the run id, so that chain needs its own change. The watchdog has not had to start a sync yet; the dispatcher's syncs, which use the owner's token, chain normally.

## Tests

`tests/test_chain_dispatch.py` K1–K6:
- **K1:** the table mirrors the triggers.
- **K2:** every step can be dispatched, and the inputs make it write.
- **K3:** the job's condition and permissions.
- **K4:** dispatch on `on`, including ledger → book.
- **K5:** no dispatch outside a bot run, on `observe` or on `off`; a failure turns red.
- **K6:** selftest, version and the deployment pin.

Related suites were re-run: the archive, symbol deep, market series, ledger, catch-up, staging, manifest pins and repository workflow audit (359 passed, 1 skipped).

Not a licensed financial adviser; the owner decides and executes every trade.
