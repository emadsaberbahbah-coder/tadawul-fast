# Commit sheet: three more places that could name a holding in public (11 Dec 2026)

Second change of the 11 December sweep of what the workflows print and upload. Merging is the owner's.

## Why

The repository is public, so every run log, run summary and uploaded file is public. The sweep read each upload step (35 after this change, in 26 workflows) and the script behind it. Three scripts could name the owner's holdings. None had done so in the runs read:

| Script | Where it would show | When |
|---|---|---|
| `validate_dashboard.py` | the sync log, `validate_dashboard.json` (7 days), `final_dashboard_validation.json` (30 days) | a check on My_Portfolio warns or fails: its examples are the holdings' symbols |
| `tfb_acceptance.py` | the log and the uploaded console and JSON (90 days) | check A2b or A4 fails: both read Portfolio_Decision and named the rows |
| `backtest_pf_thesis_exit.py` | the log, the run summary and an upload (90 days) | on any dispatch of `thesis_exit_backtest.yml`: the report lists every lot with its symbol, its dates and its result |

Evidence read: the My_Portfolio section of the validator passed every check in the 29 sync logs of 1 to 10 December, so no example was printed. The thesis-exit workflow has no run on record.

## What changes

**`scripts/validate_dashboard.py` 1.3.6 -> 1.3.7.** For a page in `PRIVATE_EXAMPLE_PAGES` (My_Portfolio) the printed report says `N example(s), not printed (public log)` and the JSON carries `"examples": []` plus `"examples_withheld": N`. The private Dashboard_Audit tab keeps the examples. Every other page prints as before. Checks, statuses, counts and exit codes are unchanged.

**`scripts/tfb_acceptance.py` 1.0.11 -> 1.0.12.** The evidence text of A2b and A4 gives the counts and `(symbols not printed: public log)`. Verdicts and measured values are unchanged. A1, A2a and A3 read the pick and market pages and print as before. The script's own self-test is updated to match.

**`scripts/backtest_pf_thesis_exit.py` 1.0.0 -> 1.0.1.** `--live` and `--export-dir` refuse on a GitHub Actions runner (exit 2, one line that says why) before anything is read. `--selftest` runs anywhere. The study is unchanged.

**`.github/workflows/thesis_exit_backtest.yml`.** The live step, the summary line and the upload are removed. The workflow keeps the offline self-test; no credential reaches the job.

Pins moved, no assertion weakened: `tests/test_validate_dashboard_decision_surface.py`, `tests/test_validator_read_busy_workbook.py` (version and head window), `tests/test_acceptance_kpi_plan_label.py`, `scripts/verify_deployment.py`.

## Read and found already safe

`portfolio_ledger_catchup.py` (counts only), `news_macro_gate.py` (public form since 1.8.1), `tfb_workbook_dq_audit.py` (redaction guard), `archive_coherent_snapshot.py` (codes and counts), the row telemetry of `run_dashboard_sync.py` (market pages only), `audit_decision_surface_freshness.py` (digests and counts), `universe_maintenance.py` (held rows masked), `verify_core_repair_readback.py` (an invented probe), `news_archive_collector.py` and the stand-alone coverage audit (public form since 5 December).

## Limits

- **Still open: `track_performance.py`.** Its daily log prints a per-symbol table and a list of closed lots, and its upload carries per-symbol files. That needs its own change and is next.
- The source tree itself names past holdings in older tests and fixtures. This change does not touch that.
- The check is on current code. Earlier logs and uploads are not changed by it.

## Tests

`tests/test_public_log_privacy.py`, seven new cases (31 in the file). Undoing each part of the change, 19 ways, fails a test each time. The validator, acceptance, workflow and deployment suites: 695 passed, 3 skipped.

## For the owner

1. Merge. Nothing to set, nothing to deploy.
2. To run the thesis-exit replay again, run it from a private machine.
3. Rollback: `git revert`.
