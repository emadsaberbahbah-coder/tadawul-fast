# Commit sheet: the tracker's public log names no lot of the ledger (track_performance 6.56.0, 11 Dec 2026)

Third change of the 11 December sweep of what the workflows print and upload. Merging is the owner's.

## Why

The repository is public, so every run log and uploaded file is public.

`track_performance.yml` runs the tracker every day. Its log of 11 December (10:49 Riyadh) held:

- the trend line of each recorded holding (symbol, action, days in that action, score direction), in the same table as the board's names;
- `[v6.40.0 COVERAGE] ... cut=<symbols>`: closed lots of the ledger, named as closed lots.

Its upload (`tfb-performance-clock-<run>`, kept 14 days) carried the per-symbol exports: every tracked symbol with its origin, the ledger's lots included. 32 such uploads were unexpired that morning.

The sync job's own log of that afternoon held no tracker line and no holding.

## What changes

**New `scripts/public_symbol_mask.py` 1.0.0.** A pure helper: a set of private symbols, the patterns that find them in a text, a logging filter for handlers and a wrapper for the standard streams. The matching rules are those of `run_dashboard_sync.py` 6.76.0, which keeps its own copy for its page-scoped use.

**`scripts/track_performance.py` 6.55.1 -> 6.56.0 `[LEDGER-MASK]`.**

- Every symbol of `_Portfolio_CostBasis`, active and closed, is replaced by `[holding]` in everything the process prints or logs: log lines, the printed tables, `print`, error texts and tracebacks.
- The ledger is read once at the entry point, before the first line about a symbol. The three existing ledger reads register what they return.
- If the ledger cannot be read, every symbol with an exchange suffix is hidden for that run, and the log says so.
- Nothing is installed at import. Only text changes: no record, score, snapshot, export or tab. The workbook is private and keeps the names.
- Switch: `TFB_TRACK_LEDGER_MASK`, default on, mapped in both tracker steps. `0` prints as 6.55.1 did.
- No existing line is removed. Four functions are added.

**`.github/workflows/track_performance.yml` 1.0.8.** The upload keeps the masked log, the activation receipt and the CLI help witness. The per-symbol exports are no longer uploaded; the workbook keeps the data. The switch is mapped.

**`.github/workflows/daily_sync.yml`.** The switch is mapped in the tracker step with the same value.

**`.github/workflows/ci.yml` 1.1.160.** Runs the new test file.

Pins moved, no assertion weakened: `scripts/verify_deployment.py`, `tests/test_sync_portfolio_route_capacity.py`, `tests/test_public_verdict_privacy.py` (accepts the CI header's earlier line in either form), `tests/test_track_performance_v6530_archive_bar.py` (the list of added functions gains the four).

## Read-back after merge

The next run of the Performance Clock prints:

`[LEDGER-MASK v6.56.0] on | ledger symbols known=N | every line of this run`

and its artifact holds three files.

## Limits

- A board name that is not in the ledger still prints. It is a published pick.
- A bare code that is an ordinary word of a log line is masked where the ledger gives it bare, and only in its suffixed form otherwise.
- A number equal to a numeric code of the ledger is masked where it stands alone.
- Earlier logs and uploads are not changed by this.

## Tests

`tests/test_tracker_ledger_mask.py`: 36 functions, 47 cases. They cover the helper's rules one by one, a ledger of 1,600 symbols checked symbol by symbol, the three ledger reads, an unreadable ledger, the switch, a missing helper, the entry point's order, both workflows and a fresh process (importing installs nothing).

The tracker's real entry point was run in a process with an invented ledger: the log line, the printed table, a plain `print` and a traceback all came out masked; with the switch off they printed as before.

Undoing the change in 58 ways: 57 fail a test. The one that does not is the sort order inside one pattern group, which the token boundaries make irrelevant.

## Review finding, fixed in this change

The automated review of the first push found that the tracker accepts a symbol written with a leading caret, while the mask would not have kept one. That was right. The mask now keeps every shape the tracker's own rule accepts: 600 shapes drawn from that rule are registered and masked one by one. The fail-closed rule also covers caret-prefixed and `CODE=X` tokens.

## For the owner

1. Merge. Nothing to set, nothing to deploy.
2. Rollback of the mask alone: repository variable `TFB_TRACK_LEDGER_MASK` = `0`.
