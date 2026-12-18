# Commit sheet — research_daily_bulk 1.0.0 (18 Dec 2026)

## Why

`research_history.py` is a one-off backfill. It reads each name once, up to the day it reads it, and its schedule ends on 31 Dec 2026.

Every forward test the project registers is scored on prices after that day:
- paper recommendations;
- the selection trials;
- the shadow scores.

Without a forward price record, those tests stop in January. ChatGPT flagged this dependency in its review of 18 Dec, and approved the design below with merge-ready requirements.

## What

`scripts/research_daily_bulk.py` 1.0.0 reads, one session at a time, the provider's bulk answers for the whole US exchange:
- `eod`: open, high, low, close, adjusted close and volume for every code;
- `splits` by ex-date;
- `dividends` by ex-date.

That is three bulk requests a session. The provider counts each bulk request as 100 calls, so a session costs 300 calls. The provider's day is checked first, with `TFB_RESEARCH_BULK_SHARE`: 0.10 by default, never above 0.30.

**Checks** (ChatGPT's requirements):
- **Dates.** Every row must carry the session's own date. One row dated otherwise refuses the whole answer (`date_mismatch`), because the provider can answer another trading day without saying so.
- **Rows.**
  - Each row needs a code and a close above zero.
  - A code given twice with the same numbers counts as one row.
  - A code given twice with different numbers counts as none (`conflict`).
- **Partial days.** An `eod` answer with fewer than 4,000 kept rows is a partial day and is refused (`thin`).
- **Evidence.** Every answer is kept as downloaded, with its SHA-256 and size, refused answers included (`research_bulk_bodies`).
- **Read-back and manifest.**
  - Rows are appended to `research_bulk_bars` and `research_bulk_events`.
  - The run then reads back in BigQuery:
    - the bar and event counts;
    - each body's SHA-256, which must appear exactly once.
  - The manifest row (`research_bulk_manifest`) is written **last**, carrying the fetch ids, SHA-256 values, counts and a digest of itself.
  - A mismatch stops the run before the manifest is written.
  - A second manifest for the same session stops the run.
- **Pricing.** Prices are kept as traded, with the provider's same-day adjusted close beside them. A later split leaves that adjusted close stale, so a return across a split or a dividend must be computed from the close and the verified events.
- **Separation.** Nothing is written to `research_stock_bars` or `research_fund_bars`, so their reader rule is untouched.

**Reader rule.** A session's data are the rows whose `fetch_id` is one of that session's manifest fetch ids. A session without a manifest has no data.

**Data only.** Nothing is ranked, no return is measured, and nothing live reads these tables. The log prints counts and dates, never a code or the key.

## Workflow `.github/workflows/research_daily_bulk.yml` 1.0.0

- **Schedule.** 06:41 UTC, Tuesday to Saturday. The backlog from 1 Dec 2026 is caught up at five sessions a run.
- **Write gate: off.** A scheduled run reads the latest due session, prints its counts and loads nothing. To arm loading, the owner sets the repository Variable `TFB_RESEARCH_BULK_WRITE` = `on`. A manual dispatch loads only with `write=true`.
- **Kill switch.** `TFB_RESEARCH_BULK=off` reads nothing.

## Tests

`tests/test_research_daily_bulk.py` (B1 to B14) has 19 tests, all passing:
- sessions and calendar;
- date mismatch;
- rows and conflicts;
- partial days;
- splits and dividends;
- provider retries and the key;
- write order with the manifest last;
- read-back mismatches;
- refused answers;
- completed and duplicate manifests;
- the dry look;
- the budget;
- `main`;
- the log, pin, workflow and append-only rules.

The research history suites also pass, 57 tests in all. The workflow audit reports errors=0. The pin reads `research daily bulk 1.0.0`.

CI moves to 1.1.190, with the new suite added to the research history step.

## Owner step (after merge)

When you choose to start keeping the data, set this repository Variable: https://github.com/emadsaberbahbah-coder/tadawul-fast/settings/variables/actions — key `TFB_RESEARCH_BULK_WRITE`, value `on`.

Until then, the scheduled runs only read the latest session and print counts. That run is the integration check.
