# Commit sheet - the research reconciliation (research_reconcile 1.0.0)

Date: 2026-12-17. Request: the owner, 17 Dec 2026 13:44 Riyadh: what is agreed with ChatGPT is built. ChatGPT's C1 ruling of the same day: build the reconciliation first; keep the first return calculation blocked.

## Why

The research registry (`config/research_registry_v1.json`, `before_the_run`) says the stock history is reconciled with its names list before any return is measured, and that each item is recorded with its date. ChatGPT's ruling adds a check of every accepted fetch against its stored bars, and a look for orphaned or duplicated archive writes.

Read only on the research tables. Nothing here ranks a name, measures a return or tests a rule, and nothing live reads what it writes.

## What this adds

| File | What it is |
|---|---|
| `scripts/research_reconcile.py` 1.0.0 | Nine read-only queries on the four research tables; a report in counts; one dated row with `--write`. |
| `.github/workflows/research_reconcile.yml` 1.0.0 | Once a day from 18 to 31 Dec 2026 at 05:47 UTC, 2026 only; a manual run records nothing unless write is ticked. The report is kept as an artifact for 90 days. |
| `tests/test_research_reconcile.py` | 33 tests (C1 to C10), the archive faked; no real share appears. |
| `scripts/research_history.py` 1.0.1 | The volume column's description: shares as the provider gives them, adjusted for later splits, not as traded. Description only. |
| `scripts/verify_deployment.py` | Pins `("research_history", "1.0.1")` and `("research_reconcile", "1.0.0")`. |
| `.github/workflows/ci.yml` 1.1.177 | Runs the new test file. |

## What the report holds (counts only)

- Coverage: the stocks of the latest stored names list by tier and listed or delisted - names, with bars, an `ok` fetch with no bars, no data, unreadable, failed, other, not yet read. The funds of the config the same way. Names fetched that are not on the list. A name's state follows the collector's rule: `ok` when it has an `ok` fetch, else `no_data` when it has one, else its latest status.
- Integrity: each name's latest `ok` fetch against its stored bars - count, one bar a date, first and last date, recorded but not stored. Orphan bars (no fetch row), bars of an earlier `ok` fetch, bars of a failed fetch, a fetch whose bars sit in the other track's table.
- Dropped rows, by tier, listed or delisted and their share of the answer.
- Bars that count: high below low, close or open outside the day's range, no adjusted close, no volume, zero volume, flat zero-volume bars, weekend dates, dates after the list was captured.
- Identity: ISINs under several codes (groups, codes, groups on both lists, across tiers), codes without ISIN, codes renamed for an earlier issuer (`_old` suffix) and how many are held again today, codes on both lists.
- Split candidates: the close as traded moves above 1.8x or below 0.55x of the session before while the adjusted close moves less than 15%, by tier.

## Open items

`not_yet_read`, `unreadable_or_failed`, `integrity` (any count, date or span mismatch, a stored-bar gap, a wrong-table fetch, or an `ok` fetch with no bars), `isin_groups_unlinked` (every ISIN group until a link is recorded). An open item is a finding: the exit code is 0 when the report was made, 1 when the archive could not be read. Orphan, superseded and failed-fetch bars are reported, not blocking: readers count the latest `ok` fetch only.

## The archive on 17 Dec 2026 (the queries run read-only before this commit)

| | |
|---|---|
| Tier 1 listed | 5,821 names, all with bars |
| Tier 1 delisted | 16,674: 15,611 with bars, 1,040 no data, 23 unreadable |
| Tier 2 listed | 11,725: 4,732 with bars, 1 unreadable, 6,992 not yet read |
| Tier 2 delisted | 16,787 not yet read |
| Funds | 58 of 58 with bars |
| Integrity | 26,164 counted stock fetches and 58 fund fetches; 56.1 M stock bars. No count, date or span mismatch; no orphan, superseded or failed-fetch bars. |
| Bars | 7.56 M stock bars with zero volume, 7.22 M of them flat (open = high = low = close); 694 closes outside the day's range; none on a weekend or after capture |
| Identity | 911 ISINs under 1,877 codes (545 on both lists, 204 across tiers); 31,111 of 51,007 without ISIN; 1,800 renamed codes, 1,179 of their codes held again; none on both lists |
| Split candidates | tier 1: 6,580 sessions on 3,297 names (4,075 reverse); tier 2 so far: 3,059 on 1,188 |
| Rows dropped | 144,139 on 1,257 names, mostly tier 2 |

Open items on that day: not yet read, unreadable or failed, unlinked ISIN groups. Integrity is clean.

## Findings for the next steps (not changed here)

1. The provider fills sessions without a trade with a flat bar of zero volume: 13% of stock bars. The registry's exits count "sessions without a bar". Whether a flat zero-volume bar is a bar for the exit clock needs a ruling before the engine is written: as stored, a name that stopped trading but keeps receiving filler bars would never reach its tenth missing session. The registry's executable price already needs volume above zero, so such a bar can never be traded on.
2. Yahoo (`symbol_bars_daily`, used by the January test) gives the close and the volume both adjusted for later splits, so close times volume is the dollar volume as traded on each day. Checked on a 2:1 split and five reverse splits in 2026.
3. The provider's volume is split-adjusted on the documented forward splits checked (2:1, 4:1, 10:1). On one documented 1:10 reverse split the volume before the split is as traded, not adjusted (ten times Yahoo's adjusted figure). The dollar-volume reconstruction must test each split, not assume the convention.
4. A documented split date can differ from the session the close as traded jumps: one 1:4 reverse split is dated two sessions after the jump. The split-event reconciliation needs a stated tolerance, and a mismatch beyond it is reported, never moved.

## Rollback

Repository Variable `TFB_RESEARCH_RECONCILE=off` stops it reading anything. Nothing else reads the table it writes.
