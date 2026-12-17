# Commit sheet - the research reconciliation (research_reconcile 1.0.0)

Date: 2026-12-17. Request: the owner, 17 Dec 2026 13:44 Riyadh: what is agreed with ChatGPT is built. ChatGPT's C1 ruling of the same day: build the reconciliation first; keep the first return calculation blocked.

## Why

The research registry (`config/research_registry_v1.json`, `before_the_run`) says the stock history is reconciled with its names list before any return is measured, and that each item is recorded with its date. ChatGPT's ruling adds a check of every accepted fetch against its stored bars, and a look for orphaned or duplicated archive writes.

Read only on the research tables. Nothing here ranks a name, measures a return or tests a rule, and nothing live reads what it writes.

## What this adds

| File | What it is |
|---|---|
| `scripts/research_reconcile.py` 1.0.0 | A snapshot query, then nine read-only queries on the four research tables, all at that instant; a report in counts; with `--write` the private exception list and one dated row. |
| `.github/workflows/research_reconcile.yml` 1.0.0 | Once a day from 18 to 31 Dec 2026 at 05:47 UTC, and the final reconciliation on 1 Jan 2027 at 03:47 UTC; every other date is closed by the first step. A manual run records nothing unless write is ticked. The report is kept as an artifact for 90 days. |
| `tests/test_research_reconcile.py` | 63 tests (C1 to C13), the archive faked; no real share appears. Ten mutations of the corrections, all caught. |
| `scripts/research_history.py` 1.0.1 | The volume column's description, in ChatGPT's wording: "Provider-reported volume; split-adjustment basis verified separately." Description only. |
| `scripts/verify_deployment.py` | Pins `("research_history", "1.0.1")` and `("research_reconcile", "1.0.0")`. |
| `.github/workflows/ci.yml` 1.1.181 | Runs the new test file. |

## Corrections from ChatGPT's review (17 Dec), made before the first merge

1. Bars belong to the right security: each accepted fetch is matched to its bars on track, symbol and fetch id. Bars filed under a fetch of another name or track (`foreign_bars`) and a fetch id written more than once (`duplicate_fetch_ids`) are integrity items. Date checks are null-safe (`IS DISTINCT FROM`).
2. One snapshot: the first query takes the time; every table every later query reads is read `FOR SYSTEM_TIME AS OF` that time. The parts must agree before anything is published: bars counted by integrity = bars checked, accepted stock fetches = coverage `ok` + `ok_empty` + accepted names off the list, the same for funds, funds covered = funds in the config, names by identity = names by coverage, every coverage cell's states add up to its names, every split or dropped-row tier is on the list. A field missing from an answer stops the run.
3. The audit trail: `research_reconcile_exceptions` holds the private list behind the public counts (every ISIN group with its codes, every renamed code, every unreadable or failed name), written before the report row and checked to hold exactly what the counts say; BigQuery only. Dropped rows are counted on the accepted fetch. The final reconciliation runs on 1 Jan 2027 after the collector's last December run.

## Second review (ChatGPT, 17 Dec), two more corrections

4. Totals: names carrying bars in the bar check must equal the accepted fetches with bars (integrity `ok_nonempty`), and those must equal coverage `ok` plus accepted names with bars off the list, for stocks and funds. A null, empty, negative or fractional count is refused rather than read as zero.
5. The private list: one row a (kind, key); every detail must parse and have its kind's shape (an ISIN group: a valid ISIN and two or more distinct codes, each with tier and list; a renamed code: its renamed codes, all of the form base_..., and whether the base is held again; an unreadable or failed name: a provider code with its tier and list); and the members must add up - group codes to the ISIN-group code count, renamed codes to the renamed-code count, held-again flags to the held-again count.

## Third review (ChatGPT, 17 Dec), two small corrections

6. An accepted fetch with no bars is an integrity item wherever it is - on the list or off it, stock or fund: integrity `ok_nonempty` must equal `ok_fetches`.
7. Members are unique: a renamed list holds distinct codes, each the base followed by the provider's suffix (`_old`, `_old1` and so on); no code is in two ISIN groups.

## What the report holds (counts only)

- Coverage: the stocks of the latest stored names list by tier and listed or delisted - names, with bars, an `ok` fetch with no bars, no data, unreadable, failed, other, not yet read. The funds of the config the same way. Names fetched that are not on the list. A name's state follows the collector's rule: `ok` when it has an `ok` fetch, else `no_data` when it has one, else its latest status. Its accepted fetch is its latest `ok` fetch.
- Integrity, dropped rows, bar checks, identity and split candidates, as listed in the script's header.

## Open items

`not_yet_read`, `unreadable_or_failed`, `integrity` (recorded but not stored, a count, date or span mismatch, bars under another name, a repeated fetch id, or an `ok` fetch with no bars), `isin_groups_unlinked` (every ISIN group until a link is recorded). An open item is a finding: the exit code is 0 when the report was made, 1 when the archive could not be read or its parts disagree. Orphan, superseded and failed-fetch bars are reported, not blocking; ChatGPT accepts that only once the engine is shown to exclude them from every input.

## The archive at one snapshot (2026-12-17 12:05 UTC; every query run read-only before this commit)

| | |
|---|---|
| Tier 1 listed | 5,821 names, all with bars |
| Tier 1 delisted | 16,674: 15,611 with bars, 1,040 no data, 23 unreadable |
| Tier 2 listed | 11,725: 5,405 with bars, 1 unreadable, 6,319 not yet read |
| Tier 2 delisted | 16,787 not yet read |
| Funds | 58 of 58 with bars |
| Integrity | 26,837 accepted stock fetches and 58 fund fetches; 57,615,514 stock bars and 347,432 fund bars. No count, date or span mismatch, nothing recorded but not stored, no bars under another name, no repeated fetch id; no orphan, superseded or failed-fetch bars; nothing fetched off the list. |
| Agreement | 26,837 accepted stock fetches = 5,821 + 15,611 + 5,405 by coverage; 57,615,514 bars by integrity = by the bar check. |
| Bars | 8,041,683 stock bars with zero volume, 7,691,403 of them flat; 694 closes outside the day's range; 1 high below low; none on a weekend or after capture |
| Identity | 911 ISINs under 1,877 codes (545 on both lists, 204 across tiers); 31,111 of 51,007 without ISIN; 1,800 renamed codes across 1,702 bases, 1,179 of those bases held again by a current code; none on both lists. The private list: 911 ISIN groups, 1,702 renamed codes, 24 unreadable names. |
| Split candidates | tier 1: 6,580 sessions on 3,297 names (4,075 reverse); tier 2 so far: 3,433 on 1,315 |
| Rows dropped from accepted fetches | 172,594 on 1,313 names: tier 1 listed 337 on 7, tier 1 delisted 5,388 on 632, tier 2 listed 166,869 on 674 |

Open items at that snapshot: not yet read, unreadable or failed, unlinked ISIN groups. Integrity is clean.

## Findings and ChatGPT's rulings for the next steps (not changed here)

1. Filler bars: the provider fills sessions without a trade with zero-volume bars (14% of stock bars). Ruling: the registry is amended to 1.0.3 so that only a bar with a positive close and positive volume makes a name eligible at formation, resets the exit clock or is executable; a zero-volume bar, flat or ranged, does none of these; a bar with missing or invalid volume is not eligible or executable and resets the clock only after validation. A separate change.
2. Yahoo (`symbol_bars_daily`, the January test): close and volume both split-adjusted, so close times volume is the dollar volume as traded. Confirmed on condition that the same convention is verified on the chart endpoint the collector uses; the six examples are kept as evidence.
3. The provider's volume: split-adjusted on the forward splits checked, but not on one documented 1:10 reverse split. Ruling: the ten-session median is a diagnostic only; each disputed split needs a same-session comparison with an independent source; where the convention stays uncertain, liquidity bounds are computed and qualification is withheld if the bounds change eligibility or selection. The pre-split history is not dropped wholesale.
4. Split dates: one documented split is dated two sessions after the price jump. Ruling: a search window of three sessions, compatible ratios and a unique match; the trading-effective date governs; nothing is moved automatically.
5. Bills: the Treasury's own feed is the primary source, the provider an independent cross-check, 2002 to 2026, with the source URL, retrieval time, raw answer and SHA-256 kept; every formation-date observation compared; a difference above one basis point is investigated. Split events: approved as proposed, the provider's values and derived factors kept apart.

## Rollback

Repository Variable `TFB_RESEARCH_RECONCILE=off` stops it reading anything. Nothing else reads the table it writes.
