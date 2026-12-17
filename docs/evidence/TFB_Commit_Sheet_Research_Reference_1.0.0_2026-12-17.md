# Commit sheet - the research reference series (research_reference 1.0.0)

Date: 2026-12-17. Request: the owner, 17 Dec 2026 13:44 Riyadh: what is agreed with ChatGPT is built. ChatGPT's C1 rulings of the same day: step 2 of the build order (the bill series and the split events) in parallel with the reconciliation's corrections; the Treasury itself is the primary bill source and the provider an independent cross-check; split events approved as proposed.

## Why

The research registry's cash rule is the US Treasury 4-week bill's coupon-equivalent (investment) yield, the last quote on or before each formation date, and `before_the_run` says the bill series is archived with its source and date. Its dollar volume is price as traded times shares as traded; the provider's volume is reported adjusted for later splits (not on every split - see the reconciliation's findings), so the documented split events are needed. Without both, the first return calculation stays blocked.

Data only. Nothing here ranks a name, computes a factor or a return, or tests a rule. Nothing live reads these tables.

## What this adds

| File | What it is |
|---|---|
| `config/research_reference_v1.json` 1.0.0 | Bills from 2002, the Treasury first and primary, the provider second; splits from 1990; the run's limits. |
| `scripts/research_reference.py` 1.0.0 | The collector: a year a request for each bill source, a name a request for splits. Resumes. |
| `.github/workflows/research_reference.yml` 1.0.0 | Twice a day from 18 to 31 Dec 2026 (03:41 and 15:41 UTC, between the bars collector's runs), 2026 only; a manual run loads nothing unless write is ticked. |
| `tests/test_research_reference.py` | 19 tests (F1 to F13), invented symbols only; twelve mutations, all caught. |
| `scripts/verify_deployment.py` | Pin `("research_reference", "1.0.0")`. |
| `.github/workflows/ci.yml` 1.1.179 | Runs the new test file. |

## Tables (BigQuery, research only, append-only)

- `research_bill_rates`: one row a source, date and tenor - bank discount, coupon equivalent, the source's averages where given, maturity and CUSIP, as given.
- `research_split_events`: one row a split as the provider gives it - the ratio text, and its two numbers read as new shares / old shares. No factor is derived here; derived factors go in their own table later, never over these values.
- `research_reference_raw`: every answer exactly as downloaded (a provider year's pages joined by a newline), the address asked without the key, its SHA-256 and arrival time. An answer that could not be read is kept too.
- `research_reference_fetches`: one row a request, written last so that it makes its rows count: part, key, status, rows kept and dropped, first and last date, the address and the answer's SHA-256.

A key's rows are those of its latest `ok` fetch - the rule of the research history.

## How a run resumes

- Bills: a year is done for a source once it has an `ok` fetch made more than ten days after the year ended. Until then (this year included) every run reads it again.
- Splits: a name is done once it has an `ok` or `no_data` splits fetch made after its latest `ok` bars fetch, so every split that could have adjusted its stored bars has been asked for.
- A run stops when its minutes are used, when the provider's daily budget would be passed, or when requests keep failing (after keeping what it read).

## Not done here (the acceptance record's work)

The comparison of every formation-date Treasury quote with the provider's, the one-basis-point investigation, the ten-day freshness check, the split-event reconciliation (three sessions, compatible ratios, a unique match) and the volume convention per split.

## Open point

The Treasury feed's element names are read by pattern (`ROUND_B1_CLOSE_nWK_2` for the discount, `ROUND_B1_YIELD_nWK_2` for the coupon equivalent, `MATURITY_DATE_nWK`, `CUSIP_nWK`, and the day from `INDEX_DATE` or another date field). They come from the Treasury's developer notice, not from a downloaded answer, because this workspace cannot reach the Treasury. If the first run finds a different layout, the year is recorded as unreadable, its answer is kept in `research_reference_raw`, and the parser is corrected from it; nothing wrong is stored as a rate.

## Rollback

Repository Variable `TFB_RESEARCH_REFERENCE=off` stops it reading anything. Nothing else reads its tables.
